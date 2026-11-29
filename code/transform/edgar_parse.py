"""Parse one EDGAR submission into a filing row and its document rows.

Shared by parse_8k.py (local files) and the Spark job (daily bulk archives).
Handles both header styles EDGAR uses:
  * full-submission .txt   "ACCESSION NUMBER:  0000...", "ITEM INFORMATION:  ..."
  * dissemination feed .nc  "<ACCESSION-NUMBER>0000...", "<ITEMS>2.02", lines end in CR.
    The feed carries no acceptance time (only the filing date); it is joined in from
    the SEC submissions API (see code/ingest/sec_acceptance.py).
Pure Python standard library, so it ships to Spark executors as a single file.
"""
import html
import re
from datetime import datetime
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
UTC = ZoneInfo("UTC")
EX99_CAP = 200_000  # characters of press-release text kept per filing

# Official 8-K item titles, matched by a distinctive phrase (header wording varies a little).
ITEM_PHRASES = [
    ("1.01", "entry into a material definitive"), ("1.02", "termination of a material definitive"),
    ("1.03", "bankruptcy or receivership"), ("1.04", "mine safety"),
    ("1.05", "material cybersecurity"), ("2.01", "completion of acquisition"),
    ("2.02", "results of operations"), ("2.03", "creation of a direct financial"),
    ("2.04", "triggering events"), ("2.05", "associated with exit"),
    ("2.06", "material impairment"), ("3.01", "notice of delisting"),
    ("3.02", "unregistered sales"), ("3.03", "material modification"),
    ("4.01", "certifying accountant"), ("4.02", "non-reliance"),
    ("5.01", "changes in control"), ("5.02", "departure of directors"),
    ("5.03", "amendments to articles"), ("5.04", "temporary suspension of trading"),
    ("5.05", "code of ethics"), ("5.06", "shell company"),
    ("5.07", "submission of matters"), ("5.08", "shareholder nominations"),
    ("5.08", "shareholder director nominations"), ("6.01", "abs informational"),
    ("6.02", "change of servicer"), ("6.03", "change in credit enhancement"),
    ("6.04", "failure to make a required distribution"), ("6.05", "securities act updating"),
    ("7.01", "regulation fd"), ("8.01", "other events"),
    ("9.01", "financial statements and exhibits"),
]
CODE_RE = re.compile(r"\b(\d\.\d{2})\b")
KINDS = ["main", "ex99", "other_exhibit", "xbrl", "graphic", "pdf", "other"]
DOC_RE = re.compile(r"<DOCUMENT>(.*?)</DOCUMENT>", re.S)
TAG_RE = re.compile(r"<[^>]+>")
DROP_RE = re.compile(r"<(script|style|ix:header|head)\b.*?</\1>", re.I | re.S)
WS_RE = re.compile(r"[ \t\r\f\v\xa0]+")
NL_RE = re.compile(r"\n\s*\n+")
FORM_RE = re.compile(r"(?:CONFORMED SUBMISSION TYPE:\s*|^<TYPE>)(\S+)", re.M)


def item_code(title: str):
    m = CODE_RE.search(title)
    if m:
        return m.group(1)
    t = title.lower()
    for code, phrase in ITEM_PHRASES:
        if phrase in t:
            return code
    return None


def hfield(header: str, name: str):
    """'NAME:  value' style (full submission)."""
    m = re.search(rf"^\s*{re.escape(name)}:\s*(.*?)\s*$", header, re.M)
    return m.group(1) if m else None


def tfield(header: str, tag: str):
    """'<TAG>value' style (dissemination feed)."""
    m = re.search(rf"<{re.escape(tag)}>([^\n<]*)", header)
    return m.group(1).strip() if m else None


def html_to_text(s: str) -> str:
    s = DROP_RE.sub(" ", s)
    s = re.sub(r"<(br|/p|/div|/tr|/h\d|/li)\b[^>]*>", "\n", s, flags=re.I)
    s = TAG_RE.sub(" ", s)
    s = html.unescape(s)
    s = WS_RE.sub(" ", s)
    s = NL_RE.sub("\n\n", s)
    return s.strip()


def doc_kind(dtype: str, fname: str) -> str:
    t, f = dtype.upper(), fname.lower()
    if t.startswith("8-K"):
        return "main"
    if t.startswith("EX-99"):
        return "ex99"
    if t.startswith("EX-101") or t in ("XML", "JSON", "ZIP") or f.endswith((".xml", ".xsd", ".json")):
        return "xbrl"
    if t == "GRAPHIC" or f.endswith((".jpg", ".jpeg", ".png", ".gif")):
        return "graphic"
    if f.endswith(".pdf") or t == "PDF":
        return "pdf"
    if t.startswith("EX-"):
        return "other_exhibit"
    return "other"


def normalize(text: str) -> str:
    """Feed (.nc) files end lines with a bare carriage return; make every line end with \\n."""
    return text.replace("\r\n", "\n").replace("\r", "\n")


def form_type(head: str):
    """Form type from the first few KB of a submission, without parsing all of it."""
    m = FORM_RE.search(normalize(head))
    return m.group(1).strip() if m else None


def session_of(t: datetime):
    hm = t.hour * 60 + t.minute
    if 4 * 60 <= hm < 9 * 60 + 30:
        return "pre-market"
    if 9 * 60 + 30 <= hm < 16 * 60:
        return "market"
    if 16 * 60 <= hm < 20 * 60:
        return "after-hours"
    return "overnight"


def parse_submission(text: str, nbytes: int, fallback_accession: str = None):
    """(filing dict, list of document dicts) for one submission's text."""
    text = normalize(text)
    if "</SEC-HEADER>" in text:
        header = text.split("</SEC-HEADER>", 1)[0]
    else:
        header = text.split("<DOCUMENT>", 1)[0]

    acc_dt = re.search(r"<ACCEPTANCE-DATETIME>\s*(\d{14})", header)
    accepted_et = accepted_utc = session = None
    if acc_dt:
        accepted_et = datetime.strptime(acc_dt.group(1), "%Y%m%d%H%M%S").replace(tzinfo=ET)
        accepted_utc = accepted_et.astimezone(UTC)
        session = session_of(accepted_et)

    titles = [t.strip() for t in re.findall(r"ITEM INFORMATION:\s*(.+)", header)]
    titles += [f"Item {c}" for c in re.findall(r"<ITEMS>\s*(\d\.\d{2})", header)]
    codes = []
    for t in titles:
        c = item_code(t)
        if c and c not in codes:
            codes.append(c)

    if "COMPANY DATA:" in header:
        first = header.split("COMPANY DATA:", 1)[1]
        sic_raw = hfield(first, "STANDARD INDUSTRIAL CLASSIFICATION") or ""
        sic = re.search(r"\[(\d+)\]", sic_raw)
        sic_code = sic.group(1) if sic else None
        sic_desc = re.sub(r"\s*\[\d+\]\s*$", "", sic_raw) or None
        cik, company = hfield(first, "CENTRAL INDEX KEY"), hfield(first, "COMPANY CONFORMED NAME")
        state_inc, fye = hfield(first, "STATE OF INCORPORATION"), hfield(first, "FISCAL YEAR END")
        n_filers = header.count("COMPANY DATA:")
    else:
        first = header.split("<COMPANY-DATA>", 1)[1] if "<COMPANY-DATA>" in header else header
        sic_code, sic_desc = tfield(first, "ASSIGNED-SIC"), None
        cik, company = tfield(first, "CIK"), tfield(first, "CONFORMED-NAME")
        state_inc, fye = tfield(first, "STATE-OF-INCORPORATION"), tfield(first, "FISCAL-YEAR-END")
        n_filers = header.count("<COMPANY-DATA>")
    if cik and cik.isdigit():
        cik = f"{int(cik):010d}"

    docs, sizes, main_parts, ex99_parts = [], dict.fromkeys(KINDS, 0), [], []
    for m in DOC_RE.finditer(text):
        d = m.group(1)
        dtype = (re.search(r"<TYPE>([^\n]*)", d) or [None, ""])[1].strip()
        fname = (re.search(r"<FILENAME>([^\n]*)", d) or [None, ""])[1].strip()
        seq = (re.search(r"<SEQUENCE>([^\n]*)", d) or [None, ""])[1].strip()
        body = d.split("<TEXT>", 1)[1] if "<TEXT>" in d else d
        kind = doc_kind(dtype, fname)
        sizes[kind] += len(body)
        docs.append({"type": dtype, "sequence": seq, "filename": fname, "kind": kind,
                     "bytes": len(body), "uuencoded": body.lstrip().startswith("begin ")})
        if kind == "main":
            main_parts.append(html_to_text(body))
        elif kind == "ex99" and sum(map(len, ex99_parts)) < EX99_CAP:
            ex99_parts.append(html_to_text(body))

    main_text = "\n\n".join(main_parts)
    first_item = re.search(r"\bItem\s*\d\.\d{2}", main_text, re.I)
    main_body = main_text[first_item.start():] if first_item else main_text
    ex99_text = "\n\n".join(ex99_parts)[:EX99_CAP]
    accession = (hfield(header, "ACCESSION NUMBER") or tfield(header, "ACCESSION-NUMBER")
                 or fallback_accession)
    filing = {
        "accession": accession,
        "form": hfield(header, "CONFORMED SUBMISSION TYPE") or tfield(header, "TYPE"),
        "cik": cik,
        "company": company,
        "sic": sic_code,
        "sic_desc": sic_desc,
        "state_inc": state_inc,
        "fiscal_year_end": fye,
        "n_filers": max(1, n_filers),
        "period": hfield(header, "CONFORMED PERIOD OF REPORT") or tfield(header, "PERIOD"),
        "filed_date": hfield(header, "FILED AS OF DATE") or tfield(header, "FILING-DATE"),
        "accepted_et": accepted_et.isoformat() if accepted_et else None,
        "accepted_utc": accepted_utc,
        "session": session,
        "item_codes": codes,
        "item_titles": titles,
        "unmapped_items": [t for t in titles if item_code(t) is None],
        "n_docs": len(docs),
        "raw_bytes": nbytes,
        **{f"bytes_{k}": v for k, v in sizes.items()},
        "main_text": main_text,
        "main_body": main_body,
        "ex99_text": ex99_text,
        "main_chars": len(main_text),
        "body_chars": len(main_body),
        "ex99_chars": len(ex99_text),
    }
    for doc in docs:
        doc["accession"] = accession
    return filing, docs
