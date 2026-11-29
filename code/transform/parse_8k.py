#!/usr/bin/env python3
"""Parse EDGAR 8-K full-submission files into two Parquet tables.

Input:  a folder of <accession>.txt.gz files (EDGAR "full submission" text,
        as downloaded by measure_edgar.py slice).
Output: <out>/filings_8k.parquet   one row per filing
        <out>/documents_8k.parquet one row per document inside a filing

filings_8k columns
  accession, form, cik, company, sic, sic_desc, state_inc, fiscal_year_end,
  n_filers, period, filed_date,
  accepted_et      acceptance time, US/Eastern, to the second (from the SEC header)
  accepted_utc     the same instant in UTC
  session          pre-market / market / after-hours / overnight (by Eastern clock)
  item_codes       8-K item codes, e.g. ["2.02", "9.01"]
  item_titles      the titles as written in the header
  n_docs, raw_bytes, and bytes by document kind
  main_text        plain text of the 8-K document
  main_body        the same text from the first "Item x.xx" on (cover page removed)
  ex99_text        plain text of the EX-99 exhibits (press releases), capped
  main_chars, ex99_chars

Usage:
  python parse_8k.py --src ~/Documents/filing-shock-radar/data/edgar_slice/2025-10 \
                     --out ~/Documents/filing-shock-radar/data/parsed
  python parse_8k.py --src ... --out ... --limit 50     # quick test
"""
import argparse
import gzip
import html
import os
import re
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
UTC = ZoneInfo("UTC")
EX99_CAP = 200_000  # characters kept per filing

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
    m = re.search(rf"^\s*{re.escape(name)}:\s*(.*?)\s*$", header, re.M)
    return m.group(1) if m else None


TAG_RE = re.compile(r"<[^>]+>")
DROP_RE = re.compile(r"<(script|style|ix:header|head)\b.*?</\1>", re.I | re.S)
WS_RE = re.compile(r"[ \t\r\f\v\xa0]+")
NL_RE = re.compile(r"\n\s*\n+")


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


KINDS = ["main", "ex99", "other_exhibit", "xbrl", "graphic", "pdf", "other"]
DOC_RE = re.compile(r"<DOCUMENT>(.*?)</DOCUMENT>", re.S)


def parse_file(path: str):
    raw = gzip.decompress(Path(path).read_bytes())
    text = raw.decode("latin-1")
    header = text.split("</SEC-HEADER>", 1)[0]

    acc_dt = re.search(r"<ACCEPTANCE-DATETIME>(\d{14})", header)
    accepted_et = accepted_utc = None
    session = None
    if acc_dt:
        accepted_et = datetime.strptime(acc_dt.group(1), "%Y%m%d%H%M%S").replace(tzinfo=ET)
        accepted_utc = accepted_et.astimezone(UTC)
        hm = accepted_et.hour * 60 + accepted_et.minute
        session = ("pre-market" if 4 * 60 <= hm < 9 * 60 + 30 else
                   "market" if hm < 16 * 60 and hm >= 9 * 60 + 30 else
                   "after-hours" if 16 * 60 <= hm < 20 * 60 else "overnight")

    titles = [t.strip() for t in re.findall(r"ITEM INFORMATION:\s*(.+)", header)]
    titles += [f"Item {c}" for c in re.findall(r"<ITEMS>\s*(\d\.\d{2})", header)]
    codes = []
    for t in titles:
        c = item_code(t)
        if c and c not in codes:
            codes.append(c)

    first = header.split("COMPANY DATA:", 1)[1] if "COMPANY DATA:" in header else header
    sic_raw = hfield(first, "STANDARD INDUSTRIAL CLASSIFICATION") or ""
    sic = re.search(r"\[(\d+)\]", sic_raw)

    docs, sizes, main_parts, ex99_parts = [], dict.fromkeys(KINDS, 0), [], []
    for m in DOC_RE.finditer(text):
        d = m.group(1)
        dtype = (re.search(r"<TYPE>([^\n]*)", d) or [None, ""])[1].strip()
        fname = (re.search(r"<FILENAME>([^\n]*)", d) or [None, ""])[1].strip()
        seq = (re.search(r"<SEQUENCE>([^\n]*)", d) or [None, ""])[1].strip()
        body = d.split("<TEXT>", 1)[1] if "<TEXT>" in d else d
        kind = doc_kind(dtype, fname)
        nbytes = len(body)
        sizes[kind] += nbytes
        docs.append({"type": dtype, "sequence": seq, "filename": fname, "kind": kind,
                     "bytes": nbytes, "uuencoded": body.lstrip().startswith("begin ")})
        if kind == "main":
            main_parts.append(html_to_text(body))
        elif kind == "ex99" and sum(map(len, ex99_parts)) < EX99_CAP:
            ex99_parts.append(html_to_text(body))

    main_text = "\n\n".join(main_parts)
    first_item = re.search(r"\bItem\s*\d\.\d{2}", main_text, re.I)
    main_body = main_text[first_item.start():] if first_item else main_text
    ex99_text = "\n\n".join(ex99_parts)[:EX99_CAP]
    accession = hfield(header, "ACCESSION NUMBER") or Path(path).name.split(".")[0]
    filing = {
        "accession": accession,
        "form": hfield(header, "CONFORMED SUBMISSION TYPE"),
        "cik": hfield(first, "CENTRAL INDEX KEY"),
        "company": hfield(first, "COMPANY CONFORMED NAME"),
        "sic": sic.group(1) if sic else None,
        "sic_desc": re.sub(r"\s*\[\d+\]\s*$", "", sic_raw) or None,
        "state_inc": hfield(first, "STATE OF INCORPORATION"),
        "fiscal_year_end": hfield(first, "FISCAL YEAR END"),
        "n_filers": max(1, header.count("COMPANY DATA:")),
        "period": hfield(header, "CONFORMED PERIOD OF REPORT"),
        "filed_date": hfield(header, "FILED AS OF DATE"),
        "accepted_et": accepted_et.isoformat() if accepted_et else None,
        "accepted_utc": accepted_utc,
        "session": session,
        "item_codes": codes,
        "item_titles": titles,
        "unmapped_items": [t for t in titles if item_code(t) is None],
        "n_docs": len(docs),
        "raw_bytes": len(raw),
        **{f"bytes_{k}": v for k, v in sizes.items()},
        "main_text": main_text,
        "main_body": main_body,
        "ex99_text": ex99_text,
        "main_chars": len(main_text),
        "body_chars": len(main_body),
        "ex99_chars": len(ex99_text),
    }
    for d in docs:
        d["accession"] = accession
    return filing, docs


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--src", required=True, help="folder of <accession>.txt.gz files")
    ap.add_argument("--out", required=True, help="folder for the Parquet output")
    ap.add_argument("--limit", type=int, default=0, help="parse only the first N files")
    ap.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) - 1))
    args = ap.parse_args()

    import pandas as pd  # imported here so worker processes start light

    src = Path(args.src).expanduser()
    files = sorted(str(p) for p in src.glob("*.txt.gz"))
    if args.limit:
        files = files[: args.limit]
    if not files:
        sys.exit(f"No .txt.gz files in {src}")
    out = Path(args.out).expanduser()
    out.mkdir(parents=True, exist_ok=True)
    print(f"Parsing {len(files):,} filings with {args.workers} workers ...")

    t0 = time.time()
    filings, documents, failed = [], [], []
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(parse_file, f): f for f in files}
        for i, fut in enumerate(futures, 1):
            try:
                f, d = fut.result()
                filings.append(f)
                documents.extend(d)
            except Exception as exc:  # keep going, report at the end
                failed.append((Path(futures[fut]).name, repr(exc)[:200]))
            if i % 500 == 0 or i == len(files):
                print(f"  {i:,}/{len(files):,}  {time.time() - t0:.0f} s")

    fdf = pd.DataFrame(filings)
    fdf["accepted_utc"] = pd.to_datetime(fdf["accepted_utc"], utc=True)
    ddf = pd.DataFrame(documents)
    fdf.to_parquet(out / "filings_8k.parquet", index=False)
    ddf.to_parquet(out / "documents_8k.parquet", index=False)

    print(f"\nDone in {time.time() - t0:.0f} s: {len(fdf):,} filings, {len(ddf):,} documents -> {out}")
    print(f"Missing acceptance time: {fdf['accepted_et'].isna().sum()}, "
          f"no items: {(fdf['item_codes'].str.len() == 0).sum()}, "
          f"unmapped item titles: {(fdf['unmapped_items'].str.len() > 0).sum()}")
    if failed:
        print(f"{len(failed)} files failed, first few:")
        for name, err in failed[:5]:
            print("  ", name, err)


if __name__ == "__main__":
    main()
