#!/usr/bin/env python3
"""Acceptance times for 8-Ks from the SEC submissions API, joined onto silver filings.

EDGAR's daily bulk archives carry only the filing date. The exact acceptance time
(to the second), which decides whether a filing landed before the open, during the
session or after the close, comes from data.sec.gov/submissions/CIK##########.json:
one request per company lists every filing with its acceptanceDateTime.

Steps:
  1. Read the distinct CIKs and the date range from silver filings (Spark output or
     the local parsed Parquet).
  2. Fetch each company's submissions JSON (plus older pages when the range needs
     them), cached under $FSR_DATA/bronze/submissions/ so reruns cost nothing.
  3. Write silver.filing_acceptance: accession, cik, form, filing_date, accepted_utc,
     accepted_et, session, items_api.
  4. Optionally (--filings-out) join it onto the filings and write silver.filings_timed.

The API's acceptanceDateTime ends in "Z"; --check compares it with the
ACCEPTANCE-DATETIME (US/Eastern) in the full-submission headers parsed for October
2025 and prints which reading matches. Result on 114 filings: read as UTC 100%,
as Eastern 0%, so the default is UTC.

Usage:
  export SEC_USER_AGENT="Your Name your@email"
  python code/ingest/sec_acceptance.py --filings $FSR_DATA/silver/filings_8k \
      --out $FSR_DATA/silver/filing_acceptance --filings-out $FSR_DATA/silver/filings_timed
  python code/ingest/sec_acceptance.py --filings $FSR_DATA/parsed/filings_8k.parquet \
      --out /tmp/acc --check $FSR_DATA/parsed/filings_8k.parquet --limit 200
"""
import argparse
import gzip
import json
import os
import sys
import time
from datetime import date
from pathlib import Path

import pandas as pd
import requests

DATA = Path(os.environ.get("FSR_DATA", "~/Documents/filing-shock-radar/data")).expanduser()
API = "https://data.sec.gov/submissions/{name}"
PAUSE = 0.125  # about 8 requests per second; the SEC allows 10
FORMS = {"8-K", "8-K/A"}
ET = "America/New_York"


def fetch(session, name, cache_dir: Path):
    cache = cache_dir / f"{name}.gz"
    if cache.exists():
        return json.loads(gzip.decompress(cache.read_bytes()))
    for attempt in range(6):
        r = session.get(API.format(name=name), timeout=60)
        time.sleep(PAUSE)
        if r.status_code == 404:
            return None
        if r.status_code in (429, 500, 502, 503, 504):
            time.sleep(2 ** attempt * 2)
            continue
        r.raise_for_status()
        cache.write_bytes(gzip.compress(r.content))
        return r.json()
    r.raise_for_status()


def rows_from(block: dict, cik: str):
    keys = ["accessionNumber", "filingDate", "acceptanceDateTime", "form", "items"]
    cols = {k: block.get(k, []) for k in keys}
    for acc, fd, adt, form, items in zip(*(cols[k] for k in keys)):
        if form in FORMS:
            yield {"accession": acc, "cik": cik, "form": form, "filing_date": fd,
                   "acceptance_raw": adt, "items_api": items}


def company_rows(session, cik: str, start: date, cache_dir: Path):
    doc = fetch(session, f"CIK{cik}.json", cache_dir)
    if not doc:
        return []
    out = list(rows_from(doc.get("filings", {}).get("recent", {}), cik))
    for page in doc.get("filings", {}).get("files", []):
        if page.get("filingTo", "9999") >= start.isoformat():  # older page still covers the range
            older = fetch(session, page["name"], cache_dir)
            if older:
                out += list(rows_from(older, cik))
    return out


def read_filings(path: Path) -> pd.DataFrame:
    cols = ["accession", "cik", "filed_date"]
    try:
        return pd.read_parquet(path, columns=cols)
    except Exception:
        return pd.read_parquet(path, columns=["accession", "cik"]).assign(filed_date=None)


def to_times(raw: pd.Series, basis: str) -> pd.Series:
    """Parse acceptanceDateTime under one reading of its clock."""
    naive = pd.to_datetime(raw.str.replace("Z", "", regex=False), errors="coerce")
    if basis == "utc":
        return naive.dt.tz_localize("UTC")
    return naive.dt.tz_localize(ET, ambiguous="NaT", nonexistent="NaT").dt.tz_convert("UTC")


def session_of(utc: pd.Series) -> pd.Series:
    et = utc.dt.tz_convert(ET)
    m = et.dt.hour * 60 + et.dt.minute
    return pd.Series(pd.NA, index=utc.index, dtype="object").mask(
        m.between(240, 569), "pre-market").mask(m.between(570, 959), "market").mask(
        m.between(960, 1199), "after-hours").mask((m < 240) | (m >= 1200), "overnight").where(utc.notna())


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--filings", required=True, help="silver filings: Parquet file or folder (needs accession, cik)")
    ap.add_argument("--out", required=True, help="output Parquet folder for silver.filing_acceptance")
    ap.add_argument("--filings-out", help="also write filings joined with acceptance times here")
    ap.add_argument("--check", help="parsed full-submission filings with header acceptance times, to verify the clock")
    ap.add_argument("--basis", choices=["auto", "utc", "et"], default="auto",
                    help="how to read acceptanceDateTime; auto = decide from --check")
    ap.add_argument("--limit", type=int, default=0, help="only the first N companies (test)")
    args = ap.parse_args()
    ua = os.environ.get("SEC_USER_AGENT", "").strip()
    if not ua or not ua.isascii() or "@" not in ua:
        sys.exit('Set SEC_USER_AGENT, e.g. export SEC_USER_AGENT="Your Name your@email"')

    filings = read_filings(Path(args.filings).expanduser())
    filings = filings[filings["cik"].astype(str).str.isdigit()].copy()
    filings["cik"] = filings["cik"].astype(str).str.zfill(10)
    ciks = sorted(filings["cik"].unique())
    if args.limit:
        ciks = ciks[: args.limit]
    fd = pd.to_datetime(filings["filed_date"], format="%Y%m%d", errors="coerce")
    start = (fd.min() if fd.notna().any() else pd.Timestamp("2016-01-01")).date()
    cache_dir = DATA / "bronze" / "submissions"
    cache_dir.mkdir(parents=True, exist_ok=True)
    print(f"{len(filings):,} filings, {len(ciks):,} companies, from {start}")

    s = requests.Session()
    s.headers.update({"User-Agent": ua, "Accept-Encoding": "gzip, deflate"})
    rows, t0 = [], time.time()
    for i, cik in enumerate(ciks, 1):
        rows += company_rows(s, cik, start, cache_dir)
        if i % 250 == 0 or i == len(ciks):
            print(f"  {i:,}/{len(ciks):,} companies, {len(rows):,} 8-K rows, {(time.time() - t0) / 60:.1f} min")
    acc = pd.DataFrame(rows).drop_duplicates("accession")
    wanted = set(filings["accession"])
    acc = acc[acc["accession"].isin(wanted)].copy()

    basis = args.basis
    if args.check:
        hdr = pd.read_parquet(Path(args.check).expanduser(), columns=["accession", "accepted_utc"])
        hdr["accepted_utc"] = pd.to_datetime(hdr["accepted_utc"], utc=True)
        m = acc.merge(hdr, on="accession", how="inner")
        agree = {b: (to_times(m["acceptance_raw"], b) == m["accepted_utc"]).mean() for b in ("utc", "et")}
        print(f"Clock check on {len(m):,} filings with header times: "
              f"read as UTC matches {agree['utc']:.1%}, read as US/Eastern matches {agree['et']:.1%}")
        if basis == "auto":
            basis = max(agree, key=agree.get)
    if basis == "auto":
        basis = "utc"
        print("No --check given; reading acceptanceDateTime as UTC "
              "(verified Nov 2026: 114 of 114 Oct 2025 filings matched their header times as UTC, 0 as Eastern).")
    acc["accepted_utc"] = to_times(acc["acceptance_raw"], basis)
    acc["accepted_et"] = acc["accepted_utc"].dt.tz_convert(ET).dt.strftime("%Y-%m-%dT%H:%M:%S%z")
    acc["session"] = session_of(acc["accepted_utc"])
    acc["clock_basis"] = basis
    out = Path(args.out).expanduser()
    out.mkdir(parents=True, exist_ok=True)
    acc.to_parquet(out / "part-0.parquet", index=False)
    cover = len(acc) / max(1, len(filings))
    print(f"\nAcceptance times for {len(acc):,} of {len(filings):,} filings ({cover:.1%}), clock read as {basis} -> {out}")

    if args.filings_out:
        import duckdb
        fo = Path(args.filings_out).expanduser()
        fo.mkdir(parents=True, exist_ok=True)
        src = Path(args.filings).expanduser()
        src_glob = str(src / "**" / "*.parquet") if src.is_dir() else str(src)
        duckdb.sql(f"""
            COPY (
              SELECT f.* EXCLUDE (accepted_utc, accepted_et, session),
                     a.accepted_utc, a.accepted_et, a.session
              FROM read_parquet('{src_glob}', hive_partitioning = true) f
              LEFT JOIN read_parquet('{out / "part-0.parquet"}') a USING (accession)
            ) TO '{fo / "filings_timed.parquet"}' (FORMAT parquet)
        """)
        n = duckdb.sql(f"SELECT count(*), count(accepted_utc) FROM '{fo / 'filings_timed.parquet'}'").fetchall()[0]
        print(f"Joined: {n[0]:,} filings, {n[1]:,} with an acceptance time -> {fo / 'filings_timed.parquet'}")


if __name__ == "__main__":
    main()
