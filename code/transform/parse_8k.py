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
import os
import re
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from edgar_parse import parse_submission  # shared with the Spark job


def parse_file(path: str):
    raw = gzip.decompress(Path(path).read_bytes())
    return parse_submission(raw.decode("latin-1"), len(raw), Path(path).name.split(".")[0])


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
