#!/usr/bin/env python3
"""Measure SEC EDGAR from the SEC itself.

Three steps, each writes a CSV into results/:

  index     Download EDGAR's quarterly master index (one file per quarter) and
            count filings by form type. Also keeps the list of every 8-K, which
            the slice step uses.                    -> results/filing_counts.csv
  feedsize  Read the directory listing of EDGAR's bulk archive
            (sec.gov/Archives/edgar/Feed/), which holds one .tar.gz per day with
            every filing's full text, and add up the file sizes. Downloads no
            archives, only listings.                -> results/feed_sizes.csv
  slice     Download the full text of every 8-K filed in one month, store it
            gzipped under data/edgar_slice/, and measure it. Prints the
            extrapolation to all 8-Ks in the years you indexed.
                                                    -> results/slice_<month>.csv

The SEC allows at most 10 requests per second; this script stays near 8.

Usage:
  export SEC_USER_AGENT="Your Name your@email"
  python measure_edgar.py index    --years 2016-2025
  python measure_edgar.py feedsize --years 2016-2025
  python measure_edgar.py slice    --month 2025-10 --max 200   # quick test
  python measure_edgar.py slice    --month 2025-10             # the whole month
"""
import argparse
import csv
import gzip
import os
import re
import sys
import time
from collections import Counter
from datetime import date
from pathlib import Path

import requests

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
DATA = Path(os.environ.get("FSR_DATA", "~/Documents/filing-shock-radar/data")).expanduser()  # bronze data lives outside the repo
RESULTS = REPO / "results" / "sizing"
INDEX_DIR = DATA / "index"
ARCHIVES = "https://www.sec.gov/Archives/"
PAUSE = 0.125  # seconds between requests (about 8 per second)
FORMS = ["8-K", "8-K/A", "10-K", "10-Q", "4", "13F-HR"]


def session() -> requests.Session:
    ua = os.environ.get("SEC_USER_AGENT", "").strip()
    if not ua:
        sys.exit('Set SEC_USER_AGENT first, e.g.  export SEC_USER_AGENT="Your Name your@email"')
    s = requests.Session()
    s.headers.update({"User-Agent": ua, "Accept-Encoding": "gzip, deflate"})
    return s


def get(s: requests.Session, url: str, **kw) -> requests.Response:
    for attempt in range(6):
        try:
            r = s.get(url, timeout=120, **kw)
        except requests.RequestException:
            time.sleep(2 ** attempt)
            continue
        if r.status_code in (429, 500, 502, 503, 504):
            time.sleep(2 ** attempt * 2)
            continue
        time.sleep(PAUSE)
        return r
    r.raise_for_status()
    return r


def quarters(years: str):
    a, _, b = years.partition("-")
    first, last = int(a), int(b or a)
    today = date.today()
    current_q = (today.year, (today.month - 1) // 3 + 1)
    for y in range(first, last + 1):
        for q in range(1, 5):
            if (y, q) <= current_q:
                yield y, q


def parse_master(text: str):
    """Rows of (cik, company, form, date_filed, filename) from a master.idx file."""
    lines = text.splitlines()
    start = next((i for i, l in enumerate(lines) if l.startswith("-----")), -1) + 1
    for line in lines[start:]:
        parts = line.split("|")
        if len(parts) == 5 and parts[0].strip().isdigit():
            yield [p.strip() for p in parts]


def load_master(s, y, q) -> str:
    """Master index text for one quarter, cached under data/index/."""
    INDEX_DIR.mkdir(parents=True, exist_ok=True)
    cache = INDEX_DIR / f"master_{y}Q{q}.idx.gz"
    if cache.exists():
        return gzip.decompress(cache.read_bytes()).decode("latin-1")
    base = f"{ARCHIVES}edgar/full-index/{y}/QTR{q}/"
    r = get(s, base + "master.gz")
    if r.status_code == 200 and r.content[:2] == b"\x1f\x8b":
        raw = gzip.decompress(r.content)
    else:
        r = get(s, base + "master.idx")
        r.raise_for_status()
        raw = r.content
    cache.write_bytes(gzip.compress(raw))
    return raw.decode("latin-1")


def cmd_index(args):
    s = session()
    RESULTS.mkdir(parents=True, exist_ok=True)
    out = RESULTS / "filing_counts.csv"
    with out.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["year", "quarter", "all_filings"] + FORMS)
        total = Counter()
        for y, q in quarters(args.years):
            rows = list(parse_master(load_master(s, y, q)))
            c = Counter(r[2] for r in rows)
            w.writerow([y, q, len(rows)] + [c.get(k, 0) for k in FORMS])
            total["all"] += len(rows)
            for k in FORMS:
                total[k] += c.get(k, 0)
            print(f"{y} Q{q}: {len(rows):>8,} filings   8-K {c.get('8-K', 0):>6,}")
    print(f"\nTotal {args.years}: {total['all']:,} filings, {total['8-K']:,} 8-Ks, "
          f"{total['8-K/A']:,} 8-K/As  ->  {out}")


SIZE_RE = re.compile(r"^\s*([\d.]+)\s*([KMGT]?B?)\s*$", re.I)
UNITS = {"": 1, "B": 1, "K": 1024, "KB": 1024, "M": 1024 ** 2, "MB": 1024 ** 2,
         "G": 1024 ** 3, "GB": 1024 ** 3, "T": 1024 ** 4, "TB": 1024 ** 4}


def to_bytes(v):
    if isinstance(v, (int, float)):
        return float(v)
    m = SIZE_RE.match(str(v or ""))
    if not m:
        return None
    return float(m.group(1)) * UNITS[m.group(2).upper()]


def cmd_feedsize(args):
    s = session()
    RESULTS.mkdir(parents=True, exist_ok=True)
    out = RESULTS / "feed_sizes.csv"
    grand = 0.0
    with out.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["year", "quarter", "daily_files", "compressed_bytes", "unparsed_sizes"])
        for y, q in quarters(args.years):
            r = get(s, f"{ARCHIVES}edgar/Feed/{y}/QTR{q}/index.json")
            if r.status_code != 200:
                print(f"{y} Q{q}: listing not available (HTTP {r.status_code})")
                continue
            items = r.json().get("directory", {}).get("item", [])
            files = [i for i in items if str(i.get("name", "")).endswith((".tar.gz", ".tgz", ".gz"))]
            sizes = [to_bytes(i.get("size")) for i in files]
            known = sum(x for x in sizes if x is not None)
            unparsed = sum(x is None for x in sizes)
            grand += known
            w.writerow([y, q, len(files), int(known), unparsed])
            note = f"  ({unparsed} sizes unreadable)" if unparsed else ""
            print(f"{y} Q{q}: {len(files):>3} daily archives  {known / 1024 ** 3:8.1f} GB compressed{note}")
    print(f"\nTotal compressed full-text archive, {args.years}: {grand / 1024 ** 4:.2f} TB  ->  {out}")


def cmd_slice(args):
    s = session()
    y, m = (int(x) for x in args.month.split("-"))
    q = (m - 1) // 3 + 1
    prefix = f"{y}-{m:02d}"
    rows = [r for r in parse_master(load_master(s, y, q))
            if r[2] == "8-K" and r[3].startswith(prefix)]
    rows.sort(key=lambda r: r[3])
    if args.max:
        rows = rows[: args.max]
    dest = DATA / "edgar_slice" / prefix
    dest.mkdir(parents=True, exist_ok=True)
    RESULTS.mkdir(parents=True, exist_ok=True)
    out = RESULTS / f"slice_{prefix}.csv"
    print(f"{len(rows):,} 8-Ks filed in {prefix}; saving to {dest}")

    t0 = time.time()
    raw_total = gz_total = n = 0
    with out.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["accession", "cik", "company", "date_filed", "raw_bytes", "gz_bytes"])
        for i, (cik, company, form, filed, filename) in enumerate(rows, 1):
            acc = Path(filename).stem
            target = dest / f"{acc}.txt.gz"
            if target.exists():
                raw = len(gzip.decompress(target.read_bytes()))
            else:
                r = get(s, ARCHIVES + filename)
                if r.status_code != 200:
                    print(f"  skip {acc}: HTTP {r.status_code}")
                    continue
                raw = len(r.content)
                target.write_bytes(gzip.compress(r.content, compresslevel=6))
            gz = target.stat().st_size
            raw_total += raw
            gz_total += gz
            n += 1
            w.writerow([acc, cik, company, filed, raw, gz])
            if i % 100 == 0 or i == len(rows):
                el = time.time() - t0
                print(f"  {i:>6,}/{len(rows):,}  {raw_total / 1024 ** 3:6.2f} GB raw  "
                      f"{el / 60:5.1f} min  ({i / max(el, 1e-9):.1f} files/s)")

    if not n:
        return
    avg = raw_total / n
    print(f"\nSlice {prefix}: {n:,} 8-Ks, {raw_total / 1024 ** 3:.2f} GB raw text "
          f"({gz_total / 1024 ** 3:.2f} GB gzipped), average {avg / 1024:.0f} KB per filing  ->  {out}")
    counts = RESULTS / "filing_counts.csv"
    if counts.exists():
        with counts.open() as f:
            data = list(csv.DictReader(f))
        k8 = sum(int(r["8-K"]) for r in data)
        span = f"{data[0]['year']}-{data[-1]['year']}"
        print(f"Extrapolation: {k8:,} 8-Ks in {span} x {avg / 1024:.0f} KB "
              f"= about {k8 * avg / 1024 ** 3:,.0f} GB of 8-K full text")
    else:
        print("Run the index step to extrapolate to all years.")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("index", help="count filings by form type per quarter")
    p.add_argument("--years", default="2016-2025")
    p.set_defaults(func=cmd_index)
    p = sub.add_parser("feedsize", help="sum the sizes of the daily full-text archives")
    p.add_argument("--years", default="2016-2025")
    p.set_defaults(func=cmd_feedsize)
    p = sub.add_parser("slice", help="download one month of 8-K full text and measure it")
    p.add_argument("--month", default="2025-10", help="YYYY-MM")
    p.add_argument("--max", type=int, default=0, help="stop after this many filings (0 = all)")
    p.set_defaults(func=cmd_slice)
    args = ap.parse_args()
    args.func(args)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped. Run the same command again to resume; finished files are kept.")
