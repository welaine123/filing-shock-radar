#!/usr/bin/env python3
"""Download 1-minute bars from Alpaca, measure the cost, and extrapolate.

Pulls split-adjusted 1-minute bars for a set of symbols over a date range,
writes one Parquet file per month under data/bars_1min/, and reports:
  * rows, API calls, wall time and bytes on disk for this sample
  * what the same pull would take for 500 symbols x 10 years at
    Alpaca's free-plan limit of 200 calls per minute

Bars include pre- and after-market minutes, and these sample symbols are among
the most traded, so the extrapolation is an upper bound.

Usage:
  export APCA_KEY="..."  APCA_SECRET="..."
  python alpaca_bars.py                                   # 10 large caps, Oct 2025
  python alpaca_bars.py --symbols AAPL,MSFT --start 2016-01-01 --end 2016-12-31
"""
import argparse
import json
import os
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import requests

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
DATA = Path(os.environ.get("FSR_DATA", "~/Documents/filing-shock-radar/data")).expanduser()  # bronze data lives outside the repo
URL = "https://data.alpaca.markets/v2/stocks/bars"
DEFAULT = "AAPL,MSFT,NVDA,AMZN,GOOGL,META,TSLA,JPM,XOM,UNH"
CALLS_PER_MIN = 200
PAUSE = 60 / (CALLS_PER_MIN - 10)  # stay a little under the limit

try:
    import pandas as pd
    import pyarrow  # noqa: F401
    HAVE_PARQUET = True
except ImportError:
    HAVE_PARQUET = False


def months(start: date, end: date):
    cur = date(start.year, start.month, 1)
    while cur <= end:
        nxt = date(cur.year + (cur.month == 12), cur.month % 12 + 1, 1)
        yield max(cur, start), min(nxt - timedelta(days=1), end)
        cur = nxt


def fetch_month(s, symbols, a, b, feed, stats):
    params = {"symbols": ",".join(symbols), "timeframe": "1Min",
              "start": f"{a}T00:00:00Z", "end": f"{b}T23:59:59Z",
              "limit": 10000, "adjustment": "all", "feed": feed, "sort": "asc"}
    rows = []
    while True:
        for attempt in range(6):
            r = s.get(URL, params=params, timeout=60)
            stats["calls"] += 1
            time.sleep(PAUSE)
            if r.status_code == 429:
                time.sleep(2 ** attempt * 5)
                continue
            break
        if r.status_code != 200:
            sys.exit(f"Alpaca returned HTTP {r.status_code}: {r.text[:300]}")
        body = r.json()
        for sym, bars in (body.get("bars") or {}).items():
            for bar in bars:
                bar["symbol"] = sym
                rows.append(bar)
        token = body.get("next_page_token")
        if not token:
            return rows
        params["page_token"] = token


def save(rows, path: Path) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    if HAVE_PARQUET:
        df = pd.DataFrame(rows).rename(columns={"t": "ts", "o": "open", "h": "high", "l": "low",
                                                "c": "close", "v": "volume", "n": "trades",
                                                "vw": "vwap"})
        df["ts"] = pd.to_datetime(df["ts"], utc=True)
        df.to_parquet(path.with_suffix(".parquet"), index=False)
        return path.with_suffix(".parquet").stat().st_size
    import gzip
    p = path.with_suffix(".jsonl.gz")
    with gzip.open(p, "wt") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")
    return p.stat().st_size


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--symbols", default=DEFAULT)
    ap.add_argument("--start", default="2025-10-01")
    ap.add_argument("--end", default="2025-10-31")
    ap.add_argument("--feed", default="sip", help="sip (all exchanges) or iex")
    args = ap.parse_args()

    key, secret = os.environ.get("APCA_KEY"), os.environ.get("APCA_SECRET")
    if not key or not secret:
        sys.exit('Set APCA_KEY and APCA_SECRET first (export APCA_KEY="..." APCA_SECRET="...").')
    if "..." in key or not key.isascii() or not secret.isascii():
        sys.exit("APCA_KEY / APCA_SECRET still hold placeholder text; paste your real Alpaca keys.")
    if not HAVE_PARQUET:
        print("pandas/pyarrow not found: saving gzipped JSON lines instead of Parquet.")

    symbols = [x.strip().upper() for x in args.symbols.split(",") if x.strip()]
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    s = requests.Session()
    s.headers.update({"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret})

    stats = {"calls": 0}
    total_rows = total_bytes = 0
    days = set()
    t0 = time.time()
    for a, b in months(start, end):
        rows = fetch_month(s, symbols, a, b, args.feed, stats)
        if not rows:
            print(f"{a:%Y-%m}: no bars")
            continue
        days.update(r["t"][:10] for r in rows)
        size = save(rows, DATA / "bars_1min" / f"{a:%Y-%m}_{len(symbols)}sym")
        total_rows += len(rows)
        total_bytes += size
        print(f"{a:%Y-%m}: {len(rows):>9,} bars  {size / 1024 ** 2:7.1f} MB  "
              f"{stats['calls']} calls so far")
    el = time.time() - t0
    if not total_rows:
        return

    per_sym_day = total_rows / (len(symbols) * len(days))
    target_rows = per_sym_day * 500 * 252 * 10
    target_calls = target_rows / 10000
    target_bytes = total_bytes / total_rows * target_rows
    summary = {
        "symbols": len(symbols), "trading_days": len(days), "rows": total_rows,
        "calls": stats["calls"], "seconds": round(el, 1), "bytes_on_disk": total_bytes,
        "bars_per_symbol_day": round(per_sym_day, 1),
        "sp500_10y_rows_upper_bound": int(target_rows),
        "sp500_10y_calls": int(target_calls),
        "sp500_10y_hours_at_200_calls_per_min": round(target_calls / CALLS_PER_MIN / 60, 1),
        "sp500_10y_gb_on_disk": round(target_bytes / 1024 ** 3, 1),
    }
    (REPO / "results" / "sizing").mkdir(parents=True, exist_ok=True)
    out = REPO / "results" / "sizing" / f"alpaca_bars_{datetime.now():%Y%m%d_%H%M}.json"
    out.write_text(json.dumps(summary, indent=2))
    print(f"\nSample: {total_rows:,} bars, {len(symbols)} symbols x {len(days)} days, "
          f"{stats['calls']} calls, {el:.0f} s, {total_bytes / 1024 ** 2:.1f} MB on disk")
    print(f"Average {per_sym_day:.0f} bars per symbol per day.")
    print(f"500 symbols x 10 years (upper bound): {target_rows / 1e6:,.0f} M bars, "
          f"{target_calls:,.0f} calls, about {summary['sp500_10y_hours_at_200_calls_per_min']} hours "
          f"at 200 calls/min, about {summary['sp500_10y_gb_on_disk']} GB on disk  ->  {out}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")
