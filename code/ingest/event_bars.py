#!/usr/bin/env python3
"""Download 1-minute bars for every company in the parsed 8-Ks, plus SPY.

1. Maps each filer's CIK to its ticker with the SEC's own list
   (sec.gov/files/company_tickers.json, cached in data/ref/).
2. Downloads split-adjusted 1-minute bars (all US exchanges, "sip" feed) from
   Alpaca for those tickers and SPY, from a few trading days before the first
   filing to a few after the last, in batches of symbols.
3. Writes data/bars_events/bars_<start>_<end>.parquet (symbol, ts, OHLCV, trades,
   vwap) and data/ref/cik_ticker.csv (which filings got a ticker).

Usage:
  export SEC_USER_AGENT="Your Name your@email"  APCA_KEY=...  APCA_SECRET=...
  python event_bars.py --parsed ~/Documents/filing-shock-radar/data/parsed \
                       --data ~/Documents/filing-shock-radar/data
"""
import argparse
import json
import os
import sys
import time
from datetime import timedelta
from pathlib import Path

import pandas as pd
import requests

BARS_URL = "https://data.alpaca.markets/v2/stocks/bars"
TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
PAUSE = 60 / 190  # stay under 200 calls per minute
BATCH = 100       # symbols per request


def cik_to_ticker(data: Path) -> pd.DataFrame:
    ref = data / "ref"
    ref.mkdir(parents=True, exist_ok=True)
    cache = ref / "company_tickers.json"
    if not cache.exists():
        ua = os.environ.get("SEC_USER_AGENT", "").strip()
        if not ua or not ua.isascii():
            sys.exit('Set SEC_USER_AGENT, e.g. export SEC_USER_AGENT="Your Name your@email"')
        r = requests.get(TICKERS_URL, headers={"User-Agent": ua}, timeout=60)
        r.raise_for_status()
        cache.write_bytes(r.content)
    rows = json.loads(cache.read_text()).values()
    t = pd.DataFrame(rows).rename(columns={"cik_str": "cik_int", "title": "sec_title"})
    # The SEC lists a company's main ticker first; keep that one.
    t = t.drop_duplicates("cik_int", keep="first")
    t["cik"] = t["cik_int"].astype(int).map(lambda x: f"{x:010d}")
    t["symbol"] = t["ticker"].str.upper().str.replace("-", ".", regex=False)
    return t[["cik", "symbol", "sec_title"]]


def fetch(session, symbols, start, end, stats):
    """All 1-minute bars for these symbols between start and end (dates)."""
    params = {"symbols": ",".join(symbols), "timeframe": "1Min",
              "start": f"{start}T00:00:00Z", "end": f"{end}T23:59:59Z",
              "limit": 10000, "adjustment": "all", "feed": "sip", "sort": "asc"}
    rows = []
    while True:
        for attempt in range(6):
            r = session.get(BARS_URL, params=params, timeout=60)
            stats["calls"] += 1
            time.sleep(PAUSE)
            if r.status_code == 429 or r.status_code >= 500:
                time.sleep(2 ** attempt * 5)
                continue
            break
        if r.status_code == 400 and len(symbols) > 1:
            # One bad symbol fails the whole batch: split and retry.
            half = len(symbols) // 2
            return (fetch(session, symbols[:half], start, end, stats)
                    + fetch(session, symbols[half:], start, end, stats))
        if r.status_code == 400:
            stats["skipped"].append(symbols[0])
            return []
        if r.status_code != 200:
            sys.exit(f"Alpaca HTTP {r.status_code}: {r.text[:300]}")
        body = r.json()
        for sym, bars in (body.get("bars") or {}).items():
            for b in bars:
                rows.append((sym, b["t"], b["o"], b["h"], b["l"], b["c"], b["v"], b.get("n"), b.get("vw")))
        token = body.get("next_page_token")
        if not token:
            return rows
        params["page_token"] = token


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--parsed", required=True, help="folder with filings_8k.parquet")
    ap.add_argument("--data", required=True, help="data folder (ref/ and bars_events/ go here)")
    ap.add_argument("--pad-days", type=int, default=7, help="calendar days of bars before and after")
    args = ap.parse_args()
    key, secret = os.environ.get("APCA_KEY"), os.environ.get("APCA_SECRET")
    if not key or not secret or "..." in key:
        sys.exit("Set APCA_KEY and APCA_SECRET to your real Alpaca keys.")

    data = Path(args.data).expanduser()
    f = pd.read_parquet(Path(args.parsed).expanduser() / "filings_8k.parquet",
                        columns=["accession", "cik", "company", "accepted_utc"])
    t = cik_to_ticker(data)
    m = f.merge(t, on="cik", how="left")
    m[["accession", "cik", "company", "symbol", "sec_title"]].to_csv(data / "ref" / "cik_ticker.csv", index=False)
    have = m["symbol"].notna()
    print(f"{have.sum():,} of {len(m):,} filings ({have.mean():.0%}) map to a ticker; "
          f"{m.loc[have, 'symbol'].nunique():,} distinct symbols.")

    symbols = sorted(set(m.loc[have, "symbol"]) | {"SPY"})
    ts = pd.to_datetime(f["accepted_utc"], utc=True)
    start = (ts.min() - timedelta(days=args.pad_days)).date()
    end = (ts.max() + timedelta(days=args.pad_days)).date()
    out_dir = data / "bars_events"
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"bars_{start}_{end}.parquet"
    part_dir = out_dir / f"parts_{start}_{end}"
    part_dir.mkdir(exist_ok=True)

    s = requests.Session()
    s.headers.update({"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret})
    stats = {"calls": 0, "skipped": []}
    t0 = time.time()
    cols = ["symbol", "ts", "open", "high", "low", "close", "volume", "trades", "vwap"]
    batches = [symbols[i:i + BATCH] for i in range(0, len(symbols), BATCH)]
    for i, batch in enumerate(batches, 1):
        part = part_dir / f"part_{i:03d}.parquet"
        if part.exists():  # resume after an interruption
            continue
        rows = fetch(s, batch, start, end, stats)
        pd.DataFrame(rows, columns=cols).to_parquet(part, index=False)
        print(f"  batch {i}/{len(batches)}: {len(rows):,} bars, {stats['calls']} calls, "
              f"{(time.time() - t0) / 60:.1f} min")

    df = pd.concat([pd.read_parquet(p) for p in sorted(part_dir.glob("part_*.parquet"))], ignore_index=True)
    df["ts"] = pd.to_datetime(df["ts"], utc=True)
    df.to_parquet(out, index=False)
    got = df["symbol"].nunique()
    print(f"\n{len(df):,} bars for {got:,} of {len(symbols):,} symbols, {start} to {end}, "
          f"{stats['calls']} calls this run, {out.stat().st_size / 2**20:.0f} MB -> {out}")
    if stats["skipped"]:
        print(f"Alpaca rejected {len(stats['skipped'])} symbols, e.g. {stats['skipped'][:10]}")
    print("\nNext step, copy and run:")
    tick_csv = data / "ref" / "cik_ticker.csv"
    print(f'python code/analysis/event_study.py --parsed "{Path(args.parsed).expanduser()}" --bars "{out}" '
          f'--tickers "{tick_csv}" --out results/event_study')


if __name__ == "__main__":
    main()
