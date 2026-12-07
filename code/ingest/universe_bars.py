#!/usr/bin/env python3
"""Price bars for the full-year event study: daily bars for every filer, minute bars
for the most-traded ones.

A whole year of 1-minute bars for every 8-K filer would be several hundred million
rows, most of them for stocks that barely trade. So:

  1. Map each filer's CIK to its ticker (SEC company_tickers.json, cached).
  2. Download DAILY bars for every mapped symbol plus SPY (a few hundred calls).
     -> bronze/bars_daily/bars_daily_<start>_<end>.parquet
  3. Rank symbols by median daily dollar volume (close x volume) and keep the top N
     (default 1,000) plus SPY: the "liquid universe".
     -> ref/liquid_universe.csv
  4. Download 1-MINUTE bars for that universe, keep the regular session only
     (9:30-16:00 ET, which is all the event study reads), in small resumable parts.
     -> bronze/bars_1min/<start>_<end>/part_####.parquet

Rerunning skips parts already on disk, so an interrupted night run just continues.

Usage:
  export SEC_USER_AGENT="Your Name your@email"  APCA_KEY=...  APCA_SECRET=...
  python code/ingest/universe_bars.py --filings $FSR_DATA/silver_cloud/filings_timed/filings_timed.parquet \
      --start 2024-12-01 --end 2026-01-15 --top 1000
  python code/ingest/universe_bars.py ... --top 20      # quick test first
"""
import argparse
import os
import sys
import time
from pathlib import Path

import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from event_bars import cik_to_ticker  # noqa: E402  (same CIK -> ticker rule as before)

DATA = Path(os.environ.get("FSR_DATA", "~/Documents/filing-shock-radar/data")).expanduser()
BARS_URL = "https://data.alpaca.markets/v2/stocks/bars"
PAUSE = 60 / 190          # stay under Alpaca's 200 calls per minute
ET = "America/New_York"


def fetch(session, symbols, start, end, timeframe, stats):
    """All bars for these symbols between start and end, as a DataFrame."""
    params = {"symbols": ",".join(symbols), "timeframe": timeframe,
              "start": f"{start}T00:00:00Z", "end": f"{end}T23:59:59Z",
              "limit": 10000, "adjustment": "all", "feed": "sip", "sort": "asc"}
    frames = []
    while True:
        for attempt in range(8):
            try:
                r = session.get(BARS_URL, params=params, timeout=(10, 90))
            except requests.RequestException:
                time.sleep(min(120, 2 ** attempt * 5))
                continue
            stats["calls"] += 1
            time.sleep(PAUSE)
            if r.status_code == 429 or r.status_code >= 500:
                time.sleep(min(120, 2 ** attempt * 5))
                continue
            break
        else:
            sys.exit("Alpaca kept failing; rerun later and it will resume.")
        if r.status_code == 400 and len(symbols) > 1:      # one bad symbol fails the batch
            half = len(symbols) // 2
            return pd.concat([fetch(session, symbols[:half], start, end, timeframe, stats),
                              fetch(session, symbols[half:], start, end, timeframe, stats)])
        if r.status_code == 400:
            stats["skipped"].append(symbols[0])
            return pd.DataFrame()
        if r.status_code != 200:
            sys.exit(f"Alpaca HTTP {r.status_code}: {r.text[:300]}")
        body = r.json()
        for sym, bars in (body.get("bars") or {}).items():
            if bars:
                d = pd.DataFrame(bars)
                d.insert(0, "symbol", sym)
                frames.append(d)
        token = body.get("next_page_token")
        if not token:
            break
        params["page_token"] = token
    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames, ignore_index=True).rename(columns={
        "t": "ts", "o": "open", "h": "high", "l": "low", "c": "close", "v": "volume", "n": "trades", "vw": "vwap"})
    df["ts"] = pd.to_datetime(df["ts"], utc=True)
    return df[["symbol", "ts", "open", "high", "low", "close", "volume", "trades", "vwap"]]


def regular_session(df: pd.DataFrame) -> pd.DataFrame:
    et = df["ts"].dt.tz_convert(ET)
    m = et.dt.hour * 60 + et.dt.minute
    return df[(m >= 570) & (m < 960) & (et.dt.weekday < 5)]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--filings", required=True, help="filings_timed Parquet (needs cik)")
    ap.add_argument("--start", required=True, help="first bar date, e.g. 2024-12-01 (room for a baseline)")
    ap.add_argument("--end", required=True, help="last bar date, e.g. 2026-01-15")
    ap.add_argument("--top", type=int, default=1000, help="minute bars for this many most-traded symbols")
    ap.add_argument("--batch", type=int, default=10, help="symbols per minute-bar part (memory)")
    args = ap.parse_args()
    key, secret = os.environ.get("APCA_KEY"), os.environ.get("APCA_SECRET")
    if not key or not secret or "..." in key:
        sys.exit("Set APCA_KEY and APCA_SECRET to your real Alpaca keys.")

    f = pd.read_parquet(Path(args.filings).expanduser(), columns=["cik"])
    t = cik_to_ticker(DATA)
    symbols = sorted(set(t.loc[t["cik"].isin(set(f["cik"])), "symbol"]) | {"SPY"})
    print(f"{f['cik'].nunique():,} filers -> {len(symbols):,} symbols with a ticker")

    s = requests.Session()
    s.headers.update({"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret})
    stats = {"calls": 0, "skipped": []}
    t0 = time.time()

    # Step 2: daily bars for everyone.
    ddir = DATA / "bronze" / "bars_daily"
    ddir.mkdir(parents=True, exist_ok=True)
    daily_path = ddir / f"bars_daily_{args.start}_{args.end}.parquet"
    if daily_path.exists():
        daily = pd.read_parquet(daily_path)
        print(f"Daily bars already on disk: {len(daily):,} rows")
    else:
        parts = []
        for i in range(0, len(symbols), 200):
            parts.append(fetch(s, symbols[i:i + 200], args.start, args.end, "1Day", stats))
            print(f"  daily bars: {min(i + 200, len(symbols)):,}/{len(symbols):,} symbols, {stats['calls']} calls")
        daily = pd.concat(parts, ignore_index=True)
        daily.to_parquet(daily_path, index=False)
        print(f"Daily bars: {len(daily):,} rows for {daily['symbol'].nunique():,} symbols -> {daily_path}")

    # Step 3: the liquid universe.
    dv = (daily.assign(dollar_vol=daily["close"] * daily["volume"])
               .groupby("symbol")
               .agg(days=("ts", "size"), median_dollar_vol=("dollar_vol", "median"))
               .query("days >= 100")
               .sort_values("median_dollar_vol", ascending=False))
    universe = list(dv.head(args.top).index)
    if "SPY" not in universe:
        universe.append("SPY")
    dv["in_universe"] = dv.index.isin(universe)
    (DATA / "ref").mkdir(exist_ok=True)
    dv.to_csv(DATA / "ref" / "liquid_universe.csv")
    cut = dv.loc[dv["in_universe"] & (dv.index != "SPY"), "median_dollar_vol"].min()
    print(f"Liquid universe: {len(universe):,} symbols (median daily dollar volume >= ${cut / 1e6:,.1f}M)")

    # Step 4: minute bars for the universe, regular session only.
    mdir = DATA / "bronze" / "bars_1min" / f"{args.start}_{args.end}"
    mdir.mkdir(parents=True, exist_ok=True)
    batches = [universe[i:i + args.batch] for i in range(0, len(universe), args.batch)]
    rows_total = 0
    for i, batch in enumerate(batches, 1):
        part = mdir / f"part_{i:04d}.parquet"
        if part.exists():
            continue
        df = regular_session(fetch(s, batch, args.start, args.end, "1Min", stats))
        df.to_parquet(part, index=False)
        rows_total += len(df)
        el = (time.time() - t0) / 60
        print(f"  minute bars part {i}/{len(batches)}: {len(df):,} rows, {stats['calls']:,} calls, "
              f"{el:.0f} min, about {el / i * (len(batches) - i):.0f} min left")

    size = sum(p.stat().st_size for p in mdir.glob("*.parquet")) / 2**30
    print(f"\nMinute bars: {len(list(mdir.glob('*.parquet')))} parts, {size:.2f} GB -> {mdir}")
    print(f"{stats['calls']:,} Alpaca calls this run, {(time.time() - t0) / 60:.0f} min")
    if stats["skipped"]:
        print(f"Alpaca rejected {len(stats['skipped'])} symbols, e.g. {stats['skipped'][:10]}")


if __name__ == "__main__":
    main()
