#!/usr/bin/env python3
"""Full-year event study in DuckDB: which 8-Ks move prices, by how much, how fast.

Same method as event_study.py (October pilot), rewritten as SQL so it runs over a
year of minute bars (~100M rows) without loading them into pandas. The SQL is in
code/sql/event_windows.sql; the key step is an ASOF JOIN that finds, for every
filing, the last minute bar before acceptance and the bar 30 minutes after the
market could first react.

The DuckDB database file ($FSR_DATA/gold/fsr.duckdb) keeps the gold tables
(trading_days, day_close, daily_ar, events, event_windows, event_study) for the
other queries and the dashboard.

Writes into <out>: events.parquet, by_item.csv, by_session.csv, by_month.csv,
summary.md, event_by_item.png, event_by_session.png.

Usage:
  python code/analysis/event_study_duckdb.py \
      --filings $FSR_DATA/silver_cloud/filings_timed/filings_timed.parquet \
      --bars "$FSR_DATA/bronze/bars_1min/2024-12-01_2026-01-15" \
      --out results/event_study_2025
"""
import argparse
import os
import re
import sys
import time
from pathlib import Path

import duckdb
import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "ingest"))
from event_study import FOCUS, TITLES, bar_chart  # noqa: E402
from event_bars import cik_to_ticker  # noqa: E402

DATA = Path(os.environ.get("FSR_DATA", "~/Documents/filing-shock-radar/data")).expanduser()
SQL = HERE.parent / "sql" / "event_windows.sql"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--filings", required=True, help="filings_timed Parquet")
    ap.add_argument("--bars", required=True, help="folder of minute-bar Parquet parts")
    ap.add_argument("--out", required=True)
    ap.add_argument("--db", default=str(DATA / "gold" / "fsr.duckdb"))
    ap.add_argument("--year", default="2025", help="report events whose reaction day is in this year")
    ap.add_argument("--min-items", type=int, default=30)
    ap.add_argument("--memory", default="6GB", help="DuckDB memory limit; it spills to disk beyond this")
    args = ap.parse_args()
    out = Path(args.out).expanduser()
    out.mkdir(parents=True, exist_ok=True)
    db = Path(args.db).expanduser()
    db.parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(str(db))
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"SET memory_limit = '{args.memory}'")
    con.execute(f"SET temp_directory = '{db.parent / 'duckdb_tmp'}'")
    tickers = cik_to_ticker(DATA)[["cik", "symbol"]]
    con.register("tickers_df", tickers)
    con.execute("CREATE OR REPLACE TABLE tickers AS SELECT * FROM tickers_df")

    bars = str(Path(args.bars).expanduser() / "*.parquet")
    text = SQL.read_text().replace("{bars}", bars).replace("{filings}", str(Path(args.filings).expanduser()))
    for name, stmt in re.findall(r"-- step: (\w+)\n(.*?)(?=\n-- step: |\Z)", text, flags=re.S):
        t0 = time.time()
        con.execute(stmt)
        n = con.execute(f"SELECT count(*) FROM {name if name != 'prices' else 'event_windows'}").fetchone()[0]
        print(f"  {name:<14} {n:>13,} rows  {time.time() - t0:6.1f} s")

    cover = con.execute(f"""
        SELECT (SELECT count(DISTINCT accession) FROM read_parquet('{Path(args.filings).expanduser()}')
                 WHERE form = '8-K' AND year(accepted_utc) = {args.year}) AS all_8k,
               (SELECT count(*) FROM events WHERE year(react_day) = {args.year}) AS in_universe,
               (SELECT count(*) FROM event_study WHERE year(react_day) = {args.year}) AS with_prices,
               (SELECT count(*) FROM event_study WHERE year(react_day) = {args.year} AND liquid) AS liquid
    """).df().iloc[0]
    ev = con.execute(f"SELECT * FROM event_study WHERE year(react_day) = {args.year}").df()
    ev.to_parquet(out / "events.parquet", index=False)
    liq = ev[ev["liquid"].fillna(False)]

    def summarize(df, key):
        return (df.groupby(key)
                  .agg(n=("accession", "size"),
                       median_ar_1d=("ar_1d", "median"),
                       median_abs_ar_30m=("ar_30m", lambda x: x.abs().median()),
                       median_abs_ar_1d=("ar_1d", lambda x: x.abs().median()),
                       share_abs_ar_1d_over_5pct=("ar_1d", lambda x: (x.abs() > 0.05).mean()),
                       median_ratio_1d=("ratio_1d", "median")))

    ex = liq.explode("item_codes").rename(columns={"item_codes": "item"})
    by_item = summarize(ex, "item").sort_values("median_ratio_1d", ascending=False)
    by_item["title"] = [f"{k}  {TITLES.get(k, '')}" for k in by_item.index]
    by_item.to_csv(out / "by_item.csv")
    by_sess = summarize(liq, "session").sort_values("median_ratio_1d", ascending=False)
    by_sess["title"] = by_sess.index
    by_sess.to_csv(out / "by_session.csv")
    liq = liq.assign(month=pd.to_datetime(liq["react_day"]).dt.strftime("%Y-%m"))
    by_month = summarize(liq, "month")
    by_month.to_csv(out / "by_month.csv")

    shown = by_item[by_item["n"] >= args.min_items]
    bar_chart(shown, "title", "median_ratio_1d", "n",
              f"How unusual is the stock's move after each kind of 8-K? ({args.year})", out / "event_by_item.png", FOCUS)
    bar_chart(by_sess, "title", "median_ratio_1d", "n",
              f"Move after the filing, by when it was filed ({args.year})", out / "event_by_session.png")

    pct = lambda x: f"{x:.1%}"
    lines = [f"# Event study: {args.year} 8-Ks (DuckDB, liquid universe)", "", "## Coverage", "",
             f"- {cover.all_8k:,} 8-Ks accepted in {args.year} (amendments excluded)",
             f"- {cover.in_universe:,} events (company-days; same-day 8-Ks merged) for companies in the minute-bar universe",
             f"- {cover.with_prices:,} with prices around the event; {cover.liquid:,} liquid events used below", "",
             "## By item (dashed line in the chart = the stock's normal day)", "",
             "| Item | n | median 1-day AR | median abs AR 30 min | median abs AR 1 day | abs AR > 5% | vs normal day |",
             "|---|---:|---:|---:|---:|---:|---:|"]
    for _, r in shown.iterrows():
        lines.append(f"| {r['title']} | {r['n']:,} | {pct(r['median_ar_1d'])} | {pct(r['median_abs_ar_30m'])} | "
                     f"{pct(r['median_abs_ar_1d'])} | {pct(r['share_abs_ar_1d_over_5pct'])} | {r['median_ratio_1d']:.1f}× |")
    lines += ["", "## By session", "", "| Session | n | median abs AR 30 min | median abs AR 1 day | vs normal day |",
              "|---|---:|---:|---:|---:|"]
    for k, r in by_sess.iterrows():
        lines.append(f"| {k} | {r['n']:,} | {pct(r['median_abs_ar_30m'])} | {pct(r['median_abs_ar_1d'])} | "
                     f"{r['median_ratio_1d']:.1f}× |")
    lines += ["", "## By month (is the pattern stable?)", "", "| Month | n | median abs AR 1 day | vs normal day |",
              "|---|---:|---:|---:|"]
    for k, r in by_month.iterrows():
        lines.append(f"| {k} | {int(r['n']):,} | {pct(r['median_abs_ar_1d'])} | {r['median_ratio_1d']:.1f}× |")
    big = liq.reindex(liq["ar_1d"].abs().sort_values(ascending=False).index).head(10)
    lines += ["", "## Largest 1-day abnormal moves", "", "| Company | Symbol | Day | Items | Session | 1-day AR |",
              "|---|---|---|---|---|---:|"]
    for _, r in big.iterrows():
        lines.append(f"| {r['company']} | {r['symbol']} | {r['react_day']:%Y-%m-%d} | {', '.join(r['item_codes'])} | "
                     f"{r['session']} | {pct(r['ar_1d'])} |")
    (out / "summary.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
    print(f"\nWritten to {out}; gold tables in {db}")


if __name__ == "__main__":
    main()
