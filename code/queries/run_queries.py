#!/usr/bin/env python3
"""Run the five analysis queries (q1-q5 *.sql) against the gold DuckDB and save results.

Each query's text and its result table go to results/queries/<name>.md, with the time
it took, so the repo shows what was asked and what came back.

Usage:
  python code/queries/run_queries.py                       # all five
  python code/queries/run_queries.py q3_reaction_speed     # one
"""
import os
import sys
import time
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
DATA = Path(os.environ.get("FSR_DATA", "~/Documents/filing-shock-radar/data")).expanduser()
DB = Path(os.environ.get("FSR_DB", DATA / "gold" / "fsr.duckdb"))
FILINGS = Path(os.environ.get("FSR_FILINGS", DATA / "silver_cloud" / "filings_timed" / "filings_timed.parquet"))
OUT = REPO / "results" / "queries"


def md_table(cols, rows, limit=40):
    def fmt(v):
        if v is None:
            return ""
        if isinstance(v, float):
            return f"{v:,.4g}" if abs(v) < 1000 else f"{v:,.0f}"
        if isinstance(v, int):
            return f"{v:,}"
        return str(v).replace("|", "/")
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    lines += ["| " + " | ".join(fmt(v) for v in r) + " |" for r in rows[:limit]]
    if len(rows) > limit:
        lines.append(f"\n({len(rows):,} rows; first {limit} shown)")
    return "\n".join(lines)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(DB), read_only=True)
    con.execute("SET TimeZone = 'UTC'")
    tmp = DB.parent / "duckdb_tmp"
    tmp.mkdir(exist_ok=True)
    con.execute(f"SET temp_directory = '{tmp}'")
    con.execute(f"CREATE TEMP VIEW filings AS SELECT * FROM read_parquet('{FILINGS}')")
    wanted = set(sys.argv[1:])
    for path in sorted(HERE.glob("q*.sql")):
        if wanted and path.stem not in wanted:
            continue
        sql = path.read_text().replace("{watchlist}", str(REPO / "config" / "watchlist.csv"))
        t0 = time.time()
        cur = con.execute(sql)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        secs = time.time() - t0
        title = sql.splitlines()[0].lstrip("- ")
        (OUT / f"{path.stem}.md").write_text(
            f"# {title}\n\n```sql\n{sql.strip()}\n```\n\n{len(rows):,} rows in {secs:.2f} s\n\n"
            f"{md_table(cols, rows)}\n")
        print(f"\n== {path.stem}  ({len(rows):,} rows, {secs:.2f} s)\n{md_table(cols, rows, 20)}")
    print(f"\nSaved to {OUT}")


if __name__ == "__main__":
    main()
