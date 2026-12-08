#!/usr/bin/env python3
"""Ask it twice: do the 8-Ks Spark pulled from the daily bulk archives match the SEC's
own quarterly index (master.idx) for the same year?

The index lists one row per filer, so a filing with co-registrants (a parent and its
subsidiary filing together) appears more than once; compare distinct accession numbers.

Usage:
  python code/analysis/reconcile_index.py --year 2025
"""
import argparse
import gzip
import os
from pathlib import Path

import duckdb

DATA = Path(os.environ.get("FSR_DATA", "~/Documents/filing-shock-radar/data")).expanduser()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--year", type=int, default=2025)
    ap.add_argument("--filings", default=str(DATA / "silver_cloud" / "filings_8k"))
    args = ap.parse_args()
    rows = []
    for q in range(1, 5):
        with gzip.open(DATA / "index" / f"master_{args.year}Q{q}.idx.gz", "rt", encoding="latin-1") as f:
            for line in f:
                p = line.rstrip("\n").split("|")
                if len(p) == 5 and p[2] in ("8-K", "8-K/A"):
                    rows.append((p[4].rsplit("/", 1)[-1].removesuffix(".txt"), p[2], p[3]))
    con = duckdb.connect()
    con.execute("CREATE TABLE ix_rows (accession VARCHAR, form VARCHAR, date_filed VARCHAR)")
    con.executemany("INSERT INTO ix_rows VALUES (?, ?, ?)", rows)
    con.execute("CREATE TABLE ix AS SELECT DISTINCT accession, form FROM ix_rows")
    con.execute(f"""CREATE TABLE sp AS SELECT DISTINCT accession, form
        FROM read_parquet('{args.filings}/*/*.parquet', hive_partitioning = true)
        WHERE year(CAST(archive_date AS DATE)) = {args.year}""")
    one = lambda s: con.execute(s).fetchone()[0]
    print(f"SEC index {args.year}: {len(rows):,} rows (one per filer), "
          f"{one('SELECT count(*) FROM ix'):,} distinct 8-K / 8-K/A filings")
    print(con.execute("SELECT form, count(*) FROM ix GROUP BY 1 ORDER BY 1").fetchall())
    print(f"Spark from bulk archives: {one('SELECT count(*) FROM sp'):,} distinct filings")
    print(con.execute("SELECT form, count(*) FROM sp GROUP BY 1 ORDER BY 1").fetchall())
    print(f"In both: {one('SELECT count(*) FROM ix JOIN sp USING (accession)'):,}   "
          f"same form in both: {one('SELECT count(*) FROM ix JOIN sp USING (accession, form)'):,}")
    print("Only in the index:", con.execute("SELECT * FROM ix WHERE accession NOT IN (SELECT accession FROM sp)").fetchall())
    print("Only in the archives:", con.execute("SELECT * FROM sp WHERE accession NOT IN (SELECT accession FROM ix)").fetchall())


if __name__ == "__main__":
    main()
