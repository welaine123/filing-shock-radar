#!/usr/bin/env python3
"""Spark job: EDGAR daily bulk archives (bronze) -> 8-K filings (silver).

Each business day EDGAR publishes one .nc.tar.gz holding the full text of every
filing disseminated that day (1-2 GB compressed in 2025). An archive is a single
gzip stream, so it cannot be split; the job parallelises across days instead: one
Spark task per day, so N workers process N days at once.

For each day the task streams the archive (from sec.gov, or from a local / mounted
folder), reads every submission's header, keeps 8-K and 8-K/A, parses them with
edgar_parse.py, and drops everything else without storing it. Output:

  <out>/filings_8k/archive_date=YYYY-MM-DD/   silver.filings   one row per 8-K (key: accession)
  <out>/archive_stats/                   one row per day: submissions, 8-Ks, bytes, seconds

Rows are keyed by accession; partitions are overwritten per day, so rerunning a
day (for example one that failed) replaces just that day instead of duplicating.

Local test (one day, from a downloaded archive):
  python code/spark/edgar_daily_8k.py --master "local[*]" --start 2025-10-01 --end 2025-10-01 \
      --source ~/Documents/filing-shock-radar/data/feed --out ~/Documents/filing-shock-radar/data/silver

Dataproc (streams from sec.gov, writes to GCS):
  gcloud dataproc jobs submit pyspark code/spark/edgar_daily_8k.py --cluster=... --region=... \
      --py-files=code/transform/edgar_parse.py \
      -- --start 2025-01-01 --end 2025-12-31 --source sec --out gs://BUCKET/silver --user-agent "Name email"
"""
import argparse
import io
import os
import re
import sys
import tarfile
import time
from datetime import date, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "transform"))  # local runs; Dataproc ships it with --py-files

TEXT_CAP = 30_000   # characters of 8-K body / press release kept per filing (full text stays in bronze)
HEAD_BYTES = 6_000  # enough of a submission to read its form type
SEC_FEED = "https://www.sec.gov/Archives/edgar/Feed/{y}/QTR{q}/{d}.nc.tar.gz"


def business_days(start: date, end: date):
    d = start
    while d <= end:
        if d.weekday() < 5:
            yield d
        d += timedelta(days=1)


def open_archive(day: date, source: str, user_agent: str):
    """A readable byte stream for one day's archive, or None if there is none (holiday)."""
    name = f"{day:%Y%m%d}.nc.tar.gz"
    if source == "sec":
        import requests
        url = SEC_FEED.format(y=day.year, q=(day.month - 1) // 3 + 1, d=f"{day:%Y%m%d}")
        for attempt in range(5):
            r = requests.get(url, headers={"User-Agent": user_agent}, stream=True, timeout=(20, 300))
            # SEC answers 403 (not 404) for a day with no archive. Checked on 2025:
            # all 14 days that got 403 were SEC holidays, and every working day was ok.
            if r.status_code in (403, 404):
                return None
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(10 * 2 ** attempt)
                continue
            r.raise_for_status()
            r.raw.decode_content = False
            return r.raw
        r.raise_for_status()
    path = Path(source).expanduser() / name
    return path.open("rb") if path.exists() else None


def process_day(day: date, source: str, user_agent: str, attempts: int = 3):
    """Yield ('filing', row) for each 8-K in the day's archive, then one ('stats', row).

    A broken download (SEC 503, dropped connection) retries the whole day, so a day is
    either complete or reported as failed; rows are deduplicated by accession later.
    """
    from edgar_parse import form_type, parse_submission

    t0 = time.time()
    for attempt in range(1, attempts + 1):
        rows = []
        stats = {"archive_date": day.isoformat(), "status": "ok", "submissions": 0, "eight_k": 0,
                 "bytes_all": 0, "bytes_8k": 0, "parse_errors": 0, "seconds": 0.0, "error": None,
                 "attempts": attempt}
        try:
            stream = open_archive(day, source, user_agent)
            if stream is None:
                stats["status"] = "no archive"
                break
            with tarfile.open(fileobj=stream, mode="r|gz") as tar:
                for member in tar:
                    if not member.isfile():
                        continue
                    f = tar.extractfile(member)
                    if f is None:
                        continue
                    data = f.read()
                    stats["submissions"] += 1
                    stats["bytes_all"] += len(data)
                    form = form_type(data[:HEAD_BYTES].decode("latin-1"))
                    if form not in ("8-K", "8-K/A"):
                        continue
                    try:
                        fallback = re.sub(r"\.nc$|\.txt$", "", Path(member.name).name)
                        filing, _ = parse_submission(data.decode("latin-1"), len(data), fallback)
                    except Exception:
                        stats["parse_errors"] += 1
                        continue
                    stats["eight_k"] += 1
                    stats["bytes_8k"] += len(data)
                    rows.append(to_row(filing, day))
            stream.close()
            break
        except Exception as exc:
            stats["status"] = "failed"
            stats["error"] = repr(exc)[:500]
            if source == "sec" and attempt < attempts:
                time.sleep(30 * attempt)
                continue
            break  # a local file will not get better by rereading it
    for r in rows:
        yield "filing", r
    stats["seconds"] = round(time.time() - t0, 1)
    yield "stats", stats


def to_row(f: dict, day: date) -> dict:
    return {
        "accession": f["accession"], "form": f["form"], "cik": f["cik"], "company": f["company"],
        "sic": f["sic"], "state_inc": f["state_inc"], "n_filers": int(f["n_filers"]),
        "period": f["period"], "filed_date": f["filed_date"], "accepted_et": f["accepted_et"],
        "accepted_utc": f["accepted_utc"], "session": f["session"],
        "item_codes": list(f["item_codes"]), "item_titles": list(f["item_titles"]),
        "n_docs": int(f["n_docs"]), "raw_bytes": int(f["raw_bytes"]),
        "bytes_main": int(f["bytes_main"]), "bytes_ex99": int(f["bytes_ex99"]),
        "bytes_other_exhibit": int(f["bytes_other_exhibit"]), "bytes_xbrl": int(f["bytes_xbrl"]),
        "bytes_graphic": int(f["bytes_graphic"]), "bytes_pdf": int(f["bytes_pdf"]),
        "body_text": f["main_body"][:TEXT_CAP], "press_release": f["ex99_text"][:TEXT_CAP],
        "body_chars": int(f["body_chars"]), "ex99_chars": int(f["ex99_chars"]),
        "archive_date": day.isoformat(), "year_month": f"{day:%Y-%m}",
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", help="first day, YYYY-MM-DD")
    ap.add_argument("--end", help="last day, YYYY-MM-DD")
    ap.add_argument("--days", help="comma-separated days instead of a range, e.g. to rerun failed days")
    ap.add_argument("--source", default="sec", help='"sec" to stream from sec.gov, or a folder of <YYYYMMDD>.nc.tar.gz')
    ap.add_argument("--out", required=True, help="output root (local folder or gs://bucket/path)")
    ap.add_argument("--user-agent", default=os.environ.get("SEC_USER_AGENT", ""),
                    help="SEC User-Agent (name and email); defaults to $SEC_USER_AGENT")
    ap.add_argument("--master", default=None, help='e.g. "local[*]" for a local test; omit on Dataproc')
    args = ap.parse_args()
    if args.source == "sec" and (not args.user_agent or not args.user_agent.isascii()):
        sys.exit("Streaming from sec.gov needs --user-agent or $SEC_USER_AGENT (name and email).")

    from pyspark import StorageLevel
    from pyspark.sql import SparkSession
    from pyspark.sql import types as T

    builder = SparkSession.builder.appName("edgar-daily-8k")
    if args.master:
        builder = builder.master(args.master).config("spark.driver.memory", "6g")
    spark = (builder.config("spark.sql.session.timeZone", "UTC")
                    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
                    .getOrCreate())
    sc = spark.sparkContext
    parser_file = HERE.parent / "transform" / "edgar_parse.py"
    if parser_file.exists():  # ship the parser to the executors (on Dataproc, --py-files does this)
        sc.addPyFile(str(parser_file))

    if args.days:
        days = sorted(date.fromisoformat(d.strip()) for d in args.days.split(",") if d.strip())
    elif args.start and args.end:
        days = list(business_days(date.fromisoformat(args.start), date.fromisoformat(args.end)))
    else:
        sys.exit("Give --start and --end, or --days.")
    print(f"{len(days)} business days, {days[0]} to {days[-1]}, source={args.source}")
    source, ua = args.source, args.user_agent

    # One partition per day: each archive is one unsplittable gzip stream.
    out_rdd = (sc.parallelize(days, numSlices=len(days))
                 .flatMap(lambda d: process_day(d, source, ua))
                 .persist(StorageLevel.MEMORY_AND_DISK))  # read each archive once

    filing_schema = T.StructType([
        T.StructField("accession", T.StringType(), False), T.StructField("form", T.StringType()),
        T.StructField("cik", T.StringType()), T.StructField("company", T.StringType()),
        T.StructField("sic", T.StringType()), T.StructField("state_inc", T.StringType()),
        T.StructField("n_filers", T.IntegerType()), T.StructField("period", T.StringType()),
        T.StructField("filed_date", T.StringType()), T.StructField("accepted_et", T.StringType()),
        T.StructField("accepted_utc", T.TimestampType()), T.StructField("session", T.StringType()),
        T.StructField("item_codes", T.ArrayType(T.StringType())),
        T.StructField("item_titles", T.ArrayType(T.StringType())),
        T.StructField("n_docs", T.IntegerType()), T.StructField("raw_bytes", T.LongType()),
        T.StructField("bytes_main", T.LongType()), T.StructField("bytes_ex99", T.LongType()),
        T.StructField("bytes_other_exhibit", T.LongType()), T.StructField("bytes_xbrl", T.LongType()),
        T.StructField("bytes_graphic", T.LongType()), T.StructField("bytes_pdf", T.LongType()),
        T.StructField("body_text", T.StringType()), T.StructField("press_release", T.StringType()),
        T.StructField("body_chars", T.IntegerType()), T.StructField("ex99_chars", T.IntegerType()),
        T.StructField("archive_date", T.StringType()), T.StructField("year_month", T.StringType()),
    ])
    names = [f.name for f in filing_schema.fields]
    filings = spark.createDataFrame(
        out_rdd.filter(lambda kv: kv[0] == "filing").map(lambda kv: tuple(kv[1][n] for n in names)),
        filing_schema)
    stats_schema = T.StructType([
        T.StructField("archive_date", T.StringType()), T.StructField("status", T.StringType()),
        T.StructField("submissions", T.LongType()), T.StructField("eight_k", T.LongType()),
        T.StructField("bytes_all", T.LongType()), T.StructField("bytes_8k", T.LongType()),
        T.StructField("parse_errors", T.LongType()), T.StructField("seconds", T.DoubleType()),
        T.StructField("error", T.StringType()), T.StructField("attempts", T.IntegerType()),
    ])
    snames = [f.name for f in stats_schema.fields]
    stats = spark.createDataFrame(
        out_rdd.filter(lambda kv: kv[0] == "stats").map(lambda kv: tuple(kv[1][n] for n in snames)),
        stats_schema)

    out = args.out.rstrip("/")
    (filings.dropDuplicates(["accession"])
            .write.mode("overwrite").partitionBy("archive_date").parquet(f"{out}/filings_8k"))
    stats.write.mode("append").parquet(f"{out}/archive_stats")

    s = stats.orderBy("archive_date").toPandas()
    print(s[["archive_date", "status", "attempts", "submissions", "eight_k", "bytes_all", "bytes_8k", "seconds", "error"]]
          .to_string(index=False))
    failed = s.loc[s["status"] == "failed", "archive_date"].tolist()
    if failed:
        print(f"\n{len(failed)} failed days; rerun them with --days {','.join(failed)}")
    first, last = days[0].isoformat(), days[-1].isoformat()
    n = 0
    if int(s["eight_k"].sum()) > 0:  # an all-failed run writes no files to read back
        n = spark.read.parquet(f"{out}/filings_8k").where(f"archive_date between '{first}' and '{last}'").count()
    print(f"\n{s['submissions'].sum():,} submissions read, {s['bytes_all'].sum() / 2**30:.2f} GB; "
          f"{n:,} unique 8-Ks written to {out}/filings_8k")
    spark.stop()


if __name__ == "__main__":
    main()
