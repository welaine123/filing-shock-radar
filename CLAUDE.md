# Instructions for AI coding agents on this repo

You are helping build Filing Shock Radar, a data pipeline that measures how SEC 8-K filings move stock prices and alerts an analyst about new ones. Read `README.md` and `docs/data_model.md` before changing anything.

## Ground rules

1. **No secrets in the repo.** Keys and connection strings (`SEC_USER_AGENT`, `APCA_KEY`, `APCA_SECRET`, `MONGODB_URI`) come only from environment variables or a local `.env` that git ignores. Never print, log, or hard-code them. Never put an email address in code.
2. **Data stays outside the repo.** Bronze and silver data live under `$FSR_DATA` (default `~/Documents/filing-shock-radar/data`) or in GCS. Only small results (CSV, PNG, Markdown, Parquet under 5 MB) go in `results/`.
3. **Respect source limits.** SEC: at most 10 requests per second (scripts stay near 8) with a declared User-Agent. Alpaca free plan: 200 calls per minute (scripts stay under 190). Back off on 429 and 5xx.
4. **Idempotent by key.** Every write is keyed by its grain's key (`accession` for filings, `symbol`+`ts` for bars) so reruns replace rather than duplicate. Downloads resume from what is already on disk.
5. **Keep the layers.** Bronze = raw as received, never edited. Silver = parsed, typed, one fact per row. Gold = answers. Name new tables `layer.name` and add them to `docs/data_model.md` with grain, key and status.
6. **Cost guard on GCP.** `--max-idle=30m` and `--max-age` on Dataproc clusters, delete the cluster when the job ends (the run script traps exit), no Cloud Composer, never store raw archives in GCS (Spark streams them from sec.gov). Budget is about $50; one year of archives costs about $5.
7. **Streaming is at-least-once.** Pub/Sub can redeliver; consumers write by key (`accession`) with upserts and acknowledge only after the write.

## How to work

- **Test on a small sample first** (`--limit`, `--max`, a handful of staged files or synthetic data with known answers) before a full run. Say what the test showed.
- **Check results, don't assume them.** Compare counts against an independent source (for example, the SEC header vs. the parsed table, or SQL vs. MQL) and report both numbers.
- **Report honestly.** If a number is an estimate, say how it was estimated. If something failed or was skipped, say so.
- Ask the human before anything that costs money, publishes, deletes data, or changes cloud resources.
- Prefer plain, readable Python (pandas, PySpark, pymongo, DuckDB). Each script has a docstring with usage and writes a short summary when it finishes.

## Conventions

- Times: store UTC; convert to US/Eastern for market logic (regular session 9:30–16:00 ET). Trading days come from SPY bars, not the calendar.
- 8-K item codes: strings like `"2.02"`, mapped from the SEC header's ITEM INFORMATION lines.
- One event = one company on one reaction day; same-day 8-Ks are merged, timed by the first.
- Count filings by distinct `accession`; the SEC index has one row per filer.
- Abnormal return = stock return − SPY return over the same interval.
