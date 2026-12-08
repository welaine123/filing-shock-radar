# Filing Shock Radar

**Which SEC filings move stock prices, by how much, how fast, and can we flag them within minutes?**

Yiran Wang · ADSP 32030 Scalable Data Systems and AI Pipelines · Autumn 2026

## The problem

Public companies file about 67,000 8-K "current reports" with the SEC a year. Most are routine; a few (earnings, a restructuring, a restatement) move the stock within minutes of being posted. A buy-side analyst covering a 30-stock watchlist cannot read every filing as it lands.

This project (1) learns from full years of filings and minute prices which kinds of 8-K move prices, by how much and how fast, and (2) watches EDGAR live and alerts the analyst, scored by that history.

## Findings (2025: 10,421 events at the 1,000 most-traded US stocks)

![move by item](results/event_study_2025/event_by_item.png)

1. **Earnings 8-Ks (item 2.02) move the stock 4.0× a normal day.** Median absolute abnormal return 4.3%; 45% move more than 5%. The October-only pilot gave 3.6×, and all twelve months of 2025 sit above a normal day.
2. **The market reacts within 30 minutes.** For earnings that moved a stock more than 2%, the median share of the day's move already there 30 minutes after the market could trade is **85%**, and the 30-minute direction matches the day's in **95%** of cases ([Q3](results/queries/q3_reaction_speed.md)). Alerts have to arrive in minutes to be useful.
3. **Restructurings (2.05) are next at 2.2×.** Officer changes, new debt, shareholder votes and bylaw changes sit near 1× a normal day.
4. **Companies file news outside market hours.** Over 2024–2025, 58% of 8-Ks landed after the close and 28% before the open ([Q1](results/queries/q1_filing_clock.md)). Pre-market filings move prices 2.2× normal, after-hours 1.5×, filings during the session 0.5×.
5. **Item combinations add little beyond earnings** ([Q5](results/queries/q5_item_combos.md)): the top five combinations all contain 2.02 and all sit near 4×. On the watchlist, Microsoft, Snowflake and Oracle have the most outsized earnings reactions relative to their own normal days ([Q4](results/queries/q4_watchlist_earnings.md)).
6. **It holds out of sample.** Run on 2024 alone (10,079 events), the same ranking comes back: earnings 4.7×, restructuring 2.1×, the routine items near 1×; the rank correlation of the items' impact between 2024 and 2025 is **0.94**, and the session pattern repeats (pre-market 2.4× / 2.2×, market 0.5× both years) ([`results/out_of_sample/`](results/out_of_sample/summary.md)).
7. **The largest single moves sit under generic items** (8.01 "other events", 7.01 Reg FD): Corcept +109%, Wolfspeed ±100% around its bankruptcy, Opendoor +77%. Item codes alone miss these; reading the text is the next step.

Full tables: [`results/event_study_2025/summary.md`](results/event_study_2025/summary.md), [`results/event_study_2024/summary.md`](results/event_study_2024/summary.md). October pilot: [`results/event_study/`](results/event_study/).

## Scale

| What | Size | How |
|---|---|---|
| SEC daily bulk archives, 2024 + 2025 | **1,738,640 filings, 3.9 TB uncompressed**, read in full | Spark on Dataproc (4 × e2-standard-4), streamed straight from sec.gov; 6 h 18 min (2024) and 6 h 46 min (2025), about $5 per year |
| 8-Ks extracted | 68,694 (2024) + 67,563 (2025) | One Parquet partition per archive day in GCS |
| Acceptance times | 136,851 filings, 7,590 companies | SEC submissions API, cached |
| Minute bars, regular session | **97.0M bars** for 2025 and a second set for 2024, 1,000 most-traded stocks + SPY each | Alpaca, about 10,500 calls and 100 min per year |
| Daily bars | 1.15M, 4,267 symbols | Alpaca; picks the liquid universe |
| Live 8-Ks | about 270 a business day, seen about 1 minute after acceptance | EDGAR feed → Pub/Sub |

Measured sizing for 2016–2025 (2.58 TB compressed): [`results/sizing/`](results/sizing/).

**Cost.** Two Dataproc runs, about $10 in all, paid from Google Cloud trial credit; clusters are created by the run script and deleted when the job ends (`--max-idle`, `--max-age` as backstops). Pub/Sub and MongoDB Atlas M0 stay in their free tiers.

## Data sources

| Source | What | Size / rate | How obtained | Right to use |
|---|---|---|---|---|
| SEC EDGAR daily bulk archives (`Archives/edgar/Feed`) | every filing of every business day, full text | 3.9 TB uncompressed for 2024–2025 (2.58 TB compressed for 2016–2025) | Spark on Dataproc streams each day's `.nc.tar.gz` from sec.gov | US government public data; SEC fair-access rules: under 10 requests a second, declared User-Agent |
| SEC submissions API (`data.sec.gov/submissions`) | each company's filing history with acceptance time | 7,590 companies, cached as JSON | `sec_acceptance.py`, about 8 requests a second | same |
| SEC quarterly index (`full-index/master.idx`) and `company_tickers.json` | filing list for checks; CIK to ticker | 2016–2025 | direct download | same |
| SEC latest-filings feed (`getcurrent`, Atom) | new filings as they are accepted | about 270 8-Ks a business day | `edgar_live.py`, polled every 60 s | same |
| Alpaca Market Data v2 | daily and 1-minute bars, split-adjusted, consolidated (SIP) feed | 97M regular-session minute bars a year for 1,000 stocks; 1.15M daily bars | `universe_bars.py`, about 190 calls a minute | free account; data for personal, non-commercial research under Alpaca's terms |

The data is not in the repo: scripts write it under `$FSR_DATA` (default `~/Documents/filing-shock-radar/data`), and the silver filings sit in the project's GCS bucket.

**What made it hard, and how it was handled**

| Challenge | Handling |
|---|---|
| Too big for a laptop (3.9 TB) | Spark on Dataproc, one task per archive day, nothing raw stored |
| Archives have the filing date but no acceptance time | Joined acceptance times from the submissions API; checked 114/114 against headers |
| Archive lines end with a bare carriage return; filing headers come in two formats | One shared parser (`edgar_parse.py`) used by Spark, the local parser and the pilot |
| CIK to ticker; most tickers trade thinly | SEC ticker list; minute bars only for the 1,000 most-traded stocks, liquidity filter |
| Rate limits (SEC 10/s, Alpaca 200/min) | Throttled clients with retries and backoff; resumable downloads |
| SEC holidays answer 403, not 404 | Recorded as "no archive"; 14 for 2025, exactly the holiday calendar |

## EDA

Two years of 8-Ks profiled in [`results/eda_full/summary.md`](results/eda_full/summary.md) (`code/analysis/eda_full.py`); the October pilot with document-level detail in [`results/eda/`](results/eda/).

![when 8-Ks are accepted](results/eda_full/eda_time_of_day.png)

- **Shape.** 136,256 filings (133,234 8-K, 3,022 8-K/A), 7,590 companies, 497 archive days, 208 GB of 8-K submissions, 2.3M documents inside them.
- **Distributions.** A median 241 8-Ks a business day, up to 750 in earnings season. 59% are accepted after the close, 28% before the open; the busiest 15 minutes start at 16:00 ET. A median 2 items per filing; 9.01 (exhibits) is on 76%, earnings on 26%. Filing size is heavy-tailed: median 283 KB, the largest 5% hold 58% of the bytes, mostly images.
- **Missing values.** No acceptance time or item codes missing after the join; 3.6% lack an industry code; 44% have no press release (normal for many items); 22% come from companies with no stock ticker, which is the biggest loss before prices ([funnel](results/eda_full/eda_funnel.png)).
- **Outliers.** Filings up to 269 MB (hundreds of images). Abnormal returns are heavy-tailed: median 1.7%, 99th percentile 26%, max +122% (Viking Therapeutics); these are real events, so they are kept and the study reports medians.
- **What it changed.** Next-open reaction start (most filings land outside hours), one event per company per day, the liquid universe, medians and "x normal day" ratios, and the acceptance-time join. The table at the end of the EDA summary lists each surprise and the design change it caused.

## Architecture

```
                 BRONZE (raw)                      SILVER (clean)                       GOLD (answers)
SEC daily archives ─Spark/Dataproc─> GCS filings_8k ─┐
SEC submissions API ──────────────> filing_acceptance ┴─> filings_timed ─┐
Alpaca daily + 1-min bars ─────────────────────────────> bars_reg, day_close ┴─DuckDB ASOF JOIN─> event_study
                                                                                                 └─> item impact
SEC live feed ─> edgar_live.py ─> Pub/Sub topic filings-8k ─> alert_consumer.py ──(item impact, stock's normal move,
                                                                                    watchlist)──> MongoDB alerts
```

Class tools, each with one job: **Spark** (on Google Dataproc) reads the archives; **DuckDB** on Parquet joins filings to prices and answers the queries; **MongoDB Atlas** holds documents (pilot filings, live filings, alerts) behind `$jsonSchema`; **Claude over the MongoDB MCP server** answers the analyst's questions. Google Cloud Storage and Pub/Sub carry the data between them.
Tables, grain, keys and layers: **[docs/data_model.md](docs/data_model.md)**.

## Checks ("ask it twice")

- **Spark vs. the SEC's own index.** 2025: 67,563 distinct 8-K / 8-K/A filings on each side; 67,562 match one to one (one filed late on Dec 31 sits in a 2026 archive; one 2024 filing reappeared in a 2025 archive). 2024: all 68,659 index filings found. The index has one row per filer (69,119 rows for 2025), so distinct filings are the right comparison ([`results/sizing/reconcile_index.txt`](results/sizing/reconcile_index.txt)).
- **Spark vs. per-file download** for Oct 1–3, 2025: 216 / 166 / 196 8-Ks, identical.
- **Acceptance clock.** The submissions API's times matched the full-submission headers on 114 of 114 filings when read as UTC, 0 as Eastern.
- **DuckDB vs. pandas.** The SQL event study reproduces the pandas pilot exactly on synthetic bars (after-hours, weekend, Good Friday, intraday).
- **Earnings count three ways** (Oct 2025): SEC headers, pandas, MongoDB MQL: 1,527 each.
- **Spot checks against the news.** AMD +23% on Oct 6, 2025 (OpenAI agreement, item 1.01); UnitedHealth −23% on Apr 17, 2025 (earnings).
- **Missing archive days** are exactly the 14 SEC holidays of 2025 (the SEC answers 403 for them).

## Queries

Five DuckDB queries in [`code/queries/`](code/queries/), each with its result in [`results/queries/`](results/queries/):

| | Question | Technique |
|---|---|---|
| Q1 | When do companies file 8-Ks? | Window function: each session's share of its month |
| Q2 | What was the price just before and 30 min after each filing? | Two ASOF JOINs over minute bars |
| Q3 | How fast does the market react? | Conditional aggregates over the gold event table |
| Q4 | Watchlist earnings scorecard | `row_number` and `rank` windows, `FILTER` aggregates |
| Q5 | Which item combinations move prices? | List functions (`list_filter`, `list_sort`) as a grouping key |

The full event-study pipeline is itself one SQL file, [`code/sql/event_windows.sql`](code/sql/event_windows.sql). MongoDB aggregation pipelines (alerts by severity and latency, latest alert per watchlist stock, items by session) are in [`code/queries/mongo_queries.py`](code/queries/mongo_queries.py).

**Performance.** The Spark job is bound by download speed from sec.gov (median 7.6 minutes per archive day); gzip archives cannot be split, so the unit of parallelism is the day. In DuckDB, building the 97M-row regular-session bar table takes 5.6 s and the ASOF joins for 12,000 events 12.9 s on a laptop (the pandas pilot ran out of memory at 23M bars); the five queries each run in under a second on the gold tables. What helps: Parquet column pruning, keeping only regular-session minutes at download, minute bars only for the liquid universe, a memory limit with spill to disk, and indexes on `accepted_at` and `(watchlist, accepted_at)` for the MongoDB alert feed.

## AI step: Claude over the MongoDB MCP server

Claude Desktop reads the live alerts in MongoDB Atlas through the official MongoDB MCP server in read-only mode, so the analyst can ask "which watchlist stocks filed today, and what move should I expect?" and Claude writes the MQL. Its answers are checked against the same questions run as code (`mongo_queries.py`). Setup and demo questions: [docs/mcp.md](docs/mcp.md).

## Repository

```
code/cloud/       setup_gcp.sh, run_dataproc.sh    project, bucket, Dataproc cluster with cost guards
                  setup_pubsub.sh                  topic filings-8k, subscription filings-8k-alerts
code/spark/       edgar_daily_8k.py                bulk archives -> silver filings_8k (PySpark)
code/transform/   edgar_parse.py                   shared parser (headers, items, documents, text)
                  parse_8k.py, load_mongo.py       local parse; MongoDB load behind $jsonSchema
code/ingest/      sec_acceptance.py                acceptance times -> filings_timed
                  universe_bars.py                 daily bars, liquid universe, minute bars
                  edgar_live.py                    live poller -> JSONL, MongoDB, Pub/Sub
                  measure_edgar.py, event_bars.py  sizing; October pilot bars
code/sql/         event_windows.sql                the event study in SQL (ASOF JOIN)
code/analysis/    event_study_duckdb.py            runs it, writes results/event_study_2025
                  reconcile_index.py               Spark output vs. SEC index
                  compare_years.py                 out-of-sample check, 2024 vs 2025
                  eda_full.py                      EDA over both years
                  event_study.py, eda_8k.py        October pilot (pandas), EDA
code/stream/      alert_consumer.py                Pub/Sub -> scored alerts -> MongoDB
                  replay.py                        replays captured filings for a demo
code/queries/     q1-q5 *.sql, run_queries.py, mongo_queries.py
code/app/         dashboard.py                     Streamlit: live alerts, what moves prices, watchlist
config/           watchlist.csv                    the analyst's 30 stocks
docs/             data_model.md, ai_usage.md, mcp.md
results/          sizing, eda_full, eda (pilot), event_study (pilot), event_study_2024/2025, out_of_sample, queries
slides/           proposal and final deck
CLAUDE.md         instructions the AI coding agent works under
```

## Run it

```bash
pip install -r requirements.txt
export FSR_DATA=~/Documents/filing-shock-radar/data           # data lives outside the repo
export SEC_USER_AGENT="Your Name your@email" APCA_KEY=... APCA_SECRET=... MONGODB_URI=...
D=$FSR_DATA/silver_cloud

# 1. Batch: Spark over a year of bulk archives (creates and deletes its own cluster)
bash code/cloud/setup_gcp.sh
bash code/cloud/run_dataproc.sh 2025-01-01 2025-12-31
gcloud storage rsync -r gs://filing-shock-radar-yw/silver $D

# 2. Times, prices, event study, queries
python code/ingest/sec_acceptance.py --filings $D/filings_8k --out $D/filing_acceptance --filings-out $D/filings_timed
python code/ingest/universe_bars.py --filings $D/filings_timed/filings_timed.parquet --start 2024-12-01 --end 2026-01-15 --top 1000
python code/analysis/event_study_duckdb.py --filings $D/filings_timed/filings_timed.parquet \
    --bars $FSR_DATA/bronze/bars_1min/2024-12-01_2026-01-15 --out results/event_study_2025
python code/queries/run_queries.py
python code/analysis/reconcile_index.py --year 2025
python code/analysis/eda_full.py

# 3. Live: poller -> Pub/Sub -> alerts in MongoDB
bash code/cloud/setup_pubsub.sh && gcloud auth application-default login
python code/stream/alert_consumer.py              # terminal 1
python code/ingest/edgar_live.py --pubsub         # terminal 2
python code/stream/replay.py --last 20            # demo outside EDGAR hours
python code/queries/mongo_queries.py
streamlit run code/app/dashboard.py               # the analyst's view
```

## Limits

- Minute-level prices only for the 1,000 most-traded stocks; small caps, where single filings move most, are left out.
- Abnormal return is stock minus SPY, not a factor model.
- Item codes are coarse; the biggest surprises hide under 7.01 and 8.01. Press-release text is already parsed into silver; using it is the next step.

## Use of AI

Built with Claude as a coding agent under the rules in [CLAUDE.md](CLAUDE.md); what it did and how it was checked: [docs/ai_usage.md](docs/ai_usage.md).
