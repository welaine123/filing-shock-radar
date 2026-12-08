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

Full tables: [`results/event_study_2025/summary.md`](results/event_study_2025/summary.md), [`results/event_study_2024/summary.md`](results/event_study_2024/summary.md). October pilot: [`results/event_study/`](results/event_study/). EDA: [`results/eda/`](results/eda/).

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

Course platforms used: **Google Cloud (Dataproc/Spark, Cloud Storage, Pub/Sub), MongoDB Atlas, DuckDB, Parquet.**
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
                  event_study.py, eda_8k.py        October pilot (pandas), EDA
code/stream/      alert_consumer.py                Pub/Sub -> scored alerts -> MongoDB
                  replay.py                        replays captured filings for a demo
code/queries/     q1-q5 *.sql, run_queries.py, mongo_queries.py
code/app/         dashboard.py                     Streamlit: live alerts, what moves prices, watchlist
config/           watchlist.csv                    the analyst's 30 stocks
docs/             data_model.md, ai_usage.md
results/          sizing, eda, event_study (pilot), event_study_2025, queries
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
