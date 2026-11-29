# Filing Shock Radar

**Which SEC filings move stock prices, and can we flag them within minutes?**

Yiran Wang · ADSP 32030 Scalable Data Systems and AI Pipelines · Autumn 2026

## The problem

Public companies file thousands of 8-K "current reports" with the SEC every week. Most are routine; a few (earnings, an officer leaving, a restatement) move the stock within minutes of being posted. A buy-side analyst covering a 30-stock watchlist cannot read every filing as it lands.

This project builds a pipeline that (1) learns from history which kinds of 8-K move prices, by how much and how fast, and (2) watches EDGAR live and alerts the analyst when a filing on the watchlist is the kind that matters.

## Data

| Source | What | Size / speed (measured) |
|---|---|---|
| SEC EDGAR daily bulk archives | full text of every filing | **2.58 TB** compressed, 2016–2025, summed from sec.gov's own listings |
| SEC EDGAR full submissions | 8-K text, items, acceptance time to the second | 702,732 8-Ks 2016–2025; one month (Oct 2025) = 5,369 filings, 9.75 GB |
| SEC EDGAR latest-filings feed | new 8-Ks as they are accepted | live, polled every minute |
| Alpaca market data | 1-minute bars, split-adjusted, all US exchanges | Oct 2025 window: 23.1M bars, 2,503 symbols; S&P 500 × 10 yrs ≤ 871M bars |
| SEC company tickers | CIK → ticker | ~10K companies |

Sizing details: [`results/sizing/`](results/sizing/).

## Architecture

```
                 BRONZE (raw)                SILVER (clean)                 GOLD (answers)
SEC daily ──> GCS archives ──Spark──> filings, filing_items, documents ─┐
SEC live  ──> poller ──Pub/Sub──> streaming consumer ──> MongoDB filings ├─> event_windows ─> item_impact
Alpaca    ──> 1-min bars ─────────> bars_regular, trading_days ─────────┘            │
                                                                     watchlists ──> alerts ─> Telegram / dashboard
                                                                     Claude (MongoDB MCP) answers questions over it
```

Tables, grain, keys and layers: **[docs/data_model.md](docs/data_model.md)**.

## First result (October 2025, 2,094 liquid 8-Ks)

![move by item](results/event_study/event_by_item.png)

- **Earnings 8-Ks (item 2.02) move the stock 3.6× more than a normal day**; median absolute abnormal return 4.2%, and 44% move more than 5%.
- **Most of the reaction comes in the first 30 minutes of trading** (3.6% of the 4.2%), so minutes matter.
- **Officer changes (5.02) lean negative**: median abnormal return −1.2%.
- **Completed acquisitions (2.01) barely move prices (0.8×)**: the deal was announced earlier.
- **88% of 8-Ks are filed outside market hours**; pre-market filings move prices 2.4× a normal day, market-hours filings 0.9×.
- **The biggest single moves sit under generic items** (7.01, 8.01), so item codes alone miss them; reading the text is needed.

Full tables: [`results/event_study/summary.md`](results/event_study/summary.md). EDA: [`results/eda/eda_summary.md`](results/eda/eda_summary.md).

## Repository

```
code/ingest/      measure_edgar.py   EDGAR indexes, archive sizes, 8-K slice download
                  edgar_live.py      live 8-K poller (every minute, idempotent by accession)
                  alpaca_bars.py     minute-bar sizing sample
                  event_bars.py      CIK→ticker, minute bars for every filer + SPY
code/transform/   parse_8k.py        full submission → silver.filings / documents (Parquet)
                  load_mongo.py      silver.filings → MongoDB behind a $jsonSchema contract
code/analysis/    eda_8k.py          shape, missing values, distributions, outliers
                  event_study.py     gold.event_windows and gold.item_impact
docs/             data_model.md, ai_usage.md
results/          sizing, eda, event_study outputs
CLAUDE.md         instructions the AI coding agent works under
```

## Run it

```bash
pip install -r requirements.txt
cp .env.example .env        # fill in, then: set -a; source .env; set +a
export FSR_DATA=~/Documents/filing-shock-radar/data      # bronze/silver data, outside the repo

python code/ingest/measure_edgar.py index --years 2016-2025
python code/ingest/measure_edgar.py feedsize --years 2016-2025
python code/ingest/measure_edgar.py slice --month 2025-10
python code/transform/parse_8k.py --src $FSR_DATA/edgar_slice/2025-10 --out $FSR_DATA/parsed
python code/analysis/eda_8k.py --parsed $FSR_DATA/parsed --out results/eda
python code/transform/load_mongo.py --parsed $FSR_DATA/parsed --check
python code/ingest/event_bars.py --parsed $FSR_DATA/parsed --data $FSR_DATA     # prints the next command
python code/analysis/event_study.py --parsed $FSR_DATA/parsed \
    --bars $FSR_DATA/bars_events/bars_2025-09-23_2025-11-10.parquet \
    --tickers $FSR_DATA/ref/cik_ticker.csv --out results/event_study
python code/ingest/edgar_live.py          # live feed; Ctrl+C to stop
```

## Status

Built: sizing, October 8-K slice, parser, EDA, MongoDB load with schema contract, live poller, minute bars, event study.
Next: Spark on Dataproc over the daily archives, streaming path through Pub/Sub, alerts, dashboard, Claude over the MongoDB MCP server, five documented queries.

## Use of AI

Built with Claude as a coding agent under the rules in [CLAUDE.md](CLAUDE.md); what it did and how it was checked: [docs/ai_usage.md](docs/ai_usage.md).
