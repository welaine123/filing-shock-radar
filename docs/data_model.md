# Data model and layers

The question: **which kinds of 8-K filings move a stock, by how much, and how fast** — and, live, **which new filing on an analyst's watchlist deserves an alert now**.

Data moves through three layers. Each table below lists its **grain** (what one row is) and **key** (what makes a row unique). Status: **built** = exists and has been run; **planned** = designed, not built yet.

```
 SEC EDGAR ─┬─ daily bulk archives ──┐                         ┌─> gold.event_windows ──> gold.item_impact
            ├─ full submissions ─────┼─> silver.filings ───────┤
            └─ live 8-K feed ────────┘   silver.filing_items ──┤        (history: which items move prices)
 SEC tickers ──────────────────────────> silver.companies ─────┤
 Alpaca ───── 1-minute bars ───────────> silver.bars_regular ──┘
                                         silver.trading_days
 live 8-K + silver.filing_items + gold.item_impact + gold.watchlists ──> gold.alerts
      BRONZE (raw, as received)          SILVER (clean, typed, one fact per row)     GOLD (answers)
```

## Bronze: raw, exactly as received

Kept so any later step can be rerun from source. Never edited.

| Table | Grain (one row = ) | Key | Store | Source | Status |
|---|---|---|---|---|---|
| `bronze.edgar_daily_archive` | one business day's archive of every filing | `date` | GCS (planned), files | sec.gov `Archives/edgar/Feed/` | planned (sized: 2.58 TB, 2016–2025) |
| `bronze.edgar_submission` | one filing's full submission text (`.txt.gz`) | `accession` | local files → GCS | sec.gov `Archives/` | built (Oct 2025: 5,369 8-Ks, 9.75 GB) |
| `bronze.edgar_master_index` | one filing listed in a quarterly index | `accession`, `cik` | local files | sec.gov `full-index/` | built (2016–2025) |
| `bronze.edgar_live_raw` | one entry seen in the latest-filings feed | `accession` | JSONL + landing folder | sec.gov `getcurrent` Atom feed | built (poller) |
| `bronze.sec_company_tickers` | one company | `cik` | JSON | sec.gov `company_tickers.json` | built |
| `bronze.sec_submissions` | one company's filing history (JSON) | `cik`, page | gzipped JSON cache | data.sec.gov `submissions/CIK*.json` | built (script; cached per company) |
| `bronze.alpaca_bars_raw` | one symbol, one minute (all sessions) | `symbol`, `ts` | Parquet parts | Alpaca `/v2/stocks/bars` | built (2,503 symbols, 23.1M bars) |

## Silver: cleaned and typed, one fact per row

| Table | Grain | Key | Main columns | Store | Built by | Status |
|---|---|---|---|---|---|---|
| `silver.filings` | one 8-K filing | `accession` | `cik`, `company`, `sic`, `filed_date`, `item_codes`, `n_docs`, `raw_bytes`, bytes by kind, `body_text`, `press_release` (acceptance time only when parsed from full submissions) | Parquet partitioned by `year_month`; MongoDB `filings_8k` with `$jsonSchema` | `edgar_daily_8k.py` (Spark, bulk archives); `parse_8k.py` (single files); `load_mongo.py` | built |
| `silver.archive_stats` | one business day's archive | `archive_date` | `submissions`, `eight_k`, `bytes_all`, `bytes_8k`, `seconds`, `status` | Parquet | `edgar_daily_8k.py` | built |
| `silver.filing_acceptance` | one 8-K's acceptance time | `accession` | `cik`, `accepted_utc`, `session`, `clock_basis` | Parquet | `sec_acceptance.py` | built (script) |
| `silver.filings_timed` | one 8-K, with its acceptance time | `accession` | `silver.filings` ⨝ `silver.filing_acceptance` (DuckDB) | Parquet | `sec_acceptance.py` | built (script) |
| `silver.filing_items` | one item within one filing | `accession`, `item_code` | `item_title` | Parquet (exploded from `item_codes`) | `parse_8k.py` | built |
| `silver.documents` | one document inside a filing | `accession`, `sequence` | `type`, `filename`, `kind`, `bytes` | Parquet | `parse_8k.py` | built |
| `silver.companies` | one company | `cik` | `symbol`, `sec_title` | CSV / Parquet | `event_bars.py` | built |
| `silver.bars_regular` | one symbol, one regular-session minute (9:30–16:00 ET) | `symbol`, `ts` | `open`, `close`, `day` | Parquet (in memory in `event_study.py` today) | `event_study.py` | built |
| `silver.trading_days` | one market day | `day` | — | derived from SPY bars | `event_study.py` | built |

## Gold: the answers

| Table | Grain | Key | Main columns | Store | Built by | Status |
|---|---|---|---|---|---|---|
| `gold.event_windows` | one filing matched to its stock | `accession` | `symbol`, `t_react`, `ref`, `r_30m`, `r_1d`, `ar_30m`, `ar_1d` (minus SPY), `ratio_1d` (vs the stock's normal day), `liquid` | Parquet `events.parquet` | `event_study.py` | built (Oct 2025) |
| `gold.item_impact` | one item code (per period) | `item_code`, `period` | `n`, median AR, median abs AR 30 min and 1 day, share above 5%, `median_ratio_1d` | CSV / Parquet; MongoDB (planned) | `event_study.py` | built (Oct 2025) |
| `gold.watchlists` | one symbol on one analyst's watchlist | `watchlist_id`, `symbol` | `owner`, `channel` | MongoDB | — | planned |
| `gold.alerts` | one alert about one filing for one watchlist | `accession`, `watchlist_id` | `sent_at`, `items`, `expected_move` (from `item_impact`), `summary` (Claude), `status` | MongoDB | streaming consumer | planned |

## How the tables answer the question

0. The daily bulk archives (parsed by Spark into `silver.filings`) carry only the filing **date**. The acceptance **time** comes from the SEC submissions API (`silver.filing_acceptance`); joining the two on `accession` gives `silver.filings_timed`.
1. `silver.filings_timed` ⨝ `silver.companies` on `cik` gives each filing a `symbol`.
2. Each filing's `accepted_at` and `silver.trading_days` give the reaction start: the filing time during market hours, otherwise the next 9:30 open.
3. `silver.bars_regular` gives the price just before the filing and 30 minutes / one day after the reaction start; SPY over the same interval is subtracted → `gold.event_windows`.
4. `gold.event_windows` ⨝ `silver.filing_items`, grouped by `item_code` → `gold.item_impact`: **which kinds of 8-K move prices, and how much.**
5. Live: a new filing in `bronze.edgar_live_raw` → its items → look up `gold.item_impact` → if a watchlist holds the stock, write `gold.alerts` and notify.

## Why each store

| Store | Holds | Why it fits |
|---|---|---|
| GCS + Parquet | bronze archives, silver bars, gold windows | Large, append-only, scanned by column; Spark and DuckDB read it directly |
| MongoDB Atlas | silver filings (capped text), gold alerts and watchlists | One document per filing with nested items and text; schema contract via `$jsonSchema`; Atlas Search over text |
| DuckDB | ad-hoc SQL over Parquet | Fast local SQL for analysis and the "ask it twice" checks |
