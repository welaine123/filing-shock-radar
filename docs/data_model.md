# Data model and layers

The question: **which kinds of 8-K filings move a stock, by how much, and how fast** — and, live, **which new filing on an analyst's watchlist deserves an alert now**.

Data moves through three layers. Each table lists its **grain** (what one row is) and **key** (what makes a row unique).

```
 SEC EDGAR ─┬─ daily bulk archives ──Spark──> silver.filings_8k ──┐
            ├─ submissions API ─────────────> silver.filing_acceptance ┴─> silver.filings_timed ─┐
            └─ live 8-K feed ─> Pub/Sub ─────────────────────────────────────────────────┐       │
 SEC tickers ──────────────────────────────> silver.companies ────────────────────────┐  │       │
 Alpaca ── daily bars ──> silver.liquid_universe                                       │  │       │
        └─ 1-minute bars ──> silver.bars_reg, silver.day_close, silver.trading_days ──┴──┼─ DuckDB ┴─> gold.events
                                                                                       │            gold.event_windows
                                                                                       │            gold.event_study
                                                                                       │            gold.item_impact
                                     live filing + gold.item_impact + gold.daily_ar + gold.watchlist ─> gold.alerts
      BRONZE (raw, as received)          SILVER (clean, typed, one fact per row)              GOLD (answers)
```

## Bronze: raw, exactly as received

Kept so any later step can be rerun from source. Never edited.

| Table | Grain (one row = ) | Key | Store | Source | Status |
|---|---|---|---|---|---|
| `bronze.edgar_daily_archive` | one business day's archive of every filing | `date` | streamed from sec.gov by Spark, not stored (3.9 TB for 2024–2025) | sec.gov `Archives/edgar/Feed/` | built |
| `bronze.edgar_submission` | one filing's full submission text | `accession` | local `.txt.gz` | sec.gov `Archives/` | built (Oct 2025 pilot: 5,369 8-Ks) |
| `bronze.edgar_master_index` | one filer of one filing in a quarterly index | `accession`, `cik` | local files | sec.gov `full-index/` | built (2016–2025) |
| `bronze.edgar_live_raw` | one entry seen in the latest-filings feed | `accession` | JSONL, landing folder, MongoDB `filings_live`, Pub/Sub `filings-8k` | sec.gov `getcurrent` Atom feed | built |
| `bronze.sec_company_tickers` | one company | `cik` | JSON | sec.gov `company_tickers.json` | built |
| `bronze.sec_submissions` | one company's filing history | `cik`, page | gzipped JSON cache | data.sec.gov `submissions/` | built (7,590 companies) |
| `bronze.bars_daily` | one symbol, one day | `symbol`, `ts` | Parquet | Alpaca `/v2/stocks/bars` 1Day | built (1.15M rows, 4,267 symbols) |
| `bronze.bars_1min` | one symbol, one regular-session minute | `symbol`, `ts` | Parquet parts (100 × 10 symbols) | Alpaca `/v2/stocks/bars` 1Min | built (97.0M rows, 1.9 GB) |

## Silver: cleaned and typed, one fact per row

| Table | Grain | Key | Main columns | Store | Built by | Status |
|---|---|---|---|---|---|---|
| `silver.filings_8k` | one 8-K or 8-K/A | `accession` | `cik`, `company`, `sic`, `filed_date`, `item_codes`, `n_docs`, bytes by document kind, `body_text`, `press_release` | Parquet in GCS, partitioned by `archive_date` | `edgar_daily_8k.py` (Spark) | built (2024: 68,694; 2025: 67,563) |
| `silver.archive_stats` | one archive day | `archive_date` | `status`, `submissions`, `eight_k`, `bytes_all`, `seconds`, `error` | Parquet in GCS | `edgar_daily_8k.py` | built |
| `silver.filing_acceptance` | one 8-K's acceptance time | `accession` | `accepted_utc`, `accepted_et`, `session`, `items_api` | Parquet | `sec_acceptance.py` | built |
| `silver.filings_timed` | one 8-K with its acceptance time | `accession` | `silver.filings_8k` ⨝ `silver.filing_acceptance` | Parquet | `sec_acceptance.py` (DuckDB COPY) | built (136,851) |
| `silver.companies` | one company | `cik` | `symbol` | in DuckDB `tickers` | `event_bars.cik_to_ticker` | built |
| `silver.liquid_universe` | one symbol | `symbol` | `days`, `median_dollar_vol`, `in_universe` | CSV | `universe_bars.py` | built (top 1,000 ≥ $52M a day) |
| `silver.trading_days` | one market day | `day` | `idx`, `open_ts`, `close_ts` (13:00 on half days) | DuckDB | `event_windows.sql` (from SPY bars) | built |
| `silver.bars_reg` | one symbol, one regular-session minute | `symbol`, `ts` | `close`, `day` | DuckDB | `event_windows.sql` | built |
| `silver.day_close` | one symbol, one trading day | `symbol`, `day` | `close`, `n_bars` | DuckDB | `event_windows.sql` | built |
| `silver.filings` (pilot) | one 8-K | `accession` | as above, with header acceptance time | Parquet; MongoDB `filings_8k` behind `$jsonSchema` | `parse_8k.py`, `load_mongo.py` | built (Oct 2025) |

## Gold: the answers

All in the DuckDB file `$FSR_DATA/gold/fsr.duckdb` unless noted.

| Table | Grain | Key | Main columns | Built by | Status |
|---|---|---|---|---|---|
| `gold.daily_ar` | one symbol, one trading day | `symbol`, `idx` | `ar` = stock return − SPY return | `event_windows.sql` | built |
| `gold.events` | one company, one reaction day (same-day 8-Ks merged) | `symbol`, `react_day` | `accession` (first filing), `n_filings`, `item_codes` (merged), `t0`, `t_react`, `intraday` | `event_windows.sql` | built (2025: 11,950) |
| `gold.event_windows` | one event | `symbol`, `react_day` | reference price (ASOF), price 30 min after `t_react` (ASOF), reaction-day close, same for SPY → `r_30m`, `r_1d`, `spy_30m`, `spy_1d` | `event_windows.sql` | built |
| `gold.event_study` | one event | `symbol`, `react_day` | `ar_30m`, `ar_1d`, `normal_abs_ar` (median over the 60 trading days before), `ratio_1d`, `liquid` | `event_windows.sql` | built; exported to `results/event_study_2025/events.parquet` |
| `gold.item_impact` | one item code | `item` | `n`, median AR, median abs AR 30 min and 1 day, share above 5%, `median_ratio_1d` | `event_study_duckdb.py` | built: `results/event_study_2025/by_item.csv` (+ `by_session`, `by_month`) |
| `gold.watchlist` | one symbol the analyst follows | `symbol` | `sector` | `config/watchlist.csv` | built (30 stocks) |
| `gold.alerts` | one scored live filing | `_id` = `accession` | `symbol`, `item_codes`, `session`, `driver_item`, `impact_ratio`, `expected_abs_move`, `severity`, `watchlist`, `latency_sec`, `replay` | MongoDB `filing_radar.alerts` behind `$jsonSchema` | `alert_consumer.py` | built |

## How the tables answer the question

0. Spark reads every daily bulk archive and keeps the 8-Ks (`silver.filings_8k`). The archives carry only the filing **date**; the acceptance **time** comes from the SEC submissions API (`silver.filing_acceptance`). Joining on `accession` gives `silver.filings_timed`.
1. `silver.filings_timed` ⨝ `silver.companies` on `cik` gives each filing a `symbol`; only symbols in the liquid universe have minute bars.
2. `silver.trading_days` gives the reaction start: the acceptance time if it falls in the session, otherwise the next 9:30 open (an ASOF join on open times). Filings by one company on one reaction day become one event.
3. Two ASOF joins on `silver.bars_reg` give the last price before the filing and the price 30 minutes after the reaction start; `silver.day_close` gives the reaction-day close. SPY over the same interval is subtracted → `gold.event_windows`, `gold.event_study`.
4. Grouping `gold.event_study` by item → `gold.item_impact`: **which kinds of 8-K move prices, and how much.**
5. Live: a new filing arrives through Pub/Sub → its items are looked up in `gold.item_impact` and multiplied by the stock's own normal move from `gold.daily_ar` → `gold.alerts` in MongoDB, flagged if the symbol is on `gold.watchlist`.

## Why each store

| Store | Holds | Why it fits |
|---|---|---|
| Spark on Dataproc | reading 3.9 TB of archives | One task per archive day in parallel; the cluster exists only for the job |
| GCS + Parquet | silver filings, archive stats | Partitioned by day, append by rerun; Spark writes it, DuckDB reads it |
| DuckDB | silver bars, gold tables | SQL with ASOF JOIN over 97M rows on a laptop in seconds, spilling to disk when needed |
| Pub/Sub | live filings in flight | Decouples the poller from the consumer; redelivers anything not acknowledged |
| MongoDB Atlas | pilot filings, live filings, alerts | One document per filing or alert with nested items; `$jsonSchema` contracts; aggregation pipelines for the alert feed |
