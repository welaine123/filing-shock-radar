-- Event windows for every 8-K with minute bars: DuckDB, out-of-core, ASOF joins.
-- Run by code/analysis/event_study_duckdb.py, which fills in {bars} and {filings}
-- and registers the table `tickers` (cik, symbol). Steps are separated by blank-line
-- comments so the script can time each one.

-- step: trading_days
-- One row per trading day, from SPY's own minute bars (so market holidays that are
-- SEC working days, like Good Friday, are handled). idx numbers the days in order.
-- The NYSE closes at 13:00 on a few half days.
CREATE OR REPLACE TABLE trading_days AS
WITH spy AS (
  SELECT CAST(timezone('America/New_York', ts) AS DATE) AS day, count(*) AS n
  FROM read_parquet('{bars}') WHERE symbol = 'SPY' GROUP BY 1
)
SELECT day,
       row_number() OVER (ORDER BY day) AS idx,
       timezone('America/New_York', day + INTERVAL '9 hours 30 minutes') AS open_ts,
       timezone('America/New_York', day + CASE WHEN day IN (DATE '2023-11-24', DATE '2024-07-03', DATE '2024-11-29',
                DATE '2024-12-24', DATE '2025-07-03', DATE '2025-11-28', DATE '2025-12-24')
                THEN INTERVAL '13 hours' ELSE INTERVAL '16 hours' END) AS close_ts
FROM spy WHERE n >= 150;

-- step: bars_reg
-- Regular-session minute bars only, tagged with their trading day.
CREATE OR REPLACE TABLE bars_reg AS
SELECT b.symbol, b.ts, b.close, d.day
FROM read_parquet('{bars}') b
JOIN trading_days d
  ON CAST(timezone('America/New_York', b.ts) AS DATE) = d.day
 AND b.ts >= d.open_ts AND b.ts < d.close_ts;

-- step: day_close
-- Each symbol's closing price and number of minute bars per trading day.
CREATE OR REPLACE TABLE day_close AS
SELECT symbol, day, arg_max(close, ts) AS close, count(*) AS n_bars
FROM bars_reg GROUP BY symbol, day;

-- step: daily_ar
-- Daily abnormal return = stock's close-to-close return minus SPY's.
CREATE OR REPLACE TABLE daily_ar AS
WITH r AS (
  SELECT symbol, day, close / lag(close) OVER (PARTITION BY symbol ORDER BY day) - 1 AS ret
  FROM day_close
)
SELECT r.symbol, d.idx, r.ret - m.ret AS ar
FROM r JOIN r m ON m.symbol = 'SPY' AND m.day = r.day
JOIN trading_days d ON d.day = r.day
WHERE r.ret IS NOT NULL AND m.ret IS NOT NULL;

-- step: events
-- 8-Ks (not amendments) whose filer has minute bars. t_react = acceptance time if it
-- landed in the session, otherwise the next 9:30 open (an ASOF join on open times).
CREATE OR REPLACE TABLE events AS
WITH f AS (
  SELECT f.accession, f.cik, f.company, f.session, f.item_codes, f.accepted_utc AS t0, t.symbol,
         CAST(timezone('America/New_York', f.accepted_utc) AS DATE) AS et_day
  FROM read_parquet('{filings}') f
  JOIN tickers t USING (cik)
  WHERE f.form = '8-K' AND f.accepted_utc IS NOT NULL
    AND t.symbol IN (SELECT DISTINCT symbol FROM day_close)
  QUALIFY row_number() OVER (PARTITION BY f.accession ORDER BY f.accepted_utc) = 1   -- one row per filing
),
today AS (
  SELECT f.*, coalesce(f.t0 >= d.open_ts AND f.t0 < d.close_ts, false) AS intraday
  FROM f LEFT JOIN trading_days d ON d.day = f.et_day
),
nxt AS (
  SELECT t.*, n.day AS next_day
  FROM today t ASOF LEFT JOIN trading_days n ON t.t0 <= n.open_ts
),
per_filing AS (
SELECT x.*, d.idx AS react_idx, d.close_ts,
       CASE WHEN x.intraday THEN x.t0 ELSE d.open_ts END AS t_react,
       x.t0 - INTERVAL 1 MINUTE AS ref_cut,
       least(CASE WHEN x.intraday THEN x.t0 ELSE d.open_ts END + INTERVAL 30 MINUTE, d.close_ts)
         - INTERVAL 1 MINUTE AS cut30
FROM (SELECT *, CASE WHEN intraday THEN et_day ELSE next_day END AS react_day FROM nxt) x
JOIN trading_days d ON d.day = x.react_day
)
-- One event per company per reaction day: several 8-Ks the same day are one piece of
-- news for the market. Timing comes from the first filing; items are merged.
SELECT symbol, react_day,
       arg_min(accession, t0) AS accession, count(*) AS n_filings,
       any_value(cik) AS cik, arg_min(company, t0) AS company, arg_min(session, t0) AS session,
       list_sort(list_distinct(flatten(list(item_codes)))) AS item_codes,
       min(t0) AS t0, arg_min(intraday, t0) AS intraday,
       any_value(react_idx) AS react_idx, any_value(close_ts) AS close_ts,
       arg_min(t_react, t0) AS t_react, arg_min(ref_cut, t0) AS ref_cut, arg_min(cut30, t0) AS cut30
FROM per_filing
GROUP BY symbol, react_day;

-- step: prices
-- ASOF joins: the last bar that had ended by t0 (reference price) and by 30 minutes
-- after t_react, for the stock and for SPY; then the reaction day's close.
CREATE OR REPLACE TABLE event_windows AS
WITH spy AS (SELECT ts, close, day FROM bars_reg WHERE symbol = 'SPY'),
s_ref AS (SELECT e.accession, b.close AS ref, b.ts AS ref_ts
          FROM events e ASOF JOIN bars_reg b ON e.symbol = b.symbol AND e.ref_cut >= b.ts),
s_30 AS  (SELECT e.accession, b.close AS p30, b.day AS d30
          FROM events e ASOF JOIN bars_reg b ON e.symbol = b.symbol AND e.cut30 >= b.ts),
m_ref AS (SELECT e.accession, b.close AS m_ref
          FROM events e ASOF JOIN spy b ON e.ref_cut >= b.ts),
m_30 AS  (SELECT e.accession, b.close AS m30
          FROM events e ASOF JOIN spy b ON e.cut30 >= b.ts)
SELECT e.accession, e.n_filings, e.symbol, e.company, e.session, e.item_codes, e.t0 AS accepted_utc,
       e.t_react, e.intraday, e.react_day, e.react_idx,
       date_diff('minute', s_ref.ref_ts, e.t0) AS ref_age_min,
       sc.n_bars AS react_day_bars,
       s_30.p30 / s_ref.ref - 1 AS r_30m,
       sc.close / s_ref.ref - 1 AS r_1d,
       m_30.m30 / m_ref.m_ref - 1 AS spy_30m,
       mc.close / m_ref.m_ref - 1 AS spy_1d
FROM events e
JOIN s_ref USING (accession)
JOIN s_30 USING (accession)
JOIN m_ref USING (accession)
JOIN m_30 USING (accession)
JOIN day_close sc ON sc.symbol = e.symbol AND sc.day = e.react_day
JOIN day_close mc ON mc.symbol = 'SPY' AND mc.day = e.react_day
WHERE s_30.d30 = e.react_day;

-- step: event_study
-- Abnormal returns, and how unusual the 1-day move is versus the stock's own normal
-- day: median |daily AR| over the 60 trading days ending two days before the event.
CREATE OR REPLACE TABLE event_study AS
WITH base AS (
  SELECT w.accession, median(abs(a.ar)) AS normal_abs_ar, count(*) AS base_days
  FROM event_windows w
  JOIN daily_ar a ON a.symbol = w.symbol AND a.idx BETWEEN w.react_idx - 61 AND w.react_idx - 2
  GROUP BY w.accession
)
SELECT w.*,
       w.r_30m - w.spy_30m AS ar_30m,
       w.r_1d - w.spy_1d AS ar_1d,
       b.normal_abs_ar, b.base_days,
       abs(w.r_1d - w.spy_1d) / nullif(b.normal_abs_ar, 0) AS ratio_1d,
       (w.react_day_bars >= 300
        AND w.ref_age_min <= CASE WHEN w.intraday THEN 60 ELSE 60 * 24 * 4 END
        AND b.base_days >= 30) AS liquid
FROM event_windows w LEFT JOIN base b USING (accession);
