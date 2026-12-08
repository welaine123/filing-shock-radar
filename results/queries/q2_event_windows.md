# Q2. The core query: price windows around every 8-K (ASOF JOIN over ~97M minute bars).

```sql
-- Q2. The core query: price windows around every 8-K (ASOF JOIN over ~97M minute bars).
-- The full pipeline is code/sql/event_windows.sql; this is its heart, shown on its own:
-- for each event, the last minute bar that had closed before the filing (reference
-- price) and the bar 30 minutes after the market could first react. Shown for three
-- stocks so the output is readable; the pipeline runs the same join over all 97M bars.
WITH b AS (SELECT * FROM bars_reg WHERE symbol IN ('NVDA', 'AAPL', 'TSLA'))
SELECT e.symbol, e.company, e.t0 AS accepted_utc, e.t_react,
       r.ts AS ref_bar, r.close AS ref_price,
       p.ts AS bar_30m, p.close AS price_30m,
       round(100 * (p.close / r.close - 1), 2) AS ret_30m_pct
FROM events e
ASOF JOIN b r ON e.symbol = r.symbol AND e.ref_cut >= r.ts
ASOF JOIN b p ON e.symbol = p.symbol AND e.cut30 >= p.ts
WHERE e.symbol IN ('NVDA', 'AAPL', 'TSLA') AND list_contains(e.item_codes, '2.02')
ORDER BY e.t0
LIMIT 15;
```

15 rows in 0.62 s

| symbol | company | accepted_utc | t_react | ref_bar | ref_price | bar_30m | price_30m | ret_30m_pct |
|---|---|---|---|---|---|---|---|---|
| TSLA | Tesla, Inc. | 2025-01-02 14:06:39+00:00 | 2025-01-02 14:30:00+00:00 | 2024-12-31 20:59:00+00:00 | 403.6 | 2025-01-02 14:59:00+00:00 | 388.3 | -3.79 |
| TSLA | Tesla, Inc. | 2025-01-29 21:09:13+00:00 | 2025-01-30 14:30:00+00:00 | 2025-01-29 20:59:00+00:00 | 388 | 2025-01-30 14:59:00+00:00 | 387.8 | -0.06 |
| AAPL | Apple Inc. | 2025-01-30 21:30:23+00:00 | 2025-01-31 14:30:00+00:00 | 2025-01-30 20:59:00+00:00 | 235.7 | 2025-01-31 14:59:00+00:00 | 239.7 | 1.7 |
| NVDA | NVIDIA CORP | 2025-02-26 21:21:32+00:00 | 2025-02-27 14:30:00+00:00 | 2025-02-26 20:59:00+00:00 | 131 | 2025-02-27 14:59:00+00:00 | 126.2 | -3.64 |
| TSLA | Tesla, Inc. | 2025-04-02 13:05:22+00:00 | 2025-04-02 13:30:00+00:00 | 2025-04-01 19:59:00+00:00 | 268.5 | 2025-04-02 13:59:00+00:00 | 261.8 | -2.47 |
| TSLA | Tesla, Inc. | 2025-04-22 20:10:12+00:00 | 2025-04-23 13:30:00+00:00 | 2025-04-22 19:59:00+00:00 | 238.2 | 2025-04-23 13:59:00+00:00 | 246.6 | 3.54 |
| AAPL | Apple Inc. | 2025-05-01 20:30:21+00:00 | 2025-05-02 13:30:00+00:00 | 2025-05-01 19:59:00+00:00 | 211.4 | 2025-05-02 13:59:00+00:00 | 202.4 | -4.25 |
| NVDA | NVIDIA CORP | 2025-05-28 20:21:30+00:00 | 2025-05-29 13:30:00+00:00 | 2025-05-28 19:59:00+00:00 | 134.3 | 2025-05-29 13:59:00+00:00 | 141 | 5.03 |
| TSLA | Tesla, Inc. | 2025-07-02 13:05:13+00:00 | 2025-07-02 13:30:00+00:00 | 2025-07-01 19:59:00+00:00 | 300.7 | 2025-07-02 13:59:00+00:00 | 305.8 | 1.68 |
| TSLA | Tesla, Inc. | 2025-07-23 20:14:09+00:00 | 2025-07-24 13:30:00+00:00 | 2025-07-23 19:59:00+00:00 | 333 | 2025-07-24 13:59:00+00:00 | 307 | -7.81 |
| AAPL | Apple Inc. | 2025-07-31 20:30:25+00:00 | 2025-08-01 13:30:00+00:00 | 2025-07-31 19:59:00+00:00 | 206.4 | 2025-08-01 13:59:00+00:00 | 205.9 | -0.27 |
| NVDA | NVIDIA CORP | 2025-08-27 20:22:14+00:00 | 2025-08-28 13:30:00+00:00 | 2025-08-27 19:59:00+00:00 | 180.9 | 2025-08-28 13:59:00+00:00 | 176.6 | -2.36 |
| TSLA | Tesla, Inc. | 2025-10-02 13:04:54+00:00 | 2025-10-02 13:30:00+00:00 | 2025-10-01 19:59:00+00:00 | 459.5 | 2025-10-02 13:59:00+00:00 | 456.7 | -0.61 |
| TSLA | Tesla, Inc. | 2025-10-22 20:06:36+00:00 | 2025-10-23 13:30:00+00:00 | 2025-10-22 19:59:00+00:00 | 438.7 | 2025-10-23 13:59:00+00:00 | 422.4 | -3.71 |
| AAPL | Apple Inc. | 2025-10-30 20:30:35+00:00 | 2025-10-31 13:30:00+00:00 | 2025-10-30 19:59:00+00:00 | 270.2 | 2025-10-31 13:59:00+00:00 | 269.2 | -0.35 |
