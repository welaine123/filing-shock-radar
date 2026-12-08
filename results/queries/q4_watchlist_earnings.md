# Q4. Watchlist earnings scorecard: for each of the analyst's 30 stocks, how big are its

```sql
-- Q4. Watchlist earnings scorecard: for each of the analyst's 30 stocks, how big are its
-- earnings-day moves compared with its own normal day, and which was its biggest?
-- Window functions rank the stocks and pick each stock's largest reaction.
WITH w AS (SELECT symbol FROM read_csv('/sessions/rcw-01udieexnh1371dlceibrr4z/mnt/Final Project/config/watchlist.csv')),
e AS (
  SELECT s.symbol, s.react_day, s.session, s.ar_1d, s.ratio_1d,
         row_number() OVER (PARTITION BY s.symbol ORDER BY abs(s.ar_1d) DESC) AS rk
  FROM event_study s JOIN w USING (symbol)
  WHERE list_contains(s.item_codes, '2.02') AND s.liquid AND year(s.react_day) = 2025
)
SELECT symbol,
       count(*) AS earnings_events,
       round(100 * avg(abs(ar_1d)), 1) AS avg_abs_move_pct,
       round(median(ratio_1d), 1) AS median_x_normal,
       round(100 * max(ar_1d) FILTER (WHERE rk = 1), 1) || '% on ' || strftime(max(react_day) FILTER (WHERE rk = 1), '%Y-%m-%d') AS biggest,
       rank() OVER (ORDER BY median(ratio_1d) DESC) AS rank_by_surprise
FROM e
GROUP BY symbol
ORDER BY rank_by_surprise;
```

29 rows in 0.01 s

| symbol | earnings_events | avg_abs_move_pct | median_x_normal | biggest | rank_by_surprise |
|---|---|---|---|---|---|
| MSFT | 4 | 5.1 | 11.8 | 7.6% on 2025-05-01 | 1 |
| SNOW | 4 | 12.8 | 11.5 | 19.8% on 2025-08-28 | 2 |
| ORCL | 4 | 15.5 | 9.8 | 35.6% on 2025-09-10 | 3 |
| META | 4 | 6.7 | 8.9 | 11.6% on 2025-07-31 | 4 |
| NFLX | 4 | 6.8 | 7.8 | -9.6% on 2025-10-22 | 5 |
| WMT | 4 | 4.8 | 7.7 | 8.1% on 2025-11-20 | 6 |
| LLY | 4 | 8.5 | 7.1 | -14.2% on 2025-08-07 | 7 |
| AVGO | 4 | 8.6 | 6.7 | -10.5% on 2025-12-12 | 8 |
| AMZN | 4 | 5.1 | 6.6 | 9.3% on 2025-10-31 | 9 |
| HD | 4 | 3.1 | 6 | -5.2% on 2025-11-18 | 10 |
| BAC | 3 | 2.8 | 5.5 | 4.0% on 2025-10-15 | 11 |
| PLTR | 4 | 12.4 | 5.1 | 23.0% on 2025-02-04 | 12 |
| UNH | 3 | 10 | 4.9 | -22.6% on 2025-04-17 | 13 |
| COST | 4 | 3.6 | 4.6 | -6.7% on 2025-03-07 | 14 |
| CRM | 4 | 3.9 | 4.3 | -5.7% on 2025-09-04 | 15 |
| ADBE | 4 | 4.8 | 4.2 | -12.7% on 2025-03-13 | 16 |
| AMD | 4 | 4.3 | 3.3 | -7.2% on 2025-08-06 | 17 |
| GOOGL | 4 | 3.2 | 3.3 | -7.6% on 2025-02-05 | 18 |
| JPM | 3 | 1.5 | 3.2 | 2.3% on 2025-04-11 | 19 |
| COIN | 4 | 7.6 | 3.2 | -15.0% on 2025-08-01 | 20 |
| INTC | 4 | 4.9 | 2.9 | -8.9% on 2025-07-25 | 21 |
| TSLA | 7 | 4.4 | 2 | -8.4% on 2025-07-24 | 22 |
| MA | 4 | 1.4 | 1.9 | 2.5% on 2025-01-30 | 23 |
| LOW | 4 | 1.5 | 1.9 | 3.5% on 2025-11-19 | 24 |
| NVDA | 4 | 3.2 | 1.8 | -7.2% on 2025-02-27 | 25 |
| JNJ | 4 | 2.2 | 1.4 | 5.8% on 2025-07-16 | 26 |
| AAPL | 4 | 1.7 | 1.4 | -5.0% on 2025-05-02 | 27 |
| V | 4 | 0.8 | 1 | -1.7% on 2025-10-29 | 28 |
| PG | 4 | 1.8 | 0.9 | -5.8% on 2025-04-24 | 29 |
