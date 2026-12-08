-- Q4. Watchlist earnings scorecard: for each of the analyst's 30 stocks, how big are its
-- earnings-day moves compared with its own normal day, and which was its biggest?
-- Window functions rank the stocks and pick each stock's largest reaction.
WITH w AS (SELECT symbol FROM read_csv('{watchlist}')),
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
