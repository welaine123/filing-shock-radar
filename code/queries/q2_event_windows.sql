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
