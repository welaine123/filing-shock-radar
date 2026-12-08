-- Q1. When do companies file 8-Ks? (silver.filings_timed, Spark output + acceptance times)
-- 2024-2025 8-Ks by month and by market session, with each session's share of the
-- month (window function over the month). Shows that most 8-Ks land outside market hours.
WITH f AS (
  SELECT DISTINCT accession, session,
         strftime(timezone('America/New_York', accepted_utc), '%Y-%m') AS month
  FROM filings
  WHERE form = '8-K' AND year(accepted_utc) IN (2024, 2025)   -- a few late filings carry old dates
)
SELECT month, session, count(*) AS n_8k,
       round(100.0 * count(*) / sum(count(*)) OVER (PARTITION BY month), 1) AS pct_of_month
FROM f
GROUP BY month, session
ORDER BY month, n_8k DESC;
