# Q1. When do companies file 8-Ks? (silver.filings_timed, Spark output + acceptance times)

```sql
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
```

96 rows in 0.04 s

| month | session | n_8k | pct_of_month |
|---|---|---|---|
| 2024-01 | after-hours | 2,784 | 54.1 |
| 2024-01 | pre-market | 1,581 | 30.7 |
| 2024-01 | market | 706 | 13.7 |
| 2024-01 | overnight | 79 | 1.5 |
| 2024-02 | after-hours | 3,598 | 58.6 |
| 2024-02 | pre-market | 1,790 | 29.1 |
| 2024-02 | market | 653 | 10.6 |
| 2024-02 | overnight | 103 | 1.7 |
| 2024-03 | after-hours | 3,120 | 58.3 |
| 2024-03 | pre-market | 1,439 | 26.9 |
| 2024-03 | market | 687 | 12.8 |
| 2024-03 | overnight | 108 | 2 |
| 2024-04 | after-hours | 3,237 | 57.9 |
| 2024-04 | pre-market | 1,479 | 26.4 |
| 2024-04 | market | 779 | 13.9 |
| 2024-04 | overnight | 97 | 1.7 |
| 2024-05 | after-hours | 5,318 | 62.6 |
| 2024-05 | pre-market | 2,131 | 25.1 |
| 2024-05 | market | 958 | 11.3 |
| 2024-05 | overnight | 94 | 1.1 |
| 2024-06 | after-hours | 3,262 | 64.1 |
| 2024-06 | pre-market | 1,156 | 22.7 |
| 2024-06 | market | 597 | 11.7 |
| 2024-06 | overnight | 74 | 1.5 |
| 2024-07 | after-hours | 2,953 | 57.7 |
| 2024-07 | pre-market | 1,412 | 27.6 |
| 2024-07 | market | 677 | 13.2 |
| 2024-07 | overnight | 77 | 1.5 |
| 2024-08 | after-hours | 3,683 | 59.2 |
| 2024-08 | pre-market | 1,826 | 29.4 |
| 2024-08 | market | 615 | 9.9 |
| 2024-08 | overnight | 95 | 1.5 |
| 2024-09 | after-hours | 2,311 | 57.4 |
| 2024-09 | pre-market | 1,117 | 27.7 |
| 2024-09 | market | 512 | 12.7 |
| 2024-09 | overnight | 88 | 2.2 |
| 2024-10 | after-hours | 3,050 | 56.5 |
| 2024-10 | pre-market | 1,600 | 29.6 |
| 2024-10 | market | 683 | 12.6 |
| 2024-10 | overnight | 70 | 1.3 |

(96 rows; first 40 shown)
