# Q3. How fast does the market react? For events that moved the stock more than 2%

```sql
-- Q3. How fast does the market react? For events that moved the stock more than 2%
-- (abnormal, 1 day), what share of the day's move was already there 30 minutes after
-- the market could first trade on the news?
SELECT CASE WHEN list_contains(item_codes, '2.02') THEN 'earnings' ELSE 'other 8-K' END AS kind,
       session,
       count(*) AS n,
       round(100 * median(ar_30m / ar_1d), 0) AS median_pct_of_day_move_in_30m,
       round(100 * avg(CASE WHEN sign(ar_30m) = sign(ar_1d) THEN 1 ELSE 0 END), 0) AS pct_same_direction
FROM event_study
WHERE liquid AND abs(ar_1d) > 0.02 AND year(react_day) = 2025
GROUP BY ALL
HAVING count(*) >= 30
ORDER BY kind, n DESC;
```

6 rows in 0.01 s

| kind | session | n | median_pct_of_day_move_in_30m | pct_same_direction |
|---|---|---|---|---|
| earnings | after-hours | 1,505 | 85 | 95 |
| earnings | pre-market | 1,222 | 85 | 94 |
| other 8-K | after-hours | 1,261 | 52 | 89 |
| other 8-K | pre-market | 805 | 61 | 91 |
| other 8-K | market | 39 | 25 | 85 |
| other 8-K | overnight | 35 | 56 | 86 |
