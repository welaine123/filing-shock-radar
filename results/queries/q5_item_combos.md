# Q5. Which combinations of 8-K items move prices most? Items arrive together (earnings

```sql
-- Q5. Which combinations of 8-K items move prices most? Items arrive together (earnings
-- plus a Reg FD exhibit, a deal plus new debt...). Group events by their item set,
-- leaving out 9.01 (just the exhibit list), and compare reactions.
SELECT array_to_string(list_sort(list_filter(item_codes, x -> x <> '9.01')), ' + ') AS items,
       count(*) AS n,
       round(100 * median(abs(ar_1d)), 1) AS median_abs_move_pct,
       round(median(ratio_1d), 1) AS median_x_normal,
       round(100 * avg(CASE WHEN abs(ar_1d) > 0.05 THEN 1 ELSE 0 END), 0) AS pct_over_5pct
FROM event_study
WHERE liquid AND year(react_day) = 2025
GROUP BY 1
HAVING count(*) >= 50
ORDER BY median_x_normal DESC
LIMIT 15;
```

15 rows in 0.00 s

| items | n | median_abs_move_pct | median_x_normal | pct_over_5pct |
|---|---|---|---|---|
| 2.02 | 2,461 | 4.4 | 4.1 | 45 |
| 2.02 + 5.02 | 87 | 4.3 | 4.1 | 44 |
| 2.02 + 7.01 + 8.01 | 80 | 3.2 | 4 | 39 |
| 2.02 + 8.01 | 226 | 4.7 | 4 | 48 |
| 2.02 + 7.01 | 712 | 3.8 | 3.7 | 40 |
| 1.01 + 7.01 | 76 | 1.6 | 1.3 | 21 |
| 1.01 | 188 | 1.6 | 1.3 | 13 |
| 1.01 + 1.02 + 2.03 | 60 | 1.3 | 1.3 | 5 |
| 5.02 + 7.01 | 339 | 1.4 | 1.3 | 13 |
| 7.01 | 1,010 | 1.5 | 1.3 | 14 |
| 5.02 | 1,077 | 1.2 | 1.1 | 7 |
| 5.02 + 8.01 | 71 | 1.2 | 1.1 | 7 |
| 8.01 | 1,487 | 1 | 1.1 | 8 |
| 7.01 + 8.01 | 202 | 1.7 | 1.1 | 20 |
| 1.01 + 2.03 | 338 | 1.1 | 1 | 3 |
