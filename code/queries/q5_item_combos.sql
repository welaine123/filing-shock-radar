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
