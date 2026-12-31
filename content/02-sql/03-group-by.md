---
title: Grouping and aggregates
level: beginner
minutes: 35
summary: Turn many rows into totals, counts and averages per group, and avoid the errors that NULLs and mixed grains cause.
---

## The problem

A sales manager does not want eight million rows. She wants one line per city: how many orders, how much money, what is the average. And next month she wants the same table again, with the same meaning.

Turning many rows into few is called **aggregation**. In SQL it is done with `GROUP BY` and functions such as `SUM` and `COUNT`. It looks easy, and the syntax is. The hard part is saying exactly what is being counted.

## The idea: make piles, then summarise each pile

Think of sorting paper receipts. First you make a pile per city. Then you write one line per pile: number of receipts, total. `GROUP BY city` makes the piles, and the aggregate functions write the lines. After grouping, the individual receipts are gone. The grain has changed from *one row per order* to *one row per city*.

Create the data. (The runner script is in [SELECT, filter and sort](#/02-sql/01-select-filter-sort).)

```sql
DROP TABLE IF EXISTS sales;
CREATE TABLE sales (
  order_id INTEGER, customer TEXT, city TEXT,
  status TEXT, amount INTEGER, discount INTEGER
);
INSERT INTO sales VALUES
  (1,'Asha','Pune','paid',1200,100),
  (2,'Ravi','Delhi','paid',450,NULL),
  (3,'Meera','Pune','refunded',980,NULL),
  (4,'John','Delhi','paid',300,50),
  (5,'Asha','Pune','paid',700,NULL),
  (6,'Sana','Mumbai','paid',2500,0),
  (7,'Ravi','Delhi','refunded',450,NULL),
  (8,'Meera',NULL,'paid',1500,150);
```

```sql
SELECT city,
       COUNT(*)    AS orders,
       SUM(amount) AS total,
       AVG(amount) AS average,
       MAX(amount) AS largest
FROM sales
GROUP BY city
ORDER BY total DESC;
```

```output
city    orders  total  average  largest
------  ------  -----  -------  -------
Pune    3       2880   960.0    1200
Mumbai  1       2500   2500.0   2500
NULL    1       1500   1500.0   1500
Delhi   3       1200   400.0    450
```

Notice that the missing city forms its own group. `GROUP BY` puts all NULLs in one pile, even though NULLs are not equal to each other in a comparison.

Without `GROUP BY`, the whole table is one pile and you get exactly one row.

## The golden rule

Every column in `SELECT` must either be in `GROUP BY` or be inside an aggregate function. If you group by city and also select `customer`, which of the pile's customers should be shown? There is no right answer, so PostgreSQL, Snowflake, BigQuery and Spark refuse. SQLite does not refuse; it picks one, which is worse. Do not rely on that.

## Three kinds of COUNT

```sql
SELECT COUNT(*)                 AS all_rows,
       COUNT(discount)          AS rows_with_discount_value,
       COUNT(DISTINCT customer) AS customers
FROM sales;
```

```output
all_rows  rows_with_discount_value  customers
--------  ------------------------  ---------
8         4                         5
```

`COUNT(*)` counts rows. `COUNT(column)` counts rows where that column is not NULL. `COUNT(DISTINCT column)` counts different values. Mixing them up gives numbers that look reasonable and are wrong.

The other aggregates skip NULLs as well, and this changes averages:

```sql
SELECT AVG(discount)              AS avg_where_known,
       AVG(COALESCE(discount, 0)) AS avg_treating_missing_as_zero
FROM sales;
```

```output
avg_where_known  avg_treating_missing_as_zero
---------------  ----------------------------
75.0             37.5
```

Four known values add up to 300, so the first average divides by 4 and the second by 8. Neither is "the correct one". It depends on whether a missing discount means *none* or *unknown*. Ask the business, then write the answer in a comment.

## WHERE filters rows, HAVING filters groups

```sql
SELECT city, COUNT(*) AS paid_orders, SUM(amount) AS paid_total
FROM sales
WHERE status = 'paid'
GROUP BY city
HAVING SUM(amount) > 1000
ORDER BY paid_total DESC;
```

```output
city    paid_orders  paid_total
------  -----------  ----------
Mumbai  1            2500
Pune    2            1900
NULL    1            1500
```

`WHERE` runs before the piles are made, so it can only look at single rows. `HAVING` runs after, so it can look at totals. If a condition works in both places, put it in `WHERE`: fewer rows reach the grouping step.

```steps
{"title":"How the query above runs","steps":[{"title":"FROM","text":"Start with all 8 rows of sales."},{"title":"WHERE status = 'paid'","text":"Drop the 2 refunded rows. 6 rows remain."},{"title":"GROUP BY city","text":"Make piles: Pune (2 rows), Delhi (2 rows), Mumbai (1 row) and NULL (1 row)."},{"title":"Aggregates","text":"Calculate for each pile: Pune 1900, Delhi 750, Mumbai 2500, NULL 1500."},{"title":"HAVING SUM(amount) > 1000","text":"Drop whole piles. Delhi goes, because 750 is too small."},{"title":"SELECT and ORDER BY","text":"Output one row per remaining pile, sorted by the total."}]}
```

## Conditional aggregation

Often you want several measures side by side, each with its own filter. Put a `CASE` inside the aggregate. `CASE` returns one value per row, chosen by a condition.

```sql
SELECT city,
       SUM(CASE WHEN status = 'paid'     THEN amount ELSE 0 END) AS paid,
       SUM(CASE WHEN status = 'refunded' THEN amount ELSE 0 END) AS refunded,
       ROUND(100.0 * COUNT(CASE WHEN status = 'refunded' THEN 1 END) / COUNT(*), 1) AS refund_pct
FROM sales
GROUP BY city
ORDER BY city;
```

```output
city    paid  refunded  refund_pct
------  ----  --------  ----------
NULL    1500  0         0.0
Delhi   750   450       33.3
Mumbai  2500  0         0.0
Pune    1900  980       33.3
```

This also turns rows into columns, which is called a **pivot**. PostgreSQL and SQLite offer a shorter form, `SUM(amount) FILTER (WHERE status = 'paid')`. Snowflake has `COUNT_IF`, and BigQuery has `COUNTIF`.

The `100.0` is there for a reason. In PostgreSQL and SQLite, a whole number divided by a whole number gives a whole number, so `1 / 3` is `0`. BigQuery, Snowflake and Spark return a decimal. Writing `100.0 *` first is safe everywhere.

## Several levels at once

Reports often need city rows *and* a grand total. PostgreSQL, Snowflake, BigQuery and Spark support `GROUP BY ROLLUP (city)`, which adds a total row. `GROUPING SETS` lets you list exactly the combinations you want. SQLite has neither, so there you combine two queries with `UNION ALL`, as in the last exercise.

## In production

- **State the grain in a comment or in the table name**, such as `sales_daily_by_city`. Then test it: the grouping columns together must be unique.
- **Never average averages.** If Pune has 1,000 orders and Mumbai has 3, the mean of the two city averages is not the average order. Store the sum and the count, and divide at the end.
- **Distinct counts do not add up.** A customer active on Monday and Tuesday is one weekly customer, not two. You cannot sum daily distinct counts into a weekly number; recount from the detail.
- **Exact distinct counts are expensive on huge data,** because the engine must remember every value it has seen. When a small error is acceptable, use the approximate version: `APPROX_COUNT_DISTINCT` in Snowflake and BigQuery, `approx_count_distinct` in Spark.
- **Grouping moves data on a cluster.** All rows of a group must meet on one machine. Engines first aggregate on each machine and then combine, which is why `SUM` scales well.

> **Interview:** "What is the difference between WHERE and HAVING?" Say when each one runs, then add that a row filter belongs in WHERE because it reduces the work.

## Common mistakes

- **"column must appear in the GROUP BY clause".** You selected a detail column. Group by it, aggregate it, or remove it.
- **"aggregate functions are not allowed in WHERE".** Move the condition to `HAVING`.
- **The count is lower than expected.** You used `COUNT(column)` on a column with NULLs. Use `COUNT(*)`.
- **`COUNT(CASE WHEN x THEN 1 ELSE 0 END)` counts every row.** Zero is not NULL, so it is counted. Drop the `ELSE`, or use `SUM`.
- **Percentages are all 0.** Whole-number division. Multiply by `100.0` first.
- **Cities appear twice.** `'Pune'` and `'pune '` are different values. Clean the text before grouping.

## Practice

```exercise
{"task":"For each customer show the number of orders and the total amount. Only show customers with at least 2 orders.","hint":"The \"at least 2\" condition is about a group, so it goes in `HAVING`.","solution":"SELECT customer, COUNT(*) AS orders, SUM(amount) AS total\nFROM sales\nGROUP BY customer\nHAVING COUNT(*) >= 2\nORDER BY total DESC;\n\n-- Output:\n-- customer  orders  total\n-- --------  ------  -----\n-- Meera     2       2480\n-- Asha      2       1900\n-- Ravi      2       900","lang":"sql"}
```

```exercise
{"task":"In one row, show net revenue: paid amount minus discount, for paid orders only. Treat a missing discount as 0. Then show what happens if you forget to treat it.","hint":"`amount - NULL` is NULL, and `SUM` skips NULLs, so whole orders vanish from the total.","solution":"SELECT SUM(amount - COALESCE(discount, 0)) AS net_revenue,\n       SUM(amount - discount)              AS wrong_net_revenue\nFROM sales\nWHERE status = 'paid';\n\n-- Output:\n-- net_revenue  wrong_net_revenue\n-- -----------  -----------------\n-- 6350         5200","lang":"sql"}
```

```exercise
{"task":"Show the share of total revenue for each city as a percentage with one decimal. Name the missing city `unknown`.","hint":"Use a scalar subquery, `(SELECT SUM(amount) FROM sales)`, for the total and `COALESCE(city, 'unknown')` for the name.","solution":"SELECT COALESCE(city, 'unknown') AS city_name,\n       SUM(amount) AS total,\n       ROUND(100.0 * SUM(amount) / (SELECT SUM(amount) FROM sales), 1) AS pct\nFROM sales\nGROUP BY COALESCE(city, 'unknown')\nORDER BY total DESC;\n\n-- Output:\n-- city_name  total  pct\n-- ---------  -----  ----\n-- Pune       2880   35.6\n-- Mumbai     2500   30.9\n-- unknown    1500   18.6\n-- Delhi      1200   14.9","lang":"sql"}
```

```exercise
{"task":"Produce totals per status plus one `ALL` row at the bottom, without ROLLUP.","hint":"Write the grouped query and the grand total query with the same columns, and join them with `UNION ALL`. A sort column keeps the total last.","solution":"SELECT status, orders, total\nFROM (\n  SELECT status, COUNT(*) AS orders, SUM(amount) AS total, 0 AS sort_key\n  FROM sales GROUP BY status\n  UNION ALL\n  SELECT 'ALL', COUNT(*), SUM(amount), 1 FROM sales\n) AS t\nORDER BY sort_key, status;\n\n-- Output:\n-- status    orders  total\n-- --------  ------  -----\n-- paid      6       6650\n-- refunded  2       1430\n-- ALL       8       8080","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"A column holds 10, NULL, 20. What is `AVG` of it?","options":["10","NULL","15"],"answer":2,"why":"AVG skips NULL, so it is 30 divided by 2. You get 10 only if you turn NULL into 0 first."},{"q":"Which filter belongs in HAVING?","options":["Total amount above 1000","Status equals paid","Order date in January"],"answer":0,"why":"Only the total depends on the whole group. The other two look at single rows, so WHERE is right and faster."},{"q":"Daily distinct visitors are 100 and 120. What is the distinct count for both days together?","options":["220","Somewhere from 120 to 220","110"],"answer":1,"why":"Some people may have come on both days. You must recount from the detail rows."},{"q":"`COUNT(CASE WHEN paid THEN 1 ELSE 0 END)` returns:","options":["The number of paid rows","0","The number of all rows"],"answer":2,"why":"COUNT counts every value that is not NULL, and 0 is a value. Remove ELSE or use SUM."},{"q":"What is the grain after `GROUP BY city, order_date`?","options":["One row per city and date","One row per city","One row per order"],"answer":0,"why":"Each different combination of the grouping columns makes one row."}]
```

```cards
[{"q":"Difference between COUNT(*) and COUNT(col)?","a":"`COUNT(*)` counts rows. `COUNT(col)` counts rows where col is not NULL."},{"q":"How does GROUP BY treat NULL?","a":"All NULLs form one group."},{"q":"WHERE or HAVING: which runs first?","a":"WHERE filters rows before grouping. HAVING filters groups after it."},{"q":"What is conditional aggregation?","a":"A CASE inside an aggregate, such as `SUM(CASE WHEN status='paid' THEN amount ELSE 0 END)`."},{"q":"Why not average the averages?","a":"Groups have different sizes. Keep sum and count, and divide at the end."},{"q":"What does ROLLUP add?","a":"Subtotal and grand total rows."},{"q":"When is an approximate distinct count a good choice?","a":"On very large data, when a small error is acceptable in exchange for less memory and time."}]
```

## Sources

- [PostgreSQL tutorial: aggregate functions](https://www.postgresql.org/docs/current/tutorial-agg.html)
- [PostgreSQL: aggregate functions reference](https://www.postgresql.org/docs/current/functions-aggregate.html)
- [PostgreSQL: GROUP BY, GROUPING SETS and ROLLUP](https://www.postgresql.org/docs/current/queries-table-expressions.html)
- [SQLite: aggregate functions](https://www.sqlite.org/lang_aggfunc.html)
