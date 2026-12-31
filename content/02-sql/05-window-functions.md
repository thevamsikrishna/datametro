---
title: Window functions
level: intermediate
minutes: 45
summary: Rank rows, compare a row with the previous one, and build running totals without losing the detail rows.
---

## The problem

You have daily sales per store. The manager asks three things: the best day of each store, the change since the previous day, and a running total for the month.

`GROUP BY` cannot do this well. It squeezes many rows into one, and here you want to *keep* every row and add something that looks at its neighbours. Before window functions, people wrote slow self joins for this. A **window function** calculates over a set of related rows and returns a value for each row.

## The idea

A window function has `OVER (...)` after it. Inside the brackets you describe which rows it can see:

- `PARTITION BY store`: split the rows into groups. The function never looks outside the current group.
- `ORDER BY day`: the order inside each group.
- A **frame**, such as "the last 3 rows": which part of the group counts.

The number of rows does not change. That is the big difference from `GROUP BY`.

```sql
DROP TABLE IF EXISTS daily_sales;
CREATE TABLE daily_sales (store TEXT, day TEXT, amount INTEGER);
INSERT INTO daily_sales VALUES
  ('A','2026-01-01',100), ('A','2026-01-02',150),
  ('A','2026-01-03',150), ('A','2026-01-04', 90),
  ('B','2026-01-01',200), ('B','2026-01-02', 80),
  ('B','2026-01-04',300);
```

(The runner script is in [SELECT, filter and sort](#/02-sql/01-select-filter-sort). SQLite supports window functions from version 3.25.)

```sql
SELECT store, day, amount,
       SUM(amount) OVER (PARTITION BY store) AS store_total,
       ROUND(100.0 * amount / SUM(amount) OVER (PARTITION BY store), 1) AS pct
FROM daily_sales
ORDER BY store, day;
```

```output
store  day         amount  store_total  pct
-----  ----------  ------  -----------  ----
A      2026-01-01  100     490          20.4
A      2026-01-02  150     490          30.6
A      2026-01-03  150     490          30.6
A      2026-01-04  90      490          18.4
B      2026-01-01  200     580          34.5
B      2026-01-02  80      580          13.8
B      2026-01-04  300     580          51.7
```

Every row is still there, and each knows its store's total.

Try different functions and frames on a small table:

```sim
{"name":"window"}
```

## Ranking

```sql
SELECT store, day, amount,
       ROW_NUMBER() OVER (PARTITION BY store ORDER BY amount DESC, day) AS row_num,
       RANK()       OVER (PARTITION BY store ORDER BY amount DESC) AS rnk,
       DENSE_RANK() OVER (PARTITION BY store ORDER BY amount DESC) AS dense
FROM daily_sales
ORDER BY store, row_num;
```

```output
store  day         amount  row_num  rnk  dense
-----  ----------  ------  -------  ---  -----
A      2026-01-02  150     1        1    1
A      2026-01-03  150     2        1    1
A      2026-01-01  100     3        3    2
A      2026-01-04  90      4        4    3
B      2026-01-04  300     1        1    1
B      2026-01-01  200     2        2    2
B      2026-01-02  80      3        3    3
```

The three differ only when there is a tie. Store A sold 150 twice:

- `ROW_NUMBER` always gives different numbers. Use it when you need exactly one row.
- `RANK` gives the same number to ties and then leaves a gap: 1, 1, 3.
- `DENSE_RANK` leaves no gap: 1, 1, 2. Use it for "the second highest *value*".

## Top N per group

This is the most common window pattern in data engineering, and a very common interview question. You cannot put a window function in `WHERE`, because `WHERE` runs before windows are calculated. So number the rows in one step and filter in the next.

```sql
WITH ranked AS (
  SELECT store, day, amount,
         ROW_NUMBER() OVER (PARTITION BY store ORDER BY amount DESC, day) AS rn
  FROM daily_sales
)
SELECT store, day, amount
FROM ranked
WHERE rn = 1
ORDER BY store;
```

```output
store  day         amount
-----  ----------  ------
A      2026-01-02  150
B      2026-01-04  300
```

Snowflake, BigQuery, Databricks and recent Spark SQL offer `QUALIFY`, which filters on windows directly. PostgreSQL and SQLite do not have it.

```sql
SELECT store, day, amount
FROM daily_sales
QUALIFY ROW_NUMBER() OVER (PARTITION BY store ORDER BY amount DESC, day) = 1;
```

## Look at the row before

`LAG` reads a value from an earlier row and `LEAD` from a later one.

```sql
SELECT store, day, amount,
       LAG(day)    OVER w AS prev_day,
       amount - LAG(amount) OVER w AS change
FROM daily_sales
WINDOW w AS (PARTITION BY store ORDER BY day)
ORDER BY store, day;
```

```output
store  day         amount  prev_day    change
-----  ----------  ------  ----------  ------
A      2026-01-01  100     NULL        NULL
A      2026-01-02  150     2026-01-01  50
A      2026-01-03  150     2026-01-02  0
A      2026-01-04  90      2026-01-03  -60
B      2026-01-01  200     NULL        NULL
B      2026-01-02  80      2026-01-01  -120
B      2026-01-04  300     2026-01-02  220
```

`WINDOW w AS (...)` names a window so that you write it once. The first row of each store has no earlier row, so it gets NULL. Look at store B on 4 January: its previous row is 2 January, because 3 January is missing. `LAG` means the previous *row*, not the previous *day*. If you need true day-over-day numbers, first fill in the missing days.

## Running totals and frames

```sql
SELECT store, day, amount,
       SUM(amount) OVER (PARTITION BY store ORDER BY day
                         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running,
       ROUND(AVG(amount) OVER (PARTITION BY store ORDER BY day
                         ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 1) AS avg_last_3
FROM daily_sales
ORDER BY store, day;
```

```output
store  day         amount  running  avg_last_3
-----  ----------  ------  -------  ----------
A      2026-01-01  100     100      100.0
A      2026-01-02  150     250      125.0
A      2026-01-03  150     400      133.3
A      2026-01-04  90      490      130.0
B      2026-01-01  200     200      200.0
B      2026-01-02  80      280      140.0
B      2026-01-04  300     580      193.3
```

The frame says which rows count for the current one: from the start until here, or this row and the two before it.

If you write `ORDER BY` but no frame, the standard default is `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`. `RANGE` treats rows with an equal sort value as one block. So with ties, a "running total" jumps by the whole block:

```sql
SELECT amount,
       SUM(amount) OVER (ORDER BY amount) AS default_range,
       SUM(amount) OVER (ORDER BY amount
                         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS with_rows
FROM daily_sales
WHERE store = 'A'
ORDER BY amount, with_rows;
```

```output
amount  default_range  with_rows
------  -------------  ---------
90      90             90
100     190            190
150     490            340
150     490            490
```

Both 150 rows show 490 in the first version. Write the frame yourself and use a unique sort order.

```steps
{"title":"Where windows fit in the logical order","steps":[{"title":"FROM and WHERE","text":"Rows are read and filtered. Windows do not exist yet, so you cannot filter on them here."},{"title":"GROUP BY and HAVING","text":"If present, rows are grouped. Windows then see the grouped rows."},{"title":"Window functions","text":"Each OVER clause is calculated over the rows that are left."},{"title":"QUALIFY, if the database has it","text":"Filters rows using window results."},{"title":"DISTINCT, ORDER BY, LIMIT","text":"The final clean-up. LIMIT does not change what the windows saw."}]}
```

Because grouping happens first, you can put an aggregate inside a window. `SUM(SUM(amount)) OVER (ORDER BY day)` is a running total of daily totals.

## In production

- **Windows need sorting.** The engine usually sorts each partition, which costs memory and may spill to disk. On Spark, all rows of a partition go through one task.
- **A window with no `PARTITION BY` puts all rows on one machine** in Spark, which logs a warning about it. Avoid it on large tables.
- **Popular keys are slow keys.** A partition with 100 million rows for one customer holds back the whole job.
- **Filter first.** A `WHERE` on date reduces the sort. But be careful: it also hides the earlier rows that `LAG` or a running total needs.
- **Make the order total.** Add a unique column to the window's `ORDER BY`, or a rerun can choose a different "latest" row, and your pipeline is no longer repeatable.

> **Interview:** For "second highest salary", ask whether ties count as one place. If so, use `DENSE_RANK() = 2`.

## Common mistakes

- **"window functions are not allowed in WHERE".** Calculate in a CTE and filter outside, or use `QUALIFY`.
- **The running total jumps.** Ties with the default `RANGE` frame. Use `ROWS`.
- **`LAST_VALUE` returns the current row.** The default frame ends at the current row. Set the frame to `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`, or use `FIRST_VALUE` with a reversed order. (Snowflake's default for `LAST_VALUE` covers the whole partition, so results differ between databases.)
- **`LAG` compares the wrong days.** There are gaps in the dates. Join to a calendar first.
- **Different "top" rows on each run.** Ties in `ORDER BY`. Add a tie-breaker.

## Practice

```exercise
{"task":"Show the two best days of each store. If two days are equal, the earlier day wins.","hint":"`ROW_NUMBER` with `ORDER BY amount DESC, day`, then keep `rn <= 2`.","solution":"WITH ranked AS (\n  SELECT store, day, amount,\n         ROW_NUMBER() OVER (PARTITION BY store ORDER BY amount DESC, day) AS rn\n  FROM daily_sales\n)\nSELECT store, rn, day, amount\nFROM ranked\nWHERE rn <= 2\nORDER BY store, rn;\n\n-- Output:\n-- store  rn  day         amount\n-- -----  --  ----------  ------\n-- A      1   2026-01-02  150\n-- A      2   2026-01-03  150\n-- B      1   2026-01-04  300\n-- B      2   2026-01-01  200","lang":"sql"}
```

```exercise
{"task":"For each store find the second highest **distinct** amount.","hint":"Ties must share a place without a gap. Which of the three ranking functions does that?","solution":"WITH ranked AS (\n  SELECT store, amount,\n         DENSE_RANK() OVER (PARTITION BY store ORDER BY amount DESC) AS place\n  FROM daily_sales\n)\nSELECT DISTINCT store, amount\nFROM ranked\nWHERE place = 2\nORDER BY store;\n\n-- Output:\n-- store  amount\n-- -----  ------\n-- A      100\n-- B      200","lang":"sql"}
```

```exercise
{"task":"Calculate the total per day for all stores together, and a running total across the days.","hint":"Group by day first. The window can then run over the grouped rows: `SUM(SUM(amount)) OVER (...)`.","solution":"SELECT day,\n       SUM(amount) AS day_total,\n       SUM(SUM(amount)) OVER (ORDER BY day\n         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running\nFROM daily_sales\nGROUP BY day\nORDER BY day;\n\n-- Output:\n-- day         day_total  running\n-- ----------  ---------  -------\n-- 2026-01-01  300        300\n-- 2026-01-02  230        530\n-- 2026-01-03  150        680\n-- 2026-01-04  390        1070","lang":"sql"}
```

```exercise
{"task":"List the days on which a store sold less than on its previous recorded day, with the drop in percent.","hint":"Get the previous amount with `LAG` in a CTE, then filter. Avoid whole-number division.","solution":"WITH with_prev AS (\n  SELECT store, day, amount,\n         LAG(amount) OVER (PARTITION BY store ORDER BY day) AS prev\n  FROM daily_sales\n)\nSELECT store, day, prev, amount,\n       ROUND(100.0 * (prev - amount) / prev, 1) AS drop_pct\nFROM with_prev\nWHERE amount < prev\nORDER BY store, day;\n\n-- Output:\n-- store  day         prev  amount  drop_pct\n-- -----  ----------  ----  ------  --------\n-- A      2026-01-04  150   90      40.0\n-- B      2026-01-02  200   80      60.0","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"A table has 100 rows in 4 stores. `SELECT SUM(x) OVER (PARTITION BY store)` returns how many rows?","options":["4","100","1"],"answer":1,"why":"Windows keep every row. `GROUP BY store` would return 4."},{"q":"Amounts are 90, 90, 80. Which function gives 1, 1, 2?","options":["`ROW_NUMBER`","`RANK`","`DENSE_RANK`"],"answer":2,"why":"RANK gives 1, 1, 3 and ROW_NUMBER gives 1, 2, 3."},{"q":"Why does `WHERE ROW_NUMBER() OVER (...) = 1` fail?","options":["WHERE runs before window functions are calculated","ROW_NUMBER starts at 0","A window needs GROUP BY"],"answer":0,"why":"Use a CTE and filter outside, or QUALIFY where it exists."},{"q":"What is the standard default frame when OVER has ORDER BY?","options":["The whole partition","Only the current row","RANGE from the start of the partition to the current row"],"answer":2,"why":"Rows with an equal sort value are included too, which surprises people in running totals."},{"q":"You keep only yesterday with WHERE, one row per store, and use `LAG(amount)` for the change since the day before. What do you get?","options":["The right change","NULL for every store","An error"],"answer":1,"why":"The filter removed the earlier rows before the window ran. Read one extra day, then filter in an outer step."}]
```

```cards
[{"q":"How is a window function different from GROUP BY?","a":"It keeps every row and adds a value calculated from related rows."},{"q":"ROW_NUMBER, RANK, DENSE_RANK on a tie for first?","a":"1, 2, 3 / 1, 1, 3 / 1, 1, 2."},{"q":"What do LAG and LEAD do?","a":"Read a value from an earlier or a later row in the window order."},{"q":"ROWS or RANGE?","a":"ROWS counts physical rows. RANGE treats equal sort values as one block."},{"q":"What does QUALIFY do?","a":"Filters on window results, as HAVING does for groups. PostgreSQL and SQLite do not have it."},{"q":"Pattern for the latest row per key?","a":"`ROW_NUMBER() OVER (PARTITION BY key ORDER BY updated_at DESC, id DESC)` and keep 1."},{"q":"Why avoid a window without PARTITION BY on big data?","a":"All rows must go through one worker."}]
```

## Sources

- [PostgreSQL tutorial: window functions](https://www.postgresql.org/docs/current/tutorial-window.html)
- [PostgreSQL: window function calls and frames](https://www.postgresql.org/docs/current/sql-expressions.html)
- [SQLite: window functions](https://www.sqlite.org/windowfunctions.html)
- [Snowflake: window function syntax and default frames](https://docs.snowflake.com/en/sql-reference/functions-window-syntax)
- [Snowflake: QUALIFY](https://docs.snowflake.com/en/sql-reference/constructs/qualify)
