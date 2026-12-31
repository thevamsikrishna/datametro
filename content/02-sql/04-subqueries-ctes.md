---
title: Subqueries and CTEs
level: intermediate
minutes: 35
summary: Break a hard question into named steps with subqueries and CTEs, choose between EXISTS and IN, and walk a hierarchy with recursion.
---

## The problem

"Which customers spent more than the average customer?" You cannot answer this in one pass. First you need a total per customer. Then the average of those totals. Then a comparison. Each step needs the result of the one before.

You could save each step in a temporary table, but for a single question that is a lot of clutter. SQL lets you put a query inside another query (a **subquery**) or give steps names at the top (a **common table expression**, or **CTE**). This is how real transformation code is built, so readability matters as much as correctness.

## The data

The runner script is in [SELECT, filter and sort](#/02-sql/01-select-filter-sort).

```sql
DROP TABLE IF EXISTS purchases;
DROP TABLE IF EXISTS blocked;
DROP TABLE IF EXISTS staff;
CREATE TABLE purchases (order_id INTEGER, customer TEXT, amount INTEGER, day TEXT);
INSERT INTO purchases VALUES
  (1,'Asha',1200,'2026-01-03'), (2,'Ravi',450,'2026-01-03'),
  (3,'Meera',980,'2026-01-04'), (4,'Asha',700,'2026-01-06'),
  (5,'Sana',2500,'2026-01-06'), (6,'Ravi',300,'2026-01-07');
CREATE TABLE blocked (customer TEXT);
INSERT INTO blocked VALUES ('Ravi'), (NULL);
CREATE TABLE staff (id INTEGER, name TEXT, manager_id INTEGER);
INSERT INTO staff VALUES
  (1,'Leela',NULL), (2,'Omar',1), (3,'Nina',1), (4,'Dev',2), (5,'Tara',4);
```

## Three places for a subquery

**1. As a single value.** A **scalar subquery** returns one row and one column, and can stand anywhere a value can.

```sql
SELECT order_id, amount
FROM purchases
WHERE amount > (SELECT AVG(amount) FROM purchases)
ORDER BY order_id;
```

```output
order_id  amount
--------  ------
1         1200
5         2500
```

If such a subquery returns two rows, PostgreSQL and most other databases raise an error. SQLite silently takes the first row, so be careful when you practise there. If it returns none, the value is NULL.

**2. As a list or an existence test**, with `IN` or `EXISTS`.

**3. As a table**, in `FROM`. This one is called a derived table. Give it an alias, because many databases insist on one.

## Correlated subqueries

A **correlated** subquery mentions a column of the outer query, so logically it runs once per outer row. Here: each customer's most expensive order.

```sql
SELECT p.customer, p.order_id, p.amount
FROM purchases AS p
WHERE p.amount = (
  SELECT MAX(x.amount) FROM purchases AS x WHERE x.customer = p.customer
)
ORDER BY p.customer;
```

```output
customer  order_id  amount
--------  --------  ------
Asha      1         1200
Meera     3         980
Ravi      2         450
Sana      5         2500
```

Good optimizers rewrite many of these into joins. When they cannot, a million outer rows can mean a million small queries. A [window function](#/02-sql/05-window-functions) usually does this job in one pass.

## EXISTS, IN, and the NOT IN trap

`EXISTS` asks "is there at least one matching row?" and may stop at the first. For positive checks, `IN` and `EXISTS` keep the same rows and are usually planned alike. The negative forms differ:

```sql
-- Customers who are not blocked, using NOT IN
SELECT DISTINCT customer FROM purchases
WHERE customer NOT IN (SELECT customer FROM blocked);

-- The same question with NOT EXISTS
SELECT DISTINCT p.customer FROM purchases AS p
WHERE NOT EXISTS (SELECT 1 FROM blocked AS b WHERE b.customer = p.customer)
ORDER BY p.customer;
```

```output
customer
--------
(no rows)

customer
--------
Asha
Meera
Sana
```

`blocked` contains one NULL. For Asha, `NOT IN ('Ravi', NULL)` means "not Ravi AND not equal to NULL". The second part is unknown, so the row is dropped, and so is every other row. Use `NOT EXISTS` as your habit.

## CTEs: name your steps

Back to the first question. With `WITH`, each step gets a name and reads from top to bottom.

```sql
WITH customer_totals AS (
  SELECT customer, SUM(amount) AS total
  FROM purchases
  GROUP BY customer
),
overall AS (
  SELECT AVG(total) AS avg_total FROM customer_totals
)
SELECT t.customer, t.total, o.avg_total
FROM customer_totals AS t
CROSS JOIN overall AS o
WHERE t.total > o.avg_total
ORDER BY t.total DESC;
```

```output
customer  total  avg_total
--------  -----  ---------
Sana      2500   1532.5
Asha      1900   1532.5
```

```flow
{"title":"The query as a small pipeline","nodes":[{"id":"p","label":"purchases","col":0,"row":0,"detail":"Six rows, one per order."},{"id":"t","label":"customer_totals","col":1,"row":0,"detail":"One row per customer: Asha 1900, Meera 980, Ravi 750, Sana 2500."},{"id":"o","label":"overall","col":2,"row":1,"detail":"One row: the average of the four totals, 1532.5. This is not the average order."},{"id":"r","label":"Result","col":3,"row":0,"detail":"Customers whose total is above the average."}],"edges":[["p","t","GROUP BY customer"],["t","o","AVG(total)"],["t","r"],["o","r","compare"]]}
```

A CTE exists only for the statement it belongs to. A good habit is **one job per step**: select and clean, then join, then aggregate, then format. To debug, change the last `SELECT` to read from an earlier step and check its row count.

## Is a CTE calculated once?

Do not assume so. It depends on the engine:

- **PostgreSQL** 12 and later merges a CTE into the main query if it is used once, not recursive and has no side effects. If it is used several times, it is normally calculated once and kept. `AS MATERIALIZED` and `AS NOT MATERIALIZED` override this.
- **BigQuery** runs a non-recursive CTE once for *each* reference. A heavy CTE used three times is run three times.
- **Other engines** decide by their own optimizer. Look at the query plan.

If an expensive step is needed many times, write it to a temporary or real table.

## Recursive CTEs

Some data points to itself: staff and managers, folders in folders, parts in parts. The depth is not known in advance, so a fixed number of joins cannot do it. A **recursive CTE** has a starting query, `UNION ALL`, and a query that reads the CTE itself. It repeats until a round adds no rows.

```sql
WITH RECURSIVE tree AS (
  SELECT id, name, 1 AS level, name AS path
  FROM staff WHERE manager_id IS NULL
  UNION ALL
  SELECT s.id, s.name, t.level + 1, t.path || ' > ' || s.name
  FROM staff AS s
  JOIN tree AS t ON s.manager_id = t.id
)
SELECT level, name, path FROM tree ORDER BY path;
```

```output
level  name   path
-----  -----  -------------------------
1      Leela  Leela
2      Nina   Leela > Nina
2      Omar   Leela > Omar
3      Dev    Leela > Omar > Dev
4      Tara   Leela > Omar > Dev > Tara
```

Always think about loops. If Leela's manager were Tara, a query starting from Leela would never end. Add a limit such as `WHERE t.level < 20`.

## In production

- **CTE chains are the usual style in transformation tools** such as [dbt](#/04-modeling-warehousing/12-dbt): inputs at the top, one logical change per step, and a final `SELECT`.
- **Know when to stop.** When a query has ten steps, or two jobs repeat the same step, move that step into its own tested table or view.
- **Filter early.** Put date filters in the first step. Many optimizers push filters down for you, but not through every kind of step.
- **Name steps by content**, such as `paid_orders`, not `tmp1`. The next reader is often you at 3 a.m.

> **Tip:** `SELECT 1` inside `EXISTS` is only a convention. What matters is whether a row comes back, not what is in it.

## Common mistakes

- **`NOT IN` returns nothing.** The list contains a NULL. Use `NOT EXISTS`.
- **"more than one row returned by a subquery".** A scalar subquery found several rows. Aggregate it, or add the missing filter.
- **The average is not what you expected.** The average order (about 1022) and the average customer total (1532.5) are different things. Check the grain of each step.
- **A query got slower after a CTE was reused.** The engine may run it once per reference. Save it as a table.
- **A recursive query never finishes.** There is a cycle in the data. Add a level limit.

## Practice

```exercise
{"task":"Find the days on which total sales were higher than the average daily total.","hint":"First step: total per day. Second step: compare each total with the average of that step.","solution":"WITH daily AS (\n  SELECT day, SUM(amount) AS total FROM purchases GROUP BY day\n)\nSELECT day, total\nFROM daily\nWHERE total > (SELECT AVG(total) FROM daily)\nORDER BY day;\n\n-- Output:\n-- day         total\n-- ----------  -----\n-- 2026-01-03  1650\n-- 2026-01-06  3200","lang":"sql"}
```

```exercise
{"task":"List customers who ordered on more than one day and never placed an order above 1000.","hint":"Use a grouped step for the days and `NOT EXISTS` for the second condition.","solution":"WITH repeaters AS (\n  SELECT customer\n  FROM purchases\n  GROUP BY customer\n  HAVING COUNT(DISTINCT day) > 1\n)\nSELECT r.customer\nFROM repeaters AS r\nWHERE NOT EXISTS (\n  SELECT 1 FROM purchases AS p\n  WHERE p.customer = r.customer AND p.amount > 1000\n);\n\n-- Output:\n-- customer\n-- --------\n-- Ravi","lang":"sql"}
```

```exercise
{"task":"Build a list of all dates from 2026-01-03 to 2026-01-07 with the total sales, showing 0 for days without orders.","hint":"Generate the dates with a recursive CTE: start with the first date and add one day until the last. In SQLite, `date(d, '+1 day')` adds a day. Then LEFT JOIN.","solution":"WITH RECURSIVE days AS (\n  SELECT '2026-01-03' AS day\n  UNION ALL\n  SELECT date(day, '+1 day') FROM days WHERE day < '2026-01-07'\n)\nSELECT d.day, COALESCE(SUM(p.amount), 0) AS total\nFROM days AS d\nLEFT JOIN purchases AS p ON p.day = d.day\nGROUP BY d.day\nORDER BY d.day;\n\n-- Output:\n-- day         total\n-- ----------  -----\n-- 2026-01-03  1650\n-- 2026-01-04  980\n-- 2026-01-05  0\n-- 2026-01-06  3200\n-- 2026-01-07  300","lang":"sql"}
```

```exercise
{"task":"Show how many people are below each manager, directly or indirectly.","hint":"Start the recursion from every direct pair (manager, employee), then extend each pair downwards.","solution":"WITH RECURSIVE below AS (\n  SELECT manager_id AS boss, id AS person\n  FROM staff WHERE manager_id IS NOT NULL\n  UNION ALL\n  SELECT b.boss, s.id\n  FROM below AS b\n  JOIN staff AS s ON s.manager_id = b.person\n)\nSELECT m.name, COUNT(*) AS people_below\nFROM below AS b\nJOIN staff AS m ON m.id = b.boss\nGROUP BY m.id, m.name\nORDER BY people_below DESC, m.name;\n\n-- Output:\n-- name   people_below\n-- -----  ------------\n-- Leela  4\n-- Omar   2\n-- Dev    1","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"Which subquery is correlated?","options":["One that returns a single value","One that uses a column of the outer query","One placed in FROM"],"answer":1,"why":"Correlated means it depends on the current outer row. Returning one value is what makes a subquery scalar, a separate property."},{"q":"`x NOT IN (1, 2, NULL)` for x = 5 is:","options":["True","False","Unknown"],"answer":2,"why":"5 is not 1 and not 2, but comparing 5 with NULL is unknown, so the whole test is unknown and WHERE drops the row."},{"q":"How often does BigQuery run a non-recursive CTE that is referenced three times?","options":["Three times","Once","Never, it is only a comment"],"answer":0,"why":"Non-recursive CTEs are not materialized there. PostgreSQL would normally calculate it once in this case, which is why the habit misleads people."},{"q":"When does a recursive CTE stop?","options":["After 100 rows","When a round returns no new rows","As soon as the table has been read once"],"answer":1,"why":"Each round uses the previous round's rows. An empty round ends it, so a cycle in the data can run forever."},{"q":"What is the lifetime of a CTE?","options":["The session","Until you drop it","The single statement it is written in"],"answer":2,"why":"Temporary tables last for a session. A CTE disappears with its statement."}]
```

```cards
[{"q":"What is a CTE?","a":"A named query, written with WITH, that later parts of the same statement can read like a table."},{"q":"What is a scalar subquery?","a":"A subquery that returns one row and one column, usable as a single value."},{"q":"Why prefer NOT EXISTS to NOT IN?","a":"One NULL in the NOT IN list means the test is never true, so no rows are returned."},{"q":"Parts of a recursive CTE?","a":"A starting query, UNION ALL, and a query that reads the CTE itself."},{"q":"How do you protect a recursive query from cycles?","a":"Carry a level counter and stop at a limit, or track the visited path."},{"q":"How do you debug a chain of CTEs?","a":"Point the final SELECT at each step in turn and check its rows and count."},{"q":"When should a CTE become a table?","a":"When it is expensive and reused, shared by several jobs, or needs its own tests."}]
```

## Sources

- [PostgreSQL: WITH queries](https://www.postgresql.org/docs/current/queries-with.html)
- [PostgreSQL: subquery expressions](https://www.postgresql.org/docs/current/functions-subquery.html)
- [SQLite: the WITH clause](https://www.sqlite.org/lang_with.html)
- [BigQuery: query syntax and CTEs](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/query-syntax)
