---
title: Joins
level: beginner
minutes: 40
summary: Combine tables with the right kind of join, predict the row count, and spot the joins that lose or multiply rows.
---

## The problem

The finance team asks for "revenue per customer name". You open the database. The `orders` table has amounts but only a `customer_id`. The names are in a `customers` table. Neither table can answer the question alone.

Databases split data like this on purpose. If the name were copied into every order, one spelling fix would mean changing thousands of rows. So each fact is stored once, and a **join** puts the pieces back together when you ask a question.

Joins are also where most wrong numbers are born. A bad join does not fail. It returns a neat table with missing or doubled money. The goal here is not only to write a join, but to know *how many rows* it should give.

## Keys connect tables

A **primary key** is a column that identifies one row, such as `customers.customer_id`. A **foreign key** is a column in another table that points to it, such as `orders.customer_id`. A join matches rows where the two are equal.

Create this small data set. (The runner script is in [SELECT, filter and sort](#/02-sql/01-select-filter-sort); any other database works too.)

```sql
CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE orders2 (order_id INTEGER PRIMARY KEY, customer_id INTEGER, amount INTEGER);
CREATE TABLE payments (payment_id INTEGER PRIMARY KEY, order_id INTEGER, paid INTEGER);

INSERT INTO customers VALUES (1,'Asha'), (2,'Ravi'), (3,'Meera');
INSERT INTO orders2 VALUES (101,1,1200), (102,1,300), (103,2,450), (104,9,800);
INSERT INTO payments VALUES (1,101,700), (2,101,500), (3,103,450);
```

Look for the awkward rows before you go on. Meera has no order. Order 104 points to customer 9, who does not exist. Order 101 was paid in two parts. Real data always contains rows like these.

## INNER JOIN: only the matches

```sql
SELECT o.order_id, c.name, o.amount
FROM orders2 AS o
INNER JOIN customers AS c ON c.customer_id = o.customer_id
ORDER BY o.order_id;
```

```output
order_id  name  amount
--------  ----  ------
101       Asha  1200
102       Asha  300
103       Ravi  450
```

`o` and `c` are short aliases for the tables. `ON` states the matching rule. Order 104 disappeared because it has no match, and so did Meera. `JOIN` on its own means `INNER JOIN`.

## LEFT JOIN: keep everything on the left

A `LEFT JOIN` keeps every row of the first table. Where nothing matches, the columns from the second table are NULL.

```sql
SELECT o.order_id, c.name, o.amount
FROM orders2 AS o
LEFT JOIN customers AS c ON c.customer_id = o.customer_id
ORDER BY o.order_id;
```

```output
order_id  name  amount
--------  ----  ------
101       Asha  1200
102       Asha  300
103       Ravi  450
104       NULL  800
```

Now the 800 is still there, with an unknown name. In a pipeline this is usually the safer choice: a missing customer becomes visible instead of silently lowering revenue.

| Join | Rows you keep | Typical use |
|---|---|---|
| `INNER JOIN` | Matches only | Both sides must exist |
| `LEFT JOIN` | All left rows, plus matches | Add details to a fact table |
| `RIGHT JOIN` | All right rows, plus matches | Rare; swap the tables and use LEFT |
| `FULL OUTER JOIN` | Everything from both | Compare two systems |
| `CROSS JOIN` | Every pair | Build a calendar or a grid |

Change the join type here and watch which rows survive.

```sim
{"name":"joins"}
```

## Find rows with no match

"Which customers never ordered?" is an **anti join**: keep the left rows that have no partner. There are two good ways.

```sql
SELECT c.name
FROM customers AS c
WHERE NOT EXISTS (
  SELECT 1 FROM orders2 AS o WHERE o.customer_id = c.customer_id
);

SELECT c.name
FROM customers AS c
LEFT JOIN orders2 AS o ON o.customer_id = c.customer_id
WHERE o.order_id IS NULL;
```

```output
name
-----
Meera

name
-----
Meera
```

Avoid `NOT IN (subquery)` for this. If the subquery returns even one NULL, `NOT IN` returns no rows at all.

## Predict the row count

For every left row, a join produces **one output row per match**. Match two rows, get two rows. This growth is called **fan-out**.

```flow
{"title":"How one order becomes two rows","nodes":[{"id":"order","label":"Order 101, 1200","col":0,"row":0,"detail":"One row in orders2. The amount is stored once."},{"id":"p1","label":"Payment 1, 700","col":1,"row":0,"detail":"Matches order 101, so it makes output row 1."},{"id":"p2","label":"Payment 2, 500","col":1,"row":1,"detail":"Also matches order 101, so it makes output row 2."},{"id":"r1","label":"101, 1200, 700","col":2,"row":0,"detail":"The order amount 1200 is copied here."},{"id":"r2","label":"101, 1200, 500","col":2,"row":1,"detail":"The same 1200 is copied again. A SUM of amount now counts it twice."},{"id":"sum","label":"SUM = 2400","col":3,"row":0,"detail":"Wrong. The order was worth 1200."}],"edges":[["order","p1","matches"],["order","p2","matches"],["p1","r1"],["p2","r2"],["r1","sum"],["r2","sum"]]}
```

Here is the bug in SQL, and its fix. The fix is to bring the many side down to one row per order *before* joining.

```sql
-- Wrong: order 101 is counted twice
SELECT SUM(o.amount) AS order_total
FROM orders2 AS o
LEFT JOIN payments AS p ON p.order_id = o.order_id;

-- Right: one payment row per order first
SELECT SUM(o.amount) AS order_total, SUM(p.paid) AS paid_total
FROM orders2 AS o
LEFT JOIN (
  SELECT order_id, SUM(paid) AS paid
  FROM payments
  GROUP BY order_id
) AS p ON p.order_id = o.order_id;
```

```output
order_total
-----------
3950

order_total  paid_total
-----------  ----------
2750         1650
```

The total was 3950 and should be 2750. Nothing warned you. (Grouping has [its own lesson](#/02-sql/03-group-by).)

## ON or WHERE?

With a `LEFT JOIN`, a condition on the right table belongs in `ON`. In `WHERE` it runs after the join, removes the NULL rows, and turns your left join back into an inner join.

```sql
SELECT c.name, o.order_id
FROM customers AS c
LEFT JOIN orders2 AS o ON o.customer_id = c.customer_id AND o.amount > 400
ORDER BY c.name;

SELECT c.name, o.order_id
FROM customers AS c
LEFT JOIN orders2 AS o ON o.customer_id = c.customer_id
WHERE o.amount > 400
ORDER BY c.name;
```

```output
name   order_id
-----  --------
Asha   101
Meera  NULL
Ravi   103

name  order_id
----  --------
Asha  101
Ravi  103
```

The first keeps Meera. The second loses her.

## In production

- **Check the key before you join.** Confirm the "one" side is unique: `SELECT customer_id, COUNT(*) FROM customers GROUP BY customer_id HAVING COUNT(*) > 1` should return nothing. Snowflake (on standard tables) and BigQuery let you declare a primary key but do not enforce it, so a declared key is not proof.
- **Compare counts before and after.** A left join to a table with a unique key must return exactly the left table's row count. Make it an automatic test.
- **Match types and formatting.** `'00123'` as text and `123` as a number are different keys. So are `'abc '` and `'abc'`.
- **Size matters.** On a distributed engine such as Spark, joining two large tables moves both across the network so that equal keys meet. Filter rows and drop columns first. A small table can be copied to every worker instead, which is called a broadcast join.
- **Watch popular keys.** If a third of your events have the user id `unknown`, one worker gets a third of the work. This is called **skew**.

> **Interview:** "Table A has 5 rows and B has 5 rows. What are the smallest and largest counts for an inner join?" Zero, if nothing matches, and 25, if every row has the same key.

## Common mistakes

- **Totals went up after adding a join.** Fan-out. Group the many side first, or check that the key is unique.
- **Rows vanished after adding a join.** An inner join dropped unmatched rows. Use a left join and count the NULLs.
- **A left join behaves like an inner join.** A right-table filter is in `WHERE`. Move it to `ON`.
- **"ambiguous column name".** Both tables have that column. Prefix every column with its table alias.
- **NULL keys never match.** `NULL = NULL` is unknown, so rows with a missing key do not join to each other, even in a full join.
- **The query never ends.** The `ON` condition is missing or always true, so you built a cross join: a million times a million.

## Practice

```exercise
{"task":"List every customer with the number of orders they placed. Customers with none must show 0.","hint":"Start from `customers` with a LEFT JOIN. Count a column from `orders2`, not `COUNT(*)`, because the unmatched row still exists.","solution":"SELECT c.name, COUNT(o.order_id) AS orders\nFROM customers AS c\nLEFT JOIN orders2 AS o ON o.customer_id = c.customer_id\nGROUP BY c.customer_id, c.name\nORDER BY c.name;\n\n-- Output:\n-- name   orders\n-- -----  ------\n-- Asha   2\n-- Meera  0\n-- Ravi   1","lang":"sql"}
```

```exercise
{"task":"Find **orphan** orders: orders whose customer does not exist.","hint":"This is an anti join starting from `orders2`.","solution":"SELECT o.order_id, o.customer_id, o.amount\nFROM orders2 AS o\nLEFT JOIN customers AS c ON c.customer_id = o.customer_id\nWHERE c.customer_id IS NULL;\n\n-- Output:\n-- order_id  customer_id  amount\n-- --------  -----------  ------\n-- 104       9            800","lang":"sql"}
```

```exercise
{"task":"For every order show the amount, the total paid and the balance still due. Orders with no payment have paid 0.","hint":"Sum the payments per order in a subquery, left join it, and use `COALESCE(x, 0)` to turn NULL into 0.","solution":"SELECT o.order_id, o.amount,\n       COALESCE(p.paid, 0) AS paid,\n       o.amount - COALESCE(p.paid, 0) AS due\nFROM orders2 AS o\nLEFT JOIN (\n  SELECT order_id, SUM(paid) AS paid FROM payments GROUP BY order_id\n) AS p ON p.order_id = o.order_id\nORDER BY o.order_id;\n\n-- Output:\n-- order_id  amount  paid  due\n-- --------  ------  ----  ---\n-- 101       1200    1200  0\n-- 102       300     0     300\n-- 103       450     450   0\n-- 104       800     0     800","lang":"sql"}
```

```exercise
{"task":"A table can join to itself. List each pair of orders from the same customer once.","hint":"Join `orders2 AS a` to `orders2 AS b` on the customer. Use `a.order_id < b.order_id` to avoid pairing a row with itself or listing the pair twice.","solution":"SELECT a.customer_id, a.order_id AS first_order, b.order_id AS second_order\nFROM orders2 AS a\nJOIN orders2 AS b\n  ON b.customer_id = a.customer_id AND a.order_id < b.order_id;\n\n-- Output:\n-- customer_id  first_order  second_order\n-- -----------  -----------  ------------\n-- 1            101          102","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"`orders` has 100 rows. You LEFT JOIN a table where some keys appear twice. The result has:","options":["Exactly 100 rows","100 rows or more","100 rows or fewer"],"answer":1,"why":"A left join never loses left rows, but each extra match adds one. Exactly 100 holds only if the key on the right is unique."},{"q":"You need all customers, with their 2026 orders if they have any. Where does the filter on order year go?","options":["In the `ON` clause","In the `WHERE` clause","It makes no difference"],"answer":0,"why":"In WHERE it would remove customers without 2026 orders, because their order columns are NULL. For an INNER JOIN it would make no difference."},{"q":"Which is the safest way to find customers without orders if `orders.customer_id` can be NULL?","options":["`NOT IN (SELECT customer_id FROM orders)`","`INNER JOIN` with `<>`","`NOT EXISTS`"],"answer":2,"why":"One NULL in the list makes NOT IN return nothing. A join with `<>` pairs each customer with every other customer's orders."},{"q":"Two rows have a NULL join key, one in each table. In an INNER JOIN they:","options":["Match each other","Never match","Cause an error"],"answer":1,"why":"`NULL = NULL` is unknown, not true. Some databases offer `IS NOT DISTINCT FROM` for NULL-safe matching."},{"q":"Revenue doubled for some orders after joining `payments`. What is the best fix?","options":["Add `DISTINCT`","Aggregate payments to one row per order, then join","Change LEFT JOIN to INNER JOIN"],"answer":1,"why":"DISTINCT may hide the problem or delete real rows that look equal. The join type does not change the fan-out."}]
```

```cards
[{"q":"What does INNER JOIN return?","a":"Only the combinations where the join condition is true."},{"q":"What does LEFT JOIN add to an inner join?","a":"Left rows without a match, with NULL in the right table's columns."},{"q":"What is fan-out?","a":"One row matching several rows and being repeated, which inflates sums."},{"q":"What is an anti join?","a":"Rows from one table with no match in the other, usually written with NOT EXISTS."},{"q":"How do you prevent fan-out?","a":"Make the many side unique on the join key first, by grouping or removing duplicates."},{"q":"What is an orphan row?","a":"A row whose foreign key points to a row that does not exist."},{"q":"What is a CROSS JOIN good for?","a":"Building every combination, such as every date with every store, so gaps become visible."}]
```

## Sources

- [PostgreSQL: joins between tables](https://www.postgresql.org/docs/current/tutorial-join.html)
- [PostgreSQL: joined table syntax](https://www.postgresql.org/docs/current/queries-table-expressions.html)
- [Snowflake: constraints overview](https://docs.snowflake.com/en/sql-reference/constraints-overview)
- [BigQuery: primary and foreign keys](https://docs.cloud.google.com/bigquery/docs/primary-foreign-keys)
