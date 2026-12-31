---
title: SQL interview practice
level: intermediate
minutes: 90
summary: Solve fourteen SQL questions that are really asked, with tested answers, traps and likely follow-ups.
---

## The problem

In a SQL interview most people can write a join. They lose points in three other places: they do not ask what one row means, they miss the trap in the data (ties, NULLs, repeats), and they cannot say how they would check the answer.

This lesson gives fourteen questions, from easy to hard. Try each one before you read the answer. Every query was run on SQLite, and the output is real.

## How to answer

```steps
{"title":"Five minutes per question","steps":[{"title":"Say the grain","text":"What is one row of the input, and what is one row of the result? \"One row per customer, also those without orders.\""},{"title":"Ask about the traps","text":"Ties, NULLs, repeated rows, time zone, refunds. Two questions are enough. If nobody answers, state your assumption."},{"title":"Say the plan, then write","text":"\"I will number the orders per customer and keep the first.\" The interviewer can correct you before you have written twenty lines."},{"title":"Test with your eyes","text":"Walk one normal row and one nasty row through the query."},{"title":"Talk about size","text":"Which step reads or sorts the most? What would you filter earlier? How would you compare the total with the source?"}]}
```

## The practice data

Use `run_sql.py` from [SELECT, filter and sort](#/02-sql/01-select-filter-sort) and run this file once:

```sql
-- setup
CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, name TEXT, region TEXT);
CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER, ordered_on TEXT, status TEXT, amount INTEGER);
CREATE TABLE order_items (order_id INTEGER, line_no INTEGER, product TEXT, quantity INTEGER, unit_price INTEGER);
CREATE TABLE raw_orders (row_id INTEGER, order_id INTEGER, status TEXT, amount INTEGER, updated_at TEXT);
CREATE TABLE employees (emp_id INTEGER, name TEXT, dept TEXT, salary INTEGER, manager_id INTEGER);
CREATE TABLE logins (customer_id INTEGER, login_on TEXT);
CREATE TABLE prices (product TEXT, price INTEGER, valid_from TEXT);
INSERT INTO customers VALUES (1,'Asha','West'), (2,'Noah','West'), (3,'Lin','East'), (4,'Sam','East'), (5,'Ravi','East');
INSERT INTO orders VALUES
  (101,1,'2026-01-05','paid',100), (102,1,'2026-01-20','paid',250), (103,2,'2026-01-20','refunded',80),
  (104,3,'2026-02-03','paid',300), (105,1,'2026-02-10','paid',250), (106,3,'2026-02-10','pending',40),
  (107,4,'2026-03-02','paid',120), (108,NULL,'2026-03-02','paid',60);
INSERT INTO order_items VALUES
  (101,1,'mug',2,50), (102,1,'lamp',1,200), (102,2,'mug',1,50), (104,1,'desk',1,300),
  (105,1,'lamp',1,200), (105,2,'mug',1,50), (107,1,'mug',2,60), (108,1,'mug',1,60);
INSERT INTO raw_orders VALUES
  (1,101,'pending',100,'2026-01-05 09:00'), (2,101,'paid',100,'2026-01-05 10:00'),
  (3,102,'paid',250,'2026-01-20 08:00'), (4,102,'paid',250,'2026-01-20 08:00'), (5,109,'paid',75,'2026-03-03 07:00');
INSERT INTO employees VALUES
  (1,'Mira','Data',200,NULL), (2,'Tom','Data',150,1), (3,'Eva','Data',150,1), (4,'Raj','Data',120,2),
  (5,'Lea','Ops',130,1), (6,'Jon','Ops',140,5);
INSERT INTO logins VALUES
  (1,'2026-03-01'), (1,'2026-03-02'), (1,'2026-03-02'), (1,'2026-03-03'), (1,'2026-03-07'),
  (2,'2026-03-01'), (2,'2026-03-03'), (2,'2026-03-04');
INSERT INTO prices VALUES ('mug',50,'2026-01-01'), ('mug',60,'2026-03-01'), ('lamp',200,'2026-01-01'), ('desk',300,'2026-01-01');
```

## Warm-up

### 1. Paid orders per customer, including customers with none

```sql
SELECT c.name, COUNT(o.order_id) AS paid_orders, COALESCE(SUM(o.amount), 0) AS paid_amount
FROM customers c
LEFT JOIN orders o ON o.customer_id = c.customer_id AND o.status = 'paid'
GROUP BY c.customer_id, c.name
ORDER BY c.customer_id;
```

```output
name  paid_orders  paid_amount
----  -----------  -----------
Asha  3            600
Noah  0            0
Lin   1            300
Sam   1            120
Ravi  0            0
```

**Listens for:** the status test sits in `ON`. In `WHERE` it would remove Noah and Ravi, and the left join would act as an inner join. `COUNT(o.order_id)` gives 0 where `COUNT(*)` gives 1. **Follow-up:** "Order 108 has no customer. Where is its money?" Not in this report, so the total is 60 below the orders table.

### 2. Which customers never ordered? Why does the first try return nothing?

```sql
SELECT COUNT(*) AS not_in_result
FROM customers WHERE customer_id NOT IN (SELECT customer_id FROM orders);

SELECT name FROM customers c
WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id);
```

```output
not_in_result
-------------
0

name
----
Ravi
```

**Listens for:** the subquery contains a NULL (order 108). `5 NOT IN (1, 2, NULL)` is *unknown*, not true, so no row passes. `NOT EXISTS` has no such problem. **Follow-up:** "How else?" A left join with `WHERE o.order_id IS NULL`.

### 3. Employees who earn more than their manager

```sql
SELECT e.name, e.salary, m.name AS manager, m.salary AS manager_salary
FROM employees e JOIN employees m ON m.emp_id = e.manager_id
WHERE e.salary > m.salary;
```

```output
name  salary  manager  manager_salary
----  ------  -------  --------------
Jon   140     Lea      130
```

**Listens for:** a self join with clear names. The inner join drops Mira, who has no manager; say that this is intended. **Follow-up:** "Show the whole chain above Raj." That needs a recursive CTE.

### 4. Second highest salary per department

```sql
WITH ranked AS (
  SELECT dept, name, salary, DENSE_RANK() OVER (PARTITION BY dept ORDER BY salary DESC) AS place
  FROM employees
)
SELECT dept, name, salary FROM ranked WHERE place = 2 ORDER BY dept, name;
```

```output
dept  name  salary
----  ----  ------
Data  Eva   150
Data  Tom   150
Ops   Lea   130
```

**Listens for:** you *ask* about ties. Tom and Eva share second place. `ROW_NUMBER` would show only one of them, and which one is chance. **Follow-up:** "And if a department has one person?" It is missing from the result; agree whether it should appear with NULL.

## The daily work of a data engineer

### 5. Keep the newest version of each order

```sql
WITH numbered AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, row_id DESC) AS rn
  FROM raw_orders
)
SELECT order_id, status, amount, updated_at FROM numbered WHERE rn = 1 ORDER BY order_id;
```

```output
order_id  status  amount  updated_at
--------  ------  ------  ----------------
101       paid    100     2026-01-05 10:00
102       paid    250     2026-01-20 08:00
109       paid    75      2026-03-03 07:00
```

**Listens for:** the tie-breaker. Order 102 has two rows with the same time. Without `row_id` a rerun could pick another row. **Follow-up:** "Why not `SELECT DISTINCT`?" Order 101 has two *different* rows, so both would stay.

### 6. Delete exact repeats from the table itself

```sql
CREATE TABLE raw_copy AS SELECT * FROM raw_orders;
DELETE FROM raw_copy WHERE row_id NOT IN (
  SELECT MIN(row_id) FROM raw_copy GROUP BY order_id, status, amount, updated_at
);
SELECT row_id, order_id, status FROM raw_copy ORDER BY row_id;
```

```output
row_id  order_id  status
------  --------  -------
1       101       pending
2       101       paid
3       102       paid
5       109       paid
```

**Listens for:** first run it as a `SELECT` and count, then delete inside a transaction, with a copy to go back to. **Follow-up:** "The table has two billion rows." Then write the clean rows into a new table, or one partition at a time, and swap.

### 7. The revenue doubled after a join. Why?

```sql
SELECT 'joined to items' AS query, SUM(o.amount) AS revenue
FROM orders o JOIN order_items i ON i.order_id = o.order_id WHERE o.status = 'paid'
UNION ALL
SELECT 'orders only', SUM(amount) FROM orders WHERE status = 'paid'
UNION ALL
SELECT 'from the items', SUM(i.quantity * i.unit_price)
FROM orders o JOIN order_items i ON i.order_id = o.order_id WHERE o.status = 'paid';
```

```output
query            revenue
---------------  -------
joined to items  1580
orders only      1080
from the items   1080
```

**Listens for:** the word **fan-out**. Orders 102 and 105 have two items each, so their amount is added twice. Use the amount at its own grain, or sum the items. **Follow-up:** "Would `SUM(DISTINCT o.amount)` fix it?" No. Two different orders of 250 would count once.

### 8. Compare source and target after a load

A support question: "The target is wrong. Which orders are missing, extra or different?" Here `orders` is the target.

```sql
WITH src AS (
  SELECT order_id, status, amount FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, row_id DESC) AS rn
    FROM raw_orders) WHERE rn = 1
), tgt AS (SELECT order_id, status, amount FROM orders WHERE order_id < 104)
SELECT s.order_id, 'missing in target' AS problem FROM src s LEFT JOIN tgt t USING (order_id) WHERE t.order_id IS NULL
UNION ALL
SELECT t.order_id, 'extra in target' FROM tgt t LEFT JOIN src s USING (order_id) WHERE s.order_id IS NULL
UNION ALL
SELECT s.order_id, 'different' FROM src s JOIN tgt t USING (order_id)
WHERE s.status <> t.status OR s.amount <> t.amount
ORDER BY 1;
```

```output
order_id  problem
--------  -----------------
103       extra in target
109       missing in target
```

**Listens for:** both directions and the same time range on both sides. Equal row counts prove little: here both sides have three orders and two are wrong. **Follow-up:** "What if `status` can be NULL?" `<>` then gives unknown and the difference is hidden; use `IS DISTINCT FROM`.

### 9. Rows into columns

```sql
SELECT substr(ordered_on, 1, 7) AS month,
       SUM(CASE WHEN status = 'paid' THEN amount ELSE 0 END) AS paid,
       SUM(CASE WHEN status = 'refunded' THEN amount ELSE 0 END) AS refunded,
       ROUND(100.0 * SUM(status = 'paid') / COUNT(*), 1) AS paid_pct
FROM orders GROUP BY month ORDER BY month;
```

```output
month    paid  refunded  paid_pct
-------  ----  --------  --------
2026-01  350   80        66.7
2026-02  550   0         66.7
2026-03  180   0         100.0
```

**Listens for:** `100.0`, because whole-number division would cut the result. `SUM(status = 'paid')` works in SQLite and MySQL; elsewhere write a `CASE`. **Follow-up:** "A new status appears." This report ignores it silently, so add an *other* column.

## Time and order

### 10. Change against the previous month

```sql
WITH m AS (
  SELECT substr(ordered_on, 1, 7) AS month, SUM(amount) AS paid
  FROM orders WHERE status = 'paid' GROUP BY 1
)
SELECT month, paid, LAG(paid) OVER (ORDER BY month) AS previous,
       ROUND(100.0 * (paid - LAG(paid) OVER (ORDER BY month)) / LAG(paid) OVER (ORDER BY month), 1) AS change_pct
FROM m ORDER BY month;
```

```output
month    paid  previous  change_pct
-------  ----  --------  ----------
2026-01  350   NULL      NULL
2026-02  550   350       57.1
2026-03  180   550       -67.3
```

**Listens for:** group first, then use the window. A month without sales has no row, and `LAG` would then compare with the wrong month. **Follow-up:** "The previous month is 0?" Division by zero; use `NULLIF(previous, 0)`.

### 11. Daily numbers without holes

```sql
WITH RECURSIVE days(d) AS (
  SELECT '2026-02-08' UNION ALL SELECT date(d, '+1 day') FROM days WHERE d < '2026-02-11'
)
SELECT d, COALESCE(SUM(o.amount), 0) AS paid
FROM days LEFT JOIN orders o ON o.ordered_on = d AND o.status = 'paid'
GROUP BY d ORDER BY d;
```

```output
d           paid
----------  ----
2026-02-08  0
2026-02-09  0
2026-02-10  250
2026-02-11  0
```

**Listens for:** a missing day is not zero until you say so. In a warehouse you would join to the date dimension. **Follow-up:** "Whose midnight?" Agree on a time zone for the business day.

### 12. The longest run of login days

```sql
WITH d AS (SELECT DISTINCT customer_id, login_on FROM logins),
g AS (
  SELECT customer_id, login_on,
         julianday(login_on) - ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY login_on) AS grp
  FROM d
), runs AS (
  SELECT customer_id, MIN(login_on) AS first_day, COUNT(*) AS days FROM g GROUP BY customer_id, grp
)
SELECT customer_id, first_day, days FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY days DESC, first_day) AS rn FROM runs
) WHERE rn = 1 ORDER BY customer_id;
```

```output
customer_id  first_day   days
-----------  ----------  ----
1            2026-03-01  3
2            2026-03-03  2
```

**Listens for:** the idea of **gaps and islands**: date minus row number stays the same inside a run. `DISTINCT` first, because a second login on one day would break it. **Follow-up:** "Sessions with 30 minutes of silence between them." Mark a new session with `LAG`, then make a running sum of the marks.

### 13. The price that was valid on the order date

```sql
SELECT o.order_id, o.ordered_on, i.product, i.unit_price AS charged,
       (SELECT p.price FROM prices p
        WHERE p.product = i.product AND p.valid_from <= o.ordered_on
        ORDER BY p.valid_from DESC LIMIT 1) AS list_price
FROM orders o JOIN order_items i USING (order_id)
WHERE i.product = 'mug' ORDER BY o.order_id;
```

```output
order_id  ordered_on  product  charged  list_price
--------  ----------  -------  -------  ----------
101       2026-01-05  mug      50       50
102       2026-01-20  mug      50       50
105       2026-02-10  mug      50       50
107       2026-03-02  mug      60       60
108       2026-03-02  mug      60       60
```

**Listens for:** the newest price that is *not later* than the order. A plain join on product gives two rows per order. **Follow-up:** "On a large table?" Make a `valid_to` with `LEAD`, then use a range join; some engines have `ASOF JOIN`.

### 14. This filter is slow. What do you change?

```sql
CREATE INDEX idx_orders_day ON orders (ordered_on);
EXPLAIN QUERY PLAN SELECT order_id, amount FROM orders WHERE substr(ordered_on, 1, 7) = '2026-02';
EXPLAIN QUERY PLAN SELECT order_id, amount FROM orders WHERE ordered_on >= '2026-02-01' AND ordered_on < '2026-03-01';
```

```output
id  parent  notused  detail
--  ------  -------  -----------
2   0       216      SCAN orders

id  parent  notused  detail
--  ------  -------  ------------------------------------------------------------------------
3   0       165      SEARCH orders USING INDEX idx_orders_day (ordered_on>? AND ordered_on<?)
```

**Listens for:** `SCAN` reads everything and `SEARCH` uses the index. A function around the column hides it from the index, and in a warehouse it can stop partition pruning in the same way. **Follow-up:** "It is still slow." Read the plan, compare estimated and real rows, then look for a join that multiplies.

## In production

Interview queries run once. Yours run every night, so add what the interview leaves out. Say which engine you use, because `QUALIFY`, date functions and `MERGE` differ. Test the grain with a query that must return no rows. Compare the total with the source. Filter on the partition column. Bind values from users as parameters.

> **Interview:** If you do not remember a function name, say so and write what it should do: "I need the first day of the month; in PostgreSQL that is `date_trunc`." Nobody fails for a name. People fail for guessing in silence.

## Common mistakes

- **Writing at once.** Symptom: you solve another question. Fix: repeat the grain of the result in one sentence.
- **`NOT IN` with a nullable column.** Symptom: an empty result. Fix: `NOT EXISTS`.
- **A window without a tie-breaker.** Symptom: the result changes between runs. Fix: end the `ORDER BY` with a unique column.
- **`DISTINCT` as a repair.** Symptom: the total looks right until two real rows are equal. Fix: find the join that multiplies.
- **Learning answers by heart.** Symptom: the first follow-up stops you. Fix: change one rule in each question and solve it again.

## Practice

```exercise
{"task":"Customers whose paid amount is above the average of their region. Customers without paid orders count as 0 in the average.","hint":"First one row per customer (question 1), then `AVG(...) OVER (PARTITION BY region)`.","solution":"WITH per_customer AS (\n  SELECT c.customer_id, c.name, c.region, COALESCE(SUM(o.amount), 0) AS paid\n  FROM customers c LEFT JOIN orders o ON o.customer_id = c.customer_id AND o.status = 'paid'\n  GROUP BY c.customer_id, c.name, c.region\n), scored AS (\n  SELECT *, AVG(paid) OVER (PARTITION BY region) AS region_avg FROM per_customer\n)\nSELECT region, name, paid, region_avg FROM scored WHERE paid > region_avg ORDER BY region, name;\n\n-- Output:\n-- region  name  paid  region_avg\n-- ------  ----  ----  ----------\n-- East    Lin   300   140.0\n-- West    Asha  600   300.0","lang":"sql"}
```

```exercise
{"task":"For each customer with paid orders, show the days between the first and the second paid order. Customers with only one get NULL.","hint":"Number the paid orders per customer, then take the date of number 1 and of number 2 with `MAX(CASE ...)`.","solution":"WITH n AS (\n  SELECT customer_id, ordered_on,\n         ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY ordered_on, order_id) AS rn\n  FROM orders WHERE status = 'paid' AND customer_id IS NOT NULL\n)\nSELECT customer_id,\n       MAX(CASE WHEN rn = 1 THEN ordered_on END) AS first_order,\n       CAST(julianday(MAX(CASE WHEN rn = 2 THEN ordered_on END))\n          - julianday(MAX(CASE WHEN rn = 1 THEN ordered_on END)) AS INTEGER) AS days_to_second\nFROM n GROUP BY customer_id ORDER BY customer_id;\n\n-- Output:\n-- customer_id  first_order  days_to_second\n-- -----------  -----------  --------------\n-- 1            2026-01-05   15\n-- 3            2026-02-03   NULL\n-- 4            2026-03-02   NULL","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"`COUNT(*)` after a LEFT JOIN shows 1 for a customer without orders. Why?","options":["The unmatched customer still produces one row","NULL counts as an order","The join is wrong"],"answer":0,"why":"The left row is kept with NULLs on the right. Count a column from the right table to get 0."},{"q":"Salaries are 200, 150, 150, 120. Which filter finds everyone with the second highest salary?","options":["`ROW_NUMBER() = 2`","`RANK() = 3`","`DENSE_RANK() = 2`"],"answer":2,"why":"DENSE_RANK gives 1, 2, 2, 3. ROW_NUMBER = 2 returns only one of the two people."},{"q":"Source and target have the same number of rows. What does that prove?","options":["The load is correct","Very little: one row can be missing and another extra","The amounts are equal"],"answer":1,"why":"Compare keys in both directions, and compare sums or hashes of the values."},{"q":"Date minus row number is equal for several rows of a customer. What are they?","options":["Repeats","Days without login","Consecutive days"],"answer":2,"why":"Both grow by one each day, so the difference stays the same until there is a gap."},{"q":"Which filter lets an index on `ordered_on` work?","options":["A range: from the first day up to, not including, the first day of the next month","`substr(ordered_on, 1, 7) = '2026-02'`","Both work equally well"],"answer":0,"why":"The bare column can be searched. A function around it must be calculated for each row."}]
```

```cards
[{"q":"First sentence of every answer?","a":"What one row of the result means."},{"q":"Fan-out","a":"A join that repeats rows of one side, so sums become too high."},{"q":"NOT IN with a NULL in the list","a":"Returns no rows. Use NOT EXISTS."},{"q":"Gaps and islands","a":"Finding runs of consecutive rows, often with date minus row number."},{"q":"Condition in ON or in WHERE of a left join?","a":"In ON it limits the matches and keeps the left rows. In WHERE it removes left rows without a match."},{"q":"Safe way to delete repeats","a":"Select and count first, keep a copy, delete in a transaction, count again."},{"q":"Why is IS DISTINCT FROM useful?","a":"It compares values and treats NULL as a normal value."}]
```

## Sources

- [PostgreSQL: SELECT and joins](https://www.postgresql.org/docs/current/sql-select.html)
- [PostgreSQL: subquery expressions, including NOT IN and NULL](https://www.postgresql.org/docs/current/functions-subquery.html)
- [PostgreSQL: IS DISTINCT FROM](https://www.postgresql.org/docs/current/functions-comparison.html)
- [SQLite: window functions](https://www.sqlite.org/windowfunctions.html)
- [SQLite: EXPLAIN QUERY PLAN](https://www.sqlite.org/eqp.html)
