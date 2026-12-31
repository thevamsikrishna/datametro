---
title: SELECT, filter and sort
level: beginner
minutes: 35
summary: Set up a practice database on your own machine and answer real questions with SELECT, WHERE, ORDER BY and LIMIT.
---

## The problem

You join an online shop as a data engineer. On the first morning a support lead asks: "Which orders from Pune are still unpaid, biggest first?" The answer is in a database with a few million orders. You cannot scroll through them, and exporting everything to a spreadsheet would be slow and out of date by lunch.

You need a way to say *what* you want and let the database work out *how* to fetch it. That is SQL (Structured Query Language). Almost every data system understands it: PostgreSQL, Snowflake, BigQuery, Redshift, Spark, Athena and Synapse all speak a version of it. The versions are called **dialects**. The core is the same everywhere, and this lesson covers the core.

## Tables, rows and columns

A database keeps data in **tables**. A table looks like a sheet: each **column** has a name and a type (text, number, date), and each **row** is one thing. In an `orders` table, one row is one order.

Before you query any table, ask one question: *what does one row mean?* This is called the **grain** of the table. Most wrong numbers in reports come from someone guessing the grain.

## Set up a practice database

Python includes SQLite, a complete small database that lives in one file. You do not need to install a server. Save this as `run_sql.py`:

```python
import sqlite3
import sys

con = sqlite3.connect("shop.db", isolation_level=None)
con.execute("PRAGMA foreign_keys = ON")
statement = ""
for line in open(sys.argv[1], encoding="utf-8"):
    statement += line
    if not sqlite3.complete_statement(statement):
        continue
    cur = con.execute(statement)
    statement = ""
    if cur.description:
        rows = [["NULL" if v is None else str(v) for v in r] for r in cur]
        head = [d[0] for d in cur.description]
        widths = [max(map(len, col)) for col in zip(head, *rows)]
        for r in [head, ["-" * w for w in widths], *rows]:
            print("  ".join(v.ljust(w) for v, w in zip(r, widths)).rstrip())
        print()
```

Save this as `setup.sql`, then run `python run_sql.py setup.sql` once:

```sql
CREATE TABLE orders (
  order_id   INTEGER PRIMARY KEY,
  customer   TEXT NOT NULL,
  city       TEXT,
  status     TEXT NOT NULL,
  amount     NUMERIC NOT NULL,
  ordered_on TEXT NOT NULL
);
INSERT INTO orders VALUES
  (1, 'Asha',  'Pune',   'paid',      1200, '2026-01-03'),
  (2, 'Ravi',  'Delhi',  'pending',    450, '2026-01-03'),
  (3, 'Meera', 'Pune',   'pending',    980, '2026-01-04'),
  (4, 'John',  NULL,     'paid',       300, '2026-01-05'),
  (5, 'Asha',  'Pune',   'cancelled',  700, '2026-01-06'),
  (6, 'Sana',  'Mumbai', 'paid',      2500, '2026-01-06'),
  (7, 'Ravi',  'Delhi',  'paid',       450, '2026-01-07'),
  (8, 'Meera', 'Pune',   'pending',   1500, '2026-01-08');
```

From now on, put each query in a file such as `q.sql`, end it with `;` and run `python run_sql.py q.sql`. Order 4 has `NULL` for its city. NULL means "no value recorded". It is not an empty string and it is not zero.

## Choose columns

`SELECT` lists the columns you want and `FROM` names the table. `AS` renames a column in the result; the new name is an **alias**. You can also calculate.

```sql
SELECT order_id, customer, amount, amount * 0.18 AS tax
FROM orders
LIMIT 3;
```

```output
order_id  customer  amount  tax
--------  --------  ------  -----
1         Asha      1200    216.0
2         Ravi      450     81.0
3         Meera     980     176.4
```

`SELECT *` means every column. It is fine for a quick look, but avoid it in saved code. If someone adds a column next month, your job silently changes shape.

## Filter rows with WHERE

`WHERE` keeps the rows for which the condition is true. Here is the support lead's question:

```sql
SELECT order_id, customer, amount
FROM orders
WHERE city = 'Pune' AND status = 'pending'
ORDER BY amount DESC;
```

```output
order_id  customer  amount
--------  --------  ------
8         Meera     1500
3         Meera     980
```

Text goes in **single** quotes. In standard SQL, double quotes are for column and table names. (BigQuery is an exception: it accepts both for text and uses backticks for names.)

| You want | Write |
|---|---|
| Not equal | `status <> 'paid'` |
| A range, both ends included | `amount BETWEEN 400 AND 1000` |
| One of a list | `city IN ('Pune', 'Delhi')` |
| Starts with A | `customer LIKE 'A%'` |
| Missing | `city IS NULL` |
| Not missing | `city IS NOT NULL` |

In `LIKE`, `%` matches any number of characters and `_` matches exactly one.

**Mix AND with OR carefully.** `AND` is evaluated before `OR`, just as multiplication comes before addition. This query looks as if it asks for unpaid orders in two cities:

```sql
SELECT order_id, city, status
FROM orders
WHERE city = 'Delhi' OR city = 'Pune' AND status = 'pending';
```

```output
order_id  city   status
--------  -----  -------
2         Delhi  pending
3         Pune   pending
7         Delhi  paid
8         Pune   pending
```

Order 7 is paid, yet it is in the result, because the database read it as "Delhi, or (Pune and pending)". Use brackets, or better, `city IN ('Delhi', 'Pune') AND status = 'pending'`.

## Sort and limit

A table has no natural order. Without `ORDER BY` the database may return rows in any order, and a different one tomorrow. `ASC` (small to large) is the default; `DESC` reverses it. You can sort by several columns: later ones break ties in earlier ones.

```sql
SELECT order_id, customer, amount
FROM orders
ORDER BY amount DESC, order_id
LIMIT 3;
```

```output
order_id  customer  amount
--------  --------  ------
6         Sana      2500
8         Meera     1500
1         Asha      1200
```

The second sort key matters. Orders 2 and 7 both cost 450. If a tie falls on the edge of your `LIMIT`, which row you get is luck unless a unique column decides.

`LIMIT` works in PostgreSQL, Snowflake, BigQuery, Spark and SQLite. SQL Server and Synapse use `SELECT TOP (3)`.

## The order the database thinks in

You write `SELECT` first, but logically it happens late. This explains many confusing errors.

```steps
{"title":"Logical order of a simple query","steps":[{"title":"FROM","text":"Find the table. All eight rows are available.","code":"FROM orders"},{"title":"WHERE","text":"Keep the rows where the condition is true. Rows where it is false or unknown are dropped. Column aliases do not exist yet.","code":"WHERE status = 'pending'"},{"title":"SELECT","text":"Calculate the output columns and give them their aliases.","code":"SELECT order_id, amount * 0.18 AS tax"},{"title":"ORDER BY","text":"Sort the result. Aliases exist now, so you can sort by them.","code":"ORDER BY tax DESC"},{"title":"LIMIT","text":"Cut the sorted list to the number of rows you asked for.","code":"LIMIT 2"}]}
```

So `WHERE tax > 100` fails in PostgreSQL, where `tax` is not known yet: repeat the expression instead. SQLite and Snowflake are more relaxed and accept an alias there, but portable SQL does not rely on it.

## In production

- **Read less.** Warehouses such as Snowflake, BigQuery and Redshift store each column separately. Naming three columns instead of `*` reads three columns' worth of data. On BigQuery's on-demand pricing the bytes read are what is billed, and `LIMIT` does not normally reduce them.
- **Filter on the partition column.** Large tables are usually split by date. `WHERE ordered_on >= '2026-01-01'` lets the engine skip whole files.
- **Do not wrap the filtered column in a function** when you can avoid it. `WHERE ordered_on >= '2026-01-01' AND ordered_on < '2026-02-01'` can use an index or skip partitions. The month extracted by a function often cannot.
- **Look before you transform.** With any new table, check a few rows, the row count, the newest date and which columns contain NULL.

> **Tip:** For date ranges prefer `>= start AND < next_start` over `BETWEEN`. If the column holds times as well as dates, `BETWEEN '2026-01-01' AND '2026-01-31'` loses almost all of 31 January.

## Common mistakes

- **`WHERE city = NULL` returns nothing.** Comparing anything with NULL gives "unknown", never true. Use `IS NULL`.
- **`WHERE city <> 'Pune'` quietly loses the row with no city.** Unknown is dropped here too. Add `OR city IS NULL` if you want it.
- **Too many rows from an AND/OR mix.** Add brackets, or use `IN`.
- **"no such column: Pune".** You used double quotes or none. Text needs single quotes. SQLite sometimes forgives double quotes, which hides the bug until you move to PostgreSQL.
- **The top 10 changes on every run.** There is a tie in the sort column. Add a unique column to `ORDER BY`.

## Practice

Predict the number of rows before you run each one.

```exercise
{"task":"Show the order id, customer and amount of all **paid** orders of 450 or more, largest first.","hint":"Two conditions joined with `AND`, then `ORDER BY ... DESC`.","solution":"SELECT order_id, customer, amount\nFROM orders\nWHERE status = 'paid' AND amount >= 450\nORDER BY amount DESC;\n\n-- Output:\n-- order_id  customer  amount\n-- --------  --------  ------\n-- 6         Sana      2500\n-- 1         Asha      1200\n-- 7         Ravi      450","lang":"sql"}
```

```exercise
{"task":"Marketing wants every order that is **not** from Pune, including orders where the city is unknown.","hint":"`city <> 'Pune'` alone drops the NULL city. What condition is true for that row?","solution":"SELECT order_id, customer, city\nFROM orders\nWHERE city <> 'Pune' OR city IS NULL\nORDER BY order_id;\n\n-- Output:\n-- order_id  customer  city\n-- --------  --------  ------\n-- 2         Ravi      Delhi\n-- 4         John      NULL\n-- 6         Sana      Mumbai\n-- 7         Ravi      Delhi","lang":"sql"}
```

```exercise
{"task":"List each city that appears in the table once, in alphabetical order, leaving out missing cities.","hint":"`SELECT DISTINCT` removes repeated rows from the result.","solution":"SELECT DISTINCT city\nFROM orders\nWHERE city IS NOT NULL\nORDER BY city;\n\n-- Output:\n-- city\n-- ------\n-- Delhi\n-- Mumbai\n-- Pune","lang":"sql"}
```

```exercise
{"task":"Show the **second** page of orders, newest first, with 3 orders per page. Make the paging stable.","hint":"`LIMIT 3 OFFSET 3` skips the first three rows. Add a tie-breaker, because two orders share 6 January.","solution":"SELECT order_id, customer, ordered_on\nFROM orders\nORDER BY ordered_on DESC, order_id DESC\nLIMIT 3 OFFSET 3;\n\n-- Output:\n-- order_id  customer  ordered_on\n-- --------  --------  ----------\n-- 5         Asha      2026-01-06\n-- 4         John      2026-01-05\n-- 3         Meera     2026-01-04","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"A table has 10 rows and 2 of them have a NULL city. `WHERE city <> 'Pune'` is run and 3 rows are from Pune. How many rows come back?","options":["7","5","2"],"answer":1,"why":"10 minus 3 from Pune minus 2 with NULL. The NULL rows compare as unknown and WHERE keeps only true. 7 would be right only if NULL counted as \"not Pune\"."},{"q":"Which clause is logically evaluated first?","options":["`FROM`","`SELECT`","`WHERE`"],"answer":0,"why":"The database must know the table before it can filter or calculate. `SELECT` is written first but comes after `WHERE`."},{"q":"What does `a OR b AND c` mean?","options":["`(a OR b) AND c`","It depends on the database","`a OR (b AND c)`"],"answer":2,"why":"AND binds tighter than OR in standard SQL. Brackets make the intent clear to the next reader too."},{"q":"You run the same `SELECT ... LIMIT 10` twice without `ORDER BY`. What is guaranteed?","options":["The same 10 rows, in insertion order","At most 10 rows, and nothing about which ones","The 10 newest rows"],"answer":1,"why":"Without ORDER BY the engine may return any rows. Small tables often look stable, which is why this bug appears only later at scale."},{"q":"Why avoid `SELECT *` in a scheduled job?","options":["Its result changes when the table changes, and it reads columns you do not need","It is not standard SQL","It cannot be combined with WHERE"],"answer":0,"why":"It is standard and works with WHERE, but it ties your job to a shape that can change, and reads extra data in column-based warehouses."}]
```

```cards
[{"q":"What is the grain of a table?","a":"What one row stands for, such as one order, or one item in an order."},{"q":"What does NULL mean?","a":"No value is recorded. It is different from zero and from an empty string."},{"q":"How do you test for a missing value?","a":"`IS NULL` or `IS NOT NULL`, never `= NULL`."},{"q":"What do `%` and `_` match in LIKE?","a":"`%` matches any number of characters, `_` matches exactly one."},{"q":"Logical order of a simple query?","a":"FROM, WHERE, SELECT, ORDER BY, LIMIT."},{"q":"Why add a unique column at the end of ORDER BY?","a":"It breaks ties, so the result and any LIMIT are the same on every run."},{"q":"Safest way to filter January by date?","a":"`d >= '2026-01-01' AND d < '2026-02-01'`."}]
```

## Sources

- [PostgreSQL tutorial: querying a table](https://www.postgresql.org/docs/current/tutorial-select.html)
- [PostgreSQL: sorting rows](https://www.postgresql.org/docs/current/queries-order.html)
- [PostgreSQL: comparison functions and operators](https://www.postgresql.org/docs/current/functions-comparison.html)
- [SQLite: SELECT](https://www.sqlite.org/lang_select.html)
- [Python: sqlite3 module](https://docs.python.org/3/library/sqlite3.html)
