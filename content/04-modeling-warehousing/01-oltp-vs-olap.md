---
title: OLTP and OLAP
level: beginner
minutes: 25
summary: Explain why the database that runs an app and the database that answers business questions are built differently, and choose the right one for a job.
---

## The problem

Kettle Lane is an online kitchen shop. One PostgreSQL database runs everything: the website, the baskets, the payments. It works well.

Then the finance manager asks: "What was revenue per product category, per month, for the last three years?" An analyst runs that query at noon. It reads tens of millions of order lines. The disk is busy, the memory fills with old orders, and customers trying to pay now wait several seconds for a page.

Nobody wrote bad code. Two different kinds of work were sharing one machine:

- **Many tiny jobs:** find one order, change one row, answer in milliseconds.
- **A few huge jobs:** read millions of rows, add them up, return a small table.

These have names. **OLTP** (online transaction processing) is the first kind. **OLAP** (online analytical processing) is the second. A large part of data engineering is moving data safely from one to the other.

## What each side is built for

A **transaction** is a group of changes that must all happen or not happen at all. When a customer pays, the payment row and the order status must change together. OLTP systems are built around this promise.

OLAP systems are built around **scans**: reading a lot of rows but only a few columns, then grouping them.

| Question | OLTP | OLAP |
|---|---|---|
| Typical work | Insert or update one order | Sum sales by month |
| Rows touched | A few | Thousands to billions |
| Columns touched | Most of the row | A few |
| Who uses it | The app, thousands of users at once | Analysts, dashboards, models |
| Data kept | Mostly current state | Current state plus history |
| Table design | Normalized, little repetition | Star schema or wide tables |
| Physical layout | Row by row | Column by column |
| Examples | PostgreSQL, MySQL, SQL Server | Snowflake, BigQuery, Redshift, ClickHouse |

> **Tip:** OLTP and OLAP describe the *work*, not the brand. You can run an analytical query on PostgreSQL. It is fine for a small company. It stops being fine when the two kinds of work start to hurt each other.

## Why the layout matters so much

Picture an order table with four columns. A **row store** writes a whole order, then the next whole order. To fetch order 1002 it jumps to one place and reads everything about it. Perfect for an app.

A **column store** writes all the order ids together, then all the dates, then all the amounts. To add up amounts it reads only that one stretch. The ids and dates are never touched.

This small program stores the same 1,000 orders both ways and counts how many bytes each question needs.

```python
orders = [(1000 + i, f"customer-{i % 50:04d}@example.com", "2026-03-%02d" % (i % 28 + 1), 20 + i % 7)
          for i in range(1000)]

# Row store: each order is one record
row_store = ["|".join(map(str, o)).encode() for o in orders]
# Column store: each column is one block
col_store = {name: "|".join(str(o[i]) for o in orders).encode()
             for i, name in enumerate(["id", "email", "day", "amount"])}

print("Total of all amounts:", sum(o[3] for o in orders))
print("Bytes read, row store:   ", sum(len(r) for r in row_store))
print("Bytes read, column store:", len(col_store["amount"]))
print()
print("One full order, row store: read", len(row_store[2]), "bytes in one place")
print("One full order, column store: visit", len(col_store), "separate blocks")
```

```output
Total of all amounts: 22997
Bytes read, row store:    44000
Bytes read, column store: 2999

One full order, row store: read 44 bytes in one place
One full order, column store: visit 4 separate blocks
```

The analytical question reads far less from the column store. The single-order lookup is simple in the row store and awkward in the column store.

Columns also compress well. A column of dates holds similar values next to each other, so the engine can store "this value, repeated 40 times" instead of 40 copies. Less data on disk means less data to read.

## How the data gets across

```flow
{
 "title": "From running the shop to understanding the shop",
 "nodes": [
  {
   "id": "app",
   "label": "Shop website",
   "col": 0,
   "row": 0,
   "detail": "Customers browse and pay. Every click becomes a small read or write that must finish in milliseconds."
  },
  {
   "id": "oltp",
   "label": "Orders database (OLTP)",
   "col": 1,
   "row": 0,
   "detail": "Holds the current truth: this order is paid, that basket is open. Normalized tables, row storage, indexes on keys."
  },
  {
   "id": "copy",
   "label": "Copy job",
   "col": 2,
   "row": 0,
   "detail": "Reads new and changed rows on a schedule, or streams them. It should put very little load on the source."
  },
  {
   "id": "wh",
   "label": "Warehouse (OLAP)",
   "col": 3,
   "row": 0,
   "detail": "Holds years of history in column storage. Tables are shaped for questions, not for the app."
  },
  {
   "id": "bi",
   "label": "Dashboards",
   "col": 4,
   "row": 0,
   "detail": "Finance asks heavy questions here. A slow query annoys an analyst, never a paying customer."
  },
  {
   "id": "replica",
   "label": "Read replica",
   "col": 2,
   "row": 1,
   "detail": "A read-only live copy of the orders database. A useful first step: it protects the app, but it is still a row store with the app's table design."
  }
 ],
 "edges": [
  [
   "app",
   "oltp",
   "read and write"
  ],
  [
   "oltp",
   "copy",
   "extract"
  ],
  [
   "copy",
   "wh",
   "load"
  ],
  [
   "wh",
   "bi",
   "query"
  ],
  [
   "oltp",
   "replica",
   "replicate"
  ]
 ]
}
```

Notice what you gain and what you pay. You gain isolation, speed and history. You pay with **freshness**: the warehouse is behind by minutes or hours. You also now own a pipeline that can break.

## The same data, two questions

Here is the shop in SQLite, which is a row store. The SQL is much the same in any database. What changes is how much work is behind it.

```sql
CREATE TABLE orders (
  order_id INTEGER PRIMARY KEY, customer TEXT, category TEXT,
  order_date TEXT, status TEXT, amount INTEGER);
INSERT INTO orders VALUES
  (1001,'Asha','Kettles','2026-01-14','paid',60),
  (1002,'Ben','Pans','2026-01-20','paid',85),
  (1003,'Asha','Pans','2026-02-02','open',40),
  (1004,'Chen','Kettles','2026-02-11','paid',60),
  (1005,'Ben','Kettles','2026-02-19','paid',75);

-- OLTP: one order, by key, then change it
UPDATE orders SET status = 'paid' WHERE order_id = 1003;
SELECT order_id, customer, status FROM orders WHERE order_id = 1003;

-- OLAP: every row, few columns, grouped
SELECT substr(order_date,1,7) AS month, category, COUNT(*) AS orders, SUM(amount) AS revenue
FROM orders WHERE status = 'paid'
GROUP BY month, category ORDER BY month, category;
```

```output
order_id | customer | status
---------+----------+-------
1003     | Asha     | paid

month   | category | orders | revenue
--------+----------+--------+--------
2026-01 | Kettles  | 1      | 60
2026-01 | Pans     | 1      | 85
2026-02 | Kettles  | 2      | 135
2026-02 | Pans     | 1      | 40
```

Ask the database how it plans to do each one.

```sql
EXPLAIN QUERY PLAN SELECT * FROM orders WHERE order_id = 1003;
EXPLAIN QUERY PLAN SELECT category, SUM(amount) FROM orders GROUP BY category;
```

```output
id | parent | notused | detail
---+--------+---------+--------------------------------------------------
2  | 0      | 33      | SEARCH orders USING INTEGER PRIMARY KEY (rowid=?)

id | parent | notused | detail
---+--------+---------+-----------------------------
6  | 0      | 216     | SCAN orders
8  | 0      | 0       | USE TEMP B-TREE FOR GROUP BY
```

`SEARCH` means it jumps straight to the row using the key. `SCAN` means it reads the whole table. With five rows nobody cares. With five hundred million rows, the scan is most of the cost, and column storage is what makes it bearable.

## In production

- **Do not point dashboards at the main app database.** Start with a read replica if you are small. Move to a warehouse when queries need history, joins across several systems, or heavy scans.
- **Extract gently.** Read only changed rows, run at quiet hours, and set a query timeout. An extraction job can hurt the app just as badly as an analyst can.
- **Agree on freshness in numbers.** "Sales data is at most 60 minutes old" is a promise you can test. "Near real time" is not.
- **Expect the source to change.** The app team will rename a column one day. Learn about it from a check, not from an angry email.
- **HTAP** (hybrid transactional and analytical processing) systems try to do both jobs in one product, often by keeping a row copy and a column copy. They help when you need fresh analytics on operational data. They do not remove the need to combine data from many systems.
- **Small updates are expensive in a column store.** Changing one row may mean rewriting a compressed block. Load in batches, not one row at a time.

> **Interview:** "Why not just add an index for the report?" An index helps when you need a small share of the rows. A yearly revenue report needs most of them, so the engine scans anyway, and every extra index slows down each insert.

## Common mistakes

- **Running reports on the live database.** Symptom: the app slows down at the same time each day. Fix: move the report to a replica or a warehouse, and set a statement timeout.
- **Using a warehouse as an app backend.** Symptom: each page needs a single-row lookup that is slow, and costs climb. Fix: serve the app from an OLTP store or a cache, and publish finished results into it.
- **Inserting rows one by one into a warehouse.** Symptom: loads crawl. Fix: collect rows into files and load them in bulk.
- **Copying the app's tables and calling it a warehouse.** Symptom: every report needs ten joins and each analyst gets a different number. Fix: model the data for questions, starting with a [star schema](#/04-modeling-warehousing/03-star-schema).
- **`SELECT *` on a column store.** Symptom: slow and costly scans. Fix: name only the columns you need, because each one is read separately.

## Practice

```exercise
{
 "task": "Sort each job into OLTP or OLAP and say why: (a) reserve seat 14C on a flight, (b) find the ten routes with the most late flights this year, (c) change a passenger's email, (d) train a model on five years of bookings, (e) show one passenger their next flight.",
 "hint": "Ask two things: how many rows does it touch, and does it change anything?",
 "solution": "(a) OLTP: changes one row, and two people must never get the same seat.\n(b) OLAP: scans a year of flights and groups them.\n(c) OLTP: a one-row update.\n(d) OLAP: a huge read of a few columns.\n(e) OLTP: a lookup by key that must be fast for thousands of users.",
 "lang": "text"
}
```

```exercise
{
 "task": "Using the orders table above, write one analytical query: for each customer, the number of paid orders, total spent and date of the last paid order, highest spender first.",
 "hint": "One GROUP BY, three aggregates. MAX works on dates stored as YYYY-MM-DD text.",
 "solution": "SELECT customer, COUNT(*) AS paid_orders, SUM(amount) AS spent, MAX(order_date) AS last_order\nFROM orders\nWHERE status = 'paid'\nGROUP BY customer\nORDER BY spent DESC;\n\n-- Result\n-- customer | paid_orders | spent | last_order\n-- ---------+-------------+-------+-----------\n-- Ben      | 2           | 160   | 2026-02-19\n-- Asha     | 2           | 100   | 2026-02-02\n-- Chen     | 1           | 60    | 2026-02-11",
 "lang": "sql"
}
```

## Check yourself

```quiz
[
 {
  "q": "A query reads 200 million rows but only 2 of 60 columns. Which layout helps most?",
  "options": [
   "Row storage with an index on every column",
   "Column storage",
   "Row storage with more memory"
  ],
  "answer": 1,
  "why": "A column store reads only the 2 columns. Indexes do not help when most rows are needed, and extra memory still leaves the other 58 columns to be read at least once."
 },
 {
  "q": "What is the main risk of analysts querying the live app database?",
  "options": [
   "The analysts see data that is too old",
   "The app's table names are confusing",
   "Heavy scans take disk, memory and CPU from customers"
  ],
  "answer": 2,
  "why": "The data is actually very fresh there, which is why it is tempting. The danger is that both kinds of work compete for one machine."
 },
 {
  "q": "Which job is OLTP?",
  "options": [
   "Mark one invoice as paid",
   "Compare revenue by region over five years",
   "Count distinct visitors per month"
  ],
  "answer": 0,
  "why": "It changes one row and must be correct at once. The other two read many rows and change nothing."
 },
 {
  "q": "What does a read replica give you?",
  "options": [
   "Column storage and history",
   "Faster writes on the main database",
   "A table design made for reporting",
   "Isolation of read queries from the main database"
  ],
  "answer": 3,
  "why": "A replica is a live copy, so it has the same row layout and tables. It protects the app, but it does not make the data model or the storage analytical."
 },
 {
  "q": "Why are single-row inserts a poor fit for a warehouse?",
  "options": [
   "Warehouses do not support INSERT",
   "Data is stored in compressed column blocks, which suit bulk loads",
   "The primary key index must be rebuilt each time"
  ],
  "answer": 1,
  "why": "One row touches every column's storage. INSERT is supported, but it is the wrong tool for a stream of single rows."
 }
]
```

```cards
[
 {
  "q": "What does OLTP stand for, and what is it for?",
  "a": "Online transaction processing. Many small, fast reads and writes that run an application."
 },
 {
  "q": "What does OLAP stand for, and what is it for?",
  "a": "Online analytical processing. Large reads that group and summarise data to answer questions."
 },
 {
  "q": "Why does column storage make sums fast?",
  "a": "Only the needed columns are read, and similar values side by side compress well."
 },
 {
  "q": "What is a transaction?",
  "a": "A group of changes that all succeed or all fail together."
 },
 {
  "q": "What do you give up by moving analytics to a warehouse?",
  "a": "Some freshness, and you now have a pipeline to run and watch."
 },
 {
  "q": "SCAN or SEARCH in a SQLite query plan: what is the difference?",
  "a": "SEARCH uses a key or index to reach the rows. SCAN reads the whole table or index."
 }
]
```

## Sources

- [PostgreSQL: Transactions tutorial](https://www.postgresql.org/docs/current/tutorial-transactions.html)
- [SQLite: EXPLAIN QUERY PLAN](https://www.sqlite.org/eqp.html)
- [Snowflake: Key concepts and architecture](https://docs.snowflake.com/en/user-guide/intro-key-concepts)
- [Microsoft: Online analytical processing](https://learn.microsoft.com/en-us/azure/architecture/data-guide/relational-data/online-analytical-processing)
