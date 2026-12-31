---
title: How databases store and find data
level: beginner
minutes: 35
summary: Explain tables, keys, indexes and transactions, and see an index make a search far quicker.
---

## The problem

The shop starts with its orders in one file. It works until three things happen in the same week.

First, finding one customer's orders takes several seconds, because the program reads the file from top to bottom. Second, two checkouts save at the same moment and one order vanishes. Third, the power fails halfway through a payment: the customer's money was taken, but the shop's balance was never increased.

Speed, sharing and safety: these are the three jobs of a **database**. It is a program that stores data and lets many users read and change it at once, without losing or corrupting it.

## Tables, rows and keys

A **relational database** stores data in **tables**. Each table describes one kind of thing. Columns have names and types, and each row is one item.

```sql
CREATE TABLE customers (
  customer_id INTEGER PRIMARY KEY,
  name        TEXT NOT NULL,
  city        TEXT
);

CREATE TABLE orders (
  order_id    INTEGER PRIMARY KEY,
  customer_id INTEGER NOT NULL REFERENCES customers (customer_id),
  amount      REAL NOT NULL CHECK (amount >= 0)
);
```

- The **primary key** identifies each row. No two rows may share it.
- A **foreign key** points to a row in another table. Here every order must belong to a real customer.
- `NOT NULL` and `CHECK` are **constraints**: rules the database enforces, whoever writes the data.

The customer's city is stored once, in `customers`. If Asha moves, you change one row. You combine the tables when you need both, with a [join](#/02-sql/02-joins).

You talk to these databases in **SQL**. You say *what* you want. The database works out *how* to get it, and its plan is called the **query plan**. Common relational databases include PostgreSQL, MySQL, SQL Server, Oracle and SQLite. SQLite comes with Python, so this course uses it for practice.

> **Tip:** `REAL` keeps this example short, but it stores approximate numbers. For real money use an exact type such as `DECIMAL` or `NUMERIC`, or whole paise or cents.

## How data sits on disk

A database does not read single rows from disk. It works in fixed-size blocks called **pages**, commonly a few kilobytes, each holding many rows. It keeps recently used pages in memory, because memory is far quicker than disk.

So the real cost of a query is mostly this: **how many pages must be read?** To find one customer's orders without help, the database has to read every page of the table. That is a **full scan**.

## Indexes: the back of the book

To find a word in a textbook you do not read every page. You look in the index at the back. A database **index** is the same: a separate, sorted structure that says where each value is.

The usual kind is a **B-tree**. It works like a series of signposts:

```steps
{"title":"Finding customer 4242 in a B-tree","steps":[{"title":"Start at the root","text":"The top page holds a few boundary values and points to the next level.","code":"below 30000 -> left   30000 to 60000 -> middle   above -> right"},{"title":"Go down one level","text":"4242 is below 30000, so follow the left pointer. One page read has ruled out most of the data.","code":"below 4000 -> A   4000 to 9000 -> B   above -> C"},{"title":"Reach the leaf","text":"The bottom pages hold the values in sorted order, each with the location of its rows.","code":"4241 -> row 88213\n4242 -> row 1507\n4242 -> row 90144\n4243 -> row 562"},{"title":"Fetch the rows","text":"Go to those locations in the table. A few page reads replace thousands."}]}
```

Because the leaves are sorted, a B-tree also helps with ranges ("orders from March") and with sorting.

Now measure it. This script creates a million orders and runs the same query before and after adding an index. `EXPLAIN QUERY PLAN` asks SQLite how it intends to find the rows.

```python
import random, sqlite3, time

random.seed(1)
db = sqlite3.connect(":memory:")
db.execute("CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER, amount REAL)")
db.executemany("INSERT INTO orders VALUES (?, ?, ?)",
               ((i, random.randint(1, 100_000), random.randint(50, 5000)) for i in range(1, 1_000_001)))

SQL = "SELECT COUNT(*), SUM(amount) FROM orders WHERE customer_id = 4242"

def show(label):
    plan = db.execute("EXPLAIN QUERY PLAN " + SQL).fetchone()[3]
    start = time.perf_counter()
    result = db.execute(SQL).fetchone()
    print(f"{label}: {plan}")
    print(f"   {result}  {(time.perf_counter() - start) * 1000:.2f} ms")

show("no index")
db.execute("CREATE INDEX idx_orders_customer ON orders (customer_id)")
show("with index")
```

```output
no index: SCAN orders
   (12, 28814.0)  48.34 ms
with index: SEARCH orders USING INDEX idx_orders_customer (customer_id=?)
   (12, 28814.0)  0.05 ms
```

The answer is the same and the search is hundreds of times quicker. `SCAN` became `SEARCH`. Your times will differ, but the pattern will not. The gap grows with the table: a scan reads everything, while a B-tree adds only a level now and then.

**Indexes are not free.** Each one takes space, and every insert must update it. A table with ten indexes is slow to load. An index also helps little when a query returns a large share of the table; reading it all is then cheaper than jumping around.

In an index on two columns, such as `(customer_id, order_date)`, order matters. It is sorted by customer first, then by date. It helps you find one customer, or one customer in March. It is usually little help for "all orders in March", just as a phone book sorted by surname does not help you find everyone called Asha.

## Transactions: all or nothing

A payment needs two changes: take money from Asha and give it to the shop. A **transaction** groups changes so that either all of them happen or none do. Finishing is called **commit**, and cancelling is called **rollback**.

```python
import sqlite3
db = sqlite3.connect(":memory:")
db.execute("CREATE TABLE wallet (owner TEXT PRIMARY KEY, balance INTEGER CHECK (balance >= 0))")
db.executemany("INSERT INTO wallet VALUES (?, ?)", [("asha", 500), ("shop", 0)])
db.commit()

def pay(amount):
    try:
        with db:   # commits if the block succeeds, rolls back if it raises
            db.execute("UPDATE wallet SET balance = balance + ? WHERE owner = 'shop'", (amount,))
            db.execute("UPDATE wallet SET balance = balance - ? WHERE owner = 'asha'", (amount,))
        print("paid", amount)
    except sqlite3.IntegrityError as err:
        print("refused", amount, "-", err)
    print("  ", db.execute("SELECT owner, balance FROM wallet ORDER BY owner").fetchall())

pay(300)
pay(300)
```

```output
paid 300
   [('asha', 200), ('shop', 300)]
refused 300 - CHECK constraint failed: balance >= 0
   [('asha', 200), ('shop', 300)]
```

In the second payment, the shop's balance was increased first. Then Asha's balance broke the rule, and the shop's increase was undone too. No half-payment remained.

The promises a database makes about transactions are remembered as **ACID**:

- **Atomic**: all the changes, or none.
- **Consistent**: the rules hold before and after.
- **Isolated**: transactions running together do not see each other's half-finished work. How strict this is depends on a setting called the isolation level.
- **Durable**: once committed, the change survives a crash. Databases usually do this by writing changes to a log on disk first.

That log has a second use. Tools can read it to copy every change to another system. This is **change data capture**, covered in [Incremental loads and CDC](#/04-modeling-warehousing/09-incremental-loads-cdc).

## Choosing a kind of database

| Kind | Good at | Examples |
| --- | --- | --- |
| Relational, row-based (OLTP) | Many small reads and writes | PostgreSQL, MySQL, SQL Server |
| Analytical, column-based (OLAP) | Totals over huge tables | Snowflake, BigQuery, Redshift |
| Key-value | Very quick lookup by one key | Redis, DynamoDB |
| Document | Records with a varying shape | MongoDB, Firestore |
| Search | Finding words in text | Elasticsearch, OpenSearch |

Everything except the first two is often grouped as **NoSQL**. Starting with a relational database is a sound default. Move to another kind when you can name the need it does not meet. [OLTP and OLAP](#/04-modeling-warehousing/01-oltp-vs-olap) explains the difference between the first two rows.

## In production

- **Do not run heavy queries on the shop's live database.** Read from a **replica**, a continuously updated copy, or from change data capture. A replica may be a few seconds behind.
- **Load in batches.** Inserting a million rows with a commit after each is very slow. Commit in groups or use the bulk-load command.
- **Limit connections.** Each one uses memory on the server. A **connection pool** shares a few between many tasks.
- **Back up, and practise restoring.** A backup you have never restored is only a hope.
- **Analytical databases work differently.** Most rely on partitions and column statistics more than on B-tree indexes.

## Common mistakes

- **Adding an index for every column.** Symptom: loads become slow. Fix: index what queries really filter and join on.
- **Wrapping an indexed column in a function.** Symptom: `WHERE date(ordered_at) = '2026-03-01'` scans the whole table. Fix: compare the plain column with a range: from 1 March up to, but not including, 2 March.
- **Keeping a transaction open for a long time.** Symptom: other users wait, or the database grows. Fix: do slow work outside it and commit soon.
- **No unique key on a loaded table.** Symptom: a re-run doubles the rows. Fix: define a key and use an upsert, which updates a row if it exists and inserts it if not.
- **Guessing why a query is slow.** Symptom: hours of random changes. Fix: read the query plan first.

## Practice

```exercise
{"task":"A table has an index on `(customer_id, order_date)`. Which of these can use it well? (a) `WHERE customer_id = 7` (b) `WHERE order_date >= '2026-03-01'` (c) `WHERE customer_id = 7 AND order_date >= '2026-03-01'` (d) `WHERE customer_id + 0 = 7`. Check your answers with `EXPLAIN QUERY PLAN`.","hint":"The index is sorted by customer first. A calculation on the column hides it from the index.","solution":"-- (a) yes  SEARCH ... (customer_id=?)\n-- (b) no   SCAN: dates are only sorted within each customer\n-- (c) yes  SEARCH ... (customer_id=? AND order_date>?)\n-- (d) no   SCAN: the column is inside a calculation\n\nCREATE TABLE o (order_id INTEGER PRIMARY KEY, customer_id INT, order_date TEXT, amount REAL);\nCREATE INDEX i ON o (customer_id, order_date);\nEXPLAIN QUERY PLAN SELECT * FROM o WHERE customer_id = 7;","lang":"sql"}
```

```exercise
{"task":"A nightly job deletes yesterday's rows from `daily_sales` and then inserts them again. One night it crashed between the two steps, and the dashboard was empty all morning. Fix the design.","hint":"What if nobody could see the state between the two steps?","solution":"BEGIN;\nDELETE FROM daily_sales WHERE sale_date = '2026-03-01';\nINSERT INTO daily_sales (sale_date, total)\nSELECT '2026-03-01', SUM(amount) FROM orders WHERE order_date = '2026-03-01';\nCOMMIT;\n\n-- If anything fails before COMMIT, the old rows remain.\n-- It is also safe to run twice, because it replaces the day.","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"Why is a full scan slow on a large table?","options":["SQL is a slow language","It must read every page of the table","The table has a primary key"],"answer":1,"why":"Cost follows the number of pages read. A primary key does not slow the scan; it would help a search by that key."},{"q":"What is the price of adding an index?","options":["Queries return different answers","The table can no longer be changed","Extra storage and slower writes"],"answer":2,"why":"Every insert must also update the index. Answers never change; only the way of finding them does."},{"q":"A crash happens after the first of two updates in one transaction. What do you find after the restart?","options":["Neither update","Only the first update","Both updates"],"answer":0,"why":"The transaction never committed, so atomicity means its partial work is undone."},{"q":"An index on `(customer_id, order_date)` helps least with which filter?","options":["`customer_id = 7`","`customer_id = 7 AND order_date = '2026-03-01'`","`customer_id IN (7, 8)`","`order_date = '2026-03-01'`"],"answer":3,"why":"The index is sorted by customer first, so matching dates are scattered throughout it. All the others start with the leading column."},{"q":"Where should a heavy analytical report run?","options":["On the live shop database at noon","On a replica or in a warehouse","Inside the checkout page"],"answer":1,"why":"That keeps the load away from customers. A slightly old copy is normally fine for a report."}]
```

```cards
[{"q":"What is a primary key?","a":"The column or columns that uniquely identify each row."},{"q":"What is a foreign key?","a":"A column that refers to a key in another table, so the link must be valid."},{"q":"What is an index?","a":"A separate, sorted structure that helps the database find rows without reading the whole table."},{"q":"What does ACID stand for?","a":"Atomic, consistent, isolated, durable."},{"q":"Commit versus rollback?","a":"Commit makes a transaction's changes permanent. Rollback cancels them."},{"q":"What is a page in a database?","a":"A fixed-size block of data, the unit in which the database reads and writes."},{"q":"What is a replica?","a":"A copy of a database kept up to date from the main one, often used for reads."},{"q":"How do you see SQLite's plan for a query?","a":"Put `EXPLAIN QUERY PLAN` before it."}]
```

## Sources

- [SQLite: EXPLAIN QUERY PLAN](https://www.sqlite.org/eqp.html)
- [SQLite: Transactions](https://www.sqlite.org/lang_transaction.html)
- [SQLite: How the query planner uses indexes](https://www.sqlite.org/queryplanner.html)
- [PostgreSQL: Index types](https://www.postgresql.org/docs/current/indexes-types.html)
