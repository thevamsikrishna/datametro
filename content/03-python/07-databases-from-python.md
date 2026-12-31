---
title: Databases from Python
level: intermediate
minutes: 45
summary: Connect to a database, pass values safely, control transactions, and move large results without filling the memory.
---

## The problem

Your script has cleaned 200,000 orders and must put them into a database. The first version builds each `INSERT` by gluing text together. It is slow. It breaks on the customer `O'Brien`. And a colleague points out that anyone who can choose their own name could delete your table.

Then the script stops in the middle, and you do not know which half arrived.

Talking to a database from Python takes only four or five calls. Doing it *safely* takes three habits: pass values separately, control the transaction, and work in batches.

## Connection, cursor, commit

Python database libraries (**drivers**) follow a common standard called DB-API. Learn it once and you know the basics for PostgreSQL (`psycopg`), Snowflake (`snowflake-connector-python`), SQL Server (`pyodbc`) and SQLite (`sqlite3`, included with Python).

```steps
{"title":"The life of a database job","steps":[{"title":"Connect","text":"Opens a session with the server. This is slow compared with a query, so reuse the connection."},{"title":"Execute","text":"Send SQL, with the values passed separately."},{"title":"Fetch","text":"Read the result: all rows, or some at a time."},{"title":"Commit or roll back","text":"Until you commit, other sessions do not see your changes. After an error, roll back."},{"title":"Close","text":"Give the connection back. Servers allow only a limited number of them."}]}
```

```python
import sqlite3
from contextlib import closing

with closing(sqlite3.connect("shop.db")) as con:
    con.execute("DROP TABLE IF EXISTS orders")
    con.execute("""CREATE TABLE orders (
        order_id INTEGER PRIMARY KEY, customer TEXT NOT NULL,
        amount INTEGER NOT NULL CHECK (amount >= 0), updated_at TEXT NOT NULL)""")
    con.execute("INSERT INTO orders VALUES (?, ?, ?, ?)", (1, "Asha", 1200, "2026-01-03"))
    con.commit()

    cur = con.execute("SELECT order_id, customer, amount FROM orders")
    print([column[0] for column in cur.description])
    print(cur.fetchall())
```

```output
['order_id', 'customer', 'amount']
[(1, 'Asha', 1200)]
```

## Pass values as parameters

Never build SQL from values with f-strings or `+`. Look at what happens:

```python
import sqlite3

con = sqlite3.connect("shop.db")
name = "x' OR '1'='1"                     # typed by a stranger

unsafe = f"SELECT COUNT(*) FROM orders WHERE customer = '{name}'"
print("unsafe:", con.execute(unsafe).fetchone()[0])

safe = "SELECT COUNT(*) FROM orders WHERE customer = ?"
print("safe:  ", con.execute(safe, (name,)).fetchone()[0])
con.close()
```

```output
unsafe: 1
safe:   0
```

The first query matched a row it should not have: the text became part of the SQL. This is **SQL injection**. With a **parameter**, the database gets the statement and the value separately, so the value can never become a command. It also handles quotes, dates and `None` (as NULL) correctly.

The placeholder depends on the driver: `?` or `:name` in `sqlite3`, `%s` or `%(name)s` in `psycopg`. With `%s` too, you pass the values as the second argument and do **not** use Python's `%` operator.

Note the comma in `(name,)`. Without it, it is not a tuple, and the driver would treat each letter as a value.

**Table and column names cannot be parameters.** If a name must vary, check it against a fixed list of allowed names first.

## Transactions

Changes that belong together must succeed together. In Python, `with con:` does this for `sqlite3`: it commits at the end, or rolls back if an exception leaves the block.

```python
import sqlite3

con = sqlite3.connect("shop.db")
rows = [(2, "Ravi", 450, "2026-01-04"), (3, "Meera", -5, "2026-01-05")]
try:
    with con:
        con.executemany("INSERT INTO orders VALUES (?, ?, ?, ?)", rows)
except sqlite3.IntegrityError as error:
    print("rolled back:", error)
print("rows in table:", con.execute("SELECT COUNT(*) FROM orders").fetchone()[0])
con.close()
```

```output
rolled back: CHECK constraint failed: amount >= 0
rows in table: 1
```

The good row 2 is not there either. All or nothing makes it possible to simply run the job again.

Be careful: for `sqlite3`, `with con:` does **not** close the connection. That is why `setup_db.py` uses `closing`. In `psycopg` version 3, `with psycopg.connect(...) as con:` commits *and* closes. Read this one line in the manual of each driver.

## Write in batches, and make it repeatable

```python
import sqlite3
import time

con = sqlite3.connect("shop.db")
new = [(i, f"c{i % 100}", i % 900, "2026-02-01") for i in range(10, 100_010)]

SQL = """INSERT INTO orders (order_id, customer, amount, updated_at) VALUES (?, ?, ?, ?)
ON CONFLICT (order_id) DO UPDATE SET
  customer = excluded.customer, amount = excluded.amount, updated_at = excluded.updated_at
WHERE excluded.updated_at >= orders.updated_at"""

for attempt in (1, 2):
    start = time.perf_counter()
    with con:
        con.executemany(SQL, new)
    count = con.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
    print(f"run {attempt}: {count} rows in the table, about {time.perf_counter() - start:.2f} s")
con.close()
```

```output
run 1: 100001 rows in the table, about 0.28 s
run 2: 100001 rows in the table, about 0.30 s
```

The second run changed nothing in the count, because the upsert is idempotent. For more on this, see [MERGE and upserts](#/02-sql/08-merge-upsert-dedup).

`executemany` in one transaction is good enough for SQLite. On a server across a network it may still be slow, and in a column-based warehouse single inserts are the wrong way altogether. Use the **bulk load** instead. For PostgreSQL that is `COPY`. This was not run here, as it needs a PostgreSQL server:

```python
import os
import psycopg

with psycopg.connect(os.environ["DATABASE_URL"]) as con:
    with con.cursor() as cur:
        with cur.copy("COPY stage_orders (order_id, customer, amount) FROM STDIN") as copy:
            for row in rows:
                copy.write_row(row)
```

A common pattern is: bulk load into an empty **staging table**, check it, then one `MERGE` into the real table.

## Read large results in pieces

`fetchall()` puts the whole result into memory. For a large one, go through the cursor or use `fetchmany`:

```python
import sqlite3

def read_batches(con, sql, params=(), size=40_000):
    cur = con.execute(sql, params)
    while batch := cur.fetchmany(size):
        yield batch

con = sqlite3.connect("shop.db")
total = 0
for batch in read_batches(con, "SELECT order_id, amount FROM orders WHERE amount > ?", (100,)):
    total += len(batch)
    print("batch of", len(batch))
print("total", total)
con.close()
```

```output
batch of 40000
batch of 40000
batch of 8699
total 88699
```

`:=` stores a value and tests it at the same time. The loop ends at the first empty list.

With PostgreSQL, a normal cursor brings the complete result to your machine even if you fetch in small steps. Use a **server-side cursor**, by giving it a name: `con.cursor(name="big_read")`.

## SQLAlchemy

SQLAlchemy is a layer above the drivers. It gives you one way to write connections and parameters for many databases, a **pool** of reusable connections, and is what pandas usually uses for `read_sql` with databases other than SQLite.

```python
import pandas as pd
from sqlalchemy import create_engine, text

engine = create_engine("sqlite:///shop.db")
with engine.connect() as con:
    query = text("SELECT customer, SUM(amount) AS total FROM orders "
                 "WHERE order_id < :limit GROUP BY customer ORDER BY total DESC")
    print(pd.read_sql(query, con, params={"limit": 15}))
engine.dispose()
```

```output
  customer  total
0     Asha   1200
1      c14     14
2      c13     13
3      c12     12
4      c11     11
5      c10     10
```

`engine.begin()` instead of `engine.connect()` gives a block that commits by itself at the end.

## In production

- **Never write the password into the code.** Read the connection data from the environment or a secret store. Where the cloud offers it, use an identity instead of a password, such as IAM authentication on AWS or a managed identity on Azure.
- **Give the job its own user** with only the rights it needs. A job that reads should not be able to drop tables.
- **Set time-outs** for connecting and for statements. Otherwise a lock can stop your job for hours.
- **Watch the number of connections.** Fifty parallel tasks with ten connections each are 500, and many servers refuse that. Use a pool, or a proxy such as PgBouncer.
- **Do not read heavily from the live application database.** Use a read copy, small time ranges, or [change data capture](#/04-modeling-warehousing/09-incremental-loads-cdc).
- **Let the database do the work.** Filter and group in SQL, and fetch only the result.

> **Interview:** "How would you load 10 million rows from Python into a warehouse?" Write files, put them in cloud storage, run the bulk command into a staging table, check, then merge. Not `INSERT` in a loop.

## Common mistakes

- **The data is not there after the script.** No `commit()`. Many drivers open a transaction for you.
- **`database is locked` (SQLite), or endless waiting.** Another connection has an open transaction. Keep transactions short and close connections.
- **"Incorrect number of bindings supplied".** You passed `("abc")` instead of `("abc",)`.
- **`current transaction is aborted` in PostgreSQL.** An earlier statement failed. You must roll back before you go on.
- **The memory fills up while reading.** `fetchall()` on a big table. Use batches and a server-side cursor.
- **Loading takes hours.** One insert and one commit per row. Use one transaction, batches, or the bulk command.

## Practice

Run `setup_db.py` before each exercise to start with a clean table.

```exercise
{"task":"Write `find_orders(con, customer, minimum)` that returns the matching orders as a list of dictionaries. Use named parameters.","hint":"`con.row_factory = sqlite3.Row` makes rows that `dict(row)` can convert. Named placeholders look like `:customer`.","solution":"import sqlite3\nimport setup_db                      # recreates the table\n\ndef find_orders(con, customer, minimum):\n    con.row_factory = sqlite3.Row\n    cur = con.execute(\n        \"SELECT order_id, amount FROM orders WHERE customer = :customer AND amount >= :minimum\",\n        {\"customer\": customer, \"minimum\": minimum})\n    return [dict(row) for row in cur]\n\ncon = sqlite3.connect(\"shop.db\")\nprint(find_orders(con, \"Asha\", 1000))\nprint(find_orders(con, \"Asha\", 5000))\ncon.close()\n\n# Output:\n# ['order_id', 'customer', 'amount']\n# [(1, 'Asha', 1200)]\n# [{'order_id': 1, 'amount': 1200}]\n# []","lang":"python"}
```

```exercise
{"task":"Load rows from a CSV text into `orders` in one transaction. Send bad rows to a list of rejects instead of stopping.","hint":"Convert and check each row in Python first. Then only good rows reach `executemany`.","solution":"import csv\nimport io\nimport sqlite3\nimport setup_db\n\nTEXT = \"\"\"order_id,customer,amount,updated_at\n2,O'Brien,450,2026-01-04\n3,Meera,abc,2026-01-05\n4,John,300,2026-01-05\n\"\"\"\ngood, bad = [], []\nfor row in csv.DictReader(io.StringIO(TEXT)):\n    try:\n        good.append((int(row[\"order_id\"]), row[\"customer\"], int(row[\"amount\"]), row[\"updated_at\"]))\n    except ValueError as error:\n        bad.append((row[\"order_id\"], str(error)))\n\ncon = sqlite3.connect(\"shop.db\")\nwith con:\n    con.executemany(\"INSERT INTO orders VALUES (?, ?, ?, ?)\", good)\nprint(con.execute(\"SELECT order_id, customer FROM orders\").fetchall())\nprint(\"rejected:\", bad)\ncon.close()\n\n# Output:\n# ['order_id', 'customer', 'amount']\n# [(1, 'Asha', 1200)]\n# [(1, 'Asha'), (2, \"O'Brien\"), (4, 'John')]\n# rejected: [('3', \"invalid literal for int() with base 10: 'abc'\")]","lang":"python"}
```

```exercise
{"task":"Write `count_rows(con, table)` that works for several tables but cannot be used for injection.","hint":"A name cannot be a parameter. Compare it with a fixed set of allowed names.","solution":"import sqlite3\nimport setup_db\n\nALLOWED = {\"orders\", \"customers\"}\n\ndef count_rows(con, table):\n    if table not in ALLOWED:\n        raise ValueError(f\"unknown table: {table!r}\")\n    return con.execute(f\"SELECT COUNT(*) FROM {table}\").fetchone()[0]\n\ncon = sqlite3.connect(\"shop.db\")\nprint(count_rows(con, \"orders\"))\ntry:\n    count_rows(con, \"orders; DROP TABLE orders\")\nexcept ValueError as error:\n    print(\"refused:\", error)\ncon.close()\n\n# Output:\n# ['order_id', 'customer', 'amount']\n# [(1, 'Asha', 1200)]\n# 1\n# refused: unknown table: 'orders; DROP TABLE orders'","lang":"python"}
```

## Check yourself

```quiz
[{"q":"Why use parameters instead of f-strings for values?","options":["They look nicer","A value can then never become part of the SQL command","f-strings cannot hold numbers"],"answer":1,"why":"This stops SQL injection, and quotes in names such as O'Brien work too."},{"q":"What does `with con:` do in `sqlite3`?","options":["Commits, or rolls back after an exception","Closes the connection","Opens a new connection"],"answer":0,"why":"It does not close. Use `contextlib.closing` for that. Other drivers behave differently."},{"q":"How do you load millions of rows into a warehouse?","options":["`executemany` with one commit per row","A loop of INSERT statements in several threads","Files in cloud storage plus the bulk load command"],"answer":2,"why":"Column-based warehouses are built for large loads. Many small inserts are slow and create many small files."},{"q":"`fetchall()` on 50 million rows leads to:","options":["An error from the database","A Python process that needs a huge amount of memory","Only the first 1000 rows"],"answer":1,"why":"It builds one object per row. Read in batches."},{"q":"Can a table name be passed as a parameter?","options":["Yes, like any value","Yes, but only with SQLAlchemy","No, check it against a list of allowed names"],"answer":2,"why":"Placeholders stand for values only. The structure of the statement must be known in advance."}]
```

```cards
[{"q":"What is a driver?","a":"The library that lets Python talk to one kind of database."},{"q":"What is SQL injection?","a":"Input that becomes part of the SQL command because it was glued into the text."},{"q":"What does `executemany` do?","a":"Runs one statement for many sets of values."},{"q":"What is a server-side cursor?","a":"The result stays on the server, and you fetch it in pieces."},{"q":"What is a connection pool?","a":"A set of open connections that are lent out and reused."},{"q":"What is a staging table?","a":"A temporary place where raw rows land, to be checked before the merge into the real table."},{"q":"Why roll back after an error?","a":"So that no half-finished change stays, and the connection can be used again."}]
```

## Sources

- [Python: sqlite3 module](https://docs.python.org/3/library/sqlite3.html)
- [PEP 249: the Python database API](https://peps.python.org/pep-0249/)
- [Psycopg 3: passing parameters](https://www.psycopg.org/psycopg3/docs/basic/params.html)
- [Psycopg 3: COPY](https://www.psycopg.org/psycopg3/docs/basic/copy.html)
- [SQLAlchemy: engines and connections](https://docs.sqlalchemy.org/en/20/core/connections.html)
- [SQLAlchemy: connection pooling](https://docs.sqlalchemy.org/en/20/core/pooling.html)
