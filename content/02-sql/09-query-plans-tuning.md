---
title: Reading query plans and tuning
level: advanced
minutes: 50
summary: Read a query plan, find the step that costs the most, and fix it by reading less data instead of guessing.
---

## The problem

A report that took 20 seconds last month now takes 14 minutes. Nobody changed the query. People suggest adding an index, buying a bigger machine, or rewriting it in Spark.

All of these are guesses. The database can tell you exactly what it did: which table it read, how, how many rows came out, and where the time went. That description is the **query plan**. Reading it turns tuning from luck into a method.

## SQL says what, the plan says how

You describe the result. The **optimizer** picks the way to get it. It considers different ways to read each table, different join orders and different join methods. It estimates the cost of each from **statistics**: row counts, numbers of different values, how common they are. Then it runs the cheapest.

So there are two common reasons for a slow query. Either there is truly a lot of work, or the estimates were wrong and the optimizer chose badly.

## See it for yourself

This script builds a table with 300,000 orders, then runs one query without and with an index. It uses its own file, so it does not touch your practice database.

```python
import sqlite3
import time

con = sqlite3.connect("tuning.db")
con.executescript("""
DROP TABLE IF EXISTS orders;
CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER,
                     status TEXT, amount INTEGER, day TEXT);
""")
rows = ((i, i % 5000, "paid" if i % 10 else "refunded", i % 900,
         f"2026-{i % 12 + 1:02d}-{i % 28 + 1:02d}") for i in range(300_000))
con.executemany("INSERT INTO orders VALUES (?,?,?,?,?)", rows)
con.commit()

QUERY = "SELECT SUM(amount) FROM orders WHERE customer_id = 42"

def show(title, sql=QUERY):
    plan = [r[3] for r in con.execute("EXPLAIN QUERY PLAN " + sql)]
    start = time.perf_counter()
    for _ in range(20):
        result = con.execute(sql).fetchall()
    ms = (time.perf_counter() - start) / 20 * 1000
    print(f"{title}\n  plan:   {plan}\n  result: {result}  about {ms:.2f} ms")

show("1. No index")
con.execute("CREATE INDEX ix_customer ON orders (customer_id)")
show("2. With an index")
show("3. Index not usable", QUERY.replace("customer_id = 42", "customer_id + 0 = 42"))
con.execute("CREATE INDEX ix_customer_amount ON orders (customer_id, amount)")
show("4. Covering index")
```

```output
1. No index
  plan:   ['SCAN orders']
  result: [(26220,)]  about 43.10 ms
2. With an index
  plan:   ['SEARCH orders USING INDEX ix_customer (customer_id=?)']
  result: [(26220,)]  about 0.21 ms
3. Index not usable
  plan:   ['SCAN orders']
  result: [(26220,)]  about 66.63 ms
4. Covering index
  plan:   ['SEARCH orders USING COVERING INDEX ix_customer_amount (customer_id=?)']
  result: [(26220,)]  about 0.16 ms
```

The exact times will differ on your computer. The plans tell the real story:

- **SCAN**: read every row in the table, all 300,000, to keep 60.
- **SEARCH ... USING INDEX**: jump to the matching entries in a sorted list, then fetch those rows.
- In case 3, `customer_id + 0` hides the column inside a calculation, so the index cannot help.
- **COVERING INDEX**: the index holds every column the query needs, so the table is not touched at all.

An **index** is a sorted copy of some columns with pointers to the rows, like the index of a book. It makes reads faster, and every write a little slower, because the index must be updated too.

**Order matters in an index over several columns.** An index on `(customer_id, day)` works for a filter on `customer_id`, or on both. For a filter on `day` alone it is of little use, just as a phone book sorted by last name does not help you find everyone called Ravi. Put the columns you test with `=` first, and the range column last.

## Reading a PostgreSQL plan

`EXPLAIN` shows the plan with estimates. `EXPLAIN ANALYZE` really runs the query and adds the true numbers. Example output (shortened, not run here):

```text
Hash Join  (cost=95..5890 rows=120 width=48) (actual time=1.2..412.0 rows=84000 loops=1)
  Hash Cond: (o.customer_id = c.customer_id)
  ->  Seq Scan on orders o  (rows=300000) (actual rows=300000 loops=1)
        Filter: (status = 'paid'::text)
  ->  Hash  (actual rows=1400 loops=1)
        ->  Seq Scan on customers c  (rows=2) (actual rows=1400 loops=1)
              Filter: (lower(city) = 'pune'::text)
```

```steps
{"title":"How to read any plan","steps":[{"title":"Start at the deepest indent","text":"Data flows from the inside out. The innermost steps read the tables, and the top step returns the result."},{"title":"Compare estimated and actual rows","text":"Here the filter on city was expected to return 2 rows and returned 1,400. An error this big makes every later decision unreliable."},{"title":"Find where the time goes","text":"In PostgreSQL the time of a step includes its children, and is per loop. Multiply by `loops`."},{"title":"Look for wasted work","text":"A scan that reads 300,000 rows to keep 60 is a filter that should happen earlier or through an index."},{"title":"Change one thing and measure again","text":"Otherwise you do not know what helped."}]}
```

> **Warning:** `EXPLAIN ANALYZE` executes the statement. For an `UPDATE` or `DELETE`, run it inside a transaction and roll back.

The three join methods you will meet:

| Method | How it works | Good when |
|---|---|---|
| Nested loop | For each row on the left, look up the right | The left side is small and the right has an index |
| Hash join | Build a lookup table from the smaller side, then stream the larger | Two big sets joined by `=` |
| Merge join | Walk through two sorted lists together | Both are already sorted by the key |

A nested loop chosen because "only 2 rows are expected", when 84,000 arrive, is the classic reason for a query that suddenly takes hours. The cure is better statistics (`ANALYZE` in PostgreSQL), not a hint.

## Warehouses: no indexes, so skip files

Snowflake, BigQuery, Redshift and lakehouse tables usually have no ordinary indexes. They store columns in blocks or files and remember the smallest and largest value of each. If a file holds only January and you ask for March, it is never opened. This is called **pruning**.

So the main questions become:

- **How much was read?** In Snowflake's query profile, compare *partitions scanned* with *partitions total*. In BigQuery look at the bytes processed. In Spark look at the files and rows read.
- **Did it spill?** When a sort or join does not fit into memory, it goes to disk. That is slow. Reduce rows and columns earlier, or use more memory.
- **How much moved between machines?** Joins and `GROUP BY` send rows across the network. In Spark this is a **shuffle**, shown as `Exchange` in the plan.
- **Is the work even?** If one task takes ten times as long as the others, one key is too popular.

Data that is loaded in date order prunes well by date. For other filters you can arrange the data: clustering keys in Snowflake, partitioning and clustering in BigQuery, sort keys in Redshift, Z-order or liquid clustering in Delta Lake.

## Fixes, cheapest first

1. **Read less.** Name the columns. Filter on the partition column. Remove joins nobody uses.
2. **Filter and reduce before you join.** Aggregate the many side first.
3. **Make conditions searchable.** Write `day >= '2026-03-01' AND day < '2026-04-01'` instead of a function around `day`.
4. **Match types.** Comparing a text column with a number can force a conversion of every row.
5. **Replace repeated subqueries** with one join or window function.
6. **Refresh the statistics**, or change the layout or index.
7. **Store a ready result** if the same heavy calculation runs all day.
8. **Buy more compute.** Last, not first.

## In production

- **Measure before and after with the same data**, and run it more than once. The first run may be slow only because nothing was in the cache. Some warehouses even return a stored result without doing any work.
- **Look at total cost, not only the slowest query.** A 2-second query that runs 50,000 times a day can cost more than one that takes 10 minutes.
- **Keep old plans** for important queries. "What changed?" is easy to answer if you can compare.
- **Do not add an index for each query.** Each one slows down writes and takes space. Remove the ones that nobody uses.

> **Interview:** "A query is slow. What do you do?" Get the plan, compare estimated with actual rows, find the biggest step, reduce the data that reaches it, and measure again. Mention what changed recently: data size, statistics, or the plan itself.

## Common mistakes

- **The index is ignored.** The column is inside a function or calculation, the types differ, or the filter matches a large part of the table, where a full scan really is cheaper.
- **`LIKE '%text'` is slow.** It starts with a wildcard, so a sorted index has no starting point.
- **The plan looks good but the query is slow.** You read the estimates. Use the version with real numbers.
- **`LIMIT 10` did not help.** The query sorts everything first. The limit comes at the very end.
- **`SELECT DISTINCT` hides a bad join.** You pay for the extra rows and then for removing them. Fix the join.

## Practice

These use `tuning.db`. Each solution is a complete script, to run after `plan_demo.py`.

```exercise
{"task":"Rewrite `WHERE substr(day, 1, 7) = '2026-03'` so that an index on `day` can be used. Show both plans.","hint":"Express the month as a range, from the first of March up to but not including the first of April.","solution":"import sqlite3\ncon = sqlite3.connect(\"tuning.db\")\ncon.execute(\"CREATE INDEX IF NOT EXISTS ix_day ON orders (day)\")\nfor where in (\"substr(day, 1, 7) = '2026-03'\",\n              \"day >= '2026-03-01' AND day < '2026-04-01'\"):\n    sql = f\"SELECT COUNT(*) FROM orders WHERE {where}\"\n    plan = con.execute(\"EXPLAIN QUERY PLAN \" + sql).fetchone()[3]\n    print(con.execute(sql).fetchone()[0], \"|\", plan)\n# SCAN walks through every entry of the index. SEARCH jumps to March.\n\n# Output:\n# 25000 | SCAN orders USING COVERING INDEX ix_day\n# 25000 | SEARCH orders USING COVERING INDEX ix_day (day>? AND day<?)","lang":"python"}
```

```exercise
{"task":"You often run `WHERE customer_id = ? AND day >= ?`. Compare the plans for an index on `(customer_id, day)` and one on `(day, customer_id)`.","hint":"Drop the other indexes first, so that the optimizer has only the one you are testing.","solution":"import sqlite3\ncon = sqlite3.connect(\"tuning.db\")\nfor (name,) in con.execute(\"SELECT name FROM sqlite_master WHERE type='index'\").fetchall():\n    con.execute(f\"DROP INDEX {name}\")\nsql = \"SELECT COUNT(*) FROM orders WHERE customer_id = 42 AND day >= '2026-06-01'\"\nfor cols in (\"customer_id, day\", \"day, customer_id\"):\n    con.execute(f\"CREATE INDEX ix_test ON orders ({cols})\")\n    print(cols, \"|\", con.execute(\"EXPLAIN QUERY PLAN \" + sql).fetchone()[3])\n    con.execute(\"DROP INDEX ix_test\")\n# The first one uses both conditions to jump to the rows.\n# The second can only use the date range, then checks the customer entry by entry.\n\n# Output:\n# customer_id, day | SEARCH orders USING COVERING INDEX ix_test (customer_id=? AND day>?)\n# day, customer_id | SEARCH orders USING COVERING INDEX ix_test (day>?)","lang":"python"}
```

```exercise
{"task":"A Snowflake query profile shows 9,800 of 10,000 partitions scanned. The filter is `WHERE TO_CHAR(event_ts, 'YYYY-MM-DD') = '2026-03-05'`, and the table is loaded in time order. What is wrong, and how do you fix it?","hint":"What can the engine compare with the smallest and largest value stored for each partition?","solution":"-- The function hides event_ts, so the stored minimum and maximum of each partition\n-- help little, and nearly every partition is read. Compare the raw column with a range:\nWHERE event_ts >= '2026-03-05'\n  AND event_ts <  '2026-03-06'\n-- Because the table is loaded in time order, one day lives in few partitions,\n-- so \"partitions scanned\" should fall sharply. Check it in the profile.","lang":"sql"}
```

```exercise
{"task":"Find the index-friendly way to answer \"is there any refunded order for customer 40?\" without counting all of them. Show the plan with an index on `(customer_id, status)`.","hint":"`EXISTS` can stop at the first match.","solution":"import sqlite3\ncon = sqlite3.connect(\"tuning.db\")\ncon.execute(\"CREATE INDEX IF NOT EXISTS ix_cust_status ON orders (customer_id, status)\")\nsql = \"\"\"SELECT EXISTS (\n  SELECT 1 FROM orders WHERE customer_id = 40 AND status = 'refunded')\"\"\"\nprint(\"found:\", con.execute(sql).fetchone()[0])\nfor row in con.execute(\"EXPLAIN QUERY PLAN \" + sql):\n    print(row[3])\n\n# Output:\n# found: 1\n# SCAN CONSTANT ROW\n# SCALAR SUBQUERY 1\n# SEARCH orders USING COVERING INDEX ix_cust_status (customer_id=? AND status=?)","lang":"python"}
```

## Check yourself

```quiz
[{"q":"What does a query plan show?","options":["The result of the query","The steps the database uses to get the result","The indexes you should create"],"answer":1,"why":"It describes reading, joining, sorting and grouping steps. Suggestions are up to you, though some tools add them."},{"q":"The plan expected 2 rows and got 84,000. What do you suspect first?","options":["Missing or outdated statistics","A slow disk","Too many columns"],"answer":0,"why":"Such an estimate leads to wrong join methods. A slow disk would not change the estimate."},{"q":"An index exists on `(country, city)`. Which filter gets the least help from it?","options":["`country = 'IN'`","`country = 'IN' AND city = 'Pune'`","`city = 'Pune'`"],"answer":2,"why":"The index is sorted by country first, so the cities are spread all over it."},{"q":"What is pruning in a warehouse?","options":["Deleting old rows","Skipping files or partitions that cannot contain matching rows","Removing unused columns from a table"],"answer":1,"why":"The engine compares your filter with stored minimum and maximum values, or with partition values."},{"q":"Which is the best first step for a slow query?","options":["Look at the plan and the amount of data read","Double the size of the cluster","Rewrite it in another language"],"answer":0,"why":"Without the plan you do not know the cause. More compute may only make the same waste more expensive."}]
```

```cards
[{"q":"What does the optimizer base its choice on?","a":"Statistics about the tables: row counts, different values and how they are spread."},{"q":"EXPLAIN or EXPLAIN ANALYZE?","a":"EXPLAIN shows estimates only. EXPLAIN ANALYZE runs the query and adds real rows and times."},{"q":"What is a covering index?","a":"An index that contains all columns a query needs, so the table is not read."},{"q":"What makes a condition searchable?","a":"The bare column on one side, compared with a constant or a range."},{"q":"How does a hash join work?","a":"It builds a lookup table from the smaller input and checks each row of the larger one against it."},{"q":"What does \"spill\" mean?","a":"A step did not fit in memory and wrote temporary data to disk."},{"q":"Which column goes first in a multi-column index?","a":"Columns tested with equality first, the range column last."}]
```

## Sources

- [PostgreSQL: using EXPLAIN](https://www.postgresql.org/docs/current/using-explain.html)
- [PostgreSQL: multicolumn indexes](https://www.postgresql.org/docs/current/indexes-multicolumn.html)
- [SQLite: EXPLAIN QUERY PLAN](https://www.sqlite.org/eqp.html)
- [Snowflake: micro-partitions and clustering](https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions)
- [Snowflake: query profile](https://docs.snowflake.com/en/user-guide/ui-query-profile)
