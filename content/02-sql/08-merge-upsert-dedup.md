---
title: MERGE, upserts and removing duplicates
level: advanced
minutes: 45
summary: Load changes into a table so that running the job twice gives the same result, and remove duplicates by a clear rule.
---

## The problem

Every hour you receive a file with new and changed customers. Some are already in your table, and some are new. If you only `INSERT`, a changed customer appears twice. If you delete everything and reload, a table with 500 million rows is rebuilt for 2,000 changes.

Then the job fails halfway, and the scheduler runs it again. Or the partner sends the same file twice. Your load must cope, because both *will* happen.

You need a load that updates what exists, inserts what is new, and gives the same table no matter how often it runs. That last property is called **idempotent**, and it is one of the most important words in data engineering.

## The idea: match on a key

The combined operation is an **upsert**: update or insert. It needs a **key** that says when two rows are about the same thing. In warehouses, the statement for it is `MERGE`.

```flow
{"title":"An idempotent load","nodes":[{"id":"file","label":"Incoming file","col":0,"row":0,"detail":"May contain the same customer several times, and may arrive twice."},{"id":"stage","label":"Staging table","col":1,"row":0,"detail":"The file as it came. Emptied before each load, so a rerun starts clean."},{"id":"dedup","label":"One row per key","col":2,"row":0,"detail":"Keep only the newest version of each customer. Without this step MERGE can fail."},{"id":"merge","label":"MERGE on customer_id","col":3,"row":0,"detail":"Matched and newer: update. Not matched: insert. Matched and older: do nothing."},{"id":"target","label":"Customers","col":4,"row":0,"detail":"Exactly one row per customer, however often the job runs."}],"edges":[["file","stage","load"],["stage","dedup","ROW_NUMBER"],["dedup","merge"],["merge","target"]]}
```

## Step 1: remove duplicates in the input

The runner script is in [SELECT, filter and sort](#/02-sql/01-select-filter-sort).

```sql
DROP TABLE IF EXISTS customers_t;
DROP TABLE IF EXISTS stage;
CREATE TABLE customers_t (
  customer_id INTEGER PRIMARY KEY, city TEXT, updated_at TEXT NOT NULL
);
INSERT INTO customers_t VALUES
  (1,'Pune','2026-01-01 09:00'), (2,'Delhi','2026-01-05 12:00');

CREATE TABLE stage (customer_id INTEGER, city TEXT, updated_at TEXT, line_no INTEGER);
INSERT INTO stage VALUES
  (1,'Mumbai','2026-01-06 08:00',1),
  (1,'Nagpur','2026-01-06 10:00',2),
  (2,'Agra','2026-01-02 07:00',3),
  (3,'Goa','2026-01-06 11:00',4),
  (3,'Goa','2026-01-06 11:00',5);
```

Look at what is in the stage. Customer 1 changed twice. Customer 2's row is *older* than what we already have, so it arrived late. Customer 3 is an exact copy.

`SELECT DISTINCT` removes only fully identical rows, so it would leave customer 1 twice. State a rule instead: *keep the newest row per key*.

```sql
SELECT customer_id, city, updated_at,
       ROW_NUMBER() OVER (
         PARTITION BY customer_id
         ORDER BY updated_at DESC, line_no DESC
       ) AS rn
FROM stage
ORDER BY customer_id, rn;
```

```output
customer_id  city    updated_at        rn
-----------  ------  ----------------  --
1            Nagpur  2026-01-06 10:00  1
1            Mumbai  2026-01-06 08:00  2
2            Agra    2026-01-02 07:00  1
3            Goa     2026-01-06 11:00  1
3            Goa     2026-01-06 11:00  2
```

Rows with `rn = 1` win. `line_no` breaks ties, so the choice is always the same.

## Step 2: upsert

PostgreSQL and SQLite have `INSERT ... ON CONFLICT`. It needs a primary key or unique constraint on the key. `excluded` is the row that could not be inserted.

```sql
INSERT INTO customers_t (customer_id, city, updated_at)
SELECT customer_id, city, updated_at
FROM (
  SELECT s.*, ROW_NUMBER() OVER (
    PARTITION BY customer_id ORDER BY updated_at DESC, line_no DESC) AS rn
  FROM stage AS s
) AS d
WHERE rn = 1
ON CONFLICT (customer_id) DO UPDATE
  SET city = excluded.city, updated_at = excluded.updated_at
  WHERE excluded.updated_at > customers_t.updated_at;

SELECT * FROM customers_t ORDER BY customer_id;
```

```output
customer_id  city    updated_at
-----------  ------  ----------------
1            Nagpur  2026-01-06 10:00
2            Delhi   2026-01-05 12:00
3            Goa     2026-01-06 11:00
```

Customer 1 moved to Nagpur. Customer 2 stayed in Delhi, because the late row did not win. Customer 3 is new. Run the same statement again and nothing changes: it is idempotent. The final `WHERE` is what protects you from late data.

## The same thing with MERGE

`MERGE` exists in Snowflake, BigQuery, Databricks (Delta Lake), Redshift, SQL Server, Synapse dedicated pools, and in PostgreSQL since version 15. SQLite does not have it, so this one was not run here.

```sql
MERGE INTO customers_t AS t
USING (
  SELECT customer_id, city, updated_at
  FROM (
    SELECT s.*, ROW_NUMBER() OVER (
      PARTITION BY customer_id ORDER BY updated_at DESC, line_no DESC) AS rn
    FROM stage AS s
  ) AS x
  WHERE rn = 1
) AS s
ON t.customer_id = s.customer_id
WHEN MATCHED AND s.updated_at > t.updated_at THEN
  UPDATE SET city = s.city, updated_at = s.updated_at
WHEN NOT MATCHED THEN
  INSERT (customer_id, city, updated_at)
  VALUES (s.customer_id, s.city, s.updated_at);
```

Two limits to know. Redshift does not accept `AND` conditions on its `WHEN` branches, so filter out the old rows in the `USING` query there. And without that filter or condition, late rows win.

Example output, for the same data as above: 1 row updated, 1 row inserted, and customer 2 not touched.

**What if the source has two rows for one target row?** Which one should win? Snowflake raises an error by default when the matches would update a row with different values. BigQuery and PostgreSQL raise an error too. Do not switch the check off (Snowflake has a parameter for that). Remove the duplicates.

## Deletes

`MERGE` can delete as well. If the source marks deleted rows, add `WHEN MATCHED AND s.is_deleted THEN DELETE` before the update branch. If the source is always a *full* copy, a row missing from it was deleted. Some engines support `WHEN NOT MATCHED BY SOURCE THEN DELETE` for this, including BigQuery, Databricks and recent PostgreSQL. Snowflake and Redshift do not, so there you use a separate `UPDATE` or `DELETE` with `NOT EXISTS`.

> **Warning:** Only use "not matched by source" with a complete copy. If the file holds only today's changes, or arrived half empty, it deletes almost everything. Check the row count first.

Many teams prefer a **soft delete**: set `is_deleted = true` and keep the row, so that history and audits still work.

## The other pattern: delete and insert

For event data split by date, you often do not need row matching at all. Replace the whole day:

```sql
DROP TABLE IF EXISTS sales_by_day;
CREATE TABLE sales_by_day (day TEXT, store TEXT, amount INTEGER);
INSERT INTO sales_by_day VALUES ('2026-01-05','A',10), ('2026-01-06','A',99);

BEGIN;
DELETE FROM sales_by_day WHERE day = '2026-01-06';
INSERT INTO sales_by_day VALUES ('2026-01-06','A',40), ('2026-01-06','B',60);
COMMIT;
SELECT * FROM sales_by_day ORDER BY day, store;
```

```output
day         store  amount
----------  -----  ------
2026-01-05  A      10
2026-01-06  A      40
2026-01-06  B      60
```

It is simple, idempotent and quick, and rows that disappeared from the source disappear here too. Both steps must be in one transaction. On data lakes this is usually "overwrite partition".

| Situation | Good choice |
|---|---|
| Small table | Rebuild it completely |
| Events by day, whole days arrive | Delete and insert the day |
| Changes scattered over a large table | `MERGE` on the key |
| You must keep old versions | [Slowly changing dimension](#/04-modeling-warehousing/04-slowly-changing-dimensions) |

## In production

- **MERGE can be expensive.** Column files cannot be edited in place, so warehouses and lake formats rewrite files (or write extra delete files) to change even one row. Many tiny merges are costly. Collect changes and merge in larger batches.
- **Limit the target.** Add a partition condition to `ON`, such as `t.order_date >= '2026-01-01'`, so the engine does not scan the whole table. Make sure no older row can arrive, or it will be inserted as a duplicate.
- **NULL keys never match.** They are inserted again on each run. Reject them before the merge.
- **Skip unchanged rows** by comparing the columns with `IS DISTINCT FROM`, or by comparing a stored hash of them. Fewer rows are rewritten.
- **Test after every load**: no duplicate keys, no NULL keys, and a row count that makes sense.

> **Interview:** "How do you make a load idempotent?" Name a key, a rule for which version wins, an atomic write, and explain what happens when the job runs twice.

## Common mistakes

- **The MERGE fails with a duplicate or "nondeterministic" error.** The source has several rows per key. Keep one with `ROW_NUMBER`.
- **Duplicates appear although you use MERGE.** The key is wrong or NULL, or two merges ran at the same time without an enforced key. Test the key and run one load at a time.
- **Old data overwrites new data.** There is no "newer than" condition. Compare `updated_at`.
- **`DISTINCT` did not remove the duplicates.** The rows differ in one column, often a load time. Use a rule per key.
- **`updated_at` is not reliable.** Some systems do not change it on every update. Compare with a full copy from time to time.

## Practice

```exercise
{"task":"Load the same stage a second time with an upsert that updates **always** (without the \"newer\" condition). What happens to customer 2, and why is it wrong?","hint":"Leave out the last `WHERE`. Compare Delhi (5 January) with Agra (2 January).","solution":"INSERT INTO customers_t (customer_id, city, updated_at)\nSELECT customer_id, city, updated_at\nFROM (\n  SELECT s.*, ROW_NUMBER() OVER (\n    PARTITION BY customer_id ORDER BY updated_at DESC, line_no DESC) AS rn\n  FROM stage AS s\n) AS d\nWHERE rn = 1\nON CONFLICT (customer_id) DO UPDATE\n  SET city = excluded.city, updated_at = excluded.updated_at;\n\n-- Customer 2 goes back to an older value: late data won.\nSELECT * FROM customers_t ORDER BY customer_id;\n\n-- Output:\n-- customer_id  city    updated_at\n-- -----------  ------  ----------------\n-- 1            Nagpur  2026-01-06 10:00\n-- 2            Agra    2026-01-02 07:00\n-- 3            Goa     2026-01-06 11:00","lang":"sql"}
```

```exercise
{"task":"A log table without any key already contains duplicates. Delete the extra copies **in place** and keep the first of each.","hint":"In SQLite every row has a hidden `rowid`. Keep the smallest one per group. (PostgreSQL has `ctid`; in a warehouse you would rebuild the table with `ROW_NUMBER`.)","solution":"CREATE TABLE app_log (user_id INTEGER, action TEXT, at TEXT);\nINSERT INTO app_log VALUES\n  (7,'login','10:00'), (7,'login','10:00'), (7,'buy','10:05'), (8,'login','10:06'), (7,'login','10:00');\n\nDELETE FROM app_log\nWHERE rowid NOT IN (\n  SELECT MIN(rowid) FROM app_log GROUP BY user_id, action, at\n);\nSELECT * FROM app_log;\n\n-- Output:\n-- user_id  action  at\n-- -------  ------  -----\n-- 7        login   10:00\n-- 7        buy     10:05\n-- 8        login   10:06","lang":"sql"}
```

```exercise
{"task":"Write a test query that returns one row for every key that is duplicated or NULL in the stage. An empty result would mean \"safe to merge\".","hint":"Group by the key, and use HAVING with two conditions joined by OR.","solution":"SELECT customer_id, COUNT(*) AS copies\nFROM stage\nGROUP BY customer_id\nHAVING COUNT(*) > 1 OR customer_id IS NULL\nORDER BY customer_id;\n\n-- Output:\n-- customer_id  copies\n-- -----------  ------\n-- 1            2\n-- 3            2","lang":"sql"}
```

```exercise
{"task":"The source sends a full copy of all products each night. Write a MERGE that inserts new ones, updates changed ones and marks missing ones as deleted, for a database that supports `NOT MATCHED BY SOURCE`. Which safety check do you run first?","hint":"The third branch updates a flag instead of deleting. Think about a half-empty file.","solution":"-- Safety check first: stop if the new copy is much smaller than the last one, e.g.\n-- SELECT COUNT(*) FROM stage_products;  compare with the live row count.\n-- Not run here (SQLite has no MERGE).\nMERGE INTO products AS t\nUSING stage_products AS s\nON t.product_id = s.product_id\nWHEN MATCHED AND (t.name IS DISTINCT FROM s.name\n               OR t.price IS DISTINCT FROM s.price\n               OR t.is_deleted) THEN\n  UPDATE SET name = s.name, price = s.price, is_deleted = FALSE\nWHEN NOT MATCHED THEN\n  INSERT (product_id, name, price, is_deleted)\n  VALUES (s.product_id, s.name, s.price, FALSE)\nWHEN NOT MATCHED BY SOURCE AND NOT t.is_deleted THEN\n  UPDATE SET is_deleted = TRUE;","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"What does idempotent mean for a load job?","options":["It runs very fast","Running it again with the same input leaves the same result","It never fails"],"answer":1,"why":"Jobs do fail and are retried. Idempotent means a retry does no harm."},{"q":"The stage has the same customer twice with different cities. What should you do before MERGE?","options":["`SELECT DISTINCT *`","Nothing, the last row wins","Keep one row per key with ROW_NUMBER"],"answer":2,"why":"DISTINCT keeps both, because they differ. In most engines the merge then fails instead of picking the last one."},{"q":"Why add `s.updated_at > t.updated_at` to the matched branch?","options":["So that late, older data does not overwrite newer data","To make the join faster","MERGE requires it"],"answer":0,"why":"It protects against out-of-order arrival. MERGE itself does not require it."},{"q":"Whole days of events arrive and may be sent again. What is the simplest safe load?","options":["Append with INSERT","Delete that day and insert it again, in one transaction","MERGE on the event text"],"answer":1,"why":"Appending creates duplicates when a day is sent again. Row matching works but is more work than needed."},{"q":"When is `WHEN NOT MATCHED BY SOURCE THEN DELETE` dangerous?","options":["When the source is a full copy","When the table is small","When the source holds only changes"],"answer":2,"why":"Every row that did not change today would be missing from the source, and so be deleted."}]
```

```cards
[{"q":"What is an upsert?","a":"Update the row if the key exists, insert it if not."},{"q":"What are the usual branches of MERGE?","a":"WHEN MATCHED (update or delete) and WHEN NOT MATCHED (insert)."},{"q":"PostgreSQL and SQLite syntax for an upsert?","a":"`INSERT ... ON CONFLICT (key) DO UPDATE SET col = excluded.col`."},{"q":"Standard way to remove duplicates by a rule?","a":"`ROW_NUMBER() OVER (PARTITION BY key ORDER BY updated_at DESC, tie_breaker)` and keep 1."},{"q":"What is a soft delete?","a":"Marking a row as deleted instead of removing it."},{"q":"Why are many small merges costly on column storage?","a":"Files cannot be edited in place, so each merge rewrites files or adds delete files."},{"q":"Why reject NULL keys before MERGE?","a":"NULL never matches, so those rows are inserted again on every run."}]
```

## Sources

- [PostgreSQL: MERGE](https://www.postgresql.org/docs/current/sql-merge.html)
- [PostgreSQL: INSERT and ON CONFLICT](https://www.postgresql.org/docs/current/sql-insert.html)
- [SQLite: UPSERT](https://www.sqlite.org/lang_upsert.html)
- [Snowflake: MERGE](https://docs.snowflake.com/en/sql-reference/sql/merge)
- [Amazon Redshift: MERGE](https://docs.aws.amazon.com/redshift/latest/dg/r_MERGE.html)
