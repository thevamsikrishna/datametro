---
title: Snowflake
level: advanced
minutes: 50
summary: Load, transform and query data in Snowflake, understand how warehouses and micro-partitions drive speed and cost, and build an incremental pipeline.
---

## The problem

Kettle Lane's old warehouse is one server. At 08:00 the nightly load is still running, finance opens its dashboards, and a data scientist starts a huge query. Everyone waits for everyone. Buying a bigger server helps for a few months, and then sits idle every night and weekend.

The trouble is that storage and computing power are tied together in one box. **Snowflake** is a cloud data warehouse built on the opposite idea: keep the data in one shared place, and let each team bring its own computing power, for as long as it needs it.

It runs on AWS, Azure and Google Cloud. You do not manage servers, indexes or disks. You do manage cost, and that takes real skill.

## Three layers

```flow
{
 "title": "How Snowflake is built",
 "nodes": [
  {
   "id": "user",
   "label": "You",
   "col": 0,
   "row": 1,
   "detail": "Snowsight in the browser, a driver, dbt or a BI tool. All of them send SQL."
  },
  {
   "id": "cs",
   "label": "Cloud services",
   "col": 1,
   "row": 1,
   "detail": "The brain. Login, permissions, query planning, metadata and transactions. Shared by everyone."
  },
  {
   "id": "wh1",
   "label": "Load warehouse",
   "col": 2,
   "row": 0,
   "detail": "Compute for loading. When it is busy, nobody else notices."
  },
  {
   "id": "wh2",
   "label": "BI warehouse",
   "col": 2,
   "row": 1,
   "detail": "Compute for dashboards. It can add clusters when many people arrive at once."
  },
  {
   "id": "wh3",
   "label": "Data science warehouse",
   "col": 2,
   "row": 2,
   "detail": "A large one that runs for one hour and then stops."
  },
  {
   "id": "st",
   "label": "Storage",
   "col": 3,
   "row": 1,
   "detail": "One copy of the data, compressed and in columns, in cloud object storage. Every warehouse reads the same tables."
  }
 ],
 "edges": [
  [
   "user",
   "cs",
   "SQL"
  ],
  [
   "cs",
   "wh1",
   "plan"
  ],
  [
   "cs",
   "wh2",
   "plan"
  ],
  [
   "cs",
   "wh3",
   "plan"
  ],
  [
   "wh1",
   "st",
   "write"
  ],
  [
   "wh2",
   "st",
   "read"
  ],
  [
   "wh3",
   "st",
   "read"
  ]
 ]
}
```

A **virtual warehouse** is confusingly named. It stores nothing. It is a group of machines that runs your queries. You can start, stop and resize it in seconds.

## Warehouses: size, clusters, cost

Compute is billed in **credits**. For standard first-generation warehouses, an X-Small uses 1 credit per hour, and each size up doubles that: Small 2, Medium 4, Large 8. Billing is per second, with a **60-second minimum each time the warehouse starts**.

Two different problems need two different answers:

- **One big query is slow: scale up.** A larger size gives that query more machines. If a query runs twice as fast on double the size, it costs the same.
- **Many people are waiting: scale out.** A **multi-cluster warehouse** (Enterprise Edition) adds more clusters of the same size. A bigger size is not meant for this.

`AUTO_SUSPEND` stops an idle warehouse. How much does the setting matter? Imagine a dashboard that runs a 5-second query every 10 minutes, all day, on an X-Small.

```python
def credits_per_day(query_s, every_s, auto_suspend_s, credits_per_hour=1):
    """First-generation standard warehouse: per second, at least 60 seconds for each start."""
    runs = 86400 // every_s
    if query_s + auto_suspend_s >= every_s:      # the next query arrives before it can stop
        return 24 * credits_per_hour
    billed = max(60, query_s + auto_suspend_s)
    return runs * billed / 3600 * credits_per_hour

for suspend in (600, 300, 60):
    print(f"auto_suspend {suspend:>3}s: {credits_per_day(5, 600, suspend):5.1f} credits a day")
```

```output
auto_suspend 600s:  24.0 credits a day
auto_suspend 300s:  12.2 credits a day
auto_suspend  60s:   2.6 credits a day
```

The query does 12 minutes of work a day. With the 600-second default of `CREATE WAREHOUSE`, the warehouse never sleeps. Setting it to 60 cuts the bill by almost 90%.

There is a trade-off. A running warehouse keeps recently read data on local disk, and suspending it clears that cache. For dashboards people click all day, a few minutes may be better than 60 seconds.

```sql
-- Snowflake SQL, not run here
CREATE WAREHOUSE bi_wh
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;
```

> **Tip:** Snowflake now has several kinds of warehouse. **Generation 2** standard warehouses have different credit rates, and whether they are the default depends on your region, so check what you get. **Adaptive warehouses** (Enterprise Edition, some regions) have no size or suspend settings at all, and bill by query.

## Micro-partitions and pruning

Snowflake has no indexes on standard tables. Instead, it cuts each table into **micro-partitions**, each holding 50 to 500 MB of data before compression. For each one it records facts such as the smallest and largest value in every column.

Ask for `WHERE order_date = '2026-03-01'` and Snowflake skips every micro-partition whose range does not include that date. This is **pruning**, and it is the main reason a query is fast or slow.

Data that arrives day by day is naturally grouped by date, so date filters prune well. A filter on customer id may touch every partition. On very large tables, usually several terabytes, you can set a **clustering key** so that Snowflake keeps related rows together. That costs credits all the time, so test first.

Write filters that can prune. Compare the column directly to a value, and avoid hiding it in a function without need.

There is also a **result cache**. If the same query text runs again within 24 hours and the data has not changed, Snowflake can return the stored result without running the query.

## Loading data

A **stage** is a place where files wait: a folder inside Snowflake, or your own bucket. `COPY INTO` loads files from a stage.

```sql
-- Snowflake SQL, not run here
CREATE STAGE raw.orders_stage
  URL = 's3://my-company-raw/orders/'
  STORAGE_INTEGRATION = my_s3_integration;      -- no keys in code

CREATE TABLE raw.orders (order_id NUMBER, customer_id NUMBER, amount NUMBER(10,2),
                         updated_at TIMESTAMP_NTZ, file_name STRING);

COPY INTO raw.orders
FROM @raw.orders_stage
FILE_FORMAT = (TYPE = PARQUET)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (file_name = METADATA$FILENAME)
ON_ERROR = ABORT_STATEMENT;
```

`COPY` remembers which files it has loaded for 64 days and skips them, so running it twice is safe. `FORCE = TRUE` turns that off and will load duplicates.

**Snowpipe** loads files by itself soon after they arrive, with compute that Snowflake runs for you. It keeps its own load history for 14 days, separate from `COPY`. Do not load the same files with both. Aim for compressed files of roughly 100 to 250 MB.

JSON goes in a `VARIANT` column. You read inside it with `payload:customer.city::STRING`.

## An incremental pipeline, two ways

**Streams and tasks.** A **stream** records which rows of a table have changed since you last used it. A **task** runs SQL on a schedule.

```sql
-- Snowflake SQL, not run here
CREATE STREAM raw.orders_stream ON TABLE raw.orders;

CREATE TASK merge_orders
  WAREHOUSE = load_wh
  SCHEDULE = '5 MINUTES'
  WHEN SYSTEM$STREAM_HAS_DATA('raw.orders_stream')
AS
MERGE INTO core.orders t
USING (
  SELECT order_id, customer_id, amount, updated_at
  FROM raw.orders_stream
  WHERE METADATA$ACTION = 'INSERT'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) = 1
) s
ON t.order_id = s.order_id
WHEN MATCHED AND s.updated_at >= t.updated_at THEN
  UPDATE SET customer_id = s.customer_id, amount = s.amount, updated_at = s.updated_at
WHEN NOT MATCHED THEN
  INSERT (order_id, customer_id, amount, updated_at)
  VALUES (s.order_id, s.customer_id, s.amount, s.updated_at);

ALTER TASK merge_orders RESUME;                 -- tasks are created suspended
```

Three details matter. A stream moves forward only when it is used in a statement that writes data, so a plain `SELECT` is safe for looking. An update appears as a `DELETE` row plus an `INSERT` row. And `QUALIFY` keeps the newest row per key, because by default `MERGE` fails if two source rows want to update the same target row.

**Dynamic tables.** You write the result you want and how fresh it must be. Snowflake works out the schedule and refreshes only what changed when it can.

```sql
-- Snowflake SQL, not run here
CREATE DYNAMIC TABLE mart.customer_sales
  TARGET_LAG = '15 minutes'
  WAREHOUSE = transform_wh
AS
SELECT customer_id, COUNT(*) AS orders, SUM(amount) AS sales
FROM core.orders GROUP BY customer_id;
```

Use dynamic tables when the logic is one `SELECT`. The lag can be as low as 60 seconds. Use streams and tasks when you need procedures, special merge rules or exact timing.

## Undo, copy, share

- **Time Travel:** query a table as it was, or bring back a dropped one. `SELECT * FROM core.orders AT(OFFSET => -3600)` shows one hour ago, and `UNDROP TABLE core.orders` restores it. The default is 1 day. Enterprise Edition allows up to 90.
- **Fail-safe:** 7 more days for permanent tables, which only Snowflake support can use. You pay for that storage. **Transient** tables skip it, which suits staging data you can rebuild.
- **Zero-copy clone:** `CREATE TABLE test.orders CLONE core.orders` makes a copy in moments, and it uses extra storage only when one side changes. Excellent for testing.
- **Iceberg tables:** Snowflake can also work with [Iceberg](#/04-modeling-warehousing/08-table-formats) tables in your own bucket, so that other engines can read them.

## In production

- **Separate warehouses by workload**, such as load, transform, BI and ad hoc. It stops queues and shows who spends what.
- **Set a resource monitor.** It can warn at 75% of a credit budget and suspend warehouses at 100%. It does not cover serverless features such as Snowpipe, so use budgets for those.
- **Set a statement timeout** on each warehouse, so that a forgotten cross join does not run all night.
- **Give access through roles, not people.** Build custom roles that reach up to `SYSADMIN`. Use future grants, so that new tables are covered. Keep `ACCOUNTADMIN` for a few people, and never for pipelines.
- **Read the query profile before resizing.** Look at partitions scanned against the total, at joins that make far more rows than they take, and at **spilling**, which means that memory ran out and disk was used. Only the last one is really a size problem.
- **Keys are not enforced** on standard tables, apart from `NOT NULL`. Test uniqueness yourself.

> **Interview:** "A query is slow, what do you do?" Say: check for queueing, then pruning, then exploding joins, then spilling. Making the warehouse bigger comes last.

## Common mistakes

- **Long auto-suspend everywhere.** Symptom: credits are used at night with no queries. Fix: start at 60 seconds and raise it only where the cache helps.
- **A bigger size for queueing users.** Symptom: high cost, and still queues at 09:00. Fix: more clusters, or separate warehouses.
- **A stream nobody reads.** Symptom: an error that the stream is stale. Fix: use it regularly, watch `STALE_AFTER`, and have a full reload ready.
- **A new task that never runs.** Symptom: no history. Fix: `ALTER TASK ... RESUME`.
- **Loading rows with single `INSERT` statements.** Symptom: slow loads and a warehouse that never sleeps. Fix: write files and use `COPY` or Snowpipe.
- **Clustering keys on small tables.** Symptom: a steady cost and no speed-up. Fix: remove them, and check pruning first.

## Practice

```exercise
{
 "task": "Use the function above to compare two designs for a 30-second query that runs every 2 minutes during the whole day: X-Small with auto_suspend 60, or the same query run once an hour on X-Small. Then say when frequent refresh is worth it.",
 "hint": "Call credits_per_day twice with every_s of 120 and 3600.",
 "solution": "print(\"every 2 minutes:\", round(credits_per_day(30, 120, 60), 1), \"credits a day\")\nprint(\"every hour:     \", round(credits_per_day(30, 3600, 60), 1), \"credits a day\")\n# Worth it only if somebody acts on data that is 2 minutes old. Ask before you build it.\n\n# Result\n# every 2 minutes: 18.0 credits a day\n# every hour:      0.6 credits a day",
 "lang": "python"
}
```

```exercise
{
 "task": "Somebody ran an UPDATE without a WHERE clause on core.orders 10 minutes ago. The query id is 01b2-example. Write the Snowflake statements to look at the old data and put it back safely.",
 "hint": "Time Travel accepts BEFORE(STATEMENT => ...). Clone first, check, then swap.",
 "solution": "-- 1. Look at the table just before the bad statement\nSELECT COUNT(*), SUM(amount) FROM core.orders BEFORE(STATEMENT => '01b2-example');\n\n-- 2. Make a clone from that moment\nCREATE TABLE core.orders_fixed CLONE core.orders BEFORE(STATEMENT => '01b2-example')\n  COPY GRANTS;                                  -- keep the permissions\n\n-- 3. Stop the load task first. Check for good rows that arrived after the mistake, then swap\nALTER TASK merge_orders SUSPEND;\nALTER TABLE core.orders SWAP WITH core.orders_fixed;\n-- 4. Replay anything loaded in the last 10 minutes, resume the task, check the totals",
 "lang": "sql"
}
```

## Check yourself

```quiz
[
 {
  "q": "What does a virtual warehouse store?",
  "options": [
   "All tables of one team",
   "No tables, it is only compute, with a temporary local cache",
   "The results of all past queries"
  ],
  "answer": 1,
  "why": "The name misleads people. Tables live in the shared storage layer, and every warehouse can read them if the role allows it."
 },
 {
  "q": "Fifty users open dashboards at 09:00 and queries queue. Each query is fast alone. What helps?",
  "options": [
   "A bigger warehouse size",
   "A clustering key",
   "More clusters, or a separate BI warehouse"
  ],
  "answer": 2,
  "why": "This is a concurrency problem, so scale out. A bigger size mainly helps single heavy queries."
 },
 {
  "q": "A warehouse starts, runs a 4-second query and suspends at once. How much is billed?",
  "options": [
   "60 seconds",
   "4 seconds",
   "One hour"
  ],
  "answer": 0,
  "why": "Billing is per second, but with a 60-second minimum for every start."
 },
 {
  "q": "What moves a stream's offset forward?",
  "options": [
   "Any SELECT on the stream",
   "The passing of time",
   "Resuming the task",
   "Using the stream in a statement that writes data"
  ],
  "answer": 3,
  "why": "A plain SELECT leaves it where it is, so you can look safely. A DML statement that reads the stream consumes the changes when it commits."
 },
 {
  "q": "Why does a filter on order_date often run fast without any index?",
  "options": [
   "Snowflake builds an index in secret",
   "Micro-partitions outside the date range are skipped using stored minimum and maximum values",
   "The result cache holds every date"
  ],
  "answer": 1,
  "why": "Rows loaded over time are naturally grouped by date, so most micro-partitions can be ruled out without reading them."
 },
 {
  "q": "You run COPY INTO twice on the same unchanged files. What happens by default?",
  "options": [
   "Every row is loaded twice",
   "The second run fails",
   "The second run skips the files already loaded"
  ],
  "answer": 2,
  "why": "Load history is kept for 64 days. FORCE = TRUE would load them again and create duplicates."
 }
]
```

```cards
[
 {
  "q": "Name Snowflake's three layers.",
  "a": "Storage, compute (virtual warehouses) and cloud services."
 },
 {
  "q": "Scale up or scale out?",
  "a": "Up for one heavy query. Out, with more clusters, for many users at once."
 },
 {
  "q": "What is a micro-partition?",
  "a": "A piece of a table holding 50 to 500 MB of uncompressed data, with stored value ranges for each column."
 },
 {
  "q": "What is a stream?",
  "a": "A record of which rows changed in a table since the stream was last consumed."
 },
 {
  "q": "What is a dynamic table?",
  "a": "A table defined by a SELECT and a target lag, kept fresh by Snowflake."
 },
 {
  "q": "COPY INTO or Snowpipe?",
  "a": "COPY runs on your warehouse when you ask. Snowpipe loads files soon after they arrive, on serverless compute."
 },
 {
  "q": "Time Travel or Fail-safe?",
  "a": "Time Travel is for you, 1 day by default. Fail-safe is 7 further days that only Snowflake can use."
 },
 {
  "q": "What is a zero-copy clone?",
  "a": "A copy that shares storage with the original until one of them changes."
 }
]
```

## Sources

- [Snowflake: Overview of warehouses](https://docs.snowflake.com/en/user-guide/warehouses-overview)
- [Snowflake: Micro-partitions and data clustering](https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions)
- [Snowflake: Introduction to streams](https://docs.snowflake.com/en/user-guide/streams-intro)
- [Snowflake: CREATE DYNAMIC TABLE](https://docs.snowflake.com/en/sql-reference/sql/create-dynamic-table)
- [Snowflake: COPY INTO table](https://docs.snowflake.com/en/sql-reference/sql/copy-into-table)
- [Snowflake: Understanding overall cost, with links to pricing](https://docs.snowflake.com/en/user-guide/cost-understanding-overall)
