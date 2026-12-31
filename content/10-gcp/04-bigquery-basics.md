---
title: BigQuery basics
level: intermediate
minutes: 40
summary: Create a dataset, load files safely, query them with GoogleSQL, and know what each query costs before you run it.
---

## The problem

The shop's order files are safe in Cloud Storage. Now an analyst asks: "How much did each region sell yesterday?" Opening files in a spreadsheet worked for the first month. Today there are 90 million rows, five people ask questions at the same time, and everybody has a slightly different copy.

You need one place that holds typed tables, answers SQL over billions of rows, and does not need a database administrator. That is a **data warehouse**, and Google Cloud's is **BigQuery**.

BigQuery is made for reading many rows and few columns. It is the wrong tool behind a checkout page that updates one row a thousand times a second. For that, keep a normal database. See [OLTP and OLAP](#/04-modeling-warehousing/01-oltp-vs-olap).

## How it is built

Storage and compute are separate. Tables sit in Google's storage in a **columnar** format: each column is stored on its own. Compute is a large shared pool. A query borrows some of it for a few seconds. One unit of this compute is called a **slot**.

Two consequences follow. A query reads only the columns you name, so `SELECT *` costs more. And there is nothing to start, stop or resize.

```flow
{"title":"From file to answer","nodes":[
{"id":"gcs","label":"Files in Cloud Storage","col":0,"row":0,"detail":"CSV, JSON, Avro, ORC or Parquet. Prefer Parquet or Avro: they carry their own types, so fewer things can go wrong."},
{"id":"load","label":"Load job","col":1,"row":0,"detail":"Reads the files and writes a table. A load is **atomic**: either all rows arrive or none. Loading with the shared pool has no charge."},
{"id":"tbl","label":"Native table","col":2,"row":0,"detail":"Columnar storage managed by BigQuery, inside a dataset. It keeps 7 days of history by default, so you can query the past."},
{"id":"q","label":"Query job","col":3,"row":0,"detail":"Runs GoogleSQL on slots. Billed by bytes read, or by slot time if your company buys capacity."},
{"id":"res","label":"Result","col":4,"row":0,"detail":"Shown to you, cached for about 24 hours, or written to another table."},
{"id":"ext","label":"External table","col":1,"row":1,"detail":"SQL directly on files, without loading. Handy for a first look. Usually slower than a native table."}
],"edges":[["gcs","load"],["load","tbl"],["tbl","q"],["q","res"],["gcs","ext"],["ext","q"]]}
```

## Project, dataset, table

A full table name has three parts: `project.dataset.table`, for example `shop-prod.sales.orders`.

- The **project** in the name owns the data. The project where you *run* the query pays for the query. They can be different.
- A **dataset** is a folder for tables and views. It has one location, which cannot change, and its own permissions.
- A **table** has a schema: column names and types.

Types to know: `STRING`, `INT64`, `NUMERIC` (exact decimals, for money), `FLOAT64` (not for money), `DATE`, `TIMESTAMP`, `BOOL`, `JSON`. `ARRAY` and `STRUCT` let one row hold a list or a group of fields, such as the lines of an order.

`TIMESTAMP` is one moment in time, shown in UTC unless you ask for another zone. A business day in Berlin does not begin at midnight UTC. Write `DATE(order_ts, 'Europe/Berlin')` when you mean the Berlin day.

## Worked example: yesterday's orders

**1. Dataset and table.** Declare the types yourself. Automatic detection looks at a sample and guesses. It may turn postcode `01067` into the number 1067.

```bash
bq --location=us-central1 mk --dataset shop-prod:sales
```

```sql
CREATE TABLE `shop-prod.sales.orders` (
  order_id  STRING    NOT NULL,
  order_ts  TIMESTAMP NOT NULL,
  region    STRING,
  amount    NUMERIC
)
PARTITION BY DATE(order_ts);
```

`PARTITION BY` stores each day separately. The [next lesson](#/10-gcp/05-bigquery-performance) explains it. We need it here for a safe load.

**2. Load one day so that a retry is harmless.**

```bash
bq --location=us-central1 load \
  --source_format=CSV --skip_leading_rows=1 \
  --replace \
  'shop-prod:sales.orders$20261229' \
  'gs://my-company-raw/orders/*/ingest_date=2026-12-29/*.csv'
```

The ending `$20261229` is a **partition decorator**. Together with `--replace` it means "replace only this day". Run it twice and the result is the same. Without `--replace`, the default is to append, and a retry doubles the day. The single quotes stop the shell from reading `$2` as a variable.

If the file holds a row from another day, the load fails. That is useful: you learn about late orders now, not in the monthly report.

**3. Ask the question.**

```sql
SELECT
  region,
  COUNT(*)      AS orders,
  COUNT(amount) AS orders_with_amount,
  SUM(amount)   AS sales
FROM `shop-prod.sales.orders`
WHERE order_ts >= '2026-12-29 00:00:00+00'
  AND order_ts <  '2026-12-30 00:00:00+00'
GROUP BY region
ORDER BY region;
```

The range includes the start and excludes the end. It cannot miss 23:59:59.7 and cannot count midnight twice. The logic is the same in any SQL database, so you can test it on your computer with SQLite:

```python
import sqlite3

db = sqlite3.connect(":memory:")
db.execute("CREATE TABLE orders (order_id TEXT, order_ts TEXT, region TEXT, amount NUMERIC)")
db.executemany("INSERT INTO orders VALUES (?, ?, ?, ?)", [
    ("o-1", "2026-12-28 23:59:59", "West", 99),
    ("o-2", "2026-12-29 00:00:00", "West", 25.5),
    ("o-3", "2026-12-29 14:10:00", "East", 10),
    ("o-4", "2026-12-29 23:59:59", "West", None),
    ("o-5", "2026-12-30 00:00:00", "East", 70),
])
for row in db.execute("""
    SELECT region, COUNT(*), COUNT(amount), SUM(amount)
    FROM orders
    WHERE order_ts >= '2026-12-29 00:00:00' AND order_ts < '2026-12-30 00:00:00'
    GROUP BY region ORDER BY region"""):
    print(row)
```

```output
('East', 1, 1, 10)
('West', 2, 1, 25.5)
```

West has two orders but only one amount. The query is correct, and yet "sales" is too low. Showing both counts makes the gap visible.

## Ways to get data in

| Way | Use it when |
| --- | --- |
| Load job (`bq load`, `LOAD DATA` in SQL) | Files arrive in batches. The default choice |
| External table | A first look at files, or files that another system owns |
| Pub/Sub BigQuery subscription | Events must appear in seconds, unchanged |
| Storage Write API | Your own program or Dataflow streams rows |
| Datastream | A copy of an operational database |
| BigQuery Data Transfer Service | Scheduled copies from supported sources, such as Amazon S3 |

## Know the price before you run

There are two ways to pay for queries. **On-demand** charges for the bytes that a query reads. **Capacity** charges for slots over time. Storage is billed separately in both. This lesson assumes on-demand, where a new project starts.

```steps
{"title":"Check cost in four steps","steps":[
{"title":"Estimate","text":"A **dry run** checks the SQL and reports the bytes without running it. The console shows the same number near the query.","code":"bq query --use_legacy_sql=false --dry_run \\\n  'SELECT region, amount FROM `shop-prod.sales.orders`\n   WHERE DATE(order_ts) = \"2026-12-29\"'"},
{"title":"Reduce","text":"Name only the columns you need, and filter on the partition column. `LIMIT 10` does **not** help on an ordinary table: the whole column is read first."},
{"title":"Cap","text":"Set a limit for one query. If the estimate is higher, the query fails and costs nothing.","code":"bq query --use_legacy_sql=false \\\n  --maximum_bytes_billed=10000000000 'SELECT ...'"},
{"title":"Look without paying","text":"Use the **Preview** tab, or `bq head`, to see some rows. This is not a query and reads no billable bytes.","code":"bq head -n 5 shop-prod:sales.orders"}
]}
```

Two details surprise people. Each query is billed for at least 10 MB per table it touches, even if the table is tiny. And repeating the same query on unchanged tables normally returns a cached result without charge.

## In production

**Layers.** Keep separate datasets for raw, cleaned and published tables. Analysts get access only to the published one. See [Medallion layers](#/04-modeling-warehousing/07-medallion).

**Parameters, not text.** Pass changing values as parameters such as `@run_date`. It prevents SQL injection and quoting mistakes. Parameters replace values, not table names.

**Repeatable writes.** Load into one partition with replace, or use [MERGE](#/02-sql/08-merge-upsert-dedup). Never append blindly in a job that can retry.

**Undo.** With **time travel** you can read a table as it was at any time in the last seven days:

```sql
SELECT COUNT(*) FROM `shop-prod.sales.orders`
  FOR SYSTEM_TIME AS OF TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 HOUR);
```

**Labels.** Add labels such as `team` and `pipeline` to datasets and jobs. Later you can ask which pipeline spent the money.

> **Interview:** "Why is `SELECT *` bad in BigQuery, even with a `LIMIT`?" Because storage is columnar and on-demand billing counts the bytes read. `LIMIT` cuts the rows returned, not the columns scanned.

## Common mistakes

- **Trusting automatic types.** Symptom: IDs lose leading zeros. Fix: declare the schema, or load Parquet or Avro.
- **Appending on retry.** Symptom: one day has exactly double sales. Fix: replace the partition, or merge on a key.
- **Forgetting the time zone.** Symptom: daily totals differ from the shop's own report near midnight. Fix: agree on the zone and write it in the query.
- **Using `FLOAT64` for money.** Symptom: totals are off by a cent. Fix: use `NUMERIC`.
- **"Dataset not found in location US".** Symptom: the table clearly exists. Fix: run the job in the dataset's location, and keep joined tables in one location.

## Practice

```exercise
{"task":"Write a query that returns, for the UTC day 2026-12-29, each region's order count, sales, and share of total sales in percent with one decimal. Treat a missing amount as an error to show, not as zero: add a column with the number of missing amounts.","hint":"A window function over the grouped rows gives the total. COUNTIF counts rows that meet a condition.","solution":"SELECT\n  region,\n  COUNT(*) AS orders,\n  COUNTIF(amount IS NULL) AS missing_amounts,\n  SUM(amount) AS sales,\n  ROUND(100 * SAFE_DIVIDE(SUM(amount), SUM(SUM(amount)) OVER ()), 1) AS pct_of_sales\nFROM `shop-prod.sales.orders`\nWHERE order_ts >= '2026-12-29 00:00:00+00'\n  AND order_ts <  '2026-12-30 00:00:00+00'\nGROUP BY region\nORDER BY sales DESC;","lang":"sql"}
```

## Check yourself

```quiz
[
{"q":"A nightly job runs `bq load` without extra flags and is retried once. What happens?","options":["The second load is ignored","The day's rows are in the table twice","The table is emptied","BigQuery removes duplicates by order_id"],"answer":1,"why":"The default is append, and BigQuery does not check for duplicates. Replace one partition, or merge on a key."},
{"q":"Which change lowers the bytes read by an on-demand query on an ordinary table?","options":["Adding LIMIT 10","Adding ORDER BY","Naming three columns instead of *","Giving the columns aliases"],"answer":2,"why":"Only the named columns are read. LIMIT reduces the rows returned, not the bytes scanned."},
{"q":"What does a dry run do?","options":["Reports the estimated bytes without running the query","Runs the query on 1% of the data","Runs the query without saving the result","Loads the files into a test table"],"answer":0,"why":"It validates the SQL and estimates the bytes. No rows are read and nothing is charged."},
{"q":"A table is in project A. You run a query from project B. Who pays for the query?","options":["Project A, because it owns the data","Both, half each","Nobody, because it crosses projects","Project B, because the job runs there"],"answer":3,"why":"Query cost belongs to the project that runs the job. Project A still pays for the storage."},
{"q":"Someone ran a wrong DELETE an hour ago. What is the quickest help?","options":["Reload everything from the source","Read the table as of two hours ago with time travel","Ask for a new slot reservation","Turn off the cache"],"answer":1,"why":"BigQuery keeps up to seven days of history. You can copy the old state back with a query."}
]
```

```cards
[
{"q":"What are the three parts of a table name?","a":"project.dataset.table"},
{"q":"What is a slot?","a":"One unit of BigQuery compute."},
{"q":"Which type is right for money?","a":"NUMERIC. FLOAT64 is not exact."},
{"q":"What does table$20261229 mean?","a":"A partition decorator: only the partition for that day."},
{"q":"Is a load job atomic?","a":"Yes. All rows arrive or none do."},
{"q":"Does LIMIT reduce cost?","a":"Not on an ordinary table. It can help on a clustered table."},
{"q":"How far back does time travel go?","a":"Seven days by default. It can be set shorter, not longer."},
{"q":"On-demand or capacity?","a":"On-demand bills the bytes read. Capacity bills slots over time."}
]
```

## Sources

- [Batch loading data into BigQuery](https://docs.cloud.google.com/bigquery/docs/batch-loading-data)
- [Loading CSV data from Cloud Storage](https://docs.cloud.google.com/bigquery/docs/loading-data-cloud-storage-csv)
- [Managing partitioned tables](https://docs.cloud.google.com/bigquery/docs/managing-partitioned-tables)
- [Estimate and control costs](https://docs.cloud.google.com/bigquery/docs/best-practices-costs)
- [Time travel and fail-safe](https://docs.cloud.google.com/bigquery/docs/time-travel)
- [BigQuery pricing](https://cloud.google.com/bigquery/pricing)
