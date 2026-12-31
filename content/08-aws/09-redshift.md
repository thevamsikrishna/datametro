---
title: Redshift
level: advanced
minutes: 45
summary: Load, merge and tune tables in Redshift, and decide when a warehouse is better than querying files.
---

## The problem

The sales dashboard has become popular. At nine in the morning, two hundred people open it. Each page runs ten queries that join orders, customers, products and stores. On Athena the pages sometimes take twenty seconds, and the bill follows every refresh.

These queries are **known, repeated and shared by many people**. That is what a data warehouse is for. **Amazon Redshift** is AWS's warehouse. It keeps data in its own column format, spreads it over several machines, remembers results, and runs many queries at the same time.

## How it works

Redshift is **massively parallel**. A leader takes your SQL, makes a plan and sends pieces to compute nodes. Each node is divided into **slices**, and each slice holds a part of every table. A query is fast when every slice has equal work and little data moves between nodes.

```flow
{"title":"What happens inside a provisioned cluster","nodes":[
{"id":"bi","label":"Dashboards and users","col":0,"row":1,"detail":"Connect with JDBC, ODBC or the Data API."},
{"id":"lead","label":"Leader node","col":1,"row":1,"detail":"Parses SQL, plans it, sends work to the compute nodes and joins the partial results. It can answer a repeated query from its result cache."},
{"id":"n1","label":"Compute node 1","col":2,"row":0,"detail":"Its slices hold part of each table. The distribution style decides which rows are here."},
{"id":"n2","label":"Compute node 2","col":2,"row":2,"detail":"Holds the other part. If a join needs rows from node 1, they travel over the network. That is slow."},
{"id":"rms","label":"Managed storage","col":3,"row":1,"detail":"Local SSD for hot data and S3 behind it for everything. Storage grows separately from compute."},
{"id":"lake","label":"S3 data lake","col":4,"row":1,"detail":"Redshift can also query files and Iceberg tables in the lake through the Glue Data Catalog, without loading them."}
],"edges":[["bi","lead","SQL"],["lead","n1","plan"],["lead","n2","plan"],["n1","n2","moves rows"],["n1","rms"],["n2","rms"],["rms","lake","external schema"]]}
```

## Serverless or provisioned

| | Serverless | Provisioned |
| --- | --- | --- |
| You choose | Base capacity in RPUs | Node type and number of nodes |
| Billed for | Compute while queries run, by the second, minimum 60 seconds | Nodes while the cluster runs |
| Good for | Uneven or new workloads, development | Steady load all day, with reserved nodes |

An **RPU** (Redshift Processing Unit) provides 16 GB of memory. The base can be 4 RPUs, or 8 to 512 in steps of 8, and up to 1,024 in some Regions. The default is 128, which is a lot for a small team, so set it on purpose and set a maximum too.

For provisioned clusters, AWS recommends **RG** or **RA3** nodes. RG is the newer family. It uses Graviton processors and can query the data lake with the cluster's own compute. RA3 uses the separate Redshift Spectrum layer for that. Old tutorials use DC2 nodes; do not copy that choice.

## Table design

Two decisions shape performance: which node holds a row, and in what order rows are stored.

**Distribution style:**

- `AUTO` (default): Redshift chooses and adjusts it.
- `KEY`: rows with the same key value go to the same slice. Two big tables with the same key can be joined without moving rows.
- `ALL`: a full copy on each node. Good for small dimension tables that rarely change.
- `EVEN`: spread round-robin.

**Sort key:** rows are stored in this order. Each 1 MB block records its lowest and highest value, so a filter on the sort key skips most blocks. Dates are the usual choice.

AWS recommends starting with `AUTO` for both. Set them yourself when you know the workload and can measure the difference.

```sql
CREATE TABLE sales.orders (
  order_id     varchar(40)   NOT NULL,
  customer_id  varchar(40)   NOT NULL,
  order_date   date          NOT NULL,
  status       varchar(20)   NOT NULL,
  amount       decimal(12,2) NOT NULL,
  updated_at   timestamp     NOT NULL
)
DISTKEY (customer_id)
SORTKEY (order_date);

CREATE TABLE sales.stores (
  store_id   int,
  store_name varchar(100),
  country    varchar(2)
)
DISTSTYLE ALL;
```

A bad distribution key is worse than none. If 40% of orders belong to one "guest" customer, one slice does 40% of the work while the others wait.

> **Warning:** Redshift accepts `PRIMARY KEY` and `UNIQUE` but does not enforce them. It uses them only as hints for the planner. Duplicates get in unless you prevent them.

## Loading data safely

Use `COPY` to load from S3. It reads many files in parallel. Single-row `INSERT` statements are very slow in a warehouse.

This is the normal pattern: load into a staging table, merge, and do it in one transaction so that readers never see half of it.

```steps
{"title":"Staging and merge","steps":[
{"title":"Stage","text":"Create an empty temporary table with the same columns and COPY the new files into it."},
{"title":"Deduplicate","text":"Keep only the newest row for each order. MERGE fails if one target row matches several source rows."},
{"title":"Merge","text":"Update orders that exist and insert the others."},
{"title":"Commit","text":"Everything becomes visible at once. If a step fails, nothing changes and you can run it again."}
]}
```

```sql
BEGIN;

CREATE TEMP TABLE stage_raw (LIKE sales.orders);

COPY stage_raw
FROM 's3://my-company-curated/exports/orders/dt=2026-03-01/'
IAM_ROLE 'arn:aws:iam::123456789012:role/redshift-load'
FORMAT AS PARQUET;

CREATE TEMP TABLE stage AS
SELECT order_id, customer_id, order_date, status, amount, updated_at
FROM (
  SELECT *, row_number() OVER (PARTITION BY order_id ORDER BY updated_at DESC) AS rn
  FROM stage_raw
) AS ranked
WHERE rn = 1;

MERGE INTO sales.orders
USING stage AS s
ON sales.orders.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET
  customer_id = s.customer_id, order_date = s.order_date,
  status = s.status, amount = s.amount, updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT
  (order_id, customer_id, order_date, status, amount, updated_at)
  VALUES (s.order_id, s.customer_id, s.order_date, s.status, s.amount, s.updated_at);

COMMIT;
```

The Parquet columns must be in the same order and have matching types. If a load fails, `SYS_LOAD_ERROR_DETAIL` tells you the file and the reason.

Other ways to get data in:

- **Auto-copy** jobs run a `COPY` when new files appear under an S3 path.
- **Zero-ETL integrations** copy changes from Aurora, RDS, DynamoDB and several applications without a pipeline of your own.
- **Streaming ingestion** reads Kinesis or Kafka into a materialized view.

## Query the lake without loading

An external schema points at a database in the Glue Data Catalog. Old or rarely used data can stay in S3 and still be joined.

```sql
CREATE EXTERNAL SCHEMA lake
FROM DATA CATALOG
DATABASE 'shop_curated'
IAM_ROLE 'arn:aws:iam::123456789012:role/redshift-load';

SELECT o.order_date, sum(o.amount) AS revenue
FROM lake.orders AS o
WHERE o.order_date >= DATE '2024-01-01'
GROUP BY o.order_date;
```

## Running SQL from a pipeline

The **Data API** runs SQL without a permanent connection or a driver, which suits Lambda and Step Functions. Like Athena, it returns immediately and you must check the status.

```python
import time
import boto3

rsd = boto3.client("redshift-data")

def run_sql(statements: list[str], workgroup: str, database: str) -> str:
    """Run one or more statements as a single transaction."""
    if len(statements) == 1:
        call = rsd.execute_statement(WorkgroupName=workgroup, Database=database, Sql=statements[0])
    else:
        call = rsd.batch_execute_statement(WorkgroupName=workgroup, Database=database, Sqls=statements)

    while True:
        info = rsd.describe_statement(Id=call["Id"])
        if info["Status"] == "FINISHED":
            return call["Id"]
        if info["Status"] in ("FAILED", "ABORTED"):
            raise RuntimeError(info.get("Error", info["Status"]))
        time.sleep(2)
```

## In production

**Protect dashboards from heavy jobs.** Workload management (WLM) sorts queries into queues. Automatic WLM is the usual choice: give dashboards a high priority and loads a lower one. Concurrency scaling adds temporary capacity when queries wait. Another strong option is a separate warehouse for loading that **shares data** with the dashboard warehouse.

**Materialized views** store the result of an expensive query and can refresh automatically. They fit dashboards that ask for the same totals all day.

**Look before tuning.** `SYS_QUERY_HISTORY` lists queries and times. `SVV_TABLE_INFO` shows skew, unsorted rows and stale statistics. In `EXPLAIN`, the label `DS_BCAST_INNER` or `DS_DIST_BOTH` means rows are moving between nodes.

```sql
SELECT "table", diststyle, skew_rows, unsorted, stats_off, tbl_rows
FROM svv_table_info
WHERE schema = 'sales'
ORDER BY size DESC;
```

**Cost limits.** On serverless, set usage limits in RPU-hours and a maximum capacity. Pause development clusters at night.

**Retired features.** Python user-defined functions are no longer supported after June 30, 2026, with the block introduced in phases. Move that logic to SQL or Lambda functions. The ODBC 1.x driver reaches its end of support on December 31, 2026.

> **Interview:** "A join of two large tables is slow in Redshift." Check the plan for redistribution, then the distribution keys, then skew, then the sort key and filter. Say how you would prove each one before you suggest more nodes.

## Common mistakes

- **Trusting the primary key.** Symptom: totals are too high because orders appear twice. Fix: deduplicate in staging and use `MERGE`; test uniqueness after each load.
- **A skewed distribution key.** Symptom: one slice works while the others are idle; `skew_rows` is high. Fix: pick a more even key or `AUTO`.
- **Row-by-row inserts.** Symptom: loading a million rows takes hours. Fix: write files to S3 and `COPY`.
- **One huge compressed CSV.** Symptom: only one slice loads. Fix: split into several files of similar size, or use Parquet.
- **Loading everything.** Symptom: years of raw logs fill the warehouse. Fix: keep them in S3 and read them through an external schema.

## Practice

```exercise
{"task":"fact_sales has 2 billion rows and is joined every hour with dim_customer (60 million rows) on customer_id, and with dim_store (400 rows). Almost all queries filter on sale_date. Choose distribution and sort keys for all three tables.","hint":"Which join is expensive? Which table is small enough to copy everywhere?","solution":"fact_sales:   DISTKEY(customer_id) SORTKEY(sale_date)\ndim_customer: DISTKEY(customer_id) SORTKEY(customer_id)\ndim_store:    DISTSTYLE ALL\n\nThe big join is then local on each slice, and the date filter skips blocks.\nCheck first that no customer_id (for example 'guest' or NULL) owns a large share of the rows.\nOtherwise use DISTSTYLE AUTO and measure.","lang":"text"}
```

```exercise
{"task":"Write a query that proves there are no duplicate orders in sales.orders after a load. It should return zero rows when all is well.","hint":"Group by the key and keep groups with more than one row.","solution":"SELECT order_id, count(*) AS copies\nFROM sales.orders\nGROUP BY order_id\nHAVING count(*) > 1;","lang":"sql"}
```

## Check yourself

```quiz
[
{"q":"What does Redshift do with a PRIMARY KEY constraint?","options":["Rejects duplicate rows","Deletes older duplicates at night","Creates a B-tree index","Uses it as a planner hint and does not enforce it"],"answer":3,"why":"Constraints are informational. You must prevent duplicates in your load."},
{"q":"Two large tables are often joined on customer_id. What helps most?","options":["DISTSTYLE ALL on both","The same DISTKEY on customer_id for both","A sort key on the amount column","A larger leader node"],"answer":1,"why":"Matching keys put matching rows on the same slice, so nothing moves. ALL would copy huge tables to each node."},
{"q":"Which workload fits Redshift Serverless best?","options":["Queries that come in bursts with long quiet periods","A constant full load, 24 hours a day","Storing raw images","Single-row lookups for a web shop"],"answer":0,"why":"You are billed for compute while queries run. A constant load is often better on provisioned nodes with reservations."},
{"q":"What is the fast way to load ten million rows from S3?","options":["INSERT in a loop","A JDBC batch from a laptop","COPY from several files","A cursor in Python"],"answer":2,"why":"COPY reads files in parallel on all slices. Row inserts are handled one at a time."},
{"q":"Why put COPY, deduplicate and MERGE in one transaction?","options":["It makes COPY faster","Readers never see a half-finished load, and a failure changes nothing","Redshift requires it for Parquet","It turns off the result cache"],"answer":1,"why":"All changes appear at commit. After an error you can simply run the load again."}
]
```

```cards
[
{"q":"What is a slice?","a":"A part of a compute node. Each slice holds and processes a portion of every table."},
{"q":"When is DISTSTYLE ALL right?","a":"For small dimension tables that change rarely and are joined often."},
{"q":"What does a sort key do?","a":"Stores rows in order, so that filters can skip 1 MB blocks by their minimum and maximum."},
{"q":"What is an RPU?","a":"Redshift Processing Unit, the capacity unit of Redshift Serverless. One RPU has 16 GB of memory."},
{"q":"Which command loads files from S3?","a":"COPY."},
{"q":"How does Redshift read tables in the data lake?","a":"Through an external schema that points to the Glue Data Catalog."},
{"q":"What is the Data API for?","a":"Running SQL from code such as Lambda without a driver or a permanent connection."}
]
```

## Sources

- [Amazon Redshift provisioned clusters and node types](https://docs.aws.amazon.com/redshift/latest/mgmt/working-with-clusters.html)
- [Compute capacity for Redshift Serverless](https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-capacity.html)
- [Distribution styles](https://docs.aws.amazon.com/redshift/latest/dg/c_choosing_dist_sort.html)
- [MERGE](https://docs.aws.amazon.com/redshift/latest/dg/r_MERGE.html)
- [Zero-ETL integrations](https://docs.aws.amazon.com/redshift/latest/mgmt/zero-etl-using.html)
- [Behavior changes in Amazon Redshift](https://docs.aws.amazon.com/redshift/latest/mgmt/behavior-changes.html)
