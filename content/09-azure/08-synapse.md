---
title: Synapse Analytics
level: advanced
minutes: 40
summary: Work confidently in an existing Synapse workspace, design tables for a dedicated SQL pool, and explain when to choose something else.
---

## The problem

You join a company that chose Synapse in 2021. The finance report takes 40 minutes and must take five. Your manager also asks, "Should our next project use Synapse too?"

To answer the first question you must understand how a dedicated SQL pool spreads rows over machines. To answer the second you must know where Microsoft is heading. This lesson covers both.

## Where Synapse stands today

Be exact about this, because rumours go both ways.

- Microsoft has **not** announced the retirement of Azure Synapse Analytics as a whole.
- Microsoft calls **Fabric** its strategic platform for new analytics work and encourages customers to evaluate it for new investments. The Synapse SQL pages tell newcomers to data warehousing to start with Fabric Data Warehouse.
- **Data Explorer pools** in Synapse were retired on 7 October 2025. The replacement is Eventhouse in Fabric.
- Among the Spark runtimes, only **Spark 3.5** is fully supported. Support for 3.4 ended on 31 March 2026.

So: keep existing Synapse work healthy, and do not start new platforms on it without a strong reason. For new projects, compare Fabric and Azure Databricks.

## One workspace, several engines

A Synapse **workspace** bundles engines that share a web studio and a data lake.

| Part | What it is | You pay for |
| --- | --- | --- |
| Serverless SQL pool | T-SQL queries directly on files in the lake | Data processed by each query |
| Dedicated SQL pool | A classic data warehouse with its own storage. Formerly SQL Data Warehouse | Reserved compute while it runs, plus storage |
| Spark pool | Notebooks and Spark jobs | Node time while running |
| Pipelines | The same engine as Data Factory | As in Data Factory |

The two SQL pools share a name and little else. Serverless stores nothing and has no `INSERT` or `UPDATE`. Dedicated stores tables and has to be sized.

## Serverless SQL: ask the lake a question

```sql
-- Daily revenue from Parquet files, reading only December
SELECT
    r.filepath(1)      AS load_date,
    COUNT(*)           AS orders,
    SUM(r.amount)      AS revenue
FROM OPENROWSET(
        BULK 'https://stbrewboxdev.dfs.core.windows.net/raw/orders/load_date=*/*.parquet',
        FORMAT = 'PARQUET'
     ) WITH (order_id bigint, amount decimal(12,2)) AS r
WHERE r.filepath(1) >= '2026-12-01'
GROUP BY r.filepath(1)
ORDER BY load_date;
```

`filepath(1)` returns what the first `*` matched. Filtering on it skips whole folders, which lowers both time and cost. The `WITH` clause names only the needed columns and gives exact types. Without it, text columns are guessed as wide strings, which is slow.

To give analysts a familiar table name, wrap the query in a view. For Delta tables use `FORMAT = 'DELTA'` and point at the table's root folder.

Serverless is excellent for exploring files and for light reporting. It is a poor engine behind a busy dashboard, because each click scans files again.

## Dedicated SQL pool: sixty buckets

This is the part interviews ask about. A dedicated pool is **MPP** (massively parallel processing). Every table is spread over exactly **60 distributions**. Think of 60 buckets. Compute nodes share the buckets between them. A bigger pool has more nodes, so each node looks after fewer buckets.

A **control node** receives your query, splits it into 60 parts and combines the results.

```flow
{"title":"A join inside a dedicated SQL pool","nodes":[{"id":"q","label":"Your query","col":0,"row":1,"detail":"Join orders to customers and add up revenue by country."},{"id":"c","label":"Control node","col":1,"row":1,"detail":"Builds the plan and sends pieces to the compute nodes."},{"id":"n1","label":"Compute node 1","col":2,"row":0,"detail":"Works on its share of the 60 distributions."},{"id":"n2","label":"Compute node 2","col":2,"row":2,"detail":"Works on the rest. More nodes means fewer distributions for each."},{"id":"dms","label":"Data movement","col":3,"row":1,"detail":"If matching rows live on different nodes, they must travel first. This **shuffle** is usually the slowest step. Good design avoids it."},{"id":"d1","label":"Distributions 1 to 30","col":4,"row":0,"detail":"Rows of a hash-distributed table are placed by a hash of the chosen column. Equal values always share a distribution."},{"id":"d2","label":"Distributions 31 to 60","col":4,"row":2,"detail":"If one customer has most of the orders, one distribution is overloaded. That is **skew**."}],"edges":[["q","c","T-SQL"],["c","n1","part"],["c","n2","part"],["n1","dms","rows"],["n2","dms","rows"],["n1","d1","reads"],["n2","d2","reads"]]}
```

There are three ways to spread a table:

| Method | How | Good for |
| --- | --- | --- |
| `HASH(column)` | Rows with the same value go to the same bucket | Large fact tables, above about 2 GB |
| `ROUND_ROBIN` | Dealt out evenly like cards | Staging tables and fast loads |
| `REPLICATE` | A full copy on every compute node | Small dimension tables |

If both sides of a join are hashed on the join column, matching rows are already together and nothing moves. If the small side is replicated, nothing moves either.

**Choosing the hash column.** It should have many different values, few NULLs, an even spread, and be used in joins. Good: `customer_id`, `order_id`. Bad: `status` (five values fill five buckets and leave 55 empty) and `order_date` (a query for one day keeps one bucket busy while 59 wait).

## Worked example: fixing the slow report

```sql
-- A large fact: hashed on the join column, stored by column, partitioned by month
CREATE TABLE dbo.fact_orders
WITH (
    DISTRIBUTION = HASH(customer_id),
    CLUSTERED COLUMNSTORE INDEX,
    PARTITION (order_date RANGE RIGHT FOR VALUES ('2026-10-01', '2026-11-01', '2026-12-01'))
)
AS
SELECT order_id, customer_id, CAST(ordered_at AS date) AS order_date, amount
FROM   stg.orders;

-- A small dimension: one copy per compute node
CREATE TABLE dbo.dim_customer
WITH ( DISTRIBUTION = REPLICATE, CLUSTERED INDEX (customer_id) )
AS
SELECT customer_id, country, segment FROM stg.customers;

CREATE STATISTICS st_fact_orders_date ON dbo.fact_orders (order_date);
CREATE STATISTICS st_fact_orders_cust ON dbo.fact_orders (customer_id);
```

`CREATE TABLE AS SELECT` (CTAS) runs in parallel and is the standard way to rebuild a table with another design.

A **clustered columnstore index** stores each column separately, compressed in groups of about a million rows. It is the default and the best choice for big tables. Two numbers follow from the 60 buckets:

- Below about **60 million rows** a columnstore table cannot fill its groups. Use a heap or a clustered index for small tables.
- Partitions multiply the problem. 60 buckets × 36 monthly partitions = 2,160 pieces, each wanting a million rows. Partition only very large tables, and coarsely.

Load files with `COPY INTO`:

```sql
COPY INTO stg.orders
FROM 'https://stbrewboxdev.dfs.core.windows.net/raw/orders/load_date=2026-12-01/*.parquet'
WITH (
    FILE_TYPE  = 'PARQUET',
    CREDENTIAL = (IDENTITY = 'Managed Identity')
);
```

## Finding the cause of a slow query

```steps
{"title":"From \"it is slow\" to a cause","steps":[{"title":"See the plan","text":"Put EXPLAIN before the query. Look for steps with **SHUFFLE_MOVE** or **BROADCAST_MOVE**: rows are travelling.","code":"EXPLAIN SELECT c.country, SUM(o.amount) FROM dbo.fact_orders o JOIN dbo.dim_customer c ON c.customer_id = o.customer_id GROUP BY c.country;"},{"title":"Check for skew","text":"Compare the rows in each distribution. One much larger than the rest means a poor hash column.","code":"DBCC PDW_SHOWSPACEUSED('dbo.fact_orders');"},{"title":"Check statistics","text":"The optimizer needs row counts per column. Old statistics after a big load lead to a bad plan.","code":"UPDATE STATISTICS dbo.fact_orders;"},{"title":"Check waiting","text":"The query may not be slow but **queued**. Concurrency is limited, and small pools allow only a few queries at once.","code":"SELECT status, submit_time, start_time, command FROM sys.dm_pdw_exec_requests WHERE status IN ('Running','Suspended') ORDER BY submit_time;"},{"title":"Only then scale","text":"More compute makes a good design faster. It hides a bad design for a while, at a higher cost."}]}
```

A movement step is not always wrong. The final `GROUP BY country` has to move the partial sums, which are few. Moving the whole fact table is what hurts.

## Synapse, Fabric or Databricks

| Need | Look at first |
| --- | --- |
| New T-SQL warehouse with Power BI | Fabric Data Warehouse |
| New Spark platform, strong engineering team | Azure Databricks or Fabric Spark |
| Occasional SQL over lake files in an existing workspace | Serverless SQL pool |
| A working dedicated pool with no problems | Leave it, and plan a move with your next big change |

Fabric Data Warehouse has no distributions to choose, no indexes to pick and no pool to pause. Tables are stored as Delta files in OneLake. Microsoft offers a **Migration Assistant** that moves schemas and helps with code. Expect rework around unsupported T-SQL, security rules and pipelines. See [Microsoft Fabric](#/09-azure/11-microsoft-fabric).

## In production

- **Pause what is idle.** A dedicated pool is billed while it is on, even with no queries. Pause it at night in non-production. Storage stays billed.
- **Workload management.** Put loads and reports in different workload groups, so that a nightly load cannot starve the finance report.
- **Load with a dedicated user** that has enough memory. Columnstore quality depends on the memory available during the load.
- **Networking is changing.** Synapse's use of the "allow trusted Microsoft services" exception to reach Storage and Key Vault is being withdrawn. Published dates have moved, so check Azure Updates. The safe direction is managed private endpoints.
- **Upgrade Spark pools.** Any pool still on Spark 3.4 or older should move to 3.5, or to a new platform.

## Common mistakes

- **Round-robin everywhere.** Symptom: each join shuffles all rows. Fix: hash the large facts on their join key and replicate the small dimensions.
- **Hash on a date.** Symptom: one distribution is busy, the rest idle. Fix: choose a key with many values and use the date for partitions.
- **Daily partitions.** Symptom: tiny column groups and slow scans. Fix: partition by month or year, or not at all.
- **Serverless on thousands of small CSV files.** Symptom: slow and costly. Fix: convert to Parquet with files of 100 MB or more.
- **Scaling before looking.** Symptom: a doubled bill and the same report time. Fix: read the plan for data movement first.

## Practice

```exercise
{"task":"`fact_payments` has 900 million rows. Queries join it to `fact_orders` on `order_id` and filter by month. `fact_orders` is hashed on `customer_id`. Choose a design for `fact_payments` and name the trade-off.","hint":"Two hashed tables join without movement only if both use the join column. Can `fact_orders` serve both joins?","solution":"CREATE TABLE dbo.fact_payments\nWITH (\n    DISTRIBUTION = HASH(order_id),\n    CLUSTERED COLUMNSTORE INDEX,\n    PARTITION (paid_date RANGE RIGHT FOR VALUES ('2026-10-01','2026-11-01','2026-12-01'))\n)\nAS SELECT payment_id, order_id, paid_date, amount FROM stg.payments;\n\n-- Trade-off: fact_orders is hashed on customer_id, so this join still moves rows.\n-- Because dim_customer is replicated, fact_orders does not need the customer_id hash.\n-- Rebuild fact_orders with HASH(order_id): both joins then avoid movement.\n-- 900M rows / 60 distributions / 4 partitions = 3.75M rows each: enough for columnstore.","lang":"sql"}
```

```exercise
{"task":"Your manager asks for a recommendation: a new HR analytics project, five analysts who know SQL and Power BI, no Spark skills, 50 GB of data. Write three sentences.","hint":"Name the choice, the reason and what you would check first.","solution":"I suggest Fabric Data Warehouse, or a Fabric lakehouse with its SQL endpoint, because the team works in SQL and Power BI and Microsoft directs new warehouse projects there.\nA Synapse dedicated pool would be oversized for 50 GB and would need a migration later.\nBefore deciding, I would check that Fabric meets our network and data-location rules for HR data, and measure the capacity needed with a trial.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"How many distributions does a dedicated SQL pool table have?","options":["One per compute node","As many as you choose","60"],"answer":2,"why":"Always 60. The number of nodes changes with the pool size, not the number of distributions."},{"q":"Which is the best hash column for a large orders fact?","options":["customer_id","order_status","order_date"],"answer":0,"why":"It has many evenly spread values and is used in joins. Status has too few values, and a date sends each day's work to one bucket."},{"q":"What does REPLICATE do?","options":["Copies the database to another region","Keeps a full copy of the table on each compute node","Doubles the rows for safety"],"answer":1,"why":"Small dimensions then join locally. It is a performance feature, not disaster recovery."},{"q":"Why is a columnstore poor for a table of 2 million rows?","options":["Columnstore needs text columns","It is not allowed","Split over 60 distributions, each part is far below a full row group","It cannot be queried"],"answer":2,"why":"2 million / 60 is about 33,000 rows each. Row groups work best near one million."},{"q":"Which statement about Synapse is right in December 2026?","options":["The whole service retired in 2025","There is no announced retirement, but Fabric is the strategic platform","Microsoft recommends it for all new warehouses"],"answer":1,"why":"Only parts, such as Data Explorer pools, have been retired."}]
```

```cards
[{"q":"MPP","a":"Massively parallel processing: one query is split over many nodes that work at once."},{"q":"Hash, round robin, replicate","a":"Large facts, staging tables, small dimensions."},{"q":"CTAS","a":"CREATE TABLE AS SELECT. A parallel way to build or redesign a table."},{"q":"Data movement (shuffle)","a":"Rows travelling between nodes so they can be joined or grouped. Often the slowest step."},{"q":"Serverless SQL pool billing","a":"By data processed, so read fewer columns and fewer folders."},{"q":"What replaced Synapse Data Explorer?","a":"Eventhouse in Fabric."},{"q":"Skew","a":"Some distributions hold far more rows than others, so everyone waits for them."}]
```

## Sources

- [Spark version support and the statement on Synapse's future](https://learn.microsoft.com/en-us/azure/synapse-analytics/spark/apache-spark-version-support)
- [Serverless SQL pool](https://learn.microsoft.com/en-us/azure/synapse-analytics/sql/on-demand-workspace-overview)
- [Distributed tables design guidance](https://learn.microsoft.com/en-us/azure/synapse-analytics/sql-data-warehouse/sql-data-warehouse-tables-distribute)
- [Indexing tables](https://learn.microsoft.com/en-us/azure/synapse-analytics/sql-data-warehouse/sql-data-warehouse-tables-index)
- [Synapse Data Explorer, with the retirement notice](https://learn.microsoft.com/en-us/azure/synapse-analytics/data-explorer/data-explorer-overview)
- [Moving from dedicated SQL pools to Fabric](https://learn.microsoft.com/en-us/fabric/data-warehouse/migration-synapse-dedicated-sql-pool-warehouse)
