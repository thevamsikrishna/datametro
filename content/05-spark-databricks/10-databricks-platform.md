---
title: The Databricks platform and Unity Catalog
level: intermediate
minutes: 40
summary: Find your way around Databricks, choose the right compute, and give people access to data with Unity Catalog.
---

## The problem

Spark is an engine. An engine is not a car. To run it for a company of 60 data people you also need machines that start and stop, notebooks, a scheduler, passwords and permissions, a list of tables, logs, and somebody to upgrade all of it.

Many teams have built this themselves. Then an analyst leaves and nobody can say which tables they could read. Or a column with phone numbers turns up in five copies, and no one knows who made them.

**Databricks** is a commercial platform, from the original creators of Spark, that puts these parts together. It runs on AWS, Azure and Google Cloud. **Unity Catalog** is its answer to the second half of the problem: who may see what, and where data came from.

You can practise without paying: **Databricks Free Edition** is a limited, serverless-only version for learning. It replaced the old Community Edition.

## How it is put together

```flow
{"title":"Main parts of Databricks","nodes":[{"id":"you","label":"You","col":0,"row":1,"detail":"You work in a **workspace**: a web address with notebooks, files, jobs and dashboards. A company often has one each for development and production."},{"id":"cp","label":"Control plane","col":1,"row":1,"detail":"Run by Databricks. The web application, the scheduler, notebook storage and cluster management."},{"id":"uc","label":"Unity Catalog","col":2,"row":0,"detail":"The list of all tables, files and functions, with permissions and lineage. Shared by the workspaces of a region."},{"id":"cl","label":"Classic compute","col":2,"row":1,"detail":"Virtual machines in **your** cloud account. You choose size and runtime version."},{"id":"sv","label":"Serverless compute","col":2,"row":2,"detail":"Machines managed by Databricks. Starts fast, no sizing. Fewer settings and no Spark UI."},{"id":"st","label":"Your cloud storage","col":3,"row":1,"detail":"S3, ADLS or Cloud Storage. Tables are Delta or Iceberg files here. If you stop using Databricks, the files are still yours."}],"edges":[["you","cp","browser, API"],["cp","cl","starts"],["cp","sv","starts"],["uc","cl","checks access"],["cl","st","reads and writes"],["sv","st","reads and writes"]]}
```

The separation of compute and storage matters most. You can delete every cluster in the evening and no data is lost.

## Which compute for which work

| Compute | Meant for | Note |
|---|---|---|
| All-purpose | People working in notebooks | Shared and long-running; set it to stop when idle |
| Jobs compute | Scheduled jobs | Created for the run, then removed; billed at a lower rate than all-purpose |
| SQL warehouse | SQL queries, dashboards, BI tools | Serverless or classic |
| Serverless for notebooks, jobs and pipelines | Teams that do not want to manage machines | Limits on settings and APIs |

Compute is billed in **DBUs** (Databricks Units), a measure of processing per hour. With classic compute your cloud provider also bills the virtual machines. Prices are on the vendor's [pricing page](https://www.databricks.com/product/pricing).

Three more words you will meet:

- **Databricks Runtime**: the version of Spark plus libraries on the machine. Production jobs should use an **LTS** (long-term support) version. At the time of writing 18 LTS has Spark 4.1, and 19 has Spark 4.3.
- **Photon**: a faster engine written in C++. It runs supported DataFrame and SQL operations without code changes. Python UDFs and RDDs do not benefit.
- **Access mode**: *standard* compute can be shared by many users, who are isolated from each other. *Dedicated* compute belongs to one user or group, and is needed for RDDs and some machine learning work. Older articles call these "shared" and "single user".

## Unity Catalog: names first

Every table has a name in three parts:

```text
catalog . schema . table
prod    . sales  . orders
```

- A **metastore** is the top container. There is one per region, shared by the workspaces there.
- A **catalog** is the main unit of separation. Common choices: `dev`, `test`, `prod`, or one per department.
- A **schema** groups tables, views, volumes and functions.
- A **volume** holds files that are not tables, such as PDFs or incoming CSVs. Its path looks like `/Volumes/prod/sales/landing/`.

A **managed** table lets Unity Catalog decide where files live and how they are maintained. When you drop it, the files are deleted later; by default you have 7 days to use `UNDROP`. An **external** table points to a folder that you manage; dropping it leaves the files. Databricks recommends managed tables unless there is a reason, such as a folder that must stay under another system's control.

## Unity Catalog: who may read what

Permissions are given with SQL, or in the interface. To read a table, a person needs **three** things:

```sql
GRANT USE CATALOG ON CATALOG prod TO `analysts`;
GRANT USE SCHEMA ON SCHEMA prod.sales TO `analysts`;
GRANT SELECT ON TABLE prod.sales.orders TO `analysts`;
```

`SELECT` alone is not enough. The first two are like the doors of a building and a floor; the third is the key to the room.

Privileges are **inherited** downward. `GRANT SELECT ON SCHEMA prod.sales` covers every table in it, including tables made next year. This is convenient, and a risk if someone adds a sensitive table there.

For finer control:

```sql
CREATE FUNCTION prod.sales.mask_phone(phone STRING)
RETURN CASE WHEN is_account_group_member('support') THEN phone ELSE '***' END;

ALTER TABLE prod.sales.customers ALTER COLUMN phone SET MASK prod.sales.mask_phone;
```

This is a **column mask**. A **row filter** works the same way for rows, for example each region sees only its own orders. With many tables, **attribute-based** policies (ABAC) apply such rules by tag.

```steps
{"title":"What happens when an analyst runs a query","steps":[{"title":"Send","text":"`SELECT phone FROM prod.sales.customers` goes to a SQL warehouse."},{"title":"Check","text":"Unity Catalog checks USE CATALOG, USE SCHEMA and SELECT for the user and all their groups."},{"title":"Apply rules","text":"Row filters and masks are added to the query. The analyst sees `***` for phone."},{"title":"Read","text":"Compute gets short-lived permission for the files of that table. The analyst never holds a storage key."},{"title":"Record","text":"The access is written to the audit log, and lineage records which table fed which result."}]}
```

**Lineage** is recorded automatically for queries that run through Unity Catalog, down to columns. Before you change a column you can see which tables and dashboards use it.

## Building pipelines: the names have changed

Databricks renames products often, and job adverts still use the old names.

| Now | Before | What it does |
|---|---|---|
| Lakeflow Jobs | Workflows, Databricks Jobs | Runs tasks in order, on a schedule or when data arrives |
| Lakeflow pipelines (Spark Declarative Pipelines) | Delta Live Tables (DLT) | You declare tables; it works out order, retries and incremental work |
| Lakeflow Connect | (newer product) | Ready-made connectors that bring data in |
| Declarative Automation Bundles | Databricks Asset Bundles | Jobs and code as files, deployed from Git |
| Git folders | Repos | Git inside the workspace |

A declarative pipeline looks like this:

```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table                              # streaming table: each new file processed once
def orders_bronze():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .load("/Volumes/prod/sales/landing/orders/"))

@dp.table
@dp.expect_or_drop("has_id", "order_id IS NOT NULL")
def orders_silver():
    return spark.readStream.table("orders_bronze").withColumn("amount", F.expr("try_cast(amount AS DECIMAL(12,2))"))

@dp.materialized_view                  # result kept up to date
def daily_sales():
    return (spark.read.table("orders_silver")
            .groupBy(F.to_date("order_ts").alias("day"))
            .agg(F.sum("amount").alias("sales")))
```

`cloudFiles` is **Auto Loader**: it notices new files in a folder and remembers which ones it has already taken. `expect_or_drop` is a quality rule, called an **expectation**; it drops bad rows and counts them. Older code uses `import dlt` and `@dlt.table`, and still works.

The core of this framework is also part of open-source Spark since version 4.1. Auto Loader and expectations here are described as Databricks features, so check before you move such code elsewhere.

**Trade-off:** a declarative pipeline removes much plumbing. In return you accept its rules, and it is harder to do something unusual. A plain job with notebooks or Python files gives full control and more to maintain.

## In production

- People get access through **groups**, never one by one. Groups come from the company's identity system.
- Production jobs run as a **service principal**, an identity for software. Otherwise the job stops when its author leaves.
- Only production jobs may write to the `prod` catalog. People get read access.
- **Compute policies** limit what users can start, for example machine size and idle time. This is the most effective cost control.
- Query the `system` tables for costs, job runs and audit records.

> **Interview:** "Managed or external table?" Say what `DROP` does in each case, who maintains the files, and that automatic maintenance (predictive optimization) works on managed tables.

## Common mistakes

- **Scheduled jobs on all-purpose compute.** Symptom: high bills, and jobs that disturb each other. Fix: use jobs or serverless compute.
- **Only granting `SELECT`.** Symptom: the user still gets a permission error. Fix: add `USE CATALOG` and `USE SCHEMA`.
- **Storage keys in notebooks.** Symptom: a secret in Git, and access that skips Unity Catalog. Fix: external locations and volumes for files, secret scopes for other systems.
- **Clusters that never stop.** Symptom: weekend costs with no work. Fix: automatic termination, set in a policy.
- **RDD or `sparkContext` code on standard or serverless compute.** Symptom: "not supported" errors. Fix: rewrite with DataFrames, or use dedicated compute.

## Practice

```exercise
{"task":"The group `finance` must read every table in `prod.sales`, now and in future, but must not see customer emails in `prod.sales.customers`. Only members of `privacy_team` may see them. Write the SQL.","hint":"Grant on the schema so that it is inherited. Use a mask function with `is_account_group_member`.","solution":"GRANT USE CATALOG ON CATALOG prod TO `finance`;\nGRANT USE SCHEMA, SELECT ON SCHEMA prod.sales TO `finance`;\n\nCREATE OR REPLACE FUNCTION prod.sales.mask_email(email STRING)\nRETURN CASE WHEN is_account_group_member('privacy_team') THEN email ELSE 'hidden' END;\n\nALTER TABLE prod.sales.customers\n  ALTER COLUMN email SET MASK prod.sales.mask_email;","lang":"sql"}
```

```exercise
{"task":"Choose the compute for each: (a) a nightly 2-hour PySpark job, (b) 40 analysts with a BI tool from 9 to 18, (c) one engineer testing old code that uses `sc.parallelize`, (d) a 3-minute job every 15 minutes, where waiting for machines to start would take longer than the job.","hint":"Think about who uses it, for how long, and how long it takes to start.","solution":"(a) Jobs compute (or serverless jobs): it exists only for the run.\n(b) A SQL warehouse with automatic scaling and stopping.\n(c) Dedicated all-purpose compute, because RDD APIs are not available on standard or serverless compute. Plan to rewrite the code.\n(d) Serverless jobs with fast start, or one job with a continuous stream if the data allows it.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Where is the data of a Databricks table stored on classic compute?","options":["On the cluster's disks","In cloud object storage","Inside the notebook"],"answer":1,"why":"Compute and storage are separate. Local disks only hold shuffle and cache data."},{"q":"A user has `SELECT` on `prod.sales.orders` and still gets an error. What is most likely missing?","options":["Ownership of the table","`MODIFY` on the table","`USE CATALOG` and `USE SCHEMA`"],"answer":2,"why":"Reading needs all three. `MODIFY` is for writing, and ownership is not required to read."},{"q":"What happens to the files when you drop an external table?","options":["They stay where they are","They are deleted at once","They are copied to a volume"],"answer":0,"why":"Unity Catalog does not manage the files of external tables. For managed tables they are deleted after the recovery period."},{"q":"Which name do older articles use for Lakeflow pipelines?","options":["Databricks Repos","Delta Live Tables","Asset Bundles"],"answer":1,"why":"DLT became Lakeflow pipelines. Repos became Git folders, and Asset Bundles became Declarative Automation Bundles."},{"q":"Why should production jobs run as a service principal?","options":["It is faster","It avoids DBU charges","The job does not depend on one person's account and rights"],"answer":2,"why":"When a person leaves or loses a right, their jobs stop. A service principal has only the rights the job needs."}]
```

```cards
[{"q":"Workspace","a":"The web environment with notebooks, jobs and compute where a team works."},{"q":"Three-part name","a":"catalog.schema.table, for example prod.sales.orders."},{"q":"Metastore","a":"The top container of Unity Catalog. One per region."},{"q":"What is needed to read a table?","a":"USE CATALOG, USE SCHEMA and SELECT."},{"q":"Volume","a":"A governed place for files that are not tables."},{"q":"Photon","a":"A C++ engine that speeds up supported SQL and DataFrame work without code changes."},{"q":"Auto Loader","a":"The `cloudFiles` source: loads new files from a folder and remembers which ones are done."},{"q":"Standard or dedicated access mode?","a":"Standard: many users share it safely. Dedicated: one user or group, with full access to lower-level features."},{"q":"Jobs compute or all-purpose?","a":"Jobs compute lives for one run and is for schedules. All-purpose is for people working interactively."}]
```

## Sources

- [What is Unity Catalog?](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)
- [Unity Catalog permissions concepts](https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/permissions-concepts)
- [Databricks compute](https://docs.databricks.com/aws/en/compute/)
- [Databricks Runtime versions](https://docs.databricks.com/aws/en/release-notes/runtime/)
- [What happened to Delta Live Tables](https://docs.databricks.com/aws/en/ldp/where-is-dlt)
- [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition)
