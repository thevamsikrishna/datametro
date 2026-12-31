---
title: Microsoft Fabric
level: advanced
minutes: 40
summary: Understand OneLake, lakehouses, warehouses and capacities, and decide when Fabric is the right choice for a new project.
---

## The problem

BrewBox's platform now has a storage account, a factory, a Databricks workspace, a SQL database and Power BI. Each has its own permissions, network settings and bill. The data team is two people. Half their week goes into connecting services instead of delivering data.

**Microsoft Fabric** answers this with one product. Storage, pipelines, Spark, SQL, streaming and Power BI sit in one website, share one copy of the data and use one pool of paid capacity. Microsoft calls it its strategic platform for new analytics work, so you will meet it in job interviews and new projects.

One product also means one bill and one set of limits to understand. That is what this lesson is about.

## SaaS, not a set of Azure resources

Fabric is **SaaS** (software as a service). You do not create a storage account or choose a cluster. You create **items**, such as a lakehouse or a pipeline, inside a **workspace**. The workspace is assigned to a **capacity**, which is the compute you pay for.

```flow
{"title":"One copy of the data, several engines","nodes":[{"id":"src","label":"Sources","col":0,"row":1,"detail":"Databases, files, events and software services."},{"id":"in","label":"Pipelines, Copy job","col":1,"row":0,"detail":"Data Factory in Fabric. Copy job handles incremental copies with little setup."},{"id":"mir","label":"Mirroring","col":1,"row":1,"detail":"Keeps a near-real-time copy of a database in OneLake with no pipeline to write."},{"id":"es","label":"Eventstream","col":1,"row":2,"detail":"Receives and routes events, for example from Event Hubs."},{"id":"ol","label":"OneLake (Delta)","col":2,"row":1,"detail":"One lake for the whole organisation. Tables are stored in the open **Delta** format, so every engine can read them."},{"id":"sp","label":"Spark","col":3,"row":0,"detail":"Notebooks and jobs. Writes to **lakehouse** tables."},{"id":"wh","label":"Warehouse (T-SQL)","col":3,"row":1,"detail":"Full T-SQL with INSERT, UPDATE, DELETE and transactions."},{"id":"ev","label":"Eventhouse (KQL)","col":3,"row":2,"detail":"For events, logs and time-based data."},{"id":"pbi","label":"Power BI","col":4,"row":1,"detail":"With **Direct Lake** it reads the Delta files directly, without importing a second copy."}],"edges":[["src","in",""],["src","mir",""],["src","es",""],["in","ol","writes"],["mir","ol","writes"],["es","ol","writes"],["ol","sp","reads, writes"],["ol","wh","reads, writes"],["ol","ev","reads, writes"],["ol","pbi","Direct Lake"]]}
```

**OneLake** is built on ADLS Gen2. There is exactly one for each organisation, created for you. It accepts the same tools and addresses as ADLS. In a Spark notebook a full path looks like this:

```text
abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>.Lakehouse/Tables/orders
```

**Shortcuts** are links to data that stays elsewhere: in another workspace, in ADLS, in Amazon S3 or Google Cloud Storage. The data is read in place, not copied. BrewBox can put a shortcut on its existing `curated` container and use it from Fabric on the first day.

**Mirroring** copies a database, such as Azure SQL or Snowflake, into OneLake and keeps it up to date.

## Lakehouse, warehouse or eventhouse?

| | Lakehouse | Warehouse | Eventhouse |
| --- | --- | --- | --- |
| You write with | Spark, pipelines | T-SQL | Event streams, KQL |
| You read with | Spark, and T-SQL read-only | T-SQL, and Spark | KQL |
| Transactions over several tables | No | Yes | No |
| Good for | Files, raw and cleaned data, Python teams | Star schemas, SQL teams | Telemetry and logs |

Each lakehouse automatically gets a **SQL analytics endpoint**. You can query its tables with T-SQL there, but not change them.

A common design uses both: a lakehouse for bronze and silver, a warehouse for gold. If the team knows only Spark, lakehouses all the way are fine. Choose by the skills of the people who write the data.

## Worked example: orders in Fabric

A notebook attached to the lakehouse `lh_brewbox` reads files through a shortcut called `raw`:

```python
from pyspark.sql.functions import col, lower, row_number, trim
from pyspark.sql.window import Window

orders = spark.read.parquet("Files/raw/orders/")

newest = Window.partitionBy("order_id").orderBy(col("modified_at").desc())

silver = (orders
    .withColumn("rn", row_number().over(newest))
    .where("rn = 1").drop("rn")
    .withColumn("status", lower(trim(col("status"))))
    .withColumn("amount", col("amount").cast("decimal(12,2)")))

silver.write.format("delta").mode("overwrite").saveAsTable("silver_orders")
```

Then in the warehouse `wh_brewbox`, in the same workspace, T-SQL reads that lakehouse table with a three-part name. No copy step is needed:

```sql
CREATE TABLE dbo.daily_sales (
    sales_date  date          NOT NULL,
    orders      int           NOT NULL,
    revenue     decimal(14,2) NOT NULL
);

BEGIN TRANSACTION;

DELETE FROM dbo.daily_sales WHERE sales_date >= '2026-12-01';

INSERT INTO dbo.daily_sales (sales_date, orders, revenue)
SELECT CAST(ordered_at AS date), COUNT(*), SUM(amount)
FROM   lh_brewbox.dbo.silver_orders
WHERE  ordered_at >= '2026-12-01' AND status <> 'cancelled'
GROUP BY CAST(ordered_at AS date);

COMMIT;
```

Notice what is missing: linked services, storage roles, a cluster and a distribution key.

> **Note:** The SQL analytics endpoint learns about Spark's changes through a background sync. Right after a write there can be a short delay before T-SQL sees the new rows. Plan for it when a SQL step follows a Spark step at once.

Power BI can then use **Direct Lake**: the report reads columns straight from the Delta files into memory. You avoid both the import schedule and the slowness of sending each click as a query.

## Capacity: the part that surprises people

You buy a capacity of a certain size, from F2 to F2048. The number is its **capacity units** (CUs), the compute it provides each second. All items in all its workspaces share it: Spark, SQL, pipelines and reports.

Usage is not judged second by second. Fabric spreads it out. This is called **smoothing**:

- **Interactive** work, such as a report click, is spread over 5 to 64 minutes.
- **Background** work, such as Spark jobs and pipelines, is spread over 24 hours.

So a heavy one-hour job can run on a small capacity. It borrows from the coming hours. If you borrow too much, **throttling** begins:

```steps
{"title":"What happens as a capacity overloads","steps":[{"title":"Up to 10 minutes borrowed","text":"Nothing. This is a free cushion."},{"title":"10 to 60 minutes","text":"**Interactive delay.** Each report click waits 20 seconds. Users start to complain."},{"title":"60 minutes to 24 hours","text":"**Interactive rejection.** Reports fail. Background jobs still run."},{"title":"More than 24 hours","text":"**Everything is rejected** until enough borrowed time has been paid back."},{"title":"What to do","text":"Find the heaviest items in the **Capacity Metrics app**. Then make them cheaper, move them to another capacity, or choose a larger size."}]}
```

Two design rules follow. Give important reports a **separate capacity** from heavy engineering work, so a bad notebook cannot stop the finance report. And schedule less at once.

Capacities can be paused. Work that is already borrowed but not yet paid is billed when you pause. Also check licences: on capacities smaller than F64, people who only view Power BI reports need a paid Power BI licence.

## Fabric beside what you already know

| Azure service | In Fabric | Main difference |
| --- | --- | --- |
| ADLS Gen2 | OneLake | One per organisation. Shortcuts link to existing lakes |
| Data Factory | Data Factory in Fabric | No datasets and no Publish. On-premises data gateway instead of a self-hosted IR |
| Synapse dedicated pool | Fabric Data Warehouse | No distributions or indexes to choose |
| Synapse Spark | Fabric Spark | Starts quickly from ready pools |
| Data Explorer, Stream Analytics | Real-Time Intelligence | Eventstream, Eventhouse and alerts together |

## When to choose what

Choose **Fabric** if reporting is in Power BI, the team is small or knows SQL, and you prefer little infrastructure work.

Choose **Azure Databricks** if you have strong Spark engineers, large or complex pipelines, heavy machine learning, or must run on several clouds.

**Use both** if a team already runs Databricks and the business lives in Power BI. Fabric can mirror the Databricks catalog, so tables appear in OneLake without copies.

Stay with **separate Azure services** if they work well today, or if you need a control that Fabric does not have yet. Check network, region and compliance needs early. Those stop more projects than missing features do.

## In production

- **Git and releases.** Connect a development workspace to Azure DevOps or GitHub. Promote to test and production with deployment pipelines, and keep the values that differ in a variable library.
- **Permissions have layers.** Workspace roles are broad: Admin, Member, Contributor and Viewer. Rules set in the SQL endpoint do not apply to people who read the same files through Spark. Decide who gets Spark access before you trust SQL rules for private data.
- **Maintain tables.** Small files slow every engine. Schedule compaction for lakehouse tables with frequent writes.
- **Runtime versions.** Spark runtimes have end dates. Runtime 2.0, with Spark 4.1, is current in December 2026, and support for 1.3 ends in March 2027.
- **Read the feature status.** Fabric changes monthly. Do not build a core process on something marked "preview".

A trial capacity lets you test with real data before you buy. Prices are on the [pricing page](https://azure.microsoft.com/pricing/details/microsoft-fabric/).

## Common mistakes

- **One capacity for everything.** Symptom: reports fail while a big notebook runs. Fix: separate capacities, and an alert on usage.
- **Copying data that a shortcut could link.** Symptom: three versions of the same table. Fix: use shortcuts or mirroring first.
- **Trying to UPDATE in the SQL analytics endpoint.** Symptom: an error that the operation is not supported. Fix: write with Spark, or use a warehouse.
- **Relying on SQL permissions with Spark users.** Symptom: hidden columns are visible in a notebook. Fix: keep sensitive data in its own workspace.
- **Judging the size by one quiet day.** Symptom: throttling at month end. Fix: test with month-end load and watch the metrics app for some weeks.

## Practice

```exercise
{"task":"For each case choose lakehouse, warehouse or eventhouse. A: finance analysts maintain a star schema with MERGE and stored procedures. B: 600 machine readings per second, searched by time. C: JSON files cleaned with Python.","hint":"Ask who writes the data, and in which language.","solution":"A: Warehouse. The team writes T-SQL and needs transactions over several tables.\nB: Eventhouse. It is made for time-based events and KQL.\nC: Lakehouse. It stores files as well as tables, and Spark handles nested JSON.\n\nAll three store or expose their data in OneLake, so a report can still combine them.","lang":"text"}
```

```exercise
{"task":"Users say that every report click takes about 20 seconds since 10 a.m. At 09:30 a colleague started a large backfill notebook. Explain what is happening and give one short-term and one long-term fix.","hint":"Which throttling stage adds a 20 second wait? How is background work spread?","solution":"The backfill used far more than the capacity provides, so it borrowed from the future. More than 10 minutes are borrowed, so Fabric is in the interactive delay stage: 20 seconds for each interactive request.\n\nShort term: stop the backfill, or move to a larger capacity size until the borrowed time is paid back.\nLong term: run engineering work on its own capacity, and split backfills into smaller parts spread over several nights.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"How many OneLakes does an organisation have?","options":["One per workspace","One per capacity","One for the tenant"],"answer":2,"why":"There is one OneLake for each Fabric tenant. Workspaces are like top-level folders in it."},{"q":"What can you do in a lakehouse's SQL analytics endpoint?","options":["Read tables with T-SQL","Run UPDATE and DELETE","Start Spark clusters"],"answer":0,"why":"It is read-only for table data. Use Spark or a warehouse to change rows."},{"q":"What is a shortcut?","options":["A keyboard command","A nightly copy of a table","A cache in Power BI","A link to data that stays where it is"],"answer":3,"why":"Data is read in place, so there is no second copy to keep correct."},{"q":"A capacity has borrowed 3 hours of future compute. What do users see?","options":["Nothing","Interactive requests are rejected","All jobs are deleted"],"answer":1,"why":"Between 60 minutes and 24 hours, interactive work is rejected and background work continues."},{"q":"A team of strong Spark engineers must run the same platform on Azure and AWS. What fits better?","options":["Azure Databricks","Fabric","Synapse"],"answer":0,"why":"Databricks runs on several clouds. Fabric is a Microsoft service, though it can read S3 through shortcuts."}]
```

```cards
[{"q":"Fabric capacity unit (CU)","a":"The measure of compute per second that all workloads in a capacity share."},{"q":"Smoothing","a":"Spreading usage over time: 5 to 64 minutes for interactive work, 24 hours for background work."},{"q":"Mirroring","a":"Continuous copying of a database into OneLake, with no pipeline to build."},{"q":"Direct Lake","a":"Power BI reads Delta files in OneLake directly, without an import."},{"q":"Lakehouse versus warehouse","a":"Lakehouse: written with Spark. Warehouse: written with T-SQL, with transactions over several tables."},{"q":"Eventhouse","a":"A store for events and logs, queried with KQL."},{"q":"What replaces the self-hosted IR in Fabric?","a":"The on-premises data gateway."}]
```

## Sources

- [What is Microsoft Fabric](https://learn.microsoft.com/en-us/fabric/fundamentals/microsoft-fabric-overview)
- [OneLake overview](https://learn.microsoft.com/en-us/fabric/onelake/onelake-overview)
- [Choose a data store](https://learn.microsoft.com/en-us/fabric/fundamentals/decision-guide-data-store)
- [Throttling policy](https://learn.microsoft.com/en-us/fabric/enterprise/throttling)
- [Mirroring](https://learn.microsoft.com/en-us/fabric/mirroring/overview)
- [Direct Lake](https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-overview)
