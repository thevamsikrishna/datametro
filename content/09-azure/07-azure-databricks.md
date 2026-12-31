---
title: Azure Databricks
level: intermediate
minutes: 40
summary: Connect Azure Databricks to the data lake securely, load files incrementally into Delta tables and run the work as a scheduled job.
---

## The problem

BrewBox's raw folder now holds a year of order files. They contain duplicates, prices stored as text and a column that appeared in June. Data Factory moved the files but does not clean them. One Python script on a laptop runs out of memory at 40 GB.

You need an engine that spreads work over many machines, tables that several jobs can update safely, and one place to say who may read what. On Azure a very common answer is **Azure Databricks**: managed Apache Spark, Delta Lake tables and a catalog, sold as a Microsoft service.

This lesson is about the **Azure** side: identity, storage, compute and scheduling. Spark itself is covered in [Spark and Databricks](#/05-spark-databricks/01-why-spark), and the platform in general in [The Databricks platform](#/05-spark-databricks/10-databricks-platform).

## What you get when you create a workspace

A **workspace** is a website for your team plus the machinery behind it. There are two halves:

- The **control plane**, run by Databricks: the web pages, job scheduler, notebooks and settings.
- The **compute plane**, where data is processed. With **classic compute**, virtual machines start in *your* subscription. With **serverless compute**, machines run in a pool managed by Databricks and start faster.

```bash
az databricks workspace create \
  --resource-group rg-brewbox-dev \
  --name dbw-brewbox-dev \
  --location westeurope \
  --sku premium \
  --compute-mode Hybrid
```

`Hybrid` allows both classic and serverless compute. `Serverless` creates a workspace without classic compute.

Use **premium**. Microsoft announced that new Standard tier workspaces could not be created after 1 April 2026 and that remaining ones would be upgraded from 1 October 2026. Old scripts with `--sku standard` need changing.

## Reaching the lake without keys

Older notebooks put a storage key in the Spark configuration or used a **mount** such as `/mnt/raw`. A mount gives everyone in the workspace the same access. Both DBFS root and mounts are deprecated, and new workspaces do not have them.

The current way goes through **Unity Catalog**, the Databricks catalog and permission system:

```flow
{"title":"How a query reaches a file in the lake","nodes":[{"id":"u","label":"Analyst or job","col":0,"row":0,"detail":"Signs in with Entra ID. It has **no** permission on the storage account itself."},{"id":"uc","label":"Unity Catalog","col":1,"row":0,"detail":"Checks: may this person SELECT from `sales.fact_orders`? If yes, it arranges short-lived access to exactly those files."},{"id":"el","label":"External location","col":2,"row":0,"detail":"Joins a path, such as `abfss://raw@...`, with a storage credential."},{"id":"sc","label":"Storage credential","col":3,"row":0,"detail":"A Unity Catalog object that stands for a managed identity."},{"id":"ac","label":"Access connector","col":4,"row":0,"detail":"An Azure resource that carries the **managed identity**. It has the role Storage Blob Data Contributor on the lake."},{"id":"lake","label":"ADLS Gen2","col":5,"row":0,"detail":"Sees only the connector's identity. Direct access by people is not needed."}],"edges":[["u","uc","query"],["uc","el","which path"],["el","sc","with"],["sc","ac","uses"],["ac","lake","reads"]]}
```

Create the Azure part:

```bash
az databricks access-connector create \
  --resource-group rg-brewbox-dev \
  --name ac-brewbox-dev \
  --location westeurope \
  --identity-type SystemAssigned

PRINCIPAL=$(az databricks access-connector show \
  -g rg-brewbox-dev -n ac-brewbox-dev --query identity.principalId -o tsv)
LAKE_ID=$(az storage account show -g rg-brewbox-dev -n stbrewboxdev --query id -o tsv)

az role assignment create \
  --assignee-object-id "$PRINCIPAL" \
  --assignee-principal-type ServicePrincipal \
  --role "Storage Blob Data Contributor" \
  --scope "$LAKE_ID"
```

Create the storage credential from the connector in Catalog Explorer. Then, in SQL:

```sql
CREATE EXTERNAL LOCATION IF NOT EXISTS brewbox_raw
URL 'abfss://raw@stbrewboxdev.dfs.core.windows.net/'
WITH (STORAGE CREDENTIAL cred_brewbox);

CREATE CATALOG IF NOT EXISTS brewbox_dev
MANAGED LOCATION 'abfss://curated@stbrewboxdev.dfs.core.windows.net/uc';   -- needs its own external location
CREATE SCHEMA IF NOT EXISTS brewbox_dev.bronze;
CREATE SCHEMA IF NOT EXISTS brewbox_dev.silver;

GRANT USE CATALOG ON CATALOG brewbox_dev TO `grp-analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA brewbox_dev.silver TO `grp-analysts`;
```

A table name has three parts: `catalog.schema.table`. A common setup is one catalog per environment.

Prefer **managed tables**: you give a name and no path, and Unity Catalog looks after the files, including compaction. Use **external tables** when another tool must own the folder.

## Which compute?

| Type | Use it for | Watch out for |
| --- | --- | --- |
| All-purpose compute | People working in notebooks | Stays on and is billed until it stops. Set auto-termination |
| Job compute | Scheduled jobs | Starts for the job and ends with it. Startup takes minutes |
| Serverless | Notebooks, jobs and pipelines without machines to size | Less control over settings and networks |
| SQL warehouse | SQL users and Power BI | Choose a size, and set auto-stop |

For classic compute, pick the newest **LTS** (long-term support) Databricks Runtime. In December 2026 that is 18 LTS, with Spark 4.1. Choose **standard** access mode unless you have a reason not to: many users can share it, and it keeps their code apart.

The classic trade-off is this. A scheduled job on all-purpose compute starts faster because the machine is already on. But all-purpose compute has a higher rate, and an always-on machine is the most common waste in Databricks bills.

## Worked example: raw files to a clean table

**Auto Loader** reads only files it has not seen before. It keeps its memory in a **checkpoint** folder.

```python
raw = "abfss://raw@stbrewboxdev.dfs.core.windows.net/orders/"
chk = "/Volumes/brewbox_dev/bronze/checkpoints/orders"

(spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", chk)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .load(raw)
    .selectExpr("*", "_metadata.file_path AS source_file", "current_timestamp() AS ingested_at")
    .writeStream
    .option("checkpointLocation", chk)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)          # process what is there, then stop
    .toTable("brewbox_dev.bronze.orders"))
```

`availableNow=True` makes streaming code behave like a batch job. It handles all new files and ends, so you pay for minutes, not for a whole day.

Now remove duplicates and update the clean table:

```python
from pyspark.sql import Window
from pyspark.sql.functions import col, row_number

newest = Window.partitionBy("order_id").orderBy(col("modified_at").desc(), col("ingested_at").desc())

updates = (spark.table("brewbox_dev.bronze.orders")
    .withColumn("rn", row_number().over(newest))
    .where("rn = 1")
    .selectExpr("order_id", "customer_id",
                "CAST(amount AS DECIMAL(12,2)) AS amount",
                "lower(trim(status)) AS status",
                "ordered_at", "modified_at"))
updates.createOrReplaceTempView("updates")

spark.sql("""
CREATE TABLE IF NOT EXISTS brewbox_dev.silver.orders (
  order_id BIGINT, customer_id BIGINT, amount DECIMAL(12,2),
  status STRING, ordered_at TIMESTAMP, modified_at TIMESTAMP
) CLUSTER BY (ordered_at)
""")

spark.sql("""
MERGE INTO brewbox_dev.silver.orders AS t
USING updates AS s
ON t.order_id = s.order_id
WHEN MATCHED AND s.modified_at > t.modified_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
```

You can run it twice and get the same table. That property is **idempotence**, and it lets you retry without fear.

`CLUSTER BY` turns on **liquid clustering**. Databricks recommends it for new tables in place of folder partitioning and `ZORDER`.

This version reads the whole bronze table each time. That is fine for millions of rows. For billions, process only the new ones, as shown in [the reference pipeline](#/09-azure/13-azure-reference-pipeline).

```steps
{"title":"What happens when a new column arrives","steps":[{"title":"Monday","text":"Files have six columns. Auto Loader has saved that schema."},{"title":"Tuesday","text":"The shop adds `coupon_code`. Auto Loader notices, **records the new column and stops** with an `UnknownFieldException`."},{"title":"The retry","text":"The job's retry starts the stream again. It now knows the column and continues. This is why a loader job needs at least one retry."},{"title":"Downstream","text":"Bronze has the column. Silver does not, because it lists its columns. Someone decides whether to add it."}]}
```

## Running it on a schedule

**Lakeflow Jobs** is the built-in scheduler. A job has tasks with dependencies, retries and alerts. You can also start a job from Data Factory. There is an activity for a notebook and a newer one for a whole Databricks job:

```json
{
  "name": "Run daily job",
  "type": "DatabricksJob",
  "linkedServiceName": { "referenceName": "ls_databricks", "type": "LinkedServiceReference" },
  "typeProperties": {
    "jobId": "123456789012",
    "jobParameters": { "load_date": "@pipeline().parameters.load_date" }
  }
}
```

Who should be the boss? If everything happens inside Databricks, use Lakeflow Jobs. If the job is one step among copies from ten systems, let Data Factory call it. Prefer calling a **job** over a single notebook, because retries, compute and tasks then stay in one place.

You may also meet **Lakeflow pipelines**, previously called Delta Live Tables or DLT. There you declare the tables you want and the platform works out order, checkpoints and quality rules. Old DLT code still runs.

## In production

- **Deploy with code.** Declarative Automation Bundles (until recently Databricks Asset Bundles) keep jobs, notebooks and settings in Git and deploy them to each workspace.
- **Jobs run as a service principal**, not as the person who made them. Otherwise the job dies when that person leaves.
- **Networking.** VNet injection puts classic compute in your own virtual network, with two subnets of `/26` or larger. Plan their size early, as they limit how many nodes you can run. New virtual networks created after 31 March 2026 also need an explicit way out, such as a NAT gateway.
- **Closed storage accounts.** If public access to the storage account is off, Databricks documentation tells you to keep "allow trusted Azure services" on so Unity Catalog can reach it.
- **Follow the money.** The table `system.billing.usage` records usage per job, warehouse and tag. You pay for Databricks Units plus, for classic compute, the virtual machines.

## Common mistakes

- **Mounts and keys in new code.** Symptom: `/mnt/...` does not exist in a new workspace. Fix: use external locations and three-part table names.
- **All-purpose compute for jobs.** Symptom: a high bill with idle hours. Fix: use job compute or serverless.
- **Deleting a checkpoint to "fix" a stream.** Symptom: every file loads again and bronze doubles. Fix: keep checkpoints, and make sure silver uses `MERGE`.
- **Role given to people, not to the connector.** Symptom: some users can read by path and avoid all table permissions. Fix: only the access connector gets the storage role.
- **No retry on the loader.** Symptom: the job fails each time a column is added. Fix: add a retry and an alert, so that someone reviews the change.

## Practice

```exercise
{"task":"Analysts should read `silver`, but must not see the table `silver.customers`, which holds personal data. The group currently has `SELECT` on the whole schema. What do you change?","hint":"Unity Catalog permissions are inherited from the schema, and there is no DENY to subtract one table.","solution":"-- Option 1: put sensitive tables in their own schema (clearest)\nCREATE SCHEMA IF NOT EXISTS brewbox_dev.silver_pii;\n-- move the table there, and grant that schema only to a small group\n\n-- Option 2: grant table by table instead of the whole schema\nREVOKE SELECT ON SCHEMA brewbox_dev.silver FROM `grp-analysts`;\nGRANT SELECT ON TABLE brewbox_dev.silver.orders TO `grp-analysts`;\n\n-- If analysts need some columns, give them a view without the personal ones.","lang":"sql"}
```

```exercise
{"task":"The nightly job re-reads all of `bronze.orders` and now takes 50 minutes. Name two ways to process only new rows.","hint":"Bronze has an `ingested_at` column, and it is also a Delta table that can be read as a stream.","solution":"1. Read bronze as a stream with its own checkpoint and run the MERGE inside foreachBatch with trigger(availableNow=True). The checkpoint remembers which rows were handled.\n2. Filter on ingested_at greater than the highest value already processed, saved in a small control table.\n\nThe first is safer: the checkpoint is maintained for you and there is no clock comparison.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Which Azure resource carries the managed identity that Unity Catalog uses for the lake?","options":["The workspace's web page","The access connector","The SQL warehouse"],"answer":1,"why":"The access connector for Azure Databricks holds the identity, and that identity gets the storage role."},{"q":"What is the current advice on `/mnt` mounts?","options":["Use them for production only","They are the fastest option","They are deprecated. Use Unity Catalog locations and volumes"],"answer":2,"why":"Mounts share one access level with everyone. New workspaces are created without them."},{"q":"Which compute suits a job that runs 20 minutes each night?","options":["Job or serverless compute","An all-purpose cluster that is always on","A SQL warehouse with no auto-stop"],"answer":0,"why":"It exists only while the job runs. An always-on cluster costs money for the other 23 hours."},{"q":"What does `trigger(availableNow=True)` do?","options":["Runs for ever with low delay","Skips files older than a day","Runs only if a cluster is free","Processes everything new, then stops"],"answer":3,"why":"It keeps the memory of streaming but ends like a batch job."},{"q":"Auto Loader finds a new column in the default mode. What happens?","options":["The column is silently dropped","The stream stops, and continues with the new column after a restart","The whole table is reloaded"],"answer":1,"why":"It fails on purpose after updating the schema. A retry picks it up."}]
```

```cards
[{"q":"Control plane versus compute plane","a":"Databricks runs the web app and scheduler. The compute plane processes the data."},{"q":"External location","a":"A storage path joined with a storage credential in Unity Catalog."},{"q":"Three-part name","a":"catalog.schema.table"},{"q":"Auto Loader checkpoint","a":"The memory of which files are already loaded. Do not delete it."},{"q":"Managed table","a":"Unity Catalog chooses the location and looks after the files."},{"q":"Delta Live Tables is now called","a":"Lakeflow pipelines."},{"q":"Databricks Asset Bundles are now called","a":"Declarative Automation Bundles."}]
```

## Sources

- [Connect to ADLS Gen2 with Unity Catalog](https://learn.microsoft.com/en-us/azure/databricks/connect/unity-catalog/cloud-storage/storage-credentials)
- [What is Auto Loader](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/)
- [Databricks Runtime versions](https://learn.microsoft.com/en-us/azure/databricks/release-notes/runtime/)
- [What is DBFS, with the deprecation notice](https://learn.microsoft.com/en-us/azure/databricks/dbfs/)
- [Databricks Job activity in Data Factory](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-job)
- [Standard tier end of life](https://learn.microsoft.com/en-us/azure/databricks/admin/account-settings/standard-tier)
