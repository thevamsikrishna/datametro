---
title: An end-to-end Azure pipeline
level: pro
minutes: 60
summary: Join Azure SQL, Data Factory, ADLS Gen2, Databricks and Event Hubs into one pipeline that can fail, be rerun and still give the right numbers.
---

## The problem

Finance at BrewBox needs yesterday's revenue by 7 a.m., every day. Support needs to know within minutes which coffee machines run hot. Each service on its own is easy. The hard questions sit between them: What happens if the copy runs twice? If the job fails half way? If someone must reload last Tuesday?

This lesson builds one complete design, with the code for each part. The code is small on purpose, so that you can see how the parts protect each other. It has not been run against a live subscription, so treat it as a starting point and test it in your own environment.

## Requirements before services

| Requirement | Decision it leads to |
| --- | --- |
| Revenue ready by 07:00 UTC | Daily batch at 02:00, leaving time for a retry |
| Orders change after they are placed | Copy by `modified_at`, then `MERGE` |
| Finance must trust the numbers | A quality check that **stops** the publish |
| Any day can be reloaded | Every step is safe to repeat |
| Hot machines within 5 minutes | A stream for telemetry, not for orders |
| Two engineers | Few services, everything in Git |

Finance did not ask for real-time revenue, so orders stay a batch. A stream you do not need is work you do not need.

```flow
{"title":"The whole platform","nodes":[{"id":"sql","label":"Azure SQL: orders","col":0,"row":0,"detail":"The source. `modified_at` is in UTC and has an index."},{"id":"adf","label":"Data Factory","col":1,"row":0,"detail":"A daily tumbling window copies changed rows, then starts the Databricks job."},{"id":"raw","label":"ADLS raw","col":2,"row":0,"detail":"Parquet files in `orders/load_date=.../run=...`. Files are only added, never changed."},{"id":"brz","label":"Bronze","col":3,"row":0,"detail":"Delta tables with everything that arrived, duplicates included."},{"id":"slv","label":"Silver","col":4,"row":0,"detail":"One correct row per order. Built with `MERGE`."},{"id":"gld","label":"Gold","col":5,"row":0,"detail":"Daily revenue. Updated only if the quality check passes."},{"id":"mch","label":"Coffee machines","col":0,"row":2,"detail":"One reading every five seconds from each machine."},{"id":"eh","label":"Event Hubs","col":1,"row":2,"detail":"The buffer for events. Partition key: `machine_id`. Retention: three days."},{"id":"str","label":"Stream job","col":3,"row":2,"detail":"Spark Structured Streaming on Databricks, one-minute averages."},{"id":"bi","label":"Power BI, alerts","col":5,"row":2,"detail":"Reads gold tables through a SQL warehouse."},{"id":"mon","label":"Log Analytics","col":2,"row":1,"detail":"Receives run logs. An alert fires when the daily load is missing."}],"edges":[["sql","adf","02:00"],["adf","raw","copy"],["raw","brz","Auto Loader"],["brz","slv","MERGE"],["slv","gld","if checks pass"],["mch","eh","events"],["eh","str","Kafka protocol"],["str","bi","hot machines"],["gld","bi","revenue"],["adf","mon","logs"]]}
```

## Part 1: permissions

No passwords appear anywhere. Three identities, each with the least it needs:

| Identity | Right | On |
| --- | --- | --- |
| Data Factory | `SELECT` on schema `sales` | Azure SQL |
| Data Factory | Storage Blob Data Contributor | Container `raw` only |
| Data Factory | May run the job | Databricks job |
| Access connector | Storage Blob Data Contributor | The storage account |
| Access connector | Azure Event Hubs Data Receiver | Event hub `telemetry` |
| Job's service principal | Unity Catalog rights on `brewbox_prod` | Catalog |

## Part 2: copy the changes

The pipeline `pl_daily_sales` has two parameters, `window_start` and `window_end`. It has two activities: copy, then start the job.

```json
{
  "name": "pl_daily_sales",
  "properties": {
    "concurrency": 1,
    "parameters": {
      "window_start": { "type": "string" },
      "window_end": { "type": "string" }
    },
    "activities": [
      {
        "name": "Copy changed orders",
        "type": "Copy",
        "policy": { "timeout": "0.01:00:00", "retry": 2, "retryIntervalInSeconds": 300 },
        "typeProperties": {
          "source": {
            "type": "AzureSqlSource",
            "sqlReaderQuery": {
              "value": "SELECT order_id, customer_id, country, amount, status, ordered_at, modified_at FROM sales.orders WHERE modified_at >= '@{formatDateTime(addMinutes(pipeline().parameters.window_start, -30), 'yyyy-MM-ddTHH:mm:ss')}' AND modified_at < '@{formatDateTime(pipeline().parameters.window_end, 'yyyy-MM-ddTHH:mm:ss')}'",
              "type": "Expression"
            }
          },
          "sink": { "type": "ParquetSink" }
        },
        "inputs": [ { "referenceName": "ds_sql_orders", "type": "DatasetReference" } ],
        "outputs": [
          {
            "referenceName": "ds_lake_parquet",
            "type": "DatasetReference",
            "parameters": {
              "folder": {
                "value": "@concat('orders/load_date=', formatDateTime(pipeline().parameters.window_start, 'yyyy-MM-dd'), '/run=', pipeline().RunId)",
                "type": "Expression"
              }
            }
          }
        ]
      },
      {
        "name": "Run daily job",
        "type": "DatabricksJob",
        "dependsOn": [ { "activity": "Copy changed orders", "dependencyConditions": [ "Succeeded" ] } ],
        "policy": { "timeout": "0.02:00:00", "retry": 0 },
        "linkedServiceName": { "referenceName": "ls_databricks", "type": "LinkedServiceReference" },
        "typeProperties": { "jobId": "123456789012" }
      }
    ]
  }
}
```

Two choices matter here:

- **A 30-minute overlap.** The query starts half an hour before the window. It catches transactions that committed late. The repeated rows are removed in silver.
- **The run ID in the folder name.** A rerun writes new files beside the old ones. Auto Loader ignores a file that is overwritten under the same name by default, so a rerun into fixed names would silently have no effect.

The trigger is a daily tumbling window with a two-hour delay, one window at a time:

```json
{
  "name": "tr_daily_sales",
  "properties": {
    "type": "TumblingWindowTrigger",
    "typeProperties": {
      "frequency": "Hour",
      "interval": 24,
      "startTime": "2026-12-01T00:00:00Z",
      "delay": "02:00:00",
      "maxConcurrency": 1,
      "retryPolicy": { "count": 1, "intervalInSeconds": 900 }
    },
    "pipeline": {
      "pipelineReference": { "referenceName": "pl_daily_sales", "type": "PipelineReference" },
      "parameters": {
        "window_start": { "type": "Expression", "value": "@{trigger().outputs.windowStartTime}" },
        "window_end": { "type": "Expression", "value": "@{trigger().outputs.windowEndTime}" }
      }
    }
  }
}
```

## Part 3: bronze, everything that arrived

Each of the next files is a Databricks notebook in the folder `src/`. This is `src/bronze.py`:

```python
# Databricks notebook source
catalog = dbutils.widgets.get("catalog")
lake = dbutils.widgets.get("lake")
chk = f"/Volumes/{catalog}/ops/checkpoints/bronze_orders"

(spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", chk)
    .load(f"abfss://raw@{lake}.dfs.core.windows.net/orders/")
    .selectExpr("*", "_metadata.file_path AS source_file", "current_timestamp() AS ingested_at")
    .writeStream
    .option("checkpointLocation", chk)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(f"{catalog}.bronze.orders")
    .awaitTermination())
```

## Part 4: silver, one correct row per order

`src/silver.py` reads only the new bronze rows and merges them:

```python
# Databricks notebook source
from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql.functions import col, lower, row_number, trim

catalog = dbutils.widgets.get("catalog")
target = f"{catalog}.silver.orders"
chk = f"/Volumes/{catalog}/ops/checkpoints/silver_orders"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {target} (
  order_id BIGINT, customer_id BIGINT, country STRING, amount DECIMAL(12,2),
  status STRING, ordered_at TIMESTAMP, modified_at TIMESTAMP
) CLUSTER BY (ordered_at)
""")

def upsert(batch, batch_id):
    newest = Window.partitionBy("order_id").orderBy(col("modified_at").desc(), col("ingested_at").desc())
    rows = (batch
        .withColumn("rn", row_number().over(newest)).where("rn = 1")
        .select("order_id", "customer_id", "country",
                col("amount").cast("decimal(12,2)").alias("amount"),
                lower(trim(col("status"))).alias("status"),
                col("ordered_at").cast("timestamp").alias("ordered_at"),
                col("modified_at").cast("timestamp").alias("modified_at")))

    (DeltaTable.forName(batch.sparkSession, target).alias("t")
        .merge(rows.alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll(condition="s.modified_at >= t.modified_at")
        .whenNotMatchedInsertAll()
        .execute())

(spark.readStream.table(f"{catalog}.bronze.orders")
    .writeStream
    .foreachBatch(upsert)
    .option("checkpointLocation", chk)
    .trigger(availableNow=True)
    .start()
    .awaitTermination())
```

The condition `s.modified_at >= t.modified_at` is a quiet hero. If someone reloads an old file, its older rows cannot replace newer ones.

## Part 5: the gate, then gold

`src/quality.py` fails the job if silver looks wrong:

```python
# Databricks notebook source
catalog = dbutils.widgets.get("catalog")

checks = {
    "duplicate order_id": f"""SELECT COUNT(*) FROM (
        SELECT order_id FROM {catalog}.silver.orders GROUP BY order_id HAVING COUNT(*) > 1)""",
    "missing or negative amount": f"""SELECT COUNT(*) FROM {catalog}.silver.orders
        WHERE amount IS NULL OR amount < 0""",
    "no change in 36 hours": f"""SELECT CASE WHEN MAX(modified_at) < current_timestamp() - INTERVAL 36 HOURS
        OR MAX(modified_at) IS NULL THEN 1 ELSE 0 END FROM {catalog}.silver.orders""",
}

failed = {name: n for name, q in checks.items() if (n := spark.sql(q).first()[0]) > 0}
if failed:
    raise ValueError(f"Quality checks failed: {failed}")
```

`src/gold.py` rebuilds the report table in a single step. Readers see the old version until the new one is complete:

```python
# Databricks notebook source
catalog = dbutils.widgets.get("catalog")

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.daily_revenue
COMMENT 'Revenue per UTC day and country. Cancelled orders excluded. Owner: grp-data-engineers'
AS
SELECT CAST(ordered_at AS DATE) AS sales_date,
       country,
       COUNT(*)    AS orders,
       SUM(amount) AS revenue
FROM   {catalog}.silver.orders
WHERE  status <> 'cancelled'
GROUP BY CAST(ordered_at AS DATE), country
""")
```

A full rebuild is simple and always right. Change to an incremental one only when it becomes too slow.

## Part 6: the job as code

`databricks.yml` describes the job and the environments. No compute is named, so the tasks run on serverless compute:

```yaml
bundle:
  name: brewbox-sales

variables:
  catalog: { description: Unity Catalog catalog }
  lake: { description: Storage account name }

resources:
  jobs:
    daily_sales:
      name: daily-sales
      max_concurrent_runs: 1
      parameters:
        - { name: catalog, default: "${var.catalog}" }
        - { name: lake, default: "${var.lake}" }
      tasks:
        - task_key: bronze
          max_retries: 2
          notebook_task: { notebook_path: ./src/bronze.py }
        - task_key: silver
          depends_on: [ { task_key: bronze } ]
          max_retries: 1
          notebook_task: { notebook_path: ./src/silver.py }
        - task_key: quality
          depends_on: [ { task_key: silver } ]
          notebook_task: { notebook_path: ./src/quality.py }
        - task_key: gold
          depends_on: [ { task_key: quality } ]
          notebook_task: { notebook_path: ./src/gold.py }

targets:
  dev:
    mode: development
    default: true
    variables: { catalog: brewbox_dev, lake: stbrewboxdev }
  prod:
    mode: production
    workspace:
      root_path: /Workspace/Shared/bundles/brewbox-sales
    run_as: { service_principal_name: "00000000-0000-0000-0000-000000000000" }
    variables: { catalog: brewbox_prod, lake: stbrewboxprod }
```

```bash
databricks bundle validate -t prod
databricks bundle deploy -t prod
```

## Part 7: the stream branch

A second job runs all the time. It reads Event Hubs through the Kafka protocol, with a Unity Catalog service credential:

```python
from pyspark.sql.functions import avg, col, count, from_json, window

raw = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "evhns-brewbox-prod.servicebus.windows.net:9093")
    .option("subscribe", "telemetry")
    .option("databricks.serviceCredential", "cred_eventhubs")
    .option("startingOffsets", "earliest")
    .load())

readings = (raw
    .select(from_json(col("value").cast("string"),
                      "machine_id STRING, event_time TIMESTAMP, temp_c DOUBLE").alias("r"))
    .select("r.*"))

minutes = (readings
    .withWatermark("event_time", "2 minutes")
    .groupBy(window("event_time", "1 minute"), "machine_id")
    .agg(avg("temp_c").alias("avg_temp"), count("*").alias("readings"))
    .selectExpr("machine_id", "window.end AS window_end", "avg_temp", "readings"))

(minutes.writeStream
    .option("checkpointLocation", "/Volumes/brewbox_prod/ops/checkpoints/machine_minutes")
    .trigger(processingTime="30 seconds")
    .toTable("brewbox_prod.silver.machine_minutes"))
```

Support sees machines where `avg_temp > 98` in the last five minutes. A Databricks SQL alert can run that query and send a message. Serverless jobs do not support this kind of timed trigger, so run this stream on classic job compute.

If you only needed this alert and no history, a small Stream Analytics job would do. Here the same readings also feed later analysis, so one engine for both is simpler.

## Part 8: know when it did not run

```kusto
ADFPipelineRun
| where TimeGenerated > ago(26h)
| where PipelineName == "pl_daily_sales" and Status == "Succeeded"
| summarize successes = count()
| where successes == 0
```

Run it at 05:30 as a scheduled alert. That leaves 90 minutes to act before finance opens the report.

## What happens when it breaks

```steps
{"title":"Four failures, and why the numbers stay right","steps":[{"title":"The copy fails half way","text":"The activity retries. Part files from the first try may remain, so some rows can arrive twice. Silver removes them."},{"title":"The silver task fails after the MERGE","text":"The checkpoint was not updated, so the same batch is merged again. The result is identical."},{"title":"The quality check fails","text":"Gold is not touched. Finance sees yesterday's table, complete but old, and the team gets an alert. Old and right is better than new and wrong."},{"title":"Someone reloads last Tuesday","text":"Rerun that window in the Data Factory monitor. New files arrive, older versions lose in the MERGE, and gold is rebuilt."}]}
```

There is one limit to know. Rerunning Tuesday's window finds rows whose `modified_at` is **still** on Tuesday. A row changed again on Friday comes with Friday's window. Together the windows are complete. One alone may not be.

## The same design with other parts

| Part here | In Fabric |
| --- | --- |
| Data Factory | Pipeline or Copy job, or mirroring of the SQL database |
| ADLS Gen2 | OneLake |
| Databricks notebooks | Fabric notebooks in a lakehouse |
| Event Hubs and the stream job | Eventstream and Eventhouse |
| SQL warehouse | Fabric Warehouse, or Direct Lake |

Microsoft points new analytics projects to Fabric first. The ideas do not change: raw files that are only added, a merge by key, a gate before publishing and steps that are safe to repeat.

## In production

- **Deletes.** This design does not see deleted orders. BrewBox marks them `cancelled`. If your source really deletes rows, use CDC or compare the keys each week.
- **Backfills.** For a year of history, do not run 365 full pipelines. Copy large ranges in parallel with a separate pipeline, then run the Databricks job once.
- **Raw data grows.** Add a lifecycle rule, and follow privacy rules: a customer's deletion request applies to raw files too.
- **Test the restore.** Once per quarter, rebuild silver from raw in development. If you cannot, raw is not a real safety net.
- **Write a one-page runbook**: who is on call, how to rerun a day, who to tell when the report is late.

## Common mistakes

- **Overwriting raw files with the same name.** Symptom: a rerun succeeds and nothing changes. Fix: put the run ID in the path.
- **Merging without comparing `modified_at`.** Symptom: an old reload brings back old prices. Fix: add the condition.
- **Quality checks after publishing.** Symptom: finance finds the error before you do. Fix: the gate comes before gold.
- **Two runs sharing one checkpoint.** Symptom: a stream fails with a concurrent update error. Fix: `max_concurrent_runs: 1` and one window at a time.
- **Alerting only on failure.** Symptom: a stopped trigger is noticed at 9 a.m. Fix: alert on missing success.

## Practice

```exercise
{"task":"Finance wants a check that compares the number of orders per day in silver with the source. Describe where you get the source number, where the check runs and what tolerance you allow.","hint":"A Lookup in Data Factory can count rows in the source. Orders can change between the two counts.","solution":"1. In Data Factory add a Lookup: SELECT COUNT(*) AS n FROM sales.orders WHERE ordered_at >= window_start AND ordered_at < window_end.\n2. Pass n and the date to the Databricks job as job parameters (expected_orders, sales_date).\n3. In quality.py count silver rows for that date and compare.\n4. A closed day should match exactly, because orders are only cancelled by status and never deleted. Allow 0 difference. If the source can delete rows, allow a small agreed difference and alert above it.\n\nIt runs before gold, so a mismatch stops the publish.","lang":"text"}
```

```exercise
{"task":"The silver logic had a bug: `country` was cut to one letter for two months. Bronze is correct. Write the steps to repair silver and gold without Data Factory.","hint":"Silver remembers its position in a checkpoint. The MERGE condition uses >=, so equal timestamps do update.","solution":"1. Fix the code and deploy it to dev. Test there.\n2. Pause the daily trigger.\n3. Point silver.py to a NEW checkpoint folder (for example silver_orders_v2). It then reads all of bronze again.\n4. Run the job. The MERGE uses >=, so rows with the same modified_at are updated with the right country.\n5. The quality gate runs, then gold is rebuilt.\n6. Compare totals with the old gold table (Delta time travel), then start the trigger again.\n\nWith > instead of >=, step 4 would change nothing.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Why does each copy write to a folder with the run ID?","options":["To make files smaller","So a rerun creates new files that Auto Loader will load","Because Parquet requires it"],"answer":1,"why":"By default Auto Loader does not process a file again when it is overwritten under the same name."},{"q":"The quality task fails. What does finance see?","options":["An empty table","Half of the new data","Yesterday's complete table"],"answer":2,"why":"Gold depends on the quality task, so it is not changed."},{"q":"What does `s.modified_at >= t.modified_at` prevent?","options":["Older versions replacing newer ones","Duplicate files in raw","Late events in the stream"],"answer":0,"why":"When old files are loaded again, their rows are older than what silver holds, so they are ignored."},{"q":"Why do the orders not go through Event Hubs?","options":["Event Hubs cannot hold orders","Azure SQL cannot be read as a stream","It would break the MERGE","Finance needs daily numbers, so a stream adds work without value"],"answer":3,"why":"Choose from the requirement. A daily batch is easier to run and to repair."},{"q":"Rows arrive twice in bronze. Is that a problem?","options":["Yes, bronze must be unique","No, silver keeps one row per order","Only on Mondays"],"answer":1,"why":"Bronze records what arrived. Removing duplicates is silver's task."}]
```

```cards
[{"q":"Bronze, silver, gold","a":"What arrived, what is correct, what the business reads."},{"q":"Quality gate","a":"A check that stops publishing when the data is wrong."},{"q":"Idempotent step","a":"Running it twice gives the same result as running it once."},{"q":"Why read a 30-minute overlap?","a":"To catch transactions that committed after the last window was read."},{"q":"max_concurrent_runs: 1","a":"Stops two runs from using the same streaming checkpoint."},{"q":"How to replay bronze into silver","a":"Use a new checkpoint. The MERGE makes the replay safe."}]
```

## Sources

- [Auto Loader and changed files](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/faq)
- [Upserts with foreachBatch](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/delta-lake)
- [Declarative Automation Bundles configuration](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/settings)
- [Tumbling window triggers](https://learn.microsoft.com/en-us/azure/data-factory/how-to-create-tumbling-window-trigger)
- [Databricks Job activity](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-job)
- [Serverless compute limitations](https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/limitations)
