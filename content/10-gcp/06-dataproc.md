---
title: Managed Spark (formerly Dataproc)
level: advanced
minutes: 45
summary: Run Spark on Google Cloud without a cluster or on one you control, connect it to BigQuery, and keep it fast and affordable.
---

## The problem

Your company has 60 PySpark jobs on an old Hadoop cluster. They use Python libraries for address cleaning and a scoring model. Rewriting all of them in SQL would take a year. But the cluster runs day and night, half empty, and somebody must patch it.

You want to keep the Spark code and lose the cluster. That is what **Managed Service for Apache Spark** (formerly Dataproc) is for.

> **Tip:** The product was renamed, but the commands were not. You still type `gcloud dataproc`, and the roles are still called `roles/dataproc.*`. The part once called Dataproc Serverless is now the serverless deployment of the same product.

If Spark itself is new to you, read [Why Spark](#/05-spark-databricks/01-why-spark) first.

## Two ways to run Spark

**Serverless.** You hand over a script. Google finds machines, runs the script, and removes them. One such run is called a **batch**. You are charged while it executes. There are also **interactive sessions** for notebooks.

**Cluster.** You create a group of virtual machines with Spark, YARN and optional tools such as Trino or Hive. You choose the machines, and you are charged while they exist, busy or not.

| Question | Serverless | Cluster |
| --- | --- | --- |
| Who picks the machines? | Google, within limits you set | You |
| Charged while idle? | No, for batches | Yes |
| Tools besides Spark | No | Yes, optional components |
| Control over the system | Properties, custom container | Initialization scripts, custom images |
| Good for | Scheduled jobs, new work | Many small jobs all day, special setups, moved Hadoop systems |

Start with serverless. Move to a cluster when you can name the thing that serverless cannot do for you.

```flow
{"title":"A Spark job from start to finish","nodes":[
{"id":"air","label":"Scheduler","col":0,"row":0,"detail":"Managed Airflow or Workflows starts the batch and waits for it. The batch ID contains the date, so the same day cannot run twice at once by accident."},
{"id":"code","label":"Script in Cloud Storage","col":0,"row":1,"detail":"The PySpark file with a version in its path. Production runs a known version, never a file from a laptop."},
{"id":"batch","label":"Spark batch","col":1,"row":0,"detail":"A driver plans the work and executors do it. Spark adds and removes executors by itself (dynamic allocation)."},
{"id":"sa","label":"Service account","col":1,"row":1,"detail":"The identity of the running job. It needs `roles/dataproc.worker`, plus read access to the input and write access to the output."},
{"id":"gcs","label":"Cloud Storage","col":2,"row":0,"detail":"Input and output live here, not on the cluster. So the machines can disappear without losing data."},
{"id":"bq","label":"BigQuery","col":3,"row":0,"detail":"The Spark connector reads tables directly, and writes through a temporary bucket or the Storage Write API."},
{"id":"logs","label":"Logs and Spark UI","col":2,"row":1,"detail":"Driver output goes to Cloud Logging. The Spark UI shows stages, shuffle and skew after the run too."}
],"edges":[["air","batch","submit"],["code","batch"],["sa","batch","runs as"],["batch","gcs","read, write"],["batch","bq","load"],["batch","logs"]]}
```

## Worked example: clean one day of orders

The job reads one day of CSV files, keeps the newest version of each order, and replaces that day in BigQuery. A rerun must give the same result.

```python
import argparse
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

parser = argparse.ArgumentParser()
parser.add_argument("--day", required=True)            # 2026-12-29
parser.add_argument("--input", required=True)          # gs://my-company-raw/orders
parser.add_argument("--table", required=True)          # shop-prod.sales.orders_clean
parser.add_argument("--temp-bucket", required=True)    # my-company-tmp
args = parser.parse_args()

spark = SparkSession.builder.appName(f"orders-{args.day}").getOrCreate()

schema = "order_id STRING, order_ts TIMESTAMP, store_id INT, amount DECIMAL(12,2), updated_at TIMESTAMP"
raw = (spark.read.schema(schema).option("header", True).option("mode", "FAILFAST")
       .csv(f"{args.input}/*/ingest_date={args.day}/*.csv"))

newest_first = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
clean = (raw
    .where("order_id IS NOT NULL AND amount >= 0")
    .withColumn("rn", F.row_number().over(newest_first)).where("rn = 1").drop("rn")
    .withColumn("load_date", F.lit(args.day).cast("date")))

(clean.write.format("bigquery")
    .option("temporaryGcsBucket", args.temp_bucket)
    .option("partitionField", "load_date")
    .option("datePartition", args.day.replace("-", ""))   # replace only this day
    .mode("overwrite")
    .save(args.table))
```

Three choices matter here. The **schema is written down**, so Spark does not scan the files to guess it. `FAILFAST` stops the job on a broken row instead of filling columns with nulls. And `datePartition` with `overwrite` replaces one partition only. Without it, `overwrite` would replace the whole table.

Now submit it as a serverless batch:

```bash
gcloud storage cp clean_orders.py gs://my-company-code/spark/v14/clean_orders.py

gcloud dataproc batches submit pyspark gs://my-company-code/spark/v14/clean_orders.py \
  --project=shop-prod --region=us-central1 \
  --batch=clean-orders-20261229-a1 \
  --version=2.3 \
  --service-account=orders-etl@shop-prod.iam.gserviceaccount.com \
  --ttl=2h \
  --properties=spark.dynamicAllocation.maxExecutors=20 \
  -- --day=2026-12-29 --input=gs://my-company-raw/orders \
     --table=shop-prod.sales.orders_clean --temp-bucket=my-company-tmp
```

- `--version` fixes the runtime, so an upgrade does not surprise you on a Sunday. Long-term support (LTS) runtimes are supported for 30 months, others for 12.
- `--ttl` ends a job that hangs.
- `maxExecutors` is your cost ceiling. Without it, Spark may grow far more than you want.
- Everything after the lone `--` goes to your script.

The supported runtimes already include the BigQuery connector, so there is no jar to add.

```steps
{"title":"When the batch fails","steps":[
{"title":"Did it start at all?","text":"If it fails before the first log line, look at the setup: a missing role, a subnet without **Private Google Access**, or a CPU quota that is used up.","code":"gcloud dataproc batches describe clean-orders-20261229-a1 \\\n  --region=us-central1"},
{"title":"Read the driver log","text":"Look for the first error, not the last. The last one is usually only a result of the first."},
{"title":"Find the slow stage","text":"In the Spark UI, sort the stages by time. Compare the median task with the longest one. A big gap means skew."},
{"title":"Check memory","text":"Containers killed for memory? Look for `collect()`, a broadcast of a table that has grown, or one giant key, before you ask for bigger executors."},
{"title":"Run the same day again","text":"Use a new batch ID. The partition is replaced, so the second run is safe."}
]}
```

## When you need a cluster

Use a cluster as something you throw away. Create it for the work, and let it delete itself:

```bash
gcloud dataproc clusters create etl-20261229 \
  --project=shop-prod --region=us-central1 \
  --image-version=2.3-debian12 \
  --num-workers=2 --num-secondary-workers=4 --secondary-worker-type=spot \
  --service-account=orders-etl@shop-prod.iam.gserviceaccount.com \
  --delete-max-idle=30m
```

The two **primary workers** can hold data in HDFS, the cluster's own file system. **Secondary workers** only compute. As **Spot** machines they cost less, but Google may take them back at any time. Spark then repeats the lost tasks. Keep them below half of all workers, or the repeats eat the savings.

Leave out the zone. The service then picks a zone in the region with free machines.

**Autoscaling** can add and remove workers. It does not suit HDFS data or Spark Structured Streaming, and it does not delete an idle cluster. That is what `--delete-max-idle` does.

## Spark, BigQuery or Dataflow?

- Work that is only joins and sums over BigQuery tables: use **BigQuery SQL**. There is nothing to move and nothing to tune.
- Existing Spark code, Python libraries on many rows, or files in open formats such as [Delta](#/05-spark-databricks/09-delta-lake) and Iceberg: use **Spark**.
- Events with windows and late data: look at [Dataflow](#/10-gcp/08-dataflow-beam).

## In production

**Keep data outside.** Input and output belong in Cloud Storage or BigQuery. A cluster with precious data in HDFS cannot be deleted, so it never is.

**Files of a sensible size.** Two hundred tasks can write two hundred tiny files. Reduce the number of partitions before writing files.

**Separate temporary bucket.** Give it a short lifecycle rule and turn soft delete off. Failed jobs leave files behind.

**Network.** Workers usually have only internal addresses. They need Private Google Access to reach Cloud Storage and BigQuery, and a package mirror or custom container if the job needs extra libraries.

**Upgrade on purpose.** Test a new runtime in development with real data and compare row counts and totals. Spark 4 changes some defaults, such as stricter SQL rules (ANSI mode).

> **Interview:** "How would you move a Hadoop cluster to Google Cloud?" Data first, to Cloud Storage. Then run jobs one by one as serverless batches, compare the results with the old system, and keep a cluster only for tools that need one. Do not copy the old always-on cluster.

## Common mistakes

- **A cluster that never stops.** Symptom: the same cost at night and on weekends. Fix: serverless batches, or `--delete-max-idle`.
- **`overwrite` on the whole table.** Symptom: only the last day is left. Fix: set `datePartition`, and test a rerun with two days of data.
- **No upper limit.** Symptom: one bad join uses hundreds of executors. Fix: set `maxExecutors` and `--ttl`.
- **A version that was not fixed.** Symptom: the job breaks although nobody changed it. Fix: `--version` for batches, `--image-version` for clusters.
- **`collect()` on a large table.** Symptom: the driver runs out of memory. Fix: write the result, and bring only small summaries back.

## Practice

```exercise
{"task":"A cluster of 10 workers runs all day. The real work: a 40-minute job at 02:00, a 15-minute job each hour, and a Trino server that analysts use from 09:00 to 17:00. Propose a design for each part.","hint":"Which part needs a tool other than Spark? Which parts are idle most of the time?","solution":"02:00 job: a serverless batch started by the scheduler. No idle cost.\nHourly job: also a serverless batch. 15 of 60 minutes is mostly idle time on a cluster. Measure the start-up time, and compare the cost after one week.\nTrino: needs a cluster with the Trino component, or better, ask if the analysts can use BigQuery. If Trino stays, create the cluster at 08:45 and delete it at 17:15.\nAll data: in Cloud Storage or BigQuery, so every cluster can be deleted.","lang":"text"}
```

```exercise
{"task":"Change the Spark job so that rejected rows (no order_id, or a negative or missing amount) are not lost silently. Write them as Parquet files and stop the job if they are more than 1% of the input.","hint":"A condition with NULL is neither true nor false. Cache the input, because you use it more than once.","solution":"raw = raw.cache()\nis_good = F.coalesce(F.expr(\"order_id IS NOT NULL AND amount >= 0\"), F.lit(False))\nbad = raw.where(~is_good)\nbad.write.mode(\"overwrite\").parquet(f\"gs://my-company-quarantine/orders/day={args.day}\")\n\ntotal, rejected = raw.count(), bad.count()\nif total == 0 or rejected / total > 0.01:\n    raise ValueError(f\"{rejected} of {total} rows rejected\")\n\ngood = raw.where(is_good)   # continue with good","lang":"python"}
```

## Check yourself

```quiz
[
{"q":"Which command submits a serverless Spark job today?","options":["gcloud spark run","gcloud dataflow jobs run","gcloud dataproc batches submit pyspark","bq spark submit"],"answer":2,"why":"The product has a new name, but the command group is still `dataproc`. Dataflow runs Beam, not Spark."},
{"q":"A cluster has nothing to do for five hours. What do you pay for?","options":["Its machines, as long as they exist","Nothing, there are no jobs","Only the storage","Only the primary worker"],"answer":0,"why":"Cluster machines are charged while they run. A serverless batch is charged only while it executes."},
{"q":"Why should Spot machines be only part of a cluster?","options":["They cannot run Python","They can be taken away, and lost tasks must be repeated","They are always in another region","They store HDFS blocks"],"answer":1,"why":"Too many lost workers cause repeated work and failed jobs. Secondary workers never store HDFS data."},
{"q":"The median task takes 4 seconds and one task takes 11 minutes. What is the best first step?","options":["Double all executors","Raise the driver memory","Add Spot workers","Look for a key with far more rows than the others"],"answer":3,"why":"This is skew. More executors do not split one giant key."},
{"q":"You run the day 2026-12-29 again with overwrite and datePartition. What happens to the table?","options":["The whole table is replaced","The rows are appended","Only that day's partition is replaced","The job refuses to run"],"answer":2,"why":"datePartition limits the overwrite to one partition. Without it, overwrite replaces the full table."}
]
```

```cards
[
{"q":"New name of Dataproc?","a":"Managed Service for Apache Spark. The CLI is still gcloud dataproc."},
{"q":"What is a batch?","a":"One serverless Spark run. Google provides and removes the machines."},
{"q":"Which two settings limit a runaway batch?","a":"spark.dynamicAllocation.maxExecutors and --ttl."},
{"q":"What do secondary workers not do?","a":"They do not store HDFS data. They only compute."},
{"q":"How does an idle cluster delete itself?","a":"Create it with --delete-max-idle. Autoscaling does not delete clusters."},
{"q":"Which role does the running job's service account need?","a":"roles/dataproc.worker, plus access to its input and output."},
{"q":"How does Spark reach BigQuery?","a":"With the BigQuery connector, which is already in the supported runtimes."}
]
```

## Sources

- [Managed Service for Apache Spark documentation](https://docs.cloud.google.com/managed-spark/docs)
- [Run a serverless Spark batch](https://docs.cloud.google.com/managed-spark/docs/quickstarts/spark-batch)
- [gcloud dataproc batches submit pyspark](https://docs.cloud.google.com/sdk/gcloud/reference/dataproc/batches/submit/pyspark)
- [gcloud dataproc clusters create](https://docs.cloud.google.com/sdk/gcloud/reference/dataproc/clusters/create)
- [Spark BigQuery connector options](https://github.com/GoogleCloudDataproc/spark-bigquery-connector)
