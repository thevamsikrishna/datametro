---
title: Glue: catalog, crawlers and jobs
level: intermediate
minutes: 45
summary: Describe data in the Glue Data Catalog and write a Glue Spark job that can safely run twice.
---

## The problem

The shop now drops a CSV of orders into S3 each night. Three things are still missing.

First, no tool knows what is inside the files. Which column is the amount? Is it a number? Second, the files are messy: an order can appear twice, and some amounts are the word `N/A`. Third, somebody has to run the cleaning every night, and nobody wants to look after a Spark cluster.

**AWS Glue** answers these with separate parts that share one name. That is why people find it confusing.

| Part | What it is |
| --- | --- |
| Data Catalog | A list of databases and tables that describe files in S3 |
| Crawler | A program that looks at files and guesses the tables |
| Job | Your code, usually Spark, run on servers you never see |
| Data Quality | Rules that check a table or a DataFrame |
| Schema Registry | Versions of schemas for streaming data |

You can use one part without the others. Athena, EMR and Redshift all use the Data Catalog even when no Glue job exists.

## The Data Catalog

A catalog table is only a description: columns, types, file format, partitions and an S3 location. Deleting a normal external table from the catalog does not delete the files. Partitions are entries too: if a new folder arrives and nobody registers it, queries silently miss it.

```flow
{"title":"How the parts of Glue fit together","nodes":[
{"id":"raw","label":"Raw CSV in S3","col":0,"row":1,"detail":"Files arrive each night under orders/ingest_date=..."},
{"id":"crawl","label":"Crawler","col":1,"row":0,"detail":"Optional. Samples files, guesses columns and types, and writes or updates a table in the catalog."},
{"id":"cat","label":"Data Catalog","col":2,"row":0,"detail":"Databases and tables. Metadata only, never the data itself."},
{"id":"job","label":"Glue Spark job","col":2,"row":1,"detail":"Reads raw files, cleans them, and merges into a curated table. You choose a worker type and a maximum number of workers."},
{"id":"cur","label":"Curated Iceberg table","col":3,"row":1,"detail":"Parquet files plus Iceberg metadata in S3. The catalog points to the current metadata file."},
{"id":"use","label":"Athena, EMR, Redshift","col":4,"row":1,"detail":"They look up the table in the catalog, then read the files in S3 directly."}
],"edges":[["raw","crawl","sample"],["crawl","cat","define table"],["raw","job","read"],["job","cur","merge"],["cur","cat","registered in"],["cat","use","describes"],["cur","use","read"]]}
```

## Crawler or hand-written table?

A crawler is good for **exploring** data you do not know. It is risky as the only definition in production. It guesses: a column that is empty today may become a string, and a changed file may change the table while nobody watches.

If you own the pipeline, you already know the schema. Write it down in SQL or in code, keep it in Git, and let the job write to it. Use crawlers for sources whose shape you cannot control, and review their changes.

```bash
aws glue create-crawler \
  --name raw-orders \
  --role orders-clean-glue \
  --database-name shop_raw \
  --targets '{"S3Targets":[{"Path":"s3://my-company-raw/orders/"}]}' \
  --schema-change-policy UpdateBehavior=LOG,DeleteBehavior=LOG

aws glue start-crawler --name raw-orders
```

`LOG` tells the crawler to record a schema change in the logs and leave the existing table alone.

## A job that can run twice

The most important property of a batch job is that a second run gives the same result. This is called **idempotency**. If the job only appended rows, a retry would double the sales.

The job below reads one day, cleans it, keeps the newest version of each order, and uses `MERGE` into an Apache Iceberg table. Running it again finds the same orders already there and changes nothing that matters.

```python
import sys
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import Window, functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "run_date", "raw_bucket"])
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)

path = f"s3://{args['raw_bucket']}/orders/ingest_date={args['run_date']}/"
schema = """order_id string, customer_id string, order_ts string,
            status string, amount string, updated_at string"""
raw = spark.read.option("header", True).schema(schema).csv(path)

typed = raw.select(
    F.trim("order_id").alias("order_id"),
    F.trim("customer_id").alias("customer_id"),
    F.expr("try_cast(order_ts AS timestamp)").alias("order_ts"),
    F.lower(F.trim("status")).alias("status"),
    F.expr("try_cast(amount AS decimal(12,2))").alias("amount"),
    F.expr("try_cast(updated_at AS timestamp)").alias("updated_at"),
).withColumn("order_date", F.to_date("order_ts"))

is_good = (
    F.col("order_id").isNotNull() & F.col("order_ts").isNotNull()
    & F.col("amount").isNotNull() & F.col("updated_at").isNotNull()
)
typed = typed.withColumn("is_good", is_good).cache()

# Keep rejected rows where a person can look at them.
(typed.where(~F.col("is_good")).drop("is_good")
    .write.mode("overwrite")
    .json(f"s3://{args['raw_bucket']}/rejected/orders/ingest_date={args['run_date']}/"))

newest = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
(typed.where("is_good").drop("is_good")
    .withColumn("rn", F.row_number().over(newest))
    .where("rn = 1").drop("rn")
    .createOrReplaceTempView("incoming"))

spark.sql("""
    MERGE INTO glue_catalog.shop_curated.orders t
    USING incoming s
    ON t.order_id = s.order_id
    WHEN MATCHED AND s.updated_at >= t.updated_at THEN UPDATE SET
        customer_id = s.customer_id, order_ts = s.order_ts, status = s.status,
        amount = s.amount, updated_at = s.updated_at, order_date = s.order_date
    WHEN NOT MATCHED THEN INSERT
        (order_id, customer_id, order_ts, status, amount, updated_at, order_date)
        VALUES (s.order_id, s.customer_id, s.order_ts, s.status,
                s.amount, s.updated_at, s.order_date)
""")
job.commit()
```

Three details carry the weight:

- **`try_cast`** returns NULL for `N/A`. From Glue 6.0, Spark runs in ANSI mode and a plain `cast` of bad text fails the whole job.
- **The condition `s.updated_at >= t.updated_at`** protects you when an old day is processed again: old rows cannot overwrite newer ones.
- **The rejected rows are saved.** Dropping them silently would hide a problem at the source.

Create the target table once. In Athena:

```sql
CREATE TABLE shop_curated.orders (
  order_id string, customer_id string, order_ts timestamp, status string,
  amount decimal(12,2), updated_at timestamp, order_date date)
PARTITIONED BY (month(order_date))
LOCATION 's3://my-company-curated/orders/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet');
```

Then create the job. Iceberg needs one parameter to load the library and one to configure Spark. The odd `--conf` words inside the value are intended: Glue takes a single `--conf` key, so further settings are chained in its value.

```json
{
  "Name": "orders-clean",
  "Role": "orders-clean-glue",
  "GlueVersion": "6.0",
  "WorkerType": "G.1X",
  "NumberOfWorkers": 5,
  "Timeout": 60,
  "MaxRetries": 0,
  "ExecutionProperty": { "MaxConcurrentRuns": 1 },
  "Command": {
    "Name": "glueetl",
    "PythonVersion": "3",
    "ScriptLocation": "s3://my-company-code/glue/orders_clean.py"
  },
  "DefaultArguments": {
    "--raw_bucket": "my-company-raw",
    "--datalake-formats": "iceberg",
    "--scaling-profile": "balanced",
    "--enable-metrics": "true",
    "--conf": "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.glue_catalog.warehouse=s3://my-company-curated/ --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO"
  }
}
```

```bash
aws glue create-job --cli-input-json file://orders-clean.json
aws glue start-job-run --job-name orders-clean --arguments '{"--run_date":"2026-03-01"}'
```

## Versions and workers

**Glue version** decides the Spark and Python versions. At the time of writing, Glue 6.0 (Spark 4.1.1, Python 3.13) is used when you name no version, and 6.1 (Spark 4.1.3, Python 3.14) is the newest. Versions 0.9, 1.0 and 2.0 reached end of life on April 1, 2026. Always set the version yourself.

**Worker type** decides the size of each machine. `G.1X` has 4 vCPUs and 16 GB of memory, and `G.2X` has double. The `R` family has twice the memory for the same CPU, for jobs that run out of memory. With `.GRAVITON` added, the worker runs on AWS's ARM processors.

**Scaling.** On Glue 6.0 and later, `--scaling-profile balanced` starts small and adds workers up to your maximum. The older setting is `--enable-auto-scaling`.

Billing follows the DPU, a unit of 4 vCPUs and 16 GB, and the time used.

## Bookmarks

A **job bookmark** remembers which files a job has already read, so the next run takes only new ones. It works for S3 and JDBC sources read through Glue's own readers, and it saves its state at `job.commit()`.

Bookmarks are convenient but hide the state. In this lesson the date is a parameter instead. Anybody can then see which day a run handled, and rerunning an old day is one command.

## In production

**Quality rules.** Glue Data Quality uses a small language called DQDL. A failing rule can stop the pipeline before bad data is published:

```text
Rules = [
    RowCount > 0,
    IsComplete "order_id",
    IsUnique "order_id",
    ColumnValues "status" in ["paid", "cancelled", "refunded"]
]
```

**Table maintenance.** Many merges leave many small files. The Data Catalog can compact Iceberg tables and expire old snapshots automatically if you enable its table optimizers.

**Networks.** To reach a private database, a job needs a Glue connection in your VPC, and a security group with a self-referencing rule so that workers can talk to each other.

**Finding problems.** Turn on metrics and the Spark UI logs, then follow [Finding problems in the Spark UI](#/05-spark-databricks/08-reading-spark-ui). Set a `Timeout`, so a stuck job cannot run for hours.

> **Interview:** "Glue or EMR?" Glue for scheduled jobs with little operation work. EMR when you need control over the cluster, other engines, or a very large steady load. See [EMR](#/08-aws/08-emr).

## Common mistakes

- **Appending without a key.** Symptom: totals double after a retry. Fix: use `MERGE`, or overwrite exactly one partition.
- **Trusting crawler types.** Symptom: one day a number column becomes a string and queries break. Fix: define the table yourself and set crawlers to log changes only.
- **Upgrading to Glue 6.0 without testing.** Symptom: casts that used to give NULL now fail. Fix: use `try_cast`, and test in development first.
- **New partitions are not visible.** Symptom: yesterday's rows are missing but the files exist. Fix: register partitions, use partition projection, or use Iceberg.
- **Many files of a few kilobytes.** Symptom: the job spends its time listing and opening files. Fix: compact, and ask the source for larger files.

## Practice

```exercise
{"task":"The source sends a new column, coupon_code, from tomorrow. List the changes needed so that old and new files both work.","hint":"The CSV schema is fixed in the script. What does Spark return for a column that is missing in an old file? What about the target table?","solution":"1. Add the column to the Iceberg table: ALTER TABLE shop_curated.orders ADD COLUMNS (coupon_code string);\n2. Add 'coupon_code string' at the END of the CSV schema in the script. Old files have fewer columns, so the value is NULL.\n3. Add it to the select, and to both the UPDATE and INSERT parts of the MERGE.\n4. Run one old day and one new day in development.\nIf the source puts the column in the middle, read by header name instead of by a fixed position.","lang":"text"}
```

```exercise
{"task":"Write DQDL rules for a payments table: payment_id is never empty and is unique, amount is above 0, and there are more than 1000 rows.","hint":"The rule types are IsComplete, IsUnique, ColumnValues and RowCount.","solution":"Rules = [\n    IsComplete \"payment_id\",\n    IsUnique \"payment_id\",\n    ColumnValues \"amount\" > 0,\n    RowCount > 1000\n]","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"You drop an external table from the Data Catalog. What happens to the files in S3?","options":["They are deleted","They move to Glacier","They stay where they are","They become read-only"],"answer":2,"why":"The catalog holds only the description. Managed Iceberg tables behave differently, so check the table type before you drop."},
{"q":"Why does the job use MERGE and not append?","options":["A rerun then does not create duplicates","MERGE is always faster","Append is not supported in Spark","MERGE encrypts the data"],"answer":0,"why":"Idempotency is the reason. MERGE usually costs more than an append, so speed is not the argument."},
{"q":"An amount is the text N/A and the job runs on Glue 6.0. What does a plain CAST do?","options":["Returns 0","Returns NULL silently","Skips the row","Fails the job, because ANSI mode is on"],"answer":3,"why":"Spark 4 enables ANSI mode by default. Earlier Glue versions returned NULL, so upgraded jobs are often surprised."},
{"q":"When is a crawler the best choice?","options":["Always, because it is automatic","To explore data whose structure you do not know","To change the schema in production without review","To move data between buckets"],"answer":1,"why":"Crawlers describe unknown data well. For a pipeline you own, define the schema and keep it in Git."},
{"q":"A job fails with out-of-memory errors in a wide join. Which worker change fits best?","options":["From G.1X to R.1X","From 10 workers to 2","From Python to Scala","From Spark to a crawler"],"answer":0,"why":"R workers have double the memory for the same CPU. First check for skew, which more memory only hides."}
]
```

```cards
[
{"q":"What does the Glue Data Catalog store?","a":"Metadata: databases, tables, columns, partitions and S3 locations. Not the data."},
{"q":"What is idempotency?","a":"Running the same job again gives the same result."},
{"q":"What is a DPU?","a":"Glue's unit of compute: 4 vCPUs and 16 GB of memory."},
{"q":"Which parameter loads Iceberg in a Glue job?","a":"--datalake-formats iceberg, plus the Spark catalog settings in --conf."},
{"q":"What does a job bookmark do?","a":"It remembers which input was already processed. State is saved at job.commit()."},
{"q":"try_cast or cast for dirty text in Spark 4?","a":"try_cast. It returns NULL, while cast raises an error in ANSI mode."},
{"q":"What is DQDL?","a":"Data Quality Definition Language, used for rules in Glue Data Quality."}
]
```

## Sources

- [AWS Glue versions](https://docs.aws.amazon.com/glue/latest/dg/release-notes.html)
- [Migrating AWS Glue for Spark jobs to version 6.0](https://docs.aws.amazon.com/glue/latest/dg/migrating-version-60.html)
- [Using the Iceberg framework in AWS Glue](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-format-iceberg.html)
- [AWS Glue worker types](https://docs.aws.amazon.com/glue/latest/dg/worker-types.html)
- [Tracking processed data using job bookmarks](https://docs.aws.amazon.com/glue/latest/dg/monitor-continuations.html)
- [DQDL reference](https://docs.aws.amazon.com/glue/latest/dg/dqdl.html)
