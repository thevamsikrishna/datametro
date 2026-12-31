---
title: MWAA and DMS
level: intermediate
minutes: 45
summary: Copy a live database into S3 with DMS, apply its changes to a table, and run the flow from an Airflow DAG on MWAA.
---

## The problem

Orders live in PostgreSQL, the database behind the shop. Analysts want them in the data lake. The first attempt was a nightly `SELECT * FROM orders`. It has three faults:

- It slows down the shop while it runs.
- It gets heavier each month.
- It never sees **deleted** rows, and it misses values that changed twice in one day.

The second attempt filters on `updated_at`. It is lighter but still misses deletes, and it trusts every application to set the column.

A database already writes every change into its own log, so that it can recover after a crash. Reading that log is called **change data capture** (CDC). It is light for the source, and it sees inserts, updates and deletes. **AWS DMS** (Database Migration Service) does this for you.

Once data flows, someone must run the steps after it in order. If your team thinks in Airflow, **Amazon MWAA** (Managed Workflows for Apache Airflow) gives you Airflow without running the servers.

## DMS in three parts

- **Source endpoint**: how to connect to PostgreSQL.
- **Target endpoint**: where to write, here S3.
- **Task** (a *replication* in DMS Serverless): which tables, and in what way.

There are three types: **full load** (copy what is there), **CDC only** (follow changes), and **full load and CDC** (copy, then follow). The third is the usual choice.

```flow
{"title":"From PostgreSQL to a current table","nodes":[
{"id":"pg","label":"PostgreSQL","col":0,"row":0,"detail":"Must have logical replication turned on. DMS reads changes through a **replication slot**, a bookmark in the database log."},
{"id":"dms","label":"DMS","col":1,"row":0,"detail":"Copies all rows once, then writes changes continuously. Runs on a replication instance or as DMS Serverless."},
{"id":"raw","label":"Change files in S3","col":2,"row":0,"detail":"Parquet files. The column `Op` says I (insert), U (update) or D (delete). They are a history, not a current table."},
{"id":"merge","label":"MERGE","col":3,"row":0,"detail":"Keeps the last change for each key and applies it."},
{"id":"cur","label":"Current orders table","col":4,"row":0,"detail":"An Iceberg table that looks like the source at the last run."},
{"id":"af","label":"Airflow on MWAA","col":3,"row":1,"detail":"Starts the merge on a schedule, retries it, checks the result and sends alerts. It does not process the data."}
],"edges":[["pg","dms","log"],["dms","raw"],["raw","merge"],["merge","cur"],["af","merge","runs"]]}
```

## Setting up the replication

For PostgreSQL on RDS or Aurora, set `rds.logical_replication` to 1 in the parameter group and restart the database. Create a separate database user for DMS.

The **table mapping** says what to copy. The second rule adds a column with the order of changes, because one transaction can change the same row twice:

```json
{
  "rules": [
    {
      "rule-type": "selection",
      "rule-id": "1",
      "rule-name": "orders-only",
      "object-locator": { "schema-name": "public", "table-name": "orders" },
      "rule-action": "include"
    },
    {
      "rule-type": "transformation",
      "rule-id": "2",
      "rule-name": "add-change-sequence",
      "rule-target": "column",
      "object-locator": { "schema-name": "public", "table-name": "orders" },
      "rule-action": "add-column",
      "value": "change_seq",
      "expression": "$AR_H_CHANGE_SEQ",
      "data-type": { "type": "string", "length": 50 }
    }
  ]
}
```

The target endpoint writes Parquet, one folder per day, with the commit time in its own column:

```bash
aws dms create-endpoint \
  --endpoint-identifier lake-raw \
  --endpoint-type target \
  --engine-name s3 \
  --s3-settings '{
    "ServiceAccessRoleArn": "arn:aws:iam::123456789012:role/dms-write-raw",
    "BucketName": "my-company-raw",
    "BucketFolder": "cdc",
    "DataFormat": "parquet",
    "TimestampColumnName": "commit_ts",
    "IncludeOpForFullLoad": true,
    "DatePartitionEnabled": true,
    "CdcMaxBatchInterval": 300
  }'

aws dms create-replication-task \
  --replication-task-identifier orders-to-lake \
  --source-endpoint-arn arn:aws:dms:us-east-1:123456789012:endpoint:SOURCE \
  --target-endpoint-arn arn:aws:dms:us-east-1:123456789012:endpoint:TARGET \
  --replication-instance-arn arn:aws:dms:us-east-1:123456789012:rep:INSTANCE \
  --migration-type full-load-and-cdc \
  --table-mappings file://mappings.json
```

Changes land under paths such as `cdc/public/orders/2026/03/01/`. Load the full copy into the target table once. After that, only the daily change folders matter.

## Applying the changes

The files hold every change. Suppose order `A7` was created, paid and then deleted in the same hour. You need only the last one. Keep the newest change per key, then merge. Here `shop_raw.orders_cdc` is a catalog table over the change folders, with a partition column `dt` such as `2026/03/01`.

```sql
MERGE INTO shop_curated.orders_current t
USING (
  SELECT * FROM (
    SELECT c.*,
           row_number() OVER (
             PARTITION BY order_id
             ORDER BY commit_ts DESC, change_seq DESC) AS rn
    FROM shop_raw.orders_cdc c
    WHERE dt BETWEEN '2026/02/28' AND '2026/03/01'
  ) ranked
  WHERE rn = 1
) s
ON t.order_id = s.order_id
WHEN MATCHED AND s.op = 'D' AND s.commit_ts >= t.commit_ts THEN DELETE
WHEN MATCHED AND s.commit_ts >= t.commit_ts THEN UPDATE SET
  status = s.status, amount = s.amount, commit_ts = s.commit_ts
WHEN NOT MATCHED AND s.op <> 'D' THEN
  INSERT (order_id, status, amount, commit_ts)
  VALUES (s.order_id, s.status, s.amount, s.commit_ts);
```

The query reads two days on purpose, so that nothing is missed around midnight. Reading a change twice does no harm here. The comparison of `commit_ts` stops an old change from replacing a newer one.

One gap remains: if you replay old days after a delete, the old insert brings the row back. For full safety, mark rows as deleted with a column (*soft delete*) and do not remove them. More in [Incremental loads and CDC](#/04-modeling-warehousing/09-incremental-loads-cdc).

## MWAA: Airflow without the servers

You put DAG files into an S3 bucket. MWAA runs the scheduler, the web page and the workers, and adds workers when tasks queue up. If Airflow is new to you, start with [Airflow basics](#/07-orchestration-quality/02-airflow-basics).

This DAG for Airflow 3 waits for the change files, merges them and checks the result. `sql/merge_orders.sql` holds the statement above, with the two dates written as templates.

```python
from datetime import datetime, timedelta

from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.sdk import DAG

ATHENA = {
    "database": "shop_curated",
    "workgroup": "pipelines",
    "output_location": "s3://my-company-athena-results/pipelines/",
}

with DAG(
    dag_id="orders_cdc_merge",
    schedule="30 * * * *",
    start_date=datetime(2026, 3, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
) as dag:
    files = S3KeySensor(
        task_id="wait_for_changes",
        bucket_name="my-company-raw",
        bucket_key="cdc/public/orders/{{ ds.replace('-', '/') }}/*.parquet",
        wildcard_match=True,
        timeout=60 * 50,
        mode="reschedule",
    )

    merge = AthenaOperator(
        task_id="merge_changes",
        query="sql/merge_orders.sql",
        **ATHENA,
    )

    no_duplicates = AthenaOperator(
        task_id="no_duplicates",
        query="""
            SELECT 1 / (CASE WHEN count(*) = count(DISTINCT order_id)
                             THEN 1 ELSE 0 END) AS ok
            FROM shop_curated.orders_current
        """,
        **ATHENA,
    )

    files >> merge >> no_duplicates
```

Two ideas to remember. `max_active_runs=1` stops two merges from touching the table at the same time. And the check divides by zero on purpose when it finds duplicates, so the task goes red.

> **Warning:** In Airflow 3, a cron schedule by default sets `ds` to the day the run **starts**. In Airflow 2 it was the start of the previous interval. When you move a daily DAG, check every use of `{{ ds }}`, or the job may read the wrong day.

Deploying is a file copy:

```bash
aws s3 sync dags/ s3://my-company-airflow/dags/ --delete
```

## MWAA or something else?

| | Step Functions | MWAA | MWAA Serverless |
| --- | --- | --- | --- |
| Definition | ASL (JSON) | Python DAGs | YAML workflows |
| Cost while idle | None | Yes, the environment always runs | None |
| Strong at | AWS services, events | Backfills, many operators, Python logic | AWS-focused workflows without an environment |

At the time of writing MWAA supports Airflow 2.7.2 up to 3.3.1. It allows upgrades between minor versions, but not from 2.x to 3.x in place: you create a new environment and move the DAGs.

## In production

**Watch the replication slot.** PostgreSQL keeps its log until DMS has read it. If a task stops for days, the log can fill the source disk and stop the shop. Alarm on the slot's size and on free storage. Drop slots that are no longer used.

**Watch latency.** `CDCLatencySource` and `CDCLatencyTarget` in CloudWatch show whether reading or writing is behind.

**Engine versions.** DMS versions expire. 3.5.4 reaches its end of life on March 31, 2027, and AWS names 3.6.1 as the version to move to.

**Schema changes.** Many column changes are passed on, but your merge does not know the new column. Alert on them, and agree on a process with the application team.

**Keep Airflow light.** Workers should start jobs in Athena, Glue or EMR and wait. Do not process large data with pandas on a worker. Use deferrable operators or `mode="reschedule"` for long waits, so that waiting tasks do not hold a worker slot.

**Consider zero-ETL first.** If the target is Redshift and the source is supported, there may be no pipeline to build at all.

## Common mistakes

- **Using change files as a table.** Symptom: orders appear three times. Fix: deduplicate and merge into a current table.
- **Primary key missing at the source.** Symptom: updates and deletes are not replicated correctly. Fix: add a key, or read the DMS notes for your source.
- **Heavy code at the top of a DAG file.** Symptom: the scheduler is slow and DAGs appear late. Fix: move queries and API calls into tasks; the file is parsed again and again.
- **A stopped task that everyone forgot.** Symptom: the source database disk fills up. Fix: alarm on DMS task state and slot size.
- **Changing `requirements.txt` directly in production.** Symptom: the environment breaks after an update. Fix: pin versions with the Airflow constraints file and test in a separate environment.

## Practice

```exercise
{"task":"Change files hold these rows for order A7 (op, status, commit time):\nI, new, 10:00\nU, paid, 10:05\nD, paid, 10:20\nThe target table is empty. What is in the target after the MERGE above, and why?","hint":"Which row has rn = 1? Which WHEN clause fits?","solution":"Nothing is inserted.\nThe newest change is D at 10:20, so it is the only row left after deduplication.\nA7 is not in the target, and WHEN NOT MATCHED needs op <> 'D', so the row is ignored.\nThat is right: the order no longer exists at the source.","lang":"text"}
```

```exercise
{"task":"Rewrite the WHEN clauses of the MERGE as a soft delete. The target has a column is_deleted boolean.","hint":"Use an UPDATE for both cases. A new row can also arrive as already deleted.","solution":"WHEN MATCHED AND s.commit_ts >= t.commit_ts THEN UPDATE SET\n  status = s.status, amount = s.amount, commit_ts = s.commit_ts,\n  is_deleted = (s.op = 'D')\nWHEN NOT MATCHED THEN\n  INSERT (order_id, status, amount, commit_ts, is_deleted)\n  VALUES (s.order_id, s.status, s.amount, s.commit_ts, s.op = 'D')\n\n-- Readers use a view with WHERE NOT is_deleted.\n-- A replay of old files can no longer bring a deleted order back,\n-- because the row and its newer commit_ts are still there.","lang":"sql"}
```

## Check yourself

```quiz
[
{"q":"Why does CDC see deletes while a query on updated_at does not?","options":["CDC scans the table more often","CDC reads the database log, where deletes are recorded","Deletes set updated_at to zero","DMS keeps a copy of each table in memory"],"answer":1,"why":"A deleted row is gone from the table, so no query finds it. The log still records the delete."},
{"q":"What does an unused replication slot do in PostgreSQL?","options":["Makes the database keep its log, which can fill the disk","Nothing","Speeds up reads","Deletes old rows"],"answer":0,"why":"The database keeps the log until the slot's reader confirms it. This can stop the source system."},
{"q":"What should an Airflow worker do with a 200 GB transformation?","options":["Run it in pandas","Split it into 200 tasks on the same worker","Copy it to its own disk first","Start a job in Glue, EMR or Athena and wait"],"answer":3,"why":"Airflow is an orchestrator. Heavy data work belongs in an engine built for it."},
{"q":"You move a daily DAG from Airflow 2 to 3. What must you check?","options":["That S3 is still supported","The colour of the tasks","The meaning of ds for cron schedules","The number of buckets"],"answer":2,"why":"By default ds is now the run's own day and not the start of the previous interval, so jobs may read the wrong date."},
{"q":"Can you upgrade an MWAA environment from 2.10 to 3.0 in place?","options":["Yes, with one click","No, create a new environment and move the DAGs","Only at night","Only for small environments"],"answer":1,"why":"MWAA supports in-place changes between minor versions, not between major ones."}
]
```

```cards
[
{"q":"What is CDC?","a":"Change data capture: reading inserts, updates and deletes from a database log."},
{"q":"What do I, U and D mean in DMS files?","a":"Insert, update and delete."},
{"q":"The usual DMS migration type for a data lake?","a":"Full load and CDC: copy everything once, then follow the changes."},
{"q":"Where do DAG files live in MWAA?","a":"In an S3 bucket that the environment reads."},
{"q":"Main difference of MWAA Serverless?","a":"Workflows are defined in YAML, and you pay only while they run. There is no environment to size."},
{"q":"Why add $AR_H_CHANGE_SEQ to CDC rows?","a":"It gives the order of changes when several have the same commit time."}
]
```

## Sources

- [Using Amazon S3 as a target for AWS DMS](https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Target.S3.html)
- [Using PostgreSQL as a source for AWS DMS](https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Source.PostgreSQL.html)
- [AWS DMS release notes](https://docs.aws.amazon.com/dms/latest/userguide/CHAP_ReleaseNotes.html)
- [Apache Airflow versions on Amazon MWAA](https://docs.aws.amazon.com/mwaa/latest/userguide/airflow-versions.html)
- [What is Amazon MWAA Serverless?](https://docs.aws.amazon.com/mwaa/latest/mwaa-serverless-userguide/what-is-mwaa-serverless.html)
- [Upgrading to Airflow 3](https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html)
