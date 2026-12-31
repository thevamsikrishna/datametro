---
title: Managed Airflow (formerly Cloud Composer)
level: intermediate
minutes: 40
summary: Schedule, retry and repeat pipelines with Google's managed Airflow, with dates and writes that stay correct on every rerun.
---

## The problem

The shop's nightly report needs four steps: wait for the partner's file, load it, check it, build the revenue table. Today four cron jobs start at 01:00, 01:30, 02:00 and 02:30. Nobody connected them. On Tuesday the file came at 01:50, so the load found nothing, the check passed on empty data, and the report said zero.

You need something that starts step two **because step one succeeded**, not because the clock says so. It must try again after a short failure, and let you repeat last Tuesday by itself.

**Apache Airflow** does this. **Managed Service for Apache Airflow** (formerly Cloud Composer) is Airflow run by Google. If Airflow is new to you, start with [Airflow basics](#/07-orchestration-quality/02-airflow-basics). This lesson is about using it well on Google Cloud.

> **Tip:** The product was renamed, but the command is still `gcloud composer`, and image names still start with `composer-3-`.

## What Google runs for you

You create an **environment**: one complete Airflow installation. A **DAG** is a Python file that lists tasks and their order. DAG means *directed acyclic graph*: arrows that never go in a circle.

```flow
{"title":"Inside an environment","nodes":[
{"id":"git","label":"Git and CI","col":0,"row":0,"detail":"DAG files are reviewed and tested here, then copied to the bucket. Nobody edits files in the bucket by hand."},
{"id":"bkt","label":"Environment bucket","col":1,"row":0,"detail":"Files in `dags/` are copied to Airflow automatically, usually within a few minutes. Files in `data/` are available to tasks. The copy goes one way only: from the bucket."},
{"id":"sch","label":"Scheduler","col":2,"row":0,"detail":"Reads the DAG files, and starts a task when its time has come and the earlier tasks have finished."},
{"id":"wrk","label":"Workers","col":3,"row":0,"detail":"Run the task code. They should start work elsewhere and wait, not process big data themselves."},
{"id":"trg","label":"Triggerer","col":3,"row":1,"detail":"Watches many waiting tasks at the same time with little effort. **Deferrable** tasks move here and free their worker."},
{"id":"db","label":"Metadata database","col":2,"row":1,"detail":"Remembers each run and its state. In Airflow 3, task code cannot read it directly."},
{"id":"bq","label":"BigQuery, Spark, Dataflow","col":4,"row":0,"detail":"Here the heavy work happens."}
],"edges":[["git","bkt","deploy"],["bkt","sch"],["sch","wrk","start task"],["wrk","trg","wait"],["sch","db","state"],["wrk","bq","start job"]]}
```

**Versions.** Generation 3 supports Airflow 2 and Airflow 3. Generation 2 supports only Airflow 2. Generation 1 reached its end of life on September 15, 2026, so an old tutorial that uses it will not work. This lesson uses Generation 3 with Airflow 3.

## The date trap

Every run has a date, and it is easy to get it wrong. The run on December 30 at 05:00 should process the sales of December **29**.

In Airflow 2, a cron schedule gave each run the *period that had just ended*, so `{{ ds }}` was the 29th. In Airflow 3, a plain cron text only means "start at this time", and `{{ ds }}` is the **30th**. The same DAG, moved without a change, reads the wrong day.

If your job works on a period, say so with a timetable:

```python
schedule=CronDataIntervalTimetable("0 5 * * *", timezone="UTC")
```

Now `data_interval_start` is December 29 at 05:00 and `data_interval_end` is December 30 at 05:00. The template `{{ data_interval_start | ds }}` gives `2026-12-29`.

## Worked example: the nightly report

The file arrives at `gs://my-company-raw/orders/ingest_date=2026-12-29/`, with a small `_SUCCESS` file as the last one.

```python
from datetime import datetime, timedelta

from airflow.sdk import DAG, CronDataIntervalTimetable
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCheckOperator, BigQueryInsertJobOperator)
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor

PROJECT, REGION = "shop-prod", "us-central1"
DAY = "{{ data_interval_start | ds }}"                # 2026-12-29
DAY_NODASH = "{{ data_interval_start | ds_nodash }}"  # 20261229

with DAG(
    dag_id="daily_revenue",
    schedule=CronDataIntervalTimetable("0 5 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5),
                  "retry_exponential_backoff": True,
                  "execution_timeout": timedelta(hours=1)},
) as dag:

    wait = GCSObjectExistenceSensor(
        task_id="wait_for_file", bucket="my-company-raw",
        object=f"orders/ingest_date={DAY}/_SUCCESS",
        timeout=3 * 60 * 60, deferrable=True)

    load = BigQueryInsertJobOperator(
        task_id="load_day", project_id=PROJECT, location=REGION, deferrable=True,
        configuration={"load": {
            "sourceUris": [f"gs://my-company-raw/orders/ingest_date={DAY}/*.parquet"],
            "sourceFormat": "PARQUET",
            "destinationTable": {"projectId": PROJECT, "datasetId": "raw",
                                 "tableId": f"orders${DAY_NODASH}"},
            "writeDisposition": "WRITE_TRUNCATE"}})       # this partition only

    check = BigQueryCheckOperator(
        task_id="check_day", use_legacy_sql=False, location=REGION, deferrable=True,
        sql=f"""SELECT COUNT(*) > 0, COUNTIF(amount IS NULL) = 0,
                       COUNT(*) = COUNT(DISTINCT order_id)
                FROM `{PROJECT}.raw.orders` WHERE order_date = '{DAY}'""")

    publish = BigQueryInsertJobOperator(
        task_id="publish_day", project_id=PROJECT, location=REGION, deferrable=True,
        configuration={"query": {
            "query": f"""SELECT order_date, store_id, SUM(amount) AS revenue
                         FROM `{PROJECT}.raw.orders` WHERE order_date = '{DAY}'
                         GROUP BY order_date, store_id""",
            "useLegacySql": False,
            "destinationTable": {"projectId": PROJECT, "datasetId": "mart",
                                 "tableId": f"daily_revenue${DAY_NODASH}"},
            "writeDisposition": "WRITE_TRUNCATE"}})

    wait >> load >> check >> publish
```

Both tables exist already and are partitioned by `order_date`. This DAG was checked against the documentation but not run for this lesson.

What makes it safe:

- **One partition is replaced.** `tableId` ends in `$20261229`. A tempting shortcut is `CREATE OR REPLACE TABLE ... WHERE order_date = '...'`. It works on the first night, and it deletes all history on the second.
- **The check stands in the middle.** `BigQueryCheckOperator` fails if any value in the first row is false. Bad data never reaches the report.
- **Waiting is cheap.** With `deferrable=True` the task hands its waiting to the triggerer. Without it, three hours of waiting would block a worker slot for three hours.
- **Nothing runs while the file is read.** The scheduler reads DAG files again and again. A query or an API call at the top level of the file would run every time.

Try how tasks, failures and retries behave:

```sim
{"name":"dag"}
```

## Create it and deploy

```bash
gcloud composer environments create shop-airflow \
  --project=shop-prod --location=us-central1 \
  --image-version=composer-3-airflow-3 \
  --environment-size=small \
  --service-account=airflow-env@shop-prod.iam.gserviceaccount.com

gcloud composer environments storage dags import \
  --environment=shop-airflow --location=us-central1 --source=daily_revenue.py
```

The service account needs `roles/composer.worker` and whatever the tasks touch. Tasks run as this account by default. So for Spark and Dataflow jobs, give each job its own account, and let Airflow only start them.

```steps
{"title":"Repeat last Tuesday","steps":[
{"title":"Find the cause first","text":"Open the failed task in the Airflow page and read its log. A rerun does not repair a wrong file."},
{"title":"One run","text":"In the Airflow page, **clear** the failed task and the tasks after it. They run again with the same data interval, so with the same day."},
{"title":"Many days","text":"Use a backfill. It creates a run for each day in the range.","code":"gcloud composer environments run shop-airflow --location=us-central1 \\\n  backfill create -- --dag-id daily_revenue \\\n  --from-date 2026-12-01 --to-date 2026-12-07"},
{"title":"Compare","text":"Check the totals before and after. Because each run replaces its own partition, the other days are untouched."}
]}
```

## In production

**Do you need it?** An environment runs all day and is billed all day, even for one DAG. For three steps in a line, use [Workflows](#/10-gcp/10-datastream-cloud-run). For SQL models only, use [Dataform](#/10-gcp/11-dataform-governance). Airflow pays off with many pipelines, many dependencies and backfills.

**Test before deployment.** In CI, import every DAG file and fail on errors. Keep a small development environment with the same image version.

**Secrets.** Store passwords in Secret Manager, never in a DAG file. Read them inside a task, not at the top level.

**Alert on lateness.** A run that never started sends no failure message. Alert when the *table* is not fresh at 07:00. SLAs from Airflow 2 no longer exist; Airflow 3 has Deadline Alerts.

**Upgrade on purpose.** Moving from Airflow 2 to 3 changes imports, date meaning and removed features such as SubDAGs. Create a new environment, move DAGs in groups, and compare results.

> **Interview:** "What makes a DAG safe to rerun?" Each run gets its day from the data interval, never from the current time, and it replaces exactly the data of that day.

## Common mistakes

- **Using "today" in the code.** Symptom: a rerun of last week processes today. Fix: take the date from the data interval.
- **Heavy work on the workers.** Symptom: tasks are killed without a clear error, often from lack of memory. Fix: let BigQuery or Spark do the work.
- **Copying Airflow 2 code.** Symptom: import errors, or data shifted by one day. Fix: use `airflow.sdk` and an explicit timetable.
- **Sensors that hold a worker.** Symptom: many tasks are queued and nothing runs. Fix: `deferrable=True` and a timeout.
- **`catchup=True` by accident.** Symptom: hundreds of runs start after a deployment. Fix: keep it `False`, and use backfill when you want the past.

## Practice

```exercise
{"task":"The marketing team also needs the revenue table. Add a task refresh_segments that runs after publish_day, calls the stored procedure mart.refresh_segments with the day as its argument, may be repeated twice, and must not run longer than 20 minutes. What must be true of the procedure itself?","hint":"BigQueryInsertJobOperator can run any SQL statement, also CALL. Task arguments win over default_args.","solution":"segments = BigQueryInsertJobOperator(\n    task_id=\"refresh_segments\", project_id=PROJECT, location=REGION, deferrable=True,\n    retries=2, execution_timeout=timedelta(minutes=20),\n    configuration={\"query\": {\n        \"query\": f\"CALL `{PROJECT}.mart.refresh_segments`(DATE '{DAY}')\",\n        \"useLegacySql\": False}})\n\npublish >> segments\n\n# The procedure must be safe to repeat for one day:\n# it replaces or merges that day's rows, and never just inserts.","lang":"python"}
```

## Check yourself

```quiz
[
{"q":"In Airflow 3, a DAG with schedule=\"0 5 * * *\" runs on 30 December. What is `{{ ds }}`?","options":["2026-12-29","2026-12-30","The date of the deployment","It is empty"],"answer":1,"why":"A plain cron text now means only the trigger time. For the day before, use CronDataIntervalTimetable and data_interval_start."},
{"q":"A task runs `CREATE OR REPLACE TABLE daily AS SELECT ... WHERE day = X` each night. What is in the table after a week?","options":["Seven days","Seven days with duplicates","Nothing","Only the last day"],"answer":3,"why":"The whole table is replaced each night. Replace one partition instead."},
{"q":"What does `deferrable=True` change for a sensor?","options":["The wait moves to the triggerer and frees the worker","The sensor is skipped","The file is checked only once","The DAG runs without a scheduler"],"answer":0,"why":"One triggerer can watch many waits. The timeout still applies."},
{"q":"Where should a join over 500 GB run?","options":["In a Python task with pandas","In the scheduler","In BigQuery, started by a task","In the environment bucket"],"answer":2,"why":"Airflow decides what runs and when. The heavy work belongs in a system made for it."},
{"q":"You have one pipeline with three API calls in a row, once a day. What fits best?","options":["A large Airflow environment","Workflows with Cloud Scheduler","A Spark cluster","Dataflow streaming"],"answer":1,"why":"Workflows is serverless and has no idle cost. An Airflow environment is billed all day."}
]
```

```cards
[
{"q":"New name of Cloud Composer?","a":"Managed Service for Apache Airflow. The CLI is still gcloud composer."},
{"q":"How do you deploy a DAG?","a":"Copy the file to dags/ in the environment's bucket, from CI."},
{"q":"What is a data interval?","a":"The period that one run is responsible for."},
{"q":"Which template gives yesterday's date in this lesson?","a":"data_interval_start | ds, with a CronDataIntervalTimetable."},
{"q":"What does the triggerer do?","a":"It watches many waiting tasks, so that workers stay free."},
{"q":"How do you make a daily write repeatable?","a":"Replace only that day's partition, or merge on a key."},
{"q":"Why no queries at the top level of a DAG file?","a":"The file is read again and again, so they would run each time."}
]
```

## Sources

- [Managed Airflow overview](https://docs.cloud.google.com/composer/docs/composer-3/composer-overview)
- [Managed Airflow versions](https://docs.cloud.google.com/composer/docs/composer-versions)
- [Create environments](https://docs.cloud.google.com/composer/docs/composer-3/create-environments)
- [Airflow timetables](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html)
- [Airflow backfill](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html)
- [Google BigQuery operators for Airflow](https://airflow.apache.org/docs/apache-airflow-providers-google/stable/operators/cloud/bigquery.html)
