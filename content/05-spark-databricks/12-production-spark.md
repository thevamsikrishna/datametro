---
title: Spark jobs in production
level: pro
minutes: 55
summary: Turn a working notebook into a Spark job that is tested, deployed from Git, safe to run again, watched and affordable.
---

## The problem

You have a notebook that builds the daily sales table. It is correct. You schedule it and go on holiday.

- Day 2: the source file is late. The job runs on nothing and overwrites the table with zero rows. All green.
- Day 4: a machine is lost at 80%. The scheduler retries. Half of the orders are in the table twice.
- Day 6: a colleague fixes a typo in the notebook at 11:00. The 12:00 run fails. There is no old version to go back to.
- Day 9: finance asks to recalculate 14 days, because a tax rate was wrong. The date in the code is `current_date()`.

Not one of these is a Spark problem. The transformation was fine every time. A production job is the transformation **plus** everything that makes it boring to run. This lesson is about the plus.

## A shape that works

```flow
{"title":"A production Spark job","nodes":[{"id":"git","label":"Git repository","col":0,"row":0,"detail":"Code, tests and job settings together. Nothing is changed by hand in production."},{"id":"ci","label":"CI: test and build","col":1,"row":0,"detail":"Runs tests on small data for each pull request, then builds a versioned package."},{"id":"dep","label":"Deploy","col":2,"row":0,"detail":"The same package goes to test and then to production, with different settings."},{"id":"sch","label":"Scheduler","col":0,"row":1,"detail":"Starts the job with a **date as parameter**, handles retries and dependencies."},{"id":"chk","label":"Check input","col":1,"row":1,"detail":"Has the file arrived? Is the size normal? Stop early with a clear message if not."},{"id":"trn","label":"Transform","col":2,"row":1,"detail":"Pure functions: DataFrame in, DataFrame out."},{"id":"val","label":"Check output","col":3,"row":1,"detail":"Rows, unique keys, NULLs, totals. Bad results must not reach readers."},{"id":"pub","label":"Publish the day","col":4,"row":1,"detail":"Replace exactly one slice in one commit. Running it again gives the same result."},{"id":"mon","label":"Metrics and alerts","col":4,"row":2,"detail":"Run time, rows, cost, freshness. Alert somebody who can act."}],"edges":[["git","ci",""],["ci","dep",""],["dep","sch","new version"],["sch","chk","run for a date"],["chk","trn",""],["trn","val",""],["val","pub",""],["pub","mon",""]]}
```

## The code: one job, four parts

```python
# src/shop/daily_sales.py
import argparse, logging
from pyspark.sql import DataFrame, SparkSession, functions as F

log = logging.getLogger("daily_sales")

def daily_sales(orders: DataFrame) -> DataFrame:
    """One row per day and country, paid orders only."""
    return (
        orders.filter("status = 'PAID'")
        .groupBy(F.to_date("order_ts").alias("day"), "country")
        .agg(F.sum("amount").alias("sales"), F.count(F.lit(1)).alias("orders"))
    )

def check(result: DataFrame, day: str) -> None:
    s = result.agg(
        F.count(F.lit(1)).alias("n"),
        F.count_if(F.col("country").isNull()).alias("null_country"),
        F.count_if(F.col("sales") < 0).alias("negative"),
    ).first()
    log.info("day=%s rows=%s null_country=%s negative=%s", day, s.n, s.null_country, s.negative)
    if s.n == 0 or s.null_country or s.negative:
        raise ValueError(f"Quality check failed for {day}: {s.asDict()}")

def run(spark: SparkSession, day: str, source: str, target: str) -> None:
    orders = spark.table(source).filter(
        f"order_ts >= DATE'{day}' AND order_ts < date_add(DATE'{day}', 1)")
    result = daily_sales(orders).cache()
    check(result, day)
    (result.write.format("delta").mode("overwrite")
        .option("replaceWhere", f"day = '{day}'")
        .saveAsTable(target))

def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--day", required=True)
    p.add_argument("--source", required=True)
    p.add_argument("--target", required=True)
    a = p.parse_args()
    logging.basicConfig(level=logging.INFO)
    run(SparkSession.builder.getOrCreate(), a.day, a.source, a.target)

if __name__ == "__main__":
    main()
```

What each choice protects you from:

- **The date is a parameter.** Recalculating 14 days is a loop over dates, not a code change. This is called a **backfill**.
- **The check comes before the write.** Zero rows stop the job, and yesterday's good table stays.
- **`replaceWhere` replaces one day.** A retry gives the same table, not doubled rows. The job is **idempotent**.
- **`daily_sales` does no reading or writing.** So it can be tested in seconds.
- **`cache()` is used on purpose**: the small result is needed twice, for the check and for the write. On Databricks serverless compute, caching works only with a preview feature; there, write to a staging table and check that.

## Testing

Test the logic on tiny tables, on your laptop or in CI. PySpark has a helper to compare DataFrames:

```python
# tests/test_daily_sales.py
from datetime import date
from decimal import Decimal
import pytest
from pyspark.sql import SparkSession
from pyspark.testing.utils import assertDataFrameEqual
from shop.daily_sales import daily_sales

@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield s
    s.stop()

def test_only_paid_orders_count(spark):
    orders = spark.sql("""
        SELECT * FROM VALUES
          ('PAID',      TIMESTAMP'2026-03-01 10:00:00', 'IN', CAST(100 AS DECIMAL(12,2))),
          ('PAID',      TIMESTAMP'2026-03-01 23:59:59', 'IN', CAST( 50 AS DECIMAL(12,2))),
          ('CANCELLED', TIMESTAMP'2026-03-01 11:00:00', 'IN', CAST(999 AS DECIMAL(12,2)))
        AS t(status, order_ts, country, amount)""")
    expected = spark.createDataFrame(
        [(date(2026, 3, 1), "IN", Decimal("150.00"), 2)],
        "day DATE, country STRING, sales DECIMAL(22,2), orders BIGINT")
    assertDataFrameEqual(daily_sales(orders), expected)
```

Two shuffle partitions in place of 200 make local tests much faster. The fixed time zone matters too: without it, the 23:59:59 order can fall on another day on your colleague's laptop.

Three levels are enough for most teams: unit tests for logic, one run on a realistic sample before release, and data checks in every production run.

## Submitting and deploying

With open-source Spark, `spark-submit` starts a job:

```bash
spark-submit \
  --master k8s://https://my-cluster:6443 \
  --deploy-mode cluster \
  --name daily-sales-2026-03-01 \
  --conf spark.kubernetes.container.image=registry.example.com/shop-spark:1.8.0 \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark \
  --conf spark.executor.instances=10 \
  --conf spark.executor.cores=4 \
  --conf spark.executor.memory=14g \
  --conf spark.executor.memoryOverhead=2g \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=s3a://my-company-spark-logs/ \
  local:///app/daily_sales.py --day 2026-03-01 --source prod.sales.orders --target prod.sales.daily_sales
```

The container image must already hold your code, Delta Lake and its settings. Settings can come from three places. Those set in the code win over `spark-submit`, and those win over `spark-defaults.conf`. So keep memory and cores **out** of the code: some of them are ignored there, and nobody can change them without a release.

On Databricks, the job itself is a file. **Declarative Automation Bundles** (called Databricks Asset Bundles before) keep it in Git beside the code:

```yaml
# databricks.yml
bundle:
  name: shop_sales

variables:
  catalog:
    default: dev

resources:
  jobs:
    daily_sales:
      name: daily_sales
      max_concurrent_runs: 1
      schedule:
        quartz_cron_expression: "0 0 5 * * ?"
        timezone_id: UTC
      email_notifications:
        on_failure: [data-oncall@example.com]
      parameters:
        - name: day
          default: "{{job.trigger.time.iso_date}}"
      tasks:
        - task_key: build
          max_retries: 1
          min_retry_interval_millis: 300000
          timeout_seconds: 7200
          environment_key: main
          python_wheel_task:
            package_name: shop
            entry_point: daily_sales
            parameters:
              - "--day={{job.parameters.day}}"
              - "--source=${var.catalog}.sales.orders"
              - "--target=${var.catalog}.sales.daily_sales"
      environments:
        - environment_key: main
          spec:
            environment_version: "5"
            dependencies: [./dist/*.whl]

targets:
  dev:
    mode: development
    default: true
  prod:
    mode: production
    git:
      branch: main
    variables:
      catalog: prod
    run_as:
      service_principal_name: "00000000-0000-0000-0000-000000000000"
```

```bash
databricks bundle validate -t prod
databricks bundle deploy -t prod
databricks bundle run daily_sales -t prod
```

In development mode schedules are paused and names get your user name as a prefix, so two developers do not disturb each other. To go back, deploy the previous commit.

```steps
{"title":"A release, from change to production","steps":[{"title":"Branch","text":"You change the logic and a test in the same pull request."},{"title":"CI","text":"Tests run on local Spark. The package is built and the bundle is validated."},{"title":"Dev run","text":"The branch is deployed to the dev target and run for one real day. You compare the result with production for the same day."},{"title":"Review","text":"A colleague reads the change, and the row counts before and after."},{"title":"Deploy","text":"After the merge, CI deploys to prod as a service principal. No person deploys by hand."},{"title":"First run","text":"Someone watches the first scheduled run: time, rows, spill. If it is wrong, deploy the previous version and backfill."}]}
```

## Retries: help or harm?

Retry problems that pass: a lost machine, a busy service, a short network fault. Do not retry problems that stay: bad data, a missing column, a failed quality check. Three retries of a two-hour job that must fail are six wasted hours. A simple rule is one retry in the scheduler, and an input check that fails within a minute.

Two layers of retry exist. Spark repeats a failed **task**, 4 attempts by default. The scheduler repeats the whole **job**. The second is safe only if the job is idempotent. In Databricks you can also **repair** a run: only the failed tasks and those after them run again.

## In production

**Watch these**, with a person responsible for each alert:

- **Freshness**: when was the table last updated? This catches the job that did not start, which no job failure alert can see.
- **Volume**: rows today against the same weekday before.
- **Duration, spill, maximum task time**: slow growth warns you weeks ahead.
- **Cost per run**: from the platform's billing or system tables.

**Spend less without risk:**

- Read less: partition filters, needed columns, only new data.
- Use job clusters that stop, and let them scale down.
- Use spot or preemptible machines for executors, with a normal machine for the driver.
- Compact small files; every reader benefits.
- Ask whether an hourly job needs to be hourly.

**Write a runbook**, one page: what the table is for, who uses it, how to run one date again, the three known failures and what to do. The person reading it at 3 a.m. may be you.

> **Interview:** "How do you make a Spark job production ready?" Walk through: parameters, idempotent write, input and output checks, tests, deployment from Git, retries, monitoring, runbook. Give one failure for each that it prevents.

## Common mistakes

- **`current_date()` in the logic.** Symptom: a rerun of last Tuesday calculates today. Fix: pass the date in.
- **Append with retries.** Symptom: duplicates after a failure. Fix: `replaceWhere`, dynamic partition overwrite, or MERGE.
- **Checks after the write.** Symptom: the alert fires, but the dashboard already shows wrong numbers. Fix: check first, then publish.
- **Two runs at the same time.** Symptom: concurrent modification errors, or one run undoes the other. Fix: limit the job to one run at a time, or give each run its own slice.
- **Unpinned versions.** Symptom: a job breaks with no code change. Fix: fix the versions of the runtime and libraries, and upgrade on purpose.
- **Secrets as parameters.** Symptom: passwords in logs and in the Spark UI. Fix: a secret manager and the machine's own identity.

## Practice

```exercise
{"task":"Review this job and list at least five production problems, each with a fix: `df = spark.read.json('s3://my-company-raw/orders/')`, `df = df.filter(df.order_ts >= current_date())`, `print(df.count())`, `df.coalesce(1).write.mode('append').parquet('s3://my-company-curated/orders/')`.","hint":"Think of: schema, how much is read, date, extra actions, file writing, retries, empty input, checks.","solution":"1. No schema: Spark reads all JSON once more to guess it, and types can change. Give a schema.\n2. It reads the full history every day. Read only the folder of that day.\n3. current_date() in the logic: no backfill possible, and orders after the run or late orders are missed. Pass --day.\n4. count() runs the whole read a second time. Use observe, or remove it.\n5. coalesce(1) pushes the work into one task. Use repartition with a sensible number.\n6. append is not safe to retry: duplicates. Replace the day's slice.\n7. No check for empty or bad data before writing.\n8. Plain Parquet: a crash can leave half-written results. Use a table format with commits.","lang":"text"}
```

```exercise
{"task":"Finance wants 1 to 14 March recalculated with the new tax rate. Write a small driver that uses `run(spark, day, source, target)` for each day, goes on when one day fails, and reports failures at the end. Why is it safe to start it twice?","hint":"Collect failures in a list. Raise at the end so that the scheduler sees the failure.","solution":"from datetime import date, timedelta\n\nstart, end = date(2026, 3, 1), date(2026, 3, 14)\nfailed = []\nd = start\nwhile d <= end:\n    try:\n        run(spark, d.isoformat(), \"prod.sales.orders\", \"prod.sales.daily_sales\")\n    except Exception as e:\n        log.exception(\"day %s failed\", d)\n        failed.append((d.isoformat(), str(e)))\n    d += timedelta(days=1)\n\nif failed:\n    raise RuntimeError(f\"{len(failed)} days failed: {failed}\")\n\n# Safe to repeat: each day replaces its own slice in one commit,\n# so a second run writes the same rows again and adds none.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"What does idempotent mean for a job?","options":["It never fails","It is always fast","Running it twice for the same date gives the same result as running it once"],"answer":2,"why":"It may still fail. The point is that a retry or a backfill cannot damage the table."},{"q":"Why should the business date be a parameter?","options":["So that past days can be run again without changing the code","Because Spark cannot calculate dates","To make the job faster"],"answer":0,"why":"With `current_date()` in the logic, a rerun of an old day calculates the wrong day."},{"q":"Which failure should NOT be retried automatically?","options":["A spot machine was reclaimed","A quality check found NULL keys","The storage service answered 'slow down'"],"answer":1,"why":"Bad data stays bad. The other two usually pass after a short wait."},{"q":"A setting is in the code and also in `spark-submit --conf`. Which wins for an ordinary setting?","options":["The one in `spark-submit`","The one in `spark-defaults.conf`","The one in the code"],"answer":2,"why":"Order: code, then spark-submit, then defaults. That is why settings in code are hard to override. Some, such as driver memory, are ignored in code because the process has already started."},{"q":"The scheduler was down and no job started. Which alert notices it?","options":["Job failure alert","Table freshness alert","Spill alert"],"answer":1,"why":"A job that never ran cannot fail. Only a check on the age of the data sees it."},{"q":"Where should the quality check be?","options":["Before publishing the result","After publishing","In a weekly report"],"answer":0,"why":"Then readers keep yesterday's good data in place of today's bad data."}]
```

```cards
[{"q":"Idempotent","a":"Running it again gives the same result, with no duplicates."},{"q":"Backfill","a":"Running a job for past dates, for example after a fix."},{"q":"Why pure transformation functions?","a":"DataFrame in, DataFrame out: easy to test without storage or a cluster."},{"q":"Order of Spark settings","a":"In code, then `spark-submit`, then `spark-defaults.conf`. The first one wins."},{"q":"Two layers of retry","a":"Spark repeats tasks. The scheduler repeats the job, which is safe only if the job is idempotent."},{"q":"Declarative Automation Bundles","a":"Databricks jobs and code as files, deployed from Git. Formerly Databricks Asset Bundles."},{"q":"Freshness alert","a":"Warns when a table is older than expected, even if no job reported a failure."},{"q":"Why not spot machines for the driver?","a":"Losing an executor is repaired. Losing the driver ends the application."}]
```

## Sources

- [Submitting applications](https://spark.apache.org/docs/latest/submitting-applications.html)
- [Running Spark on Kubernetes](https://spark.apache.org/docs/latest/running-on-kubernetes.html)
- [Testing PySpark](https://spark.apache.org/docs/latest/api/python/getting_started/testing_pyspark.html)
- [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
- [Bundle deployment modes](https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes)
- [Repairing failed job runs on Databricks](https://docs.databricks.com/aws/en/jobs/repair-job-failures)
