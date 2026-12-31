---
title: Cost, CloudWatch and operations
level: pro
minutes: 50
summary: Find out what each pipeline costs, stop surprises early, and build alarms that wake you only when it matters.
---

## The problem

Two messages arrive on the same Monday. Finance writes: "The AWS bill is 60% higher than last month. Which project is it?" The sales manager writes: "Since Friday the dashboard shows the same numbers."

Nobody can answer the first question, because nothing is labelled. And nobody noticed the second problem for three days, because the only alarm was a person looking at a chart.

Cost and monitoring belong together. Both need the same habit: **decide in advance what is normal, measure it, and hear about it when it changes.**

## What you are billed for

Every service charges for one or more of these: compute time, data stored, data scanned, requests, and data moved. If you know which one drives a service, you know what to improve.

| Service | Main driver | First thing to try |
| --- | --- | --- |
| S3 | Data stored, requests | Lifecycle rules, fewer small files, clean old versions |
| Glue | DPUs times run time | Fewer workers or auto scaling, read less data |
| Athena | Data scanned, or reserved capacity | Partitions, Parquet, fewer columns |
| EMR | Instances while they run | Transient clusters, Spot task nodes |
| Redshift | RPUs in use, or nodes | Usage limits, pause development clusters |
| Lambda | Memory times duration, requests | Right memory size, no waiting inside functions |
| MWAA | Environment hours, extra workers | One shared environment, smaller class |
| NAT gateway | Hours and every gigabyte | S3 gateway endpoint |
| CloudWatch Logs | Data taken in, data stored | Log less, set retention |

Two lines often surprise teams. The **NAT gateway** charges for each gigabyte that a private job reads from S3 without a gateway endpoint. **CloudWatch Logs** keeps logs forever unless you set a retention time.

## Step one: labels

**Tags** are key and value pairs on resources. Agree on a few and require them: `team`, `pipeline`, `env`. A tag shows up in cost reports only after somebody *activates* it as a **cost allocation tag** in the billing console. It then covers costs from that time on, so do it in the first week of a project.

```bash
aws glue tag-resource \
  --resource-arn arn:aws:glue:us-east-1:123456789012:job/orders-clean \
  --tags-to-add team=sales-data,pipeline=orders-nightly,env=prod

aws ce get-cost-and-usage \
  --time-period Start=2026-03-01,End=2026-04-01 \
  --granularity MONTHLY \
  --metrics UnblendedCost \
  --group-by Type=TAG,Key=pipeline Type=DIMENSION,Key=SERVICE
```

Athena is a special case: a query is not a resource, but a **workgroup** is. Give each team or pipeline its own workgroup and tag that.

For detailed analysis, AWS Data Exports writes a Cost and Usage Report (CUR 2.0) to S3, which you can query with Athena like any other data.

## Step two: guards

```steps
{"title":"Four guards, from early to late","steps":[
{"title":"Hard limits","text":"Stop a mistake while it happens: an Athena scan limit per query, Glue timeouts and maximum workers, Redshift usage limits, EMR Serverless maximum capacity."},
{"title":"Budgets","text":"A monthly amount with alerts, for example at 80% actual and 100% forecast. Budget data is updated up to three times a day, so it is a warning and not a brake."},
{"title":"Anomaly detection","text":"AWS Cost Anomaly Detection learns normal spending and reports unusual jumps by service or tag. It finds problems you did not think of."},
{"title":"Monthly review","text":"Thirty minutes with the team: the five largest items, what changed, and one thing to improve."}
]}
```

The scan limit is the most useful single setting for a team that uses Athena. Here a query is cancelled after one tebibyte:

```bash
aws athena update-work-group \
  --work-group analytics \
  --configuration-updates '{
    "EnforceWorkGroupConfiguration": true,
    "PublishCloudWatchMetricsEnabled": true,
    "BytesScannedCutoffPerQuery": 1099511627776
  }'
```

And logs should not live forever:

```bash
aws logs put-retention-policy \
  --log-group-name /aws/lambda/orders-check-drop \
  --retention-in-days 30
```

## Cost per run

A total bill does not tell you if a job is good. **Cost per run** or **per million rows** does, because it stays comparable while the business grows. For Glue, the unit is DPU-hours. This script lists them for recent runs:

```python
import boto3

DPU_PER_WORKER = {"G.025X": 0.25, "G.1X": 1, "G.2X": 2, "G.4X": 4, "G.8X": 8}

def dpu_hours(run: dict) -> float:
    """DPU-hours of one Glue run. Auto-scaled runs report DPUSeconds."""
    if run.get("DPUSeconds"):
        return run["DPUSeconds"] / 3600
    dpus = DPU_PER_WORKER[run["WorkerType"]] * run["NumberOfWorkers"]
    return dpus * run["ExecutionTime"] / 3600

def report(job_name: str) -> None:
    glue = boto3.client("glue")
    for run in glue.get_job_runs(JobName=job_name, MaxResults=30)["JobRuns"]:
        day = run.get("Arguments", {}).get("--run_date", "-")
        print(f"{day}  {run['JobRunState']:<10} "
              f"{run['ExecutionTime'] / 60:6.1f} min  {dpu_hours(run):6.2f} DPU-hours")

if __name__ == "__main__":
    report("orders-clean")
```

If the DPU-hours double and the row count does not, something changed: more small files, a new join, or skew.

## Monitoring: three questions

CloudWatch collects **metrics** (numbers over time), **logs** (text) and runs **alarms** (rules on metrics). CloudTrail answers a different question: who called which API.

```flow
{"title":"From signal to action","nodes":[
{"id":"glue","label":"Glue job events","col":0,"row":0,"detail":"EventBridge receives `Glue Job State Change` with SUCCEEDED, FAILED, TIMEOUT or STOPPED."},
{"id":"sfn","label":"Workflow metrics","col":0,"row":1,"detail":"`ExecutionsFailed`, `ExecutionsTimedOut` and `ExecutionsSucceeded` in the namespace AWS/States."},
{"id":"data","label":"Your data metrics","col":0,"row":2,"detail":"Row count and freshness, sent by your own code. AWS cannot know these."},
{"id":"alarm","label":"CloudWatch alarms","col":1,"row":1,"detail":"Compare a metric with a threshold over a period."},
{"id":"sns","label":"SNS topic","col":2,"row":1,"detail":"Distributes the message to mail, chat or an on-call tool."},
{"id":"person","label":"Person with a runbook","col":3,"row":1,"detail":"The alarm text links to a page: what it means, what to check, how to rerun."}
],"edges":[["glue","sns","rule"],["sfn","alarm"],["data","alarm"],["alarm","sns"],["sns","person"]]}
```

Ask three questions about each pipeline:

1. **Did it run?** Alarm on failures *and* on missing success, as in [the reference pipeline](#/08-aws/13-aws-reference-pipeline).
2. **Is the data fresh and complete?** A green job can load zero rows.
3. **Is it getting worse?** Watch run time and cost per run, and act before the limit.

The second question needs your own metric. Write it at the end of the pipeline:

```python
from datetime import datetime, timezone
import boto3

def publish_health(table: str, newest: datetime, rows: int) -> None:
    age_hours = (datetime.now(timezone.utc) - newest).total_seconds() / 3600
    dims = [{"Name": "Table", "Value": table}]
    boto3.client("cloudwatch").put_metric_data(
        Namespace="ShopData",
        MetricData=[
            {"MetricName": "DataAgeHours", "Dimensions": dims, "Value": age_hours},
            {"MetricName": "RowsLoaded", "Dimensions": dims, "Value": rows, "Unit": "Count"},
        ],
    )
```

There is a trap. If this code is part of the pipeline and the pipeline stops, the metric stops as well, at a good value. Measure age from a **separate** schedule, or treat missing data as a problem:

```bash
aws cloudwatch put-metric-alarm \
  --alarm-name orders-data-too-old \
  --namespace ShopData --metric-name DataAgeHours \
  --dimensions Name=Table,Value=shop_curated.orders \
  --statistic Maximum --period 3600 --evaluation-periods 1 \
  --threshold 26 --comparison-operator GreaterThanThreshold \
  --treat-missing-data breaching \
  --alarm-actions arn:aws:sns:us-east-1:123456789012:data-alerts
```

This alarm expects a value every hour, so an EventBridge schedule should run the measuring function hourly.

## Reading logs quickly

CloudWatch Logs Insights searches logs with a small query language. Print structured JSON from your code, and the fields become searchable:

```text
fields @timestamp, run_date, rows_rejected, @message
| filter level = "ERROR" or rows_rejected > 0
| sort @timestamp desc
| limit 50
```

Insights charges for the data it scans, so choose a short time range.

## In production

**Few alarms, each with an action.** If nobody has to do anything, it is a chart and not an alarm. Teams that get forty messages a day stop reading them. See [Monitoring and observability](#/13-operations-governance/03-monitoring-observability).

**Two levels.** Wake somebody only for a broken promise to users, such as "sales data ready by 07:00". Everything else can wait for the morning.

**A runbook for each alarm.** Five lines are enough: meaning, first check, link to logs, rerun command, whom to inform.

**Table maintenance.** Iceberg tables collect small files and old snapshots, which cost storage and slow down queries. Let Glue table optimizers handle compaction, snapshot retention and orphan files, or schedule `OPTIMIZE` and `VACUUM`.

**Save in the right order.** Turn off what nobody uses. Then read less data. Then choose the right size. Only then commit to discounts such as Savings Plans or reserved nodes: a commitment on waste makes the waste permanent.

**Do not save on the wrong side.** An hour of an engineer's time and a wrong decision from late data also cost money. Work on the big lines and leave the small ones alone. More in [FinOps](#/13-operations-governance/07-finops).

> **Interview:** "The data platform's bill doubled. What do you do?" Look by service, then by tag, then by day. Find the date of the change and match it with deployments and data volume. Fix the cause, then add a guard so that you hear about it on day one next time.

## Common mistakes

- **Tags not activated.** Symptom: resources have tags, but the cost report shows "no tag". Fix: activate the keys as cost allocation tags early.
- **An alarm only on failure.** Symptom: a pipeline that never started looks healthy. Fix: alarm on missing success and on data age.
- **Old S3 versions.** Symptom: the bucket's cost grows although the visible data is stable. Fix: a lifecycle rule for noncurrent versions and unfinished uploads.
- **Traffic to S3 through NAT.** Symptom: high data processing on the NAT gateway line. Fix: add an S3 gateway endpoint.
- **Debug logs in production.** Symptom: CloudWatch costs more than the job. Fix: log at INFO level, never one line per row, and set retention.

## Practice

```exercise
{"task":"Two settings for the same Glue job:\nA: 10 G.1X workers for 30 minutes.\nB: 20 G.1X workers for 18 minutes.\nA G.1X worker is 1 DPU. Calculate the DPU-hours. When would you choose each?","hint":"DPUs times hours.","solution":"A: 10 * 0.5  = 5.0 DPU-hours\nB: 20 * 0.3  = 6.0 DPU-hours\n\nB uses 20% more to finish 12 minutes earlier.\nChoose A normally. Choose B if the data would otherwise miss its deadline.\nIf doubling the workers had halved the time, both would use the same DPU-hours;\nthe gap shows that part of the work does not run in parallel.","lang":"text"}
```

```exercise
{"task":"Sales data must be ready by 07:00. Design at most three alarms for the orders pipeline. For each: the signal, the threshold, and whether it may wake someone at night.","hint":"One for the promise to users, one for failures, one for a slow trend.","solution":"1. Data age of shop_curated.daily_sales above the limit at 06:00. Wakes someone: there is one hour left to repair it.\n2. ExecutionsFailed >= 1 for orders-nightly. Message to the team channel; alarm 1 covers the promise.\n3. Run time above 1.5 times the normal value on three days in a row. Ticket for working hours.\n\nEach message links to its runbook.","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"Resources are tagged, but Cost Explorer shows no values for the tag. What is missing?","options":["A NAT gateway","A CloudTrail trail","Activation as a cost allocation tag","A bigger budget"],"answer":2,"why":"Tag keys must be activated in the billing console, and it can take up to a day before they appear."},
{"q":"Which guard stops an expensive Athena query while it runs?","options":["The per-query scan limit of the workgroup","AWS Budgets","Cost Anomaly Detection","A log retention policy"],"answer":0,"why":"The query is cancelled when it passes the limit. Budgets and anomaly detection only tell you later."},
{"q":"The job is green every day, but the table has not changed since Friday. Which signal finds this?","options":["CPU usage","ExecutionsFailed","Lambda duration","Data age and row count"],"answer":3,"why":"The job works technically and loads nothing. Only a metric about the data itself shows it."},
{"q":"A freshness metric is sent by the pipeline itself. What is the risk?","options":["It costs too much","If the pipeline stops, the metric stops too and the last value looks good","CloudWatch rejects it","It slows down Athena"],"answer":1,"why":"Measure from a separate schedule, or treat missing data as breaching."},
{"q":"What should you do before buying Savings Plans?","options":["Turn off unused things and fix the sizes","Double the budget","Delete all tags","Move to another Region"],"answer":0,"why":"A commitment is based on today's use. Remove the waste first, or you pay for it for the whole term."}
]
```

```cards
[
{"q":"Which three tags are a good minimum?","a":"team, pipeline and env."},
{"q":"What drives Glue cost?","a":"The number of DPUs multiplied by the run time."},
{"q":"CloudWatch or CloudTrail?","a":"CloudWatch: metrics, logs and alarms. CloudTrail: who called which API and when."},
{"q":"Why is a budget not a brake?","a":"Its data is updated only a few times a day. Hard limits in the services stop a mistake faster."},
{"q":"What does treat-missing-data breaching do?","a":"The alarm counts missing values as a problem, so silence is noticed."},
{"q":"What is a runbook?","a":"A short page for an alarm: what it means, what to check and how to repair it."},
{"q":"In which order do you save money?","a":"Turn off unused things, read less, choose the right size, then commit to discounts."}
]
```

## Sources

- [Managing your costs with AWS Budgets](https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-managing-costs.html)
- [Detecting unusual spend with AWS Cost Anomaly Detection](https://docs.aws.amazon.com/cost-management/latest/userguide/manage-ad.html)
- [Best practices for tagging AWS resources](https://docs.aws.amazon.com/whitepapers/latest/tagging-best-practices/tagging-best-practices.html)
- [Data usage controls for Athena workgroups](https://docs.aws.amazon.com/athena/latest/ug/workgroups-setting-control-limits-cloudwatch.html)
- [Automating AWS Glue with EventBridge](https://docs.aws.amazon.com/glue/latest/dg/automating-awsglue-with-cloudwatch-events.html)
- [What is Amazon CloudWatch?](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/WhatIsCloudWatch.html)
