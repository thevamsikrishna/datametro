---
title: An end-to-end AWS pipeline
level: pro
minutes: 75
summary: Join S3, EventBridge, Lambda, Glue, Athena and Step Functions into one pipeline that checks itself and can be run again safely.
---

## The problem

You know the services one by one. Now the shop asks for something real: "Every morning we want correct sales per day. If the numbers are wrong, tell us before the managers see them. If a file comes late, just handle it."

Most pipelines fail **between** services: a job starts before the upload is complete, a rerun counts orders twice, a check runs after the bad numbers are already published, or nothing runs at all and nobody notices.

This lesson builds the whole path. Every part is small. The value is in how the parts fit together.

## The design

```flow
{"title":"Orders pipeline on AWS","nodes":[
{"id":"raw","label":"S3 raw files","col":0,"row":0,"detail":"The shop writes `orders/ingest_date=2026-03-01/part-1.csv` and more, then an empty file `_SUCCESS`. That last file means: the delivery is complete."},
{"id":"eb","label":"EventBridge rule","col":1,"row":0,"detail":"Reacts only to `_SUCCESS` files and starts one workflow execution."},
{"id":"val","label":"Lambda: check drop","col":2,"row":0,"detail":"Is the date valid? Is there at least one file with content? Fails in seconds, before we pay for Spark."},
{"id":"glue","label":"Glue: orders-clean","col":3,"row":0,"detail":"Types, rejects and deduplicates rows, then merges them into the silver table `shop_curated.orders`."},
{"id":"chk","label":"Athena: quality check","col":3,"row":1,"detail":"Counts today's orders, duplicates and unknown statuses. Runs **before** publishing."},
{"id":"gold","label":"Athena: publish gold","col":3,"row":2,"detail":"Recalculates recent days in `shop_curated.daily_sales`. Dashboards read only this table."},
{"id":"sns","label":"SNS alert","col":2,"row":2,"detail":"Any failure ends here with a clear message. The gold table keeps yesterday's good state."},
{"id":"bi","label":"Dashboards","col":4,"row":2,"detail":"Read gold through Athena or Redshift."}
],"edges":[["raw","eb","event"],["eb","val","start"],["val","glue","run_date"],["glue","chk"],["chk","gold","good"],["chk","sns","bad"],["gold","bi"]]}
```

Four decisions make it reliable:

1. **A marker file starts it, not each data file.** Otherwise a job could read half a delivery.
2. **The date comes from the path, not from the clock.** A run for March 1 gives the same result today or next month.
3. **Every write is a merge or a recalculation.** Running twice changes nothing.
4. **The check stands before the publication.** Bad data stays in silver, where only engineers look.

## Part 1: tables

The silver table comes from the [Glue lesson](#/08-aws/04-glue). Gold needs one more table, and a view that holds the business rule in a single place. Run these once in Athena, each as its own query:

```sql
CREATE TABLE shop_curated.daily_sales (
  order_date  date,
  paid_orders bigint,
  revenue     decimal(18,2)
)
LOCATION 's3://my-company-curated/daily_sales/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet');

CREATE OR REPLACE VIEW shop_curated.v_daily_sales AS
SELECT order_date,
       count_if(status = 'paid') AS paid_orders,
       CAST(coalesce(sum(amount) FILTER (WHERE status = 'paid'), 0)
            AS decimal(18,2)) AS revenue
FROM shop_curated.orders
GROUP BY order_date;
```

## Part 2: check the delivery

The function is split in two. `check_drop` holds the logic and receives the S3 client, so you can test it on a laptop with a fake one.

```python
import re
from datetime import date

KEY = re.compile(r"^orders/ingest_date=(\d{4}-\d{2}-\d{2})/_SUCCESS$")

def check_drop(s3, bucket: str, key: str) -> dict:
    match = KEY.match(key)
    if not match:
        raise ValueError(f"unexpected key: {key}")
    run_date = date.fromisoformat(match.group(1)).isoformat()

    prefix = f"orders/ingest_date={run_date}/"
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    files = [o for page in pages for o in page.get("Contents", [])
             if o["Key"].endswith(".csv") and o["Size"] > 0]
    if not files:
        raise ValueError(f"no data files under {prefix}")
    return {"run_date": run_date, "files": len(files), "bytes": sum(f["Size"] for f in files)}

def handler(event, context):
    import boto3
    return check_drop(boto3.client("s3"), event["bucket"], event["key"])


class FakeS3:
    """Enough of an S3 client to test the check on a laptop."""
    def __init__(self, objects):
        self.objects = objects
    def get_paginator(self, name):
        return self
    def paginate(self, Bucket, Prefix):
        yield {"Contents": [{"Key": k, "Size": s} for k, s in self.objects.items()
                            if k.startswith(Prefix)]}

if __name__ == "__main__":
    day = "orders/ingest_date=2026-03-01/"
    good = FakeS3({day + "part-1.csv": 900, day + "part-2.csv": 750, day + "_SUCCESS": 0})
    empty = FakeS3({day + "_SUCCESS": 0})
    print(check_drop(good, "my-company-raw", day + "_SUCCESS"))
    try:
        check_drop(empty, "my-company-raw", day + "_SUCCESS")
    except ValueError as error:
        print("rejected:", error)
```

```output
{'run_date': '2026-03-01', 'files': 2, 'bytes': 1650}
rejected: no data files under orders/ingest_date=2026-03-01/
```

The strict pattern has a second purpose. `run_date` is later put into SQL text, so nothing but a real date may pass.

## Part 3: clean with Glue

Use the job `orders-clean` from the [Glue lesson](#/08-aws/04-glue) without changes. Its important properties here:

- It reads only the folder of `--run_date`.
- Bad rows go to a `rejected/` folder and are not silently dropped.
- The `MERGE` updates a row only if the new version is not older.
- `MaxConcurrentRuns` is 1, so two days never write at the same time.

## Part 4: check, then publish

The check returns one row with three numbers:

```sql
SELECT count_if(order_date = DATE '2026-03-01')                  AS today,
       count(*) - count(DISTINCT order_id)                       AS duplicates,
       count_if(status NOT IN ('paid', 'cancelled', 'refunded')) AS odd_status
FROM shop_curated.orders
WHERE order_date BETWEEN DATE '2026-03-01' - INTERVAL '35' DAY AND DATE '2026-03-01';
```

Publishing recalculates the last 35 days and not just one, because an order from last week can be refunded today:

```sql
MERGE INTO shop_curated.daily_sales t
USING (
  SELECT * FROM shop_curated.v_daily_sales
  WHERE order_date BETWEEN DATE '2026-03-01' - INTERVAL '35' DAY AND DATE '2026-03-01'
) s
ON t.order_date = s.order_date
WHEN MATCHED THEN UPDATE SET paid_orders = s.paid_orders, revenue = s.revenue
WHEN NOT MATCHED THEN INSERT (order_date, paid_orders, revenue)
  VALUES (s.order_date, s.paid_orders, s.revenue);
```

It replaces values and never adds to them. `revenue = t.revenue + s.revenue` would be wrong after the first rerun.

## Part 5: the workflow

The state machine `orders-nightly` ties it together. In the SQL texts, `:d` is replaced by the checked date.

```json
{
  "Comment": "Validate, clean, check, publish. Safe to run again for any date.",
  "QueryLanguage": "JSONata",
  "StartAt": "CheckDrop",
  "TimeoutSeconds": 10800,
  "States": {
    "CheckDrop": {
      "Type": "Task",
      "Resource": "arn:aws:states:::lambda:invoke",
      "Arguments": {
        "FunctionName": "orders-check-drop",
        "Payload": {
          "bucket": "{% $states.input.detail.bucket.name %}",
          "key": "{% $states.input.detail.object.key %}"
        }
      },
      "Assign": { "run_date": "{% $states.result.Payload.run_date %}" },
      "Retry": [
        { "ErrorEquals": ["Lambda.ServiceException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"],
          "IntervalSeconds": 5, "MaxAttempts": 3, "BackoffRate": 2 }
      ],
      "Catch": [{ "ErrorEquals": ["States.ALL"], "Next": "SendAlert",
        "Assign": { "problem": "{% 'Delivery check: ' & $states.errorOutput.Cause %}" } }],
      "Next": "CleanOrders"
    },
    "CleanOrders": {
      "Type": "Task",
      "Resource": "arn:aws:states:::glue:startJobRun.sync",
      "Arguments": {
        "JobName": "orders-clean",
        "Arguments": { "--run_date": "{% $run_date %}" }
      },
      "Retry": [
        { "ErrorEquals": ["Glue.ConcurrentRunsExceededException"],
          "IntervalSeconds": 60, "MaxAttempts": 6, "BackoffRate": 2, "JitterStrategy": "FULL" }
      ],
      "Catch": [{ "ErrorEquals": ["States.ALL"], "Next": "SendAlert",
        "Assign": { "problem": "{% 'Glue job for ' & $run_date & ': ' & $states.errorOutput.Cause %}" } }],
      "Next": "RunCheck"
    },
    "RunCheck": {
      "Type": "Task",
      "Resource": "arn:aws:states:::athena:startQueryExecution.sync",
      "Arguments": {
        "WorkGroup": "analytics",
        "QueryString": "{% $replace(\"SELECT count_if(order_date = DATE ':d') AS today, count(*) - count(DISTINCT order_id) AS duplicates, count_if(status NOT IN ('paid', 'cancelled', 'refunded')) AS odd_status FROM shop_curated.orders WHERE order_date BETWEEN DATE ':d' - INTERVAL '35' DAY AND DATE ':d'\", ':d', $run_date) %}"
      },
      "Catch": [{ "ErrorEquals": ["States.ALL"], "Next": "SendAlert",
        "Assign": { "problem": "{% 'Check query for ' & $run_date & ': ' & $states.errorOutput.Cause %}" } }],
      "Next": "ReadCheck"
    },
    "ReadCheck": {
      "Type": "Task",
      "Resource": "arn:aws:states:::athena:getQueryResults",
      "Arguments": { "QueryExecutionId": "{% $states.input.QueryExecution.QueryExecutionId %}" },
      "Assign": {
        "today": "{% $number($states.result.ResultSet.Rows[1].Data[0].VarCharValue) %}",
        "duplicates": "{% $number($states.result.ResultSet.Rows[1].Data[1].VarCharValue) %}",
        "odd_status": "{% $number($states.result.ResultSet.Rows[1].Data[2].VarCharValue) %}"
      },
      "Catch": [{ "ErrorEquals": ["States.ALL"], "Next": "SendAlert",
        "Assign": { "problem": "{% 'Reading the check for ' & $run_date & ': ' & $states.errorOutput.Cause %}" } }],
      "Next": "IsGood"
    },
    "IsGood": {
      "Type": "Choice",
      "Choices": [
        { "Condition": "{% $today >= 100 and $duplicates = 0 and $odd_status = 0 %}", "Next": "PublishGold" }
      ],
      "Assign": {
        "problem": "{% 'Quality check failed for ' & $run_date & ': orders=' & $string($today) & ', duplicates=' & $string($duplicates) & ', odd status=' & $string($odd_status) %}"
      },
      "Default": "SendAlert"
    },
    "PublishGold": {
      "Type": "Task",
      "Resource": "arn:aws:states:::athena:startQueryExecution.sync",
      "Arguments": {
        "WorkGroup": "analytics",
        "QueryString": "{% $replace(\"MERGE INTO shop_curated.daily_sales t USING (SELECT * FROM shop_curated.v_daily_sales WHERE order_date BETWEEN DATE ':d' - INTERVAL '35' DAY AND DATE ':d') s ON t.order_date = s.order_date WHEN MATCHED THEN UPDATE SET paid_orders = s.paid_orders, revenue = s.revenue WHEN NOT MATCHED THEN INSERT (order_date, paid_orders, revenue) VALUES (s.order_date, s.paid_orders, s.revenue)\", ':d', $run_date) %}"
      },
      "Retry": [
        { "ErrorEquals": ["States.TaskFailed"], "IntervalSeconds": 30, "MaxAttempts": 2, "BackoffRate": 2 }
      ],
      "Catch": [{ "ErrorEquals": ["States.ALL"], "Next": "SendAlert",
        "Assign": { "problem": "{% 'Publishing ' & $run_date & ': ' & $states.errorOutput.Cause %}" } }],
      "Next": "Done"
    },
    "SendAlert": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sns:publish",
      "Arguments": {
        "TopicArn": "arn:aws:sns:us-east-1:123456789012:data-alerts",
        "Subject": "orders-nightly failed",
        "Message": "{% $problem %}"
      },
      "Next": "Failed"
    },
    "Failed": { "Type": "Fail", "Error": "OrdersPipelineFailed" },
    "Done": { "Type": "Succeed" }
  }
}
```

The retry on publishing is safe because the statement is idempotent. The execution ends as **failed** after an alert. If it ended as a success, metrics and history would hide the problem.

## Part 6: the trigger

```bash
# Send S3 events to EventBridge. This call replaces the bucket's
# whole notification configuration, so check the current one first.
aws s3api get-bucket-notification-configuration --bucket my-company-raw
aws s3api put-bucket-notification-configuration \
  --bucket my-company-raw \
  --notification-configuration '{"EventBridgeConfiguration": {}}'

aws events put-rule --name orders-drop-complete --event-pattern '{
  "source": ["aws.s3"],
  "detail-type": ["Object Created"],
  "detail": {
    "bucket": {"name": ["my-company-raw"]},
    "object": {"key": [{"wildcard": "orders/ingest_date=*/_SUCCESS"}]}
  }
}'

aws events put-targets --rule orders-drop-complete --targets '[{
  "Id": "orders-nightly",
  "Arn": "arn:aws:states:us-east-1:123456789012:stateMachine:orders-nightly",
  "RoleArn": "arn:aws:iam::123456789012:role/orders-events"
}]'
```

## Part 7: permissions

Four roles, each with one task. The role `orders-events` may only call `states:StartExecution` on this state machine. The Lambda role may only call `s3:ListBucket` on the raw bucket, plus write its logs. The Glue role is in the Glue lesson. The largest is `orders-sfn`, because Athena uses the caller's rights:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow", "Action": "lambda:InvokeFunction",
      "Resource": "arn:aws:lambda:us-east-1:123456789012:function:orders-check-drop" },
    { "Effect": "Allow",
      "Action": ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"],
      "Resource": "arn:aws:glue:us-east-1:123456789012:job/orders-clean" },
    { "Effect": "Allow",
      "Action": ["athena:StartQueryExecution", "athena:StopQueryExecution",
                 "athena:GetQueryExecution", "athena:GetQueryResults"],
      "Resource": "arn:aws:athena:us-east-1:123456789012:workgroup/analytics" },
    { "Effect": "Allow",
      "Action": ["glue:GetDatabase", "glue:GetTable", "glue:GetPartitions"],
      "Resource": ["arn:aws:glue:us-east-1:123456789012:catalog",
                   "arn:aws:glue:us-east-1:123456789012:database/shop_curated",
                   "arn:aws:glue:us-east-1:123456789012:table/shop_curated/*"] },
    { "Effect": "Allow", "Action": "glue:UpdateTable",
      "Resource": ["arn:aws:glue:us-east-1:123456789012:catalog",
                   "arn:aws:glue:us-east-1:123456789012:database/shop_curated",
                   "arn:aws:glue:us-east-1:123456789012:table/shop_curated/daily_sales"] },
    { "Effect": "Allow", "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
      "Resource": ["arn:aws:s3:::my-company-curated", "arn:aws:s3:::my-company-athena-results"] },
    { "Effect": "Allow", "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::my-company-curated/*" },
    { "Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"],
      "Resource": ["arn:aws:s3:::my-company-curated/daily_sales/*",
                   "arn:aws:s3:::my-company-athena-results/*"] },
    { "Effect": "Allow", "Action": "sns:Publish",
      "Resource": "arn:aws:sns:us-east-1:123456789012:data-alerts" }
  ]
}
```

## Part 8: notice when nothing happens

The SNS step reports failures inside the workflow. It cannot report a delivery that **never came**. This alarm does: it fires when a whole day has no successful run.

```bash
aws cloudwatch put-metric-alarm \
  --alarm-name orders-nightly-no-success \
  --namespace AWS/States --metric-name ExecutionsSucceeded \
  --dimensions Name=StateMachineArn,Value=arn:aws:states:us-east-1:123456789012:stateMachine:orders-nightly \
  --statistic Sum --period 86400 --evaluation-periods 1 \
  --threshold 1 --comparison-operator LessThanThreshold \
  --treat-missing-data breaching \
  --alarm-actions arn:aws:sns:us-east-1:123456789012:data-alerts
```

Without `breaching`, "no data" does not raise the alarm, and that is exactly the case you want to hear about.

## In production

**Backfill.** A manual start uses the same input shape as the event. Run days in order, one after another:

```bash
aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:us-east-1:123456789012:stateMachine:orders-nightly \
  --input '{"detail":{"bucket":{"name":"my-company-raw"},"object":{"key":"orders/ingest_date=2026-02-14/_SUCCESS"}}}'
```

**Break it on purpose.** Before you call it finished, test these in a development account:

```steps
{"title":"Failure drills","steps":[
{"title":"Run the same day twice","text":"Gold must be identical afterwards. This proves idempotency."},
{"title":"Upload _SUCCESS without data","text":"Expect an alert within seconds and no Glue run."},
{"title":"Add a row with status 'payed'","text":"The check must stop the run. Gold keeps its old values."},
{"title":"Send a corrected file for an old day","text":"Upload it with a new _SUCCESS. Silver and gold must change to the right values."},
{"title":"Deliver nothing","text":"The no-success alarm must fire."}
]}
```

**Know the limits.** A refund for an order older than 35 days changes silver but not gold. Run a wider recalculation each month, or let the Glue job report which dates it touched. Choose the window from your real refund rules.

**Deploy as code.** The commands here are for learning. In a real team, buckets, roles, rule, alarm and state machine live in [Terraform](#/07-orchestration-quality/09-terraform) or CloudFormation, with separate accounts for development and production.

**Serving.** If dashboards outgrow Athena, Redshift can read the same gold table through an external schema. The pipeline does not change.

> **Interview:** "Design a daily batch pipeline on AWS." Draw these boxes, then spend your time on four questions: how do you know the input is complete, what happens on a rerun, where do you check quality, and who learns that nothing arrived?

## Common mistakes

- **Triggering on every file.** Symptom: ten parallel runs for one delivery, some with partial data. Fix: a marker file or a manifest.
- **Using today's date inside the job.** Symptom: a rerun of last Tuesday processes today. Fix: pass `run_date` through all steps.
- **Checking after publishing.** Symptom: the alert arrives after the managers' meeting. Fix: check silver, then publish gold.
- **Adding instead of replacing.** Symptom: revenue doubles after a retry. Fix: recalculate the whole day and merge.
- **Alert, then success.** Symptom: the history is green although runs failed. Fix: end in a `Fail` state.

## Practice

```exercise
{"task":"EventBridge delivers the same event twice, one minute apart. Go through the pipeline and explain what happens at Glue, at the check and at gold. Is the result correct?","hint":"What does MaxConcurrentRuns = 1 do to the second execution? What does each MERGE do with the same input?","solution":"Two executions start. Both pass the delivery check.\nGlue: the second start gets ConcurrentRunsExceededException, waits and retries, then runs after the first.\nIts MERGE updates the same rows with the same values, so silver is unchanged in content.\nCheck: same numbers both times.\nGold: values are replaced by equal values.\nThe result is correct. The only loss is the compute of one extra run.\nIf the retries run out first, the second execution fails and sends an alert, but the data is still correct.","lang":"text"}
```

```exercise
{"task":"Add a fourth number to the check: the share of today's paid orders with amount 0. The run must stop if it is above 5 percent. Write the SQL column and the new condition.","hint":"Avoid a division by zero when there are no paid orders. Integers divide to integers in Athena.","solution":"-- SQL column\ncoalesce(\n  1.0e0 * count_if(order_date = DATE ':d' AND status = 'paid' AND amount = 0)\n  / nullif(count_if(order_date = DATE ':d' AND status = 'paid'), 0), 0) AS zero_share\n\n-- ReadCheck, new variable\n\"zero_share\": \"{% $number($states.result.ResultSet.Rows[1].Data[3].VarCharValue) %}\"\n\n-- IsGood, condition\n{% $today >= 100 and $duplicates = 0 and $odd_status = 0 and $zero_share <= 0.05 %}","lang":"sql"}
```

## Check yourself

```quiz
[
{"q":"Why does the pipeline start on _SUCCESS and not on each CSV file?","options":["CSV files send no events","It signals that the delivery is complete and gives one run per delivery","EventBridge cannot match .csv","It makes Glue faster"],"answer":1,"why":"A run on the first file could read a partial delivery, and ten files would start ten runs."},
{"q":"The quality check fails. What do the dashboards show?","options":["Nothing","The bad numbers","An error message","The last good state of gold"],"answer":3,"why":"The check runs before publishing, so gold is not touched."},
{"q":"Why is it safe to retry PublishGold?","options":["Athena never fails","It replaces each day's values and does not add to them","Glue has bookmarks","The retry uses another table"],"answer":1,"why":"The same input gives the same final state however often it runs."},
{"q":"The shop's export breaks and no file arrives. Which part tells you?","options":["The SNS step in the workflow","The Lambda function","The CloudWatch alarm with missing data treated as breaching","The Glue retry"],"answer":2,"why":"No event means no execution, so nothing inside the workflow can report it."},
{"q":"Why does the Lambda function validate the date so strictly?","options":["The date is later placed in SQL text and paths","Lambda needs a date to start","To save memory","S3 rejects other keys"],"answer":0,"why":"Only a real date can pass. That prevents wrong folders and unwanted text in the SQL."}
]
```

```cards
[
{"q":"What is a marker file?","a":"A small file, such as _SUCCESS, written last to show that a delivery is complete."},
{"q":"Write, check, publish: why this order?","a":"Bad data is stopped before users can see it."},
{"q":"What makes a pipeline idempotent here?","a":"The date is a parameter, silver uses MERGE by key, and gold is recalculated and replaced."},
{"q":"Why recalculate 35 days of gold?","a":"Older orders can change, for example through refunds. The window covers the usual delay."},
{"q":"Whose permissions does Athena use in Step Functions?","a":"Those of the state machine's role, including S3 and Glue catalog access."},
{"q":"How do you backfill a day?","a":"Start the state machine by hand with an input that looks like the event for that day."}
]
```

## Sources

- [Run AWS Glue jobs with Step Functions](https://docs.aws.amazon.com/step-functions/latest/dg/connect-glue.html)
- [Run Athena queries with Step Functions](https://docs.aws.amazon.com/step-functions/latest/dg/connect-athena.html)
- [Using EventBridge with Amazon S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/EventBridge.html)
- [MERGE INTO in Athena](https://docs.aws.amazon.com/athena/latest/ug/merge-into-statement.html)
- [Configuring how CloudWatch alarms treat missing data](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/alarms-and-missing-data.html)
