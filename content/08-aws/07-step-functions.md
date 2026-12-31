---
title: Step Functions
level: intermediate
minutes: 40
summary: Write a state machine that runs a Glue job, checks the result, retries sensibly and reports failures.
---

## The problem

The nightly flow now has four steps: check the files, run the Glue job, check the numbers, send a message. Someone put them in cron: files at 02:00, Glue at 02:15, checks at 03:00.

It works until the files arrive at 02:20. Glue finds nothing, the checks pass on yesterday's data, and finance gets a wrong report with a green light. Times are not dependencies. You need something that says "start the next step **when the previous one succeeded**", that retries short failures, and that shows you where it stopped.

**AWS Step Functions** does this. You describe the flow as a **state machine**, and AWS runs it and records every step.

## The idea

A state machine is a JSON document in a language called **Amazon States Language** (ASL). Each step is a **state**. One run is an **execution**.

| State type | What it does |
| --- | --- |
| Task | Calls something: Lambda, Glue, Athena, or most other AWS APIs |
| Choice | Picks a path, like `if` |
| Parallel | Runs different branches at the same time |
| Map | Runs the same steps for each item in a list |
| Wait | Pauses for a time, without using any compute |
| Pass | Changes data without calling anything |
| Succeed, Fail | Ends the execution |

```flow
{"title":"The nightly orders flow","nodes":[
{"id":"glue","label":"Run Glue job","col":0,"row":0,"detail":"Uses the `.sync` pattern, so the state waits until the job ends. If the job fails, the state fails."},
{"id":"check","label":"Run check query","col":1,"row":0,"detail":"Athena counts the rows for the day. Also `.sync`."},
{"id":"get","label":"Read the count","col":2,"row":0,"detail":"Gets the query result and stores the number in a variable."},
{"id":"choice","label":"Enough rows?","col":3,"row":0,"detail":"A Choice state. It decides between publishing and stopping."},
{"id":"ok","label":"Done","col":4,"row":0,"detail":"The execution ends with success."},
{"id":"alert","label":"Send alert","col":3,"row":1,"detail":"Publishes a message to an SNS topic. The Glue and check tasks send their errors here through `Catch`."},
{"id":"fail","label":"Fail","col":4,"row":1,"detail":"Ends the execution as failed, so that dashboards and alarms show the truth."}
],"edges":[["glue","check","succeeded"],["check","get"],["get","choice"],["choice","ok","yes"],["choice","alert","no"],["glue","alert","error"],["check","alert","error"],["alert","fail"]]}
```

## Three ways to call a service

The end of the `Resource` value decides whether Step Functions waits:

- **Request response** (no suffix): call the API and move on at once. For Glue, "accepted" is not "finished".
- **Run a job** (`.sync`): start the job and wait for its end. This is the one you want for Glue and Athena.
- **Wait for a callback** (`.waitForTaskToken`): stop until somebody returns a token. Good for human approval or an outside system.

Forgetting `.sync` is the most common bug in data workflows.

## Worked example

ASL can handle data with two languages: the older JSONPath and the newer **JSONata**. New state machines are easier with JSONata. An expression sits between `{%` and `%}`. `$states.input` is what the state received, `$states.result` is what the task returned, and `Assign` stores a variable that later states can use.

The execution starts with `{"run_date": "2026-03-01"}`.

```json
{
  "Comment": "Clean one day of orders, check it, report problems",
  "QueryLanguage": "JSONata",
  "StartAt": "RunGlueJob",
  "TimeoutSeconds": 7200,
  "States": {
    "RunGlueJob": {
      "Type": "Task",
      "Resource": "arn:aws:states:::glue:startJobRun.sync",
      "Arguments": {
        "JobName": "orders-clean",
        "Arguments": { "--run_date": "{% $states.input.run_date %}" }
      },
      "Assign": { "run_date": "{% $states.input.run_date %}" },
      "Retry": [
        {
          "ErrorEquals": ["Glue.ConcurrentRunsExceededException"],
          "IntervalSeconds": 60,
          "MaxAttempts": 5,
          "BackoffRate": 2,
          "JitterStrategy": "FULL"
        }
      ],
      "Catch": [
        {
          "ErrorEquals": ["States.ALL"],
          "Assign": { "problem": "{% $states.errorOutput.Error & ': ' & $states.errorOutput.Cause %}" },
          "Next": "SendAlert"
        }
      ],
      "Next": "RunCheckQuery"
    },
    "RunCheckQuery": {
      "Type": "Task",
      "Resource": "arn:aws:states:::athena:startQueryExecution.sync",
      "Arguments": {
        "WorkGroup": "analytics",
        "QueryString": "{% \"SELECT count(*) FROM shop_curated.orders WHERE order_date = DATE '\" & $run_date & \"'\" %}"
      },
      "Catch": [
        {
          "ErrorEquals": ["States.ALL"],
          "Assign": { "problem": "{% $states.errorOutput.Error & ': ' & $states.errorOutput.Cause %}" },
          "Next": "SendAlert"
        }
      ],
      "Next": "ReadCount"
    },
    "ReadCount": {
      "Type": "Task",
      "Resource": "arn:aws:states:::athena:getQueryResults",
      "Arguments": {
        "QueryExecutionId": "{% $states.input.QueryExecution.QueryExecutionId %}"
      },
      "Assign": {
        "row_count": "{% $number($states.result.ResultSet.Rows[1].Data[0].VarCharValue) %}"
      },
      "Next": "EnoughRows"
    },
    "EnoughRows": {
      "Type": "Choice",
      "Choices": [
        { "Condition": "{% $row_count >= 100 %}", "Next": "Done" }
      ],
      "Assign": {
        "problem": "{% 'Only ' & $string($row_count) & ' orders for ' & $run_date %}"
      },
      "Default": "SendAlert"
    },
    "SendAlert": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sns:publish",
      "Arguments": {
        "TopicArn": "arn:aws:sns:us-east-1:123456789012:data-alerts",
        "Subject": "orders pipeline failed",
        "Message": "{% $problem %}"
      },
      "Next": "Failed"
    },
    "Failed": { "Type": "Fail", "Error": "OrdersPipelineFailed" },
    "Done": { "Type": "Succeed" }
  }
}
```

Read three parts again:

- **`Rows[1]`** is the second row, because Athena returns the column names as the first row.
- **`Catch` sends errors to one alert state**, and that state goes on to `Fail`. Without the last step, a handled error would end as a green execution.
- **`run_date` goes into SQL text.** That is acceptable only because our own code produces it. Check its format before you start the execution.

Create and start it:

```bash
aws stepfunctions create-state-machine \
  --name orders-nightly \
  --definition file://orders.asl.json \
  --role-arn arn:aws:iam::123456789012:role/orders-sfn

aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:us-east-1:123456789012:stateMachine:orders-nightly \
  --name orders-2026-03-01 \
  --input '{"run_date":"2026-03-01"}'
```

The execution **name** gives useful protection. For a Standard workflow, a name cannot be reused within 90 days for a different input or for an execution that has ended. Two triggers for the same day therefore cannot both run it. For a planned rerun, add a suffix such as `-r2`.

## What the role needs

For `.sync` calls, the role must be able to start the job **and** follow it. For Glue, that is:

```json
{
  "Effect": "Allow",
  "Action": ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"],
  "Resource": "arn:aws:glue:us-east-1:123456789012:job/orders-clean"
}
```

Add the Athena, Glue catalog and S3 permissions for the check query, and `sns:Publish` for the alert.

## Standard and Express

| | Standard | Express |
| --- | --- | --- |
| Longest run | 1 year | 5 minutes |
| History | Kept 90 days in the console | Only in CloudWatch Logs |
| `.sync` jobs | Yes | No |
| Billed by | State transitions | Number, duration and memory |
| Use for | Pipelines | Many short events |

Data pipelines nearly always use Standard. The type cannot be changed later.

## Many items: Map

To process 200 files, use a `Map` state with a `MaxConcurrency`, so that you do not overload the target. For very large lists, the **Distributed** mode runs each batch as its own child execution, up to 10,000 at a time, and can read its list straight from S3. It can also accept some failures with `ToleratedFailurePercentage`.

## In production

**Keep data out of the state.** Input and output of a state are limited to 256 KiB. Pass an S3 path, not the rows.

**History limit.** One Standard execution can have at most 25,000 events. Long loops reach it. Split the work with Distributed Map or start a new execution.

**Redrive.** A failed Standard execution can be restarted from the failed step for 14 days. That saves you from running a two-hour Glue job again because a notification failed.

```bash
aws stepfunctions redrive-execution \
  --execution-arn arn:aws:states:us-east-1:123456789012:execution:orders-nightly:orders-2026-03-01
```

**Watch executions.** Alarm on the CloudWatch metrics `ExecutionsFailed` and `ExecutionsTimedOut`. An alarm also covers the case where your own alert state could not run.

**Versions.** Publish versions and point an alias at one, so that you can go back quickly.

> **Interview:** "Step Functions or Airflow?" Step Functions has no servers to run, is strong with AWS services and is billed by use. Airflow has calendar backfills, a wide set of operators and Python definitions, but an environment to operate. See [MWAA and DMS](#/08-aws/11-mwaa-dms).

## Common mistakes

- **No `.sync`.** Symptom: the check runs seconds after the job starts and reads old data. Fix: add `.sync` to the resource.
- **Retrying everything.** Symptom: a syntax error in the code runs five times and costs five times. Fix: retry named, temporary errors only.
- **Catch without Fail.** Symptom: the pipeline is green although an alert was sent. Fix: end the error path with a `Fail` state.
- **`States.DataLimitExceeded`.** Symptom: a state fails as soon as data grows. Fix: store the data in S3 and pass the key.
- **No timeout.** Symptom: an execution hangs for days. Fix: set `TimeoutSeconds` on the state machine and on callback tasks.

## Practice

```exercise
{"task":"Two independent Glue jobs, clean-orders and clean-payments, must both finish before the join job starts. Which state type do you use, and what happens if one of the two fails? Sketch the state.","hint":"The branches are different from each other, so it is not Map.","solution":"{\n  \"CleanBoth\": {\n    \"Type\": \"Parallel\",\n    \"Branches\": [\n      { \"StartAt\": \"Orders\", \"States\": { \"Orders\": {\n          \"Type\": \"Task\", \"Resource\": \"arn:aws:states:::glue:startJobRun.sync\",\n          \"Arguments\": { \"JobName\": \"clean-orders\" }, \"End\": true } } },\n      { \"StartAt\": \"Payments\", \"States\": { \"Payments\": {\n          \"Type\": \"Task\", \"Resource\": \"arn:aws:states:::glue:startJobRun.sync\",\n          \"Arguments\": { \"JobName\": \"clean-payments\" }, \"End\": true } } }\n    ],\n    \"Next\": \"JoinJob\"\n  }\n}","lang":"json"}
```

In that solution, if one branch fails, the whole Parallel state fails and the other branch is stopped. Add a `Catch` on the Parallel state to handle it.

## Check yourself

```quiz
[
{"q":"What does .sync change?","options":["The state waits until the job has finished","Two jobs run at the same time","Data is copied to another Region","The state machine becomes Express"],"answer":0,"why":"Without it, Step Functions continues as soon as the API accepts the request."},
{"q":"A failed step is caught, an alert is sent, and the next state is Succeed. What is wrong?","options":["Nothing","SNS cannot be used in a Catch","Alerts must come first","The execution shows success although the pipeline failed"],"answer":3,"why":"Monitoring looks at the execution status. The error path must end in Fail."},
{"q":"Which error is worth an automatic retry?","options":["A column name is misspelled","The role lacks a permission","Too many concurrent runs right now","The SQL is invalid"],"answer":2,"why":"It can go away by itself. The others fail the same way every time, so retrying only wastes time and money."},
{"q":"You need to pass 5 MB of rows between two states. What do you do?","options":["Raise the payload quota","Write them to S3 and pass the key","Use an Express workflow","Compress the ASL file"],"answer":1,"why":"The 256 KiB limit is a hard quota and is the same for Express."},
{"q":"Why is Express unsuitable for the nightly Glue pipeline?","options":["It cannot call AWS services","It has no Choice state","It ends after 5 minutes and does not support .sync jobs","It works only in one Region"],"answer":2,"why":"Express is for short, frequent work. A Glue job usually runs longer than 5 minutes."}
]
```

```cards
[
{"q":"What is ASL?","a":"Amazon States Language, the JSON language that defines a state machine."},
{"q":"Parallel or Map?","a":"Parallel for different branches, Map for the same steps on many items."},
{"q":"Longest Standard and Express executions?","a":"One year and five minutes."},
{"q":"Maximum input or output of a state?","a":"256 KiB."},
{"q":"What does redrive do?","a":"Restarts a failed Standard execution from the step that failed, within 14 days."},
{"q":"In JSONata, where is the task result?","a":"$states.result. The state input is $states.input."},
{"q":"How do you stop the same day running twice?","a":"Give the execution a name based on the date. A Standard execution name cannot be reused for 90 days after it ends."}
]
```

## Sources

- [Step Functions service quotas](https://docs.aws.amazon.com/step-functions/latest/dg/service-quotas.html)
- [Transforming data with JSONata](https://docs.aws.amazon.com/step-functions/latest/dg/transforming-data.html)
- [Start an AWS Glue job with Step Functions](https://docs.aws.amazon.com/step-functions/latest/dg/connect-glue.html)
- [Run Athena queries with Step Functions](https://docs.aws.amazon.com/step-functions/latest/dg/connect-athena.html)
- [Handling errors in Step Functions workflows](https://docs.aws.amazon.com/step-functions/latest/dg/concepts-error-handling.html)
