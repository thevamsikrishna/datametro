---
title: Data Factory basics
level: intermediate
minutes: 35
summary: Build, parameterise, schedule and debug a Data Factory pipeline that copies a table from Azure SQL to the data lake.
---

## The problem

Every night someone at BrewBox exports yesterday's orders from the database, renames the file and uploads it to the lake. When that person is ill, the report is empty. When the database is busy, the export fails and nobody notices until 9 a.m.

You could write a Python script and run it with cron. Then you need a server to run it, a place for passwords, retries, logs and alerts. **Azure Data Factory** (ADF) is a managed service that supplies all of that. You describe what to copy, in what order and when. Azure runs it.

> **Note:** Microsoft now calls Data Factory in Fabric the "next generation" of ADF and tells people who are new to data integration to start there. ADF itself is supported and very widely used. The ideas in this lesson carry over: pipelines, activities and the expression language are nearly the same in Fabric. The end of the lesson lists the differences.

## The six building blocks

| Piece | Plain meaning | BrewBox example |
| --- | --- | --- |
| Linked service | A saved connection | How to reach the orders database |
| Dataset | A pointer to data inside a connection | The table `sales.orders`, or a Parquet folder |
| Activity | One step | Copy, look up a value, run a notebook |
| Pipeline | A group of activities | "Load orders" |
| Trigger | What starts it | Every day at 02:00 |
| Integration runtime (IR) | The compute that does the work | Azure's own, or a machine in your office |

```flow
{"title":"How the pieces fit","nodes":[{"id":"trg","label":"Trigger","col":0,"row":0,"detail":"Starts a pipeline run and passes values in, such as the start of the time window."},{"id":"pl","label":"Pipeline","col":1,"row":0,"detail":"Holds the activities and their order. Each execution has its own **run ID**."},{"id":"cp","label":"Copy activity","col":2,"row":0,"detail":"Reads from a source dataset and writes to a sink dataset. It does no business logic."},{"id":"dsa","label":"Dataset: orders table","col":2,"row":1,"detail":"Says **which** table. It refers to a linked service for **how** to connect."},{"id":"dsb","label":"Dataset: Parquet folder","col":3,"row":1,"detail":"Says which container, folder and format. Folder names can be parameters."},{"id":"lsa","label":"Linked service: SQL","col":2,"row":2,"detail":"Server, database and how to sign in. Uses the managed identity, so there is no password."},{"id":"lsb","label":"Linked service: lake","col":3,"row":2,"detail":"The storage account address."},{"id":"ir","label":"Integration runtime","col":4,"row":0,"detail":"The compute that moves the bytes. A **self-hosted** one runs on your own Windows machine to reach private networks."}],"edges":[["trg","pl","starts"],["pl","cp","runs"],["cp","dsa","source"],["cp","dsb","sink"],["dsa","lsa","uses"],["dsb","lsb","uses"],["cp","ir","executes on"]]}
```

There are three integration runtime types:

- **Azure IR**: managed by Azure, for cloud sources. The default.
- **Self-hosted IR**: software you install on a Windows machine inside your network. It calls out to Azure, so you do not open an inbound port. Use it for on-premises databases.
- **Azure-SSIS IR**: runs old SSIS packages.

## Worked example: orders to the lake

You normally draw pipelines in **ADF Studio** in the browser. Behind the drawing is JSON, and JSON is what Git stores and what reviewers read. So learn to read it.

First the source connection. The factory's managed identity signs in, so there is no password:

```json
{
  "name": "ls_sql_orders",
  "properties": {
    "type": "AzureSqlDatabase",
    "typeProperties": {
      "server": "sql-brewbox-dev.database.windows.net",
      "database": "orders",
      "encrypt": "mandatory",
      "trustServerCertificate": false,
      "authenticationType": "SystemAssignedManagedIdentity"
    }
  }
}
```

The database must know that identity. An Entra administrator of the server runs this once:

```sql
CREATE USER [adf-brewbox-dev] FROM EXTERNAL PROVIDER;
ALTER ROLE db_datareader ADD MEMBER [adf-brewbox-dev];
```

Now a sink dataset with a **parameter**, so one dataset can serve any folder:

```json
{
  "name": "ds_lake_parquet",
  "properties": {
    "type": "Parquet",
    "linkedServiceName": { "referenceName": "ls_lake", "type": "LinkedServiceReference" },
    "parameters": { "folder": { "type": "string" } },
    "typeProperties": {
      "location": {
        "type": "AzureBlobFSLocation",
        "fileSystem": "raw",
        "folderPath": { "value": "@dataset().folder", "type": "Expression" }
      },
      "compressionCodec": "snappy"
    }
  }
}
```

And the pipeline. It takes one date and copies the orders of that date:

```json
{
  "name": "pl_load_orders",
  "properties": {
    "parameters": { "load_date": { "type": "string" } },
    "activities": [
      {
        "name": "Copy orders",
        "type": "Copy",
        "policy": { "timeout": "0.01:00:00", "retry": 2, "retryIntervalInSeconds": 120 },
        "typeProperties": {
          "source": {
            "type": "AzureSqlSource",
            "sqlReaderQuery": {
              "value": "SELECT order_id, customer_id, amount, status, ordered_at FROM sales.orders WHERE ordered_at >= '@{pipeline().parameters.load_date}' AND ordered_at < '@{formatDateTime(addDays(pipeline().parameters.load_date, 1), 'yyyy-MM-dd')}'",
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
                "value": "@concat('orders/load_date=', pipeline().parameters.load_date)",
                "type": "Expression"
              }
            }
          }
        ]
      }
    ]
  }
}
```

The date filter uses `>=` start and `<` next day. `BETWEEN` would either miss or double count rows around midnight.

The `policy` block matters. By default an activity has **0 retries** and a **12-hour** timeout. A hung query could block the night. Always set both.

## The expression language

Any field can be computed. An expression starts with `@`. Inside a longer string, use `@{...}`.

| You want | Expression |
| --- | --- |
| A pipeline parameter | `@pipeline().parameters.load_date` |
| This run's ID | `@pipeline().RunId` |
| Yesterday (UTC) | `@formatDateTime(addDays(utcNow(), -1), 'yyyy-MM-dd')` |
| Rows copied by an earlier step | `@activity('Copy orders').output.rowsCopied` |
| Join strings | `@concat('orders/', pipeline().RunId)` |
| First row of a lookup | `@activity('Get watermark').output.firstRow.value` |

A **parameter** is fixed when the run starts. A **variable** can be changed by an activity during the run.

`utcNow()` looks handy for the date but causes trouble. If you rerun Tuesday's failed load on Wednesday, it computes the wrong day. Pass the date in as a parameter from the trigger.

## Order and failure

Activities with no link between them run in parallel. A dependency says when the next one starts: **Succeeded**, **Failed**, **Skipped** or **Completed** (either way).

```json
{
  "name": "Tell the team",
  "type": "WebActivity",
  "dependsOn": [
    { "activity": "Copy orders", "dependencyConditions": [ "Failed" ] }
  ],
  "typeProperties": {
    "url": "https://example.com/hooks/data-alerts",
    "method": "POST",
    "body": {
      "value": "@json(concat('{\"run\":\"', pipeline().RunId, '\"}'))",
      "type": "Expression"
    }
  }
}
```

> **Warning:** If the only thing after a failed activity is a Failed handler and that handler succeeds, the pipeline can finish as **Succeeded**. The error was "handled". Add a Fail activity at the end of the error path so the run is marked as failed.

## Triggers

- **Schedule**: fires at clock times. It starts the run and forgets it. No past dates.
- **Tumbling window**: fires once for every fixed slice of time, remembers each slice and can run past ones. It can retry and wait for other windows. Best for daily and hourly loads.
- **Storage event**: fires when a file arrives or is deleted.
- **Custom event**: fires on an Event Grid message.

```json
{
  "name": "tr_daily_orders",
  "properties": {
    "type": "TumblingWindowTrigger",
    "typeProperties": {
      "frequency": "Hour",
      "interval": 24,
      "startTime": "2026-12-01T00:00:00Z",
      "delay": "02:00:00",
      "maxConcurrency": 3,
      "retryPolicy": { "count": 2, "intervalInSeconds": 300 }
    },
    "pipeline": {
      "pipelineReference": { "referenceName": "pl_load_orders", "type": "PipelineReference" },
      "parameters": {
        "load_date": {
          "type": "Expression",
          "value": "@{formatDateTime(trigger().outputs.windowStartTime, 'yyyy-MM-dd')}"
        }
      }
    }
  }
}
```

With `startTime` in the past, the trigger creates a run for each missed day, three at a time. That is a **backfill** with no extra code. Frequency and interval cannot be changed after the trigger is created.

```steps
{"title":"Finding out why a run failed","steps":[{"title":"Open Monitor","text":"Find the pipeline run and check its **parameters** first. A wrong date explains many failures."},{"title":"Open the activity","text":"The red activity has an error code and a message. Read the innermost message: the first line is often generic."},{"title":"Look at input and output","text":"The input shows the SQL **after** expressions were filled in. Paste it into a query tool and run it."},{"title":"Fix, then rerun from failure","text":"You can rerun from the failed activity, so finished copies are not repeated."}]}
```

## In production

- **Publish is a separate act.** Saving to Git does not change what runs. Triggers use the published version, and a trigger must be started.
- **Copy, do not transform.** Use Copy for movement. Put business logic in Spark or SQL, where it can be tested. ADF also has mapping data flows, a visual way to build Spark transformations. They suit teams that prefer not to code.
- **What is billed**: activity runs, copy compute (Data Integration Unit hours on the Azure IR), data flow compute and self-hosted hours. A loop of 5,000 tiny copies is dearer than a few big ones. See the [pricing page](https://azure.microsoft.com/pricing/details/data-factory/).
- **Time zones.** Tumbling windows and `utcNow()` are in UTC. A "day" in India starts at 18:30 UTC the evening before.

**If you move to Fabric Data Factory**: there are no datasets, linked services become connections, no integration runtimes to manage, no Publish button, and the self-hosted IR's role is played by the on-premises data gateway. As of December 2026 the comparison page still lists SSIS and managed virtual networks as "to be determined".

## Common mistakes

- **Dates from `utcNow()`.** Symptom: reruns load the wrong day. Fix: pass the window start from the trigger.
- **No retry set.** Symptom: one short network problem fails the night. Fix: retry 2 or 3 with a delay on Copy and Lookup.
- **Changes saved but not published.** Symptom: debug works, the schedule runs old logic. Fix: publish, then check the trigger is started.
- **One dataset per table.** Symptom: hundreds of near-identical datasets. Fix: one parameterised dataset per format.
- **Error path hides the failure.** Symptom: the alert fires but the run shows green. Fix: end the error path with a Fail activity.

## Practice

```exercise
{"task":"Write an expression for the folder `payments/year=2026/month=12/day=01` from a parameter `load_date` that holds `2026-12-01`.","hint":"formatDateTime accepts a string date. Use it three times inside concat, with 'yyyy', 'MM' and 'dd'.","solution":"@concat(\n  'payments/year=', formatDateTime(pipeline().parameters.load_date, 'yyyy'),\n  '/month=', formatDateTime(pipeline().parameters.load_date, 'MM'),\n  '/day=', formatDateTime(pipeline().parameters.load_date, 'dd')\n)","lang":"text"}
```

```exercise
{"task":"Add an activity after `Copy orders` that fails the run when zero rows were copied. Write its JSON using an If Condition with a Fail activity inside.","hint":"The condition is `@equals(activity('Copy orders').output.rowsCopied, 0)`.","solution":"{\n  \"name\": \"Check rows\",\n  \"type\": \"IfCondition\",\n  \"dependsOn\": [ { \"activity\": \"Copy orders\", \"dependencyConditions\": [ \"Succeeded\" ] } ],\n  \"typeProperties\": {\n    \"expression\": {\n      \"value\": \"@equals(activity('Copy orders').output.rowsCopied, 0)\",\n      \"type\": \"Expression\"\n    },\n    \"ifTrueActivities\": [\n      {\n        \"name\": \"No rows\",\n        \"type\": \"Fail\",\n        \"typeProperties\": {\n          \"message\": \"No orders found for this date\",\n          \"errorCode\": \"EMPTY_LOAD\"\n        }\n      }\n    ]\n  }\n}","lang":"json"}
```

## Check yourself

```quiz
[{"q":"Which piece holds the server name and the sign-in method?","options":["Dataset","Linked service","Trigger","Pipeline"],"answer":1,"why":"The linked service is the connection. A dataset points to data inside that connection."},{"q":"What is the default number of retries on an activity?","options":["0","1","3"],"answer":0,"why":"None. The default timeout is 12 hours, so set both yourself."},{"q":"You need to load each of the last 30 days, one run per day. Which trigger fits?","options":["Schedule trigger","Storage event trigger","Tumbling window trigger"],"answer":2,"why":"Only tumbling windows support past periods. A schedule trigger works from now onwards."},{"q":"The source is an Oracle database in your office with no public address. What do you need?","options":["An Azure IR in the nearest region","A self-hosted IR inside the office network","A storage event trigger"],"answer":1,"why":"The Azure IR cannot see a private network. A self-hosted IR runs inside it and connects outwards to Azure."},{"q":"Debug runs work, but last night's scheduled run used yesterday's logic. Why?","options":["The IR caches pipelines for a day","Expressions are only evaluated once","The dataset is read-only","The change was saved to Git but not published"],"answer":3,"why":"Debug uses the editor's version. Triggers use the published one."}]
```

```cards
[{"q":"Linked service versus dataset","a":"How to connect, versus which data."},{"q":"Self-hosted IR","a":"Copy software on your own Windows machine that reaches private networks."},{"q":"Four dependency conditions","a":"Succeeded, Failed, Skipped, Completed."},{"q":"Parameter versus variable","a":"A parameter is fixed at the start. A variable can change during the run."},{"q":"Tumbling window trigger","a":"One run for every fixed slice of time, with memory, retries and backfill."},{"q":"Default activity timeout","a":"12 hours."},{"q":"@{...} versus @...","a":"@{...} puts a value inside a longer string. @... makes the whole field an expression."}]
```

## Sources

- [Pipelines and activities](https://learn.microsoft.com/en-us/azure/data-factory/concepts-pipelines-activities)
- [Pipeline execution and triggers](https://learn.microsoft.com/en-us/azure/data-factory/concepts-pipeline-execution-triggers)
- [Tumbling window triggers](https://learn.microsoft.com/en-us/azure/data-factory/how-to-create-tumbling-window-trigger)
- [Azure SQL Database connector](https://learn.microsoft.com/en-us/azure/data-factory/connector-azure-sql-database)
- [Integration runtime](https://learn.microsoft.com/en-us/azure/data-factory/concepts-integration-runtime)
- [Data Factory in Fabric and Azure compared](https://learn.microsoft.com/en-us/fabric/data-factory/compare-fabric-data-factory-and-azure-data-factory)
