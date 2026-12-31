---
title: Dagster, Prefect, Step Functions, ADF and others
level: intermediate
minutes: 35
summary: Compare the main orchestrators by how they think about work, and pick one for a given team and platform.
---

## The problem

You join a new team and see that their pipelines run in Azure Data Factory. Your last team used Airflow. A friend praises Dagster, and an AWS colleague says Step Functions needs no servers at all.

It feels like four different worlds. In fact each tool answers the same questions: what runs, in which order, when, and what happens after a failure. If you know the questions, you can learn a new orchestrator in days instead of months.

So this lesson does not list every feature. It shows how each tool *thinks*, builds the same tiny pipeline in several of them, and gives you a way to choose.

## Three ways of thinking

**Task-based.** You describe steps and their order: "download, then clean, then load". Airflow, Prefect and Lakeflow Jobs work mainly like this.

**Asset-based.** You describe the *data* you want to exist and what it is made from: "the table `clean_orders` comes from `raw_orders`". The order follows from that. Dagster is built around this idea.

**State machine or visual flow.** You describe a flow chart in a configuration file or on a canvas. AWS Step Functions, Google Cloud Workflows and Azure Data Factory belong here.

```flow
{"title":"Which orchestrator fits? Start at the left","nodes":[{"id":"q1","label":"Where is the work?","col":0,"row":1,"detail":"The strongest factor is usually the platform you already use, because access rights, monitoring and billing are in place."},{"id":"q2","label":"One cloud, few steps","col":1,"row":0,"detail":"A handful of cloud services in a row, with little or no code of your own."},{"id":"q3","label":"All in Databricks","col":1,"row":1,"detail":"If almost all steps are notebooks, SQL or pipelines on one platform, its built-in tool is simplest."},{"id":"q4","label":"Many systems, Python","col":1,"row":2,"detail":"Dozens of sources, several teams, and engineers who like code and reviews."},{"id":"a1","label":"Step Functions, ADF","col":2,"row":0,"detail":"**AWS Step Functions**, **Azure Data Factory** or Fabric, **Google Cloud Workflows**. No servers to look after."},{"id":"a2","label":"Lakeflow Jobs","col":2,"row":1,"detail":"The Databricks scheduler. It handles tasks, branches, loops, retries and repairs of failed runs."},{"id":"a3","label":"Airflow, Dagster","col":2,"row":2,"detail":"**Airflow** for the largest choice of ready connections. **Dagster** when tables and their lineage come first. **Prefect** when you want plain Python with little ceremony."}],"edges":[["q1","q2"],["q1","q3"],["q1","q4"],["q2","a1"],["q3","a2"],["q4","a3"]]}
```

## The same pipeline, four times

The task: load orders, then build a daily total, every day at 02:00.

### Dagster

You define assets. Dagster sees the dependency in the function argument.

```python
import dagster as dg

@dg.asset
def raw_orders() -> list[dict]:
    return [{"order_id": 1, "amount": 40}, {"order_id": 2, "amount": 25}]

@dg.asset
def daily_total(raw_orders) -> int:            # the argument name is the dependency
    return sum(o["amount"] for o in raw_orders)

daily = dg.ScheduleDefinition(name="daily", cron_schedule="0 2 * * *",
                              target=[raw_orders, daily_total])
defs = dg.Definitions(assets=[raw_orders, daily_total], schedules=[daily])
```

The web page shows tables and when each was last built, not only green and red tasks. Dagster also supports **partitions**, one per day for instance, and **asset checks** for quality.

### Prefect

You add decorators to ordinary Python. `if` and `for` work as usual, and the graph appears while the code runs.

```python
from prefect import flow, task

@task(retries=3, retry_delay_seconds=60)
def load_orders():
    return [40, 25]

@flow
def daily_orders():
    amounts = load_orders()
    print("total", sum(amounts))

if __name__ == "__main__":
    daily_orders.serve(name="nightly", cron="0 2 * * *")
```

### AWS Step Functions

You write a **state machine** in JSON, in the Amazon States Language. Each state calls a service. A schedule comes from Amazon EventBridge Scheduler.

```json
{
  "StartAt": "LoadOrders",
  "States": {
    "LoadOrders": {
      "Type": "Task",
      "Resource": "arn:aws:states:::glue:startJobRun.sync",
      "Arguments": {"JobName": "load-orders"},
      "Retry": [{"ErrorEquals": ["States.ALL"], "IntervalSeconds": 60,
                 "MaxAttempts": 3, "BackoffRate": 2}],
      "Next": "BuildTotal"
    },
    "BuildTotal": {
      "Type": "Task",
      "Resource": "arn:aws:states:::lambda:invoke",
      "Arguments": {"FunctionName": "build-total"},
      "End": true
    }
  },
  "QueryLanguage": "JSONata"
}
```

The ending `.sync` means "wait until the Glue job is done". There are two types. **Standard** workflows run for up to a year and keep a full history. **Express** workflows run for up to five minutes, and since they work at least once, each step must be safe to repeat.

### Azure Data Factory

You draw a **pipeline** of **activities** on a canvas; it is stored as JSON. A Copy activity moves the data, other activities start Databricks or SQL, and a **trigger** starts the pipeline. It is strong at copying from many kinds of sources, including on-premises systems through a self-hosted integration runtime. Microsoft describes Data Factory in Fabric as the next generation of the service. See [the Azure track](#/09-azure/04-adf-basics).

## Side by side

| Tool | You write | Runs on | Strong at | Think about |
|---|---|---|---|---|
| Airflow | Python Dags | Your servers or a managed service | Many ready connections, large community | Several components to operate |
| Dagster | Python assets | Your servers or Dagster+ | Lineage, local testing, partitions | A new way of thinking |
| Prefect | Python functions | Your servers or Prefect Cloud | Fast start, dynamic flows | Fewer ready connections than Airflow |
| Step Functions | JSON or canvas | AWS | No servers, deep AWS links | AWS only, size limits on data between states |
| Data Factory | Canvas or JSON | Azure | Copying data, low code | Complex logic becomes hard to read |
| Google Cloud Workflows | YAML or JSON | Google Cloud | Joining services and APIs | Backfills are your own work |
| Lakeflow Jobs | Canvas, YAML or Python | Databricks | Work inside Databricks | Little reach outside it |

Names change, so check them when you read older articles. Databricks Workflows is now Lakeflow Jobs. Google Cloud Composer, the hosted Airflow, is now called Managed Service for Apache Airflow.

## How to choose

Ask these in order:

1. **Where does the work run already?** Staying on one platform saves the most effort.
2. **Who will maintain it?** Python engineers like code. A team of analysts may prefer a canvas.
3. **How many systems must it reach?** More systems favour Airflow.
4. **Do you need backfills by date?** Airflow and Dagster have them built in. In Step Functions or Workflows you build them.
5. **Who runs the orchestrator itself at night?** If nobody can, choose a managed or serverless one.

> **Interview:** If asked to compare two tools, name one thing the *other* tool does better. It shows that you have judged them and not only learned a favourite.

## In production

Many companies use two: a platform tool close to the work, and one orchestrator above it. For example, Airflow starts an ADF pipeline or a Databricks job and waits for its result. That is fine if the rule is clear: one tool owns the schedule and the end-to-end view.

Trouble starts when three tools each have their own schedule and depend on each other by time of day. Then you are back to cron with a nicer screen.

Keep your logic portable. If transformations live in SQL, dbt or Python packages, changing the orchestrator means rewriting thin wrappers. If they live inside canvas expressions, it means rewriting everything.

Put low-code pipelines in Git as well. Data Factory can be connected to a repository, and Step Functions definitions belong in infrastructure code.

## Common mistakes

- **Choosing by popularity.** Symptom: a small team spends its days looking after Airflow for five jobs. Fix: start with the platform's own tool.
- **Business logic in the canvas.** Symptom: a pipeline of nested loops that nobody dares to touch. Fix: move the logic to SQL or Python and call it.
- **Passing data through the orchestrator.** Symptom: "payload too large" errors. Step Functions allows 256 KiB between states. Fix: pass a storage path.
- **Express workflows for steps that must not repeat.** Symptom: double bookings. Fix: use Standard, or make the step idempotent.
- **Two tools with separate schedules.** Symptom: one starts before the other is done. Fix: let one call the other and wait.

## Practice

```exercise
{"task":"Choose an orchestrator and give two reasons for each: (a) a start-up on AWS with four Glue jobs and one engineer, (b) a bank with 200 pipelines over Oracle, SAP, S3 and Snowflake, (c) a team whose work is all notebooks and SQL in Databricks.","hint":"Use the five questions. Who maintains it, and how many systems must it reach?","solution":"(a) Step Functions: nothing to operate, and it calls Glue directly.\n(b) Airflow, probably managed: many ready connections, backfills by date, code review for many teams.\n(c) Lakeflow Jobs: it is where the work already runs, with access rights and compute in place.\nOther answers can be right if your reasons fit the situation.","lang":"text"}
```

```exercise
{"task":"Add a third asset `big_orders` to the Dagster example. It keeps only orders with an amount above 30. What does Dagster need to know to place it correctly?","hint":"Name the function argument after the asset it depends on.","solution":"@dg.asset\ndef big_orders(raw_orders) -> list[dict]:\n    return [o for o in raw_orders if o[\"amount\"] > 30]\n\n# Dagster only needs the argument name `raw_orders`. Add big_orders to the\n# lists in Definitions and in the schedule's target. It can then run next to\n# daily_total, because neither depends on the other.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"What is the main idea of Dagster?","options":["Drawing flow charts on a canvas","Describing the data assets that should exist and what they are made from","Running each task in a new virtual machine"],"answer":1,"why":"Assets come first and the order follows from their dependencies. A canvas is the style of ADF."},{"q":"Which Step Functions type fits a workflow that runs for three hours?","options":["Standard","Express","Neither"],"answer":0,"why":"Express workflows end after five minutes. Standard workflows can run for up to a year."},{"q":"Why must steps in an Express workflow be idempotent?","options":["Express is slower","Express cannot call Lambda","An execution may run more than once"],"answer":2,"why":"Express works at least once, so a repeat has to do no harm."},{"q":"All your transformations are SQL in a dbt project. What does that mean for changing orchestrators?","options":["It is easy, because the logic is not tied to the tool","It is impossible","You must rewrite all SQL"],"answer":0,"why":"The orchestrator only starts dbt. Logic inside canvas expressions would have to be rewritten."},{"q":"Airflow starts a Databricks job and waits for it. Is that a bad design?","options":["Yes, never use two tools","Yes, Databricks cannot be started from outside","No, if one tool owns the schedule and the overall view"],"answer":2,"why":"Using a platform tool under a general orchestrator is common. The problem is two separate schedules that only meet by time."}]
```

```cards
[{"q":"Task-based or asset-based?","a":"Task-based tools describe steps in order. Asset-based tools describe the data that should exist and derive the order."},{"q":"What is a state machine in Step Functions?","a":"A JSON description of states and the moves between them, run by AWS."},{"q":"Standard and Express workflows?","a":"Standard: up to one year, exactly-once steps, full history. Express: up to five minutes, at least once."},{"q":"What is an ADF trigger?","a":"The object that starts a pipeline, for example on a schedule."},{"q":"New name of Databricks Workflows?","a":"Lakeflow Jobs."},{"q":"New name of Google Cloud Composer?","a":"Managed Service for Apache Airflow."},{"q":"How do you keep pipelines portable?","a":"Keep the logic in SQL, dbt or Python packages and let the orchestrator only call it."}]
```

## Sources

- [Dagster: assets](https://docs.dagster.io/guides/build/assets/defining-assets)
- [Prefect: create deployments](https://docs.prefect.io/v3/how-to-guides/deployments/create-deployments)
- [AWS Step Functions: choosing the workflow type](https://docs.aws.amazon.com/step-functions/latest/dg/choosing-workflow-type.html)
- [Azure Data Factory: pipelines and activities](https://learn.microsoft.com/en-us/azure/data-factory/concepts-pipelines-activities)
- [Google Cloud Workflows: overview](https://docs.cloud.google.com/workflows/docs/overview)
- [Databricks: Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/)
