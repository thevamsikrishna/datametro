---
title: Airflow basics
level: intermediate
minutes: 40
summary: Write and run a first Airflow 3 Dag, pass small values between tasks, and explain which component does what.
---

## The problem

You know that your pipeline needs an orchestrator. A colleague sends you an Airflow file found on a blog. It imports `airflow.operators.python_operator`, uses `schedule_interval` and `execution_date`, and fails with errors on your machine.

The file was written for an old version. **This lesson describes Apache Airflow 3**, checked against the 3.4 documentation. Airflow 2 reached the end of its life in April 2026, but you will meet its code in many companies, so the differences are listed below.

## The main ideas

- A **Dag** is one pipeline: tasks, dependencies, and a schedule. You write it as a Python file. The current documentation spells it "Dag"; older texts write DAG.
- A **task** is one step in the Dag.
- An **operator** is a ready-made kind of task, for example "run this SQL" or "copy this file".
- A **Dag run** is one execution of the whole Dag, and a **task instance** is one task in one run.
- A **connection** stores the address and login of an outside system, so passwords stay out of the code.
- A **provider** is an extra package with operators for one system, such as Amazon, Google or Snowflake.

## What runs where

```flow
{"title":"Airflow 3 components","nodes":[{"id":"f","label":"Dag files (bundle)","col":0,"row":0,"detail":"Your Python files, in a folder or a Git repository. Airflow calls such a source a **Dag bundle**."},{"id":"dp","label":"Dag processor","col":1,"row":0,"detail":"Reads the files again and again and saves the structure of each Dag in the database."},{"id":"db","label":"Metadata database","col":2,"row":0,"detail":"Usually PostgreSQL. It stores Dags, runs, task states and connections."},{"id":"s","label":"Scheduler","col":2,"row":1,"detail":"Decides which runs and tasks are due, and hands tasks to the executor."},{"id":"w","label":"Worker","col":3,"row":1,"detail":"Runs your task code. In Airflow 3 it talks to the API server and has no direct access to the database."},{"id":"api","label":"API server","col":3,"row":0,"detail":"Serves the web page and the REST API. It replaces the webserver of Airflow 2."},{"id":"t","label":"Triggerer","col":4,"row":1,"detail":"Optional. It watches many waiting tasks cheaply, so they do not block workers."}],"edges":[["f","dp","read"],["dp","db","save"],["db","s","due tasks"],["s","w","run task"],["w","api","report state"],["api","db"],["w","t","defer"]]}
```

Your file is read many times and by several components. It is not run once from top to bottom like a script. This explains the most important rule: code at the top level of the file must be light. Database queries and API calls belong *inside* tasks.

## A first Dag

```python
from datetime import datetime, timedelta
from airflow.sdk import dag, task

@dag(
    schedule="0 2 * * *",                      # every day at 02:00 UTC
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["shop"],
)
def daily_orders():

    @task
    def extract() -> str:
        path = "/data/raw/orders.csv"
        # download the file and save it to `path`
        return path                            # small value: a path, not the data

    @task
    def transform(path: str) -> int:
        with open(path) as f:
            return sum(1 for _ in f) - 1       # rows without the header

    @task
    def report(rows: int):
        print(f"{rows} orders loaded")

    report(transform(extract()))

daily_orders()                                 # without this call the Dag does not exist
```

This style is called the **TaskFlow API**. `@task` turns a function into a task. When you pass the result of one task to another, Airflow creates the dependency for you.

The calls inside `daily_orders` do not run your code at that moment. They describe the graph. The functions run later, on a worker, each perhaps on a different machine. So a variable set in one task does not exist in the next, and neither does a local file, unless all workers share the disk.

You can mix in ready-made operators and set the order with `>>`:

```python
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

load = SQLExecuteQueryOperator(task_id="load", conn_id="warehouse", sql="sql/load_orders.sql")
cleanup = BashOperator(task_id="cleanup", bash_command="rm -f /data/tmp/*.csv")
load >> cleanup                                # cleanup waits for load
```

## XCom: passing small values

The returned values travel through **XCom**, short for cross-communication. By default they are stored in the metadata database, so they must be small: a path, a count, a date. Never return a large table. Write the data to storage and pass its location.

## Task states

A task instance moves through states such as `scheduled`, `queued`, `running`, `success`, `failed`, `up_for_retry` and `upstream_failed`. The last one means "I never ran, because something before me failed". When you look for a cause, open the `failed` task, not the many `upstream_failed` ones after it.

Try it here: run the graph, make a task fail, and see what happens to the tasks behind it.

```sim
{"name":"dag"}
```

## Trying it yourself

For learning, one command starts everything with a small SQLite database. Follow the official quick start to install it with its constraints file, which pins versions that work together. Airflow runs on Linux and macOS; on Windows use WSL2 or Docker.

```bash
airflow standalone                    # web page on http://localhost:8080
airflow dags list
airflow dags list-import-errors       # why is my Dag missing?
airflow dags test daily_orders        # run the whole Dag in one process
```

`airflow standalone` is not for production.

## Reading older code

| Airflow 2 | Airflow 3 |
|---|---|
| `from airflow.decorators import dag, task` | `from airflow.sdk import dag, task` |
| `from airflow import DAG` | `from airflow.sdk import DAG` |
| `airflow.operators.bash` | `airflow.providers.standard.operators.bash` |
| `schedule_interval=` | `schedule=` |
| `Dataset` | `Asset` |
| `execution_date` | `logical_date` |
| `catchup` on by default | `catchup` off by default |
| Webserver | API server |
| SubDAG | TaskGroup |

Tasks in Airflow 3 can no longer open a session to the metadata database. Code that did so must use the REST API or the Airflow Python client.

## In production

Real installations use PostgreSQL or MySQL for metadata and an **executor** that spreads tasks over machines: the CeleryExecutor uses a fixed group of workers, and the KubernetesExecutor starts one pod for each task. Many teams choose a managed service instead: Amazon MWAA, Astronomer, or Google's Managed Service for Apache Airflow, which was called Cloud Composer.

Keep logins in connections backed by a secrets manager. Keep the Dag files in Git. Give each Dag an owner, tags and a short description, because in a year there may be three hundred of them.

Push heavy work to other systems. A worker that starts a Spark job and waits uses little memory. A worker that loads a large file with pandas can take down its neighbours.

## Common mistakes

- **Queries at the top level of the file.** Symptom: slow Dag parsing and a loaded database, even when nothing runs. Fix: move the call into a task.
- **Forgetting to call the Dag function.** Symptom: the Dag does not appear and there is no error. Fix: add `daily_orders()` as the last line.
- **Returning a DataFrame.** Symptom: a huge metadata database or an XCom error. Fix: write a file and return its path.
- **Using local files between tasks.** Symptom: "file not found" on some runs. Fix: use object storage such as S3.
- **Copying Airflow 2 examples.** Symptom: import errors or missing variables such as `execution_date`. Fix: check the version at the top of the page and use `airflow.sdk`.

## Practice

```exercise
{"task":"Write an Airflow 3 Dag `daily_sales` that runs at 03:30 each day with two extract tasks (`orders`, `customers`) that run in parallel, then a `join` task that receives both paths.","hint":"Call both extract functions and pass both results into `join(...)`.","solution":"from datetime import datetime\nfrom airflow.sdk import dag, task\n\n@dag(schedule=\"30 3 * * *\", start_date=datetime(2026, 1, 1), catchup=False)\ndef daily_sales():\n    @task\n    def orders() -> str:\n        return \"s3://my-company-raw/orders/\"\n\n    @task\n    def customers() -> str:\n        return \"s3://my-company-raw/customers/\"\n\n    @task\n    def join(orders_path: str, customers_path: str):\n        print(\"joining\", orders_path, customers_path)\n\n    join(orders(), customers())\n\ndaily_sales()","lang":"python"}
```

```exercise
{"task":"This line stands at the top of a Dag file: `TABLES = run_query(\"SELECT name FROM config\")`. Explain what is wrong and suggest two fixes.","hint":"How often is the file read, and by which component?","solution":"The Dag processor reads the file again and again, so the query runs all day, slows parsing and breaks the Dag when the database is down.\nFix 1: read the list inside a task and create one task per table with dynamic task mapping (.expand).\nFix 2: keep the list in a small file in the same Git repository, which is quick to read.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Where should you import `dag` and `task` from in Airflow 3?","options":["airflow.sdk","airflow.operators.python_operator","airflow.contrib"],"answer":0,"why":"`airflow.sdk` is the public interface for Dag authors in Airflow 3. The other two are from old versions."},{"q":"What is a good value to return from a task?","options":["A DataFrame with a million rows","The path of the file it wrote","An open database connection"],"answer":1,"why":"XCom is for small values. Large data belongs in storage, and a connection cannot be moved to another process."},{"q":"Task C is `upstream_failed`. Where do you look for the error?","options":["In the log of task C","In the scheduler settings","In the failed task before C"],"answer":2,"why":"C never ran, so it has no useful log. The first `failed` task has the cause."},{"q":"Why must code at the top level of a Dag file be light?","options":["The file is parsed repeatedly, even when no run is due","Python limits the length of files","It is sent by email"],"answer":0,"why":"The Dag processor reads the files on a loop, so slow top-level code costs time all day."},{"q":"Which component serves the web page in Airflow 3?","options":["Triggerer","API server","Dag processor"],"answer":1,"why":"The API server serves the page and the REST API. In Airflow 2 this part was called the webserver."}]
```

```cards
[{"q":"What is an operator?","a":"A ready-made kind of task, for example BashOperator or SQLExecuteQueryOperator."},{"q":"What is a Dag run?","a":"One execution of a whole Dag."},{"q":"What is XCom?","a":"The way tasks pass small values to each other."},{"q":"What does the scheduler do?","a":"Decides which Dag runs and tasks are due and hands them to the executor."},{"q":"What does the triggerer do?","a":"Watches many waiting tasks at once so they do not occupy workers."},{"q":"What is a connection in Airflow?","a":"A stored address and login for an outside system, used by name in the code."},{"q":"What does upstream_failed mean?","a":"The task did not run because a task before it failed."},{"q":"Which command shows why a Dag is missing?","a":"`airflow dags list-import-errors`"}]
```

## Sources

- [Apache Airflow: architecture overview](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html)
- [Apache Airflow: upgrading to Airflow 3](https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html)
- [Apache Airflow: TaskFlow](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/taskflow.html)
- [Apache Airflow: quick start](https://airflow.apache.org/docs/apache-airflow/stable/start.html)
- [Apache Airflow: supported versions](https://airflow.apache.org/docs/apache-airflow/stable/installation/supported-versions.html)
