---
title: Why orchestration
level: beginner
minutes: 25
summary: Explain what an orchestrator does that a timer cannot, and describe a pipeline as a set of tasks with dependencies.
---

## The problem

A small shop has three scripts. `extract.py` downloads yesterday's orders. `transform.py` cleans them. `report.py` emails a summary to the owner. They run on a server with **cron**, a program that starts commands at fixed times:

```text
0 1 * * *   python extract.py
30 1 * * *  python transform.py
0 2 * * *   python report.py
```

This says: 01:00, 01:30 and 02:00 each night. It works for months. Then sales grow, and one night the download needs 45 minutes instead of 20. At 01:30 the second script starts anyway. It finds the *old* file, cleans it without complaint, and at 02:00 the owner receives a report with the wrong day in it.

No error appeared anywhere. Each script did its job. What was missing is somebody who knows that these three scripts belong together.

## What an orchestrator is

An **orchestrator** is a program that runs the steps of a pipeline in the right order, at the right time, and keeps a record of what happened.

Think of a conductor in an orchestra. The conductor plays no instrument. In the same way, a good orchestrator does not process the data itself. It tells the database, the Spark cluster or the Python script when to start, waits for the result, and decides what comes next.

You describe the pipeline as **tasks** and **dependencies**. A task is one piece of work. A dependency says "this one waits for that one".

```flow
{"title":"The shop pipeline as tasks and dependencies","nodes":[{"id":"o","label":"extract_orders","col":0,"row":0,"detail":"Downloads yesterday's orders. It needs nothing before it, so it can start at once."},{"id":"c","label":"extract_customers","col":0,"row":2,"detail":"Independent of the orders, so both downloads run **at the same time**."},{"id":"j","label":"join","col":1,"row":1,"detail":"Waits until both downloads have succeeded. If one fails, it does not start."},{"id":"q","label":"check","col":2,"row":1,"detail":"Tests the result: are there rows, are the amounts positive? A failure here protects the report."},{"id":"p","label":"publish","col":3,"row":1,"detail":"Sends the report. It only runs when everything before it was fine."}],"edges":[["o","j"],["c","j"],["j","q"],["q","p"]]}
```

Such a picture is called a **DAG**, a directed acyclic graph. *Directed* means that the arrows have a direction. *Acyclic* means that no path leads back to its start. If A waits for B and B waits for A, neither can ever begin.

## What you get

- **Order by result, not by clock.** The next task starts when the previous one *succeeded*, not when you guess that it is done.
- **Retries.** A short network problem is tried again after a few minutes, without waking anyone.
- **Parallel work.** Tasks that do not depend on each other run together.
- **History and logs.** You can see each run, how long it took and what it printed.
- **Alerts.** Someone is told when a run fails or takes too long.
- **Reruns for the past.** You can run last Tuesday again. This is called a **backfill**.

## Worked example

This small simulation compares both ways of working. In the last run, the download takes 45 minutes and also fails twice before it works.

```python
def at(m): return f"{m // 60:02d}:{m % 60:02d}"

def cron(extract_minutes):
    """Three crontab lines at 01:00, 01:30 and 02:00. Nobody checks anything."""
    ready = 60 + extract_minutes
    fresh = ready <= 90
    print(f"cron:  extract ends {at(ready)}, transform starts 01:30 -> report uses "
          + ("today's data" if fresh else "YESTERDAY'S data, no error"))

def orchestrated(extract_minutes, fails=0):
    clock = 60
    for name, length in [("extract", extract_minutes), ("transform", 20), ("report", 5)]:
        tries = fails if name == "extract" else 0
        clock += tries * (2 + 5)              # each failed try costs 2 min + 5 min wait
        clock += length
        print(f"  {name} ok at {at(clock)}" + (f" after {tries} retries" if tries else ""))

cron(20); cron(45)
print("orchestrated, slow extract and two failures:")
orchestrated(45, fails=2)
```

```output
cron:  extract ends 01:20, transform starts 01:30 -> report uses today's data
cron:  extract ends 01:45, transform starts 01:30 -> report uses YESTERDAY'S data, no error
orchestrated, slow extract and two failures:
  extract ok at 01:59 after 2 retries
  transform ok at 02:19
  report ok at 02:24
```

The orchestrated report is 24 minutes later than planned, and it is right. With cron it was on time and wrong. People can live with a late report. A wrong one that looks right leads to bad decisions, and it costs trust that takes months to earn back.

Next, how does an orchestrator know what may run now? It repeats one question: "which tasks have all their dependencies finished?" Python can do this with its standard library:

```python
from graphlib import TopologicalSorter, CycleError

# task: the tasks it waits for
dag = {"extract_orders": [], "extract_customers": [],
       "join": ["extract_orders", "extract_customers"],
       "check": ["join"], "publish": ["check"]}
ts = TopologicalSorter(dag)
ts.prepare()
while ts.is_active():
    ready = sorted(ts.get_ready())
    print("can run now:", ready)
    ts.done(*ready)

try:
    list(TopologicalSorter({"a": ["b"], "b": ["a"]}).static_order())
except CycleError as e:
    print("not a DAG:", e.args[1])
```

```output
can run now: ['extract_customers', 'extract_orders']
can run now: ['join']
can run now: ['check']
can run now: ['publish']
not a DAG: ['a', 'b', 'a']
```

The two downloads appear together, so they can run in parallel. The last line shows that a circle is refused.

## When a timer is enough

You do not need an orchestrator for everything. One script that runs once a day and depends on nothing is fine with cron, or with a cloud scheduler. Add a log and an alert, and leave it there.

Signs that you have outgrown it:

- One job waits for another, and you leave "enough" time between them.
- You add `sleep` commands, or files named `done.txt`.
- Nobody can say quickly whether last night's run worked.
- Repairing a missed day means editing dates in a script.

> **Interview:** "Why not just use cron?" Do not say that cron is old. Say that it knows only the time. It does not know dependencies, results, retries or history.

## The tools

Apache Airflow is the most widely known open source orchestrator and is written in Python. Dagster and Prefect are newer alternatives. Clouds have their own services: AWS Step Functions, Azure Data Factory, Google Cloud Workflows. Databricks has Lakeflow Jobs. The ideas are the same in all of them, so learning one makes the next easier. The next lessons use [Airflow](#/07-orchestration-quality/02-airflow-basics), followed by a [comparison](#/07-orchestration-quality/05-other-orchestrators).

## In production

A company may have hundreds of pipelines, owned by different teams. At that size, some habits matter more than the tool:

- Each pipeline has an **owner** and a description of who uses its output.
- Each pipeline has a **deadline**, such as "ready by 07:00", and an alert that fires when it is at risk.
- Pipeline code is in Git and reaches production through a review, like any other code.
- Every task can be run twice without harm. This is called idempotence, and it is what makes automatic retries safe. It has [its own lesson](#/07-orchestration-quality/07-idempotency-recovery).

The orchestrator becomes a critical system itself. If it is down, nothing runs, so it needs its own monitoring from outside. Keep heavy work out of it: the orchestrator starts a Spark job, but it does not load ten million rows into its own memory.

## Common mistakes

- **Gaps in time instead of dependencies.** Symptom: a slow night gives a wrong report without an error. Fix: connect the tasks.
- **One giant task.** Symptom: a failure in the last minute repeats two hours of work. Fix: split at natural points, such as download, load, check and publish.
- **Far too many tiny tasks.** Symptom: a graph nobody can read, and more waiting than working. Fix: join steps that always succeed or fail together.
- **Retrying a task that adds rows.** Symptom: duplicates after a retry. Fix: make the task replace its output rather than append.
- **Alerting nobody.** Symptom: users find the failure first. Fix: send alerts to a channel with a named owner.

## Practice

```exercise
{"task":"Draw the tasks and dependencies for this: download weather, download sales, join both, train a forecast, check the forecast, publish it, and email the team if publishing worked. Which tasks can run in parallel?","hint":"For each task ask: what must be finished before this can start?","solution":"download_weather  -> join\ndownload_sales    -> join\njoin -> train -> check -> publish -> email_team\n\nParallel: the two downloads. Everything else waits for the step before it.","lang":"text"}
```

```exercise
{"task":"Extend the `topo.py` example: add a task `archive` that needs only `extract_orders`. At which step can it run, and what runs with it?","hint":"Add one entry to the dictionary and run it again.","solution":"dag[\"archive\"] = [\"extract_orders\"]\n\n# Output:\n# can run now: ['extract_customers', 'extract_orders']\n# can run now: ['archive', 'join']\n# can run now: ['check']\n# can run now: ['publish']\n# It runs next to `join`, because extract_orders is all it needs.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"What is the main weakness of three cron lines with 30 minute gaps?","options":["Cron cannot run Python","The next step starts even when the previous one is late or has failed","Cron cannot run at night"],"answer":1,"why":"Cron knows the time only. It can run any program at any hour, but it never looks at results."},{"q":"What does acyclic mean in DAG?","options":["No path leads back to its start","All tasks run in one line","The pipeline runs only once"],"answer":0,"why":"A circle would make tasks wait for each other for ever. A DAG may branch and may run each day."},{"q":"Two tasks have no dependency between them. What may the orchestrator do?","options":["Refuse the pipeline","Run them in alphabetical order only","Run them at the same time"],"answer":2,"why":"Without a dependency there is no required order, so they can run in parallel."},{"q":"What should a good orchestrator not do?","options":["Keep a history of runs","Process large data in its own memory","Retry failed tasks"],"answer":1,"why":"It should start and watch the work. Heavy processing belongs in a database, Spark or another engine."},{"q":"When is cron a reasonable choice?","options":["One independent script with logging and an alert","A pipeline with ten dependent steps","A pipeline that needs frequent backfills"],"answer":0,"why":"A single independent job gains little from an orchestrator. Dependencies and backfills are what orchestrators are for."}]
```

```cards
[{"q":"What is an orchestrator?","a":"A program that runs pipeline steps in the right order at the right time and records what happened."},{"q":"What is a task?","a":"One piece of work in a pipeline, such as downloading a file or running a query."},{"q":"What is a DAG?","a":"A directed acyclic graph: tasks joined by arrows, with no circles."},{"q":"What is cron?","a":"A program that starts commands at fixed times. It knows nothing about dependencies or results."},{"q":"What is a backfill?","a":"Running a pipeline for past dates, for example after a repair."},{"q":"Why split a pipeline into tasks?","a":"So a failure repeats only the failed part, and independent parts can run together."}]
```

## Sources

- [Apache Airflow: what is Airflow](https://airflow.apache.org/docs/apache-airflow/stable/index.html)
- [Apache Airflow: Dags](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html)
- [Python documentation: graphlib](https://docs.python.org/3/library/graphlib.html)
