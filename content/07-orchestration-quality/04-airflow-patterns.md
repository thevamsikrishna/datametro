---
title: Airflow patterns for production
level: advanced
minutes: 45
summary: Use retries, timeouts, deferrable sensors, pools, task mapping and alerts so that Airflow Dags survive real conditions.
---

## The problem

Your first Dag runs well. A year later there are eighty, and new troubles appear.

Six tasks wait for files that arrive late, and each holds a worker while doing nothing. The real work cannot start. A partner API is slow, forty tasks call it at once, and the partner blocks your account. One task has been "running" for nine hours, and nobody noticed. And somebody has copied the same Dag thirty times, once for each table.

None of these are errors in the logic. They are missing patterns. This lesson collects the ones that matter most in Airflow 3.

## Retries that help

Most failures are short: a lost connection, a busy service. Waiting and trying again repairs them. But if forty tasks all retry after exactly five minutes, they hit the weak service together again. So the wait should grow each time, up to a limit, with some randomness. This is **exponential backoff with jitter**:

```python
import random
random.seed(7)

def waits(retries, base=60, cap=900):
    """Exponential backoff with a cap, plus random jitter."""
    for n in range(retries):
        full = min(cap, base * 2 ** n)
        yield full, round(random.uniform(full / 2, full))

for n, (full, actual) in enumerate(waits(6), 1):
    print(f"retry {n}: up to {full:>3} s, this task waits {actual} s")
```

```output
retry 1: up to  60 s, this task waits 40 s
retry 2: up to 120 s, this task waits 69 s
retry 3: up to 240 s, this task waits 198 s
retry 4: up to 480 s, this task waits 257 s
retry 5: up to 900 s, this task waits 691 s
retry 6: up to 900 s, this task waits 615 s
```

Airflow has this built in:

```python
from datetime import timedelta

default_args = {
    "retries": 4,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": 2.0,          # multiplier; older versions take True
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(hours=1),   # end a hanging attempt
}
```

`execution_timeout` matters as much as the retries. Without it, a task that hangs never fails, so it is never retried and nobody is told.

Do not retry what cannot succeed. A wrong password or a missing column fails the same way each time. In your own code, raise `AirflowFailException` for such cases to fail at once.

## Waiting without blocking

A **sensor** is a task that waits for something, such as a file or a finished job. In its simplest form it occupies a worker slot the whole time. There are two better ways:

- `mode="reschedule"`: the sensor checks, gives its slot back, and is started again later. Good for checks every few minutes.
- `deferrable=True`: the task hands its waiting to the **triggerer**, one process that can watch a great many waits at once. Good for long waits. The operator must support it.

```python
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

wait_for_file = S3KeySensor(
    task_id="wait_for_file",
    bucket_name="my-company-raw",
    bucket_key="orders/{{ ds }}/_SUCCESS",
    deferrable=True,
    poke_interval=60,                 # seconds between checks
    timeout=6 * 60 * 60,              # give up after 6 hours
)
```

Always set `timeout`, and wait for a marker file such as `_SUCCESS` rather than the data file, which may still be uploading.

```flow
{"title":"What a deferrable task does","nodes":[{"id":"w1","label":"Worker","col":0,"row":0,"detail":"Starts the task, for example submits a Spark job or begins to wait for a file. This takes seconds."},{"id":"t","label":"Triggerer","col":1,"row":0,"detail":"Waits with small asynchronous checks. The worker slot is **free** during this time."},{"id":"w2","label":"Worker again","col":2,"row":0,"detail":"When the event happens, the task returns to a worker, finishes its last steps and succeeds."},{"id":"o","label":"Other tasks","col":1,"row":1,"detail":"They use the free slot in the meantime."}],"edges":[["w1","t","defer"],["t","w2","event"],["w1","o","slot is free"]]}
```

## Protecting weak systems with pools

A **pool** limits how many tasks may run at once for a chosen group. Create a pool `partner_api` with 3 slots on the web page or the command line, then assign it:

```python
@task(pool="partner_api")
def fetch(page: int): ...
```

Now at most three such tasks run at the same time, across *all* Dags. The rest wait in the queue. This is different from `max_active_runs`, which limits runs of one Dag, and `max_active_tasks`, which limits the tasks within a Dag.

## One pattern, many tables

Do not copy a Dag for each table. With **dynamic task mapping**, a task is multiplied at run time:

```python
from datetime import datetime
from airflow.sdk import dag, task

@dag(schedule="0 3 * * *", start_date=datetime(2026, 1, 1), catchup=False)
def load_tables():
    @task
    def list_tables() -> list[str]:
        return ["orders", "customers", "products"]      # or read a config table

    @task(max_active_tis_per_dagrun=2, retries=3)
    def load(table: str, target: str) -> int:
        print(f"loading {table} into {target}")
        return 0

    @task(trigger_rule="all_done")
    def summary(counts):
        print("rows per table:", list(counts))

    summary(load.partial(target="bronze").expand(table=list_tables()))

load_tables()
```

`expand` creates one copy per item, and `partial` holds the values they share. Each copy has its own log and retries, so one broken table does not repeat the others. A list may have up to 1,024 items by default (`max_map_length`).

## Trigger rules

By default a task runs when all tasks directly before it succeeded. That is the rule `all_success`. Other rules cover special cases:

| Rule | Runs when | Use |
|---|---|---|
| `all_success` | All before it succeeded | The default |
| `all_done` | All before it finished, in any state | Summaries |
| `one_failed` | At least one before it failed | Sending an alert |
| `none_failed_min_one_success` | None failed, at least one succeeded | Joining after a branch |

A warning about `all_done`: if the last task of a Dag always succeeds, the whole run is shown as successful even though a task before it failed. For cleaning up, for example deleting a temporary cluster, use **setup and teardown** tasks. A teardown runs after success and failure, and does not hide the failure.

## Alerts people can use

```python
def notify(context):
    ti = context["ti"]
    message = f"{ti.dag_id}.{ti.task_id} failed, run {context['run_id']}\n{ti.log_url}"
    # send `message` to your chat or paging tool

default_args = {"on_failure_callback": notify}
```

The callback runs after the last retry has failed, not after each attempt. Send the link to the log and a hint on what to do.

Failures are only half of it. A run that is *late* raises no error. Airflow 2 had SLAs for this; Airflow 3 removed them and offers **Deadline Alerts**, for example "notify me if the run is not finished 60 minutes after it was queued". The documentation still marks the feature as experimental, so also measure the freshness of the final table from outside.

## In production

Test Dags like other code. A test that loads all files and fails on an import error catches most broken deployments:

```python
from airflow.dag_processing.dagbag import DagBag

def test_dags_load():
    bag = DagBag(dag_folder="dags")
    assert bag.import_errors == {}
    assert all(d.tags for d in bag.dags.values()), "every Dag needs a tag"
```

Keep Dags thin. The Dag says what runs and when. Business logic lives in SQL files, dbt models or a Python package that can be tested without Airflow.

If you run very different workloads, use the KubernetesExecutor or tasks in containers, so each job brings its own libraries and one job's upgrade cannot break the rest.

## Common mistakes

- **No timeout.** Symptom: a task runs for hours without progress. Fix: `execution_timeout` for tasks and `timeout` for sensors.
- **Sensors that hold workers.** Symptom: everything is queued while the workers look idle. Fix: `deferrable=True` or reschedule mode.
- **Calling a partner from many Dags at once.** Symptom: "too many requests" errors. Fix: one shared pool.
- **An `all_done` task at the end.** Symptom: failed runs look green. Fix: a teardown task, or a final task that checks for failures.
- **An alert for each retry.** Symptom: people mute the channel. Fix: alert on final failure and on missed deadlines only.

## Practice

```exercise
{"task":"Eight worker slots are full: six are S3 sensors waiting for a file, two are real loads. Twelve loads are queued. Name the change with the most effect, and one more setting you would add.","hint":"What do the six sensors actually do while they hold a slot?","solution":"Make the sensors deferrable (or use mode='reschedule'). Six slots become free at once, and the triggerer does the waiting. It must be running.\nAlso set `timeout` on the sensors, so a file that never comes becomes a failure with an alert instead of an endless wait.","lang":"text"}
```

```exercise
{"task":"Write a mapped task that loads one file per region for the regions `north`, `south` and `east`, uses a pool named `warehouse`, and passes a shared `day` value.","hint":"`partial` for the shared value, `expand` for the list.","solution":"@task(pool=\"warehouse\", retries=3)\ndef load_region(region: str, day: str):\n    print(f\"loading {region} for {day}\")\n\nload_region.partial(day=\"{{ ds }}\").expand(region=[\"north\", \"south\", \"east\"])","lang":"python"}
```

## Check yourself

```quiz
[{"q":"What does `deferrable=True` change?","options":["The task is skipped","The wait moves to the triggerer and the worker slot is free","The task runs on a faster worker"],"answer":1,"why":"The triggerer watches the condition. The task comes back to a worker only when there is something to do."},{"q":"You must limit calls to one API across ten Dags. What do you use?","options":["A pool","max_active_runs","A longer retry delay"],"answer":0,"why":"A pool counts tasks over all Dags. `max_active_runs` works on one Dag only."},{"q":"Why add randomness to retry waits?","options":["To make logs easier to read","To save memory","So many tasks do not all hit the weak system at the same second"],"answer":2,"why":"Tasks that failed together would otherwise retry together and overload the service again."},{"q":"A final task has `trigger_rule=\"all_done\"` and succeeds, but a task before it failed. How is the run shown?","options":["It can be shown as successful","Always as failed","As skipped"],"answer":0,"why":"The run's state comes from its last tasks. A successful leaf hides the failure, so use a teardown for cleaning up."},{"q":"What replaced SLAs in Airflow 3?","options":["Pools","Deadline Alerts","XCom"],"answer":1,"why":"SLAs were removed. Deadline Alerts notify you when a run passes a time limit."},{"q":"A task fails with 'column not found'. What about retries?","options":["Add more retries","Use a longer delay","Fail at once, since a retry cannot succeed"],"answer":2,"why":"Retries help with temporary problems. A missing column is still missing in five minutes."}]
```

```cards
[{"q":"What is a sensor?","a":"A task that waits for a condition, such as a file or a finished job."},{"q":"What is a pool?","a":"A limit on how many tasks of a chosen group run at once, across all Dags."},{"q":"What is dynamic task mapping?","a":"Creating one copy of a task per item in a list at run time, with `expand`."},{"q":"What does execution_timeout do?","a":"Ends an attempt that runs too long, so it fails and can be retried."},{"q":"What is exponential backoff?","a":"Waiting longer after each failed attempt, up to a limit."},{"q":"Why use a teardown task?","a":"It cleans up after success and failure without hiding a failure."},{"q":"Where should business logic live?","a":"In SQL, dbt models or a Python package. The Dag only says what runs and when."}]
```

## Sources

- [Apache Airflow: deferrable operators and triggers](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/deferring.html)
- [Apache Airflow: dynamic task mapping](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html)
- [Apache Airflow: pools](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/pools.html)
- [Apache Airflow: Deadline Alerts](https://airflow.apache.org/docs/apache-airflow/stable/howto/deadline-alerts.html)
- [Apache Airflow: best practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
