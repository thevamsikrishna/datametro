---
title: Schedules, data intervals and backfills
level: intermediate
minutes: 40
summary: Choose the right Airflow 3 schedule, know exactly which day a run covers, and rerun the past safely.
---

## The problem

A daily job loads "yesterday" with this query:

```sql
SELECT * FROM orders WHERE order_date = CURRENT_DATE - 1;
```

On Wednesday the job fails, and you repair it on Friday. You press "run again" for Wednesday's run. The query asks the clock, and the clock says Friday, so it loads Thursday. Wednesday's run is now green, Thursday's data is loaded twice, and one day is still missing.

The job must not ask "what is today?". It must ask "**which day am I responsible for?**" Airflow gives each run an answer to that. This lesson describes Airflow 3, where the default answer changed.

## Each run has its own dates

Airflow gives each run several times. Three matter most:

- **data_interval_start** and **data_interval_end**: the period of data the run covers.
- **logical_date**: the date that identifies the run. In both kinds of schedule below it equals `data_interval_start`. Airflow 2.1 and older called it `execution_date`.

In SQL files and templates you write these in double braces, such as `{{ data_interval_start }}`. The short form `{{ ds }}` is the logical date as `YYYY-MM-DD`.

These values belong to the run and never change. Rerun Wednesday on Friday, and `ds` still names Wednesday's run.

## Two kinds of schedule

This is the point that surprises people who come from Airflow 2.

**Trigger schedule.** In Airflow 3, a plain cron text such as `"0 0 * * *"` means "start a run at midnight". The interval is a single moment: start and end are the same, and the logical date is the time the run starts.

**Data interval schedule.** The run covers a whole period and starts when that period is over. The run for March 1 starts at midnight on March 2, and its logical date is March 1. In Airflow 2, plain cron texts worked like this.

```python
from datetime import datetime, timedelta

DAY = timedelta(days=1)
def f(d): return d.strftime("%b %d %H:%M")

print("run starts at  | trigger: logical date | data interval: logical date, window")
run = datetime(2026, 3, 2)
for _ in range(3):
    print(f"{f(run)}   | {f(run):<21} | {f(run - DAY)}, {f(run - DAY)} to {f(run)}")
    run += DAY

def missed(last_run, now):
    """Midnight schedules between the last run and now."""
    out, t = [], last_run + DAY
    while t <= now:
        out.append(t); t += DAY
    return out

gap = missed(datetime(2026, 3, 4), datetime(2026, 3, 8, 9))
print("paused Mar 4, unpaused Mar 8 09:00")
print("  catchup=True: ", [f(d) for d in gap])
print("  catchup=False:", [f(d) for d in gap[-1:]])
```

```output
run starts at  | trigger: logical date | data interval: logical date, window
Mar 02 00:00   | Mar 02 00:00          | Mar 01 00:00, Mar 01 00:00 to Mar 02 00:00
Mar 03 00:00   | Mar 03 00:00          | Mar 02 00:00, Mar 02 00:00 to Mar 03 00:00
Mar 04 00:00   | Mar 04 00:00          | Mar 03 00:00, Mar 03 00:00 to Mar 04 00:00
paused Mar 4, unpaused Mar 8 09:00
  catchup=True:  ['Mar 05 00:00', 'Mar 06 00:00', 'Mar 07 00:00', 'Mar 08 00:00']
  catchup=False: ['Mar 08 00:00']
```

The first part shows the difference: the same run, started on March 2, has a logical date of March 2 in one case and March 1 in the other. If you move an Airflow 2 Dag that loads `{{ ds }}` to version 3 without a change, it will load the wrong day.

For pipelines that load "one day of data", say what you mean and use the interval version:

```python
from datetime import datetime
from airflow.sdk import dag, task, CronDataIntervalTimetable

@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
)
def orders_daily():
    @task
    def load(data_interval_start=None, data_interval_end=None):
        print(f"loading {data_interval_start} up to {data_interval_end}")
        # DELETE the period from the target, then
        # INSERT ... WHERE created_at >= start AND created_at < end

    load()

orders_daily()
```

Airflow fills the arguments by name. Include the start of the period and exclude the end, so an order at exactly midnight is loaded once.

An administrator can also bring back the old behaviour for all plain cron texts, with `create_cron_data_intervals = True` in the `[scheduler]` section. Set it before you upgrade, not after.

> **Warning:** Do not assume that a run started by hand covers the day you expect. For manual runs, `data_interval` can differ from `logical_date`. If people start the Dag by hand, give it a date parameter.

## Catchup

What if the Dag was paused for four days? The setting `catchup` decides:

- `catchup=False`, the default in Airflow 3: create only the latest run, then continue as normal.
- `catchup=True`: create one run for each missed period.

The second part of the example above shows both. Choose `True` when each day must be loaded and the source can handle several runs in a row. Choose `False` when only the latest picture matters, as with a full copy of a small table.

Be careful with `catchup=True` and an old `start_date`: enabling such a Dag can create hundreds of runs at once.

## Backfill

A **backfill** creates runs for past dates because you asked for it: a new pipeline needs two years of history, or a bug damaged last month.

In Airflow 3 you start it from the web page (Trigger, then Backfill) or the command line. The old command `airflow dags backfill` is replaced by `airflow backfill create`:

```bash
airflow backfill create --dag-id orders_daily \
  --from-date 2026-02-01 --to-date 2026-02-28 \
  --reprocess-behavior completed \
  --max-active-runs 3 \
  --dry-run
```

`--dry-run` only lists the dates. The reprocess setting decides about dates that already have a run:

| Value | Meaning |
|---|---|
| `none` | Create only the missing runs |
| `failed` | Also run failed dates again |
| `completed` | Run successful and failed dates again |

```steps
{"title":"A safe backfill","steps":[{"title":"Check that a repeat is safe","text":"Run one past day twice in a test environment. The row count must be the same after both runs."},{"title":"Check the source","text":"Does it still have the old data? Can it take the extra load during office hours?"},{"title":"Dry run","text":"Look at the list of dates. Off-by-one errors in the range show up here."},{"title":"Start with one day","text":"Compare counts and sums with a source you trust."},{"title":"Run the rest slowly","text":"Keep `--max-active-runs` low so that tonight's normal run still finds free workers."},{"title":"Check and tell people","text":"Compare the whole period, then tell the users which dates changed."}]}
```

To rerun just one task in one run, **clear** it on the web page. Airflow runs it again with the same dates, and the tasks after it as well if you select "downstream".

## Schedules that follow data

A fixed time is a guess about when the input is ready. Airflow can also start a Dag when another Dag has updated an **asset**, a named piece of data:

```python
from datetime import datetime
from airflow.sdk import Asset, dag, task

orders = Asset("s3://my-company-raw/orders/")

@dag(schedule="0 1 * * *", start_date=datetime(2026, 1, 1))
def producer():
    @task(outlets=[orders])          # success marks the asset as updated
    def load(): ...
    load()

@dag(schedule=[orders], start_date=datetime(2026, 1, 1))
def consumer():                      # starts after `load` succeeds
    @task
    def build(): ...
    build()

producer(); consumer()
```

Assets were called datasets in Airflow 2. A run started by an asset has no logical date, so `{{ ds }}` is not available in it.

## In production

Use UTC for schedules unless the business really needs local time. In a zone with summer time, one day a year has 23 hours and one has 25, and 02:30 may not exist or may happen twice.

Do not start everything at midnight. Fifty Dags at 00:00 fight for workers while 00:20 is quiet. Spread them.

Late rows are normal, so many teams load the last three days each night instead of one. The extra work is small, and it repairs late data without any person involved.

## Common mistakes

- **Using the clock in a query.** Symptom: reruns load the wrong day. Fix: use the run's dates, never `CURRENT_DATE` or `datetime.now()`.
- **Moving from Airflow 2 without checking `ds`.** Symptom: every load is one day off. Fix: set `CronDataIntervalTimetable`, or change the query.
- **A start date of `datetime.now()`.** Symptom: runs that never start or behave strangely. Fix: use a fixed date.
- **Enabling catchup with an old start date.** Symptom: hundreds of runs flood the system. Fix: `catchup=False` and a controlled backfill.
- **`BETWEEN` for periods of time.** Symptom: rows at midnight are loaded twice. Fix: `>= start AND < end`.

## Practice

```exercise
{"task":"A Dag uses `CronDataIntervalTimetable(\"0 6 * * *\")`. A run starts on 10 March at 06:00. What are its data interval and `ds`? What would they be with the plain text `\"0 6 * * *\"` in Airflow 3?","hint":"The interval version starts when the period is over. The plain version is a single moment.","solution":"Interval version: 9 March 06:00 to 10 March 06:00, ds = 2026-03-09.\nPlain cron text: start = end = 10 March 06:00, ds = 2026-03-10.","lang":"text"}
```

```exercise
{"task":"Rewrite `DELETE FROM sales WHERE sale_day = CURRENT_DATE - 1; INSERT INTO sales SELECT ... WHERE sold_at::date = CURRENT_DATE - 1;` as an Airflow template that is safe to rerun for any past day.","hint":"Use `data_interval_start` and `data_interval_end` for both statements.","solution":"DELETE FROM sales\nWHERE sold_at >= '{{ data_interval_start }}'\n  AND sold_at <  '{{ data_interval_end }}';\n\nINSERT INTO sales (sale_id, sold_at, amount)\nSELECT sale_id, sold_at, amount\nFROM raw_sales\nWHERE sold_at >= '{{ data_interval_start }}'\n  AND sold_at <  '{{ data_interval_end }}';\n-- Needs a data interval schedule: with a plain cron text both dates are equal\n-- and nothing is loaded. Run both statements in one transaction.","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"In Airflow 3, what does `schedule=\"0 0 * * *\"` give by default?","options":["A run that covers the previous day as its data interval","A run at midnight whose interval is that single moment","No run until you set a timetable"],"answer":1,"why":"Plain cron texts use a trigger timetable in Airflow 3. Covering the previous day was the Airflow 2 behaviour."},{"q":"You rerun Wednesday's run on Friday. What is `{{ ds }}`?","options":["Friday's date","The date of the last success","The same date as in the first attempt"],"answer":2,"why":"The value belongs to the run. That is why templates are safe for reruns and the clock is not."},{"q":"What is the difference between catchup and backfill?","options":["Catchup creates missed runs automatically, a backfill is started by a person","They are the same","A backfill only works for failed runs"],"answer":0,"why":"Both create past runs. Catchup is a setting the scheduler follows, and a backfill is a request with a date range."},{"q":"Which option reruns dates that already succeeded?","options":["--reprocess-behavior none","--reprocess-behavior failed","--reprocess-behavior completed"],"answer":2,"why":"`completed` covers successful and failed runs. `failed` repeats only the failed ones."},{"q":"Why prefer `>= start AND < end` to BETWEEN?","options":["BETWEEN includes both ends, so midnight rows are loaded in two runs","BETWEEN does not work with dates","It is shorter"],"answer":0,"why":"The end of one day is the start of the next. Including both ends counts that moment twice."}]
```

```cards
[{"q":"What is a data interval?","a":"The period of data that a run is responsible for, with a start and an end."},{"q":"What is the logical date?","a":"The date that identifies a run. It equals the start of the data interval."},{"q":"Default catchup in Airflow 3?","a":"Off. Only the latest due run is created."},{"q":"Which timetable gives whole-day intervals?","a":"`CronDataIntervalTimetable`"},{"q":"Airflow 3 command for a backfill?","a":"`airflow backfill create` with a Dag id, from date and to date."},{"q":"What is an asset?","a":"A named piece of data. A Dag can start when an asset is updated."},{"q":"Why load the last three days each night?","a":"It picks up rows that arrived late, as long as the load is safe to repeat."}]
```

## Sources

- [Apache Airflow: Dag runs, data intervals and catchup](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dag-run.html)
- [Apache Airflow: timetables and their comparison](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html)
- [Apache Airflow: backfill](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html)
- [Apache Airflow: asset-aware scheduling](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/asset-scheduling.html)
