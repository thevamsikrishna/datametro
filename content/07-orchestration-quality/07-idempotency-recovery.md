---
title: Idempotent pipelines and recovery
level: advanced
minutes: 40
summary: Build loads that can run twice without harm, and recover from a failed or wrong run with a clear procedure.
---

## The problem

At 03:00 the load of yesterday's sales fails after 60% of the rows. The orchestrator does its duty and tries again. This time it works. In the morning, 60% of the sales are in the table twice.

The engineer on call now has to find and delete the first attempt by hand, half asleep, in a production table. The failure was small. The *recovery* made it large.

Failures are certain. Networks break, machines restart, people press the button twice. The question is not how to avoid each failure, but how to make running again **boring**.

## The idea

A task is **idempotent** if running it twice leaves the same result as running it once. A light switch labelled "ON" is idempotent: press it five times and the light is on. A switch that changes the state each time is not.

For a pipeline, that means: *for the same input period, the target ends in the same state, however often the task ran and wherever it stopped before.*

If all tasks have this property, recovery is simple: fix the cause and run it again. No clean-up, no detective work.

## Four patterns

**1. Replace the partition.** The task owns one day, deletes it, and writes it again, in one transaction. On files, it overwrites the folder of that day. This is the best default for daily facts.

**2. Upsert by key.** `MERGE` updates existing rows and inserts new ones. Good for tables that change row by row, such as customers. It needs a reliable unique key. Note that it does not remove rows that disappeared from the source.

**3. Build and swap.** Create a full new table, check it, then switch names in one step. Good for small tables and full rebuilds.

**4. Insert only what is new.** Remember what was processed, by event id or file name, and skip repeats. Used for streams and file loads.

What they share: the task never simply appends and hopes.

| Pattern | Needs | Weak point |
|---|---|---|
| Replace partition | A clear period per run | Late rows from older days need a rerun of that day |
| Upsert | A unique key | Deleted rows stay |
| Build and swap | Space for two copies | Slow for very large tables |
| Skip the known | A memory of ids or files | That memory must be saved with the data |

## Worked example

Two loads receive the same work: day 1, day 2, and then day 1 again. At the end, the second one also crashes in the middle.

```python
import sqlite3
db = sqlite3.connect(":memory:", isolation_level=None)
db.executescript("CREATE TABLE a (day TEXT, order_id INT, amount INT); CREATE TABLE b (day TEXT, order_id INT, amount INT);")
source = {"2026-03-01": [(1, 100), (2, 50)], "2026-03-02": [(3, 70)]}

def append_load(day):
    db.executemany("INSERT INTO a VALUES (?, ?, ?)", [(day, *r) for r in source[day]])

def replace_load(day, crash=False):
    db.execute("BEGIN")
    try:
        db.execute("DELETE FROM b WHERE day = ?", (day,))
        for i, r in enumerate(source[day]):
            if crash and i == 1: raise RuntimeError("lost connection")
            db.execute("INSERT INTO b VALUES (?, ?, ?)", (day, *r))
        db.execute("COMMIT")
    except RuntimeError as e:
        db.execute("ROLLBACK"); print("  failed:", e, "-> rolled back")

def total(t): return db.execute(f"SELECT COUNT(*), SUM(amount) FROM {t}").fetchone()

for load, table in [(append_load, "a"), (replace_load, "b")]:
    for day in ["2026-03-01", "2026-03-02", "2026-03-01"]:   # day 1 runs twice
        load(day)
    print(load.__name__, "rows, sum:", total(table))
replace_load("2026-03-01", crash=True)
print("after a crash halfway:   ", total("b"))
```

```output
append_load rows, sum: (5, 370)
replace_load rows, sum: (3, 220)
  failed: lost connection -> rolled back
after a crash halfway:    (3, 220)
```

The correct total is 3 rows and 220. The append version now has 5 rows. The replace version is right after the repeat, and still right after the crash.

Two details make that work. The delete and the insert are in **one transaction**, so readers and later runs never see a half-empty day. And the period comes from a **parameter**, not from the clock, so a rerun next week touches the same rows. The [scheduling lesson](#/07-orchestration-quality/03-airflow-scheduling-backfill) shows where that parameter comes from.

## Files need care too

Object storage has no transaction over many files. If a job dies after writing 7 of 10 files, a reader may load the 7. Three ways to protect readers:

- Write to a temporary folder, then write a small marker such as `_SUCCESS` last. Readers wait for the marker.
- Give each run its own folder, and change one pointer when it is complete.
- Use a table format such as Delta Lake or Iceberg. A new version becomes visible in one atomic commit, and old versions stay readable for a time.

With Spark on Delta, replacing one day looks like this:

```python
(df.write.format("delta")
   .mode("overwrite")
   .option("replaceWhere", "order_date = '2026-03-01'")
   .saveAsTable("silver.orders"))
```

Watch out for a plain `.mode("overwrite")` without that option. It replaces the *whole* table, not the day.

## Effects outside the data

Sending an email or calling a payment service cannot be undone by a rollback. Put such steps at the end, in their own task. Pass an **idempotency key** if the service supports one, for example the run id. If it does not, record "sent for 2026-03-01" in a table and check it first.

## Recovery step by step

```steps
{"title":"A run was wrong. What now?","steps":[{"title":"Stop the spread","text":"Pause the pipeline and the ones that read from it. Tell the users which tables and dates are affected, even before you know why."},{"title":"Find the extent","text":"Which dates, which tables, since when? Compare counts and sums per day with the source."},{"title":"Return to a good state","text":"If the table format keeps old versions, restore the last good one. This gives you time to repair calmly.","code":"-- Delta Lake\nDESCRIBE HISTORY silver.orders;\nRESTORE TABLE silver.orders TO VERSION AS OF 118;"},{"title":"Fix the cause and test one day","text":"Correct the code, run a single day, and compare it with the source."},{"title":"Rebuild in order","text":"Backfill the affected dates, first in the lowest layer, then in the tables built from it."},{"title":"Prevent the return","text":"Add a check that would have found the problem. Write down what happened, without blame."}]}
```

A failed run is the easy case, because you know about it. A run that *succeeded with wrong data* is harder, since other tables were built on top of it. Lineage, the record of which table feeds which, tells you what to rebuild. This is also why you keep the raw data unchanged: with it, you can rebuild everything else.

## In production

Think about two runs at the same time. A backfill and the normal run may both replace the same day, and mix their results. Allow one active run per Dag, or use a table format that detects conflicting writes and lets one of them fail.

Agree on two numbers for important pipelines. **RTO**, recovery time objective: how long may it be down? **RPO**, recovery point objective: how much data may be lost? A pipeline that can be rebuilt from raw files has an RPO of almost zero for its tables, but the rebuild might take a day. Measure that once, before you need it.

Test idempotence automatically. Run the load twice in a test, and compare row count and sum. It is a few lines of code, and it protects the most valuable property your pipeline has.

Moving a **watermark**, the stored "loaded up to here" value, is part of the same work. Save it only after the data is safely written, in the same transaction if you can. If you save it first and then crash, that period is skipped for ever and nobody notices.

> **Interview:** "Your job failed halfway. What do you do?" First say that the design allows a plain rerun, because each run replaces its own period in a transaction. Then describe how you would check the result. Interviewers listen for whether recovery was planned or improvised.

## Common mistakes

- **Plain `INSERT` in a scheduled load.** Symptom: duplicates after each retry. Fix: replace the period, or upsert.
- **Delete and insert in separate transactions.** Symptom: a day is empty after a crash. Fix: one transaction or one atomic overwrite.
- **Values from the clock or random ids.** Symptom: two runs give different rows for the same input. Fix: pass the run date in, and build ids from the business key.
- **MERGE on a key that is not unique.** Symptom: errors about several matching rows, or duplicates. Fix: remove duplicates from the source first, keeping the latest.
- **Saving the watermark too early.** Symptom: a gap that no rerun fills. Fix: write the data first, then the watermark.

## Practice

```exercise
{"task":"This nightly job runs `INSERT INTO daily_sales SELECT CURRENT_DATE - 1, SUM(amount) FROM sales WHERE sale_day = CURRENT_DATE - 1`. List what makes it unsafe to rerun, and rewrite it.","hint":"There are two problems: the clock, and the insert.","solution":"-- Problem 1: CURRENT_DATE changes, so a rerun later loads another day.\n-- Problem 2: a second run adds a second row for the same day.\n-- :run_day is passed in by the orchestrator.\nBEGIN;\nDELETE FROM daily_sales WHERE sale_day = :run_day;\nINSERT INTO daily_sales (sale_day, total)\nSELECT :run_day, COALESCE(SUM(amount), 0)\nFROM sales WHERE sale_day = :run_day;\nCOMMIT;","lang":"sql"}
```

```exercise
{"task":"A job reads new files from a folder, loads them, and moves them to `done/`. It crashes after loading file 3 but before moving it. What happens on the next run, and how would you repair the design?","hint":"The load and the move are two steps that can be torn apart.","solution":"File 3 is loaded a second time, so its rows are duplicated.\nRepair: keep a table loaded_files(file_name PRIMARY KEY). In ONE transaction, insert the rows and the file name. Before loading, skip names already in the table.\nMoving the file is then only tidying up, and it no longer matters when it happens.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Which load is idempotent?","options":["INSERT all rows of the day","DELETE the day, then INSERT it, in one transaction","INSERT with a new random id per row"],"answer":1,"why":"The second run removes what the first one wrote. Random ids make duplicates harder to find, not impossible."},{"q":"Why must the run date be a parameter?","options":["A rerun on a later day must still process the original period","Parameters are faster","The clock is often wrong"],"answer":0,"why":"With the clock, a rerun quietly works on another day. The parameter belongs to the run."},{"q":"What is a weakness of MERGE?","options":["It cannot update rows","It needs no key","By default it keeps rows that were deleted in the source"],"answer":2,"why":"A plain upsert only sees rows that arrive. Deletions need delete events, a full comparison or a special clause."},{"q":"A job saves its watermark, then crashes before writing the data. What is the result?","options":["Duplicate data","Missing data that no normal rerun will load","Nothing, it repairs itself"],"answer":1,"why":"The next run starts after the saved point, so the period is skipped without an error."},{"q":"Bad data was published and other tables were built from it. What tells you what to rebuild?","options":["The CPU chart","The number of retries","Lineage"],"answer":2,"why":"Lineage shows which tables were built from the damaged one. Rebuild them in order, lowest layer first."}]
```

```cards
[{"q":"What is an idempotent task?","a":"One that leaves the same result whether it ran once or many times."},{"q":"Four idempotent load patterns?","a":"Replace the partition, upsert by key, build and swap, and skip what is already known."},{"q":"Why put delete and insert in one transaction?","a":"So a crash between them cannot leave the period empty."},{"q":"What is a _SUCCESS file for?","a":"It is written last, so readers know that all other files are complete."},{"q":"RTO and RPO?","a":"RTO is how long a system may be down. RPO is how much data may be lost."},{"q":"When do you save a watermark?","a":"After the data is safely written, in the same transaction if possible."},{"q":"Why keep raw data unchanged?","a":"All other tables can be rebuilt from it after a mistake."}]
```

## Sources

- [Apache Airflow: best practices for tasks](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
- [Delta Lake: selective overwrite with replaceWhere](https://docs.delta.io/delta-batch/)
- [Delta Lake: restore a table to an earlier state](https://docs.delta.io/delta-utility/)
- [Apache Iceberg: branching and tagging](https://iceberg.apache.org/docs/latest/branching/)
