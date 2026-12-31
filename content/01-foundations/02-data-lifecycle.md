---
title: The life of data, from source to dashboard
level: beginner
minutes: 30
summary: Trace one record through every stage of a data platform and say what can go wrong at each one.
---

## The problem

At two minutes to midnight on 1 March, Asha buys a pair of shoes. The next morning the dashboard says sales for 1 March are 499 lower than they should be. Her order is missing.

Where did it go? Perhaps the shop never sent it. Perhaps it arrived after midnight and was counted on 2 March. Perhaps it was rejected because a field was empty. Perhaps the dashboard has not refreshed.

If you see the platform as one big box, you can only guess. If you know the stages that data passes through, you can check them one by one. This lesson gives you that map. Most platforms in this course, on any cloud, are a version of it.

## The six stages

```flow
{"title":"From source to dashboard","nodes":[{"id":"gen","label":"1. Generation","col":0,"row":0,"detail":"Something happens and a system records it: an order, a payment, a temperature reading. You usually do not own this system."},{"id":"ing","label":"2. Ingestion","col":1,"row":0,"detail":"Copying data out of the source and into your platform, on a schedule (**batch**) or continuously (**streaming**)."},{"id":"sto","label":"3. Raw storage","col":2,"row":0,"detail":"The data as it arrived, unchanged. Usually files in low-cost cloud storage, organised by date. This is often called a **data lake**."},{"id":"pro","label":"4. Processing","col":3,"row":0,"detail":"Cleaning, joining and summarising. Bad records are set aside with a reason, not deleted."},{"id":"ser","label":"5. Serving","col":4,"row":0,"detail":"Tables shaped for the questions people ask, often in a **data warehouse**, a database built for analysis."},{"id":"use","label":"6. Use","col":5,"row":0,"detail":"Dashboards, reports, machine learning models, or another application. If nobody uses the data, the stages before were wasted."},{"id":"orc","label":"Orchestration","col":2,"row":1,"detail":"Starts each step at the right time and in the right order, and retries failures. It controls the work but does not hold the data."},{"id":"qua","label":"Quality and security","col":3,"row":1,"detail":"Checks, access rules and monitoring. These apply to every stage, not to one."}],"edges":[["gen","ing","events, tables, files"],["ing","sto","write as is"],["sto","pro","read"],["pro","ser","write clean"],["ser","use","query"],["orc","pro","starts"],["qua","pro","checks"]]}
```

**Generation.** Sources come in three common kinds: databases behind applications, files sent by partners, and streams of events from apps or devices. An **event** is a small record saying that something happened at a certain moment.

**Ingestion.** The main choice is how often. *Batch* moves a group of records at intervals, such as every night. *Streaming* moves each record soon after it is created. Batch is simpler to build, test and repair. Streaming gives fresher data. See [Batch and streaming](#/06-streaming/01-batch-vs-streaming).

**Raw storage.** Keep what you received exactly as you received it. You may find a bug in your own processing code months later, and the raw copy lets you run it again.

**Processing.** Here text becomes numbers and dates, repeats are removed, and orders are matched with customers. This is where business rules live.

**Serving.** The clean data is stored in a shape that makes common questions quick and simple. A table named `daily_sales` with one row per day is easier to use than forty raw tables.

**Use.** A person or a program makes a decision with the data. Work backwards from here when you design.

## Three times, not one

Asha's order has several timestamps, and mixing them up is a classic cause of wrong reports:

| Time | Meaning | Asha's order |
| --- | --- | --- |
| Event time | When it happened | 1 March, 23:58 |
| Ingestion time | When it reached your platform | 2 March, 00:05 |
| Processing time | When your job handled it | 2 March, 01:00 |

A sales report should use **event time**. Raw files are often organised by **ingestion time**, because that never changes: a file that arrived on 2 March will always have arrived on 2 March. An order that reaches you after its day has been processed is called **late data**.

Time zones make this harder. The usual practice is to store times in UTC, the world reference time, and convert to local time only for display.

## Worked example

This script plays the stages on your laptop. A folder stands in for cloud storage, and a SQLite database stands in for the warehouse. The raw events are saved as one JSON record per line, a format explained in [File formats](#/01-foundations/06-file-formats).

The third event has a broken amount. Watch what happens to it.

```python
import json, pathlib, sqlite3, tempfile

lake = pathlib.Path(tempfile.mkdtemp())

# Ingestion: the source sent these events. Store them untouched, by arrival date.
events = [
    {"order_id": 1001, "amount": "499.00", "status": "paid",   "event_time": "2026-03-01T23:58:00"},
    {"order_id": 1002, "amount": "80.00",  "status": "paid",   "event_time": "2026-03-02T00:03:00"},
    {"order_id": 1003, "amount": "abc",    "status": "paid",   "event_time": "2026-03-02T00:04:00"},
]
raw = lake / "raw" / "orders" / "ingest_date=2026-03-02" / "part-0001.jsonl"
raw.parent.mkdir(parents=True)
raw.write_text("\n".join(json.dumps(e) for e in events))

# Processing: read raw, separate good rows from bad ones
good, bad = [], []
for line in raw.read_text().splitlines():
    e = json.loads(line)
    try:
        good.append((e["order_id"], float(e["amount"]), e["event_time"][:10]))
    except ValueError as err:
        bad.append({**e, "reason": str(err)})

# Serving: a table shaped for the question "sales per day"
db = sqlite3.connect(":memory:")
db.execute("CREATE TABLE sales (order_id INTEGER PRIMARY KEY, amount REAL, event_date TEXT)")
db.executemany("INSERT INTO sales VALUES (?, ?, ?)", good)

print("raw file:", raw.relative_to(lake).as_posix())
print("good:", len(good), "quarantined:", len(bad), "->", bad[0]["reason"])
for row in db.execute("SELECT event_date, SUM(amount) FROM sales GROUP BY event_date ORDER BY 1"):
    print(row)
```

```output
raw file: raw/orders/ingest_date=2026-03-02/part-0001.jsonl
good: 2 quarantined: 1 -> could not convert string to float: 'abc'
('2026-03-01', 499.0)
('2026-03-02', 80.0)
```

Three things to notice:

1. The file sits in the folder for 2 March, yet Asha's order counts for 1 March. Storage used arrival time and the report used event time.
2. The bad record did not stop the others. It was **quarantined**: set aside with a reason, ready for someone to fix and reload.
3. The folder name `ingest_date=2026-03-02` lets a job read one day without opening the others. Splitting data like this is called **partitioning**.

## Finding the missing order

Now return to the opening problem. Walk the stages from the source towards the dashboard and stop at the first one where the order is absent.

```steps
{"title":"Where is order 1001?","steps":[{"title":"Source","text":"Look for the order in the shop's database. If it is missing here, your pipeline is not at fault.","code":"SELECT * FROM shop_orders WHERE order_id = 1001;"},{"title":"Raw storage","text":"Search the raw files around that date. Remember it may have arrived a day later. If it is absent, ingestion missed it.","code":"grep -r '\"order_id\": 1001' raw/orders/"},{"title":"Quarantine","text":"Check the rejected records. If it is here, the reason tells you what to fix."},{"title":"Clean table","text":"Check that it is present **and** has the right date. A wrong time zone often moves orders to a neighbouring day.","code":"SELECT * FROM sales WHERE order_id = 1001;"},{"title":"Dashboard","text":"If the table is right and the chart is wrong, look for an old cached result or a filter."}]}
```

This order of checking works for most "the number is wrong" tickets you will receive.

## In production

Real platforms run many of these paths at once, and steps depend on each other. The daily sales table must wait for both orders and payments. That web of dependencies is drawn as a **DAG**, a directed acyclic graph: arrows show what must finish first, and no path loops back. Try one here:

```sim
{"name":"dag"}
```

Other changes at scale:

- **Contracts with source teams.** Sooner or later someone renames a column. Agree which fields you depend on and how changes are announced.
- **Retention.** Decide how long raw data stays. Keeping it for ever costs money, and privacy law may require you to delete personal data.
- **Lineage.** Record which tables feed which, so you know who is affected when one breaks.
- **Reconciliation.** Compare counts and totals between source and destination every day. This finds missing orders before a manager does.

> **Tip:** When you join a company, draw its version of the six-stage diagram in your first week. Ask what each box is, who owns it and what happens when it fails.

## Common mistakes

- **Using arrival time for business reports.** Symptom: sales near midnight land on the wrong day. Fix: report on event time and keep both timestamps.
- **Cleaning data during ingestion and keeping no raw copy.** Symptom: a rule was wrong and history cannot be rebuilt. Fix: write raw first, then transform.
- **Letting one bad record stop the whole load.** Symptom: a million good rows are delayed by one typo. Fix: quarantine bad rows, and fail the run only when there are too many.
- **Never looking at the quarantine.** Symptom: thousands of rejected orders are found months later. Fix: alert on the count and give it an owner.
- **Starting from the tool.** Symptom: a polished pipeline produces a table nobody opens. Fix: start from the decision and work backwards.

## Practice

```exercise
{"task":"An order happened at 23:50 on 5 June. The app was offline, so the event reached you at 08:00 on 7 June. (a) Which raw folder does it go in? (b) Which day's sales should it count for? (c) The report for 5 June was already published. What should your pipeline do?","hint":"One of the dates never changes after arrival. The other describes the business.","solution":"(a) The folder for 7 June, the day it arrived.\n(b) 5 June, its event time.\n(c) Rebuild the 5 June total. A common design recalculates the last few days on every run, so late orders are picked up. Tell users that recent days may still change slightly.","lang":"text"}
```

```exercise
{"task":"Add a reconciliation check to the script: raise an error if the number of raw lines is not equal to good rows plus quarantined rows.","hint":"Count `raw.read_text().splitlines()` and compare it with `len(good) + len(bad)`.","solution":"n_raw = len(raw.read_text().splitlines())\nif n_raw != len(good) + len(bad):\n    raise RuntimeError(f\"lost rows: raw={n_raw}, good={len(good)}, bad={len(bad)}\")\nprint(\"reconciled\", n_raw, \"rows\")\n\n# reconciled 3 rows","lang":"python"}
```

## Check yourself

```quiz
[{"q":"Which timestamp should a daily sales report normally use?","options":["Processing time","Ingestion time","Event time"],"answer":2,"why":"Event time is when the sale happened. Ingestion time is tempting because raw folders use it, but it puts late orders on the wrong day."},{"q":"What should happen to one record with an unreadable amount?","options":["Quarantine it with a reason and continue","Delete it","Stop the whole load every time","Replace the amount with 0"],"answer":0,"why":"Quarantining keeps the evidence and lets good rows through. Using 0 looks harmless but quietly lowers averages and hides the missing sale."},{"q":"A sale is missing from the dashboard. Where do you look first?","options":["At the dashboard colours and filters","At the source, then move forward one stage at a time","At the orchestration tool's settings"],"answer":1,"why":"Checking from the source finds the first stage where the record disappears. If it never existed at the source, nothing later matters."},{"q":"What is the main benefit of an untouched raw layer?","options":["It makes dashboards faster","It removes duplicates","It hides personal data","It lets you reprocess after a bug or a rule change"],"answer":3,"why":"Raw data is your restart point. It does not hide personal data, so it needs strict access control."},{"q":"What does orchestration do?","options":["Runs steps in the right order at the right time","Stores the clean tables","Draws the charts"],"answer":0,"why":"It coordinates the work. The data itself lives in storage and in the warehouse."}]
```

```cards
[{"q":"Name the six stages of the data lifecycle.","a":"Generation, ingestion, raw storage, processing, serving, use."},{"q":"Event time versus ingestion time?","a":"Event time is when it happened. Ingestion time is when it reached your platform."},{"q":"What is a quarantine?","a":"A place for rejected records, stored with the reason, so that they can be fixed and reloaded."},{"q":"What is late data?","a":"Data that arrives after the period it belongs to has already been processed."},{"q":"What is a data lake?","a":"Low-cost storage holding large amounts of data as files, often in its original form."},{"q":"What is a data warehouse?","a":"A database designed for analysis, holding clean and structured tables."},{"q":"What is a DAG?","a":"A directed acyclic graph: steps joined by arrows that show order, with no loops."},{"q":"What is reconciliation?","a":"Comparing counts or totals between two stages to prove nothing was lost."}]
```

## Sources

- [Microsoft: Big data architectures and their components](https://learn.microsoft.com/en-us/azure/architecture/databases/guide/big-data-architectures)
- [AWS: What is a data pipeline?](https://aws.amazon.com/what-is/data-pipeline/)
