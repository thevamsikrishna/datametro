---
title: What a data engineer does
level: beginner
minutes: 25
summary: Explain what a data engineer builds, who uses it, and run a tiny pipeline of your own.
---

## The problem

Imagine an online shop. Every order is saved in the shop's database. Payments live in a payment company's system. Adverts are managed in a third tool.

On Monday the sales manager asks a simple question: "How much did we really sell last week, per day?"

Someone exports the orders to a spreadsheet, exports the payments, matches them by hand and sends a number. It takes three hours. On Tuesday the finance team does the same and gets a **different** number, because one of them counted failed payments and the other counted an order twice.

The problem is not a missing chart. Nobody has built a dependable path from the raw records to a trusted answer. Building and running that path is **data engineering**.

## The job in one sentence

A data engineer collects data from where it is created, makes it correct and easy to use, and delivers it on time, every time, without anyone doing it by hand.

The path the data travels along is called a **pipeline**: a program, or a chain of programs, that moves data from one place to another and improves it on the way.

```flow
{"title":"The shop's first pipeline","nodes":[{"id":"orders","label":"Orders database","col":0,"row":0,"detail":"The **source**: the system where data is born. It exists to run the shop, not to answer reports. A heavy report here could slow down checkout."},{"id":"pay","label":"Payment company","col":0,"row":1,"detail":"A second source, owned by another company. You reach it over the internet and you do not control when it changes."},{"id":"raw","label":"Raw copy","col":1,"row":0,"detail":"An untouched copy of what the sources sent. If a later step has a bug, you fix the code and start again from here."},{"id":"clean","label":"Clean tables","col":2,"row":0,"detail":"Duplicates removed, text turned into real dates and numbers, orders matched to payments. The business rules live here, in code, once."},{"id":"dash","label":"Sales dashboard","col":3,"row":0,"detail":"What the sales manager opens. It reads the clean table, so finance and sales see the same number."},{"id":"ml","label":"Forecast model","col":3,"row":1,"detail":"Data scientists use the same clean table to predict next week's demand."}],"edges":[["orders","raw","copy nightly"],["pay","raw","copy nightly"],["raw","clean","fix and join"],["clean","dash","read"],["clean","ml","read"]]}
```

Click each box. Notice that two different users share one clean table. That sharing is what ends the argument about whose number is right.

## Who does what

Job titles vary between companies, but the split is usually close to this:

| Role | Main question | Typical output |
| --- | --- | --- |
| Software engineer | How does the shop take an order? | The shop application |
| Data engineer | How does order data arrive correct and on time? | Pipelines, tables, monitoring |
| Data analyst | What happened, and why? | Reports, dashboards |
| Data scientist | What will probably happen next? | Models, experiments |
| Analytics engineer | How should tables be shaped for analysis? | Tested SQL models |

In a small company one person may do three of these jobs. In a large one, data engineers may specialise in streaming, platforms or one business area.

## A very small pipeline

Here is a complete pipeline in about 30 lines. It uses only Python, with nothing else to install. Do not worry if you cannot read every line yet; [Python basics](#/03-python/01-python-basics) covers the language. Follow the four comments.

The raw export has three real-life faults. Order 1002 appears twice, order 1003 has no amount because its payment failed, and every value is text, including the numbers.

```python
import csv, io, sqlite3

RAW = """order_id,customer,amount,status,ordered_at
1001,asha,499.00,paid,2026-03-01T09:12:00
1002,ravi,1250.50,paid,2026-03-01T10:40:00
1002,ravi,1250.50,paid,2026-03-01T10:40:00
1003,meera,,failed,2026-03-01T11:05:00
1004,asha,300.00,paid,2026-03-02T08:30:00
"""

# 1. Extract: read the export exactly as the shop produced it
rows = list(csv.DictReader(io.StringIO(RAW)))

# 2. Transform: drop repeats, keep paid orders, turn text into numbers
seen, clean = set(), []
for r in rows:
    if r["order_id"] in seen or r["status"] != "paid":
        continue
    seen.add(r["order_id"])
    clean.append((int(r["order_id"]), r["customer"], float(r["amount"]), r["ordered_at"][:10]))

# 3. Load: put the clean rows in a database table
db = sqlite3.connect(":memory:")
db.execute("CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer TEXT, amount REAL, order_date TEXT)")
db.executemany("INSERT INTO orders VALUES (?, ?, ?, ?)", clean)

# 4. Serve: answer the question
print(f"rows read: {len(rows)}, rows loaded: {len(clean)}")
for day, n, total in db.execute(
    "SELECT order_date, COUNT(*), SUM(amount) FROM orders GROUP BY order_date ORDER BY order_date"
):
    print(day, n, total)
```

```output
rows read: 5, rows loaded: 3
2026-03-01 2 1749.5
2026-03-02 1 300.0
```

These steps have a name you will hear daily: **ETL**, short for extract, transform, load. When the raw data is loaded first and transformed afterwards inside the destination, it is called **ELT**. [ETL and ELT](#/04-modeling-warehousing/05-etl-vs-elt) compares them.

Look at the line that prints how many rows were read and loaded. Two rows disappeared, and we can say why. A pipeline that silently drops rows is worse than one that crashes, because people keep trusting its numbers.

## What "good" means

A data engineer is judged on five things:

- **Correct**: the numbers match reality and the rules are agreed.
- **On time**: the data is ready when people need it. The age of the newest data is called **freshness**.
- **Reliable**: it survives a failed network or a bad file, and can be run again safely.
- **Secure**: only the right people see personal data.
- **Affordable**: the cost makes sense for the value.

These pull against each other. Data that is seconds old usually costs more to run and is harder to keep correct than data refreshed each night. If the sales meeting is once a day, nightly is the better design. Asking "what decision will you make with this, and when?" is one of the most useful habits in the job.

## The skills, in learning order

1. **SQL**, the language for asking databases questions. You will use it constantly.
2. **Python**, for the jobs that SQL does not suit.
3. **The basics in this track**: the shell, Git, networks, file formats, databases, containers.
4. **Modelling**: how to shape tables so that people can use them.
5. **Large-scale tools** such as Spark and Kafka, for data too big or too fast for one machine.
6. **One cloud** in depth. The other clouds are then mostly new names for ideas you already know.

**Tools change; the ideas repeat.** Learn why a tool exists and the next one is much quicker to pick up.

## In production

The script works on five rows on your laptop. A real pipeline has extra duties:

- It runs on a schedule, with no person present. This is **orchestration**.
- It may handle far more data than fits in memory.
- It sends an alert when it fails, or when it succeeds with suspicious numbers.
- It can be run twice for the same day without doubling the sales.
- Its code is reviewed by a colleague and tested before release.

Much of the work is not new building. It is investigating why a number looks wrong, handling a source that changed its format, and agreeing definitions with people. "What counts as a sale?" sounds trivial. Is a refunded order a sale? Writing the answer down is part of the work.

> **Interview:** "What does a data engineer do?" is a common opening question. Answer with a flow, not a tool list: sources, ingestion, storage, transformation, serving, and then how you keep it reliable.

## Common mistakes

- **Learning tools before the basics.** Symptom: you can start a Spark cluster but cannot explain a wrong join. Fix: get comfortable with SQL and Python first.
- **Editing the raw data.** Symptom: a bug is found and there is nothing correct to restart from. Fix: keep an untouched raw copy.
- **Dropping bad rows in silence.** Symptom: totals are slightly low and nobody knows why. Fix: count rows in and out, and record the reasons.
- **Building real-time by default.** Symptom: an expensive system feeds a report that is read weekly. Fix: ask how fresh the data must be.
- **Reporting straight from the shop's live database.** Symptom: checkout slows down when a report runs. Fix: copy the data out and report from the copy.

## Practice

```exercise
{"task":"The manager now asks: \"Who are our best customers?\" Add a query to the end of the script that prints each customer and their total spend, highest first. Predict the result before you run it.","hint":"Use `GROUP BY customer` and `ORDER BY` the total with `DESC`.","solution":"for customer, total in db.execute(\n    \"SELECT customer, SUM(amount) FROM orders GROUP BY customer ORDER BY SUM(amount) DESC\"\n):\n    print(customer, total)\n\n# ravi 1250.5\n# asha 799.0","lang":"python"}
```

```exercise
{"task":"Pick an app you use, such as food delivery. List three sources of data behind it, one question the business would ask, and one thing that could make the answer wrong.","hint":"Think of the order, the rider's phone and the payment. What if one of them reports late, or twice?","solution":"Example: food delivery.\nSources: orders database, rider location events, payment provider.\nQuestion: what is the average delivery time per area?\nRisk: a rider's phone loses signal and sends 'delivered' 20 minutes late, so that delivery looks slow. We should use the time the event happened, not the time it reached us.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Two teams report different sales totals from the same shop. What is the best data engineering fix?","options":["Ask the teams to compare spreadsheets each week","Build one clean table with agreed rules that both teams read","Buy a faster database","Give both teams access to the raw export"],"answer":1,"why":"The rules must live in one place. Raw access for both teams sounds helpful, but each would still apply its own rules and the totals would still differ."},{"q":"In the example script, why were only 3 of 5 rows loaded?","options":["Python skipped rows it could not read","The database was full","One row was a repeat and one was a failed payment","The dates were wrong"],"answer":2,"why":"Order 1002 appeared twice and order 1003 had status `failed`. Both were removed by rules we wrote on purpose. The script did not hit an error."},{"q":"Why keep an untouched raw copy of source data?","options":["So you can rebuild everything after fixing a bug","Because dashboards read raw data faster","Because the law always requires it"],"answer":0,"why":"Raw data is the starting point for any repair. Dashboards should read clean tables. Some laws in fact limit how long you may keep personal data."},{"q":"A report is read once every Monday morning. How fresh should its data be?","options":["Updated every second","It does not matter at all","Refreshed before Monday morning, for example nightly"],"answer":2,"why":"Freshness should match the decision. Real-time would add cost and complexity that nobody uses."},{"q":"Which task is closest to a data engineer's work?","options":["Designing the shop's checkout page","Making sure yesterday's orders arrive complete by 6 am","Choosing next year's product range"],"answer":1,"why":"Dependable delivery of correct data is the core of the role. The checkout page belongs to software engineers, and the product range is a business decision that uses the data."}]
```

```cards
[{"q":"What is a data pipeline?","a":"A chain of steps that moves data from a source to a destination and improves it on the way."},{"q":"What does ETL stand for?","a":"Extract, transform, load."},{"q":"How does ELT differ from ETL?","a":"The raw data is loaded first and transformed afterwards, inside the destination."},{"q":"What is a source system?","a":"The system where the data is created, such as the shop's orders database."},{"q":"What is freshness?","a":"How old the newest available data is."},{"q":"Name the five qualities of a good pipeline.","a":"Correct, on time, reliable, secure and affordable."},{"q":"Why not run big reports on the live shop database?","a":"Heavy queries compete with customers' orders and can slow the shop down."}]
```

## Sources

- [Google Cloud: Professional Data Engineer role](https://cloud.google.com/learn/certification/data-engineer)
- [AWS: What is a data pipeline?](https://aws.amazon.com/what-is/data-pipeline/)
