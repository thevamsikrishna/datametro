---
title: ETL and ELT
level: intermediate
minutes: 30
summary: Decide whether to transform data before or after loading it, and build a small ELT flow that can be corrected and rerun.
---

## The problem

Kettle Lane buys payment data from a provider. A nightly script downloads it, converts amounts from cents, drops the columns nobody uses, and loads a tidy table. It has run for a year.

Then two things happen. Finance asks for the fee on each payment, a column the script always threw away. And someone notices that Japanese yen, which has no cents, was divided by 100 all year.

To fix either one, you need the original data. But the script never kept it, and the provider only offers 90 days of history. Nine months are gone.

The script transformed first and stored only the result. This lesson is about *where* and *when* to transform, and about never being in that position.

## Three letters, two orders

Every pipeline does three jobs:

- **Extract:** read from the source.
- **Transform:** clean, convert, join, summarise.
- **Load:** write to the place where people use it.

**ETL** transforms on a separate machine, then loads the finished tables. **ELT** loads the raw data first, then transforms it inside the warehouse with SQL.

```flow
{
 "title": "The same data, two orders",
 "nodes": [
  {
   "id": "src",
   "label": "Source",
   "col": 0,
   "row": 1,
   "detail": "A database, an API or files. It does not care which method you choose."
  },
  {
   "id": "engine",
   "label": "Transform server",
   "col": 1,
   "row": 0,
   "detail": "ETL: a separate engine such as Informatica, SSIS or a Spark job. It cleans the data before the warehouse sees it."
  },
  {
   "id": "etlwh",
   "label": "Finished tables",
   "col": 2,
   "row": 0,
   "detail": "ETL: the warehouse holds only the results. If the raw data was not kept elsewhere, it is gone."
  },
  {
   "id": "raw",
   "label": "Raw tables",
   "col": 1,
   "row": 2,
   "detail": "ELT: data lands as it arrived, plus load time and file name. Nothing is thrown away."
  },
  {
   "id": "sql",
   "label": "SQL transforms",
   "col": 2,
   "row": 2,
   "detail": "ELT: the warehouse's own compute does the work. The logic is SQL in Git, often managed with dbt."
  },
  {
   "id": "mart",
   "label": "Finished tables",
   "col": 3,
   "row": 2,
   "detail": "ELT: rebuilt from raw whenever the logic changes."
  }
 ],
 "edges": [
  [
   "src",
   "engine",
   "ETL, extract"
  ],
  [
   "engine",
   "etlwh",
   "load"
  ],
  [
   "src",
   "raw",
   "ELT, extract and load"
  ],
  [
   "raw",
   "sql",
   "transform"
  ],
  [
   "sql",
   "mart",
   "write"
  ]
 ]
}
```

## Why ETL came first, and why ELT spread

Older warehouses were single, expensive machines with fixed storage and fixed compute. You did not want to fill them with raw data or keep them busy with cleaning. So the heavy work was done elsewhere.

Cloud warehouses changed the arithmetic. Storage became cheap, and compute became something you can add for an hour and then switch off. Keeping the raw data and transforming in place became sensible.

| | ETL | ELT |
|---|---|---|
| Transform runs on | A separate engine | The warehouse or lakehouse |
| Raw data kept | Only if you plan for it | Yes, by design |
| New question about old data | May need a new extract | Rerun SQL on the raw tables |
| Who can change logic | Engineers who know the tool | Anyone who knows SQL and Git |
| Sensitive data | Can be removed before landing | Lands first, so access must be tight |
| Cost to watch | Servers and licences | Warehouse compute, badly written SQL |

Neither is "the modern one". Real platforms mix them. Masking card numbers before landing is a small transform, so people sometimes write **EtLT**: a light clean-up, load, then the real transform.

**Reverse ETL** is a third term you will hear. It sends finished warehouse data *back* to business tools, such as a customer score into the sales system.

## Worked example: ELT you can correct

The payments arrive as JSON. We load them untouched, with two extra columns that say where each row came from and when.

```sql
CREATE TABLE raw_payments (payload TEXT, source_file TEXT, loaded_at TEXT);
INSERT INTO raw_payments VALUES
 ('{"id":"p1","amount":2550,"currency":"USD","fee":75,"status":"paid"}',   'pay_0301.json','2026-03-02T01:00:00'),
 ('{"id":"p2","amount":4000,"currency":"JPY","fee":120,"status":"paid"}',  'pay_0301.json','2026-03-02T01:00:00'),
 ('{"id":"p3","amount":"n/a","currency":"USD","fee":0,"status":"failed"}', 'pay_0301.json','2026-03-02T01:00:00'),
 ('{"id":"p1","amount":2550,"currency":"USD","fee":80,"status":"paid"}',   'pay_0302.json','2026-03-03T01:00:00');
```

Version one of the transform has the yen bug. It is only a view, so nothing is lost.

```sql
CREATE VIEW payments_v1 AS
SELECT payload ->> '$.id' AS payment_id,
       payload ->> '$.currency' AS currency,
       (payload ->> '$.amount') / 100.0 AS amount
FROM raw_payments;
SELECT * FROM payments_v1;
```

```output
payment_id | currency | amount
-----------+----------+-------
p1         | USD      | 25.5
p2         | JPY      | 40.0
p3         | USD      | 0.0
p1         | USD      | 25.5
```

Three problems are visible: yen is 40 instead of 4000, `n/a` became 0, and `p1` appears twice because the provider sent a correction. Fix all three, and add the fee that finance wanted.

```sql
CREATE VIEW payments_v2 AS
WITH parsed AS (
  SELECT payload ->> '$.id' AS payment_id,
         payload ->> '$.currency' AS currency,
         payload ->> '$.status' AS status,
         CASE WHEN json_type(payload, '$.amount') IN ('integer','real')
              THEN payload ->> '$.amount' END AS amount_minor,
         payload ->> '$.fee' AS fee_minor,
         loaded_at,
         ROW_NUMBER() OVER (PARTITION BY payload ->> '$.id' ORDER BY loaded_at DESC) AS rn
  FROM raw_payments)
SELECT payment_id, currency, status,
       amount_minor / CASE currency WHEN 'JPY' THEN 1.0 ELSE 100.0 END AS amount,
       fee_minor    / CASE currency WHEN 'JPY' THEN 1.0 ELSE 100.0 END AS fee
FROM parsed WHERE rn = 1;
SELECT * FROM payments_v2 ORDER BY payment_id;
```

```output
payment_id | currency | status | amount | fee
-----------+----------+--------+--------+------
p1         | USD      | paid   | 25.5   | 0.8
p2         | JPY      | paid   | 4000.0 | 120.0
p3         | USD      | failed | NULL   | 0.0
```

We changed one piece of SQL and every past row is right, including a column that was not needed a year ago. No new extract was required. That is the main argument for ELT.

The bad amount is now NULL, which is honest. `0` would have been a lie that sums nicely.

> **Tip:** Currencies have different numbers of decimals. In real code, keep them in a small reference table, not in a `CASE`.

## When ETL is the better choice

- **Data that must not land.** Card numbers, health details, or data that must stay in one country. Remove or mask it first.
- **Heavy work that SQL is bad at.** Parsing images, calling models, odd binary formats. Use Spark or Python.
- **Very large raw data with little value.** If you keep 1% of a sensor feed, filter near the source, and keep the rest in cheap object storage for a while.
- **The target is an app database.** It has no spare compute for big transforms.

Many teams land raw files in object storage first, whatever they do next. It gives you ELT's safety even with an ETL engine. That idea grows into the [lakehouse](#/04-modeling-warehousing/06-warehouse-lake-lakehouse) and the [medallion layers](#/04-modeling-warehousing/07-medallion).

## In production

- **Raw is append-only.** Never edit it by hand. Add `loaded_at`, `source_file` and a batch id, so that you can trace and replay any load.
- **Lock raw down.** It holds everything, including personal data. Analysts get the cleaned layer.
- **Set a retention rule.** "Keep raw for ever" is a cost and a privacy risk. Pick a period with the legal team.
- **Watch transform cost.** ELT makes it easy to rebuild huge tables every hour. Move big ones to [incremental loads](#/04-modeling-warehousing/09-incremental-loads-cdc).
- **Schedule by dependency.** Transform when the load has finished, not at a hopeful 03:00.
- **Keep extraction boring.** Managed connectors do the copying well. Spend your time on the models.

> **Interview:** "ETL or ELT?" Answer with conditions: where the compute is, whether raw data may be stored, and who maintains the logic. Then say what you would pick for the case given.

## Common mistakes

- **Throwing away the raw data.** Symptom: a bug from last year cannot be fixed. Fix: land raw first, even with ETL.
- **Business rules inside the extract script.** Symptom: nobody can say why some rows are missing. Fix: extract everything you are allowed to, filter later in reviewed SQL.
- **Letting bad values become zero.** Symptom: averages drift down. Fix: safe casts that give NULL, and a test that counts them.
- **Loading the same file twice.** Symptom: totals double after a retry. Fix: record loaded file names, and remove duplicates by key in the transform.
- **Reports on raw tables.** Symptom: a source rename breaks dashboards. Fix: one cleaned table between raw and everything else.

## Practice

```exercise
{
 "task": "Write a query on raw_payments that reports, per source file, how many rows were loaded and how many have an amount that is not a number. This is a check you would run after every load.",
 "hint": "json_type returns integer, real, text and so on. SUM over a comparison counts the true rows.",
 "solution": "SELECT source_file,\n       COUNT(*) AS loaded,\n       SUM(json_type(payload, '$.amount') NOT IN ('integer','real')) AS bad_amount\nFROM raw_payments\nGROUP BY source_file\nORDER BY source_file;\n\n-- Result\n-- source_file   | loaded | bad_amount\n-- --------------+--------+-----------\n-- pay_0301.json | 3      | 1\n-- pay_0302.json | 1      | 0",
 "lang": "sql"
}
```

```exercise
{
 "task": "A hospital wants appointment data in a cloud warehouse. Names and health notes must never leave the hospital network. Analysts want to change the reports every week. Sketch the flow and say which parts are ETL and which are ELT.",
 "hint": "Two needs pull in different directions. A light transform before the load can satisfy one of them.",
 "solution": "1. Inside the hospital: extract appointments, drop the notes, replace the patient id with a keyed hash (the key stays in the hospital). This is the small t, done before loading.\n2. Load the masked rows as they are into a raw schema, with loaded_at and a batch id.\n3. In the warehouse: SQL models build cleaned tables and reports. Analysts change these through Git.\nSteps 1 and 2 are ETL thinking for privacy, step 3 is ELT for flexibility. Together: EtLT.",
 "lang": "text"
}
```

## Check yourself

```quiz
[
 {
  "q": "What is the main benefit of loading raw data before transforming it?",
  "options": [
   "Queries run faster",
   "It uses less storage",
   "You can fix or extend the logic later and rebuild old results"
  ],
  "answer": 2,
  "why": "Raw data uses more storage, not less, and does not speed up queries. The gain is that mistakes are repairable."
 },
 {
  "q": "Why did ETL come before ELT?",
  "options": [
   "Warehouse storage and compute were fixed and expensive",
   "SQL could not join tables",
   "Sources had no APIs"
  ],
  "answer": 0,
  "why": "Doing the cleaning elsewhere protected a costly machine. Cheap storage and elastic compute removed that pressure."
 },
 {
  "q": "Card numbers must never be stored in the warehouse. What do you do?",
  "options": [
   "Load everything, then drop the column in a view",
   "Load everything and restrict access to raw",
   "Mask or remove them before loading"
  ],
  "answer": 2,
  "why": "Once loaded they are stored, whatever the view or the permissions say. This is a transform that must come first."
 },
 {
  "q": "An amount arrives as the text n/a. What should the cleaned table hold?",
  "options": [
   "0",
   "NULL, plus a test that counts such rows",
   "The text n/a"
  ],
  "answer": 1,
  "why": "Zero looks like a real amount and pulls averages down. Text would break the numeric column."
 },
 {
  "q": "What is reverse ETL?",
  "options": [
   "Undoing a failed load",
   "Loading before extracting",
   "Reading a table backwards",
   "Sending finished warehouse data back into business tools"
  ],
  "answer": 3,
  "why": "For example, pushing a customer score into the sales system. Undoing a load is a rollback."
 }
]
```

```cards
[
 {
  "q": "What does ETL stand for?",
  "a": "Extract, transform, load. Data is transformed before it reaches the warehouse."
 },
 {
  "q": "What does ELT stand for?",
  "a": "Extract, load, transform. Raw data lands first and is transformed in the warehouse."
 },
 {
  "q": "What is EtLT?",
  "a": "A light transform such as masking, then load, then the main transform."
 },
 {
  "q": "Which columns do you add to every raw row?",
  "a": "Load time, source file or system, and a batch id."
 },
 {
  "q": "Name two cases where ETL fits better.",
  "a": "Data that must not land, and work that SQL cannot do well."
 },
 {
  "q": "Why should raw tables be append-only?",
  "a": "So that any past state can be traced and rebuilt."
 }
]
```

## Sources

- [Microsoft: Extract, transform, load (ETL)](https://learn.microsoft.com/en-us/azure/architecture/data-guide/relational-data/etl)
- [Google Cloud: Introduction to loading, transforming and exporting data in BigQuery](https://docs.cloud.google.com/bigquery/docs/load-transform-export-intro)
- [SQLite: JSON functions and operators](https://www.sqlite.org/json1.html)
