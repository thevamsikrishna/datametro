---
title: Medallion architecture
level: intermediate
minutes: 35
summary: Organise a lakehouse into bronze, silver and gold layers, decide what belongs in each, and build the flow so that bad rows are caught and not lost.
---

## The problem

Kettle Lane sells smart kettles that report their temperature. Readings arrive as JSON all day. Three people use them, each with their own script:

- The app team wants the average temperature per kettle.
- Support wants to find broken sensors.
- Data science wants every reading.

Each script removes duplicates and bad values in its own way. The averages do not match. When the kettle firmware changes a field name, three scripts break. And when somebody asks "was this strange value in the original data, or did we make it?", no one can tell.

The missing thing is an agreed order of work: keep the original, clean it once, then build the answers. The **medallion architecture** is a popular name for that order. It has three layers named after medals.

## The three layers

- **Bronze:** data as it arrived. No opinions. It answers "what did the source send us?"
- **Silver:** cleaned, typed, deduplicated and joined to basic reference data. One trusted row per real event or thing. It answers "what is true?"
- **Gold:** shaped for a particular use, such as a star schema, a daily summary or a feature table. It answers "what does the business want to know?"

```flow
{
 "title": "Kettle readings through three layers",
 "nodes": [
  {
   "id": "dev",
   "label": "Kettles",
   "col": 0,
   "row": 1,
   "detail": "Devices send JSON. Networks retry, so the same reading can arrive twice."
  },
  {
   "id": "bronze",
   "label": "Bronze readings",
   "col": 1,
   "row": 1,
   "detail": "The raw payload as text, plus load time and file name. Append only. Kept so that everything after it can be rebuilt."
  },
  {
   "id": "silver",
   "label": "Silver readings",
   "col": 2,
   "row": 1,
   "detail": "Typed columns, one row per reading, impossible values removed. The shared source for everyone."
  },
  {
   "id": "quar",
   "label": "Quarantine",
   "col": 2,
   "row": 2,
   "detail": "Rows that failed a rule, with the reason. Somebody owns this table and looks at it."
  },
  {
   "id": "gold1",
   "label": "Gold: daily average",
   "col": 3,
   "row": 0,
   "detail": "One row per kettle per day for the app."
  },
  {
   "id": "gold2",
   "label": "Gold: sensor health",
   "col": 3,
   "row": 2,
   "detail": "Error counts per kettle for support."
  },
  {
   "id": "ds",
   "label": "Data science",
   "col": 3,
   "row": 1,
   "detail": "Reads silver directly, because it needs every clean reading and not a summary."
  }
 ],
 "edges": [
  [
   "dev",
   "bronze",
   "append"
  ],
  [
   "bronze",
   "silver",
   "clean"
  ],
  [
   "bronze",
   "quar",
   "reject with reason"
  ],
  [
   "silver",
   "gold1",
   "aggregate"
  ],
  [
   "quar",
   "gold2",
   "count"
  ],
  [
   "silver",
   "ds",
   "read"
  ]
 ]
}
```

> **Tip:** The names are only labels. dbt projects often say staging, intermediate and marts. Older warehouses said staging, core and data mart. The idea is the same: raw, then trusted, then useful.

## What to do in each layer

| | Bronze | Silver | Gold |
|---|---|---|---|
| Changes allowed | Add load details only | Types, names, dedupe, rules, joins to reference data | Aggregates, business rules, star schema |
| Column types | Mostly text or variant | Correct types | Correct types |
| Loading | Append | Merge or incremental | Rebuild or incremental |
| Readers | Engineers | Analysts, data science, gold jobs | Dashboards, apps, business users |
| Grain | One row per message received | One row per real event | Whatever the question needs |

**Why keep bronze as text?** If the source starts sending `"98.5 C"` where it sent `98.5`, a typed bronze table rejects the row, or fails the load. A text column accepts it, and silver decides what to do. You never lose data to a surprise.

**Why must silver keep the detail?** Because gold will change. If silver is already a daily average, nobody can ask an hourly question later.

## Worked example

Bronze first. Notice the duplicate, the impossible value and the text that is not a number.

```sql
CREATE TABLE bronze_readings (payload TEXT, source_file TEXT, loaded_at TEXT);
INSERT INTO bronze_readings VALUES
 ('{"id":"r1","kettle":"K7","ts":"2026-03-01T08:00:00","temp":"98.5"}', 'a.json','2026-03-01T09:00:00'),
 ('{"id":"r1","kettle":"K7","ts":"2026-03-01T08:00:00","temp":"98.5"}', 'b.json','2026-03-01T10:00:00'),
 ('{"id":"r2","kettle":"K7","ts":"2026-03-01T18:00:00","temp":"91.5"}', 'b.json','2026-03-01T19:00:00'),
 ('{"id":"r3","kettle":"K9","ts":"2026-03-01T08:05:00","temp":"870"}',  'a.json','2026-03-01T09:00:00'),
 ('{"id":"r4","kettle":"K9","ts":"2026-03-01T08:10:00","temp":"ERR"}',  'a.json','2026-03-01T09:00:00'),
 ('{"id":"r5","kettle":"K9","ts":"2026-03-02T08:00:00","temp":"96.0"}', 'c.json','2026-03-02T09:00:00');
```

Next, one view that parses and labels every row, so that good and bad rows come from the same rules.

```sql
CREATE VIEW checked AS
WITH parsed AS (
  SELECT payload ->> '$.id' AS reading_id, payload ->> '$.kettle' AS kettle_id,
         payload ->> '$.ts' AS read_at, payload ->> '$.temp' AS temp_text,
         source_file, loaded_at,
         ROW_NUMBER() OVER (PARTITION BY payload ->> '$.id' ORDER BY loaded_at) AS rn
  FROM bronze_readings)
SELECT *, CASE
    WHEN reading_id IS NULL OR kettle_id IS NULL THEN 'missing key'
    WHEN temp_text IS NULL OR temp_text GLOB '*[^0-9.]*' THEN 'not a number'
    WHEN CAST(temp_text AS REAL) > 110 THEN 'out of range'
  END AS problem
FROM parsed WHERE rn = 1;

CREATE TABLE silver_readings AS
SELECT reading_id, kettle_id, read_at, CAST(temp_text AS REAL) AS temp_c, loaded_at
FROM checked WHERE problem IS NULL;

CREATE TABLE quarantine_readings AS
SELECT reading_id, kettle_id, temp_text, problem, source_file FROM checked WHERE problem IS NOT NULL;

SELECT reading_id, kettle_id, read_at, temp_c FROM silver_readings;
SELECT * FROM quarantine_readings;
```

```output
reading_id | kettle_id | read_at             | temp_c
-----------+-----------+---------------------+-------
r1         | K7        | 2026-03-01T08:00:00 | 98.5
r2         | K7        | 2026-03-01T18:00:00 | 91.5
r5         | K9        | 2026-03-02T08:00:00 | 96.0

reading_id | kettle_id | temp_text | problem      | source_file
-----------+-----------+-----------+--------------+------------
r3         | K9        | 870       | out of range | a.json
r4         | K9        | ERR       | not a number | a.json
```

Six messages became three good readings, two rejected ones and one duplicate. Check that nothing vanished without a reason, then build gold.

```sql
SELECT (SELECT COUNT(*) FROM bronze_readings) AS bronze,
       (SELECT COUNT(*) FROM silver_readings) AS silver,
       (SELECT COUNT(*) FROM quarantine_readings) AS quarantined,
       (SELECT COUNT(*) - COUNT(DISTINCT payload ->> '$.id') FROM bronze_readings) AS duplicates;

CREATE TABLE gold_daily_temp AS
SELECT kettle_id, substr(read_at, 1, 10) AS day, COUNT(*) AS readings, ROUND(AVG(temp_c), 1) AS avg_temp_c
FROM silver_readings GROUP BY kettle_id, day;
SELECT * FROM gold_daily_temp ORDER BY kettle_id, day;
```

```output
bronze | silver | quarantined | duplicates
-------+--------+-------------+-----------
6      | 3      | 2           | 1

kettle_id | day        | readings | avg_temp_c
----------+------------+----------+-----------
K7        | 2026-03-01 | 2        | 95.0
K9        | 2026-03-02 | 1        | 96.0
```

Silver plus quarantined plus duplicates equals bronze. This **reconciliation** is one of the most useful checks you can add to a pipeline.

## How strict should you be?

The layers are a guide, not a law. Some judgement calls:

- **Do you need all three?** A small, clean source may go from bronze straight to gold. An extra table that adds nothing is only cost and delay.
- **Can silver be a star schema?** Many teams keep silver close to the source's entities (customers, orders) and put the [star schema](#/04-modeling-warehousing/03-star-schema) in gold. Either works. Write down the choice.
- **Where do business rules go?** Rules everyone agrees on, such as "a temperature above 110 is a fault", go in silver. Rules one team needs, such as "a VIP is a customer with ten orders", go in gold.

## In production

- **Give each layer its own schema and permissions.** Bronze is for the pipeline and a few engineers. It holds personal data that has not been masked.
- **Rebuilding is your safety net.** Practise it: drop silver, rebuild from bronze, compare totals. If you cannot, the design is only a drawing.
- **Do not write from ingestion straight into silver.** One bad record or schema change then stops the load, and you have no raw copy to repair from.
- **Watch the quarantine rate.** Two rejected rows a day is normal life. Two thousand is an incident. Alert on the share, not on the count.
- **Merge into silver by key,** so that a rerun does not duplicate rows. See [incremental loads](#/04-modeling-warehousing/09-incremental-loads-cdc).
- **Each hop adds delay.** Three hourly jobs in a row can make gold three hours old. Run them by dependency, or as a stream.
- **Set retention for bronze.** Long enough to rebuild, short enough for cost and privacy rules. A deletion request must reach every layer.

> **Interview:** "What goes in silver?" is a favourite. Say: typed, deduplicated, validated, still at full detail, and shared by several users.

## Common mistakes

- **Cleaning in bronze.** Symptom: you cannot prove what the source sent. Fix: store the payload untouched and add only load details.
- **Dropping bad rows silently.** Symptom: totals are lower than the source and nobody knows why. Fix: a quarantine table with a reason, and a reconciliation query.
- **Dashboards on bronze or silver.** Symptom: each dashboard repeats the same logic and they disagree. Fix: move shared logic into gold.
- **One gold table per dashboard.** Symptom: 300 gold tables and five definitions of revenue. Fix: shared facts and dimensions first, small summaries on top.
- **Aggregating in silver.** Symptom: a new question cannot be answered. Fix: keep the detail in silver.

## Practice

```exercise
{
 "task": "Put each step in a layer: (a) add the file name to each row, (b) convert text dates to real dates, (c) monthly revenue by region, (d) remove repeated events with the same id, (e) store the API response as it came, (f) flag customers likely to leave, using the marketing team's definition.",
 "hint": "Ask: is it raw, is it true for everyone, or is it for one use?",
 "solution": "(a) Bronze: load details.\n(b) Silver: types.\n(c) Gold: an aggregate for a business question.\n(d) Silver: one row per real event.\n(e) Bronze: untouched payload.\n(f) Gold: one team's rule.",
 "lang": "text"
}
```

```exercise
{
 "task": "Build a gold table for the support team: for each kettle, the number of good readings, the number of rejected readings, and the share rejected as a percentage. Include kettles that only appear on one side.",
 "hint": "Stack silver and quarantine with UNION ALL, with a 0 or 1 column for rejected, then group once.",
 "solution": "WITH all_rows AS (\n  SELECT kettle_id, 0 AS rejected FROM silver_readings\n  UNION ALL\n  SELECT kettle_id, 1 FROM quarantine_readings)\nSELECT kettle_id,\n       SUM(1 - rejected) AS good,\n       SUM(rejected) AS rejected,\n       ROUND(100.0 * SUM(rejected) / COUNT(*), 1) AS pct_rejected\nFROM all_rows\nGROUP BY kettle_id\nORDER BY kettle_id;\n\n-- Result\n-- kettle_id | good | rejected | pct_rejected\n-- ----------+------+----------+-------------\n-- K7        | 2    | 0        | 0.0\n-- K9        | 1    | 2        | 66.7",
 "lang": "sql"
}
```

## Check yourself

```quiz
[
 {
  "q": "Why store bronze fields mostly as text?",
  "options": [
   "Text takes less space than numbers",
   "An unexpected value is kept and handled later, not lost at load time",
   "Dashboards read text faster"
  ],
  "answer": 1,
  "why": "A typed column would reject the surprise or stop the load. Text usually takes more space, not less."
 },
 {
  "q": "Which layer should hold one trusted row per real event, at full detail?",
  "options": [
   "Bronze",
   "Gold",
   "Silver"
  ],
  "answer": 2,
  "why": "Bronze can hold duplicates, and gold is often aggregated."
 },
 {
  "q": "A reading of 870 degrees arrives. What is the best treatment?",
  "options": [
   "Send it to quarantine with a reason",
   "Delete it",
   "Change it to the average"
  ],
  "answer": 0,
  "why": "Deleting hides a broken sensor, and an invented average hides it even better. Quarantine keeps the evidence."
 },
 {
  "q": "Bronze has 1,000 rows, silver 940, quarantine 20, and 30 duplicates were removed. What do you conclude?",
  "options": [
   "All is well",
   "Silver has too many rows",
   "Quarantine is too small",
   "Ten rows are missing without a reason"
  ],
  "answer": 3,
  "why": "940 + 20 + 30 is 990. Ten rows were lost somewhere, often in an inner join."
 },
 {
  "q": "When may you skip a layer?",
  "options": [
   "Never, all three are required",
   "When the layer would add nothing for a small, clean source",
   "Only when the data is streaming"
  ],
  "answer": 1,
  "why": "The layers are a pattern, not a rule. Keep the raw copy in any case."
 }
]
```

```cards
[
 {
  "q": "Bronze in one line?",
  "a": "Data as it arrived, append only, with load details."
 },
 {
  "q": "Silver in one line?",
  "a": "Typed, deduplicated, validated data at full detail."
 },
 {
  "q": "Gold in one line?",
  "a": "Data shaped for a use: star schemas, summaries, feature tables."
 },
 {
  "q": "What is a quarantine table?",
  "a": "Rejected rows kept with the reason, so nothing disappears silently."
 },
 {
  "q": "What is reconciliation between layers?",
  "a": "Checking that rows in equal rows out plus rejected plus duplicates."
 },
 {
  "q": "What is the real test of a medallion design?",
  "a": "You can drop silver and gold and rebuild them from bronze."
 }
]
```

## Sources

- [Databricks: What is the medallion lakehouse architecture?](https://docs.databricks.com/aws/en/lakehouse/medallion)
- [Microsoft Fabric: Implement medallion lakehouse architecture](https://learn.microsoft.com/en-us/fabric/onelake/onelake-medallion-lakehouse-architecture)
- [dbt: How we structure our dbt projects](https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview)
