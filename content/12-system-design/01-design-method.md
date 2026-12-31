---
title: A method for any data design question
level: intermediate
minutes: 30
summary: Work through any data design question in seven steps, from vague request to a defended architecture.
---

## The problem

Your manager says: "We need a platform for our order data. Can you design it?" You open a drawing tool and place Kafka, Spark and a warehouse on the page. A week later finance says they only wanted one report by 08:00, and the source is a single database with 200,000 orders a day. You designed a truck to carry a letter.

Most bad designs do not fail because of the wrong tool. They fail because someone drew before they asked. This lesson gives you a fixed order of work. It is the same at a whiteboard, in an interview and in a real design document.

## The seven steps

```steps
{"title":"From vague request to defended design","steps":[{"title":"1. Clarify","text":"Who uses the result, and what do they decide with it? What are the sources? How fresh, how correct, how long kept? Write down what is **out of scope**."},{"title":"2. Estimate","text":"Events a day, bytes per event, peak against average, retention, number of readers. Rough numbers remove most tools from the list."},{"title":"3. Draw the simplest flow","text":"Source, ingest, store, transform, serve. One box each. Say one sentence about each arrow: what moves, how often, how it is retried."},{"title":"4. Model the data","text":"Name the main tables, the grain (what one row means), the key and the partition column. A design without a data model is only a shopping list."},{"title":"5. Choose and compare","text":"For each box, give your choice, one real alternative, and the fact that would change your mind."},{"title":"6. Break it","text":"Walk along the arrows and ask: what if this is late, sent twice, wrong, or down for four hours?"},{"title":"7. Operate it","text":"Alerts, access control, cost, deployment, and how to rerun an old day. Then say what you would build first."}]}
```

## Step 1: the questions that matter

A **functional requirement** says what the system does: "show sales per store per day". A **non-functional requirement** says how well: how fast, how fresh, how safe. Beginners collect the first kind. The second kind decides the architecture.

| Question | Why it changes the design |
| --- | --- |
| What decision is made with this data, and how often? | A decision made once a day never needs seconds of freshness |
| How old may the data be? | Hours means batch. Seconds means streaming, and people on call |
| What happens if a number is wrong? | Billing needs reconciliation. A trend chart may accept 1% error |
| How many people or systems read it, and how? | Ten analysts and ten thousand app users need different stores |
| Can history change? | Late and corrected records need MERGE or reprocessing |
| Does it contain personal or payment data? | Adds masking, access control, deletion and region limits |
| What does the team already run well? | A tool nobody can operate is a risk, not a feature |

When nobody can answer, state an assumption aloud: "I assume 2 million orders a day; if it is 200 million, the ingest part changes." An honest assumption is better than silence.

> **Interview:** Spend the first five minutes on questions, but do not ask twenty. Pick the four or five whose answers would change your drawing, and say why each one matters.

## Worked example: "sales data for managers"

ShopKart sells online. Managers want sales by city and category. You ask your questions and learn:

- Managers look at the report at 08:00 and again after lunch.
- The source is one PostgreSQL database with 2 million orders a day, each with about three lines.
- Refunds can arrive up to 30 days later.
- 40 managers use it. Customer names are not needed.

**Estimate.** 2 million orders times 3 lines is 6 million rows a day. At 300 bytes each that is 1.8 GB a day, about 657 GB a year before compression. This is small. One warehouse handles it, and there is no reason for a streaming platform.

**Flow.** Click each box.

```flow
{"title":"ShopKart sales, the simplest design that works","nodes":[{"id":"db","label":"PostgreSQL replica","col":0,"row":0,"detail":"A read replica of the shop database, so extraction never slows down checkout. Rows are chosen by `updated_at`, with a 1 hour overlap so rows committed late are not missed. Watch replica lag before starting."},{"id":"raw","label":"Raw files","col":1,"row":0,"detail":"Parquet in object storage under `orders/load_date=2026-03-12/`. Kept unchanged for 1 year, so every later step can be rebuilt without touching the source. No customer names are extracted."},{"id":"wh","label":"Warehouse tables","col":2,"row":0,"detail":"`fact_order_line`, one row per order line, key `order_id + line_no`, partitioned by order date. Loaded with MERGE because refunds change rows up to 30 days old. The overlap creates duplicates and MERGE removes them."},{"id":"mart","label":"Sales by city and day","col":3,"row":0,"detail":"A small table: one row per city, category and day. The last 31 days are rebuilt on every run, so late refunds appear without special logic."},{"id":"bi","label":"Dashboard","col":4,"row":0,"detail":"40 managers. Reads only the small table, so it is fast. Shows the time of the last successful load, so nobody has to guess whether it is fresh."},{"id":"orch","label":"Scheduler and checks","col":2,"row":1,"detail":"Runs at 05:00 and 12:30. Two retries, then a page to the on-call engineer. Compares row count and total amount with the source before publishing the small table."}],"edges":[["db","raw","twice a day"],["raw","wh","MERGE"],["wh","mart","rebuild 31 days"],["mart","bi","SQL"],["orch","raw","starts"],["orch","mart","checks, then publishes"]]}
```

**Choices.** This is how to write them down:

| Part | Choice | Alternative | What would change my mind |
| --- | --- | --- | --- |
| Movement | Twice-daily batch | Change data capture | Managers need data under 15 minutes old |
| Store | Cloud warehouse | Lakehouse with Spark | Many terabytes a day, or files and machine learning users |
| Late refunds | MERGE and rebuild 31 days | Rebuild all history nightly | History stays tiny; then a full rebuild is simpler |
| Serving | Small pre-computed table | Query the fact table directly | Managers begin to ask free-form questions |

**Break it.** The 05:00 run fails: retries, then a page, and three hours remain before 08:00. The job runs twice: MERGE on the key gives the same result. A bad release doubles the amounts: the check against the source stops publishing, and yesterday's table stays visible. The source adds a column: extraction names its columns, so nothing breaks, and an alert tells you.

## The same design in each environment

Draw with generic names first, then translate. If you can only design with one vendor's product names, you have learned a catalog and not a method.

| Part | AWS | Azure | Google Cloud | On-prem |
| --- | --- | --- | --- | --- |
| Raw files | S3 | ADLS Gen2 | Cloud Storage | HDFS or MinIO |
| Extract | Glue or DMS | Data Factory | Datastream or a Spark job | Airflow with Spark or an ETL tool |
| Warehouse | Redshift, or Athena with Iceberg | Fabric or Databricks | BigQuery | Trino with Iceberg, or a warehouse appliance |
| Schedule | MWAA or Step Functions | Data Factory | Managed Service for Apache Airflow (formerly Cloud Composer) | Airflow |
| Secrets | Secrets Manager | Key Vault | Secret Manager | HashiCorp Vault |

## In production

A real design becomes a short document, often two to four pages: context, requirements, estimate, diagram, choices, risks, rollout plan and open questions. Two habits make it useful.

**Record decisions.** An *architecture decision record* is half a page: the situation, the choice, the alternatives and the consequences. A year later someone will ask why you did not use streaming. The answer should not depend on who still works there.

**Build a thin slice first.** Take one table through every box, including the alert, the access rule and the rerun. This finds the network and permission problems in week one. Building all of ingest, then all of transform, finds them in month four.

Also plan the way back. Prefer choices that are easy to reverse, such as open file formats and SQL kept in Git. Spend your careful thinking on the ones that are hard to reverse: the grain of the main table, the event schema, the cloud region and where personal data goes.

## Common mistakes

- **Drawing before asking.** Symptom: the first review is about the purpose and not the design. Fix: put requirements and out-of-scope items at the top and get them agreed.
- **Real-time by default.** Symptom: a streaming system feeds a report opened once a day. Fix: ask what decision changes if the data is an hour newer.
- **Only the happy path.** Symptom: the first duplicate or late file needs a manual repair. Fix: for each arrow, write what happens when data is late, repeated, wrong or missing.
- **Tool names without reasons.** Symptom: you cannot answer "why not X?". Fix: one alternative and one deciding fact per box.
- **No numbers.** Symptom: the group argues about scale from feelings. Fix: write estimates with units, even when the inputs are assumptions.

## Practice

```exercise
{"task":"A hospital group says: we want one place for appointment data from 12 hospitals. Write the five questions you would ask first, and say for each one what part of the design changes with the answer.","hint":"Think about freshness, source systems, identity of the patient, privacy, and corrections.","solution":"1. Who uses it and for what decision? Planning staff next month: batch. Showing free slots to patients now: a live operational store.\n2. How does each hospital expose data: database, files or API? Decides the connectors, and whether we need a landing area for files.\n3. Does the same patient have one id in all hospitals? If not, we need a matching step and a mapping table.\n4. Which laws and hospital rules apply, and who may see names or reasons for a visit? Decides masking, row access by hospital, region and audit logs.\n5. Do appointments change after they are created (moved, cancelled)? If yes, we need keys, MERGE and probably history of status.\nThen state assumptions: for example 12 hospitals x 3,000 appointments = 36,000 rows a day, so volume is not the hard part. Privacy and matching are.","lang":"text"}
```

```exercise
{"task":"Your colleague's design has: REST API -> Kafka -> Spark Streaming -> Cassandra -> dashboard. The API gives 5,000 weather readings once an hour. Write a simpler design and name the fact that would justify the original.","hint":"5,000 rows an hour is 120,000 a day.","solution":"Scheduled job each hour calls the API, saves the raw JSON to object storage, and upserts into one warehouse table keyed by station_id + reading_time. The dashboard reads that table.\nWhy: 120,000 rows a day, and the source only changes hourly, so streaming cannot make it fresher. Fewer systems means fewer failures.\nWhat would justify the original: thousands of sensors pushing readings every second, several independent consumers, and alerts needed within seconds.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"What should you do first when asked to design a data platform?","options":["Pick the cloud provider","Draw the ingest layer","Find out who uses the data and what they decide with it","Estimate the monthly bill"],"answer":2,"why":"Use and decisions give you freshness, correctness and scale. Cost matters, but you cannot estimate it before you know what is needed."},{"q":"Which of these is a non-functional requirement?","options":["Data must be at most 15 minutes old","Show revenue by city","Include refunds in net sales","Let users filter by category"],"answer":0,"why":"It says how well the system must work. The others describe what it does. Freshness often changes the architecture more than any feature."},{"q":"Nobody knows the data volume. What is the best response?","options":["Stop until someone measures it","Design for the largest possible scale","Leave volume out of the document","State an assumption, design for it, and say what changes if it is wrong"],"answer":3,"why":"A stated assumption can be corrected. Designing for the largest scale sounds safe but costs money and operating effort every day."},{"q":"Why extract from a read replica in the ShopKart design?","options":["Replicas always have newer data","It keeps the extraction load away from checkout","Replicas remove duplicates","It avoids the need for retries"],"answer":1,"why":"The point is to protect the source. A replica can be slightly **behind** the primary, which is why the design checks lag and uses an overlap."},{"q":"What is a thin slice?","options":["One table taken through every layer, including alerts and access","A small sample of rows for testing","The first layer built completely","A table with few columns"],"answer":0,"why":"It proves the whole path early. Completing one layer looks like progress, but it hides integration problems until late."},{"q":"Which decision deserves the most careful thought up front?","options":["The colour of the dashboard","The number of retries","The grain of the main fact table","The start minute of the schedule"],"answer":2,"why":"Grain is hard to reverse because everything downstream depends on it. Retries and schedules can be changed in a minute."}]
```

```cards
[{"q":"Seven steps of the method","a":"Clarify, estimate, draw the simplest flow, model the data, choose and compare, break it, operate it"},{"q":"Functional or non-functional: what is the difference?","a":"Functional is what the system does. Non-functional is how well: speed, freshness, safety, cost"},{"q":"Three parts of a defended choice","a":"The choice, a real alternative, and the fact that would change your mind"},{"q":"Four failure questions for every arrow","a":"What if it is late, repeated, wrong, or missing?"},{"q":"What is an architecture decision record?","a":"A half-page note: situation, choice, alternatives, consequences"},{"q":"What is the grain of a table?","a":"What exactly one row means, for example one order line"},{"q":"Why build a thin slice first?","a":"It exposes network, permission and integration problems in the first weeks"}]
```

## Sources

- [AWS Well-Architected Data Analytics Lens](https://docs.aws.amazon.com/wellarchitected/latest/analytics-lens/analytics-lens.html)
- [Azure Architecture Center: big data architectures](https://learn.microsoft.com/en-us/azure/architecture/databases/guide/big-data-architectures)
- [Managed Service for Apache Airflow overview (Google Cloud)](https://docs.cloud.google.com/composer/docs/concepts/overview)
