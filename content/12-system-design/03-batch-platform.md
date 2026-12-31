---
title: Design: a batch analytics platform
level: advanced
minutes: 45
summary: Design a nightly analytics platform for a retailer, size it, defend the choices, and plan for failure and backfill.
---

## The problem

FreshMart has 300 stores and a website. Every morning at 07:00, buyers decide what to order from suppliers. Today, 60 scripts copy data from 60 systems into one old database. When one script fails, the report is silently incomplete. Last month buyers ordered too little milk because 40 stores were missing and nobody noticed.

The task: design a platform that delivers complete, checked data by 07:00, supports 120 analysts, and can rebuild two years of history.

## Requirements and questions to ask

| Question | Answer we work with |
| --- | --- |
| When may we read the sources? | From 01:00, after stores close. Extraction must finish in 3 hours |
| How much data? | 60 sources, 200 GB a day in total, as uncompressed CSV or JSON |
| When is it needed? | 07:00 every day, stores and website together |
| Is partial data useful? | Yes, if it is clearly marked. Wrong data without a mark is worse than late data |
| Do records change later? | Yes. Returns and price corrections for up to 30 days |
| Who reads? | 120 analysts by SQL, one BI tool, one forecasting team that needs files |
| History? | 2 years available for queries, and rebuilt after logic changes |

Out of scope: live stock levels in stores. That needs a different design.

## Estimation

- **Network.** 200 GB in 3 hours is 18.5 MB/s, which is 148 Mbit/s on average. A 1 Gbit/s link is enough with room for retries.
- **Storage.** Raw files kept 90 days: 200 GB x 90 = 18 TB. Clean tables: assume 4 to 1 compression, so bronze is 50 GB a day, silver 50 GB and gold 10 GB. That is 110 GB x 730 days = 80.3 TB. Total 98.3 TB.
- **Compute.** 200 GB in 128 MiB pieces is 1,491 tasks. At 40 seconds each on 64 cores: 1,491 x 40 / 64 = 932 seconds, or 15.5 minutes for one pass. Three passes take about 47 minutes.
- **Backfill.** 730 days x 47 minutes is about 570 hours, almost 24 days on this cluster. On ten such clusters it is about 2.4 days. So backfill, not the nightly run, is the reason to want **elastic** compute that can grow for a weekend.

The timetable is now: extract 01:00 to 04:00, transform until about 05:00, checks until 05:15. That leaves nearly two hours to fix a failure. Without that spare time, the 07:00 promise is only a hope.

## The architecture

```flow
{"title":"FreshMart nightly platform","nodes":[{"id":"src","label":"60 sources","col":0,"row":0,"detail":"30 databases, 20 file drops from tills and suppliers, 10 APIs. Each has an owner, a contact and an expected arrival time in a config table. Databases are read from replicas."},{"id":"land","label":"Landing files","col":1,"row":0,"detail":"Exact copies in object storage: `source/table/load_date/run_id/`. Never edited. 90 days, 18 TB. Each load writes a manifest with row count and file sizes, so half-copied data can be recognised."},{"id":"bronze","label":"Bronze tables","col":2,"row":0,"detail":"Same data in Iceberg or Delta with types applied, plus `source_file` and `loaded_at`. Rows that cannot be parsed go to a rejects table with the reason. 50 GB a day."},{"id":"silver","label":"Silver tables","col":3,"row":0,"detail":"One clean table per business object. MERGE by business key, newest change wins. Late returns update rows up to 30 days old. Store codes and currencies are made the same across sources here."},{"id":"gold","label":"Gold tables","col":4,"row":0,"detail":"Star schemas such as `fact_sales` (one row per receipt line) and ready summaries for buyers. 10 GB a day. Built in a staging table and swapped in only after checks pass."},{"id":"bi","label":"BI and analysts","col":5,"row":0,"detail":"120 analysts and the 07:00 buyer report. Separate compute from the nightly jobs, so a heavy query at 05:00 cannot delay the load. The forecasting team reads the same tables from Spark."},{"id":"orch","label":"Orchestrator","col":2,"row":1,"detail":"One generic pipeline driven by the config table, not 60 copied scripts. Runs sources in parallel with a limit of 10. A failed source is retried alone. A deadline alert fires at 05:30 if gold is not published."},{"id":"dq","label":"Quality gate","col":4,"row":1,"detail":"Are all 300 stores present? Are row counts within the normal range? Does total revenue match the till totals within 0.1%? A failure blocks the swap, so users keep yesterday's data with its date shown."}],"edges":[["src","land","01:00 to 04:00"],["land","bronze","parse"],["bronze","silver","MERGE"],["silver","gold","build"],["gold","bi","SQL"],["orch","land","starts"],["dq","gold","allows publishing"]]}
```

The most important idea is the gate before publishing. Compute into a table nobody reads, check it, then switch. This is called *write, audit, publish*. Example code for Iceberg in Spark (not run here):

```sql
-- 1. build next to the live table
CREATE OR REPLACE TABLE stage.fact_sales_day AS
SELECT * FROM silver.receipt_line WHERE sale_date = DATE '2026-03-12';

-- 2. audit: this must return no rows
SELECT store_id FROM ref.open_stores
EXCEPT
SELECT DISTINCT store_id FROM stage.fact_sales_day;

-- 3. publish: replaces exactly the days in the source, in one commit
INSERT OVERWRITE gold.fact_sales SELECT * FROM stage.fact_sales_day;
```

Step 3 needs `spark.sql.sources.partitionOverwriteMode=dynamic`. With the static mode, an overwrite can replace the entire table.

## Main choices

| Choice | Alternative | Why this one |
| --- | --- | --- |
| Nightly batch | Streaming | Buyers decide once a day. Streaming adds on-call work with no better decision |
| Lakehouse: open tables on object storage | Warehouse only | SQL users and a Spark team share the same tables. With SQL users only, a warehouse alone is simpler |
| Config-driven pipeline | One pipeline per source | 60 copies means 60 places to fix each bug. Truly odd sources still get their own code |
| Overwrite a day, MERGE only for late changes | Append only | Rerunning a day must not create duplicates |
| Publish partial data with a warning after 06:30 | Always wait for everything | 298 stores and a clear banner are better than no order. The business must choose this, not you |

## Failure cases

- **One source is late.** The other 59 continue. Its tables keep yesterday's rows, and a banner names the missing source. When it arrives, only its branch and the tables below it run again.
- **A file is half copied.** The manifest row count does not match. The load fails before bronze and is retried.
- **A column is renamed at the source.** Extraction names its columns, so it fails at once with a clear message. It does not fill the table with NULLs.
- **The transform dies at 04:40.** The orchestrator restarts from the failed task. Overwriting a day makes the retry safe.
- **Wrong logic is found after three weeks.** Table snapshots only help within their retention. Raw data and code in Git let you rebuild those 21 days: 21 x 47 minutes is about 16.5 hours on the small cluster.
- **The region is down at 02:00.** Decide beforehand whether this report needs a second region. See [Reliability, SLAs and disaster recovery](#/12-system-design/09-reliability-dr).

## The same design in each environment

| Part | AWS | Azure | Google Cloud | On-prem |
| --- | --- | --- | --- | --- |
| Landing | S3 | ADLS Gen2 | Cloud Storage | HDFS, or MinIO |
| Extraction | DMS, Glue | Data Factory with a self-hosted runtime | Datastream, or Spark over JDBC | NiFi, Informatica or Spark |
| Transform | Glue or EMR | Databricks or Fabric | Managed Service for Apache Spark (formerly Dataproc), or BigQuery SQL | Spark on YARN or Kubernetes |
| Tables | Iceberg in the Glue catalog | Delta in Unity Catalog or OneLake | BigQuery, or Iceberg | Iceberg or Hive tables |
| SQL | Athena or Redshift | Databricks SQL or a Fabric warehouse | BigQuery | Trino |
| Orchestrate | MWAA or Step Functions | Data Factory | Managed Service for Apache Airflow (formerly Cloud Composer) | Airflow |
| Backfill compute | Temporary cluster | Temporary cluster | Temporary cluster or slots | Borrow daytime capacity, so allow weeks |

The last row is the biggest real difference. On-prem you cannot rent ten clusters for a weekend. You design smaller backfills, or keep pre-aggregated history.

## In production

Track three measures for the platform: the time gold was published, the share of days it was ready before 07:00, and the number of times users found an error before you did. The third is the most honest.

Give each source an owner and a written *data contract*: which columns, which types, when it arrives, and how changes are announced. Most night-time failures begin in someone else's system.

Compact small files and expire old snapshots every week, or queries slow down and storage grows quietly. And practise a backfill of one month before you need it, on separate compute.

## Common mistakes

- **Publishing before checking.** Symptom: users see half-loaded numbers at 06:00. Fix: build in staging, check, then swap.
- **No raw copy.** Symptom: a logic bug cannot be repaired because the source has already changed. Fix: keep landing files unchanged for an agreed period.
- **One giant job.** Symptom: a failure at the end costs four hours. Fix: split by source and layer, with retries that can run twice safely.
- **Analysts and loads on the same compute.** Symptom: the load is slow on month-end mornings. Fix: separate clusters, warehouses or queues.
- **Checking only that the job is green.** Symptom: success with 40 stores missing. Fix: check completeness against a list of what should be there.

## Practice

```exercise
{"task":"The business wants the report at 05:30 instead of 07:00. Extraction cannot start earlier. Using the timetable in this lesson, propose two changes and state the new spare time.","hint":"Extraction takes 3 hours for all sources, but transforms do not have to wait for the last one.","solution":"Today: extract 01:00-04:00, transform 47 min, checks 15 min, ready about 05:02. That leaves 28 minutes of spare time, too little for one full retry.\nChange 1: start bronze and silver for each source as soon as its files land. By 04:00 most of the work is done; only the last sources and gold remain, perhaps 20 minutes.\nChange 2: double the cores for gold only, so the final pass takes about 8 minutes instead of 15.5.\nNew plan: 04:00 + 20 + 15 (checks) = 04:35. Spare time about 55 minutes, enough for one retry.\nAlso ask which sources the 05:30 decision really needs, and load those first.","lang":"text"}
```

```exercise
{"task":"Write a SQL check that lists stores that are open but sent far fewer sales rows than usual on the load date. Use tables open_stores(store_id) and store_day_counts(store_id, sale_date, row_count).","hint":"A LEFT JOIN keeps stores that sent nothing. Compare with the average of the last 28 days.","solution":"WITH usual AS (\n  SELECT store_id, AVG(row_count) AS avg_rows\n  FROM store_day_counts\n  WHERE sale_date >= DATE '2026-03-12' - INTERVAL '28' DAY\n    AND sale_date < DATE '2026-03-12'\n  GROUP BY store_id\n)\nSELECT s.store_id, COALESCE(d.row_count, 0) AS rows_today, u.avg_rows\nFROM open_stores s\nLEFT JOIN store_day_counts d\n  ON d.store_id = s.store_id AND d.sale_date = DATE '2026-03-12'\nLEFT JOIN usual u ON u.store_id = s.store_id\nWHERE COALESCE(d.row_count, 0) < 0.5 * COALESCE(u.avg_rows, 1);","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"Why is there almost two hours between the planned finish and 07:00?","options":["Analysts need time to log in","It is time to detect a failure, fix it and rerun","Storage is cheaper at night","The sources close at 05:00"],"answer":1,"why":"A plan that finishes exactly on time fails the first time anything retries. Spare time is part of the design, not waste."},{"q":"What is the main reason to want elastic compute here?","options":["The nightly run is too slow","Analysts prefer it","Backfills need about 570 hours of the normal cluster","Raw files are large"],"answer":2,"why":"The nightly run takes 47 minutes and fits easily. Two years of history on the same cluster takes about 24 days."},{"q":"The quality gate fails at 05:10. What should users see?","options":["Yesterday's tables with a clear date","An empty dashboard","Today's unchecked data","A mix of both days"],"answer":0,"why":"Known old data is safe to reason about. Unchecked new data looks normal and leads to wrong orders, which is what happened with the milk."},{"q":"Why keep landing files that are never edited?","options":["They are faster to query","They replace database backups","Tools require it","You can rebuild everything after a logic error without going back to the source"],"answer":3,"why":"Sources change and purge their data. The raw copy is your only true history. It is slower to query than the tables, not faster."},{"q":"What does 'write, audit, publish' prevent?","options":["Small files","Users reading data that has not passed its checks","Late sources","Schema changes"],"answer":1,"why":"Data is built out of sight and switched in only after checks. Late sources still happen; this pattern only controls what is visible."},{"q":"When would a warehouse alone be the better choice?","options":["When data must be kept for 2 years","When there are 60 sources","When all users work in SQL and nobody needs files or Spark","When the report is due at 07:00"],"answer":2,"why":"The lakehouse earns its extra moving parts by serving several engines. With SQL users only, one warehouse is less to operate."}]
```

```cards
[{"q":"Write, audit, publish","a":"Build in a hidden table, check it, then switch it live in one step"},{"q":"Average network speed for 200 GB in 3 hours","a":"18.5 MB/s, or 148 Mbit/s"},{"q":"Why does backfill size the platform?","a":"730 nights of 47 minutes is about 24 days on the nightly cluster"},{"q":"What is a manifest?","a":"A small file listing what a load should contain, so incomplete copies are detected"},{"q":"What is a data contract?","a":"A written agreement on columns, types, arrival time and how changes are announced"},{"q":"Safest way to make a daily reload repeatable","a":"Overwrite exactly that day's partition instead of appending"},{"q":"Risk of INSERT OVERWRITE in static mode","a":"It can replace the entire table instead of only the days in the new data"}]
```

## Sources

- [Iceberg: Spark writes and overwrite modes](https://iceberg.apache.org/docs/latest/spark-writes/)
- [Iceberg table maintenance](https://iceberg.apache.org/docs/latest/maintenance/)
- [AWS Well-Architected Data Analytics Lens](https://docs.aws.amazon.com/wellarchitected/latest/analytics-lens/analytics-lens.html)
- [Databricks: lakehouse architecture](https://docs.databricks.com/aws/en/lakehouse-architecture/)
- [Managed Service for Apache Spark (Google Cloud)](https://docs.cloud.google.com/dataproc/docs/concepts/overview)
