---
title: Migrating on-prem to cloud
level: pro
minutes: 60
summary: Plan the move of a data platform to the cloud in waves, prove with SQL that the new data is right, and switch over with a tested way back.
---

## The problem

The rent contract of your data center ends in nine months. In it runs a Hadoop cluster: 40 TB of data, 210 scheduled jobs, 600 Hive tables. Finance closes the books with its reports. The board has decided: "Move it to the cloud."

Copying 40 TB is the easy part. Projects like this fail for other reasons:

- A job nobody listed feeds a report the bank supervisor needs.
- Totals differ by 0.3% and nobody can say which system is right.
- On switch day something breaks, and there is no way back.

This lesson gives you a plan for those three. It works for any cloud.

## Decide for each workload

A **workload** is a job or report with everything it needs: data, schedule, users, access rights. Do not choose one method for all. The usual choices are known as the "Rs". AWS counts seven; these are the ones you need for data.

| Choice | Meaning | Data example | Watch out |
|---|---|---|---|
| **Retire** | Switch it off | A report nobody opened for a year | Get the owner's yes in writing |
| **Retain** | Leave it for now | A database next to a factory machine | Needs a network link afterwards |
| **Rehost** | Same software on cloud machines | Hadoop on virtual machines | Fast, but all the old work stays |
| **Replatform** | Same logic, managed service | Hive SQL to managed Spark | Small differences in results |
| **Refactor** | New design | Nightly jobs to dbt models in a warehouse | Best result, most risk |
| **Repurchase** | Buy a finished product | Own CRM reports to a SaaS tool | Data export and history |

With a fixed end date, prefer rehost and replatform. Redesign later, when the old building is empty. The best saving is retire: every job you switch off needs no test and no cutover.

## The worked plan

Our example company has 40 TB (one copy, not counting HDFS replicas), 150 GB of new or changed data a day, and a 1 Gbps line.

**Can the line carry it?** Assume 70% of the line can really be used:

- First copy: 40 TB x 8 / 0.7 Gbps = about **5.3 days**.
- Each day: 150 GB x 8 / 0.7 Gbps = about **29 minutes**.

So copying over the network works, if it runs with a limit during office hours. With 400 TB it would take 53 days. Then you would look at a larger line, or a device shipped by the provider. Check what is still offered: AWS Snowball Edge, for example, is no longer available to new customers.

```flow
{"title":"Both systems side by side","nodes":[{"id":"src","label":"Orders database","col":0,"row":1,"detail":"Stays on-prem in this project. Both platforms read from it during the parallel run, so check that it can carry the extra load."},{"id":"old","label":"Old: Hadoop","col":1,"row":0,"detail":"Remains the **official** system until cutover. No new features here: a freeze keeps the two sides comparable."},{"id":"copy","label":"Copy job","col":2,"row":0,"detail":"History first, then only the differences each night. `distcp`, AWS DataSync and Google Storage Transfer Service can all read from HDFS."},{"id":"new","label":"New: cloud lakehouse","col":2,"row":1,"detail":"The same day is calculated again by the new code. Its results are not official yet."},{"id":"cmp","label":"Reconciliation","col":3,"row":0,"detail":"Compares both results every morning: counts, sums, keys. Every difference gets a cause and an owner."},{"id":"use","label":"Reports","col":4,"row":0,"detail":"Read through a view or a data source name that you can point to the other side. That switch is the cutover, and also the way back."}],"edges":[["src","old","nightly"],["src","new","nightly"],["old","copy","history"],["copy","new","files"],["old","cmp","old result"],["new","cmp","new result"],["cmp","use","go or no-go"]]}
```

**The nine months:**

| Month | Work | Done when |
|---|---|---|
| 1 | **Discover.** Collect jobs, tables, owners, readers, run times | Every job has an owner and a choice (retire, move, ...) |
| 2 | **Foundation.** Accounts, network, login, keys, logging, budgets, Git and deployment | A test job runs in the cloud with a normal user's rights |
| 3 | **Pilot.** One small pipeline, from source to report, with real cutover | The team has done every step once, including going back |
| 4 to 6 | **Waves 1 to 3.** Groups of jobs that depend on each other | Each wave passed its checks for 10 working days |
| 7 | **Finance wave.** The most critical, after the team has practice | One full month end was equal in both systems |
| 8 | **Clean up.** Stop old jobs, archive, remove access | No reads on the old cluster for 30 days |
| 9 | **Reserve** | Used by whatever went wrong |

The reserve is not optional. Something will use it.

### Discovery: ask the system, not only people

Interviews miss things. Logs do not. Use at least one full month, so that monthly jobs appear:

- **Schedulers:** crontabs of all users, Oozie coordinators, ETL tool history.
- **Reads:** the HDFS audit log and HiveServer2 or Ranger audit records show who reads each table.
- **Size:** `hdfs dfs -du` and `hdfs dfs -count` for each table.

From the reads you build a **dependency graph**: which job reads what another job writes. Tables that are used together go into the same wave. Otherwise you must copy results back and forth between both worlds.

### Moving the files

Copy with a limit, then repeat until the difference is small:

```bash
# first copy: 20 map tasks, 4 MB per second each, about 640 Mbps in total
hadoop distcp -direct -m 20 -bandwidth 4 -numListstatusThreads 40 \
  hdfs://nn1:8020/data/clean/orders s3a://my-company-raw/orders

# every night: only new and changed files, and remove files deleted at the source
hadoop distcp -update -delete -direct -m 20 -bandwidth 4 \
  hdfs://nn1:8020/data/clean/orders s3a://my-company-raw/orders
```

`-delete` really deletes in the target. Test the paths on a small folder first.

HDFS and cloud storage calculate checksums differently, so `-update` normally compares only size and time. That is fine for finding work, but it is no proof of a correct copy. The proof comes from comparing the data.

Files are not tables. You must also move table definitions, partitions and access rules. **Do not** copy a table while a job is writing to it: copy from an HDFS snapshot.

For **databases**, the pattern is a full copy plus **change data capture** (CDC) that follows new changes until the switch. See [incremental loads and CDC](#/04-modeling-warehousing/09-incremental-loads-cdc).

## Prove that the data is right

Compare in three levels. Each finds what the one before it misses. This small example has three hidden errors:

```sql
CREATE TABLE src_orders (order_id INTEGER, order_date TEXT, status TEXT, amount_cents INTEGER);
CREATE TABLE tgt_orders (order_id INTEGER, order_date TEXT, status TEXT, amount_cents INTEGER);
INSERT INTO src_orders VALUES
 (1,'2026-11-01','paid',1000), (2,'2026-11-01','paid',2000), (3,'2026-11-01','open',500),
 (4,'2026-11-02','paid',700),  (5,'2026-11-02','paid',900);
INSERT INTO tgt_orders VALUES
 (1,'2026-11-01','paid',1000), (2,'2026-11-01','paid',2000), (2,'2026-11-01','paid',2000),
 (4,'2026-11-02','paid',700),  (5,'2026-11-02','refunded',900);

-- Levels 1 and 2: rows, distinct keys and sums per day
WITH s AS (SELECT order_date, COUNT(*) n, COUNT(DISTINCT order_id) ids, SUM(amount_cents) cents
           FROM src_orders GROUP BY order_date),
     t AS (SELECT order_date, COUNT(*) n, COUNT(DISTINCT order_id) ids, SUM(amount_cents) cents
           FROM tgt_orders GROUP BY order_date)
SELECT s.order_date, s.n AS src_rows, t.n AS tgt_rows, s.ids AS src_ids, t.ids AS tgt_ids,
       s.cents AS src_cents, t.cents AS tgt_cents
FROM s LEFT JOIN t ON t.order_date = s.order_date
ORDER BY s.order_date;
```

```output
order_date | src_rows | tgt_rows | src_ids | tgt_ids | src_cents | tgt_cents
-----------+----------+----------+---------+---------+-----------+----------
2026-11-01 | 3        | 3        | 3       | 2       | 3500      | 5000
2026-11-02 | 2        | 2        | 2       | 2       | 1600      | 1600
```

Row counts are equal on both days. Yet day one is wrong: one order is missing and another is there twice. Day two looks perfect at this level, but it is not:

```sql
-- Level 3: row by row
SELECT 'missing or changed' AS problem, order_id, status, amount_cents
FROM (SELECT * FROM src_orders EXCEPT SELECT * FROM tgt_orders)
UNION ALL
SELECT 'extra or changed', order_id, status, amount_cents
FROM (SELECT * FROM tgt_orders EXCEPT SELECT * FROM src_orders)
UNION ALL
SELECT 'duplicate key', order_id, NULL, NULL
FROM tgt_orders GROUP BY order_id HAVING COUNT(*) > 1;
```

```output
problem            | order_id | status   | amount_cents
-------------------+----------+----------+-------------
missing or changed | 3        | open     | 500
missing or changed | 5        | paid     | 900
extra or changed   | 5        | refunded | 900
duplicate key      | 2        | NULL     | NULL
```

`EXCEPT` removes duplicates, so the third part is needed. On large tables, run levels 1 and 2 for all days. Run level 3 for the days that differ and for a random sample of the others.

**Typical reasons for differences** between Hive and a cloud engine: rounding of decimals, integer division, `NULL` order in sorting, time zones in timestamps, spaces in text, upper and lower case in comparisons, and what happens when a cast fails. Write each accepted difference down, with the name of the person who accepted it. Sometimes the **old** result is wrong. Then the business decides, not you.

## Cutover day

Prepare a **runbook**: a list with time, step, person and expected result. This one is for the finance wave.

```steps
{"title":"Runbook: switching the finance reports","steps":[{"title":"One week before: rehearsal","text":"Do all steps with test users. Measure the time. Practise going back as well."},{"title":"Fri 18:00 - freeze","text":"No deployments on either side. Tell the users. Check that backups of both sides are fresh."},{"title":"Fri 19:00 - last old run","text":"The old platform finishes the day. Then stop its **writing** jobs for these tables. From now on nothing changes there."},{"title":"Fri 20:00 - final copy","text":"Copy the last differences. Write down the last loaded position, such as the highest order_id and update time, on both sides."},{"title":"Fri 21:00 - checks","text":"Run the reconciliation. Open the five most important reports next to each other. Test one user who must be **refused**."},{"title":"Fri 22:00 - go or no-go","text":"One named person decides, with limits agreed before: every daily sum equal, no duplicate keys, reports ready within 45 minutes. If one fails: no-go, nothing is lost."},{"title":"Fri 22:15 - switch","text":"Point the views or the data source to the new side. Reports keep their names, so users change nothing.","code":"CREATE OR REPLACE VIEW reporting.sales AS\nSELECT * FROM cloud_gold.sales;"},{"title":"Sat to next Fri - watch","text":"Keep the old platform ready but not writing to users. Load it with the same input, so that going back needs no repair."},{"title":"After 10 good days - close","text":"The way back ends on a fixed date. Set the old side to read only, archive it, and later delete it with proof."}]}
```

**The way back.** Before the switch, going back is free. Afterwards it depends on **new data written only to the new side**. For reports, both sides can be loaded from the same source for some days, so going back means changing the view again. For an application database it is much harder: you need replication in the other direction, or you accept that going back loses data. Decide this before the day, and write down until when it is possible.

## In production

- **Rights are part of the move.** Map groups and policies, and test the refused cases. Copying Ranger policies by hand into IAM leaves gaps.
- **Costs behave differently.** The cluster costs the same every day. Cloud bills follow use. Set budgets and alerts before the first wave, and pay attention to the months when both run.
- **Keep the network path.** The source database stays on-prem, so the link becomes critical. See [hybrid connectivity](#/11-on-prem/09-hybrid-connectivity).
- **Provider tools change.** AWS Migration Hub has been closed to new customers since November 2025, and AWS points to AWS Transform. Check the status of a tool before your plan depends on it.
- **Report progress honestly.** Count workloads that are **switched off on the old side**, not workloads that were "copied". Only the first number empties the building.
- **Delete with evidence.** Check legal retention times. Get certificates for destroyed disks.

> **Interview:** "Tell me about a migration." Use this order: inventory, choice for each workload, pilot, waves, reconciliation, cutover with go or no-go limits, way back, switching off. Then name one thing that went wrong and how you found it.

## Common mistakes

- **Comparing only row counts.** Symptom: finance finds the error in the monthly close. Fix: distinct keys, sums per day, and rows for samples.
- **Improving everything while moving.** Symptom: results differ and nobody knows if it is a bug or an improvement. Fix: move first, get equal results, change later.
- **Forgetting monthly and yearly jobs.** Symptom: a surprise three weeks after the end. Fix: at least one month of logs, and ask about year end.
- **No end for the parallel run.** Symptom: both platforms are paid for a year later. Fix: agree on the exit rule and date for each wave.
- **Changing the source of truth without telling.** Symptom: two teams publish different sales. Fix: at any time, one system is official, and everyone knows which.

## Practice

```exercise
{"task":"A 12 TB warehouse must move over a 1 Gbps line that is also used by the office. You may use 40% by day (12 h) and 80% at night (12 h). 200 GB change per day. How long is the first copy, and does the daily change fit into the night?","hint":"Work out GB per day first. 1 Gbps is 0.125 GB per second. Changes that arrive during the first copy must be caught up too.","solution":"Average use: (40% + 80%) / 2 = 60% of 0.125 GB/s = 0.075 GB/s = 6,480 GB per day.\nFirst copy: 12,000 / 6,480 = about 1.9 days.\nMeanwhile about 370 GB have changed. At 80% (0.1 GB/s) that takes about 1 hour.\nDaily change: 200 GB / 0.1 GB/s = 2,000 s = about 33 minutes. It fits into the night easily.\nMeasure the real speed with a test copy before you promise a date.","lang":"text"}
```

```exercise
{"task":"Write the go or no-go rules for moving a daily stock report used by 200 shops at 06:00. Include four measurable limits, who decides, and the way back.","hint":"Correct, on time, allowed, reversible.","solution":"Go only if all are true:\n1. For the last 10 days, stock per shop and product is equal in both systems (0 differences, except the written list).\n2. The new report was ready before 05:30 on each of these days.\n3. A shop user sees only their own shop; a test with another shop is refused.\n4. The rehearsal of the way back took less than 30 minutes.\nDecision: the head of shop operations, on advice of the data lead. No answer means no-go.\nWay back: point the report view to the old table. Both sides are loaded for 10 more days. After that date, the old load stops and errors are repaired on the new side only.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"The building must be empty in nine months. Which general approach is safest?","options":["Redesign every job, because you only move once","Rehost or replatform most, retire what is unused, redesign later","Copy all data in one weekend and fix problems on Monday"],"answer":1,"why":"Redesign adds risk to a fixed date. Retiring jobs is the cheapest way to make the project smaller."},{"q":"Row counts and sums per day are equal. What can still be wrong?","options":["Nothing, the copy is proven","Only the column order","Single values that do not change the sum, such as a status"],"answer":2,"why":"In the example, order 5 was refunded on one side and paid on the other, with the same amount. Only a row comparison finds it."},{"q":"Why should reports read through a view or a named data source?","options":["Switching, and switching back, is one small change","Views make queries faster","The cloud does not allow direct table access"],"answer":0,"why":"Users keep their names and you change the target. It is the cheapest rollback tool you have."},{"q":"When does going back become difficult?","options":["When the old servers are more than five years old","When the first wave is finished","When new data has been written only to the new side"],"answer":2,"why":"That data would be missing in the old system. Load both sides, replicate back, or accept the loss before you switch."},{"q":"distcp -update found no differences between HDFS and S3. Is the data proven equal?","options":["Yes, it always compares checksums","No, it normally compares only size and time between the two","Yes, if the file count is the same"],"answer":1,"why":"The two systems use different checksums. Compare the content with queries."},{"q":"Which number shows real progress?","options":["Workloads switched off on the old platform","Terabytes copied","Number of new cloud accounts"],"answer":0,"why":"Copied data does not end the old contract. Only switched-off workloads do."}]
```

```cards
[{"q":"Workload","a":"A job or report with everything it needs: data, schedule, users and rights."},{"q":"Rehost, replatform, refactor","a":"Same software on cloud machines; same logic on a managed service; a new design."},{"q":"Migration wave","a":"A group of workloads that depend on each other and move together."},{"q":"Parallel run","a":"Both systems calculate the same days so that results can be compared."},{"q":"Reconciliation levels","a":"Rows per day, then distinct keys and sums, then row by row."},{"q":"Cutover","a":"The moment users change to the new system."},{"q":"Go or no-go","a":"A decision by one named person against limits agreed in advance."},{"q":"Rollback deadline","a":"The date until which going back is possible. After it, problems are fixed on the new side."}]
```

## Sources

- [AWS Prescriptive Guidance: the seven migration strategies](https://docs.aws.amazon.com/prescriptive-guidance/latest/large-migration-guide/migration-strategies.html)
- [Microsoft Cloud Adoption Framework: migrate](https://learn.microsoft.com/en-us/azure/cloud-adoption-framework/migrate/)
- [Hadoop DistCp guide](https://hadoop.apache.org/docs/current/hadoop-distcp/DistCp.html)
- [AWS DataSync with HDFS](https://docs.aws.amazon.com/datasync/latest/userguide/create-hdfs-location.html)
- [Google Storage Transfer Service from HDFS](https://docs.cloud.google.com/storage-transfer/docs/create-transfers/agent-based/hdfs)
- [AWS DMS: ongoing replication](https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Task.CDC.html)
