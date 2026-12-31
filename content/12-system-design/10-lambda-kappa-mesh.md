---
title: Lambda, Kappa and data mesh
level: pro
minutes: 40
summary: Explain Lambda, Kappa and data mesh, see which problem each one solves, and choose with numbers instead of fashion.
---

## The problem

In a design review at ShopKart, three people speak. "We should use Lambda." "Lambda is dead, use Kappa." "The real answer is data mesh." The room nods, and nobody asks what the problem is.

These names are not competitors. Lambda and Kappa answer a **technical** question: how can we get results that are both quick and correct? Data mesh answers an **organisational** question: who should own data when a central team cannot keep up? You can have Kappa inside a mesh, or neither.

## Requirements and questions to ask

For Lambda or Kappa:

- Do users need results in seconds **and** exact results later?
- How often does the logic change, so that history must be calculated again?
- How much history, and how fast can we read it again?

For data mesh:

- How many teams produce data, and how many wait for the central team?
- Do these teams have engineers, or only analysts?
- Will leaders give teams time and people to own data?

If the last answer is no, stop there. A mesh without owners is only an unmanaged lake with a new name.

## Lambda: two paths

*Lambda architecture* sends every event along two paths. The **batch layer** calculates again from all raw data every few hours, slowly and exactly. The **speed layer** processes new events at once, quickly and approximately. A **serving layer** joins them: exact results up to 03:00, and live results after it.

```flow
{"title":"ShopKart sales with Lambda","nodes":[{"id":"ev","label":"Order events","col":0,"row":0,"detail":"500 GB a day. Each event goes to both paths. Nothing is ever changed here, so the batch path can always start again from the beginning."},{"id":"raw","label":"All raw data","col":1,"row":0,"detail":"Object storage, partitioned by day, kept for years. The master copy. Every number in the company can be calculated from it."},{"id":"batch","label":"Batch layer","col":2,"row":0,"detail":"Spark every night. Handles late events, refunds and corrections. Exact for all days up to the cut-off at 03:00. If the code had a bug, run it again."},{"id":"speed","label":"Speed layer","col":2,"row":1,"detail":"Flink counts events after the cut-off, visible within seconds. Late events may be missed. Its results are thrown away when the next batch has finished, so its errors do not last."},{"id":"serve","label":"Serving view","col":3,"row":0,"detail":"`batch WHERE hour < cutoff UNION ALL live WHERE hour >= cutoff`. The cut-off must move in the same moment as the new batch result appears. If not, one hour is missing or counted twice."},{"id":"user","label":"Dashboard","col":4,"row":0,"detail":"Sees one number. At 03:00 it may jump by 0.5% when exact results replace live ones. Tell the users in advance, or they will report it as a bug."}],"edges":[["ev","raw","store"],["ev","speed","stream"],["raw","batch","nightly"],["batch","serve","exact"],["speed","serve","recent"],["serve","user","query"]]}
```

**Strength:** errors repair themselves every night. **Weakness:** the same business rule exists twice, in two systems. "Net sales exclude gift cards" is changed in Spark and forgotten in Flink. This double logic is the reason for most complaints about Lambda.

## Kappa: one path

*Kappa architecture* keeps only the stream. All logic is in one streaming job. To correct history, you start a new version of the job, read the stream from the beginning into a **new** table, and switch users when it has caught up.

```steps
{"title":"Changing logic in Kappa","steps":[{"title":"Version 1 is live","text":"The job reads the stream and writes `sales_v1`. Users read a view that points to it."},{"title":"Start version 2 next to it","text":"The new code reads from the oldest event and writes `sales_v2`. Users notice nothing."},{"title":"Catch up","text":"Version 2 reads history as fast as it can, then follows the live stream. This may take hours and needs extra capacity."},{"title":"Compare","text":"Check totals of v1 and v2 by day. Every difference must be explained by the changed rule."},{"title":"Switch and remove","text":"Point the view to `sales_v2`. Keep version 1 for some days in case you must go back, then delete it."}]}
```

**Strength:** one set of code. **Weakness:** you need to keep the full history readable, and replay must be quick enough.

## Estimation: can you replay?

```python
data_tb, rate_mb_s = 90 * 0.5, 500
print(f"replay {data_tb} TB at {rate_mb_s} MB/s: {data_tb*1e12/(rate_mb_s*1e6)/3600:.0f} hours")
```

```output
replay 45.0 TB at 500 MB/s: 25 hours
```

90 days replay in about a day, which is acceptable. Three years of the same stream is 547.5 TB and takes 304 hours, almost 13 days. That is not. So for long history, teams keep old events in lake tables and read those with the **same** code, then continue with the stream. Frameworks such as Spark, Flink and Beam can run one program on both files and streams.

This is where most modern platforms arrive: raw data lands in a lakehouse table, one set of SQL or Spark code runs either continuously or on a schedule, and a rebuild reads the same table. It has the single logic of Kappa and the cheap history of Lambda.

## Data mesh: who owns the data?

Now a different problem. ShopKart has one data team of 12 people and 25 departments. Each request waits ten weeks. The data team does not know why `status = 7` exists. The order team does, but it is not responsible for the reports.

Data mesh, described by Zhamak Dehghani, has four principles:

1. **Domain ownership.** The orders team owns order data for analytics, not only its application.
2. **Data as a product.** Data for others has an owner, documentation, quality targets and versions, as if users were customers.
3. **Self-serve platform.** A central team supplies tools, so each domain does not need its own infrastructure experts. See [a shared data platform](#/12-system-design/08-multi-tenant-platform).
4. **Federated governance.** Domains agree on a few common rules, such as customer ids and privacy classes. The platform applies them automatically.

A **data product** contains the tables, but also a contract, tests, access rules, a contact and a promise about freshness. If only a table is there, it is not a product.

## Main choices

| Situation | Choose | Why |
| --- | --- | --- |
| Reports once a day | Plain batch | None of these patterns is needed |
| Live view and exact history, one framework for both | One code base over a lakehouse table | One logic, cheap history |
| Live needs milliseconds, batch needs heavy joins | Lambda | The two paths really are different. Test that they agree |
| All use is streaming, short history | Kappa | One path, simple replay |
| 2 to 5 data-producing teams | Central team | Mesh adds meetings and removes nothing |
| 20 or more domains with engineers, long central queue | Mesh, step by step | The bottleneck is knowledge, not tools |

## Failure cases

- **Lambda: the two paths disagree.** Compare the live and batch results for each closed day. Alert above an agreed limit.
- **Lambda: the batch fails.** The speed layer must hold more than one day, or yesterday disappears from the dashboard.
- **Kappa: retention is too short.** A bug from 10 days ago, with 7 days of events. Archive all events to files from day one.
- **Kappa: replay sends actions again.** If the job also sends emails, a replay sends them all again. Separate calculations from actions.
- **Mesh: 25 definitions of "customer".** Agree on shared ids and a few common tables before you distribute ownership.
- **Mesh: an owner loses interest.** A product misses its targets for months. Publish the targets, and let governance withdraw the "certified" mark.

## The same ideas in each environment

| Need | AWS | Azure | Google Cloud | On-prem |
| --- | --- | --- | --- | --- |
| One code for batch and stream | Spark on EMR or Glue, Flink | Databricks, Fabric Spark | Dataflow with Beam, Spark | Spark or Flink |
| Events for replay | MSK, Kinesis (up to 365 days), S3 | Event Hubs (up to 90 days in Premium and Dedicated), Capture | Pub/Sub (topic retention up to 31 days), Cloud Storage | Kafka, HDFS or MinIO |
| Domain boundary | Accounts | Subscriptions, Fabric domains | Projects | Namespaces |
| Data product catalog | SageMaker Catalog | Unity Catalog, OneLake catalog | Knowledge Catalog (formerly Dataplex) | DataHub, OpenMetadata |
| Share without copies | Lake Formation | OneLake shortcuts, Delta Sharing | BigQuery sharing | Trino over Iceberg |

The retention limits in the second row show why Kappa on a managed stream almost always needs an archive in files.

## In production

Name the problem first in every discussion. "The numbers are late" and "the central team is a bottleneck" need different medicine.

If you inherit a Lambda system, do not rewrite it at once. Move the shared rules into one library or SQL model that both paths use, and add the daily comparison. Often this removes most of the pain.

If you try mesh, start with two domains that want it and one real consumer. Give each a data engineer. After three months, compare waiting time and quality with before. Expect it to cost more at first, because you are moving work to people who did not do it before.

> **Interview:** When asked "Lambda or Kappa?", ask how fresh, how exact, and how long the history is. Then calculate the replay time. This shows more judgement than any definition.

## Common mistakes

- **Choosing by name.** Symptom: two pipelines for a report opened once a day. Fix: write the freshness and correctness needs first.
- **Double logic without comparison.** Symptom: the live and nightly totals drift apart for months. Fix: shared rules and a daily check.
- **Kappa without an archive.** Symptom: history cannot be recalculated after retention ends. Fix: write raw events to files as well.
- **Calling every team's folder a mesh.** Symptom: nobody can find or trust data. Fix: owners, contracts and common rules, or do not start.
- **Removing the central team.** Symptom: 25 teams each build their own scheduler. Fix: turn it into the platform team.

## Practice

```exercise
{"task":"A sensor company stores 2 TB of events a day. Logic changes twice a year and must be applied to the last 12 months. Replay capacity is 1 GB/s. Work out the replay time and recommend a design.","hint":"12 months is about 730 TB.","solution":"365 x 2 TB = 730 TB. 730,000 GB / 1 GB/s = 730,000 s = 203 hours, or 8.4 days.\nPure Kappa from the stream: long, and holding 730 TB in brokers is expensive.\nRecommendation: write raw events to a lakehouse table. Run one Spark or Flink program continuously on new data, and start the same program on a temporary large cluster for the rebuild, by month and in parallel. With 10 months at once (if storage reading allows 10 GB/s) it takes about 20 hours. Write to a new table, compare, switch.","lang":"text"}
```

```exercise
{"task":"Write the SQL view for the serving layer in Lambda, using batch_sales(hour, amount), live_sales(hour, amount) and a one-row table cutoff(ts). Explain how to avoid a gap when the batch finishes.","hint":"Both sides must use the same cut-off, and it must change together with the batch data.","solution":"CREATE VIEW sales AS\nSELECT hour, amount FROM batch_sales WHERE hour < (SELECT ts FROM cutoff)\nUNION ALL\nSELECT hour, amount FROM live_sales WHERE hour >= (SELECT ts FROM cutoff);\n-- The batch job writes the new hours first. Users do not see them, because cutoff is still old.\n-- Then one small UPDATE of cutoff switches both sides together.\n-- Remove old rows from live_sales only after that, and keep at least 2 days in case the batch fails.","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"What is the main weakness of Lambda?","options":["It cannot be exact","It loses raw data","The same logic must be kept equal in two systems","It needs one cloud provider"],"answer":2,"why":"Two implementations drift apart. The batch layer makes Lambda exact in the end, so correctness is actually its strength."},{"q":"How does Kappa correct history after a bug?","options":["Replays events with new code into a new table, then switches","Runs a nightly batch job","Edits the wrong rows by hand","It cannot"],"answer":0,"why":"The stream is the source of truth. A second table lets you compare before users change over."},{"q":"Which problem does data mesh address?","options":["Slow queries","Small files","Late events","A central team that cannot know or serve all domains"],"answer":3,"why":"It is about ownership and organisation. It does not make a query faster."},{"q":"Replay of the full history would take 13 days. What follows?","options":["Use Lambda with two code bases, always","Keep history in lake tables and run the same code on them in parallel","Delete old history","Increase the number of consumers of a dashboard"],"answer":1,"why":"Files can be read in parallel and are cheap to keep, while one code base stays. Two code bases would solve the time problem but add the drift problem."},{"q":"Which of these is a data product?","options":["A table with an owner, a contract, tests and a freshness promise","Any table in the lake","A dashboard screenshot","A Kafka cluster"],"answer":0,"why":"The promise and the owner make it a product. A table without them is only data that somebody left there."},{"q":"A company has 3 data-producing teams and no waiting requests. Should it start a mesh?","options":["Yes, before it grows","Yes, for better performance","No, because the bottleneck it solves does not exist","Only with Kappa"],"answer":2,"why":"Mesh costs coordination and people. Without a central bottleneck there is nothing to gain. Kappa is a separate question."}]
```

```cards
[{"q":"Lambda in one sentence","a":"An exact batch path and a quick stream path, joined when serving"},{"q":"Kappa in one sentence","a":"One stream path; history is corrected by replaying events"},{"q":"Four principles of data mesh","a":"Domain ownership, data as a product, self-serve platform, federated governance"},{"q":"What is a serving-layer cut-off?","a":"The time before which batch results are used and after which live results are used"},{"q":"Replay time formula","a":"History size divided by read speed"},{"q":"Why must replays not send emails?","a":"Old events would trigger the action again"},{"q":"What do modern lakehouse designs take from each?","a":"The single code base of Kappa and the cheap full history of Lambda"},{"q":"When is mesh a bad idea?","a":"Few teams, no engineers in the domains, or leaders who give no time for ownership"}]
```

## Sources

- [Azure Architecture Center: Lambda and Kappa architectures](https://learn.microsoft.com/en-us/azure/architecture/databases/guide/big-data-architectures)
- [Data mesh principles, by Zhamak Dehghani](https://martinfowler.com/articles/data-mesh-principles.html)
- [How to move beyond a monolithic data lake to a distributed data mesh](https://martinfowler.com/articles/data-monolith-to-mesh.html)
- [Kinesis retention and quotas](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html)
- [Event Hubs quotas](https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-quotas)
