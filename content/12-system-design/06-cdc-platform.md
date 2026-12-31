---
title: Design: database replication to a lakehouse
level: advanced
minutes: 45
summary: Design change data capture from operational databases into lakehouse tables, including the first copy, ordering, deletes and recovery.
---

## The problem

PayMitra runs three PostgreSQL databases with 120 tables. Every night a job copies complete tables to the lake. The `transactions` table is now so large that the copy takes seven hours, slows the application, and still gives analysts data from yesterday. It also cannot see that a row was changed three times or deleted during the day.

**Change data capture (CDC)** reads the database's own log of changes instead of the tables. Every database writes such a log to survive a crash. PostgreSQL calls it the *write-ahead log* (WAL), MySQL the *binlog*. Reading it gives every insert, update and delete, in order, with little load on the tables.

## Requirements and questions to ask

- **How fresh?** Tables in the lake at most 10 minutes behind.
- **Current state, or full history?** Both: a table that looks like the source, plus a history of changes for audits.
- **Do deletes matter?** Yes. A deleted customer must also disappear from the lake.
- **Do all tables have a primary key?** Ask early. 117 do. Three do not, and need a different method.
- **Who changes the schema, and how do we hear about it?** The application team, about twice a month.
- **What must never happen?** The pipeline must not take the payment database down. This is the most important requirement.

Out of scope: writing back from the lake to the databases.

## Estimation

- **Change rate.** Average 6,000 changes a second, peak 25,000. With before and after values, one event is about 1.2 KB. Average 7.2 MB/s, or 622 GB a day. Peak 30 MB/s.
- **First copy.** 8 TB at a gentle 100 MB/s takes 80,000 seconds, or 22 hours. During these hours changes continue, so the log must be kept.
- **Log growth when we are down.** The databases write 15 MB/s of WAL together. If our reader stops for 4 hours, PostgreSQL keeps 216 GB for us. If the database disk has 150 GB free, **our** failure becomes a payment outage. This number decides the safety design.
- **Buffer.** 7 days in Kafka with 3 copies: 622 GB x 7 x 3 = 13 TB.

## The architecture

```flow
{"title":"PayMitra change data capture","nodes":[{"id":"pg","label":"PostgreSQL x 3","col":0,"row":0,"detail":"Logical decoding on, one replication slot per connector. A **slot** makes the database keep WAL until we confirm it. `max_slot_wal_keep_size` limits that, so a dead connector loses its slot before the disk is full."},{"id":"dbz","label":"CDC connector","col":1,"row":0,"detail":"Debezium on Kafka Connect, one connector per database. First copies existing rows, then follows the log. Stores its position. Sends a heartbeat every 60 s, so the slot moves forward even when our tables are quiet."},{"id":"k","label":"Topics, one per table","col":2,"row":0,"detail":"Key = primary key, so changes of one row stay in order. Each event has the operation, before, after, and the log position (LSN). 7 days kept: the time we have to repair anything downstream."},{"id":"hist","label":"Change history","col":3,"row":0,"detail":"Append-only table with every event exactly as received. Partitioned by date. Used for audits, for rebuilding the current table, and for questions like 'what was this status at 14:00?'"},{"id":"cur","label":"Current tables","col":4,"row":0,"detail":"Every 5 minutes: take new events, keep the newest per key, MERGE. Deletes mark or remove rows. Column `source_lsn` prevents an old event from replacing a newer one."},{"id":"use","label":"Analysts","col":5,"row":0,"detail":"See tables with the same names and columns as the source, at most 10 minutes behind. A view hides technical columns and deleted rows. Personal data is masked by role."},{"id":"reg","label":"Schema registry","col":2,"row":1,"detail":"Holds the versions of each table's structure. A new optional column passes. A dropped or retyped column stops only that table and alerts the owner."},{"id":"rec","label":"Reconciliation","col":4,"row":1,"detail":"Every night compares count and sum of amounts by day between a read replica and the lake, for rows older than one hour. A difference triggers a new copy of that key range only."}],"edges":[["pg","dbz","reads WAL"],["dbz","k","30 MB/s peak"],["k","hist","append"],["hist","cur","MERGE each 5 min"],["cur","use","SQL"],["dbz","reg","registers schema"],["rec","cur","checks, repairs"]]}
```

## The heart: a safe MERGE

A batch of changes can contain two updates for one row, a repeated event, and a delete. This program uses SQLite, but the idea is the same in Delta, Iceberg or BigQuery.

```python
import sqlite3
db = sqlite3.connect(":memory:")
db.executescript("""
CREATE TABLE orders (order_id INT PRIMARY KEY, status TEXT, amount INT, lsn INT, deleted INT);
CREATE TABLE changes (op TEXT, order_id INT, status TEXT, amount INT, lsn INT);
INSERT INTO orders VALUES (1,'PLACED',500,100,0),(2,'PLACED',900,101,0);
INSERT INTO changes VALUES
 ('u',1,'PAID',500,110),('u',1,'SHIPPED',500,120),   -- two changes to one row
 ('u',1,'PAID',500,110),                             -- a duplicate delivery
 ('d',2,NULL,NULL,115),                              -- a delete
 ('c',3,'PLACED',250,118);
""")
merge = """
INSERT INTO orders
SELECT order_id, status, amount, lsn, op = 'd' FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY lsn DESC) AS rn FROM changes
) WHERE rn = 1
ON CONFLICT(order_id) DO UPDATE SET
  status = COALESCE(excluded.status, status), amount = COALESCE(excluded.amount, amount),
  lsn = excluded.lsn, deleted = excluded.deleted
WHERE excluded.lsn > orders.lsn
"""
for run in (1, 2):
    n = db.execute(merge).rowcount
    print(f"run {run}: {n} rows changed")
for r in db.execute("SELECT * FROM orders ORDER BY order_id"): print(r)
```

```output
run 1: 3 rows changed
run 2: 0 rows changed
(1, 'SHIPPED', 500, 120, 0)
(2, 'PLACED', 900, 115, 1)
(3, 'PLACED', 250, 118, 0)
```

Three protections work together. `ROW_NUMBER` keeps one event per key. `excluded.lsn > orders.lsn` rejects old events. The delete is a mark, so a late older update cannot bring the row back. The second run changes nothing, so a retry is always safe. In a real table, use the event's values directly and not `COALESCE`, or a true change to NULL would be lost. It is here only to keep the last values of the deleted row visible.

## Main choices

| Choice | Alternative | Why, and when to change |
| --- | --- | --- |
| Read the log | Query `WHERE updated_at > last_run` | The query misses deletes and middle states. But it is far simpler: use it for small tables that never delete |
| Kafka in the middle | Connector writes straight to the lake | The buffer separates failures and allows other readers. With one target, a managed service without Kafka is less work |
| MERGE every 5 minutes | Merge every event | Each merge rewrites files. The need is 10 minutes, so do not pay for 10 seconds |
| History and current table | Current only | History makes rebuilding possible, at the price of storage |
| New copy of a key range | Copy everything again | 22 hours for the lot. Debezium's incremental snapshots copy while streaming continues |

## Failure cases

- **The connector is down for 4 hours.** WAL grows by 216 GB. Alert on slot size at 20 GB, page at 60 GB. The hard limit then sacrifices our pipeline to save payments. After that we need a new copy.
- **The database fails over to its standby.** The slot may not exist there. Depending on the PostgreSQL version and settings, slots can be synchronised. Test the failover. If the position was lost, make a new snapshot, because a gap is silent.
- **Someone updates 200 million rows.** One statement creates 200 million events. At a spare 20,000 a second, that is almost 3 hours of delay. Ask teams to announce mass updates, or reload that table instead.
- **A table has no primary key.** Updates cannot be matched. Ask for a key, or set `REPLICA IDENTITY FULL` and accept larger events, or load it fully each night.
- **A column changes from integer to text.** The registry blocks it. That table stops, and the other 119 continue.
- **The merge falls behind.** Partition or cluster the target so that a merge touches few files. A merge that scans the whole `transactions` table will never keep up.

## The same design in each environment

| Part | AWS | Azure | Google Cloud | On-prem |
| --- | --- | --- | --- | --- |
| Capture | DMS, or Debezium on MSK Connect | Fabric mirroring for supported sources, or Debezium | Datastream | Debezium on Kafka Connect, GoldenGate |
| Buffer | MSK, Kinesis or S3 files | Event Hubs with the Kafka protocol | Often none: direct to BigQuery | Kafka |
| Merge | Glue or EMR with Iceberg | Databricks or Fabric | Datastream merge mode, or BigQuery `MERGE` | Spark or Flink with Iceberg |
| Watch out for | Slots remain after a task stops | Source versions and network limits | Tables without a primary key are append-only | You operate everything |

Two details from the vendor documentation are easy to miss. AWS DMS keeps replication slots open while a task is stopped, so a forgotten test task can fill a production disk. Its `HeartbeatEnable` setting for PostgreSQL is off by default.

## In production

Get the database team on your side first. Show them the slot limit, the alert and the button that switches your pipeline off. They must be able to protect the database at 03:00 without calling you.

Monitor four numbers: retained WAL per slot, connector delay, merge delay, and the last reconciliation result. The first protects them. The others protect your users.

Tell analysts that tables arrive separately. At one moment, `orders` may contain an order whose `payments` row is not there yet. For reports that join them, read data older than 15 minutes.

Treat the source schema as private. Copying 120 tables is easy, but every analyst who queries them directly now depends on the application's internals. Build stable models on top, and let users read those.

## Common mistakes

- **An abandoned replication slot.** Symptom: the database disk fills while everything looks normal. Fix: alert on every slot, set a maximum size, and remove unused slots.
- **Ordering by timestamp.** Symptom: the older of two changes in the same millisecond wins. Fix: order by log position.
- **Ignoring deletes.** Symptom: the lake has more customers than the source. Fix: handle delete events, and reconcile counts.
- **Appending changes and calling it a table.** Symptom: totals double with each update. Fix: build a current table with one row per key.
- **Merging without limiting files.** Symptom: merges get slower every week. Fix: suitable partitioning or clustering, and regular compaction.

## Practice

```exercise
{"task":"Two databases produce 10 MB/s of WAL each. The smaller database server has 90 GB of free disk. Your on-call engineer needs up to 2 hours to respond at night. Is this safe? Choose a value for max_slot_wal_keep_size and an alert level, and explain them.","hint":"WAL in 2 hours at 10 MB/s, compared with 90 GB.","solution":"2 hours x 3,600 x 10 MB/s = 72 GB for one server. It fits in 90 GB with only 18 GB left, so it is too close: other files grow too.\nmax_slot_wal_keep_size = 60GB: protects the database, and gives 60,000 / 10 = 6,000 s = 100 minutes.\nPage at 15 GB: that is 25 minutes after a stop, leaving 75 minutes to act.\n100 minutes is less than the 2-hour response. So either enlarge the disk, or make sure this alert reaches someone within 60 minutes, or accept a new snapshot after a long night outage and practise it.","lang":"text"}
```

```exercise
{"task":"Write a reconciliation query pair that compares yesterday's transactions between the source and the lake by count and total, and explain why rows from the last hour are excluded.","hint":"Group by hour so you can find where a gap is.","solution":"-- run on the read replica AND on the lake table\nSELECT date_trunc('hour', created_at) AS hour, COUNT(*) AS row_count, SUM(amount) AS total\nFROM transactions\nWHERE created_at >= DATE '2026-03-11' AND created_at < DATE '2026-03-12'\nGROUP BY 1 ORDER BY 1;\n-- Join both results on hour and report differences.\n-- Very recent rows may still be on their way, so they would give false alarms.\n-- Grouping by hour shows when the gap started, so only that range needs a new copy.\n-- Rows updated after creation can still differ for a few minutes: compare again before alerting.","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"What is the biggest danger of a CDC reader that stops?","options":["Analysts see old data","Kafka deletes its topics","The source database keeps its log and can run out of disk","The schema registry locks"],"answer":2,"why":"A replication slot keeps WAL until it is confirmed. Old data is a nuisance, but a full disk stops the application."},{"q":"Why order changes by log position and not by updated_at?","options":["Log position gives the true order, even in the same millisecond","updated_at is slower to read","Log positions are shorter","updated_at is always NULL"],"answer":0,"why":"Two changes can share a timestamp, and some updates do not touch `updated_at` at all. The log is the order in which the database applied them."},{"q":"A row was deleted. Why keep a delete mark for a while and not remove it at once?","options":["To save storage","Because MERGE cannot delete","For faster queries","So a late older event cannot create the row again"],"answer":3,"why":"If the row is gone, an old update looks like a new row. The mark keeps the log position for comparison. Remove marked rows later, within your privacy deadline."},{"q":"When is a simple query on updated_at enough?","options":["For tables with many deletes","For small tables without deletes where an hour of delay is fine","For audit history","Never"],"answer":1,"why":"It is simple and cheap, but it cannot see deletes or states between two runs. If neither matters, choose the simple way."},{"q":"Running the example MERGE a second time changes 0 rows. Which condition causes this?","options":["ROW_NUMBER() = 1","op = 'd'","excluded.lsn > orders.lsn","PRIMARY KEY"],"answer":2,"why":"After the first run, stored positions equal the incoming ones, so nothing is newer. ROW_NUMBER only removes repeats inside one batch."},{"q":"Why does the design keep an append-only history table?","options":["The current table can be rebuilt from it, and audits can be answered","It is faster to query","Kafka requires it","It replaces backups of the source"],"answer":0,"why":"If merge logic was wrong, you replay history. It is larger and slower to query than the current table, and it is not a database backup."}]
```

```cards
[{"q":"What is CDC?","a":"Reading inserts, updates and deletes from the database's own log"},{"q":"What is a replication slot?","a":"A bookmark that makes PostgreSQL keep WAL until the reader confirms it"},{"q":"What does max_slot_wal_keep_size protect?","a":"The source disk: a slot that falls too far behind is given up"},{"q":"Why send heartbeats?","a":"So the slot can move forward when the captured tables are quiet but other tables are busy"},{"q":"Three protections in a CDC MERGE","a":"One event per key, reject older log positions, keep a mark for deletes"},{"q":"Key of a CDC topic","a":"The primary key, so changes of one row stay in order"},{"q":"What does reconciliation find that monitoring cannot?","a":"Silent gaps: rows that never arrived although every job is green"}]
```

## Sources

- [Debezium connector for PostgreSQL](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [PostgreSQL replication settings](https://www.postgresql.org/docs/current/runtime-config-replication.html)
- [AWS DMS: PostgreSQL as a source](https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Source.PostgreSQL.html)
- [Datastream: BigQuery destination](https://docs.cloud.google.com/datastream/docs/destination-bigquery)
- [Fabric mirroring overview](https://learn.microsoft.com/en-us/fabric/mirroring/overview)
