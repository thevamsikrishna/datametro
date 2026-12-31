---
title: Flink and stream processors
level: advanced
minutes: 45
summary: Explain how a stream processor keeps state and recovers from crashes, read a Flink SQL job, and compare Flink with the alternatives.
---

## The problem

A bank wants to block a card when it spends more than 1,000 within five minutes. You write a Kafka consumer with a dictionary: card number to recent spending. It works on your laptop.

Then reality arrives. There are 20 million cards, and the dictionary no longer fits in memory. The process restarts, and the dictionary is empty, so a thief gets five free minutes. You add a second copy, and now two copies each see half the payments of a card.

You could solve all this yourself: spread keys over machines, save the dictionary, restore it together with the right Kafka position, handle late events. After a year you would have built a **stream processor**. This lesson looks at the ones that already exist, with Apache Flink as the main example. It describes Flink 2.x.

## What a stream processor gives you

- **Partitioned state**: memory for each key, spread over many machines.
- **Recovery**: after a crash, state and input position return together.
- **Event time**: windows and watermarks, as in [the previous topic](#/06-streaming/05-time-windows-watermarks).
- **Scale**: run each step with as many parallel copies as it needs.

## How Flink runs a job

A Flink job is a graph of steps called **operators**: read, filter, group, write. Each operator runs as several parallel copies called **subtasks**.

```flow
{"title":"A Flink job on a cluster","nodes":[{"id":"k","label":"Kafka: payments","col":0,"row":1,"detail":"The replayable source. Flink can go back to an earlier offset after a failure."},{"id":"jm","label":"JobManager","col":2,"row":0,"detail":"The coordinator. It plans the job, starts checkpoints and restarts the job after a failure."},{"id":"src","label":"Source + filter","col":1,"row":1,"detail":"Runs on a TaskManager. Simple steps are chained in one thread, which avoids network traffic."},{"id":"agg","label":"Sum per card","col":2,"row":1,"detail":"`keyBy(card)` sends all events of one card to the same subtask, which holds the **state** for that card."},{"id":"sink","label":"Sink: alerts","col":3,"row":1,"detail":"Writes the results. For exactly once results, the sink takes part in the checkpoint."},{"id":"cp","label":"Checkpoint storage","col":2,"row":2,"detail":"Durable storage such as S3 or HDFS. It holds copies of the state and the source offsets."}],"edges":[["k","src","read"],["src","agg","keyBy card"],["agg","sink","alerts"],["jm","agg","triggers checkpoints"],["agg","cp","state snapshot"]]}
```

The **JobManager** coordinates. **TaskManagers** are the worker processes. Each offers a number of **task slots**, which limits how many parallel pipelines it can run.

`keyBy` is the important step. Like a shuffle in Spark, it sends all events with the same key to the same subtask. That subtask alone owns the state of the key, so no locks are needed.

## State and checkpoints

Where does the state live? A **state backend** decides. The `hashmap` backend keeps it as objects in memory: fast, but limited by memory. The `rocksdb` backend keeps it on the local disk with a cache in memory, so it can be far larger. Flink 2.0 added `forst`, which keeps state in remote storage.

A **checkpoint** is a consistent copy of all state plus the source positions, saved to durable storage on a schedule. Checkpointing is off by default, so you must turn it on.

This small program shows why state and position belong together:

```python
import copy

events = [("card-1", 20), ("card-2", 50), ("card-1", 30), ("card-1", 900), ("card-2", 10), ("card-1", 5)]

class Job:
    """One operator with keyed state, reading from a replayable log."""
    def __init__(self): self.state, self.offset = {}, 0
    def step(self):
        card, amount = events[self.offset]
        self.state[card] = self.state.get(card, 0) + amount
        self.offset += 1
    def checkpoint(self): return copy.deepcopy((self.state, self.offset))
    def restore(self, saved): self.state, self.offset = copy.deepcopy(saved)

job = Job()
for _ in range(3): job.step()
saved = job.checkpoint()
print("checkpoint:   ", saved)
for _ in range(2): job.step()
print("before crash: ", (job.state, job.offset))

job = Job()                  # the machine died; its memory is gone
job.restore(saved)           # state and offset come back together
while job.offset < len(events): job.step()
print("after restart:", job.state)
```

```output
checkpoint:    ({'card-1': 50, 'card-2': 50}, 3)
before crash:  ({'card-1': 950, 'card-2': 60}, 5)
after restart: {'card-1': 955, 'card-2': 60}
```

The restarted job is correct, although it processed two events twice. The state went back to the moment of the checkpoint, and so did the offset, so the repeated work landed on the old state. If only one of the two had been restored, the totals would be wrong.

In the real system, Flink sends a marker called a **barrier** through the stream. Each operator saves its state when the barrier passes, so all parts of the picture belong to the same moment, without stopping the job.

A **savepoint** looks similar but has another purpose. You create it yourself, before an upgrade or a move:

```bash
./bin/flink stop --savepointPath s3://my-company-flink/savepoints <job-id>
./bin/flink run -s s3://my-company-flink/savepoints/savepoint-abc123 new-version.jar
```

## A job in Flink SQL

Many jobs need no Java. Flink SQL treats a stream as a table that keeps growing, and a query as something that keeps running.

```sql
SET 'execution.checkpointing.interval' = '60 s';

CREATE TABLE payments (
  card_id STRING,
  amount  DECIMAL(10, 2),
  paid_at TIMESTAMP(3),
  WATERMARK FOR paid_at AS paid_at - INTERVAL '10' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'payments',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.group.id' = 'card-limits',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE card_alerts (
  card_id STRING, window_end TIMESTAMP(3), spent DECIMAL(38, 2)
) WITH (
  'connector' = 'kafka',
  'topic' = 'card-alerts',
  'properties.bootstrap.servers' = 'localhost:9092',
  'format' = 'json'
);

INSERT INTO card_alerts
SELECT card_id, window_end, SUM(amount)
FROM HOP(TABLE payments, DESCRIPTOR(paid_at), INTERVAL '1' MINUTE, INTERVAL '5' MINUTES)
GROUP BY card_id, window_start, window_end
HAVING SUM(amount) > 1000;
```

The window is five minutes long and moves every minute. In `HOP`, the step comes first and the size second.

There is a weakness. The alert appears only when the window closes, so the thief may finish shopping first. To react at the very event that crosses the limit, you would use the DataStream API with a `KeyedProcessFunction`, which can read and update state for each event and set timers. Choose SQL for reports and enrichment, and code for reactions to single events.

> **Warning:** Older tutorials use the DataSet API, the Scala API, or `SourceFunction` and `SinkFunction`. Flink 2.0 removed all of them. Also, a connector is a separate download that must match your Flink version.

## The alternatives

| Tool | What it is | Good fit |
|---|---|---|
| Apache Flink | A cluster engine that handles each event as it arrives | Large state, low latency, complex event time |
| Spark Structured Streaming | Streaming on the Spark engine, small batches by default | Teams with Spark, lakehouse tables, latency of seconds or more |
| Kafka Streams | A Java library inside your own application | Services that read and write only Kafka, no extra cluster |
| Apache Beam | One programming model that runs on several engines | Google Cloud Dataflow, or a need to change engines |
| Streaming SQL databases | Views that keep themselves up to date | Live queries with little code |

Python users can write Flink jobs with PyFlink, but Java and SQL have more examples and fewer moving parts.

No tool wins everywhere. If your team knows Spark and a delay of a few seconds is fine, adding Flink brings a second engine to operate for little gain.

## In production

Few teams run Flink on their own servers by hand. The Flink Kubernetes Operator manages jobs on Kubernetes. Amazon Managed Service for Apache Flink and Confluent Cloud offer hosted versions.

Give each stateful operator in code a fixed `uid(...)`. Flink uses it to match saved state to operators. Without it, a small change to the job can make a savepoint unusable.

Control the state size. A `GROUP BY user_id` with no window keeps every user for ever. Use windows, or set a time to live for state (`table.exec.state.ttl` in SQL) and accept that forgotten keys start again from zero.

Watch **backpressure**: when one step is too slow, the steps before it have to slow down too. The Flink web page colours the graph, so look for the first busy operator after the slowed ones. That is the bottleneck.

Watch checkpoint duration as well. If it grows week after week, the state is growing or the job is under pressure, and recovery will take longer than you think.

## Common mistakes

- **Checkpointing never enabled.** Symptom: after a restart all counts begin at zero. Fix: set an interval and durable storage.
- **State without a limit.** Symptom: slower checkpoints and full disks after some weeks. Fix: windows or a time to live.
- **A hot key.** Symptom: one subtask is at 100% while others rest. Fix: pre-aggregate, or split the key and combine the parts later.
- **No operator ids.** Symptom: a new version cannot start from the savepoint. Fix: set `uid` on all operators from the first release.
- **A slow outside call for each event.** Symptom: heavy backpressure. Fix: asynchronous calls, or keep the lookup data in state.

## Practice

```exercise
{"task":"In the state example, suppose the restart restored the state but started reading from offset 5 (where it crashed) instead of 3. What are the final totals, and which are wrong?","hint":"The checkpoint state is card-1: 50, card-2: 50. Which events are never added?","solution":"State after restore: card-1 = 50, card-2 = 50. Only event 5 (card-1, 5) is added.\nResult: card-1 = 55 (should be 955), card-2 = 50 (should be 60).\nThe payment of 900 is lost. State and offset must come from the same moment.","lang":"text"}
```

```exercise
{"task":"Write a Flink SQL query that counts payments per card in fixed 10 minute windows and keeps only cards with more than 20 payments.","hint":"Use TUMBLE with the table, the time column and the size.","solution":"SELECT card_id, window_start, window_end, COUNT(*) AS payments\nFROM TUMBLE(TABLE payments, DESCRIPTOR(paid_at), INTERVAL '10' MINUTES)\nGROUP BY card_id, window_start, window_end\nHAVING COUNT(*) > 20;","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"What must a checkpoint contain to recover correctly?","options":["Only the operator state","State and source positions from the same moment","Only the Kafka offsets"],"answer":1,"why":"Restoring one without the other loses or repeats events. Together they return the job to a consistent moment."},{"q":"What does `keyBy(card)` do?","options":["Sorts events by card","Removes duplicate cards","Sends all events of one card to the same subtask"],"answer":2,"why":"One subtask then owns the state of that card. It does not sort anything."},{"q":"How does a savepoint differ from a checkpoint?","options":["You trigger it yourself, usually before an upgrade","It contains no state","It is taken automatically every minute"],"answer":0,"why":"Checkpoints are automatic and exist for recovery. Savepoints are planned and controlled by you."},{"q":"Your state is much larger than memory. Which backend is the usual choice?","options":["hashmap","rocksdb","None, state must fit in memory"],"answer":1,"why":"RocksDB keeps state on local disk with a memory cache. The hashmap backend keeps all of it in memory."},{"q":"A service only reads and writes Kafka, and the team wants no extra cluster. What fits best?","options":["Apache Flink","Spark Structured Streaming","Kafka Streams"],"answer":2,"why":"Kafka Streams is a library inside your own Java application. The others normally need a cluster."},{"q":"A SQL job groups by user with no window. After a month it is slow. Why?","options":["It keeps state for every user it has ever seen","SQL is slower than Java","Kafka deleted the offsets"],"answer":0,"why":"Without a window or a time to live, state only grows, and larger state makes checkpoints and lookups slower."}]
```

```cards
[{"q":"JobManager and TaskManager?","a":"The JobManager coordinates the job and its checkpoints. TaskManagers run the work."},{"q":"What is keyed state?","a":"Memory a job keeps for each key, owned by the one subtask that receives that key."},{"q":"What is a checkpoint?","a":"An automatic, consistent copy of all state and source positions, used to recover from failures."},{"q":"What is a savepoint?","a":"A copy of the state that you trigger, for upgrades and moves."},{"q":"What is backpressure?","a":"A slow step forces the steps before it to slow down."},{"q":"Why set uid() on operators?","a":"So Flink can match saved state to the right operator after the job changes."},{"q":"Flink or Spark Structured Streaming?","a":"Flink handles each event as it arrives and suits large state and low latency. Spark uses small batches by default and suits teams already on Spark."}]
```

## Sources

- [Apache Flink: checkpointing](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/fault-tolerance/checkpointing/)
- [Apache Flink: savepoints](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/savepoints/)
- [Apache Flink SQL: windowing table-valued functions](https://nightlies.apache.org/flink/flink-docs-stable/docs/sql/reference/queries/window-tvf/)
- [Apache Flink 2.0 release notes](https://nightlies.apache.org/flink/flink-docs-stable/release-notes/flink-2.0/)
- [Apache Flink: monitoring back pressure](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/monitoring/back_pressure/)
