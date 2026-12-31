---
title: Running streams in production
level: pro
minutes: 45
summary: Operate a streaming pipeline: size it, watch the right signals, handle bad records, replay safely and deploy without losing data.
---

## The problem

Your streaming job has been live for three weeks. At 02:10 a producer deploys a bug, and one message contains text where a number should be. Your consumer raises an error, restarts, reads the same message, and raises the error again. It does this all night. Behind that single message, four million good ones are waiting.

At 08:00 people ask three questions. What is the damage? How long until we are up to date? How do we make sure this never happens again?

A batch job fails once and waits for you. A stream fails while data keeps arriving. This lesson covers the habits that make that manageable.

## Four signals to watch

You can start with four, and add detail later:

1. **Lag in time**: how old is the oldest record not yet processed? Seconds are easier to understand than a number of messages.
2. **Throughput**: records in and records out per second. If "in" is normal and "out" is zero, the job is stuck.
3. **Errors**: failed records, dead letter records and restarts.
4. **End-to-end freshness**: the newest event time in the *final table* compared with now. It catches problems between tools that each look healthy.

The fourth is the one users feel. Measure it with a simple query on the output table, on a schedule outside the streaming job. A job that is dead cannot report that it is dead.

Alert on symptoms that need a person: "freshness is above 10 minutes for 5 minutes". Do not alert on each short lag peak, or people will learn to ignore the alerts.

On the Kafka side, watch `UnderReplicatedPartitions` and `OfflinePartitionsCount`. Both should normally be 0.

## Capacity: can you catch up?

A job that handles exactly the normal load is too small. After any stop there is a backlog, and only the *spare* capacity can reduce it.

**Time to catch up = backlog ÷ (processing rate − arrival rate)**

```python
produced = 2_000              # messages per second arriving
per_consumer = 400            # messages per second one consumer handles
outage_minutes = 30
partitions = 12

backlog = produced * outage_minutes * 60
print(f"backlog after the outage: {backlog:,} messages")
for consumers in (5, 6, 8, 12, 16):
    active = min(consumers, partitions)       # extra consumers sit idle
    spare = active * per_consumer - produced
    if spare <= 0:
        print(f"{consumers:>2} consumers: never catches up")
    else:
        print(f"{consumers:>2} consumers: {active} active, caught up in {backlog / spare / 60:.0f} minutes")
```

```output
backlog after the outage: 3,600,000 messages
 5 consumers: never catches up
 6 consumers: 6 active, caught up in 150 minutes
 8 consumers: 8 active, caught up in 50 minutes
12 consumers: 12 active, caught up in 21 minutes
16 consumers: 12 active, caught up in 21 minutes
```

Five consumers keep up on a normal day and never recover from a bad one. Going from 6 to 8 cuts recovery from 150 to 50 minutes. Beyond 12 nothing improves, because the topic has 12 partitions. So the partition count also limits how fast you can recover.

Decide on a recovery target first, such as "a 30 minute stop is repaired within an hour", and size the job from that.

## Bad records

A record that always fails is called a **poison pill**. You have to choose between three reactions:

- **Stop.** Right when each record matters and order is strict, as in a bank ledger.
- **Skip and store.** Send the record to a **dead letter queue**, a separate topic, and continue. Right for most analytics.
- **Retry.** Only for temporary problems, such as a database that is briefly away. Retrying a badly formed message never helps.

```python
from datetime import datetime, timezone

def handle(msg, consumer, producer):
    try:
        order = parse(msg.value())            # raises ValueError on bad data
        save_with_retry(order)                # retries only temporary errors
    except ValueError as err:
        producer.produce(
            "orders-dlq", key=msg.key(), value=msg.value(),       # original bytes, unchanged
            headers={"error": str(err), "source_topic": msg.topic(),
                     "partition": str(msg.partition()), "offset": str(msg.offset()),
                     "failed_at": datetime.now(timezone.utc).isoformat()})
        producer.flush()                      # keep it safe before moving on
    consumer.commit(message=msg, asynchronous=False)
```

Keep the original bytes and the reason. Then make sure somebody reads the queue: an alert, an owner, and a small tool that sends repaired records back. A dead letter queue without an owner is a slow way to lose data.

If thousands of records fail at once, the problem is not the records. Stop the job at some error rate, for example above 5% in five minutes, rather than moving the whole stream into the dead letter queue.

## Replay

Sometimes the job ran perfectly with wrong logic, and you must process last week again. Three things make this possible: raw events still exist, the sink accepts repeats, and you know where to start.

```steps
{"title":"Replay after a logic bug","steps":[{"title":"Check that the data is there","text":"Is the topic's retention longer than the period you need? If not, read the raw copy from object storage instead."},{"title":"Prepare a separate output","text":"Run the fixed job with a **new group id** and write to a new table, so the live output stays untouched."},{"title":"Start from the right time","text":"Set the new group's offsets to a moment just before the bug. The group must not be running while you do this.","code":"kafka-consumer-groups.sh --bootstrap-server localhost:9092 \\\n  --group orders-v2 --topic orders \\\n  --reset-offsets --to-datetime 2026-03-01T00:00:00.000 --dry-run"},{"title":"Compare","text":"Check counts and sums between the old and new tables for a period without the bug. They should match."},{"title":"Switch","text":"When the new job has caught up, point readers to the new table, then stop the old job."}]}
```

Use `--execute` instead of `--dry-run` when the output looks right.

A replay runs as fast as it can, so it may overload the database it writes to. Limit its speed. Also switch off side effects: nobody wants last week's emails again.

## Deploying a new version

With an ordinary consumer group, a rolling restart is enough: stop one instance, start the new one, wait, continue. For a stateful job, such as one in Flink, stop it with a savepoint and start the new version from there.

Some changes make old state unusable, for example a different grouping key. Then treat the release as a replay: run both versions side by side, compare, and switch. In Spark, many query changes also need a new checkpoint folder.

## In production

Write a **runbook**: one page that a tired colleague can follow at 03:00. It should say what the pipeline feeds, how to see lag and errors, how to stop and start it, how to skip a poison pill, how to replay, and whom to call.

Set limits on both sides. Give topics a retention that covers a long weekend plus repair time. Use quotas so that one team's replay cannot slow down everyone else.

Practise failure in a test environment. Kill a worker, block the database for ten minutes, send a broken message. Each exercise takes half an hour and will teach you more than a design review.

Cost deserves a look too. A stream runs all day, so an oversized job costs money every hour. Check once a quarter whether each stream still has a reader who needs fresh data. Some can become an hourly batch.

> **Interview:** For "your consumer lag is growing, what do you do?", go in order. Is the arrival rate higher than usual, or is processing slower? Is all lag in one partition (a hot key or poison pill) or spread evenly (too little capacity or a slow sink)? Then scale, fix or skip.

## Common mistakes

- **Alerting only on "job is running".** Symptom: the job is green but the table is hours old. Fix: measure freshness in the final table.
- **No spare capacity.** Symptom: lag from a short stop stays for days. Fix: size for recovery, not for the average.
- **Endless retries on bad data.** Symptom: one partition is stuck and the same error repeats. Fix: separate temporary errors from bad records and use a dead letter queue.
- **Replaying into the live table.** Symptom: doubled numbers during the repair. Fix: write to a new table, compare, then switch.
- **Retention shorter than the repair.** Symptom: the bug is fixed but the events are gone. Fix: longer retention and a raw copy in object storage.

## Practice

```exercise
{"task":"A topic receives 1,500 messages per second. Each consumer handles 500 per second and the topic has 8 partitions. After a 20 minute stop, how many consumers do you need to be up to date within 30 minutes?","hint":"Backlog = 1500 x 20 x 60. The spare rate must clear it in 1,800 seconds.","solution":"Backlog = 1,500 x 1,200 s = 1,800,000 messages.\nSpare rate needed = 1,800,000 / 1,800 s = 1,000 per second.\nTotal rate = 1,500 + 1,000 = 2,500 per second = 5 consumers.\n5 is below the 8 partitions, so it works. In practice take 6 for safety.","lang":"text"}
```

```exercise
{"task":"Lag is 3 million in partition 7 and zero in the other 11. List two likely causes, and say how you would tell them apart.","hint":"Is the committed offset of partition 7 moving at all?","solution":"1. Poison pill: the committed offset does not move, and the log repeats one error with the same offset. Fix: send the record to a dead letter queue.\n2. Hot key: the offset moves, but slower than new records arrive. Count recent records by key; one key dominates. Fix: change the key, or split the hot key.\nAdding consumers helps in neither case, because one partition has one owner.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Which signal best shows what users experience?","options":["CPU use of the consumers","Newest event time in the final table compared with now","Number of partitions"],"answer":1,"why":"Freshness of the output includes each step in between. CPU can look perfect while nothing is written."},{"q":"5 consumers handle 400 per second each, and 2,000 per second arrive. There is a backlog. What happens?","options":["The backlog never shrinks","It clears in one hour","Kafka slows the producers"],"answer":0,"why":"The processing rate equals the arrival rate, so there is no spare capacity. Kafka does not slow producers because consumers are behind."},{"q":"A message cannot be parsed. What is the best reaction in an analytics pipeline?","options":["Retry until it works","Delete the topic","Store it in a dead letter queue with the reason, and continue"],"answer":2,"why":"Broken content stays broken, so retrying blocks everything behind it. Storing it keeps the evidence and the flow."},{"q":"Why use a new group id for a replay?","options":["The live group keeps its own position and is not disturbed","Kafka requires one per day","It makes reading faster"],"answer":0,"why":"Offsets belong to a group. Resetting the live group would stop normal processing during the repair."},{"q":"All lag is in one partition of 12. You add 6 consumers. What changes?","options":["Lag halves","The partition is split","Nothing for that partition"],"answer":2,"why":"In a consumer group one partition has one owner. Find the hot key or poison pill instead."}]
```

```cards
[{"q":"Four signals for a stream?","a":"Lag in time, throughput in and out, errors, and freshness of the final table."},{"q":"Formula for time to catch up?","a":"Backlog divided by (processing rate minus arrival rate)."},{"q":"What is a poison pill?","a":"A record that fails each time it is processed and blocks everything behind it."},{"q":"What belongs in a dead letter record?","a":"The original bytes, the error, and the source topic, partition and offset."},{"q":"Three conditions for a safe replay?","a":"The raw events still exist, the sink accepts repeats, and you know the starting point."},{"q":"How do you release a job with incompatible state?","a":"Run the new version beside the old one, let it rebuild its state, compare, then switch."},{"q":"What is a runbook?","a":"A short page that tells the person on call how to check, stop, start and repair the pipeline."}]
```

## Sources

- [Apache Kafka 4.4: monitoring](https://kafka.apache.org/44/operations/monitoring/)
- [Apache Kafka 4.4: basic operations, consumer groups and offset reset](https://kafka.apache.org/44/operations/basic-kafka-operations/)
- [Apache Flink: savepoints and upgrades](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/savepoints/)
- [Apache Spark: recovering from failures and changes in a streaming query](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)
