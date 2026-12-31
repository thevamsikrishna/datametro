---
title: Producers, consumers and groups
level: intermediate
minutes: 40
summary: Write a safe Kafka producer and consumer, scale reading with consumer groups, and explain what happens in a rebalance.
---

## The problem

The `orders` topic receives 5,000 events per second at lunchtime. Your billing program handles 2,000 per second. Every minute it falls further behind, and customers get their receipts an hour late.

You start a second copy of the program. Now what? If both copies read everything, each customer is billed twice. You need the copies to share the work, and you need the remaining copy to take over when one crashes.

Kafka solves this with **consumer groups**. Before that, let us look at the sending side.

## How a producer sends

A producer does not send each record alone. It collects records per partition into a batch, then sends the batch to the broker that leads that partition. Three settings matter most:

- `linger.ms`: how long to wait for a batch to fill. The default is 5 milliseconds since Kafka 4.0.
- `batch.size`: the maximum batch size in bytes. The Java default is 16384.
- `acks`: how many copies must confirm the write. `acks=all` waits for all in-sync replicas and is the default. `acks=1` waits only for the leader, and `acks=0` does not wait at all.

If a send fails for a temporary reason, the client retries by itself. A retry could store the same record twice when the first attempt did arrive but the reply was lost. An **idempotent producer** (`enable.idempotence=true`) prevents that: the broker recognises the repeated batch and ignores it.

Sending is asynchronous. The call returns before the broker has answered, so you must handle the answer in a callback, and flush before the program ends.

```python
import json
from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "acks": "all",
    "enable.idempotence": True,      # off by default in this library
    "compression.type": "lz4",
})

def on_delivery(err, msg):
    if err:
        print("FAILED", msg.key(), err)      # log it, alert, or store it for later

for order in [{"order_id": "order-1", "status": "created"}]:
    producer.produce("orders", key=order["order_id"], value=json.dumps(order),
                     on_delivery=on_delivery)
    producer.poll(0)                 # lets callbacks run

producer.flush()                     # wait until everything has been answered
```

> **Warning:** Defaults depend on the client library. The Java client turns idempotence on by default. The library under `confluent_kafka` (librdkafka) has it off, and it also picks partitions with a different hash. If a Java and a Python program write the same keys to one topic, set `partitioner` to `murmur2_random` in Python so equal keys share a partition.

## Consumer groups

Every consumer has a `group.id`. Consumers with the same id form a group and share the topic. The rule is simple:

**Inside a group, each partition is read by exactly one consumer.**

One consumer may hold several partitions. If there are more consumers than partitions, the extra ones sit idle. So the partition count is the upper limit for parallel reading in a group.

Different groups do not affect each other. Billing and shipping each use their own group id, so each receives every record.

Try it in the simulator. Send some keys, add and remove consumers, and watch who owns each partition.

```sim
{"name":"kafka"}
```

## Offsets and commits

A group stores its progress in Kafka itself, in an internal topic. Saving the progress is called a **commit**. The committed number is the *next* offset to read.

By default the client commits in the background every few seconds (`enable.auto.commit=true`). For important data, turn that off and commit after the work is done:

```python
from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "billing",
    "enable.auto.commit": False,
    "auto.offset.reset": "earliest",
})
consumer.subscribe(["orders"])
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            raise RuntimeError(msg.error())
        save_invoice(msg.key(), msg.value())       # your own function, do the work first
        consumer.commit(message=msg, asynchronous=False)
finally:
    consumer.close()                               # leave the group politely
```

Committing after each message is easy to read but slow. Real programs commit once per batch of messages.

`auto.offset.reset` applies only when the group has no valid saved offset, for example the first time it runs. `earliest` starts at the oldest record. `latest`, the default, starts at the end and skips everything already there.

## Rebalancing

When a consumer joins, leaves or stops answering, the partitions are shared out again. That is a **rebalance**.

```steps
{"title":"A consumer crashes","steps":[{"title":"Normal work","text":"Consumers A and B are in group `billing`. A owns partitions 0 and 2, B owns 1 and 3."},{"title":"B dies","text":"B stops sending **heartbeats**, small messages that say 'I am alive'. The broker waits for the session timeout, 45 seconds by default in the Java client."},{"title":"Rebalance","text":"The group coordinator, one of the brokers, removes B and gives partitions 1 and 3 to A."},{"title":"Resume from the commit","text":"A starts each new partition at the **committed** offset. Records B had handled but not committed are handled again."},{"title":"B returns","text":"B joins again and gets partitions back in another rebalance."}]}
```

There are two protocols. In the older *classic* one, clients work out the assignment, and some assignors stop the whole group while they do it. The newer *consumer* protocol lets the broker decide and moves only the partitions that need to move. It has been generally available since Kafka 4.0, but clients still use `classic` unless you set `group.protocol=consumer`.

## Worked example

This plain Python program shares partitions over a group, then shows a crash between the work and the commit.

```python
def assign(partitions, members):
    """Spread partitions over the group members, one owner each."""
    plan = {m: [] for m in members}
    for i, p in enumerate(partitions):
        plan[members[i % len(members)]].append(p)
    return plan

parts = [0, 1, 2, 3]
for members in (["A"], ["A", "B"], ["A", "B", "C", "D", "E"], ["B", "C"]):
    print(len(members), "members:", assign(parts, members))

# A consumer reads offsets 0..5, commits after 3 records, then crashes.
log, committed, handled = list("abcdef"), 0, []
for offset in range(5):
    handled.append(log[offset])
    if offset == 2:
        committed = offset + 1      # the NEXT offset to read
print("handled before crash:", handled, "committed:", committed)
for offset in range(committed, len(log)):   # the new owner starts here
    handled.append(log[offset])
print("handled in total:    ", handled)
```

```output
1 members: {'A': [0, 1, 2, 3]}
2 members: {'A': [0, 2], 'B': [1, 3]}
5 members: {'A': [0], 'B': [1], 'C': [2], 'D': [3], 'E': []}
2 members: {'B': [0, 2], 'C': [1, 3]}
handled before crash: ['a', 'b', 'c', 'd', 'e'] committed: 3
handled in total:     ['a', 'b', 'c', 'd', 'e', 'd', 'e', 'f']
```

With five members and four partitions, `E` has nothing to do. In the crash, records `d` and `e` are handled twice, because the last commit said "continue at 3". That is normal behaviour and the reason consumers must tolerate repeats. [The next lesson](#/06-streaming/04-delivery-guarantees) deals with it.

## In production

The number to watch is **consumer lag**: the newest offset in a partition minus the group's committed offset. A lag that stays flat is healthy. A lag that keeps growing means the consumers are too slow or stuck.

```bash
bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group billing
```

If one record takes long to process, the consumer may miss the next `poll` call. After `max.poll.interval.ms`, 5 minutes by default, the group assumes it is stuck and gives its partitions away. Slow calls to other systems are the usual cause.

Give each application its own group id, and never share one between test and production.

Kafka 4.2 also made **share groups** ready for production. In a share group, several consumers may read from the same partition and each record is acknowledged by itself. That suits job queues where order does not matter. For ordered data, use a normal consumer group.

## Common mistakes

- **More consumers than partitions.** Symptom: new instances change nothing. Fix: add partitions with a plan, or make each consumer faster.
- **Forgetting `flush()`.** Symptom: a short script reports success but the last records are missing. Fix: flush before exit and check the callback.
- **Committing before the work.** Symptom: records vanish after a crash. Fix: do the work, then commit.
- **Slow work inside the poll loop.** Symptom: endless rebalances and repeated records. Fix: smaller batches, time limits on outside calls, or a longer `max.poll.interval.ms`.
- **Default `latest` on a new group.** Symptom: a new service sees no old records. Fix: set `earliest` when history matters.

## Practice

```exercise
{"task":"A topic has 6 partitions. Billing runs 4 consumers and analytics runs 8. How many consumers are active in each group, and how many partitions does each billing consumer own?","hint":"The groups are independent. Inside a group each partition has one owner.","solution":"Billing: all 4 are active. 6 partitions over 4 consumers gives two consumers with 2 partitions and two with 1.\nAnalytics: 6 are active with one partition each, 2 are idle.\nBoth groups receive every record.","lang":"text"}
```

```exercise
{"task":"Change the consumer so it commits once per 500 messages instead of after each one. What is the cost if it crashes?","hint":"Count messages, and commit when the counter reaches 500. `consumer.commit(asynchronous=False)` with no message commits the current position.","solution":"handled = 0\nwhile True:\n    msg = consumer.poll(1.0)\n    if msg is None:\n        continue\n    if msg.error():\n        raise RuntimeError(msg.error())\n    save_invoice(msg.key(), msg.value())\n    handled += 1\n    if handled % 500 == 0:\n        consumer.commit(asynchronous=False)\n\n# Up to 500 messages can be handled again after a crash, so save_invoice\n# must be safe to repeat, for example an upsert on the order id.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"A topic has 4 partitions and a group has 6 consumers. What happens?","options":["Each partition is shared by several consumers","Two consumers are idle","Kafka adds two partitions"],"answer":1,"why":"In a consumer group a partition has one owner, so only four can work. Sharing a partition is what share groups do, not consumer groups."},{"q":"Billing and shipping must both see every order. What do you do?","options":["Give them different group ids","Give them the same group id","Create a copy of the topic for each"],"answer":0,"why":"Groups are independent readers. With the same id they would split the orders between them."},{"q":"A consumer handled offsets 0 to 9, committed 7, then crashed. Where does the new owner start?","options":["At 10","At 0","At 7"],"answer":2,"why":"The committed value is the next offset to read. Offsets 7, 8 and 9 are handled again."},{"q":"What does an idempotent producer prevent?","options":["Duplicates caused by the producer's own retries","Duplicates caused by the application sending the same order twice","Consumers reading a record twice"],"answer":0,"why":"The broker recognises a repeated batch from the same producer. It cannot know that your code created the same order twice."},{"q":"Lag grows all day and never falls. What is the most likely meaning?","options":["The topic has too much retention","The group handles fewer records per second than arrive","The producer uses acks=all"],"answer":1,"why":"Lag grows when reading is slower than writing. Retention decides how long records stay, not how fast they are read."},{"q":"When is `auto.offset.reset` used?","options":["Every time a consumer starts","After every rebalance","Only when the group has no valid committed offset"],"answer":2,"why":"With a valid commit the group continues from there. This is why changing the setting on an existing group seems to do nothing."}]
```

```cards
[{"q":"What is a consumer group?","a":"Consumers with the same `group.id` that share the partitions of a topic. Each partition has one owner in the group."},{"q":"What limits parallel reading in a group?","a":"The number of partitions."},{"q":"What is consumer lag?","a":"Newest offset minus committed offset: how many records the group still has to read."},{"q":"What is a rebalance?","a":"Sharing the partitions out again when group members join, leave or fail."},{"q":"What does acks=all mean?","a":"The write is confirmed once all in-sync replicas have it."},{"q":"Why call flush()?","a":"Sending is asynchronous. Without a flush, records still in memory are lost when the program exits."},{"q":"What happens after max.poll.interval.ms without a poll?","a":"The group treats the consumer as failed and gives its partitions to others."},{"q":"When would you use a share group?","a":"For queue-like work where order does not matter and you want more workers than partitions."}]
```

## Sources

- [Apache Kafka 4.4: producer configuration](https://kafka.apache.org/44/configuration/producer-configs/)
- [Apache Kafka 4.4: consumer configuration](https://kafka.apache.org/44/configuration/consumer-configs/)
- [Apache Kafka 4.4: consumer rebalance protocol](https://kafka.apache.org/44/operations/consumer-rebalance-protocol/)
- [librdkafka configuration (used by confluent-kafka for Python)](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)
- [Apache Kafka 4.2.0 release announcement (share groups)](https://kafka.apache.org/blog/2026/02/17/apache-kafka-4.2.0-release-announcement/)
