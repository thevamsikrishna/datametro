---
title: Kafka: topics, partitions, offsets
level: intermediate
minutes: 35
summary: Describe how Kafka stores events, choose a message key, and explain what an offset is and why order holds only inside a partition.
---

## The problem

A shop has one order service. Billing, shipping, email and analytics all need to know about each order. The first version calls each of them directly. Then email goes down, and orders start failing because the order service is waiting for it. A fifth team asks for the data, and the order service has to be changed again.

The services are tied together too tightly. What the shop needs is a place where the order service can write "order created" once, and where any number of readers can pick it up when they are ready.

**Apache Kafka** is that place. This lesson describes Kafka 4.x. Version 4.0 removed ZooKeeper, a separate system older clusters needed, so any guide that begins with "start ZooKeeper" describes an older version.

## Kafka is a log

The easiest way to understand Kafka is to picture a notebook. You may only write at the bottom. You may never change an earlier line. Every line has a number. Anyone may read, and each reader keeps their own bookmark.

That is a **log**: an ordered, append-only list of records. Reading a record does not remove it. This is the main difference from a classic message queue, where a message normally disappears once it has been handled.

The words you need:

- **Broker**: one Kafka server. A **cluster** is several brokers working together.
- **Topic**: a named stream of records, such as `orders`.
- **Partition**: a topic is split into partitions. Each partition is its own log, stored on disk by a broker.
- **Offset**: the number of a record inside its partition: 0, 1, 2 and so on.
- **Producer**: a program that writes records. **Consumer**: a program that reads them.

```flow
{"title":"One topic, three partitions, two independent readers","nodes":[{"id":"prod","label":"Order service","col":0,"row":1,"detail":"The **producer**. It sends each record with a key, here the order id."},{"id":"p0","label":"orders, partition 0","col":2,"row":0,"detail":"An ordered log of its own. Offsets start at 0 here too."},{"id":"p1","label":"orders, partition 1","col":2,"row":1,"detail":"All records with key `order-1` land here, so created, paid and shipped stay in order."},{"id":"p2","label":"orders, partition 2","col":2,"row":2,"detail":"Different partitions can live on different brokers. That is how a topic grows beyond one machine."},{"id":"bill","label":"Billing","col":4,"row":0,"detail":"Reads all partitions and keeps its own offsets."},{"id":"ship","label":"Shipping","col":4,"row":2,"detail":"Reads the same records at its own speed. If it stops for an hour, billing does not notice."}],"edges":[["prod","p0","key hash"],["prod","p1","key hash"],["prod","p2","key hash"],["p0","bill","read"],["p1","bill","read"],["p1","ship","read"],["p2","ship","read"]]}
```

## Why partitions exist

One log on one machine can only become so fast. Splitting the topic lets several brokers share the storage and several consumers share the reading. Partitions are the unit of parallel work in Kafka.

They come with a price: **Kafka promises order only inside one partition**. Across partitions there is no order at all.

So which partition does a record go to? If the record has a **key**, Kafka hashes the key and uses the result to pick the partition. Same key, same partition, order kept. Without a key, records are spread over partitions to balance the load.

That makes the key an important design decision. Ask: "which events must be read in order relative to each other?" For orders the answer is usually "all events of one order", so the key is the order id.

## Worked example

This toy topic shows keys, partitions and offsets with plain Python. Real Kafka uses a different hash function, but the idea is the same.

```python
from zlib import crc32

class Topic:
    """A toy topic. Real Kafka hashes keys with murmur2, not crc32."""
    def __init__(self, partitions):
        self.logs = [[] for _ in range(partitions)]
    def send(self, key, value):
        p = crc32(key.encode()) % len(self.logs)
        self.logs[p].append((key, value))
        return p, len(self.logs[p]) - 1      # partition, offset
    def read(self, p, offset):
        return self.logs[p][offset:]

orders = Topic(3)
for key, value in [("order-1", "created"), ("order-2", "created"), ("order-1", "paid"),
                   ("order-3", "created"), ("order-2", "cancelled"), ("order-1", "shipped")]:
    p, o = orders.send(key, value)
    print(f"{key} {value:<9} -> partition {p}, offset {o}")

p = crc32(b"order-1") % 3
print("billing reads from 0:  ", orders.read(p, 0))
print("shipping reads from 2: ", orders.read(p, 2))
print("billing reads again:   ", orders.read(p, 0) == orders.read(p, 0))
```

```output
order-1 created   -> partition 1, offset 0
order-2 created   -> partition 0, offset 0
order-1 paid      -> partition 1, offset 1
order-3 created   -> partition 2, offset 0
order-2 cancelled -> partition 0, offset 1
order-1 shipped   -> partition 1, offset 2
billing reads from 0:   [('order-1', 'created'), ('order-1', 'paid'), ('order-1', 'shipped')]
shipping reads from 2:  [('order-1', 'shipped')]
billing reads again:    True
```

Look at `order-1`. Its three events are in partition 1 at offsets 0, 1 and 2, in the right order. Billing and shipping read the same log from different positions, and reading twice gives the same answer.

Trying it on a real broker takes a few commands. These use the official Docker image:

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:4.4.0
docker exec -it kafka bash
cd /opt/kafka/bin

./kafka-topics.sh --create --topic orders --partitions 3 --bootstrap-server localhost:9092
./kafka-console-producer.sh --topic orders --bootstrap-server localhost:9092 \
  --reader-property parse.key=true --reader-property key.separator=:
# type lines such as   order-1:created

./kafka-console-consumer.sh --topic orders --from-beginning --bootstrap-server localhost:9092
```

`--bootstrap-server` is the address of any broker. The client uses it to discover the others.

## How long records stay

Kafka does not keep a record until it is read. It keeps it for a configured time or size, whether anybody read it or not. The topic setting `retention.ms` is 7 days by default.

There is a second policy called **compaction** (`cleanup.policy=compact`). A compacted topic keeps at least the latest record for each key and removes older ones in the background. It suits data that describes the current state, such as "the latest address of customer 7". A record with a key and an empty value is a **tombstone**, and it tells Kafka that this key was deleted.

## Copies for safety

Each partition is copied to several brokers. The number of copies is the **replication factor**. One copy is the **leader** and handles writes; the others are followers that copy from it. Followers that are up to date form the **in-sync replicas**, or ISR. If the leader dies, an in-sync follower takes over.

A common production setting is replication factor 3, with `min.insync.replicas=2` and producers using `acks=all`. A write then succeeds only when at least two copies have it, and one broker can fail without losing data or stopping writes.

> **Warning:** The default for `min.insync.replicas` is 1. With that value, `acks=all` can be satisfied by the leader alone when the followers have fallen behind.

## In production

Most teams use a managed service, such as Confluent Cloud, Amazon MSK or Google Cloud Managed Service for Apache Kafka. Azure Event Hubs offers an endpoint that Kafka clients can talk to. The ideas here apply to all of them, though limits and settings differ.

Choose the partition count with care. You can add partitions later, but you cannot reduce them. Adding them also changes which partition a key maps to: existing records stay where they are and new ones may go elsewhere, so order per key is broken around the change. Estimate the peak load, leave room to grow, and avoid thousands of partitions "just in case".

Agree on topic names early, for example `shop.orders.v1`, and write down an owner and a retention time for each topic. A cluster full of unnamed test topics is hard to clean.

## Common mistakes

- **Expecting order across a topic.** Symptom: "shipped" is processed before "paid". Fix: give related events the same key.
- **Choosing a key with few values.** Symptom: one partition is far larger than the rest, for example when the key is the country. Fix: use a key with many values, such as the order id.
- **Treating Kafka as a normal queue.** Symptom: surprise that a record is still there after reading. Fix: remember that offsets move and records stay until retention removes them.
- **Retention shorter than an outage.** Symptom: a consumer returns after a long weekend and data is missing. Fix: set retention longer than your worst realistic recovery, and keep a raw copy in cheap storage.
- **Adding partitions to a keyed topic without a plan.** Symptom: events for one key are out of order for a while. Fix: create a new topic and migrate, or drain the old records first.

## Practice

```exercise
{"task":"A bank publishes `account_opened`, `deposit` and `withdrawal` events. Choose a key and explain what goes wrong with (a) no key, (b) the branch name as key.","hint":"Which events must be read in order? How many different values does the key have?","solution":"Key: account_id. All events of one account land in one partition, so a withdrawal is never read before the deposit that paid for it.\n(a) No key: records of one account are spread over partitions. A consumer can see the withdrawal first and report a false overdraft.\n(b) Branch name: order per account is kept, but there are few branches and some are much busier. Their partitions become hot while others sit nearly empty.","lang":"text"}
```

```exercise
{"task":"In the toy topic, change the partition count from 3 to 4 and print the partition for `order-1`, `order-2` and `order-3` before and after. What does this tell you about adding partitions?","hint":"Compute `crc32(key.encode()) % n` for n = 3 and n = 4.","solution":"from zlib import crc32\nfor key in ['order-1', 'order-2', 'order-3']:\n    h = crc32(key.encode())\n    print(key, h % 3, '->', h % 4)\n\n# Some keys move to another partition. Their old events stay in the old\n# partition, so a reader can no longer rely on the order for those keys.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"Where does Kafka guarantee the order of records?","options":["Across the whole topic","Across the whole cluster","Within one partition"],"answer":2,"why":"Each partition is its own log. Order across a topic holds only if the topic has a single partition, which gives up parallel reading."},{"q":"What happens to a record after a consumer reads it?","options":["It stays until retention or compaction removes it","It is deleted at once","It moves to an archive topic"],"answer":0,"why":"Reading only moves the reader's offset. Deleting on read is how many classic queues work, not Kafka."},{"q":"Two records have the same key and the partition count has not changed. What is true?","options":["The second overwrites the first at once","They go to the same partition","They get the same offset"],"answer":1,"why":"The key is hashed to a partition, so equal keys land together. Overwriting is tempting because of compaction, but that runs later and only on compacted topics."},{"q":"What is an offset?","options":["The position of a record within its partition","The time a record was written","The size of a record in bytes"],"answer":0,"why":"Offsets number the records in one partition. Two partitions both have an offset 0."},{"q":"Replication factor 3, `min.insync.replicas=2`, `acks=all`. One broker fails. What happens?","options":["All data is lost","Writes stop until it returns","Writes continue, because two copies are still in sync"],"answer":2,"why":"Two in-sync copies still meet the minimum. Writes would stop if a second broker failed."},{"q":"Why not use the country as the key for a worldwide orders topic?","options":["Keys must be numbers","Few values and uneven traffic create hot partitions","Kafka does not hash text"],"answer":1,"why":"All orders from a large country land in one partition. Keys are plain bytes, so text works fine."}]
```

```cards
[{"q":"What is a Kafka topic?","a":"A named stream of records, split into one or more partitions."},{"q":"What is a partition?","a":"An ordered, append-only log. It is the unit of parallel work and the only place where order is guaranteed."},{"q":"What does a message key do?","a":"It decides the partition, so records with the same key stay in order."},{"q":"Default topic retention time?","a":"7 days (`retention.ms`), whether or not the records were read."},{"q":"What is log compaction?","a":"A cleanup policy that keeps at least the latest record for each key."},{"q":"What is the ISR?","a":"The in-sync replicas: the copies of a partition that are up to date with the leader."},{"q":"What replaced ZooKeeper?","a":"KRaft. Kafka brokers acting as controllers manage the cluster metadata themselves. ZooKeeper support was removed in 4.0."}]
```

## Sources

- [Apache Kafka 4.4: design](https://kafka.apache.org/44/design/design/)
- [Apache Kafka 4.4: topic configuration](https://kafka.apache.org/44/configuration/topic-configs/)
- [Apache Kafka 4.4: quickstart](https://kafka.apache.org/44/getting-started/quickstart/)
- [Apache Kafka 4.4: basic operations, including adding partitions](https://kafka.apache.org/44/operations/basic-kafka-operations/)
