---
title: At least once, exactly once
level: advanced
minutes: 40
summary: Explain the three delivery guarantees and build a consumer whose result is correct even when messages repeat.
---

## The problem

A consumer reads payment events and adds each amount to an account balance. One night it crashes and restarts. In the morning a customer who paid 50 has been charged 100.

Nothing was "broken" in Kafka. The consumer wrote the payment, then died before it could save its position. After the restart it read the same payment again and wrote it again.

You can swap the order and save the position first. Then a crash loses the payment instead. Whichever comes second can be missing. This gap between **doing the work** and **remembering that it was done** is the whole subject of delivery guarantees.

## The three guarantees

| Guarantee | Order of steps | After a crash | Good for |
|---|---|---|---|
| At most once | Commit, then work | Records may be lost | Metrics where a gap is harmless |
| At least once | Work, then commit | Records may repeat | Most pipelines, with a repeat-safe sink |
| Exactly once | Work and commit succeed or fail together | No visible loss or repeat | Money, counts, billing |

"Exactly once" deserves careful words. A message can still be *delivered* or *processed* twice, since a machine may die at any moment. What the good systems promise is that the **effect** appears once. You will also see the more honest name *effectively once*.

## Where duplicates come from

```flow
{"title":"Four places where a record can repeat","nodes":[{"id":"app","label":"Source app","col":0,"row":0,"detail":"The application itself may send twice, for example when a user clicks a button again. Kafka cannot detect this. Fix: put a unique event id in the record."},{"id":"prod","label":"Producer","col":1,"row":0,"detail":"The broker stored the record but the reply was lost, so the client sends again. Fix: an **idempotent producer**."},{"id":"topic","label":"Kafka topic","col":2,"row":0,"detail":"The log keeps what it was given, duplicates included."},{"id":"cons","label":"Consumer","col":3,"row":0,"detail":"It crashes after the work but before the commit, or loses the partition in a rebalance. Fix: commit after the work and make the write repeat-safe."},{"id":"sink","label":"Database","col":4,"row":0,"detail":"The last line of defence. A primary key and an **upsert** turn a repeated write into no change."}],"edges":[["app","prod","send"],["prod","topic","retry"],["topic","cons","read again"],["cons","sink","write again"]]}
```

## Making the sink repeat-safe

An operation is **idempotent** when doing it twice gives the same result as doing it once. "Set the balance to 100" is idempotent. "Add 100 to the balance" is not.

The most useful pattern in data engineering is at least once delivery with an idempotent write. The program below handles three payments that should total 220, and crashes once on the second.

```python
import sqlite3

events = [("pay-1", 100), ("pay-2", 50), ("pay-3", 70)]

def run(commit_first, sink):
    """Crash once while handling pay-2, restart, and finish."""
    committed, crashed = 0, False
    while committed < len(events):
        i = committed
        if commit_first: committed = i + 1
        if commit_first and i == 1 and not crashed:
            crashed = True; continue            # died after commit, before the write
        sink(*events[i])
        if not commit_first and i == 1 and not crashed:
            crashed = True; continue            # died after the write, before commit
        committed = i + 1

rows = []
run(True, lambda k, v: rows.append(v));  print("at most once: ", sum(rows), rows)
rows = []
run(False, lambda k, v: rows.append(v)); print("at least once:", sum(rows), rows)

db = sqlite3.connect(":memory:")
db.execute("CREATE TABLE payments (payment_id TEXT PRIMARY KEY, amount INT)")
run(False, lambda k, v: db.execute(
    "INSERT INTO payments VALUES (?, ?) ON CONFLICT(payment_id) DO UPDATE SET amount = excluded.amount", (k, v)))
print("at least once + upsert:", db.execute("SELECT SUM(amount), COUNT(*) FROM payments").fetchone())
```

```output
at most once:  170 [100, 70]
at least once: 270 [100, 50, 50, 70]
at least once + upsert: (220, 3)
```

The first run loses 50 and the second counts it twice. The third also receives `pay-2` twice, but the primary key `payment_id` turns the second insert into an update with the same value, so the total is right.

This needs a **stable key**: an id that is identical each time the same event is processed. An id created inside the consumer with `uuid4()` does not work, because a repeat would receive a new one. Use the id from the source. If there is none, the combination of topic, partition and offset identifies a record in Kafka.

### Storing the offset with the data

Another approach is to keep the position in the same database as the result, and write both in one transaction:

```sql
BEGIN;
INSERT INTO payments (payment_id, amount) VALUES ('pay-2', 50);
UPDATE consumer_offsets SET next_offset = 2
 WHERE topic = 'payments' AND partition_no = 0;
COMMIT;
```

Either both are saved or neither is. When it starts, the consumer reads `next_offset` from the table and moves to that position, instead of using the offset stored in Kafka. This works even for "add 100" operations.

## Kafka transactions

When you read from Kafka and write back to Kafka, Kafka can do this for you. A **transaction** groups output records in several partitions with the commit of the input offsets.

```python
from confluent_kafka import Consumer, Producer

consumer = Consumer({"bootstrap.servers": "localhost:9092", "group.id": "enricher",
                     "enable.auto.commit": False, "isolation.level": "read_committed"})
producer = Producer({"bootstrap.servers": "localhost:9092",
                     "transactional.id": "enricher-1"})      # stable for this instance
producer.init_transactions()
consumer.subscribe(["payments"])

while True:
    msgs = consumer.consume(num_messages=500, timeout=1.0)
    if not msgs:
        continue
    producer.begin_transaction()
    try:
        for m in msgs:
            if m.error():
                raise RuntimeError(m.error())
            producer.produce("payments-enriched", key=m.key(), value=enrich(m.value()))
        producer.send_offsets_to_transaction(
            consumer.position(consumer.assignment()), consumer.consumer_group_metadata())
        producer.commit_transaction()
    except Exception:
        producer.abort_transaction()
        raise                                  # restart from the last committed offsets
```

Setting `transactional.id` switches on idempotence. It also lets the broker shut out an old copy of the same producer that comes back after a pause, which is called **fencing** a zombie.

Readers matter as well. A consumer that should ignore aborted records must use `isolation.level=read_committed`. The Java client's default is `read_uncommitted`, so check the setting on each reader.

> **Warning:** A Kafka transaction covers Kafka only. If your loop also sends an email or calls a payment service, that call is not rolled back. Give the outside call an idempotency key, or make it a separate consumer.

## What each tool promises

- **Kafka Streams** uses transactions for you with `processing.guarantee=exactly_once_v2`.
- **Flink** restores its state and its input position together from a checkpoint. End to end, the sink must join in too. Its Kafka sink offers `NONE`, `AT_LEAST_ONCE` and `EXACTLY_ONCE`; the last uses Kafka transactions, so results become visible to `read_committed` readers only when a checkpoint completes.
- **Spark Structured Streaming** records its progress in a checkpoint folder. With a replayable source and an idempotent sink, the result is exactly once.

In each case the guarantee ends at the edge of the tool. Draw that edge on your design before you write "exactly once" on it.

## In production

Exactly once has a cost. Transactions add some work for the brokers, and readers with `read_committed` wait for the transaction to finish, so latency rises. At least once with an upsert is often the better choice, because it is simpler to explain and also protects against duplicates from the source application.

Deduplication by key needs memory of what was seen. In a database the primary key does it. In a stream processor you keep recent ids in state, and must decide how long: an hour, a day? A repeat that arrives later slips through, so choose a period longer than your worst delay.

Test it. Stop the consumer with a hard kill in the middle of a batch, start it again and compare counts and sums with the source. A guarantee nobody has tested is only a hope.

> **Interview:** A strong answer to "how do you get exactly once?" is: "I use at least once delivery with a stable event id and an upsert in the sink. Between Kafka topics I would use transactions. I verify with a kill test and a reconciliation query."

## Common mistakes

- **Auto commit with slow work.** Symptom: missing records after a crash. Fix: turn it off and commit after the write.
- **Creating the id inside the consumer.** Symptom: duplicates with different ids. Fix: take the id from the event or from topic, partition and offset.
- **Assuming "exactly once" covers outside systems.** Symptom: two emails after a restart. Fix: idempotency keys, or accept repeats knowingly.
- **Readers without `read_committed`.** Symptom: results from aborted transactions appear downstream. Fix: set the isolation level on every reader.
- **Counting instead of upserting.** Symptom: totals drift upward after each restart. Fix: store rows by key and compute the total from them.

## Practice

```exercise
{"task":"A consumer runs `UPDATE accounts SET balance = balance + :amount WHERE id = :account` for each deposit event, then commits its offset. Redesign it so repeats do no harm.","hint":"Store each deposit once by its id, and change the balance only when the insert really happened, in one transaction.","solution":"BEGIN;\nINSERT INTO deposits (deposit_id, account_id, amount)\nVALUES (:deposit_id, :account, :amount)\nON CONFLICT (deposit_id) DO NOTHING;\n-- the application checks the affected row count:\n--   1 = new deposit, so run the next statement\n--   0 = repeat, so skip it\nUPDATE accounts SET balance = balance + :amount WHERE id = :account;\nCOMMIT;\n-- Commit the Kafka offset only after this COMMIT.\n-- Simpler option: never store the balance; compute SUM(amount) from deposits.","lang":"sql"}
```

```exercise
{"task":"Name the guarantee in each case: (a) offsets are committed, then rows are written to a file; (b) rows are upserted by order id, then offsets are committed; (c) rows are appended, then offsets are committed.","hint":"For each one, imagine a crash between the two steps.","solution":"(a) At most once: rows not yet written are lost.\n(b) At least once delivery with an exactly once effect, because the upsert absorbs repeats.\n(c) At least once with visible duplicates.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"A consumer writes to the database, then commits its offset. What can a crash between the two cause?","options":["Lost records","Repeated records","Nothing, because Kafka detects it"],"answer":1,"why":"The offset was not saved, so the record is read again. Loss would happen with the opposite order."},{"q":"Which operation is idempotent?","options":["UPDATE stock SET qty = qty - 1","INSERT INTO log VALUES (now())","UPDATE orders SET status = 'paid' WHERE id = 7"],"answer":2,"why":"Setting a fixed value twice changes nothing. Subtracting or inserting again changes the result each time."},{"q":"What does a Kafka transaction cover?","options":["Output records and input offsets in Kafka","Kafka and any database you write to","Every API call made in the loop"],"answer":0,"why":"Only Kafka writes and offset commits take part. A database or API needs its own protection."},{"q":"Why must a reader set `read_committed`?","options":["To read faster","To skip records from aborted transactions","To commit offsets automatically"],"answer":1,"why":"Aborted records are physically in the log. The reader's isolation level decides whether they are shown."},{"q":"Which id is safe for removing duplicates in the sink?","options":["The time the consumer read the record","A random id made by the consumer","The event id set by the source system"],"answer":2,"why":"The id must be the same on each repeat. A random id or a read time changes with every attempt."}]
```

```cards
[{"q":"At most once?","a":"Commit first, then work. A crash can lose records but never repeats them."},{"q":"At least once?","a":"Work first, then commit. A crash can repeat records but never loses them."},{"q":"What does exactly once really promise?","a":"The effect appears once, even if the record is processed more than once internally."},{"q":"What is idempotent?","a":"Doing it twice gives the same result as doing it once."},{"q":"Most common practical recipe?","a":"At least once delivery, a stable event id, and an upsert in the sink."},{"q":"What is zombie fencing?","a":"The broker rejects an old producer with the same `transactional.id` after a newer one has started."},{"q":"How do you test the guarantee?","a":"Kill the consumer hard in the middle of a batch, restart it, and compare counts and sums with the source."}]
```

## Sources

- [Apache Kafka 4.4: design, message delivery semantics](https://kafka.apache.org/44/design/design/)
- [Apache Kafka 4.4: consumer configuration](https://kafka.apache.org/44/configuration/consumer-configs/)
- [Apache Flink: Kafka connector, fault tolerance](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/)
- [confluent-kafka Python client](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html)
