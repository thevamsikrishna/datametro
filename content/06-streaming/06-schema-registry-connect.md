---
title: Schema Registry and Kafka Connect
level: advanced
minutes: 40
summary: Protect a topic with a schema and a compatibility rule, and move data in and out of Kafka with connectors instead of custom code.
---

## The problem

On Friday the order team renames the field `amount` to `total`. Their tests pass and they deploy. Within a minute, billing crashes, the fraud job writes zeros and the warehouse load fills a column with nulls. None of these teams knew about the change.

Kafka accepted every message, because a broker stores bytes and does not look inside them. The topic is a contract between teams, yet nothing enforced the contract.

There is a second problem nearby. Each team has written its own small program to copy a database table into Kafka, or a topic into cloud storage. Each has its own bugs with retries, offsets and restarts.

**Schema Registry** solves the first problem and **Kafka Connect** solves the second.

## A schema for every message

A **schema** lists the fields of a message, with their types. The common formats are Avro, Protobuf and JSON Schema. Here is one in Avro:

```json
{
  "type": "record",
  "name": "Order",
  "namespace": "com.example.shop",
  "fields": [
    {"name": "order_id", "type": "string"},
    {"name": "amount", "type": "double"},
    {"name": "currency", "type": "string", "default": "INR"}
  ]
}
```

A schema registry is a small service that stores these schemas and their versions. It is not part of Apache Kafka itself. Confluent Schema Registry is the best known, and Apicurio Registry, AWS Glue Schema Registry and others do a similar job.

Sending the full schema with each message would waste space. Instead, the producer registers the schema once, receives a number, and puts that number in front of the data. In Confluent's default format this is one version byte with value 0, then a 4-byte schema id, then the payload. The consumer reads the id, fetches the schema once, and keeps it in memory.

Schemas are grouped under a **subject**. By default the subject is the topic name plus `-value` or `-key`, for example `orders-value`.

```flow
{"title":"Who talks to the registry","nodes":[{"id":"p","label":"Producer","col":0,"row":1,"detail":"The serializer registers or looks up the schema, then writes the schema id in front of the data."},{"id":"r","label":"Schema Registry","col":1,"row":0,"detail":"Stores versions per **subject** and rejects a new version that breaks the compatibility rule."},{"id":"k","label":"Topic: orders","col":1,"row":1,"detail":"Stores bytes. The broker does not check the schema here."},{"id":"c","label":"Consumer","col":2,"row":1,"detail":"Reads the id, fetches the writer's schema once and caches it, then decodes the message with its own schema."},{"id":"ci","label":"CI check","col":0,"row":0,"detail":"A pull request can test a new schema against the registry before anything is deployed."}],"edges":[["ci","r","test"],["p","r","register"],["p","k","id + bytes"],["k","c","read"],["c","r","fetch by id"]]}
```

## Compatibility: which changes are safe

When somebody registers a new version, the registry compares it with the older one. The rule is set for each subject.

| Mode | Meaning | Typical safe change (Avro) | Upgrade first |
|---|---|---|---|
| BACKWARD (default) | New schema can read old data | Remove a field, or add one with a default | Consumers |
| FORWARD | Old schema can read new data | Add a field, or remove one that had a default | Producers |
| FULL | Both | Add or remove fields that have defaults | Either |
| NONE | No check | Anything, at your own risk | Agree by hand |

Each mode also has a `_TRANSITIVE` version, which compares with *all* earlier versions, not only the last one. Use it when consumers may replay a topic from the start.

The direction confuses many people. Backward means the *reader* has the new schema and looks back at old data. That is why consumers are upgraded first.

This program applies the main Avro rule, that a field missing from the data needs a default, in both directions:

```python
import struct

def can_read(reader, writer):
    """Avro rule: a reader field missing from the writer needs a default."""
    problems = []
    for name, f in reader.items():
        if name not in writer and "default" not in f:
            problems.append(f"{name}: not in old data and has no default")
        elif name in writer and writer[name]["type"] != f["type"]:
            problems.append(f"{name}: type changed")   # real Avro allows some promotions
    return problems or "ok"

v1 = {"order_id": {"type": "string"}, "amount": {"type": "double"}}
v2_bad = {**v1, "currency": {"type": "string"}}
v2_good = {**v1, "currency": {"type": "string", "default": "INR"}}
v2_drop = {"order_id": {"type": "string"}}

for name, v2 in [("add, no default", v2_bad), ("add with default", v2_good), ("remove amount", v2_drop)]:
    print(f"{name:<17} backward: {can_read(v2, v1)}")
    print(f"{'':<17} forward:  {can_read(v1, v2)}")

# The registry serializer puts 5 bytes in front of the payload.
message = struct.pack(">bI", 0, 42) + b"avro-bytes"
version, schema_id = struct.unpack(">bI", message[:5])
print(message, "-> schema id", schema_id)
```

```output
add, no default   backward: ['currency: not in old data and has no default']
                  forward:  ok
add with default  backward: ok
                  forward:  ok
remove amount     backward: ok
                  forward:  ['amount: not in old data and has no default']
b'\x00\x00\x00\x00*avro-bytes' -> schema id 42
```

Adding a field with a default is safe both ways. Renaming a field equals removing one and adding another, which is why the Friday change broke everyone. A safe rename takes three steps: add the new field with a default, move all readers to it, and only then remove the old one.

## Kafka Connect

**Kafka Connect** is a part of Apache Kafka that runs ready-made copy jobs, called **connectors**. You write configuration, not code.

- A **source connector** brings data into Kafka, for example from PostgreSQL.
- A **sink connector** takes data out, for example to S3, BigQuery or Elasticsearch.
- **Workers** are the processes that run connectors. In distributed mode, several workers share the work and take over from each other.
- A connector is divided into **tasks**, which do the copying in parallel.
- A **converter** turns bytes into structured records and back. This is where the schema registry is plugged in.
- A **single message transform** makes a small change to each record, such as dropping a field.

Connect handles offsets, restarts and scaling for you.

### Example: follow a database with Debezium

**Debezium** is an open source set of source connectors for change data capture, or CDC. It reads the database's own change log, so it sees each insert, update and delete without running queries on the tables.

```json
{
  "name": "shop-postgres",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "plugin.name": "pgoutput",
    "database.hostname": "shop-db.internal",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": "${file:/etc/connect/secrets.properties:db_password}",
    "database.dbname": "shop",
    "topic.prefix": "shop",
    "table.include.list": "public.orders",
    "slot.name": "debezium_shop"
  }
}
```

You send this to the Connect REST API with `POST /connectors`. The `${file:...}` part reads the password from a file through a config provider, which must be enabled on the worker. The connector first takes a snapshot of the table, then follows the changes. They arrive in the topic `shop.public.orders`. Each event has a `before` image, an `after` image, and an `op` field: `c` for create, `u` for update, `d` for delete and `r` for a snapshot read.

Debezium delivers at least once after a failure, so the consumer should upsert by primary key.

## In production

Do not let production producers register schemas by themselves. Set `auto.register.schemas=false` and register them from the deployment pipeline, after a compatibility check on the pull request. Then a breaking change is stopped in review instead of at night.

A sink connector stops at the first bad record by default (`errors.tolerance=none`). With `errors.tolerance=all` it continues, but bad records are lost unless you also set a **dead letter queue**: a topic that receives the records which could not be handled. Always set both, and raise an alert when that topic receives anything.

PostgreSQL needs special care. Debezium uses a **replication slot**, which tells the database to keep its change log until the connector has read it. If the connector is down for days, the log fills the database disk. Alert on the size of that log, and remove slots nobody uses.

> **Interview:** "How do you change a schema without breaking consumers?" Name the compatibility mode, the upgrade order it needs, and the three-step rename. Then mention the check in CI.

## Common mistakes

- **Adding a required field without a default.** Symptom: the registry rejects the schema, or old messages cannot be read. Fix: give each new field a default.
- **Setting compatibility to NONE to get past an error.** Symptom: consumers fail later. Fix: change the schema, or create a new topic for a true break.
- **Reading registry data with a plain Avro or JSON reader.** Symptom: strange errors about the first bytes. Fix: use the registry deserializer, because the message starts with an id.
- **Tolerating errors without a dead letter queue.** Symptom: rows go missing without a trace. Fix: set `errors.deadletterqueue.topic.name` and an alert.
- **Leaving a stopped CDC connector.** Symptom: the source database runs out of disk. Fix: monitor the slot and drop it when the connector is retired.

## Practice

```exercise
{"task":"The subject `orders-value` uses BACKWARD. For each change say whether it is accepted: (a) add `coupon` with default null, (b) add `coupon` with no default, (c) remove `amount`, (d) rename `amount` to `total` with no default. Assume Avro.","hint":"Backward: can the NEW schema read OLD data? Every field in the new schema must be in the old data or have a default.","solution":"(a) Accepted. Old data has no coupon, so the default is used. The Avro type should be [\"null\", \"string\"].\n(b) Rejected. Old data has no value and there is no default.\n(c) Accepted. The new reader ignores amount. But old consumers that need it will break if producers switch first, so upgrade consumers first.\n(d) Rejected. It removes amount and adds total, which has no default.","lang":"text"}
```

```exercise
{"task":"Write the settings that make a sink connector skip bad records but keep them in the topic `orders-dlq`, with the reason for the error attached.","hint":"Three settings start with `errors.`: the tolerance, the topic name and the context headers.","solution":"\"errors.tolerance\": \"all\",\n\"errors.deadletterqueue.topic.name\": \"orders-dlq\",\n\"errors.deadletterqueue.context.headers.enable\": \"true\"\n\n// On a test cluster with one broker, also set\n// \"errors.deadletterqueue.topic.replication.factor\": \"1\"","lang":"json"}
```

## Check yourself

```quiz
[{"q":"With BACKWARD compatibility, who should be upgraded first?","options":["Producers","Consumers","The brokers"],"answer":1,"why":"Backward means the new schema can read old data. Consumers with the new schema handle both old and new messages, so they go first."},{"q":"What does the registry format put in front of each message?","options":["The full schema","The topic name","A version byte and a schema id"],"answer":2,"why":"Only a small id is sent. Consumers fetch the full schema once and cache it. Sending the whole schema each time would waste space."},{"q":"Which change breaks both old and new readers?","options":["Renaming a required field with no default","Adding a field with a default","Removing a field that had a default"],"answer":0,"why":"A rename is a removal plus an addition. Without defaults, each side misses a field it needs."},{"q":"What is a sink connector?","options":["A connector that writes from Kafka to another system","A connector that brings data into Kafka","A topic for bad records"],"answer":0,"why":"Sink means out of Kafka. Bringing data in is a source connector, and bad records go to a dead letter queue."},{"q":"Why can a stopped Debezium connector fill the PostgreSQL disk?","options":["It copies all tables to disk","It keeps opening connections","Its replication slot makes the database keep the change log"],"answer":2,"why":"The database keeps the log until the slot's reader has consumed it. When the reader is gone, the log only grows."},{"q":"`errors.tolerance=all` is set with no dead letter queue. What happens to a bad record?","options":["The connector stops","It is skipped and not kept as a record anywhere","It is retried for ever"],"answer":1,"why":"The connector continues and the record is dropped. Stopping is the default behaviour with `none`."}]
```

```cards
[{"q":"What does a schema registry do?","a":"Stores versions of message schemas and rejects new versions that break the compatibility rule."},{"q":"BACKWARD compatibility?","a":"The new schema can read data written with the previous one. Upgrade consumers first."},{"q":"FORWARD compatibility?","a":"The previous schema can read data written with the new one. Upgrade producers first."},{"q":"What does TRANSITIVE add?","a":"The check covers all earlier versions, not only the latest."},{"q":"Source and sink connector?","a":"Source brings data into Kafka. Sink takes data out."},{"q":"What is a dead letter queue?","a":"A topic that keeps records a sink connector could not process."},{"q":"What is Debezium?","a":"Open source connectors that read a database's change log and publish each insert, update and delete."},{"q":"How do you rename a field safely?","a":"Add the new field with a default, move all readers, then remove the old field."}]
```

## Sources

- [Confluent: schema evolution and compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
- [Confluent: serializers and wire format](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html)
- [Apache Kafka 4.4: Kafka Connect user guide](https://kafka.apache.org/44/kafka-connect/user-guide/)
- [Debezium: PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
