---
title: Event Hubs and Stream Analytics
level: advanced
minutes: 40
summary: Receive events with Event Hubs, compute windowed results with Stream Analytics, and choose between it, Spark and Fabric.
---

## The problem

BrewBox rents coffee machines to 3,000 cafes. Each machine reports its boiler temperature every five seconds. If a boiler passes 98 degrees for a minute, someone should call the cafe before the machine breaks.

A nightly file is useless here. Sending each reading straight to a database fails too: 600 writes a second at quiet times, many more when machines reconnect after an outage, and no way for a second team to read the same data.

You need a buffer that accepts events at any speed and lets several readers use them. That is **Event Hubs**. Then you need something that computes "average per machine per minute" on data that never ends. **Azure Stream Analytics** is one option for that.

If event time, windows and watermarks are new to you, read [Event time, windows and watermarks](#/06-streaming/05-time-windows-watermarks) first.

## Event Hubs in plain words

Event Hubs is a log, like Kafka. Producers add events to the end. Events stay for a set time, whether or not anyone reads them.

- **Namespace**: the container and network address.
- **Event hub**: one stream. Kafka calls it a topic.
- **Partition**: a separate ordered lane in the stream. Order is kept only inside a partition.
- **Partition key**: events with the same key go to the same partition. Use the machine ID, and each machine's readings stay in order.
- **Consumer group**: one reader's own view and position. Two applications use two groups and do not disturb each other.
- **Capture**: automatically writes the stream to the lake as Avro files.

```flow
{"title":"Machine telemetry on Azure","nodes":[{"id":"m","label":"Coffee machines","col":0,"row":1,"detail":"3,000 devices sending JSON. The partition key is `machine_id`."},{"id":"eh","label":"Event Hubs","col":1,"row":1,"detail":"Holds events for the retention time. A slow reader does not slow the producers."},{"id":"cap","label":"Capture to ADLS","col":2,"row":0,"detail":"Raw Avro files, written by size or time, whichever comes first. Useful for replays long after retention ends."},{"id":"asa","label":"Stream Analytics","col":2,"row":1,"detail":"A SQL query that never ends. It reads through its **own consumer group**."},{"id":"spk","label":"Databricks stream","col":2,"row":2,"detail":"Reads the same events through the Kafka protocol to build Delta tables. It uses a different consumer position."},{"id":"sql","label":"Azure SQL: alerts","col":3,"row":1,"detail":"Receives one row per machine per minute, only for hot machines."},{"id":"app","label":"Support team app","col":4,"row":1,"detail":"Shows which cafe to call."}],"edges":[["m","eh","events"],["eh","cap","automatic"],["eh","asa","group: asa"],["eh","spk","group: spark"],["asa","sql","results"],["sql","app","read"]]}
```

Limits that shape a design:

| | Basic | Standard | Premium |
| --- | --- | --- | --- |
| Largest event | 256 KB | 1 MB | 1 MB |
| Longest retention | 1 day | 7 days | 90 days |
| Partitions per event hub | 32 | 32 | 100 |
| Consumer groups per event hub | 1 | 20 | 100 |
| Kafka protocol, Capture | No | Yes | Yes |
| Capacity unit | Throughput unit | Throughput unit | Processing unit |

One **throughput unit** (TU) allows 1 MB or 1,000 events per second in, whichever is reached first, and 2 MB per second out. BrewBox sends 600 events per second of about 300 bytes. One TU covers it on a quiet day. **Auto-inflate** raises the number of units under load, but does not lower it again.

Choose partitions with care. In Basic and Standard you cannot change the number later. More partitions allow more parallel readers. Too few becomes a wall.

## Create the hub

```bash
az eventhubs namespace create \
  --name evhns-brewbox-dev --resource-group rg-brewbox-dev \
  --location westeurope --sku Standard \
  --enable-auto-inflate true --maximum-throughput-units 5 \
  --disable-local-auth true

az eventhubs eventhub create \
  --name telemetry --namespace-name evhns-brewbox-dev \
  --resource-group rg-brewbox-dev \
  --partition-count 8 \
  --cleanup-policy Delete --retention-time-in-hours 72

for g in asa spark; do
  az eventhubs eventhub consumer-group create \
    --name $g --eventhub-name telemetry \
    --namespace-name evhns-brewbox-dev --resource-group rg-brewbox-dev
done
```

`--disable-local-auth true` turns off shared keys, so callers must use Entra ID. Senders need the role **Azure Event Hubs Data Sender**, readers **Azure Event Hubs Data Receiver**.

A small Python producer. It needs `azure-eventhub` and `azure-identity`:

```python
import json
from datetime import datetime, timezone
from azure.eventhub import EventData, EventHubProducerClient
from azure.identity import DefaultAzureCredential

producer = EventHubProducerClient(
    fully_qualified_namespace="evhns-brewbox-dev.servicebus.windows.net",
    eventhub_name="telemetry",
    credential=DefaultAzureCredential(),
)

reading = {
    "machine_id": "m-0042",
    "event_time": datetime.now(timezone.utc).isoformat(),
    "temp_c": 96.4,
}

with producer:
    batch = producer.create_batch(partition_key=reading["machine_id"])
    batch.add(EventData(json.dumps(reading)))
    producer.send_batch(batch)
```

Existing Kafka programs also work. Point them at `evhns-brewbox-dev.servicebus.windows.net:9093` with `SASL_SSL`. Not every Kafka feature is equal: Kafka transactions and Kafka Streams are in preview, and only in the Premium and Dedicated tiers.

## Stream Analytics: a query that never ends

A **job** has inputs, a query and outputs. The query is SQL with time added.

```sql
SELECT
    t.machine_id,
    System.Timestamp()   AS window_end,
    AVG(t.temp_c)        AS avg_temp,
    MAX(t.temp_c)        AS max_temp,
    COUNT(*)             AS readings
INTO hot_machines
FROM telemetry AS t TIMESTAMP BY t.event_time
GROUP BY t.machine_id, TumblingWindow(minute, 1)
HAVING AVG(t.temp_c) > 98
```

Example output (your values will differ):

```text
machine_id | window_end           | avg_temp | max_temp | readings
m-0042     | 2026-12-01T09:15:00Z | 98.7     | 99.2     | 12
```

`TIMESTAMP BY` uses the time in the event. Without it the job uses arrival time, and readings delayed by a bad connection land in the wrong minute.

The window types:

- **Tumbling**: fixed blocks that do not overlap. "Every minute."
- **Hopping**: overlapping blocks. "The last 5 minutes, updated each minute."
- **Sliding**: output when the content changes. "Whenever 3 errors occur within 10 minutes."
- **Session**: groups of activity separated by a quiet gap.
- **Snapshot**: events with exactly the same timestamp.

Tumbling windows include their end time and exclude their start. An event at exactly 09:15:00 belongs to the window ending at 09:15.

You can join with **reference data**, a small table from Blob storage or SQL, for example to turn a machine ID into a cafe name:

```sql
SELECT t.machine_id, c.cafe_name, c.phone, System.Timestamp() AS window_end, AVG(t.temp_c) AS avg_temp
INTO hot_machines
FROM telemetry AS t TIMESTAMP BY t.event_time
JOIN cafes AS c ON t.machine_id = c.machine_id
GROUP BY t.machine_id, c.cafe_name, c.phone, TumblingWindow(minute, 1)
HAVING AVG(t.temp_c) > 98
```

## Late events

A machine loses Wi-Fi for two minutes, then sends everything at once. How long should the job wait? Two settings answer that:

- **Out-of-order tolerance**: how much disorder to sort out.
- **Late arrival tolerance**: how far event time may lag behind arrival time.

Events beyond the tolerance are dropped or have their time adjusted, as you choose. A larger tolerance means more complete results that come later. Also, an event more than 5 minutes in the **future** is dropped, and you cannot change that. Devices with a wrong clock vanish silently.

```steps
{"title":"Two readings, one late","steps":[{"title":"09:14:50","text":"The reading arrives at 09:14:51. Normal. It counts in the window ending 09:15."},{"title":"09:14:55, delayed","text":"This reading arrives at 09:16:40, 105 seconds late."},{"title":"Tolerance of 5 seconds","text":"It is too late. With **Adjust**, its time is moved and it may count in a later minute. With **Drop**, it is gone."},{"title":"Tolerance of 2 minutes","text":"It counts in the right minute. The price: results can appear up to about two minutes later, mainly when events are sparse."}]}
```

## Which engine for the stream?

| | Stream Analytics | Databricks or Fabric Spark | Fabric Eventstream and Eventhouse |
| --- | --- | --- | --- |
| Language | SQL | Python, SQL, Scala | No code, KQL, SQL operators |
| Good at | Simple filters, windows, alerts | Complex logic, joins, Delta tables | Real-time dashboards and exploring events |
| You run | Streaming units | Clusters or serverless | A Fabric capacity |

**Status.** Stream Analytics is supported, and Microsoft's architecture guide still suggests it for low-complexity real-time work. But Microsoft's newer real-time features are in Fabric. The **Power BI output** of Stream Analytics ends on 31 October 2027: from then, new jobs cannot use it and running jobs with it are stopped. For a new live dashboard, look at Fabric Real-Time Intelligence first.

Reading the same hub in Databricks (Runtime 16.1 or later) with a Unity Catalog service credential:

```python
stream = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "evhns-brewbox-dev.servicebus.windows.net:9093")
    .option("subscribe", "telemetry")
    .option("databricks.serviceCredential", "cred_eventhubs")
    .option("startingOffsets", "earliest")
    .load())
```

## In production

- **Duplicates happen.** Stream Analytics processes each event exactly once, but delivers to most outputs **at least once**. After a restart the same minute may be written again. Make the output safe to repeat: a unique key on `(machine_id, window_end)`. With the documented settings, exactly-once delivery is possible for outputs such as Cosmos DB and Azure SQL.
- **Watch two metrics**: SU % utilization (memory) and watermark delay. Act when memory stays above 80%, because a job that runs out of memory fails.
- **Make the job parallel.** Keep the input partitioned by the same key as the `GROUP BY`, so partitions can be processed separately.
- **Restart from "last stopped"**, not "now", or you lose the events that came in between. This works only while they are still within the retention time.
- **Retention is your repair time.** With 24 hours of retention, a failure on Friday evening has lost data by Sunday. Use longer retention or Capture.
- **What is billed**: throughput units, events and Capture in Event Hubs, and streaming units while the job runs. A job with no input is still billed. See the [pricing page](https://azure.microsoft.com/pricing/details/stream-analytics/).

## Common mistakes

- **Sharing a consumer group.** Symptom: readers disconnect each other or errors mention too many receivers. Fix: one group per application.
- **No partition key.** Symptom: one machine's events arrive out of order. Fix: send with the machine ID as key.
- **A hot key.** Symptom: one partition is throttled while others are idle. Fix: choose a key with many evenly used values.
- **Forgetting TIMESTAMP BY.** Symptom: spikes in the results after each network outage. Fix: use event time and a late arrival tolerance.
- **Starting with "now" after a crash.** Symptom: a hole in the output. Fix: start from the last output time.

## Practice

```exercise
{"task":"Write a Stream Analytics query that returns machines which sent **no more than 3 readings** in a 1-minute window (12 are expected), so that unstable connections can be found. Then explain why it cannot find a machine that is completely silent.","hint":"HAVING COUNT(*) <= 3. What does GROUP BY produce for a key with no events?","solution":"SELECT machine_id, System.Timestamp() AS window_end, COUNT(*) AS readings\nINTO weak_connection\nFROM telemetry TIMESTAMP BY event_time\nGROUP BY machine_id, TumblingWindow(minute, 1)\nHAVING COUNT(*) <= 3\n\n-- A silent machine produces no events, so there is no group for it and no row.\n-- To find it, compare a list of all machines with those seen lately,\n-- for example a scheduled SQL query: last_seen < now minus 10 minutes.","lang":"sql"}
```

```exercise
{"task":"Marketing plans a campaign that will send 4,500 click events per second of 800 bytes each. How many Standard throughput units are needed for ingress? Show the calculation.","hint":"Calculate both limits, events and megabytes, and take the larger.","solution":"By count: 4,500 / 1,000 = 4.5 -> 5 TU\nBy size:  4,500 x 800 bytes = 3.6 MB/s -> 4 TU\n\nThe larger one decides: 5 TU. Add room for peaks, for example auto-inflate up to 8.\nCheck egress too: 5 TU allow 10 MB/s out. Two readers of the full stream need 7.2 MB/s, so it fits.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Where is event order guaranteed in Event Hubs?","options":["Across the whole event hub","Within a partition","Within a consumer group"],"answer":1,"why":"Each partition is its own ordered log. A partition key keeps related events in one."},{"q":"Two applications must each read all events. What do you do?","options":["Create two event hubs","Give each its own consumer group","Double the partitions"],"answer":1,"why":"Each group has its own position. Copying the stream would double the work of the producers."},{"q":"What does TIMESTAMP BY do?","options":["Uses the time inside the event for windows","Adds the current time to the output","Sorts the output table"],"answer":0,"why":"Without it, arrival time is used and delayed events are put in the wrong window."},{"q":"Stream Analytics restarted and one minute was written twice to Blob storage. Why?","options":["The query is wrong","Event Hubs lost its position","The window is too small","Most outputs get at-least-once delivery"],"answer":3,"why":"Processing is exactly once, but writing to most outputs is not transactional. Remove duplicates by key and window end."},{"q":"A new project needs a live Power BI dashboard on events. What fits Microsoft's current direction?","options":["The Stream Analytics Power BI output","Synapse Data Explorer","Fabric Real-Time Intelligence"],"answer":2,"why":"The Power BI output stops on 31 October 2027, and Synapse Data Explorer is already retired."}]
```

```cards
[{"q":"Throughput unit, ingress","a":"1 MB per second or 1,000 events per second, whichever comes first."},{"q":"Consumer group","a":"An independent view and reading position for one application."},{"q":"Capture","a":"Automatic writing of the stream to Blob storage or ADLS, in Avro."},{"q":"Tumbling versus hopping window","a":"Tumbling windows do not overlap. Hopping windows do."},{"q":"Late arrival tolerance","a":"How far event time may lag behind arrival before the event is dropped or adjusted."},{"q":"Event Hubs Kafka port","a":"9093, with SASL_SSL."},{"q":"Exactly-once processing versus delivery","a":"The result is computed once, but may be written more than once to many outputs."}]
```

## Sources

- [Event Hubs quotas and limits](https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-quotas)
- [Event Hubs and Apache Kafka](https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview)
- [Time handling in Stream Analytics](https://learn.microsoft.com/en-us/azure/stream-analytics/stream-analytics-time-handling)
- [Event delivery guarantees](https://learn.microsoft.com/en-us/stream-analytics-query/event-delivery-guarantees-azure-stream-analytics)
- [Power BI output and its end date](https://learn.microsoft.com/en-us/azure/stream-analytics/power-bi-output)
- [Choose a stream processing technology](https://learn.microsoft.com/en-us/azure/architecture/data-guide/technology-choices/stream-processing)
