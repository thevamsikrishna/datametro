---
title: Design: a real-time dashboard
level: advanced
minutes: 40
summary: Design a live operations dashboard, size both the write and the read side, and handle late, repeated and missing events.
---

## The problem

QuickDrop delivers food in 200 cities. When rain hits a city, drivers disappear and orders pile up. City managers find out from angry calls, about 40 minutes late, because their dashboard is built from an hourly job.

They ask for "real time". Your first job is to discover what that means. If a manager reacts by raising driver pay, and drivers need 10 minutes to respond, then a number 10 seconds old and a number 1 second old lead to the same decision.

## Requirements and questions to ask

- **What action follows?** Raise driver pay, or pause new restaurants in one city.
- **How fresh?** Agreed: 95% of events visible within 15 seconds. "Real time" is now a number that can be tested.
- **How exact?** Live numbers may be 1% off. Money reports use the nightly batch and must be exact.
- **What is on the screen?** Six tiles per city: open orders, average wait, late orders, active drivers, cancellations, and a 60-minute trend.
- **How many viewers?** Up to 3,000 at once, refreshing every 10 seconds.
- **How long is history needed here?** Seven days, to compare with last week.

Out of scope: changing driver pay automatically. A person decides.

## Estimation

**Write side.** 2 million orders a day with 8 status events each is 16 million events a day.

- Average: 16,000,000 / 86,400 = 185 events a second.
- Dinner peak, 5 times: 926 a second. At 700 bytes that is 0.65 MB/s.

This is tiny. One small Kafka broker set or one Kinesis shard could nearly carry it.

**Read side.** 3,000 viewers / 10 seconds x 6 tiles = 1,800 queries a second. That is twice the peak event rate, and each query reads many rows. The reads are the hard part, not the stream.

But there are only 200 cities. If results are shared, there are just 200 x 6 / 10 = 120 different queries a second. A cache reduces the work 15 times.

**Stored size.** One row per city, minute and status: 200 x 1,440 x 8 = 2.3 million rows a day, or 16 million for seven days. Any analytics store can hold that.

The estimate changed the design: do not spend your effort on a huge stream processor. Spend it on pre-computing and on caching.

## The architecture

```flow
{"title":"QuickDrop live operations","nodes":[{"id":"app","label":"Order service","col":0,"row":0,"detail":"Writes the status to its own database and an outbox row in the same transaction. A relay publishes the outbox to the stream. Without this, a crash between the two writes loses or invents an event."},{"id":"k","label":"Stream: order-events","col":1,"row":0,"detail":"Key = `order_id`, so events of one order stay in sequence. 12 partitions: far more than 0.65 MB/s needs, but it leaves room to add consumers. 7 days of retention, so counts can be rebuilt."},{"id":"proc","label":"Stream processor","col":2,"row":0,"detail":"Removes duplicates by `event_id`, keeps the last status of each open order, and counts per city and minute using **event time**. Waits 2 minutes for late events. State is checkpointed every 30 seconds."},{"id":"store","label":"Live analytics store","col":3,"row":0,"detail":"Key: city + minute + status. Writes are upserts, so a restart that repeats a minute overwrites it and does not add to it. 2.3M rows a day, 7 days kept."},{"id":"api","label":"API with 5 s cache","col":4,"row":0,"detail":"Turns 1,800 requests a second into about 120-240 store queries. Checks that the manager may see this city. Returns `data_as_of` with every answer."},{"id":"ui","label":"Dashboard","col":5,"row":0,"detail":"Refreshes every 10 seconds. If `data_as_of` is older than 60 seconds, tiles turn grey with the text 'delayed since 19:42'. A frozen number that looks live is the worst failure here."},{"id":"lake","label":"Lake + nightly batch","col":2,"row":1,"detail":"The same events are saved to the lake. A nightly job produces exact numbers for finance and compares them with the live counts. A difference above 1% opens a ticket."},{"id":"mon","label":"End-to-end probe","col":4,"row":1,"detail":"A test order for a fake city is sent every minute. The probe measures how long until it appears in the API. This is the only check that covers every box."}],"edges":[["app","k","outbox relay"],["k","proc","read"],["proc","store","upsert each few s"],["store","api","query"],["api","ui","JSON"],["k","lake","archive"],["mon","api","measures freshness"]]}
```

## Late events: a small experiment

A driver's phone loses signal and sends its "delivered" event nine minutes late. Which minute should count it? The **event time**, when it happened. But the processor must decide how long to wait before a minute is final. This Python program shows the trade.

```python
from collections import defaultdict
# (event minute, arrival minute) for "delivered" events in one city
events = [(0,0),(0,1),(1,1),(1,2),(0,4),(2,3),(1,9),(3,3)]
def run(allowed_lateness):
    counts, watermark, late = defaultdict(int), 0, 0
    for event_min, arrival in sorted(events, key=lambda e: e[1]):
        if event_min + 1 + allowed_lateness <= watermark: late += 1   # window already closed
        else: counts[event_min] += 1
        watermark = max(watermark, event_min)
    return dict(sorted(counts.items())), late
for wait in (0, 2): print(f"wait {wait} min:", *run(wait))
```

```output
wait 0 min: {0: 2, 1: 2, 2: 1, 3: 1} 2
wait 2 min: {0: 2, 1: 3, 2: 1, 3: 1} 1
```

Waiting longer rescued one event, and one is still dropped. No waiting time catches everything. So the live view shows early results and corrects them for two minutes. The nightly batch, which waits for all of it, gives the exact answer. Send dropped events to a side output and count them. A sudden rise is often the first sign of a phone or network problem.

## Main choices

| Choice | Alternative | Why this one, and when to change |
| --- | --- | --- |
| Pre-compute per city and minute | Query raw events on each refresh | 1,800 queries a second over raw data is expensive. If managers want free filters, use an OLAP store on raw events |
| Page asks every 10 seconds | Push over WebSocket | Asking is simple and easy to cache. Push is worth it below about 2 seconds of freshness |
| Flink or similar | Spark micro-batch | Both meet 15 seconds. Use what the team already runs. For under 1 second, prefer per-event processing |
| Upsert by key | Add 1 to a counter | A replay adds twice to a counter. An upsert of the full minute gives the same result |
| Live store separate from the warehouse | Warehouse only | Many small, fast queries around the clock. If your warehouse meets the target in a load test, skip the extra store |

## Failure cases

- **The processor restarts.** It loads the last checkpoint and reads again from the saved offsets. Upserts make the repeated minutes harmless. Users see up to about a minute of delay, marked in grey.
- **The stream is empty.** Is there no rain and no orders, or is the producer broken? The probe event tells the difference.
- **One city has ten times the traffic.** The key is `order_id`, so events spread evenly. If the key were `city`, one partition would carry the biggest city alone.
- **The store is down.** The API serves the last cached answer with its time. The stream keeps the events, and the processor catches up afterwards.
- **Bad deployment gives wrong counts.** Start the new version as a second consumer group writing to a second table, compare, then switch the API.
- **Clock errors on phones.** An event dated tomorrow would push the watermark forward and make all others "late". Reject or correct event times that are far in the future.

## The same design in each environment

| Part | AWS | Azure | Google Cloud | On-prem |
| --- | --- | --- | --- | --- |
| Stream | Kinesis or MSK | Event Hubs | Pub/Sub | Kafka |
| Processor | Managed Service for Apache Flink | Fabric Eventstream, Databricks, or Stream Analytics | Dataflow | Flink on Kubernetes |
| Live store | DynamoDB for fixed tiles, or Redshift | Fabric Eventhouse or Azure Data Explorer | Bigtable for fixed tiles, or BigQuery | Pinot, Druid or ClickHouse |
| Cache and API | ElastiCache, API Gateway | Azure Managed Redis, API Management | Memorystore, Cloud Run | Redis, your own service |
| Archive | Firehose to S3 | Event Hubs Capture to ADLS | Pub/Sub to Cloud Storage | Kafka Connect to MinIO |

Two services to avoid in new designs: Kinesis Data Analytics **for SQL** was discontinued in January 2026, and Microsoft is retiring the Power BI output of Stream Analytics.

## In production

Measure **end-to-end freshness**, from event time to visible on screen, at the 95th percentile. Consumer lag alone is not enough: lag can be zero while the producer is broken.

Someone must be on call at dinner time, not only in office hours. If the business will not pay for that, a 5-minute micro-batch with office-hours support is the honest design.

Write down what the live number means. "Open orders" on this screen will never match finance exactly. Print "live, approximate" on the page, or you will spend hours explaining 0.4%.

## Common mistakes

- **Accepting "real time" without a number.** Symptom: endless arguments about delay after launch. Fix: agree on a percentile and seconds, then measure it.
- **Counters that only add.** Symptom: totals jump after every restart. Fix: write the full value for a key, and remove duplicates by event id.
- **Processing time instead of event time.** Symptom: a false spike after a network problem ends. Fix: window by event time with a watermark.
- **Every browser queries the store.** Symptom: the dashboard slows down exactly when many people open it. Fix: a short shared cache.
- **Stale numbers that look live.** Symptom: managers act on a frozen screen. Fix: show `data_as_of` and change the look when it is old.

## Practice

```exercise
{"task":"QuickDrop grows to 30 million orders a day and 20,000 viewers. Recalculate peak events per second, MB/s, uncached queries per second, and cached queries per second for 500 cities. Which part of the design changes first?","hint":"Use the same factors: 8 events an order, peak 5, 700 bytes, 6 tiles, 10 seconds.","solution":"Events a day: 30M x 8 = 240M\nAverage: 240M / 86,400 = 2,778 a second. Peak x5 = 13,889 a second\nMB/s: 13,889 x 700 = 9.7 MB/s\nUncached: 20,000 / 10 x 6 = 12,000 queries a second\nCached: 500 x 6 / 10 = 300 a second\nThe stream needs more partitions or about 14 shards, by record count. The API tier needs more servers for 12,000 requests a second. The store only sees 300 a second, because the number of cities and not of viewers drives it. The design stays; the cache is what makes that possible.","lang":"text"}
```

```exercise
{"task":"Write a PostgreSQL upsert that stores the count for one city, minute and status, so that a replay after a restart cannot count twice or replace a newer result with an older one.","hint":"Store the full count, not +1. Add a version, such as the time the count was computed.","solution":"INSERT INTO live_counts (city_id, minute, status, orders, computed_at)\nVALUES (:city_id, :minute, :status, :orders, :computed_at)\nON CONFLICT (city_id, minute, status) DO UPDATE\nSET orders = EXCLUDED.orders,\n    computed_at = EXCLUDED.computed_at\nWHERE EXCLUDED.computed_at >= live_counts.computed_at;","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"In the QuickDrop numbers, which part is the hardest to scale?","options":["Dashboard queries","Writing events to the stream","Keeping seven days of data","The nightly batch"],"answer":0,"why":"Uncached reads reach 1,800 queries a second, while writes peak at 926 small events. People expect the stream to be the hard part, but the numbers say otherwise."},{"q":"Why does the design key the stream by order_id and not by city?","options":["City names can change","It makes messages smaller","It keeps one order in sequence and spreads the load","Order ids are shorter"],"answer":2,"why":"A big city would overload one partition. With order_id, load is even, and events of one order still stay in order."},{"q":"After a restart, the processor repeats two minutes of events. Totals stay correct. Why?","options":["The stream deletes read events","Each write replaces the full value for its key","Restarts never repeat events","The cache hides it"],"answer":1,"why":"An upsert of the full count is idempotent. Repeats after a restart are normal, so the write must tolerate them."},{"q":"Consumer lag is zero but the dashboard shows no new orders. What finds the cause fastest?","options":["Add partitions","Restart the cache","Wait for the batch","The end-to-end probe, which shows whether test orders arrive"],"answer":3,"why":"Zero lag only means that everything in the stream was read. If the producer is broken, there is nothing to read. The probe covers the whole path."},{"q":"What is the job of the nightly batch in this design?","options":["To replace the stream when it fails","To make the dashboard faster","To give exact numbers and check the live ones","To remove old events"],"answer":2,"why":"It waits for late events, so it can be exact. Comparing the two also catches silent errors in the live path."},{"q":"An event arrives with a timestamp one day in the future. What is the risk?","options":["It moves the watermark forward, so normal events are dropped as late","It fills the disk","It breaks the outbox","None"],"answer":0,"why":"With a watermark based on the highest event time, one bad clock can close all current windows. Reject or cap future times."}]
```

```cards
[{"q":"First question when someone asks for real time","a":"What action follows, and how old may the number be?"},{"q":"What is the outbox pattern?","a":"Write the business row and the event row in one database transaction, then publish the event from that table"},{"q":"Event time or processing time for counts per minute?","a":"Event time, so late arrivals are counted in the minute they happened"},{"q":"Why does a 5-second cache help so much here?","a":"Only 200 cities times 6 tiles are different, whatever the number of viewers"},{"q":"What does an end-to-end probe do?","a":"Sends a test event and measures the time until it is visible"},{"q":"Upsert or increment for live counts?","a":"Upsert the full value; increments count twice after a replay"},{"q":"What must a screen show when data is old?","a":"The data time and a clear visual change"}]
```

## Sources

- [Fabric Real-Time Intelligence](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/overview)
- [Flink: stateful stream processing and checkpoints](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/stateful-stream-processing/)
- [Debezium outbox event router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)
- [Kinesis Data Analytics for SQL discontinuation](https://docs.aws.amazon.com/kinesisanalytics/latest/dev/discontinuation.html)
- [Exactly-once in Dataflow](https://docs.cloud.google.com/dataflow/docs/concepts/exactly-once)
