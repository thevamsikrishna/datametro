---
title: Design: clickstream at a million events a second
level: advanced
minutes: 50
summary: Design ingestion and storage for a million events a second, find the limits that break first, and keep file counts and cost under control.
---

## The problem

StreamBox is a video service. Every play, pause, scroll and advert view sends an event. During a big match it reaches one million events a second. The current design has each web server write a file per minute into object storage. On match day the listing of files takes longer than processing them, the job never finishes, and nobody can say how many people saw the adverts that sponsors paid for.

At this scale, details that are normally invisible become the design: record count limits, file sizes, key choice, and the cost of each extra byte.

## Requirements and questions to ask

- **Is one million the average or the peak?** The peak, for about 3 hours. The daily average is 400,000 a second.
- **Which events may be lost?** Scroll events may lose 0.1%. Advert views are billed, so they may not be lost or counted twice.
- **How fresh?** Product analysts: 10 minutes. Trending videos: 1 minute.
- **How long?** 13 months of detail, to compare with the same match last year.
- **Personal data?** Yes: device ids and IP addresses. Consent differs by country.
- **Can we send less?** Always ask. Sampling scroll events at 10% may halve the platform.

Out of scope: choosing which video to recommend.

## Estimation

| Quantity | Arithmetic | Result |
| --- | --- | --- |
| Peak bytes | 1,000,000 x 1 KB | 1 GB/s of JSON |
| Events a day | 400,000 x 86,400 | 34.56 billion |
| Raw bytes a day | 34.56 billion x 1 KB | 34.56 TB |
| On the wire | batches compress 4 to 1 (measured on a sample) | 250 MB/s peak, 100 MB/s average |
| Kafka disk, 3 days, 3 copies | 100 MB/s x 86,400 x 3 x 3 | 77.8 TB |
| Lake a day | 34.56 TB at 10 to 1 as Parquet | 3.46 TB |
| Lake, 13 months | 3.456 TB x 395 days | 1,365 TB, or 1.4 PB |

**File count** is the number that beginners forget. 3.456 TB in 256 MB files is 13,500 files a day, which is healthy. But suppose 200 writers each commit every 5 minutes into 50 event-type folders. That is 200 x 288 x 50 = 2.88 million files a day, about 1.2 MB each. This is what broke the old design.

**Compression** is the cheapest improvement you have. Sending compressed batches, not single events, reduces network, broker disk and cross-zone traffic by four at once.

## The architecture

```flow
{"title":"StreamBox clickstream","nodes":[{"id":"sdk","label":"App SDK","col":0,"row":0,"detail":"Creates `event_id` and `event_time` on the device, collects events for 5 seconds or 50 events, compresses, and sends one request. Keeps up to 1,000 events when offline. 1M events a second become about 20,000-50,000 requests."},{"id":"edge","label":"Collector service","col":1,"row":0,"detail":"Stateless servers behind a load balancer in 3 zones. Checks size, schema id and consent, drops the last part of the IP address, adds `received_at`. Answers only after the stream confirms. No business logic here, so it rarely changes."},{"id":"k","label":"Stream, 200 partitions","col":2,"row":0,"detail":"Avro or Protobuf, compressed batches. Key = `device_id`. Separate topics: `ad-events` (3 copies, all in-sync copies must confirm) and `ui-events` (cheaper settings). 3 days kept, about 78 TB of disk."},{"id":"lake","label":"Lake writer","col":3,"row":0,"detail":"Streaming job that commits to an Iceberg table every 5 minutes. It shuffles by partition before writing, so each folder gets few, large files. Offsets are saved with each commit, so a restart does not write twice."},{"id":"silver","label":"Clean events","col":4,"row":0,"detail":"Hourly: removes duplicate `event_id`, builds sessions, joins video details. Partitioned by hour, clustered by event type. Late events up to 3 days old are merged in."},{"id":"use","label":"Analysts and billing","col":5,"row":0,"detail":"Analysts read summaries first: 34.56 billion rows become some millions per day. Advert billing reads only the clean `ad-events` table, after a daily reconciliation with the collector's own counts."},{"id":"hot","label":"Trending processor","col":3,"row":1,"detail":"Counts plays per video per minute. Works in two stages: partial counts per task, then a final sum. A single hot video would otherwise land on one task. May use a 10% sample."},{"id":"dlq","label":"Rejected events","col":1,"row":1,"detail":"Events that fail the schema, with the reason and app version. An alert fires above 0.5%. A new app release with a broken event shows up here within minutes."}],"edges":[["sdk","edge","HTTPS batches"],["edge","k","250 MB/s peak"],["k","lake","consumer group 1"],["lake","silver","hourly"],["silver","use","SQL"],["k","hot","consumer group 2"],["edge","dlq","bad schema"]]}
```

### How many partitions?

Take the larger of two needs. Producer side: 250 MB/s at a safe 5 MB/s per partition is 50. Consumer side: if one task handles 10,000 events a second, 1,000,000 needs 100 tasks, and a partition is read by one consumer in a group. Double it for growth and catch-up: 200. Both speeds must come from your own load test. Changing the count later changes which key goes to which partition, so choose with room.

## Main choices

| Choice | Alternative | Reason |
| --- | --- | --- |
| Own collector in front of the stream | Apps write to the stream directly | Hides credentials, checks consent, and lets you change streams without an app release |
| At-least-once, then remove duplicates | Exactly-once from phone to table | A phone on a bad network will resend. No broker setting can fix that. A stable `event_id` can |
| Two topics by importance | One topic | Advert events need stronger and more expensive settings than scrolls |
| Key by `device_id` | Key by `video_id` | During a match, one video would overload one partition |
| 5-minute commits | 10-second commits | 30 times fewer commits and files. The need is 10 minutes |
| Binary format with a schema registry | JSON | Smaller and checked. JSON is easier at the start and costs you every day after |

## Failure cases

- **The stream is unreachable for 5 minutes at peak.** Collectors hold a small buffer, then answer "try later". The SDK waits with random delays before retrying. Without randomness, a million phones return in the same second.
- **The lake writer stops for 2 hours.** The stream holds 3 days. The backlog at average speed is 100 MB/s x 7,200 = 720 GB. With 250 MB/s of write capacity the spare speed is 150 MB/s, so it catches up in 80 minutes.
- **A zone fails.** Three copies in three zones, with writes confirmed by at least two. Remaining brokers must carry the load, so run them at 60% or less in normal times.
- **An app bug sends every event 20 times.** Limit events per device in the collector, and be able to block one app version by configuration.
- **A partition gets hot.** A test robot sends millions of events with one device id. Watch the largest partition against the median, not only the average.
- **A user asks for deletion.** Events are stored under a pseudonymous id. See [Security and privacy](#/13-operations-governance/05-security-privacy).

## The same design in each environment

| Part | AWS | Azure | Google Cloud | On-prem |
| --- | --- | --- | --- | --- |
| Collector | Load balancer with ECS or EKS | Front Door with AKS | Load balancer with Cloud Run or GKE | NGINX and Kubernetes |
| Stream | MSK, or Kinesis | Event Hubs Dedicated | Pub/Sub | Kafka on many brokers |
| Limit to check | Provisioned shard: 1 MB/s or 1,000 records/s | Standard stops at 40 units, about 40 MB/s in | Publish quota differs by region size | Disk, network and people |
| Lake writer | Firehose or Flink to Iceberg | Databricks or Fabric Eventstream | Dataflow | Flink or Spark |
| Tables | Iceberg on S3 | Delta on ADLS or OneLake | BigQuery or Iceberg | Iceberg on MinIO or HDFS |

Look at the limits row in detail, because it decides the product:

- **Kinesis.** One event per record needs 1,000 shards at peak because of the record limit. Packing many events in one record removes that problem. Then 250 MB/s needs about 250 shards. On-demand mode scales to 10 GB/s of writes in three large regions, and to 200 MB/s by default elsewhere, which is **below** this peak.
- **Event Hubs.** Microsoft gives roughly 100 to 200 MB/s of ingress for each Dedicated capacity unit, so plan for 2 to 3 plus headroom and test it.
- **Pub/Sub.** Large regions have a default publish quota of about 4 GB/s, but small regions only about 200 MB/s.
- **BigQuery Storage Write API.** 3 GB/s in the US and EU multi-regions, but 300 MB/s in other regions. Uncompressed rows at 1 GB/s would exceed the second figure. Ask for more quota weeks before the match.

## In production

Load test with 1.5 times the expected peak, using real event sizes and real key distribution. Artificial data with perfectly even keys hides the hot partition you will meet in the final.

**Reconcile.** Each collector counts what it accepted, per minute and event type. Compare with rows in the table after late data has settled. For billing, "accepted 41,200,112, stored 41,200,112" is the evidence that a sponsor will ask for.

Set object storage lifecycle rules: detail in standard storage for 60 days, then a colder class, with summaries kept warm. At 1.4 PB, this choice is worth more than any code tuning.

Object stores also have request limits. S3 supports at least 3,500 writes a second per partitioned prefix, and grows gradually. Large files avoid the topic completely.

Finally, put an owner on every event type. After a year, a third of the events may have no reader. Removing them is the best optimisation available.

## Common mistakes

- **Sizing only by bytes.** Symptom: throttling at a quarter of the planned MB/s. Fix: check records per second also, and pack events together.
- **Millions of small files.** Symptom: queries spend minutes planning. Fix: shuffle before writing, commit less often, and compact.
- **A hot key.** Symptom: one partition is hours behind, the others are idle. Fix: key by something with many even values, or count in two stages.
- **Trusting device clocks.** Symptom: events dated 1970 or next year create strange partitions. Fix: keep both `event_time` and `received_at`, and limit the allowed range.
- **No duplicate handling.** Symptom: advert counts are higher than the sponsor's. Fix: create `event_id` on the device and remove duplicates over several days.

## Practice

```exercise
{"task":"The lake writer has 200 tasks and commits every 5 minutes. Data is partitioned by hour and by country (40 countries). Average lake output is 3.456 TB a day. Calculate files a day if every task writes to every country, and the average file size. Then propose a fix and recalculate.","hint":"288 commits a day. For the fix, think about sending all rows of a country to a small number of tasks.","solution":"Before: 200 x 288 x 40 = 2,304,000 files a day, average 3.456 TB / 2.304M = 1.5 MB.\nFix: shuffle by country (large countries split over several tasks) so each commit writes about 60 files: 40 countries, with extra files for the big ones.\nAfter: 60 x 288 = 17,280 files a day, average 200 MB.\nThe cost is a network shuffle in the writer. Another option is to drop country from the partitioning and cluster by it instead.","lang":"text"}
```

```exercise
{"task":"One video gets 300,000 plays a second. Describe a two-stage count that gives plays per minute per video without a hot task, and write it in Spark SQL.","hint":"Add a random number from 0 to 99 to the key, count, then sum without it.","solution":"SELECT video_id, minute, SUM(partial) AS plays\nFROM (\n  SELECT video_id, minute, salt, COUNT(*) AS partial\n  FROM (\n    SELECT video_id, date_trunc('MINUTE', event_time) AS minute,\n           CAST(rand() * 100 AS INT) AS salt\n    FROM plays\n  )\n  GROUP BY video_id, minute, salt\n)\nGROUP BY video_id, minute;\n-- Stage 1 spreads one video over 100 groups. Stage 2 receives at most 100 small rows per video and minute.\n-- Spark already does partial counts before a shuffle for simple COUNT; salting matters most for stateful streams and for operations that cannot be combined early.","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"Why pack many events into one stream record?","options":["To get exactly-once delivery","To avoid the records-per-second limit and compress better","To keep events in order across devices","To make queries faster"],"answer":1,"why":"With 1 KB events, the record limit is reached as soon as the byte limit or sooner. Packing removes it, and larger batches compress better. It does not give any delivery guarantee."},{"q":"The table gets 2.9 million files a day of about 1.2 MB. What is the best first fix?","options":["Buy a bigger query cluster","Keep data for fewer months","Shuffle rows by partition before writing","Use CSV"],"answer":2,"why":"Each task writes to every folder. Sending the rows of a folder to few tasks creates few large files. A bigger cluster still has to open every file."},{"q":"Why is device_id a better key than video_id here?","options":["During a match, one video gets most of the traffic","device_id is shorter","video_id can be NULL","Consumers need all events of a device"],"answer":0,"why":"Popular videos create a hot partition. There are millions of devices with similar rates, so the load is even."},{"q":"A phone resends a batch after a timeout, although the first one arrived. What removes the duplicate?","options":["Kafka transactions","A longer timeout","More partitions","The event_id created on the device"],"answer":3,"why":"Broker features only cover what happens after the broker receives data. The phone's second request is a new message for it. Only an id made at the origin shows that they are the same."},{"q":"Default Kinesis on-demand write scaling is 200 MB/s in many regions. Your peak is 250 MB/s. What do you do?","options":["Nothing, on-demand is unlimited","Request a higher quota early and test it","Reduce retention","Add consumers"],"answer":1,"why":"On-demand still has a ceiling by region. Finding this on match day is too late. Retention and consumers do not affect write limits."},{"q":"Why do two topics with different settings make sense?","options":["Topics can hold only one schema","It doubles throughput","Advert events need stronger guarantees than scroll events","Consumers cannot filter"],"answer":2,"why":"You pay for durability where money depends on it. Using the strongest settings for every scroll wastes capacity."}]
```

```cards
[{"q":"1 million events a second of 1 KB, in GB/s","a":"1 GB/s before compression"},{"q":"400,000 events a second, per day","a":"34.56 billion"},{"q":"Two inputs for a partition count","a":"Write speed per partition and events per second one consumer task can handle; take the larger need, then add room"},{"q":"What makes too many small files?","a":"Many writers, frequent commits, and many partition folders multiplied together"},{"q":"What is salting?","a":"Adding a random part to a key so one hot key is spread over many tasks"},{"q":"Why random delay before a retry?","a":"So a million clients do not all come back in the same second"},{"q":"What does reconciliation compare?","a":"Events accepted at the entrance with rows stored at the end"},{"q":"Cheapest way to reduce everything by about four","a":"Send compressed batches instead of single JSON events"}]
```

## Sources

- [Kinesis Data Streams quotas and limits](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html)
- [Event Hubs Dedicated overview](https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-dedicated-overview)
- [Pub/Sub quotas](https://docs.cloud.google.com/pubsub/quotas)
- [BigQuery quotas and limits](https://docs.cloud.google.com/bigquery/quotas)
- [S3 performance design patterns](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)
- [Kafka design](https://kafka.apache.org/43/design/design/)
