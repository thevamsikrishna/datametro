---
title: Estimating size, speed and cost
level: intermediate
minutes: 35
summary: Turn a few business facts into events per second, terabytes, node counts and cost drivers, with arithmetic you can defend.
---

## The problem

A product manager says the new app will send "a lot of events". One engineer hears "a lot" and asks for a 50-node cluster. Another plans a single database. Neither has done any arithmetic, so the meeting is a contest of confidence.

An estimate does not need to be exact. It needs to be within about 2 to 3 times of the truth, because that is enough to rule designs out. 6 events a second and 6,000 events a second need different systems. 6,000 and 8,000 do not.

## Requirements and questions to ask

You need only six inputs. Ask for them, or assume them and say so.

- How many users or devices, and how many events does each make in a day?
- How large is one event? Measure a real sample instead of guessing.
- How uneven is the day? The **peak factor** is the busiest second divided by the average second.
- How long must data stay, and in how many copies?
- How many readers are there, and how much does each query read?
- How fast does it grow in a year?

## Numbers worth remembering

| Fact | Use |
| --- | --- |
| A day has 86,400 seconds | For quick work say 100,000; the average comes out about 14% low |
| 1 million events a day is about 12 a second | Many "big" systems are small |
| 1 KB x 1 million = 1 GB | Then 1 KB x 1 billion = 1 TB |
| 1 Gbit/s is 125 MB/s at best | Network links are sold in bits; files are in bytes |
| 1 TB at 100 MB/s takes about 2.8 hours | Tells you if a backfill fits in a night |

Use decimal units (1 GB = 1,000 MB) in your head. Some tools report binary units (1 GiB = 1,024 MiB), a 7% difference at that size, which is smaller than your other errors.

## Worked example

A mobile app sends 500 million events a day. A sample event is 1,000 bytes of JSON. The evening is four times busier than the average. Data is kept for one year as Parquet, and a test on sample files showed 5 to 1 compression against JSON.

```python
import math

def size(events_per_day, event_bytes, peak_factor, compression, retention_days, headroom=1.3):
    avg = events_per_day / 86_400
    peak = avg * peak_factor
    peak_mb = peak * event_bytes / 1e6
    raw_gb = events_per_day * event_bytes / 1e9
    # one shard or throughput unit: 1,000 records/s and 1 MB/s in; the tighter limit wins
    units = math.ceil(max(peak / 1000, peak_mb) * headroom)
    return {
        "avg events/s": round(avg), "peak events/s": round(peak),
        "peak MB/s": round(peak_mb, 1), "raw GB/day": round(raw_gb),
        "ingest units": units,
        "stored TB": round(raw_gb / compression * retention_days / 1000, 1),
    }

for k, v in size(500_000_000, 1_000, 4, 5, 365).items():
    print(f"{k:14} {v:>9,}")
```

```output
avg events/s       5,787
peak events/s     23,148
peak MB/s           23.1
raw GB/day           500
ingest units          31
stored TB           36.5
```

Now read the answer as a designer, not as a calculator:

- **Speed.** 23 MB/s is easy for one small Kafka cluster. A single Kinesis shard accepts 1 MB/s or 1,000 records/s, and an Event Hubs throughput unit has the same ingress limits. So 31 units with 30% headroom. An Event Hubs Standard namespace stops at 40 units, so growth of 30% would already force a different tier. That is worth saying in the meeting.
- **Storage.** 36.5 TB for a year is ordinary for object storage and is not a reason to delete data early.
- **Scale.** Nothing here needs a special architecture. The estimate made the system boring, and boring is good.

```flow
{"title":"The same numbers, placed on the design","nodes":[{"id":"app","label":"Apps: 500M events a day","col":0,"row":0,"detail":"Average 5,787 a second, peak 23,148. The peak sizes this side. Phones that were offline also send bursts, so the headroom is not waste."},{"id":"q","label":"Stream: 31 units","col":1,"row":0,"detail":"23.1 MB/s x 1.3 headroom, rounded up to 31. Keep 3 days: 500 GB x 3 = 1.5 TB of buffer, before replication. This is how long consumers may be broken."},{"id":"lake","label":"Lake: 100 GB a day","col":2,"row":0,"detail":"500 GB of JSON divided by 5 = 100 GB of Parquet a day. 365 days = 36.5 TB. At 256 MB a file, about 390 files a day. If you see 100,000 files, the writer is wrong."},{"id":"job","label":"Daily job: 9 minutes","col":3,"row":0,"detail":"100 GB in 128 MB pieces is about 780 tasks. At 20 seconds each on 30 cores: 780 x 20 / 30 = 520 seconds, about 9 minutes. The 20 seconds must come from a test run."},{"id":"mart","label":"Summary: 2 GB a day","col":4,"row":0,"detail":"Dashboards read this and not the 100 GB. If 200 people each scan 100 GB, you read 20 TB a day. From the summary it is 400 GB."}],"edges":[["app","q","peak 23.1 MB/s"],["q","lake","files every 5 min"],["lake","job","100 GB"],["job","mart","aggregate"]]}
```

## Estimating time

Processing time comes from one formula:

`time = data size / (workers x speed of one worker)`

Scan 10 TB with 100 cores at 200 MB/s each: 10,000,000 MB / 20,000 MB/s = 500 seconds, a little over 8 minutes. The speed per core is the weak point. It depends on format, columns and logic, so measure it on 1% of the data and scale up. Then add time for the shuffle, for the slowest task and for start-up.

For a queue that has fallen behind, use the **catch-up** formula:

`catch-up time = backlog / (processing rate - arrival rate)`

If a consumer stops for one hour at 20 MB/s and can process 25 MB/s, the backlog is 72 GB and the spare speed is only 5 MB/s. Catching up takes 14,400 seconds, which is 4 hours. At 40 MB/s it takes 1 hour. This is why you provision consumers well above the average.

## Estimating cost

Do not memorise prices. They change, and they differ by region. Learn what is **counted**, then put your quantities into the vendor's calculator.

| What you do | What is usually counted | Your quantity in the example |
| --- | --- | --- |
| Keep files | GB per month, plus requests | 36.5 TB after one year |
| Ingest a stream | Units per hour, or bytes, or both | 31 units, or 500 GB a day |
| Run jobs | Compute time x size | 30 cores x 9 minutes a day |
| Query on demand | Bytes scanned | 400 GB or 20 TB a day |
| Move data out | GB leaving a region or the cloud | Copy to a second region: 100 GB a day |

The last two rows are where surprises live. Notice the 50 times difference in the query row: the design decides it, not the discount.

## The same estimate in each environment

| Quantity | AWS | Azure | Google Cloud | On-prem |
| --- | --- | --- | --- | --- |
| 23.1 MB/s in | About 31 Kinesis shards, or on-demand mode | 31 Event Hubs throughput units of 40 | One Pub/Sub topic; check the regional quota | Kafka: size disks and network yourself |
| 36.5 TB kept | S3 | ADLS Gen2 | Cloud Storage or BigQuery | 36.5 x 3 HDFS copies = 109.5 TB of disk, plus free space |
| Daily job | EMR or Glue | Databricks or Fabric Spark | Managed Service for Apache Spark (formerly Dataproc) | YARN or Kubernetes, bought in advance |
| Main risk | Units and scans billed every hour | Tier limit reached | Bytes scanned by loose queries | Capacity you cannot add this week |

## In production

Write estimates into the design document with units and the date, then compare them with real metrics one month after launch. Your guesses improve only if you check them.

Plan for growth on purpose. A system that grows 8% a month grows about 2.5 times in a year (1.08 to the power 12 is 2.52). Ask "which limit do we hit first, and when?" and set an alert at 70% of it.

Estimate the bad day also. A replay, a backfill and a retry storm all use the same capacity as normal traffic. If you must be able to replay 30 days in two days, you need roughly 15 times the daily throughput for that period, plus the live load.

## Common mistakes

- **Designing for the average.** Symptom: throttling each evening while the daily graph looks fine. Fix: multiply by a measured peak factor and add headroom.
- **Mixing bits and bytes.** Symptom: a transfer takes 8 times longer than planned. Fix: write MB/s or Mbit/s every time, never "mb".
- **Counting only one limit.** Symptom: plenty of MB/s left, but tiny messages are rejected. Fix: check records per second and bytes per second, and take the larger need.
- **Forgetting copies.** Symptom: disks fill at a third of the expected size. Fix: multiply by replication, and add old table versions and backups.
- **Fake precision.** Symptom: "we need 37.482 TB" from guessed inputs. Fix: round, and show the range for a low and a high assumption.

## Practice

```exercise
{"task":"A delivery company has 20,000 vehicles. Each sends a 250-byte GPS message every 5 seconds, 24 hours a day. Work out: messages per second, MB/s, messages per day, raw GB per day, and the Kinesis shards needed with 30% headroom. Which limit decides?","hint":"There is no peak factor here because every vehicle sends at a constant rate. Compare records per second with MB per second.","solution":"Messages/s: 20,000 / 5 = 4,000\nMB/s: 4,000 x 250 bytes = 1 MB/s\nPer day: 4,000 x 86,400 = 345.6 million messages\nRaw: 345.6 million x 250 bytes = 86.4 GB\nShards by bytes: 1 x 1.3 = 1.3, so 2\nShards by records: 4 x 1.3 = 5.2, so 6\nThe record limit decides. Packing several readings into one record (aggregation) would bring it close to 2.","lang":"text"}
```

```exercise
{"task":"You must backfill 3 years of data, 120 GB a day. Your cluster processes 2 TB an hour when it does nothing else. The nightly job needs it for 3 hours a day. How many days will the backfill take?","hint":"Find total TB, then usable hours in a day.","solution":"Total: 3 x 365 x 120 GB = 131.4 TB\nHours of work: 131.4 / 2 = 65.7\nUsable hours a day: 24 - 3 = 21\nDays: 65.7 / 21 = 3.1, so plan about 4 days with failures.\nBetter: run it on a separate temporary cluster so the nightly job is never at risk.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"About how many events a second is 10 million events a day?","options":["12","116","1,160","11,600"],"answer":1,"why":"10,000,000 / 86,400 is about 116. The number 1,160 would be 100 million a day. Large daily totals often hide small rates."},{"q":"A stream gets 9,000 records a second at 100 bytes each. One unit takes 1,000 records/s and 1 MB/s. What sizes it?","options":["Bytes: 1 unit","The average of both: 5 units","Records: 9 units before headroom","Neither, streams scale freely"],"answer":2,"why":"Bytes are only 0.9 MB/s, which tempts you to say 1 unit. But 9,000 records/s needs 9 units. The tighter limit always wins."},{"q":"A consumer handles 30 MB/s, data arrives at 25 MB/s, and there is a 90 GB backlog. How long to catch up?","options":["5 hours","50 minutes","1 hour","It never catches up"],"answer":0,"why":"Spare speed is 5 MB/s. 90,000 / 5 = 18,000 seconds = 5 hours. Dividing by 30 gives 50 minutes, but forgets that new data keeps arriving."},{"q":"What is the best source for the speed of one worker?","options":["The vendor's homepage","A colleague's old cluster","The CPU clock speed","A test run on a sample of your own data"],"answer":3,"why":"Speed depends on your format, columns and logic. Only a test with your data includes them."},{"q":"Why is an estimate within 2 to 3 times of the truth useful?","options":["Because cloud bills are rounded","Because most design choices change only at bigger steps","Because managers accept it","It is not useful"],"answer":1,"why":"Going from 6 to 6,000 events a second changes the design. Going from 6,000 to 8,000 does not. The estimate is there to rule options out."},{"q":"200 analysts scan a 100 GB day of data once each. A 2 GB summary would answer them. How much less is read?","options":["2 times","10 times","50 times","200 times"],"answer":2,"why":"20 TB against 400 GB is 50 times. The number of analysts is the same on both sides, so it cancels out."}]
```

```cards
[{"q":"Seconds in a day","a":"86,400, or about 100,000 for quick work"},{"q":"1 KB times 1 billion events","a":"1 TB"},{"q":"What is the peak factor?","a":"The busiest second divided by the average second"},{"q":"Catch-up time formula","a":"Backlog divided by (processing rate minus arrival rate)"},{"q":"Write limits of one Kinesis shard","a":"1 MB/s or 1,000 records/s, whichever is reached first"},{"q":"1 Gbit/s in megabytes per second","a":"125 MB/s at best"},{"q":"What should you learn about cost instead of prices?","a":"What is counted: GB stored, compute time, bytes scanned, units per hour, data moved out"},{"q":"Growth of 8% a month for a year","a":"About 2.5 times"}]
```

## Sources

- [Kinesis Data Streams quotas and limits](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html)
- [Azure Event Hubs quotas and limits](https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-quotas)
- [Pub/Sub quotas and limits](https://docs.cloud.google.com/pubsub/quotas)
- [BigQuery: estimate and control costs](https://docs.cloud.google.com/bigquery/docs/best-practices-costs)
