---
title: Kinesis and MSK
level: advanced
minutes: 45
summary: Choose between Kinesis Data Streams, Data Firehose and MSK, size a stream, and write producers and consumers that lose nothing.
---

## The problem

The shop wants to react while the customer is still on the site: show a coupon when a cart is left, block a stolen card, update the stock. The nightly job is ten hours too late for all of that.

So the website must send each event as it happens, and several programs need the same events: the coupon service, the fraud check and the data lake. If the website called each of them directly, one slow consumer would slow down the shop.

A **stream** sits in the middle. Producers write to it once. Consumers read at their own speed, and the stream keeps the events for a while, so a consumer that was down can catch up. If these ideas are new, read [Kafka: topics, partitions, offsets](#/06-streaming/02-kafka-basics) first; Kinesis works in a very similar way.

## The members of the family

| Service | What it is | Use it when |
| --- | --- | --- |
| Kinesis Data Streams | AWS's own stream | You want little to operate and work mainly with AWS services |
| Amazon Data Firehose | A delivery service, not a stream you read from | You only need events to land in S3, Redshift, Iceberg or OpenSearch |
| Amazon MSK | Managed Apache Kafka | You have Kafka clients, connectors or skills, or need Kafka features |
| Managed Service for Apache Flink | Stream processing | You need windows, joins or state on moving data |

Two names have changed: *Kinesis Data Firehose* is now Amazon Data Firehose, and *Kinesis Data Analytics* is now Managed Service for Apache Flink. The SQL version of Kinesis Data Analytics is discontinued.

```flow
{"title":"One stream, several consumers","nodes":[
{"id":"web","label":"Website","col":0,"row":1,"detail":"The producer. It sends each click with a **partition key**, here the user ID."},
{"id":"kds","label":"Kinesis stream","col":1,"row":1,"detail":"Made of **shards**. Records with the same key go to the same shard. Kept for 24 hours by default, up to 365 days."},
{"id":"fn","label":"Lambda: cart coupon","col":2,"row":0,"detail":"Reads small batches and reacts quickly."},
{"id":"flink","label":"Flink: fraud check","col":2,"row":1,"detail":"Keeps state, for example the number of cards tried by each user in ten minutes."},
{"id":"fh","label":"Data Firehose","col":2,"row":2,"detail":"Collects events for a while and writes files to S3. Nothing to program."},
{"id":"s3","label":"S3 data lake","col":3,"row":2,"detail":"The permanent copy, used for reports and for replaying history."}
],"edges":[["web","kds","put"],["kds","fn"],["kds","flink"],["kds","fh"],["fh","s3","files"]]}
```

## Shards and capacity

A **shard** is a lane. One shard accepts up to 1 MB or 1,000 records per second and gives out up to 2 MB per second, shared by all normal consumers. A consumer with **enhanced fan-out** gets its own 2 MB per second for each shard.

There are three capacity modes:

- **Provisioned**: you choose the number of shards. Suits traffic that is steady and known.
- **On-demand Standard**: AWS adds shards. It can take up to twice the peak of the last 30 days; faster growth can be throttled for a while.
- **On-demand Advantage**: an account-level setting with different billing and the ability to warm up a stream before a big event.

```steps
{"title":"Sizing a provisioned stream","steps":[
{"title":"Measure events","text":"Peak of 6,000 events a second, each about 700 bytes."},
{"title":"Shards for records","text":"Each shard takes 1,000 records a second.","code":"6000 / 1000 = 6 shards"},
{"title":"Shards for bytes","text":"6,000 x 700 bytes is about 4.2 MB per second, and a shard takes 1 MB.","code":"4.2 / 1 = 5 shards (rounded up)"},
{"title":"Take the larger, add room","text":"Six is the minimum. With some room for bursts and uneven keys, start with 8."},
{"title":"Check reading","text":"Three normal consumers each need 4.2 MB per second, 12.6 in total. Eight shards give 16 MB per second. Close to the limit, so consider enhanced fan-out."}
]}
```

A **hot shard** appears when one key gets too much traffic, for example if the partition key is the country. More shards do not help, because the same key always goes to one shard. Choose a key with many values, such as the user ID.

## A producer that does not lose events

`put_records` can succeed as a call and still reject some records. Many teams learn this from missing data. Look at `FailedRecordCount` and send only the rejected ones again. The small fake client lets you run this without AWS.

```python
import json
import time

def send(client, stream: str, events: list[dict], max_tries: int = 5) -> int:
    """Send up to 500 events. Returns how many calls were needed."""
    todo = [{"Data": json.dumps(e).encode(), "PartitionKey": e["user_id"]} for e in events]
    for attempt in range(1, max_tries + 1):
        reply = client.put_records(StreamName=stream, Records=todo)
        if reply["FailedRecordCount"] == 0:
            return attempt
        # Results come back in the same order as the records.
        todo = [rec for rec, res in zip(todo, reply["Records"]) if "ErrorCode" in res]
        print(f"try {attempt}: {len(todo)} rejected, sending them again")
        time.sleep(0.1 * 2 ** attempt)
    raise RuntimeError(f"{len(todo)} events not accepted by {stream}")


class FakeKinesis:
    """Stands in for boto3.client('kinesis') and rejects some records at first."""
    calls = 0
    def put_records(self, StreamName, Records):
        self.calls += 1
        bad = 2 if self.calls == 1 else 0
        results = [{"ErrorCode": "ProvisionedThroughputExceededException"} if i < bad
                   else {"SequenceNumber": str(i), "ShardId": "shardId-000000000000"}
                   for i in range(len(Records))]
        return {"FailedRecordCount": bad, "Records": results}

events = [{"user_id": f"u{i}", "page": "/checkout"} for i in range(5)]
print("calls needed:", send(FakeKinesis(), "clicks", events))
```

```output
try 1: 2 rejected, sending them again
calls needed: 2
```

One call may hold up to 500 records and 10 MiB. A single record may be up to 10 MiB, but large records are meant to be occasional. Retried records can arrive after newer ones, so consumers should use the event's own time.

## A consumer with Lambda

```bash
aws lambda create-event-source-mapping \
  --function-name cart-coupon \
  --event-source-arn arn:aws:kinesis:us-east-1:123456789012:stream/clicks \
  --starting-position LATEST \
  --batch-size 200 \
  --maximum-retry-attempts 3 \
  --bisect-batch-on-function-error \
  --function-response-types ReportBatchItemFailures \
  --destination-config '{"OnFailure":{"Destination":"arn:aws:sqs:us-east-1:123456789012:clicks-failed"}}'
```

Order matters inside a shard, so Lambda does not skip a failed batch. By default it retries until the records expire, and everything behind them waits. The retry limit, the splitting of a bad batch (*bisect*) and the failure destination prevent one broken record from blocking a shard for a day.

## Delivery to the lake

Firehose collects records until a buffer size or a time is reached, then writes a file. It can convert JSON to Parquet with a schema from the Glue catalog, call a Lambda function to change records, or write to Iceberg tables. With **dynamic partitioning** it reads a field, such as the event date, and uses it in the S3 path. Without it, paths use the arrival time.

Kinesis Data Streams in on-demand mode can also deliver directly to S3 or to Iceberg *streaming tables* in S3 Tables. For a simple copy of a stream, compare that with Firehose before you build.

## MSK: Kafka without running the machines

MSK runs real Apache Kafka, so ordinary clients, Kafka Connect and Kafka tools work. AWS replaces failed brokers and patches them. You still design topics, partitions and retention.

- **MSK Provisioned** with **Express brokers**: storage grows by itself and scaling is faster. They need three Availability Zones.
- **MSK Provisioned** with **Standard brokers**: more settings, and you manage storage.
- **MSK Serverless**: no brokers to size. It has fixed limits, such as 200 MBps in and 400 MBps out per cluster, and needs IAM for access.

AWS currently marks Kafka 3.9.x as the recommended version, while versions up to 4.2.x are available. From 4.0 Kafka works only with KRaft, without ZooKeeper.

With IAM access control, a client uses its AWS role and no password. A consumer needs permission for the cluster, the topic and its group:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"],
      "Resource": "arn:aws:kafka:us-east-1:123456789012:cluster/shop/*"
    },
    {
      "Effect": "Allow",
      "Action": ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"],
      "Resource": "arn:aws:kafka:us-east-1:123456789012:topic/shop/*/clicks"
    },
    {
      "Effect": "Allow",
      "Action": ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"],
      "Resource": "arn:aws:kafka:us-east-1:123456789012:group/shop/*/fraud-*"
    }
  ]
}
```

## In production

**The one metric to watch.** For Kinesis it is `GetRecords.IteratorAgeMilliseconds` (for Lambda, `IteratorAge`): how far behind the reader is. If it grows steadily, the consumer is too slow. If it nears the retention time, data will be lost. For MSK, watch consumer lag.

**Retention is your safety time.** With 24 hours, a consumer that breaks on Saturday morning has lost data by Monday. Three to seven days is a calmer choice for important streams.

**Duplicates.** Expect the same event more than once. Give each event an ID and make the final write idempotent. See [At least once, exactly once](#/06-streaming/04-delivery-guarantees).

**Schemas.** Use a schema registry, such as the Glue Schema Registry, so that a producer cannot break all consumers with one renamed field.

**Is it really a stream?** If results are read once a day, files are simpler. Streaming needs somebody who responds when it stops.

> **Interview:** "Kinesis or MSK?" Kinesis for less operation and close links with AWS. MSK for the Kafka protocol, its tools, and moving between clouds. Name the team's skills as a reason, too.

## Common mistakes

- **Ignoring `FailedRecordCount`.** Symptom: a small share of events is missing on busy days. Fix: retry the rejected records.
- **A partition key with few values.** Symptom: throttling although total traffic is far below capacity. Fix: use a key with many values.
- **One bad record blocks a shard.** Symptom: iterator age rises on a single shard. Fix: set retry limits, bisect, and a failure destination.
- **Thousands of tiny files in S3.** Symptom: Athena is slow on streamed data. Fix: larger buffers, and compaction or an Iceberg target.
- **Retention left at 24 hours.** Symptom: data is lost after a long weekend. Fix: extend it, and keep a raw copy in S3.

## Practice

```exercise
{"task":"Sensors send 15,000 events a second at 300 bytes each. How many provisioned shards do you need at least? Which limit decides?","hint":"Calculate the shards for records and for bytes, then take the larger number.","solution":"Records: 15000 / 1000 = 15 shards\nBytes:   15000 * 300 = 4,500,000 bytes/s = about 4.5 MB/s, so 5 shards\nMinimum: 15 shards. The record limit decides.\n\nBetter idea: pack several readings into one record. With 10 readings per record you send\n1,500 records/s of 3 KB, so bytes decide and 5 shards are the minimum (plus some room).","lang":"text"}
```

```exercise
{"task":"Choose a service and give a reason:\n(a) Application logs must land in S3 within five minutes. Nobody else reads them.\n(b) A company moves an existing Kafka system with 40 connectors to AWS.\n(c) A small team needs two Lambda functions to react to the same order events.","hint":"Is there a consumer at all? Is there existing Kafka software?","solution":"(a) Data Firehose: only delivery is needed, and there is no code to run.\n(b) MSK: clients and connectors keep working because it is real Kafka.\n(c) Kinesis Data Streams: two independent consumers, little operation, and direct Lambda integration.","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"put_records returned without an exception. Are all records stored?","options":["Yes, always","Only if there is one shard","No, check FailedRecordCount for rejected records","Only in on-demand mode"],"answer":2,"why":"The call can succeed partly. Rejected records are listed in the reply and must be sent again."},
{"q":"Half of all traffic has the same partition key. What happens if you double the shards?","options":["The problem is solved","That key still goes to a single shard","Records are lost","Order is lost for all keys"],"answer":1,"why":"A key maps to one shard. You need a better key, not more shards."},
{"q":"Which service has no consumers that you write yourself?","options":["Amazon Data Firehose","Kinesis Data Streams","MSK","Managed Service for Apache Flink"],"answer":0,"why":"Firehose only delivers to destinations. If several programs must read the events, use a stream."},
{"q":"Iterator age rises steadily for hours. What does it mean?","options":["The producer is too slow","The stream is encrypted","The retention time is too long","The consumer cannot keep up"],"answer":3,"why":"Iterator age is how old the last read record is. Make the consumer faster or run more in parallel."},
{"q":"What is the strongest reason for MSK rather than Kinesis?","options":["You want the least operation work","You need S3 delivery only","Existing Kafka clients and connectors must keep working","You need Lambda triggers"],"answer":2,"why":"Protocol compatibility decides. Lambda can read from both."}
]
```

```cards
[
{"q":"Write limit of one Kinesis shard?","a":"1 MB per second or 1,000 records per second, whichever comes first."},
{"q":"Read limit of one shard?","a":"2 MB per second, shared by normal consumers. Enhanced fan-out gives each consumer its own 2 MB."},
{"q":"Default and maximum retention in Kinesis Data Streams?","a":"24 hours and 365 days."},
{"q":"What does a partition key decide?","a":"Which shard gets the record. Records with the same key go to the same shard."},
{"q":"What is MSK?","a":"Amazon Managed Streaming for Apache Kafka."},
{"q":"What does dynamic partitioning in Firehose do?","a":"Uses fields in the record, such as the event date, to build the S3 path."},
{"q":"Which metric shows that a Kinesis consumer is behind?","a":"Iterator age."}
]
```

## Sources

- [Kinesis Data Streams quotas and limits](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html)
- [Choose the right mode in Kinesis Data Streams](https://docs.aws.amazon.com/streams/latest/dev/how-do-i-size-a-stream.html)
- [Streaming tables and S3 delivery](https://docs.aws.amazon.com/streams/latest/dev/data-delivery.html)
- [What is Amazon Data Firehose?](https://docs.aws.amazon.com/firehose/latest/dev/what-is-this-service.html)
- [Amazon MSK quotas](https://docs.aws.amazon.com/msk/latest/developerguide/limits.html)
- [Supported Apache Kafka versions in MSK](https://docs.aws.amazon.com/msk/latest/developerguide/supported-kafka-versions.html)
