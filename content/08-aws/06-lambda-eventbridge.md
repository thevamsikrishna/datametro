---
title: Lambda and EventBridge
level: intermediate
minutes: 40
summary: React to a new file or a schedule with a small function that handles duplicates and failures correctly.
---

## The problem

Forty partner shops send files to S3 at any time of day. A script on a small server checks the bucket every five minutes. Most checks find nothing. When the server restarts, nobody notices that checking has stopped. When three files arrive together, the script sometimes reads one of them twice.

Turn the problem around. S3 already knows when a file arrives. Let S3 **say so**, and run a little code only then.

Two services make this possible. **EventBridge** passes messages about things that happened, called **events**, to whoever is interested. **Lambda** runs your function when it is called and charges for the time it runs.

## Lambda in five facts

A Lambda function is a piece of code with a **handler**, the function AWS calls.

1. You choose memory from 128 MB to 10,240 MB. CPU grows with memory; about 1,769 MB gives one full vCPU.
2. One invocation can run for at most **30 minutes** (1,800 seconds). Many articles still say 15, which was the earlier limit. The default is only 3 seconds, so set it yourself.
3. AWS starts more copies when more work arrives, up to an account limit that is 1,000 by default and lower in new accounts.
4. The first call to a new copy is slower. This is a **cold start**. Code outside the handler runs once per copy, so create clients there.
5. Local disk (`/tmp`) can be 512 MB to 10,240 MB, and it is not permanent.

Python 3.12 to 3.15 are among the current runtimes. AWS documentation now calls this classic kind *Lambda Event Functions*, because Lambda has other kinds as well.

**Good uses in data work:** check a file, start a pipeline, call an API, convert a small file. **Poor uses:** joining large tables, or waiting for a long job. Paying a function to sleep is a sign that you need [Step Functions](#/08-aws/07-step-functions).

## EventBridge in four parts

- **Event**: a small JSON message with `source`, `detail-type` and `detail`.
- **Bus**: where events arrive. Events from AWS services arrive on the account's **default bus**.
- **Rule**: a pattern. Events that match go on to a target.
- **Target**: Lambda, Step Functions, SQS and others.

Two related tools have their own jobs. **EventBridge Scheduler** starts targets at a time; the older scheduled rules are now marked legacy. **EventBridge Pipes** connects one source to one target.

> **Tip:** EventBridge now has two kinds of custom bus. The newer Custom Event Bus uses *subscribers* and can keep events for replay. The older one, with rules and targets, is called *Classic* and still works. AWS recommends the newer one for new applications. This lesson uses rules on the default bus, where S3 events arrive.

## The design

```flow
{"title":"File arrives, work happens","nodes":[
{"id":"s3","label":"S3 bucket","col":0,"row":0,"detail":"Emits an *Object Created* event for each new object once EventBridge is turned on for the bucket."},
{"id":"bus","label":"Default event bus","col":1,"row":0,"detail":"Receives events from AWS services in this account and Region."},
{"id":"rule","label":"Rule","col":2,"row":0,"detail":"Lets only matching events through: this bucket, this prefix, this file ending."},
{"id":"q","label":"SQS queue","col":3,"row":0,"detail":"Holds messages until the function is ready. It protects you from sudden bursts and gives retries."},
{"id":"fn","label":"Lambda","col":4,"row":0,"detail":"Reads messages in batches, checks each file, and reports which messages failed."},
{"id":"dlq","label":"Dead-letter queue","col":4,"row":1,"detail":"Messages that failed too many times end up here. A person must look at them. Put an alarm on it."}
],"edges":[["s3","bus","event"],["bus","rule"],["rule","q","match"],["q","fn","batch"],["q","dlq","after N failures"]]}
```

Why the queue? You could let the rule call Lambda directly, and for low volume that is fine. The queue gives you a visible backlog, control over speed, and a safe place for messages while the function is broken.

## Worked example

**1. Turn on the events and create the rule.**

```bash
aws s3api put-bucket-notification-configuration \
  --bucket my-company-raw \
  --notification-configuration '{"EventBridgeConfiguration": {}}'

aws events put-rule --name partner-file-arrived --event-pattern '{
  "source": ["aws.s3"],
  "detail-type": ["Object Created"],
  "detail": {
    "bucket": { "name": ["my-company-raw"] },
    "object": { "key": [{ "wildcard": "partners/*.csv" }] }
  }
}'

aws events put-targets --rule partner-file-arrived \
  --targets 'Id=queue,Arn=arn:aws:sqs:us-east-1:123456789012:partner-files'
```

Careful: the first command **replaces** the whole notification setup of the bucket. Read the existing one first. The queue also needs a policy that lets `events.amazonaws.com` send to it from this rule.

**2. The function.** An EventBridge message holds the file details under `detail`.

```python
import json

def handler(event, context):
    failed = []
    for msg in event["Records"]:
        try:
            detail = json.loads(msg["body"])["detail"]
            key, size = detail["object"]["key"], detail["object"]["size"]
            if size == 0:
                raise ValueError(f"empty file: {key}")
            print(json.dumps({"ok": True, "key": key, "size": size}))
        except Exception as err:
            print(json.dumps({"ok": False, "id": msg["messageId"], "error": str(err)}))
            failed.append({"itemIdentifier": msg["messageId"]})
    return {"batchItemFailures": failed}


# Try it on your own computer: no AWS needed.
def fake(message_id, key, size):
    body = {"source": "aws.s3", "detail-type": "Object Created",
            "detail": {"bucket": {"name": "my-company-raw"},
                       "object": {"key": key, "size": size}}}
    return {"messageId": message_id, "body": json.dumps(body)}

print(handler({"Records": [fake("m1", "partners/shop-7.csv", 5120),
                           fake("m2", "partners/shop-8.csv", 0)]}, None))
```

```output
{"ok": true, "key": "partners/shop-7.csv", "size": 5120}
{"ok": false, "id": "m2", "error": "empty file: partners/shop-8.csv"}
{'batchItemFailures': [{'itemIdentifier': 'm2'}]}
```

The return value is the important line. It says "only `m2` failed". Without it, one bad file would send the whole batch back, and the good files would be processed again.

**3. Connect the queue and turn on partial failure.**

```bash
aws lambda create-event-source-mapping \
  --function-name check-partner-file \
  --event-source-arn arn:aws:sqs:us-east-1:123456789012:partner-files \
  --batch-size 10 \
  --function-response-types ReportBatchItemFailures \
  --scaling-config MaximumConcurrency=5
```

`MaximumConcurrency` stops the function from opening five hundred connections to your database when a thousand files arrive.

**4. Start something on a schedule.** Scheduler understands time zones, so 6 a.m. stays 6 a.m. when the clocks change.

```bash
aws scheduler create-schedule \
  --name orders-nightly \
  --schedule-expression "cron(0 6 * * ? *)" \
  --schedule-expression-timezone "Europe/Berlin" \
  --flexible-time-window Mode=OFF \
  --target '{
    "Arn": "arn:aws:states:us-east-1:123456789012:stateMachine:orders-nightly",
    "RoleArn": "arn:aws:iam::123456789012:role/scheduler-start-orders",
    "Input": "{\"trigger\": \"schedule\"}"
  }'
```

## Duplicates will happen

Events and standard SQS queues are delivered **at least once**. The same event can arrive twice. Asynchronous Lambda calls are also retried twice by default after an error. So the function must be safe to repeat:

- Write output to a key that comes from the input key. A second run then replaces the same object.
- Or record finished keys in a DynamoDB table with a conditional write, and skip known ones.
- Do not add to a counter or append to a file.

The order of events is also not guaranteed here. Do not assume that `part-2` arrives after `part-1`.

## In production

**Avoid loops.** A function that writes to the same prefix that triggers it calls itself again and again. Use a different bucket, or at least a different prefix, for output.

**Wait for the whole delivery.** If a partner sends ten files, do not start the pipeline ten times. Ask for a small marker file such as `_SUCCESS` at the end, and trigger on that.

**Queue timing.** Set the queue's visibility timeout longer than the function's timeout; AWS recommends at least six times as long. Otherwise a message becomes visible while it is still being processed.

**Failures of delivery.** A rule retries a target for up to 24 hours and 185 attempts by default, then drops the event. Add a dead-letter queue to the target too. A subscriber on the newer Custom Event Bus has a much shorter default: 5 attempts in 300 seconds.

**Watch these metrics:** `Errors`, `Throttles` and `Duration` of the function, the age of the oldest message in the queue, and the number of messages in the dead-letter queue.

**Dependencies.** A zip package can hold 250 MB unpacked, including layers. For bigger libraries, use a container image of up to 10 GB.

> **Interview:** "S3 can call Lambda directly. Why use EventBridge or SQS?" Direct is simplest. EventBridge adds rich filtering and many targets. SQS adds buffering, controlled speed and a dead-letter queue. They are often used together, as here.

## Common mistakes

- **Reading the key without decoding.** Symptom: `NoSuchKey` for names with spaces. Fix: direct S3 notifications URL-encode keys, so use `unquote_plus` there. Log one real event from your own setup before you write the parser.
- **Leaving the timeout at 3 seconds.** Symptom: "Task timed out" on larger files. Fix: set a realistic timeout and test with the biggest file.
- **Loading a huge file into memory.** Symptom: the function is killed. Fix: stream the file, or hand the work to Glue.
- **One bad message blocks the batch.** Symptom: good files are processed again and again. Fix: return `batchItemFailures` and turn on `ReportBatchItemFailures`.
- **Nobody watches the dead-letter queue.** Symptom: missing files are found weeks later. Fix: an alarm when it holds more than zero messages.

## Practice

```exercise
{"task":"Write an event pattern that matches only a finished delivery: the file _SUCCESS under any day of orders/ in my-company-raw, for example orders/ingest_date=2026-03-01/_SUCCESS.","hint":"The wildcard filter can appear in the middle of the key.","solution":"{\n  \"source\": [\"aws.s3\"],\n  \"detail-type\": [\"Object Created\"],\n  \"detail\": {\n    \"bucket\": { \"name\": [\"my-company-raw\"] },\n    \"object\": { \"key\": [{ \"wildcard\": \"orders/ingest_date=*/_SUCCESS\" }] }\n  }\n}","lang":"json"}
```

```exercise
{"task":"A function adds the number of rows in each file to a total stored in a database. Explain what goes wrong with a duplicate event and give a safe design.","hint":"What would make a second run produce the same final state?","solution":"A duplicate adds the same file twice, so the total is too high.\nSafe design: store one row per file with the S3 key as primary key and its row count.\nUse insert-or-replace. A second event writes the same row again.\nCalculate the total with SUM over that table when it is needed.","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"What is the longest time one normal Lambda invocation can run?","options":["5 minutes","30 minutes","2 hours","There is no limit"],"answer":1,"why":"The current maximum is 1,800 seconds. Older articles say 15 minutes. Five minutes is the limit of an Express workflow."},
{"q":"A function receives the same event twice. Whose job is it to handle that?","options":["S3, by blocking the second event","EventBridge, which removes all duplicates","Yours, by making the function safe to repeat","Nobody, because it cannot happen"],"answer":2,"why":"Delivery is at least once. Idempotent code is the normal solution."},
{"q":"A function writes its output to the same prefix that triggers it. What happens?","options":["It may trigger itself in an endless loop","The output is encrypted twice","S3 refuses the write","The rule turns itself off"],"answer":0,"why":"Each output file is a new object and creates a new event. Write to another bucket or prefix."},
{"q":"What does returning batchItemFailures achieve?","options":["It deletes failed messages","It stops the function","It makes the batch smaller","Only the listed messages are retried"],"answer":3,"why":"The other messages count as done. This works only if ReportBatchItemFailures is enabled on the event source mapping."},
{"q":"You need to start a pipeline at 06:00 Berlin time each day. Best tool?","options":["A Lambda function that sleeps","S3 event notifications","EventBridge Scheduler with a time zone","An SQS delay queue"],"answer":2,"why":"Scheduler supports time zones and daylight saving. Scheduled rules are the legacy option."}
]
```

```cards
[
{"q":"What is a cold start?","a":"The extra time for the first call to a new copy of a function, when the code is loaded."},
{"q":"Where should you create a boto3 client in Lambda?","a":"Outside the handler, so that it is reused between calls."},
{"q":"On which bus do S3 events arrive?","a":"On the account's default event bus, after EventBridge is turned on for the bucket."},
{"q":"What is a dead-letter queue?","a":"A queue for messages that failed too many times, so that they are not lost."},
{"q":"How does Lambda CPU grow?","a":"With memory. About 1,769 MB equals one vCPU."},
{"q":"Why trigger on a _SUCCESS file?","a":"It arrives last, so the pipeline starts once, when the delivery is complete."},
{"q":"Scheduler or scheduled rule?","a":"EventBridge Scheduler. Scheduled rules are marked legacy."}
]
```

## Sources

- [Lambda quotas](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html)
- [Lambda runtimes](https://docs.aws.amazon.com/lambda/latest/dg/lambda-runtimes.html)
- [Handling errors for an SQS event source in Lambda](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-errorhandling.html)
- [What is Amazon EventBridge?](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-what-is.html)
- [Using EventBridge with Amazon S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/EventBridge.html)
- [Migrating to the Custom Event Bus](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-custom-bus-migrate.html)
