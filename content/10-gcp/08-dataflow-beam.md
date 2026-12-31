---
title: Dataflow and Apache Beam
level: advanced
minutes: 50
summary: Build a streaming pipeline with Apache Beam, handle late and broken events, and run it safely on Dataflow.
---

## The problem

Each shop sends an event for every sale. The operations team wants revenue per shop for every five minutes, on a screen, within a minute.

A small script that reads events and adds numbers works for an hour. Then the questions start. A shop loses its internet and sends 10:04 sales at 10:35. One event has the text `"abc"` as its amount. The script restarts and forgets its sums. On Saturday there are ten times more events.

**Apache Beam** is a programming model with answers for those questions: windows, late data, state. **Dataflow** is Google's service that runs Beam programs, adds and removes workers, and restarts what breaks.

## Words you need first

- **PCollection**: a set of records in the pipeline. It can be **bounded** (a file, it ends) or **unbounded** (a stream, it does not end).
- **Transform**: one step that turns a PCollection into another. `beam.Map` changes each record; `beam.CombinePerKey(sum)` adds values for each key.
- **DoFn**: your own code for one record, used with `beam.ParDo`.
- **Runner**: what executes the pipeline. Your computer runs it with the local runner. Production uses the Dataflow runner. The code is the same.
- **Event time** and **processing time**: when the sale happened, and when the pipeline sees it.

## Windows, watermark and late data

You cannot add up an endless stream. So you cut it by event time into **windows**, here five minutes each. A window can only be closed when all its events have arrived. The pipeline cannot know that. It estimates it: the **watermark** is its statement "I think I have seen everything up to 10:05".

Events that come after the watermark has passed their window are **late**. **Allowed lateness** says how long a window still accepts them. The default is zero: late events are dropped. This small simulation shows the rule. It accepts events up to 30 minutes late:

```python
WINDOW, LATENESS = 300, 1800          # seconds

def hhmm(s): return f"{s // 3600:02d}:{s % 3600 // 60:02d}"
def t(text): h, m = text.split(":"); return int(h) * 3600 + int(m) * 60

totals = {}
# (event time, store, amount, watermark when the event arrives)
for event, store, amount, watermark in [
    ("10:01", "s1", 20, "10:00"), ("10:03", "s1", 5, "10:02"),
    ("10:07", "s1", 8, "10:06"), ("10:04", "s1", 30, "10:09"), ("10:02", "s1", 99, "10:40")]:
    start = t(event) // WINDOW * WINDOW
    end = start + WINDOW
    label = f"{event} -> window {hhmm(start)}-{hhmm(end)}"
    if t(watermark) >= end + LATENESS:
        print(label, "DROPPED, too late"); continue
    totals[start] = totals.get(start, 0) + amount
    print(label, "late" if t(watermark) >= end else "on time", "total", totals[start])
```

```output
10:01 -> window 10:00-10:05 on time total 20
10:03 -> window 10:00-10:05 on time total 25
10:07 -> window 10:05-10:10 on time total 8
10:04 -> window 10:00-10:05 late total 55
10:02 -> window 10:00-10:05 DROPPED, too late
```

A **trigger** decides when a window gives a result. We want one result when the watermark passes, and a corrected one for each late event. So one window can produce several results, called **panes**. This matters for the table we write.

## The pipeline

```flow
{"title":"Live revenue per shop","nodes":[
{"id":"ps","label":"Pub/Sub","col":0,"row":0,"detail":"Sales events. The publisher puts event_id and event_ts in the message attributes, so Dataflow can remove duplicates and use the real event time."},
{"id":"parse","label":"Parse and check","col":1,"row":0,"detail":"A DoFn turns bytes into a record. A record that cannot be used goes to a second output. It never stops the pipeline."},
{"id":"bad","label":"Bad events topic","col":1,"row":1,"detail":"Keeps the original bytes, so that you can fix the parser and send the events again."},
{"id":"win","label":"5-minute windows","col":2,"row":0,"detail":"Groups by event time. Accepts events up to 30 minutes late."},
{"id":"sum","label":"Sum per shop","col":3,"row":0,"detail":"Dataflow keeps the running sums as **state**, so a lost worker does not lose them."},
{"id":"bq","label":"BigQuery","col":4,"row":0,"detail":"One row for each pane, written with the Storage Write API. A view shows only the newest pane for each window."}
],"edges":[["ps","parse"],["parse","bad","broken"],["parse","win"],["win","sum"],["sum","bq"]]}
```

The complete program. It has not been run for this lesson, because it needs a Google Cloud project; try it in a development project first.

```python
import json
from decimal import Decimal

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms import trigger, window
from apache_beam.utils.timestamp import Timestamp

class Options(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument("--subscription", required=True)
        parser.add_argument("--bad_topic", required=True)
        parser.add_argument("--table", required=True)       # shop-prod:live.revenue_panes

class Parse(beam.DoFn):
    def process(self, raw: bytes):
        try:
            e = json.loads(raw)
            amount = Decimal(str(e["amount"]))
            if not e["store_id"] or not amount.is_finite():
                raise ValueError("empty store_id or strange amount")
            yield str(e["store_id"]), amount
        except (ValueError, KeyError, TypeError, ArithmeticError):
            yield beam.pvalue.TaggedOutput("bad", raw)

class ToRow(beam.DoFn):
    def process(self, item, win=beam.DoFn.WindowParam, pane=beam.DoFn.PaneInfoParam):
        store_id, revenue = item
        yield {"store_id": store_id,
               "window_start": Timestamp.of(win.start),
               "revenue": revenue,
               "pane": pane.index}                          # 0 is the first result

options = PipelineOptions(streaming=True)
o = options.view_as(Options)

with beam.Pipeline(options=options) as p:
    parsed = (p
        | "Read" >> beam.io.ReadFromPubSub(
              subscription=o.subscription, id_label="event_id",
              timestamp_attribute="event_ts")
        | "Parse" >> beam.ParDo(Parse()).with_outputs("bad", main="good"))

    parsed.bad | "Keep bad" >> beam.io.WriteToPubSub(topic=o.bad_topic)

    (parsed.good
        | "Window" >> beam.WindowInto(
              window.FixedWindows(5 * 60),
              trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
              accumulation_mode=trigger.AccumulationMode.ACCUMULATING,
              allowed_lateness=30 * 60)
        | "Sum" >> beam.CombinePerKey(sum)
        | "Row" >> beam.ParDo(ToRow())
        | "Write" >> beam.io.WriteToBigQuery(
              o.table,
              schema="store_id:STRING,window_start:TIMESTAMP,revenue:NUMERIC,pane:INTEGER",
              method=beam.io.WriteToBigQuery.Method.STORAGE_WRITE_API,
              create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER))
```

Read it with these points in mind:

- `ACCUMULATING` means that a late pane holds the **full** corrected total, 55 in our example. With `DISCARDING` it would hold only the late 30, and every reader would have to add the panes.
- The table therefore has several rows for some windows. This view shows the current truth:

```sql
CREATE OR REPLACE VIEW `shop-prod.live.revenue` AS
SELECT store_id, window_start, revenue
FROM `shop-prod.live.revenue_panes`
WHERE TRUE
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY store_id, window_start ORDER BY pane DESC) = 1;
```

- We name the **Storage Write API** on purpose. In a Python streaming pipeline the default is the older streaming method. The Storage Write API step uses Java inside, so the machine that launches the job needs Java.
- `id_label` removes duplicate publishes only when they arrive within about 10 minutes. It is a first filter, not a guarantee.

## Run it on Dataflow

```bash
python revenue.py \
  --runner=DataflowRunner --project=shop-prod --region=us-central1 \
  --job_name=live-revenue \
  --temp_location=gs://my-company-tmp/dataflow \
  --service_account_email=revenue-df@shop-prod.iam.gserviceaccount.com \
  --max_num_workers=10 \
  --subscription=projects/shop-prod/subscriptions/sales-revenue \
  --bad_topic=projects/shop-prod/topics/sales-bad \
  --table=shop-prod:live.revenue_panes
```

The worker account needs `roles/dataflow.worker`, plus rights on the subscription, the topic, the bucket and the dataset. The person or pipeline that launches needs `roles/dataflow.developer` and the right to use that service account.

A streaming job runs until you stop it, and it is billed all the time. `--max_num_workers` is the ceiling.

```steps
{"title":"Change a running stream","steps":[
{"title":"Test the logic","text":"Put the parsing in plain functions and test them without Beam. Then test the windows with Beam's TestStream, which lets you move the watermark by hand."},
{"title":"Try to update in place","text":"Start the new code with `--update` and the same job name. Dataflow keeps the state if the steps and their names still match. That is one reason to name every step."},
{"title":"Otherwise drain","text":"**Drain** stops reading, finishes what is inside, and writes the results. Open windows close early, so the last ones can be incomplete.","code":"gcloud dataflow jobs drain JOB_ID --region=us-central1"},
{"title":"Avoid cancel","text":"**Cancel** stops at once and drops work in progress. Use it for a job that is already broken."},
{"title":"Start the new version","text":"It continues with the same subscription. The messages waited there."}
]}
```

## In production

**Exactly-once has edges.** Dataflow's default streaming mode counts each record once *inside* the pipeline. Your code may still run twice for one record when a worker fails. So a call to an outside API inside a DoFn can happen twice. Make such calls idempotent.

**Watch two numbers.** *Data freshness* (`job/data_watermark_age`) is how old the oldest unprocessed event is. *System lag* is how long a record has been waiting. Freshness that grows steadily means the job cannot keep up.

**Hot keys.** If one shop makes half of all sales, one worker does half of all the work. `CombinePerKey` helps, because workers add up part of the data before the shuffle. `GroupByKey` followed by your own loop does not.

**Batch too.** The same Beam code can read files. Dataflow cancels batch jobs after 10 days.

**Do you need it?** To land events unchanged, a Pub/Sub BigQuery subscription is simpler. If a five-minute delay is fine, a scheduled query is cheaper to build and to understand. For Spark teams, Structured Streaming is a fair choice.

> **Interview:** "How do you handle late events?" Name the window, the allowed lateness, the trigger, and how the **table** takes a correction. Many people forget the last part.

## Common mistakes

- **Using arrival time.** Symptom: after an outage, one window has a huge peak. Fix: set `timestamp_attribute`.
- **Adding accumulating panes.** Symptom: revenue is too high in windows with late events. Fix: take the newest pane, as in the view.
- **One bad event blocks everything.** Symptom: the same error again and again, and freshness grows. Fix: catch it and send it to a second output.
- **A quiet source.** Symptom: no results at night. Fix: an idle subscription can hold the watermark back. Check freshness before you look for a bug in the code.
- **Cancel as a normal stop.** Symptom: a few totals are missing after each deployment. Fix: update or drain.

## Practice

```exercise
{"task":"Product wants the number of page views per page for each minute, updated every 10 seconds before the minute ends. Late events are accepted for 5 minutes. Write the WindowInto step.","hint":"AfterWatermark accepts an early trigger as well as a late one. Early results repeat by processing time.","solution":"beam.WindowInto(\n    window.FixedWindows(60),\n    trigger=trigger.AfterWatermark(\n        early=trigger.AfterProcessingTime(10),\n        late=trigger.AfterCount(1)),\n    accumulation_mode=trigger.AccumulationMode.ACCUMULATING,\n    allowed_lateness=5 * 60)\n\n# Several panes per window now, so readers must take the newest one.","lang":"python"}
```

## Check yourself

```quiz
[
{"q":"What is the watermark?","options":["The time when a worker started","The pipeline's estimate of the event time up to which it has seen all data","The largest file size","The time when BigQuery stored the row"],"answer":1,"why":"It is an estimate, so events can still arrive behind it. Those are late events."},
{"q":"A window first gives 25. Then a late sale of 30 arrives. What does the late pane contain in ACCUMULATING mode?","options":["30","25","Nothing","55"],"answer":3,"why":"Accumulating panes repeat the full total. In DISCARDING mode the pane would hold only 30."},
{"q":"What is the default for allowed lateness in Beam?","options":["Zero, late events are dropped","One day","The size of the window","Unlimited"],"answer":0,"why":"You must set it yourself if late events matter."},
{"q":"You must replace a streaming job with an incompatible version and keep the data already read. What do you do?","options":["Cancel the job","Delete the subscription","Drain the job, then start the new one","Lower the number of workers to zero"],"answer":2,"why":"Drain finishes the data inside the job. Cancel throws it away. The waiting messages stay in the subscription."},
{"q":"Events must be stored in BigQuery without any change. What should you try first?","options":["A Dataflow job with a global window","A Pub/Sub BigQuery subscription","A Spark cluster","A Dataflow batch job each minute"],"answer":1,"why":"It needs no code and no running job. Dataflow is worth it when events must be cleaned, joined or windowed."}
]
```

```cards
[
{"q":"Beam or Dataflow: what is the difference?","a":"Beam is the programming model and library. Dataflow is the Google service that runs it."},
{"q":"Event time or processing time for windows?","a":"Event time: when it happened, not when it arrived."},
{"q":"What is a pane?","a":"One result of a window. A window can give several."},
{"q":"Accumulating or discarding?","a":"Accumulating repeats the full total. Discarding gives only what is new."},
{"q":"Drain or cancel?","a":"Drain finishes the data inside. Cancel drops it."},
{"q":"What must you choose for BigQuery writes in Python streaming?","a":"method=STORAGE_WRITE_API. The default is the older streaming method."},
{"q":"Which metric shows that a stream falls behind?","a":"Data freshness, the age of the watermark."}
]
```

## Sources

- [Beam programming guide: windows, triggers, late data](https://beam.apache.org/documentation/programming-guide/)
- [Exactly-once in Dataflow](https://docs.cloud.google.com/dataflow/docs/concepts/exactly-once)
- [Read from Pub/Sub in Dataflow](https://docs.cloud.google.com/dataflow/docs/concepts/streaming-with-cloud-pubsub)
- [Write to BigQuery with Beam](https://beam.apache.org/documentation/io/built-in/google-bigquery/)
- [Stop a Dataflow job: drain or cancel](https://docs.cloud.google.com/dataflow/docs/guides/stopping-a-pipeline)
