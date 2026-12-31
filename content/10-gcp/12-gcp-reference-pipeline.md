---
title: An end-to-end Google Cloud pipeline
level: pro
minutes: 75
summary: Build one complete order pipeline from checkout to report, with code for every part, a proof that the numbers are right, and a way to repair them.
---

## The problem

The shop wants two things from its orders. Operations wants to see new orders within a minute. Finance wants a daily revenue number every morning that is **exactly** right.

The earlier lessons showed each tool alone. The hard part is between them. What happens if the checkout sends an event twice? If a refund arrives before the payment? If a parser bug drops 200 orders on Friday, and somebody notices on Monday?

This lesson builds one pipeline that has an answer for each of these.

## The design

```flow
{"title":"Orders, from checkout to report","nodes":[
{"id":"app","label":"Checkout","col":0,"row":0,"detail":"Publishes one event for each change of an order: placed, paid, refunded. Each event has its own event_id."},
{"id":"ps","label":"Pub/Sub: orders","col":1,"row":0,"detail":"Keeps events until each subscription has them. Two subscriptions: one for the archive, one for the pipeline."},
{"id":"raw","label":"Archive bucket","col":1,"row":1,"detail":"A Cloud Storage subscription writes every event to files, before our code touches it. If our code is wrong, the truth is still here."},
{"id":"df","label":"Dataflow","col":2,"row":0,"detail":"Checks each event. Good events go to raw.order_events. Broken ones go to raw.order_events_bad with a reason."},
{"id":"ev","label":"raw.order_events","col":3,"row":0,"detail":"Every event, also duplicates. Append only. Operations reads this for a live view."},
{"id":"bad","label":"order_events_bad","col":3,"row":1,"detail":"Broken events with their error text. Somebody must look at it, so it has an alert."},
{"id":"ord","label":"mart.orders","col":4,"row":0,"detail":"One row for each order with its newest status. Built with MERGE, so duplicates and wrong order do no harm."},
{"id":"rev","label":"mart.daily_revenue","col":5,"row":0,"detail":"What finance reads. Published only after the numbers agree with the checkout."},
{"id":"ctl","label":"Control file","col":4,"row":1,"detail":"The checkout database writes its own count and total for each day. We compare against it."},
{"id":"air","label":"Managed Airflow","col":4,"row":2,"detail":"Managed Service for Apache Airflow (formerly Cloud Composer). Runs merge, check and publish each morning."}
],"edges":[["app","ps"],["ps","raw","copy"],["ps","df"],["df","ev","good"],["df","bad","broken"],["ev","ord","merge"],["ord","rev","after check"],["ctl","rev","must agree"],["air","ord","runs"],["raw","df","replay"]]}
```

Three rules carry the design:

1. **Keep the original first.** The archive does not depend on our code.
2. **Allow duplicates early, remove them once.** Every step before `mart.orders` may repeat events. The merge by key makes the result correct.
3. **Do not publish what you have not compared.** The check stands before the report, not after it.

Could a Pub/Sub BigQuery subscription replace Dataflow? If you only landed the events, yes, and it would be simpler. We use Dataflow because broken events must be separated, with a reason that a person can act on.

## Part 1: the event

```json
{"event_id": "e-90311", "order_id": "o-1042", "status": "paid",
 "amount": 42.50, "currency": "USD",
 "ordered_at": "2026-12-29T10:00:00Z", "event_ts": "2026-12-29T10:04:00Z"}
```

`event_id` is new for each event. `ordered_at` is when the order was placed, and never changes. `event_ts` is when this change happened. `amount` is the value of the order. Write this down as a contract with the checkout team.

The checkout publishes and waits for the answer:

```python
import json
from google.cloud import pubsub_v1

publisher = pubsub_v1.PublisherClient()
TOPIC = publisher.topic_path("shop-prod", "orders")

def publish(event: dict) -> str:
    # Raises an error if Pub/Sub did not store the event
    return publisher.publish(TOPIC, json.dumps(event).encode()).result(timeout=30)
```

> **Warning:** If the checkout saves the order and then crashes before publishing, the event is lost. The safe way is an **outbox**: save the event in a table in the same database transaction, and let a small worker publish from that table.

## Part 2: topics, buckets and rights

```bash
P=shop-prod; R=us-central1; NUM=123456789012      # project number
AGENT=serviceAccount:service-$NUM@gcp-sa-pubsub.iam.gserviceaccount.com
ETL=orders-df@$P.iam.gserviceaccount.com

gcloud storage buckets create gs://my-company-raw --project=$P --location=$R \
  --uniform-bucket-level-access --public-access-prevention
for role in roles/storage.objectCreator roles/storage.legacyBucketReader; do
  gcloud storage buckets add-iam-policy-binding gs://my-company-raw \
    --member=$AGENT --role=$role
done

gcloud pubsub topics create orders --project=$P

# Copy 1: the archive, one JSON event for each line
gcloud pubsub subscriptions create orders-archive --topic=orders --project=$P \
  --cloud-storage-bucket=my-company-raw --cloud-storage-file-prefix=orders/ \
  --cloud-storage-file-suffix=.jsonl --cloud-storage-max-duration=5m \
  --expiration-period=never

# Copy 2: the pipeline
gcloud pubsub subscriptions create orders-dataflow --topic=orders --project=$P \
  --message-retention-duration=7d --expiration-period=never

# The identity of the pipeline
gcloud iam service-accounts create orders-df --project=$P
gcloud projects add-iam-policy-binding $P --member=serviceAccount:$ETL \
  --role=roles/dataflow.worker --condition=None
gcloud projects add-iam-policy-binding $P --member=serviceAccount:$ETL \
  --role=roles/bigquery.jobUser --condition=None
gcloud pubsub subscriptions add-iam-policy-binding orders-dataflow --project=$P \
  --member=serviceAccount:$ETL --role=roles/pubsub.subscriber
gcloud storage buckets add-iam-policy-binding gs://my-company-raw \
  --member=serviceAccount:$ETL --role=roles/storage.objectViewer
```

It also needs `roles/storage.objectAdmin` on a separate temporary bucket, and `roles/bigquery.dataEditor` on the dataset `raw`. See [IAM](#/10-gcp/02-gcp-iam). In a team, all of this is Terraform.

## Part 3: the tables

```sql
CREATE TABLE `shop-prod.raw.order_events` (
  event_id STRING, order_id STRING, event_ts TIMESTAMP, ordered_at TIMESTAMP,
  status STRING, amount NUMERIC, currency STRING
) PARTITION BY DATE(event_ts) CLUSTER BY order_id;

CREATE TABLE `shop-prod.raw.order_events_bad` (
  seen_at TIMESTAMP, error STRING, raw STRING
) PARTITION BY DATE(seen_at) OPTIONS (partition_expiration_days = 90);

CREATE TABLE `shop-prod.mart.orders` (
  order_id STRING, status STRING, amount NUMERIC, currency STRING,
  ordered_at TIMESTAMP, event_ts TIMESTAMP
) PARTITION BY DATE(ordered_at) CLUSTER BY order_id;

CREATE TABLE `shop-prod.ops.order_control` (
  day DATE, orders INT64, amount NUMERIC
) PARTITION BY day;
```

## Part 4: the streaming job

Save this as `pipeline.py`. The function `parse_event` uses only plain Python, so you can test it without Beam.

```python
import json
from datetime import datetime
from decimal import Decimal, InvalidOperation

FIELDS = ("event_id", "order_id", "event_ts", "ordered_at", "status", "amount", "currency")

def parse_event(raw: bytes) -> dict:
    """Return a clean row, or raise ValueError with a reason a person can act on."""
    event = json.loads(raw)                          # broken JSON is a ValueError
    if not isinstance(event, dict):
        raise ValueError("not a JSON object")
    missing = [f for f in FIELDS if event.get(f) in (None, "")]
    if missing:
        raise ValueError("missing: " + ", ".join(missing))
    row = {f: str(event[f]) for f in FIELDS}
    try:
        row["amount"] = Decimal(row["amount"])
    except InvalidOperation:
        raise ValueError(f"amount is not a number: {event['amount']}")
    if not row["amount"].is_finite() or row["amount"] < 0:
        raise ValueError(f"amount out of range: {event['amount']}")
    for f in ("event_ts", "ordered_at"):
        row[f] = datetime.fromisoformat(row[f])
        if row[f].tzinfo is None:
            raise ValueError(f"{f} has no time zone")
    return row

def split(raw: bytes):
    from apache_beam import pvalue
    from apache_beam.utils.timestamp import Timestamp
    try:
        row = parse_event(raw)
        for f in ("event_ts", "ordered_at"):
            row[f] = Timestamp.from_rfc3339(row[f].isoformat())
        yield row
    except ValueError as err:
        yield pvalue.TaggedOutput("bad", {"seen_at": Timestamp.now(),
            "error": str(err), "raw": raw.decode("utf-8", "replace")})

def failed_insert(failure: dict) -> dict:
    from apache_beam.utils.timestamp import Timestamp
    return {"seen_at": Timestamp.now(), "error": failure["error_message"],
            "raw": str(failure["failed_row"])}

def run():
    import argparse
    import apache_beam as beam
    from apache_beam.options.pipeline_options import PipelineOptions

    parser = argparse.ArgumentParser()
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--subscription")
    source.add_argument("--replay", help="files to read again, for example gs://.../*.jsonl")
    parser.add_argument("--dataset", required=True)              # shop-prod:raw
    args, beam_args = parser.parse_known_args()

    def write(table, schema):
        return beam.io.WriteToBigQuery(
            f"{args.dataset}.{table}", schema=schema,
            method=beam.io.WriteToBigQuery.Method.STORAGE_WRITE_API,
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER)

    options = PipelineOptions(beam_args, streaming=bool(args.subscription))
    with beam.Pipeline(options=options) as p:
        if args.subscription:
            raw = p | "ReadLive" >> beam.io.ReadFromPubSub(subscription=args.subscription)
        else:
            raw = (p | "ReadFiles" >> beam.io.ReadFromText(args.replay)
                     | "ToBytes" >> beam.Map(lambda line: line.encode("utf-8")))

        parts = raw | "Check" >> beam.FlatMap(split).with_outputs("bad", main="good")
        written = parts.good | "WriteGood" >> write("order_events",
            "event_id:STRING,order_id:STRING,event_ts:TIMESTAMP,ordered_at:TIMESTAMP,"
            "status:STRING,amount:NUMERIC,currency:STRING")
        refused = written.failed_rows_with_errors | "Refused" >> beam.Map(failed_insert)
        ((parts.bad, refused) | beam.Flatten()
            | "WriteBad" >> write("order_events_bad",
                                  "seen_at:TIMESTAMP,error:STRING,raw:STRING"))

if __name__ == "__main__":
    run()
```

There are two ways to fail, and both end in the same table: the parser refuses an event, or BigQuery refuses a row. Without the second path, one strange value could be lost quietly.

**Test the idea on your computer.** This script imports the real `parse_event`, and uses SQLite in place of BigQuery. It sends a duplicate, events in the wrong order, and two broken ones. Then it does everything a second time.

```python
import json, sqlite3
from pipeline import parse_event      # the function above

def event(n, order, status, amount, minute):
    return json.dumps({"event_id": f"e-{n}", "order_id": order, "status": status,
        "amount": amount, "currency": "USD", "ordered_at": "2026-12-29T10:00:00Z",
        "event_ts": f"2026-12-29T10:{minute}:00Z"}).encode()

arrived = [event(1, "o-1", "placed", 42.5, "00"),
           event(3, "o-1", "paid",   42.5, "09"),
           event(1, "o-1", "placed", 42.5, "00"),      # the same event again, and late
           event(2, "o-2", "placed", 10,   "03"),
           event(4, "o-3", "placed", "ten", "04"), b"oops"]

db = sqlite3.connect(":memory:")
db.execute("""CREATE TABLE orders (order_id TEXT PRIMARY KEY, status TEXT,
              amount NUMERIC, event_ts TEXT)""")
for run in (1, 2):                                      # run everything twice
    for raw in arrived:
        try:
            r = parse_event(raw)
        except ValueError as err:
            if run == 1: print("rejected:", err)
            continue
        db.execute("""INSERT INTO orders VALUES (?, ?, ?, ?)
            ON CONFLICT (order_id) DO UPDATE SET status = excluded.status,
              amount = excluded.amount, event_ts = excluded.event_ts
            WHERE excluded.event_ts > orders.event_ts""",
            (r["order_id"], r["status"], str(r["amount"]), r["event_ts"].isoformat()))
    print("run", run, db.execute("SELECT order_id, status, amount FROM orders").fetchall(),
          "total", db.execute("SELECT SUM(amount) FROM orders").fetchone()[0])
```

```output
rejected: amount is not a number: ten
rejected: Expecting value: line 1 column 1 (char 0)
run 1 [('o-1', 'paid', 42.5), ('o-2', 'placed', 10)] total 52.5
run 2 [('o-1', 'paid', 42.5), ('o-2', 'placed', 10)] total 52.5
```

Order o-1 stays `paid`, although a late `placed` event came after it. The second run changes nothing. That is what we need from the merge in BigQuery.

**Start it on Dataflow:**

```bash
python pipeline.py --runner=DataflowRunner --project=shop-prod --region=us-central1 \
  --job_name=orders-live --max_num_workers=5 \
  --temp_location=gs://my-company-tmp/dataflow \
  --service_account_email=orders-df@shop-prod.iam.gserviceaccount.com \
  --subscription=projects/shop-prod/subscriptions/orders-dataflow \
  --dataset=shop-prod:raw
```

The cloud parts of this lesson were checked against the documentation, but not run. Try them in a development project first.

## Part 5: one row for each order

```sql
-- merge_orders.sql, parameter @run_date
MERGE `shop-prod.mart.orders` AS t
USING (
  SELECT order_id, status, amount, currency, ordered_at, event_ts
  FROM `shop-prod.raw.order_events`
  WHERE event_ts >= TIMESTAMP(DATE_SUB(@run_date, INTERVAL 3 DAY))
    AND event_ts <  TIMESTAMP(DATE_ADD(@run_date, INTERVAL 1 DAY))
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY order_id ORDER BY event_ts DESC, event_id DESC) = 1
) AS s
ON t.order_id = s.order_id
WHEN MATCHED AND s.event_ts > t.event_ts THEN UPDATE SET
  status = s.status, amount = s.amount, currency = s.currency, event_ts = s.event_ts
WHEN NOT MATCHED THEN INSERT (order_id, status, amount, currency, ordered_at, event_ts)
  VALUES (s.order_id, s.status, s.amount, s.currency, s.ordered_at, s.event_ts);
```

`QUALIFY` keeps the newest event for each order. `s.event_ts > t.event_ts` stops an old event from replacing a newer state. The three days catch late events and a missed run.

The report reads **all** orders and replaces the small result table:

```sql
-- daily_revenue.sql
CREATE OR REPLACE TABLE `shop-prod.mart.daily_revenue` AS
SELECT DATE(ordered_at) AS day, currency,
       COUNT(*) AS orders,
       SUM(IF(status = 'refunded', 0, amount)) AS revenue
FROM `shop-prod.mart.orders`
GROUP BY day, currency;
```

Here `CREATE OR REPLACE` is right, because the query has no date filter. A refund today for an order from October corrects October. When the table gets very large, rebuild only the changed days.

## Part 6: run, compare, publish

Each night the checkout database writes `day,orders,amount` to `gs://my-company-raw/control/2026-12-29.csv`. It counts from its own tables, not from the events. That makes it an independent witness. In this example the shop sells in one currency.

```python
from datetime import datetime, timedelta
from airflow.sdk import DAG, CronDataIntervalTimetable
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCheckOperator, BigQueryInsertJobOperator)
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor

P, LOC = "shop-prod", "us-central1"
DAY = "{{ data_interval_start | ds }}"

def sql_task(task_id, file, **query):
    return BigQueryInsertJobOperator(
        task_id=task_id, project_id=P, location=LOC, deferrable=True,
        configuration={"query": {"query": "{% include '" + file + "' %}",
                                 "useLegacySql": False, **query}})

with DAG("orders_daily", start_date=datetime(2026, 12, 1), catchup=False, max_active_runs=1,
         schedule=CronDataIntervalTimetable("0 5 * * *", timezone="UTC"),
         template_searchpath="/home/airflow/gcs/dags/sql",
         default_args={"retries": 2, "retry_delay": timedelta(minutes=10)}) as dag:

    wait = GCSObjectExistenceSensor(task_id="wait_for_control", bucket="my-company-raw",
        object=f"control/{DAY}.csv", timeout=2 * 60 * 60, deferrable=True)

    control = BigQueryInsertJobOperator(
        task_id="load_control", project_id=P, location=LOC, deferrable=True,
        configuration={"load": {
            "sourceUris": [f"gs://my-company-raw/control/{DAY}.csv"],
            "sourceFormat": "CSV", "skipLeadingRows": 1,
            "destinationTable": {"projectId": P, "datasetId": "ops",
                "tableId": "order_control${{ data_interval_start | ds_nodash }}"},
            "writeDisposition": "WRITE_TRUNCATE"}})

    merge = sql_task("merge_orders", "merge_orders.sql", queryParameters=[{
        "name": "run_date", "parameterType": {"type": "DATE"},
        "parameterValue": {"value": DAY}}])

    compare = BigQueryCheckOperator(
        task_id="compare", use_legacy_sql=False, location=LOC, deferrable=True,
        sql=f"""
        WITH ours AS (SELECT COUNT(*) AS n, COALESCE(SUM(amount), 0) AS total
                      FROM `{P}.mart.orders` WHERE DATE(ordered_at) = '{DAY}')
        SELECT ours.n = c.orders, ours.total = c.amount
        FROM ours CROSS JOIN `{P}.ops.order_control` AS c WHERE c.day = '{DAY}'""")

    publish = sql_task("publish_revenue", "daily_revenue.sql")

    wait >> control >> merge >> compare >> publish
```

If one order is missing, `compare` fails and finance keeps yesterday's report. An old number with a message is better than a wrong number without one. Dates are explained in [Managed Airflow](#/10-gcp/09-cloud-composer).

## Part 7: know when it breaks

```yaml
# stale.yaml: the pipeline has not finished an event for 10 minutes
displayName: Orders pipeline is behind
combiner: OR
conditions:
  - displayName: Oldest waiting event is older than 10 minutes
    conditionThreshold:
      filter: >-
        resource.type="pubsub_subscription"
        AND resource.labels.subscription_id="orders-dataflow"
        AND metric.type="pubsub.googleapis.com/subscription/oldest_unacked_message_age"
      comparison: COMPARISON_GT
      thresholdValue: 600
      duration: 300s
      aggregations: [{alignmentPeriod: 60s, perSeriesAligner: ALIGN_MAX}]
notificationChannels: [projects/shop-prod/notificationChannels/1234567890]
```

```bash
gcloud monitoring policies create --project=shop-prod --policy-from-file=stale.yaml
```

Add three more: a new row in `order_events_bad`, a failed Airflow run, and "`mart.daily_revenue` has no row for yesterday at 07:00". The last one also catches a run that never started.

## Part 8: repair Friday

```steps
{"title":"A parser bug dropped 200 orders on Friday","steps":[
{"title":"See the damage","text":"The comparison failed on Saturday, so finance has no wrong number. Group the broken events by reason.","code":"SELECT error, COUNT(*) AS events, MIN(seen_at) AS first_seen\nFROM `shop-prod.raw.order_events_bad`\nWHERE DATE(seen_at) = '2026-12-25'\nGROUP BY error ORDER BY events DESC;"},
{"title":"Fix the parser","text":"Add one of the broken events as a test case first. Then update the live job, so that no new events are lost."},
{"title":"Replay from the archive","text":"The same program reads files instead of Pub/Sub. It adds good events a second time, and that is allowed.","code":"python pipeline.py --runner=DataflowRunner ... \\\n  --job_name=orders-replay-20261225 --dataset=shop-prod:raw \\\n  --replay='gs://my-company-raw/orders/2026-12-25*.jsonl'"},
{"title":"Run the day again","text":"Clear the Airflow run for Friday. The merge adds the missing orders and ignores the repeated events."},
{"title":"Prove it","text":"`compare` turns green. Tell finance which days changed and by how much."}
]}
```

## In production

**What it costs.** Two parts are billed all day: the streaming job and the Airflow environment. If a delay of 15 minutes is fine, replace Dataflow with a BigQuery subscription and check the events in SQL. If this is your only DAG, use [Workflows](#/10-gcp/10-datastream-cloud-run).

**Personal data.** The archive keeps everything, so it also keeps what a customer asks you to delete. Send customer IDs instead of names, and set a lifecycle rule.

**Order of deployment.** Tables first, then readers that accept old and new events, then the checkout.

> **Interview:** "How do you know that the pipeline is correct?" Say: an independent count from the source, compared before publishing; keys that make every step repeatable; and a replay that was really tried.

## Common mistakes

- **Archive after the parser.** Symptom: a parser bug destroys the only copy. Fix: archive directly from Pub/Sub.
- **Comparing with yourself.** Symptom: the check is green although orders are missing. Fix: take the control numbers from the source database.
- **A merge without a time condition.** Symptom: paid orders go back to `placed` after a replay. Fix: update only if the event is newer.
- **A bad-events table that nobody reads.** Symptom: 200 orders wait there for a month. Fix: an alert and an owner.
- **First replay during an incident.** Symptom: the permissions are missing at the worst moment. Fix: practise once each quarter in development.

## Practice

```exercise
{"task":"The finance team also wants to see the revenue by payment method. The checkout will add a field payment_method to the events next week. List the changes in the right order, so that nothing breaks and old events still work.","hint":"FIELDS are required fields. What happens to old events in the archive if you add the new one there? Which table must have the column before the job writes it?","solution":"1. Add the nullable column payment_method to raw.order_events and mart.orders (ALTER TABLE ... ADD COLUMN).\n2. Change parse_event: read event.get(\"payment_method\") as an optional field, NOT in FIELDS. Add it to the write schema. Test with an old and a new event.\n3. Update the Dataflow job.\n4. Change the MERGE (update, insert, select) and the report. Show NULL as 'unknown'.\n5. Only now the checkout starts to send the field.\nIn this order each step works with both kinds of events.","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"Why does the archive have its own subscription?","options":["Files are cheaper than messages","Every event is stored, even if our code is wrong","Pub/Sub allows only one reader per subscription","Dataflow cannot read from Pub/Sub directly"],"answer":1,"why":"The archive does not pass through our parser. So it can repair mistakes of the parser."},
{"q":"A replay writes 50,000 events a second time. What happens to mart.orders?","options":["Orders are counted twice","The merge fails","All orders get the status placed","Nothing changes for events that were already used"],"answer":3,"why":"The merge keeps the newest event for each order, and updates only when the event is newer."},
{"q":"The check finds 9,998 orders, and the control file says 10,000. What should happen?","options":["Publish, the difference is small","Publish and send an email","Stop before publishing and look for the two orders","Set the control number to 9,998"],"answer":2,"why":"Finance needs exact numbers. Look in the bad events and at events that arrived late."},
{"q":"Why does the control file come from the database and not from the events?","options":["It must be independent, or it repeats the same mistake","Databases count faster","Events have no amount","Airflow cannot count events"],"answer":0,"why":"If an event was never published, a count of the events would not show it."},
{"q":"Why is `CREATE OR REPLACE` acceptable for daily_revenue?","options":["It is always safe","The table has no readers","BigQuery keeps the old rows","The query reads all orders, so every day is built again"],"answer":3,"why":"It would destroy history only if the query were limited to one day."}
]
```

```cards
[
{"q":"Which three rules carry this design?","a":"Keep the original first, remove duplicates once by key, and compare before you publish."},
{"q":"event_ts or ordered_at?","a":"event_ts is when this change happened. ordered_at is when the order was placed."},
{"q":"What is an outbox?","a":"A table where the event is saved in the same transaction as the order, so it cannot be lost."},
{"q":"What makes the merge safe for late events?","a":"It updates only when the new event is newer than the stored one."},
{"q":"Where do broken events go?","a":"To a separate table with the error text and the original, plus an alert."},
{"q":"What is a control file?","a":"The source's own count and total, used to check our result."},
{"q":"Which alert finds a run that never started?","a":"A freshness check on the final table."}
]
```

## Sources

- [Pub/Sub Cloud Storage subscriptions](https://docs.cloud.google.com/pubsub/docs/cloudstorage)
- [Write from Dataflow to BigQuery](https://docs.cloud.google.com/dataflow/docs/guides/write-to-bigquery)
- [BigQuery I/O in Apache Beam](https://beam.apache.org/documentation/io/built-in/google-bigquery/)
- [BigQuery MERGE statement](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/dml-syntax)
- [Google BigQuery operators for Airflow](https://airflow.apache.org/docs/apache-airflow-providers-google/stable/operators/cloud/bigquery.html)
- [Manage alerting policies by API](https://docs.cloud.google.com/monitoring/alerts/using-alerting-api)
