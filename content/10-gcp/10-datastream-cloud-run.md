---
title: Datastream, Cloud Run functions and Workflows
level: intermediate
minutes: 45
summary: Copy a live database into BigQuery, run small code when something happens, and connect short pipelines without a server.
---

## The problem

The shop has three small needs, and none of them justifies a big system.

1. Analysts want the `orders` table from PostgreSQL in BigQuery, never more than a few minutes old. A nightly export is too slow, and a full copy every five minutes would overload the shop's database.
2. Partners drop files into a bucket at any hour. Each file must be checked when it arrives.
3. After the last file, two steps must run in order, with a retry if the first one fails.

Google Cloud has one small serverless tool for each: **Datastream**, **Cloud Run functions** and **Workflows**.

```flow
{"title":"Three small tools","nodes":[
{"id":"pg","label":"PostgreSQL","col":0,"row":0,"detail":"The shop database. It writes every change to a log first, the write-ahead log (WAL). Datastream reads that log, not the tables."},
{"id":"ds","label":"Datastream","col":1,"row":0,"detail":"First copies the existing rows (**backfill**). At the same time it follows new changes (**change data capture**, CDC)."},
{"id":"bq","label":"BigQuery","col":2,"row":0,"detail":"In merge mode the table looks like the source: one row per primary key. In append-only mode it keeps every change."},
{"id":"gcs","label":"Partner files","col":0,"row":1,"detail":"Each finished upload creates an event."},
{"id":"ev","label":"Eventarc","col":1,"row":1,"detail":"Carries the event from Cloud Storage to your function. It can deliver the same event twice."},
{"id":"fn","label":"Cloud Run function","col":2,"row":1,"detail":"A small program that checks one file. Formerly called Cloud Functions."},
{"id":"wf","label":"Workflows","col":3,"row":1,"detail":"Runs steps in order: load, then transform. It has retries and error handling, and no server."}
],"edges":[["pg","ds","log"],["ds","bq","changes"],["gcs","ev","new file"],["ev","fn"],["wf","bq","SQL jobs"]]}
```

## Datastream: a live copy of a database

It reads from MySQL, PostgreSQL, Oracle, SQL Server, MongoDB, Spanner and Salesforce. It writes to BigQuery or Cloud Storage.

**Prepare the source.** For Cloud SQL for PostgreSQL, set the flag `cloudsql.logical_decoding=on`, which restarts the database. Then run:

```sql
-- Which tables to publish
CREATE PUBLICATION shop_pub FOR TABLE public.orders, public.customers;

-- A login that may read them and follow changes
CREATE USER datastream_reader WITH REPLICATION LOGIN PASSWORD 'choose-a-long-one';
GRANT USAGE ON SCHEMA public TO datastream_reader;
GRANT SELECT ON public.orders, public.customers TO datastream_reader;

-- A bookmark in the log. One for each stream
SELECT PG_CREATE_LOGICAL_REPLICATION_SLOT('shop_slot', 'pgoutput');
```

> **Warning:** The **replication slot** tells PostgreSQL to keep the log until Datastream has read it. If you pause or delete the stream and forget the slot, the log grows until the disk of the shop database is full. Alert on the size of the slot, and drop slots you no longer use.

**Create the stream.** First make two *connection profiles* (source and destination) in the console or in Terraform. Then:

```bash
cat > source.json <<'EOF'
{"includeObjects": {"postgresqlSchemas": [{"schema": "public",
   "postgresqlTables": [{"table": "orders"}, {"table": "customers"}]}]},
 "publication": "shop_pub", "replicationSlot": "shop_slot"}
EOF
cat > dest.json <<'EOF'
{"singleTargetDataset": {"datasetId": "shop-prod:shop_replica"},
 "merge": {}, "dataFreshness": "900s"}
EOF

gcloud datastream streams create shop-to-bq --location=us-central1 \
  --display-name="Shop to BigQuery" \
  --source=shop-postgres --postgresql-source-config=source.json \
  --destination=shop-bigquery --bigquery-destination-config=dest.json \
  --backfill-all
```

Two choices matter:

| Choice | Meaning |
| --- | --- |
| `merge` | The table shows the current state, like the source. Needs a primary key |
| `appendOnly` | Every insert, update and delete becomes a row. Choose it when you need history |
| `dataFreshness` | How old query results may be. A smaller number costs more BigQuery work |

Changes arrive at least once and not always in order. In merge mode BigQuery sorts that out by key. In append-only mode you do it in your query, with the `datastream_metadata` column. More on this in [CDC platform design](#/12-system-design/06-cdc-platform).

## Cloud Run functions: code that reacts

**Cloud Run** runs containers without servers and can go down to zero when there is no work. A **Cloud Run function** is the easy form: you write one function, and Google builds the container.

This one checks a new file. It refuses files that are empty or have the wrong header, and moves them away:

```python
# main.py
import functions_framework
from google.cloud import storage

EXPECTED = "order_id,order_ts,store_id,amount"
client = storage.Client()

@functions_framework.cloud_event
def check_file(event):
    data = event.data
    if not data["name"].startswith("incoming/"):
        return
    bucket = client.bucket(data["bucket"])
    blob = bucket.blob(data["name"], generation=int(data["generation"]))
    if not blob.exists():
        print("already handled:", data["name"])       # a repeated event
        return
    first = blob.download_as_bytes(start=0, end=1023).decode("utf-8-sig", "replace") \
        if int(data["size"]) else ""
    lines = first.splitlines()
    folder = "accepted" if lines and lines[0].strip() == EXPECTED else "rejected"
    target = data["name"].replace("incoming/", f"{folder}/", 1)
    bucket.copy_blob(blob, bucket, target, source_generation=blob.generation)
    blob.delete()
    print(folder, data["name"])
```

The file `requirements.txt` next to it lists `functions-framework` and `google-cloud-storage`. Deploy it and connect the event:

```bash
gcloud run deploy check-file --source=. --function=check_file \
  --base-image=python313 --region=us-central1 --no-allow-unauthenticated \
  --service-account=file-check@shop-prod.iam.gserviceaccount.com

gcloud eventarc triggers create on-partner-file --location=us-central1 \
  --destination-run-service=check-file --destination-run-region=us-central1 \
  --event-filters="type=google.cloud.storage.object.v1.finalized" \
  --event-filters="bucket=my-company-partner" \
  --service-account=file-trigger@shop-prod.iam.gserviceaccount.com
```

The trigger's account needs `roles/eventarc.eventReceiver` and `roles/run.invoker`. The Cloud Storage service agent needs `roles/pubsub.publisher`.

Look at three details. The function works on one **generation**, so a newer upload with the same name is not touched. A repeated event finds nothing and ends well. And moved files do not start with `incoming/`, so the function does not trigger itself for ever.

**Which kind of Cloud Run?**

| Kind | Use it for | Time limit |
| --- | --- | --- |
| Function or service | Answering a request or an event | 5 minutes by default, up to 60 for HTTP |
| Job | A container that works and then ends, such as an export | 10 minutes by default for a task, up to 168 hours |

Events that come through Pub/Sub or Eventarc must be answered within 10 minutes, or they are sent again. So for long work, let the function start a **job**.

## Workflows: steps in order

A workflow is a YAML file with steps. It can call Google Cloud services through **connectors**, which handle the login and wait for long jobs.

```yaml
main:
  params: [args]
  steps:
    - init:
        assign:
          - project: ${sys.get_env("GOOGLE_CLOUD_PROJECT_ID")}
          - day: ${args.day}                     # 2026-12-29
    - load:
        try:
          call: googleapis.bigquery.v2.jobs.insert
          args:
            projectId: ${project}
            body:
              jobReference: {projectId: "${project}", location: us-central1}
              configuration:
                load:
                  sourceUris: ['${"gs://my-company-partner/accepted/day=" + day + "/*.csv"}']
                  sourceFormat: CSV
                  skipLeadingRows: 1
                  destinationTable:
                    projectId: ${project}
                    datasetId: raw
                    tableId: '${"partner_orders$" + text.replace_all(day, "-", "")}'
                  writeDisposition: WRITE_TRUNCATE
        retry: ${http.default_retry}
    - transform:
        call: googleapis.bigquery.v2.jobs.insert
        args:
          projectId: ${project}
          body:
            jobReference: {projectId: "${project}", location: us-central1}
            configuration:
              query:
                query: '${"CALL mart.build_partner_day(DATE \"" + day + "\")"}'
                useLegacySql: false
    - done:
        return: '${"finished " + day}'
```

If a step fails, the workflow stops with an error, so `transform` never runs on a failed load. The retry is safe because the load replaces one day.

```bash
gcloud workflows deploy partner-day --source=partner-day.yaml --location=us-central1 \
  --service-account=partner-wf@shop-prod.iam.gserviceaccount.com

gcloud workflows run partner-day --location=us-central1 --data='{"day":"2026-12-29"}'
```

**Cloud Scheduler** can start it at a fixed time by calling the Workflows API.

```steps
{"title":"Choose the smallest tool","steps":[
{"title":"One reaction to one event?","text":"A Cloud Run function."},
{"title":"A few steps in order?","text":"Workflows. It keeps the state between steps, up to one year."},
{"title":"Many pipelines, backfills, a calendar of dates?","text":"[Managed Airflow](#/10-gcp/09-cloud-composer) (formerly Cloud Composer)."},
{"title":"Only SQL that builds tables?","text":"[Dataform](#/10-gcp/11-dataform-governance)."}
]}
```

## In production

**Watch the copy.** Alert on Datastream's freshness and on unsupported events. Compare row counts with the source once a day. A stream that is "running" can still skip a table.

**Plan for schema changes.** New columns usually appear by themselves. Dropped columns and changed types need a look, and sometimes a new backfill.

**Protect the source.** Test on a copy first. The backfill reads whole tables and puts load on the database.

**Limit concurrency.** A thousand files can start many function instances at once. Set `--max-instances`, so that you do not flood a database behind it.

**Data passes by, not through.** Workflows keeps at most 512 KB in variables. Pass a file path, never the file.

> **Interview:** "How do you copy a production database into BigQuery?" Say: CDC from the log, not repeated full copies; a backfill first; merge or append-only depending on the need for history; and an alert on the replication slot, because it can hurt the source.

## Common mistakes

- **A forgotten replication slot.** Symptom: the source disk fills up after a test. Fix: drop the slot, and alert on its size.
- **A table without a primary key in merge mode.** Symptom: duplicates appear, because it is only appended. Fix: add a key at the source, or remove duplicates in a view.
- **A function that writes where it listens.** Symptom: endless runs. Fix: use another bucket, or filter by name as above.
- **Assuming one event, one run.** Symptom: a file is loaded twice. Fix: make the work repeatable, and use the generation.
- **Long work inside a function.** Symptom: the same event starts again after ten minutes. Fix: start a Cloud Run job.

## Practice

```exercise
{"task":"The replica orders table is in append-only mode. Columns: order_id, status, updated_at, and datastream_metadata with change_type and source_timestamp. Write a query for the current state: the newest version of each order, without deleted orders.","hint":"First pick the newest change for each key, then remove deletes. In the other order, a deleted order would come back with its older version.","solution":"SELECT * EXCEPT (rn)\nFROM (\n  SELECT *, ROW_NUMBER() OVER (\n    PARTITION BY order_id\n    ORDER BY datastream_metadata.source_timestamp DESC,\n             datastream_metadata.change_sequence_number DESC) AS rn\n  FROM `shop-prod.shop_replica.public_orders`\n)\nWHERE rn = 1\n  AND datastream_metadata.change_type NOT IN ('DELETE', 'UPDATE-DELETE');","lang":"sql"}
```

## Check yourself

```quiz
[
{"q":"You paused a stream for two weeks. Why does the source database run out of disk?","options":["BigQuery sends the data back","The replication slot makes PostgreSQL keep its log","The backfill created a second copy","Cloud Run stores its images there"],"answer":1,"why":"The slot is a bookmark. PostgreSQL keeps all log files after it until they are read."},
{"q":"Auditors want to see every status that an order ever had. Which write mode?","options":["Merge, with a low freshness","Merge, without a primary key","Append-only","A nightly full copy"],"answer":2,"why":"Append-only keeps each change as a row. Merge keeps only the current state."},
{"q":"A file check takes 25 minutes and is started by an event. What fits?","options":["A function that starts a Cloud Run job","A function with a 25-minute sleep","A larger function","A second trigger for the same bucket"],"answer":0,"why":"Events must be answered within 10 minutes. A job can run for hours, and the function only starts it."},
{"q":"Your function writes its result into the bucket that triggers it. What can happen?","options":["Eventarc blocks it","The write fails","Nothing, own files are ignored","It triggers itself again and again"],"answer":3,"why":"Every finished object creates an event. Use another bucket, or stop early for names outside the input folder."},
{"q":"How should a workflow hand a 2 GB file to the next step?","options":["In a variable","As its Cloud Storage path","As base64 text","In the log"],"answer":1,"why":"Variables are limited to 512 KB in total. Pass the address, and let the next service read the file."}
]
```

```cards
[
{"q":"What does CDC mean?","a":"Change data capture: following every insert, update and delete of a database."},
{"q":"Where does Datastream read changes in PostgreSQL?","a":"In the write-ahead log, through a publication and a replication slot."},
{"q":"Merge or append-only?","a":"Merge shows the current state. Append-only keeps the full history."},
{"q":"New name of Cloud Functions?","a":"Cloud Run functions."},
{"q":"Cloud Run service or job?","a":"A service answers requests. A job works and then ends, for up to 168 hours per task."},
{"q":"What is Eventarc?","a":"The service that carries events, such as a new file, to your code."},
{"q":"When is Workflows better than Airflow?","a":"For a few steps in order, when you do not want an environment that runs all day."}
]
```

## Sources

- [Datastream overview](https://docs.cloud.google.com/datastream/docs/overview)
- [Datastream: BigQuery destination](https://docs.cloud.google.com/datastream/docs/destination-bigquery)
- [Configure Cloud SQL for PostgreSQL](https://docs.cloud.google.com/datastream/docs/configure-cloudsql-psql)
- [Deploy a Cloud Run function](https://docs.cloud.google.com/run/docs/deploy-functions)
- [Cloud Run request timeout](https://docs.cloud.google.com/run/docs/configuring/request-timeout)
- [Workflows connectors](https://docs.cloud.google.com/workflows/docs/connectors)
