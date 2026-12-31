---
title: The Google Cloud data map
level: beginner
minutes: 25
summary: Place the main Google Cloud data services on one map and pick a sensible first design for a new pipeline.
---

## The problem

You join a small online shop. Orders live in a PostgreSQL database. The website sends click events. Finance wants a daily sales report, and marketing wants to know which pages lead to a purchase.

Somebody says "just do it on Google Cloud". You open the console and find several services that transform data, several that can start a job on a schedule, and more than one that can hold a table. Some have a new name since the tutorial you are following was written.

The way out is the same as in any cloud. Do not read the list of services. Start from the **jobs** every data platform has to do: bring data in, store it, transform it, serve it, and run the whole thing safely.

## Words you need first

- **Project**: a container for resources, permissions, quotas and enabled services. Almost everything you create belongs to exactly one project. Companies usually have several, for example `shop-dev` and `shop-prod`.
- **Billing account**: who pays. One billing account can pay for many projects.
- **Region** and **zone**: a region is a geographic area such as `us-central1` (Iowa) or `europe-west1` (Belgium). A zone, such as `us-central1-a`, is one deployment area inside it.
- **API**: each service must be switched on in a project before you can use it.
- **Managed service**: Google runs the servers. **Serverless** goes further: you never choose a server at all.
- **Service account**: an identity for a program instead of a person.

## The map

Click each box to see its role. Read it from left to right.

```flow
{"title":"The Google Cloud data map","nodes":[
{"id":"src","label":"Sources","col":0,"row":1,"detail":"The shop database, website events, partner files and SaaS applications. You normally do not control how these behave."},
{"id":"ds","label":"Datastream","col":1,"row":0,"detail":"Copies a database and then follows every insert, update and delete. This is called **change data capture** (CDC). It writes to BigQuery or Cloud Storage."},
{"id":"ps","label":"Pub/Sub","col":1,"row":1,"detail":"Carries events. Senders publish to a **topic**; each receiver has its own **subscription**. No servers or partitions to size. For Kafka clients there is Managed Service for Apache Kafka."},
{"id":"gcs","label":"Cloud Storage","col":2,"row":2,"detail":"Object storage for files of any kind: raw exports, backups, Parquet and Iceberg tables. Durable and simple, but it knows nothing about columns."},
{"id":"bq","label":"BigQuery","col":3,"row":1,"detail":"The centre of most Google Cloud data platforms. A serverless warehouse: SQL, storage, access control and scheduling in one service. It can also query files in Cloud Storage."},
{"id":"df","label":"Dataflow","col":2,"row":1,"detail":"Runs Apache Beam pipelines, for streaming and batch. Choose it when events must be cleaned, joined or summed while they arrive."},
{"id":"spark","label":"Managed Spark","col":3,"row":2,"detail":"**Managed Service for Apache Spark**, formerly Dataproc. Runs Spark without a cluster, or on a cluster you configure. Choose it for existing Spark or Hadoop code."},
{"id":"form","label":"Dataform","col":4,"row":0,"detail":"Turns a folder of SQL files into an ordered, tested, versioned set of BigQuery tables. Close in idea to dbt."},
{"id":"bi","label":"Looker and others","col":5,"row":1,"detail":"Dashboards and business metrics. Any BI tool that can connect to BigQuery fits here."},
{"id":"orch","label":"Managed Airflow","col":3,"row":3,"detail":"**Managed Service for Apache Airflow**, formerly Cloud Composer. Runs steps in order, retries failures and records what happened. For a short chain, **Workflows** is lighter."},
{"id":"gov","label":"IAM, Knowledge Catalog","col":3,"row":0,"detail":"IAM decides who may do what. **Knowledge Catalog**, formerly Dataplex, holds search, lineage and data quality for your tables."}
],"edges":[["src","ds","tables"],["src","ps","events"],["src","gcs","files"],["ds","bq"],["ps","df"],["df","bq"],["ps","bq","direct subscription"],["gcs","bq","load"],["gcs","spark","read"],["spark","bq","write"],["form","bq","builds tables"],["bq","bi"],["orch","spark","starts"],["gov","bq","protects"]]}
```

Compare this with the [AWS data map](#/08-aws/01-aws-map). There, files in S3 sit in the middle and several engines read them. On Google Cloud, **BigQuery** usually sits in the middle, because it is storage and engine together. A lake of open files is possible too. Google's product for it is **Lakehouse** (formerly BigLake), which keeps Apache Iceberg tables in Cloud Storage for both BigQuery and Spark.

## Choosing between services that look the same

Describe your need in the first column, then read across.

| Your need | Start with | Move to | When you move |
| --- | --- | --- | --- |
| Transform tables | BigQuery SQL | Managed Spark | You have Spark code, or logic that SQL cannot express well |
| Many dependent SQL models | Dataform | Managed Airflow starting Dataform | Steps outside BigQuery must join the chain |
| Land events in a table | Pub/Sub BigQuery subscription | Dataflow | Events need joins, windows or heavier cleaning first |
| Copy a database | Datastream | Your own export | The source or its settings are not supported |
| Tiny job when a file arrives | Cloud Run function | Cloud Run job | It runs for many minutes or needs a full container |
| Run steps in order | Workflows | Managed Airflow | Many pipelines, backfills, or an Airflow team |

This is a starting point, not a law. Each later lesson explains the trade-off.

## Names that changed

Google renamed several data products. Commands and roles often keep the old word, so you need both.

| Old name | Current name | What still uses the old name |
| --- | --- | --- |
| Dataproc, and Dataproc Serverless | Managed Service for Apache Spark | `gcloud dataproc`, `roles/dataproc.worker` |
| Cloud Composer | Managed Service for Apache Airflow | `gcloud composer`, image names such as `composer-3-airflow-3` |
| Dataplex Universal Catalog | Knowledge Catalog | Roles that start with `roles/dataplex.` |
| BigLake | Lakehouse | Some BigQuery documentation pages |
| Cloud Functions (2nd gen) | Cloud Run functions | The Cloud Functions v2 API |

**Pub/Sub Lite** is not renamed but closing: it works only until January 31, 2027. Its users move to Pub/Sub or to Managed Service for Apache Kafka.

> **Tip:** Google's documentation moved to `docs.cloud.google.com`. Old links usually redirect there, and the redirect often shows you the new product name.

## Worked example: a first design for the shop

The shop has about 5 GB of new data a day, two analysts and one data engineer. Follow the reasoning, not just the answer.

```steps
{"title":"From requirement to design","steps":[
{"title":"How fresh must it be?","text":"Finance reads the report at 8 a.m. Daily is enough. That removes Dataflow from the design for now."},
{"title":"How does data arrive?","text":"A nightly export of orders goes to Cloud Storage as Parquet. The website events go to Pub/Sub, and a **BigQuery subscription** writes them to a table with no code at all."},
{"title":"How big is the transformation?","text":"Joining 5 GB with SQL is a small job for BigQuery. A Spark cluster would be one more system to learn, start and pay for."},
{"title":"Who reads it?","text":"Two analysts who write SQL. BigQuery needs no server for them, and query cost can be capped per user."},
{"title":"What runs it?","text":"One load and three SQL models in a line. Dataform with its own schedule is enough. An Airflow environment runs, and is billed, all day; it does not pay off for this."}
]}
```

Now the first commands. Install the Google Cloud CLI and sign in with `gcloud auth login`.

```bash
# Who am I, and which project am I in?
gcloud auth list
gcloud config list

# Switch on what the design needs
gcloud services enable bigquery.googleapis.com storage.googleapis.com \
  pubsub.googleapis.com dataform.googleapis.com --project=shop-dev

# A place for files and a place for tables, in the same location
gcloud storage buckets create gs://my-company-raw --project=shop-dev \
  --location=us-central1 --uniform-bucket-level-access
bq --location=us-central1 mk --dataset shop-dev:raw

# What is here already?
gcloud storage ls --project=shop-dev
bq ls --project_id=shop-dev
```

Example output of `gcloud config list`:

```text
[core]
account = student@example.com
project = shop-dev
```

Make this check a habit. Many "permission" problems are really "wrong project" problems.

## In production

**Separate projects.** Keep development, test and production in different projects. A mistake in development then cannot delete production data, and the bill is easy to split. Folders group projects, and an organization sits above everything.

**Everything as code.** Clicking is fine for learning. In a team, buckets, datasets and permissions are written in Terraform and reviewed. See [Infrastructure as code with Terraform](#/07-orchestration-quality/09-terraform).

**Decide the location once.** Neither a bucket nor a dataset can change its location after creation. BigQuery queries run where the data is. Put the bucket, the dataset and the compute together unless law or disaster recovery says otherwise. Moving data between locations adds delay and can be billed.

**Quotas.** Every project has limits. Some can be raised on request. Check them before a launch, not during it.

> **Interview:** "Why BigQuery and not Spark?" Name the workload, the team and the trade-off. "The data was already tables, the team wrote SQL, and nothing needed a custom library" is stronger than "BigQuery is serverless".

## Common mistakes

- **Starting with the biggest tool.** Symptom: an Airflow environment and a cluster run all day for one ten-minute query. Fix: write down size, freshness and number of users first.
- **Using Cloud Storage as if it were a database.** Symptom: a file with a wrong column is found weeks later. Fix: load it into a table with a declared schema and check it there.
- **Resources in different locations.** Symptom: a query says a dataset was not found in a location, or a data transfer charge appears. Fix: choose one location and state it in every command.
- **Working in the wrong project.** Symptom: "permission denied" or missing tables. Fix: run `gcloud config list`, and pass `--project` in scripts.
- **Following an old tutorial.** Symptom: the menu item does not exist. Fix: use the table of changed names above.

## Practice

```exercise
{"task":"A hospital group has 40 clinics. Each sends one CSV file per night (about 200 MB in total). Three analysts need SQL access by 7 a.m. Patient names must be hidden from two of them. Pick a service for file storage, transformation, SQL, scheduling and access control, and give one reason for each.","hint":"Is there anything here that needs streaming or a cluster? Which service can hide one column?","solution":"File storage: Cloud Storage, because files arrive as files and the originals must be kept.\nTransformation: BigQuery SQL, organised with Dataform. 200 MB is small and the logic is simple.\nSQL: BigQuery, with nothing to run or size.\nScheduling: a Dataform schedule after a scheduled load. Workflows if the load must wait for all 40 files.\nAccess control: IAM on the dataset, plus a column policy in BigQuery that hides the name column from two analysts.\nNot needed: Pub/Sub, Dataflow, Managed Spark, Managed Airflow.","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"A colleague mentions Dataproc. Which current product do they mean?","options":["Dataflow","Managed Service for Apache Spark","Knowledge Catalog","Dataform"],"answer":1,"why":"Dataproc was renamed. The command is still `gcloud dataproc`. Dataflow is a different product: it runs Apache Beam."},
{"q":"Events must land in a BigQuery table unchanged. What is the simplest path from Pub/Sub?","options":["A Dataflow streaming job","A Cloud Run function per message","An Airflow task every minute","A BigQuery subscription"],"answer":3,"why":"A BigQuery subscription writes messages to a table with no code. Dataflow also works, but earns its place only when events need processing first."},
{"q":"What is a project?","options":["A container for resources, permissions, quotas and enabled APIs","A geographic area with several zones","The account that pays the invoice","A folder inside a bucket"],"answer":0,"why":"The billing account pays, and it can pay for several projects. An area with zones is a region."},
{"q":"You created a dataset in the US and now need it in the EU. What can you do?","options":["Change its location in the settings","Rename it","Create a new dataset in the EU and copy the data","Nothing, the data must be exported again from the source"],"answer":2,"why":"The location of a dataset is fixed at creation. You copy the data to a new dataset instead."},
{"q":"Which fact most strongly suggests batch and not streaming?","options":["The data is in CSV","There are two analysts","The report is read once each morning","The source is PostgreSQL"],"answer":2,"why":"Freshness decides between batch and streaming. The file format and the source database do not."}
]
```

```cards
[
{"q":"What usually sits in the middle of a Google Cloud data platform?","a":"BigQuery, because it is storage and SQL engine together."},
{"q":"Current name of Cloud Composer?","a":"Managed Service for Apache Airflow."},
{"q":"Current name of Dataplex Universal Catalog?","a":"Knowledge Catalog."},
{"q":"Dataflow or Managed Spark?","a":"Dataflow runs Apache Beam and is strong at streaming. Managed Spark suits existing Spark or Hadoop code."},
{"q":"First commands when permissions look wrong?","a":"gcloud auth list and gcloud config list, to check the account and the project."},
{"q":"Can you change the location of a bucket later?","a":"No. Create a new bucket and copy the data."},
{"q":"Workflows or Managed Airflow?","a":"Workflows for a short serverless chain. Airflow for many pipelines, backfills and a Python team."}
]
```

## Sources

- [Google Cloud overview](https://docs.cloud.google.com/docs/overview)
- [Compare AWS and Azure services to Google Cloud](https://docs.cloud.google.com/docs/get-started/aws-azure-gcp-service-comparison)
- [Managed Service for Apache Spark documentation](https://docs.cloud.google.com/managed-spark/docs)
- [Lakehouse introduction](https://docs.cloud.google.com/lakehouse/docs/introduction)
- [Pub/Sub Lite documentation and shutdown notice](https://docs.cloud.google.com/pubsub/lite/docs)
- [BigQuery locations](https://docs.cloud.google.com/bigquery/docs/locations)
