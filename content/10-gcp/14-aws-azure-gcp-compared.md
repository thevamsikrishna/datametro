---
title: AWS, Azure and Google Cloud side by side
level: intermediate
minutes: 35
summary: Translate what you know from one cloud to the others, see where the match is not exact, and choose a cloud with good reasons.
---

## The problem

You learned data engineering on AWS. Now a job advert says "Azure or Google Cloud", and in the interview somebody asks: "What is the Google version of Redshift?"

You answer "BigQuery", and that is right. Then comes the second question: "So how would you choose the node type?" In BigQuery there are no nodes. The names match, but the habits do not.

This lesson gives you the translation table, and also the places where a direct translation leads you wrong.

## The same six jobs everywhere

All three clouds do the same jobs. If you know the job, a new name is only a name.

```flow
{"title":"One pipeline, three clouds","nodes":[
{"id":"src","label":"Sources","col":0,"row":0,"detail":"Databases, applications and files. The same in every cloud."},
{"id":"ing","label":"Bring in","col":1,"row":0,"detail":"**AWS:** Kinesis or MSK for events, DMS for databases. **Azure:** Event Hubs, and Data Factory or Fabric mirroring. **Google Cloud:** Pub/Sub or Managed Service for Apache Kafka, and Datastream."},
{"id":"sto","label":"Store files","col":2,"row":0,"detail":"**AWS:** Amazon S3. **Azure:** Data Lake Storage Gen2, which is Blob Storage with real folders, or OneLake in Fabric. **Google Cloud:** Cloud Storage."},
{"id":"tra","label":"Transform","col":3,"row":0,"detail":"**AWS:** Glue and EMR. **Azure:** Azure Databricks and Spark in Fabric. **Google Cloud:** BigQuery SQL, Managed Service for Apache Spark (formerly Dataproc) and Dataflow."},
{"id":"ser","label":"Serve","col":4,"row":0,"detail":"**AWS:** Redshift and Athena. **Azure:** Fabric Data Warehouse, Synapse, Databricks SQL. **Google Cloud:** BigQuery."},
{"id":"bi","label":"Show","col":5,"row":0,"detail":"**AWS:** Amazon Quick Sight. **Azure:** Power BI. **Google Cloud:** Looker. Any of them can usually read from the other clouds too."},
{"id":"orc","label":"Run in order","col":2,"row":1,"detail":"**AWS:** Step Functions and MWAA. **Azure:** Data Factory pipelines and Airflow jobs in Fabric. **Google Cloud:** Workflows and Managed Service for Apache Airflow (formerly Cloud Composer)."},
{"id":"gov","label":"Protect and describe","col":3,"row":1,"detail":"**AWS:** IAM, Lake Formation, Glue Data Catalog. **Azure:** Entra ID with role-based access control, Microsoft Purview. **Google Cloud:** IAM and Knowledge Catalog (formerly Dataplex Universal Catalog)."}
],"edges":[["src","ing"],["ing","sto"],["sto","tra"],["tra","ser"],["ser","bi"],["orc","tra","starts"],["gov","ser","protects"]]}
```

## The translation table

| Job | AWS | Azure | Google Cloud |
| --- | --- | --- | --- |
| Object storage | S3 | Data Lake Storage Gen2 | Cloud Storage |
| Warehouse | Redshift | Fabric Data Warehouse, Synapse dedicated SQL pool | BigQuery |
| SQL on files | Athena | Synapse serverless SQL pool, Fabric SQL analytics endpoint | BigQuery external and Iceberg tables |
| Spark | Glue, EMR | Azure Databricks, Fabric Spark | Managed Service for Apache Spark |
| Event stream | Kinesis Data Streams | Event Hubs | Pub/Sub |
| Kafka | Amazon MSK | Event Hubs, Kafka endpoint | Managed Service for Apache Kafka |
| Stream processing | Managed Service for Apache Flink | Stream Analytics, Databricks | Dataflow |
| Database copy (CDC) | DMS, zero-ETL integrations | Data Factory, Fabric mirroring | Datastream |
| Workflow | Step Functions | Data Factory pipelines, Logic Apps | Workflows |
| Managed Airflow | MWAA | Apache Airflow jobs in Fabric | Managed Service for Apache Airflow |
| Small code on events | Lambda, EventBridge | Azure Functions, Event Grid | Cloud Run functions, Eventarc |
| Secrets | Secrets Manager | Key Vault | Secret Manager |
| Catalog and rules | Glue Data Catalog, Lake Formation | Microsoft Purview | Knowledge Catalog |

A row means "used for the same job". It does not mean "works the same way". **Databricks** and **Snowflake** run on all three clouds. A company that uses them has less to translate.

## Where the match is not exact

**The warehouse.** This is the largest difference in daily work.

| | Redshift | Fabric Data Warehouse / Synapse | BigQuery |
| --- | --- | --- | --- |
| What you size | Nodes, or base capacity in Redshift Serverless | Fabric capacity / warehouse units in a dedicated pool | Nothing on-demand, or slots |
| You pay for | Time while it runs | Capacity / time while the pool runs | Bytes read, or slots over time |
| Main layout tool | Distribution and sort keys | Fabric does most itself / distribution and partitions | Partitions and clustering |

So a wide `SELECT *` on a Redshift cluster is slow, but the cluster costs the same. In BigQuery on-demand, the same habit goes straight to the bill. The other way round, a forgotten Redshift cluster or Synapse pool costs money all weekend, while BigQuery on-demand charges only for storage. **Athena** and **Synapse serverless** also charge by the data processed, so BigQuery habits fit there.

**The event stream.** Kinesis in provisioned mode has shards that you count. It also has an on-demand mode. Event Hubs has partitions, and capacity that you choose. Both let readers keep their own position and read again, like Kafka. Pub/Sub has none of these to size. It tracks each message for each subscription, and gives order only for each ordering key.

| | Kinesis | Event Hubs | Pub/Sub |
| --- | --- | --- | --- |
| Kept by default | 24 hours | Depends on the tier and your setting | 7 days without an ack |
| Longest | 365 days | 7 days in Standard, 90 in Premium and Dedicated | 31 days |

**Folders in storage.** S3 general purpose buckets and normal Cloud Storage buckets have only names with slashes in them. Data Lake Storage Gen2 has real folders, and can rename one in a single step. Cloud Storage offers this too, if you turn on the hierarchical namespace when you create the bucket.

**Who may do what.**

| | AWS | Azure | Google Cloud |
| --- | --- | --- | --- |
| Main container | Account | Subscription, with resource groups | Project |
| Permission is | A policy document on an identity or resource | A role given to a person at a scope | A role given to a person on a resource |
| Flows down from above? | No. Organization policies only set the limits | Yes | Yes |
| Identity for a job | IAM role | Managed identity | Service account |

The trap: on AWS, access in one account gives nothing in another by itself. On Azure and Google Cloud, a role on a high level reaches **everything** below it. An AWS engineer who gives a role at the folder level "to save time" opens far more than expected.

## Worked example: move one design

The shop has this on AWS: DMS copies orders to S3, Glue cleans them, Redshift serves them, Step Functions runs it all. What would you build elsewhere?

```steps
{"title":"Translate the job, not the name","steps":[
{"title":"Write down the need","text":"Orders at most one hour old. 20 GB a day. Eight analysts with SQL. One engineer. Nothing here says Spark or Redshift."},
{"title":"Google Cloud","text":"Datastream writes straight into BigQuery. Dataform builds the tables with SQL. A copy of Glue would be a Spark job, but SQL is enough here. Fewer parts than the original."},
{"title":"Azure","text":"Fabric mirroring brings the database into OneLake, a Fabric pipeline starts the SQL or Spark step, and Power BI reads the warehouse. If the company already uses Databricks: Data Factory, Data Lake Storage and Azure Databricks."},
{"title":"Keep what is portable","text":"SQL models, tests, Parquet or Iceberg files and Airflow DAGs can move with changes. IAM policies, Step Functions files and alarms must be written again."},
{"title":"Test with real data","text":"Run both for two weeks. Compare row counts, totals and cost for each day before you switch."}
]}
```

The lesson in the second step matters most. A **one-to-one copy** would have given you a Spark job that nobody needs.

SQL differs a little too. The same question, "revenue per day for the last seven days":

```sql
-- Amazon Redshift
SELECT TRUNC(order_ts) AS day, SUM(amount) AS revenue
FROM sales.orders
WHERE order_ts >= DATEADD(day, -7, CURRENT_DATE)
GROUP BY 1;

-- Fabric Data Warehouse and Azure Synapse (T-SQL)
SELECT CAST(order_ts AS date) AS day, SUM(amount) AS revenue
FROM sales.orders
WHERE order_ts >= DATEADD(day, -7, CAST(GETDATE() AS date))
GROUP BY CAST(order_ts AS date);

-- BigQuery (GoogleSQL)
SELECT DATE(order_ts) AS day, SUM(amount) AS revenue
FROM `shop-prod.sales.orders`
WHERE order_ts >= TIMESTAMP(DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY))
GROUP BY day;
```

The idea is the same. The functions for dates are where most of the rewriting happens. If you use dbt, its macros hide a part of it.

## How to choose a cloud

Most of the time you do not choose: the company already has one. If you may choose, ask in this order.

1. **Where is the data now?** Moving data out of a cloud costs money and time. This often decides alone.
2. **What does the team know?** A good team on a familiar cloud beats a slightly better service on a strange one.
3. **What must it connect to?** Microsoft 365 and Power BI pull towards Azure. Google Ads and Analytics have direct paths into BigQuery. A product that already runs on AWS pulls towards AWS.
4. **What does the law say?** Check that every service you need exists in the required region, and that contracts and certificates fit.
5. **What does a real test cost?** Build one real pipeline in two clouds. Compare measured cost, not price lists.

Each has honest strengths. AWS offers a very wide choice of services, with more parts that you connect yourself. Azure fits companies that live in the Microsoft world, but its data products overlap and are moving towards Fabric. Google Cloud makes analytics simple with BigQuery, but much depends on that one service.

> **Tip:** Learn one cloud well, and one more well enough to translate. In interviews, depth in one plus a clear head about the others is stronger than three thin lists of names.

## Names that changed

Old names stay in job adverts for years. Know both.

| Cloud | Old name | Current name |
| --- | --- | --- |
| Google Cloud | Dataproc | Managed Service for Apache Spark |
| Google Cloud | Cloud Composer | Managed Service for Apache Airflow |
| Google Cloud | Dataplex Universal Catalog | Knowledge Catalog |
| Google Cloud | Cloud Functions | Cloud Run functions |
| Azure | Azure Active Directory | Microsoft Entra ID |
| AWS | Kinesis Data Firehose | Amazon Data Firehose |
| AWS | Kinesis Data Analytics for Apache Flink | Managed Service for Apache Flink |

On Azure, a direction also changed. Data Factory's own managed Airflow takes no new instances since January 1, 2026; new ones are created as Airflow jobs in Fabric. And the Synapse documentation now points newcomers to Fabric Data Warehouse.

## In production

**More than one cloud.** It happens after a merger, or because one team needs one service. It brings two sets of permissions, two bills and slow, paid traffic between them. Do it for a clear reason, not "to be independent".

**Keep the exits open cheaply.** Store data in open formats such as Parquet and [Iceberg](#/04-modeling-warehousing/08-table-formats). Keep logic in SQL and Python under Git. Describe resources in [Terraform](#/07-orchestration-quality/09-terraform). The tool is the same in all clouds, but the resource files are not.

**No keys between clouds.** A job on AWS that reads from Google Cloud should use *Workload Identity Federation*, not a key file. See [IAM on Google Cloud](#/10-gcp/02-gcp-iam).

> **Interview:** "Which cloud is best?" Do not name a winner. Name the questions: where is the data, what does the team know, what must it connect to. Then give one example where each cloud would win.

## Common mistakes

- **Translating names, not needs.** Symptom: a Spark job on Google Cloud that only joins two tables. Fix: start from the requirement again.
- **Taking cost habits along.** Symptom: high BigQuery bills from `SELECT *`, or an idle Redshift cluster. Fix: first learn what each service charges for.
- **Roles at a high level.** Symptom: a test account can read production. Fix: remember that roles flow down on Azure and Google Cloud.
- **Forgetting the traffic.** Symptom: a daily copy between clouds is a large line on the bill. Fix: compute where the data is, and move only results.
- **Learning from old tables.** Symptom: you plan with a service that takes no new customers. Fix: check the current documentation of each service you name.

## Practice

```exercise
{"task":"An advert asks for: 'Azure Data Factory, ADLS Gen2, Databricks, Synapse, Key Vault, Purview'. You know AWS. Write for each the AWS service that you would name in the interview, and one honest difference.","hint":"Do not claim that they are equal. One sentence for each difference is enough.","solution":"Data Factory: like Glue connections plus Step Functions. Difference: mostly built in a visual editor, with many ready connectors.\nADLS Gen2: like S3. Difference: real folders, and access lists on folders.\nDatabricks: like EMR or Glue for Spark, and it also runs on AWS. Difference: a full platform with notebooks, jobs and a catalog.\nSynapse: like Redshift (dedicated pool) and Athena (serverless pool) under one name. New projects often look at Fabric.\nKey Vault: like Secrets Manager plus KMS. It holds secrets, keys and certificates.\nPurview: like Glue Data Catalog plus parts of Lake Formation. It focuses on finding and classifying data; access to files is mostly set elsewhere.","lang":"text"}
```

```exercise
{"task":"A company has its shop on AWS and its marketing data in Google Analytics and Google Ads. 5 GB of orders a day, 300 GB of marketing events a day. They want one place for analysis. Where would you put it, and why?","hint":"Which data is larger? Which direction moves less data?","solution":"BigQuery on Google Cloud is a good first answer. The large data set already has a direct path there, and only 5 GB of orders a day must leave AWS.\nMove the orders as compressed Parquet once a day or hour (BigQuery Data Transfer Service or Storage Transfer Service), with a read-only role.\nWhat would change the answer: the team knows only AWS, orders must be fresh within seconds, or the law forbids it. Then bring only daily marketing totals to AWS.","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"Which pair does the same job?","options":["Pub/Sub and Redshift","Datastream and Power BI","Event Hubs and Kinesis Data Streams","Knowledge Catalog and Lambda"],"answer":2,"why":"Both carry event streams. The others belong to different jobs."},
{"q":"You move from a Redshift cluster to BigQuery on-demand. Which habit now costs money directly?","options":["Selecting all columns of a wide table","Leaving the warehouse idle at night","Using too few nodes","Choosing a wrong distribution key"],"answer":0,"why":"On-demand queries are billed by bytes read. There are no nodes, no distribution keys and no idle compute."},
{"q":"A role is given on a Google Cloud folder. Who gets access to what?","options":["Nobody, until each project confirms it","Only to the folder's settings","Only to new projects","The person gets it on all projects in the folder"],"answer":3,"why":"Roles flow down in Google Cloud, and in Azure too. AWS accounts have no such inheritance of access."},
{"q":"Which work must usually be written again when you change the cloud?","options":["Parquet files","Permission policies","The SQL ideas in your models","Python functions without cloud libraries"],"answer":1,"why":"Each cloud has its own model for access. Files and plain code move much more easily."},
{"q":"What should you ask first when a company may choose a cloud freely?","options":["Which has the longest list of services?","Which has the lowest price for one virtual machine?","Where is the data now, and what does the team know?","Which was founded first?"],"answer":2,"why":"Moving data and learning a new platform usually cost more than small price differences."}
]
```

```cards
[
{"q":"S3 in Azure and Google Cloud?","a":"Data Lake Storage Gen2 and Cloud Storage."},
{"q":"MWAA in Azure and Google Cloud?","a":"Apache Airflow jobs in Fabric, and Managed Service for Apache Airflow."},
{"q":"IAM role for a job: what is it in Azure and Google Cloud?","a":"A managed identity, and a service account."},
{"q":"AWS account in Azure and Google Cloud?","a":"Roughly a subscription, and a project."},
{"q":"Do roles flow down to lower levels?","a":"In Azure and Google Cloud, yes. AWS organization policies only set limits, they give nothing."},
{"q":"Dataflow in AWS and Azure?","a":"Nearest: Managed Service for Apache Flink, and Stream Analytics."},
{"q":"What does 'translate the job, not the name' mean?","a":"Start again from the need. A one-to-one copy of services often brings parts that you do not need."}
]
```

## Sources

- [Compare AWS and Azure services to Google Cloud](https://docs.cloud.google.com/docs/get-started/aws-azure-gcp-service-comparison)
- [Choosing an AWS analytics service](https://docs.aws.amazon.com/decision-guides/latest/decision-guides/analytics-on-aws-how-to-choose.html)
- [AWS policy evaluation logic](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic.html)
- [Azure: choose an analytical data store](https://learn.microsoft.com/en-us/azure/architecture/data-guide/technology-choices/analytical-data-stores)
- [Azure role-based access control](https://learn.microsoft.com/en-us/azure/role-based-access-control/overview)
- [Microsoft Fabric overview](https://learn.microsoft.com/en-us/fabric/fundamentals/microsoft-fabric-overview)
