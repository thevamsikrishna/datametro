---
title: The AWS data map
level: beginner
minutes: 25
summary: Place the main AWS data services on one map and pick a sensible first design for a new pipeline.
---

## The problem

You join a small online shop. Orders live in a PostgreSQL database. The website writes click logs. The finance team wants a daily sales report, and the marketing team wants to know which pages lead to a purchase.

Somebody says "just do it on AWS". You open the AWS console and see more than two hundred services. At least five of them can run SQL. Three can move streaming data. Four can run Spark. Nothing tells you which one to open first.

The way out is to stop reading the list of services and start from the **jobs** that every data platform has to do. There are only a few: bring data in, store it, describe it, transform it, serve it, and run the whole thing safely. Each AWS service does one or two of these jobs.

## Words you need first

- **AWS account**: a container for your resources, your permissions and your bill. Companies usually have several, for example one for development and one for production.
- **Region**: a geographic area such as `us-east-1` (N. Virginia) or `ap-south-1` (Mumbai). Most data services live in one Region, and data stays there unless you copy it.
- **Availability Zone (AZ)**: one or more separate data centres inside a Region. Spreading over several AZs protects you from one building failing.
- **Managed service**: AWS runs the servers and the software. You configure it and use it.
- **Serverless**: a managed service where you never pick a server at all. Usually you are billed for use, not for waiting time.
- **ARN**: Amazon Resource Name, the unique name of a resource, such as `arn:aws:s3:::my-company-raw`.

## The map

Click each box to see its role. Read it from left to right.

```flow
{"title":"The AWS data map","nodes":[
{"id":"src","label":"Sources","col":0,"row":1,"detail":"The shop database, website logs, partner files and SaaS applications. You normally do not control how these behave."},
{"id":"dms","label":"DMS / zero-ETL","col":1,"row":0,"detail":"Copies databases. **DMS** does a full load and then follows changes. **Zero-ETL integrations** do the same for supported sources straight into a target such as Redshift."},
{"id":"stream","label":"Kinesis / MSK","col":1,"row":1,"detail":"Carries events continuously. **Kinesis Data Streams** is the AWS-native choice. **MSK** is managed Apache Kafka."},
{"id":"s3","label":"S3 data lake","col":2,"row":1,"detail":"Cheap, durable object storage. The centre of nearly every AWS data platform. Raw, cleaned and final data all live here."},
{"id":"cat","label":"Glue Data Catalog","col":2,"row":0,"detail":"The list of tables: names, columns, partitions and where the files are. Athena, Glue, EMR and Redshift all read it."},
{"id":"proc","label":"Glue / EMR / Lambda","col":3,"row":1,"detail":"The compute that transforms data. **Lambda** for small tasks, **Glue** for serverless Spark, **EMR** for more control over Spark, Trino, Hive and Flink."},
{"id":"athena","label":"Athena","col":4,"row":0,"detail":"SQL directly on files in S3, with nothing to run or size."},
{"id":"rs","label":"Redshift","col":4,"row":1,"detail":"A data warehouse for many users, heavy joins and fast dashboards."},
{"id":"bi","label":"Quick Sight","col":5,"row":1,"detail":"Dashboards. The service was called QuickSight; the documentation now names it Quick Sight, a feature of AWS Quick."},
{"id":"orch","label":"Step Functions / MWAA","col":3,"row":2,"detail":"Runs the steps in order, retries failures and records what happened."},
{"id":"gov","label":"IAM, Lake Formation, KMS","col":2,"row":2,"detail":"Who may do what, which rows and columns they may see, and which key encrypts the data."}
],"edges":[["src","dms","tables"],["src","stream","events"],["dms","s3"],["stream","s3"],["s3","proc","read"],["proc","athena","tables"],["proc","rs","load"],["athena","bi"],["rs","bi"],["cat","s3","describes"],["orch","proc","starts"],["gov","s3","protects"]]}
```

Notice that S3 sits in the middle. Storage and compute are separate: files stay in S3 while different engines come and go. That is why you can start with Athena and add EMR later without moving anything.

## Choosing between services that look the same

Beginners lose the most time here. Use the first column to describe your need, then read across.

| Your need | Start with | Move to | When you move |
| --- | --- | --- | --- |
| Run SQL on files now and then | Athena | Redshift | Many people query all day and expect quick answers |
| Transform gigabytes to terabytes | Glue | EMR | You need special tuning, other engines, or long-running clusters |
| Tiny job, a few minutes | Lambda | Glue | It needs more than 30 minutes or 10 GB of memory |
| Carry events | Kinesis Data Streams | MSK | You already use Kafka tools or need the Kafka protocol |
| Order the steps | Step Functions | MWAA | You have many Python-defined workflows or an Airflow team |
| Copy a database | Zero-ETL, if your source and target are supported | DMS | You need S3 as the target, or an unsupported pair |

This is a starting point, not a law. Each later lesson explains the trade-off.

## Names that changed

Tutorials on the internet use old names. These are the ones that confuse people most:

- **Kinesis Data Firehose** is now **Amazon Data Firehose**.
- **Kinesis Data Analytics** for Flink is now **Amazon Managed Service for Apache Flink**. The separate *SQL applications* version was discontinued; AWS announced it would delete those applications from January 27, 2026.
- **QuickSight** is now **Quick Sight**, inside AWS Quick.
- **AWS Lambda functions** of the classic kind are called **Event Functions** in the current documentation, because Lambda has gained other kinds.

> **Tip:** Before you follow a blog post, look for the same page on `docs.aws.amazon.com` and check that the service is still open to new customers.

## Worked example: a first design for the shop

The shop has about 5 GB of new data a day, two analysts and one data engineer. Follow the reasoning, not just the answer.

```steps
{"title":"From requirement to design","steps":[
{"title":"How fresh must it be?","text":"Finance reads the report at 8 a.m. Daily is enough. That removes Kinesis, MSK and Flink from the design for now."},
{"title":"How does data arrive?","text":"A nightly export of orders goes to S3. The website already writes log files, so those are copied to S3 as well."},
{"title":"How big is the transformation?","text":"5 GB a day is small for Spark, but it joins several tables and will grow. One Glue job is enough. An EMR cluster would sit idle most of the day."},
{"title":"Who reads it?","text":"Two analysts who write SQL. Athena needs no server and is billed by use. Redshift can wait until there are many users."},
{"title":"What runs it?","text":"Three steps in a line: check the files, run the Glue job, check the result. Step Functions fits. A permanently running Airflow environment does not pay off for three steps."}
]}
```

The first look at an account from the command line is usually this. The AWS CLI (command line interface) must already be signed in.

```bash
# Who am I, and in which account?
aws sts get-caller-identity

# What is already here?
aws s3 ls
aws glue get-databases --query "DatabaseList[].Name"
aws athena list-work-groups --query "WorkGroups[].Name"
```

Example output of the first command:

```json
{
  "UserId": "AROAEXAMPLEID:student",
  "Account": "123456789012",
  "Arn": "arn:aws:sts::123456789012:assumed-role/DataEngineerDev/student"
}
```

Make `get-caller-identity` a habit. Many "permission" problems are really "wrong account" or "wrong role" problems.

## In production

**Several accounts.** Real companies separate development, test and production into different AWS accounts. A mistake in development then cannot delete production data. AWS Organizations groups the accounts.

**Everything as code.** Clicking in the console is fine for learning. In a team, buckets, roles and jobs are written in Terraform, CloudFormation or CDK and reviewed like any other code. See [Infrastructure as code with Terraform](#/07-orchestration-quality/09-terraform).

**One Region by default.** Keep the bucket, the compute and the warehouse in the same Region. Moving data between Regions adds delay and is billed. Choose another Region only for a clear reason such as law, users or disaster recovery.

**Quotas.** Every service has limits, called service quotas, for each account and Region. Some can be raised on request, and new accounts may start lower. Check them before a launch, not during it.

**Interactive workspaces.** Larger teams may use Amazon SageMaker Unified Studio, one workspace over Athena, Glue, EMR and Redshift. It does not replace those services, so learning them separately still pays off.

> **Interview:** "Why did you choose Glue and not EMR?" A good answer names the workload, the team and the trade-off. "Glue, because we had one daily job, no cluster skills, and no need for custom engines" beats "Glue is serverless".

## Common mistakes

- **Starting with the biggest tool.** Symptom: a cluster runs all day for a ten-minute job. Fix: write down data size, freshness and number of users first, then choose.
- **Resources in different Regions.** Symptom: a bucket is not where the job expects it, or you see an unexpected data transfer charge. Fix: set one default Region and check it in every command.
- **Using the root user.** Symptom: everyone shares the login that created the account. Fix: lock the root user away with multi-factor authentication and use roles for daily work.
- **Leaving learning resources running.** Symptom: a surprise bill from an idle cluster, warehouse or NAT gateway. Fix: create a budget alert on day one and delete things at the end of each session.
- **Following an old tutorial.** Symptom: a menu or service does not exist. Fix: check the current documentation and the list of changed names above.

## Practice

```exercise
{"task":"A hospital group has 40 clinics. Each sends one CSV file per night (about 200 MB in total). Three analysts need SQL access by 7 a.m. Patient names must be hidden from two of them. Pick a service for ingest storage, transformation, SQL, orchestration and access control, and give one reason for each.","hint":"Is there anything here that needs streaming or a cluster? Which service on the map controls columns?","solution":"Storage: S3, because files arrive as files and must be kept.\nTransformation: Glue (or even Lambda, since 200 MB is small). Glue leaves room to grow.\nSQL: Athena, because three users do not justify a warehouse.\nOrchestration: Step Functions, because it is a short, linear flow.\nAccess control: Lake Formation, to hide the name column from two analysts.\nNot needed: Kinesis, MSK, EMR, Redshift.","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"Which service holds table names, columns and file locations for the data lake?","options":["Amazon S3","Glue Data Catalog","AWS KMS","Athena workgroup"],"answer":1,"why":"The Glue Data Catalog stores metadata. S3 is tempting, but S3 only stores the files and knows nothing about columns."},
{"q":"An analyst runs a few SQL queries a week on files in S3. What is the simplest choice?","options":["Athena","An EMR cluster","A Redshift provisioned cluster","MSK"],"answer":0,"why":"Athena has nothing to run or size and is billed by use. Redshift works too, but it is more than this light use needs."},
{"q":"What does it mean that storage and compute are separate?","options":["Files are encrypted twice","Each query makes a copy of the data","Files stay in S3 while different engines can read them","Compute must be in another Region"],"answer":2,"why":"Several engines can read the same S3 files, and you can stop an engine without losing data."},
{"q":"A blog tells you to create a Kinesis Data Analytics SQL application. What should you do?","options":["Create it in another Region","Ask for a quota increase","Use Lambda with a 24-hour timeout","Look for the replacement, because SQL applications were discontinued"],"answer":3,"why":"AWS discontinued SQL applications and points to Managed Service for Apache Flink. A quota increase cannot bring back a closed service."},
{"q":"Which fact most strongly suggests batch and not streaming?","options":["The data is in CSV","The report is read once each morning","There are two analysts","The source is PostgreSQL"],"answer":1,"why":"Freshness decides between batch and streaming. The file format and the source database do not."}
]
```

```cards
[
{"q":"What is a Region?","a":"A geographic area where AWS runs its services, made of several Availability Zones."},
{"q":"What is an ARN?","a":"Amazon Resource Name: the unique name of an AWS resource."},
{"q":"Which three services usually do the transformation work?","a":"Lambda for small tasks, Glue for serverless Spark, EMR for more control and more engines."},
{"q":"Athena or Redshift: which for many users all day?","a":"Redshift. Athena suits occasional or unpredictable queries."},
{"q":"New name of Kinesis Data Firehose?","a":"Amazon Data Firehose."},
{"q":"First command when permissions look wrong?","a":"aws sts get-caller-identity, to check the account and role you are using."}
]
```

## Sources

- [Choosing an AWS analytics service](https://docs.aws.amazon.com/decision-guides/latest/decision-guides/analytics-on-aws-how-to-choose.html)
- [What is Amazon Data Firehose?](https://docs.aws.amazon.com/firehose/latest/dev/what-is-this-service.html)
- [Kinesis Data Analytics for SQL Applications discontinuation](https://docs.aws.amazon.com/kinesisanalytics/latest/dev/discontinuation.html)
- [What is AWS Quick?](https://docs.aws.amazon.com/quick/latest/userguide/what-is.html)
- [Lambda quotas](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html)
