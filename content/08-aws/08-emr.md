---
title: EMR
level: advanced
minutes: 40
summary: Choose between EMR on EC2, EMR Serverless, EMR on EKS and Glue, then run a Spark job on EMR without wasting money.
---

## The problem

The click logs have grown to several terabytes a day. The Glue job still works, but you now need things that Glue makes hard: a particular Spark build, very large machines with fast local disks, a Trino engine for interactive SQL, and thirty jobs an hour that share the same machines.

Meanwhile the platform team is moving an old Hadoop cluster to the cloud. They have Hive scripts and Spark JARs that they do not want to rewrite.

**Amazon EMR** is AWS's platform for open-source big data engines: Spark, Hive, Trino, Flink, HBase and others. AWS packages tested versions together and adds faster builds of some engines. You get much more control than with Glue, and more responsibility.

## Three ways to run it

| | EMR on EC2 | EMR Serverless | EMR on EKS |
| --- | --- | --- | --- |
| You manage | A cluster of virtual machines | An application with limits | Jobs on your Kubernetes cluster |
| Engines | All of them | Spark and Hive | Mainly Spark |
| Control | Highest: machine types, disks, setup scripts | Worker size and Spark settings | Kubernetes rules |
| Idle cost | Yes, while the cluster runs | None, unless you keep warm workers | Your cluster's cost |
| Choose it when | Steady heavy load, special needs, several engines | Jobs come and go | The company already runs Kubernetes |

And Glue? Glue is close to EMR Serverless: both run Spark without servers. Glue comes with the visual editor, crawlers, bookmarks and connectors. EMR Serverless gives more choice of worker size and versions, and feels like ordinary `spark-submit`. If a small team runs a few dozen jobs, either is fine; use one and learn it well.

## Inside a cluster on EC2

```flow
{"title":"An EMR cluster on EC2","nodes":[
{"id":"you","label":"Step or spark-submit","col":0,"row":1,"detail":"A **step** is a unit of work you give to the cluster, such as one Spark job."},
{"id":"prim","label":"Primary node","col":1,"row":1,"detail":"Runs the managers: YARN ResourceManager and HDFS NameNode. If the only primary node dies, the cluster is lost. Three primary nodes give high availability."},
{"id":"core","label":"Core nodes","col":2,"row":0,"detail":"Run tasks **and** store HDFS blocks. Losing them can lose data, so Spot instances are risky here."},
{"id":"task","label":"Task nodes","col":2,"row":2,"detail":"Run tasks only and store no HDFS data. The right place for cheap **Spot** instances that AWS can take back."},
{"id":"s3","label":"S3 data lake","col":3,"row":1,"detail":"Input and output live here, not on the cluster. That is why the cluster can be deleted after the job."},
{"id":"cat","label":"Glue Data Catalog","col":3,"row":2,"detail":"Used as the Hive metastore, so that tables survive the cluster and Athena sees them too."}
],"edges":[["you","prim","submit"],["prim","core","assign tasks"],["prim","task","assign tasks"],["core","s3","read, write"],["task","s3","read, write"],["prim","cat","table info"]]}
```

The most important design decision is **transient or long-running**. A transient cluster starts, runs its steps and deletes itself. A long-running cluster serves people or many small jobs all day. Since data stays in S3, transient is the better default: every run begins clean, upgrades are easy, and nothing idles.

## Versions

An EMR **release** fixes the versions of all engines. At the time of writing, `emr-7.14.0` is the latest in the 7.x series and contains Spark 3.5.8, Trino 479, Flink 1.20 and Iceberg 1.10.1. EMR Serverless also offers a separate series, `emr-spark-8.x`, with Spark 4; `emr-spark-8.2.0` has Spark 4.1.3.

Spark 4 turns on strict ANSI SQL rules, as explained in the [Glue lesson](#/08-aws/04-glue). Test before moving.

## Worked example: a click job on EMR Serverless

The job turns raw clicks into one row per user and day. It overwrites only the day it processes, so a rerun is safe.

```python
import sys
from pyspark.sql import SparkSession, functions as F

run_date, raw, curated = sys.argv[1:4]

spark = (SparkSession.builder.appName("clicks-daily")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .getOrCreate())

clicks = (spark.read
          .schema("user_id string, page string, event_time string")
          .json(f"{raw}/clicks/dt={run_date}/"))

daily = (clicks
         .where(F.col("user_id").isNotNull())
         .groupBy("user_id")
         .agg(F.count("*").alias("views"),
              F.countDistinct("page").alias("pages"),
              F.max(F.when(F.col("page") == "/checkout", 1).otherwise(0)).alias("reached_checkout"))
         .withColumn("dt", F.lit(run_date)))

(daily.repartition(8)
      .write.mode("overwrite")
      .partitionBy("dt")
      .parquet(f"{curated}/clicks_daily/"))
spark.stop()
```

`dynamic` is vital. In the default `static` mode, the same line would delete **every** day in the target before writing this one.

Create an application once. The limits on it are your safety belt for cost.

```bash
aws emr-serverless create-application \
  --name analytics-spark \
  --type SPARK \
  --release-label emr-7.14.0 \
  --maximum-capacity '{"cpu":"200 vCPU","memory":"800 GB"}' \
  --auto-stop-configuration '{"enabled":true,"idleTimeoutMinutes":15}'
```

Then submit a run. The execution role is what the job uses to reach S3 and the catalog.

```bash
aws emr-serverless start-job-run \
  --application-id 00example1234567 \
  --execution-role-arn arn:aws:iam::123456789012:role/emr-clicks-job \
  --name clicks-2026-03-01 \
  --execution-timeout-minutes 60 \
  --job-driver '{
    "sparkSubmit": {
      "entryPoint": "s3://my-company-code/emr/clicks_daily.py",
      "entryPointArguments": ["2026-03-01", "s3://my-company-raw", "s3://my-company-curated"],
      "sparkSubmitParameters": "--conf spark.executor.cores=4 --conf spark.executor.memory=14g --conf spark.dynamicAllocation.maxExecutors=40"
    }
  }' \
  --configuration-overrides '{
    "monitoringConfiguration": {
      "s3MonitoringConfiguration": {"logUri": "s3://my-company-logs/emr/"}
    }
  }'
```

The trust policy of that role must name `emr-serverless.amazonaws.com`.

## The same job on a transient EC2 cluster

```bash
aws emr create-cluster \
  --name clicks-2026-03-01 \
  --release-label emr-7.14.0 \
  --applications Name=Spark \
  --service-role EMR_DefaultRole_V2 \
  --ec2-attributes InstanceProfile=emr-clicks-nodes,SubnetId=subnet-EXAMPLE \
  --instance-groups '[
    {"InstanceGroupType":"MASTER","InstanceType":"m7g.xlarge","InstanceCount":1},
    {"InstanceGroupType":"CORE","InstanceType":"r7g.2xlarge","InstanceCount":3},
    {"InstanceGroupType":"TASK","InstanceType":"r7g.2xlarge","InstanceCount":6,"Market":"SPOT"}]' \
  --log-uri s3://my-company-logs/emr/ \
  --steps Type=Spark,Name=clicks,ActionOnFailure=TERMINATE_CLUSTER,Args=[s3://my-company-code/emr/clicks_daily.py,2026-03-01,s3://my-company-raw,s3://my-company-curated] \
  --auto-terminate
```

Note that the command line still says `MASTER` for the primary node. `--auto-terminate` deletes the cluster after the last step. `ActionOnFailure=TERMINATE_CLUSTER` makes sure a failed step does not leave it running.

## Sizing without guessing

```steps
{"title":"A first size for a Spark job","steps":[
{"title":"Measure the input","text":"Say 600 GB of compressed JSON for the day. Check the number of files as well: gzip files cannot be split, so each is read by a single task."},
{"title":"Estimate tasks","text":"At about 128 MB per task, 600 GB is roughly 4,700 tasks.","code":"600 * 1024 / 128 = 4800"},
{"title":"Choose a target time","text":"Suppose a task takes 20 seconds and you want the read stage to last about 10 minutes. Each core can then do about 30 tasks."},
{"title":"Work out the cores","text":"4,800 tasks at 30 per core need about 160 cores: 40 executors with 4 cores each.","code":"4800 / 30 = 160 cores -> 40 executors"},
{"title":"Run, then correct","text":"Look at the Spark UI. Idle executors mean too many; spill to disk means too little memory; one very long task means skew."}
]}
```

The numbers above are an example calculation, not a benchmark. The point is to begin with a reason and then measure. See [Skew, memory and tuning](#/05-spark-databricks/07-skew-and-tuning).

## In production

**Managed scaling.** On EC2 clusters, EMR managed scaling adds and removes nodes between limits you set. AWS recommends the newest release for it.

**Spot instances.** They can cost far less but AWS may take them back with two minutes' notice. Put them on task nodes, allow several instance types with *instance fleets*, and keep results in S3.

**Auto-termination.** Give interactive clusters an auto-termination policy that stops them after an idle time. Forgotten clusters are a classic source of waste.

**One role per job.** On EC2, all jobs share the machines' instance profile unless you set up *runtime roles*. EMR Serverless uses a role for each job from the start.

**Logs.** Send logs to S3. After a transient cluster is gone, they are the only evidence left. EMR also offers a persistent Spark history view after termination.

**Private networks.** Run clusters in private subnets, with an S3 gateway endpoint so that terabytes do not flow through a NAT gateway.

> **Interview:** "Your nightly EMR job sometimes loses executors." Ask whether the lost nodes are Spot, core or task. Then check memory errors in the container logs. Lost Spot task nodes are normal, and Spark repeats their tasks. Lost core nodes with HDFS data are a design problem.

## Common mistakes

- **A cluster that runs all day for one job.** Symptom: high cost with low use. Fix: transient clusters or EMR Serverless.
- **Final data stored in HDFS.** Symptom: the results vanish with the cluster. Fix: write to S3, and use HDFS only for temporary data.
- **Spot on core or primary nodes.** Symptom: block loss or a cluster that dies suddenly. Fix: On-Demand for these, Spot for task nodes.
- **Overwrite deletes all partitions.** Symptom: after a run only one day is left. Fix: `partitionOverwriteMode=dynamic`, or a table format such as Iceberg.
- **Installing packages by hand on nodes.** Symptom: the job fails on newly added nodes. Fix: use a bootstrap action, a packaged Python environment, or a custom image.
- **No maximum capacity on a serverless application.** Symptom: a bad join grows to hundreds of workers. Fix: set `maximumCapacity` and `maxExecutors`.

## Practice

```exercise
{"task":"Choose Glue, EMR Serverless or EMR on EC2 for each case and give one reason:\n(a) 12 Spark jobs a day of 10 minutes each, a team of two.\n(b) A 24-hour Trino service for 80 analysts, with Hive and HBase next to it.\n(c) Existing spark-submit jobs that need workers with a lot of memory, running at irregular times.","hint":"Look at engines first, then at idle time, then at control.","solution":"(a) Glue (EMR Serverless is also fine): short jobs, small team, nothing to operate.\n(b) EMR on EC2: Trino and HBase are not available on EMR Serverless, and the load is steady all day.\n(c) EMR Serverless: spark-submit works nearly unchanged, worker size can be chosen, and no cost while idle.","lang":"text"}
```

```exercise
{"task":"A job reads 200 GB of splittable data. Tasks handle about 128 MB and take 15 seconds each. You want the read stage to finish in about 5 minutes. How many executors with 4 cores do you need?","hint":"Tasks first, then tasks per core in the time available, then cores.","solution":"Tasks: 200 * 1024 / 128 = 1600\nTasks per core: 300 s / 15 s = 20\nCores: 1600 / 20 = 80\nExecutors: 80 / 4 = 20","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"Which nodes are the best place for Spot instances?","options":["Primary nodes","Core nodes","Task nodes","All of them equally"],"answer":2,"why":"Task nodes hold no HDFS blocks, so losing one only repeats some tasks. Core nodes store data."},
{"q":"Why is a transient cluster usually the better default?","options":["Data is in S3, so the cluster can be deleted after the job","It gives faster networks","It needs no IAM role","It is the only type that supports Spark"],"answer":0,"why":"Storage and compute are separate. You pay only while work is running, and each run starts clean."},
{"q":"You need Trino and HBase. Which option fits?","options":["Glue","EMR Serverless","Lambda","EMR on EC2"],"answer":3,"why":"EMR Serverless supports Spark and Hive. The full set of engines is available on EC2 clusters."},
{"q":"mode overwrite with partitionBy deleted all older days. Why?","options":["S3 lost the files","Static overwrite mode clears the whole target first","The catalog was not refreshed","The job used Spot nodes"],"answer":1,"why":"Static is Spark's default. Dynamic mode replaces only the partitions present in the new data."},
{"q":"What is the safest limit against a runaway serverless job?","options":["A longer timeout","More warm workers","A maximum capacity on the application","A bigger driver"],"answer":2,"why":"Maximum capacity caps all jobs in the application. An execution timeout is a good second limit, not a longer one."}
]
```

```cards
[
{"q":"What does an EMR release label decide?","a":"The versions of all engines in the cluster or application, for example emr-7.14.0."},
{"q":"Difference between core and task nodes?","a":"Core nodes run tasks and store HDFS data. Task nodes only run tasks."},
{"q":"What is a step?","a":"A unit of work submitted to an EMR cluster, such as one Spark job."},
{"q":"Which engines does EMR Serverless run?","a":"Spark and Hive."},
{"q":"Where should table definitions live?","a":"In the Glue Data Catalog, so that they survive the cluster and other engines can use them."},
{"q":"Setting that makes overwrite replace only the written partitions?","a":"spark.sql.sources.partitionOverwriteMode=dynamic."}
]
```

## Sources

- [About Amazon EMR releases](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-release-components.html)
- [Amazon EMR release 7.14.0](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-7140-release.html)
- [What is Amazon EMR Serverless?](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/emr-serverless.html)
- [Understand node types in Amazon EMR](https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-master-core-task-nodes.html)
- [Instance types and best practices for Spot instances](https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-plan-instances-guidelines.html)
- [Using managed scaling in Amazon EMR](https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-managed-scaling.html)
