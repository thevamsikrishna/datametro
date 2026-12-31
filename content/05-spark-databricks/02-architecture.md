---
title: Driver, executors, jobs, stages and tasks
level: intermediate
minutes: 35
summary: Follow one Spark program from your code to the tasks on each machine, and predict how many stages and tasks it creates.
---

## The problem

Your nightly orders job fails with a message like this:

```text
Job aborted due to stage failure: Task 37 in stage 4.0 failed 4 times,
most recent failure: Lost task 37.3 in stage 4.0 (TID 912) (10.0.3.17 executor 6)
```

A colleague asks: was it the driver or an executor? Which part of the code was stage 4? Do we need more memory, and on which machine?

You cannot answer without a map of how Spark runs a program. The words in that message, **job, stage, task, executor**, are the map. Once you know them, logs and the Spark UI become readable.

## The processes: driver, executors, cluster manager

A running Spark program is called an **application**. It is made of separate processes on several machines.

```flow
{"title":"One Spark application","nodes":[{"id":"driver","label":"Driver","col":0,"row":1,"detail":"The process that runs your main program. It holds the SparkSession, builds the plan, splits it into tasks and tracks them. There is one per application. If it dies, the application dies."},{"id":"cm","label":"Cluster manager","col":1,"row":0,"detail":"Hands out machines or containers. Spark works with its own standalone manager, Hadoop YARN and Kubernetes. Databricks and other managed services do this part for you."},{"id":"e1","label":"Executor 1 (4 cores)","col":2,"row":0,"detail":"A process on a worker machine. It runs tasks and holds cached data and shuffle files. With 4 cores it runs 4 tasks at once."},{"id":"e2","label":"Executor 2 (4 cores)","col":2,"row":1,"detail":"Same job, different machine. Each application has its own executors; they are not shared between applications."},{"id":"e3","label":"Executor 3 (4 cores)","col":2,"row":2,"detail":"If this one is lost, the driver sends its unfinished tasks to the others and rebuilds lost data."},{"id":"store","label":"Cloud storage","col":3,"row":1,"detail":"Executors read and write data directly. The data does not pass through the driver, unless you call `collect()`."}],"edges":[["driver","cm","asks for executors"],["cm","e1","starts"],["driver","e2","sends tasks"],["driver","e3","sends tasks"],["e1","store","reads and writes"],["e2","store","reads and writes"],["e3","store","reads and writes"]]}
```

Think of a restaurant kitchen. The **driver** is the head chef: reads the order, breaks it into jobs, says who does what. It does not cook. The **executors** are the cooks. The **cluster manager** is the staffing agency that supplies cooks.

Two consequences matter daily:

- Your Python code outside Spark operations runs **on the driver only**. A `for` loop over a Python list uses one core of one machine.
- Anything that brings rows to the driver, such as `collect()` or `toPandas()`, must fit in the driver's memory. By default Spark also stops results over 1 GB in total (`spark.driver.maxResultSize`).

**Deploy mode** says where the driver lives. In **client** mode it runs where you launched the program, such as your laptop or a notebook server. In **cluster** mode it runs inside the cluster. Scheduled jobs usually use cluster mode, so that closing a laptop does not kill the job.

## The work: job, stage, task

Now the logical side. Your code becomes work in three sizes.

- A **job** is started by an **action**: an operation that needs a real result, such as `write`, `count` or `show`.
- A **stage** is a run of steps that can be done without moving data between machines. A shuffle ends one stage and starts the next.
- A **task** is one stage's work on **one partition**. It is the smallest unit. One task normally uses one core.

So an application contains jobs, a job contains stages, and a stage contains tasks. The number of tasks in a stage equals its number of partitions.

Operations that need no movement, such as `filter`, `select` and `withColumn`, are **narrow**. Each output partition depends on one input partition. Operations that need rows from other partitions, such as `groupBy`, most joins, `distinct` and `orderBy`, are **wide**. Wide means shuffle, and shuffle means a new stage.

## Worked example: count the stages and tasks

```python
paid = (
    spark.read.parquet("s3://my-company-raw/orders/")   # 10 GB
    .filter("status = 'PAID'")                          # narrow
    .withColumn("day", F.to_date("order_ts"))            # narrow
    .groupBy("day", "country")                           # wide
    .agg(F.sum("amount").alias("sales"))
)
paid.write.mode("overwrite").parquet("s3://my-company-curated/daily_sales/")
```

Let us predict. Assume 3 executors with 4 cores each, so 12 tasks can run at once.

1. **Reading.** Spark packs file data into partitions of up to 128 MB (`spark.sql.files.maxPartitionBytes`). 10 GB is 10,240 MB, and 10,240 / 128 = 80. Expect about 80 tasks in the first stage. The exact number depends on file sizes and layout.
2. **First stage.** Read, filter, add the day, and make partial totals. All in one stage, because nothing moves. 80 tasks on 12 cores is 7 waves.
3. **Shuffle.** Rows for the same day and country are sent to the same partition. The default is 200 shuffle partitions (`spark.sql.shuffle.partitions`).
4. **Second stage.** Add the partial totals and write. The plan says 200 tasks, but the totals here are tiny. **Adaptive Query Execution** (AQE, on by default) sees the true sizes after the first stage and merges small partitions, so you may see far fewer tasks.

```steps
{"title":"From your code to the tasks","steps":[{"title":"Build the plan","text":"Reading, filtering and grouping only describe work. The driver checks column names and builds a plan. No orders are processed yet."},{"title":"Action","text":"`write` needs a result, so the driver optimises the plan and starts a **job**."},{"title":"Cut into stages","text":"The driver walks through the plan and cuts it at each shuffle. This query needs two stages. With AQE the UI may show them as more than one job, because Spark stops after the shuffle to look at the real sizes."},{"title":"Create tasks","text":"Stage one gets one task per input partition, about 80. Each task carries the same instructions for a different slice."},{"title":"Schedule","text":"The driver gives a task to each free core, close to the data if possible. When a core is free it gets the next task."},{"title":"Shuffle files","text":"Each task in stage one writes its output to the executor's local disk, arranged by target partition."},{"title":"Next stage","text":"Stage two starts when stage one is complete. Its tasks fetch their share from every executor, finish the totals and write the files."}]}
```

> **Tip:** A stage is finished only when its slowest task is finished. Twelve cores do not help if one task has ten times more data than the rest. That is called skew, and [a later lesson](#/05-spark-databricks/07-skew-and-tuning) deals with it.

## What happens when something fails

- **A task fails.** Spark tries it again, on another executor if it can. After 4 failed attempts of the same task (`spark.task.maxFailures`), the stage and the job fail. That is the "failed 4 times" in the message above. When the same task fails every time, suspect its data or a repeated shortage, and look at the **task's own error**, not only the last line.
- **An executor is lost.** Its tasks go elsewhere. Shuffle files that were on it may be gone, so Spark re-runs the earlier tasks that made them. You will see an old stage run again.
- **The driver dies.** The application is over. No second driver takes over; your scheduler has to start the job again.

Now the opening questions have answers. The failure was in an executor (number 6), in task 37 of stage 4. The Spark UI shows which operation stage 4 was, and the executor log shows why it failed.

## Sizing words you will meet

| Setting | Meaning | Default |
|---|---|---|
| `spark.executor.memory` | Memory (heap) per executor | 1 GB |
| `spark.executor.memoryOverhead` | Extra memory outside the heap, needed by Python too | 10% of executor memory, at least 384 MB (40% for Python jobs on Kubernetes) |
| `spark.executor.cores` | Tasks at the same time per executor | 1 on YARN, all cores in standalone |
| `spark.driver.memory` | Memory for the driver | 1 GB |

Tasks in one executor **share** its memory. An executor with 16 GB and 8 cores gives each task roughly half of what the same executor with 4 cores would. So "too many cores per executor" is a real cause of memory errors.

## Spark Connect: the driver somewhere else

In classic Spark your Python process and the driver live together. **Spark Connect** separates them. Your program is a light client that sends plans to a remote Spark server. A crash in your notebook then does not take the server down. Databricks uses it for serverless compute and for Python on standard compute.

The difference you may notice: errors such as a wrong column name can appear later, when the schema is needed or an action runs, and the old RDD calls are not available.

## In production

- Scheduled jobs normally use their own short-lived cluster, so one job cannot take another's memory.
- With **dynamic allocation** (off by default in open-source Spark), the application adds executors when tasks queue up and gives them back when idle.
- Cheaper spot or preemptible machines can disappear at any time. Use them for executors, not for the driver.
- The driver needs attention too. Plans with thousands of files or partitions, big broadcasts and `collect()` all use driver memory.

> **Interview:** "What decides the number of tasks?" Partitions. For reading, file size and layout. After a shuffle, `spark.sql.shuffle.partitions`, adjusted by AQE at run time.

## Common mistakes

- **Giving executors more memory when the driver failed.** Symptom: out of memory again after doubling executor memory. Fix: read which process failed; remove the `collect()` or raise driver memory.
- **Counting jobs by lines of code.** Symptom: "I wrote five transformations, where are my five jobs?" Fix: look for actions, not transformations.
- **Adding cores when partitions are few.** Symptom: 100 cores, 8 tasks, 92 cores idle. Fix: create more partitions, or use a smaller cluster.
- **Ignoring the first error.** Symptom: you search for "Job aborted" and find nothing useful. Fix: open the failed stage, then the failed task, and read its error.
- **Expecting everything to run in one pass.** Symptom: surprise that progress starts again from zero after a `groupBy`. Fix: remember that a shuffle ends a stage and the next stage has its own tasks.

## Practice

```exercise
{"task":"A job reads 25.6 GB of well-sized Parquet files, filters, joins to another large table of 12.8 GB (sort-merge join on order_id), groups by customer and writes. Cluster: 5 executors with 4 cores. (1) How many tasks do the two reading stages have, roughly? (2) How many tasks can run at once? (3) Name the operations that cause a shuffle.","hint":"Divide by 128 MB. 1 GB is 1024 MB. Both sides of a sort-merge join are shuffled. Does grouping by customer need another shuffle if the join key was the order id?","solution":"(1) 25.6 GB = 26,214 MB / 128 = about 205 tasks. 12.8 GB = about 103 tasks.\n(2) 5 x 4 = 20 tasks at once.\n(3) The join shuffles both tables by order_id. The groupBy on customer needs another shuffle, because rows of one customer are spread over many order ids. If the join had been on customer_id, Spark could reuse the layout and skip that second shuffle.","lang":"text"}
```

```exercise
{"task":"Say on which process each line runs or fails: (a) `names = [c.upper() for c in df.columns]` (b) `df.withColumn('x', F.upper('name'))` once written out (c) `rows = df.collect()` on a 50 GB table (d) a Python UDF that divides by zero.","hint":"Ordinary Python runs on the driver. Column expressions and UDFs run in tasks.","solution":"(a) Driver: it is a normal Python loop over column names.\n(b) Executors: the expression runs inside tasks.\n(c) The reading runs on executors but the job fails because of the driver: the result must fit there, and the 1 GB result limit stops it first.\n(d) Executor: the task fails, gets up to 4 attempts in total, and then the job fails.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"What starts a job?","options":["Every transformation","Every executor","An action such as `write` or `count`"],"answer":2,"why":"Transformations only describe work. A job begins when a real result is needed."},{"q":"What separates two stages?","options":["A shuffle","A new line of code","A filter"],"answer":0,"why":"Narrow operations such as filter are chained in the same stage. A shuffle must finish writing before the next stage can read."},{"q":"A stage has 400 partitions and the cluster has 50 cores. How many tasks does the stage have?","options":["50","400","8","It depends on the number of executors"],"answer":1,"why":"One task per partition, so 400. The 50 cores decide how many run at the same time, which gives 8 waves."},{"q":"`df.collect()` on a very large table fails. Which process is the usual victim?","options":["The driver","The cluster manager","Executor 1"],"answer":0,"why":"All rows are sent to the driver. More executor memory does not help."},{"q":"An executor is lost in the middle of a job. What does Spark do?","options":["Fails the application at once","Starts the job from the first line","Runs the lost tasks again elsewhere, and earlier tasks if their shuffle files are gone"],"answer":2,"why":"Spark knows how each partition was made and repeats only what was lost. Losing the driver is what ends the application."},{"q":"Two executors both have 16 GB. One has 2 cores, the other 8. Which gives each task more memory?","options":["The 8-core one","The 2-core one","The same"],"answer":1,"why":"Tasks running together share the executor's memory, so fewer tasks means a bigger share each."}]
```

```cards
[{"q":"Driver","a":"The process that runs your program, builds the plan and hands out tasks. One per application."},{"q":"Executor","a":"A process on a worker that runs tasks and keeps cached data and shuffle files."},{"q":"Cluster manager","a":"The service that provides machines or containers: standalone, YARN or Kubernetes."},{"q":"Job","a":"Work started by an action."},{"q":"Stage","a":"Steps that run without moving data between machines. Shuffles separate stages."},{"q":"Task","a":"One stage's work on one partition, on one core."},{"q":"Narrow or wide?","a":"Narrow: each output partition needs one input partition (filter, select). Wide: needs rows from many partitions, so it shuffles (groupBy, join)."},{"q":"How often is a failing task tried?","a":"4 attempts by default (`spark.task.maxFailures`), then the job fails."}]
```

## Sources

- [Cluster mode overview and glossary](https://spark.apache.org/docs/latest/cluster-overview.html)
- [Spark configuration](https://spark.apache.org/docs/latest/configuration.html)
- [Job scheduling and dynamic allocation](https://spark.apache.org/docs/latest/job-scheduling.html)
- [Spark Connect overview](https://spark.apache.org/docs/latest/spark-connect-overview.html)
- [Spark Connect compared with Spark Classic on Databricks](https://docs.databricks.com/aws/en/spark/connect-vs-classic)
