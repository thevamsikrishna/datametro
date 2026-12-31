---
title: Why Spark exists
level: beginner
minutes: 25
summary: Explain what problem Spark solves, how it splits work across machines, and when you should not use it.
---

## The problem

You work for an online shop. Every night a Python script reads the day's orders, adds up sales per country and writes a small report. It has run for two years without trouble.

Then the shop grows. The file goes from 2 GB to 200 GB. The laptop, and then the server, runs out of memory. You rewrite the script to read in small pieces, and now it fits, but it takes nine hours. The report is due at seven in the morning.

You have two choices:

- **Scale up**: buy a bigger machine. This is simple and often right. But there is a biggest machine, it costs a lot, and if it fails halfway you start again.
- **Scale out**: use many ordinary machines together. Each one handles a slice. There is no obvious ceiling, but somebody has to split the work, move data between machines, and cope when one of them dies.

That "somebody" is the hard part. **Apache Spark** is software that does it for you. You describe the result you want. Spark cuts the job into pieces, sends the pieces to machines, repeats the ones that fail, and joins the answers.

## The idea: move the work to slices of data

A group of machines working together is called a **cluster**. Spark's main trick is that each machine works on its own slice first, and the machines only talk to each other when they must.

This plain Python program pretends that three lists are three machines:

```python
from collections import Counter

# Three "machines", each holding its own slice of the orders file.
slices = [
    [("IN", 250), ("US", 900), ("IN", 100)],
    [("DE", 400), ("IN", 300)],
    [("US", 150), ("DE", 50), ("US", 200)],
]

# Step 1: every machine totals its own slice. No network needed.
partial = []
for rows in slices:
    totals = Counter()
    for country, amount in rows:
        totals[country] += amount
    partial.append(totals)
print("partial:", [dict(p) for p in partial])

# Step 2: the small partial totals are brought together and added.
final = Counter()
for p in partial:
    final.update(p)
print("final:  ", dict(sorted(final.items())))
```

```output
partial: [{'IN': 350, 'US': 900}, {'DE': 400, 'IN': 300}, {'US': 350, 'DE': 50}]
final:   {'DE': 450, 'IN': 650, 'US': 1250}
```

Look at what travels between machines. Not the orders, only the small totals. With eight rows this saves almost nothing. With eight billion rows and 200 countries, it is the difference between moving hundreds of gigabytes and moving a few megabytes.

```steps
{"title":"The same job on a cluster","steps":[{"title":"Split","text":"The 200 GB file is treated as many slices of up to 128 MB. Spark calls a slice a **partition**."},{"title":"Work locally","text":"Each machine reads some partitions and totals them on its own. This part needs no conversation, so twice the machines is close to half the time."},{"title":"Exchange","text":"All partial totals for `IN` must meet on one machine, all for `US` on one machine, and so on. This movement is called a **shuffle** and it is the expensive part."},{"title":"Finish","text":"Each machine adds up the partial totals it received and writes its part of the answer."},{"title":"Recover if needed","text":"If a machine dies, Spark knows which partitions it had and how they were made, so it repeats only the lost work."}]}
```

## Where Spark came from

Before Spark, the usual tool was **Hadoop MapReduce**. It also split work across machines, and it proved that ordinary hardware could process huge data. But a long calculation had to be written as a chain of separate jobs, each writing its result to disk for the next one. People exploring data waited minutes for each question.

Spark began at UC Berkeley and kept two ideas: split the data, and survive failures. It changed how steps connect. Spark looks at the whole chain of steps, runs as many as it can together without stopping, and can keep data in memory when you need it again.

A common half-truth is "Spark is fast because it works in memory". Spark also uses disk, for example during every shuffle. The better answer is that it plans the whole chain, avoids needless writes, and can **cache** data that is used more than once.

## What is in the box

Spark is one engine with several ways to use it. This track describes **Spark 4.3**.

- **DataFrames and Spark SQL**: tables with named columns, used from Python, Scala, Java or SQL. This is what data engineers use nearly all the time.
- **Structured Streaming**: the same table operations on data that never stops arriving.
- **MLlib**: machine learning on large data.
- **RDDs**: the older, lower-level way to work with collections of objects. Good to recognise, rarely the right choice for new code.

**PySpark** is Spark used from Python. Your Python describes the work; for normal DataFrame operations the engine itself runs on the Java virtual machine (JVM). That is why PySpark DataFrame code is about as fast as the same code in Scala.

Spark does **not** store your data. It is an engine, not a database. It reads files, usually Parquet, from storage such as S3, ADLS or Google Cloud Storage, or from a database, and writes results back. See [file formats](#/01-foundations/06-file-formats).

```flow
{"title":"Where Spark sits","nodes":[{"id":"files","label":"Files in a lake","col":0,"row":0,"detail":"Orders as Parquet, JSON or CSV in S3, ADLS or Cloud Storage. Spark reads them; it does not own them."},{"id":"db","label":"Databases","col":0,"row":1,"detail":"Spark can read tables over JDBC. Be careful: many machines reading at once can overload the source."},{"id":"kafka","label":"Event streams","col":0,"row":2,"detail":"Kafka and similar systems, read by Structured Streaming."},{"id":"spark","label":"Spark cluster","col":1,"row":1,"detail":"Reads slices in parallel, transforms them, shuffles when it has to, and writes results. It holds no permanent data."},{"id":"tables","label":"Clean tables","col":2,"row":1,"detail":"Results are written back as Parquet or a table format such as Delta Lake."},{"id":"bi","label":"Reports and models","col":3,"row":1,"detail":"Dashboards, analysts and machine learning read the clean tables."}],"edges":[["files","spark","read"],["db","spark","read"],["kafka","spark","read"],["spark","tables","write"],["tables","bi","query"]]}
```

## Your first Spark program

You can run Spark on one laptop. This is called **local mode**: the same engine, using your processor cores in place of machines. Spark 4.3 needs Python 3.11 or newer and Java 17, 21 or 25.

```bash
pip install pyspark
```

```python
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.master("local[*]").appName("first").getOrCreate()

orders = spark.createDataFrame(
    [(1, "IN", 250.0), (2, "US", 900.0), (3, "IN", 100.0), (4, "DE", 400.0)],
    ["order_id", "country", "amount"],
)

orders.groupBy("country").agg(F.sum("amount").alias("sales")).orderBy("country").show()
```

Example output:

```text
+-------+-----+
|country|sales|
+-------+-----+
|     DE|400.0|
|     IN|350.0|
|     US|900.0|
+-------+-----+
```

`local[*]` means "use all cores here". On a real cluster you leave out `.master(...)` and the same code can run on 50 machines. That is the promise: write once, change the size.

## When not to use Spark

Splitting work has a fixed cost: starting processes, planning, sending tasks, moving data. On small data that cost is larger than the work.

| Situation | Better first choice |
|---|---|
| Fits comfortably in memory on one machine | pandas, Polars or DuckDB |
| Data already lives in a warehouse | SQL in that warehouse |
| Look up or update one order quickly | An operational database |
| Very large files, heavy joins, many sources | Spark |
| Same logic for batch and streams | Spark |

**Trade-off:** Spark buys you scale and recovery. You pay with extra moving parts, slower small jobs, and a new set of problems, such as shuffles and skew, which the rest of this track teaches.

## In production

- Few teams build clusters by hand. They use managed services: Databricks, Amazon EMR, AWS Glue, Google Cloud's managed Spark service, or Microsoft Fabric. Some run Spark on their own Kubernetes or Hadoop YARN.
- Clusters are often temporary. A job starts one, runs, and shuts it down. Data stays safe because it lives in separate storage.
- You are billed for machine time, so "add more machines" is a money decision. A job with a large shuffle rarely runs twice as fast on twice the machines.
- Versions matter. Pin the Spark version (or the platform's runtime version) and test before you move. Spark 4 turned on stricter SQL rules by default, so a bad cast that quietly gave `NULL` in Spark 3 now stops the job.

> **Interview:** "Why Spark and not pandas?" A strong answer names the size and the need first, then says when pandas is the better choice. Saying "Spark is always faster" is a weak answer.

## Common mistakes

- **Using Spark for tiny data.** Symptom: a 5 MB file takes 40 seconds. Fix: use pandas, DuckDB or the warehouse, and keep Spark for the big tables.
- **Treating Spark as a database.** Symptom: people ask "where in Spark is the table stored?" or run single-row lookups. Fix: store data in a lake or warehouse and let Spark process it.
- **Pulling everything back to one machine.** Symptom: `collect()` or `toPandas()` crashes with an out-of-memory error. Fix: aggregate or filter first and write large results to storage.
- **Loops over rows.** Symptom: a Python `for` loop over rows runs for hours. Fix: describe the operation on whole columns and let Spark split it.
- **Testing only on a sample.** Symptom: works on 1,000 rows, fails on a billion. Fix: test on a full day of data before release, because shuffle and memory problems only show at size.

## Practice

```exercise
{"task":"Your team has four jobs. For each, choose Spark or something else and give one reason. (a) A 30 MB CSV of store addresses, cleaned once a week. (b) 4 TB of click logs joined with 300 GB of orders every night. (c) A web page that shows one customer's last order. (d) A 40 GB table already in BigQuery, summarised per day.","hint":"Ask two questions: does it fit on one machine, and where does the data already live?","solution":"(a) pandas or DuckDB. It fits in memory easily; a cluster would take longer to start than the work takes.\n(b) Spark. Too large for one machine, and it needs a big join.\n(c) An operational database with an index on customer_id. Spark is built for scanning a lot of data, not for one-row lookups in milliseconds.\n(d) SQL inside BigQuery. The data is already there and the engine already scales; moving it to Spark adds cost and a second system.","lang":"text"}
```

```exercise
{"task":"Change the plain Python example so that it calculates the average order amount per country, not the total. Remember that each machine only sees its own slice. Why can you not just average the averages?","hint":"Which two numbers does each machine have to send so that the final step can calculate a correct average?","solution":"from collections import defaultdict\n\npartial = []\nfor rows in slices:\n    acc = defaultdict(lambda: [0, 0])   # country -> [sum, count]\n    for country, amount in rows:\n        acc[country][0] += amount\n        acc[country][1] += 1\n    partial.append(acc)\n\nfinal = defaultdict(lambda: [0, 0])\nfor acc in partial:\n    for country, (s, n) in acc.items():\n        final[country][0] += s\n        final[country][1] += n\n\nfor country, (s, n) in sorted(final.items()):\n    print(country, s / n)\n\n# Averages cannot be averaged because slices have different numbers of rows.\n# Sum and count can be added safely. Spark's own avg() works this way.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"What does Spark mainly take off your hands when you scale out?","options":["Storing the data permanently","Splitting work, moving data between machines and recovering from failures","Buying hardware","Designing tables"],"answer":1,"why":"Spark coordinates work across machines. It is not a storage system; data lives in a lake, a warehouse or a database."},{"q":"Why does each machine total its own slice before sending anything?","options":["To send far less data over the network","To make the result more accurate","Because Python requires it"],"answer":0,"why":"Partial totals are tiny compared with raw rows. The result is the same either way, so accuracy is not the reason."},{"q":"A 20 MB file must be cleaned once a day. What is the best first choice?","options":["A 10-node Spark cluster","Spark Structured Streaming","pandas or DuckDB on one machine"],"answer":2,"why":"The fixed cost of a cluster is larger than the work. Spark would give the right answer, only slower and with more to maintain."},{"q":"Which statement about Spark and memory is correct?","options":["Spark never uses disk","Spark can cache data in memory, but shuffles still write to disk","Spark needs all data to fit in memory"],"answer":1,"why":"Data is processed partition by partition, so the whole set does not have to fit. Shuffle files go to local disk."},{"q":"What does `local[*]` mean?","options":["Run Spark on this machine using all its cores","Run on every machine in the cluster","Read only local files"],"answer":0,"why":"It is a master setting for local mode. It says nothing about where files are stored."}]
```

```cards
[{"q":"Scale up or scale out?","a":"Up: one bigger machine. Out: more machines sharing the work. Spark is for scaling out."},{"q":"What is a cluster?","a":"A group of machines that work together on one job."},{"q":"What is a partition?","a":"A slice of the data that one task processes on its own."},{"q":"What is a shuffle?","a":"Moving rows between machines so that rows with the same key end up together. Usually the most expensive step."},{"q":"Is Spark a database?","a":"No. It is a processing engine. It reads from and writes to storage that lives elsewhere."},{"q":"What did Spark improve over MapReduce?","a":"It plans the whole chain of steps, avoids storing results between them where it can, and can cache data for reuse."},{"q":"What is PySpark?","a":"The Python interface to Spark. DataFrame operations still run in Spark's own engine, not in Python."}]
```

## Sources

- [Apache Spark overview, version 4.3.0](https://spark.apache.org/docs/latest/)
- [Quick start](https://spark.apache.org/docs/latest/quick-start.html)
- [Cluster mode overview](https://spark.apache.org/docs/latest/cluster-overview.html)
- [ANSI compliance in Spark SQL](https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html)
