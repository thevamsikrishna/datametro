---
title: Partitions and shuffle
level: advanced
minutes: 45
summary: Choose sensible partition counts, control file sizes, and explain exactly what a shuffle costs and when it can be avoided.
---

## The problem

A job writes hourly sales. It works, but two people complain.

The platform team says: "Your table has 9 million files of 40 KB each. Listing them takes longer than reading them."

The analyst says: "Your job used to take 10 minutes. We doubled the cluster and it still takes 9."

Both complaints have the same root: how the data is cut into pieces. The word **partition** is used for two different things, and mixing them up causes most of the confusion.

## Two meanings of "partition"

- **Partitions in memory**: slices of a DataFrame while Spark works. One partition is one task.
- **Partitions on disk**: folders such as `dt=2026-03-01/`, made with `partitionBy`. They exist to let readers skip data.

They affect each other only when you write. Try both ideas in the simulator, then read on.

```sim
{"name":"partitions"}
```

## Partitions in memory

The number of partitions decides how much can run at once. The size decides whether each task is comfortable.

- **Too few**: large tasks, not enough memory, idle cores.
- **Too many**: thousands of tiny tasks. The driver spends its time handing them out, and you get tiny output files.

A useful target for a shuffled partition is around **100 to 200 MB**. That is a rule of thumb, not a law. Rows with heavy calculations want smaller partitions.

Where the number comes from:

| Moment | What decides | Default |
|---|---|---|
| Reading files | `spark.sql.files.maxPartitionBytes` | 128 MB per partition |
| After a shuffle | `spark.sql.shuffle.partitions` | 200 |
| After AQE has looked | `spark.sql.adaptive.advisoryPartitionSizeInBytes` | aims at up to 64 MB |

**Adaptive Query Execution** (AQE) merges small shuffle partitions after it has seen their real sizes. So the setting of 200 is now a **starting point**. AQE can merge pieces that are too small. It cannot turn 200 huge partitions into 2,000, except when it splits skewed ones in a join or in a rebalance. So for very large shuffles, set the starting number higher.

A worked calculation: a stage shuffles 600 GB. With 200 partitions each has 3 GB, which will probably overflow memory. 600 GB / 200 MB is about 3,000. Set 3,000 and let AQE merge the small ones.

```python
spark.conf.set("spark.sql.shuffle.partitions", "3000")
```

## What a shuffle really does

A shuffle moves rows so that equal keys land together. Spark decides the target with a hash: `hash(key) mod number_of_partitions`. This plain Python model shows it:

```python
from collections import Counter
from zlib import crc32

def partition_for(key, n):
    return crc32(str(key).encode()) % n

rows = ["C1"] * 900 + [f"C{i}" for i in range(2, 102)]

for n in (4, 8):
    sizes = Counter(partition_for(k, n) for k in rows)
    print(n, "partitions:", [sizes[i] for i in range(n)])
```

```output
4 partitions: [24, 26, 24, 926]
8 partitions: [12, 15, 12, 911, 12, 11, 12, 15]
```

Two lessons are visible. The other 100 customers spread nicely. But all 900 rows of `C1` must go to one place, and **doubling the partitions does not help them**. That is why doubling the cluster did not help the analyst.

(Spark uses a different hash function. The behaviour is the same.)

```sim
{"name":"shuffle"}
```

```steps
{"title":"Inside a shuffle","steps":[{"title":"Map side: sort into bins","text":"Each task calculates the target partition of every row and groups its rows by target. If they do not fit in memory, it **spills**: writes sorted pieces to disk and merges them later."},{"title":"Write shuffle files","text":"Each task writes one data file to the executor's local disk, plus an index that says where each target partition begins."},{"title":"Wait for all","text":"The next stage cannot start until every map task is done. One slow task holds up everyone."},{"title":"Reduce side: fetch","text":"Each new task asks every executor for its part. With 1,000 map tasks and 1,000 reduce tasks there are up to a million small blocks to fetch."},{"title":"Combine","text":"Fetched pieces are merged, sorted or put into a hash table, depending on the operation."}]}
```

So a shuffle pays for serialising rows, compressing them, writing disk, crossing the network and reading again. It is often most of a job's time. The first question in tuning is not "how do I make this shuffle faster?" but "do I need it?"

## Ways to shuffle less

1. **Carry less.** Filter rows and select columns before `join` and `groupBy`.
2. **Broadcast the small side** of a join, so the large side stays where it is.
3. **Reuse a layout.** Data joined by `customer_id` is already in the right place for a following `groupBy("customer_id")`. Spark notices. Order your steps so that neighbours share a key.
4. **Remove needless wide steps**: `distinct` "to be safe", or `orderBy` before writing a table that nobody reads in order.

## repartition, coalesce and rebalance

| Call | Shuffle? | Use it to |
|---|---|---|
| `df.repartition(200)` | Yes | Spread rows evenly into 200 partitions |
| `df.repartition("dt")` | Yes | Put equal values of `dt` together, for example before writing |
| `df.coalesce(10)` | No | Reduce the number of partitions by joining neighbours |
| SQL hint `/*+ REBALANCE(dt) */` | Yes | Let AQE choose well-sized partitions, splitting large values |

`coalesce` looks free, but it has a trap. Because there is no shuffle, it joins the **whole stage** into fewer tasks. `coalesce(1)` before a write can make all the earlier filtering run in one single task. If the work before it is heavy, use `repartition(1)`: it costs a small shuffle but keeps the earlier work parallel.

## Partitions on disk, and the small-file problem

Now the 9 million files. The job did this:

```python
sales.write.partitionBy("dt", "hour", "store_id").parquet(path)
```

Each task writes its own file into every folder it has rows for. With 200 tasks and 500 stores, one hour can create up to 200 x 500 = 100,000 files.

Two fixes, usually together.

**Partition by fewer columns.** Choose a column that queries filter by and that has few values. Aim for at least about a gigabyte per folder in large tables. A date is the classic choice. `store_id` and `customer_id` are not.

**Bring rows together before writing.**

```python
(sales.repartition("dt")
      .write.partitionBy("dt")
      .option("maxRecordsPerFile", 5_000_000)
      .parquet(path))
```

Now all rows of a day are in one task, which writes files of up to 5 million rows. If one day is far larger than the others, that task becomes slow; the `rebalance` hint avoids it.

```flow
{"title":"From tasks to files","nodes":[{"id":"t","label":"200 tasks, mixed days","col":0,"row":0,"detail":"Each task holds some rows of every day."},{"id":"f1","label":"200 files per day","col":1,"row":0,"detail":"Every task writes its own small file into every folder. This is the small-file problem."},{"id":"r","label":"repartition by dt","col":0,"row":1,"detail":"A shuffle that puts all rows of one day into one task."},{"id":"f2","label":"A few files per day","col":1,"row":1,"detail":"One task per day writes one file, or several if `maxRecordsPerFile` is set."},{"id":"read","label":"Reader","col":2,"row":1,"detail":"A filter on `dt` opens one folder with a few well-sized files. Listing is quick and Parquet statistics work well."}],"edges":[["t","f1","write directly"],["t","r","shuffle"],["r","f2","write"],["f2","read","fast"],["f1","read","slow listing"]]}
```

Modern table formats lower the need for folder partitions. Delta Lake can cluster data inside files, and `OPTIMIZE` merges small files later. See [Delta Lake](#/05-spark-databricks/09-delta-lake).

## In production

- Set `spark.sql.shuffle.partitions` per job, from measured shuffle size, not once for the whole company.
- Some platforms choose the number for you. Databricks has a setting value of `auto` for this. Know which behaviour you are relying on.
- Track the number of files and average file size of important tables. Alert when the average falls.
- Changing the disk partitioning of a table means rewriting it. Decide carefully the first time.
- Shuffle files live on executors' local disks. Large shuffles need large, fast disks; "No space left on device" usually points here.

> **Interview:** "`repartition` or `coalesce`?" Repartition shuffles, can go up or down and gives even sizes. Coalesce avoids the shuffle, can only go down and can leave uneven partitions, and it can reduce the parallelism of the steps before it.

## Common mistakes

- **Doubling machines for a skewed shuffle.** Symptom: same run time, twice the machines. Fix: look at the largest task, not at the average.
- **Partitioning by a column with many values.** Symptom: millions of tiny files, slow planning. Fix: partition by date, or cluster by the other column.
- **`coalesce(1)` for one output file.** Symptom: the job becomes very slow and one task does everything. Fix: `repartition(1)`, or accept several files.
- **Leaving 200 partitions on a huge shuffle.** Symptom: large spill to disk and memory errors. Fix: divide shuffle size by about 200 MB.
- **`repartition` everywhere "for performance".** Symptom: extra `Exchange` nodes. Fix: remove those that do not lead to better tasks or files.

## Practice

```exercise
{"task":"A stage shuffles 1.2 TB. Shuffle partitions are at the default. The cluster has 40 executors with 8 cores. (1) How large is each partition on average? (2) What number would you start with for 200 MB each? (3) How many waves of tasks will that be?","hint":"Use 1 TB = 1,000,000 MB for an easy estimate. Waves are tasks divided by cores.","solution":"(1) 1,200,000 MB / 200 = 6,000 MB, about 6 GB per task: far too large.\n(2) 1,200,000 / 200 = 6,000 partitions.\n(3) 40 x 8 = 320 cores. 6,000 / 320 = about 19 waves. That is healthy: many waves also help to balance slower tasks.","lang":"text"}
```

```exercise
{"task":"A daily job reads 2 TB, keeps 0.1% of the rows and writes them. The output has 16,000 files of about 125 KB. Explain why, then change the last line so that you get a few files, without slowing the reading: `df.filter('is_fraud').write.parquet(out)`.","hint":"2 TB / 128 MB is about 16,000 read tasks. What would coalesce do to those read tasks?","solution":"Each read task writes its own file, even if only a few rows pass the filter. 16,000 tasks, 16,000 files, 2 GB in total.\n\ndf.filter('is_fraud').repartition(10).write.parquet(out)\n\nrepartition adds a shuffle of only 2 GB and gives 10 files of about 200 MB.\ncoalesce(10) would be worse: with no shuffle, the 2 TB scan itself would run in only 10 tasks.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"A shuffle has one key with 90% of the rows. You double the shuffle partitions. What happens to the largest partition?","options":["It halves","It stays about the same","It disappears"],"answer":1,"why":"All rows of one key go to one partition whatever the count. More partitions only spread different keys."},{"q":"Which call reduces partitions without a shuffle?","options":["`coalesce(10)`","`repartition(10)`","`repartition('dt')`"],"answer":0,"why":"Coalesce joins existing partitions. Both forms of repartition shuffle."},{"q":"Why does writing with `partitionBy('store_id')` make so many files?","options":["Parquet allows one row group per file","AQE turns off compression","Each task writes a separate file into each folder it has rows for"],"answer":2,"why":"Files grow as tasks times folders. Repartitioning by the same column before writing fixes it."},{"q":"What can AQE do with 200 shuffle partitions of 2 MB each?","options":["Nothing after the plan is made","Merge them into fewer, larger ones","Move them to the driver"],"answer":1,"why":"AQE sees real sizes after the shuffle write and joins small neighbours. Merging is much easier for it than cutting huge ones."},{"q":"Which step is NOT part of a shuffle?","options":["Writing to local disk","Fetching over the network","Collecting all rows on the driver"],"answer":2,"why":"Rows move between executors. The driver coordinates but does not receive the rows."}]
```

```cards
[{"q":"Two meanings of partition","a":"In memory: a slice of a DataFrame, one task each. On disk: a folder that lets readers skip data."},{"q":"Default shuffle partitions?","a":"200, a starting point that AQE can merge down."},{"q":"Good shuffle partition size?","a":"Around 100 to 200 MB as a rule of thumb. Smaller for heavy rows."},{"q":"How does Spark choose the target partition?","a":"Hash of the key, modulo the number of partitions."},{"q":"What is spill?","a":"Data that did not fit in memory, written to disk and read again."},{"q":"repartition or coalesce?","a":"repartition shuffles and balances. coalesce avoids the shuffle, only reduces, and can slow the steps before it."},{"q":"What is the small-file problem?","a":"So many tiny files that listing and opening them costs more than reading the data."},{"q":"How many files does a partitioned write create?","a":"Up to number of tasks times number of folders, unless you repartition by the folder column first."}]
```

## Sources

- [Tuning partitions and adaptive query execution](https://spark.apache.org/docs/latest/sql-performance-tuning.html)
- [Shuffle operations in the RDD programming guide](https://spark.apache.org/docs/latest/rdd-programming-guide.html#shuffle-operations)
- [Partitioning hints: COALESCE, REPARTITION, REBALANCE](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-hints.html)
- [When to partition tables on Databricks](https://docs.databricks.com/aws/en/tables/partitions)
- [Adaptive query execution on Databricks](https://docs.databricks.com/aws/en/optimizations/aqe)
