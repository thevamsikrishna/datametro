---
title: Skew, memory and tuning
level: advanced
minutes: 50
summary: Tune a slow or failing Spark job with a method, from symptom to evidence to cause to fix, and handle skewed keys.
---

## The problem

The order report joins orders with customers. It has 400 tasks. After 6 minutes, 399 are done. The last one runs for another 52 minutes and then dies with an out-of-memory error.

The team tries things. Bigger machines: it dies after 70 minutes. More shuffle partitions: no change. Somebody copies 14 settings from a blog post. Now it is slower, and nobody knows which setting did it.

Tuning by guessing is expensive. This lesson teaches a method instead: **symptom, evidence, cause, fix, check**. It then covers the two causes behind most hard cases: skew and memory.

## The method

```steps
{"title":"One tuning round","steps":[{"title":"Symptom","text":"Write down one number: 'stage 7 takes 58 minutes', not 'the job is slow'."},{"title":"Evidence","text":"Open the Spark UI. Find the longest stage. Compare median and maximum of duration, shuffle read and spill across its tasks."},{"title":"Cause","text":"Say it in one sentence that the evidence supports: 'One task reads 41 GB because customer `GUEST` has 38% of the orders.'"},{"title":"Fix","text":"Change **one** thing. Prefer this order: read less data, move less data, balance the data, and only then change memory or machines."},{"title":"Check","text":"Run on the same data. Compare the same number. Keep the change only if it helped, and write down why it is there."}]}
```

The order of fixes matters. A missing filter wastes more than any setting can win back. Settings come after the query, not before it.

## Skew: when one key has most of the rows

**Skew** means the data is spread unevenly, so some tasks get far more than others. The usual reasons are human:

- A default value: customer `GUEST`, country `UNKNOWN`, id `0`.
- `NULL` keys. In an outer join they are, by default, all sent to the same partition, although they can never match.
- A real giant: one marketplace seller with half of all orders.

**Evidence.** In the stage page, look at the summary of tasks. In a healthy stage the maximum is near the 75th percentile. In a skewed one, the maximum shuffle read is many times larger.

| Metric | Median | 75th percentile | Max |
|---|---|---|---|
| Duration | 42 s | 51 s | 58 min |
| Shuffle read | 110 MB | 125 MB | 41 GB |

(An invented example of the pattern.) Then find the key:

```python
orders.groupBy("customer_id").count().orderBy(F.desc("count")).show(5)
```

### Fixes, cheapest first

1. **Remove what does not belong.** If `GUEST` and `NULL` cannot match a customer, take them out before the join and add them back with `union`. This is free and often enough. For `NULL` keys in outer joins, Spark 4.3 also has a switch, `spark.sql.shuffle.spreadNullJoinKeys.enabled` (off by default), that spreads them out.
2. **Broadcast the other side.** No shuffle of the large table, so no skew from it.
3. **Let AQE split it.** Adaptive Query Execution is on by default. It cuts a partition into several tasks when the partition is both more than **5 times the median** and more than **256 MB**. It works for sort-merge joins and some shuffled hash joins, not for every plan. If your bad partition is only 200 MB but holds slow rows, lower the threshold.
4. **Salt the key.** Do it by hand when the others are not enough.

### Salting

**Salting** adds a small random number to the key, so one giant key becomes several smaller ones. This plain Python model shows the effect:

```python
import random
from collections import Counter
from zlib import crc32

random.seed(7)
P, SALTS = 8, 8
rows = ["guest"] * 8000 + [f"C{i}" for i in range(2000)]

def part(key):
    return crc32(key.encode()) % P

plain = Counter(part(k) for k in rows)
salted = Counter(part(f"{k}|{random.randrange(SALTS)}") for k in rows)

for name, c in (("plain", plain), ("salted", salted)):
    sizes = [c[i] for i in range(P)]
    print(f"{name:7}{sizes} max={max(sizes)}")
```

```output
plain  [248, 250, 251, 251, 251, 8251, 248, 250] max=8251
salted [1275, 1254, 1217, 1213, 1290, 1289, 1247, 1215] max=1290
```

The stage takes as long as its largest task, so 8,251 down to 1,290 is more than six times better. In practice hashes rarely spread salts as evenly as in this run.

For a join, the other side must have a copy for every salt, otherwise rows would not find their partner:

```python
SALTS = 16
big = orders.withColumn("salt", (F.rand(seed=1) * SALTS).cast("int"))
small = customers.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(SALTS - 1))))

joined = big.join(small, ["customer_id", "salt"]).drop("salt")
```

**The cost:** `customers` is now 16 times larger. Salt only the heavy keys if that hurts. Salting is also code that the next person has to understand, so leave a comment with the evidence.

For an aggregation, group twice: first by key and salt, then by key. For simple sums Spark's partial totals already do most of this.

## Memory: where it goes

An executor's memory has parts, and errors come from different ones.

```flow
{"title":"One executor's memory","nodes":[{"id":"c","label":"Container","col":0,"row":1,"detail":"What the cluster manager gives the executor: heap plus overhead. If the total goes over this limit, the container can be killed from outside, and Spark reports exit code 137 or a similar message."},{"id":"h","label":"Heap","col":1,"row":0,"detail":"`spark.executor.memory`. Java objects live here."},{"id":"o","label":"Overhead","col":1,"row":2,"detail":"`spark.executor.memoryOverhead`. Memory outside the heap: Python processes, network buffers, native libraries. By default 10% of the heap and at least 384 MB."},{"id":"u","label":"Spark memory (60%)","col":2,"row":0,"detail":"60% of the heap after 300 MB is set aside (`spark.memory.fraction`). Shared by execution and storage."},{"id":"us","label":"User memory (40%)","col":2,"row":1,"detail":"Your own objects and Spark's internal records."},{"id":"e","label":"Execution","col":3,"row":0,"detail":"Joins, sorts, aggregations, shuffles. When it is not enough, Spark spills to disk. It can push cached data out."},{"id":"s","label":"Storage","col":3,"row":1,"detail":"Cached data and broadcast tables. Half of Spark memory is protected from being pushed out."}],"edges":[["c","h",""],["c","o",""],["h","u",""],["h","us",""],["u","e",""],["u","s",""]]}
```

A quick calculation: heap 16 GB, 4 cores. (16,384 - 300) x 0.6 is about 9,650 MB of Spark memory, or roughly 2.4 GB for each of four tasks. If a task must build a table of 6 GB, it will spill or fail.

**Spill** means that data did not fit and went to disk. The result is right but slower. Small spill is normal. When spill is many times the size of the data, act.

Which error tells you what:

| Symptom | Likely cause | First fix |
|---|---|---|
| Much spill, no error | Partitions too large for the memory per task | More shuffle partitions, or fewer cores per executor |
| `java.lang.OutOfMemoryError` in one task | Skew, a huge group, a very wide row | Balance the key; remove `collect_list` |
| Container killed, exit code 137 | Memory outside the heap: Python UDFs, pandas, native code | Raise `memoryOverhead`; smaller batches |
| Error on the driver | `collect`, `toPandas`, a big broadcast | Do not bring data to the driver |
| High GC time in most tasks | Too many objects: large cache, UDFs with big objects | Remove caches; fewer cores per executor |

**GC**, garbage collection, is Java's cleaning of unused memory. While it runs, tasks wait.

## Settings worth knowing

You can do most tuning with a short list:

| Setting | Default | Change it when |
|---|---|---|
| `spark.sql.shuffle.partitions` | 200 | Shuffled partitions are over about 200 MB |
| `spark.sql.autoBroadcastJoinThreshold` | 10 MB | A slightly larger table is safe to copy |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | 256 MB | Skewed partitions are smaller than this |
| `spark.sql.files.maxPartitionBytes` | 128 MB | Rows grow much after reading, such as compressed JSON |
| `spark.executor.memoryOverhead` | 10%, min 384 MB | Python code is killed |

As a starting point for your own clusters, 4 or 5 cores per executor is a common choice. Very large executors suffer from GC; very small ones cannot share broadcasts well.

## In production

- Save the before and after numbers in the pull request. Next year someone will ask why the setting is 3,000.
- Data grows. Watch run time, spill and maximum task time as trends, not only failures.
- Do not raise machine size to hide skew. You pay for all cores while one of them works.
- Upgrade tuning too. A workaround from Spark 2 may switch off something AQE now does better.
- Know when to stop. If a job takes 12 minutes and the target is one hour, leave it alone.

> **Interview:** Describe one job you tuned as symptom, evidence, cause, fix, result, with numbers. This structure is worth more than a list of settings.

## Common mistakes

- **Changing many settings at once.** Symptom: faster or slower, but nobody knows why. Fix: one change per run.
- **More partitions against skew.** Symptom: the longest task does not change. Fix: one key cannot be split by hashing; filter, broadcast, AQE or salt.
- **Salting without copying the other side.** Symptom: fewer rows after the join. Fix: explode the small side over all salt values, and compare row counts.
- **Adding heap when the overhead is the problem.** Symptom: still killed with exit code 137. Fix: raise `memoryOverhead`.
- **Caching to "make it faster".** Symptom: more spill after adding `cache()`. Fix: cache only repeated work, and unpersist.

## Practice

```exercise
{"task":"Use the method. Evidence for the slowest stage: 200 tasks, all between 9 and 11 minutes. Shuffle read per task: median 3.1 GB, max 3.3 GB. Spill to disk per task: about 7 GB. GC time low. Name the cause, say why it is not skew, and give one change with a number.","hint":"Compare median with max. Then divide the total shuffle by a sensible partition size.","solution":"Cause: partitions are too large for the memory of a task, so every task spills. It is not skew, because median and maximum are nearly equal.\n\nTotal shuffle: 200 x 3.1 GB = 620 GB. For about 200 MB per task: 620,000 / 200 = 3,100.\n\nChange: spark.sql.shuffle.partitions = 3100\nCheck: spill should almost disappear, and the total stage time should fall. Before that, ask whether all 620 GB must be shuffled: are there unused columns?","lang":"text"}
```

```exercise
{"task":"40% of orders have a NULL customer_id. The job is `orders.join(customers, 'customer_id', 'left')` and one task is very slow. Rewrite it so that the NULL rows never enter the shuffle, but stay in the result.","hint":"NULL never matches. Split, join only one part, then union. `allowMissingColumns` helps.","solution":"known = orders.filter(F.col(\"customer_id\").isNotNull())\nunknown = orders.filter(F.col(\"customer_id\").isNull())\n\njoined = known.join(customers, \"customer_id\", \"left\")\n\n# Missing customer columns are filled with NULL, as the left join would do.\nresult = joined.unionByName(unknown, allowMissingColumns=True)\n\n# Check: result.count() must equal orders.count() when customers is unique per id.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"A stage has median task time 40 s and maximum 50 minutes. What do you suspect first?","options":["Too few cores","Skew","A slow network","A missing cache"],"answer":1,"why":"One task far above the others points to uneven data. Few cores would make the whole stage slow but keep tasks similar."},{"q":"When does AQE treat a join partition as skewed by default?","options":["Over 5 times the median and over 256 MB","Over 128 MB","Whenever it is the largest"],"answer":0,"why":"Both conditions must hold. That is why a bad 200 MB partition is left alone unless you change the threshold."},{"q":"You salt the large side of a join with 16 values. What must happen to the other side?","options":["Nothing","It must be sorted","Each row must be copied once for each salt value"],"answer":2,"why":"A row salted with 7 can only match a partner that also carries 7. Without copies, matches are lost."},{"q":"A container is killed with exit code 137 in a job full of Python UDFs. What is the best first change?","options":["More driver memory","More `spark.executor.memoryOverhead`","A lower broadcast threshold"],"answer":1,"why":"Python runs outside the Java heap, in the overhead part. Driver memory has nothing to do with an executor container."},{"q":"Which should you try first on a slow job?","options":["Read less data: filters and columns","Turn off AQE","Double the cluster"],"answer":0,"why":"Work that is not done costs nothing. Machines and settings come later."},{"q":"What does spill tell you?","options":["The result is wrong","The cluster lost a node","Data did not fit in execution memory and was written to disk"],"answer":2,"why":"Spill is slow but correct. It becomes a problem when it is large compared with the data."}]
```

```cards
[{"q":"The tuning method","a":"Symptom, evidence, cause, fix, check. One change at a time."},{"q":"What is skew?","a":"Uneven data: a few keys hold most of the rows, so a few tasks do most of the work."},{"q":"Evidence of skew","a":"Maximum task time or shuffle read far above the 75th percentile."},{"q":"Four fixes for a skewed join","a":"Remove bad keys, broadcast the other side, let AQE split, salt the key."},{"q":"What is salting?","a":"Adding a random number to the key to split one giant key. The other side needs a copy for each number."},{"q":"Execution and storage memory","a":"Execution: joins, sorts, aggregations. Storage: cached data and broadcasts. They share one area, 60% of heap after 300 MB."},{"q":"What lives in memory overhead?","a":"Everything outside the Java heap: Python processes, buffers, native libraries."},{"q":"Skew or just large partitions?","a":"Skew: maximum far above median. Large partitions: all tasks are equally slow and spill."}]
```

## Sources

- [Adaptive query execution and skew join settings](https://spark.apache.org/docs/latest/sql-performance-tuning.html#adaptive-query-execution)
- [Tuning Spark: memory management](https://spark.apache.org/docs/latest/tuning.html)
- [Spark configuration: memory settings](https://spark.apache.org/docs/latest/configuration.html#memory-management)
- [Databricks: skew and spill in the Spark UI](https://docs.databricks.com/aws/en/optimizations/spark-ui-guide/long-spark-stage-page)
