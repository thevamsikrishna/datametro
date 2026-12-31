---
title: Spark and Python interview practice
level: intermediate
minutes: 90
summary: Answer fifteen Python and Spark questions with tested code, the mechanism behind it, and a way to prove it.
---

## The problem

"What is a shuffle?" is an easy question. "Your job took 20 minutes yesterday and two hours today; what do you look at?" is the real one. Learned definitions help with the first and not with the second.

Python questions usually test small, honest programs: read, group, repeat safely, do not run out of memory. Spark questions test whether you know *where the data is* and *what moves*. This lesson has both, from easy to hard.

The Python code was run and its output is real. The Spark code was not run; it was checked against the Spark 4.3 documentation.

## The shape of a good answer

```steps
{"title":"One minute, four parts","steps":[{"title":"Answer","text":"Say the short answer first: \"It is probably skew.\""},{"title":"Mechanism","text":"Say why: \"All rows of one key go to one task.\""},{"title":"Evidence","text":"Say where you would see it: \"In the stage page, the longest task reads 40 times more than the median.\""},{"title":"Choice","text":"Say what you would do, what it costs, and when you would not do it."}]}
```

## Python

### 1. Total per customer, largest first

```python
from collections import defaultdict

orders = [("c1", 50), ("c2", 20), ("c1", 70), ("c3", 120)]
totals = defaultdict(int)
for customer, amount in orders:
    totals[customer] += amount
print(sorted(totals.items(), key=lambda kv: (-kv[1], kv[0])))
```

```output
[('c1', 120), ('c3', 120), ('c2', 20)]
```

**Listens for:** one pass over the data, and a rule for ties (c1 and c3 both have 120). **Follow-up:** "It does not fit in memory." The *input* need not fit, only one number per customer. If even that is too much, use a database or Spark.

### 2. The three largest values in a 50 GB file

```python
import heapq


def amounts(lines):
    for line in lines:                     # a file object also gives one line at a time
        yield int(line.split(",")[1])


print(heapq.nlargest(3, amounts(["a,5", "b,90", "c,17", "d,42", "e,88"])))
```

```output
[90, 88, 42]
```

**Listens for:** a **generator** gives one value at a time, and the heap keeps only three. `f.read()` or `sorted()` would load everything. **Follow-up:** "Can you loop over the generator twice?" No, it is empty after the first time.

### 3. What does this print, and why?

```python
def add_tag(tag, tags=[]):
    tags.append(tag)
    return tags


print(add_tag("a"))
print(add_tag("b"))
```

```output
['a']
['a', 'b']
```

**Listens for:** the default value is created **once**, when the function is defined, and every call shares it. Use `tags=None` and create the list inside. **Follow-up:** "Where could this hurt a pipeline?" Rows of one file appear in the next.

### 4. Keep the newest version of each record

```python
rows = [
    {"id": 1, "status": "new", "v": 1}, {"id": 2, "status": "new", "v": 1},
    {"id": 1, "status": "paid", "v": 3}, {"id": 1, "status": "packed", "v": 2},
]
newest = {}
for row in rows:
    old = newest.get(row["id"])
    if old is None or row["v"] > old["v"]:
        newest[row["id"]] = row
print(list(newest.values()))
```

```output
[{'id': 1, 'status': 'paid', 'v': 3}, {'id': 2, 'status': 'new', 'v': 1}]
```

**Listens for:** you compare versions. `{r["id"]: r for r in rows}` keeps the *last* row, here "packed", which is wrong. **Follow-up:** "Two rows with the same version but different values?" That is a data problem: count it and ask the source.

### 5. Call an API that sometimes fails

```python
import random
import time


def with_retry(call, tries=4, base=0.01, errors=(ConnectionError, TimeoutError)):
    for attempt in range(1, tries + 1):
        try:
            return call()
        except errors as err:
            if attempt == tries:
                raise
            print(f"attempt {attempt} failed: {err}")
            time.sleep(base * 2 ** attempt * random.uniform(0.5, 1.5))


answers = iter([ConnectionError("reset"), TimeoutError("slow"), {"rows": 3}])


def fake_api():
    answer = next(answers)
    if isinstance(answer, Exception):
        raise answer
    return answer


print(with_retry(fake_api))
```

```output
attempt 1 failed: reset
attempt 2 failed: slow
{'rows': 3}
```

**Listens for:** a limit, growing waits with some randomness, and only errors that can pass. A wrong password never gets better. **Follow-up:** "Is it safe to repeat a POST?" Only if the API recognises the repeat, for example through an idempotency key.

### 6. Flatten nested JSON into rows

```python
import json

text = '{"id": 7, "customer": {"city": "Pune"}, "items": [{"sku": "mug", "qty": 2}, {"sku": "lamp"}]}'
order = json.loads(text)
rows = [
    (order["id"], (order.get("customer") or {}).get("city"), item["sku"], item.get("qty", 1))
    for item in order.get("items", [])
]
print(rows)
```

```output
[(7, 'Pune', 'mug', 2), (7, 'Pune', 'lamp', 1)]
```

**Listens for:** the grain changes from order to item, and optional fields are handled. `order["id"]` should fail loudly, because an order without an id is useless. **Follow-up:** "An order without items?" It gives no rows. Is that wanted?

## Spark: what happens

### 7. What happens when you call `count()` on a DataFrame?

`read`, `filter` and `groupBy` only build a plan; Spark is **lazy**. `count()` is an **action**: the optimizer rewrites the plan, and the driver starts a job. The job is cut into **stages** at each shuffle, and each stage runs one **task** per partition on the executors.

**Listens for:** driver, executors, and the reason for laziness: Spark can read fewer columns and filter earlier. **Follow-up:** "You call `count()` and then `write`. Is the work done twice?" Yes, unless you cache or read the written result.

### 8. Which of these cause a shuffle: `filter`, `groupBy`, `withColumn`, `join`, `distinct`?

`groupBy`, `distinct` and most joins do, because rows with the same key must meet. `filter` and `withColumn` work inside a partition, except that a window function in `withColumn` needs its rows together and usually shuffles. A broadcast join does not shuffle the large side.

**Listens for:** a shuffle writes to disk and uses the network. **Follow-up:** "How do you see it?" An `Exchange` in `explain()`, and shuffle read and write in the Spark UI.

### 9. `repartition` or `coalesce`?

`repartition(n)` does a full shuffle and gives even partitions, up or down. `coalesce(n)` only merges partitions without a shuffle, so it is cheap but can only go down and may be uneven.

**Listens for:** the trap that `coalesce(1)` before a write makes one task do the whole last stage. **Follow-up:** "Thousands of small output files?" Repartition by the partition column before writing, or let the table format compact them.

### 10. Join 2 TB of orders to a 5 MB product table

Spark sends the small table to every executor, a **broadcast join**, so the 2 TB stay in place. It does this by itself when the estimated size is at most 10 MB (`spark.sql.autoBroadcastJoinThreshold`).

```python
from pyspark.sql import functions as F

joined = orders.join(F.broadcast(products), "product_id", "left")
joined.explain()          # look for BroadcastHashJoin
```

**Listens for:** the table must fit in the memory of the driver *and* of each executor, and it is larger in memory than as a Parquet file. **Follow-up:** "Could you broadcast the left side of this left join?" No. Unmatched left rows must appear once, so only the right side can be sent.

## Spark: production support

### 11. 199 tasks finish in a minute, one runs for an hour

That is **skew**: one key, often NULL or a default id, owns a large part of the rows. Compare the maximum with the median in the stage page, then count rows per key.

Fix it in this order. Remove or separate NULL keys. Broadcast the other side if it is small. Check that adaptive execution is on; it splits a join partition that is over 256 MB **and** more than 5 times the median. Only then add a random **salt** to the hot key, which also means copying the matching rows on the other side.

**Listens for:** evidence first, and "more executors do not help one task". **Follow-up:** "Does adaptive skew handling help a `groupBy`?" No, it is for joins. For sums, Spark already pre-aggregates before the shuffle.

### 12. The job dies with "out of memory". What do you ask?

"Driver or executor?" The **driver** dies from `collect()`, `toPandas()` or a large broadcast. An **executor** dies from skew, partitions that are too large, or Python workers. When YARN or Kubernetes kills the container, the limit includes the overhead outside the Java heap, and `spark.executor.memoryOverhead` matters.

**Listens for:** that you do not simply double the memory. **Follow-up:** "What does *spill* mean?" The data did not fit and went to disk. It is slow, but it works.

### 13. It took 20 minutes yesterday and two hours today. Nobody changed the code

Compare the two runs stage by stage: input size, number of files, shuffle size, slowest task, lost executors. Typical causes: more data or a rerun of several days; a new hot key; a table that grew over the broadcast limit, so the plan changed to a sort-merge join; many small files; a busy cluster.

**Listens for:** one good and one bad run side by side. **Follow-up:** "The deadline is in one hour." Tell the users first. A larger cluster can be a fair choice for today, with the cause fixed tomorrow.

### 14. A Python UDF made the job slow. Why?

A normal Python UDF sends each row from the Java process to a Python process and back, and the optimizer cannot look inside it. Use built-in functions when they exist. If not, use an Arrow or pandas UDF, which moves data in column batches.

```python
from pyspark.sql import functions as F

# instead of a UDF that cleans a phone number
clean = customers.withColumn("phone", F.regexp_replace("phone", "[^0-9+]", ""))
```

**Listens for:** a measured comparison instead of "UDFs are bad". **Follow-up:** "The filter is inside the UDF?" Then Spark cannot push it down to the files, and it reads everything.

### 15. Yesterday failed halfway. How do you rerun without repeats?

Make the write replaceable. For files partitioned by date, overwrite only the dates in this run:

```python
(daily.write.mode("overwrite")
    .option("partitionOverwriteMode", "dynamic")
    .partitionBy("order_date")
    .parquet("s3://my-company-curated/orders/"))
```

Without the *dynamic* setting the default is static, and this command **deletes all other dates**. With Delta or Iceberg, use `MERGE` on the key after removing repeats from the source.

**Listens for:** that you know this trap. **Follow-up:** "A row moved to another date?" Overwriting one date leaves the old copy in the other. Then you need the merge.

## In production

The same four parts work in a real incident: symptom, mechanism, evidence, choice. Write them in the ticket. Keep the Spark event logs, or you will have no "yesterday" to compare with. Change one setting at a time, and note the time and the cost before and after.

If you have used Spark only on your laptop, say it. "I have not run a large cluster. In the UI I would check these three things" is a good answer, and an invented terabyte is easy to discover.

## Common mistakes

- **Listing settings.** Symptom: you name ten options, and the interviewer asks which one and why. Fix: start with the evidence.
- **"Spark is in memory."** Symptom: you cannot explain the disk in a shuffle. Fix: say that Spark uses memory where it can, and that shuffles write files.
- **`collect()` to look at data.** Symptom: the driver dies. Fix: `show()`, `limit()` or an aggregation.
- **`cache()` everywhere.** Symptom: less memory for the real work and no gain. Fix: cache only what is used more than once, and `unpersist()` it.
- **Silent coding.** Symptom: the interviewer cannot help you. Fix: say your plan and test with one bad row.

## Practice

```exercise
{"task":"Write a function `batches(items, size)` that yields lists of at most `size` items from any iterable, also from a generator. It is asked often, because database loads need it.","hint":"`itertools.islice` takes the next few items from an iterator. Stop when it gives nothing.","solution":"from itertools import islice\n\n\ndef batches(items, size):\n    it = iter(items)\n    while chunk := list(islice(it, size)):\n        yield chunk\n\n\nprint(list(batches((n for n in range(7)), 3)))\n# Python 3.12 and newer have itertools.batched, which yields tuples.\n# Output:\n# [[0, 1, 2], [3, 4, 5], [6]]","lang":"python"}
```

```exercise
{"task":"Write PySpark code for \"the two largest orders per customer\" and say where the shuffle is.","hint":"`row_number` over a window, with a tie-breaker.","solution":"from pyspark.sql import Window\nfrom pyspark.sql import functions as F\n\nw = Window.partitionBy(\"customer_id\").orderBy(F.col(\"amount\").desc(), F.col(\"order_id\"))\ntop2 = orders.withColumn(\"rn\", F.row_number().over(w)).filter(\"rn <= 2\").drop(\"rn\")\n\n# The window needs all rows of a customer in one partition, so there is one shuffle by customer_id.\n# A customer with a huge share of the orders, or NULL as customer_id, makes one slow task.\n# Not run here: it needs Spark and a DataFrame called orders.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"Which line starts work on the cluster?","options":["`df.filter('amount > 0')`","`df.groupBy('city').count()`","`df.write.parquet(path)`"],"answer":2,"why":"A write is an action. The `count()` after `groupBy` returns a new DataFrame, so it is still a plan. That trap is asked often."},{"q":"One task needs an hour, the others a minute. What helps first?","options":["Finding the key that owns most rows","Twice as many executors","A higher broadcast limit without checking"],"answer":0,"why":"One key goes to one task, and more machines do not split it. Look at the evidence, then choose the fix."},{"q":"You overwrite one day with `partitionBy('order_date')` and default settings. What is left?","options":["All days, one of them new","Only the days in this run","Nothing changes"],"answer":1,"why":"The default is static overwrite, which clears the whole path first. Set the mode to dynamic."},{"q":"What is wrong with `def f(x, seen=set())`?","options":["Sets cannot be default values","It is slower","All calls share one set"],"answer":2,"why":"The default is made once, when Python reads the function definition."},{"q":"Why is a pandas UDF usually faster than a normal Python UDF?","options":["It runs in the driver","It moves data in column batches","It never leaves Java"],"answer":1,"why":"It still runs in Python, but the cost of moving data is much lower. A built-in function avoids it completely."}]
```

```cards
[{"q":"Stage","a":"The part of a job between two shuffles. It has one task per partition."},{"q":"Default limit for automatic broadcast","a":"10 MB of estimated size."},{"q":"When does adaptive execution split a skewed join partition?","a":"By default when it is over 256 MB and more than 5 times the median size."},{"q":"repartition and coalesce","a":"Full shuffle with even parts; merge without shuffle, only fewer parts."},{"q":"Generator","a":"Gives values one at a time and can be read once."},{"q":"What makes a retry safe?","a":"A limit, growing waits, only temporary errors, and an action that may be repeated."},{"q":"Why compare a good run with a bad one?","a":"The difference points to the cause: data size, key, plan, files or cluster."}]
```

## Sources

- [Spark: performance tuning, adaptive execution and skew](https://spark.apache.org/docs/latest/sql-performance-tuning.html)
- [Spark: configuration](https://spark.apache.org/docs/latest/configuration.html)
- [PySpark: Arrow and pandas UDFs](https://spark.apache.org/docs/latest/api/python/tutorial/sql/arrow_pandas.html)
- [Python: default parameter values](https://docs.python.org/3/reference/compound_stmts.html#function-definitions)
- [Python `itertools`](https://docs.python.org/3/library/itertools.html)
- [Python `heapq`](https://docs.python.org/3/library/heapq.html)
