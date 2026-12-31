---
title: Lazy evaluation and the optimizer
level: intermediate
minutes: 35
summary: Read a Spark plan, explain what the optimizer changed, and avoid running the same work twice.
---

## The problem

You write this in a notebook. The orders table has 80 columns and three years of data:

```python
orders = spark.read.parquet("s3://my-company-curated/orders/")   # partitioned by dt
wide = orders.withColumn("tax", F.col("amount") * 0.18)
march = wide.filter("dt >= '2026-03-01' AND dt < '2026-04-01'")
result = march.select("order_id", "amount", "tax")
```

It returns in a second. Your manager is impressed: three years of data in one second! Then you add `result.count()` and wait two minutes.

Two questions follow. What was Spark doing in that first second? And did it really calculate tax for three years of orders before throwing most of them away, as your code says?

The answers are **nothing yet**, and **no**. Both come from one design decision: Spark waits.

## Lazy evaluation

Operations come in two kinds.

- **Transformations** describe a new DataFrame: `select`, `filter`, `withColumn`, `join`, `groupBy(...).agg(...)`. They return at once.
- **Actions** need a result: `count`, `show`, `collect`, `toPandas`, `write`. They start the work.

This is called **lazy evaluation**. Think of a shopping list. You do not drive to the shop each time you write an item. You finish the list, see that three items are in the same aisle, and make one trip.

Waiting lets Spark see the whole chain and rearrange it. In the example it moves the date filter to the front, reads only March, and picks 3 columns out of 80.

Laziness is not total. Reading files makes Spark list them and find the schema. Some operations, such as `inferSchema` on CSV, read data straight away.

## From your code to a plan

The part of Spark that rearranges your query is **Catalyst**, the optimizer. It works in steps.

```steps
{"title":"What Catalyst does with a query","steps":[{"title":"Parse","text":"SQL text or DataFrame calls become a tree of operations. At this point nobody has checked whether the columns exist."},{"title":"Analyse","text":"Names are looked up. A wrong column name fails here with an `AnalysisException`, before any data is processed."},{"title":"Optimise the logic","text":"Rules rewrite the tree without changing the result: move filters closer to the source, drop unused columns, calculate constants once, remove pointless steps."},{"title":"Choose a physical plan","text":"The logical plan says **what**, such as join. The physical plan says **how**, such as broadcast hash join or sort-merge join. Spark uses size estimates to choose."},{"title":"Generate code","text":"Neighbouring operations are fused into one piece of Java code, so a row passes through filter and calculation in one loop. This is called whole-stage code generation."},{"title":"Adjust while running","text":"Adaptive Query Execution looks at real sizes after each shuffle and improves the rest of the plan."}]}
```

The most valuable rewrites are about reading less:

- **Column pruning**: read only the columns you use. Parquet stores columns separately, so 3 of 80 columns is a real saving.
- **Predicate pushdown**: hand the filter to the file reader. Parquet keeps the minimum and maximum of each column per block, so whole blocks can be skipped.
- **Partition pruning**: if folders are split by `dt`, skip folders that cannot match.

## Reading a plan

`explain` shows the plan without running the query:

```python
result.explain(mode="formatted")
```

A simplified example output:

```text
== Physical Plan ==
* Project (3)
+- * ColumnarToRow (2)
   +- Scan parquet (1)

(1) Scan parquet
Output [3]: [order_id, amount, dt]
Location: InMemoryFileIndex [s3://my-company-curated/orders]
PartitionFilters: [isnotnull(dt), (dt >= 2026-03-01), (dt < 2026-04-01)]
PushedFilters: []
ReadSchema: struct<order_id:bigint,amount:decimal(12,2)>
```

Read it **from the bottom up**: data starts at the scan. Then ask four questions.

1. **`PartitionFilters`**: is my date filter here? If it is empty, Spark will read every day.
2. **`PushedFilters`**: which other filters reach the file reader?
3. **`ReadSchema`**: only the columns I need?
4. **`Exchange`**: how many are there? Each one is a shuffle. This plan has none.

A star or a number such as `*(1)` marks operations fused into one piece of code. With Adaptive Query Execution you may also see `AdaptiveSparkPlan isFinalPlan=false`. That means the plan can still change. The final one is in the Spark UI after the run.

```flow
{"title":"What you wrote and what runs","nodes":[{"id":"w1","label":"Read all 80 columns","col":0,"row":0,"detail":"Your code starts from the whole table."},{"id":"w2","label":"Add tax to every row","col":1,"row":0,"detail":"As written, tax is calculated for three years of orders."},{"id":"w3","label":"Keep March","col":2,"row":0,"detail":"As written, the filter comes after the calculation."},{"id":"w4","label":"Select 3 columns","col":3,"row":0,"detail":"The last step throws away 77 columns that were already read."},{"id":"r1","label":"Read only March folders","col":0,"row":1,"detail":"Partition pruning. The filter moved to the very start, so other months are never opened."},{"id":"r2","label":"Only needed columns","col":1,"row":1,"detail":"Column pruning. Parquet lets Spark skip the other columns on disk."},{"id":"r3","label":"Calculate tax","col":2,"row":1,"detail":"Now done only for March rows, fused with the scan into one loop where possible."}],"edges":[["w1","w2","as written"],["w2","w3",""],["w3","w4",""],["r1","r2","as run"],["r2","r3",""]]}
```

## Things that block the optimizer

Catalyst can only move what it understands.

- **A UDF is a closed box.** Spark cannot push `my_udf(status) = 'PAID'` into Parquet, because it cannot know what the function does.
- **A calculation on the filter column.** `WHERE date_format(dt, 'yyyy-MM') = '2026-03'` on a partition column is harder to use than a plain range. Write `dt >= '2026-03-01' AND dt < '2026-04-01'`. The habit works in every engine.
- **Type mismatch.** Comparing a text column with a number adds a cast around the column. The filter may then not be pushed.
- **Bad size estimates.** Spark may think a table is huge when it is small after filtering. AQE repairs many of these cases at run time.

## The trap: work that runs twice

Because a DataFrame is a recipe and not a result, each action cooks the recipe again:

```python
clean = expensive_cleaning(raw)      # nothing runs

print(clean.count())                 # runs the cleaning
clean.write.parquet("...")           # runs the cleaning AGAIN
```

Two honest solutions:

- **Cache it**, if it is used several times and fits. `clean.cache()` marks it; the first action fills the cache; later actions read it. The default for DataFrames keeps data in memory and uses disk for what does not fit. Call `clean.unpersist()` when done.
- **Write it, then read it back.** For big steps this is often better. The result survives a crash, and other jobs can use it.

Often there is a third: remove the extra action. If you only want a row count for monitoring, `observe` collects it during the write:

```python
from pyspark.sql import Observation

obs = Observation("quality")
(clean.observe(obs, F.count(F.lit(1)).alias("rows"),
                    F.sum(F.col("amount").isNull().cast("int")).alias("null_amounts"))
      .write.mode("overwrite").parquet("s3://my-company-curated/clean/"))
print(obs.get)      # Example output: {'rows': 1200345, 'null_amounts': 12}
```

> **Warning:** Caching is not free. It takes memory away from joins and sorts. Cache only what is used at least twice, and only after you have seen the repeated work in the Spark UI.

## In production

- Compare plans before and after an upgrade for your most important jobs. A changed join type explains many "it got slower" reports.
- In code review, ask for `explain` on new queries over large tables, and check `PartitionFilters` and the number of `Exchange` lines.
- Error position can mislead. A cast that fails is reported at the `write` line, because that is where work ran, not where you wrote the cast.
- Remove leftover `count()` and `show()` calls from notebooks before scheduling them. Each may repeat hours of work.
- A lazy recipe reads its source when it runs. If the source files are replaced between two actions, the two results can differ.

> **Interview:** "What is the benefit of lazy evaluation?" Say two things: Spark sees the whole query and can reorder it, and it avoids storing results between steps. Then give the cost: repeated actions repeat the work.

## Common mistakes

- **Timing transformations.** Symptom: "the join takes 0.1 seconds, the write is slow". Fix: the write runs everything before it; use the Spark UI to see which stage was slow.
- **`count()` for progress messages.** Symptom: a job takes three times longer than expected. Fix: remove them, or use `observe`.
- **`cache()` with no second use.** Symptom: memory pressure and no speed gain. Fix: delete the cache call.
- **Expecting `cache()` to act at once.** Symptom: the Storage tab is empty. Fix: caching is lazy too; it fills during the next action, and only for the partitions that action touches.
- **Hiding filters in a UDF.** Symptom: `PushedFilters` is empty and the whole table is read. Fix: use column expressions.

## Practice

```exercise
{"task":"How many times is the raw file read by this code, and how would you bring it down to one? `df = spark.read.json(path, schema=s).filter('amount > 0')` then `df.count()`, `df.show(5)`, `df.write.parquet(out)`.","hint":"Count the actions. `show(5)` is an action too, but does it need all the data?","solution":"Three actions, so three reads. `count` and `write` read everything. `show(5)` usually reads only the first partition or a few, because it stops when it has enough rows.\n\nTo read once: drop `show`, and replace `count` with `observe` on the write.\n\nfrom pyspark.sql import Observation\nobs = Observation('load')\ndf.observe(obs, F.count(F.lit(1)).alias('rows')).write.parquet(out)\nprint(obs.get['rows'])\n\nAnother way is df.cache() before the count, if the data fits.","lang":"text"}
```

```exercise
{"task":"A plan shows `PartitionFilters: []` and `ReadSchema` with 80 columns, although the query is `SELECT * FROM orders WHERE substring(dt, 1, 7) = '2026-03'`. `dt` is a text partition column such as '2026-03-14'. Name both problems and rewrite the query for a report that needs order_id and amount.","hint":"One problem is about columns, the other about how the filter is written.","solution":"-- 1. SELECT * asks for all 80 columns.\n-- 2. The function around dt makes the filter harder to use for skipping folders.\nSELECT order_id, amount\nFROM orders\nWHERE dt >= '2026-03-01' AND dt < '2026-04-01';\n-- Check with EXPLAIN FORMATTED: PartitionFilters should now show the range.","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"Which of these starts work on the data?","options":["`filter`","`join`","`write`","`withColumn`"],"answer":2,"why":"`write` is an action. The others only add a step to the plan, even an expensive one like join."},{"q":"Your code filters after adding a calculated column. In which order does Spark usually run them?","options":["Exactly as written","Filter first, when the filter does not depend on the new column","Both at the same time on different machines"],"answer":1,"why":"Catalyst pushes filters toward the source when the result stays the same."},{"q":"You call `count()` and then `write` on the same uncached DataFrame. What happens?","options":["The whole recipe runs twice","The second action reuses the first result","Spark raises an error"],"answer":0,"why":"A DataFrame is a recipe. Spark may reuse shuffle files inside one application in some cases, but you cannot rely on it to save the reading and cleaning."},{"q":"What does an `Exchange` in a plan mean?","options":["A type conversion","A shuffle or a broadcast that moves data","A cached table"],"answer":1,"why":"Exchange nodes move data between machines. They are the first thing to count when you look for cost."},{"q":"Why is a filter inside a Python UDF often slower?","options":["Spark cannot see inside it, so it cannot skip files or columns early","Python filters are wrong for NULL","UDFs always run on the driver"],"answer":0,"why":"UDFs run on executors, but they are closed boxes for the optimizer, so the data is read first and filtered later."}]
```

```cards
[{"q":"Transformation or action?","a":"A transformation describes a new DataFrame. An action needs a result and starts work."},{"q":"What is Catalyst?","a":"Spark's query optimizer. It rewrites your query and chooses how to run it."},{"q":"Predicate pushdown","a":"Giving a filter to the file reader so that it can skip blocks that cannot match."},{"q":"Column pruning","a":"Reading only the columns the query uses."},{"q":"Partition pruning","a":"Skipping whole folders, using a filter on the partition column."},{"q":"How do you read a physical plan?","a":"From the bottom up, starting with the scan. Check filters, columns and the number of Exchange nodes."},{"q":"What does `cache()` do immediately?","a":"Only marks the DataFrame. The next action fills the cache."},{"q":"How can you count rows without an extra action?","a":"Use `observe` with an `Observation` during the write."}]
```

## Sources

- [Spark SQL performance tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html)
- [EXPLAIN statement](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-explain.html)
- [Parquet files: pushdown and partition discovery](https://spark.apache.org/docs/latest/sql-data-sources-parquet.html)
- [DataFrame.observe in PySpark](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.observe.html)
- [Spark SQL: Relational Data Processing in Spark, the Catalyst paper](https://people.csail.mit.edu/matei/papers/2015/sigmod_spark_sql.pdf)
