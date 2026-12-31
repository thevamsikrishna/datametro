---
title: Joins and aggregations
level: intermediate
minutes: 40
summary: Predict which join Spark will use, choose a better one when needed, and aggregate large data without surprises.
---

## The problem

The shop wants sales per product category. `orders` has 2 billion rows. `products` has 40,000 rows. The query is one line:

```python
orders.join(products, "product_id").groupBy("category").agg(F.sum("amount"))
```

On Monday it takes 4 minutes. On Tuesday somebody adds product descriptions to the `products` table, and the same query takes 50 minutes. Nothing failed and the result is right. What changed?

The answer is the **join strategy**. Spark has several ways to match rows, with very different costs, and picks one from what it knows about table sizes. An engineer who can predict that choice can explain Tuesday in one minute.

This lesson assumes you know what inner, left and anti joins return. If not, start with [Joins](#/02-sql/02-joins).

## Why joining is hard on a cluster

To match an order with its product, both rows must be in the same place. But the orders are spread over 50 machines, and so are the products. Something has to move. The strategies differ in **what** moves.

## Broadcast hash join: copy the small table everywhere

If one table is small, Spark collects it on the driver and sends a full copy to every executor. Each executor builds a lookup table in memory. The large table stays where it is.

Moving 40,000 products to 50 machines is cheap. Moving 2 billion orders is not.

Spark chooses this by itself when it estimates that a side is at most **10 MB** (`spark.sql.autoBroadcastJoinThreshold`). That explains Tuesday: with descriptions, `products` grew past the limit. (On Databricks, the limit for switching at run time is higher, 30 MB.)

You can ask for it:

```python
from pyspark.sql.functions import broadcast

small = products.select("product_id", "category")      # drop the long descriptions
orders.join(broadcast(small), "product_id")
```

The better fix is often the first line. Fewer columns make the table small again.

> **Warning:** The table must fit in the memory of the driver **and** of every executor. A broadcast hint on a table that grows every month is a crash waiting for a date.

## Sort-merge join: the default for two large tables

When both sides are large, Spark shuffles **both** by the join key. All orders and payments with the same `order_id` then sit in the same partition. Each side is sorted, and two sorted lists can be walked through together.

It works at any size and can use disk when memory is short. It costs two shuffles and two sorts.

## Shuffled hash join: skip the sort

Both sides are shuffled, but then the smaller side of each partition becomes a lookup table in memory, and nothing is sorted. It is faster when one side is clearly smaller and each partition of it fits in memory. You can request it with the `shuffle_hash` hint. AQE can also switch to it at run time, but only if you raise a threshold that is 0 by default.

## Nested loop: the one to fear

If there is no equality in the condition, for example `ON o.amount BETWEEN b.low AND b.high`, Spark cannot group by key. It compares rows pair by pair. With a small table on one side this is acceptable. With two large tables it may never finish. In plans it appears as `BroadcastNestedLoopJoin` or `CartesianProduct`.

```flow
{"title":"Which join will Spark use?","nodes":[{"id":"q1","label":"Equality in condition?","col":0,"row":1,"detail":"For example `o.product_id = p.product_id`. Without an equality, hash and merge joins are impossible."},{"id":"nl","label":"Nested loop","col":1,"row":3,"detail":"Every row is compared with every candidate. Acceptable only if one side is small. Try to add an equality, such as the same day."},{"id":"q2","label":"One side small?","col":1,"row":1,"detail":"Spark compares its size estimate with 10 MB by default. A hint overrides the limit."},{"id":"bhj","label":"Broadcast hash join","col":2,"row":0,"detail":"The small side is copied to every executor. The large side does not move. Usually the fastest."},{"id":"smj","label":"Sort-merge join","col":2,"row":1,"detail":"Both sides are shuffled and sorted by key. Safe for two large tables."},{"id":"aqe","label":"AQE checks real sizes","col":3,"row":1,"detail":"After the shuffle files are written, Spark knows true sizes. It can switch to a broadcast join, or split partitions that are too large."}],"edges":[["q1","nl","no"],["q1","q2","yes"],["q2","bhj","yes"],["q2","smj","no"],["smj","aqe","at run time"]]}
```

## See which one you got

Look for these names in `explain()` or in the SQL tab of the Spark UI:

| In the plan | Meaning |
|---|---|
| `BroadcastExchange`, `BroadcastHashJoin` | Small side copied; one side moved |
| `Exchange`, `Sort`, `SortMergeJoin` | Both sides shuffled and sorted |
| `ShuffledHashJoin` | Both sides shuffled, no sort |
| `BroadcastNestedLoopJoin`, `CartesianProduct` | Pair by pair; check whether you meant it |

A caution about estimates: Spark often knows only the size of the files, not how many rows pass a filter. A 5 GB table filtered down to 1,000 rows may still be planned as a sort-merge join. **Adaptive Query Execution** repairs this after the shuffle has been written: it sees the real size and can change to a broadcast join. It saves the sort, though the shuffle writing already happened. A `broadcast` hint avoids that too, if you know the filtered side is always small.

## Aggregations: total locally, then combine

`groupBy` needs all rows of a group in one place, so it shuffles. For sums, counts, minimums and maximums Spark first makes partial totals in each partition. Only those travel. In the plan you see two `HashAggregate` lines with an `Exchange` between them.

```steps
{"title":"Sales per category, step by step","steps":[{"title":"Broadcast products","text":"40,000 rows with two columns are copied to each executor."},{"title":"Join without moving orders","text":"Each task reads its orders, looks up the category and keeps `category` and `amount`."},{"title":"Partial total","text":"Each task sums per category. A partition of a million orders becomes, say, 30 rows."},{"title":"Shuffle","text":"Only these small totals move: number of tasks times 30 rows."},{"title":"Final total","text":"The partial sums of each category are added together."}]}
```

Not every aggregate shrinks so well:

- `countDistinct` must remember every distinct value. On billions of rows this is heavy. `approx_count_distinct` gives an estimate, with a default maximum relative standard deviation of 5%, in a small fixed amount of memory.
- `collect_list` keeps every value. A group with 50 million rows becomes one enormous row and may crash an executor.
- Grouping by an almost unique column, such as `order_id`, saves nothing in the partial step.

## Joins that multiply rows

The most expensive join bug is not slow; it is wrong. If `product_id` appears twice in `products`, every order of that product comes out twice, and sales double.

```python
dupes = products.groupBy("product_id").count().filter("count > 1")
assert dupes.isEmpty(), "products must have one row per product_id"
```

Make this check part of the pipeline. Also remember that `NULL` keys never match in a normal join: orders without a product vanish from an inner join.

When you only need to know whether a match exists, use `left_semi` (keep orders that have a payment) or `left_anti` (keep orders that do not). They never multiply rows.

```python
unpaid = orders.join(payments, "order_id", "left_anti")
```

## In production

- Join order: filter and drop columns **before** the join. Every byte you do not carry is a byte you do not shuffle.
- Dimension tables grow. Log their size, and prefer automatic choice to a fixed hint for tables you do not control.
- If two large tables are joined on the same key every day, their layout can be prepared to avoid the shuffle: bucketed tables in plain Spark, or a layout Spark can recognise in some table formats. Measure first; it adds maintenance.
- Compare row counts before and after each join. A sudden increase means duplicate keys.
- Watch for one key with a huge share of rows, such as a "guest" customer. That is [skew](#/05-spark-databricks/07-skew-and-tuning).

> **Interview:** "How do you optimise a join of a 1 TB table with a 50 MB table?" Reduce columns, broadcast the small one, check memory on driver and executors, confirm `BroadcastHashJoin` in the plan. Then say what you would do if the 50 MB became 5 GB.

## Common mistakes

- **Broadcasting too much.** Symptom: driver or executor out of memory, or a broadcast timeout (300 seconds by default). Fix: remove the hint, or cut columns and rows first.
- **Joining on duplicate keys.** Symptom: totals are too high. Fix: check that the key is unique on one side.
- **Joining with different types.** Symptom: slow join or missing matches, because one side is text and the other a number. Fix: cast to the same type when you clean the data.
- **Same column name on both sides.** Symptom: "Reference is ambiguous". Fix: join with `on="product_id"`, which keeps one copy, or rename before joining.
- **Accidental pair-by-pair join.** Symptom: the job never ends and the plan shows a nested loop. Fix: add an equality to the condition.
- **`collect_list` on a huge group.** Symptom: one task dies again and again. Fix: aggregate to numbers, or limit the group.

## Practice

```exercise
{"task":"Predict the strategy and say what moves. Defaults apply. (a) 500 GB orders with a 3 MB country table. (b) 500 GB orders with 200 GB payments on order_id. (c) 500 GB orders with a 6 KB table of price bands, `amount >= low AND amount < high`. (d) 500 GB orders with an 80 GB customers table filtered to one city, 2 MB after the filter.","hint":"In (d), what does Spark know before it runs, and what does it know after the shuffle?","solution":"(a) Broadcast hash join. Only the country table moves.\n(b) Sort-merge join. Both tables are shuffled and sorted.\n(c) BroadcastNestedLoopJoin. No equality, but the bands table is tiny, so it is copied and each order is compared with a few bands. Fine here.\n(d) It depends on the estimate. It may be planned as sort-merge and changed by AQE to a broadcast join after the shuffle of customers is written. A broadcast hint on the filtered customers avoids shuffling orders at all.","lang":"text"}
```

```exercise
{"task":"Write PySpark that returns total paid amount per category for March, with as little data moved as possible. Tables: orders(order_id, product_id, amount, status, dt, 70 more columns), products(product_id, category, description, 20 more columns). Orders without a known product must appear under 'unknown'.","hint":"Filter and select before joining. Which join type keeps orders that have no product?","solution":"from pyspark.sql import functions as F\n\no = (orders\n     .filter(\"dt >= '2026-03-01' AND dt < '2026-04-01' AND status = 'PAID'\")\n     .select(\"product_id\", \"amount\"))\np = products.select(\"product_id\", \"category\")\n\nresult = (o.join(F.broadcast(p), \"product_id\", \"left\")\n           .groupBy(F.coalesce(\"category\", F.lit(\"unknown\")).alias(\"category\"))\n           .agg(F.sum(\"amount\").alias(\"sales\")))","lang":"python"}
```

## Check yourself

```quiz
[{"q":"What moves over the network in a broadcast hash join?","options":["Both tables, by join key","Only the large table","A copy of the small table to every executor"],"answer":2,"why":"The large table stays in place. That is why it is so much cheaper than shuffling both."},{"q":"What is the default size limit for an automatic broadcast join?","options":["10 MB","128 MB","1 GB"],"answer":0,"why":"`spark.sql.autoBroadcastJoinThreshold` is 10 MB. 128 MB is the default size of a file read partition, which is easy to mix up."},{"q":"After joining orders to customers, the number of orders went up. What is the likely cause?","options":["A shuffle problem","Duplicate customer keys","NULL keys"],"answer":1,"why":"Each duplicate key multiplies matching rows. NULL keys do the opposite: they lose rows in an inner join."},{"q":"Why does `sum` shuffle much less data than `collect_list`?","options":["Sums run on the driver","`sum` skips the shuffle completely","Partial sums shrink each partition to one row per group before the shuffle"],"answer":2,"why":"`collect_list` has to carry every value. `sum` still shuffles, but only partial results."},{"q":"A plan shows `BroadcastNestedLoopJoin` for two big tables. What should you check first?","options":["Whether the join condition has an equality","The number of shuffle partitions","Whether the tables are cached"],"answer":0,"why":"Spark uses a nested loop when there is no equality to hash or sort on."}]
```

```cards
[{"q":"Broadcast hash join","a":"The small table is copied to every executor; the large one does not move."},{"q":"Sort-merge join","a":"Both tables are shuffled by key and sorted, then walked together. Safe for two large tables."},{"q":"Shuffled hash join","a":"Both tables are shuffled; the smaller side of each partition becomes a lookup table in memory. No sort."},{"q":"When does Spark use a nested loop?","a":"When the join condition has no equality."},{"q":"What can AQE change about a join?","a":"Turn a sort-merge join into a broadcast join when a side is really small, and split skewed partitions."},{"q":"left_semi and left_anti","a":"Semi keeps left rows that have a match. Anti keeps those that do not. Neither multiplies rows."},{"q":"What is partial aggregation?","a":"Totalling inside each partition before the shuffle, so that only small results move."},{"q":"Cheaper `countDistinct`?","a":"`approx_count_distinct`, if an estimate is good enough."}]
```

## Sources

- [Join strategies and hints](https://spark.apache.org/docs/latest/sql-performance-tuning.html#join-strategy-hints-for-sql-queries)
- [Join hints in SQL](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-hints.html)
- [JOIN syntax and types](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-join.html)
- [approx_count_distinct](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.approx_count_distinct.html)
