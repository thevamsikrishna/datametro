---
title: DataFrames in PySpark
level: intermediate
minutes: 40
summary: Read messy files with a schema, clean and reshape them with column expressions, and write the result safely.
---

## The problem

The payments provider drops a CSV file into your lake every night. It looks simple:

```text
payment_id,order_id,amount,currency,paid_at
P-1001,5001,249.90,INR,2026-03-01 09:15:00
P-1002,5002,,INR,2026-03-01 09:20:00
P-1003,5003,abc,INR,2026-03-01 10:02:00
P-1003,5003,99.00,INR,2026-03-01 10:05:00
```

There is an empty amount, a word where a number belongs, and a payment that appears twice. The finance team needs a clean table by morning, and the real file has 300 million rows.

A **DataFrame** is Spark's answer: a table with named, typed columns, spread over many machines. You write operations on columns. Spark applies them to every partition, many at the same time.

## Two differences from pandas

If you know pandas, two habits must change.

- **A Spark DataFrame cannot be changed.** Every operation returns a new DataFrame. `df.filter(...)` on its own does nothing useful; you must keep the result.
- **Rows have no fixed order and no index.** Data sits on many machines. "The first row" has no meaning until you sort.

Also, no data is processed when you write a transformation. Work starts with an action. [The next lesson](#/05-spark-databricks/04-lazy-evaluation-catalyst) explains why.

## Reading with a schema

A **schema** is the list of column names and types. You can ask Spark to guess it (`inferSchema`), but for CSV that means an extra pass over the data, and the guess can change from one day to the next. In a pipeline, write it down.

```python
from pyspark.sql import functions as F

schema = """
  payment_id STRING, order_id BIGINT, amount STRING,
  currency STRING, paid_at STRING, _corrupt_record STRING
"""

raw = (
    spark.read
    .schema(schema)
    .option("header", True)
    .option("mode", "PERMISSIVE")
    .csv("s3://my-company-raw/payments/dt=2026-03-01/")
)
```

Here `amount` is read as text on purpose. Raw data should be read without losing anything; we convert it in the next step, where we can see what goes wrong.

The `mode` option decides what happens to lines that do not fit: `PERMISSIVE` keeps them (the default) and can put the original line in `_corrupt_record`, `DROPMALFORMED` silently drops them, and `FAILFAST` stops the job. Avoid silent dropping.

Parquet files carry their own schema, so none of this is needed for them.

## Working with columns

A few methods cover most of the work:

```python
typed = raw.select(
    "payment_id",
    "order_id",
    F.expr("try_cast(amount AS DECIMAL(12,2))").alias("amount"),
    F.upper(F.trim("currency")).alias("currency"),
    F.try_to_timestamp("paid_at", F.lit("yyyy-MM-dd HH:mm:ss")).alias("paid_at"),
    F.col("amount").alias("amount_raw"),
)

flagged = typed.withColumn(
    "problem",
    F.when(F.col("amount_raw").isNull(), "amount missing")
     .when(F.col("amount").isNull(), "amount not a number")
     .when(F.col("paid_at").isNull(), "bad timestamp"),
)

good = flagged.filter(F.col("problem").isNull()).drop("problem", "amount_raw")
bad = flagged.filter(F.col("problem").isNotNull())
```

- `select` chooses and calculates columns.
- `withColumn` adds or replaces one column.
- `filter` (the same as `where`) keeps rows.
- `F.when(...).otherwise(...)` is SQL's `CASE`. Without `otherwise`, the result is `NULL`.

**Why `try_cast`?** Since Spark 4, SQL's stricter ANSI rules are on by default. `CAST('abc' AS INT)` stops the job with an error. `try_cast` returns `NULL` so that you can catch the row and report it. Use a normal cast when bad data *should* stop the job.

**Why `DECIMAL` for money?** Floating-point numbers cannot store 0.10 exactly. Totals drift by small amounts, and finance will notice.

```steps
{"title":"The payments file, step by step","steps":[{"title":"Read as text","text":"All four rows arrive. Nothing is lost, not even `abc`."},{"title":"Convert carefully","text":"`try_cast` gives 249.90, NULL, NULL, 99.00. The original text stays in `amount_raw`."},{"title":"Label problems","text":"P-1002 is `amount missing`. The first P-1003 is `amount not a number`."},{"title":"Split","text":"Good rows continue. Bad rows go to a separate table, called a **quarantine**, with the reason."},{"title":"Remove duplicates","text":"A window keeps the latest row for each payment id. Here the good P-1003 is already alone."},{"title":"Write","text":"Clean rows are written per day, so that running the job again replaces the day and does not add to it."}]}
```

## Removing duplicates the predictable way

`dropDuplicates(["payment_id"])` keeps one row per id, but **which** one is not defined. If you want the latest, say so with a [window function](#/02-sql/05-window-functions):

```python
from pyspark.sql.window import Window

latest_first = Window.partitionBy("payment_id").orderBy(F.col("paid_at").desc())

clean = (
    good.withColumn("rn", F.row_number().over(latest_first))
        .filter("rn = 1")
        .drop("rn")
)
```

## NULL behaves differently from a value

`NULL` means unknown. Comparing with it gives `NULL`, not true or false, and `filter` keeps only true.

```python
clean.filter(F.col("currency") != "INR")             # also loses rows where currency is NULL
clean.filter(~F.col("currency").eqNullSafe("INR"))   # keeps them
```

Use `isNull()`, `isNotNull()`, `F.coalesce(a, b)` for a fallback value, and `eqNullSafe` when `NULL` should count as an ordinary value.

## SQL or Python?

Both. A DataFrame can be queried with SQL, and the result is a DataFrame again:

```python
clean.createOrReplaceTempView("payments")

daily = spark.sql("""
  SELECT DATE(paid_at) AS day, currency, SUM(amount) AS total
  FROM payments
  GROUP BY DATE(paid_at), currency
""")
```

The two go through the same optimizer, so neither is faster. SQL reads well for joins and aggregates. Python is better for reusable functions, loops over column names and tests.

## Avoid row-by-row Python

A **UDF** (user-defined function) lets you run your own Python on rows. It costs you twice. Rows must travel between Spark's engine and a Python process, and the optimizer cannot look inside your function.

```python
@F.udf("string")
def clean_code(s):
    return s.strip().upper() if s else None

df.withColumn("currency", clean_code("currency"))         # works, slower
df.withColumn("currency", F.upper(F.trim("currency")))    # stays in the engine
```

Look in `pyspark.sql.functions` first; it has hundreds of functions. If you truly need Python, a **pandas UDF** works on whole batches of values. Since Spark 4.2, ordinary Python UDFs also use the faster Arrow format by default, which narrows the gap but does not remove it.

## Writing

```python
(clean.withColumn("dt", F.to_date("paid_at"))
      .write.mode("overwrite")
      .partitionBy("dt")
      .option("partitionOverwriteMode", "dynamic")
      .parquet("s3://my-company-curated/payments/"))
```

`mode` can be `append`, `overwrite`, `ignore` or `errorifexists` (the default). With partitioned files, plain `overwrite` replaces **the whole path**. The `dynamic` option limits it to the partitions in this DataFrame. That makes the job safe to run twice, which is called **idempotent**.

A write creates a folder with several files, usually one or more per partition, not one file.

## In production

- Keep one function per step that takes a DataFrame and returns a DataFrame. You can then test it with five rows.
- Chain them: `df.transform(clean_payments).transform(add_day)`.
- Count and store how many rows went to quarantine. An alert on "more than 1% bad" finds problems before finance does.
- Name columns explicitly. `select("*")` into a table breaks when the source adds a column.
- Set the time zone: `spark.conf.set("spark.sql.session.timeZone", "UTC")`. The default is the machine's own zone, so results can differ between a laptop and a cluster.

> **Tip:** Adding 50 columns with 50 `withColumn` calls in a loop makes a very deep plan that is slow to analyse. Use one `select`, or `withColumns` with a dictionary.

## Common mistakes

- **Ignoring the result.** Symptom: "my filter does nothing". Fix: DataFrames do not change; assign the new one.
- **Using `and`, `or`, `not` between columns.** Symptom: "Cannot convert column into bool". Fix: use `&`, `|`, `~`, and put each condition in brackets.
- **`inferSchema` in a pipeline.** Symptom: a column is a number on Monday and text on Tuesday. Fix: give an explicit schema.
- **Plain overwrite on a partitioned path.** Symptom: today's run deleted last month. Fix: dynamic partition overwrite, or a [Delta table](#/05-spark-databricks/09-delta-lake) with `replaceWhere`.
- **`dropDuplicates` where order matters.** Symptom: a different row survives in each run. Fix: `row_number` with a clear order.
- **Looking at data with `collect()`.** Symptom: the driver crashes. Fix: `show(20)` or `limit(20)`.

## Practice

```exercise
{"task":"You have `orders(order_id, customer_id, country, amount, status, order_ts)`. Produce one row per customer with: number of paid orders, total paid amount, and the date of their latest order of any status. Use one groupBy.","hint":"Aggregates can contain a condition: put `F.when(...)` inside `F.sum` or `F.count`. `count` ignores NULL.","solution":"paid = F.col(\"status\") == \"PAID\"\n\nsummary = (\n    orders.groupBy(\"customer_id\")\n    .agg(\n        F.count(F.when(paid, 1)).alias(\"paid_orders\"),\n        F.coalesce(F.sum(F.when(paid, F.col(\"amount\"))), F.lit(0)).alias(\"paid_amount\"),\n        F.to_date(F.max(\"order_ts\")).alias(\"last_order_date\"),\n    )\n)","lang":"python"}
```

```exercise
{"task":"This line fails: `df.filter(df.status == 'PAID' and df.amount > 100)`. Explain why and fix it. Then change it so that rows with a NULL amount are kept too.","hint":"Python's `and` wants a true or false value, but a column is an expression. Also remember operator order: `&` binds tighter than `==`.","solution":"# Python `and` asks a Column for True or False, which it cannot give.\ndf.filter((df.status == \"PAID\") & (df.amount > 100))\n\n# NULL > 100 is NULL, and filter drops it, so ask for it explicitly.\ndf.filter((df.status == \"PAID\") & ((df.amount > 100) | df.amount.isNull()))","lang":"python"}
```

## Check yourself

```quiz
[{"q":"What does `df.withColumn('x', F.lit(1))` do to `df`?","options":["Nothing; it returns a new DataFrame","Adds column x to df in place","Writes df to disk"],"answer":0,"why":"DataFrames are immutable. Keep the returned value or the new column is lost."},{"q":"In Spark 4 with default settings, what does `CAST('abc' AS INT)` do?","options":["Returns 0","Returns NULL","Fails with an error"],"answer":2,"why":"ANSI mode is on by default since Spark 4. NULL was the Spark 3 default; `try_cast` still gives it."},{"q":"`filter(country != 'IN')` runs on a column with NULLs. What happens to rows where country is NULL?","options":["They are kept","They are dropped","The job fails"],"answer":1,"why":"NULL != 'IN' is NULL, not true, and filter keeps only true. Use eqNullSafe or isNull to keep them."},{"q":"Why prefer `F.upper(F.trim('c'))` over a Python UDF that does the same?","options":["The UDF gives a wrong result","UDFs are not allowed in production","The built-in functions stay in the engine and can be optimised"],"answer":2,"why":"A UDF is allowed and correct, but rows must go to a Python process and the optimizer cannot see inside it."},{"q":"Which is faster for the same logic, SQL or the DataFrame API?","options":["Neither; both use the same optimizer","SQL","The DataFrame API"],"answer":0,"why":"Both become the same kind of plan. Choose by readability and testing."}]
```

```cards
[{"q":"What is a DataFrame?","a":"A table with named, typed columns whose rows are spread over many machines."},{"q":"What is a schema?","a":"The list of column names and types."},{"q":"`cast` or `try_cast`?","a":"`cast` stops on bad input under ANSI mode. `try_cast` returns NULL so that you can handle the row."},{"q":"What does `F.when` do without `otherwise`?","a":"Returns NULL when no condition matches."},{"q":"Why not `dropDuplicates` for 'latest row'?","a":"It does not promise which row survives. Use `row_number` with an order."},{"q":"What does dynamic partition overwrite do?","a":"Replaces only the partitions that are in the new data, not the whole path."},{"q":"Why is a Python UDF slow?","a":"Rows leave the engine for a Python process, and the optimizer cannot see what the function does."},{"q":"What is a quarantine table?","a":"A place for rejected rows with the reason, so that nothing disappears silently."}]
```

## Sources

- [Spark SQL, DataFrames and Datasets guide](https://spark.apache.org/docs/latest/sql-programming-guide.html)
- [CSV files: read modes and options](https://spark.apache.org/docs/latest/sql-data-sources-csv.html)
- [ANSI compliance and the try functions](https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html)
- [Apache Arrow in PySpark, including UDFs](https://spark.apache.org/docs/latest/api/python/tutorial/sql/arrow_pandas.html)
- [PySpark functions reference](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html)
