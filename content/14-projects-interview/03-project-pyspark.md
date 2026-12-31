---
title: Project: a PySpark medallion pipeline
level: intermediate
minutes: 150
summary: Build a batch PySpark pipeline with bronze, silver, quarantine and gold layers, and prove its numbers with a check.
---

## The problem

An online shop sends one CSV file of orders per day. Orders can come again the next day with a new status. Some rows have no customer, a broken time or an amount that is not a number. Finance wants paid revenue per day.

A script that reads the files, drops what it cannot parse and adds up the rest will give *a* number. When finance asks why it differs from the shop's own total, you cannot answer: the bad rows are gone, and nobody knows which version of an order was counted.

You will build a pipeline that can answer. It uses Apache Spark through PySpark, and it runs on your laptop with the same code that would run on a cluster.

## The layers

The **medallion** pattern gives each layer one job. It is a convention. Spark does not know the words bronze, silver and gold. More in [Medallion architecture](#/04-modeling-warehousing/07-medallion).

```flow
{"title":"Daily orders to paid revenue","nodes":[{"id":"csv","label":"CSV files","col":0,"row":0,"detail":"`data/orders_2026-12-01.csv` and so on, one per day. Never changed by the pipeline."},{"id":"bronze","label":"Bronze: as received","col":1,"row":0,"detail":"Every column as text, plus the file name. One folder per load date, replaced as a whole on a rerun. Text means that no value can be lost by a failed conversion."},{"id":"silver","label":"Silver: clean orders","col":2,"row":0,"detail":"Real types and one row per `order_id`: the version with the newest `updated_at`. Refunded orders are here too, because they are valid orders."},{"id":"quar","label":"Quarantine","col":2,"row":1,"detail":"Rows that failed a rule, with the original text and all reasons. A growing number here is an alert for the team that sends the file."},{"id":"gold","label":"Gold: paid per day","col":3,"row":0,"detail":"One row per day with revenue and number of orders. Only the status `paid` counts. The business definition lives here and nowhere else."}],"edges":[["csv","bronze","read as text"],["bronze","silver","valid, newest"],["bronze","quar","invalid + reason"],["silver","gold","sum per day"]]}
```

## Step 1: get Spark running

Spark 4.3 needs Python 3.11 or newer and Java 17 or newer. Choose one way.

**On Linux, macOS or WSL**, with Java installed:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install pyspark==4.3.0
```

**On Windows, or without Java**, use Docker. This command (one line, for PowerShell) starts Spark in a container that sees your project folder as `/work`:

```text
docker run --rm --user root -v "${PWD}:/work" -w /work apache/spark:4.3.0-python3 /opt/spark/bin/spark-submit pipeline.py 2026-12-01
```

Spark on Windows without WSL or Docker also needs a helper program, `winutils.exe`. Writing files fails without it, and it is the most common reason why beginners give up here.

> **Warning:** We did not run the Spark code of this lesson. It was checked against the Spark 4.3 documentation, and the Spark result below is marked as example output. The two plain Python scripts were run, and their output is real.

## Step 2: make the input

Save as `make_orders.py` in a new folder and run it:

```python
# file: make_orders.py
from pathlib import Path

HEADER = "order_id,customer_id,ordered_at,amount,status,updated_at\n"
DAY_1 = """o-100,c-7,2026-12-01 09:15:00,25.50,paid,2026-12-01 09:15:00
o-101,c-8,2026-12-01 10:00:00,12.00,pending,2026-12-01 10:00:00
o-100,c-7,2026-12-01 09:15:00,25.50,paid,2026-12-01 09:15:00
o-102,,2026-12-01 11:00:00,8.00,paid,2026-12-01 11:00:00
o-103,c-9,not-a-time,4.00,paid,2026-12-01 12:00:00
"""
DAY_2 = """o-101,c-8,2026-12-01 10:00:00,12.00, PAID ,2026-12-02 08:00:00
o-104,c-9,2026-12-02 12:00:00,not-money,paid,2026-12-02 12:00:00
o-105,c-7,2026-12-02 13:30:00,30.00,paid,2026-12-02 13:30:00
o-106,c-8,2026-12-02 14:00:00,15.25,refunded,2026-12-02 16:00:00
"""
Path("data").mkdir(exist_ok=True)
Path("data/orders_2026-12-01.csv").write_text(HEADER + DAY_1, encoding="utf-8")
Path("data/orders_2026-12-02.csv").write_text(HEADER + DAY_2, encoding="utf-8")
print("wrote 5 + 4 rows")
```

```bash
python make_orders.py
```

```output
wrote 5 + 4 rows
```

## Step 3: know the answer before you run Spark

Work out the expected result in a simpler way first. Otherwise you will believe whatever Spark prints. This script applies the same rules in plain Python. Save it as `expected.py`:

```python
# file: expected.py
import csv
import re
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path


def is_time(text):
    try:
        datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
        return True
    except ValueError:
        return False


latest, bad = {}, 0
for path in sorted(Path("data").glob("orders_*.csv")):
    with path.open(newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            ok = (r["order_id"].strip() and r["customer_id"].strip() and is_time(r["ordered_at"])
                  and is_time(r["updated_at"]) and re.fullmatch(r"\d+(\.\d{1,2})?", r["amount"]))
            if not ok:
                bad += 1
            elif r["order_id"] not in latest or r["updated_at"] > latest[r["order_id"]]["updated_at"]:
                latest[r["order_id"]] = r

days = defaultdict(lambda: [Decimal(0), 0])
for r in latest.values():
    if r["status"].strip().lower() == "paid":
        day = days[r["ordered_at"][:10]]
        day[0] += Decimal(r["amount"])
        day[1] += 1
print(f"silver={len(latest)} quarantine={bad}")
for day, (revenue, orders) in sorted(days.items()):
    print(day, revenue, orders)
```

```bash
python expected.py
```

```output
silver=4 quarantine=3
2026-12-01 37.50 2
2026-12-02 30.00 1
```

Two things to notice. Order `o-100` is sent twice and counts once. Order `o-101` was pending on day one and paid on day two, so the revenue **for 1 December** changes when the file of 2 December arrives.

## Step 4: the pipeline

Save as `pipeline.py`:

```python
# file: pipeline.py
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

load_date = sys.argv[1]                                   # never "today" inside the code
COLUMNS = ["order_id", "customer_id", "ordered_at", "amount", "status", "updated_at"]
TIME = F.lit("yyyy-MM-dd HH:mm:ss")

spark = (SparkSession.builder.appName("orders-medallion")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")     # small data; the default is 200
         .getOrCreate())

# Bronze: one folder per load date, all text
raw = (spark.read
       .option("header", True)
       .option("enforceSchema", False)                    # fail if the header is different
       .schema(", ".join(f"{c} STRING" for c in COLUMNS))
       .csv(f"data/orders_{load_date}.csv")
       .withColumn("source_file", F.input_file_name()))
raw.write.mode("overwrite").parquet(f"output/bronze/orders/load_date={load_date}")

# Check: add typed columns and a list of reasons
bronze = spark.read.parquet("output/bronze/orders")       # all days loaded so far
checked = (bronze
    .withColumn("ordered_ts", F.try_to_timestamp("ordered_at", TIME))
    .withColumn("updated_ts", F.try_to_timestamp("updated_at", TIME))
    .withColumn("amount_ok", F.coalesce(F.col("amount").rlike(r"^\d+(\.\d{1,2})?$"), F.lit(False)))
    .withColumn("amount_dec", F.expr("try_cast(amount AS DECIMAL(12,2))"))
    .withColumn("reasons", F.concat_ws(", ",
        F.when(F.trim(F.coalesce("order_id", F.lit(""))) == "", "order_id missing"),
        F.when(F.trim(F.coalesce("customer_id", F.lit(""))) == "", "customer_id missing"),
        F.when(F.col("ordered_ts").isNull(), "bad ordered_at"),
        F.when(F.col("updated_ts").isNull(), "bad updated_at"),
        F.when(~F.col("amount_ok"), "bad amount"))))

(checked.filter(F.col("reasons") != "")
    .select(*COLUMNS, "source_file", "load_date", "reasons")
    .write.mode("overwrite").parquet("output/quarantine/orders"))

# Silver: the newest version of each valid order
newest = Window.partitionBy("order_id").orderBy(F.col("updated_ts").desc(), F.col("load_date").desc())
silver = (checked.filter(F.col("reasons") == "")
    .withColumn("rn", F.row_number().over(newest))
    .filter("rn = 1")
    .select("order_id", "customer_id", "ordered_ts", F.col("amount_dec").alias("amount"),
            F.lower(F.trim("status")).alias("status"), "updated_ts", "load_date"))
silver.write.mode("overwrite").parquet("output/silver/orders")

# Gold: the business definition
gold = (spark.read.parquet("output/silver/orders")
    .filter(F.col("status") == "paid")
    .groupBy(F.to_date("ordered_ts").alias("order_date"))
    .agg(F.sum("amount").alias("paid_revenue"), F.count("*").alias("paid_orders")))
gold.coalesce(1).write.mode("overwrite").parquet("output/gold/daily_paid_revenue")

# Proof
total = bronze.count()
bad = spark.read.parquet("output/quarantine/orders").count()
good = spark.read.parquet("output/silver/orders").count()
print(f"bronze={total} quarantine={bad} silver={good} older_or_repeated={total - bad - good}")
spark.read.parquet("output/gold/daily_paid_revenue").orderBy("order_date").show()
spark.stop()
```

Run it for each day: `spark-submit pipeline.py 2026-12-01`, then `2026-12-02` (or the Docker command with the date changed). Spark prints many log lines around your result. Example output of the second run (not run by us; the values follow from `expected.py`):

```text
bronze=9 quarantine=3 silver=4 older_or_repeated=2
+----------+------------+-----------+
|order_date|paid_revenue|paid_orders|
+----------+------------+-----------+
|2026-12-01|       37.50|          2|
|2026-12-02|       30.00|          1|
+----------+------------+-----------+
```

Now run the second day again. The numbers must stay the same.

## Why the code looks like this

- **`try_to_timestamp` and `try_cast`.** Since Spark 4, ANSI mode is on by default, so `to_timestamp("not-a-time")` *fails the whole job*. The `try_` versions return NULL, and then your rule decides.
- **A pattern check before the cast.** `try_cast('4.005' AS DECIMAL(12,2))` does not fail. It rounds. The pattern makes a third decimal a visible problem.
- **A window, not `dropDuplicates`.** `dropDuplicates(["order_id"])` keeps *some* row and does not promise which. The pending version of `o-101` could win.
- **Silver is rebuilt from all of bronze.** That is simple and always right, and good while the data is small.

## In production

Rebuilding everything stops being reasonable when bronze holds years. Then use a table format such as [Delta Lake](#/05-spark-databricks/09-delta-lake) and `MERGE` only the new day into silver by `order_id`, updating when the incoming `updated_at` is newer. Gold then recalculates only the order dates that were touched.

Plain Parquet has a second weakness. `mode("overwrite")` removes the old files and then writes new ones, so a reader in between sees nothing, and a crash can leave you without either. A table format publishes a new version in one step.

Also needed in a team: the date comes from the scheduler, paths and settings come from configuration, the rules have unit tests on small DataFrames, and an alert fires when the quarantine share or the row count is unusual. Paid revenue in several currencies needs a currency column and a group per currency.

> **Interview:** Be exact about scope: "It runs in local mode on sample data. I have not tuned it on a cluster." Then say what you would check first: shuffle size, skewed keys and the number of files.

**Clean up:** delete the `output` folder. With Docker, `--rm` has removed the container; `docker image rm apache/spark:4.3.0-python3` frees the disk space.

## Common mistakes

- **`to_timestamp` on dirty data in Spark 4.** Symptom: one bad row stops the job with a parsing error. Fix: `try_to_timestamp`, then a rule.
- **Appending to bronze.** Symptom: a rerun doubles the rows of that day. Fix: overwrite the folder of that load date.
- **Filtering bad rows without counting them.** Symptom: revenue slowly drifts below the source. Fix: check that bronze = quarantine + silver + older versions.
- **Partitioning by `order_id`.** Symptom: thousands of tiny files and slow reads. Fix: partition by a date, and only when there is enough data per day.
- **Calculating "today" in the job.** Symptom: a rerun of last Tuesday loads the wrong file. Fix: pass the date as an argument.

## Practice

```exercise
{"task":"Add a rule: `status` must be one of `pending`, `paid`, `refunded`, `cancelled`. Other values go to quarantine. Show the lines to add to `pipeline.py`.","hint":"Normalise with `lower(trim(...))` first, or ` PAID ` would be rejected. A NULL status must also fail the rule.","solution":"# Put this function near the top of pipeline.py ...\ndef status_reason(F):\n    clean = F.lower(F.trim(F.coalesce(\"status\", F.lit(\"\"))))\n    return F.when(~clean.isin(\"pending\", \"paid\", \"refunded\", \"cancelled\"), \"bad status\")\n\n# ... and add one more argument at the end of F.concat_ws(\", \", ...):\n#     status_reason(F)\n# Not run here: it needs Spark. coalesce turns NULL into '', which is not in the list.","lang":"python"}
```

```exercise
{"task":"Write a test script `check_gold.py` that reads the gold folder with Spark and stops with an error if it differs from the expected result.","hint":"`collect()` is fine here because gold has two rows. Compare dates and Decimals, not text.","solution":"from datetime import date\nfrom decimal import Decimal\n\nfrom pyspark.sql import SparkSession\n\nEXPECTED = {(date(2026, 12, 1), Decimal(\"37.50\"), 2), (date(2026, 12, 2), Decimal(\"30.00\"), 1)}\n\nspark = SparkSession.builder.appName(\"check-gold\").getOrCreate()\nrows = spark.read.parquet(\"output/gold/daily_paid_revenue\").collect()\nfound = {(r[\"order_date\"], r[\"paid_revenue\"], r[\"paid_orders\"]) for r in rows}\nspark.stop()\nif found != EXPECTED:\n    raise SystemExit(f\"gold is wrong: {found}\")\nprint(\"gold is right\")\n# Not run here: it needs Spark.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"Why does bronze keep every column as text?","options":["Text uses less space","A value that cannot be converted is still there to inspect","Parquet supports only text"],"answer":1,"why":"Parquet has types, and numbers are usually smaller. The reason is that nothing is lost before your rules have looked at it."},{"q":"In Spark 4 with default settings, what does `to_timestamp` do with `not-a-time`?","options":["Returns NULL","Returns the current time","Raises an error and the job fails"],"answer":2,"why":"ANSI mode is on by default since Spark 4. Older code relied on NULL, which you now get from `try_to_timestamp`."},{"q":"Order o-101 is paid on 2 December but was placed on 1 December. Which gold row changes?","options":["1 December","2 December","Both"],"answer":0,"why":"Gold groups by the order date. If finance wants the payment date, that is another definition and needs a payment time in the data."},{"q":"Bronze has 1,000 rows, quarantine 40 and silver 900. What are the other 60?","options":["Lost rows","Refunded orders","Older versions and repeats of orders"],"answer":2,"why":"Silver keeps one row per order. Refunded orders are valid and are in silver. Test this sum on every run."},{"q":"What is the main risk of `mode('overwrite')` on plain Parquet?","options":["It adds rows twice","Readers can see a missing or partial folder, and a crash can lose the old data","It needs a cluster"],"answer":1,"why":"The files are replaced, not published as a new version. A transactional table format solves this."}]
```

```cards
[{"q":"Bronze, silver, gold","a":"As received; clean and one row per key; shaped for a business question."},{"q":"Quarantine","a":"Rows that failed a rule, kept with the original values and the reasons."},{"q":"ANSI mode","a":"Spark raises errors for invalid casts and overflow. On by default since Spark 4."},{"q":"How to keep the newest version of a key?","a":"`row_number()` over the key, ordered by the update time descending with a tie-breaker, and keep 1."},{"q":"Why pass the date as an argument?","a":"So that a rerun of an old day processes that day."},{"q":"Why calculate the expected result separately?","a":"Otherwise you have nothing to compare the pipeline with."},{"q":"What does `coalesce(1)` do before a write?","a":"It writes one file. Good for a tiny result, bad for a large one because one task does all the work."}]
```

## Sources

- [PySpark installation](https://spark.apache.org/docs/latest/api/python/getting_started/install.html)
- [Spark SQL: ANSI compliance and the `try_` functions](https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html)
- [PySpark `try_to_timestamp`](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.try_to_timestamp.html)
- [Spark: CSV options](https://spark.apache.org/docs/latest/sql-data-sources-csv.html)
- [Apache Spark Docker image](https://hub.docker.com/r/apache/spark)
- [Hadoop wiki: problems on Windows](https://cwiki.apache.org/confluence/display/HADOOP2/WindowsProblems)
