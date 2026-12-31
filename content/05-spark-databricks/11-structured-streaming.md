---
title: Structured Streaming
level: advanced
minutes: 50
summary: Build a stream that survives restarts, handles late data with watermarks, and writes results without duplicates.
---

## The problem

The shop wants to see sales for every ten minutes, a few minutes after they happen. Your first idea is a batch job every five minutes. It mostly works, and then the hard questions arrive:

- Which orders are new since the last run?
- The job crashed after writing but before remembering what it had read. Are those orders now counted twice?
- A phone was offline in a tunnel and sent its 12:05 order at 12:40. The 12:00 total is already published. Now what?

You could write code for each question. **Structured Streaming** is the part of Spark that has already done it. You write a query as if the data were a normal table. Spark runs it again and again on what is new, remembers its position, and keeps the running totals.

## The idea: a table that keeps growing

Treat the stream as a table that gets new rows at the bottom. Your query describes the result you want for the whole table. Spark works out the change caused by the new rows only.

By default it does this in **micro-batches**: small batch jobs one after another. Everything you know about partitions, shuffles and the Spark UI still applies.

```python
from pyspark.sql import functions as F

schema = "order_id STRING, store_id STRING, amount DECIMAL(12,2), order_ts TIMESTAMP"

orders = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "broker1:9092")
    .option("subscribe", "orders")
    .option("maxOffsetsPerTrigger", 500_000)
    .load()
    .select(F.from_json(F.col("value").cast("string"), schema).alias("o"))
    .select("o.*")
)

sales = (
    orders.withWatermark("order_ts", "10 minutes")
    .groupBy(F.window("order_ts", "10 minutes"), "store_id")
    .agg(F.sum("amount").alias("sales"))
)

query = (
    sales.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", "s3://my-company-checkpoints/sales_10min/")
    .trigger(processingTime="1 minute")
    .toTable("sales.sales_10min")
)
```

Four parts are new compared with batch: the **watermark**, the **output mode**, the **checkpoint** and the **trigger**. Each answers one of the hard questions.

## Checkpoint: where was I?

The checkpoint is a folder where Spark records which data each batch covers, which batches are finished, and the running totals, called **state**.

```steps
{"title":"One micro-batch, and what a crash does","steps":[{"title":"Plan","text":"Spark asks Kafka for the newest positions (offsets) and writes in the checkpoint: 'batch 42 covers offsets 1,000 to 1,500'."},{"title":"Read and calculate","text":"It reads exactly that range, loads the state for the affected windows, and updates it."},{"title":"Write","text":"The result goes to the sink, here a Delta table, together with the batch number."},{"title":"Confirm","text":"The checkpoint records: batch 42 is complete."},{"title":"Crash after Write, before Confirm","text":"After a restart Spark finds batch 42 planned but not complete. It reads the **same** offsets again. Delta sees that this query has already written batch 42 and ignores the second write."}]}
```

This gives **exactly-once** results from three parts together: a source that can be read again, a checkpoint, and a sink that recognises repeats. Remove one and the promise is gone. The Kafka sink, for example, is only **at-least-once**: duplicates are possible after a failure.

Rules that save you trouble:

- One checkpoint folder per query. Never share it, and never delete it to "fix" an error without knowing what will be read again.
- You can change filters. You cannot change the grouping keys or the number of sources and keep the same checkpoint. Such a change needs a new checkpoint and a plan for old data.

## Watermark: how long do I wait for late data?

Two times exist for each event. **Event time** is when the order happened. **Processing time** is when Spark sees it. Reports need event time.

But if Spark waits forever for late orders, it must keep every window in memory forever. The **watermark** is the limit you set:

> watermark = latest event time seen, minus the delay you allow

When the watermark passes the end of a window, Spark treats the window as final. This small Python model follows windows of 10 minutes with a delay of 10 minutes:

```python
WINDOW, DELAY = 10, 10          # minutes
state, watermark, max_seen = {}, 0, 0

batches = [
    [("12:02", 100), ("12:08", 50)],
    [("12:14", 70), ("12:09", 30)],     # 12:09 is late, but accepted
    [("12:26", 20)],
    [("12:05", 999), ("12:31", 10)],    # 12:05 is too late
]
mins = lambda t: int(t[:2]) * 60 + int(t[3:])
clock = lambda m: f"{m // 60:02}:{m % 60:02}"

for n, batch in enumerate(batches):
    for t, amount in batch:
        start = mins(t) // WINDOW * WINDOW
        if start + WINDOW <= watermark:
            print(f"batch {n}: dropped {t} amount {amount}")
            continue
        state[start] = state.get(start, 0) + amount
        max_seen = max(max_seen, mins(t))
    watermark = max(watermark, max_seen - DELAY)
    for start in sorted(s for s in state if s + WINDOW <= watermark):
        print(f"batch {n}: final {clock(start)}-{clock(start + WINDOW)} total {state.pop(start)}")
    print(f"batch {n}: watermark {clock(watermark)}, open windows {len(state)}")
```

```output
batch 0: watermark 11:58, open windows 1
batch 1: watermark 12:04, open windows 2
batch 2: final 12:00-12:10 total 180
batch 2: watermark 12:16, open windows 2
batch 3: dropped 12:05 amount 999
batch 3: final 12:10-12:20 total 70
batch 3: watermark 12:21, open windows 2
```

Read it slowly. The order from 12:09 arrived after 12:14 and still counted. The order from 12:05 arrived after its window had closed, and was dropped.

In real Spark the new watermark is used from the **next** batch, so the final result appears one batch later than in this model. Spark promises to keep data that is less late than the delay. Data that is later than that *may* be dropped, but this is not guaranteed.

**Trade-off:** a longer delay accepts more late data, but results come later and more state is kept. Choose it by measuring how late your events really are.

## Output mode: what do I write each time?

| Mode | Writes | With windows and watermark |
|---|---|---|
| `append` (default) | Only rows that will never change again | Each window once, after it closes |
| `update` | Rows that changed in this batch | Early results that improve; the sink must update rows |
| `complete` | The whole result every time | Small results only; old state is never removed |

So with `append`, a 10-minute window and a 10-minute delay, the total for 12:00 to 12:10 appears after an event from about 12:20 has been seen. People often think the stream is broken. It is waiting, as you asked.

To upsert with `update` mode, use `foreachBatch`. It gives you each micro-batch as a normal DataFrame:

```python
def upsert(batch_df, batch_id):
    batch_df.createOrReplaceTempView("batch")
    batch_df.sparkSession.sql("""
        MERGE INTO sales.live_sales t USING batch s
        ON t.window_start = s.window.start AND t.store_id = s.store_id
        WHEN MATCHED THEN UPDATE SET sales = s.sales
        WHEN NOT MATCHED THEN INSERT (window_start, store_id, sales)
                              VALUES (s.window.start, s.store_id, s.sales)""")

sales.writeStream.outputMode("update").foreachBatch(upsert) \
    .option("checkpointLocation", "s3://my-company-checkpoints/live_sales/").start()
```

`foreachBatch` alone is only at-least-once: after a crash the function can run again for the same batch. This `MERGE` sets a value and does not add to it, so running it twice is harmless.

## Trigger: how often?

- `processingTime="1 minute"`: start a batch every minute. A running cluster all day.
- `availableNow=True`: process everything that is waiting, in one or more batches, then stop. You get the bookkeeping of streaming at the cost of a batch job. This is the best choice for "every hour" needs. The older `once=True` is deprecated.
- `realTime="5 minutes"`: **real-time mode**, added in Spark 4.1, for reactions in milliseconds. The time given is the checkpoint interval, not the latency. It works with a limited set of operations, reads from Kafka only and writes to few sinks.

```flow
{"title":"How fresh does it have to be?","nodes":[{"id":"q","label":"Required delay?","col":0,"row":1,"detail":"Ask what decision depends on the data. Most 'real-time' wishes are fine with 15 minutes."},{"id":"b","label":"Hours: availableNow","col":1,"row":0,"detail":"A scheduled job that processes only new data and stops. Cheapest, simplest to operate."},{"id":"m","label":"Seconds: micro-batch","col":1,"row":1,"detail":"The default mode, always running. Supports all operations."},{"id":"r","label":"Milliseconds: real-time","col":1,"row":2,"detail":"For fraud checks and similar. Limited operations and sources. Compare with Apache Flink."}],"edges":[["q","b","an hour"],["q","m","seconds to minutes"],["q","r","under a second"]]}
```

## Duplicates and joins

Producers may send the same event twice. Exactly-once processing does not remove those, because to Spark they are two events. Remove them by id, with a limit so that state does not grow forever:

```python
orders.withWatermark("order_ts", "1 hour").dropDuplicatesWithinWatermark(["order_id"])
```

Joining a stream with a normal table is simple and keeps no state. Joining two streams keeps both sides in state, so give a time limit in the condition, such as "payment within one hour of the order".

## In production

- Watch three numbers: input rate against processing rate, batch duration against the trigger interval, and state size. They are in the **Structured Streaming** tab and in `query.lastProgress`.
- If input is faster than processing for long, the delay grows without end. Add cores, or reduce work per row.
- Set `maxOffsetsPerTrigger` (Kafka) or `maxFilesPerTrigger` (files). Without it, the first batch after a long stop may try to read three days at once.
- For large state use the **RocksDB** state store, which keeps state outside the Java heap, on local disk.
- `spark.sql.shuffle.partitions` is fixed for a stateful query when its checkpoint is created. Choose it before the first start.
- Run streams under a scheduler that restarts them. On Databricks, serverless jobs support `availableNow`; for always-on streams use a continuous job on classic compute or a Lakeflow pipeline.

> **Interview:** "Is it exactly-once?" Answer in parts: source that can be read again, checkpoint, sink that ignores repeats. Then name a case where it is not, such as calling an outside API inside `foreachBatch`.

## Common mistakes

- **No watermark on an aggregation.** Symptom: memory grows for days, then the job dies. Fix: `withWatermark` on the event time column, before `groupBy`, with that column or its window in the grouping.
- **"My stream writes nothing."** Symptom: append mode and an empty table. Fix: wait for the watermark, or send newer events; in a test with few rows the window never closes.
- **One event from the future.** Symptom: a device with a wrong clock sends the year 2031, the watermark jumps, and good data is dropped. Fix: filter event times far ahead of now before `withWatermark`.
- **Deleting the checkpoint.** Symptom: duplicates or missing data after the restart. Fix: keep it; for a planned change, start a new one from chosen offsets.
- **Adding inside `foreachBatch`.** Symptom: totals too high after a crash. Fix: `MERGE` that sets values, or Delta's `txnAppId` and `txnVersion` options.

## Practice

```exercise
{"task":"Windows are 1 hour, the delay is 30 minutes, output mode is append. Events arrive with these event times: 09:10, 09:55, 10:20, 09:50, 10:31. When does the 09:00-10:00 window close, and is the 09:50 event counted?","hint":"After each event, calculate the latest time seen minus 30 minutes. The window closes when that passes 10:00.","solution":"After 09:10: watermark 08:40\nAfter 09:55: 09:25\nAfter 10:20: 09:50\n09:50 arrives: watermark is 09:50, the window ends at 10:00, so it is still open. Counted.\nAfter 10:31: watermark 10:01, past 10:00. The window closes and is written, with 09:10, 09:55 and 09:50.\n(In Spark the new watermark takes effect in the following batch.)","lang":"text"}
```

```exercise
{"task":"Turn this hourly batch job into an incremental one that reads only new files, using a stream that stops by itself: `spark.read.json('/landing/orders/').write.mode('overwrite').saveAsTable('bronze.orders')`.","hint":"readStream needs a schema for files. Use the availableNow trigger and a checkpoint.","solution":"query = (\n    spark.readStream.schema(orders_schema).json(\"/landing/orders/\")\n    .writeStream.format(\"delta\")\n    .option(\"checkpointLocation\", \"/checkpoints/bronze_orders/\")\n    .trigger(availableNow=True)\n    .toTable(\"bronze.orders\")\n)\nquery.awaitTermination()\n\n# Each run takes only files not seen before, then stops.\n# On Databricks, Auto Loader (format 'cloudFiles') does this better for folders with very many files.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"What is a watermark?","options":["The newest offset read from Kafka","A limit on how late data may be, based on event time","The size of the state"],"answer":1,"why":"It is the latest event time seen minus the allowed delay. Offsets are tracked separately, in the checkpoint."},{"q":"Append mode, 10-minute windows, 10-minute delay. When is the 12:00-12:10 total written?","options":["At 12:10 by the clock","After every batch","After Spark has seen an event time of about 12:20"],"answer":2,"why":"The watermark must pass 12:10, and it moves with event times, not with the clock. Without new events nothing is written."},{"q":"The job crashed after writing to Delta but before the batch was confirmed. What happens on restart?","options":["The batch runs again and Delta ignores the repeated write","The rows are written twice","The batch is skipped"],"answer":0,"why":"The checkpoint names the same offsets, and Delta remembers which batch of this query it has stored."},{"q":"You need data once an hour, only new files, at low cost. Which trigger fits?","options":["`processingTime='1 second'`","`availableNow=True` in a scheduled job","`realTime='5 minutes'`"],"answer":1,"why":"It processes what is waiting and stops, so the cluster runs only for minutes. The others keep a cluster running all day."},{"q":"A producer sends the same order twice with the same id. What does exactly-once processing do about it?","options":["Removes the second one","Fails the query","Processes both; you must remove duplicates by id"],"answer":2,"why":"For Spark they are two different records. Use `dropDuplicatesWithinWatermark` or a MERGE on the id."}]
```

```cards
[{"q":"Micro-batch","a":"A small batch job that processes the data that arrived since the last one."},{"q":"Checkpoint","a":"A folder with the stream's position, finished batches and state. One per query."},{"q":"Event time or processing time?","a":"Event time: when it happened. Processing time: when Spark saw it."},{"q":"Watermark","a":"Latest event time seen minus the allowed delay. Decides when windows close and state is removed."},{"q":"Three parts of exactly-once","a":"A source that can be read again, a checkpoint, and a sink that recognises repeats."},{"q":"append, update, complete","a":"Append: final rows only. Update: changed rows. Complete: the whole result each time."},{"q":"availableNow","a":"Process everything waiting, then stop. Streaming bookkeeping at batch cost."},{"q":"foreachBatch guarantee","a":"At least once. Make the write safe to repeat."},{"q":"What is state?","a":"What Spark must remember between batches, such as open windows and ids already seen."}]
```

## Sources

- [Structured Streaming: APIs, watermarks, triggers and recovery](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)
- [Structured Streaming: getting started and fault tolerance](https://spark.apache.org/docs/latest/streaming/getting-started.html)
- [Real-time mode](https://spark.apache.org/docs/latest/streaming/real-time-mode.html)
- [Delta Lake: streaming reads and writes](https://docs.delta.io/delta-streaming/)
- [Databricks: streaming in production](https://docs.databricks.com/aws/en/structured-streaming/production)
