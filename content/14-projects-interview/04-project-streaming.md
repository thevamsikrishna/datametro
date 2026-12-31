---
title: Project: a streaming pipeline
level: advanced
minutes: 180
summary: Build a stream processor that survives a crash without losing or double counting, then run the same idea on Kafka and Spark.
---

## The problem

A checkout service sends an event for every order. Operations wants paid orders per minute, a few minutes after they happen. The first version is ten lines: read events, add them up in memory, print.

Then real life arrives. The network repeats an event, so it counts twice. A phone was offline, and its event comes four minutes late. The process is restarted, and all totals start again at zero. The numbers look normal, and they are wrong.

You will build the honest version in two parts. **Part A** is a small stream processor in plain Python and SQLite. It has offsets, deduplication, a watermark and crash recovery, and you will kill it on purpose. **Part B** runs the same rules with Kafka and Spark in Docker.

## Four words first

- **Event time** is when the order happened. **Processing time** is when you received it. Group by event time, or a delay moves sales to the wrong minute.
- A **window** is a slice of event time, here one minute.
- An **offset** is your position in the log: "I have finished everything before line 9".
- A **watermark** is a moving line that says: we no longer wait for anything older than this. Ours is the newest event time seen, minus two minutes. It is a decision, not a fact. Something older can still arrive, and you need a plan for it.

```flow
{"title":"One batch of events","nodes":[{"id":"log","label":"Event log","col":0,"row":1,"detail":"A file in part A, a Kafka topic in part B. Records stay where they are after reading, so they can be read again."},{"id":"work","label":"Processor","col":1,"row":1,"detail":"Reads a small batch from the saved offset. Skips ids it has seen, sends each event to its minute, then moves the watermark."},{"id":"bad","label":"Bad records","col":2,"row":0,"detail":"Records that cannot be parsed, with their offset. One broken record must not stop the stream, and it must not vanish either."},{"id":"state","label":"State and totals","col":2,"row":1,"detail":"Totals per minute, ids already seen, the watermark and the **offset**. All of them are saved in one transaction. This is the whole trick of the project."},{"id":"late","label":"Late events","col":2,"row":2,"detail":"Events for a minute that is already closed. The published total does not change silently; the late amount is reported separately."},{"id":"dash","label":"Dashboard","col":3,"row":1,"detail":"Reads the totals. Closed minutes are final. Open minutes may still grow."}],"edges":[["log","work","read from offset"],["work","bad","cannot parse"],["work","state","one transaction"],["work","late","minute is closed"],["state","dash","SQL"]]}
```

## Part A: build it and break it

Make a folder `streaming` and save this as `make_events.py`. The events are in **arrival** order. Look for the repeats, the broken line and the two late events.

```python
# file: make_events.py
import json

rows = [  # event_id, time, status, cents
    ("e-1", "10:00:05", "paid", 1299), ("e-2", "10:00:42", "paid", 2500),
    ("e-3", "10:01:03", "pending", 800), ("e-4", "10:00:18", "paid", 700),
    ("e-2", "10:00:42", "paid", 2500),                       # sent twice
    ("e-5", "10:02:10", "paid", 1500), None,                 # None = a broken record
    ("e-7", "10:03:30", "paid", 2000), ("e-8", "10:01:50", "paid", 600),
    ("e-9", "10:00:50", "paid", 900),                        # very late
    ("e-10", "10:05:20", "paid", 1100), ("e-5", "10:02:10", "paid", 1500),
    ("e-11", "10:06:00", "paid", 400),
]
with open("events.jsonl", "w", encoding="utf-8", newline="\n") as plain, \
     open("events_keyed.txt", "w", encoding="utf-8", newline="\n") as keyed:
    for row in rows:
        if row is None:
            key, line = "unknown", '{"event_id": "e-6", "event_'
        else:
            event_id, time, status, cents = row
            key = event_id.replace("e-", "o-")
            line = json.dumps({"event_id": event_id, "order_id": key, "status": status,
                               "event_time": f"2026-12-30T{time}Z", "amount_cents": cents})
        plain.write(line + "\n")
        keyed.write(f"{key}|{line}\n")
print("wrote", len(rows), "events")
```

Save the processor as `stream.py`:

```python
# file: stream.py
import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta

BATCH = 4
WAIT = timedelta(minutes=2)          # how long we wait for late events
REMEMBER = timedelta(hours=1)        # how long we remember event ids
FMT = "%Y-%m-%dT%H:%M:%SZ"

SCHEMA = """
CREATE TABLE IF NOT EXISTS progress (id INTEGER PRIMARY KEY CHECK (id = 1), next_offset INTEGER, watermark TEXT);
CREATE TABLE IF NOT EXISTS seen     (event_id TEXT PRIMARY KEY, event_time TEXT);
CREATE TABLE IF NOT EXISTS totals   (minute TEXT PRIMARY KEY, orders INTEGER, cents INTEGER);
CREATE TABLE IF NOT EXISTS late     (event_id TEXT PRIMARY KEY, minute TEXT, cents INTEGER);
CREATE TABLE IF NOT EXISTS bad      (log_offset INTEGER PRIMARY KEY, raw TEXT, reason TEXT);
INSERT OR IGNORE INTO progress VALUES (1, 0, '1970-01-01T00:00:00Z');
"""


def handle(con, offset, line, watermark):
    """Process one record. Return its event time, or None for a bad record."""
    try:
        event = json.loads(line)
        when = datetime.strptime(event["event_time"], FMT)
        event_id, status, cents = event["event_id"], event["status"], event["amount_cents"]
        if type(cents) is not int or cents < 0:
            raise ValueError("bad amount")
    except (ValueError, KeyError, TypeError) as err:
        con.execute("INSERT INTO bad VALUES (?, ?, ?)", (offset, line, type(err).__name__))
        return None
    new = con.execute("INSERT OR IGNORE INTO seen VALUES (?, ?)", (event_id, when.strftime(FMT)))
    if new.rowcount == 0 or status != "paid":
        return when                                   # a repeat, or not a sale
    start = when.replace(second=0)
    minute = start.strftime(FMT)
    if start + timedelta(minutes=1) <= watermark:     # this minute is already closed
        con.execute("INSERT INTO late VALUES (?, ?, ?)", (event_id, minute, cents))
    else:
        con.execute("""INSERT INTO totals VALUES (?, 1, ?) ON CONFLICT (minute) DO UPDATE
                       SET orders = orders + 1, cents = cents + excluded.cents""", (minute, cents))
    return when


def run(path, db, crash_in_batch):
    con = sqlite3.connect(db)
    con.executescript(SCHEMA)
    lines = open(path, encoding="utf-8").read().splitlines()
    batch_no = 0
    while True:
        offset, mark = con.execute("SELECT next_offset, watermark FROM progress").fetchone()
        batch = lines[offset:offset + BATCH]
        if not batch:
            break
        batch_no += 1
        watermark = datetime.strptime(mark, FMT)
        with con:                                     # totals, ids and offset together
            times = [handle(con, offset + i, line, watermark) for i, line in enumerate(batch)]
            watermark = max([watermark] + [t - WAIT for t in times if t])
            con.execute("DELETE FROM seen WHERE event_time < ?", ((watermark - REMEMBER).strftime(FMT),))
            con.execute("UPDATE progress SET next_offset = ?, watermark = ?",
                        (offset + len(batch), watermark.strftime(FMT)))
            if batch_no == crash_in_batch:
                print(f"offsets {offset}-{offset + len(batch) - 1}: CRASH before commit", flush=True)
                os._exit(1)                           # like a power cut: no clean-up at all
        print(f"offsets {offset}-{offset + len(batch) - 1}: done, watermark {watermark:%H:%M:%S}")
    con.close()


if __name__ == "__main__":
    run("events.jsonl", sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 0)
```

And `show.py`, which prints the result and compares it with a simple count over the whole file:

```python
# file: show.py
import json
import sqlite3
import sys

con = sqlite3.connect(sys.argv[1])
mark = con.execute("SELECT watermark FROM progress").fetchone()[0]
for minute, orders, cents in con.execute("SELECT * FROM totals ORDER BY minute"):
    closed = minute[:17] + "59Z" < mark
    print(minute[11:16], orders, cents, "closed" if closed else "open")
print("late:", con.execute("SELECT event_id, cents FROM late").fetchall())
print("bad :", con.execute("SELECT log_offset, reason FROM bad").fetchall())

truth = {}
for line in open("events.jsonl", encoding="utf-8"):
    try:
        e = json.loads(line)
    except ValueError:
        continue
    if e["status"] == "paid":
        truth[e["event_id"]] = e["amount_cents"]
ours = con.execute("""SELECT (SELECT COALESCE(SUM(cents), 0) FROM totals)
                           + (SELECT COALESCE(SUM(cents), 0) FROM late)""").fetchone()[0]
print("reconcile: file", sum(truth.values()), "pipeline", ours)
con.close()
```

First a normal run:

```bash
python make_events.py
python stream.py normal.db
python show.py normal.db
```

```output
wrote 13 events
offsets 0-3: done, watermark 09:59:03
offsets 4-7: done, watermark 10:01:30
offsets 8-11: done, watermark 10:03:20
offsets 12-12: done, watermark 10:04:00
10:00 3 4499 closed
10:01 1 600 closed
10:02 1 1500 closed
10:03 1 2000 closed
10:05 1 1100 open
10:06 1 400 open
late: [('e-9', 900)]
bad : [(6, 'JSONDecodeError')]
reconcile: file 10999 pipeline 10999
```

Event e-8 is out of order, but its minute was still open, so it counts. Event e-9 came after 10:00 was closed and went to `late`. Nothing is lost: totals plus late equal the file.

Now kill the process in its second batch, look at the database, and start again:

```bash
python stream.py crash.db 2
python -c "import sqlite3; print('saved offset:', sqlite3.connect('crash.db').execute('SELECT next_offset FROM progress').fetchone()[0])"
python stream.py crash.db
python show.py crash.db
```

```output
offsets 0-3: done, watermark 09:59:03
offsets 4-7: CRASH before commit
saved offset: 4
offsets 4-7: done, watermark 10:01:30
offsets 8-11: done, watermark 10:03:20
offsets 12-12: done, watermark 10:04:00
10:00 3 4499 closed
10:01 1 600 closed
10:02 1 1500 closed
10:03 1 2000 closed
10:05 1 1100 open
10:06 1 400 open
late: [('e-9', 900)]
bad : [(6, 'JSONDecodeError')]
reconcile: file 10999 pipeline 10999
```

The totals are identical. The unfinished batch was rolled back **with its offset**, so it was simply read again. If the offset had been saved before the totals, batch two would be lost. If it had been saved in a separate step after them, batch two would be counted twice.

## Part B: Kafka and Spark

> **Warning:** We did not run this part. The commands and options were checked against the Kafka 4.4 and Spark 4.3 documentation, and the result is marked as example output. You need Docker with about 4 GB of free memory. Nothing here uses a cloud account.

Start one Kafka broker, make a topic with three partitions, and send the events with `order_id` as the key. Equal keys go to the same partition, and Kafka keeps order only inside a partition.

```text
docker run -d --name kafka -p 9092:9092 apache/kafka:4.4.0
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic orders --partitions 3 --bootstrap-server localhost:9092
docker cp events_keyed.txt kafka:/tmp/events_keyed.txt
docker exec kafka bash -c "/opt/kafka/bin/kafka-console-producer.sh --topic orders --bootstrap-server localhost:9092 --reader-property parse.key=true --reader-property key.separator='|' < /tmp/events_keyed.txt"
```

Save the Spark job as `spark_stream.py`:

```python
# file: spark_stream.py
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder.appName("orders-per-minute")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "3").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "localhost:9092")
       .option("subscribe", "orders")
       .option("startingOffsets", "earliest")        # only used when there is no checkpoint yet
       .load())

schema = "event_id STRING, order_id STRING, status STRING, event_time TIMESTAMP, amount_cents BIGINT"
events = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
          .select("e.*")
          .filter("event_id IS NOT NULL AND event_time IS NOT NULL"))

per_minute = (events
    .withWatermark("event_time", "2 minutes")
    .dropDuplicatesWithinWatermark(["event_id"])
    .filter("status = 'paid'")
    .groupBy(F.window("event_time", "1 minute"))
    .agg(F.count("*").alias("orders"), F.sum("amount_cents").alias("cents"))
    .select(F.col("window.start").alias("minute"), "orders", "cents"))


def save(batch, batch_id):
    # A repeated batch has the same id and overwrites its own folder, so it cannot count twice.
    batch.coalesce(1).write.mode("overwrite").json(f"out/batch_id={batch_id}")


query = (per_minute.writeStream
         .outputMode("append")                       # a minute is written once, when it closes
         .foreachBatch(save)
         .option("checkpointLocation", "checkpoint")
         .trigger(availableNow=True)                 # process what is there, then stop
         .start())
query.awaitTermination()
spark.read.json("out").orderBy("minute").show(truncate=False)
```

Run it in PowerShell as one line. `--network container:kafka` lets Spark reach the broker as `localhost`:

```text
docker run --rm --user root --network container:kafka -v "${PWD}:/work" -w /work apache/spark:4.3.0-python3 /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 spark_stream.py
```

Example output (worked out by hand; the last column, `batch_id`, is left out):

```text
minute                    orders  cents
2026-12-30T10:00:00.000Z  4       5399
2026-12-30T10:01:00.000Z  1       600
2026-12-30T10:02:00.000Z  1       1500
2026-12-30T10:03:00.000Z  1       2000
```

Two differences from part A are worth understanding. The minutes 10:05 and 10:06 are missing, because append mode writes a minute only after the watermark has passed its end. And 10:00 has **four** orders: Spark read all events in one batch, and the watermark moves only between batches, so e-9 was not late yet. With a watermark, *what counts as late depends on how the data was batched*. That is why part A keeps late events visible.

Send the file again and run the job again. The checkpoint remembers the offsets and the state, so Spark reads only the new records. All of them are now older than the watermark or already seen.

**Clean up:** `docker rm -f kafka`, then delete `checkpoint` and `out`.

## In production

| Part | Here | In production |
| --- | --- | --- |
| Kafka | One broker, one copy | Three or more brokers, three copies, access control |
| Schema | JSON and hope | [Schema Registry](#/06-streaming/06-schema-registry-connect) with compatibility rules |
| Trigger | Run once and stop | Always running, with restart and alerts |
| Result | Files per batch | A table with an upsert on the minute |
| Checkpoint | Local folder | Durable storage, one per query, never shared |

Watch **consumer lag** (how many records wait) and the age of the newest result. A stuck stream does not fail. It becomes old. Also alert on the share of late and bad records.

"Exactly once" always needs a border. Here the *result* is right after a crash, because processing can repeat and the write is safe to repeat. An email sent from inside the batch would still go out twice.

> **Interview:** "I crash it in the middle of a batch and reconcile with the file" is a stronger sentence than "it is exactly once".

## Common mistakes

- **Saving the offset separately from the result.** Symptom: totals are slightly off after each restart. Fix: one transaction, or a write that is safe to repeat followed by the offset.
- **Grouping by arrival time.** Symptom: a network problem creates a hole and then a peak. Fix: event time and a watermark.
- **Deleting the checkpoint to fix an error.** Symptom: everything is read again, or the state is gone. Fix: treat it as data, and plan a replay into a new output.
- **Update mode with two stateful steps.** Symptom: Spark refuses to start a query with deduplication and a window. Fix: append mode, or two queries.
- **Dropping late data in silence.** Symptom: the daily batch report is always a little higher. Fix: count it, and reconcile every day.

## Practice

```exercise
{"task":"Add a rule to part A: an event more than five minutes in the future is bad (a phone with a wrong clock can push the watermark ahead and close every minute). Write a function that takes `now` as an argument, and test it.","hint":"Do not call the system clock inside the function. A replay of old data and a test both need to choose the time.","solution":"from datetime import datetime, timedelta\n\nLIMIT = timedelta(minutes=5)\n\n\ndef check_clock(when, now):\n    if when > now + LIMIT:\n        raise ValueError(\"event is in the future\")\n    return when\n\n\nnow = datetime(2026, 12, 30, 10, 0, 0)\nprint(check_clock(datetime(2026, 12, 30, 10, 4, 59), now))\ntry:\n    check_clock(datetime(2026, 12, 30, 10, 5, 1), now)\nexcept ValueError as err:\n    print(\"rejected:\", err)\n# In handle(), call it inside the try block after strptime. ValueError is already caught there,\n# so the record goes to the bad table and never touches the watermark.\n# Output:\n# 2026-12-30 10:04:59\n# rejected: event is in the future","lang":"python"}
```

```exercise
{"task":"Late events should correct the published total once a day. Write a function that moves everything from `late` into `totals` in one transaction and prints the corrected minutes.","hint":"Add up `late` per minute, upsert into `totals`, then empty `late`. Use `with con:` around all of it.","solution":"import sqlite3\n\n\ndef apply_late(db):\n    con = sqlite3.connect(db)\n    with con:\n        fixes = con.execute(\"SELECT minute, COUNT(*), SUM(cents) FROM late GROUP BY minute\").fetchall()\n        for fix in fixes:\n            con.execute(\"\"\"INSERT INTO totals VALUES (?, ?, ?) ON CONFLICT (minute) DO UPDATE\n                           SET orders = orders + excluded.orders, cents = cents + excluded.cents\"\"\", fix)\n        con.execute(\"DELETE FROM late\")\n    con.close()\n    return fixes\n\n\nprint(apply_late(\"normal.db\"))\nprint(apply_late(\"normal.db\"))     # the second run finds nothing, so it is safe to repeat\n# Output:\n# [('2026-12-30T10:00:00Z', 1, 900)]\n# []","lang":"python"}
```

## Check yourself

```quiz
[{"q":"The process dies after updating the totals and before the commit. What happens after a restart?","options":["The batch is counted twice","The batch is lost","The batch is read again and counted once"],"answer":2,"why":"Totals and offset are in one transaction. Both were rolled back, so the batch starts again from a clean state."},{"q":"The newest event is 10:03:30 and we wait two minutes. Which minute is closed?","options":["10:00","10:01","10:03"],"answer":0,"why":"The watermark is 10:01:30. The minute 10:00 ended at 10:01:00. The minute 10:01 ends at 10:02:00 and is still open."},{"q":"Why must event ids be forgotten at some point?","options":["Kafka reuses ids","State would grow for ever","Old ids become invalid"],"answer":1,"why":"Keep them longer than the longest delay you expect. A repeat that comes after that is not recognised."},{"q":"What does Kafka promise about order?","options":["Order by event time in the topic","Order inside each partition","Order across the whole topic"],"answer":1,"why":"Records with the same key go to the same partition. Between partitions there is no order, and event time is not looked at."},{"q":"Why is it safe that `save` may run twice for one batch?","options":["It overwrites the folder of the same batch id","Kafka blocks the second call","Spark never repeats a batch"],"answer":0,"why":"By default `foreachBatch` is at least once. The batch id makes the write repeatable."}]
```

```cards
[{"q":"Event time and processing time","a":"When it happened, and when you handled it."},{"q":"Watermark","a":"The point before which you no longer wait for events. Usually the newest event time minus a delay."},{"q":"Offset","a":"The position of a record in a partition. A saved offset says where to continue."},{"q":"Checkpoint in Spark","a":"A folder with the offsets and state of one query. It makes restarts safe."},{"q":"Append mode with windows","a":"Each window is written once, after the watermark has passed its end."},{"q":"Consumer lag","a":"The number of records waiting to be read. Growing lag means the reader is too slow or stuck."},{"q":"How do you prove a stream is right?","a":"Kill it during a batch, restart it, and compare counts and sums with the source."}]
```

## Sources

- [Apache Kafka quickstart](https://kafka.apache.org/quickstart/)
- [Apache Kafka design: delivery semantics](https://kafka.apache.org/design/)
- [Spark: Structured Streaming with Kafka](https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html)
- [Spark: watermarks, deduplication, output modes and triggers](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)
- [Python `sqlite3` module](https://docs.python.org/3/library/sqlite3.html)
