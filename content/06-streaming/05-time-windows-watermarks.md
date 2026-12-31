---
title: Event time, windows and watermarks
level: advanced
minutes: 45
summary: Group a stream by when things happened, choose a window type, and use watermarks to decide when a result is final.
---

## The problem

You count taxi trips per minute. A driver goes through a tunnel and the phone loses signal. Three trips that ended at 12:00 reach your system at 12:04.

If you count by arrival time, minute 12:00 looks quiet and minute 12:04 looks busy. Neither is true. If you count by the time the trips really ended, the numbers are right, but a new question appears: when may you publish the count for 12:00? At 12:01 the late trips are still in the tunnel. Wait for ever and you never publish.

This lesson answers that question with three ideas: event time, windows and watermarks.

## Two clocks

- **Event time**: when the thing happened. It is stored in the event by the device or application.
- **Processing time**: when your system handles the event, read from the server clock.

The gap between them is never constant. Phones go offline, networks slow down, and consumers restart and catch up on an hour of data in two minutes.

Processing time is simple and gives the lowest delay. But its results depend on how fast the job happened to run, so replaying yesterday's data gives different numbers. Event time gives the same grouping for live data and replays alike. Use event time for business numbers, and processing time only for things like monitoring the job itself.

## Windows

An unbounded stream has no end, so "total sales" never finishes. A **window** cuts the stream into finite pieces.

| Window | Shape | Example question |
|---|---|---|
| Tumbling | Fixed size, no overlap | Sales for each minute |
| Hopping (sliding) | Fixed size, overlapping | Average of the last 10 minutes, updated each minute |
| Session | Ends after a gap with no events | Pages viewed in one visit |
| Cumulative | Grows in steps up to a maximum | Sales so far today, updated each hour |

In a tumbling window each event belongs to exactly one window. In a hopping window it belongs to several: a 10 minute window that moves every minute puts each event in 10 windows, which means more state and more output.

Windows normally include their start and exclude their end. An event at exactly 12:01:00 belongs to the window from 12:01 to 12:02.

Names differ between tools. Flink SQL says `HOP` for overlapping windows and Spark says sliding window. When reading documentation, look at the size and the step, not only the name.

## Watermarks

A **watermark** is the system's statement: "I believe I have now seen all events up to time T." When the watermark passes the end of a window, the window is closed and its result is final.

How does the system know? It guesses from the data. The usual rule is:

**watermark = largest event time seen so far − allowed delay**

If the newest event is from 12:01:25 and you allow 20 seconds of delay, the watermark is 12:01:05. All windows ending at or before 12:01:05 can close.

```steps
{"title":"A one-minute window with 20 seconds of allowed delay","steps":[{"title":"Events fill the window","text":"Trips at 12:00:10 and 12:00:35 arrive. The window 12:00 to 12:01 holds both. The watermark is 12:00:15."},{"title":"A newer event arrives","text":"An event at 12:01:05 opens the next window. The watermark moves to 12:00:45, so the first window stays open."},{"title":"An out-of-order event","text":"An event at 12:00:50 arrives after the one at 12:01:05. Its window is still open, so it is counted correctly."},{"title":"The watermark passes the end","text":"An event at 12:01:25 moves the watermark to 12:01:05, past 12:01:00. The first window closes and its result is published."},{"title":"Too late","text":"An event at 12:00:55 arrives now. Its window is final. It is dropped, or sent to a separate output if you asked for that."}]}
```

The watermark never moves backwards. An old event does not pull it back.

## Worked example

This is a complete tumbling window with a watermark in plain Python. Follow the watermark after each event before you reveal the output.

```python
from collections import defaultdict

WINDOW, DELAY = 60, 20                  # seconds
def hms(s): return f"12:{s // 60:02d}:{s % 60:02d}"

# (event time in seconds after 12:00:00, amount) in ARRIVAL order
events = [(10, 5), (35, 10), (65, 20), (50, 7), (85, 1), (55, 100), (150, 3)]
open_windows, watermark, dropped = defaultdict(int), -1, []

for ts, amount in events:
    start = ts // WINDOW * WINDOW
    if start + WINDOW <= watermark:     # this window is already final
        dropped.append((hms(ts), amount))
        print(f"event {hms(ts)} arrived too late: dropped")
        continue
    open_windows[start] += amount
    watermark = max(watermark, ts - DELAY)
    print(f"event {hms(ts)} +{amount:<3} watermark {hms(max(watermark, 0))}")
    for s in sorted(w for w in open_windows if w + WINDOW <= watermark):
        print(f"  FINAL {hms(s)} to {hms(s + WINDOW)} = {open_windows.pop(s)}")

print("still open:", {hms(k): v for k, v in open_windows.items()}, "dropped:", dropped)
```

```output
event 12:00:10 +5   watermark 12:00:00
event 12:00:35 +10  watermark 12:00:15
event 12:01:05 +20  watermark 12:00:45
event 12:00:50 +7   watermark 12:00:45
event 12:01:25 +1   watermark 12:01:05
  FINAL 12:00:00 to 12:01:00 = 22
event 12:00:55 arrived too late: dropped
event 12:02:30 +3   watermark 12:02:10
  FINAL 12:01:00 to 12:02:00 = 21
still open: {'12:02:00': 3} dropped: [('12:00:55', 100)]
```

The event worth 100 at 12:00:55 was dropped. Was that right? It depends on the business. That is the trade-off you control with the delay:

- **Short delay**: fast results, more late events lost.
- **Long delay**: more complete results, but every result waits longer and more state is kept in memory.

Look also at the end. The window 12:02 to 12:03 is still open because no newer event has moved the watermark. If the stream goes quiet, the last window simply waits.

## The same idea in Flink SQL and Spark

In Flink SQL, the watermark is part of the table definition:

```sql
CREATE TABLE trips (
  city     STRING,
  fare     DECIMAL(10, 2),
  ended_at TIMESTAMP(3),
  WATERMARK FOR ended_at AS ended_at - INTERVAL '20' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'trips',
  'properties.bootstrap.servers' = 'localhost:9092',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

SELECT window_start, window_end, city, SUM(fare) AS total
FROM TUMBLE(TABLE trips, DESCRIPTOR(ended_at), INTERVAL '1' MINUTE)
GROUP BY window_start, window_end, city;
```

In PySpark, it is a call before the aggregation:

```python
from pyspark.sql import functions as F

per_minute = (trips
    .withWatermark("ended_at", "20 seconds")
    .groupBy(F.window("ended_at", "1 minute"), "city")
    .agg(F.sum("fare").alias("total")))
```

## Several inputs and silent partitions

A job usually reads many partitions, and each has its own watermark. The overall watermark is the **smallest** of them, because the slowest input may still hold old events.

This leads to a famous problem. If one partition receives no events at all, its watermark never moves, so the overall watermark stands still and no window ever closes. The job runs, shows no error and produces nothing. Flink lets you mark a quiet input as idle, with `withIdleness(...)` in code or `table.exec.source.idle-timeout` in SQL.

## In production

Measure the delay before you choose it. Store both event time and arrival time for a week and look at the difference. If nearly all events arrive within 30 seconds, a one minute delay is a reasonable start. The last fraction may take hours, for example phones that were switched off overnight.

You do not have to wait for those. Common ways to handle them:

- Send late events to a separate output and add them in a nightly batch job.
- Publish a result, then publish a corrected one. The sink must accept updates, so write with an upsert on window and key. Flink's allowed lateness works this way.

Check device clocks as well. One phone with its date set to next year pushes the watermark a year ahead, and every normal event after it counts as late. Reject or cap events with a time too far in the future before they reach the watermark.

Keep all times in UTC and convert only for display.

## Common mistakes

- **Windowing on processing time by accident.** Symptom: numbers change when you replay the data. Fix: name the event time column explicitly.
- **No result ever appears.** Symptom: the job runs but its output is empty. Fix: look at the current watermark, then for an idle partition or too little test data.
- **A guessed delay.** Symptom: many dropped events, or results that arrive far too late. Fix: measure real delays first.
- **Future timestamps accepted.** Symptom: suddenly all events are late. Fix: filter events more than a few minutes ahead of the server clock.
- **Dropping late data silently.** Symptom: small differences from the batch report that nobody can explain. Fix: count late events, and store them.

## Practice

```exercise
{"task":"Windows are 5 minutes and the allowed delay is 2 minutes. The newest event time seen is 10:16:30. What is the watermark, and which of the windows 10:05, 10:10 and 10:15 are closed?","hint":"Subtract the delay, then compare with the END of each window.","solution":"Watermark = 10:16:30 - 2 min = 10:14:30.\nWindow 10:05 to 10:10: closed (10:10 <= 10:14:30).\nWindow 10:10 to 10:15: still open (10:15 > 10:14:30).\nWindow 10:15 to 10:20: open.","lang":"text"}
```

```exercise
{"task":"Change the worked example to a DELAY of 40 seconds. Predict which windows are published and whether the event worth 100 is still dropped, then run it.","hint":"After the event at 12:01:25 the watermark is 12:00:45, which is before the end of the first window.","solution":"With DELAY = 40 the watermark after 12:01:25 is 12:00:45, so the first\nwindow stays open and the event at 12:00:55 (+100) is counted.\nThe event at 12:02:30 moves the watermark to 12:01:50, which closes the\nfirst window with 5 + 10 + 7 + 100 = 122.\nThe second window ends at 12:02:00 and stays open.\nMore complete, but the first result came later.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Why prefer event time for sales per hour?","options":["It is easier to read from the server","It puts each sale in the right hour when data is late or replayed","It needs no state"],"answer":1,"why":"Event time depends on when the sale happened, not on when the job ran. Processing time is simpler, but replays change its results."},{"q":"The largest event time is 12:10:00 and the delay is 1 minute. What is the watermark?","options":["12:09:00","12:10:00","12:11:00"],"answer":0,"why":"Watermark is the largest event time minus the delay. It says that events up to 12:09:00 are believed complete."},{"q":"A job reads 8 partitions and one receives no data. Windows never close. Why?","options":["Kafka blocks empty partitions","The window is too small","The overall watermark is the smallest one, and the quiet partition holds it back"],"answer":2,"why":"The minimum is used for safety. Marking the quiet input as idle lets the others move on."},{"q":"Which window fits 'pages viewed in one website visit'?","options":["Session","Tumbling","Hopping"],"answer":0,"why":"A visit ends after a period of silence, which is what a session window measures. A fixed window would cut visits in half."},{"q":"What do you gain by making the allowed delay longer?","options":["Faster results","More complete results","Less memory use"],"answer":1,"why":"More late events are included. The price is that results wait longer and state is kept longer."},{"q":"A window runs from 12:00 to 12:01. Where does an event at exactly 12:01:00 go?","options":["Into this window","Into both windows","Into the next window"],"answer":2,"why":"The start is included and the end is excluded, so each event belongs to one tumbling window."}]
```

```cards
[{"q":"Event time and processing time?","a":"Event time is when it happened. Processing time is when your system handled it."},{"q":"What is a watermark?","a":"A statement that all events up to a certain event time are believed to have arrived."},{"q":"Usual watermark formula?","a":"Largest event time seen minus the allowed delay."},{"q":"Tumbling or hopping window?","a":"Tumbling windows do not overlap. Hopping windows do, so one event can be in several."},{"q":"What ends a session window?","a":"A gap with no events that is longer than the configured limit."},{"q":"Why can one quiet partition stop all output?","a":"The job uses the smallest watermark of all inputs, and a quiet input does not advance."},{"q":"What can you do with late events?","a":"Drop and count them, send them to a separate output, or publish a corrected result."}]
```

## Sources

- [Apache Flink: timely stream processing](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/time/)
- [Apache Flink: generating watermarks](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/event-time/generating_watermarks/)
- [Apache Flink SQL: windowing table-valued functions](https://nightlies.apache.org/flink/flink-docs-stable/docs/sql/reference/queries/window-tvf/)
- [Apache Spark: Structured Streaming, handling late data and watermarking](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)
