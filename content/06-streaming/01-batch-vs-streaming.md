---
title: Batch and streaming
level: beginner
minutes: 25
summary: Explain the difference between batch and streaming, and choose the right one from how quickly a decision must be made.
---

## The problem

An online shop loads its orders into a warehouse every night. At 09:00 a payment provider starts rejecting every card. Sales fall to almost nothing, but the dashboard still shows yesterday. The team finds out the next morning, a full day of revenue later.

The nightly job did not fail. It did exactly what it was built to do: wait until the day was over, then process everything. The trouble is that somebody needed the answer within minutes.

This lesson is about that waiting time, and what it costs to make it shorter.

## Two ways to process data

**Batch processing** takes a finished pile of data and processes it in one go. "All of yesterday's orders" is a batch. The job starts, reads its input, writes its output and stops.

**Stream processing** handles data as it arrives and never finishes. Each small record is called an **event**: a fact about something that happened at a certain time, such as "order 101 was paid at 09:05". The job is always running, waiting for the next event.

The key difference is the shape of the input:

- Batch input is **bounded**. It has an end, so you can sort it, count it and know that you have seen everything.
- Streaming input is **unbounded**. There is always more coming, so you can never say "that was all of it" with full certainty.

Nearly every hard topic in streaming comes from that last point.

```flow
{"title":"The same orders, two paths","nodes":[{"id":"app","label":"Shop app","col":0,"row":1,"detail":"Every order, payment and cancellation starts here as an event."},{"id":"db","label":"Orders database","col":1,"row":0,"detail":"The batch path reads finished rows from the database, or from exported files."},{"id":"log","label":"Event log","col":1,"row":2,"detail":"The streaming path writes each event to a durable log such as **Kafka**, so readers can follow along at their own speed."},{"id":"job","label":"Nightly job","col":2,"row":0,"detail":"Starts at 00:30, processes one whole day, then stops. Cheap and easy to rerun."},{"id":"proc","label":"Stream processor","col":2,"row":2,"detail":"Runs all day. It keeps **state**, for example the running total of sales, and updates it for each event."},{"id":"wh","label":"Warehouse report","col":3,"row":0,"detail":"Correct and complete, but hours old."},{"id":"alert","label":"Live alert","col":3,"row":2,"detail":"Seconds old. It may need correcting later when delayed events arrive."}],"edges":[["app","db","saves"],["app","log","publishes"],["db","job","nightly"],["log","proc","continuously"],["job","wh","loads"],["proc","alert","updates"]]}
```

## Latency, throughput and freshness

Three words appear in every discussion about streaming:

- **Latency** is the time between an event happening and its result being visible.
- **Throughput** is how much data is processed per second.
- **Freshness** is how old the newest data in a table is. It is what users feel.

Batch usually wins on throughput per unit of compute, because processing a million rows together is cheaper than processing them one at a time. Streaming wins on latency. Many systems sit in between with **micro-batches**: a small batch every few seconds or minutes. Spark Structured Streaming works this way by default.

So this is a scale, not a switch. Daily, hourly, every five minutes, every ten seconds and every event are all points on the same line. Each step to the right costs more effort to build and to run.

## Worked example

Here are five orders processed both ways. Predict how long the first order waits in the batch version.

```python
from datetime import datetime

# (time the order happened, amount)
orders = [("09:05", 40), ("09:40", 25), ("11:15", 60), ("14:30", 15), ("18:20", 80)]

def minutes(t):
    x = datetime.strptime(t, "%H:%M")
    return x.hour * 60 + x.minute

# Batch: wait for the day to end, then process everything once.
batch_done = 24 * 60 + 30          # the job finishes at 00:30 the next day
print("batch total:", sum(a for _, a in orders))
for t, a in orders:
    print(f"  order {t} visible after {(batch_done - minutes(t)) / 60:.1f} hours")

# Streaming: keep a running total and update it for each event.
total = 0                           # this is the state
for t, a in orders:
    total += a
    print(f"stream {t}: +{a} -> running total {total}")
```

```output
batch total: 220
  order 09:05 visible after 15.4 hours
  order 09:40 visible after 14.8 hours
  order 11:15 visible after 13.2 hours
  order 14:30 visible after 10.0 hours
  order 18:20 visible after 6.2 hours
stream 09:05: +40 -> running total 40
stream 09:40: +25 -> running total 65
stream 11:15: +60 -> running total 125
stream 14:30: +15 -> running total 140
stream 18:20: +80 -> running total 220
```

Both approaches end at 220. The final number is not better in streaming; it is available sooner. Notice also the variable `total`. The streaming version must remember something between events. That memory is called **state**, and a real system has to protect it when a machine crashes. The batch version has no such worry: if it fails, run it again from the start.

## How to choose

Ask one question first: **what will somebody do differently if the data is fresher?** If nobody acts on it before tomorrow morning, a nightly batch is the right answer.

| Need | Typical choice |
|---|---|
| Finance reports, monthly closing | Daily batch |
| Sales dashboard checked during the day | Batch every 15 to 60 minutes |
| Stock levels shown on a website | Micro-batch or streaming |
| Block a stolen card before the payment completes | Streaming |
| Train a model on two years of history | Batch |

Then ask what being wrong for a while would cost. Streaming results are often provisional, because late events can still change them. A fraud alert can live with that. An invoice cannot.

> **Interview:** When asked "batch or streaming?", do not start with a tool. Say who uses the result, how quickly they act, and how much delay the business can accept. Then pick the simplest design that meets that number.

## In production

Real companies usually run both. A stream feeds live alerts and also lands the raw events in cheap storage. Batch jobs then build the official tables from that storage. If the streaming code had a bug, the stored events let you compute everything again.

The operating cost is different too. A batch job needs machines for an hour a day. A streaming job needs them all day, along with monitoring and someone who can respond at night. You also cannot deploy a new version "between runs", because there is no gap between runs.

Many tools now let you write one query and choose how often it runs, so you can begin with an hourly schedule and shorten it later. Starting with batch and moving one table to streaming when a real need appears is a sound plan. [Kafka basics](#/06-streaming/02-kafka-basics) covers the log that most streaming systems are built around.

## Common mistakes

- **Building streaming because it sounds modern.** Symptom: a system that runs all night to feed a report read once a day. Fix: agree on a freshness number with the users before choosing.
- **Treating "real time" as a requirement.** Symptom: endless arguments over the design. Fix: replace the phrase with a number, such as "within 5 minutes".
- **Keeping no raw copy of the events.** Symptom: a bug is found and the history cannot be recomputed. Fix: store the raw events before transforming them.
- **Making only one step fast.** Symptom: a one-second stream feeds a dashboard that refreshes hourly. Fix: measure latency from the event to the screen.
- **Expecting live and nightly totals to match at every moment.** Symptom: support tickets about small differences. Fix: label live numbers as provisional, and name one source as official.

## Practice

```exercise
{"task":"For each case choose daily batch, frequent small batches, or streaming, and give one reason: (a) payroll at the end of the month, (b) warn a driver that the engine temperature is rising, (c) a sales page that managers open a few times a day, (d) block a login after 5 wrong passwords in a minute.","hint":"Ask who acts on the result and how soon. Ignore which tool you like.","solution":"(a) Daily or monthly batch: it needs complete, correct data and nobody acts earlier.\n(b) Streaming: the warning is useless after the engine is damaged.\n(c) Small batches every 15 to 60 minutes: fresh enough for a few looks a day and much simpler to run.\n(d) Streaming: the count within the last minute must be known before the next login attempt.","lang":"text"}
```

```exercise
{"task":"Change the streaming part of the worked example so it also prints an alert when more than 3 hours pass between two orders. What extra state do you need?","hint":"Remember the time of the previous order.","solution":"total, previous = 0, None\nfor t, a in orders:\n    now = minutes(t)\n    if previous is not None and now - previous > 180:\n        print(f\"ALERT: {(now - previous) / 60:.1f} hours without an order before {t}\")\n    previous = now\n    total += a\n\n# Extra state: the time of the last order.\n# Weak point: this only alerts when the next order arrives. A real system\n# also needs a timer that fires when nothing arrives at all.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"What does it mean that a stream is unbounded?","options":["It is too large for one machine","It has no end, so you can never be sure you have seen all the data","It has no fixed schema"],"answer":1,"why":"Unbounded is about never ending. A stream can be tiny and still be unbounded, and a bounded batch can be far too large for one machine."},{"q":"A report is read every Monday at 09:00. What is the sensible starting point?","options":["A scheduled batch job","A streaming job so the data is always fresh","A micro-batch every 10 seconds"],"answer":0,"why":"Nobody acts on the data before Monday. Streaming would be fresher, but no one would benefit and it costs more to run."},{"q":"Why does a stream processor need state?","options":["To store the source code of the job","To make the network faster","To remember results between events, such as a running total"],"answer":2,"why":"Each event arrives alone. Totals, counts and comparisons need memory of earlier events."},{"q":"Which statement about micro-batching is true?","options":["It processes small groups of events every few seconds or minutes","It is another name for a nightly load","It always has lower latency than handling every event at once"],"answer":0,"why":"A micro-batch is a small, frequent batch. Waiting to fill the batch adds some latency, so it is not faster than handling each event."},{"q":"Why keep the raw events when a stream already computes the totals?","options":["Raw events make the stream faster","Dashboards can only read raw events","So the results can be recomputed after a bug or a new requirement"],"answer":2,"why":"A total cannot be turned back into events. The raw copy is what makes a mistake repairable."}]
```

```cards
[{"q":"What is an event?","a":"A small record of something that happened at a certain time, such as 'order 101 was paid at 09:05'."},{"q":"Bounded and unbounded data?","a":"Bounded data has an end (yesterday's orders). Unbounded data keeps arriving for ever."},{"q":"Latency or throughput?","a":"Latency is how long one result takes. Throughput is how much is processed per second."},{"q":"What is data freshness?","a":"How old the newest data in a table is when somebody reads it."},{"q":"What is a micro-batch?","a":"A small batch that runs every few seconds or minutes. It sits between daily batch and per-event streaming."},{"q":"First question before choosing streaming?","a":"What will somebody do differently if the data is fresher?"}]
```

## Sources

- [Apache Kafka: introduction to event streaming](https://kafka.apache.org/intro)
- [Apache Flink: what is Apache Flink, bounded and unbounded streams](https://flink.apache.org/what-is-flink/flink-architecture/)
- [Apache Spark: Structured Streaming programming guide](https://spark.apache.org/docs/latest/streaming/index.html)
