---
title: A system design interview, start to finish
level: pro
minutes: 90
summary: Follow a complete 45-minute data design interview with numbers, then practise twelve questions that interviewers add.
---

## The problem

"Design a data platform for an online shop. You have 45 minutes." The request is vague on purpose. Some candidates draw Kafka, Spark and three clouds in the first minute. Others ask questions for twenty minutes and draw nothing. Both fail in the same way: the interviewer never sees a decision with a reason.

This lesson plays one interview from the first minute to the last. The method comes from [A method for any data design question](#/12-system-design/01-design-method). Here you see how it sounds, and what the interviewer writes down.

## Your 45 minutes

```steps
{"title":"A plan for the clock","steps":[{"title":"0 to 6: questions","text":"Four or five questions whose answers change the drawing. Write down the answers and what is out of scope."},{"title":"6 to 10: numbers","text":"Events per second, size per day, peak. Round hard and say your assumptions."},{"title":"10 to 20: simple design","text":"Source to user, five or six boxes. Follow **one record** through all of them."},{"title":"20 to 25: data model","text":"The main tables, what one row means, the key, the partition column."},{"title":"25 to 38: what breaks","text":"Late, repeated, wrong, down. The interviewer usually chooses where to go deeper. Follow them."},{"title":"38 to 45: operate and close","text":"Alerts, access, cost, what you would build first, and what you would do differently at ten times the size."}]}
```

## The interview

**Interviewer:** We are an online shop. We want sales reporting, and the operations team wants to see delayed orders. How would you build it?

**You:** Before I draw, a few questions. What does the operations team do when an order is late, and how fast?

**Interviewer:** They call the warehouse. Within ten minutes is good.

**You:** So minutes, not seconds. And who uses the sales report?

**Interviewer:** Finance, once each morning at eight. It must match the bank.

**You:** Two needs, then: *fast and roughly right*, and *slow and exactly right*. How many orders per day, and how large is the peak?

**Interviewer:** Two million a day. On sale days perhaps ten times the normal rate.

**You:** I assume six status events per order and 1 KB per event. I also assume that finance needs seven years of history, that order data contains names and addresses, and that marketing analysis is out of scope. Is that right?

**Interviewer:** Good. Go on.

*What the interviewer writes:* asks why before what, separates two needs, states assumptions.

### Numbers

```python
orders, events_per_order, kb = 2_000_000, 6, 1
events = orders * events_per_order
avg = events / 86_400
peak = avg * 10
print(f"events per day: {events / 1e6:.0f} million, average {avg:.0f}/s, peak {peak:.0f}/s")
print(f"raw size: {events * kb / 1e6:.0f} GB/day, {events * kb * 365 / 1e9:.1f} TB/year")

backlog = peak * 2 * 3600                  # two hours down during a peak
capacity = 5_000                           # events per second our consumer can process
print(f"backlog after 2 h: {backlog / 1e6:.0f} million, caught up in {backlog / (capacity - peak) / 60:.0f} min")
```

```output
events per day: 12 million, average 139/s, peak 1389/s
raw size: 12 GB/day, 4.4 TB/year
backlog after 2 h: 10 million, caught up in 46 min
```

**You:** About 140 events per second on average and 1,400 at the peak. That is small for a message log, and one warehouse can hold it. So size does not decide this design. Correctness and late events do. I keep the last line for later.

### The drawing

```flow
{"title":"One log, two speeds","nodes":[{"id":"shop","label":"Shop database","col":0,"row":1,"detail":"PostgreSQL. Change data capture reads its log, so checkout is not slowed down by queries and no status change is missed. The alternative, a query every few minutes on `updated_at`, is simpler but misses changes between two queries."},{"id":"log","label":"Event log (Kafka)","col":1,"row":1,"detail":"Key `order_id`, so the changes of one order stay in sequence. Keeps seven days. That is the time we have to repair a consumer without losing data. A managed service is my choice for a small team."},{"id":"alert","label":"Delay detector","col":2,"row":0,"detail":"Keeps the last status per order. When a paid order has no shipping event after the promised time, it writes a row for operations. It needs a timer, because it must notice something that did **not** happen."},{"id":"ops","label":"Operations screen","col":3,"row":0,"detail":"A small table with open delays, keyed by `order_id`, in a normal database. An upsert makes repeats harmless."},{"id":"raw","label":"Raw files","col":2,"row":2,"detail":"All events unchanged, by arrival hour, in object storage. The source of truth for replays and questions from auditors. Names and addresses are kept apart, with their own access rules."},{"id":"wh","label":"Warehouse","col":3,"row":2,"detail":"`fact_order_line` at line level and an order status history. Loaded every hour with MERGE by key; the last days are rebuilt because of refunds."},{"id":"rep","label":"Finance report","col":4,"row":2,"detail":"Published at 07:00 only after the totals match the payment provider's file. If they do not match, yesterday's report stays and a person is called."}],"edges":[["shop","log","CDC"],["log","alert","seconds"],["alert","ops","upsert"],["log","raw","every few minutes"],["raw","wh","hourly MERGE"],["wh","rep","after checks"]]}
```

**You:** Let me follow order 4711. It is paid at 14:02. The change goes into the log within seconds. The detector starts a timer for the promised shipping time. The same event is written to raw files, and at 15:00 the warehouse merges it. At 07:00 finance sees it, after the total has been compared with the payment file.

**Interviewer:** Why not send finance from the stream as well?

**You:** They read once a day, and they need a number that agrees with the bank. A batch with a comparison gives that. A stream would add a second calculation that can differ from the first.

*What the interviewer writes:* follows a record, says no to unnecessary streaming.

### The data model

**You:** `fact_order_line`: one row per order line, key `order_id` and `line_no`, partitioned by order date. `order_status_history`: one row per status change, key `order_id` and the position in the source log. I keep amounts in the currency of the order and add the converted amount with the rate and its date.

### What breaks

**Interviewer:** The stream is down for two hours on a sale day.

**You:** Nothing is lost, because the log keeps seven days. The backlog is about ten million events. If the consumer can do 5,000 per second and 1,400 keep arriving, it catches up in about three quarters of an hour. Operations sees a banner "data from 14:10". After that I check that no paid order is missing in the detector. The finance report is not affected if we are done before 07:00.

**Interviewer:** An event arrives twice.

**You:** I expect that. The detector and the warehouse both write by key, so a repeat changes nothing. I do not promise exactly once for the whole system. I promise that the *tables* are right after a repeat.

*What the interviewer writes:* uses numbers, limits the promise.

### Closing

**You:** I would build the warehouse path first, for one table with checks and alerts, because finance has a deadline each day. The delay screen comes next. It could even start as a query on a read replica every five minutes, which meets the ten-minute goal; I would add the log when there are more consumers. At ten times the size I would look at the partition count and the MERGE cost first.

That last idea is strong. You show that you know a simpler answer, and when it stops being enough.

## Twelve questions they add

| Question | Core of a good answer | They listen for | Likely follow-up |
| --- | --- | --- | --- |
| 1. Batch or streaming? | Ask which decision changes with fresher data | Freshness tied to an action | "What does streaming cost the team?" |
| 2. Why Kafka and not a queue? | Several readers, replay, order per key | A queue is fine for one consumer | "How many partitions?" |
| 3. Warehouse or lakehouse? | SQL users and tables: warehouse. Many engines, files, ML: lakehouse | Team skills count | "What would change your mind?" |
| 4. How do you handle repeats? | Stable key, upsert, limited memory of ids | No magic "exactly once" | "And an email?" |
| 5. An event is three days late | Group by event time, rebuild that day, say when a day is final | Finance and operations differ | "Who decides?" |
| 6. Reload one year | Same code, small pieces, separate output, compare, swap | Daily job protected | "The logic changed. Which one?" |
| 7. The source renames a column | Contract, compatibility check, raw data kept | Prevention, not heroics | "They did not tell you" |
| 8. A customer asks for deletion | Personal data separated, delete by key, also in raw and backups | Raw files are not forgotten | "In immutable files?" |
| 9. Who may see what? | Roles, column masking, service identities | Least rights | "Show me an audit" |
| 10. How do you know that it works? | Freshness, volume, sums against the source; alert on user pain | More than CPU charts | "At 3 a.m., who is called?" |
| 11. The region is lost | Ask RPO and RTO first; copy raw data and code; test the restore | Not automatically two active regions | "When did you last test?" |
| 12. Halve the cost | Measure per job, then partitions, schedules, idle clusters, retention | Finds before cutting | "What would you never cut?" |

**RPO** is how much data you may lose, in time. **RTO** is how long the repair may take. See [Reliability, SLAs and disaster recovery](#/12-system-design/09-reliability-dr).

## In production

A real design takes weeks, not 45 minutes, and other people live with it. The parts that interviews shorten are the expensive ones: moving old data, access requests, training the support team, running old and new in parallel, and switching the old one off. If you have done one of these, mention it.

> **Interview:** When you do not know a product, translate: "I know Pub/Sub. I expect Event Hubs to have a retention time too; I would check the limits." Then continue with the design.

## Common mistakes

- **Drawing before asking.** Symptom: the interviewer says "but we only need it daily" after 15 minutes. Fix: ask for the decision behind the data.
- **A drawing of product names.** Symptom: you cannot answer "why this one?". Fix: say the job of the box first, then one product and one alternative.
- **Numbers without use.** Symptom: you calculate terabytes and never mention them again. Fix: end with "so this means that...".
- **Defending everything.** Symptom: each hint becomes a debate. Fix: a hint is help. "Good point; then I would change this part."
- **No failure, no operation.** Symptom: at minute 40 you have only the happy path. Fix: keep ten minutes for it.

## Practice

```exercise
{"task":"Set a timer for 45 minutes and design this aloud: \"A city has 5,000 parking sensors. Drivers want free places in an app, the city wants monthly statistics.\" Write your questions, numbers, drawing and two failure cases. Then compare.","hint":"Each sensor reports only changes, perhaps 40 a day. Which of the two users needs fresh data? What does silence of a sensor mean?","solution":"Questions: how old may the app's data be (assume 1 minute)? Do sensors send changes, or also a regular sign of life? Are they ever wrong? How many app users? Any personal data (number plates)?\nNumbers: 5,000 x 40 = 200,000 events a day, about 2.3 per second. Tiny. At 200 bytes that is 40 MB a day.\nDesign: sensors -> small managed queue or HTTP endpoint -> a function that upserts the current state by sensor_id into a small database -> API with a short cache -> app. The same events go to files, and a daily batch builds occupancy per street and hour for the city.\nNo Spark and no Kafka: the numbers do not justify them. What would: many cities, or video data.\nFailure 1: a silent sensor looks like \"no change\". Require a sign of life every 15 minutes and show \"unknown\" after that.\nFailure 2: messages arrive out of order. Store the event time and ignore an older one in the upsert.\nFirst step: one street from sensor to app, with an alert for silent sensors.","lang":"text"}
```

```exercise
{"task":"The interviewer says: \"Your consumer handles 5,000 events per second, and 4,500 arrive during the sale. It was down for one hour. When has it caught up?\" Calculate, and say what you would do.","hint":"Only the free capacity reduces the backlog.","solution":"arriving, capacity, down_seconds = 4_500, 5_000, 3_600\n\nbacklog = arriving * down_seconds\nhours = backlog / (capacity - arriving) / 3_600\nprint(f\"backlog {backlog / 1e6:.1f} million events, {hours:.0f} hours to catch up\")\nprint(f\"with double capacity: {backlog / (2 * capacity - arriving) / 60:.0f} minutes\")\n# Nine hours is not a recovery. Plan spare capacity for catching up, not only for the peak.\n# In a Kafka consumer group, more consumers help only up to the number of partitions.\n# Output:\n# backlog 16.2 million events, 9 hours to catch up\n# with double capacity: 49 minutes","lang":"python"}
```

## Check yourself

```quiz
[{"q":"Operations acts within ten minutes, finance reads once a day. What follows?","options":["Everything should be streamed","Two paths with different promises, from the same source data","Two separate copies of the source system"],"answer":1,"why":"Different needs may get different speeds. One shared raw layer keeps the numbers explainable."},{"q":"What is the best use of an estimate?","options":["To show that you can calculate","To impress with terabytes","To rule out or require parts of the design"],"answer":2,"why":"140 events per second said that size is not the problem. That sentence is worth more than the exact number."},{"q":"Why does the delay detector need a timer?","options":["It must notice an event that did not come","Kafka messages expire","To save cost"],"answer":0,"why":"No message arrives to say that an order was not shipped. Something has to wake up and look."},{"q":"The interviewer says: \"Is that not too complicated?\" What do you do?","options":["Defend the design","Ask to change the topic","Name the simpler version and the fact that would make you choose it"],"answer":2,"why":"It is often a hint. Showing the simpler option and its limit is exactly what they want to hear."},{"q":"Which promise is honest?","options":["Every event is processed exactly once everywhere","A repeated event does not change the result tables","Repeats cannot happen"],"answer":1,"why":"Repeats happen between systems. Writes by key make them harmless inside your tables. An email would still be sent twice."}]
```

```cards
[{"q":"First thing to find out in a design interview?","a":"Which decision people make with the data, and how fast."},{"q":"How do you use the first ten minutes?","a":"A few questions that change the drawing, then rough numbers."},{"q":"Time to clear a backlog","a":"Backlog divided by (capacity minus arrival rate)."},{"q":"RPO and RTO","a":"How much data you may lose, and how long the recovery may take."},{"q":"Why follow one record?","a":"It shows missing parts and proves that you understand each arrow."},{"q":"Three parts of a choice","a":"The choice, a real alternative, and what would change your mind."},{"q":"What to say at the end?","a":"What you would build first, and what changes at ten times the size."}]
```

## Sources

- [AWS Well-Architected Framework](https://docs.aws.amazon.com/wellarchitected/latest/framework/welcome.html)
- [Azure Well-Architected Framework: reliability](https://learn.microsoft.com/en-us/azure/well-architected/reliability/)
- [Google Cloud Well-Architected Framework: reliability](https://docs.cloud.google.com/architecture/framework/reliability)
- [Apache Kafka: design](https://kafka.apache.org/design/)
