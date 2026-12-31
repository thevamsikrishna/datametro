---
title: Finding problems in the Spark UI
level: advanced
minutes: 45
summary: Open the Spark UI, go from a slow job to the exact stage, task and line of the plan, and name the cause with evidence.
---

## The problem

It is 7:40 in the morning. The sales dashboard is empty. The nightly job, normally 35 minutes, has been running for three hours. Your manager asks: "Is it stuck, slow or broken? How long will it take?"

The log scrolls past with thousands of lines and no answer. But Spark has recorded everything it did: every task, every byte read, every plan. It is all in a web page called the **Spark UI**. People who can read it answer in five minutes. People who cannot, restart the job and hope.

## Where to find it

- **While the job runs:** the driver serves the UI on port **4040** (4041 and so on, if that is taken).
- **After it finished:** the page disappears with the driver. The **Spark History Server** can rebuild it, on port 18080, but only if event logging was on (`spark.eventLog.enabled`, off by default). Turn it on for every scheduled job.
- **On Databricks:** open the cluster or the job run and choose **Spark UI**. Serverless compute has no Spark UI; use the **query profile**, which shows the same kind of information for each operator.

## A route through the tabs

Do not wander. Go from large to small.

```flow
{"title":"From slow job to cause","nodes":[{"id":"jobs","label":"Jobs","col":0,"row":0,"detail":"The timeline. Look for one long bar, for gaps between bars, for failed jobs, and for executors being added or removed."},{"id":"sql","label":"SQL / DataFrame","col":1,"row":0,"detail":"One entry per query with its plan and real numbers on every operator. This is the link between your code and the stages."},{"id":"stages","label":"Stages","col":2,"row":0,"detail":"Sort by duration. Open the longest one. Shows input, output, shuffle read, shuffle write and spill."},{"id":"tasks","label":"Tasks in the stage","col":3,"row":0,"detail":"Summary metrics: minimum, 25th percentile, median, 75th percentile, maximum. This table finds skew in seconds."},{"id":"exec","label":"Executors","col":3,"row":1,"detail":"Memory, GC time, failed tasks and lost executors. Links to logs, where the real error message is."},{"id":"env","label":"Environment","col":1,"row":1,"detail":"The settings that were really used. Check here before you believe that your configuration was applied."},{"id":"storage","label":"Storage","col":2,"row":1,"detail":"What is cached, how much of it, and whether it is in memory or on disk."}],"edges":[["jobs","sql","which query?"],["sql","stages","which step?"],["stages","tasks","which task?"],["tasks","exec","which machine?"],["env","sql","settings"],["storage","stages","cache used?"]]}
```

### Jobs: the shape of the run

Look at the event timeline first. Three shapes are common.

- **One long bar.** Follow it down to its stage.
- **Many small bars.** Often a Python loop that calls an action each time, or many tiny queries.
- **Empty gaps.** Nothing runs on the cluster, but time passes. The driver is busy: planning a huge number of files, running plain Python, or waiting for an outside system.

Gaps matter because adding machines will never fix them.

### SQL: the plan with real numbers

Open the slow query. Each box shows what happened, for example `number of output rows`. Compare numbers from box to box:

- Rows go from 100 million to 9 billion after a join: duplicate keys.
- A scan reads 3 years of files: the date filter did not become a partition filter.
- A `Sort` or `HashAggregate` shows a large `spill size`: not enough memory per task.
- A join you expected to be broadcast appears as `SortMergeJoin`.

### Stages and tasks: the numbers that matter

Open the longest stage. The **Summary Metrics** table is the most useful part of the whole UI.

| Metric | What it means | Suspicious when |
|---|---|---|
| Duration | How long the tasks ran | Maximum is far above the 75th percentile |
| GC time | Time Java spent cleaning memory | More than about 10% of duration |
| Input size | Data read from storage | Much larger than you need |
| Shuffle read | Data fetched from other tasks | Very uneven, or several GB per task |
| Shuffle read fetch wait | Waiting for others to deliver data | Large: busy or lost executors, slow network |
| Spill (memory and disk) | Data that did not fit | Present in most tasks and large |
| Scheduler delay | Time between ready and running | Large: driver overloaded, or tasks too tiny |

**Spill (memory)** is the size of that data in memory; **spill (disk)** is the smaller size as written. They describe the same data, so do not add them.

The percentage limits are rules of thumb. They tell you where to look, not what is wrong.

Some metrics are hidden at first; use "Show Additional Metrics" on the stage page.

## Worked example: the three-hour job

Here is the morning's investigation. The numbers are an invented but typical case.

```steps
{"title":"From 'it is slow' to a one-line fix","steps":[{"title":"Is it stuck?","text":"Jobs tab: job 11 is active, 399 of 400 tasks are done. It moves, but one task is left. So: slow, not broken."},{"title":"Which query?","text":"The SQL tab links job 11 to the query that writes `sales_by_customer`. The plan shows `SortMergeJoin` on `customer_id`."},{"title":"Which stage?","text":"Stage 23 has run for 2 h 41 min. All other stages took less than 4 minutes."},{"title":"What do its tasks say?","text":"Median duration 35 s, median shuffle read 96 MB. The running task has read 61 GB and has spilled 180 GB. That is skew."},{"title":"Which key?","text":"In a notebook: count orders per `customer_id` for yesterday. `customer_id = 0` has 210 million rows. It is normally absent."},{"title":"Why today?","text":"The mobile app was released last night and sends 0 for people who are not logged in. The real cause is in the source."},{"title":"Fix now, fix later","text":"Now: treat 0 as unknown and keep it out of the join. Later: agree with the app team on NULL, and add a check that alerts when one id has more than 5% of rows."}]}
```

Notice that the UI gave the *where*, and a small query gave the *why*. You usually need both.

## A table of patterns

Keep this next to you. Symptom, evidence, cause, fix.

| Symptom | Evidence in the UI | Cause | Fix |
|---|---|---|---|
| One task runs long after others | Max shuffle read far above median | Skewed key | Filter, broadcast, AQE, salt |
| All tasks slow, disk busy | Spill in most tasks, even sizes | Partitions too large | More shuffle partitions |
| Thousands of tasks of a few milliseconds | High scheduler delay | Tiny files or too many partitions | Compact files, fewer partitions |
| Long scan stage | Input size far above expected | No partition or column pruning | Fix the filter, select columns |
| Rows explode after a join | Output rows in the SQL plan | Duplicate keys | Make the key unique |
| Stages run again | "Attempt 1", fetch failures | Executors lost, often from memory | Read executor logs; fix memory or spot loss |
| Gaps between jobs | Empty timeline | Driver work | Remove loops and `collect`, compact files |

"Skipped" stages, shown in grey, are good news: Spark reused shuffle files that already existed.

## When a job failed

1. Open the failed **stage** and read the failure reason.
2. Open the failed **task** and find the executor.
3. In **Executors**, open the `stderr` log of that executor at that time.
4. Look for the **first** error. Later ones are often consequences.

For Python code, the useful line is usually at the end of the Python traceback inside the long Java text. "Caused by" lines lead you to the origin.

> **Tip:** `FetchFailedException` rarely means a network fault. It means an executor that held shuffle files has gone. Ask why it went.

## In production

- Give jobs names. `spark.sparkContext.setJobDescription("join orders with customers")` puts readable text in the UI in classic Spark.
- Keep event logs for some weeks. "It was slow last Tuesday" can only be answered from a saved UI.
- Save a healthy run's numbers. Knowing that stage 23 normally reads 90 GB makes 400 GB obvious.
- Event logs can hold query text with literal values. Treat them as sensitive and limit who can read them.
- For fleets of jobs, collect run time, input size and spill in a table and alert on trends. The UI is for investigating, not for watching.

> **Interview:** "A job that took 30 minutes now takes 3 hours. What do you do?" First ask what changed: data size, code, configuration, cluster. Then walk through Jobs, SQL, Stages and Tasks, and say what you would expect to see for each cause.

## Common mistakes

- **Restarting before looking.** Symptom: the same slow run again, and the evidence is gone. Fix: save screenshots or the event log first.
- **Reading only averages.** Symptom: "tasks take 40 seconds on average, so all is well". Fix: compare the maximum with the 75th percentile.
- **Blaming the stage that contains the write.** Symptom: hours lost on storage settings. Fix: that stage may also contain the join; look at the SQL plan.
- **Trusting settings in the code.** Symptom: a change had no effect. Fix: check the Environment tab; some settings are read only at start.
- **Event log off.** Symptom: no UI after the job ended. Fix: set `spark.eventLog.enabled=true` and a storage folder.

## Practice

```exercise
{"task":"Diagnose each case in one sentence, with the evidence and one fix. (a) Stage: 48,000 tasks, median 90 ms, input 3 GB in total. (b) Jobs timeline: 365 jobs of 8 seconds one after another, each with one filter on `dt`. (c) SQL plan: scan outputs 80 million rows, join with `stores` outputs 240 million rows; `stores` should have one row per store.","hint":"For (a) divide the input by the tasks. For (b) think about what the Python code looks like.","solution":"(a) Small files: 3 GB / 48,000 is about 64 KB per task. Compact the source table; more machines will not help much.\n(b) A Python loop runs one job per day of the year. Use one query over the date range and group or partition by dt.\n(c) The join tripled the rows, so stores has about three rows per store, perhaps a history table. Keep only the current row, and add a uniqueness check.","lang":"text"}
```

```exercise
{"task":"Write the message you would send to your manager at 7:55 for the worked example. Four sentences at most, without Spark words: state, cause, action, expected time.","hint":"Managers need impact and time. Leave out stages and shuffles.","solution":"The sales dashboard is late because last night's app release marks all guest orders with the same customer number, and our job handles that badly. No data is lost. I have changed the job to treat these orders as 'unknown customer' and restarted it; it should finish by 8:35. I will ask the app team to correct the value today and add an alert so that we see it earlier next time.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Where do you see whether a filter on `dt` really limited the files read?","options":["Storage tab","Executors tab","The scan in the SQL tab's plan"],"answer":2,"why":"The scan operator lists partition filters, files and rows read. The Storage tab shows only cached data."},{"q":"The jobs timeline has long empty gaps. Which change will NOT help?","options":["Removing a Python loop on the driver","Adding more executors","Reducing the number of files to plan"],"answer":1,"why":"In a gap the executors are idle already. The time is spent on the driver or in an outside system."},{"q":"All 200 tasks spill and take about the same time. What is the most likely cause?","options":["Partitions too large for the memory per task","Skew","Tiny files"],"answer":0,"why":"Equal tasks rule out skew. Tiny files would give very short tasks with no spill."},{"q":"What does a grey, skipped stage mean?","options":["An error was ignored","Its results already existed, so Spark did not run it again","The stage was cancelled"],"answer":1,"why":"Spark can reuse shuffle files from an earlier job. Skipped is good."},{"q":"A stage shows `FetchFailedException`. What should you investigate first?","options":["The internet connection","The SQL syntax","Why the executor holding the shuffle files was lost"],"answer":2,"why":"The fetch failed because the files' owner disappeared, usually from memory problems or a reclaimed spot machine."}]
```

```cards
[{"q":"Route through the Spark UI","a":"Jobs, then SQL, then Stages, then the task summary, then Executor logs."},{"q":"Default port of the live UI","a":"4040. The History Server uses 18080."},{"q":"What is needed to see the UI after a job ends?","a":"Event logging on, plus a History Server or a platform that keeps it."},{"q":"Fastest check for skew","a":"In the stage's summary metrics, compare maximum with the 75th percentile."},{"q":"Gaps in the timeline mean","a":"The driver is busy or waiting. More executors will not help."},{"q":"Scheduler delay is high","a":"The driver is overloaded, or there are too many tiny tasks."},{"q":"Where are the settings that were really used?","a":"In the Environment tab."},{"q":"What replaces the Spark UI on Databricks serverless?","a":"The query profile."}]
```

## Sources

- [Spark web UI](https://spark.apache.org/docs/latest/web-ui.html)
- [Monitoring and the History Server](https://spark.apache.org/docs/latest/monitoring.html)
- [Databricks guide to the Spark UI](https://docs.databricks.com/aws/en/optimizations/spark-ui-guide/)
- [Databricks query profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)
- [Limits of serverless compute on Databricks](https://docs.databricks.com/aws/en/compute/serverless/limitations)
