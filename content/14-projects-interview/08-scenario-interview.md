---
title: Scenario and production support interviews
level: advanced
minutes: 90
summary: Answer production support scenarios step by step, from the first alert to the root cause, with checks that prove the repair.
---

## The problem

"It is 06:40. The sales dashboard is due at 08:00 and the load has failed. What do you do?" There is no definition to recite. The interviewer wants to see whether they could leave you alone with production.

Weak answers start with a tool or with "I would rerun it". Strong answers have an order: who is affected, what is known, how to stop more damage, how to repair, how to prove it, how to prevent it.

This lesson gives you that order and thirteen scenarios that support and data engineering interviews really use. Read [Production support](#/13-operations-governance/01-production-support) and [Incidents and root cause analysis](#/13-operations-governance/02-incident-rca) for the background.

## The order that always works

```flow
{"title":"From alert to closed ticket","nodes":[{"id":"impact","label":"1. Impact","col":0,"row":0,"detail":"Which report, which day, who needs it and when? This gives the priority. Tell the users early: what is late, what still works, when you will write again."},{"id":"evidence","label":"2. Evidence","col":1,"row":0,"detail":"The **first** error in the log, not the last. The last good run. What changed since then: code, data, permissions, volume, platform? Has part of the data been written?"},{"id":"contain","label":"3. Contain","col":2,"row":0,"detail":"Stop bad data from spreading: pause the next jobs, or keep yesterday's table visible with a note. Do not delete evidence."},{"id":"repair","label":"4. Repair","col":3,"row":0,"detail":"The smallest repair: one task, one date, one partition. First ask whether it is safe to run twice."},{"id":"prove","label":"5. Prove","col":4,"row":0,"detail":"Row counts and sums against the source, freshness, no repeated keys. A green job is not a proof. Then tell the users."},{"id":"prevent","label":"6. Prevent","col":5,"row":0,"detail":"Root cause, a check that would have caught it, an owner and a date. Update the runbook for the next person."}],"edges":[["impact","evidence","who and when"],["evidence","contain","what is wrong"],["contain","repair","damage stopped"],["repair","prove","data is back"],["prove","prevent","users informed"]]}
```

Say this aloud in the interview: "First impact, then evidence." It gives you time to think, and it is what good engineers do.

## A check you can show

Many scenarios begin with "the job is green but the number is wrong". This query compares each day with the average of the days before it. You can write it on a whiteboard.

```sql
-- setup
CREATE TABLE loads (day TEXT, row_count INTEGER);
INSERT INTO loads VALUES ('2026-03-02',1010), ('2026-03-03',990), ('2026-03-04',1000),
  ('2026-03-05',1020), ('2026-03-06',480), ('2026-03-07',1980);
```

```sql
WITH base AS (
  SELECT day, row_count,
         AVG(row_count) OVER (ORDER BY day ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING) AS usual
  FROM loads
)
SELECT day, row_count, ROUND(usual) AS usual,
       CASE WHEN row_count < 0.7 * usual THEN 'too low'
            WHEN row_count > 1.3 * usual THEN 'too high' ELSE 'ok' END AS verdict
FROM base WHERE usual IS NOT NULL ORDER BY day;
```

```output
day         row_count  usual   verdict
----------  ---------  ------  --------
2026-03-03  990        1010.0  ok
2026-03-04  1000       1000.0  ok
2026-03-05  1020       1000.0  ok
2026-03-06  480        1003.0  too low
2026-03-07  1980       833.0   too high
```

6 March is half as large as usual. 7 March is twice as large: perhaps a late file, perhaps a double load. The query does not say which. It says where to look. (A real check compares with the same weekday, because Sundays differ from Mondays.)

## Scenarios: the first hour

### 1. The nightly load failed at 06:40. The report is due at 08:00

"I check which reports depend on it and tell their owner now, not at 08:00. I read the first error and look at what changed since the last good run. If it is a temporary error and the task is safe to repeat, I rerun only that task. If I have no cause after about 20 minutes, I call the next level. Yesterday's data stays visible with a note. After the repair I compare counts and totals, then I confirm to the users."

**Listens for:** communication before repair, a time limit for yourself, proof. **Follow-up:** "At 07:50 it is still broken." Tell the owner the new time and offer yesterday's numbers.

### 2. A task ended with a network timeout. Do you retry?

"A timeout does not say whether the write happened. I look at the target first: is the partition there, is it complete? If the write is safe to repeat, I retry, with a limit and a growing pause. If not, I clean the partial result first."

**Listens for:** *unknown* is a third result next to success and failure. **Follow-up:** "How do you make it safe for next time?" Overwrite one partition, or merge by key.

### 3. The job is green. The report shows half of the sales

"Green means that the code ended without an error. I compare source and target for the same day, then go layer by layer until the count drops. Usual suspects: the file was not complete when we read it, a filter on a status with a new value, an inner join that loses rows, a time zone."

**Listens for:** halving the search space instead of reading all the code. **Follow-up:** "How do you detect it before the user?" A volume check like the one above, before publishing.

### 4. Sales are exactly double

"Exactly double suggests that the same data was loaded twice. I check for repeated keys and for two runs of the same date. If the keys are unique, a join multiplies: I count rows before and after each join. I repair that one date, then make the load replace instead of append."

**Listens for:** the difference between repeats in the table and repeats made by a join. **Follow-up:** "May you delete the repeats directly in production?" With approval, a backup, a count before and after, and in a transaction.

### 5. The source added a column and the load fails

"I keep the raw file. Then I look at the change: a new column can be ignored or added, a renamed or changed one is a talk with the source team. I repair the load, test an old and a new file, rerun the date and check who else reads the table."

**Listens for:** a new column is easy, a changed meaning is not. **Follow-up:** "What should have happened?" Ignore unknown columns with a warning, stop when a needed one is missing, and agree on notice before changes.

## Scenarios: judgement

### 6. The file has not arrived. Should the job wait, fail, or run without it?

"It depends on the reader. A report without one of twelve stores is misleading, so I would wait until an agreed time, then alert, and publish only with a visible note. I contact the owner of the file. I do not let the job finish green with zero rows."

**Listens for:** a rule agreed with the business. **Follow-up:** "The file comes at noon." Load that date again and run what depends on it.

### 7. Orders come up to three days late. How do you load them?

"I select by *arrival or change time*, not by order date, and I merge by key. Each run rebuilds the order dates that were touched. The overlap with the last run catches rows committed late. The team decides when a day is final."

**Listens for:** two different times. **Follow-up:** "How do you know that three days is enough?" Measure the delay, and alert when something comes later.

### 8. You must reload six months while the daily job runs

"I run it in small pieces, oldest or most needed first, with a limit on parallel runs so that the daily job keeps its resources. I test one day and compare. I write to a separate table or to partitions the daily job does not touch, then publish. I tell the readers which numbers will change."

**Listens for:** two writers on one table can conflict. **Follow-up:** "The code changed in these six months. Which version do you use?" Usually today's, but say so, because history will change.

### 9. The pipeline costs twice as much as last month

"I find which job, query or storage grew, from billing data and labels. Then I compare it with last month: data read, runs, retries, cluster size. Often it is one query without a partition filter, a cluster that never stops, or a job that now runs hourly. I fix that one thing and measure again."

**Listens for:** finding before tuning. **Follow-up:** "How do you stop the next surprise?" Budget alerts, limits per query, automatic stop, an owner label.

### 10. A release changed a number and finance is angry

"I compare the old and new version on the same input. If it is a mistake, I go back to the old version, rebuild the affected dates and add a test with this case. If the new number is right, I explain the difference with one example order. I do not argue about it without data."

**Listens for:** the new number may be correct. **Follow-up:** "What was missing in the process?" A comparison of old and new results before the release, and a message to finance.

## Scenarios: people and process

### 11. What is the difference between L1, L2 and L3? Give an example

"A load fails. L1 sees the alert, opens the ticket, follows the runbook and informs the users. L2 reads the logs, finds that the file has a new column, repairs and reruns. L3 changes the code so that a new column no longer breaks it. Every handover contains what was seen, what was tried and what is still open."

**Listens for:** honest placement of your own experience. **Follow-up:** "When do you call L2?" When the runbook does not fit, the time limit is over, or the impact grows.

### 12. Tell me about an incident you solved

Use one real case: the situation, *your* part, how you found the cause, the result, what changed afterwards. If you have never worked in support, use a project and say so: "In my streaming project I killed the process during a batch, and I will show you how I proved that nothing was lost."

**Listens for:** "I" and "we" used honestly, and something learned. **Follow-up:** they go into detail until you reach the limit of what you know. This is why an invented story fails.

### 13. A colleague fixed production by hand at night. In the morning the data is wrong

"First I repair the data. Then we find out what was changed, from the history of the table and the audit log. In the review I ask how the system allowed it, not who is guilty: why was the manual step needed, and why did nobody see it? The result is a tested runbook step or a script, with a second pair of eyes."

**Listens for:** no blame and a change in the system. **Follow-up:** "What is a root cause?" "Human error" is not one. Continue asking why until you reach something you can change.

## In production

Real tools have limits that good answers mention.

- **Airflow** retries a task and not your data. If the task inserts rows, a retry inserts them again.
- **AWS Glue job bookmarks** remember which input was processed. Rewinding them does not remove what was already written.
- **Azure Data Factory** keeps run history for 45 days. Send the logs to Azure Monitor to answer questions about last quarter.
- **BigQuery** keeps job metadata for 180 days in the `INFORMATION_SCHEMA.JOBS` views.

If you do not know the platform, say it: "I have not used Glue. In Airflow I would look at the task log and the last good run. I expect something similar here." Principles carry over, and invented menus do not.

## Common mistakes

- **"I would rerun it."** Symptom: the same failure, or double data. Fix: ask first what was written and whether a repeat is safe.
- **Silence towards users.** Symptom: they find the problem before you write. Fix: a short message with impact, next step and time of the next update.
- **Reading only the last log line.** Symptom: you chase "job aborted". Fix: find the first error.
- **Closing after the green run.** Symptom: the ticket opens again. Fix: compare with the source and name the check in the ticket.
- **Hero stories.** Symptom: details fall apart at the second question. Fix: smaller and true.

## Practice

```exercise
{"task":"Write the first message to the users for scenario 1. At most five lines. The load failed, the cause is not known, yesterday's data is visible, and the report is due at 08:00.","hint":"Impact, what still works, what you are doing, when you write again. No guesses about the cause.","solution":"Subject: Sales dashboard 6 March - data is late\nThe sales dashboard does not show 5 March yet. The nightly load failed at 06:40.\nYou can use the dashboard; it shows data up to 4 March and is marked as such.\nWe are looking for the cause. I cannot promise 08:00 at this moment.\nNext update: 07:30, from me (ticket INC-0001).","lang":"text"}
```

```exercise
{"task":"\"Customer support says that order 5512 is missing in the report.\" Write the steps you would take, with the check at each layer.","hint":"Follow one order from the source to the report. The first layer where it is missing holds the cause.","solution":"1. Source: does order 5512 exist, with which status, order time and last change?\n2. Raw layer: is it in a file or topic, and when did it arrive? If not: extraction (time window, filter, late commit).\n3. Quarantine or reject table: was it rejected, and why?\n4. Clean layer: is it there under the right key and date? Time zone can move it to another day.\n5. Report: which filter or join removes it? For example an inner join with a customer who is not loaded yet.\n6. How many other orders have the same problem? One order is a symptom, so count all of them.\n7. Repair the affected dates, compare totals, answer the support team, add a check.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"A write ended with a timeout. What do you know about the data?","options":["Nothing was written","Everything was written","It is not known until you look at the target"],"answer":2,"why":"Only the answer was lost. The write may have finished, stopped halfway or never started."},{"q":"The load failed 80 minutes before the deadline. What comes first?","options":["Rerun everything","Find out who is affected and inform them","Write the root cause analysis"],"answer":1,"why":"It sets the priority and gives people time to plan. The analysis comes after the repair."},{"q":"Revenue is exactly double, and `order_id` is unique in the table. Where do you look?","options":["At a join in the report","At two runs of the load","At the network"],"answer":0,"why":"Unique keys rule out a double load of that table. A join to a table with two rows per key multiplies the amounts."},{"q":"Which sentence is a useful root cause?","options":["The engineer was careless","The loader accepts a file while it is still being written, and no check compares the row count","The job failed"],"answer":1,"why":"It names something you can change. The other two describe blame and the symptom."},{"q":"You rewind a Glue job bookmark by one day and run the job. What must you check?","options":["Nothing, Glue cleans the target","Whether the target now has that day twice","The IAM password"],"answer":1,"why":"The bookmark only controls the input. The old output stays."}]
```

```cards
[{"q":"Six steps of an incident answer","a":"Impact, evidence, contain, repair, prove, prevent."},{"q":"First question before a rerun?","a":"What has already been written, and is it safe to run twice?"},{"q":"Exactly double: two causes","a":"The same data loaded twice, or a join that multiplies rows."},{"q":"How do you find where rows disappear?","a":"Compare counts layer by layer from the source, or follow one missing row."},{"q":"What belongs in a message to users?","a":"Impact, what still works, next step, time of the next update."},{"q":"Contents of a good handover","a":"What was seen, what was tried, what is open, who is informed."},{"q":"Why is \"human error\" not a root cause?","a":"You cannot fix it. Ask what in the system allowed the error and hid it."}]
```

## Sources

- [Google SRE book: managing incidents](https://sre.google/sre-book/managing-incidents/)
- [Google SRE book: blameless postmortems](https://sre.google/sre-book/postmortem-culture/)
- [Airflow: best practices for tasks that can be repeated](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
- [AWS Glue job bookmarks](https://docs.aws.amazon.com/glue/latest/dg/monitor-continuations.html)
- [Azure Data Factory: monitoring and retention](https://learn.microsoft.com/en-us/azure/data-factory/monitor-data-factory)
- [BigQuery: JOBS view](https://docs.cloud.google.com/bigquery/docs/information-schema-jobs)
