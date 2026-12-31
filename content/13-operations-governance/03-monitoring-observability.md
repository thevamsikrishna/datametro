---
title: Monitoring and data observability
level: intermediate
minutes: 35
summary: Monitor data as well as jobs, set alerts that people trust, and find where a number went wrong.
---

## The problem

All 214 jobs were green last night. In the morning, the finance chief asks why yesterday has no sales in Pune. The Pune shop had sent an empty file. The job read zero rows, wrote zero rows, and reported success. That is correct behaviour for a program, and useless for finance.

Traditional monitoring watches **machines and jobs**: is it running, how much memory does it use? Data teams also need to watch the **data**: has it arrived, is it complete, does it look normal? Both together, with enough detail to explain a surprise, are called **data observability**.

## Five things to watch in data

| Signal | Question | Example check |
| --- | --- | --- |
| Freshness | How old is the newest row? | `max(loaded_at)` is less than 90 minutes old |
| Volume | Is the row count normal? | Within the usual range for this weekday |
| Schema | Did columns or types change? | Compare with the registered schema |
| Quality | Do the values make sense? | NULL share, allowed values, unique keys |
| Lineage | What does it come from, and who uses it? | Used to find causes and to warn users |

Freshness is the best first check. It is cheap, works on every table, and catches many different failures: a job that did not start, a stuck stream, an expired password.

## Worked example: two checks that find most problems

A fixed limit such as "at least 1,000 rows" becomes wrong when the business grows. Compare with recent history instead. The **median** (the middle value) and the **median absolute deviation** (the typical distance from it) are not disturbed by one strange day, unlike the average.

```python
import statistics as st
history = [10120, 9980, 10340, 10055, 9890, 10210, 10150]   # rows on the last 7 same weekdays
def check(rows_today, minutes_since_load, max_age=90, k=4):
    med = st.median(history)
    mad = st.median(abs(x - med) for x in history)          # robust spread: one bad day does not move it
    low, high = med - k * 1.4826 * mad, med + k * 1.4826 * mad
    problems = []
    if minutes_since_load > max_age: problems.append(f"stale: {minutes_since_load} min > {max_age}")
    if not low <= rows_today <= high: problems.append(f"volume: {rows_today} outside {low:.0f}..{high:.0f}")
    return problems or ["ok"]
print(check(10090, 35)); print(check(5210, 35)); print(check(10090, 240))
```

```output
['ok']
['volume: 5210 outside 9586..10654']
['stale: 240 min > 90']
```

The factor 1.4826 makes this spread comparable to a standard deviation for normally distributed data. `k` is your knob: a larger value means fewer alerts and more missed problems.

Would this have found Pune? Not if Pune is 1% of all rows. The total stays in range. So for important tables, check volume **per shop** or compare with a list of expected shops. Many real failures hide inside a healthy total.

## Where the signals come from

```flow
{"title":"Observability for the sales pipeline","nodes":[{"id":"job","label":"Jobs","col":0,"row":0,"detail":"Each run writes one row to `ops.run_log`: job, run id, data date, rows read, rows written, rows rejected, start, end, code version. Ten lines of shared code. This table answers most questions later."},{"id":"tab","label":"Tables","col":0,"row":1,"detail":"A scheduled query collects freshness, row count and NULL share for each important table. Use table metadata where possible: it is cheaper than scanning."},{"id":"inf","label":"Platform metrics","col":0,"row":2,"detail":"CPU, memory, queue length, consumer lag, failed logins. Mostly provided by the cloud. Good for explaining a problem, less good for noticing one."},{"id":"met","label":"Metric and log store","col":1,"row":1,"detail":"Keeps history, so 'normal' can be calculated. Logs are structured JSON with `run_id`, so you can move from an alert to the exact run in one search."},{"id":"rule","label":"Alert rules","col":2,"row":1,"detail":"In Git, reviewed like code. Each has a severity, an owner and a runbook link. An alert that cannot name an action is moved to a dashboard."},{"id":"page","label":"Page someone","col":3,"row":0,"detail":"Only if users are hurt or will be soon, and a person can do something now. For example: gold sales not published at 06:15, due 07:00."},{"id":"tick","label":"Ticket","col":3,"row":1,"detail":"Must be handled this week, not tonight: rejected rows rose from 0.1% to 0.4%, or storage grows faster than planned."},{"id":"dash","label":"Status page","col":3,"row":2,"detail":"Shows for each data product: fresh, late, or wrong, since when, and who is working on it. Users look here before they write to you."}],"edges":[["job","met","run log"],["tab","met","checks"],["inf","met","metrics"],["met","rule","evaluate"],["rule","page","urgent"],["rule","tick","can wait"],["rule","dash","state"]]}
```

## Alerts that people trust

A team that receives 200 alerts a day reads none. This is *alert fatigue*, and it is more dangerous than missing alerts, because everyone believes that monitoring exists. Rules that help:

- **Alert on effects first.** "Sales table is late" matters. "CPU at 92%" may be a healthy, busy cluster.
- **Alert before the deadline.** If the report is due at 07:00 and a rerun takes 40 minutes, the alert belongs at about 06:00.
- **One cause, one alert.** If the source is down, 30 tables are late. Group them, or alert on the first one.
- **Every alert has an action.** If the answer is always "ignore it", delete the alert.
- **Watch the watcher.** If the monitoring job itself dies, everything looks quiet. Send a regular "I am alive" signal to a separate service that complains when it is missing.

A late job that never **started** sends no failure message. So "failed" alerts are not enough. You need a deadline check. In Airflow, the old SLA feature was removed in version 3.0, and Deadline Alerts came in 3.1.

## Investigating a wrong number

When someone says "this number is wrong", walk backwards. Compare the same total in each layer until two layers disagree.

```steps
{"title":"Finding the layer that broke","steps":[{"title":"Make the question exact","text":"Which report, which day, which filter, expected value and its source? 'Sales are wrong' becomes 'Pune, 11 March, shows 0, the till says 412,300'."},{"title":"Check the report","text":"Run its query directly on the gold table. If gold is right, the problem is a filter, a cache or a time zone in the BI tool."},{"title":"Compare layer by layer","text":"Count and sum for Pune and that day in gold, silver, bronze and the raw file.","code":"gold 0   silver 0   bronze 0   raw file: 0 bytes"},{"title":"Look at the first bad layer","text":"The raw file is empty, so our code is innocent. The run log shows `rows_read = 0` for shop 17."},{"title":"Ask since when, and who else","text":"Query the run log for other zero-row files. Use lineage to list what must be rebuilt after the new file arrives."}]}
```

With a run log, this takes ten minutes. Without it, an afternoon.

## The tools in each environment

| Need | AWS | Azure | Google Cloud | On-prem and open source |
| --- | --- | --- | --- | --- |
| Metrics and alerts | CloudWatch | Azure Monitor | Cloud Monitoring | Prometheus, Grafana |
| Logs | CloudWatch Logs | Log Analytics | Cloud Logging | Loki, Elastic stack |
| Data checks | Glue Data Quality | Databricks data quality monitoring | Knowledge Catalog data quality scans | Great Expectations, Soda, dbt tests |
| Table facts | Iceberg metadata tables, system tables | Unity Catalog system tables | BigQuery `INFORMATION_SCHEMA` | Iceberg metadata tables, Hive metastore |
| Lineage events | OpenLineage | OpenLineage, Unity Catalog | Data lineage API | OpenLineage with Marquez |

## In production

Start small. Choose your ten most important tables, and for each write an owner, a deadline, a freshness check and a volume check. This gives more value than a tool that watches 5,000 tables whose alerts nobody owns.

Think about the calendar. Sundays, holidays and sale days are different. Compare with the same weekday, and keep a list of known special days. Otherwise each holiday teaches the team to ignore alerts.

Monitoring costs money too. Logs at debug level from a large Spark job can cost more to store than the job costs to run. Set a retention time, and sample the noisy ones.

Measure the monitoring itself. Two numbers are enough: the share of problems found by you before users, and the share of pages that needed action. If the first is low, add checks. If the second is low, remove alerts.

## Common mistakes

- **Green means good.** Symptom: success with zero rows. Fix: check the data after each important load.
- **Fixed limits on growing data.** Symptom: alerts that are always on or never fire. Fix: compare with recent history for the same weekday.
- **Only total volume.** Symptom: one shop is missing for a week. Fix: check by shop, country or source.
- **No alert for jobs that never start.** Symptom: silence on the day the scheduler died. Fix: deadline checks and an alive signal.
- **Everything is urgent.** Symptom: people mute the channel. Fix: page only for user harm that needs action now.

## Practice

```exercise
{"task":"Write one SQL query that returns every active shop with its last load time and the rows loaded for yesterday, and marks each as 'missing', 'low' or 'ok'. Tables: shops(shop_id, active), sales(shop_id, sale_date, loaded_at), usual_rows(shop_id, median_rows). Yesterday is 2026-03-11.","hint":"Start from shops with LEFT JOIN, so that a shop with no rows still appears.","solution":"SELECT s.shop_id,\n       MAX(x.loaded_at) AS last_load,\n       COUNT(x.shop_id) AS rows_loaded,\n       CASE WHEN COUNT(x.shop_id) = 0 THEN 'missing'\n            WHEN COUNT(x.shop_id) < 0.5 * MAX(u.median_rows) THEN 'low'\n            ELSE 'ok' END AS state\nFROM shops s\nLEFT JOIN sales x ON x.shop_id = s.shop_id AND x.sale_date = DATE '2026-03-11'\nLEFT JOIN usual_rows u ON u.shop_id = s.shop_id\nWHERE s.active = 1\nGROUP BY s.shop_id;\n-- The date condition is in ON. In WHERE it would remove the shops with no sales, the very ones you look for.","lang":"sql"}
```

```exercise
{"task":"Sort these alerts into page, ticket or delete, and explain: (a) CPU above 90% for 5 minutes on a batch cluster, (b) gold table not published 45 minutes before its deadline, (c) rejected rows rose from 0.1% to 0.6%, (d) a task succeeded on its second attempt, (e) no alive signal from the monitoring job for 20 minutes.","hint":"Who is hurt, how soon, and can a person act now?","solution":"(a) Delete, keep it on a dashboard. A batch cluster should be busy.\n(b) Page. Users will be hurt soon, and there is still time to act.\n(c) Ticket. Look today or tomorrow. Page only above a level that makes reports wrong.\n(d) Delete, but count retries per week. A rising number becomes a ticket.\n(e) Page at times when deadlines are near, because you are blind. Otherwise a ticket.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"A job succeeds but loads zero rows from one shop. Which check finds it?","options":["Job status","CPU usage","Row count per shop compared with what is expected","Total row count"],"answer":2,"why":"The job did what it was told. The total hides a small shop, so the check must be per shop."},{"q":"Why use the median and not the average for normal volume?","options":["One strange day hardly changes it","It is always higher","It needs no history","It is required by SQL"],"answer":0,"why":"A single day with 10 times the volume would move the average and hide later problems. The median stays in place."},{"q":"The scheduler server is down, so nothing runs. Which alert fires?","options":["Task failure","Deadline check in a separate system","Rejected rows","Schema change"],"answer":1,"why":"Nothing failed, because nothing started. Only a check that expects something by a certain time will notice, and it must not depend on the same scheduler."},{"q":"A report is due at 07:00 and a rerun takes 40 minutes. When should the alert fire?","options":["07:00","07:40","06:50","About 06:00"],"answer":3,"why":"There must be time to notice, understand and rerun. An alert at 06:50 is already too late to meet 07:00."},{"q":"Gold shows 0 for Pune, and so do silver and bronze. The raw file has 0 bytes. Where is the cause?","options":["In the BI tool","In the source or the transfer","In the silver logic","In the gold model"],"answer":1,"why":"The first wrong layer going back is the raw file. All later layers faithfully copied it."},{"q":"Which alert should you remove?","options":["One that is always answered with 'ignore'","One that fires twice a year","One that pages at night","One without a graph"],"answer":0,"why":"It trains people to ignore alerts. A rare alert can be very valuable if it needs action."}]
```

```cards
[{"q":"Five signals of data observability","a":"Freshness, volume, schema, quality, lineage"},{"q":"Why is freshness a good first check?","a":"It is cheap, works on every table and catches many kinds of failure"},{"q":"What is alert fatigue?","a":"So many alerts that people stop reading them"},{"q":"When should an alert wake someone?","a":"When users are or will soon be hurt and a person can act now"},{"q":"What belongs in a run log?","a":"Job, run id, data date, rows read, written and rejected, times, code version"},{"q":"How do you find where a number broke?","a":"Compare the same total backwards through the layers until two disagree"},{"q":"How do you notice that monitoring itself is dead?","a":"A regular alive signal checked by a separate service"}]
```

## Sources

- [Airflow: migrating from SLA to Deadline Alerts](https://airflow.apache.org/docs/apache-airflow/3.1.0/howto/sla-to-deadlines.html)
- [Airflow Deadline Alerts](https://airflow.apache.org/docs/apache-airflow/stable/howto/deadline-alerts.html)
- [Google SRE book: monitoring distributed systems](https://sre.google/sre-book/monitoring-distributed-systems/)
- [OpenLineage documentation](https://openlineage.io/docs/)
- [BigQuery JOBS view](https://docs.cloud.google.com/bigquery/docs/information-schema-jobs)
