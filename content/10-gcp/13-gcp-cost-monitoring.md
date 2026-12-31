---
title: Cost, monitoring and operations
level: pro
minutes: 45
summary: See what your Google Cloud data platform costs, stop surprises early, and get alerts that mean something.
---

## The problem

On the 3rd of the month the bill is four times higher than usual. Somebody tested a query on Friday and scheduled it every five minutes "just to see". It read the full history each time, for eleven days. No alarm went off.

In the same week, the revenue table was two days old before a customer noticed. Every job was green. The job that should have filled it had simply never started.

Both are the same problem: nobody was told in time. This lesson sets up the view, the limits and the alarms.

## Where the money goes

Think about each service in one question: *what makes the number go up?*

| Service | You pay for | Typical surprise |
| --- | --- | --- |
| BigQuery, on-demand | Bytes read by queries | A dashboard that reads the full table |
| BigQuery, capacity | Slots over time | A minimum of slots that nobody needs at night |
| Cloud Storage | Stored data, operations, retrieval | Temporary files that are never deleted |
| Dataflow | Workers and data processed, over time | A streaming job that a test left running |
| Managed Spark, cluster | Machines while they exist | An idle cluster over the weekend |
| Managed Airflow (formerly Cloud Composer) | The environment, all day | One environment for each small team |
| Pub/Sub | Data sent and delivered, stored backlog | Many subscriptions on a large topic |
| Cloud Logging | Log data taken in | Debug logging in a job with many workers |
| Network | Data that leaves a region or the cloud | Bucket and compute in different places |

Two groups follow from this. Some costs rise **with use**: queries, storage, messages. Others run **with time**, even if nothing happens: streaming jobs, clusters, environments. Look at the second group first, because it is easy to find and to switch off.

```flow
{"title":"From usage to action","nodes":[
{"id":"use","label":"Jobs with labels","col":0,"row":0,"detail":"Each dataset, job and bucket has labels such as team and pipeline. Without them you see a total, but not a reason."},
{"id":"exp","label":"Billing export","col":1,"row":0,"detail":"Google writes the detailed cost to a BigQuery table, several times a day. The numbers arrive with a delay."},
{"id":"rep","label":"Cost by pipeline","col":2,"row":0,"detail":"One SQL query, sent to the owners each week."},
{"id":"bud","label":"Budget alert","col":2,"row":1,"detail":"Sends a message at 50, 90 and 100 percent. An ordinary budget does **not** stop anything."},
{"id":"lim","label":"Hard limits","col":0,"row":1,"detail":"Quotas and maximums that really stop: bytes per query, bytes per day, number of workers, slots."},
{"id":"act","label":"Owner acts","col":3,"row":0,"detail":"Each pipeline has one named team. An alert without an owner is noise."}
],"edges":[["use","exp"],["exp","rep"],["exp","bud"],["rep","act"],["bud","act"],["lim","use","stops"]]}
```

## Step 1: see the cost

Switch on the **Cloud Billing export to BigQuery** on the first day of a project. It is not filled for the full past, so you cannot make up for it later. Then ask which pipeline costs what:

```sql
SELECT
  IFNULL((SELECT value FROM UNNEST(labels) WHERE key = 'pipeline'), 'no label') AS pipeline,
  service.description AS service,
  ROUND(SUM(cost) + SUM(IFNULL(
    (SELECT SUM(c.amount) FROM UNNEST(credits) AS c), 0)), 2) AS net_cost,
  currency
FROM `shop-billing.export.gcp_billing_export_v1_XXXXXX_XXXXXX_XXXXXX`
WHERE usage_start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
GROUP BY pipeline, service, currency
ORDER BY net_cost DESC;
```

The labels are a list, so the query picks one with a small subquery. A join with `UNNEST(labels)` would repeat each cost once for each label, and the total would be too high. Credits are negative numbers, so we add them.

The first row is often "no label". Making it smaller is your first task.

For BigQuery itself you do not need to wait. `INFORMATION_SCHEMA.JOBS` shows the usage of the last minutes:

```sql
SELECT
  IFNULL((SELECT value FROM UNNEST(labels) WHERE key = 'pipeline'), user_email) AS who,
  COUNT(*) AS jobs,
  ROUND(SUM(total_bytes_billed) / POW(1024, 4), 2) AS tib_billed,
  ROUND(SUM(total_slot_ms) / 1000 / 3600, 1) AS slot_hours
FROM `region-us-central1`.INFORMATION_SCHEMA.JOBS
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
  AND job_type = 'QUERY'
  AND (statement_type != 'SCRIPT' OR statement_type IS NULL)
GROUP BY who
ORDER BY tib_billed DESC;
```

This query would have shown the Friday test on the same day.

## Step 2: limits that really stop

An alert tells you. A limit stops. You need both, and you must know which one you have.

| Limit | What it stops |
| --- | --- |
| `--maximum_bytes_billed` | One query, before it costs anything |
| Custom quota `QueryUsagePerUserPerDay` | One person's on-demand queries for the rest of the day |
| Custom quota `QueryUsagePerDay` | All on-demand queries of the project |
| Maximum size of a reservation | BigQuery slots |
| `--max_num_workers` (Dataflow), `maxExecutors` (Spark) | Growth of one job |
| `--delete-max-idle` | An idle Spark cluster |

> **Warning:** A project quota also stops your production jobs. Put people and pipelines in different projects, so that an analyst cannot use up the quota of the nightly run.

**Budgets.** An ordinary **alerts-only budget** never stops anything. It sends messages:

```bash
gcloud billing budgets create \
  --billing-account=000000-AAAAAA-111111 \
  --display-name="shop-dev monthly" \
  --budget-amount=200USD \
  --filter-projects=projects/shop-dev \
  --threshold-rule=percent=0.5 --threshold-rule=percent=0.9 \
  --threshold-rule=percent=1.0,basis=forecasted-spend \
  --notifications-rule-pubsub-topic=projects/shop-billing/topics/budgets
```

There is now also a **spend cap budget**. It pauses new usage at the limit, but only for one project and one supported service, such as Cloud Run. BigQuery and Dataflow were not on the list when this lesson was checked in December 2026. So for a data platform, the table above is still your real brake.

The budget messages go to Pub/Sub several times a day, also when nothing has changed, and they can repeat. The reader must therefore remember what it has already reported:

```python
import base64, json

seen = set()

def on_budget(message):
    n = json.loads(base64.b64decode(message["data"]))
    spent = n["costAmount"] / n["budgetAmount"]
    key = (n["budgetDisplayName"], n["costIntervalStart"], n.get("alertThresholdExceeded"))
    if key[2] is None or key in seen:
        return f"ignore at {spent:.0%}"
    seen.add(key)
    return f"notify owner: {n['budgetDisplayName']} passed {key[2]:.0%}, now {spent:.0%}"

def msg(cost, threshold=None):
    body = {"budgetDisplayName": "shop-dev", "costAmount": cost, "budgetAmount": 200,
            "costIntervalStart": "2026-12-01T08:00:00Z", "currencyCode": "USD"}
    if threshold: body["alertThresholdExceeded"] = threshold
    return {"data": base64.b64encode(json.dumps(body).encode())}

for m in [msg(40), msg(104, 0.5), msg(108, 0.5), msg(181, 0.9)]:
    print(on_budget(m))
```

```output
ignore at 20%
notify owner: shop-dev passed 50%, now 52%
ignore at 54%
notify owner: shop-dev passed 90%, now 90%
```

In a real function, keep `seen` in a table. Memory is lost when the function restarts.

## Step 3: alerts that mean something

Start from the promise to the reader, not from the machines. "The revenue table is complete by 07:00" is a promise. "CPU is at 80 percent" is not.

**Is the data fresh?** Run this at 07:00, and let the job fail if it is not:

```sql
ASSERT (
  SELECT COUNT(*) > 0
  FROM `shop-prod.mart.daily_revenue`
  WHERE day = DATE_SUB(CURRENT_DATE('UTC'), INTERVAL 1 DAY)
) AS 'daily_revenue has no row for yesterday';
```

Let something other than the pipeline run this check. A scheduler that is down cannot report that it is down.

**Is the stream keeping up?**

| Metric | Question |
| --- | --- |
| `subscription/oldest_unacked_message_age` (Pub/Sub) | How late is the reader? |
| `job/data_watermark_age` (Dataflow) | How old is the newest finished data? |
| `job/is_failed` (Dataflow) | Has the job stopped? |

**Did a certain error happen?** Turn log lines into a number, and set an alert on the number:

```bash
gcloud logging metrics create orders_rejected --project=shop-prod \
  --description="Order events refused by the parser" \
  --log-filter='resource.type="cloud_run_revision"
                AND resource.labels.service_name="check-file"
                AND textPayload:"rejected"'
```

```steps
{"title":"The first ten minutes of an alert","steps":[
{"title":"What is promised, and who waits?","text":"Is a report late, or is a number wrong? A wrong number is worse. Stop publishing first."},
{"title":"Is it still going on?","text":"Look at the freshness and the backlog. Is it growing, stable or already going down?"},
{"title":"What changed?","text":"Check deployments, schema changes and permissions of the last 24 hours. The audit logs show who changed what."},
{"title":"Bring it back","text":"Go back to the last good version, or run the day again. Look for the deeper cause later."},
{"title":"Tell people","text":"One message with what is wrong, since when, and when you will write again. Then keep that time."}
]}
```

## In production

**Every pipeline has a page.** Owner, promise, where it runs, how to run a day again, whom to tell. One page is enough. See [Incidents and root cause analysis](#/13-operations-governance/02-incident-rca).

**Every alert needs an action.** If the answer to an alert is "ignore it", delete the alert or change the limit. Too many alarms are as bad as none.

**Practise the repair.** Once each quarter, restore a table with time travel, and replay a day from raw files. A backup that nobody has restored is only a hope.

**Know your quotas.** Look at the use of important quotas each month. Ask for more *before* a launch; the answer can take days.

**Weekly half hour.** Read the top ten costs with the owners. Ask of each: is it used? Can it run less often? Can it read less?

> **Interview:** "The bill has doubled. What do you do?" First find *what* with the billing export, by service and then by label. Then *when* it began, and match it to a change. Stop the cause, add a limit so that it cannot return, and tell the owner.

## Common mistakes

- **Believing that a budget stops spending.** Symptom: the 100 percent email arrives, and the cost keeps rising. Fix: quotas and maximums.
- **Labels later.** Symptom: "no label" is the largest line. Fix: set labels in Terraform and in the job code, and refuse changes without them.
- **Alerts only on failure.** Symptom: a job that never started is silent. Fix: a freshness check on the final table.
- **Trusting today's cost.** Symptom: you call the problem solved, and the number rises the next day. Fix: billing data comes late. Use the job history for today.
- **Test streaming jobs left running.** Symptom: a steady cost each hour in development. Fix: list running jobs each evening, and stop what has no owner.

## Practice

```exercise
{"task":"Write a query that finds every query pattern that ran more than 50 times in the last 7 days, with the total TiB billed, so that you find a schedule like the one on that Friday. Use INFORMATION_SCHEMA.JOBS. The column query_info.query_hashes.normalized_literals is the same for queries that differ only in their constants.","hint":"Group by the hash and the user. ANY_VALUE gives one example of the text. HAVING filters after the grouping.","solution":"SELECT\n  query_info.query_hashes.normalized_literals AS query_hash,\n  user_email,\n  COUNT(*) AS runs,\n  ROUND(SUM(total_bytes_billed) / POW(1024, 4), 2) AS tib_billed,\n  ANY_VALUE(LEFT(query, 100)) AS example\nFROM `region-us-central1`.INFORMATION_SCHEMA.JOBS\nWHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)\n  AND job_type = 'QUERY'\n  AND (statement_type != 'SCRIPT' OR statement_type IS NULL)\nGROUP BY query_hash, user_email\nHAVING runs > 50\nORDER BY tib_billed DESC;","lang":"sql"}
```

```exercise
{"task":"Three alerts exist: (a) CPU of a Dataflow worker above 85%, (b) each single message in the dead-letter topic wakes somebody at night, (c) the nightly job failed. Improve each one.","hint":"What does the reader of the data feel? Which one can wait until the morning? Which case does (c) miss?","solution":"(a) Remove it. High CPU is normal for a busy worker. Alert on data freshness above the promised limit instead.\n(b) One message: a ticket for the morning. Wake somebody only if the number grows quickly, for example more than 1% of all events in 10 minutes.\n(c) Keep it, and add a freshness check at 07:00, because a job that never started does not fail.","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"An alerts-only budget of 200 reaches 100 percent. What happens?","options":["New queries are refused","The project is closed","Messages are sent, and usage continues","Only streaming jobs stop"],"answer":2,"why":"An alerts-only budget informs. A spend cap budget can pause some services, but BigQuery and Dataflow were not among them."},
{"q":"Which limit stops one expensive on-demand query before it costs anything?","options":["maximum_bytes_billed","A budget at 50 percent","A label","partition_expiration_days"],"answer":0,"why":"The query fails if the estimate is above the limit."},
{"q":"Why should you not join the billing export with UNNEST(labels) and then sum the cost?","options":["Labels are encrypted","The join removes credits","UNNEST is not allowed there","A row with three labels would be counted three times"],"answer":3,"why":"The join makes one row for each label. Pick the label with a subquery instead."},
{"q":"The nightly job never started. Which alert finds it?","options":["Alert on failed jobs","A freshness check on the final table","Alert on high CPU","A budget alert"],"answer":1,"why":"Nothing failed, so nothing reports a failure. Only the missing result shows it."},
{"q":"Which of these costs money even if no data arrives?","options":["A BigQuery on-demand project","A serverless Spark batch that has ended","A streaming Dataflow job","A Cloud Run function with no requests and no minimum instances"],"answer":2,"why":"A streaming job keeps workers running and is billed over time. The others do no work."}
]
```

```cards
[
{"q":"Alert or limit: what is the difference?","a":"An alert tells you. A limit stops the usage."},
{"q":"Where do you find the cost by pipeline?","a":"In the Cloud Billing export to BigQuery, grouped by a label."},
{"q":"Where do you find BigQuery usage of the last hour?","a":"In INFORMATION_SCHEMA.JOBS. Billing data comes later."},
{"q":"What is a spend cap budget?","a":"A budget that pauses new usage of one supported service in one project. BigQuery is not on the list."},
{"q":"Which costs should you check first?","a":"Those that run with time: streaming jobs, clusters and Airflow environments."},
{"q":"What makes a good alert?","a":"It is tied to a promise, has an owner, and asks for an action."},
{"q":"What does a freshness check find that a failure alert misses?","a":"A job that never started."}
]
```

## Sources

- [Export Cloud Billing data to BigQuery](https://docs.cloud.google.com/billing/docs/how-to/export-data-bigquery)
- [Create and manage budgets](https://docs.cloud.google.com/billing/docs/how-to/budgets)
- [Spend cap budgets](https://docs.cloud.google.com/billing/docs/how-to/budgets-spend-caps)
- [Create custom query quotas](https://docs.cloud.google.com/bigquery/docs/custom-quotas)
- [Log-based metrics](https://docs.cloud.google.com/logging/docs/logs-based-metrics)
- [Dataflow monitoring metrics](https://docs.cloud.google.com/dataflow/docs/guides/using-cloud-monitoring)
