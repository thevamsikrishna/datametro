---
title: Cost, Azure Monitor and operations
level: pro
minutes: 40
summary: Find out what your data platform costs and why, watch it with Azure Monitor, and run it with clear alerts and routines.
---

## The problem

BrewBox's Azure bill doubled in one month. Nobody can say why. The invoice lists services, not teams or pipelines. After two days of searching, the cause is a cluster that a colleague left on after a test.

The same week, a storage limit slowed all loads for six hours. The team heard about it from the finance director.

Both are the same kind of problem: the platform was built, but nobody was **watching** it. This lesson covers the two things to watch, money and health, and the routines that keep them under control.

## What you pay for

Most Azure data services charge in one of four ways. Knowing which one tells you what waste looks like.

| You pay for | Examples | Typical waste |
| --- | --- | --- |
| Time that something is on | Dedicated SQL pools, clusters, Fabric capacities, throughput units | Idle hours |
| Work done | Data Factory activity runs, serverless SQL by data read | Tiny loops, reading every column |
| Data stored | ADLS, SQL storage, logs | Old copies, long log retention |
| Data moved | Traffic between regions or out of Azure | Services in different regions |

This table contains no prices, because they vary by region and change. Use the [pricing calculator](https://azure.microsoft.com/pricing/calculator/) for estimates.

The most valuable question is always: **what is on while nobody uses it?**

## Make cost visible: tags

A **tag** is a label on a resource, such as `project=sales`. The bill can be grouped by tag, so tags turn "Databricks" into "the sales pipeline in production".

```bash
az tag update \
  --resource-id "$(az storage account show -g rg-brewbox-prod -n stbrewboxprod --query id -o tsv)" \
  --operation merge \
  --tags project=sales env=prod owner=grp-data-engineers
```

Choose three to five tags and enforce them with **Azure Policy**, which can refuse a resource without them. Tags do not work backwards: costs show a tag only from the time it was added. Start on day one.

Shared services need more. One Databricks workspace runs jobs for many projects, so look inside it:

```sql
-- Databricks: which jobs used the most units in the last 30 days?
SELECT usage_metadata.job_id,
       billing_origin_product,
       ROUND(SUM(usage_quantity), 1) AS dbus
FROM   system.billing.usage
WHERE  usage_date >= current_date() - INTERVAL 30 DAYS
  AND  usage_metadata.job_id IS NOT NULL
GROUP BY ALL
ORDER BY dbus DESC
LIMIT 10;
```

Data Factory has a similar option: a factory setting that reports billing for each pipeline.

## Budgets warn, they do not stop

A **budget** in Cost Management sends a message when spending passes a share of an amount you set. It does **not** turn anything off.

```bash
az consumption budget create \
  --budget-name brewbox-monthly \
  --category cost \
  --amount 1000 \
  --time-grain monthly \
  --start-date 2027-01-01 --end-date 2027-12-31
```

The amount is only an example, in your billing currency. Add the email addresses and thresholds in the portal, for example 50%, 80% and 100%, and one alert on the **forecast**.

Cost data is late: up to a day for company agreements, and up to three days for pay-as-you-go. A budget therefore finds a slow leak, not a fire. For fast protection use hard limits: auto-stop on compute, a maximum number of nodes, and a daily cap on logs.

```steps
{"title":"Finding the cause of a higher bill","steps":[{"title":"Open Cost analysis","text":"Show daily cost for 60 days. Did it **jump** on one day, or grow slowly?"},{"title":"Group by service name","text":"One service nearly always explains most of the change."},{"title":"Group by resource, then by tag","text":"Now you know which resource and which team."},{"title":"Compare with changes","text":"Look at the activity log and the releases of that day. A jump has a cause: a new job, a larger size, a disabled auto-stop."},{"title":"Fix, then prevent","text":"Stop the waste. Then add the rule that would have caught it, such as a cluster policy with auto-termination."}]}
```

## Azure Monitor: one place for signals

**Azure Monitor** collects two kinds of data:

- **Metrics**: numbers over time, such as CPU or failed runs. Quick and cheap, with little detail.
- **Logs**: records with many fields, kept in a **Log Analytics workspace** and queried with KQL. Rich, and billed by the amount you send.

```flow
{"title":"From signal to action","nodes":[{"id":"adf","label":"Data Factory","col":0,"row":0,"detail":"Sends pipeline, activity and trigger runs."},{"id":"st","label":"Storage, SQL, vault","col":0,"row":1,"detail":"Send who read what, errors and throttling."},{"id":"dbx","label":"Databricks","col":0,"row":2,"detail":"Its own system tables hold job runs and usage. Audit logs can also go to Log Analytics."},{"id":"ds","label":"Diagnostic setting","col":1,"row":1,"detail":"One for each resource. It chooses which log categories go where. **Nothing is sent until you create it.**"},{"id":"law","label":"Log Analytics","col":2,"row":1,"detail":"Stores the logs in tables. KQL reads them."},{"id":"al","label":"Alert rule","col":3,"row":0,"detail":"Runs a query or checks a metric on a schedule."},{"id":"wb","label":"Workbook","col":3,"row":2,"detail":"A page with charts for the daily look."},{"id":"ag","label":"Action group","col":4,"row":0,"detail":"Who is told, and how: email, message, phone or a webhook."}],"edges":[["adf","ds",""],["st","ds",""],["dbx","ds","audit logs"],["ds","law","logs"],["law","al","query"],["law","wb","charts"],["al","ag","fires"]]}
```

A useful storage query. Status 403 means refused, and 503 means the account was too busy:

```kusto
StorageBlobLogs
| where TimeGenerated > ago(6h)
| where toint(StatusCode) in (403, 503)
| summarize requests = count() by StatusCode, StatusText, OperationName, bin(TimeGenerated, 15m)
| order by TimeGenerated desc
```

A steady line of 403 after a release means a missing role. A wave of 503 at 02:00 means too many jobs start at once.

## Logs cost money too

Logs can become one of the larger lines on a bill. Find out what fills the workspace:

```kusto
Usage
| where TimeGenerated > ago(30d) and IsBillable == true
| summarize GB = round(sum(Quantity) / 1000, 2) by DataType
| order by GB desc
```

`Quantity` is in megabytes. Then act:

- Do not send categories that nobody reads. Reading logs from a busy storage account are often the largest.
- Use the **Basic** plan for large tables that you seldom query, where the table supports it. Data Factory's tables do not.
- Set retention for each table. Keep audit logs long and debug logs short.
- Set a **daily cap** in development. In production, prefer an alert, because a cap also stops the logs you need during an incident.

## Alerts people trust

An alert should mean: "a person must do something now". Everything else belongs on a dashboard.

| Alert | Why it matters | Severity |
| --- | --- | --- |
| Daily revenue not ready by 05:30 | Finance is affected at 07:00 | High |
| Pipeline failed after all retries | Will not repair itself | High |
| Stream is more than 10 minutes behind | Hot machines are missed | High |
| SQL database above 85% storage | Days to act | Medium |
| Cost forecast above budget | Days to act | Medium |
| One activity retried and succeeded | Nothing to do | No alert |

Measure what the user feels, which is **freshness**, before what the machine feels, such as CPU. A promise like "revenue is ready by 07:00 on 99% of days" is called a service level objective. It tells the team what is worth waking up for.

## Operating rhythm

**Each day**: look at the workbook. Did all loads finish? Is anything slowly getting longer?

**Each week**: check the ten most expensive jobs and every alert that fired. Delete alerts nobody acted on.

**Each month**: compare cost with the forecast, look for unused resources, and read **Azure Updates** for retirement notices. Several services in this track have end dates.

**Each quarter**: practise a restore, review who has access, and retire tables that nobody reads.

After each serious incident, write a short review without blame: what happened, why the system allowed it, and what will change.

## In production

- **Automate the off switch.** Set auto-stop on every cluster, SQL warehouse and serverless database. Pause Fabric capacities and dedicated pools outside working hours where possible.
- **Commit only to what is steady.** Reservations and similar plans lower the rate in return for one or three years. Measure at least a month first, and make the design efficient before you commit.
- **Keep data and compute in one region.** Traffic between regions costs money and time.
- **Make it cheap by design.** Good file sizes, partition filters and incremental loads save more than any discount.
- **Advisor** lists unused and oversized resources for free. Check its ideas before applying them, because it does not know your month-end.

## Common mistakes

- **Expecting a budget to stop spending.** Symptom: the alert came, and the bill still grew. Fix: use auto-stop and size limits.
- **No diagnostic settings.** Symptom: after an incident there are no logs. Fix: create them in the same deployment as the resource.
- **Sending all logs.** Symptom: monitoring costs more than the pipeline. Fix: choose categories and check the `Usage` table each month.
- **Alerts on every error.** Symptom: people mute the channel and miss the real one. Fix: alert on results that users feel.
- **Tags as an afterthought.** Symptom: 40% of cost is "untagged". Fix: enforce tags with Azure Policy.

## Practice

```exercise
{"task":"Write a KQL query that lists the five Data Factory pipelines with the longest total running time in the last 7 days, in hours.","hint":"ADFPipelineRun has Start and End. Use datetime_diff in seconds and keep only finished runs.","solution":"ADFPipelineRun\n| where TimeGenerated > ago(7d)\n| where Status in (\"Succeeded\", \"Failed\")\n| extend hours = datetime_diff(\"second\", End, Start) / 3600.0\n| summarize total_hours = round(sum(hours), 2), runs = count() by PipelineName\n| top 5 by total_hours desc","lang":"kusto"}
```

```exercise
{"task":"The bill for a development Databricks workspace is as high as production. Name three likely causes and the first check for each.","hint":"Think of idle time, size and schedules.","solution":"1. All-purpose clusters without auto-termination. Check cluster settings and usage at night in system.billing.usage.\n2. Scheduled jobs that were copied to development and still run. List the jobs with active schedules.\n3. Production-size clusters for small test data. Compare node counts with the data size.\n\nPrevention: a cluster policy with a maximum size and forced auto-termination, and schedules paused in development by default.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"What does an Azure budget do when the limit is reached?","options":["Stops all resources","Sends an alert","Deletes the newest resource"],"answer":1,"why":"It only informs. To limit spending you need auto-stop, caps or automation."},{"q":"You add the tag `project=sales` today. What about last month's cost?","options":["It stays untagged","It is tagged within 24 hours","It is removed from the report"],"answer":0,"why":"Tags apply to cost data from the time they were added."},{"q":"Which alert is the most useful for finance?","options":["CPU above 70%","An activity was retried","Revenue table not updated by 05:30","A new file arrived"],"answer":2,"why":"It measures what the users feel, and it leaves time to act before 07:00."},{"q":"A new Key Vault has no logs in Log Analytics. Why?","options":["Key Vault has no logs","The KQL is too old","Logs appear after 30 days","No diagnostic setting was created"],"answer":3,"why":"Resource logs are not sent anywhere until a diagnostic setting says so."},{"q":"What is the first step after a sudden cost jump?","options":["Buy a reservation","See on which day and in which service it began","Delete old data"],"answer":1,"why":"A jump has a date and a place. Find them before you change anything."}]
```

```cards
[{"q":"Metrics versus logs","a":"Metrics are numbers over time. Logs are detailed records you query with KQL."},{"q":"Diagnostic setting","a":"The rule that sends a resource's logs and metrics to a destination."},{"q":"Action group","a":"The list of people and systems an alert notifies."},{"q":"Service level objective","a":"A measurable promise, such as ready by 07:00 on 99% of days."},{"q":"Usage table","a":"Shows how much each table adds to Log Analytics. Quantity is in megabytes."},{"q":"How late is cost data?","a":"About a day for company agreements, up to three days for pay-as-you-go."},{"q":"First question about cost","a":"What is on while nobody uses it?"}]
```

## Sources

- [Cost Management data and how fresh it is](https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/understand-cost-mgt-data)
- [Create and manage budgets](https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/tutorial-acm-create-budgets)
- [Azure Monitor Logs cost](https://learn.microsoft.com/en-us/azure/azure-monitor/logs/cost-logs)
- [Diagnostic settings](https://learn.microsoft.com/en-us/azure/azure-monitor/platform/diagnostic-settings)
- [Databricks billable usage system table](https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/billing)
- [Plan and manage Data Factory costs](https://learn.microsoft.com/en-us/azure/data-factory/plan-manage-costs)
