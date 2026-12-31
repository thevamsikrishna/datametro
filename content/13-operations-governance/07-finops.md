---
title: Controlling cost
level: pro
minutes: 40
summary: Find what drives a data platform's bill, assign it to teams, cut waste in the right order, and stop surprises before they grow.
---

## The problem

ShopKart's cloud bill doubled in five months. Finance asks why. The engineers open the bill and see: compute, storage, data transfer. Nobody can say which team, which pipeline or which decision caused the rise. So management orders "cut 20% everywhere". The risk team's fraud features become slower, and a forgotten test cluster keeps running.

In a data centre, a bad query was slow. In the cloud, a bad query is slow **and** billed. Every engineer spends money with each merge, usually without seeing it. *FinOps* is the practice of making this cost visible and giving the people who cause it the means to control it. The FinOps Foundation describes a repeating cycle: **Inform, Optimize, Operate**.

There are no prices here, because they change and differ by region. Learn what is counted, then use the official calculators and your own bill.

## What you pay for

| Driver | Counted as | What makes it grow | First question |
| --- | --- | --- | --- |
| Compute | Time x size, or units such as DBU, slot or RPU | Idle clusters, too frequent runs, poor plans | Is it working or waiting? |
| Scanned data | Bytes read per query, in on-demand models | No partition filter, `SELECT *` | Does it need to read all this? |
| Storage | GB per month, by class | Old versions, copies, no expiry | Does anybody read it? |
| Requests | Number of calls | Millions of small files | Why so many files? |
| Transfer | GB leaving a zone, a region or the cloud | Copies between regions, NAT gateways | Can the work move to the data? |
| Logs | GB received and kept | Debug level in production | Who reads this? |

For most data platforms compute is the largest part, so look there first. But check your own bill before you believe any general statement, including this one.

## Step 1: Inform

You cannot manage a bill that nobody owns. Every resource and job needs **tags** (called labels on Google Cloud): team, product, environment. Then cost can be grouped.

```python
import sqlite3
db = sqlite3.connect(":memory:")
db.executescript("""
CREATE TABLE usage (team TEXT, job TEXT, units REAL);
INSERT INTO usage VALUES ('sales','daily_sales',400),('sales','hourly_refresh',1440),
 ('risk','fraud_features',900),(NULL,'old_cluster',760),('growth','clickstream',1500);
""")
for r in db.execute("""SELECT COALESCE(team,'UNTAGGED') AS team, SUM(units) AS units,
  ROUND(100.0*SUM(units)/SUM(SUM(units)) OVER (),1) AS pct FROM usage GROUP BY 1 ORDER BY units DESC"""): print(r)
```

```output
('sales', 1840.0, 36.8)
('growth', 1500.0, 30.0)
('risk', 900.0, 18.0)
('UNTAGGED', 760.0, 15.2)
```

Two findings appear at once. 15% belongs to nobody: that is the forgotten cluster. And the sales team's `hourly_refresh` uses 1,440 units, more than three times its main job. Does anyone look at that table every hour? Management's "20% everywhere" would have missed both.

Next, calculate a **unit cost**: cost per order, per report, or per million events. A bill that doubles while orders triple is good news. The total alone cannot tell you that.

## Step 2: Optimize, in the right order

Start with changes that remove work. Buying the same waste at a discount comes last.

```steps
{"title":"From largest effect to finest tuning","steps":[{"title":"1. Stop what nobody uses","text":"Idle clusters, unread tables, reports not opened for 90 days, old test environments. No risk to performance, and it often saves most."},{"title":"2. Run less often","text":"Hourly to daily is 24 runs to 1. Ask who acts on the newer data."},{"title":"3. Read less","text":"Partition filters, only the needed columns, incremental loads, Parquet and not JSON, small summary tables for dashboards."},{"title":"4. Work better","text":"Fix skewed joins, compact small files, cache a result used ten times."},{"title":"5. Right size","text":"Look at real CPU and memory use. If a cluster is at 15%, halve it and measure again. Let it stop by itself when idle."},{"title":"6. Pay less per unit","text":"Spot capacity for work that can restart, commitments for the stable base load, cheaper storage classes for old data. Only after steps 1 to 5, or you commit to waste for a year."}]}
```

### Worked example: the hourly refresh

The job rebuilds 400 days of sales, 2 GB a day, every hour.

- Read now: 400 x 2 GB x 24 = 19,200 GB a day.
- Users open the dashboard at 08:00 and 14:00, so two runs are enough: 1,600 GB a day.
- Only the last 31 days can change: 31 x 2 GB x 2 = 124 GB a day.

From 19,200 to 124 GB is a factor of about 155, with the same report. No machine setting could reach this. Notice that both big steps came from **asking about the use**, and not from tuning.

## Step 3: Operate, so it stays low

```flow
{"title":"Cost control as part of daily work","nodes":[{"id":"pr","label":"Merge request","col":0,"row":0,"detail":"CI rejects resources without tags. For large SQL changes it shows the estimated bytes from a dry run, before and after. The cheapest moment to talk about cost is here."},{"id":"lim","label":"Hard limits","col":1,"row":0,"detail":"Per query: maximum bytes. Per cluster: automatic stop after 15 idle minutes and a maximum size. Per job: a maximum run time. Limits work while everybody sleeps."},{"id":"bill","label":"Detailed bill export","col":2,"row":0,"detail":"Daily cost data in your own warehouse, joined with tags and the job run log. The open FOCUS format helps to compare several clouds."},{"id":"al","label":"Budgets and anomalies","col":3,"row":0,"detail":"Alert at 50, 80 and 100% of the plan, and on unusual daily jumps for one team. Billing data is hours late, so an alert is not an emergency brake."},{"id":"own","label":"Team that owns it","col":4,"row":0,"detail":"The alert goes to the team that caused it, with job name and query, not to a central mailbox. They can judge whether it was worth it."},{"id":"rev","label":"Monthly review","col":2,"row":1,"detail":"30 minutes: five largest items, five largest rises, unit cost, untagged share, and what was stopped. One action per team, with a date."}],"edges":[["pr","lim","deploys"],["lim","bill","usage"],["bill","al","daily"],["al","own","notifies"],["bill","rev","report"],["own","pr","improves"]]}
```

### Alerts are not limits

A budget normally only **informs**. Azure documentation says clearly that resources are not stopped when a budget is exceeded, and that cost data usually arrives after 8 to 24 hours. AWS updates budget information up to three times a day. In 12 hours a runaway job can do a lot. So use both: alerts for slow growth and hard limits for accidents.

| Limit | AWS | Azure | Google Cloud | On-prem |
| --- | --- | --- | --- | --- |
| One query | Athena workgroup data limit, which cancels the query | Databricks SQL statement timeout | BigQuery maximum bytes billed | Trino resource group limits |
| One team, one day | Redshift or Athena usage limits | Fabric capacity size | BigQuery custom quota per project or user | YARN queue maximum |
| Idle compute | Automatic stop in EMR, serverless | Databricks automatic termination, Fabric pause | Scheduled deletion of clusters, serverless | Turn off nodes, or lend them |
| Budget | AWS Budgets, with optional actions | Cost Management budgets | Billing budgets, spend caps for supported services | Yearly capacity plan |
| Storage expiry | S3 lifecycle rules | Blob lifecycle policies | Object lifecycle rules | Quotas and clean-up jobs |

Details matter. In BigQuery, `LIMIT 10` does not reduce the bytes read from a table without clustering, because the scan happens first. Custom quotas there are approximate, so leave a margin. In Athena, a query that was cancelled by a limit is still charged for what it scanned.

## In production

**Hidden places to look.** Unfinished multipart uploads in S3 are invisible in normal listings but are stored and billed: add a lifecycle rule. Old table versions remain until you vacuum or expire them. Traffic from private networks to S3 through a NAT gateway is charged per GB, while a gateway endpoint for S3 has no additional charge. Logs without a retention time grow for ever.

**Storage classes have rules.** Colder classes are cheaper to hold but cost more to read, and may have a minimum storage time. Moving data that is read every day there makes the bill **higher**. Look at access before you move it.

**On-prem has cost as well.** Machines are paid in advance, so one more query seems free. But full clusters cause new purchases. Show teams their core-hours and TB, with the same reports as in the cloud.

**Do not save in the wrong place.** Three days of an engineer's work to save a tiny amount is a loss. Work out the yearly saving first. And never remove backups, checks or audit logs to reach a target without the owner of that risk agreeing.

**Spot capacity can disappear at any time.** Use it for Spark executors, not for the driver or a job with a hard deadline.

**Culture decides.** Show costs without blame. Celebrate a deleted cluster as you would celebrate a new feature.

## Common mistakes

- **Equal cuts for everybody.** Symptom: important jobs suffer while waste survives. Fix: cost by team and job, then target the largest waste.
- **Commitments before clean-up.** Symptom: a one-year commitment for clusters that you turn off next month. Fix: optimise first, then commit to the stable part.
- **Budget alerts as the only protection.** Symptom: the email arrives a day after the accident. Fix: limits per query, idle stop and maximum run time.
- **Looking only at the total.** Symptom: panic over growth that comes from more customers. Fix: track the cost per order or per million events.
- **No expiry for anything.** Symptom: storage rises each month although the business does not. Fix: retention for raw data, versions, logs and temporary files from day one.

## Practice

```exercise
{"task":"A dashboard has 30 tiles. Each scans the full 500 GB events table, partitioned by day, with 365 days. It refreshes every 15 minutes, 24 hours a day. People look at the last 7 days during a 10-hour working day. Calculate the TB read per day now, and after two changes that you choose.","hint":"96 refreshes a day. 7 of 365 days. 40 refreshes in 10 hours.","solution":"Now: 30 x 500 GB x 96 = 1,440,000 GB = 1,440 TB a day.\nChange 1, filter 7 days: 500 x 7 / 365 = 9.6 GB per tile. 30 x 9.6 x 96 = 27,616 GB = 27.6 TB.\nChange 2, refresh only in the 10 working hours: 40 refreshes. 30 x 9.6 x 40 = 11,507 GB = 11.5 TB.\nThat is about 125 times less.\nNext: one small summary table built hourly, which all 30 tiles read. Then the scan is 10 x 9.6 = 96 GB a day plus very small reads.","lang":"text"}
```

```exercise
{"task":"Write a BigQuery query that lists the 10 users with the most billed bytes in the last 7 days in the EU region, in TiB, using INFORMATION_SCHEMA. Then say what you would ask them.","hint":"The view is region-eu.INFORMATION_SCHEMA.JOBS_BY_PROJECT, with total_bytes_billed and creation_time.","solution":"SELECT user_email,\n       COUNT(*) AS queries,\n       ROUND(SUM(total_bytes_billed) / POW(1024, 4), 2) AS tib_billed\nFROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT\nWHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)\n  AND job_type = 'QUERY'\n  AND statement_type != 'SCRIPT'\nGROUP BY user_email\nORDER BY tib_billed DESC\nLIMIT 10;\n-- Leaving out SCRIPT avoids counting a script and its child jobs twice.\n-- Ask: What decision needs this? How often? Would a summary table do?\n-- A service account at the top is usually a scheduled job or a dashboard: find its owner by label.","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"What should you usually do first to reduce cost?","options":["Buy a one-year commitment","Stop what nobody uses","Rewrite all SQL","Move everything to cold storage"],"answer":1,"why":"It removes work completely and has no effect on users. A commitment first would lock in the waste."},{"q":"The bill doubled while orders tripled. What do you conclude?","options":["Cost is out of control","Storage must be deleted","Nothing can be said","The cost per order went down"],"answer":3,"why":"Two divided by three is about 0.67, so each order costs a third less. The total alone would cause a false alarm."},{"q":"Why is a budget alert not enough against a runaway job?","options":["Cost data arrives hours later, and a budget normally stops nothing","Alerts are not allowed at night","It only covers storage","Budgets are only for finance"],"answer":0,"why":"Alerts are for trends. Limits per query, maximum run time and idle stop act at once."},{"q":"SELECT * FROM events LIMIT 10 on an unclustered BigQuery table with on-demand billing. What is billed?","options":["10 rows","Nothing","The full scan of the selected columns, here all of them","One partition"],"answer":2,"why":"LIMIT is applied after reading. Use the table preview, select fewer columns, or filter on the partition."},{"q":"A cluster has an average CPU use of 15%. What is the best next step?","options":["Double it for safety","Reduce the size, measure again, and stop it when idle","Move it to another region","Ignore it, clusters are cheap"],"answer":1,"why":"Low use means that you pay for waiting. Reduce in steps, and check run time and memory each time."},{"q":"Data is read every day. What happens if you move it to an archive class?","options":["It becomes cheaper in every case","Queries get faster","Nothing","Reading charges and delays can make it more expensive"],"answer":3,"why":"Cold classes lower the price of holding and raise the price of reading. They suit data that is rarely read."}]
```

```cards
[{"q":"Three phases of FinOps","a":"Inform, Optimize, Operate"},{"q":"Six cost drivers of a data platform","a":"Compute, scanned data, storage, requests, transfer, logs"},{"q":"What is unit cost?","a":"Cost per business unit, such as per order or per million events"},{"q":"Order of optimisation","a":"Stop unused things, run less often, read less, work better, right size, then pay less per unit"},{"q":"Alert or limit: what is the difference?","a":"An alert informs, often hours later; a limit stops the work immediately"},{"q":"Why tag every resource?","a":"Without tags, cost cannot be assigned to a team that can act"},{"q":"What is spot capacity good for?","a":"Work that can be restarted, such as Spark executors"},{"q":"What is FOCUS?","a":"An open specification for billing data that makes different providers comparable"}]
```

## Sources

- [FinOps Foundation: phases](https://www.finops.org/framework/phases/)
- [BigQuery: estimate and control costs](https://docs.cloud.google.com/bigquery/docs/best-practices-costs)
- [Athena workgroup data usage limits](https://docs.aws.amazon.com/athena/latest/ug/workgroups-setting-control-limits-cloudwatch.html)
- [Azure Cost Management budgets](https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/tutorial-acm-create-budgets)
- [Google Cloud budgets and spend caps](https://docs.cloud.google.com/billing/docs/how-to/budgets)
- [AWS Budgets](https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-managing-costs.html)
