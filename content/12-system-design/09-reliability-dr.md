---
title: Reliability, SLAs and disaster recovery
level: pro
minutes: 45
summary: Set reliability targets for data, calculate what they allow, and choose and test a recovery plan for accidents and disasters.
---

## The problem

On a Friday evening, an engineer runs a cleanup script with the wrong variable. It deletes the production `orders` table files. "No problem," says the manager, "we replicate to another region." The team looks there. The replica is perfect: the deletion was copied within minutes.

Everyone thought that they had a disaster plan. They had a copy, which is a different thing. Reliability means deciding in advance what may fail, for how long, how much data you may lose, and then proving that the plan works.

## The words, precisely

- **SLI** (indicator): something you measure. "Share of days when `gold.sales` was ready by 07:00."
- **SLO** (objective): your target for it. "99% of days in a quarter."
- **SLA** (agreement): a promise to a customer, with consequences if you miss it. Set your SLO stricter than your SLA.
- **Error budget**: what the SLO allows to go wrong. 99% of 90 days allows about one late day.
- **RTO** (recovery time objective): how long until it works again.
- **RPO** (recovery point objective): how much recent data may be lost, measured in time.

## Requirements and questions to ask

- What does one hour of delay cost? And one day? The answer sets the RTO.
- Can lost data be fetched again from the source? If yes, RPO is easier than it looks.
- Which events must we survive: a failed job, a failed zone, a failed region, a deleted table, a stolen administrator account?
- Which datasets matter? Not all do. Sort them into three classes.
- Must the data stay in one country? This limits where a copy may live.

| Class | Example | Ready SLO | RTO | RPO |
| --- | --- | --- | --- | --- |
| 1 | Regulatory report, payment ledger | 99.9% | 4 hours | 15 minutes |
| 2 | Daily sales for buyers | 99% | 24 hours | 24 hours |
| 3 | Experiments | none | 1 week | may be lost |

## Estimation: what the numbers allow

```python
from math import prod
for slo in (0.99, 0.995, 0.999, 0.9999):
    print(f"{slo:.2%}  {30*24*60*(1-slo):7.1f} min per 30 days  {365*(1-slo):5.2f} late days per year")
print(f"five steps in a row at 99.9%: {prod([0.999]*5):.3%}")
print(f"two independent copies at 99%: {1-(1-0.99)**2:.2%}")
print(f"restore 50 TB at 1 GB/s: {50e12/1e9/3600:.1f} hours")
```

```output
99.00%    432.0 min per 30 days   3.65 late days per year
99.50%    216.0 min per 30 days   1.83 late days per year
99.90%     43.2 min per 30 days   0.37 late days per year
99.99%      4.3 min per 30 days   0.04 late days per year
five steps in a row at 99.9%: 99.501%
two independent copies at 99%: 99.99%
restore 50 TB at 1 GB/s: 13.9 hours
```

Four lessons follow:

1. For a daily table, 99.9% means one late day in almost three years. Do not promise that without spare time and a second way to produce the result.
2. A chain is weaker than each link. Five good services in a row give 99.5%.
3. Two copies help only if they are **independent**. Two jobs that share a scheduler, a password or a bad release fail together.
4. Restoring 50 TB takes 14 hours at a good speed. If the RTO is 4 hours, a restore from backup cannot meet it. Arithmetic decides this, not opinion.

## Four strategies for a region failure

These names come from AWS, but the ideas are general. Cost and speed rise together.

```steps
{"title":"From cheapest to fastest","steps":[{"title":"Backup and restore","text":"Data copies exist in a second region. Infrastructure is created from code when needed. Recovery takes hours to a day. Right for most analytics platforms, because yesterday's report survives a delay."},{"title":"Pilot light","text":"Data is replicated all the time, and the basics such as network, catalog and roles already exist. Compute is off. It cannot serve anyone until you switch it on. Recovery takes from tens of minutes to hours."},{"title":"Warm standby","text":"A small but complete copy is running. It can serve users at once at reduced speed, and then grows. Costs money every day, and is constantly tested because it runs."},{"title":"Active-active","text":"Two regions work at the same time. Recovery is close to zero for a region failure. You must solve conflicting writes, and you still need backups, because errors are copied too."}]}
```

> **Warning:** Replication is not a backup. It copies mistakes and malicious deletions at full speed. You need versions or point-in-time copies that a normal administrator cannot delete.

## The architecture

```flow
{"title":"Class 1 data: protected against accidents and region loss","nodes":[{"id":"src","label":"Source systems","col":0,"row":0,"detail":"Keep changes for 7 days in the stream or log. So the last week can be loaded again after any problem. This makes the real data loss smaller than the replication delay."},{"id":"a","label":"Region A pipelines","col":1,"row":0,"detail":"Run over 3 zones. All tasks can be repeated safely, so a retry or a restart in another region gives the same result. Compute is created from Terraform."},{"id":"da","label":"Region A tables","col":2,"row":0,"detail":"Object storage with versioning and a table format with snapshots kept for 7 days. A wrong DELETE is undone with a table rollback in minutes, without touching any backup."},{"id":"db","label":"Region B copy","col":3,"row":0,"detail":"Asynchronous copy of the files, usually minutes behind. Measured, with an alert at 15 minutes, because that is the RPO. Beware: a table's metadata may arrive before its data files."},{"id":"b","label":"Region B pilot light","col":4,"row":0,"detail":"Network, roles, keys, catalog and enough quota already exist. Compute is off. A script starts it and points users to it. Practised every quarter."},{"id":"bk","label":"Locked backups","col":2,"row":1,"detail":"A daily copy in a **separate account**, with object lock for 35 days. Nobody can delete it early, not even an administrator of the main account. This is the answer to ransomware and stolen passwords."},{"id":"code","label":"Code and config","col":1,"row":1,"detail":"Git, copied outside the main region: SQL, DAGs, Terraform, table definitions, access rules. Data without its catalog and permissions is only a pile of files."}],"edges":[["src","a","ingest"],["a","da","write"],["da","db","async copy"],["db","b","used after failover"],["da","bk","daily"],["code","a","deploys"],["code","b","deploys"]]}
```

## Main choices

| Choice | Alternative | Why |
| --- | --- | --- |
| Table rollback for bad writes | Restore a backup | Minutes instead of hours. It only works while snapshots are kept |
| Pilot light for class 1 | Active-active | 4 hours is acceptable. The simpler system also fails less often |
| Backup only for class 2 and 3 | Same plan for all | Paying for fast recovery of experiments takes money from what matters |
| A person decides on failover | Automatic | A false alarm would cause a real outage and possible data loss. The steps are automatic; the decision is not |

## Failure cases to plan and practise

| Event | First tool | Trap |
| --- | --- | --- |
| Task fails | Automatic retry | Not repeatable, so data is doubled |
| Zone fails | Services over several zones | A single NAT gateway or one database in one zone |
| Wrong delete or update | Table rollback, object versions | Clean-up already removed the old files |
| Region fails | Region B script | Quota there is too small, or a key exists only in region A |
| Account stolen | Locked backup in another account | The backup is in the same account |
| Silent bad data for 3 weeks | Rebuild from raw | Raw kept only 14 days |

Look at the third row again. Running `VACUUM` in Delta or expiring snapshots in Iceberg removes old files and so shortens your time to undo. Delta keeps 7 days of removed files by default. BigQuery time travel covers 2 to 7 days, with 7 as the default. A mistake found on day 8 needs a real backup.

## The same design in each environment

| Need | AWS | Azure | Google Cloud | On-prem |
| --- | --- | --- | --- | --- |
| Copies across zones | S3 Standard | ZRS storage | Regional bucket | Racks or rooms in HDFS or MinIO |
| Copy to another region | S3 replication; with Replication Time Control, 99.9% within 15 minutes | GRS or GZRS; geo priority replication gives 15 minutes for block blobs | Dual-region bucket; turbo replication for a faster target | DistCp or MinIO replication to a second site |
| Undo a deletion | Versioning | Versioning, soft delete | Soft delete, versioning | Snapshots, trash |
| Cannot be deleted | S3 Object Lock | Immutable blob storage | Bucket Lock | Offline or write-once media |
| Region B compute | Terraform and quotas | Terraform and quotas | Terraform and quotas | Hardware that must already be there |

Read redundancy numbers with care. "Eleven nines" of durability is about hardware losing your object. It says nothing about your script deleting it.

## In production

**Test by doing.** Each quarter, restore one important table into an empty environment and measure the time. Once a year, run the full failover. Until measured, RTO is a wish. Record the real figure and compare it with the promise.

**Use the error budget.** If the quarter's budget is spent, stop risky releases and repair. If most of it is left, you may be going too slowly. This turns an argument between "faster" and "safer" into a number.

**Plan the way back.** After three days in region B, new data exists only there. Returning to A is a second migration. Many plans end before this step.

**Remember people.** The recovery document must be readable when the main region, the wiki and single sign-on are down. Keep a copy elsewhere, and keep emergency access that has been tested.

## Common mistakes

- **Calling replication a backup.** Symptom: the mistake exists in both places. Fix: versions plus a locked copy in another account.
- **The same target for all data.** Symptom: high costs, and still no focus. Fix: three classes with owners who agree.
- **A backup never restored.** Symptom: on the day, permissions or keys are missing. Fix: scheduled restore tests with measured time.
- **Counting only uptime.** Symptom: the cluster is 100% up and the table is two days old. Fix: measure freshness and correctness as well.
- **Forgetting dependencies.** Symptom: data is ready in region B, but secrets, catalog or DNS exist only in A. Fix: list each dependency during a practice.

## Practice

```exercise
{"task":"A class 1 table is 12 TB. Restore speed in a test was 400 MB/s. Rebuilding the summary tables takes 90 minutes, and starting infrastructure takes 40 minutes. The RTO is 4 hours. Does backup and restore meet it? If not, propose the smallest change.","hint":"Restore time first. Then ask what users really need in the first 4 hours.","solution":"Restore: 12,000,000 MB / 400 = 30,000 s = 8.3 hours. Add 40 + 90 minutes = about 10.5 hours. It misses 4 hours.\nSmallest change: keep the files replicated in region B, so nothing needs restoring (pilot light). Then 40 + 90 = 130 minutes, or 2 h 10 min.\nAnother option: restore the last 30 days first. If that is 1 TB, it takes 42 minutes; total under 3 hours. History follows later. Ask the users if this is acceptable.","lang":"text"}
```

```exercise
{"task":"Write one SLI, SLO and alert for a table that must be complete by 07:00. The SLI must include correctness, not only time.","hint":"Define a good day so that a program can decide it.","solution":"SLI: good days / all days. A day is good when gold.sales for yesterday was published before 07:00 AND all open stores are present AND revenue matches the till totals within 0.1%.\nSLO: 99% of days over 90 days. Budget: 0.9, so in practice one bad day.\nAlert 1 (before it is late): not published at 06:15, page the on-call engineer.\nAlert 2 (budget): one bad day in the last 90, so review planned releases this week.\nThe first alert comes early, because an alert at 07:00 only reports the failure.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"An engineer deletes a table by mistake. What fixes it fastest?","options":["Failover to the second region","Roll the table back to an earlier snapshot","Restore the yearly backup","Restart the cluster"],"answer":1,"why":"Snapshots still point to the old files, so rollback takes minutes. The second region has probably copied the deletion."},{"q":"What does RPO measure?","options":["How long recovery takes","How often backups are tested","How much recent data may be lost","How many regions are used"],"answer":2,"why":"RPO is the possible data loss, in time. The time until things work again is RTO. They are often mixed up."},{"q":"Five services in a row each reach 99.9%. What is the chain?","options":["About 99.5%","99.9%","99.99%","About 95%"],"answer":0,"why":"Multiply: 0.999 to the power of 5 is 99.501%. A chain is never better than its weakest link, and usually worse."},{"q":"What separates pilot light from warm standby?","options":["Pilot light has no data","Warm standby needs no backups","Pilot light uses two providers","Warm standby can serve users immediately, at lower capacity"],"answer":3,"why":"In both, data is copied. A pilot light must first be switched on, while a warm standby is already running small."},{"q":"Why put backups in a separate account?","options":["It is cheaper","A stolen or mistaken administrator of the main account cannot delete them","Restores are faster","Regions require it"],"answer":1,"why":"Separate credentials break the chain of one mistake. Restores can even be slightly harder, which is why you practise."},{"q":"Two copies of a job, each 99% reliable, use the same scheduler. Is the result 99.99%?","options":["Yes, that is the formula","Yes, if they run in two zones","No, because they are not independent","No, two copies never help"],"answer":2,"why":"The formula needs independent failures. When the scheduler is down, both are down."}]
```

```cards
[{"q":"SLI, SLO, SLA","a":"What you measure, your target, and your promise with consequences"},{"q":"RTO and RPO","a":"Time until it works again, and the amount of recent data that may be lost"},{"q":"What is an error budget?","a":"The amount of failure that the SLO allows"},{"q":"Minutes allowed in 30 days at 99.9%","a":"43.2"},{"q":"Four region strategies in order","a":"Backup and restore, pilot light, warm standby, active-active"},{"q":"Why is replication not a backup?","a":"It copies deletions and errors as well"},{"q":"What does durability not protect against?","a":"Your own deletion or overwriting"},{"q":"When is an RTO real?","a":"When you have measured it in a practice"}]
```

## Sources

- [AWS: disaster recovery options in the cloud](https://docs.aws.amazon.com/whitepapers/latest/disaster-recovery-workloads-on-aws/disaster-recovery-options-in-the-cloud.html)
- [Google SRE book: service level objectives](https://sre.google/sre-book/service-level-objectives/)
- [S3 Replication Time Control](https://docs.aws.amazon.com/AmazonS3/latest/userguide/replication-time-control.html)
- [Azure Storage redundancy](https://learn.microsoft.com/en-us/azure/storage/common/storage-redundancy)
- [Cloud Storage availability and durability](https://docs.cloud.google.com/storage/docs/availability-durability)
- [Google Cloud disaster recovery planning guide](https://docs.cloud.google.com/architecture/dr-scenarios-planning-guide)
