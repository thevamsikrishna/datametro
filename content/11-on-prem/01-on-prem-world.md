---
title: The on-premises data world
level: beginner
minutes: 30
summary: Explain how a company data center runs data systems, what the team must operate itself, and what to find out before changing or moving a pipeline.
---

## The problem

You join a retailer as a data engineer. On your first morning, finance says the sales report is empty. The report comes from a job called `NIGHTLY_LOAD_7`. Nobody knows where it runs. After an hour you learn this:

- The job is a script on a server called `etl02`, in a room behind the head office.
- The server's disk filled up at 02:40, so the script stopped halfway.
- A new disk was ordered three weeks ago. It has not arrived.

In the cloud you would make the disk larger in a few minutes. Here the company owns the machines, so the company has to buy, install and repair them. This is an **on-premises** environment, or **on-prem** for short: systems that run on hardware the organisation runs itself, in its own building or in rented space.

On-prem does not mean old. Organisations keep data on site because of law, contracts, very low delay, or hardware they have already paid for. As a data engineer you will often meet at least one on-prem system in the path, even in a company that calls itself "cloud first".

## What is in the room

A **data center** is a place with servers, network equipment, power, cooling and locked doors. In this table, each layer needs the ones above it to work.

| Layer | In plain words | What fails |
|---|---|---|
| Facility | Power, cooling, doors, fire protection | Power cut, cooling failure |
| Rack | A metal cabinet with many servers and a network switch | One switch fails, the whole rack disappears |
| Server | A computer that does work for other computers | Disk, memory, power supply |
| Storage | Disks inside the server, or shared storage on the network | Full disk, failed controller |
| Virtual machine | A software computer. One physical server runs several | A noisy neighbour takes the CPU |
| Operating system | Linux or Windows Server | Missing patch, expired certificate |
| Data software | Oracle, SQL Server, Hadoop, an ETL tool | Bad query, full log, lost password |

Two kinds of shared storage have names you will hear. A **SAN** (storage area network) gives a server something that looks like a local disk. Databases often sit on one. A **NAS** (network attached storage) gives many machines a shared folder. Files from other teams often arrive there.

> **Tip:** Ask early which systems share the same storage. Two "separate" databases on one storage box can slow down, and fail, together.

## Follow one order

```flow
{"title":"A nightly reporting flow on-prem","nodes":[{"id":"app","label":"Shop tills","col":0,"row":0,"detail":"Write each sale as it happens. If the database is slow, customers wait at the till, so this system has priority over every report."},{"id":"db","label":"Orders database","col":1,"row":0,"detail":"An **OLTP** database: many small reads and writes. Often Oracle or SQL Server on a SAN. Owned by the database administrators (DBAs), who decide when you may read from it."},{"id":"share","label":"File share (NAS)","col":1,"row":1,"detail":"Suppliers drop product files here. Typical trouble: a file that is still being written when your job reads it."},{"id":"etl","label":"ETL server etl02","col":2,"row":0,"detail":"Runs the scheduled job at 02:00. One machine, so one full disk stops every job on it."},{"id":"dwh","label":"Reporting database","col":3,"row":0,"detail":"An **OLAP** database: few large queries. A separate copy, so analysts cannot slow down the tills."},{"id":"bi","label":"Reports","col":4,"row":0,"detail":"Finance opens them at 08:00. That time is the real deadline, not the time the job starts."},{"id":"bak","label":"Backup, other site","col":3,"row":1,"detail":"A separate copy in another building. It only counts if somebody has restored from it."}],"edges":[["app","db","each sale"],["db","etl","read at 02:00"],["share","etl","product file"],["etl","dwh","clean and load"],["dwh","bi","queries"],["dwh","bak","nightly"]]}
```

The names you know from other lessons are all here: extract, transform, load, OLTP and OLAP. See [OLTP and OLAP](#/04-modeling-warehousing/01-oltp-vs-olap). What is different is who keeps it running.

## Who does the work

In the cloud the provider runs the building and hardware. With managed services it also runs much of the software. On-prem, every row below belongs to somebody in your company, or to a partner your company pays.

| Task | On-prem | Cloud virtual machine | Managed cloud service |
|---|---|---|---|
| Buy and replace hardware | You | Provider | Provider |
| Patch the operating system | You | You | Provider |
| Upgrade the data software | You | You | Mostly provider |
| Take and test backups | You | You | Shared: you set the rules and test |
| Decide who may see data | You | You | You |
| Make sure the numbers are right | You | You | You |

The last two rows never move. Remember that when someone says the cloud will "take care of" security or quality.

In a large company "you" is several teams: DBAs, network, Windows or Linux admins, storage, security. A change that takes a few lines of configuration in the cloud can need three tickets here. Good on-prem engineers know those people by name.

## Capacity: the big difference

Cloud capacity can be rented by the hour. On-prem capacity is bought for years. So you must guess the future, and you pay for the peak all the time.

Here is a small planning script for the reporting database. It asks one question: when must we order disks?

```python
used_tb = 14.0           # today
size_tb = 20.0           # installed, after disk protection
growth_per_month = 0.03  # 3% a month, measured from last year
limit = 0.80             # do not run fuller than 80%
lead_time_months = 3     # approval, delivery, installation

month = 0
while used_tb < size_tb * limit:
    month += 1
    used_tb *= 1 + growth_per_month

print(f"80% full in month {month} at {used_tb:.1f} TB")
print(f"place the order by month {month - lead_time_months}")
```

```output
80% full in month 5 at 16.2 TB
place the order by month 2
```

The disk is only 70% full today, and there are two months left to act. The growth rate, limit and lead time are examples. Measure your own.

Why stop at 80%? Databases and jobs need free space to sort, to rebuild indexes and to survive one bad night.

## Copies are not backups

Three words are mixed up all the time:

- **RAID** spreads data over several disks in one server so that a broken disk does not lose data. (RAID 0 is the exception: it is only for speed.)
- **Replication** keeps a second running copy, often on another server.
- **Backup** is a separate copy from an earlier time that you can go back to.

If somebody runs `DELETE FROM orders` without a `WHERE`, RAID deletes the rows on every disk, and replication normally repeats the delete on the second server. The backup still has the rows.

```steps
{"title":"The night the script stopped halfway","steps":[{"title":"02:00 - cron starts the job","text":"A scheduler starts work at a time. It does not check that the source is ready or that the last run ended well."},{"title":"02:35 - half the rows are written","text":"The script inserts into the live reporting table directly. Nothing marks the load as incomplete."},{"title":"02:40 - the disk is full","text":"The script stops. Its error goes to a log file on the same full disk, so the message is lost."},{"title":"08:00 - finance sees low sales","text":"The report opens and looks normal. Wrong numbers are worse than an error."},{"title":"08:30 - someone runs it again","text":"The first half is inserted a second time. Sales are now too high."},{"title":"The better design","text":"Load to a staging table, check the counts, then replace the day in **one transaction**. Alert on free disk space and on missing data, not only on errors.","code":"BEGIN;\nDELETE FROM sales_daily WHERE sale_date = '2026-12-29';\nINSERT INTO sales_daily SELECT * FROM stg_sales_daily;\nCOMMIT;"}]}
```

A load that gives the same result when you run it twice is **idempotent**. On-prem you will often rerun jobs by hand, so this matters even more here. [Idempotency and recovery](#/07-orchestration-quality/07-idempotency-recovery) goes deeper.

## In production

- **Draw the real path first.** Source, network, staging folder, server, target, schedule, owner. Job names lie; the scheduler and the script do not.
- **Know the change window.** Many companies allow changes only on certain evenings, with a written way back. Plan your release around it.
- **Never use a person's account for a job.** Use a **service account**, an identity for programs. Otherwise the job stops when that person leaves or changes a password.
- **Watch the slow failures.** Free disk, backup age, certificate expiry and data freshness. They give no error until the morning they stop everything.
- **Plan for the end of support.** Hardware warranties and software versions end on known dates. Keep a list. Those dates often start a cloud migration.
- **Moving is not automatic.** On-prem can be the right answer for steady load, strict data location rules, or data created on site. Compare the full cost: hardware, licences, power, space and people.

> **Interview:** "What is hard about on-prem compared with cloud?" Name three: capacity is bought ahead, the team owns every layer including hardware, and one full disk or server can stop many jobs. Then say what you would monitor.

## Common mistakes

- **Treating a replica as a backup.** Symptom: a wrong delete appears on both servers. Fix: separate, dated backups, with a restore test on the calendar.
- **Trusting exit code 0.** Symptom: the job is green and the report is empty. Fix: check row counts and the newest date in the target.
- **Reading from the live database at noon.** Symptom: tills become slow and the DBA calls. Fix: agree a window, read from a replica, or extract only changes.
- **Planning only for average load.** Symptom: everything is fine until month end. Fix: size for the peak and record when it happens.
- **Moving a server without its users.** Symptom: a report nobody mentioned breaks after the move. Fix: record connections to the database for at least a full month before you switch anything off.

## Practice

```exercise
{"task":"A server has 40 TB of usable disk and 26 TB in use. Data grows 5% a month. Hardware takes 4 months to arrive. The team limit is 80%. By which month must the order be placed? Change the script from the lesson.","hint":"The limit is 32 TB. Multiply by 1.05 until you pass it, then subtract the lead time.","solution":"used_tb, size_tb, growth, limit, lead = 26.0, 40.0, 0.05, 0.80, 4\nmonth = 0\nwhile used_tb < size_tb * limit:\n    month += 1\n    used_tb *= 1 + growth\nprint(month, round(used_tb, 1), month - lead)\n\n# Output: 5 33.2 1\n# The limit is passed in month 5, so the order must go out by month 1.","lang":"python"}
```

```exercise
{"task":"You inherit `NIGHTLY_LOAD_7` with no documentation. List six facts you would find out in your first week, and where you would look for each.","hint":"Follow the data from source to user, then ask what happens on a bad night.","solution":"1. What starts it, and when: crontab, Windows Task Scheduler, SQL Server Agent or the ETL tool.\n2. What it reads: connection strings and file paths in the script.\n3. What it writes, and whether it appends or replaces: the INSERT, MERGE or TRUNCATE statements.\n4. Which account it uses, and who owns that account: the scheduler entry and the DBA.\n5. Who uses the result, and by what time: connections to the target database, then ask those people.\n6. What happens on failure: log location, alert address, and whether a rerun is safe.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"What does on-premises describe?","options":["Software that is more than ten years old","Systems running on hardware the organisation runs itself","A database that has no internet access","Any system that uses virtual machines"],"answer":1,"why":"It is about where systems run and who operates them. New software runs on-prem too, and cloud providers also use virtual machines."},{"q":"Someone deletes all rows of a table by mistake. Which copy still has the data?","options":["The live replica on the second server","The mirrored disk in the same server","Last night's backup"],"answer":2,"why":"RAID and live replication repeat the mistake. Only a copy from an earlier time helps."},{"q":"A disk is 70% full and grows 3% a month. Why might you order more soon?","options":["Delivery and approval take months, and jobs need free space to work","Databases stop accepting data at 75%","Larger disks make queries faster"],"answer":0,"why":"You must act one lead time before the limit. There is no fixed 75% rule in databases."},{"q":"Which task stays with your team even with a managed cloud service?","options":["Replacing failed disks","Patching the host operating system","Deciding who may read customer data"],"answer":2,"why":"The provider runs the machines. Access rules and correct data are always yours."},{"q":"Why load a separate reporting database at all?","options":["So that heavy reports do not slow down the tills, and data can be shaped for analysis","Because OLTP databases cannot run GROUP BY","So that backups are no longer needed"],"answer":0,"why":"An OLTP database can group and sum, but big scans compete with sales. The copy costs storage and must be kept correct."}]
```

```cards
[{"q":"On-premises","a":"Systems on hardware the organisation runs itself, in its own building or rented space."},{"q":"SAN or NAS?","a":"A SAN looks like a local disk to a server and often holds databases. A NAS is a shared folder for many machines."},{"q":"Virtual machine","a":"A software computer with its own operating system. One physical server runs several."},{"q":"RAID","a":"Spreading data over several disks, in most levels so that a broken disk does not lose data. Not a backup."},{"q":"Lead time","a":"The time from asking for hardware to using it. Capacity plans must look at least this far ahead."},{"q":"Service account","a":"An identity for a program, so that jobs do not depend on a person's login."},{"q":"Change window","a":"An agreed time when production may be changed, with a plan to go back."}]
```

## Sources

- [NIST SP 800-145: The definition of cloud computing](https://csrc.nist.gov/pubs/sp/800/145/final)
- [AWS: Shared responsibility model](https://aws.amazon.com/compliance/shared-responsibility-model/)
- [Oracle AI Database: Database Concepts](https://docs.oracle.com/en/database/oracle/oracle-database/26/cncpt/)
