---
title: Debugging broken pipelines: worked cases
level: advanced
minutes: 50
summary: Debug broken pipelines from evidence, using six worked cases with symptom, evidence, cause, fix and prevention.
---

## The problem

A pipeline that worked for 200 days fails on day 201. Someone changes the memory setting, then the cluster size, then a timeout. On the fourth try it works. Nobody knows why, so it comes back next week.

Changing things until the error disappears is not debugging. Debugging means collecting evidence until only one explanation is left. This lesson gives you the method and then six cases that you will meet in real work.

## The method

```steps
{"title":"From symptom to proven cause","steps":[{"title":"1. State the symptom exactly","text":"Which run, which table, which day, expected against actual. 'It is slow' becomes 'took 4 h 10 min, normally 40 min, since Tuesday'."},{"title":"2. Compare with the last good run","text":"Same code? Same input size? Same settings? Something is different, and it is usually code, data, configuration, permissions or a dependency."},{"title":"3. Cut the problem in half","text":"Check the middle of the pipeline. If the data is right there, the fault is after it. Repeat."},{"title":"4. Form one guess that can be wrong","text":"'If a duplicate key is the cause, this query returns rows.' A guess that no result could disprove is useless."},{"title":"5. Test it without changing production","text":"Read-only queries, a copy of the data, or a small sample. Change one thing at a time."},{"title":"6. Fix, prove, prevent","text":"Show the same evidence again, now healthy. Then add the check that would have caught it."}]}
```

```flow
{"title":"Where to look first","nodes":[{"id":"s","label":"What is the symptom?","col":0,"row":1,"detail":"Choose the branch by what you observe, not by what you suspect. Save the logs and the bad rows before you restart anything."},{"id":"w","label":"Wrong numbers","col":1,"row":0,"detail":"Compare count and sum layer by layer. **Too high:** duplicates or a join that multiplies rows (case 1). **Too low:** missed rows, late data, filters (case 4). **Shifted between days:** time zones (case 5)."},{"id":"sl","label":"Slow or stuck","col":1,"row":1,"detail":"Is one task slow, or all? One: skewed data (case 2). All: more data, fewer resources, a changed plan. Waiting and not working: locks, queues, or a consumer that restarts again and again (case 3)."},{"id":"f","label":"Fails with an error","col":1,"row":2,"detail":"Find the first error. **Access denied:** what changed in roles or keys (case 6)? **Cannot cast or missing column:** the source changed. **Out of memory:** skew, or too much data collected to one machine."},{"id":"c","label":"What changed?","col":2,"row":1,"detail":"Git history, release times, cloud audit log, schema versions, input sizes. Put them on one timeline with the first bad run. Most cases end here."},{"id":"p","label":"Prove and prevent","col":3,"row":1,"detail":"The fix is proven when the evidence query is healthy, not when the job is green. Then write the check, the test or the alert."}],"edges":[["s","w"],["s","sl"],["s","f"],["w","c"],["sl","c"],["f","c"],["c","p","test one guess"]]}
```

## Case 1: revenue is 80% too high

**Symptom.** Daily revenue shows 1,800, but the shop system says 1,000. The job is green.

**Evidence.** Compare count and sum before and after each join.

```python
import sqlite3
db = sqlite3.connect(":memory:")
db.executescript("""
CREATE TABLE orders (order_id INT, customer_id INT, amount INT);
CREATE TABLE customers (customer_id INT, city TEXT);
INSERT INTO orders VALUES (1,10,500),(2,10,300),(3,11,200);
INSERT INTO customers VALUES (10,'Pune'),(10,'Mumbai'),(11,'Delhi');
""")
q = lambda s: db.execute(s).fetchall()
print("source   ", q("SELECT COUNT(*), SUM(amount) FROM orders"))
print("after join", q("SELECT COUNT(*), SUM(amount) FROM orders JOIN customers USING (customer_id)"))
print("bad keys ", q("SELECT customer_id, COUNT(*) FROM customers GROUP BY 1 HAVING COUNT(*) > 1"))
```

```output
source    [(3, 1000)]
after join [(5, 1800)]
bad keys  [(10, 2)]
```

**Cause.** Customer 10 moved, and the customer table now has two rows for one key. Each of its orders matches twice. This is called *fan-out*.

**Fix.** Keep one current row per customer, or join on the valid date range if the table keeps history. Then rebuild the affected days. Do not add `DISTINCT` to the result: it hides the problem and deletes true equal rows.

**Prevention.** A uniqueness test on every key used in a join, and a check that the total before and after a join is equal.

## Case 2: a Spark job goes from 40 minutes to 4 hours

**Symptom.** Slow since Tuesday. Input grew only 3%.

**Evidence.** In the Spark UI, the join stage has 200 tasks. 199 finish within 30 seconds. One runs for more than 3 hours and reads 100 times the median. A count by join key shows that 41% of rows have `customer_id = 0`.

**Cause.** On Monday a release introduced guest checkout, and all guests got the id 0. All these rows go to one task. This is *skew*. More machines do not help, because one key goes to one task.

**Fix.** Id 0 has no match in the customer table, so handle those rows separately and add them back:

```sql
SELECT o.*, c.city FROM orders o JOIN customers c ON o.customer_id = c.customer_id
WHERE o.customer_id <> 0
UNION ALL
SELECT o.*, CAST(NULL AS STRING) AS city FROM orders o WHERE o.customer_id = 0;
```

**Why did Spark not solve it?** Adaptive Query Execution splits skewed partitions in sort-merge joins, and it is on by default. But it does not cover every operation, and in this job someone had switched it off years ago. Check the settings before writing special code.

**Prevention.** Monitor the share of the most frequent key. Agree with source teams that unknown means NULL and never 0.

## Case 3: a consumer reads the same messages for ever

**Symptom.** Kafka lag grows. The consumer is running and logs work, but duplicates appear in the target.

**Evidence.** The log repeats every few minutes: "member has left the group", then "rebalancing". One batch takes about 6 minutes. The offset of partition 4 does not move.

**Cause.** `max.poll.interval.ms` is 5 minutes by default. Kafka treats a consumer that does not call `poll()` in this time as failed. Its partition goes to another member, which starts again from the last committed offset, is also too slow, and so on. The batches became slow because the target database lost an index.

**Fix.** Restore the index. Until then, lower `max.poll.records` so that a batch finishes well inside the limit. Only raising the timeout would hide the slow database.

**Prevention.** Alert when the processing time of a batch passes half the limit. Write with upserts, so repeats do no harm.

## Case 4: a few rows are missing every day

**Symptom.** The warehouse has 0.02% fewer orders than the source. No errors. Different hours each day.

**Evidence.** All missing rows have an `updated_at` a few seconds or minutes before the start of a run. The loader reads rows where `updated_at` is greater than the last maximum.

```python
# (id, updated_at, committed_at): row 2 got its timestamp at 10:58 but its transaction ended at 11:03
rows = [(1, "10:50", "10:50"), (2, "10:58", "11:03"), (3, "11:01", "11:01")]
def load(overlap_from):
    seen = {}
    for run_at, since in (("11:02", "00:00"), ("12:02", overlap_from)):
        for id_, updated, committed in rows:
            if updated > since and committed <= run_at: seen[id_] = updated   # upsert by id
    return sorted(seen)
print("from last maximum 11:01:", load("11:01"))
print("with overlap, from 10:01:", load("10:01"))
```

```output
from last maximum 11:01: [1, 3]
with overlap, from 10:01: [1, 2, 3]
```

**Cause.** Row 2 was written at 10:58 but became visible at 11:03, after the run at 11:02. The next run starts from 11:01 and skips it for ever.

**Fix.** Read again with an overlap longer than the longest transaction, here one hour, and MERGE by key. Load the missing rows once by comparing ids.

**Prevention.** A daily count comparison with the source. For tables where nothing may be lost, use [change data capture](#/12-system-design/06-cdc-platform).

## Case 5: sales move between days

**Symptom.** The Indian team says that evening totals are always wrong, but the weekly total is right.

**Evidence.** Take a few single orders and compare both day calculations.

```python
from datetime import datetime, timezone, timedelta
from collections import Counter
IST = timezone(timedelta(hours=5, minutes=30))
stored = ["2026-03-11T17:40:00", "2026-03-11T18:45:00", "2026-03-11T20:10:00", "2026-03-12T04:00:00"]
utc = [datetime.fromisoformat(s).replace(tzinfo=timezone.utc) for s in stored]
print("by UTC day  ", dict(Counter(t.date().isoformat() for t in utc)))
print("by India day", dict(Counter(t.astimezone(IST).date().isoformat() for t in utc)))
```

```output
by UTC day   {'2026-03-11': 3, '2026-03-12': 1}
by India day {'2026-03-11': 1, '2026-03-12': 3}
```

**Cause.** Times are stored in UTC. After 18:30 UTC it is already the next day in India. The report cut the days in UTC. A right total over a long period with wrong single days nearly always means a day boundary problem.

**Fix.** Keep storing UTC. Convert to the business time zone before taking the date, in one shared model. For countries with summer time, use named zones such as `Europe/Berlin` and not fixed offsets.

**Prevention.** Write the time zone into the column name or description (`order_date_ist`). Test with an order at 18:29 and one at 18:31 UTC.

## Case 6: access denied, although the permission is there

**Symptom.** At 02:00 a job on AWS fails with `AccessDenied` when reading a file. The role has `s3:GetObject`. It worked yesterday.

**Evidence.** Listing the bucket works, reading fails. The audit log shows that at 16:40 the security team changed the bucket to encryption with a customer-managed KMS key. Older files can still be read. New ones cannot.

**Cause.** Reading an object that is encrypted with a KMS key also needs `kms:Decrypt` for that key. The role never needed it before.

**Fix.** Allow this role to decrypt with this key, in the key policy or the role policy as your setup requires. Do not answer with `*` rights to finish the night: such rights stay for years.

**Prevention.** Manage bucket, key and role together in Terraform. Try security changes with a test job in staging.

The same pattern exists elsewhere: a Key Vault firewall in Azure, an IAM role missing at the key in Google Cloud, an expired Kerberos ticket on-prem. "Denied" often comes from a second system behind the one named in the message.

## In production

You can only follow evidence that exists. Prepare it now: run ids in all logs, a run log with row counts, history of table versions, and audit logs kept for at least 90 days. Table time travel is a fine debugging tool. Query the table as it was before the bad run and compare.

Limit the time you search alone. After 30 minutes without a new fact, ask somebody. Explaining the problem aloud often solves it.

While you investigate, users still suffer. If you can return to a good version, do that first, and debug on a copy. See [incidents](#/13-operations-governance/02-incident-rca).

Keep a team list of solved cases in this format. After a year it is your best runbook and your best training for new colleagues.

## Common mistakes

- **Changing several things at once.** Symptom: it works, and nobody knows why. Fix: one change, one test.
- **Believing the first explanation.** Symptom: "it must be the network". Fix: write what would prove you wrong, and check it.
- **Adding DISTINCT or more memory as a cure.** Symptom: the fault returns in another form. Fix: find the duplicate key or the skewed one.
- **Testing on production tables.** Symptom: a second incident. Fix: use a copy, a clone or read-only queries.
- **Stopping at the fix.** Symptom: the same case six months later. Fix: no case is closed without a check or a test.

## Practice

```exercise
{"task":"Case 7. A daily table has exactly twice the normal rows for 14 March, and normal counts for all other days. The scheduler shows: run 1 failed at 02:31 in the task 'send_email', then an automatic retry of the complete DAG succeeded at 02:50. Write symptom, evidence query, cause, fix and prevention.","hint":"What had already happened when the first run failed? How does the load task write?","solution":"Symptom: 14 March has 2x rows, others normal.\nEvidence: SELECT run_id, COUNT(*) FROM sales WHERE sale_date = DATE '2026-03-14' GROUP BY run_id; returns two run ids with equal counts.\nCause: the load task used INSERT. Run 1 loaded the data and failed later, at the email. The retry ran everything again and inserted a second time.\nFix: delete the rows of run 1 for that day after confirming both sets are equal, rebuild tables that depend on it.\nPrevention: make the load replace the day (overwrite partition or MERGE), retry single tasks and not the whole DAG, and test uniqueness of order_id. A failed email should not fail the data load.","lang":"text"}
```

```exercise
{"task":"A Spark job fails with 'driver out of memory' since the table grew. The code ends with: rows = df.collect(); then a Python loop writes each row to a file. Explain the cause and write a better version in PySpark.","hint":"Which machine receives the result of collect()?","solution":"# collect() copies all rows from all executors into the single driver process.\n# It worked while the table was small. A larger driver only delays the failure.\n(df\n  .repartition(20)\n  .write.mode('overwrite')\n  .partitionBy('sale_date')\n  .parquet('s3://my-company-raw/export/sales/'))\n# Executors now write in parallel. If Python code is really needed per row,\n# use df.foreachPartition(function), so that it runs on the executors.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"A sum rises from 1,000 to 1,800 after a join. What do you check first?","options":["Whether the join key is unique in the second table","Cluster memory","The dashboard filter","The time zone"],"answer":0,"why":"A repeated key multiplies the matching rows. Memory problems cause failures or slowness, not larger sums."},{"q":"199 tasks take 30 seconds and one takes 3 hours. What does this suggest?","options":["Too few machines","A slow network","Skew: one key has far more rows","A missing permission"],"answer":2,"why":"If the machines or the network were weak, all tasks would be slow. A single slow one points to the data."},{"q":"The weekly total is right, but single days are wrong. What is the likely cause?","options":["Duplicates","A day boundary in the wrong time zone","Missing files","Skew"],"answer":1,"why":"Rows are not lost or repeated, only counted on another day. Duplicates or missing files would change the weekly total."},{"q":"A consumer is removed from its group every 5 minutes. Which fix treats the cause in case 3?","options":["Raise the timeout to 2 hours","Add partitions","Restart it every 4 minutes","Restore the missing index that made each batch slow"],"answer":3,"why":"The timeout showed a real problem. Raising it hides the slowness, and lag keeps growing."},{"q":"Why read with an overlap in case 4?","options":["To load rows faster","To include rows committed after the last run but with an earlier timestamp","To remove duplicates","To avoid indexes"],"answer":1,"why":"Rows become visible at commit time, not at their timestamp. The overlap creates repeats, so it needs MERGE."},{"q":"What makes a good guess in debugging?","options":["It comes from the most senior person","It explains every past incident","There is a test that could prove it wrong","It needs a larger cluster"],"answer":2,"why":"Only a guess that can fail a test brings you closer. Experience helps to choose the guess, but does not replace the test."}]
```

```cards
[{"q":"Six steps of debugging","a":"State the symptom, compare with the last good run, cut in half, make one guess, test it safely, fix and prevent"},{"q":"What is fan-out?","a":"A join multiplies rows because the key is not unique on the other side"},{"q":"Sign of skew in the Spark UI","a":"One or a few tasks run far longer and read far more than the median"},{"q":"What happens when a Kafka consumer polls too late?","a":"It is treated as failed, the group rebalances, and messages are read again"},{"q":"Why does a load by updated_at miss rows?","a":"A transaction can become visible after the run, with an earlier timestamp"},{"q":"Right in total, wrong per day","a":"Suspect time zones and day boundaries"},{"q":"Two permissions to read an S3 file encrypted with KMS","a":"s3:GetObject and kms:Decrypt for the key"},{"q":"Five parts of a case note","a":"Symptom, evidence, cause, fix, prevention"}]
```

## Sources

- [Spark SQL performance tuning: skew joins](https://spark.apache.org/docs/latest/sql-performance-tuning.html)
- [Kafka consumer configuration](https://kafka.apache.org/43/configuration/consumer-configs/)
- [S3: using KMS encryption and permissions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingKMSEncryption.html)
- [Kinesis: troubleshooting consumers](https://docs.aws.amazon.com/streams/latest/dev/troubleshooting-consumers.html)
