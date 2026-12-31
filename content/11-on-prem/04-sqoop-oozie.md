---
title: Sqoop, Oozie and cron
level: intermediate
minutes: 40
summary: Read an old Hadoop pipeline made of Sqoop, Oozie and cron, find its hidden weaknesses, and replace it with current tools.
---

## The problem

You take over a cluster. Every morning a sales table appears in Hive. To learn how, you find three things:

- a line in a crontab on `edge01`,
- an XML file called `workflow.xml`,
- a command that starts with `sqoop import`.

There are no tests and the author has left. Your manager wants this moved off the old cluster. You cannot replace what you cannot read, so this lesson teaches you to read it.

Know the status first. **Apache Sqoop retired in June 2021. Apache Oozie retired in February 2025.** Both are in the Apache Attic, the place for projects without active development. No new releases and no community security fixes. A Hadoop vendor may still support its own build; ask, and get the end date in writing. Do not start anything new on them.

## Who does what

| Tool | Job | Does not do |
|---|---|---|
| **Sqoop** | Copies tables between relational databases and Hadoop, in parallel | Decide when to run, check quality |
| **Oozie** | Runs steps in order, waits for data, repeats on a schedule | Move or transform data itself |
| **cron** | Starts a command at a time on one machine | Know whether the last run worked |

```flow
{"title":"The pipeline you inherited","nodes":[{"id":"db","label":"Orders DB (MySQL)","col":0,"row":0,"detail":"The live shop database. Every mapper opens a connection here, so more parallel copying means more load on the shop."},{"id":"sq","label":"Sqoop import","col":1,"row":0,"detail":"Finds the lowest and highest order_id, cuts that range into 4 parts, and starts 4 map tasks. Each runs its own SELECT."},{"id":"land","label":"Landing folder","col":2,"row":0,"detail":"One folder per day in HDFS. MapReduce writes an empty `_SUCCESS` file when the whole job has finished."},{"id":"hive","label":"Hive script","col":3,"row":0,"detail":"Cleans the day and overwrites one partition of the final table."},{"id":"oo","label":"Oozie","col":2,"row":1,"detail":"A server that stores the workflow, starts each action on YARN and records the result. A failed action goes to its error path."},{"id":"cr","label":"cron on edge01","col":0,"row":1,"detail":"Some older jobs skip Oozie. If edge01 is down at 02:15, nothing runs and nobody is told."}],"edges":[["db","sq","4 SELECTs"],["sq","land","files"],["land","hive","read"],["oo","sq","action 1"],["oo","hive","action 2"],["cr","sq","older jobs"]]}
```

## Reading a Sqoop command

```bash
sqoop import \
  --connect jdbc:mysql://shopdb.internal:3306/shop \
  --username etl_reader \
  --password-file /user/etl/.shop_password \
  --table orders \
  --where "order_date = '2026-12-29'" \
  --split-by order_id \
  --num-mappers 4 \
  --as-parquetfile \
  --target-dir /data/raw/orders/dt=2026-12-29 \
  --delete-target-dir
```

- `--password-file` points to a file that only the job's user may read. A password written in the command would be visible in the process list and the shell history.
- `--split-by` and `--num-mappers` decide the parallel work. Four is the default.
- `--delete-target-dir` makes a rerun safe: it removes the day's folder first. Without it, Sqoop refuses to write into a folder that exists. The weak point: during the reload the day is missing.

### Skewed splits

Sqoop cuts the **range** of ids into equal parts, not the **rows**. One strange id is enough to break this. Try it:

```python
ids = list(range(1, 60_001)) + [9_000_000]   # one test order with a huge id
low, high, mappers = min(ids), max(ids), 4
step = (high - low) / mappers

counts = [0] * mappers
for i in ids:
    counts[min(int((i - low) / step), mappers - 1)] += 1
print(counts)
```

```output
[60000, 0, 0, 1]
```

One mapper does all the work, and "4 mappers" gives no speed. Fix it with a better split column, or a `--boundary-query` that ignores the odd id.

### Incremental imports

`--incremental append --check-column order_id --last-value 60000` reads only higher ids. It never sees changes to old orders. `--incremental lastmodified` with a timestamp column sees updates, and `--merge-key order_id` replaces old versions. Neither one sees deleted rows. These are the same traps as in [incremental loads and CDC](#/04-modeling-warehousing/09-incremental-loads-cdc).

Also remember that four mappers run four separate queries. If the shop changes rows during the copy, the parts can show different moments.

## Reading an Oozie workflow

A **workflow** is one run: actions with an `ok` path and an `error` path. This is a complete, shortened example.

```xml
<workflow-app name="orders-daily" xmlns="uri:oozie:workflow:1.0">
  <start to="import-orders"/>

  <action name="import-orders" retry-max="2" retry-interval="10">
    <sqoop xmlns="uri:oozie:sqoop-action:1.0">
      <resource-manager>${resourceManager}</resource-manager>
      <name-node>${nameNode}</name-node>
      <arg>import</arg>
      <arg>--options-file</arg>
      <arg>orders.options</arg>
      <arg>--where</arg>
      <arg>order_date = '${day}'</arg>
      <arg>--target-dir</arg>
      <arg>/data/raw/orders/dt=${day}</arg>
      <arg>--delete-target-dir</arg>
      <file>orders.options</file>
    </sqoop>
    <ok to="build-table"/>
    <error to="failed"/>
  </action>

  <action name="build-table">
    <hive2 xmlns="uri:oozie:hive2-action:1.0">
      <resource-manager>${resourceManager}</resource-manager>
      <name-node>${nameNode}</name-node>
      <jdbc-url>jdbc:hive2://hs2.internal:10000/shop</jdbc-url>
      <script>build_orders.sql</script>
      <param>day=${day}</param>
    </hive2>
    <ok to="done"/>
    <error to="failed"/>
  </action>

  <kill name="failed"><message>Failed: ${wf:errorMessage(wf:lastErrorNode())}</message></kill>
  <end name="done"/>
</workflow-app>
```

A **coordinator** repeats a workflow and can wait for data:

```xml
<coordinator-app name="orders-coord" frequency="${coord:days(1)}"
    start="2026-01-01T02:00Z" end="2027-01-01T02:00Z" timezone="UTC"
    xmlns="uri:oozie:coordinator:0.5">
  <controls><concurrency>1</concurrency></controls>
  <action><workflow>
    <app-path>${appPath}</app-path>
    <configuration><property>
      <name>day</name>
      <value>${coord:formatTime(coord:dateOffset(coord:nominalTime(), -1, 'DAY'), 'yyyy-MM-dd')}</value>
    </property></configuration>
  </workflow></action>
</coordinator-app>
```

Three details to look for in every coordinator:

- **`end`**. After this time the schedule simply stops. Many pipelines have died on an end date written years ago.
- **Datasets.** A coordinator can wait for an input folder. By default it is ready when a `_SUCCESS` file is inside. An empty `<done-flag>` means the folder alone is enough, which can start the job on half a copy.
- **Cron style times.** They use the Oozie server's time zone, UTC by default. Weekdays are numbered from Sunday = 1, so Monday to Friday is `2-6`. In Unix cron it is `1-5`.

## Reading a crontab

```cron
# min hour day month weekday  command
15 2 * * *  /usr/bin/flock -n /tmp/orders.lock /opt/etl/orders.sh >> /var/log/etl/orders.log 2>&1
```

It runs at 02:15 every day. `flock -n` stops a second copy from starting while the first still runs. The end of the line saves normal output and errors.

What cron will not tell you: that the machine was off, that the script failed (unless mail is set up), or that the input was late. Two classic traps:

- A `%` in the command means a new line. Write `\%`, for example `date +\%F`.
- If both day of month and weekday are set, the job runs when **either** matches.

## Replacing it

Do not translate line by line. First write down what the old job **promises**, then build that.

```steps
{"title":"From Oozie to a current pipeline","steps":[{"title":"1. List every trigger","text":"Collect crontabs of all users and all running coordinators.","code":"for u in $(cut -f1 -d: /etc/passwd); do sudo crontab -l -u \"$u\" 2>/dev/null | sed \"s/^/$u: /\"; done\noozie jobs -jobtype coordinator -filter status=RUNNING -len 500"},{"title":"2. Write the contract","text":"Which rows, by what time, what happens on a rerun, what happens when the source is late, who reads the result."},{"title":"3. Replace Sqoop","text":"Spark can read a database in parallel in the same way. The bounds only shape the split. They do not filter rows.","code":"orders = (spark.read.format(\"jdbc\")\n  .option(\"url\", \"jdbc:mysql://shopdb.internal:3306/shop\")\n  .option(\"dbtable\", \"(SELECT * FROM orders WHERE order_date = '2026-12-29') t\")\n  .option(\"user\", user).option(\"password\", password)\n  .option(\"partitionColumn\", \"order_id\")\n  .option(\"lowerBound\", low).option(\"upperBound\", high)\n  .option(\"numPartitions\", 4)\n  .load())"},{"title":"4. Replace Oozie","text":"Airflow, Dagster or a cloud scheduler. Each action becomes a task. Give every run its date as input, so old days can be repeated."},{"title":"5. Run both","text":"Write the new result to a second table for two weeks. Compare counts, sums and keys for every day."},{"title":"6. Switch and remove","text":"Point readers to the new table, then stop the coordinator. Leaving both running is how double loads happen.","code":"oozie job -kill 0000123-260101000000000-oozie-oozi-C"}]}
```

For large, busy tables, change data capture is often better than any nightly copy, because it also sees deletes. For scheduling, start with [Airflow basics](#/07-orchestration-quality/02-airflow-basics).

## In production

Until the old pipeline is gone, you must keep it healthy:

- **Limit the mappers** together with the DBA. Watch connections and slow queries on the source while the import runs.
- **Alert on missing results**, not only on failures. "No new partition by 05:00" catches a dead cron host and an expired coordinator.
- **Keep the job safe to repeat.** One folder per day, and replace the whole day.
- **Compare with the source.** `sqoop import --validate` compares row counts for a simple full table copy. For filtered loads, write your own count.
- **Freeze new work.** Every new Sqoop job makes the migration longer.
- **Limit access.** Software without security fixes should not be reachable from the whole network.

> **Interview:** "How would you migrate from Oozie to Airflow?" Talk about contracts, time zones, waiting for data, reruns and a parallel run. The XML is the easy part.

## Common mistakes

- **Raising `--num-mappers` to go faster.** Symptom: same duration, slower shop. Fix: check the size of each part file first. If one is huge, the split is skewed.
- **Copying the schedule without its time zone.** Symptom: the new job runs one or more hours off, or on the wrong weekday. Fix: compare real start times, not expressions.
- **Using `append` mode on a table with updates.** Symptom: old orders never change status in Hive. Fix: `lastmodified` with a merge key, or CDC.
- **A cron job that works by hand but not at night.** Symptom: "command not found". Fix: cron has a small `PATH`. Use full paths and set variables in the script.
- **Planning a move to Sqoop 2.** Symptom: missing features. Fix: Sqoop 2 was never complete, and its own site says it is not meant for production.

## Practice

```exercise
{"task":"A Sqoop import with 8 mappers takes 3 hours. Seven part files have about 40 MB each and one has 21 GB. Explain it and give two fixes.","hint":"How does Sqoop decide where one mapper's range ends?","solution":"Sqoop divides the range between the lowest and highest split value into equal parts. Most rows fall into one part, so one mapper does nearly all the work.\nFix 1: split by a column whose values are spread evenly.\nFix 2: pass --boundary-query with sensible limits so that a few extreme ids do not stretch the range. Check that rows outside the limits are still loaded or are really not wanted.\nMore mappers would only make more empty ranges.","lang":"text"}
```

```exercise
{"task":"Write the crontab line for: every weekday at 06:30, run /opt/etl/export.sh, never two at once, append all output to a log file whose name contains today's date.","hint":"Weekday numbers in Unix cron, flock, and the special meaning of the percent sign.","solution":"30 6 * * 1-5  /usr/bin/flock -n /tmp/export.lock /opt/etl/export.sh >> /var/log/etl/export_$(date +\\%F).log 2>&1\n\n# In an Oozie coordinator the same weekdays would be 2-6, in the server's time zone.","lang":"bash"}
```

## Check yourself

```quiz
[{"q":"What is the status of Sqoop and Oozie?","options":["Both are active Apache projects","Both are retired: Sqoop in 2021, Oozie in 2025","Sqoop is retired, Oozie is active","They were merged into Airflow"],"answer":1,"why":"Both are in the Apache Attic. A vendor may still support its own build, but the community does not fix bugs."},{"q":"How does Sqoop split a table between mappers?","options":["It gives every mapper the same number of rows","One mapper per database table partition","It cuts the range from lowest to highest split value into equal parts"],"answer":2,"why":"Equal ranges are not equal rows. Gaps and extreme values make some mappers empty and one very slow."},{"q":"A daily coordinator stopped on 1 January with no error. What do you check first?","options":["Its end time","The replication factor in HDFS","The number of mappers"],"answer":0,"why":"A coordinator creates runs only until its end time. Reaching it is a normal finish, so no failure alert fires."},{"q":"Which import mode notices that an old order changed from open to paid?","options":["append on order_id","lastmodified on a reliable timestamp column","Neither can see updates"],"answer":1,"why":"append looks only for higher ids. lastmodified finds changed rows if every write updates the timestamp. Deletes are missed by both."},{"q":"What is the main weakness of cron for pipelines?","options":["It cannot start scripts more than once a day","It only works in UTC","It does not know about failures, late data or missed runs"],"answer":2,"why":"cron starts commands and forgets them. It can run every minute, and it follows the machine's time zone."}]
```

```cards
[{"q":"Sqoop","a":"A retired tool that copies tables between relational databases and Hadoop with parallel map tasks."},{"q":"--split-by","a":"The column whose value range is divided between Sqoop's mappers."},{"q":"Oozie workflow","a":"One run: actions connected by ok and error paths, written in XML."},{"q":"Oozie coordinator","a":"Repeats a workflow on a schedule and can wait for input data."},{"q":"_SUCCESS file","a":"An empty file written when a Hadoop job finishes. Used as proof that a folder is complete."},{"q":"flock -n","a":"Stops a cron job from starting if the previous one still holds the lock."},{"q":"Monday to Friday in cron and in Oozie","a":"Unix cron: 1-5. Oozie: 2-6, because Sunday is 1."},{"q":"Apache Attic","a":"The place for Apache projects that have retired."}]
```

## Sources

- [Apache Attic: Sqoop](https://attic.apache.org/projects/sqoop.html)
- [Apache Attic: Oozie](https://attic.apache.org/projects/oozie.html)
- [Sqoop 1.4.7 user guide](https://sqoop.apache.org/docs/1.4.7/SqoopUserGuide.html)
- [Oozie 5.2.1 coordinator specification](https://oozie.apache.org/docs/5.2.1/CoordinatorFunctionalSpec.html)
- [crontab(5) manual page](https://man7.org/linux/man-pages/man5/crontab.5.html)
- [Spark: reading from JDBC databases](https://spark.apache.org/docs/latest/sql-data-sources-jdbc.html)
