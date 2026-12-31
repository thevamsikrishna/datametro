---
title: Delta Lake
level: intermediate
minutes: 45
summary: Create Delta tables, upsert into them safely, go back in time, and keep them fast and affordable.
---

## The problem

Your orders table is a folder of Parquet files. Three things go wrong in one week.

- **Monday:** the job crashes halfway through writing. Half of the new files are there. The dashboard counts them.
- **Wednesday:** a customer asks for deletion of their data. Parquet files cannot be edited. You rewrite a whole month to remove 14 rows, while analysts are reading it.
- **Friday:** somebody runs an overwrite with a wrong filter. Yesterday's table is gone.

A folder of files has no idea of a "change that is complete". Databases solved this long ago with transactions. **Delta Lake** brings them to files in a lake. It is an open table format: Parquet data files plus a **transaction log** that says which files make up the table right now.

## How it works: the log is the table

A Delta table on storage looks like this:

```text
orders/
  _delta_log/
    00000000000000000000.json
    00000000000000000001.json
    00000000000000000002.json
  part-0001.snappy.parquet
  part-0002.snappy.parquet
  ...
```

Each JSON file is one **commit**, which makes one new version. It lists actions such as "add this file" and "remove that file". To read the table, an engine reads the log first and then opens only the files that are current. This small model does the same:

```python
import json

log = [
    '{"add": "part-1.parquet"}\n{"add": "part-2.parquet"}',            # version 0
    '{"add": "part-3.parquet"}',                                        # version 1
    '{"remove": "part-1.parquet"}\n{"add": "part-4.parquet"}',         # version 2
]

def files_at(version):
    live = set()
    for commit in log[: version + 1]:
        for line in commit.splitlines():
            action = json.loads(line)
            if "add" in action:
                live.add(action["add"])
            else:
                live.discard(action["remove"])
    return sorted(live)

for v in range(len(log)):
    print("version", v, files_at(v))
```

```output
version 0 ['part-1.parquet', 'part-2.parquet']
version 1 ['part-1.parquet', 'part-2.parquet', 'part-3.parquet']
version 2 ['part-2.parquet', 'part-3.parquet', 'part-4.parquet']
```

Everything else follows from this idea:

- **All or nothing.** A crashed job leaves data files behind, but no commit. Readers never see them. Monday is solved.
- **Updates.** To change 14 rows, Delta writes new files and marks the old ones as removed, in one commit. With **deletion vectors** it can instead write a small list of deleted rows and leave the big file alone.
- **Readers are not disturbed.** They keep the version they started with.
- **History.** Old files are still there, so version 1 can still be read. Friday is solved.

So that reading does not need thousands of small JSON files, Delta regularly writes a **checkpoint**: the state of the table in one compact form.

## Creating and writing

```python
(clean_orders.write.format("delta")
    .mode("overwrite")
    .saveAsTable("sales.orders"))
```

```sql
CREATE TABLE sales.orders (
  order_id BIGINT NOT NULL,
  customer_id BIGINT,
  amount DECIMAL(12,2),
  status STRING,
  updated_at TIMESTAMP
) USING DELTA;
```

On Databricks, Delta is the default format. In open-source Spark you add the `delta-spark` package and two session settings; check the Delta release table first, because each Delta version supports only certain Spark versions. At the time of writing, Delta 4.3 lists Spark 4.0 and 4.1, not 4.3.

**Schema enforcement:** a write with an unknown column or a wrong type fails. This protects the table from accidents. When a new column is intended, allow it for that write: `.option("mergeSchema", "true")`.

**Safe replacement of a slice:**

```python
(day_df.write.format("delta").mode("overwrite")
    .option("replaceWhere", "order_date = '2026-03-01'")
    .saveAsTable("sales.orders_daily"))
```

Only that day is replaced, in one commit. By default Delta also checks that all new rows belong to that day.

## MERGE: insert new rows, update existing ones

Every night you get a file with new and changed orders. This operation is called an **upsert**.

```sql
MERGE INTO sales.orders AS t
USING (
  SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) AS rn
    FROM staging.order_changes
  ) WHERE rn = 1
) AS s
ON t.order_id = s.order_id
WHEN MATCHED AND s.updated_at > t.updated_at THEN
  UPDATE SET customer_id = s.customer_id, amount = s.amount,
             status = s.status, updated_at = s.updated_at
WHEN NOT MATCHED THEN
  INSERT (order_id, customer_id, amount, status, updated_at)
  VALUES (s.order_id, s.customer_id, s.amount, s.status, s.updated_at);
```

```steps
{"title":"Why each part of this MERGE is there","steps":[{"title":"Remove duplicates first","text":"If two source rows match one target row, Delta cannot know which wins and the merge fails. `ROW_NUMBER` keeps the latest change per order."},{"title":"Match on the key","text":"`ON t.order_id = s.order_id` finds rows that exist already. Adding a date range here lets Delta skip more files."},{"title":"Update only if newer","text":"`s.updated_at > t.updated_at` makes the job safe to run twice, and stops an old file from overwriting newer data."},{"title":"Insert the rest","text":"Orders that did not match are new."},{"title":"One commit","text":"Updates and inserts become visible together, or not at all."}]}
```

## Going back in time

```sql
DESCRIBE HISTORY sales.orders;

SELECT COUNT(*) FROM sales.orders VERSION AS OF 41;
SELECT COUNT(*) FROM sales.orders TIMESTAMP AS OF '2026-03-05 06:00:00';

RESTORE TABLE sales.orders TO VERSION AS OF 41;
```

This is for recent accidents and for comparing "before and after". It is **not a backup**. Old versions disappear, as the next section explains, and deleting the folder deletes the history with it.

## Keeping tables healthy

Two things grow: the number of small files, and old files nobody needs.

- **`OPTIMIZE sales.orders`** merges small files into larger ones. The data does not change.
- **`VACUUM sales.orders`** deletes files that left the table more than **7 days** ago (the default). After that, versions that needed those files cannot be read. The log itself is kept for 30 days by default.

Data files carry minimum and maximum values per column. If similar rows live in the same files, a query can skip most of the files. This is **data skipping**, and layout decides how well it works.

| Layout | How it works | Use it when |
|---|---|---|
| `PARTITIONED BY (day)` | One folder per value | Very large tables, few values, you delete whole days |
| `ZORDER BY (customer_id)` | `OPTIMIZE` sorts rows by several columns | Older tables that use it already |
| `CLUSTER BY (customer_id, day)` | **Liquid clustering**: up to 4 columns, can be changed later | New tables, on Databricks and in current Delta |

Liquid clustering cannot be combined with the other two. It is incremental: `OPTIMIZE` rewrites only what is not yet clustered. When you change the columns, existing files stay as they are until `OPTIMIZE table FULL`.

On Databricks, **predictive optimization** can run `OPTIMIZE`, `VACUUM` and `ANALYZE` for managed tables in Unity Catalog without your own schedule.

```flow
{"title":"Life of a data file","nodes":[{"id":"w","label":"Write","col":0,"row":0,"detail":"A job writes Parquet files. They are invisible until the commit."},{"id":"c","label":"Commit: add","col":1,"row":0,"detail":"A new JSON file in the log lists the files. Now readers see them."},{"id":"m","label":"MERGE or OPTIMIZE","col":2,"row":0,"detail":"Rows are rewritten into new files. The commit adds the new ones and removes the old ones from the current version."},{"id":"o","label":"Old file, still stored","col":3,"row":0,"detail":"Not part of the current version. Time travel can still use it. You still pay for its storage."},{"id":"v","label":"VACUUM","col":4,"row":0,"detail":"After the retention time, 7 days by default, the file is deleted for good."}],"edges":[["w","c",""],["c","m","days later"],["m","o",""],["o","v","after 7 days"]]}
```

## When two writers meet

Delta uses **optimistic concurrency**: every writer assumes it is alone, writes its files and checks for conflicts at commit time. Two appends never conflict. Two merges that touch the same files do, and one fails with an error such as `ConcurrentAppendException`. Retry it, or make each job work on its own slice and say so in the condition, for example `t.day = '2026-03-01'`.

## In production

- Deleting a person's data is complete only when old files are gone too: `DELETE`, then `VACUUM` after the retention time. Tell your privacy team about this delay.
- Do not write to a Delta folder with other tools or delete files by hand. The log will point to files that are gone.
- Other engines read Delta as well, but each supports a certain set of table features. Check before switching on a new one, because it can lock out older readers.
- Delta, Iceberg and Hudi solve the same problem. The comparison is in [table formats](#/04-modeling-warehousing/08-table-formats).

> **Interview:** "How does Delta give you ACID on object storage?" Data files never change; a version exists only when its log entry is written; conflicts are checked at commit. Then mention what it does not give: time travel is not a backup.

## Common mistakes

- **MERGE with duplicate source keys.** Symptom: an error that multiple source rows matched. Fix: keep one row per key first.
- **`VACUUM` with a very short retention.** Symptom: running queries or slow writers fail because files vanished. Fix: keep at least 7 days, and leave the safety check on.
- **Partitioning a small table.** Symptom: thousands of tiny files. Fix: no partitions; use clustering.
- **Never running `OPTIMIZE`.** Symptom: queries get a little slower each week. Fix: schedule it, or use predictive optimization.
- **`mergeSchema` always on.** Symptom: a typo such as `custmer_id` becomes a real column. Fix: allow it only for planned changes.

## Practice

```exercise
{"task":"At 09:00 someone ran `DELETE FROM sales.orders` without a WHERE. You have time travel. Write the commands to find the right version, check it, and repair the table. Then say what would have made this impossible.","hint":"DESCRIBE HISTORY shows the operation of each version. You want the version just before the DELETE.","solution":"DESCRIBE HISTORY sales.orders LIMIT 10;          -- suppose DELETE is version 58\n\nSELECT COUNT(*), MAX(updated_at)\nFROM sales.orders VERSION AS OF 57;             -- check it looks right\n\nRESTORE TABLE sales.orders TO VERSION AS OF 57;  -- creates a new version 59\n\n-- Impossible if the data files of version 57 had been removed by VACUUM\n-- (older than the retention time), or if the table folder itself was deleted.\n-- Rows written after the DELETE would also be lost: check and reload them.","lang":"sql"}
```

```exercise
{"task":"A daily job appends to `sales.orders_daily` with `mode('append')`. The table has an `order_date` column. It failed after the write, was restarted, and now yesterday is in the table twice. Give two ways to make the job safe to run again.","hint":"One replaces a slice, the other matches on a key.","solution":"# 1. Replace the day as a whole (good when a file holds complete days)\ndf.write.format('delta').mode('overwrite') \\\n  .option('replaceWhere', \"order_date = '2026-03-01'\") \\\n  .saveAsTable('sales.orders_daily')\n\n# 2. MERGE on order_id (good when a file holds new and changed orders)\n# MERGE INTO sales.orders_daily t USING day s ON t.order_id = s.order_id\n# WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *","lang":"python"}
```

## Check yourself

```quiz
[{"q":"A job crashes after writing data files but before the commit. What do readers see?","options":["Half of the new rows","The old version, unchanged","An error until someone repairs the table"],"answer":1,"why":"Files that no commit lists are not part of the table. `VACUUM` removes them later."},{"q":"What does `OPTIMIZE` do?","options":["Deletes old versions","Merges small files into larger ones without changing the data","Updates changed rows"],"answer":1,"why":"Deleting old files is the job of `VACUUM`. People often mix up the two."},{"q":"Why can you not time travel to last month after a default `VACUUM`?","options":["The data files of that version were deleted","Time travel works only for one day","The log is encrypted"],"answer":0,"why":"The log may still list the version, but its files that were replaced more than 7 days ago are gone."},{"q":"Two jobs append to the same table at the same moment. What happens?","options":["One is rejected","The table is locked for both","Both succeed"],"answer":2,"why":"Plain appends do not conflict. Conflicts appear with updates, deletes and merges on the same files."},{"q":"Which statement about liquid clustering is right?","options":["It can be combined with ZORDER","It uses up to four columns and you can change them later","It needs one folder per value"],"answer":1,"why":"It replaces both partitioning and ZORDER, and changing its columns does not force a rewrite of old data."}]
```

```cards
[{"q":"What is a Delta table?","a":"Parquet data files plus a transaction log that says which files are current."},{"q":"What is a commit?","a":"One new entry in the log. It makes a new version visible all at once."},{"q":"Schema enforcement","a":"Writes with unknown columns or wrong types fail."},{"q":"Upsert","a":"Update rows that exist, insert those that do not. Done with MERGE."},{"q":"VACUUM","a":"Deletes files that left the table longer ago than the retention time, 7 days by default."},{"q":"Data skipping","a":"Using minimum and maximum values per file to avoid opening files that cannot match."},{"q":"Deletion vector","a":"A small list of deleted rows, so that a big file need not be rewritten at once."},{"q":"Is time travel a backup?","a":"No. History is limited by retention, and it is lost with the folder."}]
```

## Sources

- [Delta Lake: table batch reads and writes](https://docs.delta.io/delta-batch/)
- [Delta Lake: updates, deletes and merges](https://docs.delta.io/delta-update/)
- [Delta Lake: concurrency control](https://docs.delta.io/concurrency-control/)
- [Delta Lake releases and Spark compatibility](https://docs.delta.io/releases/)
- [Databricks: liquid clustering](https://docs.databricks.com/aws/en/delta/clustering)
- [Databricks: VACUUM](https://docs.databricks.com/aws/en/delta/vacuum)
