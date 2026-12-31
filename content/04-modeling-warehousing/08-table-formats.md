---
title: Delta, Iceberg and Hudi
level: advanced
minutes: 45
summary: Explain how open table formats turn files into reliable tables, compare Delta Lake, Iceberg and Hudi, and keep a table healthy.
---

## The problem

Kettle Lane keeps orders as Parquet files in object storage. Four requests arrive in one week:

- A customer asks to be forgotten. Her rows are spread over 300 files, and Parquet files cannot be edited.
- Two jobs write to the same folder at the same moment, and one wipes out the other's work.
- An analyst wants the table exactly as it was last Friday.
- Someone adds a column, and old files break the reader.

A database handles all of this without thinking. A folder of files handles none of it. An **open table format** closes the gap. It does not replace Parquet. It adds metadata files that record which data files make up the table, at every version.

The three you will meet are **Delta Lake**, **Apache Iceberg** and **Apache Hudi**.

## The one idea they share

Data files are never changed. To change a table, you write new files, then record a new version of the list. Each version is called a **snapshot** (or a commit).

From that single idea you get almost everything:

- **Atomic commits:** the new version appears in one step or not at all.
- **Time travel:** old versions of the list still exist, so you can read them.
- **Safe readers:** a query keeps using the version it started with.
- **Fast planning:** the list also stores minimum and maximum values per file, so files that cannot match are skipped without being opened.

Two writers are handled with **optimistic concurrency**. Nobody takes a lock. Each writer prepares its work, then tries to commit on top of the version it read. If someone else committed first, it checks whether the two changes clash. If not, it tries again on the new version. If they do, it fails.

Here is a tiny format in plain Python that shows these ideas.

```python
class Table:
    def __init__(self):
        self.files = {}                      # name -> rows; never changed once written
        self.log = [frozenset()]             # version -> set of live file names

    def read(self, version=-1):
        return sorted(r for f in self.log[version] for r in self.files[f])

    def commit(self, read_version, add=None, remove=()):
        """add: {file: rows}. Fails if a file we want to remove has gone since we read."""
        gone = set(remove) - self.log[-1]
        if gone:
            raise RuntimeError(f"conflict: {sorted(gone)} already replaced since version {read_version}")
        self.files.update(add or {})
        self.log.append((self.log[-1] - set(remove)) | set(add or {}))
        return len(self.log) - 1

t = Table()
t.commit(0, add={"a.parquet": ["asha 60", "ben 85"]})
t.commit(1, add={"b.parquet": ["chen 40"]})
print("version 2:", t.read())

# Delete Ben: rewrite the file that holds him, without him
t.commit(2, add={"a2.parquet": ["asha 60"]}, remove=["a.parquet"])
print("version 3:", t.read())
print("time travel to version 2:", t.read(2))

# Writer X read version 2 and also wants to change a.parquet
try:
    t.commit(2, add={"a3.parquet": ["asha 65", "ben 85"]}, remove=["a.parquet"])
except RuntimeError as e:
    print(e)

# Writer Y also read version 2 but only appends: no clash
t.commit(2, add={"c.parquet": ["dana 20"]})
print("version 4:", t.read())
```

```output
version 2: ['asha 60', 'ben 85', 'chen 40']
version 3: ['asha 60', 'chen 40']
time travel to version 2: ['asha 60', 'ben 85', 'chen 40']
conflict: ['a.parquet'] already replaced since version 2
version 4: ['asha 60', 'chen 40', 'dana 20']
```

Look at version 2 after Ben is deleted. He is still there. That matters for privacy, and we come back to it.

## Two ways to change a row

**Copy-on-write:** rewrite every file that contains a changed row. Writes are heavy. Reads are fast, because files are always clean.

**Merge-on-read:** leave the data file alone and write a small note, such as "row 4,112 in this file is deleted". Writes are light. Reads do extra work to apply the notes, until a clean-up job merges them.

Choose by the workload. A table updated once a night and read all day suits copy-on-write. A table fed by a stream of changes suits merge-on-read.

In Delta these notes are **deletion vectors**. In Iceberg they are **delete files** in format version 2 and deletion vectors in version 3. In Hudi, merge-on-read is a table type that keeps changes in log files next to the base files.

## How each one stores its metadata

```flow
{
 "title": "How a query finds its files",
 "nodes": [
  {
   "id": "cat",
   "label": "Catalog",
   "col": 0,
   "row": 1,
   "detail": "Turns a table name into the location of the current metadata."
  },
  {
   "id": "dlog",
   "label": "Delta: _delta_log",
   "col": 1,
   "row": 0,
   "detail": "Numbered JSON commits, one per version, plus Parquet checkpoints that sum up the log so readers need not replay it all."
  },
  {
   "id": "imeta",
   "label": "Iceberg: metadata file",
   "col": 1,
   "row": 1,
   "detail": "A JSON file with schema, partition rules and the list of snapshots. A commit swaps the pointer to a new one."
  },
  {
   "id": "htime",
   "label": "Hudi: timeline",
   "col": 1,
   "row": 2,
   "detail": "The .hoodie folder records every action on the table in time order: commits, compactions, cleans."
  },
  {
   "id": "iman",
   "label": "Iceberg: manifests",
   "col": 2,
   "row": 1,
   "detail": "A manifest list per snapshot points at manifests. Manifests list data files with column statistics, so files can be skipped."
  },
  {
   "id": "hidx",
   "label": "Hudi: indexes",
   "col": 2,
   "row": 2,
   "detail": "Can map a record key to the file that holds it, so an update finds its row without a wide scan."
  },
  {
   "id": "data",
   "label": "Parquet data files",
   "col": 3,
   "row": 1,
   "detail": "The rows themselves. Much the same in all three."
  }
 ],
 "edges": [
  [
   "cat",
   "dlog"
  ],
  [
   "cat",
   "imeta"
  ],
  [
   "cat",
   "htime"
  ],
  [
   "dlog",
   "data",
   "list and stats"
  ],
  [
   "imeta",
   "iman"
  ],
  [
   "iman",
   "data",
   "list and stats"
  ],
  [
   "htime",
   "hidx"
  ],
  [
   "hidx",
   "data",
   "file groups"
  ]
 ]
}
```

## What is different in daily use

| | Delta Lake | Iceberg | Hudi |
|---|---|---|---|
| Strong point | Simple, deep Spark and Databricks support | Widest choice of engines and vendors | Frequent upserts by key, incremental reads |
| Metadata | Transaction log | Tree of metadata files | Timeline plus metadata table |
| Layout control | Partitions, or liquid clustering with `CLUSTER BY` | Hidden partitioning, which can change later | Partitions, indexes, clustering |
| Row changes | Copy-on-write or deletion vectors | Copy-on-write or merge-on-read | Table type: COW or MOR |
| Read changes only | Change data feed, off by default | Incremental reads of appends | Incremental and CDC queries built in |

**Hidden partitioning** deserves a word. In an old-style table you add a `day` column and every user must filter on it. Iceberg stores the rule `day(order_ts)` instead. Users filter on `order_ts`, and Iceberg skips files by itself. You can later switch from days to hours. Old data keeps the old layout and new data uses the new one.

**Liquid clustering** is Delta's answer to choosing partitions. You name up to four columns, and `OPTIMIZE` groups the data by them. You can change the columns later. It cannot be combined with partitions or `ZORDER`.

## The syntax side by side

These statements are for Spark SQL. They were not run here.

```sql
-- Create
CREATE TABLE orders (id BIGINT, city STRING, order_ts TIMESTAMP) USING delta CLUSTER BY (city);
CREATE TABLE cat.db.orders (id BIGINT, city STRING, order_ts TIMESTAMP)
  USING iceberg PARTITIONED BY (day(order_ts));
CREATE TABLE orders_h (id BIGINT, order_ts TIMESTAMP, city STRING) USING hudi
  TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'order_ts')
  PARTITIONED BY (city);

-- Time travel
SELECT * FROM orders VERSION AS OF 12;                                  -- Delta
SELECT * FROM cat.db.orders TIMESTAMP AS OF '2026-03-06 18:00:00';      -- Iceberg
SELECT * FROM orders_h TIMESTAMP AS OF '2026-03-06 18:00:00.000';       -- Hudi

-- Look at the history
DESCRIBE HISTORY orders;                                                -- Delta
SELECT * FROM cat.db.orders.snapshots;                                  -- Iceberg

-- Undo a bad write
RESTORE TABLE orders TO VERSION AS OF 12;                               -- Delta
CALL cat.system.rollback_to_snapshot('db.orders', 4821937465092817364); -- Iceberg

-- Change the partition rule without rewriting old data (Iceberg SQL extensions)
ALTER TABLE cat.db.orders REPLACE PARTITION FIELD order_ts_day WITH hour(order_ts);
```

In older Hudi examples you will see `preCombineField` where newer documentation uses `orderingFields`. It decides which version of a record wins when two arrive with the same key.

## In production

A table format gives you a database's features and a database's chores. If nobody does the chores, the table gets slower and more expensive each week.

| Chore | Why | Delta | Iceberg |
|---|---|---|---|
| Compact small files | Thousands of tiny files slow planning and reading | `OPTIMIZE` | `rewrite_data_files` |
| Remove old versions | Old files cost storage | `VACUUM`, 7 days by default | `expire_snapshots`, 5 days by default |
| Remove stray files | Failed jobs leave files behind | `VACUUM` | `remove_orphan_files`, 3 days by default |

Hudi can run compaction and cleaning as part of writing. By default its cleaner keeps the versions needed for the last 10 commits.

- **Time travel ends where clean-up begins.** After `VACUUM`, versions that need the removed files cannot be read. It is not a backup.
- **"Deleted" rows live on.** A delete request is finished only when the files holding the row are rewritten *and* old versions are cleaned up. With Delta deletion vectors, run `REORG TABLE ... APPLY (PURGE)`, then `VACUUM` once the retention period has passed.
- **Never set clean-up retention shorter than your longest query or job.** It may delete files still being read.
- **Avoid many jobs updating the same rows.** Appends rarely clash. Updates, deletes and compaction can. Split the work by partition, or run it in turn.
- **Upgrades are one-way for old readers.** Turning on a new feature can lock out engines that do not know it. Iceberg version 3 adds deletion vectors, row lineage and a `variant` type, while new tables still default to version 2. Check each engine you use before upgrading.
- **You can sometimes serve two formats.** Delta's UniForm writes Iceberg or Hudi metadata for a Delta table, so other engines can read one copy of the data.

**How to choose:** if your team lives in Databricks or Spark, Delta is the easy path. If several engines and vendors must share the tables, Iceberg is the common ground. If the main job is constant upserts by key, look closely at Hudi. A format your platform supports well beats one with a longer feature list.

> **Interview:** Do not recite features. Say: "They all version a list of immutable files. They differ in how the list is stored, how rows are updated and which engines support them. I would choose by engine support first."

## Common mistakes

- **Never running maintenance.** Symptom: queries slow down week by week and storage grows. Fix: schedule compaction and clean-up from day one, or use a platform that does it for you.
- **Partitioning by a column with many values,** such as customer id. Symptom: hundreds of thousands of tiny files. Fix: partition by day or month, or use clustering or bucketing.
- **Deleting files by hand.** Symptom: "file not found" on every read. Fix: use only the format's own commands.
- **Relying on time travel as a backup.** Symptom: the version you need was cleaned up. Fix: keep separate copies or longer retention for what matters.
- **`MERGE` with duplicate keys in the source.** Symptom: the merge fails because several source rows match one target row. Fix: remove duplicates first, keeping the newest.

## Practice

```exercise
{
 "task": "Add clean-up to the tiny Table class: write vacuum(table, keep) that keeps the newest `keep` versions and deletes data files that none of them use. Then show that Ben is really gone and that time travel to version 2 fails.",
 "hint": "Work out the set of files used by the last `keep` versions. Everything else in table.files can go.",
 "solution": "def vacuum(table, keep):\n    needed = set().union(*table.log[-keep:])\n    for name in list(table.files):\n        if name not in needed:\n            del table.files[name]\n            print(\"deleted\", name)\n\nvacuum(t, keep=2)\nprint(\"current:\", t.read())\nprint(\"Ben still stored:\", any(\"ben\" in r for rows in t.files.values() for r in rows))\ntry:\n    t.read(2)\nexcept KeyError as e:\n    print(\"version 2 cannot be read, missing file\", e)\n\n# Result\n# deleted a.parquet\n# current: ['asha 60', 'chen 40', 'dana 20']\n# Ben still stored: False\n# version 2 cannot be read, missing file 'a.parquet'",
 "lang": "python"
}
```

```exercise
{
 "task": "Choose copy-on-write or merge-on-read, and a file layout, for: (a) a product table of 2 million rows, rebuilt nightly, read by dashboards all day, (b) an orders table receiving changes from PostgreSQL every minute, read mostly for the last 7 days.",
 "hint": "Who pays, the writer or the reader? Then ask what most queries filter on.",
 "solution": "(a) Copy-on-write. One write a night, many reads. The table is small, so no partitions are needed. Partitioning would only create small files.\n(b) Merge-on-read, so that each small batch does not rewrite big files. Partition by order day, because reads filter on recent days. Run compaction often, at least on the recent days, so that reads stay fast.",
 "lang": "text"
}
```

## Check yourself

```quiz
[
 {
  "q": "What do all three formats have in common?",
  "options": [
   "A versioned list of immutable data files",
   "A new file type that replaces Parquet",
   "A server that must always be running"
  ],
  "answer": 0,
  "why": "The data stays in ordinary files, usually Parquet. The formats are files plus a set of rules, not a running server."
 },
 {
  "q": "A table is updated every minute and read a few times a day. Which approach suits the writes?",
  "options": [
   "Copy-on-write",
   "Dropping and recreating the table",
   "Merge-on-read"
  ],
  "answer": 2,
  "why": "Copy-on-write would rewrite whole files each minute for a few changed rows. The readers here can afford a little merging."
 },
 {
  "q": "You ran DELETE for one person on a Delta table. Is the data gone from storage?",
  "options": [
   "Yes, at once",
   "Not until the old files are cleaned up",
   "Yes, if the table is partitioned"
  ],
  "answer": 1,
  "why": "Older versions still use the old files. They must be rewritten if deletion vectors are used, and then removed by VACUUM after the retention period."
 },
 {
  "q": "Two jobs append different files to the same table at once. What normally happens?",
  "options": [
   "One job's data is lost",
   "Both jobs fail",
   "The table is locked until the first job ends",
   "Both succeed, one after the other"
  ],
  "answer": 3,
  "why": "Optimistic concurrency retries the second commit on top of the first, and appends do not clash. Two updates to the same files would be different."
 },
 {
  "q": "What is hidden partitioning in Iceberg?",
  "options": [
   "Partitions only administrators can see",
   "The table stores a rule on a column, so users filter on the column itself",
   "Encryption of partition folders"
  ],
  "answer": 1,
  "why": "Users filter on the timestamp, and Iceberg works out which days or hours to read."
 }
]
```

```cards
[
 {
  "q": "What is a snapshot in a table format?",
  "a": "One version of the table: a recorded list of the live data files."
 },
 {
  "q": "Copy-on-write in one line?",
  "a": "Rewrite the files that contain changed rows. Heavy writes, fast reads."
 },
 {
  "q": "Merge-on-read in one line?",
  "a": "Write small change files and combine them when reading. Light writes, slower reads."
 },
 {
  "q": "What is optimistic concurrency?",
  "a": "Prepare without locks, then commit only if nobody made a clashing change first."
 },
 {
  "q": "What does VACUUM do in Delta?",
  "a": "Removes data files no longer needed and older than the retention period, 7 days by default."
 },
 {
  "q": "Which Iceberg procedure removes old versions?",
  "a": "expire_snapshots."
 },
 {
  "q": "What is a deletion vector?",
  "a": "A compact mark that says which rows in a data file are deleted, without rewriting the file."
 },
 {
  "q": "Best first question when choosing a format?",
  "a": "Which engines must read and write it, and how well do they support it?"
 }
]
```

## Sources

- [Delta Lake: Table utility commands](https://docs.delta.io/delta-utility/)
- [Delta Lake: Liquid clustering](https://docs.delta.io/delta-clustering/)
- [Apache Iceberg: Table spec](https://iceberg.apache.org/spec/)
- [Apache Iceberg: Spark procedures](https://iceberg.apache.org/docs/latest/spark-procedures/)
- [Apache Hudi: Table and query types](https://hudi.apache.org/docs/table_types)
- [Apache Hudi: Cleaning](https://hudi.apache.org/docs/cleaning)
