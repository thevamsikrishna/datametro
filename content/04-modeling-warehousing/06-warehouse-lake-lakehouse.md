---
title: Warehouse, lake and lakehouse
level: intermediate
minutes: 35
summary: Explain what a warehouse, a data lake and a lakehouse each give you, and pick one for a given team and workload.
---

## The problem

Kettle Lane now has three kinds of data. There are tidy sales tables. There are 5 terabytes of website click logs in JSON. And there are product photos that the data science team wants to use.

The warehouse handles sales beautifully. But the photos do not fit in it, and loading every click costs more than anyone wants to pay for data that may never be used.

So someone puts the logs and photos in cloud storage, which is cheap. Six months later there are 40,000 folders. One is called `clicks_final_v2`. Nobody knows which is right, two jobs have overwritten each other, and a report read a folder while it was half written.

Each solution fixed one problem and made another. This lesson explains the three designs and what each one trades.

## The three designs

A **data warehouse** is a managed analytical database. You load data into tables with a fixed structure. It gives you SQL, speed, transactions and permissions. This is **schema on write**: data must fit the table before it gets in.

A **data lake** is a large store of files, usually in object storage such as S3, ADLS or Google Cloud Storage. Any format is allowed. This is **schema on read**: structure is applied when somebody reads the file. It is cheap and flexible, and it promises nothing about quality.

A **lakehouse** keeps the files in the lake but adds a thin layer of metadata on top, called an **open table format**: Delta Lake, Apache Iceberg or Apache Hudi. The metadata says which files belong to the table right now. That one addition brings transactions, updates, deletes and time travel to plain files.

| | Warehouse | Lake | Lakehouse |
|---|---|---|---|
| Stores | Tables | Any file | Tables made of open files, plus any file |
| Data types | Structured, semi-structured | Everything | Everything |
| Transactions | Yes | No | Yes, per table |
| Update or delete one row | Easy | Rewrite files by hand | Yes |
| Who can read the data | The warehouse engine | Any tool | Any engine that knows the format |
| Work you must do | Little | A lot | Some: compaction, clean-up |
| Typical risk | Cost, being tied to one vendor | Becoming a swamp | More moving parts |

> **Warning:** The lines are blurred now. Snowflake and BigQuery can read and write Iceberg tables. Databricks, a lakehouse product, sells SQL warehouses. Judge the features you need, not the label.

## What the metadata layer actually fixes

The core weakness of a plain lake is that a folder is the table. Any file inside counts, finished or not. Let us see it fail. A job must write three files and crashes after two.

```python
import json, os

def write(path, rows):
    with open(path, "w") as f:
        json.dump(rows, f)

def read_folder(folder):                      # a plain lake: every file in the folder counts
    rows = []
    for name in sorted(os.listdir(folder)):
        if name.startswith("part-"):
            rows += json.load(open(os.path.join(folder, name)))
    return rows

os.makedirs("sales")
write("sales/part-0.json", [100, 100])        # yesterday's data, total 200

try:                                          # today's job: three files, but it crashes
    write("sales/part-1.json", [50])
    write("sales/part-2.json", [50])
    raise RuntimeError("machine lost")
    write("sales/part-3.json", [50])
except RuntimeError as e:
    print("job failed:", e)

print("plain lake total:", sum(read_folder("sales")))
```

```output
job failed: machine lost
plain lake total: 300
```

The reader gets 300. That is neither yesterday's truth (200) nor today's (350). No error is shown.

Now add a tiny table format: one small file that lists which data files are in the table. Readers trust the list, not the folder. The list is replaced in a single step at the very end.

```python
def commit(folder, files):
    tmp = os.path.join(folder, "_table.tmp")
    write(tmp, files)
    os.replace(tmp, os.path.join(folder, "_table.json"))   # one atomic step

def read_table(folder):
    rows = []
    for name in json.load(open(os.path.join(folder, "_table.json"))):
        rows += json.load(open(os.path.join(folder, name)))
    return rows

commit("sales", ["part-0.json"])
print("after the crash, table total:", sum(read_table("sales")))

for i in (1, 2, 3):                            # rerun the job; nothing is visible yet
    write(f"sales/part-{i}.json", [50])
print("files written, not committed:", sum(read_table("sales")))
commit("sales", ["part-0.json", "part-1.json", "part-2.json", "part-3.json"])
print("after the commit:           ", sum(read_table("sales")))
```

```output
after the crash, table total: 200
files written, not committed: 200
after the commit:            350
```

Readers see the old total or the new total, never something in between. That is **atomicity**. The real formats add much more, but this is the heart of it. The lesson on [table formats](#/04-modeling-warehousing/08-table-formats) goes deeper.

## How the parts fit in a lakehouse

```flow
{
 "title": "Layers of a lakehouse",
 "nodes": [
  {
   "id": "src",
   "label": "Sources",
   "col": 0,
   "row": 1,
   "detail": "Apps, logs, files, streams. Structured or not."
  },
  {
   "id": "store",
   "label": "Object storage",
   "col": 1,
   "row": 1,
   "detail": "S3, ADLS or Cloud Storage. Holds the data files, usually Parquet. Cheap, durable, and separate from any engine."
  },
  {
   "id": "fmt",
   "label": "Table format",
   "col": 2,
   "row": 1,
   "detail": "Delta, Iceberg or Hudi. Tracks which files make up the table, its schema and its past versions."
  },
  {
   "id": "cat",
   "label": "Catalog",
   "col": 3,
   "row": 1,
   "detail": "Maps a table name to its current metadata, and often holds permissions. Examples: Unity Catalog, AWS Glue Data Catalog, an Iceberg REST catalog."
  },
  {
   "id": "sql",
   "label": "SQL engine",
   "col": 4,
   "row": 0,
   "detail": "Trino, Athena, Snowflake, Databricks SQL. Dashboards and analysts work here."
  },
  {
   "id": "spark",
   "label": "Spark",
   "col": 4,
   "row": 1,
   "detail": "Large batch and streaming jobs on the same tables."
  },
  {
   "id": "ml",
   "label": "Python and ML",
   "col": 4,
   "row": 2,
   "detail": "Data scientists read the same tables, plus images and other raw files."
  }
 ],
 "edges": [
  [
   "src",
   "store",
   "land files"
  ],
  [
   "store",
   "fmt",
   "files listed by"
  ],
  [
   "fmt",
   "cat",
   "registered in"
  ],
  [
   "cat",
   "sql",
   "find and read"
  ],
  [
   "cat",
   "spark",
   "find and read"
  ],
  [
   "cat",
   "ml",
   "find and read"
  ]
 ]
}
```

The key idea is **separation**: storage, format, catalog and engine are different parts, and you can change one without copying all the data. The price is that you must make the parts work together.

## Choosing

Start from the team, not from the technology.

- **Mostly tables, SQL people, a small team:** a warehouse. Less to run, faster to value.
- **Logs, images, machine learning, very large volumes, or several engines:** a lakehouse.
- **Only files to archive, or a landing area:** a plain lake is fine for that job.
- **Both groups at once:** many companies use a lakehouse for raw and cleaned data and a warehouse for the finished tables. It works well when you decide which one is the source of truth for each table.

You are choosing where to spend effort. A warehouse asks for money and gives you less to manage. A lakehouse asks for engineering and gives you openness.

## In production

- **A lake needs rules on day one.** Agree on naming, one owner per folder, a file format, and a catalog. Add those later and you will spend months guessing what old files mean.
- **Small files ruin performance.** A stream that writes every minute makes 1,440 files a day per partition. Schedule compaction, which joins small files into bigger ones.
- **Control access at the table, not only the bucket.** A person with direct bucket access goes around your column masks.
- **Never delete files from a table's folder by hand.** The metadata still lists them and every read will fail. Use the format's own clean-up command.
- **Check engine support before choosing a format.** "Supports Iceberg" may mean read only, or only some versions of the format.
- **Plan the exit.** Open files make moving easier, but catalogs, permissions and SQL dialects still tie you in.

> **Interview:** A good one-line answer: "A lakehouse is a lake whose files are managed by a transactional metadata layer, so it can behave like a warehouse without copying data into one."

## Common mistakes

- **Treating a lake as a dumping ground.** Symptom: nobody trusts or can find anything. Fix: a catalog, owners and defined layers such as the [medallion](#/04-modeling-warehousing/07-medallion).
- **Overwriting plain files while people read them.** Symptom: random missing-file errors or half totals. Fix: a table format with atomic commits.
- **Building a lakehouse for 20 GB of sales data.** Symptom: three engineers keep it alive. Fix: a warehouse, or even PostgreSQL.
- **Copying everything into both places.** Symptom: two answers to one question. Fix: name one source of truth per table, and let the other engine read it.
- **CSV and JSON as the long-term format.** Symptom: slow scans and types that change. Fix: keep raw as it arrived, then convert to [Parquet](#/01-foundations/06-file-formats).

## Practice

```exercise
{
 "task": "Pick warehouse, lake or lakehouse and defend it in two sentences: (a) a 12-person online shop with Shopify, Stripe and one analyst who knows SQL, (b) a car maker with 200 TB of sensor data, Spark jobs and three data science teams, (c) a bank that must keep raw message files for seven years and almost never reads them.",
 "hint": "Look at data types, volume, number of engines and the size of the team.",
 "solution": "(a) Warehouse. The data is tabular and small, and one analyst cannot also run compaction and catalogs.\n(b) Lakehouse. The volume and file types suit object storage, and Spark, SQL and ML can share one copy of the tables.\n(c) A plain lake, on an archive storage class with a retention lock. There is no need for a table layer until people query it often. A small catalog of what is stored is still worth having.",
 "lang": "text"
}
```

```exercise
{
 "task": "Extend the tiny table format. Write delete_rows(folder, bad_value) that removes a value from the table without ever changing an existing data file: write new files, then commit a new list. Show that the total changes and that the old file is still there.",
 "hint": "Data files are immutable. For each listed file containing the value, write a replacement with a new name, and put that name in the new list.",
 "solution": "def delete_rows(folder, bad_value):\n    new_list = []\n    for name in json.load(open(os.path.join(folder, \"_table.json\"))):\n        rows = json.load(open(os.path.join(folder, name)))\n        if bad_value in rows:\n            name = name.replace(\"part-\", \"part-v2-\")\n            write(os.path.join(folder, name), [r for r in rows if r != bad_value])\n        new_list.append(name)\n    commit(folder, new_list)\n\ndelete_rows(\"sales\", 100)\nprint(\"total:\", sum(read_table(\"sales\")))\nprint(\"old file still there:\", os.path.exists(\"sales/part-0.json\"))\n\n# Result\n# total: 150\n# old file still there: True",
 "lang": "python"
}
```

## Check yourself

```quiz
[
 {
  "q": "What does an open table format add to files in a lake?",
  "options": [
   "A faster disk",
   "A metadata layer that says which files make up the table",
   "A new data file format that replaces Parquet"
  ],
  "answer": 1,
  "why": "The data files are usually still Parquet. The list of files is what allows atomic commits, deletes and time travel."
 },
 {
  "q": "What does schema on read mean?",
  "options": [
   "The database checks every row when it is inserted",
   "The schema is stored inside each file name",
   "Structure is applied when the data is read"
  ],
  "answer": 2,
  "why": "Checking on insert is schema on write, which is how a warehouse works."
 },
 {
  "q": "A plain folder of Parquet files is being rewritten while a report runs. What can happen?",
  "options": [
   "The report may read a mix of old and new files",
   "The report waits for a lock",
   "The report always sees the old version"
  ],
  "answer": 0,
  "why": "A folder has no locks and no versions. Seeing one consistent version is exactly what a table format adds."
 },
 {
  "q": "Which team should probably choose a warehouse?",
  "options": [
   "One with petabytes of images",
   "One that needs four engines on the same data",
   "One that must archive raw files",
   "A small team with tabular data and SQL skills"
  ],
  "answer": 3,
  "why": "They get SQL, permissions and speed with little to operate. The other needs point to a lakehouse or a plain lake."
 },
 {
  "q": "Why must you not delete old files from a lakehouse table by hand?",
  "options": [
   "Object storage does not allow deletes",
   "The metadata may still list them, so reads fail",
   "It changes the table schema"
  ],
  "answer": 1,
  "why": "Storage will happily delete them. The table's current or past versions still point there, so use the clean-up command of the format."
 }
]
```

```cards
[
 {
  "q": "What is a data lake?",
  "a": "Files of any format in cheap storage, with structure applied when they are read."
 },
 {
  "q": "What is a lakehouse?",
  "a": "A lake plus a transactional metadata layer, so that files behave like database tables."
 },
 {
  "q": "What is schema on write?",
  "a": "Data must fit the table's structure before it is stored."
 },
 {
  "q": "Name three open table formats.",
  "a": "Delta Lake, Apache Iceberg and Apache Hudi."
 },
 {
  "q": "What does a catalog do?",
  "a": "Maps table names to their current metadata, and often controls access."
 },
 {
  "q": "What is compaction?",
  "a": "Joining many small files into fewer large ones, so that reads are faster."
 },
 {
  "q": "What is a data swamp?",
  "a": "A lake with no owners, names or catalog, where nobody can trust the data."
 }
]
```

## Sources

- [Databricks: What is a data lakehouse?](https://docs.databricks.com/aws/en/lakehouse/)
- [Apache Iceberg: Table spec](https://iceberg.apache.org/spec/)
- [Delta Lake: Introduction](https://docs.delta.io/)
- [Snowflake: Apache Iceberg tables](https://docs.snowflake.com/en/user-guide/tables-iceberg)
