---
title: Hive
level: intermediate
minutes: 40
summary: Create Hive tables over files in HDFS, load and query them by partition without breaking other days, and avoid the drops and scans that hurt.
---

## The problem

The shop's order files sit in HDFS, one folder per day. An analyst wants yesterday's sales. Without help she must know the folder, the file format, the column order, and how to write a distributed program.

She knows SQL. So the wish is simple: "let me treat this folder as a table."

**Apache Hive** does that. It stores a description of the folder (columns, format, location) and turns SQL into jobs that run on the cluster. It is not a database that owns a private storage engine. The files stay ordinary files, and other tools can read them.

**Which version?** The Hive project supports only its newest line. At the end of 2026 that is 4.2. The 1.x, 2.x and 3.x lines are end of life in the open-source project. You will still meet them inside vendor distributions, where the vendor supplies the patches. Run `SELECT version();` before you trust any article, including this one.

## The parts

```flow
{"title":"What happens to one query","nodes":[{"id":"client","label":"Beeline or BI tool","col":0,"row":0,"detail":"Sends SQL over JDBC, usually to port 10000. **Beeline** is the command line client."},{"id":"hs2","label":"HiveServer2","col":1,"row":0,"detail":"Accepts the connection, checks who you are, parses and optimises the query, and starts the work."},{"id":"hms","label":"Metastore","col":1,"row":1,"detail":"A service with its own small relational database. Holds columns, formats, folder locations, partitions and statistics. No rows of your data. Spark and Trino can use it too."},{"id":"tez","label":"Tez on YARN","col":2,"row":0,"detail":"The engine that runs the plan as distributed tasks. Hive 4 uses Tez by default. The older MapReduce engine is deprecated."},{"id":"hdfs","label":"Files in HDFS","col":3,"row":0,"detail":"The real data, for example ORC files. If the metastore says a partition exists but the folder is empty, the query returns no rows and no error."}],"edges":[["client","hs2","SQL"],["hs2","hms","which files?"],["hs2","tez","run plan"],["tez","hdfs","read and write"]]}
```

The **metastore** is the part that outlives everything else. Many companies stopped using Hive's SQL engine years ago but still use its metastore as the table list for Spark and Trino.

This design is called **schema on read**. Hive does not check files when they arrive. It applies the description when you query. If the file has text where the table says number, the query usually gives `NULL` and not an error. So a wrong description shows up as strange data, not as a failure.

## Managed and external tables

| | Managed table | External table |
|---|---|---|
| Created with | `CREATE TABLE` | `CREATE EXTERNAL TABLE` |
| Who owns the files | Hive | Somebody else |
| `DROP TABLE` | Deletes the data | Removes only the description |
| Row updates (ACID) | Possible | No |
| Good for | Tables only Hive writes | Files that other tools also use |

There is one trap. Since Hive 4.0, an external table with the property `external.table.purge = 'true'` **does** lose its files on drop. Some setups add that property for you. So always look first:

```sql
DESCRIBE FORMATTED shop.orders;   -- check Table Type, Location and external.table.purge
```

## Worked example: raw to clean orders

A partner drops CSV files. We describe them as they are, then write a clean copy.

**Step 1. The raw table.** Everything is text, because we do not trust the file yet.

```sql
CREATE DATABASE IF NOT EXISTS shop;

CREATE EXTERNAL TABLE shop.orders_raw (
  order_id    STRING,
  customer_id STRING,
  amount      STRING,
  status      STRING
)
PARTITIONED BY (dt STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/data/raw/orders'
TBLPROPERTIES ('skip.header.line.count' = '1');
```

`dt` is the **partition** column. Each value is a folder, such as `/data/raw/orders/dt=2026-12-29`. The value comes from the folder name, not from the file.

This simple reader splits on every comma, even inside quotes. For files with quoted text, use the CSV reader `org.apache.hadoop.hive.serde2.OpenCSVSerde`. A **SerDe** (serializer and deserializer) is the piece of code that turns bytes into columns.

**Step 2. Tell Hive about the new folder.** Copying a file into HDFS does not inform the metastore. This is the most common reason for "the file is there but the query is empty".

```sql
ALTER TABLE shop.orders_raw ADD IF NOT EXISTS PARTITION (dt = '2026-12-29');
```

`MSCK REPAIR TABLE shop.orders_raw;` finds all missing folders at once. It must list the whole table, so use it for repairs and not in every run. By default it only adds. Use `MSCK REPAIR TABLE ... SYNC PARTITIONS` to also forget folders that are gone.

**Step 3. The clean table.** **ORC** is a columnar format: values of one column are stored together, with minimum and maximum values that let Hive skip parts of a file.

```sql
CREATE EXTERNAL TABLE shop.orders (
  order_id    BIGINT,
  customer_id BIGINT,
  amount      DECIMAL(12,2),
  status      STRING
)
PARTITIONED BY (dt STRING)
STORED AS ORC
LOCATION '/data/clean/orders';
```

**Step 4. Load one day, safe to repeat.**

```sql
INSERT OVERWRITE TABLE shop.orders PARTITION (dt = '2026-12-29')
SELECT CAST(order_id AS BIGINT), CAST(customer_id AS BIGINT),
       CAST(amount AS DECIMAL(12,2)), lower(trim(status))
FROM (
  SELECT r.*, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY status) AS rn
  FROM shop.orders_raw r
  WHERE dt = '2026-12-29'
    AND CAST(order_id AS BIGINT) IS NOT NULL
) d
WHERE rn = 1;
```

`INSERT OVERWRITE` with a fixed partition replaces that day only. Run it twice and you get the same day, not double sales. `INSERT INTO` would add the rows again.

**Step 5. Query it.**

```sql
SELECT status, COUNT(*) AS orders, SUM(amount) AS sales
FROM shop.orders
WHERE dt = '2026-12-29'
GROUP BY status;
```

The filter on `dt` lets Hive read one folder. This is **partition pruning**. Run `EXPLAIN DEPENDENCY` before the query to see exactly which partitions it will read.

```steps
{"title":"How a load can delete the wrong days","steps":[{"title":"One day, named","text":"The partition value is written in the statement. Only this folder is replaced.","code":"INSERT OVERWRITE TABLE shop.orders PARTITION (dt = '2026-12-29')\nSELECT ..."},{"title":"Dynamic partitions","text":"Now `dt` comes from the data, as the last column. Hive replaces **every day that appears in the result**.","code":"INSERT OVERWRITE TABLE shop.orders PARTITION (dt)\nSELECT order_id, customer_id, amount, status, dt FROM ..."},{"title":"The accident","text":"Three late orders carry dt = 2026-12-01. That day had 60,000 orders. After the load it has three."},{"title":"The safety setting","text":"In `strict` mode Hive wants at least one fixed partition value, which blocks a fully dynamic overwrite. Older versions default to strict. Hive 4 defaults to `nonstrict`, so do not rely on it.","code":"SET hive.exec.dynamic.partition.mode;"},{"title":"The rule","text":"Overwrite only days for which the query has **all** the rows. Put late rows in by rebuilding the full old day."}]}
```

## Choosing partitions

A good partition column is one people filter on, with a moderate number of values and enough data in each. A day is the usual choice.

- **By `order_id`**: millions of folders with one tiny file each. The metastore and the NameNode both suffer.
- **By day**, with 20 MB per day: too small. Use the month.
- **By day and store**, 365 days and 800 stores: 292,000 folders a year. Use the day only, and let ORC skip by `store_id`.

If you need to skip on a second column, sort the data by it when you write. Then the minimum and maximum values in ORC become useful.

## Updates and deletes

Files in HDFS cannot be changed in the middle. Hive **ACID tables** support `UPDATE`, `DELETE` and `MERGE` by writing small **delta** files next to the base files. Readers combine them. A background job called **compaction** merges them later.

They need a managed table in ORC, the property `transactional = 'true'`, and a cluster configured for transactions (`hive.support.concurrency`, `DbTxnManager`, compaction). If compaction stops, reads get slower every day. Check with `SHOW COMPACTIONS;`.

For new tables, look at **Apache Iceberg**, which Hive 4 supports directly (`STORED BY ICEBERG`). Spark, Trino and others can update the same table safely. Other engines often cannot write to Hive ACID tables. See [table formats](#/04-modeling-warehousing/08-table-formats).

## In production

- **Back up the metastore database.** Without it you have folders with no meaning. Back it up in step with the files.
- **Collect statistics** after loads: `ANALYZE TABLE shop.orders PARTITION (dt='2026-12-29') COMPUTE STATISTICS FOR COLUMNS;`. The optimizer uses them to choose join order.
- **Watch file counts.** Many writers create many small files. Rewrite a finished day with one `INSERT OVERWRITE`.
- **Protect big tables** from full scans by requiring a partition filter: `SET hive.strict.checks.no.partition.filter = true;`.
- **Agree who writes.** Two engines writing one folder without a table format will overwrite each other.
- **Plan the exit.** In a move to the cloud, the table definitions, partitions and access rules must move with the files. See [migrating to cloud](#/11-on-prem/08-migration-to-cloud).

> **Interview:** "The file is in HDFS but the query returns nothing. Why?" Check the metastore first (`SHOW PARTITIONS`), then the location (`DESCRIBE FORMATTED`), then whether the filter uses the folder's exact value.

## Common mistakes

- **Forgetting to add the partition.** Symptom: files exist, zero rows. Fix: `ALTER TABLE ... ADD PARTITION` as part of the load.
- **`INSERT INTO` in a job that can be rerun.** Symptom: doubled sales after a retry. Fix: `INSERT OVERWRITE` for the whole partition.
- **Wrapping the partition column in a function.** Symptom: every folder is scanned. Fix: compare `dt` directly with a value, and check `EXPLAIN DEPENDENCY`.
- **Dropping a table to "recreate it".** Symptom: the data is gone. Fix: read `DESCRIBE FORMATTED` first; use `ALTER TABLE` where you can.
- **Adding a column in the middle of a CSV.** Symptom: amounts appear in the status column. Fix: text columns are read by position. Add new ones at the end, or use ORC or Parquet.

## Practice

```exercise
{"task":"The partner sends a corrected file for 2026-12-27. The raw partition already exists. Write the steps to bring the clean table up to date without touching other days.","hint":"The raw partition already points to the folder, so replacing the file is enough there.","solution":"-- 1. Replace the file in the same raw folder (shell)\n-- hdfs dfs -put -f orders.csv /data/raw/orders/dt=2026-12-27/\n\n-- 2. Rebuild only that day\nINSERT OVERWRITE TABLE shop.orders PARTITION (dt = '2026-12-27')\nSELECT CAST(order_id AS BIGINT), CAST(customer_id AS BIGINT),\n       CAST(amount AS DECIMAL(12,2)), lower(trim(status))\nFROM (SELECT r.*, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY status) AS rn\n      FROM shop.orders_raw r\n      WHERE dt = '2026-12-27' AND CAST(order_id AS BIGINT) IS NOT NULL) d\nWHERE rn = 1;\n\n-- 3. Check\nSELECT COUNT(*), SUM(amount) FROM shop.orders WHERE dt = '2026-12-27';\n\n-- If the new file has another name, delete the old one first, or both are read.","lang":"sql"}
```

```exercise
{"task":"Choose partition columns: (a) web clicks, 200 GB a day, always filtered by date; (b) store list, 800 rows; (c) invoices, 5 GB a year, filtered by month.","hint":"Think about the size of one partition. No partition is also an answer.","solution":"(a) By day. If one day is still too large to scan, sort by the next filter column.\n(b) None. The whole table is one tiny file.\n(c) By month at most: about 400 MB each. By day would give about 14 MB per folder, which is too small. No partition at all is also fine at this size.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"What does the metastore hold?","options":["Descriptions of tables: columns, formats, locations, partitions","A cached copy of recent rows","The results of finished queries"],"answer":0,"why":"Rows live in files. That is why losing the metastore hurts even when every file is safe."},{"q":"You drop an external table. What happens to the files?","options":["They are always deleted","They stay, unless the table has external.table.purge set to true","They move to the warehouse folder"],"answer":1,"why":"External normally means Hive does not own the files. The purge property changes that, so check it before a drop."},{"q":"A new folder dt=2026-12-30 is copied into HDFS. The query for that day is empty. Why?","options":["Hive needs a restart to see files","ORC files are hidden for one day","The metastore has not been told about the partition"],"answer":2,"why":"Hive reads the partitions listed in the metastore. Add it with ALTER TABLE or repair the table."},{"q":"Which load is safe to run twice for the same day?","options":["INSERT INTO ... PARTITION (dt='2026-12-29')","INSERT OVERWRITE ... PARTITION (dt='2026-12-29') with all rows of that day","LOAD DATA INPATH into the same partition"],"answer":1,"why":"It replaces the day with the same result. INSERT INTO adds the rows a second time."},{"q":"A text column contains 'abc' where the table says DECIMAL. What does Hive usually return?","options":["An error when the file is copied","An error when the table is created","NULL when you query"],"answer":2,"why":"This is schema on read. Hive did not look at the file when it arrived. Count NULLs to catch it."}]
```

```cards
[{"q":"HiveServer2","a":"The service that accepts SQL connections and runs queries."},{"q":"Metastore","a":"The service and database with table definitions, locations, partitions and statistics."},{"q":"Schema on read","a":"The table description is applied when you query, not when files arrive."},{"q":"Managed or external?","a":"Managed: Hive owns the files and a drop deletes them. External: a drop removes only the description, unless purge is set."},{"q":"Partition pruning","a":"Reading only the folders that match a filter on the partition column."},{"q":"SerDe","a":"The code that turns bytes in a file into columns and back."},{"q":"Compaction","a":"The background merge of delta files in Hive ACID tables. If it stops, reads slow down."},{"q":"Danger of a dynamic INSERT OVERWRITE","a":"It replaces every partition that appears in the result, even if the result has only a few rows for it."}]
```

## Sources

- [Apache Hive downloads and support policy](https://hive.apache.org/general/downloads/)
- [Hive data definition: tables, partitions, MSCK, purge](https://hive.apache.org/docs/latest/language/languagemanual-ddl/)
- [Hive data manipulation: INSERT OVERWRITE and dynamic partitions](https://hive.apache.org/docs/latest/language/languagemanual-dml/)
- [Managed and external tables](https://hive.apache.org/docs/latest/language/managed-vs--external-tables/)
- [Hive transactions](https://hive.apache.org/docs/latest/user/hive-transactions/)
- [Hive and Iceberg](https://hive.apache.org/docs/latest/user/hive-iceberg-integration/)
