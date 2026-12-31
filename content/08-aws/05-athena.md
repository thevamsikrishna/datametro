---
title: Athena
level: intermediate
minutes: 35
summary: Query files in S3 with SQL, cut the data each query scans, and run Athena safely from code.
---

## The problem

Three years of web logs sit in S3 as compressed JSON. A manager asks how many people visited the returns page last Tuesday. Loading everything into a database would take days and would need a server that is idle afterwards.

You want to point SQL at the files and get the answer. **Amazon Athena** does that. There is no server to create. You write SQL, Athena finds the files through the [Glue Data Catalog](#/08-aws/04-glue), reads them in parallel, and gives you the result.

The catch: with the standard pricing model you are billed for the **data scanned**. A careless query over three years of JSON reads all of it to answer a question about one day. Learning Athena is mostly learning to scan less.

## How a query runs

```steps
{"title":"Life of an Athena query","steps":[
{"title":"Submit","text":"You send SQL to a **workgroup**. The workgroup holds the settings: engine version, result location, limits."},
{"title":"Look up","text":"Athena asks the Data Catalog for the table: columns, format, location, partitions."},
{"title":"Prune","text":"The filter on the partition column removes whole folders. With Iceberg, statistics in the metadata remove single files too."},
{"title":"Read","text":"Workers read the remaining files. From Parquet they take only the columns you named and skip blocks that cannot match."},
{"title":"Compute","text":"Joins and aggregates run in memory across workers."},
{"title":"Store the result","text":"The result goes to your S3 location, or stays in Athena-managed storage for 24 hours if the workgroup uses managed query results."}
]}
```

The SQL engine, Athena engine version 3, is based on the open-source engine Trino. Athena also offers DuckDB as an engine choice for a workgroup and can run Apache Spark. This lesson uses the standard SQL engine.

## Four ways to scan less

| Method | Why it helps |
| --- | --- |
| Partition by a filtered column | Whole folders are never opened |
| Use Parquet or ORC | Only the named columns are read |
| Compress | Fewer bytes on disk are fewer bytes scanned |
| Merge small files | Less time opening files, and better compression |

Together these often change a query from "all of it" to "almost nothing". `SELECT *` cancels the second one. `LIMIT 10` often does not reduce the scan as much as people hope, so do not use it as a cost control.

## Worked example

**Step 1: describe the raw logs.** This table uses **partition projection**. Athena calculates the partitions from a rule, so nobody has to register each new day.

```sql
CREATE EXTERNAL TABLE shop_raw.clicks (
  user_id    string,
  page       string,
  event_time string,
  device     struct<os:string, browser:string>
)
PARTITIONED BY (dt string)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://my-company-raw/clicks/'
TBLPROPERTIES (
  'projection.enabled'          = 'true',
  'projection.dt.type'          = 'date',
  'projection.dt.format'        = 'yyyy-MM-dd',
  'projection.dt.range'         = '2024-01-01,NOW',
  'storage.location.template'   = 's3://my-company-raw/clicks/dt=${dt}/'
);
```

**Step 2: ask the question, with the partition in the filter.**

```sql
SELECT count(DISTINCT user_id) AS visitors
FROM shop_raw.clicks
WHERE dt = '2026-03-03'
  AND page = '/returns';
```

Without the `dt` line, Athena would read every day since 2024.

**Step 3: convert to Parquet for repeated use.** CTAS means *create table as select*.

```sql
CREATE TABLE shop_curated.clicks_2026_03
WITH (
  format            = 'PARQUET',
  write_compression = 'ZSTD',
  external_location = 's3://my-company-curated/clicks_2026_03/',
  partitioned_by    = ARRAY['dt']
) AS
SELECT user_id,
       page,
       CAST(from_iso8601_timestamp(event_time) AT TIME ZONE 'UTC'
            AS timestamp(3)) AS event_ts_utc,
       device.os AS os,
       dt
FROM shop_raw.clicks
WHERE dt BETWEEN '2026-03-01' AND '2026-03-31';
```

The partition column must be last in the select. One CTAS or `INSERT INTO` can write at most 100 partitions, and the target location must be empty.

**Step 4: tables that change.** Files behind a normal external table cannot be updated by row. With an **Iceberg** table, Athena supports `UPDATE`, `DELETE`, `MERGE` and time travel:

```sql
MERGE INTO shop_curated.customers t
USING shop_raw.customer_changes s
ON t.customer_id = s.customer_id
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED THEN UPDATE SET email = s.email, city = s.city
WHEN NOT MATCHED AND s.op <> 'D' THEN
  INSERT (customer_id, email, city) VALUES (s.customer_id, s.email, s.city);

-- What did the table look like yesterday?
SELECT count(*) FROM shop_curated.customers
FOR TIMESTAMP AS OF (current_timestamp - interval '1' day);

-- Combine small files, then remove old snapshots
OPTIMIZE shop_curated.customers REWRITE DATA USING BIN_PACK;
VACUUM shop_curated.customers;
```

The source must have only one row per customer, or `MERGE` raises an error. Athena creates Iceberg version 2 tables. AWS documents that Athena SQL cannot read version 3 tables made by Glue 6.0, so keep shared tables on version 2.

## Running Athena from Python

`start_query_execution` returns at once with an ID. The query runs in the background, so your code must wait and check the final state.

```python
import time
import boto3

athena = boto3.client("athena")

def run_query(sql: str, workgroup: str, database: str, max_wait: int = 900) -> dict:
    qid = athena.start_query_execution(
        QueryString=sql,
        WorkGroup=workgroup,
        QueryExecutionContext={"Database": database},
    )["QueryExecutionId"]

    deadline = time.time() + max_wait
    while time.time() < deadline:
        info = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = info["Status"]["State"]
        if state == "SUCCEEDED":
            return {"id": qid, "bytes": info["Statistics"]["DataScannedInBytes"]}
        if state in ("FAILED", "CANCELLED"):
            raise RuntimeError(f"{qid} {state}: {info['Status'].get('StateChangeReason')}")
        time.sleep(2)

    athena.stop_query_execution(QueryExecutionId=qid)
    raise TimeoutError(f"{qid} stopped after {max_wait} s")
```

Log the `bytes` value. It is the simplest early warning for an expensive query. Never build SQL by joining text that a user typed; use query parameters for that.

## In production

**Workgroups per team.** Give each team its own workgroup with a limit on the bytes one query may scan. A query above the limit is cancelled. Workgroups also separate permissions and cost reports.

```bash
aws athena create-work-group --name analytics \
  --configuration '{
    "EnforceWorkGroupConfiguration": true,
    "PublishCloudWatchMetricsEnabled": true,
    "BytesScannedCutoffPerQuery": 107374182400,
    "ResultConfiguration": {"OutputLocation": "s3://my-company-athena-results/analytics/"}
  }'
```

This cancels a query after 100 GB (107,374,182,400 bytes).

**Limits.** By default a `SELECT`, CTAS or `INSERT` may run for 30 minutes, and you can request more, up to 240. The number of queries running or waiting depends on the Region; above it you get `TooManyRequestsException`. For steady, predictable capacity you can buy capacity reservations.

**Permissions.** The person running a query needs access to Athena, to the Glue catalog, to the S3 data, and to the result location. Lake Formation can replace the direct data access and hide columns or rows.

**Results are data too.** The results bucket holds copies of what people queried, possibly personal data. Encrypt it and expire files after some days, or use managed query results.

**When to leave Athena.** If hundreds of users refresh dashboards all day, or every query joins many large tables, a warehouse gives more stable speed. See [Redshift](#/08-aws/09-redshift).

> **Interview:** "An Athena query is slow and expensive. What do you check?" Partition filter first, then file format, then number and size of files, then the columns selected, then the join order and skew. Show the `EXPLAIN` plan or the query statistics to prove which it was.

## Common mistakes

- **No partition filter.** Symptom: "data scanned" equals the whole table. Fix: filter on the partition column directly, with a matching type and no function around it.
- **Zero rows from a new table.** Symptom: the files exist but the query is empty. Fix: partitions were not registered. Run `MSCK REPAIR TABLE`, add them, or use projection. Check the location, too.
- **`HIVE_BAD_DATA` or `HIVE_PARTITION_SCHEMA_MISMATCH`.** Symptom: one day breaks the query. Fix: a file has a different type from the table. Compare the schemas and rewrite that partition.
- **A CTAS that fails halfway.** Symptom: the next attempt says the location is not empty, or old partial files appear in results. Fix: delete the target prefix before retrying.
- **Using Athena like an application database.** Symptom: a web page waits seconds for one row. Fix: store single-row lookups in DynamoDB or PostgreSQL.

## Practice

```exercise
{"task":"This query scans the whole clicks table. Rewrite it so that it reads only one week and only needed columns:\n\nSELECT * FROM shop_raw.clicks WHERE date(from_iso8601_timestamp(event_time)) >= DATE '2026-03-01' LIMIT 100","hint":"Which column is the partition? A filter on event_time cannot skip folders.","solution":"SELECT user_id, page, event_time\nFROM shop_raw.clicks\nWHERE dt BETWEEN '2026-03-01' AND '2026-03-07'\nLIMIT 100;\n\n-- dt is the partition column, so only seven folders are read.\n-- The files are JSON, so fewer columns do not cut the scan here.\n-- After conversion to Parquet they do.","lang":"sql"}
```

```exercise
{"task":"Create an Iceberg table shop_curated.refunds with refund_id, order_id, amount and refunded_at, partitioned by day of refunded_at.","hint":"Iceberg tables use CREATE TABLE without EXTERNAL, a LOCATION and one table property. Partition transforms include day().","solution":"CREATE TABLE shop_curated.refunds (\n  refund_id   string,\n  order_id    string,\n  amount      decimal(12,2),\n  refunded_at timestamp\n)\nPARTITIONED BY (day(refunded_at))\nLOCATION 's3://my-company-curated/refunds/'\nTBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet');","lang":"sql"}
```

## Check yourself

```quiz
[
{"q":"What mainly decides the bill for a query in the standard model?","options":["The number of rows returned","The time it ran","The number of users","The amount of data scanned"],"answer":3,"why":"Bytes scanned decide the cost. A query that returns one row can still scan terabytes."},
{"q":"What does partition projection do?","options":["Calculates partitions from a rule, so they need not be registered","Copies partitions to another Region","Sorts rows inside files","Turns JSON into Parquet"],"answer":0,"why":"Athena works out the folder names from table properties. It does not change any file."},
{"q":"Why does naming two columns help with Parquet but not with JSON?","options":["JSON has no columns at all","Parquet stores each column separately, while a JSON line must be read completely","Athena ignores JSON filters","Parquet files are always smaller than JSON"],"answer":1,"why":"In a columnar file, unneeded columns are skipped. In JSON every line is read to find the fields."},
{"q":"Which table type lets Athena run MERGE and DELETE by row?","options":["CSV external table","Any partitioned table","Iceberg table","A view"],"answer":2,"why":"Row-level changes need a transactional table format. Athena supports them for Iceberg tables."},
{"q":"start_query_execution returned an ID. Is the query finished?","options":["Yes, the result is ready","No, you must check its state","Yes, unless an error was raised","Only if the workgroup is enforced"],"answer":1,"why":"The call only starts the query. A later failure appears in the state, not as an exception from this call."}
]
```

```cards
[
{"q":"Which open-source engine is Athena engine version 3 based on?","a":"Trino."},
{"q":"Four ways to scan less data?","a":"Partition, use columnar files, compress, and merge small files."},
{"q":"What is CTAS?","a":"CREATE TABLE AS SELECT: run a query and store the result as a new table."},
{"q":"Partition limit for one CTAS or INSERT?","a":"100 partitions per statement."},
{"q":"How do you stop one user from scanning too much?","a":"Put them in a workgroup with a per-query data limit and enforce its settings."},
{"q":"Two Iceberg maintenance commands in Athena?","a":"OPTIMIZE ... REWRITE DATA USING BIN_PACK, and VACUUM."},
{"q":"Default time limit of a SELECT in Athena?","a":"30 minutes, which can be raised on request."}
]
```

## Sources

- [Athena service quotas](https://docs.aws.amazon.com/athena/latest/ug/service-limits.html)
- [Supported types for partition projection](https://docs.aws.amazon.com/athena/latest/ug/partition-projection-supported-types.html)
- [Considerations and limitations for CTAS queries](https://docs.aws.amazon.com/athena/latest/ug/ctas-considerations-limitations.html)
- [MERGE INTO](https://docs.aws.amazon.com/athena/latest/ug/merge-into-statement.html)
- [Managed query results](https://docs.aws.amazon.com/athena/latest/ug/managed-results.html)
- [Athena engine versioning](https://docs.aws.amazon.com/athena/latest/ug/engine-versions.html)
