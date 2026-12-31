---
title: BigQuery: partitioning, clustering and cost
level: advanced
minutes: 45
summary: Design tables that scan less, find out why a query is slow or expensive, and put hard limits on spending.
---

## The problem

The orders table has grown to 6 TB over four years. A dashboard shows one customer's orders for last week. Each refresh reads the whole table, because nothing tells BigQuery where last week is, or where that customer is. Twenty people have the dashboard open and it refreshes every five minutes.

The SQL is fine. The **layout** of the table is wrong. This lesson fixes the layout, then the query, then the limits. In that order, because each step makes the next one easier.

## Two ways to skip data

**Partitioning** cuts a table into separate parts by one column, usually a date. A filter on that column lets BigQuery ignore the other parts. This is called **partition pruning**.

**Clustering** sorts the data into blocks by up to four columns. BigQuery knows the range of values in each block. A filter on a clustered column lets it skip blocks that cannot match.

```flow
{"title":"What a good layout skips","nodes":[
{"id":"q","label":"Query","col":0,"row":0,"detail":"Orders of customer c-1042 for the last 7 days. It needs 3 of 40 columns."},
{"id":"t","label":"6 TB table","col":1,"row":0,"detail":"Without any layout, BigQuery reads the 3 columns for all four years."},
{"id":"p","label":"A few daily partitions","col":2,"row":0,"detail":"**Partition pruning.** About 8 of 1,460 days are left. This is known before the query starts, so the dry run already shows the smaller number."},
{"id":"b","label":"A few blocks","col":3,"row":0,"detail":"**Block pruning** by clustering. Known only while the query runs, so the real bytes are often lower than the estimate."},
{"id":"c","label":"3 columns","col":4,"row":0,"detail":"Columnar storage. Works in every table, but only if you do not write SELECT *."}
],"edges":[["q","t"],["t","p","filter on date"],["p","b","filter on customer"],["b","c","named columns"]]}
```

| Question | Partitioning | Clustering |
| --- | --- | --- |
| How many columns? | One | Up to four, order matters |
| Good for | Dates; deleting or replacing whole days | IDs and categories with many values |
| Cost known before running? | Yes | Only an upper limit |
| Limits | 10,000 partitions in a table; 4,000 changed by one job | Four columns |
| Too small to help? | Under about 10 GB per partition | Under about 64 MB per table or partition |

They work together. **Partition by the date in most filters, cluster by the columns people search or group by.**

## Rules for choosing

**Pick the grain by size.** Daily partitions for four years are about 1,460: fine. Hourly partitions reach 10,000 after about 14 months. If a day holds only a few megabytes, use monthly partitions and cluster by date. Many small partitions add metadata and slow queries down.

**Order the cluster columns.** Clustering by `customer_id, store_id` helps filters on `customer_id`, or on both. It does little for `store_id` alone, just as a phone book sorted by family name does not help you find everybody called Anna.

**Event date or load date?** Partition by the date that readers filter on, usually the event date. Late events then change old partitions, so your pipeline must rewrite a few recent days. Partitioning by arrival is simpler to load, but then a question about last Tuesday must search several partitions.

**One table, not one table per day.** Tables named `orders_20261229` are called *sharded*. Each has its own schema and permissions to check. Use partitions instead.

## Worked example

```sql
CREATE TABLE `shop-prod.sales.orders`
(
  order_id    STRING,
  order_ts    TIMESTAMP,
  customer_id STRING,
  store_id    INT64,
  amount      NUMERIC
)
PARTITION BY DATE(order_ts)
CLUSTER BY customer_id, store_id
OPTIONS (
  require_partition_filter = TRUE,
  partition_expiration_days = 1460
);
```

- `require_partition_filter` makes a query without a date filter **fail**. It is a strong guard against an accidental full scan.
- `partition_expiration_days` deletes old days by itself. Agree on the number with the business first.

You cannot add partitioning to an existing table. Create a new one with `CREATE TABLE ... PARTITION BY ... AS SELECT`, check it, then switch the names.

Now the query:

```sql
SELECT order_id, order_ts, amount
FROM `shop-prod.sales.orders`
WHERE order_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
  AND customer_id = 'c-1042';
```

### Filters that look right and do not prune

Pruning needs a filter whose value BigQuery knows before it reads the table.

```sql
-- Prunes: a constant, a parameter, or a function of the current time
WHERE DATE(order_ts) = DATE '2026-12-29'

-- Does not prune: the limit comes from another table
WHERE DATE(order_ts) = (SELECT MAX(day) FROM `shop-prod.ops.finished_days`)
```

Fix the second one in a script. Read the value first, then use it:

```sql
DECLARE last_day DATE DEFAULT (SELECT MAX(day) FROM `shop-prod.ops.finished_days`);

SELECT SUM(amount) FROM `shop-prod.sales.orders`
WHERE DATE(order_ts) = last_day;
```

Check the billed bytes afterwards, as always when you change a filter.

## Why is this query slow or expensive?

First ask which one it is. *Expensive* on on-demand billing means too many bytes. *Slow* usually means too much work after reading. Start with the history of jobs, which BigQuery keeps for 180 days:

```sql
SELECT
  user_email,
  job_id,
  ROUND(total_bytes_billed / POW(1024, 3), 1) AS gib_billed,
  ROUND(total_slot_ms / 1000 / 60, 1)         AS slot_minutes,
  TIMESTAMP_DIFF(end_time, start_time, SECOND) AS seconds,
  LEFT(query, 80) AS query_start
FROM `region-us-central1`.INFORMATION_SCHEMA.JOBS
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
  AND job_type = 'QUERY'
  AND (statement_type != 'SCRIPT' OR statement_type IS NULL)
ORDER BY total_bytes_billed DESC
LIMIT 20;
```

The `SCRIPT` filter avoids counting a script and its parts twice. Then open the job in the console and read its **execution graph**.

```steps
{"title":"Read an execution graph","steps":[
{"title":"Bytes read","text":"Much more than expected? Look for a missing partition filter, SELECT *, or a view that hides a wide scan."},
{"title":"Rows between stages","text":"A **shuffle** moves rows between workers for a join or GROUP BY. If a join puts out far more rows than went in, the key is not unique on one side."},
{"title":"Longest and average worker time","text":"When the longest worker takes many times the average, one key holds most of the rows. This is **skew**. Filter out empty keys, or treat the giant key separately."},
{"title":"Bytes spilled to disk","text":"Workers ran out of memory. Sorting everything with ORDER BY without a LIMIT is a frequent reason. Filter and aggregate before you join or sort."},
{"title":"Wait time","text":"Stages wait although they are small? The query is short of slots because many others run. Better SQL does not solve that; capacity or scheduling does."}
]}
```

If the same heavy aggregation runs for every dashboard refresh, stop repeating it. Store it in a summary table, or use a **materialized view**, which BigQuery keeps up to date and can use automatically.

## In production

**Choose how to pay.** On-demand charges per byte read, so layout is everything. With **capacity** pricing you use slots through an edition: Standard, Enterprise or Enterprise Plus. A **reservation** gives slots to certain projects, and autoscaling adds slots up to a maximum you set. Compare the two when daily on-demand spending is steady and predictable. With capacity, cost depends on slot time, so a long shuffle hurts more than a wide scan.

**Put limits in three places:**

1. Per query: `maximum_bytes_billed`. A query over the limit fails before it costs anything.
2. Per day: a custom quota per project (`QueryUsagePerDay`) or per user (`QueryUsagePerUserPerDay`). By default a project may process 200 TiB a day, which is far more than a small team wants to pay for.
3. Per table: `require_partition_filter`.

The daily quota covers on-demand queries only. With capacity, the limit is the maximum size of the reservation.

**Mind the write limits.** Load and query jobs may change 30,000 partitions of one table per day. A job that rewrites 90 days every five minutes makes about 26,000 changes a day and leaves almost no room for anything else. Changes made by `MERGE`, `UPDATE` and `DELETE` do not count, but each has its own cost.

**Reclustering is automatic.** New data arrives unsorted and BigQuery tidies it in the background.

**Storage gets cheaper with age.** A partition that is not changed for 90 days moves to the cheaper long-term rate. Rewriting all history every night therefore costs you twice.

> **Interview:** "A query on a partitioned table still scans everything. Why?" No filter on the partition column, or a filter whose value comes from a subquery. Prove it with a dry run, then use `require_partition_filter`.

## Common mistakes

- **Hourly partitions for small data.** Symptom: thousands of tiny partitions and slow queries. Fix: daily or monthly partitions, plus clustering.
- **Cluster columns in the wrong order.** Symptom: filters on `store_id` read the whole day. Fix: put the most used filter first, based on the job history.
- **Believing the estimate of a clustered table.** Symptom: "the dry run says 40 GB, so clustering does not work". Fix: compare the billed bytes after the run.
- **`LIMIT` as a cost control.** Symptom: a preview query reads terabytes. Fix: use the table preview, fewer columns and a date filter.
- **Expiration without agreement.** Symptom: last year's comparison is empty. Fix: confirm the retention time, and write it next to the table.

## Practice

```exercise
{"task":"Store analytics: events arrive all day with event_ts, customer_id, store_id and amount, about 30 GB a day. Dashboards cover 7 to 30 days and nearly always filter by store, sometimes also by customer. Write the CREATE TABLE and a query for daily revenue per store for 1 to 7 November 2026.","hint":"Is 30 GB a day enough for daily partitions? Which column goes first in CLUSTER BY? The question asks for revenue per day and per store.","solution":"CREATE TABLE `shop-prod.analytics.store_events` (\n  event_ts TIMESTAMP, customer_id STRING, store_id INT64, amount NUMERIC\n)\nPARTITION BY DATE(event_ts)\nCLUSTER BY store_id, customer_id\nOPTIONS (require_partition_filter = TRUE);\n\nSELECT DATE(event_ts) AS day, store_id, SUM(amount) AS revenue\nFROM `shop-prod.analytics.store_events`\nWHERE event_ts >= '2026-11-01 00:00:00+00'\n  AND event_ts <  '2026-11-08 00:00:00+00'\nGROUP BY day, store_id;","lang":"sql"}
```

```exercise
{"task":"A dashboard query reads 900 GB each time. Its filter is WHERE FORMAT_DATE('%Y-%m', DATE(order_ts)) = '2026-12'. The table is partitioned by DATE(order_ts). Rewrite the filter and say how you prove that it is better.","hint":"The filter turns each date into text. Write a plain range on the column instead.","solution":"WHERE order_ts >= '2026-12-01 00:00:00+00'\n  AND order_ts <  '2027-01-01 00:00:00+00'\n\nProof: dry-run both versions and compare the estimated bytes. Partition pruning is visible in the estimate.","lang":"sql"}
```

## Check yourself

```quiz
[
{"q":"A table is clustered by customer_id, store_id. Which filter gains least?","options":["customer_id = 'c-1'","customer_id = 'c-1' AND store_id = 7","customer_id IN ('c-1', 'c-2')","store_id = 7"],"answer":3,"why":"Data is sorted by customer first, so one store is spread over nearly all blocks. Filters should start with the first column."},
{"q":"The dry run says 50 GB and the job was billed 6 GB. What is the likely reason?","options":["The result came from the cache","Clustering skipped blocks while the query ran","The dry run counts every column of the table","The query failed halfway"],"answer":1,"why":"Block pruning happens at run time, so the estimate for a clustered table is an upper limit. A cached result would be billed 0."},
{"q":"You collect 200 MB a day and need ten years of history. Which layout fits best?","options":["Hourly partitions","Daily partitions","Monthly partitions, clustered by date and customer","One table per day"],"answer":2,"why":"Daily partitions would be tiny, and hourly ones would pass 10,000. One table per day adds overhead for each table."},
{"q":"Which setting stops a query with no date filter?","options":["require_partition_filter","partition_expiration_days","A maximum number of slots","A budget alert"],"answer":0,"why":"The query fails at once. A budget alert only tells you afterwards."},
{"q":"In one stage the longest worker takes 90 seconds and the average is 3. What do you suspect?","options":["Too few columns","A cold cache","Too many partitions","One key with far more rows than the others"],"answer":3,"why":"This is skew. More slots do not help, because one worker still holds the giant key."}
]
```

```cards
[
{"q":"Partition pruning or block pruning: which one shows in a dry run?","a":"Partition pruning. Block pruning happens while the query runs."},
{"q":"How many partitions can a table have?","a":"10,000."},
{"q":"How many clustering columns?","a":"Up to four, and the order matters."},
{"q":"Default daily limit for on-demand query bytes in a project?","a":"200 TiB. Set a much lower custom quota."},
{"q":"Where is the history of jobs?","a":"INFORMATION_SCHEMA.JOBS, for 180 days."},
{"q":"What is a materialized view?","a":"A stored query result that BigQuery keeps up to date and can use automatically."},
{"q":"What makes storage cheaper with age?","a":"No change for 90 days. Then the long-term rate applies."}
]
```

## Sources

- [Introduction to partitioned tables](https://docs.cloud.google.com/bigquery/docs/partitioned-tables)
- [Introduction to clustered tables](https://docs.cloud.google.com/bigquery/docs/clustered-tables)
- [Query partitioned tables and prune partitions](https://docs.cloud.google.com/bigquery/docs/querying-partitioned-tables)
- [BigQuery quotas and limits](https://docs.cloud.google.com/bigquery/quotas)
- [Create custom query quotas](https://docs.cloud.google.com/bigquery/docs/custom-quotas)
- [INFORMATION_SCHEMA.JOBS view](https://docs.cloud.google.com/bigquery/docs/information-schema-jobs)
