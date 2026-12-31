---
title: Incremental loads and CDC
level: advanced
minutes: 45
summary: Load only what changed, using watermarks or change data capture, without missing late rows, losing deletes or creating duplicates.
---

## The problem

Every night Kettle Lane copies its whole orders table, 80 million rows, into the warehouse. It takes four hours and slows the shop. Only about 60,000 orders are new or changed each day. More than 99.9% of the work is wasted.

So an engineer changes the job to `WHERE updated_at > last run`. It now takes two minutes. Everyone is happy, until the month-end numbers do not match. Some orders are missing. Others were deleted in the shop but still exist in the warehouse.

Loading only the changes is a must at scale. It is also one of the easiest places to lose data quietly. This lesson shows the methods and their traps.

## Three ways to get changes

| | Full load | Watermark query | Change data capture (CDC) |
|---|---|---|---|
| How | Copy everything | Ask for rows changed since last time | Read the database's own change log |
| Sees deletes | Yes, by absence | No | Yes |
| Sees every step in between | No | No, only the latest state | Yes |
| Load on the source | Heavy | Light, with an index on the column | Light, but the log needs care |
| Effort | Tiny | Small | High |
| Good for | Small tables | Tables with a reliable update time | Large, busy tables, low delay, deletes |

Do not feel bad about full loads. For a table of 50,000 rows, copy it all. It heals itself every night and has no state to go wrong.

A **watermark** is a saved marker that says how far you have read, such as the highest `updated_at` so far.

## Watermarks, and how they lose rows

```steps
{
 "title": "A row that falls through the gap",
 "steps": [
  {
   "title": "10:00:00 - a slow transaction starts",
   "text": "The app inserts order 501 and sets updated_at to 10:00:00. It has not committed yet, so nobody else can see it."
  },
  {
   "title": "10:00:05 - a fast one overtakes it",
   "text": "Order 502 is inserted with updated_at 10:00:05 and commits at once."
  },
  {
   "title": "10:00:10 - your job runs",
   "text": "It sees order 502 but not 501. It saves the highest value it saw as the watermark.",
   "code": "watermark = 10:00:05"
  },
  {
   "title": "10:00:20 - the slow transaction commits",
   "text": "Order 501 is now visible, with updated_at 10:00:00."
  },
  {
   "title": "11:00:00 - your job runs again",
   "text": "It asks for rows after 10:00:05. Order 501 is older than that. It will never be loaded, and no error is raised.",
   "code": "WHERE updated_at > '10:00:05'"
  },
  {
   "title": "The fix",
   "text": "Read again from a little before the watermark, and make the write safe to repeat.",
   "code": "WHERE updated_at >= watermark - 30 minutes"
  }
 ]
}
```

The fix has two halves that need each other:

1. **Overlap** (also called a lookback): start a bit before the watermark. How much? Longer than the longest transaction you expect in the source.
2. **Idempotent writes**: you will now read some rows twice, so use an upsert by key. An **upsert** updates the row if the key exists and inserts it if not.

Let us run it. The target keeps order 501 only when there is an overlap.

```sql
CREATE TABLE src_orders (order_id INTEGER PRIMARY KEY, status TEXT, amount INTEGER, updated_at TEXT);
CREATE TABLE dwh_orders (order_id INTEGER PRIMARY KEY, status TEXT, amount INTEGER, updated_at TEXT);
CREATE TABLE etl_state (table_name TEXT PRIMARY KEY, watermark TEXT);
INSERT INTO etl_state VALUES ('orders','1970-01-01 00:00:00');

-- Run 1 at 10:00:10. Order 501 is not committed yet, so it is invisible
INSERT INTO src_orders VALUES (500,'paid',40,'2026-03-01 09:59:00'),(502,'open',25,'2026-03-01 10:00:05');
INSERT INTO dwh_orders SELECT * FROM src_orders;
UPDATE etl_state SET watermark = (SELECT MAX(updated_at) FROM dwh_orders) WHERE table_name = 'orders';

-- Later: 501 commits with its old timestamp, and 502 is paid
INSERT INTO src_orders VALUES (501,'paid',90,'2026-03-01 10:00:00');
UPDATE src_orders SET status = 'paid', updated_at = '2026-03-01 10:30:00' WHERE order_id = 502;

SELECT 'naive' AS method, GROUP_CONCAT(order_id) AS rows_found FROM src_orders
WHERE updated_at > (SELECT watermark FROM etl_state)
UNION ALL
SELECT 'with 30 min overlap', GROUP_CONCAT(order_id) FROM src_orders
WHERE updated_at >= (SELECT datetime(watermark, '-30 minutes') FROM etl_state);
```

```output
method              | rows_found
--------------------+------------
naive               | 502
with 30 min overlap | 500,501,502
```

The overlap finds 500 again, which is unchanged. The upsert makes that harmless.

```sql
BEGIN;
INSERT INTO dwh_orders
SELECT * FROM src_orders
WHERE updated_at >= (SELECT datetime(watermark, '-30 minutes') FROM etl_state WHERE table_name = 'orders')
ON CONFLICT (order_id) DO UPDATE
  SET status = excluded.status, amount = excluded.amount, updated_at = excluded.updated_at
  WHERE excluded.updated_at >= dwh_orders.updated_at;     -- never go backwards
UPDATE etl_state SET watermark = (SELECT MAX(updated_at) FROM dwh_orders) WHERE table_name = 'orders';
COMMIT;
SELECT * FROM dwh_orders;
SELECT * FROM etl_state;
```

```output
order_id | status | amount | updated_at
---------+--------+--------+--------------------
500      | paid   | 40     | 2026-03-01 09:59:00
501      | paid   | 90     | 2026-03-01 10:00:00
502      | paid   | 25     | 2026-03-01 10:30:00

table_name | watermark
-----------+--------------------
orders     | 2026-03-01 10:30:00
```

The data and the watermark are saved in **one transaction**. If they are separate and the job dies in between, you either skip rows or repeat them. Repeating is safe here. Skipping is not. So when you cannot use one transaction, write the data first and the watermark second.

> **Warning:** Save the highest value found in the *data*, not the clock time of your job. Clocks on two servers disagree.

A watermark also needs an honest column. Ask: is `updated_at` changed by *every* write, including manual fixes and bulk scripts? Often it is not.

## Change data capture

Databases write every change to a log before anything else. PostgreSQL calls it the **WAL** (write-ahead log), MySQL the **binlog**. It exists so that the database can recover from a crash. **Log-based CDC** reads it and turns each change into an event.

**Debezium** is a widely used open-source tool for this. It usually publishes events to Kafka. An event looks like this, shortened:

```json
{"op": "u",
 "before": {"order_id": 502, "status": "open"},
 "after":  {"order_id": 502, "status": "paid"},
 "source": {"table": "orders", "lsn": 9012}}
```

`op` is `c` for create, `u` for update, `d` for delete and `r` for a row read during the first **snapshot**, which copies the rows that already exist. The `lsn` is the position in the PostgreSQL log. It gives you a trustworthy order.

```flow
{
 "title": "Log-based CDC into a warehouse",
 "nodes": [
  {
   "id": "app",
   "label": "Shop app",
   "col": 0,
   "row": 0,
   "detail": "Writes orders as usual. It does not know that CDC exists."
  },
  {
   "id": "db",
   "label": "PostgreSQL",
   "col": 1,
   "row": 0,
   "detail": "Every change goes to the write-ahead log. A replication slot remembers how far the reader has got."
  },
  {
   "id": "deb",
   "label": "Debezium",
   "col": 2,
   "row": 0,
   "detail": "Takes a first snapshot, then follows the log. Delivers at least once after a failure, so duplicates are possible."
  },
  {
   "id": "kafka",
   "label": "Kafka topic",
   "col": 3,
   "row": 0,
   "detail": "One topic per table, keyed by primary key, so that all changes to one order stay in order."
  },
  {
   "id": "raw",
   "label": "Change table",
   "col": 4,
   "row": 0,
   "detail": "Append-only history of every event. Keep it: you can rebuild the current state from it."
  },
  {
   "id": "cur",
   "label": "Current table",
   "col": 5,
   "row": 0,
   "detail": "One row per order, built by merging the newest event per key."
  }
 ],
 "edges": [
  [
   "app",
   "db",
   "write"
  ],
  [
   "db",
   "deb",
   "read log"
  ],
  [
   "deb",
   "kafka",
   "events"
  ],
  [
   "kafka",
   "raw",
   "append"
  ],
  [
   "raw",
   "cur",
   "merge latest"
  ]
 ]
}
```

## Applying changes correctly

Events can arrive twice, and after a retry, an old one can arrive late. Two rules handle both:

1. Within a batch, keep only the **newest event per key**.
2. Against the target, apply an event only if it is **newer than what is there**.

```sql
CREATE TABLE cdc_events (lsn INTEGER, op TEXT, order_id INTEGER, status TEXT, amount INTEGER);
INSERT INTO cdc_events VALUES
  (9001,'c',601,'open',30), (9002,'c',602,'open',70), (9005,'u',601,'paid',30),
  (9005,'u',601,'paid',30),                       -- delivered twice
  (9007,'d',602,NULL,NULL);                       -- 602 was deleted

CREATE TABLE orders_current (order_id INTEGER PRIMARY KEY, status TEXT, amount INTEGER,
                             is_deleted INTEGER, last_lsn INTEGER);

INSERT INTO orders_current
SELECT order_id, status, amount, op = 'd', lsn
FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY lsn DESC) AS rn FROM cdc_events)
WHERE rn = 1
ON CONFLICT (order_id) DO UPDATE
  SET status = excluded.status, amount = excluded.amount,
      is_deleted = excluded.is_deleted, last_lsn = excluded.last_lsn
  WHERE excluded.last_lsn > orders_current.last_lsn;
SELECT * FROM orders_current;

-- A late, old event for the deleted order arrives in the next batch
INSERT INTO orders_current VALUES (602,'open',70,0,9002)
ON CONFLICT (order_id) DO UPDATE
  SET status = excluded.status, amount = excluded.amount,
      is_deleted = excluded.is_deleted, last_lsn = excluded.last_lsn
  WHERE excluded.last_lsn > orders_current.last_lsn;
SELECT order_id, is_deleted, last_lsn FROM orders_current WHERE order_id = 602;
```

```output
order_id | status | amount | is_deleted | last_lsn
---------+--------+--------+------------+---------
601      | paid   | 30     | 0          | 9005
602      | NULL   | NULL   | 1          | 9007

order_id | is_deleted | last_lsn
---------+------------+---------
602      | 1          | 9007
```

The deleted order stays deleted. This is why we keep a **soft delete** (a flag) and not a real delete. If the row were removed, the late event would find nothing, insert it again, and bring the order back to life.

In a warehouse the same logic is a `MERGE`. See [MERGE and upserts](#/02-sql/08-merge-upsert-dedup).

## In production

- **Watch the replication slot.** PostgreSQL keeps log files until the CDC reader confirms them. If the reader stops, the source database's disk can fill and take the shop down. Alert on slot lag and set a limit such as `max_slot_wal_keep_size`.
- **Know what `before` contains.** In PostgreSQL the default replica identity gives only the primary key for old values. Set `REPLICA IDENTITY FULL` on a table if you need the whole old row. It makes the log larger.
- **Compare with the source regularly.** Count rows and sum amounts per day on both sides. Every incremental load drifts in the end.
- **Keep a full reload ready.** Test it. You will need it after a schema change or a long outage.
- **Plan for schema changes.** A new column should flow through or raise an alert. It should not vanish.
- **Batch your merges.** Updating a large table every few seconds is expensive. Append events continuously, and merge every few minutes.
- **Backfill by period.** Make the job accept a from and a to date, so you can reload one bad week. See [idempotent pipelines](#/07-orchestration-quality/07-idempotency-recovery).

> **Interview:** "How do you handle deletes in an incremental load?" Three answers: CDC, a soft-delete flag in the source, or a regular comparison of keys between both sides.

## Common mistakes

- **Using `>` with no overlap.** Symptom: a few rows missing, more on busy days. Fix: a lookback plus an upsert.
- **Forgetting deletes.** Symptom: the warehouse has more rows than the source. Fix: CDC, soft deletes, or a key comparison.
- **Plain `INSERT` on retry.** Symptom: duplicates after a failure. Fix: upsert by key, or delete and insert a whole period in one transaction.
- **Ordering events by arrival time.** Symptom: an order goes back from paid to open. Fix: order by log position and ignore older events.
- **No index on `updated_at`.** Symptom: the "light" query scans the whole source table. Fix: ask the app team for an index, or use CDC.

## Practice

```exercise
{
 "task": "The source has no delete flag. Write a query that finds orders that exist in dwh_orders but no longer in src_orders. First delete order 500 from the source to simulate the problem.",
 "hint": "An anti join: LEFT JOIN the source and keep rows with no match. Compare only the keys, so it stays cheap.",
 "solution": "DELETE FROM src_orders WHERE order_id = 500;\n\nSELECT d.order_id AS deleted_in_source\nFROM dwh_orders d\nLEFT JOIN src_orders s ON s.order_id = d.order_id\nWHERE s.order_id IS NULL;\n\n-- Result\n-- deleted_in_source\n-- -----------------\n-- 500",
 "lang": "sql"
}
```

```exercise
{
 "task": "Choose a method for each table: (a) countries, 250 rows, (b) web events, append only, 2 billion rows, with an ever-growing event_id, (c) bank accounts, where every balance change must be recorded, (d) customers, 3 million rows, updated_at is reliable, customers are never deleted.",
 "hint": "Think about size, deletes, and whether the steps in between matter.",
 "solution": "(a) Full load. It is tiny and heals itself.\n(b) Watermark on event_id, with a small overlap, because ids can also commit out of order. Rows never change, so no CDC is needed.\n(c) Log-based CDC. A watermark query sees only the latest balance and misses the steps between runs.\n(d) Watermark on updated_at with overlap and upsert, plus a weekly comparison of counts.",
 "lang": "text"
}
```

## Check yourself

```quiz
[
 {
  "q": "Why can a query with updated_at > watermark miss rows?",
  "options": [
   "Databases round timestamps to the hour",
   "A row can commit after your run with a timestamp from before it",
   "Indexes skip new rows"
  ],
  "answer": 1,
  "why": "The timestamp is set when the row is written, but the row becomes visible only at commit. A slow transaction falls behind the watermark."
 },
 {
  "q": "What makes an overlap safe?",
  "options": [
   "A faster warehouse",
   "Running the job less often",
   "Writes that give the same result when repeated"
  ],
  "answer": 2,
  "why": "The overlap reads some rows twice on purpose. With a plain INSERT this would create duplicates."
 },
 {
  "q": "Which method sees hard deletes in the source?",
  "options": [
   "Log-based CDC",
   "A watermark on updated_at",
   "A watermark on the primary key"
  ],
  "answer": 0,
  "why": "A deleted row is not there to be selected, so no watermark query can return it. The log records the delete."
 },
 {
  "q": "A CDC reader has been stopped for three days. What is the most urgent danger?",
  "options": [
   "Kafka will delete the topic",
   "The warehouse will refuse new loads",
   "Events will arrive in the wrong order",
   "The source database keeps its log for the reader and may run out of disk"
  ],
  "answer": 3,
  "why": "The replication slot stops PostgreSQL from removing old log files. The shop itself can go down."
 },
 {
  "q": "You cannot save the data and the watermark together. Which order is safer?",
  "options": [
   "Watermark first, then data",
   "Data first, then watermark",
   "It makes no difference"
  ],
  "answer": 1,
  "why": "If the job dies after the data, the next run repeats work, which an upsert handles. If the watermark is first, rows are skipped for good."
 }
]
```

```cards
[
 {
  "q": "What is a watermark in a batch load?",
  "a": "A saved marker, such as the highest updated_at loaded, that says where to continue."
 },
 {
  "q": "What is an overlap or lookback?",
  "a": "Reading again from before the watermark, to catch rows that committed late."
 },
 {
  "q": "What is an upsert?",
  "a": "Update the row if the key exists, otherwise insert it."
 },
 {
  "q": "What is log-based CDC?",
  "a": "Reading the database's transaction log to get every insert, update and delete."
 },
 {
  "q": "What do c, u, d and r mean in a Debezium event?",
  "a": "Create, update, delete, and read during the snapshot."
 },
 {
  "q": "Why keep a soft delete in the target?",
  "a": "So a late, older event cannot bring a deleted row back."
 },
 {
  "q": "What orders CDC events reliably?",
  "a": "The log position, such as the LSN in PostgreSQL, not the arrival time."
 }
]
```

## Sources

- [Debezium: PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [PostgreSQL: Logical decoding and replication slots](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)
- [PostgreSQL: Replication settings](https://www.postgresql.org/docs/current/runtime-config-replication.html)
- [SQLite: UPSERT](https://www.sqlite.org/lang_upsert.html)
