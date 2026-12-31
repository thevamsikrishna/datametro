---
title: Data Factory: metadata-driven and incremental
level: intermediate
minutes: 40
summary: Load a hundred tables with one pipeline driven by a control table, and copy only rows that changed since the last run.
---

## The problem

The orders pipeline works, so BrewBox asks for customers, products, payments, stores and 95 more tables. Someone copies the pipeline 99 times. Then the folder layout changes, and all 100 pipelines need the same edit.

A second problem appears at the same time. The payments table has 400 million rows. Copying all of it every night takes four hours and slows the shop's database, although only a small part changed.

Two patterns solve these. **Metadata-driven** means the list of tables is data, not code. **Incremental** means copying only what changed. They work best together.

## The idea: a control table

Put one row per source table in a small SQL table. The pipeline reads the rows and does the same steps for each. Adding table 101 is an `INSERT`, not a new pipeline.

```sql
CREATE TABLE etl.copy_control (
    source_schema     sysname       NOT NULL,
    source_table      sysname       NOT NULL,
    load_type         varchar(12)   NOT NULL,   -- 'full' or 'incremental'
    watermark_column  sysname       NULL,
    watermark_value   datetime2(3)  NULL,       -- copied up to and including this
    target_folder     varchar(200)  NOT NULL,
    is_enabled        bit           NOT NULL DEFAULT 1,
    CONSTRAINT pk_copy_control PRIMARY KEY (source_schema, source_table)
);

INSERT INTO etl.copy_control
VALUES ('sales', 'stores',   'full',        NULL,          NULL,         'stores',   1),
       ('sales', 'orders',   'incremental', 'modified_at', '2026-01-01', 'orders',   1),
       ('sales', 'payments', 'incremental', 'modified_at', '2026-01-01', 'payments', 1);
```

A **watermark** is a bookmark: the highest change time you have already copied. The next run starts after it.

```flow
{"title":"Parent and child pipelines","nodes":[{"id":"ctl","label":"Control table","col":0,"row":0,"detail":"One row per table: how to load it, where to put it and how far we got."},{"id":"lk","label":"Lookup: get list","col":1,"row":0,"detail":"Reads the enabled rows. A Lookup returns at most **5,000 rows and 4 MB**."},{"id":"fe","label":"ForEach table","col":2,"row":0,"detail":"Runs the child once per row. Up to 50 at the same time. The default is 20."},{"id":"child","label":"Child pipeline","col":3,"row":0,"detail":"Handles **one** table. Being separate, it can be run and tested alone."},{"id":"hi","label":"Lookup: new high","col":3,"row":1,"detail":"Reads MAX(modified_at) **before** the copy starts, so the range is fixed."},{"id":"cp","label":"Copy the range","col":4,"row":1,"detail":"Copies rows after the old watermark, up to and including the new one."},{"id":"wm","label":"Save watermark","col":5,"row":1,"detail":"Runs **only if the copy succeeded**. If it ran on failure, rows would be lost for good."}],"edges":[["ctl","lk","read"],["lk","fe","list"],["fe","child","one row each"],["child","hi","1"],["hi","cp","2"],["cp","wm","3"]]}
```

## The parent pipeline

```json
{
  "name": "pl_copy_all",
  "properties": {
    "activities": [
      {
        "name": "Get tables",
        "type": "Lookup",
        "policy": { "timeout": "0.00:10:00", "retry": 2, "retryIntervalInSeconds": 60 },
        "typeProperties": {
          "source": {
            "type": "AzureSqlSource",
            "sqlReaderQuery": "SELECT source_schema, source_table, load_type, watermark_column, CONVERT(varchar(23), watermark_value, 126) AS watermark_value, target_folder FROM etl.copy_control WHERE is_enabled = 1"
          },
          "dataset": { "referenceName": "ds_sql_control", "type": "DatasetReference" },
          "firstRowOnly": false
        }
      },
      {
        "name": "Each table",
        "type": "ForEach",
        "dependsOn": [ { "activity": "Get tables", "dependencyConditions": [ "Succeeded" ] } ],
        "typeProperties": {
          "items": { "value": "@activity('Get tables').output.value", "type": "Expression" },
          "isSequential": false,
          "batchCount": 8,
          "activities": [
            {
              "name": "Copy one table",
              "type": "ExecutePipeline",
              "typeProperties": {
                "pipeline": { "referenceName": "pl_copy_one", "type": "PipelineReference" },
                "waitOnCompletion": true,
                "parameters": {
                  "table": { "value": "@item()", "type": "Expression" }
                }
              }
            }
          ]
        }
      }
    ]
  }
}
```

Four details decide whether this works:

- `firstRowOnly` defaults to **true**. Leave it out and you load one table.
- `item()` is the current row. Here the whole row is passed to the child as one object.
- `batchCount` protects the source. Fifty parallel queries can bring a busy database to its knees. Start with a small number.
- A child pipeline avoids two limits: a ForEach cannot sit inside another ForEach, and variables are shared by all parallel loops, so setting one inside a parallel loop gives mixed-up values.

## The child pipeline: the watermark steps

The child has a parameter called `table` of type `object`. The expressions below are the heart of it.

**Step 1. Find the new high mark.** A Lookup named `Get high`:

```text
SELECT CONVERT(varchar(23), MAX(@{pipeline().parameters.table.watermark_column}), 126) AS high
FROM @{pipeline().parameters.table.source_schema}.@{pipeline().parameters.table.source_table}
```

**Step 2. Copy the range.** The Copy activity's source query:

```text
SELECT *
FROM @{pipeline().parameters.table.source_schema}.@{pipeline().parameters.table.source_table}
WHERE @{pipeline().parameters.table.watermark_column} >  '@{pipeline().parameters.table.watermark_value}'
  AND @{pipeline().parameters.table.watermark_column} <= '@{activity('Get high').output.firstRow.high}'
```

The sink folder includes the run ID, so no run overwrites another:

```text
@concat(pipeline().parameters.table.target_folder,
        '/load_date=', formatDateTime(pipeline().TriggerTime, 'yyyy-MM-dd'),
        '/run=', pipeline().RunId)
```

**Step 3. Move the bookmark.** A Stored Procedure activity that depends on the copy with the condition `Succeeded`:

```sql
CREATE OR ALTER PROCEDURE etl.save_watermark
    @source_schema sysname, @source_table sysname, @high datetime2(3)
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE etl.copy_control
    SET    watermark_value = @high
    WHERE  source_schema = @source_schema
      AND  source_table  = @source_table
      AND  @high IS NOT NULL
      AND  (watermark_value IS NULL OR watermark_value < @high);
END;
```

The last two conditions stop an empty source or a late rerun from breaking the bookmark or moving it backwards.

```steps
{"title":"One incremental run, with numbers","steps":[{"title":"Before","text":"The saved watermark is 10:00. Rows changed at 10:05 and 10:20."},{"title":"Fix the upper bound","text":"MAX(modified_at) is 10:20. From now on the range is **after 10:00, up to 10:20**."},{"title":"A new row arrives","text":"While copying, a row changes at 10:21. It is outside the range, so it is not copied now. It is not lost: the next run takes it."},{"title":"Copy succeeds","text":"Two rows land in the lake. The watermark becomes 10:20."},{"title":"If the copy had failed","text":"The watermark stays at 10:00. The next run reads the same range again. Some rows may arrive twice, so the next layer must remove duplicates."}]}
```

That last step is worth remembering. This pattern gives **at least once**. The table built from these files must be loaded with a `MERGE` on the primary key. See [MERGE, upserts and removing duplicates](#/02-sql/08-merge-upsert-dedup).

## What a watermark cannot see

- **Deletes.** A deleted row has no `modified_at` to find. Use change tracking or CDC in the source, a "deleted" flag, or a regular full compare of keys.
- **Late commits.** A long transaction may write a row with 10:19 but commit it at 10:25, after you read up to 10:20. That row is skipped for ever. Read back a safety overlap, for example 10 minutes before the watermark, and let the MERGE remove the repeats.
- **Columns that lie.** Some applications update rows without touching `modified_at`. Test it before trusting it.
- **Missing index.** Without an index on the watermark column, every run scans the full table.

| Method | Sees deletes? | Load on the source | Choose it when |
| --- | --- | --- | --- |
| Full copy | Yes, by comparing | High | The table is small |
| Watermark | No | Low with an index | There is a reliable change column |
| Change tracking or CDC | Yes | Low to medium | You need deletes, or every change |

More on this in [Incremental loads and CDC](#/04-modeling-warehousing/09-incremental-loads-cdc).

## Windows instead of a bookmark

There is a second style. A tumbling window trigger supplies the range, so no bookmark is stored:

```text
WHERE modified_at >= '@{pipeline().parameters.window_start}'
  AND modified_at <  '@{pipeline().parameters.window_end}'
```

Each window is independent, so you can rerun any one of them and run many in parallel. The catch: if you rerun an old window, a row changed since then has a newer `modified_at` and is no longer in it. That is fine as long as the later window picks it up.

Use windows for event-like tables that only grow, and for backfills. Use a bookmark when runs are irregular and you want "everything since last time".

## In production

- **Large first loads.** The initial copy of 400 million rows should read in parallel. In the Azure SQL source set `partitionOption` to `DynamicRange` with an integer or date column, or `PhysicalPartitionsOfTable` if the table is partitioned.
- **Protect the source.** Read from a readable secondary if the database tier has one, and agree a time window with the application team.
- **Column changes.** `SELECT *` lets a new column flow through, but a dropped or retyped column can break the next step. Decide which you want, and check the schema after the load.
- **Log each load.** Write table name, run ID, rows read, rows written, start and end to a log table. When someone asks "is payments complete?", you answer with a query.
- **Safe SQL building.** Table names come from the control table and are pasted into SQL. Only trusted people should be able to write to that table.
- **There is a wizard.** The Copy Data tool can generate a metadata-driven setup, including the control table. In Fabric, look at **Copy job** for incremental copies and at mirroring for whole databases before you build this by hand.

## Common mistakes

- **Updating the watermark on Completed.** Symptom: a gap in the data after a failed copy, found weeks later. Fix: depend on `Succeeded`.
- **No fixed upper bound.** Symptom: rows that arrive during the copy are sometimes missed. Fix: look up the high mark before copying.
- **Forgetting `firstRowOnly: false`.** Symptom: only one table loads. Fix: set it and use `.output.value`.
- **Setting a variable in a parallel loop.** Symptom: rows land in another table's folder. Fix: use parameters of a child pipeline.
- **Cutting off precision.** Symptom: the newest row never arrives until a newer one is written. The source column has seven decimals and the text you compare with has three. Fix: convert the high mark with the full precision of the column.
- **Comparing local time with UTC.** Symptom: some hours are missing or repeated around a clock change. Fix: store and compare UTC.

## Practice

```exercise
{"task":"The high-mark Lookup returned NULL because a new table is empty. Which steps break, and how would you guard against it in the pipeline?","hint":"What does the copy's WHERE clause look like when the value is empty? An If Condition can test the lookup result.","solution":"The copy query becomes  ... <= ''  which SQL Server converts to 1900-01-01, so it copies nothing. The save step must not write NULL or 1900 into the control table.\n\nGuard: put the copy and the save inside an If Condition with\n@not(equals(activity('Get high').output.firstRow.high, null))\n\nThe procedure's  @high IS NOT NULL  check is a second safety net.","lang":"text"}
```

```exercise
{"task":"Change the lower bound of the copy so that it reads 10 minutes before the saved watermark. Write the expression for the lower bound, then say what must be true downstream.","hint":"addMinutes(timestamp, number, format) accepts a negative number.","solution":"WHERE modified_at > '@{addMinutes(pipeline().parameters.table.watermark_value, -10, 'yyyy-MM-ddTHH:mm:ss.fff')}'\n  AND modified_at <= '@{activity('Get high').output.firstRow.high}'\n\nDownstream must MERGE on the primary key and keep the newest modified_at, because rows from the overlap arrive twice.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Why read MAX(modified_at) before the copy?","options":["To make the copy faster","To give the copy a fixed upper bound","Because Copy cannot run first"],"answer":1,"why":"Without a fixed end, the watermark you save may be later than the rows you actually copied, and those rows are lost."},{"q":"When should the watermark be saved?","options":["Always, to keep the pipeline moving","Before the copy","Only after the copy succeeded"],"answer":2,"why":"Saving it after a failure skips the rows that were never copied. Saving it before has the same effect."},{"q":"Which change does a watermark on modified_at miss?","options":["A deleted row","A new row","An updated price"],"answer":0,"why":"A deleted row is gone, so no query can find its change time."},{"q":"How many rows can a Lookup return?","options":["Unlimited","1,000","100,000","5,000"],"answer":3,"why":"5,000 rows and 4 MB. 100,000 is the limit on ForEach items, which is easy to confuse."},{"q":"Why put the per-table steps in a child pipeline?","options":["It costs nothing to run","A loop cannot be nested in a loop, and variables are shared in parallel loops","ForEach only accepts one parameter"],"answer":1,"why":"A child has its own parameters and variables, and can be tested alone."}]
```

```cards
[{"q":"Metadata-driven pipeline","a":"One generic pipeline that reads what to do from a control table."},{"q":"Watermark","a":"The highest change value already copied. The next run starts after it."},{"q":"ForEach batchCount: default and maximum","a":"20 and 50."},{"q":"Why does this pattern need a MERGE later?","a":"It delivers at least once, so a retry can bring the same rows again."},{"q":"Safety overlap","a":"Reading a few minutes before the watermark to catch transactions that committed late."},{"q":"item()","a":"The current element inside a ForEach."}]
```

## Sources

- [Incrementally copy a table](https://learn.microsoft.com/en-us/azure/data-factory/tutorial-incremental-copy-portal)
- [Lookup activity and its limits](https://learn.microsoft.com/en-us/azure/data-factory/control-flow-lookup-activity)
- [ForEach activity and its limits](https://learn.microsoft.com/en-us/azure/data-factory/control-flow-for-each-activity)
- [Metadata-driven copy with the Copy Data tool](https://learn.microsoft.com/en-us/azure/data-factory/copy-data-tool-metadata-driven)
- [Expressions and functions](https://learn.microsoft.com/en-us/azure/data-factory/control-flow-expression-language-functions)
