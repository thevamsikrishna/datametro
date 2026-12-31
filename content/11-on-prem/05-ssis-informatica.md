---
title: SSIS, Informatica and other ETL tools
level: intermediate
minutes: 40
summary: Find your way around SSIS and Informatica jobs, run and debug them, make a load safe to repeat, and plan their replacement.
---

## The problem

Your new team has 340 ETL jobs. They are not Python and not SQL files. They are drawings: boxes joined by arrows in a Windows program. Finance depends on them every morning.

Last night one failed. The error says `The conversion returned status value 2`. Which box, which row, which file? And next year the tool's support ends. What do you do with 340 drawings?

These are **graphical ETL tools**. You place a source, some transformations and a target, connect them, and the tool runs the data through. **SSIS** from Microsoft and **Informatica PowerCenter** are two you will often meet. Learn the ideas once and you can read all of them.

## The same ideas, different names

| Idea | SSIS | PowerCenter |
|---|---|---|
| How rows move and change | Data Flow task | Mapping |
| One runnable unit with its settings | Package (`.dtsx`) | Session, which runs one mapping |
| Order of steps, and what to do on failure | Control Flow | Workflow |
| Connection details | Connection manager | Connection object |
| Values that change per run | Parameters, environments | Parameter file |
| Where finished work and run history live | SSIS Catalog (`SSISDB`) | Repository database |
| What does the work | SSIS runtime on a server | Integration Service |

The key split is between **control flow** (what happens when) and **data flow** (what happens to each row). When something breaks, first ask which of the two failed.

```flow
{"title":"A daily orders package","nodes":[{"id":"chk","label":"Check file","col":0,"row":0,"detail":"Control flow. Is today's file there, and has it stopped growing? If not, fail early with a clear message."},{"id":"stg","label":"Load staging","col":1,"row":0,"detail":"Data flow. Copies the rows as text with a batch id. No business rules yet, so it rarely fails."},{"id":"val","label":"Validate","col":2,"row":0,"detail":"Data flow. Converts text to numbers and dates. Good rows go on, bad rows go to the reject table with a reason."},{"id":"rej","label":"Reject table","col":2,"row":1,"detail":"Keeps the bad rows. If nobody reads it, rows disappear quietly. Alert when the count is above a limit."},{"id":"mrg","label":"Merge to target","col":3,"row":0,"detail":"A SQL step in the database: update existing orders, insert new ones. Running it twice changes nothing."},{"id":"aud","label":"Write audit row","col":4,"row":0,"detail":"Rows staged, loaded and rejected, with start and end time. staged must equal loaded plus rejected."}],"edges":[["chk","stg","on success"],["stg","val","rows"],["val","rej","bad rows"],["val","mrg","good rows"],["mrg","aud","counts"]]}
```

## SSIS in practice

SSIS is part of SQL Server. You design **packages** in Visual Studio with an extension, group them in a project, and deploy the project to a server. There it lives in the **SSIS Catalog**, a database called `SSISDB`.

Two older ways of storing packages still exist: files on disk and the `msdb` database. Find out early which one your company uses, because deployment and logging differ.

**Environments.** The catalog keeps sets of values such as `DEV` and `PROD`. The same package runs with a different server name in each, so nothing has to be edited by hand.

**Running a package with T-SQL.** This is what a SQL Server Agent job does behind the scenes, and it lets you rerun one day:

```sql
DECLARE @id BIGINT;

EXEC SSISDB.catalog.create_execution
     @folder_name = N'Sales', @project_name = N'OrdersETL', @package_name = N'LoadOrders.dtsx',
     @reference_id = NULL, @use32bitruntime = 0, @execution_id = @id OUTPUT;

-- 30 = package parameter, 20 = project parameter, 50 = execution setting
EXEC SSISDB.catalog.set_execution_parameter_value @id, 30, N'BatchDate', N'2026-12-29';
EXEC SSISDB.catalog.set_execution_parameter_value @id, 50, N'SYNCHRONIZED', 1;

EXEC SSISDB.catalog.start_execution @id;

SELECT status FROM SSISDB.catalog.executions WHERE execution_id = @id;  -- 7 = succeeded, 4 = failed
```

Without `SYNCHRONIZED`, the call returns at once and your scheduler reports success while the package is still running. If the package uses an environment, pass its id in `@reference_id`.

**Finding the real error.** The last message is usually only a summary. Read the first errors:

```sql
SELECT TOP (20) message_time, package_name, message_source_name, message
FROM SSISDB.catalog.event_messages
WHERE operation_id = @id AND event_name = N'OnError'
ORDER BY message_time;
```

**What changed in SQL Server 2025.** Check this before an upgrade. 32-bit mode and the old SSIS service in Management Studio are deprecated. The Attunity CDC components, the Microsoft Connector for Oracle, and the Hadoop tasks (Hive, Pig, File System) are gone. A package that uses them must be changed first.

## Informatica in practice

In **PowerCenter**, everything you design is stored in a repository. Its thinking is close to SSIS, with some words of its own:

- A **mapping** describes the flow: source, transformations such as Expression, Filter, Lookup, Joiner and Aggregator, and target.
- A **session** runs a mapping with real connections, memory settings and error limits.
- A **workflow** puts sessions in order and gives them a schedule.
- The **session log** is the first place to look. It shows rows read, written and rejected, and which part was the slowest.

**Its status matters for your plan.** Informatica announced the end of support for PowerCenter 10.5 on 31 March 2026, so that date has passed. If your company still runs it, ask whether you have a paid extension and until when. Informatica is now part of Salesforce. The path it offers leads to its cloud platform, **IDMC** (Intelligent Data Management Cloud), whose integration product is **Cloud Data Integration**. It can run existing PowerCenter work during the move, or convert it.

**Other tools you may meet:** Talend (its free Open Studio edition was retired in January 2024), Pentaho, IBM DataStage, Oracle Data Integrator. The table above works for them too.

## Making a load safe to repeat

The tool does not make your load correct. This small version of the diagram uses Python and SQLite so that you can run it. The four rows contain one bad amount and one missing id.

```python
import sqlite3
db = sqlite3.connect(":memory:")
db.executescript("""
CREATE TABLE stg  (batch TEXT, order_id INTEGER, amount TEXT);
CREATE TABLE rej  (batch TEXT, order_id INTEGER, reason TEXT);
CREATE TABLE fact (order_id INTEGER PRIMARY KEY, amount REAL, batch TEXT);
""")
rows = [(101, "40.00"), (102, "abc"), (None, "12.50"), (103, "25.00")]

def load(batch):
    with db:                                   # one transaction: all or nothing
        for t in ("stg", "rej"):
            db.execute(f"DELETE FROM {t} WHERE batch = ?", (batch,))
        db.executemany("INSERT INTO stg VALUES (?, ?, ?)", [(batch, *r) for r in rows])
        db.execute("""INSERT INTO rej SELECT batch, order_id,
                        CASE WHEN order_id IS NULL THEN 'no order_id' ELSE 'bad amount' END
                      FROM stg WHERE batch = ?
                        AND (order_id IS NULL OR amount GLOB '*[^0-9.]*')""", (batch,))
        db.execute("""INSERT INTO fact SELECT order_id, CAST(amount AS REAL), batch
                      FROM stg WHERE batch = ?
                        AND order_id IS NOT NULL AND amount NOT GLOB '*[^0-9.]*'
                      ON CONFLICT (order_id) DO UPDATE
                        SET amount = excluded.amount, batch = excluded.batch""", (batch,))
    n = {t: db.execute(f"SELECT COUNT(*) FROM {t} WHERE batch = ?", (batch,)).fetchone()[0]
         for t in ("stg", "rej", "fact")}
    print(n, "balanced:", n["stg"] == n["rej"] + n["fact"])

load("2026-12-29")
load("2026-12-29")                             # the rerun after a failure
```

```output
{'stg': 4, 'rej': 2, 'fact': 2} balanced: True
{'stg': 4, 'rej': 2, 'fact': 2} balanced: True
```

Three habits are visible here, and all three exist in every ETL tool: clear the batch before loading it, send bad rows somewhere with a reason, and check that nothing went missing.

## Why a data flow is slow

- **Row by row work.** The SSIS OLE DB Command runs one SQL statement per row. For a million rows, that is a million round trips. Load to staging and use one `MERGE` or `UPDATE`.
- **Sorting in the tool.** SSIS Sort and Aggregate are **blocking**: they must read every row before they output the first one, and they keep the rows in memory. Sort in the source query, or do the work in the database.
- **Large lookups.** A Lookup with full cache loads the reference table into memory first. Select only the columns you need.
- **Slow ends.** Read the source into nothing, to test the read speed alone. If that is slow, no transformation setting will help.

## Moving away

```steps
{"title":"Retiring 340 jobs","steps":[{"title":"1. Count what is alive","text":"Use the run history, not the folder of files. Jobs with no runs, or whose target nobody reads, are not migrated. They are switched off.","code":"SELECT folder_name, project_name, package_name,\n       COUNT(*) AS runs, MAX(start_time) AS last_run\nFROM SSISDB.catalog.executions\nGROUP BY folder_name, project_name, package_name\nORDER BY last_run;"},{"title":"2. Sort by pattern","text":"Many jobs are the same shape: copy a table, load a file, merge a dimension. Ten patterns may cover most of them. Each pattern can become one template with parameters."},{"title":"3. Choose per group","text":"Move as is: SSIS packages can run in Azure Data Factory on the **Azure-SSIS integration runtime**. Rebuild: SQL and dbt in the warehouse, or Spark. Convert: vendor tools, with a review of every result."},{"title":"4. Keep hidden rules","text":"Null handling, rounding, trimming, case sensitivity and default dates are often settings in a box and not visible in the drawing. Write them down as tests."},{"title":"5. Run both and compare","text":"Same input, two outputs, compared by key and value for several weeks. Include a month end."}]}
```

## In production

- **Put projects in Git.** SSIS packages are XML, so changes are visible but hard to read. Keep packages small, with one person editing each at a time.
- **No passwords in packages.** By default SSIS encrypts them with the developer's own Windows key. That is why a package runs on your laptop and fails on the server. Use catalog environments with sensitive values.
- **Match the server.** Drivers must be installed on the machine that runs the package, for the same 32-bit or 64-bit mode.
- **Set limits on rejects.** A run that rejects 40% of rows should fail, not finish green.
- **Clean the history.** `SSISDB` keeps logs for a set number of days. Check that setting and the size of the database.

> **Interview:** "Control flow or data flow?" Control flow orders tasks and reacts to success or failure. Data flow moves rows. Then give an example of a failure in each.

## Common mistakes

- **Append on rerun.** Symptom: sales double after a restart. Fix: delete the batch first, or merge by key.
- **Error output set to "Ignore failure".** Symptom: green run, `NULL` amounts. Fix: redirect bad rows to a table and count them.
- **Starting a package and not waiting.** Symptom: the next step reads half-loaded data. Fix: set `SYNCHRONIZED` to 1, or poll the status.
- **Upgrading the server before checking components.** Symptom: packages do not open after the upgrade. Fix: list components and drivers first, and test on a copy.
- **Rebuilding every box one to one.** Symptom: an expensive new system with the old problems. Fix: rebuild the result, and drop what nobody uses.

## Practice

```exercise
{"task": "Change the Python example so that the load is refused when more than 25% of the rows are rejected, and the target keeps its old state. Which line does the important work?", "hint": "An exception inside `with db:` rolls the transaction back.", "solution": "import sqlite3\n\ndb = sqlite3.connect(\":memory:\")\ndb.executescript(\"\"\"\nCREATE TABLE stg  (batch TEXT, order_id INTEGER, amount TEXT);\nCREATE TABLE rej  (batch TEXT, order_id INTEGER, reason TEXT);\nCREATE TABLE fact (order_id INTEGER PRIMARY KEY, amount REAL, batch TEXT);\n\"\"\")\nBAD = \"(order_id IS NULL OR amount GLOB '*[^0-9.]*')\"\n\ndef load(batch, rows, limit=0.25):\n    with db:                                   # an exception in here undoes everything\n        for t in (\"stg\", \"rej\"):\n            db.execute(f\"DELETE FROM {t} WHERE batch = ?\", (batch,))\n        db.executemany(\"INSERT INTO stg VALUES (?, ?, ?)\", [(batch, *r) for r in rows])\n        db.execute(f\"\"\"INSERT INTO rej SELECT batch, order_id,\n                         CASE WHEN order_id IS NULL THEN 'no order_id' ELSE 'bad amount' END\n                       FROM stg WHERE batch = ? AND {BAD}\"\"\", (batch,))\n        db.execute(f\"\"\"INSERT INTO fact SELECT order_id, CAST(amount AS REAL), batch\n                       FROM stg WHERE batch = ? AND NOT {BAD}\n                       ON CONFLICT (order_id) DO UPDATE\n                         SET amount = excluded.amount, batch = excluded.batch\"\"\", (batch,))\n        bad = db.execute(\"SELECT COUNT(*) FROM rej WHERE batch = ?\", (batch,)).fetchone()[0]\n        if rows and bad / len(rows) > limit:\n            raise ValueError(f\"{bad} of {len(rows)} rows rejected, load refused\")\n\nload(\"2026-12-28\", [(101, \"40.00\"), (103, \"25.00\")])\ntry:\n    load(\"2026-12-29\", [(101, \"99.00\"), (102, \"abc\"), (None, \"12.50\"), (103, \"25.00\")])\nexcept ValueError as e:\n    print(e)\nprint(db.execute(\"SELECT * FROM fact ORDER BY order_id\").fetchall())\n\n# Output:\n# 2 of 4 rows rejected, load refused\n# [(101, 40.0, '2026-12-28'), (103, 25.0, '2026-12-28')]\n\n# `with db:` does the important work: order 101 keeps its old amount of 40.0.\n# The rejects are undone too. In real life, save them in a separate transaction so people can see what was wrong.", "lang": "python"}
```

```exercise
{"task":"A package loads 2 million orders and uses an OLE DB Command to update a customer total for each row. It takes 5 hours. Describe a faster design.","hint":"How many SQL statements does it send now, and how many are needed?","solution":"It sends 2 million separate statements. Instead:\n1. Load the orders into a staging table with a bulk (fast load) destination.\n2. Run one SQL statement from the control flow:\n   UPDATE c SET c.total = c.total + s.amount\n   FROM dbo.customer c\n   JOIN (SELECT customer_id, SUM(amount) AS amount FROM stg.orders GROUP BY customer_id) s\n     ON s.customer_id = c.customer_id;\nThis update is not safe to repeat, because it adds again. Better: recalculate the total from the orders table for the customers in this batch.","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"A task did not start because the task before it failed. Which part of the package decides this?","options":["The data flow","The control flow","The connection manager"],"answer":1,"why":"Control flow holds the order and the success or failure conditions. The data flow only handles rows inside one task."},{"q":"Your scheduler shows an SSIS run as finished after one second, but data arrives an hour later. Why?","options":["The execution was started without SYNCHRONIZED = 1","The package ran in 32-bit mode","The logging level was too low"],"answer":0,"why":"start_execution returns immediately by default. The caller then knows only that the package was started."},{"q":"In PowerCenter, what runs a mapping with real connections?","options":["The repository","A parameter file","A session"],"answer":2,"why":"A mapping is only a design. The session adds connections and runtime settings, and a workflow orders the sessions."},{"q":"A package works in Visual Studio but fails to connect on the server. What is the likely cause?","options":["The server has too many CPU cores","The password was encrypted with the developer's user key","SSISDB does not support parameters"],"answer":1,"why":"The default protection level ties secrets to the developer's Windows user. The server account cannot decrypt them."},{"q":"staged = 1000, loaded = 970, rejected = 20. What does this tell you?","options":["The load is fine, 97% arrived","The reject limit is too strict","10 rows vanished and somebody must find out where"],"answer":2,"why":"Every row must be loaded or rejected. A gap means a filter or a join drops rows without recording it."}]
```

```cards
[{"q":"Control flow","a":"The order of tasks and what happens on success or failure."},{"q":"Data flow","a":"The path of rows from source through transformations to target."},{"q":"SSISDB","a":"The SSIS Catalog database: deployed projects, environments, and run history."},{"q":"Mapping, session, workflow","a":"PowerCenter: the design of the flow, the runnable unit with settings, and the order of sessions."},{"q":"Blocking transformation","a":"One that needs all rows before it outputs the first, such as Sort. Uses memory and time."},{"q":"PowerCenter 10.5 end of support","a":"31 March 2026. Check for a paid extension if it is still in use."},{"q":"Azure-SSIS integration runtime","a":"Machines managed by Azure Data Factory that run existing SSIS packages."},{"q":"Balance check","a":"Rows staged must equal rows loaded plus rows rejected."}]
```

## Sources

- [What's new in Integration Services in SQL Server 2025](https://learn.microsoft.com/en-us/sql/integration-services/what-s-new-in-integration-services-in-sql-server-2025?view=sql-server-ver17)
- [SSIS Catalog](https://learn.microsoft.com/en-us/sql/integration-services/catalog/ssis-catalog?view=sql-server-ver17)
- [catalog.create_execution](https://learn.microsoft.com/en-us/sql/integration-services/system-stored-procedures/catalog-create-execution-ssisdb-database?view=sql-server-ver17)
- [Run SSIS packages in Azure](https://learn.microsoft.com/en-us/sql/integration-services/lift-shift/ssis-azure-lift-shift-ssis-packages-overview?view=sql-server-ver17)
- [Informatica downloads and support dates](https://www.informatica.com/download.html)
- [Talend Open Studio status](https://www.qlik.com/us/products/talend-open-studio)
