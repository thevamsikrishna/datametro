---
title: Project: a local ETL with Python and SQLite
level: beginner
minutes: 120
summary: Build a small pipeline that loads daily order files, keeps the bad rows, and can be run twice without harm.
---

## The problem

A shop drops one CSV file of orders into a folder every morning. The owner wants one number she can trust: total sales. The files are not perfect. Some rows have no customer, some dates are broken, and an order can appear again the next day with a corrected amount.

A quick script that adds up the numbers will be wrong within a week, and nobody will know. You will build the version that a team could keep: it checks each row, saves what it rejects and why, records every run, and gives the same result when somebody runs it twice.

**ETL** means *extract, transform, load*: read the data, check and reshape it, write it somewhere useful. You need only Python 3.10 or newer. SQLite, a complete small database that lives in one file, comes with it.

## What you will build

```flow
{"title":"Order files to a trusted total","nodes":[{"id":"csv","label":"Daily CSV files","col":0,"row":0,"detail":"One file per day in `incoming/`. Everything in a CSV is text, so nothing is trusted yet. The pipeline never changes these files, so any day can be loaded again."},{"id":"check","label":"Check each row","col":1,"row":0,"detail":"Required fields, a real date, an amount with at most two decimals. A bad row gets a reason. A bad **header** stops the whole file, because then every row is suspect."},{"id":"orders","label":"orders table","col":2,"row":0,"detail":"One row per `order_id`. A newer version of an order replaces the older one. An older version is ignored, so the order in which you load files does not matter."},{"id":"rejects","label":"rejects table","col":2,"row":1,"detail":"File name, line number, reason and the original text. This is what you send to the team that makes the file."},{"id":"runs","label":"runs table","col":2,"row":2,"detail":"One row per successful run: rows read, valid, rejected and changed. It answers the question: did yesterday's file load?"},{"id":"report","label":"Sales report","col":3,"row":0,"detail":"SQL over the clean table. It never reads the CSV files directly."}],"edges":[["csv","check","read as text"],["check","orders","valid rows"],["check","rejects","bad rows"],["check","runs","counts"],["orders","report","SQL"]]}
```

## Step 1: make the input

Create a folder `local-etl`, open a terminal in it, and save this as `make_files.py`. It writes three small files, so your input is the same as ours.

```python
# file: make_files.py
from pathlib import Path

HEADER = "order_id,ordered_on,customer,amount,updated_at\n"
FILES = {
    "orders_2026-04-01.csv": HEADER
    + "1001,2026-04-01,Asha,19.99,2026-04-01T09:00:00\n"
    + '1002,2026-04-01,"Lin, Wei",7.50,2026-04-01T09:30:00\n'
    + "1003,2026-04-01,Sam,12.00,2026-04-01T11:00:00\n"
    + "1004,not-a-date,Jo,5.00,2026-04-01T11:10:00\n"
    + "1005,2026-04-01,,3.00,2026-04-01T11:20:00\n",
    "orders_2026-04-02.csv": HEADER
    + '1002,2026-04-01,"Lin, Wei",8.25,2026-04-02T08:00:00\n'
    + "1006,2026-04-02,Asha,40.00,2026-04-02T10:00:00\n"
    + "1007,2026-04-02,Ravi\n"
    + "1008,2026-04-02,Ravi,19.999,2026-04-02T12:00:00\n",
    "orders_2026-04-03.csv": "id,date,customer,total\n1009,2026-04-03,Sam,5.00\n",
}

folder = Path("incoming")
folder.mkdir(exist_ok=True)
for name, text in FILES.items():
    (folder / name).write_text(text, encoding="utf-8")
print("wrote", len(FILES), "files")
```

```bash
python make_files.py
```

```output
wrote 3 files
```

Look for the traps: a comma inside a name, a corrected order (1002), a row that is cut short (1007), an amount with three decimals, and a third file with a different header.

## Step 2: write the pipeline

Save as `etl.py`:

```python
# file: etl.py
import csv
import sqlite3
import sys
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

COLUMNS = ["order_id", "ordered_on", "customer", "amount", "updated_at"]

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    order_id     TEXT PRIMARY KEY,
    ordered_on   TEXT NOT NULL,
    customer     TEXT NOT NULL,
    amount_cents INTEGER NOT NULL CHECK (amount_cents >= 0),
    updated_at   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rejects (
    file_name TEXT, line_no INTEGER, reason TEXT, raw TEXT,
    PRIMARY KEY (file_name, line_no)
);
CREATE TABLE IF NOT EXISTS runs (
    run_id INTEGER PRIMARY KEY, file_name TEXT, finished_at TEXT,
    rows_read INTEGER, valid INTEGER, rejected INTEGER, changed INTEGER
);
"""

UPSERT = """
INSERT INTO orders (order_id, ordered_on, customer, amount_cents, updated_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT (order_id) DO UPDATE SET
    ordered_on   = excluded.ordered_on,
    customer     = excluded.customer,
    amount_cents = excluded.amount_cents,
    updated_at   = excluded.updated_at
WHERE excluded.updated_at > orders.updated_at
"""


def parse(row):
    """Return a clean tuple, or raise ValueError with a reason a person can read."""
    if None in row or None in row.values():
        raise ValueError("wrong number of columns")
    row = {name: value.strip() for name, value in row.items()}
    for name in COLUMNS:
        if not row[name]:
            raise ValueError(f"{name} is empty")
    try:
        ordered_on = datetime.strptime(row["ordered_on"], "%Y-%m-%d").date().isoformat()
        updated_at = datetime.strptime(row["updated_at"], "%Y-%m-%dT%H:%M:%S").isoformat()
    except ValueError:
        raise ValueError("bad date") from None
    try:
        cents = Decimal(row["amount"]) * 100
    except InvalidOperation:
        raise ValueError("amount is not a number") from None
    if not cents.is_finite() or cents < 0 or cents != int(cents):
        raise ValueError("amount must be 0 or more, with at most 2 decimals")
    return row["order_id"], ordered_on, row["customer"], int(cents), updated_at


def read_file(path):
    valid, rejects = [], []
    with open(path, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != COLUMNS:
            raise ValueError(f"unexpected header: {reader.fieldnames}")
        for row in reader:
            try:
                valid.append(parse(row))
            except ValueError as err:
                rejects.append((path.name, reader.line_num, str(err), repr(row)))
    return valid, rejects


def load(db_path, csv_path):
    path = Path(csv_path)
    valid, rejects = read_file(path)            # fails before touching the database
    with closing(sqlite3.connect(db_path)) as con:
        con.executescript(SCHEMA)
        with con:                               # one transaction: all of it or none of it
            changed = sum(con.execute(UPSERT, row).rowcount for row in valid)
            con.execute("DELETE FROM rejects WHERE file_name = ?", (path.name,))
            con.executemany("INSERT INTO rejects VALUES (?, ?, ?, ?)", rejects)
            now = datetime.now(timezone.utc).isoformat(timespec="seconds")
            con.execute(
                "INSERT INTO runs (file_name, finished_at, rows_read, valid, rejected, changed)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (path.name, now, len(valid) + len(rejects), len(valid), len(rejects), changed))
    print(f"{path.name}: valid={len(valid)} rejected={len(rejects)} changed={changed}")


if __name__ == "__main__":
    try:
        load("orders.db", sys.argv[1])
    except (OSError, ValueError) as err:
        sys.exit(f"FAILED: {err}")
```

Four decisions are worth being able to explain:

- **Money is stored as whole cents.** Binary decimals such as `0.1` are not exact, and small errors add up.
- **The load is an upsert**: insert a new key, or update the row that has it. `excluded` means the row we tried to insert. The `WHERE` line lets only a newer version win.
- **One transaction.** The orders, the rejects and the run record are saved together or not at all. `with con:` commits at the end and rolls back on an error. It does not close the connection, so `closing` does that.
- **The `?` marks** keep values apart from the SQL text. A name like `O'Brien` cannot break the statement.

## Step 3: run it, then run it again

```bash
python etl.py incoming/orders_2026-04-01.csv
python etl.py incoming/orders_2026-04-02.csv
python etl.py incoming/orders_2026-04-02.csv
python etl.py incoming/orders_2026-04-01.csv
```

```output
orders_2026-04-01.csv: valid=3 rejected=2 changed=3
orders_2026-04-02.csv: valid=2 rejected=2 changed=2
orders_2026-04-02.csv: valid=2 rejected=2 changed=0
orders_2026-04-01.csv: valid=3 rejected=2 changed=0
```

This is the most important result of the project. The second run of 2 April changed nothing. The old file of 1 April did not put back the old price of order 1002. A load you can safely repeat is called **idempotent**.

Now the file with the wrong header:

```bash
python etl.py incoming/orders_2026-04-03.csv || echo "exit code: $?"
```

```output
FAILED: unexpected header: ['id', 'date', 'customer', 'total']
exit code: 1
```

(`||` and `$?` are Bash. In PowerShell run the command alone, then `$LASTEXITCODE`.) A scheduler uses the exit code to see that a job failed. A script that prints "error" and ends with code 0 looks healthy.

## Step 4: report and check

Save as `report.py`:

```python
# file: report.py
import sqlite3
from contextlib import closing

QUERIES = {
    "Sales by day": "SELECT ordered_on, COUNT(*), SUM(amount_cents) FROM orders GROUP BY 1 ORDER BY 1",
    "Rejected rows": "SELECT file_name, line_no, reason FROM rejects ORDER BY 1, 2",
    "Runs": "SELECT run_id, file_name, rows_read, valid, rejected, changed FROM runs ORDER BY 1",
}

with closing(sqlite3.connect("orders.db")) as con:
    for title, query in QUERIES.items():
        print(f"-- {title}")
        for row in con.execute(query):
            print(*row, sep=" | ")
```

```bash
python report.py
```

```output
-- Sales by day
2026-04-01 | 3 | 4024
2026-04-02 | 1 | 4000
-- Rejected rows
orders_2026-04-01.csv | 5 | bad date
orders_2026-04-01.csv | 6 | customer is empty
orders_2026-04-02.csv | 4 | wrong number of columns
orders_2026-04-02.csv | 5 | amount must be 0 or more, with at most 2 decimals
-- Runs
1 | orders_2026-04-01.csv | 5 | 3 | 2 | 3
2 | orders_2026-04-02.csv | 4 | 2 | 2 | 2
3 | orders_2026-04-02.csv | 4 | 2 | 2 | 0
4 | orders_2026-04-01.csv | 5 | 3 | 2 | 0
```

Check it by hand: 19.99 + 8.25 + 12.00 = 40.24 for 1 April. Do this small sum once for every new pipeline.

## Step 5: test the rules

Tests keep the rules true when you change the code. Save as `test_etl.py`:

```python
# file: test_etl.py
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

import etl

HEADER = ",".join(etl.COLUMNS) + "\n"


class EtlTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.db = self.dir / "test.db"

    def load(self, *lines):
        path = self.dir / "in.csv"
        path.write_text(HEADER + "\n".join(lines) + "\n", encoding="utf-8")
        etl.load(self.db, path)

    def rows(self, query):
        with closing(sqlite3.connect(self.db)) as con:
            return con.execute(query).fetchall()

    def test_rerun_changes_nothing(self):
        line = "1,2026-04-01,Asha,10.00,2026-04-01T09:00:00"
        self.load(line)
        self.load(line)
        self.assertEqual(self.rows("SELECT COUNT(*), SUM(amount_cents) FROM orders"), [(1, 1000)])

    def test_older_version_loses(self):
        self.load("1,2026-04-01,Asha,12.00,2026-04-02T09:00:00",
                  "1,2026-04-01,Asha,10.00,2026-04-01T09:00:00")
        self.assertEqual(self.rows("SELECT amount_cents FROM orders"), [(1200,)])

    def test_bad_amounts_are_rejected(self):
        self.load(*(f"{i},2026-04-01,Asha,{bad},2026-04-01T09:00:00"
                    for i, bad in enumerate(["abc", "-1", "1.999", "NaN"])))
        self.assertEqual(self.rows("SELECT COUNT(*) FROM orders"), [(0,)])
        self.assertEqual(self.rows("SELECT COUNT(*) FROM rejects"), [(4,)])


if __name__ == "__main__":
    unittest.main()
```

Run `python -m unittest`. Among the lines printed by the pipeline you should see `Ran 3 tests` and `OK`.

## In production

The same ideas stay; the parts around them grow.

- **Schedule and alert.** A tool such as [Airflow](#/07-orchestration-quality/02-airflow-basics) starts the job, retries it and calls somebody. Also alert when *no file arrived*, because a job that never starts cannot fail.
- **Limit the rejects.** One bad row in a thousand is normal. If 30% are bad, stop the load.
- **Deleted orders.** This design never removes an order that disappears from the source. Agree on a delete flag, or compare with a full list regularly.
- **Storage.** SQLite allows one writer at a time and has no server. For a team, use PostgreSQL or a warehouse.
- **Private data.** The rejects table contains original rows, so it needs the same access rules as the orders.

To show this project to an employer, put it in a public Git repository with a README: what it does, the four commands, the output, and what it does *not* do. Leave `orders.db` out with a `.gitignore` file.

> **Interview:** "What happens if I run it twice?" is almost certain to come up. Answer with the key, the version rule and the test that proves it.

## Common mistakes

- **Totals double after a rerun.** Symptom: sales jump on the day of a retry. Fix: a primary key and an upsert, plus a test that loads the same file twice.
- **An old file brings old prices back.** Symptom: a corrected order returns to its first amount after a backfill. Fix: compare `updated_at` in the upsert.
- **Splitting lines with `line.split(",")`.** Symptom: "Lin, Wei" moves every later column by one. Fix: use the `csv` module.
- **Dropping bad rows silently.** Symptom: the source has more orders than you and nobody can say why. Fix: save the row, the line and the reason.
- **Catching every exception and continuing.** Symptom: green runs with an empty table. Fix: catch only the errors you expect, and exit with a non-zero code for the rest.

## Practice

```exercise
{"task":"Add a rule: if more than half of the rows in a file are bad, load nothing and fail. Write it as a function `check_share(valid, rejects)` and say where to call it.","hint":"It needs the two lists from `read_file`. Raise `ValueError`, because the main block already turns that into a failed run.","solution":"def check_share(valid, rejects, limit=0.5):\n    total = len(valid) + len(rejects)\n    if total and len(rejects) / total > limit:\n        raise ValueError(f\"{len(rejects)} of {total} rows are bad, nothing loaded\")\n\n# In load(), call it right after read_file(path), before the database is opened.\ncheck_share([\"a\", \"b\", \"c\"], [\"x\", \"y\"])          # 40% bad: fine\ntry:\n    check_share([\"a\"], [\"x\", \"y\"])                # 67% bad: stop\nexcept ValueError as err:\n    print(err)\n# Output:\n# 2 of 3 rows are bad, nothing loaded","lang":"python"}
```

```exercise
{"task":"Write a script `load_all.py` that loads every file in `incoming/` in name order, continues after a bad file, and ends with a non-zero exit code if any file failed.","hint":"`sorted(Path(\"incoming\").glob(\"*.csv\"))`, and collect the names of files that raised an error.","solution":"import sys\nfrom pathlib import Path\n\nimport etl\n\nfailed = []\nfor path in sorted(Path(\"incoming\").glob(\"*.csv\")):\n    try:\n        etl.load(\"orders.db\", path)\n    except (OSError, ValueError) as err:\n        print(f\"{path.name}: FAILED: {err}\")\n        failed.append(path.name)\n\nprint(\"failed files:\", failed)\n# Save it with this last line, so that a scheduler sees the failure:\n# sys.exit(1 if failed else 0)\n# Output:\n# orders_2026-04-01.csv: valid=3 rejected=2 changed=0\n# orders_2026-04-02.csv: valid=2 rejected=2 changed=0\n# orders_2026-04-03.csv: FAILED: unexpected header: ['id', 'date', 'customer', 'total']\n# failed files: ['orders_2026-04-03.csv']","lang":"python"}
```

## Check yourself

```quiz
[{"q":"The 2 April file is loaded a second time. Why is `changed` 0?","options":["SQLite skips files it has seen","The stored `updated_at` is not older, so the upsert updates nothing","The second run failed"],"answer":1,"why":"The `WHERE` in the upsert lets only a strictly newer version win. SQLite knows nothing about files."},{"q":"The header of a file is different. What should the job do?","options":["Reject each row separately","Guess the columns by position","Fail the file and load nothing"],"answer":2,"why":"With a different header every value may be in the wrong place. Guessing by position is how amounts end up in the wrong column."},{"q":"Why store 19.99 as 1999?","options":["Whole numbers are exact, binary fractions are not","SQLite cannot store decimals at all","It saves disk space"],"answer":0,"why":"SQLite can store floating-point numbers, but they are approximations. Whole cents add up exactly."},{"q":"The program crashes after writing half of the orders. What is in the database?","options":["Half of the orders","All orders but no run record","The state from before this run"],"answer":2,"why":"Everything is in one transaction, so an unfinished run is rolled back."},{"q":"Which signal catches a morning when no file arrived?","options":["The rejects table","An alert on the time of the last successful load","The exit code of the job"],"answer":1,"why":"A job that did not start has no exit code and no rejects. You must look for the missing success."}]
```

```cards
[{"q":"ETL","a":"Extract, transform, load: read data, check and reshape it, write it to its destination."},{"q":"Idempotent load","a":"Running it again with the same input leaves the same result."},{"q":"Upsert","a":"Insert a new key, or update the row that already has it."},{"q":"What does `excluded` mean in SQLite?","a":"The row that the INSERT tried to add."},{"q":"Why one transaction for data and run log?","a":"They are saved together or not at all, so the log never lies about the data."},{"q":"What belongs in a reject record?","a":"File, line, reason and the original values."},{"q":"Why does the exit code matter?","a":"Schedulers use it to see that a job failed."}]
```

## Sources

- [Python `csv` module](https://docs.python.org/3/library/csv.html)
- [Python `sqlite3`: the connection context manager](https://docs.python.org/3/library/sqlite3.html#how-to-use-the-connection-context-manager)
- [Python `decimal` module](https://docs.python.org/3/library/decimal.html)
- [SQLite UPSERT](https://www.sqlite.org/lang_upsert.html)
- [SQLite: appropriate uses](https://www.sqlite.org/whentouse.html)
