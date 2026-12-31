---
title: Build a small, reliable ETL job
level: pro
minutes: 75
summary: Build a complete job that extracts, checks and loads daily files, can be repeated safely, and tells you what it did.
---

## The problem

Every night a shop's cash system writes one CSV file per day into a folder. The finance team wants the orders in a database, correct and by 7 a.m.

A script of ten lines can do this on a good day. But think of the bad days. The file is late. It is sent twice. It is corrected and sent again. Two rows have no amount. The column names have changed. The machine restarts in the middle of loading.

The difference between a script and a **job** is what happens on those days. In this lesson you build a real job from the parts of the earlier lessons. **ETL** means extract, transform, load: get the data, bring it into shape, store it.

## Decide before you code

Write down the answers to a few questions first. They *are* the design.

| Question | Our answer |
|---|---|
| What is one row? | One order |
| What is the key? | `order_id` |
| What is one unit of work? | One day, one file |
| What if a day is sent again? | The new file replaces that day completely |
| What about a bad row? | Set it aside with a reason; stop if more than 20 percent are bad |
| What if the columns change? | Stop at once, load nothing |
| How do we know that it worked? | One row per run in a table `runs` |

The most important choice is the fourth. Replacing a whole day makes the job **idempotent**: once or five times, the result is the same.

```flow
{"title":"The job from file to table","nodes":[{"id":"file","label":"orders_DAY.csv","col":0,"row":0,"detail":"The raw file is never changed. It is the evidence of what was sent."},{"id":"ext","label":"extract","col":1,"row":0,"detail":"Reads the file and checks the column names. A wrong header stops the job."},{"id":"tr","label":"transform","col":2,"row":0,"detail":"Converts types and checks the rules for each row. No reading or writing here."},{"id":"gate","label":"quality gate","col":3,"row":0,"detail":"Compares the share of bad rows with the limit, before anything is written."},{"id":"load","label":"load","col":4,"row":0,"detail":"One transaction: delete the day, insert the day, save the rejects, note the run."},{"id":"db","label":"orders","col":5,"row":0,"detail":"Holds each day either completely old or completely new."},{"id":"rej","label":"rejects","col":4,"row":1,"detail":"Bad rows with a reason, so that somebody can fix the source."},{"id":"runs","label":"runs","col":5,"row":1,"detail":"One line per run: day, status, counts and message. This is the first place to look."}],"edges":[["file","ext"],["ext","tr"],["tr","gate"],["gate","load"],["load","db"],["load","rej"],["load","runs"]]}
```

## The code

Save this as `etl.py`. It needs only the standard library.

```python
"""Load one day of orders from a CSV file into SQLite. Safe to run again."""
import argparse
import csv
import json
import logging
import sqlite3
import sys
from contextlib import closing
from datetime import date
from pathlib import Path

log = logging.getLogger("orders_etl")
COLUMNS = ["order_id", "customer", "amount", "status"]
STATUSES = {"paid", "pending", "cancelled"}
MAX_BAD_SHARE = 0.20

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
  order_id INTEGER PRIMARY KEY, day TEXT NOT NULL, customer TEXT NOT NULL,
  amount_paise INTEGER NOT NULL CHECK (amount_paise >= 0), status TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS ix_orders_day ON orders (day);
CREATE TABLE IF NOT EXISTS rejects (day TEXT, line INTEGER, reason TEXT, raw TEXT);
CREATE TABLE IF NOT EXISTS runs (
  run_id INTEGER PRIMARY KEY, day TEXT, status TEXT, rows_read INTEGER,
  rows_loaded INTEGER, rows_rejected INTEGER, message TEXT,
  finished_at TEXT DEFAULT CURRENT_TIMESTAMP);
"""

class DataError(Exception):
    """The input is not fit to load. Trying again will not help."""

def extract(path: Path) -> list[dict]:
    if not path.exists():
        raise DataError(f"file not found: {path.name}")
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != COLUMNS:
            raise DataError(f"unexpected columns: {reader.fieldnames}")
        return list(reader)

def parse_row(row: dict) -> dict:
    if None in row or None in row.values():
        raise ValueError("wrong number of fields")
    status = row["status"].strip().lower()
    if status not in STATUSES:
        raise ValueError(f"unknown status {status!r}")
    customer = row["customer"].strip()
    if not customer:
        raise ValueError("customer is missing")
    amount = round(float(row["amount"]) * 100)
    if amount < 0:
        raise ValueError("amount is negative")
    return {"order_id": int(row["order_id"]), "customer": customer,
            "amount_paise": amount, "status": status}

def transform(rows: list[dict]) -> tuple[list[dict], list[dict]]:
    good, bad = {}, []
    for line, row in enumerate(rows, start=1):
        try:
            order = parse_row(row)
            if order["order_id"] in good:
                raise ValueError("order_id appears twice in the file")
            good[order["order_id"]] = order
        except (ValueError, OverflowError) as error:
            bad.append({"line": line, "reason": str(error), "raw": json.dumps(row, default=str)})
    return list(good.values()), bad

def quality_gate(good: list, bad: list) -> None:
    total = len(good) + len(bad)
    if total == 0:
        raise DataError("the file has no rows")
    if len(bad) / total > MAX_BAD_SHARE:
        raise DataError(f"{len(bad)} of {total} rows are bad, first: {bad[0]['reason']}")

def load(con, day: str, good: list, bad: list) -> None:
    with con:                                            # one transaction
        con.execute("DELETE FROM orders WHERE day = ?", (day,))
        con.execute("DELETE FROM rejects WHERE day = ?", (day,))
        con.executemany(
            "INSERT INTO orders (order_id, day, customer, amount_paise, status) "
            "VALUES (:order_id, :day, :customer, :amount_paise, :status)",
            [{**r, "day": day} for r in good])
        con.executemany(
            "INSERT INTO rejects VALUES (:day, :line, :reason, :raw)",
            [{**r, "day": day} for r in bad])
        record_run(con, day, "success", len(good) + len(bad), len(good), len(bad))

def record_run(con, day, status, read=0, loaded=0, rejected=0, message=None):
    con.execute("INSERT INTO runs (day, status, rows_read, rows_loaded, rows_rejected, message) "
                "VALUES (?, ?, ?, ?, ?, ?)", (day, status, read, loaded, rejected, message))

def run(day: date, inbox: Path, db: Path) -> int:
    name = day.isoformat()
    with closing(sqlite3.connect(db)) as con:
        con.executescript(SCHEMA)
        try:
            rows = extract(inbox / f"orders_{name}.csv")
            good, bad = transform(rows)
            quality_gate(good, bad)
            load(con, name, good, bad)
        except Exception as error:
            with con:
                record_run(con, name, "failed", message=f"{type(error).__name__}: {error}")
            if isinstance(error, DataError):
                log.error("day=%s status=failed reason=%s", name, error)
            else:
                log.exception("day=%s status=failed", name)
            return 1
        log.info("day=%s status=success read=%d loaded=%d rejected=%d",
                 name, len(rows), len(good), len(bad))
        return 0

def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("day", type=date.fromisoformat, help="for example 2026-01-05")
    parser.add_argument("--inbox", type=Path, default=Path("inbox"))
    parser.add_argument("--db", type=Path, default=Path("shop.db"))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(levelname)s %(message)s")
    return run(args.day, args.inbox, args.db)

if __name__ == "__main__":
    raise SystemExit(main())
```

Read it again with these questions in mind:

- **Why is the day a parameter?** So that you can load any day again. A job that always means "today" cannot repair last Tuesday. Loading old days again is called a **backfill**.
- **Why are the checks before `load`?** If the file is bad, yesterday's good data stays in place.
- **Why does `load` do everything in one transaction?** After a crash you find the old day or the new day, never half of one.
- **Why paise and not rupees with decimals?** Whole numbers add up exactly.
- **Why is the failure written after the rollback?** Otherwise the note about the failure would be rolled back too.

## Try the bad days

This script makes some files and plays through a week. It calls the job as the scheduler would.

```python
import sqlite3
from pathlib import Path

import etl

inbox = Path("inbox")
inbox.mkdir(exist_ok=True)
Path("shop.db").unlink(missing_ok=True)
HEAD = "order_id,customer,amount,status\n"

def put(day, body, head=HEAD):
    (inbox / f"orders_{day}.csv").write_text(head + body, encoding="utf-8")

def job(title, day):
    print(f"\n# {title}")
    print("exit code", etl.main([day]))

put("2026-01-05", "1,Asha,1200.50,paid\n2,Ravi,450,Pending\n3,Meera,980,paid\n"
                  "4,John,300,paid\n5,Sana,,paid\n")
job("normal day, one bad row", "2026-01-05")
job("the same file again", "2026-01-05")

put("2026-01-05", "1,Asha,1200.50,paid\n2,Ravi,450,paid\n3,Meera,980,cancelled\n"
                  "4,John,300,paid\n5,Sana,75,paid\n")
job("corrected file", "2026-01-05")

put("2026-01-06", "6,Asha,x,paid\n7,Ravi,-5,paid\n8,Meera,10,paid\n")
job("too many bad rows", "2026-01-06")

put("2026-01-07", "9;Asha;10;paid\n", head="order_id;customer;amount;status\n")
job("the format has changed", "2026-01-07")
job("no file yet", "2026-01-08")

con = sqlite3.connect("shop.db")
print("\norders:")
for row in con.execute("SELECT * FROM orders ORDER BY order_id"):
    print(" ", row)
print("runs:")
for row in con.execute("SELECT run_id, day, status, rows_loaded, rows_rejected FROM runs"):
    print(" ", row)
con.close()
```

```output

# normal day, one bad row
INFO day=2026-01-05 status=success read=5 loaded=4 rejected=1
exit code 0

# the same file again
INFO day=2026-01-05 status=success read=5 loaded=4 rejected=1
exit code 0

# corrected file
INFO day=2026-01-05 status=success read=5 loaded=5 rejected=0
exit code 0

# too many bad rows
ERROR day=2026-01-06 status=failed reason=2 of 3 rows are bad, first: could not convert string to float: 'x'
exit code 1

# the format has changed
ERROR day=2026-01-07 status=failed reason=unexpected columns: ['order_id;customer;amount;status']
exit code 1

# no file yet
ERROR day=2026-01-08 status=failed reason=file not found: orders_2026-01-08.csv
exit code 1

orders:
  (1, '2026-01-05', 'Asha', 120050, 'paid')
  (2, '2026-01-05', 'Ravi', 45000, 'paid')
  (3, '2026-01-05', 'Meera', 98000, 'cancelled')
  (4, '2026-01-05', 'John', 30000, 'paid')
  (5, '2026-01-05', 'Sana', 7500, 'paid')
runs:
  (1, '2026-01-05', 'success', 4, 1)
  (2, '2026-01-05', 'success', 4, 1)
  (3, '2026-01-05', 'success', 5, 0)
  (4, '2026-01-06', 'failed', 0, 0)
  (5, '2026-01-07', 'failed', 0, 0)
  (6, '2026-01-08', 'failed', 0, 0)
```

After three runs for 5 January there are five orders, not thirteen. The bad files did no harm, and the `runs` table tells the whole story.

## Test it

```python
import sqlite3
from datetime import date

import etl

HEAD = "order_id,customer,amount,status\n"
DAY = date(2026, 1, 5)

def write(tmp_path, body, head=HEAD):
    (tmp_path / "orders_2026-01-05.csv").write_text(head + body, encoding="utf-8")

def rows(tmp_path, sql="SELECT order_id, amount_paise FROM orders ORDER BY order_id"):
    con = sqlite3.connect(tmp_path / "t.db")
    result = con.execute(sql).fetchall()
    con.close()
    return result

def test_running_twice_gives_the_same_table(tmp_path):
    write(tmp_path, "1,Asha,12.34,paid\n2,Ravi,5,paid\n")
    assert etl.run(DAY, tmp_path, tmp_path / "t.db") == 0
    first = rows(tmp_path)
    assert etl.run(DAY, tmp_path, tmp_path / "t.db") == 0
    assert rows(tmp_path) == first == [(1, 1234), (2, 500)]

def test_a_bad_file_keeps_the_old_data(tmp_path):
    write(tmp_path, "1,Asha,10,paid\n")
    etl.run(DAY, tmp_path, tmp_path / "t.db")
    write(tmp_path, "1,Asha,oops,paid\n")
    assert etl.run(DAY, tmp_path, tmp_path / "t.db") == 1
    assert rows(tmp_path) == [(1, 1000)]
    assert rows(tmp_path, "SELECT status FROM runs ORDER BY run_id") == [("success",), ("failed",)]

def test_no_row_is_lost():
    good, bad = etl.transform([
        {"order_id": "1", "customer": "A", "amount": "1", "status": "paid"},
        {"order_id": "1", "customer": "A", "amount": "1", "status": "paid"},
        {"order_id": "2", "customer": "", "amount": "1", "status": "paid"},
    ])
    assert (len(good), len(bad)) == (1, 2)
```

```bash
python -m pytest -q test_etl.py
```

```output
...                                                                      [100%]
3 passed in 0.18s
```

## In production

The shape stays the same when the parts grow:

| Here | At work |
|---|---|
| Folder `inbox` | S3, ADLS or Cloud Storage |
| SQLite | Snowflake, BigQuery, Redshift, or Delta tables |
| Delete and insert a day | Overwrite a partition, or `MERGE` |
| You type the command | Airflow or another [orchestrator](#/07-orchestration-quality/01-why-orchestration) passes the day |
| Table `runs` | The same, plus alerts and dashboards |
| `transform` in Python | Often SQL in the warehouse, that is, [ELT](#/04-modeling-warehousing/05-etl-vs-elt) |

- **A missing file is a special case.** "Not there yet" deserves another try in 15 minutes. "Not there at 6 a.m." deserves an alert. Leave the waiting to the scheduler.
- **Do not run two jobs for the same day at once.** Most schedulers have a setting for the largest number of parallel runs.
- **Watch the numbers, not only the status.** 5 rows instead of the usual 5,000 is a "success" here. Compare with the average of the last days.
- **Large files:** `extract` returns a list, and that is fine for some hundred thousand rows. Above that, load the raw file into a staging table and transform it with SQL.
- **Write a short runbook**: how to run a day again, where the rejects are, and whom to ask about the source.

> **Interview:** This is a good project to talk about. Do not list the tools. Say what happens on a bad day and how the design deals with it.

## Common mistakes

- **Rows are doubled after a retry.** The job only appends. Replace the unit of work, or upsert by key.
- **An order that changes its day stops the load** with a uniqueness error, because its id still exists under the old day. Decide on a rule: upsert by `order_id`, or make `(order_id, day)` the key.
- **The report was empty for ten minutes.** The delete was committed before the insert. Use one transaction.
- **A backfill used today's date.** Somewhere the code calls `date.today()`. Pass the day in everywhere.
- **All rows were rejected, and the job was green.** There was no quality gate. Set a limit.

## Practice

These build on `etl.py`, and on the database that `demo.py` made.

```exercise
{"task":"Backfill. Write a script that loads all days from a start to an end date, continues after a failed day, and at the end lists the days that failed.","hint":"`timedelta(days=1)` moves to the next day. Collect the days for which `etl.run` returns 1.","solution":"from datetime import date, timedelta\nfrom pathlib import Path\nimport etl\n\ndef backfill(start, end):\n    failed = []\n    day = start\n    while day <= end:\n        if etl.run(day, Path(\"inbox\"), Path(\"shop.db\")) != 0:\n            failed.append(day.isoformat())\n        day += timedelta(days=1)\n    return failed\n\netl.log.disabled = True                 # keep this demo short\nprint(\"failed days:\", backfill(date(2026, 1, 5), date(2026, 1, 8)))\n\n# Output:\n# failed days: ['2026-01-06', '2026-01-07', '2026-01-08']","lang":"python"}
```

```exercise
{"task":"Write a check that finds days with an unusual number of rows: less than half of the average of all successful days. Test it with made-up numbers.","hint":"Give the function a dictionary `{day: rows}`, so that it needs no database. For each day compare with the average of the *other* days.","solution":"def unusual_days(counts, minimum_share=0.5):\n    result = []\n    for day, n in counts.items():\n        others = [c for d, c in counts.items() if d != day]\n        if others and n < minimum_share * sum(others) / len(others):\n            result.append(day)\n    return result\n\nprint(unusual_days({\"01-05\": 5000, \"01-06\": 5200, \"01-07\": 40, \"01-08\": 4900}))\nprint(unusual_days({\"01-05\": 5000}))\n\n# Output:\n# ['01-07']\n# []","lang":"python"}
```

```exercise
{"task":"Skip a file that has not changed since its last successful load. How do you recognise it, and where would you store that?","hint":"A hash is a short fingerprint of the content. `hashlib.sha256(bytes).hexdigest()` makes one. File times are not reliable, because copying can change them.","solution":"import hashlib\nimport sqlite3\nfrom pathlib import Path\n\ndef fingerprint(path):\n    return hashlib.sha256(Path(path).read_bytes()).hexdigest()\n\ncon = sqlite3.connect(\"shop.db\")\ncon.execute(\"CREATE TABLE IF NOT EXISTS loaded_files (day TEXT PRIMARY KEY, sha256 TEXT)\")\n\ndef is_new(day, path):\n    row = con.execute(\"SELECT sha256 FROM loaded_files WHERE day = ?\", (day,)).fetchone()\n    return row is None or row[0] != fingerprint(path)\n\ndef remember(day, path):                 # belongs in the same transaction as load()\n    with con:\n        con.execute(\"INSERT INTO loaded_files VALUES (?, ?) ON CONFLICT (day) \"\n                    \"DO UPDATE SET sha256 = excluded.sha256\", (day, fingerprint(path)))\n\npath = \"inbox/orders_2026-01-05.csv\"\nprint(\"new:\", is_new(\"2026-01-05\", path))\nremember(\"2026-01-05\", path)\nprint(\"new:\", is_new(\"2026-01-05\", path))\ncon.close()\n\n# Output:\n# new: True\n# new: False","lang":"python"}
```

```exercise
{"task":"The job crashes between `quality_gate` and the end of `load`. Describe what is in `orders`, `rejects` and `runs` afterwards, and what the scheduler should do.","hint":"Which statements belong to the transaction? Is there time to write \"failed\" when the machine loses power?","solution":"orders and rejects: exactly as before the run. The transaction was never committed,\nso SQLite undoes the delete and the inserts when the database is opened again.\n\nruns: no new line at all if the machine lost power, because the except block never ran.\nSo \"no line for this day\" also has to raise an alert, not only \"failed\".\n(You could write a line \"started\" before the work begins, and look for old ones.)\n\nThe scheduler should simply run the same day again. The job is idempotent, so this is safe.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Why does the job take the day as a parameter?","options":["It makes the job faster","Any day can be loaded or repaired again","SQLite needs it"],"answer":1,"why":"With \"today\" built in, a backfill or a repeat after midnight would load the wrong day."},{"q":"Why is the quality gate before the load?","options":["A bad file must not replace good data","Checks are not possible later","It saves disk space"],"answer":0,"why":"Later checks are possible too, but by then readers may already have seen the bad data."},{"q":"What makes this load idempotent?","options":["The log file","The index on `day`","Deleting and inserting the whole day in one transaction"],"answer":2,"why":"Each run brings the day to the state of the file, whatever was there before."},{"q":"The file has the columns in a different order. What does the job do?","options":["It loads them, because names are used","It stops, because the header is not exactly as expected","It rejects every row"],"answer":1,"why":"The check compares the list with its order. DictReader could handle a new order, so you may choose to relax this and compare sets."},{"q":"A run is green but loaded 5 rows instead of 5,000. What is missing?","options":["A check of the volume against earlier days","More retries","A faster database"],"answer":0,"why":"Technically everything worked. Only a comparison with the past shows that something is wrong."}]
```

```cards
[{"q":"What does ETL stand for?","a":"Extract, transform, load."},{"q":"What is a backfill?","a":"Running a job for days in the past, to load or repair them."},{"q":"What is a quality gate?","a":"A check that stops the job before bad data is published."},{"q":"What belongs in a run log table?","a":"Day, status, rows read, loaded and rejected, a message and the time."},{"q":"Why keep the raw file unchanged?","a":"To prove what was sent, and to load again after a bug fix."},{"q":"How do you survive a crash in the middle of a load?","a":"Do all changes in one transaction, and run the same unit of work again."},{"q":"Why keep `transform` free of reading and writing?","a":"It can be tested with plain values and reused with other sources."}]
```

## Sources

- [Python: sqlite3 and transactions](https://docs.python.org/3/library/sqlite3.html)
- [Python: argparse](https://docs.python.org/3/library/argparse.html)
- [Python: csv module](https://docs.python.org/3/library/csv.html)
- [SQLite: transactions](https://www.sqlite.org/lang_transaction.html)
- [pytest: get started](https://docs.pytest.org/en/stable/getting-started.html)
