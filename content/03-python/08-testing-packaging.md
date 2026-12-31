---
title: Testing and packaging
level: advanced
minutes: 45
summary: Prove that your code works with pytest, and arrange a project so that it installs and runs the same way everywhere.
---

## The problem

You change one line in the cleaning function so that a new supplier's file works. It does. But the old supplier writes `1.200,50` and not `1,200.50`, and since your change his amounts are wrong by a factor of a hundred. Nobody notices for two weeks.

In the same week a colleague tries your script. It fails, because it needs a library that is only on your computer. Then it fails again, because her version of that library is newer.

Two habits prevent both stories. **Tests** are small programs that check your code, and are run after each change. **Packaging** describes what the project needs and how it is started, so that every machine gets the same.

## Shape of a project

```text
orders-etl/
  pyproject.toml          description, dependencies, tool settings
  src/orders_etl/
    __init__.py           may be empty; makes the folder a package
    clean.py              calculation only
    __main__.py           what runs with: python -m orders_etl
  tests/
    test_clean.py
```

A **module** is a file, and a **package** is a folder of modules. With the `src` folder in between, your tests use the package as it is configured, and not by accident whatever lies in the current folder.

## Code that can be tested

Here is the function from the story. It takes a text and returns a value. It reads no file, calls no database and looks at no clock. That is what makes it easy to test. Save it as `src/orders_etl/clean.py`:

```python
from decimal import Decimal, InvalidOperation

def parse_amount(text: str, decimal_mark: str = ".") -> Decimal:
    """Turn '1,200.50' or '1.200,50' into Decimal('1200.50')."""
    if decimal_mark not in (".", ","):
        raise ValueError(f"unknown decimal mark: {decimal_mark!r}")
    thousands = "," if decimal_mark == "." else "."
    cleaned = text.strip().replace(thousands, "").replace(decimal_mark, ".")
    try:
        return Decimal(cleaned)
    except InvalidOperation:
        raise ValueError(f"not an amount: {text!r}") from None

def split_valid(rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """Split rows into valid ones and rejected ones with a reason."""
    valid, rejected = [], []
    for row in rows:
        try:
            valid.append({**row, "amount": parse_amount(row["amount"])})
        except (KeyError, ValueError) as error:
            rejected.append({**row, "reason": str(error)})
    return valid, rejected
```

## Tests with pytest

`pytest` is the usual tool (`pip install pytest`). It finds files called `test_*.py` and runs each function whose name starts with `test_`. A test uses `assert`, followed by something that must be true. Save this as `tests/test_clean.py`:

```python
from decimal import Decimal

import pytest

from orders_etl.clean import parse_amount, split_valid

@pytest.mark.parametrize("text, mark, expected", [
    ("1200", ".", "1200"),
    ("1,200.50", ".", "1200.50"),
    ("1.200,50", ",", "1200.50"),
    ("  -7 ", ".", "-7"),
])
def test_parse_amount(text, mark, expected):
    assert parse_amount(text, mark) == Decimal(expected)

@pytest.mark.parametrize("text", ["", "abc", "12,5x"])
def test_parse_amount_refuses_bad_text(text):
    with pytest.raises(ValueError, match="not an amount"):
        parse_amount(text)

def test_no_row_is_lost():
    rows = [{"id": 1, "amount": "10"}, {"id": 2, "amount": "?"}, {"id": 3}]
    valid, rejected = split_valid(rows)
    assert [r["id"] for r in valid] == [1]
    assert [r["id"] for r in rejected] == [2, 3]
    assert len(valid) + len(rejected) == len(rows)
```

And the project description, `pyproject.toml`:

```toml
[build-system]
requires = ["setuptools>=77"]
build-backend = "setuptools.build_meta"

[project]
name = "orders-etl"
version = "0.1.0"
description = "Loads daily orders"
requires-python = ">=3.11"
dependencies = ["requests>=2.31"]

[project.optional-dependencies]
dev = ["pytest>=8"]

[tool.pytest.ini_options]
pythonpath = ["src"]
testpaths = ["tests"]
```

```bash
python -m pytest -q
```

```output
........                                                                 [100%]
8 passed in 0.07s
```

Each dot is a passed test. The seven parametrized cases and one more make eight. `parametrize` runs one test with many inputs: the cheapest way to add the strange value that broke production yesterday.

A failing test shows you the difference:

```python
from orders_etl.clean import split_valid

def test_shows_a_failure():
    valid, _ = split_valid([{"id": 1, "amount": "x"}])
    assert len(valid) == 1
```

```bash
python -m pytest -q tests/test_broken.py --no-header --tb=short
```

```output
F                                                                        [100%]
================================== FAILURES ===================================
____________________________ test_shows_a_failure _____________________________
tests\test_broken.py:5: in test_shows_a_failure
    assert len(valid) == 1
E   assert 0 == 1
E    +  where 0 = len([])
=========================== short test summary info ===========================
FAILED tests/test_broken.py::test_shows_a_failure - assert 0 == 1
1 failed in 0.13s
```

## Fixtures: prepare and clean up

Tests often need a small file or a database. A **fixture** is a function that prepares it. The test asks for it by using its name as a parameter. pytest already has some, such as `tmp_path`, an empty folder for each test.

```python
import sqlite3

import pytest

@pytest.fixture
def con():
    connection = sqlite3.connect(":memory:")       # lives only in memory
    connection.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, amount INTEGER)")
    yield connection                               # the test runs here
    connection.close()

def load(con, rows):
    with con:
        con.executemany("INSERT INTO orders VALUES (?, ?) "
                        "ON CONFLICT (id) DO UPDATE SET amount = excluded.amount", rows)

def test_loading_twice_changes_nothing(con):
    load(con, [(1, 10), (2, 20)])
    load(con, [(1, 10), (2, 20)])
    assert con.execute("SELECT COUNT(*), SUM(amount) FROM orders").fetchone() == (2, 30)

def test_file_is_written(tmp_path):
    target = tmp_path / "out.txt"
    target.write_text("ok", encoding="utf-8")
    assert target.read_text(encoding="utf-8") == "ok"
```

```bash
python -m pytest -q tests/test_db.py
```

```output
..                                                                       [100%]
2 passed in 0.05s
```

The first test is one every load job should have: **run it twice and compare**.

## What to replace in a test

Tests must not depend on the network, today's date or a colleague's database. Pass such things in as parameters, and give the test a stand-in:

```python
from datetime import date

def orders_url(get, day: date) -> list:
    return get(f"https://api.example.com/orders?day={day.isoformat()}")

calls = []
def fake_get(url):
    calls.append(url)
    return [{"id": 1}]

assert orders_url(fake_get, date(2026, 1, 5)) == [{"id": 1}]
print(calls)
```

```output
['https://api.example.com/orders?day=2026-01-05']
```

pytest's `monkeypatch` and `unittest.mock` can replace things from outside when you cannot change the code. But if you need five of them for one test, the function does too much.

```flow
{"title":"Which tests does a pipeline need?","nodes":[{"id":"unit","label":"Unit tests","col":0,"row":0,"detail":"Pure functions such as parse_amount. Many of them, each takes milliseconds. Run at every change."},{"id":"integ","label":"Integration tests","col":1,"row":0,"detail":"Real SQL against a small real database, of the same kind as in production. Fewer and slower."},{"id":"e2e","label":"End-to-end test","col":2,"row":0,"detail":"The whole job with a small sample file in a test environment. One or two are enough."},{"id":"data","label":"Data checks","col":3,"row":0,"detail":"Run in production on each load: unique keys, no missing ids, sensible counts. They test the data, not the code."}],"edges":[["unit","integ"],["integ","e2e"],["e2e","data","after release"]]}
```

Tests check your *code* with data you know. Data checks look at *data* you do not know yet. You need both. See [data quality](#/07-orchestration-quality/06-data-quality).

## Install and run

With `pyproject.toml` in place, anyone can start like this:

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -e ".[dev]"          # the project, its dependencies and pytest
python -m pytest
```

`-e` means *editable*: changes in your code count at once. `python -m build` (from the package `build`) creates a **wheel**, one `.whl` file that you can install on a server, or attach to a Spark or Databricks job.

**Versions.** In `pyproject.toml` you write wide limits (`requests>=2.31`). For the machine that runs the job, you also want the *exact* versions, including those of indirect dependencies. That is a **lock file**. You make one with tools such as `uv`, Poetry or `pip-tools`, and put it under version control. Then the job that worked yesterday installs the same thing tomorrow.

## In production

- **Run the tests automatically** on every pull request, and do not merge if they fail. See [CI/CD for data](#/07-orchestration-quality/08-cicd).
- **For each bug, first write a test that fails**, then fix it. The bug can never return unnoticed.
- **Use tools for style.** `ruff` finds mistakes and formats code, and `mypy` checks type hints. Both can be configured in `pyproject.toml`.
- **Test SQL too**, with small tables whose result you can calculate by hand. Remember that SQLite accepts things that PostgreSQL refuses, so use the real kind of database for integration tests, for example in [Docker](#/01-foundations/08-docker).
- **Do not chase 100 percent coverage.** Test the rules for money, keys, dates and empty input first.

> **Tip:** If something is hard to test, the design is usually the reason. Move the calculation into a function without side effects.

## Common mistakes

- **`ModuleNotFoundError: No module named 'orders_etl'`.** The package is not installed and `src` is not on the path. Run `pip install -e .`, or set `pythonpath`.
- **pytest finds no tests.** Files must be called `test_*.py` and functions `test_*`.
- **Tests pass alone and fail together.** They share something that changes, such as a file or a global list. Give each its own fixture.
- **A test fails only at midnight or on the first of the month.** It uses the real date. Pass the date in.
- **It works on my machine.** A dependency is missing in `pyproject.toml`, or versions are not locked. Try it in a fresh virtual environment.

## Practice

Create the project from this lesson first.

```exercise
{"task":"Write three tests for `chunks(items, size)`: a normal case, an empty list, and the check that joining the pieces gives the original list. Run them without pytest by calling them.","hint":"For the third, use a comprehension with two loops: `[x for piece in pieces for x in piece]`.","solution":"def chunks(items, size):\n    return [items[i:i + size] for i in range(0, len(items), size)]\n\ndef test_normal():\n    assert chunks([1, 2, 3], 2) == [[1, 2], [3]]\n\ndef test_empty():\n    assert chunks([], 2) == []\n\ndef test_nothing_is_lost():\n    items = list(range(17))\n    for size in (1, 4, 17, 50):\n        assert [x for piece in chunks(items, size) for x in piece] == items\n\nfor test in (test_normal, test_empty, test_nothing_is_lost):\n    test()\n    print(test.__name__, \"passed\")\n\n# Output:\n# test_normal passed\n# test_empty passed\n# test_nothing_is_lost passed","lang":"python"}
```

```exercise
{"task":"This function cannot be tested well: `def is_late(due): return due < date.today()`. Change it so that a test can choose the date, without breaking the callers.","hint":"Add a second parameter with the default `None`, and look at the clock only if it is None.","solution":"from datetime import date\n\ndef is_late(due, today=None):\n    today = today or date.today()\n    return due < today\n\nday = date(2026, 1, 10)\nassert is_late(date(2026, 1, 9), today=day)\nassert not is_late(date(2026, 1, 10), today=day)     # due today is not late\nprint(\"ok\")\n\n# Output:\n# ok","lang":"python"}
```

```exercise
{"task":"Add a `__main__.py` so that `python -m orders_etl 1,200.50` prints the parsed amount, and ends with exit code 2 and a message for bad input.","hint":"`argparse` reads the arguments. `parser.error(\"...\")` prints a message and ends with code 2.","solution":"# src/orders_etl/__main__.py\nimport argparse\n\nfrom orders_etl.clean import parse_amount\n\ndef main(argv=None):\n    parser = argparse.ArgumentParser(prog=\"orders_etl\")\n    parser.add_argument(\"amount\")\n    parser.add_argument(\"--decimal-mark\", default=\".\", choices=[\".\", \",\"])\n    args = parser.parse_args(argv)\n    try:\n        print(parse_amount(args.amount, args.decimal_mark))\n    except ValueError as error:\n        parser.error(str(error))\n    return 0\n\nif __name__ == \"__main__\":\n    raise SystemExit(main())\n\n# main(argv=None) lets a test call main([\"1,200.50\"]) without starting a process.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"Which function is easiest to test?","options":["One that takes values and returns a result","One that reads a file and writes to a database","One that prints its result"],"answer":0,"why":"No preparation is needed, and you compare the result with `assert`."},{"q":"What is a fixture?","options":["A test that always passes","A list of dependencies","A function that prepares something for a test and cleans up after it"],"answer":2,"why":"The test receives it through a parameter with the same name."},{"q":"What is a lock file for?","options":["It stops two people from editing at once","It records the exact version of every dependency","It protects passwords"],"answer":1,"why":"Wide limits in pyproject.toml allow updates. The lock file makes each installation the same."},{"q":"Which test proves that a retry is safe?","options":["Run the load twice and compare the table","Run the load with an empty file","Measure the running time"],"answer":0,"why":"The same result after two runs means that the load is idempotent."},{"q":"How do data checks differ from unit tests?","options":["They are the same","Data checks run only on the developer's laptop","Data checks examine real incoming data on each run"],"answer":2,"why":"Unit tests use known input to check the code. Good code can still receive bad data."}]
```

```cards
[{"q":"What does pytest look for by default?","a":"Files called `test_*.py` or `*_test.py`, and in them functions that start with `test_`."},{"q":"How do you test that an error is raised?","a":"`with pytest.raises(ValueError):`"},{"q":"What does `parametrize` do?","a":"Runs one test function with many sets of input."},{"q":"What is `pyproject.toml`?","a":"The file that describes a project: name, dependencies, build and tool settings."},{"q":"What does `pip install -e .` do?","a":"Installs the project so that changes in the source count at once."},{"q":"What is a wheel?","a":"A built package in one `.whl` file, ready to install."},{"q":"What do you do first when you find a bug?","a":"Write a test that fails because of it."}]
```

## Sources

- [pytest: get started](https://docs.pytest.org/en/stable/getting-started.html)
- [pytest: fixtures](https://docs.pytest.org/en/stable/how-to/fixtures.html)
- [pytest: parametrize](https://docs.pytest.org/en/stable/how-to/parametrize.html)
- [Python packaging guide: writing pyproject.toml](https://packaging.python.org/en/latest/guides/writing-pyproject-toml/)
- [Python packaging guide: src layout](https://packaging.python.org/en/latest/discussions/src-layout-vs-flat-layout/)
