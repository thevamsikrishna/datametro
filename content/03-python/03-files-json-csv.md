---
title: Files, JSON and CSV
level: beginner
minutes: 40
summary: Read and write text, CSV, JSON and JSON Lines files safely, including big files, odd characters and half-written output.
---

## The problem

A supplier drops a CSV file into a folder every night. You wrote `line.split(",")` and it worked for a week. Then a customer called `"Rao, Asha"` appeared, and all her columns moved one place to the right. Next, a name with an accent turned into `MÃ¼ller`. And one night your job read the file while the supplier was still writing it, and loaded half the rows.

Files look simple. Most of the trouble in small pipelines still starts with them. This lesson shows the habits that prevent it.

## Paths and opening files

`pathlib` is the standard way to work with file paths. `/` joins the parts correctly on every system.

```python
from pathlib import Path

folder = Path("data")
folder.mkdir(exist_ok=True)
path = folder / "notes.txt"

path.write_text("first line\nsecond line\n", encoding="utf-8")

with path.open(encoding="utf-8") as f:
    for line in f:
        print(repr(line.rstrip("\n")))

print(path.name, path.suffix, path.exists(), path.stat().st_size > 0)
print([p.name for p in sorted(folder.glob("*.txt"))])
```

```output
'first line'
'second line'
notes.txt .txt True True
['notes.txt']
```

Two habits to learn at once:

- **Use `with`.** It closes the file for you, even if an error happens. A file you do not close may lose its last lines.
- **Always say `encoding="utf-8"`.** A computer stores text as numbers, and the **encoding** is the table that maps them to letters. Older Python versions on Windows used a local table by default, so the same script gave different results on two machines.

The second argument of `open` is the mode: `"r"` to read (the default), `"w"` to write, `"a"` to add at the end, `"rb"` and `"wb"` for raw bytes. `"w"` **empties an existing file at once**.

## CSV: use the csv module

CSV means comma-separated values. It has no types and only loose rules. Values with commas, quotes or line breaks are put in quotes. The `csv` module knows this.

```python
import csv

rows = [
    {"order_id": 101, "customer": "Rao, Asha", "amount": "1200", "note": 'said "fast please"'},
    {"order_id": 102, "customer": "Müller", "amount": "", "note": "two\nlines"},
    {"order_id": 103, "customer": "Meera", "amount": "980", "note": ""},
]
with open("orders.csv", "w", encoding="utf-8", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=["order_id", "customer", "amount", "note"])
    writer.writeheader()
    writer.writerows(rows)

print(open("orders.csv", encoding="utf-8").read())
```

```output
order_id,customer,amount,note
101,"Rao, Asha",1200,"said ""fast please"""
102,Müller,,"two
lines"
103,Meera,980,
```

Order 102 covers two lines of the file but is one record. A program that reads line by line would break here. `newline=""` is needed so that `csv` controls the line endings itself; without it you get empty lines between rows on Windows.

`DictReader` gives one dictionary per record, with the header as keys:

```python
import csv

with open("orders.csv", encoding="utf-8", newline="") as f:
    for row in csv.DictReader(f):
        amount = int(row["amount"]) if row["amount"] else None
        print(row["order_id"], row["customer"], amount, type(row["order_id"]).__name__)
```

```output
101 Rao, Asha 1200 str
102 Müller None str
103 Meera 980 str
```

Everything is text, including the id. An empty field is `""`, not `None`. You convert, and you decide what empty means.

If a file starts with strange characters such as `ï»¿` before the first column name, it has a **BOM**, a hidden marker that Excel adds. Open it with `encoding="utf-8-sig"`.

## JSON: data with structure

JSON can hold lists inside records and records inside records. It is the usual language of web services.

```python
import json
from datetime import date

order = {"id": 101, "paid": True, "coupon": None,
         "items": [{"sku": "KB-1", "qty": 2}, {"sku": "MS-1", "qty": 1}]}

text = json.dumps(order)
print(text)
back = json.loads(text)
print(back["items"][0]["sku"], back == order)

print(json.dumps({"day": date(2026, 1, 5), "city": "Köln"}, default=str, ensure_ascii=False))
```

```output
{"id": 101, "paid": true, "coupon": null, "items": [{"sku": "KB-1", "qty": 2}, {"sku": "MS-1", "qty": 1}]}
KB-1 True
{"day": "2026-01-05", "city": "Köln"}
```

- `dumps` and `loads` work with text; `dump` and `load` work with a file. The `s` stands for string.
- `True` becomes `true`, and `None` becomes `null`.
- JSON has no date type. `default=str` turns dates into ISO text.
- `ensure_ascii=False` keeps letters such as ö readable.

To put nested JSON into a table, you **flatten** it: one row per item, with the order id repeated.

```python
order = {"id": 101, "items": [{"sku": "KB-1", "qty": 2}, {"sku": "MS-1", "qty": 1}]}
rows = [{"order_id": order["id"], "line": n, **item}
        for n, item in enumerate(order["items"], start=1)]
for row in rows:
    print(row)
```

```output
{'order_id': 101, 'line': 1, 'sku': 'KB-1', 'qty': 2}
{'order_id': 101, 'line': 2, 'sku': 'MS-1', 'qty': 1}
```

## JSON Lines: JSON for data pipelines

One big JSON list must normally be read completely before you can use the first record. **JSON Lines** (`.jsonl` or `.ndjson`) puts one JSON object on each line. You can read it piece by piece, add to the end, and split it between workers. A broken line costs you one record and not the file.

```python
import json

events = [{"id": 1, "type": "view"}, {"id": 2, "type": "buy"}]
with open("events.jsonl", "w", encoding="utf-8") as f:
    for e in events:
        f.write(json.dumps(e) + "\n")
    f.write('{"id": 3, "type": \n')           # a broken line

good, bad = [], []
with open("events.jsonl", encoding="utf-8") as f:
    for number, line in enumerate(f, start=1):
        try:
            good.append(json.loads(line))
        except json.JSONDecodeError as e:
            bad.append((number, line.strip(), e.msg))

print("good:", good)
print("bad: ", bad)
```

```output
good: [{'id': 1, 'type': 'view'}, {'id': 2, 'type': 'buy'}]
bad:  [(3, '{"id": 3, "type":', 'Expecting value')]
```

BigQuery, Snowflake, Spark and most log tools can load this format directly.

## Write so that nobody sees half a file

If your job stops in the middle of writing, the next job finds a file that looks complete but is not. The cure: write to a temporary name in the same folder, then rename. The rename happens in one step.

```steps
{"title":"Atomic write","steps":[{"title":"Write to a temporary name","text":"report.csv.tmp grows while you write. Readers look for report.csv and still see the old one, or nothing."},{"title":"Close the file","text":"Leaving the `with` block sends the last lines to the operating system."},{"title":"Check","text":"Is the number of rows what you expect? If not, delete the temporary file and stop."},{"title":"Rename","text":"`os.replace` puts the new file in place of the old one in one step. Readers see either the old or the new file, never a mixture."}]}
```

```python
import csv
import os
from pathlib import Path

def write_csv(path: Path, rows: list[dict]) -> int:
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, path)
    return len(rows)

print(write_csv(Path("report.csv"), [{"city": "Pune", "total": 2180}]))
print(Path("report.csv").read_text(encoding="utf-8"))
```

```output
1
city,total
Pune,2180
```

## In production

- **Files usually live in object storage**, such as S3, ADLS or Cloud Storage. The ideas stay the same. You download, or open the object as a stream with the provider's library. An object there appears only when the upload is complete, so the temporary name is often not needed for a single file.
- **Do not guess when an incoming file is ready.** Agree on a rule with the sender: a rename at the end, or an extra marker file such as `_SUCCESS` or a manifest with the row count.
- **Keep the original.** Copy the raw file to a dated folder before you change anything. You will need it when somebody asks "what did they really send?".
- **Large files: read as a stream.** `for line in f` holds one line at a time. `f.read()` loads everything into memory.
- **Compressed files** need no unpacking: `gzip.open(path, "rt", encoding="utf-8")` works like `open`.
- **For analytics prefer Parquet.** It keeps types, is smaller, and lets engines read only some columns. See [file formats](#/01-foundations/06-file-formats).

## Common mistakes

- **Columns are shifted in some rows.** You split by comma. Use the `csv` module.
- **`UnicodeDecodeError`, or letters like `Ã¼`.** The wrong encoding. Ask the sender; `cp1252` is common for old Windows exports. Do not hide it with `errors="ignore"`, which deletes characters.
- **`KeyError` for the first column although it is there.** The file has a BOM. Use `utf-8-sig`.
- **Empty lines between rows on Windows.** `newline=""` is missing.
- **Leading zeros are gone: `00123` became 123.** The value was converted to a number, or opened and saved in Excel. Keep ids as text.
- **`TypeError: Object of type date is not JSON serializable`.** Use `default=str`, or convert the value first.

## Practice

The solutions use the files made above, so run `make_orders.py` first.

```exercise
{"task":"Read `orders.csv` and write the valid orders to `valid.csv` and those without an amount to `rejected.csv` with an extra column `reason`. Print both counts.","hint":"Collect two lists. For the rejected ones use `{**row, \"reason\": \"missing amount\"}`.","solution":"import csv\n\nwith open(\"orders.csv\", encoding=\"utf-8\", newline=\"\") as f:\n    rows = list(csv.DictReader(f))\n\nvalid = [r for r in rows if r[\"amount\"]]\nrejected = [{**r, \"reason\": \"missing amount\"} for r in rows if not r[\"amount\"]]\n\nfor name, data in ((\"valid.csv\", valid), (\"rejected.csv\", rejected)):\n    if not data:\n        continue\n    with open(name, \"w\", encoding=\"utf-8\", newline=\"\") as f:\n        writer = csv.DictWriter(f, fieldnames=list(data[0]))\n        writer.writeheader()\n        writer.writerows(data)\n\nassert len(valid) + len(rejected) == len(rows)\nprint(\"valid\", len(valid), \"rejected\", len(rejected))\n\n# Output:\n# valid 2 rejected 1","lang":"python"}
```

```exercise
{"task":"Convert `orders.csv` to a compressed JSON Lines file `orders.jsonl.gz`, then read it back and print the customers.","hint":"`gzip.open(name, \"wt\", encoding=\"utf-8\")` opens a compressed file for writing text.","solution":"import csv\nimport gzip\nimport json\n\nwith open(\"orders.csv\", encoding=\"utf-8\", newline=\"\") as src, \\\n     gzip.open(\"orders.jsonl.gz\", \"wt\", encoding=\"utf-8\") as dst:\n    for row in csv.DictReader(src):\n        dst.write(json.dumps(row, ensure_ascii=False) + \"\\n\")\n\nwith gzip.open(\"orders.jsonl.gz\", \"rt\", encoding=\"utf-8\") as f:\n    print([json.loads(line)[\"customer\"] for line in f])\n\n# Output:\n# ['Rao, Asha', 'Müller', 'Meera']","lang":"python"}
```

```exercise
{"task":"Flatten this customer into one level with keys joined by an underscore: `{\"id\": 1, \"address\": {\"city\": \"Pune\", \"geo\": {\"lat\": 18.5}}}`.","hint":"Write a function that calls itself when a value is a dictionary, and passes on the key so far.","solution":"def flatten(record, prefix=\"\"):\n    flat = {}\n    for key, value in record.items():\n        name = f\"{prefix}{key}\"\n        if isinstance(value, dict):\n            flat.update(flatten(value, name + \"_\"))\n        else:\n            flat[name] = value\n    return flat\n\nprint(flatten({\"id\": 1, \"address\": {\"city\": \"Pune\", \"geo\": {\"lat\": 18.5}}}))\n\n# Output:\n# {'id': 1, 'address_city': 'Pune', 'address_geo_lat': 18.5}","lang":"python"}
```

## Check yourself

```quiz
[{"q":"Why not read CSV with `line.split(\",\")`?","options":["It is slower","Quoted values may contain commas and line breaks","It cannot read numbers"],"answer":1,"why":"The csv module follows the quoting rules. Speed is not the reason, and both give you text."},{"q":"What does `open(\"a.txt\", \"w\")` do to an existing file?","options":["Empties it at once","Adds to the end","Fails"],"answer":0,"why":"Mode `\"a\"` adds to the end, and mode `\"x\"` fails if the file exists."},{"q":"Which format can be read one record at a time and extended easily?","options":["One large JSON list","An indented JSON file","JSON Lines"],"answer":2,"why":"Each line stands alone. A JSON list needs its closing bracket, so it is not complete until the end."},{"q":"Why write to a temporary name and rename?","options":["It saves disk space","Readers never see a half-written file","It makes writing faster"],"answer":1,"why":"For a moment it even needs more space. The point is that the change happens in one step."},{"q":"`DictReader` returns `row[\"amount\"]` as what type?","options":["Always `str`","`int` if it looks like a number","`float`"],"answer":0,"why":"CSV has no types. You convert, and you handle empty text."}]
```

```cards
[{"q":"Why use `with open(...)`?","a":"It closes the file even if an error happens."},{"q":"What is an encoding?","a":"The table that maps characters to bytes. Always name it, normally utf-8."},{"q":"What is a BOM and how do you handle it?","a":"A hidden marker at the start of some files. Read with `utf-8-sig`."},{"q":"json.load or json.loads?","a":"`load` reads from a file, `loads` from a string."},{"q":"What is JSON Lines?","a":"One complete JSON object per line."},{"q":"What is an atomic write?","a":"Write to a temporary file, then rename it, so others see only the old or the complete new file."},{"q":"How do you read a gzip text file?","a":"`gzip.open(path, \"rt\", encoding=\"utf-8\")`."}]
```

## Sources

- [Python: csv module](https://docs.python.org/3/library/csv.html)
- [Python: json module](https://docs.python.org/3/library/json.html)
- [Python: pathlib](https://docs.python.org/3/library/pathlib.html)
- [Python: os.replace](https://docs.python.org/3/library/os.html)
- [JSON Lines](https://jsonlines.org/)
- [RFC 4180: CSV format](https://www.rfc-editor.org/rfc/rfc4180)
