---
title: File formats: CSV, JSON, Avro, Parquet, ORC
level: beginner
minutes: 35
summary: Choose the right file format for a job and explain why Parquet is usually fast for analysis.
---

## The problem

The shop saves its orders as CSV files. There are three years of them, in cloud storage. An analyst asks for one number: the total of the `amount` column.

The query takes minutes and is billed for reading everything: names, addresses, notes and all. Then the total comes out wrong. A customer's note contained a comma, so in some rows the amount moved one column to the right.

Nothing is wrong with the query. The file format makes the computer read far more than it needs, and it does not protect the meaning of the data. Choosing a format is one of the cheapest ways to make a data platform faster and safer.

## Three questions to ask of any format

1. **Text or binary?** Text files can be opened and read by a person. Binary files are packed for machines and need a program to read them.
2. **Does it carry a schema?** A **schema** lists the columns and their types. Without one, every reader must guess whether `011001` is a number or a postcode.
3. **Row or column?** Are the values of one *record* stored together, or the values of one *column*?

| Format | Text or binary | Schema in the file | Layout | Good for |
| --- | --- | --- | --- | --- |
| CSV | Text | No | Row | Simple exchange, spreadsheets |
| JSON, JSON Lines | Text | Names only | Row | APIs, events, nested data |
| Avro | Binary | Yes | Row | Streaming, record-by-record writing |
| Parquet | Binary | Yes | Column | Analysis, data lakes |
| ORC | Binary | Yes | Column | Analysis, especially around Hive |

## CSV and JSON

**CSV** means comma-separated values. Almost every tool can read it, which is why it never goes away. Its weakness is that it has no types and no strict standard. The document that describes it, RFC 4180, is informational only. Values that contain commas, quotes or line breaks must be wrapped in double quotes, and careless programs forget.

**JSON** stores names with values, and it can hold lists and objects inside objects. It does distinguish text, numbers, true/false and null, but it has no date type. A big file containing one JSON list is awkward, because a simple reader needs the whole list at once. **JSON Lines** solves this with one complete JSON record per line, so a program can read a line at a time.

See the difference in what survives:

```python
import csv, io, json
text = 'order_id,pin_code,note\n1,011001,"left at gate, call first"\n2,,\n'
for row in csv.DictReader(io.StringIO(text)):
    print(row)
print(json.loads('{"order_id": 1, "pin_code": "011001", "note": null, "items": [{"sku": "A1", "qty": 2}]}'))
```

```output
{'order_id': '1', 'pin_code': '011001', 'note': 'left at gate, call first'}
{'order_id': '2', 'pin_code': '', 'note': ''}
{'order_id': 1, 'pin_code': '011001', 'note': None, 'items': [{'sku': 'A1', 'qty': 2}]}
```

In CSV everything came back as text, even the order ID. The empty note is an empty string, and we cannot tell whether it was blank or unknown. JSON kept the number, the `null` and the nested list.

## Rows or columns: the idea that matters most

Think of a table with four columns. On disk, everything must become one long line of bytes. There are two ways to do it:

```flow
{"title":"The same three orders, stored two ways","nodes":[{"id":"t","label":"Table: id, city, amount","col":0,"row":0,"detail":"Three orders: (1, Pune, 499), (2, Delhi, 1250), (3, Pune, 300)."},{"id":"r","label":"Row layout","col":1,"row":0,"detail":"`1,Pune,499 | 2,Delhi,1250 | 3,Pune,300`. Each order is in one place. Good for writing or fetching whole orders."},{"id":"c","label":"Column layout","col":1,"row":1,"detail":"`1,2,3 | Pune,Delhi,Pune | 499,1250,300`. Each column is in one place. Good for reading a few columns of many rows."},{"id":"q1","label":"Get order 2","col":2,"row":0,"detail":"The row layout reads one small area. The column layout must visit every column and rebuild the order."},{"id":"q2","label":"Sum of amount","col":2,"row":1,"detail":"The column layout reads only the amounts. The row layout must pass over the cities and IDs too."}],"edges":[["t","r","row by row"],["t","c","column by column"],["r","q1","suits"],["c","q2","suits"]]}
```

Analysis usually touches a few columns of very many rows. Columns win there for two reasons:

- **You skip what you do not need.** Reading only some columns is called **column pruning**.
- **Similar values compress better.** A column of cities repeats a few words. Compression is good at repetition.

We can measure this with nothing but Python. The script makes 100,000 orders and stores the same values by row and by column, then compresses them with gzip. This is not real Parquet, only a demonstration of the layout.

```python
import csv, gzip, io, json, random

random.seed(7)
cities = ["Pune", "Delhi", "Mumbai", "Chennai"]
rows = [{"order_id": 100000 + i, "city": random.choice(cities), "status": random.choice(["paid", "paid", "failed"]),
         "amount": random.randint(50, 5000)} for i in range(100_000)]

buf = io.StringIO()
w = csv.DictWriter(buf, rows[0].keys()); w.writeheader(); w.writerows(rows)
as_csv = buf.getvalue().encode()
as_jsonl = "\n".join(json.dumps(r) for r in rows).encode()
# The same values, but each column stored together
columns = {k: "\n".join(str(r[k]) for r in rows).encode() for k in rows[0]}

print(f"CSV            {len(as_csv):>10,} bytes, gzip {len(gzip.compress(as_csv)):>9,}")
print(f"JSON Lines     {len(as_jsonl):>10,} bytes, gzip {len(gzip.compress(as_jsonl)):>9,}")
zipped = {k: len(gzip.compress(v)) for k, v in columns.items()}
print(f"By column      {sum(map(len, columns.values())):>10,} bytes, gzip {sum(zipped.values()):>9,}")
print("each column, gzip:", zipped)
print(f"To sum amount: read {len(gzip.compress(as_csv)):,} bytes of CSV or {zipped['amount']:,} bytes of one column")
```

```output
CSV             2,496,139 bytes, gzip   555,575
JSON Lines      7,296,109 bytes, gzip   611,851
By column       2,396,106 bytes, gzip   472,806
each column, gzip: {'order_id': 210810, 'city': 41288, 'status': 19049, 'amount': 201659}
To sum amount: read 555,575 bytes of CSV or 201,659 bytes of one column
```

JSON Lines is about three times the size of CSV because it repeats every column name in every row. To add up the amounts, the column layout reads well under half of the bytes. This table has four columns. With 100 columns the gap would be far larger. Exact byte counts may differ slightly on your machine.

## Inside a Parquet file

**Parquet** is the common choice for analytical files, and [Delta, Iceberg and Hudi](#/04-modeling-warehousing/08-table-formats) usually sit on top of it. It does not store a whole column in one piece. It first cuts the table into **row groups**, then stores columns inside each group.

```steps
{"title":"How a reader finds the April total in a Parquet file","steps":[{"title":"Read the footer","text":"The end of the file holds the **metadata**: the schema, where each piece starts, and often the smallest and largest value of each column in each row group."},{"title":"Skip row groups","text":"The query wants `order_date` in April. If a group's dates run from 1 January to 28 February, it cannot contain April. Skip it without reading it.","code":"group 1: 2026-01-01 .. 2026-02-28   skip\ngroup 2: 2026-03-01 .. 2026-04-15   read\ngroup 3: 2026-04-16 .. 2026-06-02   read"},{"title":"Read only the needed columns","text":"In the groups that remain, read the pieces for `order_date` and `amount`. Ignore the other columns."},{"title":"Decompress and calculate","text":"Unpack the values, apply the exact filter and add them up."}]}
```

Pushing the filter down to the file reader is called **predicate pushdown**. It works best when the data is sorted, or roughly sorted, by the column you filter on. If April orders are scattered through every group, nothing can be skipped.

**ORC** follows the same idea with different names: its large blocks are called *stripes*, and it stores statistics for the file, for each stripe and, by default, for every 10,000 rows. It grew up with Hive and is still common on Hadoop systems. In a new project, choose whichever your main engine supports best; that is often Parquet.

## Where Avro fits

**Avro** is a compact row format. A producer that writes one event at a time does not want to wait for a full row group, so a row layout suits it.

Avro's other strength is **schema evolution**: changing the columns without breaking readers. An Avro file carries the schema it was written with. A reader brings its own schema, and Avro matches the two by field name. Suppose you add a `coupon` field with a default value of empty. A new reader opening an old file fills in the default. This is why Avro is popular with Kafka; see [Schema Registry and Kafka Connect](#/06-streaming/06-schema-registry-connect).

## In production

A common pattern is: keep the raw data in the format in which it arrived (often JSON or CSV), then convert it to Parquet for everything after that.

- **Avoid many tiny files.** Each file must be opened and its footer read. A thousand 1 MB files are usually slower than a few large ones. Files of very roughly 100 MB to 1 GB are a common target, but check your engine's advice.
- **Choose compression on purpose.** *Snappy* is quick and compresses moderately. *Zstandard* and *gzip* usually make smaller files for more computing work.
- **Know what can be split.** A large gzip-compressed CSV cannot be read from the middle, so one worker must read all of it. Parquet compresses pieces inside the file, so many workers can share it.
- **You do not edit Parquet in place.** To change a row you write a new file. Table formats such as Delta and Iceberg manage this for you.

> **Interview:** "Why is Parquet faster than CSV?" Give three reasons: it reads only the needed columns, it skips row groups using min and max values, and similar values compress well. Then add when it is *not* better: writing or fetching single rows.

## Common mistakes

- **Splitting CSV lines on commas by hand.** Symptom: columns shift in some rows. Fix: use a real CSV reader.
- **Letting a tool guess types.** Symptom: postcode `011001` becomes `11001`. Fix: define the schema yourself.
- **Writing a file per event.** Symptom: storage holds millions of files and queries crawl. Fix: batch the writes and compact small files regularly.
- **Running `SELECT *` on Parquet.** Symptom: queries are as slow as before the conversion. Fix: name only the columns you need.
- **Using Parquet for small configuration files.** Symptom: nobody can open or review them. Fix: use JSON or YAML, which people can read.

## Practice

```exercise
{"task":"Pick a format for each and give one reason: (a) a partner's finance team sends 200 rows a month and uses spreadsheets, (b) an app sends order events into Kafka and fields are added often, (c) five years of orders queried by analysts, (d) replies from a web API that you want to keep untouched.","hint":"Ask who writes it, who reads it, and whether they read whole records or a few columns.","solution":"(a) CSV: everyone can open it and it is small. Check it carefully on arrival.\n(b) Avro: compact, written record by record, and built for changing schemas.\n(c) Parquet (or ORC): analysts read a few columns of many rows.\n(d) JSON or JSON Lines, exactly as received. Convert to Parquet in the next step.","lang":"text"}
```

```exercise
{"task":"Change the size script so that the rows are sorted by `city` before the columns are built. Predict what happens to the compressed size of the `city` column, then run it.","hint":"Add `rows.sort(key=lambda r: r[\"city\"])` before `columns = ...`. What does the column look like when equal values are neighbours?","solution":"rows.sort(key=lambda r: r[\"city\"])\n\n# The city column becomes four long runs of the same word,\n# so its compressed size falls to a tiny fraction of the original.\n# order_id gets larger, because the IDs are no longer in sequence.\n# Lesson: sort by the columns people filter on, and measure the effect.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"A query sums one column of a 100-column table. Why does Parquet help?","options":["It stores numbers as text","It can read just that column","It keeps all the data in memory"],"answer":1,"why":"Each column is stored separately inside a row group, so the other 99 can be skipped. Parquet is a file format and does not keep data in memory."},{"q":"Which format best suits writing events one by one, with a schema that changes?","options":["Avro","CSV","ORC","Parquet"],"answer":0,"why":"Avro is row-based and has rules for matching old and new schemas. Parquet and ORC are designed to write large groups of rows."},{"q":"What lets a reader skip whole Parquet row groups?","options":["The file name","The file's age","Minimum and maximum values in the metadata"],"answer":2,"why":"If the wanted value lies outside a group's range, the group cannot contain it. This works best when the data is sorted by that column."},{"q":"Why is a folder of 100,000 tiny files slow to query?","options":["Small files cannot be compressed","Opening each file and reading its metadata adds up","Cloud storage has a limit of 1,000 files"],"answer":1,"why":"The fixed cost of each file dominates the useful work. Small files can be compressed, just less effectively."},{"q":"What is lost when a table is saved as plain CSV?","options":["The rows","The column names","The order of the columns","The data types"],"answer":3,"why":"CSV stores only text, so the reader must guess or be told the types. A header row can keep the names."}]
```

```cards
[{"q":"What is a schema?","a":"The list of columns and their data types."},{"q":"Row format versus column format?","a":"Row formats keep each record together. Column formats keep each column's values together."},{"q":"Name two column formats and one binary row format.","a":"Parquet and ORC are column formats. Avro is a binary row format."},{"q":"What is column pruning?","a":"Reading only the columns that a query needs."},{"q":"What is predicate pushdown?","a":"Applying a filter while reading the file, so blocks that cannot match are skipped."},{"q":"What is a Parquet row group?","a":"A horizontal slice of the table. Inside it, each column is stored separately."},{"q":"What is JSON Lines?","a":"A text file with one complete JSON record on each line."},{"q":"What is schema evolution?","a":"Changing a schema over time without breaking existing readers or data."}]
```

## Sources

- [Apache Parquet: File format](https://parquet.apache.org/docs/file-format/)
- [Apache Avro: Specification](https://avro.apache.org/docs/1.12.0/specification/)
- [Apache ORC: Specification v1](https://orc.apache.org/specification/ORCv1/)
- [RFC 4180: Common format for CSV files](https://www.rfc-editor.org/rfc/rfc4180.html)
- [JSON Lines](https://jsonlines.org/)
