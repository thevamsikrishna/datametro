---
title: Project: a star-schema warehouse
level: intermediate
minutes: 150
summary: Build a small sales warehouse with keys, history and checks, and load it so that a rerun is safe.
---

## The problem

A shop exports its order lines every day. Each line repeats the customer's city and the product's category. Two analysts report "sales by city" and get different totals. One used the city in the export. The other joined to today's customer list, and Asha has moved from Pune to Mumbai since.

Both queries run. Neither analyst is careless. The data simply does not say which city counts. In this project you build a small warehouse that decides such questions once, for everybody.

You need Python 3.10 or newer. SQLite plays the warehouse. The design carries over to Snowflake, BigQuery, Redshift or Fabric; the loading commands differ. It helps to have read [Star schema](#/04-modeling-warehousing/03-star-schema) and [Slowly changing dimensions](#/04-modeling-warehousing/04-slowly-changing-dimensions).

## Decide the grain first

The **grain** is what one row of the main table means. Ours: *one product line on one order*. An order with three products gives three rows, and the key is `order_id` plus `line_no`.

A **fact table** holds the events and their numbers. A **dimension** describes them: who, what, when. Around one fact table they look like a star.

| Table | One row is | Key | How it changes |
| --- | --- | --- | --- |
| `fact_sales` | one order line | `order_id`, `line_no` | upsert |
| `dim_product` | one product | `product_key` | overwrite (type 1) |
| `dim_customer` | one **version** of a customer | `customer_key` | keep history (type 2) |
| `dim_date` | one day | `date_key` | never |

The keys `product_key` and `customer_key` are **surrogate keys**: numbers made by the warehouse. A customer with two versions has one `customer_id` from the shop and two surrogate keys. That is how a sale can point to the Pune version of Asha.

```flow
{"title":"From export to star","nodes":[{"id":"stg","label":"stg_order_lines","col":0,"row":1,"detail":"The export for one day, exactly as it came. Emptied and refilled on every run. Checks run here first, so bad data never reaches the published tables."},{"id":"cust","label":"dim_customer","col":1,"row":0,"detail":"Type 2: one row per version, with `valid_from` and `valid_to`. When the city changes, the old row is closed and a new one is opened."},{"id":"prod","label":"dim_product","col":1,"row":1,"detail":"Type 1: a new name overwrites the old one. Row -1 means *unknown product*, so a sale is never lost because its product has not arrived yet."},{"id":"date","label":"dim_date","col":1,"row":2,"detail":"One row per calendar day with year, month and weekday name. Real ones also hold holidays and the fiscal calendar."},{"id":"fact","label":"fact_sales","col":2,"row":1,"detail":"One row per order line. It finds the customer version that was valid on the **order date**, not today's version."},{"id":"rep","label":"Reports","col":3,"row":1,"detail":"Join the fact to the dimensions by surrogate key and add up. Every analyst gets the same answer."}],"edges":[["stg","cust","new and changed"],["stg","prod","upsert"],["stg","date","add days"],["cust","fact","key valid that day"],["prod","fact","key"],["date","fact","key"],["fact","rep","SQL"]]}
```

## Step 1: the tables

Make a folder `warehouse` and save this as `schema.sql`:

```sql
-- file: schema.sql
CREATE TABLE IF NOT EXISTS stg_order_lines (
  order_id TEXT, line_no INTEGER, ordered_on TEXT,
  customer_id TEXT, customer_name TEXT, city TEXT,
  product_id TEXT, quantity INTEGER, unit_price_cents INTEGER
);
CREATE TABLE IF NOT EXISTS dim_date (
  date_key  INTEGER PRIMARY KEY,          -- 20261201
  full_date TEXT NOT NULL UNIQUE,
  year INTEGER NOT NULL, month INTEGER NOT NULL, weekday TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dim_product (
  product_key  INTEGER PRIMARY KEY,
  product_id   TEXT NOT NULL UNIQUE,
  product_name TEXT NOT NULL, category TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dim_customer (
  customer_key  INTEGER PRIMARY KEY,
  customer_id   TEXT NOT NULL,
  customer_name TEXT NOT NULL, city TEXT NOT NULL,
  valid_from TEXT NOT NULL,
  valid_to   TEXT NOT NULL,               -- first day the version is no longer valid
  UNIQUE (customer_id, valid_from)
);
CREATE TABLE IF NOT EXISTS fact_sales (
  order_id TEXT NOT NULL, line_no INTEGER NOT NULL,
  date_key     INTEGER NOT NULL REFERENCES dim_date (date_key),
  customer_key INTEGER NOT NULL REFERENCES dim_customer (customer_key),
  product_key  INTEGER NOT NULL REFERENCES dim_product (product_key),
  quantity         INTEGER NOT NULL CHECK (quantity > 0),
  unit_price_cents INTEGER NOT NULL CHECK (unit_price_cents >= 0),
  PRIMARY KEY (order_id, line_no)
);
INSERT OR IGNORE INTO dim_product VALUES (-1, 'UNKNOWN', 'Unknown product', 'Unknown');
```

## Step 2: the load

Save as `load.py`. A real pipeline reads files; here the two daily exports are in the code so you can see them.

```python
# file: load.py
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

PRODUCTS = [("P10", "Travel mug", "Kitchen"), ("P20", "Desk lamp", "Home")]
EXPORTS = {
    "2026-12-01": [
        ("S100", 1, "2026-12-01", "C7", "Asha", "Pune", "P10", 2, 1299),
        ("S100", 2, "2026-12-01", "C7", "Asha", "Pune", "P20", 1, 2500),
        ("S101", 1, "2026-12-01", "C8", "Noah", "Jaipur", "P20", 1, 2500),
    ],
    "2026-12-02": [
        ("S102", 1, "2026-12-02", "C7", "Asha", "Mumbai", "P10", 1, 1299),
        ("S103", 1, "2026-12-02", "C8", "Noah", "Jaipur", "P99", 1, 900),
    ],
}

STEPS = [
    # dimension: dates
    """INSERT OR IGNORE INTO dim_date
       SELECT DISTINCT CAST(replace(ordered_on, '-', '') AS INTEGER), ordered_on,
              CAST(substr(ordered_on, 1, 4) AS INTEGER), CAST(substr(ordered_on, 6, 2) AS INTEGER),
              substr('SunMonTueWedThuFriSat', 1 + 3 * strftime('%w', ordered_on), 3)
       FROM stg_order_lines""",
    # dimension: close the current customer version when something changed later
    """UPDATE dim_customer AS d SET valid_to = :day
       WHERE d.valid_to = '9999-12-31' AND d.valid_from < :day
         AND EXISTS (SELECT 1 FROM stg_order_lines s
                     WHERE s.customer_id = d.customer_id
                       AND (s.customer_name <> d.customer_name OR s.city <> d.city))""",
    # dimension: open a version for customers that have no current one
    """INSERT INTO dim_customer (customer_id, customer_name, city, valid_from, valid_to)
       SELECT DISTINCT s.customer_id, s.customer_name, s.city,
              CASE WHEN EXISTS (SELECT 1 FROM dim_customer o WHERE o.customer_id = s.customer_id)
                   THEN :day ELSE '1900-01-01' END,
              '9999-12-31'
       FROM stg_order_lines s
       WHERE NOT EXISTS (SELECT 1 FROM dim_customer d
                         WHERE d.customer_id = s.customer_id AND d.valid_to = '9999-12-31')""",
    # fact: look up the keys, then upsert
    """INSERT INTO fact_sales
       SELECT s.order_id, s.line_no, CAST(replace(s.ordered_on, '-', '') AS INTEGER),
              c.customer_key, COALESCE(p.product_key, -1), s.quantity, s.unit_price_cents
       FROM stg_order_lines s
       JOIN dim_customer c ON c.customer_id = s.customer_id
                          AND s.ordered_on >= c.valid_from AND s.ordered_on < c.valid_to
       LEFT JOIN dim_product p ON p.product_id = s.product_id
       WHERE true
       ON CONFLICT (order_id, line_no) DO UPDATE SET
         date_key = excluded.date_key, customer_key = excluded.customer_key,
         product_key = excluded.product_key, quantity = excluded.quantity,
         unit_price_cents = excluded.unit_price_cents""",
]

CHECKS = {   # every query must return 0
    "customers with overlapping versions": """SELECT COUNT(*) FROM dim_customer a JOIN dim_customer b
        ON a.customer_id = b.customer_id AND a.customer_key < b.customer_key
       AND a.valid_from < b.valid_to AND b.valid_from < a.valid_to""",
    "export lines missing from the fact": """SELECT COUNT(*) FROM stg_order_lines s LEFT JOIN fact_sales f
        USING (order_id, line_no) WHERE f.order_id IS NULL""",
    "difference in money, export against fact": """SELECT
        (SELECT SUM(quantity * unit_price_cents) FROM stg_order_lines)
      - (SELECT SUM(f.quantity * f.unit_price_cents) FROM fact_sales f
         JOIN stg_order_lines s USING (order_id, line_no))""",
}


def load(day, db="warehouse.db"):
    with closing(sqlite3.connect(db)) as con:
        con.executescript(Path("schema.sql").read_text(encoding="utf-8"))
        con.execute("PRAGMA foreign_keys = ON")     # off by default in SQLite
        with con:                                   # one transaction, checks included
            con.execute("DELETE FROM stg_order_lines")
            con.executemany("INSERT INTO stg_order_lines VALUES (?,?,?,?,?,?,?,?,?)", EXPORTS[day])
            con.executemany("""INSERT INTO dim_product (product_id, product_name, category)
                VALUES (?, ?, ?) ON CONFLICT (product_id) DO UPDATE SET
                product_name = excluded.product_name, category = excluded.category""", PRODUCTS)
            for step in STEPS:
                con.execute(step, {"day": day} if ":day" in step else {})
            for name, query in CHECKS.items():
                found = con.execute(query).fetchone()[0]
                if found != 0:
                    raise SystemExit(f"CHECK FAILED, nothing published: {name}: {found}")
        rows, cents = con.execute(
            "SELECT COUNT(*), SUM(quantity * unit_price_cents) FROM fact_sales").fetchone()
        versions = con.execute("SELECT COUNT(*) FROM dim_customer").fetchone()[0]
        print(f"{day}: fact rows={rows} revenue={cents / 100:.2f} customer versions={versions}")


if __name__ == "__main__":
    load(sys.argv[1])
```

Read the four statements in `STEPS` slowly. The order matters: dimensions first, because the fact needs their keys. The version check uses `>= valid_from` and `< valid_to`, so a day belongs to exactly one version. The `WHERE true` looks strange; SQLite needs it to tell `ON CONFLICT` apart from a join condition.

## Step 3: load twice, then load an old day again

```bash
python load.py 2026-12-01
python load.py 2026-12-02
python load.py 2026-12-02
python load.py 2026-12-01
```

```output
2026-12-01: fact rows=3 revenue=75.98 customer versions=2
2026-12-02: fact rows=5 revenue=97.97 customer versions=3
2026-12-02: fact rows=5 revenue=97.97 customer versions=3
2026-12-01: fact rows=5 revenue=97.97 customer versions=3
```

By hand: 2 x 12.99 + 25.00 + 25.00 = 75.98 on day one, and 12.99 + 9.00 more on day two. Reruns change nothing. Loading 1 December again does not close Asha's Mumbai version, because `valid_from < :day` protects a newer version from an older file.

## Step 4: ask questions

Save as `report.py`:

```python
# file: report.py
import sqlite3
from contextlib import closing

QUERIES = {
    "Customer versions": """
        SELECT customer_key, customer_id, city, valid_from, valid_to
        FROM dim_customer ORDER BY customer_id, valid_from""",
    "Revenue by city at the time of the order": """
        SELECT c.city, printf('%.2f', SUM(f.quantity * f.unit_price_cents) / 100.0)
        FROM fact_sales f JOIN dim_customer c USING (customer_key)
        GROUP BY c.city ORDER BY c.city""",
    "Revenue by category": """
        SELECT p.category, SUM(f.quantity),
               printf('%.2f', SUM(f.quantity * f.unit_price_cents) / 100.0)
        FROM fact_sales f JOIN dim_product p USING (product_key)
        GROUP BY p.category ORDER BY p.category""",
}

with closing(sqlite3.connect("warehouse.db")) as con:
    for title, query in QUERIES.items():
        print(f"-- {title}")
        for row in con.execute(query):
            print(*row, sep=" | ")
```

```bash
python report.py
```

```output
-- Customer versions
1 | C7 | Pune | 1900-01-01 | 2026-12-02
3 | C7 | Mumbai | 2026-12-02 | 9999-12-31
2 | C8 | Jaipur | 1900-01-01 | 9999-12-31
-- Revenue by city at the time of the order
Jaipur | 34.00
Mumbai | 12.99
Pune | 50.98
-- Revenue by category
Home | 2 | 50.00
Kitchen | 3 | 38.97
Unknown | 1 | 9.00
```

Asha's December 1 order stays in Pune and her December 2 order counts for Mumbai. The sale of product P99 is not lost. It waits under *Unknown* until the product arrives.

## In production

- **Split the steps.** Staging, dimensions, facts and checks become separate tasks or [dbt](#/04-modeling-warehousing/12-dbt) models, so you can rerun one of them.
- **Constraints may not protect you.** Snowflake (standard tables), BigQuery and Redshift accept primary and foreign keys but do not enforce them. There, the checks are the only protection.
- **Partition or cluster the fact by date.** Most reports ask for a period, and the engine can then skip the rest.
- **Watch the unknown member.** A few rows are normal. A growing share means that the product feed is late or broken.
- **History needs a rule per column.** Keep versions for what people report on, such as city. Do not open a new version because a phone number changed.
- **Leave out what you do not need.** This model has names and cities. An email address would bring access rules and no extra insight.

> **Interview:** Start your description with the grain, then the keys, then what a rerun does. Those three sentences show more than a list of tools.

## Common mistakes

- **Totals grow after a join.** Symptom: revenue is higher with the customer join than without. Cause: overlapping versions, so one sale matches two rows. Fix: join on the surrogate key and keep the overlap check.
- **Joining the fact to the current version only.** Symptom: last year's city report changes when somebody moves. Fix: choose the version by order date when you load the fact.
- **`order_id` alone as the key.** Symptom: orders with two products lose a line. Fix: the key must match the grain.
- **An inner join to products.** Symptom: some sales vanish without an error. Fix: left join with an unknown member.
- **Adding up `unit_price`.** Symptom: revenue is too low when people buy two. Fix: multiply by quantity first.

## Practice

```exercise
{"task":"Product P99 arrives a day late: a notebook in category Office. Write the script that adds it and moves its sales away from the unknown member. (Run it after the steps above.)","hint":"Add the tuple to `PRODUCTS` and load the affected day again. The upsert in the fact looks up the key once more.","solution":"import sqlite3\n\nimport load\n\nload.PRODUCTS.append((\"P99\", \"Notebook\", \"Office\"))\nload.load(\"2026-12-02\")\n\ncon = sqlite3.connect(\"warehouse.db\")\nprint(con.execute(\"\"\"SELECT p.product_name, p.category, COUNT(*) FROM fact_sales f\n                     JOIN dim_product p USING (product_key)\n                     WHERE f.order_id = 'S103' GROUP BY 1, 2\"\"\").fetchall())\ncon.close()\n# Output:\n# 2026-12-02: fact rows=5 revenue=97.97 customer versions=3\n# [('Notebook', 'Office', 1)]","lang":"python"}
```

```exercise
{"task":"Report revenue by month and by the city where the customer lives **now**. Compare it with the report above.","hint":"Join the fact to the old version, then join that `customer_id` to the row with `valid_to = '9999-12-31'`.","solution":"import sqlite3\n\nquery = \"\"\"\nSELECT d.year, d.month, cur.city,\n       printf('%.2f', SUM(f.quantity * f.unit_price_cents) / 100.0) AS revenue\nFROM fact_sales f\nJOIN dim_date d USING (date_key)\nJOIN dim_customer c USING (customer_key)\nJOIN dim_customer cur ON cur.customer_id = c.customer_id AND cur.valid_to = '9999-12-31'\nGROUP BY d.year, d.month, cur.city\nORDER BY 1, 2, 3\n\"\"\"\ncon = sqlite3.connect(\"warehouse.db\")\nfor row in con.execute(query):\n    print(*row, sep=\" | \")\ncon.close()\n# Pune disappears, because all of Asha's sales now count for Mumbai.\n# Both reports are right. They answer different questions, so say which one you show.\n# Output:\n# 2026 | 12 | Jaipur | 34.00\n# 2026 | 12 | Mumbai | 63.97","lang":"python"}
```

## Check yourself

```quiz
[{"q":"What is the grain of `fact_sales`?","options":["One order","One customer per day","One product line on one order"],"answer":2,"why":"An order with two products has two rows. That is why the key has two columns."},{"q":"Asha moves from Pune to Mumbai. What happens to her sales from last month?","options":["They keep pointing to the Pune version","They move to Mumbai","They are deleted and loaded again"],"answer":0,"why":"Each sale stores the surrogate key of the version that was valid on the order date."},{"q":"Why does the 1 December rerun not create a new version for Asha?","options":["SQLite blocks duplicates","The current version starts later than the file's date, so it is not closed","The city did not change in the file"],"answer":1,"why":"The file says Pune and the current row says Mumbai, so there is a difference. The condition `valid_from < :day` stops an old file from changing newer history."},{"q":"A sale arrives for a product that is not in `dim_product`. What does the load do?","options":["Uses the unknown member with key -1","Drops the sale","Fails the run"],"answer":0,"why":"The left join finds no key and COALESCE gives -1. The money stays in the total, and a later rerun repairs the key."},{"q":"Why run the checks inside the transaction?","options":["They run faster there","SQLite requires it","A failed check then rolls back everything, so readers never see bad data"],"answer":2,"why":"Publishing first and checking afterwards leaves a period in which reports are wrong."}]
```

```cards
[{"q":"Fact and dimension","a":"A fact row is an event with numbers. A dimension row describes who, what, when or where."},{"q":"Surrogate key","a":"A key made by the warehouse, independent of the source id. It lets one customer have several versions."},{"q":"Type 1 and type 2","a":"Type 1 overwrites. Type 2 keeps the old version and adds a new one."},{"q":"Half-open interval","a":"`valid_from <= day AND day < valid_to`. Each day belongs to one version."},{"q":"Unknown member","a":"A dimension row, often -1, that keeps facts whose description has not arrived."},{"q":"Reconciliation","a":"Comparing counts and sums with the source before you publish."},{"q":"Why load dimensions before facts?","a":"The fact needs their surrogate keys."}]
```

## Sources

- [Kimball Group: declaring the grain](https://www.kimballgroup.com/2003/03/declaring-the-grain/)
- [Kimball Group: dimensional modeling techniques](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/)
- [SQLite: foreign key support](https://www.sqlite.org/foreignkeys.html)
- [SQLite UPSERT and its parsing ambiguity](https://www.sqlite.org/lang_upsert.html)
- [Snowflake: constraints](https://docs.snowflake.com/en/sql-reference/constraints-overview)
