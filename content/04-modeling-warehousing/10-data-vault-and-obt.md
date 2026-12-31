---
title: Data Vault and one big table
level: advanced
minutes: 40
summary: Recognise hubs, links and satellites, build a small Data Vault, and decide when a vault, a star schema or one wide table is the right shape.
---

## The problem

Kettle Lane buys two competitors. Now there are three customer systems. They disagree about what a customer is, they change their columns often, and the auditor wants to know exactly what each system said on any given day.

The team's star schema struggles. Each new source means reworking `dim_customer`. Each reload risks changing history. Every change needs a week of testing.

Meanwhile, the marketing analyst has the opposite complaint. She does not want to join five tables at all. She wants one wide table she can filter in a dashboard.

These are two different needs: **taking data in safely** from many changing sources, and **giving data out simply**. Data Vault is a design for the first. One big table is a design for the second.

## Data Vault in plain words

**Data Vault** is a modelling method created by Dan Linstedt. It splits everything into three kinds of table, according to how often things change:

- A **hub** holds business keys and nothing else: the list of customer numbers that exist. It almost never changes.
- A **link** records that things are related: this order belongs to this customer.
- A **satellite** holds the descriptions and their history: name, city, status. A new row is added whenever something changes.

```flow
{
 "title": "A small vault for orders",
 "nodes": [
  {
   "id": "hc",
   "label": "Hub: customer",
   "col": 0,
   "row": 1,
   "detail": "One row per customer number ever seen, with when and from which system it first came. No names here."
  },
  {
   "id": "lo",
   "label": "Link: customer-order",
   "col": 1,
   "row": 1,
   "detail": "One row per relationship. If an order moves to another customer, a new row is added."
  },
  {
   "id": "ho",
   "label": "Hub: order",
   "col": 2,
   "row": 1,
   "detail": "One row per order number."
  },
  {
   "id": "sc1",
   "label": "Sat: customer, shop",
   "col": 0,
   "row": 0,
   "detail": "Name and city as the web shop knows them. One row per change."
  },
  {
   "id": "sc2",
   "label": "Sat: customer, CRM",
   "col": 0,
   "row": 2,
   "detail": "Segment and owner as the CRM knows them. A separate table, so the sources never overwrite each other."
  },
  {
   "id": "so",
   "label": "Sat: order details",
   "col": 2,
   "row": 0,
   "detail": "Status and amount, one row per change."
  }
 ],
 "edges": [
  [
   "hc",
   "lo"
  ],
  [
   "ho",
   "lo"
  ],
  [
   "sc1",
   "hc",
   "describes"
  ],
  [
   "sc2",
   "hc",
   "describes"
  ],
  [
   "so",
   "ho",
   "describes"
  ]
 ]
}
```

Three rules make it work:

1. **Insert only.** Rows are never updated. History comes for free, and a rerun does no harm.
2. **Every row carries `load_date` and `record_source`.** You can always say when you learned something and from whom.
3. **Keys are hashes of the business key.** Any job can compute `hash('C-7')` by itself. Hubs, links and satellites can therefore load in parallel, without looking up a surrogate key first.

A new source system means new satellites, and perhaps new links. Existing tables stay as they are. That is the main selling point.

## Worked example

This Python script builds a small vault in SQLite. SQLite has no hash function of its own, so we add one.

```python
import sqlite3, hashlib

def hk(*parts):                       # clean the parts, then join with a separator
    text = "||".join("^^" if p is None else str(p).strip().upper() for p in parts)
    return hashlib.sha256(text.encode()).hexdigest()[:8]      # cut short for reading only

db = sqlite3.connect(":memory:")
db.create_function("hk", -1, hk, deterministic=True)
db.executescript("""
CREATE TABLE hub_customer (customer_hk TEXT PRIMARY KEY, customer_no TEXT, load_date TEXT, record_source TEXT);
CREATE TABLE hub_order    (order_hk TEXT PRIMARY KEY, order_no TEXT, load_date TEXT, record_source TEXT);
CREATE TABLE link_customer_order (link_hk TEXT PRIMARY KEY, customer_hk TEXT, order_hk TEXT, load_date TEXT, record_source TEXT);
CREATE TABLE sat_customer_shop (customer_hk TEXT, load_date TEXT, hash_diff TEXT, name TEXT, city TEXT, record_source TEXT,
                                PRIMARY KEY (customer_hk, load_date));
CREATE TABLE stg (order_no TEXT, customer_no TEXT, name TEXT, city TEXT);
""")

def load(day, rows):
    db.execute("DELETE FROM stg")
    db.executemany("INSERT INTO stg VALUES (?,?,?,?)", rows)
    before = db.total_changes
    p = {"d": day, "s": "shop"}
    db.execute("INSERT OR IGNORE INTO hub_customer SELECT DISTINCT hk(customer_no), customer_no, :d, :s FROM stg", p)
    db.execute("INSERT OR IGNORE INTO hub_order SELECT DISTINCT hk(order_no), order_no, :d, :s FROM stg", p)
    db.execute("""INSERT OR IGNORE INTO link_customer_order
                  SELECT DISTINCT hk(customer_no, order_no), hk(customer_no), hk(order_no), :d, :s FROM stg""", p)
    # Satellite: add a row only when the description differs from the latest one
    db.execute("""INSERT INTO sat_customer_shop
        SELECT DISTINCT hk(s.customer_no), :d, hk(s.name, s.city), s.name, s.city, :s FROM stg s
        WHERE hk(s.name, s.city) IS NOT (
            SELECT hash_diff FROM sat_customer_shop x WHERE x.customer_hk = hk(s.customer_no)
            ORDER BY load_date DESC LIMIT 1)""", p)
    print(day, "rows inserted:", db.total_changes - before)

load("2026-03-01", [("O-1", "C-7", "Asha", "Pune"), ("O-2", "C-8", "Ben", "Leeds")])
load("2026-03-02", [("O-3", "C-7", "Asha", "Delhi"), ("O-2", "C-8", "Ben", "Leeds")])
load("2026-03-02", [("O-3", "C-7", "Asha", "Delhi"), ("O-2", "C-8", "Ben", "Leeds")])   # rerun

print()
for r in db.execute("SELECT customer_hk, load_date, name, city FROM sat_customer_shop ORDER BY name, load_date"):
    print(r)
```

```output
2026-03-01 rows inserted: 8
2026-03-02 rows inserted: 3
2026-03-02 rows inserted: 0

('eb526777', '2026-03-01', 'Asha', 'Pune')
('eb526777', '2026-03-02', 'Asha', 'Delhi')
('ea00f5d1', '2026-03-01', 'Ben', 'Leeds')
```

On the second day only what is new goes in: one order, one link and one satellite row for Asha's move. The rerun adds nothing. `hash_diff` is a hash of the descriptive columns. It makes "did anything change?" a single comparison.

Now ask a simple question: orders per city, with today's city.

```python
q = """
WITH latest AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_hk ORDER BY load_date DESC) AS rn FROM sat_customer_shop)
SELECT s.city, COUNT(*) AS orders
FROM link_customer_order l
JOIN hub_order o    ON o.order_hk = l.order_hk
JOIN hub_customer c ON c.customer_hk = l.customer_hk
JOIN latest s       ON s.customer_hk = c.customer_hk AND s.rn = 1
GROUP BY s.city ORDER BY s.city"""
for r in db.execute(q):
    print(r)
```

```output
('Delhi', 2)
('Leeds', 1)
```

Four tables and a window function for a small count. That is the price. **Nobody should query a vault directly.** You build star schemas or wide tables on top of it.

The method has names for the parts. The **raw vault** holds data exactly as the sources gave it. The **business vault** adds derived rules. **Point-in-time tables** store ready-made lookups to the right satellite rows, so that the joins get faster.

## One big table

**One big table** (OBT) goes the other way. Join the facts and all useful descriptions into one wide table, at the grain of the fact.

```sql
CREATE TABLE fact_sales (order_id INTEGER, customer_key INTEGER, product_key INTEGER, order_date TEXT, amount INTEGER);
CREATE TABLE dim_customer (customer_key INTEGER, name TEXT, city TEXT);
CREATE TABLE dim_product (product_key INTEGER, product TEXT, category TEXT);
INSERT INTO fact_sales VALUES (1,1,1,'2026-01-14',60),(2,2,2,'2026-01-20',45),(3,1,2,'2026-02-02',45);
INSERT INTO dim_customer VALUES (1,'Asha','Delhi'),(2,'Ben','Leeds'),(3,'Chen','Oslo');
INSERT INTO dim_product VALUES (1,'Kettle','Drinks'),(2,'Pan','Cooking');

CREATE TABLE obt_sales AS
SELECT f.order_id, f.order_date, f.amount, c.name AS customer, c.city, p.product, p.category
FROM fact_sales f
JOIN dim_customer c ON c.customer_key = f.customer_key
JOIN dim_product p  ON p.product_key = f.product_key;

SELECT city, category, SUM(amount) AS sales FROM obt_sales GROUP BY city, category ORDER BY city, category;

-- What the wide table cannot tell you
SELECT COUNT(DISTINCT customer) AS customers_in_obt, (SELECT COUNT(*) FROM dim_customer) AS customers_in_dim
FROM obt_sales;
```

```output
city  | category | sales
------+----------+------
Delhi | Cooking  | 45
Delhi | Drinks   | 60
Leeds | Cooking  | 45

customers_in_obt | customers_in_dim
-----------------+-----------------
2                | 3
```

The query has no joins, and anyone can write it. Column stores read only the columns named, so a table with 200 columns is not slow in itself, and repeated text compresses well.

Look at the last result. Chen has never ordered, so Chen is not in the wide table. An OBT only knows about things that happened. Two more costs: when a customer's city changes, you must update every one of their rows, and data at another grain (shipping per order, returns) does not fit without the [fan-out problem](#/04-modeling-warehousing/03-star-schema).

## Choosing a shape

| | Star schema | Data Vault | One big table |
|---|---|---|---|
| Made for | Reporting and shared definitions | Taking in many changing sources, audit | One team's dashboards, exploration |
| Tables | Some | Many | One per subject |
| Ease of querying | Good | Poor | Easiest |
| Adding a source | Rework dimensions | Add satellites | Rebuild |
| History | You design it (SCD2) | Built in | Frozen at build time |
| Skill needed | Medium | High, plus automation | Low |

They are layers more than rivals. A large company may take data into a vault, build stars from it, and publish a few wide tables for dashboards. A small company with four sources should go straight to stars and skip the vault.

> **Interview:** "Star or OBT?" A strong answer: "Star as the governed layer, OBT as a published view of it. The star is where definitions live, and the wide table is disposable."

## In production

- **Generate vault code, never hand-write it.** The patterns repeat hundreds of times. Teams use tools or dbt packages such as AutomateDV.
- **Clean keys before you hash them.** `c-7` and `C-7 ` must give the same hash. Agree on trimming, case, NULL handling and a separator, once, for everybody.
- **Take collisions and size seriously.** Shorter hashes such as MD5 are smaller and faster, but the chance of two keys sharing a hash grows with the number of rows. SHA-256 is safer for very large tables.
- **A hash is not anonymisation.** Someone can hash every known email and compare. Treat hashed personal data as personal data.
- **Insert-only meets the right to be forgotten.** Put personal columns in their own satellites, so that you can delete or blank just those.
- **Rebuild wide tables, do not patch them.** Build them from the star on a schedule. When a definition changes, everything follows.
- **Name an owner for every OBT.** Otherwise each team makes its own, and "revenue" gets six meanings.

## Common mistakes

- **Data Vault for a small company.** Symptom: 90 tables, two engineers and no reports after six months. Fix: a star schema. Consider a vault when there are many changing sources and real audit needs.
- **Giving analysts the vault.** Symptom: slow queries and wrong joins. Fix: publish stars or wide tables only.
- **One satellite for several sources.** Symptom: values flip back and forth as systems take turns. Fix: one satellite per source.
- **Hashing without a separator.** Symptom: rare, strange matches. ("AB","C") and ("A","BC") give the same text. Fix: join parts with a marker such as `||`.
- **An OBT with mixed grain.** Symptom: sums too high. Fix: one grain per table, stated in its description.

## Practice

```exercise
{
 "task": "A travel firm has a booking system and a separate loyalty system. Both know the customer number. Sort these into hub, link or satellite, and name the tables: customer number, booking number, the fact that a customer made a booking, traveller name and passport country (booking system), loyalty tier (loyalty system), booking status.",
 "hint": "Keys go in hubs, relationships in links, descriptions in satellites. One satellite per source.",
 "solution": "hub_customer: customer number\nhub_booking: booking number\nlink_customer_booking: a customer made a booking\nsat_customer_booking_system: traveller name, passport country (personal data, easy to remove separately)\nsat_customer_loyalty: loyalty tier, with a row for each change of tier\nsat_booking: booking status, with a row for each change",
 "lang": "text"
}
```

```exercise
{
 "task": "Add a second source to the vault without touching any existing table. The CRM says that C-7 is in segment Gold and C-9 (a new customer) is in segment New, on 2026-03-03. Then list all customers with city and segment.",
 "hint": "C-9 must also get into the hub. In the final query, LEFT JOIN from the hub, because each source knows only some customers.",
 "solution": "db.execute(\"\"\"CREATE TABLE sat_customer_crm (customer_hk TEXT, load_date TEXT, hash_diff TEXT,\n              segment TEXT, record_source TEXT, PRIMARY KEY (customer_hk, load_date))\"\"\")\nfor no, seg in [(\"C-7\", \"Gold\"), (\"C-9\", \"New\")]:\n    db.execute(\"INSERT OR IGNORE INTO hub_customer VALUES (?,?,?,?)\", (hk(no), no, \"2026-03-03\", \"crm\"))\n    db.execute(\"INSERT INTO sat_customer_crm VALUES (?,?,?,?,?)\", (hk(no), \"2026-03-03\", hk(seg), seg, \"crm\"))\n\nfor r in db.execute(\"\"\"\n    SELECT h.customer_no, s.city, c.segment, h.record_source AS first_seen_in\n    FROM hub_customer h\n    LEFT JOIN (SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_hk ORDER BY load_date DESC) AS rn\n               FROM sat_customer_shop) s ON s.customer_hk = h.customer_hk AND s.rn = 1\n    LEFT JOIN (SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_hk ORDER BY load_date DESC) AS rn\n               FROM sat_customer_crm) c ON c.customer_hk = h.customer_hk AND c.rn = 1\n    ORDER BY h.customer_no\"\"\"):\n    print(r)\n\n# Result\n# ('C-7', 'Delhi', 'Gold', 'shop')\n# ('C-8', 'Leeds', None, 'shop')\n# ('C-9', None, 'New', 'crm')",
 "lang": "python"
}
```

## Check yourself

```quiz
[
 {
  "q": "Where does a customer's address go in a Data Vault?",
  "options": [
   "In the hub",
   "In the link",
   "In a satellite"
  ],
  "answer": 2,
  "why": "Hubs hold only the business key, and links hold only relationships. Descriptions that change go in satellites."
 },
 {
  "q": "Why are hash keys used instead of numbered surrogate keys?",
  "options": [
   "Each table's job can compute them alone, so loads run in parallel",
   "They are easier to read",
   "They hide personal data"
  ],
  "answer": 0,
  "why": "A numbered key needs a lookup in the hub first. Hashes are not readable, and they are not real anonymisation either."
 },
 {
  "q": "A new source also describes customers. What changes in the existing vault tables?",
  "options": [
   "The hub gets new columns",
   "Nothing, you add a new satellite",
   "The old satellite gets new columns"
  ],
  "answer": 1,
  "why": "Adding instead of altering is the point of the design. New customer numbers may be inserted as rows in the hub, but its structure stays."
 },
 {
  "q": "What can one big table of sales not tell you?",
  "options": [
   "Revenue by city",
   "Revenue by month and category",
   "The biggest order",
   "Which customers have never bought anything"
  ],
  "answer": 3,
  "why": "The table has rows only for sales, so customers without sales are not in it. A star keeps them in the dimension."
 },
 {
  "q": "What is a sensible relationship between a star and an OBT?",
  "options": [
   "The OBT replaces the star as source of truth",
   "The OBT is rebuilt from the star for a specific use",
   "The star is built from the OBT"
  ],
  "answer": 1,
  "why": "Definitions live in the star. The wide table is a convenient copy that you can throw away and rebuild."
 }
]
```

```cards
[
 {
  "q": "What is in a hub?",
  "a": "Business keys, plus hash key, load date and record source. No descriptions."
 },
 {
  "q": "What is in a link?",
  "a": "The relationship between two or more hubs."
 },
 {
  "q": "What is in a satellite?",
  "a": "Descriptive columns and their history, one row per change, usually one table per source."
 },
 {
  "q": "What is a hash_diff?",
  "a": "A hash of the descriptive columns, compared to see whether anything changed."
 },
 {
  "q": "Why is a vault insert only?",
  "a": "It keeps full history, supports audit and makes reruns safe."
 },
 {
  "q": "What is one big table?",
  "a": "Facts and their descriptions joined into one wide table at the grain of the fact."
 },
 {
  "q": "Main weakness of an OBT?",
  "a": "Changes to descriptions touch many rows, and things without events are missing."
 },
 {
  "q": "What do users query on top of a vault?",
  "a": "Star schemas or wide tables, never the vault itself."
 }
]
```

## Sources

- [Databricks: What is a Data Vault?](https://www.databricks.com/glossary/data-vault)
- [AutomateDV: Hashing](https://automate-dv.readthedocs.io/en/latest/best_practises/hashing/)
- [AutomateDV: Links tutorial](https://automate-dv.readthedocs.io/en/latest/tutorial/tut_links/)
- [Kimball Group: Dimensional modeling techniques](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/)
