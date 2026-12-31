---
title: Slowly changing dimensions
level: intermediate
minutes: 40
summary: Choose how a dimension should handle changes, build a type 2 history table in SQL, and join facts to the version that was true on the day.
---

## The problem

Asha is a customer of Kettle Lane. In January she lives in Pune and buys a kettle for 60. In March she moves to Delhi and buys a wok for 55.

In April the regional manager asks for sales by city. The customer table says Asha is in Delhi, because the app overwrote her address. So the report puts all 115 in Delhi. Last month the same report said Pune had 60. Now Pune has nothing. **History changed, and nobody touched a sale.**

A **slowly changing dimension** (SCD) is a dimension whose details change now and then: an address, a customer segment, a product's category. You must decide, column by column, what a change should do to the past.

## The types you will meet

| Type | What happens on a change | You can answer | Use for |
|---|---|---|---|
| 0 | Nothing, the first value stays | "What was it originally?" | Sign-up date, original referrer |
| 1 | Overwrite | "What is it now?" | Typing errors, email, phone |
| 2 | Close the old row, add a new row | "What was it on that day?" | City, segment, price tier |
| 3 | Keep a second column with the previous value | "Before and after one change" | A one-time reorganisation of sales regions |

There are also combinations. **Type 6** is type 2 rows plus a "current value" column that is overwritten on all of them. It lets one table answer both "city then" and "city now".

Types 1 and 2 cover most real work, and one table often mixes them: type 2 for city, type 1 for a misspelled name.

> **Tip:** Ask the business one question: "If this changes, should last year's report change too?" Yes means type 1. No means type 2.

## How type 2 works

Each version of a customer is its own row, with a period during which it was true.

- `customer_key`: surrogate key, different for every version. Facts point here.
- `customer_id`: natural key, the same for every version.
- `valid_from` and `valid_to`: the period.
- `is_current`: a convenience flag for "the row that is true now".

Use **half-open periods**: `valid_from` is included and `valid_to` is not. The old row ends on 2026-03-10 and the new one starts on 2026-03-10. No gap, no overlap, no arguments about 23:59:59. The current row gets a far-future end such as `9999-12-31`, so the same date filter works for every row.

```steps
{
 "title": "Asha moves from Pune to Delhi",
 "steps": [
  {
   "title": "Before the move",
   "text": "One row for customer 7. It is current and its end date is far in the future.",
   "code": "key 1 | id 7 | Pune | 1900-01-01 -> 9999-12-31 | current"
  },
  {
   "title": "The change arrives",
   "text": "The source now says Delhi, dated 2026-03-10. Compare it with the current row. The city differs, so a new version is needed."
  },
  {
   "title": "Close the old row",
   "text": "Set its end date to the change date and turn off the current flag. Do not touch the city.",
   "code": "key 1 | id 7 | Pune | 1900-01-01 -> 2026-03-10 | not current"
  },
  {
   "title": "Open the new row",
   "text": "Insert a row with a new surrogate key. The natural key stays 7.",
   "code": "key 3 | id 7 | Delhi | 2026-03-10 -> 9999-12-31 | current"
  },
  {
   "title": "Load the facts",
   "text": "A sale on 14 January gets key 1. A sale on 20 March gets key 3. Each sale now points at the right city for ever."
  }
 ]
}
```

Try it here. Change a customer and watch the rows.

```sim
{"name":"scd2"}
```

## Worked example

Start with a dimension holding two customers.

```sql
CREATE TABLE dim_customer (
  customer_key INTEGER PRIMARY KEY AUTOINCREMENT,
  customer_id INTEGER, name TEXT, city TEXT,
  valid_from TEXT, valid_to TEXT, is_current INTEGER);
INSERT INTO dim_customer (customer_id, name, city, valid_from, valid_to, is_current) VALUES
  (7,'Asha','Pune', '1900-01-01','9999-12-31',1),
  (8,'Ben', 'Leeds','1900-01-01','9999-12-31',1);

-- What the source says on 2026-03-10: Asha moved, Ben is the same, Chen is new
CREATE TABLE stg_customer (customer_id INTEGER, name TEXT, city TEXT, changed_on TEXT);
INSERT INTO stg_customer VALUES
  (7,'Asha','Delhi','2026-03-10'),(8,'Ben','Leeds','2026-03-10'),(9,'Chen','Oslo','2026-03-10');
```

The first version starts in 1900, not on the load date. The reason is practical: sales from before your first load still need a row to match. Customers who appear later start on the date they joined.

The load is two statements inside one transaction. First close the rows that changed. Then insert a new row for every customer that now has no current row. That covers both changed and brand-new customers.

```sql
BEGIN;
UPDATE dim_customer
SET valid_to = (SELECT s.changed_on FROM stg_customer s WHERE s.customer_id = dim_customer.customer_id),
    is_current = 0
WHERE is_current = 1
  AND EXISTS (SELECT 1 FROM stg_customer s
              WHERE s.customer_id = dim_customer.customer_id
                AND s.city IS NOT dim_customer.city);     -- IS NOT also handles NULL

INSERT INTO dim_customer (customer_id, name, city, valid_from, valid_to, is_current)
SELECT s.customer_id, s.name, s.city, s.changed_on, '9999-12-31', 1
FROM stg_customer s
LEFT JOIN dim_customer d ON d.customer_id = s.customer_id AND d.is_current = 1
WHERE d.customer_id IS NULL;
COMMIT;

SELECT * FROM dim_customer ORDER BY customer_id, valid_from;
```

```output
customer_key | customer_id | name | city  | valid_from | valid_to   | is_current
-------------+-------------+------+-------+------------+------------+-----------
1            | 7           | Asha | Pune  | 1900-01-01 | 2026-03-10 | 0
3            | 7           | Asha | Delhi | 2026-03-10 | 9999-12-31 | 1
2            | 8           | Ben  | Leeds | 1900-01-01 | 9999-12-31 | 1
4            | 9           | Chen | Oslo  | 2026-03-10 | 9999-12-31 | 1
```

Ben did not change, so he has one row. Run the same two statements again and nothing happens: no city differs, and every customer has a current row. That makes the load **idempotent**, which means safe to repeat.

In SQLite, `IS NOT` compares values and treats NULL as a normal value. Many databases spell it `IS DISTINCT FROM`, which newer SQLite versions accept too. With plain `<>`, a change from NULL to "Delhi" would be missed.

Now attach each sale to the version that was true on the sale date.

```sql
CREATE TABLE stg_sales (sale_id INTEGER, customer_id INTEGER, sale_date TEXT, amount INTEGER);
INSERT INTO stg_sales VALUES (1,7,'2026-01-14',60),(2,8,'2026-02-01',45),(3,7,'2026-03-20',55);

CREATE TABLE fact_sales AS
SELECT s.sale_id, d.customer_key, s.sale_date, s.amount
FROM stg_sales s
JOIN dim_customer d ON d.customer_id = s.customer_id
 AND s.sale_date >= d.valid_from AND s.sale_date < d.valid_to;

-- As it was on the day
SELECT d.city, SUM(f.amount) AS sales
FROM fact_sales f JOIN dim_customer d ON d.customer_key = f.customer_key
GROUP BY d.city ORDER BY d.city;

-- As it is today
SELECT cur.city AS city_today, SUM(f.amount) AS sales
FROM fact_sales f
JOIN dim_customer d   ON d.customer_key = f.customer_key
JOIN dim_customer cur ON cur.customer_id = d.customer_id AND cur.is_current = 1
GROUP BY cur.city ORDER BY cur.city;
```

```output
city  | sales
------+------
Delhi | 55
Leeds | 45
Pune  | 60

city_today | sales
-----------+------
Delhi      | 115
Leeds      | 45
```

Pune keeps its 60 in the first report. The second report still answers the other question. Type 2 gives you both. Type 1 only ever gives you the second.

Notice that the date logic runs **once**, when the fact is loaded. After that, every report uses a plain join on `customer_key`.

## The same thing with MERGE

Many warehouses have `MERGE`, which updates and inserts in one statement. Type 2 is awkward there, because a changed customer needs both an update (close) and an insert (open), and one source row can trigger only one action. The usual trick is to send changed customers twice, once with a null join key so that the row falls into the insert branch.

```sql
-- Not run here: MERGE pattern for Snowflake or Delta Lake
MERGE INTO dim_customer d
USING (
  SELECT customer_id AS merge_id, s.* FROM stg_customer s
  UNION ALL
  SELECT NULL AS merge_id, s.*                       -- second copy, forces an insert
  FROM stg_customer s
  JOIN dim_customer c ON c.customer_id = s.customer_id AND c.is_current
  WHERE s.city IS DISTINCT FROM c.city
) x
ON d.customer_id = x.merge_id AND d.is_current
WHEN MATCHED AND d.city IS DISTINCT FROM x.city THEN
  UPDATE SET valid_to = x.changed_on, is_current = FALSE
WHEN NOT MATCHED THEN
  INSERT (customer_id, name, city, valid_from, valid_to, is_current)
  VALUES (x.customer_id, x.name, x.city, x.changed_on, '9999-12-31', TRUE);
```

In practice many teams let a tool do it. dbt calls this a **snapshot**, covered in the [dbt lesson](#/04-modeling-warehousing/12-dbt).

## In production

- **Compare many columns with a hash.** Hash the tracked columns into one `row_hash` and compare that. Put a separator between values, or "ab" + "c" looks the same as "a" + "bc".
- **Use the source's change time if you can trust it.** If you use the load time, a pipeline that was down for two days shifts the history by two days.
- **Snapshots miss what happens between runs.** If a customer moves twice in one day and you load nightly, you see one move. If every change matters, use [change data capture](#/04-modeling-warehousing/09-incremental-loads-cdc).
- **Decide what a delete means.** Usually: close the row and keep the history. Privacy law can require real removal, so keep personal columns where you can blank them.
- **Late changes need care.** A change dated last month arrives today. You must split an old period and re-point the facts in between. Have a tested script for it.
- **Do not track fast-changing columns as type 2.** Loyalty points that change daily give each customer 365 rows a year. Put them in a fact or snapshot table.

> **Interview:** Expect "write the SCD2 logic". Say these five things: natural key, surrogate key, half-open dates, close then insert in one transaction, and safe to rerun.

## Common mistakes

- **Joining facts on the natural key only.** Symptom: sales double after a customer moves. Fix: join on the surrogate key, or add the date condition.
- **Using `BETWEEN` for the period.** Symptom: a sale on the day of the move matches two versions. Fix: `>= valid_from AND < valid_to`.
- **Comparing with `<>` when NULLs exist.** Symptom: some changes never appear. Fix: `IS DISTINCT FROM`.
- **Closing and inserting in separate transactions.** Symptom: after a crash, some customers have no current row. Fix: one transaction, plus a test for exactly one current row per customer.
- **Starting history on the first load date.** Symptom: older facts match nothing. Fix: an early `valid_from` for first versions.

## Practice

```exercise
{
 "task": "Write a data test on dim_customer that returns customers with more than one current row, and pairs of versions whose periods overlap. Healthy data returns nothing.",
 "hint": "Two periods overlap when each one starts before the other ends. Use a self join with a.customer_key < b.customer_key to avoid comparing a row with itself.",
 "solution": "SELECT 'many current rows' AS problem, customer_id\nFROM dim_customer WHERE is_current = 1\nGROUP BY customer_id HAVING COUNT(*) > 1\nUNION ALL\nSELECT 'overlap', a.customer_id\nFROM dim_customer a\nJOIN dim_customer b ON a.customer_id = b.customer_id AND a.customer_key < b.customer_key\nWHERE a.valid_from < b.valid_to AND b.valid_from < a.valid_to;\n\n-- Result\n-- problem | customer_id\n-- (no rows)",
 "lang": "sql"
}
```

```exercise
{
 "task": "Choose a type for each and give one reason: (a) a customer's misspelled surname is corrected, (b) a product moves from the category Gadgets to Kitchen and managers compare categories year on year, (c) the campaign that first brought a customer in, (d) an employee changes department and salary cost is reported per department.",
 "hint": "Ask whether last year's report should change.",
 "solution": "(a) Type 1: the old value was never true.\n(b) Type 2 if last year must stay as reported. Type 1 if they want last year restated in the new categories. Ask, because both are reasonable. Type 6 gives both.\n(c) Type 0: it is a fact about the start and must never change.\n(d) Type 2: the cost belonged to the old department at the time.",
 "lang": "text"
}
```

## Check yourself

```quiz
[
 {
  "q": "A phone number was typed wrong and is corrected. Which type fits?",
  "options": [
   "Type 2, to keep the history",
   "Type 1, overwrite it",
   "Type 3, keep both"
  ],
  "answer": 1,
  "why": "The wrong number was never true, so there is no history worth keeping. Type 2 would add a useless version."
 },
 {
  "q": "Why does each version need its own surrogate key?",
  "options": [
   "To make the table smaller",
   "Because natural keys are always text",
   "To sort versions by date",
   "So a fact can point at the exact version that was true"
  ],
  "answer": 3,
  "why": "The natural key is the same for all versions, so it cannot tell them apart. Sorting is the job of valid_from."
 },
 {
  "q": "The old row has valid_to 2026-03-10 and the new row has valid_from 2026-03-10. Which filter is right?",
  "options": [
   "sale_date >= valid_from AND sale_date < valid_to",
   "sale_date BETWEEN valid_from AND valid_to",
   "sale_date > valid_from AND sale_date <= valid_to"
  ],
  "answer": 0,
  "why": "BETWEEN includes both ends, so a sale on 10 March matches both rows. The half-open filter gives exactly one match."
 },
 {
  "q": "Your nightly snapshot shows one address change, but the customer changed address twice that day. Why?",
  "options": [
   "The surrogate key was reused",
   "The merge failed",
   "A snapshot sees only the state at the time it runs"
  ],
  "answer": 2,
  "why": "Changes between runs are invisible to it. Change data capture reads each change from the log instead."
 },
 {
  "q": "Sales doubled for customers who moved. What is the likely cause?",
  "options": [
   "valid_from was set to 1900",
   "The report joins on customer_id without a date or current filter",
   "is_current was stored as an integer"
  ],
  "answer": 1,
  "why": "Two versions share one customer_id, so each sale matches twice. An early valid_from is harmless and useful."
 }
]
```

```cards
[
 {
  "q": "What does SCD type 1 do?",
  "a": "Overwrites the old value. No history."
 },
 {
  "q": "What does SCD type 2 do?",
  "a": "Closes the old row and adds a new row with its own surrogate key and period."
 },
 {
  "q": "What does SCD type 3 do?",
  "a": "Keeps the previous value in an extra column."
 },
 {
  "q": "What is a half-open period?",
  "a": "Start included, end excluded, so neighbouring versions never overlap."
 },
 {
  "q": "Which two actions make a type 2 load?",
  "a": "Close changed current rows, then insert rows for keys with no current row."
 },
 {
  "q": "Why IS DISTINCT FROM and not <> ?",
  "a": "It treats NULL as a comparable value, so changes to or from NULL are found."
 },
 {
  "q": "When is type 2 a bad idea?",
  "a": "When the column changes very often. Use a fact or snapshot table."
 }
]
```

## Sources

- [Kimball Group: Type 2, add new row](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/type-2/)
- [Kimball Group: SCD types 0, 4, 5, 6 and 7](https://www.kimballgroup.com/2013/02/design-tip-152-slowly-changing-dimension-types-0-4-5-6-7/)
- [Delta Lake: MERGE and SCD type 2](https://docs.delta.io/delta-update/)
- [SQLite: IS and IS NOT operators](https://www.sqlite.org/lang_expr.html)
