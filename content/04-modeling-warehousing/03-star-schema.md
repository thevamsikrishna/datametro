---
title: Star schema: facts and dimensions
level: intermediate
minutes: 40
summary: Design a star schema from a business question by choosing the grain, the facts and the dimensions, and avoid the joins that inflate totals.
---

## The problem

The head of sales at Kettle Lane asks for shipping cost and revenue by city and category, by month. The normalized app database has the answer, spread over nine tables. Two analysts write the query. Their totals do not match, and both queries look right.

The second analyst joined shipping costs, stored once per order, to order lines. An order with three lines counted its shipping three times.

A **star schema** is a table design that makes such questions easy to write and hard to get wrong. There are only two kinds of table:

- A **fact table** records events or measurements: a sale, a payment, a sensor reading. It is long and narrow. It holds numbers and keys.
- A **dimension table** describes the things around the event: who, what, where, when. It is shorter and wide. It holds words you filter and group by.

One fact table in the middle with dimensions around it looks like a star.

```flow
{
 "title": "Sales star for Kettle Lane",
 "nodes": [
  {
   "id": "fact",
   "label": "fact_sales",
   "col": 1,
   "row": 1,
   "detail": "One row per product per order. Holds keys to each dimension plus quantity and amount."
  },
  {
   "id": "date",
   "label": "dim_date",
   "col": 0,
   "row": 0,
   "detail": "One row per calendar day: month, quarter, weekday, holiday flag. Built once, for many years ahead."
  },
  {
   "id": "cust",
   "label": "dim_customer",
   "col": 2,
   "row": 0,
   "detail": "One row per customer (or per customer version). Name, city, segment."
  },
  {
   "id": "prod",
   "label": "dim_product",
   "col": 0,
   "row": 2,
   "detail": "One row per product. Name, category and brand are all here, even though category repeats."
  },
  {
   "id": "chan",
   "label": "dim_channel",
   "col": 2,
   "row": 2,
   "detail": "One row per sales channel: web, app, shop. Small dimensions are normal."
  }
 ],
 "edges": [
  [
   "date",
   "fact",
   "date_key"
  ],
  [
   "cust",
   "fact",
   "customer_key"
  ],
  [
   "prod",
   "fact",
   "product_key"
  ],
  [
   "chan",
   "fact",
   "channel_key"
  ]
 ]
}
```

## Designing one: four decisions in order

This order comes from Ralph Kimball, who made the method popular.

1. **Pick the business process.** Not a department and not a report. "Customers buy products" is a process.
2. **Declare the grain.** The **grain** says what one row means. Say it as a sentence: "one row per product per order". Do this before choosing any column.
3. **Pick the dimensions.** With the grain fixed, ask who, what, where, when, how.
4. **Pick the facts.** Only numbers that are true at that grain.

Shipping cost is true per order, not per product line. So it does not belong in this table as it is. You either split it across the lines by an agreed rule, or keep it in a second fact table with one row per order.

> **Warning:** Never mix grains in one fact table. It is a classic cause of wrong totals. If you cannot finish the sentence "one row per ...", stop.

Prefer the lowest grain you can get. You can always add rows up. You can never split a monthly total back into days.

## Keys

Each dimension gets a **surrogate key**: a meaningless number made by the warehouse, such as `customer_key = 512`. The id from the source system, `customer_id = 7`, is kept as the **natural key**.

Why not just use the source id? Three reasons: two source systems may both have a customer 7, a source may reuse ids, and history needs several rows for the same customer. That last one is the subject of [slowly changing dimensions](#/04-modeling-warehousing/04-slowly-changing-dimensions).

Also add an **unknown member**: a row with key `-1` and the name "Unknown". When a sale arrives for a customer you do not have yet, it points at `-1`. Without it, an inner join drops the sale and revenue quietly shrinks.

## Worked example

This small version leaves out the channel dimension.

```sql
CREATE TABLE dim_customer (customer_key INTEGER PRIMARY KEY, customer_id INTEGER, name TEXT, city TEXT);
CREATE TABLE dim_product  (product_key INTEGER PRIMARY KEY, product_id TEXT, name TEXT, category TEXT);
CREATE TABLE dim_date     (date_key INTEGER PRIMARY KEY, day TEXT, month TEXT, weekday TEXT);
CREATE TABLE fact_sales (
  date_key INTEGER, customer_key INTEGER, product_key INTEGER,
  order_id INTEGER,              -- grain: one row per product per order
  quantity INTEGER, amount INTEGER);

INSERT INTO dim_customer VALUES (-1,NULL,'Unknown','Unknown'),(1,7,'Asha','Delhi'),(2,8,'Ben','Leeds');
INSERT INTO dim_product  VALUES (1,'K1','Kettle','Drinks'),(2,'P4','Pan','Cooking'),(3,'W2','Wok','Cooking');
INSERT INTO dim_date VALUES
  (20260114,'2026-01-14','2026-01','Wed'),
  (20260120,'2026-01-20','2026-01','Tue'),
  (20260202,'2026-02-02','2026-02','Mon');
INSERT INTO fact_sales VALUES
  (20260114, 1,1,1001,2,60),(20260114, 1,2,1001,1,45),
  (20260120, 2,2,1002,1,45),(20260120, 2,3,1002,1,55),
  (20260202,-1,1,1003,1,30);

SELECT d.month, c.city, p.category, SUM(f.amount) AS revenue
FROM fact_sales f
JOIN dim_date d     ON d.date_key = f.date_key
JOIN dim_customer c ON c.customer_key = f.customer_key
JOIN dim_product p  ON p.product_key = f.product_key
GROUP BY d.month, c.city, p.category
ORDER BY d.month, c.city, p.category;
```

```output
month   | city    | category | revenue
--------+---------+----------+--------
2026-01 | Delhi   | Cooking  | 45
2026-01 | Delhi   | Drinks   | 60
2026-01 | Leeds   | Cooking  | 100
2026-02 | Unknown | Drinks   | 30
```

Every question has the same shape: join the dimensions you need, filter, group, sum. The sale from the unknown customer is still counted.

Now the mistake from the start of the lesson. Shipping is stored per order.

```sql
CREATE TABLE fact_shipping (order_id INTEGER PRIMARY KEY, date_key INTEGER, shipping INTEGER);
INSERT INTO fact_shipping VALUES (1001,20260114,10),(1002,20260120,8),(1003,20260202,5);

SELECT 'true total' AS version, SUM(shipping) AS shipping FROM fact_shipping
UNION ALL
SELECT 'joined to order lines', SUM(s.shipping)
FROM fact_sales f JOIN fact_shipping s ON s.order_id = f.order_id;
```

```output
version               | shipping
----------------------+---------
true total            | 23
joined to order lines | 41
```

This is called **fan-out**: a join repeats a row and the sum counts it again. The safe pattern is to sum each fact table on its own to the same level, and join the results. It is known as **drilling across**.

```sql
WITH sales AS (
  SELECT d.month, SUM(f.amount) AS sales
  FROM fact_sales f JOIN dim_date d ON d.date_key = f.date_key GROUP BY d.month),
ship AS (
  SELECT d.month, SUM(s.shipping) AS shipping
  FROM fact_shipping s JOIN dim_date d ON d.date_key = s.date_key GROUP BY d.month)
SELECT sales.month, sales, shipping
FROM sales JOIN ship ON ship.month = sales.month
ORDER BY sales.month;
```

```output
month   | sales | shipping
--------+-------+---------
2026-01 | 205   | 18
2026-02 | 30    | 5
```

If one side can have months the other lacks, use a full outer join, or start from `dim_date`.

## Three kinds of fact table

| Kind | One row is | Example | Good for |
|---|---|---|---|
| Transaction | One event | A sale | "How much, when, by whom?" |
| Periodic snapshot | One thing at one regular moment | Stock per product per day | Levels and balances over time |
| Accumulating snapshot | One item moving through steps | An order with dates for paid, packed, delivered | How long each step takes |

Facts also differ in how they add up:

- **Additive:** sums across every dimension. Sales amount.
- **Semi-additive:** sums across some, but not time. Monday's stock plus Tuesday's stock is not a stock level. Use the last value or an average over time.
- **Non-additive:** never sums. Percentages and ratios. Store the two parts, margin and revenue, and divide after summing.

A few more words you will meet. A **degenerate dimension** is a key such as `order_id` kept in the fact with no table of its own. A **junk dimension** gathers small flags (gift wrap, express) into one table. A **conformed dimension** is shared by several fact tables, so "city" means the same in sales and in returns.

A **snowflake schema** splits dimensions further, with category in its own table. It saves a little space and costs an extra join, so most teams prefer the star. It has nothing to do with the company Snowflake.

## In production

- **Load dimensions before facts,** because facts need the surrogate keys.
- **Late dimensions happen.** Either point at `-1` and repair later, or insert a placeholder row with the natural key and fill in its details when they arrive.
- **Test the grain on every run.** Check that the grain columns are unique, that every key exists in its dimension, and that the total matches the source.
- **Partition or cluster large facts by date.** Nearly every query filters on it.
- **Column stores handle wide tables well,** so some teams publish one wide table on top of the star. See [one big table](#/04-modeling-warehousing/10-data-vault-and-obt). Keep the star as the place where definitions live.
- **Write metric definitions down.** Does revenue include tax and refunds? A model cannot settle an argument nobody had.

> **Interview:** If you are asked to "design a model for ride sharing", say the process and the grain first: "one row per completed trip". Then dimensions, then facts. Jumping straight to columns shows you skipped the most important decision.

## Common mistakes

- **No declared grain.** Symptom: nobody can say why a key repeats. Fix: write the sentence in the table's description and test uniqueness.
- **Joining two fact tables directly.** Symptom: totals too high. Fix: aggregate each one first, then join.
- **Storing ratios.** Symptom: someone averages percentages and gets nonsense. Fix: store numerator and denominator.
- **Summing a balance over days.** Symptom: stock looks about 30 times too big for the month. Fix: treat it as semi-additive.
- **Inner join with missing dimension rows.** Symptom: revenue is a little lower than the source. Fix: an unknown member and a relationship test.

## Practice

```exercise
{
 "task": "A gym chain wants to know how busy each class is by hour, trainer and branch, and how many members do not show up. Give the process, the grain, the dimensions and two facts.",
 "hint": "What is the smallest event you can record? A booking, or a class?",
 "solution": "Process: members book places in classes.\nGrain: one row per member per scheduled class session.\nDimensions: date, time of day, class, trainer, branch, member.\nFacts: booked (always 1), attended (0 or 1).\nNo-shows = SUM(booked) - SUM(attended). The no-show rate is worked out after summing, not stored.",
 "lang": "text"
}
```

```exercise
{
 "task": "Write a data test for fact_sales: return every order_id and product_key that appears more than once, and every row whose product_key has no match in dim_product. An empty result means the table is healthy.",
 "hint": "Two SELECTs with UNION ALL: one GROUP BY with HAVING, one LEFT JOIN where the right side is NULL.",
 "solution": "SELECT 'duplicate grain' AS problem, order_id, product_key\nFROM fact_sales GROUP BY order_id, product_key HAVING COUNT(*) > 1\nUNION ALL\nSELECT 'missing product', f.order_id, f.product_key\nFROM fact_sales f LEFT JOIN dim_product p ON p.product_key = f.product_key\nWHERE p.product_key IS NULL;\n\n-- Result\n-- problem | order_id | product_key\n-- (no rows)",
 "lang": "sql"
}
```

## Check yourself

```quiz
[
 {
  "q": "What should you decide first after choosing the business process?",
  "options": [
   "The surrogate key type",
   "The list of measures",
   "The grain"
  ],
  "answer": 2,
  "why": "The grain decides which dimensions and facts are allowed. Picking measures first is tempting and leads to mixed grains."
 },
 {
  "q": "Shipping cost is stored per order. The fact table has one row per order line. What is safe?",
  "options": [
   "Keep it in a separate order-level fact, or split it across lines by a rule",
   "Copy the full cost onto each line",
   "Copy it onto each line and use AVG in reports"
  ],
  "answer": 0,
  "why": "Copying it makes every SUM wrong. AVG only hides the problem and breaks as soon as someone groups by product."
 },
 {
  "q": "Which fact is semi-additive?",
  "options": [
   "Quantity sold",
   "Closing stock per day",
   "Discount percentage"
  ],
  "answer": 1,
  "why": "Stock can be added across products but not across days. A percentage is non-additive: it never sums."
 },
 {
  "q": "Why keep a row with key -1 in a dimension?",
  "options": [
   "To mark deleted customers",
   "To speed up joins",
   "To store the default currency",
   "So facts with no known member still join and are still counted"
  ],
  "answer": 3,
  "why": "Without it an inner join drops those facts and totals shrink without an error."
 },
 {
  "q": "What is a conformed dimension?",
  "options": [
   "One shared by several fact tables with the same meaning",
   "One with no missing values",
   "One split into several smaller tables"
  ],
  "answer": 0,
  "why": "Sharing is what lets you compare sales and returns by city. Splitting a dimension into smaller tables is snowflaking."
 },
 {
  "q": "Sales and returns are two fact tables. How do you show both by month?",
  "options": [
   "Join them on product_key and sum both",
   "Join them on date_key and use DISTINCT",
   "Sum each to month separately, then join the two results"
  ],
  "answer": 2,
  "why": "A direct join repeats rows on both sides, and DISTINCT cannot tell a repeated row from a real one. Drilling across keeps each total correct."
 }
]
```

```cards
[
 {
  "q": "What is the grain of a fact table?",
  "a": "What one row means, said as a sentence: one row per product per order."
 },
 {
  "q": "Fact table or dimension table: which is long and narrow?",
  "a": "The fact table. Dimensions are shorter and wide."
 },
 {
  "q": "What is a surrogate key?",
  "a": "A meaningless key made by the warehouse, independent of source ids."
 },
 {
  "q": "What is fan-out?",
  "a": "A join that repeats rows, so sums count the same value more than once."
 },
 {
  "q": "Name three kinds of fact table.",
  "a": "Transaction, periodic snapshot, accumulating snapshot."
 },
 {
  "q": "What is a degenerate dimension?",
  "a": "An identifier such as order_id kept in the fact table with no dimension of its own."
 },
 {
  "q": "What is drilling across?",
  "a": "Aggregating each fact table to a common level, then joining the results."
 }
]
```

## Sources

- [Kimball Group: Four-step dimensional design process](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/four-4-step-design-process/)
- [Kimball Group: Dimensional modeling techniques](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/)
- [Microsoft: Understand star schema and its importance for Power BI](https://learn.microsoft.com/en-us/power-bi/guidance/star-schema)
