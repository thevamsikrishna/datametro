---
title: Normalization
level: beginner
minutes: 30
summary: Split a messy table into clean ones using first, second and third normal form, and know when to join it back together on purpose.
---

## The problem

Kettle Lane began with a spreadsheet. Every order was one line, and everything about the order was on it: the customer, their city, the products, the prices. Then someone loaded that sheet into a database exactly as it was.

Now look at what goes wrong:

- Asha moves from Pune to Delhi. Her city is written on 40 order lines. Someone updates 39 of them. The database now says she lives in two places. This is an **update anomaly**.
- The shop adds a new wok that nobody has bought yet. There is no order line to put it on, so it cannot be stored. This is an **insert anomaly**.
- Ben's only order is cancelled and deleted. His email disappears with it. This is a **delete anomaly**.

All three have one cause: a fact is stored in more than one place, or stored inside something it does not belong to. **Normalization** is a method for splitting tables so that every fact lives in exactly one place.

## Keys come first

A **primary key** is the column, or set of columns, that identifies one row. `order_id` identifies an order. An order *line* needs two columns together: `(order_id, product_id)`. That is a **composite key**.

A **foreign key** is a column that points at another table's primary key. It is how split tables stay connected.

A **dependency** is the idea behind all the normal forms. If knowing the customer id always tells you the city, then city *depends on* customer id. Each normal form asks: does this column depend on the right thing?

## The three normal forms

There is a well-known summary: every column must depend on the key, the whole key, and nothing but the key.

```steps
{
 "title": "From one messy table to four clean ones",
 "steps": [
  {
   "title": "The start",
   "text": "One row per order. The items column holds a list. Customer and product details are repeated everywhere.",
   "code": "orders_raw(order_id, order_date, customer_id, customer_name, city, items)\n1001 | 2026-01-14 | 7 | Asha | Pune | K1:Kettle:2, P4:Pan:1"
  },
  {
   "title": "First normal form (1NF): one value per cell",
   "text": "Break the list into rows. Each row is now one product on one order, so the key becomes (order_id, product_id).",
   "code": "order_lines(order_id, product_id, order_date, customer_id,\n            customer_name, city, product_name, quantity)"
  },
  {
   "title": "Second normal form (2NF): depend on the whole key",
   "text": "order_date depends only on order_id, and product_name only on product_id. Neither needs the full key. Move them to their own tables.",
   "code": "orders(order_id, order_date, customer_id, customer_name, city)\nproducts(product_id, product_name)\norder_lines(order_id, product_id, quantity)"
  },
  {
   "title": "Third normal form (3NF): depend on nothing but the key",
   "text": "In orders, city depends on customer_id, not directly on order_id. Move customer facts out.",
   "code": "customers(customer_id, customer_name, city)\norders(order_id, order_date, customer_id)"
  },
  {
   "title": "Check the result",
   "text": "Asha's city is in one row. A product can exist without an order. Deleting an order leaves the customer alone. All three anomalies are gone."
  }
 ]
}
```

**2NF only matters when the key has more than one column.** If the key is a single column, a table in 1NF is already in 2NF.

There are higher forms. **Boyce-Codd normal form** is a slightly stricter 3NF, and fourth and fifth normal form deal with rarer cases. In daily work, 3NF is what people mean by "normalized".

## Worked example

First the messy table, and the anomaly happening for real.

```sql
CREATE TABLE orders_flat (
  order_id INTEGER, order_date TEXT, customer_id INTEGER, customer_name TEXT, city TEXT,
  product_id TEXT, product_name TEXT, quantity INTEGER, unit_price INTEGER);
INSERT INTO orders_flat VALUES
  (1001,'2026-01-14',7,'Asha','Pune','K1','Kettle',2,30),
  (1001,'2026-01-14',7,'Asha','Pune','P4','Pan',1,45),
  (1002,'2026-01-20',8,'Ben','Leeds','P4','Pan',1,45),
  (1003,'2026-02-02',7,'Asha','Pune','K1','Kettle',1,30);

-- Someone fixes the address, but only on one order
UPDATE orders_flat SET city = 'Delhi' WHERE order_id = 1003;
SELECT customer_id, customer_name, GROUP_CONCAT(DISTINCT city) AS cities
FROM orders_flat GROUP BY customer_id, customer_name;
```

```output
customer_id | customer_name | cities
------------+---------------+-----------
7           | Asha          | Pune,Delhi
8           | Ben           | Leeds
```

Asha now lives in two cities, and no query can tell you which is true. Next, the clean design.

```sql
CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, name TEXT NOT NULL, city TEXT);
CREATE TABLE products  (product_id TEXT PRIMARY KEY, name TEXT NOT NULL, list_price INTEGER NOT NULL);
CREATE TABLE orders    (order_id INTEGER PRIMARY KEY, order_date TEXT NOT NULL,
                        customer_id INTEGER NOT NULL REFERENCES customers);
CREATE TABLE order_lines (
  order_id INTEGER REFERENCES orders, product_id TEXT REFERENCES products,
  quantity INTEGER NOT NULL CHECK (quantity > 0),
  unit_price INTEGER NOT NULL,           -- the price on the day of sale
  PRIMARY KEY (order_id, product_id));

INSERT INTO customers VALUES (7,'Asha','Pune'),(8,'Ben','Leeds');
-- The wok has no orders, and that is fine
INSERT INTO products VALUES ('K1','Kettle',30),('P4','Pan',45),('W2','Wok',55);
INSERT INTO orders VALUES (1001,'2026-01-14',7),(1002,'2026-01-20',8),(1003,'2026-02-02',7);
INSERT INTO order_lines VALUES (1001,'K1',2,30),(1001,'P4',1,45),(1002,'P4',1,45),(1003,'K1',1,30);

UPDATE customers SET city = 'Delhi' WHERE customer_id = 7;   -- one row, one truth

SELECT o.order_id, c.name, c.city, p.name AS product, l.quantity * l.unit_price AS amount
FROM order_lines l
JOIN orders o    ON o.order_id = l.order_id
JOIN customers c ON c.customer_id = o.customer_id
JOIN products p  ON p.product_id = l.product_id
ORDER BY o.order_id, product;
```

```output
order_id | name | city  | product | amount
---------+------+-------+---------+-------
1001     | Asha | Delhi | Kettle  | 60
1001     | Asha | Delhi | Pan     | 45
1002     | Ben  | Leeds | Pan     | 45
1003     | Asha | Delhi | Kettle  | 30
```

The flat view is still available. You get it with [joins](#/02-sql/02-joins) when you need it.

Look closely at `unit_price`. Is it repetition? The product already has a `list_price`. But these are two different facts: today's price, and the price paid on that day. If you kept only the list price, raising it would silently change last year's revenue. **Normalization removes repeated facts, not facts that happen to look alike.**

## Denormalization: joining back on purpose

Normalized tables are great for writing. They are less great for reading a lot, because each question needs several joins. **Denormalization** means storing some facts more than once to make reads simpler or faster.

The difference between a mess and a design is control:

- There is one normalized source of truth, and the wide table is rebuilt from it by a job.
- Nobody edits the wide table by hand.
- Everybody knows how fresh it is.

This is why an app database is usually near 3NF, while a warehouse uses [star schemas](#/04-modeling-warehousing/03-star-schema) and wide tables. Data in a warehouse is written by a controlled pipeline, so update anomalies are much less of a danger.

## In production

- **You will mostly read normalized models, not design them.** Source systems are normalized. Being able to look at 80 tables and find the keys and the relationships is a daily skill. Ask for an entity diagram, then confirm it with queries.
- **Do not trust declared keys blindly.** Older systems often have no foreign keys at all. Check with counts: is the key unique? Does every child have a parent?
- **Many warehouses do not enforce keys.** In Snowflake, for instance, primary and foreign keys on standard tables are recorded but not enforced, while `NOT NULL` is. Your tests must do the enforcing.
- **Every join is a chance to duplicate rows.** If the "one" side of a join is not really unique, totals grow. Test uniqueness before you join.
- **JSON columns break 1NF, sometimes for good reason.** Keeping raw payloads as they arrived is fine. Pull out the fields you filter and join on.

## Common mistakes

- **Lists inside a cell.** Symptom: queries with `LIKE '%K1%'` that also match `K12`. Fix: a child table with one row per item.
- **Repeating columns** such as `phone1`, `phone2`, `phone3`. Symptom: the fourth phone has nowhere to go. Fix: a phones table with one row per phone.
- **Dropping the price at time of sale.** Symptom: old revenue changes when prices change. Fix: store the price paid on the order line.
- **Normalizing everything to dust.** Symptom: separate tables for city, postcode and street, and six joins to print an address. Fix: stop at 3NF, and stop earlier if the parts are never used apart.
- **No key on the table.** Symptom: a retried load inserts every row twice and nothing complains. Fix: declare the key, or test it where the platform will not enforce it.

## Practice

```exercise
{
 "task": "A gym keeps this table with key (member_id, class_id): member_name, class_name, trainer_id, trainer_phone, booked_on. Name the normal form each column breaks, if any, and list the final tables.",
 "hint": "Ask of each column: does it need both parts of the key? Does it depend on something that is not the key?",
 "solution": "member_name depends only on member_id: breaks 2NF.\nclass_name and trainer_id depend only on class_id: they break 2NF.\ntrainer_phone depends on trainer_id, which is not a key: it breaks 3NF once the classes table is split out.\nbooked_on needs both parts of the key: it is fine.\n\nmembers(member_id, member_name)\ntrainers(trainer_id, trainer_phone)\nclasses(class_id, class_name, trainer_id)\nbookings(member_id, class_id, booked_on)",
 "lang": "text"
}
```

```exercise
{
 "task": "Write a query on orders_flat that finds customers whose city is not consistent, so you can fix the data before you normalize it.",
 "hint": "Group by customer and count distinct cities.",
 "solution": "SELECT customer_id, COUNT(DISTINCT city) AS cities\nFROM orders_flat\nGROUP BY customer_id\nHAVING COUNT(DISTINCT city) > 1;\n\n-- Result\n-- customer_id | cities\n-- ------------+-------\n-- 7           | 2",
 "lang": "sql"
}
```

## Check yourself

```quiz
[
 {
  "q": "A customer's city is stored on every order and one copy is missed in an update. What is this called?",
  "options": [
   "An update anomaly",
   "An insert anomaly",
   "A foreign key violation"
  ],
  "answer": 0,
  "why": "The same fact is in many places and the copies now disagree. A foreign key violation would mean pointing at a row that does not exist."
 },
 {
  "q": "A cell contains K1,P4,W2. Which normal form is broken first?",
  "options": [
   "Third",
   "Second",
   "First"
  ],
  "answer": 2,
  "why": "1NF asks for one value per cell. The other forms only make sense after this one is met."
 },
 {
  "q": "A table has the single-column key order_id. Which form cannot be broken once 1NF holds?",
  "options": [
   "Third normal form",
   "Second normal form",
   "Both can still be broken"
  ],
  "answer": 1,
  "why": "2NF is about depending on part of a key, and a one-column key has no parts. 3NF can still be broken, for example by city depending on customer_id."
 },
 {
  "q": "Why keep unit_price on the order line when products has a price?",
  "options": [
   "To avoid a join",
   "Because 2NF requires it",
   "Because prices cannot be null",
   "Because the price paid that day is a different fact from today's price"
  ],
  "answer": 3,
  "why": "Avoiding a join is a side effect. The real reason is correctness: history must not change when the list price does."
 },
 {
  "q": "When is denormalizing a sound choice?",
  "options": [
   "When analysts dislike joins and can edit the wide table by hand",
   "When a job rebuilds the wide table from a single source of truth",
   "When the source has no keys"
  ],
  "answer": 1,
  "why": "Repetition is safe if it is controlled. Hand edits bring the anomalies straight back."
 }
]
```

```cards
[
 {
  "q": "What is normalization?",
  "a": "Splitting tables so each fact is stored once, in the table it belongs to."
 },
 {
  "q": "State 1NF in one line.",
  "a": "One value per cell, no lists or repeating groups, and rows identified by a key."
 },
 {
  "q": "State 2NF in one line.",
  "a": "1NF, and every non-key column depends on the whole key, not part of it."
 },
 {
  "q": "State 3NF in one line.",
  "a": "2NF, and no non-key column depends on another non-key column."
 },
 {
  "q": "What is a composite key?",
  "a": "A key made of more than one column, such as order_id plus product_id."
 },
 {
  "q": "What is denormalization?",
  "a": "Storing some facts more than once, on purpose and under control, to make reads easier."
 },
 {
  "q": "Name the three anomalies.",
  "a": "Update, insert and delete."
 }
]
```

## Sources

- [PostgreSQL: Constraints, including primary and foreign keys](https://www.postgresql.org/docs/current/ddl-constraints.html)
- [Microsoft: Database normalization description](https://learn.microsoft.com/en-us/office/troubleshoot/access/database-normalization-description)
- [Snowflake: Overview of constraints](https://docs.snowflake.com/en/sql-reference/constraints-overview)
- [SQLite: Foreign key support](https://www.sqlite.org/foreignkeys.html)
