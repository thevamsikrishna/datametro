---
title: Tables, changes and transactions
level: intermediate
minutes: 40
summary: Create tables with rules that protect the data, change rows safely, and use transactions so that a failure never leaves half a job.
---

## The problem

A nightly job moves money between two accounts. It takes 500 from the first account, and then the server restarts. The second account never receives anything. In the morning 500 is missing, and nothing in the logs says so.

A second story: someone runs `DELETE FROM orders` and forgets the `WHERE`. A third: a job loads an amount of `-1200` because of a sign error, and it sits in reports for weeks.

All three have the same cure. Define the table so that bad data is refused, and group changes so that they succeed or fail *together*.

## Two families of statements

- **DDL** (data definition language) changes the structure: `CREATE`, `ALTER`, `DROP`.
- **DML** (data manipulation language) changes the rows: `INSERT`, `UPDATE`, `DELETE`, `MERGE`.

## Create a table with rules

A **constraint** is a rule the database checks on every change.

```sql
DROP TABLE IF EXISTS transfers;
DROP TABLE IF EXISTS accounts;
CREATE TABLE accounts (
  account_id INTEGER PRIMARY KEY,
  owner      TEXT    NOT NULL,
  email      TEXT    UNIQUE,
  balance    INTEGER NOT NULL DEFAULT 0 CHECK (balance >= 0)
);
CREATE TABLE transfers (
  transfer_id INTEGER PRIMARY KEY,
  account_id  INTEGER NOT NULL REFERENCES accounts (account_id),
  amount      INTEGER NOT NULL,
  created_at  TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP
);
```

- `PRIMARY KEY`: unique and never missing. It identifies the row.
- `NOT NULL`: a value is required.
- `UNIQUE`: no two rows share a value.
- `CHECK`: any condition you like.
- `REFERENCES`: a foreign key. The account must exist.
- `DEFAULT`: the value used when you do not give one.

Choose types with care. Use `DECIMAL(12,2)` (also called `NUMERIC`) or whole cents for money, never a floating-point type, because floats cannot hold 0.1 exactly. Keep ids such as phone numbers and postcodes as text: they may start with 0, and you never add them up.

## Insert, update, delete

(The runner script is in [SELECT, filter and sort](#/02-sql/01-select-filter-sort).)

```sql
INSERT INTO accounts (account_id, owner, email, balance) VALUES
  (1, 'Asha', 'asha@mail.com', 1000),
  (2, 'Ravi', 'ravi@mail.com', 200),
  (3, 'Meera', NULL, 0);

UPDATE accounts SET balance = balance + 50 WHERE account_id = 3;

DELETE FROM accounts WHERE owner = 'Meera' AND balance < 10;

SELECT * FROM accounts;
```

```output
account_id  owner  email          balance
----------  -----  -------------  -------
1           Asha   asha@mail.com  1000
2           Ravi   ravi@mail.com  200
3           Meera  NULL           50
```

The delete removed nothing, because Meera now has 50. Always name the columns in `INSERT`. If someone adds a column later, a list-free insert breaks or puts values in the wrong place.

Two very useful forms create rows from a query: `INSERT INTO target (...) SELECT ...` appends, and `CREATE TABLE new_table AS SELECT ...` (called **CTAS**) builds a new table.

Now try to break a rule:

```sql
UPDATE accounts SET balance = balance - 500 WHERE account_id = 2;
```

```output
Error: CHECK constraint failed: balance >= 0
```

The database refused. (With the lesson's Python runner you see a traceback that ends with this message.) The bug was stopped at the door instead of being found in a report.

## Transactions: all or nothing

A **transaction** groups statements into one unit. `BEGIN` starts it. `COMMIT` makes all changes permanent. `ROLLBACK` cancels all of them.

```sql
BEGIN;
UPDATE accounts SET balance = balance - 300 WHERE account_id = 1;
UPDATE accounts SET balance = balance + 300 WHERE account_id = 2;
SELECT owner, balance FROM accounts ORDER BY account_id;
ROLLBACK;
SELECT owner, balance FROM accounts ORDER BY account_id;
```

```output
owner  balance
-----  -------
Asha   700
Ravi   500
Meera  50

owner  balance
-----  -------
Asha   1000
Ravi   200
Meera  50
```

Inside the transaction the money had moved. After the rollback it is as if nothing happened. If the server had crashed in the middle, the result would be the same.

```steps
{"title":"A safe transfer","steps":[{"title":"BEGIN","text":"The database starts to record a unit of work."},{"title":"Take 300 from account 1","text":"Your session sees 700. Other sessions still see 1000."},{"title":"Add 300 to account 2","text":"If this fails, for example because the account is closed, you go to ROLLBACK."},{"title":"Check","text":"Compare the totals before and after. A transfer must not change the sum."},{"title":"COMMIT","text":"Both changes become visible to everybody at the same moment and survive a crash."}]}
```

The guarantees have a name, **ACID**:

- **Atomic**: all of it or none of it.
- **Consistent**: the rules (constraints) hold before and after.
- **Isolated**: work running at the same time does not see your half-finished state.
- **Durable**: after a commit, a crash does not lose it.

## What others see: isolation

When two sessions work at the same time, strange things can happen. Two jobs read a balance of 1000, both take 300, and both write 700. One withdrawal is lost.

**Isolation levels** say how much protection you get. PostgreSQL's default, *read committed*, never shows uncommitted changes, but two identical queries in one transaction may give different answers if somebody commits in between. *Repeatable read* gives the transaction one stable picture. *Serializable* behaves as if transactions ran one after another, and may ask you to retry. Higher levels are safer and cost more.

For the lost withdrawal, the simple fix is to let the database do the arithmetic, `SET balance = balance - 300`, rather than reading the value, calculating in Python and writing it back.

## Replace a table without a gap

A classic job empties a table and fills it again. If it fails halfway, users see an empty report. Do it in one transaction, or build first and swap at the end:

```sql
DROP TABLE IF EXISTS report_new;
CREATE TABLE report_new AS SELECT owner, balance FROM accounts WHERE balance > 100;
SELECT COUNT(*) AS rows_built FROM report_new;

BEGIN;
DROP TABLE IF EXISTS report;
ALTER TABLE report_new RENAME TO report;
COMMIT;
SELECT * FROM report ORDER BY owner;
```

```output
rows_built
----------
2

owner  balance
-----  -------
Asha   1000
Ravi   200
```

This works because SQLite and PostgreSQL allow DDL inside a transaction. **Snowflake does not**: every DDL statement is its own transaction, and it commits any open one first. There you use `CREATE OR REPLACE TABLE ... AS SELECT`, which replaces the table in one step, or `ALTER TABLE a SWAP WITH b`. BigQuery also supports `CREATE OR REPLACE TABLE`.

## In production

- **Warehouses often do not enforce keys.** Snowflake enforces `NOT NULL` and `CHECK` on standard tables, but not primary, unique or foreign keys. BigQuery does not enforce primary and foreign keys, and warns that queries can return wrong results if the data breaks a declared key. So duplicates are *your* job: test for them after each load.
- **Load in bulk.** Thousands of single `INSERT` statements are very slow in a column-based warehouse. Write a file and use the bulk command (`COPY INTO` in Snowflake, `COPY` in Redshift and PostgreSQL, load jobs in BigQuery).
- **Keep transactions short.** In a live application database, a long transaction holds locks and makes others wait. Change big tables in batches, for example one day at a time.
- **`TRUNCATE` empties a table quickly** compared with a `DELETE` without `WHERE`. Whether you can roll it back depends on the database.
- **Change structures in small, compatible steps.** Add a new column that may be NULL, fill it, switch the readers, and only then drop the old one.

> **Tip:** Before an `UPDATE` or `DELETE`, run a `SELECT COUNT(*)` with the same `WHERE`. If the number surprises you, stop.

## Common mistakes

- **Every row changed.** The `WHERE` was missing. Work inside `BEGIN`, check the row count, then `COMMIT` or `ROLLBACK`.
- **My changes are gone.** You never committed. Many database drivers, including Python's, start a transaction for you.
- **Another job is stuck, waiting.** An open transaction holds a lock. Find the idle session and close it.
- **Money totals are off by a cent.** Amounts are stored as floats. Use a decimal type.
- **A rollback did not bring the table back.** The database commits DDL by itself. Check this before you rely on it.

## Practice

```exercise
{"task":"Move 300 from Asha (1) to Ravi (2), record two rows in `transfers` (-300 and +300), and commit. Then show the balances and check that the transfers sum to 0.","hint":"Four changes between `BEGIN` and `COMMIT`, then two SELECT statements.","solution":"BEGIN;\nUPDATE accounts SET balance = balance - 300 WHERE account_id = 1;\nUPDATE accounts SET balance = balance + 300 WHERE account_id = 2;\nINSERT INTO transfers (account_id, amount) VALUES (1, -300), (2, 300);\nCOMMIT;\nSELECT owner, balance FROM accounts ORDER BY account_id;\nSELECT SUM(amount) AS must_be_zero FROM transfers;\n\n-- Output:\n-- owner  balance\n-- -----  -------\n-- Asha   700\n-- Ravi   500\n-- Meera  50\n--\n-- must_be_zero\n-- ------------\n-- 0","lang":"sql"}
```

```exercise
{"task":"Create a table `products` where the name is required, the SKU is unique, the price cannot be negative and the status can only be `active` or `retired`, with `active` as default. Insert one good row and then one with the status `gone`.","hint":"`CHECK (status IN (...))` limits a column to a list. The second insert should be refused.","solution":"CREATE TABLE products (\n  product_id INTEGER PRIMARY KEY,\n  sku        TEXT NOT NULL UNIQUE,\n  name       TEXT NOT NULL,\n  price      NUMERIC NOT NULL CHECK (price >= 0),\n  status     TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','retired'))\n);\nINSERT INTO products (sku, name, price) VALUES ('KB-1', 'Keyboard', 1499);\nINSERT INTO products (sku, name, price, status) VALUES ('MS-1', 'Mouse', 599, 'gone');\nSELECT * FROM products;\n\n-- Output:\n-- Error: CHECK constraint failed: status IN ('active','retired')\n--\n-- product_id  sku   name      price  status\n-- ----------  ----  --------  -----  ------\n-- 1           KB-1  Keyboard  1499   active","lang":"sql"}
```

```exercise
{"task":"Add a column `tier` to `accounts`. Fill it with `gold` for balances of 500 or more and `basic` for the rest, in a single UPDATE.","hint":"`ALTER TABLE ... ADD COLUMN`, then `UPDATE ... SET tier = CASE ... END`. Here you do want every row, so there is no WHERE.","solution":"ALTER TABLE accounts ADD COLUMN tier TEXT;\nUPDATE accounts SET tier = CASE WHEN balance >= 500 THEN 'gold' ELSE 'basic' END;\nSELECT owner, balance, tier FROM accounts ORDER BY account_id;\n\n-- Output:\n-- owner  balance  tier\n-- -----  -------  -----\n-- Asha   700      gold\n-- Ravi   500      gold\n-- Meera  50       basic","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"A job runs `BEGIN`, two updates, then crashes before `COMMIT`. What is in the table?","options":["Both updates","Only the first update","Neither update"],"answer":2,"why":"Atomic means all or nothing. Without a commit the database undoes the work when it recovers."},{"q":"Which type should hold a price?","options":["`DECIMAL(12,2)`","`FLOAT`","`VARCHAR`"],"answer":0,"why":"Floats cannot represent 0.1 exactly, so sums drift. Text cannot be added at all."},{"q":"You declare a primary key on a standard Snowflake table and insert the same key twice. What happens?","options":["The second insert fails","Both rows are stored","The first row is replaced"],"answer":1,"why":"Snowflake records the key but does not enforce it on standard tables. You need your own duplicate test."},{"q":"Which statement is DDL?","options":["`INSERT`","`UPDATE`","`ALTER TABLE`"],"answer":2,"why":"DDL changes structure. INSERT and UPDATE change rows, so they are DML."},{"q":"What does \"isolated\" in ACID mean?","options":["The database is on its own server","Sessions running at the same time do not see each other's unfinished work","Data is encrypted"],"answer":1,"why":"How strict this is depends on the isolation level."}]
```

```cards
[{"q":"DDL or DML: CREATE, UPDATE, DROP, MERGE?","a":"DDL, DML, DDL, DML."},{"q":"What does ACID stand for?","a":"Atomic, consistent, isolated, durable."},{"q":"What does CTAS do?","a":"`CREATE TABLE ... AS SELECT` creates a table from a query result."},{"q":"What is a constraint?","a":"A rule the database checks on each change, such as NOT NULL, UNIQUE, CHECK or a foreign key."},{"q":"Safest way to run a manual UPDATE?","a":"BEGIN, count the rows with the same WHERE, update, check the result, then COMMIT or ROLLBACK."},{"q":"How do you refresh a table without an empty moment?","a":"Build a new table, check it, then swap it in one atomic step."},{"q":"Does Snowflake let you roll back DDL?","a":"No. Each DDL statement is its own transaction and commits any open one first."}]
```

## Sources

- [PostgreSQL: constraints](https://www.postgresql.org/docs/current/ddl-constraints.html)
- [PostgreSQL tutorial: transactions](https://www.postgresql.org/docs/current/tutorial-transactions.html)
- [PostgreSQL: transaction isolation](https://www.postgresql.org/docs/current/transaction-iso.html)
- [Snowflake: transactions](https://docs.snowflake.com/en/sql-reference/transactions)
- [Snowflake: constraints overview](https://docs.snowflake.com/en/sql-reference/constraints-overview)
- [BigQuery: primary and foreign keys](https://docs.cloud.google.com/bigquery/docs/primary-foreign-keys)
