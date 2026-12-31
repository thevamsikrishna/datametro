---
title: Data quality checks
level: intermediate
minutes: 35
summary: Turn vague worries about bad data into concrete checks, and decide which failures should stop a pipeline.
---

## The problem

Every task in last night's pipeline is green. In the morning the finance manager asks why revenue has doubled.

A source system had sent each order twice. The pipeline read the file, joined it, summed it and wrote it, all without a single error. A computer does not find it strange that sales doubled overnight. A person does.

A pipeline can be **technically successful and still wrong**. Data quality checks teach the pipeline some of what that finance manager knows.

## What "good data" means

Quality sounds vague. Splitting it into questions makes it something you can test:

| Dimension | Question | Example check |
|---|---|---|
| Completeness | Is anything missing? | `amount` is never null |
| Uniqueness | Is anything repeated? | One row for each `order_id` |
| Validity | Are values allowed? | `status` is one of four words |
| Consistency | Do tables agree? | Each order's customer exists |
| Freshness | Is it recent? | Newest row is less than 2 hours old |
| Volume | Is the amount normal? | Row count is close to the usual level |
| Accuracy | Does it match reality? | The total equals the bank's figure |

Accuracy is the hardest, because you need a second source to compare with. That is why reports for finance are **reconciled** against another system.

## Where to check

```flow
{"title":"Checks along the pipeline","nodes":[{"id":"src","label":"Source file","col":0,"row":0,"detail":"You cannot control it, but you can agree on a **data contract**: the columns, types and rules the source promises to keep."},{"id":"c1","label":"Check on arrival","col":1,"row":0,"detail":"Is the file there, not empty, with the expected columns? This is the cheapest place to find problems."},{"id":"st","label":"Staging table","col":2,"row":0,"detail":"Build the new data here first. Users do not see it yet."},{"id":"c2","label":"Check before publish","col":3,"row":0,"detail":"Keys, nulls, allowed values, totals. If an important check fails, the old table stays in place."},{"id":"pub","label":"Published table","col":4,"row":0,"detail":"Users only ever see data that passed the checks."},{"id":"mon","label":"Ongoing monitoring","col":4,"row":1,"detail":"Freshness and volume, measured on a schedule. It also finds the case where the pipeline did not run at all."}],"edges":[["src","c1"],["c1","st"],["st","c2"],["c2","pub","only if passed"],["pub","mon"]]}
```

The pattern in the middle is called **write, audit, publish**. Write to a place nobody reads, check it there, and make it visible only after it passed. If you check *after* publishing, users see the bad data before you do.

## Worked example

A useful rule is: **write each check as a query that returns the bad rows**. No rows means the check passed, and any rows show you exactly what to look at.

```python
import sqlite3
db = sqlite3.connect(":memory:")
db.executescript("""
CREATE TABLE customers (customer_id INT);
INSERT INTO customers VALUES (1), (2), (3);
CREATE TABLE orders (order_id INT, customer_id INT, amount REAL, status TEXT, order_date TEXT);
INSERT INTO orders VALUES
 (101, 1, 250.0, 'paid',    '2026-03-01'), (102, 2, 80.0,  'paid',    '2026-03-01'),
 (102, 2, 80.0,  'paid',    '2026-03-01'), (103, 9, 40.0,  'shipped', '2026-03-01'),
 (104, 3, NULL,  'paid',    '2026-03-01'), (105, 3, -15.0, 'PAID',    '2026-03-01');
""")
# Each query returns the BAD rows, so zero rows means pass.
checks = [
 ("order_id is unique",      "error", "SELECT order_id FROM orders GROUP BY order_id HAVING COUNT(*) > 1"),
 ("amount is not null",      "error", "SELECT order_id FROM orders WHERE amount IS NULL"),
 ("amount is not negative",  "error", "SELECT order_id FROM orders WHERE amount < 0"),
 ("status is known",         "warn",  "SELECT order_id FROM orders WHERE status NOT IN ('paid', 'shipped')"),
 ("customer exists",         "warn",  "SELECT order_id FROM orders o WHERE NOT EXISTS "
                                      "(SELECT 1 FROM customers c WHERE c.customer_id = o.customer_id)"),
 ("at least 5 rows arrived", "error", "SELECT COUNT(*) FROM orders HAVING COUNT(*) < 5"),
]
failed = False
for name, level, sql in checks:
    bad = [r[0] for r in db.execute(sql)]
    print(f"{'PASS' if not bad else level.upper():<5} {name:<24} {bad or ''}")
    failed |= bool(bad) and level == "error"
print("publish" if not failed else "stop: keep yesterday's table")
```

```output
ERROR order_id is unique       [102]
ERROR amount is not null       [104]
ERROR amount is not negative   [105]
WARN  status is known          [105]
WARN  customer exists          [103]
PASS  at least 5 rows arrived  
stop: keep yesterday's table
```

Order 102 appears twice, 104 has no amount, and 105 is negative. The last two findings are only warnings: a status in capital letters and an unknown customer. The program refuses to publish, so readers still have yesterday's table. That is old, but right.

Note the last check, the number of rows. Without it, an empty table would pass all the others, because an empty table has no bad rows.

## Stop, warn or set aside

For each check, decide in advance what happens when it fails:

- **Stop** when wrong data does harm: duplicate keys, missing amounts, an empty load.
- **Warn** when the data can still be used: a new status value, a few unknown customers.
- **Set aside** single bad rows in a **quarantine** table and load the rest. Good for large feeds where 5 of a million rows are broken. Watch the size of that table, or it becomes a hidden loss.

If everything stops the pipeline, people soon switch the checks off. If everything only warns, nobody reads the warnings. For each "stop" check, ask: would I accept being called at night for this?

Exact limits are often too strict. "No more than 0.5% of orders without a customer" is more useful than "none".

## Tools

You can go far with SQL. Tools add a library of ready checks, reports and history.

**dbt** has data tests next to the model:

```yaml
models:
  - name: orders
    columns:
      - name: order_id
        data_tests:
          - unique
          - not_null
      - name: status
        data_tests:
          - accepted_values:
              arguments:                 # dbt 1.10.5 and later
                values: ['paid', 'shipped', 'cancelled']
              config:
                severity: warn
      - name: customer_id
        data_tests:
          - relationships:
              arguments:
                to: ref('customers')
                field: customer_id
```

`dbt build` runs models and tests in order, and skips the models that depend on a failed one. That is a gate between steps for free.

Other choices:

- **Great Expectations**: a Python library where each check is an "expectation".
- **Soda**: checks and data contracts written in YAML.
- **AWS Glue Data Quality**: rules in a small language called DQDL.
- **Databricks**: expectations in its declarative pipelines that can warn, drop rows or fail the update.
- **Dagster**: asset checks, which can block later assets.

Choose the one closest to where your data is built. A simple check that runs each night beats a powerful platform that nobody set up.

## In production

Begin small. For each important table: the key is unique and not null, the row count is above a minimum, and the data is fresh. These three are cheap and catch many common problems. Then add one check after each incident, so the same problem cannot return unseen.

Compare with history as well as fixed limits. A load of 12,000 rows may pass "more than 0", but if the last ten Mondays had about 50,000, something is wrong. Compare with the same weekday, since weekends often differ.

Reconcile with the source each day: count rows and sum one amount on both sides, and store the difference. It is dull work, and it is what auditors ask for.

Store the results of every check in a table. After a month you can show which sources cause most trouble and talk to their owners with facts. That talk is often what really improves quality, because errors are best fixed where they are made.

> **Interview:** "How do you ensure data quality?" Give a structure: checks on arrival, checks before publishing, monitoring after. Then name the action for each: stop, set aside or warn.

## Common mistakes

- **Checking after publishing.** Symptom: users report errors before your alert does. Fix: test the staging table, then publish.
- **No volume check.** Symptom: an empty table passes all tests. Fix: add a minimum row count.
- **Everything is critical.** Symptom: people ignore or disable the checks. Fix: give each check a level and an owner.
- **Hiding problems with `COALESCE(amount, 0)`.** Symptom: totals are too low and nothing complains. Fix: check for nulls first, and replace them only by agreement.
- **Removing duplicates without asking why.** Symptom: `DISTINCT` everywhere and a slow pipeline. Fix: find where the repeats start and correct the load.

## Practice

```exercise
{"task":"Write a check, as a query that returns bad rows, for this rule: an order may not be shipped before it was paid. The table is `orders(order_id, paid_at, shipped_at)`. What about orders shipped without any payment time?","hint":"Comparing with NULL gives neither true nor false, so handle it on its own.","solution":"SELECT order_id, paid_at, shipped_at\nFROM orders\nWHERE shipped_at < paid_at\n   OR (shipped_at IS NOT NULL AND paid_at IS NULL);\n-- Without the second condition, orders shipped with no payment pass,\n-- because `shipped_at < NULL` is unknown and the row is filtered out.","lang":"sql"}
```

```exercise
{"task":"For a daily `payments` table, list five checks with a level (stop or warn) and the reason.","hint":"Use the table of dimensions: uniqueness, completeness, volume, freshness, accuracy.","solution":"1. payment_id is unique: stop, duplicates count money twice.\n2. amount is not null and above 0: stop, the totals would be wrong.\n3. Row count within 50% of the same weekday's average: warn, holidays are real.\n4. Newest payment is under 24 hours old: stop, otherwise we publish an old day as new.\n5. Daily sum equals the payment provider's report within 0.1%: stop for finance, warn for others.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Why check a staging table before publishing?","options":["Staging tables are faster","Users never see data that failed the checks","It saves storage"],"answer":1,"why":"This is write, audit, publish. Checks after publishing only tell you that users have already seen bad data."},{"q":"An empty table passes unique, not null and allowed values. Why?","options":["The tests are broken","Empty tables are always correct","No rows means no bad rows, so a volume check is needed"],"answer":2,"why":"These tests look for bad rows. Only a minimum row count notices that all rows are missing."},{"q":"Three rows of two million have an invalid postcode. What is a sensible action?","options":["Set these rows aside, load the rest and warn","Stop the whole pipeline","Delete the source file"],"answer":0,"why":"The damage is tiny and the rest is useful. Stopping would hurt users more than the error does."},{"q":"Which check finds that the pipeline did not run at all?","options":["Uniqueness inside the pipeline","A freshness check outside the pipeline","An allowed values test"],"answer":1,"why":"Checks inside a pipeline do not run when it does not start. A separate schedule sees that the table is old."},{"q":"What does reconciliation test?","options":["Whether the totals agree with another trusted source","Whether column names are correct","How fast the query is"],"answer":0,"why":"It compares counts and sums with a second system, which is the practical way to test accuracy."}]
```

```cards
[{"q":"What is write, audit, publish?","a":"Write to a hidden place, check it there, and show it to users only if it passed."},{"q":"How should a check query be written?","a":"It returns the bad rows. Zero rows means it passed."},{"q":"What is a quarantine table?","a":"A place for rejected rows, so the good rows can load and the bad ones can be examined."},{"q":"Three checks to begin with?","a":"The key is unique and not null, a minimum row count, and freshness."},{"q":"What is a data contract?","a":"An agreement with the producer about columns, types and rules, checked automatically."},{"q":"Four built-in dbt data tests?","a":"unique, not_null, accepted_values and relationships."},{"q":"What is reconciliation?","a":"Comparing counts and sums with the source or another trusted system."}]
```

## Sources

- [dbt: data tests](https://docs.getdbt.com/docs/build/data-tests)
- [Great Expectations: try GX Core](https://docs.greatexpectations.io/docs/core/introduction/try_gx)
- [Dagster: asset checks](https://docs.dagster.io/guides/test/asset-checks)
- [AWS Glue Data Quality: DQDL reference](https://docs.aws.amazon.com/glue/latest/dg/dqdl.html)
