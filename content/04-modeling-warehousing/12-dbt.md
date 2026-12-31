---
title: dbt: tested SQL transformations
level: pro
minutes: 55
summary: Build a dbt project with models, tests, snapshots and incremental tables, and run it safely in a team with CI.
---

## The problem

Kettle Lane's warehouse is fed by 60 SQL scripts in a shared folder. A scheduler runs them in an order that one person remembers. `daily_sales_v3_final.sql` reads a table that some other script makes. Nobody knows which.

On Monday a source sends duplicate customers. Every sales total for the week is too high. No script failed. The finance director found it on Thursday.

SQL that runs a business needs what other software already has: version control, a known order, tests, documentation and a safe way to change things. **dbt** (data build tool) brings these to SQL. You write `SELECT` statements. dbt works out the order, creates the tables and views in your warehouse, and tests the results.

dbt does only the T in ELT. It does not extract or load. The data must already be in the warehouse.

## Versions: read this first

dbt has two generations, and the names have changed, so older articles can confuse you:

- **dbt v2** is the current generation, with an engine rewritten in Rust. The package is simply `dbt`. It works with Snowflake, Databricks, BigQuery, Redshift and DuckDB, while Spark is in preview and ClickHouse in beta.
- **dbt v1** is the original Python version, known as dbt Core. It is still maintained and is what you will find in many companies. It has one Python package per platform, such as `dbt-postgres`.

The project files are nearly the same in both. Version 2 is stricter: a misspelled setting in YAML is an error. Differences are marked below.

The dbt files and commands in this lesson were checked against the dbt documentation but not run here.

## The central idea: ref

A **model** is one `.sql` file with one `SELECT`. The file name becomes the table or view name. You never write `CREATE TABLE`, and you never write the name of another model's table. You write `ref`.

```sql
-- models/marts/fct_sales.sql
select
    l.order_id,
    l.product_id,
    o.customer_id,
    o.ordered_at,
    l.quantity * l.unit_price as amount
from {{ ref('stg_shop__order_lines') }} l
join {{ ref('stg_shop__orders') }} o on o.order_id = l.order_id
```

The double braces are **Jinja**, a small template language. `ref` does two jobs. It fills in the right schema, so the same code runs in your own test area and in production. And it tells dbt that this model depends on those two. From all the `ref` calls dbt draws a graph, a **DAG**, and runs everything in the right order. The person who remembered the order can go on holiday.

```flow
{
 "title": "A small dbt project",
 "nodes": [
  {
   "id": "src",
   "label": "source: raw shop",
   "col": 0,
   "row": 1,
   "detail": "Tables loaded by another tool. Declared in YAML, so dbt can check how fresh they are."
  },
  {
   "id": "stgo",
   "label": "stg_shop__orders",
   "col": 1,
   "row": 0,
   "detail": "Staging. One model per source table: rename, set types, nothing more. Usually a view."
  },
  {
   "id": "stgl",
   "label": "stg_shop__order_lines",
   "col": 1,
   "row": 1,
   "detail": "Staging. The only layer that reads sources directly."
  },
  {
   "id": "stgc",
   "label": "stg_shop__customers",
   "col": 1,
   "row": 2,
   "detail": "Staging. A duplicate customer is caught here by a unique test."
  },
  {
   "id": "snap",
   "label": "customers_snapshot",
   "col": 2,
   "row": 2,
   "detail": "Snapshot. Keeps history of customer changes as a type 2 table."
  },
  {
   "id": "fct",
   "label": "fct_sales",
   "col": 2,
   "row": 0,
   "detail": "Mart. One row per product per order. Often incremental, because it is large."
  },
  {
   "id": "dim",
   "label": "dim_customers",
   "col": 3,
   "row": 2,
   "detail": "Mart. One row per customer: the current version, taken from the snapshot. The history stays in the snapshot for reports that need it."
  },
  {
   "id": "rep",
   "label": "daily_sales",
   "col": 3,
   "row": 0,
   "detail": "A small summary for the dashboard."
  }
 ],
 "edges": [
  [
   "src",
   "stgo",
   "source()"
  ],
  [
   "src",
   "stgl"
  ],
  [
   "src",
   "stgc"
  ],
  [
   "stgo",
   "fct",
   "ref()"
  ],
  [
   "stgl",
   "fct",
   "ref()"
  ],
  [
   "stgc",
   "snap",
   "ref()"
  ],
  [
   "snap",
   "dim",
   "ref()"
  ],
  [
   "fct",
   "rep",
   "ref()"
  ]
 ]
}
```

Three folders are the common layout. **Staging** cleans one source table each. **Intermediate** holds shared steps. **Marts** hold the facts and dimensions people use. It matches the [medallion](#/04-modeling-warehousing/07-medallion) idea.

## Materializations

A **materialization** is how dbt stores a model:

| Kind | What dbt makes | Use for |
|---|---|---|
| `view` | A saved query, always fresh | Staging, light logic |
| `table` | A table rebuilt on each run | Marts of modest size |
| `incremental` | A table that only gets new or changed rows | Large facts |
| `ephemeral` | Nothing, the SQL is pasted into the models that use it | Tiny helpers |

There is also `materialized_view`, on platforms that support it. Start with views and tables. Move to incremental only when a rebuild becomes too slow or too expensive, because it adds state and therefore bugs.

## Tests

A **data test** is a query that looks for bad rows. No rows means pass. Four come built in, and you add them in YAML.

```yaml
# models/marts/_marts.yml
models:
  - name: fct_sales
    description: One row per product per order.
    columns:
      - name: order_id
        data_tests:
          - not_null
      - name: customer_id
        data_tests:
          - relationships:
              arguments:            # needs v1.10.5 or later, required in v2
                to: ref('dim_customers')
                field: customer_id
```

The others are `unique` and `accepted_values`. In older projects you will see `tests:` in place of `data_tests:`, and `to:` without `arguments:`.

There is no magic here. This is close to what those tests run, tried in SQLite:

```sql
CREATE TABLE dim_customers (customer_id INTEGER, name TEXT);
CREATE TABLE fct_sales (order_id INTEGER, product_id TEXT, customer_id INTEGER, amount INTEGER);
INSERT INTO dim_customers VALUES (7,'Asha'),(8,'Ben'),(8,'Ben');              -- the duplicate from Monday
INSERT INTO fct_sales VALUES (1,'K1',7,60),(2,'P4',8,45),(3,'K1',9,30);       -- customer 9 is unknown

-- unique: dim_customers.customer_id
SELECT customer_id, COUNT(*) AS n FROM dim_customers
WHERE customer_id IS NOT NULL GROUP BY customer_id HAVING COUNT(*) > 1;

-- relationships: fct_sales.customer_id exists in dim_customers
SELECT f.customer_id AS missing FROM fct_sales f
LEFT JOIN dim_customers d ON d.customer_id = f.customer_id
WHERE f.customer_id IS NOT NULL AND d.customer_id IS NULL;

-- what the duplicate does to revenue
SELECT (SELECT SUM(amount) FROM fct_sales WHERE customer_id = 8) AS true_sales,
       (SELECT SUM(f.amount) FROM fct_sales f JOIN dim_customers d ON d.customer_id = f.customer_id
        WHERE f.customer_id = 8) AS reported_sales;
```

```output
customer_id | n
------------+--
8           | 2

missing
-------
9

true_sales | reported_sales
-----------+---------------
45         | 90
```

One line of YAML would have stopped Monday's problem before any dashboard saw it.

A **unit test** is different. It checks your *logic* using small made-up inputs, before real data is involved. Use it for tricky rules: refunds, time zones, discounts.

```yaml
unit_tests:
  - name: amount_is_quantity_times_price
    model: fct_sales
    given:
      - input: ref('stg_shop__order_lines')
        rows: [{order_id: 1, product_id: K1, quantity: 2, unit_price: 30}]
      - input: ref('stg_shop__orders')
        rows: [{order_id: 1, customer_id: 7}]
    expect:
      rows: [{order_id: 1, amount: 60}]
```

## Incremental models

```sql
-- models/marts/fct_events.sql
{{ config(materialized='incremental', unique_key='event_id',
          incremental_strategy='merge', on_schema_change='append_new_columns') }}

select event_id, customer_id, event_type, event_at, loaded_at
from {{ ref('stg_web__events') }}
{% if is_incremental() %}
where loaded_at >= (select coalesce(max(loaded_at), '1900-01-01') from {{ this }})
{% endif %}
```

```steps
{
 "title": "What dbt does with an incremental model",
 "steps": [
  {
   "title": "First run",
   "text": "The table does not exist, so is_incremental() is false. The filter is left out and every row is loaded.",
   "code": "create table fct_events as select ..."
  },
  {
   "title": "Later runs",
   "text": "The table exists, so the filter is included. {{ this }} means the table itself. Only recent rows are read.",
   "code": "where loaded_at >= (select max(loaded_at) from fct_events)"
  },
  {
   "title": "Combine",
   "text": "With the merge strategy and a unique_key, existing rows are updated and new ones inserted. Without a unique_key, merge just adds rows, and duplicates are possible."
  },
  {
   "title": "Logic changes",
   "text": "Old rows were built with the old logic and are not touched. Rebuild on purpose.",
   "code": "dbt run --select fct_events --full-refresh"
  }
 ]
}
```

The filter has the same dangers as any [watermark](#/04-modeling-warehousing/09-incremental-loads-cdc). Rows that arrive late are missed unless you look back further.

For large tables of events over time there is the `microbatch` strategy. You name the `event_time` column, a start date and a batch size. dbt then builds each day or hour separately, reprocesses the previous batch by default to catch late rows, and can retry only what failed.

## Snapshots

A snapshot builds a [type 2 history](#/04-modeling-warehousing/04-slowly-changing-dimensions) for you.

```yaml
# snapshots/customers.yml   (YAML snapshots need v1.9 or later)
snapshots:
  - name: customers_snapshot
    relation: ref('stg_shop__customers')
    config:
      unique_key: customer_id
      strategy: timestamp          # or: check, with check_cols
      updated_at: updated_at
      hard_deletes: invalidate     # close the row when the source row disappears
```

dbt adds `dbt_valid_from` and `dbt_valid_to`. Remember its limit: it sees only the state at each run. And a snapshot cannot be rebuilt from today's source, so protect that table and back it up.

## Commands you will use daily

```bash
dbt build                              # run and test everything, in order
dbt build --select fct_sales+          # this model and all that depend on it
dbt build --select +fct_sales          # this model and all it needs
dbt test --select dim_customers
dbt source freshness                   # is the raw data late? v2 also has: dbt freshness
dbt docs generate
```

Prefer `dbt build` to `dbt run` followed by `dbt test`. With `build`, a failed test on a model stops the models after it, so bad data does not flow on.

## In production

- **Three environments.** Each developer builds into a personal schema. CI builds into a temporary one. Only the scheduled job writes to production.
- **Test only what changed in CI.** Keep the `manifest.json` from the last production run and compare against it. `--defer` reads unchanged tables from production, so that you need not rebuild them.

```bash
dbt build --select state:modified+ --defer --state path/to/prod-artifacts
```

- **Give tests a severity.** `error` stops the line and `warn` only reports. If everything is an error, people start to ignore red builds.
- **Use contracts on shared models.** `contract: {enforced: true}` with column names and types makes the build fail when someone changes the shape by accident.
- **Know what your platform enforces.** Snowflake enforces `not_null` but not primary keys, so a `unique` test is still needed.
- **Watch the cost of tests.** A test on a billion rows scans them. Limit it with `where` to recent days, and check everything once a week.
- **Something must still run it.** Use the dbt platform's scheduler, or an orchestrator such as [Airflow](#/07-orchestration-quality/02-airflow-basics), so that dbt starts after the loads finish.

> **Interview:** Be ready to explain `ref`, `is_incremental()`, a snapshot against an incremental model, and how `state:modified+` with `--defer` keeps CI fast.

## Common mistakes

- **Writing table names by hand.** Symptom: models run in the wrong order, or a test run reads production. Fix: always `ref` or `source`.
- **No unique test on keys you join on.** Symptom: totals creep up. Fix: `unique` and `not_null` on every primary key, from the first day.
- **Incremental too early.** Symptom: development and production disagree, and nobody knows why. Fix: use tables until the run time hurts.
- **Changing incremental logic without a full refresh.** Symptom: a visible jump in the chart on the day of release. Fix: `--full-refresh`, or a planned backfill.
- **Too much Jinja.** Symptom: nobody can read the model. Fix: plain SQL first. Read the compiled SQL in `target/compiled`.
- **Business rules in staging.** Symptom: one team's filter hides rows from everyone. Fix: staging only renames and sets types.

## Practice

```exercise
{
 "task": "Write a singular test, a file in the tests folder, that fails when daily_sales does not match fct_sales for any day. The columns are daily_sales(day, sales) and fct_sales(ordered_at, amount).",
 "hint": "A test returns the bad rows. Compare both sides per day with a full outer join, so that a missing day is caught too.",
 "solution": "-- tests/assert_daily_sales_matches_fact.sql  (no semicolon at the end)\nwith fact as (\n    select cast(ordered_at as date) as day, sum(amount) as sales\n    from {{ ref('fct_sales') }}\n    group by 1\n)\nselect coalesce(f.day, d.day) as day, f.sales as fact_sales, d.sales as report_sales\nfrom fact f\nfull outer join {{ ref('daily_sales') }} d on d.day = f.day\nwhere coalesce(f.sales, 0) <> coalesce(d.sales, 0)",
 "lang": "sql"
}
```

```exercise
{
 "task": "Declare the raw shop source with one table, orders. Warn if the newest row is older than 12 hours and fail after 24. The load time column is _loaded_at. Use the layout for current versions.",
 "hint": "In current versions, freshness and loaded_at_field both sit under config.",
 "solution": "# models/staging/shop/_shop__sources.yml\nsources:\n  - name: shop\n    schema: raw_shop\n    config:\n      loaded_at_field: _loaded_at\n      freshness:\n        warn_after: {count: 12, period: hour}\n        error_after: {count: 24, period: hour}\n    tables:\n      - name: orders",
 "lang": "yaml"
}
```

```exercise
{
 "task": "Your dbt job takes 3 hours. One model, fct_events, takes 2 hours 20 minutes, because it rebuilds 4 billion rows daily. Events can arrive up to 2 days late. Plan the change, including how to prove that the result is right.",
 "hint": "Which strategy suits events over time? How far back must each run look? How do you compare old and new?",
 "solution": "1. Use microbatch with event_time = event_at, batch_size = day and lookback = 2, so that each run rebuilds today and the two days before.\n2. Set event_time on the staging model too, otherwise each batch scans all of it.\n3. Build it under a new name next to the old model. Compare counts and sums per day for 30 days.\n4. Switch over by renaming, and keep the old table for a week.\n5. Set full_refresh: false, so nobody rebuilds 4 billion rows by accident. Backfill by date range when needed.\n6. Add a weekly check that compares row counts with the source, to catch events later than 2 days.",
 "lang": "text"
}
```

## Check yourself

```quiz
[
 {
  "q": "What does ref do, besides filling in the table name?",
  "options": [
   "It copies the data into your schema",
   "It tells dbt about the dependency, so models run in the right order",
   "It tests the other model"
  ],
  "answer": 1,
  "why": "The graph is built from ref calls. It copies nothing, and tests are declared separately."
 },
 {
  "q": "When does a data test pass?",
  "options": [
   "When the query returns at least one row",
   "When the query returns true",
   "When the query returns no rows"
  ],
  "answer": 2,
  "why": "A test selects the bad rows. An empty result means that nothing is wrong."
 },
 {
  "q": "An incremental model uses merge without a unique_key. What happens?",
  "options": [
   "Rows are only added, so overlaps create duplicates",
   "dbt picks a key by itself",
   "Existing rows are updated by position"
  ],
  "answer": 0,
  "why": "With no key there is nothing to match on, so merge behaves like append."
 },
 {
  "q": "You changed a discount formula in an incremental model. What must you do?",
  "options": [
   "Nothing, dbt updates old rows",
   "Run dbt test",
   "Delete the staging view",
   "Run a full refresh or a backfill"
  ],
  "answer": 3,
  "why": "Rows already in the table keep the old result. Tests may well pass, although history is now a mix of two formulas."
 },
 {
  "q": "Why use dbt build and not dbt run followed by dbt test?",
  "options": [
   "It is the only command that runs tests",
   "A failed test stops the models downstream from being built",
   "It skips slow models"
  ],
  "answer": 1,
  "why": "With run and then test, bad data has already reached the last table by the time a test fails."
 },
 {
  "q": "In CI, what does --defer add to state:modified+?",
  "options": [
   "It delays the job until the night",
   "It skips failed tests",
   "Unchanged parent models are read from production, not rebuilt"
  ],
  "answer": 2,
  "why": "Only the changed models and their children are built. Their unchanged parents already exist in production."
 }
]
```

```cards
[
 {
  "q": "What is dbt?",
  "a": "A tool that turns SELECT statements into tested, documented tables and views in the right order. It does the T in ELT."
 },
 {
  "q": "What is a model?",
  "a": "One SQL file with one SELECT. The file name becomes the table or view name."
 },
 {
  "q": "Data test or unit test?",
  "a": "A data test checks real data after building. A unit test checks logic with made-up inputs."
 },
 {
  "q": "Name four materializations.",
  "a": "View, table, incremental and ephemeral."
 },
 {
  "q": "When is is_incremental() true?",
  "a": "When the model is incremental, its table already exists, and --full-refresh was not given."
 },
 {
  "q": "What is a snapshot?",
  "a": "A type 2 history table that dbt maintains, with dbt_valid_from and dbt_valid_to."
 },
 {
  "q": "What does fct_sales+ select?",
  "a": "fct_sales and everything downstream of it."
 },
 {
  "q": "What is a contract?",
  "a": "Declared column names and types that dbt checks before building the model."
 }
]
```

## Sources

- [dbt: Incremental models](https://docs.getdbt.com/docs/build/incremental-models)
- [dbt: Data tests](https://docs.getdbt.com/docs/build/data-tests)
- [dbt: Unit tests](https://docs.getdbt.com/docs/build/unit-tests)
- [dbt: Snapshots](https://docs.getdbt.com/docs/build/snapshots)
- [dbt: Upgrading to v2](https://docs.getdbt.com/docs/dbt-versions/dbt-upgrade/upgrading-to-v2)
- [dbt: Defer](https://docs.getdbt.com/reference/node-selection/defer)
