---
title: Dataform and data governance
level: advanced
minutes: 45
summary: Build tested, versioned SQL models with Dataform, then control who sees which rows and columns.
---

## The problem

The shop's BigQuery project has 70 scheduled queries. Each was written in the console by somebody, one by one. Two depend on each other but both run at 06:00. Nobody knows which query fills `mart.revenue_final_v2`. Last month a join doubled the revenue, and the finance director found it before the data team did.

There is a second problem. The `customers` table has email addresses, and everybody with access to the dataset can read them.

The first problem is about **building** tables in a controlled way. **Dataform** solves it. The second is about **governance**: knowing what data you have, whether it is right, and who may see it.

## Dataform: SQL as a software project

Dataform is part of BigQuery. You write one file for each table. Dataform finds the order, creates the tables, and runs the tests. If you know [dbt](#/04-modeling-warehousing/12-dbt), the ideas are the same. The main differences: Dataform is built into Google Cloud and works only with BigQuery.

Four things to know:

- A **SQLX** file is a SQL query with a small `config` block on top.
- `${ref("orders")}` means "the table orders". It also tells Dataform that this model needs `orders` first.
- An **assertion** is a test. It is a query that should find no rows.
- A **repository** holds the files and connects to Git. A **release configuration** says which branch is compiled, and a **workflow configuration** says when it runs.

```flow
{"title":"From sources to a trusted table","nodes":[
{"id":"src","label":"raw.orders","col":0,"row":0,"detail":"A **declaration**. Dataform does not build this table. It only knows that it exists, so that the graph is complete."},
{"id":"stg","label":"stg_orders","col":1,"row":0,"detail":"A **view**: correct types, clear names, one row for each order. No business rules yet."},
{"id":"fct","label":"fct_orders","col":2,"row":0,"detail":"An **incremental** table. Each run merges only recent rows, not the full history."},
{"id":"t1","label":"Assertions","col":2,"row":1,"detail":"Tests: order_id is unique, the amount is not negative, the customer exists. Failed rows can be read in a view."},
{"id":"mart","label":"mart_daily_revenue","col":3,"row":0,"detail":"What finance reads. It is built only if the tests before it have passed, because we ask for that in the config."},
{"id":"gov","label":"Row and column rules","col":4,"row":0,"detail":"Decide what each reader sees in the final table."}
],"edges":[["src","stg"],["stg","fct"],["fct","t1","test"],["t1","mart","only if passed"],["fct","mart"],["mart","gov"]]}
```

## Worked example: a revenue model with tests

**The settings**, `workflow_settings.yaml`:

```yaml
defaultProject: shop-prod
defaultLocation: us-central1
defaultDataset: mart
defaultAssertionDataset: dataform_assertions
dataformCoreVersion: 3.1.3
```

**The source**, `definitions/sources/orders.sqlx`:

```sql
config {
  type: "declaration",
  database: "shop-prod",
  schema: "raw",
  name: "orders"
}
```

**The cleaned view**, `definitions/staging/stg_orders.sqlx`:

```sql
config { type: "view", schema: "staging" }

SELECT
  order_id,
  customer_id,
  SAFE_CAST(amount AS NUMERIC) AS amount,
  order_ts,
  updated_at
FROM ${ref("raw", "orders")}
WHERE order_id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) = 1
```

**The main table**, `definitions/marts/fct_orders.sqlx`:

```sql
config {
  type: "incremental",
  uniqueKey: ["order_id"],
  bigquery: {
    partitionBy: "DATE(order_ts)",
    clusterBy: ["customer_id"]
  },
  assertions: {
    uniqueKey: ["order_id"],
    nonNull: ["order_id", "customer_id", "amount"],
    rowConditions: ["amount >= 0"]
  }
}

SELECT order_id, customer_id, amount, order_ts, updated_at
FROM ${ref("stg_orders")}
${when(incremental(),
  `WHERE updated_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 DAY)`)}
```

The first run builds the full table. Later runs read only what changed in the last three days, and **merge** it by `order_id`. The three days are an overlap on purpose. If yesterday's run failed, today's run still picks up its rows. If it is down for longer, run it with *full refresh*.

**The report**, `definitions/marts/mart_daily_revenue.sqlx`:

```sql
config {
  type: "table",
  description: "Revenue per UTC day. Owner: data team. Ready by 07:00.",
  dependOnDependencyAssertions: true
}

SELECT DATE(order_ts) AS day, COUNT(*) AS orders, SUM(amount) AS revenue
FROM ${ref("fct_orders")}
GROUP BY day
```

The line `dependOnDependencyAssertions: true` is easy to forget. Without it, a failed test is reported, but the report is built **anyway**.

> **Tip:** `SAFE_CAST` turns a bad value into NULL instead of stopping. Use it only together with a test for NULL, as here. Alone, it hides errors.

```steps
{"title":"From your change to production","steps":[
{"title":"Work in your own space","text":"A **development workspace** is your copy of the files. Set a schema suffix, so that your test tables do not replace the real ones."},
{"title":"Compile","text":"Dataform turns SQLX into plain SQL and shows the graph. Errors such as a missing ref appear here, before any query runs."},
{"title":"Review","text":"Push the change and open a pull request. A second person reads the SQL and the tests."},
{"title":"Release","text":"The release configuration compiles the main branch. The workflow configuration runs it at a fixed time, with its own service account."},
{"title":"Watch","text":"Send an alert when a run fails. If a run is still going when the next one is due, the next one is skipped."}
]}
```

## Governance: who may see what

BigQuery has three levels. Use the simplest one that is enough.

| Level | Tool | Example |
| --- | --- | --- |
| Table or dataset | IAM role, or an authorized view | Finance reads `mart`, nobody else |
| Column | Policy tag, with or without masking | Only support sees the real email |
| Row | Row access policy | A regional manager sees only the own region |

**Rows.** One statement:

```sql
CREATE ROW ACCESS POLICY west_managers
ON `shop-prod.mart.store_revenue`
GRANT TO ("group:west-managers@example.com")
FILTER USING (region = "West");
```

Be careful: as soon as a table has one row policy, everybody who is in no policy sees **zero rows**. There is no error. So add a policy for your pipelines and for finance (`FILTER USING (TRUE)`) at the same time.

**Columns.** Create a taxonomy with a **policy tag**, for example `personal > email`, and put it on the column. People without the *Fine-Grained Reader* role get an error when they select it. With a **masking rule**, they get a changed value instead, such as an empty text or a hash (SHA-256). A hash still allows counting and joining. In Dataform you set the tag in the config, so that it stays when the table is built again:

```sql
config {
  type: "table",
  columns: {
    email: {
      description: "Customer email. Personal data.",
      bigqueryPolicyTags: ["projects/shop-prod/locations/us-central1/taxonomies/123/policyTags/456"]
    }
  }
}
```

> **Warning:** A hash of an email is not anonymous. Somebody who has a list of emails can hash them and compare. Treat it as personal data.

## Finding and trusting data: Knowledge Catalog

**Knowledge Catalog** (formerly Dataplex Universal Catalog) collects facts about your data. It gives you search over all tables, business terms, owners, **lineage** (which table was made from which) and data quality scans. Only the name changed: the API, the commands and the roles still say `dataplex`.

Lineage answers two questions every week. *This number is wrong, where does it come from?* And *I want to change this column, who will notice?*

Start small. Give the ten most used tables an owner, one sentence of description, and one quality rule. A catalog with 4,000 empty entries helps nobody.

## In production

**Two service accounts.** The scheduled run uses its own account, which can write to `staging` and `mart`. People can read the results but not write to them.

**Tests that matter.** Test keys, missing values, allowed values and totals against the source. Decide for each test whether it blocks or only warns. See [Data quality](#/07-orchestration-quality/06-data-quality).

**Keep raw data out of reach.** Rules on the final table do not help if the same person can read `raw.customers`. Check every copy, including exports.

**Test access as the reader.** Row policies fail silently. Run a query as a member of each group before you announce them.

**Check your edition.** Some security features, such as masking, need certain BigQuery editions. Look at the current table before you design around them.

> **Interview:** "Analysts need customer data without seeing emails. What do you do?" Column policy with a hash mask, access only to the final dataset and not to raw, and a test with a real analyst account. Add lineage to find other copies.

## Common mistakes

- **Tests that stop nothing.** Symptom: the assertion is red, and the report shows wrong numbers. Fix: `dependOnDependencyAssertions: true`.
- **Table names written by hand.** Symptom: models run in the wrong order. Fix: use `ref()` everywhere, and declarations for sources.
- **An incremental filter without overlap.** Symptom: late rows are missing for ever. Fix: read a few days again and merge by key.
- **The first row policy.** Symptom: a pipeline suddenly reads zero rows. Fix: add a policy for each reader before or together with the first one.
- **Editing the table in the console.** Symptom: the change is gone the next morning. Fix: change the file, not the table.

## Practice

```exercise
{"task":"Write a Dataform assertion file that finds orders whose customer does not exist in dim_customers. Then say how the report can be stopped when it fails.","hint":"An assertion passes if the query gives no rows. Look for orders with no match on the other side.","solution":"config { type: \"assertion\", name: \"orders_have_customer\" }\n\nSELECT o.order_id, o.customer_id\nFROM ${ref(\"fct_orders\")} AS o\nLEFT JOIN ${ref(\"dim_customers\")} AS c USING (customer_id)\nWHERE c.customer_id IS NULL\n\n-- In mart_daily_revenue.sqlx, add to the config:\n--   dependencies: [\"orders_have_customer\"]\n-- This standalone assertion is then a direct dependency of the report.","lang":"sql"}
```

```exercise
{"task":"Regional managers may see only their own region in mart.store_revenue. The finance group sees everything. The service account of the dashboard needs all rows too. Write the policies for the region East.","hint":"Everybody who is in no policy sees nothing. How many policies do you need?","solution":"CREATE ROW ACCESS POLICY east_managers\nON `shop-prod.mart.store_revenue`\nGRANT TO (\"group:east-managers@example.com\")\nFILTER USING (region = \"East\");\n\nCREATE ROW ACCESS POLICY full_access\nON `shop-prod.mart.store_revenue`\nGRANT TO (\"group:finance@example.com\",\n          \"serviceAccount:dashboard@shop-prod.iam.gserviceaccount.com\")\nFILTER USING (TRUE);\n\n-- If the dashboard shows data to managers, it must filter by itself,\n-- because it reads with its own full access.","lang":"sql"}
```

## Check yourself

```quiz
[
{"q":"What does `${ref(\"orders\")}` do besides naming the table?","options":["It copies the table","It tells Dataform to build orders first","It checks that orders is not empty","It gives readers access"],"answer":1,"why":"Dataform uses the refs to find the order of the models."},
{"q":"An assertion on fct_orders fails. The report has no special setting. What happens?","options":["The report is not built","The report is built empty","The failed rows are deleted","The report is built with the bad data"],"answer":3,"why":"A failed test blocks only actions that depend on it. Set dependOnDependencyAssertions."},
{"q":"You add one row access policy for the group West. What does the finance group see now?","options":["No rows","All rows","Only West","An error message"],"answer":0,"why":"Once a table has a row policy, everybody who is not covered by one gets zero rows, without an error."},
{"q":"Analysts must join two tables on email but never read an address. Which rule fits?","options":["Remove the column","The default masking value","A SHA-256 hash mask","A row access policy"],"answer":2,"why":"Equal emails give equal hashes, so joins still work. A default value is the same for everybody, so it cannot be joined."},
{"q":"Why does the incremental model read three days and not only new rows?","options":["BigQuery needs at least three partitions","To include late or missed changes; the merge avoids duplicates","To make the first run faster","Assertions need three days"],"answer":1,"why":"An overlap plus a merge by key is a simple way to survive a failed run or late data."}
]
```

```cards
[
{"q":"What is a SQLX file?","a":"A SQL query with a config block that tells Dataform how to build it."},
{"q":"When does an assertion pass?","a":"When its query returns no rows."},
{"q":"Table, view or incremental?","a":"A table is rebuilt each run, a view only stores the query, and an incremental table adds or merges recent rows."},
{"q":"Which setting makes failed tests stop later models?","a":"dependOnDependencyAssertions: true."},
{"q":"Policy tag or row access policy?","a":"A policy tag protects a column. A row access policy filters rows."},
{"q":"New name of Dataplex Universal Catalog?","a":"Knowledge Catalog. API, CLI and role names did not change."},
{"q":"What is lineage?","a":"The record of which table was made from which other tables."}
]
```

## Sources

- [Dataform overview](https://docs.cloud.google.com/dataform/docs/overview)
- [Dataform dependencies and assertions](https://docs.cloud.google.com/dataform/docs/dependencies)
- [Dataform policy tags](https://docs.cloud.google.com/dataform/docs/policy-tags)
- [BigQuery row-level security](https://docs.cloud.google.com/bigquery/docs/row-level-security-intro)
- [BigQuery data masking](https://docs.cloud.google.com/bigquery/docs/column-data-masking-intro)
- [Knowledge Catalog introduction](https://docs.cloud.google.com/knowledge-catalog/docs/introduction)
