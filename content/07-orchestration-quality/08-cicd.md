---
title: CI/CD for data
level: advanced
minutes: 45
summary: Design a delivery path in which every pipeline change is tested automatically and reaches production without manual copying.
---

## The problem

A small fix is needed in a sales model. The engineer changes the SQL directly in production, looks at one result and goes home. The change dropped a column that a dashboard needed. The next day nobody knows what changed, by whom, or what the old version looked like.

A second engineer keeps a folder with `load_final.py`, `load_final2.py` and `load_final2_fixed.py`. Which one is running?

Software teams solved this long ago with automatic tests and automatic releases. Data teams need the same, plus something more: the code can be right and the *data* can still surprise it.

## The words

- **CI**, continuous integration: each proposed change is built and tested automatically before it is merged.
- **CD**, continuous delivery or deployment: a merged change goes to the next environment by an automatic process, the same way each time.
- **Environment**: a separate copy of the platform, usually development, test and production, with its own data and access rights.
- **Artifact**: the finished package that is released, for example a Python wheel, a container image or a dbt project at one commit.

The base is Git. If a pipeline is not in Git, none of this is possible. [The Git lesson](#/01-foundations/04-git) covers branches and pull requests.

```flow
{"title":"From a change to production","nodes":[{"id":"b","label":"Branch","col":0,"row":0,"detail":"The engineer works on a copy of the code and tests with development data."},{"id":"pr","label":"Pull request","col":1,"row":0,"detail":"The proposal to change. It shows the difference and starts the checks."},{"id":"ci","label":"CI checks","col":2,"row":0,"detail":"Style, unit tests, Dag import test, and a build of the changed models in a temporary schema."},{"id":"r","label":"Review + merge","col":3,"row":0,"detail":"A colleague reads it. The main branch is protected: no merge without green checks and an approval."},{"id":"t","label":"Deploy to test","col":4,"row":0,"detail":"Automatic after the merge. A short run with realistic data follows."},{"id":"p","label":"Deploy to production","col":5,"row":0,"detail":"The **same artifact** as in test, often after an approval. Only the settings differ."},{"id":"rb","label":"Roll back","col":5,"row":1,"detail":"Release the previous version again. Data changed by the bad version needs its own repair."}],"edges":[["b","pr"],["pr","ci"],["ci","r"],["r","t"],["t","p"],["p","rb","if needed"]]}
```

## What to test

From fast and cheap to slow and expensive:

1. **Style and syntax.** A linter such as Ruff for Python or SQLFluff for SQL. Seconds.
2. **Unit tests.** Small, invented input with a known answer. Seconds.
3. **Structure tests.** Do all Dags load without errors? Does the dbt project compile?
4. **Integration tests.** Build the changed tables for real, in a separate schema.
5. **Data tests.** Checks on real data in each run. They belong to production, as in [data quality](#/07-orchestration-quality/06-data-quality).

A unit test checks your *logic* with data you control. A data test checks today's *data* with logic you trust. You need both.

## Worked example: a unit test for SQL

SQL can be tested like any other code. This test runs the query in an in-memory SQLite database, with rows chosen to cause trouble:

```python
import sqlite3, unittest

DEDUP = """
SELECT order_id, amount FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) AS rn FROM raw_orders
) WHERE rn = 1 AND amount IS NOT NULL ORDER BY order_id
"""

def run(rows):
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE raw_orders (order_id INT, amount REAL, updated_at TEXT)")
    db.executemany("INSERT INTO raw_orders VALUES (?, ?, ?)", rows)
    return db.execute(DEDUP).fetchall()

class CleanOrders(unittest.TestCase):
    def test_keeps_latest_version(self):
        self.assertEqual(run([(1, 10, "2026-03-01"), (1, 12, "2026-03-02")]), [(1, 12)])
    def test_drops_missing_amount(self):
        self.assertEqual(run([(1, None, "2026-03-01"), (2, 5, "2026-03-01")]), [(2, 5)])
    def test_empty_input(self):
        self.assertEqual(run([]), [])
```

```output
test_drops_missing_amount (test_clean.CleanOrders.test_drops_missing_amount) ... ok
test_empty_input (test_clean.CleanOrders.test_empty_input) ... ok
test_keeps_latest_version (test_clean.CleanOrders.test_keeps_latest_version) ... ok

----------------------------------------------------------------------
Ran 3 tests in 0.004s

OK
```

Each test is one rule in words: keep the latest version, drop missing amounts, survive empty input. When somebody changes the query next year, these rules still hold, or the check turns red.

SQLite differs from your warehouse, so use it only for plain logic. For functions that exist only in Snowflake or BigQuery, run the test in a small schema on the real system. dbt also has **unit tests** in YAML, with given rows and expected rows.

## A pipeline in GitHub Actions

```yaml
name: ci
on:
  pull_request:
    branches: [main]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
      - uses: actions/setup-python@v7
        with:
          python-version: "3.13"
      - run: pip install -r requirements-dev.txt
      - run: ruff check .
      - run: sqlfluff lint models --dialect snowflake
      - run: python -m unittest discover -s tests
```

The deployment is a second workflow that starts after the merge:

```yaml
name: deploy
on:
  push:
    branches: [main]

permissions:
  contents: read
  id-token: write                 # lets the job ask for a short-lived identity token

jobs:
  production:
    runs-on: ubuntu-latest
    environment: production       # approval rules and settings live here
    concurrency: deploy-production
    steps:
      - uses: actions/checkout@v7
      - uses: aws-actions/configure-aws-credentials@v6
        with:
          role-to-assume: arn:aws:iam::123456789012:role/data-deploy
          aws-region: eu-west-1
      - run: aws s3 sync dags/ s3://my-company-airflow/dags/ --delete
```

Look at what is *not* there: no access key. With **OpenID Connect** (OIDC), GitHub proves the identity of the job to AWS and receives credentials that expire soon. Azure and Google Cloud support the same method. A stored key can leak and work for years. A token from this process is useless after a short time. In the cloud role, allow only your own repository plus one branch or environment. A job that uses `environment:`, like this one, is identified by the environment name instead of the branch.

Azure DevOps, GitLab CI and Jenkins use other file formats for the same ideas.

## Building only what changed

A dbt project may have 800 models. Building all of them for each pull request is slow and costs money. dbt can compare your branch with the last production run and build only the changed models and what depends on them:

```bash
dbt build --select state:modified+ --defer --state prod-artifacts/ --target ci
```

`state:modified+` selects the changed models and everything after them. `--defer` reads all unchanged tables from production instead of building them. The folder holds the `manifest.json` of the last production run. This approach is called **slim CI**.

Give each pull request its own schema, such as `ci_pr_214`, and delete it when the request is closed.

## Changes to tables

Code can be rolled back in a minute. A dropped column cannot. So change tables in steps that work with old and new code at the same time, often called **expand and contract**:

```steps
{"title":"Rename amount to total_amount without a break","steps":[{"title":"Expand","text":"Add the new column next to the old one. Nobody is affected.","code":"ALTER TABLE orders ADD COLUMN total_amount DECIMAL(12, 2);"},{"title":"Fill both","text":"The pipeline writes both columns. Fill the history of the new one."},{"title":"Move the readers","text":"Dashboards and models switch one after another, each in its own release."},{"title":"Check","text":"Use the query history to see whether anybody still reads the old column."},{"title":"Contract","text":"Remove the old column in a later release.","code":"ALTER TABLE orders DROP COLUMN amount;"}]}
```

## In production

What gets deployed depends on the platform. For Airflow it is Dag files or an image. For Azure Data Factory it is a template built from the connected repository. For Databricks it is Declarative Automation Bundles, which were called Databricks Asset Bundles before. For cloud resources it is [Terraform](#/07-orchestration-quality/09-terraform). In each case, people should not have write access to production by hand, except in an emergency with a record.

Keep one code base for all environments. Names, sizes and addresses come from settings. If the code contains `if env == "prod"` in many places, then what you test is not what you run.

Test data needs thought. Copies of production contain personal data, so mask it or generate realistic examples. Data that is too clean hides the errors you will meet later.

Small releases are safer than large ones. One change a day is easy to understand when something breaks. Forty changes a month are not.

> **Interview:** For "how do you deploy pipelines?", describe the path of one change: branch, pull request, checks, review, test environment, approval, production, and how you go back. Mention credentials without stored keys.

## Common mistakes

- **Changes made directly in production.** Symptom: the next release removes a fix nobody knew about. Fix: remove write access, and deploy only from Git.
- **Tests that need production data.** Symptom: checks fail at random because the data changed. Fix: small fixed inputs for unit tests.
- **Long-lived keys in CI settings.** Symptom: a leaked key works for years. Fix: OIDC with a role limited to one repository.
- **Building a new package for each environment.** Symptom: it works in test and fails in production. Fix: build once and release the same artifact.
- **Dropping a column in the same release.** Symptom: dashboards break and rolling back does not help. Fix: expand first, contract later.

## Practice

```exercise
{"task":"Add a test to the worked example for this rule: if two versions of an order have the same `updated_at`, the query must still return only one row. Does the query pass? What is still unclear?","hint":"ROW_NUMBER always gives different numbers, even for equal times.","solution":"def test_tie_returns_one_row(self):\n    rows = [(1, 10, \"2026-03-01\"), (1, 12, \"2026-03-01\")]\n    self.assertEqual(len(run(rows)), 1)\n\n# It passes: ROW_NUMBER numbers ties 1 and 2, so one row remains.\n# Unclear: WHICH row wins is not defined and may differ between runs.\n# Add a second sort column, for example an ingestion id:\n# ORDER BY updated_at DESC, ingest_id DESC","lang":"python"}
```

```exercise
{"task":"Your team has no CI. Plan the first three steps for the next month, in order, and give a reason for each.","hint":"Start with what is cheap and prevents the most damage.","solution":"1. All pipeline code in Git, main branch protected, one review per change. Without this nothing else works.\n2. Fast checks on each pull request: linter, and a test that all Dags load or that dbt compiles. An hour of work that stops the most common broken releases.\n3. Automatic deployment from main with OIDC, and write access to production removed. From then on Git shows exactly what runs.\nUnit tests come next, starting with the logic that broke last.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"What is the difference between a unit test and a data test?","options":["There is none","A unit test checks logic with invented input, a data test checks real data in each run","A unit test runs only in production"],"answer":1,"why":"One protects against wrong code, the other against surprising data. Correct logic can still receive broken input."},{"q":"Why use OIDC instead of a stored access key?","options":["It is faster","It works without any role","The credentials are short-lived and nothing secret is stored"],"answer":2,"why":"A stored key can leak and stays valid. OIDC still needs a role, which you limit to your repository."},{"q":"What does `state:modified+` select in dbt?","options":["Changed models and everything that depends on them","Only new models","All models in the project"],"answer":0,"why":"The plus sign after the selector adds the models behind it. Without it only the changed models are built."},{"q":"Why release the same artifact to test and production?","options":["To save storage","So production runs exactly what was tested","Because Git requires it"],"answer":1,"why":"A second build may contain other library versions. Only the settings should differ."},{"q":"How do you remove a column safely?","options":["Drop it and roll back if somebody complains","Drop it at night","Stop using it everywhere, check that nobody reads it, then drop it later"],"answer":2,"why":"Rolling back code does not bring the data back. The order is expand, move, check, contract."}]
```

```cards
[{"q":"CI and CD?","a":"CI tests each proposed change automatically. CD brings merged changes to the next environment by an automatic process."},{"q":"What is an artifact?","a":"The finished package that is released, such as a wheel, an image or a project at one commit."},{"q":"What is slim CI in dbt?","a":"Building only changed models and those after them, while reading the rest from production."},{"q":"What is expand and contract?","a":"Add the new structure first, move everyone over, and remove the old one in a later release."},{"q":"What does `id-token: write` allow in GitHub Actions?","a":"The job may request an OIDC token to prove its identity to a cloud."},{"q":"Which rule should protect the main branch?","a":"No merge without passing checks and at least one approval."},{"q":"Why is rolling back harder for data than for code?","a":"The old code can be released again, but changed or deleted data has to be repaired or restored."}]
```

## Sources

- [GitHub: OpenID Connect in Actions](https://docs.github.com/en/actions/concepts/security/openid-connect)
- [GitHub: configuring OIDC in AWS](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws)
- [dbt: defer](https://docs.getdbt.com/reference/node-selection/defer)
- [dbt: unit tests](https://docs.getdbt.com/docs/build/unit-tests)
- [Databricks: Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
