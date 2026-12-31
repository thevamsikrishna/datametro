---
title: Project: one pipeline on AWS, Azure or Google Cloud
level: advanced
minutes: 180
summary: Land daily files in cloud storage, publish one clean orders table, prove a rerun is safe, and remove everything afterwards.
---

## The problem

Your pipeline works on your laptop. The team asks: "Where does it run when you are on holiday? Who may read it? What does it cost?" A local script has no answer.

In this project you move one small pipeline to a cloud. Files land in object storage, a query engine turns them into one clean table, and you load the same day twice to prove that nothing doubles. Then you delete everything. That last step is part of the project, not an afterthought.

Pick **one** provider: the one in the job adverts you want to answer. The idea is the same in all three, and one that you can explain well is worth more than three half-finished ones.

> **Warning:** Cloud resources cost money, also when you forget them. We did not run the cloud commands in this lesson; they were checked against the official documentation in December 2026. The two local Python scripts were run and their output is real. Use a personal or training account, never your employer's production account.

## The same design three times

```flow
{"title":"Daily orders in the cloud","nodes":[{"id":"src","label":"Daily export","col":0,"row":0,"detail":"A CSV per day with the order's status and `updated_at`. The second day contains changes to orders of the first day."},{"id":"raw","label":"Raw files","col":1,"row":0,"detail":"S3, ADLS Gen2 or Cloud Storage, in a folder per run date. Uploading a day again overwrites the same file, so a retry cannot add a second copy."},{"id":"stage","label":"Typed input","col":2,"row":0,"detail":"BigQuery: a staging table that is replaced on every run. Athena: an external table over the files. Synapse: `OPENROWSET` with a schema."},{"id":"cur","label":"Current orders","col":3,"row":0,"detail":"One row per `order_id`, the newest version wins. BigQuery and Athena with Iceberg use `MERGE`. Synapse serverless cannot change tables, so there it is a view that picks the newest row."},{"id":"check","label":"Checks","col":4,"row":0,"detail":"No repeated `order_id`, and the paid total must equal the total of the local dry run. In a real pipeline a failed check stops the publishing step."},{"id":"iam","label":"Identity","col":2,"row":1,"detail":"A role for the job, not a key in the code. The job may read raw and write the curated tables, and nothing else."}],"edges":[["src","raw","upload"],["raw","stage","read with types"],["stage","cur","newest wins"],["cur","check","SQL"],["iam","stage","allows"],["iam","cur","allows"]]}
```

| Step | AWS | Azure | Google Cloud |
| --- | --- | --- | --- |
| Files | S3 | ADLS Gen2 | Cloud Storage |
| Engine | Athena, Iceberg table | Synapse serverless SQL | BigQuery |
| You pay mainly for | Data scanned, storage, requests | Data processed, storage, requests | Data processed, storage |
| Shell in the browser | CloudShell | Cloud Shell | Cloud Shell |

The browser shells are the easiest way to work, also from Windows: Bash, Python and the provider's command line are installed, and you are signed in.

## Step 1: before you create anything

1. Create a **budget with an email alert** in the billing console. An alert informs you; it does not stop spending. Links are in the sources.
2. Choose one region and use it for everything.
3. Choose names. Bucket and storage account names are shared by all customers in the world, so replace `my-company-raw` with something of your own.

## Step 2: data and a dry run

Save as `make_orders.py`:

```python
# file: make_orders.py
from pathlib import Path

HEADER = "order_id,order_date,status,amount,updated_at\n"
DAYS = {
    "2026-03-01": """o-1001,2026-03-01,paid,19.95,2026-03-01 09:15:00
o-1002,2026-03-01,pending,40.00,2026-03-01 10:00:00
o-1003,2026-03-01,paid,12.50,2026-03-01 11:00:00
""",
    "2026-03-02": """o-1002,2026-03-01,paid,40.00,2026-03-02 08:00:00
o-1002,2026-03-01,paid,40.00,2026-03-02 08:00:00
o-1003,2026-03-01,refunded,12.50,2026-03-02 09:30:00
o-1004,2026-03-02,paid,30.00,2026-03-02 12:00:00
""",
}
for day, rows in DAYS.items():
    folder = Path("orders") / f"run_date={day}"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "orders.csv").write_text(HEADER + rows, encoding="utf-8", newline="\n")
    print(folder.as_posix(), rows.count("\n"), "rows")
```

Then find the right answer locally, with the same rule that the cloud will use. Save as `dry_run.py`:

```python
# file: dry_run.py
import csv
import sqlite3
from pathlib import Path

con = sqlite3.connect(":memory:")
con.execute("CREATE TABLE orders (order_id TEXT PRIMARY KEY, order_date TEXT, status TEXT, cents INT, updated_at TEXT)")
for path in [*sorted(Path("orders").glob("*/orders.csv"))] * 2:          # everything twice, on purpose
    for r in csv.DictReader(path.open(encoding="utf-8", newline="")):
        cents = round(float(r["amount"]) * 100)
        con.execute("""INSERT INTO orders VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (order_id) DO UPDATE SET order_date = excluded.order_date, status = excluded.status,
            cents = excluded.cents, updated_at = excluded.updated_at
            WHERE excluded.updated_at > orders.updated_at""",
            (r["order_id"], r["order_date"], r["status"], cents, r["updated_at"]))
print("rows:", con.execute("SELECT COUNT(*) FROM orders").fetchone()[0])
for row in con.execute("""SELECT order_date, status, COUNT(*), printf('%.2f', SUM(cents) / 100.0)
                          FROM orders GROUP BY 1, 2 ORDER BY 1, 2"""):
    print(*row, sep=" | ")
```

```bash
python make_orders.py
python dry_run.py
```

```output
orders/run_date=2026-03-01 3 rows
orders/run_date=2026-03-02 4 rows
rows: 4
2026-03-01 | paid | 2 | 59.95
2026-03-01 | refunded | 1 | 12.50
2026-03-02 | paid | 1 | 30.00
```

Seven input rows become four orders. Every cloud version below must give these same three lines.

## Step 3, Google Cloud: Cloud Storage and BigQuery

You need a project with billing enabled; the free BigQuery sandbox does not run `MERGE`. Use the project **ID**, not its number. Bucket and dataset must be in compatible locations, so both are in one region here.

```bash
export PROJECT=my-project-id RAW=my-company-raw REGION=us-central1
gcloud config set project $PROJECT
gcloud services enable storage.googleapis.com bigquery.googleapis.com
gcloud storage buckets create gs://$RAW --location=$REGION --uniform-bucket-level-access --soft-delete-duration=0
bq --location=$REGION mk --dataset --default_table_expiration=604800 $PROJECT:shop
```

The last line makes new tables expire after seven days, in case you forget them. Save this as `merge.sql`:

```sql
CREATE TABLE IF NOT EXISTS shop.orders (
  order_id STRING NOT NULL, order_date DATE, status STRING, amount NUMERIC, updated_at TIMESTAMP
);
MERGE shop.orders AS t
USING (
  SELECT * FROM shop.orders_stage WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) = 1
) AS s
ON t.order_id = s.order_id
WHEN MATCHED AND s.updated_at > t.updated_at THEN
  UPDATE SET order_date = s.order_date, status = s.status, amount = s.amount, updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT ROW;
```

The inner query matters. If two source rows match one target row, `MERGE` stops with an error, and our second file contains such a repeat. Load both days, then the second one again:

```bash
for DAY in 2026-03-01 2026-03-02 2026-03-02; do
  gcloud storage cp orders/run_date=$DAY/orders.csv gs://$RAW/orders/run_date=$DAY/orders.csv
  bq --location=$REGION load --replace --source_format=CSV --skip_leading_rows=1 \
    shop.orders_stage gs://$RAW/orders/run_date=$DAY/orders.csv \
    order_id:STRING,order_date:DATE,status:STRING,amount:NUMERIC,updated_at:TIMESTAMP
  bq --location=$REGION query --use_legacy_sql=false < merge.sql
done
bq --location=$REGION query --use_legacy_sql=false --maximum_bytes_billed=100000000 \
  'SELECT order_date, status, COUNT(*) AS orders, SUM(amount) AS amount FROM shop.orders GROUP BY 1, 2 ORDER BY 1, 2'
```

(Do not name a column `rows` in BigQuery. It is a reserved word, and the query fails.)

**Clean up:**

```bash
bq rm -r -f -d $PROJECT:shop
gcloud storage rm --recursive gs://$RAW
```

## Step 3, AWS: S3 and Athena

Upload the files from CloudShell:

```bash
export RAW=my-company-raw REGION=eu-west-1
aws s3 mb s3://$RAW --region $REGION
aws s3 cp orders/ s3://$RAW/raw/orders/ --recursive
```

Open Athena in the same region and set the query result location to `s3://my-company-raw/athena-results/`. Run these statements one at a time. The raw table is only a description of the files, with every column as text.

```sql
CREATE DATABASE shop;

CREATE EXTERNAL TABLE shop.orders_raw (
  order_id string, order_date string, status string, amount string, updated_at string
)
PARTITIONED BY (run_date string)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
LOCATION 's3://my-company-raw/raw/orders/'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE TABLE shop.orders (
  order_id string, order_date date, status string, amount decimal(12,2), updated_at timestamp
)
LOCATION 's3://my-company-raw/curated/orders/'
TBLPROPERTIES ('table_type' = 'ICEBERG');
```

For each day, add the partition and merge it. Run it for `2026-03-01`, then twice for `2026-03-02`:

```sql
ALTER TABLE shop.orders_raw ADD IF NOT EXISTS PARTITION (run_date = '2026-03-02');

MERGE INTO shop.orders t
USING (
  SELECT order_id, CAST(order_date AS date) AS order_date, status,
         CAST(amount AS decimal(12,2)) AS amount, CAST(updated_at AS timestamp(6)) AS updated_at
  FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) AS rn
    FROM shop.orders_raw WHERE run_date = '2026-03-02'
  )
  WHERE rn = 1
) s
ON t.order_id = s.order_id
WHEN MATCHED AND s.updated_at > t.updated_at THEN
  UPDATE SET order_date = s.order_date, status = s.status, amount = s.amount, updated_at = s.updated_at
WHEN NOT MATCHED THEN
  INSERT (order_id, order_date, status, amount, updated_at)
  VALUES (s.order_id, s.order_date, s.status, s.amount, s.updated_at);

SELECT order_date, status, COUNT(*) AS orders, SUM(amount) AS amount
FROM shop.orders GROUP BY 1, 2 ORDER BY 1, 2;
```

`MERGE` works here because the target is an Iceberg table. Athena cannot merge into a plain file table.

**Clean up:** run `DROP TABLE shop.orders`, `DROP TABLE shop.orders_raw` and `DROP DATABASE shop` in Athena, then:

```bash
aws s3 rb s3://$RAW --force
```

`--force` deletes all objects. If you turned on versioning, you must remove the old versions first.

## Step 3, Azure: ADLS Gen2 and Synapse serverless SQL

```bash
export RG=rg-shop-demo LOC=westeurope LAKE=mycompanyraw WS=my-company-shop-ws
az provider register --namespace Microsoft.Synapse
az group create --name $RG --location $LOC
az storage account create --name $LAKE --resource-group $RG --location $LOC \
  --sku Standard_LRS --kind StorageV2 --enable-hierarchical-namespace true
az role assignment create --assignee $(az ad signed-in-user show --query id -o tsv) \
  --role "Storage Blob Data Contributor" \
  --scope $(az storage account show --name $LAKE --resource-group $RG --query id -o tsv)
az storage fs create --name raw --account-name $LAKE --auth-mode login
for DAY in 2026-03-01 2026-03-02; do
  az storage fs file upload --file-system raw --account-name $LAKE --auth-mode login --overwrite \
    --source orders/run_date=$DAY/orders.csv --path orders/run_date=$DAY/orders.csv
done
read -s -p "New SQL admin password: " SQLPW
az synapse workspace create --name $WS --resource-group $RG --location $LOC --storage-account $LAKE \
  --file-system raw --sql-admin-login-user shopadmin --sql-admin-login-password "$SQLPW"
```

A new role can take some minutes to work. Being *owner* of the account is not enough to read the data; you need the blob data role. Then allow your own public IP address (use the one your browser shows, not the one of Cloud Shell):

```bash
az synapse workspace firewall-rule create --name my-ip --workspace-name $WS --resource-group $RG \
  --start-ip-address 203.0.113.10 --end-ip-address 203.0.113.10
```

Open Synapse Studio, create a SQL script that connects to **Built-in**, and run the first statement alone:

```sql
CREATE DATABASE shop COLLATE Latin1_General_100_BIN2_UTF8;
```

Switch the script to the database `shop`, then:

```sql
CREATE VIEW dbo.orders AS
SELECT order_id, order_date, status, amount, updated_at
FROM (
  SELECT r.*, ROW_NUMBER() OVER (PARTITION BY order_id
                                 ORDER BY updated_at DESC, r.filepath(1) DESC) AS rn
  FROM OPENROWSET(
    BULK 'https://mycompanyraw.dfs.core.windows.net/raw/orders/run_date=*/orders.csv',
    FORMAT = 'CSV', PARSER_VERSION = '2.0', FIRSTROW = 2
  ) WITH (
    order_id VARCHAR(20), order_date DATE, status VARCHAR(20), amount DECIMAL(12,2), updated_at DATETIME2(0)
  ) AS r
) AS x
WHERE rn = 1;
GO
SELECT order_date, status, COUNT(*) AS orders, SUM(amount) AS amount
FROM dbo.orders GROUP BY order_date, status ORDER BY order_date, status;
```

Serverless SQL cannot insert or merge, so this view recalculates the newest version on every read. That is fine for a demo and expensive for a busy report. In a real Azure project the curated table would be a Delta table made by [Databricks](#/09-azure/07-azure-databricks) or [Fabric](#/09-azure/11-microsoft-fabric).

**Clean up:** one command removes everything in the group, so make sure that nothing else is in it:

```bash
az group delete --name $RG
```

## Step 4: compare

Example output, the same for all three (not run by us; the numbers come from the dry run, and each tool draws the table differently):

```text
order_date  status    orders  amount
2026-03-01  paid      2       59.95
2026-03-01  refunded  1       12.50
2026-03-02  paid      1       30.00
```

Finally, look at the billing page the next day, and check that the bucket, dataset or resource group is really gone.

## In production

- **Infrastructure as code.** Create the bucket, tables and roles with [Terraform](#/07-orchestration-quality/09-terraform), so that test and production are equal and removal is one command.
- **Its own identity.** The job runs as a role, service account or managed identity with rights on two locations. No keys in code or in Git.
- **A scheduler passes the run date.** Then a rerun of 1 March really loads 1 March.
- **Checks before publishing**, an alert when the file is late, and a record per run with file, row counts and status.
- **Columnar files and partitions** when volume grows, because all three engines charge by the data they process.

> **Interview:** Prepare three sentences: what you pay for, which rights the job has, and what happens on a rerun.

## Common mistakes

- **Forgotten resources.** Symptom: a bill weeks later. Fix: budget alert, one group or prefix for the project, and clean up on the same day.
- **Different regions.** Symptom: BigQuery refuses to load from the bucket, or you pay for data that moves between regions. Fix: one region, set in one variable.
- **Merging repeats.** Symptom: `MERGE` fails because several source rows match one target row. Fix: keep one row per key in the source query.
- **Public storage to "make it work".** Symptom: anyone can read the orders. Fix: keep public access off and correct the role.
- **Permission denied although you are the owner.** Symptom: Azure shows the file but the query cannot read it. Fix: add a *Storage Blob Data* role.

## Practice

```exercise
{"task":"Write a check for the published table that returns **no rows** when all is well: it must find repeated `order_id` values and unknown statuses. Use SQL that works in all three engines.","hint":"Two small queries joined with `UNION ALL`, each with a text column that names the problem.","solution":"SELECT 'repeated order_id' AS problem, order_id AS example\nFROM orders            -- shop.orders in BigQuery and Athena, dbo.orders in Synapse\nGROUP BY order_id\nHAVING COUNT(*) > 1\nUNION ALL\nSELECT 'unknown status', order_id\nFROM orders\nWHERE status NOT IN ('pending', 'paid', 'refunded', 'cancelled') OR status IS NULL;","lang":"sql"}
```

```exercise
{"task":"Write the README section \"Cost and access\" for this project in five sentences. An interviewer should learn what is billed and who can read what.","hint":"Name the billed parts of your provider, how you limited them, the identity of the job and its rights.","solution":"Example for Google Cloud:\nStorage and the data processed by queries are billed; batch loading from Cloud Storage uses the shared pool without a charge for the load itself. The report query has a limit (maximum_bytes_billed), tables expire after seven days, and a budget sends me an email. In this demo I ran the commands as myself. In production a service account would run the job, with read access to the raw bucket and edit access to the dataset shop only. Analysts would get read access to the table orders, not to the bucket.\n(Say honestly which parts you built and which you only planned.)","lang":"text"}
```

## Check yourself

```quiz
[{"q":"A retry uploads the file of 2 March again to the same path. What is in storage?","options":["Two copies, both read","One file, because the same name is overwritten","An error"],"answer":1,"why":"The path depends on the run date and not on the clock, so a retry replaces the file. With versioning on, old versions are kept but queries read only the current one."},{"q":"Why does the MERGE source use ROW_NUMBER?","options":["To sort the target table","To make the query cheaper","To leave at most one source row per target row"],"answer":2,"why":"The second file has o-1002 twice. Two matches for one target row are an error."},{"q":"What does a budget alert do?","options":["Informs you when spending passes a limit","Stops all services","Refunds the extra cost"],"answer":0,"why":"It sends a message. Automatic stopping needs extra work, so clean up yourself."},{"q":"Why is the Azure version a view?","options":["Views are always faster","Serverless SQL does not support INSERT, UPDATE or MERGE","CSV files cannot be loaded in Azure"],"answer":1,"why":"It only reads. For a table that changes, use Databricks, Fabric or a database."},{"q":"Which statement about identities is right?","options":["Put an access key in the script and keep the repository private","Give the job administrator rights so that it never fails","Give the job its own role with only the rights it needs"],"answer":2,"why":"Keys leak, also from private repositories. A small role limits the damage of a mistake."}]
```

```cards
[{"q":"Object storage","a":"Files with a name in a bucket or container: S3, ADLS Gen2, Cloud Storage."},{"q":"External table","a":"A table definition over files that stay where they are."},{"q":"Why does the raw path contain the run date?","a":"So that a rerun replaces the same file and an old day can be loaded again."},{"q":"Which Athena tables support MERGE?","a":"Apache Iceberg tables."},{"q":"Dry run","a":"Calculating the expected result on a small sample before you pay for the real run."},{"q":"Budget alert","a":"A message about spending. It does not stop anything."},{"q":"First thing to plan in a cloud demo?","a":"How you will delete all of it."}]
```

## Sources

- [BigQuery: load CSV data from Cloud Storage](https://docs.cloud.google.com/bigquery/docs/loading-data-cloud-storage-csv)
- [BigQuery: MERGE and other DML](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/dml-syntax)
- [Athena: MERGE INTO](https://docs.aws.amazon.com/athena/latest/ug/merge-into-statement.html)
- [Synapse: query CSV files with serverless SQL](https://learn.microsoft.com/en-us/azure/synapse-analytics/sql/query-single-csv-file)
- Budgets: [AWS](https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-create.html), [Azure](https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/tutorial-acm-create-budgets), [Google Cloud](https://docs.cloud.google.com/billing/docs/how-to/budgets)
