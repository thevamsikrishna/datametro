---
title: Azure SQL and Key Vault
level: intermediate
minutes: 35
summary: Run a small Azure SQL database for sources, control tables and serving, and keep the few secrets you cannot avoid in Key Vault.
---

## The problem

A new engineer at BrewBox clones the repository and finds this line in a script: a server name, a user called `admin` and a password. The password is also in a pipeline, in two notebooks and in a chat message from March. Nobody can change it, because nobody knows what would break.

Two services solve this together. **Azure SQL Database** is a managed SQL Server database, which can work with no passwords at all. **Azure Key Vault** is a locked store for the secrets that remain, such as a partner's API key.

## Where Azure SQL fits in a data platform

Azure SQL is a relational database for many small, precise reads and writes. In a data platform it plays three roles:

- **Source**: the shop's orders live there.
- **Control**: watermarks, load logs and lists of tables.
- **Serving**: small finished tables for an application or report that needs answers in milliseconds.

It is not the place for ten billion raw events. Those belong in the lake or a warehouse. See [OLTP and OLAP](#/04-modeling-warehousing/01-oltp-vs-olap) for why.

There are three products with similar names:

| Product | What you manage | Choose it when |
| --- | --- | --- |
| Azure SQL Database | Only the database | New applications and small serving layers |
| Azure SQL Managed Instance | Almost nothing, but you get a whole instance | You are moving an old SQL Server that uses SQL Agent or cross-database queries |
| SQL Server on a virtual machine | The operating system and SQL Server | You need full control |

## Choosing a size

You buy compute in one of two ways. **vCore** lets you choose processor cores and storage separately. **DTU** is an older bundle of both, still fine for small and steady databases. Choose vCore if you are unsure.

Inside vCore there are three service tiers:

- **General Purpose**: the default for most work.
- **Business Critical**: fast local disks and a readable copy, for low delay.
- **Hyperscale**: storage grows very large, and backups and copies stay quick.

General Purpose also has a **serverless** option. Compute moves up and down between limits you set, and the database can **pause** when nobody uses it. While it is paused you pay only for storage. The first connection after a pause fails or waits while it wakes, so clients need a retry.

```flow
{"title":"Signing in with no password","nodes":[{"id":"adf","label":"Data Factory","col":0,"row":0,"detail":"Has a managed identity. No password exists in its configuration."},{"id":"job","label":"Python job","col":0,"row":2,"detail":"Uses its own managed identity in Azure, or your `az login` on your laptop."},{"id":"ent","label":"Entra ID","col":1,"row":1,"detail":"Checks the identity and gives a **token** that expires after a short time."},{"id":"sql","label":"Azure SQL","col":2,"row":0,"detail":"Accepts the token. Database roles decide what the identity may do."},{"id":"kv","label":"Key Vault","col":2,"row":2,"detail":"Accepts the token too. It gives back a secret only if the identity has a role such as Key Vault Secrets User."},{"id":"api","label":"Partner API","col":3,"row":2,"detail":"An outside system that knows nothing about Entra ID, so a real key is needed."}],"edges":[["adf","ent","who am I"],["job","ent","who am I"],["ent","sql","token"],["ent","kv","token"],["kv","api","API key"]]}
```

## Worked example: a control database

Create a server that accepts **only** Entra sign-ins, with a group as administrator:

```bash
GROUP_ID=$(az ad group show --group grp-data-engineers --query id -o tsv)

az sql server create \
  --name sql-brewbox-dev --resource-group rg-brewbox-dev \
  --location westeurope \
  --enable-ad-only-auth \
  --external-admin-principal-type Group \
  --external-admin-name grp-data-engineers \
  --external-admin-sid "$GROUP_ID"

az sql db create \
  --resource-group rg-brewbox-dev --server sql-brewbox-dev \
  --name control \
  --edition GeneralPurpose --family Gen5 --capacity 2 \
  --compute-model Serverless --auto-pause-delay 60
```

`--auto-pause-delay 60` pauses after 60 idle minutes. The value `-1` turns pausing off.

A server and a database are separate. The server is mostly an address and a set of firewall rules. By default nothing can connect. Open it for your own address while developing, and use a private endpoint in production.

Now give Data Factory exactly the rights it needs, in the `control` database:

```sql
CREATE USER [adf-brewbox-dev] FROM EXTERNAL PROVIDER;

CREATE ROLE pipeline_runner;
GRANT SELECT  ON SCHEMA::etl TO pipeline_runner;
GRANT EXECUTE ON SCHEMA::etl TO pipeline_runner;
ALTER ROLE pipeline_runner ADD MEMBER [adf-brewbox-dev];
```

It may read the control tables and run the procedures, and it cannot drop a table. The easy shortcut is `db_owner`, and it is a bad one.

From Python, use the same idea:

```python
import struct
import pyodbc
from azure.identity import DefaultAzureCredential

token = DefaultAzureCredential().get_token("https://database.windows.net/.default").token
raw = token.encode("utf-16-le")
packed = struct.pack(f"<I{len(raw)}s", len(raw), raw)

SQL_COPT_SS_ACCESS_TOKEN = 1256   # tells the driver "here is a token"

conn = pyodbc.connect(
    "Driver={ODBC Driver 18 for SQL Server};"
    "Server=tcp:sql-brewbox-dev.database.windows.net,1433;"
    "Database=control;Encrypt=yes;Connection Timeout=60;",
    attrs_before={SQL_COPT_SS_ACCESS_TOKEN: packed},
)

for row in conn.execute("SELECT source_table, watermark_value FROM etl.copy_control"):
    print(row.source_table, row.watermark_value)
```

Example output:

```text
orders 2026-12-01 23:59:58.120000
stores None
```

`DefaultAzureCredential` tries several ways to sign in. On your laptop it finds your `az login`. In Azure it finds the managed identity. The code is the same.

## Loading a serving table safely

A report must never see a half-loaded table. Load a staging table, then change the real one in a single transaction:

```sql
CREATE OR ALTER PROCEDURE etl.publish_daily_sales
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;      -- any error rolls everything back

    BEGIN TRANSACTION;

    DELETE d
    FROM   dbo.daily_sales AS d
    WHERE  EXISTS (SELECT 1 FROM stg.daily_sales s WHERE s.sales_date = d.sales_date);

    INSERT INTO dbo.daily_sales (sales_date, country, orders, revenue)
    SELECT sales_date, country, orders, revenue
    FROM   stg.daily_sales;

    COMMIT;
END;
```

Running it twice with the same staging rows gives the same result.

## Key Vault: for what is left

A vault holds **secrets** (text such as API keys), **keys** (for encryption) and **certificates**. Create one vault per application and per environment. Then a leak in development cannot open production.

```bash
az keyvault create \
  --name kv-brewbox-dev --resource-group rg-brewbox-dev \
  --location westeurope \
  --enable-rbac-authorization true \
  --enable-purge-protection true

az keyvault secret set \
  --vault-name kv-brewbox-dev --name partner-api-key --file ./partner-key.txt
```

Reading the value from a file keeps it out of your shell history. Delete the file afterwards.

There are two permission models. **Azure RBAC** uses the normal Azure roles, and it is the default for new vaults in current API versions. **Access policies** are the older model. Avoid them, because someone with the Contributor role could give themselves access to the secrets.

| Role | Can do |
| --- | --- |
| Key Vault Secrets User | Read secret values. For applications |
| Key Vault Secrets Officer | Create, change and delete secrets |
| Key Vault Administrator | Everything inside the vault |
| Key Vault Reader | See names and settings, **not** the values |

Data Factory reads the secret at run time, by name:

```json
{
  "name": "ls_partner_api",
  "properties": {
    "type": "RestService",
    "typeProperties": {
      "url": "https://example.com/api/",
      "enableServerCertificateValidation": true,
      "authenticationType": "Anonymous",
      "authHeaders": {
        "x-api-key": {
          "type": "AzureKeyVaultSecret",
          "store": { "referenceName": "ls_keyvault", "type": "LinkedServiceReference" },
          "secretName": "partner-api-key"
        }
      }
    }
  }
}
```

```steps
{"title":"Changing a key with no downtime","steps":[{"title":"Ask for a second key","text":"The partner gives you a new key. The old one still works."},{"title":"Save it as a new version","text":"Setting a secret with the same name creates a **new version**. Readers that ask by name get the newest."},{"title":"Wait for the caches","text":"Applications that keep the value in memory must read it again. Restart them or wait for their refresh."},{"title":"Check the logs","text":"Confirm that calls succeed with the new key."},{"title":"Turn off the old key","text":"Ask the partner to cancel it, and disable the old version in the vault."}]}
```

> **Tip:** The best secret is the one that does not exist. Before you store a password, ask whether a managed identity can do the job. For Azure to Azure, it nearly always can.

## In production

- **Soft delete and purge protection.** Deleted vaults and secrets can be recovered for 7 to 90 days, 90 by default. The number is fixed when the vault is created. Purge protection stops anyone from emptying the bin early, and you cannot turn it off again.
- **Do not read secrets in a loop.** Key Vault limits requests. Read once at the start and keep the value in memory.
- **Log access.** Send the vault's audit logs to Log Analytics and look for readers you do not know.
- **Backups.** Azure SQL makes automatic backups, so you can restore to a point in time. Practise it once: a restore creates a **new** database.
- **Watch the load of your pipelines.** Fifty parallel copies can use up the connections or processor time of a small database. Limit parallelism, and create indexes on watermark columns.
- **Auto-pause and monitoring clash.** A health check every five minutes keeps the database awake, and you pay for it.

## Common mistakes

- **Granting `db_owner` to pipelines.** Symptom: a faulty script drops a table. Fix: use a role with only the needed rights.
- **No retry for a serverless database.** Symptom: the first run of the morning fails with error 40613. Fix: retry after some seconds, or turn off auto-pause.
- **Printing secrets.** Symptom: an API key appears in the run history. Fix: set `secureOutput` on the activity and never print the value.
- **One vault for all environments.** Symptom: a developer can read production keys. Fix: one vault for each, with the same secret names.
- **Row-by-row inserts.** Symptom: loading 1 million rows takes an hour. Fix: use bulk loading through the Copy activity or `BULK INSERT` into a staging table.

## Practice

```exercise
{"task":"The reporting tool needs to read only `dbo.daily_sales`. Its managed identity is called `app-reports-dev`. Write the T-SQL.","hint":"Create the user from the external provider, then grant SELECT on one object. Do not use db_datareader.","solution":"CREATE USER [app-reports-dev] FROM EXTERNAL PROVIDER;\nGRANT SELECT ON OBJECT::dbo.daily_sales TO [app-reports-dev];\n\n-- db_datareader would allow every table, including etl and stg.","lang":"sql"}
```

```exercise
{"task":"Write the az command that lets the Data Factory identity (its ID is in $ADF_ID) read secrets in `kv-brewbox-dev`, and nothing more.","hint":"Use the role Key Vault Secrets User, with the vault's resource ID as the scope.","solution":"KV_ID=$(az keyvault show --name kv-brewbox-dev --query id -o tsv)\n\naz role assignment create \\\n  --assignee-object-id \"$ADF_ID\" \\\n  --assignee-principal-type ServicePrincipal \\\n  --role \"Key Vault Secrets User\" \\\n  --scope \"$KV_ID\"","lang":"bash"}
```

## Check yourself

```quiz
[{"q":"Data Factory must read from Azure SQL. What is the best way to sign in?","options":["A SQL user with its password in Key Vault","The factory's managed identity","A shared admin login"],"answer":1,"why":"With a managed identity there is no secret to store, leak or change. Key Vault is the second choice."},{"q":"Which role lets an application read secret values and nothing else?","options":["Key Vault Reader","Key Vault Administrator","Contributor","Key Vault Secrets User"],"answer":3,"why":"Reader sees only names and settings. Secrets User can read the values."},{"q":"What do you pay for while a serverless database is paused?","options":["Storage only","Nothing","Full compute"],"answer":0,"why":"The data still has to be kept. Compute stops until the next connection."},{"q":"Why load a staging table first?","options":["It uses less storage","Azure SQL requires it","The real table then changes in one transaction, so readers never see half a load"],"answer":2,"why":"Loading can be slow and can fail. The final switch is short and either happens completely or not at all."},{"q":"You are moving an old SQL Server that uses SQL Agent jobs and queries across databases. What fits best?","options":["Azure SQL Database","Azure SQL Managed Instance","Key Vault"],"answer":1,"why":"Managed Instance supports those instance-level features. Azure SQL Database does not have SQL Agent."}]
```

```cards
[{"q":"vCore versus DTU","a":"vCore: choose cores and storage separately. DTU: a fixed bundle."},{"q":"Serverless compute tier","a":"Scales between two limits and can pause when idle."},{"q":"CREATE USER ... FROM EXTERNAL PROVIDER","a":"Creates a database user for an Entra identity, with no password."},{"q":"Purge protection","a":"Stops deleted vaults and secrets from being removed for good before the retention time ends."},{"q":"DefaultAzureCredential","a":"Finds a way to sign in: your az login locally, a managed identity in Azure."},{"q":"Why one vault per environment?","a":"A leak or mistake in development cannot reach production secrets."}]
```

## Sources

- [Serverless compute tier for Azure SQL Database](https://learn.microsoft.com/en-us/azure/azure-sql/database/serverless-tier-overview)
- [Entra-only authentication](https://learn.microsoft.com/en-us/azure/azure-sql/database/authentication-azure-ad-only-authentication)
- [vCore purchasing model](https://learn.microsoft.com/en-us/azure/azure-sql/database/service-tiers-sql-database-vcore)
- [Key Vault access with Azure RBAC](https://learn.microsoft.com/en-us/azure/key-vault/general/rbac-guide)
- [Key Vault soft delete](https://learn.microsoft.com/en-us/azure/key-vault/general/soft-delete-overview)
