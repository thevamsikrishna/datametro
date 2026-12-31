---
title: ADLS Gen2
level: beginner
minutes: 30
summary: Create a data lake on Azure Storage, lay out its folders, control access to them and keep storage costs under control.
---

## The problem

BrewBox needs one place for everything: order extracts, sensor readings, partner CSV files and the clean tables built from them. A database is a poor fit. The files come in many shapes, there are a lot of them, and most are read only now and then.

You want cheap storage of any size, readable by Spark, SQL engines and Data Factory. You also want real folders, so that a job can rename a finished folder in one step, and permissions per folder, so that analysts cannot open raw customer data.

That is **Azure Data Lake Storage**, usually called ADLS Gen2. The older Gen1 is retired, and Microsoft's own pages now often drop the "Gen2".

## It is a storage account with one switch on

ADLS Gen2 is not a separate product. It is an ordinary Azure Storage account with a setting called **hierarchical namespace** (HNS) turned on.

Without it, blob storage is flat. A blob named `raw/orders/a.parquet` is one long name that happens to contain slashes. To "rename a folder" with a million files, a tool must copy and delete a million blobs.

With HNS, folders are real. Renaming or deleting a directory is one atomic operation: it either happens or it does not. Many data jobs write to a temporary folder and rename it at the end, so this matters.

The words you need:

- **Storage account**: the top level. Its name is unique across all of Azure, 3 to 24 characters, lowercase letters and digits only.
- **Container** (also called a file system): the first split inside the account.
- **Directory** and **file**: what they sound like.

```flow
{"title":"One lake, three zones","nodes":[{"id":"adf","label":"Data Factory","col":0,"row":0,"detail":"Writes source extracts. It needs write access to **raw** only."},{"id":"raw","label":"raw","col":1,"row":0,"detail":"Exact copies of the source, never edited. If a later step has a bug, you rebuild from here."},{"id":"spark","label":"Spark job","col":2,"row":0,"detail":"Reads raw, writes curated. It fixes types, removes duplicates and applies business rules."},{"id":"cur","label":"curated","col":3,"row":0,"detail":"Clean Delta tables that people query. Analysts get read access here and nowhere else."},{"id":"sand","label":"sandbox","col":3,"row":1,"detail":"Space for experiments, with a rule that deletes files after 30 days."},{"id":"bi","label":"Reports","col":4,"row":0,"detail":"Power BI and SQL engines read curated tables."}],"edges":[["adf","raw","copy"],["raw","spark","read"],["spark","cur","write"],["cur","bi","query"],["cur","sand","experiments"]]}
```

## Create one

```bash
RG=rg-brewbox-dev
LAKE=stbrewboxdev

az storage account create \
  --name $LAKE \
  --resource-group $RG \
  --location westeurope \
  --sku Standard_ZRS \
  --kind StorageV2 \
  --enable-hierarchical-namespace true \
  --min-tls-version TLS1_2 \
  --allow-blob-public-access false \
  --allow-shared-key-access false

for c in raw curated sandbox; do
  az storage fs create --name $c --account-name $LAKE --auth-mode login
done

az storage fs directory create \
  --file-system raw --name orders \
  --account-name $LAKE --auth-mode login
```

`--auth-mode login` uses your Entra sign-in instead of an account key. You need a Storage Blob Data role for the last commands. See [Entra ID and RBAC](#/09-azure/02-entra-rbac).

HNS is best chosen on day one. An existing account can be upgraded, but the upgrade cannot be undone.

## Two addresses for the same file

The same file has two endpoints, and mixing them up is a classic beginner problem.

| Endpoint | Looks like | Used by |
| --- | --- | --- |
| Blob | `https://stbrewboxdev.blob.core.windows.net/raw/orders/a.parquet` | General storage tools |
| Data Lake (DFS) | `https://stbrewboxdev.dfs.core.windows.net/raw/orders/a.parquet` | Folder-aware tools |
| ABFS path | `abfss://raw@stbrewboxdev.dfs.core.windows.net/orders/a.parquet` | Spark. The extra `s` means encrypted |

In Spark:

```python
path = "abfss://raw@stbrewboxdev.dfs.core.windows.net/orders/"
df = spark.read.parquet(path)
df.printSchema()
```

Older notebooks use `wasbs://` or `/mnt/...` paths. The WASB driver is deprecated, and so are mounts in Databricks. Use `abfss://`, or better, table names managed by a catalog.

## A folder layout that survives

Good layouts are boring and predictable:

```text
raw/
  orders/                       <- source table
    load_date=2026-12-01/       <- when we loaded it
      orders_0001.parquet
    load_date=2026-12-02/
      orders_0001.parquet
  machine_events/
    event_date=2026-12-01/
curated/
  sales/
    fact_orders/                <- a Delta table: do not touch the files by hand
```

Three rules explain it:

- **Source first, date second.** You nearly always ask for "orders, this day". A date at the top would scatter each table across thousands of folders.
- **`name=value` folders.** Spark and SQL engines read `load_date=2026-12-01` as a column and skip folders that do not match a filter. This is called **partition pruning**.
- **Not too many partitions.** Aim for files of roughly 100 MB or more. A folder per hour with 200 KB inside makes every query open thousands of tiny files.

## Who may open which folder

Two systems work together.

**Azure RBAC** is coarse. A role on the account or a container covers all data in it.

**ACLs** (access control lists) are fine-grained. Each directory and file has a list saying who may read (R), write (W) and execute (X). On a directory, X means "may pass through".

Azure checks in this order: roles first, then ACLs. If a role already allows the action, ACLs are not looked at.

> **Warning:** An ACL cannot take away what a role has given. If analysts have Storage Blob Data Reader on the account, no ACL will hide a folder from them.

To read `curated/sales/a.parquet` using only ACLs, a user needs X on the container root, X on `sales` and R on the file. Forgetting X on a parent folder is the most common ACL problem.

An **access ACL** applies to an item now. A **default ACL** is a template on a directory for children created later. It does not change files that already exist.

```bash
GRP=00000000-0000-0000-0000-000000000000   # group object ID, placeholder

# Pass through the container root
az storage fs access update-recursive --file-system curated --path / \
  --acl "group:$GRP:--x" --account-name $LAKE --auth-mode login

# Read sales now, and everything created there later
az storage fs access update-recursive --file-system curated --path sales \
  --acl "group:$GRP:r-x,default:group:$GRP:r-x" \
  --account-name $LAKE --auth-mode login
```

The first command is recursive, so it also puts X on everything below the root. X without R does not allow reading, but in a large lake you would set only the root item instead.

Which to use? Use RBAC per container for most cases. Use ACLs when one container must hold folders for different groups. If people reach data through Unity Catalog or Fabric, set permissions there and keep direct storage access for services only.

## Copies and tiers

**Redundancy** is how many copies Azure keeps and where:

- **LRS**: copies in one data centre. Cheapest. Suits data you can load again.
- **ZRS**: copies across three or more availability zones in one region. Microsoft recommends this in the primary region for data lakes.
- **GRS and GZRS**: also copied to a second region, a little later.

Redundancy is not a backup. If you delete a file, every copy is deleted. Turn on soft delete so that deleted blobs can be restored for some days.

**Access tiers** trade storage cost against access cost. Colder tiers cost less to keep and more to read, and have a minimum stay.

| Tier | Minimum days | Read speed |
| --- | --- | --- |
| Hot | none | Immediate |
| Cool | 30 | Immediate |
| Cold | 90 | Immediate |
| Archive | 180 | Offline. Bringing it back can take up to 15 hours |

A **lifecycle policy** moves or deletes files by age, automatically:

```json
{
  "rules": [
    {
      "name": "age-out-raw-orders",
      "enabled": true,
      "type": "Lifecycle",
      "definition": {
        "filters": { "blobTypes": ["blockBlob"], "prefixMatch": ["raw/orders"] },
        "actions": {
          "baseBlob": {
            "tierToCool": { "daysAfterModificationGreaterThan": 60 },
            "delete": { "daysAfterModificationGreaterThan": 730 }
          }
        }
      }
    }
  ]
}
```

```bash
az storage account management-policy create \
  --account-name $LAKE --resource-group $RG --policy @policy.json
```

## In production

- **Never point a lifecycle rule at a Delta table folder.** Delta decides which files are live. A rule that deletes old files deletes live data that simply has not changed.
- **Close the network.** Set the firewall to deny by default and use private endpoints. Storage needs one for `blob` and one for `dfs`. See [Purview and network security](#/09-azure/12-purview-security).
- **Know what HNS lacks.** Blob versioning, change feed and point-in-time restore are not supported with hierarchical namespace on. Plan recovery with soft delete, Delta history and copies.
- **Split accounts by reason.** One account per environment is the minimum. Limits, networking and keys apply per account, so very large or very sensitive data often gets its own.
- **Watch transactions, not only size.** Storage bills operations as well as gigabytes. Millions of tiny files cost more in requests than in space. See the [pricing page](https://azure.microsoft.com/pricing/details/storage/data-lake/).

## Common mistakes

- **HNS left off.** Symptom: folder renames are slow and ACL commands fail. Fix: enable it at creation, or run the one-way upgrade after testing.
- **Missing execute on a parent.** Symptom: the user has R on the file and still gets 403. Fix: grant X on every folder above it, including the container root.
- **Default ACL expected to fix old files.** Symptom: new files work, old ones do not. Fix: apply an access ACL recursively as well.
- **Archive for data someone needs today.** Symptom: reads fail and the restore takes hours. Fix: use cool or cold for anything that might be queried.
- **Editing raw.** Symptom: you cannot prove what the source sent. Fix: treat raw as write-once and make corrections in the next layer.

## Practice

```exercise
{"task":"Design paths for this: a partner sends one JSON file per store per day (40 stores, about 2 MB each). Queries usually ask for one day across all stores. Write the folder path and say why you did not partition by store.","hint":"How big would each partition be if you used both date and store?","solution":"raw/partner_sales/load_date=2026-12-01/store_001.json\nraw/partner_sales/load_date=2026-12-01/store_002.json\n\nOne day is 40 x 2 MB = 80 MB, a reasonable partition.\nPartitioning by store too would give 40 folders of 2 MB per day: about 14,600 tiny partitions a year.\nKeep the store in the file name and as a column. The next layer writes one compact Delta table.","lang":"text"}
```

```exercise
{"task":"A group has Storage Blob Data Reader on the whole account. A new folder `curated/hr` must be hidden from it. A teammate removes the group from the folder's ACL and says it is done. Is it? What would you do?","hint":"Which system does Azure check first?","solution":"No. The role on the account grants the read, so ACLs are never evaluated.\n\nOptions:\n1. Remove the account-wide role. Assign Storage Blob Data Reader per container and move HR to its own container (simplest).\n2. Remove the role and use ACLs only: r-x on allowed folders, --x on their parents, nothing on hr.\n3. Move HR data to a separate storage account if the rules are very different.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"What turns a storage account into ADLS Gen2?","options":["Choosing the hot tier","Enabling the hierarchical namespace","Creating a container called lake"],"answer":1,"why":"The hierarchical namespace gives real directories and ACLs. Tier and container names do not change how the account works."},{"q":"Which path does Spark use?","options":["abfss://raw@stbrewboxdev.dfs.core.windows.net/orders","https://raw.stbrewboxdev.com/orders","sql://stbrewboxdev/raw/orders"],"answer":0,"why":"`abfss` names the driver, then container@account.dfs. The https form exists for tools, but its host starts with the account name, not the container."},{"q":"A user has R on a file through ACLs but no role, and gets 403. What is most likely missing?","options":["W on the file","A default ACL on the file","X on one of the parent folders"],"answer":2,"why":"You need execute on every directory on the way down. Files cannot have default ACLs, and reading does not need write."},{"q":"You set a default ACL on a folder with 1,000 files. What happens to those files?","options":["Nothing","They all get the new permission","They are deleted and recreated"],"answer":0,"why":"Default ACLs apply only to children created afterwards. Apply an access ACL recursively for existing files."},{"q":"Which storage protects against losing one availability zone at the lowest cost?","options":["LRS","Archive tier","GRS","ZRS"],"answer":3,"why":"ZRS spreads copies over zones in the region. LRS stays in one data centre. GRS adds a second region, but its copies in the primary region are locally redundant."}]
```

```cards
[{"q":"HNS","a":"Hierarchical namespace: real folders, atomic renames and ACLs."},{"q":"RBAC or ACL: which is checked first?","a":"RBAC. If a role allows the action, ACLs are ignored."},{"q":"X on a directory","a":"Permission to pass through it to its children."},{"q":"Default ACL","a":"A template on a directory for items created in it later."},{"q":"Minimum stay: cool, cold, archive","a":"30, 90 and 180 days."},{"q":"Why is ZRS not a backup?","a":"A delete or a bad overwrite is copied to every replica."},{"q":"dfs or blob endpoint?","a":"Both reach the same data. dfs understands folders and ACLs."}]
```

## Sources

- [Azure Data Lake Storage overview](https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-introduction)
- [Access control model](https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-access-control-model)
- [Access control lists](https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-access-control)
- [Access tiers for blob data](https://learn.microsoft.com/en-us/azure/storage/blobs/access-tiers-overview)
- [Feature support in storage accounts](https://learn.microsoft.com/en-us/azure/storage/blobs/storage-feature-support-in-storage-accounts)
- [Azure Storage redundancy](https://learn.microsoft.com/en-us/azure/storage/common/storage-redundancy)
