---
title: Purview and network security
level: advanced
minutes: 40
summary: Close a data platform to the public internet with private endpoints, and plan data governance around Purview's announced changes.
---

## The problem

An auditor visits BrewBox and asks three questions. "Can your data lake be reached from the internet?" "Which tables contain customer emails?" "If this column is wrong, which reports are wrong too?"

The honest answers are: yes, not sure, and not sure. The first is a **network** question. The other two are **governance** questions: knowing what data you have, where it came from and who may use it.

This lesson starts with the network, because its parts are stable. Then it covers governance, where Microsoft's advice has changed.

## Two locks, not one

By default a storage account has a public address. Anyone can knock, but only a caller with permission gets in. The permission is the first lock, covered in [Entra ID, RBAC and managed identities](#/09-azure/02-entra-rbac).

Network rules are a second lock. If someone steals a valid token, they still cannot use it from their own laptop at home. You want both, because each one can fail.

There are three levels of network control:

| Level | What it does | Limits |
| --- | --- | --- |
| Firewall rules | Allow certain public addresses | Traffic still goes to a public address. Lists grow old |
| Service endpoint | Allow a chosen subnet over Azure's network | The service keeps its public address. Not usable from your office |
| Private endpoint | Give the service a **private address inside your network** | More setup, mostly DNS. There is a charge |

For production data, the usual target is private endpoints with public access turned off.

## How a private endpoint works

A **virtual network** (VNet) is your own private network in Azure, cut into **subnets**. A **private endpoint** is a network card in a subnet, with an address such as `10.10.2.5`, that leads to one resource.

The program's address does not change. It still calls `stbrewboxdev.dfs.core.windows.net`. **DNS**, the system that turns names into addresses, gives a different answer inside your network.

```flow
{"title":"A name lookup inside the network","nodes":[{"id":"job","label":"Spark job in the VNet","col":0,"row":1,"detail":"Asks for `stbrewboxdev.dfs.core.windows.net`, as always. No code change is needed."},{"id":"dns","label":"Private DNS zone","col":1,"row":0,"detail":"`privatelink.dfs.core.windows.net`. It answers **10.10.2.5**. The zone must be linked to the VNet."},{"id":"pe","label":"Private endpoint","col":2,"row":1,"detail":"The network card with the private address."},{"id":"st","label":"Storage account","col":3,"row":1,"detail":"Public access is **disabled**. It still checks the caller's role."},{"id":"net","label":"Laptop on the internet","col":0,"row":2,"detail":"DNS gives it the public address, and the storage account refuses the connection."}],"edges":[["job","dns","which address?"],["dns","job","10.10.2.5"],["job","pe","private traffic"],["pe","st","private link"],["net","st","refused"]]}
```

Each kind of service has its own zone:

| Service | Private DNS zone |
| --- | --- |
| ADLS Gen2 (`dfs`) | `privatelink.dfs.core.windows.net` |
| Blob storage (`blob`) | `privatelink.blob.core.windows.net` |
| Azure SQL | `privatelink.database.windows.net` |
| Key Vault | `privatelink.vaultcore.azure.net` |
| Event Hubs | `privatelink.servicebus.windows.net` |
| Azure Databricks | `privatelink.azuredatabricks.net` |

> **Warning:** ADLS Gen2 needs **two** private endpoints, `dfs` and `blob`. Many tools use both addresses, and with only one some operations fail in confusing ways.

## Worked example: closing the lake

```bash
RG=rg-brewbox-dev
LAKE_ID=$(az storage account show -g $RG -n stbrewboxdev --query id -o tsv)

az network vnet create -g $RG -n vnet-brewbox-dev \
  --address-prefix 10.10.0.0/16 \
  --subnet-name snet-endpoints --subnet-prefixes 10.10.2.0/24

for SUB in dfs blob; do
  ZONE="privatelink.$SUB.core.windows.net"

  az network private-endpoint create -g $RG -n "pe-lake-$SUB" \
    --vnet-name vnet-brewbox-dev --subnet snet-endpoints \
    --private-connection-resource-id "$LAKE_ID" \
    --group-id "$SUB" --connection-name "lake-$SUB"

  az network private-dns zone create -g $RG -n "$ZONE"

  az network private-dns link vnet create -g $RG -n "link-$SUB" \
    --zone-name "$ZONE" --virtual-network vnet-brewbox-dev \
    --registration-enabled false

  az network private-endpoint dns-zone-group create -g $RG \
    --endpoint-name "pe-lake-$SUB" --name default \
    --private-dns-zone "$ZONE" --zone-name "$SUB"
done

# Last step, only after testing from inside the network:
az storage account update -g $RG -n stbrewboxdev --public-network-access Disabled
```

The `dns-zone-group` keeps the DNS record correct if the address changes. Test from a machine in the VNet:

```bash
nslookup stbrewboxdev.dfs.core.windows.net
```

Example output (shortened):

```text
Name:    stbrewboxdev.privatelink.dfs.core.windows.net
Address: 10.10.2.5
```

If you see a public address, the DNS zone is missing or not linked. That is the cause of most private endpoint problems.

## Letting the services in

Once the public door is closed, your own services are outside too. Each needs a way in:

- **Data Factory**: create an Azure integration runtime in a **managed virtual network** and add **managed private endpoints** to storage, SQL and Key Vault. Someone must approve each on the target resource. You cannot switch an existing global runtime into the managed network, so create a new one.
- **Azure Databricks**: classic compute uses VNet injection and reaches private endpoints in your network. Serverless compute runs outside your VNet, so it needs its own private connections, set up in the Databricks account.
- **People**: developers connect through a VPN or a virtual machine reached with Azure Bastion.
- **Partners** who send files: give them a separate landing account, with its own rules. Do not open the main lake for them.

```steps
{"title":"Closing a live platform without breaking it","steps":[{"title":"List the callers","text":"Turn on storage logs and collect the caller addresses for two weeks. There is always one that nobody remembers."},{"title":"Build the private way","text":"Create endpoints, DNS and managed private endpoints while public access is still on."},{"title":"Move one caller at a time","text":"Check in the logs that each now arrives from a private address."},{"title":"Close public access in development","text":"Run a full daily load. Fix what breaks."},{"title":"Close production","text":"Do it at a quiet hour. Reopening is one command, so write it down first."}]}
```

## Governance: what a catalog gives you

Three terms:

- A **catalog** is a searchable list of data with owners and descriptions.
- **Classification** marks what a column holds, such as an email address.
- **Lineage** shows how data flows from source to report. It answers "what breaks if I change this?"

For years the Azure answer was Microsoft Purview: scan your sources, search the catalog, see the lineage.

**That has changed.** Microsoft has announced the retirement of Purview's **data governance** part: Unified Catalog, Data Map and the classic Azure Purview catalog. New data governance accounts can no longer be created. Existing ones are in maintenance mode, with support until 12 November 2027. Governance is moving to the **OneLake catalog** in Fabric.

Two points are often mixed up:

- Purview's **security and compliance** part is **not** affected. Sensitivity labels, data loss prevention and audit continue.
- The OneLake catalog is not a one-to-one replacement. Microsoft itself names gaps, including scanning of sources outside Fabric, depth of the business glossary and data quality.

So what should you do?

| Your situation | Sensible choice |
| --- | --- |
| New project on Fabric | OneLake catalog, plus sensitivity labels from Purview |
| New project on Databricks | Unity Catalog: permissions, lineage, tags and search are built in |
| Many different systems | Compare independent catalogs, or combine the platform catalogs with a small shared glossary |
| Purview Data Governance in use today | Keep it running, stop new custom work, export the glossary and plan the move before November 2027 |

## Worked example: governance as code

You do not need a large tool to begin. In Unity Catalog, write down the meaning and the sensitivity next to the table, in the same repository as the pipeline:

```sql
COMMENT ON TABLE brewbox_dev.silver.customers IS
  'One row per customer. Owner: grp-data-engineers. Updated daily by 05:00 UTC.';

ALTER TABLE brewbox_dev.silver.customers
  ALTER COLUMN email SET TAGS ('pii' = 'email');

-- Analysts see masked values, the support group sees the real ones
CREATE OR REPLACE FUNCTION brewbox_dev.silver.mask_email(email STRING)
RETURNS STRING
RETURN CASE
  WHEN is_account_group_member('grp-support') THEN email
  ELSE concat('***@', split_part(email, '@', 2))
END;

ALTER TABLE brewbox_dev.silver.customers
  ALTER COLUMN email SET MASK brewbox_dev.silver.mask_email;
```

Now the auditor's second question is a query:

```sql
SELECT schema_name, table_name, column_name, tag_value
FROM   brewbox_dev.information_schema.column_tags
WHERE  tag_name = 'pii';
```

Tags are only as good as the habit behind them. Make a pull request fail if a new table has no owner and no comment.

## In production

- **Encryption.** Azure encrypts stored data by default with keys that Microsoft manages. Some regulations ask for your own key in Key Vault (a customer-managed key). If that key is lost, so is the data. Use it only when required.
- **Outbound traffic matters too.** Private endpoints stop strangers from coming in. They do not stop a notebook from sending data out. Control outgoing traffic with a firewall if data theft is a concern.
- **"Allow trusted Microsoft services"** is a broad exception in service firewalls. Prefer a rule for a single resource, or managed private endpoints. For Synapse, Microsoft is withdrawing its use, so check Azure Updates.
- **Azure Policy** can refuse the creation of storage accounts with public access. A rule that acts by itself beats a wiki page.
- **Logs are part of security.** Send storage, SQL and Key Vault logs to one Log Analytics workspace, and review who reads sensitive data.

## Common mistakes

- **Endpoint without DNS.** Symptom: connections time out or are refused with "public access is not permitted". Fix: create the zone, link it to the VNet and test with `nslookup`.
- **Only the `dfs` endpoint.** Symptom: listing works but some tools fail. Fix: add `blob`.
- **Forgetting to approve a managed private endpoint.** Symptom: it stays "Pending" and the copy times out. Fix: approve it on the target resource.
- **Starting a new Purview governance project.** Symptom: the account cannot be created, or the work must be redone. Fix: use the platform's own catalog.
- **Tagging once, by hand.** Symptom: tags are complete in January and wrong in June. Fix: put them in the table's code and check them in the pull request.

## Practice

```exercise
{"task":"Write the az commands for a private endpoint to the Key Vault `kv-brewbox-dev` in `snet-endpoints`. The group ID for Key Vault is `vault`. Include the DNS zone.","hint":"Same four steps as the lake: endpoint, zone, link, zone group. The zone is privatelink.vaultcore.azure.net.","solution":"RG=rg-brewbox-dev\nKV_ID=$(az keyvault show -n kv-brewbox-dev --query id -o tsv)\nZONE=privatelink.vaultcore.azure.net\n\naz network private-endpoint create -g $RG -n pe-kv \\\n  --vnet-name vnet-brewbox-dev --subnet snet-endpoints \\\n  --private-connection-resource-id \"$KV_ID\" \\\n  --group-id vault --connection-name kv\n\naz network private-dns zone create -g $RG -n $ZONE\naz network private-dns link vnet create -g $RG -n link-kv \\\n  --zone-name $ZONE --virtual-network vnet-brewbox-dev --registration-enabled false\naz network private-endpoint dns-zone-group create -g $RG \\\n  --endpoint-name pe-kv --name default --private-dns-zone $ZONE --zone-name vault","lang":"bash"}
```

```exercise
{"task":"A manager says: \"Purview is being shut down, so we must remove all our sensitivity labels.\" Correct this in two or three sentences.","hint":"Which half of Purview is affected?","solution":"Only the data governance half is being retired: Unified Catalog, Data Map and the classic catalog, with support until 12 November 2027.\nSensitivity labels belong to the security and compliance half, which continues, so we keep them.\nWhat we need is a plan to move the catalog and glossary, for example to the OneLake catalog or Unity Catalog.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"What does a private endpoint give a storage account?","options":["A faster disk","A private address in your virtual network","A new account name"],"answer":1,"why":"The account keeps its name. Inside the VNet, DNS turns that name into the private address."},{"q":"From a machine in the VNet, `nslookup` shows a public address. What is most likely wrong?","options":["The private DNS zone is missing or not linked","The role assignment is missing","The storage account is full"],"answer":0,"why":"Name lookup has nothing to do with roles. Check the zone, its link and the record."},{"q":"Which two sub-resources should you connect for ADLS Gen2?","options":["file and queue","table and web","dfs and blob"],"answer":2,"why":"Tools use both addresses for the same data."},{"q":"What is true of Purview in December 2026?","options":["All of Purview has been switched off","It is the recommended catalog for new projects","Only audit is being retired","Data governance is being retired, while security and compliance continue"],"answer":3,"why":"Support for the governance part ends on 12 November 2027. Labels, data loss prevention and audit are not affected."},{"q":"Why have network rules if permissions are already correct?","options":["A stolen token cannot be used from outside the network","Permissions stop working without them","They make queries cheaper"],"answer":0,"why":"They are a second, independent lock."}]
```

```cards
[{"q":"Private endpoint","a":"A network card with a private address in your subnet that leads to one Azure resource."},{"q":"Service endpoint versus private endpoint","a":"With a service endpoint the resource keeps its public address. A private endpoint gives it one in your network."},{"q":"Managed private endpoint","a":"A private endpoint inside a service's own managed network, such as Data Factory's. It must be approved on the target."},{"q":"Lineage","a":"The path of data from source to report. It shows what a change will affect."},{"q":"End of support for Purview Data Governance","a":"12 November 2027."},{"q":"Column mask","a":"A function that decides, per reader, whether a column's real value is shown."}]
```

## Sources

- [Private endpoints for storage](https://learn.microsoft.com/en-us/azure/storage/common/storage-private-endpoints)
- [Private DNS zone values](https://learn.microsoft.com/en-us/azure/private-link/private-endpoint-dns)
- [Data Factory managed virtual network](https://learn.microsoft.com/en-us/azure/data-factory/managed-virtual-network-private-endpoint)
- [Purview data governance deprecation](https://aka.ms/DG-Deprecation)
- [From Purview Data Governance to the OneLake catalog](https://techcommunity.microsoft.com/blog/analyticsonazure/from-purview-data-governance-to-the-fabric-onelake-catalog/4573422)
- [Row filters and column masks in Unity Catalog](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/filters-and-masks/)
