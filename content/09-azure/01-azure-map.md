---
title: The Azure data map
level: beginner
minutes: 25
summary: Name the main Azure data services, say what job each one does, and pick a sensible starting set for a new project.
---

## The problem

You join BrewBox, a small online coffee shop. Orders sit in a SQL database. Coffee machines in cafes send temperature readings every few seconds. The finance team wants a daily revenue report, and it must be ready by 7 a.m.

You open the Azure portal and see hundreds of services. Several appear to do the same thing. Two are called "Data Factory". One old blog says to use Synapse, a newer one says Fabric, and a colleague says Databricks.

You do not need to know every service. You need a map: what jobs exist in a data platform, and which service does each job. This lesson is that map. The other lessons in this track visit each place on it.

## How Azure is organised

Four words appear everywhere, from largest to smallest:

- **Tenant**: your company's directory of people and apps, held in Microsoft Entra ID. One company usually has one.
- **Subscription**: a billing and limits boundary. Many teams have one for development and another for production.
- **Resource group**: a folder for things that live and die together. Delete the group and everything in it goes.
- **Resource**: one actual thing, such as a storage account or a database.

Every resource also has a **region**, the part of the world where it runs. Keep storage and the compute that reads it in the same region. Data crossing regions is slower and is billed as network traffic.

```bash
# Sign in, choose a subscription, create a resource group
az login
az account set --subscription "sub-data-dev"
az group create \
  --name rg-brewbox-dev \
  --location westeurope \
  --tags env=dev owner=data-team

# See what is inside it
az resource list --resource-group rg-brewbox-dev --output table
```

`az` is the Azure command line tool. The same actions are available in the portal, but commands can be saved, reviewed and repeated.

## The jobs in a data platform

Every platform does the same handful of jobs. Learn the jobs first, then attach service names to them.

```flow
{"title":"BrewBox on Azure: which service does which job","nodes":[{"id":"sql","label":"Azure SQL (orders)","col":0,"row":0,"detail":"The shop's **operational database**. It serves the website, so analytics must not slow it down."},{"id":"iot","label":"Coffee machines","col":0,"row":2,"detail":"Devices that send small messages all day. The data never stops, so there is no end of file to wait for."},{"id":"adf","label":"Data Factory","col":1,"row":0,"detail":"**Moves and schedules**. It copies data from A to B, runs other tools in the right order and retries failures."},{"id":"eh","label":"Event Hubs","col":1,"row":2,"detail":"**Receives streams**. It stores events for a set time so several readers can use them at their own speed."},{"id":"lake","label":"ADLS Gen2","col":2,"row":1,"detail":"**Stores files**. The data lake: cheap, huge and readable by every engine on this map."},{"id":"dbx","label":"Azure Databricks","col":3,"row":1,"detail":"**Transforms** with Spark and SQL. Cleans raw files and builds trusted tables. Fabric Spark does the same job inside Fabric."},{"id":"serve","label":"SQL warehouse","col":4,"row":1,"detail":"**Serves queries** to people and reports. This can be a Databricks SQL warehouse, a Fabric warehouse or, in older estates, a Synapse dedicated SQL pool."},{"id":"bi","label":"Power BI","col":5,"row":1,"detail":"**Shows** the numbers. Business users normally see only this box."}],"edges":[["sql","adf","read"],["adf","lake","daily copy"],["iot","eh","events"],["eh","lake","stream"],["lake","dbx","read"],["dbx","serve","tables"],["serve","bi","queries"]]}
```

Three more services sit around the whole picture rather than inside it:

- **Microsoft Entra ID** decides who you are. **Azure RBAC** (role-based access control) decides what you may do. See [the next lesson](#/09-azure/02-entra-rbac).
- **Key Vault** holds passwords and keys that you cannot avoid having.
- **Azure Monitor** collects logs, measurements and alerts.

## Old names, new names and what to choose now

Azure's data services have changed a lot, so articles age quickly. This table is the state of Microsoft's documentation in December 2026.

| Service | Status | What to do in a new project |
| --- | --- | --- |
| Data Factory (ADF) | Supported. Microsoft calls Data Factory in Fabric its "next generation" | Microsoft says to start with Fabric Data Factory if you are new. ADF is still a good fit when you need features Fabric lacks |
| Synapse Analytics | Supported, no retirement date announced for the whole service | Start elsewhere: Microsoft points new warehouse and Spark work to Fabric |
| Synapse Data Explorer pools | Retired on 7 October 2025 | Use Eventhouse in Fabric |
| Stream Analytics | Supported. Its Power BI output stops on 31 October 2027 | Fine for simple SQL on streams. For new real-time dashboards look at Fabric Real-Time Intelligence |
| Azure Databricks | Actively developed | A main choice for Spark and lakehouse work |
| Microsoft Fabric | Actively developed, Microsoft's strategic analytics platform | The default suggestion in Microsoft's own guides |
| Purview data governance | Being retired. New accounts cannot be created | Use the OneLake catalog in Fabric, or Unity Catalog in Databricks |

Notice the difference between "strategic" and "retired". Thousands of companies run ADF and Synapse today and will for years. You will be asked to support them, so this track teaches them. It also tells you when to pick something else for new work.

## PaaS or SaaS: the real fork in the road

**PaaS** (platform as a service) means you create separate resources and connect them: a storage account, a factory, a Databricks workspace. You control networks, identities and sizes. You also own the wiring.

**SaaS** (software as a service) means you sign in and the pieces are already joined. Fabric works like this. There is one storage layer called OneLake, and you buy one shared pool of compute called a **capacity**.

| Question | Leans to separate Azure services | Leans to Fabric |
| --- | --- | --- |
| Who builds? | Engineers who are happy with code and networks | A mixed team with many Power BI users |
| Network rules | Strict private networking on every part | Standard, or covered by the options Fabric has |
| Existing skills | Spark and Databricks | Power BI and T-SQL |
| Cost style | Pay for each service as you use it | One capacity that everything shares |

A mix is normal too. Databricks can build tables that Fabric reads without copying them.

## A sensible first build

For BrewBox, with one engineer and a daily report, start small:

```steps
{"title":"Growing the platform one need at a time","steps":[{"title":"Land the data","text":"Copy orders into the lake every night with one Data Factory pipeline. Keep the raw files exactly as they arrived.","code":"lake/raw/orders/load_date=2026-12-01/orders.parquet"},{"title":"Clean and model","text":"One Databricks job (or Fabric notebook) removes duplicates and builds a daily revenue table."},{"title":"Serve","text":"Power BI reads the revenue table. Finance has its report. **Stop here until someone needs more.**"},{"title":"Add the stream","text":"Only when the operations team needs to react to a hot machine within minutes do you add Event Hubs and a streaming job."},{"title":"Harden","text":"Add private networking, alerts, separate environments and deployment pipelines before other teams depend on it."}]}
```

The trade-off: every extra service adds a bill, a permission model and one more thing that can fail at 3 a.m. Add one when a real need appears, not because a diagram looks empty.

## In production

Real estates differ from the neat map in a few ways.

**There are several copies of it.** Development, test and production each get their own resource group, often their own subscription. Names carry the environment, such as `rg-brewbox-prod`. Nobody creates production resources by hand. They come from code such as Bicep or [Terraform](#/07-orchestration-quality/09-terraform).

**Tags matter.** A tag is a small label on a resource, such as `owner=data-team`. Without tags nobody can say who owns a cost.

**Not every service exists in every region.** Check availability before you promise a design. Rules about where data may be stored can also decide the region for you.

**Status changes.** Before starting a build, read the first page of each service's documentation. Microsoft puts retirement and direction notices there.

> **Interview:** A common question is "How would you choose between Synapse, Databricks and Fabric?" A strong answer names the team's skills, the network needs and the existing estate, then says that Microsoft directs new warehouse work to Fabric. A weak answer names a favourite tool.

## Common mistakes

- **Learning services instead of jobs.** Symptom: you know ten product names but cannot say why one is in the design. Fix: describe the job first ("receive events"), then the service.
- **Building on an old tutorial.** Symptom: the button or the service in the article no longer exists. Fix: check the date and the product's overview page on Microsoft Learn.
- **Resources spread over regions.** Symptom: slow reads and an unexpected network charge. Fix: one region per environment unless there is a written reason.
- **Everything in one resource group.** Symptom: nobody dares delete anything. Fix: one group per project and environment.
- **Starting with streaming.** Symptom: an expensive always-on job feeds a report read once a day. Fix: ask how quickly someone will act on the data.

## Practice

```exercise
{"task":"BrewBox opens a loyalty programme. A partner drops a CSV file of points on an SFTP server each night. Marketing wants a weekly report joining points with orders. List the jobs that need doing and one Azure service for each. Which service from the map do you **not** need?","hint":"Is anything here happening in real time? Who reads the result, and how often?","solution":"Move:      Data Factory (or Fabric Data Factory) copies the CSV from SFTP into the lake nightly\nStore:     ADLS Gen2 (or OneLake) keeps the raw CSV\nTransform: Databricks or Fabric Spark cleans points and joins orders\nServe:     a SQL warehouse exposes the weekly table\nShow:      Power BI\nProtect:   Key Vault holds the SFTP password; Entra ID and RBAC control access\n\nNot needed: Event Hubs and Stream Analytics. A nightly file and a weekly report are batch work.","lang":"text"}
```

```exercise
{"task":"Write the `az` commands to create a production resource group called `rg-brewbox-prod` in North Europe with tags for environment and owner, then list all groups owned by the data team.","hint":"`az group list` accepts `--tag key=value`.","solution":"az group create \\\n  --name rg-brewbox-prod \\\n  --location northeurope \\\n  --tags env=prod owner=data-team\n\naz group list --tag owner=data-team --output table","lang":"bash"}
```

## Check yourself

```quiz
[{"q":"Which service is mainly for copying data on a schedule and running steps in order?","options":["Event Hubs","Data Factory","Key Vault","ADLS Gen2"],"answer":1,"why":"Data Factory moves and orchestrates. Event Hubs also receives data, but it is for continuous event streams, not scheduled copies."},{"q":"You start a brand new warehouse project today. What does Microsoft's documentation suggest first?","options":["Synapse dedicated SQL pool","Synapse Data Explorer","Fabric Data Warehouse"],"answer":2,"why":"The Synapse SQL pages tell newcomers to start with Fabric Data Warehouse. A dedicated SQL pool still works, which makes it tempting, but it is not where new investment goes."},{"q":"What is a resource group?","options":["A container for resources that share a lifecycle","A group of users","A billing account for the whole company","A physical data centre"],"answer":0,"why":"Resources that are created and deleted together share a group. Billing boundaries are subscriptions, and user groups live in Entra ID."},{"q":"Is Azure Synapse Analytics retired?","options":["Yes, all of it","No, but Data Explorer pools are, and new work is pointed to Fabric","No, and nothing about it has changed"],"answer":1,"why":"There is no announced retirement of the whole service. One part, Data Explorer, was retired in October 2025, and Microsoft calls Fabric its strategic platform."},{"q":"Why keep compute and storage in the same region?","options":["Azure refuses to connect them otherwise","Tags only work in one region","It avoids slow reads and cross-region network charges"],"answer":2,"why":"Cross-region access usually works, which is why people do it by accident. It costs time and money."}]
```

```cards
[{"q":"Tenant","a":"A company's directory of identities in Microsoft Entra ID."},{"q":"Subscription","a":"A boundary for billing and limits that holds resource groups."},{"q":"ADLS Gen2 does which job?","a":"Stores files of any kind. It is the data lake."},{"q":"Event Hubs does which job?","a":"Receives and keeps streams of events for many readers."},{"q":"PaaS versus SaaS in Azure data","a":"PaaS: separate services you connect yourself. SaaS: Fabric, already joined, on one shared capacity."},{"q":"What replaced Synapse Data Explorer?","a":"Eventhouse in Microsoft Fabric."}]
```

## Sources

- [Choose an analytical data store in Azure](https://learn.microsoft.com/en-us/azure/architecture/data-guide/technology-choices/analytical-data-stores)
- [Introduction to Azure Data Factory](https://learn.microsoft.com/en-us/azure/data-factory/introduction)
- [Synapse Spark version support, including the statement on Synapse's future](https://learn.microsoft.com/en-us/azure/synapse-analytics/spark/apache-spark-version-support)
- [What is Microsoft Fabric](https://learn.microsoft.com/en-us/fabric/fundamentals/microsoft-fabric-overview)
- [Microsoft Purview data governance, with the retirement notice](https://learn.microsoft.com/en-us/purview/data-governance-overview)
