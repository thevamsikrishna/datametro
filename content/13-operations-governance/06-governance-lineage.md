---
title: Governance, catalogs and lineage
level: advanced
minutes: 40
summary: Set up ownership, a useful catalog and lineage, so people can find, trust and safely change data.
---

## The problem

An analyst searches for "customer" in the warehouse and finds 47 tables: `customers`, `customers_new`, `dim_customer_v2`, `cust_final_FINAL`. She picks one. Her report shows 6.1 million customers. A colleague shows 5.4 million in the same meeting. Both queries are correct. They used different tables with different meanings.

The next week, an engineer deletes a column that "nobody uses". Three dashboards and a machine learning model break.

These are not technical failures. The company does not know what data it has, what it means, who is responsible, and who uses it. **Data governance** is the set of agreements and tools that answers these four questions.

## The four questions

| Question | Answered by | Minimum |
| --- | --- | --- |
| What do we have, and what does it mean? | Catalog and glossary | One description per important table, with its grain |
| Who is responsible? | Ownership | A group with a contact, not a person who may leave |
| Can I trust it? | Quality checks, certification | A visible mark: certified, normal, or deprecated |
| Where does it come from, who uses it? | Lineage | Created automatically from running jobs |

A **catalog** is the searchable list of data assets. *Technical metadata* (columns, types, sizes) is collected by machines. *Business metadata* (meaning, rules, warnings) must be written by people. A catalog with only the first kind is a phone book without names.

A **glossary** defines business words once. "Active customer: a customer with at least one completed order in the last 90 days, without test accounts." Half of all disputes about numbers are disputes about words.

## Roles

- **Owner**: a manager from the business side. Decides who may use the data and what it means.
- **Steward**: knows the data in detail. Writes definitions and follows up on quality problems.
- **Custodian**: usually the data engineer. Stores, protects and delivers the data according to these decisions.
- **Consumer**: uses it, and reports problems.

The common error is to make the data engineer the owner. You can say how a number was calculated. You should not decide whether marketing may see salaries.

## Lineage: the map of how data flows

**Lineage** records which data was made from which. It answers two everyday questions:

- **Upstream**, to find causes: "This number is wrong. What feeds it?"
- **Downstream**, to judge changes: "If I change this column, what breaks?"

It is a graph. Following it takes only a few lines:

```python
from collections import deque
edges = {"crm.customers": ["silver.customers"], "shop.orders": ["silver.orders"],
         "silver.customers": ["gold.customer_360", "gold.daily_sales"],
         "silver.orders": ["gold.daily_sales"], "gold.daily_sales": ["dash.ceo_sales", "ml.demand"],
         "gold.customer_360": ["app.support_screen"]}
def downstream(start):
    seen, queue = [], deque([start])
    while queue:
        for nxt in edges.get(queue.popleft(), []):
            if nxt not in seen: seen.append(nxt); queue.append(nxt)
    return seen
print(downstream("crm.customers"))
upstream = {}
for src, outs in edges.items():
    for o in outs: upstream.setdefault(o, []).append(src)
print(upstream["gold.daily_sales"])
```

```output
['silver.customers', 'gold.customer_360', 'gold.daily_sales', 'app.support_screen', 'dash.ceo_sales', 'ml.demand']
['silver.customers', 'silver.orders']
```

So a change in the CRM table can reach the chief executive's dashboard, a model and a screen used by support staff. That list is what you send **before** a change.

**Table-level** lineage says that `daily_sales` uses `customers`. **Column-level** lineage says that `daily_sales.city` comes from `customers.address_city`. The second is needed for privacy: if a column is labelled personal, everything made from it should be checked as well.

```flow
{"title":"How lineage is collected and used","nodes":[{"id":"job","label":"Jobs run","col":0,"row":0,"detail":"Spark, Airflow, dbt or SQL. While running, each knows its inputs and outputs. Hand-drawn lineage is out of date after two weeks, so it must come from here."},{"id":"ev","label":"Lineage events","col":1,"row":0,"detail":"OpenLineage is an open standard: each run sends JSON with job, run, inputs and outputs. Tools from different vendors can then share one map. Some platforms read their own query logs instead."},{"id":"cat","label":"Catalog","col":2,"row":0,"detail":"Joins lineage with descriptions, owners, labels, quality results and usage. One page per table: what it is, whether it is fresh, who asks for it."},{"id":"find","label":"Find and trust","col":3,"row":0,"detail":"An analyst searches 'customer' and sees the certified table first, with its definition. The 46 others are marked deprecated or are gone."},{"id":"chg","label":"Change safely","col":3,"row":1,"detail":"Before a merge, CI lists everything downstream of the changed columns and informs the owners. Changes that break others need their agreement."},{"id":"inc","label":"Repair faster","col":3,"row":2,"detail":"After an incident, the downstream list is the list of what to rebuild and whom to inform."},{"id":"pol","label":"Labels and policy","col":2,"row":1,"detail":"Column labels such as `personal` control masking. Rules follow the label and not single tables, so a new table is protected on its first day."}],"edges":[["job","ev","each run"],["ev","cat","collect"],["cat","find"],["cat","chg"],["cat","inc"],["pol","cat","labels"]]}
```

Lineage has blind spots. A file exported to a laptop, a Python script without integration, or a spreadsheet that copies numbers are all invisible. "Nothing downstream" means "nothing that we can see". Check the access logs as well before you delete.

## Data contracts

A **data contract** is a written, tested agreement between producer and consumer. It moves problems from the reader's morning to the producer's merge request.

```yaml
name: shop.orders
owner_group: team-orders
grain: one row per order
columns:
  - {name: order_id, type: bigint, unique: true, required: true}
  - {name: status, type: string, allowed: [PLACED, PAID, SHIPPED, CANCELLED]}
  - {name: phone, type: string, label: personal}
freshness: 60 minutes
changes: new optional columns any time; removal or type change needs 30 days notice
```

The file alone changes nothing. It works when CI rejects a release that breaks it, and when a monitor checks the running data against it.

## Changing or removing a table safely

```steps
{"title":"Retiring a table in 45 days","steps":[{"title":"Measure use","text":"Lineage shows known users. Access logs for the last 90 days show the others, including quarterly reports."},{"title":"Offer the replacement","text":"Publish the new table, and a short guide: which old column is which new column, and which numbers will differ."},{"title":"Mark as deprecated","text":"In the catalog, with the end date and the replacement. Message each user found in step 1 personally."},{"title":"Make it uncomfortable","text":"Two weeks before the end, take away rights for one day. Forgotten users will write to you, and you can restore access in a minute."},{"title":"Remove","text":"Delete the job and the table. Keep a backup for an agreed time. Remove the entry in the catalog."}]}
```

## The tools in each environment

| Need | AWS | Azure | Google Cloud | On-prem and open source |
| --- | --- | --- | --- | --- |
| Technical catalog | Glue Data Catalog | Unity Catalog, OneLake catalog | Knowledge Catalog | Hive metastore, Iceberg REST catalog |
| Business catalog | SageMaker Catalog, DataZone | OneLake catalog, Unity Catalog | Knowledge Catalog | DataHub, OpenMetadata, Atlas |
| Lineage | SageMaker Catalog, compatible with OpenLineage | Unity Catalog, Fabric lineage view | Data lineage in Knowledge Catalog | OpenLineage with Marquez, DataHub |
| Access rules | Lake Formation | Unity Catalog, Fabric | IAM, BigQuery policies | Ranger |

Names in this field change quickly, so check before you choose:

- Google renamed Dataplex Universal Catalog to **Knowledge Catalog** in April 2026. The API and roles still use the word `dataplex`. Its lineage is kept for only 30 days, so a yearly job will not be visible.
- Microsoft is retiring the **data governance** part of Purview, including Unified Catalog. New governance accounts can no longer be created, and existing ones are maintained until 12 November 2027. The work moves to Fabric. Purview's security and compliance parts continue.
- Databricks lineage system tables keep a rolling 395 days by default.

If you need lineage for an audit over several years, export it to your own tables.

## In production

**Start with 20 tables, not 20,000.** Choose those behind the most used reports. Give each an owner, a description, a freshness promise and two quality checks. Mark them certified. Then grow.

**Put governance where work happens.** Descriptions belong next to the code, in dbt or in the table's DDL, and are checked in the merge request: no owner, no release. A separate web form that must be filled in later stays empty.

**Automate the rules, and discuss the exceptions.** If each new table needs a meeting of nine people, teams will work around you. Good governance feels like a guard rail and not like a gate.

**Measure usefulness.** The number of catalogued tables means little. Better: the share of queries that use certified tables, the time until an access request is answered, and how many people search the catalog each week.

**Delete.** Every table costs storage, attention and risk. A yearly removal of unused tables does more for trust than another tool.

## Common mistakes

- **Buying a catalog and calling it governance.** Symptom: thousands of entries without descriptions or owners. Fix: agree on roles first and start with the important tables.
- **Owners who are single persons.** Symptom: 30% of tables belong to people who have left. Fix: groups, and an automatic check.
- **Lineage drawn by hand.** Symptom: a beautiful picture of last year. Fix: collect it from running jobs.
- **Trusting "no downstream".** Symptom: a deleted table breaks a quarterly report. Fix: also check access logs, and deprecate before deleting.
- **Two definitions with one name.** Symptom: two numbers for "active customers" in one meeting. Fix: a glossary entry, one certified table, and different names for different meanings.

## Practice

```exercise
{"task":"You must change silver.customers.phone from a number to text, because leading zeros are lost. Using the edges in the lesson's program, list who is affected, and write a safe plan in at most six steps.","hint":"Direct and indirect users. Can old and new exist at the same time?","solution":"Affected: gold.customer_360, gold.daily_sales, app.support_screen, dash.ceo_sales, ml.demand. Column-level lineage would probably show that only customer_360 and the support screen really use phone.\nPlan:\n1. Confirm with column lineage and access logs who reads phone.\n2. Add a new column phone_text next to the old one, and fill it from the source, because the lost zeros cannot be recovered from the number.\n3. Tell the owners: new column available, old one ends in 30 days.\n4. They change their code; CI checks that nobody reads phone any more.\n5. Mask phone_text with the same label (personal) from the first day.\n6. Remove phone, and record the change in the contract.","lang":"text"}
```

```exercise
{"task":"Write a catalog entry for gold.daily_sales that would have prevented the meeting with two different customer numbers. Include at least: description, grain, inclusion rules, owner, freshness, known limits.","hint":"A reader must be able to decide whether this table fits the question.","solution":"gold.daily_sales (certified)\nDescription: net sales per city, category and business day. For customer counts use gold.customer_360, not this table.\nGrain: one row per sale_date (India time), city, category.\nIncluded: paid and shipped orders. Excluded: cancelled orders, test accounts, gift card sales.\nNet sales: amount after discounts and refunds, without tax, in INR.\nOwner: group sales-data (business), group data-platform (technical).\nFreshness: complete by 07:00 for the previous day.\nLimits: refunds can change the last 30 days. City is the delivery city, not the customer's home city.\nChecks: unique grain; total equals finance ledger within 0.1%.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Who should decide what 'active customer' means?","options":["The data engineer who writes the SQL","The business owner of customer data","The catalog tool","Each analyst"],"answer":1,"why":"It is a business decision. The engineer implements it once, so that everyone uses the same rule."},{"q":"You want to rename a column. Which lineage direction do you need?","options":["Upstream","Neither","Both are always equal","Downstream"],"answer":3,"why":"Downstream shows what reads the column and could break. Upstream shows where it comes from, which helps when a value is wrong."},{"q":"Lineage shows no users for a table. What do you do before deleting it?","options":["Check access logs and deprecate it for a time","Delete it, lineage is complete","Rename it to old_table and forget it","Copy it to a laptop"],"answer":0,"why":"Exports, scripts and rare reports can be invisible in lineage. Logs and a waiting time catch most of them."},{"q":"Why connect masking rules to a label and not to single tables?","options":["Labels are faster to query","Tables cannot have rules","New tables with labelled columns are protected from the first day","It avoids the need for owners"],"answer":2,"why":"A rule per table must be remembered each time. A label-based rule applies automatically."},{"q":"What makes a data contract effective?","options":["A long document","A signature by management","A meeting each month","Automatic checks in the producer's CI and on the running data"],"answer":3,"why":"Without checks, the contract is only a wish. Breaking changes should fail before they reach users."},{"q":"A catalog keeps lineage for 30 days. Which question can it not answer?","options":["What fed yesterday's report?","What fed last year's audit report?","Which jobs read this table this week?","Who owns the table?"],"answer":1,"why":"Events older than the window are gone. Export lineage if you need it for audits."}]
```

```cards
[{"q":"Four questions of data governance","a":"What do we have and what does it mean, who is responsible, can I trust it, where does it come from and who uses it"},{"q":"Owner, steward, custodian","a":"Decides, knows and describes, stores and protects"},{"q":"Technical and business metadata","a":"Columns, types and sizes collected by machines; meaning and rules written by people"},{"q":"Upstream and downstream lineage","a":"Upstream finds causes; downstream shows what a change affects"},{"q":"What is OpenLineage?","a":"An open standard for lineage events sent by running jobs"},{"q":"What is a data contract?","a":"A tested agreement on columns, meaning, freshness and how changes happen"},{"q":"Which tables should be governed first?","a":"The few behind the most used reports"},{"q":"What can lineage not see?","a":"Exports, spreadsheets and scripts without integration"}]
```

## Sources

- [OpenLineage documentation](https://openlineage.io/docs/)
- [Google Cloud: transition to Knowledge Catalog](https://docs.cloud.google.com/knowledge-catalog/docs/transition-dataplex-universal-catalog)
- [Google Cloud: about data lineage](https://docs.cloud.google.com/dataplex/docs/about-data-lineage)
- [Microsoft Purview data governance and its retirement notice](https://learn.microsoft.com/en-us/purview/data-governance-overview)
- [Databricks: lineage in Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)
- [Data lineage in Amazon SageMaker Unified Studio](https://docs.aws.amazon.com/sagemaker-unified-studio/latest/userguide/datazone-data-lineage.html)
