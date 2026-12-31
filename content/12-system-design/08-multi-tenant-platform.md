---
title: Design: a shared data platform for many teams
level: pro
minutes: 45
summary: Design one platform that 40 teams share, with isolation, quotas, self-service and cost per team, without a central team becoming the bottleneck.
---

## The problem

A bank has 40 teams that work with data. Each built its own: 40 clusters, 11 schedulers, and nobody knows how many copies of customer data. Clusters are idle most of the day. An auditor asks "who can read account numbers?" and the answer takes seven weeks.

Management says: "Build one platform." If you do it badly, you get the opposite problem. One team's bad query stops everybody, and each new table waits three weeks for a ticket. The design question is how to **share** the expensive parts and still **isolate** the risky parts.

A *tenant* is one customer of the platform, here a team. *Multi-tenant* means that many of them use the same system.

## Requirements and questions to ask

- **What do teams have in common?** Batch SQL and Spark for all. Streaming for six. Machine learning for five.
- **How different are their risks?** Three teams handle regulated data and need stronger separation.
- **Who pays?** Each team must see its own cost. Will they be charged for it, or only shown it?
- **How skilled are the teams?** From SQL only to experts. One interface will not fit all.
- **What must be self-service?** New dataset, access request, new pipeline, all without a ticket and in less than a day.
- **What if one team misbehaves?** Others must not notice. This is the central promise.

Out of scope: replacing the teams' own data models. The platform team owns roads, not cargo.

## Estimation

40 teams run 25 jobs each per night, so 1,000 jobs. A job uses 16 cores for 20 minutes.

- **Work.** 1,000 x 16 x 20 / 60 = 5,333 core-hours a night.
- **In a 6-hour window.** 5,333 / 6 = 889 cores on average. Jobs bunch together, so plan for 2 times: 1,778 cores.
- **Today.** 40 private clusters of 128 cores is 5,120 cores. Over the same 6 hours they do 5,333 of 30,720 possible core-hours, or 17% use.
- **Shared.** 5,333 / (1,778 x 6) = 50% use, with about a third of the cores.

Sharing works because teams do not all peak at the same minute. It stops working when they do. If all 40 start at 02:00, you need 16,000 cores at once. So the design needs **queues and priorities**, not only a large pool.

## The architecture

Two words help. The *control plane* decides: who may do what, where, and with which limits. The *data plane* does the work: storage and compute. Centralise the first and distribute the second.

```flow
{"title":"Shared platform for 40 teams","nodes":[{"id":"team","label":"Team repository","col":0,"row":0,"detail":"Each team keeps SQL, Spark code, tests and a short `product.yaml` with owner, cost centre, data class and freshness target. A merge starts the deployment. Teams never create cloud resources by hand."},{"id":"port","label":"Portal and templates","col":1,"row":0,"detail":"Creates a new team space in minutes from templates: storage area, schemas, roles, queue, budget, alerts. The same template for all 40, so an improvement reaches everyone. The last resort is a person, not the first step."},{"id":"pol","label":"Policy and catalog","col":2,"row":0,"detail":"One catalog for all tables, with owner and data class. Access is granted to groups, by the data **owner**. Columns with class `restricted` are masked automatically. The auditor's question becomes a query."},{"id":"comp","label":"Shared compute pools","col":3,"row":0,"detail":"Three pools: critical, standard, exploration. 1,778 cores in total at peak. Each team has a guaranteed share and may borrow idle capacity up to a limit. Jobs are stopped after a maximum time."},{"id":"iso","label":"Isolated pools","col":3,"row":1,"detail":"The three regulated teams get their own accounts, networks and keys, made from the same templates. They cost more, and share only the catalog and the monitoring."},{"id":"store","label":"Storage per team","col":4,"row":0,"detail":"One bucket or container and one schema per team and environment. Only a team's own jobs write there. Others read **published** tables through the catalog, never by file path."},{"id":"obs","label":"Usage, cost, health","col":2,"row":1,"detail":"Every job carries team, product and environment tags. Without them it does not start. A daily report shows each team its cost, failed jobs and late tables. Costs of shared parts are split by use."}],"edges":[["team","port","merge"],["port","pol","registers"],["pol","comp","allows"],["pol","iso","allows"],["comp","store","reads, writes"],["iso","store","own area"],["comp","obs","usage"]]}
```

### Three levels of isolation

| Level | What is shared | Suits | Weak point |
| --- | --- | --- | --- |
| Logical | Everything; separate schemas, roles and queues | Most teams | A heavy job can still be felt |
| Compute | Storage platform and catalog; separate clusters or warehouses | Critical daily products | More idle time |
| Full | Only identity, catalog and templates; own account | Regulated data | Most expensive, most upkeep |

Start each team at the first level. Moving up needs a reason, such as a regulation or a measured conflict. Because all levels come from the same templates, a move is a setting and not a project.

## Main choices

| Choice | Alternative | Why |
| --- | --- | --- |
| Shared pools with guaranteed shares | One cluster per team | 50% use against 17%. Fewer things to patch |
| One account or project per team and environment | One large account | Limits, costs and mistakes stay inside. A large account hits its quotas for everybody at once |
| Templates in code | Tickets | A ticket queue grows with the number of teams. Templates do not |
| Owners approve access | Platform team approves | The owner knows whether marketing should see balances. The platform team can only guess |
| Show costs first, charge later | Charge from day one | Teams need some months to trust and fix the figures before money moves |

## Failure cases

- **The noisy neighbour.** An analyst joins two huge tables without a condition. The exploration pool has a limit per query and per team. The query is stopped, and the critical pool never sees it.
- **A shared part fails.** The catalog is down, so 40 teams stop. This is the price of centralising. Run it with the highest availability on the platform, and let running jobs finish without it where possible.
- **A bad template is released.** It would break 40 teams together. Give templates versions, and roll out to two volunteer teams first.
- **A team leaves the company.** Its tables have no owner. Each asset needs a group as owner, never a person. A monthly job lists assets without an active owner.
- **Everybody starts at midnight.** The queue is an hour long at 00:05 and empty at 03:00. Start jobs when their data is ready, not on a clock.
- **Secrets leak between teams.** Each team's jobs run with their own identity. One powerful platform identity for all jobs makes every rule in the catalog meaningless.

## The same design in each environment

| Part | AWS | Azure | Google Cloud | On-prem |
| --- | --- | --- | --- | --- |
| Team boundary | Account in an Organization | Subscription in a management group | Project in a folder | Kubernetes namespace or YARN queue |
| Shares for SQL | Redshift workload management, Athena workgroups | Databricks SQL warehouses, Fabric capacities | BigQuery reservations with baseline and autoscaling | Trino resource groups |
| Catalog, access | Lake Formation, SageMaker Catalog | Unity Catalog, OneLake catalog | Knowledge Catalog (formerly Dataplex), IAM | Ranger with DataHub or OpenMetadata |
| Kafka limits | MSK with client quotas | Separate Event Hubs namespaces | Separate Pub/Sub topics and projects | Client quotas and topic prefixes |
| Cost per team | Accounts and cost allocation tags | Subscriptions and tags | Projects and labels | Core-hours and GB from your own logs |
| Rules in code | Terraform, service control policies | Terraform, Azure Policy | Terraform, organization policies | Terraform, Ansible, admission rules |

On-prem lacks the simplest tool, a new account. Queues and namespaces must carry all the isolation, so for regulated teams physical separation is still common.

If you planned to use Microsoft Purview for the Azure catalog, check its status first. Microsoft has announced the retirement of the Purview **data governance** features, with maintenance until 12 November 2027, and is moving this work to Fabric. Purview's security and compliance functions are not affected.

## In production

Run the platform as a product. The 40 teams are customers, and some have alternatives. Measure the time from "new team" to "first table in production", the share of requests that needed a person, and how many teams choose the platform freely.

Offer a paved road. The standard way should be so convenient that leaving it is a conscious decision. Teams may leave it, but then they support themselves.

Write down who is responsible for what. A clear line might be: the platform team wakes up when many teams are affected, and the owner wakes up when one pipeline fails. Without this line, the platform team slowly becomes the support desk for 1,000 jobs.

Move in stages: two friendly teams, then ten, then the rest. Switch off the old cluster on an agreed date. A migration that never turns anything off only adds a forty-first platform.

## Common mistakes

- **Isolation only by naming.** Symptom: any job can write to any schema `sales_*`. Fix: separate identities and real permissions.
- **One pool without limits.** Symptom: month-end closes are late because of one experiment. Fix: pools by importance, with guaranteed shares and maximum times.
- **The platform team builds everyone's pipelines.** Symptom: a backlog of six months. Fix: templates, documentation and self-service. Teams own their pipelines.
- **Cost reports without tags.** Symptom: "shared" is the largest line. Fix: refuse to start untagged jobs.
- **Building for a year before the first user.** Symptom: a complete platform that nobody asked for. Fix: serve one team in the first two months.

## Practice

```exercise
{"task":"Two of the 40 teams must finish by 04:00, and their jobs need 400 cores for 2 hours from 02:00. The pool has 1,778 cores. Exploration users run at night as well. Propose pools with guaranteed and maximum cores, and explain what happens when the critical pool is idle.","hint":"Guaranteed shares must add up to at most 1,778. Maximums may add up to more.","solution":"Critical: guaranteed 500 (400 + 25% reserve), maximum 1,000\nStandard: guaranteed 1,100, maximum 1,600\nExploration: guaranteed 150, maximum 600, query limit 30 minutes\nGuaranteed total: 1,750 of 1,778.\nWhen critical is idle, others borrow its cores up to their maximum. When critical jobs start at 02:00, borrowed cores must come back: either by waiting for running tasks to end, or by stopping them (preemption). For a fixed 04:00 deadline, allow preemption of exploration and keep standard tasks short, so cores return within minutes.","lang":"text"}
```

```exercise
{"task":"Write the main fields of a product.yaml that a team must supply, and name one automatic check for each.","hint":"Think about owner, cost, privacy, freshness and life span.","solution":"name: card-disputes            # check: unique in the catalog\nowner_group: team-disputes      # check: group exists and has at least 2 members\ncost_centre: CC-1042            # check: exists in the finance list\ndata_class: restricted          # check: if restricted, masked columns must be listed\nmasked_columns: [account_no]    # check: columns exist in the schema\nfreshness: 06:00 daily          # check: a deadline alert is created from it\nretention_days: 730             # check: not above the limit for this class\nenvironments: [dev, prod]       # check: prod only from the main branch","lang":"yaml"}
```

## Check yourself

```quiz
[{"q":"Why does sharing raise use from 17% to 50%?","options":["Shared cores are faster","Teams peak at different times, so capacity can be lent","Jobs are rewritten","Storage is removed"],"answer":1,"why":"40 private clusters must each cover their own peak. A pool only covers the combined peak. If all peaks coincide, this gain disappears."},{"q":"Which part belongs to the control plane?","options":["The access policy for a table","The Parquet files","Spark executors","The Kafka messages"],"answer":0,"why":"The control plane decides and records. Files, executors and messages are the data plane, which does the work."},{"q":"Who should approve that marketing may read account balances?","options":["The platform team","The cloud provider","Nobody, access is automatic","The owner of the balance data"],"answer":3,"why":"The owner knows the meaning and the rules. The platform team makes the request easy and records it, but should not judge the content."},{"q":"Which is the best start for a normal new team?","options":["Full isolation in its own network","A private cluster","Logical isolation in the shared pools","No isolation"],"answer":2,"why":"It is cheap and quick. Move to stronger isolation when a rule or a measured problem requires it. Full isolation for all 40 brings back the old cost."},{"q":"All jobs use one powerful platform identity. What is broken?","options":["Catalog permissions no longer limit anyone","Jobs run slower","Tags cannot be used","Nothing if the network is private"],"answer":0,"why":"Every job can read all data, whatever the catalog says for users. A private network does not help, because the teams are already inside it."},{"q":"A new template version breaks things. How do you limit the damage?","options":["Never change templates","Update all teams at once so they are equal","Use versions and try it with two teams first","Let teams edit their own copy"],"answer":2,"why":"Versions and a small first group limit the damage. Separate edited copies bring back 40 different platforms."}]
```

```cards
[{"q":"What is a tenant?","a":"One customer of a shared system, here a team"},{"q":"Control plane and data plane","a":"The control plane decides and records; the data plane stores and computes"},{"q":"Three levels of isolation","a":"Logical, separate compute, and full separation in an own account"},{"q":"What is a noisy neighbour?","a":"A tenant whose heavy use slows down the others"},{"q":"Guaranteed share and maximum","a":"The first is always available to a team; the second limits how much idle capacity it may borrow"},{"q":"What is a paved road?","a":"A standard way that is so convenient that most teams choose it"},{"q":"Why should an owner be a group?","a":"People leave; a group keeps the asset owned"},{"q":"Why show costs before charging them?","a":"Teams need time to trust and correct the figures"}]
```

## Sources

- [Kafka multi-tenancy](https://kafka.apache.org/43/operations/multi-tenancy/)
- [BigQuery reservations](https://docs.cloud.google.com/bigquery/docs/reservations-workload-management)
- [Redshift workload management](https://docs.aws.amazon.com/redshift/latest/dg/cm-c-implementing-workload-management.html)
- [Microsoft Purview data governance status](https://learn.microsoft.com/en-us/purview/data-governance-overview)
- [OneLake catalog](https://learn.microsoft.com/en-us/fabric/governance/onelake-catalog-overview)
