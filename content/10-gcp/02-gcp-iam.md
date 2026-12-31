---
title: Projects, IAM and service accounts
level: beginner
minutes: 35
summary: Organize Google Cloud resources and give people and pipelines only the access they need.
---

## The problem

A nightly pipeline reads order files and writes one table. To save time, somebody gave it the Owner role. One day a developer runs the same code on a laptop with a wrong variable, and it deletes the production dataset. The code had a small bug. The real fault was that a job which only writes one table was **allowed** to delete everything.

**IAM** (Identity and Access Management) answers one question for every request: *who* may do *what* on *which resource*?

## The tree that everything hangs on

Google Cloud resources form a tree. Permission given high in the tree flows down to everything below it.

```flow
{"title":"The resource hierarchy","nodes":[
{"id":"org","label":"Organization","col":0,"row":1,"detail":"The company. It comes from a Google Workspace or Cloud Identity account. A role given here applies to every project in the company."},
{"id":"f1","label":"Folder: data","col":1,"row":0,"detail":"An optional group of projects, often a department. Useful for rules that all its projects share."},
{"id":"f2","label":"Folder: web","col":1,"row":2,"detail":"Another department. Roles granted on the data folder have no effect here."},
{"id":"dev","label":"Project: shop-dev","col":2,"row":0,"detail":"Where engineers experiment. Broader rights are acceptable here."},
{"id":"prod","label":"Project: shop-prod","col":2,"row":1,"detail":"Where the real data lives. Few people can change it; pipelines do the work. The **project ID** is unique in the world and never changes."},
{"id":"ds","label":"Dataset: sales","col":3,"row":0,"detail":"A BigQuery dataset has its own policy. Granting here is much narrower than granting on the project."},
{"id":"bkt","label":"Bucket: raw","col":3,"row":1,"detail":"A Cloud Storage bucket also has its own policy."}
],"edges":[["org","f1"],["org","f2"],["f1","dev"],["f1","prod"],["prod","ds","inherits"],["prod","bkt","inherits"]]}
```

## Three words: principal, role, binding

- A **principal** is who asks: a user, a Google group, or a service account.
- A **permission** is one action, such as `bigquery.tables.getData`. You never grant a permission alone.
- A **role** is a named set of permissions.
- A **binding** joins them: this principal has this role on this resource.

There are three kinds of role. **Basic** roles (Owner, Editor, Viewer) are very wide and cover nearly every service. **Predefined** roles are made by Google for one job, such as `roles/bigquery.dataViewer`. **Custom** roles are lists you maintain yourself. Start with predefined roles.

Bindings only add. If a folder gives a group read access, a project below cannot take it away by saying nothing. This small model shows the search:

```python
# bindings: (resource, member, role)      parents: child -> parent
PARENT = {"dataset:sales": "project:shop-prod", "project:shop-prod": "folder:data"}
ROLES = {"roles/bigquery.dataViewer": {"bigquery.tables.getData"},
         "roles/bigquery.jobUser": {"bigquery.jobs.create"}}
BINDINGS = [("folder:data", "group:analysts", "roles/bigquery.dataViewer"),
            ("project:shop-prod", "sa:etl", "roles/bigquery.jobUser")]

def why(member, permission, resource):
    while resource:
        for where, who, role in BINDINGS:
            if where == resource and who == member and permission in ROLES[role]:
                return f"ALLOW: {role} on {where}"
        resource = PARENT.get(resource)
    return "DENY: no binding here or above"

print(why("group:analysts", "bigquery.tables.getData", "dataset:sales"))
print(why("group:analysts", "bigquery.jobs.create", "project:shop-prod"))
print(why("sa:etl", "bigquery.tables.getData", "dataset:sales"))
```

```output
ALLOW: roles/bigquery.dataViewer on folder:data
DENY: no binding here or above
DENY: no binding here or above
```

The real service has two more kinds of rule. A **deny policy** blocks a permission even when a role allows it, and it is checked first. A **principal access boundary** limits which resources a principal can reach at all.

> **Tip:** Look at the second line of the output. The analysts can read the data but cannot run a query. BigQuery splits these on purpose: `dataViewer` on the data, `jobUser` on the project where the query runs. Forgetting one of the two is a very common BigQuery access problem.

## Service accounts: identities for programs

A **service account** is an identity for code. It looks like an email address: `orders-etl@shop-prod.iam.gserviceaccount.com`.

You can **attach** one to a Cloud Run job, a Dataflow job, a Spark batch or a virtual machine. The code then receives short-lived tokens by itself. No password is stored anywhere.

You will meet three kinds:

1. **User-managed**: you create it. Use one for each pipeline.
2. **Default**: created automatically for some services, such as Compute Engine. Avoid it for pipelines, because many jobs share it and it may have wide rights.
3. **Service agents**: owned by Google, so that one service can act for you. For example, Pub/Sub needs its agent to have write access before it can fill a BigQuery table. Do not remove their roles without checking what stops working.

**Do not download keys.** A key file is a long-lived password that can be copied. Organizations created since May 3, 2024 block key creation by default. Better choices:

- Code on Google Cloud: attach the service account.
- A person testing: *impersonate* the account, which means borrowing its identity for a short time.
- Code outside, such as GitHub Actions, AWS or Azure: **Workload Identity Federation**, which exchanges the other system's token for a short-lived Google token.

## Worked example: a safe identity for the order pipeline

The job reads files from `my-company-raw`, and writes tables in the dataset `sales`. Nothing else.

```bash
PROJECT=shop-prod
SA=orders-etl@${PROJECT}.iam.gserviceaccount.com

# 1. The identity
gcloud iam service-accounts create orders-etl \
  --display-name="Nightly orders pipeline" --project=$PROJECT

# 2. Read objects, on this bucket only
gcloud storage buckets add-iam-policy-binding gs://my-company-raw \
  --member="serviceAccount:$SA" --role="roles/storage.objectViewer"

# 3. Run BigQuery jobs. This one must be on the project
gcloud projects add-iam-policy-binding $PROJECT \
  --member="serviceAccount:$SA" --role="roles/bigquery.jobUser"

# 4. Write tables, in this dataset only
bq query --use_legacy_sql=false --project_id=$PROJECT \
  'GRANT `roles/bigquery.dataEditor` ON SCHEMA `shop-prod`.sales
   TO "serviceAccount:orders-etl@shop-prod.iam.gserviceaccount.com"'

# 5. Only the deployment identity may attach this account to a job
gcloud iam service-accounts add-iam-policy-binding $SA --project=$PROJECT \
  --member="serviceAccount:deployer@shop-prod.iam.gserviceaccount.com" \
  --role="roles/iam.serviceAccountUser"
```

Step 5 matters. Anyone who can attach a powerful service account to a job can use its power. So the right to attach it is a permission of its own.

To test as the pipeline without a key, you need `roles/iam.serviceAccountTokenCreator` on the account. Then:

```bash
gcloud storage ls gs://my-company-raw/ \
  --impersonate-service-account=orders-etl@shop-prod.iam.gserviceaccount.com
```

If it fails here, it will also fail tonight. You found out in the afternoon.

## Reading an access error

```steps
{"title":"Debug a permission denied","steps":[
{"title":"Find the principal","text":"The message or the audit log names the account. Often it is not the one you expected, for example the default Compute Engine account."},
{"title":"Find the permission and the resource","text":"The message usually names both, such as `bigquery.jobs.create` on `projects/shop-prod`. Do not guess a role yet."},
{"title":"Look at the whole path","text":"Check the resource, its project, its folder and the organization. A deny policy or an organization policy can also be the reason.","code":"gcloud projects get-iam-policy shop-prod \\\n  --flatten=\"bindings[].members\" \\\n  --filter=\"bindings.members:orders-etl@shop-prod.iam.gserviceaccount.com\" \\\n  --format=\"table(bindings.role)\""},
{"title":"Grant the smallest role that contains it","text":"Pick a predefined role with that permission, and grant it on the narrowest resource that works. Then test again by impersonation."}
]}
```

## In production

**Grant to groups, not to people.** When somebody changes team, you change the group once instead of searching through forty datasets.

**One service account per pipeline.** Then the audit log tells you which pipeline did something, and one leaked identity opens one door.

**Policies in code.** Write bindings in Terraform and review them. A role granted by hand "for one hour" tends to stay.

**Clean up.** Review roles regularly, starting with accounts that have Owner or Editor. Remove service accounts whose pipeline is gone.

**Guardrails.** Organization policies can forbid whole classes of mistakes, such as creating keys or making buckets public.

**Network is separate.** A correct role does not open a private network path, and an open network path gives no role. VPC Service Controls add a border around data services for companies that need one.

> **Interview:** "How do you give a pipeline access?" Say: its own service account, attached to the job, predefined roles on the narrowest resources, no key files, and the right to attach it held by the deployment pipeline only.

## Common mistakes

- **The job works only under a developer's login.** Symptom: it fails at night. Fix: attach a service account and test by impersonation.
- **`dataViewer` without `jobUser`.** Symptom: `bigquery.jobs.create` is denied although the table is shared. Fix: grant `jobUser` on the project that runs the query.
- **Editor "for now".** Symptom: nobody knows what the job really needs. Fix: list the actions, then choose predefined roles.
- **Removing a role changes nothing.** Symptom: a person still has access. Fix: look for the same role on the folder, the organization or a group.
- **A key in the repository.** Symptom: a security alert, or worse. Fix: disable the key at once, check the audit log for its use, then move to attached identities or federation.

## Practice

```exercise
{"task":"Analysts in the group analysts@example.com must query the dataset sales in shop-prod, but the query cost must be charged to the project shop-analytics. They must not change data. Write the two grants.","hint":"One grant is about the data, the other about the project where the job runs.","solution":"# read the data, only this dataset\nbq query --use_legacy_sql=false --project_id=shop-prod \\\n  'GRANT `roles/bigquery.dataViewer` ON SCHEMA `shop-prod`.sales\n   TO \"group:analysts@example.com\"'\n\n# run and pay for queries in the other project\ngcloud projects add-iam-policy-binding shop-analytics \\\n  --member=\"group:analysts@example.com\" \\\n  --role=\"roles/bigquery.jobUser\"","lang":"bash"}
```

```exercise
{"task":"A GitHub Actions workflow deploys your Dataflow job with a service account key stored as a GitHub secret. Name two risks and a better design.","hint":"What happens if the secret is copied? Which identity should the running job use?","solution":"Risks: the key works from anywhere until someone disables it, and copies are invisible.\nBetter: Workload Identity Federation. GitHub proves which repository and branch is running, and receives a short-lived token for the deployer service account.\nThe deployer may launch jobs and attach the runtime account orders-etl.\nThe runtime account, not the deployer, has access to the data.","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"A group has Viewer on a folder. A project in that folder has no binding for the group. Can the group view the project?","options":["No, each project starts closed","Only if a project owner confirms it","Yes, the role is inherited","Only for BigQuery"],"answer":2,"why":"Roles flow down the tree. An empty policy lower down does not remove them. To block an action you need a deny policy."},
{"q":"A user has dataViewer on a dataset and gets `bigquery.jobs.create` denied. What is missing?","options":["jobUser on the project that runs the query","dataOwner on the dataset","Editor on the project","Access to the bucket"],"answer":0,"why":"Reading data and running jobs are separate. Editor would work, but it gives far more than needed."},
{"q":"What is the best identity for code that runs on Cloud Run?","options":["A key file inside the container image","The developer's own account","The Owner role on the default service account","A dedicated service account attached to the service"],"answer":3,"why":"An attached account gets short-lived tokens and has only its own rights. A key in an image can be copied by anyone who can pull the image."},
{"q":"Why is `iam.serviceAccountUser` a sensitive role?","options":["It lets the holder read every bucket","It lets the holder attach the account to a job and so use its rights","It creates new projects","It turns off audit logs"],"answer":1,"why":"Whoever can run code as an account has the power of that account, even without reading its credentials."},
{"q":"Which part of a project never changes?","options":["Its display name","Its folder","Its labels","Its project ID"],"answer":3,"why":"The ID is unique and fixed. The display name can be edited and the project can be moved to another folder."}
]
```

```cards
[
{"q":"What is a binding?","a":"A principal, a role and the resource on which the role applies."},
{"q":"Basic, predefined, custom: which first?","a":"Predefined. Basic roles are too wide, and custom roles must be maintained by you."},
{"q":"What is a service agent?","a":"A service account owned by Google, used by a service to act in your project."},
{"q":"What does impersonation mean?","a":"Using a service account's identity for a short time, without a key."},
{"q":"What is Workload Identity Federation for?","a":"Giving code outside Google Cloud short-lived access without a key file."},
{"q":"Which two roles does a BigQuery reader usually need?","a":"dataViewer on the data and jobUser on the project that runs the query."},
{"q":"What beats an allow binding?","a":"A deny policy. It is checked first."}
]
```

## Sources

- [Resource hierarchy](https://docs.cloud.google.com/resource-manager/docs/cloud-platform-resource-hierarchy)
- [IAM overview](https://docs.cloud.google.com/iam/docs/overview)
- [Best practices for service accounts](https://docs.cloud.google.com/iam/docs/best-practices-service-accounts)
- [Organization security baseline](https://docs.cloud.google.com/resource-manager/docs/manage-baseline-constraints)
- [Workload Identity Federation](https://docs.cloud.google.com/iam/docs/workload-identity-federation)
- [BigQuery IAM roles and permissions](https://docs.cloud.google.com/bigquery/docs/access-control)
