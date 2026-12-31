---
title: Entra ID, RBAC and managed identities
level: beginner
minutes: 30
summary: Give a person or a pipeline exactly the access it needs in Azure, without storing a password, and debug a 403 error.
---

## The problem

BrewBox's first pipeline used the storage account key, a long secret that opens everything in the account. Someone pasted it into a notebook. The notebook went to Git. Now anyone who can read the repository can delete the whole data lake.

Changing the key fixes the leak and breaks eleven other jobs that used the same one.

The better approach is that each person and each job has its own **identity**, each identity has only the access it needs, and pipelines never hold a password at all. Azure gives you three tools for that: Entra ID, RBAC and managed identities.

## Who are you, and what may you do?

These are two different questions, and Azure answers them in two different places.

- **Authentication** is proving who you are. **Microsoft Entra ID** does it. It was called Azure Active Directory (Azure AD) until 2023, and you will still see that name in older documents and command options.
- **Authorization** is deciding what you may do. **Azure RBAC** (role-based access control) does it for Azure resources.

Entra ID holds several kinds of identity. Azure calls anything that can be given access a **security principal**.

| Principal | Used by | Has a secret to look after? |
| --- | --- | --- |
| User | A person | Password plus multi-factor sign-in |
| Group | A set of principals | No |
| Service principal | An application or an outside tool, such as a CI/CD system | Often yes: a client secret or certificate |
| Managed identity | An Azure resource, such as a data factory | No. Azure handles it |

## A role assignment has three parts

Access in Azure RBAC is a sentence: **who** gets **which role** on **which scope**.

- **Who**: the security principal.
- **Role**: a named list of allowed actions, such as Reader.
- **Scope**: where it applies. Scopes are nested: management group, subscription, resource group, resource. Access given at one level flows down to everything below it.

```flow
{"title":"How a data factory reads the lake without a password","nodes":[{"id":"adf","label":"Data factory","col":0,"row":0,"detail":"It has a **system-assigned managed identity**. Azure created that identity in Entra ID with the same name as the factory."},{"id":"entra","label":"Entra ID","col":1,"row":0,"detail":"Checks the identity and hands back a **token**, a short-lived signed pass. No secret is stored in the pipeline."},{"id":"lake","label":"Storage account","col":2,"row":0,"detail":"Receives the request together with the token."},{"id":"rbac","label":"Role assignment check","col":2,"row":1,"detail":"Azure looks for an assignment that covers this identity, this action and this scope."},{"id":"ok","label":"200: data returned","col":3,"row":0,"detail":"The role **Storage Blob Data Contributor** was assigned on this account, so the read is allowed."},{"id":"no","label":"403: refused","col":3,"row":1,"detail":"The identity is known but has no matching role. This is an **authorization** problem, not a wrong password."}],"edges":[["adf","entra","who am I"],["entra","adf","token"],["adf","lake","request and token"],["lake","rbac","allowed?"],["rbac","ok","yes"],["rbac","no","no"]]}
```

## The trap: managing a thing is not reading its data

This surprises almost everyone. Azure has two planes:

- **Control plane**: create, change and delete the resource. Roles: Owner, Contributor, Reader.
- **Data plane**: read and write what is inside it. Roles: Storage Blob Data Reader, Key Vault Secrets User and similar.

An **Owner** of a storage account does not automatically get to read the files through Entra ID. The role covers the account, not the blobs. You need a role with "Data" in its name.

| You want to | Role |
| --- | --- |
| Read files in the lake | Storage Blob Data Reader |
| Read, write and delete files | Storage Blob Data Contributor |
| Also change file ownership and all access lists | Storage Blob Data Owner |
| Read a secret's value | Key Vault Secrets User |
| Read events from a stream | Azure Event Hubs Data Receiver |
| Build and run pipelines | Data Factory Contributor |

> **Warning:** Contributor and Storage Account Contributor can fetch the account keys, and a key gives full access to the data. So they are not harmless roles. You can switch key access off for the account, which closes this side door.

## Managed identities

A **managed identity** is an identity for an Azure resource whose credentials Azure creates and rotates. Nobody can see them, so nobody can leak them. There is no extra charge.

There are two types:

- **System-assigned**: belongs to one resource. Delete the resource and the identity goes too. Good default for one factory with its own access.
- **User-assigned**: a separate resource you can attach to several others. Good when many resources need the same access, or when access must be ready before the resource exists.

## Worked example: let a pipeline write to the lake

The names here are placeholders. The commands find the factory's identity, then assign one role on one container, not on the whole subscription.

```bash
SUB=$(az account show --query id -o tsv)
RG=rg-brewbox-dev
LAKE=stbrewboxdev

# 1. The object ID of the factory's managed identity
PRINCIPAL=$(az resource show \
  --resource-group $RG \
  --name adf-brewbox-dev \
  --resource-type "Microsoft.DataFactory/factories" \
  --query identity.principalId -o tsv)

# 2. The scope: only the container called raw
SCOPE="/subscriptions/$SUB/resourceGroups/$RG/providers/Microsoft.Storage/storageAccounts/$LAKE/blobServices/default/containers/raw"

# 3. Who + role + scope
az role assignment create \
  --assignee-object-id "$PRINCIPAL" \
  --assignee-principal-type ServicePrincipal \
  --role "Storage Blob Data Contributor" \
  --scope "$SCOPE"

# 4. Check it
az role assignment list --scope "$SCOPE" --output table
```

If step 1 returns nothing, the factory has no managed identity yet. A factory made in the portal or with PowerShell gets one. A factory made through an SDK, the REST API or a template gets one only if the request asked for it.

In the pipeline, the connection to the lake now holds an address and nothing else. This is the full Data Factory **linked service** (a saved connection):

```json
{
  "name": "ls_lake",
  "properties": {
    "type": "AzureBlobFS",
    "typeProperties": {
      "url": "https://stbrewboxdev.dfs.core.windows.net"
    }
  }
}
```

No key, no password. With no other credential given, Data Factory uses its system-assigned identity.

## Reading a 403

A 403 means "I know who you are, and no". Work through it in order.

```steps
{"title":"Debugging a 403 on the data lake","steps":[{"title":"Which identity made the call?","text":"In a test it may be **you**. In a scheduled run it is the factory. That is why it can work in one and fail in the other.","code":"az account show --query user"},{"title":"Does it have a data role?","text":"Look for a role with **Data** in the name. Owner or Contributor alone is not enough.","code":"az role assignment list --assignee <object-id> --all --output table"},{"title":"Is the scope right?","text":"A role on container `raw` says nothing about container `curated`."},{"title":"Was it assigned just now?","text":"Changes can take up to 10 minutes to take effect. Wait, then sign in again."},{"title":"Is it the network?","text":"Storage also answers 403 when its **firewall** blocks the caller. If the roles are right, check the account's network settings."}]}
```

## In production

**Assign roles to groups, not people.** Create `grp-data-engineers`, give the group a role once, and add people to it. When someone leaves, remove them from one place. There is also a hard limit of 5,000 role assignments in a subscription, and it cannot be raised.

**Avoid subscription-wide roles.** A Contributor at subscription level can change production by accident. Assign at the resource group, or lower for data.

**CI/CD without secrets.** GitHub Actions and Azure DevOps can use **workload identity federation**. Azure trusts a token issued by that system, so no client secret has to be stored or renewed.

**Temporary power.** With Privileged Identity Management, a person is "eligible" for a strong role and turns it on for a few hours when needed. It requires a higher Entra ID licence.

**Separate identities per environment.** The development factory must not be able to write to production. If one identity is used in both, a wrong parameter is enough to damage real data.

**Databricks and Fabric have their own layer.** Azure RBAC gets you to the door. Inside, Unity Catalog or Fabric workspace roles decide which tables you see.

## Common mistakes

- **Owner without data access.** Symptom: you created the account but get 403 when listing files. Fix: assign yourself a Storage Blob Data role.
- **Works for me, fails at night.** Symptom: the notebook runs for you, but the scheduled job gets 403. Fix: grant the role to the job's identity, not to you.
- **Using the account key as a shortcut.** Symptom: one secret in many places and nobody can rotate it. Fix: use managed identities, then disable shared key access.
- **Role on the wrong scope.** Symptom: access to far too much, or to nothing. Fix: read the scope string in the assignment and choose the smallest one that works.
- **Service principal secret expired.** Symptom: everything fails on the same morning with an authentication error. Fix: use a managed identity or federation so nothing can expire.

## Practice

```exercise
{"task":"An analyst group (object ID in `$GRP`) needs to **read** files in the container `curated` of `stbrewboxdev`. Write the command. They must not see `raw`.","hint":"Copy the scope from the worked example and change the end. A group is not a ServicePrincipal.","solution":"az role assignment create \\\n  --assignee-object-id \"$GRP\" \\\n  --assignee-principal-type Group \\\n  --role \"Storage Blob Data Reader\" \\\n  --scope \"/subscriptions/$SUB/resourceGroups/rg-brewbox-dev/providers/Microsoft.Storage/storageAccounts/stbrewboxdev/blobServices/default/containers/curated\"","lang":"bash"}
```

```exercise
{"task":"Twelve functions and one Databricks access connector all need the same read access to a vault. Would you use system-assigned or user-assigned identities? Give one advantage and one risk.","hint":"Count the role assignments each choice needs.","solution":"User-assigned: create one identity, assign the role once, attach it to all of them.\nAdvantage: one assignment to manage, and access exists before a new function is deployed.\nRisk: all of them share the same access, so logs cannot tell them apart by identity alone, and extra access for one is extra access for all.\nIf one of them needs more, give that one its own identity.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"You are Owner of a storage account and get a 403 when reading a file with your Entra sign-in. Why?","options":["Owner is lower than Reader","Your password is wrong","Owner manages the account but does not include data access"],"answer":2,"why":"Control plane and data plane are separate. A wrong password would fail earlier, at sign-in, not with a 403 from storage."},{"q":"What makes up a role assignment?","options":["Principal, role, scope","User, password, resource","Subscription, region, tag"],"answer":0,"why":"Who, what and where. A password belongs to authentication, which happens before."},{"q":"Why choose a managed identity over a service principal with a secret?","options":["It is faster at copying data","There is no credential for you to store, leak or renew","It works in every cloud"],"answer":1,"why":"Azure manages the credentials. It only works for resources hosted in Azure, so an outside system needs federation or a service principal."},{"q":"A role is assigned on a resource group. Which statement is right?","options":["It applies only to the group itself, not its contents","It applies to every resource in the group","It applies to the whole subscription"],"answer":1,"why":"Permissions flow down from a scope to everything below it, never up."},{"q":"You assigned a role one minute ago and still get 403. What is the best next step?","options":["Assign Owner as well","Delete the storage account","Use the account key instead","Wait a few minutes, then sign in again"],"answer":3,"why":"Assignments can take up to 10 minutes. Adding Owner or using the key hides the cause and grants too much."}]
```

```cards
[{"q":"Microsoft Entra ID, old name","a":"Azure Active Directory (Azure AD)."},{"q":"Authentication versus authorization","a":"Proving who you are, versus deciding what you may do."},{"q":"Control plane versus data plane","a":"Managing the resource, versus reading and writing what is inside it."},{"q":"System-assigned identity","a":"Tied to one resource and deleted with it."},{"q":"User-assigned identity","a":"A separate resource that can be attached to many resources."},{"q":"Role needed to write files in the lake","a":"Storage Blob Data Contributor."},{"q":"Role assignments allowed per subscription","a":"5,000, fixed. Use groups."}]
```

## Sources

- [What is Azure role-based access control](https://learn.microsoft.com/en-us/azure/role-based-access-control/overview)
- [Managed identities for Azure resources](https://learn.microsoft.com/en-us/entra/identity/managed-identities-azure-resources/overview)
- [Access control model for Azure Data Lake Storage](https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-access-control-model)
- [Troubleshoot Azure RBAC](https://learn.microsoft.com/en-us/azure/role-based-access-control/troubleshooting)
- [Managed identity for Azure Data Factory](https://learn.microsoft.com/en-us/azure/data-factory/data-factory-service-identity)
