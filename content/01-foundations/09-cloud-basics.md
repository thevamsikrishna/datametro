---
title: Cloud basics: regions, storage, compute, identity
level: intermediate
minutes: 35
summary: Describe any cloud platform with five ideas, and translate them between AWS, Azure and Google Cloud.
---

## The problem

The shop's data has outgrown its server. Buying a bigger one means a large payment, weeks of waiting and someone to look after it. It would be busy for two hours each night and idle for the other twenty-two. If the building flooded, everything would be lost.

The team decides to use a cloud provider and opens the website. There are hundreds of services with names like Glue, Synapse and Bigtable. Where do you start?

Start with five ideas: **location, storage, compute, identity and billing**. Nearly every service is a combination of these. Learn them once and all three big clouds become readable.

## What the cloud is

The **cloud** is somebody else's computers, rented by use and controlled through an API. You can start fifty machines with a command and return them an hour later.

Services differ in how much the provider runs for you:

| Style | You manage | Provider manages | Example |
| --- | --- | --- | --- |
| Infrastructure (IaaS) | Operating system, software, data | Buildings, hardware, network | A virtual machine |
| Platform (PaaS) | Code, settings, data | Everything below that | A managed database |
| Software (SaaS) | Settings, users, data | The whole application | Online email |

You will also hear **serverless**: you give the provider code or a query, and never see or size a machine. Servers exist, but they are not your concern.

More management by the provider means less work for you and less control. A small team should usually choose managed services.

## Idea 1: Location

A **region** is a geographic area with data centres, such as Mumbai or Ireland. Inside many regions are **availability zones** (Google Cloud says *zones*): separate groups of one or more data centres with their own power, cooling and network, linked by quick connections. A fire in one should not stop the others.

```flow
{"title":"Location: region, zones and where things live","nodes":[{"id":"user","label":"Your job","col":0,"row":1,"detail":"Runs in one region. Keep it in the **same region** as the data it reads. Crossing regions is slower and is usually billed."},{"id":"za","label":"Zone A","col":1,"row":0,"detail":"One or more data centres. A single virtual machine lives in one zone and stops if that zone fails."},{"id":"zb","label":"Zone B","col":1,"row":1,"detail":"A few kilometres or more from zone A, with separate power and cooling."},{"id":"zc","label":"Zone C","col":1,"row":2,"detail":"Zone-redundant storage keeps copies in several zones, so losing one does not lose the data."},{"id":"st","label":"Zone-redundant storage","col":2,"row":1,"detail":"You see one bucket. Behind it, copies are spread over the zones."},{"id":"r2","label":"Second region","col":3,"row":1,"detail":"For disasters that affect a whole region. Copying here is a choice that you make and pay for."}],"edges":[["user","za","runs in"],["za","st","copy"],["zb","st","copy"],["zc","st","copy"],["st","r2","optional copy"]]}
```

Choose a region by asking, in this order: does the law or a contract say where the data must stay? Where are the users and the sources? Is every service I need available there? What does it cost? Not every Azure region has availability zones, so check before you rely on them.

## Idea 2: Storage

**Object storage** is the foundation of cloud data platforms. You put files, called *objects*, into a *bucket* (Azure says *container*). It grows without planning, is cheap compared with databases, and is very durable: Amazon S3 Standard is designed for 99.999999999% durability over a year and keeps copies in at least three zones.

It looks like a disk but behaves differently:

- An object is replaced as a whole. You do not edit the middle of it.
- In a standard bucket, folders are an illusion. `raw/orders/2026/part-1.parquet` is one long name. Azure Data Lake Storage Gen2 and some newer bucket types do have real directories.
- After a successful write, readers see the new object. S3 and Google Cloud Storage both document this **strong consistency**.

**Storage classes** (tiers) trade storage cost against access. Data you rarely open costs less to keep, but more to read back, and the coldest tiers can take hours to return it. *Lifecycle rules* move old files automatically.

Block storage, which is a disk attached to a virtual machine, is the second kind. Databases use it. Data lakes do not.

## Idea 3: Compute

**Compute** is anything that runs your code. From most control to least effort:

1. **Virtual machines**: a whole computer that you look after.
2. **Containers**: you bring an image and the platform runs it. See [Docker](#/01-foundations/08-docker).
3. **Functions**: a short piece of code that runs when something happens, such as a file arriving. Time and memory are limited.
4. **Managed data engines**: you submit SQL or Spark, and the service finds the machines.

The big change from a single server is **separating storage from compute**. The files stay in object storage permanently. Compute starts, does its work and goes away. Two teams can run separate engines on the same files without slowing each other down.

## Idea 4: Identity

In the cloud, every action is an API call, and every call asks: *who are you, and may you do this?* The system that answers is **IAM**, identity and access management. A permission has three parts:

- **Who**: a person, a group or a program. Clouds call this the *principal*.
- **What**: the action, such as reading an object.
- **Where**: the resource it applies to.

Here is an AWS policy that lets a job read raw orders and nothing else:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadRawOrders",
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::my-company-raw/orders/*"
    },
    {
      "Sid": "ListRawOrders",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::my-company-raw",
      "Condition": { "StringLike": { "s3:prefix": "orders/*" } }
    }
  ]
}
```

On AWS, a request that nothing allows is denied, and an explicit deny beats an allow. Azure and Google Cloud express the same idea by assigning a **role**, a named set of permissions, to a principal on a resource.

Two rules cover most situations:

- **Least privilege**: give only what the job needs. A job that reads orders should not be able to delete customers.
- **Programs should not hold passwords.** Give the machine an identity and let the platform supply short-lived credentials. AWS calls this an IAM role, Azure a managed identity, and Google Cloud an attached service account.

```steps
{"title":"A job reads a file without any stored password","steps":[{"title":"The job starts","text":"It runs on cloud compute that has an identity attached, for example a role named `orders-reader`."},{"title":"It asks for credentials","text":"The cloud library asks the platform. It receives temporary credentials that expire by themselves."},{"title":"It calls storage","text":"The request is signed or carries a token: read `orders/part-1.parquet`."},{"title":"IAM decides","text":"Is this identity allowed this action on this resource? If not, the result is 403 or AccessDenied."},{"title":"The call is recorded","text":"An audit service can log who read what and when. Logging every object read may need to be switched on."}]}
```

## Idea 5: Billing

You pay for what you use, and sometimes for what you forgot to switch off. The usual meters are:

- **Storage**: amount kept, per month, by tier.
- **Compute**: time multiplied by size, or for some query services the amount of data scanned.
- **Requests**: each read, write or list. Millions of tiny files make this noticeable.
- **Data transfer**: often charged for leaving a region or leaving the cloud. Bringing data in is generally free.

Prices change, so look them up on the provider's page and never quote them from memory. Set a **budget alert** on your first day. An alert only tells you; it does not normally stop the spending.

## The same ideas on three clouds

| Idea | AWS | Azure | Google Cloud |
| --- | --- | --- | --- |
| Top-level box for resources | Account | Subscription, then resource group | Project |
| Object storage | S3 | Blob Storage, ADLS Gen2 | Cloud Storage |
| Virtual machine | EC2 | Virtual Machines | Compute Engine |
| Function | Lambda | Azure Functions | Cloud Run functions |
| Managed Spark | EMR, Glue | Azure Databricks, Fabric | Managed Service for Apache Spark (formerly Dataproc) |
| Warehouse | Redshift | Synapse, Fabric | BigQuery |
| Identity for a program | IAM role | Managed identity | Service account |
| Private network | VPC | Virtual Network (VNet) | VPC |

Listing a folder looks much the same in each:

```bash
aws s3 ls s3://my-company-raw/orders/
az storage fs file list --account-name mycompanyraw --file-system raw --path orders --auth-mode login
gcloud storage ls gs://my-company-raw/orders/
```

Learn one cloud deeply. A fuller comparison is in [AWS, Azure and Google Cloud side by side](#/10-gcp/14-aws-azure-gcp-compared).

## In production

- **Separate environments.** Keep development, test and production in different accounts, subscriptions or projects, so a mistake in one cannot delete the other.
- **Create resources from code.** Clicking in a web page cannot be reviewed or repeated. See [Terraform](#/07-orchestration-quality/09-terraform).
- **Tag everything** with an owner, a project and an environment. Otherwise nobody can explain the bill.
- **Responsibility is shared.** The provider secures the buildings and hardware. You are responsible for who can access your data and how services are configured.
- **Copies are not backups.** Replication faithfully copies a mistaken delete. Turn on versioning or keep separate backups.

> **Warning:** Do not use the all-powerful first account (the root user on AWS) for daily work. Protect it with multi-factor authentication, then work with a limited identity.

## Common mistakes

- **Putting access keys in code.** Symptom: strangers run machines at your expense. Fix: use roles or managed identities, and replace any exposed key at once.
- **Running compute far from the data.** Symptom: slow jobs and a transfer charge. Fix: use the same region.
- **Granting administrator rights to end a permission error.** Symptom: every job can delete everything. Fix: read the error, which often names the missing action, and add only that.
- **Leaving clusters running.** Symptom: a surprising bill after a weekend. Fix: automatic shutdown and budget alerts.
- **Making a bucket public to share one file.** Symptom: a data leak. Fix: keep public access blocked and share with a named identity or a link that expires.

## Practice

```exercise
{"task":"A nightly job reads `raw/orders/`, writes `clean/orders/`, and runs for 20 minutes. Describe its location, storage, compute and identity. Name one thing that would raise the bill without helping.","hint":"The job is short and regular. What does it need to read, and what does it need to write?","solution":"Location: the same region as the bucket.\nStorage: object storage, with Parquet in the clean area and a lifecycle rule for old raw files.\nCompute: a container or managed Spark job that starts, runs and stops. No permanent machine.\nIdentity: a role or managed identity that can list and read raw/orders/ and write clean/orders/ only.\nWaste: a cluster that stays on all day, or running the job in a different region.","lang":"text"}
```

```exercise
{"task":"The job fails with: `AccessDenied: not authorized to perform s3:PutObject on arn:aws:s3:::my-company-clean/orders/part-1.parquet`. Write the smallest policy statement that fixes it.","hint":"Copy the action from the error. Limit the resource to the folder the job writes to.","solution":"{\n  \"Sid\": \"WriteCleanOrders\",\n  \"Effect\": \"Allow\",\n  \"Action\": \"s3:PutObject\",\n  \"Resource\": \"arn:aws:s3:::my-company-clean/orders/*\"\n}","lang":"json"}
```

## Check yourself

```quiz
[{"q":"What does an availability zone protect you from?","options":["A mistaken delete","The failure of a data centre or zone","The loss of a whole region"],"answer":1,"why":"Zones have separate power, cooling and network. A regional disaster needs a second region, and a mistaken delete needs versioning or backups."},{"q":"How should a cloud job prove who it is?","options":["With an identity attached to it and temporary credentials","With an access key in the code","With the administrator's password"],"answer":0,"why":"Temporary credentials expire and are never stored in your repo. Keys in code are easily leaked."},{"q":"What is the main benefit of separating storage from compute?","options":["Data no longer needs backups","Files can be edited in place","Compute can stop, or grow, without moving the data"],"answer":2,"why":"The files stay in object storage while engines come and go. Backups are still needed."},{"q":"A job in Ireland reads a bucket in Mumbai every hour. What is the best change?","options":["Use a bigger machine","Make the bucket public","Run the job in Mumbai","Use a colder storage tier"],"answer":2,"why":"Being in the same region reduces delay and avoids transfer between regions. A bigger machine does not shorten the distance."},{"q":"Your storage is copied to three zones. A script deletes a folder by mistake. Is the data safe?","options":["Yes, two copies remain","No, the delete applies to all the copies","Yes, zones never delete data"],"answer":1,"why":"Redundancy protects against hardware failure. It repeats your actions everywhere, so you need versioning or a backup."}]
```

```cards
[{"q":"Region versus availability zone?","a":"A region is a geographic area. A zone is a separate group of data centres within it."},{"q":"What is object storage?","a":"Storage for whole files, called objects, in buckets or containers, reached through an API."},{"q":"What is IAM?","a":"Identity and access management: who may do what on which resource."},{"q":"What is least privilege?","a":"Giving only the permissions that a task needs."},{"q":"What does serverless mean?","a":"You supply code or a query, and the provider handles the machines."},{"q":"Object storage on AWS, Azure and Google Cloud?","a":"S3, Blob Storage (with ADLS Gen2), and Cloud Storage."},{"q":"Name four things clouds commonly bill for.","a":"Storage, compute, requests and data transfer."},{"q":"Is replication a backup?","a":"No. A mistaken delete is copied too. Use versioning or separate backups."}]
```

## Sources

- [AWS: Data protection and durability in Amazon S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DataDurability.html)
- [AWS: Security best practices in IAM](https://docs.aws.amazon.com/IAM/latest/UserGuide/best-practices.html)
- [Microsoft: What are Azure availability zones?](https://learn.microsoft.com/en-us/azure/reliability/availability-zones-overview)
- [Microsoft: What is Azure RBAC?](https://learn.microsoft.com/en-us/azure/role-based-access-control/overview)
- [Google Cloud: Regions and zones](https://docs.cloud.google.com/compute/docs/regions-zones)
- [Google Cloud: Cloud Storage consistency](https://docs.cloud.google.com/storage/docs/consistency)
