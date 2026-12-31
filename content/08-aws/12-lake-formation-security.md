---
title: Lake Formation, KMS and VPC
level: advanced
minutes: 45
summary: Give people exactly the rows and columns they need, control the encryption key, and keep traffic off the public internet.
---

## The problem

The customer table contains names, email addresses and cities. Marketing in Germany may see German customers but no email addresses. Support may see everything. Finance needs only the customer ID and country.

With IAM and S3 alone you can allow or deny a **file**. A Parquet file holds all columns and all countries together, so file permissions cannot express the rule. People then make copies: `customers_de_no_email`, `customers_finance`. Soon there are nine copies, all slightly out of date, and nobody can prove who saw what.

Good security for a data platform has three layers that answer three different questions:

| Layer | Question | Service |
| --- | --- | --- |
| Data permissions | Which tables, columns and rows may this person see? | Lake Formation |
| Encryption | Who may turn stored bytes into readable data? | KMS |
| Network | From where can the data be reached, and by which path? | VPC |

They work together. If one is configured wrongly, the others still limit the damage.

## Lake Formation: permissions on tables

**Lake Formation** adds database-style grants to the Glue Data Catalog: `SELECT` on this table, only these columns, only these rows. The clever part is what the user does **not** need: permission on the S3 files. The engine asks Lake Formation, which checks the grant and gives the engine temporary access to the data.

```steps
{"title":"A governed query, step by step","steps":[
{"title":"Query","text":"A marketing analyst runs `SELECT * FROM shop_curated.customers` in Athena."},
{"title":"Check the grant","text":"Athena asks Lake Formation what this role may see. Lake Formation answers: rows with country DE, without the email column."},
{"title":"Get credentials","text":"Lake Formation gives Athena short-lived credentials for the table's S3 location. This is called **credential vending**. The analyst never receives them."},
{"title":"Filter","text":"Athena reads the files and removes the forbidden rows and columns before the result leaves the engine."},
{"title":"Record","text":"The access is written to CloudTrail, so you can show later who read the table."}
]}
```

### The switch everybody misses

For compatibility, new Lake Formation settings give the group `IAMAllowedPrincipals` full rights on catalog resources. As long as that grant exists, Lake Formation effectively steps aside and IAM alone decides. Your careful grants then have no visible effect. To govern a table for real:

1. Register its S3 location with Lake Formation.
2. Remove the `IAMAllowedPrincipals` grant from the table and database, and from the defaults for new ones.
3. Remove direct S3 read access from the users' own roles. Otherwise they can go around the table and read the files.

**Hybrid access mode** lets you do this for some users first, while others continue with IAM.

### Worked example

```bash
# 1. Let Lake Formation manage this location
aws lakeformation register-resource \
  --resource-arn arn:aws:s3:::my-company-curated/customers \
  --role-arn arn:aws:iam::123456789012:role/lakeformation-data-access

# 2. Stop IAM-only access to the table
aws lakeformation revoke-permissions \
  --principal DataLakePrincipalIdentifier=IAM_ALLOWED_PRINCIPALS \
  --permissions ALL \
  --resource '{"Table":{"DatabaseName":"shop_curated","Name":"customers"}}'

# 3. A filter: German rows, every column except email
aws lakeformation create-data-cells-filter --table-data '{
  "TableCatalogId": "123456789012",
  "DatabaseName": "shop_curated",
  "TableName": "customers",
  "Name": "de_without_email",
  "RowFilter": {"FilterExpression": "country = '\''DE'\''"},
  "ColumnWildcard": {"ExcludedColumnNames": ["email"]}
}'

# 4. Grant SELECT through the filter
aws lakeformation grant-permissions \
  --principal DataLakePrincipalIdentifier=arn:aws:iam::123456789012:role/marketing-de \
  --permissions SELECT \
  --resource '{"DataCellsFilter":{
      "TableCatalogId":"123456789012","DatabaseName":"shop_curated",
      "TableName":"customers","Name":"de_without_email"}}'
```

The user's IAM role still needs a few general rights: to run Athena queries, to read the catalog, and `lakeformation:GetDataAccess`.

### Tags instead of a thousand grants

With 500 tables and 30 teams, single grants cannot be managed. **LF-Tags** are labels on databases, tables and columns. You grant on the label.

```bash
aws lakeformation create-lf-tag --tag-key sensitivity --tag-values public internal personal

aws lakeformation add-lf-tags-to-resource \
  --resource '{"TableWithColumns":{"DatabaseName":"shop_curated","Name":"customers","ColumnNames":["email"]}}' \
  --lf-tags TagKey=sensitivity,TagValues=personal
```

A new table with the right tags is available to the right teams at once, without a new grant. The tags must be applied reliably, so set them in the same code that creates the table.

## KMS: who holds the key

S3 encrypts every object by default with keys it manages (SSE-S3). That protects against stolen disks. It does not separate people, because anybody with S3 permission gets the object already decrypted.

With a **customer managed key** in AWS KMS (SSE-KMS), reading needs a second permission: `kms:Decrypt` on that key. The person who manages buckets is then not automatically able to read the data, and each use of the key is logged.

KMS uses **envelope encryption**. KMS makes a *data key*, S3 encrypts the object with it, and only an encrypted copy of the data key is stored next to the object. The main key never leaves KMS in plain form.

Every key has a **key policy**. Without a statement there, IAM policies alone do not open the key.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AccountMayDelegateWithIAM",
      "Effect": "Allow",
      "Principal": { "AWS": "arn:aws:iam::123456789012:root" },
      "Action": "kms:*",
      "Resource": "*"
    },
    {
      "Sid": "PipelineMayUseKey",
      "Effect": "Allow",
      "Principal": { "AWS": "arn:aws:iam::123456789012:role/orders-clean-glue" },
      "Action": ["kms:Decrypt", "kms:GenerateDataKey"],
      "Resource": "*"
    }
  ]
}
```

In a key policy, `"Resource": "*"` means "this key". The first statement is AWS's usual default. It does not give everyone access; it lets the account's IAM policies give access.

Turn on **S3 Bucket Keys** with SSE-KMS. Without them, S3 calls KMS for each object, and a job that reads a million files can meet KMS request limits and costs.

**Rotation** creates new key material, every year by default once you turn it on. Old data stays readable, and nothing is encrypted again. So rotation does not repair a leaked data key.

## VPC: the private road

A **VPC** is your private network in AWS. A **private subnet** has no direct route to the internet. Databases and data jobs belong there. But S3, Glue and KMS are reached at public service addresses, so the job needs a path.

```flow
{"title":"Private access to AWS services","nodes":[
{"id":"job","label":"Glue job in private net","col":0,"row":1,"detail":"Runs in a private subnet. Its security group has a rule that allows traffic from itself, so that Spark workers can talk to each other."},
{"id":"gw","label":"S3 gateway endpoint","col":1,"row":0,"detail":"A route in the route table to S3. No extra charge, and traffic does not pass through a NAT gateway."},
{"id":"if","label":"Interface endpoints","col":1,"row":1,"detail":"Private network addresses for services such as Glue, KMS, CloudWatch Logs, STS and Secrets Manager. Billed by hour and by data."},
{"id":"db","label":"PostgreSQL","col":1,"row":2,"detail":"Its security group accepts port 5432 only from the job's security group, not from an address range."},
{"id":"s3","label":"S3 buckets","col":2,"row":0,"detail":"A bucket policy can refuse requests that do not come through your endpoint."},
{"id":"svc","label":"Glue, KMS, Logs","col":2,"row":1,"detail":"The AWS services that the job calls."}
],"edges":[["job","gw"],["gw","s3"],["job","if"],["if","svc"],["job","db","5432"]]}
```

```bash
aws ec2 create-vpc-endpoint \
  --vpc-id vpc-EXAMPLE \
  --service-name com.amazonaws.us-east-1.s3 \
  --vpc-endpoint-type Gateway \
  --route-table-ids rtb-EXAMPLE
```

A bucket policy can then refuse any other path. This is a strong protection against stolen credentials used from outside:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "OnlyThroughOurEndpoint",
      "Effect": "Deny",
      "Principal": "*",
      "Action": ["s3:GetObject", "s3:PutObject"],
      "Resource": "arn:aws:s3:::my-company-curated/*",
      "Condition": {
        "StringNotEquals": { "aws:SourceVpce": "vpce-EXAMPLE" },
        "Bool": { "aws:ViaAWSService": "false" },
        "ArnNotLike": { "aws:PrincipalArn": "arn:aws:iam::123456789012:role/break-glass-admin" }
      }
    }
  ]
}
```

> **Warning:** A deny like this can lock out you, the console, and services that act through their own roles. Test it on a copy of the bucket, keep an emergency role, and check every service that uses the bucket.

## In production

**Passwords.** Database passwords live in AWS Secrets Manager, never in job parameters, which many people can read. A Glue connection can refer to a secret.

**A central governance account.** Many companies keep the catalog and Lake Formation in one account and share tables with other accounts. Data stays in place.

**Check engine support.** Not every engine supports each filter type in each version, especially for writes. Glue 5.0 and later use Spark's own fine-grained control, not the older `GlueContext` method. Read the integration page before you promise a feature.

**Audit.** Turn on CloudTrail data events for sensitive buckets, and review Lake Formation grants regularly. Test permissions with a real role from each team, not only with an admin.

**Personal data.** Filters hide data; they do not delete it. Deletion requests still need a process. See [Security and privacy for data](#/13-operations-governance/05-security-privacy).

## Common mistakes

- **Grants without effect.** Symptom: everybody still sees all columns. Fix: remove `IAMAllowedPrincipals` and direct S3 access.
- **The table owner can no longer query.** Symptom: "Insufficient Lake Formation permission(s)" after the change. Fix: also grant the job roles and administrators, including data location permission for roles that create tables.
- **Key policy forgotten.** Symptom: `AccessDenied` that mentions `kms:Decrypt`, though S3 rights are correct. Fix: allow the role in both IAM and the key policy.
- **Deleting a KMS key too early.** Symptom: old data can never be read again. Fix: disable the key first, watch its use, and only then schedule deletion.
- **Missing interface endpoint.** Symptom: the job hangs and then times out with no permission error. Fix: a timeout means network. Check endpoints, routes and security groups.

## Practice

```exercise
{"task":"Finance (role finance-analyst) may see only customer_id and country of shop_curated.customers, for all rows. Write the Lake Formation grant. No filter object is needed.","hint":"Use the TableWithColumns resource with a list of column names.","solution":"aws lakeformation grant-permissions \\\n  --principal DataLakePrincipalIdentifier=arn:aws:iam::123456789012:role/finance-analyst \\\n  --permissions SELECT \\\n  --resource '{\"TableWithColumns\":{\n      \"DatabaseName\":\"shop_curated\",\n      \"Name\":\"customers\",\n      \"ColumnNames\":[\"customer_id\",\"country\"]}}'","lang":"bash"}
```

```exercise
{"task":"A Glue job in a private subnet fails. Say whether each symptom points to IAM, KMS or the network:\n(a) Connect timeout to secretsmanager.us-east-1.amazonaws.com\n(b) not authorized to perform kms:GenerateDataKey\n(c) not authorized to perform s3:PutObject","hint":"A refusal comes back quickly with a message. What does a missing route look like?","solution":"(a) Network: no path to Secrets Manager. Add an interface endpoint, or fix the route or security group.\n(b) KMS: the role needs GenerateDataKey to write encrypted objects, in IAM and the key policy.\n(c) IAM or a bucket policy: check the role's allow, the ARN with /*, and any explicit deny.","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"Why can plain S3 permissions not hide the email column?","options":["S3 does not log access","A Parquet file holds all columns, and S3 permissions apply to whole objects","Email data cannot be encrypted","Athena ignores IAM"],"answer":1,"why":"S3 knows objects, not columns. A layer that understands tables, such as Lake Formation, is needed."},
{"q":"You granted two columns, but the user still sees all of them. Most likely cause?","options":["The table is too large","KMS rotation is off","IAMAllowedPrincipals still has full rights on the table","The user is in another Region"],"answer":2,"why":"With that group grant in place, IAM decides alone. Remove it, and remove direct S3 access as well."},
{"q":"What does KMS key rotation do to existing objects?","options":["Nothing; old data stays readable with the old key material","It encrypts them again","It deletes old versions","It makes them public for a moment"],"answer":0,"why":"Only new operations use the new material. KMS keeps the old material for decryption."},
{"q":"A job in a private subnet hangs and then times out when it calls KMS. What should you check first?","options":["The bucket lifecycle rule","The Lake Formation tags","The Spark version","The interface endpoint, routes and security groups"],"answer":3,"why":"A permission problem returns a fast AccessDenied. A timeout means the call never arrived."},
{"q":"What is the main benefit of LF-Tags over single grants?","options":["They encrypt columns","New tables with the right tag are covered without a new grant","They make queries faster","They replace IAM roles"],"answer":1,"why":"You grant on labels, so the number of grants stays small while the number of tables grows."}
]
```

```cards
[
{"q":"What is credential vending?","a":"Lake Formation gives an engine short-lived access to the data, so users need no S3 permission."},
{"q":"What is a data cells filter?","a":"A Lake Formation object that limits both the rows and the columns of a table."},
{"q":"Which two KMS actions does a job need to read and write with SSE-KMS?","a":"kms:Decrypt to read and kms:GenerateDataKey to write."},
{"q":"What is envelope encryption?","a":"Data is encrypted with a data key, and that data key is encrypted with the KMS key."},
{"q":"Gateway or interface endpoint for S3 from a Glue job in the same VPC?","a":"Usually gateway: a route table entry with no extra charge."},
{"q":"Fast AccessDenied or slow timeout: what do they tell you?","a":"AccessDenied means permissions. A timeout means the network path."},
{"q":"Why use S3 Bucket Keys?","a":"They greatly reduce the number of KMS requests for SSE-KMS objects."}
]
```

## Sources

- [What is AWS Lake Formation?](https://docs.aws.amazon.com/lake-formation/latest/dg/what-is-lake-formation.html)
- [Changing the default settings for your data lake](https://docs.aws.amazon.com/lake-formation/latest/dg/change-settings.html)
- [Lake Formation tag-based access control](https://docs.aws.amazon.com/lake-formation/latest/dg/tag-based-access-control.html)
- [Rotate AWS KMS keys](https://docs.aws.amazon.com/kms/latest/developerguide/rotate-keys.html)
- [Amazon S3 Bucket Keys](https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucket-key.html)
- [Gateway endpoints](https://docs.aws.amazon.com/vpc/latest/privatelink/gateway-endpoints.html)
