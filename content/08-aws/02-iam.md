---
title: IAM: who can do what
level: beginner
minutes: 35
summary: Read and write small IAM policies, give a job its own role, and find the cause of an AccessDenied error.
---

## The problem

Your first Glue job fails after eight seconds:

`AccessDenied: User ... is not authorized to perform: s3:GetObject`

You can open the same file in the console, so why can the job not read it? A colleague suggests attaching `AdministratorAccess`. The job turns green. It can now also delete every bucket, read the salary data and create new users. If the script has a bug, or its credentials leak, all of that is open.

The job was not broken. It was a different **identity** from you, and nobody had told AWS what that identity may do. **IAM** (Identity and Access Management) is where you say it.

## The four words

- **Principal**: who is asking. A person, a role, or an AWS service.
- **Action**: what they want to do, such as `s3:GetObject`.
- **Resource**: what they want to do it to, written as an ARN.
- **Condition**: an optional extra test, such as "only with encryption".

A **policy** is a JSON document that joins these with `Allow` or `Deny`.

A **user** is a permanent identity with a long-lived password or access key. A **role** is an identity without a password. Someone or something *assumes* it and receives temporary credentials that expire. Jobs always use roles. For people, AWS recommends signing in through a central directory (IAM Identity Center) that also gives temporary credentials.

## How AWS decides

Every request starts as "no".

```steps
{"title":"Is this request allowed?","steps":[
{"title":"1. Start with deny","text":"If no policy mentions the action, the answer is no. This is an **implicit deny**."},
{"title":"2. Look for an explicit deny","text":"AWS collects every policy that applies. If any of them says `Deny` and matches, the answer is no and nothing can override it."},
{"title":"3. Check the outer limits","text":"Service control policies from the organization, resource control policies and permissions boundaries can only **limit**. They never give access. If they are present, the action must fit inside them."},
{"title":"4. Look for an allow","text":"An `Allow` must match the action **and** the resource **and** the conditions. In the same account, an allow in the role's policy or in the bucket's policy is generally enough."},
{"title":"5. Another account?","text":"When the caller and the resource are in different accounts, **both** sides must allow it: the role's policy and the resource's policy."},
{"title":"6. Encrypted data?","text":"If the object uses a customer managed KMS key, the caller also needs `kms:Decrypt` on that key. This is a separate check that people forget."}
]}
```

Two kinds of policy matter most:

| Kind | Attached to | Question it answers |
| --- | --- | --- |
| Identity-based | A role, user or group | What may this identity do? |
| Resource-based | A bucket, key or queue | Who may use this resource? |

## A role has two halves

People often write one half and forget the other. Suppose a Glue job named `orders-clean` reads raw files and writes curated files.

**The trust policy** says who may *become* the role. Here, only the Glue service.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "Service": "glue.amazonaws.com" },
      "Action": "sts:AssumeRole"
    }
  ]
}
```

**The permissions policy** says what the role may do afterwards.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListOnlyTheseFolders",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::my-company-raw",
      "Condition": { "StringLike": { "s3:prefix": ["orders/*"] } }
    },
    {
      "Sid": "ReadRawOrders",
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::my-company-raw/orders/*"
    },
    {
      "Sid": "WriteCuratedOrders",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::my-company-curated/orders/*"
    },
    {
      "Sid": "WriteLogs",
      "Effect": "Allow",
      "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
      "Resource": "arn:aws:logs:us-east-1:123456789012:log-group:/aws-glue/*"
    }
  ]
}
```

Look closely at the S3 resources. `s3:ListBucket` works on the **bucket**, so its ARN has no slash. `s3:GetObject` works on **objects**, so its ARN ends in `/orders/*`. Mixing these up is the most common IAM mistake in data work.

`"Version": "2012-10-17"` is the version of the policy language, not a date you should update.

Create the role with the CLI, with the two documents saved as files:

```bash
aws iam create-role \
  --role-name orders-clean-glue \
  --assume-role-policy-document file://trust.json

aws iam put-role-policy \
  --role-name orders-clean-glue \
  --policy-name orders-clean-access \
  --policy-document file://permissions.json
```

## The hidden third piece: PassRole

You are allowed to create Glue jobs. You create one and give it the role `orders-clean-glue`. AWS then checks whether **you** may hand that role to a service. The action is `iam:PassRole`. Without this check, anybody who can create a job could attach an administrator role and gain its power.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": "arn:aws:iam::123456789012:role/orders-clean-glue",
      "Condition": { "StringEquals": { "iam:PassedToService": "glue.amazonaws.com" } }
    }
  ]
}
```

## Finding the cause of AccessDenied

Read the message slowly. It normally names the principal, the action and often the resource. Then ask these questions in order:

1. Is it the identity I think it is? Run `aws sts get-caller-identity` or look at the role on the job.
2. Is the action in the role's policy, spelled the same way?
3. Does the resource ARN match, with or without `/*`?
4. Is there an explicit deny in a bucket policy or an organization policy?
5. Is the object encrypted with a KMS key the role cannot use?
6. Does Lake Formation control the table? Then IAM alone is not enough. See [Lake Formation, KMS and VPC](#/08-aws/12-lake-formation-security).

You can also test a role without running the job:

```bash
aws iam simulate-principal-policy \
  --policy-source-arn arn:aws:iam::123456789012:role/orders-clean-glue \
  --action-names s3:GetObject \
  --resource-arns arn:aws:s3:::my-company-raw/orders/2026-03-01.csv \
  --query "EvaluationResults[].[EvalActionName,EvalDecision]" --output text
```

Example output:

```text
s3:GetObject    allowed
```

The simulator is helpful but does not reproduce every real condition, so a real test run is still the final proof.

## In production

**One role per job.** A shared "data-role" slowly collects the permissions of every job that uses it. Separate roles keep damage small, and the audit log shows which job did what.

**Least privilege, in steps.** Nobody writes a perfect policy the first time. Start narrow, run, add what is missing. IAM Access Analyzer can generate a policy from the calls recorded in CloudTrail, the AWS audit log, and can point out resources shared outside your account.

**No long-lived keys.** Never put an access key in code, a notebook or Git. Code on AWS gets credentials from its role. CI systems such as GitHub Actions can use OpenID Connect to assume a role for a few minutes.

**Guard rails.** The central team sets service control policies such as "nobody may turn off audit logs". Permissions boundaries let teams create their own roles without exceeding a maximum.

**Size limits.** A managed policy can hold 6,144 characters without white space. If you reach that, the role is probably doing too many jobs.

> **Warning:** A wildcard in both places, `"Action": "*"` and `"Resource": "*"`, is an administrator. In code review, treat it as a bug until somebody explains it.

## Common mistakes

- **Bucket ARN where an object ARN is needed.** Symptom: listing works but reading fails, or the reverse. Fix: `ListBucket` on the bucket, `GetObject` and `PutObject` on `bucket/*`.
- **Correct permissions, wrong trust policy.** Symptom: the service says it cannot assume the role. Fix: put the right service, such as `glue.amazonaws.com`, in the trust policy.
- **Missing `iam:PassRole`.** Symptom: you can edit a job but creating it with a role is denied. Fix: allow `iam:PassRole` for that one role.
- **Forgetting KMS.** Symptom: S3 permissions are right, yet reading an encrypted object is denied. Fix: allow `kms:Decrypt` (and `kms:GenerateDataKey` for writing) and check the key policy.
- **Fixing it with admin rights.** Symptom: everything works and nobody knows what the job needs. Fix: remove the admin policy and add the actions named in the errors.

## Practice

```exercise
{"task":"A Lambda function must read objects under s3://my-company-raw/clicks/ and send messages to the SQS queue arn:aws:sqs:us-east-1:123456789012:clicks-todo. It never lists the bucket. Write the smallest permissions policy, leaving logging out.","hint":"Two statements. Which ARN shape does s3:GetObject need? What is the action name for sending an SQS message?","solution":"{\n  \"Version\": \"2012-10-17\",\n  \"Statement\": [\n    {\n      \"Effect\": \"Allow\",\n      \"Action\": \"s3:GetObject\",\n      \"Resource\": \"arn:aws:s3:::my-company-raw/clicks/*\"\n    },\n    {\n      \"Effect\": \"Allow\",\n      \"Action\": \"sqs:SendMessage\",\n      \"Resource\": \"arn:aws:sqs:us-east-1:123456789012:clicks-todo\"\n    }\n  ]\n}","lang":"json"}
```

```exercise
{"task":"A role has Allow s3:* on every bucket. The bucket policy of my-company-hr has Deny s3:GetObject for every principal except the role hr-reader. Can the first role read the HR files? Explain in one sentence.","hint":"What beats an allow?","solution":"No. The explicit deny in the bucket policy matches the role and always wins over an allow, however wide that allow is.","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"No policy mentions an action. What happens?","options":["It is allowed","It is denied","It is allowed for roles only","AWS asks the account owner"],"answer":1,"why":"Every request starts as an implicit deny. Only a matching allow changes that."},
{"q":"Which ARN is right for s3:ListBucket?","options":["arn:aws:s3:::my-company-raw/*","arn:aws:s3:::*/*","arn:aws:s3:::my-company-raw","arn:aws:iam:::my-company-raw"],"answer":2,"why":"ListBucket acts on the bucket itself. The version with /* matches objects, so the listing would be denied."},
{"q":"What does a trust policy control?","options":["Who may assume the role","Which buckets the role reads","How long logs are kept","Which key encrypts the data"],"answer":0,"why":"Trust policy: who may become the role. The permissions policy says what the role can do afterwards."},
{"q":"A service control policy allows s3:*. The role has no policy at all. Can the role read S3?","options":["Yes, the organization allows it","Yes, but only in one Region","Only with multi-factor authentication","No, an organization policy limits but never grants"],"answer":3,"why":"SCPs set the outer limit. The role still needs its own allow. Reading an SCP allow as a grant is a common mistake."},
{"q":"You can create Glue jobs but get an error when you attach a role to one. What is probably missing?","options":["s3:PutObject for you","iam:PassRole for you","glue:StartCrawler for the job","kms:Decrypt for the role"],"answer":1,"why":"Handing a role to a service needs iam:PassRole on that role. The job's own permissions are not checked until it runs."}
]
```

```cards
[
{"q":"What wins: an explicit deny or an allow?","a":"The explicit deny, always."},
{"q":"User or role for a job?","a":"A role. It gives temporary credentials and has no password or key to leak."},
{"q":"The two halves of a role?","a":"Trust policy (who may assume it) and permissions policies (what it may do)."},
{"q":"Cross-account access needs what?","a":"An allow on both sides: the caller's policy and the resource's policy."},
{"q":"What does iam:PassRole protect against?","a":"Someone giving a service a more powerful role than they are allowed to use themselves."},
{"q":"S3 allowed but encrypted object denied. What to check?","a":"kms:Decrypt on the role and the KMS key policy."}
]
```

## Sources

- [Policy evaluation logic](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic.html)
- [Security best practices in IAM](https://docs.aws.amazon.com/IAM/latest/UserGuide/best-practices.html)
- [IAM and AWS STS quotas](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_iam-quotas.html)
- [Grant a user permissions to pass a role to an AWS service](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_use_passrole.html)
