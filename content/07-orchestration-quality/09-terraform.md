---
title: Infrastructure as code with Terraform
level: pro
minutes: 50
summary: Describe cloud resources in Terraform, read a plan with confidence, and run it safely in a team with remote state.
---

## The problem

Your data platform was built by clicking. Someone made a storage bucket, a role, a database and forty settings in a web console. It works.

Now you need the same thing for a test environment. Nobody remembers all the settings. You click for two days, and the test environment behaves slightly differently, so tests prove little. Then an auditor asks who opened the bucket to another account, and when. There is no answer.

**Infrastructure as code** means describing these resources in text files. The files live in Git, changes are reviewed, and a tool makes the cloud match the files. **Terraform** is the best known tool for it. This lesson uses features available from version 1.10 on. OpenTofu is an open source fork with nearly the same language.

## Describe the goal, not the steps

A shell script says *how*: create this, then change that. Run it twice and it fails, because the bucket exists. Terraform files say *what* should exist. Terraform compares three things:

- The **configuration**: your `.tf` files, the goal.
- The **state**: a file in which Terraform remembers what it created.
- The **real world**: what the cloud reports now.

From the differences it makes a **plan**: what to add, change or destroy. You read it, and only then does it act.

This toy version of a plan shows the idea:

```python
code  = {"raw_bucket": {"versioning": True,  "expire_days": 90},
         "etl_role":   {"policy": "read-raw"},
         "alerts":     {"email": "data-team@example.com"}}
state = {"raw_bucket": {"versioning": True,  "expire_days": 30},
         "etl_role":   {"policy": "read-raw"},
         "old_bucket": {"versioning": False, "expire_days": 7}}

add = change = destroy = 0
for name in sorted(code.keys() | state.keys()):
    if name not in state:
        add += 1; print(f"+ {name} will be created")
    elif name not in code:
        destroy += 1; print(f"- {name} will be destroyed")
    elif code[name] != state[name]:
        change += 1
        diff = {k: (state[name].get(k), v) for k, v in code[name].items() if state[name].get(k) != v}
        print(f"~ {name} will be updated: " + ", ".join(f"{k} {a} -> {b}" for k, (a, b) in diff.items()))
print(f"Plan: {add} to add, {change} to change, {destroy} to destroy.")
```

```output
+ alerts will be created
- old_bucket will be destroyed
~ raw_bucket will be updated: expire_days 30 -> 90
Plan: 1 to add, 1 to change, 1 to destroy.
```

The most important line is the one with the minus sign. `old_bucket` is in the state but no longer in the code, so it will be destroyed. Deleting a few lines of text can delete a real database.

```flow
{"title":"What happens in plan and apply","nodes":[{"id":"tf","label":".tf files","col":0,"row":0,"detail":"The goal, written in HCL, the Terraform language. Stored in Git."},{"id":"plan","label":"terraform plan","col":1,"row":1,"detail":"Compares code, state and reality, and prints the differences. It changes nothing in the cloud."},{"id":"state","label":"State (remote)","col":0,"row":2,"detail":"The memory of Terraform, kept in shared storage with a lock. It can contain secrets, so protect it."},{"id":"rev","label":"Review","col":2,"row":1,"detail":"A person reads the plan. Look first for **destroy** and **replace**."},{"id":"apply","label":"terraform apply","col":3,"row":1,"detail":"Carries out the plan in the right order and updates the state."},{"id":"prov","label":"Provider","col":4,"row":0,"detail":"A plugin that translates resources into API calls for AWS, Azure, Google Cloud, Snowflake, Databricks and many more."},{"id":"cloud","label":"Cloud","col":5,"row":1,"detail":"The real buckets, roles and databases."}],"edges":[["tf","plan"],["state","plan"],["plan","rev"],["rev","apply"],["apply","prov"],["prov","cloud"],["apply","state","update"]]}
```

## A first configuration

This creates a private bucket for raw data, with versions and a rule that removes old versions:

```hcl
terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
  backend "s3" {
    bucket       = "my-company-tfstate"
    key          = "data-platform/dev/terraform.tfstate"
    region       = "eu-west-1"
    use_lockfile = true
  }
}

provider "aws" {
  region = "eu-west-1"
  default_tags {
    tags = { project = "data-platform", env = var.env, managed_by = "terraform" }
  }
}

variable "env" {
  type        = string
  description = "Environment name"
  validation {
    condition     = contains(["dev", "test", "prod"], var.env)
    error_message = "env must be dev, test or prod."
  }
}

resource "aws_s3_bucket" "raw" {
  bucket = "my-company-raw-${var.env}"
  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_public_access_block" "raw" {
  bucket                  = aws_s3_bucket.raw.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "raw" {
  bucket     = aws_s3_bucket.raw.id
  depends_on = [aws_s3_bucket_versioning.raw]
  rule {
    id     = "remove-old-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }
}

output "raw_bucket" {
  value = aws_s3_bucket.raw.bucket
}
```

`aws_s3_bucket.raw.id` is a **reference**. It passes a value and tells Terraform that the bucket must exist first. You rarely need to write the order yourself.

The normal cycle:

```bash
terraform init                              # download providers, connect the state
terraform fmt -check && terraform validate  # format and syntax
terraform plan -var env=dev -out=tfplan
terraform apply tfplan                      # exactly the plan you read
```

```output
Example output (not run here)

Terraform will perform the following actions:
  # aws_s3_bucket.raw will be created
  # aws_s3_bucket_lifecycle_configuration.raw will be created
  # aws_s3_bucket_public_access_block.raw will be created
  # aws_s3_bucket_versioning.raw will be created

Plan: 4 to add, 0 to change, 0 to destroy.
```

## Reading a plan

| Sign | Meaning | How careful? |
|---|---|---|
| `+` | Create | Normal |
| `~` | Change in place | Read what changes |
| `-` | Destroy | Stop and ask why |
| `-/+` | Destroy, then create again | Very careful: the data in it is lost |

Some settings cannot be changed on an existing resource, so Terraform replaces it. A new name for a bucket or database looks like a small edit, but the plan says `forces replacement`.

If you only rename a resource *in the code*, add a `moved` block, so Terraform knows that it is the same thing:

```hcl
moved {
  from = aws_s3_bucket.raw
  to   = aws_s3_bucket.raw_data
}
```

To bring something made by hand under control, use an `import` block. To forget a resource without deleting it, use a `removed` block with `destroy = false`.

## State: the part that needs care

The state connects your code to real objects. Keep it in shared storage, never in Git. Two people who apply at once can damage it, so use a **lock**. For S3, set `use_lockfile = true`. Older guides use a DynamoDB table for this, a method that is now deprecated. Turn on versioning for the state bucket, so you can go back.

> **Warning:** The state is plain text and can contain passwords, even for variables marked `sensitive`. Restrict who can read it. Better, let the cloud create the secret, or use ephemeral values and write-only arguments, which newer versions do not store in the state.

## In production

Use **modules** for repeated groups. A module is a folder of `.tf` files with inputs and outputs, such as "a data domain with a bucket, a role and a database". Teams call it with their own values.

Give each environment its own state and, if possible, its own cloud account. A mistake in dev then cannot touch production. A common layout is a folder for each environment that calls the same modules.

Do not put everything into one state. A plan over 900 resources is slow, and one mistake can affect all of them. Split by area and by how often things change: network, storage, pipelines.

Run Terraform from CI, not from laptops. A pull request shows the plan as a comment, and a merge applies it with a role that ordinary users do not have. The method is the same as in [CI/CD for data](#/07-orchestration-quality/08-cicd).

People will still click in the console during an incident. The difference between code and reality is called **drift**. A nightly `terraform plan -detailed-exitcode` finds it: the exit code is 0 for no changes, 1 for an error and 2 for changes.

You can also test modules with `terraform test`, using files that end in `.tftest.hcl`:

```hcl
mock_provider "aws" {}

run "bucket_name_has_env" {
  command = plan
  variables {
    env = "test"
  }
  assert {
    condition     = aws_s3_bucket.raw.bucket == "my-company-raw-test"
    error_message = "The bucket name must contain the environment."
  }
}
```

Decide where Terraform stops. It is good for buckets, roles, networks, warehouses and clusters. Tables that change with each release usually belong to dbt or a migration tool.

## Common mistakes

- **Applying without reading.** Symptom: a database is replaced by an empty one. Fix: look for destroy and replace first, and set `prevent_destroy` on resources that hold data.
- **State on a laptop.** Symptom: a colleague's plan wants to create everything again. Fix: a remote backend with a lock.
- **`count` over a list of names.** Symptom: removing the first name changes or replaces all the others. Fix: `for_each` with stable keys.
- **Secrets in `.tf` files.** Symptom: passwords in Git history. Fix: a secrets manager, and rotate the leaked one.
- **Provider versions not fixed.** Symptom: the same code gives a new plan next month. Fix: version limits, and commit `.terraform.lock.hcl`.

## Practice

```exercise
{"task":"You need buckets for `raw`, `silver` and `gold` in each environment. Write one resource that creates all three, so that removing `silver` later does not touch the others.","hint":"Use `for_each` with a set. The key becomes part of the resource address.","solution":"resource \"aws_s3_bucket\" \"layer\" {\n  for_each = toset([\"raw\", \"silver\", \"gold\"])\n  bucket   = \"my-company-${each.key}-${var.env}\"\n}\n\n# Addresses: aws_s3_bucket.layer[\"raw\"], [\"silver\"], [\"gold\"].\n# Removing \"silver\" destroys only that one. With count the addresses would be\n# 0, 1 and 2, and gold would move from 2 to 1 and be replaced.","lang":"hcl"}
```

```exercise
{"task":"A pull request changes one word, and the plan says `1 to add, 0 to change, 1 to destroy` for a production database. What do you do?","hint":"Find the line marked `forces replacement`.","solution":"Do not apply.\n1. Find the attribute marked 'forces replacement', for example the identifier.\n2. If the change is not needed, take it back.\n3. If only the name in the code changed, add a moved block; the plan should then show no changes.\n4. If it really is needed, plan a migration: new database beside the old one, copy, check, switch, then remove the old one.\n5. Add prevent_destroy so that such a plan fails next time.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"What is the Terraform state for?","options":["It stores the history of your Git commits","It records which real resources belong to your code","It is a backup of your data"],"answer":1,"why":"State maps each resource in the code to a real object. It holds descriptions, not the contents of your buckets."},{"q":"You delete a resource block from the code and apply. What happens?","options":["The real resource is destroyed","Nothing, Terraform forgets it","Terraform asks AWS to make a copy"],"answer":0,"why":"It is in the state but not in the goal, so Terraform removes it. To only forget it, use a removed block with destroy = false."},{"q":"What does `-/+` mean in a plan?","options":["Changed in place","No change","Destroyed and created again"],"answer":2,"why":"A replacement removes the old object with its contents. In-place changes are marked with a tilde."},{"q":"Why use `use_lockfile = true` with the S3 backend?","options":["It encrypts the state","It stops two people from changing the state at the same time","It makes plans faster"],"answer":1,"why":"The lock prevents parallel writes that could damage the state. Encryption is a separate setting."},{"q":"Why prefer `for_each` to `count` for named buckets?","options":["It is the only one that works with S3","It creates them faster","Each has a stable key, so removing one does not shift the others"],"answer":2,"why":"`count` uses positions. Removing an item changes the positions of those after it and can cause replacements."},{"q":"What is drift?","options":["A difference between the code and the real resources","A slow plan","An old provider version"],"answer":0,"why":"Drift usually comes from changes by hand. A regular plan finds it."}]
```

```cards
[{"q":"What is infrastructure as code?","a":"Describing cloud resources in text files that a tool uses to create and change them."},{"q":"What does terraform plan do?","a":"Compares code, state and reality, and shows the differences without changing the cloud."},{"q":"What is a provider?","a":"A plugin that translates Terraform resources into the API calls of one platform."},{"q":"Where should the state live?","a":"In remote storage with a lock, versions and restricted access. Never in Git."},{"q":"What is a module?","a":"A reusable folder of Terraform files with inputs and outputs."},{"q":"What does a moved block do?","a":"Tells Terraform that a resource was renamed in the code, so it is not destroyed and created again."},{"q":"Exit code 2 of plan -detailed-exitcode?","a":"The plan worked and there are changes, which is useful for finding drift."},{"q":"What does prevent_destroy do?","a":"Makes any plan that would destroy that resource fail, as long as the block is still in the code."}]
```

## Sources

- [Terraform: S3 backend and state locking](https://developer.hashicorp.com/terraform/language/backend/s3)
- [Terraform: plan command](https://developer.hashicorp.com/terraform/cli/commands/plan)
- [Terraform: manage sensitive data](https://developer.hashicorp.com/terraform/language/state/sensitive-data)
- [Terraform: tests](https://developer.hashicorp.com/terraform/language/tests)
- [Terraform: moved block](https://developer.hashicorp.com/terraform/language/moved)
- [AWS provider: S3 lifecycle configuration](https://registry.terraform.io/providers/hashicorp/aws/latest/docs/resources/s3_bucket_lifecycle_configuration)
