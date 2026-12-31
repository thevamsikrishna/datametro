---
title: Cloud Storage
level: beginner
minutes: 30
summary: Store, organize, protect and expire data files in Google Cloud Storage without losing or overwriting anything.
---

## The problem

Forty shops send order files every night. Today they land on a server under somebody's desk. The disk is nearly full. Last week a shop sent its file twice, and the second copy, which was empty, replaced the good one. Nobody can get it back.

You need a place that does not fill up, survives broken hardware, can be read by many tools, and gives you a way back after a mistake. On Google Cloud that place is **Cloud Storage**.

## Buckets and objects

Cloud Storage is an **object store**. A **bucket** is a named container. An **object** is a file plus some facts about it, such as its size, type and creation time. The address of an object looks like this:

`gs://my-company-raw/orders/source=shop-07/ingest_date=2026-12-30/orders.csv`

Five rules explain most of its behaviour:

1. Bucket names are unique across all of Google Cloud. Names cannot be changed later, and neither can the location.
2. One object can be up to 5 TiB. The number of objects has no practical limit.
3. You cannot edit part of an object. You write a new version of the whole object.
4. Each write gets a new **generation** number. It identifies exactly which version you mean.
5. In a normal bucket, folders do not exist. The slashes are only characters in the name.

Rule 5 has a cost. "Renaming a folder" with a million files means a million copies. If you need real folders, create the bucket with a **hierarchical namespace**. Folder renames are then one atomic step, which helps Spark jobs that rename their output. You must choose this when you create the bucket.

```flow
{"title":"The life of an order file","nodes":[
{"id":"shop","label":"Shop export","col":0,"row":0,"detail":"Writes one CSV per night. It may send the same file twice, so the name must say which shop and which day."},
{"id":"raw","label":"Raw bucket","col":1,"row":0,"detail":"Keeps the file exactly as it arrived. Pipelines may read here but never edit. Object names carry source and date."},
{"id":"cur","label":"Curated bucket","col":2,"row":0,"detail":"Cleaned Parquet written by the pipeline. Can always be rebuilt from raw."},
{"id":"bq","label":"BigQuery","col":3,"row":0,"detail":"Loads the files into tables. Works best when the bucket and the dataset are in the same location."},
{"id":"cold","label":"Colder class","col":1,"row":1,"detail":"A lifecycle rule moves raw files that are rarely read to Nearline or Coldline, then deletes them when the agreed time is over."},
{"id":"soft","label":"Soft-deleted","col":2,"row":1,"detail":"A deleted or overwritten object stays recoverable for 7 days by default. You pay for the storage during that time."}
],"edges":[["shop","raw","upload"],["raw","cur","pipeline"],["cur","bq","load"],["raw","cold","after 30 days"],["raw","soft","delete or overwrite"]]}
```

## Worked example: a safe landing zone

**1. Create the bucket.**

```bash
gcloud storage buckets create gs://my-company-raw \
  --location=us-central1 \
  --uniform-bucket-level-access \
  --public-access-prevention
```

**Uniform bucket-level access** turns off the old per-object permission lists (ACLs), so IAM is the only place to look. After 90 days in a row it can no longer be switched off. **Public access prevention** stops anybody from opening the bucket to the internet by mistake.

**2. Upload, but never overwrite.** This is the fix for the empty second file:

```bash
gcloud storage cp orders.csv \
  gs://my-company-raw/orders/source=shop-07/ingest_date=2026-12-30/orders.csv \
  --if-generation-match=0
```

Generation `0` means "only if no live object with this name exists". A second upload fails with *412 Precondition Failed* instead of silently replacing the file. The same idea protects two jobs that write one name: read the generation first, then write only if it is still the same.

**3. Look around and copy many files.**

```bash
# List one day for all shops. ** means any depth.
gcloud storage ls "gs://my-company-raw/orders/**/ingest_date=2026-12-30/*"

# Size of a prefix
gcloud storage du --summarize gs://my-company-raw/orders/

# Copy only what is new or changed. Uploads run in parallel.
gcloud storage rsync ./export gs://my-company-raw/orders/source=shop-07 --recursive
```

**4. Expire old files.** Save the rules as `lifecycle.json`:

```json
{
  "rule": [
    {
      "action": {"type": "SetStorageClass", "storageClass": "NEARLINE"},
      "condition": {"age": 30, "matchesPrefix": ["orders/"]}
    },
    {
      "action": {"type": "Delete"},
      "condition": {"age": 730, "matchesPrefix": ["orders/"]}
    }
  ]
}
```

```bash
gcloud storage buckets update gs://my-company-raw --lifecycle-file=lifecycle.json
```

A change to the rules can take up to 24 hours to have effect. Test on a small prefix first, because a wrong delete rule is very efficient.

> **Tip:** Old tutorials use `gsutil`. It is a legacy tool, and after March 2027 it is no longer part of the Google Cloud CLI package. Use `gcloud storage`.

## Storage classes

All classes give the same API and quick access. You trade a lower storage charge for a retrieval charge and a minimum time.

| Class | Made for | Minimum duration | Retrieval fee |
| --- | --- | --- | --- |
| Standard | Data read often, or kept only briefly | None | No |
| Nearline | Read about once a month | 30 days | Yes |
| Coldline | Read about once a quarter | 90 days | Yes |
| Archive | Read less than once a year | 365 days | Yes |

The minimum duration is a billing rule, not a lock. You can delete a Coldline file after ten days, but you still pay for ninety. If you cannot predict the reads, **Autoclass** moves each object between classes for you. There is also a **Rapid** class for very fast zonal storage, mainly for AI training; an ordinary pipeline does not need it.

## Location

A bucket is in one **region**, a **dual-region** (two regions) or a **multi-region** (a large area such as `US`). More places means better availability and a higher charge.

For data pipelines, one rule wins: put the bucket where the compute is. When a BigQuery load reads from a bucket in another location, data transfer charges apply.

## Getting data back

- **Soft delete** is on by default for new buckets. Deleted and overwritten objects can be restored for 7 days. You can set 3 to 90 days, or 0 to turn it off.
- **Object Versioning** keeps old generations until you or a lifecycle rule removes them. It suits files that are edited often.
- **Retention policies** and object holds do the opposite: they stop anyone from deleting too early. Use them for legal rules.

Buckets with short-lived files, such as Spark or Dataflow temporary data, are the exception. There, soft delete keeps terabytes you never want back. Turn it off for them:

```bash
gcloud storage buckets update gs://my-company-tmp --clear-soft-delete
```

None of these replaces a tested recovery. Restore one file on purpose, before you need to.

## In production

**Two or more buckets.** Keep raw and curated data in separate buckets. Pipelines get read access to raw and write access to curated, and no person can edit raw.

**Roles that fit.** `roles/storage.objectViewer` reads. `roles/storage.objectCreator` adds files but cannot read, delete or overwrite, which is perfect for a partner who only delivers. `roles/storage.objectUser` reads and writes.

**File size.** Thousands of tiny files slow down Spark and BigQuery external tables. Aim for files of around a few hundred megabytes in Parquet. See [File formats](#/01-foundations/06-file-formats).

**React to arrivals.** A bucket can send a message to Pub/Sub, or an Eventarc trigger can start a Cloud Run function, for each new object. Delivery can repeat, so make the reader safe to run twice.

**Large moves.** Use Storage Transfer Service for scheduled or very large copies from S3, Azure or another bucket. It retries and keeps a record.

**What you pay for:** stored data, operations (each upload, list and read), retrieval from colder classes, early deletion, and network traffic out of the location. See the pricing page.

> **Interview:** "How do you stop a double delivery from corrupting raw data?" Use names with source and date, `if-generation-match=0`, no delete right for the sender, and soft delete as a second net.

## Common mistakes

- **The same name every day.** Symptom: `orders.csv` always holds only the last delivery. Fix: put source and date in the name.
- **Cold classes for data that is read daily.** Symptom: the bill goes up after a "saving". Fix: check how often files are read, or use Autoclass.
- **Temporary data with soft delete on.** Symptom: storage is much larger than the visible files. Fix: turn soft delete off for temporary buckets, and add a delete rule.
- **Turning on uniform access without looking.** Symptom: a partner loses access. Fix: list the ACL grants first and replace them with IAM roles.
- **Personal data in names.** Symptom: an email address appears in every log. Fix: use IDs in object names.

## Practice

```exercise
{"task":"Two systems, shop-a and shop-b, each send one file per day. Write commands that upload today's files so that a rerun fails loudly instead of replacing an earlier arrival.","hint":"Names need source and date. Which generation means that nothing is there yet?","solution":"D=2026-12-30\nfor s in shop-a shop-b; do\n  gcloud storage cp $s.csv \\\n    gs://my-company-raw/orders/source=$s/ingest_date=$D/orders.csv \\\n    --if-generation-match=0\ndone","lang":"bash"}
```

```exercise
{"task":"Logs in gs://my-company-raw/logs/ are read for two weeks, then almost never, and must be deleted after one year. Write the lifecycle rules.","hint":"One rule changes the class, one deletes. Check the minimum duration of the class you choose against the one-year limit.","solution":"{\n  \"rule\": [\n    {\"action\": {\"type\": \"SetStorageClass\", \"storageClass\": \"COLDLINE\"},\n     \"condition\": {\"age\": 14, \"matchesPrefix\": [\"logs/\"]}},\n    {\"action\": {\"type\": \"Delete\"},\n     \"condition\": {\"age\": 365, \"matchesPrefix\": [\"logs/\"]}}\n  ]\n}\n\nColdline has a 90-day minimum, which fits. Archive has a 365-day minimum, so it is a poor choice for data deleted at one year.","lang":"json"}
```

## Check yourself

```quiz
[
{"q":"Why does renaming a folder take long in a normal bucket?","options":["Google checks each file for viruses","Folders are locked for 24 hours","Every object must be copied to a new name","The bucket must change its location"],"answer":2,"why":"The folder is only part of each object name. A bucket with hierarchical namespace has real folders and renames them in one step."},
{"q":"What does `--if-generation-match=0` do on an upload?","options":["Uploads only if no live object has this name","Deletes all old generations","Turns versioning off","Uploads in one single part"],"answer":0,"why":"Zero is a special value that means the object must not exist. Otherwise the request fails with 412."},
{"q":"You delete a Coldline object after 10 days. What happens?","options":["The delete is refused until day 90","It moves to Archive","Nothing special, you pay for 10 days","It is deleted, and you are billed as if it stayed 90 days"],"answer":3,"why":"The minimum duration affects the bill, not the delete. A retention policy is the feature that refuses deletes."},
{"q":"A partner should deliver files but never see or replace existing ones. Which role?","options":["storage.objectUser","storage.objectCreator","storage.admin","storage.objectViewer"],"answer":1,"why":"objectCreator can only create. objectUser can also read, overwrite and delete."},
{"q":"Somebody deleted yesterday's raw file by mistake. The bucket has default settings. What now?","options":["Restore it from soft delete","It is gone for good","Ask Google support for a disk backup","Recreate the bucket"],"answer":0,"why":"Soft delete is on by default with 7 days. After that time the object is really gone."}
]
```

```cards
[
{"q":"What is a generation?","a":"A number that identifies one exact version of an object. Every write creates a new one."},
{"q":"Largest single object?","a":"5 TiB."},
{"q":"Default soft delete time?","a":"7 days. It can be 3 to 90 days, or 0 for off."},
{"q":"Minimum durations: Nearline, Coldline, Archive?","a":"30, 90 and 365 days."},
{"q":"What does uniform bucket-level access do?","a":"Turns off ACLs, so that only IAM decides access. It cannot be undone after 90 days in a row."},
{"q":"When is a hierarchical namespace useful?","a":"When jobs rename folders, such as Spark output. It must be chosen at bucket creation."},
{"q":"gsutil or gcloud storage?","a":"gcloud storage. gsutil leaves the Google Cloud CLI package after March 2027."}
]
```

## Sources

- [About Cloud Storage buckets](https://docs.cloud.google.com/storage/docs/buckets)
- [Storage classes](https://docs.cloud.google.com/storage/docs/storage-classes)
- [Request preconditions](https://docs.cloud.google.com/storage/docs/request-preconditions)
- [Soft delete](https://docs.cloud.google.com/storage/docs/soft-delete)
- [Object Lifecycle Management](https://docs.cloud.google.com/storage/docs/lifecycle)
- [The gsutil tool and its retirement notice](https://docs.cloud.google.com/storage/docs/gsutil)
