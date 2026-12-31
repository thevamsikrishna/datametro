---
title: Security and privacy for data
level: intermediate
minutes: 45
summary: Protect data with least privilege, encryption and masking, and design tables so that a person's data can be found and deleted.
---

## The problem

A new analyst at ShopKart gets access to "the sales data". The table also holds names, phone numbers and addresses of 8 million customers. She exports it to her laptop to build a chart. The laptop is stolen on a train.

Nobody acted with bad intent. The design made the mistake easy: she received more than she needed, the sensitive columns were readable, and nothing noticed an export of 8 million rows. **Security** means that only the right people can reach the data. **Privacy** means that data about people is used only for proper reasons, and only as long as needed. You need both.

This lesson explains engineering, not legal advice. Your company's privacy and legal teams decide what applies to you.

## Know what you hold

You cannot protect what you have not labelled. Four classes are enough for most companies:

| Class | Example | Default rule |
| --- | --- | --- |
| Public | Product prices | Everyone |
| Internal | Sales per store | All employees |
| Confidential | Customer name, email, salary | Named groups, masked by default |
| Restricted | Card numbers, health data, passwords | Avoid storing; few people; every access logged |

**Personal data** is wider than names. In the GDPR, it is any information about an identified or identifiable person. An online identifier, a location or a customer number can be enough. Three harmless columns, such as postcode, birth date and gender, can together point to one person.

The cheapest protection is **not to collect**. If the report needs the city, do not copy the address.

## Four layers of protection

```flow
{"title":"What protects one customer row","nodes":[{"id":"who","label":"1. Identity","col":0,"row":0,"detail":"People sign in through single sign-on with a second factor. Jobs use their own role or managed identity with short-lived credentials. No shared accounts, no permanent keys in code."},{"id":"net","label":"2. Network","col":1,"row":0,"detail":"Databases and storage are reachable through private endpoints, not from the public internet. This limits the harm of a leaked password. It does not replace permissions, because most users are already inside."},{"id":"perm","label":"3. Permission","col":2,"row":0,"detail":"**Least privilege:** only what the task needs. Rights go to groups, not to persons. Row rules: a store manager sees only her store. Reviewed every quarter, because people change jobs and keep old rights."},{"id":"mask","label":"4. Masked columns","col":3,"row":0,"detail":"Phone shows as `XXXXXX4321` for most roles. The full value appears only for support staff who need to call. The rule is stored in the catalog, so it applies to every query and tool that goes through it."},{"id":"row","label":"The data, encrypted","col":4,"row":0,"detail":"Encrypted on disk and in transit. Protects against stolen disks and listening on the network. It does **not** protect against a user with valid rights: the system decrypts for them."},{"id":"log","label":"Audit log","col":2,"row":1,"detail":"Who read which table, when, from where. Kept in a separate account that administrators of the data platform cannot change. An alert fires for unusual exports, such as 8 million rows by one user."}],"edges":[["who","net","signed in"],["net","perm","reaches"],["perm","mask","allowed table"],["mask","row","allowed columns"],["perm","log","recorded"]]}
```

Example rules, in Databricks SQL (not run here):

```sql
CREATE FUNCTION sec.mask_phone(phone STRING) RETURNS STRING
RETURN CASE WHEN is_account_group_member('support_callers') THEN phone
            ELSE concat('XXXXXX', right(phone, 4)) END;

ALTER TABLE silver.customers ALTER COLUMN phone SET MASK sec.mask_phone;
GRANT SELECT ON TABLE silver.customers TO `sales_analysts`;
```

## Hash, token or encryption?

Analysts often need to **count and join** customers without knowing who they are. Replace the identifier with a stand-in. This is *pseudonymisation*.

```python
import hashlib, hmac
key = b"load-me-from-the-secret-manager"
def token(value): return hmac.new(key, value.strip().lower().encode(), hashlib.sha256).hexdigest()[:16]
def mask(email): name, domain = email.split("@"); return name[0] + "***@" + domain
print(token("Asha@Example.com"), token("asha@example.com "), mask("asha@example.com"))
# Why a plain hash of a phone number is weak: every number can be tried
plain = hashlib.sha256(b"9000004321").hexdigest()
print("recovered:", next(str(n) for n in range(9_000_000_000, 9_000_010_000)
      if hashlib.sha256(str(n).encode()).hexdigest() == plain))
```

```output
598928e5a59adac6 598928e5a59adac6 a***@example.com
recovered: 9000004321
```

The second part is the lesson. A **plain** hash of a phone number is not protection, because all possible numbers can be tried quickly. With a secret key (HMAC), this attack needs the key. Real code loads the key from a secret store, and only the job that creates tokens may read it.

| Method | Same input, same output? | Can be reversed? | Use |
| --- | --- | --- | --- |
| Mask | Not reliably | No | Show part of a value on a screen |
| Plain hash | Yes | By guessing, for phones, emails, ids | Not for privacy |
| Keyed hash (HMAC) | Yes | Only by guessing with the key | Join and count in analytics |
| Token table | Yes | Yes, through a protected table | When some process needs the original |
| Encryption | Depends on the method | Yes, with the key | Protect a value that must come back |

Pseudonymised data is still personal data under the GDPR, because someone can link it back with the additional information. Only truly **anonymous** data is outside, and that is much harder than removing names.

## What the laws ask of a data engineer

Laws differ by country, and more than one can apply. Two examples that affect your designs:

- **GDPR (EU).** Among its principles are data minimisation and storage limitation: keep only what is needed, and no longer than necessary. People have a right to erasure in certain cases (Article 17). Requests must be answered without undue delay and within one month, which can be extended by two months in complex cases. Breaches go to the authority within 72 hours where feasible, unless a risk is unlikely.
- **DPDP (India).** The Digital Personal Data Protection Act 2023 got its Rules in November 2025. Obligations start in stages. The main duties, including breach notice, apply from May 2027. Rule 7 asks for notice to the Board without delay, and for details within 72 hours of becoming aware, unless the Board allows longer. Check the official text for your case.

Card payments have an industry standard, PCI DSS. The card verification code must not be stored after authorisation, even encrypted.

### Designing for deletion

"Delete everything about customer 81" is easy in one database. In a lake, copies are everywhere: raw files, five tables, a feature store, exports, backups.

```steps
{"title":"Deleting one person from a lakehouse","steps":[{"title":"Find","text":"Use a map: which tables hold personal data, and which column is the person's key. It comes from catalog labels and lineage. Without the map, the request becomes a search of several weeks."},{"title":"Delete in tables","text":"Run `DELETE` by key in each table. Do the base tables first, then rebuild or delete in those derived from them."},{"title":"Remove old versions","text":"The rows still exist in older files for time travel. In Delta, run `VACUUM` after the retention time. With deletion vectors, `REORG TABLE ... APPLY (PURGE)` comes first. In Iceberg, rewrite the files and expire snapshots."},{"title":"Raw files, streams, copies","text":"Raw files must be rewritten, or kept for a short time only. Topics expire by retention. Tell teams and vendors who received exports."},{"title":"Prove it","text":"Search again for the key, and record the date and the tables, without storing the personal data in the proof."}]}
```

Two designs make this simple. Keep identity in **one** small table, and use only a random `customer_key` elsewhere. Deleting the identity row then breaks the link for the rest, if nothing else identifies the person. Or encrypt each person's fields with an own key and destroy the key, called *crypto-shredding*. Ask your privacy team whether either is accepted.

Backups are a common question. Agree on a documented rule, for example that backups expire after 35 days and that deletions are applied again after any restore.

## The same protection in each environment

| Need | AWS | Azure | Google Cloud | On-prem |
| --- | --- | --- | --- | --- |
| Job identity | IAM roles | Managed identities | Service accounts, without key files | Kerberos |
| Table, row, column rules | Lake Formation | Unity Catalog, Fabric | BigQuery policies and masking | Ranger |
| Keys | KMS | Key Vault | Cloud KMS | HashiCorp Vault, hardware modules |
| Private access | VPC endpoints | Private Link | Private Service Connect, VPC Service Controls | Firewalls, network zones |
| Audit | CloudTrail | Azure Monitor, activity log | Cloud Audit Logs | Ranger and server audits |
| Find personal data | Macie | Purview information protection | Sensitive Data Protection | Scanners in the catalog |

## In production

**Secrets.** Never in Git, notebooks or logs. If a password was committed, deleting the line is not enough because history keeps it. Replace the password first, then clean up.

**Test environments** are the usual weak spot. Do not copy production customers there. Use generated or masked data.

**Do not forget the side doors.** Masking in the catalog is useless if the same person can read the Parquet files directly. Allow file access only to the platform's own identities.

**Logs leak.** A helpful `print(row)` in an error handler puts phone numbers into the log system, which many more people can read.

**Review regularly.** Every quarter, owners confirm who still needs access. Remove rights that were not used for 90 days. Every cloud can show the last use.

## Common mistakes

- **Rights for persons and not for groups.** Symptom: former team members can still read. Fix: groups connected to the HR system.
- **Plain hashing called anonymous.** Symptom: a colleague recovers phone numbers in minutes. Fix: a keyed hash, and treat it as personal data.
- **Encryption at rest as the only measure.** Symptom: "we are encrypted", but every analyst sees salaries. Fix: permissions and masking.
- **One admin role for all jobs.** Symptom: a small export job could delete the lake. Fix: one identity per job or team, with narrow rights.
- **Deleting only the current rows.** Symptom: the customer is still in time travel and raw files. Fix: plan old versions, raw data and exports.

## Practice

```exercise
{"task":"A table silver.orders has: order_id, customer_name, phone, email, delivery_address, city, pincode, amount, ordered_at. Analysts need sales by city and the number of repeat customers. Design what they get, column by column, and say who may see the original.","hint":"Repeat customers need a stable stand-in. Which location detail is enough?","solution":"View gold.orders_analytics for group sales_analysts:\n- order_id: keep\n- customer_token: keyed hash of a clean customer id or phone, for counting repeats\n- city: keep. pincode: only the first 3 digits, or leave it out\n- amount, ordered_at: keep\n- customer_name, phone, email, delivery_address: not included\nOriginal table: only the order pipeline identity, and group support_callers with phone visible and every access logged.\nAnalysts get no right on silver.orders and none on the files.\nThe token is still personal data, so retention and deletion apply to this view's table as well.","lang":"text"}
```

```exercise
{"task":"A cloud access key was found in a public Git repository 20 minutes ago. Put these in order and add what is missing: delete the file, look at the audit log, disable the key, tell the security team, create a new secret.","hint":"Automated scanners find such keys within minutes.","solution":"1. Disable the key at once. Every minute counts, and deleting the file changes nothing.\n2. Tell the security team, and save the evidence.\n3. Read the audit log: what did this key do since the commit time? New users, new servers, downloads?\n4. Give the application a new identity. Better a role with short-lived credentials than a new permanent key.\n5. Remove the secret from the code and the Git history. Copies may exist, so it stays burnt for ever.\n6. If personal data could be read, the privacy team decides about notifications.\n7. Prevention: secret scanning before commit and in CI; block the creation of permanent keys.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Data is encrypted on disk. An analyst with SELECT rights reads all salaries. Why did encryption not help?","options":["The key was too short","The system decrypts for every user with valid rights","Salaries cannot be encrypted","The disk was not full"],"answer":1,"why":"Encryption at rest protects against stolen disks. Only permissions and masking limit authorised users."},{"q":"Why is a plain SHA-256 of a phone number weak?","options":["SHA-256 is broken","It is too long for a column","There are few enough phone numbers to try them all","Phones contain only digits, which cannot be hashed"],"answer":2,"why":"The algorithm is fine. The input has too few possibilities. A secret key makes guessing useless without that key."},{"q":"Is a table with keyed-hash customer tokens still personal data under the GDPR?","options":["Yes, because it can be linked back with the additional information","No, names are gone","Only if it has emails","Only outside the EU"],"answer":0,"why":"It is pseudonymised, not anonymous. Removing names feels sufficient, but the link still exists."},{"q":"You ran DELETE for a customer in a Delta table. Where is the data still?","options":["Nowhere","Only in the catalog","In the query cache of the driver only","In older data files until they are vacuumed, and in raw files and exports"],"answer":3,"why":"Table formats keep old files for time travel. Other copies have to be handled separately."},{"q":"What is the best way for a job in the cloud to authenticate?","options":["A shared admin password","An access key in the notebook","A role or managed identity with short-lived credentials","A key in an environment file in Git"],"answer":2,"why":"There is no permanent secret that could leak, and rights can be limited per job."},{"q":"Masking is set in the catalog, but analysts can also read the storage bucket. What is the result?","options":["The mask is bypassed by reading the files","Files are masked too","Queries fail","Only slower queries"],"answer":0,"why":"Catalog rules work only for access through the catalog. Direct file access must be closed."}]
```

```cards
[{"q":"What is least privilege?","a":"Each person and job gets only the rights that the task needs"},{"q":"Security and privacy: what is the difference?","a":"Security controls who can reach data; privacy controls why, how and how long data about people is used"},{"q":"What is pseudonymisation?","a":"Replacing identifiers so that a person can only be recognised with separately kept information"},{"q":"HMAC or plain hash for phone numbers?","a":"HMAC with a protected key; a plain hash can be guessed"},{"q":"GDPR deadline for answering a person's request","a":"Without undue delay and within one month, extendable by two months in complex cases"},{"q":"What is crypto-shredding?","a":"Encrypting a person's data with an own key and destroying the key to make it unreadable"},{"q":"First step when a key leaks","a":"Disable the key, before cleaning up the repository"},{"q":"Why is production data in test dangerous?","a":"Test systems have weaker controls and more users"}]
```

## Sources

- [GDPR Article 4: definitions](https://gdpr-info.eu/art-4-gdpr/)
- [GDPR Article 12: time limits for answers](https://gdpr-info.eu/art-12-gdpr/) and [Article 17: erasure](https://gdpr-info.eu/art-17-gdpr/)
- [Government of India: DPDP Rules 2025 explained (PIB)](https://static.pib.gov.in/WriteReadData/specificdocs/documents/2025/nov/doc20251117695301.pdf)
- [Azure Databricks: prepare data for GDPR compliance](https://learn.microsoft.com/en-us/azure/databricks/security/privacy/gdpr-delta)
- [AWS IAM security best practices](https://docs.aws.amazon.com/IAM/latest/UserGuide/best-practices.html)
- [PCI SSC FAQ 1280: card verification codes](https://www.pcisecuritystandards.org/faqs/1280/)
