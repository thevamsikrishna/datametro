---
title: Security: Kerberos and Ranger
level: advanced
minutes: 45
summary: Explain how Kerberos proves who is asking and Ranger decides what they may do, write a policy, and find the cause of the usual access errors.
---

## The problem

A shared Hadoop cluster holds orders, salaries and card payments. Out of the box, Hadoop believes whatever name the client gives. Anyone who can reach the cluster can type this:

```bash
export HADOOP_USER_NAME=hdfs      # "I am the administrator"
hdfs dfs -cat /data/hr/salaries.csv
```

With default settings, it works. File permissions exist, but they are checked against a name nobody has verified.

Two questions must be answered on every request:

1. **Authentication:** who are you, really? In Hadoop, **Kerberos** answers this.
2. **Authorization:** what may you do? **Apache Ranger** answers this, and writes down each decision.

You need both. A policy is worthless if names can be faked. A proven name is not enough if everyone may read everything.

## Kerberos: proving who you are

Think of a theme park. You show your ID once at the entrance and get a day pass. With the day pass you collect a ticket for each ride. The ride checks the ticket, never your ID.

- The entrance is the **KDC** (key distribution center). It knows every user's and every service's secret. In many companies it is Microsoft Active Directory.
- The day pass is the **TGT** (ticket-granting ticket).
- The ride ticket is a **service ticket**, valid for one service only.
- Every user and service has a name, a **principal**: `asha@CORP.EXAMPLE` for a person, `hive/hs2.corp.example@CORP.EXAMPLE` for a service on one host. The part after `@` is the **realm**, the area one KDC is responsible for.

```steps
{"title":"Asha opens a Hive session","steps":[{"title":"1. Get the day pass","text":"Her password does not travel over the network. The KDC and her computer prove to each other that they know the same secret.","code":"kinit asha@CORP.EXAMPLE\nklist        # shows the TGT and when it expires"},{"title":"2. Ask for a ride ticket","text":"Beeline sees the name of the Hive service in the connection string and asks the KDC for a ticket to exactly that service.","code":"beeline -u \"jdbc:hive2://hs2.corp.example:10000/finance;principal=hive/hs2.corp.example@CORP.EXAMPLE\""},{"title":"3. Show it","text":"HiveServer2 opens the ticket with its own key, stored in its **keytab** file. It does not need to call the KDC."},{"title":"4. Short name","text":"Hadoop turns `asha@CORP.EXAMPLE` into `asha`, using the rules in `hadoop.security.auth_to_local`. Ranger policies use this short name."},{"title":"5. Authorization starts","text":"Now the name is proven. Ranger can decide what `asha` may do."}]}
```

Note the `principal=` part of the address. It is the name of the **server**, not yours. Putting your own name there is a very common mistake.

### Keytabs: passwords for programs

A nightly job cannot type a password. It uses a **keytab**, a file with the secret keys of a principal. Whoever has the file **is** that user.

```bash
chmod 400 /etc/security/keytabs/etl.keytab
klist -kt /etc/security/keytabs/etl.keytab          # which principals are inside
kinit -kt /etc/security/keytabs/etl.keytab etl/etl02.corp.example@CORP.EXAMPLE
```

Tickets expire, often after some hours. A job that runs longer must renew. For Spark, give the keytab to the job and it handles this:

```bash
spark-submit --master yarn --deploy-mode cluster \
  --principal etl/etl02.corp.example@CORP.EXAMPLE \
  --keytab /etc/security/keytabs/etl.keytab daily_orders.py
```

Inside the cluster, thousands of tasks do not each call the KDC. They use **delegation tokens**, which a service gives out after the first proof. HDFS tokens can be renewed daily for up to 7 days by default. A streaming job without a keytab that dies after exactly one week has hit this limit.

### Reading Kerberos errors

| Message | Usual meaning | First check |
|---|---|---|
| `No valid credentials provided` | No ticket, or it expired | `klist` |
| `Clock skew too great` | Clocks differ by more than 5 minutes (the default) | Time sync on both machines |
| `Server not found in Kerberos database` | The host name you used is not the one in the principal | Full DNS name, alias, reverse DNS |
| `Preauthentication failed` | Wrong password, or an old keytab | Has the key been changed since the keytab was made? |

When the message is not enough, let Kerberos explain itself: `KRB5_TRACE=/dev/stderr kinit asha`. For Java tools, add `-Dsun.security.krb5.debug=true`.

## Ranger: deciding what you may do

Ranger has one central website where administrators write policies, and a small **plugin** inside each service that enforces them.

```flow
{"title":"One query, one decision","nodes":[{"id":"u","label":"Asha","col":0,"row":0,"detail":"Her identity was proven by Kerberos. Her groups, such as `finance_readers`, come from the company directory."},{"id":"hs","label":"HiveServer2 + plugin","col":1,"row":0,"detail":"The plugin runs inside the service. It decides from its local copy of the policies, so no network call is needed for each query."},{"id":"adm","label":"Ranger Admin","col":1,"row":1,"detail":"Policies are written here. Plugins ask for changes every 30 seconds by default. If Admin is down, plugins continue with the last copy."},{"id":"us","label":"Usersync","col":0,"row":1,"detail":"Copies users and groups from the directory. If a new employee is missing here, group policies do not match."},{"id":"nn","label":"HDFS + plugin","col":2,"row":0,"detail":"The NameNode has its own plugin and its own policies. Hive policies say nothing about reading the files directly."},{"id":"au","label":"Audit store","col":2,"row":1,"detail":"Who asked for what, when, allowed or denied, and by which policy. Your best tool for debugging."}],"edges":[["u","hs","SQL"],["adm","hs","policies"],["us","adm","groups"],["hs","nn","read files"],["hs","au","decision"],["nn","au","decision"]]}
```

A policy names a **resource** (database, table, column or path), **who** (users, groups, roles) and **which actions**. You can also create one through the REST API, which allows review in Git:

```json
{
  "service": "prod_hive",
  "name": "finance daily_totals",
  "isEnabled": true,
  "isAuditEnabled": true,
  "resources": {
    "database": {"values": ["finance"]},
    "table":    {"values": ["daily_totals"]},
    "column":   {"values": ["*"]}
  },
  "policyItems": [
    {"groups": ["finance_readers"],
     "accesses": [{"type": "select", "isAllowed": true}]},
    {"users": ["etl"],
     "accesses": [{"type": "select", "isAllowed": true},
                  {"type": "update", "isAllowed": true}]}
  ]
}
```

```bash
curl -u "$RANGER_USER:$RANGER_PASSWORD" -H 'Content-Type: application/json' \
  -X POST https://ranger.corp.example:6182/service/public/v2/api/policy -d @daily_totals.json
```

In Ranger's Hive service there is no "insert" action. Writing rows is covered by `update`.

### Which rule wins?

Ranger checks in this order:

1. Does a **deny** rule match, and no exception to it? Denied. Stop.
2. Does an **allow** rule match, and no exception to it? Allowed.
3. Nothing matches? It depends on the service. Hive denies. **HDFS falls back to its normal file permissions.**

Step 3 surprises people. A folder with no Ranger policy and mode `755` is readable by everyone.

So prefer few allow rules for groups. Use deny only for real exceptions, because one deny beats every allow.

### Rows and columns

In Hive, Ranger can also change what a query returns. A **row filter** adds a condition such as `region = 'EU'` for one group. A **mask** shows only the last four digits of a card number. Items in these policies are read from top to bottom and the first match counts, so put the special cases first.

## Close the side door

Asha is refused `SELECT` on `hr.salaries`. Can she still read `/data/hr/salaries/` with `hdfs dfs -cat`? If the files are open to all, yes. Spark jobs that read paths use the same door. Row filters and masks do not exist at file level at all.

The usual solution:

1. HiveServer2 runs queries as the service user `hive`, not as Asha (`hive.server2.enable.doAs = false`).
2. The files belong to `hive`. Others have no access, by file mode and by a Ranger HDFS policy.
3. People use Hive, or another engine with a Ranger plugin, for protected tables.

Always test both doors with a real user:

```bash
kinit test_no_access@CORP.EXAMPLE
beeline -u "$JDBC_URL" -e "SELECT * FROM hr.salaries LIMIT 1"     # must be denied
hdfs dfs -ls /data/hr/salaries                                    # must be denied
```

## In production

- **Encrypt too.** Kerberos proves identity; by itself it does not encrypt your data. Set `hadoop.rpc.protection` to `privacy`, turn on `dfs.encrypt.data.transfer`, and use TLS for HiveServer2 and web pages.
- **Rotate keytabs** and record who has which one. Never put them in Git or a shared folder. A new key makes old keytab files invalid, so plan the swap.
- **Run more than one KDC.** If the only one is down, no new tickets are issued, and the whole cluster slowly stops.
- **Watch the clock.** A host with broken time sync looks like a random security problem.
- **Give access to groups, not people.** When someone changes team, one directory change is enough.
- **Alert on audit gaps.** If no decisions arrive from a service for an hour, its plugin may be off.
- **Know the cloud version.** IAM roles replace keytabs, and Unity Catalog, Lake Formation or Dataplex replace Ranger. The two questions stay the same. A migration must map the groups and test the denied cases as well.

> **Interview:** "A user has a Ranger policy but gets access denied." Read the audit record first. It shows the user name Ranger saw, the resource, and which policy decided. Then check the group sync, a matching deny rule, and the 30 second refresh.

## Common mistakes

- **Connecting with an IP address or alias.** Symptom: "Server not found in Kerberos database". Fix: use the full host name that is in the service principal.
- **Protecting only Hive.** Symptom: denied in SQL, readable in HDFS. Fix: close the files and test both paths.
- **One shared keytab for all jobs.** Symptom: the audit shows `etl` for everything, and one leak opens everything. Fix: one principal for each application.
- **A policy for a user who is not synced.** Symptom: the policy looks right but never matches. Fix: check Usersync and the exact spelling, including upper and lower case.
- **Adding a deny to "be safe".** Symptom: an unrelated team loses access. Fix: remove the allow; use deny only with a clear reason.

## Practice

```exercise
{"task":"Design access for `hr.employee_pay`. HR analysts may read it, but not the `bank_account` column in clear. The job `hr_load` writes it. Nobody else gets in, by any path. List the policies and four tests.","hint":"Three kinds of policy: Hive access, Hive masking, HDFS path. Test allowed and denied cases.","solution":"Policies:\n1. Hive access policy on hr.employee_pay, all columns: group hr_analysts -> select; user hr_load -> select, update.\n2. Hive masking policy on hr.employee_pay.bank_account: group hr_analysts -> show last 4.\n3. HDFS policy on the table's folder: user hive -> read, write, execute; user hr_load only if it writes files directly. File mode 700, owner hive, so the fallback also denies.\nHiveServer2 runs with doAs = false.\n\nTests, each with its own kinit:\n1. HR analyst: SELECT works and bank_account is masked.\n2. HR analyst: hdfs dfs -ls on the folder is denied.\n3. Other user: SELECT is denied.\n4. hr_load: the insert works.\nThen find all four in the Ranger audit with the right user names.","lang":"text"}
```

```exercise
{"task":"A Spark streaming job on YARN has run well three times. Each time it failed after 7 days with an HDFS token error. Explain why, and fix it.","hint":"What do tasks use to prove who they are? How long can it be renewed?","solution":"The job got HDFS delegation tokens at the start. They can be renewed each day, but only up to a maximum of 7 days by default (dfs.namenode.delegation.token.max-lifetime). Then HDFS refuses them.\nFix: start the job with --principal and --keytab, so that Spark can log in again and get new tokens. Raising the limit only moves the failure to a later day.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"What does Kerberos do in a Hadoop cluster?","options":["It decides which tables a user may read","It proves the identity of users and services","It encrypts files on disk"],"answer":1,"why":"Kerberos is authentication. Permissions come from Ranger or file modes, and disk encryption is a separate feature."},{"q":"In the JDBC address, whose name goes after principal= ?","options":["The user who connects","The KDC administrator","The Hive service"],"answer":2,"why":"The client must know for which service to request a ticket. Your own identity comes from your ticket cache."},{"q":"Ranger Admin is down for an hour. What happens to queries?","options":["Plugins keep deciding with their last copy of the policies","All queries are denied","All queries are allowed"],"answer":0,"why":"Plugins hold a local copy. New policy changes do not arrive until Admin is back."},{"q":"No Ranger policy covers an HDFS folder with mode 755. Can any cluster user read it?","options":["No, Ranger denies everything without a policy","Yes, HDFS falls back to file permissions","Only members of the supergroup"],"answer":1,"why":"Hive denies when nothing matches, but HDFS uses its own permissions as a fallback. 755 lets everyone read."},{"q":"Kerberos login fails with 'Clock skew too great'. What do you do?","options":["Create a new keytab","Add the user to a group","Fix time synchronisation on the machines"],"answer":2,"why":"Tickets carry times. By default a difference above five minutes is refused, whatever the password is."},{"q":"A user is in a group with an allow rule and in another group with a deny rule for the same table. Result?","options":["Denied","Allowed, because the allow is more specific","It depends on which policy is newer"],"answer":0,"why":"Deny rules are checked first. Only an explicit exception to the deny changes that."}]
```

```cards
[{"q":"KDC","a":"The Kerberos server that knows all secrets and issues tickets. Often Active Directory."},{"q":"TGT","a":"The first ticket, from kinit. It is used to get tickets for single services."},{"q":"Principal","a":"A Kerberos name, such as hive/hs2.corp.example@CORP.EXAMPLE."},{"q":"Keytab","a":"A file with a principal's keys, so a program can log in. Protect it like a password."},{"q":"Delegation token","a":"A short proof used inside the cluster in place of Kerberos tickets. HDFS: up to 7 days by default."},{"q":"Ranger plugin","a":"Code inside a service that enforces policies from a local copy and sends audit records."},{"q":"Order of Ranger rules","a":"Deny first, then allow, then the service's own fallback."},{"q":"Why test HDFS as well as Hive?","a":"A Hive policy does not protect the files. Direct reads need their own rule."}]
```

## Sources

- [Hadoop in secure mode](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-common/SecureMode.html)
- [MIT Kerberos: krb5.conf settings and defaults](https://web.mit.edu/kerberos/krb5-latest/doc/admin/conf_files/krb5_conf.html)
- [MIT Kerberos: troubleshooting](https://web.mit.edu/kerberos/krb5-latest/doc/admin/troubleshoot.html)
- [Apache Ranger FAQ](https://ranger.apache.org/faq.html)
- [Ranger: deny conditions and order of evaluation](https://cwiki.apache.org/confluence/display/RANGER/Deny-conditions+and+excludes+in+Ranger+policies)
- [Ranger REST API](https://ranger.apache.org/apidocs/index.html)
