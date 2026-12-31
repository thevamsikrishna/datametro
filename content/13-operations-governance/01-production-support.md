---
title: Production support: L1, L2, L3
level: beginner
minutes: 30
summary: Explain what L1, L2 and L3 do, handle a failed job in the right order, and write a ticket, runbook and handover that others can use.
---

## The problem

It is 05:20. A job called `daily_sales` has failed, and the sales report is due at 07:00. Priya is alone on shift. Should she restart it? Call someone? Whom? Last week a colleague restarted a similar job, and every order was counted twice.

**Production** is the system that real users depend on. **Production support** is the work of keeping it healthy: noticing problems, restoring service, telling people, and making sure that the same problem does not return. Many data engineers begin their careers here. It is a good school, because you see how systems really fail.

## The three levels

Support is divided into levels so that simple problems are solved fast and difficult ones reach the right person.

| | L1 | L2 | L3 |
| --- | --- | --- | --- |
| Main question | What is broken, and is there a known fix? | Why did it break? | How do we make sure it cannot happen again? |
| Typical work | Watch alerts, open tickets, follow runbooks, inform users | Read logs, query data, repair and rerun, find the cause | Change code or design, fix platform bugs |
| Changes code? | No | Small, approved fixes | Yes, through review and release |
| Example | Reruns a job that the runbook marks as safe | Finds that a file arrived with a new column | Makes the loader handle new columns |

Companies differ. In a small team, one person does all three jobs. Some have an L4, which means the vendor, such as the cloud provider. The idea matters more than the number: **each step up costs more time and money, so pass on facts and not only the problem.**

*Escalation* means passing a problem to someone with more knowledge or authority. It is not a failure. Escalating late is.

```flow
{"title":"The path of a failed job","nodes":[{"id":"al","label":"Alert","col":0,"row":0,"detail":"Sent by the scheduler or a monitor: `daily_sales failed at 05:18, task load_orders, attempt 3 of 3`. A good alert names the job, the effect and a link to the runbook."},{"id":"l1","label":"L1: check and restore","col":1,"row":0,"detail":"Confirms that it is real, opens a ticket, sets the priority, looks in the runbook. If a safe known fix exists, applies it. Time limit: 15 minutes, then passes it on."},{"id":"l2","label":"L2: investigate","col":2,"row":0,"detail":"Reads the first error in the log, compares with the last good run, checks source data and recent changes. Repairs, reruns, and verifies the data, not only the job status."},{"id":"l3","label":"L3: fix for good","col":3,"row":0,"detail":"The developers. Change the code, add a test and release it. Also called at night when L2 cannot restore an important service."},{"id":"ven","label":"Vendor","col":4,"row":0,"detail":"Cloud or software supplier. Needs exact times with time zone, request ids, region and proof. Open this case early, because answers take time."},{"id":"user","label":"Business users","col":1,"row":1,"detail":"Told early: what is affected, what they can still use, when the next update comes. They forgive a late report more easily than a surprise."},{"id":"kb","label":"Runbook","col":2,"row":1,"detail":"The list of known problems and safe steps. Updated after each new problem, so the next person at 05:20 needs 5 minutes and not 60."}],"edges":[["al","l1","notifies"],["l1","l2","after 15 min"],["l2","l3","needs code change"],["l3","ven","platform fault"],["l1","user","first message"],["l2","kb","adds what was learned"]]}
```

## How urgent is it?

Priority comes from two questions. How bad is the **impact**, and how soon does it hurt (**urgency**)? This is a typical table. Your company will have its own.

| Priority | Meaning | Data example | First answer |
| --- | --- | --- | --- |
| P1 | Critical service down, no workaround | Payments cannot be reconciled; a legal report is due today | 15 minutes, day or night |
| P2 | Important function affected | Sales report late, yesterday's still visible | 30 to 60 minutes |
| P3 | Limited effect or a workaround exists | One region missing from an internal report | Same working day |
| P4 | Small request | Rename a column title | Planned |

An **SLA** is the promise about these times. If you will miss it, say so **before** the deadline.

## Worked example: 05:20

```steps
{"title":"What Priya does","steps":[{"title":"1. Confirm","text":"Open the scheduler. The job failed after 3 attempts. One failure or many? Only this one, so the platform itself is healthy."},{"title":"2. Judge the effect","text":"The report is due at 07:00. Yesterday's data is still visible. This is P2. She opens a ticket and writes the time."},{"title":"3. Read the first error","text":"She looks for the **first** error, not the last line. Later messages are often only results of the first.","code":"05:17:41 INFO  reading s3://my-company-raw/orders/dt=2026-03-12/\n05:17:44 ERROR column 'amount': cannot cast '1,299.00' to DECIMAL(12,2)\n05:17:44 ERROR stage 3 failed\n05:18:02 ERROR job aborted"},{"title":"4. Ask what changed","text":"Yesterday's run was fine. No release last night. So the data changed: someone at the source now sends amounts with a comma."},{"title":"5. Is a rerun safe and useful?","text":"The same file will give the same error, so a rerun is useless. The runbook has no entry. After 12 minutes she calls L2 with the facts."},{"title":"6. Inform users","text":"She sends: 'The sales report for 12 March will be late. Yesterday's figures are still correct and visible. Next update at 06:15.'"},{"title":"7. Repair and verify","text":"L2 loads the file with a corrected rule, approved by the on-call lead. Then checks row count and total against the source. At 06:40 the report is ready."},{"title":"8. Close properly","text":"The ticket holds cause, fix and proof. A follow-up task for L3: handle this format and alert on rejected rows."}]}
```

## Before you press rerun

Restarting is the most common action, and the most dangerous one. Ask three questions:

1. **Is it safe to run twice?** If the job adds rows (`INSERT`), a second run can double the data. If it replaces a day or uses MERGE on a key, it is safe. Such a job is called *idempotent*. See [idempotency and recovery](#/07-orchestration-quality/07-idempotency-recovery).
2. **Did the reason go away?** A network timeout may. A bad file will not.
3. **What waits for it?** Downstream jobs may have read half-finished data and must run again as well.

## What a good ticket and handover contain

A useful ticket lets a stranger continue without calling you:

- **What:** job name, environment, run id, exact error, start time with time zone
- **Effect:** which report or customer, and by when
- **Tried:** every action, in order, with results
- **Now:** current state, next step, owner, time of the next update

"Job failed, please check" makes the next person start from zero.

A **shift handover** has three lists: open problems, things to watch, and changes planned tonight. Say it and write it. Most forgotten problems are lost at the change of shift.

## The tools in each environment

| Need | AWS | Azure | Google Cloud | On-prem |
| --- | --- | --- | --- | --- |
| Logs | CloudWatch Logs | Azure Monitor, Log Analytics | Cloud Logging | Log files, Elastic stack |
| Job status | Glue, Step Functions or MWAA console | Data Factory monitor | Managed Service for Apache Airflow console | Airflow, Autosys, Control-M |
| Who changed what | CloudTrail | Activity log | Cloud Audit Logs | Git, server audit logs |
| Tickets | ServiceNow or Jira in every environment | same | same | same |

## In production

Not every company has people awake at night. Many use an **on-call** rotation: one engineer per week carries the phone. It is only sustainable if alerts are few and real. If a team is woken for things that could wait until morning, change the alert.

Your permissions should be limited. L1 can normally restart and read, but not change tables. For emergencies there is *break-glass* access: strong rights for a short time, recorded, and reviewed afterwards. Do not use a colleague's account, not even at 05:20.

Follow the change process also under pressure. A quick manual `UPDATE` in production should have a second pair of eyes, a copy of the old rows and a note in the ticket. Many of the largest incidents began as a small repair.

Good teams measure how often the same problem returns. If a runbook step was used ten times this month, the right next step is a code fix, not better typing.

## Common mistakes

- **Rerunning without thinking.** Symptom: doubled rows. Fix: check whether the job is idempotent and whether the reason has gone.
- **Reading only the last log line.** Symptom: hours spent on "job aborted". Fix: find the first error.
- **Escalating too late.** Symptom: L3 is called at 06:50 for a 07:00 deadline. Fix: a fixed time limit, for example 15 minutes for L1.
- **Silence to the users.** Symptom: managers discover the problem in a meeting. Fix: a first message early, even with "we do not know the cause yet".
- **Closing when the job is green.** Symptom: the ticket opens again because rows are missing. Fix: check the data before closing.

## Practice

```exercise
{"task":"At 02:10, job load_customers fails: 'Connection timed out to crm-db.internal:5432'. The runbook says: job uses MERGE on customer_id, two reruns allowed. The dashboard is due at 08:00. Write what you do in order, and the note you leave in the ticket.","hint":"Is the rerun safe? Is the reason gone? How will you know?","solution":"1. Check whether other jobs that use crm-db also failed. If all did, the database or network has a problem: do not keep rerunning, call the database team.\n2. If only this job failed, test the connection, then rerun. It is safe because of MERGE.\n3. Verify: row count close to yesterday, newest updated_at is from tonight.\n4. If the second rerun fails, escalate to L2 at about 02:30, long before 08:00.\n\nTicket note: 02:10 UTC load_customers (prod, run id 8841) failed: connection timeout to crm-db:5432. Other crm-db jobs OK. Connection test OK at 02:16. Rerun 02:17, success 02:24. 182,340 rows, yesterday 182,102. Dashboard not affected. To watch: second timeout this week, see ticket 1203. Suggest L2 checks the database's maintenance window.","lang":"text"}
```

```exercise
{"task":"Rewrite this ticket so that L2 can start at once: 'Hi team, sales job not working since morning, users complaining, pls fix urgent.'","hint":"What, effect, tried, now. Invent realistic details.","solution":"Title: P2 daily_sales failed 05:18 IST, sales report for 12 March late\nWhat: prod, DAG daily_sales, task load_orders, run id 5521, 3 attempts. First error 05:17:44: cannot cast '1,299.00' to DECIMAL(12,2).\nEffect: 40 sales managers; due 07:00 IST. Yesterday's data is still visible and correct.\nTried: compared with yesterday's file: amounts had no comma. Did not rerun, because the input is the same.\nNow: waiting for L2. Users informed 05:35. Next update 06:15. Owner: Priya.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Which question belongs mainly to L2?","options":["Is there a runbook step for this?","Why did it break?","How should we redesign the loader?","Who wants a new report?"],"answer":1,"why":"L2 investigates and repairs. L1 applies known steps, and L3 changes code or design so that the problem cannot return."},{"q":"A job failed because one input file is corrupt. What does an immediate rerun do?","options":["Fixes it, usually","Repairs the file","Fails again, because the input is the same","Deletes the file"],"answer":2,"why":"Reruns help with temporary problems such as timeouts. The same bad input gives the same error."},{"q":"Which line of the log should you look for first?","options":["The first error","The last line","The longest line","The line with the job name"],"answer":0,"why":"Later errors are often consequences. 'Job aborted' at the end only tells you that something failed earlier."},{"q":"The report will be 40 minutes late. When do you tell the users?","options":["After it is fixed","When they ask","At the end of the shift","Before the deadline, with the time of the next update"],"answer":3,"why":"An early message lets them plan. Waiting until it is fixed feels safer, but they will discover it themselves."},{"q":"Why is a rerun of an INSERT-only job risky?","options":["It is slower","It can add the same rows again","It needs admin rights","It deletes logs"],"answer":1,"why":"The first attempt may have written part of the data. MERGE or replacing one day avoids this problem."},{"q":"Your job is green again after a fix. When do you close the ticket?","options":["At once","After users stop calling","After checking counts and totals and writing down cause and fix","At the next release"],"answer":2,"why":"Green only means that the program ended. The data can still be incomplete, and the notes help the next person."}]
```

```cards
[{"q":"L1, L2, L3 in one line each","a":"L1 restores with known steps, L2 finds the cause and repairs, L3 changes code so it does not return"},{"q":"What is escalation?","a":"Passing a problem to someone with more knowledge or authority, with the facts"},{"q":"What sets the priority?","a":"Impact and urgency"},{"q":"What is a runbook?","a":"Step-by-step instructions for known problems and routine operations"},{"q":"Three questions before a rerun","a":"Is it safe to run twice? Has the reason gone? What depends on it?"},{"q":"What is break-glass access?","a":"Strong rights for an emergency, for a short time, recorded and reviewed"},{"q":"Four parts of a good ticket","a":"What, effect, what was tried, and the state now"}]
```

## Sources

- [Google SRE book: being on-call](https://sre.google/sre-book/being-on-call/)
- [Google SRE workbook: incident response](https://sre.google/workbook/incident-response/)
- [Managed Service for Apache Airflow overview](https://docs.cloud.google.com/composer/docs/concepts/overview)
