---
title: Incidents and root cause analysis
level: intermediate
minutes: 35
summary: Lead a data incident from the first alert to the review, find causes instead of culprits, and write actions that really get done.
---

## The problem

On 12 March, ShopKart's revenue dashboard shows 38% less than normal. Three engineers start working at the same time. One restarts the job. One changes a table. One tells the finance chief "it will be fixed in ten minutes", which is a guess. After two hours nobody knows which change did what, and now the data is wrong in a second way.

The original fault was small. The uncoordinated reaction made it large. An **incident** is an unplanned problem that hurts users and needs a coordinated response. This lesson covers both halves: handling it, and learning from it.

## During the incident: restore first, explain later

There are two separate goals, and the order matters.

- **Mitigate**: stop the harm. Hide the wrong dashboard, go back to the last good table, turn off a bad release.
- **Resolve**: remove the cause and repair the data.

If your house is on fire, you do not begin by studying the wiring. For data, the best mitigation is often to show yesterday's correct numbers with a note. Wrong numbers are worse than old ones, because people act on them.

```steps
{"title":"The life of an incident","steps":[{"title":"Detect","text":"By a monitor, or by a user. If users find it first, that is itself a finding for the review."},{"title":"Declare","text":"Someone says 'this is an incident, severity 2' and opens one channel. Declaring too early costs little. Declaring too late costs hours."},{"title":"Assign roles","text":"**Incident lead** decides and keeps the overview. **Operator** makes changes. **Communicator** informs users. In a small team one person may hold two roles, but only one person changes production."},{"title":"Mitigate","text":"Stop the harm with the smallest reversible action. Write each action and its time in the channel."},{"title":"Investigate and repair","text":"Find the wrong range of data, fix the cause, rebuild that range and everything built from it."},{"title":"Verify","text":"Compare with an independent source. Users confirm. Then close the incident with a message."},{"title":"Review","text":"Within about a week, while memories are fresh. Written, without blame, with owners and dates for actions."}]}
```

### Messages that help

Say what is known, what is not, what users should do, and when you will write again:

> **Tip:** "Since 06:00 today the revenue dashboard shows too low values for 11 March. Older days are correct. Please do not use yesterday's number. We have found the affected table and are rebuilding it. Next update at 09:00."

Do not promise a finishing time that you do not know. Promise the time of the next message, and keep it.

## Measuring the incident

```python
from datetime import datetime as d
t = {k: d.fromisoformat("2026-03-12 " + v) for k, v in {
  "started":"02:10","detected":"06:40","mitigated":"07:55","resolved":"09:30"}.items()}
m = lambda a, b: int((t[b]-t[a]).total_seconds() // 60)
print("time to detect", m("started","detected"), "min"); print("time to mitigate", m("detected","mitigated"), "min")
print("time to resolve", m("detected","resolved"), "min"); print("total impact", m("started","resolved"), "min")
```

```output
time to detect 270 min
time to mitigate 75 min
time to resolve 170 min
total impact 440 min
```

61% of the impact time (270 of 440 minutes) passed before anyone knew. So the best improvement here is a check at 02:15, not faster typing. This is why you measure the parts separately. Averages over many incidents are called MTTD (mean time to detect) and MTTR (mean time to repair or restore). Because the R has several meanings, write down which one you use.

## Root cause analysis

A **root cause analysis (RCA)** asks why it could happen. The simplest method is to ask "why?" until you reach something that you can change.

1. Why was revenue 38% too low? The table had only orders from two of three shops.
2. Why? The file of the third shop arrived at 03:05, after the job had started at 02:10.
3. Why did the job start without it? It starts at a fixed time and does not check which files are there.
4. Why did nobody notice? The only check was "row count greater than zero".
5. Why was that the only check? There is no standard for checks on new pipelines, and the reviewer did not ask.

If you stop at the second why, the action is "ask the shop to send files earlier". That repairs one day. Stopping at three and four gives actions for all days.

"Five" is not a rule, and real incidents rarely have one single root. Look for **contributing factors**: things that together made it possible, made it worse, or hid it.

```flow
{"title":"Contributing factors of the 12 March incident","nodes":[{"id":"late","label":"Trigger: file 55 min late","col":0,"row":0,"detail":"The third shop's export was slow because of a sale. This will happen again. Files are late sometimes, and we do not control the source."},{"id":"fixed","label":"Job starts by the clock","col":1,"row":0,"detail":"Starts at 02:10 whatever has arrived. **Action:** wait for all three files, at most until 04:00, then alert. Prevents."},{"id":"weak","label":"Check: rows > 0","col":2,"row":0,"detail":"Two shops are more than zero rows, so the check passed. **Action:** require every active shop, and compare with the last 7 days. Detects."},{"id":"pub","label":"Published directly","col":3,"row":0,"detail":"The job writes into the live table. **Action:** write to staging, check, then switch. Limits the harm to 'late' and not 'wrong'."},{"id":"harm","label":"Managers saw -38%","col":4,"row":0,"detail":"Impact: 40 managers, 270 minutes unnoticed. One campaign was stopped by mistake. Write the effect in business words."},{"id":"slow","label":"No clear lead","col":3,"row":1,"detail":"Three people changed things in parallel, which added about 50 minutes. **Action:** the on-call engineer is the lead until another person takes over. Shortens."}],"edges":[["late","fixed","meets"],["fixed","weak","partial data"],["weak","pub","passes"],["pub","harm","visible at once"],["slow","harm","made longer"]]}
```

## Without blame

A **blameless** review assumes that people acted sensibly with what they knew at that moment. "Ravi forgot to check" explains nothing: next month someone else will forget. Ask instead "why was it possible to forget?" and "what did the screen show him?"

This is not politeness. If people are punished, they hide details, and you lose the information that you need. Blameless also does not mean without responsibility. Every action has one owner and a date.

## The review document

Keep it to two pages:

- **Summary** in three sentences that a manager understands
- **Impact**: who, how long, which numbers, which decisions
- **Timeline** with times and time zone, from facts such as logs and messages
- **Contributing factors**, and what went well
- **Actions**: each with owner, date and type

Sort the actions by strength. "Be more careful" is not an action.

| Strength | Type | Example |
| --- | --- | --- |
| Strongest | Make it impossible | Publishing is blocked when a shop is missing |
| Strong | Detect in minutes | Alert at 02:15 when only two files are there |
| Medium | Limit or repair faster | One command rebuilds one day |
| Weak | Tell people | Add a line to the wiki |

## In production

**Repairing data is more than fixing code.** Find everything that read the wrong data: tables, exports, models, emails already sent. Lineage helps, see [governance and lineage](#/13-operations-governance/06-governance-lineage). Rebuild in order, and tell the owners which period changed.

**Personal data changes the clock.** If an incident may include a leak of personal data, call the privacy and security teams at once. Under the GDPR, the controller must tell the authority without undue delay and, where feasible, within 72 hours of becoming aware, unless a risk to people is unlikely. Lawyers decide whether it applies. Your job is to raise it early and to keep the evidence. So do not delete logs or machines.

**Small incidents count.** Do a short review for near misses as well. They have the same causes, with a smaller bill.

**Follow up.** A review with open actions after three months teaches the team that reviews are theatre. Put actions in the normal backlog and report the overdue ones.

**In every cloud** you need the same evidence: who changed what (CloudTrail, Azure activity log, Cloud Audit Logs, or server logs on-prem), job logs, and Git history. Check today that these are kept long enough. An investigation three weeks later cannot use logs that were deleted after seven days.

## Common mistakes

- **Searching for the cause while users read wrong numbers.** Symptom: long harm, good theory. Fix: hide or roll back first.
- **Many people change production.** Symptom: nobody knows what helped. Fix: one operator, and each step written down.
- **"Human error" as root cause.** Symptom: the same incident with another name. Fix: ask what made the error easy and invisible.
- **Actions without owner or date.** Symptom: identical actions in the next review. Fix: one name, one date, tracked in the backlog.
- **Restarting before saving evidence.** Symptom: logs are gone and the cause stays unknown. Fix: save logs, the bad rows and the versions first.

## Practice

```exercise
{"task":"A release at 18:00 changed currency handling. At 09:00 the next day, a customer reports invoices 80 times too high. 1,200 invoices were sent. Name: the mitigation, two questions for investigation, and three actions of different strength.","hint":"Invoices were already sent, so rolling back code does not end the harm.","solution":"Mitigation: stop sending invoices now, return to the version before 18:00, and tell the 1,200 customers not to pay, with a new invoice to follow. Finance and support must know before customers call.\nInvestigate: Which invoices exactly (all currencies, or only one)? Why did tests and the first hours after the release show nothing?\nActions:\n1. Strongest: block an invoice whose amount differs more than 10 times from the customer's usual range, until a person approves it.\n2. Strong: compare total invoiced amount per hour with the same weekday; alert within 1 hour of a release.\n3. Medium: release to 1% of customers first.\nEach has an owner and a date. 'Test more carefully' is not on the list.","lang":"text"}
```

```exercise
{"task":"Continue the whys until you reach something you can change: The nightly job ran out of disk space.","hint":"Do not stop at 'add disk'. Why was it full, and why did nobody know earlier?","solution":"Why? Temporary files filled the disk.\nWhy were they there? Failed runs leave their files behind.\nWhy are they not removed? Cleanup is the last step, and it never runs after a failure.\nWhy did nobody notice before? There is no alert on free space, only on failure.\nActions: do the cleanup in a step that always runs (finally); delete temporary files older than 2 days automatically; alert at 75% full. Adding disk only delays the same incident.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"The dashboard shows wrong revenue. What is the best first action?","options":["Find the exact line of faulty code","Hide it or return to the last correct data, and tell the users","Write the review","Add a new check"],"answer":1,"why":"Stop the harm first. The cause is important, but every minute of wrong numbers can lead to wrong decisions."},{"q":"270 of 440 minutes passed before detection. Where is the biggest gain?","options":["Earlier detection","Faster repair","More people in the call","A longer review"],"answer":0,"why":"Most of the harm happened while nobody knew. Even an instant repair would leave those 270 minutes."},{"q":"Which statement fits a blameless review?","options":["Ravi should have checked the file","Nobody is responsible for actions","The team must be more careful","The job allowed publishing with a missing shop, so any engineer could have caused this"],"answer":3,"why":"It names a condition that can be changed. Blameless does not mean that actions have no owner."},{"q":"Which is the strongest action?","options":["An email reminder","A page in the wiki","Publishing is blocked automatically if a shop is missing","A second person looks at the numbers daily"],"answer":2,"why":"It works at 02:00 without anyone remembering. A person who checks daily will be ill or busy one day."},{"q":"Why should only one person change production during an incident?","options":["To save licences","So that the effect of each change is known","Because others may not have rights","To make it slower"],"answer":1,"why":"With parallel changes, nobody can say what helped or what caused the next problem."},{"q":"A lost laptop may contain customer data. When do you inform the privacy team?","options":["At once, even if you are unsure","After the root cause is known","Within a month","Only if customers complain"],"answer":0,"why":"Legal deadlines can be as short as 72 hours after becoming aware. The specialists decide whether it must be reported, and they need the time."}]
```

```cards
[{"q":"Mitigate and resolve: what is the difference?","a":"Mitigating stops the harm; resolving removes the cause and repairs the data"},{"q":"Three incident roles","a":"Lead, operator, communicator"},{"q":"What is MTTD?","a":"Mean time to detect: how long problems exist before you know"},{"q":"What are contributing factors?","a":"Conditions that together made an incident possible, worse or invisible"},{"q":"What does blameless mean?","a":"Look at the conditions that allowed the error, not at the person; actions still have owners"},{"q":"What should every message to users contain?","a":"What is known, what to do now, and the time of the next update"},{"q":"What must you do before restarting a failed system?","a":"Save logs, bad rows and versions as evidence"}]
```

## Sources

- [Google SRE book: postmortem culture](https://sre.google/sre-book/postmortem-culture/)
- [Google SRE workbook: incident response](https://sre.google/workbook/incident-response/)
- [NIST SP 800-61 Rev. 3: incident response recommendations](https://csrc.nist.gov/pubs/sp/800/61/r3/final)
- [GDPR Article 33: notification of a breach](https://gdpr-info.eu/art-33-gdpr/)
