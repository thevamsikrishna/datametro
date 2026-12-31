---
title: Resume, portfolio and a study plan
level: beginner
minutes: 60
summary: Turn real work into honest resume lines, build a portfolio that people open, and follow a plan that fits beside a full-time job.
---

## The problem

You can write SQL, you have built a pipeline, and nobody answers your applications. Your page says "SQL, Python, Spark, Kafka, AWS, Azure, GCP", so it looks like a hundred others.

The opposite mistake is worse: "Built a platform for 10 TB a day", copied from an example. In the interview somebody asks how the files were partitioned, and it is over.

This lesson shows how to describe what you really did so that it is found and believed. The second half is a study plan for someone with a job, a family and about eight free hours a week.

## Honest lines that still sound strong

A good line has three parts: **what you built or changed, how, and what was true afterwards**. The last part can be a number *you measured*, or a fact somebody can check.

| Weak | Why | Honest and strong |
| --- | --- | --- |
| Responsible for ETL | A duty, not a result | Changed the daily order load from append to upsert, so a rerun no longer creates repeated orders |
| Expert in Spark | A claim | Built a three-layer PySpark pipeline on sample data and checked the revenue against a separate calculation |
| Improved performance by 80% | From where? | Cut a report query from 40 s to 6 s by filtering on the partition column (my measurement, development data) |
| Worked with AWS | Too wide | Loaded daily files to S3 and merged them into an Iceberg table with Athena; removed all resources after the demo |

These are patterns, not lines to copy. Use one only if *you* did it and *you* measured it. Three rules keep you safe:

1. **Never invent** an employer, a date, a tool or a number. Background checks and follow-up questions find it.
2. **Name the size honestly.** "Personal project, 10,000 test rows" is fine, and better than a vague "large scale".
3. **Say your part.** "The team moved 40 jobs; I moved six and wrote the comparison script."

No number? Use a fact: "documented", "with tests", "used by two colleagues every day". If you come from support, testing or reporting, that is relevant experience. Tickets, night shifts, SQL checks and talks with users are part of data work. Describe them in those words, and do not rename your old job title.

## The page itself

- One page for the first years, two if you have more to say. A plain layout with one column.
- Order: name and contact, two lines about you, skills, experience, projects, education. Without experience, put projects above it.
- Skills in groups: *use at work*, *used in projects*, *learning now*. It answers the interviewer's first question.
- Read the advert and use its words **where they are true**. If it says "Airflow" and you wrote "workflow tools", change it.
- Send a PDF unless they ask for something else. Copy its text into an editor: if the order is broken there, software may read it the same way.
- Photo, birth date and family status are not expected in many countries. Check local customs.

## A portfolio that people open

Two or three finished projects are better than ten forks. This track has five to choose from: [local ETL](#/14-projects-interview/01-project-local-etl), [warehouse](#/14-projects-interview/02-project-warehouse), [PySpark](#/14-projects-interview/03-project-pyspark), [streaming](#/14-projects-interview/04-project-streaming) and [cloud](#/14-projects-interview/05-project-cloud). Change them so that they are yours: other data, one more source, a new rule. If you follow a course, say so in the README.

```flow
{"title":"How a stranger reads your repository","nodes":[{"id":"pin","label":"Pinned on the profile","col":0,"row":0,"detail":"GitHub lets you pin repositories. Pin only what is finished. A name such as `orders-warehouse-sqlite` says more than `project2`."},{"id":"top","label":"First ten README lines","col":1,"row":0,"detail":"What problem it solves, one diagram or table, and the result. Many readers stop here, so the best part belongs here."},{"id":"run","label":"How to run it","col":2,"row":0,"detail":"Commands that work on a clean computer, with the expected output. Test them in a new folder. Never commit passwords, keys or customer data; a deleted secret is still in the Git history."},{"id":"why","label":"Decisions and limits","col":3,"row":0,"detail":"Why this key, what happens on a rerun, what is missing. This section is where good interview questions come from."},{"id":"talk","label":"The interview","col":4,"row":0,"detail":"They open the code and point at a line. If you can explain each one, the project has done its work."}],"edges":[["pin","top","is it relevant?"],["top","run","does it work?"],["run","why","do they think?"],["why","talk","let us ask"]]}
```

## A study plan for eight hours a week

The plan assumes five evenings of about one hour and three hours at the weekend. The lessons of this path add up to roughly 90 hours of reading and guided work. The plan gives about twice that, because you learn from the exercises and from your own errors.

| Weeks | Tracks | You can show at the end |
| --- | --- | --- |
| 1 to 2 | [Foundations](#/01-foundations) | A Git repository, comfort in the shell |
| 3 to 5 | [SQL](#/02-sql) | Joins and window functions without looking them up |
| 6 to 8 | [Python for data](#/03-python) | Project: local ETL with tests |
| 9 to 11 | [Modeling and warehousing](#/04-modeling-warehousing) | Project: star-schema warehouse. **First resume; start to apply for junior and support roles** |
| 12 | Pause and repeat | Gaps closed; Review page empty |
| 13 to 16 | [Spark and Databricks](#/05-spark-databricks) | Project: PySpark medallion |
| 17 to 18 | [Orchestration, quality and CI/CD](#/07-orchestration-quality) | A project with a schedule and checks |
| 19 to 21 | **One** cloud: [AWS](#/08-aws), [Azure](#/09-azure) or [Google Cloud](#/10-gcp) | Project: cloud pipeline, cleaned up |
| 22 to 23 | [Streaming](#/06-streaming) | Project: stream with a crash test |
| 24 | [Production support](#/13-operations-governance) | A runbook for one of your projects |
| 25 to 26 | [System design](#/12-system-design) and the interview lessons here | Five practice interviews spoken aloud |

- **Lose a week, move the plan.** Do not try to catch up by sleeping less. With four hours a week it takes about a year, and that is fine.
- **Choose the cloud from adverts.** Read 30 adverts for your city, count, and take the winner.
- **Every week:** one evening of review cards, one SQL question against the clock, one thing explained aloud.
- **Shorten it if you already know something.** Do the quiz first. If you pass, skip the lesson.
- **Later:** the other clouds and [On-premises](#/11-on-prem), when a job asks for them.

**Certificates** can help with some employers, and they do not replace projects. Look at the official page for the expected experience. AWS describes the ideal candidate for its Data Engineer Associate exam as having two to three years in data engineering or architecture, and Google recommends three years or more in the industry for its Professional Data Engineer. You may take the exams earlier; just do not make them step one. Microsoft has retired the Azure Data Engineer Associate; its data engineering certificate for Fabric uses exam DP-700. Old study plans still name the retired one.

## Twelve questions about you

| Question | A good answer contains | Trap |
| --- | --- | --- |
| 1. Tell me about yourself | Now, relevant past, why this job; 90 seconds | Your life in order |
| 2. Explain your best project | Problem, design, one hard decision, result | A list of tools |
| 3. What did *you* do in it? | "I" for your part, "we" for the rest | Only "we" |
| 4. What would you change now? | A real weakness and the fix | "Nothing" |
| 5. Tell me about a mistake | What happened, how you repaired it, what changed | A hidden boast |
| 6. Why do you leave your job? | What you want to do next | Complaints |
| 7. You have no Spark experience at work | "Correct. I built this, and here is what I do not know yet" | Pretending |
| 8. Explain a join to a manager | An everyday picture, no jargon | Talking faster |
| 9. A disagreement with a colleague | Their view, the data, the decision | Being right |
| 10. Are night shifts or on-call fine for you? | Your honest limits, and a question about how it works here | "Always" |
| 11. Which salary do you expect? | A range from local research, for this role | Your private costs |
| 12. Do you have questions for us? | Three prepared: a typical week, last incident, first 90 days | "No" |

**They listen for** the same thing in all twelve: do you know where your knowledge ends? The usual follow-up is "can you give me an example?", so prepare five short stories from real life: a success, a mistake, a conflict, a deadline, something you learned fast.

## In production

A resume needs maintenance like a pipeline. Once a month write down what you did and which number or fact shows it, without confidential data. Keep a list of applications with date, version of the resume and result. If 30 applications bring no call, change the resume or the kind of role. If calls come but no offers, practise interviews. Change one thing at a time, and you will see what works.

Read the contract with your present employer before you publish anything. Work code and work data do not belong in a portfolio.

## Common mistakes

- **Inflated numbers.** Symptom: you hope that nobody asks. Fix: remove what you cannot explain for five minutes.
- **Twenty tools in one line.** Symptom: questions about the one you touched once. Fix: groups by real use.
- **Three clouds at the same time.** Symptom: after months you can build nothing in any of them. Fix: one, with one project.
- **Waiting until you are ready.** Symptom: a year of courses and no application. Fix: apply from week 11. Interviews show you what to learn.
- **Only watching videos.** Symptom: everything is clear until the editor is empty. Fix: half of the time, close the lesson and build.

## Practice

```exercise
{"task":"Write three resume lines for a project of this track that you have finished. Then mark in each line which fact an interviewer could check.","hint":"What you built, how, what was true afterwards. If there is no number, use a test or a behaviour.","solution":"Example for the local ETL project (use it only if you built it):\nOrder pipeline in Python and SQLite (personal project, sample data), link to the repository\n- Built a loader for daily CSV files that keeps rejected rows with line number and reason. [check: table rejects]\n- Made reruns safe with an upsert that compares update times; loading the same file twice changes no row. [check: test_rerun_changes_nothing]\n- Wrote three unit tests and a README with the expected output, so that a new user can run it. [check: follow the README]\nNot included: a claim about company data, volume or money saved, because there was none.","lang":"text"}
```

```exercise
{"task":"Make your own plan for the next four weeks: hours that you really have, one goal per week that somebody else could check, and what you give up for it.","hint":"Look at last week's calendar and count the free hours. Plan with two thirds of them.","solution":"Example: free last week: 9 hours, so I plan 6. (Tue, Thu 1 h; Sat 3 h; Sun 1 h.) I give up one series evening.\nWeek 1: SQL lessons 1 to 3. Goal: their exercises solved without opening the solution.\nWeek 2: SQL lessons 4 and 5. Goal: top 2 per group written from memory in 10 minutes.\nWeek 3: local ETL project, steps 1 to 3. Goal: a second run changes nothing.\nWeek 4: tests and README. Goal: a friend runs it on their computer without asking me anything.\nIf a week fails: move everything by one week and keep the order.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"You built a pipeline with 10,000 test rows. Which line is right?","options":["Built a big data platform for millions of orders","Built an order pipeline as a personal project (10,000 sample rows) with tests for reruns","Experienced with production ETL"],"answer":1,"why":"It is true, exact and shows good habits. The other two will not survive the first question."},{"q":"You work full time and have four hours a week. What is the best change to the plan?","options":["Keep the order and take about twice as long","Skip SQL and start with Spark","Study all clouds at a lower depth"],"answer":0,"why":"The order builds on itself. Spark is hard to learn without SQL, and one cloud in depth transfers to the others."},{"q":"An advert asks for Kafka. You have only done the project in this track. What do you write?","options":["Nothing","Kafka expert","Kafka under \"used in projects\", with a link"],"answer":2,"why":"It is honest and is still found by a search. Leaving it out hides real work."},{"q":"30 applications, no reply. What do you change first?","options":["Learn three more tools","The resume or the kind of role you apply for","Your interview answers"],"answer":1,"why":"Nobody has met you yet, so the interview cannot be the problem. Change the page or the target, then measure again."},{"q":"You committed a cloud key by mistake and deleted it in the next commit. What now?","options":["Fine, it is gone","Make the repository private","Revoke the key at once, because it is still in the history"],"answer":2,"why":"The old commit still contains it, and somebody may already have copied it. Only revoking makes it harmless."}]
```

```cards
[{"q":"Three parts of a resume line","a":"What you built or changed, how, and what was true afterwards."},{"q":"Which numbers may you use?","a":"Only those you measured or can explain, with the setting."},{"q":"Skill groups","a":"Use at work, used in projects, learning now."},{"q":"First ten lines of a README","a":"The problem, a picture or table, the result."},{"q":"How do you choose the cloud?","a":"Count what local job adverts ask for, and take one."},{"q":"When should you start to apply?","a":"After SQL, Python and two projects, not after everything."},{"q":"Five stories to prepare","a":"A success, a mistake, a conflict, a deadline, something you learned fast."}]
```

## Sources

- [GitHub Docs: about READMEs](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/about-readmes)
- [GitHub Docs: using your profile to enhance your resume](https://docs.github.com/en/account-and-profile/tutorials/using-your-github-profile-to-enhance-your-resume)
- [AWS Certified Data Engineer - Associate](https://aws.amazon.com/certification/certified-data-engineer-associate/)
- [Google Cloud Professional Data Engineer](https://cloud.google.com/learn/certification/data-engineer)
- [Microsoft Fabric Data Engineer Associate](https://learn.microsoft.com/en-us/credentials/certifications/fabric-data-engineer-associate/)
- [Microsoft: Azure Data Engineer Associate, retired](https://learn.microsoft.com/en-us/credentials/certifications/azure-data-engineer/)
