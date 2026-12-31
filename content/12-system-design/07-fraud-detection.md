---
title: Design: fraud detection
level: pro
minutes: 50
summary: Design a payment fraud system with a strict time budget, consistent features for training and scoring, and a feedback loop from confirmed cases.
---

## The problem

PayMitra approves card payments. A thief tests a stolen card with a 10 rupee payment, then makes nine large ones in six minutes. The current check is a nightly report, so the bank learns about it the next morning, when the money has gone.

The check has to happen **inside** the payment, before the customer sees "approved". That changes everything. The data platform becomes part of a live transaction. If it is slow, shops lose sales. If it is down, somebody must already have decided whether to approve or refuse.

## Requirements and questions to ask

- **How long may the check take?** 150 ms at the 99th percentile, measured by the payment service.
- **What are the possible answers?** Approve, ask for extra verification, or block.
- **What does each mistake cost?** Missing a fraud costs the amount. Blocking a good customer costs a sale and trust. The business must set this balance, not the engineer.
- **If the check is unavailable?** Approve payments under an agreed amount using simple rules, and ask for verification above it.
- **How do we learn the truth?** From customer complaints and chargebacks, days or **weeks** later.
- **Must decisions be explained?** Yes. Support staff, auditors and possibly the customer will ask why.

Out of scope: account takeover and money laundering. They need different signals and different legal processes.

## Estimation

- **Rate.** Average 600 payments a second, which is 51.84 million a day. Peak 2,000 a second.
- **Feature store.** A **feature** is an input for the decision, such as "payments with this card in the last hour". 50 million cards at 2 KB is 100 GB. It fits in the memory of a small cluster.
- **Reads.** Each check reads 5 keys (card, device, shop, IP range, customer): 10,000 reads a second at peak.
- **Human review.** Suppose 0.1% of payments are really fraud, or 51,840 a day. If we send 0.5% of payments to people, that is 259,200 cases a day. At 200 cases per person, we need 1,296 reviewers. That is impossible. With 50 reviewers the limit is about 0.02%, or 10,368 cases.

The last item is the important discovery. Human capacity, not CPU, sets the threshold. The rest must be handled automatically, for example with an extra verification step.

### The time budget

| Part | Budget |
| --- | --- |
| Network and request checks | 20 ms |
| Read 5 keys in parallel | 15 ms |
| Update and read very recent counters | 15 ms |
| Rules | 5 ms |
| Model score | 30 ms |
| Reserve for a retry and pauses | 65 ms |
| **Total** | **150 ms** |

Give the largest share to the reserve. If you plan to use all 150 ms, the 99th percentile will be missed on the first bad day.

## The architecture

```flow
{"title":"Fraud decision in 150 ms, and learning over weeks","nodes":[{"id":"pay","label":"Payment service","col":0,"row":0,"detail":"Calls the decision service with a `payment_id` and a 150 ms timeout. On a timeout it uses the agreed fallback rules. It never waits longer, because the shop's terminal is waiting too."},{"id":"dec","label":"Decision service","col":1,"row":0,"detail":"Stateless, in 3 zones. Reads features, runs rules, calls the model, returns approve, verify or block with **reason codes**. The same `payment_id` always gets the same stored answer, so a repeated call is safe."},{"id":"fs","label":"Online feature store","col":2,"row":0,"detail":"Key-value store, 100 GB, p99 read below 10 ms. Holds counts such as `tx_1h`, `amount_24h`, `new_device`. Every value has `computed_at`. If it is too old, the service uses safer rules."},{"id":"model","label":"Model + rules","col":2,"row":1,"detail":"Rules catch known patterns and can change within minutes. The model finds combinations that nobody wrote down. Both have versions. A new model first runs in **shadow**: it scores but does not decide."},{"id":"k","label":"Payment events","col":1,"row":1,"detail":"Every request and decision, with the exact feature values used. Keyed by card. This is the audit record and the best source for training data."},{"id":"st","label":"Stream features","col":3,"row":0,"detail":"Flink keeps sliding windows per card, device and shop. Updates the online store within 1-2 seconds. The very latest payments are also counted directly by the decision service, because a thief is faster than 2 seconds."},{"id":"off","label":"Offline feature history","col":3,"row":1,"detail":"The same features with timestamps in the lakehouse. Every value is kept, not only the latest, so training can ask what was known at the moment of a payment."},{"id":"case","label":"Case review + labels","col":4,"row":0,"detail":"About 10,000 cases a day for 50 people, sorted by expected loss. Their decisions and later chargebacks become labels. Labels arrive up to several weeks late."},{"id":"train","label":"Training and checks","col":4,"row":1,"detail":"Weekly. Joins labels with features as of payment time. Compares the new model with the live one at the same number of blocked good customers. A person approves the release."}],"edges":[["pay","dec","request, 150 ms"],["dec","fs","read 5 keys"],["dec","model","score"],["dec","k","decision + features"],["k","st","stream"],["st","fs","update"],["st","off","history"],["dec","case","uncertain cases"],["case","train","labels"],["off","train","as-of join"]]}
```

## The mistake that makes a model look perfect

For training you need the feature value **as it was at payment time**. If you join the latest value, the model sees the future. This is called *leakage*.

```python
import sqlite3
db = sqlite3.connect(":memory:")
db.executescript("""
CREATE TABLE payments (id INT, card TEXT, ts INT, is_fraud INT);
CREATE TABLE features (card TEXT, ts INT, tx_last_hour INT);
INSERT INTO payments VALUES (1,'c1',100,0),(2,'c1',205,1);
INSERT INTO features VALUES ('c1',90,1),('c1',200,9),('c1',300,14);
""")
print("latest value (leaks the future):")
for r in db.execute("""SELECT p.id, p.is_fraud, (SELECT tx_last_hour FROM features f
  WHERE f.card = p.card ORDER BY ts DESC LIMIT 1) FROM payments p"""): print(" ", r)
print("value known at payment time:")
for r in db.execute("""SELECT p.id, p.is_fraud, (SELECT tx_last_hour FROM features f
  WHERE f.card = p.card AND f.ts <= p.ts ORDER BY ts DESC LIMIT 1) FROM payments p"""): print(" ", r)
```

```output
latest value (leaks the future):
  (1, 0, 14)
  (2, 1, 14)
value known at payment time:
  (1, 0, 1)
  (2, 1, 9)
```

With the correct join, 1 against 9 separates the good payment from the bad one. With the latest value, both look the same, and in larger data the model learns patterns that will not exist in production. This is called a *point-in-time join*.

The second trap is *training-serving skew*: two teams write "payments in the last hour" twice, once in Flink and once in SQL, with small differences. Use one definition for both. Or log the values used at decision time and train on those.

## Main choices

| Choice | Alternative | Why |
| --- | --- | --- |
| Decide during the payment | Decide just after, then cancel | Card money may be gone. For bank transfers with a delay, checking afterwards is simpler and often enough |
| Rules and a model | Model only | Rules react within minutes and are easy to explain. A model alone needs labels that arrive weeks later |
| Counters in a key-value store | Query the warehouse | A warehouse answers in seconds. The budget is 15 ms |
| Fallback: approve small amounts | Block everything when down | An outage at noon should not stop all shops. The limit is a business decision |
| Shadow run, then 5% of traffic | Switch all at once | You see the effect on good customers before it reaches everyone |

## Failure cases

- **Feature store slow.** Reads have a 15 ms timeout. Decide without the missing features, use stricter rules, and record that the decision was degraded.
- **The stream job is 10 minutes behind.** Values exist but are old, so attacks are missed silently. Check `computed_at` in the decision service, not only the job's lag.
- **A new model blocks 3 times more customers.** Alert on the approve, verify and block rates every minute, per model version. Keep one-click return to the old version.
- **Fraudsters learn the rules.** Patterns change on purpose. Watch how much fraud each rule catches per week and retire dead ones.
- **Biased labels.** Blocked payments never show whether they were really fraud. Let a small random share of low-value borderline payments pass, with business approval, to keep learning.
- **A hot key.** One huge shop appears in 20% of payments. Cache its features for a second inside the service, or split the counter.

## The same design in each environment

| Part | AWS | Azure | Google Cloud | On-prem |
| --- | --- | --- | --- | --- |
| Decision service | EKS, ECS | AKS | GKE, Cloud Run | Kubernetes |
| Online store | DynamoDB or ElastiCache | Cosmos DB or Azure Managed Redis | Bigtable or Memorystore | Redis, Aerospike, Cassandra |
| Stream | MSK or Kinesis | Event Hubs | Pub/Sub | Kafka |
| Window counts | Managed Service for Apache Flink | Databricks, or Flink on AKS | Dataflow | Flink |
| Training | SageMaker AI | Azure Machine Learning | Google's managed ML platform | MLflow and Spark |
| Single-key limit | DynamoDB partition: 3,000 read and 1,000 write units a second | Cosmos DB: 10,000 RU/s per partition | Avoid hot row ranges | One Redis shard is one CPU core for commands |

The last row matters for the hot shop. Its counter would need 400 writes a second at peak, below the DynamoDB limit, but one ten times bigger would not fit. Also note: Amazon Fraud Detector stopped accepting new customers on 7 November 2025, so do not plan a new design on it.

Card data adds rules. Under PCI DSS, the card verification code must not be kept after authorisation, not even encrypted. Keep it out of events, logs and features. Use a token in place of the card number, so that the data platform handles as little card data as possible.

## In production

Measure what the business feels: fraud loss as a share of payment value, good customers blocked, and time to react to a new pattern. Model accuracy alone misleads: with 0.1% fraud, a model that approves everything is 99.9% accurate.

Store each decision with its inputs, versions and reason codes. When a customer disputes a blocked payment four months later, you can replay the exact case.

Practise the fallback every month by switching off the model for a few minutes at a quiet time. A fallback that nobody has used is only a hope.

## Common mistakes

- **Training with future values.** Symptom: excellent offline results, poor live ones. Fix: point-in-time joins, or train on logged features.
- **No agreed fallback.** Symptom: during an outage, engineers decide business policy at midnight. Fix: write and test it in advance.
- **Threshold without reviewer capacity.** Symptom: a queue of 100,000 unread cases. Fix: calculate the threshold from people and expected loss.
- **Average latency as the target.** Symptom: average 40 ms, yet payments time out. Fix: use the 99th percentile measured at the caller.
- **Two definitions of one feature.** Symptom: scores differ for the same payment. Fix: one shared definition and a daily comparison of online and offline values.

## Practice

```exercise
{"task":"Payments grow to 5,000 a second at peak and each check reads 8 keys. The store gives 25,000 reads a second per node, and you must survive the loss of one node at 70% maximum load. How many nodes do you need?","hint":"Find the total reads, the useful capacity of a node, then add one.","solution":"Reads: 5,000 x 8 = 40,000 a second\nUseful capacity per node: 25,000 x 0.7 = 17,500\nNodes: 40,000 / 17,500 = 2.29, so 3\nPlus one for a failure: 4 nodes.\nAlso check memory: copies double the 100 GB, so 4 nodes must hold about 200 GB in total. And check that no single key is hot, because adding nodes does not help a hot key.","lang":"text"}
```

```exercise
{"task":"Write SQL that computes, for each payment, the number of earlier payments with the same card in the previous 60 minutes. The current payment must not be counted. Table: payments(payment_id, card_token, paid_at).","hint":"A self join on card and a time range is the clearest version. Think about equal timestamps.","solution":"SELECT p.payment_id, COUNT(h.payment_id) AS tx_1h\nFROM payments p\nLEFT JOIN payments h\n  ON h.card_token = p.card_token\n AND h.paid_at >= p.paid_at - INTERVAL '60' MINUTE\n AND h.paid_at < p.paid_at\nGROUP BY p.payment_id;\n-- '<' leaves out the payment itself and any other payment with the same timestamp.\n-- The live counter must use the same rule, or training and serving will differ.","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"Which number limits how many payments can be sent to manual review?","options":["Feature store size","Number of reviewers and cases each can handle","Kafka partitions","Model accuracy"],"answer":1,"why":"50 people at 200 cases handle 10,000 a day. Infrastructure could handle far more, which is why this limit is easy to overlook."},{"q":"What is a point-in-time join?","options":["Joining on the current date","A join that runs in milliseconds","Joining the latest feature to each payment","Joining each payment with the feature value known at that moment"],"answer":3,"why":"It gives the model only what it could have known. Using the latest value is easier to write and leaks the future."},{"q":"The feature job is 10 minutes late, but reads are fast and there are no errors. What protects you?","options":["The decision service checks computed_at and changes to safer rules","A faster model","More partitions","A longer timeout"],"answer":0,"why":"Old values look normal. Only an age check at the point of use notices. Latency monitoring stays green in this failure."},{"q":"Fraud is 0.1% of payments. A model has 99.9% accuracy. What do you know?","options":["It is excellent","It is ready for production","Almost nothing, since approving everything gives the same figure","It blocks too many customers"],"answer":2,"why":"With rare events, accuracy hides failure. Look at fraud caught at a fixed number of good customers blocked."},{"q":"Why keep hand-written rules next to a model?","options":["They are more accurate","They can react to a new attack in minutes and are easy to explain","Models cannot run in 30 ms","The law forbids models"],"answer":1,"why":"Labels for a new attack arrive weeks later. A rule can be released the same hour. The model finds what rules do not cover, so both are useful."},{"q":"What does shadow mode mean?","options":["The model decides only at night","The model is hidden from auditors","The model scores real payments but its answer is not used","The old model is deleted"],"answer":2,"why":"You compare its answers with the live model on real traffic at no risk to customers."}]
```

```cards
[{"q":"What is a feature?","a":"An input for a decision, for example payments with this card in the last hour"},{"q":"What is leakage?","a":"Training with information that was not known at decision time"},{"q":"What is training-serving skew?","a":"The same feature is calculated differently for training and for live scoring"},{"q":"What is a fallback policy?","a":"The agreed decision when the check is slow or down"},{"q":"Why are fraud labels difficult?","a":"They arrive weeks late, and blocked payments never show the truth"},{"q":"What must never be stored after authorisation under PCI DSS?","a":"The card verification code, even encrypted"},{"q":"Which latency do you design for?","a":"The 99th percentile measured by the caller, not the average"},{"q":"Online and offline feature store: what is the difference?","a":"Online holds the latest value for fast reads; offline holds history with timestamps for training"}]
```

## Sources

- [PCI SSC FAQ 1280: storing card verification codes](https://www.pcisecuritystandards.org/faqs/1280/)
- [Amazon Fraud Detector availability change](https://docs.aws.amazon.com/frauddetector/latest/ug/frauddetector-availability-change.html)
- [DynamoDB partition key design](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html)
- [Azure Cosmos DB limits](https://learn.microsoft.com/en-us/azure/cosmos-db/concepts-limits)
- [Flink stateful stream processing](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/stateful-stream-processing/)
