---
title: Distributed systems in plain words
level: intermediate
minutes: 40
summary: Explain partitioning, replication, consistency and retries, and predict what happens when a machine fails.
---

## The problem

One machine counts yesterday's orders in ten minutes. The shop grows a hundredfold, and the same job would now need about sixteen hours. You can buy a bigger machine, but the biggest one has a limit, and when it breaks everything stops.

So you use twenty machines. New questions appear at once. Which machine holds which order? What if one dies halfway through? If two machines disagree about a customer's balance, who is right? If a request gets no answer, did it work?

A **distributed system** is a group of computers, connected by a network, that work together as one. Spark, Kafka, cloud storage and cloud warehouses are all distributed systems. They look different, but they answer these questions with the same few ideas.

## Two ways to grow

- **Scale up** (vertical): use a bigger machine. Simple, but it has a ceiling and a single point of failure.
- **Scale out** (horizontal): use more machines. It can go much further, but you take on the difficulties in this lesson.

Scale up first. Many datasets that people call "big" fit on one good machine. Distribute when size, speed or reliability really requires it.

## Partitioning: dividing the work

**Partitioning**, also called sharding, splits data so that each machine handles a part. There are two common rules:

- **By range**: January on machine 1, February on machine 2. Good for reading a period. But all of today's writes go to one machine.
- **By hash**: a **hash function** turns a key, such as a customer ID, into a number that looks random but is always the same for that key. The remainder after dividing by the number of partitions selects one. Keys spread out evenly, and all the orders of one customer stay together.

Try it: change the number of partitions and watch where the keys go.

```sim
{"name":"partitions"}
```

Even spreading of *keys* does not mean even spreading of *work*. This script shows two problems that you will meet for real:

```python
import hashlib
from collections import Counter

def partition(key, n):
    # A stable hash: Python's own hash() of text changes between runs
    return int(hashlib.md5(str(key).encode()).hexdigest(), 16) % n

customers = [f"cust-{i}" for i in range(10_000)]
print("even keys, 4 machines:", sorted(Counter(partition(c, 4) for c in customers).items()))

# One marketplace seller makes 60% of the orders
orders = ["seller-1"] * 6_000 + [f"seller-{i}" for i in range(2, 4_002)]
print("one hot key:          ", sorted(Counter(partition(s, 4) for s in orders).items()))

moved = sum(partition(c, 4) != partition(c, 5) for c in customers)
print(f"adding a 5th machine moves {moved / len(customers):.0%} of the keys")
```

```output
even keys, 4 machines: [(0, 2525), (1, 2496), (2, 2459), (3, 2520)]
one hot key:           [(0, 7010), (1, 987), (2, 1015), (3, 988)]
adding a 5th machine moves 80% of the keys
```

**Skew** is the second line. One very common key makes one machine do seven times the work of the others. The job finishes only when the slowest machine does, so three machines sit idle. [Skew, memory and tuning](#/05-spark-databricks/07-skew-and-tuning) shows the repairs.

**Repartitioning** is the third line. With this simple rule, adding one machine moves most of the data. Real systems reduce this by creating many more partitions than machines and moving whole partitions, or by using *consistent hashing*.

When a calculation needs related rows together, such as the total per customer, and they are spread over machines, the system must send rows across the network. This is a **shuffle**, and it is often the slowest part of a job.

## Replication: surviving failure

With enough machines, something is always broken. Suppose each machine has a 99.9% chance of getting through a given day. With 1,000 of them, the chance that at least one fails that day is about 63%. Failure is a normal condition to design for, not a surprise.

**Replication** keeps copies of each partition on different machines. A common arrangement is one **leader**, which accepts writes, and several **followers**, which copy it. If the leader dies, a follower takes over.

```steps
{"title":"A leader fails","steps":[{"title":"Normal work","text":"The leader accepts order 1001 and sends it to two followers.","code":"A (leader): 1001   B: 1001   C: 1001"},{"title":"When to say 'saved'?","text":"**Synchronous**: the leader waits for followers before confirming. Safer, but slower. **Asynchronous**: it confirms at once and copies afterwards. Faster, but recent writes can be lost."},{"title":"The leader crashes","text":"Followers stop hearing its regular signals, called **heartbeats**. They cannot tell whether it is dead or only slow. After a time limit, they act."},{"title":"A new leader is chosen","text":"More than half of the members must agree. The machine that lost contact cannot win a majority alone, so two leaders cannot both be accepted.","code":"B: vote B   C: vote B   -> B is leader, 2 of 3"},{"title":"The old leader returns","text":"It discovers there is a new leader, becomes a follower and catches up."}]}
```

Agreeing by majority is called **consensus**, and a majority is a **quorum**. Three members tolerate the loss of one, and five tolerate the loss of two. An even number adds cost but no safety: four members still tolerate only one loss.

## Consistency: what readers see

If a follower is slightly behind, a reader may see old data. There are two broad promises:

- **Strong consistency**: after a write succeeds, every read returns it.
- **Eventual consistency**: copies may differ for a while, but they become equal if the writes stop.

Suppose the network breaks between two halves of a system. This is a **network partition** (unrelated to the data partitions above). A half that cannot reach the other has two choices. It can refuse requests, which keeps the answers correct but makes it unavailable. Or it can answer from what it has, which may be out of date. The **CAP theorem** says that during such a break you cannot have both perfect consistency and full availability.

Choose according to the harm. A bank balance should prefer an error to a wrong figure. A "people also bought" list should prefer an old answer to none. Even without a break there is a trade: waiting for more copies is safer and slower.

## Did it work? Retries and duplicates

You send "charge 500" and hear nothing. Three things could have happened: the request was lost, the server crashed, or it charged the card and only the *reply* was lost. **From your side they look identical.**

If you do not retry, you may lose a payment. If you do, you may charge twice. The way out is to retry, and to make the action safe to repeat. That property is **idempotency**.

```python
class Ledger:
    def __init__(self):
        self.total, self.seen = 0, set()

    def add(self, amount):
        self.total += amount

    def add_once(self, payment_id, amount):
        if payment_id in self.seen:
            return
        self.seen.add(payment_id)
        self.total += amount

def send(action, lost_replies):
    """Call the server until a reply arrives. The first `lost_replies` replies vanish."""
    attempts = 0
    while True:
        attempts += 1
        action()                       # the server did the work...
        if attempts > lost_replies:    # ...but did we hear back?
            return attempts

plain, safe = Ledger(), Ledger()
print("attempts:", send(lambda: plain.add(500), lost_replies=2), "total:", plain.total)
print("attempts:", send(lambda: safe.add_once("pay-1001", 500), lost_replies=2), "total:", safe.total)
```

```output
attempts: 3 total: 1500
attempts: 3 total: 500
```

Both were called three times. The first ledger charged three times; the second remembered the payment ID. Systems describe their promise like this:

- **At most once**: never repeated, but may be lost.
- **At least once**: never lost, but may be repeated. This is a very common choice.
- **Exactly once**: the *effect* happens once. In practice this usually means at least once plus removing duplicates or using transactions, and only within stated limits.

More on this in [At least once, exactly once](#/06-streaming/04-delivery-guarantees).

## The ideas in tools you will use

```flow
{"title":"One set of ideas, many tools","nodes":[{"id":"p","label":"Partitioning","col":0,"row":0,"detail":"Split the data so that work can happen in parallel."},{"id":"r","label":"Replication","col":0,"row":1,"detail":"Keep copies so that a failure does not lose data."},{"id":"i","label":"Retry safely","col":0,"row":2,"detail":"Assume messages repeat, and make repeats harmless."},{"id":"k","label":"Kafka","col":1,"row":0,"detail":"Topics are split into **partitions**. Each has a leader and followers. With `acks=all`, the leader waits for all the replicas that are currently in sync."},{"id":"s","label":"Spark","col":1,"row":1,"detail":"Data is processed in **partitions** by many workers. If a worker dies, its lost pieces can be calculated again from the source."},{"id":"o","label":"Object storage","col":1,"row":2,"detail":"Each file is stored redundantly on several devices, and in most storage classes across several zones."},{"id":"j","label":"Your pipeline","col":2,"row":1,"detail":"You partition by date, rely on stored copies, and must make each step safe to run again. The last part is your job, not the tool's."}],"edges":[["p","k"],["r","k"],["p","s"],["r","o"],["i","j"],["k","j"],["s","j"],["o","j"]]}
```

## In production

- **Clocks disagree.** Two machines rarely show exactly the same time. Do not use timestamps from different machines to decide a precise order.
- **Slow is harder than dead.** A crashed machine is detected and replaced. One that is ten times slower holds up everyone. Watch the slowest tasks, not only the average.
- **Retries can make an outage worse.** If every client retries at once, the recovering server falls over again. Use increasing waits, add a random amount (**jitter**) and limit the attempts.
- **Adding machines has limits.** Any step that must run on one machine sets a floor. If one minute of a ten-minute job cannot be split, no number of machines will take it below one minute.
- **Test failure on purpose.** Stop a worker during a test run and check the result.

> **Interview:** When you are asked to design anything distributed, state your partition key, what happens if that key is skewed, how many copies you keep, and what happens when a step runs twice. These four answers cover most follow-up questions.

## Common mistakes

- **Choosing a partition key with few values.** Symptom: 20 machines, but only 3 are busy because the key is `country`. Fix: use a key with many, evenly used values.
- **Assuming a timeout means failure.** Symptom: duplicate rows after a retry. Fix: give each record an ID and make writes idempotent.
- **Reading from a follower straight after a write.** Symptom: a new order "disappears" for a second. Fix: read from the leader when you need your own latest write.
- **Distributing small data.** Symptom: a cluster takes two minutes for a job a laptop does in five seconds. Fix: use one machine until you outgrow it.
- **Relying on global order.** Symptom: "cancelled" is processed before "created". Fix: give both events the same key so they share a partition, where order can be kept.

## Practice

```exercise
{"task":"You process events for an online game with 5 million players. One tournament account produces 30% of all events. You partition by `player_id` over 10 machines. What goes wrong, and what are two ways to fix it?","hint":"How much work does the machine with the tournament account get, compared with the others?","solution":"The machine that holds the tournament account gets its 30%, plus about a tenth of the remaining 70%: roughly 37% of the work instead of 10%. The job waits for it.\n\nFix 1: split the hot key. Add a random suffix from 0 to 9 to that account (tournament-0 ... tournament-9), total each part, then add the ten partial results together.\nFix 2: handle that account in a separate job, and everybody else as normal.\n\nBoth add a step, so use them only when skew is measured. The first loses strict ordering for that account.","lang":"text"}
```

```exercise
{"task":"A daily job runs `INSERT INTO daily_sales SELECT ...` for one date. The scheduler lost contact after the insert and ran the job again. Sales are now doubled. Rewrite the job so a repeat is harmless.","hint":"Replace the day; do not add to it. Do both steps as one unit.","solution":"BEGIN;\nDELETE FROM daily_sales WHERE sale_date = '2026-03-01';\nINSERT INTO daily_sales (sale_date, total)\nSELECT order_date, SUM(amount)\nFROM orders\nWHERE order_date = '2026-03-01'\nGROUP BY order_date;\nCOMMIT;\n\n-- One run or five runs leave the same result.\n-- The transaction prevents readers from seeing an empty day.","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"What is skew?","options":["Machines having different clock times","One partition getting far more work than the others","Copies of the data being out of date"],"answer":1,"why":"A very common key overloads one partition and the whole job waits for it. Out-of-date copies are called replication lag."},{"q":"A cluster of five uses majority voting. How many failures can it survive?","options":["1","4","2","3"],"answer":2,"why":"Three of five must agree, so two can be lost. After three failures the remaining two are not a majority."},{"q":"Your request times out. What do you know?","options":["You do not know whether it was carried out","It definitely failed","It definitely succeeded"],"answer":0,"why":"The request or only the reply may have been lost. This is why repeats must be safe."},{"q":"What does CAP say about a network break between nodes?","options":["The data is always lost","Adding more machines avoids the problem","You must give up either full consistency or full availability"],"answer":2,"why":"A cut-off node can refuse to answer or can give a possibly old answer. More machines do not remove this choice."},{"q":"How do systems usually achieve an exactly-once effect?","options":["By using a perfect network","By delivering at least once and making repeats harmless","By never retrying"],"answer":1,"why":"No network is perfect, and never retrying risks losing data. Retrying plus removing duplicates gives a single effect."}]
```

```cards
[{"q":"Scale up versus scale out?","a":"Up: a bigger machine. Out: more machines."},{"q":"What is hash partitioning?","a":"Using a stable hash of a key to choose the partition, so equal keys always land together."},{"q":"Why replicate data?","a":"So that a machine can fail without losing data or stopping the service."},{"q":"What is a quorum?","a":"The minimum number of members that must agree, usually more than half."},{"q":"Strong versus eventual consistency?","a":"Strong: a read after a successful write returns it. Eventual: copies may differ for a while, then agree."},{"q":"What is a shuffle?","a":"Moving rows between machines so that related rows end up together."},{"q":"At least once delivery?","a":"Nothing is lost, but the same message may arrive more than once."},{"q":"What does idempotent mean for a pipeline?","a":"Running it again for the same input leaves the same result."},{"q":"What is jitter?","a":"A random addition to a retry delay, so clients do not all retry together."}]
```

## Sources

- [The Raft consensus algorithm](https://raft.github.io/)
- [Apache Kafka: Design, including replication](https://kafka.apache.org/41/design/design/)
- [AWS: Amazon S3 data consistency model](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html)
- [Google SRE Book: Addressing cascading failures](https://sre.google/sre-book/addressing-cascading-failures/)
