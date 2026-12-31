---
title: Pub/Sub
level: intermediate
minutes: 40
summary: Move events between systems with Pub/Sub, and handle duplicates, bad messages, order and replay correctly.
---

## The problem

When a customer pays, the checkout service calls the warehouse, the email service and the analytics service, one after the other. On Friday the email service is slow. Now every checkout is slow. On Saturday analytics is down, and its events are simply lost.

The checkout should say "order 1042 was paid" **once**, and carry on. Each other team should read that news when it is ready. This needs a middleman that keeps the message safe until everybody has handled it. On Google Cloud that is **Pub/Sub**.

## Topics and subscriptions

- A **publisher** sends a message to a **topic**.
- A **subscription** belongs to a topic. It is one team's own to-do list. Each subscription gets every message.
- A **subscriber** is the program that reads from a subscription.
- An **ack** (acknowledgement) says "I am done with this message". A **nack** says "I failed, send it again".

If three teams need the event, create three subscriptions. If one team needs more speed, start more copies of its program on the **same** subscription, and they share the work.

```flow
{"title":"One event, three readers","nodes":[
{"id":"pub","label":"Checkout","col":0,"row":1,"detail":"Publishes one message per order event. It waits for the message ID, which proves that Pub/Sub stored the message."},
{"id":"top","label":"Topic: orders","col":1,"row":1,"detail":"Stores messages in several zones and copies each one to all subscriptions. Can check messages against a **schema** (Avro or Protocol Buffers)."},
{"id":"wh","label":"Sub: warehouse","col":2,"row":0,"detail":"A **pull** subscription. The warehouse program asks for messages at its own speed."},
{"id":"bqs","label":"Sub: analytics","col":2,"row":1,"detail":"A **BigQuery** subscription. Pub/Sub writes the messages to a table. There is no program to run."},
{"id":"mail","label":"Sub: email","col":2,"row":2,"detail":"A **push** subscription. Pub/Sub calls an HTTPS address, such as a Cloud Run service."},
{"id":"bq","label":"BigQuery table","col":3,"row":1,"detail":"Delivery is at least once, so the same event can appear twice. Remove duplicates by event_id in SQL."},
{"id":"dlq","label":"Dead-letter topic","col":3,"row":2,"detail":"Messages that failed again and again end up here. It needs its own subscription, or the messages are lost."}
],"edges":[["pub","top","publish"],["top","wh"],["top","bqs"],["top","mail"],["bqs","bq"],["mail","dlq","after 5 failures"]]}
```

## What Pub/Sub promises, and what it does not

**At least once.** By default a message arrives one or more times. A copy comes when your program is slower than the **ack deadline** (10 seconds by default, up to 600), or when an ack is lost on the way. Client libraries extend the deadline while your code works, but duplicates still happen. Your code must be **idempotent**: doing it twice has the same effect as once.

**No order, unless you ask.** Turn on message ordering for the subscription and publish with an **ordering key**, such as the order ID. Messages with the same key, published in the same region, then arrive in order. One key can carry about 1 MB per second, so never use one key for everything.

**Exactly-once delivery** is an option for pull subscriptions within one region. Even so, the publisher may send the same event twice as two messages, and Pub/Sub cannot know that. Keep your own event ID. See [Delivery guarantees](#/06-streaming/04-delivery-guarantees).

**Kept for a time.** A subscription keeps messages without an ack for 7 days by default, up to 31. After that they are gone.

> **Warning:** A subscription that nobody uses for 31 days is **deleted** by default. For a reader that runs rarely, create it with `--expiration-period=never`.

## Worked example: orders with a safety net

**1. Create the topics, subscriptions and rights.**

```bash
P=shop-prod
NUM=123456789012   # the project number
AGENT=serviceAccount:service-$NUM@gcp-sa-pubsub.iam.gserviceaccount.com

gcloud pubsub topics create orders --project=$P
gcloud pubsub topics create orders-dead --project=$P

# First give the dead messages a place to wait
gcloud pubsub subscriptions create orders-dead-hold --topic=orders-dead \
  --message-retention-duration=14d --expiration-period=never --project=$P

gcloud pubsub subscriptions create orders-warehouse --topic=orders --project=$P \
  --ack-deadline=60 \
  --min-retry-delay=10s --max-retry-delay=600s \
  --dead-letter-topic=orders-dead --max-delivery-attempts=5 \
  --retain-acked-messages --message-retention-duration=7d \
  --expiration-period=never

# Pub/Sub itself moves the dead messages, so its own agent needs both rights
gcloud pubsub topics add-iam-policy-binding orders-dead --project=$P \
  --member=$AGENT --role=roles/pubsub.publisher
gcloud pubsub subscriptions add-iam-policy-binding orders-warehouse --project=$P \
  --member=$AGENT --role=roles/pubsub.subscriber
```

**2. Publish.** Every event carries an `event_id` made by the checkout, once per event. A retry sends the same ID.

```python
import json
from google.cloud import pubsub_v1

publisher = pubsub_v1.PublisherClient()
topic = publisher.topic_path("shop-prod", "orders")

event = {"event_id": "ord-1042-paid", "order_id": "o-1042", "amount": 42.50}
future = publisher.publish(topic, json.dumps(event).encode(), event_id=event["event_id"])
print("stored as", future.result(timeout=30))   # raises if publishing failed
```

Always look at `future.result()`. Without it, a failed publish is silent.

**3. Handle the message safely.** The logic does not depend on Pub/Sub, so you can test it on your computer:

```python
import json, sqlite3

db = sqlite3.connect(":memory:")
db.execute("CREATE TABLE orders (event_id TEXT PRIMARY KEY, order_id TEXT, amount REAL)")

def handle(data: bytes) -> str:
    """Return 'ack' or 'nack'. Safe to call twice with the same event."""
    try:
        e = json.loads(data)
        with db:                       # commit before we answer
            cur = db.execute("INSERT INTO orders VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
                             (e["event_id"], e["order_id"], e["amount"]))
        print("stored" if cur.rowcount else "duplicate, skipped", e["event_id"])
        return "ack"
    except (ValueError, KeyError) as err:
        print("bad message:", repr(err))
        return "nack"

for m in [b'{"event_id":"e-1","order_id":"o-1042","amount":42.5}',
          b'{"event_id":"e-1","order_id":"o-1042","amount":42.5}',
          b'{"order_id":"o-1043"}']:
    print(handle(m))
print(db.execute("SELECT COUNT(*), SUM(amount) FROM orders").fetchone())
```

```output
stored e-1
ack
duplicate, skipped e-1
ack
bad message: KeyError('event_id')
nack
(1, 42.5)
```

The order of the steps is the whole point: **save first, ack second**. If the program dies between the two, the message comes again and is skipped. The other way round, the message would be lost.

**4. Connect the handler.**

```python
from concurrent.futures import TimeoutError
from google.cloud import pubsub_v1

subscriber = pubsub_v1.SubscriberClient()
path = subscriber.subscription_path("shop-prod", "orders-warehouse")

def callback(message):
    message.ack() if handle(message.data) == "ack" else message.nack()

# At most 100 messages in work at a time
flow = pubsub_v1.types.FlowControl(max_messages=100)
stream = subscriber.subscribe(path, callback=callback, flow_control=flow)
try:
    stream.result(timeout=300)      # run for five minutes; a service would omit this
except TimeoutError:
    stream.cancel()
    stream.result()
```

The library calls `callback` from several threads. A real handler therefore uses a database with a connection pool, not one shared SQLite connection.

## Bad messages and replay

```steps
{"title":"From failure to recovery","steps":[
{"title":"It fails","text":"The handler answers nack. With a retry policy, Pub/Sub waits longer after each failure: here from 10 seconds up to 10 minutes."},
{"title":"It moves","text":"After about five attempts, the message goes to `orders-dead`. The good messages behind it were never blocked."},
{"title":"You look at it","text":"An alert tells you that the dead-letter subscription is not empty. Read one without removing it.","code":"gcloud pubsub subscriptions pull orders-dead-hold --limit=1"},
{"title":"You fix and republish","text":"Correct the code or the message, then publish it to `orders` again with the **same** event_id."},
{"title":"Or you go back in time","text":"If the code was wrong for two hours, move the subscription back. All messages since then are delivered again. This works because we keep acked messages.","code":"gcloud pubsub subscriptions seek orders-warehouse \\\n  --time=2026-12-29T10:00:00Z"}
]}
```

## No program at all: export subscriptions

If events only need to land somewhere, let Pub/Sub write them:

```bash
gcloud pubsub subscriptions create orders-to-bq --topic=orders \
  --bigquery-table=shop-prod.raw.order_events --use-table-schema \
  --drop-unknown-fields --dead-letter-topic=orders-dead --expiration-period=never
```

The Pub/Sub agent needs `roles/bigquery.dataEditor` on the table. There is a similar type for files in Cloud Storage. Small fixes, such as removing a field, fit into a **Single Message Transform**, a short JavaScript function on the topic or subscription. When you need joins or windows, use [Dataflow](#/10-gcp/08-dataflow-beam).

## In production

**Watch the age, not only the count.** `subscription/oldest_unacked_message_age` tells you how late a reader is. `num_undelivered_messages` tells you how much is waiting. An age that grows without stopping means the reader is stuck or too slow.

**Alert on dead letters.** One is a question. A thousand are an incident.

**Give narrow roles.** The checkout gets `roles/pubsub.publisher` on one topic. The reader gets `roles/pubsub.subscriber` on one subscription.

**Agree on the format.** Attach a schema to the topic, add fields only as optional ones, and send large content as a link to Cloud Storage. One message can be at most 10 MB.

**Kafka or Pub/Sub?** Pub/Sub has no servers or partitions to plan. Choose Managed Service for Apache Kafka if your programs already speak Kafka, or need Kafka tools. Pub/Sub Lite is not an option: it shuts down after January 31, 2027.

> **Interview:** "Does Pub/Sub give exactly-once?" Say: delivery can be exactly-once for pull in one region, but the *result* is only correct once if the reader is idempotent, because the publisher can repeat itself.

## Common mistakes

- **Ack before saving.** Symptom: a few orders are missing after each restart. Fix: save, commit, then ack.
- **One subscription for two teams.** Symptom: each team sees only part of the events. Fix: one subscription per team.
- **A dead-letter topic without a subscription.** Symptom: failures vanish. Fix: create the holding subscription first.
- **Subscription created after the first events.** Symptom: early messages never arrive. Fix: a subscription receives only what is published after its creation, unless the topic itself retains messages. Create it first.
- **One ordering key for everything.** Symptom: slow, whatever you scale. Fix: use a key with many values, such as the order ID, or no key.

## Practice

```exercise
{"task":"A payment service publishes events. Two consumers exist: (1) a ledger that must never miss or double a payment, and (2) a dashboard table that may be a minute late. Choose the subscription type and settings for each, and say how the ledger avoids doubles.","hint":"Which consumer needs its own code? Which one only needs rows in a table?","solution":"Ledger: a pull subscription, ordering key = account_id if order matters, exactly-once delivery if publisher and reader are in one region, a dead-letter topic with an alert, 7+ days of retention.\nIt stores event_id with a unique constraint in the same transaction as the booking, and acks after the commit.\n\nDashboard: a BigQuery subscription into a raw table. A view keeps one row per event_id:\nSELECT * FROM raw.payments\nQUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts DESC) = 1","lang":"text"}
```

## Check yourself

```quiz
[
{"q":"Three teams need every order event. What do you create?","options":["Three topics, and publish three times","One topic with three subscriptions","One subscription that all three share","Three ordering keys"],"answer":1,"why":"Each subscription receives all messages. Teams that share one subscription would split the messages between them."},
{"q":"Your program saves an order and crashes before the ack. What happens next?","options":["The message is lost","It goes to the dead-letter topic at once","The topic stops","The message is delivered again"],"answer":3,"why":"Without an ack, Pub/Sub sends it again after the deadline. The unique event_id makes the second save harmless."},
{"q":"What is a dead-letter topic for?","options":["Holding messages that failed several times","Storing all messages for a year","Speeding up slow readers","Keeping messages in order"],"answer":0,"why":"It takes bad messages out of the way so that you can inspect them. It must have a subscription of its own."},
{"q":"A reader was broken from 10:00 to 12:00 but acked everything. How can you read those events again?","options":["Restart the reader","Raise the ack deadline","Seek the subscription to 10:00, if acked messages are retained","Create a new subscription now"],"answer":2,"why":"Seek moves the subscription back in time. It needs `--retain-acked-messages` or retention on the topic. A plain new subscription starts from now."},
{"q":"Which number shows best that a consumer is falling behind?","options":["The number of topics","The size of the largest message","The number of publishers","The age of the oldest message without an ack"],"answer":3,"why":"Age is measured in time, so it compares directly with the freshness you promised."}
]
```

```cards
[
{"q":"Topic or subscription: which one belongs to a reader?","a":"The subscription. Each reading team has its own."},
{"q":"Default ack deadline?","a":"10 seconds. It can be set up to 600."},
{"q":"How long are messages without an ack kept?","a":"7 days by default, up to 31."},
{"q":"What happens to a subscription that nobody uses for 31 days?","a":"It is deleted, unless you set the expiration to never."},
{"q":"Largest message?","a":"10 MB. Put larger content in Cloud Storage and send a link."},
{"q":"Save first or ack first?","a":"Save first. Then a crash causes a repeat, not a loss."},
{"q":"What does seek do?","a":"Moves a subscription to a time or a snapshot, to replay or skip messages."}
]
```

## Sources

- [Pub/Sub subscription overview](https://docs.cloud.google.com/pubsub/docs/subscription-overview)
- [Dead-letter topics](https://docs.cloud.google.com/pubsub/docs/dead-letter-topics)
- [Exactly-once delivery](https://docs.cloud.google.com/pubsub/docs/exactly-once-delivery)
- [Replay and purge messages with seek](https://docs.cloud.google.com/pubsub/docs/replay-overview)
- [BigQuery subscriptions](https://docs.cloud.google.com/pubsub/docs/bigquery)
- [Pub/Sub quotas and limits](https://docs.cloud.google.com/pubsub/quotas)
