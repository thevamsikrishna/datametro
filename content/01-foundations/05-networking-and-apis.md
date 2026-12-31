---
title: Networks, HTTP and APIs
level: beginner
minutes: 35
summary: Explain how two computers talk, fetch paged data from an API safely, and diagnose a failed connection.
---

## The problem

Your pipeline needs last night's payments. They sit in a payment company's computer, in another country. You cannot open their database. They give you a web address and a secret token and say: "Use our API."

You write a script. It works for a week. Then one morning it prints `429`. The next day it prints `connection timed out`. A week later it succeeds, but you have 100 payments and there should be 4,300.

All three failures are ordinary, and each has a different cause. To tell them apart you need a simple picture of how computers talk.

## How one computer finds another

A **network** is a group of connected computers. The internet is many networks joined together. Four terms carry most of the meaning:

- **IP address**: the number of a machine on a network, such as `203.0.113.10`.
- **DNS**: the system that turns a name like `api.example.com` into an IP address.
- **Port**: a number that identifies one program on a machine. An address is the building; the port is the door.
- **Protocol**: the agreed rules of a conversation. HTTP is the one used by the web.

Some ports are worth remembering: 22 for SSH, 443 for HTTPS, 5432 for PostgreSQL, 3306 for MySQL and 9092 for Kafka. These are defaults, and an administrator can change them.

```steps
{"title":"What happens when you call https://api.example.com/payments","steps":[{"title":"1. Find the address","text":"Your computer asks DNS for the IP address of `api.example.com`. Failure here says something like `could not resolve host`."},{"title":"2. Open a connection","text":"It connects to that address on port 443. A **firewall**, a filter that allows or blocks traffic, may stop it. Then you often see a **timeout**. `Connection refused` usually means the machine answered but nothing is listening on that port."},{"title":"3. Agree on encryption","text":"TLS checks the server's certificate and encrypts everything after this. This is the S in HTTPS. An expired certificate fails here."},{"title":"4. Send the request","text":"Your program sends a method, a path, headers and sometimes a body.","code":"GET /payments?date=2026-03-01 HTTP/1.1\nHost: api.example.com\nAuthorization: Bearer YOUR_TOKEN\nAccept: application/json"},{"title":"5. Receive the response","text":"The server replies with a status code, headers and a body.","code":"HTTP/1.1 200 OK\nContent-Type: application/json\n\n{\"items\": [{\"payment_id\": 9001, \"amount\": 499}], \"next_page\": 2}"}]}
```

Knowing which step failed tells you whom to call. Steps 1 to 3 are network problems. Steps 4 and 5 mean the network is fine and the application is answering you.

## HTTP: requests and responses

The **method** says what you want to do:

| Method | Purpose | Safe to repeat? |
| --- | --- | --- |
| GET | Read something | Yes |
| POST | Create something or start an action | Not automatically |
| PUT | Replace something completely | Yes |
| PATCH | Change part of something | Not automatically |
| DELETE | Remove something | Yes |

"Safe to repeat" has a name: **idempotent**. Doing it twice has the same effect as doing it once. If a GET times out, try again. If a POST that creates a payment times out, you do not know whether it worked, and a second try could charge the customer twice. Many payment APIs therefore accept an **idempotency key**, a unique ID that lets the server recognise a repeat.

The **status code** says how it went. Learn the first digit, then a few specific codes:

| Code | Meaning | What to do |
| --- | --- | --- |
| 200 | Success | Continue |
| 400 | Your request is malformed | Fix the code |
| 401 | Not signed in, or the token expired | Get a new token |
| 403 | Signed in, but not allowed | Ask for permission |
| 404 | Not found | Check the address |
| 429 | Too many requests | Wait, then retry |
| 500, 503 | The server has a problem | Wait, then retry |

**4xx means you should change something. 5xx means the server failed.** The important exception is 429: the request was fine but came too soon. A `Retry-After` header may say how long to wait.

## APIs, tokens and pages

An **API**, or application programming interface, is a set of requests that one program offers to others. A *REST* API uses HTTP methods on addresses that represent things, such as `/orders/1001`. The reply is usually JSON.

You prove who you are with an API key or a **token**, normally sent in a header. A token works like a password: keep it out of code and Git, and read it from an environment variable or a secrets service.

An API will not send 4,300 payments in one reply. It sends a **page** at a time and tells you how to get the next. That explains the missing payments in the opening story: the script read page one and stopped.

## Worked example

This program starts a pretend shop API on your own machine, so you can run it without an account. The API returns two orders per page, rejects wrong tokens, and is "busy" once. The client underneath handles all three.

```python
import json, threading, time, urllib.error, urllib.parse, urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

ORDERS = [{"order_id": 1000 + i, "amount": 100 * i} for i in range(1, 6)]
calls = 0

class Shop(BaseHTTPRequestHandler):
    """A pretend shop API: 2 orders per page, and it is busy on the third call."""
    def do_GET(self):
        global calls
        calls += 1
        if self.headers.get("Authorization") != "Bearer demo-token":
            return self.reply(401, {"error": "missing or wrong token"})
        if calls == 3:
            return self.reply(429, {"error": "slow down"}, {"Retry-After": "1"})
        query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        page = int(query.get("page", ["1"])[0])
        items = ORDERS[(page - 1) * 2 : page * 2]
        self.reply(200, {"items": items, "next_page": page + 1 if page * 2 < len(ORDERS) else None})

    def reply(self, code, body, headers={}):
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def log_message(self, *args):
        pass

server = HTTPServer(("127.0.0.1", 0), Shop)
threading.Thread(target=server.serve_forever, daemon=True).start()
BASE = f"http://127.0.0.1:{server.server_port}/orders"

def get(page, token):
    req = urllib.request.Request(f"{BASE}?page={page}", headers={"Authorization": f"Bearer {token}"})
    for attempt in range(1, 5):
        try:
            with urllib.request.urlopen(req, timeout=10) as res:
                print(f"page {page}: {res.status}")
                return json.load(res)
        except urllib.error.HTTPError as err:
            print(f"page {page}: {err.code}")
            if err.code != 429 and err.code < 500:
                raise                                   # our mistake: retrying will not help
            time.sleep(int(err.headers.get("Retry-After", 2 ** attempt)))
    raise RuntimeError("gave up after 4 attempts")

try:
    get(1, "wrong-token")
except urllib.error.HTTPError as err:
    print("stopped:", err.read().decode())

orders, page = [], 1
while page:
    body = get(page, "demo-token")
    orders += body["items"]
    page = body["next_page"]
print(len(orders), "orders, total", sum(o["amount"] for o in orders))
```

```output
page 1: 401
stopped: {"error": "missing or wrong token"}
page 1: 200
page 2: 429
page 2: 200
page 3: 200
5 orders, total 1500
```

The client contains four habits to copy:

1. **A timeout.** Without `timeout=10`, a silent server could leave your job waiting for a very long time.
2. **Retry only what can improve.** A 401 stops at once. A 429 or 5xx waits and tries again.
3. **Wait longer each time.** With no `Retry-After`, the pause doubles: 2, 4, 8 seconds. This is **exponential backoff**.
4. **Follow the pages until there are none.**

This demo handles `Retry-After` in seconds. A real client should also accept a date there, because the standard allows both. [Pulling data from APIs](#/03-python/05-apis-ingestion) builds a fuller version.

## In production

Company networks are divided for safety. A **private network** in the cloud (called a VPC on AWS and Google Cloud, a VNet on Azure) holds databases that the public internet cannot reach. Your job must run inside it, or have an approved route in. Many "it works on my laptop but not on the server" problems are firewall rules.

- **Partners may keep an allowlist** of the IP addresses permitted to call them. If your job's address changes, calls start failing.
- **Rate limits are shared.** Two pipelines using one token also share its quota.
- **Store the raw response** before you parse it, so a parsing bug does not mean fetching everything again.
- **Moving data can cost money.** Cloud providers commonly bill for traffic leaving a region or leaving their network.
- **Check totals.** If the API reports a count, compare it with what you received.

When a connection fails, test the layers in order:

```bash
nslookup api.example.com               # does the name resolve?
nc -vz api.example.com 443             # is the port reachable?
curl -v https://api.example.com/health # does the application answer?
```

## Common mistakes

- **Reading only the first page.** Symptom: the row count is always a round number such as 100. Fix: loop until there is no next page.
- **No timeout.** Symptom: a job hangs all night without an error. Fix: set one on every call.
- **Retrying everything at once.** Symptom: thousands of failed calls, then a block. Fix: back off, limit the attempts, and do not retry 400, 401 or 403.
- **Putting the token in the URL or the code.** Symptom: it appears in logs or in Git. Fix: send it in a header and load it from a secrets service.
- **Blindly repeating a POST.** Symptom: duplicate payments. Fix: use an idempotency key, or check first.

## Practice

```exercise
{"task":"For each message, name the step that failed and your first action: (a) `could not resolve host: db.internal`, (b) `connection timed out` on port 5432, (c) `403 Forbidden`, (d) `503 Service Unavailable`.","hint":"Did the application answer at all? A status code proves that the network worked.","solution":"(a) DNS. Check the spelling, and whether you are on the right network: internal names only resolve inside it.\n(b) Opening the connection. A firewall or missing route is likely. Ask whether port 5432 is open from this machine.\n(c) The application answered. We are identified but not permitted. Ask for access; retrying will not help.\n(d) The application or something in front of it is unavailable. Wait with backoff and retry, then contact the provider.","lang":"text"}
```

```exercise
{"task":"The payments API replies with `{\"items\": [...], \"total_count\": 4300}`. Write a check that stops the pipeline if you collected a different number.","hint":"Compare `len(payments)` with `body[\"total_count\"]` after the loop.","solution":"if len(payments) != body[\"total_count\"]:\n    raise RuntimeError(f\"expected {body['total_count']} payments, got {len(payments)}\")\n\n# New payments can arrive while you are paging and change the count.\n# Asking for a closed period, such as yesterday, avoids most of that.","lang":"python"}
```

## Check yourself

```quiz
[{"q":"Your script gets `connection timed out`. What does that suggest?","options":["Your token has expired","No answer came back, possibly because of a firewall or route","The JSON is invalid"],"answer":1,"why":"A timeout means silence at the network level. An expired token would produce a 401 reply, which proves that the server was reached."},{"q":"Which response is worth retrying after a wait?","options":["400","401","429","403"],"answer":2,"why":"429 means the request was valid but too soon. The others will fail the same way until you change the request, the token or the permissions."},{"q":"Why is repeating a POST risky?","options":["It may create the same thing twice","POST is slower than GET","Servers refuse a second POST"],"answer":0,"why":"POST is not idempotent by default. After a timeout you cannot tell whether the first one worked."},{"q":"Every day your job loads exactly 100 records. What is the likely cause?","options":["The business has exactly 100 orders a day","The network is slow","The API needs a new token","You only read the first page"],"answer":3,"why":"A constant round number is a classic sign of missing pagination. A bad token would give an error, not data."},{"q":"What does DNS do?","options":["Turns a name into an IP address","Encrypts the traffic","Limits the number of requests"],"answer":0,"why":"DNS looks up names. Encryption is done by TLS, and rate limiting by the API."}]
```

```cards
[{"q":"What is a port?","a":"A number that identifies one program on a machine. HTTPS uses 443 by default."},{"q":"What does idempotent mean?","a":"Doing it twice has the same effect as doing it once."},{"q":"401 versus 403?","a":"401: we do not know who you are. 403: we know, but you are not allowed."},{"q":"4xx versus 5xx?","a":"4xx: something about the request must change (429: just wait). 5xx: the server failed."},{"q":"What is exponential backoff?","a":"Waiting longer after each failed attempt, for example 2, 4, then 8 seconds."},{"q":"What is pagination?","a":"Returning a large result in pages that the client requests one after another."},{"q":"What is a firewall?","a":"A filter that allows or blocks network traffic according to rules."},{"q":"What does TLS provide?","a":"Encryption, and a check that you are talking to the right server."}]
```

## Sources

- [RFC 9110: HTTP Semantics](https://www.rfc-editor.org/rfc/rfc9110.html)
- [MDN: Idempotent methods](https://developer.mozilla.org/en-US/docs/Glossary/Idempotent)
- [MDN: Retry-After header](https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Headers/Retry-After)
- [Python documentation: urllib.request](https://docs.python.org/3/library/urllib.request.html)
