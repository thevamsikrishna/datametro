---
title: Pulling data from APIs
level: intermediate
minutes: 45
summary: Fetch every record from a paged web API, survive rate limits and outages, and load only what has changed since the last run.
---

## The problem

The payments are not in your database. They are at a payment provider that offers a web **API** (application programming interface): you send a request to an address, and it answers with JSON.

A first try takes five lines. Then reality arrives. The answer contains only 100 of 48,000 payments. After a few fast requests the server answers "too many requests". At page 312 the connection breaks. And tomorrow you do not want to fetch all 48,000 again, but only the new ones.

Most of the work is not the request. It is making sure that you have *everything*, *once*, *every day*.

## One request

If HTTP is new to you, read [networks, HTTP and APIs](#/01-foundations/05-networking-and-apis) first. Here is a short reminder: `GET` asks for data. **Query parameters** such as `?page=2` refine it. **Headers** carry extra information, such as who you are. The **status code** tells you how it went.

| Code | Meaning | What to do |
|---|---|---|
| 200 | OK | Use the data |
| 400, 404 | Your request is wrong | Stop and fix it |
| 401, 403 | Not logged in, or not allowed | Stop and check the credentials |
| 429 | Too many requests | Wait, then try again |
| 500, 502, 503, 504 | Trouble on their side | Wait, then try again |

## A practice API

So that you can test without an account, here is a small server that behaves like a real one: it has pages, requires a token, and sometimes refuses. It uses only the standard library. Save it as `fake_api.py`:

```python
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

PAYMENTS = [{"id": i, "amount": i * 10, "updated_at": f"2026-01-{(i - 1) // 3 + 1:02d}T10:00:00Z"}
            for i in range(1, 9)]
STATE = {"requests": 0}

class Handler(BaseHTTPRequestHandler):
    def reply(self, code, body, headers=None):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        STATE["requests"] += 1
        if self.headers.get("Authorization") != "Bearer demo-token":
            return self.reply(401, {"error": "bad token"})
        if STATE["requests"] == 2:                      # refuse once
            return self.reply(429, {"error": "slow down"}, {"Retry-After": "1"})
        q = parse_qs(urlparse(self.path).query)
        since = q.get("updated_since", [""])[0]
        after = int(q.get("cursor", ["0"])[0])
        limit = int(q.get("limit", ["3"])[0])
        rows = [p for p in PAYMENTS if p["updated_at"] >= since and p["id"] > after]
        page = rows[:limit]
        cursor = str(page[-1]["id"]) if len(rows) > limit else None
        self.reply(200, {"data": page, "next_cursor": cursor})

    def log_message(self, *args):
        pass

def start():
    server = HTTPServer(("127.0.0.1", 0), Handler)      # 0 = any free port
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_port}/payments"
```

The usual library for requests is `requests` (`pip install requests`).

```python
import requests
from fake_api import start

url = start()
r = requests.get(url, headers={"Authorization": "Bearer demo-token"},
                 params={"limit": 3}, timeout=10)
print(r.status_code)
r.raise_for_status()             # turns 4xx and 5xx into an exception
print(r.json())
```

```output
200
{'data': [{'id': 1, 'amount': 10, 'updated_at': '2026-01-01T10:00:00Z'}, {'id': 2, 'amount': 20, 'updated_at': '2026-01-01T10:00:00Z'}, {'id': 3, 'amount': 30, 'updated_at': '2026-01-01T10:00:00Z'}], 'next_cursor': '3'}
```

**Always give a `timeout`.** `requests` has none by default, so a silent server could block your job forever. And always call `raise_for_status()`: an error page is an answer too, and your code would treat it as data.

## Get all pages

An API never sends 48,000 records at once. It cuts them into pages. The common styles:

- **Page number or offset**: `?page=2`, `?offset=200`. Simple. But if a record is added or removed while you read, the pages shift, and you miss one or get one twice.
- **Cursor**: the answer contains a marker for the next page. You send it back until there is none. This is stable.
- **Link header**: the address of the next page is in a header. GitHub does this.

```steps
{"title":"Reading with a cursor","steps":[{"title":"First request without a cursor","text":"The server sends records 1 to 3 and `next_cursor: \"3\"`."},{"title":"Send the cursor back","text":"`?cursor=3` brings records 4 to 6 and the next cursor."},{"title":"Repeat","text":"Do not guess how many pages there are, and do not build the cursor yourself. Its content belongs to the server."},{"title":"Stop","text":"When `next_cursor` is null, you have everything. An empty page alone is not always the end, so follow the rule in the documentation."}]}
```

## A client you can trust

This version puts it all together: a session, retries, waiting as the server asks, and pages as a **generator**. `yield` hands out one record at a time, so that you never hold all of them in memory.

```python
import random
import time

import requests

RETRY = {429, 500, 502, 503, 504}

class PaymentsClient:
    def __init__(self, url, token):
        self.url = url
        self.session = requests.Session()          # reuses the connection
        self.session.headers["Authorization"] = f"Bearer {token}"

    def get(self, params, attempts=5):
        for attempt in range(1, attempts + 1):
            wait = min(30, 2 ** (attempt - 1)) * random.uniform(0.5, 1)
            try:
                r = self.session.get(self.url, params=params, timeout=(5, 30))
            except (requests.ConnectionError, requests.Timeout) as error:
                reason = type(error).__name__
                if attempt == attempts:
                    raise
            else:
                if r.status_code not in RETRY or attempt == attempts:
                    r.raise_for_status()
                    return r.json()
                reason = f"HTTP {r.status_code}"
                if r.headers.get("Retry-After", "").isdigit():
                    wait = int(r.headers["Retry-After"])
            print(f"  {reason}, attempt {attempt}, waiting")
            time.sleep(wait)

    def payments(self, updated_since=None, limit=3):
        params = {"limit": limit}
        if updated_since:
            params["updated_since"] = updated_since
        while True:
            page = self.get(params)
            yield from page["data"]
            if not page["next_cursor"]:
                return
            params["cursor"] = page["next_cursor"]

if __name__ == "__main__":
    from fake_api import start
    client = PaymentsClient(start(), "demo-token")
    rows = list(client.payments())
    print("rows:", len(rows), "unique ids:", len({r["id"] for r in rows}))
```

```output
  HTTP 429, attempt 1, waiting
rows: 8 unique ids: 8
```

The second request was refused with 429. The client waited one second, as the `Retry-After` header asked, and lost nothing. `timeout=(5, 30)` means 5 seconds to connect and 30 seconds of silence while reading.

`Retry-After` may also be a date instead of a number. Here the client then falls back to its own waiting time.

## Only what is new

Loading everything each day is slow and may use up your request limit. If the API can filter by change time, keep a **watermark**: the newest `updated_at` that you have loaded.

```python
from client import PaymentsClient
from fake_api import start

client = PaymentsClient(start(), "demo-token")
store = {}                                 # stands for a table with a primary key

def run(watermark):
    seen = watermark
    count = 0
    for p in client.payments(updated_since=watermark):
        store[p["id"]] = p                 # upsert by id
        seen = max(seen or "", p["updated_at"])
        count += 1
    print(f"since {watermark}: fetched {count}, stored {len(store)}, new watermark {seen}")
    return seen                            # save this only after the load worked

mark = run(None)
mark = run(mark)
```

```output
  HTTP 429, attempt 1, waiting
since None: fetched 8, stored 8, new watermark 2026-01-03T10:00:00Z
since 2026-01-03T10:00:00Z: fetched 2, stored 8, new watermark 2026-01-03T10:00:00Z
```

The second run fetched two records again, because the filter includes the watermark itself. That is on purpose. With "later than" you could miss a record that was saved in the same second. Overlap plus upsert is safe. Many teams go back some minutes more, for late records.

Two rules keep this correct. **Save the watermark only after the data is safely stored.** And **take it from the data, not from your own clock**, because clocks differ.

An API that offers only "all records" leaves you with a full load and a comparison. An API that never reports deletions also needs a full comparison from time to time.

## In production

- **Save the raw answers first**, one JSON file per page or run, in a folder with the date. If your parser has a bug, you can repeat the parsing without calling the API again.
- **Keep the token out of the code.** Read it from an environment variable, or from a secret store such as AWS Secrets Manager, Azure Key Vault or Google Secret Manager.
- **Many APIs use OAuth 2.0.** You exchange an id and a secret for a token that expires, often after an hour. In a long job, get a new one before it ends.
- **Respect the limits.** Several workers share one quota. Two parallel requests are often enough.
- **Expect new fields.** Providers add fields without warning. Take what you know, keep the raw record, and do not fail on something extra. Do fail if a required field is missing.
- **Ask about webhooks or exports.** If the provider can send events to you, or deliver a daily file, that may be simpler than a million requests.

> **Tip:** A ready connector, such as those from Airbyte or Fivetran, may already exist. Compare its cost with the time you would spend on maintenance.

## Common mistakes

- **Exactly 100 rows, every day.** You read only the first page.
- **The job hangs without an error.** There is no `timeout`.
- **`JSONDecodeError` at some requests.** The server sent an HTML error page. Check the status before `r.json()`.
- **Records are missing now and then.** Offset pages shifted while you were reading, or the watermark used "later than". Use a cursor, overlap and upsert.
- **Your key is blocked.** You retried without waiting. Obey `Retry-After`.
- **The token is in Git.** Deleting the line is not enough, because history keeps it. Replace the token at once.

## Practice

All solutions use `fake_api.py` and `client.py`.

```exercise
{"task":"Show what happens with a wrong token. The client must fail at once and not retry.","hint":"401 is not in the `RETRY` set, so `raise_for_status()` raises `requests.HTTPError`.","solution":"import requests\nfrom client import PaymentsClient\nfrom fake_api import start\n\ntry:\n    list(PaymentsClient(start(), \"wrong\").payments())\nexcept requests.HTTPError as error:\n    print(\"stopped:\", error.response.status_code, error.response.json())\n\n# Output:\n# stopped: 401 {'error': 'bad token'}","lang":"python"}
```

```exercise
{"task":"Save all payments to `raw/payments.jsonl`, one record per line. The file must appear only when it is complete. Print the number of lines.","hint":"Write to a `.tmp` file while you go through the generator, then use `os.replace`.","solution":"import json\nimport os\nfrom pathlib import Path\nfrom client import PaymentsClient\nfrom fake_api import start\n\ntarget = Path(\"raw/payments.jsonl\")\ntarget.parent.mkdir(exist_ok=True)\ntmp = target.with_suffix(\".tmp\")\nwith tmp.open(\"w\", encoding=\"utf-8\") as f:\n    for payment in PaymentsClient(start(), \"demo-token\").payments():\n        f.write(json.dumps(payment) + \"\\n\")\nos.replace(tmp, target)\nprint(\"lines:\", len(target.read_text(encoding=\"utf-8\").splitlines()))\n\n# Output:\n#   HTTP 429, attempt 1, waiting\n# lines: 8","lang":"python"}
```

```exercise
{"task":"Read the token from the environment variable `PAYMENTS_TOKEN` and stop with a clear message if it is missing.","hint":"`os.environ.get(name)` returns None if the variable does not exist.","solution":"import os\n\ndef need(name):\n    value = os.environ.get(name)\n    if not value:\n        raise SystemExit(f\"Set the environment variable {name} first\")\n    return value\n\nos.environ[\"PAYMENTS_TOKEN\"] = \"demo-token\"      # only for this demo\nprint(\"token found, length\", len(need(\"PAYMENTS_TOKEN\")))\ntry:\n    need(\"OTHER_TOKEN\")\nexcept SystemExit as error:\n    print(error)\n\n# Output:\n# token found, length 10\n# Set the environment variable OTHER_TOKEN first","lang":"python"}
```

```exercise
{"task":"An API uses `offset` and `limit`. Write a generator that stops correctly, using this stand-in for the server: `def fetch(offset, limit): return DATA[offset:offset + limit]`.","hint":"A page shorter than the limit is the last one. What if the total is an exact multiple of the limit?","solution":"DATA = list(range(6))\n\ndef fetch(offset, limit):\n    print(\"  request offset\", offset)\n    return DATA[offset:offset + limit]\n\ndef read_all(limit):\n    offset = 0\n    while True:\n        page = fetch(offset, limit)\n        yield from page\n        if len(page) < limit:       # also true for an empty page\n            return\n        offset += limit\n\nprint(list(read_all(3)))            # 6 is a multiple of 3: one extra, empty request\n\n# Output:\n#   request offset 0\n#   request offset 3\n#   request offset 6\n# [0, 1, 2, 3, 4, 5]","lang":"python"}
```

## Check yourself

```quiz
[{"q":"What is the default time-out of `requests.get`?","options":["30 seconds","5 seconds","There is none"],"answer":2,"why":"It can wait forever. Always set one yourself."},{"q":"The server answers 429 with `Retry-After: 20`. What do you do?","options":["Wait 20 seconds, then repeat the request","Stop the job","Repeat at once from a second thread"],"answer":0,"why":"The limit is temporary and the server told you how long to wait. More requests make it worse."},{"q":"Why is a cursor safer than an offset?","options":["It is encrypted","New or deleted records do not shift the pages","It returns more rows"],"answer":1,"why":"An offset counts positions, and positions change when data changes during the reading."},{"q":"When do you save the new watermark?","options":["Before the first request","After each page is received","After the data is stored successfully"],"answer":2,"why":"If you save it earlier and the load then fails, the next run skips records that were never stored."},{"q":"Why fetch some records twice on purpose?","options":["So that records at the border are not missed; the upsert makes repeats harmless","To test the API","Because APIs need it"],"answer":0,"why":"\"At or after\" plus upsert is safe. \"Later than\" can lose records with the same time."}]
```

```cards
[{"q":"What does `raise_for_status()` do?","a":"Raises an exception for 4xx and 5xx answers."},{"q":"Which status codes are usually worth a retry?","a":"429, 500, 502, 503 and 504, plus lost connections and time-outs."},{"q":"What is a watermark?","a":"The newest change time already loaded, where the next run starts."},{"q":"What does `yield` do?","a":"It hands out one value and pauses the function until the next is requested."},{"q":"Why use a `requests.Session`?","a":"It reuses the connection and shares headers between requests."},{"q":"Why store raw API answers?","a":"You can parse them again after a bug, without calling the API."},{"q":"Where do tokens belong?","a":"In a secret store or an environment variable, never in the code."}]
```

## Sources

- [Requests: quickstart, with time-outs and errors](https://requests.readthedocs.io/en/latest/user/quickstart/)
- [Requests: advanced usage and sessions](https://requests.readthedocs.io/en/latest/user/advanced/)
- [RFC 9110: HTTP semantics, status codes and Retry-After](https://www.rfc-editor.org/rfc/rfc9110)
- [RFC 6585: status code 429](https://www.rfc-editor.org/rfc/rfc6585)
- [Python: http.server](https://docs.python.org/3/library/http.server.html)
