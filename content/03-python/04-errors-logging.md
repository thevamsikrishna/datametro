---
title: Errors, retries and logging
level: intermediate
minutes: 40
summary: Decide what should stop a job, what should be retried and what should be set aside, and leave a log that explains it at 3 a.m.
---

## The problem

Your job runs at 2 a.m. The network fails for four seconds, and the job stops. You are woken up for a problem that had already solved itself.

So you put everything inside `try: ... except: pass`. Now it never fails. Three weeks later somebody finds that it has loaded nothing for 21 days.

Both jobs treat every failure alike. A good job separates them: *wait and try again*, *set this row aside*, or *stop loudly*. And it writes down what happened, so that you can understand it without having been there.

## Exceptions

When something goes wrong, Python **raises an exception**. It travels up through the functions that called each other until somebody catches it. If nobody does, the program stops with a traceback and a non-zero **exit code**, which tells the scheduler that it failed.

```python
def to_amount(text):
    try:
        value = float(text)
    except ValueError as error:
        print("could not convert:", error)
        return None
    else:
        return value          # only if nothing went wrong
    finally:
        print("checked", repr(text))   # always

print(to_amount("12.5"))
print(to_amount("abc"))
```

```output
checked '12.5'
12.5
could not convert: could not convert string to float: 'abc'
checked 'abc'
None
```

- Put **as little as possible** inside `try`. Then you know which line you are protecting.
- Catch the **specific** type: `ValueError`, not everything.
- `finally` always runs. Use it for cleaning up, or better, use `with`.

You raise exceptions yourself when the data breaks a rule:

```python
class DataQualityError(Exception):
    """The data is not fit to be loaded."""

def check_count(loaded, expected_minimum):
    if loaded < expected_minimum:
        raise DataQualityError(f"only {loaded} rows, expected at least {expected_minimum}")

try:
    check_count(12, 1000)
except DataQualityError as error:
    print(type(error).__name__, "-", error)
```

```output
DataQualityError - only 12 rows, expected at least 1000
```

Your own exception type lets the caller treat bad data differently from a bad network.

## Three kinds of failure

```flow
{"title":"What should happen after a failure?","nodes":[{"id":"f","label":"Something failed","col":0,"row":1,"detail":"Ask: would the same action work in a minute, without a change?"},{"id":"t","label":"Temporary","col":1,"row":0,"detail":"Time-out, connection lost, HTTP 429 or 503, database deadlock."},{"id":"r","label":"Row problem","col":1,"row":1,"detail":"One record has a bad date or a missing id. The others are fine."},{"id":"p","label":"Permanent","col":1,"row":2,"detail":"Wrong password, missing table, changed columns, a bug."},{"id":"retry","label":"Retry with waiting","col":2,"row":0,"detail":"Wait a bit longer each time, with a limit. Then treat it as permanent."},{"id":"quar","label":"Set aside and count","col":2,"row":1,"detail":"Write the row and the reason to a reject file. Stop if there are too many."},{"id":"stop","label":"Stop loudly","col":2,"row":2,"detail":"Log the error and end with a non-zero exit code, so that the scheduler sends an alert."}],"edges":[["f","t"],["f","r"],["f","p"],["t","retry"],["r","quar"],["p","stop"],["retry","stop","still failing"],["quar","stop","too many"]]}
```

Retrying a wrong password is useless, and can even lock the account. Retrying a time-out is sensible.

## Retry with growing pauses

If a service is overloaded and a thousand jobs retry every second, they keep it down. So wait longer each time: 1, 2, 4, 8 seconds. This is **exponential backoff**. Add a random part, called **jitter**, so that the jobs do not all come back at the same moment.

```python
import random
import time

class TemporaryError(Exception):
    """Worth trying again."""

def with_retry(action, attempts=4, base=0.1, longest=5.0):
    for attempt in range(1, attempts + 1):
        try:
            return action()
        except TemporaryError as error:
            if attempt == attempts:
                raise                       # give up, keep the original error
            limit = min(longest, base * 2 ** (attempt - 1))
            pause = random.uniform(limit / 2, limit)
            print(f"attempt {attempt} failed ({error}), waiting up to {limit:.1f} s")
            time.sleep(pause)

if __name__ == "__main__":
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise TemporaryError("timeout")
        return "42 rows"

    print(with_retry(flaky))
```

```output
attempt 1 failed (timeout), waiting up to 0.1 s
attempt 2 failed (timeout), waiting up to 0.2 s
42 rows
```

`raise` without a value sends the same exception on. Only `TemporaryError` is retried. A `KeyError` caused by a bug passes straight through, as it should.

**Only retry what is safe to repeat.** If a request to "add a payment" timed out, you do not know whether it arrived. A second try could charge twice. Make the action idempotent first, for example with a unique request id or an upsert.

Libraries such as `tenacity` offer the same with more options. The ideas do not change.

## Logging instead of print

`print` has no time, no importance and no way to switch it off. The `logging` module has all three.

```python
import logging
import sys

logging.basicConfig(
    level=logging.INFO,
    stream=sys.stdout,
    format="%(levelname)-8s %(name)s | %(message)s",   # in real jobs add %(asctime)s
)
log = logging.getLogger("orders_job")

log.debug("row content: %s", {"id": 1})     # hidden at level INFO
log.info("read rows=%d file=%s", 1200, "orders.csv")
log.warning("rejected rows=%d", 3)
try:
    int("abc")
except ValueError:
    log.exception("conversion failed for order_id=%s", 104)
```

```output
INFO     orders_job | read rows=1200 file=orders.csv
WARNING  orders_job | rejected rows=3
ERROR    orders_job | conversion failed for order_id=104
Traceback (most recent call last):
  File "script.py", line 15, in <module>
    int("abc")
    ~~~^^^^^^^
ValueError: invalid literal for int() with base 10: 'abc'
```

| Level | Meaning |
|---|---|
| `DEBUG` | Details for finding a bug. Normally off |
| `INFO` | Normal progress: started, read, written, finished |
| `WARNING` | Strange, but the job goes on |
| `ERROR` | Something failed |
| `CRITICAL` | The program cannot go on |

`log.exception` belongs in an `except` block and adds the traceback. Pass the values as arguments, as in `log.info("rows=%d", n)`: the text is built only if the message is really written.

**What to log:** start and end with the duration, the inputs (file, date), the number of rows read, written and rejected, and each retry. **What not to log:** passwords, tokens, and personal data such as emails or full records.

## Put it together

```python
import logging
import sys

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                    format="%(levelname)-7s %(message)s")
log = logging.getLogger("orders")
MAX_BAD_SHARE = 0.5

def parse(row):
    return {"id": int(row["id"]), "amount": float(row["amount"])}

def run(rows):
    good, bad = [], []
    for row in rows:
        try:
            good.append(parse(row))
        except (KeyError, ValueError) as error:
            bad.append({"row": row, "reason": f"{type(error).__name__}: {error}"})
    log.info("read=%d good=%d bad=%d", len(rows), len(good), len(bad))
    for item in bad:
        log.warning("rejected: %s", item["reason"])
    if rows and len(bad) / len(rows) > MAX_BAD_SHARE:
        raise RuntimeError(f"too many bad rows: {len(bad)} of {len(rows)}")
    return good

def main():
    try:
        run([{"id": "1", "amount": "10"}, {"id": "2", "amount": "x"}, {"amount": "5"}])
    except Exception:
        log.exception("job failed")
        return 1
    log.info("job finished")
    return 0

code = main()
print("exit code would be", code)      # in a real script: sys.exit(main())
```

```output
INFO    read=3 good=1 bad=2
WARNING rejected: ValueError: could not convert string to float: 'x'
WARNING rejected: KeyError: 'id'
ERROR   job failed
Traceback (most recent call last):
  File "script.py", line 28, in main
    run([{"id": "1", "amount": "10"}, {"id": "2", "amount": "x"}, {"amount": "5"}])
    ~~~^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "script.py", line 23, in run
    raise RuntimeError(f"too many bad rows: {len(bad)} of {len(rows)}")
RuntimeError: too many bad rows: 2 of 3
exit code would be 1
```

One bad row would have been set aside. Two of three is a sign that the *source* is broken, so the job stops. Catching the broad `Exception` is right in this one place, at the very top, because it logs and then reports the failure.

## In production

- **The scheduler retries too.** Airflow, for example, can run a whole task again. Use short retries in the code for network trouble, and a few long ones in the scheduler for bigger outages. Do not multiply them carelessly: 5 times 5 is 25 attempts.
- **Set a time-out on every network call.** A call without one can hang for hours, which is worse than failing.
- **Write logs to standard output.** Containers and cloud platforms collect them from there. Many teams write one JSON object per line, so that logs can be searched by field.
- **Give each run an id** and put it in every log line and in the loaded rows. Then you can find what one run did.
- **Alert on results, not only on errors.** "Zero rows loaded" is often a successful run with a broken source.

> **Interview:** "How do you handle failures in a pipeline?" Sort them into temporary, row-level and permanent, and say what you do with each. Then mention idempotency, because it is what makes retries safe.

## Common mistakes

- **The job is green but the table is empty.** An `except: pass` swallowed the error. Catch specific types and count what you skip.
- **Ctrl+C does not stop the script.** A bare `except:` catches even that. Write `except Exception:` at most.
- **The log says only "error".** You logged your own text without the cause. Use `log.exception`.
- **The scheduler shows success after a failure.** You caught the error and ended normally. End with `sys.exit(1)` or let the exception through.
- **Records are doubled after a retry.** The write was not idempotent. Use an upsert or replace the whole partition.
- **A password appears in the log.** You logged a whole connection string or configuration. Log only chosen fields.

## Practice

```exercise
{"task":"Write `safe_int(text)` that returns an int, or `None` for empty or invalid text. It must **not** hide a programming error such as passing a list.","hint":"`int(\"abc\")` raises `ValueError`, but `int([])` raises `TypeError`. Catch only the first.","solution":"def safe_int(text):\n    try:\n        return int(text)\n    except ValueError:\n        return None\n\nprint(safe_int(\"12\"), safe_int(\"\"), safe_int(\"x\"))\ntry:\n    safe_int([])\nexcept TypeError as error:\n    print(\"still loud:\", error)\n\n# Output:\n# 12 None None\n# still loud: int() argument must be a string, a bytes-like object or a real number, not 'list'","lang":"python"}
```

```exercise
{"task":"Write a decorator `retry(times)` that repeats a function on `ConnectionError`, without pauses. A decorator is a function that takes a function and returns a new one.","hint":"Define `decorate(func)` inside `retry`, and `wrapper(*args, **kwargs)` inside that. Raise again after the last attempt.","solution":"import functools\n\ndef retry(times):\n    def decorate(func):\n        @functools.wraps(func)\n        def wrapper(*args, **kwargs):\n            for attempt in range(1, times + 1):\n                try:\n                    return func(*args, **kwargs)\n                except ConnectionError:\n                    if attempt == times:\n                        raise\n                    print(\"retry after attempt\", attempt)\n        return wrapper\n    return decorate\n\nstate = {\"calls\": 0}\n\n@retry(times=3)\ndef load(name):\n    state[\"calls\"] += 1\n    if state[\"calls\"] < 3:\n        raise ConnectionError(\"lost\")\n    return f\"{name} loaded\"\n\nprint(load(\"orders\"))\n\n# Output:\n# retry after attempt 1\n# retry after attempt 2\n# orders loaded","lang":"python"}
```

```exercise
{"task":"Write a logging format that prints each message as one JSON object with the level, the message and a `run_id`.","hint":"Make a class based on `logging.Formatter` with its own `format(self, record)`. `record.getMessage()` gives the finished text.","solution":"import json\nimport logging\nimport sys\n\nclass JsonFormatter(logging.Formatter):\n    def __init__(self, run_id):\n        super().__init__()\n        self.run_id = run_id\n\n    def format(self, record):\n        entry = {\"level\": record.levelname, \"run_id\": self.run_id,\n                 \"message\": record.getMessage()}\n        if record.exc_info:\n            entry[\"error\"] = self.formatException(record.exc_info)\n        return json.dumps(entry)\n\nhandler = logging.StreamHandler(sys.stdout)\nhandler.setFormatter(JsonFormatter(run_id=\"2026-01-06-a\"))\nlog = logging.getLogger(\"json_job\")\nlog.addHandler(handler)\nlog.setLevel(logging.INFO)\nlog.info(\"written rows=%d\", 1200)\n\n# Output:\n# {\"level\": \"INFO\", \"run_id\": \"2026-01-06-a\", \"message\": \"written rows=1200\"}","lang":"python"}
```

```exercise
{"task":"For each case choose: retry, set the row aside, or stop. (a) HTTP 503. (b) HTTP 401. (c) one row with the date `2026-02-30`. (d) the column `amount` is missing from the whole file. (e) a database deadlock.","hint":"Would it work in a minute without any change? Does it touch one row or all of them?","solution":"(a) Retry with backoff: the service is unavailable for the moment.\n(b) Stop: the credentials are wrong or expired. Repeating will not help.\n(c) Set the row aside and count it: the other rows are fine.\n(d) Stop: the source has changed its format. Every row would fail.\n(e) Retry: the database cancelled one of two waiting transactions.\n    Repeat the whole transaction, not just the last statement.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"What is wrong with `except: pass`?","options":["It is slow","It hides every failure, even bugs you did not expect","It is not valid Python"],"answer":1,"why":"It is valid, which makes it dangerous. The job looks healthy while it does nothing."},{"q":"Why does the wait grow between retries?","options":["It gives an overloaded service time to recover","It makes the job finish sooner","Python requires it"],"answer":0,"why":"Quick repeats add load to a service that is already in trouble. Jitter also spreads the callers out."},{"q":"Which failure should not be retried?","options":["A connection time-out","HTTP 503","HTTP 401, not authorized"],"answer":2,"why":"The credentials will still be wrong in a minute. The other two are often temporary."},{"q":"How does a scheduler normally know that a script failed?","options":["It reads the log","The exit code is not zero","The script sends an email"],"answer":1,"why":"An uncaught exception or `sys.exit(1)` gives a non-zero code. Swallowing the error gives zero, which means success."},{"q":"Which log call adds the traceback?","options":["`log.info`","`log.warning`","`log.exception`"],"answer":2,"why":"It logs at level ERROR and adds the current exception. Use it inside an except block."}]
```

```cards
[{"q":"What is an exception?","a":"An object that signals an error and travels up through the callers until it is caught."},{"q":"When does `finally` run?","a":"Always, with or without an error."},{"q":"What is exponential backoff with jitter?","a":"Waiting longer after each failed try, plus a random part so that callers do not repeat together."},{"q":"What must be true before you retry a write?","a":"Repeating it must be harmless, that is, idempotent."},{"q":"Why logging instead of print?","a":"It has levels, times and names, and can be configured without changing the code."},{"q":"What should never be in a log?","a":"Passwords, tokens and personal data."},{"q":"What do you do with a single bad row?","a":"Set it aside with a reason, count it, and stop if the share is too high."}]
```

## Sources

- [Python tutorial: errors and exceptions](https://docs.python.org/3/tutorial/errors.html)
- [Python: logging how-to](https://docs.python.org/3/howto/logging.html)
- [Python: logging module](https://docs.python.org/3/library/logging.html)
- [RFC 9110: HTTP status codes](https://www.rfc-editor.org/rfc/rfc9110)
