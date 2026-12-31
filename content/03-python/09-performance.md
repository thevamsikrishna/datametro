---
title: Memory, generators and parallel work
level: advanced
minutes: 50
summary: Find out why a job is slow or runs out of memory, then fix it with streaming, better data structures, threads or processes.
---

## The problem

Your job handled a 200 MB file well. Today the file has 6 GB, the machine has 8 GB, and the job is killed without a Python error. A bigger machine helps for a month.

Another job calls an API 5,000 times. Each call takes 0.3 seconds, so the job runs for 25 minutes. During that time the processor does almost nothing. It only waits.

These are two different illnesses. The first needs *less in memory at once*. The second needs *waiting in parallel*. The wrong medicine does nothing, so measure first.

## Measure first

Guesses about slow code are usually wrong. Three tools come with Python:

- `time.perf_counter()` for one section.
- `cProfile` shows how much time each function takes: `python -m cProfile -s cumtime job.py`.
- `tracemalloc` shows how much memory Python objects use.

Ask one question: is the job **CPU-bound** (the processor calculates all the time) or **I/O-bound** (it waits for the network or a disk)? Look at the processor load while it runs. 100 percent of one core means CPU-bound. Near zero means waiting.

## Generators: one item at a time

A list holds all its items. A **generator** makes each item when it is needed and then forgets it. You write one as a function with `yield`.

```python
import tracemalloc

def numbers(n):
    for i in range(n):
        yield {"id": i, "amount": i % 100}

def peak_mb(work):
    tracemalloc.start()
    result = work()
    peak = tracemalloc.get_traced_memory()[1] / 1_000_000
    tracemalloc.stop()
    return result, round(peak, 2)

N = 200_000
print("list:     ", peak_mb(lambda: sum(r["amount"] for r in list(numbers(N)))))
print("generator:", peak_mb(lambda: sum(r["amount"] for r in numbers(N))))
```

```output
list:      (9900000, 44.81)
generator: (9900000, 0.0)
```

The result is the same, but the memory differs by a factor of thousands. It also does not grow: two million rows would need no more.

Generators can be put one after another, like pipes. Each row travels through all steps before the next one starts:

```python
import json
from itertools import batched

def read_lines(lines):
    for line in lines:
        if line.strip():
            yield line

def parse(lines):
    for line in lines:
        yield json.loads(line)

def only_paid(rows):
    for row in rows:
        if row["status"] == "paid":
            yield row

source = (json.dumps({"id": i, "status": "paid" if i % 3 else "new"}) for i in range(1, 9))
pipeline = only_paid(parse(read_lines(source)))

for batch in batched(pipeline, 2):
    print("write batch:", [r["id"] for r in batch])
```

```output
write batch: [1, 2]
write batch: [4, 5]
write batch: [7, 8]
```

`itertools.batched` (since Python 3.12) groups the rows for writing, because databases like batches and not single rows.

```flow
{"title":"Streaming keeps memory flat","nodes":[{"id":"file","label":"6 GB file","col":0,"row":0,"detail":"Stays on disk. An open file is itself read line by line."},{"id":"read","label":"read_lines","col":1,"row":0,"detail":"Holds one line."},{"id":"parse","label":"parse","col":2,"row":0,"detail":"Holds one row."},{"id":"filter","label":"only_paid","col":3,"row":0,"detail":"Holds one row, or passes nothing on."},{"id":"batch","label":"batched(1000)","col":4,"row":0,"detail":"Holds at most 1000 rows. This is the largest part in memory."},{"id":"db","label":"Database","col":5,"row":0,"detail":"One insert per batch."}],"edges":[["file","read"],["read","parse"],["parse","filter"],["filter","batch"],["batch","db"]]}
```

**Limits.** A generator can be used only once. It has no length. And some work needs everything: sorting, or removing duplicates over the whole file. For these, let a database do it, or keep only the keys in memory.

## Better data structures, fewer steps

Before you think about parallel work, check these. They often bring more:

- Use a `set` or `dict` instead of searching a list.
- Do not repeat work inside a loop: compile a pattern once, open a connection once, look up the timezone once.
- Collect text pieces in a list and join them with `"".join(parts)`.
- For numbers in columns use pandas, Polars or DuckDB. Their inner loops are compiled.
- Read less: only the needed columns, only the needed days.

## Threads or processes?

Standard Python has a **global interpreter lock** (GIL): in one process, only one thread executes Python code at any moment. While a thread *waits* for the network, it lets go of the lock. That gives a simple rule:

| The job mostly | Use | Why |
|---|---|---|
| Waits (API, database, files in the cloud) | Threads, or `asyncio` | Waiting can overlap |
| Calculates in Python | Processes | Each process has its own interpreter and lock |
| Calculates in pandas, Polars, DuckDB | The library itself | Polars and DuckDB already use all cores |
| Is too big for one machine | Spark or a warehouse | More machines |

Since version 3.13 there is an optional build of Python without this lock, called *free-threaded*. It is not the default, and some libraries do not support it yet.

### Threads for waiting

```python
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

def fetch(page):
    time.sleep(0.2)                       # stands for a slow web request
    if page == 7:
        raise ConnectionError("page 7 failed")
    return page, 100

start = time.perf_counter()
rows, failed = 0, []
with ThreadPoolExecutor(max_workers=5) as pool:
    jobs = {pool.submit(fetch, p): p for p in range(1, 11)}
    for job in as_completed(jobs):
        try:
            rows += job.result()[1]
        except ConnectionError:
            failed.append(jobs[job])
print(f"rows={rows} failed={failed} seconds={time.perf_counter() - start:.1f}")
```

```output
rows=900 failed=[7] seconds=0.4
```

Ten calls of 0.2 seconds took about 0.4 seconds, not 2. Note `job.result()`: an error in a thread is raised only there. If you never ask for the result, you never see the error.

### Processes for calculating

```python
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor

def heavy(n):
    total = 0
    for i in range(n):
        total += i * i % 7
    return total

def timed(name, func):
    start = time.perf_counter()
    result = func()
    print(f"{name:<10} {time.perf_counter() - start:.1f} s, sum {sum(result)}")

if __name__ == "__main__":
    work = [6_000_000] * 4
    timed("one by one", lambda: [heavy(n) for n in work])
    with ThreadPoolExecutor(4) as pool:
        timed("threads", lambda: list(pool.map(heavy, work)))
    with ProcessPoolExecutor(4) as pool:
        timed("processes", lambda: list(pool.map(heavy, work)))
```

```output
one by one 3.7 s, sum 48000004
threads    4.1 s, sum 48000004
processes  2.1 s, sum 48000004
```

Threads did not help, because of the lock. Processes did. Your numbers depend on the number of cores and on what else is running.

Processes have a price. Each one has to start, and all data that goes in or out is copied (**pickled**). Sending a table with a million rows to another process may cost more than the work itself. Send a file name, and let the process read its own part.

**`if __name__ == "__main__":` is required here.** On Windows and macOS, and on Linux since Python 3.14, new processes import your file again. Without this line the program would try to start itself over and over.

```steps
{"title":"From slow to fast, in the right order","steps":[{"title":"Measure","text":"Time, memory and processor load. Write the numbers down."},{"title":"Do less","text":"Fewer columns, fewer days, no repeated work, a set instead of a list."},{"title":"Stream","text":"Generators and batches keep the memory flat."},{"title":"Overlap the waiting","text":"A few threads for API calls and downloads."},{"title":"Use the cores","text":"Processes, or a library with compiled code."},{"title":"Leave the machine","text":"A warehouse or Spark, when one machine is really not enough."}]}
```

## In production

- **More workers are not always faster.** An API may allow 10 requests per second, and a database a limited number of connections. Start with 4 or 5 and measure.
- **Containers have limits.** The number of processors Python reports can be higher than what your container may use. Set the number of workers yourself.
- **Killed without a traceback?** The operating system or Kubernetes stopped the process because of memory (exit code 137 is typical). Look at the platform's log, not at Python's.
- **Split work by a natural key**, such as day or file. Each part can then fail, and be repeated, on its own.
- **Keep the result independent of the order.** Parallel parts finish in any order. Sort, or write each part to its own place.
- **Think about the price of your time.** A job that needs 4 minutes at night does not need to be faster.

> **Interview:** "Threads or processes in Python?" Waiting: threads. Calculating: processes, because of the GIL. Then add that compiled libraries and SQL often make the question unnecessary.

## Common mistakes

- **The generator gives nothing the second time.** It is used up. Create a new one, or make a list if it is small.
- **Memory is still full with generators.** Somewhere there is a `list(...)`, `sorted(...)`, `f.read()` or `fetchall()`.
- **Threads make a calculation no faster.** The work is CPU-bound. Use processes or a compiled library.
- **`RuntimeError` about the start of new processes, or endless new processes.** The `__main__` protection is missing.
- **Errors in threads disappear.** Nobody called `result()`.
- **Wrong totals with threads.** Several threads change one variable. Return the partial results and add them up in one place.

## Practice

```exercise
{"task":"Write a generator `read_csv_batches(lines, size)` that reads CSV from any source of lines and yields lists with at most `size` rows as dictionaries.","hint":"`csv.DictReader` accepts any iterator of lines. `itertools.batched` makes the groups.","solution":"import csv\nfrom itertools import batched\n\ndef read_csv_batches(lines, size):\n    for batch in batched(csv.DictReader(lines), size):\n        yield list(batch)\n\ntext = [\"id,city\\n\", \"1,Pune\\n\", \"2,Delhi\\n\", \"3,Goa\\n\"]\nfor batch in read_csv_batches(text, 2):\n    print(batch)\n\n# Output:\n# [{'id': '1', 'city': 'Pune'}, {'id': '2', 'city': 'Delhi'}]\n# [{'id': '3', 'city': 'Goa'}]","lang":"python"}
```

```exercise
{"task":"Calculate the average of a stream of numbers without storing them. Also find the smallest and the largest.","hint":"Keep the count, the sum, the minimum and the maximum, and update them for each value.","solution":"def summary(values):\n    count = total = 0\n    low = high = None\n    for v in values:\n        count += 1\n        total += v\n        low = v if low is None or v < low else low\n        high = v if high is None or v > high else high\n    return {\"count\": count, \"avg\": total / count if count else None, \"min\": low, \"max\": high}\n\nprint(summary(x * 3 for x in range(1, 1_000_001)))\nprint(summary([]))\n\n# Output:\n# {'count': 1000000, 'avg': 1500001.5, 'min': 3, 'max': 3000000}\n# {'count': 0, 'avg': None, 'min': None, 'max': None}","lang":"python"}
```

```exercise
{"task":"Write `parallel(func, items, workers)` that runs `func` in threads, and returns the results in the **original order** together with a dictionary of the errors.","hint":"Keep the futures in a list, in the order of the items. Then ask each for its result.","solution":"from concurrent.futures import ThreadPoolExecutor\n\ndef parallel(func, items, workers=4):\n    results, errors = [], {}\n    with ThreadPoolExecutor(workers) as pool:\n        futures = [(item, pool.submit(func, item)) for item in items]\n        for item, future in futures:\n            try:\n                results.append(future.result())\n            except Exception as error:\n                errors[item] = repr(error)\n    return results, errors\n\nprint(parallel(lambda x: 100 // x, [5, 0, 20]))\n\n# Output:\n# ([20, 5], {0: \"ZeroDivisionError('division by zero')\"})","lang":"python"}
```

```exercise
{"task":"For each job choose the best first step. (a) Downloading 2,000 small files from S3 takes an hour. (b) A loop over 10 million rows multiplies two columns. (c) A 40 GB CSV must be filtered and written to Parquet on a machine with 16 GB. (d) Removing duplicates from 3 TB of events.","hint":"Is it waiting, calculating, or simply too big?","solution":"(a) Threads. The job waits for the network. 10 to 20 workers is a sensible start.\n(b) A compiled library: a column calculation in pandas or Polars, or SQL.\n    More processes with the same slow loop are the second choice.\n(c) Streaming. Read in pieces and write in pieces. DuckDB or Polars can stream it,\n    or use pandas with chunksize.\n(d) More machines: a warehouse or Spark. All rows with the same key have to be\n    brought together, which is a shuffle.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Why does a generator need so little memory?","options":["It compresses the data","It holds only the current item","It stores the items on disk"],"answer":1,"why":"Each item is made on demand and then forgotten, so the number of items does not matter."},{"q":"5,000 API calls of 0.3 seconds each. What helps most?","options":["Threads","Processes for each call","A faster processor"],"answer":0,"why":"The job waits for the network, and waiting can overlap. Processes would work too but cost more to start and to feed."},{"q":"Why do threads not speed up a calculation in standard Python?","options":["Threads are not supported","They use too much memory","Only one thread at a time runs Python code, because of the GIL"],"answer":2,"why":"They are supported, and helpful for waiting. For calculations use processes or compiled code."},{"q":"What is a cost of processes compared with threads?","options":["The data has to be copied between them","They cannot return results","They only work on Linux"],"answer":0,"why":"Everything is pickled and sent. So send small instructions, such as a file name."},{"q":"What do you do first with a slow job?","options":["Add workers","Move it to Spark","Measure where the time goes"],"answer":2,"why":"Without this you may speed up a part that takes 2 percent of the time."}]
```

```cards
[{"q":"CPU-bound or I/O-bound?","a":"CPU-bound: the processor is busy all the time. I/O-bound: the job waits for the network or disks."},{"q":"What does `yield` do?","a":"Makes the function a generator, which returns one value at a time and continues later."},{"q":"What is the GIL?","a":"A lock that lets only one thread run Python code at a time in a normal Python process."},{"q":"What does `itertools.batched` do?","a":"Groups items into tuples of a given size, for example for batch inserts."},{"q":"Why must you call `future.result()`?","a":"It returns the value, or raises the error that happened in the worker."},{"q":"What does exit code 137 often mean?","a":"The process was killed from outside, often because it used too much memory."},{"q":"Tools for measuring in the standard library?","a":"`time.perf_counter`, `cProfile` and `tracemalloc`."}]
```

## Sources

- [Python: concurrent.futures](https://docs.python.org/3/library/concurrent.futures.html)
- [Python: multiprocessing and start methods](https://docs.python.org/3/library/multiprocessing.html)
- [Python: itertools](https://docs.python.org/3/library/itertools.html)
- [Python: tracemalloc](https://docs.python.org/3/library/tracemalloc.html)
- [Python: free-threaded builds](https://docs.python.org/3/howto/free-threading-python.html)
