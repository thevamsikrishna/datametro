---
title: Collections and functions
level: beginner
minutes: 45
summary: Hold many values in lists, dictionaries and sets, and split your program into small functions that you can reuse and test.
---

## The problem

Your first script worked for four orders in one list. Now you have orders, customers and products. You must look up a customer by id, count orders per city, and remove duplicates. With a separate variable for each value you would drown.

Your script has also grown to 200 lines, and the same cleaning steps appear in three places. Last week you fixed a bug in two of them.

Two tools solve this. **Collections** hold many values in a shape that fits the question. **Functions** give a name to a piece of work, so it exists once.

## Four collections

| Type | Example | Use it for |
|---|---|---|
| `list` | `[3, 1, 3]` | Items in order, may repeat |
| `tuple` | `("Pune", 2026)` | A small fixed group, cannot change |
| `dict` | `{"id": 1, "city": "Pune"}` | Look up a value by its key |
| `set` | `{"Pune", "Delhi"}` | Unique items, fast "is it in?" |

### Lists

```python
amounts = [450, 1200, 980]
amounts.append(300)
print(amounts[0], amounts[-1])     # first and last
print(amounts[1:3])                # from position 1 up to, not including, 3
print(len(amounts), sum(amounts), max(amounts))
print(sorted(amounts, reverse=True))
```

```output
450 300
[1200, 980]
4 2930 1200
[1200, 980, 450, 300]
```

Counting starts at 0. `sorted()` returns a new list and leaves the old one alone.

### Dictionaries

A dictionary stores pairs of a **key** and a value. One record of a table fits naturally into one.

```python
order = {"id": 101, "customer": "Asha", "amount": 1200}
print(order["customer"])
order["status"] = "paid"           # add or change
print(order.get("city"))           # None if the key is missing
print(order.get("city", "unknown"))
for key, value in order.items():
    print(key, "->", value)
```

```output
Asha
None
unknown
id -> 101
customer -> Asha
amount -> 1200
status -> paid
```

`order["city"]` would stop with a `KeyError`. That is a good thing when the field *must* exist. Use `.get()` only when a missing field is normal.

A table is then a **list of dictionaries**, one per row.

### Sets

```python
yesterday = {"asha", "ravi", "meera"}
today = {"ravi", "meera", "john"}
print(sorted(today - yesterday))   # new today
print(sorted(yesterday - today))   # gone
print(sorted(today & yesterday))   # in both
```

```output
['john']
['asha']
['meera', 'ravi']
```

This is a quick way to compare ids between two systems. A set has no order, so `sorted` makes the output stable.

## Why the choice matters

To find a value in a list, Python looks at the items one after the other. In a dictionary or set it jumps to the right place, however many there are.

```python
import time

ids_list = list(range(200_000))
ids_set = set(ids_list)
wanted = range(199_800, 200_000)

start = time.perf_counter()
sum(1 for x in wanted if x in ids_list)
list_time = time.perf_counter() - start

start = time.perf_counter()
sum(1 for x in wanted if x in ids_set)
set_time = time.perf_counter() - start

print(f"list: {list_time:.3f} s, set: {set_time:.6f} s")
```

```output
list: 1.207 s, set: 0.000035 s
```

The times on your machine will differ, but not the gap. If a script slows down badly as the data grows, look for `in some_list` inside a loop.

## Build collections in one line

A **comprehension** makes a new collection from another one. Read it as "this value, for each item, if the condition holds".

```python
orders = [
    {"id": 101, "customer": "Asha",  "city": "Pune",  "amount": 1200},
    {"id": 102, "customer": "Ravi",  "city": "Delhi", "amount": 450},
    {"id": 103, "customer": "Meera", "city": "Pune",  "amount": 980},
]

big = [o["id"] for o in orders if o["amount"] > 500]
by_id = {o["id"]: o for o in orders}
cities = {o["city"] for o in orders}

print(big)
print(by_id[102]["customer"])
print(sorted(cities))
print(sorted(orders, key=lambda o: o["amount"])[0]["customer"])
```

```output
[101, 103]
Ravi
['Delhi', 'Pune']
Ravi
```

`by_id` is the most useful pattern here: an **index** for fast lookups, which is how you join two lists by hand. `lambda o: o["amount"]` is a tiny function without a name, which tells `sorted` what to sort by.

If a comprehension does not fit on one readable line, write a normal loop.

## Group and count

This is `GROUP BY` in plain Python:

```python
from collections import Counter, defaultdict

orders = [("Pune", 1200), ("Delhi", 450), ("Pune", 980)]

totals = defaultdict(int)          # a missing key starts at 0
for city, amount in orders:
    totals[city] += amount

print(dict(totals))
print(Counter(city for city, _ in orders).most_common(1))
```

```output
{'Pune': 2180, 'Delhi': 450}
[('Pune', 2)]
```

## Functions

A **function** has a name, takes inputs (**parameters**) and gives back a result with `return`.

```python
def clean_city(raw: str | None, default: str = "unknown") -> str:
    """Return the city in title case, or the default if it is empty."""
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().title()

print(clean_city("  pune "))
print(clean_city(None))
print(clean_city("", default="n/a"))
```

```output
Pune
unknown
n/a
```

- `default="unknown"` is used when the caller gives nothing.
- `raw: str | None` and `-> str` are **type hints**. Python does not check them when it runs, but people, editors and tools such as mypy do.
- The text in triple quotes is a **docstring**, a short description.
- A function without `return` gives back `None`.

A good function does **one** thing, gets everything it needs through its parameters, and returns its result instead of printing it. Then you can test it and reuse it.

```flow
{"title":"A script as small functions","nodes":[{"id":"main","label":"main()","col":0,"row":1,"detail":"Calls the others in order. Reading it tells you what the program does."},{"id":"read","label":"read_orders(path)","col":1,"row":0,"detail":"Only reads. Returns a list of dictionaries."},{"id":"clean","label":"clean_order(row)","col":2,"row":0,"detail":"Only cleans one row. Touches no file, so it is easy to test."},{"id":"total","label":"total_by_city(rows)","col":2,"row":1,"detail":"Only calculates."},{"id":"write","label":"write_report(rows)","col":1,"row":2,"detail":"Only writes. If the format changes, only this one changes."}],"edges":[["main","read","1"],["main","clean","2"],["main","total","3"],["main","write","4"]]}
```

## Two traps with changeable values

Lists and dictionaries can change, and a name is only a label on them. Two names can point to the same list:

```python
a = [1, 2]
b = a              # the same list, not a copy
b.append(3)
print(a)

def add_item(item, basket=[]):      # wrong: one list for all calls
    basket.append(item)
    return basket

print(add_item("x"))
print(add_item("y"))
```

```output
[1, 2, 3]
['x']
['x', 'y']
```

Use `b = a.copy()` for a copy. The default value is made only once, when the function is defined, so write `basket=None` and create the list inside:

```python
def add_item(item, basket=None):
    if basket is None:
        basket = []
    basket.append(item)
    return basket

print(add_item("x"))
print(add_item("y"))
```

```output
['x']
['y']
```

## In production

- **Split code into modules.** A `.py` file is a **module**. Put your cleaning functions in `cleaning.py` and write `from cleaning import clean_city` elsewhere.
- **Protect the start of a script.** Put the starting code under `if __name__ == "__main__":`. It then runs when you start the file, but not when another file or a test imports it.
- **Keep calculation apart from reading and writing.** Functions that only turn inputs into outputs are easy to test, and safe to run again after a failure.
- **Know the size.** A list of dictionaries needs far more memory than the file it came from. It is fine for a hundred thousand rows. For many millions use generators, a database, pandas or Spark. See [memory and parallel work](#/03-python/09-performance).
- **For records with fixed fields**, a `dataclass` is safer than a dictionary, because a wrong field name is an error at once.

## Common mistakes

- **`IndexError: list index out of range`.** The last item of a list with 3 items is number 2. Use `[-1]` for the last one.
- **`KeyError: 'city'`.** The row lacks this field. Decide: is it a broken row, or is `.get()` right?
- **`TypeError: 'NoneType' ...` after calling your function.** You forgot `return`.
- **`items = items.sort()` gives None.** `sort()` changes the list itself and returns nothing. Use `items = sorted(items)`.
- **A list changes "by itself".** Two names share it, or it is a default parameter.
- **A script gets very slow with more data.** You search in a list inside a loop. Build a set or a dictionary first.

## Practice

```exercise
{"task":"Write `total_by_city(orders)` that takes a list of dictionaries with `city` and `amount` and returns a dictionary with totals. Cities are to be compared without regard to case or spaces.","hint":"Clean the city first, then use a `defaultdict(int)`, or `totals.get(city, 0) + amount`.","solution":"from collections import defaultdict\n\ndef total_by_city(orders):\n    totals = defaultdict(int)\n    for order in orders:\n        totals[order[\"city\"].strip().title()] += order[\"amount\"]\n    return dict(totals)\n\nprint(total_by_city([\n    {\"city\": \"Pune\", \"amount\": 100},\n    {\"city\": \" pune\", \"amount\": 50},\n    {\"city\": \"Delhi\", \"amount\": 30},\n]))\n\n# Output:\n# {'Pune': 150, 'Delhi': 30}","lang":"python"}
```

```exercise
{"task":"Join two lists by hand. Add the customer's name to each order, and `None` if the customer does not exist. This is a left join.","hint":"Turn the customers into a dictionary `{id: name}` first, then use `.get()`.","solution":"customers = [{\"id\": 1, \"name\": \"Asha\"}, {\"id\": 2, \"name\": \"Ravi\"}]\norders = [{\"order\": 101, \"customer_id\": 1}, {\"order\": 102, \"customer_id\": 9}]\n\nnames = {c[\"id\"]: c[\"name\"] for c in customers}\njoined = [{**o, \"name\": names.get(o[\"customer_id\"])} for o in orders]\nfor row in joined:\n    print(row)\n\n# Output:\n# {'order': 101, 'customer_id': 1, 'name': 'Asha'}\n# {'order': 102, 'customer_id': 9, 'name': None}","lang":"python"}
```

```exercise
{"task":"Remove duplicate events by `id` and keep the one with the latest `at`.","hint":"Use a dictionary from id to the best event so far. ISO times can be compared as text.","solution":"events = [\n    {\"id\": 1, \"at\": \"10:00\", \"status\": \"new\"},\n    {\"id\": 2, \"at\": \"10:05\", \"status\": \"new\"},\n    {\"id\": 1, \"at\": \"10:30\", \"status\": \"paid\"},\n]\nlatest = {}\nfor e in events:\n    if e[\"id\"] not in latest or e[\"at\"] > latest[e[\"id\"]][\"at\"]:\n        latest[e[\"id\"]] = e\nprint(list(latest.values()))\n\n# Output:\n# [{'id': 1, 'at': '10:30', 'status': 'paid'}, {'id': 2, 'at': '10:05', 'status': 'new'}]","lang":"python"}
```

```exercise
{"task":"Write `chunks(items, size)` that splits a list into pieces of at most `size` items. You will use this to send data in batches.","hint":"`range(0, len(items), size)` gives the start of each piece.","solution":"def chunks(items, size):\n    if size < 1:\n        raise ValueError(\"size must be at least 1\")\n    return [items[i:i + size] for i in range(0, len(items), size)]\n\nprint(chunks([1, 2, 3, 4, 5], 2))\nprint(chunks([], 2))\n\n# Output:\n# [[1, 2], [3, 4], [5]]\n# []","lang":"python"}
```

## Check yourself

```quiz
[{"q":"You must check 50,000 ids against 1,000,000 known ids. Which collection should hold the known ids?","options":["A list","A set","A tuple"],"answer":1,"why":"A set finds an item in about the same time at any size. A list or tuple is searched from the start for each of the 50,000 ids."},{"q":"What is `[10, 20, 30, 40][1:3]`?","options":["`[20, 30]`","`[10, 20, 30]`","`[20, 30, 40]`"],"answer":0,"why":"Position 1 is included and position 3 is not. Counting starts at 0."},{"q":"What does a function return if it has no `return`?","options":["0","An empty text","`None`"],"answer":2,"why":"This is why printing inside the function is not enough if you want to use the result."},{"q":"When is `order[\"city\"]` better than `order.get(\"city\")`?","options":["Never","When the field must exist, and a missing one should stop the job","When you want a default value"],"answer":1,"why":"A loud error at the right place is better than a None that causes trouble much later."},{"q":"What is wrong with `def f(x, items=[])`?","options":["All calls share the same list","A list cannot be a parameter","It is slow"],"answer":0,"why":"Default values are created once, when the function is defined. Use None and create the list inside."}]
```

```cards
[{"q":"List, tuple, dict, set: which one for lookup by key?","a":"A dict."},{"q":"How do you get the last item of a list?","a":"`items[-1]`."},{"q":"What does `d.get(\"x\", 0)` do?","a":"Returns the value for x, or 0 if the key is missing."},{"q":"What is a comprehension?","a":"A short form to build a collection: `[f(x) for x in items if condition]`."},{"q":"How do you do a GROUP BY sum in plain Python?","a":"Loop and add into a `defaultdict(int)`."},{"q":"What does `if __name__ == \"__main__\":` do?","a":"It runs the code below only when the file is started directly, not when it is imported."},{"q":"What makes a function easy to test?","a":"It gets everything as parameters, returns its result, and does not read or write files itself."}]
```

## Sources

- [Python tutorial: data structures](https://docs.python.org/3/tutorial/datastructures.html)
- [Python tutorial: defining functions](https://docs.python.org/3/tutorial/controlflow.html)
- [Python: collections module](https://docs.python.org/3/library/collections.html)
