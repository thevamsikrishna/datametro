---
title: Python basics
level: beginner
minutes: 45
summary: Install Python, run a script, and use values, text, decisions and loops to process a small list of orders.
---

## The problem

Each morning a colleague opens a sheet of orders, removes the cancelled ones, adds the tax, and types the total into an email. It takes twenty minutes and goes wrong about once a week. You want a program that does the same steps, the same way, in one second.

SQL is great when the data is already in a database. But data engineers also have to fetch files, call web services, check things, move data between systems and start jobs. For that you need a general language. Python is the usual choice: it is easy to read, and almost every data tool, from Airflow to Spark, can be driven from it.

This lesson assumes you have never written a program.

## Install and run

1. Download Python from python.org, or use your system's package manager. Any supported version 3 works for this track.
2. On Windows, tick "Add python.exe to PATH" in the installer.
3. Open a terminal and type `python --version`. On macOS and Linux the command is often `python3`.

A program is a text file whose name ends in `.py`. Save this as `hello.py`, then type `python hello.py`:

```python
# Everything after a hash sign is a comment for humans.
print("Hello, data")
print(1200 + 450)
```

```output
Hello, data
1650
```

You can also type `python` alone to get a prompt where each line runs at once. It is perfect for trying things. Leave it with `exit()`.

## Values and names

A **variable** is a name for a value. You create it with `=`. Every value has a **type**, which decides what you can do with it.

```python
order_id = 101            # int: a whole number
amount = 1200.50          # float: a number with a decimal point
customer = "Asha"         # str: text, in single or double quotes
is_paid = True            # bool: True or False
city = None               # None: no value, like NULL in SQL

print(type(order_id), type(amount), type(customer), type(is_paid), type(city))
```

```output
<class 'int'> <class 'float'> <class 'str'> <class 'bool'> <class 'NoneType'>
```

Use names that say what the value means: `total_amount`, not `x`. Python style is small letters with underscores.

**Text that looks like a number is still text.** Everything you read from a file or a web service arrives as text at first, so you convert it:

```python
raw = "450"
print(raw + raw)                # joins the texts
print(int(raw) + int(raw))      # adds the numbers
print(float("12.5") * 2)
```

```output
450450
900
25.0
```

**Decimal numbers are stored approximately.** This surprises everyone once:

```python
from decimal import Decimal

print(0.1 + 0.2)
print(Decimal("0.1") + Decimal("0.2"))
print(7 / 2, 7 // 2, 7 % 2)     # divide, whole part, remainder
```

```output
0.30000000000000004
0.3
3.5 3 1
```

For money use `Decimal` made from text, or count in whole cents or paise. `import` loads extra tools; `decimal` is part of the **standard library**, which comes with Python.

## Working with text

```python
raw_city = "  pune "
city = raw_city.strip().title()
print(city)
print(city == "Pune", "un" in city, len(city))

name, total = "Asha", 1234.5
print(f"{name} spent {total:.2f} in {city}")
print("101,Asha,1200".split(","))
```

```output
Pune
True True 4
Asha spent 1234.50 in Pune
['101', 'Asha', '1200']
```

- `strip()` removes spaces at both ends. `lower()`, `upper()` and `title()` change the case.
- These do not change the original. They return a new text, so store the result.
- An **f-string** starts with `f"` and puts values inside curly brackets. `:.2f` means two decimals.
- `split(",")` cuts text into a list of parts.

## Decisions

```python
amount = 980
status = "paid"

if status == "cancelled":
    label = "ignore"
elif amount >= 1000:
    label = "large"
else:
    label = "normal"

print(label)
print(amount > 500 and status == "paid")
```

```output
normal
True
```

One `=` gives a name to a value. Two, `==`, asks if two values are equal. You also have `!=`, `<`, `>=`, `and`, `or` and `not`.

**The spaces at the start of a line are part of the language.** The indented lines belong to the `if` above them. Use four spaces, everywhere, never tabs.

In a condition, `0`, `""`, an empty list and `None` count as false. That is short, but dangerous with data. `if amount:` skips a real amount of 0. Write `if amount is not None:` when you mean "is there a value?".

## Repeat with loops

A `for` loop runs the indented lines once per item.

```python
orders = [1200, 450, 980]       # a list
total = 0
for amount in orders:
    total = total + amount
    print("added", amount, "total is now", total)
print("final", total)
```

```output
added 1200 total is now 1200
added 450 total is now 1650
added 980 total is now 2630
final 2630
```

```steps
{"title":"Follow the loop by hand","steps":[{"title":"Before the loop","text":"total is 0. The list has three items."},{"title":"First turn","text":"amount becomes 1200. total becomes 0 + 1200 = 1200."},{"title":"Second turn","text":"amount becomes 450. total becomes 1200 + 450 = 1650."},{"title":"Third turn","text":"amount becomes 980. total becomes 1650 + 980 = 2630."},{"title":"After the loop","text":"No items are left. The first line that is not indented runs, and prints 2630."}]}
```

`range(3)` gives 0, 1, 2. `continue` jumps to the next item, and `break` leaves the loop. A `while` loop repeats as long as a condition is true; use it when you do not know the number of turns, for example "until there are no more pages".

## The morning job as a program

Now put it together. Each order is one line of text, as it would come from a file.

```python
lines = [
    "101,Asha,1200,paid",
    "102,Ravi,450,cancelled",
    "103,Meera,980,paid",
    "104,John,,paid",
]

paid_total = 0
skipped = 0

for line in lines:
    order_id, customer, amount_text, status = line.split(",")
    if status == "cancelled":
        continue
    if amount_text == "":
        print(f"order {order_id}: amount is missing")
        skipped += 1
        continue
    paid_total += int(amount_text)

print(f"Paid total: {paid_total}, with 18% tax: {paid_total * 1.18:.2f}")
print(f"Skipped: {skipped}")
```

```output
order 104: amount is missing
Paid total: 2180, with 18% tax: 2572.40
Skipped: 1
```

It reads text, decides, converts, adds up, and **reports what it could not use**. Every pipeline you will ever build is a bigger version of this. (Real CSV files can contain commas inside values, so later you will use the [csv module](#/03-python/03-files-json-csv) instead of `split`.)

## Read the error message

You will see errors all day, and so do experts. Read the **last line first**.

```python
amount = "12o0"      # the letter o instead of zero
print(int(amount))
```

```output
Traceback (most recent call last):
  File "script.py", line 2, in <module>
    print(int(amount))
          ~~~^^^^^^^^
ValueError: invalid literal for int() with base 10: '12o0'
```

The last line has the type of error and the reason. The lines above show the file and line number. Copy the last line into a search engine if you do not understand it.

## In production

- **One environment per project.** Run `python -m venv .venv` in the project folder and activate it (`.venv\Scripts\activate` on Windows, `source .venv/bin/activate` elsewhere). Packages you install with `pip install` then stay inside this project and cannot break another one.
- **Scripts, not notebooks, run at night.** Notebooks are good for exploring. A scheduled job should be a plain `.py` file under [version control](#/01-foundations/04-git).
- **No personal paths or passwords in the code.** `C:\Users\me\file.csv` exists only on your machine. Pass such values in from outside.
- **Never skip a row silently.** Count what you drop and print it, as above. "Skipped: 1" today and "Skipped: 40,000" tomorrow is how you notice a broken source.

> **Tip:** An editor such as VS Code with the Python extension shows many mistakes while you type.

## Common mistakes

- **`IndentationError`.** The spaces at the start are uneven, or tabs and spaces are mixed. Set the editor to four spaces.
- **`TypeError: can only concatenate str (not "int") to str`.** You mixed text and a number. Convert one, or use an f-string.
- **`NameError: name 'totl' is not defined`.** A spelling mistake, or you use a name before you give it a value.
- **`if x = 5:` is a syntax error.** A comparison needs `==`.
- **The cleaned text is still dirty.** You wrote `city.strip()` without storing the result. Write `city = city.strip()`.
- **`python` is not found.** It is not on the PATH. Reinstall with the option ticked, or try `py` on Windows and `python3` elsewhere.

## Practice

Type the solutions yourself. Copying teaches little.

```exercise
{"task":"Convert a list of temperatures from Celsius to Fahrenheit and print each one with one decimal. The formula is `c * 9 / 5 + 32`.","hint":"Loop over the list and use an f-string with `:.1f`.","solution":"for c in [0, 21.5, 37, 100]:\n    print(f\"{c} C = {c * 9 / 5 + 32:.1f} F\")\n\n# Output:\n# 0 C = 32.0 F\n# 21.5 C = 70.7 F\n# 37 C = 98.6 F\n# 100 C = 212.0 F","lang":"python"}
```

```exercise
{"task":"Clean the list `[\" pune\", \"DELHI \", \"\", \"Mumbai\"]`. Print each city in title case, and print `missing` for the empty one.","hint":"Strip first, then test whether the result is an empty text.","solution":"for raw in [\" pune\", \"DELHI \", \"\", \"Mumbai\"]:\n    city = raw.strip().title()\n    if city == \"\":\n        print(\"missing\")\n    else:\n        print(city)\n\n# Output:\n# Pune\n# Delhi\n# missing\n# Mumbai","lang":"python"}
```

```exercise
{"task":"Find the largest amount in `[450, 1200, 980]` **without** using `max()`.","hint":"Keep the best value so far in a variable. Start with the first item.","solution":"amounts = [450, 1200, 980]\nlargest = amounts[0]\nfor amount in amounts:\n    if amount > largest:\n        largest = amount\nprint(largest)\n\n# Output:\n# 1200","lang":"python"}
```

```exercise
{"task":"Savings start at 1000 and grow by 8 percent each year. After how many years are they at least 2000?","hint":"You do not know the number of turns, so use `while`.","solution":"money = 1000\nyears = 0\nwhile money < 2000:\n    money = money * 1.08\n    years += 1\nprint(years, round(money, 2))\n\n# Output:\n# 10 2158.92","lang":"python"}
```

## Check yourself

```quiz
[{"q":"What does `\"5\" + \"5\"` give?","options":["10","`\"55\"`","An error"],"answer":1,"why":"Both are text, and `+` joins text. An error would appear for `\"5\" + 5`, a text and a number."},{"q":"What does `7 // 2` give?","options":["3.5","4","3"],"answer":2,"why":"`//` keeps the whole part. `/` gives 3.5."},{"q":"Which lines belong to an `if`?","options":["The indented lines directly below it","All lines until the next empty line","Only the next line"],"answer":0,"why":"Indentation decides. Empty lines have no meaning."},{"q":"`amount = 0`. What does `if amount: print(\"yes\")` print?","options":["yes","Nothing","0"],"answer":1,"why":"0 counts as false. Use `is not None` if zero is a valid value."},{"q":"Why use `Decimal(\"0.10\")` for money?","options":["It is faster","It uses less memory","Floats store many decimal fractions only approximately"],"answer":2,"why":"Decimals are slower and larger, but exact for values such as 0.10."}]
```

```cards
[{"q":"What are int, float, str and bool?","a":"Whole number, decimal number, text, and True or False."},{"q":"What is None?","a":"The value that means \"no value\", similar to NULL in SQL."},{"q":"Difference between `=` and `==`?","a":"`=` gives a name to a value, `==` tests whether two values are equal."},{"q":"How do you put values into text?","a":"With an f-string: `f\"{name} spent {total:.2f}\"`."},{"q":"What do `continue` and `break` do?","a":"`continue` goes to the next item. `break` leaves the loop."},{"q":"How do you read an error message?","a":"Last line first: the type and the reason. Then find the line number above it."},{"q":"Why use a virtual environment?","a":"It keeps the packages of one project separate from every other project."}]
```

## Sources

- [Python tutorial: an informal introduction](https://docs.python.org/3/tutorial/introduction.html)
- [Python tutorial: control flow](https://docs.python.org/3/tutorial/controlflow.html)
- [Python tutorial: virtual environments and packages](https://docs.python.org/3/tutorial/venv.html)
- [Python: decimal module](https://docs.python.org/3/library/decimal.html)
