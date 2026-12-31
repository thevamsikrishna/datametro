---
title: pandas for small data
level: intermediate
minutes: 45
summary: Load, clean, join and summarise tables that fit in memory with pandas, and know when to use something else.
---

## The problem

The finance team sends a file with 80,000 orders and asks for totals by city and month. A loop over dictionaries would work, but it takes forty lines, and tomorrow the question will be slightly different. Loading the file into a warehouse just to look at it is too much ceremony.

**pandas** is a Python library for tables in memory. It reads a file, cleans, joins and groups in a few lines, and is quick for anything from a few rows to some millions. It is the pocket knife of data work: always useful, and the wrong tool for felling a tree.

Install it in your project with `pip install pandas pyarrow`. The outputs here come from pandas 3.0. Older versions print some types differently.

## DataFrame and Series

A **DataFrame** is a table. Each column is a **Series**, a list of values with one type. On the left there is an **index**, a label for each row.

```python
from pathlib import Path

Path("orders.csv").write_text("""order_id,customer_id,city,amount,ordered_on
001,1,Pune ,1200,2026-01-03
002,2,delhi,450,2026-01-15
003,1,PUNE,980,2026-02-02
004,9,Mumbai,,2026-02-10
005,2,Delhi,700,2026-02-11
005,2,Delhi,700,2026-02-11
""", encoding="utf-8")
Path("customers.csv").write_text("customer_id,name\n1,Asha\n2,Ravi\n3,Meera\n", encoding="utf-8")
print("files written")
```

```output
files written
```

```python
import pandas as pd

df = pd.read_csv("orders.csv", dtype={"order_id": "str"}, parse_dates=["ordered_on"])
print(df)
print()
print(df.dtypes)
```

```output
  order_id  customer_id    city  amount ordered_on
0      001            1   Pune   1200.0 2026-01-03
1      002            2   delhi   450.0 2026-01-15
2      003            1    PUNE   980.0 2026-02-02
3      004            9  Mumbai     NaN 2026-02-10
4      005            2   Delhi   700.0 2026-02-11
5      005            2   Delhi   700.0 2026-02-11

order_id                  str
customer_id             int64
city                      str
amount                float64
ordered_on     datetime64[us]
dtype: object
```

Three things to notice:

- `dtype={"order_id": "str"}` kept `001`. Without it, pandas guesses "number" and the zeros are gone.
- The missing amount became `NaN` ("not a number"), and so the whole column turned into decimals (`float64`), because an ordinary integer column cannot hold a gap. The type `"Int64"`, with a capital I, can.
- `parse_dates` gave a real date column.

With a new table, always look first: `df.head()`, `df.shape`, `df.dtypes`, `df.isna().sum()`.

## Choose rows and columns

```python
import pandas as pd

df = pd.read_csv("orders.csv", dtype={"order_id": "str"}, parse_dates=["ordered_on"])
print(df.loc[df["amount"] > 600, ["order_id", "amount"]])
print(df.loc[(df["amount"] > 600) & (df["ordered_on"] >= "2026-02-01"), "order_id"].tolist())
print(df.sort_values("amount", ascending=False).head(2)[["order_id", "amount"]])
```

```output
  order_id  amount
0      001  1200.0
2      003   980.0
4      005   700.0
5      005   700.0
['003', '005', '005']
  order_id  amount
0      001  1200.0
2      003   980.0
```

`df["amount"] > 600` gives True or False for every row, and `loc` keeps the True rows. Join conditions with `&` and `|`, not with `and` and `or`, and put brackets around each one.

## Clean

```python
import pandas as pd

def load_orders():
    df = pd.read_csv("orders.csv", dtype={"order_id": "str"}, parse_dates=["ordered_on"])
    return (
        df.drop_duplicates(subset="order_id", keep="last")
          .assign(city=lambda d: d["city"].str.strip().str.title(),
                  month=lambda d: d["ordered_on"].dt.strftime("%Y-%m"))
          .reset_index(drop=True)
    )

if __name__ == "__main__":
    df = load_orders()
    print(df)
    print("missing amounts:", df["amount"].isna().sum())
```

```output
  order_id  customer_id    city  amount ordered_on    month
0      001            1    Pune  1200.0 2026-01-03  2026-01
1      002            2   Delhi   450.0 2026-01-15  2026-01
2      003            1    Pune   980.0 2026-02-02  2026-02
3      004            9  Mumbai     NaN 2026-02-10  2026-02
4      005            2   Delhi   700.0 2026-02-11  2026-02
missing amounts: 1
```

Each step returns a new table, so the steps can be written as a chain. `.str` gives text functions for a whole column, and `.dt` gives date functions. There is no loop: pandas works on the full column at once, which is called **vectorized**.

## Group

```python
from clean import load_orders

df = load_orders()
report = (
    df.groupby("city", as_index=False)
      .agg(orders=("order_id", "count"), total=("amount", "sum"), average=("amount", "mean"))
      .sort_values("total", ascending=False)
)
print(report)
print()
print(df.pivot_table(index="city", columns="month", values="amount", aggfunc="sum", fill_value=0))
```

```output
     city  orders   total  average
2    Pune       2  2180.0   1090.0
0   Delhi       2  1150.0    575.0
1  Mumbai       1     0.0      NaN

month   2026-01  2026-02
city                    
Delhi     450.0    700.0
Mumbai      0.0      0.0
Pune     1200.0    980.0
```

Mumbai shows a total of 0, although its only amount is *missing*. `sum` skips missing values, and the sum of nothing is 0. SQL would return NULL. If that matters, use `sum(min_count=1)`. One more difference: `groupby` drops rows whose key is missing, unless you say `dropna=False`.

## Join

`merge` is the join. Two of its options should become habits:

```python
import pandas as pd
from clean import load_orders

orders = load_orders()
customers = pd.read_csv("customers.csv")

joined = orders.merge(customers, on="customer_id", how="left",
                      validate="many_to_one", indicator=True)
print(joined[["order_id", "customer_id", "name", "_merge"]])
assert len(joined) == len(orders)
```

```output
  order_id  customer_id  name     _merge
0      001            1  Asha       both
1      002            2  Ravi       both
2      003            1  Asha       both
3      004            9   NaN  left_only
4      005            2  Ravi       both
```

- `validate="many_to_one"` raises an error if a customer appears twice. That stops the silent doubling of rows described in [Joins](#/02-sql/02-joins).
- `indicator=True` adds `_merge`, which shows where each row was found. `left_only` means no matching customer.

```steps
{"title":"A safe pandas job from start to end","steps":[{"title":"Read with explicit types","text":"Name the types of ids and dates. Do not let pandas guess."},{"title":"Check","text":"Compare the columns with what you expect, count the rows and the missing values. Stop if something is wrong."},{"title":"Clean","text":"Trim text, unify case, remove duplicates by key."},{"title":"Join with validate","text":"A left join to a table with unique keys must keep the row count."},{"title":"Aggregate","text":"Decide on purpose what happens to missing values."},{"title":"Write Parquet","text":"Types are kept, so the next reader does not have to guess."}]}
```

## Why loops are slow here

```python
import time
import pandas as pd

df = pd.DataFrame({"amount": range(100_000), "rate": 0.18})

start = time.perf_counter()
slow = [row["amount"] * row["rate"] for _, row in df.iterrows()]
loop_time = time.perf_counter() - start

start = time.perf_counter()
fast = df["amount"] * df["rate"]
vector_time = time.perf_counter() - start

print(f"loop {loop_time:.2f} s, column {vector_time:.4f} s, same result: {slow == fast.tolist()}")
```

```output
loop 6.33 s, column 0.0021 s, same result: True
```

Your times will differ, but the gap stays large. The loop builds a Python object for every row. The column version runs in compiled code. `df.apply(func, axis=1)` is also a loop in disguise. For conditions, use `Series.where`, `Series.map` or `numpy.where`.

## Changing values: copy on write

Since pandas 3.0, whatever you take out of a table behaves like a copy. So this well-known line no longer changes `df`:

`df[df["amount"] > 600]["city"] = "X"` changes a temporary copy and nothing else.

Always write it in one step: `df.loc[df["amount"] > 600, "city"] = "X"`. This is correct in every version.

## In production

- **Memory is the limit.** pandas keeps everything in the memory of one machine, and steps such as joins need extra room for the result. A rule of thumb is to have several times the size of the data free.
- **Read less.** `usecols=[...]` for CSV and `columns=[...]` for Parquet load only what you need. `chunksize=100_000` reads a CSV piece by piece.
- **Use Parquet between steps.** `df.to_parquet("orders.parquet")` keeps the types and is smaller than CSV.
- **Know the neighbours.** Polars and DuckDB also run on one machine, use all its cores, and can handle data larger than memory in many cases. For data spread over a cluster there is [Spark](#/05-spark-databricks/01-why-spark), which even offers a pandas-like interface.
- **If the data is already in a warehouse, use SQL there.** Do not download 50 million rows to group them on a laptop.
- **Pin the version** in your project. The step from 2 to 3 changed how text columns are typed (`str` instead of `object`) and how dates are stored (often microseconds instead of nanoseconds).

> **Tip:** Good places for pandas: small files, checks, reports, and preparing test data. Bad places: the main path of a table that doubles in size every year.

## Common mistakes

- **Ids lost their zeros or became `101.0`.** The type was guessed. Read ids as `str`.
- **More rows after `merge`.** Duplicate keys on the right. Add `validate="many_to_one"`.
- **`ValueError: The truth value of a Series is ambiguous`.** You used `and` or `or`. Use `&` and `|` with brackets.
- **An assignment has no effect.** You used two pairs of square brackets in a row. Use one `loc`.
- **The process is killed without a message.** Out of memory. Read fewer columns, use chunks, or change the tool.
- **Dates are mixed up.** `03/04/2026` was read the wrong way round. Give a `format="%d/%m/%Y"` to `pd.to_datetime`.

## Practice

The solutions use the files and `clean.py` from above.

```exercise
{"task":"Show the total amount per month, and the change compared with the month before.","hint":"`groupby(\"month\")[\"amount\"].sum()` gives a Series. `.diff()` subtracts the previous row.","solution":"from clean import load_orders\n\nmonthly = load_orders().groupby(\"month\", as_index=False)[\"amount\"].sum()\nmonthly[\"change\"] = monthly[\"amount\"].diff()\nprint(monthly)\n\n# Output:\n#      month  amount  change\n# 0  2026-01  1650.0     NaN\n# 1  2026-02  1680.0    30.0","lang":"python"}
```

```exercise
{"task":"For each city, find the order with the largest amount. Show the whole row. Ignore missing amounts.","hint":"Sort by amount from large to small, then keep the first row per city with `drop_duplicates(\"city\")`.","solution":"from clean import load_orders\n\ndf = load_orders().dropna(subset=[\"amount\"])\nbest = df.sort_values(\"amount\", ascending=False).drop_duplicates(\"city\")\nprint(best[[\"city\", \"order_id\", \"amount\"]])\n\n# Output:\n#     city order_id  amount\n# 0   Pune      001  1200.0\n# 4  Delhi      005   700.0","lang":"python"}
```

```exercise
{"task":"List customers without any order, using `merge` with an indicator.","hint":"Start from the customers, join on the left, and keep the rows where `_merge` is `left_only`.","solution":"import pandas as pd\nfrom clean import load_orders\n\ncustomers = pd.read_csv(\"customers.csv\")\nids = load_orders()[[\"customer_id\"]].drop_duplicates()\ncheck = customers.merge(ids, on=\"customer_id\", how=\"left\", indicator=True)\nprint(check.loc[check[\"_merge\"] == \"left_only\", [\"customer_id\", \"name\"]])\n\n# Output:\n#    customer_id   name\n# 2            3  Meera","lang":"python"}
```

```exercise
{"task":"Calculate the total per city from `orders.csv` in chunks of 2 rows, as if the file did not fit in memory. Clean the city names.","hint":"`pd.read_csv(..., chunksize=2)` gives an iterator of small tables. Collect the partial sums and add them up at the end. Duplicates across chunks need extra care, so use a set of ids already seen.","solution":"import pandas as pd\n\nseen, parts = set(), []\nfor chunk in pd.read_csv(\"orders.csv\", dtype={\"order_id\": \"str\"}, chunksize=2):\n    chunk = chunk.drop_duplicates(\"order_id\")\n    chunk = chunk[~chunk[\"order_id\"].isin(seen)]\n    seen.update(chunk[\"order_id\"])\n    city = chunk[\"city\"].str.strip().str.title()\n    parts.append(chunk.groupby(city)[\"amount\"].sum())\nprint(pd.concat(parts).groupby(level=0).sum())\n\n# Output:\n# city\n# Delhi     1150.0\n# Mumbai       0.0\n# Pune      2180.0\n# Name: amount, dtype: float64","lang":"python"}
```

## Check yourself

```quiz
[{"q":"Why did the amount column become `float64`?","options":["It contains a missing value, which a normal integer column cannot hold","CSV files store decimals","The amounts are too large"],"answer":0,"why":"NaN is a float value. The nullable type `Int64` would allow whole numbers with gaps."},{"q":"What does `validate=\"many_to_one\"` do?","options":["Removes duplicates on the right","Raises an error if the key is not unique on the right side","Sorts the result"],"answer":1,"why":"It only checks. Removing the duplicates is your decision."},{"q":"Which is the best way to add 18 percent to each amount?","options":["`for _, row in df.iterrows()`","`df.apply(..., axis=1)`","`df[\"amount\"] * 1.18`"],"answer":2,"why":"The column calculation runs in compiled code. The other two call Python once per row."},{"q":"What does `groupby` do with rows whose key is missing?","options":["It puts them in one group, as SQL does","It leaves them out unless you set `dropna=False`","It raises an error"],"answer":1,"why":"SQL makes a NULL group. This difference is a common reason why two totals do not agree."},{"q":"You need totals from 2 billion rows that are in BigQuery. What do you use?","options":["SQL in BigQuery","pandas with chunks","pandas on a larger laptop"],"answer":0,"why":"Bring the calculation to the data. Then load only the small result into pandas if you need it."}]
```

```cards
[{"q":"DataFrame and Series?","a":"A table, and one column of it."},{"q":"What does \"vectorized\" mean?","a":"One operation on a whole column in compiled code, instead of a Python loop."},{"q":"How do you change values under a condition?","a":"`df.loc[condition, \"column\"] = value`, in one step."},{"q":"How do you combine conditions?","a":"With `&`, `|` and `~`, and brackets around each condition."},{"q":"Which merge options protect you?","a":"`validate`, to check key uniqueness, and `indicator`, to see unmatched rows."},{"q":"How do you keep leading zeros?","a":"Read the column with `dtype=\"str\"`."},{"q":"When is pandas the wrong choice?","a":"When the data does not fit comfortably in memory, or is already in a warehouse."}]
```

## Sources

- [pandas: 10 minutes to pandas](https://pandas.pydata.org/docs/user_guide/10min.html)
- [pandas: reading and writing files](https://pandas.pydata.org/docs/user_guide/io.html)
- [pandas: merge and join](https://pandas.pydata.org/docs/user_guide/merging.html)
- [pandas: copy on write](https://pandas.pydata.org/docs/user_guide/copy_on_write.html)
- [pandas 3.0: what is new](https://pandas.pydata.org/docs/whatsnew/v3.0.0.html)
- [pandas: scaling to large data](https://pandas.pydata.org/docs/user_guide/scale.html)
