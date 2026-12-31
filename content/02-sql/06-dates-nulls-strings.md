---
title: Dates, NULLs and messy text
level: intermediate
minutes: 40
summary: Clean real-world text, handle missing values on purpose, and calculate with dates and time zones without off-by-one errors.
---

## The problem

A partner sends you a customer file. One city is `' pune '`, another is `'PUNE'`. A phone number is the text `'N/A'`. An order at 23:30 in India shows up on the wrong day in the report. An amount is `'1,200'`, so the load fails.

None of this is exotic. A large part of a data engineer's work is turning text that *looks* like data into data. The skill is to clean it in a way that is written down, repeatable, and does not quietly invent facts.

## The data

The runner script is in [SELECT, filter and sort](#/02-sql/01-select-filter-sort).

```sql
DROP TABLE IF EXISTS raw_orders;
CREATE TABLE raw_orders (
  id INTEGER, email TEXT, city TEXT, phone TEXT, amount TEXT, created_utc TEXT
);
INSERT INTO raw_orders VALUES
  (1,' Asha@Mail.com','pune ','98200-11111','1,200','2026-01-31 18:45:00'),
  (2,'ravi@mail.com','DELHI','N/A','450','2026-02-01 04:10:00'),
  (3,'meera@mail.com','',NULL,'980.50','2026-02-28 20:00:00'),
  (4,NULL,'Pune','98200 33333','abc','2026-03-01 09:30:00');
```

## NULL and three-valued logic

NULL means the value is not known. A comparison with an unknown value is itself unknown, so SQL has three truth values: true, false and unknown. `WHERE` keeps only true.

Three small functions do most of the work:

- `COALESCE(a, b, c)` returns the first value that is not NULL.
- `NULLIF(a, b)` returns NULL if the two are equal, otherwise `a`. It turns fake values such as `''` or `'N/A'` into real NULLs.
- `IS DISTINCT FROM` compares two values and treats NULL as an ordinary value. Use it to detect changes. (Supported by PostgreSQL, Snowflake, BigQuery, recent SQLite and recent Spark; Spark also has `<=>` for NULL-safe equality.)

```sql
SELECT id,
       city,
       NULLIF(TRIM(city), '')                      AS city_or_null,
       COALESCE(NULLIF(TRIM(city), ''), 'unknown') AS city_label,
       'City: ' || NULLIF(TRIM(city), '')          AS joined_text
FROM raw_orders;
```

```output
id  city   city_or_null  city_label  joined_text
--  -----  ------------  ----------  -----------
1   pune   pune          pune        City: pune
2   DELHI  DELHI         DELHI       City: DELHI
3          NULL          unknown     NULL
4   Pune   Pune          Pune        City: Pune
```

In row 3, joining text to NULL with `||` gave NULL, not `'City: '`. That one surprise empties many "full name" columns when the middle name is missing.

> **Warning:** Do not replace NULL with 0 or `'unknown'` in your cleaned base tables. You destroy the difference between "zero" and "we do not know". Do it at the last step, for display.

## Cleaning text

Work from the inside out: trim the edges, unify upper and lower case, then remove noise.

```sql
SELECT id,
       LOWER(TRIM(email)) AS email,
       UPPER(TRIM(city))  AS city,
       REPLACE(REPLACE(NULLIF(phone, 'N/A'), '-', ''), ' ', '') AS phone,
       SUBSTR(LOWER(TRIM(email)), INSTR(LOWER(TRIM(email)), '@') + 1) AS domain
FROM raw_orders;
```

```output
id  email           city   phone       domain
--  --------------  -----  ----------  --------
1   asha@mail.com   PUNE   9820011111  mail.com
2   ravi@mail.com   DELHI  NULL        mail.com
3   meera@mail.com         NULL        mail.com
4   NULL            PUNE   9820033333  NULL
```

Names differ a little between databases. Splitting text is `SPLIT_PART(x, '@', 2)` in PostgreSQL, Snowflake and Spark, and `SPLIT(x, '@')[SAFE_OFFSET(1)]` in BigQuery. Patterns use regular expressions, such as `REGEXP_REPLACE(phone, '[^0-9]', '', 'g')` in PostgreSQL. In Snowflake, BigQuery and Spark all matches are replaced without the `'g'`.

`TRIM` normally removes only spaces, not tabs, line breaks or the non-breaking spaces that arrive from web pages. If a value looks right but does not match, print its length.

## Text to numbers, safely

A plain `CAST('abc' AS INTEGER)` stops the whole query in PostgreSQL, Snowflake and BigQuery, and in Spark 4 with its default settings. One bad row then blocks a million good ones. The "try" versions give NULL instead: `TRY_CAST` in Snowflake and Spark, `SAFE_CAST` in BigQuery.

But a silent NULL is also dangerous. So **keep the original and flag the failure**. SQLite has no `TRY_CAST`, and even turns `'abc'` into 0, so here we test the text with a pattern first:

```sql
SELECT id, amount AS raw_amount,
       CASE WHEN REPLACE(amount, ',', '') NOT GLOB '*[^0-9.]*'
            THEN CAST(REPLACE(amount, ',', '') AS REAL) END AS amount,
       CASE WHEN REPLACE(amount, ',', '') GLOB '*[^0-9.]*'
            THEN 'bad amount' END AS problem
FROM raw_orders;
```

```output
id  raw_amount  amount  problem
--  ----------  ------  ----------
1   1,200       1200.0  NULL
2   450         450.0   NULL
3   980.50      980.5   NULL
4   abc         NULL    bad amount
```

The pattern is deliberately simple. A real one must also handle minus signs, empty text and two decimal points. A regular expression does that better where the database has one.

```flow
{"title":"Never lose a bad row","nodes":[{"id":"raw","label":"Raw table","col":0,"row":0,"detail":"Every column is text, exactly as it arrived. You can always start again from here."},{"id":"clean","label":"Clean and convert","col":1,"row":0,"detail":"TRIM, NULLIF, safe casts. Nothing is dropped in this step."},{"id":"ok","label":"Valid rows","col":2,"row":0,"detail":"Correct types. Reports read from here."},{"id":"bad","label":"Rejected rows","col":2,"row":1,"detail":"The original value and the reason. Someone can fix the source."},{"id":"count","label":"Row count check","col":3,"row":0,"detail":"Raw rows must equal valid plus rejected rows."}],"edges":[["raw","clean"],["clean","ok","passes"],["clean","bad","fails"],["ok","count"],["bad","count"]]}
```

## Dates

Use a real `DATE` or `TIMESTAMP` type whenever the database has one. SQLite has none and stores ISO text (`2026-01-31`), which at least sorts correctly. Text such as `31/01/2026` does not, and `03/04/2026` is ambiguous: 3 April or 4 March?

Three operations cover most needs: cut a date down to a period, add time, and find a difference.

```sql
SELECT id,
       date(created_utc)                         AS day,
       date(created_utc, 'start of month')       AS month_start,
       date(created_utc, '+30 days')             AS due_on,
       CAST(julianday('2026-03-10') - julianday(date(created_utc)) AS INTEGER) AS age_days
FROM raw_orders;
```

```output
id  day         month_start  due_on      age_days
--  ----------  -----------  ----------  --------
1   2026-01-31  2026-01-01   2026-03-02  38
2   2026-02-01  2026-02-01   2026-03-03  37
3   2026-02-28  2026-02-01   2026-03-30  10
4   2026-03-01  2026-03-01   2026-03-31  9
```

| Task | PostgreSQL | Snowflake | BigQuery | Spark SQL |
|---|---|---|---|---|
| Start of month | `date_trunc('month', d)` | `DATE_TRUNC('month', d)` | `DATE_TRUNC(d, MONTH)` | `trunc(d, 'MM')` |
| Add 7 days | `d + 7` | `DATEADD(day, 7, d)` | `DATE_ADD(d, INTERVAL 7 DAY)` | `date_add(d, 7)` |
| Days between | `d2 - d1` | `DATEDIFF(day, d1, d2)` | `DATE_DIFF(d2, d1, DAY)` | `datediff(d2, d1)` |

Notice that the argument order changes. A swapped order gives a negative number, not an error.

In Snowflake and BigQuery, a difference in *months* counts the month boundaries crossed. From 31 January to 1 February is one month, though only one day passed. Do not use it for ages or contract lengths. Weeks also differ: PostgreSQL starts them on Monday, and BigQuery's `WEEK` on Sunday (use `ISOWEEK` for Monday).

## Time zones

A timestamp marks an instant. A *day* only exists in a place. Order 1 was made at 18:45 UTC on 31 January. In India, 5 hours 30 minutes ahead, it was already 1 February.

```sql
SELECT id, created_utc,
       date(created_utc)                              AS utc_day,
       date(created_utc, '+5 hours', '+30 minutes')   AS india_day
FROM raw_orders
WHERE id IN (1, 3);
```

```output
id  created_utc          utc_day     india_day
--  -------------------  ----------  ----------
1   2026-01-31 18:45:00  2026-01-31  2026-02-01
3   2026-02-28 20:00:00  2026-02-28  2026-03-01
```

Both orders move to another day *and* another month, so the January revenue differs between the two reports. Neither is a bug; the definition was never agreed.

The rule: **store UTC, convert at the end, and write down which zone a "day" belongs to.** India has a fixed offset, but many countries change their clocks. So use zone names such as `Asia/Kolkata`, never a hard-coded number. In PostgreSQL that is `created_at AT TIME ZONE 'Asia/Kolkata'` on a `timestamptz` column; Snowflake has `CONVERT_TIMEZONE`, and BigQuery `DATE(ts, 'Asia/Kolkata')`.

## In production

- **Load raw data as text first**, then convert in a second step. The load does not fail on a strange value, and you can repeat the conversion.
- **Agree on standards once**: emails lower case, countries as ISO codes, timestamps in UTC. Put the rules in one shared place, not in every query.
- **Measure rejects.** One bad amount in a million is normal. Ten percent means the partner changed their format. Alert on the share.
- **Do not wrap a partition column in a function inside `WHERE`.** Convert the *limits* instead: `created_utc >= '2026-01-31 18:30' AND created_utc < '2026-02-01 18:30'` is the Indian day of 1 February, and can still skip data.
- **Sorting of NULLs differs.** Ascending order puts NULLs last in PostgreSQL and Snowflake, and first in BigQuery, Spark and SQLite. Write `NULLS LAST` when it matters.

## Common mistakes

- **Two rows for one city after grouping.** Different case or a trailing space. Clean before `GROUP BY`.
- **A joined text column is empty.** One part was NULL. Wrap the parts in `COALESCE(x, '')`.
- **The last day of the month is missing.** `BETWEEN` with a date as the end stops at midnight. Use `< next day`.
- **Daily totals disagree with the business by a few percent.** The day was cut in UTC. Convert to the business zone first.
- **"Changed" rows are missed.** `old <> new` is unknown if either side is NULL. Use `IS DISTINCT FROM`.
- **Division by zero stops the job.** Write `a / NULLIF(b, 0)`, which gives NULL instead.

## Practice

```exercise
{"task":"Count the orders per clean city. Different case and spaces must not create extra groups, and an empty city must appear as `unknown`.","hint":"Build the clean value with TRIM, UPPER and NULLIF in a CTE, then group by it.","solution":"WITH cleaned AS (\n  SELECT id, COALESCE(NULLIF(UPPER(TRIM(city)), ''), 'unknown') AS clean_city\n  FROM raw_orders\n)\nSELECT clean_city, COUNT(*) AS orders\nFROM cleaned\nGROUP BY clean_city\nORDER BY orders DESC, clean_city;\n\n-- Output:\n-- clean_city  orders\n-- ----------  ------\n-- PUNE        2\n-- DELHI       1\n-- unknown     1","lang":"sql"}
```

```exercise
{"task":"Count orders per month in **Indian** time. Compare with the months in UTC.","hint":"In SQLite, `strftime('%Y-%m', created_utc, '+5 hours', '+30 minutes')` gives the Indian month.","solution":"SELECT 'utc' AS zone, strftime('%Y-%m', created_utc) AS month, COUNT(*) AS orders\nFROM raw_orders GROUP BY month\nUNION ALL\nSELECT 'india', strftime('%Y-%m', created_utc, '+5 hours', '+30 minutes') AS month, COUNT(*)\nFROM raw_orders GROUP BY month\nORDER BY zone, month;\n\n-- Output:\n-- zone   month    orders\n-- -----  -------  ------\n-- india  2026-02  2\n-- india  2026-03  2\n-- utc    2026-01  1\n-- utc    2026-02  2\n-- utc    2026-03  1","lang":"sql"}
```

```exercise
{"task":"Write one row with data quality numbers: total rows, missing emails, missing phones (count `N/A` as missing) and the percentage of missing phones.","hint":"`COUNT(*) - COUNT(x)` gives the number of NULLs in x.","solution":"SELECT COUNT(*) AS total_rows,\n       COUNT(*) - COUNT(email) AS missing_email,\n       COUNT(*) - COUNT(NULLIF(phone, 'N/A')) AS missing_phone,\n       ROUND(100.0 * (COUNT(*) - COUNT(NULLIF(phone, 'N/A'))) / COUNT(*), 1) AS missing_phone_pct\nFROM raw_orders;\n\n-- Output:\n-- total_rows  missing_email  missing_phone  missing_phone_pct\n-- ----------  -------------  -------------  -----------------\n-- 4           1              2              50.0","lang":"sql"}
```

```exercise
{"task":"Show the last day of the month for each order date.","hint":"Go to the start of the month, add one month, take away one day.","solution":"SELECT id, date(created_utc) AS day,\n       date(created_utc, 'start of month', '+1 month', '-1 day') AS month_end\nFROM raw_orders;\n\n-- Output:\n-- id  day         month_end\n-- --  ----------  ----------\n-- 1   2026-01-31  2026-01-31\n-- 2   2026-02-01  2026-02-28\n-- 3   2026-02-28  2026-02-28\n-- 4   2026-03-01  2026-03-31","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"What does `NULLIF(TRIM(x), '')` do with `'   '`?","options":["Returns an empty string","Returns NULL","Returns three spaces"],"answer":1,"why":"TRIM makes it empty, and NULLIF turns the empty string into NULL."},{"q":"Where should you replace a missing amount with 0?","options":["When loading the raw table","In the cleaned base table","In the final report, if the business agrees"],"answer":2,"why":"Earlier replacement destroys the information that the value was unknown, and changes averages for everybody."},{"q":"An event happened at 20:00 UTC on 28 February 2026. On which date was it in India (UTC+5:30)?","options":["1 March","28 February","29 February"],"answer":0,"why":"20:00 plus 5:30 is 01:30 the next day, and 2026 is not a leap year."},{"q":"Which condition finds every changed row, including a change from NULL to a value?","options":["`old <> new`","`old IS DISTINCT FROM new`","`NOT (old = new)`"],"answer":1,"why":"The other two are unknown when one side is NULL, so WHERE drops those rows."},{"q":"Why test or safe-cast text before converting it to a number?","options":["A plain cast can stop the whole query because of one bad row","Plain casts are always slower","Numbers cannot be NULL"],"answer":0,"why":"Most warehouses raise an error on bad text. Speed is not the reason, and numbers can be NULL."}]
```

```cards
[{"q":"What does COALESCE do?","a":"Returns the first argument that is not NULL."},{"q":"What does NULLIF(a, b) do?","a":"Returns NULL when a equals b, otherwise a."},{"q":"What are the three truth values in SQL?","a":"True, false and unknown. WHERE keeps only true."},{"q":"Safe cast names in Snowflake, BigQuery and Spark?","a":"`TRY_CAST`, `SAFE_CAST`, `try_cast`."},{"q":"The time zone rule for pipelines?","a":"Store UTC, convert at the end with a named zone, and document which zone defines a day."},{"q":"How do you avoid division by zero?","a":"`a / NULLIF(b, 0)`."},{"q":"What does \"months between\" count in Snowflake and BigQuery?","a":"Month boundaries crossed, not full months passed."},{"q":"What should happen to a row that fails cleaning?","a":"Keep the original value and the reason in a reject table, and count it."}]
```

## Sources

- [PostgreSQL: date and time functions](https://www.postgresql.org/docs/current/functions-datetime.html)
- [PostgreSQL: string functions](https://www.postgresql.org/docs/current/functions-string.html)
- [SQLite: date and time functions](https://www.sqlite.org/lang_datefunc.html)
- [Snowflake: TRIM](https://docs.snowflake.com/en/sql-reference/functions/trim)
- [Spark SQL: ANSI compliance and safe casts](https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html)
- [Spark SQL: ORDER BY and NULL order](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-orderby.html)
