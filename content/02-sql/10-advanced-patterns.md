---
title: Gaps and islands, sessions and other hard patterns
level: pro
minutes: 60
summary: Solve streaks, sessions, overlapping periods, as-of lookups and fill-forward with a small set of window patterns.
---

## The problem

Some questions are easy to say and hard to write:

- "How many days in a row did each user log in?"
- "Group these clicks into visits, where 30 minutes of silence ends a visit."
- "The machine was down several times, and the reports overlap. How long was it really down?"
- "What was the exchange rate at the moment of each payment?"

A beginner exports the data and writes a loop. But the loop runs on one machine, and the data may have a billion rows. Each of these questions has a known SQL shape. Learn five shapes, and most of the hard questions you meet at work or in an interview become variations.

All of them share one trick: **mark the row where something new begins, then turn the marks into groups with a running sum.**

## The data

The runner script is in [SELECT, filter and sort](#/02-sql/01-select-filter-sort).

```sql
DROP TABLE IF EXISTS logins;
CREATE TABLE logins (user_id TEXT, day TEXT);
INSERT INTO logins VALUES
  ('asha','2026-01-01'), ('asha','2026-01-02'), ('asha','2026-01-03'),
  ('asha','2026-01-06'), ('asha','2026-01-07'),
  ('ravi','2026-01-02'), ('ravi','2026-01-04'), ('ravi','2026-01-04');

DROP TABLE IF EXISTS clicks;
CREATE TABLE clicks (user_id TEXT, at TEXT, page TEXT);
INSERT INTO clicks VALUES
  ('asha','2026-01-01 10:00:00','home'), ('asha','2026-01-01 10:10:00','shoes'),
  ('asha','2026-01-01 10:35:00','cart'), ('asha','2026-01-01 11:30:00','home'),
  ('ravi','2026-01-01 10:05:00','home'), ('ravi','2026-01-01 10:36:00','help');

DROP TABLE IF EXISTS outages;
CREATE TABLE outages (machine TEXT, started INTEGER, ended INTEGER);
INSERT INTO outages VALUES
  ('m1',0,60), ('m1',10,20), ('m1',50,80), ('m1',100,120), ('m2',5,15);
```

## Pattern 1: gaps and islands

An **island** is an unbroken run of values, and a **gap** is what lies between two islands. The neat trick: number the rows, then subtract that number from the date. While the days follow each other, both grow by one, so the difference stays the same.

```sql
WITH days AS (
  SELECT DISTINCT user_id, day FROM logins
),
numbered AS (
  SELECT user_id, day,
         ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY day) AS rn
  FROM days
)
SELECT user_id, day, rn, date(day, '-' || rn || ' days') AS island_key
FROM numbered
ORDER BY user_id, day;
```

```output
user_id  day         rn  island_key
-------  ----------  --  ----------
asha     2026-01-01  1   2025-12-31
asha     2026-01-02  2   2025-12-31
asha     2026-01-03  3   2025-12-31
asha     2026-01-06  4   2026-01-02
asha     2026-01-07  5   2026-01-02
ravi     2026-01-02  1   2026-01-01
ravi     2026-01-04  2   2026-01-02
```

Now group by that key:

```sql
WITH days AS (
  SELECT DISTINCT user_id, day FROM logins
),
numbered AS (
  SELECT user_id, day,
         date(day, '-' || ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY day) || ' days') AS island_key
  FROM days
)
SELECT user_id, MIN(day) AS first_day, MAX(day) AS last_day, COUNT(*) AS streak
FROM numbered
GROUP BY user_id, island_key
ORDER BY user_id, first_day;
```

```output
user_id  first_day   last_day    streak
-------  ----------  ----------  ------
asha     2026-01-01  2026-01-03  3
asha     2026-01-06  2026-01-07  2
ravi     2026-01-02  2026-01-02  1
ravi     2026-01-04  2026-01-04  1
```

The `DISTINCT` matters. Ravi logged in twice on 4 January, and a duplicate would break the arithmetic. In PostgreSQL the key is `day - rn::int`, in Snowflake `DATEADD(day, -rn, day)`.

## Pattern 2: sessions

The difference trick needs regular steps. Clicks come at any time, so use the general method: mark, then sum.

```steps
{"title":"From clicks to sessions","steps":[{"title":"Look back","text":"With LAG, get the time of the previous click of the same user.","code":"LAG(at) OVER (PARTITION BY user_id ORDER BY at)"},{"title":"Mark the starts","text":"A click starts a new session if there is no previous click, or if it was more than 30 minutes ago. Write 1, otherwise 0.","code":"CASE WHEN prev_at IS NULL OR minutes > 30 THEN 1 ELSE 0 END"},{"title":"Running sum","text":"Adding up the marks gives 1, 1, 1, 2, 2 ... Every row now has its session number.","code":"SUM(is_start) OVER (PARTITION BY user_id ORDER BY at ROWS UNBOUNDED PRECEDING)"},{"title":"Summarise","text":"Group by user and session number to get the start, the end and the number of clicks."}]}
```

```sql
WITH looked_back AS (
  SELECT user_id, at, page,
         LAG(at) OVER (PARTITION BY user_id ORDER BY at) AS prev_at
  FROM clicks
),
marked AS (
  SELECT *, CASE WHEN prev_at IS NULL
                   OR strftime('%s', at) - strftime('%s', prev_at) > 30 * 60
                 THEN 1 ELSE 0 END AS is_start
  FROM looked_back
),
sessions AS (
  SELECT *, SUM(is_start) OVER (PARTITION BY user_id ORDER BY at
                                ROWS UNBOUNDED PRECEDING) AS session_no
  FROM marked
)
SELECT user_id, session_no, MIN(at) AS started, COUNT(*) AS clicks,
       (strftime('%s', MAX(at)) - strftime('%s', MIN(at))) / 60 AS minutes
FROM sessions
GROUP BY user_id, session_no
ORDER BY user_id, session_no;
```

```output
user_id  session_no  started              clicks  minutes
-------  ----------  -------------------  ------  -------
asha     1           2026-01-01 10:00:00  3       35
asha     2           2026-01-01 11:30:00  1       0
ravi     1           2026-01-01 10:05:00  1       0
ravi     2           2026-01-01 10:36:00  1       0
```

`strftime('%s', ...)` gives seconds since 1970. Other databases have date difference functions. The same three steps solve "new group whenever the status changes": mark the rows where `status` differs from `LAG(status)`.

## Pattern 3: merge overlapping periods

Adding up the outages of `m1` gives 60 + 10 + 30 + 20 = 120 minutes. But the periods overlap. `LAG` is not enough here, because the second outage is *inside* the first. What matters is the latest end of **all** earlier rows, and that is a running `MAX`.

```sql
WITH marked AS (
  SELECT machine, started, ended,
         CASE WHEN started <= MAX(ended) OVER (
                PARTITION BY machine ORDER BY started, ended
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
              THEN 0 ELSE 1 END AS is_start
  FROM outages
),
grouped AS (
  SELECT *, SUM(is_start) OVER (PARTITION BY machine ORDER BY started, ended
                                ROWS UNBOUNDED PRECEDING) AS grp
  FROM marked
)
SELECT machine, MIN(started) AS started, MAX(ended) AS ended,
       MAX(ended) - MIN(started) AS minutes
FROM grouped
GROUP BY machine, grp
ORDER BY machine, started;
```

```output
machine  started  ended  minutes
-------  -------  -----  -------
m1       0        80     80
m1       100      120    20
m2       5        15     10
```

The machine was really down for 80 + 20 = 100 minutes. For the first row the running maximum is NULL, the comparison is unknown, and `ELSE 1` marks a start, just as we want.

## Pattern 4: as-of lookup

Rates change at certain times. For each payment you want the *latest rate at or before* the payment. A plain join on time finds nothing, because the times do not match exactly.

```sql
DROP TABLE IF EXISTS rates;
CREATE TABLE rates (currency TEXT, valid_from TEXT, rate REAL);
INSERT INTO rates VALUES ('USD','2026-01-01',90.0), ('USD','2026-01-05',91.5), ('EUR','2026-01-01',98.0);
DROP TABLE IF EXISTS pay;
CREATE TABLE pay (id INTEGER, currency TEXT, day TEXT, amount INTEGER);
INSERT INTO pay VALUES (1,'USD','2026-01-04',10), (2,'USD','2026-01-05',10), (3,'EUR','2026-01-09',10), (4,'GBP','2026-01-09',10);

WITH periods AS (
  SELECT currency, rate, valid_from,
         LEAD(valid_from, 1, '9999-12-31') OVER (PARTITION BY currency ORDER BY valid_from) AS valid_to
  FROM rates
)
SELECT p.id, p.currency, p.day, r.rate, p.amount * r.rate AS amount_inr
FROM pay AS p
LEFT JOIN periods AS r
  ON r.currency = p.currency AND p.day >= r.valid_from AND p.day < r.valid_to
ORDER BY p.id;
```

```output
id  currency  day         rate  amount_inr
--  --------  ----------  ----  ----------
1   USD       2026-01-04  90.0  900.0
2   USD       2026-01-05  91.5  915.0
3   EUR       2026-01-09  98.0  980.0
4   GBP       2026-01-09  NULL  NULL
```

`LEAD` turns points in time into periods. Because the periods never overlap, each payment matches at most one. Snowflake has `ASOF JOIN` for this. The periods are also how you read a [slowly changing dimension](#/04-modeling-warehousing/04-slowly-changing-dimensions).

## Pattern 5: fill forward

A sensor sends a value only when it changes, and the rows between are NULL. You want the last known value. Snowflake, BigQuery and Spark can do `LAST_VALUE(x IGNORE NULLS)` in some form. The portable way uses the same trick once more: `COUNT(x)` as a running count goes up only at real values, so it makes groups.

```sql
WITH sensor(t, temp) AS (
  VALUES (1, 20), (2, NULL), (3, NULL), (4, 23), (5, NULL)
),
grouped AS (
  SELECT t, temp, COUNT(temp) OVER (ORDER BY t ROWS UNBOUNDED PRECEDING) AS grp
  FROM sensor
)
SELECT t, temp, MAX(temp) OVER (PARTITION BY grp) AS filled
FROM grouped
ORDER BY t;
```

```output
t  temp  filled
-  ----  ------
1  20    20
2  NULL  20
3  NULL  20
4  23    23
5  NULL  23
```

```flow
{"title":"Which pattern do I need?","nodes":[{"id":"q","label":"The question","col":0,"row":1,"detail":"Say in one sentence when a new group begins. That sentence is your CASE."},{"id":"s","label":"Days in a row","col":1,"row":0,"detail":"Even steps: date minus row number is constant."},{"id":"g","label":"Pause or change","col":1,"row":1,"detail":"Compare with LAG, mark 1, running sum."},{"id":"o","label":"Overlapping periods","col":1,"row":2,"detail":"Compare the start with the running MAX of earlier ends."},{"id":"v","label":"Value at a moment","col":1,"row":3,"detail":"LEAD makes periods, then a range join or ASOF JOIN."},{"id":"r","label":"Group and summarise","col":2,"row":1,"detail":"All of the first three end with GROUP BY entity and group number."}],"edges":[["q","s"],["q","g"],["q","o"],["q","v"],["s","r"],["g","r"],["o","r"]]}
```

## In production

- **Sessions cross midnight.** If you process one day at a time, a visit from 23:50 to 00:10 is cut in two. Read some extra hours from the day before and rebuild the last open sessions.
- **Late events change old sessions.** Decide how many days you recalculate, and use stable session ids, such as user plus start time, not only a number.
- **One user can break the job.** A bot with 50 million clicks is one huge window partition. Filter bots first.
- **Range joins are expensive.** An as-of join without an equality condition compares everything with everything. Always include an equal key such as the currency.
- **Test with tiny, nasty data**: one row, duplicates, equal times, a period inside another, a gap of exactly 30 minutes.

> **Interview:** Say the plan before you type: "LAG, flag, running sum, group." Even with a small syntax error, you have shown that you know the pattern.

## Common mistakes

- **A streak is split or too short.** There are duplicate days. Use `DISTINCT` first.
- **Two clicks at the same second land in odd sessions.** The order is not unique. Add an event id to `ORDER BY`.
- **Overlaps are merged wrongly.** You compared only with the previous row. Use the running `MAX`.
- **A payment gets two rates.** The periods touch on both sides. Use `>=` for the start and `<` for the end.
- **Users with no activity are missing.** Start from a list of users or a calendar and use a left join.

## Practice

```exercise
{"task":"Show the longest streak for each user.","hint":"Use the island query as a CTE and take the `MAX` of the streak per user.","solution":"WITH days AS (SELECT DISTINCT user_id, day FROM logins),\nnumbered AS (\n  SELECT user_id, day,\n         date(day, '-' || ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY day) || ' days') AS k\n  FROM days\n),\nstreaks AS (\n  SELECT user_id, COUNT(*) AS streak FROM numbered GROUP BY user_id, k\n)\nSELECT user_id, MAX(streak) AS longest\nFROM streaks\nGROUP BY user_id\nORDER BY user_id;\n\n-- Output:\n-- user_id  longest\n-- -------  -------\n-- asha     3\n-- ravi     1","lang":"sql"}
```

```exercise
{"task":"List the **gaps**: for each user, the first and last missing day between two logins.","hint":"Use `LEAD(day)` to see the next login. There is a gap if it is more than one day later.","solution":"WITH days AS (SELECT DISTINCT user_id, day FROM logins),\nnexts AS (\n  SELECT user_id, day, LEAD(day) OVER (PARTITION BY user_id ORDER BY day) AS next_day\n  FROM days\n)\nSELECT user_id, date(day, '+1 day') AS gap_from, date(next_day, '-1 day') AS gap_to\nFROM nexts\nWHERE next_day > date(day, '+1 day')\nORDER BY user_id, gap_from;\n\n-- Output:\n-- user_id  gap_from    gap_to\n-- -------  ----------  ----------\n-- asha     2026-01-04  2026-01-05\n-- ravi     2026-01-03  2026-01-03","lang":"sql"}
```

```exercise
{"task":"A table of status readings repeats the same status many times. Reduce it to one row per period of unchanged status, with start and end. Readings in time order are ok, ok, down, down, ok.","hint":"Mark a start when the status differs from `LAG(status)`. The first row has no LAG, and `IS NOT` in SQLite (`IS DISTINCT FROM` elsewhere) handles NULL.","solution":"WITH readings(t, status) AS (\n  VALUES (1,'ok'), (2,'ok'), (3,'down'), (4,'down'), (5,'ok')\n),\nmarked AS (\n  SELECT t, status,\n         CASE WHEN status IS NOT LAG(status) OVER (ORDER BY t) THEN 1 ELSE 0 END AS is_start\n  FROM readings\n),\ngrouped AS (\n  SELECT *, SUM(is_start) OVER (ORDER BY t ROWS UNBOUNDED PRECEDING) AS grp FROM marked\n)\nSELECT status, MIN(t) AS from_t, MAX(t) AS to_t\nFROM grouped\nGROUP BY grp, status\nORDER BY from_t;\n\n-- Output:\n-- status  from_t  to_t\n-- ------  ------  ----\n-- ok      1       2\n-- down    3       4\n-- ok      5       5","lang":"sql"}
```

```exercise
{"task":"Build a funnel. How many users saw `home`, how many of them saw `cart` **later**, as counts in one row?","hint":"Find the first time of each step per user with conditional aggregation, then compare the times.","solution":"WITH firsts AS (\n  SELECT user_id,\n         MIN(CASE WHEN page = 'home' THEN at END) AS home_at,\n         MIN(CASE WHEN page = 'cart' THEN at END) AS cart_at\n  FROM clicks\n  GROUP BY user_id\n)\nSELECT COUNT(home_at) AS saw_home,\n       COUNT(CASE WHEN cart_at > home_at THEN 1 END) AS then_cart\nFROM firsts;\n\n-- Output:\n-- saw_home  then_cart\n-- --------  ---------\n-- 2         1","lang":"sql"}
```

## Check yourself

```quiz
[{"q":"Why is `date - row_number` constant inside a streak?","options":["Both grow by one from row to row","The row number is always 1","Dates are stored as text"],"answer":0,"why":"Consecutive days and consecutive row numbers rise together. A missing day makes the date jump ahead, and the difference changes."},{"q":"Which steps turn events into sessions?","options":["GROUP BY hour, then COUNT","LAG, flag, running SUM, GROUP BY","DISTINCT, then ORDER BY"],"answer":1,"why":"Grouping by the hour cuts visits at the full hour, which has nothing to do with pauses."},{"q":"Why does merging periods need a running MAX of the end?","options":["MAX is faster than LAG","LAG cannot read dates","An earlier long period can cover more than the row directly before"],"answer":2,"why":"If a short period lies inside a long one, the previous row's end is too small, and the merge would break."},{"q":"For an as-of lookup, the best condition for periods is:","options":["`day BETWEEN valid_from AND valid_to`","`day >= valid_from AND day < valid_to`","`day = valid_from`"],"answer":1,"why":"BETWEEN includes both ends, so a day on the border matches two periods and the payment is doubled."},{"q":"You calculate sessions separately for each date. What goes wrong?","options":["Visits across midnight are counted twice","Nothing","All sessions get the same number"],"answer":0,"why":"The first click after midnight has no previous click in that day's data, so it starts a new session."}]
```

```cards
[{"q":"What is an island?","a":"An unbroken run of rows, such as consecutive days."},{"q":"The general recipe for grouping a sequence?","a":"Compare with the previous row, mark a new start with 1, make a running sum, group by it."},{"q":"How do you merge overlapping periods?","a":"A row starts a new group only if its start is later than the running maximum of all earlier ends."},{"q":"How do you turn points in time into periods?","a":"`LEAD(valid_from)` gives the end of each period."},{"q":"Portable way to fill forward?","a":"Running `COUNT(x)` as a group number, then `MAX(x)` within the group."},{"q":"What is an as-of join?","a":"A join that takes the latest row at or before a given time."},{"q":"How do you handle sessions that cross midnight in a daily job?","a":"Read extra hours from before the day and rebuild the open sessions."}]
```

## Sources

- [PostgreSQL: window functions](https://www.postgresql.org/docs/current/functions-window.html)
- [SQLite: window functions](https://www.sqlite.org/windowfunctions.html)
- [Snowflake: ASOF JOIN](https://docs.snowflake.com/en/sql-reference/constructs/asof-join)
- [Snowflake: MATCH_RECOGNIZE for row patterns](https://docs.snowflake.com/en/sql-reference/constructs/match_recognize)
