---
title: Linux and the shell
level: beginner
minutes: 40
summary: Move around a Linux machine, inspect data files and logs, and write a small script that fails safely.
---

## The problem

It is 7 am and last night's load failed. The job ran on a server in a data centre. That server has no screen, no mouse and no windows. You connect to it and see a single character: `$`.

That is a **shell prompt**. The shell is a program that reads the commands you type and runs them. Somewhere behind it are a log of thousands of lines, a data file too big for a spreadsheet, and the answer.

Most servers, containers and data tools run on **Linux**, an operating system like Windows or macOS. A handful of commands is enough to find your way around, look inside files and automate small jobs.

## Getting a shell

- **Windows**: open PowerShell as administrator, run `wsl --install` and restart. This installs Ubuntu Linux inside Windows. Git Bash, which comes with Git for Windows, also runs the examples below.
- **macOS**: open Terminal. The basic commands are the same, though some options differ.
- **Linux**: open any terminal.

## Moving around

Files live in folders, which Linux calls **directories**. They form a tree that starts at `/`, called the root. A location is a **path**. An *absolute* path starts at the root, such as `/home/asha/data/orders.csv`. A *relative* path starts where you are now, such as `data/orders.csv`.

| Command | What it does |
| --- | --- |
| `pwd` | Show where you are |
| `ls -lh` | List files with readable sizes |
| `cd data` | Go into `data`; `cd ..` goes up one level |
| `mkdir -p a/b` | Make directories, including parents |
| `cp a.csv b.csv` | Copy |
| `mv a.csv old/` | Move or rename |
| `rm a.csv` | Delete, with no recycle bin |
| `man ls` | Read the manual; press `q` to leave |

Linux treats `Orders.csv` and `orders.csv` as different files. Press Tab to complete a name instead of typing it.

> **Warning:** `rm -r folder` deletes everything inside, immediately. Run `ls` on the same path first, and read it twice.

## Looking inside files

Suppose `orders.csv` holds this:

```text
order_id,customer,city,amount,status
1001,asha,Pune,499.00,paid
1002,ravi,Delhi,1250.50,paid
1003,meera,Pune,75.00,failed
1004,asha,Pune,300.00,paid
1005,john,Mumbai,820.00,paid
1006,ravi,Delhi,60.00,failed
1007,sara,Mumbai,1500.00,paid
```

Avoid printing a huge file with `cat`, which shows everything. Look at the edges and count:

```bash
wc -l orders.csv      # how many lines?
head -n 3 orders.csv  # the first three
```

```output
8 orders.csv
order_id,customer,city,amount,status
1001,asha,Pune,499.00,paid
1002,ravi,Delhi,1250.50,paid
```

Eight lines means seven orders plus the header. For browsing, `less orders.csv` opens a viewer; press `/` to search and `q` to quit. `tail -f app.log` shows new log lines as they arrive.

To search, use `grep`:

```bash
grep -c ERROR app.log   # count matching lines
grep -n ERROR app.log   # show them with line numbers
```

```output
2
3:2026-03-02T01:00:05 ERROR connection to warehouse refused
5:2026-03-02T01:00:36 ERROR connection to warehouse refused
```

That already answers much of the 7 am question: the warehouse was refusing connections.

## Pipes: small tools joined together

The most powerful idea in the shell is the **pipe**, written `|`. It sends the output of one command into the next. Each tool does one small job.

"How many orders came from each city?"

```bash
tail -n +2 orders.csv | cut -d, -f3 | sort | uniq -c | sort -rn
```

```output
      3 Pune
      2 Mumbai
      2 Delhi
```

```steps
{"title":"What flows through the pipe","steps":[{"title":"tail -n +2","text":"Print from line 2 onwards, which skips the header.","code":"1001,asha,Pune,499.00,paid\n1002,ravi,Delhi,1250.50,paid\n..."},{"title":"cut -d, -f3","text":"Split each line at commas and keep field 3, the city.","code":"Pune\nDelhi\nPune\nPune\nMumbai\nDelhi\nMumbai"},{"title":"sort","text":"Put equal values next to each other. `uniq` only notices repeats that are neighbours.","code":"Delhi\nDelhi\nMumbai\nMumbai\nPune\nPune\nPune"},{"title":"uniq -c","text":"Collapse neighbours and count them.","code":"2 Delhi\n2 Mumbai\n3 Pune"},{"title":"sort -rn","text":"Sort as numbers (`n`), largest first (`r`).","code":"3 Pune\n2 Mumbai\n2 Delhi"}]}
```

`awk` goes further and can calculate. This adds up paid amounts per city:

```bash
awk -F, 'NR > 1 && $5 == "paid" { total[$3] += $4 } END { for (c in total) printf "%s %.2f\n", c, total[c] }' orders.csv | sort
```

```output
Delhi 1250.50
Mumbai 2320.00
Pune 799.00
```

`NR` is the line number, `$3` is the third field, and `END` runs after the last line. These commands split at every comma, so they break when a value contains one, as in `"Pune, India"`. For such files use Python's `csv` module.

You can also redirect output: `>` writes to a file and replaces it, `>>` adds to the end, and `2>` captures error messages, which travel separately from normal output.

## Permissions and processes

`ls -l` shows something like `-rw-r--r--`. After the first character come three groups of three: what the **owner**, the **group** and **everyone else** may do. `r` is read, `w` is write and `x` is execute (run). `chmod u+x load.sh` lets the owner run a script. `chmod 600 key.pem` makes a private key readable only by you.

A running program is a **process** with a number, its PID. `ps aux | grep load` finds one, `kill 4321` asks it to stop, and `kill -9 4321` forces it. Try the polite form first, so that it can clean up. `df -h` shows free disk space; a full disk is a common cause of failed jobs.

An **environment variable** is a named value that programs can read. `export DB_HOST=localhost` sets one for this session, and `echo "$DB_HOST"` prints it. Pipelines use them for settings that differ between test and production.

## A script that fails safely

A **script** is a file of commands. Every program ends with an **exit code**: 0 means success, anything else means failure. Schedulers read it to decide whether your job worked, so getting it right matters.

Save this as `check_file.sh`:

```bash
#!/usr/bin/env bash
set -euo pipefail

file="${1:?usage: check_file.sh FILE}"

if [[ ! -s "$file" ]]; then
  echo "ERROR: $file is missing or empty" >&2
  exit 1
fi

rows=$(( $(wc -l < "$file") - 1 ))
echo "OK: $file has $rows data rows"
```

Then try a good and a missing file. `$?` holds the last exit code:

```bash
bash check_file.sh orders.csv;  echo "exit code: $?"
bash check_file.sh missing.csv; echo "exit code: $?"
```

```output
OK: orders.csv has 7 data rows
exit code: 0
ERROR: missing.csv is missing or empty
exit code: 1
```

The line `set -euo pipefail` is worth memorising. `-e` stops the script at most failed commands, `-u` treats an unset variable as an error, and `pipefail` makes a pipe fail if any part of it fails. Without the last one, a pipe reports only its final command:

```bash
false | true; echo "without pipefail: $?"
set -o pipefail
false | true; echo "with pipefail: $?"
```

```output
without pipefail: 0
with pipefail: 1
```

## In production

- You often reach servers with **SSH**: `ssh asha@server.example.com`. It encrypts the connection and can use a key file instead of a password.
- **cron** runs commands on a schedule. The entry `0 2 * * * /opt/jobs/load.sh` runs daily at 02:00, normally in the server's time zone. Cron starts with very few environment variables, so use full paths.
- Once jobs depend on one another, teams move from cron to an orchestrator. See [Why orchestration](#/07-orchestration-quality/01-why-orchestration).
- Keep shell scripts short. When you need real data structures, retries or tests, switch to Python.
- Never put a password directly in a command. It can stay in your shell history and be visible in the process list.

## Common mistakes

- **Using `>` when you meant `>>`.** Symptom: the log holds only the last run. Fix: append with `>>`.
- **Leaving variables unquoted.** Symptom: a file called `march orders.csv` is treated as two files. Fix: write `"$file"` with quotes.
- **Using `uniq` without `sort`.** Symptom: the same city appears several times in the counts. Fix: sort first.
- **Hiding failures.** Symptom: the scheduler shows green but no data arrived. Fix: use `set -euo pipefail` and check the exit code.
- **Saving scripts with Windows line endings.** Symptom: errors mentioning `\r` or "bad interpreter". Fix: save with Linux line endings (LF).

## Practice

```exercise
{"task":"Using `orders.csv`, print the names of customers who have at least one failed order. Each name should appear once.","hint":"Filter field 5 with `awk`, print field 2, then remove repeats with `sort -u`.","solution":"awk -F, 'NR > 1 && $5 == \"failed\" { print $2 }' orders.csv | sort -u\n\n# meera\n# ravi","lang":"bash"}
```

```exercise
{"task":"Extend `check_file.sh` so it also fails, with a clear message, when the file has a header but no data rows.","hint":"You already calculate `rows`. Compare numbers inside `(( ))`.","solution":"# add this just before the last echo\nif (( rows < 1 )); then\n  echo \"ERROR: $file has no data rows\" >&2\n  exit 1\nfi","lang":"bash"}
```

## Check yourself

```quiz
[{"q":"What does an exit code of 0 mean?","options":["The command failed","The command succeeded","The command printed nothing"],"answer":1,"why":"Zero is success and any other number is failure. It feels backwards if you think of 0 as false."},{"q":"Why does `sort` come before `uniq -c`?","options":["`uniq` only merges repeats that are next to each other","`uniq` cannot read unsorted files at all","It makes the output prettier"],"answer":0,"why":"`uniq` compares neighbouring lines. It runs on unsorted input without an error, which is why the mistake is easy to miss."},{"q":"Which command is best for the end of a 20 GB log?","options":["`cat app.log`","Opening it in a spreadsheet","`tail -n 50 app.log`"],"answer":2,"why":"`tail` shows only the end. `cat` would push all 20 GB to your screen."},{"q":"A script contains `extract | gzip > out.gz`. The extract fails, but the script reports success. What fixes it?","options":["Use `>>` instead of `>`","Run it as administrator","Add `chmod +x`","Add `set -o pipefail`"],"answer":3,"why":"By default a pipe returns the exit code of its last command, and `gzip` succeeded. `pipefail` passes on the earlier failure."},{"q":"What does `chmod 600 key.pem` do?","options":["Lets only the owner read and write the file","Lets everyone read the file","Makes the file run as a program"],"answer":0,"why":"6 is read plus write for the owner; the zeros give group and others nothing."}]
```

```cards
[{"q":"What does the pipe `|` do?","a":"Sends the output of one command into the next as its input."},{"q":"`>` versus `>>`?","a":"`>` replaces the file. `>>` adds to the end."},{"q":"What does `grep -n ERROR app.log` show?","a":"Every line containing ERROR, with its line number."},{"q":"What does `set -euo pipefail` do?","a":"Stops on most errors, rejects unset variables, and makes a pipe fail if any part fails."},{"q":"Absolute versus relative path?","a":"Absolute starts at `/`. Relative starts in the current directory."},{"q":"How do you see free disk space?","a":"`df -h`"},{"q":"What is an environment variable?","a":"A named value that programs can read, often used for settings."}]
```

## Sources

- [GNU Bash manual](https://www.gnu.org/software/bash/manual/bash.html)
- [GNU Coreutils manual](https://www.gnu.org/software/coreutils/manual/coreutils.html)
- [Microsoft: Install WSL](https://learn.microsoft.com/en-us/windows/wsl/install)
