---
title: Git and working in a team
level: beginner
minutes: 35
summary: Save your work in safe steps, share it through pull requests, and undo mistakes without panic.
---

## The problem

You have a script that loads orders. You change it, and it breaks. The old version worked, but you saved over it. A folder with `load_v2.py`, `load_final.py` and `load_final_REALLY.py` is the usual result.

Now add a colleague. You both edit the same file and email it to each other. One of you overwrites the other's fix. On Friday the sales total is wrong, and nobody can say what changed, when, or why.

**Git** solves this. It records the history of a folder of files, lets several people work at once, and shows exactly who changed each line. Almost every data team keeps its pipelines, SQL and configuration in Git.

## The idea: snapshots

A folder that Git watches is a **repository**, or repo. When you reach a good point, you save a snapshot called a **commit**. Each commit has a message, an author, a time and an ID such as `a1b2c3d`. Each commit also points to the one before it, so together they form a chain: the history.

Your work passes through four places:

```flow
{"title":"Where your changes live","nodes":[{"id":"work","label":"Working folder","col":0,"row":0,"detail":"The ordinary files you edit. Git sees that they changed, but has not saved anything yet."},{"id":"stage","label":"Staging area","col":1,"row":0,"detail":"The list of changes that will go into the next commit. It lets you commit two of five edited files and leave the rest."},{"id":"local","label":"Local repository","col":2,"row":0,"detail":"The history on your own computer. Commits are here even without internet."},{"id":"remote","label":"Remote (GitHub etc.)","col":3,"row":0,"detail":"A shared copy on a server such as GitHub, GitLab or Azure Repos. By habit it is named `origin`."}],"edges":[["work","stage","git add"],["stage","local","git commit"],["local","remote","git push"],["remote","work","git pull"]]}
```

Git is the tool. GitHub, GitLab, Bitbucket and Azure Repos are services that host repositories and add review, discussion and automation.

## Your first commits

Tell Git who you are, once per computer, then create a repo:

```bash
git config --global user.name "Asha Rao"
git config --global user.email "asha@example.com"
git config --global init.defaultBranch main

mkdir orders-pipeline && cd orders-pipeline
git init
```

Create `load.py` with one line, `print("load orders")`. Then save it:

```bash
git status                      # what has changed?
git add load.py                 # choose what goes in
git commit -m "Add order load"  # save the snapshot
git log --oneline               # see the history
```

The last command prints something like this. Your ID will be different.

```output
Example output
a1b2c3d (HEAD -> main) Add order load
```

`HEAD` means "where you are now". Run `git status` often; it also suggests what you can do next. Run `git diff` before `git add` to read your own changes line by line.

A good commit does one thing, and its message says what and why. "Skip failed payments in daily total" helps the person debugging at midnight. "Fixed stuff" does not.

## Branches: work without disturbing others

A **branch** is a movable name for a line of commits. The main one is usually called `main`, and in many teams it is what runs in production. You make changes on a separate branch and combine them when they are ready.

```bash
git switch -c fix-failed-payments   # create a branch and move to it
# ... edit load.py ...
git add load.py
git commit -m "Skip failed payments in daily total"
git push -u origin fix-failed-payments
```

`git switch` changes branch. Older guides use `git checkout`, which still works but does several unrelated jobs.

`git push` needs a remote. If you copied an existing project with `git clone`, `origin` is already set. For a repo you started yourself, create an empty one on the hosting service and link it with `git remote add origin` followed by its address.

## The pull request

You do not normally put changes into `main` yourself. You open a **pull request**, or PR (GitLab says *merge request*). It asks: "please review these commits and combine them into `main`."

```steps
{"title":"A change, from idea to production","steps":[{"title":"Update","text":"Start from the latest shared version.","code":"git switch main\ngit pull"},{"title":"Branch","text":"One branch per task, with a clear name.","code":"git switch -c add-refund-column"},{"title":"Commit","text":"Save small steps. Read your own diff first.","code":"git diff\ngit add models/orders.sql\ngit commit -m \"Add refund_amount to orders\""},{"title":"Push and open a PR","text":"Explain what changed, why, and how you tested it. For data work, include row counts before and after.","code":"git push -u origin add-refund-column"},{"title":"Checks run","text":"The hosting service can run your tests automatically. A red result usually blocks the merge."},{"title":"Review","text":"A colleague reads the change and comments. You push more commits to the same branch until it is approved."},{"title":"Merge and tidy up","text":"The change enters `main`, is released, and the branch is deleted."}]}
```

Review matters more in data work than people expect. A wrong join does not crash. It quietly doubles the revenue. A second reader is cheap protection.

## When two people change the same lines

Git merges most changes by itself. If two branches changed the same lines, it cannot know which is right, so it stops and marks the file. This is a **merge conflict**:

```text
<<<<<<< HEAD
WHERE status = 'paid'
=======
WHERE status IN ('paid', 'refunded')
>>>>>>> add-refund-column
```

The top part is your current branch and the bottom part is the incoming one. Do the following:

1. Decide what the correct code is. It may be a mix of both. Ask the other author if you are unsure.
2. Edit the file and remove all three marker lines.
3. Test it, then run `git add` and `git commit`.

If you get lost, `git merge --abort` returns you to the state before the merge. Small branches that live for a day or two rarely conflict. Branches that live for a month nearly always do.

## Undoing things

| Situation | Command | Safe on shared history? |
| --- | --- | --- |
| Throw away edits to a file that you have not staged | `git restore load.py` | Yes, but the edits are gone |
| Unstage a file but keep the edits | `git restore --staged load.py` | Yes |
| Correct the last commit, not yet pushed | `git commit --amend` | No, it rewrites the commit |
| Cancel a commit already in `main` | `git revert a1b2c3d` | Yes, it adds an opposite commit |
| Find a commit you think you lost | `git reflog` | Yes, it only looks |

The rule behind the table: **once others have your commits, do not rewrite them. Add a new commit instead.** `git revert` leaves an honest record that something was released and then withdrawn.

> **Warning:** `git reset --hard` discards uncommitted work, and `git push --force` can erase a colleague's commits. If a command contains "hard" or "force", stop and check with someone.

## In production

- **Protect `main`.** Hosting services can require a review and passing tests before a merge. Turn this on from the first day.
- **Merging can trigger a release.** An automated system tests the code and deploys it. See [CI/CD for data](#/07-orchestration-quality/08-cicd).
- **Everything goes in Git**: pipeline code, SQL, table definitions, infrastructure settings, documentation.
- **Data does not.** Git keeps every version of every file, so a repo with large data files becomes slow for everybody. Store data in cloud storage.
- **Secrets never do.** Passwords and access keys belong in a secrets service.

List what Git must ignore in a file called `.gitignore`:

```text
.env
*.csv
*.parquet
__pycache__/
.venv/
```

> **Warning:** If you commit a password and push it, deleting it in a new commit is not enough. It stays in the history. Treat it as stolen: change the password first, then clean up.

## Common mistakes

- **Running `git add .` without looking.** Symptom: a large export or a `.env` file is in the repo. Fix: read `git status` first and keep a good `.gitignore`.
- **Working directly on `main`.** Symptom: an unfinished change reaches production. Fix: use one branch per task and protect `main`.
- **Huge pull requests.** Symptom: a review takes a week, or the reviewer approves without reading. Fix: split the work into small changes.
- **Deleting markers without reading them.** Symptom: a colleague's fix vanishes after a conflict. Fix: understand both sides, then test.
- **Expecting `.gitignore` to remove a tracked file.** Symptom: the file still appears in commits. Fix: run `git rm --cached filename`, which stops tracking it but keeps your copy.

## Practice

```exercise
{"task":"Create a conflict on purpose. In a new repo, commit `config.txt` containing `retries=3`. On a branch, change it to `retries=5` and commit. On `main`, change it to `retries=10` and commit. Merge the branch and resolve the conflict to 5.","hint":"After `git merge`, open the file. You must remove the three marker lines and the line you do not want.","solution":"git init retry-demo && cd retry-demo\necho \"retries=3\" > config.txt\ngit add config.txt && git commit -m \"Add config\"\ngit switch -c more-retries\necho \"retries=5\" > config.txt\ngit commit -am \"Raise retries to 5\"\ngit switch main\necho \"retries=10\" > config.txt\ngit commit -am \"Raise retries to 10\"\ngit merge more-retries        # reports a conflict\necho \"retries=5\" > config.txt  # the resolved content\ngit add config.txt\ngit commit -m \"Merge more-retries, keep 5\"","lang":"bash"}
```

```exercise
{"task":"A commit merged to `main` an hour ago is doubling revenue. Its ID is `9f8e7d6`. What do you do, and why not rewrite the history?","hint":"Other people already have this commit.","solution":"git switch main\ngit pull\ngit switch -c revert-double-revenue\ngit revert 9f8e7d6\ngit push -u origin revert-double-revenue\n# Open an urgent pull request, merge it, then re-run the affected loads.\n# Rewriting main would break every colleague's copy and hide what happened.\n# Reverting the code does not repair data already written, so the tables need a re-run.\n# If 9f8e7d6 is a merge commit, git revert also needs -m 1.","lang":"bash"}
```

## Check yourself

```quiz
[{"q":"What does `git add` do?","options":["Uploads files to GitHub","Saves a permanent snapshot","Chooses which changes go into the next commit"],"answer":2,"why":"It moves changes to the staging area. The snapshot is made by `git commit`, and the upload by `git push`."},{"q":"A bad commit is already in the shared `main`. What is the safe way to undo it?","options":["`git revert`","`git reset --hard` and force push","Delete the repository and start again"],"answer":0,"why":"`git revert` adds a new commit that reverses the change. A reset with a force push also removes it, but rewrites history that others already have."},{"q":"You pushed a file containing a database password. What comes first?","options":["Add the file to `.gitignore`","Change the password","Delete the file in a new commit","Make the repo private"],"answer":1,"why":"Anyone who copied the repo has the password, so only changing it makes you safe. Deleting the file leaves it in the history."},{"q":"Why does Git stop with a merge conflict?","options":["The internet connection failed","The files are too large","One branch is older than the other","Both branches changed the same lines and Git cannot choose"],"answer":3,"why":"Git merges different lines automatically. The same lines need a human decision. The age of a branch raises the chance of a conflict but does not cause one."},{"q":"Where should a 3 GB orders file live?","options":["In the repo, so that everyone has it","In cloud storage, with only the code in Git","In the repo, but on its own branch"],"answer":1,"why":"Git keeps full history, so large files slow down every copy. A separate branch does not help, because it belongs to the same repo."}]
```

```cards
[{"q":"What is a commit?","a":"A saved snapshot of the project with a message, author, time and ID."},{"q":"What is a branch?","a":"A movable name for a line of commits, used to work without disturbing others."},{"q":"Git versus GitHub?","a":"Git is the version control tool. GitHub is a service that hosts Git repositories and adds review and automation."},{"q":"What is a pull request?","a":"A request to review a branch and merge it into another, usually `main`."},{"q":"Which command makes and enters a new branch?","a":"`git switch -c name`"},{"q":"`git revert` versus `git reset`?","a":"Revert adds an opposite commit and keeps history. Reset moves the branch back and can drop commits."},{"q":"What is `.gitignore` for?","a":"Listing files that Git should not start tracking, such as secrets, data and temporary files."}]
```

## Sources

- [Git reference: git switch](https://git-scm.com/docs/git-switch)
- [Git reference: git revert](https://git-scm.com/docs/git-revert)
- [Pro Git book, on the official Git site](https://git-scm.com/book/en/v2)
- [GitHub Docs: About pull requests](https://docs.github.com/en/pull-requests/collaborating-with-pull-requests/proposing-changes-to-your-work-with-pull-requests/about-pull-requests)
