# DataMetro

**Learn data engineering from zero to professional level, one stop at a time.**

DataMetro is an interactive course drawn as a metro map: 14 lines, 149 lessons. Each line is a
subject and each stop is a lesson.

### [Open the course →](https://thevamsikrishna.github.io/datametro/)

No account and nothing to install. To use it offline, download this repository and open `index.html`.

## What you'll learn

| Stage | Lines | Lessons |
|---|---|---|
| **Basics** | Foundations · SQL · Python for data | 30 |
| **Core** | Data modeling and warehousing · Spark and Databricks · Streaming · Orchestration, quality and CI/CD | 41 |
| **Platforms** | AWS · Azure · Google Cloud · On-premises and migration | 51 |
| **Professional** | Data system design · Production support, security and governance · Projects and interviews | 27 |

Lessons are marked beginner, intermediate, advanced or pro.

## How it works

- **Map:** choose a route to follow one cloud, or see everything.
- **Lessons:** clickable diagrams, step-by-step walkthroughs, simulators, exercises with hints, and a quiz.
- **Review:** flash cards and the questions you missed come back after 1, 3, 7, 16, 35 and 90 days.
- **Search:** press `/`.

Your progress is saved only in your browser. Clearing site data removes it.

## Where to start

1. Foundations, SQL and Python
2. Data modeling, then Spark and Databricks
3. Orchestration and quality, then Streaming
4. **One** cloud: AWS, Azure or Google Cloud. Skim the others later
5. Production support, system design and on-premises
6. Projects and interviews. Start the first project early, right after Python

> Cloud exercises can cost money. Set a budget alert first, and delete what you create.

## Accuracy

Lessons were written with AI and checked against official documentation, linked under Sources in each
lesson. Cloud services change often, so check limits and prices there before you rely on them.

## Edit the course

| Task | How |
|---|---|
| Edit a lesson | Change `content/<track>/<lesson>.md` |
| Add a lesson | Add a line to `tools/plan.js`, then write the file following [AUTHORING.md](AUTHORING.md) |
| See what is done | Read [TRACKER.md](TRACKER.md), written by `node tools/tracker.js` |
| Draft lessons with Codex | `node tools/codex-write.js <track>` |

Then check and rebuild. You need Node.js 18 or later and Python, with no extra packages.

```bash
node tools/check.js            # missing parts, broken links, invalid blocks
python tools/check_code.py .   # Python and JSON that does not parse
node tools/build.js            # rebuilds the site
```

The checks cover structure, not facts.
