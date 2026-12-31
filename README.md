# DataMetro

Learn data engineering from zero to professional level: 14 tracks and 149 lessons on SQL, Python, modeling,
Spark, streaming, orchestration, AWS, Azure, Google Cloud, on-premises, system design, production support and
interviews.

## Start

**Online:** https://thevamsikrishna.github.io/datametro/

**Offline:** download the repo and open `index.html` in a browser. There is nothing to install.

- **Map**: each line is a subject, each stop a lesson. Choose a route to follow one cloud, or everything.
- **Lessons**: clickable diagrams, step-by-step walkthroughs, simulators, exercises with hints, and a quiz.
- **Review**: flash cards from finished lessons, and quiz questions you missed, come back after 1, 3, 7, 16, 35 and 90 days.
- **Search**: press `/`.

Progress is saved in that browser only. Clearing site data removes it.

## Order to study

1. Foundations, SQL, Python
2. Data modeling and warehousing, then Spark and Databricks
3. Orchestration and quality, then Streaming
4. **One** cloud first: AWS, Azure or Google Cloud. Skim the others later.
5. Production support, system design, on-premises
6. Projects and interviews. Start the first project early, right after Python.

Cloud exercises can cost money. Set a budget alert first and delete what you create.

## Change something

| Task | How |
|---|---|
| Edit a lesson | Change `content/<track>/<lesson>.md`, then run the commands below |
| Add a lesson | Add a line to `tools/plan.js`, write the file following [AUTHORING.md](AUTHORING.md) |
| See what is done | [TRACKER.md](TRACKER.md), written by `node tools/tracker.js` |
| Draft lessons with Codex | `node tools/codex-write.js <track>` |

```bash
node tools/check.js     # finds missing parts, broken links and invalid blocks
python tools/check_code.py .   # finds Python and JSON that does not parse
node tools/build.js     # rebuilds the site from the lessons
```

The tools need Node.js 18 or later and no packages.

## Accuracy

Lessons were written with AI and checked against official documentation, which each lesson links to under Sources.
Cloud services change often: check limits and prices in the linked pages before you rely on them. The checker
tests structure, not facts. If something is wrong, fix the lesson and run the commands above.
