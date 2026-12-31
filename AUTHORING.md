# How to write a lesson

The site is plain HTML and JavaScript with no packages to install. Lessons are Markdown files with a few
interactive blocks. `tools/plan.js` is the list of tracks and lessons.

## Ownership

Each track has one owner. Write **only** inside your own `content/<track>/` folders. Do not edit
`tools/`, `site/`, other tracks, `TRACKER.md` (it is generated) or this file, and do not run git.
No lesson may depend on another being finished. Link to one with `[Joins](#/02-sql/02-joins)`.

## Reader

Starts from zero and wants to work as a data engineer in any cloud. Explain each new term the first time in
plain words. Short sentences. Start from the problem, then the tool. Prefer one running example with real-looking
data (orders, payments, sensors). Teach the trade-off, not only the feature.

## File

`content/<track>/<slug>.md`, 800 to 1600 words of prose, not counting code and blocks:

    ---
    title: Joins
    level: beginner
    minutes: 25
    summary: One sentence saying what the reader can do afterwards.
    ---

Use the title and level from the plan. Then use `##` headings (no `#`). Needed, in this order:

1. `## The problem`: why this exists, with a concrete situation
2. Your own headings: the idea, how it works, worked example with code
3. `## In production`: what changes at real scale or in a team
4. `## Common mistakes`: 3 to 6 bullets, each with the symptom and the fix
5. `## Practice`: at least one `exercise` block
6. `## Check yourself`: one `quiz` block (4 to 8 questions) and one `cards` block (5 to 10 cards)
7. `## Sources`: 2 to 6 links to official documentation or primary sources you used

Every lesson also needs at least one `flow` or `steps` block where a picture helps most.

Markdown supported: `##` `###`, paragraphs, `**bold**`, `*italic*`, `` `code` ``, links, `-` and `1.` lists (one nested
level, 2 spaces), tables, `>` notes, fenced code with a language. Start a note with `**Tip:**`, `**Warning:**` or
`**Interview:**` for a coloured box. No raw HTML, images or emoji.

## Interactive blocks

Each is a fenced block whose content is **valid JSON**. Text fields may use `**bold**` and `` `code` ``.

**flow**: a clickable diagram. `col` and `row` start at 0 (at most 6 columns and 4 rows). Clicking a node shows `detail`.

    ```flow
    {"title":"Batch pipeline","nodes":[{"id":"src","label":"Orders DB","col":0,"row":0,"detail":"What it is and why it is here"},{"id":"lake","label":"Raw files","col":1,"row":0,"detail":"..."}],"edges":[["src","lake","nightly copy"]]}
    ```

**steps**: a process, one step at a time. `code` is optional.

    ```steps
    {"title":"What happens in a shuffle","steps":[{"title":"Map","text":"...","code":"optional"}]}
    ```

**quiz**: `answer` is the index of the right option. `why` explains it, including why a tempting option is wrong.
Vary the position of the right answer.

    ```quiz
    [{"q":"...","options":["...","...","..."],"answer":1,"why":"..."}]
    ```

**cards**: flash cards.

    ```cards
    [{"q":"...","a":"..."}]
    ```

**exercise**: a task with a hidden hint and solution. `lang` colours the solution.

    ```exercise
    {"task":"...","hint":"...","solution":"code or text","lang":"sql"}
    ```

**output**: put it directly after a code block. The reader predicts, then reveals it. Plain text, not JSON.

**sim**: a built-in simulator. Use one only where it fits: `joins`, `window`, `scd2`, `shuffle`, `kafka`, `dag`, `partitions`.

    ```sim
    {"name":"kafka"}
    ```

## Accuracy

- Check product behaviour, limits, names and syntax against current official documentation. If you cannot check
  something, leave it out. Mention renamed or retiring services.
- No prices: explain what is billed and link to the pricing page. No invented statistics or company stories.
- Run Python (standard library) and SQL (SQLite through `python`) examples and paste the real output. If code needs a cloud account,
  Spark or Kafka and you did not run it, do not show its output as real: say "Example output".
- Placeholders for accounts, buckets and secrets: `my-company-raw`, `123456789012`. Never a real-looking key.
- Write everything yourself. Do not copy text from documentation or books.

## Check

    node tools/check.js 02-sql

It must print `OK` for every lesson in your track.
