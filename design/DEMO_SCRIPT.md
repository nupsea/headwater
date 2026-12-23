# Demo: one wrong number, caught

Status: Ready for a first rehearsal. On 2026-12-22 every state and number below was checked with
the real server, API, and CLI, on this data with `qwen2.5:14b-instruct` as judge. The prompts
in a live Claude Code session and the clicks in the app have not been rehearsed.
Time: 10 minutes, plus 1 to 2 minutes for the local judge.

An agent writes SQL that runs and looks right, but counts some exams twice. Headwater
says so. The agent corrects it, a person certifies it, then the data breaks and the badge goes.

You need `uv`, Node.js, Claude Code, and a judge: Ollama running with the model that
Headwater is set to use, or another provider (see the main README). Without a judge nothing
can be certified.

## 1. Set up

Everything goes in a new folder. Your own Headwater data is not touched. Run this from the
repository root, and keep using the same terminal:

```bash
export DEMO=$(mktemp -d) REPO=$PWD
export HEADWATER_DATA_DIR=$DEMO/store
cp -R data/radiology "$DEMO/radiology"
cd headwater && uv sync --extra mcp

uv run hw2 discover --source "$DEMO/radiology" --name radiology
uv run hw2 project frame --project-id radiology --source radiology \
  --name Radiology --goal "Plan imaging capacity by weekday"
uv run hw2 resource add --project-id radiology --path "$DEMO/radiology/dictionary.md" --lock

mkdir "$DEMO/agent" && cd "$DEMO/agent"
claude mcp add headwater -e HEADWATER_DATA_DIR="$HEADWATER_DATA_DIR" -- \
  uv run --directory "$REPO/headwater" hw2 mcp
claude mcp list        # headwater ... Connected
```

Start the app in a second terminal, from the repository root, with the same data folder
(print it with `echo $HEADWATER_DATA_DIR`):

```bash
cd headwater && HEADWATER_DATA_DIR=<the path> make app        # http://localhost:3000
```

## 2. The agent's first query is wrong

Start `claude` in `$DEMO/agent` and paste:

> Use headwater, project radiology. Verify this query with dry_run=false and tell me if I can
> use the result: SELECT c.week_day_of_arrival, SUM(c.exam_count) AS exams FROM cases c JOIN
> exams e ON c.case_id = e.case_id GROUP BY 1

Expected: **draft**, with one blocker: *the join repeats rows, so values count more than once:
SUM(cases.exam_count)*.

Say: "It runs, it returns seven weekdays, and it says 636 exams on Monday. The real number is
558. Nothing in the result looks wrong."

## 3. The agent corrects it

> Fix the query and verify it again.

Expected: a query with no join, such as
`SELECT week_day_of_arrival, SUM(exam_count) AS exams FROM cases GROUP BY 1`. Every check
passes. It is still **draft**, because no judge has reviewed it.

## 4. A person certifies it

1. In the app, open **Query**, paste the corrected SQL, and run it.
2. Press **+ Track as insight** and add it to the Radiology project as "How many exams arrive on each weekday?".
3. Open the project, then **Answer**, and press **Run certification**. This takes 1 to 2
   minutes with a local model.
4. Ask the agent: *What is the certification status of project radiology?*

Expected: **certified**, in the app and from the agent. Read the definition aloud: it does not
mean that the answer is true.

A local model can withhold its approval. If it does, show the reason and press **Re-run
certification**.

## 5. The data breaks

In the first terminal. The script changes only the copy, and refuses files in the repository:

```bash
cd "$REPO/headwater"
python3 ../tools/demo_drift.py "$DEMO/radiology/cases.csv" exam_count
uv run hw2 discover --source "$DEMO/radiology" --name radiology
```

Ask the agent for the status again. Expected: `up_to_date` is false, with a warning not to rely
on a certified state. Then:

```bash
uv run hw2 certify --project-id radiology
```

Expected: *null rate increased from 0% to 60%*, and the question is **DEMOTED**. The app and
the agent both show it as no longer certified, with the reason.

Say: "The SQL did not change, and it still runs. Without this, the chart would show less than
half of the exams, and nobody would know."

## 6. Clean up

Stop the app with Ctrl+C. Run `claude mcp remove headwater` in `$DEMO/agent`. Everything else is in
the folder `$DEMO`.
