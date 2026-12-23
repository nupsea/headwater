# Headwater

Headwater tells a data professional **whether their data can answer a business question**,
helps them produce the answer, and **re-checks that verdict when the data changes**.

You connect a source, state a goal, and Headwater proposes questions the data may be able
to answer. For each question it checks the evidence (null rates, join quality, unmapped
codes, conflicting definitions), asks you to fill the gaps only you can fill, drafts and
runs the SQL, and shows a trust state with the reasons.

It runs on your machine: a FastAPI backend, a Next.js UI, and the `hw2` command line. SQLite
holds metadata, and DuckDB runs the analysis. Status: working prototype, no external users yet.

## What "Certified" means

> Every listed check passed on source snapshot S at time T, under policy version P.
> It does **not** mean the answer is true.

One function decides this state for readiness, answers and re-checks alike. It needs all of:

- every evidence check passed, on the columns and joins read from the SQL itself, including SQL
  you promote from the query console (missing evidence is never a pass);
- the query ran and returned rows;
- the local LLM judge approved the answer.

Each change of state is kept in a history with its reasons, policy version and snapshot.
A badge that is lost shows as "Re-verify" until the answer certifies again.

## Known limits

- **One source per project.** Only the first source linked to a project is checked.
- **SQL that cannot be fully traced stays a draft**, for example `SELECT COUNT(*)` with no
  column, unknown functions, and joins on anything but column equality.
- **Accuracy is measured on planted defects only.** The [trust benchmark](headwater/bench/out/report.md)
  uses synthetic data. The false-certification rate on real data is not known.
- **New data drops the badge until the judge runs again.** After a re-ingest, even a harmless one,
  run certification again.
- **No authentication.** `make app` and `make api` listen on all network interfaces. Use them
  on a trusted network only.

## Quickstart

You need Python 3.11+, [uv](https://docs.astral.sh/uv/), and Node.js 22 for the UI.

```bash
cd headwater
uv sync
make app        # API on http://localhost:8000, UI on http://localhost:3000
```

In the UI, add a source (for example the bundled `data/sample` folder), then start a project.

### The same flow from the command line

Run from `headwater/`:

```bash
uv run hw2 discover --source ../data/sample --name sample
uv run hw2 project frame --project-id inspections --source sample \
  --name "Inspections" --goal "Analyse inspection scores over time"
uv run hw2 resolve   --project-id inspections   # gaps that need your input
uv run hw2 eda run   --project-id inspections   # evidence the readiness checks need
uv run hw2 readiness --project-id inspections   # state and checks per question
uv run hw2 answer    --project-id inspections   # draft SQL and chart specs
uv run hw2 certify   --project-id inspections   # re-check; demote what no longer passes
uv run hw2 report    --project-id inspections   # Markdown audit report
```

Other commands (`uv run hw2 <command> --help` lists the options):

| Command | Purpose |
|---|---|
| `hw2 catalog show`, `hw2 catalog set` | View and edit column descriptions, types, and locks |
| `hw2 resource add`, `hw2 resource list` | Add a data dictionary to a project, list what was added |
| `hw2 project relevance` | Recompute the relevant columns and proposed questions |
| `hw2 engine on\|off\|status` | Toggle goal-aware question generation (off by default; restart the backend) |
| `hw2 status`, `hw2 version` | Store location and project count, version |

Data is stored in `~/.headwater`. Set `HEADWATER_DATA_DIR` to use another folder.

## Use it from an AI agent

An MCP server gives an agent the same trust states as the app. For Claude Code, from the
repository root:

```bash
(cd headwater && uv sync --extra mcp)
claude mcp add headwater -- uv run --directory "$PWD/headwater" hw2 mcp
```

| Tool | What it gives |
|---|---|
| `get_context` | Goal, tables, column meanings, valid joins, open gaps |
| `verify_query` | The trust state of any SELECT, what is wrong, and how to fix it |
| `certification_status` | The state, reasons, checks, and history of each question |

The server reads a copy of the metadata and changes nothing, unless you start it with
`--record`. It never returns rows, and it hides the values of columns that look personal
(names, e-mails, identifiers, free text). That detection works on column names, types, and
patterns, so it can miss one: column names, descriptions, common values, and minimum and
maximum values of other columns do go to the agent's model provider. A new query stays
"draft" until you certify it in the app. [The demo](design/DEMO_SCRIPT.md) takes 10 minutes.

## Sources

| Status | Connectors |
|---|---|
| Supported | CSV, JSON/NDJSON, DuckDB, SQLite, PostgreSQL |
| Preview (limited validation) | MySQL, Snowflake, Redshift |

`headwater/headwater/connectors/registry.py` is the authoritative list.

## Language model (optional)

The default provider is a local [Ollama](https://ollama.com) with `qwen2.5:14b-instruct`.
Without a model, discovery, readiness, and drafting still work, but no answer can pass the
judge, so answers stay `pending`. Prompts carry column names, types, and statistics rather
than table rows; those statistics can include sample values such as a column's most common ones.

```bash
export HEADWATER_LLM_PROVIDER=none        # or: ollama, anthropic, openai_compat
export HEADWATER_LLM_API_KEY=...          # anthropic only
export HEADWATER_LLM_MODEL=...            # must match the provider
```

## API

The routes are under `/api/h2`, plus `/api/health`. With the backend running, the full
reference is at http://localhost:8000/docs.

## Development

Run from `headwater/`:

```bash
make ci          # lint, tests, benchmark, UI build
make bench       # trust benchmark only: planted defects must never certify
make test        # Python tests only
make typecheck   # pyright on the package
make help        # all targets
```

`tests/test_trust_characterization.py` pins the trust state of each question on the bundled
datasets. If a change moves a state on purpose, regenerate the files as its docstring
describes and explain the difference in the pull request.

## Layout

```
headwater/          Python project: package, tests, UI
  headwater/        connectors, profiler, analyzer, services, api, cli, reasoning, knowledge
  tests/
  ui/               Next.js app
data/               sample and radiology datasets, answer key
design/             design documents; start at design/README.md
tools/              ingestion helpers and the insight evaluation script
```
