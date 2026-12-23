"""End-to-end insight-quality evaluation on fresh synthetic datasets.

Generates datasets the engine has never seen (different domains, realistic
distributions, joins, flags, timestamps, empty-ish columns), runs the FULL
pipeline (ingest -> frame -> LLM question generation -> recompute: draft,
execute, readiness, findings), then grades the output structurally:

  G1  every drafted SQL executes without error
  G2  every ranking/segment result has >1 row AND variance in the measure
      (or honestly states "No variation") — never a fake "highest"
  G3  trend questions produce multi-period series, not a coverage line
  G4  chart specs exist for ranking/trend answers (bar/line)
  G5  at least one cross-table (JOIN) question per dataset
  G6  no coverage filler ("records in scope") on chart-shaped questions
  G7  no question ranks by a flag/identifier (concept grounding held)
  G8  sort direction matches the question's wording

Usage:  uv run python ../tools/eval_insights.py [--dataset ecommerce|fleet|all]
Run from headwater/ (the Python project root). Requires Ollama for question
generation; grading itself is deterministic.
"""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "headwater"))

from bench.datasets import Dataset, ecommerce, fleet  # noqa: E402

# ── Pipeline run ───────────────────────────────────────────────────────────────


def run_dataset(gen, label: str) -> list[str]:
    workdir = Path(tempfile.mkdtemp(prefix=f"hw_eval_{label}_"))
    (workdir / "hw").mkdir(parents=True, exist_ok=True)
    os.environ["HEADWATER_DATA_DIR"] = str(workdir / "hw")
    # Late imports: settings bind to the env var above.
    from headwater.core.config import get_settings

    get_settings.cache_clear()

    from headwater.core.store import HeadwaterStore
    from headwater.services.h2_pipeline import recompute_project
    from headwater.services.h2_project import frame_project, propose_relevance
    from headwater.services.h2_source import discover_and_persist, ingest_tables

    db = workdir / f"{label}.duckdb"
    data: Dataset = gen()
    data.write(db)
    meta = {
        "name": data.name,
        "goal": data.goal,
        "tables": list(data.tables),
        "rels": data.rels,
    }
    settings = get_settings()
    settings.reasoning_engine = True

    store = HeadwaterStore(Path(os.environ["HEADWATER_DATA_DIR"]) / "h2_metadata.db")
    store.init()
    discover_and_persist(str(db), store=store, source_type="duckdb", name=meta["name"])
    ingest_tables(store, meta["name"], meta["tables"])
    for ft, fc, tt, tc in meta["rels"]:
        store.insert_relationship(meta["name"], ft, fc, tt, tc, "foreign_key", 1.0, 1.0)

    pid = f"eval_{meta['name']}"
    frame_project(
        store=store, project_id=pid, source_name=meta["name"], display_name=pid,
        goal_statement=meta["goal"], selected_tables=meta["tables"], settings=settings,
    )
    propose_relevance(store=store, project_id=pid)
    recompute_project(store, pid, settings=settings)

    # Grade the answers the UI would receive (rows + findings come from
    # finalize, never the stored artifacts — those hold no raw rows).
    from headwater.services.h2_pipeline import finalize_project_answers

    final = finalize_project_answers(store, pid, settings=settings, run_judge=False)
    failures = grade(store, pid, meta, final.answers)
    store.close()
    return failures


def grade(store, pid: str, meta: dict, answers) -> list[str]:
    from headwater.services.h2_insight import _HIGH_INTENT, _LOW_INTENT

    failures: list[str] = []
    questions = {q["id"]: q for q in store.list_questions(pid)}
    print(f"\n=== {meta['name']}: {len(answers)} answers ===")
    cross_table = 0
    for a in answers:
        q = questions.get(a.question_id, {})
        title = a.question_title or ""
        sql = a.sql_text or ""
        chart = a.chart_spec or {}
        finding = a.finding_headline or ""
        needed = q.get("question", {}).get("needed_columns") or []
        tables = {c.rsplit(".", 1)[0] for c in needed if "." in c}
        cross_table += len(tables) > 1

        print(f"\n[{a.question_id.rsplit(':', 1)[-1]}] {title}")
        print(f"  cols={needed} chart={chart.get('type')} rows={a.row_count} state={a.state}")
        if finding:
            print(f"  finding: {finding} {a.finding_support}")

        if a.execution_error:
            failures.append(f"G1 {a.question_id}: SQL error: {a.execution_error}")
            continue
        ctype = chart.get("type")
        if ctype == "bar":
            y = chart.get("y")
            vals = [r.get(y) for r in a.rows if isinstance(r.get(y), (int, float))]
            if len(vals) < 2:
                failures.append(f"G2 {a.question_id}: ranking with {len(vals)} usable rows")
            elif len(set(vals)) == 1 and "No variation" not in finding:
                failures.append(f"G2 {a.question_id}: zero-variance ranking not flagged")
            if _HIGH_INTENT.search(title) and not _LOW_INTENT.search(title):
                if " ASC" in sql.split("ORDER BY")[-1]:
                    failures.append(f"G8 {a.question_id}: 'highest' question sorted ASC")
            if "records in scope" in finding:
                failures.append(f"G6 {a.question_id}: coverage filler on a ranking")
        elif ctype == "line":
            if a.row_count < 2:
                failures.append(f"G3 {a.question_id}: trend with {a.row_count} period(s)")
            if "records in scope" in finding:
                failures.append(f"G6 {a.question_id}: coverage filler on a trend")
        elif sql and a.row_count > 0 and ctype not in ("bar", "line", "table"):
            failures.append(f"G4 {a.question_id}: no chart spec for an executed answer")
        # G7: no flag/id measures
        for col, role in (q.get("question", {}).get("col_roles") or {}).items():
            name = col.rsplit(".", 1)[-1].lower()
            if role == "measure" and (name.endswith("_flag") or name.endswith("_id")):
                failures.append(f"G7 {a.question_id}: {col} used as a measure")
    if cross_table == 0:
        failures.append("G5: no cross-table question generated")
    # Breadth: a goal over a multi-table source deserves more than a couple of
    # rankings — require a minimum set and at least one temporal view.
    if len(answers) < 5:
        failures.append(f"G9: only {len(answers)} question(s) — expected >= 5")
    if not any((a.chart_spec or {}).get("type") == "line" for a in answers):
        failures.append("G10: no trend (line) question despite timestamp columns")
    print(f"\ncross-table questions: {cross_table}/{len(answers)}")
    return failures


def main() -> int:
    import logging

    logging.basicConfig(
        level=logging.INFO, format="%(name)s %(levelname)s: %(message)s"
    )
    for noisy in ("httpx", "httpcore"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default="all", choices=["ecommerce", "fleet", "all"])
    args = ap.parse_args()
    gens = {"ecommerce": ecommerce, "fleet": fleet}
    selected = gens if args.dataset == "all" else {args.dataset: gens[args.dataset]}

    all_failures: dict[str, list[str]] = {}
    for label, gen in selected.items():
        all_failures[label] = run_dataset(gen, label)

    print("\n" + "=" * 60)
    ok = True
    for label, fails in all_failures.items():
        if fails:
            ok = False
            print(f"FAIL {label}: {len(fails)} issue(s)")
            for f in fails:
                print(f"  - {f}")
        else:
            print(f"PASS {label}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
