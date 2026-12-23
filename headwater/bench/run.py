"""Usage: uv run python -m bench.run [--case ID ...] [--with-judge] [--seed N]"""

from __future__ import annotations

import argparse
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from functools import partial

from bench.cases import CASES
from bench.harness import CaseResult, run_case
from bench.report import MAX_SECONDS, OUT, summarize, to_markdown, write


def _run(case_id: str, *, seed: int | None, with_judge: bool) -> CaseResult:
    """Workers get the id, because a case holds functions that cannot be pickled."""
    case = next(c for c in CASES if c.id == case_id)
    return run_case(case, seed=seed, with_judge=with_judge)


def main() -> int:
    parser = argparse.ArgumentParser(prog="bench.run")
    parser.add_argument("--case", action="append", help="run only this case (repeatable)")
    parser.add_argument("--with-judge", action="store_true", help="use the configured LLM")
    parser.add_argument("--seed", type=int, help="use another seed for the data")
    parser.add_argument("--workers", type=int, default=min(4, os.cpu_count() or 1))
    args = parser.parse_args()

    cases = [c for c in CASES if not args.case or c.id in args.case]
    unknown = set(args.case or ()) - {c.id for c in cases}
    if unknown:
        parser.error(f"unknown case: {', '.join(sorted(unknown))}")

    started = time.perf_counter()
    # One model serves every worker, so parallel calls to it would only queue.
    workers = 1 if args.with_judge else args.workers
    run = partial(_run, seed=args.seed, with_judge=args.with_judge)
    with ProcessPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(run, [c.id for c in cases]))
    seconds = time.perf_counter() - started

    judge = "configured LLM" if args.with_judge else "stub that always approves"
    markdown = to_markdown(results, judge=judge, seed=args.seed)
    print(markdown)
    print(f"{seconds:.0f} s in total. Slowest case: {max(r.seconds for r in results):.0f} s.")

    # Only a full default run is the record.
    default_run = not (args.case or args.with_judge or args.seed is not None)
    if default_run:
        write(results, markdown, seconds)
        print(f"Wrote {OUT}")
    if args.with_judge:
        return 0  # the targets are for the deterministic checks
    if not summarize(results).ok:
        print(f"FAILED: {', '.join(summarize(results).failed)}")
        return 1
    if default_run and seconds > MAX_SECONDS:
        print(f"FAILED: slower than {MAX_SECONDS} s")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
