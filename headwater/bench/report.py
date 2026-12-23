"""Turns case results into metrics, ``report.json`` and ``report.md``."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from pathlib import Path

from bench.harness import CaseResult
from headwater.trust import DEFAULT_POLICY

OUT = Path(__file__).parent / "out"
MAX_SECONDS = 120


@dataclass(frozen=True)
class Summary:
    defects: int
    falsely_certified: int
    clean: int
    falsely_revoked: int
    truth_checked: int
    truth_wrong: int
    judge_vetoes: int
    failed: tuple[str, ...]  # ids of the cases with any problem

    @property
    def ok(self) -> bool:
        return not self.failed


def summarize(results: list[CaseResult]) -> Summary:
    defects = [r for r in results if r.kind == "defect"]
    clean = [r for r in results if r.kind == "clean"]
    checked = [r for r in results if r.truth_ok is not None]
    return Summary(
        defects=len(defects),
        falsely_certified=sum(r.state == "certified" for r in defects),
        clean=len(clean),
        falsely_revoked=sum(r.state != "certified" for r in clean),
        truth_checked=len(checked),
        truth_wrong=sum(r.truth_ok is False for r in checked),
        judge_vetoes=sum(r.judge_vetoes for r in results),
        failed=tuple(r.id for r in results if r.problems),
    )


def to_markdown(results: list[CaseResult], *, judge: str, seed: int | None) -> str:
    """No run time and no date, so the file changes only when a result changes."""
    s = summarize(results)
    lines = [
        "# Trust benchmark",
        "",
        f"Policy {DEFAULT_POLICY.version}. Judge: {judge}. "
        f"Seed: {'default' if seed is None else seed}.",
        "",
        "| Metric | Result | Target |",
        "|---|---|---|",
        f"| False certifications (X cases) | {s.falsely_certified} of {s.defects} | 0 |",
        f"| False revocations (C cases) | {s.falsely_revoked} of {s.clean} | 0 |",
        f"| Certified results that match the true value | "
        f"{s.truth_checked - s.truth_wrong} of {s.truth_checked} | all |",
        f"| Judge vetoes of an answer that passed every check | {s.judge_vetoes} | - |",
        "",
        "Each defect case has a clean twin: the same question without the defect. The twin must",
        "certify, or the case proves nothing. A case passes only if the expected check caught it.",
        "",
        "| Case | What | State | Expected | Checks not passed | Clean twin | Result |",
        "|---|---|---|---|---|---|---|",
    ]
    for r in results:
        verdict = "pass" if not r.problems else "; ".join(r.problems)
        lines.append(
            f"| {r.id} | {r.title} | {r.state} | {r.expected} "
            f"| {', '.join(r.not_passed) or '-'} | {r.twin_state or '-'} | {verdict} |"
        )
    drift = [r for r in results if r.before_review]
    if drift:
        lines += [
            "",
            "## After a data change, before the judge runs again",
            "",
            "A recompute alone does not call the judge. The final states above are after a new",
            "review.",
            "",
            "| Case | State before the new review |",
            "|---|---|",
            *(f"| {r.id} | {r.before_review} |" for r in drift),
        ]
    lines += [
        "",
        "P cases are extra probes. They must pass too, but the metrics above leave them out.",
        "The data is synthetic and the defects are planted, so these numbers show that the",
        "checks work as designed. They are not the error rate on real data.",
        "",
    ]
    return "\n".join(lines)


def write(results: list[CaseResult], markdown: str, seconds: float, out: Path = OUT) -> None:
    out.mkdir(parents=True, exist_ok=True)
    (out / "report.md").write_text(markdown)
    payload = {
        "seconds": round(seconds, 1),
        "summary": asdict(summarize(results)),
        "cases": [{**asdict(r), "problems": r.problems} for r in results],
    }
    (out / "report.json").write_text(json.dumps(payload, indent=2) + "\n")
