"""Offline budgets for a pair of recorded workflows."""

import json
import subprocess
from pathlib import Path

from .plugin import resolve_chronostrace_binary


def gate_cassettes(
    baseline: str | Path,
    candidate: str | Path,
    *,
    max_latency_ms: int | None = None,
    max_increase_ms: int | None = None,
    max_tokens: int | None = None,
    micro_usd_per_token: int | None = None,
    max_cost_micro_usd: int | None = None,
    strict: bool = False,
) -> dict:
    """Return a report even for failed budgets. Raise on CLI or input errors."""
    args = [
        resolve_chronostrace_binary(),
        "gate",
        "--baseline",
        str(Path(baseline).resolve()),
        "--candidate",
        str(Path(candidate).resolve()),
    ]
    for flag, value in (
        ("--max-latency-ms", max_latency_ms),
        ("--max-increase-ms", max_increase_ms),
        ("--max-tokens", max_tokens),
        ("--micro-usd-per-token", micro_usd_per_token),
        ("--max-cost-micro-usd", max_cost_micro_usd),
    ):
        if value is not None:
            args.extend([flag, str(value)])
    if strict:
        args.append("--strict")
    result = subprocess.run(args, capture_output=True, text=True, check=False)
    if result.returncode not in (0, 2) or not result.stdout.strip():
        raise RuntimeError(f"chronostrace gate failed: {result.stderr}")
    report = json.loads(result.stdout)
    if report.get("schema_version") != 1 or report.get("passed") is not (
        result.returncode == 0
    ):
        raise RuntimeError("Unexpected gate report")
    return report
