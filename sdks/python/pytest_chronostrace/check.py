"""Offline regression checks backed by the native CLI."""

import json
import subprocess
from pathlib import Path

from .plugin import resolve_chronostrace_binary


def check_cassettes(
    baseline: str | Path,
    candidate: str | Path,
    *,
    strict: bool = False,
    max_step_increase_ms: int | None = None,
    max_total_increase_ms: int | None = None,
) -> dict:
    """Return a v1 summary even on policy failure. Raise on invalid input."""
    cmd = [resolve_chronostrace_binary(), "check", "--format", "json"]
    if strict:
        cmd.append("--strict")
    for flag, value in (
        ("--max-step-increase-ms", max_step_increase_ms),
        ("--max-total-increase-ms", max_total_increase_ms),
    ):
        if value is not None:
            if type(value) is not int or not 0 <= value < 2**64:
                raise ValueError(f"{flag} must be an unsigned 64-bit integer")
            cmd.extend([flag, str(value)])
    result = subprocess.run(
        [*cmd, "--", str(baseline), str(candidate)],
        capture_output=True, timeout=120, check=False,
    )
    if result.returncode not in (0, 2):
        raise RuntimeError(f"ChronosTrace check failed with exit {result.returncode}")
    report = json.loads(result.stdout)
    if report.get("version") != 1 or report.get("passed") is not (result.returncode == 0):
        raise RuntimeError("Unexpected ChronosTrace check response")
    return report
