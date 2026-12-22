from pathlib import Path

import pytest
from pytest_chronostrace import check_cassettes


def test_regression_check(tmp_path):
    base = Path(__file__).resolve().parents[3] / "tests/fixtures/valid_llm_mcp_workflow.ctrace"
    candidate = tmp_path / "candidate with spaces.ctrace"
    candidate.write_text(base.read_text().replace("latency_ms: 15", "latency_ms: 16"))
    assert check_cassettes(base, candidate, strict=True)["passed"]
    assert not check_cassettes(base, candidate, max_step_increase_ms=0)["passed"]
    with pytest.raises(ValueError):
        check_cassettes(base, candidate, max_total_increase_ms=-1)
    with pytest.raises(RuntimeError):
        check_cassettes(base, tmp_path / "missing")
