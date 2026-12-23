from pathlib import Path

import pytest
from pytest_chronostrace import gate_cassettes


def test_gate():
    fixture = (
        Path(__file__).resolve().parents[3]
        / "tests/fixtures/valid_llm_mcp_workflow.ctrace"
    )
    assert gate_cassettes(fixture, fixture, max_latency_ms=39)["passed"]
    assert gate_cassettes(fixture, fixture, max_latency_ms=0)["failures"] == [
        "latency_budget"
    ]
    with pytest.raises(RuntimeError, match="CT102"):
        gate_cassettes(fixture, fixture.with_suffix(".missing"))
