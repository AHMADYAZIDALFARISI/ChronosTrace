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


def test_multi_agent_suite(tmp_path, monkeypatch, capsys):
    from pytest_chronostrace.studio import compare, terminal
    from shutil import copyfile
    from json import dumps

    source = Path(__file__).resolve().parents[3] / "tests/fixtures/valid_llm_mcp_workflow.ctrace"
    a, b = tmp_path / "a", tmp_path / "b"
    for folder in (a, b):
        (folder / "agent").mkdir(parents=True)
        for i in range(2):
            copyfile(source, folder / "agent" / f"{i}.ctrace")
    assert compare(a, b, workers=2)["passed"]
    (b / "agent/0.ctrace").rename(b / "agent/2.ctrace")
    report = compare(a, b, workers=2)
    assert not report["passed"]
    assert [c["state"] for c in report["cases"]] == ["missing", "compared", "added"]
    assert "agent" not in dumps(report)
    keys = iter(["f", "q"])
    monkeypatch.setattr("builtins.input", lambda _: next(keys))
    terminal(report)
    assert "2 cases" in capsys.readouterr().out
