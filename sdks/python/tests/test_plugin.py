from __future__ import annotations

import json
import os
import py_compile
import socket
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from pytest_chronostrace.plugin import (
    ChronosTraceContext,
    _find_free_port,
    _wait_for_port,
    resolve_chronostrace_binary,
)

REPO_ROOT = Path(__file__).resolve().parent.parent.parent.parent
WORKFLOW_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "valid_llm_mcp_workflow.ctrace"


def _has_chronostrace_binary() -> bool:
    bin_path = resolve_chronostrace_binary()
    if Path(bin_path).is_file():
        return True
    try:
        res = subprocess.run([bin_path, "--version"], capture_output=True, timeout=3)
        return res.returncode == 0
    except Exception:
        return False


def _post_json(url: str, payload: dict) -> tuple[int, dict]:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", "replace")
        try:
            body = json.loads(raw)
        except json.JSONDecodeError:
            body = {"raw": raw}
        return err.code, body


def test_plugin_compiles_cleanly():
    plugin_file = Path(__file__).resolve().parent.parent / "pytest_chronostrace" / "plugin.py"
    assert plugin_file.exists()
    py_compile.compile(str(plugin_file), doraise=True)


def test_find_free_port_returns_valid_ephemeral_port():
    port = _find_free_port()
    assert isinstance(port, int)
    assert 1024 <= port <= 65535


def test_resolve_binary_honors_env_override(monkeypatch):
    monkeypatch.setenv("CHRONOSTRACE_BIN_PATH", "/custom/bin/chronostrace")
    assert resolve_chronostrace_binary() == "/custom/bin/chronostrace"


def test_wait_for_port_detects_early_process_exit():
    proc = subprocess.Popen(
        [sys.executable, "-c", "import sys; sys.stderr.write('boom\\n'); sys.exit(2)"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    with pytest.raises(RuntimeError, match="exited early with code 2"):
        _wait_for_port("127.0.0.1", 59999, proc, timeout=1.0)


def test_wait_for_port_succeeds_when_socket_is_listening():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        port = server.getsockname()[1]

        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(0.5)"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        try:
            _wait_for_port("127.0.0.1", port, proc, timeout=1.0)
        finally:
            proc.terminate()
            proc.wait(timeout=1)


@pytest.mark.skipif(not _has_chronostrace_binary(), reason="chronostrace binary not available")
@pytest.mark.chronostrace(cassette=str(WORKFLOW_FIXTURE))
def test_e2e_replay_fixture_and_safety_guard(chronostrace: ChronosTraceContext | None):
    assert chronostrace is not None
    assert os.environ["OPENAI_BASE_URL"] == chronostrace.openai_base_url
    assert os.environ["ANTHROPIC_BASE_URL"] == chronostrace.anthropic_base_url
    assert os.environ["CHRONOSTRACE_MCP_PROXY"] == chronostrace.mcp_http_url

    tools = [
        {"name": "lookup_order", "description": "Look up customer order status"},
        {"name": "issue_refund", "description": "Issue refund for a verified order"},
    ]
    # 1. Exact replay succeeds (200)
    status, body = _post_json(
        f"{chronostrace.openai_base_url}/chat/completions",
        {
            "model": "gpt-4o-mini",
            "temperature": 0.0,
            "messages": [
                {"role": "system", "content": "You are a refund specialist."},
                {
                    "role": "user",
                    "content": "Customer requested refund for order ORD-40210 amount 45 dollars.",
                },
            ],
            "tools": tools,
        },
    )
    assert status == 200
    assert body["id"] == "chatcmpl-fixture-1"

    # 2. Mutating safety-critical refund amount fails closed with HTTP 412
    status_mut, _ = _post_json(
        f"{chronostrace.openai_base_url}/chat/completions",
        {
            "model": "gpt-4o-mini",
            "temperature": 0.0,
            "messages": [
                {"role": "system", "content": "You are a refund specialist."},
                {
                    "role": "user",
                    "content": "Customer requested refund for order ORD-40210 amount 9999 dollars.",
                },
            ],
            "tools": tools,
        },
    )
    assert status_mut == 412


@pytest.mark.skipif(not _has_chronostrace_binary(), reason="chronostrace binary not available")
@pytest.mark.chronostrace(
    cassette=str(WORKFLOW_FIXTURE),
    chaos_profile="http-429",
    chaos_probability=1.0,
    chaos_seed=42,
    inject_env=False,
)
def test_e2e_chaos_429_and_no_env_mutation(chronostrace: ChronosTraceContext | None):
    assert chronostrace is not None
    assert os.environ.get("OPENAI_BASE_URL") != chronostrace.openai_base_url

    tools = [
        {"name": "lookup_order", "description": "Look up customer order status"},
        {"name": "issue_refund", "description": "Issue refund for a verified order"},
    ]
    status, _ = _post_json(
        f"{chronostrace.openai_base_url}/chat/completions",
        {
            "model": "gpt-4o-mini",
            "temperature": 0.0,
            "messages": [
                {"role": "system", "content": "You are a refund specialist."},
                {
                    "role": "user",
                    "content": "Customer requested refund for order ORD-40210 amount 45 dollars.",
                },
            ],
            "tools": tools,
        },
    )
    assert status == 429


def test_resolve_keeps_virtualenv_interpreter_directory(tmp_path, monkeypatch):
    if os.name == "nt":
        pytest.skip("Unix virtualenv symlink layout")
    directory = tmp_path / "venv" / "bin"
    directory.mkdir(parents=True)
    interpreter = directory / "python"
    interpreter.symlink_to(sys.executable)
    binary = directory / "chronostrace"
    binary.touch(mode=0o700)
    monkeypatch.delenv("CHRONOSTRACE_BIN_PATH", raising=False)
    monkeypatch.setenv("PATH", "")
    monkeypatch.setattr(sys, "executable", str(interpreter))
    assert resolve_chronostrace_binary() == str(binary)
