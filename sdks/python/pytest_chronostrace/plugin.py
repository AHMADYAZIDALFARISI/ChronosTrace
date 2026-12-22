from __future__ import annotations

import collections
import os
import queue
import shutil
import socket
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Sequence

import pytest

_STDERR_RING_LINES = 200
_STARTUP_TIMEOUT_SECS = 6.0


@dataclass(frozen=True)
class ChronosTraceContext:
    """Connection endpoints for the active per-test ChronosTrace replay proxy."""

    base_url: str
    openai_base_url: str
    anthropic_base_url: str
    mcp_http_url: str
    cassette_path: str


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        (
            "chronostrace(cassette, chaos_rate_limit_prob=None, chaos_profile=None, "
            "chaos_probability=None, chaos_seed=None, chaos_delay_ms=None, "
            "chaos_keep_ratio=None, chaos_field=None, redact_regex=None, inject_env=True): "
            "Deterministic DAG replay and seeded chaos injection for LLM/MCP tests."
        ),
    )


def resolve_chronostrace_binary() -> str:
    """Resolve the `chronostrace` CLI executable safely without CWD hijack."""
    env_override = os.environ.get("CHRONOSTRACE_BIN_PATH", "").strip()
    if env_override:
        return env_override

    bin_name = "chronostrace.exe" if os.name == "nt" else "chronostrace"

    # Prefer the binary bundled into the active Python environment by maturin.
    # Resolving the interpreter symlink would leave the active virtualenv.
    exe_dir = Path(sys.executable).absolute().parent
    for candidate in (
        exe_dir / bin_name,
        exe_dir / "Scripts" / bin_name,
        exe_dir / "bin" / bin_name,
    ):
        if candidate.is_file():
            return str(candidate)

    # Search PATH while excluding relative CWD entries on Windows.
    raw_path = os.environ.get("PATH", "")
    path_entries: list[str] = []
    cwd = os.path.normcase(os.path.abspath(os.getcwd())) if os.name == "nt" else ""
    for entry in raw_path.split(os.pathsep):
        cleaned = entry.strip()
        if not cleaned or cleaned == ".":
            continue
        if os.name == "nt" and os.path.normcase(os.path.abspath(cleaned)) == cwd:
            continue
        path_entries.append(cleaned)

    found = shutil.which(bin_name, path=os.pathsep.join(path_entries))
    if found:
        return found

    return bin_name


def _find_free_port() -> int:
    """Return an available loopback TCP port (retained for backwards compatibility)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _drain_stream(stream, ring: collections.deque[str]) -> None:
    try:
        for raw_line in iter(stream.readline, b""):
            ring.append(raw_line.decode("utf-8", "replace").rstrip("\r\n"))
    except Exception:
        pass
    finally:
        try:
            stream.close()
        except Exception:
            pass


def _read_first_line(stream, out_queue: queue.Queue[str | None]) -> None:
    try:
        line = stream.readline()
        if line:
            out_queue.put(line.decode("utf-8", "replace").strip())
        else:
            out_queue.put(None)
    except Exception:
        out_queue.put(None)


def _wait_for_port(
    host: str,
    port: int,
    proc: subprocess.Popen[bytes],
    timeout: float = 4.0,
    stderr_ring: collections.deque[str] | None = None,
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            if stderr_ring is not None:
                err_text = "\n".join(stderr_ring)
            else:
                _, stderr = proc.communicate(timeout=1)
                err_text = (stderr or b"").decode("utf-8", "replace")
            raise RuntimeError(
                f"chronostrace exited early with code {proc.returncode}: {err_text}"
            )
        try:
            with socket.create_connection((host, port), timeout=0.1):
                return
        except OSError:
            time.sleep(0.02)
    raise TimeoutError(f"Timed out waiting for chronostrace daemon on {host}:{port}")


def _parse_bind_addr(raw_line: str) -> tuple[str, int, str]:
    """Parse `CHRONOSTRACE_LISTENING=http://host:port` or bare `host:port`."""
    cleaned = raw_line.strip()
    if cleaned.startswith("CHRONOSTRACE_LISTENING="):
        cleaned = cleaned[len("CHRONOSTRACE_LISTENING=") :]
    if cleaned.startswith("http://"):
        cleaned = cleaned[len("http://") :]
    elif cleaned.startswith("https://"):
        cleaned = cleaned[len("https://") :]
    cleaned = cleaned.rstrip("/")
    host, sep, port_str = cleaned.rpartition(":")
    if not sep or not port_str.isdigit():
        raise RuntimeError(f"Invalid bind address emitted by chronostrace: {raw_line!r}")
    port = int(port_str)
    if port <= 0 or port > 65535:
        raise RuntimeError(f"Out-of-range port emitted by chronostrace: {raw_line!r}")
    host_clean = host.strip("[]") or "127.0.0.1"
    return host_clean, port, f"{host or '127.0.0.1'}:{port}"


def _wait_for_bind_addr(
    proc: subprocess.Popen[bytes],
    stderr_ring: collections.deque[str],
    timeout: float = _STARTUP_TIMEOUT_SECS,
) -> str:
    """Read the OS-assigned `host:port` emitted by `--print-bind-addr` on stdout."""
    assert proc.stdout is not None
    line_queue: queue.Queue[str | None] = queue.Queue(maxsize=1)
    reader = threading.Thread(
        target=_read_first_line,
        args=(proc.stdout, line_queue),
        daemon=True,
    )
    reader.start()

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        remaining = max(0.01, min(0.05, deadline - time.monotonic()))
        try:
            line = line_queue.get(timeout=remaining)
            if line:
                return line
            # EOF on stdout before bind address printed -> wait briefly for exit code.
            proc.wait(timeout=0.5)
            err_text = "\n".join(stderr_ring)
            raise RuntimeError(
                f"chronostrace exited early with code {proc.returncode}: {err_text}"
            )
        except queue.Empty:
            if proc.poll() is not None:
                time.sleep(0.05)
                err_text = "\n".join(stderr_ring)
                raise RuntimeError(
                    f"chronostrace exited early with code {proc.returncode}: {err_text}"
                )

    err_text = "\n".join(stderr_ring)
    raise TimeoutError(
        f"Timed out waiting for chronostrace bind address after {timeout:.1f}s. stderr: {err_text}"
    )


def _build_replay_command(
    cassette_path: Path,
    marker: pytest.Mark,
) -> list[str]:
    cmd = [
        resolve_chronostrace_binary(),
        "replay",
        "--cassette",
        str(cassette_path),
        "--bind",
        "127.0.0.1:0",
        "--print-bind-addr",
    ]

    chaos_rate_limit_prob = marker.kwargs.get("chaos_rate_limit_prob")
    chaos_profile = marker.kwargs.get("chaos_profile")
    chaos_probability = marker.kwargs.get("chaos_probability")

    if chaos_rate_limit_prob is not None and chaos_profile is None:
        chaos_profile = "http-429"
        chaos_probability = chaos_rate_limit_prob

    if chaos_profile is not None:
        cmd.extend(["--chaos-profile", str(chaos_profile)])
    if chaos_probability is not None:
        cmd.extend(["--chaos-probability", str(chaos_probability)])

    chaos_seed = marker.kwargs.get("chaos_seed")
    if chaos_seed is not None:
        cmd.extend(["--chaos-seed", str(chaos_seed)])

    chaos_delay_ms = marker.kwargs.get("chaos_delay_ms")
    if chaos_delay_ms is not None:
        cmd.extend(["--chaos-delay-ms", str(chaos_delay_ms)])

    chaos_keep_ratio = marker.kwargs.get("chaos_keep_ratio")
    if chaos_keep_ratio is not None:
        cmd.extend(["--chaos-keep-ratio", str(chaos_keep_ratio)])

    chaos_field = marker.kwargs.get("chaos_field")
    if chaos_field is not None:
        cmd.extend(["--chaos-field", str(chaos_field)])

    redact_regex = marker.kwargs.get("redact_regex")
    if redact_regex is not None:
        patterns: Sequence[str] = (
            [redact_regex] if isinstance(redact_regex, str) else list(redact_regex)
        )
        for pattern in patterns:
            cmd.extend(["--redact-regex", str(pattern)])

    return cmd


@pytest.fixture(autouse=True)
def _chronostrace_harness(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> Iterator[None]:
    marker = request.node.get_closest_marker("chronostrace")
    if marker is None:
        request.node._chronostrace_context = None  # type: ignore[attr-defined]
        yield
        return

    raw_cassette = marker.args[0] if marker.args else marker.kwargs.get("cassette")
    if not raw_cassette:
        raise ValueError(
            "@pytest.mark.chronostrace requires a non-empty cassette path "
            "(positional argument or `cassette=...` keyword argument)."
        )
    cassette_path = Path(str(raw_cassette)).resolve()
    cmd = _build_replay_command(cassette_path, marker)

    try:
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except FileNotFoundError as exc:
        raise FileNotFoundError(
            f"Could not launch ChronosTrace binary '{cmd[0]}'. "
            "Install `pytest-chronostrace` from a platform wheel, put `chronostrace` on PATH, "
            "or set CHRONOSTRACE_BIN_PATH."
        ) from exc

    stderr_ring: collections.deque[str] = collections.deque(maxlen=_STDERR_RING_LINES)
    stderr_thread = threading.Thread(
        target=_drain_stream,
        args=(proc.stderr, stderr_ring),
        daemon=True,
    )
    stderr_thread.start()

    try:
        raw_bind = _wait_for_bind_addr(proc, stderr_ring)
        host, port, bind_addr = _parse_bind_addr(raw_bind)
        _wait_for_port(host, port, proc, timeout=2.0, stderr_ring=stderr_ring)

        base_url = f"http://{bind_addr}"
        ctx = ChronosTraceContext(
            base_url=base_url,
            openai_base_url=f"{base_url}/v1",
            anthropic_base_url=base_url,
            mcp_http_url=f"{base_url}/mcp/call",
            cassette_path=str(cassette_path),
        )
        request.node._chronostrace_context = ctx  # type: ignore[attr-defined]

        if marker.kwargs.get("inject_env", True):
            monkeypatch.setenv("OPENAI_BASE_URL", ctx.openai_base_url)
            monkeypatch.setenv("ANTHROPIC_BASE_URL", ctx.anthropic_base_url)
            monkeypatch.setenv("CHRONOSTRACE_MCP_PROXY", ctx.mcp_http_url)

        yield
    finally:
        request.node._chronostrace_context = None  # type: ignore[attr-defined]
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=1.0)
        if proc.stdout is not None:
            try:
                proc.stdout.close()
            except Exception:
                pass
        stderr_thread.join(timeout=0.5)


@pytest.fixture
def chronostrace(
    _chronostrace_harness: None, request: pytest.FixtureRequest
) -> ChronosTraceContext | None:
    """Return the active ChronosTraceContext for tests marked with `@pytest.mark.chronostrace`."""
    return getattr(request.node, "_chronostrace_context", None)
