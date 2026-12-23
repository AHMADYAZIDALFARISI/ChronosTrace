"""Local companion for ChronosTrace. Python 3.10+, standard library only."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory


def cli(*args, policy=False):
    result = subprocess.run(
        [os.environ.get("CHRONOSTRACE_BIN_PATH", "chronostrace"), *args],
        capture_output=True,
        timeout=90,
        check=False,
    )
    if result.returncode == 0 or (policy and result.returncode == 2 and result.stdout):
        return result.stdout
    raise ValueError(
        "CLI failed. Check the binary, files, and verify --rescan results locally."
    )


def timeline(path):
    return json.loads(cli("timeline", "--cassette", path))["steps"]


def review(path):
    # Extra review patterns never alter request identities during replay.
    return cli(
        "verify",
        "--require-scrubbed",
        "--rescan",
        "--cassette",
        path,
        "--redact-regex",
        r"(?i)\b[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}\b",
        "--redact-regex",
        r"\b[0-9]{3}-[0-9]{2}-[0-9]{4}\b",
    )


def check(args):
    print(review(args.cassette).decode(), end="")
    return 0


def generate(args):
    # Only numeric constants enter generated code. No path or cassette data is copied.
    review(args.baseline)
    steps = timeline(args.baseline)
    if not steps:
        raise ValueError("Cannot generate a test from an empty trace.")
    ceiling = sum(int(step["ms"]) for step in steps) + args.slack_ms
    if not 0 <= ceiling <= 2**53 - 1 or args.slack_ms < 0:
        raise ValueError("Invalid latency budget.")
    if args.language == "pytest":
        print(f"""import os
from pytest_chronostrace import gate_cassettes


def test_recorded_workflow():
    result = gate_cassettes(
        os.environ["CT_BASELINE"], os.environ["CT_CANDIDATE"],
        strict=True, max_latency_ms={ceiling},
    )
    assert result["passed"], result["failures"]
    assert len(result["steps"]) == {len(steps)}""")
    else:
        print(f"""import {{ test, expect }} from "vitest";
import {{ gateCassettes }} from "@chronostrace/test";

test("recorded workflow", () => {{
  const result = gateCassettes(process.env.CT_BASELINE!, process.env.CT_CANDIDATE!,
    {{ strict: true, maxLatencyMs: {ceiling} }});
  expect(result.failures).toEqual([]);
  expect(result.steps).toHaveLength({len(steps)});
}});""")
    return 0


LIMITS = (
    "max_latency_ms",
    "max_increase_ms",
    "max_tokens",
    "micro_usd_per_token",
    "max_cost_micro_usd",
)


def policy_flags(args):
    config = {}
    if args.config:
        profiles = json.loads(args.config.read_text(encoding="utf-8"))
        if not isinstance(profiles, dict) or args.profile not in profiles:
            raise ValueError("Unknown profile.")
        config = profiles[args.profile]
        if not isinstance(config, dict) or config.keys() - set(LIMITS) - {"strict"}:
            raise ValueError("Invalid profile keys.")
    flags = []
    for key in (*LIMITS, "strict"):
        value = getattr(args, key)
        if value is None:
            value = os.environ.get("CT_" + key.upper(), config.get(key))
        if value is None:
            continue
        if key == "strict":
            if str(value).lower() not in ("true", "false"):
                raise ValueError("strict must be true or false.")
            if str(value).lower() == "true":
                flags.append("--strict")
        else:
            if (
                not str(value).isascii()
                or not str(value).isdigit()
                or int(value) >= 2**64
            ):
                raise ValueError("Expected unsigned 64-bit budget.")
            flags.extend(["--" + key.replace("_", "-"), str(value)])
    return flags


def compare(args):
    flags = policy_flags(args)
    runs = []
    for i, candidate in enumerate(args.candidates):
        report = json.loads(
            cli(
                "gate",
                "--baseline",
                args.baseline,
                "--candidate",
                candidate,
                *flags,
                policy=True,
            )
        )
        runs.append(
            {
                "index": i,
                "ms": report["candidate_ms"],
                "tokens": report["candidate_tokens"],
                "passed": report["passed"],
                "failures": report["failures"],
            }
        )
    passed = sum(r["passed"] for r in runs)
    latencies = sorted(r["ms"] for r in runs)
    summary = {
        "schema_version": 1,
        "runs": runs,
        "pass_count": passed,
        "mixed_outcomes": 0 < passed < len(runs),
        "p95_ms": latencies[(95 * len(runs) - 1) // 100],
    }
    if args.prometheus:
        print(f"chronostrace_runs {len(runs)}")
        print(f"chronostrace_failed_runs {len(runs) - passed}")
        print(f"chronostrace_recorded_latency_p95_ms {summary['p95_ms']}")
    else:
        print(json.dumps(summary))
    return 0 if passed == len(runs) else 2


def reproduce(args):
    """Extract a single observed HTTP/JSON error with optional ancestor context."""
    review(args.cassette)
    rows = timeline(args.cassette)
    failed = [r for r in rows if r["rpc_error"] or (r["status"] or 0) >= 400]
    if args.step is not None:
        failed = [r for r in failed if r["index"] == args.step]
    if not failed:
        raise ValueError(
            "No HTTP or top-level response error found at the requested scope."
        )
    source = failed[0]
    with TemporaryDirectory(dir=args.output.parent) as folder:
        branch = Path(folder) / "case.ctrace"
        cli(
            "fork",
            "--cassette",
            args.cassette,
            "--scope",
            "path" if args.context else "step",
            "--step",
            str(source["index"]),
            "--output",
            branch,
        )
        review(branch)
        reduced = timeline(branch)
        parents = {r["parent"] for r in reduced}
        (leaf,) = [r for r in reduced if r["index"] not in parents]
        if any(source[k] != leaf[k] for k in ("status", "rpc_error", "kind")):
            raise ValueError("Reduction lost the failure signature.")
        os.link(branch, args.output)
    print(
        json.dumps(
            {
                "source_step": source["index"],
                "steps": len(reduced),
                "status": leaf["status"],
                "rpc_error": leaf["rpc_error"],
            }
        )
    )
    return 0


def tool_response(rows, params):
    if not isinstance(params, dict) or params.get("name") != "trace_steps":
        raise ValueError
    query = params.get("arguments", {})
    if not isinstance(query, dict) or query.keys() - {"offset"}:
        raise ValueError
    offset = query.get("offset", 0)
    if type(offset) is not int or not 0 <= offset <= len(rows):
        raise ValueError
    page = {"total": len(rows), "offset": offset, "steps": rows[offset : offset + 50]}
    return {"content": [{"type": "text", "text": json.dumps(page)}]}


def serve(args):
    # Snapshot before reading any untrusted messages. No client-controlled paths.
    rows = timeline(args.cassette)
    initialized = ready = False
    while line := sys.stdin.buffer.readline(65537):
        if len(line) > 65536:
            return 1
        response = {"jsonrpc": "2.0", "id": None}
        try:
            req = json.loads(line, parse_constant=reject_constant)
            if (
                not isinstance(req, dict)
                or req.get("jsonrpc") != "2.0"
                or not isinstance(req.get("method"), str)
                or ("id" in req and type(req["id"]) not in (int, str))
            ):
                response["error"] = {"code": -32600, "message": "Invalid request"}
            else:
                method = req["method"]
                if "id" not in req:
                    if initialized and method == "notifications/initialized":
                        ready = True
                    continue
                response["id"] = req["id"]
                if method == "initialize":
                    initialized, ready = True, False
                    response["result"] = {
                        "protocolVersion": "2025-06-18",
                        "capabilities": {"tools": {}},
                        "serverInfo": {
                            "name": "chronostrace-timeline",
                            "version": "1.0.0",
                        },
                    }
                elif method == "ping":
                    response["result"] = {}
                elif not ready:
                    response["error"] = {"code": -32002, "message": "Initialize first"}
                elif method == "tools/list":
                    response["result"] = {
                        "tools": [
                            {
                                "name": "trace_steps",
                                "description": "Read up to 50 payload-free recorded steps",
                                "annotations": {"readOnlyHint": True},
                                "inputSchema": {
                                    "type": "object",
                                    "additionalProperties": False,
                                    "properties": {
                                        "offset": {"type": "integer", "minimum": 0}
                                    },
                                },
                            }
                        ]
                    }
                elif method == "tools/call":
                    response["result"] = tool_response(rows, req.get("params"))
                else:
                    response["error"] = {"code": -32601, "message": "Unknown method"}
        except (json.JSONDecodeError, UnicodeError, RecursionError):
            response["error"] = {"code": -32700, "message": "Parse error"}
        except ValueError:
            response["error"] = {"code": -32602, "message": "Invalid parameters"}
        print(json.dumps(response), flush=True)
    return 0


def reject_constant(_):
    raise ValueError


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True)
    scan = commands.add_parser(
        "review", help="Preflight for secrets and common personal identifiers"
    )
    scan.add_argument("cassette", type=Path)
    scan.set_defaults(run=check)
    gen = commands.add_parser(
        "generate", help="Print a pytest or Vitest regression test"
    )
    gen.add_argument("baseline", type=Path)
    gen.add_argument("--language", choices=["pytest", "vitest"], default="pytest")
    gen.add_argument("--slack-ms", type=int, default=0)
    gen.set_defaults(run=generate)
    batch = commands.add_parser(
        "compare", help="Gate repeated recordings against one baseline"
    )
    batch.add_argument("baseline", type=Path)
    batch.add_argument("candidates", type=Path, nargs="+")
    batch.add_argument("--config", type=Path)
    batch.add_argument("--profile", default="default")
    batch.add_argument("--strict", action=argparse.BooleanOptionalAction)
    batch.add_argument("--prometheus", action="store_true")
    for key in LIMITS:
        batch.add_argument("--" + key.replace("_", "-"))
    batch.set_defaults(run=compare)
    case = commands.add_parser(
        "reproduce", help="Extract a recorded error into a new file"
    )
    case.add_argument("cassette", type=Path)
    case.add_argument("output", type=Path)
    case.add_argument("--step", type=int)
    case.add_argument("--context", action="store_true")
    case.set_defaults(run=reproduce)
    server = commands.add_parser("serve", help="Read-only MCP stdio timeline server")
    server.add_argument("cassette", type=Path)
    server.set_defaults(run=serve)
    args = parser.parse_args()
    return args.run(args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError, subprocess.TimeoutExpired) as problem:
        print(f"CT401 {problem}", file=sys.stderr)
        sys.exit(1)
