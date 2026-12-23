"""Black-box tests. Run with Python 3.10+ and scripts/requirements-lab.txt after building the CLI."""

import json
import os
import sqlite3
import subprocess
import sys
import unittest
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.error import HTTPError

import yaml

ROOT = Path(__file__).resolve().parents[1]
FIX = ROOT / "tests/fixtures/valid_llm_mcp_workflow.ctrace"
CLI = os.environ.get("CHRONOSTRACE_BIN_PATH", "chronostrace")
LAB = [sys.executable, ROOT / "scripts/trace_lab.py"]


class Workflows(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.output = Path(tmp.name) / "branch.ctrace"

    def call(self, *args, data=None, code=0, env=None):
        result = subprocess.run(
            args,
            input=data,
            text=True,
            capture_output=True,
            timeout=30,
            env=env,
            check=False,
        )
        self.assertEqual(result.returncode, code, result.stderr)
        return result.stdout

    def branch(self, step, *args, **kwargs):
        return self.call(
            CLI,
            "fork",
            "--cassette",
            FIX,
            "--step",
            str(step),
            "--output",
            self.output,
            *args,
            **kwargs,
        )

    def test_replay_edited_root(self):
        original = FIX.read_bytes()
        node = yaml.safe_load(original)["nodes"][0]
        req = node["request_payload"]
        req["messages"][1]["content"] = "Review order ORD-123 and refund 9 dollars."
        self.branch(0, "--request-stdin", "--scope", "subtree", data=json.dumps(req))
        self.assertEqual(FIX.read_bytes(), original)
        self.call(
            CLI, "verify", "--cassette", self.output, "--require-scrubbed", code=2
        )
        proc = subprocess.Popen(
            [
                CLI,
                "replay",
                "--cassette",
                self.output,
                "--bind",
                "127.0.0.1:0",
                "--print-bind-addr",
            ],
            stdout=subprocess.PIPE,
            text=True,
        )
        try:
            address = proc.stdout.readline().strip().split("=", 1)[1]
            request = urllib.request.Request(
                address + "/v1/chat/completions",
                json.dumps(req).encode(),
                {"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(request, timeout=5) as response:
                self.assertEqual(json.load(response), node["response_payload"])
        finally:
            proc.kill()
            proc.wait(timeout=5)
            proc.stdout.close()

    def test_scopes_and_no_overwrite(self):
        self.branch(1, "--scope", "step")
        before = self.output.read_bytes()
        self.assertIsNone(yaml.safe_load(before)["nodes"][0]["parent_id"])
        self.branch(0, code=1)
        self.assertEqual(before, self.output.read_bytes())
        self.call(CLI, "doctor", "--cassette", self.output)
        self.call(
            CLI,
            "doctor",
            "--cassette",
            FIX.with_name("adversarial_cycle.ctrace"),
            code=1,
        )

    def test_unordered_path(self):
        source = yaml.safe_load(FIX.read_bytes())
        source["nodes"].reverse()
        path = self.output.with_suffix(".yaml")
        path.write_text(yaml.safe_dump(source))
        self.call(
            CLI, "fork", "--cassette", path, "--step", "0", "--output", self.output
        )
        rows = json.loads(self.call(CLI, "timeline", "--cassette", self.output))[
            "steps"
        ]
        self.assertEqual([r["parent"] for r in rows], [1, None])

    def test_invalid_input_creates_nothing(self):
        self.branch(2, code=1)
        self.branch(0, "--request-stdin", data="[]", code=1)
        self.assertFalse(self.output.exists())

    def test_mcp_rejects_path_and_hides_payloads(self):
        messages = [
            {"method": "tools/list", "id": 0},
            {
                "method": "initialize",
                "id": 1,
                "params": {"protocolVersion": "2025-06-18"},
            },
            {"method": "notifications/initialized"},
            {"method": "tools/list", "id": 2},
            {
                "method": "tools/call",
                "id": 3,
                "params": {
                    "name": "trace_steps",
                    "arguments": {"path": "other.ctrace"},
                },
            },
            {
                "method": "tools/call",
                "id": 4,
                "params": {"name": "trace_steps", "arguments": {"offset": 1}},
            },
        ]
        lines = "".join(json.dumps({"jsonrpc": "2.0", **m}) + "\n" for m in messages)
        raw = self.call(*LAB, "serve", FIX, data=lines)
        replies = [json.loads(line) for line in raw.splitlines()]
        self.assertEqual(len(replies), 5)
        self.assertEqual(replies[0]["error"]["code"], -32002)
        self.assertEqual(replies[3]["error"]["code"], -32602)
        page = json.loads(replies[4]["result"]["content"][0]["text"])
        self.assertEqual(len(page["steps"]), 1)
        self.assertEqual(page["steps"][0]["index"], 1)
        self.assertNotIn("ORD-", raw)

    def test_private_archive(self):
        from cryptography.fernet import Fernet

        key = self.output.with_suffix(".key")
        db = self.output.with_suffix(".db")
        key.write_bytes(Fernet.generate_key())
        key.chmod(0o600)
        archive = [sys.executable, ROOT / "scripts/trace_archive.py", "--database", db]
        protected = [*archive, "--key-file", key]
        result = json.loads(self.call(*protected, "backup", FIX))
        self.assertTrue(result["created"])
        self.assertFalse(json.loads(self.call(*protected, "backup", FIX))["created"])
        self.call(*archive, "backup", FIX, code=1)
        restore = [*protected, "restore", result["digest"], self.output]
        original = key.read_bytes()
        key.write_bytes(Fernet.generate_key())
        self.call(*restore, code=1)
        self.assertFalse(self.output.exists())
        key.write_bytes(original)
        self.call(*restore)
        self.assertEqual(self.output.read_bytes(), FIX.read_bytes())
        self.call(*restore, code=1)
        with sqlite3.connect(db) as conn:
            conn.execute("UPDATE snapshots_v1 SET payload=?", (b"damaged",))
        conn.close()
        bad = self.output.with_suffix(".invalid")
        self.call(*restore[:-1], bad, code=1)
        self.assertFalse(bad.exists())

    @unittest.skipUnless(os.name == "posix", "Uses SIGTERM for graceful recording")
    def test_ollama_offline(self):
        seen = []
        body = {"model": "demo", "prompt": "Hello", "stream": False}
        response = {"response": "World", "prompt_eval_count": 3, "eval_count": 4}

        class Upstream(BaseHTTPRequestHandler):
            def do_POST(self):
                seen.append(
                    (
                        self.path,
                        json.loads(
                            self.rfile.read(int(self.headers["Content-Length"]))
                        ),
                    )
                )
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(response).encode())

            def log_message(self, *args):
                pass

        def post(url, payload):
            req = urllib.request.Request(
                url, json.dumps(payload).encode(), {"Content-Type": "application/json"}
            )
            with urllib.request.urlopen(req, timeout=5) as result:
                return json.load(result)

        def launch(*options):
            proc = subprocess.Popen(
                [
                    CLI,
                    "replay",
                    "--cassette",
                    self.output,
                    "--bind",
                    "127.0.0.1:0",
                    "--print-bind-addr",
                    *options,
                ],
                stdout=subprocess.PIPE,
                text=True,
            )
            self.addCleanup(proc.stdout.close)
            self.addCleanup(proc.wait, timeout=5)
            self.addCleanup(proc.kill)
            return proc, proc.stdout.readline().strip().split("=", 1)[1]

        with HTTPServer(("127.0.0.1", 0), Upstream) as server:
            worker = Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                record, addr = launch(
                    "--mode",
                    "record",
                    "--upstream",
                    f"http://127.0.0.1:{server.server_port}",
                )
                with self.assertRaises(HTTPError) as err:
                    post(addr + "/api/generate", {"prompt": "Hello"})
                self.assertEqual(err.exception.code, 400)
                self.assertEqual(post(addr + "/api/generate", body), response)
                record.terminate()
                self.assertEqual(record.wait(timeout=5), 0)
            finally:
                server.shutdown()
                worker.join(timeout=5)
        self.assertEqual(seen, [("/api/generate", body)])
        _, addr = launch()
        with self.assertRaises(HTTPError) as err:
            post(addr + "/api/chat", body)
        self.assertEqual(err.exception.code, 412)
        self.assertEqual(post(addr + "/api/generate", body), response)
        gate = self.call(
            CLI,
            "gate",
            "--baseline",
            self.output,
            "--candidate",
            self.output,
            "--max-tokens",
            "7",
        )
        self.assertEqual(json.loads(gate)["candidate_tokens"], 7)

    def test_plain_archive(self):
        archive = [
            sys.executable,
            ROOT / "scripts/trace_archive.py",
            "--database",
            self.output.with_suffix(".db"),
        ]
        digest = json.loads(self.call(*archive, "backup", FIX))["digest"]
        self.call(*archive, "restore", digest, self.output)
        self.assertEqual(self.output.read_bytes(), FIX.read_bytes())

    def test_batch(self):
        self.branch(0, "--scope", "all", "--latency-ms", "25")
        conf = self.output.with_suffix(".json")
        conf.write_text('{"default":{"max_latency_ms":41}}')
        args = [*LAB, "compare", FIX, FIX, self.output, "--config", conf]
        env = {**os.environ, "CT_MAX_LATENCY_MS": "39"}
        summary = json.loads(self.call(*args, code=2, env=env))
        self.assertTrue(summary["mixed_outcomes"])
        self.assertEqual(summary["p95_ms"], 40)
        self.assertIn(
            "chronostrace_failed_runs 0",
            self.call(*args, "--max-latency-ms", "40", "--prometheus", env=env),
        )

    def test_reproduce(self):
        self.call(*LAB, "reproduce", FIX, self.output, code=1)
        source = yaml.safe_load(FIX.read_bytes())
        source["nodes"][1]["response_status"] = 503
        original = self.output.with_suffix(".original")
        original.write_text(yaml.safe_dump(source))
        reduced = json.loads(self.call(*LAB, "reproduce", original, self.output))
        self.assertEqual(reduced["steps"], 1)
        self.assertEqual(reduced["status"], 503)
        full = json.loads(
            self.call(
                *LAB,
                "reproduce",
                original,
                self.output.with_suffix(".path"),
                "--context",
            )
        )
        self.assertEqual(full["steps"], 2)

    def test_review_rejects_personal_data(self):
        source = yaml.safe_load(FIX.read_bytes())
        source["nodes"][0]["response_payload"]["text"] = "Contact example@example.org"
        self.output.write_text(yaml.safe_dump(source))
        self.call(*LAB, "review", self.output, code=1)
        self.call(*LAB, "generate", self.output, code=1)

    def test_render_and_generate(self):
        html = self.call(CLI, "timeline", "--cassette", FIX, "--html")
        self.assertIn("McpToolCall", html)
        self.assertNotIn("ORD-", html)
        for language in ("pytest", "vitest"):
            src = self.call(*LAB, "generate", FIX, "--language", language)
            self.assertIn("39", src)
            self.assertNotIn("ORD-", src)
            self.assertNotIn("issue_refund", src)


if __name__ == "__main__":
    unittest.main()
