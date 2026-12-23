# Debug a recording offline

These tools ship in the source tree. Run from the repository root in a POSIX shell
with Rust 1.88+ and Python 3.10+. No account, API key or background server is
needed for inspection. Keep recordings, archives and keys in private directories.

## Inspect and branch

```sh
cargo build --locked -p chronostrace-cli
export CHRONOSTRACE_BIN_PATH="$PWD/target/debug/chronostrace"
export PATH="$PWD/target/debug:$PATH"
umask 077
mkdir -p .chronostrace
base=tests/fixtures/valid_llm_mcp_workflow.ctrace
chronostrace doctor --cassette "$base"
chronostrace timeline --cassette "$base" --html > .chronostrace/timeline.html
chronostrace fork --cassette "$base" --step 0 --scope all --latency-ms 25 \
  --output .chronostrace/slower.ctrace
chronostrace gate --baseline "$base" --candidate .chronostrace/slower.ctrace --max-increase-ms 0
```

The last command intentionally returns 2. Changing the first node from 24 to
25 ms adds one millisecond. [Gate reports](regression-gates.md) explain why it fails.
Use a new output path for another branch. A file or symlink at the target prevents creation.
Publishing a branch requires a filesystem that supports hard links.

Open the HTML in a browser that allows local files and inline scripts. Select a
step, follow a parent or child, or filter errors. No external assets are loaded.
Without `--html`, timeline emits JSON v1. Steps use zero-based file positions,
not chronological timestamps. A parent may appear later in the file. The
`ms` string preserves unsigned 64-bit measurements. Doctor checks local
graph construction and comparison, plus optional cassette loading. It does
not test remote providers or inspect credentials.

| Fork scope | Result |
| --- | --- |
| path (default) | Selected step and its ancestors |
| step | One step detached from its parent |
| subtree | Step as a new root and its descendants |
| all | Full recording with optional edits |

Pass `--request-stdin` and pipe a normalized JSON request object (up to 1 MiB).
For MCP omit the top-level JSON-RPC id. For native Ollama use the stored
endpoint/body envelope. ChronosTrace scrubs the input, refreshes matching
features and clears the scrubbed flag. Other recorded responses remain fixed.
Treat this as simulation. It cannot restore application memory or predict what
a live model would have produced. Replay HTTP checkpoints with
`chronostrace replay --cassette PATH --bind 127.0.0.1:8787`.
Replay stdio recordings with [mcp-wrap](mcp-integration.md).

## Local companion

```sh
python scripts/trace_lab.py review "$base"
python scripts/trace_lab.py generate "$base" --language pytest > .chronostrace/test_recording.py
python scripts/trace_lab.py generate "$base" --language vitest > .chronostrace/recording.test.ts
python scripts/trace_lab.py compare "$base" "$base" .chronostrace/slower.ctrace --max-latency-ms 39
```

Use the generated tests with matching SDKs and set `CT_BASELINE` and
`CT_CANDIDATE` to absolute file paths. Assertions cover strict graph
compatibility, step count and aggregate latency plus optional `--slack-ms`.
No source path, prompt or response is embedded. Keep a separate trusted baseline.

The comparison above intentionally exits 2 with mixed outcomes. Supply independent
recordings of the same scenario for a flakiness signal. A mixture can also indicate
deliberate changes. The p95 is the nearest-rank percentile across recordings.
Use `--prometheus` for text metrics without identifiers. For a profile, save
`{"ci":{"max_increase_ms":10,"strict":true}}` as JSON and pass
`--config FILE --profile ci`. CLI flags override environment variables such as
`CT_MAX_INCREASE_MS` and `CT_STRICT`, which override profile keys. Other budget
keys match gate flags in snake case. Unknown keys fail.

To isolate a recorded failure, run
`python scripts/trace_lab.py reproduce failure.ctrace .chronostrace/case.ctrace`.
It keeps the first HTTP status ≥400 or non-null top-level error, or a specified
`--step`. Add `--context` for ancestors. The extracted recording must preserve
the observed error signature. Investigate application-level causes separately.

## Read-only MCP for editors

Configure a trusted local stdio client with the Python executable as command and
absolute arguments `/path/to/scripts/trace_lab.py`, `serve`, `/path/to/trace.ctrace`.
Set `CHRONOSTRACE_BIN_PATH` to the absolute CLI path. Restart to refresh.
The [2025-06-18 tools subset](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/fb2bcf7ed6be7c262d60b4323690b08d08b8c1ad/schema/2025-06-18/schema.ts)
supports initialize, initialized notification, ping, tools/list and tools/call.
The only tool, `trace_steps`, accepts an optional integer offset and returns at
most 50 timeline items. Messages are newline-delimited JSON up to 64 KiB.
The client cannot request another file or invoke replay. A client may transmit
the metadata to its model provider. Check its privacy settings first.

## Private backups and recovery

Use Python 3.10+ and install `python -m pip install -r scripts/requirements-lab.txt`
in a virtual environment for the encryption and integration tests.
Supply a separately managed Fernet key file with owner-only permissions.
Never commit the key. Store a separate recovery copy securely.

```sh
python scripts/trace_archive.py --database .chronostrace/vault.db --key-file "$KEY_FILE" backup "$base"
# Set DIGEST to the returned snapshot digest.
python scripts/trace_archive.py --database .chronostrace/vault.db --key-file "$KEY_FILE" \
  restore "$DIGEST" .chronostrace/recovered.ctrace
cmp "$base" .chronostrace/recovered.ctrace
```

SQLite stores deduplicated gzip payloads. Omitting the key creates a plaintext
archive. Modes cannot be mixed. Use one key per database and retain it for all
restores. Fernet protects payloads. Digests, approximate sizes and timestamps can
still reveal information. Private temporary plaintext is used for validation.
Use a trusted, encrypted local filesystem and a private directory. An archive
on the same disk cannot protect against disk loss. Recovery requires a good backup.
Outputs never replace existing files. There is no automatic deletion.

Review, generation, extraction and archive checks require scrubbed metadata and
a fresh rescan including common email and US SSN patterns. They can miss personal
data or flag examples. Inspect content manually before sharing. No code here
uploads artifacts or collects telemetry.
