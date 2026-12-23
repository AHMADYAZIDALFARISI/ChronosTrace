# ChronosTrace product decisions

The selected options are D for 1–4 and 6–50, A for 5. This register separates
the direction of the project from release evidence. Keep Apache-2.0. External
publication, paid operations and destructive changes require separate approval.

## Current evidence

The [gate guide](guides/regression-gates.md) covers the first implementation
across decisions 13, 14, 28, 31, 39, 42 and 45. The CLI, pytest and Vitest
tests use the same offline recording. They exercise a real failure boundary
without sending prompts to a service. The HTML comparison is a report viewer.
It cannot edit, branch or replay a session. The price model accepts a single
blended rate. Existing [positioning](PRODUCT_POSITIONING.md) is a starting
hypothesis for research. No market share or adoption claim follows from these tests.

## Additional source-tree evidence

| Decisions | Verified scope | Open boundary |
| --- | --- | --- |
| 4, 7, 13 | [Public source checks](PRODUCT_POSITIONING.md), non-streaming Ollama mock round trip and usage parsing | Real providers, separate model rates and user research |
| 6, 10, 20, 26 | CLI self-test, HTML timeline, branch extraction, edited request replay | Agent memory restoration and in-browser execution |
| 27–29 | Generated pytest and Vitest assertions fail on a 1 ms regression. Extraction preserves a recorded 503 | No proof of minimal application-level cause |
| 9, 32–34 | Read-only MCP stdio tool and Prometheus text | Editor certification, full MCP conformance and OpenTelemetry |
| 17, 36, 42, 44 | SQLite deduplication, encrypted backup, wrong-key rejection, recovery to a new file and preflight review | External storage, retention enforcement and independent security audit |
| 38, 45, 46 | Profile precedence, mixed pass/fail signal and [Indonesian quickstart](id/quickstart.md) | Shell completion, CI consumer runs and translation maintenance |

Reproduce the checks with [offline lab](guides/offline-lab.md) and
`python scripts/test_trace_lab.py -v`. These results cover local Linux execution.

## Acceptance register

Every row below describes a remaining check or a continuing constraint.
Start with privacy and reproducibility (17–19, 35, 41–45), then expand
replay and integrations against shared fixtures. Require measured demand before
adding execution services or new language runtimes.

| ID | Decision and evidence needed |
|---|---|
| 1 | Publish an interoperable deterministic testing contract and validate an independent implementation. |
| 2 | Observe first runs by individual developers, AI teams and QA teams. Record setup obstacles. |
| 3 | Demonstrate a single record, debug, fault, replay and compare workflow. |
| 4 | Run equivalent scenarios with adjacent tools and publish versions, sources and limitations. |
| 5 | Preserve Apache-2.0 and review dependency licenses before distribution. |
| 6 | Replay a branching multi-agent fixture across adapters without crossing session state. |
| 7 | Add recorded contract suites for OpenAI, Anthropic, Gemini, Azure, Bedrock and local adapters. |
| 8 | Validate framework examples with pinned versions and offline CI, starting with LangGraph. |
| 9 | Test MCP negotiation, mock tools, cancellation and transport conformance. |
| 10 | Link graph nodes to a local timeline and replay controls. Check keyboard navigation. |
| 11 | Explain failures offline first. Test opt-in model diagnostics with explicit data review. |
| 12 | Verify retry outcomes across seeded multi-tool failures with reproducible fault reports. |
| 13 | Compare measured cache usage, per-model rates and estimated savings against known examples. |
| 14 | Test custom scoring and semantic evaluation against human-labeled trajectories. |
| 15 | Extract modules at tested seams and measure change impact before wider refactoring. |
| 16 | Establish repeatable throughput, memory and tail latency baselines on fixed hardware. |
| 17 | Review threat model and validate optional encryption, access policy and key lifecycle. |
| 18 | Track branch coverage on high-risk paths and replay the fuzz regression corpus. |
| 19 | Run historical fixtures through upgrades and document deprecations and migrations. |
| 20 | Test platform installers in clean environments and add local setup diagnostics. |
| 21 | Test the five-minute guide with new users and check documentation site links. |
| 22 | Keep the name and verify branded diagrams and visual demos against real output. |
| 23 | Prepare reproducible demos and launch material for separate review. |
| 24 | Keep a reviewable diff and record approval before external, destructive or paid actions. |
| 25 | Require test evidence and residual risks for each delivery phase. |
| 26 | Fork a checkpoint, mutate one input and prove the original branch stays unchanged. |
| 27 | Generate runnable regression assertions from a reviewed fixture and detect a seeded mutation. |
| 28 | Extend graph and budget checks to tool success rates and model behavior across runs. |
| 29 | Minimize a failing graph while preserving failure and validating redaction before export. |
| 30 | Simulate multi-agent tools under blocked network and verify no external service is needed. |
| 31 | Maintain parity tests for Rust, Python and TypeScript before adding SDKs. |
| 32 | Document editor API and test navigation from failures to recordings in supported IDEs. |
| 33 | Test a read-only MCP interface for coding assistants with directory and capability limits. |
| 34 | Verify optional OpenTelemetry output against a local collector without payload leakage. |
| 35 | Extend the format guide with versioned conformance vectors and migration tests. |
| 36 | Benchmark file and SQLite storage, deduplication and optional object storage round trips. |
| 37 | Compare sequential and parallel results under load before considering distribution. |
| 38 | Test configuration precedence, validation, profiles and shell completion. |
| 39 | Extend categorized diagnostics to remaining commands and test machine-readable errors. |
| 40 | Specify adapter capabilities and test isolation and incompatible plugin versions. |
| 41 | Test default network silence and explicit consent for any diagnostic export. |
| 42 | Extend identifier protections to PII policies, retention and pre-share checks. |
| 43 | Verify signatures, SBOM, provenance and rebuild differences across release targets. |
| 44 | Restore a damaged fixture from backup and verify the original bytes remain unchanged. |
| 45 | Add repeated-run flakiness analysis and validate JUnit ingestion in a CI consumer. |
| 46 | Maintain English reference docs with translation checks for Indonesian guides. |
| 47 | Verify README demos, benchmark provenance and comparison claims before launch. |
| 48 | Exercise dependency update, triage, support and release policies in a dry run. |
| 49 | Require a user problem, measurable outcome, security review and maintenance estimate for features. |
| 50 | Close only after independent checks, documented exceptions and an explicit release review. |
