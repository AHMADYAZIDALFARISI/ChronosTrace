import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { mkdirSync, renameSync, writeFileSync } from "node:fs";
import net from "node:net";
import path from "node:path";
import readline from "node:readline";
import { resolveChronosTraceBinary } from "./bin-path.js";

export { resolveChronosTraceBinary } from "./bin-path.js";

const MAX_STDERR_CHARS = 32 * 1024;

export type InteractionKind = "LlmCompletion" | "McpToolCall" | "HttpToolCall";

export type ChaosProfileName =
  | "http-429"
  | "service-503"
  | "latency"
  | "truncated"
  | "drop-field";

export type DiffKind =
  | "Identical"
  | "PromptDriftReconciled"
  | "ToolSchemaMutated"
  | "ToolArgumentMutated"
  | "ResponseDiverged"
  | "TopologyDiverged";

export type TopologyReason =
  | "MissingInCandidate"
  | "AddedInCandidate"
  | "ReorderedOrParentChanged"
  | "PromptDriftBelowThreshold";

export interface FieldDelta {
  path: string;
  baseline_value: unknown;
  candidate_value: unknown;
}

export interface StepDiff {
  step_index: number;
  baseline_node_id: string | null;
  candidate_node_id: string | null;
  interaction_kind: InteractionKind;
  target_name: string;
  kind: DiffKind;
  topology_reason?: TopologyReason;
  prompt_similarity: number;
  baseline_latency_ms: number;
  candidate_latency_ms: number;
  argument_deltas: FieldDelta[];
  response_deltas: FieldDelta[];
}

export interface TrajectoryDiffReport {
  baseline_id: string;
  candidate_id: string;
  total_baseline_steps: number;
  total_candidate_steps: number;
  identical_count: number;
  reconciled_drift_count: number;
  mutated_args_count: number;
  response_diverged_count: number;
  topology_diverged_count: number;
  baseline_total_latency_ms: number;
  candidate_total_latency_ms: number;
  steps: StepDiff[];
}

export interface ChaosOptions {
  chaosProfile?: ChaosProfileName;
  chaosProbability?: number;
  chaosSeed?: number;
  chaosDelayMs?: number;
  chaosKeepRatio?: number;
  chaosField?: string;
}

export interface ChronosTraceOptions extends ChaosOptions {
  cassette: string;
  /** Convenience shorthand for `chaosProfile: "http-429"` and `chaosProbability`. */
  chaosRateLimitProb?: number;
  /** Extra regex patterns forwarded to `--redact-regex`. */
  redactRegex?: string[];
  /**
   * When true, temporarily overrides `OPENAI_BASE_URL`, `ANTHROPIC_BASE_URL`,
   * and `CHRONOSTRACE_MCP_PROXY` on `process.env`. Defaults to `false` so
   * parallel tests do not mutate shared process-global environment state.
   */
  injectEnv?: boolean;
  /** Maximum milliseconds to wait for the replay proxy to bind. Defaults to 6000. */
  startupTimeoutMs?: number;
}

export interface ChronosTraceContext {
  baseUrl: string;
  openAiBaseUrl: string;
  anthropicBaseUrl: string;
  mcpHttpUrl: string;
  cassettePath: string;
}

function appendBounded(current: string, chunk: string): string {
  const combined = current + chunk;
  if (combined.length <= MAX_STDERR_CHARS) {
    return combined;
  }
  return combined.slice(combined.length - MAX_STDERR_CHARS);
}

function appendChaosArgs(args: string[], opts: ChaosOptions): void {
  if (opts.chaosProfile !== undefined) {
    args.push("--chaos-profile", opts.chaosProfile);
  }
  if (typeof opts.chaosProbability === "number") {
    args.push("--chaos-probability", String(opts.chaosProbability));
  }
  if (typeof opts.chaosSeed === "number") {
    args.push("--chaos-seed", String(opts.chaosSeed));
  }
  if (typeof opts.chaosDelayMs === "number") {
    args.push("--chaos-delay-ms", String(opts.chaosDelayMs));
  }
  if (typeof opts.chaosKeepRatio === "number") {
    args.push("--chaos-keep-ratio", String(opts.chaosKeepRatio));
  }
  if (opts.chaosField !== undefined) {
    args.push("--chaos-field", opts.chaosField);
  }
}

async function stopChildCleanly(child: ChildProcess, graceMs = 1000): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) {
    return;
  }
  try {
    child.kill("SIGTERM");
  } catch {
    return;
  }
  await new Promise<void>((resolve) => {
    if (child.exitCode !== null || child.signalCode !== null) {
      resolve();
      return;
    }
    const timer = setTimeout(() => {
      try {
        child.kill("SIGKILL");
      } catch {
        // Process already exited.
      }
      resolve();
    }, graceMs);
    child.once("exit", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

async function waitForPortReady(
  host: string,
  port: number,
  child: ChildProcess,
  timeoutMs = 4000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`ChronosTrace daemon exited prematurely with code ${child.exitCode}`);
    }
    try {
      await new Promise<void>((resolve, reject) => {
        const socket = net.connect(port, host);
        socket.once("connect", () => {
          socket.destroy();
          resolve();
        });
        socket.once("error", (err) => {
          socket.destroy();
          reject(err);
        });
      });
      return;
    } catch {
      await new Promise((r) => setTimeout(r, 20));
    }
  }
  throw new Error(`Timed out waiting for ChronosTrace daemon on ${host}:${port}`);
}

async function waitForBindAddress(
  child: ChildProcess,
  timeoutMs: number
): Promise<{ host: string; port: number; bindAddr: string }> {
  return new Promise((resolve, reject) => {
    let settled = false;
    let buffer = "";

    const cleanup = () => {
      clearTimeout(timer);
      child.stdout?.off("data", onData);
      child.off("error", onError);
      child.off("exit", onExit);
    };

    const fail = (err: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(err);
    };

    const succeed = (line: string) => {
      if (settled) return;
      let cleaned = line.trim();
      if (cleaned.startsWith("CHRONOSTRACE_LISTENING=")) {
        cleaned = cleaned.slice("CHRONOSTRACE_LISTENING=".length);
      }
      if (cleaned.startsWith("http://")) {
        cleaned = cleaned.slice("http://".length);
      } else if (cleaned.startsWith("https://")) {
        cleaned = cleaned.slice("https://".length);
      }
      cleaned = cleaned.replace(/\/+$/, "");
      const idx = cleaned.lastIndexOf(":");
      const rawHost = idx > 0 ? cleaned.slice(0, idx) : "127.0.0.1";
      const host = rawHost.replace(/^\[|\]$/g, "") || "127.0.0.1";
      const port = idx > 0 ? Number(cleaned.slice(idx + 1)) : Number.NaN;
      if (!Number.isInteger(port) || port <= 0 || port > 65535) {
        fail(new Error(`Invalid bind address reported by ChronosTrace: "${line.trim()}"`));
        return;
      }
      settled = true;
      cleanup();
      resolve({ host, port, bindAddr: `${rawHost}:${port}` });
    };

    const onData = (chunk: Buffer) => {
      buffer += chunk.toString("utf8");
      const nl = buffer.indexOf("\n");
      if (nl !== -1) {
        succeed(buffer.slice(0, nl));
      }
    };

    const onError = (err: Error) => {
      fail(new Error(`Failed to spawn ChronosTrace binary: ${err.message}`));
    };

    const onExit = (code: number | null, signal: NodeJS.Signals | null) => {
      fail(
        new Error(
          `ChronosTrace daemon exited prematurely before binding (code=${code}, signal=${signal})`
        )
      );
    };

    const timer = setTimeout(() => {
      fail(new Error(`Timed out waiting ${timeoutMs}ms for ChronosTrace bind address`));
    }, timeoutMs);

    child.stdout?.on("data", onData);
    child.once("error", onError);
    child.once("exit", onExit);
  });
}

export async function withChronosTrace<T>(
  options: ChronosTraceOptions,
  fn: (ctx: ChronosTraceContext) => Promise<T>
): Promise<T> {
  if (!options.cassette) {
    throw new Error("withChronosTrace requires a non-empty `cassette` path.");
  }

  const bin = resolveChronosTraceBinary();
  const cassettePath = path.resolve(options.cassette);

  const args = [
    "replay",
    "--cassette",
    cassettePath,
    "--bind",
    "127.0.0.1:0",
    "--print-bind-addr",
  ];

  const chaosProfile =
    options.chaosProfile ?? (typeof options.chaosRateLimitProb === "number" ? "http-429" : undefined);
  const chaosProbability =
    options.chaosProbability ??
    (options.chaosProfile === undefined ? options.chaosRateLimitProb : undefined);

  appendChaosArgs(args, {
    chaosProfile,
    chaosProbability,
    chaosSeed: options.chaosSeed,
    chaosDelayMs: options.chaosDelayMs,
    chaosKeepRatio: options.chaosKeepRatio,
    chaosField: options.chaosField,
  });

  for (const pattern of options.redactRegex ?? []) {
    args.push("--redact-regex", pattern);
  }

  const child = spawn(bin, args, {
    stdio: ["ignore", "pipe", "pipe"],
  });

  let stderrLog = "";
  child.stderr?.on("data", (chunk: Buffer) => {
    stderrLog = appendBounded(stderrLog, chunk.toString("utf8"));
  });

  const prevOpenAi = process.env.OPENAI_BASE_URL;
  const prevAnthropic = process.env.ANTHROPIC_BASE_URL;
  const prevMcp = process.env.CHRONOSTRACE_MCP_PROXY;

  try {
    const startupTimeoutMs = options.startupTimeoutMs ?? 6000;
    const { host, port, bindAddr } = await waitForBindAddress(child, startupTimeoutMs);
    await waitForPortReady(host, port, child, Math.min(2000, startupTimeoutMs));

    const baseUrl = `http://${bindAddr}`;
    const ctx: ChronosTraceContext = {
      baseUrl,
      openAiBaseUrl: `${baseUrl}/v1`,
      anthropicBaseUrl: baseUrl,
      mcpHttpUrl: `${baseUrl}/mcp/call`,
      cassettePath,
    };

    if (options.injectEnv === true) {
      process.env.OPENAI_BASE_URL = ctx.openAiBaseUrl;
      process.env.ANTHROPIC_BASE_URL = ctx.anthropicBaseUrl;
      process.env.CHRONOSTRACE_MCP_PROXY = ctx.mcpHttpUrl;
    }

    return await fn(ctx);
  } catch (err) {
    if (stderrLog.trim()) {
      throw new Error(
        `${err instanceof Error ? err.message : String(err)}\n[ChronosTrace Daemon Logs]:\n${stderrLog}`
      );
    }
    throw err;
  } finally {
    if (options.injectEnv === true) {
      if (prevOpenAi === undefined) delete process.env.OPENAI_BASE_URL;
      else process.env.OPENAI_BASE_URL = prevOpenAi;

      if (prevAnthropic === undefined) delete process.env.ANTHROPIC_BASE_URL;
      else process.env.ANTHROPIC_BASE_URL = prevAnthropic;

      if (prevMcp === undefined) delete process.env.CHRONOSTRACE_MCP_PROXY;
      else process.env.CHRONOSTRACE_MCP_PROXY = prevMcp;
    }

    await stopChildCleanly(child);
  }
}

export interface McpStdioOptions extends ChaosOptions {
  cassette: string;
  mode?: "replay" | "record" | "passthrough";
  similarityThreshold?: number;
  simulateLatency?: boolean;
  /** Convenience shorthand for `chaosProfile: "service-503"` and `chaosProbability`. */
  chaosServiceOutageProb?: number;
  redactRegex?: string[];
  requestTimeoutMs?: number;
  childCommand?: string[];
}

export interface JsonRpcResponse<T = unknown> {
  jsonrpc: "2.0";
  id: number | string;
  result?: T;
  error?: {
    code: number;
    message: string;
    data?: unknown;
  };
}

export class McpStdioTestClient {
  private child: ChildProcess | null = null;
  private rl: readline.Interface | null = null;
  private stderrLog = "";
  private nextId = 1;
  private pending = new Map<
    number | string,
    {
      resolve: (res: JsonRpcResponse) => void;
      reject: (err: Error) => void;
      timer: NodeJS.Timeout;
    }
  >();

  constructor(private readonly options: McpStdioOptions) {}

  private rejectAllPending(reason: string): void {
    const suffix = this.stderrLog.trim() ? `\n[mcp-wrap stderr]:\n${this.stderrLog}` : "";
    for (const [, handler] of this.pending) {
      clearTimeout(handler.timer);
      handler.reject(new Error(`${reason}${suffix}`));
    }
    this.pending.clear();
  }

  async start(): Promise<void> {
    const bin = resolveChronosTraceBinary();
    const args = [
      "mcp-wrap",
      "--cassette",
      path.resolve(this.options.cassette),
      "--mode",
      this.options.mode ?? "replay",
      "--similarity-threshold",
      String(this.options.similarityThreshold ?? 0.85),
    ];

    if (this.options.simulateLatency) {
      args.push("--simulate-latency");
    }

    const chaosProfile =
      this.options.chaosProfile ??
      (typeof this.options.chaosServiceOutageProb === "number" ? "service-503" : undefined);
    const chaosProbability =
      this.options.chaosProbability ??
      (this.options.chaosProfile === undefined ? this.options.chaosServiceOutageProb : undefined);

    appendChaosArgs(args, {
      chaosProfile,
      chaosProbability,
      chaosSeed: this.options.chaosSeed,
      chaosDelayMs: this.options.chaosDelayMs,
      chaosKeepRatio: this.options.chaosKeepRatio,
      chaosField: this.options.chaosField,
    });

    for (const pattern of this.options.redactRegex ?? []) {
      args.push("--redact-regex", pattern);
    }

    if (this.options.childCommand && this.options.childCommand.length > 0) {
      args.push("--", ...this.options.childCommand);
    }

    this.stderrLog = "";
    const proc = spawn(bin, args, {
      stdio: ["pipe", "pipe", "pipe"],
    });
    this.child = proc;

    proc.stderr?.on("data", (chunk: Buffer) => {
      this.stderrLog = appendBounded(this.stderrLog, chunk.toString("utf8"));
    });

    proc.on("error", (err) => {
      this.rejectAllPending(`Failed to spawn chronostrace mcp-wrap: ${err.message}`);
    });

    const rl = readline.createInterface({
      input: proc.stdout!,
      crlfDelay: Infinity,
    });
    this.rl = rl;

    rl.on("line", (line) => {
      const trimmed = line.trim();
      if (!trimmed) return;
      try {
        const msg = JSON.parse(trimmed) as JsonRpcResponse;
        if (msg.id !== undefined && this.pending.has(msg.id)) {
          const handler = this.pending.get(msg.id)!;
          clearTimeout(handler.timer);
          this.pending.delete(msg.id);
          handler.resolve(msg);
        }
      } catch {
        // Ignore non-JSON lines on stdout.
      }
    });

    proc.on("exit", (code, signal) => {
      this.rejectAllPending(
        `chronostrace mcp-wrap exited prematurely (code=${code}, signal=${signal})`
      );
    });
  }

  async callTool<T = unknown>(
    toolName: string,
    toolArgs: Record<string, unknown>
  ): Promise<JsonRpcResponse<T>> {
    return this.request<T>("tools/call", {
      name: toolName,
      arguments: toolArgs,
    });
  }

  async request<T = unknown>(
    method: string,
    params?: Record<string, unknown>
  ): Promise<JsonRpcResponse<T>> {
    if (!this.child || !this.child.stdin || this.child.exitCode !== null) {
      throw new Error("McpStdioTestClient is not running. Call await client.start() first.");
    }

    const id = this.nextId++;
    const timeoutMs = this.options.requestTimeoutMs ?? 5000;
    const payload = JSON.stringify({
      jsonrpc: "2.0",
      id,
      method,
      ...(params !== undefined ? { params } : {}),
    });

    return new Promise<JsonRpcResponse<T>>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`MCP request id=${id} (${method}) timed out after ${timeoutMs}ms`));
      }, timeoutMs);

      this.pending.set(id, {
        resolve: resolve as (res: JsonRpcResponse) => void,
        reject,
        timer,
      });
      this.child!.stdin!.write(`${payload}\n`, (err) => {
        if (err) {
          clearTimeout(timer);
          this.pending.delete(id);
          reject(err);
        }
      });
    });
  }

  async close(): Promise<void> {
    if (!this.child) return;
    const proc = this.child;
    this.child = null;
    this.rl?.close();
    this.rl = null;
    proc.stdin?.end();
    await stopChildCleanly(proc);
  }
}

export function diffCassettes(
  baselinePath: string,
  candidatePath: string
): { compatible: boolean; report: TrajectoryDiffReport } {
  const bin = resolveChronosTraceBinary();
  const result = spawnSync(
    bin,
    [
      "diff",
      path.resolve(baselinePath),
      path.resolve(candidatePath),
      "--format",
      "json",
    ],
    { encoding: "utf-8" }
  );

  if (result.error) {
    throw new Error(`Failed to execute chronostrace diff: ${result.error.message}`);
  }
  // `chronostrace diff` exits 0 when compatible, 2 when trajectory regressions
  // breach the failure threshold (emitting the JSON report on stdout), and 1 on
  // operational/I/O errors (with diagnostics on stderr and empty stdout).
  if (!result.stdout.trim()) {
    throw new Error(
      `chronostrace diff failed (exit ${result.status}): ${result.stderr || "empty output"}`
    );
  }
  if (result.status !== 0 && result.status !== 2) {
    throw new Error(
      `chronostrace diff failed with exit code ${result.status}: ${result.stderr || result.stdout}`
    );
  }

  const report = JSON.parse(result.stdout) as TrajectoryDiffReport;
  return {
    compatible: result.status === 0,
    report,
  };
}

export function canonicalizeJson(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(canonicalizeJson);
  }
  if (value !== null && typeof value === "object") {
    const sortedKeys = Object.keys(value as Record<string, unknown>).sort();
    const result: Record<string, unknown> = {};
    for (const k of sortedKeys) {
      result[k] = canonicalizeJson((value as Record<string, unknown>)[k]);
    }
    return result;
  }
  return value;
}

export function sha256CanonicalJson(value: unknown): string {
  const canonical = canonicalizeJson(value);
  const serialized = JSON.stringify(canonical ?? null);
  return createHash("sha256").update(serialized, "utf8").digest("hex");
}

const FNV_OFFSET_BASIS = 0xcbf29ce484222325n;
const FNV_PRIME = 0x100000001b3n;
const MASK_64 = 0xffffffffffffffffn;

function fnv1a64(input: string): bigint {
  const bytes = Buffer.from(input, "utf8");
  let hash = FNV_OFFSET_BASIS;
  for (const byte of bytes) {
    hash ^= BigInt(byte);
    hash = (hash * FNV_PRIME) & MASK_64;
  }
  return hash;
}

/**
 * Matches `chronostrace_core::simhash::compute_simhash` (Unicode-aware alphanumeric + lowercase).
 */
export function computeSimHashHex(text: string): string {
  const normalized = text
    .replace(/[^\p{L}\p{N}\s]/gu, " ")
    .toLowerCase()
    .trim();

  if (!normalized) return "0000000000000000";

  const tokens = normalized.split(/\s+/).filter(Boolean);
  const bitWeights = new Int32Array(64);

  const accumulate = (h: bigint) => {
    for (let i = 0n; i < 64n; i++) {
      if (((h >> i) & 1n) === 1n) {
        bitWeights[Number(i)] += 1;
      } else {
        bitWeights[Number(i)] -= 1;
      }
    }
  };

  if (tokens.length >= 3) {
    for (let i = 0; i <= tokens.length - 3; i++) {
      const shingle = `${tokens[i]} ${tokens[i + 1]} ${tokens[i + 2]}`;
      accumulate(fnv1a64(shingle));
    }
  } else {
    for (const token of tokens) {
      accumulate(fnv1a64(token));
    }
  }

  let fingerprint = 0n;
  for (let i = 0; i < 64; i++) {
    if (bitWeights[i] > 0) {
      fingerprint |= 1n << BigInt(i);
    }
  }

  return fingerprint.toString(16).padStart(16, "0");
}

function extractPromptFromLlmRequest(req: Record<string, unknown>): string {
  const parts: string[] = [];
  if (typeof req.instructions === "string" && req.instructions.length > 0) {
    parts.push(req.instructions);
  }
  if (typeof req.system === "string" && req.system.length > 0) {
    parts.push(req.system);
  } else if (Array.isArray(req.system)) {
    for (const block of req.system) {
      if (block && typeof block === "object" && typeof (block as Record<string, unknown>).text === "string") {
        parts.push((block as Record<string, unknown>).text as string);
      }
    }
  }
  if (Array.isArray(req.messages)) {
    for (const m of req.messages) {
      if (!m || typeof m !== "object") continue;
      const content = (m as Record<string, unknown>).content;
      if (typeof content === "string" && content.length > 0) {
        parts.push(content);
      } else if (Array.isArray(content)) {
        for (const item of content) {
          if (item && typeof item === "object") {
            const rec = item as Record<string, unknown>;
            if (typeof rec.text === "string" && rec.text.length > 0) {
              parts.push(rec.text);
            } else if (typeof rec.content === "string" && rec.content.length > 0) {
              parts.push(rec.content);
            }
          }
        }
      }
    }
  }
  if (typeof req.input === "string" && req.input.length > 0) {
    parts.push(req.input);
  }
  return parts.join("\n");
}

export interface RecordedTurnInput {
  kind: InteractionKind;
  requestPayload: Record<string, unknown>;
  responsePayload: Record<string, unknown>;
  recordedLatencyMs?: number;
  responseStatus?: number;
  responseHeaders?: Record<string, string>;
}

export class CassetteBuilder {
  private nodes: Array<Record<string, unknown>> = [];
  private lastNodeId: string | null = null;
  private readonly similarityThreshold: number;

  constructor(private readonly cassetteId: string, similarityThreshold = 0.85) {
    if (!cassetteId.trim()) {
      throw new RangeError("CassetteBuilder requires a non-empty cassetteId.");
    }
    if (!Number.isFinite(similarityThreshold) || similarityThreshold < 0.5 || similarityThreshold > 1.0) {
      throw new RangeError(
        `similarityThreshold must be finite and within [0.5, 1.0], got ${similarityThreshold}`
      );
    }
    this.similarityThreshold = similarityThreshold;
  }

  addTurn(input: RecordedTurnInput): this {
    const req = { ...input.requestPayload };
    if (input.kind === "McpToolCall") {
      delete req.id;
    }

    let promptText = JSON.stringify(canonicalizeJson(req));
    let structuralTools: unknown = null;

    if (input.kind === "LlmCompletion") {
      promptText = extractPromptFromLlmRequest(req);
      structuralTools = req.tools ?? req.params ?? null;
    } else if (input.kind === "McpToolCall") {
      const method = typeof req.method === "string" ? req.method : "";
      const params = req.params ?? null;
      promptText = `${method}:${JSON.stringify(canonicalizeJson(params))}`;
      structuralTools = { method, params };
    }

    const exactRequestHash = sha256CanonicalJson(req);
    const structuralToolHash = sha256CanonicalJson(structuralTools);
    const promptSimhash = computeSimHashHex(promptText);
    const nodeId = `node_${String(this.nodes.length + 1).padStart(4, "0")}_${exactRequestHash.slice(0, 8)}`;

    const node: Record<string, unknown> = {
      node_id: nodeId,
      parent_id: this.lastNodeId,
      kind: input.kind,
      exact_request_hash: exactRequestHash,
      prompt_simhash: promptSimhash,
      structural_tool_hash: structuralToolHash,
      request_payload: req,
      response_payload: input.responsePayload,
      recorded_latency_ms: input.recordedLatencyMs ?? 15,
    };
    if (input.responseStatus !== undefined) {
      node.response_status = input.responseStatus;
    }
    if (input.responseHeaders !== undefined) {
      node.response_headers = input.responseHeaders;
    }

    this.nodes.push(node);
    this.lastNodeId = nodeId;
    return this;
  }

  /**
   * Serializes the synthetic cassette structure. Because `CassetteBuilder` does
   * not execute the Rust secret scrubber, `metadata.scrubbed` is set to `false`
   * unless processed through `chronostrace` record/verify workflows.
   */
  toJSON(): Record<string, unknown> {
    return {
      version: "1.0",
      cassette_id: this.cassetteId,
      metadata: {
        created_at: new Date().toISOString(),
        similarity_threshold: this.similarityThreshold,
        scrubbed: false,
        scrubber_policy_version: "none",
        redaction_count: 0,
      },
      nodes: this.nodes,
    };
  }

  saveToFile(filePath: string): string {
    const resolved = path.resolve(filePath);
    mkdirSync(path.dirname(resolved), { recursive: true });
    const suffix = randomBytes(8).toString("hex");
    const tmpPath = `${resolved}.${process.pid}.${suffix}.tmp`;
    writeFileSync(tmpPath, JSON.stringify(this.toJSON(), null, 2), {
      encoding: "utf8",
      flag: "wx",
      mode: 0o600,
    });
    renameSync(tmpPath, resolved);
    return resolved;
  }
}

export interface GateOptions {
  maxLatencyMs?: number;
  maxIncreaseMs?: number;
  maxTokens?: number;
  microUsdPerToken?: number;
  maxCostMicroUsd?: number;
  strict?: boolean;
}

export interface GateReport {
  schema_version: 1;
  passed: boolean;
  failures: string[];
  baseline_ms: number;
  candidate_ms: number;
  baseline_tokens: number | null;
  candidate_tokens: number | null;
  estimated_micro_usd: number | null;
  steps: Array<{
    index: number;
    transport: string;
    change: string;
    reason: string | null;
    baseline_ms: number | null;
    candidate_ms: number | null;
  }>;
}

/** Policy failures return a report. Invalid input and process errors throw. */
export function gateCassettes(baseline: string, candidate: string, options: GateOptions = {}): GateReport {
  const args = ["gate", "--baseline", path.resolve(baseline), "--candidate", path.resolve(candidate)];
  for (const [flag, value] of [
    ["--max-latency-ms", options.maxLatencyMs],
    ["--max-increase-ms", options.maxIncreaseMs],
    ["--max-tokens", options.maxTokens],
    ["--micro-usd-per-token", options.microUsdPerToken],
    ["--max-cost-micro-usd", options.maxCostMicroUsd],
  ] as const) {
    if (value === undefined) continue;
    if (!Number.isSafeInteger(value) || value < 0) throw new RangeError(flag);
    args.push(flag, String(value));
  }
  if (options.strict) args.push("--strict");
  const result = spawnSync(resolveChronosTraceBinary(), args, {
    encoding: "utf-8", maxBuffer: 64 * 1024 * 1024,
  });
  if (result.error) throw result.error;
  if ((result.status !== 0 && result.status !== 2) || !result.stdout.trim()) {
    throw new Error(`chronostrace gate failed: ${result.stderr}`);
  }
  const report: GateReport = JSON.parse(result.stdout, (_, value) => {
    if (typeof value === "number" && !Number.isSafeInteger(value)) throw new RangeError("Unsafe gate metric");
    return value;
  });
  if (report.schema_version !== 1 || report.passed !== (result.status === 0)) {
    throw new Error("Unexpected gate report");
  }
  return report;
}
