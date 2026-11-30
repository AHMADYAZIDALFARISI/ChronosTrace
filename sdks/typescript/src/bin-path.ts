import { createRequire } from "node:module";
import path from "node:path";

const PLATFORM_MAP: Record<string, string> = {
  "linux-x64": "@chronostrace/cli-linux-x64-musl",
  "linux-arm64": "@chronostrace/cli-linux-arm64-musl",
  "darwin-x64": "@chronostrace/cli-darwin-x64",
  "darwin-arm64": "@chronostrace/cli-darwin-arm64",
  "win32-x64": "@chronostrace/cli-win32-x64-msvc",
};

function getModuleResolver(): NodeRequire | null {
  try {
    if (typeof import.meta !== "undefined" && typeof import.meta.url === "string") {
      return createRequire(import.meta.url);
    }
  } catch {
    // Fall through to CJS require if import.meta.url is unavailable.
  }
  if (typeof require === "function") {
    return require;
  }
  return null;
}

/**
 * Resolves the native `chronostrace` CLI binary path.
 *
 * Resolution order:
 * 1. `CHRONOSTRACE_BIN_PATH` environment variable (trimmed, if non-empty).
 * 2. Installed platform optional dependency (`@chronostrace/cli-<platform>`).
 * 3. `chronostrace` / `chronostrace.exe` on `PATH`.
 */
export function resolveChronosTraceBinary(): string {
  const override = process.env.CHRONOSTRACE_BIN_PATH?.trim();
  if (override) {
    return override;
  }

  const key = `${process.platform}-${process.arch}`;
  const pkgName = PLATFORM_MAP[key];
  const resolver = getModuleResolver();

  if (pkgName && resolver) {
    try {
      const pkgJsonPath = resolver.resolve(`${pkgName}/package.json`);
      const binName = process.platform === "win32" ? "chronostrace.exe" : "chronostrace";
      return path.join(path.dirname(pkgJsonPath), "bin", binName);
    } catch {
      // Optional platform package not installed; fall back to PATH lookup.
    }
  }

  return process.platform === "win32" ? "chronostrace.exe" : "chronostrace";
}
