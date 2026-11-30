#!/usr/bin/env python3
"""Validate ChronosTrace .ctrace cassettes against schemas/ctrace-v1.schema.json."""

from __future__ import annotations

import json
import sys
from pathlib import Path


def main() -> int:
    try:
        import jsonschema
        import yaml
    except ImportError as exc:
        print(f"Missing dependency ({exc}). Install pyyaml and jsonschema.", file=sys.stderr)
        return 2

    # PyYAML implements YAML 1.1 implicit timestamp coercion (turning unquoted
    # ISO-8601 strings emitted by serde_yaml into datetime objects). Strip the
    # timestamp resolver on a subclass copy so YAML 1.2 / JSON Schema semantics apply.
    class JsonCompatibleYamlLoader(yaml.SafeLoader):
        yaml_implicit_resolvers = {
            ch: [
                (tag, regexp)
                for tag, regexp in resolvers
                if tag != "tag:yaml.org,2002:timestamp"
            ]
            for ch, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
        }

    repo_root = Path(__file__).resolve().parent.parent
    schema_path = repo_root / "schemas" / "ctrace-v1.schema.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    jsonschema.Draft202012Validator.check_schema(schema)
    validator = jsonschema.Draft202012Validator(schema)

    targets = [Path(arg) for arg in sys.argv[1:]]
    if not targets:
        fixtures_dir = repo_root / "tests" / "fixtures"
        targets = sorted(fixtures_dir.glob("valid_*.ctrace"))

    if not targets:
        print("No cassette files specified or found in tests/fixtures/valid_*.ctrace.", file=sys.stderr)
        return 1

    failed = 0
    for path in targets:
        data = yaml.load(path.read_text(encoding="utf-8"), Loader=JsonCompatibleYamlLoader)
        errors = sorted(validator.iter_errors(data), key=lambda e: list(e.path))
        if errors:
            failed += 1
            print(f"FAIL: {path}")
            for err in errors:
                loc = ".".join(str(p) for p in err.path) or "<root>"
                print(f"  [{loc}] {err.message}")
        else:
            print(f"PASS: {path}")

    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
