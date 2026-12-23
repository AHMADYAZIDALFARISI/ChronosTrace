"""Pytest plugin for deterministic ChronosTrace LLM/MCP replay and chaos testing."""

from .gate import gate_cassettes
from .plugin import ChronosTraceContext, resolve_chronostrace_binary

__all__ = [
    "ChronosTraceContext",
    "__version__",
    "gate_cassettes",
    "resolve_chronostrace_binary",
]
__version__ = "0.3.0"
