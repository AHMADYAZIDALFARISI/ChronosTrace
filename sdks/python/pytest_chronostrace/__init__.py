"""Pytest plugin for deterministic ChronosTrace LLM/MCP replay and chaos testing."""

from .plugin import ChronosTraceContext, resolve_chronostrace_binary

__all__ = ["ChronosTraceContext", "resolve_chronostrace_binary", "__version__"]
__version__ = "0.2.0"
