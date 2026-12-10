"""Module entry point enabling `python3 -m galv_knife_reduce` execution."""

from __future__ import annotations

import sys
from typing import Sequence

from .cli import run_cli


def resolve_default_argv(raw_argv: Sequence[str] | None = None) -> list[str]:
    """Return explicit CLI arguments or default to the diagnostic demo command."""
    args = list(sys.argv[1:] if raw_argv is None else raw_argv)
    if not args:
        return ["demo"]
    return args


def entrypoint(raw_argv: Sequence[str] | None = None) -> int:
    """Invoke the galvanizing reduction CLI with normalized arguments."""
    normalized = resolve_default_argv(raw_argv)
    return run_cli(normalized)


if __name__ == "__main__":
    raise SystemExit(entrypoint())
