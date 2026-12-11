"""Package module entrypoint (`python3 -m gypsum_tunnel_align ...`)."""

from __future__ import annotations

import sys
from typing import Sequence

from gypsum_tunnel_align.cli import main as run_main


def entrypoint(argv: Sequence[str] | None = None) -> int:
    """Delegate execution to gypsum_tunnel_align.cli.main."""
    try:
        return run_main(argv)
    except KeyboardInterrupt:
        return 130


def _invoke_from_cli() -> None:
    exit_code = entrypoint(sys.argv[1:])
    raise SystemExit(exit_code)


if __name__ == "__main__":
    _invoke_from_cli()
