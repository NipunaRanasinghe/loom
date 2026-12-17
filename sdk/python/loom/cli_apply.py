"""The dry-run-by-default pair of the commands that write.

A command that changes stored state prints what it would send unless it is given
`--apply`; `--dry-run` is accepted and names the default. Both set `args.dry_run`, so
a command reads one attribute either way.
"""

from __future__ import annotations

import argparse

APPLY_HINT = "dry run: nothing was sent; re-run with --apply to send it"


def add_apply_flags(
    p: argparse.ArgumentParser,
    *,
    sends: str,
    dry_run: str = "print what --apply would send, send nothing",
    terminal: str = "",
) -> None:
    """`--apply` (which `sends`) and `--dry-run` (the default, which does what `dry_run`
    says), mutually exclusive. `terminal`: what the command does instead with neither
    flag at a terminal, for one whose default there is not a dry run."""
    pair = p.add_mutually_exclusive_group()
    there = f"; at a terminal, {terminal}" if terminal else ""
    pair.add_argument(
        "--apply", dest="dry_run", action="store_false", help=f"{sends} (default: dry run{there})"
    )
    pair.add_argument(
        "--dry-run",
        dest="dry_run",
        action="store_true",
        help=f"{dry_run} (the default{' off a terminal' if terminal else ''})",
    )
    p.set_defaults(dry_run=True)
