#!/usr/bin/env python3
"""The security mirrors' sender for a CI server under the Postgres authority whose web
processes run no background work (LOOM_BACKGROUND_WORKERS=off).

A registry write answers once its mirror row is in ClickHouse, and only a process that
runs background work holds a mirror's sender (`server.memory.app.pg_lanes`). This process
stands for a deployment's worker process: it holds each mirror table's sender and takes
no publication lane, so the tests still claim memory deliveries themselves. It reads the
server's environment and runs until it is stopped.

Usage:
    python dev/ci_mirror_sender.py
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from server.core import pg
from server.core.ch import get_client
from server.core.logging_config import configure_logging
from server.memory.app import pg_lanes
from server.wiring import wire


async def main() -> int:
    if not pg.enabled():
        print("ci_mirror_sender: needs LOOM_STORAGE_AUTHORITY=postgres", file=sys.stderr)
        return 2
    configure_logging()
    wire()  # registers the mirrors
    await get_client().connect()
    await pg_lanes.run_senders()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
