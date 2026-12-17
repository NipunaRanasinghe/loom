"""Each web process's listener for cache generations under the Postgres authority: it hears
the notices `server/core/pg_generations.py` sends and moves the grant cache's marks, in
place of the `loom.acl_versions` poll. The session, its probe, ping and fallback poll:
docs/architecture/storage-layout.md#cache-generations.

The workers child and the CLI run no listener: they keep no marks and live on the TTL, and
their blacklist checks read the blacklist generations on the pool (`blacklist_guard`).
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
import uuid
from typing import Any

from server.core import grant_cache, pg, pg_generations
from server.core.logging_config import log_value
from server.settings import settings

log = logging.getLogger(__name__)

_FIRST_DELAY_S = 0.25  # not a setting: doubled after each unverified session

_warned: set[str] = set()
_verified = False  # a session of this process hears its own probe


def listening() -> bool:
    """Whether a verified session listens and was heard within the stale bound: a named
    notice then reaches this process's registry caches (`server.core.registry_snapshots`)."""
    return _verified and grant_cache.fresh()


def start() -> asyncio.Task[None]:
    """Listen until cancelled, opening the session again whenever it ends, after a jittered
    delay that doubles while sessions end unverified."""
    return asyncio.get_running_loop().create_task(_run(), name="loom-cache-generations")


async def poll() -> None:
    """Read every generation on the pool and move the marks that moved: the boot's first
    read, and the poll while no verified session listens. A failure keeps the marks, which
    `grant_cache._writes` stops trusting past the stale bound."""
    grant_cache.watch()
    try:
        rows = await pg.fetch(pg_generations.READ_ALL)
    except Exception as e:  # noqa: BLE001 — a failed read keeps the marks; staleness refuses the cache
        _warn_once("poll", "cannot read the cache generations; cached grants expire: %s", e)
        return
    _warned.discard("poll")
    _read(rows)


async def _run() -> None:
    global _verified
    from server.core.ch import set_query_tag

    set_query_tag("cache_generations.listen")
    delay = _FIRST_DELAY_S
    while True:
        session = _Session()
        try:
            await session.run()
        except Exception as e:  # noqa: BLE001 — a lost session opens again; the poll keeps the marks moving
            _warn_once("session", "the listen session ended; polling until it is back: %s", e)
        finally:
            _verified = False
        if session.verified:
            delay = _FIRST_DELAY_S
        await _poll_for(random.uniform(delay / 2, delay))
        delay = min(delay * 2, settings.acl_watermark_max_stale_seconds)


async def _poll_for(seconds: float) -> None:
    end = time.monotonic() + seconds
    while True:
        await poll()
        left = end - time.monotonic()
        if left <= 0:
            return
        await asyncio.sleep(min(settings.acl_watermark_poll_seconds, left))


class _Session:
    """One listen session, from its LISTEN to its end."""

    def __init__(self) -> None:
        self.verified = False
        self.nonce = uuid.uuid4().hex
        self.probed = False
        self.opened = time.monotonic()

    async def run(self) -> None:
        global _verified
        async with pg.listen_session() as conn:
            notices: asyncio.Queue[str | None] = asyncio.Queue()
            conn.add_termination_listener(lambda _conn: notices.put_nowait(None))
            await conn.add_listener(
                pg_generations.CHANNEL,
                lambda _conn, _pid, _channel, payload: notices.put_nowait(payload),
            )
            _read(await conn.fetch(pg_generations.READ_ALL, timeout=_statement_s()))
            await self._probe()
            tick = time.monotonic() + settings.acl_watermark_poll_seconds
            quiet = True  # nothing heard since the last tick
            while True:
                try:
                    payload = await asyncio.wait_for(notices.get(), tick - time.monotonic())
                except TimeoutError:
                    await self._tick(conn, quiet)
                    tick = time.monotonic() + settings.acl_watermark_poll_seconds
                    quiet = True
                    continue
                if payload is None:
                    raise ConnectionError("the server ended the listen session")
                quiet = False
                if payload == f"probe:{self.nonce}":
                    self.verified = _verified = True
                    _warned.discard("session")
                    log.info("cache generations: listening")
                elif not payload.startswith("probe:"):
                    _heard(payload)
                if self.verified:
                    grant_cache.heard()

    async def _probe(self) -> None:
        """Send this session's probe from the pool, so it travels as other processes'
        notices do; a probe that could not be sent is tried again at the next tick."""
        try:
            await pg_generations.send([f"probe:{self.nonce}"])
        except Exception as e:  # noqa: BLE001 — unverified, the process keeps polling
            _warn_once("probe", "cannot send the listen probe: %s", e)
            return
        _warned.discard("probe")
        self.probed = True

    async def _tick(self, conn: Any, quiet: bool) -> None:
        if not self.verified:
            await poll()
            if not self.probed:
                await self._probe()
            elif time.monotonic() - self.opened > settings.acl_watermark_max_stale_seconds:
                _warn_once(
                    "unverified",
                    "the listen session hears no notices (a transaction-mode pooler?); "
                    "polling the cache generations instead",
                )
        if quiet:
            await conn.fetchval("SELECT 1", timeout=settings.acl_watermark_max_stale_seconds)
            if self.verified:
                grant_cache.heard()


def _read(rows: list[Any]) -> None:
    grant_cache.generations_read(
        (str(r["org"]), str(r["kind"]), int(r["generation"])) for r in rows
    )
    grant_cache.heard()


def _heard(payload: str) -> None:
    """Apply one notice, `kind:generation:org[:namespace]`."""
    parts = payload.split(":", 3)
    try:
        kind, generation, org = parts[0], int(parts[1]), parts[2]
    except (IndexError, ValueError):
        _warn_once("notice", "a notice that does not parse: %s", payload)
        return
    grant_cache.generation_heard(org, kind, generation, parts[3] if len(parts) == 4 else "")


def _statement_s() -> float:
    return settings.pg_statement_timeout_ms / 1000


def _warn_once(what: str, message: str, *args: object) -> None:
    if what not in _warned:
        _warned.add(what)
        log.warning("cache generations: " + message, *(log_value(a) for a in args))
