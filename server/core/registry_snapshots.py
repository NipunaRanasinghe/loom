"""Per-org snapshots of registry rows under the Postgres authority, patched by name.

A registry write's notice names its namespace (`grant_cache.on_namespace`): the snapshot of
that org marks the name pending, and its next use reads that row alone and patches it. A
read under way when a name arrives, whole or of pending names, keeps the name pending in its
result. A move that names nothing (a missed notice, a reconnect's read) drops the org's
snapshot whole. Order does not matter: a patch reads the current row.
docs/architecture/storage-layout.md#cache-generations.
"""

from __future__ import annotations

import contextlib
import random
import time
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field

from server.core import grant_cache, pg_listen
from server.settings import settings

# The lifetime of a snapshot nothing dropped while no verified listener hears notices.
SHORT_S = 30.0  # not a setting: main's registry caches' TTL


def listened_lifetime() -> float:
    """A snapshot's lifetime: under a verified listener, which patches it by name, up to
    `jwt_revocation_max_stale_seconds` less a jitter of up to a tenth, so processes do not
    read again in step; else `SHORT_S`."""
    if not pg_listen.listening():
        return SHORT_S
    return settings.jwt_revocation_max_stale_seconds * (1 - random.uniform(0, 0.1))


@dataclass
class Snapshot[V]:
    """An org's rows by namespace, from the whole read that began at `began` (monotonic)
    when the org's `namespaces` mark was `mark`, with the names heard of since."""

    rows: dict[str, V]
    began: float
    mark: int
    expires: float
    pending: set[str] = field(default_factory=set)

    def may_stand_in(self, org: str, namespace: str | None, max_age_s: float) -> bool:
        """Whether this snapshot may answer for a failed read of `namespace` (every name for
        None): no name asked of is pending, no `namespaces` move of the org was heard since
        its read began, and that read began under `max_age_s` ago."""
        named = namespace in self.pending if namespace is not None else bool(self.pending)
        return (
            not named
            and self.mark == grant_cache.mark(org, grant_cache.NAMESPACES)
            and time.monotonic() - self.began < max_age_s
        )


class _Heard:
    """The names heard while one read runs, and whether a move dropped it."""

    def __init__(self) -> None:
        self.names: set[str] = set()
        self.dropped = False


class OrgSnapshots[V]:
    """Snapshots of one registry cache: `whole(org)` reads every row it keeps of an org,
    `some(org, names)` the rows it keeps among `names`, and `lifetime()` is how long a
    snapshot answers once read."""

    def __init__(
        self,
        whole: Callable[[str], Awaitable[dict[str, V]]],
        some: Callable[[str, list[str]], Awaitable[dict[str, V]]],
        lifetime: Callable[[], float],
    ) -> None:
        self._whole = whole
        self._some = some
        self._lifetime = lifetime
        self._kept: dict[str, Snapshot[V]] = {}
        self._reading: dict[str, list[_Heard]] = {}
        grant_cache.on_namespace(self.heard)

    def clear(self) -> None:
        self._kept.clear()

    def kept(self, org: str) -> Snapshot[V] | None:
        """The org's snapshot, expired or not: what a failed read may serve."""
        return self._kept.get(org)

    def heard(self, org: str, namespace: str | None) -> None:
        """A change of `namespace` in `org` (None: of rows it does not name)."""
        if namespace is None:
            self._kept.pop(org, None)
        elif (hit := self._kept.get(org)) is not None:
            hit.pending.add(namespace)
        for reading in self._reading.get(org, []):
            if namespace is None:
                reading.dropped = True
            else:
                reading.names.add(namespace)

    async def snapshot(self, org: str) -> Snapshot[V]:
        """The org's snapshot: read whole when none is kept or it expired, then each
        pending name read again. Raises what a read raises, leaving the names pending."""
        hit = self._kept.get(org)
        if hit is None or hit.expires <= time.monotonic():
            hit = await self._read_whole(org)
        if hit.pending:
            names = sorted(hit.pending)
            with self._hearing(org) as heard:
                found = await self._some(org, names)
            for name in names:
                hit.rows.pop(name, None)
            hit.rows.update(found)
            # A name heard during the read is pending again, even if a later read cleared
            # it meanwhile: the row this read put back may predate the change.
            hit.pending.difference_update(names)
            hit.pending.update(heard.names)
        return hit

    @contextlib.contextmanager
    def _hearing(self, org: str) -> Iterator[_Heard]:
        """What `heard` takes of `org` while the block reads."""
        heard = _Heard()
        self._reading.setdefault(org, []).append(heard)
        try:
            yield heard
        finally:
            self._reading[org].remove(heard)
            if not self._reading[org]:
                del self._reading[org]

    async def _read_whole(self, org: str) -> Snapshot[V]:
        began = time.monotonic()
        mark = grant_cache.mark(org, grant_cache.NAMESPACES)
        with self._hearing(org) as heard:
            rows = await self._whole(org)
        out = Snapshot(rows, began, mark, time.monotonic() + self._lifetime(), heard.names)
        if not heard.dropped:  # else a move since it began voids it for the next caller
            self._kept[org] = out
        return out
