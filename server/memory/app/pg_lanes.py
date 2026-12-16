"""The publication lanes: in Postgres mode, `LOOM_PG_PUBLISH_LANES` lanes a cell take the
deliveries whose lease ran out and publish them, a pass at a time
(`pg_delivery.lane_pass`).

A lane is a slot, a row of `loom.leases` named `publish_lane/<i>`. Each serving process
keeps a presence row, `publisher/<holder>`, and holds at most ceil(lanes / live presence
rows) slots: each second it takes a free slot while it holds fewer and gives one back
while it holds more, so no process keeps every slot while another holds none. Any lane
claims any due delivery, so a dead lane strands only what it claimed, for its lease, and
its slot frees at its TTL. A lane passes every `LOOM_PG_PUBLISH_INTERVAL_MS`, but no more
often than every `MIN_PAUSE_S`; a pass that lands nothing and gets no outcome puts the lane
in outage mode, a tenth of the rows once a second, until a pass lands. Before the first
pass the process reads each sent table's partition key once (`pg_publish.read_partitions`).
Each check also counts the slots with a live row and reads `synchronous_standby_names`,
for the gauges (`loom.pg.publish_lane_unheld_s`, `loom.pg.sync_standbys_dropped`), and logs
an error when the standbys a commit waits for are dropped; publishing goes on.

Each check also tries to take the lease of every registered security mirror's sender,
`mirror_sender/<table>` (`server.core.pg_mirrors`): one sender per table in the cell, since
two quorum inserts into one replicated table refuse each other. Its holder sends the table
in a task of its own beside the lanes, so a send waiting on its quorum never delays memory
publication; it passes again at once while due rows remain, and goes to the same outage
pacing as a lane. On a stop, each lane and sender ends its pass and the process deletes
its slot, sender and presence rows. storage-authority.md, "Delivery".
"""

from __future__ import annotations

import asyncio
import contextvars
import logging
import math
import time
from collections.abc import Coroutine
from dataclasses import dataclass
from typing import Any

from server.core import leases, pg, pg_mirrors, pg_profile
from server.core.ch import set_query_tag
from server.core.error_summary import error_summary
from server.memory.app import pg_delivery
from server.memory.store import pg_publish
from server.observability import pg_pipeline
from server.settings import settings

log = logging.getLogger(__name__)

# The lanes' statements carry this query tag and no quota key: usage_cost_rollup splits
# their ClickHouse work by each org's published revisions (`pub.rows`).
TAG = "pg_lanes"
PRESENCE = "publisher/"
SLOT = "publish_lane/"
# not a setting: how long the slots and presence row of a process that died stay held
TTL_S = 10.0
# not a setting: how often a process looks for a slot to take or give back
CHECK_S = 1.0
# not a setting: outage mode's pass interval; re-claims stay near lanes × a tenth of a batch
OUTAGE_PAUSE_S = 1.0
# A lane's shortest pause, so LOOM_PG_PUBLISH_INTERVAL_MS 0 (a request's flush at once)
# does not send Postgres claim after claim.
# not a setting: a floor under that setting, not a knob of its own
MIN_PAUSE_S = 0.05
# not a setting: how long a stop waits for the lanes' passes and sends alone to end
STOP_WAIT_S = 5.0


@dataclass
class _Sender:
    """A mirror table's sender in this process: its lease, and how long its last pass
    took (for `loom.pg.mirror_pass_s`)."""

    lease: leases.Lease
    pass_s: float = 0.0


class Lanes:
    """This process's presence row, the lane slots it holds and a task for each lane."""

    def __init__(self, holder: str | None = None) -> None:
        self.holder = holder or leases.default_holder()
        self.presence: leases.Lease | None = None
        self.slots: dict[int, leases.Lease] = {}
        # The mirror tables this process sends.
        self.senders: dict[str, _Sender] = {}
        self.tasks: set[asyncio.Task[None]] = set()
        # The task running `run`.
        self.runner: asyncio.Task[None] | None = None
        self.stopping = False
        # Whether the last check found the standbys named; None before the first.
        self.standbys: bool | None = None
        # When a check first found a slot with no live row, since every slot last had one
        # (monotonic); None while each has one.
        self.unheld_since: float | None = None

    async def run(self) -> None:
        """Read the sent tables' partition keys, then check the slots each second until
        the stop."""
        set_query_tag(TAG)
        while not self.stopping:
            try:
                pg_delivery.split_sends(await pg_publish.read_partitions())
                break
            except Exception as e:  # noqa: BLE001 — no lane passes before the keys are read
                log.warning("pg_lanes: partition keys not read: %s", error_summary(e))
            await asyncio.sleep(CHECK_S)
        while not self.stopping:
            try:
                await self.balance()
            except Exception as e:  # noqa: BLE001 — the next check tries again
                log.warning("pg_lanes: slots not checked: %s", error_summary(e))
            await asyncio.sleep(CHECK_S)

    async def balance(self) -> None:
        """One check: the presence row kept, the slots lost given up, then one slot given
        back, or free ones taken, toward this process's share."""
        if self.presence is None or self.presence.lost:
            self.presence = await leases.take(
                PRESENCE + self.holder, ttl_s=TTL_S, renew=True, holder=self.holder
            )
            if self.presence is None:
                return
        for i, slot in list(self.slots.items()):
            if slot.lost:
                await self._give_back(i)
        lanes = settings.pg_publish_lanes
        share = math.ceil(lanes / max(1, await leases.live_rows(PRESENCE)))
        if len(self.slots) > share:
            await self._give_back(max(self.slots))
        for i in range(lanes):
            if len(self.slots) >= share:
                break
            if i in self.slots:
                continue
            taken = await leases.take(f"{SLOT}{i}", ttl_s=TTL_S, renew=True, holder=self.holder)
            if taken is not None:
                self._start(i, taken)
        await self._take_senders()
        await self._check(lanes)

    async def _take_senders(self) -> None:
        """Give up a sender lease lost, and try to take each mirror table's that no
        process holds."""
        for table, sender in list(self.senders.items()):
            if sender.lease.lost:
                del self.senders[table]
                pg_mirrors.drop_sender_reading(table)
                await sender.lease.release()
        for table in pg_mirrors.tables():
            if table in self.senders:
                continue
            name = pg_mirrors.SENDER + table
            taken = await leases.take(name, ttl_s=TTL_S, renew=True, holder=self.holder)
            if taken is not None:
                sender = self.senders[table] = _Sender(taken)
                self._spawn(self._sender(table, sender), f"mirror-sender-{table}")

    def _start(self, i: int, slot: leases.Lease) -> None:
        self.slots[i] = slot
        self._spawn(self._lane(i, slot), f"pg-lane-{i}")

    def _spawn(self, work: Coroutine[Any, Any, None], name: str) -> None:
        # A context of its own: no caller's query tag or budget is charged for its passes.
        task = asyncio.get_running_loop().create_task(
            work, name=name, context=contextvars.Context()
        )
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _give_back(self, i: int) -> None:
        """Stop lane `i` after its pass and delete its slot row: another lane may take the
        slot at once, since any lane claims any due delivery."""
        await self.slots.pop(i).release()

    async def _lane(self, i: int, slot: leases.Lease) -> None:
        set_query_tag(TAG)
        outage = False
        while not self.stopping and self.slots.get(i) is slot:
            began = time.monotonic()
            if slot.held:
                outage = await _pass(i, outage)
            interval = max(MIN_PAUSE_S, settings.pg_publish_interval_ms / 1000)
            pause = OUTAGE_PAUSE_S if outage else interval
            await asyncio.sleep(max(0.0, pause - (time.monotonic() - began)))

    async def _sender(self, table: str, sender: _Sender) -> None:
        set_query_tag(TAG)
        outage = False
        while not self.stopping and self.senders.get(table) is sender:
            began = time.monotonic()
            more = False
            if sender.lease.held:
                outage, more = await _send_pass(table, outage, sender.lease)
                sender.pass_s = time.monotonic() - began
            interval = max(MIN_PAUSE_S, settings.pg_publish_interval_ms / 1000)
            pause = OUTAGE_PAUSE_S if outage else 0.0 if more else interval
            await asyncio.sleep(max(0.0, pause - (time.monotonic() - began)))

    async def _check(self, lanes: int) -> None:
        """The cell's slots and standbys, for the gauges: how long a slot has had no live
        row, and whether the standbys a commit waits for are dropped, which only
        LOOM_PG_DURABILITY=synchronous asks for (its boot refuses none named)."""
        held = await leases.live_named([f"{SLOT}{i}" for i in range(lanes)])
        now = time.monotonic()
        if held >= lanes:
            self.unheld_since = None
        elif self.unheld_since is None:
            self.unheld_since = now
        names, _ = await pg_profile.standby_state()
        named = bool(names.strip())
        if self.standbys and not named:
            log.error(
                "pg_lanes: synchronous_standby_names is empty: a commit is acknowledged on "
                "the primary alone, and a failover can lose a revision already published"
            )
        elif self.standbys is False and named:
            log.info("pg_lanes: synchronous_standby_names names standbys again")
        self.standbys = named
        unheld_s = 0.0 if self.unheld_since is None else now - self.unheld_since
        dropped = not named and settings.pg_durability == "synchronous"
        pg_pipeline.set_lane_check(pg_pipeline.LaneCheck(unheld_s, dropped))
        for table, sender in self.senders.items():
            reading = pg_mirrors.SenderReading(await pg_mirrors.backlog(table), sender.pass_s)
            pg_mirrors.set_sender_reading(table, reading)

    async def stop(self, timeout_s: float = STOP_WAIT_S) -> None:
        """End each lane's pass, the sends alone with them, within `timeout_s`, then
        delete the slot and presence rows."""
        self.stopping = True
        until = time.monotonic() + timeout_s
        if self.runner is not None:
            self.runner.cancel()  # a take it is sending releases what it wrote
            await asyncio.gather(self.runner, return_exceptions=True)
        if self.tasks:
            _, pending = await asyncio.wait(set(self.tasks), timeout=timeout_s)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        await pg_delivery.drain_alone(max(0.0, until - time.monotonic()))
        held = [
            *self.slots.values(),
            *(sender.lease for sender in self.senders.values()),
            *([self.presence] if self.presence else []),
        ]
        for table in self.senders:
            pg_mirrors.drop_sender_reading(table)
        self.slots.clear()
        self.senders.clear()
        await asyncio.gather(*(leases.release_shielded(lease) for lease in held))


async def _pass(i: int, outage: bool) -> bool:
    """One pass of lane `i`; returns whether the lane is in outage mode after it: a pass
    that landed nothing and got no outcome starts it, one that landed ends it."""
    try:
        done = await pg_delivery.lane_pass(outage=outage, lane=i)
    except Exception as e:  # noqa: BLE001 — the lane goes on; the next pass tries again
        log.warning("pg_lanes: lane %d pass failed: %s", i, error_summary(e))
        return outage
    if done.published:
        log.log(
            logging.INFO if outage else logging.DEBUG,
            "pg_lanes: lane %d published %d revisions",
            i,
            done.published,
        )
        return False
    if done.unanswered and not outage:
        log.warning("pg_lanes: lane %d: a pass landed nothing and got no answer; outage mode", i)
        return True
    return outage


async def _send_pass(table: str, outage: bool, lease: leases.Lease) -> tuple[bool, bool]:
    """One pass of `table`'s mirror sender; returns whether it is in outage mode after it,
    as a lane's `_pass` judges, and whether it landed a full batch, so more may be due."""
    try:
        done = await pg_mirrors.send_pass(table, outage=outage, held=lambda: lease.held)
    except Exception as e:  # noqa: BLE001 — the sender goes on; the next pass tries again
        log.warning("pg_lanes: mirror sender of %s failed: %s", table, error_summary(e))
        return outage, False
    if done.landed:
        return False, done.claimed >= settings.pg_delivery_batch_rows
    if done.unanswered and not outage:
        log.warning("pg_lanes: mirror sender of %s landed nothing and got no answer", table)
        return True, False
    return outage, False


_lanes: Lanes | None = None


async def run_senders() -> None:
    """Hold and run the security mirrors' senders, with no lane slot and no presence row,
    until cancelled: the process that stands for a deployment's worker process beside web
    processes that run no background work (dev/ci_mirror_sender.py), so a registry write
    lands while those processes leave memory deliveries alone."""
    lanes = Lanes()
    set_query_tag(TAG)
    try:
        while True:
            try:
                await lanes._take_senders()
            except Exception as e:  # noqa: BLE001 — the next check tries again
                log.warning("pg_lanes: senders not checked: %s", error_summary(e))
            await asyncio.sleep(CHECK_S)
    finally:
        await lanes.stop()


def start() -> asyncio.Task[None] | None:
    """This process's lanes, in Postgres mode with delivery on (`LOOM_PG_DELIVERY_ENABLED`);
    None otherwise. ClickHouse-only runs none, and so does a process that runs no
    background work (`LOOM_BACKGROUND_WORKERS` off, or auto outside the deployment)."""
    global _lanes
    if not pg.enabled() or not settings.pg_delivery_enabled:
        return None
    if settings.workers_mode() == "off":
        return None
    _lanes = Lanes()
    _lanes.runner = asyncio.get_running_loop().create_task(
        _lanes.run(), name="pg-lanes", context=contextvars.Context()
    )
    return _lanes.runner


async def stop() -> None:
    """At shutdown: the lanes end their passes and give up their rows."""
    global _lanes
    lanes, _lanes = _lanes, None
    if lanes is not None:
        await lanes.stop()
