"""The router's directory against a real Postgres (server/router/directory.py,
schemas/router_migrations/): its migrations, one org placed once by two cells asking at
the same moment, the quota held under concurrency, placements no statement can change,
readiness on the columns the build reads, a cell's capacity and placement reads, and the
operator's changes with their audit.
Needs LOOM_ROUTER_PG_DSN: a database of its own, never a cell's."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import ANY
from urllib.parse import urlsplit, urlunsplit

import pytest

from server.core import cell
from server.router import directory, routing
from server.settings import settings


async def _observed(name: str) -> directory.Control:
    try:
        found = await directory.attach_read(name)
    except directory.NoSuchCell:
        return directory.Control({}, uuid.UUID(int=0))
    values = {
        key: getattr(found.row, key) if hasattr(found.row, key) else getattr(found, key)
        for key in directory.CONTROL_FIELDS
    }
    return directory.Control(values, found.row.mutation_generation)


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch):
    from tests.integration._pg_database import create_database, drop_database

    admin_dsn = os.environ.get("LOOM_ROUTER_PG_DSN") or pytest.skip("LOOM_ROUTER_PG_DSN not set")
    name, value = await create_database(admin_dsn)
    monkeypatch.setattr(settings, "router_pg_dsn", value)
    monkeypatch.setattr(directory, "_pool", None)
    async with contextlib.AsyncExitStack() as cleanup:
        cleanup.push_async_callback(drop_database, admin_dsn, name)
        cleanup.push_async_callback(directory.close)
        try:
            yield value
        except BaseException:  # Owned cleanup cannot replace the first failure.
            with contextlib.suppress(BaseException):
                await cleanup.aclose()
            raise


@pytest.fixture
async def own_dsn(dsn: str, monkeypatch: pytest.MonkeyPatch):
    """A directory database of the test's own: a test that registers a first cell sees no
    other test's first cell, and no other test sees its."""
    import asyncpg

    name = f"loom_router_t{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(dsn)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        own = urlunsplit(urlsplit(dsn)._replace(path=f"/{name}"))  # its query kept
        monkeypatch.setattr(settings, "router_pg_dsn", own)
        monkeypatch.setattr(directory, "_pool", None)
        try:
            yield own
        finally:
            await directory.close()
            await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
    finally:
        await admin.close()


async def _cell(conn, name: str, *, limit: int | None = None) -> None:
    await conn.execute(
        "INSERT INTO loom_router.cells (cell, host, state, mode, placements_max, "
        "credential_sha256, deployment_id) VALUES ($1, $2, 'serving', 'enforced', $3, $4, $5)",
        name,
        f"{name}.example.test",
        limit,
        hashlib.sha256(name.encode()).hexdigest(),
        f"dep-{name}",
    )


def _never(_row: directory.Cell) -> str:
    return ""


@pytest.mark.asyncio
async def test_the_directory_places_once_and_holds_the_quota(dsn: str) -> None:
    import asyncpg

    assert isinstance(await directory.migrate(), list)
    assert await directory.migrate() == []  # applied once
    # Every pool connection commits synchronously under read committed, and the server
    # bounds its statements and idle transactions.
    async with (await directory.pool()).acquire() as pooled:
        shown = {
            name: await pooled.fetchval(f"SHOW {name}")
            for name in (
                "synchronous_commit",
                "default_transaction_isolation",
                "statement_timeout",
                "idle_in_transaction_session_timeout",
            )
        }
    assert shown == {
        "synchronous_commit": "on",
        "default_transaction_isolation": "read committed",
        "statement_timeout": "10s",
        "idle_in_transaction_session_timeout": "20s",
    }
    a, b, q = (f"it-{uuid.uuid4().hex[:8]}" for _ in range(3))
    conn = await asyncpg.connect(dsn)
    try:
        await _cell(conn, a)
        await _cell(conn, b)
        await _cell(conn, q, limit=3)
        # Two cells place one org at the same moment: the org's lock is held while both
        # wait, so both run with no placement yet, and both read back one winner.
        org = f"org-{uuid.uuid4().hex[:8]}"
        holder = await asyncpg.connect(dsn)
        try:
            tx = holder.transaction()
            await tx.start()
            await holder.execute(
                "SELECT pg_advisory_xact_lock($1, hashtext($2))", directory._PLACE_LOCK, org
            )
            racing = asyncio.gather(
                directory.place(org, a, _never, actor="operator"),
                directory.place(org, b, _never, actor="operator"),
            )
            # Both placements wait before it is released: the first on the org's lock, the
            # second on the name lock the first holds.
            for _ in range(100):
                waiting = await conn.fetchval(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' "
                    "AND classid::bigint = ANY($1::bigint[]) AND NOT granted",
                    [directory._PLACE_LOCK, directory._NAME_LOCK],
                )
                if waiting == 2:
                    break
                await asyncio.sleep(0.05)
            assert waiting == 2
            await tx.rollback()
            winners = await racing
        finally:
            await holder.close()
        assert winners[0] == winners[1] and winners[0][0] in (a, b)
        assert winners[0][1] == f"dep-{winners[0][0]}"
        assert await directory.lookup(org) == (winners[0][0], f"{winners[0][0]}.example.test")
        audit = await conn.fetch(
            "SELECT actor FROM loom_router.audit WHERE action = 'place' AND detail->>'org' = $1",
            org,
        )
        assert [r["actor"] for r in audit] == ["operator", "operator"]
        # Ten concurrent placements in a cell with room for three: three are written.
        results = await asyncio.gather(
            *(directory.place(f"{q}-{i}", q, _never, actor="operator") for i in range(10)),
            return_exceptions=True,
        )
        assert sum(isinstance(r, tuple) for r in results) == 3
        assert sum(isinstance(r, directory.PlacementRefused) for r in results) == 7
        assert await conn.fetchval("SELECT placed FROM loom_router.cells WHERE cell = $1", q) == 3
        held = await conn.fetchval("SELECT count(*) FROM loom_router.placements WHERE cell = $1", q)
        assert held == 3
        # An org placed already answers its cell, whatever the quota or the cell's state.
        placed = next(f"{q}-{i}" for i, r in enumerate(results) if isinstance(r, tuple))
        assert await directory.place(placed, q, lambda _r: "closed", actor="operator") == (
            q,
            f"dep-{q}",
        )
        # A refusal judged on the locked row writes nothing.
        with pytest.raises(directory.PlacementRefused, match="closed"):
            await directory.place(f"new-{a}", a, lambda _r: "closed", actor="operator")
        assert await directory.lookup(f"new-{a}") is None
        # Routing reads every cell with its upstream address ('' until attach writes it).
        cells, _aliases = await directory.routing()
        routed = {c["cell"]: c for c in cells}
        assert routed[a]["upstream_url"] == "" and routed[a]["host"] == f"{a}.example.test"
        # The state read answers only the first cell: none of these, until one is marked.
        assert await directory.first_cell_named(a) is None
        earlier = await conn.fetchval("SELECT cell FROM loom_router.cells WHERE is_first")
        await conn.execute("UPDATE loom_router.cells SET is_first = false WHERE is_first")
        try:
            await conn.execute("UPDATE loom_router.cells SET is_first = true WHERE cell = $1", a)
            row = await directory.first_cell_named(a)
            assert row is not None and row.is_first and row.cell == a
            assert await directory.first_cell_named(b) is None
        finally:
            await conn.execute("UPDATE loom_router.cells SET is_first = false WHERE cell = $1", a)
            if earlier is not None:
                await conn.execute(
                    "UPDATE loom_router.cells SET is_first = true WHERE cell = $1", earlier
                )
        # A credential's hash names one cell: a second cell cannot record it.
        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute(
                "INSERT INTO loom_router.cells (cell, host, state, credential_sha256, "
                "deployment_id) VALUES ($1, $2, 'attaching', $3, $4)",
                f"dup-{a}",
                f"dup-{a}.example.test",
                hashlib.sha256(a.encode()).hexdigest(),
                f"dep-dup-{a}",
            )
        # A placement is written once: no update, delete or truncate. A plain truncate is
        # refused first by the org directory's foreign key, a cascading one by the trigger.
        for sql, args in (
            ("UPDATE loom_router.placements SET cell = cell WHERE org = $1", (org,)),
            ("DELETE FROM loom_router.placements WHERE org = $1", (org,)),
            ("TRUNCATE loom_router.placements CASCADE", ()),
        ):
            with pytest.raises(asyncpg.RaiseError):
                await conn.execute(sql, *args)
        with pytest.raises(asyncpg.FeatureNotSupportedError, match="foreign key"):
            await conn.execute("TRUNCATE loom_router.placements")
    finally:
        await conn.close()
        await directory.close()


@pytest.mark.asyncio
async def test_a_cells_capacity_read_returns_its_limits_and_the_statement_time(
    dsn: str,
) -> None:
    import asyncpg

    await directory.migrate()
    name = f"it-{uuid.uuid4().hex[:8]}"
    conn = await asyncpg.connect(dsn)
    try:
        await _cell(conn, name, limit=5)
    finally:
        await conn.close()
    before = datetime.now(UTC)
    found = await directory.capacity(name)
    assert found is not None
    assert (found.cell, found.deployment_id, found.placed, found.placements_max) == (
        name,
        f"dep-{name}",
        0,
        5,
    )
    assert found.closed is False and found.credential_next_sha256 is None
    assert found.holds(hashlib.sha256(name.encode()).hexdigest())
    assert found.observed_at.tzinfo is not None and found.observed_at >= before - timedelta(
        seconds=5
    )
    assert await directory.capacity(f"it-{uuid.uuid4().hex[:8]}") is None


@pytest.mark.asyncio
async def test_a_cells_placement_read_names_the_orgs_cell_and_places_nothing(dsn: str) -> None:
    import asyncpg

    await directory.migrate()
    here, there = (f"it-{uuid.uuid4().hex[:8]}" for _ in range(2))
    placed, unplaced = (f"org-{uuid.uuid4().hex[:8]}" for _ in range(2))
    conn = await asyncpg.connect(dsn)
    try:
        await _cell(conn, here)
        await _cell(conn, there)
        await directory.place(placed, there, _never, actor="operator")
        credential = hashlib.sha256(here.encode()).hexdigest()
        assert await directory.placement_read(here, placed) == directory.PlacementRead(
            credential, None, there
        )
        assert await directory.placement_read(here, unplaced) == directory.PlacementRead(
            credential, None, None
        )
        assert await directory.placement_read(f"it-{uuid.uuid4().hex[:8]}", placed) is None
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM loom_router.placements WHERE org = $1", unplaced
            )
            == 0
        )
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_the_router_is_unready_without_a_column_it_reads(dsn: str) -> None:
    await directory.migrate()
    try:
        await directory.ping()  # reads every column this build needs
        # Without a column this build reads (before `loom router migrate`), it is unready:
        # each column list is pointed at a missing column, leaving the schema alone.
        for name in ("_CELL", "_ROUTING"):
            with pytest.MonkeyPatch.context() as mp:
                mp.setattr(directory, name, getattr(directory, name).replace("cell,", "no_col,", 1))
                with pytest.raises(directory.DirectoryUnavailable):
                    await directory.ping()
    finally:
        await directory.close()


@pytest.mark.asyncio
async def test_operator_changes_write_the_row_and_its_audit(dsn: str) -> None:
    import asyncpg

    await directory.migrate()
    a, b, q = (f"it-{uuid.uuid4().hex[:8]}" for _ in range(3))
    conn = await asyncpg.connect(dsn)
    try:
        await _cell(conn, a)
        await _cell(conn, b)
        await _cell(conn, q, limit=3)

        async def row(cell: str) -> dict[str, Any]:
            got = await conn.fetchrow("SELECT * FROM loom_router.cells WHERE cell = $1", cell)
            assert got is not None
            return dict(got)

        # The operator's changes: a limit, and a credential rotation with its refusals.
        # Each writes the fields it names and updated_at, and leaves every other column.
        before = await row(b)
        limited = await directory.set_limit(
            b, closed=True, placements_max=7, expected=await _observed(b)
        )
        assert (limited.closed, limited.placements_max) == (True, 7)
        after = await row(b)
        assert after["updated_at"] > before["updated_at"]
        changed = {"closed": True, "placements_max": 7, "updated_at": after["updated_at"]}
        assert after == {**before, **changed}
        cleared = await directory.set_limit(b, placements_max=None, expected=await _observed(b))
        assert (cleared.closed, cleared.placements_max) == (True, None)  # closed is kept
        assert await row(b) == {**after, "placements_max": None, "updated_at": ANY}
        with pytest.raises(ValueError):
            await directory.set_limit(
                b, expected=await _observed(b)
            )  # nothing to set: no statement
        with pytest.raises(ValueError):
            await directory.rotate_credential(
                b, "finsh", expected=await _observed(b)
            )  # no such step: nothing written
        with pytest.raises(ValueError):
            await directory.rotate_credential(
                b, "next", expected=await _observed(b)
            )  # no hash to record
        with pytest.raises(ValueError):
            await directory.rotate_credential(
                b, "finish", "c" * 64, expected=await _observed(b)
            )  # a hash finish ignores
        with pytest.raises(directory.NoSuchCell):
            await directory.set_limit(
                f"nope-{b}", closed=True, expected=await _observed(f"nope-{b}")
            )
        sha_b = hashlib.sha256(b.encode()).hexdigest()
        with pytest.raises(directory.OperatorRefused, match="records that credential hash"):
            await directory.rotate_credential(
                a, "next", sha_b, expected=await _observed(a)
            )  # b's current hash
        with pytest.raises(directory.OperatorRefused, match="no next credential"):
            await directory.rotate_credential(a, "finish", expected=await _observed(a))
        new = hashlib.sha256(f"new-{a}".encode()).hexdigest()
        before = await row(a)
        assert (
            await directory.rotate_credential(a, "next", new, expected=await _observed(a))
        ).credential_next_sha256 == new
        assert await row(a) == {**before, "credential_next_sha256": new, "updated_at": ANY}
        assert (await directory.credentials())[a] == (hashlib.sha256(a.encode()).hexdigest(), new)
        with pytest.raises(directory.OperatorRefused, match="already cell .* next credential"):
            await directory.rotate_credential(
                a, "next", new, expected=await _observed(a)
            )  # this change, retried
        with pytest.raises(directory.OperatorRefused, match="another next credential pending"):
            await directory.rotate_credential(a, "next", "e" * 64, expected=await _observed(a))
        with pytest.raises(directory.OperatorRefused, match="records that credential hash"):
            await directory.rotate_credential(
                b, "next", new, expected=await _observed(b)
            )  # a's next hash
        # Two cells asking for one next hash at once: the directory lock lets one in.
        raced = hashlib.sha256(f"raced-{a}".encode()).hexdigest()
        both = await asyncio.gather(
            directory.rotate_credential(b, "next", raced, expected=await _observed(b)),
            directory.rotate_credential(q, "next", raced, expected=await _observed(q)),
            return_exceptions=True,
        )
        assert sum(isinstance(r, directory.Cell) for r in both) == 1
        assert sum(isinstance(r, directory.OperatorRefused) for r in both) == 1
        pending = await row(a)
        finished = await directory.rotate_credential(a, "finish", expected=await _observed(a))
        assert (finished.credential_sha256, finished.credential_next_sha256) == (new, None)
        assert await row(a) == {
            **pending,
            "credential_sha256": new,
            "credential_next_sha256": None,
            "updated_at": ANY,
        }
        winner = b if isinstance(both[0], directory.Cell) else q
        reverted = await directory.rotate_credential(
            winner, "revert", expected=await _observed(winner)
        )
        assert reverted.credential_next_sha256 is None
        assert (await directory.credentials())[winner] == (reverted.credential_sha256,)
        with pytest.raises(directory.OperatorRefused, match="no next credential"):
            await directory.rotate_credential(winner, "revert", expected=await _observed(winner))

        def steps(cell: str) -> Any:
            return conn.fetch(
                "SELECT action, detail FROM loom_router.audit WHERE actor = 'operator' "
                "AND detail->>'cell' = $1 ORDER BY id",
                cell,
            )

        assert [(r["action"], json.loads(r["detail"])) for r in await steps(a)] == [
            ("credential", {"cell": a, "step": "next", "sha256": new}),
            ("credential", {"cell": a, "step": "finish"}),
        ]
        assert [(r["action"], json.loads(r["detail"])) for r in await steps(b)][:2] == [
            ("limit", {"cell": b, "closed": True, "placements_max": 7}),
            ("limit", {"cell": b, "placements_max": None}),
        ]
        assert [(r["action"], json.loads(r["detail"])) for r in await steps(winner)][-2:] == [
            ("credential", {"cell": winner, "step": "next", "sha256": raced}),
            ("credential", {"cell": winner, "step": "revert"}),
        ]
    finally:
        await conn.close()
        await directory.close()


@pytest.mark.asyncio
async def test_prepare_refuses_a_cell_host_under_the_org_host_suffix(
    own_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Before the probe and under the lock: no cells, hosts or audit row is written."""
    import asyncpg

    await directory.migrate()
    name = f"oh-{uuid.uuid4().hex[:8]}"
    monkeypatch.setattr(settings, "org_host_suffix", "example.test")
    refusal = f"LOOM_ORG_HOST_SUFFIX covers {name}.example.test"
    assert await directory.refusal_before_probe(_first(name)) == refusal
    with pytest.raises(directory.OperatorRefused, match=refusal):
        await directory.register(_first(name))
    conn = await asyncpg.connect(own_dsn)
    try:
        written = await conn.fetchval(
            "SELECT (SELECT count(*) FROM loom_router.cells WHERE cell = $1) + "
            "(SELECT count(*) FROM loom_router.hosts WHERE cell = $1) + "
            "(SELECT count(*) FROM loom_router.audit WHERE detail->>'cell' = $1)",
            name,
        )
        assert written == 0
    finally:
        await conn.close()
        await directory.close()


@pytest.mark.asyncio
async def test_prepare_registers_a_cell_once_and_refuses_what_another_holds(own_dsn: str) -> None:
    import asyncpg

    await directory.migrate()
    first, later, third = (f"rg-{uuid.uuid4().hex[:8]}" for _ in range(3))
    names = (first, later, third)

    def reg(name: str, **over: Any) -> directory.Registration:
        fields: dict[str, Any] = {
            "cell": name,
            "host": f"{name}.example.test",
            "deployment_id": f"dep-{name}",
            "credential_sha256": hashlib.sha256(name.encode()).hexdigest(),
            "bucket": f"docs-{first}",
            "bucket_prefix": f"cells/{name}",
            "probe_url": f"http://{name}.internal:7790",
            "is_first": name == first,
            "upstream_url": (
                "http://upstream.internal:7777" if name == first else f"http://{name}.internal:7777"
            ),
            "tenancy_rows": 0,
            "state_rows": 0,
            "prefix_objects": 0,
            "processes_without_cell": 0,
        }
        fields.update(over)
        if not fields["is_first"]:
            fields.setdefault(
                "current_fp",
                cell.as_value(
                    {
                        **cell.DEFAULTS,
                        "deployment_id": fields["deployment_id"],
                        "public_host": fields["host"],
                        "oauth_issuer_host": fields["host"],
                        "bucket": fields["bucket"],
                        "bucket_prefix": fields["bucket_prefix"],
                    }
                ),
            )
            fields.setdefault("next_fp", None)
        return directory.Registration(**fields)

    conn = await asyncpg.connect(own_dsn)
    try:
        # A later cell before the first is refused; then the first registers.
        # Named before the probe too: a later cell before the first, a first with no upstream.
        assert "registered before any other" in await directory.refusal_before_probe(reg(later))
        no_upstream = reg(first, upstream_url="")
        assert "LOOM_ROUTER_UPSTREAM_URL" in await directory.refusal_before_probe(no_upstream)
        with pytest.raises(directory.OperatorRefused, match="first cell is registered before"):
            await directory.register(reg(later))
        with pytest.raises(directory.OperatorRefused, match="LOOM_ROUTER_UPSTREAM_URL"):
            await directory.register(reg(first, upstream_url=""))
        # Before attach the first cell serves from its prefix's documents and its processes
        # run without LOOM_CELL: neither refuses it.
        row, written = await directory.register(
            reg(first, prefix_objects=2, processes_without_cell=3)
        )
        assert written and (row.is_first, row.state, row.mode) == (True, "attaching", "recording")
        stored = await conn.fetchrow(
            "SELECT is_first, host, state, mode, mode_set_at IS NOT NULL AS mode_set, "
            "credential_sha256, credential_next_sha256, deployment_id, bucket, bucket_prefix, "
            "probe_url, upstream_url, closed, placements_max, placed "
            "FROM loom_router.cells WHERE cell = $1",
            first,
        )
        assert dict(stored) == {
            "is_first": True,
            "host": f"{first}.example.test",
            "state": "attaching",
            "mode": "recording",
            "mode_set": True,
            "credential_sha256": hashlib.sha256(first.encode()).hexdigest(),
            "credential_next_sha256": None,
            "deployment_id": f"dep-{first}",
            "bucket": f"docs-{first}",
            "bucket_prefix": f"cells/{first}",
            "probe_url": f"http://{first}.internal:7790",
            "upstream_url": "http://upstream.internal:7777",
            "closed": False,
            "placements_max": None,
            "placed": 0,
        }
        # The shared host still reaches the deployment the router fronts.
        cells, aliases = await directory.routing()
        table = routing.build(cells, aliases, shared_host="shared.example.test", passthrough="")
        assert table.rule4() == "http://upstream.internal:7777"
        assert (
            await conn.fetchval(
                "SELECT cell FROM loom_router.hosts WHERE host = $1", f"{first}.example.test"
            )
            == first
        )
        # A rerun answers the row and writes nothing; another hash or id is refused.
        again, wrote = await directory.register(reg(first))
        assert (again.cell, wrote) == (first, False)
        # A rerun needs no upstream: only a new row copies it.
        again, wrote = await directory.register(reg(first, upstream_url=""))
        assert (again.cell, wrote) == (first, False)
        with pytest.raises(directory.OperatorRefused, match="not cell"):
            await directory.register(reg(first, credential_sha256="c" * 64))
        # During a rotation the cell's next credential reruns it too.
        await conn.execute(
            "UPDATE loom_router.cells SET credential_next_sha256 = $2 WHERE cell = $1",
            first,
            "d" * 64,
        )
        again, wrote = await directory.register(reg(first, credential_sha256="d" * 64))
        assert (again.cell, wrote) == (first, False)
        await conn.execute(
            "UPDATE loom_router.cells SET credential_next_sha256 = NULL WHERE cell = $1", first
        )
        with pytest.raises(directory.OperatorRefused, match="another deployment id or host"):
            await directory.register(reg(first, deployment_id="dep-other"))
        with pytest.raises(directory.OperatorRefused, match="no longer the shared host"):
            await directory.register(reg(first, is_first=False))
        with pytest.raises(directory.OperatorRefused, match="bucket or prefix"):
            await directory.register(reg(first, bucket_prefix="cells/moved"))
        # A router replica configured with other addresses (a rollout not finished) is
        # refused, and the row keeps the ones registration wrote.
        with pytest.raises(directory.OperatorRefused, match="set this router replica's LOOM"):
            await directory.register(reg(first, probe_url="http://moved.internal:7790"))
        with pytest.raises(directory.OperatorRefused, match="LOOM_ROUTER_UPSTREAM_URL"):
            await directory.register(reg(first, upstream_url="http://moved-up.internal:7777"))
        assert tuple(
            await conn.fetchrow(
                "SELECT probe_url, upstream_url FROM loom_router.cells WHERE cell = $1", first
            )
        ) == (f"http://{first}.internal:7790", "http://upstream.internal:7777")
        # The read before the probe answers exactly what register refuses, and nothing for a
        # new cell or a rerun that passes.
        for over in (
            {"credential_sha256": "c" * 64},
            {"deployment_id": "dep-other"},
            {"is_first": False},
            {"bucket_prefix": "cells/moved"},
            {"probe_url": "http://moved.internal:7790"},
            {"upstream_url": "http://moved-up.internal:7777"},
        ):
            with pytest.raises(directory.OperatorRefused) as refused:
                await directory.register(reg(first, **over))
            assert await directory.refusal_before_probe(reg(first, **over)) == refused.value.reason
        assert await directory.refusal_before_probe(reg(first)) == ""
        # No later cell registers while the first attaches: once it is `serving`.
        assert "not serving yet" in await directory.refusal_before_probe(reg(later))
        with pytest.raises(directory.OperatorRefused, match="not serving yet"):
            await directory.register(reg(later))
        await conn.execute("UPDATE loom_router.cells SET state = 'serving' WHERE cell = $1", first)
        assert await directory.refusal_before_probe(reg(later)) == ""
        # A second first cell, and a later cell holding what the first holds, are refused.
        with pytest.raises(directory.OperatorRefused, match="first cell already"):
            await directory.register(reg(later, is_first=True))
        for over, why in (
            ({"credential_sha256": hashlib.sha256(first.encode()).hexdigest()}, "credential"),
            ({"deployment_id": f"dep-{first}"}, "deployment id"),
            ({"host": f"{first}.example.test"}, "names cell"),
            ({"bucket_prefix": f"cells/{first}/sub"}, "shares objects"),
            ({"bucket_prefix": f"cells/{first}-scip"}, "shares objects"),
            ({"bucket_prefix": "cells"}, "shares objects"),
            ({"bucket_prefix": ""}, "shares objects"),
        ):
            with pytest.raises(directory.OperatorRefused, match=why):
                await directory.register(reg(later, **over))
        # A new cell's refusals are named before the probe too, as register names them.
        for over in (
            {"credential_sha256": hashlib.sha256(first.encode()).hexdigest()},
            {"deployment_id": f"dep-{first}"},
            {"host": f"{first}.example.test"},
            {"bucket_prefix": f"cells/{first}/sub"},
            {"bucket_prefix": f"cells/{first}-scip"},
            {"bucket_prefix": "cells"},
            {"bucket_prefix": ""},
            {"is_first": True},
        ):
            with pytest.raises(directory.OperatorRefused) as refused:
                await directory.register(reg(later, **over))
            assert await directory.refusal_before_probe(reg(later, **over)) == refused.value.reason
        # Stores holding orgs or documents the directory placed nowhere are another cell's;
        # a rerun counts them as its own.
        sibling = f"cells/{first}x"
        with pytest.raises(directory.OperatorRefused, match="tenancy rows"):
            await directory.register(reg(later, bucket_prefix=sibling, tenancy_rows=1))
        # Named before the probe too, as register names it.
        held_rows = reg(later, bucket_prefix=sibling, state_rows=1)
        assert "another cell's state" in await directory.refusal_before_probe(held_rows)
        with pytest.raises(directory.OperatorRefused, match="`first`, mode or own row"):
            await directory.register(reg(later, bucket_prefix=sibling, state_rows=1))
        with pytest.raises(directory.OperatorRefused, match="must hold no object but"):
            await directory.register(reg(later, bucket_prefix=sibling, prefix_objects=1))
        with pytest.raises(directory.OperatorRefused, match="without its LOOM_CELL"):
            await directory.register(reg(later, bucket_prefix=sibling, processes_without_cell=2))
        _, wrote = await directory.register(
            reg(
                first,
                upstream_url="",
                tenancy_rows=4,
                state_rows=3,
                prefix_objects=2,
                processes_without_cell=1,
            )
        )
        assert wrote is False
        # A sibling prefix (not under the first's) and another bucket both register.
        row, written = await directory.register(reg(later, bucket_prefix=f"cells/{first}x"))
        assert written and (row.is_first, row.mode) == (False, "enforced")
        with pytest.raises(directory.OperatorRefused, match="with that --probe-url"):
            await directory.register(
                reg(later, bucket_prefix=f"cells/{first}x", probe_url="http://moved:7790")
            )
        # The shared host moved to a later cell: its rerun is not taken for the first's.
        with pytest.raises(directory.OperatorRefused, match="names cell .* as the first"):
            await directory.register(
                reg(later, bucket_prefix=f"cells/{first}x", is_first=True, probe_url="x")
            )
        _, written = await directory.register(
            reg(third, bucket=f"own-{third}", bucket_prefix="cells/x")
        )
        assert written
        audit = await conn.fetch(
            "SELECT detail FROM loom_router.audit WHERE action = 'register' "
            "AND detail->>'cell' = ANY($1::text[]) ORDER BY id",
            list(names),
        )
        assert [json.loads(a["detail"])["cell"] for a in audit] == [first, later, third]
        assert json.loads(audit[0]["detail"]) == {
            "cell": first,
            "host": f"{first}.example.test",
            "deployment_id": f"dep-{first}",
            "is_first": True,
            "bucket": f"docs-{first}",
            "bucket_prefix": f"cells/{first}",
            "probe_url": f"http://{first}.internal:7790",
            "upstream_url": "http://upstream.internal:7777",
            "keys_fp": "",
            "fingerprints_written": False,
        }
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_the_directory_never_migrates_into_a_memory_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    memory = os.environ.get("LOOM_PG_DSN") or pytest.skip("LOOM_PG_DSN not set")
    monkeypatch.setattr(settings, "router_pg_dsn", memory)
    with pytest.raises(directory.DirectoryUnavailable, match="memory authority"):
        await directory.migrate()


def _first(name: str, **over: Any) -> directory.Registration:
    fields: dict[str, Any] = {
        "cell": name,
        "host": f"{name}.example.test",
        "deployment_id": f"dep-{name}",
        "credential_sha256": hashlib.sha256(name.encode()).hexdigest(),
        "bucket": "docs",
        "bucket_prefix": f"cells/{name}",
        "probe_url": f"http://{name}.internal:7790",
        "is_first": True,
        "upstream_url": "http://upstream.internal:7777",
        "tenancy_rows": 0,
        "state_rows": 0,
        "prefix_objects": 0,
        "processes_without_cell": 0,
    }
    return directory.Registration(**{**fields, **over})


def _fp(name: str, **over: Any) -> dict[str, Any]:
    fields = {
        "public_host": f"{name}.example.test",
        "oauth_issuer_host": f"{name}.example.test",
        "deployment_id": f"dep-{name}",
        "bucket": "docs",
        "bucket_prefix": f"cells/{name}",
        "bearer_issuers": [f"https://{name}.example.test"],
        **over,
    }
    return {"v": 1, "fields": fields}


@pytest.mark.asyncio
async def test_the_first_cell_attaches_through_the_operator_calls(own_dsn: str) -> None:
    import asyncpg

    await directory.migrate()
    name = f"at-{uuid.uuid4().hex[:8]}"
    dep = f"dep-{name}"
    await directory.register(_first(name))
    begin = directory.Begin(dep, _fp(name), None, "keys-1", {"pg_allow_roles": ["loom"]})
    conn = await asyncpg.connect(own_dsn)
    try:
        # Nothing before begin; begin writes its start once and the fingerprints.
        with pytest.raises(directory.OperatorRefused, match="has not begun"):
            await directory.attach_enforced(name, dep, expected=await _observed(name))
        with pytest.raises(directory.OperatorRefused, match="has not begun"):
            await directory.attach_place(name, dep, ["a"], expected=await _observed(name))
        with pytest.raises(directory.OperatorRefused, match="deployment id"):
            await directory.attach_begin(
                name,
                directory.Begin("dep-x", _fp(name), None, "k", {}),
                expected=await _observed(name),
            )
        found = await directory.attach_begin(name, begin, expected=await _observed(name))
        started = found.attach_started_at
        assert started is not None and found.row.current_fp == _fp(name)
        again = await directory.attach_begin(
            name,
            directory.Begin(dep, _fp(name), None, "keys-2", {}),
            expected=await _observed(name),
        )
        assert again.attach_started_at == started
        stored = await conn.fetchrow(
            "SELECT keys_fp, current_fp, next_fp FROM loom_router.cells WHERE cell = $1", name
        )
        assert (stored["keys_fp"], json.loads(stored["current_fp"]), stored["next_fp"]) == (
            "keys-2",
            _fp(name),
            None,
        )
        with pytest.raises(directory.OperatorRefused, match="loom cell update"):
            await directory.attach_begin(
                name,
                directory.Begin(dep, _fp(name, oidc_issuer="x"), None, "k", {}),
                expected=await _observed(name),
            )
        # A batch waits for the directory mode `enforced`.
        with pytest.raises(directory.OperatorRefused, match="attach/enforced first"):
            await directory.attach_place(name, dep, ["a"], expected=await _observed(name))
        enforced = await directory.attach_enforced(name, dep, expected=await _observed(name))
        assert enforced.row.mode == "enforced"
        await directory.attach_enforced(name, dep, expected=await _observed(name))  # idempotent
        # A closed cell with a quota of 0 still takes its own orgs; a rerun places none
        # twice.
        await conn.execute(
            "UPDATE loom_router.cells SET closed = true, placements_max = 0 WHERE cell = $1", name
        )
        assert await directory.attach_place(
            name, dep, ["b", "a", "a"], expected=await _observed(name)
        ) == (2, 2)
        assert await directory.attach_place(
            name, dep, ["a", "c"], expected=await _observed(name)
        ) == (1, 3)
        placed = await conn.fetch(
            "SELECT org FROM loom_router.placements WHERE cell = $1 ORDER BY org", name
        )
        assert [r["org"] for r in placed] == ["a", "b", "c"]
        with pytest.raises(directory.OrgTooLong):
            await directory.attach_place(
                name, dep, ["d", "x" * 2049], expected=await _observed(name)
            )
        served = await directory.attach_serving(name, dep, expected=await _observed(name))
        assert served.row.state == "serving"
        assert await conn.fetchval(
            "SELECT issuers FROM loom_router.cells WHERE cell = $1", name
        ) == [f"https://{name}.example.test"]
        assert (
            await directory.attach_serving(name, dep, expected=await _observed(name))
        ).row.state == "serving"  # done
        with pytest.raises(directory.OperatorRefused, match="serving already"):
            await directory.attach_enforced(name, dep, expected=await _observed(name))
        read = await directory.attach_read(name, audited=True)
        assert (read.row.state, read.other) == ("serving", None)
        audit = await conn.fetch(
            "SELECT actor, action, detail FROM loom_router.audit "
            "WHERE detail->>'cell' = $1 ORDER BY id",
            name,
        )
        steps = [(r["actor"], r["action"], json.loads(r["detail"])) for r in audit]
        assert [a for _actor, a, _d in steps] == [
            "register",
            "attach_begin",
            "attach_begin",
            "attach_enforced",
            "attach_enforced",
            "place",
            "place",
            "attach_place",
            "place",
            "attach_place",
            "attach_serving",
            "attach_serving",
            "cell_read",
        ]
        assert [d for _a, a, d in steps if a == "attach_place"] == [
            {"cell": name, "named": 2, "placed": 2},
            {"cell": name, "named": 2, "placed": 1},
        ]
        assert steps[-2][2] == {"cell": name, "serving_already": True}
        assert steps[-1][2] == {"cell": name, "found": True}
        assert steps[1][2] == {
            "cell": name,
            "deployment_id": dep,
            "keys_fp": "keys-1",
            "fingerprints_written": True,
            "pg_allow_roles": ["loom"],
        }
        assert [d["org"] for _actor, a, d in steps if a == "place"] == ["a", "b", "c"]
        assert {actor for actor, a, _d in steps if a == "place"} == {"operator"}
    finally:
        await conn.close()


async def _attaching_first(own_dsn: str) -> tuple[str, str]:
    """A first cell registered, begun and `enforced`: live placements and batches run."""
    await directory.migrate()
    name = f"lr-{uuid.uuid4().hex[:8]}"
    dep = f"dep-{name}"
    await directory.register(_first(name))
    await directory.attach_begin(
        name, directory.Begin(dep, _fp(name), None, "k", {}), expected=await _observed(name)
    )
    await directory.attach_enforced(name, dep, expected=await _observed(name))
    return name, dep


async def _waits_on_a_lock(conn: Any, sql_part: str) -> None:
    """Until a router connection whose statement holds `sql_part` waits on a lock, for at
    most ten seconds."""
    for _ in range(200):
        waiting = await conn.fetchval(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'loom-router' "
            "AND wait_event_type = 'Lock' AND query LIKE $1",
            f"%{sql_part}%",
        )
        if waiting:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"no router statement with {sql_part!r} waits on a lock")


async def _placements_of(conn: Any, name: str) -> tuple[int, list[tuple[str, str]]]:
    placed = await conn.fetchval("SELECT placed FROM loom_router.cells WHERE cell = $1", name)
    audit = await conn.fetch(
        "SELECT actor, detail->>'org' AS org FROM loom_router.audit WHERE action = 'place' "
        "AND detail->>'cell' = $1 ORDER BY id",
        name,
    )
    return placed, [(r["actor"], r["org"]) for r in audit]


@pytest.mark.asyncio
async def test_a_batch_racing_a_live_placement_of_the_same_org_skips_it(
    own_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A live placement holds the org's name lock from its first statement to its commit: a
    batch naming the same org waits on that lock, then its insert skips the org, so it is
    placed, counted and audited once."""
    import asyncpg

    name, dep = await _attaching_first(own_dsn)
    inserted, release = asyncio.Event(), asyncio.Event()
    real = directory.place_one

    async def _held(*a: Any) -> None:
        await real(*a)
        inserted.set()
        await release.wait()  # its transaction stays open, holding the row lock

    monkeypatch.setattr(directory, "place_one", _held)
    conn = await asyncpg.connect(own_dsn)
    try:
        async with asyncio.timeout(30):
            live = asyncio.ensure_future(
                directory.place("acme", name, lambda _row: "", actor=f"cell:{name}")
            )
            await inserted.wait()
            batch = asyncio.ensure_future(
                directory.attach_place(name, dep, ["acme", "beta"], expected=await _observed(name))
            )
            await _waits_on_a_lock(conn, "pg_advisory_xact_lock(lock, key)")
            release.set()
            assert await live == (name, dep)
            assert await batch == (1, 2)  # beta alone is new
        assert await _placements_of(conn, name) == (
            2,
            [(f"cell:{name}", "acme"), ("operator", "beta")],
        )
    finally:
        release.set()
        await conn.close()


@pytest.mark.asyncio
async def test_a_live_placement_racing_a_batch_of_the_same_org_answers_it_placed(
    own_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A batch holds its orgs' name locks to its commit: a live placement of one waits on
    its name lock, reads the batch's placement once it holds it, and answers it as placed,
    with no quota judged and nothing counted twice."""
    import asyncpg

    name, dep = await _attaching_first(own_dsn)
    written, release = asyncio.Event(), asyncio.Event()
    real = directory._attach_change

    async def _held(cell_name: str, expected: directory.Control, change, **kw: Any) -> Any:
        async def hold(conn, found):
            result = await change(conn, found)
            written.set()
            await release.wait()  # the batch's writes are done, its commit held
            return result

        return await real(cell_name, expected, hold, **kw)

    monkeypatch.setattr(directory, "_attach_change", _held)
    conn = await asyncpg.connect(own_dsn)
    try:
        # A full quota: a live placement judged on it would be refused.
        await conn.execute("UPDATE loom_router.cells SET placements_max = 0 WHERE cell = $1", name)
        async with asyncio.timeout(30):
            batch = asyncio.ensure_future(
                directory.attach_place(name, dep, ["acme"], expected=await _observed(name))
            )
            await written.wait()
            live = asyncio.ensure_future(
                directory.place("acme", name, lambda _row: "", actor=f"cell:{name}")
            )
            await _waits_on_a_lock(conn, "pg_advisory_xact_lock")
            release.set()
            assert await batch == (1, 1)
            assert await live == (name, dep)
        assert await _placements_of(conn, name) == (
            1,
            [("operator", "acme"), (f"cell:{name}", "acme")],
        )
    finally:
        release.set()
        await conn.close()


@pytest.mark.asyncio
async def test_an_attaching_cell_with_no_placement_is_removed_with_its_hosts(
    own_dsn: str,
) -> None:
    import asyncpg

    await directory.migrate()
    first, later = (f"rm-{uuid.uuid4().hex[:8]}" for _ in range(2))
    dep = f"dep-{first}"
    await directory.register(_first(first))
    conn = await asyncpg.connect(own_dsn)
    try:
        # A later cell an earlier build registered mid-attach blocks every attach call until
        # it is removed.
        await conn.execute(
            "INSERT INTO loom_router.cells (cell, host, state, mode, credential_sha256, "
            "deployment_id) VALUES ($1, $2, 'attaching', 'enforced', $3, $4)",
            later,
            f"{later}.example.test",
            "e" * 64,
            f"dep-{later}",
        )
        await conn.execute(
            "INSERT INTO loom_router.hosts (host, cell) VALUES ($1, $2)",
            f"{later}.example.test",
            later,
        )
        with pytest.raises(directory.OperatorRefused, match=f"loom cell remove --cell {later}"):
            await directory.attach_begin(
                first,
                directory.Begin(dep, _fp(first), None, "k", {}),
                expected=await _observed(first),
            )
        assert (await directory.remove(later, expected=await _observed(later))).cell == later
        assert (
            await conn.fetchval("SELECT count(*) FROM loom_router.hosts WHERE cell = $1", later)
            == 0
        )
        with pytest.raises(directory.NoSuchCell):
            await directory.remove(later, expected=await _observed(later))
        # The first cell backs out at any directory mode until its first placement.
        await directory.attach_begin(
            first, directory.Begin(dep, _fp(first), None, "k", {}), expected=await _observed(first)
        )
        await directory.attach_enforced(first, dep, expected=await _observed(first))
        await directory.attach_place(first, dep, ["only"], expected=await _observed(first))
        with pytest.raises(directory.OperatorRefused, match="never back"):
            await directory.remove(first, expected=await _observed(first))
        await conn.execute("UPDATE loom_router.cells SET state = 'serving' WHERE cell = $1", first)
        with pytest.raises(directory.OperatorRefused, match="stays attached"):
            await directory.remove(first, expected=await _observed(first))
        removed = await conn.fetch(
            "SELECT detail FROM loom_router.audit WHERE action = 'remove' ORDER BY id"
        )
        assert [json.loads(r["detail"]) for r in removed] == [
            {
                "cell": later,
                "is_first": False,
                "host": f"{later}.example.test",
                "deployment_id": f"dep-{later}",
                "mode": "enforced",
            }
        ]
        # A first cell still attaching with nothing placed is removed, its host with it.
        other = f"rm-{uuid.uuid4().hex[:8]}"
        await conn.execute("DELETE FROM loom_router.audit")  # not under test here
        await conn.execute("ALTER TABLE loom_router.placements DISABLE TRIGGER USER")
        await conn.execute("DELETE FROM loom_router.placements")
        await conn.execute("ALTER TABLE loom_router.placements ENABLE TRIGGER USER")
        await conn.execute("DELETE FROM loom_router.hosts")
        await conn.execute("DELETE FROM loom_router.cells")
        await directory.register(_first(other))
        await directory.attach_begin(
            other,
            directory.Begin(f"dep-{other}", _fp(other), None, "k", {}),
            expected=await _observed(other),
        )
        await directory.attach_enforced(
            other, f"dep-{other}", expected=await _observed(other)
        )  # a step-3 lock that never landed
        assert (await directory.remove(other, expected=await _observed(other))).is_first
        assert await conn.fetchval("SELECT count(*) FROM loom_router.cells") == 0
        assert await conn.fetchval("SELECT count(*) FROM loom_router.hosts") == 0
    finally:
        await conn.close()


def _later(name: str, **over: Any) -> directory.Registration:
    fields: dict[str, Any] = {
        "cell": name,
        "host": f"{name}.example.test",
        "deployment_id": f"dep-{name}",
        "credential_sha256": hashlib.sha256(name.encode()).hexdigest(),
        "bucket": "docs",
        "bucket_prefix": f"cells/{name}",
        "probe_url": f"http://{name}.internal:7790",
        "is_first": False,
        "upstream_url": f"http://{name}.internal:7777",
        "tenancy_rows": 0,
        "state_rows": 0,
        "prefix_objects": 0,
        "processes_without_cell": 0,
        "current_fp": _fp(name),
        "next_fp": None,
        "keys_fp": f"keys-{name}",
    }
    return directory.Registration(**{**fields, **over})


@pytest.mark.asyncio
async def test_later_registration_reads_bounded_reservations_and_records_its_keys(
    own_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncpg

    first, _dep = await _attaching_first(own_dsn)
    later = f"lt-{uuid.uuid4().hex[:8]}"
    conn = await asyncpg.connect(own_dsn)
    try:
        await conn.execute("UPDATE loom_router.cells SET state = 'serving' WHERE cell = $1", first)

        async def refused(reg: directory.Registration, why: str) -> None:
            assert why in await directory.refusal_before_probe(reg)
            with pytest.raises(directory.OperatorRefused, match=why):
                await directory.register(reg)
            assert await conn.fetchval("SELECT count(*) FROM loom_router.cells") == 1

        # Another cell's reservation is refused, named before the probe and under the lock.
        await refused(
            _later(later, current_fp=_fp(later, bearer_issuers=[f"https://{first}.example.test"])),
            "shared bearer issuer reservation",
        )
        # So is another cell's root-secret fingerprint.
        held_keys = await conn.fetchval(
            "SELECT keys_fp FROM loom_router.cells WHERE cell = $1", first
        )
        await conn.execute(
            "UPDATE loom_router.cells SET keys_fp = 'keys-shared' WHERE cell = $1", first
        )
        await refused(_later(later, keys_fp="keys-shared"), "same root-secret fingerprint")
        await conn.execute(
            "UPDATE loom_router.cells SET keys_fp = $2 WHERE cell = $1", first, held_keys
        )
        # Each bound refuses rather than omitting a cell: the count, the total bytes.
        with monkeypatch.context() as bounds:
            bounds.setattr(directory, "MAX_CELLS", 1)
            await refused(_later(later), "cells, its most")
        with monkeypatch.context() as bounds:
            bounds.setattr(directory, "MAX_RESERVATION_BYTES", 16)
            await refused(_later(later), "bytes in total")
        # And one stored value past 64 KiB.
        await conn.execute(
            "UPDATE loom_router.cells SET next_fp = $2::jsonb WHERE cell = $1",
            first,
            json.dumps(_fp(first, opaque="x" * (64 * 1024))),
        )
        await refused(_later(later), "pair value or keys_fp exceeds")
        await conn.execute("UPDATE loom_router.cells SET next_fp = NULL WHERE cell = $1", first)

        row, written = await directory.register(_later(later))
        assert written and (row.is_first, row.state, row.mode) == (False, "attaching", "enforced")
        stored = await conn.fetchrow(
            "SELECT keys_fp, current_fp, next_fp, upstream_url, probe_url, host, deployment_id "
            "FROM loom_router.cells WHERE cell = $1",
            later,
        )
        assert (stored["keys_fp"], json.loads(stored["current_fp"]), stored["next_fp"]) == (
            f"keys-{later}",
            _fp(later),
            None,
        )
        registered = _later(later)
        assert (
            stored["upstream_url"],
            stored["probe_url"],
            stored["host"],
            stored["deployment_id"],
        ) == (
            registered.upstream_url,
            registered.probe_url,
            registered.host,
            registered.deployment_id,
        )
        # An exact rerun answers the row; one with a changed root secret is refused before
        # the probe and under the lock, and the recorded value stays.
        _, written = await directory.register(_later(later))
        assert written is False
        rotated = _later(later, keys_fp="keys-rotated")
        why = "another root secret than it was prepared with"
        assert why in await directory.refusal_before_probe(rotated)
        with pytest.raises(directory.OperatorRefused, match=why):
            await directory.register(rotated)
        assert (
            await conn.fetchval("SELECT keys_fp FROM loom_router.cells WHERE cell = $1", later)
            == f"keys-{later}"
        )
        # `loom cell update` on the prepared cell takes the directory path with that value.
        target = _fp(later, bearer_issuers=[f"https://{later}.example.test", "https://new.test"])
        with pytest.raises(directory.OperatorRefused, match="root-secret fingerprint changed"):
            await directory.update_configuration(
                later,
                target,
                "config",
                keys_fp="keys-rotated",
                refusal=_never,
                expected=await _observed(later),
            )
        with pytest.raises(directory.OperatorRefused, match="root-secret fingerprint changed"):
            await directory.configuration_placements(
                later, [], expected=await _observed(later), keys_fp="keys-rotated"
            )
        found = await directory.update_configuration(
            later,
            target,
            "config",
            keys_fp=f"keys-{later}",
            refusal=_never,
            expected=await _observed(later),
        )
        assert (found.row.current_fp, found.row.next_fp) == (_fp(later), target)
        assert (
            await directory.configuration_placements(
                later, [], expected=await _observed(later), keys_fp=f"keys-{later}"
            )
            == []
        )
        # A later cell's own configured org stays an unplaced reservation: no attach places it.
        coded = f"cd-{uuid.uuid4().hex[:8]}"
        with_org = _fp(coded, configured_orgs=[f"org-{coded}"])
        _, written = await directory.register(_later(coded, current_fp=with_org))
        assert written
        updated = _fp(
            coded,
            configured_orgs=[f"org-{coded}"],
            bearer_issuers=[f"https://{coded}.example.test", "https://other.test"],
        )
        found = await directory.update_configuration(
            coded,
            updated,
            "config",
            keys_fp=f"keys-{coded}",
            refusal=_never,
            expected=await _observed(coded),
        )
        assert (found.row.current_fp, found.row.next_fp) == (with_org, updated)
        assert not await conn.fetchval(
            "SELECT count(*) FROM loom_router.placements WHERE org = $1", f"org-{coded}"
        )
        # A target naming other orgs refuses at config time, so a finish is never
        # refused after the cell's own Postgres moved.
        narrowed = f"cn-{uuid.uuid4().hex[:8]}"
        both = _fp(narrowed, configured_orgs=[f"{narrowed}-a", f"{narrowed}-b"])
        assert (await directory.register(_later(narrowed, current_fp=both)))[1]
        for orgs in (["a"], ["a", "b", "c"]):
            with pytest.raises(directory.OperatorRefused, match="fixed at registration"):
                await directory.update_configuration(
                    narrowed,
                    _fp(narrowed, configured_orgs=[f"{narrowed}-{org}" for org in orgs]),
                    "config",
                    keys_fp=f"keys-{narrowed}",
                    refusal=_never,
                    expected=await _observed(narrowed),
                )
        assert await conn.fetchval(
            "SELECT next_fp IS NULL FROM loom_router.cells WHERE cell = $1", narrowed
        )
        # A pair past the registration bound is refused, so a prepare rerun can send it.
        wide = f"cw-{uuid.uuid4().hex[:8]}"

        def issuers(tag: str) -> list[str]:
            return [f"https://{wide}-{tag}-{n}.example.test" for n in range(900)]

        held = _fp(wide, bearer_issuers=issuers("a"))
        assert (await directory.register(_later(wide, current_fp=held)))[1]
        with pytest.raises(directory.OperatorRefused, match="configuration pair exceeds"):
            await directory.update_configuration(
                wide,
                _fp(wide, bearer_issuers=issuers("b")),
                "config",
                keys_fp=f"keys-{wide}",
                refusal=_never,
                expected=await _observed(wide),
            )
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_later_registration_refuses_an_org_placed_in_another_cell(
    own_dsn: str,
) -> None:
    """Attach refuses a configured org placed in another cell, and another spelling of
    one, so a pair that names one is refused before the probe and under the lock, and no
    row is written."""
    import asyncpg

    first, dep = await _attaching_first(own_dsn)
    await directory.attach_place(first, dep, ["Mixed", "held"], expected=await _observed(first))
    later = f"lt-{uuid.uuid4().hex[:8]}"
    conn = await asyncpg.connect(own_dsn)
    try:
        await conn.execute("UPDATE loom_router.cells SET state = 'serving' WHERE cell = $1", first)
        cells = "SELECT * FROM loom_router.cells ORDER BY cell"
        before = [dict(row) for row in await conn.fetch(cells)]
        placed_why = f"org 'held' is placed in cell {first!r}"
        for over, why in (
            ({"configured_orgs": ["free", "held"]}, placed_why),
            (
                {"configured_orgs": ["mixed"]},
                "configured org 'mixed' is another spelling of org 'Mixed'",
            ),
        ):
            reg = _later(later, current_fp=_fp(later, **over))
            assert await directory.refusal_before_probe(reg) == why
            with pytest.raises(directory.OperatorRefused) as refused:
                await directory.register(reg)
            assert refused.value.reason == why
            assert [dict(row) for row in await conn.fetch(cells)] == before
        # The same pair without the placed org registers.
        row, written = await directory.register(
            _later(later, current_fp=_fp(later, configured_orgs=["free"]))
        )
        assert written and row.cell == later
    finally:
        await conn.close()
