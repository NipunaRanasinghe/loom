"""Check which erasure removes the source worker's Postgres rows (approvals, accounts,
enrollment challenges and reader links): a namespace erasure every row of the namespace,
an owner's deletion the owner's rows in every namespace, an org's deletion every row of
the org, and a user erasure none, since the rows name a sign-in subject and never an end
user.

An account row names a token in its worker's secret mount. Each of these erasures asks
the worker to delete it before it deletes the row, and runs again while a worker has not
confirmed. The worker is scripted at the channel's transport; where the records matter
its revoke route is the companion's own, over a scripted mount."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator
from dataclasses import replace
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

import httpx
import jwt
import pytest

from tests.integration._resources import unique_org
from tests.integration.test_pg_authority import pg_authority as pg_authority
from tests.integration.test_pg_authority import pg_conn as pg_conn
from tests.integration.test_worker_authorize_routes import _Worker, _World
from tests.integration.test_worker_disconnect import _REVOKE, _Companion

if TYPE_CHECKING:
    from asyncpg import Connection

    from server.knowledge.app.mcp_worker_authority import CurrentRead

_TABLES = (
    "loom.mcp_worker_enrollment_challenges",
    "loom.mcp_worker_accounts",
    "loom.mcp_worker_approvals",
    "loom.mcp_worker_source_readers",
)
_PROFILE, _REALM = "a" * 64, "b" * 64


@pytest.fixture
async def stores(pg_conn: Connection) -> AsyncIterator[Connection]:
    """The Postgres authority, and ClickHouse, which the step reads for document evidence."""
    from server.core import pg
    from server.core.ch import get_client

    ch = get_client()
    await ch.connect()
    try:
        yield pg_conn
    finally:
        await ch.disconnect()
        async with asyncio.timeout(10):
            await pg.close_pool()


async def _seed(
    org: str,
    namespace: str,
    subjects: tuple[str, ...],
    *,
    worker_id: UUID | None = None,
    profile: str = _PROFILE,
) -> dict[str, UUID]:
    """Through the store writers, as Loom's flow orders them: the collection's approval,
    then for each subject a consumed enrollment (its challenge and account), a pending
    challenge on a second connection and a reader link. No document is written. Each
    subject's account connection."""
    from server.knowledge.store import pg_mcp_worker_approvals as approvals
    from server.knowledge.store import pg_mcp_worker_enrollment as accounts
    from server.knowledge.store import pg_mcp_worker_readers as readers

    worker_id, source_id = worker_id or uuid4(), uuid4()
    origin = accounts.WriteOrigin("pg-erasure", "-", "pg-erasure", "asserted")
    key = approvals.ApprovalKey(org, namespace, worker_id, profile)
    connections: dict[str, UUID] = {}
    async with approvals.scope_transaction(key) as conn:
        approval = await approvals.replace_on(
            conn,
            key,
            expected_generation=0,
            modes=approvals.LIVE,
            team_access=True,
            origin=origin,
        )
        assert approval == approvals.WorkerApproval(approval.generation, approvals.LIVE, True, True)
        issued_at = await conn.fetchval(
            "SELECT floor(extract(epoch FROM statement_timestamp()))::bigint"
        )
        for subject in subjects:
            account = accounts.AccountKey(org, namespace, subject, worker_id, profile, uuid4())
            connections[subject] = account.connection_id
            enrolled = accounts.Challenge(account, 1, uuid4(), issued_at, issued_at + 60)
            assert await accounts.issue_challenge(conn, enrolled, origin)
            assert await accounts.consume_challenge(conn, enrolled, resource_space=_REALM)
            pending = accounts.Challenge(
                replace(account, connection_id=uuid4()), 1, uuid4(), issued_at, issued_at + 60
            )
            assert await accounts.issue_challenge(conn, pending, origin)
            link = await readers.set_on(
                conn,
                readers.LinkKey(org, namespace, source_id, subject),
                selection_generation=1,
                connection_id=account.connection_id,
                connection_generation=1,
                expected_link_generation=0,
                origin=origin,
            )
            assert link is not None
    return connections


# Rows `_seed` writes per subject: two challenges, one account and one reader link.
_PER_SUBJECT = {
    "loom.mcp_worker_enrollment_challenges": 2,
    "loom.mcp_worker_accounts": 1,
    "loom.mcp_worker_source_readers": 1,
}


async def _rows(conn: Connection, org: str, namespace: str, subject: str) -> dict[str, int]:
    """The subject's rows in the namespace, and the namespace's approvals."""
    out: dict[str, int] = {}
    for table in _PER_SUBJECT:
        out[table] = await conn.fetchval(
            f"SELECT count(*) FROM {table} WHERE org = $1 AND namespace = $2 AND subject = $3",
            org,
            namespace,
            subject,
        )
    out["loom.mcp_worker_approvals"] = await conn.fetchval(
        "SELECT count(*) FROM loom.mcp_worker_approvals WHERE org = $1 AND namespace = $2",
        org,
        namespace,
    )
    return out


def _expected(subjects: int, approvals: int) -> dict[str, int]:
    out = {table: subjects * n for table, n in _PER_SUBJECT.items()}
    out["loom.mcp_worker_approvals"] = approvals
    return out


async def _cleanup(conn: Connection, org: str) -> None:
    async with asyncio.timeout(10), conn.transaction():
        for table in _TABLES:
            await conn.execute(f"DELETE FROM {table} WHERE org = $1", org)


def _worker_residue(residue: dict[str, Any]) -> dict[str, Any]:
    return {table: residue[f"pg:{table}"] for table in _TABLES}


@pytest.mark.asyncio
async def test_no_worker_row_names_an_end_user(stores: Connection) -> None:
    org = unique_org("worker-pg-tuple")
    try:
        await _seed(org, "team", ("owner",))
        for table in _TABLES:
            users = await stores.fetch(f"SELECT DISTINCT user_id FROM {table} WHERE org = $1", org)
            assert [r["user_id"] for r in users] == ["-"]
    finally:
        await _cleanup(stores, org)


@pytest.mark.asyncio
async def test_a_user_erasure_by_a_subject_s_string_deletes_no_worker_row(
    stores: Connection,
) -> None:
    """An end user's id that equals a sign-in subject is another principal: the user
    scope neither deletes nor counts the subject's rows."""
    from server.erasure.store import steps_pg

    org = unique_org("worker-pg-erase-user")
    try:
        await _seed(org, "team", ("alice", "bob"))
        await _seed(org, "elsewhere", ("alice",))
        assert await steps_pg.delete_pg_knowledge_by_user(org, "alice") == 0
        assert await _rows(stores, org, "team", "alice") == _expected(1, 1)
        assert await _rows(stores, org, "team", "bob") == _expected(1, 1)
        assert await _rows(stores, org, "elsewhere", "alice") == _expected(1, 1)
        residue = await steps_pg.pg_residue(org, "user_id", "alice")
        assert not {f"pg:{table}" for table in _TABLES} & set(residue)
    finally:
        await _cleanup(stores, org)


@pytest.mark.asyncio
async def test_an_owner_deletion_removes_the_subject_s_rows_in_every_namespace(
    stores: Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Through the lifecycle call SCIM deletion makes, with an outright revocation
    stubbed for the subject as a deletion leaves it; the collections' approvals and
    another subject's rows stay."""
    from server.auth import revocation
    from server.knowledge.app import connected_accounts

    async def outright(spellings: list[str], **kwargs: object) -> dict[str, int | None]:
        return {s: None for s in spellings if s == "erased"}

    monkeypatch.setattr(revocation, "cutoffs", outright)
    org = unique_org("worker-pg-erase-owner")
    try:
        await _seed(org, "team", ("erased", "kept"))
        await _seed(org, "elsewhere", ("erased", "kept"))
        await connected_accounts.stop_subjects(
            ["erased"], org=org, revoke=False, erase_owner=True, respect_cutoff=True
        )
        for namespace in ("team", "elsewhere"):
            assert await _rows(stores, org, namespace, "erased") == _expected(0, 1)
            assert await _rows(stores, org, namespace, "kept") == _expected(1, 1)
    finally:
        await _cleanup(stores, org)


@pytest.mark.asyncio
async def test_an_owner_deletion_under_a_cutoff_keeps_rows_written_after_it(
    stores: Connection,
) -> None:
    """`before` compares each table's own write time: the rows aged past the cutoff go,
    the ones written since stay."""
    import time

    from server.knowledge.store import pg_mcp_worker_enrollment as accounts

    org = unique_org("worker-pg-erase-cutoff")
    try:
        await _seed(org, "team", ("owner",))
        await _seed(org, "elsewhere", ("owner",))
        async with asyncio.timeout(10), stores.transaction():
            await stores.execute(
                "UPDATE loom.mcp_worker_enrollment_challenges SET issued_at = issued_at - 3600,"
                " expires_at = expires_at - 3600 WHERE org = $1 AND namespace = 'team'",
                org,
            )
            for table in ("loom.mcp_worker_accounts", "loom.mcp_worker_source_readers"):
                await stores.execute(
                    f"UPDATE {table} SET updated_at = updated_at - interval '1 hour'"
                    " WHERE org = $1 AND namespace = 'team'",
                    org,
                )
        removed = await accounts.erase_subject(org, "owner", before=int(time.time()) - 60)
        assert removed == sum(_PER_SUBJECT.values())
        assert await _rows(stores, org, "team", "owner") == _expected(0, 1)
        assert await _rows(stores, org, "elsewhere", "owner") == _expected(1, 1)
    finally:
        await _cleanup(stores, org)


@pytest.mark.asyncio
async def test_a_namespace_erasure_removes_every_worker_row_in_the_namespace(
    stores: Connection,
) -> None:
    from server.erasure.store import steps_pg

    org = unique_org("worker-pg-erase-ns")
    try:
        await _seed(org, "team", ("erased", "kept"))
        await _seed(org, "elsewhere", ("erased", "kept"))
        assert await steps_pg.pg_holds_namespace(org, "team")

        # Two subjects' challenges, accounts and links, and the collection's approval.
        assert await steps_pg.delete_pg_knowledge_by_namespace(org, "team") == 2 * 4 + 1

        for subject in ("erased", "kept"):
            assert await _rows(stores, org, "team", subject) == _expected(0, 0)
            assert await _rows(stores, org, "elsewhere", subject) == _expected(1, 1)
        assert not await steps_pg.pg_holds_namespace(org, "team")
        assert await steps_pg.pg_holds_namespace(org, "elsewhere")
        residue = await steps_pg.pg_residue(org, "namespace", "team")
        assert _worker_residue(residue) == dict.fromkeys(_TABLES, 0)
    finally:
        await _cleanup(stores, org)


def test_the_seeded_tables_are_the_step_s_worker_tables() -> None:
    from server.erasure.store import steps_pg
    from server.knowledge.store import pg_mcp_worker_enrollment as accounts

    assert set(_TABLES) == set(steps_pg._PG_WORKER_METADATA)
    assert set(_PER_SUBJECT) == set(accounts.SUBJECT_TABLES)


_INCOMPLETE = "worker-credential cleanup is incomplete; retry"


class _Mount(_Companion):
    """The companion, which records the connection of every revocation it is sent and
    does not answer for the connections in `silent`."""

    def __init__(self, scene: _World) -> None:
        super().__init__(scene)
        self.asked: list[UUID] = []
        self.silent: set[UUID] = set()

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == _REVOKE:
            grant = request.headers["authorization"].removeprefix("Bearer ")
            claims = jwt.decode(grant, options={"verify_signature": False})
            connection = UUID(claims["binding"]["connection_id"])
            self.asked.append(connection)
            if connection in self.silent:
                self.calls.append(_REVOKE)
                raise httpx.ConnectError("the worker is down")
        return await super().__call__(request)


class _Fleet:
    """One organization whose routes file names one worker, and the accounts on it."""

    def __init__(self, world: _World, worker: _Mount, conn: Connection) -> None:
        self.world, self.worker, self.conn = world, worker, conn
        self.org = world.org

    async def seed(self, namespace: str, subjects: tuple[str, ...]) -> dict[str, UUID]:
        """`_seed` on the fleet's worker, each account with its binding record and two
        versions of a token record in the worker's mount."""
        connections = await _seed(self.org, namespace, subjects, worker_id=self.world.worker_id)
        for subject, connection in connections.items():
            self._stored(subject, connection)
        await self.worker._store_finished()
        assert self.tokens() >= set(connections.values())
        return connections

    def _stored(self, subject: str, connection: UUID) -> None:
        self.worker.stored[str(connection)] = {
            "org": self.org,
            "requester": subject,
            "worker_id": str(self.world.worker_id),
            "profile_digest": _PROFILE,
            "nonce": str(uuid4()),
            "connection_id": str(connection),
            "generation": 1,
        }

    async def linking(self, namespace: str, subject: str) -> UUID:
        """A link in flight: the row a finish writes before it sends the worker the code,
        and the records the worker stored for the connection."""
        from server.knowledge.store import pg_mcp_worker_enrollment as accounts

        account = accounts.AccountKey(
            self.org, namespace, subject, self.world.worker_id, _PROFILE, uuid4()
        )
        origin = accounts.WriteOrigin("pg-erasure", "-", "pg-erasure", "asserted")
        async with accounts.owner_transaction(account) as conn:
            assert await accounts.open_link(conn, account, origin, seconds=120)
        self._stored(subject, account.connection_id)
        await self.worker._store_finished()
        assert account.connection_id in self.tokens()
        return account.connection_id

    def tokens(self) -> set[UUID]:
        """The connections whose token record the mount still holds."""
        return {
            UUID(connection)
            for connection in self.worker.stored
            if self.worker.path(connection, token=True) in self.worker.mount.paths
        }

    async def accounts(self) -> set[UUID]:
        rows = await self.conn.fetch(
            "SELECT connection_id FROM loom.mcp_worker_accounts WHERE org = $1", self.org
        )
        return {row["connection_id"] for row in rows}

    async def erase_owner(self, subject: str, *, before: int | None = None) -> None:
        """The lifecycle call an owner's deletion makes, with the owner's revocation
        stubbed: outright, or a cutoff at `before`."""
        from server.auth import revocation
        from server.knowledge.app import connected_accounts

        async def cutoffs(spellings: list[str], **kwargs: object) -> dict[str, int | None]:
            return {s: before for s in spellings if s == subject}

        self.world.monkeypatch.setattr(revocation, "cutoffs", cutoffs)
        await connected_accounts.stop_subjects(
            [subject], org=self.org, revoke=False, erase_owner=True, respect_cutoff=True
        )


async def _revoke_step(org: str, namespace: str) -> int:
    """The namespace erasure's worker step, as the saga calls it."""
    from server.erasure.app import saga_steps

    step = dict(saga_steps.NAMESPACE_STEPS)["worker_credentials.revoke"]
    return await step(org, namespace)


@pytest.fixture
async def fleet(stores: Connection, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Fleet]:
    world = _World(monkeypatch)
    worker = _Mount(world)
    world.worker = worker
    # A routes file of its own channel to the companion.
    world.provision(person_authorization=True)
    try:
        yield _Fleet(world, worker, stores)
    finally:
        await worker.store.aclose()
        await worker.service.aclose()
        for channel in world.channels:
            await channel.close()
        await _cleanup(stores, world.org)


@pytest.mark.asyncio
async def test_owner_erasure_waits_for_the_token(
    fleet: _Fleet, monkeypatch: pytest.MonkeyPatch
) -> None:
    """While the worker is silent the erasure fails as retryable and deletes nothing of
    the owner's: the account rows, and the sources and copies the later pass erases."""
    from server.core.errors import OverloadedError
    from server.knowledge.app import connected_accounts

    source_passes: list[str] = []
    erase_sources = connected_accounts.erase_worker_sources

    async def sources(org: str, owner: str, before: int | None) -> None:
        source_passes.append(owner)
        await erase_sources(org, owner, before)

    monkeypatch.setattr(connected_accounts, "erase_worker_sources", sources)
    team = await fleet.seed("team", ("erased", "kept"))
    elsewhere = await fleet.seed("elsewhere", ("erased",))
    owned = {team["erased"], elsewhere["erased"]}
    fleet.worker.down = True
    with pytest.raises(OverloadedError, match=_INCOMPLETE):
        await fleet.erase_owner("erased")
    assert await _rows(fleet.conn, fleet.org, "team", "erased") == _expected(1, 1)
    assert await _rows(fleet.conn, fleet.org, "elsewhere", "erased") == _expected(1, 1)
    assert source_passes == [] and fleet.tokens() == {*owned, team["kept"]}

    fleet.worker.down = False
    await fleet.erase_owner("erased")
    assert await _rows(fleet.conn, fleet.org, "team", "erased") == _expected(0, 1)
    assert await _rows(fleet.conn, fleet.org, "elsewhere", "erased") == _expected(0, 1)
    assert source_passes == ["erased"]
    # No token of the owner is left, and another person's is untouched.
    assert fleet.tokens() == {team["kept"]}
    assert await _rows(fleet.conn, fleet.org, "team", "kept") == _expected(1, 1)
    for connection in owned:
        record = fleet.worker.binding(connection)
        assert record is not None and record["state"] == "revoked"


@pytest.mark.asyncio
async def test_an_owners_account_written_after_the_cutoff_is_neither_asked_about_nor_deleted(
    fleet: _Fleet,
) -> None:
    old = await fleet.seed("team", ("owner",))
    new = await fleet.seed("elsewhere", ("owner",))
    async with asyncio.timeout(10), fleet.conn.transaction():
        await fleet.conn.execute(
            "UPDATE loom.mcp_worker_accounts SET updated_at = updated_at - interval '1 hour'"
            " WHERE org = $1 AND namespace = 'team'",
            fleet.org,
        )
    await fleet.erase_owner("owner", before=int(time.time()) - 60)
    assert fleet.worker.asked == [old["owner"]]
    assert await fleet.accounts() == {new["owner"]} and fleet.tokens() == {new["owner"]}


async def _owners_read(fleet: _Fleet, connection: UUID) -> CurrentRead:
    """The live read of a source in `team` that `owner` registered on `connection`, as
    a live read resolves it: the account and the approval come from the stores, through
    the directory a server composes; the registry row and the caller are the test's."""
    from server.knowledge.app import mcp_worker_pg_directory as directory
    from server.knowledge.app import mcp_worker_runtime as runtime
    from server.knowledge.app.mcp_worker_authority import (
        CurrentRead,
        ReaderStanding,
        RequestedResource,
    )
    from server.knowledge.domain.mcp_worker_source import WORKER_REGISTRATION
    from server.knowledge.domain.sources import (
        MIRRORED_ACCESS,
        KnowledgeSource,
        WorkerSourceHistory,
    )
    from server.knowledge.store import pg_mcp_worker_approvals as approvals

    worker_id = fleet.world.worker_id
    registration = {
        "version": 1,
        "worker_id": str(worker_id),
        "profile_digest": _PROFILE,
        "owner_connection_id": str(connection),
        "owner_connection_generation": 1,
        "approval_generation": await approvals.current_generation(
            fleet.org, "team", worker_id, _PROFILE, "live", False
        ),
        "selection_generation": 1,
        "mode": "live",
        "reader_policy": "owner_only",
    }
    registered = KnowledgeSource(
        org=fleet.org,
        namespace="team",
        name="handbook",
        kind="mcp",
        source_id=str(uuid4()),
        access=MIRRORED_ACCESS,
        credential_mode="worker",
        owner_subject="owner",
        connection_id=str(connection),
        worker_history=WorkerSourceHistory(
            "",
            "mcp",
            json.dumps({WORKER_REGISTRATION: json.dumps(registration)}),
            json.dumps([{"id": "doc:one", "type": "resource"}]),
            "",
        ),
    )

    async def standing(_request: RequestedResource) -> ReaderStanding:
        return ReaderStanding("owner")

    async def source(_org: str, _namespace: str, _name: str) -> KnowledgeSource:
        return registered

    routes = runtime.current_routes()
    assert routes is not None
    live = directory.live_directory(routes)
    return CurrentRead(
        RequestedResource(fleet.org, "team", "handbook", "doc:one"),
        standing,
        source,
        live.connection,
        live.enrollment,
        live.worker_approval,
        live.owner_standing,
    )


@pytest.mark.asyncio
async def test_an_account_its_owner_disconnects_during_the_pass_is_kept_as_disconnected(
    fleet: _Fleet, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An owner who signed in again after the cutoff disconnects an account once the pass
    has asked its worker and before the pass deletes its row. The row is then written
    after the cutoff and is kept, inactive, and its token is deleted: what a disconnect
    leaves. A read through it answers the owner `reconnect`, and the owner connects
    again."""
    from server.auth import revocation
    from server.knowledge.app.mcp_worker_read import WorkerReadRefused
    from server.knowledge.store import pg_mcp_worker_enrollment as enrollment

    world = fleet.world
    team = await fleet.seed("team", ("owner", "other"))
    read = await _owners_read(fleet, team["owner"])
    # While the account is active the read resolves to it.
    scope = await read.resolve()
    assert (scope.requester, scope.connection_id) == ("owner", team["owner"])

    async with asyncio.timeout(10), fleet.conn.transaction():
        await fleet.conn.execute(
            "UPDATE loom.mcp_worker_accounts SET updated_at = updated_at - interval '1 hour'"
            " WHERE org = $1",
            fleet.org,
        )
    key = enrollment.AccountKey(
        fleet.org, "team", "owner", world.worker_id, _PROFILE, team["owner"]
    )
    origin = enrollment.WriteOrigin("pg-erasure", "-", "human:owner", "asserted")
    delete_accounts = enrollment.delete_accounts
    disconnected: list[bool] = []

    async def disconnected_first(org: str, connections: Any, **kwargs: Any) -> int:
        # The disconnect's own write commits once the worker has answered the pass.
        assert fleet.worker.asked == [team["owner"]] and connections == (team["owner"],)
        async with enrollment.owner_transaction(key) as conn:
            disconnected.append(
                await enrollment.revoke_account(conn, key, generation=1, origin=origin)
            )
        return await delete_accounts(org, connections, **kwargs)

    monkeypatch.setattr(enrollment, "delete_accounts", disconnected_first)
    await fleet.erase_owner("owner", before=int(time.time()) - 60)
    assert disconnected == [True]
    rows = await fleet.conn.fetch(
        "SELECT connection_id, subject, generation, active FROM loom.mcp_worker_accounts"
        " WHERE org = $1 ORDER BY subject",
        fleet.org,
    )
    assert [tuple(row) for row in rows] == [
        (team["other"], "other", 1, True),
        (team["owner"], "owner", 1, False),
    ]
    record = fleet.worker.binding(team["owner"])
    assert record is not None and record["state"] == "revoked"
    assert fleet.tokens() == {team["other"]}

    # The same read is now refused before any worker call, with the word that tells
    # the owner to connect again.
    with pytest.raises(WorkerReadRefused) as refused:
        await read.resolve()
    assert refused.value.reason == "reconnect"

    # The owner connects again: a new connection with a token of its own.
    await revocation.load_at_boot()  # a token is refused until the list has loaded
    person = world.person("owner")
    state, cookie = await world.started(person)
    assert (await world.finish(person, state, cookie))[:2] == world.connected
    (again,) = await fleet.accounts() - set(team.values())
    assert fleet.tokens() == {team["other"], again}


@pytest.mark.asyncio
async def test_namespace_erasure_revokes_each_account_before_it_deletes_the_rows(
    fleet: _Fleet, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.erasure.app import saga_steps
    from server.knowledge.store import pg_mcp_worker_enrollment as enrollment

    team = await fleet.seed("team", ("alice", "bob"))
    elsewhere = await fleet.seed("elsewhere", ("alice",))
    order: list[tuple[str, int]] = []
    delete_accounts = enrollment.delete_accounts

    async def deleting(org: str, connections: Any, **kwargs: Any) -> int:
        order.append(("revoked", len(fleet.worker.asked)))
        return await delete_accounts(org, connections, **kwargs)

    monkeypatch.setattr(enrollment, "delete_accounts", deleting)
    ran = []
    for name, step in saga_steps.authority_steps(saga_steps.NAMESPACE_STEPS):
        if name in ("worker_credentials.revoke", "pg_knowledge.delete"):
            ran.append((name, await step(fleet.org, "team")))
            order.append((name, len(await fleet.accounts())))
    # Both accounts were asked about before the first row went; the step deleted the two
    # rows and the next one the rest: two challenges and a link each, and the approval.
    assert ran == [("worker_credentials.revoke", 2), ("pg_knowledge.delete", 2 * 3 + 1)]
    assert order == [("revoked", 2), ("worker_credentials.revoke", 1), ("pg_knowledge.delete", 1)]
    assert sorted(fleet.worker.asked, key=str) == sorted(team.values(), key=str)
    # Another namespace's account and token are untouched.
    assert await fleet.accounts() == {elsewhere["alice"]}
    assert fleet.tokens() == {elsewhere["alice"]}


@pytest.mark.asyncio
@pytest.mark.parametrize("erasure", ["owner", "namespace", "org"])
async def test_an_erasure_asks_the_worker_about_a_link_in_flight_and_deletes_its_row(
    fleet: _Fleet, erasure: str
) -> None:
    """The row a finish wrote before it sent the code is an account row to an owner's
    erasure, a namespace erasure and an org's deletion: the worker is asked to delete the
    connection's token, and the row goes once the worker confirmed."""
    from server.core.errors import OverloadedError
    from server.knowledge.app import mcp_worker_credentials

    async def erase() -> None:
        if erasure == "owner":
            await fleet.erase_owner("erased")
        elif erasure == "namespace":
            assert await _revoke_step(fleet.org, "team") == 1
        else:
            revoked = await mcp_worker_credentials.revoke_for_org(
                fleet.org, wait_s=mcp_worker_credentials.REVOKE_WAIT_S
            )
            assert revoked == 1

    connection = await fleet.linking("team", "erased")
    fleet.worker.silent = {connection}
    with pytest.raises(OverloadedError, match=_INCOMPLETE):
        await erase()
    # Unconfirmed: the row, still a link in flight, names the token.
    assert fleet.worker.asked == [connection]
    assert await fleet.accounts() == {connection} and fleet.tokens() == {connection}
    in_flight = await fleet.conn.fetchval(
        "SELECT link_until IS NOT NULL AND NOT active FROM loom.mcp_worker_accounts"
        " WHERE org = $1 AND connection_id = $2",
        fleet.org,
        connection,
    )
    assert in_flight is True
    fleet.worker.silent = set()
    await erase()
    assert fleet.worker.asked == [connection, connection]
    assert await fleet.accounts() == set() and fleet.tokens() == set()
    record = fleet.worker.binding(connection)
    assert record is not None and record["state"] == "revoked"


@pytest.mark.asyncio
async def test_a_retried_namespace_erasure_still_finds_the_accounts(fleet: _Fleet) -> None:
    from server.core.errors import OverloadedError

    team = await fleet.seed("team", ("alice", "bob"))
    fleet.worker.silent = {team["bob"]}
    with pytest.raises(OverloadedError, match=_INCOMPLETE):
        await _revoke_step(fleet.org, "team")
    # The unconfirmed account's row is still there to name its token.
    assert await fleet.accounts() == {team["bob"]} and fleet.tokens() == {team["bob"]}
    fleet.worker.silent = set()
    assert await _revoke_step(fleet.org, "team") == 1
    assert await fleet.accounts() == set() and fleet.tokens() == set()


@pytest.mark.asyncio
async def test_a_confirmed_account_is_not_asked_again_by_a_retry(fleet: _Fleet) -> None:
    from server.core.errors import OverloadedError

    team = await fleet.seed("team", ("alice", "bob", "carol"))
    fleet.worker.silent = {team["carol"]}
    with pytest.raises(OverloadedError, match=_INCOMPLETE):
        await _revoke_step(fleet.org, "team")
    first = list(fleet.worker.asked)
    assert sorted(first, key=str) == sorted(team.values(), key=str)
    with pytest.raises(OverloadedError, match=_INCOMPLETE):
        await _revoke_step(fleet.org, "team")
    assert fleet.worker.asked[len(first) :] == [team["carol"]]


async def _skipped(
    fleet: _Fleet, caplog: pytest.LogCaptureFixture, *, worker_id: UUID | None, profile: str
) -> list[str]:
    """Seed two accounts no worker can be asked about, run the worker step and the step
    that deletes the rows, and return the step's log lines."""
    from server.erasure.store import steps_pg
    from server.knowledge.app import mcp_worker_credentials as credentials

    await _seed(fleet.org, "team", ("alice", "bob"), worker_id=worker_id, profile=profile)
    with caplog.at_level(logging.WARNING, logger=credentials.__name__):
        assert await _revoke_step(fleet.org, "team") == 0
    assert fleet.worker.revokes == 0 and len(await fleet.accounts()) == 2
    assert await steps_pg.delete_pg_knowledge_by_namespace(fleet.org, "team") == 2 * 4 + 1
    assert await fleet.accounts() == set()
    return [r.getMessage() for r in caplog.records if r.name == credentials.__name__]


@pytest.mark.asyncio
async def test_a_worker_removed_from_the_routes_is_skipped_and_named(
    fleet: _Fleet, caplog: pytest.LogCaptureFixture
) -> None:
    removed = uuid4()
    lines = await _skipped(fleet, caplog, worker_id=removed, profile=_PROFILE)
    # One line for the worker, whatever the number of its accounts, with its id alone.
    assert lines == [f"worker_credential_unreached worker_id={removed}"]


@pytest.mark.asyncio
async def test_a_profile_removed_from_the_routes_is_skipped_and_named(
    fleet: _Fleet, caplog: pytest.LogCaptureFixture
) -> None:
    lines = await _skipped(fleet, caplog, worker_id=fleet.world.worker_id, profile="d" * 64)
    assert lines == [f"worker_credential_unreached worker_id={fleet.world.worker_id}"]


@pytest.mark.asyncio
async def test_an_operators_account_is_deleted_without_a_call(
    fleet: _Fleet, caplog: pytest.LogCaptureFixture
) -> None:
    # The routes file provisions this profile with no person's authorization.
    lines = await _skipped(fleet, caplog, worker_id=fleet.world.worker_id, profile="c" * 64)
    assert lines == []


@pytest.mark.asyncio
async def test_routes_that_are_configured_and_not_loaded_fail_the_erasure(
    fleet: _Fleet, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core.errors import OverloadedError
    from server.knowledge.app import mcp_worker_runtime as runtime
    from server.settings import settings

    team = await fleet.seed("team", ("alice",))
    monkeypatch.setattr(runtime, "_routes", None)
    # A deployment with no routes file has no worker to ask: the row is left for the
    # step that deletes it.
    assert await _revoke_step(fleet.org, "team") == 0
    monkeypatch.setattr(settings, "knowledge_source_worker_routes_file", "/etc/loom/routes.json")
    with pytest.raises(OverloadedError, match=_INCOMPLETE):
        await _revoke_step(fleet.org, "team")
    with pytest.raises(OverloadedError, match=_INCOMPLETE):
        await fleet.erase_owner("alice")
    assert fleet.worker.revokes == 0
    assert await fleet.accounts() == {team["alice"]} and fleet.tokens() == {team["alice"]}


@pytest.mark.asyncio
@pytest.mark.parametrize("refresh", ["before the erasure", "after the erasure"])
async def test_a_person_erased_while_a_refresh_is_in_flight_has_no_token_left(
    fleet: _Fleet, refresh: str
) -> None:
    """A refresh read the token record at its second version and writes the next one
    over it: before the erasure, which then deletes every version, or after it, when the
    version it names is gone and the write is refused."""
    from loom_source_worker.credential_store import TokenRecord
    from pydantic import SecretStr

    (connection,) = (await fleet.seed("team", ("erased",))).values()
    refreshed = TokenRecord(access_token=SecretStr("refreshed-token"), expires_at=2**40)

    async def write() -> bool:
        return await fleet.worker.store.put_token(connection, refreshed, version=2)

    if refresh == "before the erasure":
        assert await write()
        await fleet.erase_owner("erased")
    else:
        await fleet.erase_owner("erased")
        assert not await write()
    assert fleet.tokens() == set() and await fleet.accounts() == set()


@pytest.mark.asyncio
async def test_the_step_is_a_no_op_under_the_clickhouse_authority(
    fleet: _Fleet, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.erasure.app import saga_steps
    from server.settings import settings

    team = await fleet.seed("team", ("alice",))
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    assert await _revoke_step(fleet.org, "team") == 0
    names = [name for name, _ in saga_steps.authority_steps(saga_steps.NAMESPACE_STEPS)]
    assert "worker_credentials.revoke" not in names
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    assert fleet.worker.revokes == 0 and await fleet.accounts() == {team["alice"]}


@pytest.mark.asyncio
async def test_an_orgs_deletion_deletes_each_token_before_its_batches(fleet: _Fleet) -> None:
    """The org_delete job's Postgres step: each account of the org is asked about and a
    confirmed one's row goes at once; while one is unconfirmed the org keeps its step and
    no batch runs. An account no worker can be asked about goes with its batch."""
    from server.core import pg
    from server.erasure.app import org_delete
    from server.erasure.store import org_deletions, org_scope

    team = await fleet.seed("team", ("alice", "bob"))
    await fleet.seed("elsewhere", ("carol",))
    unreached = await _seed(fleet.org, "team", ("dave",), worker_id=uuid4())
    fleet.worker.silent = {team["bob"]}
    record = await org_deletions.start(fleet.org, 0.0)
    record.step = org_deletions.PG_BATCHES

    async def run_pass() -> None:
        await org_delete._pg_batches(org_delete._Pass([record], 60, await org_deletions.clock()))

    try:
        await run_pass()  # it deleted two rows: no round
        assert (record.step, record.rounds, record.cursor) == ("pg", 0, None)
        assert await fleet.accounts() == {team["bob"], unreached["dave"]}
        assert fleet.tokens() == {team["bob"]}
        readers = await org_scope.pg_counts(fleet.org)
        assert readers["pg:loom.mcp_worker_source_readers"] == 4
        await run_pass()  # it deleted none: a round
        assert (record.step, record.rounds) == ("pg", 1)
        assert await fleet.accounts() == {team["bob"], unreached["dave"]}
        fleet.worker.silent = set()
        await run_pass()
        assert (record.step, record.rounds) == ("erase", 1)
        assert await fleet.accounts() == set() and fleet.tokens() == set()
        assert await org_scope.pg_counts(fleet.org) == {}
    finally:
        await pg.execute("DELETE FROM loom.org_deletions WHERE org = $1", fleet.org)


@pytest.mark.asyncio
async def test_a_namespace_of_two_thousand_accounts_completes_over_retries(
    fleet: _Fleet, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The step's bound is a fraction of the work: every run deletes the rows it had
    confirmed, no account is asked about again once its row is gone, and the erasure
    ends with no row and no token."""
    from server.core.errors import OverloadedError
    from server.erasure.app import saga_steps

    world = fleet.world
    worker = _Worker(world.worker_id, world.grant_key)
    world.worker = worker
    world.provision(person_authorization=True)
    rows = await fleet.conn.fetch(
        "INSERT INTO loom.mcp_worker_accounts (org, namespace, agent, subject, session_id,"
        " actor, source_class, worker_id, profile_digest, connection_id, generation, active)"
        " SELECT $1, 'team', '-', 'person-' || n, '-', 'human:person-' || n, 'asserted',"
        " $2, $3, gen_random_uuid(), 1, true FROM generate_series(1, 2000) AS n"
        " RETURNING connection_id",
        fleet.org,
        world.worker_id,
        world.digest,
    )
    left = {str(row["connection_id"]) for row in rows}
    worker.stored = {connection: {} for connection in left}
    worker.service_seconds = 0.001
    monkeypatch.setattr(saga_steps, "REVOKE_WAIT_S", 0.5)
    confirmed: set[str] = set()
    seen = runs = 0
    done = False
    async with asyncio.timeout(300):
        while not done:
            runs += 1
            try:
                await _revoke_step(fleet.org, "team")
                done = True
            except OverloadedError:
                pass
            asked = worker.revoked[seen:]
            seen = len(worker.revoked)
            assert not confirmed & set(asked)
            now = {str(connection) for connection in await fleet.accounts()}
            assert len(now) < len(left), "a run deleted no row"
            confirmed |= left - now
            left = now
    assert runs > 1 and left == set() and worker.stored == {}


@pytest.mark.asyncio
async def test_the_companion_is_down_through_an_erasure(
    fleet: _Fleet, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The saga's own step runner over the worker step and the delete that follows:
    while the companion is down the erasure fails as retryable and checkpoints neither
    step; once it is back both run."""
    from server.core.errors import OverloadedError
    from server.erasure.app import saga, saga_steps

    team = await fleet.seed("team", ("alice", "bob"))
    checkpoints: list[list[str]] = []

    async def checkpoint(*, steps_completed: list[str], **_: Any) -> None:
        checkpoints.append(steps_completed)

    monkeypatch.setattr(saga, "checkpoint", checkpoint)
    steps = [
        (name, step)
        for name, step in saga_steps.authority_steps(saga_steps.NAMESPACE_STEPS)
        if name in ("worker_credentials.revoke", "pg_knowledge.delete")
    ]
    completed: set[str] = set()
    # The saga's request row: a checkpoint reopens its Postgres ledger row, which no
    # erasure of this test wrote.
    row: Any = {"org": fleet.org, "id": str(uuid4())}

    async def erase() -> None:
        for name, step in steps:

            async def run(step: Any = step) -> int:
                return int(await step(fleet.org, "team"))

            await saga._do_step(step_name=name, step_fn=run, completed=completed, row=row)

    fleet.worker.down = True
    for _attempt in range(2):
        with pytest.raises(saga.ErasureStepError) as failed:
            await erase()
        assert failed.value.step == "worker_credentials.revoke"
        assert isinstance(failed.value.cause, OverloadedError)
        assert isinstance(failed.value.cause, saga._TRANSIENT_FAILURES)
        # No step is checkpointed while a token exists, and no row was deleted.
        assert completed == set() and checkpoints == []
        assert await fleet.accounts() == set(team.values()) == fleet.tokens()
    fleet.worker.down = False
    await erase()
    assert checkpoints == [["worker_credentials.revoke"], sorted(completed)]
    assert completed == {"worker_credentials.revoke", "pg_knowledge.delete"}
    assert await fleet.accounts() == set() and fleet.tokens() == set()
