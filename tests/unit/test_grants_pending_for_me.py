"""One org-level call answers "what can I approve"."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pytest

import server.identity.app.grants as grants_mod
from server.auth.authz import CachedGate as _REAL_GATE
from server.auth.jwt import AuthInfo
from server.identity.api.models_grants import GrantsPendingForMeInput
from server.identity.domain.grants import PendingGrant
from server.identity.store import grants as grants_repo
from server.operations.base import Role

ORG = "clickhouse"


def _request(
    namespace: str, subject: str, at: datetime, *, has_admin: bool = False
) -> PendingGrant:
    return PendingGrant.from_row(
        {
            "namespace": namespace,
            "kind": "memory",
            "subject": subject,
            "role": "writer",
            "status": "pending",
            "pending_role": None,
            "pending_since": at,
            "granted_at": at,
            "has_admin": has_admin,
        }
    )


# The caller's own admin queue: one request on `team`.
_TEAM = _request("team", "carol", datetime(2026, 9, 18, 11), has_admin=True)


class _Store:
    """`pending_to_decide` over `rows` as the statement answers it: the requests in the
    caller's own namespaces and the others `claim` reaches (None: all of them), newest
    first, a window at a time. Records each call."""

    def __init__(self, rows: list[PendingGrant]) -> None:
        self.rows = rows
        self.calls: list[dict[str, Any]] = []

    @staticmethod
    def _key(r: PendingGrant) -> tuple[int, str, str]:
        at = r.pending_since or r.granted_at
        assert at is not None
        return (int(at.timestamp()), r.namespace, r.subject)

    async def __call__(
        self,
        org: str,
        subjects: list[str],
        *,
        claim: list[str] | None,
        after: tuple[int, str, str] | None = None,
        limit: int = 500,
        ch: Any = None,
    ) -> tuple[list[PendingGrant], tuple[int, str, str] | None]:
        self.calls.append({"subjects": subjects, "claim": claim, "after": after})
        listed = sorted(
            (r for r in self.rows if r.has_admin or claim is None or r.namespace in claim),
            key=self._key,
            reverse=True,
        )
        if after is not None:
            listed = [r for r in listed if self._key(r) < after]
        window = listed[:limit]
        return window, (self._key(window[-1]) if len(window) == limit else None)


def _wire(
    monkeypatch: pytest.MonkeyPatch,
    auth: AuthInfo,
    rows: list[PendingGrant],
    *,
    admitted: set[str],
) -> tuple[_Store, list[tuple[str, str, Role]]]:
    """The store answers from `rows`; the gate admits the caller as admin on `admitted`.
    Returns the store and the gate checks made."""
    import server.auth.aliases as aliases
    import server.auth.authz as authz
    import server.auth.context as ctx

    checked: list[tuple[str, str, Role]] = []
    store = _Store(rows)

    async def _aliases(org: str, subject: str, *, ch: Any = None) -> list[str]:
        return [subject, subject + "@x"]

    class _Gate:
        def __init__(self, auth: AuthInfo, org: str) -> None:
            self.org = org

        async def admits(self, namespace: str, role: Role) -> bool:
            checked.append((self.org, namespace, role))
            return namespace in admitted

    monkeypatch.setattr(grants_repo, "pending_to_decide", store)
    monkeypatch.setattr(aliases, "subject_aliases", _aliases)
    monkeypatch.setattr(authz, "CachedGate", _Gate)
    monkeypatch.setattr(ctx, "current_auth", lambda: auth)
    return store, checked


def _token(**kw: Any) -> AuthInfo:
    return AuthInfo(
        **{
            "subject": "boss",
            "org": ORG,
            "namespaces": ("*",),
            "roles": (Role.ORG_ADMIN,),
            "is_service_account": False,
            **kw,
        }
    )


def _real_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    """The gate itself decides, with no grant held (the grant map is empty in unit
    tests), no inheriting creator and no org-readable code namespace."""
    import server.auth.authz as authz
    import server.auth.service_accounts as service_accounts

    async def _none(*_: Any) -> None:
        return None

    async def _not_code(*_: Any) -> bool:
        return False

    monkeypatch.setattr(authz, "CachedGate", _REAL_GATE)
    monkeypatch.setattr(service_accounts, "inheriting_creator", _none)
    monkeypatch.setattr(authz, "is_org_readable_code_namespace", _not_code)


@pytest.mark.asyncio
async def test_pending_for_me_reads_one_statement_scoped_by_the_callers_aliases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    join = PendingGrant.from_row(
        {
            "namespace": "code-private",
            "kind": "code",
            "subject": "bob",
            "role": "viewer",
            "status": "pending",
            "pending_role": None,
            "pending_since": datetime(2026, 9, 18, 12),
            "granted_at": datetime(2026, 9, 18, 12),
            "has_admin": True,
        }
    )
    elevation = PendingGrant.from_row(
        {
            "namespace": "team",
            "kind": "memory",
            "subject": "carol",
            "role": "viewer",
            "status": "active",
            "pending_role": "writer",
            "pending_since": None,
            "granted_at": datetime(2026, 9, 18, 11),
            "has_admin": True,
        }
    )
    store, checked = _wire(
        monkeypatch, _token(subject="alice", roles=(Role.ADMIN,)), [join, elevation], admitted=set()
    )
    out = await grants_mod.handle_grants_pending_for_me(GrantsPendingForMeInput(org=ORG))
    assert store.calls == [{"subjects": ["alice", "alice@x"], "claim": [], "after": None}]
    assert checked == []
    rows = {r.namespace: r for r in out.rows}
    # a join request: role IS the request
    assert (
        rows["code-private"].requested_role == "viewer"
        and rows["code-private"].current_role == "viewer"
    )
    assert rows["code-private"].kind == "code"
    # an elevation request on an existing grant
    assert rows["team"].requested_role == "writer" and rows["team"].current_role == "viewer"
    # no pending_since → falls back to granted_at so the bell can sort
    assert rows["team"].pending_since == datetime(2026, 9, 18, 11)


@pytest.mark.asyncio
async def test_an_org_admin_is_shown_the_requests_on_a_namespace_with_no_admin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A request on a namespace no one administers waits on the org's admins: each one the
    gate admits as an admin of that namespace, where `grants.approve` will take their
    decision. A namespace the gate refuses them is not listed, and their own namespaces'
    requests take no gate check. The gate is not asked past `limit` rows kept."""
    _, checked = _wire(
        monkeypatch,
        _token(),
        [
            _TEAM,
            _request("orphan", "bob", datetime(2026, 9, 18, 12)),
            _request("hidden", "dan", datetime(2026, 9, 18, 13)),
            _request("orphan", "eve", datetime(2026, 9, 18, 10)),
            _request("later", "ivy", datetime(2026, 9, 18, 9)),
        ],
        admitted={"orphan"},
    )
    out = await grants_mod.handle_grants_pending_for_me(GrantsPendingForMeInput(org=ORG))
    assert [(r.namespace, r.subject, r.has_admin) for r in out.rows] == [
        ("orphan", "bob", False),
        ("team", "carol", True),
        ("orphan", "eve", False),
    ]
    # One gate check per namespace, at the role grants.approve needs.
    assert sorted(checked) == [
        (ORG, "hidden", Role.ADMIN),
        (ORG, "later", Role.ADMIN),
        (ORG, "orphan", Role.ADMIN),
    ]

    checked.clear()
    limited = await grants_mod.handle_grants_pending_for_me(
        GrantsPendingForMeInput(org=ORG, limit=2)
    )
    assert [r.subject for r in limited.rows] == ["bob", "carol"]
    assert sorted(checked) == [(ORG, "hidden", Role.ADMIN), (ORG, "orphan", Role.ADMIN)]


@pytest.mark.asyncio
async def test_the_gate_keeps_a_restricted_namespace_with_no_admin_off_an_org_admins_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No org authority reaches a restricted namespace, so the real gate leaves its request
    off the list (the statement leaves out what the directory restricts; the repository
    config restricts too): to an org admin who may not know the name, it would confirm
    it."""
    import server.identity.app.namespace_classification as nc

    _wire(
        monkeypatch,
        _token(),
        [
            _TEAM,
            _request("secret", "dan", datetime(2026, 9, 18, 13)),
            _request("orphan", "bob", datetime(2026, 9, 18, 12)),
        ],
        admitted=set(),
    )
    _real_gate(monkeypatch)
    nc.reset()
    nc._cache[ORG] = (1e12, frozenset({"secret"}))
    try:
        out = await grants_mod.handle_grants_pending_for_me(GrantsPendingForMeInput(org=ORG))
    finally:
        nc.reset()
    assert [(r.namespace, r.has_admin) for r in out.rows] == [("orphan", False), ("team", True)]


@pytest.mark.asyncio
async def test_a_platform_admin_is_shown_the_requests_but_not_a_repositorys(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A platform admin passes `org_admin` in any org, and the real gate admits them as an
    admin of any namespace of it but a repository, which their authority does not
    administer: a repository's request stays off their list."""
    from server.auth.directory import directory

    async def _is_repository(org: str, namespace: str) -> bool:
        return namespace == "repo"

    _wire(
        monkeypatch,
        _token(subject="ops", org="home", roles=(Role.PLATFORM_ADMIN,)),
        [
            _TEAM,
            _request("repo", "dan", datetime(2026, 9, 18, 13)),
            _request("orphan", "bob", datetime(2026, 9, 18, 12)),
        ],
        admitted=set(),
    )
    _real_gate(monkeypatch)
    monkeypatch.setattr(directory(), "is_repository", _is_repository)
    out = await grants_mod.handle_grants_pending_for_me(GrantsPendingForMeInput(org=ORG))
    assert [(r.namespace, r.subject, r.has_admin) for r in out.rows] == [
        ("orphan", "bob", False),
        ("team", "carol", True),
    ]


@pytest.mark.asyncio
async def test_a_platform_admin_whose_own_claim_covers_a_repository_is_shown_its_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In their own org, a platform admin's `*` claim admits them as the repository's
    admin, as `grants.approve` does, without their platform authority."""
    from server.auth.directory import directory

    async def _is_repository(org: str, namespace: str) -> bool:
        return namespace == "repo"

    _wire(
        monkeypatch,
        _token(subject="ops", roles=(Role.PLATFORM_ADMIN,)),
        [_TEAM, _request("repo", "dan", datetime(2026, 9, 18, 13))],
        admitted=set(),
    )
    _real_gate(monkeypatch)
    monkeypatch.setattr(directory(), "is_repository", _is_repository)
    out = await grants_mod.handle_grants_pending_for_me(GrantsPendingForMeInput(org=ORG))
    assert [(r.namespace, r.has_admin) for r in out.rows] == [("repo", False), ("team", True)]


@pytest.mark.asyncio
async def test_a_refusal_the_gate_could_not_verify_marks_the_poll_the_servers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The directory unreadable for a namespace with no admin: the gate refuses its
    request, and the poll counts as the server's failure (`fail_closed`), not a clean
    answer."""
    from server.auth import fail_closed
    from server.auth.directory import ClassificationUnavailable, directory
    from server.core import request_work

    async def _is_restricted(org: str, namespace: str) -> bool:
        if namespace == "unread":
            raise ClassificationUnavailable("no snapshot")
        return False

    _wire(
        monkeypatch,
        _token(),
        [
            _TEAM,
            _request("unread", "dan", datetime(2026, 9, 18, 13)),
            _request("orphan", "bob", datetime(2026, 9, 18, 12)),
        ],
        admitted=set(),
    )
    _real_gate(monkeypatch)
    monkeypatch.setattr(directory(), "is_restricted", _is_restricted)
    request_work.begin()
    out = await grants_mod.handle_grants_pending_for_me(GrantsPendingForMeInput(org=ORG))
    assert [r.namespace for r in out.rows] == ["orphan", "team"]
    assert fail_closed.answered_unverified()


@pytest.mark.asyncio
async def test_refused_rows_filling_the_first_window_do_not_hide_older_ones(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The gate runs after the read, so a window of refused rows is followed by the next,
    each starting after the last row read, until `limit` rows pass; each namespace is
    checked once."""
    monkeypatch.setattr(grants_mod, "_WINDOW", 2)
    dan, fay, gus = (
        _request("hidden", s, datetime(2026, 9, 18, h, m))
        for s, h, m in (("dan", 14, 0), ("fay", 13, 0), ("gus", 12, 30))
    )
    bob = _request("orphan", "bob", datetime(2026, 9, 18, 12))
    store, checked = _wire(
        monkeypatch,
        _token(),
        [dan, fay, gus, bob, _TEAM, _request("orphan", "eve", datetime(2026, 9, 18, 10))],
        admitted={"orphan"},
    )
    out = await grants_mod.handle_grants_pending_for_me(GrantsPendingForMeInput(org=ORG, limit=2))
    assert [(r.namespace, r.subject) for r in out.rows] == [("orphan", "bob"), ("team", "carol")]
    # Three refused rows fill the first window and half the second.
    assert [c["after"] for c in store.calls] == [None, _Store._key(fay), _Store._key(bob)]
    assert sorted(checked) == [(ORG, "hidden", Role.ADMIN), (ORG, "orphan", Role.ADMIN)]


@pytest.mark.asyncio
async def test_a_poll_reads_at_most_four_windows_then_the_callers_own_requests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The windows a poll reads are capped: past them, a longer backlog of refused rows
    hides an older request on a namespace with no admin until it shrinks, but not one in
    the caller's own namespaces, which one more read takes from where the windows
    stopped."""
    monkeypatch.setattr(grants_mod, "_WINDOW", 1)
    refused = [
        _request("hidden", f"u{i}", datetime(2026, 9, 18, 14, i))
        for i in range(grants_mod._MAX_WINDOWS)
    ]
    store, _ = _wire(
        monkeypatch,
        _token(),
        [*refused, _request("orphan", "bob", datetime(2026, 9, 18, 12)), _TEAM],
        admitted={"orphan"},
    )
    out = await grants_mod.handle_grants_pending_for_me(GrantsPendingForMeInput(org=ORG, limit=1))
    assert [(r.namespace, r.subject) for r in out.rows] == [("team", "carol")]
    *windows, own = store.calls
    assert len(windows) == grants_mod._MAX_WINDOWS
    assert all(c["claim"] is None for c in windows)
    assert (own["claim"], own["after"]) == ([], _Store._key(refused[0]))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("auth", "claim"),
    [
        # An org admin's own authority reaches past its claim in its own org, except the
        # `write_namespaces` the gate holds it to (`authz.org_reach`). On a token its
        # principal does not use itself, such as a third-party client's sign-in session, it
        # reads within the names its claim gives, its writable set first, as the gate's
        # can_write does; all of them for `*`; and nothing in another org.
        (_token(namespaces=("a", "b")), None),
        (_token(namespaces=("a",), write_namespaces=("b",)), ["b"]),
        (_token(), None),
        (_token(namespaces=("a", "b"), session_id="s1"), ["a", "b"]),
        (_token(session_id="s1"), None),
        (_token(org="home", namespaces=("a",)), []),
        # A platform admin's own authority reaches past its claim, in any org, except the
        # `write_namespaces` the gate holds it to: those names in its own org, and no
        # namespace of another org.
        (_token(org="home", namespaces=("a",), roles=(Role.PLATFORM_ADMIN,)), None),
        (_token(write_namespaces=("b",), roles=(Role.PLATFORM_ADMIN,)), ["b"]),
        (_token(org="home", write_namespaces=("b",), roles=(Role.PLATFORM_ADMIN,)), []),
        # A third-party client's sign-in session does not wield platform_admin, which
        # counts as writer there: no org authority, in its own org or another. Loom's own
        # sign-in session wields it.
        (
            _token(
                namespaces=("a",),
                roles=(Role.PLATFORM_ADMIN,),
                session_id="s1",
                first_party=False,
            ),
            [],
        ),
        (
            _token(
                org="home",
                namespaces=("a",),
                roles=(Role.PLATFORM_ADMIN,),
                session_id="s1",
                first_party=False,
            ),
            [],
        ),
        (
            _token(
                org="home",
                namespaces=("a",),
                roles=(Role.PLATFORM_ADMIN,),
                session_id="s1",
                first_party=True,
            ),
            None,
        ),
        # A claim of no namespace admits nothing without that reach; a namespace admin
        # everywhere by claim is not an org admin; a scoped token carries no org authority,
        # whatever its roles.
        (_token(namespaces=()), None),
        (_token(namespaces=(), session_id="s1"), []),
        (_token(roles=(Role.ADMIN,)), []),
        (_token(ns_roles=(("team", "admin"),)), []),
    ],
)
async def test_the_statement_reads_what_the_claim_leaves_the_gate_to_admit(
    monkeypatch: pytest.MonkeyPatch, auth: AuthInfo, claim: list[str] | None
) -> None:
    """`claim` is the namespaces with no admin the statement reads: None for every one,
    [] for none."""
    store, _ = _wire(monkeypatch, auth, [_TEAM], admitted=set())
    out = await grants_mod.handle_grants_pending_for_me(GrantsPendingForMeInput(org=ORG))
    assert [c["claim"] for c in store.calls] == [claim]
    assert [(r.namespace, r.has_admin) for r in out.rows] == [("team", True)]


@pytest.mark.parametrize("org", ["", "-", "*"])
def test_platform_authority_reaches_past_the_claim_in_a_tenant_org_only(org: str) -> None:
    """A platform admin's own authority reaches past its claim in a tenant org
    (`authz.platform_reach`), never in an org of `''`, `-` or `*`: there the bell reads no
    namespace with no admin for a token of another org."""
    from server.auth.authz import platform_reach

    auth = _token(org="home", namespaces=("a",), roles=(Role.PLATFORM_ADMIN,))
    assert platform_reach(auth, ORG) and not platform_reach(auth, org)
    assert grants_mod._claim_names(auth, ORG) is None
    assert grants_mod._claim_names(auth, org) == []


@pytest.mark.asyncio
async def test_the_statement_on_clickhouse_local() -> None:
    """The one pass on real SQL. `boss` administers `own`, so its requests (a join and an
    elevation) carry `has_admin`. A claim of None adds the requests on namespaces with no
    live admin (`orphan`'s admin grant is revoked), a claim of names those within it and
    a claim of [] none, never on a directory row that is restricted, inactive or missing,
    never boss's own request, and never on a namespace someone else administers; a
    namespace boss administers is read with no directory row (`bare`). A full window's
    cursor starts the next after its last row, requests in the same second ordered by
    namespace, then subject."""
    from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl

    if CLICKHOUSE is None:
        pytest.skip("clickhouse binary not installed")
    directory = [
        ("own", 1, "standard"),
        ("orphan", 1, "standard"),
        ("adminned", 1, "standard"),
        ("other", 1, "standard"),
        ("secret", 1, "restricted"),
        ("gone", 0, "standard"),
    ]
    admin, pending = "'active', NULL, NULL", "'pending', NULL"
    grants = [
        ("own", "boss", "admin", "08:00", "NULL", admin),
        ("own", "req", "writer", "09:00", "NULL", f"{pending}, '2026-09-18 09:00:00'"),
        ("own", "hal", "viewer", "07:00", "NULL", "'active', 'writer', '2026-09-18 10:00:00'"),
        ("orphan", "old", "admin", "06:00", "'2026-09-18 07:00:00'", admin),
        ("orphan", "bob", "writer", "12:00", "NULL", f"{pending}, '2026-09-18 12:00:00'"),
        ("orphan", "ivy", "writer", "12:00", "NULL", f"{pending}, '2026-09-18 12:00:00'"),
        ("orphan", "boss", "writer", "13:00", "NULL", f"{pending}, '2026-09-18 13:00:00'"),
        ("adminned", "ann", "admin", "08:00", "NULL", admin),
        ("adminned", "carol", "writer", "11:00", "NULL", f"{pending}, '2026-09-18 11:00:00'"),
        ("other", "fay", "writer", "11:30", "NULL", f"{pending}, '2026-09-18 11:30:00'"),
        ("other", "kim", "writer", "12:00", "NULL", f"{pending}, '2026-09-18 12:00:00'"),
        ("bare", "boss", "admin", "08:00", "NULL", admin),
        ("bare", "jo", "writer", "08:30", "NULL", f"{pending}, '2026-09-18 08:30:00'"),
        ("secret", "dan", "writer", "14:00", "NULL", f"{pending}, '2026-09-18 14:00:00'"),
        ("gone", "eve", "writer", "15:00", "NULL", f"{pending}, '2026-09-18 15:00:00'"),
        ("nodir", "gus", "writer", "16:00", "NULL", f"{pending}, '2026-09-18 16:00:00'"),
    ]
    ch = LocalCH(
        ddl("namespaces"),
        ddl("namespace_grants"),
        "INSERT INTO loom.namespaces (org, namespace, kind, active, classification, created_at,"
        " updated_at) VALUES "
        + ", ".join(
            f"('{ORG}', '{n}', 'memory', {a}, '{c}', now(), now())" for n, a, c in directory
        ),
        "INSERT INTO loom.namespace_grants (org, namespace, subject, role, granted_at,"
        " granted_by, revoked_at, version, status, pending_role, pending_since) VALUES "
        + ", ".join(
            f"('{ORG}', '{n}', '{s}', '{r}', '2026-09-18 {t}:00', 'o', {rev}, 1, {rest})"
            for n, s, r, t, rev, rest in grants
        ),
    )

    async def read(claim: list[str] | None) -> list[tuple[str, str, bool]]:
        rows, cursor = await grants_repo.pending_to_decide(ORG, ["boss"], claim=claim, ch=ch)
        assert cursor is None
        return [(r.namespace, r.subject, r.has_admin) for r in rows]

    own = [("own", "hal", True), ("own", "req", True), ("bare", "jo", True)]
    noon = [("other", "kim", False), ("orphan", "ivy", False), ("orphan", "bob", False)]
    assert await read([]) == own
    assert await read(None) == [*noon, ("other", "fay", False), *own]
    assert await read(["orphan"]) == [*noon[1:], *own]

    paged: list[tuple[str, str]] = []
    after: grants_repo.PendingCursor | None = None
    for _ in range(10):
        rows, after = await grants_repo.pending_to_decide(
            ORG, ["boss"], claim=None, after=after, limit=1, ch=ch
        )
        paged += [(r.namespace, r.subject) for r in rows]
        if after is None:
            break
    assert paged == [(n, s) for n, s, _ in [*noon, ("other", "fay", False), *own]]


def test_a_request_read_without_has_admin_is_an_error_not_an_administered_one() -> None:
    """A row the gate would skip for lacking the column fails instead."""
    row = {"namespace": "orphan", "subject": "bob", "role": "writer", "status": "pending"}
    with pytest.raises(KeyError):
        PendingGrant.from_row(row)


@pytest.mark.asyncio
async def test_pending_for_me_without_a_principal_is_empty(monkeypatch) -> None:
    import server.auth.context as ctx

    monkeypatch.setattr(ctx, "current_auth", lambda: None)
    out = await grants_mod.handle_grants_pending_for_me(GrantsPendingForMeInput(org=ORG))
    assert out.rows == []


def test_the_op_is_registered_org_level_and_not_listed_on_the_curated_toolsets() -> None:
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.operations.toolsets import op_toolsets

    op = OPERATIONS_BY_NAME["grants.pending_for_me"]
    assert op.required_role == Role.VIEWER and op.idempotent
    # by-name only: the 14,000-token listing ceiling is untouched
    assert not ({"core", "coding", "atomic"} & set(op_toolsets("grants.pending_for_me")))
