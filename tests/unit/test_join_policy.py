"""A namespace says how it is joined; code namespaces are
read-only and joined, not inherited."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.identity.domain import join_policy as jp
from server.identity.domain.grants import GrantState
from tests.unit.join_fake import directory_row, wire_join

# --- resolution -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("row", "expected"),
    [
        (None, "approval"),
        ({}, "approval"),
        ({"visibility": "public"}, "open"),  # legacy public row: viewer joined at once
        ({"visibility": "public", "requires_approval": True}, "approval"),
        ({"visibility": "private"}, "approval"),
        ({"visibility": "private", "join_policy": "inherit"}, "approval"),
        ({"visibility": "private", "join_policy": "open"}, "open"),  # explicit wins over private
        ({"visibility": "public", "join_policy": "approval"}, "approval"),
        ({"visibility": "public", "join_policy": "closed"}, "closed"),
        ({"visibility": "public", "join_policy": "nonsense"}, "open"),  # unknown word = inherit
    ],
)
def test_effective_join_policy_folds_inherit_into_the_old_rule(
    row: dict[str, Any] | None, expected: str
) -> None:
    assert jp.effective_join_policy(row) == expected


@pytest.mark.parametrize(
    ("policy", "role", "decision"),
    [
        ("open", "viewer", "active"),
        ("open", "writer", "pending"),
        ("open", "admin", "pending"),
        ("approval", "viewer", "pending"),
        ("approval", "writer", "pending"),
        ("closed", "viewer", "closed"),
        ("closed", "admin", "closed"),
    ],
)
def test_join_gate(policy: str, role: str, decision: str) -> None:
    assert jp.join_gate(policy=policy, role=role) == decision


def test_code_roles_are_reader_and_maintainer_only() -> None:
    """Viewer (reader) and admin (maintainer) both exist on a
    repository and may be requested; writer never does."""
    assert jp.code_role_ceiling_violation("code", "viewer") is None
    assert jp.code_role_ceiling_violation("code", "admin") is None
    assert jp.code_role_ceiling_violation("memory", "writer") is None
    msg = jp.code_role_ceiling_violation("code", "writer")
    assert msg and "readers and maintainers" in msg and "'writer'" in msg


@pytest.mark.asyncio
async def test_maintainer_request_on_an_open_code_namespace_pends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Asking for maintainer is a request, never instant, even where readers
    join at once; a current maintainer decides."""
    import server.identity.app.namespace_membership as ns

    ch = wire_join(monkeypatch, directory_row(join_policy="open"))
    out = await ns.handle_namespace_join(_join("admin"))
    assert out.status == "pending" and out.requested_role == "admin"
    assert ch.inserted[0]["status"] == "pending" and ch.inserted[0]["role"] == "admin"


# --- handler: namespace.join ----------------------------------------------------------


def _join(role: str = "viewer"):
    from server.identity.api.models import NamespaceJoinInput

    return NamespaceJoinInput(org="clickhouse", namespace="code-clickhouse", role=role)


@pytest.mark.asyncio
async def test_open_code_namespace_joins_at_once_as_viewer(monkeypatch: pytest.MonkeyPatch) -> None:
    import server.identity.app.namespace_membership as ns

    ch = wire_join(monkeypatch, directory_row())
    out = await ns.handle_namespace_join(_join("viewer"))
    assert out.joined is True and out.status == "active" and out.role == "viewer"
    assert (
        ch.inserted and ch.inserted[0]["status"] == "active" and ch.inserted[0]["role"] == "viewer"
    )


@pytest.mark.parametrize(
    "row",
    [
        directory_row(kind="memory", visibility="public", join_policy="inherit"),
        directory_row(kind="memory", join_policy="open"),
        directory_row(),
    ],
    ids=["public-memory", "open-memory", "open-repository"],
)
@pytest.mark.asyncio
async def test_a_join_that_names_no_role_lands_at_viewer_on_an_open_namespace(
    monkeypatch: pytest.MonkeyPatch, row: dict[str, Any]
) -> None:
    """Fails when a join that names no role asks for writer: on an open memory namespace it
    files a request and leaves the caller out, and on an open repository the writer
    ceiling refuses it."""
    import server.identity.app.namespace_membership as ns
    from server.identity.api.models import NamespaceJoinInput

    ch = wire_join(monkeypatch, row)
    out = await ns.handle_namespace_join(NamespaceJoinInput(org="clickhouse", namespace="team"))
    assert (out.joined, out.status, out.role, out.requested_role) == (
        True,
        "active",
        "viewer",
        None,
    )
    assert [(r["role"], r["status"]) for r in ch.inserted] == [("viewer", "active")]


@pytest.mark.asyncio
async def test_a_join_that_names_no_role_asks_for_viewer_on_an_approval_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A join that names no role asks for the least role; more is asked for by name."""
    import server.identity.app.namespace_membership as ns
    from server.identity.api.models import NamespaceJoinInput

    ch = wire_join(monkeypatch, directory_row(kind="memory", join_policy="approval"))
    out = await ns.handle_namespace_join(NamespaceJoinInput(org="clickhouse", namespace="team"))
    assert (out.status, out.requested_role) == ("pending", "viewer")
    assert [(r["role"], r["status"]) for r in ch.inserted] == [("viewer", "pending")]


@pytest.mark.asyncio
async def test_writer_join_on_a_code_namespace_hits_the_ceiling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.identity.app.namespace_membership as ns
    from server.core.errors import ValidationError

    ch = wire_join(monkeypatch, directory_row())
    with pytest.raises(ValidationError) as ei:
        await ns.handle_namespace_join(_join("writer"))
    assert ei.value.to_detail()["code"] == "ROLE_CEILING"
    assert ch.inserted == []


@pytest.mark.asyncio
async def test_approval_code_namespace_pends_a_viewer_join(monkeypatch: pytest.MonkeyPatch) -> None:
    import server.identity.app.namespace_membership as ns

    ch = wire_join(monkeypatch, directory_row(join_policy="approval"))
    out = await ns.handle_namespace_join(_join("viewer"))
    assert out.status == "pending" and out.requested_role == "viewer"
    assert ch.inserted[0]["status"] == "pending"


@pytest.mark.asyncio
async def test_a_closed_namespace_answers_a_stranger_as_an_absent_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without a grant, a closed namespace's refusal would confirm the name exists."""
    import server.identity.app.namespace_membership as ns
    from server.core.errors import NotFoundError

    ch = wire_join(monkeypatch, directory_row(join_policy="closed", kind="code"))
    with pytest.raises(NotFoundError) as closed:
        await ns.handle_namespace_join(_join("viewer"))
    ch_absent = wire_join(monkeypatch, None)
    with pytest.raises(NotFoundError) as absent:
        await ns.handle_namespace_join(_join("viewer"))
    assert str(closed.value) == str(absent.value)
    assert ch.inserted == [] and ch_absent.inserted == []


@pytest.mark.asyncio
async def test_a_restricted_namespace_answers_a_stranger_as_an_absent_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A restricted row is kept out of the directory; a stranger's join must neither
    pend a request nor list its admins, which would confirm the name. The one listed
    shape, a restricted repository whose rule is approval, still takes a request for its
    maintainer."""
    import server.identity.app.namespace_membership as ns
    from server.core.errors import NotFoundError

    ch = wire_join(
        monkeypatch,
        directory_row(kind="memory", join_policy="approval", classification="restricted"),
    )
    with pytest.raises(NotFoundError):
        await ns.handle_namespace_join(_join("viewer"))
    assert ch.inserted == []

    ch = wire_join(
        monkeypatch, directory_row(kind="code", join_policy="approval", classification="restricted")
    )
    ch.admins = ["ann"]
    out = await ns.handle_namespace_join(_join("viewer"))
    assert out.status == "pending" and ch.inserted[0]["status"] == "pending"


# (namespace, kind, visibility, join_policy, requires_approval, classification): seven
# shapes restricted by the directory row, three by the repository config alone
# (`_CONFIG_RESTRICTED`, one over a row that is not a repository's), and two that are not
# restricted.
_SHAPES = [
    ("mem-r", "memory", "public", "approval", 0, "restricted"),
    ("code-r-approval", "code", "private", "approval", 0, "restricted"),
    ("code-r-inherit", "code", "private", "inherit", 0, "restricted"),
    ("code-r-open", "code", "private", "open", 0, "restricted"),
    ("code-r-public-inherit", "code", "public", "inherit", 0, "restricted"),
    ("code-r-public-asks", "code", "public", "inherit", 1, "restricted"),
    ("code-r-closed", "code", "private", "closed", 0, "restricted"),
    ("code-config-open", "code", "private", "open", 0, "standard"),
    ("code-config-approval", "code", "private", "approval", 0, "standard"),
    ("mem-config-approval", "memory", "public", "approval", 0, "standard"),
    ("code-plain", "code", "private", "open", 0, "standard"),
    ("mem-public", "memory", "public", "inherit", 0, "standard"),
]
_CONFIG_RESTRICTED = {"code-config-open", "code-config-approval", "mem-config-approval"}


def test_browse_lists_a_restricted_namespace_exactly_where_the_join_takes_a_stranger(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Browse decides in SQL, before the LIMIT, what the join decides in Python: for each
    shape it lists the row exactly where `listed_when_restricted` holds over the resolved
    rule, and a page as long as the listed rows holds every one of them. Restricted means
    by its directory row or by its repository config, as the join reads both."""
    import asyncio

    from server.auth.directory import directory
    from server.identity.api.models import NamespaceBrowseInput
    from server.identity.app import namespace as ns_app
    from server.identity.store import namespace_guides
    from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl

    if CLICKHOUSE is None:
        pytest.skip("clickhouse binary not installed")
    values = ", ".join(
        f"('o', '{name}', '{kind}', '{vis}', '{policy}', {asks}, '{cls}', 1, now(), now())"
        for name, kind, vis, policy, asks, cls in _SHAPES
    )
    ch = LocalCH(
        ddl("namespaces"),
        ddl("namespace_grants"),
        "INSERT INTO loom.namespaces (org, namespace, kind, visibility, join_policy, "
        f"requires_approval, classification, active, created_at, updated_at) VALUES {values}",
    )

    async def _none(*_a: Any) -> set[str]:
        return set()

    async def _no_guides(*_a: Any) -> dict[str, Any]:
        return {}

    for target in ("server.core.ch", "server.identity.app.namespace"):
        monkeypatch.setattr(f"{target}.get_client", lambda: ch)
    monkeypatch.setattr(ns_app, "_restricted_names", _none)
    monkeypatch.setattr(namespace_guides, "summaries", _no_guides)
    monkeypatch.setattr(ns_app, "resolve_subject", lambda _: None)
    monkeypatch.setattr(
        directory(), "restricted_code_namespaces", lambda org: set(_CONFIG_RESTRICTED)
    )

    def joinable(name: str, kind: str, vis: str, policy: str, asks: int, cls: str) -> bool:
        row = {"visibility": vis, "join_policy": policy, "requires_approval": bool(asks)}
        restricted = cls == "restricted" or name in _CONFIG_RESTRICTED
        return not restricted or jp.listed_when_restricted(kind, jp.effective_join_policy(row))

    listed = sorted(s[0] for s in _SHAPES if joinable(*s))
    # A restricted `closed` repository is hidden with `include_closed` too.
    for limit, include_closed in ((100, False), (len(listed), False), (100, True)):
        body = NamespaceBrowseInput(org="o", limit=limit, include_closed=include_closed)
        out = asyncio.run(ns_app.handle_namespace_browse(body))
        assert sorted(r.namespace for r in out.rows) == listed
        # Browse drops code rows; none of the remaining rows may be restricted.
        returned = {r.namespace for r in out.rows}
        restricted = {s[0] for s in _SHAPES if s[5] == "restricted"} | _CONFIG_RESTRICTED
        assert not ({r.namespace for r in out.rows if r.kind != "code"} & restricted)
        assert "code-config-approval" in returned


def test_browse_matches_no_summary_of_more_restricted_names_than_one_parameter_carries(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """1,102 restricted names, longer together than one parameter may be, on a client
    that refuses a longer parameter. Three listed public rows hold a guide summary with
    the word searched: a standard one, and two restricted repositories whose rule
    resolves to approval, the first and the last of the restricted names. The search
    answers the standard row alone. Fails when the names are bound whole, and when a
    summary of a name in a later parameter matches."""
    import asyncio

    from server.auth.directory import directory
    from server.identity.api.models import NamespaceBrowseInput
    from server.identity.app import namespace as ns_app
    from server.identity.store import namespace_guides
    from tests.unit.clickhouse_local import CLICKHOUSE, FieldBoundCH, ddl

    if CLICKHOUSE is None:
        pytest.skip("clickhouse binary not installed")
    first, last = "a-code-asks", "z-code-asks"
    restricted = {first, last, *(f"m{i:063d}" for i in range(1100))}
    assert sorted(restricted)[0] == first and sorted(restricted)[-1] == last
    ch = FieldBoundCH(
        tmp_path,
        ddl("namespaces"),
        ddl("namespace_grants"),
        ddl("namespace_guides"),
        "INSERT INTO loom.namespaces (org, namespace, kind, visibility, join_policy, "
        "requires_approval, classification, active, created_at, updated_at) VALUES "
        "('o', 'mem-public', 'memory', 'public', 'inherit', 0, 'standard', 1, now(), now()), "
        f"('o', '{first}', 'code', 'public', 'inherit', 1, 'restricted', 1, now(), now()), "
        f"('o', '{last}', 'code', 'public', 'inherit', 1, 'restricted', 1, now(), now())",
        "INSERT INTO loom.namespace_guides (org, namespace, revision, summary) VALUES "
        f"('o', 'mem-public', 1, 'quarterly plans'), ('o', '{first}', 1, 'merger plans'), "
        f"('o', '{last}', 1, 'layoff plans')",
    )

    async def _restricted(*_a: Any) -> set[str]:
        return set(restricted)

    async def _no_guides(*_a: Any) -> dict[str, Any]:
        return {}

    for target in ("server.core.ch", "server.identity.app.namespace"):
        monkeypatch.setattr(f"{target}.get_client", lambda: ch)
    monkeypatch.setattr(ns_app, "_restricted_names", _restricted)
    monkeypatch.setattr(namespace_guides, "summaries", _no_guides)
    monkeypatch.setattr(ns_app, "resolve_subject", lambda _: None)
    monkeypatch.setattr(directory(), "restricted_code_namespaces", lambda org: set())

    def browse(query: str) -> list[str]:
        body = NamespaceBrowseInput(org="o", query=query)
        out = asyncio.run(ns_app.handle_namespace_browse(body))
        return sorted(r.namespace for r in out.rows)

    assert browse("") == [first, "mem-public", last]  # each row is in the directory
    assert browse("plans") == ["mem-public"]


def test_browse_lists_a_closed_namespace_only_to_its_member_or_a_flat_admin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """To a caller with no grant or request there, `namespace.join` answers a closed
    namespace as an absent name, so browse lists one, with `include_closed`, only to its
    member (under any of their spellings, or a delegated token or its creator), a flat
    admin or a caller with auth off, as `code.repos` lists one. A delegated token's
    standing is its own rows, which its leave ends, and its role the one its gate admits:
    its creator's within its claim. It decides in SQL, before the LIMIT: a stranger's
    one-row page holds the open repository, not nothing."""
    import asyncio

    from server.auth.directory import directory
    from server.identity.api.models import NamespaceBrowseInput
    from server.identity.app import namespace as ns_app
    from server.identity.store import namespace_guides
    from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl
    from tests.unit.principals import acting_as, principal

    if CLICKHOUSE is None:
        pytest.skip("clickhouse binary not installed")
    ch = LocalCH(
        ddl("namespaces"),
        ddl("namespace_grants"),
        "INSERT INTO loom.namespaces (org, namespace, kind, visibility, join_policy, "
        "requires_approval, classification, active, created_at, updated_at) VALUES "
        "('o', 'code-open', 'code', 'private', 'open', 0, 'standard', 1, now(), now()), "
        "('o', 'code-closed', 'code', 'private', 'closed', 0, 'standard', 1, now(), now()), "
        "('o', 'mem-closed', 'memory', 'public', 'closed', 0, 'standard', 1, now(), now())",
        "INSERT INTO loom.namespace_grants (org, namespace, subject, role, status, granted_at,"
        " granted_by, version) VALUES "
        # alice's rows under her two spellings: the admin grant counts, whatever the order.
        "('o', 'mem-closed', 'Alice@X.com', 'admin', 'active', now(), 'ann', 1), "
        "('o', 'mem-closed', 'alice', 'viewer', 'active', now(), 'ann', 1), "
        "('o', 'mem-closed', 'alice@x.com', 'writer', 'pending', now(), 'ann', 1), "
        "('o', 'code-closed', 'Carol@X.com', 'viewer', 'pending', now(), 'ann', 1), "
        # a delegated token's own grant, which its gate reads only on a restricted row
        "('o', 'code-closed', 'tok', 'viewer', 'active', now(), 'ann', 1)",
    )

    async def _none(*_a: Any) -> set[str]:
        return set()

    async def _no_guides(*_a: Any) -> dict[str, Any]:
        return {}

    for target in ("server.core.ch", "server.identity.app.namespace"):
        monkeypatch.setattr(f"{target}.get_client", lambda: ch)
    monkeypatch.setattr(ns_app, "_restricted_names", _none)
    monkeypatch.setattr(namespace_guides, "summaries", _no_guides)
    monkeypatch.setattr(directory(), "restricted_code_namespaces", lambda org: set())

    async def _spellings(org: str, subject: str, **_k: Any) -> list[str]:
        return [subject, {"carol": "carol@x.com", "alice": "alice@x.com"}.get(subject, subject)]

    monkeypatch.setattr(ns_app, "subject_aliases", _spellings)

    def browse(
        subject: str, role: str, *, limit: int = 100, include_closed: bool = True, creator=""
    ) -> list[Any]:
        body = NamespaceBrowseInput(org="o", limit=limit, include_closed=include_closed)
        who = principal(role, org="o", subject=subject, namespaces=("*",), creator=creator)
        with acting_as(who if subject else None):  # no subject: auth off
            return asyncio.run(ns_app.handle_namespace_browse(body)).rows

    def listed(*args: Any, **kwargs: Any) -> list[str]:
        return [r.namespace for r in browse(*args, **kwargs)]

    def standing(*args: Any, **kwargs: Any) -> dict[str, tuple[str, str]]:
        return {r.namespace: (r.my_status, r.my_role) for r in browse(*args, **kwargs)}

    assert listed("bob", "viewer") == ["code-open"]
    assert listed("bob", "viewer", limit=1) == ["code-open"]
    assert listed("bob", "viewer", limit=1, include_closed=False) == ["code-open"]
    assert standing("carol", "viewer") == {
        "code-closed": ("pending", ""),
        "code-open": ("none", ""),
    }
    assert standing("tok", "viewer", creator="alice") == {
        "mem-closed": ("none", "viewer"),
        "code-closed": ("member", ""),
        "code-open": ("none", ""),
    }
    assert standing("tok", "writer", creator="alice")["mem-closed"] == ("none", "writer")
    assert listed("alice", "viewer") == ["mem-closed", "code-open"]
    assert listed("alice", "viewer", include_closed=False) == ["code-open"]
    assert sorted(listed("root", "admin")) == ["code-closed", "code-open", "mem-closed"]
    monkeypatch.setattr(ns_app, "resolve_subject", lambda *_a: "you")
    assert sorted(listed("", "viewer")) == ["code-closed", "code-open", "mem-closed"]  # auth off
    assert listed("root", "admin", include_closed=False) == ["code-open"]


def test_browse_lists_a_delegated_token_s_role_as_its_gate_admits_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A delegated token's role is its creator's within the token's claim
    (`authz._check_delegated`): on a memory namespace only where the claim reaches, on a
    configured repository wherever the creator's grant is (a code read needs that grant
    alone), but not on a `code` row with no configured entry, which the gate does not count
    as code; on a restricted repository only where the claim names it, at the lower of
    the creator's grant and the token's own; none where the restrictions are unread. Its
    standing is its own grant or request."""
    import asyncio

    from server.auth.directory import directory
    from server.identity.api.models import NamespaceBrowseInput
    from server.identity.app import namespace as ns_app
    from server.identity.store import namespace_guides
    from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl
    from tests.unit.principals import acting_as, principal

    if CLICKHOUSE is None:
        pytest.skip("clickhouse binary not installed")
    ch = LocalCH(
        ddl("namespaces"),
        ddl("namespace_grants"),
        "INSERT INTO loom.namespaces (org, namespace, kind, visibility, join_policy, "
        "requires_approval, classification, active, created_at, updated_at) VALUES "
        "('o', 'mem', 'memory', 'public', 'open', 0, 'standard', 1, now(), now()), "
        "('o', 'code-cfg', 'code', 'private', 'open', 0, 'standard', 1, now(), now()), "
        "('o', 'code-bare', 'code', 'private', 'open', 0, 'standard', 1, now(), now()), "
        "('o', 'code-r', 'code', 'private', 'approval', 1, 'restricted', 1, now(), now())",
        "INSERT INTO loom.namespace_grants (org, namespace, subject, role, status, granted_at,"
        " granted_by, version) VALUES "
        "('o', 'mem', 'alice', 'admin', 'active', now(), 'ann', 1), "
        "('o', 'code-cfg', 'alice', 'admin', 'active', now(), 'ann', 1), "
        "('o', 'code-bare', 'alice', 'admin', 'active', now(), 'ann', 1), "
        "('o', 'code-r', 'alice', 'admin', 'active', now(), 'ann', 1), "
        "('o', 'code-r', 'tok', 'viewer', 'active', now(), 'ann', 1), "
        "('o', 'mem', 'tok', 'viewer', 'pending', now(), 'tok', 1)",
    )

    async def _restricted(*_a: Any) -> set[str]:
        return {"code-r"}

    async def _unread(*_a: Any) -> None:
        return None

    async def _guides(org: str, names: list[str]) -> dict[str, Any]:
        return {n: {"revision": 1, "summary": f"about {n}"} for n in names}

    async def _spellings(org: str, subject: str, **_k: Any) -> list[str]:
        return [subject]

    for target in ("server.core.ch", "server.identity.app.namespace"):
        monkeypatch.setattr(f"{target}.get_client", lambda: ch)
    monkeypatch.setattr(ns_app, "_restricted_names", _restricted)
    monkeypatch.setattr(ns_app, "subject_aliases", _spellings)
    monkeypatch.setattr(namespace_guides, "summaries", _guides)
    monkeypatch.setattr(directory(), "restricted_code_namespaces", lambda org: set())
    configured = {"code-cfg", "code-r"}
    monkeypatch.setattr(
        directory(), "code_entry", lambda org, ns: object() if ns in configured else None
    )

    def browse(*named: str) -> list[Any]:
        token = principal(
            "viewer", org="o", subject="tok", namespaces=("team-a", *named), creator="alice"
        )
        with acting_as(token):
            body = NamespaceBrowseInput(org="o", limit=100)
            return asyncio.run(ns_app.handle_namespace_browse(body)).rows

    def listed(*named: str) -> dict[str, tuple[str, str]]:
        return {r.namespace: (r.my_status, r.my_role) for r in browse(*named)}

    assert listed() == {
        "mem": ("pending", ""),
        "code-cfg": ("none", "viewer"),
        "code-bare": ("none", ""),
        "code-r": ("member", ""),
    }
    assert listed("code-r")["code-r"] == ("member", "viewer")
    # A guide summary shows on a public row, and on a private one only where a role is listed:
    # `namespace.guide_get` refuses the token on the row with no configured entry.
    assert {r.namespace for r in browse() if r.guide_summary} == {"mem", "code-cfg"}
    monkeypatch.setattr(ns_app, "_restricted_names", _unread)
    assert {role for _, role in listed("code-r").values()} == {""}


@pytest.mark.asyncio
async def test_a_member_is_told_the_namespace_is_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    import server.identity.app.namespace_membership as ns
    from server.core.errors import AuthInsufficientError
    from server.identity.store import grants as grants_repo

    ch = wire_join(monkeypatch, directory_row(join_policy="closed", kind="memory"))

    async def _member(*_a: Any, **_k: Any) -> GrantState:
        return GrantState.from_row({"role": "viewer", "status": "active", "pending_role": None})

    monkeypatch.setattr(grants_repo, "find_any_grant", _member)
    with pytest.raises(AuthInsufficientError) as ei:
        await ns.handle_namespace_join(_join("writer"))
    assert ei.value.to_detail()["join_policy"] == "closed"
    assert ch.inserted == []


@pytest.mark.asyncio
async def test_legacy_public_memory_namespace_keeps_its_instant_viewer_join(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.identity.app.namespace_membership as ns

    ch = wire_join(
        monkeypatch, directory_row(kind="memory", visibility="public", join_policy="inherit")
    )
    out = await ns.handle_namespace_join(_join("viewer"))
    assert out.status == "active"
    out2 = await ns.handle_namespace_join(_join("writer"))
    assert out2.status == "pending", "writer self-joins still pend on a memory namespace"
    assert len(ch.inserted) == 2


@pytest.mark.asyncio
async def test_legacy_private_memory_namespace_still_pends(monkeypatch: pytest.MonkeyPatch) -> None:
    import server.identity.app.namespace_membership as ns

    wire_join(
        monkeypatch, directory_row(kind="memory", visibility="private", join_policy="inherit")
    )
    out = await ns.handle_namespace_join(_join("viewer"))
    assert out.status == "pending"


@pytest.mark.asyncio
async def test_a_second_request_stays_a_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """A pending writer request followed by an admin request is still only a
    request: the first one never becomes an active base role."""
    import server.identity.app.namespace_membership as ns
    from server.identity.domain.grants import GrantState
    from server.identity.store import grants as grants_repo

    ch = wire_join(monkeypatch, directory_row(kind="memory", join_policy="approval"))

    async def _pending_writer(*_: Any, **__: Any) -> GrantState:
        return GrantState.from_row({"role": "writer", "status": "pending", "granted_by": "alice"})

    monkeypatch.setattr(grants_repo, "find_any_grant", _pending_writer)
    out = await ns.handle_namespace_join(_join("admin"))
    assert out.status == "pending" and out.requested_role == "admin"
    (row,) = ch.inserted
    assert (row["status"], row["role"], row["pending_role"]) == ("pending", "admin", None)


@pytest.mark.asyncio
async def test_a_waiting_request_does_not_hold_back_an_open_viewer_join(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pending row grants nothing, so a viewer join on an open namespace still
    grants viewer at once, and the request for more stays on file beside it."""
    import server.identity.app.namespace_membership as ns
    from server.identity.domain.grants import GrantState
    from server.identity.store import grants as grants_repo

    ch = wire_join(monkeypatch, directory_row(kind="memory", join_policy="open"))
    ch.admins = ["ann"]
    asked_at = datetime(2026, 1, 2, 3, 4, 5)

    async def _pending_writer(*_: Any, **__: Any) -> GrantState:
        return GrantState.from_row(
            {
                "role": "writer",
                "status": "pending",
                "granted_by": "alice",
                "pending_since": asked_at,
            }
        )

    monkeypatch.setattr(grants_repo, "find_any_grant", _pending_writer)
    out = await ns.handle_namespace_join(_join("viewer"))
    # viewer is in effect; the writer request still waits on the admins.
    assert (out.joined, out.role, out.status, out.requested_role, out.pending_admins) == (
        True,
        "viewer",
        "active",
        "writer",
        ["ann"],
    )
    (row,) = ch.inserted
    assert (row["status"], row["role"], row["pending_role"], row["pending_since"]) == (
        "active",
        "viewer",
        "writer",
        asked_at,
    )


@pytest.mark.asyncio
async def test_a_waiting_viewer_request_on_an_open_namespace_is_granted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A viewer request left waiting, on a namespace since made open, is granted by a
    viewer join and leaves no request behind."""
    import server.identity.app.namespace_membership as ns
    from server.identity.domain.grants import GrantState
    from server.identity.store import grants as grants_repo

    ch = wire_join(monkeypatch, directory_row(kind="memory", join_policy="open"))

    async def _pending_viewer(*_: Any, **__: Any) -> GrantState:
        return GrantState.from_row({"role": "viewer", "status": "pending", "granted_by": "alice"})

    monkeypatch.setattr(grants_repo, "find_any_grant", _pending_viewer)
    out = await ns.handle_namespace_join(_join("viewer"))
    assert (out.joined, out.status, out.requested_role, out.pending_admins) == (
        True,
        "active",
        None,
        [],
    )
    (row,) = ch.inserted
    assert (row["status"], row["role"], row["pending_role"], row["pending_since"]) == (
        "active",
        "viewer",
        None,
        None,
    )


@pytest.mark.asyncio
async def test_the_request_kept_beside_an_open_viewer_join_waits_for_the_admins(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Read back on clickhouse-local: after the join, the row is alice's active viewer
    grant, and the admins' pending list still holds her writer request, from when she
    asked, as an elevation."""
    from contextlib import nullcontext

    import server.identity.app.namespace_membership as ns
    from server.identity.store import grants as grants_repo
    from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl

    if CLICKHOUSE is None:
        pytest.skip("clickhouse binary not installed")
    ch = KeptCH(
        tmp_path,
        ddl("namespaces"),
        ddl("sso_links"),
        ddl("namespace_grants"),
        "INSERT INTO loom.namespaces (org, namespace, kind, visibility, join_policy, active,"
        " created_at, updated_at) VALUES"
        " ('clickhouse', 'code-clickhouse', 'memory', 'public', 'open', 1, now(), now())",
        # alice's request as the join writes one: its time in `pending_since` too.
        "INSERT INTO loom.namespace_grants (org, namespace, subject, role, granted_at,"
        " granted_by, version, status, pending_since) VALUES"
        " ('clickhouse', 'code-clickhouse', 'ann', 'admin', now(), 'ann', 1, 'active', NULL),"
        " ('clickhouse', 'code-clickhouse', 'alice', 'writer', '2026-01-02 03:04:05', 'alice',"
        " 1, 'pending', '2026-01-02 03:04:05')",
    )
    for target in ("server.core.ch", "server.identity.app.namespace_membership"):
        monkeypatch.setattr(f"{target}.get_client", lambda: ch)
    monkeypatch.setattr(ns, "grant_change", lambda *_a: nullcontext())
    monkeypatch.setattr(ns._registry, "resolve_subject", lambda *_a, **_k: "alice")

    async def _no_mail(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(ns, "tell_admins", _no_mail)
    before = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    out = await ns.handle_namespace_join(_join("viewer"))
    assert (out.role, out.status, out.requested_role) == ("viewer", "active", "writer")
    (stored,) = await ch.query_all(
        "SELECT * FROM loom.namespace_grants FINAL WHERE subject = 'alice'"
    )
    granted_at, version = stored.pop("granted_at"), stored.pop("version")
    assert stored == {
        "org": "clickhouse",
        "namespace": "code-clickhouse",
        "subject": "alice",
        "role": "viewer",
        "granted_by": "alice",
        "revoked_at": None,
        "status": "active",
        "pending_role": "writer",
        "pending_since": datetime(2026, 1, 2, 3, 4, 5),
    }
    assert granted_at >= before and version > 1
    (row,), _ = await grants_repo.pending_to_decide(
        "clickhouse",
        ["ann"],
        claim=[],
        ch=ch,  # type: ignore[arg-type]
    )
    assert (row.subject, row.role, row.status, row.pending_role) == (
        "alice",
        "viewer",
        "active",
        "writer",
    )
    assert row.pending_since == datetime(2026, 1, 2, 3, 4, 5)


def _inheriting_account(
    monkeypatch: pytest.MonkeyPatch, creator_role: str, *, own: dict[str, Any] | None = None
) -> list[str]:
    """The join's caller is `sa:bot`, a service account that inherits from `ann`, who holds
    `creator_role` on every namespace; `own` is the account's own row there, if any.
    Returns the namespaces whose creator grant it read."""
    from server.auth import authz, service_accounts
    from server.identity.app import namespace as registry
    from server.identity.domain.grants import GrantState
    from server.identity.store import grants as grants_repo
    from server.operations.base import Role

    read: list[str] = []
    monkeypatch.setattr(registry, "resolve_subject", lambda *_a, **_k: "sa:bot")

    async def _creator(org: str, subject: str, **_: Any) -> service_accounts.SACreator | None:
        return service_accounts.SACreator("ann", inherits=True) if subject == "sa:bot" else None

    async def _grant(org: str, namespace: str, spellings: list[str]) -> Role | None:
        read.append(namespace)
        return Role[creator_role.upper()] if "ann" in spellings else None

    async def _own(org: str, namespace: str, subject: str, **_: Any) -> GrantState | None:
        if own is None or subject != "sa:bot":
            return None
        return GrantState.from_row({**own, "granted_by": "sa:bot"})

    monkeypatch.setattr(service_accounts, "read_sa_creator", _creator)
    monkeypatch.setattr(authz, "read_grant_role", _grant)
    monkeypatch.setattr(grants_repo, "find_any_grant", _own)
    return read


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("policy", "creator_role", "asked"),
    [
        ("open", "admin", "viewer"),  # a grant written now would take the maintainer's role away
        ("open", "viewer", "viewer"),  # and would stop it following the creator's grant
        ("approval", "viewer", "viewer"),  # nor does a request for what it reads already wait
        ("open", "admin", "admin"),
    ],
)
async def test_an_inheriting_account_s_join_at_or_below_its_creator_s_role_changes_nothing(
    monkeypatch: pytest.MonkeyPatch, policy: str, creator_role: str, asked: str
) -> None:
    """A service account that inherits and holds no grant of its own holds its creator's
    role on the namespace, as the gate reads it. A grant the join wrote would replace that
    role, so a join at or below it writes nothing and answers the role held."""
    import server.identity.app.namespace_membership as ns

    ch = wire_join(monkeypatch, directory_row(join_policy=policy))
    _inheriting_account(monkeypatch, creator_role)
    out = await ns.handle_namespace_join(_join(asked))
    assert (out.joined, out.status, out.role) == (False, "active", creator_role)
    assert ch.inserted == []


@pytest.mark.asyncio
async def test_an_inheriting_account_s_request_for_more_waits_beside_the_role_it_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Asking for more than the creator's role files a request, and the answer names the
    role the account holds meanwhile."""
    import server.identity.app.namespace_membership as ns

    ch = wire_join(monkeypatch, directory_row(join_policy="open"))
    ch.admins = ["ann"]
    _inheriting_account(monkeypatch, "viewer")
    out = await ns.handle_namespace_join(_join("admin"))
    assert (out.joined, out.status, out.role, out.requested_role) == (
        True,
        "pending",
        "viewer",
        "admin",
    )
    (row,) = ch.inserted
    assert (row["subject"], row["status"], row["role"]) == ("sa:bot", "pending", "admin")


@pytest.mark.asyncio
async def test_an_inheriting_account_reads_nothing_through_its_creator_on_a_restricted_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Inheritance never reads a restricted namespace, so the join reads no creator grant
    there, and a viewer join waits for an admin."""
    import server.identity.app.namespace_membership as ns

    ch = wire_join(monkeypatch, directory_row(join_policy="approval", classification="restricted"))
    ch.admins = ["ann"]
    read = _inheriting_account(monkeypatch, "admin")
    out = await ns.handle_namespace_join(_join("viewer"))
    assert (out.joined, out.status) == (False, "pending")
    assert read == []


@pytest.mark.asyncio
async def test_an_inheriting_account_s_repeated_request_waits_as_filed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A request of its own for more than its creator's role, asked again, is the one
    that waits, beside the role the account holds meanwhile."""
    import server.identity.app.namespace_membership as ns

    ch = wire_join(monkeypatch, directory_row(join_policy="approval"))
    ch.admins = ["ann"]
    _inheriting_account(monkeypatch, "viewer", own={"role": "admin", "status": "pending"})
    out = await ns.handle_namespace_join(_join("admin"))
    assert (out.joined, out.status, out.role, out.requested_role) == (
        False,
        "pending",
        "viewer",
        "admin",
    )
    assert ch.inserted == []


@pytest.mark.asyncio
async def test_an_inheriting_account_s_request_at_or_below_its_creator_s_role_stays_on_file(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A join at or below the creator's role writes nothing, so a request of its own
    already on file stays, and the answer names it; withdrawing it is the account's call."""
    import server.identity.app.namespace_membership as ns

    ch = wire_join(monkeypatch, directory_row(join_policy="approval"))
    ch.admins = ["ann"]
    _inheriting_account(monkeypatch, "admin", own={"role": "viewer", "status": "pending"})
    out = await ns.handle_namespace_join(_join("viewer"))
    assert (out.joined, out.status, out.role, out.requested_role) == (
        False,
        "active",
        "admin",
        "viewer",
    )
    assert ch.inserted == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("unread", "error"),
    [
        ("registry", "BackendUnavailableError"),
        ("spellings", "ConnectionError"),  # the creator's handle and email are one principal
        ("grants", "ConnectionError"),
    ],
)
async def test_an_inheriting_account_s_join_writes_nothing_when_its_creator_s_role_is_unread(
    monkeypatch: pytest.MonkeyPatch, unread: str, error: str
) -> None:
    """Taken for no role, a failed read would write the account a grant of its own, which
    replaces its creator's: the join fails instead, as on its other reads."""
    import server.auth.aliases as aliases
    import server.identity.app.namespace_membership as ns
    from server.auth import authz, service_accounts

    ch = wire_join(monkeypatch, directory_row(join_policy="open"))
    real_grant_read = authz.read_grant_role
    _inheriting_account(monkeypatch, "admin")

    async def _registry_down(*_: Any, **__: Any) -> None:
        raise service_accounts.RegistryUnreadable("down")

    async def _directory_down(org: str, subject: str, **_: Any) -> tuple[list[str], bool]:
        if subject == "ann":
            raise ConnectionError("ClickHouse unreachable")
        return [subject], False

    class _Down:
        async def query_one(self, *_: Any, **__: Any) -> None:
            raise ConnectionError("ClickHouse unreachable")

    if unread == "registry":
        monkeypatch.setattr(service_accounts, "read_sa_creator", _registry_down)
    elif unread == "spellings":
        monkeypatch.setattr(aliases, "verified_tie", _directory_down)
    else:
        monkeypatch.setattr(authz, "read_grant_role", real_grant_read)
        monkeypatch.setattr("server.core.ch.get_client", lambda: _Down())
    with pytest.raises(Exception) as failed:
        await ns.handle_namespace_join(_join("viewer"))
    assert type(failed.value).__name__ == error
    assert ch.inserted == []


@pytest.mark.asyncio
async def test_a_restricted_namespace_grants_nothing_by_itself(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Whatever its rule says, a viewer join on a restricted namespace waits for an admin,
    for a caller whose earlier request waits too."""
    import server.identity.app.namespace_membership as ns
    from server.identity.domain.grants import GrantState
    from server.identity.store import grants as grants_repo

    ch = wire_join(
        monkeypatch, directory_row(kind="memory", join_policy="open", classification="restricted")
    )
    ch.admins = ["ann"]

    async def _pending_writer(*_: Any, **__: Any) -> GrantState:
        return GrantState.from_row({"role": "writer", "status": "pending", "granted_by": "alice"})

    monkeypatch.setattr(grants_repo, "find_any_grant", _pending_writer)
    out = await ns.handle_namespace_join(_join("viewer"))
    assert (out.joined, out.status, out.requested_role) == (False, "pending", "viewer")
    (row,) = ch.inserted
    assert (row["status"], row["role"]) == ("pending", "viewer")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "held"),
    [
        ("code", None),  # a stranger asking a listed restricted repository
        ("memory", {"role": "viewer", "status": "active"}),  # a member asking for more
        ("memory", {"role": "viewer", "status": "pending"}),  # a request replaced
    ],
)
async def test_a_restricted_namespace_with_no_admin_refuses_a_request_no_one_could_decide(
    monkeypatch: pytest.MonkeyPatch, kind: str, held: dict[str, Any] | None
) -> None:
    """No org authority reaches a restricted namespace, so with no admin of its own, a
    request there could only wait unseen: it is refused, and nothing is written."""
    import server.identity.app.namespace_membership as ns
    from server.core.errors import PreconditionFailedError
    from server.identity.store import grants as grants_repo

    ch = wire_join(
        monkeypatch, directory_row(kind=kind, join_policy="approval", classification="restricted")
    )

    async def _held(*_: Any, **__: Any) -> GrantState | None:
        return None if held is None else GrantState.from_row({**held, "granted_by": "ann"})

    monkeypatch.setattr(grants_repo, "find_any_grant", _held)
    with pytest.raises(PreconditionFailedError) as refused:
        await ns.handle_namespace_join(_join("admin" if kind == "code" else "writer"))
    assert refused.value.extra["reason"] == "no_admin"
    assert ch.inserted == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "filed",
    [
        {"role": "writer", "status": "pending"},  # a join request
        {"role": "viewer", "status": "active", "pending_role": "writer"},  # an elevation
    ],
)
async def test_asking_again_on_a_restricted_namespace_with_no_admin_answers_it_still_waits(
    monkeypatch: pytest.MonkeyPatch, filed: dict[str, Any]
) -> None:
    """The refusal is for a new request: asking again for the role a filed request waits on
    answers that it waits, as anywhere, and writes nothing."""
    import server.identity.app.namespace_membership as ns
    from server.identity.store import grants as grants_repo

    ch = wire_join(
        monkeypatch,
        directory_row(kind="memory", join_policy="approval", classification="restricted"),
    )

    async def _filed(*_: Any, **__: Any) -> GrantState:
        return GrantState.from_row({**filed, "granted_by": "alice"})

    monkeypatch.setattr(grants_repo, "find_any_grant", _filed)
    out = await ns.handle_namespace_join(_join("writer"))
    assert (out.joined, out.status, out.requested_role, out.pending_admins) == (
        False,
        "pending",
        "writer",
        [],
    )
    assert ch.inserted == []


@pytest.mark.asyncio
async def test_a_repository_its_config_restricts_refuses_a_request_with_no_admin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The join reads the gate's two inputs: a repository whose config says restricted
    while its directory row still says standard is refused as a restricted one, since no
    org authority could decide the request either."""
    import server.identity.app.namespace_membership as ns
    from server.core.errors import PreconditionFailedError
    from server.identity.store import grants as grants_repo

    ch = wire_join(
        monkeypatch, directory_row(kind="code", join_policy="approval", classification="standard")
    )

    async def _none(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(grants_repo, "find_any_grant", _none)
    monkeypatch.setattr(ns, "config_classification", lambda *_: "restricted")
    with pytest.raises(PreconditionFailedError) as refused:
        await ns.handle_namespace_join(_join("admin"))
    assert refused.value.extra["reason"] == "no_admin"
    assert ch.inserted == []


@pytest.mark.asyncio
async def test_a_repository_its_config_restricts_answers_a_stranger_as_an_absent_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its directory row standard and its rule open, a repository its config restricts is
    kept from a stranger as a restricted one is: the join answers as for an absent name."""
    import server.identity.app.namespace_membership as ns
    from server.core.errors import NotFoundError

    ch = wire_join(
        monkeypatch, directory_row(kind="code", join_policy="open", classification="standard")
    )
    monkeypatch.setattr(ns, "config_classification", lambda *_: "restricted")
    with pytest.raises(NotFoundError) as hidden:
        await ns.handle_namespace_join(_join("viewer"))
    wire_join(monkeypatch, None)
    with pytest.raises(NotFoundError) as absent:
        await ns.handle_namespace_join(_join("viewer"))
    assert str(hidden.value) == str(absent.value)
    assert ch.inserted == []


@pytest.mark.asyncio
async def test_a_config_restriction_over_a_memory_row_answers_a_stranger_as_an_absent_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A repository's request path is a `code` directory row's: on a memory row the config
    restricts, `approval` takes no stranger's request, as on a restricted memory row."""
    import server.identity.app.namespace_membership as ns
    from server.core.errors import NotFoundError

    ch = wire_join(
        monkeypatch, directory_row(kind="memory", join_policy="approval", classification="standard")
    )
    monkeypatch.setattr(ns, "config_classification", lambda *_: "restricted")
    with pytest.raises(NotFoundError):
        await ns.handle_namespace_join(_join("viewer"))
    assert ch.inserted == []


@pytest.mark.asyncio
async def test_a_repository_its_config_restricts_grants_nothing_by_itself(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its directory row standard and its rule open, a viewer join on a repository its
    config restricts waits for its maintainer, as on a restricted one."""
    import server.identity.app.namespace_membership as ns
    from server.identity.store import grants as grants_repo

    ch = wire_join(
        monkeypatch, directory_row(kind="code", join_policy="open", classification="standard")
    )
    ch.admins = ["ann"]
    monkeypatch.setattr(ns, "config_classification", lambda *_: "restricted")

    async def _pending_maintainer(*_: Any, **__: Any) -> GrantState:
        return GrantState.from_row({"role": "admin", "status": "pending", "granted_by": "alice"})

    monkeypatch.setattr(grants_repo, "find_any_grant", _pending_maintainer)
    out = await ns.handle_namespace_join(_join("viewer"))
    assert (out.joined, out.status, out.requested_role, out.pending_admins) == (
        False,
        "pending",
        "viewer",
        ["ann"],
    )
    (row,) = ch.inserted
    assert (row["status"], row["role"]) == ("pending", "viewer")


@pytest.mark.asyncio
async def test_a_standard_namespace_with_no_admin_files_the_request_for_the_org_admins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no admin to name, the request is still filed: it waits on the org's admins
    (`grants.pending_for_me`), and no one is emailed."""
    import server.identity.app.namespace_membership as ns

    told: list[dict[str, Any]] = []

    async def tell(*_: Any, **kw: Any) -> None:
        told.append(kw)

    ch = wire_join(monkeypatch, directory_row(kind="memory", join_policy="approval"))
    monkeypatch.setattr(ns, "tell_admins", tell)
    out = await ns.handle_namespace_join(_join("writer"))
    assert (out.status, out.requested_role, out.pending_admins) == ("pending", "writer", [])
    assert ch.inserted[0]["status"] == "pending"
    assert [kw["admins"] for kw in told] == [[]]


@pytest.mark.asyncio
async def test_a_member_whose_request_waits_is_told_it_still_waits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Asking for less than a held role changes nothing: the role asked for is in effect,
    and the answer names the request for more, which still waits."""
    import server.identity.app.namespace_membership as ns
    from server.identity.domain.grants import GrantState
    from server.identity.store import grants as grants_repo

    ch = wire_join(monkeypatch, directory_row(kind="memory", join_policy="approval"))
    ch.admins = ["ann"]

    async def _writer_asking_admin(*_: Any, **__: Any) -> GrantState:
        return GrantState.from_row(
            {"role": "writer", "status": "active", "pending_role": "admin", "granted_by": "ann"}
        )

    monkeypatch.setattr(grants_repo, "find_any_grant", _writer_asking_admin)
    out = await ns.handle_namespace_join(_join("viewer"))
    assert (out.joined, out.role, out.status, out.requested_role, out.pending_admins) == (
        False,
        "writer",
        "active",
        "admin",
        ["ann"],
    )
    assert ch.inserted == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("policy", "held", "role", "told"),
    [
        ("approval", None, "writer", True),  # a new request
        ("approval", {"role": "viewer", "status": "active"}, "writer", True),  # asking for more
        ("approval", {"role": "writer", "status": "pending"}, "writer", False),  # the same again
        # A pending request replaced by one for another role, higher or lower.
        ("approval", {"role": "viewer", "status": "pending"}, "writer", True),
        ("approval", {"role": "writer", "status": "pending"}, "viewer", True),
        # A member's same elevation again.
        (
            "approval",
            {"role": "viewer", "status": "active", "pending_role": "writer"},
            "writer",
            False,
        ),
        ("approval", {"role": "writer", "status": "active"}, "viewer", False),  # held already
        ("open", None, "viewer", False),  # an ungated join, granted at once
        # Granted at once beside a waiting request, which the admins were told of.
        ("open", {"role": "writer", "status": "pending"}, "viewer", False),
    ],
)
async def test_a_new_request_tells_the_admins_after_the_claim(
    monkeypatch: pytest.MonkeyPatch,
    policy: str,
    held: dict[str, Any] | None,
    role: str,
    told: bool,
) -> None:
    import contextlib

    import server.identity.app.namespace_membership as ns
    from server.identity.store import grants as grants_repo

    ch = wire_join(monkeypatch, directory_row(kind="memory", join_policy=policy))
    ch.admins = ["ann"]
    claimed: list[bool] = []
    calls: list[tuple[Any, ...]] = []

    @contextlib.asynccontextmanager
    async def claim(*_: Any) -> Any:
        claimed.append(True)
        yield
        claimed.pop()

    async def tell(*a: Any, **kw: Any) -> None:
        calls.append((a, kw, bool(claimed)))

    async def find(*_: Any, **__: Any) -> GrantState | None:
        return None if held is None else GrantState.from_row({**held, "granted_by": "ann"})

    monkeypatch.setattr(ns, "grant_change", claim)
    monkeypatch.setattr(ns, "tell_admins", tell)
    monkeypatch.setattr(grants_repo, "find_any_grant", find)
    await ns.handle_namespace_join(_join(role))
    # Outside the claim, which a slow mail server must not hold.
    who = {"kind": "memory", "requester": "alice", "role": role, "admins": ["ann"]}
    want = [(("clickhouse", "code-clickhouse"), who, False)]
    assert calls == (want if told else [])


# --- registry writers carry the column ----------------------------------------------


def test_registry_row_carries_join_policy_forward() -> None:
    import server.operations  # noqa: F401 — wires the handler modules
    from server.identity.api.models import NamespaceRegisterInput
    from server.identity.app.namespace import registry_row

    now = datetime(2026, 9, 16, 12, 0, 0)
    inp = NamespaceRegisterInput(org="clickhouse", namespace="team-x", owner_email="o@x")
    fresh = registry_row(inp, None, now)
    assert fresh["join_policy"] == "inherit"
    kept = registry_row(inp, {"join_policy": "open", "conversation_logging_enabled": False}, now)
    assert kept["join_policy"] == "open", (
        "a settings write must not reset how a namespace is joined"
    )
    explicit = registry_row(
        NamespaceRegisterInput(
            org="clickhouse", namespace="team-x", owner_email="o@x", join_policy="closed"
        ),
        {"join_policy": "open", "conversation_logging_enabled": False},
        now,
    )
    assert explicit["join_policy"] == "closed"


def test_repo_config_public_flag_parses_and_never_applies_to_restricted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.domain.index.repos import configured_repos
    from server.settings import settings

    monkeypatch.setattr(settings, "code_org", "clickhouse")
    monkeypatch.setattr(settings, "code_namespace", "code-clickhouse")
    monkeypatch.setattr(settings, "code_repo", "ClickHouse/ClickHouse")
    monkeypatch.setattr(settings, "code_git_dir", "var/code_repos/clickhouse.git")
    monkeypatch.setattr(settings, "code_repo_public", False)
    monkeypatch.setattr(
        settings,
        "code_repos_json",
        '[{"namespace": "code-clickhouse", "public": true},'
        ' {"namespace": "code-example-private", "repo": "ClickHouse/example-private",'
        '  "classification": "restricted", "public": true},'
        ' {"namespace": "code-other"}]',
    )
    repos = {r.namespace: r for r in configured_repos()}
    assert repos["code-clickhouse"].public is True
    assert repos["code-example-private"].public is False, "restricted is never public"
    assert repos["code-other"].public is False


@pytest.mark.asyncio
async def test_code_registry_writes_open_for_a_public_repo_and_approval_otherwise() -> None:
    from types import SimpleNamespace

    from server.code.app.index import registry

    class _Client:
        def __init__(self) -> None:
            self.rows: list[dict[str, Any]] = []

        async def query_one(self, *_: Any, **__: Any) -> None:
            return None

        async def insert(self, _table: str, rows: list[dict[str, Any]], **_: Any) -> None:
            self.rows.extend(rows)

    registry.reset_for_tests()
    c = _Client()
    pub = SimpleNamespace(
        org="clickhouse",
        namespace="code-pub",
        repo="o/r",
        git_branch="master",
        classification="standard",
        public=True,
        org_readable=False,
    )
    priv = SimpleNamespace(
        org="clickhouse",
        namespace="code-priv",
        repo="o/p",
        git_branch="master",
        classification="restricted",
        public=True,
        org_readable=False,
        git_dir="",
    )
    assert await registry.ensure_registered(pub, ch=c) is True
    assert await registry.ensure_registered(priv, ch=c) is True
    by = {r["namespace"]: r for r in c.rows}
    # Open means joinable; the row stays private so authz
    # never reads it as org-readable.
    assert by["code-pub"]["join_policy"] == "open" and by["code-pub"]["visibility"] == "private"
    assert (
        by["code-priv"]["join_policy"] == "approval" and by["code-priv"]["visibility"] == "private"
    )
    assert by["code-priv"]["classification"] == "restricted"


def test_the_join_help_row_is_one_whole_sentence() -> None:
    """namespace.join is listed in no toolset by default, so its help row is the first text
    an agent reads of it: one whole sentence, cut nowhere."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_op
    from server.transport.mcp_descriptions import TOOL_DESCRIPTIONS

    purpose = mcp_op._purpose(OPERATIONS_BY_NAME["namespace.join"])
    assert purpose == (
        "Self-join a namespace or ask its admins for a role, viewer unless role names another."
    )
    assert TOOL_DESCRIPTIONS["namespace.join"].startswith(purpose + " ")
