"""A token that carries a role per namespace (`ns_roles`) reaches the ops whose namespaces
only their handler can authorize, and is its own ceiling there: the handler acts for it only
on a namespace its map reaches, at the role the op needs.

- `memory.copy_to`: viewer on the source, writer on the target.
- `memory.cross_promote`: admin on both ends.
- `namespace.register`: admin on a registered namespace, writer (by the gate's check, which
  reads the write claim) to complete one a first write registered, and writer on a new name.
  `namespace.restore` likewise: admin on a registered target, writer on a new one.
- `namespace.join`, `leave`, `cancel_request` and `mark_seen`: a namespace the map names.

The gate has no namespace to check for them, so it admits such a token on its best role in
its own org. A namespace the map does not reach is refused as it is for any caller without
the role there, 403 `AUTH_INSUFFICIENT`, with nothing written, in words that do not tell a
restricted namespace from a standard or a free one, nor a free single sign-on name from a
registered one; a token of another org is refused too. A token with no map but a write
claim (`ns_write`) registers or restores into a new name only inside that claim. Every
call goes through the HTTP route, so the gate is the one the server runs."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from server.auth import authz
from server.auth.jwt import mint_token
from server.core import grant_cache
from server.identity.api.models import NamespaceSnapshotOutput
from server.identity.app import namespace as registry
from server.identity.app import namespace_membership, namespace_snapshot
from server.identity.app.namespace_autoregister import AUTO_REGISTER_TAG
from server.identity.domain.grants import GrantState
from server.identity.store import grants as grants_repo
from server.identity.store import namespaces as namespaces_repo
from server.memory import store as memory_repo
from server.memory.store import MemoryRow
from server.operations.base import Role
from server.settings import settings
from tests.unit.join_fake import JoinCH, directory_row, wire_join

ORG = "o"
SUBJECT = "ada"
# The token the calls carry: writer on `a`, admin on `b` and `c`, nothing elsewhere.
MAP = {"a": "writer", "b": "admin", "c": "admin"}
_MID = "11111111-1111-1111-1111-111111111111"


def _token(
    ns_roles: dict[str, str],
    org: str = ORG,
    *,
    writes: list[str] | None = None,
    creator: str | None = None,
) -> str:
    """A person's token with the role map `ns_roles`, the write claim `writes` (ns_write)
    when given, and delegated by `creator` when given."""
    return mint_token(
        subject=SUBJECT,
        org=org,
        namespaces=list(ns_roles),
        roles=[],
        ns_roles=ns_roles,
        write_namespaces=writes,
        ttl_seconds=300,
        is_service_account=False,
        creator=creator,
    )


@pytest.fixture
def http(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    from server.transport import http as http_mod

    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(http_mod, "_emit_event", lambda *a, **k: None)

    async def _plain(org: str, namespace: str) -> bool:
        return False

    monkeypatch.setattr(authz, "may_be_restricted", _plain)
    app = FastAPI()
    app.include_router(http_mod.build_router())
    return TestClient(app)


def _post(c: TestClient, op: str, body: dict[str, Any], token: str | None = None) -> Any:
    return c.post(
        f"/v1/{op}", json=body, headers={"Authorization": f"Bearer {token or _token(MAP)}"}
    )


def _refused(r: Any) -> bool:
    return bool(r.status_code == 403 and r.json()["detail"]["code"] == "AUTH_INSUFFICIENT")


# ---- memory.copy_to and memory.cross_promote ----


def _memory(namespace: str) -> MemoryRow:
    return MemoryRow(
        memory_id=_MID,
        org=ORG,
        namespace=namespace,
        agent="x",
        user_id="-",
        session_id="-",
        memory_key="k",
        memory_type="semantic",
        value="the fact",
        confidence=1.0,
        version=1,
        pinned=False,
        created_at=datetime(2026, 9, 12, tzinfo=UTC),
        expires_at=None,
    )


@pytest.fixture
def copies(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The memory rows the copies write; every source namespace holds the memory."""
    written: list[dict[str, Any]] = []

    async def _by_key(identity: Any, key: str, **_: Any) -> MemoryRow | None:
        return _memory(identity.namespace) if key == "k" else None

    async def _by_id(memory_id: str, *, namespace: str, **_: Any) -> MemoryRow | None:
        return _memory(namespace) if memory_id == _MID else None

    async def _insert(rows: list[dict[str, Any]], documents: Any = (), **_: Any) -> bool:
        written.extend(rows)
        return True  # published, as on ClickHouse

    async def _none(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(memory_repo, "get_by_key", _by_key)
    monkeypatch.setattr(memory_repo, "get_by_id", _by_id)
    monkeypatch.setattr(memory_repo, "insert_memory_versions", _insert)
    monkeypatch.setattr(memory_repo, "insert_documented_versions", _insert)
    monkeypatch.setattr("server.memory.app.blacklist_guard.enforce_on_insert", _none)
    monkeypatch.setattr("server.observability.audit.emit", _none)
    return written


def _copy(source: str, target: str) -> dict[str, Any]:
    return {"from_org": ORG, "from_namespace": source, "memory_key": "k", "to_namespace": target}


def _promote(source: str, target: str) -> dict[str, Any]:
    return {
        "from_org": ORG,
        "from_namespace": source,
        "from_memory_id": _MID,
        "to_namespace": target,
    }


def test_a_copy_reads_the_source_and_writes_the_target_the_map_reaches(
    http: TestClient, copies: list[dict[str, Any]]
) -> None:
    """Fails when the gate answers the scoped token 400 IDENTITY_INCOMPLETE."""
    r = _post(http, "memory.copy_to", _copy("a", "b"))
    assert r.status_code == 200, r.text
    assert [(row["namespace"], row["cross_promoted_from_namespace"]) for row in copies] == [
        ("b", "a")
    ]


def test_a_copy_from_or_into_a_namespace_the_map_does_not_reach_is_refused(
    http: TestClient, copies: list[dict[str, Any]]
) -> None:
    for body in (_copy("a", "z"), _copy("z", "b")):
        r = _post(http, "memory.copy_to", body)
        assert _refused(r), r.text
    # Writer is the target's role: a read on it is not enough.
    r = _post(http, "memory.copy_to", _copy("a", "b"), _token({"a": "writer", "b": "viewer"}))
    assert _refused(r), r.text
    # A map that writes nowhere is refused at the gate, in words that name the role.
    r = _post(http, "memory.copy_to", _copy("a", "b"), _token({"a": "viewer", "b": "viewer"}))
    assert _refused(r), r.text
    assert r.json()["detail"]["message"] == (
        "scoped token: WRITER required on a namespace of the org; "
        "token's best namespace role is VIEWER"
    )
    assert copies == []


def test_a_cross_promote_takes_admin_on_both_ends(
    http: TestClient, copies: list[dict[str, Any]]
) -> None:
    """Fails when the gate answers the scoped token 400 IDENTITY_INCOMPLETE."""
    r = _post(http, "memory.cross_promote", _promote("b", "c"))
    assert r.status_code == 200, r.text
    assert [(row["namespace"], row["cross_promoted_from_namespace"]) for row in copies] == [
        ("c", "b")
    ]


def test_a_cross_promote_from_a_namespace_the_token_writes_only_is_refused(
    http: TestClient, copies: list[dict[str, Any]]
) -> None:
    for body in (_promote("a", "b"), _promote("b", "a"), _promote("b", "z")):
        r = _post(http, "memory.cross_promote", body)
        assert _refused(r), r.text
    assert copies == []


# ---- namespace.register and namespace.restore ----


@dataclass
class _Directory:
    """The registry rows `namespace.register` and `namespace.restore` read, and what they
    write. A restore's replay probe finds no earlier restore."""

    rows: dict[str, dict[str, Any]]
    written: list[tuple[str, list[dict[str, Any]]]] = field(default_factory=list)

    async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        self.written.append((table, rows))

    async def query_one(self, *_: Any, **__: Any) -> None:
        return None

    def names(self) -> list[tuple[str, str]]:
        return [(table, rows[0]["namespace"]) for table, rows in self.written]


def _registered(namespace: str, **over: Any) -> dict[str, Any]:
    return {
        "org": ORG,
        "namespace": namespace,
        "owner_email": "someone@example.com",
        "kind": "memory",
        "tags": [],
        "conversation_logging_enabled": False,
        "classification": "standard",
        "active": True,
        "created_at": datetime(2026, 9, 1),
        **over,
    }


@pytest.fixture
def directory(monkeypatch: pytest.MonkeyPatch) -> _Directory:
    """`a`, `b`, `other` and the restricted `secret` are registered by someone else; `z`
    was registered by a first write of the token's subject, who holds no grant there and
    whom nobody else joined."""
    world = _Directory(
        {
            "a": _registered("a"),
            "b": _registered("b"),
            "other": _registered("other"),
            "secret": _registered("secret", classification="restricted"),
            "z": _registered("z", owner_email=SUBJECT, tags=[AUTO_REGISTER_TAG]),
        }
    )

    @asynccontextmanager
    async def _held(org: str, namespace: str) -> AsyncIterator[None]:
        yield

    async def _fetch_row(org: str, namespace: str, *, ch: Any) -> dict[str, Any] | None:
        row = world.rows.get(namespace) if org == ORG else None
        return dict(row) if row is not None else None

    class _Names:
        async def in_use(self, org: str, namespace: str, **_: Any) -> bool:
            return org == ORG and namespace in world.rows

    async def _none(*_: Any, **__: Any) -> None:
        return None

    async def _nobody_else(*_: Any, **__: Any) -> bool:
        return False

    async def _alone(org: str, subject: str) -> list[str]:
        return [subject]

    async def _grant_rows(rows: list[dict[str, Any]], **_: Any) -> None:
        world.written.append(("loom.namespace_grants", rows))

    for module in (registry, namespace_snapshot):
        monkeypatch.setattr(module, "get_client", lambda: world)
        monkeypatch.setattr(module, "account_change", _held)
    monkeypatch.setattr(namespaces_repo, "fetch_row", _fetch_row)
    monkeypatch.setattr(grant_cache, "changed", _none)
    monkeypatch.setattr(grants_repo, "held_by_another", _nobody_else)
    monkeypatch.setattr(grants_repo, "insert_rows", _grant_rows)
    monkeypatch.setattr(registry, "subject_aliases", _alone)
    monkeypatch.setattr("server.auth.directory.directory", _Names)
    monkeypatch.setattr("server.observability.audit.emit_strict", _none)
    return world


def _register(namespace: str) -> dict[str, Any]:
    return {"org": ORG, "namespace": namespace, "owner_email": "someone@example.com"}


def test_a_namespace_the_map_administers_and_a_new_name_it_names_are_registered(
    http: TestClient, directory: _Directory
) -> None:
    """Fails when the gate answers the scoped token 400 IDENTITY_INCOMPLETE."""
    r = _post(http, "namespace.register", _register("b"))
    assert r.status_code == 200, r.text
    assert directory.names() == [("loom.namespaces", "b")]
    directory.written.clear()
    r = _post(http, "namespace.register", _register("fresh"), _token({**MAP, "fresh": "writer"}))
    assert r.status_code == 200, r.text
    assert directory.names() == [
        ("loom.namespaces", "fresh"),
        ("loom.namespace_grants", "fresh"),
    ]
    (_, (grant,)) = directory.written[1]
    assert (grant["subject"], grant["role"]) == (SUBJECT, "admin")


def _refusal_words(r: Any, namespace: str) -> tuple[int, str]:
    return r.status_code, r.json()["detail"]["message"].replace(f"{ORG}/{namespace}", "<ns>")


# `a` is registered and the map holds writer there; `other` is registered and `secret`
# registered as restricted, neither named; `fresh` is no name at all.
_UNADMINISTERED = ("a", "other", "secret", "fresh")


def test_an_update_and_a_new_name_outside_the_map_are_refused_alike(
    http: TestClient, directory: _Directory
) -> None:
    """Every name is refused in the same words, so the refusal does not tell which exists,
    nor which is restricted."""
    words = set()
    for namespace in _UNADMINISTERED:
        r = _post(http, "namespace.register", _register(namespace))
        assert _refused(r), r.text
        words.add(_refusal_words(r, namespace))
    assert len(words) == 1, words
    assert directory.written == []


def test_a_new_name_takes_writer_by_the_gate_s_check(
    http: TestClient, directory: _Directory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Not viewer, not writer outside the write claim, and not for a delegated token, whose
    creator holds no grant on a name nobody registered. The creator's account is active and
    holds admin elsewhere in the org, so the gate admits the delegated token and the
    handler's check is the one that refuses it, with the in-use answer."""

    async def _no_grant(*_: Any, **__: Any) -> None:
        return None

    async def _active(*_: Any, **__: Any) -> bool:
        return True

    async def _admin_elsewhere(*_: Any, **__: Any) -> Role:
        return Role.ADMIN

    monkeypatch.setattr(authz, "_creator_grant", _no_grant)
    monkeypatch.setattr("server.auth.delegation.creator_account_active", _active)
    monkeypatch.setattr("server.auth.delegation.creator_best_grant", _admin_elsewhere)
    for token in (
        _token({**MAP, "fresh": "viewer"}),
        _token({**MAP, "fresh": "writer"}, writes=["a"]),
        _token({**MAP, "fresh": "writer"}, creator="boss@example.com"),
    ):
        for op, body in (
            ("namespace.register", _register("fresh")),
            ("namespace.restore", _restore("fresh")),
        ):
            r = _post(http, op, body, token)
            assert _refused(r), r.text
            assert r.json()["detail"]["message"].startswith(_NOT_ADMIN.format(ns="fresh")), r.text
    assert directory.written == []


# `registration.not_admin_error`'s words: the answer to a name in use.
_NOT_ADMIN = f"{SUBJECT!r} is not an admin of {ORG}/{{ns}}; cannot update an existing namespace"


def test_a_free_and_a_registered_single_sign_on_name_are_refused_alike(
    http: TestClient, directory: _Directory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the reservation of single sign-on names is checked before the map: a free
    `u-<local>-<8 hex>` name would answer 400 and a registered one 403, which tells a
    scoped token whether a person's namespace exists."""
    monkeypatch.setattr(settings, "oidc_jit_provision", True)
    registered, free = "u-lee-0123abcd", "u-kim-89abcdef"
    directory.rows[registered] = _registered(registered)
    words = set()
    for namespace in (registered, free):
        for op, body in (
            ("namespace.register", _register(namespace)),
            ("namespace.restore", _restore(namespace)),
        ):
            r = _post(http, op, body)
            assert _refused(r), r.text
            words.add((op, _refusal_words(r, namespace)))
    assert len(words) == 2, words
    assert directory.written == []


def _flat(writes: list[str]) -> str:
    """A token with no role map: writer on `a` and `fresh`, writing only `writes`."""
    return mint_token(
        subject=SUBJECT,
        org=ORG,
        namespaces=["a", "fresh"],
        roles=["writer"],
        write_namespaces=writes,
        ttl_seconds=300,
        is_service_account=False,
    )


def test_a_token_with_a_write_claim_takes_a_new_name_only_inside_it(
    http: TestClient, directory: _Directory
) -> None:
    """Fails when `namespace.register` or `namespace.restore` creates a name outside the
    token's write claim, which `collection.create` refuses."""
    for op, body in (
        ("namespace.register", _register("fresh")),
        ("namespace.restore", _restore("fresh")),
    ):
        r = _post(http, op, body, _flat(["a"]))
        assert _refused(r), r.text
        assert r.json()["detail"]["message"].startswith(_NOT_ADMIN.format(ns="fresh")), r.text
    assert directory.written == []
    r = _post(http, "namespace.register", _register("fresh"), _flat(["a", "fresh"]))
    assert r.status_code == 200, r.text
    assert directory.names() == [
        ("loom.namespaces", "fresh"),
        ("loom.namespace_grants", "fresh"),
    ]


def test_the_owner_completes_a_first_writes_namespace_only_with_a_token_that_writes_it(
    http: TestClient, directory: _Directory
) -> None:
    """The subject's first write registered `z`, which its owner may complete without an
    admin grant. A token acts for that owner there only where the gate admits it at writer:
    not when its map leaves `z` out, holds viewer there, or holds writer while its write
    claim (`ns_write`) leaves `z` out."""
    for token in (
        _token(MAP),
        _token({**MAP, "z": "viewer"}),
        _token({**MAP, "z": "writer"}, writes=["a"]),
    ):
        r = _post(http, "namespace.register", _register("z"), token)
        assert _refused(r), r.text
    assert directory.written == []
    r = _post(http, "namespace.register", _register("z"), _token({**MAP, "z": "writer"}))
    assert r.status_code == 200, r.text
    assert directory.names() == [("loom.namespaces", "z")]


def _restore(target: str) -> dict[str, Any]:
    payload = NamespaceSnapshotOutput(
        snapshot_id="88888888-8888-8888-8888-888888888888",
        org=ORG,
        source_namespace="elsewhere",
        created_at=datetime(2026, 9, 1, tzinfo=UTC),
        memory_count=0,
        type_count=0,
        grant_count=0,
        audit_tail_count=0,
        include_embeddings=False,
        memories=[],
        types=[],
        grants=[],
        audit_tail=[],
    )
    return {"org": ORG, "target_namespace": target, "payload": payload.model_dump(mode="json")}


@pytest.mark.usefixtures("no_blacklisted_values")
def test_a_restore_into_a_new_target_the_map_names_runs(
    http: TestClient, directory: _Directory
) -> None:
    """Fails when the gate answers the scoped token 400 IDENTITY_INCOMPLETE."""
    r = _post(http, "namespace.restore", _restore("fresh"), _token({**MAP, "fresh": "writer"}))
    assert r.status_code == 200, r.text
    assert directory.names() == [
        ("loom.namespaces", "fresh"),
        ("loom.namespace_grants", "fresh"),
    ]


@pytest.mark.usefixtures("no_blacklisted_values")
def test_a_restore_into_a_target_outside_the_map_is_refused(
    http: TestClient, directory: _Directory
) -> None:
    """A new target the map does not name, and a registered one the map does not
    administer, restricted or not, are refused in the same words before anything is
    written."""
    words = set()
    for target in _UNADMINISTERED:
        r = _post(http, "namespace.restore", _restore(target))
        assert _refused(r), r.text
        words.add(_refusal_words(r, target))
    assert len(words) == 1, words
    assert directory.written == []


# ---- namespace.join, leave, cancel_request and mark_seen ----


@pytest.fixture
def members(monkeypatch: pytest.MonkeyPatch) -> JoinCH:
    """Open memory namespaces, and the subject's grant rows as the membership ops write
    and read them back; `inserted` holds every grant row and visit row written."""
    ch = wire_join(monkeypatch, directory_row(kind="memory", visibility="public"))
    held: dict[str, dict[str, Any]] = {}

    async def _insert(row: dict[str, Any], **_: Any) -> None:
        ch.inserted.append(row)
        held[row["namespace"]] = row

    async def _any(org: str, namespace: str, subject: str, **_: Any) -> GrantState | None:
        row = held.get(namespace)
        return None if row is None or row.get("revoked_at") else GrantState.from_row(row)

    async def _active(org: str, namespace: str, subject: str, **_: Any) -> GrantState | None:
        grant = await _any(org, namespace, subject)
        return grant if grant is not None and grant.status != "pending" else None

    async def _visits(table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        ch.inserted.extend(rows)

    async def _untold(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(grants_repo, "insert_row", _insert)
    monkeypatch.setattr(grants_repo, "find_any_grant", _any)
    monkeypatch.setattr(grants_repo, "find_active_grant", _active)
    monkeypatch.setattr(ch, "insert", _visits, raising=False)
    monkeypatch.setattr(namespace_membership, "tell_admins", _untold)
    return ch


def _membership(namespace: str, **kw: Any) -> dict[str, Any]:
    return {"org": ORG, "namespace": namespace, **kw}


def test_a_scoped_token_joins_withdraws_and_leaves_a_namespace_its_map_names(
    http: TestClient, members: JoinCH
) -> None:
    """Fails when the gate answers the scoped token 400 IDENTITY_INCOMPLETE: it could then
    file a request it cannot withdraw, or join a namespace it cannot leave."""
    token = _token({**MAP, "z": "viewer"})
    asked = _post(http, "namespace.join", _membership("z", role="writer"), token)
    assert asked.status_code == 200 and asked.json()["status"] == "pending", asked.text
    withdrawn = _post(http, "namespace.cancel_request", _membership("z"), token)
    assert withdrawn.status_code == 200 and withdrawn.json()["cancelled"], withdrawn.text
    joined = _post(http, "namespace.join", _membership("z", role="viewer"), token)
    assert joined.status_code == 200 and joined.json()["status"] == "active", joined.text
    seen = _post(http, "namespace.mark_seen", _membership("z"), token)
    assert seen.status_code == 200, seen.text
    left = _post(http, "namespace.leave", _membership("z"), token)
    assert left.status_code == 200 and left.json()["left"], left.text
    assert [
        (row["namespace"], row.get("status"), bool(row.get("revoked_at")))
        for row in members.inserted
    ] == [
        ("z", "pending", False),
        ("z", "pending", True),
        ("z", "active", False),
        ("z", None, False),
        ("z", None, True),
    ]


@pytest.mark.parametrize(
    ("op", "body"),
    [
        ("namespace.join", _membership("y", role="viewer")),
        ("namespace.leave", _membership("y")),
        ("namespace.cancel_request", _membership("y")),
        ("namespace.mark_seen", _membership("y")),
    ],
)
def test_a_membership_op_on_a_namespace_the_map_does_not_name_is_refused(
    http: TestClient, members: JoinCH, op: str, body: dict[str, Any]
) -> None:
    r = _post(http, op, body)
    assert _refused(r), r.text
    assert members.inserted == []


def test_a_join_leaves_the_token_its_own_ceiling(
    http: TestClient, members: JoinCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """After a join of `z`, where its map holds viewer, and with its subject holding admin
    there, the token still does not write `z`."""

    async def _admin_everywhere(org: str, namespace: str, subject: str) -> Role:
        return Role.ADMIN

    monkeypatch.setattr(authz, "_lookup_grant", _admin_everywhere)
    token = _token({**MAP, "z": "viewer"})
    joined = _post(http, "namespace.join", _membership("z", role="viewer"), token)
    assert joined.status_code == 200, joined.text
    write = _membership("z", agent="x", memory_key="k", value="v")
    r = _post(http, "memory.set", write, token)
    assert _refused(r), r.text


# ---- every op: the token's own org only ----


@pytest.mark.parametrize(
    ("op", "body"),
    [
        ("memory.copy_to", _copy("a", "b")),
        ("memory.cross_promote", _promote("b", "c")),
        ("namespace.register", _register("b")),
        ("namespace.restore", _restore("b")),
        ("namespace.join", _membership("a", role="viewer")),
        ("namespace.leave", _membership("a")),
        ("namespace.cancel_request", _membership("a")),
        ("namespace.mark_seen", _membership("a")),
    ],
)
def test_a_token_of_another_org_is_refused(
    http: TestClient,
    copies: list[dict[str, Any]],
    directory: _Directory,
    members: JoinCH,
    op: str,
    body: dict[str, Any],
) -> None:
    r = _post(http, op, body, _token(MAP, org="other"))
    assert _refused(r), r.text
    assert copies == [] and directory.written == [] and members.inserted == []
