"""Under Postgres, a search over the caller's namespaces takes the namespaces its grants add
from the cached grant maps the gate decides on, and sends no grant read of its own
(`context.resolve_my_namespaces`). ClickHouse alone keeps its grant read per request.

`grant_cache._read` answers from seeded rows and writes ('map', subject) to one ordered
log, yields to the loop once, then writes ('mapped', subject): the log shows which map
reads ran side by side. The ClickHouse client writes each statement to the same log."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any

import pytest

import server.auth.authz as authz
import server.auth.delegation as delegation
import server.auth.fanout as fanout
import server.auth.service_accounts as service_accounts
import server.code.domain.index.repos as repos
import server.core.grant_cache as grant_cache
import server.core.pg as pg
import server.identity.app.namespace_classification as nc
from server.auth.context import resolve_my_namespaces, set_current_auth
from server.auth.jwt import AuthInfo
from server.core.errors import BackendUnavailableError
from server.core.grant_sql import LIVE_GRANT
from server.core.principals import EVERYONE
from server.operations.base import Role, grant_rank
from server.settings import settings

ORG = "o"

# The grant read ClickHouse alone sends on each request, as context._granted_namespaces
# sends it.
_GRANT_READ = """
        SELECT DISTINCT namespace
        FROM (SELECT * FROM loom.namespace_grants FINAL)
        WHERE org = {org:String} AND lower(subject) IN {subs:Array(String)} AND {live}
        """.replace("{live}", LIVE_GRANT)

pytestmark = pytest.mark.claim_cap


@dataclass
class World:
    # lowered subject -> namespace -> rank (0: a row that is not a live grant)
    rows: dict[str, dict[str, int]] = field(default_factory=dict)
    creators: dict[str, str] = field(default_factory=dict)
    active: bool = True
    fail: bool = False
    log: list[tuple[Any, ...]] = field(default_factory=list)

    def maps(self, subject: str) -> int:
        return self.log.count(("map", subject))

    def grant_statements(self) -> list[tuple[Any, ...]]:
        return [e for e in self.log if e[0] == "sql" and "namespace_grants" in e[1]]

    def first_map(self) -> int:
        return next(i for i, e in enumerate(self.log) if e[0] == "map")

    def at(self, entry: tuple[Any, ...]) -> list[int]:
        """Where `entry` stands in the log, in order."""
        return [i for i, e in enumerate(self.log) if e == entry]


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> Any:
    w = World()

    async def _read(org: str, subject: str) -> grant_cache.GrantMap:
        w.log.append(("map", subject))
        if w.fail:
            raise RuntimeError("ClickHouse is down")
        await asyncio.sleep(0)
        w.log.append(("mapped", subject))
        return grant_cache.GrantMap(ranks=dict(w.rows.get(subject, {})) if org == ORG else {})

    async def _grant_role_for(org: str, namespace: str, subject: str) -> Role | None:
        rank = w.rows.get(subject.lower(), {}).get(namespace, 0)
        return {1: Role.VIEWER, 2: Role.WRITER, 3: Role.ADMIN}.get(rank)

    async def _aliases(org: str, subject: str, **_: Any) -> list[str]:
        w.log.append(("aliases", subject))
        return [subject]

    async def _inheriting(org: str, subject: str, **_: Any) -> str | None:
        w.log.append(("creator", subject))
        return w.creators.get(subject)

    async def _active(org: str, creator: str) -> bool:
        w.log.append(("active", creator))
        return w.active

    async def _restricted(org: str) -> frozenset[str]:
        return frozenset()

    class _Client:
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
            w.log.append(("sql", sql, params))
            if "namespace_grants" not in sql or params is None or org_of(params) != ORG:
                return []
            subs = set(params["subs"])
            return [
                {"namespace": ns}
                for s, ranks in w.rows.items()
                if s in subs
                for ns, rank in ranks.items()
                if rank > 0
            ]

        async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            w.log.append(("sql", sql, params))
            return None

    def org_of(params: dict[str, Any]) -> str:
        return str(params.get("org", ""))

    monkeypatch.setattr(grant_cache, "_read", _read)
    monkeypatch.setattr(authz, "grant_role_for", _grant_role_for)
    monkeypatch.setattr("server.auth.aliases.subject_aliases", _aliases)
    monkeypatch.setattr(service_accounts, "inheriting_creator", _inheriting)
    monkeypatch.setattr(delegation, "creator_account_active", _active)
    monkeypatch.setattr(nc, "restricted_set", _restricted)
    monkeypatch.setattr(repos, "repo_for_namespace", lambda org, ns: None)
    monkeypatch.setattr(repos, "configured_repos", list)
    monkeypatch.setattr("server.core.ch.get_client", lambda: _Client())
    monkeypatch.setattr(pg, "enabled", lambda: False)
    yield w
    set_current_auth(None)


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: True)


@pytest.fixture
def stale(monkeypatch: pytest.MonkeyPatch) -> None:
    """The process polls the watermark but has had no good poll: nothing cached is
    served or kept."""
    monkeypatch.setattr(grant_cache, "_watching", True)
    assert not grant_cache.fresh()


def _flat(
    *names: str, subject: str = "alice", roles: tuple[Role, ...] = (Role.VIEWER,)
) -> AuthInfo:
    return AuthInfo(
        subject=subject,
        org=ORG,
        namespaces=names,
        roles=roles,
        is_service_account=subject.startswith("sa:"),
    )


def _delegated(*names: str, creator: str = "alice") -> AuthInfo:
    return AuthInfo(
        subject="sa:cli",
        org=ORG,
        namespaces=names,
        roles=(Role.VIEWER,),
        is_service_account=True,
        creator=creator,
    )


def _resolve(token: AuthInfo | None, subject: str | None = None) -> list[str]:
    async def _run() -> list[str]:
        set_current_auth(token)
        return await resolve_my_namespaces(ORG, subject)

    return asyncio.run(_run())


def test_a_flat_tokens_grants_come_from_the_map_sharing_reads_beside_everyones(
    world: World, postgres: None
) -> None:
    world.rows["alice"] = {"b": grant_rank("writer"), "c": 1, "d": 0, "e": 0}
    assert _resolve(_flat("*", "a")) == ["a", "b", "c"]
    assert world.maps("alice") == 1
    assert world.grant_statements() == []
    # The cold subject map is read in sharing.readable's batch, beside everyone's, and
    # the gate then finds it stored.
    assert world.log.index(("map", EVERYONE)) < world.log.index(("mapped", "alice"))


def test_a_stale_watermark_reads_a_flat_tokens_map_as_main_does(
    world: World, postgres: None, stale: None
) -> None:
    world.rows["alice"] = {"b": 1}
    assert _resolve(_flat("*")) == ["b"]
    assert world.maps("alice") == 2 and world.maps(EVERYONE) == 1
    assert world.grant_statements() == []
    (first, second), (everyone,) = world.at(("map", "alice")), world.at(("map", EVERYONE))
    done = [*world.at(("mapped", "alice"))[:1], *world.at(("mapped", EVERYONE))]
    # sharing.readable's batch reads the two side by side; the gate reads the subject's
    # map again once the batch has ended.
    assert max(first, everyone) < min(done)
    assert second > max(done)


def test_a_stale_watermark_reads_an_inheriting_creators_map_beside_the_subjects(
    world: World, postgres: None, stale: None
) -> None:
    world.rows["alice"] = {"b": 1}
    world.creators["sa:bot"] = "alice"
    assert _resolve(_flat("*", subject="sa:bot")) == ["b"]
    assert world.maps("alice") == 1 and world.maps("sa:bot") == 2
    assert world.grant_statements() == []
    second, creator = world.at(("map", "sa:bot"))[1], world.at(("map", "alice"))[0]
    done = [world.at(("mapped", "sa:bot"))[1], world.at(("mapped", "alice"))[0]]
    # The gate's second read of the subject's map runs beside the creator's.
    assert max(second, creator) < min(done)


def test_a_stale_watermark_reads_a_delegated_creators_map_once(
    world: World, postgres: None, stale: None
) -> None:
    world.rows["alice"] = {"b": 1, "c": 2}
    assert _resolve(_delegated("*")) == ["b", "c"]
    assert world.maps("alice") == 1
    assert world.grant_statements() == []


def test_auth_off_reads_the_subjects_map_once_inside_the_ttl(
    world: World, postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    class _Directory:
        async def fanout_namespaces(
            self, org: str, namespaces: list[str], kinds: str | None = None
        ) -> list[str]:
            return namespaces

        async def public_namespaces(self, org: str, namespaces: list[str]) -> set[str]:
            return set()

    monkeypatch.setattr(fanout, "directory", _Directory)
    monkeypatch.setattr(fanout, "auth_off_subject", lambda: "alice")
    world.rows["alice"] = {"b": 1}

    async def _twice() -> tuple[list[str], list[str]]:
        reads = []
        for _ in range(2):
            set_current_auth(None)  # clears the request's fan-out memo
            split = await fanout.namespaces_to_search(ORG, "home", "all_mine", kinds="memory")
            reads.append(split.read)
        return reads[0], reads[1]

    assert asyncio.run(_twice()) == (["home", "b"], ["home", "b"])
    assert world.maps("alice") == 1
    assert world.grant_statements() == []


def test_an_inheriting_service_account_lists_its_creators_grants(
    world: World, postgres: None
) -> None:
    world.rows = {"alice": {"b": 1}, "sa:bot": {"c": 1}}
    world.creators["sa:bot"] = "alice"
    assert _resolve(_flat("*", subject="sa:bot")) == ["b", "c"]
    assert world.maps("alice") == world.maps("sa:bot") == 1
    assert world.grant_statements() == []


def test_a_delegated_token_keeps_claim_order_inside_its_creators_map(
    world: World, postgres: None
) -> None:
    world.rows["alice"] = {"b": 1, "c": 1}
    assert _resolve(_delegated("c", "x", "b")) == ["c", "b"]
    assert world.maps("alice") == 1
    assert world.grant_statements() == []
    world.active = False
    grant_cache.clear()
    assert _resolve(_delegated("c", "x", "b")) == []


def test_a_rank_0_row_and_an_empty_namespace_are_left_out(world: World, postgres: None) -> None:
    world.rows["alice"] = {"b": 1, "pending": 0, "": 2}
    assert _resolve(None, "alice") == ["b"]
    assert world.grant_statements() == []


def test_auth_off_falls_back_on_the_entry_and_then_answers_503(
    world: World, postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Every entry is past its TTL at once, and may stand in for a failed read for 600 s.
    monkeypatch.setattr(settings, "grant_cache_ttl_seconds", 0)
    monkeypatch.setattr(settings, "jwt_revocation_max_stale_seconds", 600)
    world.rows["alice"] = {"b": 1}
    assert _resolve(None, "alice") == ["b"]
    world.fail = True
    assert _resolve(None, "alice") == ["b"]
    monkeypatch.setattr(settings, "jwt_revocation_max_stale_seconds", 0)
    with pytest.raises(BackendUnavailableError):
        _resolve(None, "alice")


def test_clickhouse_alone_sends_the_grant_read_before_any_map_read(world: World) -> None:
    world.rows["alice"] = {"b": 1}
    assert _resolve(_flat("*", "a")) == ["a", "b"]
    read = ("sql", _GRANT_READ, {"org": ORG, "subs": ["alice"]})
    assert world.log[:3] == [("aliases", "alice"), ("creator", "alice"), read]
    assert world.first_map() > 2


def test_clickhouse_alone_sends_a_delegated_tokens_grant_read_before_any_map_read(
    world: World,
) -> None:
    world.rows["alice"] = {"b": 1}
    assert _resolve(_delegated("*")) == ["b"]
    read = ("sql", _GRANT_READ, {"org": ORG, "subs": ["alice"]})
    assert world.log[:3] == [("active", "alice"), ("aliases", "alice"), read]
    assert world.first_map() > 2


def test_clickhouse_alone_with_auth_off_reads_no_map(world: World) -> None:
    world.rows["alice"] = {"b": 1}
    assert _resolve(None, "alice") == ["b"]
    read = ("sql", _GRANT_READ, {"org": ORG, "subs": ["alice"]})
    assert world.log == [("aliases", "alice"), ("creator", "alice"), read]
