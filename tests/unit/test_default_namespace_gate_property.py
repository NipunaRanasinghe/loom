"""The MCP default and the readable list agree with the gate, over random cases.

For every kind of token (flat human, scoped, flat service account that
inherits, delegated service account with named or `*` claims, delegated
human, end user), random claims (`*` included), write claims, roles up to
platform admin, the token's org (its own, `*`, another), grants for the subject
and the creator (the person's under a spelling in another case), a collection
with one below it and the end user's personal collection, restricted flags, the
restricted kill switch, an unreadable directory, a saved pick, an active or
disabled creator and the owner of the person's personal namespace: the default
an unaddressed call lands in is the first candidate `authz.check_authorized`
lets the token WRITE, else the first it may READ, else "" when it may read none
of them. The candidates, in order: a delegated token's claim named before `*`
(where it was made to save), the saved pick and the claims (the home's own
first), then the home's live grants ranked and the fallback (the personal
namespace, or a delegated token's reach). With no default, the readable list is
exactly the named claims the gate lets it read. Both sides run against the same
fakes.

Platform reach decides no default: a token with no creator gets the default the
same token gets with `platform_admin` lowered to `writer`, and the readable list that
token's gate gives. Three checks lower no role. The gate without platform reach admits
nothing the whole gate refuses. A platform admin's default, and each name it is listed,
is one a claim covers or a grant or share of the person reaches, from the world alone,
and a write default whenever one of the candidates is surely theirs to write. With
`LOOM_CELL` set and the org held nowhere, no default places it unless the token is one
that places its own org. The assistant toolset reads the first claim
`readable_named_claims` gives (with the role lowered), else the default, but for the
personal namespace being given to a delegated token whose creator is its own subject."""

from __future__ import annotations

import asyncio
import dataclasses
import random
from dataclasses import dataclass, field
from typing import Any
from unittest import mock

import pytest

from server.auth import authz
from server.auth.directory import ClassificationUnavailable
from server.auth.gateway import is_end_user
from server.auth.jwt import AuthInfo
from server.auth.personal_namespace import derive_personal_slug, personal_candidates
from server.core.principals import personal_name
from server.identity.app.directory import IdentityDirectory
from server.operations.base import Role

ORG = "o"
# Configured code namespaces: (classification, org_readable).
CODE = {
    "code-open": ("standard", True),
    "code-private": ("standard", False),
    "code-secret": ("restricted", False),
}
PERSON, BOT, OTHER, END_USER = "carol", "sa:bot", "dave", "user:erin"
SLUG = derive_personal_slug(PERSON)
# The name provisioning takes when someone else owns SLUG.
FALLBACK = personal_candidates(PERSON)[1]
# A collection, one below it (its grants inherit down), and the end user's own.
TREE = {"col-team": "", "col-sub": "col-team"}
MINE = personal_name(ORG, END_USER)
NAMESPACES = ("carol", "team", "docs", "secret", "board", "qa-plane", SLUG, *CODE, *TREE, MINE)
CASES = 5000
SEED = 119
KINDS = (
    "flat human",
    "scoped",
    "inheriting sa",
    "delegated named",
    "delegated *",
    "delegated human",
    "end user",
)
_ROLES = (Role.VIEWER, Role.WRITER, Role.ADMIN, Role.ORG_ADMIN, Role.PLATFORM_ADMIN)
_ROLE_NAMES = {1: "viewer", 2: "writer", 3: "admin"}
_ROLE_BY_RANK = {1: Role.VIEWER, 2: Role.WRITER, 3: Role.ADMIN}


@dataclass(frozen=True)
class _CodeEntry:
    namespace: str
    classification: str
    org_readable: bool


@dataclass
class World:
    """One random case: grant ranks per (subject, namespace) (0: no longer
    live), the restricted set, the namespace kinds, the person's saved pick,
    whether the bot inherits, whether the creator's account is active, who
    owns the personal namespace, the kill switch and a directory outage."""

    grants: dict[tuple[str, str], int] = field(default_factory=dict)
    restricted: frozenset[str] = frozenset()
    kinds: dict[str, str] = field(default_factory=dict)
    saved: str = ""
    inherits: bool = False
    active: bool = True
    owner: str = ""
    serve: bool = True
    directory_down: bool = False
    cell: bool = False


WORLD = World()
# The orgs the cell's placement was asked for, this case.
PLACED: list[str] = []
# The subjects of each grant read the search fan-out sent, this case.
GRANT_READS: list[list[str]] = []


def _same(a: str, b: str) -> bool:
    return a.lower() == b.lower()


def _rank(subject: str, namespace: str) -> int | None:
    ranks = [r for (s, ns), r in WORLD.grants.items() if ns == namespace and _same(s, subject)]
    return max(ranks) if ranks else None


def _ranked_rows(subjects: list[str]) -> list[dict[str, str]]:
    """Live grants of `subjects`, by role tier, then name (the fake's recency)."""
    live = {
        (r, ns)
        for (s, ns), r in WORLD.grants.items()
        if r > 0 and any(_same(s, sub) for sub in subjects)
    }
    return [{"namespace": ns, "role": _ROLE_NAMES[r]} for r, ns in sorted(live, reverse=True)]


@pytest.fixture()
def _fakes(monkeypatch: pytest.MonkeyPatch) -> None:
    import server.auth.aliases as aliases
    import server.auth.context as context
    import server.auth.delegation as delegation
    import server.auth.personal_namespace as personal_namespace
    import server.auth.service_accounts as service_accounts
    import server.auth.sharing as sharing
    import server.auth.tenancy as tenancy
    import server.code.domain.index.repos as repos
    import server.core.cell as cell
    import server.core.ch as chmod
    import server.core.grant_cache as grant_cache
    import server.core.pg as pg
    import server.identity.app.caller_defaults as caller_defaults
    import server.identity.app.namespace_classification as nc
    import server.identity.app.namespace_kinds as nk
    from server.settings import settings

    async def _read(org: str, subject: str) -> grant_cache.GrantMap:
        ranks = {ns: r for (s, ns), r in WORLD.grants.items() if _same(s, subject)}
        return grant_cache.GrantMap(ranks=ranks)

    async def _grant_role_for(org: str, namespace: str, subject: str) -> Role | None:
        return _ROLE_BY_RANK.get(_rank(subject, namespace) or 0)

    async def _inheriting(org: str, subject: str, **_: Any) -> str | None:
        return PERSON if subject == BOT and WORLD.inherits else None

    async def _active(org: str, creator: str) -> bool:
        return WORLD.active

    async def _restricted_set(org: str) -> frozenset[str]:
        if WORLD.directory_down:
            raise ClassificationUnavailable("down")
        return WORLD.restricted

    async def _kinds(org: str) -> dict[str, str]:
        return dict(WORLD.kinds)

    async def _aliases(org: str, subject: str, *, ch: Any = None) -> list[str]:
        return [subject]

    async def _saved(org: str, subject: str, *, ch: Any = None) -> str:
        return WORLD.saved if subject in (PERSON, END_USER) else ""

    async def _tree(org: str) -> sharing.Tree:
        return sharing.Tree(parent=dict(TREE))

    async def _not_held(sql: str, org: str) -> None:
        return None

    async def _place(org: str) -> tuple[str, str]:
        PLACED.append(org)
        return "eu-2", "dep-eu-2"  # the router places it in another cell

    async def _ranked(org: str, subs: list[str], *, ch: Any = None) -> list[dict[str, str]]:
        return _ranked_rows(subs)

    async def _owner(ch: Any, org: str, namespace: str) -> str | None:
        return (WORLD.owner or None) if namespace == SLUG else None

    async def _in_use(self: Any, org: str, namespace: str, **_: Any) -> bool:
        return _in_use_by_grant(namespace)

    async def _granted(org: str, subjects: list[str]) -> set[str]:
        GRANT_READS.append(subjects)
        return {str(r["namespace"]) for r in _ranked_rows(subjects)}

    def _code_entry(org: str, namespace: str) -> _CodeEntry | None:
        if org != ORG or namespace not in CODE:
            return None
        return _CodeEntry(namespace, *CODE[namespace])

    monkeypatch.setattr(repos, "config_entry", _code_entry)
    monkeypatch.setattr(sharing, "load_tree", _tree)
    monkeypatch.setattr(tenancy, "_held", set())
    tenancy._elsewhere.clear()
    monkeypatch.setattr(tenancy, "_place_once", _place)
    monkeypatch.setattr(cell, "mode", lambda: "enforced")
    monkeypatch.setattr(cell, "is_first", lambda: False)
    monkeypatch.setattr(pg, "fetchval", _not_held)
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(grant_cache, "_read", _read)
    monkeypatch.setattr(authz, "grant_role_for", _grant_role_for)
    monkeypatch.setattr(service_accounts, "inheriting_creator", _inheriting)
    monkeypatch.setattr(delegation, "creator_account_active", _active)
    monkeypatch.setattr(nc, "restricted_set", _restricted_set)
    monkeypatch.setattr(nk, "kind_map", _kinds)
    monkeypatch.setattr(aliases, "subject_aliases", _aliases)
    monkeypatch.setattr(caller_defaults, "saved_default", _saved)
    monkeypatch.setattr(caller_defaults, "ranked_grants", _ranked)
    monkeypatch.setattr(personal_namespace, "namespace_owner", _owner)
    monkeypatch.setattr(IdentityDirectory, "in_use", _in_use)
    monkeypatch.setattr(context, "_granted_namespaces", _granted)
    monkeypatch.setattr(chmod, "get_client", lambda: None)
    monkeypatch.setattr(settings, "identity_provider", "trust-network")
    monkeypatch.setattr(settings, "restricted_serve", True)


def _random_world(rng: random.Random) -> World:
    # The person's grants are sometimes written under a spelling in another case.
    spelling = rng.choice((PERSON, PERSON, PERSON.capitalize()))
    grants = {}
    for subject in (spelling, BOT, END_USER):
        for ns in NAMESPACES:
            rank = rng.choice((None, None, 0, 1, 2, 3))
            if rank is not None:
                grants[(subject, ns)] = rank
    if rng.random() < 0.3:
        # A person with no live grant is the one given a personal namespace.
        grants = {key: rank for key, rank in grants.items() if key[0] == BOT or not rank}
    owner = rng.choice(("", "", PERSON, OTHER))
    # A namespace nobody owns has no directory row to restrict it.
    restricted = {ns for ns in NAMESPACES if rng.random() < 0.25 and (owner or ns != SLUG)}
    return World(
        grants=grants,
        restricted=frozenset(restricted),
        kinds={
            "qa-plane": "qa",
            **dict.fromkeys(CODE, "code"),
            **({"docs": "qa"} if rng.random() < 0.2 else {}),
        },
        saved=rng.choice(("", *NAMESPACES)),
        inherits=rng.random() < 0.5,
        active=rng.random() < 0.85,
        owner=owner,
        serve=rng.random() < 0.9,
        directory_down=rng.random() < 0.05,
        cell=rng.random() < 0.1,
    )


def _random_token(rng: random.Random, kind: str) -> AuthInfo:
    claims = rng.sample(NAMESPACES, rng.randint(0, 4))
    if kind == "delegated *" or rng.random() < 0.15:
        claims = ["*", *claims[: rng.randint(0, 2)]]
    named = [ns for ns in claims if ns != "*"]
    writes = rng.sample(named, rng.randint(0, len(named))) if rng.random() < 0.3 else []
    token: dict[str, Any] = {
        "org": rng.choice((ORG, ORG, ORG, "*", "other")),
        "namespaces": tuple(claims),
        "roles": tuple(rng.sample(_ROLES, rng.randint(1, 2))),
        "write_namespaces": tuple(writes),
        "subject": BOT,
        "is_service_account": True,
    }
    if kind in ("flat human", "scoped", "delegated human"):
        token.update(subject=PERSON, is_service_account=False)
    if kind == "end user":
        token.update(subject=END_USER, is_service_account=False)
    if kind == "scoped":
        token["roles"] = ()
        token["ns_roles"] = tuple((ns, rng.choice(("viewer", "writer", "admin"))) for ns in named)
    if kind.startswith("delegated"):
        token["creator"] = PERSON
    return AuthInfo(**token)


async def _admits(token: AuthInfo, role: Role, namespace: str) -> bool:
    try:
        await authz.check_authorized(token, role, ORG, namespace)
    except PermissionError:
        return False
    return True


def _provisioned(token: AuthInfo) -> str:
    """What `gates.authorize` gives before the gate: a person of this org with
    no live grant, under any spelling, gets the personal namespace when nobody
    owns or uses it yet, else its fallback name when someone else does
    (`ensure_personal_namespace_cached`); "" otherwise, and always for an end user, whom
    the gate gives no personal namespace (`is_end_user`)."""
    live = any(r > 0 for (s, _ns), r in WORLD.grants.items() if _same(s, token.subject))
    if token.is_service_account or token.org != ORG or live or is_end_user(token):
        return ""
    first, fallback = personal_candidates(token.subject)[:2]
    owner = WORLD.owner if first == SLUG else ""  # the world's owner owns only SLUG
    if not owner:  # unowned, but a live grant there puts it in use: the fallback
        return fallback if _in_use_by_grant(first) else first
    return fallback if owner == OTHER and token.subject == PERSON else ""


def _in_use_by_grant(namespace: str) -> bool:
    """A live grant on a name with no row puts it in use (`IdentityDirectory.in_use`)."""
    return any(r > 0 for (_s, ns), r in WORLD.grants.items() if ns == namespace)


def _provision(token: AuthInfo) -> None:
    name = _provisioned(token)
    if name:
        WORLD.grants[(token.subject, name)] = 3
        WORLD.owner = WORLD.owner or PERSON


def _owner_first(names: list[str], subject: str) -> list[str]:
    login = subject.lower().split("@", 1)[0]
    return sorted(names, key=lambda ns: ns.lower() != login)


def _claims(token: AuthInfo) -> list[str]:
    """The namespaces of ORG the token's claim names: a claim names its own org's (every
    org's for an org-wide token), so a token of another org names none of ORG's."""
    if token.org not in ("*", ORG):
        return []
    return list(dict.fromkeys(ns for ns in token.namespaces if ns != "*"))


def _candidates(token: AuthInfo) -> tuple[list[str], list[str]]:
    """The names a default may come from, in order, as two passes: (the
    minted home, the saved pick and the claims, the ranked grants and the fallback)."""
    from server.identity.app.caller_home import is_memory_home

    home = token.creator or token.subject
    named = _claims(token)
    subjects = [home]
    if not token.creator and token.subject == BOT and WORLD.inherits:
        subjects.append(PERSON)
    ranked = [str(r["namespace"]) for r in _ranked_rows(subjects)]
    if token.creator:
        reach = sorted(ns for ns in NAMESPACES if (_rank(PERSON, ns) or 0) > 0)
        fallback = named + (reach if "*" in token.namespaces else [])
    else:
        fallback = [_provisioned(token) or derive_personal_slug(token.subject)]
    saved = WORLD.saved if home in (PERSON, END_USER) else ""
    star_home = "*" in token.namespaces and token.namespaces[0] != "*"
    # The home a delegated `*` token was minted with is read off its claim as sent.
    minted = token.namespaces[0] if token.creator and star_home else ""
    early = [minted, saved, *_owner_first(named, home)]
    late = _owner_first(ranked, home) + fallback
    # A delegated token lands only within its reach as the call starts (`delegated_reach`):
    # its claims, and under `*` its creator's live grants.
    within = set(fallback) if token.creator else None

    def _memory(names: list[str]) -> list[str]:
        return [
            ns
            for ns in dict.fromkeys(names)
            if ns and is_memory_home(WORLD.kinds, ns) and (within is None or ns in within)
        ]

    return _memory(early), _memory(late)


async def _first(token: AuthInfo, names: list[str], role: Role) -> str:
    for ns in names:
        # A collection is shared reading: a delegated token never saves there unasked,
        # and reads from one only while it may not write it.
        shared = bool(token.creator) and ns.startswith("col-")
        if shared and role is Role.WRITER:
            continue
        if await _admits(token, role, ns):
            if shared and await _admits(token, Role.WRITER, ns):
                continue
            return ns
    return ""


async def _expected_default(token: AuthInfo, early: list[str], late: list[str]) -> str:
    return (
        await _first(token, early, Role.WRITER)
        or await _first(token, late, Role.WRITER)
        or await _first(token, list(dict.fromkeys(early + late)), Role.VIEWER)
    )


def _without_platform_admin(token: AuthInfo) -> AuthInfo:
    if not token.has_role(Role.PLATFORM_ADMIN):
        return token
    roles = (Role.WRITER if r is Role.PLATFORM_ADMIN else r for r in token.roles)
    return dataclasses.replace(token, roles=tuple(dict.fromkeys(roles)))


def _lineage(namespace: str) -> list[str]:
    out = [namespace]
    while TREE.get(out[-1]):
        out.append(TREE[out[-1]])
    return out


def _own_rank(token: AuthInfo, namespace: str) -> int:
    """The best rank the person's own grants give on `namespace`, from the world: on
    a collection, the subject's share there or above, or admin on the end user's own;
    elsewhere the subject's live grant, else an inheriting service account's creator's,
    or admin on the personal namespace being given to them."""
    if namespace == MINE:
        return 3 if token.subject == END_USER else 0
    if namespace in TREE:
        return max(_rank(token.subject, ns) or 0 for ns in _lineage(namespace))
    rank = _rank(token.subject, namespace) or 0
    if not rank and token.subject == BOT and WORLD.inherits:
        rank = _rank(PERSON, namespace) or 0
    return 3 if namespace == _provisioned(token) else rank


def _claim_covers(token: AuthInfo, namespace: str, rank: int) -> bool:
    """Whether the token's own claim reaches `namespace` at `rank` (2: a write, within
    its write set), capped at its subject's grant row where the claim names it. A claim
    reaches no collection."""
    if namespace.startswith("col-") or token.org not in ("*", ORG):
        return False
    covers = token.can_write(ORG, namespace) if rank >= 2 else token.can_access(ORG, namespace)
    cap = _rank(token.subject, namespace) if namespace in token.namespaces else None
    return covers and (cap is None or cap >= rank)


def _may_own(token: AuthInfo, namespace: str, rank: int) -> bool:
    """Whether the person's own claims and grants may reach `namespace` at `rank`,
    restrictions aside, so never less than the gate admits without platform reach."""
    if _own_rank(token, namespace) >= rank or _claim_covers(token, namespace, rank):
        return True
    return rank == 1 and namespace in CODE and CODE[namespace][1]  # org-readable code


def _surely_writes(token: AuthInfo, namespace: str) -> bool:
    """Whether the person's own grants or claims surely let the token write `namespace`:
    a namespace no restriction or outage touches, in the token's org."""
    if WORLD.directory_down or namespace in WORLD.restricted or token.org not in ("*", ORG):
        return False
    if namespace.startswith("col-"):
        if token.write_namespaces and not token.can_write(ORG, namespace):
            return False  # a share is capped at viewer outside the write set
        return _own_rank(token, namespace) >= 2
    return _own_rank(token, namespace) >= 2 or _claim_covers(token, namespace, 2)


async def _reach_violation(
    token: AuthInfo, default: str, readable: list[str], candidates: list[str]
) -> str:
    """For a platform admin's token with no creator, what of its default and readable
    list the person's own claims and grants do not reach."""
    if default and not _may_own(token, default, 1):
        return f"default {default!r} is no claim's or grant of the person's"
    if any(_surely_writes(token, ns) for ns in candidates) and not _may_own(token, default, 2):
        return f"default {default!r} is not one of theirs to write, and one of {candidates} is"
    stray = [ns for ns in readable if not _may_own(token, ns, 1)]
    return f"readable {stray} is no claim's or grant of the person's" if stray else ""


async def _widening_violation(token: AuthInfo) -> str:
    """A name and role the gate admits without platform reach but refuses with it."""
    from server.core.errors import BackendUnavailableError

    gate = authz.CachedGate(token, ORG, provisioned=_provisioned(token))
    for ns in NAMESPACES:
        for role in (Role.VIEWER, Role.WRITER, Role.ADMIN):
            if not await gate.admits_without_platform_reach(ns, role):
                continue
            try:
                whole = await gate.admits(ns, role)
            except BackendUnavailableError:
                continue  # the registry platform reach reads cannot answer: nothing to compare
            if not whole:
                return f"{ns} at {role.name} is admitted without platform reach only"
    return ""


async def _cell_violation(token: AuthInfo) -> str:
    """With the org held by no cell, what a call that names no namespace answers or
    places that it must not: no default, nothing listed, and a placement only for a
    token that places its own org (`tenancy.scoped_to`)."""
    from server.auth import tenancy
    from server.identity.app.caller_home import default_and_readable

    answer = await default_and_readable(token, ORG)
    places = tenancy.scoped_to(token, ORG)
    if PLACED and not places:
        return f"placed {PLACED} for a token that places no org"
    return "" if answer == ("", []) else f"answered {answer} for an org held nowhere"


async def _resolve_violation(token: AuthInfo) -> str:
    """What `resolve_my_namespaces` (the search fan-out) lists that the gate refuses, or,
    for a flat token, leaves out of its claims and live grants. A ClickHouse-only deployment
    reads the grants on each request and the Postgres mode takes them from the grant maps:
    both list the same, and the Postgres mode sends no grant read."""
    from server.auth import context
    from server.core import pg

    lists = []
    for postgres in (False, True):
        GRANT_READS.clear()
        context.set_current_auth(token)
        try:
            with mock.patch.object(pg, "enabled", return_value=postgres):
                lists.append(await context.resolve_my_namespaces(ORG))
        finally:
            context.set_current_auth(None)
        if postgres and GRANT_READS:
            return f"the Postgres mode read grants of {GRANT_READS}"
    listed, mapped = lists
    if mapped != listed:
        return f"resolve lists {mapped} under Postgres, {listed} under ClickHouse-only"
    refused = [ns for ns in listed if not await _admits(token, Role.VIEWER, ns)]
    if refused:
        return f"resolve lists {refused}, which the gate refuses"
    if token.creator or token.ns_roles:
        return ""
    subjects = [token.subject, *([PERSON] if token.subject == BOT and WORLD.inherits else [])]
    reach = [*_claims(token), *(str(r["namespace"]) for r in _ranked_rows(subjects))]
    # The search fan-out lists a personal collection for its owner alone; the gate also
    # admits a platform admin to one by name (`sharing.check`).
    reach = [ns for ns in reach if ns != MINE or token.subject == END_USER]
    missed = [
        ns
        for ns in dict.fromkeys(reach)
        if ns != "*" and ns not in listed and await _admits(token, Role.VIEWER, ns)
    ]
    return f"resolve leaves out {missed}, which the gate admits" if missed else ""


async def _assistant_violation(token: AuthInfo, own: AuthInfo, default: str) -> str:
    """Whether the assistant toolset reads the first claim the whole gate lets the token
    read (`readable_named_claims`), for a platform admin with the role lowered, else the
    default. One more claim may come first: the personal namespace `gates.authorize`
    gives before the gate runs, to a delegated token whose creator is its own subject
    (the gate reads the creator's grants, and the default counts the one being given)."""
    from server.auth.context import readable_named_claims
    from server.identity.app.caller_home import default_and_readable

    namespace, listed = await default_and_readable(token, ORG, assistant=True)
    whole = await readable_named_claims(own, ORG)
    provisioned = _provisioned(token)
    own_creator = bool(token.creator) and token.creator.lower() == token.subject.lower()
    gain = provisioned if provisioned and own_creator and provisioned not in whole else ""
    firsts = [ns for ns in _claims(token) if ns in whole]
    first = firsts[0] if firsts else default
    allowed = {first}
    if gain in _claims(token) and (not firsts or _before(token, gain, firsts[0])):
        allowed.add(gain)
    if listed or namespace not in allowed:
        return f"assistant reads {namespace!r} and lists {listed}, the gate's first {first!r}"
    return ""


def _before(token: AuthInfo, a: str, b: str) -> bool:
    claims = _claims(token)
    return claims.index(a) < claims.index(b)


async def _violation(token: AuthInfo) -> str:
    """What the case gets wrong, "" when the default and the lists follow the gate."""
    from server.identity.app.caller_home import default_and_readable

    if WORLD.cell:
        return await _cell_violation(token)
    problem = await _resolve_violation(token)
    if problem:
        return problem
    platform_admin = not token.creator and token.has_role(Role.PLATFORM_ADMIN)
    if platform_admin and (problem := await _widening_violation(token)):
        return problem
    early, late = _candidates(token)
    default, readable = await default_and_readable(token, ORG)
    own = token if token.creator else _without_platform_admin(token)
    if own is not token:
        lowered = await default_and_readable(own, ORG)
        if (default, readable) != lowered:
            return f"{(default, readable)}, with platform_admin lowered to writer {lowered}"
    if problem := await _assistant_violation(token, own, default):
        return problem
    _provision(token)
    if platform_admin and (
        problem := await _reach_violation(token, default, readable, early + late)
    ):
        return problem
    expected = await _expected_default(own, early, late)
    if default != expected:
        return f"default {default!r}, the gate's first is {expected!r} of {early} + {late}"
    if default:
        return ""
    admitted = [ns for ns in _claims(token) if await _admits(own, Role.VIEWER, ns)]
    if readable != admitted:
        return f"readable {readable} != admitted {admitted}"
    return ""


async def _run_cases() -> list[str]:
    import server.auth.tenancy as tenancy
    import server.core.grant_cache as grant_cache
    from server.settings import settings

    global WORLD
    rng = random.Random(SEED)
    failures = []
    for i in range(CASES):
        WORLD = _random_world(rng)
        settings.restricted_serve = WORLD.serve
        settings.cell = "eu-1" if WORLD.cell else ""
        tenancy._held.clear()
        tenancy._elsewhere.clear()
        PLACED.clear()
        token = _random_token(rng, KINDS[i % len(KINDS)])
        grant_cache.clear()
        problem = await _violation(token)
        if problem:
            failures.append(f"case {i} {KINDS[i % len(KINDS)]}: {problem}; {token} {WORLD}")
    return failures


def test_the_default_and_the_readable_list_follow_the_gate(_fakes: None) -> None:
    failures = asyncio.run(_run_cases())
    assert not failures, f"{len(failures)} of {CASES}:\n" + "\n".join(failures[:5])


def test_the_property_fails_a_default_that_is_always_empty(
    _fakes: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    import server.identity.app.caller_home as caller_home

    async def _nothing(*args: Any, **kwargs: Any) -> str:
        return ""

    monkeypatch.setattr(caller_home, "_pick_default", _nothing)
    assert len(asyncio.run(_run_cases())) > CASES // 4


def _case(world: World, token: AuthInfo) -> tuple[str, list[str]]:
    import server.core.grant_cache as grant_cache
    from server.identity.app.caller_home import default_and_readable

    global WORLD
    WORLD = world
    grant_cache.clear()
    return asyncio.run(default_and_readable(token, ORG))


def _delegated(*namespaces: str) -> AuthInfo:
    return AuthInfo(
        subject=BOT,
        org=ORG,
        namespaces=namespaces,
        roles=(Role.WRITER,),
        is_service_account=True,
        creator=PERSON,
    )


def _person(*namespaces: str) -> AuthInfo:
    return AuthInfo(
        subject=PERSON,
        org=ORG,
        namespaces=namespaces,
        roles=(Role.WRITER,),
        is_service_account=False,
    )


def test_a_wildcard_token_leaves_a_saved_restricted_pick_once_its_own_grant_is_revoked(
    _fakes: None,
) -> None:
    # carol writes `secret` and saved it; the token's own direct grant there is revoked.
    world = World(
        grants={(PERSON, "secret"): 2, (PERSON, "team"): 2, (BOT, "secret"): 0},
        restricted=frozenset({"secret"}),
        saved="secret",
    )
    assert _case(world, _delegated("*", "secret")) == ("team", [])


def test_a_delegated_token_reads_an_org_readable_code_namespace_without_a_creator_grant(
    _fakes: None,
) -> None:
    world = World(grants={(PERSON, "team"): 2}, kinds=dict.fromkeys(CODE, "code"))
    token = _delegated("code-open", "code-private", "team")
    assert _case(world, token) == ("team", [])
    assert _case(world, _delegated("code-open", "code-private")) == ("", ["code-open"])
    assert asyncio.run(_admits(token, Role.VIEWER, "code-open"))


def test_a_grant_under_another_case_counts(_fakes: None) -> None:
    assert _case(World(grants={("Carol", "team"): 2}), _person()) == ("team", [])


def test_a_revoked_personal_namespace_is_not_the_default(_fakes: None) -> None:
    # carol's only row is her own revoked grant there: provisioning adds nothing.
    world = World(grants={(PERSON, SLUG): 0}, owner=PERSON)
    assert _case(world, _person()) == ("", [])
    # A row nobody's namespace backs: provisioning creates it, with a new grant.
    assert _case(World(grants={(PERSON, SLUG): 0}), _person()) == (SLUG, [])


def test_a_personal_namespace_someone_else_owns_gives_way_to_the_fallback_name(
    _fakes: None,
) -> None:
    assert _case(World(owner=OTHER), _person()) == (FALLBACK, [])
    assert _case(World(), _person()) == (SLUG, [])
