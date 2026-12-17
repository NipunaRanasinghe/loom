"""Where a call that names no namespace lands for a caller: its home.

The MCP transport fills it into unaddressed calls (`server/transport/mcp_identity.py`)
and the token mint names it for the token it makes (`me_service_accounts.py`), so both ask this
module and cannot disagree. The inputs are the token's claims, the home subject's saved
dashboard pick and live grants (`caller_defaults`), and the namespace kinds. Every
candidate, every claim listed when there is no default, and every claim the assistant
toolset reads from is checked against what the gate admits this token without platform
reach, worked out once per call (`_gate_view`).
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from typing import Any

from server.auth.answer_tokens import is_answer_token
from server.auth.context import delegated_reach, named_claims, readable_named_claims
from server.auth.gateway import is_end_user
from server.auth.personal_namespace import derive_personal_slug
from server.auth.sharing import is_collection
from server.core.errors import (
    BACKEND_NOT_NOW,
    ORG_REFUSED,
    WrongCellError,
)
from server.identity.app import caller_defaults
from server.operations.base import Role

log = logging.getLogger(__name__)

# (namespace, role) -> whether the gate admits this token there at that role.
Admits = Callable[[str, Role], Awaitable[bool]]


def home_namespace(accessible: list[str], subject: str, fallback: str = "") -> str:
    """The namespace an unaddressed call addresses first: the one named after
    the caller (`alice` for subject `alice` or `alice@…`); else `fallback`
    when it is in the list (the caller's saved default); else the first of the
    list. Used both for unaddressed searches and for the default a write lands
    in, so a teammate's namespace that sorts first never outranks the
    caller's own."""
    if not accessible:
        return ""
    login = _login(subject)
    if login:
        for ns in accessible:
            if str(ns).lower() == login:
                return ns
    if fallback and fallback in accessible:
        return fallback
    return accessible[0]


async def search_home(auth: Any, org: str, fanout: list[str], default: str) -> str:
    """Where an unaddressed `all_mine` search is addressed among its fan-out: the caller's
    own namespace, else `default` (the one filled in), else the first (`home_namespace`).
    A platform admin's fan-out also lists names the role alone opens, so for such a token
    a pick other than `default` stands only where the gate lets them read it without
    platform reach, as for the default; else the search stays on `default`."""
    from server.auth.authz import CachedGate

    pick = home_namespace(fanout, str(getattr(auth, "subject", "") or ""), default)
    if pick == default or auth is None or not auth.has_role(Role.PLATFORM_ADMIN):
        return pick
    reads = await CachedGate(auth, org).admits_without_reach(pick, Role.VIEWER)
    return pick if reads else default


def _login(subject: str) -> str:
    return str(subject or "").strip().lower().split("@", 1)[0]


def _owner_first(names: list[str], subject: str) -> list[str]:
    """`names` in order, the one named after `subject` moved to the front."""
    login = _login(subject)
    return sorted(names, key=lambda ns: str(ns).lower() != login) if login else list(names)


def home_subject(auth: Any) -> str:
    """Whose home an unaddressed call follows: a delegated token's signed
    `creator` (the person the gate checks its grants against), else its own
    subject. Bots, operator-minted and self-signup tokens carry no creator."""
    if auth is None:
        return ""
    return str(getattr(auth, "creator", "") or getattr(auth, "subject", "") or "")


def is_memory_home(kinds: dict[str, str], namespace: str) -> bool:
    """Whether an UNADDRESSED call may land in `namespace` — a memory-kind
    namespace only. A tracker/QA, code or any other plane is
    reached by naming it; never as a default. Unknown kind (not in the
    directory) counts as memory, as the directory's own default does."""
    return str(kinds.get(namespace, "memory") or "memory") == "memory"


async def _kinds_or_empty(org: str) -> dict[str, str]:
    try:
        from server.identity.app.namespace_kinds import kind_map

        return dict(await kind_map(org))
    except Exception:  # noqa: BLE001 — fail-open: unknown kinds count as memory
        return {}


async def default_namespace(auth: Any, org: str) -> str:
    """The namespace a call from `auth` that names none lands in
    (`default_and_readable`)."""
    return (await default_and_readable(auth, org))[0]


async def default_and_readable(
    auth: Any, org: str, *, assistant: bool = False
) -> tuple[str, list[str]]:
    """The namespace a call from `auth` that names none lands in, and, when
    there is none, the named claims the gate lets it read without platform reach
    (the names such a call must pick from; [] once a default is found, as nobody
    lists them).

    On the assistant toolset (`assistant`) a call that names none reads the first of
    those claims, else lands in the default: an answer's token names the namespace it
    was minted for, and the assistant writes nothing, so the first namespace the token
    may write is not where it reads.

    Single-user mode lands such a call in LOOM_DEFAULT_NAMESPACE, the one the
    boot-time bootstrap provisions, unless the token claims one: the dashboard's
    namespace pick stays in its browser and steers no agent call. Any other mode
    takes the first memory namespace the gate lets the token WRITE, else the
    first it lets it READ, else "" (its calls must name a namespace), looking
    at a list token's recorded `saves_to` and its list alone; for any other
    token at the namespace a delegated `*` token was made to save to, the home
    subject's saved pick in the namespace picker, then the token's claims, then the home's
    grants, ranked (`_pick_default`). The gate is asked without platform reach
    (`_gate_view`), so a platform admin's calls land where their own claims and grants
    reach, as anyone else's do. No step picks or lists a soft-deleted namespace.

    Fails closed: a read the gate answers with a retry (`BACKEND_NOT_NOW`: a cached
    grant map ClickHouse cannot read, a collection tree the cluster sheds) reaches the
    transport as raised; any other failure is logged and answers no default and nothing
    readable."""
    from server.settings import settings

    home = home_subject(auth) or "you"
    try:
        from server.identity.app import namespace_kinds

        deleted = await namespace_kinds.deleted(org)  # none when the directory is unreadable
        if settings.effective_identity_provider() == "single-user":
            claimed = [ns for ns in await readable_named_claims(auth, org) if ns not in deleted]
            fallback = "" if settings.default_namespace in deleted else settings.default_namespace
            return (claimed[0] if claimed else fallback), claimed
        gate, extra = await _gate_view(auth, org, home)

        async def admits(ns: str, role: Role) -> bool:
            return ns not in deleted and await gate(ns, role)

        named = [] if auth is None else named_claims(auth, org)

        async def readable() -> list[str]:  # asked at most once: first on the assistant
            return [ns for ns in named if await admits(ns, Role.VIEWER)]

        reads = await readable() if assistant else None
        if reads:
            return reads[0], []
        default = await _pick_default(auth, org, home, named, admits, extra)
        if default:
            return default, []
        return "", await readable() if reads is None else reads
    except BACKEND_NOT_NOW:  # a retry, as the gate raises it
        raise
    except (WrongCellError, *ORG_REFUSED):
        # The token's org is placed in another cell, or refused by the org registry: it has
        # no default here, and a call in it is refused before reaching this
        # (`mcp_call._another_cells_org`).
        return "", []
    except Exception:  # a bug, logged: no default, so the call names its namespace
        log.warning("no default namespace for %s in %s", home, org, exc_info=True)
        return "", []


async def _pick_default(
    auth: Any, org: str, home: str, claimed: list[str], admits: Admits, extra: list[str]
) -> str:
    """The first memory namespace `admits` lets the token WRITE, else the
    first it may READ, else "". A token minted with a `saves_to` claim asks
    only that namespace, then its own list in order: its owner's saved pick
    never moves it, and the gate admits it nowhere else. Any other token, in
    order: the namespace a delegated `*` token was made to save to
    (`minted_home`), the home's saved pick in the namespace picker, the token's claims (the
    home's own first), the home's grants ranked by role tier then recency (its
    own first), then `extra`. Every step asks the same `admits`, so no step
    can pick what another would refuse. A collection is shared reading: a
    delegated token never saves there unasked, so it is no WRITER step's pick,
    and at the READ step one counts only while the token may not write it (as
    at mint, `token_saves_to`). A person's own sign-in may work in one."""
    from server.core.ch import get_client

    kinds = await _kinds_or_empty(org)
    delegated = bool(auth and auth.creator)

    def memory(names: list[str]) -> list[str]:
        return [ns for ns in dict.fromkeys(names) if ns and is_memory_home(kinds, ns)]

    def writable_homes(names: list[str]) -> list[str]:
        return [ns for ns in names if not (delegated and is_collection(ns))]

    async def read_home(names: list[str]) -> str:
        for ns in names:
            if not await admits(ns, Role.VIEWER):
                continue
            if delegated and is_collection(ns) and await admits(ns, Role.WRITER):
                continue  # a default there would take its writes
            return ns
        return ""

    recorded = auth.saves_to if auth else ""
    if recorded:
        # A token with the claim lists no `*` (`delegate`, `token_saves_to`).
        own = memory([recorded, *auth.namespaces])
        return await _first_admitted(writable_homes(own), admits, Role.WRITER) or await read_home(
            own
        )
    ch = get_client()
    saved = await caller_defaults.saved_default(org, home, ch=ch)
    early = memory([minted_home(auth), saved, *_owner_first(claimed, home)])
    pick = await _first_admitted(writable_homes(early), admits, Role.WRITER)
    if pick:
        return pick
    rows = await caller_defaults.ranked_grants(org, await _ranked_subjects(auth, org, home), ch=ch)
    late = memory(_owner_first([str(r.get("namespace") or "") for r in rows or []], home) + extra)
    return await _first_admitted(writable_homes(late), admits, Role.WRITER) or await read_home(
        early + late
    )


def minted_home(auth: Any) -> str:
    """Where a delegated `*` token was made to save: the namespace its claim
    names before `*` (as `service_accounts.create` mints a token with a home,
    and `admin/token.mint` when asked for that order). "" for any other token:
    a bare `*` follows its owner's saved pick, and a list token saves where its
    `saves_to` claim says (`_pick_default`). A `*` token that may no longer
    write its home falls back through the saved pick; a list token with the
    claim does not. Rolling upgrades: docs/architecture/rolling-upgrades.md,
    rule 35."""
    if auth is None or not auth.creator:  # auth off, or not a delegated token
        return ""
    return star_home(list(auth.namespaces))


def star_home(namespaces: list[str]) -> str:
    """The namespace a `*` claim names before `*`, "" for none: where such a token
    saves when it may write there, also once a narrower parent turns the `*` into a
    list. A mint refuses a collection there (`token_saves_to.saves_to_target`)."""
    return namespaces[0] if "*" in namespaces and namespaces[0] != "*" else ""


async def _first_admitted(names: list[str], admits: Admits, role: Role) -> str:
    for ns in names:
        if await admits(ns, role):
            return ns
    return ""


async def _ranked_subjects(auth: Any, org: str, home: str) -> list[str]:
    """Whose grants rank the default: the home's spellings, plus the creator
    a service account reads through (`service_accounts.inheriting_creator`)."""
    from server.auth.aliases import subject_aliases
    from server.auth.service_accounts import inheriting_creator

    subjects = await subject_aliases(org, home)
    creator = None if getattr(auth, "creator", "") else await inheriting_creator(org, home)
    if creator:
        subjects += await subject_aliases(org, creator)
    return subjects


async def _gate_view(auth: Any, org: str, home: str) -> tuple[Admits, list[str]]:
    """What the gate admits this token on, worked out once for `default_and_readable`
    (one `authz.CachedGate`, which every step asks), and the namespaces to fall back to: a
    delegated token's readable reach (`delegated_reach`), else its personal
    namespace. Platform reach counts at no step: the gate also admits a platform admin
    to namespaces and collections no claim or grant of theirs reaches, which is no reason
    to land a call that names no namespace there. No token (auth off): the gate admits
    anything."""
    from server.auth.authz import CachedGate

    if auth is None:

        async def _anything(ns: str, role: Role) -> bool:
            return True

        return _anything, [derive_personal_slug(home)]
    gate = CachedGate(auth, org, provisioned=await _provisioned(auth, org))
    if not auth.creator:
        fallback = [gate.provisioned or derive_personal_slug(auth.subject)]
        return gate.admits_without_reach, fallback
    writable, readable = await delegated_reach(auth, org, gate)

    async def _reached(ns: str, role: Role) -> bool:
        return ns in (writable if role.value >= Role.WRITER.value else readable)

    return _reached, readable


async def _provisioned(auth: Any, org: str) -> str:
    """The personal namespace `gates.authorize` gives this person, with an admin grant,
    before the gate runs (`ensure_personal_namespace_cached`): a person of this org
    with no live grant gets the first of its names nobody owns and nothing uses
    (`personal_candidates`; a person who owns one, their grant there revoked, is
    given nothing), and only while this process has not already resolved the person,
    which it does once (`provisioning_pending`); "" otherwise. A delegated token
    counts it only when its creator is that person, whose grants the gate reads. An
    answer token, the single user's included, and an end user (`is_end_user`) count
    nothing: `gates.authorize` provisions nothing for either."""
    if auth.is_service_account or auth.org != org:
        return ""
    if is_answer_token(auth) or is_end_user(auth):
        return ""
    if auth.creator and auth.creator.lower() != auth.subject.lower():
        return ""
    from server.auth.directory import directory
    from server.auth.personal_namespace import (
        namespace_owner,
        personal_candidates,
        provisioning_pending,
    )
    from server.core.ch import get_client
    from server.core.grant_cache import grant_map

    if not provisioning_pending(auth.org, auth.subject):
        return ""
    if any((await grant_map(org, auth.subject)).ranks.values()):
        return ""
    for name in personal_candidates(auth.subject):
        owner = await namespace_owner(get_client(), org, name)
        if owner is None and not await directory().in_use(org, name):
            return name
        if owner == auth.subject:
            return ""  # theirs, with the grant revoked: nothing is given
    return ""


__all__ = [
    "default_and_readable",
    "default_namespace",
    "home_namespace",
    "home_subject",
    "is_memory_home",
    "minted_home",
    "search_home",
    "star_home",
]
