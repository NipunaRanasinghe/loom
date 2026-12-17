"""MCP transport — caller identity / provenance resolution.

Leaf module: client-name slugification, the agent kept for a caller's session (the
token's org, subject and pinned end user and the session id together,
`mcp_runs.CallerSession`), the org
the defaults fill into a call (`filled_org`, which the fill writes) and the org a call acts
in (`acting_org`, read by the pre-dispatch screen and the cell pre-check), and the caller's
default workspace (its namespace from `server.identity.app.caller_home`, which the token
mint also asks for its `saves_to`).
No imports back into ``server.transport.mcp``; constants come from ``mcp_config``.
"""

from __future__ import annotations

import math
import operator
import uuid
from contextvars import ContextVar
from typing import Any

from server.auth import tenancy
from server.auth.authz import acts_in_other_orgs
from server.auth.context import caller_org
from server.code.app.common import plane_org_for
from server.core.listed_names import shown_name
from server.core.naming import present, slugify
from server.core.ttl_cache import TtlCache
from server.identity.app.caller_home import default_and_readable, home_subject
from server.operations.base import Operation, Role
from server.transport import access_refusal as ar
from server.transport import gates
from server.transport._common import row_takes
from server.transport.assistant_call import assistant_call
from server.transport.mcp_config import _DEFAULT_MCP_AGENT
from server.transport.mcp_runs import CallerSession

# A caller's session -> agent, kept while the session is in use. A session the cap or its
# caller's share drops writes as the agent its id names, or the default agent, until it
# initializes again.
_MCP_AGENT_BY_SESSION: TtlCache[CallerSession, str] = TtlCache(
    math.inf, name="transport.mcp_agents", maxsize=4096
)
# A caller keeps the agents of one part in this many of the cache's cap, a sixty-fourth,
# and at least one: past that share, its handshakes drop its own least recently used
# sessions.
# not a setting: the cache's cap is the knob, and the share is read from it at each handshake
_CALLERS_AT_FULL_SHARE = 64
# The caller of a key: every field but the session id.
_caller_of = operator.attrgetter(*(f for f in CallerSession._fields if f != "session_id"))


# A client whose MCP `clientInfo.name` differs from the agent id its own hooks
# write under: Codex's MCP client says `codex-mcp-client`, its
# plugin hooks say `codex`. One agent per client keeps a key the model saved
# over MCP and the facts its hooks captured under the same identity.
_CLIENT_AGENT_ALIASES = {"codex-mcp-client": "codex"}


def _client_name_to_agent(client_name: str | None) -> str:
    """Slugify an MCP `clientInfo.name` into a Loom agent id; fall back to
    ``_DEFAULT_MCP_AGENT`` when absent or empty."""
    if not client_name:
        return _DEFAULT_MCP_AGENT
    slug = slugify(client_name, max_len=64) or _DEFAULT_MCP_AGENT
    return _CLIENT_AGENT_ALIASES.get(slug, slug)


def _remember_client_for_session(session: CallerSession, client_name: str | None) -> None:
    """Keep the slugified agent for the caller's session an `initialize` handshake
    names: the caller and its `Mcp-Session-Id` header together. A caller at its share of
    the cache (`_CALLERS_AT_FULL_SHARE`) gives up its own least recently used sessions
    first; a session already kept is kept again, with the cache not listed and none
    dropped."""
    if not session.session_id or not client_name:
        return
    agent = _client_name_to_agent(client_name)
    if agent == _DEFAULT_MCP_AGENT:
        return
    # The membership test reads the session as used, which the put below does anyway.
    if session not in _MCP_AGENT_BY_SESSION:
        share = max(1, _MCP_AGENT_BY_SESSION.maxsize // _CALLERS_AT_FULL_SHARE)
        caller = _caller_of(session)
        own = _MCP_AGENT_BY_SESSION.keys_where(lambda kept: _caller_of(kept) == caller)
        for kept in own[: max(0, len(own) - (share - 1))]:
            _MCP_AGENT_BY_SESSION.evict(kept)  # counted, as a drop for the cap is
    _MCP_AGENT_BY_SESSION.put(session, agent)


def new_session_id(client_name: str | None) -> str:
    """A server-assigned `Mcp-Session-Id` that carries its client's agent
    slug: ``<32 hex>.<slug>``. The session→agent cache is per process and
    the server runs several uvicorn workers, so a `tools/call` that lands on a
    worker which did not serve `initialize` would miss it and write as the
    default agent — one session's calls split between two agent ids, and a key
    read by exact identity (history, related) missing its own writes. The id is
    visible ASCII (the spec's constraint) and names provenance only, never
    authority."""
    sid = uuid.uuid4().hex
    agent = _client_name_to_agent(client_name)
    return sid if agent == _DEFAULT_MCP_AGENT else f"{sid}.{agent}"


def _agent_from_session_id(session_id: str) -> str | None:
    """The slug `new_session_id` embedded, or None for any other shape."""
    head, sep, slug = session_id.partition(".")
    if not sep or len(head) != 32 or not slug:
        return None
    if any(c not in "0123456789abcdef" for c in head):
        return None
    return slug if slugify(slug, max_len=64) == slug else None


def session_id_of(header: str | None) -> str | None:
    """The session an `Mcp-Session-Id` header names: the header when it is 1 to
    `ROW_NAME_CHARS` visible ASCII characters (0x21 to 0x7E, the protocol's rule), which a
    run row takes whole as its `session_id` (`row_takes`). None for any other value, which
    is read as no header: a cut id would name another session."""
    if not header or not row_takes("session_id", header):
        return None
    visible = header.isascii() and header.isprintable() and " " not in header
    return header if visible else None


def client_name_of(payload: Any) -> str | None:
    """The client a request's `params.clientInfo.name` names: the name when it is a string
    that can be listed (`shown_name`) and is not blank. None for any other value, which is
    read as no name."""
    params = payload.get("params") if isinstance(payload, dict) else None
    info = params.get("clientInfo") if isinstance(params, dict) else None
    # Bounded first, so a blank test or a slug never walks a name past the bound.
    name = shown_name(info.get("name")) if isinstance(info, dict) else None
    return name if name is not None and name.strip() else None


def _resolve_client_name(payload: Any, session: CallerSession) -> str | None:
    """Resolve the MCP client name for a request. Priority: inline
    `params.clientInfo.name` (`client_name_of`), else the value kept for the caller's
    session at handshake time, else the slug the server-assigned id carries (any
    worker can read it). None when none is available."""
    name = client_name_of(payload)
    if name is not None:
        return name
    if session.session_id:
        return _MCP_AGENT_BY_SESSION.get(session) or _agent_from_session_id(session.session_id)
    return None


# An unaddressed call whose default is NOT the caller's own home namespace
# says where it landed, so a model does not read a team plane's rows as
# "yours". The common case (home, or an explicit namespace) adds nothing.
_DEFAULT_NOTE: ContextVar[str] = ContextVar("loom_default_namespace_note", default="")


def fills_caller_org(op: Operation, auth: Any) -> bool:
    """Whether a call of `op` naming no org has one filled in (`filled_org`): every op that
    takes an org but code.* and a tracker op whose org is optional, which act in their
    plane's org, as over HTTP. A tracker op is filled where its org is required (MCP hides
    `org`, so the call cannot name one) and on a token's call where no tracker or code org
    is set (`plane_org_for`), as an org-wide token has no org of its own for the gate."""
    org = op.input_model.model_fields.get("org")
    if org is None or op.name.startswith("code."):
        return False
    if not ar.is_plane_op(op.name):
        return True
    return org.is_required() or (auth is not None and not plane_org_for(op.name))


def filled_org(op: Operation, auth: Any) -> str | None:
    """The org the defaults fill into a call of `op` naming none, where `fills_caller_org`:
    the caller's, or with no token the plane's where one is set (tracker sources live in the
    tracker org). None leaves the org to the op gate, or, where it is required, to
    validation, as over HTTP."""
    if not fills_caller_org(op, auth):
        return None
    return (auth is None and plane_org_for(op.name)) or caller_org(auth) or None


def acting_org(op: Operation, arguments: dict[str, Any], auth: Any) -> str | None:
    """The org a call acts in: the one it names, else the one the defaults fill in
    (`filled_org`), else the op gate's (a plane's own org, the token's own)."""
    named_org = present(arguments.get("org"))
    return named_org or filled_org(op, auth) or gates.resolve_org(op, None, auth)


def note_default_namespace(filled: bool, namespace: str, auth: Any) -> None:
    """`auth`'s home is its creator's for a delegated token (`home_subject`);
    an agent's, direct or delegated, is its own namespace (`agents.home_of`)."""
    from server.auth.agents import home_of

    subject = home_subject(auth).strip()
    home = home_of(subject) or subject.lower().split("@", 1)[0]
    away = bool(filled and namespace and namespace.lower() != home)
    _DEFAULT_NOTE.set(namespace if away else "")


def default_namespace_note() -> dict[str, str]:
    ns = _DEFAULT_NOTE.get()
    return {"namespace_defaulted": ns} if ns else {}


async def _caller_defaults(
    auth: Any,
    client_name: str | None = None,
    *,
    assistant: bool | None = None,
) -> dict[str, Any] | None:
    """Resolve the caller's default (org, namespace, agent), plus `readable`
    (the namespaces the token can name) when it has no default namespace.

    Used both to embed defaults in tool descriptions and to fill missing
    args on incoming tool calls. The namespace is `caller_home.default_namespace`,
    the one the token mint answers as `saves_to`. ``client_name`` (the MCP `clientInfo.name`)
    becomes the agent default when present. None when no caller can be
    identified — falls back to handler-level validation errors.

    On the assistant toolset (`assistant`, the call's own connection when None) the
    namespace is the first the token names and may read, from the same view of the gate
    as the default (`default_and_readable`), whose handler answers an org another cell
    holds with no default.
    """
    org = caller_org(auth)
    if org is None:
        return None
    # A platform admin or org-wide token places no org: where the cell does not hold its
    # own org, the cell check refuses it there (WRONG_CELL, or a 503), so it has no default
    # here and the gate authorizes the org each call acts in. A cell that records new orgs
    # (`tenancy.records_new_orgs`) records the org instead, at its defaults read as at its
    # first call; one that cannot read the org's row answers 503.
    here = (
        auth is None
        or tenancy.scoped_to(auth, org)
        or await tenancy.records_new_orgs()
        or await tenancy.is_held(org, unread_raises=True)
    )
    on_assistant = assistant_call() if assistant is None else assistant
    namespace, readable = (
        await default_and_readable(auth, org, assistant=on_assistant) if here else ("", [])
    )
    defaults: dict[str, Any] = {
        "org": org,
        "namespace": namespace,
        "agent": _client_name_to_agent(client_name),
    }
    if auth is not None and acts_in_other_orgs(auth):  # where no default fills it
        defaults["crosses_orgs"] = True
    if not namespace:
        # What a token with no default names on its calls, and searches.
        defaults["readable"] = readable
        if here and not readable and auth is not None and auth.has_role(Role.PLATFORM_ADMIN):
            # Its own claims and grants open none here, and the gate admits it by name.
            defaults["names_any"] = True
    return defaults


def other_orgs_note(defaults: dict[str, Any]) -> str:
    """The default namespace's limit, for a caller that may act in other orgs."""
    if not defaults.get("crosses_orgs"):
        return ""
    return f" A call naming an org other than `{defaults['org']}` gets no default namespace."


def no_default_namespace_line(defaults: dict[str, Any]) -> str:
    """What a token with no default namespace names on its calls. A platform admin whose
    own reach opens none in its org names a namespace there (`names_any`); another token
    that may act in other orgs and reads nothing in its own (not held here, say) names the
    org too."""
    readable = defaults.get("readable") or []
    if not readable and defaults.get("names_any"):
        return "This token has no default namespace: name a namespace on each call."
    if not readable and defaults.get("crosses_orgs"):
        return (
            "This token has no default namespace and can read no namespace of its own org "
            f"`{defaults['org']}` here: name the org and the namespace on each call."
        )
    if not readable:
        return "This token has no default namespace and can read no namespace."
    names = ", ".join(f"`{ns}`" for ns in readable)
    # An unaddressed search is addressed to the first one (`mcp_call._address_first_claim`);
    # its fan-out never sweeps another tracker or code namespace.
    others = " (name another on the call to search it)" if len(readable) > 1 else ""
    return (
        f"This token has no default namespace: name one of {names} on each memory "
        f"or tracker call; `loom_search` searches `{readable[0]}`{others}."
    )


async def _caller_default_context(auth: Any, defaults: dict[str, Any] | None = None) -> str:
    """The "Default Loom workspace: ..." block, delivered once via the
    `initialize` result's `instructions` field. Surfaces `namespace` and
    `agent`; `org` is filled from the token, so only a caller that may act in
    other orgs is told its own (`other_orgs_note`). ``defaults`` are
    resolved here when not passed.
    """
    defaults = defaults or await _caller_defaults(auth)
    if not defaults:
        return ""
    if not defaults["namespace"]:
        return (
            f"\n\n**Default Loom workspace:** none. {no_default_namespace_line(defaults)} "
            f"agent=`{defaults['agent']}` is filled in when omitted."
        )
    return (
        f"\n\n**Default Loom workspace:** "
        f"namespace=`{defaults['namespace']}`, agent=`{defaults['agent']}`. "
        f"The server fills these in automatically when you omit them, except a "
        f"tracker tool's `namespace`, which you name — call a tool with ONLY the "
        f"action-specific args (e.g. query, memory_key, value) and the defaults "
        f"will be applied. Don't ask the user which memory namespace; the server "
        f"knows.{other_orgs_note(defaults)}"
    )
