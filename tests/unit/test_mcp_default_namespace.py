"""The default a call with no namespace lands in is a memory-kind namespace
the token can write, the owner's own first — not
the newest viewer grant on a code index."""

from __future__ import annotations

import asyncio
import inspect
from typing import Any

import pytest

from server.auth.jwt import AuthInfo
from server.core.errors import BackendUnavailableError
from server.core.errors import ValidationError as LoomValidationError
from server.identity.app import caller_home as home
from server.operations.base import Role

CLAIMED = [
    "alice",
    "code-example-private-26-3",
    "code-example-private-26-6",
    "code-example-private-26-5",
    "code-example-private",
    "code-loom",
    "tracker-example-private",
]
KINDS = {
    "alice": "memory",
    "core-tracker": "memory",
    "code-example-private": "code",
    "code-loom": "code",
    "code-example-private-26-3": "code",
    "code-example-private-26-5": "code",
    "code-example-private-26-6": "code",
    "tracker-example-private": "qa",
}


@pytest.fixture()
def _inputs(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The home's saved pick and ranked grants (empty unless a test sets
    them), the kinds above, one spelling per subject."""
    import server.auth.aliases as aliases
    import server.core.ch as chmod
    import server.identity.app.caller_defaults as caller_defaults
    import server.identity.app.namespace_classification as nc
    import server.identity.app.namespace_kinds as nk
    from server.settings import settings

    state: dict[str, Any] = {"saved": "", "rows": [], "kinds": dict(KINDS)}

    async def _saved(org: str, subject: str, *, ch: Any = None) -> str:
        return str(state["saved"])

    async def _ranked(org: str, subs: list[str], *, ch: Any = None) -> list[dict[str, str]]:
        return [{"namespace": ns, "role": "writer"} for ns in state["rows"]]

    async def _kinds(org: str) -> dict[str, str]:
        return dict(state["kinds"])

    async def _aliases(org: str, subject: str, *, ch: Any = None) -> list[str]:
        return [subject]

    async def _none_restricted(org: str) -> frozenset[str]:
        return frozenset()

    monkeypatch.setattr(caller_defaults, "saved_default", _saved)
    monkeypatch.setattr(caller_defaults, "ranked_grants", _ranked)
    monkeypatch.setattr(nk, "kind_map", _kinds)
    monkeypatch.setattr(aliases, "subject_aliases", _aliases)
    monkeypatch.setattr(nc, "restricted_set", _none_restricted)
    monkeypatch.setattr(chmod, "get_client", lambda: None)
    monkeypatch.setattr(settings, "identity_provider", "trust-network")
    return state


def _pick(claimed: list[str], writable: set[str], who: str = "alice", readable: Any = None) -> str:
    """`_pick_default` for a token the gate lets write `writable` and read
    `readable` (everything when not given)."""

    async def _admits(ns: str, role: Role) -> bool:
        if role is Role.WRITER:
            return ns in writable
        return readable is None or ns in readable

    return asyncio.run(home._pick_default(None, "o", who, claimed, _admits, []))


def test_the_owners_writable_memory_namespace_wins_over_index_claims(_inputs) -> None:
    everything = set(CLAIMED) | {"core-tracker", "team-x"}
    assert _pick(CLAIMED, everything) == "alice"
    # The claim order does not matter: a code namespace first still loses.
    assert _pick(list(reversed(CLAIMED)), everything) == "alice"
    assert _pick(["core-tracker", "alice"], everything) == "alice"
    # No namespace named after the owner: the saved pick, then the first memory-kind one.
    _inputs["kinds"].update({"team-x": "memory"})
    assert _pick(["core-tracker", "team-x"], everything, "someone") == "core-tracker"
    _inputs["saved"] = "team-x"
    assert _pick(["core-tracker", "team-x"], everything, "someone") == "team-x"


def test_viewer_only_memory_claims_still_pick_a_memory_namespace_and_indexes_never_win(
    _inputs,
) -> None:
    assert _pick(["core-tracker", "alice"], {"alice"}, "nobody") == "alice", "the writable one"
    assert _pick(["core-tracker"], set(), "nobody") == "core-tracker", "nothing writable: read"
    assert _pick(["code-loom", "tracker-example-private"], set(CLAIMED)) == "", "only indexes"
    assert _pick([], set()) == ""
    # An unknown kind (legacy namespace without a row) counts as memory.
    assert _pick(["legacy-ns"], {"legacy-ns"}, "x") == "legacy-ns"


def test_a_writable_grant_beats_a_claim_the_token_only_reads(_inputs) -> None:
    # Writable anywhere comes before readable anywhere, across every step.
    _inputs["rows"] = ["team-x"]
    assert _pick(["core-tracker"], {"team-x"}, "nobody") == "team-x"


def test_a_claim_capped_below_writer_is_not_the_write_home(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core import grant_cache

    async def _viewer_on_alice(org: str, subject: str) -> grant_cache.GrantMap:
        return grant_cache.GrantMap(ranks={"alice": 1})

    monkeypatch.setattr(grant_cache, "_read", _viewer_on_alice)
    token = AuthInfo(
        subject="alice",
        org="o",
        namespaces=("alice", "core-tracker"),
        roles=(Role.WRITER,),
        is_service_account=False,
    )
    assert asyncio.run(home.default_namespace(token, "o")) == "core-tracker"


def test_the_home_is_the_signed_creator_and_a_failure_names_no_default(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _token(subject: str, creator: str = "") -> AuthInfo:
        return AuthInfo(
            subject=subject,
            org="o",
            namespaces=("alice",),
            roles=(Role.WRITER,),
            is_service_account=subject.startswith("sa:"),
            creator=creator,
        )

    # A delegated token: its signed creator is the home.
    assert home.home_subject(_token("sa:claude-desktop-3b9fb8", "alice")) == "alice"
    # No creator (a bot, an operator-minted or self-signup token): its own subject.
    assert home.home_subject(_token("sa:bot")) == "sa:bot"

    reached: list[str] = []

    async def _boom(*_a: Any, **_k: Any) -> Any:
        reached.append("boom")
        raise RuntimeError("down")

    async def _none(*_a: Any, **_k: Any) -> str:
        return ""

    # Provisioning is not what fails here: each case reaches the gate's view.
    monkeypatch.setattr(home, "_provisioned", _none)
    # The gate's answer cannot be worked out: no default and nothing readable.
    monkeypatch.setattr(home, "_gate_view", _boom)
    assert asyncio.run(home.default_and_readable(_token("alice"), "o")) == ("", [])

    async def _down(*_a: Any, **_k: Any) -> Any:
        reached.append("down")
        raise BackendUnavailableError("grants could not be read", operation="grant_map")

    # ClickHouse is down: the call is answered 503, to retry.
    monkeypatch.setattr(home, "_gate_view", _down)
    with pytest.raises(BackendUnavailableError):
        asyncio.run(home.default_and_readable(_token("alice"), "o"))
    assert reached == ["boom", "down"]


def test_a_soft_deleted_namespace_is_never_the_default_nor_read_unasked(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The token names `alice` and may write it, but `namespace.delete` soft-deleted it:
    a call that names no namespace lands in `team-x`, and the assistant reads there."""
    import server.identity.app.namespace_kinds as nk

    async def _anything(ns: str, role: Role) -> bool:
        return True

    async def _view(auth: Any, org: str, who: str) -> tuple[Any, list[str]]:
        return _anything, []

    async def _deleted(org: str) -> frozenset[str]:
        return frozenset({"alice"})

    monkeypatch.setattr(home, "_gate_view", _view)
    monkeypatch.setattr(nk, "deleted", _deleted)
    token = AuthInfo(
        subject="alice",
        org="o",
        namespaces=("alice", "team-x"),
        roles=(Role.WRITER,),
        is_service_account=False,
    )
    assert asyncio.run(home.default_and_readable(token, "o")) == ("team-x", [])
    assert asyncio.run(home.default_and_readable(token, "o", assistant=True)) == ("team-x", [])

    # Single-user mode lands where the token's claims say, the deleted one passed over too.
    from server.settings import settings

    async def _claims(auth: Any, org: str) -> list[str]:
        return ["alice", "team-x"]

    monkeypatch.setattr(settings, "identity_provider", "single-user")
    monkeypatch.setattr(home, "readable_named_claims", _claims)
    assert asyncio.run(home.default_and_readable(token, "o")) == ("team-x", ["team-x"])

    # ... and a soft-deleted LOOM_DEFAULT_NAMESPACE is no fallback: the call names one.
    async def _gone(org: str) -> frozenset[str]:
        return frozenset({"alice", "team-x", settings.default_namespace})

    monkeypatch.setattr(nk, "deleted", _gone)
    assert asyncio.run(home.default_and_readable(token, "o")) == ("", [])


def test_the_resolver_asks_the_claims_before_it_ranks_grants() -> None:
    src = inspect.getsource(home._pick_default)
    assert src.index("_owner_first(claimed") < src.index("ranked_grants(")


def _list_token(saves_to: str, namespaces: tuple[str, ...]) -> AuthInfo:
    return AuthInfo(
        subject="sa:ci-ab12cd",
        org="o",
        namespaces=namespaces,
        roles=(),
        ns_roles=tuple((ns, "writer") for ns in namespaces),
        is_service_account=True,
        creator="someone",
        saves_to=saves_to,
    )


def _pick_for(token: AuthInfo, writable: set[str], readable: set[str]) -> str:
    async def _admits(ns: str, role: Role) -> bool:
        return ns in (writable if role is Role.WRITER else readable)

    return asyncio.run(home._pick_default(token, "o", "someone", [], _admits, []))


def test_a_recorded_saves_to_wins_over_the_owners_saved_pick(_inputs) -> None:
    _inputs["kinds"].update({"team-x": "memory", "team-y": "memory"})
    _inputs["saved"] = "team-x"
    token = _list_token("team-y", ("team-x", "team-y"))
    both = {"team-x", "team-y"}
    assert _pick_for(token, both, both) == "team-y"
    # A token minted before the claim (or by build N-1) follows the saved pick.
    assert _pick_for(_list_token("", ("team-x", "team-y")), both, both) == "team-x"


def test_a_downgraded_target_falls_to_its_list_never_to_the_saved_pick(_inputs) -> None:
    _inputs["kinds"].update({"team-x": "memory", "team-y": "memory", "team-z": "memory"})
    _inputs["saved"] = "team-z"  # writable, and not the token's
    _inputs["rows"] = ["team-z"]
    token = _list_token("team-y", ("team-x", "team-y"))
    # team-y lowered to viewer, team-x still written: the list's next writable entry.
    assert _pick_for(token, {"team-x", "team-z"}, {"team-x", "team-y", "team-z"}) == "team-x"
    # Nothing in the token writes any more: the target at viewer, in the list's order.
    assert _pick_for(token, {"team-z"}, {"team-x", "team-y", "team-z"}) == "team-y"
    # Revoked outright: the rest of its list, then nothing.
    assert _pick_for(token, {"team-z"}, {"team-x", "team-z"}) == "team-x"
    assert _pick_for(token, {"team-z"}, {"team-z"}) == ""


def test_a_downgraded_target_never_falls_into_a_collection(_inputs) -> None:
    from server.core.principals import COLLECTION_PREFIX

    col = f"{COLLECTION_PREFIX}team"
    _inputs["kinds"].update({"team-y": "memory", col: "memory"})
    token = _list_token("team-y", ("team-y", col))
    # team-y lowered to viewer while the collection is still written: the target at viewer.
    assert _pick_for(token, {col}, {"team-y", col}) == "team-y"


def test_a_collection_is_no_delegated_tokens_home_at_any_step(_inputs) -> None:
    """A `*` token whose claim names a collection before `*` (as build N-1 mints one) never
    saves there unasked, whatever the gate admits; a person's own sign-in still may."""
    from server.core.principals import COLLECTION_PREFIX

    col = f"{COLLECTION_PREFIX}team"
    _inputs["kinds"].update({"team-x": "memory", col: "memory"})
    token = AuthInfo(
        subject="sa:ci-ab12cd",
        org="o",
        namespaces=(col, "*"),
        roles=("writer",),
        is_service_account=True,
        creator="someone",
    )
    both = {"team-x", col}
    # No saved pick and the collection writable: not the collection.
    assert asyncio.run(home._pick_default(token, "o", "someone", [col], _admits_in(both), [])) == ""
    _inputs["saved"] = "team-x"
    assert _pick_for(token, both, both) == "team-x"
    _inputs["saved"] = ""
    person = AuthInfo(
        subject="alice", org="o", namespaces=(col,), roles=("writer",), is_service_account=False
    )
    assert asyncio.run(home._pick_default(person, "o", "alice", [col], _admits_in(both), [])) == col


def test_a_read_only_collection_is_still_a_tokens_default_to_read(_inputs) -> None:
    """Reading a shared handbook by default is fine; only a default it could write is not."""
    from server.core.principals import COLLECTION_PREFIX

    col = f"{COLLECTION_PREFIX}handbook"
    _inputs["kinds"].update({col: "memory"})
    token = _list_token("", (col,))

    def pick(writable: set[str]) -> str:
        async def _admits(ns: str, role: Role) -> bool:
            return ns == col and (role is not Role.WRITER or ns in writable)

        return asyncio.run(home._pick_default(token, "o", "someone", [col], _admits, []))

    assert pick(set()) == col
    assert pick({col}) == ""
    # A list token whose recorded target was revoked reads the collection it may only read.
    _inputs["kinds"].update({"team-y": "memory"})
    listed = _list_token("team-y", ("team-y", col))
    assert _pick_for(listed, set(), {col}) == col


def _admits_in(names: set[str]):
    async def _admits(ns: str, role: Role) -> bool:
        return ns in names

    return _admits


def _platform_admin() -> AuthInfo:
    from tests.unit.principals import principal

    return principal(Role.PLATFORM_ADMIN, org="o", namespaces=("alice",), service_account=False)


def _org_wide_writer() -> AuthInfo:
    from tests.unit.principals import principal

    return principal(Role.WRITER, org="*", namespaces=("*",), service_account=False)


def _bind(
    monkeypatch: pytest.MonkeyPatch,
    op_name: str,
    arguments: dict[str, Any],
    auth: AuthInfo,
    scope: tuple[str, str] | None = None,
) -> dict[str, Any]:
    """`arguments` as the MCP transport fills them for `auth`, whose default is
    `o/alice` (`o` is the sign-up org), on a connection whose code scope is `scope`."""
    import server.transport.mcp_call as mcp_call
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.settings import settings

    async def _defaults(auth: Any, client_name: Any = None) -> dict[str, Any]:
        return {"org": "o", "namespace": "alice", "agent": "a"}

    monkeypatch.setattr(settings, "self_signup_org", "o")
    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr(mcp_call, "current_code_scope", lambda: scope)
    op = OPERATIONS_BY_NAME[op_name]
    asyncio.run(mcp_call._bind_caller_identity(op, arguments, auth, None))
    return arguments


@pytest.mark.parametrize("namespace", [None, "-"])
def test_a_call_with_no_token_takes_the_installs_namespace_whatever_org_it_names(
    monkeypatch: pytest.MonkeyPatch, namespace: str | None
) -> None:
    """A single-user server with no token has no platform authority to reach another
    org's namesake, and HTTP fills the install's namespace whatever org the call
    names (`gates.with_single_user_identity`): MCP does the same."""
    args: dict[str, Any] = {"org": "acme", "memory_key": "k", "value": "v"}
    if namespace is not None:
        args["namespace"] = namespace
    bound = _bind(monkeypatch, "memory.set", args, None)  # type: ignore[arg-type]
    assert bound["namespace"] == "alice"


@pytest.mark.parametrize("who", ["platform_admin", "org_wide_writer"])
@pytest.mark.parametrize(("org", "namespace"), [(None, "alice"), ("o", "alice"), ("acme", None)])
def test_the_default_namespace_is_filled_only_in_the_callers_org(
    monkeypatch: pytest.MonkeyPatch, who: str, org: str | None, namespace: str | None
) -> None:
    """The default is a namespace of the caller's org: another org's namesake is not it."""
    auth = _platform_admin() if who == "platform_admin" else _org_wide_writer()
    args: dict[str, Any] = {"agent": "a", "memory_key": "k"}
    if org:
        args["org"] = org
    _bind(monkeypatch, "memory.get", args, auth)
    assert (args["org"], args.get("namespace")) == (org or "o", namespace)


@pytest.mark.parametrize(
    ("org", "code_org", "scope", "lessons"),
    [
        (None, "o", None, ["alice"]),  # the code plane is the caller's org
        (None, "acme", None, None),  # the code plane is another org's
        (None, "o", ("acme", "code-x"), None),  # the connection's code scope is another org's
        ("acme", "o", None, None),  # the call names another org
    ],
)
def test_a_code_reads_lessons_come_from_the_home_only_in_the_callers_org(
    monkeypatch: pytest.MonkeyPatch,
    org: str | None,
    code_org: str,
    scope: tuple[str, str] | None,
    lessons: list[str] | None,
) -> None:
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.settings import settings

    assert "lesson_namespaces" in OPERATIONS_BY_NAME["code.search"].input_model.model_fields
    monkeypatch.setattr(settings, "code_org", code_org)
    args: dict[str, Any] = {"query": "q"}
    if org:
        args["org"] = org
    _bind(monkeypatch, "code.search", args, _platform_admin(), scope)
    assert args.get("lesson_namespaces") == lessons


@pytest.mark.parametrize("namespace", [None, "", "-", "  "])
def test_a_call_naming_another_org_and_no_namespace_fails_validation_naming_it(
    monkeypatch: pytest.MonkeyPatch, namespace: str | None
) -> None:
    """A blank or "-" namespace names none, as the gates read it: the call fails
    validation, never runs on that literal namespace of the other org."""
    import dataclasses

    import server.transport.mcp_call as mcp_call
    from server.settings import settings
    from tests.unit.ch_fake import RecordingCH

    ran: list[Any] = []

    async def _handler(inp: Any) -> Any:
        ran.append(inp)
        raise RuntimeError("not reached")

    async def _defaults(auth: Any, client_name: Any = None) -> dict[str, Any]:
        return {"org": "o", "namespace": "alice", "agent": "a"}

    tool = "loom_memory_get"
    monkeypatch.setitem(
        mcp_call.TOOLS_BY_NAME,
        tool,
        dataclasses.replace(mcp_call.TOOLS_BY_NAME[tool], handler=_handler),
    )
    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    RecordingCH(strict=False).install(monkeypatch)
    args = {"org": "acme", "agent": "a", "memory_key": "k"}
    if namespace is not None:
        args["namespace"] = namespace
    answer = asyncio.run(
        mcp_call._call_tool(1, {"name": tool, "arguments": args}, auth=_platform_admin())
    )
    result = answer["result"]
    assert result["isError"] and not ran
    body = result["structuredContent"]
    assert body["code"] == "VALIDATION_FAILED"
    assert [list(e["loc"]) for e in body["errors"]] == [["namespace"]]


# What each tracker op's stand-in handler answers.
_TRACKER_OUTPUTS: dict[str, dict[str, Any]] = {
    "tracker.item": {"items": [], "unknown": []},
    "tracker.source.list": {},
    "tracker.contract": {"database": "d"},
}


def _tracker_call(
    monkeypatch: pytest.MonkeyPatch,
    arguments: dict[str, Any],
    op_name: str = "tracker.item",
    tracker_org: str = "acme",
    auth: AuthInfo | None = None,
    signup_org: str = "o",
) -> tuple[dict[str, Any], list[tuple[str, str]]]:
    """A call of the tracker op `op_name` over MCP from `auth` (default `_platform_admin`),
    whose default is `<signup_org>/alice`, on a deployment whose tracker org is
    `tracker_org`, whose sign-up org is `signup_org` and that sets no code org: its result,
    and the (org, namespace) its handler ran in ("" for an op that takes no namespace)."""
    import dataclasses

    import server.transport.mcp_call as mcp_call
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.settings import settings
    from tests.unit.ch_fake import RecordingCH

    op = OPERATIONS_BY_NAME[op_name]
    ran: list[tuple[str, str]] = []

    async def _handler(inp: Any) -> Any:
        ran.append((inp.org, getattr(inp, "namespace", "")))
        return op.output_model(**_TRACKER_OUTPUTS[op_name])

    async def _defaults(auth: Any, client_name: Any = None) -> dict[str, Any]:
        return {"org": signup_org, "namespace": "alice", "agent": "a"}

    monkeypatch.setitem(
        mcp_call.TOOLS_BY_NAME, op.mcp_tool_name, dataclasses.replace(op, handler=_handler)
    )
    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr(settings, "tracker_org", tracker_org)
    monkeypatch.setattr(settings, "code_org", "")
    monkeypatch.setattr(settings, "self_signup_org", signup_org)
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    RecordingCH(strict=False).install(monkeypatch)
    params = {"name": op.mcp_tool_name, "arguments": arguments}
    answer = asyncio.run(mcp_call._call_tool(1, params, auth=auth or _platform_admin()))
    return answer["result"], ran


def test_a_tracker_call_naming_no_org_runs_in_the_tracker_org(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """As over HTTP (`gates.org_for_op`): no default fills in the caller's org."""
    result, ran = _tracker_call(monkeypatch, {"namespace": "tracker-acme", "numbers": [1]})
    assert result["isError"] is False, result
    assert ran == [("acme", "tracker-acme")]


@pytest.mark.parametrize(
    ("tracker_org", "who"),
    [("acme", "platform_admin"), ("o", "platform_admin"), ("", "org_wide_writer")],
)
def test_a_tracker_call_naming_no_namespace_gets_no_default(
    monkeypatch: pytest.MonkeyPatch, tracker_org: str, who: str
) -> None:
    """A tracker call's namespace names a tracker index, and the default is a memory
    namespace: one naming none fails validation naming it, as over HTTP, whether it acts in
    another org, in the caller's, or (no tracker or code org set) in its sign-up org."""
    auth = _platform_admin() if who == "platform_admin" else _org_wide_writer()
    result, ran = _tracker_call(monkeypatch, {"numbers": [1]}, tracker_org=tracker_org, auth=auth)
    assert result["isError"] and not ran
    body = result["structuredContent"]
    assert body["code"] == "VALIDATION_FAILED"
    assert [list(e["loc"]) for e in body["errors"]] == [["namespace"]]


def test_with_no_plane_org_an_org_wide_tokens_tracker_call_runs_in_its_sign_up_org(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deployment that sets neither a tracker nor a code org leaves the gate only the
    token's own org, which an org-wide token does not have: the caller's org, its sign-up
    org, fills in."""
    arguments = {"namespace": "tracker-x", "numbers": [1]}
    result, ran = _tracker_call(monkeypatch, arguments, tracker_org="", auth=_org_wide_writer())
    assert result["isError"] is False, result
    assert ran == [("o", "tracker-x")]


@pytest.mark.parametrize("op_name", ["tracker.source.list", "tracker.contract"])
def test_a_tracker_op_whose_org_is_required_runs_in_the_callers_org(
    monkeypatch: pytest.MonkeyPatch, op_name: str
) -> None:
    """MCP hides `org` from the tool's schema and help, so a call cannot name the org a
    required field asks for: the caller's fills it in, not the tracker org."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport.mcp_schemas import _HIDDEN_IDENTITY_PROPS

    assert OPERATIONS_BY_NAME[op_name].input_model.model_fields["org"].is_required()
    assert "org" in _HIDDEN_IDENTITY_PROPS
    result, ran = _tracker_call(monkeypatch, {}, op_name)
    assert result["isError"] is False, result
    assert ran == [("o", "")]


@pytest.mark.parametrize("op_name", ["tracker.source.list", "tracker.contract"])
def test_with_no_sign_up_org_an_org_wide_tokens_required_org_is_not_filled(
    monkeypatch: pytest.MonkeyPatch, op_name: str
) -> None:
    """An org-wide token has no org of its own, and with no sign-up org no default fills a
    required one: the call fails validation naming `org`, as over HTTP, and never takes the
    tracker org the op gate would read."""
    auth = _org_wide_writer()
    result, ran = _tracker_call(monkeypatch, {}, op_name, auth=auth, signup_org="")
    assert result["isError"] and not ran
    body = result["structuredContent"]
    assert body["code"] == "VALIDATION_FAILED"
    assert [list(e["loc"]) for e in body["errors"]] == [["org"]]


@pytest.mark.parametrize("org", ["acme", " acme "])
@pytest.mark.parametrize("who", ["platform_admin", "org_wide_writer"])
@pytest.mark.parametrize(
    ("fanout", "namespace"), [(("team-a", "HOME"), "HOME"), (("team-a",), "team-a")]
)
def test_a_search_naming_another_org_addresses_that_orgs_fanout(
    monkeypatch: pytest.MonkeyPatch,
    org: str,
    who: str,
    fanout: tuple[str, ...],
    namespace: str | None,
) -> None:
    """`loom_search` takes no namespace (the screen drops one), so a search naming another
    org searches the caller's namespaces there, its home first. A padded org is that org,
    as the gates read it."""
    from types import SimpleNamespace

    import server.auth.fanout as fanout_mod
    from server.transport.mcp_auth import _screen_tool_call

    asked: list[str] = []
    auth = _platform_admin() if who == "platform_admin" else _org_wide_writer()
    home = auth.subject.split("@")[0]  # the namespace named after the caller
    fanout = tuple(home if ns == "HOME" else ns for ns in fanout)
    namespace = home if namespace == "HOME" else namespace

    async def _fanout(org: str, *a: Any, **k: Any) -> Any:
        asked.append(org)
        return SimpleNamespace(namespaces=fanout)

    monkeypatch.setattr(fanout_mod, "resolve_fanout", _fanout)
    import server.transport.mcp_call as mcp_call
    from server.transport.mcp_identity import default_namespace_note

    notes: list[dict[str, str]] = []
    note = mcp_call.note_default_namespace

    def _note(filled: bool, ns: str, a: Any) -> None:
        note(filled, ns, a)
        notes.append(default_namespace_note())

    monkeypatch.setattr(mcp_call, "note_default_namespace", _note)
    args: dict[str, Any] = {"org": org, "namespace": "alice", "query": "q"}
    req = {"params": {"name": "loom_search", "arguments": args}}
    assert asyncio.run(_screen_tool_call(req, auth)) is None
    assert "namespace" not in args
    for scope in ("all_mine", "this"):
        asked.clear()
        bound = _bind(monkeypatch, "search.query", {**args, "namespace_scope": scope}, auth)
        assert (bound["org"].strip(), bound.get("namespace"), asked) == (
            "acme",
            namespace,
            ["acme"],
        )
        # The result notes a namespace the search landed on that is not the caller's own.
        away = namespace not in (None, home)
        assert notes[-1] == ({"namespace_defaulted": namespace} if away else {})


@pytest.mark.parametrize("scope", [None, "all_mine", "this"])
def test_a_search_reaching_none_of_its_namespaces_in_another_org_is_refused_as_empty(
    monkeypatch: pytest.MonkeyPatch, scope: str | None
) -> None:
    """The screen drops a namespace from `loom_search`, so asking for one would loop: the
    refusal says the search has nothing to search there and asks for no argument, and the
    ledger row is written as for a fan-out that could not be read."""
    from types import SimpleNamespace

    import server.auth.fanout as fanout_mod
    import server.transport.mcp_call as mcp_call

    async def _fanout(org: str, *a: Any, **k: Any) -> Any:
        return SimpleNamespace(namespaces=())

    rows: list[tuple[str, str]] = []
    monkeypatch.setattr(fanout_mod, "resolve_fanout", _fanout)
    monkeypatch.setattr(
        mcp_call,
        "emit_token_refusal",
        lambda op, auth, *, error_code, request_id="", **k: rows.append((op, error_code)),
    )
    args: dict[str, Any] = {"org": "acme", "query": "q"}
    if scope is not None:
        args["namespace_scope"] = scope
    with pytest.raises(LoomValidationError) as refused:
        _bind(monkeypatch, "search.query", args, _platform_admin())
    assert refused.value.message == (
        "loom_search reaches none of your namespaces in org 'acme', so it has nothing to "
        "search there"
    )
    assert rows == [("search.query", "VALIDATION_FAILED")]
    assert "namespace" not in args


@pytest.mark.parametrize(
    ("org", "away"), [(None, False), ("o", False), ("acme", True), (" acme ", True)]
)
def test_the_screens_refusal_in_another_org_never_advises_omitting_the_namespace(
    monkeypatch: pytest.MonkeyPatch, org: str | None, away: bool
) -> None:
    """Omitting the namespace there would only fail validation (no default fills it), so
    the screen's refusal names the grant alone; in the caller's org it keeps the advice."""
    from server.transport import mcp_auth

    async def _refused(auth: Any, org: str, ns: str) -> tuple[bool, bool]:
        return False, False

    monkeypatch.setattr(mcp_auth, "_may_read", _refused)
    monkeypatch.setattr(mcp_auth, "_ledger_refusal", lambda *a, **k: None)
    args: dict[str, Any] = {"namespace": "team", "agent": "a", "memory_key": "k"}
    if org is not None:
        args["org"] = org
    req = {"id": 1, "params": {"name": "loom_memory_get", "arguments": args}}
    out = asyncio.run(mcp_auth._screen_tool_call(req, _platform_admin()))
    assert out is not None
    body = out["result"]["structuredContent"]
    assert body["code"] == "NAMESPACE_NOT_ACCESSIBLE"
    assert ("Omit the namespace argument" in body["error"]) is not away


def test_a_search_naming_another_org_raises_when_its_fanout_cannot_be_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No default stands in there, so a failed fan-out read is the server's 503, not a
    validation failure telling the caller to name a namespace it cannot name."""
    import server.auth.fanout as fanout_mod

    async def _down(org: str, *a: Any, **k: Any) -> Any:
        raise BackendUnavailableError("grants could not be read", operation="grant_map")

    import server.transport.mcp_call as mcp_call

    rows: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        mcp_call,
        "emit_token_refusal",
        lambda op, auth, *, error_code, request_id="", **k: rows.append(
            (op, error_code, request_id)
        ),
    )
    monkeypatch.setattr(fanout_mod, "resolve_fanout", _down)
    with pytest.raises(BackendUnavailableError):
        _bind(monkeypatch, "search.query", {"org": "acme", "query": "q"}, _platform_admin())
    [(op, code, request_id)] = rows
    assert (op, code) == ("search.query", BackendUnavailableError.code) and request_id
    # In the caller's org the default stands: the search runs on it, and nothing is ledgered.
    bound = _bind(monkeypatch, "search.query", {"query": "q"}, _platform_admin())
    assert (bound["org"], bound["namespace"], len(rows)) == ("o", "alice", 1)


@pytest.mark.parametrize("error", ["wrong_cell", "too_long"])
def test_the_callers_own_fanout_error_in_another_org_answers_as_a_tool_error(
    monkeypatch: pytest.MonkeyPatch, error: str
) -> None:
    """An org another cell holds, or a name past the limit, is the caller's to fix: the
    search answers it as a tool error with its code, as the gate would, never an
    unframed exception that loses a batch's other answers."""
    import dataclasses

    import server.auth.fanout as fanout_mod
    import server.transport.mcp_call as mcp_call
    from server.core.errors import ValidationError, WrongCellError
    from server.settings import settings
    from tests.unit.ch_fake import RecordingCH

    raised = WrongCellError("acme") if error == "wrong_cell" else ValidationError("org too long")
    ran: list[Any] = []
    rows: list[str] = []

    async def _refused(org: str, *a: Any, **k: Any) -> Any:
        raise raised

    async def _handler(inp: Any) -> Any:
        ran.append(inp)

    async def _defaults(auth: Any, client_name: Any = None) -> dict[str, Any]:
        return {"org": "o", "namespace": "alice", "agent": "a"}

    tool = "loom_search"
    monkeypatch.setitem(
        mcp_call.TOOLS_BY_NAME,
        tool,
        dataclasses.replace(mcp_call.TOOLS_BY_NAME[tool], handler=_handler),
    )
    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr(fanout_mod, "resolve_fanout", _refused)
    monkeypatch.setattr(
        mcp_call,
        "emit_token_refusal",
        lambda op, auth, *, error_code, **k: rows.append(error_code),
    )
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    RecordingCH(strict=False).install(monkeypatch)
    args = {"org": "acme", "query": "q"}
    answer = asyncio.run(
        mcp_call._call_tool(1, {"name": tool, "arguments": args}, auth=_platform_admin())
    )
    result = answer["result"]
    assert result["isError"] and not ran
    assert result["structuredContent"]["code"] == raised.code
    assert rows == [raised.code]


def test_a_search_naming_another_cells_org_answers_wrong_cell_not_nothing_to_search(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On a cell, another cell's org reads no namespaces here: the search answers
    WRONG_CELL naming the org's cell, as the gate would, before an empty fan-out could
    refuse it as having nothing to search. A padded org is that org."""
    from types import SimpleNamespace

    import server.auth.fanout as fanout_mod
    import server.auth.tenancy as tenancy
    import server.transport.mcp_call as mcp_call
    from server.core.errors import WrongCellError
    from server.settings import settings

    async def _empty(org: str, *a: Any, **k: Any) -> Any:
        return SimpleNamespace(namespaces=())

    rows: list[str] = []
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(tenancy, "_held", set())
    tenancy._not_held.clear()
    tenancy._elsewhere.put("acme", "us-1")
    monkeypatch.setattr(fanout_mod, "resolve_fanout", _empty)
    monkeypatch.setattr(
        mcp_call,
        "emit_token_refusal",
        lambda op, auth, *, error_code, request_id="", **k: rows.append(error_code),
    )
    args = {"org": " acme ", "query": "q"}
    with pytest.raises(WrongCellError) as refused:
        _bind(monkeypatch, "search.query", args, _platform_admin())
    assert "'acme'" in str(refused.value) and "'us-1'" in str(refused.value)
    assert rows == ["WRONG_CELL"]


def test_a_search_in_another_org_for_a_refused_subject_answers_the_gates_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The gate checks the subject a token acts for before the org's cell: a search
    naming another org does the same, so a deprovisioned subject learns nothing of where
    the org is placed and records nothing for it."""
    import dataclasses

    import server.auth.authz as authz
    import server.auth.tenancy as tenancy
    import server.transport.mcp_call as mcp_call
    from server.settings import settings
    from tests.unit.ch_fake import RecordingCH

    held: list[Any] = []
    rows: list[str] = []
    ran: list[Any] = []

    async def _refused(auth: Any, org: Any) -> None:
        raise authz.ActedForRefused("deprovisioned")

    async def _ensure_held(org: Any, auth: Any) -> None:
        held.append(org)

    async def _handler(inp: Any) -> Any:
        ran.append(inp)

    async def _defaults(auth: Any, client_name: Any = None) -> dict[str, Any]:
        return {"org": "o", "namespace": "alice", "agent": "a"}

    tool = "loom_search"
    monkeypatch.setitem(
        mcp_call.TOOLS_BY_NAME,
        tool,
        dataclasses.replace(mcp_call.TOOLS_BY_NAME[tool], handler=_handler),
    )
    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr(authz, "check_acted_for", _refused)
    monkeypatch.setattr(tenancy, "ensure_held", _ensure_held)
    monkeypatch.setattr(
        mcp_call,
        "emit_token_refusal",
        lambda op, auth, *, error_code, **k: rows.append(error_code),
    )
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    RecordingCH(strict=False).install(monkeypatch)
    args = {"org": "acme", "query": "q"}
    answer = asyncio.run(
        mcp_call._call_tool(1, {"name": tool, "arguments": args}, auth=_platform_admin())
    )
    result = answer["result"]
    assert result["isError"] and not ran and held == []
    assert result["structuredContent"]["code"] == "AUTH_INSUFFICIENT"
    assert rows == ["AUTH_INSUFFICIENT"]


@pytest.mark.parametrize("namespace", [None, "-", ""])
def test_a_failed_fanout_in_another_org_is_a_503_whatever_it_raised(
    monkeypatch: pytest.MonkeyPatch, namespace: str | None
) -> None:
    """A raw driver error or a bug is not the caller's either: it answers 503, never a
    bare 500. A blank or "-" namespace names none, as the gates read it."""
    import server.auth.fanout as fanout_mod

    async def _broken(org: str, *a: Any, **k: Any) -> Any:
        raise RuntimeError("Code: 241. Memory limit exceeded")

    monkeypatch.setattr(fanout_mod, "resolve_fanout", _broken)
    args: dict[str, Any] = {"org": "acme", "query": "q", "namespace_scope": "this"}
    if namespace is not None:
        args["namespace"] = namespace
    with pytest.raises(BackendUnavailableError) as raised:
        _bind(monkeypatch, "search.query", args, _platform_admin())
    assert isinstance(raised.value.__cause__, RuntimeError)


def test_a_filled_default_moves_to_the_callers_home_among_its_fanout(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    import server.auth.fanout as fanout_mod

    auth = _platform_admin()
    home = auth.subject.split("@")[0]

    async def _fanout(org: str, *a: Any, **k: Any) -> Any:
        return SimpleNamespace(namespaces=("alice", home))

    monkeypatch.setattr(fanout_mod, "resolve_fanout", _fanout)
    _grants(monkeypatch, {home: 3})  # a platform admin's own namespace is theirs by a grant
    bound = _bind(monkeypatch, "search.query", {"query": "q"}, auth)
    assert (bound["org"], bound["namespace"]) == ("o", home)


def test_an_optional_namespace_op_naming_another_org_runs_org_wide_there(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.operations.registry import OPERATIONS_BY_NAME

    model = OPERATIONS_BY_NAME["learnings.quality"].input_model
    assert not model.model_fields["namespace"].is_required()
    bound = _bind(monkeypatch, "learnings.quality", {"org": "acme"}, _platform_admin())
    assert (bound["org"], bound.get("namespace")) == ("acme", None)
    model.model_validate(bound)  # valid as filled: the handler runs its org-wide rollup


@pytest.mark.parametrize(
    ("make", "crosses"),
    [
        (_platform_admin, True),
        (_org_wide_writer, True),
        (lambda: _list_token("alice", ("alice",)), False),
        (lambda: None, False),
    ],
    ids=["platform-admin", "org-wide", "org-token", "no-token"],
)
def test_the_primer_names_the_other_org_limit_only_to_a_caller_that_may_act_there(
    monkeypatch: pytest.MonkeyPatch, make: Any, crosses: bool
) -> None:
    """A platform admin or an org-wide token gets no default namespace in another org, so
    each primer's default line says so; an org token is refused there (`ORG_MISMATCH`) and a
    call with no token takes the default in any org, so theirs stay as they were."""
    from server.transport import mcp_identity, mcp_primer

    async def _default(auth: Any, org: str, **_: Any) -> tuple[str, list[str]]:
        return "alice", []

    monkeypatch.setattr(mcp_identity, "default_and_readable", _default)
    monkeypatch.setattr(mcp_identity, "caller_org", lambda auth: "o")  # single-user with none
    defaults = asyncio.run(mcp_identity._caller_defaults(make(), assistant=False))
    assert defaults is not None
    lines = [
        mcp_primer._assistant_defaults(defaults),
        mcp_primer._defaults_clause(defaults),
        mcp_primer._coding_workspace_line(defaults),
        asyncio.run(mcp_identity._caller_default_context(None, defaults)),
    ]
    note = f"A call naming an org other than `{defaults['org']}` gets no default namespace."
    assert [note in line for line in lines] == [crosses] * 4


def _grants(
    monkeypatch: pytest.MonkeyPatch,
    ranks: dict[str, int],
    others: dict[str, dict[str, int]] | None = None,
) -> None:
    """A subject's grant map is `others[subject]`, else `ranks` (0: a grant no longer
    live), and nobody is given a personal namespace before the gate."""
    from server.core import grant_cache

    async def _read(org: str, subject: str) -> grant_cache.GrantMap:
        return grant_cache.GrantMap(ranks=dict((others or {}).get(subject, ranks)))

    async def _unprovisioned(*_a: Any, **_k: Any) -> str:
        return ""

    monkeypatch.setattr(grant_cache, "_read", _read)
    monkeypatch.setattr(home, "_provisioned", _unprovisioned)


def _member() -> AuthInfo:
    from tests.unit.principals import principal

    return principal(Role.WRITER, org="o", namespaces=("alice",), service_account=False)


@pytest.mark.parametrize(
    ("who", "claims", "ranks", "default"),
    [
        # Platform reach alone: another team's namespace is not where agents write.
        ("platform_admin", ("alice",), {}, "alice"),
        # The grant the pick was made under is revoked.
        ("platform_admin", ("alice",), {"team": 0}, "alice"),
        ("member", ("alice",), {"team": 0}, "alice"),
        # A claim whose grant was revoked is no candidate either.
        ("platform_admin", ("team", "alice"), {"team": 0}, "alice"),
        # A viewer grant makes the pick theirs to read, not where they write.
        ("platform_admin", ("alice",), {"team": 1}, "alice"),
        ("member", ("alice",), {"team": 1}, "alice"),
        # A live grant or a live claim names it: the pick stands.
        ("member", ("alice",), {"team": 2}, "team"),
        ("platform_admin", ("alice",), {"team": 2}, "team"),
        ("platform_admin", ("alice", "team"), {}, "team"),
        # A `*` claim is capped by no grant, so it lets the token write the pick.
        ("platform_admin", ("*",), {"team": 1}, "team"),
        ("member", ("*",), {}, "team"),
    ],
)
def test_a_saved_pick_is_the_default_only_where_a_claim_or_grant_lets_the_token_write(
    _inputs,
    monkeypatch: pytest.MonkeyPatch,
    who: str,
    claims: tuple[str, ...],
    ranks: dict[str, int],
    default: str,
) -> None:
    import dataclasses

    _grants(monkeypatch, ranks)
    _inputs["kinds"].update({"team": "memory"})
    _inputs["saved"] = "team"
    _inputs["rows"] = [ns for ns, rank in ranks.items() if rank]
    token = _platform_admin() if who == "platform_admin" else _member()
    token = dataclasses.replace(token, namespaces=claims)
    assert asyncio.run(home.default_namespace(token, "o")) == default


def test_a_platform_admin_lands_where_a_member_with_the_same_claims_and_grants_does(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No claim it may write (`secret` is restricted, with a viewer grant), a viewer
    grant on `team` and an ungranted pick `x`: platform reach would let a platform admin
    write `team` at the ranked-grants step, ahead of `secret`, which it may only read.
    Its default is the one a member's token with the same claims and grants gets."""
    import dataclasses

    import server.identity.app.namespace_classification as nc

    async def _restricted(org: str) -> frozenset[str]:
        return frozenset({"secret"})

    monkeypatch.setattr(nc, "restricted_set", _restricted)
    _grants(monkeypatch, {"secret": 1, "team": 1})
    _inputs["kinds"].update(dict.fromkeys(("secret", "team", "x"), "memory"))
    _inputs["saved"] = "x"
    _inputs["rows"] = ["secret", "team"]
    admin = dataclasses.replace(_platform_admin(), namespaces=("secret",))
    member = dataclasses.replace(admin, roles=(Role.WRITER,))
    defaults = [asyncio.run(home.default_namespace(t, "o")) for t in (admin, member)]
    assert defaults == ["secret", "secret"]


@pytest.mark.parametrize("role", [Role.WRITER, Role.PLATFORM_ADMIN])
@pytest.mark.parametrize(("creator_rank", "default"), [(2, "team"), (0, "ci")])
def test_a_service_account_keeps_a_pick_its_creator_holds_a_grant_on(
    _inputs, monkeypatch: pytest.MonkeyPatch, role: Role, creator_rank: int, default: str
) -> None:
    """A service account that reads through its creator's grants keeps a pick the
    creator holds a live grant on, and asks whose it is once (the gate's lookup)."""
    import server.auth.service_accounts as service_accounts

    asked: list[str] = []

    async def _inheriting(org: str, subject: str, **_: Any) -> str | None:
        asked.append(subject)
        return "carol" if subject == "sa:ci" else None

    monkeypatch.setattr(service_accounts, "inheriting_creator", _inheriting)
    _grants(monkeypatch, {}, others={"carol": {"team": creator_rank}})
    _inputs["kinds"].update({"team": "memory", "ci": "memory"})
    _inputs["saved"] = "team"
    token = AuthInfo(
        subject="sa:ci", org="o", namespaces=("ci",), roles=(role,), is_service_account=True
    )
    assert asyncio.run(home.default_namespace(token, "o")) == default
    assert asked == ["sa:ci"]


def test_a_platform_admin_with_no_default_is_told_no_claim_only_platform_reach_opens(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A sign-in's claim whose grant was revoked is no default, and no name its calls
    are sent to or told to name either."""
    import dataclasses

    _grants(monkeypatch, {"team": 0})
    _inputs["kinds"].update({"team": "memory"})
    token = dataclasses.replace(_platform_admin(), namespaces=("team",))
    assert asyncio.run(home.default_and_readable(token, "o")) == ("", [])


def test_a_platform_admins_assistant_reads_the_first_claim_their_own_reach_opens(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On the assistant toolset, an unaddressed read goes to the first claim the token may
    read, for a platform admin's own sign-in by their claims and grants: a claim whose
    grant was revoked is passed over, as for the default."""
    import dataclasses

    from server.transport import mcp_identity

    _grants(monkeypatch, {"team": 0})
    _inputs["kinds"].update({"team": "memory"})
    token = dataclasses.replace(_platform_admin(), namespaces=("team", "alice"))
    defaults = asyncio.run(mcp_identity._caller_defaults(token, assistant=True))
    assert defaults is not None and defaults["namespace"] == "alice"


def test_a_platform_admins_default_places_no_org_its_cell_does_not_hold(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A platform admin places no org (`tenancy.scoped_to`). With the org held by no
    cell, the default is none, as the gate answers the token, and nothing places it."""
    from server.auth import tenancy
    from server.core import cell, pg
    from server.settings import settings

    placed: list[str] = []

    async def _place(org: str) -> tuple[str, str]:
        placed.append(org)
        return "eu-2", "dep-eu-2"

    async def _not_held(sql: str, org: str) -> None:
        return None

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(tenancy, "_held", set())
    tenancy._elsewhere.clear()
    monkeypatch.setattr(tenancy, "_place_once", _place)
    monkeypatch.setattr(cell, "mode", lambda: "enforced")
    monkeypatch.setattr(cell, "is_first", lambda: False)
    monkeypatch.setattr(pg, "fetchval", _not_held)
    _grants(monkeypatch, {"team": 2})
    _inputs["kinds"].update({"team": "memory"})
    _inputs["saved"] = "team"
    assert asyncio.run(home.default_and_readable(_platform_admin(), "o")) == ("", [])
    assert placed == []


@pytest.mark.parametrize("assistant", [False, True])
def test_a_platform_admin_whose_own_reach_opens_nothing_is_told_to_name_a_namespace(
    _inputs, monkeypatch: pytest.MonkeyPatch, assistant: bool
) -> None:
    """No default and no claim to list, in an org this cell holds, where the gate admits
    a platform admin to a namespace by name: never that the token reads none there."""
    import dataclasses

    from server.transport import mcp_identity

    _grants(monkeypatch, {"team": 0})
    _inputs["kinds"].update({"team": "memory"})
    token = dataclasses.replace(_platform_admin(), namespaces=("team",))
    defaults = asyncio.run(mcp_identity._caller_defaults(token, assistant=assistant))
    assert defaults is not None and (defaults["namespace"], defaults["readable"]) == ("", [])
    line = mcp_identity.no_default_namespace_line(defaults)
    assert line == "This token has no default namespace: name a namespace on each call."


def test_an_assistant_read_in_an_org_another_cell_holds_answers_no_default(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The assistant's claims are read inside `default_and_readable`'s handler, so a cell
    check that finds the org placed elsewhere answers no default, never an error."""
    from server.auth import authz
    from server.core.errors import WrongCellError
    from server.transport import mcp_identity

    async def _elsewhere(self: Any, namespace: str, role: Role) -> bool:
        raise WrongCellError("o", cell="us-1")

    monkeypatch.setattr(authz.CachedGate, "admits_without_reach", _elsewhere)
    _grants(monkeypatch, {})
    defaults = asyncio.run(mcp_identity._caller_defaults(_platform_admin(), assistant=True))
    assert defaults is not None and (defaults["namespace"], defaults["readable"]) == ("", [])


def test_a_platform_admins_unaddressed_search_is_addressed_where_their_own_reach_opens(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An `all_mine` search moves to the caller's own namespace among its fan-out, which
    for a platform admin also holds names only platform reach opens: `alice`, whose grant
    was revoked, is passed over for the default `team`, where the page park and the
    ledger row then go."""
    import dataclasses
    from types import SimpleNamespace

    from server.auth import fanout
    from server.transport import mcp_call

    async def _fanout(org: str, *_a: Any, **_k: Any) -> Any:
        return SimpleNamespace(namespaces=["alice", "team"])

    monkeypatch.setattr(fanout, "resolve_fanout", _fanout)
    _grants(monkeypatch, {"alice": 0, "team": 2})
    _inputs["kinds"].update({"team": "memory"})
    token = dataclasses.replace(
        _platform_admin(), subject="alice@example.com", namespaces=("alice", "team")
    )
    assert asyncio.run(home.default_namespace(token, "o")) == "team"
    arguments = {"namespace_scope": "all_mine", "org": "o", "namespace": "team"}
    asyncio.run(mcp_call._address_home(arguments, token))
    assert arguments["namespace"] == "team"
    member = dataclasses.replace(token, roles=(Role.WRITER,))
    arguments = {"namespace_scope": "all_mine", "org": "o", "namespace": "team"}
    asyncio.run(mcp_call._address_home(arguments, member))
    # A member's fan-out lists only what the gate lets it read, so it is not asked again.
    assert arguments["namespace"] == "alice"


def test_a_refused_platform_admins_default_records_no_org_on_a_recording_cell(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The subject is checked before the cell, in the gate's order: a platform admin whose
    subject SCIM deactivated has no default, and a cell recording new orgs records none."""
    from unittest.mock import AsyncMock

    from server.auth import scim, tenancy
    from server.core import cell, cell_router, pg
    from server.settings import settings

    recorded: list[str] = []

    async def _fetchval(sql: str, org: str) -> bool | None:
        if sql == tenancy._RECORD:
            recorded.append(org)
            return True
        return None

    async def _deactivated(auth: Any, *, org: str) -> bool:
        return True

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(tenancy, "_held", set())
    tenancy._elsewhere.clear()
    monkeypatch.setattr(cell, "mode", lambda: "recording")
    monkeypatch.setattr(
        cell_router, "directory_answer", AsyncMock(return_value=cell_router.ATTACHING)
    )
    monkeypatch.setattr(pg, "fetchval", _fetchval)
    monkeypatch.setattr(scim, "refuses_auth", _deactivated)
    _grants(monkeypatch, {"team": 2})
    _inputs["kinds"].update({"team": "memory"})
    _inputs["saved"] = "team"
    assert asyncio.run(home.default_and_readable(_platform_admin(), "o")) == ("", [])
    assert recorded == []


def test_a_subject_check_that_cannot_be_read_is_a_retry_for_a_platform_admin(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The real token's subject check runs before the lowered one, and SCIM provisioning
    it cannot read is the gate's 503: it reaches the caller, never a namespace passed over."""
    from server.auth import login, scim
    from server.auth.authz import CachedGate

    checked: list[Any] = []

    async def _unreadable(auth: Any, *, org: str) -> bool:
        checked.append(auth)
        raise login.SignInUnavailable("the directory cannot be read")

    monkeypatch.setattr(scim, "refuses_auth", _unreadable)
    _grants(monkeypatch, {"team": 2})
    _inputs["kinds"].update({"team": "memory"})
    _inputs["saved"] = "team"
    gate = CachedGate(_platform_admin(), "o")
    with pytest.raises(BackendUnavailableError):
        asyncio.run(gate.admits_without_reach("team", Role.WRITER))
    # The first subject check is the real token's, before the role is lowered.
    assert Role.PLATFORM_ADMIN in checked[0].roles
    with pytest.raises(BackendUnavailableError):
        asyncio.run(home.default_and_readable(_platform_admin(), "o"))


def test_a_search_home_the_gate_cannot_answer_stays_on_the_default(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A retry the gate raises while a platform admin's search home is asked keeps the
    `all_mine` search on the default filled in, as any failure of the move does."""
    import dataclasses
    from types import SimpleNamespace

    from server.auth import fanout
    from server.auth.authz import CachedGate
    from server.core.errors import OverloadedError
    from server.transport import mcp_call

    async def _fanout(org: str, *_a: Any, **_k: Any) -> Any:
        return SimpleNamespace(namespaces=["alice", "team"])

    async def _shed(self: Any, namespace: str, required_role: Role) -> bool:
        raise OverloadedError("the collection tree read was shed")

    monkeypatch.setattr(fanout, "resolve_fanout", _fanout)
    monkeypatch.setattr(CachedGate, "admits_without_reach", _shed)
    token = dataclasses.replace(
        _platform_admin(), subject="alice@example.com", namespaces=("alice", "team")
    )
    with pytest.raises(OverloadedError):
        asyncio.run(home.search_home(token, "o", ["alice", "team"], "team"))
    arguments = {"namespace_scope": "all_mine", "org": "o", "namespace": "team"}
    asyncio.run(mcp_call._address_home(arguments, token))
    assert arguments["namespace"] == "team"


@pytest.mark.parametrize("role", [Role.WRITER, Role.PLATFORM_ADMIN])
def test_a_service_accounts_claim_holds_through_its_creators_grant_once_its_own_is_revoked(
    _inputs, monkeypatch: pytest.MonkeyPatch, role: Role
) -> None:
    import server.auth.authz as authz
    import server.auth.service_accounts as service_accounts
    from server.core import grant_cache
    from server.operations.base import rank_role

    async def _inheriting(org: str, subject: str, **_: Any) -> str | None:
        return "carol" if subject == "sa:ci" else None

    async def _role_for(org: str, namespace: str, subject: str) -> Role | None:
        return rank_role((await grant_cache.grant_map(org, subject)).rank(namespace) or 0)

    monkeypatch.setattr(service_accounts, "inheriting_creator", _inheriting)
    monkeypatch.setattr(authz, "grant_role_for", _role_for)
    _grants(monkeypatch, {"team": 0}, others={"carol": {"team": 2}})
    _inputs["kinds"].update({"team": "memory"})
    token = AuthInfo(
        subject="sa:ci", org="o", namespaces=("team",), roles=(role,), is_service_account=True
    )
    assert asyncio.run(home.default_namespace(token, "o")) == "team"


def _collections(monkeypatch: pytest.MonkeyPatch, groups: dict[str, list[str]]) -> None:
    """The org holds three root collections, and `groups` (member: its groups)."""
    from server.auth import sharing

    async def _tree(org: str) -> sharing.Tree:
        return sharing.Tree(parent=dict.fromkeys(("col-handbook", "col-x", "col-eng"), ""))

    async def _groups(org: str) -> dict[str, list[str]]:
        return groups

    monkeypatch.setattr(sharing, "load_tree", _tree)
    monkeypatch.setattr(sharing, "_load_groups", _groups)


@pytest.mark.parametrize(
    ("who", "claims", "ranks", "saved", "default"),
    [
        # A viewer share; a `*` claim reaches no collection.
        ("platform_admin", ("alice", "*"), {"col-handbook": 1}, "col-handbook", "alice"),
        # A claim reaches none either, with no grant row there.
        ("platform_admin", ("col-x", "alice"), {}, "col-x", "alice"),
        # A writer share of their own, or through a group.
        ("platform_admin", ("alice",), {"col-handbook": 2}, "col-handbook", "col-handbook"),
        ("member", ("alice",), {}, "col-eng", "col-eng"),
    ],
)
def test_a_collection_is_the_default_only_where_a_share_of_the_persons_lets_them_write(
    _inputs,
    monkeypatch: pytest.MonkeyPatch,
    who: str,
    claims: tuple[str, ...],
    ranks: dict[str, int],
    saved: str,
    default: str,
) -> None:
    """The gate lets a platform admin into every collection; their default takes one
    only where their shares let them write, as anyone's does."""
    import dataclasses

    _collections(monkeypatch, {"writer@example.com": ["group:eng"]})
    _grants(monkeypatch, ranks, others={"group:eng": {"col-eng": 2}, "everyone": {}})
    _inputs["saved"] = saved
    token = _platform_admin() if who == "platform_admin" else _member()
    token = dataclasses.replace(token, namespaces=claims)
    assert asyncio.run(home.default_namespace(token, "o")) == default


@pytest.mark.parametrize(
    "extra",
    [{"session_id": "s-1"}, {"ns_roles": (("team", "admin"),)}],
    ids=["third-party session", "scoped"],
)
def test_a_platform_admin_token_without_platform_reach_is_not_told_to_name_any_namespace(
    _inputs, monkeypatch: pytest.MonkeyPatch, extra: dict[str, Any]
) -> None:
    """A third-party client's sign-in session, or a scoped token, holds the role without
    wielding it (`AuthorizationClaims.wielded_roles`): the gate refuses a name its claims
    and grants do not open, so with no default it is not told to name any namespace."""
    import dataclasses

    from server.transport import mcp_identity

    _grants(monkeypatch, {"team": 0})
    _inputs["kinds"].update({"team": "memory"})
    token = dataclasses.replace(_platform_admin(), namespaces=("team",), **extra)
    defaults = asyncio.run(mcp_identity._caller_defaults(token, assistant=False))
    assert defaults is not None and defaults["namespace"] == ""
    assert "names_any" not in defaults


def test_a_platform_admins_third_party_session_is_lowered_too(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Such a session does not wield the role (`AuthorizationClaims.wielded_roles`), so
    every check counts it as writer: a saved collection no share of theirs opens is
    passed over for their own namespace."""
    import dataclasses

    _collections(monkeypatch, {})
    _grants(monkeypatch, {}, others={"everyone": {}})
    _inputs["saved"] = "col-x"
    token = dataclasses.replace(_platform_admin(), session_id="s-1")
    assert asyncio.run(home.default_namespace(token, "o")) == "alice"


def test_a_collection_read_the_cluster_sheds_is_a_retry_never_another_namespace(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every error a caller retries (`BACKEND_NOT_NOW`) reaches the transport, as the gate
    raises it: an overloaded collection-tree read for a platform admin's saved collection
    is never logged as a bug and answered with no default."""
    import dataclasses

    from server.auth import sharing
    from server.core.errors import OverloadedError

    async def _shed(org: str) -> sharing.Tree:
        raise OverloadedError("too many queries")

    monkeypatch.setattr(sharing, "load_tree", _shed)
    _grants(monkeypatch, {}, others={"everyone": {}})
    _inputs["saved"] = "col-x"
    token = dataclasses.replace(_platform_admin(), namespaces=("alice",))
    with pytest.raises(OverloadedError):
        asyncio.run(home.default_and_readable(token, "o"))


@pytest.mark.parametrize("role", [Role.WRITER, Role.PLATFORM_ADMIN])
def test_a_service_account_reaches_no_collection_through_its_creator(
    _inputs, monkeypatch: pytest.MonkeyPatch, role: Role
) -> None:
    import server.auth.service_accounts as service_accounts

    async def _inheriting(org: str, subject: str, **_: Any) -> str | None:
        return "carol" if subject == "sa:ci" else None

    monkeypatch.setattr(service_accounts, "inheriting_creator", _inheriting)
    _collections(monkeypatch, {})
    _grants(monkeypatch, {}, others={"carol": {"col-handbook": 2}})
    _inputs["kinds"].update({"ci": "memory"})
    _inputs["saved"] = "col-handbook"
    token = AuthInfo(
        subject="sa:ci", org="o", namespaces=("ci",), roles=(role,), is_service_account=True
    )
    assert asyncio.run(home.default_namespace(token, "o")) == "ci"


def test_an_end_users_saved_personal_collection_stays_their_default(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An end user owns their personal collection by its name, with no grant row there."""
    from server.core.principals import personal_name

    mine = personal_name("o", "user:bob")
    _grants(monkeypatch, {})
    _inputs["saved"] = mine
    token = AuthInfo(
        subject="user:bob", org="o", namespaces=(), roles=(Role.WRITER,), is_service_account=False
    )
    assert asyncio.run(home.default_namespace(token, "o")) == mine


def test_a_grant_map_that_cannot_be_read_is_a_retry_never_another_namespace(
    _inputs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With nothing cached and the grants unreadable, whose the pick and the claims are
    cannot be told: the default is a 503 to retry, never one of them or the next."""
    from server.core import grant_cache

    async def _down(org: str, subject: str) -> grant_cache.GrantMap:
        raise OSError("connection reset")

    async def _unprovisioned(*_a: Any, **_k: Any) -> str:
        return ""

    monkeypatch.setattr(grant_cache, "_read", _down)
    monkeypatch.setattr(home, "_provisioned", _unprovisioned)
    _inputs["kinds"].update({"team": "memory"})
    _inputs["saved"] = "team"
    for token in (_platform_admin(), _member()):
        with pytest.raises(BackendUnavailableError):
            asyncio.run(home.default_namespace(token, "o"))


@pytest.mark.parametrize(("ranks", "default"), [({"team": 2}, "team"), ({"team": 1}, "alice")])
def test_a_platform_admins_default_never_waits_on_the_repository_registry(
    _inputs, monkeypatch: pytest.MonkeyPatch, ranks: dict[str, int], default: str
) -> None:
    """Platform reach is the gate step that reads the repository registry at writer, and
    the default never takes a namespace by it, so never asks it: with the registry
    unreadable the default is what it is with the registry up, not a 503 and not
    another namespace."""
    from server.code.app.index import repo_registry
    from server.core import grant_cache

    _grants(monkeypatch, ranks)
    _inputs["kinds"].update({"team": "memory"})
    _inputs["saved"] = "team"
    assert asyncio.run(home.default_namespace(_platform_admin(), "o")) == default

    async def _down(org: str, namespace: str) -> bool:
        raise OSError("connection reset")

    grant_cache.clear()
    monkeypatch.setattr(repo_registry, "registered", _down)
    assert asyncio.run(home.default_namespace(_platform_admin(), "o")) == default
