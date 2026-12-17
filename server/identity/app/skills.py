"""The `skill` operations that read: the package check and the catalog.

`skill.check` answers the package rules and the operations a skill folder names. The
rules are `server.identity.domain.skill_format`; this module adds what only the serving
build knows: which of the names are its operations and MCP tools, the role each needs
and how MCP serves it, and which arguments each takes (`taken_arguments`), so an example
call that passes another is reported (`server.identity.domain.skill_arguments`). It
also knows the built-in skills (`_builtin_lines`), so a `SKILL.md` that takes the name
of one or repeats its text is reported (`skill_format.builtin_findings`).
With `from_memories` the op first builds the `SKILL.md` it checks from memories its
caller names, and answers that text and its evidence (`skill_from_memories.py`).

`skill.list` and `skill.get` catalog two kinds of skill. A built-in one is held by the
server image: the agent guide (`AGENT_GUIDE_DIR`) and the skills the MCP transport
serves (`server.core.served_skills`), product text that is the same for every tenant
and read-only. A team one is held by a namespace as numbered revisions
(`loom.skills`, written by `skill.save` in `skill_save.py` and decided by
`skill.decide` in `skill_decide.py`): its rows are folded by
`server.identity.domain.skill_state`.

A team skill has two audiences. A caller who may write to its namespace reads every
revision, the open draft and the history: a draft is its writers' to read. Every other
reader of the namespace reads what an administrator published: the served revision,
and by number a revision that was served before it. Every other read of theirs
answers the body of a skill that does not exist, so they learn no draft, count, number
or time of a revision that was never published. The text of a revision that is not
the served one is never answered where a reader looks for a skill to follow
(`content`, `files`), only under `unserved_content` and `unserved_files`.

A `skill.get` that answers the served text of a team skill, or with `known_as_of`
the text of the revision served then, notes a read receipt of kind `skill`
(`read_receipts.note_skill`), unless the caller is an inspector
(`INSPECTOR_CONSUMERS`): looking at a skill is not using it.

A `skill.get` says whether the revision it answers is a fork (`forked`), read from
the skill's rows (`skill_state.lineage_of`), and names the original (`forked_from`)
only to a caller who may read the original's namespace (`_lineage_fields`).

A draft is published by an administrator of its namespace, signed in as a person, who
saved no part of it. `no_publisher_of` says when the grants name no such person
(`no_publisher` on a `skill.get` of a draft, a `skill.save` and a `skill.fork`). It is
a hint computed on each answer: it decides no publish, and a grants read that fails
leaves the answer without it.

A `skill.get` with `include_evidence` answers the runs and memories the answered
revision names (`_evidence_fields`): how many, and each one in a namespace the caller
may read with whether its row still exists. Without the flag no statement is added.

A `skill.get` with `known_as_of` answers the revision that was published at that
record time (`_team_get_at`): the acts recorded by then are folded as today's are, and
the caller's access is today's.

`session_listing` is what a context pack lists of the caller's namespaces: one line a
published skill that asks to be listed (`skill_format.listing_line`). `skill.check` and
`skill.get` answer the same line, and a line is no fetch: it notes no receipt.
"""

from __future__ import annotations

import asyncio
import copy
import functools
import hashlib
import json
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal, NamedTuple

from server import __version__
from server.auth.directory import repositories_read_once
from server.auth.fanout import namespaces_to_search
from server.auth.single_user import reachable_only_locally
from server.code.domain.index.remote import stored_reference
from server.core.ch import own_write_reads, sequential_reads
from server.core.datetimes import as_aware_utc
from server.core.errors import PastTimeUnsupportedError
from server.core.paths import AGENT_GUIDE_DIR, REPO_ROOT, SERVED_SKILLS_DIR, SHIPPED_ROOT
from server.core.served_skills import shipped
from server.identity.api.models_skills import (
    SkillBinding,
    SkillCheckInput,
    SkillCheckOutput,
    SkillFile,
    SkillFileEntry,
    SkillForkedFrom,
    SkillGetInput,
    SkillGetOutput,
    SkillHistoryEntry,
    SkillListInput,
    SkillListOutput,
    SkillNote,
    SkillOpenDraft,
    SkillOperation,
    SkillOrigin,
    SkillRow,
    SkillSource,
)
from server.identity.app import past_reads, skill_evidence, skill_from_memories
from server.identity.domain import skill_catalog
from server.identity.domain.skill_arguments import argument_findings
from server.identity.domain.skill_decide import evidence_of, no_publisher
from server.identity.domain.skill_drafts import by_skill

# `_load_frontmatter` is the rules' one frontmatter loader. A read answers the mapping
# it builds, so a check and a read never load one text two ways.
from server.identity.domain.skill_format import (
    FILE_BYTES_MAX,
    NAMESPACE_TOKEN,
    SKILL_FILE,
    Mention,
    PackageReport,
    _load_frontmatter,
    _Notes,
    _utf8,
    _within_package_limits,
    body_lines,
    builtin_findings,
    check_package,
    listing,
    listing_line,
    package_mentions,
)
from server.identity.domain.skill_state import (
    ARCHIVE,
    DELETE,
    DRAFT,
    NEVER_DECIDE,
    PUBLISH,
    PUBLISHED,
    REJECTED,
    SUPERSEDED,
    VOIDING,
    Revision,
    Row,
    SkillState,
    fold,
    lineage_of,
    serving_ended,
)
from server.identity.store import grants as grants_repo
from server.identity.store import skills as repo
from server.memory.app import recall_credit
from server.memory.app.read_receipts import note_skill, records_receipts
from server.memory.domain.okf_bundle import split_frontmatter
from server.observability.consumer import INSPECTOR_CONSUMERS
from server.operations.arguments import IDENTITY_KEYS, TRANSPORT_KEYS, known_fields
from server.settings import settings

if TYPE_CHECKING:
    from server.operations.base import Operation

log = logging.getLogger(__name__)

# The two MCP tools no operation owns. Literals, because an `app` module may not import
# `server.transport`; tests/unit/test_unowned_tool_names.py holds them to its constants.
UNOWNED_TOOLS = ("loom_op", "loom_activate")


def _op_facts(op: Operation, *, code_upload_tools: bool) -> dict[str, object]:
    from server.operations.toolsets import hidden_from_mcp, op_toolsets

    # A toolset can list an op the other listings hide: `tool` wherever one lists it.
    toolsets = op_toolsets(op.name)
    if toolsets:
        mcp = "tool"
    elif hidden_from_mcp(op.name, code_upload_tools=code_upload_tools):
        mcp = "none"
    else:
        mcp = "loom_op"
    return {"required_role": op.required_role.name, "mcp": mcp, "toolsets": toolsets}


def operations_report(
    mentions: Sequence[Mention], registry: Mapping[str, Operation], *, code_upload_tools: bool
) -> list[SkillOperation]:
    """One entry per name the package mentions: whether `registry` holds the op, or lists
    the tool, and for a known one its role and how MCP serves it."""
    facts = {
        op.name: _op_facts(op, code_upload_tools=code_upload_tools) for op in registry.values()
    }
    # A tool name is one the build serves: the op's, unless MCP does not serve the op.
    by_tool = {op.mcp_tool_name: op for op in registry.values() if facts[op.name]["mcp"] != "none"}
    out: list[SkillOperation] = []
    for m in mentions:
        entry = SkillOperation(name=m.name, kind=m.kind, known=False, path=m.path, line=m.line)
        op = registry.get(m.name) if m.kind == "op" else by_tool.get(m.name)
        if op is not None:
            entry = entry.model_copy(update={"known": True, **facts[op.name]})
        elif m.kind == "tool" and m.name in UNOWNED_TOOLS:
            entry = entry.model_copy(update={"known": True, "mcp": "tool"})
        out.append(entry)
    return out


def taken_arguments(
    registry: Mapping[str, Operation], *, code_upload_tools: bool
) -> dict[str, frozenset[str] | None]:
    """The names a call may carry, for each op of `registry` and for each MCP tool that
    serves one: the fields and aliases of its input model, the fields of its answer, and
    the keys every call may carry. None for an op whose input or output model keeps
    fields it has no name for. The tools are those `operations_report` knows."""
    shared = TRANSPORT_KEYS | IDENTITY_KEYS
    out: dict[str, frozenset[str] | None] = {}
    for op in registry.values():
        sent = known_fields(op.input_model, include_forbidden=True)
        answered = known_fields(op.output_model, include_forbidden=True)
        names = None if sent is None or answered is None else sent | answered | shared
        out[op.name] = names
        if _op_facts(op, code_upload_tools=code_upload_tools)["mcp"] != "none":
            out[op.mcp_tool_name] = names
    return out


def _check(
    files: list[tuple[str, str]],
    groups: frozenset[str],
    namespace: str,
    taken: Mapping[str, frozenset[str] | None],
    builtins: Mapping[str, frozenset[str]],
) -> tuple[PackageReport, list[Mention]]:
    report = check_package(files, namespace)
    # Only on a package the rules accept: the finding quotes two names of the text, and
    # a refusal can be about that text.
    if not report.refusals:
        report.findings.extend(argument_findings(files, taken))
    # With or without a refusal: these quote nothing of the package. Text past a size
    # limit is not read, as for every content rule; the report holds the package's totals.
    skill = next((text for path, text in files if path == SKILL_FILE), None)
    if (
        skill is not None
        and _within_package_limits(report.file_count, (report.bytes,))
        and len(_utf8(skill)) <= FILE_BYTES_MAX
    ):
        report.findings.extend(builtin_findings(report.name, skill, builtins))
    return report, package_mentions(files, groups)


async def checked(
    files: Sequence[SkillFile], namespace: str
) -> tuple[PackageReport, list[SkillOperation]]:
    """The package rules' report on `files`, checked for `namespace`, and the operations
    their text names: what `skill.check` answers and `skill.save` stores by. A package
    with no refusal also carries the findings of `skill_arguments.argument_findings`,
    and a `SKILL.md` within the limits those of `skill_format.builtin_findings`. Raises
    when a built-in skill cannot be read: the two findings are never left out."""
    # Imported here: the registry imports the op modules, which import this one.
    from server.operations.registry import OPERATIONS_BY_NAME

    pairs = [(f.path, f.text) for f in files]
    groups = frozenset(name.split(".")[0] for name in OPERATIONS_BY_NAME)
    # Off the event loop: a package at the size limits takes hundreds of milliseconds,
    # and one over them is not read, so that is the most a request costs.
    upload = settings.mcp_code_upload_tools
    taken = taken_arguments(OPERATIONS_BY_NAME, code_upload_tools=upload)
    builtins = _builtin_lines()
    report, mentions = await asyncio.to_thread(_check, pairs, groups, namespace, taken, builtins)
    return report, operations_report(mentions, OPERATIONS_BY_NAME, code_upload_tools=upload)


def notes(found: Sequence[Any]) -> list[SkillNote]:
    """The rules' notes as the wire answers them."""
    return [SkillNote(**vars(n)) for n in found]


def asks_to_be_listed(content: str) -> bool:
    """Whether a `SKILL.md` may appear in a session's listing once it is published.
    `disable-model-invocation: true` is the format's key for a skill a person asks for
    by name."""
    return (loaded_frontmatter(content) or {}).get("disable-model-invocation") is not True


async def _drafted(input: SkillCheckInput) -> SkillCheckOutput:
    """The check of the `SKILL.md` built from `input.from_memories`, with that text and
    its evidence. A refused memory answers its refusals alone. A text over the size of
    one file is refused by the package rules and is not answered: no save takes it."""
    built = await skill_from_memories.build(
        input.org, input.from_memories, name=input.name, description=input.description
    )
    if built.refusals:
        return SkillCheckOutput(ok=False, refusals=built.refusals)
    # Not validated as a request's file is: the text may be over a file's bound, and
    # that refusal is the package rules' to make.
    files = [SkillFile.model_construct(path=SKILL_FILE, text=built.text)]
    plain = SkillCheckInput.model_construct(org=input.org, namespace=input.namespace, files=files)
    answer = await handle_skill_check(plain)
    if len(_utf8(built.text)) > FILE_BYTES_MAX:
        return answer
    skill_from_memories.note_served(input.org, input.from_memories)
    return answer.model_copy(update={"draft": built.text, "evidence": built.evidence})


async def handle_skill_check(input: SkillCheckInput) -> SkillCheckOutput:
    if input.from_memories:
        return await _drafted(input)
    report, operations = await checked(input.files, input.namespace)
    content = next((f.text for f in input.files if f.path == SKILL_FILE), "")
    return SkillCheckOutput(
        ok=report.ok,
        refusals=notes(report.refusals),
        findings=notes(report.findings),
        name=report.name,
        description=report.description,
        listing_line=listing_line(
            input.namespace, report.name, report.description, listed=asks_to_be_listed(content)
        ),
        content_sha256=report.content_sha256,
        bytes=report.bytes,
        file_count=report.file_count,
        operations=operations,
    )


# ---- the catalog of built-in skills ----

BUILTIN: Literal["builtin"] = "builtin"
# The files of the agent guide, which no manifest lists.
_GUIDE_FILES = (SKILL_FILE, "reference.md")


class _File(NamedTuple):
    path: str
    size: int  # in UTF-8 bytes
    sha256: str
    text: str


@dataclass(frozen=True)
class _Builtin:
    """A skill the image holds. `files` is every file but `SKILL.md`, by path."""

    name: str
    description: str
    frontmatter: dict[str, Any]
    content: str
    files: tuple[_File, ...]
    # The folder's tracked path in the repository the image was built from.
    path: str
    # What serves it: `mentor.guide`, or the MCP skills extension.
    route: Literal["guide", "mcp"]


def loaded_frontmatter(content: str) -> dict[str, Any] | None:
    """The mapping the rules' loader builds from the frontmatter of a `SKILL.md`; None
    when it does not load."""
    front, _body, _found = split_frontmatter(content)
    loaded = _load_frontmatter(front, _Notes())
    return loaded[1] if loaded is not None else None


def _frontmatter(content: str) -> dict[str, Any]:
    """The frontmatter of a built-in's `SKILL.md`. A built-in passes the package rules
    (tests/unit/test_skill_format_repository_folders.py), so it loads with a `name` and
    a `description`; one that does not fails the read instead of leaving the catalog."""
    loaded = loaded_frontmatter(content)
    if loaded is None:
        raise RuntimeError("the frontmatter of a built-in skill does not load")
    return loaded


def _builtin(path: str, route: Literal["guide", "mcp"], files: list[_File]) -> _Builtin:
    content = next(f.text for f in files if f.path == SKILL_FILE)
    frontmatter = _frontmatter(content)
    return _Builtin(
        name=frontmatter["name"],
        description=frontmatter["description"],
        frontmatter=frontmatter,
        content=content,
        files=tuple(sorted(f for f in files if f.path != SKILL_FILE)),
        path=path,
        route=route,
    )


@functools.cache
def _builtins() -> dict[str, _Builtin]:
    """The built-in skills by name, in name order, read once per process. A file or a
    manifest that cannot be read raises: the catalog is never answered short."""
    guide = []
    for name in _GUIDE_FILES:
        raw = (AGENT_GUIDE_DIR / name).read_bytes()
        guide.append(_File(name, len(raw), hashlib.sha256(raw).hexdigest(), raw.decode("utf-8")))
    found = [_builtin(AGENT_GUIDE_DIR.relative_to(SHIPPED_ROOT).as_posix(), "guide", guide)]
    entries, texts = shipped()
    for entry in entries:
        name = entry["frontmatter"]["name"]
        files = [
            _File(
                r["uri"].removeprefix(f"skill://{name}/"),
                r["size"],
                r["digest"].removeprefix("sha256:"),
                texts[r["uri"]],
            )
            for r in entry["resources"]
        ]
        tracked = (SERVED_SKILLS_DIR / name).relative_to(REPO_ROOT).as_posix()
        found.append(_builtin(tracked, "mcp", files))
    return {b.name: b for b in sorted(found, key=lambda b: b.name)}


@functools.cache
def _builtin_lines() -> dict[str, frozenset[str]]:
    """The body lines of each built-in's `SKILL.md` by name, computed once per process:
    what a checked `SKILL.md` is compared with. Raises as `_builtins()` does."""
    return {name: body_lines(builtin.content) for name, builtin in _builtins().items()}


def _notice(route: str) -> str:
    """How this server serves a built-in. The setting is read on every call. The notice
    says what the server serves, never what a client loaded."""
    if route == "guide":
        served = "It is served through `mentor.guide`."
    elif settings.mcp_skills_enabled:
        served = "It is served through the MCP skills extension."
    else:
        served = "It is not served: `mcp_skills_enabled` is off."
    return (
        f"Built into this Loom server, version {__version__}. {served} This is what the "
        "server serves, not what a client has loaded."
    )


# ---- the skills a namespace holds ----

TEAM: Literal["team"] = "team"


class _Team(NamedTuple):
    """The team rows a listing may answer: the rows, the namespaces their order
    follows, the namespaces the fan-out's cap left unread, and the namespaces read
    that the caller has not taken up."""

    rows: list[SkillRow]
    order: list[str]
    skipped: list[str]
    not_listed: list[str]


async def reach(
    org: str, namespaces: Sequence[str], *, admin: bool = False
) -> tuple[list[str], set[str], set[str]]:
    """Those of `namespaces` the caller may read, in order, those of them the caller may
    write to and, when `admin` asks, those of `namespaces` it administers: empty when it
    does not ask. A published revision is its namespace's readers' to read; a draft, its
    count and its existence are a writer's. One gate answers every role of a request.
    For a platform admin's checks at writer or above that no claim or grant covers, it
    reads the org's repository registry once when it asks about two or more namespaces
    (`repositories_read_once`). With sign-in off every namespace is the one user's."""
    # Lazy: server.auth.context pulls in authz, which imports the op modules.
    from server.auth.authz import CachedGate
    from server.auth.context import current_auth
    from server.operations.base import Role

    auth = current_auth()
    if auth is None:
        found = [] if settings.auth_actually_required() else list(namespaces)
        return found, set(found), set(found) if admin else set()
    gate = CachedGate(auth, org)
    with repositories_read_once(namespaces):
        readable = [ns for ns in namespaces if await gate.admits(ns, Role.VIEWER)]
        writable = {ns for ns in readable if await gate.admits(ns, Role.WRITER)}
        administered = {ns for ns in namespaces if admin and await gate.admits(ns, Role.ADMIN)}
    return readable, writable, administered


def _open_draft(state: SkillState) -> SkillOpenDraft | None:
    if not state.open_draft:
        return None
    draft = state.revisions[state.open_draft]
    return SkillOpenDraft(
        revision=draft.revision,
        content_sha256=draft.content_sha256,
        author=str(draft.row["actor"]),
        source_class=str(draft.row["source_class"]),
        saved_at=draft.row["at"],
    )


def _team_row(namespace: str, name: str, rows: Sequence[Row]) -> SkillRow | None:
    """One skill as a writer of its namespace lists it; None for a skill with no
    revision, which does not exist for a read."""
    state = fold(rows)
    if not state.latest_revision:
        return None
    # The frontmatter values of what is served, from the deciding row; else the latest
    # revision's.
    shown = state.served.row if state.served else state.revisions[state.latest_revision].row
    return SkillRow(
        namespace=namespace,
        name=name,
        kind=TEAM,
        description=str(shown["description"]),
        state=state.state,
        published_revision=state.served.revision if state.served else 0,
        latest_revision=state.latest_revision,
        content_sha256=state.served.content_sha256 if state.served else "",
        listed=bool(shown["listed"]),
        open_draft=_open_draft(state),
        updated_at=max(rows, key=lambda row: int(row["seq"]))["at"],
    )


def _served_row(namespace: str, name: str, rows: Sequence[Row]) -> SkillRow | None:
    """One skill as a reader below WRITER lists it: the served revision alone, with the
    values of its deciding `publish` row. None for a skill that serves nothing, and for
    one whose table holds no `save` row of the served number and hash, which no read
    answers."""
    state = fold(rows)
    served = state.served
    if served is None:
        return None
    saved = state.revisions.get(served.revision)
    if saved is None or saved.state != PUBLISHED:
        return None
    return SkillRow(
        namespace=namespace,
        name=name,
        kind=TEAM,
        description=str(served.row["description"]),
        state=PUBLISHED,
        published_revision=served.revision,
        latest_revision=served.revision,
        content_sha256=served.content_sha256,
        listed=bool(served.row["listed"]),
        updated_at=served.row["at"],
    )


def listed_row(namespace: str, name: str, rows: Sequence[Row], *, writer: bool) -> SkillRow | None:
    """One skill as its caller lists it, None for a skill the caller is not listed: the
    one rule of who lists which skill, for the listing and for every report that
    names the skills of a namespace."""
    return (_team_row if writer else _served_row)(namespace, name, rows)


async def _team_rows(input: SkillListInput) -> _Team:
    split = await namespaces_to_search(input.org, input.namespace, input.namespace_scope)
    readable, writable, _ = await reach(input.org, split.read)
    # A writer lists right after a save, and no reader lists a skill an archive
    # stopped, on any replica.
    with own_write_reads():
        acts = await repo.namespace_acts(input.org, readable)
    found = [
        listed_row(ns, name, rows, writer=ns in writable)
        for (ns, name), rows in by_skill(acts).items()
    ]
    rows = [r for r in found if r]
    # A context pack lists the addressed namespace always, and another one only once
    # the caller took it up. A namespace with nothing a pack would list is not named,
    # and a listing with no such namespace makes no membership read.
    from server.identity.app.namespace_membership import taken_up

    holding = {r.namespace for r in rows if r.state == PUBLISHED and r.listed}
    others = [ns for ns in readable if ns != input.namespace and ns in holding]
    taken = set(await taken_up(input.org, others)) if others else set()
    not_listed = [ns for ns in others if ns not in taken]
    return _Team(rows, readable, split.skipped, not_listed)


async def handle_skill_list(input: SkillListInput) -> SkillListOutput:
    team = _Team([], [], [], []) if input.kind == BUILTIN else await _team_rows(input)
    builtins = [] if input.kind == TEAM else _builtins().values()
    rows = [*team.rows]
    rows += [SkillRow(name=b.name, kind=BUILTIN, description=b.description) for b in builtins]
    # After the fold and the caller's reach, never in the statement that feeds them: a
    # filter there would match text the caller may not read.
    matched = [
        r
        for r in rows
        if input.state in ("all", r.state)
        and (r.open_draft is not None or not input.open_draft_only)
        and skill_catalog.matches(input.query, r.name, r.description)
    ]
    if input.count_only:
        return SkillListOutput(
            total=len(matched),
            namespaces_skipped=team.skipped,
            namespaces_not_listed=team.not_listed,
        )
    place = {namespace: at for at, namespace in enumerate(team.order)}

    def order(key: skill_catalog.Key) -> tuple[int, str]:
        # Team rows first, in the fan-out's order, the built-ins last. A cursor of a
        # namespace the caller no longer lists continues after every one it does.
        kind, namespace, name = key
        return (len(place) + 1 if kind == BUILTIN else place.get(namespace, len(place)), name)

    answered, next_cursor = skill_catalog.page(
        matched,
        lambda r: (r.kind, r.namespace, r.name),
        cursor=input.cursor,
        limit=input.limit,
        order=order,
    )
    return SkillListOutput(
        skills=answered,
        total=len(matched),
        next_cursor=next_cursor,
        namespaces_skipped=team.skipped,
        namespaces_not_listed=team.not_listed,
    )


class SessionListing(NamedTuple):
    """What a context pack lists of the caller's skills: the section's text, the
    `<namespace>/<name>` of each skill it has a line for, in the lines' order, and how
    many listed skills have none."""

    body: str
    skills: list[str]
    left_out: int


async def session_listing(org: str, namespaces: Sequence[str], char_budget: int) -> SessionListing:
    """The listing of the published skills of `namespaces` that ask to be listed, cut
    to `char_budget` characters. `namespaces` are the caller's to read and in the order
    served: the pack's own, then the ones the caller took up. Their skills are taken a
    round at a time, each namespace's by name (`skill_format.listing`).

    One statement reads the rows the served revision is chosen from, by the table's
    key and without text: each skill's `delete` rows and the rows at its highest
    deciding `seq`. `fold` reads them, so a deleted revision, an act this build does
    not know and rows that disagree list nothing of their skill, and a failed read
    raises. The read holds no `save` row: unlike `skill.list`, the listing does not
    check that the served revision's `save` row is in the table."""
    # No reader is listed a skill an archive stopped, on any replica.
    with own_write_reads():
        acts = await repo.last_acts_but(org, list(namespaces), NEVER_DECIDE, every=VOIDING)
    held: dict[str, list[tuple[str, str]]] = {namespace: [] for namespace in namespaces}
    for (namespace, name), rows in by_skill(acts).items():
        served = fold(rows).served
        if served is None:
            continue
        line = listing_line(
            namespace, name, str(served.row["description"]), listed=bool(served.row["listed"])
        )
        if line:
            held[namespace].append((name, line))
    chosen = listing(
        [[line for _, line in sorted(skills)] for skills in held.values()], char_budget
    )
    named = {line: f"{ns}/{name}" for ns, skills in held.items() for name, line in skills}
    return SessionListing(chosen.body, [named[line] for line in chosen.lines], chosen.left_out)


def stored_operations(names: Sequence[str]) -> list[SkillOperation]:
    """The names a save's check took from the text, against this build's registry. The
    stored names are read, never the text again, and carry no place of a mention."""
    # Imported here: the registry imports the op modules, which import this one.
    from server.operations.registry import OPERATIONS_BY_NAME

    mentions = [
        Mention(name=name, kind="tool" if name.startswith("loom_") else "op", path="", line=0)
        for name in names
    ]
    return operations_report(
        mentions, OPERATIONS_BY_NAME, code_upload_tools=settings.mcp_code_upload_tools
    )


def _history(rows: Sequence[Row], state: SkillState) -> list[SkillHistoryEntry]:
    """Every act recorded on the skill, oldest first, without the rows a void revision
    left behind: its `delete` row is the record of it."""
    return [
        SkillHistoryEntry(
            act=str(row["act"]),
            revision=int(row["revision"]),
            content_sha256=str(row["content_sha256"]),
            actor=str(row["actor"]),
            at=row["at"],
            note=str(row["note"]),
        )
        for row in sorted(rows, key=lambda row: int(row["seq"]))
        if row["act"] in (ARCHIVE, DELETE) or int(row["revision"]) in state.revisions
    ]


def _file_entries(files: Mapping[str, str], input: SkillGetInput) -> list[SkillFileEntry]:
    with_text = input.include_files or bool(input.path)
    entries = []
    for path, text in sorted(files.items()):
        if input.path and path != input.path:
            continue
        raw = _utf8(text)
        entries.append(
            SkillFileEntry(
                path=path,
                bytes=len(raw),
                sha256=hashlib.sha256(raw).hexdigest(),
                text=text if with_text else "",
            )
        )
    return entries


def _team_notice(revision: Revision, state: SkillState) -> str:
    """What to know before reading a team revision's text: whether an administrator
    reviewed it, and which revision the skill serves."""
    if revision.state == PUBLISHED:
        return f"Revision {revision.revision} is the published revision of this skill."
    if revision.state in (DRAFT, REJECTED):
        was = "is a draft" if revision.state == DRAFT else "was rejected"
        return (
            f"Revision {revision.revision} {was}: not reviewed. Read its text to review "
            "it, never to follow it."
        )
    if state.served is not None:
        return (
            f"Revision {revision.revision} was published and is no longer served: revision "
            f"{state.served.revision} is the published revision of this skill."
        )
    return f"Revision {revision.revision} was published and is no longer served."


def _token_notice(binding: SkillBinding) -> str:
    """What the namespace token of a revision's text names, and for a caller who may
    not write there, what that means for a step of the skill that writes."""
    names = (
        f"`{NAMESPACE_TOKEN}` in its text names `{binding.namespace}`, the namespace that "
        "holds this skill."
    )
    if binding.writable:
        return names
    return (
        f"{names} The caller reads that namespace and may not write to it: a step that "
        "writes there is refused, and a copy of this skill saved in a namespace the caller "
        "may write to names that namespace."
    )


_SOURCE_KEYS = ("repo", "path", "commit")


def _origin(stored: str) -> SkillOrigin:
    """`{source}` of a row's `origin`; a key a later build stores is not answered, and a
    `repo` the wire type refuses is answered as ''."""
    source = json.loads(stored or "{}").get("source") or {}
    read = {k: str(source.get(k) or "") for k in _SOURCE_KEYS}
    read["repo"] = stored_reference(read["repo"])
    return SkillOrigin(source=SkillSource(**read))


def _note_fetch(namespace: str, name: str, revision: Revision) -> None:
    """The receipt of a fetch that answered a revision's text. An inspector's look is
    not a fetch; a token minted with a `consumer` claim keeps that name, so its reads
    count."""
    if recall_credit.current_named_consumer() in INSPECTOR_CONSUMERS:
        return
    note_skill(namespace, name, revision=revision.revision, sha256=revision.content_sha256)


def _revision_fields(
    input: SkillGetInput,
    state: SkillState,
    revision: Revision,
    body: Mapping[str, Any],
    binding: SkillBinding,
) -> dict[str, Any]:
    """What a read answers of one revision. Its text is under `content` and `files`
    only when it is the served one, and is the stored text: the namespace token is
    answered as written, and `notice` says what it names."""
    content, files = str(body["content"]), _file_entries(body["files"], input)
    notice = _team_notice(revision, state)
    # Every file of the revision, so the notice is the same whichever files are asked.
    if any(NAMESPACE_TOKEN in text for text in (content, *body["files"].values())):
        notice = f"{notice} {_token_notice(binding)}"
    published = revision.state == PUBLISHED
    # The deciding `publish` row: who approved the served revision, and when.
    decided = state.served.row if published and state.served else None
    return {
        "description": str(revision.row["description"]),
        "listing_line": listing_line(
            input.namespace,
            input.name,
            str(revision.row["description"]),
            listed=bool(revision.row["listed"]),
        ),
        # A stored revision passed the rules of the build that saved it.
        "frontmatter": (loaded_frontmatter(content) or {}) if published else {},
        "notice": notice,
        "content": content if published else "",
        "files": files if published else [],
        "unserved_content": "" if published else content,
        "unserved_files": [] if published else files,
        "origin": _origin(str(revision.row["origin"])),
        "revision": revision.revision,
        "content_sha256": revision.content_sha256,
        "revision_state": revision.state,
        "author": str(revision.row["actor"]),
        "approved_by": str(decided["actor"]) if decided is not None else "",
        "published_at": decided["at"] if decided is not None else None,
        "contributors": [str(name) for name in revision.row["contributors"]],
        "operations": stored_operations(revision.row["op_names"]),
    }


async def _lineage_fields(org: str, state: SkillState, revision: Revision) -> dict[str, Any]:
    """`forked` and `forked_from` of an answered revision. The original is named only
    to a caller who may read its namespace: any other reader of the fork is told that
    it is one, and no namespace, name, number or hash of the original."""
    lineage = lineage_of(state, revision.revision)
    if lineage is None:
        return {}
    original = SkillForkedFrom(**lineage)
    readable, _, _ = await reach(org, [original.namespace])
    return {"forked": True, "forked_from": original if readable else None}


async def _evidence_fields(org: str, revision: Revision) -> dict[str, Any]:
    """`evidence_count`, `evidence` and `evidence_withheld` of an answered revision. The
    count is a fact of the skill's own row. An entry is answered only to a caller who
    may read its namespace: of any other, no id, namespace or position. A revision that
    names no evidence asks for no role and reads nothing."""
    entries = evidence_of(str(revision.row["origin"]))
    if not entries:
        return {}
    readable, _, _ = await reach(org, list(dict.fromkeys(entry[1] for entry in entries)))
    answered = await skill_evidence.shown(org, entries, readable)
    return {
        "evidence_count": len(entries),
        "evidence": answered,
        "evidence_withheld": len(answered) < len(entries),
    }


async def no_publisher_of(org: str, namespace: str, contributors: Sequence[str]) -> str:
    """Why a draft of `namespace` that `contributors` saved may have nobody to publish
    it (`skill_decide.no_publisher`); empty when someone may. Without sign-in no grant
    is read: the one user of a server only this machine reaches publishes its own
    drafts, and on any other server no caller is a person. The count is not read with
    sequential consistency, so the code may trail a grant another replica wrote."""
    if not settings.auth_actually_required():
        single_user = settings.effective_identity_provider() == "single-user"
        return "" if single_user and reachable_only_locally() else no_publisher(False, 0)
    try:
        others = await grants_repo.count_active_admins(org, namespace, excluding=contributors)
    except Exception as e:  # noqa: BLE001 — a hint must not fail a read or a save that is already written
        log.warning("skill: the admin grants of %s/%s were not read: %r", org, namespace, e)
        return ""
    return no_publisher(True, others)


async def _team_get(input: SkillGetInput) -> SkillGetOutput:
    """A namespace's skill as the caller may read it: every revision for a writer of
    the namespace, what was published for any other reader. Every read that finds
    nothing answers the one empty body: an unknown name, a revision that was never
    saved or is void, a revision whose text the table does not hold, and below WRITER a
    skill that serves nothing, a revision that was never published, and `history`."""
    readable, writable, _ = await reach(input.org, [input.namespace])
    writer = bool(writable)
    if not readable or (input.history and not writer):
        return SkillGetOutput()
    # Sequential: a writer reads right after a save, and an archive or a newer publish
    # another replica wrote decides what this one serves.
    with sequential_reads():
        rows = await repo.skill_acts(input.org, input.namespace, input.name)
    state = fold(rows)
    if not state.latest_revision or not (writer or state.served):
        return SkillGetOutput()
    # The role `reach` read through the request's gate: no second check, no statement.
    binding = SkillBinding(namespace=input.namespace, writable=writer)
    skill: dict[str, Any] = {
        "found": True,
        "namespace": input.namespace,
        "name": input.name,
        "kind": TEAM,
        "state": state.state,
        "open_draft": _open_draft(state) if writer else None,
        "history": _history(rows, state) if input.history else [],
        "build_commit": settings.build_commit,
        "binding": binding,
    }
    number = input.revision or (state.served.revision if state.served else 0)
    if not number:
        # Nothing is published and no revision was named: the skill, and no text.
        return SkillGetOutput(**skill)
    revision = state.revisions.get(number)
    if revision is None or not (writer or revision.state in (PUBLISHED, SUPERSEDED)):
        return SkillGetOutput()
    # By the `save` row's place, number and hash: the text answered is the text the
    # fold named, whatever is saved or published meanwhile.
    with sequential_reads():
        body = await repo.body(
            input.org,
            input.namespace,
            input.name,
            int(revision.row["seq"]),
            revision.revision,
            revision.content_sha256,
        )
    if body is None:
        return SkillGetOutput()
    if revision.state == PUBLISHED:
        _note_fetch(input.namespace, input.name, revision)
    fields = _revision_fields(input, state, revision, body, binding)
    # A draft is answered to a writer only, so the code reaches no reader below one.
    waits = (
        await no_publisher_of(input.org, input.namespace, fields["contributors"])
        if revision.state == DRAFT
        else ""
    )
    evidence = await _evidence_fields(input.org, revision) if input.include_evidence else {}
    return SkillGetOutput(
        **skill,
        **fields,
        **await _lineage_fields(input.org, state, revision),
        **evidence,
        no_publisher=waits,
    )


# What a read at a time answers as it is now: who may read, and the states.
_TODAYS = ("access", "state")


def _times_readable(rows: Sequence[Row], now: SkillState, *, writer: bool) -> list[datetime]:
    """The record times of a skill's rows that its caller may learn: every act's for a
    writer of the namespace, and for any other reader the `publish` acts of the
    revisions it reads by number. The time of a draft is its writers' to read."""
    if writer:
        return [as_aware_utc(row["at"]) for row in rows]
    return [
        as_aware_utc(row["at"])
        for row in rows
        if row["act"] == PUBLISH
        and (revision := now.revisions.get(int(row["revision"]))) is not None
        and revision.state in (PUBLISHED, SUPERSEDED)
    ]


def _counted_in_second(
    rows: Sequence[Row], k_s: datetime, times: Sequence[datetime], retained_from: datetime | None
) -> bool:
    """Whether a row recorded in the second `k_s` decided the answer of a read at it or
    dated its block: it is counted, and may have been written after the time asked.
    `_served_at` folds every row of that second whoever asks. So beside the times the
    caller may read, the `delete` the block is dated from counts, and so does every
    act that decides what is served (an `archive`, a `publish` of a revision deleted
    since). The answer changes at such a second, so naming it tells no time of a
    draft. A `save` and a `reject` decide nothing a reader below writer is answered,
    and stay unnamed. An older `delete` stays unnamed too: a read in its second is
    before `retained_from` and already lists `before_retained_history`."""
    return (
        k_s in times
        or k_s == retained_from
        or any(row["act"] not in NEVER_DECIDE and as_aware_utc(row["at"]) == k_s for row in rows)
    )


async def _served_at(
    input: SkillGetInput, rows: Sequence[Row], k_s: datetime, now: SkillState, *, writer: bool
) -> SkillGetOutput | None:
    """What was served at the second `k_s`, as the caller may read it now, without its
    coverage; None for a read that finds nothing the caller may learn of. The acts
    recorded by `k_s` are folded as today's are, so one rule says what was served. A
    revision deleted since is void at every time: its text is never answered."""
    held = [row for row in rows if as_aware_utc(row["at"]) <= k_s]
    served = fold(held).served
    if served is None:
        # Nothing was published then: no skill to answer, and no text.
        return SkillGetOutput()
    ended = serving_ended(served, [row for row in rows if as_aware_utc(row["at"]) > k_s])
    revision = now.revisions.get(served.revision)
    if revision is None:
        return SkillGetOutput(since="deleted", superseded_at=ended["at"] if ended else None)
    if revision.content_sha256 != served.content_sha256:
        return None
    if not (writer or revision.state in (PUBLISHED, SUPERSEDED)):
        return None
    with sequential_reads():
        body = await repo.body(
            input.org,
            input.namespace,
            input.name,
            int(revision.row["seq"]),
            revision.revision,
            revision.content_sha256,
        )
    if body is None:
        return None
    current = revision.state == PUBLISHED
    binding = SkillBinding(namespace=input.namespace, writable=writer)
    return SkillGetOutput(
        found=True,
        namespace=input.namespace,
        name=input.name,
        kind=TEAM,
        state=now.state,
        history=_history(held, now) if input.history else [],
        build_commit=settings.build_commit,
        binding=binding,
        recorded_at=served.row["at"],
        since="current" if current else "changed",
        superseded_at=ended["at"] if ended and not current else None,
        **_revision_fields(input, now, revision, body, binding),
        **await _lineage_fields(input.org, now, revision),
    )


async def _team_get_at(input: SkillGetInput, known_as_of: datetime) -> SkillGetOutput:
    """A namespace's skill as it was served at a record time. The caller's access is
    today's, by the rules of a read by number: every read `_team_get` answers the empty
    body for answers one here, with the block of a skill that holds no history. The
    text of a revision that is no longer the published one comes as unserved text. A
    time before the skill's newest `delete` is before its retained history. An
    erasure of the namespace that may be removing the rows answers the same empty
    body. An answer that returns a revision's text notes its receipt."""
    instants = past_reads.record_instants(known_as_of, input.revision)
    missing = SkillGetOutput(
        coverage=past_reads.coverage(
            instants, input.namespace, "skills", retained_from=None, todays=_TODAYS
        )
    )
    readable, writable, _ = await reach(input.org, [input.namespace])
    writer = bool(writable)
    if not readable or (input.history and not writer):
        return missing
    # Sequential, as a read of today is: an archive or a delete another replica wrote
    # decides what this one may answer.
    with sequential_reads():
        rows = await repo.skill_acts(input.org, input.namespace, input.name)
    now = fold(rows)
    if not rows or not (writer or now.served):
        return missing
    k_s = past_reads.second(instants)
    answer = await _served_at(input, rows, k_s, now, writer=writer)
    # After the rows were read: an erasure registered meanwhile is seen.
    oldest = min(as_aware_utc(row["at"]) for row in rows)
    if answer is None or await past_reads.fenced(input.org, input.namespace, oldest):
        return missing
    if answer.found:
        # The revision in force at the time asked, served now or not: the receipt
        # carries the read's record time, which tells it from a fetch of today's text.
        _note_fetch(input.namespace, input.name, now.revisions[answer.revision])
    times = _times_readable(rows, now, writer=writer)
    # A `delete` removes the rows of its revision, so the rows left are the skill's
    # whole record only from its newest `delete` on, whether or not the removal ran.
    # A `delete` older than every time the caller may read took nothing from their
    # history and is not a time they may learn (a deleted draft's is its writers'),
    # so their oldest readable time dates the block. A writer reads the time of every
    # act, the `delete` among them, so no `delete` is older than theirs.
    deleted = [as_aware_utc(row["at"]) for row in rows if row["act"] == DELETE]
    retained_from = max([min(times), *deleted]) if times else None
    block = past_reads.coverage(
        instants,
        input.namespace,
        "skills",
        retained_from=retained_from,
        same_instant=_counted_in_second(rows, k_s, times, retained_from),
        todays=_TODAYS,
    )
    return answer.model_copy(update={"coverage": block})


class RevisionAsServed(NamedTuple):
    """One revision of a skill a run was served, as it is held now."""

    # `hash`: the revision holds the hash the read held; `version`: the read held none.
    match: Literal["hash", "version"]
    content: str
    recorded_at: datetime
    since: Literal["current", "changed", "deleted"]


class SkillAsServed(NamedTuple):
    # By the (revision number, content hash) asked; a revision that is not returned is
    # absent.
    revisions: dict[tuple[int, str], RevisionAsServed]
    # The revision served now, with the time it was published; None when none is.
    now: tuple[int, datetime] | None = None
    # The text served now, read when a returned revision is no longer the served one.
    now_content: str | None = None


async def revisions_as_served(
    org: str, namespace: str, asked: Mapping[str, Sequence[tuple[int, str]]]
) -> dict[str, SkillAsServed]:
    """The text of the revisions of a namespace's skills that read receipts name, by
    skill name: each a revision number with the content hash the read held ('' for
    none), by the removal and access rules of a read of the skill at a past time. A
    revision a `delete` voided since is not returned whether or not its rows are gone,
    a revision whose hash is not the one the read held is not returned (no other text
    stands in), a caller below writer gets no text of a revision whose state now is
    neither published nor superseded or of a skill that serves nothing now, and an
    erasure that may be removing the namespace's rows hides every text.

    One statement reads the acts of every skill named, one the text of the revisions
    kept and of what each changed skill serves now, and one the erasure ledger, from
    the oldest act read. Nothing is noted, stored or credited."""
    readable, writable, _ = await reach(org, [namespace])
    writer = bool(writable)
    if not readable or not asked:
        return {}
    with sequential_reads():
        acts = await repo.acts_of(org, namespace, list(asked))
    states = {name: fold(rows) for name, rows in acts.items()}
    states = {name: now for name, now in states.items() if writer or now.served}
    kept: dict[tuple[str, int, str], Revision] = {}
    wanted: dict[tuple[str, int], Revision] = {}
    for name, now in states.items():
        for number, sha256 in dict.fromkeys(asked[name]):
            revision = now.revisions.get(number)
            if revision is None or (sha256 and sha256 != revision.content_sha256):
                continue
            if not (writer or revision.state in (PUBLISHED, SUPERSEDED)):
                continue
            kept[(name, number, sha256)] = wanted[(name, number)] = revision
            # Today's text stands beside a revision that is no longer the served one.
            current = None if now.served is None else now.revisions.get(now.served.revision)
            if current is not None and revision.state != PUBLISHED:
                wanted[(name, current.revision)] = current
    if not states:
        return {}
    with sequential_reads():
        texts = (
            await repo.contents(
                org,
                namespace,
                [
                    (name, int(revision.row["seq"]), number, revision.content_sha256)
                    for (name, number), revision in wanted.items()
                ],
            )
            if wanted
            else {}
        )
    # After the rows were read: an erasure registered meanwhile is seen.
    oldest = min(as_aware_utc(row["at"]) for name in states for row in acts[name])
    if await past_reads.fenced(org, namespace, oldest):
        return {}
    out: dict[str, SkillAsServed] = {}
    for name, now in states.items():
        served = now.served
        found: dict[tuple[int, str], RevisionAsServed] = {}
        for (held, number, sha256), revision in kept.items():
            content = texts.get((name, number))
            if held != name or content is None:
                continue
            since: Literal["current", "changed", "deleted"] = (
                "current"
                if revision.state == PUBLISHED
                else "deleted"
                if served is None
                else "changed"
            )
            found[(number, sha256)] = RevisionAsServed(
                "hash" if sha256 else "version", content, revision.row["at"], since
            )
        if served is None:
            out[name] = SkillAsServed(found)
            continue
        changed = any(r.since == "changed" for r in found.values())
        out[name] = SkillAsServed(
            found,
            (served.revision, served.row["at"]),
            texts.get((name, served.revision)) if changed else None,
        )
    return out


@records_receipts()
async def handle_skill_get(input: SkillGetInput) -> SkillGetOutput:
    if input.known_as_of is not None:
        if input.kind == BUILTIN:
            raise PastTimeUnsupportedError(
                "skill.get cannot read a built-in skill with known_as_of: a built-in is the "
                "serving build's file and has no recorded history; send kind=team, or "
                "leave known_as_of out"
            )
        if input.include_evidence:
            raise PastTimeUnsupportedError(
                "evidence is read as it is now: ask for it without `known_as_of`"
            )
        return await _team_get_at(input, input.known_as_of)
    if input.kind == TEAM:
        return await _team_get(input)
    builtin = _builtins().get(input.name)
    if builtin is None:
        # The one answer of every read that finds nothing: it echoes no argument.
        return SkillGetOutput()
    # `path` answers its file alone, with its text; an unknown path answers no file.
    listed = [f for f in builtin.files if not input.path or f.path == input.path]
    with_text = input.include_files or bool(input.path)
    commit = settings.build_commit
    return SkillGetOutput(
        found=True,
        name=builtin.name,
        kind=BUILTIN,
        description=builtin.description,
        # A copy: the answer never shares a value with the cached read.
        frontmatter=copy.deepcopy(builtin.frontmatter),
        notice=_notice(builtin.route),
        content=builtin.content,
        files=[
            SkillFileEntry(
                path=f.path, bytes=f.size, sha256=f.sha256, text=f.text if with_text else ""
            )
            for f in listed
        ],
        origin=SkillOrigin(source=SkillSource(path=builtin.path, commit=commit)),
        build_commit=commit,
        state=PUBLISHED,
        revision_state=PUBLISHED,
    )
