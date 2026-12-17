"""memory.instructions_sync: record which memories a repository's instruction files carry.

A client reads the markers in the loaded files of the repository's default branch and sends
them with the commit they were read at. Per namespace the token writes, the server applies a
commit only when it is newer than that namespace's watermark (its `synced` row): a marker it
finds becomes `present`, a stored `present` or `kept` ref whose marker is gone becomes
`declined`, and the watermark moves. Declines, kept marks and undone declines a review sends
apply whatever the commit. Every ref write takes the version `max(now_ms, stored + 1)`, so a
later write always wins, whatever the commit dates say. A watermark row's version is its
commit time in milliseconds, so of two overlapping syncs the newer commit's watermark wins.

A marker resolves against the stored refs of every namespace of the repository first; only
a marker no ref knows is looked up in `loom.memory`, in the namespaces the call writes. A
memory in a namespace the token cannot write never resolves: it answers as a random marker
does, and only `unwritable_namespaces` may name its namespace to a token that reads it.
"""

from __future__ import annotations

import asyncio
import re
import time
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import replace

from server.auth.authz import row_reach
from server.auth.fail_closed import note_answered_unverified
from server.code.domain.index.remote import repo_tag, stored_reference
from server.core.errors import ValidationError
from server.identity.app.request_scope import request_narrowed, request_scope
from server.memory.api.models_instructions import (
    InstructionMarker,
    InstructionRef,
    InstructionsSyncInput,
    InstructionsSyncOutput,
)
from server.memory.app import instruction_hide
from server.memory.domain.instruction_lines import NIL_ID, id12, loaded_path, uuid_prefix
from server.memory.store import instructions as store
from server.memory.store.instructions import LocateTooBroad, MemoryRef, RefRow
from server.memory.store.reads import guidance_heads
from server.observability import degradations
from server.operations.base import Role

_SYNC = "memory.instructions_sync"
# Optional and taken-up namespaces are added while fewer than this many are listed.
TAKEN_UP_FILL = 4
# How long the taken-up read may take.
_TAKEN_UP_SECONDS = 0.5  # not a setting: the bound of an additive read
# The namespaces the token writes that a sync naming none records in.
# not a setting: the wire promises at most 16 when `namespaces` is empty
MAX_DEFAULT_NAMESPACES = 16
# not a setting: `unwritable_namespaces` holds at most 4 on the wire
MAX_UNWRITABLE = 4
# A commit time further ahead of the server's clock is refused: a wrong clock would
# otherwise stop every later sync of the repository.
# not a setting: the wire model's `committed_at` promises a day
FUTURE_SLACK_S = 86_400

_REPO_TAG = re.compile(r"^repo:[0-9a-f]{10}$")
# The ref columns a sync compares: a row equal in all of them is not written again.
_COMPARED = ("state", "content_sha8", "path", "declined_sha8", "loaded_by")

Key = tuple[str, str]  # (namespace, memory_id)


def normalise_repo(repo: str) -> str:
    """The repository's `repo:<10 hex>` tag: `repo` itself when it is one, else the tag of
    `repo` as a remote URL. Refused (422) when it names no repository; the refusal never
    repeats the value, which may hold a credential."""
    if _REPO_TAG.match(repo):
        return repo
    tag = repo_tag(repo)
    if not _REPO_TAG.match(tag):
        raise ValidationError("repo: send the repository's repo:<id> tag or its remote URL")
    return tag


async def _reaches(org: str, namespace: str, role: Role) -> bool:
    """`row_reach`, failing closed: a refusal that could not be verified is noted and
    answers False."""
    verdict = await row_reach(org, namespace, role)
    if verdict is None:
        note_answered_unverified()
    return bool(verdict)


async def resolve_namespaces(
    org: str,
    named: Sequence[str],
    *,
    optional: Sequence[str] = (),
    include_taken_up: bool,
    role: Role,
    op: str,
) -> tuple[list[str], list[str], list[str]]:
    """(reached, refused, skipped). Each named namespace, in order, is reached at `role` or
    refused. Then, while fewer than `TAKEN_UP_FILL` are reached, each `optional` namespace,
    and with `include_taken_up` and a request not narrowed to one user, each memory namespace
    the caller took up: reached at `role`, or skipped. `skipped` keeps the order tried."""
    reached: list[str] = []
    refused: list[str] = []
    skipped: list[str] = []
    for ns in dict.fromkeys(named):
        (reached if await _reaches(org, ns, role) else refused).append(ns)

    async def add_reached(candidates: Iterable[str]) -> None:
        for ns in candidates:
            if len(reached) >= TAKEN_UP_FILL:
                return
            if ns not in reached and ns not in refused and ns not in skipped:
                (reached if await _reaches(org, ns, role) else skipped).append(ns)

    await add_reached(optional)
    if include_taken_up and reached and not request_narrowed():
        await add_reached(await _taken_up(org, reached[0], op=op))
    return reached, refused, skipped


async def _taken_up(org: str, home: str, *, op: str) -> list[str]:
    """The memory namespaces the caller took up; none when the read fails or runs past
    `_TAKEN_UP_SECONDS`, as memory.for_file reads them."""
    from server.identity.app.namespace_membership import taken_up_memory_namespaces

    try:
        return await asyncio.wait_for(taken_up_memory_namespaces(org, home), _TAKEN_UP_SECONDS)
    except Exception as e:  # noqa: BLE001 — taken-up namespaces only add to the named ones
        degradations.partial(op, "taken_up_unread", e)
        return []


async def _readable(org: str, names: Sequence[str], *, limit: int) -> list[str]:
    """The first `limit` of `names` the token may read, in order; only the first
    `MAX_DEFAULT_NAMESPACES` of `names` are asked. A check that cannot be verified counts as
    not readable."""
    found: list[str] = []
    for ns in names[:MAX_DEFAULT_NAMESPACES]:
        if await _reaches(org, ns, Role.VIEWER):
            found.append(ns)
            if len(found) == limit:
                break
    return found


async def _sync_namespaces(
    input: InstructionsSyncInput,
) -> tuple[list[str] | None, list[str], list[str]]:
    """(written, refused, skipped): the named namespaces as `resolve_namespaces` reaches them
    at WRITER; without names, those the token writes but the soft-deleted ones (a call that
    names none never lands in one), or None past `MAX_DEFAULT_NAMESPACES`."""
    if input.namespaces:
        return await resolve_namespaces(
            input.org,
            input.namespaces,
            optional=input.optional_namespaces,
            include_taken_up=input.include_taken_up,
            role=Role.WRITER,
            op=_SYNC,
        )
    from server.auth.context import resolve_my_namespaces
    from server.identity.app import namespace_kinds

    deleted = await namespace_kinds.deleted(input.org)
    written: list[str] = []
    for ns in await resolve_my_namespaces(input.org):
        if ns not in deleted and await _reaches(input.org, ns, Role.WRITER):
            written.append(ns)
            if len(written) > MAX_DEFAULT_NAMESPACES:
                return None, [], []
    return written, [], []


class _Refs:
    """The repository's stored refs, found by the 12 hex digits a marker names."""

    def __init__(self, stored: dict[Key, RefRow], namespaces: Sequence[str]) -> None:
        self.stored = stored
        self.namespaces = frozenset(namespaces)
        # The refs of the namespaces this call writes.
        self.mine = {key: r for key, r in stored.items() if key[0] in self.namespaces}
        self._by_id12: dict[str, list[RefRow]] = defaultdict(list)
        for r in stored.values():
            if r.memory_id != NIL_ID:
                self._by_id12[id12(r.memory_id)].append(r)

    def anywhere(self, id12_: str) -> list[RefRow]:
        """The refs of every namespace whose memory id starts with `id12_`."""
        return self._by_id12.get(id12_, [])

    def one_mine(self, id12_: str) -> RefRow | None:
        """The one ref of a namespace this call writes whose memory id starts with `id12_`;
        None for none or several."""
        mine = [r for r in self.anywhere(id12_) if r.namespace in self.namespaces]
        return mine[0] if len(mine) == 1 else None

    def watermark(self, namespace: str) -> int:
        """The newest default-branch commit time applied in `namespace`; 0 for none."""
        row = self.stored.get((namespace, NIL_ID))
        return row.committed_at if row else 0


async def _resolve(org: str, tag: str, refs: _Refs, id12s: Iterable[str]) -> dict[str, RefRow]:
    """id12 → the memory it names in a namespace this call writes. From the stored refs
    when exactly one of those namespaces holds a ref of it; unmatched with no statement when
    the refs of it sit elsewhere or in several; one locate for the rest."""
    resolved: dict[str, RefRow] = {}
    unknown: list[str] = []
    for p in dict.fromkeys(id12s):
        if not refs.anywhere(p):
            unknown.append(p)
        elif (ref := refs.one_mine(p)) is not None:
            resolved[p] = ref
    if unknown:
        resolved |= await _locate(org, tag, sorted(refs.namespaces), unknown)
    return resolved


async def _locate(org: str, tag: str, namespaces: list[str], id12s: list[str]) -> dict[str, RefRow]:
    """id12 → the memory it names, for the prefixes exactly one key of `namespaces` holds
    whose head is live, active and still tagged for the repository. None when the locate
    passes its row ceiling: those markers stay unmatched, and the call carries on."""
    try:
        located = await store.locate_repo_keys(
            org, namespaces, tag, scope=request_scope(), prefixes=[uuid_prefix(p) for p in id12s]
        )
    except LocateTooBroad as e:
        degradations.partial(_SYNC, "locate_too_broad", e)
        return {}
    keys = {(org, r.namespace, r.agent, r.user_id, r.session_id, r.memory_key): r for r in located}
    heads = await guidance_heads(list(keys))
    hits: dict[str, list[RefRow]] = defaultdict(list)
    for key, r in keys.items():
        head = heads.get(key)
        if (
            head is not None
            and head.get("tombstoned_at") is None
            and str(head.get("memory_id")) == r.memory_id
            and head.get("status") == "active"
            and tag in (head.get("tags") or ())
        ):
            hits[id12(r.memory_id)].append(
                RefRow(
                    namespace=r.namespace,
                    memory_id=r.memory_id,
                    agent=r.agent,
                    user_id=r.user_id,
                    session_id=r.session_id,
                    memory_key=r.memory_key,
                )
            )
    return {p: found[0] for p, found in hits.items() if len(found) == 1}


class _Writes:
    """The rows one sync writes: one per key, the last write of a key wins. Each names the
    count of the answer it adds to. A ref takes a version above its stored row's; a
    watermark row takes its commit time in milliseconds, so whichever of two overlapping
    syncs lands last, the newer commit's watermark is the one `FINAL` keeps (a namespace
    applies only a commit newer than its watermark, so that version always rises)."""

    def __init__(self, stored: dict[Key, RefRow]) -> None:
        self._stored = stored
        self._now_ms = int(time.time() * 1000)
        self._rows: dict[Key, RefRow] = {}
        self._counts: dict[Key, str] = {}

    def current(self, key: Key) -> RefRow | None:
        """The key's newest row: written by this call, else stored."""
        return self._rows.get(key) or self._stored.get(key)

    def put(self, row: RefRow, count: str) -> None:
        stored = self._stored.get(row.key)
        if row.memory_id == NIL_ID:
            version = row.committed_at * 1000
        else:
            version = max(self._now_ms, stored.version + 1 if stored else 0)
        # A stored name is written as the wire type reads it, as a sent one is: one the
        # type refuses is written as ''.
        self._rows[row.key] = replace(
            row, version=version, repo_name=stored_reference(row.repo_name)
        )
        self._counts[row.key] = count

    def changed(self) -> list[RefRow]:
        """The rows to insert: every watermark row, and each other row that differs from its
        stored one in a compared column."""
        out = []
        for key, row in self._rows.items():
            old = self._stored.get(key)
            if (
                key[1] == NIL_ID
                or old is None
                or any(getattr(old, c) != getattr(row, c) for c in _COMPARED)
            ):
                out.append(row)
        return out

    def counts(self, rows: Iterable[RefRow]) -> Counter[str]:
        return Counter(self._counts[r.key] for r in rows if r.memory_id != NIL_ID)


def _row(
    hit: RefRow,
    *,
    state: str,
    sha8: str,
    path: str,
    carry: RefRow | None,
    input: InstructionsSyncInput,
    at_commit: bool,
    loaded_by: tuple[str, ...] | None = None,
) -> RefRow:
    """A ref of the memory `hit` names at hash `sha8` (the marker's, never the memory's).
    From `carry`, the key's newest row, it keeps `declined_sha8`, and `loaded_by`, the path
    and the repository's name unless given. A carried decline at another hash stays declined
    beside a present or kept row: a rewrite declined before its older line was ever synced
    stays declined once that line is."""
    declined_sha8 = carry.declined_sha8 if carry else ""
    if (
        carry is not None
        and carry.state == "declined"
        and carry.content_sha8
        and state in ("present", "kept")
        and sha8 != carry.content_sha8
    ):
        declined_sha8 = carry.declined_sha8 or carry.content_sha8
    if loaded_by is None:
        loaded_by = carry.loaded_by if carry else ()
    return RefRow(
        namespace=hit.namespace,
        memory_id=hit.memory_id,
        agent=hit.agent,
        user_id=hit.user_id,
        session_id=hit.session_id,
        memory_key=hit.memory_key,
        repo_name=input.repo_name or (carry.repo_name if carry else ""),
        path=path or (carry.path if carry else ""),
        content_sha8=sha8,
        state=state,
        declined_sha8=declined_sha8,
        loaded_by=loaded_by,
        commit=input.commit if at_commit else "",
        committed_at=input.committed_at if at_commit else 0,
    )


def _watermark_row(namespace: str, input: InstructionsSyncInput) -> RefRow:
    return RefRow(
        namespace=namespace,
        memory_id=NIL_ID,
        repo_name=input.repo_name,
        state="synced",
        commit=input.commit,
        committed_at=input.committed_at,
    )


async def handle_instructions_sync(input: InstructionsSyncInput) -> InstructionsSyncOutput:
    tag = normalise_repo(input.repo)
    repo_id = tag.removeprefix("repo:")
    if input.committed_at > int(time.time()) + FUTURE_SLACK_S:
        raise ValidationError("commit time is in the future")
    namespaces, refused, skipped = await _sync_namespaces(input)
    if namespaces is None:
        return InstructionsSyncOutput(reason="too_many_namespaces")
    if not namespaces:
        if readable := await _readable(input.org, refused, limit=1):
            return InstructionsSyncOutput(reason="not_writable", refused_namespace=readable[0])
        return InstructionsSyncOutput(reason="no_namespace")

    refs = _Refs(await store.refs_for_repo(input.org, repo_id), namespaces)
    applies = {ns for ns in namespaces if input.commit and input.committed_at > refs.watermark(ns)}
    loaded = [m for m in input.markers if loaded_path(m.path)]
    # Markers count only where a namespace's watermark is older than the commit.
    markers = loaded if applies else []
    reviewed = [*input.declined, *input.kept]
    resolved = await _resolve(input.org, tag, refs, (m.id12 for m in [*markers, *reviewed]))

    writes = _Writes(refs.mine)
    _apply_markers(writes, refs, resolved, markers, applies, input)
    _apply_reviews(writes, resolved, input)
    missed_ids = _apply_undeclines(writes, refs, input.undeclined)
    rows = writes.changed()
    if rows:
        await store.insert_refs(input.org, repo_id, rows)
        instruction_hide.forget(input.org)

    missed_markers = [m for m in markers if m.id12 not in resolved]
    missed_reviewed = [m for m in reviewed if m.id12 not in resolved]
    # The loaded markers no namespace of this call resolves, whether or not it applied the
    # commit: with nothing applied, a marker with no single ref here stands in for one,
    # at no statement.
    unresolved = missed_markers if applies else [m for m in loaded if refs.one_mine(m.id12) is None]
    unwritable = await _unwritable(
        input,
        tag,
        [*refused, *skipped],
        refs,
        markers=[m.id12 for m in unresolved],
        reviewed=[m.id12 for m in missed_reviewed],
        undeclined=missed_ids,
    )
    counts = writes.counts(rows)
    outside_loaded = len(input.markers) - len(loaded) if applies else 0
    return InstructionsSyncOutput(
        applied=bool(applies),
        present=counts["present"],
        declined=counts["declined"],
        kept=counts["kept"],
        undeclined=counts["undeclined"],
        unmatched=len(missed_markers) + len(missed_reviewed) + len(missed_ids) + outside_loaded,
        unwritable_namespaces=unwritable,
    )


def _apply_markers(
    writes: _Writes,
    refs: _Refs,
    resolved: dict[str, RefRow],
    markers: list[InstructionMarker],
    applies: set[str],
    input: InstructionsSyncInput,
) -> None:
    """In each namespace that applies the commit: a marker found is present (kept stays kept
    at the same hash), a present or kept ref whose marker is gone from the commit is
    declined, and the watermark moves. A ref whose marker the commit holds but that did not
    resolve (two refs of a restored namespace share its id prefix) stays as it is."""
    in_commit = {m.id12 for m in markers}
    seen: dict[Key, InstructionMarker] = {}
    for m in sorted(markers, key=lambda m: m.path):  # the first path wins
        hit = resolved.get(m.id12)
        if hit is not None and hit.namespace in applies:
            seen.setdefault(hit.key, m)
    for key, m in seen.items():
        stored = refs.mine.get(key)
        stays_kept = stored is not None and stored.state == "kept" and stored.content_sha8 == m.sha8
        state = "kept" if stays_kept else "present"
        row = _row(
            resolved[m.id12],
            state=state,
            sha8=m.sha8,
            path=m.path,
            carry=stored,
            input=input,
            at_commit=True,
            loaded_by=tuple(sorted(set(m.loaded_by))),
        )
        writes.put(row, state)
    for key, ref in refs.mine.items():
        if (
            ref.namespace in applies
            and ref.state in ("present", "kept")
            and key not in seen
            and id12(ref.memory_id) not in in_commit
        ):
            row = _row(
                ref,
                state="declined",
                sha8=ref.content_sha8,
                path=ref.path,
                carry=ref,
                input=input,
                at_commit=True,
            )
            writes.put(row, "declined")
    for ns in applies:
        writes.put(_watermark_row(ns, input), "synced")


def _apply_reviews(
    writes: _Writes, resolved: dict[str, RefRow], input: InstructionsSyncInput
) -> None:
    """Declines and kept marks, whatever the commit. A decline of a memory whose line stays
    (a present or kept row) declines only that hash, beside the row's state: a declined
    rewrite."""
    for m in input.declined:
        hit = resolved.get(m.id12)
        if hit is None:
            continue
        current = writes.current(hit.key)
        if current is not None and current.state in ("present", "kept"):
            writes.put(replace(current, declined_sha8=m.sha8), "declined")
        else:
            row = _row(
                hit,
                state="declined",
                sha8=m.sha8,
                path=m.path,
                carry=current,
                input=input,
                at_commit=False,
            )
            writes.put(row, "declined")
    for m in input.kept:
        hit = resolved.get(m.id12)
        if hit is not None:
            row = _row(
                hit,
                state="kept",
                sha8=m.sha8,
                path=m.path,
                carry=writes.current(hit.key),
                input=input,
                at_commit=False,
            )
            writes.put(row, "kept")


def _apply_undeclines(writes: _Writes, refs: _Refs, undeclined: list[str]) -> list[str]:
    """Undo each decline through its stored ref: a declined row loses its hash (every reader
    skips it), and a declined rewrite is cleared. Returns the ids with no single ref in the
    namespaces of this call, which never resolve any other way."""
    missed: list[str] = []
    for p in undeclined:
        ref = refs.one_mine(p)
        if ref is None:
            missed.append(p)
            continue
        current = writes.current(ref.key)
        assert current is not None  # `ref` is a stored row of this call
        if current.state == "declined":
            writes.put(replace(current, content_sha8="", declined_sha8=""), "undeclined")
        elif current.declined_sha8:
            writes.put(replace(current, declined_sha8=""), "undeclined")
    return missed


async def _unwritable(
    input: InstructionsSyncInput,
    tag: str,
    candidates: list[str],
    refs: _Refs,
    *,
    markers: list[str],
    reviewed: list[str],
    undeclined: list[str],
) -> list[str]:
    """The namespaces this call tried and could not write (`candidates`) that the token
    reads and that hold the memory of an id this call left unresolved, at most
    `MAX_UNWRITABLE`, in the order tried. A namespace held only by a marker counts only
    while its watermark is older than the commit: a sync of it at the commit already applied
    the markers. A declined, kept or undeclined id always counts. Reads nothing when the
    stored refs answer; locates only ids no ref knows; writes nothing."""
    if not candidates or not (markers or reviewed or undeclined):
        return []
    held: set[str] = set()

    def hold(namespace: str, *, by_marker: bool) -> None:
        if namespace in candidates and (
            not by_marker or refs.watermark(namespace) < input.committed_at
        ):
            held.add(namespace)

    unknown_markers: list[str] = []
    unknown_reviewed: list[str] = []
    for ids, by_marker, unknown in (
        (markers, True, unknown_markers),
        (reviewed, False, unknown_reviewed),
        (undeclined, False, None),
    ):
        for p in ids:
            found = refs.anywhere(p)
            for ref in found:
                hold(ref.namespace, by_marker=by_marker)
            if not found and unknown is not None:
                unknown.append(p)
    if not held and not (unknown_markers or unknown_reviewed):
        return []
    readable = await _readable(input.org, candidates, limit=MAX_DEFAULT_NAMESPACES)
    if not readable:
        return []
    if unknown_markers or unknown_reviewed:
        prefixes = [uuid_prefix(p) for p in dict.fromkeys([*unknown_markers, *unknown_reviewed])]
        try:
            located = await store.locate_repo_keys(
                input.org, readable, tag, scope=request_scope(), prefixes=prefixes
            )
        except LocateTooBroad as e:
            degradations.partial(_SYNC, "locate_too_broad", e)
            located = []
        reviewed_ids = set(unknown_reviewed)
        for r in located:
            hold(r.namespace, by_marker=id12(r.memory_id) not in reviewed_ids)
    return [ns for ns in readable if ns in held][:MAX_UNWRITABLE]


async def instruction_refs_of(
    org: str, namespace: str, memory_id: str, sha256: str, *, op: str
) -> list[InstructionRef]:
    """A memory's refs as memory.get and memory.get_by_id show them (`instruction_refs_by_id`
    for one memory)."""
    refs = await instruction_refs_by_id(org, namespace, {memory_id: sha256}, op=op)
    return refs.get(memory_id, [])


async def instruction_refs_by_id(
    org: str, namespace: str, sha256_by_id: dict[str, str], *, op: str
) -> dict[str, list[InstructionRef]]:
    """The refs of the namespace's memories, keyed by memory id; `sha256_by_id` holds each
    memory's current content hash, which tells whether a ref is at it. Empty for an org that
    never synced, and empty, noted, when the read fails: the refs are detail on a read."""
    if not sha256_by_id:
        return {}
    try:
        if not await instruction_hide.org_has_refs_cached(org):
            return {}
        found = await store.refs_for_memories(org, namespace, list(sha256_by_id))
    except Exception as e:  # noqa: BLE001 — the refs are optional detail on a memory read
        degradations.partial(op, "instruction_refs_unread", e)
        return {}
    return {
        memory_id: [_instruction_ref(r, sha256_by_id.get(memory_id, "")[:8]) for r in refs]
        for memory_id, refs in found.items()
    }


def _instruction_ref(r: MemoryRef, sha8: str) -> InstructionRef:
    """One ref as a read shows it; `sha8` is the memory's current hash prefix ('' unknown)."""
    return InstructionRef(
        repo=f"repo:{r.repo_id}",
        repo_name=stored_reference(r.repo_name),
        path=r.path,
        commit=r.commit,
        state=r.state,  # type: ignore[arg-type]  # present | kept | declined
        current=bool(sha8) and r.content_sha8 == sha8,
        rewrite_declined=(bool(sha8) and r.state != "declined" and r.declined_sha8 == sha8),
    )
