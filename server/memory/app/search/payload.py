"""What each served hit carries: bodies (unit, source, excerpt, none), resolved
relative dates, and the opt-in tags and reliance counters."""

from __future__ import annotations

import asyncio
import json
import logging
import re
from dataclasses import dataclass
from typing import Any

from server.core import pg
from server.core.ch import get_client
from server.core.naming import SENTINEL
from server.identity.app.request_scope import request_scope
from server.memory.api.models_search import SEARCH_BODY_BUDGET_MAX
from server.memory.app.read_receipts import note_memory, note_row
from server.memory.app.search.request import apply_explain_default
from server.memory.app.search.tiers import _reader_user_id
from server.memory.app.search_tag_filter import RowTags, stamp_row_tags, tags_of_hit
from server.memory.app.search_tag_filter import read_row_tags as _read_row_tags
from server.memory.domain.cut_mark import LARGER_BUDGET_NEXT
from server.memory.domain.decision_schema import is_whole_row
from server.memory.domain.excerpt import EXCERPT_LIMIT, build_excerpt
from server.memory.domain.memory_kinds import served_by_its_head
from server.memory.domain.search_types import is_shared_row
from server.memory.domain.sensitivity import reads_high, value_reads_high
from server.memory.domain.trust import live_sha256, row_content_sha256
from server.memory.store import pg_memory
from server.memory.store.usage import LABEL_KEPT, USAGE_WINDOW, usage_window_params
from server.observability import degradations

log = logging.getLogger(__package__)


def _resolve_relative_words(hits: list[Any]) -> None:
    """Rewrite each fact hit's excerpt so a relative day phrase reads as the
    resolved EVENT date the extractor anchored (temporal_anchor). Facts only:
    a chunk is verbatim conversation and keeps the speaker's words, and a
    session summary's only date is the session's (valid_at), against which
    "yesterday" would resolve a day late. In place; never raises."""
    from server.memory.domain.extraction_temporal import resolve_relative_phrase

    for h in hits:
        try:
            if str(getattr(h, "source", "") or "fact") != "fact":
                continue
            anchor = str(getattr(h, "temporal_anchor", "") or "")
            if not anchor:
                continue
            text = str(getattr(h, "content_excerpt", "") or "")
            # No session date here: valid_at is the anchor for anchored
            # facts. The write-time note carries the session-relative words.
            new = resolve_relative_phrase(text, anchor)
            if new != text:
                h.content_excerpt = new
        except Exception as exc:  # noqa: BLE001 — a rendering nicety never breaks a search
            degradations.partial("memory.search", "relative_dates_unresolved", exc)
            continue


def _usage_scope(input: Any) -> dict[str, Any]:
    """The reader's user (`uid`) and session (`sid`), each when the read is bounded to it."""
    params: dict[str, Any] = {}
    if getattr(input, "user_id", None) is not None:
        params["uid"] = str(input.user_id)
    if getattr(input, "session_id", None) is not None:
        params["sid"] = str(input.session_id)
    return params


# `include_usage`: the served fact keys' newest live row per key (the row recall credit
# lands on), its pin and write-time counters, and every live row id of the key so the
# ledger sums cover the session copies too — the copies the read may see: a user- or
# session-scoped read sums only its own user's (session's) rows. Under Postgres the
# same rows come from the heads (`pg_memory.usage_rows`).
def _usage_rows_sql(scope_params: dict[str, Any]) -> str:
    scope = ""
    if "uid" in scope_params:
        scope += " AND user_id = {uid:String}"
    if "sid" in scope_params:
        scope += " AND session_id = {sid:String}"
    return f"""
    SELECT namespace, memory_key,
           groupArray(toString(memory_id)) AS mids,
           max(pinned) AS pinned,
           max(evidence_count) AS evidence_count,
           max(reinforcement_count) AS reinforcement_base
    FROM loom.memory FINAL
    WHERE org = {{org:String}} AND namespace IN {{nss:Array(String)}}
      AND memory_key IN {{keys:Array(String)}} AND tombstoned_at IS NULL{scope}
    GROUP BY namespace, memory_key
"""


# The usage ledger's sums for those ids: a primary-key read on
# (org, namespace, memory_id); `recall` (the bulk of the table) is not summed. Each
# credit counts inside the usage window while it holds its label, and at least zero: a
# retention change can take an over-cancel's put-back and keep its compensations.
_USAGE_COUNTS_SQL = f"""
    SELECT namespace, mid,
           sumIf(credit, event_type = 'used') AS used_count,
           sumIf(credit, event_type = 'used_cited') AS used_cited_count,
           sumIf(credit, event_type = 'harm') AS harm_count,
           sumIf(credit, event_type = 'evidence') AS evidence_count,
           sumIf(credit, event_type = 'acted') AS acted_count
    FROM (
        SELECT namespace, toString(memory_id) AS mid, event_type,
               greatest(sum(event_count), 0) AS credit
        FROM loom.memory_usage_events
        WHERE org = {{org:String}} AND namespace IN {{nss:Array(String)}}
          AND memory_id IN {{ids:Array(UUID)}}
          AND event_type IN ('used', 'used_cited', 'harm', 'evidence', 'acted')
          AND {USAGE_WINDOW}
        GROUP BY namespace, memory_id, event_type, credited_at
        HAVING {LABEL_KEPT}
    )
    GROUP BY namespace, mid
"""


_USAGE_COUNTERS = ("used_count", "used_cited_count", "harm_count", "evidence_count", "acted_count")


def _blank_usage(h: Any) -> None:
    for name in _USAGE_COUNTERS:
        setattr(h, name, 0)
    h.reinforcement_count = 0
    h.pinned = False


async def _fill_hit_usage(hits: list[Any], input: Any, namespaces: list[str] | None = None) -> int:
    """Under `include_usage`, every served hit carries its reliance counters —
    `reinforcement_count` (the folded reinforcement signal the fact leg ranks on,
    `greatest(folded, write-time base)` like the leg), `used_count` (an agent's label),
    `used_cited_count` (memory.ask's own credit), `harm_count`, `evidence_count`,
    `acted_count` and `pinned`. Three keyed statements over the served fact keys only; chunk /
    digest / derived hits read 0 / false. Off (the default) this touches nothing, so a client
    that never asked sees its payload unchanged. Fail-open: a failed read leaves zeros rather
    than failing the search."""
    if not bool(getattr(input, "include_usage", False)) or not hits:
        return 0
    for h in hits:
        _blank_usage(h)
    facts = [
        h
        for h in hits
        if (getattr(h, "source", "fact") or "fact") == "fact"
        and not str(getattr(h, "memory_key", "") or "").startswith("chunk:")
        # a governed hit's key also names other rows, whose counters are not its own
        and not getattr(h, "governed", None)
    ]
    if not facts:
        return 0
    nss = sorted(
        {str(getattr(h, "namespace", "") or input.namespace) for h in facts} | set(namespaces or [])
    )
    keys = sorted({str(h.memory_key) for h in facts})
    rows_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    counts_by_key: dict[tuple[str, str], dict[str, int]] = {}
    folded_by_key: dict[tuple[str, str], int] = {}
    try:
        ch = get_client()
        scope_params = _usage_scope(input)
        if pg.enabled():
            rows = await pg_memory.usage_rows(
                input.org,
                nss,
                keys,
                user_id=scope_params.get("uid"),
                session_id=scope_params.get("sid"),
            )
        else:
            rows = await ch.query_all(
                _usage_rows_sql(scope_params),
                {"org": input.org, "nss": nss, "keys": keys, **scope_params},
            )
        key_of_mid: dict[tuple[str, str], tuple[str, str]] = {}
        for r in rows:
            ns, key = str(r["namespace"]), str(r["memory_key"])
            rows_by_key[(ns, key)] = r
            for mid in r.get("mids") or []:
                key_of_mid[(ns, str(mid))] = (ns, key)
        if key_of_mid:
            counts = await ch.query_all(
                _USAGE_COUNTS_SQL,
                {
                    "org": input.org,
                    "nss": nss,
                    "ids": [m for _ns, m in key_of_mid],
                    **usage_window_params(),
                },
            )
            for c in counts:
                owner = key_of_mid.get((str(c["namespace"]), str(c["mid"])))
                if owner is None:
                    continue
                acc = counts_by_key.setdefault(owner, dict.fromkeys(_USAGE_COUNTERS, 0))
                for name in _USAGE_COUNTERS:
                    acc[name] += int(c.get(name) or 0)
        from server.memory.app.reinforcement import fetch_reinforcement

        for ns in sorted({ns for ns, _k in rows_by_key}):
            folded = await fetch_reinforcement(
                ch,
                org=input.org,
                namespace=ns,
                memory_keys=[k for n, k in rows_by_key if n == ns],
            )
            for (_agent, uid, key), (count, _last) in folded.items():
                if "uid" in scope_params and str(uid) != scope_params["uid"]:
                    continue  # another user's reinforcement of the key
                prev = folded_by_key.get((ns, key), 0)
                folded_by_key[(ns, key)] = max(prev, int(count))
    except Exception as e:  # noqa: BLE001 — counters are additive, never a failure
        degradations.partial("memory.search", "usage_unread", e)
        log.warning("memory.search: include_usage read failed: %s", e)
        return 0
    filled = 0
    for h in facts:
        ident = (str(getattr(h, "namespace", "") or input.namespace), str(h.memory_key))
        row = rows_by_key.get(ident)
        if row is None:
            continue
        summed = counts_by_key.get(ident) or {}
        for name in _USAGE_COUNTERS:
            setattr(h, name, int(summed.get(name) or 0))
        # The row's counter (its write's +1 credit, or a seeded count) raised to that credit
        # plus the ledger's sum, as every read of loom.memory takes it (`usage_counters`).
        h.evidence_count = max(int(row.get("evidence_count") or 0), 1 + int(h.evidence_count or 0))
        h.reinforcement_count = max(
            int(row.get("reinforcement_base") or 1), folded_by_key.get(ident, 0)
        )
        h.pinned = bool(int(row.get("pinned") or 0))
        filled += 1
    return filled


async def _fill_optional_hit_fields(
    hits: list[Any], input: Any, namespaces: list[str] | None = None
) -> dict[str, int]:
    """The opt-in hit fields — `tags` and the reliance counters — each read only when its flag
    is set; the returned counters land on `retrieval_work`."""
    work: dict[str, int] = {}
    if getattr(input, "include_tags", False):
        work["tags_filled"] = await _fill_hit_tags(hits, input, namespaces, work=work)
    if getattr(input, "include_usage", False):
        work["usage_filled"] = await _fill_hit_usage(hits, input, namespaces)
    return work


async def _fill_hit_tags(
    hits: list[Any],
    input: Any,
    namespaces: list[str] | None = None,
    *,
    work: dict[str, int] | None = None,
) -> int:
    """Under `include_tags`, every served hit carries `tags`. Every leg that serves a fact
    or anchor row (dense, lexical, key-match, anchor, digest descent, tiers) selects the
    row's tags and stamps them on the hit (`_row_tags`). A fact hit without them, a row on
    a page parked without its tags, is point-read here in one statement over the served
    keys only, and stamped when the read tells its row from another writer's under the key
    (`tags_of_hit`); chunk / digest / derived hits read as []. Off (the default) this
    touches nothing, so a client that never asked sees its payload unchanged. Fail-open: a
    failed read leaves [] on the gaps rather than failing the search, and stamps nothing,
    so a scope check still sees the tags as unread (`serve_line.drop_out_of_line`);
    `work["tags_unread"]` counts the fact hits whose tags were not read (a failed read, or
    a row it missed or could not tell apart); a parked page, which reports no work, passes
    no `work`."""
    if not bool(getattr(input, "include_tags", False)) or not hits:
        return 0
    # A hit whose leg read the row's tags (`_row_tags`) needs no
    # point read; only rows no leg stamped are read here.
    gaps = [
        h
        for h in hits
        if getattr(h, "tags", None) is None
        and getattr(h, "_row_tags", None) is None
        and (getattr(h, "source", "fact") or "fact") == "fact"
        and not str(getattr(h, "memory_key", "") or "").startswith("chunk:")
        # loom.shared holds no tags; a read by a governed hit's key would return other rows'
        and not getattr(h, "governed", None)
    ]
    by_key: RowTags = {}
    if gaps:
        nss = sorted(
            {str(getattr(h, "namespace", "") or input.namespace) for h in gaps}
            | set(namespaces or [])
        )
        try:
            by_key = await _read_row_tags(input.org, nss, [str(h.memory_key) for h in gaps])
        except Exception as e:  # noqa: BLE001 — tags are additive, never a failure
            degradations.partial("memory.search", "tags_unread", e)
            log.warning("memory.search: include_tags read failed: %s", e)
            by_key = {}
        unread = 0
        for h in gaps:
            got = tags_of_hit(h, by_key, input.namespace)
            if got is None:
                unread += 1
            else:
                stamp_row_tags(h, got)
        if work is not None:
            work["tags_unread"] = unread
    filled = 0
    for h in hits:
        if getattr(h, "tags", None) is not None:
            continue
        got = getattr(h, "_row_tags", None)
        try:
            h.tags = list(got) if got else []
        except Exception:  # noqa: BLE001 — only a foreign hit type refuses the field
            continue
        if got:
            filled += 1
    return filled


def _get_call(h: Any, input: Any) -> str:
    """The `memory.get` call that reads `h`'s row, or "" for a shared row, whose copy no
    client read reaches by key. memory.get reads the addressed namespace as the caller's
    agent, user '-' and session '-' unless the call names others, and its first read is of
    that identity (`handlers._point_lookup`); its fallback reads the newest row of the key,
    which one key's other writers and sessions can hold. So the call names the row's
    namespace, its agent, and its user and session where they are not '-'. The namespace is
    named even when it is the addressed one: the client that follows the call (an MCP tool,
    a hook) fills a missing one with its own default, which need not be the namespace the
    search addressed. Every MCP toolset lists `agent`, `user_id` and `session_id` on
    `loom_memory_get` (`mcp_tools._with_identity`), so a model can pass what the call
    names."""
    if is_shared_row(h):
        return ""
    who = getattr(h, "_row_identity", None)
    fields = [("memory_key", str(h.memory_key))]
    if ns := str(getattr(h, "namespace", "") or getattr(input, "namespace", "") or ""):
        fields.insert(0, ("namespace", ns))
    if who is not None:
        agent, user_id, session_id = (str(v) for v in who)
        fields.append(("agent", agent))
        fields += [
            (n, v) for n, v in (("user_id", user_id), ("session_id", session_id)) if v != SENTINEL
        ]
    args = (f"{name}={_call_value(value)}" for name, value in fields)
    return f"memory.get({', '.join(args)})"


# What the text around a call would rewrite in its values: `escape_data` turns `<` and `>`
# into entities, and `one_item` breaks a line at U+0085, U+2028 and U+2029, which JSON
# leaves raw (it escapes every other break `str.splitlines` splits at).
_CALL_REWRITTEN = re.compile("[<>\u0085\u2028\u2029]")


def _call_value(value: str) -> str:
    """`value` as a call names it: a JSON string, so a quote or a backslash stays in it,
    with `_CALL_REWRITTEN` written as `\\uXXXX`, which decodes to the same value. The
    plugins' per-prompt recall writes a call's values the same way (`prompt-recall.mjs`)."""
    text = json.dumps(value, ensure_ascii=False)
    return _CALL_REWRITTEN.sub(lambda m: f"\\u{ord(m[0]):04x}", text)


@dataclass(frozen=True)
class _Copy:
    """A shared row's copy, as a body read returned it (`shared_repo.shared_values`)."""

    namespace: str
    text: str
    version: int
    sha256: str


# (hit, its whole value or None, its cost, the read the value came from: a row of
# loom.memory, a `_Copy`, or None for a governed hit, whose copy the term leg read)
_Bodied = list[tuple[Any, str | None, int, Any]]


async def _expand_unit_bodies(
    hits: list[Any], input: Any, prefer_entities: list[str] | None = None
) -> tuple[int, int, int]:
    """bodies="unit", and "source" before its passages: replace each hit's clip with the
    STORED VALUE, in the order the hits are served (`kinds_first` included), until
    `body_budget_tokens` (len/4) is spent; hits past the budget keep the clip, get
    body_truncated=True and a `next` naming the memory.get that reads that row
    (`_get_call`). A row of loom.memory is read under the identity its hit names. A shared
    row is read from its copy by key (loom.shared, or the shared head under the Postgres
    authority), since a read of its key in loom.memory answers with another row; a governed
    hit carries its whole value already. Past the budget a shared row keeps its clip (a
    governed one is cut to it), and its `next` names no memory.get, which reads no copy
    (`_spend_bodies` says what it names). A record (a row of loom.memory_records) keeps the
    text its leg read from its own row, as a chunk / summary / code hit keeps its excerpt. A
    hit no read answers for keeps its excerpt, marked body_truncated when it is as long as
    the write-time clip; so does a shared copy whose text reads as high, judged by its text
    alone, which still takes its room in the budget. One bulk read per distinct (namespace,
    identity), and one per namespace of shared rows. Fail-open: a read error leaves each hit
    its clip, marked as one no read returned. A pass merged into its parent (the iterative
    retry) reads none: the parent reads every row it serves, and spends its budget on them
    in its own order. Returns (bodies_returned, bodies_elided, tokens_returned)."""
    if (
        (getattr(input, "bodies", "full") or "full") not in ("unit", "source")
        or not hits
        or getattr(input, "_merged_into_parent", False)
    ):
        return (0, 0, 0)
    from server.memory.store import Identity, get_many_by_keys
    from server.memory.store import shared as shared_repo

    budget = int(getattr(input, "body_budget_tokens", 4000) or 4000)
    read_sid = str(getattr(input, "session_id", None) or "-")

    def _ns(h: Any) -> str:
        return str(getattr(h, "namespace", "") or input.namespace)

    def _sid(h: Any) -> str:
        # The body lives under the session the row was WRITTEN in (the hit carries it). Search
        # fans out across sessions, so a point read under the caller's session misses every row
        # another session wrote — and silently: no body returned, no flag.
        return str(getattr(h, "session_id", "") or "") or read_sid

    def _writer(h: Any) -> tuple[str, str, str, str]:
        # Read under the row the hit names; a hit whose leg named none, under the caller's.
        who = getattr(h, "_row_identity", None)
        if who is not None:
            return (_ns(h), *who)
        return (_ns(h), str(getattr(input, "agent", "*") or "*"), _reader_user_id(input), _sid(h))

    valued = [h for h in hits if str(getattr(h, "source", "fact") or "fact") in ("fact", "memory")]
    by_writer: dict[tuple[str, str, str, str], list[Any]] = {}
    copies_by_ns: dict[str, set[str]] = {}
    for h in valued:
        if getattr(h, "governed", None):
            continue  # the term leg read its whole value
        if is_shared_row(h):
            copies_by_ns.setdefault(_ns(h), set()).add(str(h.memory_key))
        else:
            by_writer.setdefault(_writer(h), []).append(h)

    async def _read(writer: tuple[str, str, str, str], group: list[Any]) -> list[Any]:
        ns, agent, user_id, sid = writer
        try:
            return await get_many_by_keys(
                Identity(org=input.org, namespace=ns, agent=agent, user_id=user_id, session_id=sid),
                [str(h.memory_key) for h in group],
                scope=request_scope(),
                exclude_high_sensitivity=True,
            )
        except Exception as e:  # noqa: BLE001 — a body read never fails a search
            degradations.partial("memory.search", "unit_bodies_unread", e)
            log.debug("unit bodies read failed for %s/%s: %s", ns, sid, e)
            return []

    async def _read_copies(ns: str, keys: set[str]) -> dict[str, _Copy]:
        try:
            got = await shared_repo.shared_values(input.org, ns, sorted(keys))
        except Exception as e:  # noqa: BLE001 — a body read never fails a search
            degradations.partial("memory.search", "unit_bodies_unread", e)
            log.debug("unit bodies shared read failed for %s: %s", ns, e)
            return {}
        out: dict[str, _Copy] = {}
        for key, (value, version) in got.items():
            try:
                text = _value_text(json.loads(value))
            except ValueError:  # that copy alone is left its clip
                log.debug("unit bodies: the copy of %s in %s does not decode", key, ns)
                continue
            out[key] = _Copy(ns, text, version, live_sha256(None, value))
        return out

    # one read per writer the hits span and per namespace of shared rows, overlapped
    reads, copy_reads = await asyncio.gather(
        asyncio.gather(*(_read(w, group) for w, group in by_writer.items())),
        asyncio.gather(*(_read_copies(ns, keys) for ns, keys in copies_by_ns.items())),
    )
    stored: dict[tuple[str, ...], Any] = {
        (*writer, str(r.memory_key)): r
        for writer, rows in zip(by_writer, reads, strict=True)
        for r in rows
    }
    copies: dict[tuple[str, str], _Copy] = {
        (ns, key): copy
        for ns, got in zip(copies_by_ns, copy_reads, strict=True)
        for key, copy in got.items()
    }

    def _whole(h: Any) -> tuple[str | None, Any]:
        # The whole value the hit is served with the read it came from, or None where no
        # read returned it.
        if getattr(h, "governed", None):
            return str(h.content_excerpt), None
        if is_shared_row(h):
            copy = copies.get((_ns(h), str(h.memory_key)))
            return (None, None) if copy is None else (copy.text, copy)
        row = stored.get((*_writer(h), str(h.memory_key)))
        return (None, None) if row is None else (_value_text(row.value), row)

    # When the query names entities, the budget buys one whole
    # body per cited entity before it buys a second body for any of them — a
    # constraint that cites three earlier steps needs all three, not the top
    # one twice. Output order is untouched; only the spend order changes.
    order = list(hits)
    if prefer_entities:
        first: list[Any] = []
        for ent in prefer_entities:
            el = str(ent).lower()
            for h in hits:
                if h in first:
                    continue
                if el in {str(x).lower() for x in (getattr(h, "entities", None) or [])}:
                    first.append(h)
                    break
        order = first + [h for h in hits if h not in first]
    row_ids = {id(h) for h in valued}
    bodied: _Bodied = []
    for h in order:
        if id(h) in row_ids:
            text, read = _whole(h)
            bodied.append((h, text, 0 if text is None else max(1, len(text) // 4), read))
    return await _spend_bodies(bodied, budget, input)


def _fills(bodied: _Bodied, cap: int) -> set[int]:
    """The id() of each row the spend fills at `cap`: in order, each that fits takes its
    room, a copy that reads as high included."""
    room, filled = cap, set()
    for h, text, cost, _read in bodied:
        if text is not None and cost <= room:
            room -= cost
            filled.add(id(h))
    return filled


async def _copy_reads_high(h: Any, text: str) -> bool:
    """Whether `h` is a shared copy whose text holds a high shape. loom.shared holds no
    label, and the sweep that labels a source row never reaches its copy, so a copy is
    judged by its text: as raw text, as a passage is (`reads_high`), and decoded, as a
    stored value is (`value_reads_high`). Each reads a shape the other misses: the decoded
    reading sees a keyed secret longer than a raw-text pair is read, and the raw one a JSON
    fragment inside a string. Only a copy a fill placed is read, so a fill reads at most its
    budget's characters; the scan reads up to about a second per megabyte, and the loop gets
    a turn before each copy. One copy is one scan, as one passage is: a copy the size of the
    largest budget (128,000 characters) holds the loop up to about 0.13 s."""
    if getattr(h, "governed", None) or not is_shared_row(h):
        return False
    await asyncio.sleep(0)
    return reads_high(text) or value_reads_high(text)


async def _spend_bodies(bodied: _Bodied, budget: int, input: Any) -> tuple[int, int, int]:
    """Serve each body `_fills` places at `budget`, and mark each row it cuts and each row
    no read returned whose clip is as long as the write-time clip. A row cut here names
    the memory.get that reads it, and a shared row cut here names `LARGER_BUDGET_NEXT` when
    the same fill at `SEARCH_BODY_BUDGET_MAX` serves it whole: places it, and its copy does
    not read as high. Its `next` is "" otherwise, and on an input marked `_no_larger_budget`
    (search.query, which takes no `body_budget_tokens`), where no copy is scanned for it.
    Returns (returned, elided, tokens)."""
    returned = elided = tokens = 0
    served = _fills(bodied, budget)
    pending: list[tuple[Any, str]] = []  # shared rows the budget cut, with their copy
    for h, text, cost, read in bodied:
        if text is not None and id(h) in served and await _copy_reads_high(h, text):
            text = None  # served as a copy no read returned; it keeps the room it took
        if text is None:
            # No read returned the body: say so. A clip that claims to be the whole body is an
            # invisible failure; body_truncated + next make it visible and give the caller the
            # one call that fetches it, where one does.
            if len(str(getattr(h, "content_excerpt", "") or "")) >= EXCERPT_LIMIT:
                h.body_truncated = True
                h.next = _get_call(h, input)
                elided += 1
            continue
        if id(h) in served:
            if getattr(h, "use_guidance", None) is not None and not _guidance_read(h, read):
                h.use_guidance = None  # built on another revision than the body served
            h.content_excerpt = text
            h.body_truncated = False
            _note_served(h, read)
            returned += 1
            tokens += cost
            continue
        h.body_truncated = True
        elided += 1
        if getattr(h, "governed", None):
            h.content_excerpt = build_excerpt(h.content_excerpt)  # it carried its whole value
        if is_shared_row(h):
            pending.append((h, text))
        else:
            h.next = _get_call(h, input)
    if pending:
        no_budget = getattr(input, "_no_larger_budget", False)
        reach = set() if no_budget else _fills(bodied, SEARCH_BODY_BUDGET_MAX)
        for h, text in pending:
            whole = id(h) in reach and not await _copy_reads_high(h, text)
            h.next = LARGER_BUDGET_NEXT if whole else ""
    return (returned, elided, tokens)


def _note_served(h: Any, read: Any) -> None:
    """The answer now carries the text of the row `read`, read after the legs: the hit's
    receipt names that row's revision, not the search document's. A governed hit has no
    read here: the term leg noted the copy its text came from."""
    if isinstance(read, _Copy):
        h._row_version = read.version
        note_memory(read.namespace, str(h.memory_key), version=read.version, sha256=read.sha256)
    elif read is not None:
        h._row_version = int(getattr(read, "version", 0) or 0)
        note_row(read)


def _guidance_read(h: Any, read: Any) -> bool:
    """Whether the hit's guidance was built on the revision `read` holds: the head's
    version and content hash, each hash as its store's head read gives it (a copy's hash
    of its value, a loom.memory row's `row_content_sha256`). A governed hit has no read
    here: it carried its whole value, so the text its guidance was built on is served."""
    if read is None:
        return True
    if isinstance(read, _Copy):
        version, digest = read.version, read.sha256
    else:
        version, digest = int(getattr(read, "version", 0) or 0), row_content_sha256(read)
    return bool(version == h._guidance_head_version and digest == h._guidance_content_sha256)


def _value_text(v: Any) -> str:
    """A stored value as a body: text as it is, anything else as JSON."""
    return v if isinstance(v, str) else json.dumps(v, ensure_ascii=False, default=str)


async def _expand_source_bodies(
    hits: list[Any], input: Any, prefer_entities: list[str] | None = None
) -> tuple[int, int]:
    """bodies="source": a fact hit that links to a source
    evidence row is served that passage — the trace, the transcript turn, the
    tool output the fact was extracted from — instead of the fact. One passage
    per evidence id (the first hit served that links to it; later hits keep
    their fact text), spent against `body_budget_tokens` (len/4) in the order
    served, cited entities' hits first as `_expand_unit_bodies` does. The
    evidence read carries the request's run. Fail-open. A pass merged into its parent
    reads none, as `_expand_unit_bodies`.
    Returns (passages_served, hits_linked_but_over_budget)."""
    if (
        (getattr(input, "bodies", "full") or "full") != "source"
        or not hits
        or getattr(input, "_merged_into_parent", False)
    ):
        return (0, 0)
    fact_hits = [
        h
        for h in hits
        if str(getattr(h, "source", "fact") or "fact") in ("fact", "memory", "record")
        and not getattr(h, "governed", None)  # it carries the admin's text
    ]
    if not fact_hits:
        return (0, 0)
    namespaces = sorted({str(getattr(h, "namespace", "") or input.namespace) for h in fact_hits})
    keys = sorted({str(h.memory_key) for h in fact_hits})
    run_id = str(getattr(input, "run_id", "") or "")
    try:
        ch = get_client()
        # No FINAL on either read. A link is written once per (memory_key, evidence_id) and an
        # evidence row's id is minted per insert, so there is nothing for FINAL to collapse except
        # a tombstone re-insert; FINAL still merges every selected granule across parts and reads
        # the extra key columns (ClickHouse, SELECT … FINAL). Measured over the same 8 granules:
        # 20.28 MiB → 2.71 MiB for the evidence read, 161 KiB → 69 KiB for the links. GROUP BY
        # does the collapse; the latest version (created_at) decides the tombstone.
        # Every live link of each key, oldest first: a key's oldest passage may be another
        # user's or session's (the link table has no identity columns), so the read below is
        # scoped to the request's user / session and the next link stands in.
        links = await ch.query_all(
            """
            SELECT namespace, memory_key, toString(evidence_id) AS evidence_id,
                   min(created_at) AS first_at,
                   argMin(char_start, created_at) AS char_start,
                   argMin(char_end, created_at) AS char_end
            FROM loom.memory_belief_sources
            WHERE org = {org:String} AND namespace IN {nss:Array(String)}
              AND memory_key IN {keys:Array(String)} AND tombstoned_at IS NULL
            GROUP BY namespace, memory_key, evidence_id
            ORDER BY first_at, evidence_id
            """,
            {"org": input.org, "nss": namespaces, "keys": keys},
        )
        linked: dict[tuple[str, str], list[tuple[str, tuple[int, int]]]] = {}
        for r in links:
            k = (str(r["namespace"]), str(r["memory_key"]))
            span = (int(r.get("char_start") or 0), int(r.get("char_end") or 0))
            linked.setdefault(k, []).append((str(r["evidence_id"]), span))
        if not linked:
            return (0, 0)
        scope_sql = ""
        params: dict[str, Any] = {
            "org": input.org,
            "nss": namespaces,
            "ids": sorted({eid for ls in linked.values() for eid, _ in ls}),
        }
        if run_id:
            scope_sql += " AND run_id = {run_id:String}"
            params["run_id"] = run_id
        # The read scope the hits were served under binds their passages too.
        if getattr(input, "user_id", None) is not None:
            scope_sql += " AND user_id = {uid:String}"
            params["uid"] = str(input.user_id)
        if getattr(input, "session_id", None) is not None:
            scope_sql += " AND session_id = {sid:String}"
            params["sid"] = str(input.session_id)
        rows = await ch.query_all(
            f"""
            SELECT toString(evidence_id) AS eid,
                   argMax(content, created_at) AS body,
                   argMax(tombstoned_at, created_at) AS tomb_latest
            FROM loom.memory_evidence
            WHERE org = {{org:String}} AND namespace IN {{nss:Array(String)}}
              AND evidence_id IN {{ids:Array(UUID)}}{scope_sql}
            GROUP BY evidence_id
            HAVING tomb_latest IS NULL
            """,
            params,
        )
        # A passage has no sensitivity of its own; one that reads as `high` is not served.
        passages = {
            str(r["eid"]): str(r["body"] or "")
            for r in rows
            if not reads_high(str(r["body"] or ""))
        }
        by_key: dict[tuple[str, str], str] = {}
        spans: dict[tuple[str, str], tuple[int, int]] = {}
        for k, ls in linked.items():
            for linked_eid, span in ls:
                if passages.get(linked_eid):
                    by_key[k], spans[k] = linked_eid, span
                    break
    except Exception as e:  # noqa: BLE001 — a body read never fails a search
        degradations.partial("memory.search", "source_bodies_unread", e)
        log.debug("source bodies read failed: %s", e)
        return (0, 0)
    budget = int(getattr(input, "body_budget_tokens", 4000) or 4000)
    order = list(fact_hits)
    if prefer_entities:
        first: list[Any] = []
        for ent in prefer_entities:
            el = str(ent).lower()
            for h in fact_hits:
                if h not in first and el in {
                    str(x).lower() for x in (getattr(h, "entities", None) or [])
                }:
                    first.append(h)
                    break
        order = first + [h for h in fact_hits if h not in first]
    served: set[str] = set()
    spent = n_served = n_over = 0
    span_chars = int(getattr(input, "source_span_chars", 0) or 0)
    for h in order:
        ns = str(getattr(h, "namespace", "") or input.namespace)
        eid = by_key.get((ns, str(h.memory_key)))
        if not eid or eid in served:
            continue
        text = passages.get(eid, "")
        if not text:
            continue
        # A capsule around the span the fact came from, when the caller asked for one and the
        # link carries a span.
        cs, ce = spans.get((ns, str(h.memory_key)), (0, 0))
        if span_chars > 0 and ce > cs and len(text) > span_chars:
            mid = (cs + ce) // 2
            lo = max(0, min(mid - span_chars // 2, len(text) - span_chars))
            text = text[lo : lo + span_chars]
        cost = max(1, len(text) // 4)
        if spent + cost > budget:
            n_over += 1
            continue
        h.content_excerpt = text
        # served its passage: the `next` the unit step left names nothing to read
        h.body_truncated, h.next = False, ""
        h.score_components = {**(getattr(h, "score_components", {}) or {}), "source_body": 1.0}
        if getattr(h, "use_guidance", None) is not None:
            h.use_guidance = None
        served.add(eid)
        spent += cost
        n_served += 1
    return (n_served, n_over)


def _apply_bodies(hits: list[Any], input: Any) -> int:
    """Apply the request's `bodies` mode in place. "full" is a no-op. "excerpt" clips each
    body to LOOM_MEMORY_SEARCH_EXCERPT_CHARS; a decision or a constraint keeps its stored
    excerpt, because it is read in full, never by its first sentence. "none" blanks
    every body. Under `short_summaries`, a row tagged `kind:summary` is clipped the same
    way under "full" too, marked `body_truncated` with the memory.get that reads its row in
    `next` (`_get_call`): a summary is read by its head. Keys, types and scores are
    untouched, so a caller can still cite and memory.get what it needs. The wire tier of
    the per-hit explanation is decided here too — both are "what a hit carries", on the
    main and the read-your-writes path alike. Returns how many summaries were served
    short."""
    apply_explain_default(hits, input)
    bodies = getattr(input, "bodies", "full") or "full"
    short = bool(getattr(input, "short_summaries", False))
    if bodies in ("unit", "source") or (bodies == "full" and not short) or not hits:
        return 0
    from server.settings import settings as _s

    limit = int(_s.memory_search_excerpt_chars)
    shortened = 0
    for h in hits:
        body = getattr(h, "content_excerpt", "") or ""
        tags = getattr(h, "_row_tags", None) or ()
        summary = short and served_by_its_head(h)
        if bodies == "none":
            new = ""
        elif is_whole_row(str(getattr(h, "memory_type", "") or ""), tags):
            new = body
        elif bodies == "excerpt" or summary:
            new = body if len(body) <= limit else body[: limit - 1] + "…"
        else:
            new = body
        if new != body:
            h.content_excerpt = new
            if summary and new:
                h.body_truncated = True
                h.next = _get_call(h, input)
        # a summary the iterative retry's pass clipped is served short here too
        shortened += bool(summary and getattr(h, "body_truncated", False))
    return shortened
