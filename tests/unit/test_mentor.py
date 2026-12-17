"""The store mentors the agent that uses it.

The mentor service reads one agent's ledger profile and its namespace's
facts, evaluates a fixed rule table and hands back hints with evidence;
`context.pack` renders up to three at session start, both transports attach
one per call (each code once per session), `mentor.brief` returns the whole
profile with adoption, and every hint reaches the ledger as `out_hint_code`.
Everything here runs against a fake store: no ClickHouse.
"""

from __future__ import annotations

import ast
import asyncio
import inspect
import json
import logging
import re
import textwrap
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.auth.context import current_auth_var
from server.auth.jwt import AuthInfo
from server.core import ttl_cache
from server.insights.app import mentor as m
from server.insights.app import mentor_brief as handler
from server.insights.app import mentor_rules
from server.observability import degradations, ledger
from server.observability.event_args import project_args
from server.settings import settings
from server.transport import mcp_call, mcp_op, mcp_outcome, mcp_primer, mcp_tools
from server.transport.mcp_op import OP_MENTION
from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run
from tests.unit.loom_op_marks import assert_marked_once_outside_parentheses
from tests.unit.mentor_seed import seed_profile

# The requests the plugin's hooks send for their two rows (the plugin's tests hold the hooks
# to them).
_HOOK_WIRE = Path(__file__).resolve().parents[2] / "integrations/claude-code-plugin/tests/fixtures"


class _CH:
    """Answers `query_all` / `query_one` by the first marker found in the SQL."""

    def __init__(self, by_marker: dict[str, Any] | None = None):
        self.by_marker = by_marker or {}
        self.sqls: list[str] = []
        self.params: list[dict[str, Any]] = []

    def _answer(self, sql: str) -> Any:
        for marker, rows in self.by_marker.items():
            if marker in sql:
                if isinstance(rows, Exception):
                    raise rows
                return rows
        return None

    async def query_all(self, sql: str, params: dict[str, Any] | None = None):
        self.sqls.append(sql)
        self.params.append(params or {})
        rows = self._answer(sql)
        return list(rows) if rows else []

    async def query_one(self, sql: str, params: dict[str, Any] | None = None):
        self.sqls.append(sql)
        self.params.append(params or {})
        rows = self._answer(sql)
        if isinstance(rows, list):
            return rows[0] if rows else None
        return rows


# Markers: one per read, unique to that read's SQL.
M_USAGE = "GROUP BY operation ORDER BY n DESC LIMIT 400"
M_SESS = "uniqExact(session_id) AS sessions"
M_FIRST = "AS first_op"
M_OUT = "AS dup_sets"
M_HOT = "maxIf(n, op_class = 'set')"
M_PREFIX = "AS top_prefix_sets"
M_NSLEDGER = "AS conflict_ops"
M_NSROWS = "AS coord_keys"
M_CONFLICT_BACKLOG = "GROUP BY judgement, provenance"
M_DOCS = "FROM loom.documents"
M_RECS = "FROM loom.memory_records"
# The agent-scoped shape read: documents and checkpoints this agent wrote.
M_SHAPES = "AS json_prefix"
# The hot read key's live value length.
M_HOTCHARS = "AS hot_key_chars"
# Reliance: what run.complete credited, and whether reads answered.
M_RELY = "AS credited_keys"
M_MISS = "AS keys_asked"
# The `code.*` calls of the agent's subjects in the caller's readable code namespaces.
M_CODE_CALLS = "startsWith(operation, 'code.')"


def _usage(**ops: int) -> list[dict[str, Any]]:
    return [{"operation": k.replace("__", "."), "n": v} for k, v in ops.items()]


def _store(usage: list[dict[str, Any]], sessions: int, **facts: Any) -> dict[str, Any]:
    """A fake store for one agent: usage rows, a session count and the facts
    the other reads answer (defaults are a quiet, healthy namespace)."""
    f = {
        "pack_first": 0,
        "dup_sets": 0,
        "abstains": 0,
        "large_sets": 0,
        "huge_sets": 0,
        "tracker_tagged_sets": 0,
        "id_keyed_sets": 0,
        "max_sets_one_key": 0,
        "max_gets_one_key": 0,
        "hot_set_key": "",
        "hot_get_key": "",
        "top_prefix_sets": 0,
        "top_prefix": "",
        "conflict_ops": 0,
        "writers": 1,
        "live_rows": 100,
        "entity_rows": 0,
        "conflicted_rows": 0,
        "coord_keys": 0,
        "documents": 0,
        "records": 0,
        "oversized": 0,
        "json_prefix": 0,
        "episodic_blobs": 0,
        "hot_key_chars": 0,
        "code_calls": [],
        "credited_keys": 0,
        "credited_chunk_keys": 0,
        "credited_unresolvable": 0,
        "keys_asked": 0,
        "keys_missed": 0,
    }
    f.update(facts)
    return {
        # First: the code-call read ends as the usage read does.
        M_CODE_CALLS: f["code_calls"],
        M_USAGE: usage,
        M_SESS: [{"sessions": sessions}],
        M_FIRST: [{"sessions": sessions, "pack_first": f["pack_first"]}],
        M_OUT: [
            {
                k: f[k]
                for k in (
                    "dup_sets",
                    "abstains",
                    "large_sets",
                    "huge_sets",
                    "tracker_tagged_sets",
                    "id_keyed_sets",
                )
            }
        ],
        M_HOT: [
            {
                k: f[k]
                for k in ("max_sets_one_key", "max_gets_one_key", "hot_set_key", "hot_get_key")
            }
        ],
        M_PREFIX: [{"top_prefix_sets": f["top_prefix_sets"], "top_prefix": f["top_prefix"]}],
        M_NSLEDGER: [
            {
                "conflict_ops": f["conflict_ops"],
                "writers": f["writers"],
            }
        ],
        M_NSROWS: [
            {k: f[k] for k in ("live_rows", "entity_rows", "conflicted_rows", "coord_keys")}
        ],
        M_DOCS: [{"n": f["documents"]}],
        M_RECS: [{"n": f["records"]}],
        M_SHAPES: [
            {
                "oversized": f["oversized"],
                "json_prefix": f["json_prefix"],
                "episodic_blobs": f["episodic_blobs"],
            }
        ],
        M_HOTCHARS: [{"hot_key_chars": f["hot_key_chars"]}],
        M_RELY: [
            {k: f[k] for k in ("credited_keys", "credited_chunk_keys", "credited_unresolvable")}
        ],
        M_MISS: [{"keys_asked": f["keys_asked"], "keys_missed": f["keys_missed"]}],
    }


@pytest.fixture(autouse=True)
def _fresh(monkeypatch: pytest.MonkeyPatch):
    m.reset_cache()
    monkeypatch.setattr(settings, "mentor_ttl_seconds", 3600, raising=False)
    monkeypatch.setattr(settings, "mentor_max_hints_per_session", 6, raising=False)
    yield
    m.reset_cache()


_last_ch: _CH | None = None


def gate_lists(
    monkeypatch: pytest.MonkeyPatch, answers: dict[str, bool | None] | None = None
) -> None:
    """Stands in for the gate `code.repos` lists by: each configured entry of the org is
    listed as `answers` says (True readable, False request-only, None hidden), and an
    entry it does not name as readable. The entries are read at each call, so a case that
    replaces them afterwards is honoured and a registry that raises still raises."""
    from server.code.app import repos as _listing
    from server.code.domain.index import repos as _repos

    async def _gates(auth: Any, org: str, namespaces: Any = None) -> dict[str, bool | None]:
        return {
            str(c.namespace): (answers or {}).get(str(c.namespace), True)
            for c in _repos.configured_repos()
            if str(c.org) == org
        }

    monkeypatch.setattr(_listing, "listing_gates", _gates)


def _wire(
    monkeypatch: pytest.MonkeyPatch,
    by_marker: dict[str, Any],
    *,
    repos: int = 0,
    qa: bool = False,
) -> _CH:
    ch = _CH(by_marker)
    import server.core.ch as _ch
    from server.code.domain.index import repos as _repos
    from server.tracker.domain import sources as _sources

    monkeypatch.setattr(_ch, "get_client", lambda: ch)
    global _last_ch
    _last_ch = ch
    monkeypatch.setattr(
        _repos,
        "configured_repos",
        lambda: [
            SimpleNamespace(org="o", namespace=f"code-{i}", repo=f"acme/r{i}", org_readable=True)
            for i in range(repos)
        ],
    )
    gate_lists(monkeypatch)
    # With a source, org `o` is the tracker org: the sources are that org's.
    monkeypatch.setattr(settings, "tracker_org", "o" if qa else "", raising=False)
    monkeypatch.setattr(_sources, "endpoints", lambda: {"qa": object()} if qa else {})
    monkeypatch.setattr("server.tracker.domain.sources.credential_configured", lambda *_a, **_k: qa)
    return ch


def _profile(**kw: Any) -> mentor_rules.MentorProfile | None:
    return asyncio.run(m.mentor_profile("o", "ns", kw.pop("agent", "a"), auth=None, **kw))


def _assert_rendered_cleanly(text: str) -> None:
    """A hint as MCP renders it: each unlisted op marked once, no marker inside a
    parenthesis."""
    # MCP strips the note, so the op it names must be in the text it leaves
    if note := mentor_rules._LOOM_OP_NOTE_RE.search(text):
        assert note.group(1) in mentor_rules.without_listing_note(text), text
    for toolset in ("core", "coding", "tracker", "tasks", "atomic", "readonly"):
        rendered = mcp_tools.mentor_text_for_toolset(text, toolset)
        assert_marked_once_outside_parentheses(rendered, toolset)


def _codes(p: mentor_rules.MentorProfile | None) -> set[str]:
    return {h.code for h in (p.hints if p else ())}


# --- the rule table -------------------------------------------------------------


def test_the_plugin_agent_of_the_ledger_is_told_about_the_code_index_and_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # claude-code: 1,159 sets, 5 searches, 4 gets, 46 packs, 0 code, 43 sessions,
    # in an org with indexed repos.
    _wire(
        monkeypatch,
        _store(
            _usage(memory__set=1159, memory__search=5, memory__get=4, context__pack=46),
            43,
        ),
        repos=3,
    )
    p = _profile()
    assert p is not None
    codes = _codes(p)
    assert "code_index_unused" in codes
    assert "runs_unused" in codes
    # 55 reads over 1,159 writes is above the 2 % floor — not "never read".
    assert "writes_never_read" not in codes
    # Packs are called, so the session-pack nudge stays quiet.
    assert "no_session_pack" not in codes
    code_hint = p.hint("code_index_unused")
    assert code_hint is not None and code_hint.severity == "warning"
    assert "code.search" in code_hint.text and code_hint.evidence == {"repos": 3}
    assert code_hint.ops[0] == "code.search"
    # Warnings before infos.
    assert [h.severity for h in p.hints] == sorted(
        (h.severity for h in p.hints), key=lambda s: {"critical": 0, "warning": 1, "info": 2}[s]
    )


def test_an_object_store_agent_is_told_to_recall_by_meaning_and_move_the_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A namespace that needs a reshape: 6,606 gets, 52 searches, one lease read 116×.
    _wire(
        monkeypatch,
        _store(
            _usage(memory__get=6606, memory__search=52, memory__set=1687),
            30,
            max_gets_one_key=116,
            hot_get_key="sre/lease",
        ),
    )
    p = _profile()
    codes = _codes(p)
    assert {"recall_by_key_only", "coordination_loop"} <= codes
    assert p is not None
    loop = p.hint("coordination_loop")
    assert loop is not None and "working_memory" in loop.text
    # The sentence gives the read count, names no key and says nothing about
    # writes (the hottest written key is another row).
    assert loop.text.startswith("one key was read 116× in one session: ")
    assert "sre/lease" not in loop.text and "written" not in loop.text
    key_only = p.hint("recall_by_key_only")
    assert key_only is not None and key_only.evidence == {"gets": 6606, "recalls": 52}
    # search.query is listed as loom_search; the note names the op that is not
    assert key_only.text.endswith(" (call working_memory.set via loom_op)")


def test_a_balanced_reader_is_not_called_an_object_store(monkeypatch: pytest.MonkeyPatch) -> None:
    # clickgap: 47,119 gets to 23,973 searches — under the 5× ratio.
    _wire(
        monkeypatch,
        _store(
            _usage(memory__get=47119, memory__search=23973, memory__set=1986, run__begin=9), 1356
        ),
    )
    assert "recall_by_key_only" not in _codes(_profile())


def test_tracker_hint_needs_a_source_test_tagged_writes_and_no_qa_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _wire(monkeypatch, _store(_usage(memory__set=40), 5, tracker_tagged_sets=12), qa=True)
    p = _profile()
    assert "tracker_unused" in _codes(p)
    assert p is not None and p.hint("tracker_unused").evidence == {  # type: ignore[union-attr]
        "tracker_tagged_sets": 12,
        "sources": ["qa"],
    }
    text = p.hint("tracker_unused").text  # type: ignore[union-attr]
    assert "0 tracker.* calls" in text and "qa." not in text
    assert "the tracker source ('qa') answers tracker.similar" in text
    m.reset_cache()
    _wire(
        monkeypatch,
        _store(_usage(memory__set=40, tracker__similar=3), 5, tracker_tagged_sets=12),
        qa=True,
    )
    assert "tracker_unused" not in _codes(_profile())
    m.reset_cache()
    _wire(monkeypatch, _store(_usage(memory__set=40), 5, tracker_tagged_sets=12), qa=False)
    assert "tracker_unused" not in _codes(_profile())


def test_duplicates_need_five_and_a_tenth_of_the_writes(monkeypatch: pytest.MonkeyPatch) -> None:
    _wire(monkeypatch, _store(_usage(memory__set=100), 4, dup_sets=30))
    assert "duplicates_written" in _codes(_profile())
    m.reset_cache()
    _wire(monkeypatch, _store(_usage(memory__set=100), 4, dup_sets=3))
    assert "duplicates_written" not in _codes(_profile())


def test_every_other_rule_fires_on_its_fact_and_the_profile_keeps_eight(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _wire(
        monkeypatch,
        _store(
            _usage(
                memory__set=200,
                memory__search=20,
                code__blame_range=2,
                code__history=1,
                memory__link=4,
            ),
            12,
            abstains=9,
            huge_sets=3,
            oversized=4,
            id_keyed_sets=40,
            top_prefix_sets=12,
            top_prefix="pr-",
            conflicted_rows=3,
            writers=2,
            coord_keys=1,
            entity_rows=60,
        ),
        repos=1,
    )
    p = _profile()
    assert p is not None
    codes = _codes(p)
    expected = {
        "search_abstains",
        "checkpoints_as_memory",
        "documents_as_memories",
        "records_for_identities",
        "facts_graph_unused",
        "bisect_available",
        "runs_unused",
        "no_session_pack",
        "conflicts_pending",
    }
    # The full evaluation includes conflict guidance; the profile keeps eight hints.
    assert len(p.hints) == mentor_rules.PROFILE_MAX_HINTS
    assert codes <= expected
    assert {h.code for h in p.hints if h.severity == "warning"} == {
        "search_abstains",
        "checkpoints_as_memory",
        "documents_as_memories",
    }
    full = mentor_rules.evaluate_rules(p.usage, p.sessions, p.facts, agent=p.agent, max_hints=32)
    assert {h.code for h in full} == expected
    for h in full:
        assert len(h.text) <= mentor_rules.HINT_CHARS
        assert h.ops
        _assert_rendered_cleanly(h.text)
    # search.query is on every listing (as loom_search); the note names the op that is not
    abstains = next(h for h in full if h.code == "search_abstains")
    assert abstains.text.endswith(" (call namespace.audit via loom_op)")


def test_a_well_used_namespace_gets_no_warning(monkeypatch: pytest.MonkeyPatch) -> None:
    # A reshaped namespace: eight planes in use.
    _wire(
        monkeypatch,
        _store(
            _usage(
                memory__get=6795,
                memory__search=1633,
                memory__set=4100,
                memory__record__write=10149,
                working_memory__set=113,
                context__offload=73,
                context__pack=40,
                run__begin=12,
                code__search=2,
                facts__traverse=5,
            ),
            40,
            pack_first=40,
            writers=2,
            entity_rows=900,
            documents=12,
            records=5000,
        ),
        repos=2,
    )
    p = _profile()
    assert p is not None
    assert not [h for h in p.hints if h.severity in ("warning", "critical")], p.hints


def test_reliance_rules_fire_on_chunk_credit_missing_keys_and_read_misses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A consumer that credits 600+ chunk ids a day in
    run.complete(memories_used) and whose bulk_get misses a quarter of its
    keys is visible in the run table and the ledger's read-outcome columns;
    the mentor reads them."""
    _wire(
        monkeypatch,
        _store(
            _usage(memory__search=300, memory__bulk_get=200, run__complete=300),
            12,
            credited_keys=1000,
            credited_chunk_keys=450,
            credited_unresolvable=80,
            keys_asked=4000,
            keys_missed=1100,
        ),
    )
    p = _profile(agent="clickgap")
    assert p is not None
    codes = _codes(p)
    assert {"relied_on_chunk_ids", "relied_on_missing_keys", "reads_miss"} <= codes
    by = {h.code: h for h in p.hints}
    assert by["relied_on_chunk_ids"].severity == "warning"
    assert "450 of 1000" in by["relied_on_chunk_ids"].text
    assert "parent_memory_key" in by["relied_on_chunk_ids"].text
    assert by["relied_on_chunk_ids"].ops == ("run.complete", "memory.get")
    assert "80 of 1000" in by["relied_on_missing_keys"].text
    assert "1100 of 4000" in by["reads_miss"].text
    for h in p.hints:
        _assert_rendered_cleanly(h.text)
    # the facts come from the run table and the ledger's outcome columns
    assert any(
        "FROM loom.agent_runs FINAL" in q and "arrayJoin(memories_used)" in q for q in _last_ch.sqls
    )
    assert any("args['out_missing_n']" in q and "args['out_found']" in q for q in _last_ch.sqls)


def test_reliance_rules_stay_quiet_below_their_floors(monkeypatch: pytest.MonkeyPatch) -> None:
    _wire(
        monkeypatch,
        _store(
            _usage(memory__search=300, memory__bulk_get=200, run__complete=300),
            12,
            credited_keys=1000,
            credited_chunk_keys=50,  # 5% < 10%
            credited_unresolvable=20,  # 2% < 5%
            keys_asked=4000,
            keys_missed=400,  # 10% < 20%
        ),
    )
    codes = _codes(_profile(agent="clickgap"))
    assert not ({"relied_on_chunk_ids", "relied_on_missing_keys", "reads_miss"} & codes)


def _ledger_call(operation: str, key: str = "", **args: str) -> str:
    """One call of the agent `claude-code`, as an insert into the ledger."""
    # A request id of its own: the table drops a repeat of an identical insert.
    pairs = ", ".join(f"'{k}', '{v}'" for k, v in args.items())
    return (
        "INSERT INTO loom.agent_events (org, namespace, agent, operation, memory_key, "
        f"kind, success, args, request_id, ts) VALUES ('o', 'ns', 'claude-code', "
        f"'{operation}', '{key}', 'request', 1, map({pairs}), generateUUIDv4(), now())"
    )


def _ledger_reads(rows: list[str], sets: tuple[str, ...] = ()) -> Any:
    """The profile reads of `claude-code` over those calls, run by clickhouse-local."""
    from server.insights.store import mentor as store

    class _Local:
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            tables = [ddl("agent_events"), ddl("agent_events_private")]
            return run([*tables, *rows], sql, params)

        async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            found = await self.query_all(sql, params)
            return found[0] if found else None

    return store.ProfileReads(
        "o",
        "ns",
        "claude-code",
        7 * 86400,
        ops={"sets": sets, "gets": mentor_rules.GETS, "searches": (), "packs": ()},
        limits=dict.fromkeys(("ttl", "large", "huge", "advisory", "clip", "episodic_chars"), 1),
        ch=_Local(),
    )


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_a_hooks_reads_of_its_rows_are_not_among_the_agents_exact_key_reads() -> None:
    call = _ledger_call
    cost = "repo:315f533aed/test-cost/pytest"
    flags = "repo:315f533aed/command-flags/shell"
    rows = [
        # One read of each row a session over HTTP, the key in the column: no row yet, so
        # each misses.
        *(call("memory.get", cost, out_found="false") for _ in range(25)),
        *(call("memory.get", flags, out_found="false") for _ in range(25)),
        # Another repository's row answers.
        *(call("memory.get", "repo:9f3c2a71be/test-cost/pytest", out_found="true") for _ in "ab"),
        # The same key over MCP, which records it in `args`.
        call("memory.get", memory_key=cost, out_found="false"),
        # The agent's own reads stay counted, and so does a read that names no single key.
        call("memory.get", "team/fact", out_found="true"),
        call("memory.get", "team/gone", out_found="false"),
        call("memory.bulk_get", out_found_n="4", out_missing_n="1"),
        call("memory.search"),
    ]

    def profile(hook_keys: str | None = None) -> tuple[dict[str, int], dict[str, int], set[str]]:
        reads = _ledger_reads(rows)
        if hook_keys is not None:
            reads.params["hook_keys"] = hook_keys
        usage, facts = asyncio.run(reads.op_counts()), asyncio.run(reads.key_reads())
        hints = mentor_rules.evaluate_rules(usage, 50, facts, agent="claude-code", max_hints=32)
        return usage, facts, {h.code for h in hints}

    usage, facts, codes = profile()
    assert usage == {"memory.get": 2, "memory.bulk_get": 1, "memory.search": 1}
    assert facts == {"keys_asked": 7, "keys_missed": 2}
    assert not ({"recall_by_key_only", "reads_miss"} & codes)
    # Counted, the same rows are an agent that reads by key alone and misses.
    usage, facts, codes = profile(hook_keys="no/such/key")
    assert usage["memory.get"] == 55 and facts == {"keys_asked": 60, "keys_missed": 53}
    assert {"recall_by_key_only", "reads_miss"} <= codes


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
@pytest.mark.parametrize(
    "name", ["test-cost-wire.json", "command-flags-wire.json", "command-cost-wire.json"]
)
def test_a_hooks_write_of_its_row_is_not_a_write_about_tests(name: str) -> None:
    """The session-end hook stores each row under the session's agent, with the tags of the
    fixture the plugin's tests hold it to. A tag the plugin changes to one the mentor reads
    as a test tag fails here: one stored row would advise the agent to ask the tracker."""
    sent = json.loads((_HOOK_WIRE / name).read_text())["requests"]["memory.set"]

    def profile(body: dict[str, Any]) -> tuple[int, set[str]]:
        # The ledger's row of the request: its key, and its arguments as the ledger keeps them.
        rows = [_ledger_call("memory.set", body["memory_key"], **project_args(body))]
        reads = _ledger_reads(rows, sets=mentor_rules.SETS)
        usage, counted = asyncio.run(reads.op_counts()), asyncio.run(reads.outcomes())
        facts = {"tracker_tagged_sets": counted["tracker_tagged_sets"], "tracker_sources": ["qa"]}
        hints = mentor_rules.evaluate_rules(usage, 1, facts, agent="claude-code", max_hints=32)
        return counted["tracker_tagged_sets"], {h.code for h in hints}

    assert profile(sent) == (0, set())
    # The same write under a tag that holds the word, as the test cost row's key does.
    assert profile({**sent, "tags": [*sent["tags"], "test-cost"]}) == (1, {"tracker_unused"})


def test_a_missing_fact_keeps_its_rule_quiet_and_lands_in_skipped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = _store(_usage(memory__set=100), 4, dup_sets=50)
    store[M_OUT] = RuntimeError("ledger down")
    _wire(monkeypatch, store)
    p = _profile()
    assert p is not None
    assert "duplicates_written" not in _codes(p)
    assert any(s.startswith("outcomes:") for s in p.skipped)


def test_shape_read_is_scoped_to_the_agent_and_skips_structured_types(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _wire(monkeypatch, _store(_usage(memory__set=40), 3, oversized=2))
    p = _profile(agent="claude-code")
    assert p is not None and "documents_as_memories" in _codes(p)
    shape_sql = [q for q in ch.sqls if M_SHAPES in q]
    assert len(shape_sql) == 1
    assert "agent = {agent:String}" in shape_sql[0]
    assert "memory_type NOT IN {structured:Array(String)}" in shape_sql[0]
    hint = p.hint("documents_as_memories")
    assert hint is not None and "this agent wrote" in hint.text


def test_planes_carry_the_mentored_flag() -> None:
    assert mentor_rules.plane_mentored("code index") and mentor_rules.plane_mentored("documents")
    for plane in ("skills", "tasks", "conversations", "profile", "namespace", "erasure"):
        assert not mentor_rules.plane_mentored(plane), plane
    assert not mentor_rules.plane_mentored("nonexistent")


# --- cache ----------------------------------------------------------------------


def test_profile_cache_keeps_windows_separate_from_the_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _wire(monkeypatch, _store(_usage(memory__set=5), 1))
    default = _profile()
    hour = _profile(window_seconds=3600)
    month = _profile(window_seconds=30 * 86400)
    assert default is not None and default.window_seconds == m.WINDOW_SECONDS_DEFAULT
    assert hour is not None and hour.window_seconds == 3600
    assert month is not None and month.window_seconds == 30 * 86400

    reads = len(ch.sqls)
    assert m.cached_profile("o", "ns", "a", auth=None) is default
    assert _profile(window_seconds=3600) is hour
    assert _profile(window_seconds=30 * 86400) is month
    assert len(ch.sqls) == reads


def test_profile_is_cached_per_agent_and_a_failure_is_remembered_briefly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _wire(monkeypatch, _store(_usage(memory__set=5), 1))
    clock = [1000.0]
    monkeypatch.setattr(ttl_cache, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(m, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    asyncio.run(m.mentor_profile("o", "ns", "a", auth=None))
    n = len(ch.sqls)
    asyncio.run(m.mentor_profile("o", "ns", "a", auth=None))
    assert len(ch.sqls) == n  # cache hit
    asyncio.run(m.mentor_profile("o", "ns", "b", auth=None))
    assert len(ch.sqls) > n  # another agent is another profile
    clock[0] += 3601
    asyncio.run(m.mentor_profile("o", "ns", "a", auth=None))
    assert len(ch.sqls) > 2 * n - 1  # expired → re-read

    # A total failure: None, remembered for FAILURE_TTL_SECONDS, no re-read inside it.
    m.reset_cache()
    _wire(monkeypatch, {M_USAGE: RuntimeError("down")})
    calls: list[int] = []

    async def _boom(*a: Any, **k: Any) -> Any:
        calls.append(1)
        raise RuntimeError("down")

    monkeypatch.setattr(m, "_compute", _boom)
    clock[0] = 5.0
    assert asyncio.run(m.mentor_profile("o", "ns", "a", auth=None)) is None
    clock[0] = 6.0
    assert asyncio.run(m.mentor_profile("o", "ns", "a", auth=None)) is None
    assert len(calls) == 1  # the failure is remembered
    clock[0] = 5.0 + m.FAILURE_TTL_SECONDS + 1
    assert asyncio.run(m.mentor_profile("o", "ns", "a", auth=None)) is None
    assert len(calls) == 2  # and read again once it lapsed


def test_ttl_zero_turns_the_mentor_off(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _wire(monkeypatch, _store(_usage(memory__set=500), 9))
    monkeypatch.setattr(settings, "mentor_ttl_seconds", 0, raising=False)
    assert _profile() is None
    assert ch.sqls == []
    assert (
        m.call_hint(
            "memory.get",
            {"memory_key": "k"},
            {"found": False},
            session_key="s",
            org="o",
            namespace="ns",
            agent="a",
        )
        is None
    )


# --- warm-ups in flight ---------------------------------------------------------

# Namespaces that make their first call at once.
_BURST = 100


class _HeldCH(_CH):
    """Each read waits for `release`; `peak` is the most that waited at once."""

    def __init__(self, by_marker: dict[str, Any]) -> None:
        super().__init__(by_marker)
        self.release = asyncio.Event()
        self.reading = 0
        self.peak = 0

    async def _held(self) -> None:
        self.reading += 1
        self.peak = max(self.peak, self.reading)
        try:
            await self.release.wait()
        finally:
            self.reading -= 1

    async def query_all(self, sql: str, params: dict[str, Any] | None = None):
        await self._held()
        return await super().query_all(sql, params)

    async def query_one(self, sql: str, params: dict[str, Any] | None = None):
        await self._held()
        return await super().query_one(sql, params)


def _held_store(monkeypatch: pytest.MonkeyPatch) -> _HeldCH:
    monkeypatch.setattr(settings, "ch_pool_maxsize", 64)
    _wire(monkeypatch, {})
    ch = _HeldCH(_store(_usage(memory__set=5), 1))
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    return ch


async def _burst(ch: _HeldCH) -> dict[tuple[str, str, str], asyncio.Task[Any]]:
    """The first call of `_BURST` namespaces: the warm-ups it started, each waiting in
    its first read."""
    for i in range(_BURST):
        m.warm_profile("o", f"ns-{i}", "a", auth=None)
    started = dict(m._inflight)
    for _ in range(10):
        if ch.reading == len(started):
            break
        await asyncio.sleep(0)
    return started


def test_warm_ups_in_flight_are_bounded(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Fails when every first call starts its profile read: a burst of new namespaces
    then holds or waits for a pool slot per namespace, at request priority."""
    ch = _held_store(monkeypatch)

    async def _scenario() -> None:
        with caplog.at_level(logging.DEBUG, logger=m.log.name):
            started = await _burst(ch)
        assert len(started) == len(m._inflight) == 8 == m.warm_up_limit()
        assert ch.reading == ch.peak == 8
        ch.release.set()
        await asyncio.gather(*started.values())
        # The agent's reads run one after another and the gate is a stand-in here, so the
        # reads in flight never pass the warm-ups in flight.
        assert ch.peak == 8 and not m._inflight

    asyncio.run(_scenario())
    # Advisory work that was not started is not a warning; the debug log counts it.
    logged = [r for r in caplog.records if r.name == m.log.name]
    assert not [r for r in logged if r.levelno >= logging.WARNING]
    not_started = [r.getMessage() for r in logged if "not started" in r.getMessage()]
    assert len(not_started) == _BURST - 8
    assert f"({_BURST - 8} by this process)" in not_started[-1]


def test_a_warm_up_that_was_not_started_runs_on_a_later_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a warm-up that was not started is remembered: its identity then has no
    profile until that entry expires."""
    ch = _held_store(monkeypatch)
    skipped = ("o", f"ns-{_BURST - 1}", "a")

    async def _scenario() -> None:
        started = await _burst(ch)
        assert skipped not in started
        # No place is free yet: a repeat of the call starts nothing either.
        m.warm_profile(*skipped, auth=None)
        assert skipped not in m._inflight
        ch.release.set()
        await asyncio.gather(*started.values())
        m.warm_profile(*skipped, auth=None)
        await m._inflight[skipped]

    asyncio.run(_scenario())
    profile = m.cached_profile(*skipped, auth=None)
    assert profile is not None and profile.namespace == skipped[1]


def test_a_warm_up_that_was_not_started_caches_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a warm-up that was not started is cached, as a profile or as a failed
    read: `warm_profile` starts no read for an identity with a cache entry."""
    ch = _held_store(monkeypatch)
    started: dict[tuple[str, str, str], asyncio.Task[Any]] = {}

    async def _scenario() -> None:
        started.update(await _burst(ch))
        assert not m._cache
        ch.release.set()
        await asyncio.gather(*started.values())

    asyncio.run(_scenario())
    assert len(started) == 8 and len(m._cache) == 8
    assert all((*identity, m.WINDOW_SECONDS_DEFAULT, None, "") in m._cache for identity in started)


@pytest.mark.parametrize(("pool", "limit"), [(64, 8), (8, 1), (4, 1), (0, 8)])
def test_the_limit_follows_the_pool_size(
    monkeypatch: pytest.MonkeyPatch, pool: int, limit: int
) -> None:
    """Fails when the limit is a fixed number: it would be most of a small pool. An
    unbounded pool (0) takes the default pool's limit, and no pool's limit is 0."""
    monkeypatch.setattr(settings, "ch_pool_maxsize", pool)
    assert m.warm_up_limit() == limit


def test_a_request_statement_gets_its_slot_during_a_burst_of_warm_ups(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the warm-ups of a burst queue for the pool: with 16 slots and reads
    that hold one for 200 ms, a request's statement issued behind them finds no slot
    within `ch_pool_wait_ms` and is refused."""
    import server.core.ch as ch_mod

    class _Driver:
        """A profile read holds its connection for 200 ms; the request's statement
        returns at once."""

        async def query(self, sql: str, **_: Any) -> Any:
            if sql != "SELECT 1":
                await asyncio.sleep(0.2)
            return SimpleNamespace(column_names=(), result_rows=[])

    monkeypatch.setattr(settings, "ch_pool_maxsize", 16)
    monkeypatch.setattr(settings, "ch_pool_wait_ms", 500)
    _wire(monkeypatch, {})
    client = ch_mod.CHClient()
    client._client = _Driver()  # type: ignore[assignment]
    monkeypatch.setattr(ch_mod, "get_client", lambda: client)
    before = ch_mod.pool_reading()

    async def _scenario() -> None:
        for i in range(_BURST):
            m.warm_profile("o", f"ns-{i}", "a", auth=None)
        warm_ups = list(m._inflight.values())
        await asyncio.sleep(0.05)  # mid-burst: the first reads hold their slots
        try:
            mid = ch_mod.pool_reading()
            assert await client.query_all("SELECT 1") == []
            assert mid["in_use"] - before["in_use"] == len(warm_ups) == m.warm_up_limit() == 2
            assert mid["waiters"] == before["waiters"]
            assert ch_mod.pool_reading()["overloaded_total"] == before["overloaded_total"]
        finally:
            for task in warm_ups:
                task.cancel()
            await asyncio.gather(*warm_ups, return_exceptions=True)

    asyncio.run(_scenario())
    assert ch_mod.pool_reading()["in_use"] == before["in_use"]
    # A warm-up cancelled in a read gives its place back, as one that finished does.
    assert not m._inflight


# --- rendering ------------------------------------------------------------------


def _fake_profile(*hints: mentor_rules.Hint, **kw: Any) -> mentor_rules.MentorProfile:
    return mentor_rules.MentorProfile(
        org="o",
        namespace="ns",
        agent=kw.get("agent", "a"),
        window_seconds=604800,
        usage=kw.get("usage", {"memory.set": 10}),
        sessions=kw.get("sessions", 3),
        facts=kw.get("facts", {}),
        hints=tuple(hints),
    )


def _h(code: str, severity: str = "warning", text: str | None = None) -> mentor_rules.Hint:
    return mentor_rules.Hint(
        code=code, severity=severity, text=text or f"{code} text", ops=("memory.search",)
    )


def test_pack_section_renders_three_hints_within_the_cap_and_nothing_when_quiet() -> None:
    assert m.pack_section(None)[0] == ""
    assert m.pack_section(_fake_profile())[0] == ""
    p = _fake_profile(_h("a"), _h("b"), _h("c"), _h("d"))
    body = m.pack_section(p)[0]
    assert body.startswith("Loom mentor — a: a text · b: b text · c: c text")
    assert "d: d text" not in body and "mentor.brief" in body
    long = _fake_profile(*[_h(f"c{i}", text="x" * mentor_rules.HINT_CHARS) for i in range(3)])
    body = m.pack_section(long)[0]
    assert len(body) <= m.PACK_CHARS and body.count("·") <= 1


def test_the_pack_section_names_ops_for_the_mcp_listing_rendered_whole() -> None:
    note = " (call working_memory.set via loom_op)"
    p = _fake_profile(
        _h("a", text="search.query recalls by meaning; keep it with working_memory.set." + note),
        _h("b", text="working_memory.set holds it."),
    )
    assert "search.query" in m.pack_section(p)[0]  # HTTP: as stored
    token = m.hint_namer.set(mcp_tools.mentor_namer("core"))
    try:
        body = m.pack_section(p)[0]
    finally:
        m.hint_namer.reset(token)
    assert "loom_search recalls" in body and "search.query" not in body
    # rendered whole: each op marked once, the tail named for the listing too
    assert "(call " not in body and body.count("working_memory.set (via loom_op)") == 1
    assert body.endswith("mentor.brief (via loom_op) has the evidence")


def test_top_hint_line_reads_only_the_cache() -> None:
    assert m.top_hint_line("o", "ns", "a", auth=None) == ""
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(_h("code_index_unused")))
    assert "code_index_unused text" in m.top_hint_line("o", "ns", "a", auth=None)
    assert "mentor.brief" in m.top_hint_line("o", "ns", "a", auth=None)


# --- the per-call channel --------------------------------------------------------


def _call(
    op: str,
    args: dict[str, Any],
    result: Any,
    *,
    session: str = "s1",
    org: str = "o",
    namespace: str = "ns",
    user: str = "-",
) -> tuple[str, str] | None:
    return m.call_hint(
        op,
        args,
        result,
        session_key=session,
        org=org,
        namespace=namespace,
        user_id=user,
        agent="a",
    )


# A session's state is held in the org, namespace and user of the call: a case marked with
# this runs against another org, against another namespace of the same org and against
# another user of the same namespace, on one session key.
_elsewhere = pytest.mark.parametrize(
    "other",
    [{"org": "o2"}, {"namespace": "ns2"}, {"user": "u2"}],
    ids=["another_org", "another_namespace", "another_user"],
)


def test_the_startup_recall_gets_no_call_hint_and_uses_none_up() -> None:
    """The recall keeps only its rendered pack: a hint on it would be marked shown and
    never reach the agent, so it gets none and leaves the session's and the agent's
    shown hints as they were."""
    import contextvars

    from server.observability.consumer import mark_startup_recall

    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(_h("code_index_unused")))

    def recall() -> tuple[str, str] | None:
        mark_startup_recall()
        return _call("context.pack", {}, {}, session="recall")

    assert contextvars.copy_context().run(recall) is None
    kept = m._kept("o", "ns", "a", None)
    assert kept is not None and kept.shown == set()
    hint = _call("context.pack", {}, {}, session="recall")
    assert hint is not None and hint[0] == "code_index_unused"


def test_the_dashboard_and_the_assistant_get_no_call_hint() -> None:
    miss = {"found": False}
    for consumer in ("loom-ui", "loom-assistant"):
        args = {"memory_key": "deploy_window", "consumer": consumer}
        assert _call("memory.get", args, miss, session=f"silent-{consumer}") is None
    assert _call("memory.get", {"memory_key": "deploy_window"}, miss, session="loud") is not None


def test_get_miss_says_nothing_when_the_answer_names_the_user_that_holds_the_key() -> None:
    """A miss whose answer names the user the key is live under is no "no row at that
    key": the answer's own `next` says how to read it."""
    held = {"found": False, "next": "No row of this key without a user_id; ..."}
    assert _call("memory.get", {"memory_key": "deploy_window"}, held, session="held") is None


def test_get_miss_fires_once_per_session() -> None:
    hint = _call("memory.get", {"memory_key": "deploy_window"}, {"found": False})
    # the hint points at the call's own key, never a copy the clip could change
    assert hint is not None and hint[0] == "get_miss" and "no row at that key" in hint[1]
    assert "search.query" in hint[1]
    assert _call("memory.get", {"memory_key": "other"}, {"found": False}) is None
    assert _call("memory.get", {"memory_key": "other"}, {"found": False}, session="s2") is not None
    # A found row says nothing.
    assert (
        _call("memory.get", {"memory_key": "k"}, {"found": True, "value": "v"}, session="s3")
        is None
    )


def test_set_rules_duplicate_large_value_and_churn() -> None:
    dup = _call("memory.set", {"memory_key": "k", "value": "v"}, {"duplicate_of": "k0"})
    assert dup is not None and dup[0] == "set_duplicate" and "duplicate_of" in dup[1]
    big = _call("memory.set", {"memory_key": "k2", "value": "x" * 5000}, {"memory_id": "1"})
    assert big is not None and big[0] == "set_large_value" and "knowledge.upsert" in big[1]
    for i in range(4):
        assert (
            _call(
                "memory.set",
                {"memory_key": "hot", "value": str(i)},
                {"memory_id": "1"},
                session="s9",
            )
            is None
        )
    churn = _call(
        "memory.set", {"memory_key": "hot", "value": "5"}, {"memory_id": "1"}, session="s9"
    )
    assert churn is not None and churn[0] == "set_churn" and "working_memory" in churn[1]


@_elsewhere
def test_set_churn_counts_a_keys_sets_in_one_org_namespace_user_and_session(
    other: dict[str, str],
) -> None:
    hot = {"memory_key": "hot", "value": "v"}
    stored = {"memory_id": "1"}
    for _ in range(4):
        assert _call("memory.set", hot, stored) is None
    assert _call("memory.set", hot, stored, **other) is None
    churn = _call("memory.set", hot, stored)
    assert churn is not None and churn[0] == "set_churn" and "5 times" in churn[1]


@_elsewhere
def test_a_code_is_said_once_a_session_in_each_org_namespace_and_user(
    other: dict[str, str],
) -> None:
    miss = {"found": False}
    here = _call("memory.get", {"memory_key": "k"}, miss)
    assert here is not None and here[0] == "get_miss"
    there = _call("memory.get", {"memory_key": "k"}, miss, **other)
    assert there is not None and there[0] == "get_miss"
    assert _call("memory.get", {"memory_key": "k2"}, miss) is None
    assert _call("memory.get", {"memory_key": "k2"}, miss, **other) is None


@_elsewhere
def test_the_session_cap_counts_the_hints_of_one_org_namespace_and_user(
    monkeypatch: pytest.MonkeyPatch, other: dict[str, str]
) -> None:
    monkeypatch.setattr(settings, "mentor_max_hints_per_session", 1, raising=False)
    here = _call("memory.get", {"memory_key": "k"}, {"found": False})
    assert here is not None and here[0] == "get_miss"
    dup = {"memory_key": "k", "value": "v"}
    assert _call("memory.set", dup, {"duplicate_of": "k0"}) is None
    there = _call("memory.set", dup, {"duplicate_of": "k0"}, **other)
    assert there is not None and there[0] == "set_duplicate"


def test_a_caller_with_no_session_is_counted_under_its_org_namespace_and_agent() -> None:
    """The three names are held apart, so a `/` inside one of them joins no two callers."""
    for org, namespace, agent in (("a/b", "c", "d"), ("a", "b", "c/d")):
        hint = m.call_hint(
            "memory.get",
            {"memory_key": "k"},
            {"found": False},
            session_key="",
            org=org,
            namespace=namespace,
            agent=agent,
        )
        assert hint is not None and hint[0] == "get_miss"


def test_a_sessions_state_counts_the_sets_of_a_bounded_number_of_keys() -> None:
    """A key the session set before its entry was full keeps its count and reaches
    `set_churn`; a key first set once the entry is full is not counted."""
    stored = {"memory_id": "1"}
    hot = {"memory_key": "hot", "value": "v"}
    assert _call("memory.set", hot, stored) is None
    for i in range(mentor_rules.SET_KEYS_MAX + 10):
        assert _call("memory.set", {"memory_key": f"k{i}", "value": "v"}, stored) is None
    held = m._session("o", "ns", "-", "s1")["set_counts"]
    digest = mentor_rules._set_key_digest
    assert len(held) == mentor_rules.SET_KEYS_MAX and digest("hot") in held
    late = {"memory_key": "late", "value": "v"}
    assert [_call("memory.set", late, stored) for _ in range(6)] == [None] * 6
    assert len(held) == mentor_rules.SET_KEYS_MAX and digest("late") not in held
    assert [_call("memory.set", hot, stored) for _ in range(3)] == [None] * 3
    churn = _call("memory.set", hot, stored)
    assert churn is not None and churn[0] == "set_churn" and "5 times" in churn[1]


def test_run_over_budget_fires_only_when_run_get_names_a_budget() -> None:
    run = {"status": "active", "budget_usd": 2.0}
    within = {"run": run, "over_budget": [], "cost_usd": 0.4, "elapsed_seconds": 30}
    assert _call("run.get", {"run_id": "r1"}, within) is None
    over = {"run": run, "over_budget": ["cost"], "cost_usd": 2.5, "elapsed_seconds": 30}
    hint = _call("run.get", {"run_id": "r1"}, over, session="s2")
    assert hint is not None and hint[0] == "run_over_budget"
    assert "cost budget ($2.50 of $2.00 spent)" in hint[1] and "run.complete" in hint[1]


def test_run_over_budget_names_only_the_budgets_it_went_past() -> None:
    run = {"status": "active", "budget_usd": 0.005, "budget_seconds": 60}
    time_only = {"run": run, "over_budget": ["time"], "cost_usd": 0.0, "elapsed_seconds": 90}
    hint = _call("run.get", {"run_id": "r1"}, time_only, session="s-time")
    assert hint is not None and "time budget (1m 30s of 60s)" in hint[1] and "$" not in hint[1]
    both = {"run": run, "over_budget": ["cost", "time"], "cost_usd": 0.0062, "elapsed_seconds": 90}
    hint = _call("run.get", {"run_id": "r1"}, both, session="s-both")
    # A sub-cent budget is shown as it is, not as $0.00.
    expected = "cost and time budgets ($0.0062 of $0.005 spent, 1m 30s of 60s)"
    assert hint is not None and expected in hint[1]


def test_run_over_budget_shows_a_spend_just_past_the_budget() -> None:
    run = {"status": "active", "budget_usd": 1.0}
    just_over = {"run": run, "over_budget": ["cost"], "cost_usd": 1.000004}
    hint = _call("run.get", {"run_id": "r1"}, just_over, session="s-just")
    assert hint is not None and "$1.000004 of $1.00 spent" in hint[1]
    # A budget is not rounded up past the spend either.
    run = {"status": "active", "budget_usd": 1.235}
    just_over = {"run": run, "over_budget": ["cost"], "cost_usd": 1.23516}
    hint = _call("run.get", {"run_id": "r1"}, just_over, session="s-odd")
    assert hint is not None and "$1.23516 of $1.235 spent" in hint[1]


def test_run_over_budget_spells_a_large_spend_in_dollars() -> None:
    run = {"status": "active", "budget_usd": 10000.0}
    big = {"run": run, "over_budget": ["cost"], "cost_usd": 12345.0}
    hint = _call("run.get", {"run_id": "r1"}, big, session="s-big")
    assert hint is not None and "$12,345.00 of $10,000.00 spent" in hint[1]


def test_run_over_budget_spells_a_long_time_budget_as_the_runs_page_does() -> None:
    run = {"status": "active", "budget_seconds": 3600}
    over = {"run": run, "over_budget": ["time"], "elapsed_seconds": 5400}
    hint = _call("run.get", {"run_id": "r1"}, over, session="s-long")
    assert hint is not None and "time budget (1h 30m of 60m 0s)" in hint[1]


@pytest.mark.parametrize("status", ["completed", "failed", "cancelled"])
def test_run_over_budget_says_nothing_about_a_closed_run(status: str) -> None:
    closed = {"run": {"status": status}, "over_budget": ["time"], "elapsed_seconds": 90}
    assert _call("run.get", {"run_id": "r1"}, closed, session=f"s-{status}") is None


def test_search_abstain_points_at_the_plane_the_namespace_has() -> None:
    # No cached profile: nothing to say, and a background read is scheduled (not run here).
    assert _call("memory.search", {"query": "q"}, {"abstain": True, "hits": []}) is None
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(facts={"repos": 2, "documents": 0}))
    hint = _call("memory.search", {"query": "q"}, {"abstain": True}, session="s2")
    assert hint is not None and hint[0] == "search_abstain_code" and "code.symbol" in hint[1]
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(facts={"repos": 0, "documents": 7}))
    hint = _call("memory.search", {"query": "q"}, {"abstain": True}, session="s3")
    assert hint is not None and hint[0] == "search_abstain_knowledge" and "7 documents" in hint[1]
    # A search that answered says nothing.
    assert _call("memory.search", {"query": "q"}, {"abstain": False}, session="s4") is None


def test_profile_hints_ride_calls_once_each_up_to_the_session_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(*[_h(f"r{i}") for i in range(8)]))
    monkeypatch.setattr(settings, "mentor_max_hints_per_session", 3, raising=False)
    seen = []
    for _ in range(6):
        hint = _call("memory.list", {}, {"items": []}, session="cap")
        if hint:
            seen.append(hint[0])
    assert seen == ["r0", "r1", "r2"]


def test_call_hint_never_raises_on_odd_input() -> None:
    # The contract is "no exception"; an odd input may still earn a hint.
    hint = _call("memory.get", {"memory_key": object()}, object())
    assert hint is None or (isinstance(hint, tuple) and all(isinstance(p, str) for p in hint))
    assert _call("memory.set", {"value": {"a": [1, 2]}}, None) is None


# --- the ledger row ----------------------------------------------------------------


def test_the_hint_code_reaches_the_ledger_projection() -> None:
    from server.observability.event_args import IDENTIFIER_KEYS, project_result

    assert "hint_code" in IDENTIFIER_KEYS
    assert project_result({"hint_code": "get_miss", "value": "secret"}) == {
        "out_hint_code": "get_miss"
    }
    ledger.set_hint_context("set_churn")
    assert ledger.current_hint_code() == "set_churn"
    ledger.set_hint_context("")
    assert ledger.current_hint_code() == ""


def test_emit_agent_event_carries_the_current_hint_code(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.observability import ledger

    rows: list[Any] = []

    class _Emitter:
        def emit(self, ev: Any) -> None:
            rows.append(ev)

    monkeypatch.setattr(ledger, "get_emitter", lambda: _Emitter())
    ledger.set_hint_context("get_miss")
    try:
        ledger.emit_agent_event(
            op_name="memory.get",
            identity={
                "org": "o",
                "namespace": "ns",
                "agent": "a",
                "user_id": "-",
                "session_id": "s",
            },
            request_id="r",
            latency_ms=1,
            success=True,
            error_code="",
            raw_args={"memory_key": "k"},
        )
    finally:
        ledger.set_hint_context("")
    assert rows and rows[0].args.get("out_hint_code") == "get_miss"


# --- the transports -----------------------------------------------------------------


def test_mcp_helper_attaches_the_hint_and_publishes_the_code() -> None:
    hint = mcp_outcome._mentor_hint(
        "memory.get",
        {"org": "o", "namespace": "ns", "agent": "a", "memory_key": "k"},
        {"found": False},
        "mcp-session-1",
        mcp_tools.mentor_namer(None),
    )
    assert hint is not None and hint[0] == "get_miss"
    assert ledger.current_hint_code() == "get_miss"
    # Same session, same code: nothing more, and the context is cleared.
    assert (
        mcp_outcome._mentor_hint(
            "memory.get",
            {"org": "o", "namespace": "ns", "memory_key": "k2"},
            {"found": False},
            "mcp-session-1",
            mcp_tools.mentor_namer(None),
        )
        is None
    )
    assert ledger.current_hint_code() == ""


def test_http_helper_rides_the_hint_as_headers() -> None:
    from fastapi import Response

    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import http

    op = OPERATIONS_BY_NAME["memory.get"]
    resp = Response()
    http._mentor_headers(
        op,
        {"org": "o", "namespace": "ns", "agent": "a", "memory_key": "k", "session_id": "h1"},
        {"found": False},
        resp,
    )
    assert resp.headers["X-Loom-Hint-Code"] == "get_miss"
    assert "search.query" in resp.headers["X-Loom-Hint"]
    assert ledger.current_hint_code() == "get_miss"
    ledger.set_hint_context("")


def _mcp_code(body: dict[str, Any], mcp_session_id: str) -> str | None:
    """The hint code an MCP `memory.get` miss with this body is told, or None."""
    hint = mcp_outcome._mentor_hint(
        "memory.get", body, {"found": False}, mcp_session_id, mcp_tools.mentor_namer(None)
    )
    return hint[0] if hint else None


def _http_code(body: dict[str, Any]) -> str | None:
    """The hint code an HTTP `memory.get` miss with this body is told, or None."""
    from fastapi import Response

    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import http

    resp = Response()
    http._mentor_headers(OPERATIONS_BY_NAME["memory.get"], body, {"found": False}, resp)
    return resp.headers.get("X-Loom-Hint-Code")


_HERE = {"org": "o", "namespace": "ns", "agent": "a", "memory_key": "k"}
_THERE = {"org": "o2", "namespace": "ns2", "agent": "a", "memory_key": "k"}


def test_mcp_helper_holds_a_sessions_hints_in_the_org_and_namespace_of_the_call() -> None:
    try:
        assert _mcp_code(_HERE, "mcp-session-1") == "get_miss"
        assert _mcp_code(_THERE, "mcp-session-1") == "get_miss"
        assert _mcp_code(_HERE, "mcp-session-1") is None
        assert _mcp_code(_THERE, "mcp-session-1") is None
    finally:
        ledger.set_hint_context("")


def test_http_helper_holds_a_sessions_hints_in_the_org_and_namespace_of_the_call() -> None:
    try:
        assert _http_code({**_HERE, "session_id": "h1"}) == "get_miss"
        assert _http_code({**_THERE, "session_id": "h1"}) == "get_miss"
        assert _http_code({**_HERE, "session_id": "h1"}) is None
        assert _http_code({**_THERE, "session_id": "h1"}) is None
    finally:
        ledger.set_hint_context("")


def test_http_callers_with_no_session_hold_one_state_per_agent() -> None:
    try:
        assert _http_code(_HERE) == "get_miss"
        assert _http_code(_HERE) is None
        assert _http_code({**_HERE, "agent": "b"}) == "get_miss"
    finally:
        ledger.set_hint_context("")


def test_http_org_namespace_and_session_are_held_apart_when_a_name_holds_a_slash() -> None:
    try:
        for org, namespace, session in (("a/b", "c", "d"), ("a", "b", "c/d")):
            body = {**_HERE, "org": org, "namespace": namespace, "session_id": session}
            assert _http_code(body) == "get_miss"
        # With no session the agent's name stands in for it, held apart the same way.
        for org, namespace, agent in (("a/b", "c", "d"), ("a", "b", "c/d")):
            body = {**_HERE, "org": org, "namespace": namespace, "agent": agent}
            assert _http_code(body) == "get_miss"
    finally:
        ledger.set_hint_context("")


_transports = pytest.mark.parametrize("transport", ["http", "mcp"])


def _told(
    transport: str, op_name: str, body: dict[str, Any], result: dict[str, Any], session: str = "s1"
) -> tuple[str, str] | None:
    """The hint a call of `op_name` is told over `transport` under the session id
    `session`: the MCP session's id, or the HTTP body's `session_id`."""
    if transport == "mcp":
        return mcp_outcome._mentor_hint(
            op_name, body, result, session, mcp_tools.mentor_namer(None)
        )
    from fastapi import Response

    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import http

    resp = Response()
    http._mentor_headers(OPERATIONS_BY_NAME[op_name], {**body, "session_id": session}, result, resp)
    code = resp.headers.get("X-Loom-Hint-Code")
    return (code, resp.headers["X-Loom-Hint"]) if code else None


@_transports
def test_a_call_whose_namespace_the_gate_did_not_check_is_told_nothing_and_holds_no_state(
    transport: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The gate admits `memory.verify` under no namespace, so until its handler's check
    notes one the mentor is handed none for it: whatever namespace the call names, it is
    told nothing, holds no session state, marks no profile hint said and starts no
    profile read."""
    import contextvars

    from server.core import request_work
    from server.operations.registry import OPERATIONS_BY_NAME

    op = OPERATIONS_BY_NAME["memory.verify"]
    assert op.skip_namespace_authz and "namespace" in op.input_model.model_fields
    warmed: list[tuple[str, ...]] = []
    monkeypatch.setattr(m, "warm_profile", lambda *identity, **_k: warmed.append(identity))
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(_h("code_index_unused")))
    by_id = {"org": "o", "namespace": "ns", "agent": "a", "memory_id": "m1"}

    def admitted_under_no_namespace() -> tuple[list[tuple[str, str] | None], str]:
        request_work.begin().admitted = ("o", "-")
        # The agent whose profile is cached, then one with no profile cached.
        told = [
            _told(transport, op.name, {**by_id, "agent": agent}, {"found": False})
            for agent in ("a", "b")
        ]
        return told, ledger.current_hint_code()

    told, published = contextvars.copy_context().run(admitted_under_no_namespace)
    kept = m._kept("o", "ns", "a", None)
    assert kept is not None
    assert (told, published, len(m._sessions), kept.shown, warmed) == (
        [None, None],
        "",
        0,
        set(),
        [],
    )


@_transports
def test_a_call_whose_namespace_the_gate_checked_is_told_its_hints(transport: str) -> None:
    from server.operations.registry import OPERATIONS_BY_NAME

    assert not OPERATIONS_BY_NAME["memory.list"].skip_namespace_authz
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(_h("code_index_unused")))
    here = {"org": "o", "namespace": "ns", "agent": "a"}
    try:
        of_the_profile = _told(transport, "memory.list", here, {"items": []})
        assert of_the_profile is not None and of_the_profile[0] == "code_index_unused"
        miss = _told(transport, "memory.get", {**here, "memory_key": "k"}, {"found": False})
        assert miss is not None and miss[0] == "get_miss"
    finally:
        ledger.set_hint_context("")
    assert len(m._sessions) == 1


@contextmanager
def _named_by(way: str, user: str) -> Iterator[dict[str, str]]:
    """What names `user` on a call: a `user_id` in its body, or a token pinned to the user,
    which its row names whatever `user_id` its body holds."""
    if way == "body":
        yield {"user_id": user}
        return
    pinned = AuthInfo(
        subject=f"sa:{user}",
        org="o",
        namespaces=("ns",),
        roles=(),
        is_service_account=True,
        read_user_id=user,
    )
    token = current_auth_var.set(pinned)
    try:
        yield {"user_id": "u9"}
    finally:
        current_auth_var.reset(token)


@_transports
@pytest.mark.parametrize("way", ["body", "token"])
def test_a_sessions_hints_are_counted_for_each_user_of_a_namespace(
    transport: str, way: str
) -> None:
    """Two users of one namespace under one session id, each named by its body or by the
    token it is pinned in: each has its own count of a key's sets and its own codes said."""
    hot = {**_HERE, "memory_key": "hot", "value": "v"}
    stored, miss = {"memory_id": "1"}, {"found": False}

    def code(user: str, op_name: str, body: dict[str, Any], result: dict[str, Any]) -> str | None:
        with _named_by(way, user) as names:
            hint = _told(transport, op_name, {**body, **names}, result)
        return hint[0] if hint else None

    try:
        assert [code("u1", "memory.set", hot, stored) for _ in range(4)] == [None] * 4
        assert code("u2", "memory.set", hot, stored) is None
        assert code("u1", "memory.set", hot, stored) == "set_churn"
        misses = [code(user, "memory.get", _HERE, miss) for user in ("u1", "u2", "u1", "u2")]
        assert misses == ["get_miss", "get_miss", None, None]
    finally:
        ledger.set_hint_context("")
    digest = mentor_rules._set_key_digest("hot")
    assert m._session("o", "ns", "u1", "s1")["set_counts"] == {digest: 5}
    assert m._session("o", "ns", "u2", "s1")["set_counts"] == {digest: 1}


@_transports
def test_one_users_session_is_told_a_code_once_and_set_churn_at_the_fifth_set(
    transport: str,
) -> None:
    user = {**_HERE, "user_id": "u1"}
    hot = {**user, "memory_key": "hot", "value": "v"}
    try:
        sets = [_told(transport, "memory.set", hot, {"memory_id": "1"}) for _ in range(5)]
        assert sets[:4] == [None] * 4
        assert sets[4] is not None and sets[4][0] == "set_churn" and "5 times" in sets[4][1]
        misses = [_told(transport, "memory.get", user, {"found": False}) for _ in range(2)]
        assert misses[0] is not None and misses[0][0] == "get_miss" and misses[1] is None
    finally:
        ledger.set_hint_context("")


# --- context.pack -------------------------------------------------------------------


def _pack(monkeypatch: pytest.MonkeyPatch, **kw: Any) -> Any:
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    async def _none(*a: Any, **k: Any) -> Any:
        raise RuntimeError("section off in this test")

    for target in (
        "server.memory.app.working_memory.handle_working_memory_render",
        "server.memory.app.stack.handle_memory_stack",
        "server.memory.app.profile.handle_profile_render",
        "server.memory.store.list_by_namespace",
    ):
        monkeypatch.setattr(target, _none)
    from server.memory.app import namespace_health as nh

    async def _healthy(*a: Any, **k: Any) -> Any:
        return None

    monkeypatch.setattr(nh, "namespace_health", _healthy)
    inp = ContextPackInput(org="o", namespace="ns", agent="a", mode="startup", **kw)
    return asyncio.run(handle_context_pack(inp))


def test_pack_renders_the_mentor_section_and_stays_silent_otherwise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prof = _fake_profile(_h("code_index_unused"), _h("runs_unused", "info"))

    async def _p(*a: Any, **k: Any) -> Any:
        return prof

    monkeypatch.setattr(m, "mentor_profile", _p)
    out = _pack(monkeypatch)
    assert "mentor" in out.sections
    assert out.sections["mentor"].startswith("Loom mentor — code_index_unused")
    assert out.section_meta["mentor"]["codes"] == ["code_index_unused", "runs_unused"]
    assert "mentor" in out.stable_sections

    async def _quiet(*a: Any, **k: Any) -> Any:
        return _fake_profile()

    monkeypatch.setattr(m, "mentor_profile", _quiet)
    assert "mentor" not in _pack(monkeypatch).sections

    async def _fail(*a: Any, **k: Any) -> Any:
        raise RuntimeError("down")

    monkeypatch.setattr(m, "mentor_profile", _fail)
    assert "mentor" not in _pack(monkeypatch).sections  # failure-isolated

    monkeypatch.setattr(m, "mentor_profile", _p)
    assert "mentor" not in _pack(monkeypatch, only_sections=["profile"]).sections


# --- mentor.brief ---------------------------------------------------------------------


def test_mentor_brief_over_mcp_names_ops_for_the_listing(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.insights.api.models_mentor import MentorBriefInput

    note = " (call working_memory.set via loom_op)"
    hint = _h("a", text="search.query recalls by meaning; keep it with working_memory.set." + note)

    async def _p(*a: Any, **k: Any) -> Any:
        return _fake_profile(hint)

    monkeypatch.setattr(m, "mentor_profile", _p)
    monkeypatch.setattr(handler, "get_client", lambda: _CH())
    token = m.hint_namer.set(mcp_tools.mentor_namer("core"))
    try:
        out = asyncio.run(
            handler.handle_mentor_brief(MentorBriefInput(org="o", namespace="ns", agent="a"))
        )
    finally:
        m.hint_namer.reset(token)
    text = out.hints[0].text
    assert "loom_search recalls" in text and "(call " not in text
    assert "working_memory.set (via loom_op)" in text
    whens = " ".join(plane.when for plane in out.planes)
    assert "search.query" not in whens and "loom_search" in whens


def test_the_skills_and_tasks_lines_are_named_for_each_listing() -> None:
    when_of = {plane: when for _, plane, when, _ in mentor_rules.PLANES}
    skills, tasks = when_of["skills"], when_of["tasks"]
    for when in (skills, tasks):
        _assert_rendered_cleanly(when)

    def named(when: str, toolset: str) -> str:
        return mcp_tools.mentor_text_for_toolset(when, toolset)

    # Neither core nor coding lists any of the five: each is marked as reached through loom_op.
    for toolset in ("core", "coding"):
        for op in ("skill.list", "skill.get"):
            assert f"{op} (via loom_op)" in named(skills, toolset), (toolset, op)
        for op in ("inbox.list", "task.pull", "task.create"):
            assert f"{op} (via loom_op)" in named(tasks, toolset), (toolset, op)
    # The tasks toolset lists the three task tools by name; the skill ops stay marked.
    on_tasks = named(tasks, "tasks")
    for tool in ("loom_inbox_list", "loom_task_pull", "loom_task_create"):
        assert tool in on_tasks, on_tasks
    assert "(via loom_op)" not in on_tasks
    for op in ("skill.list", "skill.get"):
        assert f"{op} (via loom_op)" in named(skills, "tasks"), op
    # A read-only connection routes no write: the two writes stay plain dotted names.
    readonly = named(tasks, "readonly")
    assert "inbox.list (via loom_op)" in readonly
    for op in ("task.pull", "task.create"):
        assert op in readonly and f"{op} (via loom_op)" not in readonly, readonly
    for op in ("skill.list", "skill.get"):
        assert f"{op} (via loom_op)" in named(skills, "readonly"), op


def test_mentor_brief_lists_skills_and_tasks_with_the_agents_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.api.models_mentor import MentorBriefInput

    usage = {"memory.set": 10}

    async def _p(*a: Any, **k: Any) -> Any:
        return _fake_profile(usage=usage)

    monkeypatch.setattr(m, "mentor_profile", _p)
    monkeypatch.setattr(handler, "get_client", lambda: _CH())

    def brief() -> Any:
        return asyncio.run(
            handler.handle_mentor_brief(MentorBriefInput(org="o", namespace="ns", agent="a"))
        )

    quiet = {p.plane: p for p in brief().planes}
    assert quiet["skills"].calls == 0 and quiet["tasks"].calls == 0

    # task.counts is counted with the rest: a coding-agent plugin's session-start hook sends it
    # under the session's agent, and the ledger cannot tell that call from the agent's own.
    usage.update(
        {"skill.get": 3, "skill.list": 1, "task.pull": 2, "inbox.list": 1, "task.counts": 4}
    )
    out = brief()
    names = [p.plane for p in out.planes]
    assert len(names) == len(set(names)), names
    at = names.index("skills")
    assert names[at - 1 : at + 3] == ["conflicts", "skills", "tasks", "conversations"]
    planes = {p.plane: p for p in out.planes}
    skills, tasks = planes["skills"], planes["tasks"]
    assert (skills.calls, skills.available, skills.mentored) == (4, True, False)
    # The profile reads no inbox, so the mentor cannot tell whether the namespace has one.
    assert (tasks.calls, tasks.available, tasks.mentored) == (7, None, False)
    assert planes["claims"].calls == 10
    # Without a namer (HTTP, the SDKs, the CLI) each line reads as stored.
    when_of = {plane: when for _, plane, when, _ in mentor_rules.PLANES}
    assert (skills.when, tasks.when) == (when_of["skills"], when_of["tasks"])
    rows = [line.split() for line in handler.render_table(out).splitlines()]
    assert ["skills", "4", "yes"] in [row[:3] for row in rows]
    assert ["tasks", "7", "-"] in [row[:3] for row in rows]


def test_mentor_brief_returns_the_profile_planes_and_adoption(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.api.models_mentor import MentorBriefInput
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport.mcp_descriptions import TOOL_DESCRIPTIONS

    assert "mentor.brief" in OPERATIONS_BY_NAME and "mentor.brief" in TOOL_DESCRIPTIONS
    prof = _fake_profile(
        _h("code_index_unused"),
        usage={"memory.set": 10, "memory.search": 2},
        facts={
            "repos": 2,
            "documents": 0,
            "records": 0,
            "entity_rows": 3,
            "conflicted_rows": 0,
        },
    )

    async def _p(*a: Any, **k: Any) -> Any:
        return prof

    async def _backlog(org: str, namespace: str, **kw: Any) -> dict[str, dict[str, int]]:
        assert (org, namespace, kw["op"]) == ("o", "ns", "mentor.brief")
        return {
            "pending_judgement": {"plugin_captured": 0, "caller_written": 1, "unknown": 2},
            "resolver_judged": {"plugin_captured": 0, "caller_written": 0, "unknown": 3},
            "cosine_only": {"plugin_captured": 0, "caller_written": 0, "unknown": 4},
        }

    monkeypatch.setattr(m, "mentor_profile", _p)
    monkeypatch.setattr("server.memory.app.conflicts_ops.conflict_backlog", _backlog)
    ch = _CH(
        {
            "args['out_hint_code'] != ''": [
                {"session_id": "s1", "code": "get_miss", "first_ts": 10},
                {"session_id": "s2", "code": "get_miss", "first_ts": 10},
                {"session_id": "s2", "code": "code_index_unused", "first_ts": 11},
                {"session_id": "s3", "code": "get_miss", "first_ts": 10},
            ],
            "session_id IN {sessions:Array(String)}": [
                {"session_id": "s1", "operation": "memory.search", "last_ts": 12},
                {"session_id": "s2", "operation": "memory.search", "last_ts": 5},
                {"session_id": "s2", "operation": "memory.get", "last_ts": 9},
                # s3 searched before the hint AND after it: the last call decides.
                {"session_id": "s3", "operation": "memory.search", "last_ts": 30},
            ],
        }
    )
    monkeypatch.setattr(handler, "get_client", lambda: ch)
    out = asyncio.run(
        handler.handle_mentor_brief(MentorBriefInput(org="o", namespace="ns", agent="a"))
    )
    assert out.agent == "a" and out.healthy is False
    assert [h.code for h in out.hints] == ["code_index_unused"]
    # The hint names the plane of its ops (here memory.search's), so the dashboard can link
    # it to its page.
    assert [(h.ops, h.plane) for h in out.hints] == [(["memory.search"], "claims")]
    planes = {p.plane: p for p in out.planes}
    assert planes["claims"].calls == 12 and planes["code index"].available is True
    assert planes["documents"].available is False and planes["tracker"].available is None
    assert planes["erasure"].mentored is False and planes["code index"].mentored is True
    assert out.conflict_backlog["pending_judgement"]["unknown"] == 2
    assert out.conflict_backlog["resolver_judged"]["unknown"] == 3
    assert out.conflict_backlog["cosine_only"]["unknown"] == 4
    # A named agent is used as given; the writers list rode along (empty here).
    assert out.agent == "a" and out.agent_defaulted is False
    adoption = {a.code: (a.shown_sessions, a.followed_sessions) for a in out.adoption}
    # s1 and s3 searched after the hint (followed); s2 only before it (not followed).
    assert adoption == {"get_miss": (3, 2), "code_index_unused": (1, 0)}
    # Only client-named sessions are shown sessions; the follow-up
    # read asks for the LAST call of each op, not the first.
    shown_sql = next(s for s in ch.sqls if "args['out_hint_code'] != ''" in s)
    later_sql = next(s for s in ch.sqls if "session_id IN {sessions:Array(String)}" in s)
    assert "session_id NOT IN ('', '-', '*')" in shown_sql and "max(ts) AS last_ts" in later_sql
    table = handler.render_table(out)
    assert "code_index_unused" in table and "adoption" in table and "code index" in table


M_EVIDENCE = "AS returned_hits"
M_INDEXED = "SELECT uniqExact(user_id, session_id, memory_key) AS n"
M_RETENTION = "FROM loom.namespaces FINAL"
M_REPORTED = "SELECT uniqExact(k) AS n FROM ("
M_GRADED = "SELECT count() AS n FROM loom.agent_runs FINAL"
# Every evidence read answering, for a test about one of them.
_EVIDENCE_ROWS: dict[str, Any] = {
    M_EVIDENCE: [{"attempts": 1, "successes": 1, "committed_writes": 0, "returned_hits": 0}],
    M_INDEXED: [{"n": 0}],
    M_REPORTED: [{"n": 0}],
    M_GRADED: [{"n": 0}],
}


def _brief(monkeypatch: pytest.MonkeyPatch, ch: _CH, **facts: Any) -> Any:
    from server.insights.api.models_mentor import MentorBriefInput

    async def _p(*a: Any, **k: Any) -> Any:
        return _fake_profile(facts=facts)

    monkeypatch.setattr(m, "mentor_profile", _p)
    monkeypatch.setattr(handler, "get_client", lambda: ch)
    return asyncio.run(
        handler.handle_mentor_brief(MentorBriefInput(org="o", namespace="ns", agent="a"))
    )


def test_mentor_brief_climbs_the_evidence_ladder_from_attempt_to_outcome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = {
        "attempts": 40,
        "successes": 37,
        "committed_writes": 12,
        "returned_hits": 9,
        "oldest_row": datetime(2026, 1, 2),
    }
    ch = _CH(
        {
            M_EVIDENCE: [calls],
            M_INDEXED: [{"n": 11}],
            M_REPORTED: [{"n": 4}],
            M_GRADED: [{"n": 2}],
            M_RETENTION: [{"retention_days": 0}],
        }
    )
    # The cached profile's own count is not what the ladder reports: it reads live.
    out = _brief(monkeypatch, ch, credited_keys=99)
    ladder = {e.rung: (e.count, e.source) for e in out.usage_evidence}
    assert list(ladder) == [
        "attempt",
        "success",
        "committed_write",
        "indexed_write",
        "returned_hit",
        "client_acknowledged",
        "task_outcome",
    ]
    assert ladder["attempt"] == (40, "server") and ladder["success"] == (37, "server")
    assert ladder["committed_write"] == (12, "server") and ladder["returned_hit"] == (9, "server")
    assert ladder["indexed_write"] == (11, "server")
    # What the agent said it relied on is its own report.
    assert ladder["client_acknowledged"] == (4, "client")
    # Graded runs are the grader's report, not something Loom checked.
    assert ladder["task_outcome"] == (2, "client")
    assert out.ledger_from == datetime(2026, 1, 2)
    rows = handler.render_table(out).splitlines()
    (attempt_row,) = [r for r in rows if r.startswith("attempt ")]
    assert attempt_row.split()[1:3] == ["40", "server"]


def test_the_ladder_counts_the_window_of_the_profile_the_brief_reports(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.api.models_mentor import MentorBriefInput

    async def _p(*a: Any, **k: Any) -> Any:
        return _fake_profile()  # cached over 7 days

    ch = _CH(_EVIDENCE_ROWS)
    monkeypatch.setattr(m, "mentor_profile", _p)
    monkeypatch.setattr(handler, "get_client", lambda: ch)
    out = asyncio.run(
        handler.handle_mentor_brief(
            MentorBriefInput(org="o", namespace="ns", agent="a", window_seconds=30 * 86400)
        )
    )
    assert out.window_seconds == 604800
    windows = {
        marker: p["win"]
        for sql, p in zip(ch.sqls, ch.params, strict=True)
        for marker in (M_EVIDENCE, M_INDEXED, M_REPORTED, M_GRADED)
        if marker in sql and p
    }
    assert windows == dict.fromkeys((M_EVIDENCE, M_INDEXED, M_REPORTED, M_GRADED), 604800)


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_indexed_writes_count_memories_first_created_in_the_window() -> None:
    from server.insights.store import mentor as store

    def memory(user: str, key: str, days_ago: int, version: int) -> str:
        return (
            "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key, "
            f"value, version, created_at) VALUES ('o', 'ns', 'a', '{user}', '-', '{key}', 'v', "
            f"{version}, now() - INTERVAL {days_ago} DAY)"
        )

    def embedding(user: str, key: str, dim: int, version: int) -> str:
        # Written now, as every version's embedding row is; the codec needs full vectors.
        return (
            "INSERT INTO loom.memory_embeddings (org, namespace, agent, user_id, session_id, "
            "memory_key, embedding_model, embedding_dim, embedding, memory_key_embedding, "
            "status, version, created_at) SELECT 'o', 'ns', 'a', "
            f"'{user}', '-', '{key}', 'm', {dim}, v, v, 'active', {version}, now() "
            "FROM (SELECT arrayWithConstant(3072, toBFloat16(0)) AS v)"
        )

    class _Local:
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            setup = ["SET enable_quantized_codec = 1", ddl("memory"), ddl("memory_embeddings")]
            return run([*setup, *rows], sql, params)

    rows = [
        # u1's old key, revised today: not created in the window.
        memory("u1", "pref/tz", 60, 2),
        embedding("u1", "pref/tz", 3072, 2),
        # u2 created the same key today and it is not embedded yet.
        memory("u2", "pref/tz", 0, 1),
        embedding("u2", "pref/tz", 0, 1),
        # u3, u4 and u5 each created and embedded the same key today: three memories.
        *(
            row
            for user in ("u3", "u4", "u5")
            for row in (memory(user, "pref/lang", 0, 1), embedding(user, "pref/lang", 3072, 1))
        ),
    ]
    n = asyncio.run(store.indexed_writes("o", "ns", "a", 7 * 86400, model="m", ch=_Local()))
    assert n == 3


def test_the_namespace_retention_wins_over_the_ledger_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "retention_agent_events_days", 30)
    ch = _CH({**_EVIDENCE_ROWS, M_RETENTION: [{"retention_days": 7}]})
    assert _brief(monkeypatch, ch).ledger_retention_days == 7
    ch = _CH({**_EVIDENCE_ROWS, M_RETENTION: [{"retention_days": 0}]})
    out = _brief(monkeypatch, ch)
    assert out.skipped == []
    assert out.ledger_retention_days == 30
    assert "the call ledger keeps 30d of rows" in handler.render_table(out)
    # Kept until deleted: no retention line.
    monkeypatch.setattr(settings, "retention_agent_events_days", 0)
    kept = _brief(monkeypatch, _CH({**_EVIDENCE_ROWS, M_RETENTION: [{"retention_days": 0}]}))
    assert kept.ledger_retention_days == 0
    assert "the call ledger keeps" not in handler.render_table(kept)


def test_a_failed_retention_read_leaves_the_retention_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    out = _brief(monkeypatch, _CH({**_EVIDENCE_ROWS, M_RETENTION: RuntimeError("down")}))
    assert out.ledger_retention_days is None and "retention: RuntimeError" in out.skipped


def test_an_embedder_that_fails_leaves_only_the_indexed_rung_uncounted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def broken() -> Any:
        raise RuntimeError("no embedder")

    monkeypatch.setattr(handler, "get_embedder", broken)
    ch = _CH({**_EVIDENCE_ROWS, M_RETENTION: [{"retention_days": 0}]})
    out = _brief(monkeypatch, ch)
    ladder = {e.rung: e.count for e in out.usage_evidence}
    assert ladder["indexed_write"] is None and ladder["attempt"] == 1
    assert out.skipped == ["indexed_writes: RuntimeError"]


def test_a_brief_about_no_agent_in_particular_has_no_ladder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.api.models_mentor import MentorBriefInput

    async def _p(*a: Any, **k: Any) -> Any:
        return _fake_profile(agent="-")

    monkeypatch.setattr(m, "mentor_profile", _p)
    ch = _CH(_EVIDENCE_ROWS)
    monkeypatch.setattr(handler, "get_client", lambda: ch)
    out = asyncio.run(
        handler.handle_mentor_brief(MentorBriefInput(org="o", namespace="ns", agent="-"))
    )
    assert out.usage_evidence == [] and not [q for q in ch.sqls if M_EVIDENCE in q]


def test_a_failed_evidence_read_leaves_its_rungs_uncounted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _CH(
        {
            **_EVIDENCE_ROWS,
            M_INDEXED: [{"n": 3}],
            M_RETENTION: [{"retention_days": 0}],
            M_EVIDENCE: RuntimeError("down"),
            M_REPORTED: RuntimeError("x"),
        }
    )
    degradations.begin()
    out = _brief(monkeypatch, ch)
    ladder = {e.rung: e.count for e in out.usage_evidence}
    assert ladder["attempt"] is None and ladder["returned_hit"] is None
    assert ladder["client_acknowledged"] is None
    # The other reads still answer.
    assert ladder["indexed_write"] == 3 and ladder["task_outcome"] == 0
    assert out.skipped == ["calls: RuntimeError", "reported_keys: RuntimeError"]
    assert sorted(degradations.current()) == [
        "mentor.brief: calls_unread (RuntimeError)",
        "mentor.brief: reported_keys_unread (RuntimeError)",
    ]
    assert out.ledger_from is None and out.ledger_retention_days == 0


def test_mentor_brief_when_the_mentor_is_off_is_an_honest_empty_brief(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.api.models_mentor import MentorBriefInput

    monkeypatch.setattr(settings, "mentor_ttl_seconds", 0, raising=False)
    ch = _CH({**_EVIDENCE_ROWS, M_RETENTION: [{"retention_days": 0}]})
    monkeypatch.setattr(handler, "get_client", lambda: ch)
    degradations.begin()
    out = asyncio.run(
        handler.handle_mentor_brief(MentorBriefInput(org="o", namespace="ns", agent="a"))
    )
    assert out.healthy is True and out.hints == [] and out.skipped == ["profile: unavailable"]
    # The ladder reads no profile, so it still answers.
    assert {e.rung: e.count for e in out.usage_evidence}["attempt"] == 1
    # A mentor turned off is no fallback.
    assert degradations.current() == []


@pytest.mark.parametrize(("org", "namespace"), [("o", ""), ("", "ns")])
def test_a_brief_for_an_empty_scope_names_no_failed_profile_read(
    monkeypatch: pytest.MonkeyPatch, org: str, namespace: str
) -> None:
    """`mentor_profile` reads nothing for an empty org or namespace: no fallback."""
    from server.insights.api.models_mentor import MentorBriefInput

    monkeypatch.setattr(settings, "mentor_ttl_seconds", 60, raising=False)
    ch = _CH({**_EVIDENCE_ROWS, M_RETENTION: [{"retention_days": 0}]})
    monkeypatch.setattr(handler, "get_client", lambda: ch)
    degradations.begin()
    out = asyncio.run(
        handler.handle_mentor_brief(MentorBriefInput(org=org, namespace=namespace, agent="a"))
    )
    assert out.skipped == ["profile: unavailable"]
    assert degradations.current() == []


def test_a_profile_whose_read_failed_is_named_in_degraded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.api.models_mentor import MentorBriefInput

    async def _failed(*_a: Any, **_k: Any) -> Any:
        return None  # what `mentor_profile` answers for a failed or remembered read

    monkeypatch.setattr(settings, "mentor_ttl_seconds", 60, raising=False)
    monkeypatch.setattr(m, "mentor_profile", _failed)
    ch = _CH({**_EVIDENCE_ROWS, M_RETENTION: [{"retention_days": 0}]})
    monkeypatch.setattr(handler, "get_client", lambda: ch)
    degradations.begin()
    out = asyncio.run(
        handler.handle_mentor_brief(MentorBriefInput(org="o", namespace="ns", agent="a"))
    )
    assert out.skipped == ["profile: unavailable"]
    assert degradations.current() == ["mentor.brief: profile_unread"]


def test_planes_cover_every_registered_op_prefix() -> None:
    from server.operations.registry import ALL_OPERATIONS

    when_of = {plane: when for _, plane, when, _ in mentor_rules.PLANES}
    mapped = 0
    for op in ALL_OPERATIONS:
        plane = mentor_rules.plane_of(op.name)
        # Ops outside the plane table fall back to their own prefix; the
        # planes an agent is mentored about all have a "when".
        if plane in when_of:
            mapped += 1
            assert when_of[plane]
    # Positive control: most ops map to a mentored plane, so the loop checks something.
    assert mapped >= len(ALL_OPERATIONS) // 2, (mapped, len(ALL_OPERATIONS))


# --- shape rules and identity ---------------------------------


_TRACE = (
    "Traceback (most recent call last):\n"
    '  File "/app/server/memory/app/handlers.py", line 42, in handle\n'
    "    x = y()\n"
    '  File "/app/server/x.py", line 9, in y\n'
    "    raise ValueError('boom')\n"
    "ValueError: boom"
)
_CH_TRACE = (
    "DB::Exception: Memory limit exceeded. Stack trace:\n"
    "0. 0x00007f0 DB::Exception::Exception(...) @ 0x0000000012a in /usr/bin/clickhouse\n"
    "1. 0x00007f1 DB::MemoryTracker::allocImpl(long, bool) @ 0x0000000012b in /usr/bin/clickhouse\n"
    "2. 0x00007f2 DB::StorageMergeTree::merge(...) @ 0x0000000012c in /usr/bin/clickhouse\n"
)


def test_shape_detectors() -> None:
    assert mentor_rules.looks_like_identifier_query("StorageSharedMergeTree::merge")
    assert mentor_rules.looks_like_identifier_query("handle_memory_set")
    assert mentor_rules.looks_like_identifier_query("server/memory/app/handlers.py")
    assert mentor_rules.looks_like_identifier_query("getClient()")
    assert not mentor_rules.looks_like_identifier_query(
        "what did we decide about the deploy window"
    )
    assert not mentor_rules.looks_like_identifier_query("")
    assert mentor_rules.looks_like_stack_trace(_TRACE) and mentor_rules.looks_like_stack_trace(
        _CH_TRACE
    )
    assert not mentor_rules.looks_like_stack_trace(
        "The deploy failed with an error: timeout after 30 s."
    )
    assert mentor_rules.issue_references(
        "fixes #81234; see https://github.com/x/y/pull/81300 and (#77)"
    ) == [
        "81234",
        "81300",
    ]
    assert mentor_rules.issue_references("room 101 on floor #2") == []


def test_stack_trace_written_as_a_memory_is_pointed_at_the_plane_the_namespace_has() -> None:
    seed_profile(
        ("o", "ns", "a"), 10**12, _fake_profile(facts={"repos": 1, "tracker_sources": ["qa"]})
    )
    hint = _call("memory.set", {"memory_key": "crash/1", "value": _CH_TRACE}, {"memory_id": "1"})
    assert hint is not None and hint[0] == "set_stack_trace"
    assert "code.trace" in hint[1] and "tracker.similar" in hint[1]
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(facts={"repos": 0, "tracker_sources": []}))
    hint = _call(
        "memory.set", {"memory_key": "crash/2", "value": _TRACE}, {"memory_id": "1"}, session="s2"
    )
    assert hint is not None and hint[0] == "set_stack_trace" and "context.offload" in hint[1]
    # A trace beats the length rule for the same write.
    hint = _call(
        "memory.set", {"memory_key": "crash/3", "value": _TRACE + "x" * 5000}, {}, session="s3"
    )
    assert hint is not None and hint[0] == "set_stack_trace"


def test_an_issue_number_in_a_write_points_at_tracker_item_or_records() -> None:
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(facts={"tracker_sources": ["qa"]}))
    hint = _call(
        "memory.set", {"memory_key": "pr-81234", "value": "CI red on #81234"}, {"memory_id": "1"}
    )
    assert hint is not None and hint[0] == "set_issue_reference" and "tracker.item" in hint[1]
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(facts={"tracker_sources": []}))
    hint = _call(
        "memory.set",
        {"memory_key": "note", "value": "see /pull/512"},
        {"memory_id": "1"},
        session="s2",
    )
    assert (
        hint is not None
        and hint[0] == "set_issue_reference"
        and "memory_schema.register" in hint[1]
    )
    assert (
        _call(
            "memory.set",
            {"memory_key": "note2", "value": "room #2"},
            {"memory_id": "1"},
            session="s3",
        )
        is None
    )


def test_an_identifier_query_to_memory_is_redirected_when_the_index_exists() -> None:
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(facts={"repos": 2}))
    hint = _call(
        "memory.search", {"query": "StorageSharedMergeTree::merge"}, {"abstain": False, "hits": []}
    )
    assert hint is not None and hint[0] == "search_identifier_query" and "code.symbol" in hint[1]
    # A question stays a memory question even when thin.
    assert (
        _call(
            "memory.search",
            {"query": "why did we pick postgres"},
            {"abstain": False, "hits": []},
            session="s2",
        )
        is None
    )
    # A rich answer is not redirected.
    assert (
        _call(
            "memory.search",
            {"query": "handle_memory_set"},
            {"abstain": False, "hits": [{"k": 1}]},
            session="s3",
        )
        is None
    )
    # No index: the abstain rule speaks instead, or nothing.
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(facts={"repos": 0, "documents": 0}))
    assert (
        _call("memory.search", {"query": "handle_memory_set"}, {"abstain": True}, session="s4")
        is None
    )


def test_an_unnamed_agent_is_told_to_name_itself(monkeypatch: pytest.MonkeyPatch) -> None:
    _wire(monkeypatch, _store(_usage(memory__set=50, memory__search=10), 3))
    p = _profile(agent="-")
    assert p is not None and "agent_unnamed" in _codes(p)
    m.reset_cache()
    _wire(monkeypatch, _store(_usage(memory__set=50, memory__search=10), 3))
    assert "agent_unnamed" not in _codes(_profile(agent="claude-code"))


def test_code_index_availability_is_the_readable_repos_not_the_org_total(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _wire(monkeypatch, _store(_usage(memory__set=40), 3))
    from server.code.domain.index import repos as _repos

    monkeypatch.setattr(
        _repos,
        "configured_repos",
        lambda: [
            SimpleNamespace(
                org="o",
                namespace="code-private",
                repo="acme/secret",
                classification="restricted",
                org_readable=False,
            ),
            SimpleNamespace(
                org="other",
                namespace="code-x",
                repo="x/y",
                classification="standard",
                org_readable=True,
            ),
        ],
    )
    # The org's one entry is hidden from the caller; the other org's is never asked about.
    gate_lists(monkeypatch, {"code-private": None})
    p = _profile()
    assert p is not None
    assert p.facts["repos"] == 0
    assert "code_index_unused" not in _codes(p)
    assert ch.sqls  # the read happened
    m.reset_cache()
    monkeypatch.setattr(
        _repos,
        "configured_repos",
        lambda: [
            SimpleNamespace(
                org="o",
                namespace="ns",
                repo="acme/own",
                classification="restricted",
                org_readable=False,
            )
        ],
    )
    p = _profile()
    assert p is not None and p.facts["repos"] == 1 and "code_index_unused" in _codes(p)


def test_call_hint_ops_cover_every_per_call_code() -> None:
    codes = {
        "get_miss",
        "search_identifier_query",
        "search_abstain_code",
        "search_abstain_knowledge",
        "set_duplicate",
        "set_large_value",
        "set_churn",
        "set_stack_trace",
        "set_issue_reference",
        "run_over_budget",
    }
    assert set(mentor_rules.CALL_HINT_OPS) == codes
    assert handler.CALL_HINT_OPS is mentor_rules.CALL_HINT_OPS


# --- first production hour: profile hints once per agent per TTL, not per session ---------


def test_a_profile_hint_is_said_once_per_agent_not_once_per_session() -> None:
    seed_profile(
        ("o", "ns", "a"), 10**12, _fake_profile(_h("duplicates_written"), _h("runs_unused", "info"))
    )
    first = _call("memory.list", {}, {"items": []}, session="s1")
    assert first is not None and first[0] == "duplicates_written"
    second = _call("memory.list", {}, {"items": []}, session="s2")
    assert (
        second is not None and second[0] == "runs_unused"
    )  # the next code, not the same one again
    assert _call("memory.list", {}, {"items": []}, session="s3") is None
    # A recomputed profile starts a fresh "already said" set.
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(_h("duplicates_written")))
    again = _call("memory.list", {}, {"items": []}, session="s4")
    assert again is not None and again[0] == "duplicates_written"
    # Per-call rules stay per session.
    assert _call("memory.get", {"memory_key": "k"}, {"found": False}, session="s5") is not None
    assert _call("memory.get", {"memory_key": "k"}, {"found": False}, session="s6") is not None


def test_profile_hints_ride_only_calls_about_the_agents_work() -> None:
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(_h("facts_graph_unused", "info")))
    assert _call("ui.vitals", {}, {"ok": True}, session="t1") is None
    assert _call("cost.budget_status", {}, {"ok": True}, session="t1") is None
    assert _call("grants.pending_for_me", {}, {"rows": []}, session="t1") is None
    hint = _call("memory.search", {"query": "q"}, {"hits": [{"k": 1}]}, session="t1")
    assert hint is not None and hint[0] == "facts_graph_unused"


def test_the_dashboards_own_traffic_is_never_mentored() -> None:
    seed_profile(("o", "ns", "loom-ui"), 10**12, _fake_profile(_h("documents_as_memories")))
    assert (
        m.call_hint(
            "memory.get",
            {"memory_key": "k"},
            {"found": False},
            session_key="u1",
            org="o",
            namespace="ns",
            agent="loom-ui",
        )
        is None
    )
    assert (
        m.call_hint(
            "memory.get",
            {"memory_key": "k", "consumer": "loom-ui"},
            {"found": False},
            session_key="u2",
            org="o",
            namespace="ns",
            agent="a",
        )
        is None
    )


def test_handshake_warms_the_profile_when_nothing_is_cached(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warmed: list[tuple[str, str, str]] = []
    monkeypatch.setattr(m, "warm_profile", lambda o, n, a, **_k: warmed.append((o, n, a)))

    async def _defaults(auth: Any, client_name: Any) -> dict[str, str]:
        return {"org": "o", "namespace": "ns", "agent": "a"}

    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr(mcp_primer, "_caller_defaults", _defaults)
    assert asyncio.run(mcp_primer._mentor_line(None)) == ""
    assert warmed == [("o", "ns", "a")]
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(_h("code_index_unused")))
    line = asyncio.run(mcp_primer._mentor_line(None))
    assert "code_index_unused" in line and len(warmed) == 1


@pytest.mark.parametrize(
    "facts",
    [{"repos": 1, "tracker_sources": ["qa"]}, {"repos": 1}, {"tracker_sources": ["qa"]}, {}],
)
def test_a_fixed_text_call_hint_fits_whole_with_its_note(facts: dict[str, Any]) -> None:
    """MCP strips the note, so a clip would leave the agent cut advice: these fit."""
    # the longest issue number the reference pattern takes
    args = {"memory_key": "bugs/9", "value": _TRACE + "\nsee #1234567"}
    for rule in (mentor_rules._rule_set_stack_trace, mentor_rules._rule_set_issue_reference):
        out = rule("memory.set", args, {}, facts, {})
        assert out is not None, rule.__name__
        assert len(out[1]) <= mentor_rules.HINT_CHARS, out[1]
        assert mentor_rules.clip_keeping_note(out[1]) == out[1]
        _assert_rendered_cleanly(out[1])
        names = re.findall(rf"\b{mcp_op.OP_MENTION}\b", mentor_rules.without_listing_note(out[1]))
        for toolset in ("core", "coding"):
            rendered = mcp_tools.mentor_text_for_toolset(out[1], toolset)
            assert len(rendered) <= mentor_rules.HINT_CHARS + len(names) * len(" (via loom_op)")


def test_a_clipped_call_hint_keeps_its_note_whole() -> None:
    note = " (call code.trace via loom_op)"
    text = mentor_rules.clip_keeping_note("x " * 200 + "code.trace." + note)
    assert len(text) <= mentor_rules.HINT_CHARS and text.endswith("…" + note)


@pytest.mark.parametrize(
    ("sources", "answers"),
    [
        (["support-ci"], "the tracker source ('support-ci') answers"),
        (
            ["support-ci", "support-qa", "support-tickets"],
            "tracker sources ('support-ci', +2) answer",
        ),
    ],
)
def test_the_tracker_hint_names_one_source_and_counts_the_rest(
    sources: list[str], answers: str
) -> None:
    facts = {"tracker_tagged_sets": 12, "tracker_sources": sources}
    (hint,) = [
        h
        for h in mentor_rules.evaluate_rules({"memory.set": 40}, 5, facts, max_hints=32)
        if h.code == "tracker_unused"
    ]
    assert hint.text == (
        f"12 test/flaky/ci writes, 0 tracker.* calls: {answers} tracker.similar, "
        "tracker.duplicate_check, tracker.flaky, tracker.test_signal. "
        "(call tracker.similar via loom_op)"
    )
    assert hint.evidence == {"tracker_tagged_sets": 12, "sources": sources}


def test_the_initialize_instructions_mark_each_op_once_with_a_mentor_line(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The rules and the cached mentor line are rendered apart; joined, each op is
    still marked on its first mention only."""

    async def _defaults(*_args: Any) -> dict[str, str]:
        return {"org": "o", "namespace": "ns", "agent": "a"}

    monkeypatch.setattr(mcp_primer, "_caller_defaults", _defaults)
    text = "keep it with working_memory.set" + mentor_rules._unlisted(("working_memory.set",))
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(_h("scratch_unused", text=text)))
    joined = asyncio.run(mcp_primer._initialize_instructions(None, "core"))
    assert "keep it with working_memory.set" in joined
    assert (
        joined.count("working_memory.set` (via loom_op)")
        + joined.count("working_memory.set (via loom_op)")
        == 1
    )


def test_the_coordination_sentence_is_counts_and_quotes_nothing() -> None:
    c = mentor_rules._Ctx(
        usage={},
        sessions=2,
        facts={"max_sets_one_key": 12, "max_gets_one_key": 40},
        agent="a",
    )
    sentence = mentor_rules._coordination_sentence(c, True, True)
    assert sentence == "one key was written 12× and another was read 40× in one session"
    assert "'" not in sentence


def test_an_echoed_value_that_spells_a_note_is_not_taken_for_one() -> None:
    fake = "x (call memory.clear via loom_op)"
    text = mentor_rules.clip_keeping_note(
        f"this write duplicates {mentor_rules._quoted(fake)}: revise."
    )
    assert text.endswith(": revise.")
    assert "(call memory.clear via loom_op)" in mcp_tools.mentor_text_for_toolset(text, "core")


def test_following_the_reading_hint_through_search_query_clears_it() -> None:
    """The reading rules advise search.query, so a search.query call counts as a recall."""
    keyed = {"memory.get": 60}
    rules = mentor_rules.evaluate_rules
    before = {h.code for h in rules(keyed, 3, {}, agent="a", max_hints=32)}
    after = {h.code for h in rules({**keyed, "search.query": 20}, 3, {}, agent="a", max_hints=32)}
    assert "recall_by_key_only" in before and "recall_by_key_only" not in after


@pytest.mark.parametrize(
    "key",
    [
        "tracker.flaky",
        "user's memory.get",
        "a\nmemory.apply",
        "s tracker.flaky now",
        "k" * 190 + " memory.apply" + "x" * 100,
    ],
)
def test_an_echoed_key_comes_through_rendering_as_written(key: str) -> None:
    # a hint the length budget clips keeps the value's closing quote
    text = mentor_rules.clip_keeping_note(mentor_rules._quoted(key) + " was set 5 times")
    rendered = mcp_tools.mentor_text_for_toolset(text, "core")
    assert rendered == text and "\n" not in text and text.endswith("was set 5 times")


def test_a_call_hint_on_mcp_names_ops_for_its_listing() -> None:
    args = {"org": "o", "namespace": "ns", "agent": "a", "memory_key": "k"}
    core = mcp_outcome._mentor_hint(
        "memory.get", args, {"found": False}, "s-core", mcp_tools.mentor_namer("core")
    )
    coding = mcp_outcome._mentor_hint(
        "memory.get", args, {"found": False}, "s-coding", mcp_tools.mentor_namer("coding")
    )
    assert core is not None and coding is not None
    assert "loom_search recalls by meaning" in core[1] and "memory.list (via loom_op)" in core[1]
    assert "loom_search recalls by meaning" in coding[1] and "(call " not in coding[1]


def test_no_hint_text_writes_an_op_as_a_call_or_names_a_hidden_op() -> None:
    """The handshake renders hint texts as it renders tool descriptions, so no prose
    names an op MCP does not serve."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.operations.toolsets import _MCP_HIDDEN_OPS

    tree = ast.parse(Path(mentor_rules.__file__).read_text())
    prose = [n.value for n in ast.walk(tree) if isinstance(n, ast.Constant) and " " in str(n.value)]
    for text in prose:
        for name, paren in re.findall(rf"\b({OP_MENTION})(\(?)", str(text)):
            if name not in OPERATIONS_BY_NAME:
                continue
            assert not paren, f"{name}( in {text!r}"
            assert name not in _MCP_HIDDEN_OPS, text
    # a plane's `when` carries no note, so it names no hidden op at all
    for _, _, when, _ in mentor_rules.PLANES:
        assert not any(op in when for op in _MCP_HIDDEN_OPS), when


def test_the_handshake_mentor_line_names_ops_for_its_listing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A hint's ops are named as the connection's listing names them, and the
    core-listing note the stored text carries does not ride along."""

    async def _defaults(auth: Any, client_name: Any) -> dict[str, str]:
        return {"org": "o", "namespace": "ns", "agent": "a"}

    monkeypatch.setattr(mcp_primer, "_caller_defaults", _defaults)
    # the stored text carries the note _unlisted writes for an op core leaves out
    note = mentor_rules._unlisted(("working_memory.set",))
    assert note
    text = "keep it with working_memory.set" + note
    seed_profile(("o", "ns", "a"), 10**12, _fake_profile(_h("scratch_unused", text=text)))
    core = asyncio.run(mcp_primer._mentor_line(None, None, "core"))
    coding = asyncio.run(mcp_primer._mentor_line(None, None, "coding"))
    assert "keep it with working_memory.set (via loom_op)" in core and "(call " not in core
    assert "keep it with loom_working_memory_set" in coding and "(call " not in coding
    assert "`mentor.brief` (via loom_op)" in core


def test_brief_for_an_anonymous_caller_is_about_the_top_writer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.api.models_mentor import MentorBriefInput

    seen: list[str] = []

    async def _p(org: str, ns: str, agent: str, **kw: Any) -> Any:
        seen.append(agent)
        return _fake_profile(_h("code_index_unused"), agent=agent)

    monkeypatch.setattr(m, "mentor_profile", _p)
    ch = _CH(
        {
            "GROUP BY agent ORDER BY n DESC": [
                {"agent": "claude-code", "n": 224},
                {"agent": "obs-verify", "n": 12},
            ],
            "args['out_hint_code'] != ''": [],
        }
    )
    monkeypatch.setattr(handler, "get_client", lambda: ch)
    out = asyncio.run(
        handler.handle_mentor_brief(MentorBriefInput(org="o", namespace="ns", agent="-"))
    )
    assert out.agent == "claude-code" and out.agent_defaulted is True
    assert out.agents == ["claude-code", "obs-verify"]
    assert seen == ["claude-code"]
    assert "most active writer" in handler.render_table(out)
    # The dashboard's own name is anonymous too.
    out = asyncio.run(
        handler.handle_mentor_brief(MentorBriefInput(org="o", namespace="ns", agent="loom-ui"))
    )
    assert out.agent == "claude-code" and out.agent_defaulted is True
    # A real name is used as given.
    out = asyncio.run(
        handler.handle_mentor_brief(MentorBriefInput(org="o", namespace="ns", agent="sre-bot"))
    )
    assert (
        out.agent == "sre-bot"
        and out.agent_defaulted is False
        and out.agents == ["claude-code", "obs-verify"]
    )
    # Anonymous writers, the dashboard and the assistant are excluded from the writers read.
    writers_sql = [q for q in ch.sqls if "GROUP BY agent ORDER BY n DESC" in q][0]
    assert (
        "agent NOT IN {anon:Array(String)}" in writers_sql
        and "consumer NOT IN {inspectors:Array(String)}" in writers_sql
    )
    # Every ledger read the brief makes leaves the inspectors out, by a bound parameter.
    ledger = [
        (sql, p) for sql, p in zip(ch.sqls, ch.params, strict=True) if "loom.agent_events" in sql
    ]
    assert ledger
    for sql, p in ledger:
        assert "consumer NOT IN {inspectors:Array(String)}" in sql, sql
        assert p["inspectors"] == ["loom-ui", "loom-assistant", "loom-cli-inspect"]


# --- a public tracker namespace's brief -----------------------------


def test_placeholder_session_ids_are_not_sessions(monkeypatch: pytest.MonkeyPatch) -> None:
    """clickgap names a session on `run.begin` alone; every other call carries
    '-'. Read as sessions, those placeholders would make a week of calls one
    session (a hot key) and every run.begin a one-call session "never opened
    with a pack"."""
    ch = _wire(monkeypatch, _store(_usage(memory__get=5000, memory__search=13000), 1655))
    p = _profile()
    assert p is not None
    for marker in (M_SESS, M_FIRST, M_HOT):
        sql = next(s for s in ch.sqls if marker in s)
        assert "session_id NOT IN ('', '-', '*')" in sql, marker
    first_sql = next(s for s in ch.sqls if M_FIRST in s)
    assert "HAVING uniqExact(operation) >= 2" in first_sql


def test_a_long_row_read_in_a_loop_is_recall_not_a_lease(monkeypatch: pytest.MonkeyPatch) -> None:
    # A 1.8 KB finding read 75× in one session (a curation pass) is a memory
    # recalled by key; the working_memory advice would drop its embedding.
    _wire(
        monkeypatch,
        _store(
            _usage(memory__get=500, memory__search=600),
            30,
            max_gets_one_key=75,
            hot_get_key="finding_h_pr119211_001",
            hot_key_chars=1814,
        ),
    )
    p = _profile()
    assert p is not None and "coordination_loop" not in _codes(p)
    assert p.facts["hot_get_key_chars"] == 1814
    m.reset_cache()
    # The same reads of a short value are a lease.
    _wire(
        monkeypatch,
        _store(
            _usage(memory__get=500, memory__search=600),
            30,
            max_gets_one_key=75,
            hot_get_key="sre/lease",
            hot_key_chars=58,
        ),
    )
    p = _profile()
    assert p is not None and "coordination_loop" in _codes(p)


def test_coordination_sentence_gives_each_key_its_own_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _wire(
        monkeypatch,
        _store(
            _usage(memory__set=300, memory__get=300, memory__search=300),
            30,
            max_sets_one_key=12,
            hot_set_key="a/lease",
            max_gets_one_key=40,
            hot_get_key="b/pointer",
            hot_key_chars=20,
        ),
    )
    p = _profile()
    assert p is not None
    loop = p.hint("coordination_loop")
    assert loop is not None
    assert loop.text.startswith("one key was written 12× and another was read 40× in one session: ")
    assert "key" not in loop.evidence and loop.evidence["hot_get_key_chars"] == 20
    m.reset_cache()
    _wire(
        monkeypatch,
        _store(
            _usage(memory__set=300, memory__get=300, memory__search=300),
            30,
            max_sets_one_key=12,
            hot_set_key="a/lease",
            max_gets_one_key=40,
            hot_get_key="a/lease",
        ),
    )
    p = _profile()
    assert p is not None
    loop = p.hint("coordination_loop")
    assert loop is not None
    assert loop.text.startswith("one key was written 12× and read 40× in one session: ")


def _tiers(*specs: tuple[str, str, str]) -> list[SimpleNamespace]:
    return [
        SimpleNamespace(org="o", namespace=ns, repo=repo, classification=cls, org_readable=False)
        for ns, repo, cls in specs
    ]


def test_code_index_counts_distinct_repos_the_listing_shows_as_readable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Nine release tiers of one repository are one repo, and an entry `code.repos`
    lists request-only or hides is not counted."""
    from server.code.domain.index import repos as _repos

    tiers = [(f"code-ch-26-{n}", "acme/ch", "standard") for n in range(1, 10)]
    entries = _tiers(
        *tiers, ("code-go", "acme/go", "standard"), ("code-private", "acme/private", "restricted")
    )

    def counted(answers: dict[str, bool | None]) -> mentor_rules.MentorProfile:
        m.reset_cache()
        _wire(monkeypatch, _store(_usage(memory__set=40, memory__search=30), 5))
        monkeypatch.setattr(_repos, "configured_repos", lambda: entries)
        gate_lists(monkeypatch, answers)
        p = _profile()
        assert p is not None
        return p

    p = counted({"code-go": False, "code-private": None})
    assert p.facts["repos"] == 1 and p.facts["repo_entries"] == 9
    hint = p.hint("code_index_unused")
    assert hint is not None and hint.text.startswith("1 indexed repo and 0 code.* calls")
    assert "acme/" not in hint.text
    # Nothing listed as readable: configured entries alone do not make the plane available.
    p = counted(dict.fromkeys((c.namespace for c in entries), False))
    assert p.facts["repos"] == 0 and p.facts["repo_entries"] == 0
    assert "code_index_unused" not in _codes(p)
    # Three distinct repos: counted, none named.
    p = counted({})
    assert p.facts["repos"] == 3 and p.facts["repo_entries"] == 11
    hint = p.hint("code_index_unused")
    assert hint is not None and hint.text.startswith("3 indexed repos and 0 code.* calls")
    assert "acme/" not in hint.text


def test_the_models_code_calls_in_a_readable_code_namespace_count_as_use(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A model's own `code.*` call over MCP names no agent, so the ledger holds it under
    (code namespace, '-'): the agent's rows never see it. It counts by the token subject,
    for the subjects the agent called under, in the code namespaces `code.repos` lists to
    the caller as readable. A plugin hook's calls, over HTTP, do not."""
    from server.code.domain.index import repos as _repos

    entries = _tiers(("code-a", "acme/a", "standard"), ("code-b", "acme/b", "standard"))
    calls = [{"operation": "code.symbol", "n": 4}, {"operation": "code.search", "n": 2}]

    def run_with(
        answers: dict[str, bool | None], code_calls: list[dict[str, Any]]
    ) -> tuple[mentor_rules.MentorProfile, _CH]:
        m.reset_cache()
        ch = _wire(
            monkeypatch,
            _store(_usage(memory__set=40, memory__search=30), 5, code_calls=code_calls),
        )
        monkeypatch.setattr(_repos, "configured_repos", lambda: entries)
        gate_lists(monkeypatch, answers)
        p = _profile()
        assert p is not None
        return p, ch

    p, ch = run_with({}, calls)
    assert "code_index_unused" not in _codes(p)
    assert p.usage["code.symbol"] == 4 and p.usage["code.search"] == 2
    assert p.usage["memory.set"] == 40
    sql = next(s for s in ch.sqls if M_CODE_CALLS in s)
    params = ch.params[ch.sqls.index(sql)]
    assert "namespace IN {code_ns:Array(String)}" in sql
    # The subjects are the agent's, read inside the statement: the process holds none.
    # The first eight by name; the rows that carry no subject count for a caller bound to
    # no principal, as this one is.
    assert "subject IN (SELECT DISTINCT subject FROM " in sql
    assert "AND (subject != '' OR {no_subject:Bool}) ORDER BY subject LIMIT 8)" in sql
    assert "subjects" not in params and params["no_subject"] is True
    assert "LIMIT 400" in sql and "ts >= now() - INTERVAL" in sql
    # A hook's calls come over HTTP: only the model's own, over MCP, are counted.
    assert "AND transport = 'mcp'" in sql
    # The agent is named twice: by the subjects read, and to leave out its own rows, which
    # are `op_counts`'s.
    assert sql.count("agent = {agent:String}") == 2 and "AND NOT (namespace = {ns:String}" in sql
    assert params["code_ns"] == ["code-a", "code-b"]
    assert (params["org"], params["ns"], params["agent"]) == ("o", "ns", "a")
    # Only the namespaces listed as readable are asked for.
    p, ch = run_with({"code-b": False}, calls)
    params = next(q for s, q in zip(ch.sqls, ch.params, strict=True) if M_CODE_CALLS in s)
    assert params["code_ns"] == ["code-a"]
    # No call there: the hint is told.
    p, _ = run_with({"code-b": None}, [])
    assert "code_index_unused" in _codes(p) and p.usage == {"memory.set": 40, "memory.search": 30}
    # No readable code namespace: no read at all.
    p, ch = run_with({"code-a": False, "code-b": None}, calls)
    assert not any(M_CODE_CALLS in s for s in ch.sqls) and "code.search" not in p.usage


def test_a_tag_naming_a_file_is_not_a_tracker_tag() -> None:
    import re

    from server.insights.store import mentor as ms

    path_re = re.compile(ms._PATH_TAG_RE)
    tracker_re = re.compile(ms._TRACKER_TAG_RE)
    for tag in ("entity:file_path:tests/integration/test_s3.py", "entity:file_path:test.py"):
        assert path_re.search(tag) and tracker_re.search(
            tag.lower()
        )  # matched only through the path
    for tag in ("bug_class:TEST_DEFECT", "flaky", "ci", "subsystem:Tests", "pr:118279"):
        assert not path_re.search(tag)
    assert tracker_re.search("bug_class:test_defect") and not tracker_re.search("pr:118279")


def test_records_hint_states_the_prefix_share_and_skips_aggregate_when_used(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _wire(
        monkeypatch,
        _store(
            _usage(memory__set=900, memory__search=900, memory__aggregate=373),
            30,
            id_keyed_sets=801,
            top_prefix_sets=60,
            top_prefix="finding_phase_d_pr",
        ),
    )
    p = _profile()
    assert p is not None
    hint = p.hint("records_for_identities")
    assert hint is not None
    assert "801 writes keyed by a number, 60 of them under one prefix: " in hint.text
    assert hint.evidence == {"id_keyed_sets": 801, "top_prefix_sets": 60}
    assert "memory.aggregate" not in hint.text
    m.reset_cache()
    _wire(
        monkeypatch,
        _store(
            _usage(memory__set=900, memory__search=900),
            30,
            id_keyed_sets=801,
            top_prefix_sets=60,
            top_prefix="finding_phase_d_pr",
        ),
    )
    p = _profile()
    hint = p.hint("records_for_identities") if p else None
    assert hint is not None and "memory.aggregate counts them" in hint.text


def test_an_expired_profile_starts_its_warm_up_again(monkeypatch) -> None:
    """An expired profile is not cached: the agent's next call starts its read."""
    clock = [1000.0]
    monkeypatch.setattr(ttl_cache, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    read: list[str] = []

    async def profile(org: str, namespace: str, agent: str, **_: Any) -> None:
        read.append(agent)

    monkeypatch.setattr(m, "mentor_profile", profile)
    seed_profile(("o", "ns", "a"), 3600, _fake_profile())

    async def call() -> None:
        _call("memory.get", {"memory_key": "k"}, {"found": False})
        await asyncio.gather(*m._inflight.values())

    asyncio.run(call())
    assert read == []
    clock[0] += 3601
    asyncio.run(call())
    assert read == ["a"]


def test_the_least_recently_read_profile_leaves_with_its_shown_codes(monkeypatch) -> None:
    """Past the cap the least recently read profile is dropped, and its shown codes go
    with it: the agent's next profile starts a fresh set."""
    monkeypatch.setattr(m._cache, "_maxsize", 2)
    shown = {"shown_codes": ["x"]}
    seed_profile(("o", "ns", "a1"), 3600, _fake_profile(agent="a1", facts=shown))
    seed_profile(("o", "ns", "a2"), 3600, _fake_profile(agent="a2", facts=shown))
    assert m.cached_profile("o", "ns", "a1", auth=None) is not None  # a2 is now the least recent
    seed_profile(("o", "ns", "a3"), 3600, _fake_profile(agent="a3", facts=shown))
    assert m.cached_profile("o", "ns", "a2", auth=None) is None
    assert [m._kept("o", "ns", a, None).shown for a in ("a1", "a3")] == [{"x"}, {"x"}]  # type: ignore[union-attr]
    seed_profile(("o", "ns", "a2"), 3600, _fake_profile(agent="a2"))
    assert m._kept("o", "ns", "a2", None).shown == set()  # type: ignore[union-attr]


def test_every_profile_ledger_read_leaves_the_inspectors_out() -> None:
    from server.insights.store.mentor import ProfileReads

    ch = _CH()
    reads = ProfileReads(
        "o",
        "ns",
        "a",
        3600,
        ops={"sets": m.SETS, "gets": m.GETS, "searches": m.SEARCHES, "packs": m.PACKS},
        limits={"ttl": 60, "large": 1, "huge": 2, "advisory": 3, "clip": 4, "episodic_chars": 5},
        ch=ch,
    )
    # One read of the agent's own calls and one of the namespace's.
    asyncio.run(reads.op_counts())
    asyncio.run(reads.namespace_ledger())
    assert len(ch.sqls) == 2
    for sql, params in zip(ch.sqls, ch.params, strict=True):
        assert "consumer NOT IN {inspectors:Array(String)}" in sql
        assert params["inspectors"] == ["loom-ui", "loom-assistant", "loom-cli-inspect"]


def test_mentor_conflict_backlog_is_namespace_scoped_and_labels_rows() -> None:
    from server.memory.app.conflicts_ops import conflict_backlog

    ch = _CH(
        {
            M_CONFLICT_BACKLOG: [
                {"judgement": "pending_judgement", "provenance": "unknown", "n": 5},
                {"judgement": "resolver_judged", "provenance": "caller_written", "n": 2},
                {"judgement": "cosine_only", "provenance": "plugin_captured", "n": 3},
            ]
        }
    )
    out = asyncio.run(conflict_backlog("org-x", "ns-y", ch=ch))
    assert out is not None
    assert out["pending_judgement"]["unknown"] == 5
    assert out["resolver_judged"]["caller_written"] == 2
    assert out["cosine_only"]["plugin_captured"] == 3
    assert ch.params[0] == {"org": "org-x", "ns": "ns-y"}
    # A failed read leaves the split out and the brief still answers.
    assert asyncio.run(conflict_backlog("o", "n", ch=_CH({M_CONFLICT_BACKLOG: OSError()}))) is None


def test_a_profile_whose_repository_fact_failed_is_remembered_briefly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The agent's read keeps its time either way; the entry of a caller whose repository
    fact was not decided is asked again after `FAILURE_TTL_SECONDS`."""
    from server.code.domain.index import repos as _repos

    m.reset_cache()
    computed: list[int] = []
    asked: list[int] = []
    unread = [False]

    async def _compute(*a: Any, **k: Any) -> Any:
        computed.append(1)
        return _fake_profile()

    def _entries() -> list[Any]:
        asked.append(1)
        if unread[0]:
            raise _repos.RegistryUnread("the registry is not read yet")
        return []

    monkeypatch.setattr(m, "_compute", _compute)
    monkeypatch.setattr(_repos, "configured_repos", _entries)
    gate_lists(monkeypatch)
    clock = [5.0]
    monkeypatch.setattr(ttl_cache, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(m, "time", SimpleNamespace(monotonic=lambda: clock[0]))

    def read_at(t: float) -> mentor_rules.MentorProfile | None:
        clock[0] = t
        return asyncio.run(m.mentor_profile("o", "ns", "a", auth=None))

    whole = read_at(5.0)
    assert whole is not None and whole.facts["repos"] == 0 and whole.skipped == ()
    decided = len(asked)
    assert read_at(5.0 + m.FAILURE_TTL_SECONDS + 1) is whole
    assert len(asked) == decided  # a whole profile is kept for the full TTL
    m.reset_cache()
    unread[0] = True
    short = read_at(5.0)
    assert short is not None and short.skipped == ("repos: RegistryUnread",)
    assert "repos" not in short.facts
    undecided = len(asked)
    assert read_at(6.0) is short
    assert len(asked) == undecided  # still cached inside the short TTL
    assert read_at(5.0 + m.FAILURE_TTL_SECONDS + 1) is not short
    assert len(asked) == undecided + 1  # the gate is asked again
    assert len(computed) == 2  # one read of the agent for each of the two caches
    m.reset_cache()


def test_a_long_hint_keeps_its_listing_note(monkeypatch: pytest.MonkeyPatch) -> None:
    """The hint body is clipped to fit, never the note that says how to reach the op."""
    _wire(
        monkeypatch,
        _store(
            _usage(memory__set=300, memory__get=300, memory__search=300),
            30,
            max_sets_one_key=12,
            hot_set_key="sre/lease/payments-primary-eu-west",
            max_gets_one_key=40,
            hot_get_key="sre/pointer/payments-primary-eu-west",
            hot_key_chars=20,
        ),
    )
    p = _profile()
    assert p is not None
    loop = p.hint("coordination_loop")
    assert loop is not None and len(loop.text) <= mentor_rules.HINT_CHARS
    assert loop.text.endswith(" (call working_memory.set via loom_op)")


def _note_and_its_text(rule: Callable[..., Any]) -> list[tuple[str, str]]:
    """Each ``text + _unlisted((ops))`` in a call rule: the ops and the text before them."""
    pairs = []
    for node in ast.walk(ast.parse(textwrap.dedent(inspect.getsource(rule)))):
        right = node.right if isinstance(node, ast.BinOp) else None
        if isinstance(right, ast.Call) and getattr(right.func, "id", "") == "_unlisted":
            consts = [c.value for c in ast.walk(node.left) if isinstance(c, ast.Constant)]
            text = "".join(v for v in consts if isinstance(v, str))
            pairs += [
                (op.value, text) for op in ast.walk(right.args[0]) if isinstance(op, ast.Constant)
            ]
    return pairs


def test_a_call_rule_names_in_its_text_each_op_its_note_may_name() -> None:
    """MCP strips the note, so an op the note names must be in the hint already."""
    noted = {rule.__name__: _note_and_its_text(rule) for rule in mentor_rules.CALL_RULES}
    assert {name for name, pairs in noted.items() if pairs} == {
        "_rule_set_stack_trace",
        "_rule_set_issue_reference",
        "_rule_set_large_value",
        "_rule_run_over_budget",
    }
    for name, pairs in noted.items():
        for op, text in pairs:
            assert op in text, (name, op, text)


def _profile_hint(code: str, usage: dict[str, int], sessions: int, facts: dict[str, Any]) -> str:
    hints = mentor_rules.evaluate_rules(usage, sessions, facts, max_hints=32)
    hint = next((h for h in hints if h.code == code), None)
    assert hint is not None, code
    return hint.text


def _call_rule_hint(
    rule: Callable[..., Any],
    op: str,
    args: dict[str, Any],
    *,
    res: dict[str, Any] | None = None,
    facts: dict[str, Any] | None = None,
    st: dict[str, Any] | None = None,
) -> str:
    out = rule(op, args, res or {}, facts or {}, st or {})
    assert out is not None, rule.__name__
    return mentor_rules.clip_keeping_note(out[1])


# Each rule that echoes a caller value, as a hint for that value.
_ECHOES: dict[str, Callable[[str], str]] = {
    "tracker_unused": lambda v: _profile_hint(
        "tracker_unused",
        {"memory.set": 40},
        5,
        {"tracker_tagged_sets": 12, "tracker_sources": [v, v + "-ci", v + "-qa"]},
    ),
    "set_churn": lambda v: _call_rule_hint(
        mentor_rules._rule_set_churn,
        "memory.set",
        {"memory_key": v},
        st={"set_counts": {mentor_rules._set_key_digest(v): 9}},
    ),
    "search_identifier_query": lambda v: _call_rule_hint(
        mentor_rules._rule_search_identifier,
        "memory.search",
        {"query": v + "::merge"},
        res={"abstain": True},
        facts={"repos": 1},
    ),
}
_LONG = "k" * 70


@pytest.mark.parametrize("rule", sorted(_ECHOES))
def test_a_hint_with_a_typical_echoed_value_keeps_all_its_advice(rule: str) -> None:
    text = _ECHOES[rule]("StorageShared")
    assert not mentor_rules.without_listing_note(text).endswith("…"), text


@pytest.mark.parametrize("rule", sorted(_ECHOES))
def test_a_hint_with_a_long_echoed_value_keeps_its_quotes_and_its_note_op(rule: str) -> None:
    text = _ECHOES[rule](_LONG)
    assert len(text) <= mentor_rules.HINT_CHARS
    # the clip lands after the last echoed value, never inside one
    assert mentor_rules.without_listing_note(text).count("'") % 2 == 0, text
    _assert_rendered_cleanly(text)


@pytest.mark.parametrize("toolset", ["core", "coding", "readonly"])
def test_a_rendered_hint_grows_only_by_one_name_change_per_op(toolset: str) -> None:
    """HINT_CHARS bounds a stored hint; rendering renames or marks each op it names."""
    text = _profile_hint("code_index_unused", {"memory.set": 40}, 1, {"repos": 16})
    names = re.findall(rf"\b{mcp_op.OP_MENTION}\b", mentor_rules.without_listing_note(text))
    rendered = mcp_tools.mentor_text_for_toolset(text, toolset)
    assert len(rendered) <= mentor_rules.HINT_CHARS + len(names) * len(" (via loom_op)")


def test_every_rule_that_echoes_a_caller_value_is_in_the_echo_table() -> None:
    """Pins each function's echo count and the echoing rules to _ECHOES, so a new
    echo, even in a function that already has one, fails until the table covers it."""
    calls = {
        name: len(re.findall(r"\b_quoted\(", inspect.getsource(f)))
        for name, f in vars(mentor_rules).items()
        if inspect.isfunction(f) and f.__module__ == mentor_rules.__name__ and name != "_quoted"
    }
    assert {n: k for n, k in calls.items() if k} == {
        "_rules_planes": 1,
        "_rules_identity": 1,  # agent_unnamed echoes only '-' or '*'
        "_rule_set_churn": 1,
        "_rule_search_identifier": 1,
    }
    assert {key.split(",")[0] for key in _ECHOES} == {
        "tracker_unused",
        "set_churn",
        "search_identifier_query",
    }
