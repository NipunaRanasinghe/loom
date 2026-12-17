"""The session brief plane: condensation, the revision
merge, grounding, rendering, the repository's column contract, and the four
handlers over an in-memory ClickHouse stand-in. CH-free, LLM-free."""

from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import subprocess
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from fastapi import HTTPException

from server.core.errors import BackendUnavailableError, NotFoundError, OverloadedError
from server.llm import customer
from server.memory.api.models_session_brief import (
    SessionBriefCloseInput,
    SessionBriefDeleteInput,
    SessionBriefGetInput,
    SessionBriefListInput,
    SessionBriefSaveInput,
    SessionBriefSaveOutput,
)
from server.memory.api.ops_session_brief import OPERATIONS
from server.memory.app import session_brief as h
from server.memory.domain import session_brief as sb
from server.memory.domain import session_brief_render as sb_render
from server.memory.domain.session_brief import BriefEvent as E
from server.memory.store import session_briefs as repo
from tests.unit.schema_ddl import column_names, ddl
from tests.unit.switch_state import policies_read_now, policies_unread, switch_off, switch_unread

IDENT = {"org": "o", "namespace": "ns", "agent": "claude-code", "session_id": "s1"}


@pytest.fixture
def held_brief_claim(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every save takes its brief's claim at once, with no lease store behind it."""

    @asynccontextmanager
    async def held(org: str, namespace: str, stored_key: str) -> AsyncIterator[bool]:
        yield True

    monkeypatch.setattr(h, "_save_claim", held)


pytestmark = pytest.mark.usefixtures("held_brief_claim")


def _session() -> list[E]:
    return [
        E(kind="user", text="Add a session brief plane to loom. Never merge during a deploy hold."),
        E(kind="read", path="server/memory/api/context.py"),
        E(kind="read", path="server/memory/app/working_memory.py"),
        E(kind="search", text="grep session_summaries"),
        E(
            kind="assistant",
            text="The conversations table holds no coding turns, so the brief "
            "must come from client events.",
        ),
        E(kind="edit", path="server/memory/store/session_briefs.py"),
        E(kind="command", text="Run the unit tests"),
        E(kind="command", text="Run the unit tests"),
        E(kind="error", text="AssertionError: revision 2 != 1", ref="u-9"),
        E(kind="edit", path="server/memory/app/session_brief.py"),
        E(kind="assistant", text="Fixed the revision count; PR #2120 is open."),
    ]


# -- condensation ------------------------------------------------------------


def test_condense_keeps_every_ask_and_error_and_folds_reads() -> None:
    text, stats = sb.condense_events(_session(), 10_000)
    assert stats.events == 11 and stats.collapsed == 3  # 3 reads → 1 line, 1 repeated command
    assert text.count("[") == 8
    assert "[0 user] Add a session brief plane" in text
    assert "[8 error] AssertionError: revision 2 != 1 (ref u-9)" in text
    assert "3 reads/searches: server/memory/api/context.py" in text
    # deterministic
    assert sb.condense_events(_session(), 10_000)[0] == text


def test_condense_under_pressure_spends_on_asks_and_errors_first() -> None:
    events = [E(kind="user", text="the goal: ship it")]
    events += [E(kind="command", text=f"command number {i} " + "x" * 150) for i in range(200)]
    events += [E(kind="error", text="boom at the end")]
    text, stats = sb.condense_events(events, 3000)
    assert len(text) <= 3100
    assert "the goal: ship it" in text and "boom at the end" in text
    assert stats.sampled_out > 150
    # head and tail of the sampled tier both survive
    assert "command number 0 " in text and "command number 199 " in text
    assert "lower-priority lines of this window omitted" in text


def test_condense_when_even_the_asks_overflow_trims_them_to_share() -> None:
    events = [E(kind="user", text="q" * 600) for _ in range(40)]
    text, _ = sb.condense_events(events, 2000)
    assert len(text) <= 2100 and text.count("[") >= 10


def test_split_windows_caps_the_window_count() -> None:
    events = [E(kind="command", text="y" * 1000) for _ in range(100)]
    ws = sb.split_windows(events, 10_000, 4)
    assert len(ws) == 4 and sum(len(w) for w in ws) == 100
    assert sb.split_windows([], 10, 3) == []


# -- the model's answer ------------------------------------------------------


def test_parse_revision_tolerates_fences_strings_and_missing_keys() -> None:
    raw = (
        "```json\n"
        + json.dumps(
            {
                "goal": "ship briefs",
                "status": "tests green",
                "new_decisions": [
                    {"what": "store events client-side", "why": "no turns on server"},
                    "a bare decision",
                ],
                "new_dead_ends": [{"tried": "read loom.conversations", "why_not": "empty in prod"}],
                "open_questions": "one question",
                "next_steps": ["open PR"],
                "files": [{"path": "server/memory/app/session_brief.py", "role": "handler"}],
                "pointers": ["PR #2120"],
            }
        )
        + "\n```"
    )
    parsed = sb.parse_revision(raw)
    assert parsed is not None
    state = parsed.state
    assert state.goal == "ship briefs" and state.open_questions == ["one question"]
    assert [d.what for d in parsed.decisions] == ["store events client-side", "a bare decision"]
    assert parsed.dead_ends[0].why_not == "empty in prod"
    assert parsed.done == []
    with_done = sb.parse_revision(
        json.dumps(
            {
                "new_done": [
                    {"what": "migration 0100 harm usage-event", "ref": "PR #458"},
                    "bare item",
                ]
            }
        )
    )
    assert with_done is not None
    assert [(d.what, d.ref) for d in with_done.done] == [
        ("migration 0100 harm usage-event", "PR #458"),
        ("bare item", ""),
    ]
    assert sb.parse_revision("no json here") is None
    assert sb.parse_revision("{broken") is None
    assert sb.parse_revision("") is None


def test_grounding_drops_invented_files_and_pointers() -> None:
    state = sb.BriefSections(
        files=[
            sb.BriefFile(path="server/memory/app/session_brief.py"),
            sb.BriefFile(path="/abs/prefix/server/memory/store/session_briefs.py"),
            sb.BriefFile(path="server/invented_module.py"),
        ],
        pointers=["PR #2120", "PR #9999", "migration 1470 record", "see the docs"],
    )
    evidence = (
        "edit server/memory/app/session_brief.py\nserver/memory/store/session_briefs.py"
        "\nPR #2120 is open; Migration 1470"
    )
    grounded, dropped = sb.ground_sections(state, evidence)
    assert [f.path for f in grounded.files] == [
        "server/memory/app/session_brief.py",
        "/abs/prefix/server/memory/store/session_briefs.py",
    ]
    assert grounded.pointers == ["PR #2120", "migration 1470 record"]
    assert dropped == 3
    # a scheme prefix the events leave off still grounds; prose is not a path
    more, n = sb.ground_sections(
        sb.BriefSections(
            pointers=["doi:10.1000/182 (the spec)", "PR #7 (A/B bench)", "doi:10.9999/00000"]
        ),
        "we read 10.1000/182 today; PR #7 is open",
    )
    assert more.pointers == ["doi:10.1000/182 (the spec)", "PR #7 (A/B bench)"] and n == 1


def test_merge_replaces_state_and_only_appends_history() -> None:
    prev = sb.BriefSections(
        goal="g1",
        status="s1",
        decisions=[sb.BriefDecision(what="use RMT", why="point reads")],
        dead_ends=[sb.BriefDeadEnd(tried="TTL", why_not="owner rule")],
        next_steps=["old step"],
        files=[sb.BriefFile(path="a.py")],
        pointers=["#1"],
    )
    state = sb.BriefSections(
        status="s2",
        next_steps=["new step"],
        files=[sb.BriefFile(path="b.py"), sb.BriefFile(path="a.py")],
        pointers=["#2"],
    )
    merged = sb.merge_sections(
        prev,
        sb.WindowRevision(
            state=state,
            decisions=[sb.BriefDecision(what="Use RMT")],
            dead_ends=[sb.BriefDeadEnd(tried="mutations", why_not="slow on Cloud")],
            done=[sb.BriefDone(what="the briefs table", ref="PR #1")],
        ),
    )
    assert merged.goal == "g1" and merged.status == "s2"
    assert [d.what for d in merged.decisions] == ["use RMT"]  # dedup, case-folded
    assert [d.tried for d in merged.dead_ends] == ["TTL", "mutations"]
    assert merged.next_steps == ["new step"]
    assert [f.path for f in merged.files] == ["b.py", "a.py"]
    assert merged.pointers == ["#2", "#1"]
    assert [d.ref for d in merged.done] == ["PR #1"]


def test_history_never_collapses_across_many_revisions() -> None:
    cur: sb.BriefSections | None = None
    for i in range(30):
        cur = sb.merge_sections(
            cur,
            sb.WindowRevision(
                state=sb.BriefSections(status=f"s{i}"),
                decisions=[sb.BriefDecision(what=f"decision {i}")],
                done=[sb.BriefDone(what=f"done {i}")],
            ),
        )
    assert cur is not None
    assert len(cur.decisions) == sb.LIST_CAPS["decisions"]
    first_kept = 30 - sb.LIST_CAPS["decisions"]
    assert cur.decisions[-1].what == "decision 29"
    assert cur.decisions[0].what == f"decision {first_kept}"
    assert len(cur.done) == sb.LIST_CAPS["done"] and cur.done[-1].what == "done 29"


def test_overlay_keeps_what_the_agent_left_empty() -> None:
    prev = sb.BriefSections(goal="g", status="s", next_steps=["x"], constraints=["never y"])
    given = sb.BriefSections(status="done", decisions=[sb.BriefDecision(what="d", why="w")])
    out = sb.overlay_sections(prev, given)
    assert (out.goal, out.status, out.next_steps) == ("g", "done", ["x"])
    assert out.constraints == ["never y"] and out.decisions[0].why == "w"


def test_deterministic_revision_reads_goal_status_files_rules_and_pointers() -> None:
    rev = sb.deterministic_revision(_session())
    state, dec, dead = rev.state, rev.decisions, rev.dead_ends
    assert state.goal.startswith("Add a session brief plane")
    assert state.status == "Fixed the revision count; PR #2120 is open."
    assert [f.path for f in state.files] == [
        "server/memory/app/session_brief.py",
        "server/memory/store/session_briefs.py",
    ]
    assert any("Never merge during a deploy hold" in c for c in state.constraints)
    assert "PR #2120" in state.pointers
    assert dec == [] and dead == []
    # the error was fixed by a later edit → not an open question
    assert state.open_questions == []
    late = [*_session(), E(kind="error", text="ImportError: no module x")]
    s2 = sb.deterministic_revision(late).state
    assert s2.open_questions == ["unresolved error: ImportError: no module x"]
    printed = [
        E(kind="command", text="Open the PR — $ gh pr create"),
        E(kind="note", text="output: https://github.com/ClickHouse/loom/pull/2120"),
    ]
    done = sb.deterministic_revision(printed).done
    assert [(d.what, d.ref) for d in done] == [
        ("Open the PR", "https://github.com/ClickHouse/loom/pull/2120")
    ]


# -- render ------------------------------------------------------------------


def test_render_frames_the_brief_and_trims_low_sections_first() -> None:
    s = sb.BriefSections(
        goal="ship",
        status="half done",
        next_steps=["a", "b"],
        pointers=[f"pointer {i} " + "p" * 150 for i in range(10)],
        files=[sb.BriefFile(path=f"f{i}.py", role="r" * 150) for i in range(15)],
    )
    meta = sb_render.RenderMeta(
        brief_key="auto/loom/main",
        revision=3,
        updated_at="2026-09-26 08:00Z",
        trigger="precompact",
        project="loom",
        branch="main",
        head_sha="abc123",
        sessions=2,
        events_total=1200,
        source_chars=400_000,
        latest_session="s1",
    )
    full = sb_render.render_brief(s, meta, char_cap=100_000)
    assert full.startswith('# Session brief "auto/loom/main" — revision 3')
    assert sb_render.BRIEF_FRAME in full and "not a source of facts" in full
    assert "condensed from 1,200 events (391 KB) of 2 sessions" in full
    assert "Next steps:\n1. a\n2. b" in full
    short = sb_render.render_brief(s, meta, char_cap=2500)
    assert len(short) <= 2500 and "Goal:\nship" in short and "Next steps:" in short
    assert short.count("pointer ") < full.count("pointer ")


def test_brief_keys() -> None:
    assert sb.auto_brief_key("loom", "feat/session-briefs") == "auto/loom/feat-session-briefs"
    assert sb.auto_brief_key("", "") == "auto/project/detached"
    # the plugin's autoBriefKey (lib/session-brief.mjs) is held to these too
    assert sb.auto_brief_key("my repo", "user/a b") == "auto/my-repo/user-a-b"
    assert sb.brief_key_ok("loom@feat/x") and not sb.brief_key_ok("has space")
    assert not sb.brief_key_ok("")


# Inputs whose stripping, substitution and cut could make the two differ: runs of other
# characters, edge dashes, non-ASCII letters, a surrogate pair, and lengths past both cuts.
_KEY_CASES = [
    ("loom", "feat/session-briefs"),
    ("", ""),
    ("my repo", "user/a b"),
    ("  --a--  ", "Feat/X"),
    ("\ufeffnaïve café\t", "fix/ünïcode//x"),
    ("🚀rocket", "HEAD"),
    ("x" * 59 + " y" * 3, "b/" * 50 + "end"),
    ("p." * 40, "-" * 90 + "z"),
    ("a+b_c.d", "release/1.2+build_7"),
]


def test_auto_brief_key_matches_the_plugin(tmp_path: Path) -> None:
    """Fails when the plugin's `autoBriefKey` and `auto_brief_key` differ: the plugin sends
    the key it derives, so a difference would move a branch's brief to another key."""
    node = shutil.which("node")
    if node is None:
        pytest.skip("node is not installed")
    lib = (
        Path(__file__).resolve().parents[2]
        / "integrations/claude-code-plugin/lib/session-brief.mjs"
    )
    script = (
        f"import {{ autoBriefKey }} from {json.dumps(lib.as_uri())};"
        "import { readFileSync } from 'node:fs';"
        "const cases = JSON.parse(readFileSync(0, 'utf8'));"
        "console.log(JSON.stringify(cases.map(([p, b]) => autoBriefKey(p, b))));"
    )
    env = {k: v for k, v in os.environ.items() if not k.startswith(("LOOM_", "CLAUDE_"))}
    env["HOME"] = str(tmp_path)
    out = subprocess.run(
        [node, "--input-type=module", "-e", script],
        input=json.dumps(_KEY_CASES),
        capture_output=True,
        encoding="utf-8",
        check=True,
        env=env,
        timeout=60,
    ).stdout
    assert json.loads(out) == [sb.auto_brief_key(p, b) for p, b in _KEY_CASES]


# -- the repository's column contract ---------------------------------------


def _ddl_columns(table: str) -> list[str]:
    return column_names(table)


def test_builder_columns_match_the_table() -> None:
    assert [*repo.COLUMNS, "version"] == _ddl_columns("session_briefs")


def test_the_revisions_view_selects_every_revisions_column() -> None:
    view = ddl("session_brief_revisions_mv").split("AS SELECT", 1)[1]
    view = view.split("FROM loom.session_briefs", 1)[0]
    selected = [c.strip() for c in view.split(",")]
    assert selected == _ddl_columns("session_brief_revisions")
    assert set(selected) <= {*repo.COLUMNS, "version"}


def test_builder_carries_every_column_forward_and_refuses_unknown_ones() -> None:
    prev = repo.build_brief_row(
        None, org="o", namespace="ns", brief_key="k", goal="g", head_sha="abc", revision=4
    )
    nxt = repo.build_brief_row(prev, tombstoned_at=repo.now())
    assert nxt["goal"] == "g" and nxt["head_sha"] == "abc" and nxt["revision"] == 4
    assert nxt["version"] > prev["version"] and nxt["created_at"] == prev["created_at"]
    with pytest.raises(KeyError):
        repo.build_brief_row(prev, not_a_column=1)
    with pytest.raises(ValueError):
        repo.build_brief_row(None, org="o", namespace="ns", brief_key="")


# -- handlers over an in-memory ClickHouse ------------------------------------


def _as_read(row: dict[str, Any]) -> dict[str, Any]:
    """`row` as ClickHouse serves it: its DateTime64(3) columns keep whole milliseconds."""
    return {
        k: v.replace(microsecond=v.microsecond // 1000 * 1000) if isinstance(v, datetime) else v
        for k, v in row.items()
    }


class _MemCH:
    """Just enough of loom.session_briefs + its revisions mirror and its marks: the MV is
    emulated on insert, FINAL is the max version per key."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.revisions: list[dict[str, Any]] = []
        self.marks: list[dict[str, Any]] = []

    async def insert(self, table: str, rows: list[dict[str, Any]], settings=None) -> None:
        if table == repo.MARKS:
            assert sorted(rows[0]) == sorted(_ddl_columns("session_brief_marks")), "every column"
            self.marks.extend(dict(r) for r in rows)
            return
        assert table == "loom.session_briefs"
        cols = set(_ddl_columns("session_brief_revisions"))
        for r in rows:
            assert set(r) == {*repo.COLUMNS, "version"}, "a version row must carry every column"
            self.rows.append(dict(r))
            self.revisions.append({k: v for k, v in r.items() if k in cols})

    def _newest(self) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        for r in self.rows:
            k = r["brief_key"]
            if k not in out or r["version"] >= out[k]["version"]:
                out[k] = r
        return out

    async def query_one(self, sql: str, params: dict[str, Any] | None = None):
        p = params or {}
        if "FROM loom.session_briefs FINAL" in sql:
            row = self._newest().get(p["key"])
            if row and "scope_uid" in p and row["user_id"] != p["scope_uid"]:
                return None
            return row
        if "uniqExact(revision)" in sql:
            return {"n": len({r["revision"] for r in self.revisions if r["brief_key"] == p["key"]})}
        if "FROM loom.session_brief_revisions" in sql:
            assert "version > (" in sql
            history = [
                r
                for r in self.revisions
                if (r["org"], r["namespace"], r["brief_key"]) == (p["org"], p["ns"], p["key"])
            ]
            last_delete = max(
                (r["version"] for r in history if r["tombstoned_at"] is not None), default=0
            )
            hits = [
                r
                for r in history
                if r["revision"] == p["rev"]
                and r["version"] > last_delete
                and (
                    "snapshot" not in p
                    or (
                        r["version"] == p["snapshot"]
                        and repo.snapshot_id(r).split(".", 1)[1] == p["digest"]
                    )
                )
            ]
            return max(hits, key=lambda r: r["version"]) if hits else None
        raise AssertionError(sql)

    async def query_all(self, sql: str, params: dict[str, Any] | None = None):
        p = params or {}
        if "FROM loom.session_brief_marks FINAL" in sql:
            newest: dict[str, dict[str, Any]] = {}
            for m in self.marks:
                k = m["brief_key"]
                if k in p["keys"] and (k not in newest or m["version"] >= newest[k]["version"]):
                    newest[k] = m
            return list(newest.values())
        if "GROUP BY brief_key, repo, branch" in sql:
            since = dict(zip(p["keys"], p["since"], strict=True))
            groups: dict[tuple[str, str, str], dict[str, Any]] = {}
            for r in self.revisions:
                k, at = r["brief_key"], r["updated_at"]
                if (
                    k not in since
                    or at < since[k]
                    or r["tombstoned_at"] is not None
                    or r["branch"] in ("", "HEAD")
                ):
                    continue
                g = groups.setdefault(
                    (k, r["repo"], r["branch"]),
                    {"brief_key": k, "repo": r["repo"], "branch": r["branch"], "first_at": at},
                )
                g["first_at"] = min(g["first_at"], at)
            return sorted(groups.values(), key=lambda g: (g["brief_key"], g["first_at"]))
        if "/* session_brief_list:2 */" in sql:
            newest = self._newest()
            return [{"brief_key": k, "sections": newest[k]["sections"]} for k in p["keys"]]
        assert "/* session_brief_list:1 */" in sql and "LIMIT 1 BY brief_key" in sql
        return self._listing(sql, p)

    def _closed(self, head: dict[str, Any]) -> bool:
        marks = [m for m in self.marks if m["brief_key"] == head["brief_key"]]
        last = max(marks, key=lambda m: m["version"], default=None)
        return sb.closed_mark(last, head)[0] is not None

    def _branch_at(self, head: dict[str, Any], p: dict[str, Any]) -> datetime | None:
        """The newest live revision of `head`'s key from the requested branch (and repo)."""
        return max(
            (
                _as_read(r)["updated_at"]
                for r in self.revisions
                if r["brief_key"] == head["brief_key"]
                and r["branch"] == p["branch"]
                and r["repo"] == p.get("repo", r["repo"])
                and r["tombstoned_at"] is None
            ),
            default=None,
        )

    def _listing(self, sql: str, p: dict[str, Any]) -> list[dict[str, Any]]:
        """Phase 1: each brief's newest version, filtered, narrow columns only."""
        since = repo.now() - timedelta(days=p.get("days", 0))
        prefixes = [v for k, v in p.items() if k[0] == "p" and k[1:].isdigit()]
        rows = []
        # Newest first, before the times are cut to milliseconds: the fake keeps save order.
        for r in sorted(self._newest().values(), key=lambda r: r["updated_at"], reverse=True):
            r, key = _as_read(r), r["brief_key"]
            if (
                r["tombstoned_at"] is not None
                or (prefixes and not any(key.startswith(x) for x in prefixes))
                or ("own_len" in p and "~" in key[p["own_len"] :])
                or any(r[c] != p[n] for c, n in self._EQUALS if n in p)
                or ("sid" in p and p["sid"] not in r["source_sessions"])
                or ("closed" in p and self._closed(r) != bool(p["closed"]))
            ):
                continue
            if "branch" in p:
                at = self._branch_at(r, p)
                if at is None or at < r["created_at"] or ("days" in p and at < since):
                    continue
                r = {**r, "branch_saved_at": at}
            elif ("repo" in p and r["repo"] != p["repo"]) or (
                "days" in p and r["updated_at"] < since
            ):
                continue
            rows.append(r)
        served = re.findall(r"\bAS (\w+)", sql.split("FROM (", 1)[0])
        return [{c: r[c] for c in served} for r in rows[: p["lim"]]]

    # Phase 1's equality filters: (column, parameter).
    _EQUALS = (
        ("project", "project"),
        ("agent", "agent"),
        ("user_id", "scope_uid"),
        ("session_id", "scope_sid"),
    )


class _LLM:
    provider = "openai"
    model = "gpt-test"

    def __init__(self, replies: list[str | Exception]) -> None:
        self.replies = list(replies)
        self.calls: list[tuple[str, str]] = []

    async def complete(self, system: str, user: str, max_tokens: int = 1024, response_format=None):
        from server.llm.client import LLMResult

        with customer.for_org(IDENT["org"]):  # the request's org, as the transport sets it
            await customer.require()
        self.calls.append((system, user))
        text = self.replies.pop(0) if self.replies else "{}"
        if isinstance(text, Exception):
            raise text
        return LLMResult(
            text=text,
            tokens_in=len(user) // 4,
            tokens_out=50,
            provider=self.provider,
            model=self.model,
        )


@pytest.fixture()
def mem(monkeypatch) -> _MemCH:
    ch = _MemCH()
    monkeypatch.setattr(h, "get_client", lambda: ch)
    from server.knowledge.store import conversations as conversation_repo

    ch.recording = True

    async def _recording(org, namespace, ch_=None):
        return ch.recording

    monkeypatch.setattr(conversation_repo, "namespace_logging_enabled", _recording)
    monkeypatch.setattr(h.settings, "session_brief_llm", True)
    monkeypatch.setattr(h.settings, "session_brief_window_chars", 24_000)
    monkeypatch.setattr(h.settings, "session_brief_max_windows", 4)
    return ch


def _llm(monkeypatch, replies: list[str | Exception]) -> _LLM:
    llm = _LLM(replies)
    import server.llm.client as client_mod

    monkeypatch.setattr(client_mod, "get_llm_client_for_model", lambda model: llm)
    return llm


def _save(**kw: Any):
    return asyncio.run(h.handle_session_brief_save(SessionBriefSaveInput(**{**IDENT, **kw})))


def test_save_with_the_model_revises_grounds_and_counts(mem, monkeypatch) -> None:
    reply = json.dumps(
        {
            "goal": "Add a session brief plane",
            "status": "handler written, tests failing",
            "new_decisions": [
                {"what": "events come from the client", "why": "no turns server-side"}
            ],
            "new_dead_ends": [],
            "open_questions": ["why revision 2 != 1"],
            "next_steps": ["fix the count"],
            "files": [
                {"path": "server/memory/app/session_brief.py", "role": "handler"},
                {"path": "server/made_up.py", "role": "?"},
            ],
            "constraints": ["Never merge during a deploy hold"],
            "pointers": ["PR #2120", "PR #1"],
        }
    )
    llm = _llm(monkeypatch, [reply])
    out = _save(
        project="loom",
        branch="feat/x",
        head_sha="19d01dc28",
        trigger="precompact",
        events=_session(),
        event_cursor="120",
    )
    assert out.changed and out.revision == 1 and out.author == "llm"
    assert out.brief_key == "auto/loom/feat-x"
    assert out.stats.dropped_ungrounded == 2 and out.stats.events_in == 11
    assert out.stats.llm_model == "gpt-test" and out.stats.tokens_out == 50
    assert "server/made_up.py" not in out.rendered and "PR #2120" in out.rendered
    system, user = llm.calls[0]
    assert system == sb.SYSTEM_PROMPT and "PREVIOUS BRIEF:\n{}" in user
    assert "Session context: project loom, branch feat/x, head 19d01dc28." in user
    row = mem.rows[-1]
    assert (
        row["source_class"] == "derived"
        and row["actor"]
        and row["prompt_version"] == sb.PROMPT_VERSION
    )
    assert row["source_sessions"] == ["s1"] and row["event_cursor"] == "120"

    # a retry of the same session + cursor writes nothing
    again = _save(project="loom", branch="feat/x", events=_session(), event_cursor="120")
    assert not again.changed and again.reason == "already-saved" and len(mem.rows) == 1

    # the next window sees the previous brief and appends history
    reply2 = json.dumps(
        {
            "status": "tests green",
            "new_decisions": [
                {"what": "count revisions from the stored row", "why": "the MV mirrors it"}
            ],
            "next_steps": ["open the PR"],
        }
    )
    llm.replies.append(reply2)
    out2 = _save(
        session_id="s2",
        project="loom",
        branch="feat/x",
        events=[E(kind="assistant", text="tests green")],
        event_cursor="200",
    )
    assert out2.revision == 2
    assert '"events come from the client"' in llm.calls[1][1]
    stored = sb_render.sections_from_json(mem.rows[-1]["sections"])
    assert [d.what for d in stored.decisions] == [
        "events come from the client",
        "count revisions from the stored row",
    ]
    assert stored.goal == "Add a session brief plane" and stored.next_steps == ["open the PR"]
    assert mem.rows[-1]["source_sessions"] == ["s1", "s2"]
    assert mem.rows[-1]["events_total"] == 12


def test_save_falls_back_to_the_deterministic_builder(mem, monkeypatch) -> None:
    _llm(monkeypatch, [RuntimeError("provider down")])
    out = _save(brief_key="mine", events=_session())
    assert out.changed and out.author == "deterministic"
    assert "Goal:\nAdd a session brief plane" in out.rendered
    _llm(monkeypatch, ["not json at all"])
    out2 = _save(brief_key="mine", events=[E(kind="assistant", text="later")])
    assert out2.author == "deterministic" and out2.revision == 2


def test_with_no_policy_a_switched_off_org_falls_back_to_the_deterministic_builder(
    mem, monkeypatch
) -> None:
    _llm(monkeypatch, [customer.ModelCallsDisabled("model calls are off for this org")])
    out = _save(brief_key="mine", events=_session())
    assert out.changed and out.author == "deterministic"
    assert "Goal:\nAdd a session brief plane" in out.rendered


def test_the_fake_provider_never_writes_a_brief(mem, monkeypatch) -> None:
    fake = _LLM([])
    fake.provider = "fake"
    import server.llm.client as client_mod

    monkeypatch.setattr(client_mod, "get_llm_client_for_model", lambda model: fake)
    out = _save(brief_key="k", events=_session())
    assert out.author == "deterministic" and fake.calls == []


def test_a_long_session_is_revised_window_by_window(mem, monkeypatch) -> None:
    monkeypatch.setattr(h.settings, "session_brief_window_chars", 2000)
    monkeypatch.setattr(h.settings, "session_brief_max_windows", 3)
    llm = _llm(monkeypatch, [json.dumps({"status": f"w{i}"}) for i in range(1, 4)])
    events = [E(kind="command", text=f"step {i} " + "z" * 300) for i in range(60)]
    out = _save(brief_key="long", events=events)
    assert out.stats.windows == 3 and len(llm.calls) == 3
    assert all(len(u) < 2000 * 2 for _, u in llm.calls)
    assert '"status":"w1"' in llm.calls[1][1]  # window 2 sees window 1's revision
    assert "Status:\nw3" in out.rendered


def test_model_written_sections_overlay_without_a_model_call(mem, monkeypatch) -> None:
    llm = _llm(monkeypatch, [])
    _save(brief_key="named", use_llm=False, events=_session())
    out = _save(
        brief_key="named",
        trigger="model",
        sections=sb.BriefSections(
            status="saved by the agent", dead_ends=[sb.BriefDeadEnd(tried="x", why_not="y")]
        ),
    )
    assert out.author == "model" and out.revision == 2 and llm.calls == []
    stored = sb_render.sections_from_json(mem.rows[-1]["sections"])
    assert stored.goal.startswith("Add a session brief plane")
    assert stored.status == "saved by the agent" and stored.dead_ends[0].tried == "x"


def test_compare_and_set_and_the_nothing_to_save_case(mem, monkeypatch) -> None:
    _llm(monkeypatch, [])
    assert _save(brief_key="k", events=[]).reason == "nothing-to-save"
    _save(brief_key="k", use_llm=False, events=_session())
    with pytest.raises(HTTPException) as e:
        _save(brief_key="k", use_llm=False, events=_session(), if_revision=0)
    assert e.value.status_code == 409
    assert _save(brief_key="k", use_llm=False, events=_session(), if_revision=1).revision == 2
    with pytest.raises(HTTPException) as e2:
        asyncio.run(
            h.handle_session_brief_save(
                SessionBriefSaveInput(org="o", namespace="ns", agent="a", events=_session())
            )
        )
    assert e2.value.status_code == 422


def test_get_list_revision_and_delete(mem, monkeypatch) -> None:
    _llm(monkeypatch, [])
    _save(project="loom", branch="main", use_llm=False, events=_session())
    _save(
        project="loom",
        branch="main",
        use_llm=False,
        events=[E(kind="assistant", text="second window")],
    )
    _save(
        session_id="other",
        agent="codex",
        brief_key="elsewhere",
        project="other",
        use_llm=False,
        events=[E(kind="user", text="a different project")],
    )

    got = asyncio.run(
        h.handle_session_brief_get(
            SessionBriefGetInput(**IDENT, brief_key="auto/loom/main", include_sections=True)
        )
    )
    assert got.found and got.revision == 2 and got.revisions == 2
    assert got.sections is not None and got.sections.status == "second window"
    assert got.rendered.startswith('# Session brief "auto/loom/main" — revision 2')
    first = asyncio.run(
        h.handle_session_brief_get(
            SessionBriefGetInput(**IDENT, brief_key="auto/loom/main", revision=1)
        )
    )
    assert first.found and first.revision == 1 and "revision 1" in first.rendered
    by_project = asyncio.run(
        h.handle_session_brief_get(SessionBriefGetInput(**IDENT, project="loom"))
    )
    assert by_project.brief_key == "auto/loom/main"
    by_session = asyncio.run(
        h.handle_session_brief_get(SessionBriefGetInput(**IDENT, from_session="other"))
    )
    assert by_session.brief_key == "elsewhere"
    with pytest.raises(HTTPException):
        asyncio.run(h.handle_session_brief_get(SessionBriefGetInput(**IDENT)))

    listed = asyncio.run(h.handle_session_brief_list(SessionBriefListInput(**IDENT)))
    assert [b.brief_key for b in listed.briefs] == ["elsewhere", "auto/loom/main"]
    assert "- auto/loom/main (rev 2, just now, claude-code): Add a session brief" in listed.rendered
    mine = asyncio.run(h.handle_session_brief_list(SessionBriefListInput(**IDENT, mine_only=True)))
    assert [b.brief_key for b in mine.briefs] == ["auto/loom/main"]

    gone = asyncio.run(
        h.handle_session_brief_delete(SessionBriefDeleteInput(**IDENT, brief_key="auto/loom/main"))
    )
    assert gone.deleted and gone.revision == 2
    assert mem.rows[-1]["goal"].startswith("Add a session brief")  # carried forward
    after = asyncio.run(
        h.handle_session_brief_get(SessionBriefGetInput(**IDENT, brief_key="auto/loom/main"))
    )
    assert not after.found and after.deleted
    again = asyncio.run(
        h.handle_session_brief_delete(SessionBriefDeleteInput(**IDENT, brief_key="auto/loom/main"))
    )
    assert not again.deleted
    # a save after the delete starts fresh but keeps counting revisions
    fresh = _save(
        project="loom", branch="main", use_llm=False, events=[E(kind="user", text="new start")]
    )
    assert fresh.revision == 3
    assert sb_render.sections_from_json(mem.rows[-1]["sections"]).goal == "new start"
    # ... and the forgotten brief's revisions are not served through it
    old = asyncio.run(
        h.handle_session_brief_get(
            SessionBriefGetInput(**IDENT, brief_key="auto/loom/main", revision=1)
        )
    )
    assert not old.found
    cur = asyncio.run(
        h.handle_session_brief_get(
            SessionBriefGetInput(**IDENT, brief_key="auto/loom/main", revision=3)
        )
    )
    assert cur.found and "new start" in cur.rendered


def test_a_deleted_brief_serves_no_revision(mem, monkeypatch) -> None:
    _llm(monkeypatch, [])
    _save(brief_key="gone", use_llm=False, events=_session())
    asyncio.run(h.handle_session_brief_delete(SessionBriefDeleteInput(**IDENT, brief_key="gone")))
    past = asyncio.run(
        h.handle_session_brief_get(SessionBriefGetInput(**IDENT, brief_key="gone", revision=1))
    )
    assert not past.found and past.deleted


def test_users_bounded_to_themselves_keep_separate_briefs_under_one_key(mem, monkeypatch) -> None:
    from tests.unit.principals import acting_as, principal

    _llm(monkeypatch, [])
    key = "auto/loom/main"
    # A namespace-wide save of the plain key belongs to no pinned user.
    _save(brief_key=key, user_id="u2", use_llm=False, events=[E(kind="user", text="shared")])

    def as_user(uid: str):
        return acting_as(principal("writer", org="o", namespaces=("ns",), read_user_id=uid))

    def get(uid: str):
        return asyncio.run(
            h.handle_session_brief_get(SessionBriefGetInput(**IDENT, user_id=uid, brief_key=key))
        )

    for uid in ("u1", "u2"):
        with as_user(uid):
            assert not get(uid).found  # the namespace-wide row is not theirs
            saved = _save(
                brief_key=key, user_id=uid, use_llm=False, events=[E(kind="user", text=uid)]
            )
            assert saved.changed and saved.revision == 1 and saved.brief_key == key
    for uid in ("u1", "u2"):
        with as_user(uid):
            got = get(uid)
            assert got.found and got.brief_key == key and f"{uid}" in got.rendered
            assert "shared" not in got.rendered
            listed = asyncio.run(
                h.handle_session_brief_list(SessionBriefListInput(**IDENT, user_id=uid))
            )
            assert [b.brief_key for b in listed.briefs] == [key]
    with as_user("u1"):
        gone = asyncio.run(
            h.handle_session_brief_delete(
                SessionBriefDeleteInput(**IDENT, user_id="u1", brief_key=key)
            )
        )
        assert gone.deleted
        assert not get("u1").found
        # the tombstone does not block a fresh save of the same key
        again = _save(brief_key=key, user_id="u1", use_llm=False, events=_session())
        assert again.changed and again.revision == 2
    with as_user("u2"):
        assert get("u2").found and get("u2").revision == 1
    newest = mem._newest()
    assert newest[key]["user_id"] == "u2" and "shared" in newest[key]["rendered"]
    assert newest["~u1~" + key]["user_id"] == "u1"
    assert newest["~u2~" + key]["tombstoned_at"] is None


def test_sessions_bounded_to_themselves_keep_separate_briefs(mem, monkeypatch) -> None:
    from server.identity.domain.read_scope import ReadFilters, bind_request_read_filters
    from tests.unit.principals import acting_as, principal

    _llm(monkeypatch, [])
    token = principal("writer", org="o", namespaces=("ns",), read_scope="own_session")
    with acting_as(token) as auth:
        for sid in ("s1", "s2"):
            bind_request_read_filters(auth, ReadFilters("own_session", "u1", sid))
            out = _save(
                project="loom",
                branch="main",
                user_id="u1",
                session_id=sid,
                use_llm=False,
                events=[E(kind="user", text=f"work in {sid}")],
            )
            assert out.revision == 1 and out.brief_key == "auto/loom/main"
    assert {k for k in mem._newest()} == {"~u1~s1~auto/loom/main", "~u1~s2~auto/loom/main"}


def test_every_listed_key_opens_and_deletes_under_the_token_that_listed_it(
    mem, monkeypatch
) -> None:
    from server.identity.domain.read_scope import ReadFilters, bind_request_read_filters
    from tests.unit.principals import acting_as, principal

    _llm(monkeypatch, [])

    def save(key: str) -> None:
        _save(brief_key=key, user_id="u1", session_id="s1", use_llm=False, events=_session())

    def listed() -> list[str]:
        out = asyncio.run(h.handle_session_brief_list(SessionBriefListInput(**IDENT)))
        return [b.brief_key for b in out.briefs]

    def round_trip(keys: list[str]) -> None:
        for key in keys:
            assert asyncio.run(
                h.handle_session_brief_get(SessionBriefGetInput(**IDENT, brief_key=key))
            ).found
            assert asyncio.run(
                h.handle_session_brief_delete(SessionBriefDeleteInput(**IDENT, brief_key=key))
            ).deleted

    session_token = principal("writer", org="o", namespaces=("ns",), read_scope="own_session")
    with acting_as(session_token) as auth:
        bind_request_read_filters(auth, ReadFilters("own_session", "u1", "s1"))
        save("sess")
        assert listed() == ["sess"]
    user_token = principal("writer", org="o", namespaces=("ns",), read_user_id="u1")
    with acting_as(user_token):
        save("mine")
        assert listed() == ["mine"]  # not the own_session brief, which it can't address
        for bad in ("~u2~mine", "~u1~mine"):
            with pytest.raises(HTTPException) as e:
                asyncio.run(
                    h.handle_session_brief_get(SessionBriefGetInput(**IDENT, brief_key=bad))
                )
            assert e.value.status_code == 422
        round_trip(["mine"])
    save("plain")
    assert sorted(listed()) == ["plain", "~u1~s1~sess"]
    round_trip(listed())
    assert listed() == []


def test_owner_key_prefixes_never_collide() -> None:
    assert sb.owner_key_prefix("a~b") != sb.owner_key_prefix("a", "b")
    assert sb.owner_key_prefix("a/b") + "c" != sb.owner_key_prefix("a") + "b/c"
    assert sb.owner_key_prefix("a~b", "c") != sb.owner_key_prefix("a", "b~c")
    assert not sb.brief_key_ok(sb.owner_key_prefix("u") + "k")
    assert sb.stored_key_ok(sb.owner_key_prefix("a~/b", "s 1") + "k")
    assert sb.key_owner(sb.owner_key_prefix("a~/b", "s 1") + "k") == ("a~/b", "s 1")
    assert sb.key_owner(sb.owner_key_prefix("a~/b") + "k") == ("a~/b", None)
    assert sb.key_owner("k") is None


def test_a_narrowed_save_whose_stored_key_runs_past_the_cap_is_refused(mem, monkeypatch) -> None:
    """Get and delete refuse a stored key over STORED_KEY_MAX, so a save must not store one."""
    from server.identity.domain.read_scope import ReadFilters, bind_request_read_filters
    from tests.unit.principals import acting_as, principal

    _llm(monkeypatch, [])
    sid = "s" * 700
    token = principal("writer", org="o", namespaces=("ns",), read_scope="own_session")
    with acting_as(token) as auth:
        bind_request_read_filters(auth, ReadFilters("own_session", "u1", sid))
        with pytest.raises(HTTPException) as e:
            _save(brief_key="k", user_id="u1", session_id=sid, use_llm=False, events=_session())
    assert e.value.status_code == 422 and e.value.detail["code"] == "BAD_BRIEF_KEY"
    assert mem.rows == []


def test_a_namespace_wide_save_to_an_owner_key_keeps_the_owner(mem, monkeypatch) -> None:
    from tests.unit.principals import acting_as, principal

    _llm(monkeypatch, [])
    alice = principal("writer", org="o", namespaces=("ns",), read_user_id="alice")

    def alice_get() -> Any:
        with acting_as(alice):
            return asyncio.run(
                h.handle_session_brief_get(
                    SessionBriefGetInput(**IDENT, user_id="alice", brief_key="k")
                )
            )

    with acting_as(alice):
        _save(brief_key="k", user_id="alice", sections={"goal": "alice-goal"})
    out = _save(brief_key="~alice~k", user_id="-", session_id="-", sections={"goal": "ops"})
    assert out.changed
    got = alice_get()
    assert got.found and got.revision == 2 and "ops" in got.rendered
    assert got.actor == "process:session_brief"  # alice's reads name who wrote it
    with acting_as(alice):
        listed = asyncio.run(
            h.handle_session_brief_list(SessionBriefListInput(**IDENT, user_id="alice"))
        )
    assert [(b.brief_key, b.actor) for b in listed.briefs] == [("k", "process:session_brief")]
    row = mem._newest()["~alice~k"]
    assert (row["user_id"], row["session_id"]) == ("alice", "s1")


@pytest.mark.parametrize("key", ["~%61lice~k6", "~alice~%73~k", "~%7e~k"])
def test_a_save_to_an_owner_prefix_not_in_canonical_form_is_refused(
    mem, monkeypatch, key: str
) -> None:
    """The owner's reads look the prefix up as owner_key_prefix writes it, so a row
    under another spelling would carry her identity where she cannot reach it."""
    _llm(monkeypatch, [])
    with pytest.raises(HTTPException) as e:
        _save(brief_key=key, use_llm=False, events=_session())
    assert e.value.status_code == 422 and e.value.detail["code"] == "BAD_BRIEF_KEY"
    assert mem.rows == []


@pytest.mark.parametrize("key", ["~~k2", "~bob~~k3", "~~~k"])
def test_an_owner_prefix_with_an_empty_user_or_session_is_refused(key: str) -> None:
    from pydantic import ValidationError

    assert not sb.stored_key_ok(key)
    with pytest.raises(ValidationError):
        SessionBriefSaveInput(**IDENT, brief_key=key)


def test_registration() -> None:
    names = [op.name for op in OPERATIONS]
    assert names == [
        "session.brief_save",
        "session.brief_get",
        "session.brief_list",
        "session.brief_delete",
        "session.brief_close",
    ]
    save = OPERATIONS[0]
    assert save.audit and save.required_role.name == "WRITER"
    assert OPERATIONS[1].required_role.name == "VIEWER"
    close = OPERATIONS[4]
    assert close.audit and close.idempotent and close.required_role.name == "WRITER"
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport.mcp_op import hidden_refusal

    assert all(n in OPERATIONS_BY_NAME for n in names)
    # Only a person closes a workstream: MCP refuses the op and names the switch.
    refusal = hidden_refusal("session.brief_close", None)
    assert refusal is not None and refusal["code"] == "OP_NOT_ON_MCP"
    assert "loom: work close" in refusal["instead"] and "loom: work close" in close.refused_instead


# -- workstreams: close, reopen and branch history -----------------------------


def test_work_name_reads_plain_and_owner_prefixed_work_keys_only() -> None:
    assert sb.work_name("work/ledger-move") == "ledger-move"
    assert sb.work_name("work/" + "a" * 60) == "a" * 60
    assert sb.work_name(sb.owner_key_prefix("u 1") + "work/a.b_c") == "a.b_c"
    assert sb.work_name(sb.owner_key_prefix("u1", "s1") + "work/x") == "x"
    for key in (
        "auto/loom/main",
        "work/",
        "work/Ledger",
        "work/-x",
        "work/x.",
        "work/a/b",
        "my/work/x",
        "work/x\n",
        "work/" + "a" * 61,
    ):
        assert sb.work_name(key) is None, key


def test_a_mark_older_than_the_heads_created_at_reads_open() -> None:
    created = datetime(2026, 3, 1, 12, 0, 0)
    head = {"created_at": created}
    closed = {"state": "closed", "actor": "human:alice", "at": created}
    assert sb.closed_mark(closed, head) == (created, "human:alice")
    older = {**closed, "at": created - timedelta(milliseconds=1)}
    assert sb.closed_mark(older, head) == (None, "")
    assert sb.closed_mark({**closed, "state": "open"}, head) == (None, "")
    assert sb.closed_mark(None, head) == (None, "")


@pytest.fixture()
def fleet(monkeypatch) -> list[int]:
    """The fleet gate, open; the migrations it was asked about."""
    asked: list[int] = []

    async def at(ch: Any, migration: int) -> bool:
        asked.append(migration)
        return True

    monkeypatch.setattr(h.machines, "fleet_at", at)
    return asked


def _close(key: str = "work/x", state: str = "closed", **kw: Any):
    body = {**IDENT, "brief_key": key, "state": state, **kw}
    return asyncio.run(h.handle_session_brief_close(SessionBriefCloseInput(**body)))


def _get(key: str):
    return asyncio.run(h.handle_session_brief_get(SessionBriefGetInput(**IDENT, brief_key=key)))


def test_close_refuses_a_key_that_is_not_a_workstream_with_422(mem, fleet) -> None:
    _save(brief_key="auto/loom/main", sections={"goal": "g"})
    with pytest.raises(HTTPException) as e:
        _close("auto/loom/main")
    assert e.value.status_code == 422 and e.value.detail["code"] == "NOT_A_WORKSTREAM"
    assert mem.marks == [] and fleet == []


def test_close_of_a_missing_or_deleted_brief_answers_404(mem, fleet) -> None:
    from tests.unit.principals import acting_as, principal

    with pytest.raises(NotFoundError):
        _close("work/never")
    _save(brief_key="work/gone", sections={"goal": "g"})
    asyncio.run(
        h.handle_session_brief_delete(SessionBriefDeleteInput(**IDENT, brief_key="work/gone"))
    )
    with pytest.raises(NotFoundError):
        _close("work/gone")
    # Another user's brief, under a token bound to its own user, reads as missing.
    with acting_as(principal("writer", org="o", namespaces=("ns",), read_user_id="alice")):
        _save(brief_key="work/x", user_id="alice", sections={"goal": "g"})
    with acting_as(principal("writer", org="o", namespaces=("ns",), read_user_id="bob")):
        with pytest.raises(NotFoundError):
            _close("work/x", user_id="bob")
    assert mem.marks == [] and fleet == []


def test_close_answers_503_while_the_fleet_runs_an_older_build(mem, monkeypatch) -> None:
    asked: list[int] = []

    async def behind(ch: Any, migration: int) -> bool:
        asked.append(migration)
        return False

    monkeypatch.setattr(h.machines, "fleet_at", behind)
    _save(brief_key="work/x", sections={"goal": "g"})
    with pytest.raises(OverloadedError) as e:
        _close()
    assert e.value.to_detail()["retry_after_s"] == 30
    assert asked == [sb.BRIEF_MARKS_MIGRATION] and mem.marks == []


def test_close_writes_a_mark_with_the_brief_owners_user_and_session(mem, fleet) -> None:
    from tests.unit.principals import acting_as, principal

    with acting_as(principal("writer", org="o", namespaces=("ns",), read_user_id="alice")):
        _save(brief_key="work/x", user_id="alice", sections={"goal": "g"})
    # A namespace-wide writer names alice's brief by its stored key.
    out = _close("~alice~work/x", agent="codex", user_id="-", session_id="-")
    [mark] = mem.marks
    assert mark == {
        "org": "o",
        "namespace": "ns",
        "brief_key": "~alice~work/x",
        "state": "closed",
        "actor": "process:session_brief",
        "agent": "codex",
        "user_id": "alice",
        "session_id": "s1",
        "at": out.at,
        "version": mark["version"],
    }
    assert (out.brief_key, out.state, out.by) == ("~alice~work/x", "closed", mark["actor"])
    assert out.at.microsecond % 1000 == 0  # whole milliseconds, as DateTime64(3) keeps
    assert fleet == [sb.BRIEF_MARKS_MIGRATION]


def test_get_serves_branches_and_repositories_first_reached_first_and_the_header(
    mem, fleet
) -> None:
    key = "work/ledger-move"
    for repo_, branch in (
        ("org/loom", "release/1.4"),
        ("org/loom", "main"),
        ("org/docs", "main"),
        ("org/loom", "release/1.4"),
        ("org/loom", "HEAD"),
    ):
        _save(brief_key=key, repo=repo_, branch=branch, sections={"status": branch})
    got = _get(key)
    assert (got.branches, got.repos) == (["release/1.4", "main"], ["org/loom", "org/docs"])
    assert (got.closed_at, got.closed_by) == (None, "")
    head = "Workstream ledger-move; branches: release/1.4, main; repositories: org/loom, org/docs."
    assert got.rendered.startswith(head + '\n# Session brief "work/ledger-move"')

    closed = _close(key)
    _save(brief_key=key, repo="org/loom", branch="main", sections={"status": "later"})
    got = _get(key)  # a later save leaves it closed
    assert (got.closed_at, got.closed_by) == (closed.at, closed.by)
    assert got.rendered.startswith("Workstream ledger-move (closed); branches: release/1.4")
    _close(key, state="open")
    assert _get(key).closed_at is None

    # One repository is not named; a revision saved before the columns existed names
    # no branch, so the head's own is served.
    _save(brief_key="work/solo", repo="org/loom", branch="feat/x", sections={"goal": "g"})
    for r in mem.revisions:
        r["repo"] = r["branch"] = ""
    solo = _get("work/solo")
    assert (solo.branches, solo.repos) == (["feat/x"], ["org/loom"])
    assert solo.rendered.startswith("Workstream solo; branches: feat/x.\n")
    # Another brief serves its branches with no header.
    _save(project="loom", branch="main", repo="org/loom", sections={"goal": "g"})
    auto = _get("auto/loom/main")
    assert (auto.branches, auto.closed_at) == (["main"], None)
    assert auto.rendered.startswith('# Session brief "auto/loom/main"')


def test_a_deleted_and_recreated_workstream_reads_open_and_starts_fresh(mem, fleet) -> None:
    _save(brief_key="work/x", branch="old", sections={"goal": "first"})
    _close()
    asyncio.run(h.handle_session_brief_delete(SessionBriefDeleteInput(**IDENT, brief_key="work/x")))
    _save(brief_key="work/x", branch="new", sections={"goal": "second"})
    got = _get("work/x")
    assert (got.closed_at, got.branches) == (None, ["new"])


def test_a_recreated_workstream_orders_its_branches_by_its_new_life(mem, monkeypatch) -> None:
    """A branch reached before the delete and again after it counts from its return."""
    start = h.naive_utc_now()
    ticks = (start + timedelta(seconds=n) for n in range(1, 1000))
    monkeypatch.setattr(h, "naive_utc_now", lambda: next(ticks))
    _save(brief_key="work/x", branch="a", sections={"goal": "first"})
    asyncio.run(h.handle_session_brief_delete(SessionBriefDeleteInput(**IDENT, brief_key="work/x")))
    _save(brief_key="work/x", branch="b", sections={"goal": "second"})
    _save(brief_key="work/x", branch="a", sections={"status": "back on a"})
    assert _get("work/x").branches == ["b", "a"]


# -- the list: filters, phases and summary fields -------------------------------


def _list(**kw: Any) -> list[Any]:
    body = {**IDENT, **kw}
    return asyncio.run(h.handle_session_brief_list(SessionBriefListInput(**body))).briefs


def _keys(**kw: Any) -> set[str]:
    return {b.brief_key for b in _list(**kw)}


def _age_last_save(mem: _MemCH, days: int) -> None:
    """Move the newest save, and the creation of its brief with it, `days` back."""
    then = repo.now() - timedelta(days=days)
    mem.rows[-1]["updated_at"] = mem.rows[-1]["created_at"] = then
    mem.revisions[-1]["updated_at"] = then


def test_prefixes_state_repo_branch_and_age_each_filter_the_list(mem, fleet) -> None:
    _save(brief_key="work/a", repo="org/app", branch="feat/x", sections={"goal": "a"})
    _age_last_save(mem, 40)
    _save(brief_key="work/a", repo="org/app", branch="main", sections={"status": "on main"})
    _save(brief_key="work/b", repo="org/docs", branch="feat/x", sections={"goal": "b"})
    _close("work/b")
    _save(brief_key="auto/app/main", repo="org/app", branch="main", sections={"goal": "auto"})
    _save(brief_key="work/old", repo="org/app", branch="main", sections={"goal": "old"})
    _age_last_save(mem, 40)

    every = {"work/a", "work/b", "auto/app/main", "work/old"}
    assert _keys() == every
    assert _keys(key_prefixes=["work/"]) == every - {"auto/app/main"}
    assert _keys(key_prefixes=["auto/", "work/o"]) == {"auto/app/main", "work/old"}
    assert _keys(state="open") == every - {"work/b"}
    assert _keys(state="closed") == {"work/b"}
    # Alone, `repo` and the age read the newest save.
    assert _keys(repo="org/app") == every - {"work/b"}
    assert _keys(saved_within_days=30) == every - {"work/old"}
    # With `branch`, a revision from that branch (and repository) since the brief was made.
    assert _keys(branch="feat/x") == {"work/a", "work/b"}
    assert _keys(branch="feat/x", repo="org/docs") == {"work/b"}
    assert _keys(branch="feat/x", saved_within_days=30) == {"work/b"}
    assert _keys(branch="main", repo="org/docs") == set()
    picked = _keys(
        key_prefixes=["work/"], state="open", repo="org/app", branch="main", saved_within_days=30
    )
    assert picked == {"work/a"}
    [a] = _list(key_prefixes=["work/a"])
    assert (a.goal, a.status, a.repo, a.branch) == ("a", "on main", "org/app", "main")
    assert (a.branches, a.branches_count, a.repos) == (["feat/x", "main"], 2, ["org/app"])


@pytest.mark.parametrize("prefixes", [["work/", "auto/", "a", "b", "c"], ["~u~work/"], [""]])
def test_a_bad_prefix_or_more_than_four_is_refused(prefixes: list[str]) -> None:
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        SessionBriefListInput(**IDENT, key_prefixes=prefixes)


def test_a_closed_workstream_leaves_the_open_list_and_an_older_mark_does_not(mem, fleet) -> None:
    _save(brief_key="work/x", branch="main", sections={"goal": "first"})
    closed = _close("work/x")
    _save(brief_key="work/x", branch="main", sections={"status": "a later save"})
    assert (_keys(state="open"), _keys(state="closed")) == (set(), {"work/x"})
    [item] = _list()
    assert (item.closed_at, item.closed_by) == (closed.at, closed.by)

    asyncio.run(h.handle_session_brief_delete(SessionBriefDeleteInput(**IDENT, brief_key="work/x")))
    _save(brief_key="work/x", branch="main", sections={"goal": "second"})
    assert (_keys(state="open"), _keys(state="closed")) == ({"work/x"}, set())
    [item] = _list()
    assert (item.closed_at, item.closed_by, item.goal) == (None, "", "second")


def test_branch_saved_at_is_the_newest_revision_from_the_requested_branch(mem, monkeypatch) -> None:
    start = h.naive_utc_now()
    ticks = (start + timedelta(seconds=n) for n in range(1, 1000))
    monkeypatch.setattr(h, "naive_utc_now", lambda: next(ticks))
    for repo_, branch in (
        ("org/app", "feat/a"),
        ("org/app", "feat/a"),
        ("org/docs", "feat/a"),
        ("org/app", "main"),
    ):
        _save(brief_key="work/x", repo=repo_, branch=branch, sections={"status": branch})
    saved = [_as_read(r)["updated_at"] for r in mem.rows]
    [item] = _list(branch="feat/a")
    assert (item.branch_saved_at, item.updated_at) == (saved[2], saved[3])
    assert _list(branch="feat/a", repo="org/app")[0].branch_saved_at == saved[1]
    assert _list()[0].branch_saved_at is None


def test_a_summary_names_ten_branches_and_five_repositories_and_counts_every_branch(mem) -> None:
    for n in range(12):
        _save(brief_key="work/x", repo=f"org/r{n % 6}", branch=f"b{n}", sections={"status": "s"})
    [item] = _list()
    assert item.branches == [f"b{n}" for n in range(10)] and item.branches_count == 12
    assert item.repos == [f"org/r{n}" for n in range(5)]


WITH_USER_INFO = "https://ci:made-up@git.example/acme/api.git"
NAMED = "https://git.example/acme/api.git"


def _store_with_user_info(mem: _MemCH) -> None:
    """Make the newest save's stored repository a URL that holds user info."""
    mem.rows[-1]["repo"] = mem.revisions[-1]["repo"] = WITH_USER_INFO


def test_a_briefs_repository_is_stored_and_served_without_the_user_info_of_its_url(
    mem, fleet
) -> None:
    """Fails when a save stores the user info of the URL it is sent, when `repos` or the
    workstream header of `session.brief_get` or a summary of `session.brief_list` names
    a stored repository with its user info, or names it twice beside the same URL
    without it, or when a save that sends no `repo` carries a stored one forward with
    its user info."""
    key = "work/api"
    _save(brief_key=key, repo=WITH_USER_INFO, branch="main", sections={"goal": "g"})
    assert mem.rows[-1]["repo"] == mem.revisions[-1]["repo"] == NAMED
    _store_with_user_info(mem)
    _save(brief_key=key, repo="org/docs", branch="feat/x", sections={"status": "s"})
    _save(brief_key=key, repo=NAMED, branch="feat/x", sections={"status": "t"})

    got = _get(key)
    assert got.repos == [NAMED, "org/docs"]
    head = f"Workstream api; branches: main, feat/x; repositories: {NAMED}, org/docs."
    assert got.rendered.startswith(head)
    _store_with_user_info(mem)  # the head too
    [summary] = _list(key_prefixes=[key])
    assert (summary.repo, summary.repos) == (NAMED, [NAMED, "org/docs"])
    assert "made-up" not in got.model_dump_json() + summary.model_dump_json()

    _save(brief_key=key, branch="feat/x", sections={"status": "u"})
    assert mem.rows[-1]["repo"] == NAMED


def test_the_repo_filter_of_the_list_is_read_by_the_rule_and_matches_what_is_stored(
    mem, fleet
) -> None:
    """Fails when `session.brief_list` hands the store a `repo` filter that holds the
    user info of a URL. The filter matches the stored column: a revision stored with
    user info is found by neither spelling of its URL, and again once a save stores the
    value read."""
    _save(brief_key="work/api", repo=NAMED, branch="main", sections={"goal": "g"})
    assert _keys(repo=WITH_USER_INFO) == _keys(repo=NAMED) == {"work/api"}
    assert _keys(repo=WITH_USER_INFO, branch="main") == {"work/api"}
    _store_with_user_info(mem)
    assert _keys(repo=WITH_USER_INFO) == _keys(repo=NAMED) == set()
    assert _keys() == {"work/api"}
    _save(brief_key="work/api", branch="main", sections={"status": "later"})
    assert _keys(repo=WITH_USER_INFO) == {"work/api"}


def test_the_row_a_delete_writes_holds_the_repository_without_the_user_info_of_its_url(
    mem, fleet
) -> None:
    """Fails when the row `session.brief_delete` writes over a head whose stored
    repository is a URL with user info holds that user info."""
    key = "work/api"
    _save(brief_key=key, repo=NAMED, branch="main", sections={"goal": "g"})
    _store_with_user_info(mem)
    out = asyncio.run(
        h.handle_session_brief_delete(SessionBriefDeleteInput(**IDENT, brief_key=key))
    )
    assert out.deleted is True
    written = mem.rows[-1]
    assert written["tombstoned_at"] is not None
    assert written["repo"] == NAMED


def test_a_stored_repository_the_type_refuses_is_answered_empty(mem, fleet) -> None:
    """Fails when a stored repository the wire type of a repository reference refuses (a
    value that is not read as a URL and may hold user info) is named in `repos` of
    `session.brief_get`, answered as `repo` or in `repos` by `session.brief_list`,
    carried forward by a save that sends no `repo`, or written to the row a delete
    writes."""
    key, refused = "work/api", "ci:made-up@git.example/acme/api"
    _save(brief_key=key, repo="org/docs", branch="main", sections={"goal": "g"})
    _save(brief_key=key, repo=NAMED, branch="feat/x", sections={"status": "s"})
    mem.rows[-1]["repo"] = mem.revisions[-1]["repo"] = refused

    got = _get(key)
    assert got.repos == ["org/docs"]
    [summary] = _list(key_prefixes=[key])
    assert (summary.repo, summary.repos) == ("", ["org/docs"])
    assert "made-up" not in got.model_dump_json() + summary.model_dump_json()

    _save(brief_key=key, branch="feat/x", sections={"status": "u"})
    assert mem.rows[-1]["repo"] == ""
    mem.rows[-1]["repo"] = mem.revisions[-1]["repo"] = refused
    out = asyncio.run(
        h.handle_session_brief_delete(SessionBriefDeleteInput(**IDENT, brief_key=key))
    )
    assert out.deleted is True
    written = mem.rows[-1]
    assert written["tombstoned_at"] is not None
    assert written["repo"] == ""


def test_mine_is_true_only_for_the_callers_saves(mem, monkeypatch) -> None:
    from server.settings import settings
    from tests.unit.principals import acting_as, principal

    def person(name: str) -> Any:
        return principal("writer", org="o", namespaces=("ns",), subject=f"{name}@example.com")

    def auth(on: bool) -> None:
        monkeypatch.setattr(type(settings), "auth_actually_required", lambda _s: on)

    alice, bob = person("alice"), person("bob")
    with acting_as(alice):
        _save(brief_key="work/a", sections={"goal": "a"})
    with acting_as(bob):
        _save(brief_key="work/b", sections={"goal": "b"})
    # What a save on a server without sign-in records: the process actor.
    _save(brief_key="work/c", sections={"goal": "c"})
    auth(True)
    with acting_as(alice):
        mine = {b.brief_key: b.mine for b in _list()}
        assert mine == {"work/a": True, "work/b": False, "work/c": False}
    # Without sign-in every brief is the one user's, as `others_writer` reads it.
    auth(False)
    assert {b.brief_key: b.mine for b in _list()} == dict.fromkeys(mine, True)


def test_an_owner_prefix_is_applied_to_every_key_prefix(mem) -> None:
    from tests.unit.principals import acting_as, principal

    def bound(uid: str) -> Any:
        return acting_as(principal("writer", org="o", namespaces=("ns",), read_user_id=uid))

    for uid in ("alice", "bob"):
        with bound(uid):
            _save(brief_key="work/x", user_id=uid, sections={"goal": uid})
            _save(brief_key="auto/app/main", user_id=uid, sections={"goal": uid})
    _save(brief_key="work/team", sections={"goal": "team"})
    with bound("alice"):
        listed = _list(key_prefixes=["work/"], user_id="alice")
        assert [(b.brief_key, b.goal) for b in listed] == [("work/x", "alice")]
        assert _keys(key_prefixes=["work/", "auto/"], user_id="alice") == {
            "work/x",
            "auto/app/main",
        }
    # A namespace-wide token's prefix is the key as stored.
    assert _keys(key_prefixes=["work/"]) == {"work/team"}


def test_get_by_project_still_serves_the_full_row(mem) -> None:
    _save(
        project="loom",
        branch="main",
        repo="org/loom",
        head_sha="abc123",
        session_id="s9",
        sections={"goal": "ship it", "status": "tests green"},
    )
    for selector in ({"project": "loom"}, {"from_session": "s9"}):
        got = asyncio.run(
            h.handle_session_brief_get(
                SessionBriefGetInput(**IDENT, **selector, include_sections=True)
            )
        )
        assert got.found and got.brief_key == "auto/loom/main" and got.head_sha == "abc123"
        assert got.sections is not None and got.sections.status == "tests green"
        assert got.source_sessions == ["s9"] and got.branches == ["main"]
        assert got.rendered.startswith('# Session brief "auto/loom/main"')


def test_a_revision_cut_off_by_the_output_cap_keeps_its_finished_keys() -> None:
    full = json.dumps(
        {
            "goal": "ship briefs",
            "status": "handler written",
            "new_decisions": [{"what": "events come from the client", "why": "no turns"}],
            "files": [{"path": "a.py", "role": "x"}, {"path": "b.py", "role": "y"}],
        }
    )
    cut = full[: full.index('{"path": "b.py"') + 12]  # mid-string in the last item
    parsed = sb.parse_revision(cut)
    assert parsed is not None
    assert parsed.state.goal == "ship briefs" and parsed.state.status == "handler written"
    assert [d.what for d in parsed.decisions] == ["events come from the client"]
    assert [f.path for f in parsed.state.files] == ["a.py"]
    assert sb.parse_revision('{"goal": "x", "status": "an unterminated') is not None
    assert sb.parse_revision('{"goal') is None


def test_an_oversized_or_overlong_reply_is_clipped_to_the_model_caps() -> None:
    reply = json.dumps(
        {
            "files": [{"path": "p" * 900, "role": "r" * 900}]
            + [{"path": f"f{i}.py", "role": "x"} for i in range(120)],
            "new_done": [{"what": "w" * 900, "ref": "#" * 900}],
            "pointers": [f"#{i}" for i in range(200)],
        }
    )
    parsed = sb.parse_revision(reply)
    assert parsed is not None
    assert len(parsed.state.files[0].path) <= 500 and len(parsed.state.files[0].role) <= 200
    assert len(parsed.state.files) <= 40 and len(parsed.state.pointers) <= 40
    assert len(parsed.done[0].ref) <= 200


def test_a_reply_the_parser_rejects_degrades_to_the_deterministic_window(mem, monkeypatch) -> None:
    _llm(monkeypatch, ['{"goal": "x"}'])
    monkeypatch.setattr(h.sb, "parse_revision", lambda text: (_ for _ in ()).throw(ValueError("x")))
    out = _save(brief_key="k", events=_session())
    assert out.changed and out.author == "deterministic"


def test_the_deterministic_builder_never_replaces_a_goal() -> None:
    first = sb.merge_sections(None, sb.deterministic_revision(_session()))
    later = sb.merge_sections(
        first, sb.deterministic_revision([E(kind="user", text="also fix the flaky test")])
    )
    assert later.goal == first.goal and later.goal.startswith("Add a session brief plane")
    # a model revision may still refine it
    refined = sb.merge_sections(
        later, sb.WindowRevision(state=sb.BriefSections(goal="g. Now: ship it."))
    )
    assert refined.goal == "g. Now: ship it."


def test_the_brief_model_falls_back_to_the_deployment_llm_then_to_none(monkeypatch) -> None:
    import server.llm.client as client_mod

    real, fake = _LLM([]), _LLM([])
    fake.provider = "fake"
    monkeypatch.setattr(h.settings, "session_brief_llm", True)
    monkeypatch.setattr(h.settings, "session_brief_llm_model", "claude-haiku-4-5")
    inp = SessionBriefSaveInput(**IDENT, brief_key="k")
    picks = {"claude-haiku-4-5": real, None: fake}
    monkeypatch.setattr(client_mod, "get_llm_client_for_model", lambda m: picks[m])
    assert h._use_llm(inp) == (True, real)
    picks = {"claude-haiku-4-5": fake, None: real}
    assert h._use_llm(inp) == (True, real)
    picks = {"claude-haiku-4-5": fake, None: fake}
    assert h._use_llm(inp) == (False, None)
    assert h._use_llm(inp.model_copy(update={"use_llm": False})) == (False, None)


def test_the_client_compaction_summary_is_kept_first_under_pressure() -> None:
    events = [E(kind="summary", text="S " * 3000)]
    events += [E(kind="command", text=f"cmd {i} " + "x" * 150) for i in range(200)]
    text, _ = sb.condense_events(events, 12_000)
    assert text.startswith("[0 summary] S S") and len(text.split("\n")[0]) > 5000
    assert sb.BriefEvent(kind="summary", text="y" * 15000).text  # fits the wire model


def test_automatic_saves_follow_the_recording_switch(mem, monkeypatch) -> None:
    _llm(monkeypatch, [])
    mem.recording = False
    off = _save(brief_key="rec", use_llm=False, trigger="precompact", events=_session())
    assert not off.changed and off.reason == "recording_off" and mem.rows == []
    # a save the person asked for is theirs to make
    asked = _save(brief_key="rec", use_llm=False, trigger="manual", events=_session())
    assert asked.changed and asked.revision == 1
    mem.recording = True
    on = _save(
        brief_key="rec", use_llm=False, trigger="session_end", events=[E(kind="user", text="later")]
    )
    assert on.changed and on.revision == 2


def test_the_client_summary_is_kept_verbatim_and_served_on_full(mem, monkeypatch) -> None:
    _llm(monkeypatch, [])
    summary = "1. Primary Request: ship briefs. 2. Key decision: events come from the client."
    _save(
        brief_key="cs",
        use_llm=False,
        events=[*_session(), E(kind="summary", text=summary, ts="2026-09-26T09:00:00Z")],
    )
    _save(brief_key="cs", use_llm=False, events=[E(kind="user", text="next window")])
    stored = sb_render.sections_from_json(mem.rows[-1]["sections"])
    assert stored.client_summary == summary and stored.client_summary_at.startswith("2026-09-26")
    plain = asyncio.run(h.handle_session_brief_get(SessionBriefGetInput(**IDENT, brief_key="cs")))
    assert summary not in plain.rendered
    full = asyncio.run(
        h.handle_session_brief_get(SessionBriefGetInput(**IDENT, brief_key="cs", full=True))
    )
    assert full.rendered.startswith(plain.rendered) and full.rendered.endswith(summary)
    assert "verbatim" in full.rendered


def test_a_rule_must_come_from_the_persons_words() -> None:
    sources = sb.rule_sources(
        None,
        [
            E(kind="user", text="Never merge during a deploy hold, and always run the tests."),
            E(kind="assistant", text="Briefs cap strings at 300 characters."),
        ],
    )
    state = sb.BriefSections(
        constraints=[
            "Never merge during a deploy hold",
            "Brief strings are capped at 300 characters",
            "Always run the tests before pushing",
        ]
    )
    grounded, dropped = sb.ground_sections(state, "", sources)
    assert grounded.constraints == [
        "Never merge during a deploy hold",
        "Always run the tests before pushing",
    ]
    assert dropped == 1


# -- under an operator's extraction policy -----------------------------------

_CARD = "My card number is 4111 1111 1111 1111."


def _stored_content(row: dict[str, Any]) -> str:
    """The row without its version and `*_at` timestamps, which can contain the
    card's digits by chance."""
    kept = {k: v for k, v in row.items() if k != "version" and not k.endswith("_at")}
    return json.dumps(kept, default=str)


def _policy(text: str) -> None:
    """This process's copy of the extraction policies: `text` for IDENT's org."""
    policies_read_now({(IDENT["org"], ""): text})


def _saved_once(monkeypatch) -> SessionBriefSaveOutput:
    """A brief saved before any policy, by the model."""
    _llm(monkeypatch, [json.dumps({"goal": "Ship the login fix", "status": "in review"})])
    out = _save(
        brief_key="k", events=[E(kind="user", text="Ship the login fix.")], event_cursor="c1"
    )
    assert out.changed is True
    return out


@pytest.mark.parametrize(
    "reply", [RuntimeError("provider down"), "not json"], ids=["call-failed", "not-json"]
)
def test_under_a_policy_a_save_whose_every_call_fails_is_refused(
    mem, monkeypatch, reply: str | Exception
) -> None:
    """The deterministic builder copies the raw events, so under a policy a
    save whose every model call failed or did not parse is refused (503) for
    the client to send again: no insert, the revision, cursor and event count
    unchanged, the summary not copied."""
    first = _saved_once(monkeypatch)
    rows = len(mem.rows)
    _policy("Never store payment card data.")
    llm = _llm(monkeypatch, [reply])
    with pytest.raises(BackendUnavailableError):
        _save(
            brief_key="k",
            events=[E(kind="user", text=_CARD), E(kind="summary", text=_CARD)],
            event_cursor="c2",
        )
    assert len(mem.rows) == rows
    stored = mem._newest()["k"]
    assert (stored["revision"], stored["event_cursor"], stored["events_total"]) == (
        first.revision,
        "c1",
        1,
    )
    assert "4111" not in _stored_content(stored)
    assert llm.calls and "OPERATOR EXTRACTION POLICY" in llm.calls[0][0]


def test_under_a_policy_a_save_with_no_model_writes_nothing(mem, monkeypatch) -> None:
    first = _saved_once(monkeypatch)
    rows = len(mem.rows)
    _policy("Never store payment card data.")
    out = _save(brief_key="k", events=[E(kind="user", text=_CARD)], use_llm=False)
    assert (out.changed, out.reason, out.revision) == (False, "not-revised", first.revision)
    assert len(mem.rows) == rows


def test_under_a_policy_a_save_for_a_switched_off_org_writes_nothing(mem, monkeypatch) -> None:
    """The org's model calls are off: there is no model to call, as with none
    configured, so nothing is written and the save is not refused."""
    first = _saved_once(monkeypatch)
    rows = len(mem.rows)
    _policy("Never store payment card data.")
    switch_off(IDENT["org"])
    llm = _llm(monkeypatch, [])
    out = _save(brief_key="k", events=[E(kind="user", text=_CARD)], event_cursor="c2")
    assert (out.changed, out.reason, out.revision) == (False, "not-revised", first.revision)
    assert len(mem.rows) == rows and llm.calls == []


def test_under_a_policy_an_org_switched_off_mid_save_keeps_the_windows_revised(
    mem, monkeypatch
) -> None:
    """Two windows: the first revises, then the org is switched off. The save
    stores the first window's revision, as when a later window's call fails,
    and copies none of the raw events."""
    first = _saved_once(monkeypatch)
    _policy("Never store payment card data.")
    monkeypatch.setattr(h.settings, "session_brief_window_chars", 200)
    monkeypatch.setattr(h.settings, "session_brief_max_windows", 2)
    _llm(
        monkeypatch,
        [
            json.dumps({"goal": "Ship the login fix", "status": "merged"}),
            customer.ModelCallsDisabled("model calls are off for this org"),
        ],
    )
    events = [E(kind="assistant", text="The login fix is merged. " * 20)] + [
        E(kind="user", text=_CARD + " " + "x" * 600)
    ]
    out = _save(brief_key="k", events=events, event_cursor="c2")
    assert out.changed is True and out.revision == first.revision + 1
    assert out.stats.windows == 2
    stored = mem._newest()["k"]
    assert json.loads(stored["sections"])["status"] == "merged"
    assert "4111" not in _stored_content(stored)
    assert "4111" not in out.rendered


class _SwitchDown:
    async def query_all(self, *_: Any, **__: Any) -> list[dict[str, Any]]:
        raise ConnectionError("clickhouse away")


def test_under_a_policy_a_save_held_by_an_unread_switch_is_refused(mem, monkeypatch) -> None:
    """An unread switch may yet allow the call, so the save is refused (503)
    for the client to send again, and nothing is written."""
    _saved_once(monkeypatch)
    rows = len(mem.rows)
    _policy("Never store payment card data.")
    monkeypatch.setattr("server.core.ch.get_client", lambda: _SwitchDown())
    switch_unread()
    _llm(monkeypatch, [json.dumps({"goal": "g"})])
    with pytest.raises(BackendUnavailableError):
        _save(brief_key="k", events=[E(kind="user", text=_CARD)], event_cursor="c2")
    assert len(mem.rows) == rows


def test_handoff_pins_a_write_even_if_two_saves_share_its_revision(mem) -> None:
    first = _save(
        brief_key="handoff/x",
        head_sha="a" * 40,
        checkout={"dirty": True, "head_in_remote_refs": False},
        sections={"goal": "Track the revision", "verification": "pytest passed"},
    )
    assert first.revision == 1
    snapshot = mem.rows[-1]
    competing = repo.build_brief_row(snapshot, rendered="Competing save")
    asyncio.run(mem.insert(repo.TABLE, [competing]))

    def read(snapshot_id: str):
        return asyncio.run(
            h.handle_session_brief_get(
                SessionBriefGetInput(
                    **IDENT, brief_key="handoff/x", revision=1, snapshot_id=snapshot_id
                )
            )
        )

    assert read("").rendered == "Competing save"
    pinned = read(repo.snapshot_id(snapshot))
    assert pinned.found and pinned.snapshot_id == repo.snapshot_id(snapshot)
    assert pinned.rendered == first.rendered
    assert "pytest passed" in pinned.rendered
    assert "uncommitted changes" in pinned.rendered
    assert "absent from the sender" in pinned.rendered
    assert not read(f"1.{'0' * 64}").found
    assert not read(f"{2**64}.{'0' * 64}").found


def test_handoff_pins_content_when_saves_share_a_version(mem):
    key = "handoff/same-version"

    def get(**options):
        return asyncio.run(
            h.handle_session_brief_get(SessionBriefGetInput(**IDENT, brief_key=key, **options))
        )

    _save(brief_key=key, head_sha="a" * 40, sections={"goal": "Original content"})
    original = get()
    competing = {**mem.rows[-1], "rendered": "Another save with the same version"}
    asyncio.run(mem.insert(repo.TABLE, [competing]))

    latest = get()
    assert latest.rendered == competing["rendered"]
    assert latest.snapshot_id != original.snapshot_id
    pinned = get(revision=original.revision, snapshot_id=original.snapshot_id)
    assert pinned.rendered == original.rendered


def test_deleted_handoff_stays_unavailable_after_same_millisecond_recreation(mem, monkeypatch):
    stamp = h.naive_utc_now().replace(microsecond=123_000)
    monkeypatch.setattr(h, "naive_utc_now", lambda: stamp)
    key = "handoff/reuse"
    first = _save(brief_key=key, sections={"goal": "Deleted goal"})
    snapshot = repo.snapshot_id(mem.rows[-1])

    def read(revision: int, snapshot_id: str):
        return asyncio.run(
            h.handle_session_brief_get(
                SessionBriefGetInput(
                    **IDENT, brief_key=key, revision=revision, snapshot_id=snapshot_id
                )
            )
        )

    assert read(first.revision, snapshot).found
    deleted = asyncio.run(
        h.handle_session_brief_delete(SessionBriefDeleteInput(**IDENT, brief_key=key))
    )
    assert deleted.deleted
    assert not read(first.revision, snapshot).found
    replacement = _save(brief_key=key, sections={"goal": "Replacement"})
    assert replacement.revision > first.revision
    assert read(replacement.revision, repo.snapshot_id(mem.rows[-1])).found
    assert not read(first.revision, snapshot).found
    assert not read(first.revision, "").found


def test_a_late_save_with_a_lower_revision_cannot_restore_deleted_content(mem):
    key = "handoff/late"
    _save(brief_key=key, sections={"goal": "First"})
    _save(brief_key=key, sections={"goal": "Second"})
    before = _save(brief_key=key, sections={"goal": "Before deletion"})
    old_snapshot = repo.snapshot_id(mem.rows[-1])

    # A slower save read revision 1 and wrote its revision 2 after revision 3.
    late = repo.build_brief_row(mem.rows[1])
    asyncio.run(mem.insert(repo.TABLE, [late]))
    deleted = asyncio.run(
        h.handle_session_brief_delete(SessionBriefDeleteInput(**IDENT, brief_key=key))
    )
    assert deleted.revision == 2
    replacement = _save(brief_key=key, sections={"goal": "After deletion"})
    assert before.revision == replacement.revision == 3

    pinned = asyncio.run(
        h.handle_session_brief_get(
            SessionBriefGetInput(**IDENT, brief_key=key, revision=3, snapshot_id=old_snapshot)
        )
    )

    assert not pinned.found


def test_snapshot_delete_and_recreation_outrank_the_observed_head_under_clock_skew(
    mem, monkeypatch
):
    from types import SimpleNamespace

    from server.memory.store import rows

    stamp = 3000
    monkeypatch.setattr(rows, "time", SimpleNamespace(time_ns=lambda: stamp))
    key = "handoff/skew"

    def get(**options):
        return asyncio.run(
            h.handle_session_brief_get(SessionBriefGetInput(**IDENT, brief_key=key, **options))
        )

    _save(brief_key=key, sections={"goal": "Before deletion"})
    source = get()
    pinned = {"revision": source.revision, "snapshot_id": source.snapshot_id}

    stamp = 2500
    deleted = asyncio.run(
        h.handle_session_brief_delete(SessionBriefDeleteInput(**IDENT, brief_key=key))
    )
    assert deleted.deleted and not get(**pinned).found
    tombstone = mem.rows[-1]["version"]
    assert tombstone > 3000

    stamp = 2000
    _save(brief_key=key, sections={"goal": "After deletion"})
    assert mem.rows[-1]["version"] > tombstone
    assert "After deletion" in get().rendered
    assert not get(**pinned).found


def test_scoped_handoff_has_the_same_locator_for_its_owner_and_namespace_viewers(mem):
    from server.identity.domain.read_scope import ReadFilters, bind_request_read_filters
    from tests.unit.principals import acting_as, principal

    key = "handoff/owner"

    def get(**options):
        return asyncio.run(h.handle_session_brief_get(SessionBriefGetInput(**{**IDENT, **options})))

    alice = principal("writer", org="o", namespaces=("ns",), read_user_id="alice")
    with acting_as(alice):
        _save(brief_key=key, user_id="alice", sections={"goal": "Owner's handoff"})
        source = get(brief_key=key)
        assert source.brief_key == key
        assert source.snapshot_key == "~alice~handoff/owner"
        link = {
            "brief_key": source.snapshot_key,
            "revision": source.revision,
            "snapshot_id": source.snapshot_id,
        }
        assert get(**link).rendered == source.rendered

    assert get(**link).rendered == source.rendered
    bob = principal("viewer", org="o", namespaces=("ns",), read_user_id="bob")
    with acting_as(bob):
        assert not get(**link).found

    session_token = principal("writer", org="o", namespaces=("ns",), read_scope="own_session")
    with acting_as(session_token) as auth:
        bind_request_read_filters(auth, ReadFilters("own_session", "alice", "s1"))
        _save(brief_key=key, user_id="alice", sections={"goal": "Session's handoff"})
        session = get(brief_key=key)
        session_link = {
            "brief_key": session.snapshot_key,
            "revision": session.revision,
            "snapshot_id": session.snapshot_id,
        }
        assert get(**session_link).found

    with acting_as(alice):
        assert not get(**session_link).found
    assert get(**session_link).found


def test_deterministic_revision_uses_the_latest_recorded_verification():
    events = [
        E(kind="note", text="verification: pytest -q — 1 failed"),
        E(kind="command", text="$ pytest -q"),
        E(kind="note", text="verification: pytest -q — 9 passed"),
        E(kind="note", text="output: commit 0123456789"),
    ]

    state = sb.deterministic_revision(events).state

    assert state.verification == "pytest -q — 9 passed"


def test_under_a_policy_a_revised_brief_takes_no_summary_from_the_events(mem, monkeypatch) -> None:
    _saved_once(monkeypatch)
    _policy("Never store payment card data.")
    _llm(monkeypatch, [json.dumps({"goal": "Ship the login fix", "status": "merged"})])
    out = _save(brief_key="k", events=[E(kind="summary", text=_CARD)], event_cursor="c2")
    assert out.changed is True
    stored = mem._newest()["k"]
    assert "4111" not in _stored_content(stored)
    assert "4111" not in out.rendered


def test_an_unreadable_policy_refuses_the_save(mem, monkeypatch) -> None:
    from server.memory.app import extraction_policy

    async def down(**_: Any) -> list[dict[str, Any]]:
        raise ConnectionError("clickhouse away")

    monkeypatch.setattr(extraction_policy.repo, "live_rows", down)
    policies_unread()
    _llm(monkeypatch, [json.dumps({"goal": "g"})])
    with pytest.raises(customer.SwitchUnread):  # a 503: the client sends the events again
        _save(brief_key="k", events=[E(kind="user", text=_CARD)])
    assert mem.rows == []


def test_under_a_policy_a_failed_window_is_skipped_and_the_next_one_revises(
    mem, monkeypatch
) -> None:
    """Two windows: the first call fails, the second revises. The save stores
    the second window's revision, and the failed window copies none of its raw
    events."""
    _saved_once(monkeypatch)
    _policy("Never store payment card data.")
    monkeypatch.setattr(h.settings, "session_brief_window_chars", 200)
    monkeypatch.setattr(h.settings, "session_brief_max_windows", 2)
    _llm(
        monkeypatch,
        [
            RuntimeError("provider down"),
            json.dumps({"goal": "Ship the login fix", "status": "merged"}),
        ],
    )
    events = [E(kind="user", text=_CARD + " " + "x" * 600)] + [
        E(kind="assistant", text="The login fix is merged. " * 20)
    ]
    out = _save(brief_key="k", events=events, event_cursor="c2")
    assert out.changed is True
    assert out.stats.windows == 2
    stored = mem._newest()["k"]
    assert json.loads(stored["sections"])["status"] == "merged"
    assert "4111" not in _stored_content(stored)
    assert "4111" not in out.rendered


def test_under_a_policy_agent_sections_with_events_and_no_model_overlay_the_brief(
    mem, monkeypatch
) -> None:
    """The calling agent wrote the sections; the events cannot be revised
    without a model, so the sections go over the brief as it was and no raw
    event is stored."""
    from server.memory.domain.session_brief import BriefSections

    _saved_once(monkeypatch)
    _policy("Never store payment card data.")
    out = _save(
        brief_key="k",
        events=[E(kind="user", text=_CARD), E(kind="edit", path="src/billing/cards.py")],
        sections=BriefSections(status="handed over"),
        use_llm=False,
        event_cursor="c2",
    )
    assert (out.changed, out.author) == (True, "model")
    stored = mem._newest()["k"]
    sections = json.loads(stored["sections"])
    assert (sections["goal"], sections["status"]) == ("Ship the login fix", "handed over")
    assert "4111" not in _stored_content(stored)
    assert "src/billing/cards.py" not in json.dumps(stored, default=str)


def test_under_a_policy_agent_sections_with_events_whose_every_call_fails_overlay_the_brief(
    mem, monkeypatch
) -> None:
    """Every model call fails: the agent's own sections still go over the brief
    as it was, as with no model, and no raw event is stored. An event-only save
    in the same state is refused (above)."""
    from server.memory.domain.session_brief import BriefSections

    _saved_once(monkeypatch)
    _policy("Never store payment card data.")
    llm = _llm(monkeypatch, [RuntimeError("provider down")])
    out = _save(
        brief_key="k",
        events=[E(kind="user", text=_CARD), E(kind="edit", path="src/billing/cards.py")],
        sections=BriefSections(status="handed over"),
        event_cursor="c2",
    )
    assert (out.changed, out.author) == (True, "model")
    assert llm.calls
    stored = mem._newest()["k"]
    sections = json.loads(stored["sections"])
    assert (sections["goal"], sections["status"]) == ("Ship the login fix", "handed over")
    assert "4111" not in _stored_content(stored)
    assert "src/billing/cards.py" not in json.dumps(stored, default=str)
