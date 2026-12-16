"""The switch of conversation threads to their Postgres heads, without a Postgres: the request
path reads and writes the heads and sends no statement on ClickHouse's
`loom.conversation_threads`, text Postgres cannot store answers 422 before any statement,
the titler writes a title only from the turns of the user its head carries, under a
transaction that reads a live turn before it commits, the undo's scans are bounded, the
boot copy refuses a table past its budget, the retention walk resolves each namespace's
window and keeps the sweeps' cursor, and the reconcile's rebuild runs only once the copy
has ended and never under --allow-live. ClickHouse-only sends none of the Postgres reads.
The statements run against Postgres in tests/integration/test_threads_switch_pg.py."""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import pg
from server.core.errors import ValidationError
from server.erasure.store import exports
from server.knowledge.app import (
    conversation_undo,
    thread_heads,
    thread_rebuild,
    thread_retention,
    threads_boot,
)
from server.knowledge.domain.conversations import storable_title, title_user
from server.knowledge.store import conversation_batches, pg_threads, thread_turns
from server.knowledge.workers import conversation_titler as titler
from server.settings import settings
from server.workers import pass_context, pg_sweep
from tests.unit.ch_fake import RecordingCH

_AT = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
_HEAD = pg_threads.Head("o", "n", "t", "a", "a title", '{"k": 1}', "r", "u", _AT, _AT, True)


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "storage_authority", "postgres")


@pytest.fixture
def no_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails a test that sends a statement to Postgres."""

    def sent(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("sent to Postgres")

    for name in ("transaction", "dedicated", "fetch", "fetchrow", "fetchval", "execute"):
        monkeypatch.setattr(pg, name, sent)


@pytest.fixture
def threads_ch(monkeypatch: pytest.MonkeyPatch) -> RecordingCH:
    """A ClickHouse that fails a statement on the thread table and answers others empty."""

    def refused(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        raise AssertionError(f"a statement on the thread table: {sql}")

    return RecordingCH(strict=False).on("loom.conversation_threads", refused).install(monkeypatch)


# --- the request path -------------------------------------------------------------------


async def test_the_readers_read_the_heads_and_send_no_clickhouse_statement(
    postgres: None, threads_ch: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails on main, where each reads `loom.conversation_threads`."""

    async def head(*_a: Any, **_k: Any) -> pg_threads.Head:
        return _HEAD

    async def titles(_org: str, pairs: Any) -> dict[tuple[str, str], str]:
        return {p: "a title" for p in pairs}

    monkeypatch.setattr(pg_threads, "fetch_head", head)
    monkeypatch.setattr(pg_threads, "titles", titles)
    row = await thread_heads.fetch_thread("o", "n", None, "t")
    assert row is not None and row["title"] == "a title" and row["user_id"] == "u"
    assert row["created_at"] == datetime(2026, 1, 2, 3, 4, 5)  # naive UTC, as ClickHouse's
    assert await thread_heads.namespace_titles("o", "n", ["t"]) == {"t": "a title"}
    assert await thread_heads.session_titles("o", [("n", "t")]) == {("n", "t"): "a title"}
    assert await thread_heads.head_title("o", "n", "t") == "a title"
    assert threads_ch.calls == []


async def test_clickhouse_only_reads_its_table_and_never_postgres(
    no_postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    ch = RecordingCH(strict=False).install(monkeypatch)
    await thread_heads.fetch_thread("o", "n", None, "t")
    await thread_heads.namespace_titles("o", "n", ["t"])
    await thread_heads.session_titles("o", [("n", "t")])
    assert len(ch.statements("loom.conversation_threads")) == 3


async def test_create_and_update_write_the_head_alone(
    postgres: None, threads_ch: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.knowledge.api.models_conversations import (
        ConversationCreateInput,
        ConversationUpdateInput,
    )
    from server.knowledge.app.conversations import (
        handle_conversation_create,
        handle_conversation_update,
    )

    sent: list[dict[str, Any]] = []

    async def write(*a: Any, **k: Any) -> pg_threads.Head | None:
        sent.append({"args": a, **k})
        return _HEAD

    monkeypatch.setattr(pg_threads, "create", write)
    monkeypatch.setattr(pg_threads, "update", write)
    ident = {"org": "o", "namespace": "n", "agent": "a", "thread_id": "t"}
    created = await handle_conversation_create(
        ConversationCreateInput(**ident, title="x", metadata={"b": 1, "a": 2})
    )
    assert created.created_at == datetime(2026, 1, 2, 3, 4, 5)
    assert sent[0]["metadata"] == '{"a": 2, "b": 1}'
    # Only the fields sent; "" detaches the run, "-" keeps it.
    await handle_conversation_update(ConversationUpdateInput(**ident, run_id=""))
    assert sent[1]["title"] is None and sent[1]["metadata"] is None and sent[1]["run_id"] == "-"
    await handle_conversation_update(ConversationUpdateInput(**ident, run_id="-", title="y"))
    assert sent[2]["run_id"] is None and sent[2]["title"] == "y"
    assert threads_ch.calls == []


@pytest.mark.parametrize(
    ("op", "field"),
    [("create", "title"), ("create", "run_id"), ("create", "thread_id"), ("update", "title")],
)
async def test_text_postgres_cannot_store_answers_422_before_any_statement(
    postgres: None, no_postgres: None, threads_ch: RecordingCH, op: str, field: str
) -> None:
    """Fails on main, which stores the NUL."""
    fields = {"title": "x", "metadata": "{}", "run_id": "r", field: "a\x00b"}
    thread = fields.pop("thread_id", "t")
    with pytest.raises(ValidationError) as caught:
        if op == "create":
            await pg_threads.create("o", "n", thread, agent="a", user_id="-", **fields)
        else:
            await pg_threads.update("o", "n", thread, "a", title=fields["title"])
    assert caught.value.extra["field"] == field
    assert "\x00" not in str(caught.value)


@pytest.mark.parametrize("op", ["create", "update"])
async def test_metadata_clickhouse_cannot_read_answers_422_before_any_statement(
    postgres: None, no_postgres: None, threads_ch: RecordingCH, op: str
) -> None:
    """Fails while the head is written first: the projection could not read the metadata,
    nor the titler its refusal mark."""
    from server.knowledge.api.models_conversations import (
        ConversationCreateInput,
        ConversationUpdateInput,
    )
    from server.knowledge.app.conversations import (
        handle_conversation_create,
        handle_conversation_update,
    )

    ident = {"org": "o", "namespace": "n", "agent": "a", "thread_id": "t"}
    with pytest.raises(ValidationError) as caught:
        if op == "create":
            await handle_conversation_create(
                ConversationCreateInput(**ident, metadata={"score": float("nan")})
            )
        else:
            await handle_conversation_update(
                ConversationUpdateInput(**ident, metadata={"score": float("nan")})
            )
    assert caught.value.extra["field"] == "metadata"


def test_a_key_past_the_bound_cannot_be_stored() -> None:
    """The bound counts the org's bytes and the dedup key's JSON, which escapes text that
    is not ASCII."""
    tail = len(json.dumps(["n", "", "u"]))
    fits = "t" * (pg_threads._KEY_MAX_BYTES - len("o") - tail)
    assert not pg_threads.key_too_long("o", "n", fits, "u")
    assert pg_threads.key_too_long("o", "n", fits + "t", "u")
    assert pg_threads.key_too_long("o", "n", "\u00e9" * (len(fits) // 6 + 1), "u")
    row = {c: "-" for c in ("agent", "title", "metadata", "run_id")}
    row |= {"org": "o", "namespace": "n", "user_id": "u"}
    assert not pg_threads.holds_unstorable({**row, "thread_id": fits})
    assert pg_threads.holds_unstorable({**row, "thread_id": fits + "t"})


async def test_a_key_postgres_cannot_index_answers_422_before_any_statement(
    postgres: None, no_postgres: None
) -> None:
    """Fails without the bound, where Postgres refuses the index entry with an error the
    caller cannot act on, and the titler fails on the thread every pass."""
    long = "t" * pg_threads._KEY_MAX_BYTES
    fields = {"agent": "a", "title": "x", "metadata": "{}", "user_id": "-"}
    with pytest.raises(ValidationError) as caught:
        await pg_threads.create("o", "n", long, run_id="r", **fields)
    assert caught.value.extra["field"] == "thread_id"
    with pytest.raises(ValidationError):
        await pg_threads.add_titled(None, "o", "n", long, created_at=_AT, **fields)


async def test_provenance_reads_the_heads_title(
    postgres: None, threads_ch: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.app import evidence_reads

    async def readable(*_a: Any) -> list[str]:
        return ["t"]

    async def head(*_a: Any, **_k: Any) -> pg_threads.Head:
        return _HEAD

    monkeypatch.setattr(evidence_reads, "readable_threads", readable)
    monkeypatch.setattr(pg_threads, "fetch_head", head)
    live = await evidence_reads._live_thread(
        type("In", (), {"org": "o", "namespace": "n"})(), "t", None
    )
    assert live == (True, "a title")
    assert threads_ch.calls == []


# --- the erasure export -----------------------------------------------------------------


def test_the_postgres_form_of_shown_numbers_its_arguments() -> None:
    sql, args = exports.Shown(hidden=("h", "bad\x00"), collections=("c",)).pg_clause(4)
    assert "NOT (namespace = ANY($4::text[]))" in sql
    assert "starts_with(namespace, $5)" in sql and "namespace = ANY($6::text[])" in sql
    assert args[0] == ["h"] and args[2] == ["c"]
    sql, args = exports.Shown().pg_clause(2)
    assert "$2" in sql and "$3" not in sql and args == [[]]


async def test_the_thread_export_reads_the_heads_and_the_stamped_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, Any] = {}

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        seen["sql"], seen["args"] = sql, args
        return [
            {
                "org": "o",
                "namespace": "n",
                "agent": "a",
                "user_id": "u",
                "thread_id": "t2",
                "title": "x",
                "metadata": "{}",
                "run_id": "-",
                "created_at": _AT,
                "updated_at": _AT,
            }
        ]

    stamped = {"namespace": "n", "thread_id": "t1", "tombstoned_at": datetime(2026, 1, 1)}
    ch = RecordingCH().on("tombstoned_at IS NOT NULL", [stamped])
    monkeypatch.setattr(pg, "fetch", fetch)
    shown = exports.Shown(hidden=("h",))
    rows = await exports.export_conversation_thread_heads(
        "o", "user_id", "u", include_tombstoned=True, limit=5, shown=shown, ch=ch
    )
    assert "user_id = $2" in seen["sql"] and seen["args"][3] == ["h"]
    assert [r["thread_id"] for r in rows] == ["t1", "t2"]
    assert rows[1]["tombstoned_at"] is None and rows[1]["created_at"].tzinfo is None
    assert "namespace NOT IN" in ch.statements("FINAL")[0].sql
    await exports.export_conversation_thread_heads(
        "o", "user_id", "u", include_tombstoned=False, limit=5, shown=shown, ch=RecordingCH()
    )


async def test_the_memory_export_keeps_its_statement(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(sql: str, *args: Any) -> list[Any]:
        seen.append((sql, args))
        return []

    monkeypatch.setattr(pg, "fetch", fetch)
    shown = exports.Shown(hidden=("h",), collections=("c",))
    await exports.export_memory_heads(
        "o", "namespace", "n", include_tombstoned=False, limit=3, shown=shown
    )
    sql, args = seen[0]
    assert "org = $1 AND namespace = $2 AND NOT (namespace = ANY($4::text[])) AND" in sql
    assert "(NOT starts_with(namespace, $5) OR namespace = ANY($6::text[]))" in sql
    assert args[:4] == ("o", "n", 3, ["h"]) and args[5] == ["c"]


# --- the titler -------------------------------------------------------------------------


def test_a_title_is_written_for_the_first_user_named() -> None:
    turns = [{"user_id": "-"}, {"user_id": "u1"}, {"user_id": "u2"}]
    assert title_user(turns) == "u1"
    assert title_user([{"user_id": "-"}]) == "-"
    assert storable_title("a\x00b\ud800c") == "abc"


_CANDIDATE = {"org": "o", "namespace": "n", "thread_id": "t", "agent": "a", "n": 5}


def _turns(*users: str) -> list[dict[str, Any]]:
    return [{"role": "user", "content": f"said by {u}", "user_id": u} for u in users]


@pytest.fixture
def head_titler(monkeypatch: pytest.MonkeyPatch, postgres: None) -> dict[str, Any]:
    """The titler's Postgres path over fakes: the opening turns it reads, the snippet it
    asks the model about and the write it makes."""
    state: dict[str, Any] = {"turns": [], "asked": [], "stored": []}

    async def opening(*_a: Any, **_k: Any) -> list[dict[str, Any]]:
        return state["turns"]

    async def ask(_row: Any, _llm: Any, snippet: str) -> str:
        state["asked"].append(snippet)
        return "a\x00 title"

    async def store(row: Any, head: Any, user: str, author: str, title: str, **k: Any) -> bool:
        state["stored"].append({"user": user, "author": author, "title": title, **k})
        return True

    monkeypatch.setattr(thread_turns, "opening_turns", opening)
    monkeypatch.setattr(titler, "_ask_title", ask)
    monkeypatch.setattr(titler, "_store_head_title", store)
    return state


async def test_a_thread_with_no_head_is_titled_from_one_users_turns(
    head_titler: dict[str, Any],
) -> None:
    """Fails on main, whose title reads every opening turn and whose head has user '-'."""
    head_titler["turns"] = _turns("-", "u1", "u2", "u1")
    assert await titler._make_head_title(dict(_CANDIDATE), None, None) == "titled"
    assert "said by u2" not in head_titler["asked"][0]
    assert "said by -" in head_titler["asked"][0] and "said by u1" in head_titler["asked"][0]
    stored = head_titler["stored"][0]
    assert stored["user"] == "u1" and stored["author"] == "u1" and stored["title"] == "a title"


async def test_a_thread_whose_key_postgres_cannot_index_asks_no_model(
    head_titler: dict[str, Any],
) -> None:
    head_titler["turns"] = _turns("u1")
    row = {**_CANDIDATE, "thread_id": "t" * pg_threads._KEY_MAX_BYTES}
    assert await titler._make_head_title(row, None, None) is None
    assert head_titler["asked"] == [] and head_titler["stored"] == []


async def test_a_head_whose_metadata_clickhouse_cannot_read_is_left_untitled(
    head_titler: dict[str, Any],
) -> None:
    """Fails without the skip: the head's refusal mark is written every pass, since
    `title_refused` cannot read it back, and a model call made each time."""
    head_titler["turns"] = _turns("u")
    head = _HEAD._replace(title="", metadata='{"score": NaN}')
    result = titler.ConversationTitlerResult()
    assert await titler._title_head(dict(_CANDIDATE), None, ("o", "n", "t"), head, result) is None
    assert result.skipped_unreadable == 1
    assert head_titler["asked"] == [] and head_titler["stored"] == []


async def test_a_stored_head_is_titled_from_its_own_users_turns(
    head_titler: dict[str, Any],
) -> None:
    head_titler["turns"] = _turns("u1", "u2", "-")
    head = _HEAD._replace(title="", user_id="u2")
    assert await titler._make_head_title(dict(_CANDIDATE), None, head) == "titled"
    assert "said by u1" not in head_titler["asked"][0]
    assert head_titler["stored"][0]["user"] == "u2"


async def test_a_title_from_turns_of_no_user_guards_on_any_live_turn(
    head_titler: dict[str, Any],
) -> None:
    head_titler["turns"] = _turns("-", "u1")
    head = _HEAD._replace(title="", user_id="u2")
    await titler._make_head_title(dict(_CANDIDATE), None, head)
    assert head_titler["stored"][0]["author"] == "-"


async def test_a_thread_with_no_kept_turn_is_refused_once_its_opening_turns_are_full(
    head_titler: dict[str, Any],
) -> None:
    head = _HEAD._replace(title="", user_id="u2")
    head_titler["turns"] = _turns(*["u1"] * 3)
    assert await titler._make_head_title(dict(_CANDIDATE), None, head) is None
    head_titler["turns"] = _turns(*["u1"] * titler._OPENING_TURNS)
    assert await titler._make_head_title(dict(_CANDIDATE), None, head) == "refused"
    assert head_titler["asked"] == [] and head_titler["stored"][0]["refused"] is True


class _Transaction:
    """A fake Postgres transaction that records its statements and how it ended."""

    def __init__(self, log: list[str]) -> None:
        self.log = log

    async def execute(self, sql: str, *_a: Any) -> str:
        self.log.append(sql.split()[0] + " " + sql.split()[1])
        return "SELECT 1"

    async def fetch(self, *_a: Any) -> list[Any]:
        return []


def _fake_transaction(monkeypatch: pytest.MonkeyPatch, log: list[str]) -> None:
    @contextlib.asynccontextmanager
    async def transaction() -> AsyncIterator[_Transaction]:
        try:
            yield _Transaction(log)
        except BaseException:
            log.append("rollback")
            raise
        log.append("commit")

    async def locked(*_a: Any, exclusive: bool) -> None:
        log.append(f"lock exclusive={exclusive}")

    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(pg, "lock_threads", locked)
    monkeypatch.setattr(pg, "lock_thread_user", locked)


@pytest.mark.parametrize("live", [True, False])
async def test_the_guarded_write_reads_a_live_turn_before_it_commits(
    monkeypatch: pytest.MonkeyPatch, live: bool
) -> None:
    """Fails on main, whose title write commits with no read: a title written from turns a
    delete removed during the model call would publish."""
    log: list[str] = []
    _fake_transaction(monkeypatch, log)

    async def add(*_a: Any, **k: Any) -> pg_threads.Head:
        log.append(f"add user={k['user_id']}")
        return _HEAD

    async def has_live(*_a: Any, user_id: str) -> bool:
        log.append(f"live turn of {user_id}")
        return live

    async def publish(*_a: Any) -> None:
        log.append("publish")

    monkeypatch.setattr(pg_threads, "add_titled", add)
    monkeypatch.setattr(thread_turns, "has_live_turn", has_live)
    monkeypatch.setattr(pg_threads, "publish", publish)
    row = {**_CANDIDATE, "created_at": datetime(2026, 1, 1, 1, 1, 1, 500)}
    kept = await titler._store_head_title(row, None, "u1", "u1", "a title", refused=False)
    assert kept is live
    assert log[0].startswith("SET LOCAL")
    assert log[1:5] == [
        "lock exclusive=False",
        "lock exclusive=False",
        "add user=u1",
        "live turn of u1",
    ]
    assert log[5:] == (["publish", "commit"] if live else ["rollback"])


async def test_a_head_changed_since_its_read_is_left_for_the_next_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log: list[str] = []
    _fake_transaction(monkeypatch, log)

    async def changed(*_a: Any, **_k: Any) -> None:
        return None

    async def has_live(*_a: Any, **_k: Any) -> bool:
        raise AssertionError("no read once nothing was written")

    monkeypatch.setattr(pg_threads, "set_title", changed)
    monkeypatch.setattr(thread_turns, "has_live_turn", has_live)
    head = _HEAD._replace(title="", user_id="-")
    assert not await titler._store_head_title(
        dict(_CANDIDATE), head, "-", "-", "a title", refused=False
    )
    # No user lock for a head of no user.
    assert log.count("lock exclusive=False") == 1 and log[-1] == "commit"


# --- conversation.undo_import -----------------------------------------------------------


@pytest.fixture
def undo(monkeypatch: pytest.MonkeyPatch, postgres: None) -> dict[str, Any]:
    state: dict[str, Any] = {"pending": [], "scans": [], "found": [], "blanked": set()}

    async def writers(*_a: Any) -> list[str]:
        return ["w"]

    async def pending(*_a: Any, limit: int) -> list[str]:
        return state["pending"][:limit]

    async def scan(*_a: Any, pending: list[str], after: str, threads: int) -> list[str]:
        state["scans"].append({"pending": pending, "after": after})
        return state["found"].pop(0) if state["found"] else []

    async def untitle(_o: str, _n: str, ids: list[str]) -> list[pg_threads.Head]:
        return [_HEAD._replace(thread_id=t) for t in ids if t in state["blanked"]]

    async def heads(keys: list[tuple[str, str, str]]) -> dict[Any, pg_threads.Head]:
        return {k: _HEAD._replace(thread_id=k[2]) for k in keys if k[2] in state["blanked"]}

    async def size(*_a: Any) -> dict[str, int]:
        return {"turns": 0, "threads": 0}

    async def page(*_a: Any, **_k: Any) -> list[Any]:
        return []

    monkeypatch.setattr(conversation_undo, "my_writer_list", writers)
    monkeypatch.setattr(pg_threads, "pending_threads", pending)
    monkeypatch.setattr(conversation_batches, "left_titled_or_pending", scan)
    monkeypatch.setattr(pg_threads, "untitle", untitle)
    monkeypatch.setattr(pg_threads, "fetch_heads", heads)
    monkeypatch.setattr(conversation_batches, "batch_size", size)
    monkeypatch.setattr(conversation_batches, "batch_page", page)
    return state


def _undo_input(dry_run: bool) -> Any:
    from server.knowledge.api.models_conversations import ConversationUndoImportInput

    return ConversationUndoImportInput(
        org="o", namespace="n", batch_id="imp_0123456789abcdef", dry_run=dry_run
    )


async def test_the_left_titled_scan_sends_at_most_two_statements(undo: dict[str, Any]) -> None:
    full = [f"t{i:02}" for i in range(conversation_undo.UNDO_THREADS_PER_CALL)]
    # Every candidate's change is not published yet: none is blanked.
    undo["found"] = [full, full, full]
    out = await conversation_undo.handle_conversation_undo_import(_undo_input(False))
    assert len(undo["scans"]) == conversation_undo.UNDO_LEFT_TITLED_STATEMENTS
    assert undo["scans"][1]["after"] == full[-1]
    assert out.more and out.threads == 0
    undo["scans"].clear()
    undo["found"] = [full, full]
    await conversation_undo.handle_conversation_undo_import(_undo_input(True))
    assert len(undo["scans"]) == 1


async def test_a_pending_list_past_one_parameter_leaves_more_set(undo: dict[str, Any]) -> None:
    undo["pending"] = [
        f"thread-{'x' * 40}-{i:05}" for i in range(conversation_undo.UNDO_PENDING_THREADS)
    ]
    undo["found"] = [["t1"]]
    undo["blanked"] = {"t1"}
    out = await conversation_undo.handle_conversation_undo_import(_undo_input(False))
    assert len(undo["scans"][0]["pending"]) < len(undo["pending"])
    assert out.more and out.threads == 1


async def test_a_short_scan_ends_the_undo(undo: dict[str, Any]) -> None:
    undo["found"] = [["t1"]]
    undo["blanked"] = {"t1"}
    out = await conversation_undo.handle_conversation_undo_import(_undo_input(False))
    assert not out.more and out.threads == 1 and len(undo["scans"]) == 1


# --- the boot copy ----------------------------------------------------------------------


async def test_clickhouse_only_copies_nothing_and_opens_no_pool(no_postgres: None) -> None:
    assert await threads_boot.copy_at_boot(RecordingCH()) == threads_boot.Copied()


async def test_a_table_past_the_boot_budget_refuses_the_boot_naming_the_command(
    postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def not_ended() -> bool:
        return False

    async def walked(*_a: Any, **_k: Any) -> threads_boot.Copied:
        raise AssertionError("walked")

    monkeypatch.setattr(pg_threads, "copy_ended", not_ended)
    monkeypatch.setattr(threads_boot, "walk", walked)
    many = threads_boot.THREADS_BOOT_COPY_MAX_ROWS + 1
    ch = RecordingCH().on("SELECT count() AS n", [{"n": many}])
    with pytest.raises(threads_boot.ThreadsCopyTooLarge, match="loom knowledge copy-threads"):
        await threads_boot.copy_at_boot(ch)


def test_the_copy_command_refuses_under_clickhouse_only(
    no_postgres: None, capsys: pytest.CaptureFixture[str]
) -> None:
    from server.cli.knowledge import _cmd_copy_threads

    assert _cmd_copy_threads(None) == 2  # type: ignore[arg-type]
    assert "ClickHouse-only" in capsys.readouterr().err


def test_a_copied_row_with_content_is_projected() -> None:
    row = {"title": "", "metadata": "{}", "run_id": "-"}
    assert not pg_threads.copied_projected(row)
    assert pg_threads.copied_projected({**row, "run_id": "r"})
    assert pg_threads.copied_projected({**row, "metadata": '{"k": 1}'})
    assert pg_threads.copied_projected({**row, "title": "x"})


# --- retention --------------------------------------------------------------------------


@pytest.fixture
def retention(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The walk over fakes: namespaces `a/x`, `a/y` and `b/z`, each with heads `old-0` ..."""
    state: dict[str, Any] = {"aged": [], "expired": [], "live": set(), "heads": 2}
    names = [("a", "x"), ("a", "y"), ("b", "z")]

    async def next_namespace(after: tuple[str, str]) -> tuple[str, str] | None:
        return next((n for n in names if n > after), None)

    async def aged(org: str, ns: str, *, changed_before: datetime, after: Any, limit: int) -> Any:
        state["aged"].append((org, ns, changed_before, after))
        start = 0 if after is None else int(after[1].split("-")[1]) + 1
        ids = range(start, min(start + limit, state["heads"]))
        return [_HEAD._replace(org=org, namespace=ns, thread_id=f"old-{i}") for i in ids]

    async def live(_o: str, _n: str, ids: list[str], **_k: Any) -> set[str]:
        return state["live"] & set(ids)

    async def expire(org: str, ns: str, seen: list[tuple[str, datetime]]) -> list[Any]:
        state["expired"] += [(org, ns, t) for t, _ in seen]
        return seen

    async def overrides(_ch: Any) -> list[dict[str, Any]]:
        return [{"org": "a", "namespace": "x", "retention_days": 1, "warm_days": 0}]

    async def org_defaults(_ch: Any) -> dict[str, int]:
        return {"b": 7}

    monkeypatch.setattr(pg_threads, "next_namespace", next_namespace)
    monkeypatch.setattr(pg_threads, "aged", aged)
    monkeypatch.setattr(thread_turns, "live_threads", live)
    monkeypatch.setattr(pg_threads, "expire", expire)
    monkeypatch.setattr(
        thread_retention.retention_overrides, "fetch_namespace_overrides", overrides
    )
    monkeypatch.setattr(thread_retention.retention_overrides, "fetch_org_defaults", org_defaults)
    monkeypatch.setattr(thread_retention, "_now", lambda: _AT.timestamp())
    monkeypatch.setattr(settings, "retention_conversations_days", 30)
    return state


async def test_the_walk_resolves_each_window_and_keeps_live_threads(
    retention: dict[str, Any],
) -> None:
    retention["live"] = {"old-1"}
    pass_context.begin("w")
    out = await thread_retention.walk(None, batch=10, until=float("inf"))
    windows = {(o, n): (_AT - b).days for o, n, b, _ in retention["aged"]}
    # The namespace's own, then the org's default, then the global setting.
    assert windows == {("a", "x"): 1, ("a", "y"): 30, ("b", "z"): 7}
    assert ("a", "x", "old-1") not in retention["expired"]
    assert len(retention["expired"]) == 3 and out.deleted == 3 and not out.part_way


async def test_a_namespace_with_no_window_keeps_its_heads(
    retention: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "retention_conversations_days", 0)
    pass_context.begin("w")
    await thread_retention.walk(None, batch=10, until=float("inf"))
    assert {(o, n) for o, n, _ in retention["expired"]} == {("a", "x"), ("b", "z")}


async def test_with_no_window_anywhere_the_walk_ends_reading_no_head(
    retention: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the walk visits every namespace for no deletion."""

    async def warm_only(_ch: Any) -> list[dict[str, Any]]:
        return [{"org": "a", "namespace": "x", "retention_days": 0, "warm_days": 3}]

    async def no_defaults(_ch: Any) -> dict[str, int]:
        return {}

    async def no_namespace(_after: Any) -> None:
        raise AssertionError("visited a namespace")

    monkeypatch.setattr(settings, "retention_conversations_days", 0)
    monkeypatch.setattr(
        thread_retention.retention_overrides, "fetch_namespace_overrides", warm_only
    )
    monkeypatch.setattr(thread_retention.retention_overrides, "fetch_org_defaults", no_defaults)
    monkeypatch.setattr(pg_threads, "next_namespace", no_namespace)
    # Part way through a walk begun when a window was set.
    begun = '{"thread_heads":{"ns":["a","y"],"after":null,"began":1}}'
    ctx = pass_context.begin("w", resume_cursor=begun)
    assert await thread_retention.walk(None, batch=10, until=float("inf")) == (
        thread_retention.Expired()
    )
    assert retention["aged"] == [] and json.loads(ctx.cursor)["thread_heads"]["ns"] is None


@pytest.mark.parametrize(
    ("thread_id", "after"),
    [("t", "t"), ("t" * 200, ""), ("\u00e9" * 40, "")],
)
def test_a_walk_entry_past_its_room_drops_the_thread_id_then_its_place(
    thread_id: str, after: str
) -> None:
    """Fails when the entry fills the cursor past `pass_context.MAX_CURSOR`, which cuts it
    to text no pass parses: the walk and the sweeps start over."""
    position = thread_retention._Walk(("o" * 63, "n" * 128), (_AT, thread_id), 253402300799)
    entry = thread_retention._entry(position)
    assert entry is not None and entry["after"][1] == after
    # An org name too long for the time leaves the namespace's place out; one too long
    # for the namespace saves nothing.
    entry = thread_retention._entry(thread_retention._Walk(("o" * 110, "n" * 128), (_AT, ""), 1))
    assert entry is not None and entry["after"] is None
    assert thread_retention._entry(thread_retention._Walk(("o" * 200, "n" * 128), None, 1)) is None


async def test_a_walk_cut_short_resumes_and_keeps_the_sweeps_cursor(
    retention: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    ticks = iter(range(100))
    monkeypatch.setattr(thread_retention, "_clock", lambda: next(ticks))
    ctx = pass_context.begin("w", resume_cursor='{"swept":[1,2,3]}')
    out = await thread_retention.walk(None, batch=1, until=1)
    assert out.part_way and retention["expired"] == [("a", "x", "old-0")]
    saved = json.loads(ctx.cursor)
    assert saved["swept"] == [1, 2, 3] and saved[thread_retention.KEY]["ns"] == ["a", "x"]
    monkeypatch.setattr(thread_retention, "_clock", lambda: 0)
    pass_context.begin("w", resume_cursor=ctx.cursor)
    out = await thread_retention.walk(None, batch=1, until=1)
    assert retention["expired"][1] == ("a", "x", "old-1") and not out.part_way


async def test_a_finished_walk_waits_for_the_rescan_interval(
    retention: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = pass_context.begin("w")
    await thread_retention.walk(None, batch=10, until=float("inf"))
    retention["expired"].clear()
    ctx = pass_context.begin("w", resume_cursor=ctx.cursor)
    assert await thread_retention.walk(None, batch=10, until=float("inf")) == (
        thread_retention.Expired()
    )
    later = _AT.timestamp() + settings.pg_sweep_rescan_seconds
    monkeypatch.setattr(thread_retention, "_now", lambda: later)
    pass_context.begin("w", resume_cursor=ctx.cursor)
    await thread_retention.walk(None, batch=10, until=float("inf"))
    assert retention["expired"]


async def test_the_sweeps_keep_another_walks_key(monkeypatch: pytest.MonkeyPatch) -> None:
    async def none(_limit: int, _after: Any) -> tuple[int, None]:
        return 0, None

    async def age(_after: Any) -> float:
        return 0.0

    ctx = pass_context.begin("w", resume_cursor='{"thread_heads":{"ns":null}}')
    await pg_sweep.run("w", [pg_sweep.Sweep("swept", "t", none, age)], 10, float("inf"))
    saved = json.loads(ctx.cursor)
    assert saved["thread_heads"] == {"ns": None} and "swept" in saved


# --- the reconcile's rebuild ------------------------------------------------------------


async def test_before_the_copy_ends_the_rebuild_restarts_it_and_leaves_clickhouse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    restarted: list[bool] = []

    async def not_ended() -> bool:
        return False

    async def restart() -> None:
        restarted.append(True)

    monkeypatch.setattr(pg_threads, "copy_ended", not_ended)
    monkeypatch.setattr(pg_threads, "restart_walk", restart)
    ch = RecordingCH()
    rebuilt = await thread_rebuild.rebuild(ch)
    assert rebuilt.rows is None and restarted and ch.calls == []


@pytest.mark.parametrize("fails", [False, True])
async def test_the_rebuild_drops_a_leftover_twin_first_and_its_own_on_failure(
    monkeypatch: pytest.MonkeyPatch, fails: bool
) -> None:
    async def ended() -> bool:
        return True

    pages = [[_HEAD], []]

    async def page(*_a: Any) -> list[pg_threads.Head]:
        if fails:
            raise RuntimeError("Postgres went away")
        return pages.pop(0)

    monkeypatch.setattr(pg_threads, "copy_ended", ended)
    monkeypatch.setattr(pg_threads, "projected_page", page)
    ch = RecordingCH()
    if fails:
        with pytest.raises(RuntimeError):
            await thread_rebuild.rebuild(ch)
    else:
        assert (await thread_rebuild.rebuild(ch)).rows == 1
    executed = [" ".join(s.sql.split()[:3]) for s in ch.calls if s.kind == "execute"]
    assert executed[0] == "DROP TABLE IF"
    assert executed[-1].startswith("DROP TABLE")
    assert ("EXCHANGE TABLES loom.conversation_threads" in executed) is not fails
    assert [
        r["title"] for r in ch.inserted(thread_rebuild.PROJECTION + thread_turns.TWIN_SUFFIX)
    ] == ([] if fails else ["a title"])


async def test_under_allow_live_the_rebuild_does_not_run(
    postgres: None, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from server.cli import restore

    async def rebuilt(*_a: Any) -> Any:
        raise AssertionError("rebuilt under --allow-live")

    monkeypatch.setattr(thread_rebuild, "rebuild", rebuilt)
    assert await restore._thread_projection(RecordingCH(), live=True, steps=[]) == 1
    assert capsys.readouterr().err == restore.THREADS_NOT_REBUILT_LIVE + "\n"


async def test_clickhouse_only_has_no_thread_projection_step(no_postgres: None) -> None:
    from server.cli import restore

    assert await restore._thread_projection(RecordingCH(), live=False, steps=[]) == 0
