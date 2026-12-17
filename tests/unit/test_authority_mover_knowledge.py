"""`loom authority migrate`'s copy of the document heads, the dataset catalog and the
refusals (docs/architecture/authority-migration.md): a ClickHouse row converts to the row
the Postgres authority's own write stores, an erased deleted head is left out, text Postgres
cannot store is skipped and counted, a refusal key is copied once with its earliest row, a
key Postgres holds that ClickHouse lacks stops the run, a document page stops at its byte
budget, and the fingerprints change where they must. The Postgres statements run against
real stores in `tests/integration/test_authority_migrate.py`."""

from __future__ import annotations

import re
from collections import Counter
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest

from server.cli import authority_mover as mover
from server.core import ch_params, pg
from server.knowledge.domain.serving import Serving, serves
from server.knowledge.store import datasets, pg_datasets, pg_documents
from server.knowledge.store.documents import DOCUMENT_COLUMNS, build_document_row
from tests.unit.clickhouse_local import CLICKHOUSE, ddl
from tests.unit.clickhouse_local import LocalCH as _JsonCH

NOW = datetime(2030, 1, 2, 3, 4, 5, 678901)
VERSION = 1_900_000_000_123_456_789  # 2030-03-17 17:46:40 UTC
AT_VERSION = datetime(2030, 3, 17, 17, 46, 40)

needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="no clickhouse binary")


_TIME = re.compile(r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}")


def _times(value: Any) -> Any:
    """`value` with its times as datetimes, as `clickhouse_connect` answers them."""
    if isinstance(value, str) and _TIME.fullmatch(value[:19]) and len(value) <= 32:
        return datetime.fromisoformat(value)
    if isinstance(value, list | tuple):
        return [_times(v) for v in value]
    if isinstance(value, dict):
        return {k: _times(v) for k, v in value.items()}
    return value


class LocalCH(_JsonCH):
    """clickhouse-local, which answers JSON text, with its times parsed."""

    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> Any:
        return _times(await super().query_all(sql, params, **kw))

    async def query_one(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> Any:
        return _times(await super().query_one(sql, params, **kw))


# ---- document heads ---------------------------------------------------------------------


def _document(**over: Any) -> dict[str, Any]:
    """A `loom.documents` row as a writer builds it."""
    fields: dict[str, Any] = {
        "org": "o",
        "namespace": "n",
        "source_uri": "docs/a.md",
        "content": "the text",
        "title": "A",
        "tags": ["t"],
        "metadata": '{"k": "v"}',
        "version": VERSION,
        "ingested_at": NOW,
        "user_id": "u",
        "agent": "a",
        "actor": "sa:w",
        "source_class": "direct",
        "revision": 3,
        "access_json": '{"anyone": true}',
    }
    fields.update(over)
    return dict(build_document_row(prior=None, **fields))


def _from_clickhouse(row: dict[str, Any]) -> dict[str, Any]:
    """The same row as the driver reads it back: the id a UUID, times to the second."""
    out = dict(row, doc_id=UUID(row["doc_id"]), mover_host="h")
    for c in ("superseded_at", "ingested_at", "blob_erased_at"):
        if out[c] is not None:
            out[c] = out[c].replace(microsecond=0)
    return out


class _Commit:
    """A Postgres transaction for `pg_documents.commit`: no head held, nothing erased, no
    limit; records the head it inserts."""

    def __init__(self) -> None:
        self.head: tuple[Any, ...] = ()

    async def execute(self, sql: str, *args: Any) -> str:
        return "OK"

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return []

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if sql.startswith("INSERT INTO loom.knowledge_heads"):
            self.head = args
            return 1
        return False

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any]:
        # The org's live-head count (`usage_counts.apply`), under no limit.
        return {"n": 0, "applied": True, "counted_at": None}


async def _committed(monkeypatch: pytest.MonkeyPatch, row: dict[str, Any]) -> tuple[Any, ...]:
    conn = _Commit()

    @asynccontextmanager
    async def transaction() -> Any:
        yield conn

    monkeypatch.setattr(pg, "transaction", transaction)
    await pg_documents.commit([row], over={row["source_uri"]: 0}, targets={row["source_uri"]: 1})
    return conn.head


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "over",
    [
        {},
        {"superseded_at": NOW, "access_json": ""},
        {"content": "a\x00b", "tags": ["\x00"], "user_id": ""},
    ],
)
async def test_a_document_converts_to_the_head_the_postgres_authority_writes(
    monkeypatch: pytest.MonkeyPatch, over: dict[str, Any]
) -> None:
    """Fails when the mover's head of a ClickHouse document differs from the head a
    Postgres-authority commit of the writer's row stores, in any column but its commit time
    and the chunks it records."""
    written = _document(**over)
    org, ns, uri, version, revision, deleted, user_id, stored, *_chunks = await _committed(
        monkeypatch, written
    )
    head = mover.knowledge_head(mover.document_row(_from_clickhouse(written)))
    assert (org, ns) == ("o", "n")
    assert {c: head[c] for c in ("source_uri", "version", "revision", "deleted", "user_id")} == {
        "source_uri": uri,
        "version": version,
        "revision": revision,
        "deleted": deleted,
        "user_id": user_id,
    }
    assert head["row"] == stored
    assert head["committed_at"] == datetime(2030, 3, 17, 17, 46, 40, 123456, tzinfo=UTC)
    assert (head["chunks_revision"], head["chunks_version"]) == (None, None)


def test_a_migrated_head_serves_every_chunk_of_its_revision() -> None:
    """Fails when a migrated head (no chunks recorded) serves a chunk of another revision,
    or drops one of its own revision at a version other than the head's: ClickHouse serves
    those until something retires them."""
    head = mover.knowledge_head(mover.document_row(_from_clickhouse(_document())))
    served = Serving(head["deleted"], head["revision"], head["chunks_revision"], None)
    assert serves(served, 3, VERSION) and serves(served, 3, VERSION - 5) and serves(served, 0, 1)
    assert not serves(served, 2, VERSION - 5)


def test_a_row_lacking_a_column_is_refused() -> None:
    raw = _from_clickhouse(_document())
    del raw["access_json"]
    with pytest.raises(RuntimeError, match="access_json"):
        mover.document_row(raw)


@pytest.mark.parametrize(
    ("over", "stored"),
    [
        ({}, True),
        ({"content": "a\x00b"}, True),  # kept in base64, as a commit keeps it
        ({"source_uri": "a\x00b"}, False),
        ({"user_id": "\udc80"}, False),
        ({"revision": 2**31 - 1}, True),
        ({"revision": 2**31}, False),
    ],
)
def test_a_document_whose_key_postgres_cannot_store_is_skipped(
    over: dict[str, Any], stored: bool
) -> None:
    """Fails when the copy would hand Postgres a key it cannot store, failing the scope, or
    skips a document whose text the head keeps in base64."""
    row = mover.document_row(_from_clickhouse(_document()) | over)
    assert mover.storable_document(row) is stored


@pytest.mark.asyncio
async def test_a_key_too_long_for_an_index_refuses_naming_the_rows_that_can_be_it() -> None:
    """Fails when Postgres's refusal of an index entry's size, which names no row, reaches
    the operator without the scope and the row, or with the driver's detail and hint to
    change the schema; when it names a row whose index text fits an entry uncompressed, a
    row twice, or the text that passes wrongly; or when it counts characters for bytes. With
    the scope's text, each named row but the last is one byte over the bound, and the first
    row is at it in both indexes."""

    class _Conn:
        async def execute(self, *_: Any) -> None:
            e = asyncpg.exceptions.ProgramLimitExceededError(
                'index row size 2720 exceeds btree version 4 maximum 2704 for index "k"'
            )
            e.detail = 'Index row references tuple (0,1) in relation "t".'
            e.hint = "Values larger than 1/3 of a buffer page cannot be indexed."
            raise e

    rows = [
        {"source_uri": "fits" + "u" * 2_594, "user_id": "x" * 2_599},
        {"source_uri": "address" + "u" * 2_592, "user_id": "x"},
        {"source_uri": "dataset", "dataset_id": "d" * 2_592, "user_id": "x"},
        # Another version of the same dataset: the same text, named once.
        {"source_uri": "dataset", "dataset_id": "d" * 2_592, "user_id": "x", "version": 2},
        # Fewer characters than the bound, more bytes.
        {"source_uri": "user", "user_id": "é" * 1_300},
        {"source_uri": "地" * 900, "user_id": "x"},
    ]
    with pytest.raises(mover.Refused) as refused:
        await mover._insert(_Conn(), "INSERT", ("o", "n"), rows, ("source_uri",))
    text = str(refused.value)
    assert text.startswith("scope o/n: index row size 2720"), text
    named = [
        f"{rows[1]['source_uri'][:100]!r} (its address, 2,601 bytes of index text)",
        "'dataset' (its address and dataset, 2,601 bytes of index text)",
        "'user' (its user id, 2,601 bytes of index text)",
        f"{'地' * 100!r} (its address, 2,702 bytes of index text)",
    ]
    assert mover.overlong(("o", "n"), rows) == named
    assert f"; it is among {', '.join(named[:5])}; shorten or delete it" in text
    assert not [t for t in ("DETAIL", "tuple", "HINT", "1/3") if t in text], text
    many = mover._too_long("w", Exception("e"), "k", [str(i) for i in range(7)], "then")
    assert str(many) == (
        "w: e; k is longer than a Postgres index entry holds; it is among 0, 1, 2, 3, 4 and 2 "
        "more; then"
    )


@pytest.mark.asyncio
async def test_another_error_of_a_document_insert_reaches_the_operator_as_itself() -> None:
    """Fails when an insert's error other than an index entry's size, such as a cancel, is
    reported as a key too long."""

    class _Conn:
        async def execute(self, *_: Any) -> None:
            raise asyncpg.exceptions.QueryCanceledError("canceling statement due to timeout")

    rows = [{"source_uri": "a", "user_id": "x"}]
    with pytest.raises(asyncpg.exceptions.QueryCanceledError):
        await mover._insert(_Conn(), "INSERT", ("o", "n"), rows, ("source_uri",))


def _deleted(**over: Any) -> dict[str, Any]:
    """A deleted head as ClickHouse holds it, its tombstone written by a writer: the
    deletion time taken before the version."""
    row = _from_clickhouse(_document(superseded_at=AT_VERSION, access_json=""))
    return mover.document_row(row | over)


def _request(scope_type: str, scope_value: str, completed_at: Any = None) -> dict[str, Any]:
    return {"scope_type": scope_type, "scope_value": scope_value, "completed_at": completed_at}


def test_a_request_finished_within_the_clock_margin_still_covers_a_head() -> None:
    """Fails when a head written less than the ledger's clock margin after the request
    finished counts as written after it: the writer's clock may run ahead of the eraser's.
    """
    from server.erasure.app.ledger_reads import LEDGER_CLOCK_MARGIN_S

    head = _deleted()
    edge = head["ingested_at"] - timedelta(seconds=LEDGER_CLOCK_MARGIN_S)
    later = edge + timedelta(seconds=1)
    assert mover.erased_head(head, set(), [_request("namespace", "n", later)])
    assert not mover.erased_head(head, set(), [_request("namespace", "n", edge)])


def test_a_writers_tombstone_is_copied() -> None:
    """Fails when a deleted head no erasure reached is left out: an erasure of another
    namespace, of another user, or one finished before the document was written does not
    cover it."""
    later = NOW + timedelta(days=1)
    ledger = [
        _request("namespace", "other"),
        _request("namespace_list", '["other", "more"]'),
        _request("user_id", "someone-else"),
        _request("namespace", "n", completed_at=NOW - timedelta(days=1)),
    ]
    assert not mover.erased_head(_deleted(), set(), ledger)
    assert mover.erased_head(_deleted(), set(), [_request("namespace", "n", later)])


@pytest.mark.parametrize(
    ("over", "chunks", "ledger"),
    [
        # A chunk of the source was erased (`doc_superseded_at`).
        ({}, {"docs/a.md"}, []),
        # Its original was erased.
        ({"blob_erased_at": AT_VERSION}, set(), []),
        # Stamped deleted after its version was written: an erasure's in-place update.
        ({"superseded_at": AT_VERSION + timedelta(seconds=1)}, set(), []),
        # An erasure still running, or one that finished after the document was written.
        ({}, set(), [_request("namespace", "n")]),
        ({}, set(), [_request("namespace_list", '{"namespaces": ["n"]}', NOW + timedelta(1))]),
        ({}, set(), [_request("user_id", "u")]),
    ],
)
def test_a_deleted_head_an_erasure_reached_is_left_out(
    over: dict[str, Any], chunks: set[str], ledger: list[dict[str, Any]]
) -> None:
    """Fails when the copy keeps a deleted head an erasure stamped in place, whose row still
    holds the erased text: a Postgres-authority erasure deletes the head."""
    assert mover.erased_head(_deleted(**over), chunks, ledger)


# ---- the dataset catalog ----------------------------------------------------------------


def _catalog(**over: Any) -> dict[str, Any]:
    """A `loom.datasets` row as a writer builds it."""
    fields: dict[str, Any] = {
        "org": "o",
        "namespace": "n",
        "source_uri": "sales.csv",
        "dataset_id": "ds_sales",
        "doc_version": VERSION,
        "snapshot_id": 4,
        "revision": 2,
        "table_id": "t1",
        "position": 0,
        "name": "sales",
        "sheet": "",
        "row_start": 1,
        "row_end": 3,
        "schema": "[]",
        "schema_state": "approved",
        "clarifications": "[]",
        "row_count": 2,
        "rejected_rows": 0,
        "rejected": "[]",
        "complete": True,
        "artifact_sha256": "a" * 64,
        "approved_by": "user:x",
        "approved_at": NOW,
        "agent": "-",
        "user_id": "uploader",
        "session_id": "-",
        "actor": "user:uploader",
        "source_class": "imported",
    }
    fields.update(over)
    return datasets.dataset_row(None, **fields)


async def _upserted(monkeypatch: pytest.MonkeyPatch, row: dict[str, Any]) -> list[Any]:
    """The columns `pg_datasets.upsert` writes for `row`."""
    written: list[Any] = []

    class _Conn:
        async def fetch(self, sql: str, *columns: Any) -> list[Any]:
            written.extend(c[0] for c in columns)
            return [dict(zip(("org", "ns", "uri", "v", "id"), written[:5], strict=True))]

    @asynccontextmanager
    async def transaction() -> Any:
        yield _Conn()

    monkeypatch.setattr(pg, "transaction", transaction)
    await pg_datasets.upsert([row])
    return written


@pytest.mark.asyncio
@pytest.mark.parametrize("aware", [False, True])
async def test_a_catalog_row_converts_to_the_row_the_postgres_authority_writes(
    monkeypatch: pytest.MonkeyPatch, aware: bool
) -> None:
    """Fails when the mover's catalog row differs from what `pg_datasets.upsert` writes for
    the writer's row, its times read back naive or aware."""
    written = _catalog(name="sales\x00")
    raw = dict(written, mover_host="h")
    if aware:
        for c in pg_datasets.TIME_COLUMNS:
            raw[c] = raw[c] and raw[c].replace(tzinfo=UTC)
    columns = await _upserted(monkeypatch, written)
    copied = mover.knowledge_dataset(mover.dataset_row(raw))
    assert [copied[c] for c in mover.KNOWLEDGE_DATASET_COLUMNS] == [
        columns[2],
        columns[3],
        columns[4],
        columns[5],
        columns[6],
        columns[7],
        columns[8],
    ]


# ---- refusals ---------------------------------------------------------------------------


def _refusal(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "-",
        "scope_kind": "identity",
        "scope_value": "n",
        "actor": "process:memory_refusal",
        "source_class": "derived",
        "kind": "text",
        "units": 3,
        "digest": "ab" * 32,
        "created_at": "2030-01-02 03:04:05",
    }
    row.update(over)
    return row


def _read_refusal(**over: Any) -> dict[str, Any]:
    """`_refusal` as the mover reads it, its time a datetime."""
    return _times(_refusal(**over))


def test_a_refusal_postgres_cannot_store_is_skipped_or_stored_with_a_dash() -> None:
    """Fails when a key Postgres cannot store reaches the insert (failing the org), or when
    a text column no match reads refuses or drops the refusal instead of storing '-' and
    counting it."""
    row, replaced = mover.refusal(_read_refusal(digest=("ab" * 8).encode().ljust(64, b"\x00")))
    assert row is not None and not replaced
    assert row["digest"] == "ab" * 8
    assert row["created_at"] == datetime(2030, 1, 2, 3, 4, 5, tzinfo=UTC)
    for key in ({"scope_value": "a\x00"}, {"user_id": "\udc80"}, {"units": 2**31}):
        assert mover.refusal(_read_refusal(**key)) == (None, False), key
    assert mover.refusal(_read_refusal(units=2**31 - 1))[0] is not None
    for column in ("namespace", "agent", "session_id", "actor", "source_class"):
        row, replaced = mover.refusal(_read_refusal(**{column: "a\x00"}))
        assert replaced and row is not None and row[column] == "-", column


def _insert(table: str, *rows: dict[str, Any]) -> str:
    cols = sorted({c for r in rows for c in r})
    values = ", ".join(
        "(" + ", ".join("NULL" if r.get(c) is None else repr(r[c]) for c in cols) + ")"
        for r in rows
    )
    return f"INSERT INTO loom.{table} ({', '.join(cols)}) VALUES {values}"


async def _drain(pages: Any) -> list[list[dict[str, Any]]]:
    return [page async for page in pages]


@needs_clickhouse
@pytest.mark.asyncio
async def test_each_refusal_key_is_read_once_with_its_earliest_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a key ClickHouse holds twice is read twice (the second insert is a
    conflict, and the counts never match), when the row kept is not the earliest, ties
    broken by namespace, or when the keyset misses or repeats a key across pages, a short
    hash padded as the column pads it."""
    monkeypatch.setattr(mover, "PAGE_ROWS", 2)
    rows = [
        _refusal(namespace="z", created_at="2030-01-01 00:00:00"),
        _refusal(namespace="m", created_at="2030-01-01 00:00:00"),
        # Earlier by namespace, later by time.
        _refusal(namespace="b", created_at="2030-01-02 00:00:00"),
        _refusal(units=4, digest="ab"),
        _refusal(units=4, digest="ac"),
        # Sorts last, so the three rows of the first key share the first page.
        _refusal(kind="payload", scope_value="zz"),
        _refusal(org="other"),
    ]
    ch = LocalCH("USE loom", ddl("memory_refusals"), _insert("memory_refusals", *rows))
    pages = await _drain(mover._refusal_pages(ch, "o", 1, mover.ServerPin()))
    assert [len(p) for p in pages] == [2, 2]
    read = [r for p in pages for r in p]
    keys = [tuple(r[c] for c in mover.REFUSAL_KEY) for r in read]
    assert len(set(keys)) == 4 == len(keys)
    first = next(r for r in read if r["kind"] == "text" and int(r["units"]) == 3)
    assert first["namespace"] == "m"


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_refusal_key_keeps_one_row_however_its_earliest_rows_tie() -> None:
    """Fails when two earliest rows of a key that differ in one column only are not told
    apart by it: a copy taken again could keep the other one."""
    tied = ("agent", "session_id", "actor", "source_class")
    rows = [
        _refusal(units=10 + i, **{column: value})
        for i, column in enumerate(tied)
        for value in ("b", "a")
    ]
    ch = LocalCH("USE loom", ddl("memory_refusals"), _insert("memory_refusals", *rows))
    pages = await _drain(mover._refusal_pages(ch, "o", 1, mover.ServerPin()))
    kept = {int(r["units"]): r for page in pages for r in page}
    assert {column: kept[10 + i][column] for i, column in enumerate(tied)} == dict.fromkeys(
        tied, "a"
    )


class _Answers:
    """A ClickHouse answering every read with `row`."""

    def __init__(self, row: dict[str, Any]) -> None:
        self.row = row

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        return [self.row]


@pytest.mark.asyncio
async def test_an_empty_erasure_answer_names_its_server() -> None:
    """Fails when the erased-chunk or ledger read answers nothing found without naming its
    server: a replica behind the one the pass reads, which has not applied the erasure's
    stamp yet, would let an erased head through unseen."""
    pin = mover.ServerPin()
    pin.check("h")
    for read in (
        lambda ch: mover._erased_chunks(ch, ("o", "n"), ["u"], 1, pin),
        lambda ch: mover._ledger(ch, "o", 1, pin),
    ):
        with pytest.raises(mover.Refused, match="two ClickHouse servers"):
            await read(_Answers({"uris": [], "requests": [], "mover_host": "other"}))
        assert not await read(_Answers({"uris": [], "requests": [], "mover_host": "h"}))


class _StampedOf:
    """A ClickHouse answering each erased-chunk read with the stamped addresses of the list
    it was sent."""

    def __init__(self, stamped: set[str]) -> None:
        self.stamped = stamped
        self.sent: list[list[str]] = []

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.sent.append(params["uris"])
        return [{"uris": [u for u in params["uris"] if u in self.stamped], "mover_host": "h"}]


@pytest.mark.asyncio
async def test_a_page_of_long_deleted_addresses_is_read_in_lists_that_fit_a_field() -> None:
    """Fails when the erased-chunk read binds a page's deleted addresses as one list past
    the field ClickHouse accepts (`ch_params.FIELD_BYTES`), or loses a list's answer."""
    uris = [f"docs/{i}/" + "x" * 20_000 for i in range(10)]
    ch = _StampedOf({uris[0], uris[7]})
    pin = mover.ServerPin()
    assert await mover._erased_chunks(ch, ("o", "n"), uris, 1, pin) == {uris[0], uris[7]}
    assert len(ch.sent) > 1 and [u for part in ch.sent for u in part] == uris
    for part in ch.sent:
        assert sum(ch_params.rendered_width(u) for u in part) <= ch_params.FIELD_BYTES


class _AddsOne:
    """A dedicated connection whose refusal insert adds one row, as when Postgres already
    held the other keys."""

    def transaction(self) -> Any:
        @asynccontextmanager
        async def tx() -> Any:
            yield

        return tx()

    async def execute(self, sql: str, *args: Any) -> str:
        return "INSERT 0 1" if sql.startswith("INSERT INTO loom.memory_refusals") else "OK"


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_pass_counts_every_refusal_sent_and_apart_those_postgres_did_not_hold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the pass leaves a refusal key Postgres already held out of the rows it
    sent, or counts it as added: each changed org sends every key again, which its copy time
    is spent on and `--status` predicts from."""

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _AddsOne()

    monkeypatch.setattr(pg, "dedicated", dedicated)
    rows = [_refusal(), _refusal(units=4)]
    ch = LocalCH("USE loom", ddl("memory_refusals"), _insert("memory_refusals", *rows))
    copied = await mover.copy_refusals(ch, "o", {}, 1, mover.ServerPin())
    assert (copied.refusals, copied.added, copied.rows) == (2, 1, 2)


class _Sent(_AddsOne):
    """A dedicated connection keeping the statements a refusal copy sends."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(self, sql: str, *args: Any) -> str:
        self.sent.append((sql, args))
        return await super().execute(sql, *args)


class _Refuses(_Sent):
    """A dedicated connection whose refusal insert Postgres refuses with `error`."""

    def __init__(self, error: Exception) -> None:
        super().__init__()
        self.error = error

    async def execute(self, sql: str, *args: Any) -> str:
        if sql.startswith("INSERT INTO loom.memory_refusals"):
            raise self.error
        return await super().execute(sql, *args)


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_refusal_key_too_long_for_an_index_refuses_naming_the_org_and_the_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when Postgres's refusal of a refusal's index entry, which names no row, reaches
    the operator without the org and the key, names a key whose text fits an entry
    uncompressed, or names a scope and user twice. With the org's text, the long keys are
    one byte over the bound and the other is at it: a skipped refusal would let a write it
    refuses through."""

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _Refuses(
            asyncpg.exceptions.ProgramLimitExceededError(
                'index row size 2912 exceeds btree version 4 maximum 2704 for index "k"'
            )
        )

    monkeypatch.setattr(pg, "dedicated", dedicated)
    over = _refusal(scope_value="s" * 1_262, user_id="u" * 1_262)
    # Another text of the same scope and user, named with it once.
    again = over | {"digest": "cd" * 32}
    at = _refusal(scope_value="s" * 1_262, user_id="u" * 1_261)
    rows = _insert("memory_refusals", over, again, at)
    ch = LocalCH("USE loom", ddl("memory_refusals"), rows)
    with pytest.raises(mover.Refused) as refused:
        await mover.copy_refusals(ch, "o", {}, 1, mover.ServerPin())
    text = str(refused.value)
    assert text.startswith("org o: index row size 2912"), text
    named = f"identity {'s' * 100!r} of user {'u' * 100!r} (2,601 bytes of index text)"
    assert f"; it is among {named}; the Postgres authority cannot keep it" in text, text
    assert "2,600 bytes" not in text


@needs_clickhouse
@pytest.mark.asyncio
async def test_another_error_of_a_refusal_insert_reaches_the_operator_as_itself(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a refusal insert's error other than an index entry's size, such as a
    cancel, is reported as a key too long."""
    canceled = asyncpg.exceptions.QueryCanceledError("canceling statement due to timeout")

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _Refuses(canceled)

    monkeypatch.setattr(pg, "dedicated", dedicated)
    ch = LocalCH("USE loom", ddl("memory_refusals"), _insert("memory_refusals", _refusal()))
    with pytest.raises(asyncpg.exceptions.QueryCanceledError):
        await mover.copy_refusals(ch, "o", {}, 1, mover.ServerPin())


@needs_clickhouse
@pytest.mark.asyncio
async def test_each_refusal_page_adds_its_unmarked_hints_in_the_copy_s_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the copy inserts a page of long literals without the 'unmarked' hint every
    Postgres writer of the table adds, sends the hint on another connection or once for the
    whole copy instead of beside each page, or hints a literal whose mark is in its page."""
    opened: list[_Sent] = []

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        opened.append(_Sent())
        yield opened[-1]

    async def copied(*rows: dict[str, Any]) -> _Sent:
        """The one connection a copy of `rows` opened."""
        opened.clear()
        ch = LocalCH("USE loom", ddl("memory_refusals"), _insert("memory_refusals", *rows))
        await mover.copy_refusals(ch, "o", {}, 1, mover.ServerPin())
        (conn,) = opened
        return conn

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(mover, "PAGE_ROWS", 1)
    conn = await copied(_refusal(kind="literal", units=40), _refusal(kind="literal", units=41))
    # The units: the insert's eleventh array, the hint's tenth.
    inserts = [
        ("'unmarked'" in sql, args[9] if "'unmarked'" in sql else args[10])
        for sql, args in conn.sent
        if sql.startswith("INSERT INTO loom.memory_refusals")
    ]
    assert inserts == [(False, [40]), (True, [40]), (False, [41]), (True, [41])]
    # A literal whose mark is in its page gets none.
    monkeypatch.setattr(mover, "PAGE_ROWS", 10)
    conn = await copied(_refusal(kind="literal", units=40), _refusal(kind="anchored", units=40))
    assert [sql for sql, _ in conn.sent if "'unmarked'" in sql] == []
    assert any(sql.startswith("INSERT INTO loom.memory_refusals") for sql, _ in conn.sent)


class _ReadBack:
    """A dedicated connection whose cursor reads back `rows`, less the copy's hints
    (`unmarked`) when the read leaves them out."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def transaction(self) -> Any:
        @asynccontextmanager
        async def tx() -> Any:
            yield

        return tx()

    async def cursor(self, sql: str, *args: Any, prefetch: int) -> Any:
        for r in self.rows:
            if r.get("kind") != "unmarked" or "kind <> 'unmarked'" not in sql:
                yield r


def _read_back(monkeypatch: pytest.MonkeyPatch, rows: list[dict[str, Any]]) -> None:
    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _ReadBack(rows)

    monkeypatch.setattr(pg, "dedicated", dedicated)


@pytest.mark.asyncio
async def test_a_refusal_key_the_read_lacks_fails_verification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the copy of an org's refusals verifies while Postgres holds a key the
    ClickHouse read did not return, or another key of the same count: the copy only adds, so
    no pass would remove it."""
    row, _ = mover.refusal(_read_refusal())
    assert row is not None
    key = mover.refusal_key(row)
    copied = mover.Copied(refusals=1, refusal_digest=mover.digest(key))
    # A hint the copy added (`unmarked`) is not a refusal ClickHouse holds.
    _read_back(monkeypatch, [key, key | {"kind": "unmarked"}])
    assert await mover.verify_refusals("o", copied) == []
    _read_back(monkeypatch, [key, key | {"units": 9}])
    assert await mover.verify_refusals("o", copied) == [
        "the copy holds 2 refusal keys and ClickHouse 1 storable ones, or their hashes differ"
    ]
    # As many keys, another one.
    _read_back(monkeypatch, [key | {"units": 9}])
    assert await mover.verify_refusals("o", copied) == [
        "the copy holds 1 refusal keys and ClickHouse 1 storable ones, or their hashes differ"
    ]


@pytest.mark.asyncio
async def test_a_lagging_replica_s_missing_refusal_is_read_again_before_the_run_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a refusal key a replica has not fetched yet stops the run at once, when
    the org's mover rows are promoted before its keys verify, when the refusals a failed try
    added go uncounted, when the run goes on after `VERIFY_TRIES` failures or waits after
    the last, or when the copy records a scope table's fingerprints."""
    tries: list[int] = []
    verified: list[Any] = []
    sleeps: list[float] = []

    async def copy(ch: Any, org: str, recorded: Any, threads: int, pin: Any) -> Any:
        assert recorded == {("memory_refusals", "all"): "f1:1:0:1"}  # the org's tables only
        tries.append(1)
        return mover.Copied(refusals=len(tries), added=1)

    async def verify(org: str, copied: Any) -> list[str]:
        return [] if copied.refusals >= lag else ["short"]

    async def promote(unit: Any) -> None:
        verified.append(unit)

    async def sleep(s: float) -> None:
        assert not verified
        sleeps.append(s)

    monkeypatch.setattr(mover, "copy_refusals", copy)
    monkeypatch.setattr(mover, "verify_refusals", verify)
    monkeypatch.setattr(mover, "_verified", promote)
    monkeypatch.setattr(mover.asyncio, "sleep", sleep)
    passes = {
        t: mover.Pass(scopes={"all": {("o", ""): "f1:1:0:1"}})
        for t in ("datasets", "memory_refusals")
    }
    lag = 2
    copied = await mover._refusals_verified(None, "o", passes, 1, mover.ServerPin())
    assert (copied.refusals, verified, sleeps) == (2, [("o", "")], [mover.TORN_WAIT_S])
    assert copied.added == 2  # the first try's insert committed too
    tries.clear(), verified.clear(), sleeps.clear()
    lag = mover.VERIFY_TRIES + 1
    with pytest.raises(mover.Refused, match="run the pass again once every replica") as e:
        await mover._refusals_verified(None, "o", passes, 1, mover.ServerPin())
    # No wait after the last try.
    assert (len(tries), verified, len(sleeps)) == (mover.VERIFY_TRIES, [], mover.VERIFY_TRIES - 1)
    # The other cause: an org deleted whose removal from the copy has not run yet.
    assert "or the org was deleted and its deletion has not removed it" in str(e.value)
    assert "LOOM_PG_DSN set to this Postgres; `loom org erase --org o`" in str(e.value)


@pytest.mark.asyncio
async def test_a_refusal_try_deferred_after_a_failed_one_carries_what_that_one_added(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the refusals an earlier try added go uncounted once a later try is
    deferred: they are committed, and the next pass finds them held and counts none."""
    tries: list[int] = []

    async def copy(ch: Any, org: str, recorded: Any, threads: int, pin: Any) -> Any:
        tries.append(1)
        if len(tries) == 2:
            raise mover.Deferred("mutation 1 is applying")
        return mover.Copied(refusals=1, added=3)

    async def verify(org: str, copied: Any) -> list[str]:
        return ["short"]

    async def sleep(s: float) -> None:
        pass

    monkeypatch.setattr(mover, "copy_refusals", copy)
    monkeypatch.setattr(mover, "verify_refusals", verify)
    monkeypatch.setattr(mover.asyncio, "sleep", sleep)
    passes = {"memory_refusals": mover.Pass(scopes={"all": {("o", ""): "f1:1:0:1"}})}
    with pytest.raises(mover.Deferred, match="mutation 1 is applying") as e:
        await mover._refusals_verified(None, "o", passes, 1, mover.ServerPin())
    assert (len(tries), e.value.added) == (2, 3)


@pytest.mark.asyncio
async def test_a_refusal_copy_meeting_a_mutation_under_its_lock_is_deferred_having_written_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an org's refusal copy reads while its server still applies a mutation,
    such as the org deletion's delete another replica already waited out before it removed
    the org's refusals from the copy: the copy would add them back."""
    events: list[Any] = []

    class _Conn:
        async def execute(self, sql: str, *args: Any) -> str:
            events.append(("pg", sql))
            return "INSERT 0 0"

        @asynccontextmanager
        async def transaction(self) -> Any:
            yield

    class _Applying:
        async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
            assert "FROM system.mutations" in sql
            events.append(("ch", "mutations"))
            return {"n": 1, "id": "0000000009", "failed": "", "degraded": 0, "mover_host": "h"}

        async def query_all(self, sql: str, params: Any = None) -> list[Any]:
            raise AssertionError("a deferred copy reads no refusal")

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _Conn()

    monkeypatch.setattr(pg, "dedicated", dedicated)
    read = {("memory_refusals", "all"): "f1:1:1:1"}
    with pytest.raises(mover.Deferred, match="mutation 0000000009 .* is applying"):
        await mover.copy_refusals(_Applying(), "o", read, 1, mover.ServerPin())
    lock = next(i for i, e in enumerate(events) if "pg_advisory_xact_lock" in e[1])
    assert events.index(("ch", "mutations")) > lock  # checked under the org's lock
    assert not [e for e in events if "INSERT" in e[1] or "authority_mover_scopes" in e[1]]


@pytest.mark.asyncio
async def test_a_pass_leaves_an_org_whose_refusal_copy_is_deferred_and_records_none_of_its_part_sets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a pass stops at an org whose refusal copy was deferred, records the part
    set of a partition the org holds refusals or a mover row in (its refusals there would
    then be skipped) or one a scope deferred earlier in the pass holds rows in, or leaves
    the refusals that org's earlier tries added out of its count."""
    calls: list[Any] = []

    class _Lock:
        async def fetchval(self, sql: str, *args: Any) -> bool:
            return True

        async def execute(self, sql: str, *args: Any) -> None:
            pass

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _Lock()

    async def nothing(*_: Any) -> None:
        pass

    async def settle(passes: Any, left: Any) -> None:
        calls.append(("settle", set(left)))

    async def fingerprints(*_: Any) -> dict[str, mover.Pass]:
        return {
            "memory": mover.Pass(
                parts={"m1": "z"}, scopes={"m1": {("o", "a"): "h"}}, changed={("o", "a")}
            ),
            "memory_refusals": mover.Pass(
                parts={"p1": "x", "p2": "y"},
                scopes={"p1": {("o", ""): "f"}, "p2": {("p", ""): "g"}},
                held_by={"p1": {("o", "")}, "p2": set()},
                changed={("o", ""), ("p", "")},
            ),
        }

    async def scope(ch: Any, unit: Any, *_: Any) -> mover.Copied:
        calls.append(unit)
        raise mover.Deferred("mutation 1 is applying")

    async def org(ch: Any, unit: Any, *_: Any) -> mover.Copied:
        calls.append(unit)
        if unit == "o":
            raise mover.Deferred("mutation 1 is applying", 2)
        return mover.Copied(refusals=4, added=1)

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(mover, "wait_for_mutations", nothing)
    monkeypatch.setattr(mover, "_settle_parts", settle)
    monkeypatch.setattr(mover, "fingerprints", fingerprints)
    monkeypatch.setattr(mover, "_copy_verified", scope)
    monkeypatch.setattr(mover, "_refusals_verified", org)
    report = await mover.precopy(None, 1)
    left = {("memory", "m1"), ("memory_refusals", "p1")}
    assert calls == [("o", "a"), "o", "p", ("settle", left)]
    assert (report.orgs, report.deferred, report.rows, report.added) == (1, 2, 4, 3)


# ---- pages and fingerprints -------------------------------------------------------------


def _doc_row(uri: str, size: int, **over: Any) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "n",
        "source_uri": uri,
        "doc_id": str(UUID(int=1)),
        "content": "x" * size,
        "metadata": "",
        "version": 1,
        "ingested_at": "2026-01-05 00:00:00",
        **over,
    }


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_document_page_stops_at_its_byte_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a page of documents holds more text than `PAGE_BYTES` (a document may be
    tens of MB) counting each of its large text columns, when one larger than the budget is
    never read, when a short probe the budget cut ends the read, or when the keyset misses
    or repeats a document."""
    monkeypatch.setattr(mover, "PAGE_ROWS", 3)
    monkeypatch.setattr(mover, "PAGE_BYTES", 100)
    # The last probe is short and the budget cuts it: the read goes on past its cut. Each
    # text column counts: the title, access list and metadata as the content, and each row's
    # 6 bytes of short text (`o`, `n`, its one-letter key and three `-`). `a` and `b` fill
    # the budget exactly, and stay on one page.
    sizes = {"a": 44, "b": 44, "e": 10, "f": 10, "g": 10, "j": 60}
    rows = [_doc_row(u, n) for u, n in sizes.items()] + [
        _doc_row("c", 0, title="x" * 30),
        _doc_row("d", 0, access_json="x" * 200),
        _doc_row("i", 0, metadata="x" * 60),
    ]
    ch = LocalCH("USE loom", ddl("documents"), _insert("documents", *rows))
    pages = await _drain(
        mover._pages(
            ch,
            "documents",
            ("o", "n"),
            ("source_uri",),
            1,
            mover.ServerPin(),
            select=", ".join(DOCUMENT_COLUMNS),
            size=mover._DOCUMENT_BYTES,
        )
    )
    assert [[r["source_uri"] for r in p] for p in pages] == [
        ["a", "b"],
        ["c"],
        ["d"],
        ["e", "f", "g"],
        ["i"],
        ["j"],
    ]


@needs_clickhouse
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("content", "x" * 200),
        ("title", "x" * 200),
        ("description", "x" * 200),
        ("metadata", "x" * 200),
        ("access_json", "x" * 200),
        ("original_filename", "x" * 200),
        ("coverage", "x" * 200),
        ("parser", "x" * 200),
        ("hidden_json", "x" * 200),
        ("tags", ["x" * 100, "y" * 100]),
        ("hidden_visible", ["x" * 100, "y" * 100]),
        ("hidden_reviewed", ["x" * 100, "y" * 100]),
    ],
)
async def test_each_text_column_a_writer_does_not_bound_counts_in_a_page(
    monkeypatch: pytest.MonkeyPatch, column: str, value: Any
) -> None:
    """Fails when a page's byte budget leaves out a text column or list a writer accepts at
    any length: documents large in it alone fill one page past the budget."""
    monkeypatch.setattr(mover, "PAGE_BYTES", 100)
    rows = [_doc_row("a", 10), _doc_row("b", 0, **{column: value}), _doc_row("c", 10)]
    ch = LocalCH("USE loom", ddl("documents"), _insert("documents", *rows))
    pages = await _drain(
        mover._pages(
            ch,
            "documents",
            ("o", "n"),
            ("source_uri",),
            1,
            mover.ServerPin(),
            select=", ".join(DOCUMENT_COLUMNS),
            size=mover._DOCUMENT_BYTES,
        )
    )
    assert [[r["source_uri"] for r in p] for p in pages] == [["a"], ["b"], ["c"]]


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_catalog_page_keeps_each_document_version_of_one_dataset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the catalog's keyset leaves out `doc_version`: a dataset holds a row for
    each version of its document, and the rows past a page's end would be lost on both
    sides of the verification."""
    monkeypatch.setattr(mover, "PAGE_ROWS", 2)
    row = {k: v for k, v in _catalog().items() if k not in pg_datasets.TIME_COLUMNS}
    rows = [row | {"doc_version": v} for v in (1, 2, 3)]
    ch = LocalCH("USE loom", ddl("datasets"), _insert("datasets", *rows))
    pages = await _drain(
        mover._pages(
            ch,
            "datasets",
            ("o", "n"),
            mover.DATASET_ORDER,
            1,
            mover.ServerPin(),
            select=datasets.PROJECTION,
        )
    )
    assert [[int(r["doc_version"]) for r in p] for p in pages] == [[1, 2], [3]]


def _column_type(definition: str) -> str:
    """A column's type in `SHOW CREATE`: its definition up to the first space outside
    parentheses, ahead of any DEFAULT, CODEC, STATISTICS, SETTINGS or other clause."""
    depth = 0
    for i, char in enumerate(definition):
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        elif char == " " and depth == 0:
            return definition[:i]
    return definition


def test_a_page_budget_counts_every_text_column_and_list_the_page_reads() -> None:
    """Fails when a text column or a list of texts of `loom.documents` that the page reads
    is left out of the page's byte budget, as a column added to the table would be, and when
    the page reads a column of a type the budget cannot size: `length()` counts a map's
    entries, not its bytes, and is NULL for a NULL string."""
    lines = re.findall(r"^\s+`(\w+)` ([^\n]+?),?$", ddl("documents"), re.M)
    types = {c: _column_type(t) for c, t in lines}
    read = {c: types[c] for c in DOCUMENT_COLUMNS}
    text = {"String", "LowCardinality(String)"}
    lists = {f"Array({t})" for t in text}
    zone = r"'[^']+'"
    times = rf"Date|DateTime(?:\({zone}\))?|DateTime64\(\d(?:, {zone})?\)"
    width = rf"U?Int\d+|Float\d+|Bool|UUID|{times}"
    fixed = re.compile(rf"(?:{width})|Nullable\((?:{width})\)")
    assert set(mover._DOCUMENT_TEXT) == {c for c, t in read.items() if t in text}
    assert set(mover._DOCUMENT_LISTS) == {c for c, t in read.items() if t in lists}
    unsized = {c: t for c, t in read.items() if t not in text | lists and not fixed.fullmatch(t)}
    assert unsized == {}


class _Probes(LocalCH):
    """clickhouse-local, keeping each size probe's row limit."""

    def __init__(self, *setup: str) -> None:
        super().__init__(*setup)
        self.probes: list[int] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> Any:
        if "mover_bytes" in sql and params is not None:
            self.probes.append(params["probe"])
        return await super().query_all(sql, params, **kw)


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_scope_of_large_documents_probes_a_few_at_a_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when each page's size probe reads `PAGE_ROWS` documents however few fit: a part
    without a string's size stream reads the text of every probed document, so a scope of
    documents of tens of MB would read its text many times over."""
    monkeypatch.setattr(mover, "PAGE_ROWS", 8)
    monkeypatch.setattr(mover, "PAGE_BYTES", 100)
    rows = [_doc_row(u, 60) for u in "abcde"] + [_doc_row(u, 1) for u in "fghijklm"]
    ch = _Probes("USE loom", ddl("documents"), _insert("documents", *rows))
    pages = await _drain(
        mover._pages(
            ch,
            "documents",
            ("o", "n"),
            ("source_uri",),
            1,
            mover.ServerPin(),
            select=", ".join(DOCUMENT_COLUMNS),
            size=mover._DOCUMENT_BYTES,
        )
    )
    assert [[r["source_uri"] for r in p] for p in pages] == [
        ["a"],
        ["b"],
        ["c"],
        ["d"],
        ["e", "f", "g"],
        ["h", "i", "j", "k", "l", "m"],
    ]
    # Grown again once the documents are small.
    assert ch.probes == [8, 3, 3, 3, 3, 7]


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_scope_with_no_documents_reads_none_and_names_its_server() -> None:
    """Fails when ClickHouse answers the row naming the server as a row of the scope (a
    constant carried through the join): a memory-only scope would copy a document head of
    defaults, which verification, hashing what the copy stored, would pass; or when an empty
    read leaves the pass's server unchecked."""
    ch = LocalCH("USE loom", ddl("documents"), _insert("documents", _doc_row("a", 5)))
    for reads in (
        lambda pin: mover._pages(
            ch,
            "documents",
            ("o", "other"),
            ("source_uri",),
            1,
            pin,
            select=", ".join(DOCUMENT_COLUMNS),
            size=mover._DOCUMENT_BYTES,
        ),
        lambda pin: mover._pages(ch, "documents", ("o", "other"), ("source_uri",), 1, pin),
        lambda pin: mover._refusal_pages(LocalCH("USE loom", ddl("memory_refusals")), "o", 1, pin),
    ):
        pin = mover.ServerPin()
        assert await _drain(reads(pin)) == []
        assert pin.host  # the empty answer named its server
        other = mover.ServerPin()
        other.check("another-server")
        with pytest.raises(mover.Refused, match="two ClickHouse servers"):
            await _drain(reads(other))


class _Inserts:
    """A Postgres transaction recording the first column each insert stores: a document's
    `source_uri`, a catalog row's `dataset_id`."""

    def __init__(self) -> None:
        self.uris: list[str] = []
        self.datasets: list[str] = []

    async def execute(self, sql: str, *args: Any) -> str:
        if sql.startswith("INSERT INTO loom.knowledge_heads"):
            self.uris += args[2]
        if sql.startswith("INSERT INTO loom.knowledge_datasets"):
            self.datasets += args[2 + mover.KNOWLEDGE_DATASET_COLUMNS.index("dataset_id")]
        return "OK"


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_document_whose_key_postgres_cannot_store_is_skipped_and_counted() -> None:
    """Fails when the copy stores a document whose key (here its `user_id`) Postgres cannot
    store, or drops it without counting it."""
    # ClickHouse's escape, which it reads as a NUL character.
    rows = _insert("documents", _doc_row("a", 5), _doc_row("b", 5, user_id="u-nul"))
    rows = rows.replace("u-nul", "u\\x00")
    ch = LocalCH("USE loom", ddl("documents"), rows)
    conn, out = _Inserts(), mover.Copied()
    await mover._copy_documents(ch, conn, ("o", "n"), 1, mover.ServerPin(), out)
    assert (conn.uris, out.documents, out.skipped["documents"]) == (["a"], 1, 1)


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_catalog_row_whose_key_postgres_cannot_store_is_skipped_and_counted() -> None:
    """Fails when the copy stores a catalog row whose key (here its `user_id`) Postgres
    cannot store, or drops it without counting it."""
    keep = {k: v for k, v in _catalog().items() if k not in pg_datasets.TIME_COLUMNS}
    rows = _insert("datasets", keep, keep | {"dataset_id": "ds_nul", "user_id": "u-nul"})
    ch = LocalCH("USE loom", ddl("datasets"), rows.replace("u-nul", "u\\x00"))
    conn, out = _Inserts(), mover.Copied()
    await mover._copy_datasets(ch, conn, ("o", "n"), 1, mover.ServerPin(), out)
    assert (conn.datasets, out.datasets, out.skipped["datasets"]) == (["ds_sales"], 1, 1)


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_refusal_whose_key_postgres_cannot_store_is_skipped_and_counted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the copy of an org's refusals stores one whose key (here its `user_id`)
    Postgres cannot store, drops it without counting it, leaves the one it stored with '-'
    uncounted, or hashes what it sent otherwise than verification hashes the keys Postgres
    holds."""

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _AddsOne()

    monkeypatch.setattr(pg, "dedicated", dedicated)
    rows = _insert(
        "memory_refusals",
        _refusal(),
        _refusal(user_id="u-nul"),
        _refusal(kind="payload", agent="a-nul"),
    )
    ch = LocalCH(
        "USE loom",
        ddl("memory_refusals"),
        rows.replace("u-nul", "u\\x00").replace("a-nul", "a\\x00"),
    )
    copied = await mover.copy_refusals(ch, "o", {}, 1, mover.ServerPin())
    assert (copied.refusals, copied.skipped["memory_refusals"], copied.replaced) == (2, 1, 1)
    # The copy's hash is the one verification takes of the keys Postgres then holds.
    kept = [mover.refusal(_read_refusal(**over))[0] for over in ({}, {"kind": "payload"})]
    _read_back(monkeypatch, [mover.refusal_key(r) for r in kept if r is not None])
    assert await mover.verify_refusals("o", copied) == []


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_deleted_head_an_erasure_ledger_covers_is_left_out_of_the_copy() -> None:
    """Fails when the copy of a scope's documents judges its deleted heads without the org's
    erasure ledger: a head an erasure reached, with no erased chunk and no stamp after its
    version, would be copied with the text the erasure removed."""
    # 2030-01-01 00:00:00 UTC: stamped in its version's second, as a writer's tombstone.
    version = 1_893_456_000 * 10**9
    deleted = _doc_row("a", 5, version=version, superseded_at="2030-01-01 00:00:00")
    deleted["ingested_at"] = "2030-01-01 00:00:00"
    request = {
        "id": str(UUID(int=1)),
        "org": "o",
        "scope_type": "namespace",
        "scope_value": "n",
        "requester": "r",
        "status": "completed",
        "completed_at": "2030-01-03 00:00:00",
        "version": 1,
    }
    ch = LocalCH(
        "SET enable_quantized_codec = 1",
        "USE loom",
        ddl("documents"),
        ddl("chunks"),
        ddl("erasure_requests"),
        _insert("documents", deleted, _doc_row("b", 5)),
        _insert("erasure_requests", request),
    )
    conn, out = _Inserts(), mover.Copied()
    await mover._copy_documents(ch, conn, ("o", "n"), 1, mover.ServerPin(), out)
    assert (conn.uris, out.left_out) == (["b"], 1)


class _Scripted:
    """A ClickHouse answering each read with the next of `answers`, rows of `source_uri`."""

    def __init__(self, *answers: list[str]) -> None:
        self.answers = list(answers)
        self.after: list[str | None] = []  # the key each read starts after

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.after.append(params.get("k0") if "source_uri > " in sql else None)
        rows = [{"source_uri": u, "mover_bytes": 1, "mover_row": 1} for u in self.answers.pop(0)]
        return [dict(r, mover_host="h") for r in rows or [{"mover_row": 0}]]


@pytest.mark.asyncio
async def test_documents_written_between_the_probe_and_the_page_do_not_end_the_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a short probe ends the scope's read although the page after it came back
    full: documents written before the probed key since the probe filled it, and the ones
    between the page's last and the probed key would go unread."""
    monkeypatch.setattr(mover, "PAGE_ROWS", 3)
    # The probe reads c and d; a1, a2 and b land before the page read fills the page.
    ch = _Scripted(["c", "d"], ["a1", "a2", "b"], ["c", "d"], ["c", "d"])
    pages = await _drain(
        mover._pages(ch, "documents", ("o", "n"), ("source_uri",), 1, mover.ServerPin(), size="1")
    )
    assert [[r["source_uri"] for r in p] for p in pages] == [["a1", "a2", "b"], ["c", "d"]]
    # The read goes on after the page's last key, not after the probed one.
    assert (ch.after, ch.answers) == ([None, None, "b", "b"], [])


@pytest.mark.asyncio
async def test_a_page_read_empty_after_its_probe_goes_on_after_the_probed_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a page that comes back empty, its probed documents deleted between the two
    reads, stops the read with an error or starts the next probe anywhere but after the
    probed key."""
    monkeypatch.setattr(mover, "PAGE_ROWS", 3)
    ch = _Scripted(["a", "b", "c"], [], [])
    pages = await _drain(
        mover._pages(ch, "documents", ("o", "n"), ("source_uri",), 1, mover.ServerPin(), size="1")
    )
    assert pages == []
    assert (ch.after, ch.answers) == ([None, None, "c"], [])


async def _fingerprint(table: str, partition: str, *setup: str) -> str:
    ch = LocalCH("USE loom", *setup)
    out = await mover._partition_fingerprints(ch, table, partition, 1, mover.ServerPin())
    assert len(out) == 1
    return next(iter(out.values()))


@needs_clickhouse
@pytest.mark.asyncio
async def test_the_memory_fingerprint_keeps_its_form() -> None:
    """Fails when the memory tables' fingerprint changes for the same rows: every scope
    copied before would be copied again, and its recorded rows would never match."""
    rows = _insert(
        "memory",
        *(
            {
                "org": "o",
                "namespace": "n",
                "agent": "a",
                "user_id": "u",
                "session_id": "-",
                "memory_key": k,
                "version": 1,
                "content_sha256": "x",
                "memory_id": str(UUID(int=i)),
                "created_at": "2026-01-05 00:00:00",
                "updated_at": "2026-01-05 00:00:00",
            }
            for i, k in enumerate(("k", "j"))
        ),
    )
    setup = ("USE loom", ddl("memory"), rows)
    before = LocalCH(*setup)
    (old,) = await before.query_all(
        "SELECT count() AS n, uniqExact(agent, user_id, session_id, memory_key) AS u, "
        f"toString(sum(cityHash64(tuple(agent, user_id, session_id, memory_key, "
        f"{mover._SMALL})))) AS h FROM loom.memory FINAL WHERE _partition_id = '202601' "
        "GROUP BY org, namespace"
    )
    assert await _fingerprint("memory", "202601", *setup[1:]) == (
        f"f1:{old['n']}:{old['u']}:{old['h']}"
    )


def _form_rows(table: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Rows of `table` in two inserts. For documents and catalog rows the second is a newer
    version of a row of the first, so a read without `FINAL` counts one row more. Each
    catalog row differs from the first in one key column (the document version, the dataset
    id or the source), so a key without any one of them counts fewer. For refusals the
    second repeats a row of the first, and the duplicate counts apart."""
    if table == "documents":
        return [_doc_row("a", 1), _doc_row("b", 1)], [_doc_row("a", 1, version=2)]
    if table == "datasets":
        row = {k: v for k, v in _catalog().items() if k not in pg_datasets.TIME_COLUMNS}
        others = [
            row | {"doc_version": row["doc_version"] + 1},
            row | {"dataset_id": "ds_other"},
            row | {"source_uri": "other.csv"},
        ]
        return [row, *others], [row | {"version": row["version"] + 1}]
    return [_refusal(), _refusal(namespace="m", kind="payload")], [_refusal()]


@needs_clickhouse
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("table", "partition", "unit", "key", "hashed", "final"),
    [
        (
            "documents",
            "202601",
            "org, namespace",
            "uniqExact(source_uri)",
            "source_uri, version, revision, doc_id, content_sha256, superseded_at, "
            "blob_erased_at, user_id, agent, session_id, actor, source_class, ingestion_id, "
            "published_by, protected_by, hidden_visible_by",
            " FINAL",
        ),
        (
            "datasets",
            "all",
            "org, namespace",
            "uniqExact(source_uri, dataset_id, doc_version)",
            "source_uri, dataset_id, doc_version, version, snapshot_id, user_id",
            " FINAL",
        ),
        (
            "memory_refusals",
            "all",
            "org",
            "0",
            "org, namespace, agent, user_id, session_id, scope_kind, scope_value, actor, "
            "source_class, kind, units, digest, created_at",
            "",
        ),
    ],
)
async def test_the_document_catalog_and_refusal_fingerprints_keep_their_form(
    table: str, partition: str, unit: str, key: str, hashed: str, final: str
) -> None:
    """Fails when a document, catalog or refusal fingerprint changes for the same rows (a
    column dropped from its hash or its key, or `FINAL` dropped) while `FORM` stays: a pass
    would judge every unit by a fingerprint its recorded one was not taken in."""
    first, second = _form_rows(table)
    setup = (ddl(table), _insert(table, *first), _insert(table, *second))
    (old,) = await LocalCH("USE loom", *setup).query_all(
        f"SELECT count() AS n, {key} AS u, toString(sum(cityHash64(tuple({hashed})))) AS h "
        f"FROM loom.{table}{final} WHERE _partition_id = '{partition}' GROUP BY {unit}"
    )
    assert await _fingerprint(table, partition, *setup) == f"f1:{old['n']}:{old['u']}:{old['h']}"


@needs_clickhouse
@pytest.mark.asyncio
async def test_an_erasures_stamp_on_a_document_changes_its_fingerprint() -> None:
    """Fails when the fingerprint misses an erasure's in-place update of a document
    (`superseded_at`, `blob_erased_at`, or a user's name blanked in a people column), which
    leaves its version as it was, or the ingestion that wrote it."""
    table = ddl("documents")
    base = await _fingerprint("documents", "202601", table, _insert("documents", _doc_row("a", 1)))
    assert base.startswith("f1:1:1:")
    for change in (
        {"superseded_at": "2026-01-06 00:00:00"},
        {"blob_erased_at": "2026-01-06 00:00:00"},
        {"ingestion_id": "i-2"},
        {"published_by": "ERASED"},
        {"protected_by": "ERASED"},
        {"hidden_visible_by": "ERASED"},
    ):
        stamped = _insert("documents", _doc_row("a", 1, **change))
        assert await _fingerprint("documents", "202601", table, stamped) != base, change


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_catalog_change_without_a_new_version_changes_its_fingerprint() -> None:
    """Fails when the catalog fingerprint misses a row's snapshot or uploader."""
    row = {k: v for k, v in _catalog().items() if k not in pg_datasets.TIME_COLUMNS}
    table = ddl("datasets")
    base = await _fingerprint("datasets", "all", table, _insert("datasets", row))
    assert base.startswith("f1:1:1:")
    for change in ({"snapshot_id": 5}, {"user_id": "other"}):
        changed = _insert("datasets", row | change)
        assert await _fingerprint("datasets", "all", table, changed) != base, change


@needs_clickhouse
@pytest.mark.asyncio
async def test_a_write_that_raises_only_the_version_changes_its_fingerprint() -> None:
    """Fails when the document or catalog fingerprint leaves out `version`: a document's
    metadata edit and a dataset's approval without a retype raise it and change no other
    column the hash covers, so the next pass would keep the old tags or schema state."""
    docs = ddl("documents")
    before = await _fingerprint("documents", "202601", docs, _insert("documents", _doc_row("a", 1)))
    edited = _insert("documents", _doc_row("a", 1, version=2, tags=["new"]))
    assert await _fingerprint("documents", "202601", docs, edited) != before
    row = {k: v for k, v in _catalog().items() if k not in pg_datasets.TIME_COLUMNS}
    table = ddl("datasets")
    before = await _fingerprint("datasets", "all", table, _insert("datasets", row))
    approved = _insert("datasets", row | {"version": row["version"] + 1, "approved_by": "user:y"})
    assert await _fingerprint("datasets", "all", table, approved) != before


@needs_clickhouse
@pytest.mark.asyncio
async def test_the_refusal_fingerprint_is_per_org_and_counts_a_duplicate() -> None:
    """Fails when the refusals are fingerprinted per namespace (their unit is the org), or
    when a second row of one key, which adds no Postgres row, goes unseen."""
    table = ddl("memory_refusals")
    one = await _fingerprint(
        "memory_refusals",
        "all",
        table,
        _insert("memory_refusals", _refusal(), _refusal(namespace="m", kind="payload")),
    )
    assert one.startswith("f1:2:0:")
    out = await mover._partition_fingerprints(
        LocalCH("USE loom", table, _insert("memory_refusals", _refusal())),
        "memory_refusals",
        "all",
        1,
        mover.ServerPin(),
    )
    assert list(out) == [("o", "")]
    twice = _insert("memory_refusals", _refusal(), _refusal(created_at="2030-01-03 00:00:00"))
    assert await _fingerprint("memory_refusals", "all", table, twice) != (
        await _fingerprint("memory_refusals", "all", table, _insert("memory_refusals", _refusal()))
    )


@needs_clickhouse
@pytest.mark.asyncio
async def test_the_erasure_reads_find_the_erased_chunks_and_the_orgs_ledger() -> None:
    """Fails when the reads the left-out rule takes miss an erased chunk of a deleted head
    or an erasure of its org, name another org's or another namespace's stamped chunk, or
    read a request's earlier version too."""
    chunk = {
        "org": "o",
        "namespace": "n",
        "source_uri": "docs/a.md",
        "chunk_idx": 0,
        "content": "c",
        "embedding_model": "m",
        "embedding": [0.1] * 3072,
        "doc_superseded_at": "2030-01-02 00:00:00",
    }
    request = {
        "id": str(UUID(int=1)),
        "org": "o",
        "scope_type": "namespace",
        "scope_value": "n",
        "requester": "r",
        "status": "completed",
        "completed_at": "2030-01-03 00:00:00",
        "version": 1,
    }
    ch = LocalCH(
        "SET enable_quantized_codec = 1",
        "USE loom",
        ddl("chunks"),
        ddl("erasure_requests"),
        _insert(
            "chunks",
            chunk,
            chunk | {"source_uri": "docs/b.md", "doc_superseded_at": None},
            # The same address stamped in another namespace and in another org.
            chunk | {"source_uri": "docs/b.md", "namespace": "m"},
            chunk | {"source_uri": "docs/b.md", "org": "x"},
        ),
        # The request's earlier version, before it finished, in a part of its own.
        _insert(
            "erasure_requests",
            request | {"status": "in_progress", "completed_at": None, "version": 0},
        ),
        _insert("erasure_requests", request, request | {"id": str(UUID(int=2)), "org": "x"}),
    )
    pin = mover.ServerPin()
    uris = ["docs/a.md", "docs/b.md"]
    assert await mover._erased_chunks(ch, ("o", "n"), uris, 1, pin) == {"docs/a.md"}
    (ledger,) = await mover._ledger(ch, "o", 1, pin)
    assert (ledger["scope_type"], ledger["scope_value"]) == ("namespace", "n")
    # Nothing matching still answers, from the pinned server.
    assert await mover._erased_chunks(ch, ("o", "n"), ["missing"], 1, pin) == set()
    assert await mover._ledger(ch, "none", 1, pin) == []
    written = mover.document_row(
        _from_clickhouse(_document(superseded_at=AT_VERSION, access_json=""))
        | {"ingested_at": datetime(2030, 1, 2)}
    )
    assert mover.erased_head(written, set(), [ledger])


# ---- a pass -----------------------------------------------------------------------------


def test_a_scope_and_an_org_record_only_their_own_tables() -> None:
    """Fails when a scope's copy records (and so promotes) the refusals' fingerprint, or an
    org's copy a scope table's."""
    passes = {
        t: mover.Pass(scopes={"all": {("o", ""): "f1:1:0:1", ("o", "n"): "f1:1:1:1"}})
        for t in ("datasets", "memory_refusals")
    }
    assert mover._fingerprints_for(("o", "n"), passes) == {("datasets", "all"): "f1:1:1:1"}
    assert mover._fingerprints_for(("o", ""), passes, mover.ORG_SOURCES) == {
        ("memory_refusals", "all"): "f1:1:0:1"
    }


@pytest.mark.asyncio
async def test_a_pass_copies_changed_orgs_refusals_after_the_scopes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a pass copies a refusal unit as a scope, skips it, leaves its counts out
    of the report, or copies, refuses on, or counts as changed an org whose name Postgres
    cannot store instead of counting it apart: no write the Postgres authority accepts can
    match its refusals, and only the org's deletion clears them."""
    calls: list[Any] = []
    org_unit = ("o", "")

    class _Lock:
        async def fetchval(self, sql: str, *args: Any) -> bool:
            return True

        async def execute(self, sql: str, *args: Any) -> None:
            pass

    @asynccontextmanager
    async def dedicated(**_: Any) -> Any:
        yield _Lock()

    async def nothing(*_: Any) -> None:
        pass

    async def fingerprints(*_: Any) -> dict[str, mover.Pass]:
        return {
            "documents": mover.Pass(changed={("o", "n")}),
            "memory_refusals": mover.Pass(changed={org_unit}, rows={org_unit: 7}),
        }

    async def scope(ch: Any, unit: Any, *_: Any) -> mover.Copied:
        calls.append(("scope", unit))
        return mover.Copied(documents=2, left_out=1, skipped=Counter(documents=1))

    async def org(ch: Any, unit: Any, *_: Any) -> mover.Copied:
        calls.append(("org", unit))
        return mover.Copied(refusals=4, added=3, replaced=1)

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(mover, "wait_for_mutations", nothing)
    monkeypatch.setattr(mover, "_settle_parts", nothing)
    monkeypatch.setattr(mover, "fingerprints", fingerprints)
    monkeypatch.setattr(mover, "_copy_verified", scope)
    monkeypatch.setattr(mover, "_refusals_verified", org)
    report = await mover.precopy(None, 1)
    assert calls == [("scope", ("o", "n")), ("org", "o")]
    # Every refusal sent counts toward the copy rate, the ones Postgres held included.
    assert (report.scopes, report.orgs, report.rows, report.added) == (1, 1, 6, 3)
    assert (report.left_out, report.skipped, report.replaced) == (1, {"documents": 1}, 1)
    assert report.changed == {"documents": 1, "memory_refusals": 1}
    calls.clear()
    org_unit = ("o\x00", "")
    report = await mover.precopy(None, 1)
    assert calls == [("scope", ("o", "n"))]
    assert (report.orgs, report.unstorable_orgs, report.skipped) == (0, 1, {"documents": 1})
    assert report.changed == {"documents": 1, "memory_refusals": 0}
