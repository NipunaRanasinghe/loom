"""Context offloads under the Postgres authority, on a Postgres database of its own beside
the test ClickHouse and, for the bucket cases, a local S3-compatible store
(`LOOM_TEST_S3_ENDPOINT`, skipped without it): server/memory/app/offload_heads.py,
server/memory/store/pg_context_offloads.py.

- With a bucket an offload is an object and a head that names it, and Postgres holds no
  bytes; a re-offload with other content deletes the old object, two concurrent first
  offloads of a key leave one head and one object, and a repeat of the same content by
  the same user, of any type, writes no object, sends no delete and moves the head's
  expiry.
- The retention sweep deletes an expired head and its object; the bucket walk deletes an
  object no head names once it is a day old; erasure by namespace and by user leaves no
  object or head of the scope (the user's objects without a head included) and the census
  counts none; org deletion empties the org's offload prefix.
- Bytes that are gone answer found=false, a fetch that read a head before a replacement
  reads the new bytes, a store that fails answers 503, and a key Postgres cannot store
  answers found=false.
- `loom reconcile` deletes the heads whose bytes a restore left in no store and keeps the
  others, a head under the prefix before a prefix change among them.
- Without a bucket the bytes are an `#offload/` row with the head's expiry, and a repeat
  writes a new row only when its expiry is later than the row's.
- The first boot copies ClickHouse's live offloads into heads that name their rows.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import ch, object_store, pg
from server.core.errors import BackendUnavailableError
from server.erasure.store import org_scope, pg_ledger, steps_pg
from server.memory.api.models_context_offload import ContextFetchInput, ContextOffloadInput
from server.memory.app import context_offload as handlers
from server.memory.app import offload_restore, offloads_boot
from server.memory.store import pg_context_offloads as heads
from server.memory.workers import offload_gc
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

NS = "n"
PREFIX = "it/originals"


@pytest.fixture
async def stores(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    async with own_database() as dsn:
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        client = ch.get_client()
        await client.connect()
        try:
            yield dsn
        finally:
            await client.disconnect()
            await pg.close_pool()


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch, stores: str) -> Any:
    endpoint = os.environ.get("LOOM_TEST_S3_ENDPOINT") or pytest.skip("needs LOOM_TEST_S3_ENDPOINT")
    import boto3

    for name, value in {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(name, value)
    bucket = f"loom-it-{uuid.uuid4().hex[:12]}"
    client = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1")
    client.create_bucket(Bucket=bucket)
    for field, value in {
        "document_object_store": "s3",
        "document_s3_bucket": bucket,
        "document_s3_endpoint_url": endpoint,
        "document_s3_region": "us-east-1",
        "document_s3_prefix": PREFIX,
    }.items():
        monkeypatch.setattr(settings, field, value)
    object_store._client_for.cache_clear()
    yield client, bucket
    object_store._client_for.cache_clear()
    left = client.list_objects_v2(Bucket=bucket).get("Contents", [])
    if left:
        client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": o["Key"]} for o in left]})
    client.delete_bucket(Bucket=bucket)


def _keys(s3: Any, prefix: str = f"{PREFIX}-offloads/") -> list[str]:
    client, bucket = s3
    out = client.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
    return sorted(o["Key"] for o in out)


async def _offload(org: str, content: str, **kw: Any) -> Any:
    ident = {"org": org, "namespace": kw.pop("namespace", NS), "agent": "a"}
    return await handlers.handle_context_offload(
        ContextOffloadInput(**ident, content=content, **kw)
    )


async def _fetch(org: str, key: str, **kw: Any) -> Any:
    ident = {"org": org, "namespace": kw.pop("namespace", NS), "agent": "a"}
    return await handlers.handle_context_fetch(ContextFetchInput(**ident, blob_key=key, **kw))


async def _head(org: str, key: str, namespace: str = NS) -> dict[str, Any] | None:
    row = await pg.fetchrow(
        "SELECT * FROM loom.context_offloads WHERE org = $1 AND namespace = $2 AND blob_key = $3",
        org,
        namespace,
        key,
    )
    return None if row is None else dict(row)


async def _rows(org: str) -> list[dict[str, Any]]:
    return await ch.get_client().query_all(
        "SELECT blob_key, content, expires_at, user_id FROM loom.context_blobs "
        "WHERE org = {org:String} ORDER BY version",
        params={"org": org},
    )


# --- with a bucket ---------------------------------------------------------------------------


async def test_with_a_bucket_an_offload_is_an_object_and_a_head(s3: Any) -> None:
    org = unique_org("offload")
    text = "a log\n" * 100
    out = await _offload(org, text, content_type="text/x-log", user_id="u1")
    head = await _head(org, out.blob_key)
    assert head is not None
    (key,) = _keys(s3)
    assert key == f"{PREFIX}-offloads/{org}/{NS}/u1/{head['write_id'].hex}"
    assert head["location"] == f"s3://{s3[1]}/{key}" and head["bytes_expires_at"] is None
    assert head["sha256"] == out.sha256 and head["user_id"] == "u1"
    # Postgres holds no bytes (the summary is the first 200 characters), and ClickHouse
    # holds no row of the offload.
    assert not any(isinstance(v, str) and text in v for v in head.values())
    assert await _rows(org) == []
    got = await _fetch(org, out.blob_key, limit=12)
    assert (got.found, got.content, got.content_type) == (True, "a log\na log\n", "text/x-log")
    assert got.total_chars == 600 and got.total_lines == 100 and got.next_offset == 12


async def test_a_reoffload_of_other_content_deletes_the_old_object(s3: Any) -> None:
    org = unique_org("offload")
    await _offload(org, "first", blob_key="k")
    (first,) = _keys(s3)
    await _offload(org, "second", blob_key="k")
    (second,) = _keys(s3)
    assert second != first
    assert (await _fetch(org, "k")).content == "second"


async def test_two_concurrent_first_offloads_leave_one_head_and_one_object(s3: Any) -> None:
    org = unique_org("offload")
    await asyncio.gather(_offload(org, "one", blob_key="k"), _offload(org, "two", blob_key="k"))
    head = await _head(org, "k")
    assert head is not None
    (key,) = _keys(s3)
    assert key.endswith(head["write_id"].hex)
    assert (await _fetch(org, "k")).content in ("one", "two")


async def test_a_repeat_writes_no_object_and_moves_the_expiry(
    s3: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("offload")
    out = await _offload(org, "same", user_id="u1", ttl_seconds=3600)
    before = await _head(org, out.blob_key)
    puts: list[str] = []
    deletes: list[str] = []
    real_put, real_delete = object_store.put, object_store.delete

    async def put(loc: Any, *a: Any) -> None:
        puts.append(loc.key)
        await real_put(loc, *a)

    async def delete(bucket: str, keys: list[str]) -> None:
        deletes.extend(keys)
        await real_delete(bucket, keys)

    monkeypatch.setattr(object_store, "put", put)
    monkeypatch.setattr(object_store, "delete", delete)
    await _offload(org, "same", user_id="u1", ttl_seconds=7200, summary="again")
    after = await _head(org, out.blob_key)
    assert before is not None and after is not None
    assert (puts, deletes) == ([], [])
    assert after["write_id"] == before["write_id"] and after["summary"] == "again"
    assert after["expires_at"] - before["expires_at"] >= timedelta(seconds=3599)
    # Another type is a repeat that sets the type; another user writes new bytes and
    # deletes the old object.
    await _offload(org, "same", user_id="u1", content_type="text/markdown")
    assert (puts, deletes) == ([], [])
    assert (await _fetch(org, out.blob_key)).content_type == "text/markdown"
    await _offload(org, "same", user_id="u2")
    assert len(puts) == 1 and len(deletes) == 1
    assert len(_keys(s3)) == 1


async def test_the_sweep_deletes_an_expired_head_and_its_object(s3: Any) -> None:
    org = unique_org("offload")
    await _offload(org, "old", blob_key="old")
    await _offload(org, "live", blob_key="live")
    await pg.execute(
        "UPDATE loom.context_offloads SET expires_at = now() - interval '1 minute' "
        "WHERE org = $1 AND blob_key = 'old'",
        org,
    )
    deleted, last = await heads.sweep_expired(100, None)
    assert deleted >= 1 and last is not None
    assert await _head(org, "old") is None and await _head(org, "live") is not None
    (key,) = _keys(s3)
    assert key.endswith((await _head(org, "live") or {})["write_id"].hex)
    assert (await _fetch(org, "old")).found is False


async def test_the_bucket_walk_deletes_an_object_no_head_names_once_old(
    s3: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("offload")
    await _offload(org, "kept", blob_key="kept")
    client, bucket = s3
    orphan = f"{PREFIX}-offloads/{org}/{NS}/u1/{uuid.uuid4().hex}"
    client.put_object(Bucket=bucket, Key=orphan, Body=b"x")
    assert await offload_gc._walk() == 0  # younger than a day
    monkeypatch.setattr(offload_gc, "ORPHAN_AGE", timedelta(0))
    assert await offload_gc._walk() == 1
    keys = _keys(s3)
    assert orphan not in keys and len(keys) == 1


async def test_erasure_leaves_no_object_or_head_of_its_scope(s3: Any) -> None:
    org = unique_org("offload")
    for ns, user in (("a", "u1"), ("b", "u1"), ("a", "u2")):
        await _offload(org, f"{ns} {user}", namespace=ns, user_id=user)
    client, bucket = s3
    # An object of the user in a namespace where they hold no head (a write whose head
    # never committed).
    stray = f"{PREFIX}-offloads/{org}/c/u1/{uuid.uuid4().hex}"
    client.put_object(Bucket=bucket, Key=stray, Body=b"x")
    # A restore's replay of the step counts the heads written after its erasure first.
    hour_ago = datetime.now(UTC) - timedelta(hours=1)
    step = {"pg_context_offloads.delete"}
    assert await steps_pg.pg_written_after(org, "user_id", "u1", hour_ago, step) == 2
    assert await steps_pg.pg_written_after(org, "namespace", ["a"], hour_ago, step) == 2
    assert await steps_pg.delete_pg_context_offloads_by_user(org, "u1") == 2
    (left,) = _keys(s3)
    assert f"/{org}/a/u2/" in left
    census = await steps_pg.pg_residue(org, "user_id", "u1")
    assert census["pg:loom.context_offloads"] == 0
    assert (await steps_pg.pg_residue(org, "user_id", "u2"))["pg:loom.context_offloads"] == 1
    assert await steps_pg.delete_pg_context_offloads_by_namespace(org, ["a"]) == 1
    assert _keys(s3) == []
    assert (await steps_pg.pg_residue(org, "namespace", ["a"]))["pg:loom.context_offloads"] == 0


async def test_org_deletion_empties_the_offload_prefix(s3: Any) -> None:
    org = unique_org("offload")
    await _offload(org, "x", namespace="a")
    await _offload(org, "y", namespace="b")
    assert await org_scope.object_residue(org) == {object_store.offload_prefix(org): 2}
    await org_scope.delete_objects(org)
    assert _keys(s3) == [] and await org_scope.object_residue(org) == {}


async def test_bytes_that_are_gone_answer_found_false(s3: Any) -> None:
    org = unique_org("offload")
    await _offload(org, "here", blob_key="k")
    client, bucket = s3
    (key,) = _keys(s3)
    client.delete_object(Bucket=bucket, Key=key)
    got = await _fetch(org, "k")
    assert (got.found, got.content) == (False, "")


async def test_a_fetch_that_read_a_replaced_head_reads_the_new_bytes(
    s3: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("offload")
    await _offload(org, "old", blob_key="k")
    stale = await heads.read(org, NS, "k")
    await _offload(org, "new", blob_key="k")
    reads = [stale]
    real = heads.read

    async def read(*a: Any) -> Any:
        return reads.pop() if reads else await real(*a)

    monkeypatch.setattr(heads, "read", read)
    got = await _fetch(org, "k")
    assert (got.found, got.content) == (True, "new")


async def test_a_bucket_that_fails_answers_503(s3: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    org = unique_org("offload")
    await _offload(org, "here", blob_key="k")

    async def failing(loc: Any) -> bytes:
        raise object_store.ObjectStoreError("object store read failed (500)", operation="read")

    monkeypatch.setattr(object_store, "read", failing)
    with pytest.raises(BackendUnavailableError):
        await _fetch(org, "k")


async def test_reconcile_after_a_postgres_restore_deletes_the_heads_whose_object_went(
    s3: Any,
) -> None:
    org = unique_org("offload")
    await _offload(org, "kept", blob_key="kept")
    await _offload(org, "before", blob_key="k")
    restored = await _head(org, "k")
    await _offload(org, "after", blob_key="k")
    assert restored is not None
    # The restore brings back the head as it was at the point; the replacement after the
    # point deleted its object.
    await pg.execute(
        "UPDATE loom.context_offloads SET write_id = $2, location = $3, sha256 = $4 "
        "WHERE org = $1 AND blob_key = 'k'",
        org,
        restored["write_id"],
        restored["location"],
        restored["sha256"],
    )
    done = await offload_restore.reconcile("postgres", ch=ch.get_client())
    assert done.deleted == 1
    assert await _head(org, "k") is None and await _head(org, "kept") is not None
    assert (await _fetch(org, "kept")).content == "kept"


async def test_reconcile_keeps_a_head_under_the_prefix_before_a_change(
    s3: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("offload")
    await _offload(org, "old prefix", blob_key="k")
    (key,) = _keys(s3)
    monkeypatch.setattr(settings, "document_s3_prefix", "it/new")
    done = await offload_restore.reconcile("postgres", ch=ch.get_client())
    assert done.deleted == 0 and await _head(org, "k") is not None
    assert _keys(s3) == [key] and (await _fetch(org, "k")).content == "old prefix"


# --- without a bucket ------------------------------------------------------------------------


async def test_without_a_bucket_the_bytes_are_a_row_of_their_own(stores: str) -> None:
    org = unique_org("offload")
    text = "row bytes " * 50
    out = await _offload(org, text, user_id="u1", ttl_seconds=3600)
    head = await _head(org, out.blob_key)
    assert head is not None
    (row,) = await _rows(org)
    assert row["blob_key"] == f"#offload/{head['write_id'].hex}" and row["user_id"] == "u1"
    assert head["location"] == "ch:" + row["blob_key"]
    assert head["bytes_expires_at"] == row["expires_at"].replace(tzinfo=UTC)
    assert head["expires_at"] == head["bytes_expires_at"]
    assert not any(isinstance(v, str) and text in v for v in head.values())
    assert (await _fetch(org, out.blob_key)).content == text
    # A repeat that expires no later than the row writes none; a later one writes a row.
    await _offload(org, text, user_id="u1", ttl_seconds=600)
    assert len(await _rows(org)) == 1
    await _offload(org, text, user_id="u1", ttl_seconds=7200)
    rows = await _rows(org)
    assert len(rows) == 2
    head = await _head(org, out.blob_key)
    assert head is not None and head["location"] == "ch:" + rows[-1]["blob_key"]
    assert (await _fetch(org, out.blob_key)).content == text


async def test_a_row_that_is_gone_answers_found_false_and_reconcile_deletes_its_head(
    stores: str,
) -> None:
    org = unique_org("offload")
    await _offload(org, "gone", blob_key="gone")
    await _offload(org, "kept", blob_key="kept")
    head = await _head(org, "gone")
    assert head is not None
    await ch.get_client().execute(
        "DELETE FROM loom.context_blobs WHERE org = {org:String} AND blob_key = {key:String}",
        params={"org": org, "key": head["location"].removeprefix("ch:")},
    )
    assert (await _fetch(org, "gone")).found is False
    done = await offload_restore.reconcile("clickhouse", ch=ch.get_client())
    assert done.deleted == 1
    assert await _head(org, "gone") is None and await _head(org, "kept") is not None


async def test_the_first_boot_copies_clickhouses_offloads_into_heads(stores: str) -> None:
    org = unique_org("offload")
    now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    base = {"org": org, "namespace": NS, "agent": "a", "session_id": "-", "run_id": "-"}
    rows = [
        {**base, "blob_key": "tool/log", "user_id": "u1", "content": "copied", "sha256": "s1"},
        {**base, "blob_key": "page/abc", "user_id": "-", "content": "a page", "sha256": "s2"},
        {**base, "blob_key": "nul", "user_id": "u\x00", "content": "kept", "sha256": "s3"},
        {**base, "blob_key": "erased", "user_id": "u2", "content": "theirs", "sha256": "s4"},
    ]
    await ch.get_client().insert(
        "loom.context_blobs",
        [
            {
                **r,
                "content_bytes": len(r["content"]),
                "content_type": "text/plain",
                "summary": "sum\x00mary",
                "created_at": now,
                "expires_at": now + timedelta(days=1),
                "tombstoned_at": None,
                "version": 1,
            }
            for r in rows
        ],
    )
    # An erasure of u2 not completed: the copy leaves their row out.
    await pg_ledger.record(
        {
            "org": org,
            "id": uuid.uuid4(),
            "scope_type": "user_id",
            "scope_value": "u2",
            "requested_at": datetime.now(UTC),
        }
    )
    copied = await offloads_boot.copy_at_boot(ch.get_client())
    assert copied.heads >= 1 and copied.unstorable >= 1 and copied.left_out >= 1
    head = await _head(org, "tool/log")
    assert head is not None and head["location"] == "ch:tool/log"
    assert head["summary"] == "summary" and head["bytes_expires_at"] == head["expires_at"]
    for key in ("page/abc", "nul", "erased"):
        assert await _head(org, key) is None
    assert (await _fetch(org, "tool/log")).content == "copied"
    assert (await offloads_boot.copy_at_boot(ch.get_client())).pages == 0


async def test_a_name_postgres_cannot_store_is_refused_before_any_write(stores: str) -> None:
    from server.core.errors import ValidationError

    org = unique_org("offload")
    with pytest.raises(ValidationError, match="summary"):
        await _offload(org, "x", summary="a\x00b")
    assert await _rows(org) == []
    # A preview drops the NUL instead.
    out = await _offload(org, "a\x00b")
    assert out.summary == "ab"
    # A fetch of a key no head can hold finds nothing, as ClickHouse-only answers.
    assert (await _fetch(org, "a\x00b")).found is False


async def test_the_table_size_is_read_with_the_vacuum_statistics(stores: str) -> None:
    org = unique_org("offload")
    await _offload(org, "sized")
    (row,) = await pg.table_stats(["context_offloads"])
    assert row["bytes"] > 0
