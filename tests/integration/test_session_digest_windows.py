"""A session handed off in several calls keeps one digest that holds its earliest facts."""

import uuid
from types import SimpleNamespace

import httpx
import pytest

from server.core.ch import get_client, set_query_tag
from server.memory.app import blacklist_guard, session_summary
from tests.integration._resources import unique_org


@pytest.fixture
async def connected():
    ch = get_client()
    await ch.connect()
    yield ch
    await ch.disconnect()


async def test_two_extraction_calls_of_one_session_leave_one_digest_led_by_the_first_ones_facts(
    control_plane_url, mint_test_token, connected
):
    """The op a coding-agent plugin calls once per window: the second call's digest
    keeps what the first extracted, where it stood."""
    org = unique_org("digest-op-windows")
    identity = {"org": org, "namespace": "facts", "agent": "writer", "session_id": "session"}
    token = mint_test_token(org=org, namespaces=["facts"], roles=["writer"])
    windows = [
        [
            {"role": "user", "content": "My dog Bowie is seven years old."},
            {"role": "assistant", "content": "Noted that Bowie is seven."},
        ],
        [
            {"role": "user", "content": "We deploy on Tuesdays and Thursdays."},
            {"role": "assistant", "content": "Noted the deploy days."},
        ],
    ]

    async def stored():
        set_query_tag("test.digest_windows.read")
        rows = await connected.query_all(
            "SELECT derived_from, key_facts FROM loom.session_summaries FINAL "
            "WHERE org = {org:String} AND namespace = 'facts' AND session_id = 'session'",
            params={"org": org},
        )
        assert len(rows) == 1, rows
        return rows[0]

    async with httpx.AsyncClient(
        base_url=control_plane_url, headers={"Authorization": f"Bearer {token}"}, timeout=120
    ) as client:

        async def extract(**fields):
            result = await client.post("/v1/memory.set_from_messages", json={**identity, **fields})
            assert result.status_code == 200, result.text
            return {row["memory_key"] for row in result.json()["written"]}

        first_keys = await extract(messages=windows[0])
        first = await stored()
        assert first["derived_from"] and set(first["derived_from"]) <= first_keys
        second_keys = await extract(messages=windows[1], last_messages=windows[0])
        second = await stored()
    kept = len(first["derived_from"])
    assert second["derived_from"][:kept] == first["derived_from"]
    assert second["key_facts"][:kept] == first["key_facts"]
    added = second["derived_from"][kept:]
    assert added and set(added) <= second_keys - first_keys


async def test_each_hand_off_of_a_session_builds_on_its_stored_digest(
    control_plane_url, mint_test_token, connected
):
    org = unique_org("digest-windows")
    identity = {"org": org, "namespace": "facts", "agent": "writer", "session_id": "session"}
    token = mint_test_token(org=org, namespaces=["facts"], roles=["writer"])
    nonce = uuid.uuid4().hex
    text = {key: f"{key} fact {nonce}" for key in ("first", "second", "third", "fourth")}

    async def stored():
        set_query_tag("test.digest_windows.read")
        rows = await connected.query_all(
            "SELECT derived_from, key_facts, summary_text, version "
            "FROM loom.session_summaries FINAL "
            "WHERE org = {org:String} AND namespace = 'facts' AND session_id = 'session'",
            params={"org": org},
        )
        assert len(rows) == 1, rows
        return rows[0]

    async with httpx.AsyncClient(
        base_url=control_plane_url, headers={"Authorization": f"Bearer {token}"}, timeout=120
    ) as client:

        async def call(op, **fields):
            result = await client.post(f"/v1/{op}", json={**identity, **fields})
            assert result.status_code == 200, result.text
            return result.json()

        async def hand_off(*keys):
            """One call of the session: its rows committed, then its digest projected."""
            set_query_tag("test.digest_windows.write")
            written = [
                await call("memory.set", memory_key=key, memory_type="episodic", value=text[key])
                for key in keys
            ]
            blacklist_guard.invalidate_cache(org)
            await session_summary._write_session_summary(
                SimpleNamespace(**identity, user_id="-", run_id="-"),
                SimpleNamespace(written=written, observation_date=None),
            )
            return await stored()

        first = await hand_off("first", "second")
        assert first["derived_from"] == ["first", "second"]
        assert first["key_facts"] == [text["first"], text["second"]]

        # The second call's digest holds the first call's facts ahead of its own.
        second = await hand_off("third")
        assert second["derived_from"] == ["first", "second", "third"]
        assert second["key_facts"] == [text["first"], text["second"], text["third"]]
        assert second["summary_text"] == "\n".join(second["key_facts"])
        assert second["version"] > first["version"]

        # A call that commits a row the digest holds already writes no new digest.
        assert (await hand_off("first"))["version"] == second["version"]

        # A fact deleted since leaves the digest at the session's next call.
        await call("memory.delete", memory_key="second")
        fourth = await hand_off("fourth")
        assert fourth["derived_from"] == ["first", "third", "fourth"]
        assert fourth["key_facts"] == [text["first"], text["third"], text["fourth"]]
        assert text["second"] not in fourth["summary_text"]
