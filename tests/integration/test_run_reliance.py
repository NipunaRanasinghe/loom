"""run.reliance: what one run was served beside what its client reported relying on.

A read under a run lists the item at the version the read held; a report of a key
reads beside the versions served and never names one of them; a report with no read
on record says the recall is not recorded, also for a read made with receipts off. The
op answers alike over HTTP, the Python SDK and the CLI, and lists the same items and
states over MCP by name, where an answer leaves out its empty fields. A run id two
namespaces share lists each namespace's own items, and a cut answer keeps the reported
item and each item's highest versions. A run opened in an MCP session also lists the
reads that session made while it was open. A call that names other namespaces lists
what the run was served from each one its caller may read, inside the run's window, in
one statement whatever their number.
"""

from __future__ import annotations

import asyncio
import json
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk" / "python"))

from tests.integration._eventually import eventually, overrides_adopted  # noqa: E402
from tests.integration._resources import past_rate_limit, unique_org  # noqa: E402
from tests.integration.test_extraction_status_mine import _loom_op, _mint  # noqa: E402
from tests.integration.test_mcp_session_run_scope import (  # noqa: E402
    FACT,
    KEY,
    NOTE,
    PAST_THE_SECOND,
    URI,
    _http,
    _op,
    _read_by_the_pages_statement,
    _stored_fact,
    _subject,
)
from tests.integration.test_mcp_session_run_scope import (  # noqa: E402
    _mint as _session_token,
)
from tests.integration.test_read_receipts import (  # noqa: E402
    ORG,
    _landed,
    _read,
    receipts_switch,  # noqa: F401 — the fixture, used by name
)

pytestmark = pytest.mark.asyncio

FIRST = "the orders cluster keeps seven daily snapshots"
SECOND = "the orders cluster keeps fourteen daily snapshots"
THIRD = "the billing cluster keeps thirty daily snapshots"


def _ns(label: str) -> str:
    return f"rel-{label}-{uuid.uuid4().hex[:6]}"


def _rev(*versions: Any) -> dict[str, Any]:
    """A revision as a call that asks for no text lists it: served by a current read,
    with no text beside it."""
    return {
        "versions": [str(v) for v in versions],
        "past_time": False,
        "match": None,
        "served": None,
    }


def _unfound(answer: dict[str, Any]) -> bool:
    """Whether `answer` is that of a run the namespace does not hold: no item, and a
    coverage that never reads as complete."""
    listed = {k: v for k, v in answer.items() if k != "coverage"}
    return (
        listed == {"found": False, "items": [], "truncated": False}
        and answer["coverage"]["complete"] is False
    )


def _filled(value: Any) -> Any:
    """`value` as an MCP answer carries it: without its empty fields."""
    if isinstance(value, dict):
        return {k: _filled(v) for k, v in value.items() if v not in ("", [], None)}
    if isinstance(value, list):
        return [_filled(v) for v in value]
    return value


async def _begin(agent: Any, run_id: str = "") -> str:
    return str((await agent.run.begin(goal="answer a retention question", run_id=run_id))["run_id"])


async def _listed(agent: Any, run: str, revisions: int) -> list[dict[str, Any]]:
    """The run's items once the record holds `revisions` revisions: a receipt is written
    after its answer."""

    async def items() -> list[dict[str, Any]]:
        answer = await agent.run.reliance(run)
        held = sum(len(item["revisions"]) for item in answer["items"])
        return answer["items"] if held >= revisions else []

    return await eventually(items, description=f"{revisions} revisions of {run} are listed")


async def test_an_unreported_read_is_returned_at_its_version(
    control_plane_url: str, ch_client: Any
) -> None:
    from loom import Agent

    ns = _ns("returned")
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        await a.memory.set("snapshots", FIRST, memory_type="semantic")
        run = await _begin(a)
        got = await _read(a, "memory.get", run, memory_key="snapshots")
        await _landed(ch_client, ns, run_id=run)
        answer = await a.run.reliance(run)

    assert (answer["found"], answer["truncated"]) == (True, False)
    [item] = answer["items"]
    assert (item["kind"], item["key"], item["state"]) == ("memory", "snapshots", "returned")
    # a memory version is past 2^53: the wire carries its digits
    assert item["revisions"] == [_rev(got["version"])] and item["now"] is None
    assert datetime.fromisoformat(item["last_served_at"]).tzinfo is not None


async def test_a_key_only_report_reads_reported_beside_the_versions_served(
    control_plane_url: str,
) -> None:
    from loom import Agent

    ns = _ns("reported")
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        run = await _begin(a)
        await a.memory.set("snapshots", FIRST, memory_type="semantic")
        first = await _read(a, "memory.get", run, memory_key="snapshots")
        await a.memory.set("snapshots", SECOND, memory_type="semantic")
        second = await _read(a, "memory.get", run, memory_key="snapshots")
        closed = await a.run.complete(run, memories_used=["snapshots"])
        assert closed["used_applied"] == 1, closed
        [item] = await _listed(a, run, revisions=2)

    assert second["version"] > first["version"]
    # the report names a key and no revision: it never reads as a revision served
    assert item["state"] == "reported"
    assert item["revisions"] == [_rev(second["version"]), _rev(first["version"])]


async def test_a_report_without_a_record_is_not_recorded_also_with_receipts_off(
    control_plane_url: str,
    ch_client: Any,
    receipts_switch: httpx.AsyncClient,  # noqa: F811
) -> None:
    from loom import Agent

    ns = _ns("unrecorded")
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        await a.memory.set("never_read", FIRST, memory_type="semantic")
        await a.memory.set("read_while_off", SECOND, memory_type="semantic")
        # a third content: a write that repeats another key's content stores no row
        await a.memory.set("read_while_on", THIRD, memory_type="semantic")
        run = await _begin(a)

        off = {"name": "read_receipts_enabled", "value": False}
        assert (await receipts_switch.post("/v1/admin/settings.set", json=off)).status_code == 200
        await overrides_adopted()
        await _read(a, "memory.get", run, memory_key="read_while_off")

        on = {"name": "read_receipts_enabled", "clear": True}
        assert (await receipts_switch.post("/v1/admin/settings.set", json=on)).status_code == 200
        await overrides_adopted()
        await _read(a, "memory.get", run, memory_key="read_while_on")
        # the later read's receipt has landed, so the earlier one would have by now
        await _landed(ch_client, ns, item_key="read_while_on")

        await a.run.complete(run, memories_used=["never_read", "read_while_off"])
        answer = await a.run.reliance(run)

    states = {item["key"]: item for item in answer["items"]}
    assert [item["key"] for item in answer["items"]] == [
        "never_read",
        "read_while_off",
        "read_while_on",
    ]
    for key in ("never_read", "read_while_off"):
        assert (states[key]["state"], states[key]["revisions"], states[key]["last_served_at"]) == (
            "not_recorded",
            [],
            "",
        )
    assert states["read_while_on"]["state"] == "returned"


async def test_the_sdk_and_the_cli_answer_as_http_and_mcp_by_name_lists_the_same_items_and_states(
    control_plane_url: str, ch_client: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    from loom import Agent, cli

    ns = _ns("alike")
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        await a.memory.set("snapshots", FIRST, memory_type="semantic")
        # its own content: a write that repeats another key's content stores no row
        await a.memory.set("never_read", SECOND, memory_type="semantic")
        run = await _begin(a)
        await _read(a, "memory.get", run, memory_key="snapshots")
        await _landed(ch_client, ns, run_id=run)
        await a.run.complete(run, memories_used=["snapshots", "never_read"])

        body = {"org": ORG, "namespace": ns, "run_id": run}
        over_http = (await a.transport.post_with_meta("/v1/run.reliance", body)).data
        from_sdk = await a.run.reliance(run)

    capsys.readouterr()
    # the CLI runs its own event loop
    argv = ["call", "run.reliance", f"run_id={run}", "--org", ORG, "--namespace", ns]
    assert await asyncio.to_thread(cli.main, [*argv, "--server", control_plane_url]) == 0
    from_cli = json.loads(capsys.readouterr().out)

    token = _mint(ORG, [ns], f"sa:reliance-{uuid.uuid4().hex[:6]}")
    over_mcp = _loom_op(control_plane_url, token, "run.reliance", {"namespace": ns, "run_id": run})
    assert not over_mcp.get("isError"), over_mcp

    assert {item["key"]: item["state"] for item in over_http["items"]} == {
        "snapshots": "reported",
        "never_read": "not_recorded",
    }
    for answer in (from_sdk, from_cli):
        assert {k: answer[k] for k in ("found", "items", "truncated")} == {
            "found": True,
            "items": over_http["items"],
            "truncated": False,
        }
    listed = over_mcp["structuredContent"]
    assert (listed["found"], listed["truncated"]) == (True, False)
    # an MCP answer leaves out an empty field (docs/reference/mcp.md, Results)
    assert listed["items"] == _filled(over_http["items"])


async def test_the_same_run_id_in_another_namespace_lists_that_namespace_only(
    control_plane_url: str, ch_client: Any
) -> None:
    from loom import Agent

    here, there, nowhere = _ns("here"), _ns("there"), _ns("nowhere")
    run = f"rel-shared-{uuid.uuid4().hex[:8]}"
    answers: dict[str, dict[str, Any]] = {}
    for ns, key in ((here, "kept_here"), (there, "kept_there")):
        async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
            await a.memory.set(key, FIRST, memory_type="semantic")
            assert await _begin(a, run) == run
            await _read(a, "memory.get", run, memory_key=key)
            await _landed(ch_client, ns, run_id=run)
    for ns in (here, there, nowhere):
        async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
            answers[ns] = await a.run.reliance(run)

    assert [item["key"] for item in answers[here]["items"]] == ["kept_here"]
    assert [item["key"] for item in answers[there]["items"]] == ["kept_there"]
    # a namespace that holds no such run reads no receipt
    assert _unfound(answers[nowhere])


async def test_a_cut_answer_keeps_the_reported_item_and_the_highest_versions(
    control_plane_url: str, ch_client: Any
) -> None:
    from loom import Agent

    ns = _ns("cut")
    now = datetime.now(UTC).replace(microsecond=0)
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        await a.memory.set("reported_first", FIRST, memory_type="semantic")
        run = await _begin(a)

        def receipt(key: str, version: int, sha256: str, age: timedelta) -> list[Any]:
            return [now - age, ORG, ns, "memory", key, version, sha256, "memory.get", run]

        # 502 items: the reported one is the oldest read, `many` the newest with 34
        # revisions, and 500 between them.
        rows = [receipt("reported_first", 7, "a" * 64, timedelta(hours=2))]
        rows += [
            receipt("many", version, f"{version:064x}", timedelta(seconds=40 - version))
            for version in range(1, 35)
        ]
        rows += [
            receipt(f"item-{i:03d}", 1, f"{1000 + i:064x}", timedelta(minutes=1, seconds=i))
            for i in range(500)
        ]
        ch_client.insert(
            "loom.read_receipts",
            rows,
            column_names=[
                "ts",
                "org",
                "namespace",
                "kind",
                "item_key",
                "version",
                "content_sha256",
                "operation",
                "run_id",
            ],
        )
        await a.run.complete(run, memories_used=["reported_first"])
        answer = await a.run.reliance(run)

    assert answer["truncated"] is True
    items = answer["items"]
    assert len(items) == 500
    assert (items[0]["key"], items[0]["state"]) == ("reported_first", "reported")
    assert items[0]["revisions"] == [_rev(7)]
    assert items[1]["key"] == "many"
    assert items[1]["revisions"] == [_rev(v) for v in range(34, 2, -1)]
    # the item read longest ago among the unreported is the one the cut drops
    assert "item-499" not in {item["key"] for item in items}


async def test_a_run_opened_over_mcp_lists_its_sessions_reads(
    control_plane_url: str, ch_client: Any
) -> None:
    """A run opened with `run.begin` in an MCP session names the session's run. The
    session's reads made while it was open carry that label and no id of the run:
    `run.reliance` lists them beside the read that named the run, so a reported key the
    session read is no longer "not recorded". The session's reads before the open and
    after the close are not listed. The answer names the items the statement of
    docs/architecture/read-receipts.md returns for the namespace: a window changed in one
    of the two leaves a read in one answer only."""
    org, ns, session = unique_org("rel-session"), "ns", uuid.uuid4().hex
    token = _session_token(org, ns, _subject())

    async with httpx.AsyncClient(base_url=control_plane_url, timeout=30) as c:
        memory_id = await _stored_fact(c, token, org, ns)
        await _op(c, token, session, "knowledge.get", namespace=ns, source_uri=URI)
        await asyncio.sleep(PAST_THE_SECOND)
        begun = await _op(c, token, session, "run.begin", namespace=ns, goal="say when it runs")
        run_id = begun["run_id"]
        # Labelled with the session's run: the op's input has no `run_id`.
        await _op(c, token, session, "memory.get_by_id", memory_id=memory_id)
        await _op(
            c,
            token,
            session,
            "memory.set",
            namespace=ns,
            memory_key=NOTE,
            value=FACT,
            run_id=run_id,
        )

        async def named_read() -> bool:
            note = await _op(
                c, token, session, "memory.get", namespace=ns, memory_key=NOTE, run_id=run_id
            )
            return bool(note["found"])

        await eventually(named_read, description="the run's own row reads back")
        await _op(
            c,
            token,
            session,
            "run.complete",
            namespace=ns,
            run_id=run_id,
            status="completed",
            memories_used=[KEY],
        )
        await asyncio.sleep(PAST_THE_SECOND)
        await _op(c, token, session, "knowledge.get", namespace=ns, source_uri=URI)

        # Every receipt of the session first, so the op is not read before the reads it
        # must leave out are stored.
        async def receipts() -> list[tuple[Any, ...]]:
            rows = ch_client.query(
                "SELECT kind, item_key, run_id FROM loom.read_receipts"
                " WHERE org = {org:String} AND session_id = {session:String} ORDER BY ts",
                parameters={"org": org, "session": session},
            ).result_rows
            named = [row for row in rows if row[2] == run_id]
            return list(rows) if named and len(rows) == 3 + len(named) else []

        stored = await eventually(receipts, description="the session's receipts land")
        answer = await _http(c, token, "run.reliance", org=org, namespace=ns, run_id=run_id)

    # The document was read before the open and after the close, under the session's run.
    assert {(kind, key) for kind, key, label in stored if label != run_id} == {
        ("document", URI),
        ("memory", KEY),
    }
    assert (answer["found"], answer["truncated"]) == (True, False)
    assert [(i["kind"], i["key"], i["state"]) for i in answer["items"]] == [
        ("memory", KEY, "reported"),
        ("memory", NOTE, "returned"),
    ]
    assert all(item["revisions"] for item in answer["items"])
    listed = sorted({(ns, item["kind"], item["key"]) for item in answer["items"]})
    assert listed == sorted(set(_read_by_the_pages_statement(ch_client, org, ns, run_id)))


# ------------------------------------------------------------------ other namespaces

_RECEIPT_COLUMNS = [
    "ts",
    "org",
    "namespace",
    "kind",
    "item_key",
    "version",
    "content_sha256",
    "operation",
    "run_id",
    "user_id",
]


def _receipt(
    org: str, ns: str, key: str, run: str, at: datetime, *, version: int = 1, user: str = "-"
) -> list[Any]:
    """A receipt of memory `key` in `ns`, read under `run` at `at`."""
    return [at, org, ns, "memory", key, version, "", "memory.get", run, user]


def _store(ch: Any, rows: list[list[Any]]) -> None:
    ch.insert("loom.read_receipts", rows, column_names=_RECEIPT_COLUMNS)


def _this_second() -> datetime:
    return datetime.now(UTC).replace(microsecond=0)


async def _post(base: str, token: str, op: str, **body: Any) -> httpx.Response:
    headers = {"Authorization": f"Bearer {token}"}
    run = body.pop("_run", "")
    if run:
        headers["X-Loom-Run-Id"] = run
    async with httpx.AsyncClient(base_url=base, timeout=60) as c:
        return await past_rate_limit(lambda: c.post(f"/v1/{op}", json=body, headers=headers))


async def _ok(base: str, token: str, op: str, **body: Any) -> dict[str, Any]:
    r = await _post(base, token, op, **body)
    assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
    return dict(r.json())


class _Member:
    """A member whose token names a home namespace alone, a registered team namespace
    the member holds a `viewer` grant on, and the team's administrator."""

    def __init__(self, base: str, mint: Any, label: str) -> None:
        self.base, tag = base, uuid.uuid4().hex[:6]
        self.org = unique_org(label)
        self.home, self.team = f"alice-home-{tag}", f"team-kb-{tag}"
        self.subject, self.owner_subject = f"alice-{tag}", f"kb-admin-{tag}"
        self.alice = mint(
            org=self.org, namespaces=[self.home], roles=["writer"], subject=self.subject
        )
        self.owner = mint(
            org=self.org,
            namespaces=[self.team],
            roles=["admin", "writer"],
            subject=self.owner_subject,
        )
        self.scope = {"org": self.org, "namespace": self.team}

    async def share(self) -> None:
        """Register the team namespace and grant the member `viewer` on it."""
        await _ok(
            self.base,
            self.owner,
            "namespace.register",
            **self.scope,
            owner_email=self.owner_subject,
        )
        grant = {"subject": self.subject, "role": "viewer"}
        await _ok(self.base, self.owner, "grants.create", **self.scope, **grant)

        async def reads() -> bool:
            r = await _post(self.base, self.alice, "memory.list", **self.scope, agent="*")
            return r.status_code == 200

        await eventually(reads, description="the member's grant binds")

    async def begin(self) -> str:
        home = {"org": self.org, "namespace": self.home}
        begun = await _ok(self.base, self.alice, "run.begin", **home, agent="a", goal="answer")
        return str(begun["run_id"])

    async def reliance(self, run: str, *names: str, token: str = "") -> httpx.Response:
        body: dict[str, Any] = {"org": self.org, "namespace": self.home, "run_id": run}
        if names:
            body["namespaces"] = list(names)
        return await _post(self.base, token or self.alice, "run.reliance", **body)

    async def items(self, run: str, *names: str) -> list[dict[str, Any]]:
        r = await self.reliance(run, *names)
        assert r.status_code == 200, r.text[:300]
        return list(r.json()["items"])


async def test_a_run_lists_what_it_read_from_a_named_team_namespace(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """A member's run is stored in a personal namespace and its pack serves a team's
    pinned fact. The receipt is filed under the team's namespace: the run's report lists
    the fact when the call names that namespace, as `returned` and under its namespace,
    and not when the call names none."""
    m = _Member(control_plane_url, mint_test_token, "rel-team")
    await m.share()
    pin = {"agent": "setup", "memory_key": "rules/lint", "value": "Run make lint before a push."}
    await _ok(m.base, m.owner, "memory.pin", **m.scope, **pin)
    await _ok(m.base, m.alice, "namespace.mark_seen", **m.scope)
    run = await m.begin()
    home = {"org": m.org, "namespace": m.home, "agent": "a", "mode": "startup"}

    async def served() -> bool:
        pack = await _ok(m.base, m.alice, "context.pack", **home, _run=run)
        return "rules/lint" in pack["sections"].get("other_namespaces", "")

    await eventually(served, description="the pack serves the team's pin")
    await _landed(ch_client, m.team, org=m.org, run_id=run)

    alone = await m.reliance(run)
    named = await m.reliance(run, m.team)

    assert alone.status_code == named.status_code == 200, (alone.text, named.text)
    assert m.team not in alone.text
    [item] = [i for i in named.json()["items"] if i["namespace"] == m.team]
    assert (item["kind"], item["key"], item["state"]) == ("memory", "rules/lint", "returned")
    assert item["revisions"] and item["last_served_at"]
    assert all(i["namespace"] == m.home for i in alone.json()["items"])
    # The SDK names the namespaces too.
    from loom import Agent

    async with Agent(
        org=m.org, namespace=m.home, agent="a", base_url=control_plane_url, api_key=m.alice
    ) as a:
        assert (await a.run.reliance(run, namespaces=[m.team]))["items"] == named.json()["items"]


async def test_a_named_namespace_the_caller_cannot_read_refuses_the_call(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """The refusal is the one a document search gives for the same name, for a run that
    exists and for one that does not, and a name is never skipped: a readable name
    beside it lists nothing."""
    m = _Member(control_plane_url, mint_test_token, "rel-refused")
    await m.share()
    secret = f"secret-{uuid.uuid4().hex[:6]}"
    run = await m.begin()
    _store(ch_client, [_receipt(m.org, m.team, "handbook", run, _this_second())])

    async def listed() -> bool:
        return bool(await m.items(run, m.team))

    await eventually(listed, description="the readable namespace's item is listed")
    search = {"org": m.org, "namespace": m.home, "query": "handbook", "namespaces": [secret]}
    searched = await _post(m.base, m.alice, "knowledge.search", **search)
    assert searched.status_code == 403, searched.text[:300]

    for named in ((secret,), (m.team, secret)):
        for run_id in (run, "no-such-run"):
            refused = await m.reliance(run_id, *named)
            assert refused.status_code == 403, (named, run_id, refused.text[:300])
            assert refused.json()["detail"] == searched.json()["detail"]
            assert "handbook" not in refused.text


async def test_without_namespaces_the_answer_is_the_runs_namespace(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    m = _Member(control_plane_url, mint_test_token, "rel-alone")
    await m.share()
    # The namespace kept receipts before the run began: only then is its answer complete.
    _store(
        ch_client, [_receipt(m.org, m.home, "earlier", "", _this_second() - timedelta(minutes=1))]
    )
    run = await m.begin()
    at = _this_second()
    _store(
        ch_client,
        [_receipt(m.org, m.home, "own", run, at), _receipt(m.org, m.team, "theirs", run, at)],
    )

    async def both() -> bool:
        return len(await m.items(run, m.team)) == 2

    await eventually(both, description="both receipts are listed")
    alone = (await m.reliance(run)).json()
    own_named = (await m.reliance(run, m.home)).json()

    # The coverage names the instant of each call; the rest is one answer.
    assert alone.pop("coverage")["complete"] and own_named.pop("coverage")["complete"]
    assert alone == own_named
    assert [(i["namespace"], i["key"], i["state"]) for i in alone["items"]] == [
        (m.home, "own", "returned")
    ]
    assert (alone["found"], alone["truncated"]) == (True, False)


async def test_the_run_row_must_be_in_the_addressed_namespace(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """A run stored in a named namespace is not the addressed namespace's run: naming
    where it lives does not find it."""
    m = _Member(control_plane_url, mint_test_token, "rel-row")
    await m.share()
    begun = await _ok(m.base, m.owner, "run.begin", **m.scope, agent="a", goal="a team run")
    run = str(begun["run_id"])
    _store(ch_client, [_receipt(m.org, m.team, "theirs", run, _this_second())])

    async def listed_in_its_own() -> bool:
        r = await _post(m.base, m.owner, "run.reliance", **m.scope, run_id=run)
        return bool(r.json()["items"])

    await eventually(listed_in_its_own, description="the team's run lists its read")
    answer = await m.reliance(run, m.team)

    assert answer.status_code == 200, answer.text[:300]
    assert _unfound(answer.json())


async def test_another_namespaces_item_with_a_reported_key_takes_no_reported_place_at_the_bound(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """606 items: the run's own six reported ones, read longest ago, and the same six
    keys in each of a hundred named namespaces, read last. The cut keeps every reported
    item of the run, then the items served most recently. A sort that gave the other
    namespaces' items of those keys a reported place would fill the bound with them and
    cut the run's own, which would then read as not recorded."""
    org, tag = unique_org("rel-bound"), uuid.uuid4().hex[:6]
    home, teams = f"home-{tag}", [f"team-{n:03d}-{tag}" for n in range(100)]
    token = mint_test_token(org=org, namespaces=[home, *teams], roles=["writer"])
    mine = {"org": org, "namespace": home}
    reported = [f"reported-{i}" for i in range(6)]
    for i, key in enumerate(reported):
        # Its own content: a write that repeats another key's content stores no row.
        fact = {"agent": "a", "memory_key": key, "value": f"{FIRST}, copy {i}"}
        await _ok(control_plane_url, token, "memory.set", **mine, **fact)
    begun = await _ok(control_plane_url, token, "run.begin", **mine, agent="a", goal="answer")
    run = str(begun["run_id"])
    now = _this_second()
    rows = [_receipt(org, home, key, run, now - timedelta(hours=2), version=7) for key in reported]
    rows += [_receipt(org, team, key, run, now, version=9) for team in teams for key in reported]
    _store(ch_client, rows)

    async def closed() -> bool:
        # A report keeps the keys that resolve to a live row: all six, once each reads back.
        body = {"run_id": run, "status": "completed", "memories_used": reported}
        return (await _ok(control_plane_url, token, "run.complete", **mine, **body))[
            "used_applied"
        ] == len(reported)

    await eventually(closed, description="the report names the six keys")
    body = {"run_id": run, "namespaces": teams}
    answer = await _ok(control_plane_url, token, "run.reliance", **mine, **body)

    items = answer["items"]
    assert answer["truncated"] is True and len(items) == 500
    own, theirs = items[:6], items[6:]
    assert [(i["namespace"], i["key"], i["state"]) for i in own] == [
        (home, key, "reported") for key in reported
    ]
    assert all(i["revisions"] == [_rev(7)] for i in own)
    # The bound counts every namespace's items together: 494 of the other 600.
    assert {i["state"] for i in theirs} == {"returned"}
    assert {i["namespace"] for i in theirs} <= set(teams) and len(theirs) == 494
    assert all(i["revisions"] == [_rev(9)] for i in theirs)


async def test_receipts_of_a_named_namespace_outside_the_runs_window_are_not_listed(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """A label is a client's value, so in a namespace that does not hold the run's row it
    takes only what was read while the run was open. In the run's own namespace the
    label has no time bound."""
    m = _Member(control_plane_url, mint_test_token, "rel-window")
    await m.share()
    run = await m.begin()
    now = _this_second()
    before, after = now - timedelta(hours=1), now + timedelta(hours=1)
    _store(
        ch_client,
        [
            _receipt(m.org, m.team, "before_the_begin", run, before),
            _receipt(m.org, m.team, "while_open", run, now),
            _receipt(m.org, m.team, "after_the_close", run, after),
            _receipt(m.org, m.home, "own_before_the_begin", run, before),
            _receipt(m.org, m.home, "own_after_the_close", run, after),
        ],
    )
    home = {"org": m.org, "namespace": m.home}
    await _ok(m.base, m.alice, "run.complete", **home, run_id=run, status="completed")

    listed = {(i["namespace"], i["key"]) for i in await m.items(run, m.team)}

    assert listed == {
        (m.team, "while_open"),
        (m.home, "own_before_the_begin"),
        (m.home, "own_after_the_close"),
    }


async def test_the_session_runs_receipts_in_a_named_namespace_are_listed(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """A run opened in an MCP session names the session's run. The session's reads of a
    named namespace made while the run was open are the run's; its reads there before
    the run opened, and another session's, are not."""
    from server.tasks.domain.session_runs import session_run_id

    org, tag, session = unique_org("rel-named-session"), uuid.uuid4().hex[:6], uuid.uuid4().hex
    home, team, subject = f"home-{tag}", f"team-{tag}", f"sa:reader-{tag}"
    token = mint_test_token(org=org, namespaces=[home, team], roles=["writer"], subject=subject)
    label = session_run_id(org, subject, session)

    async with httpx.AsyncClient(base_url=control_plane_url, timeout=30) as c:
        begun = await _op(c, token, session, "run.begin", namespace=home, goal="answer")
        run = begun["run_id"]
        now = _this_second()
        _store(
            ch_client,
            [
                _receipt(org, team, "by_the_session", label, now),
                _receipt(org, team, "by_the_session_before", label, now - timedelta(hours=1)),
                _receipt(org, team, "by_another_session", "mcp-" + "0" * 40, now),
                _receipt(org, team, "by_the_run", run, now),
            ],
        )

        async def listed() -> list[dict[str, Any]]:
            body = {"org": org, "namespace": home, "run_id": run, "namespaces": [team]}
            answer = await _http(c, token, "run.reliance", **body)
            return list(answer["items"])

        items = await eventually(listed, description="the session's reads are listed")
        alone = await _http(c, token, "run.reliance", org=org, namespace=home, run_id=run)

    assert {(i["namespace"], i["key"], i["state"]) for i in items} == {
        (team, "by_the_session", "returned"),
        (team, "by_the_run", "returned"),
    }
    assert alone["items"] == []


@pytest.mark.slow
async def test_an_erased_readers_receipts_in_a_named_namespace_leave_the_answer(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """The answer is read from the receipts at call time: once a user is erased, the
    reads that user made in a named namespace are no longer listed."""
    from loom import Agent

    org, tag = unique_org("rel-erased"), uuid.uuid4().hex[:6]
    home, team = f"home-{tag}", f"team-{tag}"
    erased, kept = f"alice-{tag}", f"bob-{tag}"
    token = mint_test_token(org=org, namespaces=["*"], roles=["org_admin", "admin", "writer"])
    async with Agent(
        org=org,
        namespace=home,
        agent="platform-admin",
        base_url=control_plane_url,
        api_key=token,
    ) as admin:
        run = await _begin(admin)
        now = _this_second()
        _store(
            ch_client,
            [
                _receipt(org, team, "read_by_the_erased", run, now, user=erased),
                _receipt(org, team, "read_by_both", run, now, user=erased),
                _receipt(org, team, "read_by_both", run, now, version=2, user=kept),
            ],
        )

        async def keys() -> list[str]:
            answer = await admin.run.reliance(run, namespaces=[team])
            return sorted(item["key"] for item in answer["items"])

        async def both() -> bool:
            return await keys() == ["read_by_both", "read_by_the_erased"]

        await eventually(both, description="both users' reads are listed")
        result = await admin.erasure.request_user_id(erased, requester="ops@example.com")
        assert result["status"] == "completed", result
        answer = await admin.run.reliance(run, namespaces=[team])

    assert [(i["namespace"], i["key"]) for i in answer["items"]] == [(team, "read_by_both")]
    # The kept user's read alone: the erased user's version of the item is gone too.
    assert answer["items"][0]["revisions"] == [_rev(2)]


async def test_a_grant_lowered_after_the_token_was_minted_refuses_the_named_namespace(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """The check is made on every call against the live grants: the token that listed the
    team's items is refused once its grant is revoked, and lists nothing of the team."""
    m = _Member(control_plane_url, mint_test_token, "rel-revoked")
    await m.share()
    run = await m.begin()
    _store(ch_client, [_receipt(m.org, m.team, "handbook", run, _this_second())])

    async def listed() -> bool:
        return [i["key"] for i in await m.items(run, m.team)] == ["handbook"]

    await eventually(listed, description="the team's item is listed under the grant")
    revoked = await _ok(m.base, m.owner, "grants.revoke", **m.scope, subject=m.subject)
    assert revoked["revoked"]

    async def refused() -> httpx.Response | None:
        r = await m.reliance(run, m.team)
        return r if r.status_code != 200 else None

    answer = await eventually(refused, description="the revoked grant refuses the call")

    assert (answer.status_code, answer.json()["detail"]["code"]) == (403, "AUTH_INSUFFICIENT")
    assert "handbook" not in answer.text
    # The run's own namespace still answers.
    assert (await m.reliance(run)).json()["found"] is True


# ------------------------------------------------------------------ the read's cost

_NAMED, _UNNAMED = 100, 100
_ROWS_READ_MAX = 165_000  # three times the run's 50,000 rows, plus 10%


@pytest.fixture
async def ch() -> Any:
    from server.core.ch import CHClient

    c = CHClient()
    await c.connect()
    yield c
    await c.disconnect()


async def _seed_half_a_million(ch: Any, org: str, run: str, at: datetime) -> None:
    """500,000 receipts of one organization. 100 namespaces `kb-000`..`kb-099` hold 1,000
    each: 500 of `run` over five items, 500 of other labels. 100 namespaces
    `zz-000`..`zz-099` hold 4,000 each, half of them under `run`."""
    params = {"org": org, "run": run, "at": at}
    await ch.execute(
        f"""
        INSERT INTO loom.read_receipts
            (ts, org, namespace, kind, item_key, version, operation, run_id)
        SELECT {{at:DateTime}}, {{org:String}},
               concat('kb-', leftPad(toString(intDiv(number, 1000)), 3, '0')), 'memory',
               if(number % 1000 < 500, concat('item-', toString(number % 5)),
                  concat('other-', toString(number % 50))),
               1, 'memory.get',
               if(number % 1000 < 500, {{run:String}}, concat('other-run-', toString(number % 7)))
        FROM numbers({_NAMED * 1000})
        """,
        params,
    )
    await ch.execute(
        f"""
        INSERT INTO loom.read_receipts
            (ts, org, namespace, kind, item_key, version, operation, run_id)
        SELECT {{at:DateTime}}, {{org:String}},
               concat('zz-', leftPad(toString(intDiv(number, 4000)), 3, '0')), 'memory',
               concat('item-', toString(number % 20)), 1, 'memory.get',
               if(number % 2 = 0, {{run:String}}, concat('other-run-', toString(number % 7)))
        FROM numbers({_UNNAMED * 4000})
        """,
        params,
    )


async def _logged(ch: Any, tag: str) -> list[dict[str, Any]]:
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    return list(
        await ch.query_all(
            """
            SELECT query, read_rows
            FROM system.query_log
            WHERE type = 'QueryFinish' AND has(tables, 'loom.read_receipts')
              AND (log_comment = {tag:String} OR startsWith(log_comment, {tag_sp:String}))
            ORDER BY event_time_microseconds
            """,
            params={"tag": tag, "tag_sp": f"{tag} "},  # a statement digest may follow the tag
        )
    )


@pytest.mark.usefixtures("ch_target_required")
async def test_reliance_over_a_hundred_namespaces_reads_only_the_runs_receipts(ch: Any) -> None:
    """One statement, whatever was named, over one range of the key for each named
    namespace. A statement that reads by label across the organization reads the 400,000
    rows of the namespaces that were not named; one statement for each namespace is a
    hundred."""
    from server.core.ch import set_query_tag
    from server.tasks.store import runs as runs_store

    org, run = unique_org("rel-hundred"), f"run-{uuid.uuid4().hex[:8]}"
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    await _seed_half_a_million(ch, org, run, now - timedelta(minutes=30))
    named = [f"kb-{n:03d}" for n in range(_NAMED)]
    tag = f"it.reliance_cost.{uuid.uuid4().hex[:8]}"

    set_query_tag(tag)
    try:
        label = runs_store.run_label(run, (now - timedelta(hours=1), now))
        served, cut = await runs_store.receipted_items(ch, org, "aa-home", label, [], others=named)
    finally:
        set_query_tag("")

    assert cut is False and len(served) == _NAMED * 5
    assert {item.namespace for item in served} == set(named)
    assert {item.key for item in served} == {f"item-{n}" for n in range(5)}
    statements = await _logged(ch, tag)
    assert len(statements) == 1, [s["query"][:80] for s in statements]
    assert int(statements[0]["read_rows"]) <= _ROWS_READ_MAX, statements[0]["read_rows"]


@pytest.mark.usefixtures("ch_target_required")
async def test_reliance_over_the_ceiling_says_what_narrows_it(
    ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read over a caller-shaped ceiling is refused, never cut, and its message says
    what makes it smaller when other namespaces were named."""
    from server.core.errors import ValidationError
    from server.settings import settings
    from server.tasks.store import runs as runs_store

    org, run = unique_org("rel-ceiling"), f"run-{uuid.uuid4().hex[:8]}"
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    await ch.execute(
        """
        INSERT INTO loom.read_receipts
            (ts, org, namespace, kind, item_key, version, operation, run_id)
        SELECT {at:DateTime}, {org:String}, concat('kb-', toString(number % 2)), 'memory',
               concat('item-', toString(number)), 1, 'memory.get', {run:String}
        FROM numbers(40000)
        """,
        {"org": org, "run": run, "at": now - timedelta(minutes=30)},
    )
    window = (now - timedelta(hours=1), now)
    monkeypatch.setattr(settings, "ch_caller_shaped_max_rows_to_read", 1000)

    with pytest.raises(ValidationError) as refused:
        await runs_store.receipted_items(
            ch, org, "aa-home", runs_store.run_label(run, window), [], others=["kb-0", "kb-1"]
        )

    assert refused.value.status_code == 422
    assert "fewer namespaces" in str(refused.value)


# ------------------------------------------------------------ the version a report names

# Each test below that races its calls has an organization of its own.
ASKED = "how many daily snapshots does the orders cluster keep?"
# A version no read was served at: a report that names it is the client's claim alone.
CLAIMED = 1_765_432_100_123_456_789


async def _run_row(agent: Any, run: str) -> dict[str, Any]:
    return dict((await agent.run.get(run))["run"])


async def _served_version(agent: Any, run: str, key: str) -> int:
    """The version a `memory.get` under `run` was served `key` at."""
    return int((await _read(agent, "memory.get", run, memory_key=key))["version"])


async def test_the_run_helper_reaches_reported_and_served_for_a_row_written_again_after_it_was_indexed(
    control_plane_url: str,
) -> None:
    """A lock writes the row again and leaves its search document, so the version the
    row has now is past the one an ask's hit holds. The run scope reports the version
    the answer names, which is the one the answer's receipt records, and no other."""
    from loom import Agent

    from tests.integration.test_read_receipts import LOCK

    ns = _ns("helper")
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        await a.memory.set("snapshots", FIRST, memory_type="semantic")
        indexed = int((await a.memory.get("snapshots"))["version"])
        await _read(a, "memory.lock", memory_key="snapshots", **LOCK)

        async def locked() -> int:
            now = int((await a.memory.get("snapshots"))["version"])
            return now if now > indexed else 0

        stored = await eventually(locked, description="the lock writes a newer row")
        async with a.run_scope(goal="answer a retention question") as scope:

            async def cited() -> dict[str, Any] | None:
                out = await a.memory.ask(ASKED)
                return out if "snapshots" in out["memory_keys"] else None

            answer = await eventually(cited, description="the ask cites the fact")
        assert scope.completed is not None, "the scope's close was refused"
        [item] = await _listed(a, scope.run_id, revisions=1)
        row = await _run_row(a, scope.run_id)

    named = answer["memory_key_versions"][answer["memory_keys"].index("snapshots")]
    assert int(named) < stored  # the row was written again since the answer's version
    assert (item["key"], item["state"]) == ("snapshots", "reported_and_served")
    assert item["reported_version"] == named
    assert named in [v for revision in item["revisions"] for v in revision["versions"]]
    assert (row["memories_used"], row["used_versions"]) == (["snapshots"], [named])


async def test_a_rounded_version_reads_reported(control_plane_url: str) -> None:
    """A client that parses JSON numbers as doubles holds a memory version rounded to a
    multiple of 256: a report of that number names a version the run was never served."""
    from loom import Agent

    ns = _ns("rounded")
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        run = await _begin(a)
        version = rounded = reads = 0
        # One version in 256 is a double's exact value: write until this one is not.
        while rounded == version and reads < 8:
            await a.memory.set("snapshots", f"{FIRST}, copy {reads}", memory_type="semantic")
            version = await _served_version(a, run, "snapshots")
            rounded, reads = int(float(version)), reads + 1
        assert rounded != version

        await a.run.complete(run, memories_used=["snapshots"], used_versions=[rounded])
        [item] = await _listed(a, run, revisions=reads)
        served = [v for revision in item["revisions"] for v in revision["versions"]]
        assert (item["state"], item["reported_version"]) == ("reported", str(rounded))
        assert str(version) in served and str(rounded) not in served

        # A close sent again keeps the version the first close reported for the key. The
        # run opened again and closed with the exact digits: keys and versions are replaced
        # together, and the report now names a revision the run was served.
        exact_close = {"memories_used": ["snapshots"], "used_versions": [str(version)]}
        assert (await a.run.complete(run, **exact_close))["already_closed"] is True
        assert await _begin(a, run) == run
        await a.run.complete(run, **exact_close)
        [exact] = (await a.run.reliance(run))["items"]
    assert (exact["state"], exact["reported_version"]) == ("reported_and_served", str(version))


async def test_a_begin_sent_again_clears_the_versions(control_plane_url: str) -> None:
    from loom import Agent

    ns = _ns("again")
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        await a.memory.set("snapshots", FIRST, memory_type="semantic")
        run = await _begin(a)
        await a.run.complete(run, memories_used=["snapshots"], used_versions=[CLAIMED])
        closed = await _run_row(a, run)
        assert (closed["memories_used"], closed["used_versions"]) == (["snapshots"], [str(CLAIMED)])

        assert await _begin(a, run) == run
        again = await _run_row(a, run)
        answer = await a.run.reliance(run)

    assert (again["status"], again["memories_used"], again["used_versions"]) == ("active", [], [])
    assert answer["found"] is True and answer["items"] == []


async def test_a_grade_keeps_the_versions(control_plane_url: str) -> None:
    from loom import Agent

    ns = _ns("graded")
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        await a.memory.set("snapshots", FIRST, memory_type="semantic")
        await a.memory.set("billing", THIRD, memory_type="semantic")
        run = await _begin(a)
        version = await _served_version(a, run, "snapshots")
        await a.run.complete(
            run, memories_used=["snapshots", "billing"], used_versions=[version, 0]
        )

        graded = await a.run.grade("pass", run_id=run, source="ci")
        assert graded["graded"] == 1, graded
        row = await _run_row(a, run)
        items = {item["key"]: item for item in await _listed(a, run, revisions=1)}

    assert (row["grade"], row["memories_used"]) == ("pass", ["snapshots", "billing"])
    assert row["used_versions"] == [str(version), "0"]
    assert (items["snapshots"]["state"], items["snapshots"]["reported_version"]) == (
        "reported_and_served",
        str(version),
    )
    # Reported with no version and never read under the run.
    assert (items["billing"]["state"], items["billing"]["reported_version"]) == ("not_recorded", "")


async def test_complete_sent_again_with_the_same_body_stores_the_same_keys_and_versions(
    control_plane_url: str,
) -> None:
    from loom import Agent

    ns = _ns("resent")
    body = {"memories_used": ["snapshots", "gone", "billing"], "used_versions": [CLAIMED, 7, 0]}
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        await a.memory.set("snapshots", FIRST, memory_type="semantic")
        await a.memory.set("billing", THIRD, memory_type="semantic")
        run = await _begin(a)
        rows = []
        for credited, already in ((2, False), (0, True)):
            closed = await a.run.complete(run, **body)
            assert (closed["used_applied"], closed["already_closed"]) == (credited, already)
            rows.append(await _run_row(a, run))

    # `gone` names no live memory: it leaves with its version, and the close sent again
    # leaves the row as the first one wrote it.
    assert rows[0] == rows[1]
    assert (rows[0]["memories_used"], rows[0]["used_versions"]) == (
        ["snapshots", "billing"],
        [str(CLAIMED), "0"],
    )


async def test_versions_of_another_length_than_the_keys_are_refused_and_nothing_is_stored(
    control_plane_url: str,
) -> None:
    from loom import Agent, LoomError

    ns = _ns("length")
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        await a.memory.set("snapshots", FIRST, memory_type="semantic")
        run = await _begin(a)
        with pytest.raises(LoomError) as refused:
            await a.run.complete(run, memories_used=["snapshots"], used_versions=[CLAIMED, 1])
        row = await _run_row(a, run)

    assert (refused.value.status, refused.value.code) == (422, "VALIDATION_FAILED")
    assert "used_versions has 2 entries for 1 memories_used" in str(refused.value)
    assert (row["status"], row["memories_used"], row["used_versions"]) == ("active", [], [])


async def test_ask_answers_the_versions_its_receipts_recorded(
    control_plane_url: str, ch_client: Any
) -> None:
    from loom import Agent

    from tests.integration.test_read_receipts import _receipts, _request_id

    ns = _ns("asked")
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        await a.memory.set("snapshots", FIRST, memory_type="semantic")
        await a.memory.set("billing", THIRD, memory_type="semantic")

        async def cited() -> tuple[str, dict[str, Any]] | None:
            rid = _request_id("ask")
            out = await _read(a, "memory.ask", request_id=rid, query=ASKED)
            return (rid, out) if out["memory_keys"] else None

        rid, answer = await eventually(cited, description="the ask cites a memory")

    keys, versions = answer["memory_keys"], answer["memory_key_versions"]
    assert len(versions) == len(keys) and all(int(v) > 0 for v in versions), answer

    async def recorded() -> dict[str, str] | None:
        rows = _receipts(ch_client, ns, request_id=rid, kind="memory")
        held = {str(r["item_key"]): str(r["version"]) for r in rows}
        return held if set(keys) <= set(held) else None

    held = await eventually(recorded, description="the ask's receipts land")
    assert versions == [held[key] for key in keys]


async def test_a_row_written_again_without_the_column_reads_reported(
    control_plane_url: str, ch_client: Any
) -> None:
    """A build that does not know the column writes the run's row whole from the columns
    it knows, as its grade or its close does: the row then holds the keys and no
    versions, and the report reads as one that named none."""
    from loom import Agent

    from server.tasks.store import runs as runs_store

    ns = _ns("rewritten")
    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        await a.memory.set("snapshots", FIRST, memory_type="semantic")
        run = await _begin(a)
        version = await _served_version(a, run, "snapshots")
        await a.run.complete(run, memories_used=["snapshots"], used_versions=[version])
        [before] = await _listed(a, run, revisions=1)
        assert (before["state"], before["reported_version"]) == (
            "reported_and_served",
            str(version),
        )

        known = ", ".join(c for c in runs_store.RUN_COLUMNS if c != "used_versions")
        ch_client.command(
            f"INSERT INTO loom.agent_runs ({known}, version) SELECT {known}, version + 1"
            " FROM loom.agent_runs FINAL"
            " WHERE org = {org:String} AND namespace = {ns:String} AND run_id = {run:String}",
            parameters={"org": ORG, "ns": ns, "run": run},
        )
        row = await _run_row(a, run)
        [after] = (await a.run.reliance(run))["items"]

    assert (row["status"], row["memories_used"], row["used_versions"]) == (
        "completed",
        ["snapshots"],
        [],
    )
    assert (after["key"], after["state"], after["reported_version"]) == (
        "snapshots",
        "reported",
        "",
    )
    assert after["revisions"] == before["revisions"]


async def test_two_completes_of_one_run_store_one_calls_keys_and_versions(
    control_plane_url: str,
) -> None:
    """Two closes of one run that land together each write the row whole: it holds one
    call's keys with that call's versions, never one's keys beside the other's versions."""
    from loom import Agent

    org, ns = unique_org("used-versions-two"), _ns("two")
    one = {"memories_used": ["snapshots", "billing"], "used_versions": [11, 12]}
    other = {"memories_used": ["billing", "pager"], "used_versions": [21, 22]}
    stored = []
    async with Agent(org=org, namespace=ns, agent="w", base_url=control_plane_url) as a:
        await a.memory.set("snapshots", FIRST, memory_type="semantic")
        await a.memory.set("billing", THIRD, memory_type="semantic")
        await a.memory.set("pager", "the on-call pager follows rotation 7", memory_type="semantic")
        for _ in range(4):
            run = await _begin(a)
            await asyncio.gather(a.run.complete(run, **one), a.run.complete(run, **other))
            row = await _run_row(a, run)
            stored.append((row["memories_used"], row["used_versions"]))

    whole = [
        (body["memories_used"], [str(v) for v in body["used_versions"]]) for body in (one, other)
    ]
    assert all(pair in whole for pair in stored), stored


_STRESS_KEYS = 500
_STRESS_RUNS = 50
# Runs closed and graded at once: inside a writer's burst on one namespace.
_STRESS_AT_ONCE = 8


def _stress_version(key: str) -> int:
    """The version the stress test reports for `key`: a function of the key alone, so a
    stored pair shows by itself whether it is the pair that was sent."""
    return 1_700_000_000_000_000_000 + int(key.rpartition("-")[2])


@pytest.mark.slow
async def test_complete_and_grade_racing_keep_each_key_with_its_own_version(
    control_plane_url: str,
) -> None:
    """Fifty runs, each closed with five hundred keys while it is graded, then closed
    again with five. Whichever write of the row is newest, the close or the grade's copy
    of it, every stored key has the version sent for it and the two lists have one
    length; the close sent again changes neither."""
    import random

    org, ns = unique_org("used-versions-stress"), _ns("stress")
    keys = [f"fact-{n}" for n in range(_STRESS_KEYS)]
    scope = {"org": org, "namespace": ns}
    shuffled = random.Random(1232)

    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as c:

        async def call(op: str, **body: Any) -> dict[str, Any]:
            r = await past_rate_limit(lambda: c.post(f"/v1/{op}", json={**scope, **body}))
            assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
            return dict(r.json())

        entries = [
            # Texts that share no words: no write is judged a copy of another.
            {"memory_key": key, "memory_type": "semantic", "value": f"{uuid.uuid4().hex} is {key}"}
            for key in keys
        ]
        await call("memory.bulk_set", agent="w", entries=entries)

        async def close(run: str, used: list[str]) -> dict[str, Any]:
            return await call(
                "run.complete",
                run_id=run,
                status="completed",
                outcome="none",
                memories_used=used,
                used_versions=[str(_stress_version(k)) for k in used],
            )

        async def one_run() -> tuple[list[str], list[str]]:
            run = str((await call("run.begin", agent="w", goal="stress"))["run_id"])
            closed, _ = await asyncio.gather(
                close(run, shuffled.sample(keys, _STRESS_KEYS)),
                call("run.grade", run_id=run, grade="pass", source="stress"),
            )
            assert closed["used_applied"] == _STRESS_KEYS, closed["used_applied"]
            again = await close(run, shuffled.sample(keys, 5))
            assert (again["already_closed"], again["used_applied"]) == (True, 0), again
            row = (await call("run.get", run_id=run))["run"]
            return list(row["memories_used"]), list(row["used_versions"])

        gate = asyncio.Semaphore(_STRESS_AT_ONCE)

        async def bounded() -> tuple[list[str], list[str]]:
            async with gate:
                return await one_run()

        rows = await asyncio.gather(*(bounded() for _ in range(_STRESS_RUNS)))

    for used, versions in rows:
        assert len(versions) == len(used) == _STRESS_KEYS, (len(used), len(versions))
        wrong = [
            (k, v) for k, v in zip(used, versions, strict=True) if int(v) != _stress_version(k)
        ]
        assert not wrong, wrong[:5]
