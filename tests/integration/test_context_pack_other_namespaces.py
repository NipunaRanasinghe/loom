"""context.pack and the namespaces a member took up, against a live server: a granted
namespace reaches a member's pack once the member has acknowledged the grant, as its
guide and pins in `other_namespaces` and, when the pack asks, as the accepted rows that
match the query in `taken_up_memories`."""

from __future__ import annotations

import statistics
import time
import uuid
from typing import Any

import httpx
import pytest

from tests.integration._eventually import acl_change_adopted, overrides_adopted_sync, wait_until
from tests.integration._resources import unique_org
from tests.integration._taken_up import ASKED, DEPLOY, Shared, load_namespaces, shared_namespace


def _ok(base: str, token: str, op: str, payload: dict[str, Any]) -> dict[str, Any]:
    r = httpx.post(
        f"{base}/v1/{op}",
        json=payload,
        headers={"Authorization": f"Bearer {token}"},
        timeout=60.0,
    )
    assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
    out: dict[str, Any] = r.json()
    return out


def test_acknowledging_a_grant_puts_the_namespace_in_the_next_pack(
    control_plane_url: str, mint_test_token
) -> None:
    """Fails when the pack after `namespace.mark_seen` lacks the section, or the pack
    before it has it."""
    org = unique_org("pack-others")
    tag = uuid.uuid4().hex[:8]
    home, team = f"home-{tag}", f"team-{tag}"
    owner = mint_test_token(
        org=org, namespaces=[team], roles=["admin", "writer"], subject=f"owner-{tag}"
    )
    member = mint_test_token(org=org, namespaces=[home], roles=["writer"], subject=f"member-{tag}")
    scope = {"org": org, "namespace": team}
    _ok(control_plane_url, owner, "namespace.register", {**scope, "owner_email": f"owner-{tag}"})
    guide = {"content": "Keys are area/topic.", "summary": "Team rules", "expected_revision": 0}
    _ok(control_plane_url, owner, "namespace.guide_set", {**scope, **guide})
    pin = {"agent": "setup", "memory_key": "rules/lint", "value": "Run make lint before a push."}
    _ok(control_plane_url, owner, "memory.pin", {**scope, **pin})
    grant = {"subject": f"member-{tag}", "role": "viewer"}
    _ok(control_plane_url, owner, "grants.create", {**scope, **grant})
    acl_change_adopted()

    def pack() -> dict[str, Any]:
        body = {"org": org, "namespace": home, "agent": "a", "mode": "startup"}
        return _ok(control_plane_url, member, "context.pack", body)

    def reads_the_pin() -> bool:
        listing = _ok(control_plane_url, member, "memory.list", {**scope, "agent": "*"})
        return any(e["memory_key"] == "rules/lint" for e in listing["entries"])

    # The grant lets the member read the namespace; it does not put it in a pack.
    wait_until(reads_the_pin, description="the member to read the granted namespace")
    before = pack()
    assert "other_namespaces" not in before["sections"]
    assert "other_namespaces" not in before["section_meta"]
    assert team not in before["rendered"]

    _ok(control_plane_url, member, "namespace.mark_seen", scope)

    def served() -> dict[str, Any] | None:
        out = pack()
        return out if "other_namespaces" in out["sections"] else None

    after = wait_until(served, description="the acknowledged namespace in the pack")
    section = after["sections"]["other_namespaces"]
    assert section.startswith(f"- [guide:{team}/1 by=")
    assert "Team rules" in section and "Keys are area/topic." in section
    assert f"- [memory:{team}/rules/lint by=" in section
    assert "Run make lint before a push." in section
    meta = after["section_meta"]["other_namespaces"]
    assert meta["namespaces"] == [team]
    tagged = f"<other_namespaces>\n{section}\n</other_namespaces>"
    assert tagged in after["rendered"]
    assert meta["added_chars"] == len(tagged) + 2
    assert after["stable_sections"][0] == "other_namespaces"


def test_the_event_row_holds_the_estimate_and_the_team_section_is_within_its_bound(
    control_plane_url: str, mint_test_token: Any, ch_client: Any
) -> None:
    """Fails when the event row of a pack does not hold the answer's `tokens_estimate` as
    `out_pack_tokens`, when `out_pack_sections` differs from the answer's blocks, or when
    the size it records for a taken-up namespace's guide and five pins is absent or over
    what the section may add: 400 tokens of pins and the 500 its guides share."""
    s = shared_namespace(control_plane_url, mint_test_token)
    team = {"namespace": s.team}
    guide = {"content": "Keys are area/topic. " * 20, "summary": "Team rules"}
    s.ok(s.owner, "namespace.guide_set", {**team, **guide, "expected_revision": 0})
    # Five unlike rules, each long enough that the five pass the section's 400 tokens.
    rules = {
        "lint": "Run make lint and the focused tests before a change is sent for review.",
        "deploys": "Production deploys go out on Tuesday after the release review ends.",
        "naming": "Memory keys are written as area/topic in lower case with dashes.",
        "oncall": "The on-call engineer acknowledges a page within fifteen minutes.",
        "owners": "Every change waits for one approval from an owner of the code.",
    }
    for key, rule in rules.items():
        pin = {"agent": "setup", "memory_key": f"rules/{key}", "value": f"{rule} " * 6}
        s.ok(s.owner, "memory.pin", {**team, **pin})
    s.take_up()

    def served() -> httpx.Response | None:
        r = s.post(s.member, "context.pack", {"namespace": s.home, "agent": "a", "mode": "startup"})
        assert r.status_code == 200, r.text
        return r if "other_namespaces" in r.json()["sections"] else None

    answer = wait_until(served, description="the taken-up namespace in the pack")
    out = answer.json()

    def recorded() -> dict[str, str] | None:
        rows = ch_client.query(
            "SELECT args FROM loom.agent_events WHERE org = {org:String}"
            " AND namespace = {ns:String} AND operation = 'context.pack'"
            " AND request_id = {rid:String}",
            parameters={"org": s.org, "ns": s.home, "rid": answer.headers["X-Request-Id"]},
        ).result_rows
        return dict(rows[0][0]) if rows else None

    args = wait_until(recorded, description="the pack's event row")
    assert args["out_pack_tokens"] == str(out["tokens_estimate"])
    sections = dict(pair.split("=") for pair in args["out_pack_sections"].split(","))
    assert sections == {b["section"]: str(b["tokens_estimate"]) for b in out["blocks"]}
    assert 0 < int(sections["other_namespaces"]) <= 400 + 500
    # The row holds sizes and section names, never what a section printed.
    assert not any("Tuesday" in value for value in args.values())


# --- `namespace_scope: taken_up`: the `taken_up_memories` section -----------------------


@pytest.fixture
def shared(control_plane_url: str, mint_test_token: Any) -> Shared:
    return shared_namespace(control_plane_url, mint_test_token)


def _citations(out: dict[str, Any]) -> set[str]:
    return {c for meta in out["section_meta"].values() for c in meta["citations"]}


def test_the_pack_prints_a_taken_up_hit_with_its_namespace_and_author(
    shared: Shared, ch_client: Any
) -> None:
    """Fails when the accepted, unpinned row of a taken-up namespace is not printed in a
    section of its own, when its line lacks the namespace or the writer of its row, or
    when a grant the member did not take up prints it."""
    shared.write("decisions/deploy-day", DEPLOY)

    def owner_finds_it() -> bool:
        body = {"namespace": shared.team, "agent": "a", "query": ASKED, "auto_touch": False}
        hits = shared.ok(shared.owner, "memory.search", body)["results"]
        return any(h["memory_key"] == "decisions/deploy-day" for h in hits)

    wait_until(owner_finds_it, max_wait=30.0, description="the team row to be searchable")
    before = shared.pack()
    assert "taken_up_memories" not in before["sections"]
    assert shared.team not in before["rendered"] and DEPLOY not in before["rendered"]

    shared.take_up()
    out = shared.taken_up_pack("decisions/deploy-day")
    section = out["sections"]["taken_up_memories"]
    [[actor]] = ch_client.query(
        "SELECT actor FROM loom.memory FINAL WHERE org = {org:String} AND namespace = {ns:String}"
        " AND memory_key = 'decisions/deploy-day'",
        parameters={"org": shared.org, "ns": shared.team},
    ).result_rows
    assert actor
    [line] = section.splitlines()
    label, _, text = line.partition("] ")
    assert label.split(" ")[:3] == [
        "-",
        f"[memory:{shared.team}/decisions/deploy-day",
        f"by={actor}",
    ]
    assert DEPLOY in text
    assert f"<taken_up_memories>\n{section}\n</taken_up_memories>" in out["rendered"]
    meta = out["section_meta"]["taken_up_memories"]
    assert meta["namespaces"] == [shared.team] and meta["namespaces_skipped"] == []
    assert meta["citations"] == [f"memory:{shared.team}/decisions/deploy-day"]
    assert meta["added_chars"] == len(section) + len(
        "<taken_up_memories>\n\n</taken_up_memories>\n\n"
    )
    [block] = [b for b in out["blocks"] if b["section"] == "taken_up_memories"]
    assert block["label"] == "recall.taken_up_memories"
    # The team row is in no other section, and the home search found nothing of its own.
    assert DEPLOY not in out["sections"].get("memories", "")


def test_without_the_scope_the_pack_is_unchanged(shared: Shared) -> None:
    """Fails when a pack that does not ask prints the section, or when asking changes
    any other section."""
    shared.write("notes/deploys", "My deploy checklist runs the smoke tests.", home=True)
    shared.write("decisions/deploy-day", DEPLOY)
    shared.take_up()

    def home_is_recalled() -> dict[str, Any] | None:
        out = shared.pack(scope=None)
        return out if "notes/deploys" in out["sections"].get("memories", "") else None

    plain = wait_until(home_is_recalled, max_wait=30.0, description="the home row in the pack")
    assert "taken_up_memories" not in plain["sections"]
    assert "taken_up_memories" not in plain["section_meta"]
    assert shared.team not in plain["sections"].get("memories", "")
    scoped = shared.taken_up_pack("decisions/deploy-day")
    home = {k: v for k, v in scoped["sections"].items() if k != "taken_up_memories"}
    assert home == plain["sections"]
    assert scoped["fill_ratio"] == plain["fill_ratio"]
    assert scoped["stable_hash"] == plain["stable_hash"]


def test_only_sections_memories_with_the_scope_prints_the_taken_up_section(shared: Shared) -> None:
    """Fails when the section needs an `only_sections` value: a client sends the three
    values every build takes, and gets the section from a build that has it."""
    shared.write("decisions/deploy-day", DEPLOY)
    shared.take_up()
    only = ["memories", "decisions", "procedures"]
    out = shared.taken_up_pack("decisions/deploy-day", only_sections=only)
    assert set(out["sections"]) <= {*only, "taken_up_memories"}
    refused = shared.post(
        shared.member,
        "context.pack",
        {"namespace": shared.home, "agent": "a", "only_sections": ["taken_up_memories"]},
    )
    assert refused.status_code == 422
    other = shared.post(
        shared.member,
        "context.pack",
        {"namespace": shared.home, "agent": "a", "query": ASKED, "namespace_scope": "all_mine"},
    )
    assert other.status_code == 422


def test_a_proposal_nobody_accepted_is_not_printed(shared: Shared) -> None:
    """Fails when a proposal nobody accepted is printed in the taken-up section."""
    proposed = "Production deploys move to Friday evenings after the release review."
    wrote = shared.write("decisions/deploy-day-proposal", proposed, proposed=True)
    assert wrote["status"] == "proposed", wrote
    shared.write("decisions/deploy-day", DEPLOY)
    shared.take_up()
    # The accepted row, written after the proposal, is printed: the proposal is not.
    shared.taken_up_pack("decisions/deploy-day")
    out = shared.pack(query=proposed)
    assert "decisions/deploy-day-proposal" not in out["rendered"]
    assert proposed not in out["rendered"]


def test_the_hit_is_recorded_as_served_under_its_namespace(shared: Shared, ch_client: Any) -> None:
    """Fails when a printed taken-up row leaves no served count or no read receipt, or
    leaves either under the home namespace."""
    shared.write("decisions/deploy-day", DEPLOY)
    shared.take_up()
    shared.taken_up_pack("decisions/deploy-day")
    team = {"org": shared.org, "ns": shared.team}
    home = {"org": shared.org, "ns": shared.home}
    receipts = (
        "SELECT item_key FROM loom.read_receipts WHERE org = {org:String}"
        " AND namespace = {ns:String} AND operation = 'context.pack'"
    )
    served = (
        "SELECT sum(served) FROM loom.memory_served_daily WHERE org = {org:String}"
        " AND namespace = {ns:String}"
    )

    def receipted() -> list[Any]:
        return ch_client.query(receipts, parameters=team).result_rows

    def counted() -> int:
        [[count]] = ch_client.query(served, parameters=team).result_rows
        return int(count)

    rows = wait_until(receipted, description="the printed row's receipt")
    assert {key for (key,) in rows} == {"decisions/deploy-day"}
    assert wait_until(counted, description="the printed row's served count") >= 1
    assert not ch_client.query(receipts, parameters=home).result_rows
    assert ch_client.query(served, parameters=home).result_rows == [(0,)]


def test_taken_up_under_an_all_mine_default_reads_no_less(
    shared: Shared, mint_test_token: Any
) -> None:
    """Fails when, on a deployment whose default reads every namespace of the caller, a
    pack with the scope cites less than the pack without it, or prints a second
    section."""
    shared.write("decisions/deploy-day", DEPLOY)
    shared.take_up()
    shared.taken_up_pack("decisions/deploy-day")
    operator = mint_test_token(org="*", roles=["platform_admin"], subject="taken-up-operator")

    def default_scope(**body: Any) -> httpx.Response:
        return httpx.post(
            f"{shared.base}/v1/admin/settings.set",
            json={"name": "memory_search_default_namespace_scope", **body},
            headers={"Authorization": f"Bearer {operator}"},
            timeout=30.0,
        )

    assert default_scope(value="all_mine").status_code == 200
    try:
        team_row = f"memory:{shared.team}/decisions/deploy-day"

        def settled() -> dict[str, Any] | None:
            out = shared.pack(scope=None)
            return (
                out
                if team_row in out["section_meta"].get("memories", {}).get("citations", [])
                else None
            )

        plain = wait_until(settled, max_wait=30.0, description="the default to be all_mine")
        scoped = shared.pack()
        assert "taken_up_memories" not in scoped["sections"]
        assert _citations(scoped) >= _citations(plain) and team_row in _citations(scoped)
    finally:
        cleared = default_scope(clear=True)
        assert cleared.status_code == 200, cleared.text
        overrides_adopted_sync()  # every process serves the shipped scope again


# --- stress ---------------------------------------------------------------------------

_WARM_UP, _MEASURED = 10, 200
_BOUND_MS = 300.0


@pytest.mark.slow
def test_the_scope_adds_at_most_the_bound_to_a_pack_over_three_namespaces_of_50k_rows(
    control_plane_url: str, mint_test_token: Any, ch_client: Any
) -> None:
    """Fails when asking for the hits of three taken-up namespaces of 50,000 embedded
    rows each adds more than 300 ms times the latency multiplier to the p95 of the
    member's pack, or when fewer than half of the scoped packs print a line of every
    namespace. A namespace with no answer inside the search's bound is cut by design,
    so not every pack prints all three: the floor shows that the reads of namespaces of
    this size ran."""
    from server.settings import settings

    asked = "the deploy day of the team is Tuesday after the release review"
    s, teams = load_namespaces(control_plane_url, mint_test_token, ch_client, asked)
    only = ["memories", "decisions", "procedures"]

    def all_three(out: dict[str, Any]) -> bool:
        printed = out["section_meta"].get("taken_up_memories", {}).get("namespaces") or []
        return set(printed) == set(teams)

    wait_until(
        lambda: all_three(s.pack(query=asked, only_sections=only)),
        max_wait=60.0,
        description="a line of each namespace",
    )
    complete = 0

    def p95(scope: str | None) -> float:
        nonlocal complete
        taken: list[float] = []
        for n in range(_WARM_UP + _MEASURED):
            started = time.perf_counter()
            out = s.pack(scope, query=asked, only_sections=only)
            if n < _WARM_UP:
                continue
            taken.append((time.perf_counter() - started) * 1000)
            if scope:
                complete += all_three(out)
            else:
                assert "taken_up_memories" not in out["sections"]
        return statistics.quantiles(taken, n=20)[18]

    plain, scoped = p95(None), p95("taken_up")
    print(
        f"p95 without={plain:.0f} ms with={scoped:.0f} ms over {_MEASURED} packs each;"
        f" {complete} printed a line of all three namespaces"
    )
    # The search holds its home answer for the taken-up hits 300 ms at most. The three
    # reads run beside the home search and wait with it for the cores: end to end the
    # pack is held to the bound times latency_budget_multiplier.
    assert scoped - plain <= _BOUND_MS * settings.latency_budget_multiplier, (plain, scoped)
    assert complete > _MEASURED // 2, f"{complete} of {_MEASURED} printed all three namespaces"
