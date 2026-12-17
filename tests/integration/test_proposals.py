"""Proposals over HTTP: a proposal of a type that is not embedded waits for review and is
accepted from it, and a decision names the text it decides."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest

from server.auth.jwt import mint_token
from tests.integration._resources import unique_org


class _Review:
    """One namespace with a service account that proposes and a person who administers it."""

    def __init__(self, client: httpx.AsyncClient, label: str, namespace: str = "facts") -> None:
        self.client = client
        self.org, self.ns = unique_org(label), namespace
        self.scope = {"org": self.org, "namespace": namespace}
        self.author = self.token("proposer", human=False, role="writer")
        self.reviewer = self.token("reviewer", human=True, role="admin")

    def token(self, subject: str, *, human: bool, role: str, namespace: str = "") -> str:
        return mint_token(
            subject=subject,
            org=self.org,
            namespaces=[namespace or self.ns],
            roles=[role],
            ttl_seconds=600,
            is_service_account=not human,
        )

    async def post(self, op: str, body: dict[str, Any], bearer: str) -> httpx.Response:
        return await self.client.post(
            f"/v1/{op}", json=body, headers={"Authorization": f"Bearer {bearer}"}
        )

    async def call(self, op: str, body: dict[str, Any], bearer: str) -> dict[str, Any]:
        r = await self.post(op, body, bearer)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        answer: dict[str, Any] = r.json()
        return answer

    async def propose(self, key: str, value: Any, **more: Any) -> dict[str, Any]:
        """The write's answer for a proposal of `value` under `key`."""
        body = {**self.scope, "agent": "author", "memory_key": key, "value": value, **more}
        wrote = await self.call("memory.set", {**body, "proposed": True}, self.author)
        assert wrote["status"] == "proposed", wrote
        return wrote

    async def pending(self, **asked: Any) -> list[dict[str, Any]]:
        listed = await self.call("memory.proposals", {**self.scope, **asked}, self.reviewer)
        rows: list[dict[str, Any]] = listed["proposals"]
        return rows

    async def whole(self, memory_id: str) -> dict[str, Any]:
        """The full-value read of one row, as the review dialog makes it."""
        got = await self.call(
            "memory.get_by_id", {"org": self.org, "memory_id": memory_id}, self.reviewer
        )
        assert got["found"], got
        return got

    async def decide(
        self, decision: str, hashes: dict[str, str], *, keys: list[str] | None = None, **more: Any
    ) -> dict[str, Any]:
        body = {
            **self.scope,
            "memory_keys": keys if keys is not None else list(hashes),
            "decision": decision,
            "approved_sha256": hashes,
            **more,
        }
        return await self.call("memory.proposal_decide", body, self.reviewer)


@asynccontextmanager
async def _review(control_plane_url: str, label: str) -> AsyncIterator[_Review]:
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as client:
        yield _Review(client, label)


# One of each kind of value whose stored and served forms can differ: the JSON column
# drops a null field and may render a whole float as an integer.
_VALUES: dict[str, Any] = {
    "a_string": "Deploys run on Tuesday mornings before ten",
    "an_object": {"team": "billing", "pager": "primary"},
    "a_null_field": {"second_reviewer": "required", "deputy": None},
    "a_float": {"budget_hours": 2.0, "ratio": 0.25},
}


@pytest.mark.parametrize(
    ("read", "decision"), [("listed", "reject"), ("whole", "accept"), ("whole", "reject")]
)
async def test_a_decision_with_the_hash_its_read_served_decides_every_kind_of_value(
    control_plane_url: str, read: str, decision: str
) -> None:
    """A string, an object, an object with a null field and an object with a float are each
    decided with the hash the reviewer's read served: the listing's for a rejection, the
    full read's for either decision. Fails when one kind of value is left undecided, or a
    result does not name the row it decided."""
    async with _review(control_plane_url, f"decide-{read}-{decision}") as review:
        ids = {
            key: (await review.propose(key, value))["memory_id"] for key, value in _VALUES.items()
        }
        before = {key: await review.whole(mid) for key, mid in ids.items()}
        if read == "listed":
            hashes = {p["memory_key"]: p["content_sha256"] for p in await review.pending()}
        else:
            hashes = {key: row["content_sha256"] for key, row in before.items()}
        assert sorted(hashes) == sorted(_VALUES) and all(hashes.values()), hashes

        decided = await review.decide(decision, hashes, keys=list(_VALUES))
        status = "rejected" if decision == "reject" else "active"
        assert decided == {
            "decided": len(_VALUES),
            "results": [
                {
                    "memory_key": key,
                    "decided": True,
                    "status": status,
                    "reason": "",
                    "code": "",
                    "memory_id": ids[key],
                    # The reviewer proposed none of them.
                    "self_accepted": False,
                    # No proposal here cites a document.
                    "citation_check": None,
                }
                for key in _VALUES
            ],
        }
        assert await review.pending() == []
        # The decision changed the status and nothing of the text.
        for key, mid in ids.items():
            after = await review.whole(mid)
            assert (after["value"], after["content_sha256"]) == (
                before[key]["value"],
                before[key]["content_sha256"],
            ), key
        again = await review.decide(decision, hashes, keys=list(_VALUES))
        assert [(r["code"], r["status"], r["memory_id"]) for r in again["results"]] == [
            ("not_proposed", status, ids[key]) for key in _VALUES
        ]


async def test_a_rejected_proposal_proposed_again_by_its_writer_is_pending(
    control_plane_url: str,
) -> None:
    """A rejection is corrected by its writer proposing the key again. Fails when the new
    text is not listed as pending, or the hash of the rejected text decides it."""
    async with _review(control_plane_url, "propose-again") as review:
        first = await review.propose("rota", "The on-call rota changes on Mondays")
        [listed] = await review.pending()
        rejected = await review.decide("reject", {"rota": listed["content_sha256"]})
        assert rejected["decided"] == 1 and await review.pending() == []

        again = await review.propose("rota", "The on-call rota changes on Thursdays")
        [row] = await review.pending()
        assert (row["memory_key"], row["memory_id"]) == ("rota", again["memory_id"])
        assert row["content_sha256"] == again["content_sha256"] != first["content_sha256"]

        stale = await review.decide("accept", {"rota": listed["content_sha256"]})
        assert stale["decided"] == 0
        assert [(r["code"], r["status"], r["memory_id"]) for r in stale["results"]] == [
            ("changed", "proposed", again["memory_id"])
        ]
        read = await review.whole(again["memory_id"])
        accepted = await review.decide("accept", {"rota": read["content_sha256"]})
        assert accepted["decided"] == 1 and accepted["results"][0]["status"] == "active"
        assert read["value"] == "The on-call rota changes on Thursdays"


async def test_a_batch_is_planned_and_applied_over_http(control_plane_url: str) -> None:
    """The three calls of a scripted review: list, read each chosen text whole, decide.
    The plan lists more rows than the reviewer chose and one text longer than its
    preview. Fails when a row the reviewer did not choose is decided, or the chosen long
    text is not."""
    long_text = "A release needs two approvals before it is tagged. " * 12
    texts = {
        "release_approvals": long_text,
        "standup_time": "The planning call starts at half past nine",
        "desk_plants": "The office waters its plants on Fridays",
        "parking": "Visitors park behind the loading dock",
    }
    chosen = ["release_approvals", "standup_time"]
    async with _review(control_plane_url, "decide-batch") as review:
        for key, text in texts.items():
            await review.propose(key, text)

        plan = {p["memory_key"]: p for p in await review.pending()}
        assert sorted(plan) == sorted(texts)
        assert len(plan["release_approvals"]["value_preview"]) < len(json.dumps(long_text))
        read = {key: await review.whole(plan[key]["memory_id"]) for key in chosen}
        assert read["release_approvals"]["value"] == long_text

        # The call holds a hash for every row of the plan and names the chosen keys only.
        hashes = {key: row["content_sha256"] for key, row in plan.items()}
        hashes.update({key: row["content_sha256"] for key, row in read.items()})
        applied = await review.decide("accept", hashes, keys=chosen)
        assert applied["decided"] == 2
        assert [(r["memory_key"], r["code"], r["status"]) for r in applied["results"]] == [
            (key, "", "active") for key in chosen
        ]
        assert sorted(p["memory_key"] for p in await review.pending()) == ["desk_plants", "parking"]

        # A plan narrowed to the keys a reviewer chose, rejected with the listed hash.
        [narrowed] = await review.pending(memory_keys=["parking"])
        rejected = await review.decide(
            "reject", {"parking": narrowed["content_sha256"]}, reason="Not a team fact."
        )
        assert rejected["decided"] == 1
        assert [p["memory_key"] for p in await review.pending()] == ["desk_plants"]


async def test_two_decisions_of_one_key_at_once_decide_it_once(control_plane_url: str) -> None:
    """Eight rejections of one proposal sent together, then the same one once more. Fails
    when two calls both answer decided for the row, a call that lost it and answers 200
    does not name the rejected row, the call sent after them is not told the row is
    rejected, or the audit log names the row twice."""
    async with _review(control_plane_url, "decide-at-once") as review:
        wrote = await review.propose("badge_office", "Badges are issued on the second floor")
        body = {
            **review.scope,
            "memory_keys": ["badge_office"],
            "decision": "reject",
            "approved_sha256": {"badge_office": wrote["content_sha256"]},
        }
        answers = await asyncio.gather(
            *(review.post("memory.proposal_decide", body, review.reviewer) for _ in range(8))
        )
        # A call that lost the row answers 200 with a code and no decision, or is refused
        # with 503 because the row moved under it; neither writes.
        assert {r.status_code for r in answers} <= {200, 503}, [r.text[:200] for r in answers]
        results = [r.json()["results"][0] for r in answers if r.status_code == 200]
        assert [r["memory_id"] for r in results if r["decided"]] == [wrote["memory_id"]]
        # The deciding write landed before the call's first read, or between its two reads
        # with the version the call picked merged away: either way the call answers from
        # the row as it is now.
        lost = ("not_proposed", "rejected", wrote["memory_id"])
        undecided = {(r["code"], r["status"], r["memory_id"]) for r in results if not r["decided"]}
        assert undecided <= {lost}
        replay = await review.call("memory.proposal_decide", body, review.reviewer)
        assert [(r["code"], r["status"], r["memory_id"]) for r in replay["results"]] == [lost]

        audited = await review.call(
            "audit.list",
            {**review.scope, "event_type": "memory.proposal_reject", "limit": 100},
            review.reviewer,
        )
        named = [json.loads(row["subject"])["memory_id"] for row in audited["rows"]]
        assert named == [wrote["memory_id"]]


@pytest.mark.asyncio
async def test_a_profile_proposal_is_accepted_from_its_review(control_plane_url: str) -> None:
    """A `profile` proposal is stored pending and kept out of the rendered profile; the
    review lists it, and an accept with the listed hash makes it the served section."""
    org, ns = unique_org("proposal-profile"), "people"
    scope = {"org": org, "namespace": ns}
    identity = {**scope, "agent": "author", "memory_key": "drinks"}
    value = "Prefers oolong tea in the afternoon"

    def token(subject: str, *, human: bool, role: str) -> str:
        return mint_token(
            subject=subject,
            org=org,
            namespaces=[ns],
            roles=[role],
            ttl_seconds=600,
            is_service_account=not human,
        )

    author = token("proposer", human=False, role="writer")
    reviewer = token("reviewer", human=True, role="admin")

    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as client:

        async def call(op: str, body: dict[str, Any], bearer: str) -> dict[str, Any]:
            r = await client.post(
                f"/v1/{op}", json=body, headers={"Authorization": f"Bearer {bearer}"}
            )
            assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
            return r.json()

        async def pending() -> list[dict[str, Any]]:
            return (await call("memory.proposals", scope, reviewer))["proposals"]

        async def rendered() -> list[str]:
            return (await call("profile.render", {**scope, "agent": "author"}, author))["labels"]

        wrote = await call(
            "memory.set",
            {**identity, "value": value, "memory_type": "profile", "proposed": True},
            author,
        )
        assert wrote["status"] == "proposed", wrote

        [listed] = await pending()
        assert (listed["memory_key"], listed["memory_type"]) == ("drinks", "profile")
        assert listed["memory_id"] == wrote["memory_id"]
        assert listed["content_sha256"] == wrote["content_sha256"]
        assert await rendered() == []

        decided = await call(
            "memory.proposal_decide",
            {
                **scope,
                "memory_keys": ["drinks"],
                "decision": "accept",
                "approved_sha256": {"drinks": listed["content_sha256"]},
            },
            reviewer,
        )
        assert decided["decided"] == 1, decided
        assert decided["results"] == [
            {
                "memory_key": "drinks",
                "decided": True,
                "status": "active",
                "reason": "",
                "code": "",
                "memory_id": wrote["memory_id"],
                "self_accepted": False,
                # The proposal cites no document.
                "citation_check": None,
            }
        ]

        assert await pending() == []
        got = await call("memory.get", identity, author)
        assert got["found"] is True
        assert (got["status"], got["memory_type"], got["value"]) == ("active", "profile", value)
        assert got["memory_id"] == wrote["memory_id"]
        assert got["content_sha256"] == wrote["content_sha256"]
        assert got["verified_by"] == "human:reviewer"
        assert await rendered() == ["drinks"]
