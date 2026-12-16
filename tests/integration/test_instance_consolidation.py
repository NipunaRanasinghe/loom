"""`loom instance export` and `loom instance import` against a real ClickHouse: one org
moves into another that already has an account, a grant subject and a namespace with the
source's names. The dry run refuses until the map settles each; the apply lands them under
the mapped names with every field of the source rows, merges a namespace into the
target's without touching a key the target holds or storing the source's refusals there,
carries its grants past a request to join but never past a revocation, and leaves the
target's own rows alone. An account the source revoked lands with no way to
sign in to it. Running it again, finished or resumed part way, writes nothing."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import secrets
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

from server.auth.jit import JIT_TAG
from server.auth.login import resolve_identity_for_email
from server.cli.instance_bundle import ORIGINALS, Bundle
from server.core import pg
from server.core.ch import get_client
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
from server.memory.store.entity_identity import decision_rows, insert_decision_rows
from tests.integration._resources import register_rows, unique_org

ROOT = Path(__file__).resolve().parents[2]
pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures("ch_target_required")]

HASH = "$argon2id$v=19$m=65536,t=3,p=4$c2FsdA$aGFzaA"
KEYS = ("deploys", "oncall")
ARR = {"term": "ARR", "aliases": [], "body": "Yearly subscription revenue."}
ORIGINAL = b"# Runbook\nRestart with make restart.\n"
# What a restore owns on a row it writes: everything else is the source's.
RESTORED = {"version", "version_text", "actor", "source_class"}
# What `knowledge.upsert` owns on the document it writes, and the source's record of how it
# extracted it, which stays behind: everything else is the source's.
DOC_OWNED = {
    "org",
    "namespace",
    "doc_id",
    "version",
    "ingested_at",
    "actor",
    "source_class",
    "format",
    "artifact_sha256",
    "parser",
    "coverage",
    "ingestion_id",
}
SEQ = " SETTINGS select_sequential_consistency = 1"
# Org-wide regex refusals, 289 RE2 instructions each: together past half of a scope's 3000,
# so a rerun that counted the stored ones twice would refuse.
TOKENS = [rf"tok{i}-\d{{280}}" for i in range(6)]
TOKEN = "the deploy token is tok3-" + "7" * 280
# The account SCIM revokes: a revocation names a subject on the whole deployment, so its
# handle is this run's own.
CAROL = f"carol-{secrets.token_hex(4)}"
POLICY = {
    "policy_id": "read-before-delete",
    "effect": "require",
    "actions": ["memory.delete"],
    "condition": {"op": "formerly", "within": "1h", "operation": ["memory.get"]},
    "description": "a delete follows a read",
    "enabled": False,
    "mode": "shadow",
}
HOME = "the team lead lives at 12 Main Street"
PIN = "the badge PIN of the release manager is 4711"
GATE = "the side gate code is 2580"
LUNCH = "the team lunch is on Thursdays at the canteen"  # the target's writers deleted it
# A created namespace's own rows, each compared field for field but for its org and name.
CARRIED = ("namespace_types", "namespace_policies", "namespace_guides", "entity_decisions")


@pytest.fixture(autouse=True)
async def ch() -> Any:
    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


async def _account(
    ch: Any, org: str, name: str, email: str, active: bool = True, sso: bool = False
) -> None:
    """A password account, or one single sign-on made (no password, JIT's tag)."""
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    await register_rows(
        ch,
        [
            {
                "org": org,
                "namespace": name,
                "owner_email": name,
                "contact_email": email,
                "password_hash": "" if sso else HASH,
                "description": "",
                "tags": [JIT_TAG] if sso else [],
                "active": active,
                "visibility": "private",
                "created_at": now,
                "updated_at": now,
            }
        ],
    )


async def _link(ch: Any, org: str, name: str, email: str) -> None:
    row = {
        "email": email,
        "org": org,
        "namespace": name,
        "linked": 1,
        "linked_by": "test-suite",
        "linked_at": datetime.now(UTC),
        "hosted_domain": "",
        "version": 1,
        "issuer": "https://idp.test",
    }
    await ch.insert("loom.sso_links", [row])


class _Api:
    def __init__(self, url: str, token: str, org: str) -> None:
        self.url, self.token, self.org = url, token, org

    def post(self, name: str, **body: Any) -> httpx.Response:
        return httpx.post(
            f"{self.url}/v1/{name}",
            json={"org": self.org, **body},
            headers={"Authorization": f"Bearer {self.token}"},
            timeout=60,
        )

    def op(self, name: str, **body: Any) -> dict[str, Any]:
        r = self.post(name, **body)
        assert r.status_code == 200, (name, r.text)
        out: dict[str, Any] = r.json()
        return out

    def get(self, namespace: str, key: str) -> dict[str, Any]:
        return self.op("memory.get", namespace=namespace, agent="a", memory_key=key)

    def set(self, namespace: str, key: str, value: str) -> None:
        self.op("memory.set", namespace=namespace, agent="a", memory_key=key, value=value)


def _cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "server.cli", "instance", *args],
        cwd=ROOT,
        env=os.environ,
        capture_output=True,
        text=True,
        timeout=300,
    )


async def _seed_source(ch: Any, src: _Api) -> None:
    for name in ("alice", "bob", CAROL):
        await _account(ch, src.org, name, f"{name}@src.test")
    # SCIM deprovisioned carol: the account stays, its key is SCIM's and spelled as it was.
    expires = datetime.now(UTC).replace(tzinfo=None) + timedelta(days=30)
    await ch.insert(
        "loom.revoked_tokens",
        [{"jti": "\x00scim:" + CAROL.upper(), "expires_at": expires, "reason": "scim"}],
    )
    src.op(
        "namespace.register",
        namespace="team",
        owner_email="alice",
        visibility="public",
        tag_registry=[{"memory_type": "decision", "retention_days": 30, "hot_quota": 5}],
    )
    src.op("policy.set", namespace="team", **POLICY)
    src.op(
        "namespace.guide_set",
        namespace="team",
        content="# Team\nDeploys go through make.",
        summary="how the team deploys",
        expected_revision=0,
        note="first guide",
    )
    # A grant to the revoked account's email: no one signs in by it on the source.
    grants = (("alice", "writer"), ("bob", "viewer"), (CAROL, "viewer"))
    for subject, role in (*grants, (f"{CAROL}@src.test", "viewer")):
        src.op("grants.create", namespace="team", subject=subject, role=role)
    for key in KEYS:
        src.set("team", key, f"the team's {key} rule")
    src.set("team", "vault", "the vault code is SECRET-123")
    src.op(
        "memory.set",
        namespace="team",
        agent="a",
        memory_key="author",
        value="Ada Lovelace wrote the first program",
        entities=["Ada Lovelace"],
    )
    # alice's identity decision, revoked by the minted token's subject
    now = datetime.now(UTC)
    await insert_decision_rows(
        ch,
        decision_rows(
            org=src.org,
            namespace="team",
            decision_id=str(uuid.uuid4()),
            kind="same",
            entity="ada lovelace",
            other="ada",
            reason="the same person",
            actor="human:alice",
            source_class="direct",
            decided_at=now,
            version=1,
            revoked_at=now,
            revoked_by="human:test-suite",
            revoke_reason="two people",
        ),
    )
    # Deleted on the source, which refuses the value since: a namespace's row, and an end
    # user's of the namespace the target's team merges.
    src.set("team", "home", HOME)
    src.op("memory.delete", namespace="team", agent="a", memory_key="home")
    src.op("blacklist.add", namespace="team", pattern="SECRET-", reason="no vault codes")
    src.op(
        "knowledge.add",
        namespace="team",
        source_uri="runbook.md",
        content="# Runbook\nRestart the service.",
        title="Runbook",
        original_bytes_b64=base64.b64encode(ORIGINAL).decode(),
        original_filename="runbook.md",
        blob_content_type="text/markdown",
    )
    # Knowledge sources' copies: a registered source's file, which it writes again once
    # registered there, and a retiring source's; a removed source's file, which no source
    # writes again; and a recording's transcript, which a source registered again never lists.
    for name, active, retiring in (
        ("drive", True, False),
        ("old-drive", False, False),
        ("gone", False, True),
    ):
        await ch.execute(
            "INSERT INTO loom.knowledge_sources (org, namespace, name, kind, active, "
            "pending_delete) VALUES ({org:String}, 'team', {name:String}, 'gdrive', "
            "{active:Bool}, {retiring:Bool})",
            {"org": src.org, "name": name, "active": active, "retiring": retiring},
        )
    for uri, kind, source in (
        ("synced.md", "gdrive", "drive"),
        ("retiring.md", "gdrive", "gone"),
        ("kept.md", "gdrive", "old-drive"),
        ("meeting.md", "recording", "drive"),
    ):
        await ch.execute(
            "INSERT INTO loom.documents SELECT * REPLACE ({uri:String} AS source_uri, "
            "{sync:String} AS actor, {meta:String} AS metadata, {tags:Array(String)} AS tags) "
            "FROM (SELECT * FROM loom.documents FINAL WHERE org = {org:String} "
            "AND namespace = 'team' AND source_uri = 'runbook.md')",
            {
                "org": src.org,
                "sync": SYNC_WORKER_ACTOR,
                "uri": uri,
                "meta": json.dumps({"source_kind": kind}),
                "tags": [f"source:{source}"],
            },
        )
    src.op("namespace.register", namespace="notes", owner_email="alice")
    for subject, role in (("erin@src.test", "viewer"), ("dave@src.test", "viewer")):
        src.op("grants.create", namespace="notes", subject=subject, role=role)
    src.op("grants.create", namespace="notes", subject="frank", role="writer")
    src.op(
        "memory.set",
        namespace="notes",
        agent="a",
        memory_key="standup",
        value="standup is at ten",
        tags=["rituals"],
        confidence=0.8,
        ttl_seconds=86400,
        sensitivity="low",
    )
    src.set("notes", KEYS[0], "the notes' own deploy rule")  # a key the target's team holds
    src.op("memory.set", namespace="notes", agent="a", user_id="u7", memory_key="pin", value=PIN)
    src.op("memory.delete", namespace="notes", agent="a", user_id="u7", memory_key="pin")
    src.set("notes", "gate", GATE)  # with no user, which a merge's target shares
    src.set("notes", "lunch", LUNCH)
    src.op("memory.delete", namespace="notes", agent="a", memory_key="gate")
    # One key in two sessions, values far apart so the source's admission marks neither,
    # and a key the target's team holds in another session.
    for key, session, at, value in (
        ("employer", "s1", "2024-01-01T00:00:00Z", "Acme Corporation employs the team lead"),
        ("employer", "s2", "2025-01-01T00:00:00Z", "the deploy window opens at nine"),
        ("city", "s2", "2025-01-01T00:00:00Z", "the office moved to Rome"),
    ):
        src.op(
            "memory.set",
            namespace="notes",
            agent="a",
            session_id=session,
            memory_key=key,
            value=value,
            valid_at=at,
        )
    # One key with no user and an end user's newer row of it.
    for user, at, value in (
        ("-", "2024-01-01T00:00:00Z", "the platform team owns deploys"),
        ("u7", "2025-01-01T00:00:00Z", "release managers sign off on Fridays"),
    ):
        src.op(
            "memory.set",
            namespace="notes",
            agent="a",
            user_id=user,
            memory_key="owner",
            value=value,
            valid_at=at,
        )
    # A namespace definition and a newer row with no user of its key, far apart: no other
    # write of the key retires a definition.
    for agent, kind, at, value in (
        ("-", "definition", "2024-01-01T00:00:00Z", ARR),
        ("a", "semantic", "2025-01-01T00:00:00Z", "the standup moved to the big room"),
    ):
        src.op(
            "memory.set",
            namespace="notes",
            agent=agent,
            memory_key="definition/arr",
            memory_type=kind,
            value=value,
            valid_at=at,
        )
    src.set("notes", "token", TOKEN)  # written before the source refused it
    for pattern in TOKENS:
        src.op(
            "blacklist.add",
            namespace="notes",
            pattern=pattern,
            pattern_type="regex",
            scope="org",
            reason="no deploy tokens",
        )


async def _state(ch: Any, dst: _Api) -> dict[str, Any]:
    """Everything an apply writes on the target, to tell that a run wrote nothing."""
    p = {"org": dst.org}

    async def rows(sql: str) -> list[tuple[Any, ...]]:
        return sorted(tuple(r.values()) for r in await ch.query_all(sql + SEQ, params=p))

    async def refusals() -> list[tuple[Any, ...]]:  # on the memory authority
        sql = (
            "SELECT namespace, scope_kind, scope_value, user_id, kind, units, actor "
            "FROM loom.memory_refusals WHERE org = "
        )
        if not pg.enabled():
            return await rows(sql + "{org:String}")
        try:
            async with pg.connection() as conn:
                return sorted(tuple(r.values()) for r in await conn.fetch(sql + "$1", dst.org))
        finally:
            await pg.close_pool()  # this loop's: each test runs on its own

    return {
        "memories": {key: dst.get("team-legacy", key)["version"] for key in KEYS},
        "document": dst.op("knowledge.get", namespace="team-legacy", source_uri="runbook.md")[
            "revision"
        ],
        "merged": await rows(  # every row of the merged team, the target's own included
            "SELECT memory_key, agent, user_id, session_id, status, version FROM loom.memory "
            "FINAL WHERE org = {org:String} AND namespace = 'team'"
        ),
        "namespaces": await rows(
            "SELECT namespace, owner_email, updated_at FROM loom.namespaces FINAL "
            "WHERE org = {org:String}"
        ),
        "grants": await rows(
            "SELECT namespace, subject, role, version FROM loom.namespace_grants FINAL "
            "WHERE org = {org:String}"
        ),
        "blacklist": await rows(
            "SELECT namespace, pattern, scope, toString(pattern_id) FROM loom.blacklist FINAL "
            "WHERE org = {org:String}"
        ),
        "carried": [
            await rows(f"SELECT count() FROM loom.{t} WHERE org = {{org:String}}") for t in CARRIED
        ],
        "deletion_refusals": await refusals(),  # a duplicate row would show
    }


async def test_an_org_moves_into_a_live_one_under_the_map(
    ch: Any, control_plane_url: str, mint_test_token: Any, tmp_path: Path
) -> None:
    src_org, dst_org = unique_org("isrc"), unique_org("idst")
    src = _Api(control_plane_url, mint_test_token(org=src_org, roles=["org_admin"]), src_org)
    dst = _Api(control_plane_url, mint_test_token(org=dst_org, roles=["admin"]), dst_org)
    await _seed_source(ch, src)
    # The target's alice and team are someone else's, and its bob holds a grant.
    await _account(ch, dst_org, "alice", "alice@dst.test")
    dst.op(
        "namespace.register",
        namespace="team",
        owner_email="alice",
        default_conflict_policy="newest_wins",
    )
    dst.op("grants.create", namespace="team", subject="bob", role="viewer")
    # frank's self-signup email holds writer there, which admits no one as frank.
    await _account(ch, dst_org, "frank", "frank@src.test")
    dst.op("grants.create", namespace="team", subject="frank@src.test", role="writer")
    dst.set("team", KEYS[0], "the target's own rule")
    dst.set("team", "meal", LUNCH)
    dst.op("memory.delete", namespace="team", agent="a", memory_key="meal")
    dst.op(
        "memory.set",
        namespace="team",
        agent="a",
        session_id="s1",
        memory_key="city",
        value="the office is in Paris",
    )
    # On its team erin asked to join, which grants nothing, and a revocation spelled
    # otherwise is dave's. Its alice holds a grant on a notes it has no row of: the name is
    # in use, so the source's notes cannot be created there.
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    row = {"org": dst_org, "namespace": "team", "role": "viewer", "granted_at": now}
    row |= {"granted_by": "test-suite", "version": 1}
    await ch.insert(
        "loom.namespace_grants",
        [
            {**row, "subject": "erin@src.test", "status": "pending", "revoked_at": None}
            | {"pending_since": now},
            {**row, "subject": "Dave@Src.Test", "status": "active", "revoked_at": now}
            | {"pending_since": None},
            {**row, "namespace": "notes", "subject": "alice", "status": "active"}
            | {"revoked_at": None, "pending_since": None},
        ],
    )

    bundle = tmp_path / "bundle"
    out = _cli("export", "--org", src_org, "--out", str(bundle))
    assert out.returncode == 0, out.stderr
    # A source is another deployment: its accounts do not sign in to this one.
    for name in ("alice", "bob", CAROL):
        await _account(ch, src_org, name, f"{name}@src.test", active=False)

    mapping = tmp_path / "map.yaml"
    mapping.write_text(yaml.safe_dump({"orgs": {src_org: dst_org}}))
    refused = _cli("import", "--bundle", str(bundle), "--map", str(mapping))
    assert refused.returncode == 1, refused.stderr
    proposals = yaml.safe_load(refused.stdout.split("plan again):\n", 1)[1])
    assert proposals == {
        "namespaces": {
            f"{src_org}/team": {"rename": "team-legacy"},
            f"{src_org}/notes": {"rename": "notes-legacy"},  # in use, with no row
        },
        "subjects": {
            f"{src_org}/alice": {"claim": "alice-legacy"},  # the target's alice
            f"{src_org}/bob": {"claim": "bob-legacy"},  # a grant there names bob
            # No account, email or principal the target knows: the minted token's subject,
            # and frank, whom the map then names.
            f"{src_org}/test-suite": "drop",
            f"{src_org}/frank": "drop",
            # An end user's id may name other people of a target that serves others.
            f"{src_org}/user:u7": "drop",
        },
    }
    proposals["namespaces"][f"{src_org}/notes"] = {"merge": "team", "grants": True}
    proposals["subjects"][f"{src_org}/frank"] = "frank"
    proposals["subjects"][f"{src_org}/user:u7"] = "keep"
    mapping.write_text(yaml.safe_dump({"orgs": {src_org: dst_org}, **proposals}))
    # The dry run reads every original back: one changed since the export refuses it.
    original = bundle / ORIGINALS / hashlib.sha256(ORIGINAL).hexdigest()
    original.write_bytes(b"# Runbook\nRestart by hand.\n")
    altered = _cli("import", "--bundle", str(bundle), "--map", str(mapping))
    assert altered.returncode == 1 and "copy the whole bundle" in altered.stdout, altered.stdout
    original.write_bytes(ORIGINAL)
    dry = _cli("import", "--bundle", str(bundle), "--map", str(mapping))
    assert dry.returncode == 0, dry.stdout + dry.stderr
    digest = re.search(r"^plan (\w+)$", dry.stdout, re.M)
    assert digest, dry.stdout
    assert f"re-run with --apply --expect-plan {digest[1]} to write" in dry.stderr
    plan = ("--map", str(mapping), "--expect-plan", digest[1], "--apply")
    applied = _cli("import", "--bundle", str(bundle), *plan)
    assert applied.returncode == 0, applied.stdout + applied.stderr
    receipt = json.loads(applied.stdout[applied.stdout.rindex('{\n  "bundle"') :])

    for key in KEYS:
        before, after = src.get("team", key), dst.get("team-legacy", key)
        assert before["found"] and after["found"]
        assert {k for k in before if before[k] != after[k]} == RESTORED
        assert (after["source_class"], after["actor"]) == ("imported", "process:cli:instance")
    assert not dst.get("team-legacy", "vault")["found"]  # its refusal landed first
    # The merge adds the key the target lacks, with the source's validity, and no other.
    before, merged = src.get("notes", "standup"), dst.get("team", "standup")
    assert (merged["value"], merged["memory_type"]) == (before["value"], before["memory_type"])
    assert merged["valid_at"] == (before["valid_at"] or before["created_at"])
    carried = ("tags", "confidence", "sensitivity")
    assert [merged[k] for k in carried] == [before[k] for k in carried]
    expiry = [datetime.fromisoformat(m["expires_at"]) for m in (before, merged)]
    assert abs(expiry[0] - expiry[1]) < timedelta(minutes=5)  # the source's, as a TTL
    assert (merged["source_class"], merged["actor"]) == ("imported", "process:cli:instance")
    assert dst.get("team", KEYS[0])["value"] == "the target's own rule"
    assert not dst.get("team", KEYS[1])["found"]
    assert not dst.get("team", "token")["found"]  # the source's refusal, applied in process
    assert not dst.get("team", "lunch")["found"]  # the target's own deletion holds
    assert receipt["counts"][f"{dst_org}/team"]["memories_forgotten"] == 1

    # Under the target's newest_wins a write of a key reaches its other sessions: of the
    # source's two only the newer lands, and the target's own row of a key it holds stays
    # live; an end user's row lands beside the row with no user of its key. Read from the
    # table: memory.get falls back to the key's row in any session.
    rows = await ch.query_all(
        "SELECT memory_key, user_id, session_id, status, value FROM loom.memory FINAL "
        "WHERE org = {org:String} AND namespace = 'team' AND tombstoned_at IS NULL "
        "AND memory_key IN ('employer', 'city', 'owner')" + SEQ,
        params={"org": dst_org},
    )
    columns = ("memory_key", "user_id", "session_id", "status")
    assert {(*(r[c] for c in columns), json.loads(r["value"])) for r in rows} == {
        ("employer", "-", "s2", "active", "the deploy window opens at nine"),
        ("city", "-", "s1", "active", "the office is in Paris"),
        ("owner", "-", "-", "active", "the platform team owns deploys"),
        ("owner", "u7", "-", "active", "release managers sign off on Fridays"),
    }
    assert receipt["counts"][f"{dst_org}/team"]["memories_superseded"] == 1  # employer in s1
    # The definition lands first, and the row with no user of its key beside it.
    arr = await ch.query_all(
        "SELECT agent, memory_type, status FROM loom.memory FINAL WHERE org = {org:String} "
        "AND namespace = 'team' AND memory_key = 'definition/arr' AND tombstoned_at IS NULL" + SEQ,
        params={"org": dst_org},
    )
    assert sorted(tuple(r.values()) for r in arr) == [
        ("-", "definition", "active"),
        ("a", "semantic", "active"),
    ]

    doc = dst.op("knowledge.get", namespace="team-legacy", source_uri="runbook.md")
    assert (doc["found"], doc["content"], doc["title"]) == (
        True,
        "# Runbook\nRestart the service.",
        "Runbook",
    )
    runbook = (
        "SELECT * FROM loom.documents FINAL WHERE org = {org:String} "
        "AND namespace = {ns:String} AND source_uri = 'runbook.md'" + SEQ
    )
    src_doc = await ch.query_one(runbook, params={"org": src_org, "ns": "team"})
    dst_doc = await ch.query_one(runbook, params={"org": dst_org, "ns": "team-legacy"})
    assert src_doc is not None and dst_doc is not None
    assert dst_doc["blob_path"] == hashlib.sha256(ORIGINAL).hexdigest()
    assert {k for k in src_doc if src_doc[k] != dst_doc[k]} <= DOC_OWNED
    assert (dst_doc["actor"], dst_doc["source_class"]) == ("process:cli:instance", "imported")

    accounts = await ch.query_all(
        "SELECT namespace, owner_email, contact_email, password_hash, join_policy "
        "FROM loom.namespaces FINAL WHERE org = {org:String} ORDER BY namespace" + SEQ,
        params={"org": dst_org},
    )
    assert [tuple(r.values()) for r in accounts] == [
        ("alice", "alice", "alice@dst.test", HASH, "inherit"),
        ("alice-legacy", "alice-legacy", "alice@src.test", HASH, "inherit"),
        ("bob-legacy", "bob-legacy", "bob@src.test", HASH, "inherit"),
        (CAROL, CAROL, "", "", "inherit"),  # revoked: no password, email or link
        ("frank", "frank", "frank@src.test", HASH, "inherit"),
        ("team", "alice", "", "", "inherit"),
        # Public on the source: in an org that serves others a self-join waits for approval.
        ("team-legacy", "alice-legacy", "", "", "approval"),
    ]
    grants = await ch.query_all(
        "SELECT namespace, subject, role FROM loom.namespace_grants FINAL "
        "WHERE org = {org:String} AND revoked_at IS NULL AND status = 'active' "
        "ORDER BY namespace, subject" + SEQ,
        params={"org": dst_org},
    )
    assert [tuple(r.values()) for r in grants if r["namespace"] == "team-legacy"] == [
        ("team-legacy", "alice-legacy", "writer"),
        ("team-legacy", "bob-legacy", "viewer"),
    ]
    # The merge carries erin's grant past her request and frank's past an email of his no
    # one verified; dave's revocation stands.
    assert {r["subject"]: r["role"] for r in grants if r["namespace"] == "team"} == {
        "bob": "viewer",
        "erin@src.test": "viewer",
        "frank": "writer",
        "frank@src.test": "writer",
        "test-suite": "admin",
    }
    for table in CARRIED:
        both = [
            await ch.query_all(
                f"SELECT * EXCEPT (org, namespace) FROM loom.{table} "
                "WHERE org = {org:String} AND namespace = {ns:String}" + SEQ,
                params={"org": org, "ns": ns},
            )
            for org, ns in ((src_org, "team"), (dst_org, "team-legacy"))
        ]
        if table == "entity_decisions":  # its maker under the account the map claims
            assert {r.pop("actor") for r in both[0]} == {"human:alice"}
            assert {r.pop("actor") for r in both[1]} == {"human:alice-legacy"}
        writers = {"namespace_policies": "created_by", "namespace_guides": "updated_by"}
        if by := {**writers, "entity_decisions": "revoked_by"}.get(table):
            # Written by the minted token's subject, whom the plan drops: by no one there.
            assert {r.pop(by).partition(":")[2] for r in both[0]} == {"test-suite"}, table
            assert {r.pop(by) for r in both[1]} == {""}, table
        assert both[0] and both[0] == both[1], table
    # The alias map, which the bundle leaves behind, built again from the names it carried.
    mapped = await ch.query_all(
        "SELECT mention_text FROM loom.entity_canonical_map FINAL WHERE org = {org:String} "
        "AND namespace = 'team-legacy'" + SEQ,
        params={"org": dst_org},
    )
    assert "ada lovelace" in {r["mention_text"] for r in mapped}
    found = {
        uri: dst.op("knowledge.get", namespace="team-legacy", source_uri=uri)
        for uri in ("synced.md", "retiring.md", "kept.md", "meeting.md")
    }
    assert {uri: got["found"] for uri, got in found.items()} == {
        "synced.md": False,
        "retiring.md": False,
        "kept.md": True,
        "meeting.md": True,
    }
    assert found["meeting.md"]["content"] == found["kept.md"]["content"] == doc["content"]
    left_behind = Bundle.open(bundle).manifest["left_behind"]
    assert [(r["kind"], r["n"]) for r in left_behind["rows"]] == [("documents_of_sources", 2)]
    assert [s["name"] for s in left_behind["knowledge_sources"]] == ["drive"]
    assert await resolve_identity_for_email(f"{CAROL}@src.test") is None
    state = await _state(ch, dst)
    created = ("alice-legacy", "bob-legacy", CAROL, "team-legacy")
    # Each on the namespaces the import created that it reaches: the merged team is the
    # target's own.
    assert [b[:3] for b in state["blacklist"]] == sorted(
        [("team-legacy", "SECRET-", "namespace")]
        + [(n, pattern, "namespace") for n in created for pattern in TOKENS]
    )

    audit = (
        "SELECT event_type, namespace, JSONExtractString(subject, 'plan') AS plan "
        "FROM loom.audit_log WHERE org = {org:String} AND event_type LIKE 'instance.import%' "
        "ORDER BY event_type, namespace" + SEQ
    )
    landed = [tuple(r.values()) for r in await ch.query_all(audit, params={"org": dst_org})]
    assert landed == [
        *[("instance.import", n, digest[1]) for n in created],
        *[("instance.import.done", n, digest[1]) for n in sorted((*created, "team"))],
        ("instance.import.merge", "team", digest[1]),
    ]

    # Resumed part way: every landing recorded, none finished.
    await ch.execute(
        "ALTER TABLE loom.audit_log DELETE WHERE org = {org:String} "
        "AND event_type = 'instance.import.done' SETTINGS mutations_sync = 2",
        {"org": dst_org},
    )
    resumed = _cli("import", "--bundle", str(bundle), *plan)
    assert resumed.returncode == 0, resumed.stdout + resumed.stderr
    assert await _state(ch, dst) == state
    again = _cli("import", "--bundle", str(bundle), *plan)
    assert again.returncode == 0, again.stdout + again.stderr
    assert await _state(ch, dst) == state
    assert [tuple(r.values()) for r in await ch.query_all(audit, params={"org": dst_org})] == landed
    dst.set("team", "token", TOKEN)  # the target's owners are not refused by the source
    # The source's deletions hold there: the namespace's in the one it created, the end
    # user's for that user only in the one it merged into.
    assert receipt["counts"][f"{dst_org}/team-legacy"]["deletion_refusals"] > 0
    assert receipt["counts"][f"{dst_org}/team"]["deletion_refusals"] > 0
    for ns, user, value in (("team-legacy", "-", HOME), ("team", "u7", PIN)):
        r = dst.post(
            "memory.set", namespace=ns, agent="b", user_id=user, memory_key="k", value=value
        )
        assert r.status_code == 422 and "forgotten" in r.text, r.text
    for value in (PIN, GATE):  # the merged namespace's own writer, with no user
        dst.op("memory.set", namespace="team", agent="b", memory_key=f"k-{value[-4:]}", value=value)
    assert receipt["counts"][f"{dst_org}/team"]["deletion_refusals_left_out"] > 0
    assert {r[1] for r in state["deletion_refusals"]} == {"identity"}
    # The import's, and the target's own deletion of LUNCH.
    actors = {r[6] for r in state["deletion_refusals"]}
    assert actors == {"process:cli:instance", "process:test-suite"}


async def test_a_namespace_bundle_leaves_its_accounts_content_to_a_later_one(
    ch: Any, control_plane_url: str, mint_test_token: Any, tmp_path: Path
) -> None:
    """A `--namespace` export brings the accounts its grants name as rows only, and counts
    what it leaves behind of that namespace only. Their landings stay unfinished, so a
    later export of the whole org brings their own content, their guide included, and an
    account single sign-on made, with its link."""
    src_org, dst_org = unique_org("insrc"), unique_org("indst")
    src = _Api(control_plane_url, mint_test_token(org=src_org, roles=["admin"]), src_org)
    dst = _Api(control_plane_url, mint_test_token(org=dst_org, roles=["admin"]), dst_org)
    await _account(ch, src_org, "dana", f"dana@{src_org}.test")
    # Single sign-on made fay on the source, with a link.
    fay, email = f"u-fay-{secrets.token_hex(4)}", f"fay@{src_org}.test"
    await _account(ch, src_org, fay, email, sso=True)
    await _link(ch, src_org, fay, email)
    src.op("namespace.register", namespace="team", owner_email="dana")
    src.op("grants.create", namespace="team", subject="dana", role="writer")
    # Landed claimable by the first bundle, then revoked on the source. It has no email: on
    # this one deployment the source's account would sign in with it too.
    gus = f"gus-{secrets.token_hex(4)}"
    await _account(ch, src_org, gus, "")
    src.op("grants.create", namespace="team", subject=gus, role="viewer")
    src.set("team", "deploys", "the team's deploy rule")
    src.set("dana", "standup", "dana's own standup note")
    src.op(
        "namespace.guide_set",
        namespace="dana",
        content="# Dana\nStandups at ten.",
        summary="dana's day",
        expected_revision=0,
        note="first guide",
    )
    src.op("conversation.set_logging", namespace="dana", enabled=True)
    src.op(
        "conversation.append",
        namespace="dana",
        agent="a",
        thread_id="t1",
        role="user",
        content="hi",
    )
    one, whole = tmp_path / "team-bundle", tmp_path / "org-bundle"
    for out, only in ((one, ["--namespace", "team"]), (whole, [])):
        done = _cli("export", "--org", src_org, *only, "--out", str(out))
        assert done.returncode == 0, done.stderr
    await _account(ch, src_org, "dana", f"dana@{src_org}.test", active=False)
    # Deleted, still linked: on the shared deployment it signs nobody in, so the plan
    # finds no target account the bundle's fay email signs in to.
    await _account(ch, src_org, fay, email, active=False, sso=True)
    left = [Bundle.open(b).manifest["left_behind"]["rows"] for b in (one, whole)]
    assert left[0] == [] and [(r["kind"], r["n"]) for r in left[1]] == [("conversations", 1)]

    mapping = tmp_path / "map.yaml"
    rules = {"orgs": {src_org: dst_org}, "subjects": {f"{src_org}/test-suite": "drop"}}
    mapping.write_text(yaml.safe_dump(rules | {"sso_same_issuer": True}))
    audit = (
        "SELECT event_type, namespace FROM loom.audit_log WHERE org = {org:String} "
        "AND event_type LIKE 'instance.import%' ORDER BY event_type, namespace" + SEQ
    )

    async def guides() -> int:
        n = await ch.query_one(
            "SELECT count() AS n FROM loom.namespace_guides "
            "WHERE org = {org:String} AND namespace = 'dana'" + SEQ,
            params={"org": dst_org},
        )
        return int(n["n"]) if n else 0

    def imported(bundle: Path) -> str:
        dry = _cli("import", "--bundle", str(bundle), "--map", str(mapping))
        assert dry.returncode == 0, dry.stdout + dry.stderr
        digest = re.search(r"^plan (\w+)$", dry.stdout, re.M)
        assert digest, dry.stdout
        run = _cli(
            "import",
            "--bundle",
            str(bundle),
            "--map",
            str(mapping),
            "--apply",
            "--expect-plan",
            digest[1],
        )
        assert run.returncode == 0, run.stdout + run.stderr
        return dry.stdout

    plan = imported(one)
    assert "namespace " + src_org + "/dana → create " + dst_org + "/dana (account, claim) " in plan
    assert "(its row only" in plan
    assert dst.get("team", "deploys")["found"] and not dst.get("dana", "standup")["found"]
    assert await guides() == 0  # comes with dana's content
    rows = [tuple(r.values()) for r in await ch.query_all(audit, params={"org": dst_org})]
    assert rows == [
        ("instance.import", "dana"),
        ("instance.import", gus),
        ("instance.import", "team"),
        ("instance.import.done", "team"),
    ]
    team = dst.get("team", "deploys")["version"]

    # The source revokes gus since: a plan refuses until the target revokes gus too. Source
    # and target share this deployment, so the source's revocation is taken back before
    # that plan reads the target.
    later = tmp_path / "revoked-bundle"
    expires = datetime.now(UTC).replace(tzinfo=None) + timedelta(days=30)
    await ch.insert("loom.revoked_tokens", [{"jti": gus, "expires_at": expires, "reason": "t"}])
    done = _cli("export", "--org", src_org, "--out", str(later))
    assert done.returncode == 0, done.stderr
    assert {r["subject"] for r in Bundle.open(later).records("revoked")} == {gus}
    lapsed = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=1)
    await ch.insert("loom.revoked_tokens", [{"jti": gus, "expires_at": lapsed, "reason": "t"}])
    refused = _cli("import", "--bundle", str(later), "--map", str(mapping))
    assert refused.returncode == 1, refused.stdout + refused.stderr
    assert f"{dst_org}/{gus} still signs in" in refused.stdout, refused.stdout

    plan = imported(whole)
    assert "(its row only" not in plan
    team_line = next(ln for ln in plan.splitlines() if f"namespace {src_org}/team →" in ln)
    assert "(an earlier run finished it: skipped)" in team_line, plan
    assert dst.get("dana", "standup")["value"] == "dana's own standup note"
    assert await guides() == 1
    assert dst.get("team", "deploys")["version"] == team  # finished: left alone
    rows = [tuple(r.values()) for r in await ch.query_all(audit, params={"org": dst_org})]
    assert rows == [
        ("instance.import", "dana"),
        ("instance.import", gus),
        ("instance.import", "team"),
        ("instance.import", fay),
        ("instance.import.done", "dana"),
        ("instance.import.done", gus),
        ("instance.import.done", "team"),
        ("instance.import.done", fay),
    ]
    # fay lands with her link, and without JIT's tag: the target never finishes the
    # source's provisioning of her.
    p = {"org": dst_org, "ns": fay}
    row = await ch.query_one(
        "SELECT password_hash, contact_email, tags FROM loom.namespaces FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String}" + SEQ,
        params=p,
    )
    assert row is not None and tuple(row.values()) == ("", email, [])
    link = await ch.query_one(
        "SELECT email, linked, linked_by, hosted_domain, issuer FROM loom.sso_links FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String}" + SEQ,
        params=p,
    )
    assert link is not None
    assert tuple(link.values()) == (email, 1, "process:cli:instance", "", "https://idp.test")
    who = await resolve_identity_for_email(email)
    assert who is not None and who[1] == dst_org
