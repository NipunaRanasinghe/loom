"""An in-memory `loom.skills` for unit tests of the skill handlers.

    store = skill_store.install(monkeypatch)
    with acting_as(principal("writer", service_account=False)):
        out = await handle_skill_save(save_input(folder("deploy-notes")))
    assert [r["revision"] for r in store.rows] == [1]

`install` replaces the repository's statements with reads of `Skills.rows`, and the
seams of a save, a fork, a delete, a decision, a listing or a usage report that reach
other stores: the fleet gate, the namespace kinds, the namespace's claim, the role
gate, the alias directory, the namespaces the caller took up, the audit log, the
request ledger, the namespace's retention, the namespace's review rule
(`Skills.review_rule`, '' for off), the namespace's admin grants,
the run ledger and the memory store a revision's evidence is read from, and the
memory rows and the exposure ledger of a draft built from memories. The role
gate answers from the token's role claims, as
`tests/unit/test_reviewer_rule.py` does, and so does the check a fork or a save with
evidence makes of another namespace (`authz.row_in_scope`).

`ORIGINAL` is a second namespace: `Skills.original` puts a published skill there for a
fork to copy.

A removal a delete starts stays in `Skills.running` until `finish()` applies it, as
ClickHouse finishes a mutation nobody waits for.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

import server.memory.app.handlers as memory_handlers
from server.auth import aliases, authz
from server.auth.context import current_auth
from server.auth.fanout import Split
from server.core.errors import OverloadedError
from server.identity.api.models_skills import SkillFile, SkillForkInput, SkillSaveInput
from server.identity.app import (
    namespace_membership,
    skill_delete,
    skill_evidence,
    skill_from_memories,
    skill_publishers,
    skill_save,
    skill_usage,
    skills,
)
from server.identity.domain.skill_format import content_sha256
from server.identity.store import skill_fetches
from server.identity.store import skills as repo
from server.memory.app import review_routes
from server.operations.base import Role
from tests.unit.principals import NAMESPACE, ORG

# The namespace a fork copies from.
ORIGINAL = "platform"
# An administrator of the namespace who saves no revision.
OTHER_ADMIN = "second-admin@example.com"

_LIST = (
    "namespace",
    "name",
    "seq",
    "act",
    "revision",
    "content_sha256",
    "description",
    "listed",
    "actor",
    "source_class",
    "at",
)
_LINE = (
    "namespace",
    "name",
    "seq",
    "act",
    "revision",
    "content_sha256",
    "description",
    "listed",
)
_SKILL = (
    "seq",
    "act",
    "revision",
    "content_sha256",
    "description",
    "listed",
    "op_names",
    "contributors",
    "note",
    "origin",
    "actor",
    "source_class",
    "at",
)

# The defaults of the columns a row without text leaves out (128_skills.sql).
_COLUMN_DEFAULTS: dict[str, Any] = {
    "description": "",
    "listed": 1,
    "content": "",
    "files": {},
    "op_names": [],
    "contributors": [],
    "note": "",
    "origin": "",
}


class Skills:
    """The rows of `loom.skills`, and what each seam of a save or a delete was asked."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.fleet = True
        self.kinds: dict[str, str] = {}
        self.held = True
        self.claims: list[str] = []
        self.fleet_asked: list[int] = []
        # What a `namespace_scope="all_mine"` listing reads besides the addressed
        # namespace, and what its cap cut.
        self.others: list[str] = []
        self.skipped: list[str] = []
        # Of the namespaces a listing asks about, the ones the caller has not taken up.
        self.not_taken_up: list[str] = []
        # What a delete did, in order (`audit`, `insert`, `remove`), the audit rows it
        # wrote, and the removals it started: every one, and those not finished.
        self.events: list[str] = []
        self.audit: list[dict[str, Any]] = []
        self.audit_fails = False
        self.removals: list[dict[str, Any]] = []
        self.running: list[dict[str, Any]] = []
        self.removal_fails = False
        # The other subjects the alias directory ties to a subject, and whether its
        # read fails.
        self.aliases: dict[str, list[str]] = {}
        self.alias_read_fails = False
        # The request ledger's answered `skill.get` rows, what its read was asked,
        # whether it fails, and the days the namespace keeps its ledger (0: forever).
        self.ledger: list[dict[str, Any]] = []
        self.ledger_asked: list[dict[str, Any]] = []
        self.ledger_fails = False
        self.retention_days = 0
        # The namespaces whose skill rows or text a call read, in order.
        self.read: list[str] = []
        # What the read of the rows' `origin` and the read of the last deciding acts
        # were asked, in order, and whether each fails.
        self.origins_asked: list[list[tuple[str, int]]] = []
        self.origins_fail = False
        self.last_asked: list[dict[str, Any]] = []
        self.last_fails = False
        # The `(namespace, id)` pairs of the runs and the memories that exist, what each
        # evidence reader was asked (its kind, and whether the namespace's claim was
        # held), whether each fails, the namespaces `row_in_scope` was asked about, and
        # whether the claim is held now.
        self.runs: set[tuple[str, str]] = set()
        self.memories: set[tuple[str, str]] = set()
        self.evidence_reads: list[tuple[str, bool]] = []
        self.runs_fail = False
        self.memories_fail = False
        self.scopes_asked: list[str] = []
        self.claimed = False
        # The run and the memory pairs each read asked about, whether a memory read was
        # made with sequential consistency, and whether one without it is expected: a
        # usage report's is.
        self.runs_asked: list[list[tuple[str, str]]] = []
        self.memories_asked: list[list[tuple[str, str]]] = []
        self.strong_asked: list[bool] = []
        self.weak_reads = False
        # The subjects that hold a live admin grant on the namespace (one who saves
        # nothing, so a draft has someone to publish it unless a test says otherwise),
        # what each count of them was asked (the subjects it leaves out, and whether
        # the namespace's claim was held), and whether the count fails.
        self.admins: list[str] = [OTHER_ADMIN]
        self.admins_asked: list[tuple[tuple[str, ...], bool]] = []
        self.admins_fail = False
        # The namespace's stored review rule ('' is off), each read of it, and whether
        # the read fails.
        self.review_rule = ""
        self.rules_asked: list[tuple[str, str]] = []
        self.rule_fails = False
        # The memory rows a draft is built from, by namespace and key, the keys each
        # read of them asked of a namespace, whether that read fails, and the keys each
        # exposure row named of a namespace.
        self.memory_rows: dict[tuple[str, str], Any] = {}
        self.keys_asked: list[tuple[str, list[str]]] = []
        self.keys_fail = False
        self.exposed: list[tuple[str, list[str]]] = []

    def remember(
        self,
        namespace: str,
        key: str,
        value: Any,
        *,
        sensitivity: str = "",
        user_id: str = "-",
        expires_at: datetime | None = None,
    ) -> str:
        """A memory `namespace` holds under `key`, which exists as evidence; its id."""
        memory_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{namespace}/{key}"))
        self.memory_rows[(namespace, key)] = SimpleNamespace(
            memory_id=memory_id,
            memory_key=key,
            value=value,
            sensitivity=sensitivity,
            user_id=user_id,
            expires_at=expires_at,
        )
        self.memories.add((namespace, memory_id))
        return memory_id

    def add(self, name: str, seq: int, act: str, revision: int, sha: str, **fields: Any) -> None:
        """A row another call, or a later build, wrote."""
        row = {
            "org": ORG,
            "namespace": NAMESPACE,
            "name": name,
            "seq": seq,
            "act": act,
            "revision": revision,
            "content_sha256": sha,
            "description": "",
            "listed": 1,
            "content": "",
            "files": {},
            "op_names": [],
            "contributors": [],
            "note": "",
            "origin": "{}",
            "agent": "-",
            "user_id": "-",
            "session_id": "-",
            "actor": "",
            "source_class": "asserted",
            "build_commit": "",
            "at": datetime(2030, 1, 1) + timedelta(seconds=seq),
        }
        self.rows.append({**row, **fields})

    def original(
        self,
        files: Sequence[SkillFile],
        *,
        name: str = "deploy-notes",
        namespace: str = ORIGINAL,
        revision: int = 1,
        published: bool = True,
        **fields: Any,
    ) -> str:
        """A revision of a skill `namespace` holds, with its text, published unless
        told otherwise; its hash. Its `seq` follows the rows the skill has."""
        sha = content_sha256([(f.path, f.text) for f in files])
        held = [r["seq"] for r in self.rows if (r["namespace"], r["name"]) == (namespace, name)]
        seq = max(held, default=0) + 1
        text = {
            "content": next(f.text for f in files if f.path == "SKILL.md"),
            "files": {f.path: f.text for f in files if f.path != "SKILL.md"},
        }
        self.add(name, seq, "save", revision, sha, namespace=namespace, **text, **fields)
        if published:
            self.add(name, seq + 1, "publish", revision, sha, namespace=namespace)
        return sha

    def fetched(self, sha: str, ts: datetime, **fields: Any) -> None:
        """A `skill.get` the ledger holds: it answered the hash `sha` at `ts`."""
        row = {
            "org": ORG,
            "namespace": NAMESPACE,
            "ts": ts,
            "content_sha256": sha,
            "session_id": "-",
            "subject": "",
            "consumer": "user",
            "transport": "mcp",
        }
        self.ledger.append({**row, **fields})

    async def fetch_groups(
        self,
        org: str,
        namespace: str,
        since: datetime,
        published: Mapping[str, datetime],
        limit: int,
        *,
        ch: Any = None,
    ) -> list[dict[str, Any]]:
        """The ledger statement's answer over `ledger`: the rows of a hash of
        `published` from its time on, grouped, the group read last first."""
        if self.ledger_fails:
            raise RuntimeError("the ledger read failed")
        self.ledger_asked.append({"since": since, "published": dict(published), "limit": limit})
        names = ("content_sha256", "session_id", "subject", "consumer", "transport")
        groups: dict[tuple[str, ...], dict[str, Any]] = {}
        for r in self.ledger:
            sha = r["content_sha256"]
            if (r["org"], r["namespace"]) != (org, namespace) or r["ts"] < since:
                continue
            if sha not in published or r["ts"] < published[sha]:
                continue
            key = tuple(r[name] for name in names)
            start = {**dict(zip(names, key, strict=True)), "fetches": 0}
            group = groups.setdefault(key, {**start, "first_at": r["ts"], "last_at": r["ts"]})
            group["fetches"] += 1
            group["first_at"] = min(group["first_at"], r["ts"])
            group["last_at"] = max(group["last_at"], r["ts"])
        return sorted(groups.values(), key=lambda g: g["last_at"], reverse=True)[:limit]

    async def usage_acts(self, org: str, namespace: str, *, ch: Any = None) -> list[dict[str, Any]]:
        return [{c: r[c] for c in (*_LIST, "op_names")} for r in self._of(org, [namespace])]

    def _of(self, org: str, namespaces: Sequence[str]) -> list[dict[str, Any]]:
        kept = [r for r in self.rows if r["org"] == org and r["namespace"] in namespaces]
        return sorted(kept, key=lambda r: (r["namespace"], r["name"], r["seq"]))

    async def insert_rows(self, rows: list[dict[str, Any]], *, ch: Any = None) -> None:
        self.events.append("insert")
        # A column the row leaves out takes the table's default, as an insert gives it.
        self.rows.extend({**_COLUMN_DEFAULTS, **row} for row in rows)

    async def removal_unfinished(
        self, org: str, namespace: str, name: str, seq: int, *, revision: int = 0, ch: Any = None
    ) -> bool:
        asked = {"org": org, "namespace": namespace, "name": name, "seq": seq, "revision": revision}
        return any({k: r[k] for k in asked} == asked for r in self.running)

    async def remove_below(
        self,
        org: str,
        namespace: str,
        name: str,
        seq: int,
        *,
        revision: int = 0,
        acts: Sequence[str] = (),
        ch: Any = None,
    ) -> None:
        if self.removal_fails:
            raise RuntimeError("the mutation was not queued")
        self.events.append("remove")
        removal = {
            "org": org,
            "namespace": namespace,
            "name": name,
            "seq": seq,
            "revision": revision,
            "acts": tuple(acts),
        }
        self.removals.append(removal)
        self.running.append(removal)

    def finish(self) -> None:
        """Every removal started finishes: the rows it names leave."""

        def named(row: dict[str, Any], r: dict[str, Any]) -> bool:
            scope = (row["org"], row["namespace"], row["name"])
            return (
                scope == (r["org"], r["namespace"], r["name"])
                and row["seq"] < r["seq"]
                and (
                    not r["revision"]
                    or (row["revision"] == r["revision"] and row["act"] in r["acts"])
                )
            )

        self.rows = [row for row in self.rows if not any(named(row, r) for r in self.running)]
        self.running = []

    async def namespace_acts(
        self, org: str, namespaces: list[str], *, ch: Any = None
    ) -> list[dict[str, Any]]:
        return [{c: r[c] for c in _LIST} for r in self._of(org, namespaces)]

    async def last_acts_but(
        self,
        org: str,
        namespaces: list[str],
        skipped: Sequence[str],
        *,
        every: Sequence[str],
        names: Sequence[str] | None = None,
        ch: Any = None,
    ) -> list[dict[str, Any]]:
        if self.last_fails:
            raise RuntimeError("the read of the last acts failed")
        asked = {"namespaces": list(namespaces), "skipped": tuple(skipped), "every": tuple(every)}
        self.last_asked.append({**asked, "names": None if names is None else list(names)})
        rows = [r for r in self._of(org, namespaces) if names is None or r["name"] in names]
        top: dict[tuple[str, str], int] = {}
        for r in rows:
            if r["act"] not in skipped:
                skill = (r["namespace"], r["name"])
                top[skill] = max(top.get(skill, 0), r["seq"])
        last = [
            r
            for r in rows
            if r["act"] in every
            or (r["act"] not in skipped and r["seq"] == top[(r["namespace"], r["name"])])
        ]
        return [{c: r[c] for c in _LINE} for r in last]

    async def origins(
        self, org: str, namespace: str, pairs: Sequence[tuple[str, int]], *, ch: Any = None
    ) -> list[dict[str, Any]]:
        if self.origins_fail:
            raise RuntimeError("the read of the origins failed")
        self.origins_asked.append(list(pairs))
        rows = [r for r in self._of(org, [namespace]) if (r["name"], r["seq"]) in pairs]
        return [{c: r[c] for c in ("name", "seq", "origin")} for r in rows]

    async def skill_acts(
        self, org: str, namespace: str, name: str, *, ch: Any = None
    ) -> list[dict[str, Any]]:
        self.read.append(namespace)
        rows = [r for r in self._of(org, [namespace]) if r["name"] == name]
        return [{c: r[c] for c in _SKILL} for r in rows]

    async def body(
        self,
        org: str,
        namespace: str,
        name: str,
        seq: int,
        revision: int,
        content_sha256: str,
        *,
        ch: Any = None,
    ) -> dict[str, Any] | None:
        self.read.append(namespace)
        for r in self._of(org, [namespace]):
            key = (r["name"], r["seq"], r["revision"], r["content_sha256"])
            if key == (name, seq, revision, content_sha256):
                return {"content": r["content"], "files": dict(r["files"])}
        return None


def install(monkeypatch: pytest.MonkeyPatch) -> Skills:
    store = Skills()
    statements = (
        "insert_rows",
        "namespace_acts",
        "last_acts_but",
        "origins",
        "skill_acts",
        "body",
        "removal_unfinished",
        "remove_below",
        "usage_acts",
    )
    for name in statements:
        monkeypatch.setattr(repo, name, getattr(store, name))

    async def fleet_at(ch: Any, migration: int) -> bool:
        store.fleet_asked.append(migration)
        return store.fleet

    async def kind_map(org: str, *, fail_closed: bool = False) -> dict[str, str]:
        assert fail_closed, "a save must not pass on a kind it could not read"
        return store.kinds

    @asynccontextmanager
    async def holding(name: str, **_: Any) -> AsyncIterator[bool]:
        store.claims.append(name)
        store.claimed = True
        try:
            yield store.held
        finally:
            store.claimed = False

    async def admits(self: authz.CachedGate, namespace: str, role: Role) -> bool:
        return namespace in self.auth.namespaces and any(r >= role for r in self.auth.roles)

    async def row_in_scope(org: str, namespace: str, role: Role = Role.VIEWER, **_: Any) -> bool:
        auth = current_auth()
        store.scopes_asked.append(namespace)
        if auth is None:  # no auth context reads every namespace, as the gate answers
            return True
        return namespace in auth.namespaces and any(r >= role for r in auth.roles)

    async def existing_run_ids(org: str, pairs: set[tuple[str, str]]) -> set[tuple[str, str]]:
        store.runs_asked.append(sorted(pairs))
        store.evidence_reads.append(("run", store.claimed))
        if store.runs_fail:
            raise RuntimeError("the run ledger read failed")
        return set(pairs) & store.runs

    async def live_or_merged(
        org: str, pairs: Sequence[tuple[str, str]], *, strong: bool
    ) -> dict[tuple[str, str], bool]:
        assert strong or store.weak_reads, "evidence is read with sequential consistency"
        store.strong_asked.append(strong)
        store.memories_asked.append(list(pairs))
        store.evidence_reads.append(("memory", store.claimed))
        if store.memories_fail:
            raise RuntimeError("the memory head read failed")
        return {pair: pair in store.memories for pair in pairs}

    async def to_search(org: str, namespace: str, scope: str | None, **_: Any) -> Split:
        if scope != "all_mine":
            return Split([namespace], [])
        return Split([namespace, *store.others], list(store.skipped))

    async def taken_up(org: str, namespaces: Sequence[str], **_: Any) -> list[str]:
        return [ns for ns in namespaces if ns not in store.not_taken_up]

    async def emit_strict(event_type: str, **row: Any) -> str:
        if store.audit_fails:
            raise RuntimeError("the audit insert failed")
        store.events.append("audit")
        store.audit.append({"event_type": event_type, **row})
        return "hash"

    async def read_aliases(org: str, subject: str, ch: Any) -> list[str]:
        if store.alias_read_fails:
            raise RuntimeError("the alias read failed")
        return list(store.aliases.get(subject, []))

    async def retention_days(org: str, namespace: str, **_: Any) -> int:
        return store.retention_days

    async def active_admin_subjects(
        org: str, namespace: str, *, excluding: Sequence[str] = (), limit: int, ch: Any = None
    ) -> list[str]:
        store.admins_asked.append((tuple(excluding), store.claimed))
        if store.admins_fail:
            raise RuntimeError("the grants read failed")
        left_out = {subject.lower() for subject in excluding}
        return sorted(s for s in store.admins if s.lower() not in left_out)[:limit]

    async def rule_on(org: str, namespace: str) -> bool:
        store.rules_asked.append((org, namespace))
        if store.rule_fails:
            raise OverloadedError("the namespace's review rule could not be read", retry_after_s=1)
        return store.review_rule != ""

    async def rows_by_keys(org: str, namespace: str, keys: list[str]) -> list[Any]:
        store.keys_asked.append((namespace, list(keys)))
        if store.keys_fail:
            raise RuntimeError("the memory read failed")
        return [row for key in keys if (row := store.memory_rows.get((namespace, key)))]

    def record_exposure(*, operation: str, org: str, namespace: str, keys: list[str]) -> None:
        store.exposed.append((namespace, list(keys)))

    monkeypatch.setattr(memory_handlers, "rows_by_keys", rows_by_keys)
    monkeypatch.setattr(skill_from_memories, "record_exposure", record_exposure)
    monkeypatch.setattr(skill_evidence.runs, "existing_run_ids", existing_run_ids)
    monkeypatch.setattr(skill_evidence.id_liveness, "live_or_merged", live_or_merged)
    monkeypatch.setattr(skill_fetches, "fetch_groups", store.fetch_groups)
    monkeypatch.setattr(skill_usage, "namespace_retention_days", retention_days)
    monkeypatch.setattr(aliases, "read_aliases", read_aliases)
    monkeypatch.setattr(skill_delete.audit, "emit_strict", emit_strict)
    monkeypatch.setattr(skill_save.machines, "fleet_at", fleet_at)
    monkeypatch.setattr(skill_save, "get_client", lambda: None)
    monkeypatch.setattr(skill_save, "kind_map", kind_map)
    monkeypatch.setattr(skill_save.leases, "holding", holding)
    monkeypatch.setattr(authz.CachedGate, "admits", admits)
    monkeypatch.setattr(authz, "row_in_scope", row_in_scope)
    monkeypatch.setattr(skills, "namespaces_to_search", to_search)
    monkeypatch.setattr(
        skill_publishers.grants_repo, "active_admin_subjects", active_admin_subjects
    )
    monkeypatch.setattr(review_routes, "rule_on", rule_on)
    monkeypatch.setattr(namespace_membership, "taken_up", taken_up)
    return store


def folder(
    name: str = "deploy-notes", body: str = "Roll back with the last tag."
) -> list[SkillFile]:
    """A skill folder that passes the package rules: `SKILL.md` and one file beside it."""
    text = f"---\nname: {name}\ndescription: How this team deploys.\n---\n\n{body}\n"
    return [
        SkillFile(path="SKILL.md", text=text),
        SkillFile(path="reference.md", text="# Reference\n\nCall `memory.search` first.\n"),
    ]


def save_input(files: list[SkillFile], expected_revision: int = 0, **fields: Any) -> SkillSaveInput:
    return SkillSaveInput(
        org=ORG, namespace=NAMESPACE, files=files, expected_revision=expected_revision, **fields
    )


def fork_input(
    name: str = "deploy-notes", expected_revision: int = 0, **fields: Any
) -> SkillForkInput:
    """A fork of `ORIGINAL`'s skill `name` into `NAMESPACE`."""
    body = {"org": ORG, "namespace": NAMESPACE, "from_namespace": ORIGINAL, "name": name}
    return SkillForkInput(**{**body, "expected_revision": expected_revision, **fields})
