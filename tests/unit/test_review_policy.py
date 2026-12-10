"""A namespace's review rule: which stored values turn it on, which writes it judges,
who counts as a person, the order of the admission, the read a commit makes for it, and
who may change it on the registry row."""

from __future__ import annotations

import ast
import re
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.core.errors import AuthInsufficientError, OverloadedError, ValidationError
from server.identity.api.models import NamespaceRegisterInput
from server.identity.app import namespace as h
from server.identity.app.namespace_autoregister import AUTO_REGISTER_TAG
from server.memory import store
from server.memory.app import provenance
from server.memory.domain import review_policy as rp
from server.memory.domain.admission import admit
from server.memory.domain.proposal_review import reviewed_changes
from server.memory.domain.provenance import EXTRACTION_WORKER_ACTOR, pipeline_actor
from server.memory.domain.suite_gate import SuiteAnswer
from server.memory.store import pg_memory, pg_publish, review_gate
from server.memory.store.rows import identity_key
from tests.unit.test_memory_verify import _row, _token
from tests.unit.test_namespace_register_preserve import _CH, _existing

ROOT = Path(__file__).resolve().parents[2]
NOW = datetime(2026, 9, 28, 12, 0, 0)
SCOPE = ("o", "ns")
ON = {SCOPE: rp.INDEPENDENT}
OFF = {SCOPE: ""}
BOT = "process:bot"
ALICE = "human:alice"
# Every writer who is not a person: a service account, a pipeline, a command, a write
# with no identity (which is also what an unwired seam answers).
NOT_PEOPLE = [BOT, EXTRACTION_WORKER_ACTOR, "process:cli:import", ""]


def _next(head: Any, **over: Any) -> dict[str, Any]:
    return store.build_memory_version_row(head, **{"version": head.version + 1, **over})


def _heads(*heads: Any) -> dict[Any, Any]:
    return {identity_key(head): head for head in heads}


def _refused(rows: list[dict[str, Any]], heads: dict[Any, Any], writer: str, rules: Any) -> bool:
    try:
        rp.enforce_policy(rows, heads, writer=writer, rules=rules)
    except AuthInsufficientError as e:
        assert e.extra == {"reason": "review_required"}
        assert e.message == rp.REVIEW_REQUIRED
        return True
    return False


# ------------------------------------------------------------------- the stored rule


def test_an_unparseable_rule_reads_as_review_required() -> None:
    """Fails when a stored value this build does not know reads as off."""
    assert rp.rule_on("strict") and rp.served("strict") == "strict"
    assert rp.rule_on(rp.stored(rp.INDEPENDENT))
    assert not rp.rule_on(rp.stored(rp.OFF)) and not rp.rule_on(None)
    assert rp.served("") == rp.served(None) == rp.OFF
    head = _row()
    assert _refused([_next(head, value="new")], _heads(head), BOT, {SCOPE: "strict"})


def test_register_keeps_the_stored_rule_when_omitted_and_serves_off_for_a_fresh_row() -> None:
    def row(existing: dict[str, Any] | None, **kw: Any) -> dict[str, Any]:
        inp = NamespaceRegisterInput(org="o", **{"namespace": "n", "owner_email": "o@x", **kw})
        stored = None if existing is None else {"conversation_logging_enabled": False, **existing}
        return h.registry_row(inp, stored, NOW)

    assert row(None)["review_policy"] == "" and rp.served(row(None)["review_policy"]) == "off"
    assert row(None, review_policy="independent")["review_policy"] == "independent"
    held = {"review_policy": "independent"}
    assert row(held)["review_policy"] == "independent"
    assert row(held, description="other")["review_policy"] == "independent"
    assert row(held, review_policy="off")["review_policy"] == ""
    # A rule a newer build stored is carried as it is.
    assert row({"review_policy": "strict"})["review_policy"] == "strict"
    # A row written before the column holds no value and reads as off.
    assert row({})["review_policy"] == ""


def test_the_fleet_constant_names_the_migration_file() -> None:
    migrations = ROOT / "schemas" / "migrations"
    adds = re.compile(r"ADD COLUMN IF NOT EXISTS `review_policy`")
    files = [f.name for f in sorted(migrations.glob("*.sql")) if adds.search(f.read_text())]
    assert files == [f"{rp.REVIEW_POLICY_MIGRATION:03d}_namespace_review_policy.sql"]


# --------------------------------------------------------------------- who is covered


@pytest.mark.parametrize(
    "over",
    [
        {"pinned": True},
        {"recall_count": 7},
        {"expires_at": NOW + timedelta(days=3)},
        {"status": "conflicted"},
        {"status": "superseded"},
        {"tombstoned_at": NOW},
    ],
    ids=["pin", "usage count", "expiry", "conflicted mark", "supersession", "deletion"],
)
def test_a_rewrite_that_keeps_the_served_content_passes(over: dict[str, Any]) -> None:
    """Fails when the rule refuses a service account's write that brings no new content."""
    head = _row()
    assert not _refused([_next(head, **over)], _heads(head), BOT, ON)


@pytest.mark.parametrize("writer", NOT_PEOPLE)
def test_new_served_content_from_a_non_person_is_refused_without_a_permit(writer: str) -> None:
    """Fails when a writer who is not a person stores new shared content under the rule,
    or when the reviewer's exact permit no longer passes it."""
    assert not rp.is_person(writer)
    head = _row()
    revised = _next(head, value="new")
    assert _refused([revised], _heads(head), writer, ON)
    assert _refused([store.build_memory_version_row(_row(memory_key="fresh"))], {}, writer, ON)
    assert not _refused([revised], _heads(head), writer, OFF)
    assert not _refused([revised], _heads(head), ALICE, ON)
    with reviewed_changes([head], [revised]):
        assert not _refused([revised], _heads(head), writer, ON)
    # The permit is for that exact row: another value under it is refused.
    with reviewed_changes([head], [revised]):
        assert _refused([_next(head, value="other")], _heads(head), writer, ON)


def test_an_unwired_writer_seam_is_not_a_person() -> None:
    before = review_gate._writer
    review_gate.use_writer(None)
    try:
        assert review_gate.writer() == "" and not rp.is_person(review_gate.writer())
    finally:
        review_gate.use_writer(before)


def _writer_cases() -> list[tuple[str, dict[str, Any], dict[Any, Any]]]:
    """(name, row, heads): rows whose stored `actor` is a person's, as a carried-forward
    rewrite keeps the first writer's."""
    mine = _row(actor=ALICE)
    gone = _row(actor=ALICE, tombstoned_at=NOW)
    return [
        ("a revision of a person's row", _next(mine, value="revised"), _heads(mine)),
        ("a restore", _next(gone, tombstoned_at=None), _heads(gone)),
        ("a move", store.build_memory_version_row(_row(actor=ALICE, memory_key="moved")), {}),
    ]


@pytest.mark.parametrize("case", _writer_cases(), ids=lambda c: c[0])
def test_the_check_judges_the_writer_not_the_rows_actor(
    case: tuple[str, dict[str, Any], dict[Any, Any]],
) -> None:
    """Fails when the stored `actor` of the row decides: each row names a person, and
    only the writer of the request passes it."""
    _, row, heads = case
    assert row["actor"] == ALICE
    assert not _refused([row], heads, ALICE, ON)
    assert _refused([row], heads, BOT, ON)
    assert _refused([row], heads, EXTRACTION_WORKER_ACTOR, ON)


def test_a_job_queued_by_a_person_writes_as_that_person() -> None:
    """Fails when a job a person queued is judged as the worker, or one a service
    account queued as a person."""
    head = _row()
    revised = _next(head, value="new")
    with pipeline_actor(ALICE):
        assert provenance.writer_actor() == ALICE
        assert not _refused([revised], _heads(head), provenance.writer_actor(), ON)
        assert not rp.applies(provenance.writer_actor(), "-", "-")
    with pipeline_actor(BOT):
        assert _refused([revised], _heads(head), provenance.writer_actor(), ON)
        assert rp.applies(provenance.writer_actor(), "-", "-")
    # A worker's own pass names nobody.
    assert _refused([revised], _heads(head), provenance.writer_actor(), ON)


def test_a_private_scope_write_is_not_covered() -> None:
    for scope in ({"user_id": "u1"}, {"session_id": "s1"}, {"user_id": "u1", "session_id": "s1"}):
        row = store.build_memory_version_row(_row(memory_key="mine", **scope))
        assert not rp.candidate(row)
        assert not _refused([row], {}, BOT, ON)
    assert not rp.applies(BOT, "u1", "-") and not rp.applies(BOT, "-", "s1")
    assert rp.applies(BOT, "-", "-") and rp.applies("", "-", "-")


@pytest.mark.parametrize("status", ["duplicate", "proposed", "rejected", "superseded"])
def test_a_duplicate_or_proposed_row_is_not_a_candidate(status: str) -> None:
    row = store.build_memory_version_row(_row(memory_key="fresh", status=status))
    assert not rp.candidate(row)
    assert not _refused([row], {}, BOT, ON)
    # Making it served later is a candidate write.
    head = _row(memory_key="fresh", status=status)
    assert _refused([_next(head, status="active")], _heads(head), BOT, ON)


def test_a_candidate_without_a_rule_entry_is_refused() -> None:
    """Fails when a candidate whose rule nobody read is stored: 503, for new content and
    for a rewrite alike, and nothing of the batch passes."""
    head = _row()
    for row in (_next(head, value="new"), _next(head, pinned=True)):
        with pytest.raises(OverloadedError) as refused:
            rp.enforce_policy([row], _heads(head), writer=BOT, rules={})
        assert refused.value.status_code == 503
        assert refused.value.extra == {"retry_after_s": 1}
        assert refused.value.message == rp.RULE_UNREAD
    # A person's write and a batch with no candidate ask for no rule.
    rp.enforce_policy([_next(head, value="new")], _heads(head), writer=ALICE, rules={})
    rp.enforce_policy([_next(head, tombstoned_at=NOW)], _heads(head), writer=BOT, rules={})


def test_the_restore_permit_passes_rows_and_ends_with_its_block() -> None:
    head = _row()
    revised = _next(head, value="new")
    with rp.restoring():
        assert rp.restoring_now() and not rp.applies(BOT, "-", "-")
        rp.enforce_policy([revised], _heads(head), writer="", rules={})
    assert not rp.restoring_now()
    assert _refused([revised], _heads(head), "", ON)


# ------------------------------------------------------------------- the admission


def test_the_admission_checks_run_in_order() -> None:
    """Fails when the rule runs before the pending-content permit: a service account's
    activation of a pending row is refused by both, and the permit's refusal answers."""
    head = _row(status="proposed", requires_review=True)
    activated = _next(head, status="active", requires_review=0)
    with pytest.raises(PermissionError, match="independent human administrator"):
        admit([activated], _heads(head), writer=BOT, rules=ON, suite=SuiteAnswer())
    # Under the reviewer's permit both pass, and the suite check answers last.
    with reviewed_changes([head], [activated]), pytest.raises(Exception) as last:
        admit([activated], _heads(head), writer=BOT, rules=ON, suite=SuiteAnswer())
    assert last.value.status_code == 503  # type: ignore[attr-defined]
    assert "regression suites" in str(last.value)
    # The rule refuses before the suites are asked.
    served = _row()
    with pytest.raises(AuthInsufficientError, match="requires independent review"):
        admit(
            [_next(served, value="new")], _heads(served), writer=BOT, rules=ON, suite=SuiteAnswer()
        )


def _calls(tree: ast.AST, name: str) -> list[ast.Call]:
    return [
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.Call)
        and (
            (isinstance(n.func, ast.Name) and n.func.id == name)
            or (isinstance(n.func, ast.Attribute) and n.func.attr == name)
        )
    ]


def test_only_the_instance_import_enters_the_restore_permit() -> None:
    """Fails when another module enters the permit: it passes every row of its block."""
    callers = [
        str(path.relative_to(ROOT))
        for path in sorted((ROOT / "server").rglob("*.py"))
        if _calls(ast.parse(path.read_text()), "restoring")
    ]
    assert callers == ["server/cli/instance_import.py"]


def test_nothing_but_admit_calls_enforce_policy() -> None:
    callers = [
        str(path.relative_to(ROOT))
        for path in sorted((ROOT / "server").rglob("*.py"))
        if _calls(ast.parse(path.read_text()), "enforce_policy")
    ]
    assert callers == ["server/memory/domain/admission.py"]


def test_every_commit_names_its_writer_and_the_rules_read_for_it() -> None:
    """The type check reads `server`; a harness under `bench` or `scripts` that commits
    revisions is read here, where a call without the two keywords fails as it runs. A
    wrapper that passes its caller's keywords on names none of its own."""
    short = [
        f"{path.relative_to(ROOT)}:{call.lineno}"
        for folder in ("server", "bench", "scripts")
        for path in sorted((ROOT / folder).rglob("*.py"))
        for call in _calls(ast.parse(path.read_text(encoding="utf-8")), "commit_versions")
        if all(keyword.arg for keyword in call.keywords)
        and not {"writer", "rules"} <= {keyword.arg for keyword in call.keywords}
    ]
    assert short == []


def test_the_policy_modules_import_no_model_client() -> None:
    banned = ("server.llm", "server.embedding", "server.clients")
    for module in ("server/memory/domain/review_policy.py", "server/memory/store/review_gate.py"):
        tree = ast.parse((ROOT / module).read_text(encoding="utf-8"))
        imported = [
            name
            for node in ast.walk(tree)
            for name in (
                [alias.name for alias in node.names]
                if isinstance(node, ast.Import)
                else [node.module or ""]
                if isinstance(node, ast.ImportFrom)
                else []
            )
        ]
        assert imported, module
        assert not [name for name in imported if name.startswith(banned)], module


# ------------------------------------------------------------------ reading the rule


class _Namespaces:
    """A client that holds the stored rule of each namespace and records its reads."""

    def __init__(self, rules: dict[str, str], *, down: bool = False) -> None:
        self.rules, self.down = rules, down
        self.reads: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        self.reads.append((sql, dict(params or {})))
        if self.down:
            raise ConnectionError("the namespace table is unreachable")
        return [
            {"namespace": n, "review_policy": rule}
            for n, rule in self.rules.items()
            if n in params["namespaces"]
        ]


def _new(namespace: str = "ns", org: str = "o", **over: Any) -> dict[str, Any]:
    return store.build_memory_version_row(
        _row(org=org, namespace=namespace, memory_key="fresh", **over)
    )


@pytest.mark.review_gate
@pytest.mark.asyncio
async def test_the_rule_is_read_once_an_organisation_for_the_candidates_namespaces() -> None:
    """Fails when the read is skipped, repeated, unscoped or not sequential, or when a
    namespace with no row gets no entry."""
    ch = _Namespaces({"ns": "independent"})
    rows = [_new("ns"), _new("other"), _new("mine", user_id="u1"), _new("p", org="p")]
    rules = await review_gate.rules_for(rows, writer=BOT, ch=ch)  # type: ignore[arg-type]
    assert rules == {("o", "ns"): "independent", ("o", "other"): "", ("p", "p"): ""}
    assert [params for _, params in ch.reads] == [
        {"org": "o", "namespaces": ["ns", "other"], "n": 2},
        {"org": "p", "namespaces": ["p"], "n": 1},
    ]
    for sql, _ in ch.reads:
        assert "FROM loom.namespaces FINAL" in sql
        assert "org = {org:String}" in sql and "namespace IN {namespaces:Array(String)}" in sql
        assert sql.endswith("SETTINGS select_sequential_consistency = 1")


@pytest.mark.review_gate
@pytest.mark.asyncio
async def test_a_person_the_restore_permit_and_a_batch_without_candidates_read_nothing() -> None:
    ch = _Namespaces({"ns": "independent"})
    assert await review_gate.rules_for([_new()], writer=ALICE, ch=ch) == {}  # type: ignore[arg-type]
    with rp.restoring():
        assert await review_gate.rules_for([_new()], writer=BOT, ch=ch) == {}  # type: ignore[arg-type]
    private = [_new(user_id="u1"), _new(status="proposed"), _new(tombstoned_at=NOW)]
    assert await review_gate.rules_for(private, writer=BOT, ch=ch) == {}  # type: ignore[arg-type]
    assert ch.reads == []
    assert review_gate.orgs_asked([_new()], writer=ALICE) == []
    assert review_gate.orgs_asked([_new(), _new(org="p")], writer=BOT) == ["o", "p"]


@pytest.mark.review_gate
@pytest.mark.asyncio
async def test_a_rule_an_operation_already_read_is_not_read_again() -> None:
    ch = _Namespaces({"ns": "", "other": "independent"})
    with rp.known({("o", "ns"): "independent"}):
        rules = await review_gate.rules_for([_new("ns"), _new("other")], writer=BOT, ch=ch)  # type: ignore[arg-type]
        assert rules == {("o", "ns"): "independent", ("o", "other"): "independent"}
        assert [params["namespaces"] for _, params in ch.reads] == [["other"]]
    assert rp.known_rules() == {}


@pytest.mark.review_gate
@pytest.mark.asyncio
async def test_a_failed_rule_read_refuses_with_503() -> None:
    """Fails when a write by a writer who is not a person goes on without its rule."""
    ch = _Namespaces({}, down=True)
    with pytest.raises(OverloadedError) as refused:
        await review_gate.rules_for([_new()], writer=BOT, ch=ch)  # type: ignore[arg-type]
    assert refused.value.message == rp.RULE_UNREAD
    assert refused.value.extra == {"retry_after_s": 1}
    assert "unreachable" not in refused.value.message
    assert await review_gate.rules_for([_new()], writer=ALICE, ch=ch) == {}  # type: ignore[arg-type]


# ------------------------------------------------------- the Postgres commit function


class _Commit:
    """Stands in for `pg_memory`: records what `pg_publish.commit` hands the commit."""

    def __init__(self, moved: dict[tuple[str, str], int] | None = None) -> None:
        self.moved = moved
        self.order: list[str] = []
        self.kwargs: dict[str, Any] = {}
        self.committed = SimpleNamespace(admitted_held=False)

    async def policy_generations(self, org: str) -> dict[tuple[str, str], int]:
        self.order.append("generations")
        return {("", "*"): 3, (org, "*"): 5}

    async def rules_for(self, rows: Any, *, writer: str, ch: Any) -> dict[tuple[str, str], str]:
        self.order.append("rules")
        return dict(ON) if review_gate.orgs_asked(rows, writer=writer) else {}

    async def commit_versions(self, rows: Any, audits: Any, **kwargs: Any) -> SimpleNamespace:
        self.order.append("commit")
        self.kwargs = kwargs
        if self.moved is not None:
            raise pg_memory.AdmissionMoved(self.moved)
        return self.committed


@asynccontextmanager
async def _committing(
    monkeypatch: pytest.MonkeyPatch, writer: str, moved: dict[tuple[str, str], int] | None = None
) -> Any:
    fake = _Commit(moved)
    monkeypatch.setattr(pg_memory, "policy_generations", fake.policy_generations)
    monkeypatch.setattr(pg_memory, "commit_versions", fake.commit_versions)
    monkeypatch.setattr(review_gate, "rules_for", fake.rules_for)
    monkeypatch.setattr(pg_publish, "_writer", lambda: writer)
    yield fake


@pytest.mark.asyncio
async def test_a_postgres_commit_holds_the_policy_generations_from_before_the_rule_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the rule is read before the generations are taken (a rule turned on in
    between would move nothing the commit holds), or when the commit is not handed the
    writer and the rules."""
    async with _committing(monkeypatch, BOT) as fake:
        assert await pg_publish.commit([_new()]) is fake.committed
    assert fake.order == ["generations", "rules", "commit"]
    assert fake.kwargs["writer"] == BOT and fake.kwargs["rules"] == ON
    assert fake.kwargs["admission"].generations == {("", "*"): 3, ("o", "*"): 5}
    # The caller's admission keeps what it captured and is not changed in place. It holds
    # both policy scopes from before the rule read, so the commit reads no generation.
    mine = pg_memory.Admission(generations={("", "*"): 1, ("o", "*"): 2, ("o", "ns"): 9})
    async with _committing(monkeypatch, BOT) as fake:
        await pg_publish.commit([_new()], admission=mine)
    assert fake.order == ["rules", "commit"]
    assert fake.kwargs["admission"] is mine
    assert mine.generations == {("", "*"): 1, ("o", "*"): 2, ("o", "ns"): 9}
    # An admission that lacks a policy scope gains it, and keeps its own.
    partial = pg_memory.Admission(generations={("o", "*"): 2, ("o", "ns"): 9})
    async with _committing(monkeypatch, BOT) as fake:
        await pg_publish.commit([_new()], admission=partial)
    assert fake.order == ["generations", "rules", "commit"]
    assert fake.kwargs["admission"].generations == {("", "*"): 3, ("o", "*"): 2, ("o", "ns"): 9}
    assert partial.generations == {("o", "*"): 2, ("o", "ns"): 9}


@pytest.mark.asyncio
async def test_a_persons_postgres_commit_takes_no_generation_and_keeps_its_admission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with _committing(monkeypatch, ALICE) as fake:
        await pg_publish.commit([_new()])
    assert fake.order == ["rules", "commit"]
    assert fake.kwargs["admission"] is None and fake.kwargs["rules"] == {}
    assert fake.kwargs["writer"] == ALICE


@pytest.mark.asyncio
async def test_a_moved_policy_generation_the_commit_added_answers_admission_contended(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a rule changed between its read and the commit surfaces as an error
    no caller retries, or when a caller's own moved generation is swallowed."""
    async with _committing(monkeypatch, BOT, moved={("o", "*"): 6}):
        with pytest.raises(pg_memory.AdmissionContendedError, match="review policy changed"):
            await pg_publish.commit([_new()])
    mine = pg_memory.Admission(generations={("", "*"): 3, ("o", "*"): 5})
    async with _committing(monkeypatch, BOT, moved={("o", "*"): 6}):
        with pytest.raises(pg_memory.AdmissionMoved):
            await pg_publish.commit([_new()], admission=mine)
    # A namespace generation is never one the commit added.
    async with _committing(monkeypatch, BOT, moved={("o", "ns"): 6}):
        with pytest.raises(pg_memory.AdmissionMoved):
            await pg_publish.commit([_new()])


# --------------------------------------------------------------- changing the rule


def _caller(
    monkeypatch: pytest.MonkeyPatch,
    auth: Any,
    *,
    sign_in_required: bool = True,
    fleet: bool | None = True,
) -> list[int]:
    """Install the request's principal, the server's sign-in posture and the fleet view
    (None: unreadable, which `fleet_at` answers as not ready)."""
    from server.auth import context, machines
    from server.settings import settings

    asked: list[int] = []

    async def fleet_at(_ch: Any, migration: int) -> bool:
        asked.append(migration)
        return bool(fleet)

    monkeypatch.setattr(context, "current_auth", lambda: auth)
    monkeypatch.setattr(machines, "fleet_at", fleet_at)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda _self: sign_in_required)
    return asked


@pytest.mark.asyncio
@pytest.mark.parametrize("after", ["independent", ""], ids=["on", "off"])
async def test_a_service_account_cannot_change_the_policy(
    monkeypatch: pytest.MonkeyPatch, after: str
) -> None:
    _caller(monkeypatch, _token("bot", sa=True))
    with pytest.raises(AuthInsufficientError, match="Only a person can change") as refused:
        await h.admit_review_policy_change(after, None)  # type: ignore[arg-type]
    assert refused.value.status_code == 403


@pytest.mark.asyncio
@pytest.mark.parametrize("after", ["independent", ""], ids=["on", "off"])
async def test_a_signed_out_caller_cannot_change_the_policy(
    monkeypatch: pytest.MonkeyPatch, after: str
) -> None:
    _caller(monkeypatch, None)
    with pytest.raises(ValidationError, match="Sign in to change") as refused:
        await h.admit_review_policy_change(after, None)  # type: ignore[arg-type]
    assert refused.value.extra == {"reason": "signed_out"}


@pytest.mark.asyncio
async def test_turning_on_without_required_sign_in_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked = _caller(monkeypatch, _token("alice"), sign_in_required=False)
    with pytest.raises(ValidationError, match="does not require sign-in") as refused:
        await h.admit_review_policy_change("independent", None)  # type: ignore[arg-type]
    assert refused.value.extra == {"reason": "signed_out"} and asked == []
    # Turning it off needs neither required sign-in nor a ready fleet.
    assert await h.admit_review_policy_change("", None) == ALICE  # type: ignore[arg-type]
    assert asked == []


@pytest.mark.asyncio
@pytest.mark.parametrize("fleet", [False, None], ids=["a replica below", "no fleet view"])
async def test_turning_the_policy_on_waits_for_the_fleet(
    monkeypatch: pytest.MonkeyPatch, fleet: bool | None
) -> None:
    """Fails when the rule turns on while a live replica would store what it refuses."""
    asked = _caller(monkeypatch, _token("alice"), fleet=fleet)
    with pytest.raises(OverloadedError, match="not every replica enforces") as refused:
        await h.admit_review_policy_change("independent", None)  # type: ignore[arg-type]
    assert refused.value.extra == {"retry_after_s": 30}
    assert asked == [rp.REVIEW_POLICY_MIGRATION]


@pytest.mark.asyncio
async def test_a_person_on_a_ready_fleet_turns_the_policy_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.observability.budget_shape import current_budget_shape, note_budget_shape

    asked = _caller(monkeypatch, _token("alice"))
    note_budget_shape("")
    assert await h.admit_review_policy_change("independent", None) == ALICE  # type: ignore[arg-type]
    assert asked == [rp.REVIEW_POLICY_MIGRATION]
    assert current_budget_shape() == "review_policy"
    note_budget_shape("")


class _Registry(_CH):
    """The registry row's store, noting each insert and the settings it was sent with."""

    def __init__(self, stored: dict[str, Any], order: list[Any]) -> None:
        super().__init__(stored)
        self.order = order

    async def insert(self, table: str, rows: list[dict[str, Any]], settings: Any = None) -> None:
        self.order.append(("insert", table, rows[0]["review_policy"], settings))


@pytest.mark.asyncio
async def test_a_turn_on_whose_audit_row_is_not_written_still_moves_the_policy_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a failed audit write ends the register after the rule is stored and
    before the organisation's policy generation moves (a Postgres commit that read the
    rule off would stay admissible), or when the generation moves before the rule is
    stored (a commit could then hold the new generation and still read the rule off)."""
    from server.observability import audit

    order: list[Any] = []
    ch = _Registry(_existing(owner_email="o@x", tags=[AUTO_REGISTER_TAG]), order)

    async def admitted(after: str, _ch: Any) -> str:
        return ALICE

    async def unwritten(*_a: Any, **_k: Any) -> str:
        order.append("audit")
        raise ConnectionError("the audit log does not answer")

    async def changed(org: str, *_a: Any, **_k: Any) -> None:
        order.append(("generation", org))

    monkeypatch.setattr(h, "get_client", lambda: ch)
    monkeypatch.setattr(h, "resolve_subject", lambda *_a, **_k: "o@x")
    monkeypatch.setattr(h, "admit_review_policy_change", admitted)
    monkeypatch.setattr(audit, "emit_strict", unwritten)
    monkeypatch.setattr(h.grant_cache, "changed", changed)
    out = await h.handle_namespace_register(
        NamespaceRegisterInput(
            org="o",
            namespace="n",
            owner_email="o@x",
            tags=[AUTO_REGISTER_TAG],
            review_policy="independent",
        )
    )
    assert out.review_policy == "independent"
    committed = {"async_insert": 0, "wait_for_async_insert": 1}
    assert order == [
        ("insert", "loom.namespaces", "independent", committed),
        "audit",
        ("generation", "o"),
    ]


# ------------------------------------------- what a covered memory.set is stored as


def test_the_write_tool_description_names_the_rule() -> None:
    """Fails when the write tool of the core, coding or atomic listing stops saying
    that, where a namespace requires review, a service account's write waits as a
    proposal and is not recalled: the agent's next recall does not return it."""
    from server.transport.mcp_descriptions import (
        ATOMIC_TOOL_DESCRIPTIONS,
        CODING_TOOL_DESCRIPTIONS,
        TOOL_DESCRIPTIONS,
    )

    sentence = (
        " Where a namespace requires independent review, a service account's write is "
        "stored as a proposal and is not recalled until an admin accepts it."
    )
    for texts in (TOOL_DESCRIPTIONS, CODING_TOOL_DESCRIPTIONS, ATOMIC_TOOL_DESCRIPTIONS):
        assert texts["memory.set"].count(sentence) == 1


def test_the_guide_tool_description_names_the_rule() -> None:
    """Fails when the guide tool stops saying that a service account's save is refused
    where the namespace requires review, or the conflict tool that a person settles a
    conflict between shared rows: the agent would retry a call that cannot land."""
    from server.transport.mcp_descriptions import TOOL_DESCRIPTIONS

    guide = (
        " Where the namespace requires independent review, a person saves the guide: a "
        "service account's save is refused."
    )
    assert TOOL_DESCRIPTIONS["namespace.guide_set"].count(guide) == 1
    settle = (
        " Where the namespace requires independent review, a person settles a conflict "
        "between shared rows."
    )
    assert TOOL_DESCRIPTIONS["conflicts.resolve"].count(settle) == 1


def test_the_refusal_over_a_fact_names_a_registered_op() -> None:
    """Fails when the refusal sends a writer to an op that is not registered."""
    from server.operations.registry import ALL_OPERATIONS

    named = re.findall(r"`([a-z_.]+)`", rp.SET_OVER_FACT)
    assert named == ["knowledge.corrections.open"]
    assert set(named) <= {op.name for op in ALL_OPERATIONS}


def test_the_advisory_line_begins_with_its_code() -> None:
    """A client matches the line by its code. Fails when the line no longer begins
    `review_required: `, or names another reason than the commit check's."""
    code, _, text = rp.SET_ADVISORY.partition(": ")
    assert code == "review_required"
    assert text.startswith("This namespace requires independent review")


def test_only_a_dry_run_honours_the_judging_permit() -> None:
    """Inside the permit a dry run is judged as a person's write and a write that
    stores a row is still decided by the rule. Fails when the permit lets a service
    account store a served row, or when it outlives its block."""
    for writer in NOT_PEOPLE:
        assert rp.decides(writer, "-", "-", dry_run=True)
        with rp.judging():
            assert not rp.decides(writer, "-", "-", dry_run=True)
            assert rp.decides(writer, "-", "-", dry_run=False)
        assert rp.decides(writer, "-", "-", dry_run=True)
    # What the rule never covers stays uncovered, inside the permit and outside it.
    assert not rp.decides(ALICE, "-", "-", dry_run=False)
    assert not rp.decides(BOT, "u1", "-", dry_run=False)
    assert not rp.decides(BOT, "-", "s1", dry_run=False)
    with rp.restoring():
        assert not rp.decides(BOT, "-", "-", dry_run=False)


def test_only_the_plans_dry_run_enters_the_judging_permit() -> None:
    """Fails when another module enters the permit: its dry runs would skip the rule."""
    callers = [
        str(path.relative_to(ROOT))
        for path in sorted((ROOT / "server").rglob("*.py"))
        if _calls(ast.parse(path.read_text()), "judging")
    ]
    assert callers == ["server/knowledge/app/correction_plan.py"]


def test_a_write_that_replaces_a_row_is_never_stored_as_a_proposal() -> None:
    """A move retires its source for the row it writes. Fails when the rule decides
    that write, which would leave a proposal and nothing served, or when the permit
    outlives its block."""
    for writer in NOT_PEOPLE:
        with rp.replacing():
            assert not rp.decides(writer, "-", "-", dry_run=False)
            assert not rp.decides(writer, "-", "-", dry_run=True)
            # The commit check still covers the write.
            assert rp.applies(writer, "-", "-")
        assert rp.decides(writer, "-", "-", dry_run=False)


def test_only_a_move_enters_the_replacing_permit() -> None:
    """Fails when another module enters the permit: its writes would be refused at the
    commit where the rule stores a proposal."""
    callers = [
        str(path.relative_to(ROOT))
        for path in sorted((ROOT / "server").rglob("*.py"))
        if _calls(ast.parse(path.read_text()), "replacing")
    ]
    assert callers == ["server/memory/app/move.py"]


@pytest.mark.parametrize(
    ("rule", "status", "restated", "proposal"),
    [
        (rp.INDEPENDENT, None, False, True),  # a new key
        (rp.INDEPENDENT, "active", False, True),  # a changed value: refused over the fact
        (rp.INDEPENDENT, "active", True, False),  # a restatement of the served row
        (rp.INDEPENDENT, "conflicted", True, False),
        # A duplicate serves nothing and its key holds it as a fact: as a proposal the
        # restatement would be refused over that fact.
        (rp.INDEPENDENT, "duplicate", True, False),
        (rp.INDEPENDENT, "duplicate", False, True),
        (rp.INDEPENDENT, "proposed", True, True),  # a restatement of a pending proposal
        (rp.INDEPENDENT, "superseded", True, True),
        ("a word this build does not know", None, False, True),
        ("", None, False, False),  # the rule off
        ("", "active", False, False),
    ],
)
def test_under_the_rule_every_write_but_a_restatement_of_the_served_row_is_a_proposal(
    rule: str, status: str | None, restated: bool, proposal: bool
) -> None:
    """Fails when a restatement of a proposal or of a superseded row is stored as
    served, when a restatement of the fact its key holds becomes a proposal, or when an
    unparseable rule stores a served row."""
    existing = None if status is None else _row(status=status)
    assert rp.proposes(rule, existing, restated) is proposal


def test_a_restatement_of_a_retired_row_is_a_proposal() -> None:
    """Fails when the same bytes over a deleted row count as served content."""
    assert rp.proposes(rp.INDEPENDENT, _row(tombstoned_at=NOW), True) is True


@pytest.mark.asyncio
async def test_a_covered_writers_own_proposal_reads_no_rule(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a set that sends `proposed` itself reads the rule: its row is never a
    candidate of the commit check, so the read would decide nothing. A covered set
    that does not send it reads the rule once and continues as a proposal."""
    from types import SimpleNamespace

    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import write

    read: list[tuple[str, ...]] = []

    async def _rule(_ch: Any, org: str, namespaces: Any) -> dict[str, str]:
        read.append((org, *namespaces))
        return dict.fromkeys(namespaces, rp.INDEPENDENT)

    monkeypatch.setattr(review_gate, "_writer", lambda: BOT)
    monkeypatch.setattr(review_gate, "read", _rule)
    sent = MemorySetInput(org="o", namespace="ns", agent="a", memory_key="k", value="v")
    w: Any = SimpleNamespace(
        input=sent.model_copy(update={"proposed": True}), existing=None, restated=False
    )
    assert await write._review_outcome(w, None) == (False, {})
    assert read == []
    w.input = sent
    assert await write._review_outcome(w, None) == (True, ON)
    assert w.input.proposed is True
    assert read == [("o", "ns")]


# --------------------------------------------- what a covered batch does per entry


def test_review_required_is_a_refused_verdict() -> None:
    """Fails when a reader of the refused verdicts (the two extraction paths and the
    import) would report an entry the rule skipped as written."""
    from server.memory.api import models_bulk

    assert models_bulk.REVIEW_REQUIRED == "review_required"
    assert models_bulk.REVIEW_REQUIRED in models_bulk.REFUSED
    skipped = models_bulk._BulkSetResult(
        memory_key="facts/held", version=0, conflict_verdict=models_bulk.REVIEW_REQUIRED
    )
    assert [f.model_dump() for f in models_bulk.refused_facts([skipped])] == [
        {"memory_key": "facts/held", "verdict": "review_required"}
    ]


def test_the_import_names_a_reason_for_every_refused_verdict() -> None:
    """Fails when a verdict of `REFUSED` has no reason: the import would raise on the
    first entry a bulk write refuses with it."""
    from typing import get_args

    from server.memory.api.models_bulk import (
        REFUSED,
        REJECTED_BEFORE,
        REVIEW_REQUIRED,
        _BulkSetResult,
    )
    from server.memory.app import memory_import
    from server.memory.domain.memory_import import Reason

    # rejected_before refuses only a session capture held for review, which no import is.
    assert set(memory_import._CHECK_OF) == set(REFUSED) - {REJECTED_BEFORE}
    assert set(memory_import._CHECK_OF.values()) <= set(get_args(Reason))
    skipped = _BulkSetResult(memory_key="k", version=0, conflict_verdict=REVIEW_REQUIRED)
    assert memory_import._entry_outcome("k", skipped, None) == ("refused", "review_required", "")
    stored = _BulkSetResult(memory_key="k", version=7, conflict_verdict="conflict")
    assert memory_import._entry_outcome("k", stored, None, proposed=True) == (
        "written",
        "proposed",
        "",
    )
    assert memory_import._entry_outcome("k", stored, None) == ("written", "conflicted", "")


async def _batch(monkeypatch: pytest.MonkeyPatch, state: Any, *keys: str) -> Any:
    """`state` after the entries of `keys` are built over an empty store."""
    from server.memory.api.models_bulk import MemoryBulkSetInput
    from server.memory.app import blacklist_guard
    from server.memory.app.bulk_rows import _bulk_build_rows

    async def no_match(**_kw: Any) -> None:
        return None

    monkeypatch.setattr(blacklist_guard, "find_match", no_match)
    entries = [{"memory_key": key, "value": f"the value of {key}"} for key in keys]
    inp = MemoryBulkSetInput(org="o", namespace="ns", agent="a", entries=entries)
    await _bulk_build_rows(inp, state, {})
    return inp


@pytest.mark.asyncio
async def test_a_held_key_entry_builds_no_row(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when an entry over a key that holds a fact builds a row or queues an
    embedding, or when the entry beside it is not built."""
    from server.memory.app.bulk_rows import _BulkWriteState

    state = _BulkWriteState(now_utc=NOW, review=True, fact_keys={"facts/held"})
    await _batch(monkeypatch, state, "facts/held", "facts/new", "facts/held")
    assert [(r.memory_key, bool(r.version), r.conflict_verdict) for r in state.results] == [
        ("facts/held", False, "review_required"),
        ("facts/new", True, ""),
        ("facts/held", False, "review_required"),
    ]
    assert state.skipped_review_required == ["facts/held", "facts/held"]
    assert [r["memory_key"] for r in state.memory_rows] == ["facts/new"]
    assert [state.memory_rows[i]["memory_key"] for i, *_ in state.pending] == ["facts/new"]
    assert (state.n_created, state.n_updated) == (1, 0)


@pytest.mark.suite_gate
@pytest.mark.asyncio
@pytest.mark.parametrize("review", [True, False])
async def test_a_covered_batch_asks_no_required_suite(review: bool) -> None:
    """Fails when a batch the rule stores as proposals reads which entries a required
    suite holds: a proposal is not served, and a held entry would be dropped where
    memory.set stores it for an admin. A batch the rule does not decide still asks."""
    from server.memory.api.models_bulk import MemoryBulkSetInput
    from server.memory.app import bulk_set
    from server.memory.app.bulk_rows import _BulkWriteState
    from server.memory.store import suite_gate as suite_reads

    asked: list[tuple[str, str]] = []

    async def _suites(org: str, namespace: str, pairs: Any, _ch: Any) -> SuiteAnswer:
        asked.extend((namespace, key) for key, _sha in pairs)
        return SuiteAnswer(answered=frozenset((org, namespace, k, sha) for k, sha in pairs))

    entries = [{"memory_key": "facts/new", "value": "v"}]
    inp = MemoryBulkSetInput(org="o", namespace="ns", agent="a", entries=entries)
    state = _BulkWriteState(now_utc=NOW, review=review)
    before = suite_reads._reader
    suite_reads.use_reader(_suites)
    try:
        await bulk_set._bulk_suite_holds(None, inp, state)
    finally:
        suite_reads.use_reader(before)
    assert asked == ([] if review else [("ns", "facts/new")])
    assert state.checks_held == {}


def test_a_covered_batch_lands_as_proposals_but_for_a_duplicate() -> None:
    """Fails when a row of a covered batch, or its embedding row, lands served, or when
    a duplicate verdict is stored as a proposal."""
    from server.memory.app.bulk_verdicts import BulkVerdictPlan, stamp_proposals

    plan = BulkVerdictPlan()
    plan.memory_rows = [
        {"memory_key": "a", "status": "active", "requires_review": 0},
        {"memory_key": "b", "status": "duplicate", "requires_review": 0},
    ]
    plan.embedding_rows = [{"memory_key": "a", "status": "active"}, {"status": "duplicate"}]
    stamp_proposals(plan)
    assert [(r["status"], r["requires_review"]) for r in plan.memory_rows] == [
        ("proposed", 1),
        ("duplicate", 0),
    ]
    assert [r["status"] for r in plan.embedding_rows] == ["proposed", "duplicate"]


def test_a_covered_batch_holds_a_substitution_as_a_conflict_mark() -> None:
    """Fails when a proposal keeps a substitution that would retire the fact it
    replaces, or does not record that fact as the row it contradicts."""
    from types import SimpleNamespace

    from server.memory.app.bulk_verdicts import BulkVerdictPlan, stamp_proposals

    plan = BulkVerdictPlan()
    fact = SimpleNamespace(memory_id="fact-1")
    row = {"memory_id": "new-1", "memory_key": "a", "status": "active", "requires_review": 0}
    plan.memory_rows = [row]
    plan.add_refine(row, "a", [fact])
    plan.conflict_marks = [("new-0", ["fact-0"])]
    assert stamp_proposals(plan) == {"a": [fact]}
    assert plan.refines == []
    assert plan.conflict_marks == [("new-0", ["fact-0"]), ("new-1", ["fact-1"])]


class _NoRead:
    """A client that fails the test on any statement."""

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"the pass issued a statement ({name})")


@pytest.mark.asyncio
async def test_a_batch_inside_the_restore_permit_takes_no_review_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a batch inside the restore permit, a person's batch, a private-scope
    batch or a strict append reads the rule or the held keys, or builds proposals."""
    from server.memory.api.models_bulk import MemoryBulkSetInput
    from server.memory.app import bulk_set
    from server.memory.app.bulk_rows import _BulkWriteState

    def _input(**scope: str) -> MemoryBulkSetInput:
        entries = [{"memory_key": "facts/new", "value": "v"}]
        return MemoryBulkSetInput(org="o", namespace="ns", agent="a", entries=entries, **scope)

    monkeypatch.setattr(review_gate, "_writer", lambda: BOT)
    with rp.restoring():
        state = _BulkWriteState(now_utc=NOW)
        assert await bulk_set._bulk_review(_NoRead(), _input(), state) == {}
        await _batch(monkeypatch, state, "facts/new")
    assert not state.review and not state.fact_keys
    assert [r["status"] for r in state.memory_rows] == ["active"]
    for scope in ({"user_id": "u1"}, {"session_id": "s1"}):
        state = _BulkWriteState(now_utc=NOW)
        assert await bulk_set._bulk_review(_NoRead(), _input(**scope), state) == {}
        assert not state.review
    state = _BulkWriteState(now_utc=NOW, strict_append=True)
    assert await bulk_set._bulk_review(_NoRead(), _input(), state) == {}
    monkeypatch.setattr(review_gate, "_writer", lambda: ALICE)
    state = _BulkWriteState(now_utc=NOW)
    assert await bulk_set._bulk_review(_NoRead(), _input(), state) == {}
    assert not state.review


@pytest.mark.asyncio
@pytest.mark.parametrize(("rule", "review"), [(rp.INDEPENDENT, True), ("", False)])
async def test_a_covered_batch_reads_the_rule_once_and_the_held_keys_only_under_it(
    monkeypatch: pytest.MonkeyPatch, rule: str, review: bool
) -> None:
    """Fails when a covered batch reads the held keys in a namespace with the rule off,
    does not read them with it on, or does not hand the rule to the commit check."""
    from server.memory import store as memory_repo
    from server.memory.api.models_bulk import MemoryBulkSetInput
    from server.memory.app import bulk_set
    from server.memory.app.bulk_rows import _BulkWriteState

    reads: list[tuple[str, ...]] = []

    async def _rule(_ch: Any, org: str, namespaces: Any) -> dict[str, str]:
        reads.append(("rule", org, *namespaces))
        return dict.fromkeys(namespaces, rule)

    async def _held(org: str, namespace: str, keys: Any, **_kw: Any) -> set[str]:
        reads.append(("held", org, namespace, *keys))
        return {"facts/held"}

    monkeypatch.setattr(review_gate, "_writer", lambda: BOT)
    monkeypatch.setattr(review_gate, "read", _rule)
    monkeypatch.setattr(memory_repo, "keys_holding_facts", _held)
    entries = [{"memory_key": key, "value": "v"} for key in ("facts/held", "facts/new")]
    inp = MemoryBulkSetInput(org="o", namespace="ns", agent="a", entries=entries)
    state = _BulkWriteState(now_utc=NOW)
    assert await bulk_set._bulk_review(None, inp, state) == {SCOPE: rule}
    assert state.review is review
    assert state.fact_keys == ({"facts/held"} if review else set())
    held = [("held", "o", "ns", "facts/held", "facts/new")] if review else []
    assert reads == [("rule", "o", "ns"), *held]


@pytest.mark.asyncio
async def test_no_key_reads_no_held_keys() -> None:
    """Fails when the held-keys read issues a statement for an empty key list."""
    assert await store.keys_holding_facts("o", "ns", [], ch=_NoRead()) == set()
