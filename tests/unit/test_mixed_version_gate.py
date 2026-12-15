"""The mixed-version gate skips cleanly where it cannot run."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from scripts.gates import mixed_version


def test_without_docker_the_gate_skips_with_exit_0(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(mixed_version.shutil, "which", lambda _name: None)
    assert mixed_version.main([]) == 0
    assert "skipped" in capsys.readouterr().out


def test_with_require_the_gate_fails_where_it_cannot_run(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(mixed_version.shutil, "which", lambda _name: None)
    assert mixed_version.main(["--require"]) == 1
    assert "cannot run" in capsys.readouterr().out


def test_without_npm_no_bundle_is_built(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "frontend").mkdir()
    (tmp_path / "frontend" / "package.json").write_text("{}")
    monkeypatch.setattr(mixed_version.shutil, "which", lambda _name: None)
    assert mixed_version.build_frontend(tmp_path) is False


def test_the_next_tree_carries_one_migration_more(tmp_path) -> None:
    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    (migrations / "029_instances.sql").write_text("SELECT 1;\n")
    (migrations / "030_shared_replica_state.sql").write_text("SELECT 1;\n")
    assert mixed_version.add_noop_migration(tmp_path) == "031_mixed_version_gate.sql"
    assert (migrations / "031_mixed_version_gate.sql").read_text().endswith("SELECT 1;\n")


@pytest.mark.parametrize("conflict", [False, True])
def test_an_isolated_container_name_is_removed_only_after_a_successful_start(
    monkeypatch: pytest.MonkeyPatch, conflict: bool
) -> None:
    import subprocess
    from types import SimpleNamespace

    calls = []
    monkeypatch.setenv("LOOM_CH_CONTAINER", "test-mixed-isolated")
    monkeypatch.setattr(mixed_version, "_free_port", lambda: 18123)
    monkeypatch.setattr(
        mixed_version.httpx, "get", lambda *a, **k: SimpleNamespace(status_code=200)
    )

    def run(cmd, **kwargs):
        calls.append(cmd)
        if conflict and cmd[:2] == ["docker", "run"]:
            raise subprocess.CalledProcessError(125, cmd)
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(mixed_version.subprocess, "run", run)
    if conflict:
        with pytest.raises(subprocess.CalledProcessError):
            with mixed_version.clickhouse(False):
                pytest.fail("a failed container start must not yield a store")
        assert len(calls) == 1
    else:
        with mixed_version.clickhouse(False) as port:
            assert port == 18123
        # `-v`: the image keeps its data in an anonymous volume the removal must take.
        assert calls[-1] == ["docker", "rm", "-f", "-v", "test-mixed-isolated"]
    assert calls[0][calls[0].index("--name") + 1] == "test-mixed-isolated"


class _Build:
    """A replica that answers every call with one body and keeps what it was sent."""

    def __init__(self, reply: dict) -> None:
        self.reply = reply
        self.calls: list[tuple[str, dict]] = []

    def call(self, _token: str, op: str, body: dict) -> dict:
        self.calls.append((op, body))
        return self.reply


@pytest.mark.parametrize(
    ("old_reply", "failures"),
    [
        # A base build with no `known_as_of`: today's row, the field named, no coverage.
        ({"found": True, "value": "by N", "ignored_args": ["known_as_of"]}, 0),
        # A base build that reads the history answers as N does.
        ({"found": True, "verdict": "value", "coverage": {"complete": True}}, 0),
        # Today's row with nothing that says the time was not applied.
        ({"found": True, "value": "by N"}, 1),
        # A verdict without the coverage block.
        ({"found": True, "value": "by N", "verdict": "value", "ignored_args": ["known_as_of"]}, 1),
    ],
)
def test_past_time_get_across_checks_what_each_build_answers(
    monkeypatch: pytest.MonkeyPatch, old_reply: dict, failures: int
) -> None:
    monkeypatch.setattr(mixed_version, "mint", lambda _org, _ns: "token")
    old = _Build(old_reply)
    new = _Build({"found": True, "verdict": "value", "coverage": {"complete": True}})
    scenario = mixed_version.Scenario(old, new, new, 0)  # type: ignore[arg-type]
    scenario.past_time_get_across()
    assert len(scenario.failures) == failures, scenario.failures
    for build in (old, new):
        ((op, body),) = build.calls
        assert op == "memory.get" and body["memory_key"] == "facts/N" and body["known_as_of"]
    blind = _Build({"found": True, "value": "by N"})
    scenario = mixed_version.Scenario(old, blind, blind, 0)  # type: ignore[arg-type]
    scenario.past_time_get_across()
    assert scenario.failures[0].startswith("N answers a read at another time")


class _Refusing(_Build):
    """A replica that refuses every call, as `Scenario.call` reports a refusal."""

    status = 422

    def call(self, _token: str, op: str, body: dict) -> dict:
        self.calls.append((op, body))
        raise AssertionError(f"{op}: {self.status} {self.reply}")


class _Absent(_Refusing):
    """A replica that has no such op."""

    status = 404


@pytest.mark.parametrize(
    ("old", "failures"),
    [
        # A base build with no `known_as_of` on these ops refuses the field by its code.
        (_Refusing({"code": "PAST_TIME_UNSUPPORTED"}), 0),
        # One that drops the field names it, and answers no coverage.
        (_Build({"found": True, "ignored_args": ["known_as_of"]}), 0),
        # A base build that reads at a time answers as N does.
        (_Build({"found": False, "coverage": {"complete": True}}), 0),
        # Today's answer with nothing that says the time was not applied, for each op.
        (_Build({"found": True}), 2),
        # A refusal for another reason is not the base build declining a time field.
        (_Refusing({"code": "FORBIDDEN"}), 2),
        # A base build with neither op answers 404, which a caller reads as no answer.
        (_Absent({"detail": "Not Found"}), 0),
        # A refusal whose text only mentions 404 is not that answer.
        (_Refusing({"code": "FORBIDDEN", "message": "skill.get: 404 ms"}), 2),
    ],
)
def test_past_time_skills_across_checks_what_each_build_answers(
    monkeypatch: pytest.MonkeyPatch, old: _Build, failures: int
) -> None:
    """Fails when the gate passes a base build that serves today's skill or guide for a
    read at a time with no sign that it did, or when N answers either op with no block."""
    monkeypatch.setattr(mixed_version, "mint", lambda _org, _ns: "token")
    old.calls.clear()
    new = _Build({"found": False, "coverage": {"complete": True}})
    scenario = mixed_version.Scenario(old, new, new, 0)  # type: ignore[arg-type]
    scenario.past_time_skills_across()
    assert len(scenario.failures) == failures, scenario.failures
    for build in (old, new):
        assert [op for op, _ in build.calls] == ["skill.get", "namespace.guide_get"]
        assert all(body["known_as_of"] for _, body in build.calls)
    blind = _Build({"found": True})
    scenario = mixed_version.Scenario(old, blind, blind, 0)  # type: ignore[arg-type]
    scenario.past_time_skills_across()
    assert scenario.failures[0] == "N answers skill.get with known_as_of with a coverage block"


@pytest.mark.parametrize(
    ("old", "failures"),
    [
        # A base build with no `known_as_of` on these ops refuses the field by its code.
        (_Refusing({"code": "PAST_TIME_UNSUPPORTED"}), 0),
        # One that drops the field names it, and answers no block.
        (_Build({"found": True, "ignored_args": ["known_as_of"]}), 0),
        # A base build that reads at a time answers as N does.
        (_Build({"history_coverage": {"complete": True}, "coverage": {"complete": True}}), 0),
        # Today's document: its `coverage` says how much text came back, not what time.
        (_Build({"found": True, "coverage": {"complete": True}}), 1),
        # Today's answer with nothing that says the time was not applied, for each op.
        (_Build({"found": True}), 2),
        # A refusal for another reason is not the base build declining a time field.
        (_Refusing({"code": "FORBIDDEN"}), 2),
    ],
)
def test_past_time_documents_across_checks_what_each_build_answers(
    monkeypatch: pytest.MonkeyPatch, old: _Build, failures: int
) -> None:
    """Fails when the gate passes a base build that serves today's document or today's
    hits for a read at a time with no sign that it did, or when N answers either op
    with no block."""
    monkeypatch.setattr(mixed_version, "mint", lambda _org, _ns: "token")
    old.calls.clear()
    new = _Build({"history_coverage": {"complete": True}, "coverage": {"complete": True}})
    scenario = mixed_version.Scenario(old, new, new, 0)  # type: ignore[arg-type]
    scenario.past_time_documents_across()
    assert len(scenario.failures) == failures, scenario.failures
    for build in (old, new):
        assert [op for op, _ in build.calls] == ["knowledge.get", "knowledge.search"]
        assert all(body["known_as_of"] for _, body in build.calls)
    blind = _Build({"found": True, "coverage": {"complete": True}})
    scenario = mixed_version.Scenario(old, blind, blind, 0)  # type: ignore[arg-type]
    scenario.past_time_documents_across()
    assert scenario.failures[0] == (
        "N answers knowledge.get with known_as_of with a history_coverage block"
    )


_RESTORED_SINCE = {
    "found": True,
    "restored_since": True,
    "history_coverage": {"gaps": [{"kind": "documents", "reason": "not_recorded", "count": 1}]},
}


@pytest.mark.parametrize(
    ("old", "read", "failures"),
    [
        # A base build whose record keeps no delete time: N marks the document.
        (_Build({"restored": True}), _RESTORED_SINCE, 0),
        # A base build whose record keeps it: N reads the document as deleted then.
        (_Build({"restored": True}), {"found": False, "history_coverage": {"gaps": []}}, 0),
        # The document served as live then, with nothing that says it may not have been.
        (_Build({"restored": True}), {"found": True, "history_coverage": {"gaps": []}}, 1),
        # The mark without the gap, and the gap without the mark.
        (_Build({"restored": True}), {**_RESTORED_SINCE, "history_coverage": {"gaps": []}}, 1),
        (_Build({"restored": True}), {**_RESTORED_SINCE, "restored_since": False}, 1),
        # A base build that restores nothing leaves nothing to read.
        (_Build({"restored": False, "reason": "not_restorable"}), _RESTORED_SINCE, 1),
        (_Refusing({"code": "BACKEND_UNAVAILABLE"}), _RESTORED_SINCE, 1),
        # A base build with no such op answers 404: no restore, no record.
        (_Absent({"detail": "Not Found"}), _RESTORED_SINCE, 0),
    ],
)
def test_a_restore_by_the_base_build_is_read_on_n_at_a_time_before_it(
    monkeypatch: pytest.MonkeyPatch, old: _Build, read: dict, failures: int
) -> None:
    """Fails when the gate passes N serving, at a time between a delete and the base
    build's restore, the document as live with no mark and no gap, or passes a base
    build that did not restore it."""
    monkeypatch.setattr(mixed_version, "mint", lambda _org, _ns: "token")
    monkeypatch.setattr(mixed_version.time, "sleep", lambda _s: None)
    monkeypatch.setattr(mixed_version, "LINK_WAIT_S", 0.0)
    old.calls.clear()
    new = _Build(read)
    scenario = mixed_version.Scenario(old, new, new, 0)  # type: ignore[arg-type]
    scenario.base_restore_read_at_a_time()
    assert len(scenario.failures) == failures, scenario.failures
    assert [op for op, _ in old.calls] == ["knowledge.restore"]
    written, reads = new.calls[:2], new.calls[2:]
    assert [op for op, _ in written] == ["knowledge.add", "knowledge.delete"]
    restored = isinstance(old.reply.get("restored"), bool) and old.reply["restored"]
    assert bool(reads) is restored
    for op, body in reads:
        assert op == "knowledge.get" and body["source_uri"] == old.calls[0][1]["source_uri"]
        # The time asked lies between the delete and the restore.
        assert body["known_as_of"] and "known_as_of" not in old.calls[0][1]


def _time_field(body: dict) -> str:
    return "known_as_of" if "known_as_of" in body else "as_of"


def _date_filter(op: str, body: dict) -> bool:
    """Whether a build with no search at another time reads the field as a date filter."""
    return _time_field(body) == "as_of" and op != "search.query"


def _names_the_field(op: str, body: dict) -> dict:
    """A build with no time-field refusal: it names a field it has no argument for."""
    return {"results": []} if _date_filter(op, body) else {"ignored_args": [_time_field(body)]}


def _refuses_the_field(op: str, body: dict) -> dict:
    if _date_filter(op, body):
        return {"results": []}
    raise AssertionError(f"{op}: 422 PAST_TIME_UNSUPPORTED")


def _drops_the_field(_op: str, _body: dict) -> dict:
    return {"results": []}


def _refuses_for_another_reason(op: str, _body: dict) -> dict:
    raise AssertionError(f"{op}: 422 BAD_CONFIG")


@pytest.mark.parametrize(
    ("old_answer", "failures"),
    [
        pytest.param(_names_the_field, 0, id="named-in-ignored-args"),
        pytest.param(_refuses_the_field, 0, id="refused-as-a-time-field"),
        pytest.param(lambda _op, _body: {"coverage": {"complete": True}}, 0, id="answers-as-N"),
        # Today's rows for `known_as_of` on the three ops and for `as_of` on
        # search.query, with nothing that says the time was not applied.
        pytest.param(_drops_the_field, 4, id="dropped-silently"),
        pytest.param(_refuses_for_another_reason, 6, id="refused-for-another-reason"),
    ],
)
def test_past_time_search_across_checks_what_each_build_answers(
    monkeypatch: pytest.MonkeyPatch, old_answer, failures: int
) -> None:
    """Fails when a base build that serves today's rows for a time field it has no
    argument for passes without naming the field, or when one that names it fails."""
    monkeypatch.setattr(mixed_version, "mint", lambda _org, _ns: "token")

    class _Old:
        def call(self, _token: str, op: str, body: dict) -> dict:
            return dict(old_answer(op, body))

    new = _Build({"coverage": {"complete": True}})
    scenario = mixed_version.Scenario(_Old(), new, new, 0)  # type: ignore[arg-type]
    scenario.past_time_search_across()
    assert len(scenario.failures) == failures, scenario.failures
    assert [(op, _time_field(body)) for op, body in new.calls] == [
        (op, field)
        for op in ("memory.search", "memory.ask", "search.query")
        for field in ("known_as_of", "as_of")
    ]


@pytest.mark.parametrize(
    ("answers", "failures"),
    [
        pytest.param(
            {"N-1": {"results": [], "ignored_args": ["live_sources"]}, "N": "live"}, 0, id="older"
        ),
        pytest.param({"N-1": "live", "N": "live"}, 0, id="both-know-the-field"),
        pytest.param({"N-1": {"results": []}, "N": "live"}, 1, id="silent"),
        pytest.param({"N-1": None, "N": "live"}, 1, id="refused"),
        pytest.param({"N-1": "live", "N": {"live": {"sources": []}}}, 1, id="no-outcome"),
    ],
)
def test_each_build_answers_a_live_selection_or_names_it_in_ignored_args(
    answers: dict[str, object], failures: int
) -> None:
    """Fails when a build that drops the field silently, refuses the request or answers
    no outcome for the named source passes the gate."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(answers)  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    bodies = []

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        bodies.append((op, body))
        answer = answers[build]
        if answer is None:
            raise AssertionError(f"{build} {op}: 422")
        if answer == "live":
            outcome = {**body["live_sources"][0], "status": "unavailable", "hits": 0}  # type: ignore[index]
            return {"results": [], "live": {"results": [], "sources": [outcome]}}
        return dict(answer)  # type: ignore[call-overload]

    scenario.call = call  # type: ignore[method-assign]
    scenario.live_selection_across()
    assert len(scenario.failures) == failures
    assert {op for op, _ in bodies} == {"knowledge.search"}
    assert all(
        body["live_sources"] == [{"namespace": "mixed", "name": "absent"}] for _, body in bodies
    )


_SCORED = {"source_uri": "gate://order-recent", "source": "knowledge", "score": 0.4}
_UNSCORED = {"source_uri": "gate://order-recent", "source": "knowledge_recent", "score": 0}


@pytest.mark.parametrize(
    ("answers", "failures"),
    [
        pytest.param(
            {"N-1": {"results": [_SCORED], "ignored_args": ["order"]}, "N": "recent"},
            0,
            id="older",
        ),
        pytest.param({"N-1": "recent", "N": "recent"}, 0, id="both-know-the-field"),
        pytest.param({"N-1": {"results": [_SCORED]}, "N": "recent"}, 1, id="silent"),
        pytest.param({"N-1": None, "N": "recent"}, 1, id="refused"),
        pytest.param({"N-1": "recent", "N": {"results": []}}, 1, id="no-hit"),
        pytest.param(
            {"N-1": "recent", "N": {"results": [_UNSCORED, _UNSCORED]}}, 1, id="one-document-twice"
        ),
    ],
)
def test_each_build_orders_a_search_by_date_or_names_order_in_ignored_args(
    answers: dict[str, object], failures: int
) -> None:
    """Fails when a build that drops `order` silently, refuses the request, answers no
    unscored hit for the written document or answers it twice passes the gate."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(answers)  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    calls = []

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        calls.append((build, op, body))
        if op == "knowledge.add":
            return {"source_uri": body["source_uri"]}
        answer = answers[build]
        if answer is None:
            raise AssertionError(f"{build} {op}: 422")
        return {"results": [_UNSCORED]} if answer == "recent" else dict(answer)  # type: ignore[call-overload]

    scenario.call = call  # type: ignore[method-assign]
    scenario.search_by_date_across()
    assert len(scenario.failures) == failures
    assert [(build, op) for build, op, _ in calls] == [
        ("N", "knowledge.add"),
        ("N-1", "knowledge.search"),
        ("N", "knowledge.search"),
    ]
    assert calls[0][2]["source_uri"] == "gate://order-recent"
    assert all(
        (body["search_mode"], body["order"]) == ("lexical", "recent") for _, _, body in calls[1:]
    )


def test_a_document_n_does_not_answer_for_fails_the_gate_though_it_landed() -> None:
    """N does not answer `knowledge.add` in time and the document lands: fails when
    both builds serving it lets the gate pass."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(("N-1", "N"))  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        if op == "knowledge.add":
            raise AssertionError(f"{build} {op}: no answer in 60 s")
        return {"results": [_UNSCORED]}

    scenario.call = call  # type: ignore[method-assign]
    scenario.search_by_date_across()
    assert scenario.failures == ["N answers knowledge.add"]


_NEWER = {"source_uri": "gate://cursor-newer", "source": "knowledge_recent"}
_OLDER = {"source_uri": "gate://cursor-older", "source": "knowledge_recent"}


@pytest.mark.parametrize(
    ("answers", "failures"),
    [
        pytest.param(
            {"N-1": {"results": [_NEWER], "ignored_args": ["cursor"]}, "N": "next"}, 0, id="older"
        ),
        pytest.param({"N-1": "next", "N": "next"}, 0, id="both-know-the-field"),
        pytest.param({"N-1": {"results": [_NEWER]}, "N": "next"}, 1, id="first-page-again"),
        pytest.param({"N-1": None, "N": "next"}, 1, id="refused"),
        pytest.param({"N-1": "next", "N": {"results": [_OLDER, _NEWER]}}, 1, id="repeats"),
        pytest.param({"N-1": "next", "N": {"results": []}}, 1, id="skips"),
    ],
)
def test_each_build_continues_after_a_cursor_or_names_cursor_in_ignored_args(
    answers: dict[str, object], failures: int
) -> None:
    """Fails when a build that answers the first page again in silence, refuses the
    cursor, repeats the newer document or skips the older one passes the gate."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(answers)  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    calls = []

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        calls.append((build, op, body))
        if op == "knowledge.add":
            return {"source_uri": body["source_uri"]}
        if "cursor" not in body:
            return {"results": [_NEWER], "next_cursor": "position"}
        answer = answers[build]
        if answer is None:
            raise AssertionError(f"{build} {op}: 422")
        return {"results": [_OLDER]} if answer == "next" else dict(answer)  # type: ignore[call-overload]

    scenario.call = call  # type: ignore[method-assign]
    scenario.search_cursor_across()
    assert len(scenario.failures) == failures
    assert [(build, op) for build, op, _ in calls] == [
        ("N", "knowledge.add"),
        ("N", "knowledge.add"),
        ("N", "knowledge.search"),
        ("N-1", "knowledge.search"),
        ("N", "knowledge.search"),
    ]
    assert all(body["cursor"] == "position" for _, _, body in calls[3:])
    assert all((body["order"], body["top_k"]) == ("recent", 1) for _, _, body in calls[2:])


def test_a_build_that_answers_no_next_cursor_fails_the_gate() -> None:
    """N answers a page of one of two documents without a `next_cursor`: the gate fails
    there and sends no second page with a cursor nobody issued."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(("N-1", "N"))  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    calls = []

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        calls.append(op)
        return {"results": [_NEWER], "next_cursor": None}

    scenario.call = call  # type: ignore[method-assign]
    scenario.search_cursor_across()
    assert len(scenario.failures) == 1
    assert calls == ["knowledge.add", "knowledge.add", "knowledge.search"]


_STORED = {"source_uri": "gate://stored-length", "source": "knowledge", "score": 0.4}


@pytest.mark.parametrize(
    ("answer", "failures"),
    [
        pytest.param({"results": [_STORED]}, 0, id="hit"),
        pytest.param({"results": []}, 1, id="no-hit"),
        pytest.param({"results": [_STORED, _SCORED]}, 1, id="another-document"),
        pytest.param(None, 1, id="refused"),
    ],
)
def test_n_ranks_a_lexical_search_over_a_document_the_older_build_added(
    answer: dict[str, object] | None, failures: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when N answering no lexical hit for the one document N-1 added, or refusing
    the search, passes the gate, or when the document is added by N or to the namespace
    the other checks write to."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(("N-1", "N"))  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    monkeypatch.setattr(mixed_version, "mint", lambda org, ns: f"token:{org}:{ns}")
    calls = []

    def call(build: str, op: str, body: dict[str, object], token: str) -> dict[str, object]:
        calls.append((build, op, body, token))
        if op == "knowledge.add":
            return {"source_uri": body["source_uri"]}
        if answer is None:
            raise AssertionError(f"{build} {op}: 422")
        return dict(answer)

    scenario.call = call  # type: ignore[method-assign]
    scenario.stored_length_across()
    assert len(scenario.failures) == failures
    assert [(build, op) for build, op, _, _ in calls] == [
        ("N-1", "knowledge.add"),
        ("N", "knowledge.search"),
    ]
    assert calls[0][2]["source_uri"] == "gate://stored-length"
    search = calls[1][2]
    assert (search["search_mode"], search["namespace_scope"]) == ("lexical", "this")
    assert "order" not in search  # ranked by BM25, which reads the corpus statistics
    assert {body["namespace"] for _, _, body, _ in calls} == {"mixed-stats"}
    assert {token for _, _, _, token in calls} == {"token:org:mixed-stats"}


# A request's records as a build writes them: each on one line that starts with the id,
# a handler's traceback escaped into its record, and uvicorn's own traceback under it.
_LOG = """\
[req=aaa] 2026-01-01 00:00:00,000 INFO    server.transport.http — op.ok memory.get ns=mixed
[req=bbb] 2026-01-01 00:00:01,000 WARNING server.memory.app.write — a write of bbb is slow
[req=ccc] 2026-01-01 00:00:01,500 INFO    server.transport.http — op.ok memory.get ns=mixed
[req=bbb] 2026-01-01 00:00:02,000 ERROR   server.transport.http — op.internal_error memory.set\
 ns=mixed request_id=bbb: the cause\\nTraceback (most recent call last):\\nValueError: the cause
ERROR:    Exception in ASGI application
Traceback (most recent call last):
  File "server/transport/http.py", line 1, in serve
RuntimeError: raised again
[req=ddd] 2026-01-01 00:00:03,000 INFO    server.transport.http — op.ok memory.get ns=mixed
2026-01-01 00:00:04,000 WARNING server.core.ch — ch query_all: reconnecting
"""


def _build(tmp_path) -> mixed_version.Server:
    (tmp_path / "base.log").write_text(_LOG)
    return mixed_version.Server("base", tmp_path, 0, tmp_path)


def test_a_request_s_log_runs_from_its_first_record_through_the_traceback_under_its_last(
    tmp_path,
) -> None:
    """Fails when the records before the request's first or after its last are printed
    with it, when it stops at the first record that names it, or when uvicorn's
    traceback under its last record, which carries no request id, is cut off."""
    said = _build(tmp_path).logged("bbb")
    assert said.startswith("[req=bbb]") and "a write of bbb is slow" in said
    assert "ValueError: the cause" in said and said.endswith("RuntimeError: raised again\n")
    assert "aaa" not in said and "ddd" not in said and "reconnecting" not in said


def test_a_request_s_log_is_cut_to_its_end(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mixed_version, "LOGGED_MAX", 27)
    assert _build(tmp_path).logged("bbb") == "RuntimeError: raised again\n"


def test_a_last_record_still_being_written_is_printed(tmp_path) -> None:
    """Fails when a record with no line break after it yet makes the log read empty."""
    build = _build(tmp_path)
    build.log.write_text(_LOG.split("ERROR:")[0].rstrip("\n"))
    said = build.logged("bbb")
    assert said.startswith("[req=bbb]") and said.endswith("ValueError: the cause")


def test_a_request_the_build_logged_nothing_for_gets_the_end_of_the_log(tmp_path) -> None:
    assert _build(tmp_path).logged("zzz").endswith("ch query_all: reconnecting\n")


@pytest.mark.parametrize(
    ("status", "logs"),
    [
        pytest.param(500, True, id="internal-error"),
        pytest.param(503, True, id="unavailable"),
        pytest.param(409, False, id="refusal"),
        pytest.param(None, True, id="no-answer"),
    ],
)
def test_a_call_that_fails_in_the_build_carries_what_the_build_logged(
    tmp_path, monkeypatch: pytest.MonkeyPatch, status: int | None, logs: bool
) -> None:
    """Fails when a 5xx answer or a timeout fails the call without the build's log for
    the request, when the request goes out with an id the server would replace, or
    when an ordinary refusal prints the log."""
    from types import SimpleNamespace

    from server.transport._common import request_id_from

    build = _build(tmp_path)
    sent: dict[str, str] = {}

    def post(_url: str, **kwargs: object) -> SimpleNamespace:
        sent.update(kwargs["headers"])  # type: ignore[call-overload]
        monkeypatch.setattr(build, "logged", lambda request_id: f"logged for {request_id}")
        if status is None:
            raise mixed_version.httpx.ReadTimeout("timed out")
        return SimpleNamespace(status_code=status, text="refused")

    monkeypatch.setattr(mixed_version.httpx, "post", post)
    with pytest.raises(AssertionError) as failure:
        build.call("token", "memory.set", {})
    assert request_id_from(sent["X-Request-Id"]) == sent["X-Request-Id"]
    assert (f"logged for {sent['X-Request-Id']}" in str(failure.value)) is logs
    assert str(failure.value).startswith("base memory.set: ")


def test_a_write_the_build_does_not_answer_fails_the_gate_though_it_landed() -> None:
    """N-1 answers neither `memory.set` in time and both writes land: fails when the
    links showing as expected lets the gate pass."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        raise AssertionError(f"{build} {op}: no answer in 60 s")

    scenario.call = call  # type: ignore[method-assign]
    scenario.links_in_projection = lambda pair, want: True  # type: ignore[method-assign]
    scenario.links_by_fact_maintained()
    assert scenario.failures == ["N-1 answers memory.set"] * 2


def test_the_gate_waits_for_every_build_to_stop_naming_the_column_it_dropped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A build keeps the probe column in its lists until its next schema poll, and sees
    a drop only in a later second than the add: fails when the gate drops the column at
    once, or goes on to the next write without waiting for the acknowledgements."""
    steps: list[str] = []

    def sql(_port: int, statement: str, *_a: object, **_k: object) -> str:
        steps.append(statement)
        return "kept"

    monkeypatch.setattr(mixed_version, "sql", sql)
    monkeypatch.setattr(mixed_version.time, "sleep", lambda s: steps.append(f"sleep {s:g}"))
    scenario = object.__new__(mixed_version.Scenario)
    scenario.org, scenario.ch_port, scenario.failures = "org", 0, []
    scenario.builds = {"N": None}  # type: ignore[dict-item]
    scenario.call = lambda *_a: {}  # type: ignore[method-assign]
    scenario.await_carry_acks = lambda: steps.append("acks")  # type: ignore[method-assign]
    scenario.unknown_column_survives({"N": "id"})
    assert scenario.failures == []
    drop = "ALTER TABLE loom.memory DROP COLUMN gate_probe"
    assert steps[-3:] == ["sleep 1", drop, "acks"], steps


_TABLE = "157_knowledge_schema_checks.sql"
_COLUMN = "158_query_history_sources_query_log.sql"
_REFUSED = {
    ("N", "knowledge.schema_checks.list"): (200, None),
    ("N", "knowledge.schema_checks.get"): (200, None),
    ("N-1", "knowledge.schema_checks.list"): (200, None),
    ("N", "knowledge.schema_checks.set"): (503, 30),
    ("N", "knowledge.schema_checks.run"): (503, 30),
    ("N-1", "knowledge.schema_checks.set"): (404, None),
    ("N", "knowledge.query_history.add"): (503, 30),
}


@pytest.mark.parametrize(
    ("carried", "answers", "asked", "failures"),
    [
        pytest.param((), {}, 6, 0, id="older"),
        pytest.param((_TABLE, _COLUMN), {}, 3, 0, id="base-carries-both"),
        pytest.param((_TABLE,), {}, 4, 0, id="base-carries-the-table"),
        pytest.param((), {("N", "knowledge.schema_checks.set"): (200, None)}, 6, 1, id="written"),
        pytest.param((), {("N", "knowledge.schema_checks.set"): (503, 1)}, 6, 1, id="busy"),
        pytest.param((), {("N", "knowledge.schema_checks.run"): (200, None)}, 6, 1, id="ran"),
        pytest.param((), {("N", "knowledge.schema_checks.run"): (422, None)}, 6, 1, id="run-read"),
        pytest.param(
            (_TABLE, _COLUMN),
            {("N", "knowledge.schema_checks.list"): (503, 30)},
            3,
            1,
            id="list-gated",
        ),
        pytest.param((), {("N", "knowledge.schema_checks.get"): (503, 30)}, 6, 1, id="get-gated"),
        pytest.param(
            (_TABLE, _COLUMN),
            {("N-1", "knowledge.schema_checks.list"): (404, None)},
            3,
            1,
            id="base-list-unserved",
        ),
        pytest.param(
            (), {("N-1", "knowledge.schema_checks.set"): (503, 30)}, 6, 1, id="base-knows-the-op"
        ),
        pytest.param(
            (), {("N", "knowledge.query_history.add"): (422, None)}, 6, 1, id="source-probed"
        ),
    ],
)
def test_n_refuses_schema_checks_while_a_base_build_without_the_migration_serves(
    tmp_path,
    carried: tuple[str, ...],
    answers: dict[tuple[str, str], tuple[int, int | None]],
    asked: int,
    failures: int,
) -> None:
    """Fails when N writes a check, runs one or registers a source for checks only
    beside a replica of N-1, when a refusal is not the 30-second one, when N does not
    serve the list or one check, when a base build that carries the table does not
    serve the list, or when a refusal is asked of a base build that carries the
    migration N waits for."""
    from types import SimpleNamespace

    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    for name in ("156_instance_transfers.sql", *carried):
        (migrations / name).write_text("SELECT 1;\n")
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    bodies: list[tuple[str, str, dict[str, object]]] = []

    def refusal(build: str, op: str, body: dict[str, object]) -> tuple[int, int | None]:
        bodies.append((build, op, body))
        return {**_REFUSED, **answers}[build, op]

    scenario.refusal = refusal  # type: ignore[method-assign]
    scenario.schema_checks_wait_for_the_fleet()
    assert len(scenario.failures) == failures, scenario.failures
    assert len(bodies) == asked
    for _, op, body in bodies:
        assert body["org"] == "org" and body["namespace"] == "mixed"
        if op == "knowledge.query_history.add":
            assert body["query_log"] is False
        elif op == "knowledge.schema_checks.set":
            assert body["objects"] == []
        elif op in ("knowledge.schema_checks.run", "knowledge.schema_checks.get"):
            assert (body["target_kind"], body["target_key"]) == ("memory", "facts/N")
            assert "objects" not in body


@pytest.mark.parametrize(
    ("known", "old_serves", "old_status", "failures"),
    [
        pytest.param(False, False, 422, 0, id="older-build"),
        pytest.param(False, True, 422, 1, id="older-build-serves-the-reference"),
        pytest.param(False, False, 200, 1, id="older-build-takes-evidence"),
        pytest.param(True, True, 200, 0, id="base-knows-the-kind"),
        pytest.param(True, False, 200, 1, id="base-knows-the-kind-and-drops-it"),
    ],
)
def test_a_report_citing_a_check_result_is_read_as_each_build_knows_the_kind(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
    known: bool,
    old_serves: bool,
    old_status: int,
    failures: int,
) -> None:
    """Fails when a base build without the reference kind serves the reference or takes
    more evidence on the report, when a base build with the kind does not serve it, when
    N does not serve what it stored, or when the result row is written for another
    target than the report's."""
    from types import SimpleNamespace

    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    (migrations / "137_knowledge_reports.sql").write_text("SELECT 1;\n")
    rules = tmp_path / "server" / "knowledge" / "domain" / "reports.py"
    rules.parent.mkdir(parents=True)
    kinds = '("gap", "reflection", "run", "schema_check")' if known else '("gap", "run")'
    rules.write_text(f"EVIDENCE_PREFIXES = {kinds}\n")
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.org, scenario.failures, scenario.ch_port = "org", [], 1
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    stored: list[str] = []
    written: list[dict[str, str]] = []
    sent: dict[str, dict[str, object]] = {}

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        sent[op] = body
        if op == "knowledge.reports.submit":
            stored.extend(body["evidence"])  # type: ignore[arg-type]
            return {"report_id": "rep"}
        if op == "knowledge.reports.get":
            kept = stored if build == "N" or old_serves else stored[1:]
            return {"found": True, "report": {"evidence": list(kept)}}
        return {"run_id": "r1"}

    def refusal(build: str, op: str, body: dict[str, object]) -> tuple[int, None]:
        assert (op, body["report_id"]) == ("knowledge.reports.evidence", "rep")
        if build == "N":
            stored.extend(body["evidence"])  # type: ignore[arg-type]
        return (200 if build == "N" else old_status), None

    scenario.call = call  # type: ignore[method-assign]
    scenario.refusal = refusal  # type: ignore[method-assign]
    monkeypatch.setattr(mixed_version, "sql", lambda _port, _query, params: written.append(params))
    scenario.check_evidence_across()
    assert len(scenario.failures) == failures, scenario.failures
    [row] = written
    report = sent["knowledge.reports.submit"]
    assert report["evidence"] == [f"schema_check:{row['id']}"]
    assert (row["org"], row["ns"], row["agent"], row["key"]) == (
        "org",
        "mixed",
        report["agent"],
        report["target_key"],
    )
    assert sent["memory.set"]["memory_key"] == row["key"]
    assert stored == report["evidence"] if known else stored[1:] == ["run:r1"]


def test_no_report_is_filed_beside_a_base_build_without_the_report_table(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """N files no report while a replica without the table serves: fails when the case
    calls a build or writes the result row."""
    from types import SimpleNamespace

    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    (migrations / "135_knowledge_suite_drafts.sql").write_text("SELECT 1;\n")
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.org, scenario.failures, scenario.ch_port = "org", [], 1
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    written: list[dict[str, str]] = []
    sent: dict[str, dict[str, object]] = {}

    def call(_build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        sent[op] = body
        return {}

    scenario.call = call  # type: ignore[method-assign]
    monkeypatch.setattr(mixed_version, "sql", lambda _port, _query, params: written.append(params))
    scenario.check_evidence_across()
    assert sent == {}
    assert written == []
    assert scenario.failures == []


@pytest.mark.parametrize(
    ("status", "answer", "read"),
    [
        pytest.param(503, {"detail": {"retry_after_s": 30}}, (503, 30), id="refused"),
        pytest.param(200, {"changed": False, "item": None}, (200, None), id="written"),
        pytest.param(404, {"detail": "unknown operation"}, (404, None), id="unknown-op"),
    ],
)
def test_a_refusal_reads_the_status_and_the_retry_of_any_answer(
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    answer: dict[str, object],
    read: tuple[int, int | None],
) -> None:
    """Fails when an answer that is no refusal, such as the output of a write N served,
    raises out of the gate where the check would record its failure."""
    from types import SimpleNamespace

    sent: dict[str, object] = {}

    def post(url: str, **kwargs: object) -> SimpleNamespace:
        sent.update(kwargs, url=url)
        return SimpleNamespace(status_code=status, json=lambda: answer)

    monkeypatch.setattr(mixed_version.httpx, "post", post)
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N": SimpleNamespace(url="http://n")}  # type: ignore[dict-item]
    scenario.token = "token"
    assert scenario.refusal("N", "knowledge.schema_checks.set", {"objects": []}) == read
    assert sent["url"] == "http://n/v1/knowledge.schema_checks.set"
    assert sent["json"] == {"objects": []}
    assert sent["headers"] == {"Authorization": "Bearer token"}
    # a call for another org carries that org's token
    assert scenario.refusal("N", "code.paths_ingest", {}, "other") == read
    assert sent["headers"] == {"Authorization": "Bearer other"}


@pytest.mark.parametrize(
    ("carried", "answers", "asked", "failures"),
    [
        pytest.param(False, {}, 2, 0, id="older"),
        pytest.param(True, {}, 0, 0, id="base-carries-the-tables"),
        pytest.param(False, {"N": (200, None)}, 2, 1, id="stored"),
        pytest.param(False, {"N": (503, 1)}, 2, 1, id="busy"),
        pytest.param(False, {"N": (422, None)}, 2, 1, id="apply-off"),
        pytest.param(False, {"N": (404, None)}, 2, 1, id="no-entry"),
        pytest.param(False, {"N-1": (503, 30)}, 2, 1, id="base-knows-the-op"),
    ],
)
def test_n_refuses_a_shipped_index_while_a_base_build_without_the_tables_serves(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
    carried: bool,
    answers: dict[str, tuple[int, int | None]],
    asked: int,
    failures: int,
) -> None:
    """Fails when N stores a part of a shipped index beside a replica of N-1, when its
    refusal is not the 30-second one (a head build without the entry answers 404, one
    with the apply off 422), or when the check runs against a base build that carries
    the staging tables."""
    from types import SimpleNamespace

    from server.core.paths import REPO_ROOT

    (staging,) = (REPO_ROOT / "schemas" / "migrations").glob("*_code_paths_staging.sql")
    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    for name in ("156_instance_transfers.sql", *([staging.name] if carried else [])):
        (migrations / name).write_text("SELECT 1;\n")
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.failures = []
    monkeypatch.setattr(mixed_version, "mint", lambda org, ns: f"token of {org}/{ns}")
    sent: list[tuple[str, str, dict[str, object], str | None]] = []

    def refusal(
        build: str, op: str, body: dict[str, object], token: str | None = None
    ) -> tuple[int, int | None]:
        sent.append((build, op, body, token))
        return {"N": (503, 30), "N-1": (404, None), **answers}[build]

    scenario.refusal = refusal  # type: ignore[method-assign]
    scenario.shipments_wait_for_the_fleet()
    assert len(scenario.failures) == failures, scenario.failures
    assert [build for build, *_ in sent] == ["N", "N-1"][:asked]
    for _, op, body, token in sent:
        assert op == "code.paths_ingest" and token == "token of mixed-shipped/code-shipped"
        assert (body["org"], body["namespace"], body["seq"]) == ("mixed-shipped", "code-shipped", 0)


def test_the_head_build_alone_is_configured_to_take_a_shipped_index(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the part the gate sends names another entry than the head build holds,
    or when the base build is given the entry: a build that does not read `indexer`
    clones its remote."""
    import json

    monkeypatch.setattr(mixed_version, "_free_port", lambda: 18123)
    head = mixed_version.Server("head", tmp_path, 0, tmp_path, mixed_version.SHIPPED_ENV)
    base = mixed_version.Server("base", tmp_path, 0, tmp_path)
    (entry,) = json.loads(head.env()["LOOM_CODE_REPOS_JSON"])
    assert {k: entry[k] for k in mixed_version.SHIPPED} == mixed_version.SHIPPED
    assert entry["indexer"] == "external"
    assert head.env()["LOOM_CODE_PATHS_APPLY_ENABLED"] == "true"
    assert not {"LOOM_CODE_REPOS_JSON", "LOOM_CODE_PATHS_APPLY_ENABLED"} & set(base.env())


def test_each_build_promotes_a_fact_the_other_s_shared_copy_does_not_refuse(tmp_path) -> None:
    """A promote refuses a text that the builds' conflict threshold judges close to a
    shared copy under another key, as it judges the two facts of `memories_read_across`:
    fails when a build promotes a fact close to the copy the other build promoted."""
    import json

    from server.embedding.fake import FakeNGramEmbedder
    from server.memory.domain.excerpt import build_excerpt

    env = mixed_version.Server("base", tmp_path, 0, tmp_path).env()
    embedder = FakeNGramEmbedder(dim=int(env["LOOM_EMBEDDING_MODEL"].rpartition("-")[2]))
    assert embedder.model_name == env["LOOM_EMBEDDING_MODEL"]
    reach = 1.0 - float(env["LOOM_CONFLICT_THRESHOLD"])
    stored = {"facts/N-1": "by N-1", "facts/N": "by N"}
    shared: dict[str, list[float]] = {}
    writes: list[tuple[str, str]] = []

    def call(build: str, op: str, body: dict[str, str]) -> dict[str, object]:
        key = body.get("memory_key", "")
        if op == "memory.set":
            stored[key] = body["value"]
        elif op == "memory.promote":
            vector = embedder._embed_raw(build_excerpt(json.dumps(stored[key]), memory_key=key))
            close = [
                peer
                for peer, held in shared.items()
                if peer != key
                and 1.0 - sum(a * b for a, b in zip(held, vector, strict=True)) <= reach
            ]
            assert not close, f"{build} memory.promote: 409 SHARED_CONFLICT {close}"
            shared[key] = vector
            writes.append((build, op))
        elif op == "memory.demote":
            writes.append((build, op))
            return {"demoted": shared.pop(key, None) is not None}
        return {"coverage": {"kinds": [{"kind": "shared", "retained_from": "2024-03-10"}]}}

    scenario = object.__new__(mixed_version.Scenario)
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    scenario.builds = {"N-1": None, "N": None}  # type: ignore[dict-item]
    scenario.call = call  # type: ignore[method-assign]
    scenario.shared_history_across()
    assert scenario.failures == []
    assert writes == [
        ("N-1", "memory.promote"),
        ("N", "memory.promote"),
        ("N-1", "memory.demote"),
    ]
    call("N-1", "memory.promote", {"memory_key": "facts/N-1"})
    with pytest.raises(AssertionError, match="SHARED_CONFLICT"):
        call("N", "memory.promote", {"memory_key": "facts/N"})


@pytest.mark.parametrize(
    ("flags", "order"),
    [
        ([], ["base start", "head start", "base stop", "base start", "next start"]),
        (["--schema-from-head"], ["head start", "base start", "next start"]),
    ],
)
def test_the_base_build_boots_first_unless_head_is_to_create_the_schema(
    tmp_path, monkeypatch: pytest.MonkeyPatch, flags: list[str], order: list[str]
) -> None:
    """Fails when `--schema-from-head` still starts the base build on the empty
    ClickHouse, or when the gate without the flag stops booting the base build first
    and restarting it on head's schema."""
    import contextlib
    import subprocess

    events: list[str] = []

    class Build:
        def __init__(self, name: str, tree, _ch_port: int, _logs, _extra=None) -> None:
            self.name, self.tree = name, tree

        def start(self) -> None:
            events.append(f"{self.name} start")

        def stop(self) -> None:
            events.append(f"{self.name} stop")

        def restart(self) -> None:
            self.stop()
            self.start()

    class Passing:
        def __init__(self, *_builds: object) -> None:
            self.booted = list(events)

        def run_all(self) -> list[str]:
            assert self.booted == order
            return []

    @contextlib.contextmanager
    def store(_keep: bool):
        yield 8123

    monkeypatch.setattr(mixed_version.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(
        mixed_version.subprocess, "run", lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 0)
    )
    monkeypatch.setattr(mixed_version, "clickhouse", store)
    monkeypatch.setattr(mixed_version, "base_tree", lambda _rev, into: into)
    monkeypatch.setattr(mixed_version, "worktree_copy", lambda into: into)
    monkeypatch.setattr(mixed_version, "add_noop_migration", lambda _tree: "001_gate.sql")
    monkeypatch.setattr(mixed_version, "build_frontend", lambda *_a, **_kw: False)
    monkeypatch.setattr(mixed_version, "Server", Build)
    monkeypatch.setattr(mixed_version, "Scenario", Passing)
    monkeypatch.setattr(mixed_version.tempfile, "mkdtemp", lambda prefix: str(tmp_path))
    assert mixed_version.main(["--base", "abc123", *flags]) == 0
    assert events[: len(order)] == order


class _Reader:
    """A build that serves the passage check's reads; `receipts` is whether the fleet
    has the receipt table, without which no build writes a receipt and the base build
    has no `run.reliance`."""

    URI, KEY = "doc://mixed-version-gaskets", "facts/gaskets"

    def __init__(self, label: str, tree, *, receipts: bool) -> None:
        self.label, self.tree, self.receipts = label, tree, receipts
        self.ops: list[str] = []

    def call(self, _token: str, op: str, body: dict, _headers: dict | None = None) -> dict:
        self.ops.append(op)
        if op == "run.begin":
            return {"run_id": f"{self.label}:{len(self.ops)}"}
        if op == "context.pack":
            return {"rendered": f"knowledge:mixed/{self.URI}"}
        if op == "memory.ask":
            return {"knowledge_hits": 1}
        if op == "run.reliance":
            assert self.receipts or self.label == "N", f"{self.label} run.reliance: 404"
            if not self.receipts:
                return {"items": []}
            if body["run_id"].startswith("N-1:"):
                return {"items": [{"kind": "memory", "key": self.KEY}]}
            return {"items": [{"kind": "document", "key": self.URI}]}
        return {}


@pytest.mark.parametrize("base_receipts", [False, True])
def test_no_receipt_is_looked_for_beside_a_base_build_without_the_receipt_table(
    tmp_path, monkeypatch: pytest.MonkeyPatch, base_receipts: bool
) -> None:
    """Fails when the passage check reads the receipt module of a base tree that has
    none, asks such a build for `run.reliance`, or waits for the receipt N does not
    write beside it; and when a base build that has the table is no longer asked."""
    monkeypatch.setattr(mixed_version, "LINK_WAIT_S", 0.0)
    (tmp_path / "schemas" / "migrations").mkdir(parents=True)
    if base_receipts:
        (tmp_path / "schemas" / "migrations" / "122_read_receipts.sql").write_text("SELECT 1;\n")
        module = tmp_path / "server" / "memory" / "app" / "read_receipts.py"
        module.parent.mkdir(parents=True)
        module.write_text("def pack_items() -> None: ...\n")
    old = _Reader("N-1", tmp_path, receipts=base_receipts)
    new = _Reader("N", tmp_path, receipts=base_receipts)
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": old, "N": new}  # type: ignore[dict-item]
    scenario.org, scenario.token, scenario.failures = "org", "token", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    scenario.passage_receipts_across()
    assert scenario.failures == []
    assert old.ops.count("run.reliance") == (1 if base_receipts else 0)
    assert [op for op in old.ops if op != "run.reliance"] == [
        "run.begin",
        "context.pack",
        "run.begin",
        "memory.ask",
    ]
    assert new.ops.count("run.reliance") == (6 if base_receipts else 0)


_REVIEWED = {"reviewed_by": "human:gate@example.com", "result": "confirmed"}
# The document's item as a build without the column serves it, as N serves a review
# that stored no revision, and as a build that read the absent revision as 0 would.
_NO_FIELD = {"state": "current", "last_review": _REVIEWED}
_NO_REVISION = {
    "state": "current",
    "last_review": {**_REVIEWED, "target_revision": None},
    "rewritten_since_review": False,
}
_FLAGGED = {
    "state": "current",
    "last_review": {**_REVIEWED, "target_revision": 0},
    "rewritten_since_review": True,
}
_UNREVIEWED = {"state": "never_reviewed", "rewritten_since_review": False}


@pytest.mark.parametrize(
    ("new", "old", "base_knows", "revisions", "failures"),
    [
        pytest.param(_NO_REVISION, _NO_FIELD, False, (1, 2), 0, id="older-build"),
        pytest.param(_NO_REVISION, _NO_REVISION, True, (1, 2), 0, id="base-knows-the-column"),
        pytest.param(_FLAGGED, _NO_FIELD, False, (1, 2), 1, id="n-reads-a-revision"),
        pytest.param(_UNREVIEWED, _NO_FIELD, False, (1, 2), 1, id="n-reads-no-review"),
        pytest.param(_NO_REVISION, _NO_FIELD, False, (1, 1), 1, id="no-later-revision"),
        pytest.param(_NO_REVISION, _NO_REVISION, False, (1, 2), 1, id="older-build-has-fields"),
        pytest.param(_NO_REVISION, _FLAGGED, True, (1, 2), 1, id="base-reads-a-revision"),
        pytest.param(_NO_REVISION, None, False, (), 0, id="base-without-the-ops"),
    ],
)
def test_a_review_stored_without_a_revision_is_read_as_each_build_knows_the_column(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
    new: dict[str, object],
    old: dict[str, object] | None,
    base_knows: bool,
    revisions: tuple[int, ...],
    failures: int,
) -> None:
    """Fails when N flags a review stored without a revision or serves a revision for
    it, when the gate passes without a review of the live text or a later revision,
    when a base build without the column serves either field or one with it answers
    otherwise than N, when the row inserted names the column, or when the text stored
    again does not share the reviewed hash."""
    from types import SimpleNamespace

    from server.core.hashing import sha256_document_text

    migrations = tmp_path / "schemas" / "migrations"
    migrations.mkdir(parents=True)
    if base_knows:
        (migrations / "190_stewardship_target_revision.sql").write_text("SELECT 1;\n")
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.org, scenario.ch_port, scenario.failures = "org", 0, []
    monkeypatch.setattr(mixed_version, "mint", lambda org, ns: f"token:{org}:{ns}")
    calls: list[tuple[str, str, dict[str, object], str]] = []
    statements: list[str] = []
    numbered = iter(revisions)

    def call(build: str, op: str, body: dict[str, object], token: str) -> dict[str, object]:
        calls.append((build, op, body, token))
        if op == "stewardship.assign" and old is None:
            raise AssertionError(f'{build} {op}: 404 {{"detail":"Not Found"}}')
        return {"item": new if build == "N" else old} if op == "stewardship.get" else {}

    def sql(_port: int, statement: str, *_a: object, **_k: object) -> str:
        statements.append(statement)
        return str(next(numbered)) if statement.startswith("SELECT revision") else ""

    scenario.call = call  # type: ignore[method-assign]
    monkeypatch.setattr(mixed_version, "sql", sql)
    scenario.review_without_revision_across()
    assert len(scenario.failures) == failures, scenario.failures
    assert {body["namespace"] for _, _, body, _ in calls} == {"mixed-stewardship"}
    assert {token for _, _, _, token in calls} == {"token:org:mixed-stewardship"}
    asked = [(build, op) for build, op, _, _ in calls]
    if old is None:
        # A base build with no stewardship ops: nothing is inserted and nothing is read.
        assert asked == [("N-1", "knowledge.add"), ("N-1", "stewardship.assign")]
        assert statements == []
        return
    assert asked == [
        ("N-1", "knowledge.add"),
        ("N-1", "stewardship.assign"),
        ("N-1", "knowledge.upsert"),
        ("N", "stewardship.get"),
        ("N-1", "stewardship.get"),
    ]
    first, again = str(calls[0][2]["content"]), str(calls[2][2]["content"])
    assert first != again
    assert sha256_document_text(first) == sha256_document_text(again) != ""
    # The review row is written as a build without the column writes it, on the head
    # read before the text is stored again.
    assert [s.split(" ", 1)[0] for s in statements] == ["INSERT", "SELECT", "SELECT"]
    assert statements[0].startswith("INSERT INTO loom.stewardship_events")
    assert "target_revision" not in statements[0] and "'review'" in statements[0]


_CAPTURED = {"written": [{"memory_key": "gate_deploys_on_tuesdays", "version": 1}]}


def _capture_scenario(
    tmp_path, models_line: str, old: dict | None, listed: bool
) -> tuple[mixed_version.Scenario, list[tuple[str, str, dict]]]:
    """A scenario whose N-1 tree's `models_bulk.py` holds `models_line`, whose N-1 answers a
    capture with `old` and whose N lists the captured key when `listed`; and its calls."""
    models = tmp_path / "server" / "memory" / "api" / "models_bulk.py"
    models.parent.mkdir(parents=True)
    models.write_text(models_line)
    calls: list[tuple[str, str, dict]] = []
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = {"N-1": SimpleNamespace(tree=tmp_path), "N": None}  # type: ignore[dict-item]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}

    def call(build: str, op: str, body: dict) -> dict:
        calls.append((build, op, body))
        if op == "memory.set_from_messages":
            return dict(old or {})
        return {"entries": [{"memory_key": "gate_deploys_on_tuesdays"}] if listed else []}

    scenario.call = call  # type: ignore[method-assign]
    return scenario, calls


@pytest.mark.parametrize(
    ("old", "listed", "base_knows", "failures"),
    [
        pytest.param({**_CAPTURED, "ignored_args": ["proposed"]}, True, False, 0, id="older"),
        pytest.param(_CAPTURED, True, False, 1, id="silent"),
        pytest.param(
            {**_CAPTURED, "ignored_args": ["proposed"], "proposed": ["gate_deploys_on_tuesdays"]},
            False,
            False,
            2,
            id="held",
        ),
        pytest.param({"written": [], "ignored_args": ["proposed"]}, False, False, 1, id="nothing"),
        pytest.param(None, False, True, 0, id="base-knows-the-field"),
    ],
)
def test_a_held_capture_is_served_by_a_base_build_without_the_field(
    tmp_path, old: dict | None, listed: bool, base_knows: bool, failures: int
) -> None:
    """Fails when a base build that drops `proposed` silently, holds the capture or writes
    nothing passes the gate, or when a base build that knows the field is asked."""
    line = "    proposed: bool = False\n" if base_knows else "    proposed: list[str]\n"
    scenario, calls = _capture_scenario(tmp_path, line, old, listed)
    scenario.held_capture_across()
    assert len(scenario.failures) == failures
    if base_knows:
        assert calls == []
        return
    assert [(build, op) for build, op, _ in calls] == [
        ("N-1", "memory.set_from_messages"),
        ("N", "memory.list"),
    ]
    sent, read = calls[0][2], calls[1][2]
    assert sent["proposed"] is True and sent["session_id"] == read["session_id"] != "-"


_OFFER_IGNORED = {"ignored_args": ["expire_offered_before"]}


@pytest.mark.parametrize(
    ("old", "listed", "base_knows", "failures"),
    [
        pytest.param({**_CAPTURED, **_OFFER_IGNORED}, True, False, 0, id="older"),
        pytest.param(_CAPTURED, True, False, 1, id="silent"),
        pytest.param({"written": [], **_OFFER_IGNORED}, False, False, 1, id="nothing"),
        pytest.param({**_CAPTURED, **_OFFER_IGNORED}, False, False, 1, id="not-served"),
        pytest.param(None, False, True, 0, id="base-knows-the-field"),
    ],
)
def test_an_offer_time_is_ignored_by_a_base_build_without_the_field(
    tmp_path, old: dict | None, listed: bool, base_knows: bool, failures: int
) -> None:
    """Fails when a base build that drops `expire_offered_before` silently, writes nothing
    or leaves its facts unserved passes the gate, or when a base build that knows the field
    is asked."""
    line = "    expire_offered_before: datetime | None = None\n" if base_knows else "    x: int\n"
    scenario, calls = _capture_scenario(tmp_path, line, old, listed)
    scenario.capture_offer_across()
    assert len(scenario.failures) == failures
    if base_knows:
        assert calls == []
        return
    assert [(build, op) for build, op, _ in calls] == [
        ("N-1", "memory.set_from_messages"),
        ("N", "memory.list"),
    ]
    sent, read = calls[0][2], calls[1][2]
    assert sent["expire_offered_before"] and "proposed" not in sent
    assert sent["session_id"] == read["session_id"] != "-"


_CONFLICT = {"outcome": "conflict", "current": {"revision": 1}}
_GUARDED = (_CONFLICT, {"outcomes": [_CONFLICT]})


def _guarded_writes(
    answers: dict[str, tuple[dict[str, object], dict[str, object]]],
) -> tuple[list[str], list[tuple[str, str]]]:
    """The failures and the calls of `guarded_writes_across` when each build answers its
    guarded upsert and bulk_add with `answers[build]`."""
    scenario = object.__new__(mixed_version.Scenario)
    scenario.builds = dict.fromkeys(("N-1", "N"))  # type: ignore[assignment]
    scenario.org, scenario.failures = "org", []
    scenario.ident = {"org": "org", "namespace": "mixed", "agent": "gate"}
    calls = []

    def call(build: str, op: str, body: dict[str, object]) -> dict[str, object]:
        calls.append((build, op))
        if "expected_revision" not in body and op == "knowledge.upsert":
            return {"outcome": "published", "revision": 1}
        upsert, bulk = answers[build]
        return upsert if op == "knowledge.upsert" else bulk

    scenario.call = call  # type: ignore[method-assign]
    scenario.guarded_writes_across()
    return scenario.failures, calls


@pytest.mark.parametrize(
    ("upsert", "bulk", "failures"),
    [
        pytest.param({"ignored_args": ["expected_revision"]}, {"written": []}, 0, id="older"),
        pytest.param(
            {"outcome": "published", "ignored_args": ["expected_revision"]},
            {"outcomes": [{"outcome": "published"}]},
            0,
            id="outcome-without-the-guard",
        ),
        pytest.param(_CONFLICT, {"outcomes": [{"outcome": "conflict"}]}, 0, id="guarded"),
        pytest.param({}, {"written": []}, 1, id="silent"),
        pytest.param(
            {"ignored_args": ["expected_revision"]},
            {"outcomes": [{"outcome": "published"}]},
            1,
            id="outcomes-without-the-guard",
        ),
        pytest.param(_CONFLICT, {"outcomes": [{"outcome": "published"}]}, 1, id="entry-stored"),
    ],
)
def test_each_build_applies_expected_revision_or_shows_it_did_not(
    upsert: dict[str, object], bulk: dict[str, object], failures: int
) -> None:
    """Fails when a base build that stores a guarded write over another revision passes
    the gate without a sign a client reads: `expected_revision` in `ignored_args` and,
    for a bulk entry, no `outcomes`."""
    failed, calls = _guarded_writes({"N-1": (upsert, bulk), "N": _GUARDED})
    assert len(failed) == failures
    assert calls == [
        ("N", "knowledge.upsert"),
        ("N-1", "knowledge.upsert"),
        ("N-1", "knowledge.bulk_add"),
        ("N", "knowledge.upsert"),
        ("N", "knowledge.upsert"),
        ("N", "knowledge.bulk_add"),
    ]


@pytest.mark.parametrize(
    "upsert",
    [
        pytest.param({"outcome": "published"}, id="outcome-without-the-guard"),
        pytest.param({"ignored_args": ["expected_revision"]}, id="older"),
    ],
)
def test_n_that_stores_a_guarded_write_fails_as_such(
    upsert: dict[str, object], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when N storing a write over a revision it was not named is reported as a
    missing `ignored_args` name, or skipped as a base build would be."""
    failed, _ = _guarded_writes({"N-1": _GUARDED, "N": (upsert, {"outcomes": [upsert]})})
    assert failed == ["N stores no write that names a revision that is not live"]
    assert "skip" not in capsys.readouterr().out
