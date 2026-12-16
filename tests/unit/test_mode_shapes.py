"""The Postgres-mode statement rules of tests/mode_shapes.py: what a request's statements
flag, and when an op's flagged targets break the entries."""

from __future__ import annotations

from typing import Any

import pytest

from server.core.ch_statement_text import statement_shape
from server.core.leases import LOCK_TABLE
from tests import mode_shapes
from tests.integration.test_write_statement_shapes import READS, WRITES
from tests.mode_shapes import Allowed, Kept

KEEPERMAP = {"loom._migration_lock", "loom.graph_projections", "loom.task_leases"}
REFRESH = frozenset({statement_shape("SELECT count() FROM loom.blacklist_version FINAL")})


def _row(query: str, kind: str = "Select", seq: bool = False, **extra: Any) -> dict[str, Any]:
    tables = extra.pop("tables", [])
    return {
        "query": query,
        "query_kind": kind,
        "tables": tables,
        "settings": {"select_sequential_consistency": "1"} if seq else {},
        "log_comment": extra.pop("log_comment", "memory.set 1f2e"),
    }


def test_each_kind_of_statement_is_flagged_by_its_target() -> None:
    # Fails when a KeeperMap statement, a lease name, a FINAL read or a table of a
    # sequential read goes unflagged, or a statement the rules pass (an insert, a refresh
    # read) is flagged.
    site = "seq@knowledge.app.writes.handle_knowledge_delete"
    rows = [
        _row(
            "INSERT INTO loom.graph_projections FORMAT Native",
            "Insert",
            tables=["loom.graph_projections"],
        ),
        _row(
            "SELECT name FROM loom._migration_lock WHERE name IN ['memory_key/ab/3']",
            seq=True,
            tables=[LOCK_TABLE],
            log_comment=f"memory.pin 1f2e {site}",
        ),
        _row(
            "SELECT 1 FROM loom.namespaces AS n FINAL WHERE org = 'o'", tables=["loom.namespaces"]
        ),
        _row(
            "SELECT 1 FROM loom.documents FINAL JOIN loom.chunks USING (doc_id)",
            seq=True,
            tables=["loom.documents", "loom.chunks", "system.one"],
            log_comment=f"knowledge.delete 1f2e {site}",
        ),
        _row("SELECT count() FROM loom.blacklist_version FINAL", seq=True),
        _row(
            "INSERT INTO loom.memory SELECT * FROM loom.memory FINAL",
            "Insert",
            tables=["loom.memory"],
        ),
    ]
    assert mode_shapes.flagged(rows, KEEPERMAP, REFRESH) == {
        "keeper:graph_projections",
        "keeper:memory_key/",
        "final:namespaces",
        "seq:documents@knowledge.app.writes.handle_knowledge_delete",
        "seq:chunks@knowledge.app.writes.handle_knowledge_delete",
    }


_INSERT = _row(
    "INSERT INTO loom._migration_lock (name, holder) VALUES", "Insert", tables=[LOCK_TABLE]
)


def _lease(query: str, kind: str = "Alter") -> dict[str, Any]:
    return _row(query, kind, tables=[LOCK_TABLE])


def test_a_lease_statement_is_flagged_by_its_name_predicate_alone() -> None:
    # Fails when a holder literal, which carries the host name, is taken for a lease name,
    # or when a statement that names two prefixes is flagged by one.
    takeover = _lease(
        "ALTER TABLE loom._migration_lock UPDATE holder = 'fv-az123-456:7:ab12', ttl_s = 30 "
        "WHERE name = 'memory_key/ab/3' AND holder = 'fv-az9-1:8:cd34'"
    )
    both = _lease(
        "SELECT name FROM loom._migration_lock WHERE name IN "
        "_CAST(['memory_refusal/ab/4', 'memory_key/cd/3'], 'Array(String)')",
        "Select",
    )
    wave = _lease(
        "INSERT INTO loom._migration_lock (name, holder) SELECT "
        "arrayJoin(_CAST(['knowledge-source:o:n:doc'], 'Array(String)')), 'fv-az9-1:8:cd34'",
        "Insert",
    )
    assert mode_shapes.flagged([takeover], KEEPERMAP, REFRESH) == {"keeper:memory_key/"}
    assert mode_shapes.flagged([both], KEEPERMAP, REFRESH) == {
        "keeper:memory_refusal/",
        "keeper:memory_key/",
    }
    assert mode_shapes.flagged([wave], KEEPERMAP, REFRESH) == {"keeper:knowledge-source:"}


def test_a_lease_insert_that_sends_its_names_as_data_takes_the_one_prefix_named() -> None:
    # Fails when such an insert adds a target beside the one prefix its request names, or
    # is folded into one of two prefixes, or goes unflagged when its request names none.
    named = _lease(
        "ALTER TABLE loom._migration_lock (DELETE WHERE name = 'knowledge-source:o:n:doc')"
    )
    other = _lease("ALTER TABLE loom._migration_lock (DELETE WHERE name = 'memory_key/ab/3')")
    assert mode_shapes.flagged([_INSERT, named], KEEPERMAP, REFRESH) == {"keeper:knowledge-source:"}
    assert mode_shapes.flagged([_INSERT, named, other], KEEPERMAP, REFRESH) == {
        "keeper:knowledge-source:",
        "keeper:memory_key/",
        "keeper:_migration_lock",
    }
    assert mode_shapes.flagged([_INSERT], KEEPERMAP, REFRESH) == {"keeper:_migration_lock"}


def test_a_sequential_read_without_its_site_is_named_for_the_setting() -> None:
    # Fails when a server that does not name sites passes the rules unnoticed.
    sent = mode_shapes.flagged(
        [_row("SELECT 1 FROM loom.memory", seq=True, tables=["loom.memory"])], KEEPERMAP, REFRESH
    )
    assert sent == {"seq:memory@?"}
    assert any("LOOM_CH_LOG_COMMENT_SEQ_SITE" in p for p in mode_shapes.problems("x", sent, -1))


ALLOWED = (Allowed(("memory.set",), "keeper:graph_projections", "graph marks", "N+1"),)
KEPT = (Kept(("memory.set",), "final:memory_embeddings", "scan"),)
SENT = {"keeper:graph_projections", "final:memory_embeddings"}


def test_targets_every_entry_names_pass() -> None:
    assert mode_shapes.problems("memory.set", SENT, -1, ALLOWED, KEPT) == []


def test_an_unlisted_keepermap_insert_fails() -> None:
    sent = SENT | {"keeper:task_leases"}
    assert mode_shapes.problems("memory.set", sent, -1, ALLOWED, KEPT) == [
        "unlisted: memory.set sends keeper:task_leases"
    ]


def test_an_entry_for_a_target_the_op_no_longer_sends_is_stale() -> None:
    sent = {"final:memory_embeddings"}
    assert mode_shapes.problems("memory.set", sent, -1, ALLOWED, KEPT) == [
        "stale: memory.set sent keeper:graph_projections in no request; delete its entry"
    ]


def test_an_entry_a_cache_may_keep_out_of_every_request_is_never_stale() -> None:
    # Fails when a read only a request that finds the cache cold sends fails as stale in
    # a run where every request found it warm, or passes unlisted when it is sent.
    cached = (
        Allowed(("memory.set",), "final:namespaces", "settings", "N+1", sent_by="some_request"),
    )
    assert mode_shapes.problems("memory.set", SENT, -1, (*ALLOWED, *cached), KEPT) == []
    sent = SENT | {"final:namespaces"}
    assert mode_shapes.problems("memory.set", sent, -1, ALLOWED, KEPT) == [
        "unlisted: memory.set sends final:namespaces"
    ]


def test_an_entry_for_any_op_names_the_target_for_every_op() -> None:
    # Fails when a cached read whose entry names every op is unlisted for one of them.
    cached = (Kept(mode_shapes.ANY, "final:agent_runs", "a profile", sent_by="some_request"),)
    sent = {"final:agent_runs"}
    assert mode_shapes.problems("knowledge.get", sent, -1, (), cached) == []
    assert mode_shapes.unlisted("memory.pin", sent, (), cached) == []


def test_an_entry_kept_out_of_every_request_must_match_a_request_of_the_run() -> None:
    # Fails when such an entry, never stale, stays once its statement has left every path,
    # or fails while a request of an op it names still sends it.
    cached = (
        Allowed(mode_shapes.ANY, "final:sso_links", "settings", "N+1", sent_by="some_request"),
    )
    some = (Kept(("memory.set",), "final:memory_chunks", "a step", sent_by="some_request"),)
    sent = {"knowledge.get": {"final:sso_links"}, "memory.set": {"final:memory_chunks"}}
    assert mode_shapes.unmatched(sent, (*ALLOWED, *cached), (*KEPT, *some)) == []
    elsewhere = {"memory.pin": {"final:memory_chunks"}}
    assert mode_shapes.unmatched(elsewhere, (*ALLOWED, *cached), (*KEPT, *some)) == [
        "unmatched: no request sent final:sso_links as any op; delete its entry",
        "unmatched: no request sent final:memory_chunks as memory.set; delete its entry",
    ]


def test_a_raced_entry_is_never_stale_or_unmatched() -> None:
    # Fails when a step a race decides is stale or unmatched in a run that did not reach it.
    raced = (
        Kept(
            ("memory.set",),
            "seq:entity_edges@memory.app.projections._end_edges_slice",
            "a step",
            sent_by="raced",
        ),
    )
    assert mode_shapes.problems("memory.set", SENT, -1, ALLOWED, (*KEPT, *raced)) == []
    assert mode_shapes.unmatched({"memory.set": set()}, ALLOWED, (*KEPT, *raced)) == []


def test_a_final_read_of_a_memory_table_is_unlisted_for_an_op_with_no_entry_of_its_own() -> None:
    # Fails when an entry for every op passes a FINAL read of the memory tables, which a
    # read path must not send unlisted; a cached scan of them is named by its statement,
    # and a search's nearest vectors by an entry of its own.
    sent = {"final:memory", "final:memory_embeddings"}
    for op in ("memory.get", "memory.list", "knowledge.get"):
        assert mode_shapes.unlisted(op, sent) == [
            f"unlisted: {op} sends final:memory",
            f"unlisted: {op} sends final:memory_embeddings",
        ]
    assert mode_shapes.unlisted("memory.search", sent) == [
        "unlisted: memory.search sends final:memory"
    ]


def test_an_entry_dated_n_expires_against_a_build_at_n_plus_one() -> None:
    # Fails when an entry outlives its release, whether or not the op still sends it.
    dated_n = (Allowed(("memory.set",), "keeper:graph_projections", "a branch", "N"),)
    expired = (
        "expired: the entry for memory.set and keeper:graph_projections was due off the "
        "path in N (a branch); take the statement off the path and delete the entry"
    )
    assert mode_shapes.problems("memory.set", SENT, -1, dated_n, KEPT) == []
    assert mode_shapes.problems("memory.set", SENT, 1, dated_n, KEPT) == [expired]
    gone = {"final:memory_embeddings"}
    assert expired in mode_shapes.problems("memory.set", gone, 1, dated_n, KEPT)


@pytest.mark.parametrize(("release", "offset"), [("N", 0), ("N+1", 1), ("N+3", 3)])
def test_a_release_is_an_offset_from_n(release: str, offset: int) -> None:
    assert mode_shapes.release_offset(release) == offset


def test_a_release_not_counted_from_n_is_refused() -> None:
    with pytest.raises(ValueError, match="N or N"):
        mode_shapes.release_offset("W+1")


def test_a_build_is_at_n_plus_k_past_k_plus_one_cut_releases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fails when a build reaches a release before the one below it is cut, or stays at N
    # once N's own version is cut.
    assert mode_shapes.build_offset("1.4.1") == -1
    assert mode_shapes.build_offset("1.4.2") == -1
    assert mode_shapes.build_offset("1.5.0.dev3") == 0
    monkeypatch.setattr(mode_shapes, "CUT", ((1, 4, 2), (1, 5, 0)))
    assert mode_shapes.build_offset("1.5.0") == 0
    assert mode_shapes.build_offset("1.5.1") == 1
    assert mode_shapes.build_offset("1.6.0") == 1


def test_main_has_reached_no_entry() -> None:
    # Fails when an entry has expired against the version this tree builds.
    from server import __version__

    build = mode_shapes.build_offset(__version__)
    assert [
        e for e in mode_shapes.P_ALLOWED if mode_shapes.release_offset(e.release) <= build
    ] == []


def test_every_entry_names_ops_the_shape_test_sends_and_a_release() -> None:
    # Fails on an entry nothing checks: its op is no case of the statement-shape test, so
    # the stale rule never reads it.
    cases = set(WRITES) | set(READS)
    entries: list[Allowed | Kept] = [*mode_shapes.P_ALLOWED, *mode_shapes.P_KEPT]
    for e in entries:
        assert e.ops == mode_shapes.ANY or set(e.ops) <= cases, e
        # An entry for every op holds a read only the request that finds a cache cold sends.
        assert e.ops != mode_shapes.ANY or e.sent_by == "some_request", e
    for e in mode_shapes.P_ALLOWED:
        mode_shapes.release_offset(e.release)


def test_the_namespace_calibration_read_is_no_cached_scan() -> None:
    # Under the Postgres authority a namespace's calibration is a Postgres row read by key
    # (server/memory/store/pg_calibration.py): a request that sends this ClickHouse read
    # under it is a regression, flagged as a FINAL read.
    read = (
        "SELECT embedder_model, similar_p10, similar_p25, similar_p50, similar_p75,"
        " distractor_p50, distractor_p90, noise_floor, rerank_skip_above,"
        " hyde_fallback_threshold, query_rewrite_threshold, abstain_threshold,"
        " conflict_threshold, duplicate_threshold, similar_pairs_n, distractor_pairs_n,"
        " rule_paraphrase_p10, rule_distractor_p90, instruction_close_threshold"
        " FROM loom.namespace_calibration_result FINAL"
        " WHERE (org = 'o') AND (namespace = 'n') LIMIT 1 FORMAT Native"
    )
    assert statement_shape(read) not in mode_shapes.CACHED_SCANS
    statement = _row(read, tables=["loom.namespace_calibration_result"])
    unflagged = REFRESH | mode_shapes.CACHED_SCANS
    assert mode_shapes.flagged([statement], KEEPERMAP, unflagged) == {
        "final:namespace_calibration_result"
    }
