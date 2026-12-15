"""A pass or a call that asks each of its rows about the configured repositories derives
them once.

Deriving the configured entries parses the operator's configuration and takes a
`realpath` and a `stat` of every entry's clone directory. A lookup of one entry (the
trunk a memory's tag names, whether a namespace is a repository, whether it is
restricted) derives them all, so a loop that asks it of each search hit, each directory
row, each queued memory or each repository costs the rows times the entries on the event
loop.

The entries, the directory and the caller are those of
`test_repo_listings_derive_once.py`: the real configuration parse and the real gate over
two orgs, repositories of several branches, a branch added from the Repositories page,
and entries the caller may only ask to join or may not see. Each answer is asserted
beside its derivation count.
"""

from __future__ import annotations

import contextlib
import json
import os
import stat
import time
from collections.abc import AsyncIterator, Iterator
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.code.api.models_search import CodeSearchInput
from server.code.app import result_lessons, watches
from server.code.app.index import ingest_pass, mirrors, registry
from server.code.app.index import tier_health as failing_tiers
from server.code.domain.index import repos
from server.code.workers import embed_recovery
from server.identity.api.models import NamespaceBrowseInput
from server.identity.app import namespace as namespace_app
from server.identity.app import namespace_classification
from server.memory.api.models_search import MemorySearchInput, _MemorySearchHit
from server.memory.app import (
    code_link_pass,
    code_link_reads,
    code_link_recheck,
    code_links,
    path_lessons,
)
from server.memory.domain.event_refs import CUE_VERSION
from server.memory.store.code_links import LinkRow, link_row
from server.memory.workers import code_links as link_worker
from server.settings import settings
from tests.unit import test_code_tier_problem as tier_problem
from tests.unit import test_repo_listings_derive_once as listings
from tests.unit.ch_fake import RecordingCH
from tests.unit.code_fixtures import repo_config
from tests.unit.principals import acting_as

pytestmark = pytest.mark.asyncio

derivations = listings.derivations
_member, _memory, _page_row = listings._member, listings._memory, listings._page_row
ENTRIES, PAGE = listings.ENTRIES, listings.PAGE_BRANCH

WHO = ("a", "-", "-")  # agent, user_id, session_id of every memory here


def _link(head: dict[str, Any], cns: str, state: str, **fields: Any) -> LinkRow:
    """A link made from `head` as it is now, to a definition in `cns`."""
    return link_row(
        namespace=head["namespace"],
        agent=head["agent"],
        user_id=head["user_id"],
        session_id=head["session_id"],
        memory_key=head["memory_key"],
        memory_id=head["mid"],
        code_namespace=cns,
        inputs_hash=code_link_reads.memory_inputs(head, cns),
        path="src/io/reader.py",
        qualified_name="src.io.reader::Reader::read_rows",
        state=state,
        complete=1,
        **fields,
    )


def _hit(key: str) -> Any:
    hit = _MemorySearchHit(
        memory_key=key, memory_type="semantic", content_excerpt="x", distance=0.0, similarity=1.0
    )
    hit._row_identity = WHO
    return hit


# memory key -> (the repository its tag names, the trunk its link is in, the link's state)
LINKED = {
    "widgets-changed": ("acme/widgets", "code-widgets", "changed"),
    "widgets-fresh": ("acme/widgets", "code-widgets", "fresh"),
    "widgets-gone": ("acme/widgets", "code-widgets", "missing"),
    "gears-gone": ("acme/gears", "code-gears", "missing"),  # no grant on the trunk
    "vault-gone": ("acme/vault", "code-vault", "missing"),  # restricted and closed
}


def _linked_memories(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Search hits of the caller's memory namespace: one per memory of `LINKED`, one
    whose link was made when it was tagged with another repository, and one with no
    link. The link store serves their links and heads."""
    heads = {k: _memory(k, "x", repo) for k, (repo, _, _) in LINKED.items()}
    links = [_link(heads[k], cns, state) for k, (_, cns, state) in LINKED.items()]
    heads["retagged"] = _memory("retagged", "x", "acme/gears")
    was = _memory("retagged", "x", "acme/widgets")
    links.append(_link(was, "code-widgets", "missing"))

    async def live_links(org: str, idents: list[Any]) -> list[LinkRow]:
        return links

    async def served_heads(org: str, keys: list[tuple[str, str]]) -> list[dict[str, Any]]:
        return [heads[key] for _, key in keys]

    async def policies(org: str, namespaces: list[str]) -> dict[str, str]:
        return {}

    monkeypatch.setattr(code_link_reads.store, "live_links", live_links)
    monkeypatch.setattr(code_link_reads.store, "served_heads", served_heads)
    monkeypatch.setattr(code_link_reads.store, "code_change_policies", policies)
    monkeypatch.setattr(settings, "memory_code_links_enabled", True)
    return [_hit(k) for k in (*LINKED, "retagged", "unlinked")]


async def _annotated(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """(memory key, code state) of the hits a search of the caller's namespace keeps."""
    hits = _linked_memories(monkeypatch)
    with acting_as(_member()):
        await code_link_reads.annotate_hits(
            MemorySearchInput(org="o", namespace="personal", query="q"), hits
        )
    return [(h.memory_key, h.code_state) for h in hits]


async def test_a_search_hit_shows_its_worst_link_in_a_repository_the_caller_may_read(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hit whose code is gone from a repository the caller may read is left out. One
    whose link is in a repository the caller may not read stays, with no state: whether
    it goes must not say that code is gone."""
    assert await _annotated(monkeypatch) == [
        ("widgets-changed", "changed"),
        ("widgets-fresh", "fresh"),
        ("gears-gone", ""),
        ("vault-gone", ""),
        ("retagged", ""),  # its link is of the memory as it was
        ("unlinked", ""),
    ]


async def test_a_search_annotation_derives_the_configured_entries_once(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each linked hit's memory is asked for the trunk its tag names, and the gate for
    each repository a link is in."""
    await _annotated(monkeypatch)
    assert derivations == [1], f"one search derived the operator's entries {derivations[0]} times"


async def _hit_memories(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, list[str]]]:
    """(memory key, the states of its current links) of each hit that holds a link."""
    hits = _linked_memories(monkeypatch)
    search = MemorySearchInput(org="o", namespace="personal", query="q")
    with acting_as(_member()):
        memories = await code_link_reads.hit_memories(search, hits)
    return [(m["memory_key"], [a["state"] for a in m["links"]]) for m in memories if m]


async def test_a_hits_memory_carries_the_links_made_from_it_as_it_is_now(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    assert await _hit_memories(monkeypatch) == [
        *[(key, [state]) for key, (_, _, state) in LINKED.items()],
        ("retagged", []),
    ]


async def test_the_memories_of_search_hits_derive_the_configured_entries_once(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Whether a repository is indexed, then each linked hit's memory is asked for the
    trunk its tag names."""
    await _hit_memories(monkeypatch)
    assert derivations == [1], f"one read derived the operator's entries {derivations[0]} times"


def _directory_row(namespace: str, kind: str, visibility: str) -> dict[str, Any]:
    return {
        "namespace": namespace,
        "description": "",
        "kind": kind,
        "owner_email": "",
        "requires_approval": False,
        "visibility": visibility,
        "join_policy": "approval",
        "created_at": "2026-01-01 00:00:00",
        "member_count": 1,
    }


async def _browsed(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, str]]:
    """(namespace, repository, branch) of the directory rows an org's member pages
    through: a memory namespace, four operator entries, the branch added from the page,
    and a code row no entry is configured for."""
    rows = [
        _directory_row("billing", "memory", "public"),
        _directory_row("code-widgets", "code", "public"),
        _directory_row("code-widgets-26-1", "code", "private"),
        _directory_row("code-gears", "code", "private"),
        _directory_row("code-safe", "code", "private"),
        _directory_row("code-widgets-25-3", "code", "private"),
        _directory_row("code-retired", "code", "private"),
    ]
    RecordingCH(strict=False).on("FROM (SELECT * FROM loom.namespaces FINAL)", rows).install(
        monkeypatch, "server.identity.app.namespace"
    )
    monkeypatch.setattr(namespace_app, "resolve_subject", lambda _: None)
    out = await namespace_app.handle_namespace_browse(NamespaceBrowseInput(org="o"))
    return [(r.namespace, r.repo, r.branch) for r in out.rows]


async def test_a_directory_row_of_a_repository_names_it_and_its_branch(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    assert await _browsed(monkeypatch) == [
        ("billing", "", ""),
        ("code-widgets", "acme/widgets", "main"),
        ("code-widgets-26-1", "acme/widgets", "26.1"),
        ("code-gears", "acme/gears", "main"),
        ("code-safe", "acme/safe", "main"),
        ("code-widgets-25-3", "acme/widgets", "25.3"),
        ("code-retired", "", ""),
    ]


async def test_the_directory_derives_the_configured_entries_once_for_its_rows(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The restricted names, then each code row is asked for the entry it is a branch
    of."""
    await _browsed(monkeypatch)
    assert derivations == [1], f"one page derived the operator's entries {derivations[0]} times"


async def _current(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """(memory id, state) of the links that are of their stored memory as it is now."""
    heads = [_memory(k, "x", repo) for k, (repo, _, _) in LINKED.items()]
    links = [_link(h, LINKED[h["memory_key"]][1], LINKED[h["memory_key"]][2]) for h in heads]
    retagged = _memory("retagged", "x", "acme/gears")
    links.append(_link(_memory("retagged", "x", "acme/widgets"), "code-widgets", "fresh"))

    async def heads_by_identity(org: str, identities: list[Any]) -> list[dict[str, Any]]:
        return [*heads, retagged]

    monkeypatch.setattr(code_link_reads.store, "heads_by_identity", heads_by_identity)
    kept = await code_link_reads.current_links("o", links)
    return [(a["memory_id"], a["state"]) for a in kept]


async def test_the_links_kept_are_those_made_from_their_memory_as_it_is_now(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    assert await _current(monkeypatch) == [
        (f"id-{key}", state) for key, (_, _, state) in LINKED.items()
    ]


async def test_the_links_of_stored_memories_derive_the_configured_entries_once(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each memory is asked for the trunk its tag names."""
    await _current(monkeypatch)
    assert derivations == [1], f"one read derived the operator's entries {derivations[0]} times"


async def _lesson_reads(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, list[str]]]:
    """(memory namespace, path, the trunk whose links are read) of each read a code
    answer's lessons make: a search of a release branch that names the caller's memory
    namespace and a branch of another repository the caller holds a grant on."""
    reads: list[tuple[str, str, list[str]]] = []

    async def listing_rows(inp: Any) -> tuple[list[Any], bool]:
        reads.append((inp.namespace, inp.path, list(inp.extra_namespaces)))
        return [], False

    monkeypatch.setattr(path_lessons, "listing_rows", listing_rows)
    search = CodeSearchInput(
        org="o",
        namespace="code-widgets-26-1",
        query="q",
        lesson_namespaces=["personal", "code-gears-25-8"],
    )
    with acting_as(_member()):
        await result_lessons.lessons_for(search, ["a.py", "b.py"], time.monotonic())
    return reads


async def test_a_code_answers_lessons_are_read_in_its_repositorys_trunk(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    """From the caller's memory namespace, by the links in the trunk of the branch
    searched; a branch of another repository would bring its links to a file of the same
    name, and is left out."""
    assert await _lesson_reads(monkeypatch) == [
        ("personal", "a.py", ["code-widgets"]),
        ("personal", "b.py", ["code-widgets"]),
    ]


async def test_a_code_answers_lessons_derive_the_configured_entries_once(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The namespace searched and each lesson namespace are asked for their trunk, and
    the gate for each."""
    await _lesson_reads(monkeypatch)
    assert derivations == [1], f"one answer derived the operator's entries {derivations[0]} times"


# ---- worker and timer passes ----------------------------------------------------------


async def _nothing(*_: Any, **__: Any) -> None:
    return None


def _queued(key: str, namespace: str, *repositories: str, org: str = "o") -> dict[str, Any]:
    """A queued memory head that names code, written in `namespace` of `org`."""
    return _memory(key, "`Reader.read_rows` retries twice.", *repositories) | {
        "org": org,
        "namespace": namespace,
        "status": "active",
        "tombstoned_at": None,
    }


# a branch a member adds from the Repositories page while a pass runs
ADDED = ("o", "code-widgets-24-8")
QUEUED = [
    _queued("widgets", "personal", "acme/widgets"),
    _queued("gears", "personal", "acme/gears"),
    _queued("untagged", "personal"),
    _queued("on-a-branch", "code-widgets-26-1"),  # written in a branch's code namespace
    _queued("on-the-added-branch", ADDED[1]),
    _queued("other-org", "notes", "acme/widgets", org="p"),
]
# the repositories that hold a memory link; nothing configures `code-retired` any more
LINKED_REPOSITORIES = [
    ("o", "code-gears"),
    ("o", "code-retired"),
    ("o", "code-widgets"),
    ("p", "code-p-widgets"),
]


async def _link_pass(monkeypatch: pytest.MonkeyPatch) -> tuple[list[Any], list[Any]]:
    """One pass of the link worker over `QUEUED` and `LINKED_REPOSITORIES`: (org, trunk,
    memory keys) of each group it links, and the repositories it rechecks. The read of
    the queue is where the registry gains the branch `ADDED`."""
    cursors = {
        "queue": json.dumps([100, 0, "", "", "", "", "", ""]),
        "backfill": '{"done": true}',
        "repos": json.dumps([[e["org"], e["namespace"]] for e in ENTRIES] + [[*PAGE]]),
        "sweep": json.dumps({"done_at": 4e9}),
        "event_backfill": json.dumps({"done": True, "caught_up": True, "cue_version": CUE_VERSION}),
        "event_sweep": json.dumps({"done_at": 4e9}),
    }
    linked: list[tuple[str, str, list[str]]] = []
    rechecked: list[tuple[str, str]] = []

    async def link_cursor(name: str, *, namespace: str) -> str:
        return cursors[name]

    async def set_link_cursor(name: str, value: str, *, namespace: str) -> None:
        cursors[name] = value

    async def queue_horizon() -> int:
        return 0

    async def queued(after: Any, limit: int, namespaces: list[str], *, lag_s: int) -> Any:
        page = frozenset({PAGE, ADDED})
        rows = [_page_row(PAGE[1], "25.3"), _page_row(ADDED[1], "24.8")]
        repos.set_registry_repos(rows, page)
        positions = [
            (101, i, h["org"], h["namespace"], "a", "-", "-", h["memory_key"])
            for i, h in enumerate(QUEUED)
        ]
        return QUEUED, positions, positions[-1]

    async def for_memories(org: str, ids: list[str]) -> list[LinkRow]:
        return []

    async def memory_heads(org: str, ids: list[str]) -> list[dict[str, Any]]:
        return [h for h in QUEUED if h["org"] == org and h["mid"] in ids]

    async def link(org: str, cns: str, memories: list[Any], *_: Any) -> tuple[list[Any], list[Any]]:
        linked.append((org, cns, [m["memory_key"] for m in memories]))
        return [], []

    async def code_namespaces() -> list[tuple[str, str]]:
        return LINKED_REPOSITORIES

    async def recheck(org: str, cns: str, *_: Any) -> None:
        rechecked.append((org, cns))

    @contextlib.asynccontextmanager
    async def lease(name: str, *, wait_s: float | None = None) -> AsyncIterator[None]:
        yield

    monkeypatch.setattr(code_links.code, "refresh_repos", _nothing)
    monkeypatch.setattr(code_links.code, "link_cursor", link_cursor)
    monkeypatch.setattr(code_links.code, "set_link_cursor", set_link_cursor)
    monkeypatch.setattr(code_link_pass.repository_locks, "lease", lease)
    monkeypatch.setattr(code_links.store, "queue_horizon", queue_horizon)
    monkeypatch.setattr(code_links.store, "queued_memories", queued)
    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    monkeypatch.setattr(code_links.store, "memory_heads", memory_heads)
    monkeypatch.setattr(code_links.store, "insert", _nothing)
    monkeypatch.setattr(code_links.store, "code_namespaces", code_namespaces)
    monkeypatch.setattr(code_links, "_link", link)
    monkeypatch.setattr(code_link_recheck, "_recheck_repository", recheck)
    monkeypatch.setattr(code_link_recheck, "_passes", iter(range(0, 1)))
    out = await link_worker.run_pass()
    assert not out["errors"], out
    return linked, rechecked


async def test_a_link_pass_links_each_memory_in_its_trunk_and_rechecks_what_is_configured(
    derivations: list[int], mirror_here: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A memory is linked in the trunk of the repository its tag names, or of the code
    namespace it is written in: an operator's branch, and a branch added from the page
    after the pass began. One that names no repository is not linked, and a repository
    no longer configured is not rechecked."""
    linked, rechecked = await _link_pass(monkeypatch)
    assert linked == [
        ("o", "code-widgets", ["widgets", "on-a-branch", "on-the-added-branch"]),
        ("o", "code-gears", ["gears"]),
        ("p", "code-p-widgets", ["other-org"]),
    ]
    assert rechecked == [("o", "code-gears"), ("o", "code-widgets"), ("p", "code-p-widgets")]


async def test_a_link_pass_derives_the_configured_entries_once(
    derivations: list[int], mirror_here: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each queued memory is asked for its trunk, and each repository that holds a link
    whether it is still configured and whether its mirror is on this host."""
    await _link_pass(monkeypatch)
    assert derivations == [1], f"one pass derived the operator's entries {derivations[0]} times"


def _watch(namespace: str, commit: str) -> Any:
    return SimpleNamespace(org="o", namespace=namespace, commit_sha=commit, inbox="reviews")


async def _notified(monkeypatch: pytest.MonkeyPatch) -> tuple[Any, list[tuple[str, str, str]]]:
    """One pass of the watch notifier: its result, and (namespace, commit, the
    repository its coverage was read for) of each watch it delivered."""
    pending = [
        _watch("code-gears", "c1"),
        _watch("code-retired", "c2"),  # nothing configures it any more
        _watch("code-widgets", "c3"),
        _watch("code-widgets", "c4"),
        _watch("code-widgets-25-3", "c5"),  # the branch added from the page
    ]
    delivered: list[tuple[str, str, str]] = []

    async def pending_watches(*, limit: int, refused: Any = ()) -> list[Any]:
        return pending

    async def states(self: Any, pairs: list[tuple[str, str]]) -> dict[Any, Any]:
        return {}

    from server.code.domain.index import repos as entries

    async def coverage_for(cfg: Any, commit: str, state: Any) -> dict[str, Any]:
        assert entries._block() is not None  # each watch's work inside the pass's block
        return {"ready": commit != "c4", "repo": cfg.repo}

    async def deliver(watch: Any, coverage: dict[str, Any]) -> tuple[bool, Any]:
        assert entries._block() is not None
        delivered.append((watch.namespace, watch.commit_sha, coverage["repo"]))
        return True, watch

    monkeypatch.setattr(watches.repo, "pending_watches", pending_watches)
    monkeypatch.setattr("server.code.store.index.CodeRepo.all_state_many", states)
    monkeypatch.setattr(watches, "coverage_for", coverage_for)
    monkeypatch.setattr(watches, "deliver", deliver)
    return await watches.notify_once(), delivered


async def test_a_watch_is_delivered_once_its_repository_covers_the_commit(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    result, delivered = await _notified(monkeypatch)
    assert delivered == [
        ("code-gears", "c1", "acme/gears"),
        ("code-widgets", "c3", "acme/widgets"),
        ("code-widgets-25-3", "c5", "acme/widgets"),
    ]
    assert (result.pending, result.delivered, result.emitted, result.unknown_namespace) == (
        5,
        3,
        3,
        1,
    )


async def test_a_notifier_pass_derives_the_configured_entries_once(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each namespace with a pending watch is asked for its entry, and each watch's
    coverage and delivery run inside the same block."""
    await _notified(monkeypatch)
    assert derivations == [1], f"one pass derived the operator's entries {derivations[0]} times"


class _Chunks:
    """The chunk stubs of the code index, for the embed pass: the keys of those in the
    namespaces a scan names, the rows of those keys, and what the pass asked for and
    wrote."""

    def __init__(self, stubs: list[dict[str, Any]]) -> None:
        self.stubs = stubs
        self.asked: list[tuple[str, str]] = []  # (namespace asked for vectors, path)
        self.written: list[dict[str, Any]] = []

    async def pending_embed_keys(
        self, table: str, scanned: list[tuple[str, str]], *_: Any, **__: Any
    ) -> list[dict[str, Any]]:
        if table != "code_chunks":
            return []
        return [s for s in self.stubs if (s["org"], s["namespace"]) in scanned]

    async def live_stub_keys(self, table: str, model: str, keys: Any, *_: Any) -> Any:
        return keys

    async def pending_embed_rows_by_keys(self, table: str, model: str, keys: Any, *_: Any) -> Any:
        return keys

    async def published_chunks_behind(self, org: str, ns: str) -> bool:
        return False

    async def embeddings_for_texts(self, org: str, ns: str, *, path: str, **_: Any) -> list[Any]:
        self.asked.append((ns, path))
        return []

    def tombstone_of(self, table: str, live: dict[str, Any]) -> dict[str, Any]:
        return dict(live)

    async def insert_rows(self, table: str, rows: list[Any]) -> None:
        self.written += rows


class _Embedder:
    model_name = "test-model"

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        return [[0.5, 0.5] for _ in texts]


# each release branch of `acme/widgets` copies the vectors its trunk already holds
REUSING = [
    e | {"embed_reuse_from": "code-widgets"} if e["namespace"].startswith("code-widgets-2") else e
    for e in ENTRIES
]


async def _embedded(monkeypatch: pytest.MonkeyPatch) -> tuple[Any, _Chunks]:
    """One embed pass, the first of its process, over a chunk stub in each of five
    namespaces of org `o` and one in a namespace no entry configures: its result, and
    the store it read and wrote."""
    from server.code.store import index as code_store
    from server.embedding import embedder

    async def no_org() -> frozenset[str]:
        return frozenset()

    async def no(*_: Any) -> bool:
        return False

    namespaces = (
        "code-widgets-26-1",
        "code-widgets",
        "code-widgets-26-2",
        "code-gears",
        PAGE[1],
        "code-x",
    )
    chunks = _Chunks(
        [
            {
                "org": "o",
                "namespace": ns,
                "path": f"{ns}.py",
                "content_hash": "h1",
                "context_text": f"{ns}.py def f",
                "embedding_model": "test-model",
                "embed_attempts": 0,
                "version": version,
            }
            for version, ns in enumerate(namespaces, start=1)
        ]
    )
    monkeypatch.setattr(settings, "code_repos_json", json.dumps(REUSING))
    monkeypatch.setattr(code_store, "CodeRepo", lambda: chunks)
    monkeypatch.setattr(embedder, "get_embedder", _Embedder)
    monkeypatch.setattr(embed_recovery.customer, "switched_off_orgs", no_org)
    monkeypatch.setattr(embed_recovery.erasing, "being_erased", no)
    # what a pass keeps in its process: the scan's watermark, the last full scan, and
    # each namespace whose vectors landed
    monkeypatch.setattr(embed_recovery, "_watermark", {})
    monkeypatch.setattr(embed_recovery, "_full_scan_at", 0.0)
    monkeypatch.setattr(embed_recovery, "_unpublished", set())
    result = await embed_recovery.run_pass()
    assert not result.errors, result.errors
    return result, chunks


async def test_an_embed_pass_looks_for_a_branchs_vectors_where_its_entry_says(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only an entry that names `embed_reuse_from` is looked up there; the trunk, another
    repository and the branch added from the page are embedded outright, and a namespace
    no entry configures is not scanned."""
    result, chunks = await _embedded(monkeypatch)
    assert chunks.asked == [
        ("code-widgets", "code-widgets-26-1.py"),
        ("code-widgets", "code-widgets-26-2.py"),
    ]
    assert result.chunks_embedded == 5
    assert [r["namespace"] for r in chunks.written] == [
        "code-widgets-26-1",
        "code-widgets",
        "code-widgets-26-2",
        "code-gears",
        PAGE[1],
    ]


async def test_an_embed_pass_derives_the_configured_entries_once(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pass lists the entries to scan, then asks each namespace with a chunk to embed
    for the entry that says where its vectors may be copied from."""
    await _embedded(monkeypatch)
    assert derivations == [1], f"one pass derived the operator's entries {derivations[0]} times"


@pytest.fixture
def clones(
    derivations: list[int], monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> Iterator[dict[str, str]]:
    """Each repository's bare clone as a directory of this host that others may read, by
    repository; the branch added from the page has none."""
    dirs = {e["repo"]: str(tmp_path / f"{e['repo'].split('/')[1]}.git") for e in ENTRIES}
    for d in dirs.values():
        os.mkdir(d)
        os.chmod(d, 0o755)
    entries = [e | {"git_dir": dirs[e["repo"]]} for e in ENTRIES]
    monkeypatch.setattr(settings, "code_repos_json", json.dumps(entries))
    yield dirs


def _modes(clones: dict[str, str]) -> dict[str, int]:
    return {repo: stat.S_IMODE(os.stat(d).st_mode) for repo, d in clones.items()}


# `acme/safe` and `acme/vault` are restricted by their entries; a maintainer restricts
# `acme/gears` while the pass or round runs
RESTRICTED_MODES = {
    "acme/widgets": 0o755,
    "acme/gears": 0o700,
    "acme/safe": 0o700,
    "acme/vault": 0o700,
}


def _restrict_gears() -> None:
    """The registry as a later read finds it: a maintainer's access row restricts an
    operator entry of `acme/gears`."""
    access = repo_config(
        org="o", namespace="code-gears-25-8", classification="restricted", row_kind="access"
    )
    repos.set_registry_repos([access, _page_row(PAGE[1], "25.3")], frozenset({PAGE}))


async def _host_round(monkeypatch: pytest.MonkeyPatch) -> None:
    """One round of a host's mirror loop; the first mirror's fetch is where the registry
    gains the maintainer's restriction."""

    async def fetch_round(git_dir: str, cfgs: list[Any]) -> None:
        _restrict_gears()

    monkeypatch.setattr(mirrors, "_fetch_round", fetch_round)
    monkeypatch.setattr(mirrors, "gc_if_due", _nothing)
    monkeypatch.setattr(mirrors, "sweep", _nothing)
    await mirrors.host_round()


async def test_a_host_round_closes_the_clone_of_each_restricted_entry(
    derivations: list[int], clones: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """By its entry, or by an access row a maintainer wrote after the round began."""
    await _host_round(monkeypatch)
    assert _modes(clones) == RESTRICTED_MODES


async def test_a_host_round_derives_the_configured_entries_once(
    derivations: list[int], clones: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each entry of a mirror this host holds is asked whether it is restricted."""
    await _host_round(monkeypatch)
    assert derivations == [1], f"one round derived the operator's entries {derivations[0]} times"


async def _ingest_pass(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """One ingest pass in which no remote has a new commit: the namespaces whose fetch
    it reached. The first entry's fetch is where the registry gains the maintainer's
    restriction; the branch added from the page is not active."""
    fetched: list[str] = []

    async def inactive() -> set[tuple[str, str]]:
        return {PAGE}

    async def fetch_entry(cfg: Any, *_: Any) -> bool:
        fetched.append(cfg.namespace)
        _restrict_gears()
        return False  # nothing new: the entry's pass ends here

    async def on(*_: Any) -> bool:
        return False

    monkeypatch.setattr(ingest_pass, "_inactive_namespaces", inactive)
    monkeypatch.setattr(ingest_pass, "_without_unsandboxed", lambda entries, result: entries)
    monkeypatch.setattr(ingest_pass, "prefetch_mirrors", _nothing)
    monkeypatch.setattr(ingest_pass, "fetch_entry", fetch_entry)
    monkeypatch.setattr(ingest_pass, "_record_tier_health", _nothing)
    monkeypatch.setattr(ingest_pass.customer, "switched_off", on)
    monkeypatch.setattr(ingest_pass.erasing, "being_erased", on)
    monkeypatch.setattr(registry, "ensure_registered", _nothing)
    result = await ingest_pass.run_pass()
    assert not result.errors, result.errors
    return fetched


async def test_an_ingest_pass_closes_the_clone_of_each_restricted_entry(
    derivations: list[int], clones: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Before the entry's fetch: by its entry, or by an access row a maintainer wrote
    after the pass began."""
    assert await _ingest_pass(monkeypatch) == [e["namespace"] for e in ENTRIES]
    assert _modes(clones) == RESTRICTED_MODES


async def test_an_ingest_pass_derives_the_configured_entries_once(
    derivations: list[int], clones: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each entry is asked whether it is restricted."""
    await _ingest_pass(monkeypatch)
    assert derivations == [1], f"one pass derived the operator's entries {derivations[0]} times"


@pytest.fixture
def failing(derivations: list[int], monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """A compiler tier that keeps failing on four entries of org `o` and on a namespace
    no entry is configured for; the directory row alone restricts `code-gears`."""
    namespaces = ("code-gears", "code-gears-25-8", "code-retired", "code-safe", "code-widgets")
    store = tier_problem._Store(
        [tier_problem._row(ns, "clang", tier_problem._failing(4)) for ns in namespaces], {}
    )
    monkeypatch.setattr("server.code.store.index.CodeRepo", lambda ch=None: store)
    failing_tiers.reset_for_tests()
    yield
    failing_tiers.reset_for_tests()


async def _failing_tiers() -> list[tuple[str, bool]]:
    """(namespace, restricted) of the failing tiers the refresh timer's read keeps."""
    await namespace_classification.restricted_set("o")
    namespace_classification.note_restricted("o", "code-gears")
    await failing_tiers.refresh_failing()
    return [(f.namespace, f.restricted) for f in failing_tiers._FAILING or ()]


def _problems() -> list[tuple[str, bool]]:
    """(namespace, restricted) of the failing tiers the health problem reads."""
    rows = failing_tiers.problem_rows(tier_problem.T0 + timedelta(hours=2)) or ()
    return sorted((r["namespace"], r["restricted"]) for r in rows)


async def test_a_failing_tier_is_restricted_by_its_entry_or_its_directory_row(
    derivations: list[int], failing: None
) -> None:
    """In the timer's snapshot, and again when the health problem reads it: a
    restriction made since the snapshot holds."""
    kept = [
        ("code-gears", True),
        ("code-gears-25-8", False),
        ("code-safe", True),
        ("code-widgets", False),
    ]
    assert await _failing_tiers() == kept
    assert _problems() == kept
    namespace_classification.note_restricted("o", "code-widgets")
    assert _problems() == [*kept[:3], ("code-widgets", True)]


async def test_the_failing_tiers_derive_the_configured_entries_once_a_read(
    derivations: list[int], failing: None
) -> None:
    """The timer's read lists the configured entries, then asks each failing tier's
    entry whether it is restricted. The health problem asks each one the snapshot holds
    as standard again."""
    await _failing_tiers()
    assert derivations == [1], f"one refresh derived the operator's entries {derivations[0]} times"
    derivations[0] = 0
    _problems()
    assert derivations == [1], f"one health read derived the entries {derivations[0]} times"
