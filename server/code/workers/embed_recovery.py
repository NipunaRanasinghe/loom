"""Embedding recovery for the code plane (mirror of the memory plane's
embedding worker).

The ingest path embeds inline and degrades to `embedding_dim = 0` stub rows
on provider failure; retrieval filters `embedding_dim > 0`, so stubs are
invisible until this loop fills them. Per-text fallback on batch failure so
one poison text can't fail its neighbours; rows that exhaust
`code_embed_max_attempts` are poisoned (`embed_failed_at` set) and left to
the lexical leg.

The pass polls the work, not the tables. One key scan per
table per pass covers every configured repo, keyed above a version
watermark (the newest stub version the previous scan returned) so the stub
versions of rows already replaced are not read again; the full rows are
read under FINAL by exact key only for the keys the scan returned; the
replacement rows go out in one insert per table per pass. A pass that
found nothing marks itself idle (`pass_context.mark_idle`), and the
supervisor sleeps `code_embed_recovery_idle_interval_seconds`, instead of a
per-repo scan and a per-repo FINAL read every 30 s whatever the backlog.

Vectors written here change the shared `table_counts` and `coverage` rows, which
only an ingest pass that indexed a commit republishes. So the first pass that
finds a namespace it embedded with no stubs left republishes both rows for it,
whatever other namespaces still have to embed, and a full-scan pass notes any
namespace whose published rows trail its chunks.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

from server.clients._http_errors import CredentialsRefused, refused_credentials, refused_key
from server.code.app.index import erasing
from server.core import org_registry
from server.core.ch import sequential_reads
from server.core.datetimes import naive_utc_now
from server.core.errors import caller_text
from server.llm import customer
from server.settings import settings
from server.workers import pass_context
from server.workers.status import record_pass, set_worker_identity

logger = logging.getLogger("loom.workers.code_embed_recovery")


def _batch() -> int:
    """`LOOM_CODE_EMBED_RECOVERY_BATCH` — keys per configured
    repo per scan and texts per embed call."""
    return int(settings.code_embed_recovery_batch)


# Keys per FINAL read: the bound for a keyed batch read.
_KEYS_PER_READ = 500
_TABLES: tuple[tuple[str, Callable[[dict[str, Any]], str]], ...] = (
    ("code_chunks", lambda r: str(r.get("context_text") or r.get("content") or "")),
    ("code_summaries", lambda r: str(r.get("summary") or "")),
)

# The watermark per table — the newest `version` the key scan
# returned — and the slow clock that owes a scan from version 0. Module
# state, like the embedding worker's orphan clock: one
# watermark per process, wherever the supervisor runs the pass.
_watermark: dict[str, int] = {}
_full_scan_at: float = 0.0
# The (org, namespace) pairs whose chunks this process embedded since their
# counts and coverage rows were last republished.
_unpublished: set[tuple[str, str]] = set()
# The orgs whose embed calls the provider refused, and when: their repositories are left
# out of the scans until the first refusal's wait (`_key_refused_wait_s()`) is over, so
# their stubs, which stay where the version-ordered scan reads first, do not fill the
# page of every pass meanwhile.
_key_refused_since: dict[str, float] = {}


def _key_refused_wait_s() -> int:
    """How long a refused org's repositories wait before it is asked again: one
    full-scan interval, its default when the setting is 0 (every pass from 0)."""
    wait = int(settings.code_embed_recovery_full_scan_seconds)
    if wait > 0:
        return wait
    field_info = type(settings).model_fields["code_embed_recovery_full_scan_seconds"]
    return int(field_info.default)


def _release_key_refused() -> tuple[set[str], bool]:
    """The refused orgs still waiting, and whether they were released this pass: once
    the first refusal's wait is over, all of them are asked again together, in one scan
    from version 0, since the watermark has moved past their stubs."""
    if _key_refused_since and (
        time.monotonic() - min(_key_refused_since.values()) >= _key_refused_wait_s()
    ):
        _key_refused_since.clear()
        return set(), True
    return set(_key_refused_since), False


def _full_scan_due(*, now: float | None = None) -> bool:
    """Whether this pass scans from version 0: the first pass after boot,
    once per `code_embed_recovery_full_scan_seconds`, or always when that
    clock is 0. Marks the run when it says yes."""
    global _full_scan_at
    every = int(settings.code_embed_recovery_full_scan_seconds)
    if every <= 0:
        return True
    t = time.monotonic() if now is None else now
    if _full_scan_at <= 0.0 or t - _full_scan_at >= every:
        _full_scan_at = t
        return True
    return False


@dataclass
class CodeEmbedRecoveryResult:
    chunks_embedded: int = 0
    summaries_embedded: int = 0
    failed: int = 0
    poisoned: int = 0
    # Stubs left as they are: their org was switched off during the pass.
    switched_off: int = 0
    # Stubs left as they are: the provider refused the credentials of their org's call.
    credentials_refused: int = 0
    # The orgs whose calls the provider refused this pass, with the refusal's status and
    # error code: not asked again in it, and left out of the next scans (`_key_refused_since`).
    key_refused: dict[str, str] = field(default_factory=dict)
    # Vectors copied from the namespace's `embed_reuse_from` instead of embedded.
    reused: int = 0
    rows_written: int = 0
    scans: int = 0
    keys_seen: int = 0
    full_scan: bool = False
    errors: list[str] = field(default_factory=list)
    # The namespaces this pass wrote chunk vectors to.
    chunks_landed: set[tuple[str, str]] = field(default_factory=set)

    @property
    def idle(self) -> bool:
        """No stub version above the watermark in either table. A pass that
        read keys and wrote nothing (stale versions of replaced rows) is not
        idle: there may be more behind them, and the busy cadence stays."""
        return self.keys_seen == 0


async def run_pass() -> CodeEmbedRecoveryResult:
    from server.code.domain.index.repos import derived_once

    result = CodeEmbedRecoveryResult()
    with record_pass("code_embed_recovery") as rec:
        # the entries to scan, then each namespace with a chunk is asked for its entry
        with derived_once():
            await _run(result)
        if result.idle:
            pass_context.mark_idle()
        rec.outcome = {
            "chunks_embedded": result.chunks_embedded,
            "summaries_embedded": result.summaries_embedded,
            "failed": result.failed,
            "poisoned": result.poisoned,
            "switched_off": result.switched_off,
            "credentials_refused": result.credentials_refused,
            "rows_written": result.rows_written,
            "scans": result.scans,
            "keys_seen": result.keys_seen,
            "full_scan": result.full_scan,
            "idle": result.idle,
        }
    return result


async def _run(result: CodeEmbedRecoveryResult) -> None:
    from server.code.domain.index.repos import configured_repos
    from server.code.store.index import CodeRepo
    from server.embedding.embedder import get_embedder

    repo = CodeRepo()
    embedder = get_embedder()
    max_attempts = settings.code_embed_max_attempts
    # A switched-off org's repositories are not scanned: their stubs wait,
    # attempts untouched, and the periodic full scan from zero finds them once
    # the org is back on (the watermark may have moved past them meanwhile).
    off = await customer.switched_off_orgs()
    # Nor are those of an org that is not active on this cell.
    refused = await org_registry.work_refused()
    if refused is None:  # a shut cell gate: nothing may be taken
        return
    waiting, released = _release_key_refused()
    result.full_scan = _full_scan_due() or released
    # A namespace being erased is not scanned either: a row written after the purge
    # would fail the erasure's residue check.
    repos = [
        (cfg.org, cfg.namespace)
        for cfg in configured_repos()
        if cfg.org not in off
        and cfg.org not in waiting
        and org_registry.takes_work(cfg.org, refused)
        and not await erasing.being_erased(cfg.org, cfg.namespace)
    ]
    for table, text_of in _TABLES:
        embedded = await _recover_table(
            table,
            repos,
            repo,
            embedder,
            max_attempts,
            result,
            text_of=text_of,
            from_zero=result.full_scan,
            refused=refused,
        )
        if table == "code_chunks":
            result.chunks_embedded += embedded
        else:
            result.summaries_embedded += embedded
    _key_refused_since.update(dict.fromkeys(result.key_refused, time.monotonic()))
    if result.full_scan:
        await _note_behind(repo, set(repos) - _unpublished, result)
    await _republish(repo, set(repos), embedder, max_attempts, result, refused)


async def _note_behind(
    repo: Any, repos: set[tuple[str, str]], result: CodeEmbedRecoveryResult
) -> None:
    """Notes each namespace whose published counts or coverage trail its chunks.
    `_unpublished` lives in memory, so a restart between the last vectors and the
    drain loses it. Every full-scan pass checks, idle or not: the first after a
    restart reads superseded stub versions from zero and is seldom idle."""
    for org, ns in sorted(repos):
        try:
            with sequential_reads():  # a lagging replica must not read a current row as behind
                behind = await repo.published_chunks_behind(org, ns)
            if behind:
                _unpublished.add((org, ns))
        except Exception as e:  # noqa: BLE001 — the next full scan reads it again
            logger.warning("code_embed_recovery: %s/%s counts not read: %s", org, ns, e)
            result.errors.append(f"{org}/{ns}: published counts: {caller_text(e)}")


async def _republish(
    repo: Any,
    repos: set[tuple[str, str]],
    embedder: Any,
    max_attempts: int,
    result: CodeEmbedRecoveryResult,
    refused: Sequence[str],
) -> None:
    """The counts and coverage rows of each drained namespace, as the ingest pass
    publishes them after a commit. A namespace this pass wrote no vectors to is
    drained when it has no stub left, whatever other namespaces still have to
    embed. An idle pass checks too: a failed insert can leave a live stub below
    the watermark. A namespace whose republish failed stays unpublished, so the
    next pass retries it. One this pass did not scan (removed, its org switched
    off, or its org's credentials refused) waits, so a removed one is never written
    after its purge."""
    for org, ns in sorted((_unpublished & repos) - result.chunks_landed):
        if not org_registry.takes_work(org, refused):
            continue
        try:
            with sequential_reads():  # a lagging replica must not replace a row with older figures
                if await repo.pending_embed_chunks(org, ns, embedder.model_name, max_attempts, 1):
                    continue  # its own stubs remain
                key = await _counts_key(repo, org, ns)
                if key is None:
                    continue  # a shipment is half applied: its end publishes them
                await repo.refresh_coverage(org, ns, must_land=True, fingerprint=key)
                await repo.refresh_table_counts(org, ns, must_land=True, fingerprint=key)
        except Exception as e:  # noqa: BLE001 — never fail a pass over a cache row
            logger.warning("code_embed_recovery: %s/%s not republished: %s", org, ns, e)
            result.errors.append(f"{org}/{ns}: republish: {caller_text(e)}")
            continue
        _unpublished.discard((org, ns))


async def _counts_key(repo: Any, org: str, ns: str) -> str | None:
    """The key the counts of `ns` are published under, as its readers hold it: for an
    entry another Loom instance indexes it holds the shipment marks too. None while such
    an entry's state names an unfinished shipment, when nothing is published."""
    from server.code.domain.index.repos import externally_indexed, repo_for_namespace
    from server.code.domain.index.state import shipment_unfinished
    from server.code.store.index import counts_fingerprint

    shipped = externally_indexed(repo_for_namespace(org, ns))
    state = await repo.all_state(org, ns)
    if shipment_unfinished(state, external=shipped):
        return None
    return counts_fingerprint(state, shipped=shipped)


# Scans a pass may chain while the pages hold only
# stale stub versions. A heal or a re-chunk leaves the superseded stub
# version of every row in the table (ReplacingMergeTree), and the flat scan
# returns those first; with one scan a pass, a pass would embed nothing while
# the backlog of stale versions ahead of the live stubs drained at one page
# per pass (stub versions can outnumber live stubs several-fold).
# The chain is bounded by wall time: dozens of chains × a keyed FINAL read per
# page on `code_summaries` would overrun the pass deadline, the supervisor
# would cancel the pass and the fetched rows would be lost.
# A page's keys pass through `live_stub_keys` (keyed argMax) so superseded
# versions never reach the FINAL row read, and the flat candidate scan stays
# cheap (a namespace-wide aggregate would read hundreds of MB a scan).
_MAX_SCANS_PER_TABLE = 8


async def _recover_table(
    table: str,
    repos: list[tuple[str, str]],
    repo: Any,
    embedder: Any,
    max_attempts: int,
    result: CodeEmbedRecoveryResult,
    *,
    text_of: Callable[[dict[str, Any]], str],
    from_zero: bool,
    refused: Sequence[str],
) -> int:
    """One key scan for the table (`_batch()` keys per configured repo), the
    full rows in pages of `_KEYS_PER_READ` keys, one embed call per namespace
    and `_batch()` texts, one insert. A scan per round would re-read every
    repo's flag columns to find the next page while a backlog drains; one
    scan a pass reads them once — unless the page held only
    stale stub versions (rows FINAL says are already embedded): then the
    scan chains above its watermark, up to `_MAX_SCANS_PER_TABLE` a pass,
    until a page yields live stubs or the backlog ends."""
    floor = 0 if from_zero else int(_watermark.get(table, 0))
    limit = _batch() * max(1, len(repos))
    rows: list[dict[str, Any]] = []
    chain_started = time.monotonic()
    for scan_no in range(_MAX_SCANS_PER_TABLE):
        if (
            scan_no
            and time.monotonic() - chain_started > settings.code_embed_recovery_chain_budget_s
        ):
            break  # embed what the chain found; the watermark carries the rest over
        keys = await repo.pending_embed_keys(
            table,
            repos,
            embedder.model_name,
            max_attempts,
            limit,
            min_version=floor,
        )
        result.scans += 1
        if not keys:
            break
        result.keys_seen += len(keys)
        # Every stub version at or below the newest returned has now been
        # returned once (ORDER BY version), so the next scan starts above it.
        floor = max(int(k["version"]) for k in keys)
        _watermark[table] = floor
        # Drop the page's superseded versions with one keyed
        # aggregate before the FINAL row read pays for them.
        live: list[dict[str, Any]] = []
        for i in range(0, len(keys), _KEYS_PER_READ):
            live.extend(
                await repo.live_stub_keys(
                    table,
                    embedder.model_name,
                    keys[i : i + _KEYS_PER_READ],
                    max_attempts,
                )
            )
        for i in range(0, len(live), _KEYS_PER_READ):
            rows.extend(
                await repo.pending_embed_rows_by_keys(
                    table, embedder.model_name, live[i : i + _KEYS_PER_READ], max_attempts
                )
            )
        if rows or len(keys) < limit:
            break  # live work found, or the backlog is exhausted
    if not rows:
        return 0
    return await _embed_rows(
        repo,
        table,
        rows,
        embedder,
        text_of=text_of,
        max_attempts=max_attempts,
        result=result,
        refused=refused,
    )


# The failure recorded for a row with no text: providers reject an empty
# input, and there is nothing to retry until the row's content changes.
EMPTY_TEXT = "empty text: nothing to embed"


async def _vectors_for(
    embedder: Any, texts: list[str]
) -> tuple[dict[int, list[float]], dict[int, str]]:
    """`embed_many` for the batch's non-empty texts, per-text on its failure
    so one poison text cannot fail its neighbours; `(vectors, failures)` by
    index. An empty text is never sent: one would fail the whole batch. A
    refused call or an unread switch (`customer.HOLDS`) is not a text's failure
    and propagates, nor is a key the provider does not accept (`CredentialsRefused`):
    charging every row an attempt for it would mark them all failed before an operator
    fixes the key. A 403 stays each text's failure: a proxy in front of the provider can
    answer one text's content that way, and parking the org on it would stall it for
    good; it is stored as its status and code, never the provider's message."""
    failures: dict[int, str] = {i: EMPTY_TEXT for i, t in enumerate(texts) if not t.strip()}
    todo = [i for i in range(len(texts)) if i not in failures]
    if not todo:
        return {}, failures
    embed_many = getattr(embedder, "embed_many", None)
    if embed_many is not None:
        try:
            got = await embed_many([texts[i] for i in todo])
            if len(got) == len(todo):
                return dict(zip(todo, got, strict=True)), failures
        except customer.HOLDS:
            raise
        except Exception as e:  # noqa: BLE001 — a text's failure: fall back per-text
            if refused := refused_key(e):
                raise CredentialsRefused(refused) from None
            logger.warning("code_embed_recovery: batch failed (%s), per-text", e)
    from server.embedding.documents import embed_shrinking

    vectors: dict[int, list[float]] = {}
    for i in todo:
        try:
            vectors[i] = await embed_shrinking(embedder, texts[i])
        except customer.HOLDS:
            raise
        except Exception as e:  # noqa: BLE001 — one failing chunk must not fail its group
            if refused := refused_key(e):
                raise CredentialsRefused(refused) from None
            failures[i] = refused_credentials(e) or str(e)[:300]  # a 403: no key text
    return vectors, failures


async def _embed_rows(
    repo: Any,
    table: str,
    rows: list[dict[str, Any]],
    embedder: Any,
    *,
    text_of: Callable[[dict[str, Any]], str],
    max_attempts: int,
    result: CodeEmbedRecoveryResult,
    refused: Sequence[str],
) -> int:
    """Embed the pass's rows per `(org, namespace)` — the provider spans and
    spend stay attributed to the namespace — `_batch()` texts an embed call,
    and write every replacement row of the table in one insert. A switch gone
    stale mid-pass (`SwitchUnread`) stops the pass before that insert."""
    if not rows:
        return 0
    from server.code.app.index.embed_text import clip_for_embedding

    counter = getattr(embedder, "_count_tokens", None)
    replacements: list[dict[str, Any]] = []
    embedded = 0
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    landed: set[tuple[str, str]] = set()
    for r in rows:
        groups.setdefault((str(r["org"]), str(r["namespace"])), []).append(r)
    for (org, ns), whole in groups.items():
        if not org_registry.takes_work(org, refused):  # its stubs wait, attempts untouched
            continue
        set_worker_identity("code_embed_recovery", org=org, namespace=ns)
        pass_context.set_namespace(ns)
        batch = _batch()
        source = _reuse_source(table, org, ns)
        for start in range(0, len(whole), batch):
            group = whole[start : start + batch]
            texts = [clip_for_embedding(text_of(r), count_tokens=counter) for r in group]
            staged = await _group_vectors(repo, org, ns, source, group, texts, embedder, result)
            if staged is None:
                continue
            group, vectors, failures = staged
            embedded += _stage_replacements(
                repo, table, group, vectors, failures, max_attempts, result, replacements
            )
            if vectors:
                landed.add((org, ns))
    await repo.insert_rows(table, replacements)
    result.rows_written += len(replacements)
    if table == "code_chunks":
        _unpublished.update(landed)
        result.chunks_landed.update(landed)
    return embedded


def _reuse_source(table: str, org: str, ns: str) -> str:
    """The namespace a code namespace copies identical chunk vectors from
    (`embed_reuse_from`), or "" when none applies."""
    if table != "code_chunks":
        return ""
    from server.code.domain.index.repos import repo_for_namespace

    try:
        cfg = repo_for_namespace(org, ns)
    except Exception:  # noqa: BLE001 - no readable repo config means nothing to reuse
        return ""
    src = cfg.embed_reuse_from.strip() if cfg else ""
    return src if src and src != ns else ""


async def _reused_vectors(
    repo: Any, org: str, source: str, group: list[dict[str, Any]]
) -> dict[int, list[float]]:
    """`{index -> vector}` for the group's stubs whose path, content hash and stored
    context text match a live, embedded chunk in `source`, one lookup per path."""
    from server.code.app.index.embed_reuse import reusable_vectors

    by_path: dict[tuple[str, str], list[int]] = {}
    for i, r in enumerate(group):
        if (
            r.get("path")
            and r.get("content_hash")
            and r.get("context_text")
            and r.get("embedding_model")
        ):
            by_path.setdefault((str(r["path"]), str(r["embedding_model"])), []).append(i)
    out: dict[int, list[float]] = {}
    for (path, model), idx in by_path.items():
        found = await reusable_vectors(
            repo,
            org,
            source,
            embedding_model=model,
            path=path,
            content_hashes=[str(group[i]["content_hash"]) for i in idx],
            context_texts=[str(group[i]["context_text"]) for i in idx],
        )
        out.update({idx[j]: vec for j, vec in found.items()})
    return out


async def _group_vectors(
    repo: Any,
    org: str,
    ns: str,
    source: str,
    group: list[dict[str, Any]],
    texts: list[str],
    embedder: Any,
    result: CodeEmbedRecoveryResult,
) -> tuple[list[dict[str, Any]], dict[int, list[float]], dict[int, str]] | None:
    """The rows of one embed call to write, with their vectors and failures: vectors
    copied from `source` first, the rest embedded. None when the org is switched off
    or the provider refused its credentials and nothing was copied, so its stubs stay
    as they are."""
    reused = await _reused_vectors(repo, org, source, group) if source else {}
    result.reused += len(reused)
    todo = [i for i in range(len(group)) if i not in reused]
    vectors: dict[int, list[float]] = dict(reused)
    failures: dict[int, str] = {}
    if not todo:
        return group, vectors, failures
    if org in result.key_refused:  # refused earlier this pass
        result.credentials_refused += len(todo)
        return _only_reused(group, reused)
    try:
        with customer.for_org(org, namespace=ns):
            if not customer.names_one():
                failures = dict.fromkeys(todo, customer.NO_CUSTOMER)
            else:
                got, bad = await _vectors_for(embedder, [texts[i] for i in todo])
                vectors.update({todo[j]: vec for j, vec in got.items()})
                failures = {todo[j]: err for j, err in bad.items()}
    except customer.GROUP_HOLDS:
        # Switched off since the pass began, or the identity refused, asked to wait or
        # unread: the stubs it would embed stay as they are, no attempt spent.
        result.switched_off += len(todo)
        return _only_reused(group, reused)
    except CredentialsRefused as e:
        # The other orgs' groups go on; the failed leg is the pass's partial failure.
        result.credentials_refused += len(todo)
        result.key_refused[org] = e.args[0]  # Loom's own text: status and error code
        pass_context.note_failure(e, f"embed:{org}")
        return _only_reused(group, reused)
    return group, vectors, failures


def _only_reused(
    group: list[dict[str, Any]], reused: dict[int, list[float]]
) -> tuple[list[dict[str, Any]], dict[int, list[float]], dict[int, str]] | None:
    """The group's rows with a copied vector, the rest left as they are; None for none."""
    if not reused:
        return None
    kept = sorted(reused)
    return [group[i] for i in kept], {j: reused[i] for j, i in enumerate(kept)}, {}


def _stage_replacements(
    repo: Any,
    table: str,
    group: list[dict[str, Any]],
    vectors: dict[int, list[float]],
    failures: dict[int, str],
    max_attempts: int,
    result: CodeEmbedRecoveryResult,
    replacements: list[dict[str, Any]],
) -> int:
    """The replacement row per live stub of one embed call: the vector on
    success, the attempt count (and the poison stamp at the cap) otherwise."""
    embedded = 0
    for i, live in enumerate(group):
        # Mirror EVERY column onto the replacement row (RMT invariant),
        # then override the embed-state fields.
        row = repo.tombstone_of(table, live)  # full mirror + fresh version
        row["tombstoned_at"] = None
        if i in vectors:
            row["embedding"] = vectors[i]
            row["embedding_dim"] = len(vectors[i])
            row["embed_last_error"] = ""
            row["embed_failed_at"] = None
            embedded += 1
        else:
            attempts = int(live.get("embed_attempts") or 0) + 1
            row["embed_attempts"] = attempts
            row["embed_last_error"] = failures.get(i, "")
            result.failed += 1
            if attempts >= max_attempts or failures.get(i) in (EMPTY_TEXT, customer.NO_CUSTOMER):
                row["embed_failed_at"] = naive_utc_now()
                result.poisoned += 1
        replacements.append(row)
    return embedded
