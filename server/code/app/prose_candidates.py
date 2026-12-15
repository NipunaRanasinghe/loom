"""Read-only, current-index evidence for prose that names no exact code file."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any, Literal

from server.auth.authz import row_in_scope
from server.code.app import search
from server.code.app.common import (
    failing_tiers,
    mirror_fetch_overdue,
    require_code_intel,
    resolve_code_thresholds,
)
from server.code.app.index.pass_stream import SLICE_KEY
from server.code.app.index_status import published_clone_head
from server.code.domain.index.repos import RepoConfig, externally_indexed, repo_for_namespace
from server.code.domain.index.state import (
    SHIPMENT_KEY,
    STAGE_KEY,
    IndexState,
    shipment_unfinished,
)
from server.code.domain.units import CodeUnit
from server.code.store.index import CodeRepo
from server.core.ch import sequential_reads
from server.embedding.embedder import get_embedder
from server.memory.domain.decision_extract import governs
from server.operations.base import Role


@dataclass(frozen=True)
class CodeCandidate:
    path: str
    symbol: str
    start_line: int
    end_line: int
    excerpt: str


@dataclass
class CodeDiscovery:
    status: Literal["candidates", "abstained", "unavailable", "deferred"]
    namespace: str
    quote: str = ""
    note: str = ""
    as_of: dict[str, Any] = field(default_factory=dict)
    candidates: list[CodeCandidate] = field(default_factory=list)


async def discover_candidates(org: str, namespace: str, quote: str) -> CodeDiscovery:
    """Bound the entire read, including authorization, metadata and grounding.

    The caller supplies document quotations. Nothing here writes or verifies a link.
    """
    result = CodeDiscovery("unavailable", namespace, quote[:2000])
    try:
        async with asyncio.timeout(3):  # not a setting: fixed per-decision preview work limit
            await _discover(org, result)
    except TimeoutError:
        result.status, result.note = "deferred", "code discovery deadline reached"
        result.candidates.clear()
    except Exception:  # noqa: BLE001 — failed discovery never changes exact links or writes
        result.status, result.note = "unavailable", "could not read the code index"
        result.candidates.clear()
    return result


async def _discover(org: str, result: CodeDiscovery) -> None:
    ns = result.namespace
    # This in-process read gates access before fetching repository state.
    if not org or not ns or not await row_in_scope(org, ns, Role.VIEWER):
        result.note = "code index access unavailable"
        return
    require_code_intel()
    cfg = repo_for_namespace(org, ns)
    if cfg is None:
        result.note = "no repository index configured for this namespace"
        return
    repo = CodeRepo()
    state = await _publication(repo, org, ns, cfg)
    head = str((state.get("git_head") or {}).get("value") or "")
    if not head:
        result.note = "code index has no published commit"
        return
    settled = _settled(state, cfg)
    if settled[0] != head:
        result.status, result.note = "deferred", "code index publication is incomplete"
        return
    embedder = get_embedder()
    model = embedder.model_name
    threshold, noise, confident = await resolve_code_thresholds(org, ns)
    # The public handler persists queries in code-scoped traces and cursor pools.
    # Document quotations keep their source access boundary, even in a dry run.
    out = await search.search(
        repo,
        org,
        ns,
        query=result.quote,
        top_k=3,
        token_budget=1200,
        legs="hybrid",
        bodies="none",
        llm_legs="none",
        rerank_endpoint="none",
        embedder=embedder,
        embedding_model=model,
        abstain_threshold=threshold,
        noise_floor=noise,
        confident_similarity=confident,
        deadline_ms=1500,
    )
    if (
        out.partial
        or out.epistemic == "partial"
        or out.legs_timed_out
        or out.retrieval_work.get("literal_read_cut")
    ):
        result.status, result.note = "deferred", "retrieval or index freshness is incomplete"
        return
    units = [
        u for u in out.units[:3] if not out.abstain and u.namespace in ("", ns) and governs(u.path)
    ]
    rows = await repo.chunks_by_keys(org, ns, model, [(u.path, u.unit_id) for u in units])
    current = {(str(r["path"]), str(r["chunk_id"])): r for r in rows}
    for unit in units:
        if candidate := _ground(unit, current.get((unit.path, unit.unit_id))):
            result.candidates.append(candidate)
    if _settled(await _publication(repo, org, ns, cfg), cfg) != settled:
        result.candidates.clear()
        result.status, result.note = "deferred", "code index changed during discovery"
        return
    result.as_of = {"branch": cfg.git_branch, "commit": head, "status": "fresh"}
    if out.abstain:
        result.status = "abstained"
        result.note = out.abstain_reason or out.abstain_code or "search abstained"
    elif result.candidates:
        result.status = "candidates"
    elif out.units:
        result.status, result.note = (
            "deferred",
            "retrieved candidates have no current code evidence",
        )
    else:
        result.status, result.note = "abstained", "no code candidates returned"


async def _publication(repo: CodeRepo, org: str, ns: str, cfg: RepoConfig) -> IndexState:
    """The entry's publication rows as they are now. For an entry another Loom instance
    indexes the read is sequentially consistent: another process applies its shipments,
    and the row that names an unfinished one is written right before that shipment's
    first row of the index."""
    if not externally_indexed(cfg):
        return await repo.all_state(org, ns)
    with sequential_reads():
        return await repo.all_state(org, ns)


def _settled_head(state: IndexState, cfg: RepoConfig) -> str:
    """A completed index at its fetched branch tip, from uncached publication rows; ''
    when the index is not that. A shipped index that is half applied is not: its head
    and its published tip still name the commit before, over rows of the shipment's
    commit (`shipment_unfinished`)."""
    head = str((state.get("git_head") or {}).get("value") or "")
    clone = state.get("clone_head") or {}
    external = externally_indexed(cfg)
    if (
        published_clone_head(state, cfg.git_branch) != head
        or (state.get(SLICE_KEY) or {}).get("value")
        or (state.get(STAGE_KEY) or {}).get("value", "") not in ("", "ready")
        or mirror_fetch_overdue(clone.get("updated_at"), external=external)
        or failing_tiers(state, cfg, ingest_lag=0)
        or shipment_unfinished(state, external=external)
    ):
        return ""
    return head


def _settled(state: IndexState, cfg: RepoConfig) -> tuple[str, str]:
    """(`_settled_head`, the shipment the entry applied last), which a discovery compares
    before its reads and after them. A shipment that begins and ends in between is not
    unfinished at either read. It names itself as the last one applied, and a complete
    snapshot of the head's own commit leaves the head where it was."""
    return _settled_head(state, cfg), str((state.get(SHIPMENT_KEY) or {}).get("value") or "")


def _ground(unit: CodeUnit, row: dict[str, Any] | None) -> CodeCandidate | None:
    if row is None or not row.get("content"):
        return None
    start, end = int(row["start_line"]), int(row["end_line"])
    symbol = str(row.get("scope") or "")
    if (start, end) != (unit.start_line, unit.end_line) or symbol != unit.symbol:
        return None
    # Excerpts come from live source chunks, not generated descriptions or search cards.
    excerpt = "\n".join(str(row["content"]).splitlines()[:16])[:1600]
    return CodeCandidate(unit.path, symbol, start, end, excerpt)
