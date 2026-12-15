"""Has every index tier reached this commit?

A consumer that reviews a merged PR wants the compiler tiers' exact symbols and call
graph for the PR's merge commit, not the tree-sitter approximation the fast tier serves
minutes earlier. The watermarks alone cannot answer that: `scip_lag` counts commits
between a watermark and the branch tip, and on a busy branch new merges land faster than
the tier converges, so "lag 0" may never hold while every older merge is long covered.

The question is per commit: is the merge commit an ancestor of (or equal
to) each tier's watermark? One `git merge-base --is-ancestor` per tier on the
local mirror answers it. The answer for a (commit, watermark) pair never
changes, so it is memoized. A commit the mirror does not hold (not fetched
yet, or wrong repository) is `None` and never "covered".

A commit the fast tier has not reached answers as one the mirror does not hold: the
namespace says nothing about a commit outside its indexed head, here as in every
other read (`history_bound.contains`, which asks `covered`). `ready` turns true when
the index reaches the commit, which is all a poller waits for.

An entry another Loom instance indexes holds rows of two commits while a shipment is
half applied, and its state still names the commit before as its head: no commit is
covered or ready until the shipment has reached its end (`SHIPMENT_UNFINISHED`).
"""

from __future__ import annotations

import math
import re
from typing import Any

from server.core.ttl_cache import TtlCache
from server.observability import degradations

SHA_RE = re.compile(r"^[0-9a-fA-F]{7,40}$")

# (git_dir, commit, watermark) -> whether the commit is the watermark's ancestor. History
# does not change, so an answer never expires; the least recently read goes past the cap.
_MEMO: TtlCache[tuple[str, str, str], bool] = TtlCache(math.inf, name="code.covered", maxsize=4096)


# How far the index has moved past the commit. Immutable history, so memoized per pair:
# (git_dir, since, until) -> count / paths. A range's paths may run to the diff's 100,000,
# so the paths memo is also bounded by the paths it holds.
_COUNT_MEMO: TtlCache[tuple[str, str, str], int] = TtlCache(
    math.inf, name="code.commits_since", maxsize=4096
)
_PATHS_MEMO: TtlCache[tuple[str, str, str], list[str]] = TtlCache(
    math.inf,
    name="code.paths_since",
    maxsize=512,
    weigh=len,
    maxweight=400_000,
)
PATHS_CAP = 300
# What `waiting_on` names while the entry's state names an unfinished shipment.
SHIPMENT_UNFINISHED = "a shipment is being applied"
# What `waiting_on` names when such an entry's state could not be read.
STATE_UNREAD = "commit not checked: the index state could not be read"


async def _commits_since(git_dir: str, commit: str, watermark: str) -> int:
    from server.code.app.index import gitrepo

    if commit.lower() == watermark.lower():
        return 0
    if not git_dir:
        return -1
    key = (git_dir, commit.lower(), watermark.lower())
    known = _COUNT_MEMO.get(key)
    if known is not None:
        return known
    try:
        count = int(await gitrepo.commit_count_between(git_dir, commit, watermark))
    except Exception as e:  # noqa: BLE001 — unknown sha: -1, never a guess
        degradations.partial("git_mirror", "commits_since_unread", e)
        return -1
    _COUNT_MEMO.put(key, count)
    return count


async def _paths_since(git_dir: str, commit: str, head: str) -> list[str] | None:
    from server.code.app.index import gitrepo

    if commit.lower() == head.lower():
        return []
    if not git_dir:
        return None
    key = (git_dir, commit.lower(), head.lower())
    known = _PATHS_MEMO.get(key)
    if known is not None:
        return known
    try:
        paths = await gitrepo.diff_name_only(git_dir, commit, head, limit=100_000)
    except Exception as e:  # noqa: BLE001 — an unknown sha or a failed diff: None, never a guess
        degradations.partial("git_mirror", "paths_since_unread", e)
        return None
    _PATHS_MEMO.put(key, paths)
    return paths


def valid_commit(commit: str) -> bool:
    return bool(SHA_RE.match((commit or "").strip()))


async def covered(git_dir: str, commit: str, watermark: str) -> bool | None:
    """Whether `commit` is reachable from `watermark`; None when either is
    unknown to the mirror or the watermark is unset."""
    from server.code.app.index import gitrepo

    if not watermark:
        return None
    if commit.lower() == watermark.lower():
        return True
    if not git_dir:
        return None  # no mirror here to walk the history with
    key = (git_dir, commit.lower(), watermark.lower())
    known = _MEMO.get(key)
    if known is not None:
        return known
    try:
        got = await gitrepo.is_ancestor(git_dir, commit, watermark)
    except Exception as e:  # noqa: BLE001 — a timeout or a missing mirror is "unknown"
        degradations.partial("git_mirror", "ancestry_unread", e)
        return None
    if got is not None:
        _MEMO.put(key, got)
    return got


async def commit_coverage(
    git_dir: str,
    commit: str,
    git_head: str,
    tiers: list[dict[str, Any]],
    paths: list[str] | None = None,
    gap: str = "",
    unfinished: bool = False,
    unread: bool = False,
) -> dict[str, Any]:
    """The coverage block `code.index_status` returns for `commit`.

    `tiers` are the status's compiler tiers (producer, label, watermark_key,
    commit). Every tier whose watermark is set is required: `ready` is true
    only when the fast tier and all of them reach the commit. `waiting_on`
    names the tiers that do not yet, in the status's order. An empty `git_dir`
    is a host without the mirror; `gap` says why (`mirrors.history_dir`). `unfinished`:
    the entry's state names a shipment that has not reached its end
    (`state.shipment_unfinished`); the index is then not the one `git_head` describes,
    and no tier is judged. `unread`: the state of an entry another Loom instance indexes
    could not be read, so whether a shipment is half applied is not known; no tier is
    judged either."""
    commit = (commit or "").strip()
    paths_asked = [p for p in (paths or []) if isinstance(p, str) and p][:2000]
    out: dict[str, Any] = {
        "commit": commit,
        "in_mirror": False,
        "fast": None,
        "tiers": [],
        "ready": False,
        "waiting_on": [],
        "commits_since": -1,
        "paths_changed_since": [],
        "paths_changed_count": -1,
        "paths_truncated": False,
        "paths_changed_overlap": [],
    }
    if not valid_commit(commit):
        out["waiting_on"] = ["invalid commit"]
        return out
    if unfinished or unread:
        out["waiting_on"] = [SHIPMENT_UNFINISHED if unfinished else STATE_UNREAD]
        return out
    fast = await covered(git_dir, commit, git_head)
    # Not known to be inside the indexed head (outside it, or the mirror did not answer):
    # every tier answers as for a commit the mirror lacks, a compiler tier that runs
    # ahead of the fast tier included.
    outside = bool(git_head) and fast is not True
    if outside:
        fast = None
    out["fast"] = fast
    if fast:
        # The drift a reviewer of this commit has to know, up to the fast tier's head.
        # A compiler tier may run ahead of it (it follows the mirror's branch head),
        # but `ready` still needs the fast tier, so its head is the drift that matters.
        out["commits_since"] = await _commits_since(git_dir, commit, git_head)
        paths = await _paths_since(git_dir, commit, git_head)
        if paths is not None:
            out["paths_changed_count"] = len(paths)
            out["paths_changed_since"] = paths[:PATHS_CAP]
            out["paths_truncated"] = len(paths) > PATHS_CAP
            if paths_asked:
                # the reviewer's own files that a later merge changed (usually none)
                moved = set(paths)
                out["paths_changed_overlap"] = [p for p in paths_asked if p in moved]
    waiting: list[str] = [] if fast else ["fast tier"]
    known = fast is not None
    for t in tiers:
        wm = str(t.get("commit") or "")
        cov = await covered(git_dir, commit, wm) if wm and not outside else None
        known = known or cov is not None
        out["tiers"].append(
            {
                "producer": t.get("producer", ""),
                "label": t.get("label", ""),
                "watermark_key": t.get("watermark_key", ""),
                "watermark": wm,
                "covered": cov,
                "commits_since": await _commits_since(git_dir, commit, wm) if cov else -1,
            }
        )
        if wm and not cov:
            waiting.append(str(t.get("label") or t.get("producer") or t.get("watermark_key")))
    out["in_mirror"] = known
    if not known:
        waiting = [
            f"commit not checked: {gap or 'no git mirror on this host'}"
            if not git_dir
            else "commit not in the index's mirror yet"
        ]
    out["waiting_on"] = waiting
    out["ready"] = known and not waiting
    return out


def reset() -> None:
    """Test seam."""
    _MEMO.clear()
    _COUNT_MEMO.clear()
    _PATHS_MEMO.clear()
