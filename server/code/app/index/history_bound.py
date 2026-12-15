"""Where a namespace's indexed head sits in the merged-PR ledger's clock.

The ledger is filled from the forge up to now, whatever commit the index is at. An
index of an older checkout (a release branch, a pinned deployment, a bisect checkout)
therefore holds changes its code does not have. Each writer of `git_head` publishes the
`history_until` state row for the head it indexed (the ingest pass, `loom code
backfill`, the apply of an index another Loom instance ships, from the chain its
shipment carries), as does the `code_graph_stats` pass before it mines co-change rows, and the
ledger reads that rank or link by history compare `merged_at` with it
(`server.code.store.index.sql._head_bound`).

The bound is by ancestry, written as a time: the merge time of the newest ledger change
among the head's first-parent commits. A forge records a merge a second or more after
the merge commit's committer time, and tens of minutes after it under a merge queue, so
the head's committer time would leave out changes the head contains; it is used only
when the ledger names none of those commits.

A read that names a commit asks the mirror the same question directly (`contains`): the
namespace answers about a commit only when its indexed head contains it, and a commit
outside it reads as one the mirror does not hold.

A read of an unmerged change's head, a pull request's (`pull_head`) or a commit the
caller names (`placed`), is of a change outside every head, read against the index.
The mirror keeps a pull request's ref after the merge and holds the branch past the
indexed head, so a head merged after the indexed head reads as one the mirror lacks.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import Any

from server.code.app.index import commit_coverage, gitrepo, mirrors
from server.code.domain.index.state import IndexState
from server.code.store.index.sql import HISTORY_UNTIL_KEY
from server.core.ch import sequential_reads

logger = logging.getLogger("loom.code_index.history_bound")

# First-parent commits of the head searched for a change the ledger holds. A head
# further than this past the newest such change is bounded by its committer time.
CHAIN_COMMITS = 200


async def placement(git_dir: str, head: str, sha: str) -> bool | None:
    """Whether the indexed head `head` contains the commit `sha` (equal to it, or an
    ancestor of it on the mirror at `git_dir`); None when the mirror cannot place `sha`
    under the head (it lacks one of the two, git gave no answer, or this host has no
    mirror). A namespace with no head indexes nothing and bounds nothing."""
    return True if not head else await commit_coverage.covered(git_dir, sha, head)


async def contains(git_dir: str, head: str, sha: str) -> bool:
    """`placement` as the bound for a read that names a commit, as `_head_bound` is for
    a read of the ledger: a commit the mirror cannot place under the head is not
    contained."""
    return bool(await placement(git_dir, head, sha))


async def holds(
    repo: Any, org: str, ns: str, git_dir: str, sha: str, *, index_head: str | None = None
) -> bool:
    """`contains` against the namespace's indexed head, read now unless the caller
    passes the `index_head` it has just read."""
    head = await repo.get_state(org, ns, "git_head") if index_head is None else index_head
    return await contains(git_dir, head, sha)


async def placed(
    repo: Any,
    org: str,
    ns: str,
    git_dir: str,
    tip: str,
    sha: str,
    pr_number: int = 0,
    *,
    index_head: str | None = None,
) -> bool:
    """Whether `sha` is read as the head of an unmerged change. It is when the indexed
    head contains it (a change merged inside the head), or when it is off the
    namespace's branch and neither the ledger nor the items sync records `pr_number` as
    merged after the indexed head (a squash or a rebase leaves the head off the
    branch). A commit on the branch outside the indexed head is of a change merged
    after it, and one the mirror cannot place against the branch is not read either.
    `tip` is the branch's tip on the mirror, '' when the mirror lacks the branch. Both
    ancestry answers are of two commits, so the mirror is asked once per pair
    (`commit_coverage.covered`); the indexed head and the record are read every time,
    since either changes while the mirror stands still (unless the caller passes the
    `index_head` it has just read). A state or record read that fails raises."""
    if await holds(repo, org, ns, git_dir, sha, index_head=index_head):
        return True
    if await commit_coverage.covered(git_dir, sha, tip) is not False:
        return False  # on the branch after the indexed head, or git gave no answer
    return not (pr_number and await repo.merged_past_head(org, ns, pr_number))


async def pull_tips(
    repo: Any, org: str, ns: str, git_dir: str, branch: str, pr_number: int
) -> tuple[str, str, str]:
    """(pull head, branch tip, indexed head) of a read of an unmerged change. The head is
    the mirror's `refs/pull/N/head`; '' when the mirror lacks it, and for a pull request
    merged after the indexed head (`placed`). The tip is the mirror's
    `refs/heads/<branch>`, '' when it lacks the branch. One git process reads both. The
    indexed head is the namespace's `git_head` that `placed` judged the head against,
    '' when nothing is indexed or the mirror has no pull head to judge. A failed git,
    state or record read raises."""
    pull, base = gitrepo.pull_head_ref(pr_number), f"refs/heads/{branch}"
    tips = await gitrepo.ref_tips(git_dir, pull, base)
    head, tip = tips.get(pull, ""), tips.get(base, "")
    if not head:
        return "", tip, ""
    index_head = str(await repo.get_state(org, ns, "git_head") or "")
    ok = await placed(repo, org, ns, git_dir, tip, head, pr_number, index_head=index_head)
    return (head if ok else ""), tip, index_head


async def pull_head(repo: Any, org: str, ns: str, git_dir: str, branch: str, pr_number: int) -> str:
    """The pull head of `pull_tips`: '' when the mirror lacks it, and for a pull request
    merged after the indexed head."""
    return (await pull_tips(repo, org, ns, git_dir, branch, pr_number))[0]


async def resolve(git_dir: str, cfg: Any, repo: Any, head: str) -> int:
    """The bound for `head`, unix seconds: the merge time of the newest ledger change
    among its first `CHAIN_COMMITS` first-parent commits on the mirror at `git_dir`,
    else its committer time."""
    chain = await gitrepo.first_parent_times(git_dir, head, CHAIN_COMMITS)
    return await bound_of(cfg, repo, chain)


async def bound_of(cfg: Any, repo: Any, chain: Sequence[tuple[str, int]]) -> int:
    """The bound of the head whose first-parent commits are `chain` (`(sha, committer
    time)`, the head first), unix seconds: the merge time of the newest ledger change
    among them, else the head's committer time."""
    landed = await repo.newest_merge_among(cfg.org, cfg.namespace, [sha for sha, _ in chain])
    return int(landed or chain[0][1])


async def _indexed_head(cfg: Any, repo: Any) -> tuple[IndexState, str]:
    """The namespace's state rows and its indexed head, '' when nothing is indexed. The
    state is read with sequential consistency: the caller may have written `git_head` a
    moment ago, on another replica."""
    with sequential_reads():
        state: IndexState = await repo.all_state(cfg.org, cfg.namespace)
    return state, str((state.get("git_head") or {}).get("value") or "")


async def _write(cfg: Any, repo: Any, state: IndexState, head: str, until: str) -> None:
    """Write the `history_until` row for `head` (value = `until`, detail = `head`) unless
    `state` already holds it."""
    row = state.get(HISTORY_UNTIL_KEY) or {}
    if (row.get("value"), row.get("detail")) != (until, head):
        await repo.set_state(cfg.org, cfg.namespace, HISTORY_UNTIL_KEY, until, detail=head)


async def publish_shipped(cfg: Any, repo: Any, chain: Sequence[tuple[str, int]]) -> None:
    """Write the `history_until` row for the indexed head of an entry another Loom
    instance indexes, from the first-parent `chain` its shipment carried (`(sha,
    committer time)`, the head first): this deployment holds no mirror to read it from.
    Nothing is written when there is no indexed head, no chain, or the chain is another
    head's. Every call resolves the bound again, as `publish` does: the ledger can gain
    the head's own change after the shipment was applied. Soft like `publish`: a failure
    leaves the row of an earlier head, which the reads ignore."""
    try:
        state, head = await _indexed_head(cfg, repo)
        if not head or not chain or chain[0][0] != head:
            return
        await _write(cfg, repo, state, head, str(await bound_of(cfg, repo, chain)))
    except Exception as e:  # noqa: BLE001 — never fail an apply over an advisory row
        logger.warning("history bound not published for %s: %s", cfg.namespace, e)


async def publish(cfg: Any, repo: Any) -> None:
    """Write the `history_until` row for the namespace's indexed head: value = the
    bound, detail = the head. Every call resolves it again, since the ledger can gain
    the head's own change after the index reached it; the row is written only when it
    changes. The state is read with sequential consistency: the caller may have written
    `git_head` a moment ago, on another replica. Soft: a failure leaves the row of an
    earlier head, which the reads ignore, so history is unbounded until a later call
    publishes. A host whose disk does not hold the mirror starts no git and writes
    nothing: the row is left to a pass on a host that has it. The directory alone
    decides (`mirrors.dir_on_disk`), not `LOOM_GIT_HISTORY`: a writer of `git_head`
    reads the mirror its own pass cloned, so a host that keeps no mirrors for its
    history reads still publishes the bound of what it indexed."""
    ns = cfg.namespace
    try:
        git_dir = await mirrors.dir_on_disk(cfg)
        if not git_dir:
            return
        state, head = await _indexed_head(cfg, repo)
        if not head:
            return
        until = str(await resolve(git_dir, cfg, repo, head))
        await _write(cfg, repo, state, head, until)
    except Exception as e:  # noqa: BLE001 — never fail a pass or a backfill over an advisory row
        logger.warning("history bound not published for %s: %s", ns, e)
