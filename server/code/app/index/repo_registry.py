"""Self-service repositories: loom.code_repos as a second source of ``RepoConfig``
beside LOOM_CODE_REPOS_JSON.

The environment variable is the operator's; this table is everyone's. A
person adds a repository (or a branch of one) from the Repositories page,
becomes its first maintainer (through a delegated token, the account that created
it does), and the ingest worker clones and indexes it.
``config_entries()`` (authorization) and ``configured_repos()`` (every other
reader) stay synchronous, so this module keeps an in-process snapshot refreshed by
``refresh_db_repos`` (boot and every ``code_repos_refresh_seconds`` on every process,
every ingest pass, every code.repos call, and at once after an add). Under the Postgres
authority each read after a process's first re-reads only the orgs whose entries changed.

A private remote's token is stored encrypted (Fernet keyed from the JWT
secret with a domain separator) and never returned over the wire.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import time
from collections.abc import Mapping
from typing import Any

from server.code.domain.index.remote import parse_remote
from server.code.domain.index.repos import (
    WHOLE_TREE,
    RepoConfig,
    registry_repos,
    registry_unread,
    replace_registry_orgs,
    set_registry_repos,
)
from server.code.domain.index.repos import reset_for_tests as reset_snapshot_for_tests
from server.core import pg, readiness
from server.core.secrets_at_rest import seal, unseal
from server.observability import degradations
from server.settings import settings

logger = logging.getLogger("loom.code_index.repo_registry")

_LOADED_AT: float = -1e12
_BRANCH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_./-]{0,120}$")
_NS_MAX = 63


def valid_repo(repo: str) -> bool:
    try:
        parse_remote(repo)
    except ValueError:
        return False
    return True


def normalize_remote(repo: str) -> tuple[str, str, str]:
    spec = parse_remote(repo)
    return spec.repo, spec.url, spec.provider


def valid_branch(branch: str) -> bool:
    b = branch or ""
    return bool(_BRANCH_RE.match(b)) and ".." not in b and not b.endswith(".lock")


def _slug(text: str) -> str:
    return re.sub(r"-+", "-", re.sub(r"[^a-z0-9]+", "-", text.lower())).strip("-")


def namespace_for(repo: str, branch: str) -> str:
    """``code-<name>`` for the repository's main line, ``code-<name>-<branch>``
    otherwise — the shape the operator's entries already use
    (code-clickhouse, code-clickhouse-26-8)."""
    name = _slug(repo.rsplit("/", 1)[-1])
    ns = f"code-{name}" if branch in ("master", "main") else f"code-{name}-{_slug(branch)}"
    return ns[:_NS_MAX].rstrip("-")


def git_dir_for(repo: str) -> str:
    """One bare mirror per repository, shared by its branches."""
    parts = repo.split("/")
    key = "__".join(_slug(part) for part in parts)
    return os.path.join(settings.code_repos_root, f"{key}.git")


def checkout_dir_for(namespace: str) -> str:
    """The entry's own compiler-tier working tree, beside the mirrors. An entry
    without one would fall back to `code_scip_checkout_dir`, the operator entry's
    checkout, and a tier pass would check this repository out over it."""
    return os.path.join(settings.code_repos_root, f"checkout-{namespace}")


def remote_for(repo: str) -> str:
    return parse_remote(repo).url


# --- token at rest -----------------------------------------------------------


_TOKEN_PURPOSE = "code_repos.token"


def encrypt_token(plain: str) -> str:
    return seal(_TOKEN_PURPOSE, plain)


def decrypt_token(enc: str) -> str:
    return unseal(_TOKEN_PURPOSE, enc)


# --- snapshot ---------------------------------------------------------------


def _strings(raw: Any) -> tuple[str, ...]:
    return tuple(str(p) for p in (raw or ()) if str(p))


def _indexing(r: dict[str, Any]) -> dict[str, Any]:
    """The fields of a row that decide how its namespace is indexed beyond its prefixes,
    `exclude` and the compiler tier (migrations 235 and 236): what it embeds, its further
    tiers and what it takes in, as `RepoConfig` keywords. A column that reads NULL, or is
    absent from a row an earlier build wrote, leaves the field at the default a row has
    always had."""
    out: dict[str, Any] = {
        "embed_exclude": _strings(r.get("embed_exclude")),
        "forge": str(r.get("forge") or ""),
        "depends_on": _strings(r.get("depends_on")),
        "scip_extra_producers": _strings(r.get("scip_extra_producers")),
        "scip_ts_projects": _strings(r.get("scip_ts_projects")),
        "include_contrib": bool(r.get("include_contrib")),
        "include_contrib_paths": _strings(r.get("include_contrib_paths")),
    }
    if r.get("ignore_file") is not None:
        out["ignore_file"] = str(r["ignore_file"])
    return out


def indexing_columns(cfg: RepoConfig) -> dict[str, Any]:
    """`cfg`'s indexing fields as row columns, the inverse of `_indexing`: every one is
    written, so the row says how the entry indexes and no later default moves it."""
    return {
        "embed_exclude": list(cfg.embed_exclude),
        "forge": cfg.forge,
        "depends_on": list(cfg.depends_on),
        "scip_extra_producers": list(cfg.scip_extra_producers),
        "scip_ts_projects": list(cfg.scip_ts_projects),
        "include_contrib": int(cfg.include_contrib),
        "include_contrib_paths": list(cfg.include_contrib_paths),
        "ignore_file": cfg.ignore_file,
    }


def row_to_config(r: dict[str, Any]) -> RepoConfig:
    classification = str(r.get("classification") or "standard")
    restricted = classification == "restricted"
    policy = str(r.get("join_policy") or ("approval" if restricted else "open"))
    repo = str(r.get("repo") or "")
    namespace = str(r.get("namespace") or "")
    return RepoConfig(
        org=str(r.get("org") or ""),
        namespace=namespace,
        repo=repo,
        git_dir=git_dir_for(repo),
        git_remote=str(r.get("git_remote") or remote_for(repo)),
        git_branch=str(r.get("git_branch") or "master"),
        # A row with no prefixes (or only the empty one) is the whole tree, as an operator entry
        # is: `()` would keep no path where a consumer tests `startswith(prefixes)`.
        path_prefixes=_strings(r.get("path_prefixes")) or WHOLE_TREE,
        github_token=decrypt_token(str(r.get("github_token_enc") or "")),
        git_proxy_identity=str(r.get("git_proxy_identity") or ""),
        org_readable=False,
        scip_checkout_dir=checkout_dir_for(namespace),
        exclude=_strings(r.get("exclude")),
        classification=classification,
        public=(policy == "open") and not restricted,
        source="registry",
        # The two indexing knobs; '' producer = inferred
        exclude_generated=bool(r.get("exclude_generated", False)),
        scip_producer=str(r.get("scip_producer") or ""),
        row_kind=str(r.get("row_kind") or ""),
        # A branch added from the page copies the vectors of the namespace it came from.
        embed_reuse_from=str(r.get("base_namespace") or ""),
        **_indexing(r),
    )


async def refresh_db_repos(*, force: bool = False, ch: Any | None = None) -> list[RepoConfig]:
    """Re-read loom.code_repos when the snapshot is older than
    ``code_repos_refresh_seconds`` (or ``force``) into the domain's registry
    snapshot. Never raises: a directory that cannot be read keeps the last snapshot."""
    if not settings.code_self_service_enabled:
        return []
    if force or time.monotonic() - _LOADED_AT >= settings.code_repos_refresh_seconds:
        await read_registry(ch)
    return registry_repos()


def _snapshot(rows: list[dict[str, Any]]) -> tuple[list[RepoConfig], frozenset[tuple[str, str]]]:
    """The entries of the active rows, and the (org, namespace) of the page rows."""
    page = frozenset(
        (str(r["org"]), str(r["namespace"])) for r in rows if r.get("row_kind") == "page"
    )
    active = [r for r in rows if r.get("active") and r.get("namespace") and r.get("repo")]
    return [row_to_config(r) for r in active], page


# Under the Postgres authority: the largest change seq this process's snapshot holds, None
# before its first whole read (`_read_changes`).
_cursor: int | None = None
_reading: tuple[asyncio.AbstractEventLoop, asyncio.Lock] | None = None


def _one_read() -> asyncio.Lock:
    """One registry read at a time (per event loop: a lock binds to one), so a read applies
    only after the one that started before it."""
    global _reading
    loop = asyncio.get_running_loop()
    if _reading is None or _reading[0] is not loop:
        _reading = (loop, asyncio.Lock())
    return _reading[1]


async def _read_changes() -> None:
    """The registry under the Postgres authority: the whole head on the process's first
    read, its cursor taken before it, then only the orgs whose rows changed past the
    cursor, whose entries and page namespaces replace theirs in the snapshot. Every write
    marks its org in its own transaction (`pg_code_repos.mark`), so a read after a write
    sees it as a whole read would."""
    global _cursor
    from server.core import pg_code_repos

    async with _one_read():
        if _cursor is None:
            cursor = await pg_code_repos.change_cursor()
            set_registry_repos(*_snapshot(await pg_code_repos.registry_rows()))
            _cursor = cursor
            return
        changed = await pg_code_repos.changes_after(_cursor)
        if not changed:
            return
        orgs = [org for org, _ in changed]
        entries, page = _snapshot(await pg_code_repos.registry_rows(orgs))
        replace_registry_orgs(frozenset(orgs), entries, page)
        _cursor = changed[-1][1]


async def read_registry(ch: Any | None = None) -> bool:
    """Read loom.code_repos into the snapshot now. False when that read failed
    and the last snapshot was kept, noted; True with self-service off."""
    global _LOADED_AT
    if not settings.code_self_service_enabled:
        return True
    try:
        if pg.enabled():
            await _read_changes()
        else:
            from server.code.store.index import CodeRepo

            set_registry_repos(*_snapshot(await CodeRepo(ch).registry_rows()))
        _LOADED_AT = time.monotonic()
        return True
    except Exception as e:  # noqa: BLE001 — keep the last snapshot, which answers stale
        logger.warning(
            "code_repos: refresh failed, keeping %d entries: %s", len(registry_repos()), e
        )
        degradations.partial("code_index", "registry_unread", e)
        return False


# What a command says when it needs the registry and its read failed.
REGISTRY_UNREAD_MESSAGE = "the self-service repository registry could not be read; retry"


async def read_registry_or_exit(who: str) -> None:
    """For a process outside the server and the `loom code` CLI (a harness, a bench):
    read the registry once, or exit naming `who`, since `configured_repos` and
    `repo_for_namespace` refuse until it is read."""
    if not await read_registry():
        raise SystemExit(f"{who}: {REGISTRY_UNREAD_MESSAGE}")


def registry_read() -> bool:
    """The snapshot holds what loom.code_repos held at some read, or there is no registry
    (self-service off): False while every read since the process started failed. Reads
    `repos.registry_unread`, which owns the flag."""
    return not registry_unread()


def readiness_check() -> readiness.CheckResult:
    """Reported, not required: until the first read a code op answers 503 and an
    operator entry a page namespace skips is not known."""
    return readiness.result(registry_read(), "the self-service repository registry is not read")


async def start_refresher(ch: Any | None = None) -> asyncio.Task[None]:
    """Every process loads the registry before it serves and re-reads it every
    ``code_repos_refresh_seconds``, so an added repository or a new restriction
    reaches every replica within that time, whichever ops it serves. The same timer
    re-reads what the health problems report of the entries: the failing code-index
    tiers, how many entries nothing indexes, the repositories whose memory links or
    document anchors trail their index, and why out-of-date checks do not run for some.
    It also probes the sandbox once a repository job can be owed, so a replica that
    started with no repository reports on the sandbox after the first one is added
    through another."""
    from server.code.app.index import ingest_trigger, sandbox, tier_health
    from server.knowledge.app import anchor_lag
    from server.memory.app import code_link_lag, event_coverage_gaps

    await refresh_db_repos(force=True, ch=ch)
    await tier_health.refresh_failing(ch)
    await ingest_trigger.refresh(ch)
    await code_link_lag.refresh(ch)
    await anchor_lag.refresh(ch)
    await event_coverage_gaps.refresh(ch)
    await sandbox.probe_where_owed()

    async def _loop() -> None:
        from server.core.ch import set_query_tag

        set_query_tag("code.repos_refresh")
        while True:
            await asyncio.sleep(max(1.0, float(settings.code_repos_refresh_seconds)))
            await refresh_db_repos(force=True, ch=ch)  # never raises
            await tier_health.refresh_failing(ch)  # never raises
            await ingest_trigger.refresh(ch)  # never raises
            await code_link_lag.refresh(ch)  # never raises
            await anchor_lag.refresh(ch)  # never raises
            await event_coverage_gaps.refresh(ch)  # never raises
            await sandbox.probe_where_owed()  # never raises: the probe catches its own

    return asyncio.create_task(_loop(), name="loom-code-repos-refresh")


def reset_for_tests() -> None:
    global _LOADED_AT, _cursor, _reading
    reset_snapshot_for_tests()
    _LOADED_AT = -1e12
    _cursor, _reading = None, None


async def active_count(org: str, ch: Any | None = None) -> int:
    from server.code.store.index import CodeRepo

    return await CodeRepo(ch).active_code_repo_count(org)


async def insert_entry(
    *,
    org: str,
    namespace: str,
    repo: str,
    branch: str,
    classification: str,
    join_policy: str,
    github_token: str,
    path_prefixes: list[str],
    exclude: list[str],
    created_by: str,
    git_remote: str = "",
    exclude_generated: bool = True,
    scip_producer: str = "",
    git_proxy_identity: str = "",
    base_namespace: str = "",
    columns: Mapping[str, Any] | None = None,
    ch: Any | None = None,
) -> None:
    """Write a new version of the entry's row. `columns` are the row's other columns
    (`indexing_columns`), written over the defaults."""
    from datetime import UTC, datetime

    from server.code.store.index import CodeRepo

    now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    await CodeRepo(ch).insert_code_repo_row(
        {
            **(columns or {}),
            "org": org,
            "namespace": namespace,
            "repo": repo,
            "git_remote": git_remote or remote_for(repo),
            "git_branch": branch,
            "path_prefixes": list(path_prefixes),
            "exclude": list(exclude),
            "exclude_generated": bool(exclude_generated),
            "scip_producer": str(scip_producer or ""),
            "row_kind": "page",
            "classification": classification,
            "join_policy": join_policy,
            "github_token_enc": encrypt_token(github_token),
            "git_proxy_identity": git_proxy_identity,
            "base_namespace": base_namespace,
            "created_by": created_by,
            "active": True,
            "created_at": now,
            "updated_at": now,
            "version": time.time_ns(),
        }
    )


async def retire_operator_entry(cfg: RepoConfig, *, retired_by: str, ch: Any | None = None) -> None:
    """Record that a maintainer retired the operator entry `cfg`: a removed `page` row for
    its namespace, which replaces an access row there. Every build reads that row as a
    namespace the page owns and lists no operator entry for it (`repos._with_registry`),
    so no replica indexes or serves the entry while the configuration still lists it. An
    add from the page whose derived namespace (`namespace_for`) is this one writes the row
    active again."""
    from datetime import UTC, datetime

    from server.code.store.index import CodeRepo

    now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    await CodeRepo(ch).insert_code_repo_row(
        {
            "org": cfg.org,
            "namespace": cfg.namespace,
            "repo": cfg.repo,
            "git_remote": cfg.git_remote or remote_for(cfg.repo),
            "git_branch": cfg.git_branch,
            "classification": cfg.classification,
            "row_kind": "page",
            "created_by": retired_by,
            "active": False,
            "created_at": now,
            "updated_at": now,
            "version": time.time_ns(),
        }
    )


async def registered(org: str, namespace: str) -> bool:
    """Whether (org, namespace) holds an active registry row that is not a maintainer's
    access row, read at the call: a repository another replica added is one before this
    process's snapshot reads it. False with self-service off, where the snapshot reads no
    registry either."""
    if not settings.code_self_service_enabled:
        return False
    from server.code.store.index import CodeRepo
    from server.core.ch import sequential_reads

    with sequential_reads():
        return await CodeRepo().is_registered_repository(org, namespace)


async def registered_namespaces(org: str) -> frozenset[str]:
    """The namespaces of `org` that `registered` answers True for, in one read at the
    call: for a check over many namespaces of one org. Empty with self-service off."""
    if not settings.code_self_service_enabled:
        return frozenset()
    from server.code.store.index import CodeRepo
    from server.core.ch import sequential_reads

    with sequential_reads():
        return await CodeRepo().registered_repository_namespaces(org)


async def live_row(cfg: Any, ch: Any | None = None) -> dict[str, Any] | None:
    """`cfg`'s registry row read now, when active; None for an operator entry with no
    active row. NOT_A_REPO for a branch added from the page whose row is gone or
    inactive, and for an operator entry whose namespace holds a page row: a member's
    branch, or the entry's own retirement."""
    from server.code.store.index import CodeRepo
    from server.core.ch import sequential_reads
    from server.core.errors import ValidationError

    with sequential_reads():  # a lagging read must not replace a row with a new one
        current = await CodeRepo(ch).code_repo_row(cfg.org, cfg.namespace)
    if cfg.source == "config" and (current or {}).get("row_kind") == "page":
        raise ValidationError(
            f"{cfg.namespace} was added or retired on the Repositories page; remove the "
            "entry from the deployment configuration, or list it under another namespace",
            code="NOT_A_REPO",
        )
    if current and current.get("active"):
        return current
    if cfg.source != "config":
        raise ValidationError(f"{cfg.namespace} was removed", code="NOT_A_REPO")
    return None


async def upsert_access(
    cfg: Any,
    *,
    classification: str,
    join_policy: str,
    created_by: str,
    current: dict[str, Any] | None,
    ch: Any | None = None,
) -> None:
    """A maintainer's access row for `cfg`'s namespace: a new version of the registry
    row carrying the chosen classification and join policy. `current` is the row
    `live_row` read under the caller's account claim. It is copied whole (every column,
    including ones added by later migrations) with only those two fields, `created_by`
    and the stamps changed, so a member's add stays one. An operator entry with no
    active row gets an access row built from the repository as configured, which
    `_with_registry` lets win over the entry. Under the Postgres authority a current row is
    changed in place, so a column written since `live_row` read it (a resealed token) stays."""
    from datetime import UTC, datetime

    from server.code.store.index import CodeRepo
    from server.core import pg_code_repos

    if current and pg.enabled():
        changed = await pg_code_repos.change_access(
            cfg.org,
            cfg.namespace,
            classification=classification,
            join_policy=join_policy,
            created_by=created_by,
        )
        if changed:
            return
    repo = CodeRepo(ch)
    now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    if current:
        row = dict(current)
    else:
        row = {
            "org": cfg.org,
            "namespace": cfg.namespace,
            "repo": cfg.repo,
            "git_remote": cfg.git_remote or remote_for(cfg.repo),
            "git_branch": cfg.git_branch,
            "path_prefixes": list(cfg.path_prefixes),
            "exclude": list(cfg.exclude),
            # The entry fetches with its own configured token; this row is never fetched with.
            "github_token_enc": "",
            "created_at": now,
            "row_kind": "access",
        }
    row.update(
        {
            "classification": classification,
            "join_policy": join_policy,
            "created_by": created_by,
            "active": True,
            "updated_at": now,
            "version": time.time_ns(),
        }
    )
    await repo.insert_code_repo_row(row)


RELEASE_BRANCH_RE = re.compile(r"^(v?\d+\.\d+(\.\d+)?(\.x)?|(release|releases|stable|rel)[/-].+)$")


def version_key(name: str) -> tuple[int, ...]:
    """The numbers in a branch name, for a newest-first order of release
    branches (`26.8` > `26.7` > `19.10`; `release/1.2.3` by 1, 2, 3)."""
    return tuple(int(x) for x in re.findall(r"\d+", name))


def parse_ls_remote(text: str) -> dict[str, Any]:
    """`git ls-remote --symref <remote> HEAD 'refs/heads/*'` → the default branch (from
    the `ref: refs/heads/<b>\tHEAD` symref line) and every head as {name, sha}: default
    first, then release-shaped NEWEST first (by the numbers in the name — 26.8 before
    19.10), then the rest alphabetical (a large repository has thousands of heads)."""
    default = ""
    heads: dict[str, str] = {}
    for line in (text or "").splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith("ref: "):
            m = re.match(r"^ref: refs/heads/(\S+)\s+HEAD$", line)
            if m:
                default = m.group(1)
            continue
        parts = line.split()
        if len(parts) == 2 and parts[1].startswith("refs/heads/"):
            heads[parts[1][len("refs/heads/") :]] = parts[0]

    def rank(name: str) -> tuple[int, Any, str]:
        if name == default:
            return (0, (), name)
        if RELEASE_BRANCH_RE.match(name):
            # newest first: negate each number so the tuple sorts ascending
            return (1, tuple(-x for x in version_key(name)), name)
        return (2, (), name)

    branches = [{"name": n, "sha": heads[n]} for n in sorted(heads, key=rank)]
    return {"default_branch": default, "branches": branches}


async def _ls_remote(
    repo: str,
    token: str,
    flag: str,
    *refs: str,
    timeout_s: float,
    git_remote: str = "",
    proxy_identity: str = "",
) -> str:
    """`git ls-remote <flag> <remote> <refs>` against the repository's remote: its
    stdout, or ValueError with a sentence a person can act on. Authenticates through the
    environment (the token never reaches argv); the child never outlives the call.
    `proxy_identity` names the repository to an operator's git proxy: no row holds it yet."""
    from server.code.app.index.git_proxy import GitProxyRefused, refused_by_proxy
    from server.code.app.index.gitrepo import auth_env, remote_access
    from server.code.app.index.sandbox import run_job

    remote = git_remote or remote_for(repo)
    provider = parse_remote(remote).provider
    try:
        done = await run_job(
            ["git", "ls-remote", flag, remote, *refs],
            env=auth_env(token, remote),
            timeout_s=timeout_s,
            keep_stdout=True,
            **remote_access(remote, proxy_identity),
        )
    except TimeoutError:
        raise ValueError(f"{provider} remote did not answer in time; try again") from None
    except GitProxyRefused as e:
        raise ValueError(e.reason) from None
    out, err = done.stdout, done.stderr
    if done.returncode != 0:
        said = err.decode(errors="replace")
        # An add's first contact with the remote: the operator's git proxy is named when
        # it is what refused.
        if refused := refused_by_proxy(said):
            raise ValueError(f"git ls-remote failed for {repo}: {refused}")
        text = said.lower()
        if "not found" in text or "authentication" in text or "could not read" in text:
            raise ValueError(
                f"{provider} remote refused {repo}: the repository does not exist, "
                "or it is private "
                "and the token has no access to it"
            )
        raise ValueError(f"git ls-remote failed for {repo}")
    return out.decode(errors="replace")


async def remote_branches(
    repo: str,
    token: str,
    *,
    git_remote: str = "",
    proxy_identity: str = "",
    timeout_s: float = 25.0,
) -> dict[str, Any]:
    """Every branch of the remote with its head sha, and the default branch (chosen at
    add time). Raises ValueError with a sentence a person can act on; the token never
    reaches argv."""
    out = await _ls_remote(
        repo,
        token,
        "--symref",
        "HEAD",
        "refs/heads/*",
        timeout_s=timeout_s,
        git_remote=git_remote,
        proxy_identity=proxy_identity,
    )
    parsed = parse_ls_remote(out)
    if not parsed["branches"]:
        raise ValueError(f"{repo} has no branches")
    return parsed


async def remote_has_branch(
    repo: str,
    branch: str,
    token: str,
    *,
    git_remote: str = "",
    proxy_identity: str = "",
    timeout_s: float = 25.0,
) -> str:
    """Return the branch's remote sha, or raise ValueError with a sentence a person can
    act on. Authenticates through the environment: the token never reaches argv."""
    out = await _ls_remote(
        repo,
        token,
        "--heads",
        f"refs/heads/{branch}",
        timeout_s=timeout_s,
        git_remote=git_remote,
        proxy_identity=proxy_identity,
    )
    line = out.strip().splitlines()
    if not line:
        raise ValueError(f"{repo} has no branch named {branch!r}")
    return line[0].split()[0]
