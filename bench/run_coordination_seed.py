r"""Rows and load for the run coordination tables, at the scale their reads are checked at.

`--table run_state` writes live-state rows straight into ClickHouse: `--runs` runs over
`--namespaces` namespaces and `--repos` repositories of one org, `--active` of them
active and reporting, the rest closed, each row as `run.begin` and `run.progress` write
it (every column, an explicit version). Then it prints the table's rows and parts, and
`--point-reads` reads of one seeded run each, as `run.progress` makes them (`fetch_state`
under sequential consistency): their count, p50/p99 duration, rows, bytes and granules
read per statement and peak memory from `system.query_log`, against the granules of the
whole table. `--fleet-reads` reads of every seeded namespace at once follow, as
`run.active` makes them (`namespace_states`): the rows each answered, the same query
log figures and the statement's `EXPLAIN indexes = 1`.

`--table run_checks` writes `--checks-per-run` checks for each of `--runs` runs over
`--namespaces` namespaces, as `run.progress` writes them: a few check names a run,
results with failing streaks, some naming a requirement, and `ran_at` spread over the
last `--days` days. The server clamps a check's `ran_at` to the last 30, so past 30 the
rows stand for a table that has kept its checks that long, one monthly partition for
each month. Then `--point-reads` seeded runs are
read one by one as a report's limit (`counts`) and `run.get` (`recent`) read them, and
the first `--active` runs at once as every reader of several runs sums them up
(`summaries`, four slices at a time), each reported from `system.query_log` as for
`run_state`.

`--table code_run_links` writes the links of `--runs` runs of one repository over
`--namespaces` namespaces, `--commits-per-run` commits a run, as the server leaves them:
each commit resolved, a `linked` row under its pull request and the `moved` version of
its pending row, recorded over the last `--days` days, and `--pending` commits of the
last 29 days left pending. Then it reads one page of the resolver's pending scan
(`pending`) and `--point-reads` seeded runs' links one by one as `run.get` reads them
(`for_run`), each reported from `system.query_log` as for `run_state`.

`--table code_pr_history` writes `--prs` merged pull requests of one repository's
ledger, spread over `--namespaces` namespaces (the first the trunk, `main`; the rest
release branches) and merged over the last `--days` days, each changing a few files of a
pool and one in 50 the shared file. Then it reads, `--point-reads` times over the
namespaces, the two statements a `code.why` answer reads from the ledger: the oldest
merge its blame starts from (`ledger_horizon_row`, the namespace's own branch and any
branch) and the blame's ledger leg for the shared file from that merge to now
(`pr_history_in_window`, the whole ledger, as `code.why` reads it for any line), each
reported from `system.query_log` as for `run_state`.

`--progress-rate N` sends `run.progress` to a server N times a second for `--seconds`,
open loop (report i starts at start + i / N whatever the earlier ones did), spread over
`--namespaces` namespaces with `--runs-per-namespace` runs begun in each first. Every
report carries a turn or wait value with a growing `signal_seq`, as the coding plugins
send them. It prints the achieved rate, p50/p95/p99 latency and errors, how late the
senders started their reports, the `run.progress` statements in `system.query_log`
(count, p50/p99 duration, rows and bytes read per statement), and the ClickHouse
server's `ZooKeeperTransactions` per second, sampled from `system.events` before and
after.
`--senders K` sends the reports from K processes: one Python process starts a few
hundred reports a second at most, and `send_lag_p99_ms` says when the senders, not the
server, set the rate. A report past a rate-limit bucket (the namespace's or the org's,
of the `run.progress` class: 50 and 150 a second) answers 429 and counts under `errors`,
as does one past the org's share of `LOOM_TENANT_MAX_CONCURRENT_REQUESTS` in one server
process; raise the org's and the namespaces' buckets with
`POST /v1/admin/ratelimit.set` and the org's cap with `POST /v1/admin/tenant_inflight.set`
to measure the op rather than the limits.

`--table run_intents` writes intent rows the same way, in one repository: `--live` live
runs (active, reported within the hour), each with `--paths` path rows, the first of them
on one shared file; and with `--finished-days N`, 50 finished runs a day for N days
(`run_state.status = 'completed'`), each with 40 radius rows on the shared file. Then it
runs `--overlap-reads` overlap reads of the shared file, as `run.intent` makes them
(`overlap_hits` under sequential consistency), checks they return every live run's row on
the file and none of a finished run's, and prints from `system.query_log` their rows,
bytes, duration and memory beside the same read without its live filter, and
`EXPLAIN indexes = 1` of `run.get`'s read of one run's intents, which the `run_id` bloom
index narrows inside the repository.

Free: no provider is called. The rows land under the org `--org` (default
`run-coord-<run>`, one per run), and nothing is deleted, so point it at a private
ClickHouse.

    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --table run_state \
        --runs 100000 --namespaces 20 --repos 10 --active 5000 --point-reads 200 \
        --fleet-reads 50
    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --table run_checks \
        --runs 100000 --checks-per-run 20 --namespaces 20 --active 5000 --point-reads 200 \
        --days 395
    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --table run_intents \
        --live 50 --paths 200 --finished-days 30 --overlap-reads 50
    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --table code_run_links \
        --runs 5000 --commits-per-run 50 --pending 2000 --namespaces 10 --days 365 \
        --point-reads 200
    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --table code_pr_history \
        --prs 100000 --namespaces 5 --days 1095 --point-reads 200
    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --progress-rate 500 \
        --seconds 60 --namespaces 10 --senders 4 --base-url http://localhost:7790
"""

from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing
import random
import time
import uuid
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta
from typing import Any

import httpx

from server.code.domain.index.remote import repo_tag
from server.code.store import run_links
from server.code.store.index import CodeRepo
from server.core.ch import get_client, own_write_reads, query_tag
from server.core.ch_names import database
from server.core.datetimes import naive_utc_now_ms
from server.tasks.store import run_checks
from server.tasks.store.run_intents import overlap_hits
from server.tasks.store.run_state import fetch_state, namespace_states

_BATCH = 10_000
_CLIENTS = ("claude-code", "codex", "sdk-python", "cline")
_WAITS = ("", "", "", "permission", "asked_in_session")
# How long ago a closed run's row was last written, at most: a day inside the TTL.
_CLOSED_SPAN_S = 29 * 86_400 - 3600
# The query tags of the point reads and the fleet reads, which find them in the query log.
_POINT_READ_TAG = "bench.run_state_point_read"
_FLEET_READ_TAG = "bench.run_state_fleet_read"
# The check names a seeded run reports, and the results of one name in turn: a failing
# streak the stuck rule reads, then a pass, a skip and an error.
_CHECK_NAMES = ("pytest", "ruff", "mypy", "eslint", "go test")
_CHECK_RESULTS = ("fail", "fail", "fail", "pass", "pass", "skipped", "error", "pass")
# A prime step that scatters the runs over the whole window, a year included.
_SPREAD = 104_729
# The file one in `_LEDGER_SHARE` seeded pull requests changes, beside a few of the pool.
_LEDGER_SHARED = "src/billing/rounding.py"
_LEDGER_SHARE = 50
_LEDGER_POOL = 2_000
# The query tags of the overlap reads, with and without their live filter.
_OVERLAP_TAG = "bench.run_intents_overlap"
_UNFILTERED_TAG = "bench.run_intents_unfiltered"
# The file every seeded run changes, and the repository it is in.
_SHARED = "src/billing/shared.py"
_INTENT_REPO = "github.com/acme/billing"
# Finished runs a day, and the radius rows each holds on the shared file.
_FINISHED_PER_DAY = 50
_FINISHED_RADIUS = 40
# The overlap read's statement without the live filter, for comparison: the store's
# file arm, grouped and ordered as the store reads it.
_UNFILTERED_SQL = """
SELECT repo_id, path, symbol, namespace, run_id, kind, source,
       argMax(summary, last_seen) AS o_summary, max(last_seen) AS seen_last
FROM loom.run_intents
PREWHERE org = {org:String} AND (repo_id, path) IN {files:Array(Tuple(String, String))}
WHERE NOT (namespace = {ns:String} AND run_id = {rid:String})
GROUP BY repo_id, path, symbol, namespace, run_id, kind, source
ORDER BY seen_last DESC, repo_id, path, symbol, namespace, run_id, kind, source
LIMIT 5000
"""


def state_rows(
    org: str, runs: int, namespaces: int, repos: int, active: int, *, now: datetime
) -> list[dict[str, Any]]:
    """`runs` live-state rows of `org`, round-robin over the namespaces and repositories;
    the first `active` are active and reported within the last hour, the rest closed up
    to 29 days ago, inside the table's 30-day TTL, so the table keeps every row. Each row
    carries every column and a version of its own."""
    base = time.time_ns()
    rows: list[dict[str, Any]] = []
    for i in range(runs):
        repo = f"github.com/acme/repo-{i % max(repos, 1)}"
        is_active = i < active
        age = (i * 7) % 3600 if is_active else 3600 + (i * 97) % _CLOSED_SPAN_S
        last = now - timedelta(seconds=age)
        reported = i % 4 != 0
        rows.append(
            {
                "org": org,
                "namespace": f"ns-{i % max(namespaces, 1)}",
                "agent": f"agent-{i % 8}",
                "user_id": "-",
                "session_id": f"s-{i}",
                "run_id": f"run-{i:08d}",
                "actor": f"human:dev-{i % 50}@acme.test",
                "source_class": "observed",
                "client": _CLIENTS[i % len(_CLIENTS)],
                "repo_id": repo_tag(repo).removeprefix("repo:"),
                "repo_name": repo.split("/", 1)[1],
                "branch": f"feature/branch-{i % 200}",
                "head_sha": f"{i:040x}",
                "base_commit": f"{i + 1:040x}",
                "task_id": "",
                "task_inbox": "",
                "status": "active" if is_active else "completed",
                "closed_at": None if is_active else last,
                "presence": "on" if i % 3 else "off",
                "turn_open": (i % 2 == 0) if reported else None,
                "turn_changed_at": last if reported else None,
                "waiting": _WAITS[i % len(_WAITS)] if reported else "",
                "waiting_since": last if reported and _WAITS[i % len(_WAITS)] else None,
                "signal_seq": int(last.timestamp() * 1000) if reported else 0,
                "live_signal_at": last - timedelta(minutes=5) if reported else None,
                "last_activity_at": last,
                "doing": f"editing module {i % 97}" if reported else "",
                "last_action": "ran pytest" if reported else "",
                "started_at": last - timedelta(minutes=30),
                "updated_at": last,
                "version": base + i,
            }
        )
    return rows


def check_rows(
    org: str, runs: int, namespaces: int, per_run: int, *, now: datetime, days: int = 30
) -> list[dict[str, Any]]:
    """`per_run` checks for each of `runs` runs of `org`, round-robin over the namespaces;
    a run reports three names in turn, every third check names a requirement, and each
    run's checks ran within one hour inside the last `days` days. Each row carries every
    column; the rows of one call share a version, as `run.progress` writes them."""
    version = time.time_ns()
    span_s = days * 86_400 - 3600
    rows: list[dict[str, Any]] = []
    for i in range(runs):
        started = now - timedelta(seconds=(i * _SPREAD) % span_s + 3600)
        for k in range(per_run):
            name = _CHECK_NAMES[(i + k % 3) % len(_CHECK_NAMES)]
            ran_at = started + timedelta(seconds=k * 3600 // max(per_run, 1))
            rows.append(
                {
                    "org": org,
                    "namespace": f"ns-{i % max(namespaces, 1)}",
                    "agent": f"agent-{i % 8}",
                    "user_id": "-",
                    "session_id": f"s-{i}",
                    "run_id": f"run-{i:08d}",
                    "check_id": f"c-{i:08d}-{k:04d}",
                    "actor": f"human:dev-{i % 50}@acme.test",
                    "source_class": "observed",
                    "name": name,
                    "command": f"{name} tests/module_{k % 13}",
                    "result": _CHECK_RESULTS[(i + k // 3) % len(_CHECK_RESULTS)],
                    "summary": f"{k} failed, {100 + k} passed",
                    "requirement": f"R{k % 5}" if k % 3 == 0 else "",
                    "source": "hook",
                    "subagent": "",
                    "ran_at": ran_at,
                    "duration_ms": 1000 + k,
                    "recorded_at": ran_at,
                    "version": version,
                }
            )
    return rows


def link_rows(
    org: str,
    runs: int,
    namespaces: int,
    per_run: int,
    *,
    now: datetime,
    days: int = 365,
    pending: int = 0,
) -> list[dict[str, Any]]:
    """The links of `runs` runs of one repository of `org`, `per_run` commits each, every
    commit resolved: a `linked` row under the run's pull request and the `moved` version
    of its pending row, both with the commit's first `recorded_at` inside the last `days`
    days. Then `pending` commits of other runs, recorded in the last 29 days and left
    pending. Each row carries every column."""
    span_s = max(days * 86_400 - 3600, 3600)
    version = time.time_ns()
    repo_id = repo_tag(f"github.com/{org}/repo").removeprefix("repo:")

    def row(i: int, n: int, sha: str, state: str, source: str, at: datetime) -> dict[str, Any]:
        return {
            "org": org,
            "repo_id": repo_id,
            "pr_number": n,
            "namespace": f"ns-{i % max(namespaces, 1)}",
            "run_id": f"run-{i:08d}",
            "sha": sha,
            "agent": f"agent-{i % 8}",
            "user_id": "-",
            "session_id": f"s-{i}",
            "actor": f"human:dev-{i % 50}@acme.test",
            "source_class": "asserted",
            "client": _CLIENTS[i % len(_CLIENTS)],
            "presence": "on" if i % 3 else "off",
            "repo_name": f"{org}/repo",
            "branch": f"feat/{i}",
            "subject": f"Change {sha[:7]}",
            "committed_at": at,
            "state": state,
            "source": source,
            "merged": state == "linked",
            "merge_sha": "",
            "merged_at": None,
            "recorded_at": at,
            "resolved_at": None if state == "pending" else at,
            "version": version,
        }

    rows: list[dict[str, Any]] = []
    for i in range(runs):
        started = now - timedelta(seconds=(i * _SPREAD) % span_s + 3600)
        for k in range(per_run):
            sha = uuid.uuid5(uuid.NAMESPACE_OID, f"{org}/{i}/{k}").hex + f"{k:08x}"
            at = started + timedelta(seconds=k * 60)
            rows.append(row(i, i + 1, sha, "linked", "branch", at))
            rows.append(row(i, 0, sha, "moved", "", at))
    recent_s = 29 * 86_400
    for j in range(pending):
        i = runs + j // max(per_run, 1)
        sha = uuid.uuid5(uuid.NAMESPACE_OID, f"{org}/pending/{j}").hex + f"{j:08x}"
        rows.append(
            row(i, 0, sha, "pending", "", now - timedelta(seconds=(j * _SPREAD) % recent_s))
        )
    return rows


async def _seed_code_run_links(args: argparse.Namespace) -> dict[str, Any]:
    ch = get_client()
    rows = link_rows(
        args.org,
        args.runs,
        args.namespaces,
        args.commits_per_run,
        now=naive_utc_now_ms(),
        days=args.days,
        pending=args.pending,
    )
    rows.sort(key=lambda r: r["recorded_at"])
    started = time.perf_counter()
    for at in range(0, len(rows), _BATCH):
        await ch.insert("loom.code_run_links", rows[at : at + _BATCH], settings={"async_insert": 0})
    await _merges_idle("code_run_links")
    table = await ch.query_one(
        "SELECT count() AS rows, uniqExact(_part) AS parts, uniqExact(_partition_id) AS "
        "partitions FROM loom.code_run_links WHERE org = {org:String}",
        {"org": args.org},
    )
    repo_id, out = str(rows[0]["repo_id"]), {}
    since = time.time()
    with query_tag("bench.run_links_pending"):
        page = await run_links.pending(ch, args.org, repo_id, None)
    out["bench.run_links_pending"] = {
        "rows": len(page),
        **await _logged("bench.run_links_pending", since, time.time()),
    }
    keys = sorted({(str(r["namespace"]), str(r["run_id"])) for r in rows})
    sample = random.Random(0).sample(keys, min(args.point_reads, len(keys)))
    since = time.time()
    with query_tag("bench.run_links_for_run"):
        for namespace, run_id in sample:
            await run_links.for_run(ch, args.org, namespace, run_id, repo_id)
    out["bench.run_links_for_run"] = await _logged("bench.run_links_for_run", since, time.time())
    return {
        "org": args.org,
        "table": "code_run_links",
        "rows_written": len(rows),
        "seconds": round(time.perf_counter() - started, 2),
        **{k: int(v) for k, v in (table or {}).items()},
        "reads": out,
    }


def ledger_rows(
    org: str, prs: int, namespaces: int, *, now: datetime, days: int = 1095
) -> list[dict[str, Any]]:
    """`prs` merged pull requests of one repository's ledger under `org`, over `namespaces`
    namespaces (`ns-0` merges into `main`, `ns-<k>` into `release/<k>`), merged inside the
    last `days` days, each changing three files of a pool and one in `_LEDGER_SHARE` the
    shared file, as the PR-history worker writes them."""
    span_s = max(days * 86_400 - 3600, 3600)
    version = time.time_ns()
    rows: list[dict[str, Any]] = []
    for i in range(prs):
        k = i % max(namespaces, 1)
        merged = now - timedelta(seconds=(i * _SPREAD) % span_s + 3600)
        files = [f"src/mod_{(i * 7 + j) % _LEDGER_POOL}.py" for j in range(3)]
        if i % _LEDGER_SHARE == 0:
            files.append(_LEDGER_SHARED)
        rows.append(
            {
                "org": org,
                "namespace": f"ns-{k}",
                "pr_number": i + 1,
                "title": f"Change {i + 1}",
                "body_excerpt": "",
                "author": f"dev-{i % 50}",
                "labels": [],
                "files": files,
                "assignees": [],
                "additions": 10,
                "deletions": 2,
                "merge_commit_sha": uuid.uuid5(uuid.NAMESPACE_OID, f"{org}/pr/{i}").hex
                + f"{i:08x}",
                "merged_at": merged.replace(microsecond=0),
                "opened_at": (merged - timedelta(days=1)).replace(microsecond=0),
                "tombstoned_at": None,
                "created_at": merged.replace(microsecond=0),
                "version": version,
                "lexemes": "",
                "linked_issues": [],
                "target_branch": "main" if k == 0 else f"release/{k}",
                "head_ref": f"feat/{i}",
            }
        )
    return rows


async def _seed_code_pr_history(args: argparse.Namespace) -> dict[str, Any]:
    ch = get_client()
    now = naive_utc_now_ms()
    rows = ledger_rows(args.org, args.prs, args.namespaces, now=now, days=args.days)
    rows.sort(key=lambda r: r["merged_at"])
    started = time.perf_counter()
    for at in range(0, len(rows), _BATCH):
        await ch.insert(
            "loom.code_pr_history", rows[at : at + _BATCH], settings={"async_insert": 0}
        )
    await _merges_idle("code_pr_history")
    table = await ch.query_one(
        "SELECT count() AS rows, uniqExact(_part) AS parts FROM loom.code_pr_history "
        "WHERE org = {org:String}",
        {"org": args.org},
    )
    repo = CodeRepo(ch)
    branches = {f"ns-{k}": "main" if k == 0 else f"release/{k}" for k in range(args.namespaces)}
    keys = sorted(branches)
    reads = [keys[i % len(keys)] for i in range(args.point_reads)]
    # code.why blames from the ledger's oldest merge, so its ledger leg spans the whole
    # ledger whatever line it reads.
    since = rows[0]["merged_at"] if rows else now
    out: dict[str, Any] = {}
    for tag, read in (
        (
            "bench.ledger_horizon",
            lambda ns: repo.ledger_horizon_row(args.org, ns, branch=branches[ns]),
        ),
        ("bench.ledger_horizon_any", lambda ns: repo.ledger_horizon_row(args.org, ns, branch="")),
        (
            "bench.ledger_window",
            lambda ns: repo.pr_history_in_window(
                args.org, ns, _LEDGER_SHARED, since=since, until=now, branch=branches[ns]
            ),
        ),
    ):
        began = time.time()
        with query_tag(tag):
            for namespace in reads:
                await read(namespace)
        out[tag] = await _logged(tag, began, time.time())
    return {
        "org": args.org,
        "table": "code_pr_history",
        "rows_written": len(rows),
        "seconds": round(time.perf_counter() - started, 2),
        **{k: int(v) for k, v in (table or {}).items()},
        "reads": out,
    }


async def _seed_run_checks(args: argparse.Namespace) -> dict[str, Any]:
    ch = get_client()
    rows = check_rows(
        args.org,
        args.runs,
        args.namespaces,
        args.checks_per_run,
        now=naive_utc_now_ms(),
        days=args.days,
    )
    keys = list(dict.fromkeys((str(r["namespace"]), str(r["run_id"])) for r in rows))
    # In the order the checks ran, as the server receives them: an insert lands in one
    # month's partition, or two.
    rows.sort(key=lambda r: r["ran_at"])
    started = time.perf_counter()
    for at in range(0, len(rows), _BATCH):
        await ch.insert("loom.run_checks", rows[at : at + _BATCH], settings={"async_insert": 0})
    await _merges_idle("run_checks")
    table = await ch.query_one(
        "SELECT count() AS rows, uniqExact(_part) AS parts, uniqExact(_partition_id) AS "
        "partitions FROM loom.run_checks WHERE org = {org:String}",
        {"org": args.org},
    )
    return {
        "org": args.org,
        "table": "run_checks",
        "rows_written": len(rows),
        "seconds": round(time.perf_counter() - started, 2),
        **{k: int(v) for k, v in (table or {}).items()},
        "reads": await _check_reads(args.org, keys, args.point_reads, args.active),
    }


async def _merges_idle(table: str, *, timeout_s: float = 600.0) -> None:
    """Wait until no merge of `loom.<table>` has run for 5 seconds, at most `timeout_s`:
    the reads then meet the parts a table that has kept its rows that long holds, not
    the inserts' own."""
    ch = get_client()
    deadline, idle = time.monotonic() + timeout_s, 0
    while idle < 5 and time.monotonic() < deadline:
        row = await ch.query_one(
            "SELECT count() AS n FROM system.merges WHERE database = {db:String} "
            "AND table = {t:String}",
            {"db": database(), "t": table},
        )
        idle = idle + 1 if row is None or int(row["n"]) == 0 else 0
        await asyncio.sleep(1)


async def _check_reads(org: str, keys: list[tuple[str, str]], n: int, pairs: int) -> dict[str, Any]:
    """The check reads at the seeded scale, from the query log: `n` runs read one by one
    as a report's limit and `run.get` read them, and the summaries of the first `pairs`
    runs, as `run.active` reads them."""
    ch = get_client()
    sample = random.Random(0).sample(keys, min(n, len(keys)))
    ids = [f"new-{k}" for k in range(50)]
    out: dict[str, Any] = {}
    for tag, read in (
        ("bench.run_checks_count", lambda ns, rid: run_checks.counts(ch, org, ns, rid, ids)),
        ("bench.run_checks_recent", lambda ns, rid: run_checks.recent(ch, org, ns, rid)),
    ):
        since = time.time()
        with query_tag(tag):
            for namespace, run_id in sample:
                await read(namespace, run_id)
        out[tag] = await _logged(tag, since, time.time())
    since = time.time()
    with query_tag("bench.run_checks_summaries"):
        summed = await run_checks.summaries(ch, org, keys[:pairs], concurrency=4)
    out["bench.run_checks_summaries"] = {
        "pairs": min(pairs, len(keys)),
        "rows": len(summed),
        **await _logged("bench.run_checks_summaries", since, time.time()),
    }
    return out


async def _logged(tag: str, since: float, until: float) -> dict[str, float]:
    """What the query log says of the statements tagged `tag` in the window: their
    count, p50/p99 duration, rows, bytes and granules read per statement, peak memory."""
    ch = get_client()
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    row = await ch.query_one(
        """
        SELECT count() AS statements,
               quantile(0.5)(query_duration_ms) AS p50_ms,
               quantile(0.99)(query_duration_ms) AS p99_ms,
               avg(read_rows) AS read_rows,
               avg(read_bytes) AS read_bytes,
               avg(ProfileEvents['SelectedMarks']) AS granules_read,
               max(memory_usage) AS max_memory
        FROM system.query_log
        WHERE type = 'QueryFinish'
          AND event_time BETWEEN toDateTime({since:UInt32}) AND toDateTime({until:UInt32})
          AND startsWith(log_comment, {tag:String})
        """,
        {"since": int(since), "until": int(until) + 2, "tag": tag},
    )
    return {k: round(float(v), 1) for k, v in (row or {}).items()}


async def _seed_run_state(args: argparse.Namespace) -> dict[str, Any]:
    ch = get_client()
    rows = state_rows(
        args.org, args.runs, args.namespaces, args.repos, args.active, now=naive_utc_now_ms()
    )
    started = time.perf_counter()
    for at in range(0, len(rows), _BATCH):
        await ch.insert("loom.run_state", rows[at : at + _BATCH], settings={"async_insert": 0})
    table = await ch.query_one(
        "SELECT count() AS rows, uniqExact(_part) AS parts FROM loom.run_state "
        "WHERE org = {org:String}",
        {"org": args.org},
    )
    out: dict[str, Any] = {
        "org": args.org,
        "table": "run_state",
        "rows_written": len(rows),
        "seconds": round(time.perf_counter() - started, 2),
        "rows": int((table or {}).get("rows") or 0),
        "parts": int((table or {}).get("parts") or 0),
    }
    if args.point_reads:
        keys = [(str(r["namespace"]), str(r["run_id"])) for r in rows]
        out["point_reads"] = await _point_reads(args.org, keys, args.point_reads)
    if args.fleet_reads:
        namespaces = sorted({str(r["namespace"]) for r in rows})
        out["fleet_reads"] = await _fleet_reads(args.org, namespaces, args.fleet_reads)
    return out


async def _point_reads(org: str, keys: list[tuple[str, str]], n: int) -> dict[str, Any]:
    """`n` reads of one seeded run each, as `run.progress` makes them, and what the query
    log says each read; `table_granules` is the marks of every active part of the table."""
    ch = get_client()
    since = time.time()
    with query_tag(_POINT_READ_TAG), own_write_reads():
        for namespace, run_id in random.Random(0).sample(keys, min(n, len(keys))):
            await fetch_state(ch, org, namespace, run_id)
    logged = await _logged(_POINT_READ_TAG, since, time.time())
    table = await ch.query_one(
        "SELECT sum(marks) AS granules FROM system.parts "
        "WHERE database = {db:String} AND table = 'run_state' AND active",
        {"db": database()},
    )
    return {**logged, "table_granules": int((table or {}).get("granules") or 0)}


class _Recorded:
    """A client that sends each statement on and keeps the last one and its params."""

    def __init__(self, ch: Any) -> None:
        self.ch, self.sql, self.params = ch, "", {}

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        self.sql, self.params = sql, dict(params or {})
        return list(await self.ch.query_all(sql, params))


async def _fleet_reads(org: str, namespaces: list[str], n: int) -> dict[str, Any]:
    """`n` reads of every active run of `namespaces`, as `run.active` makes them, the rows
    the last one answered, what the query log says each read, and the statement's
    `EXPLAIN indexes = 1`."""
    ch = _Recorded(get_client())
    since = time.time()
    answered = 0
    with query_tag(_FLEET_READ_TAG):
        for _ in range(n):
            answered = len(await namespace_states(ch, org, namespaces))
    logged = await _logged(_FLEET_READ_TAG, since, time.time())
    plan = await ch.ch.query_all(f"EXPLAIN indexes = 1 {ch.sql}", ch.params)
    return {"rows": answered, **logged, "explain": [str(r["explain"]) for r in plan]}


def _state_row(org: str, ns: str, run_id: str, status: str, last: datetime) -> dict[str, Any]:
    """A live-state row with the columns the overlap read's live filter reads."""
    return {
        "org": org,
        "namespace": ns,
        "agent": "agent",
        "run_id": run_id,
        "actor": f"human:{run_id}@acme.test",
        "status": status,
        "closed_at": None if status == "active" else last,
        "last_activity_at": last,
        "started_at": last - timedelta(minutes=30),
        "updated_at": last,
        "version": time.time_ns(),
    }


def _intent_row(
    org: str, repo_id: str, ns: str, run_id: str, path: str, symbol: str, kind: str, seen: datetime
) -> dict[str, Any]:
    return {
        "org": org,
        "repo_id": repo_id,
        "path": path,
        "symbol": symbol,
        "namespace": ns,
        "run_id": run_id,
        "source": "edited",
        "kind": kind,
        "agent": "agent",
        "user_id": "-",
        "session_id": f"s-{run_id}",
        "actor": f"human:{run_id}@acme.test",
        "source_class": "observed",
        "branch": f"feature/{run_id}",
        "summary": "",
        "subagent": "",
        "first_seen": seen,
        "last_seen": seen,
    }


def intent_rows(
    org: str, repo_id: str, live: int, paths: int, finished_days: int, *, now: datetime
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The live-state rows and the intent rows of `live` live runs, each with `paths` path
    rows (the first on the shared file), and of 50 finished runs a day for
    `finished_days` days, each with 40 radius rows on the shared file seen that day."""
    states: list[dict[str, Any]] = []
    intents: list[dict[str, Any]] = []
    for i in range(live):
        ns, run_id = f"ns-{i % 5}", f"live-{i:04d}"
        last = now - timedelta(seconds=(i * 37) % 3000)
        states.append(_state_row(org, ns, run_id, "active", last))
        for j in range(paths):
            path = _SHARED if j == 0 else f"src/mod-{(i * paths + j) % 5000:04d}.py"
            intents.append(_intent_row(org, repo_id, ns, run_id, path, "", "path", last))
    for day in range(finished_days):
        for k in range(_FINISHED_PER_DAY):
            ns, run_id = f"ns-{k % 5}", f"done-{day:02d}-{k:02d}"
            seen = now - timedelta(days=day, hours=2)
            states.append(_state_row(org, ns, run_id, "completed", seen))
            for r in range(_FINISHED_RADIUS):
                symbol = f"pkg.mod{k}.f{r}"
                intents.append(
                    _intent_row(org, repo_id, ns, run_id, _SHARED, symbol, "radius", seen)
                )
    return states, intents


async def _seed_run_intents(args: argparse.Namespace) -> dict[str, Any]:
    ch = get_client()
    repo_id = repo_tag(_INTENT_REPO).removeprefix("repo:")
    states, intents = intent_rows(
        args.org, repo_id, args.live, args.paths, args.finished_days, now=naive_utc_now_ms()
    )
    started = time.perf_counter()
    for table, rows in (("loom.run_state", states), ("loom.run_intents", intents)):
        for at in range(0, len(rows), _BATCH):
            await ch.insert(table, rows[at : at + _BATCH], settings={"async_insert": 0})
    out: dict[str, Any] = {
        "org": args.org,
        "table": "run_intents",
        "runs_written": len(states),
        "rows_written": len(intents),
        "seconds": round(time.perf_counter() - started, 2),
    }
    out |= await _overlap_reads(args.org, repo_id, args.live, args.overlap_reads)
    out["run_get_explain"] = await _explain_for_run(args.org, repo_id)
    return out


async def _overlap_reads(org: str, repo_id: str, live: int, n: int) -> dict[str, Any]:
    """`n` overlap reads of the shared file by a run that is not seeded, with and without
    the live filter, what the filtered read returned, and what the query log says each
    read."""
    ch = get_client()
    files = [(repo_id, _SHARED)]
    base = {"org": org, "files": files, "ns": "probe", "rid": "probe"}
    since = time.time()
    rows: list[dict[str, Any]] = []
    with own_write_reads():
        with query_tag(_OVERLAP_TAG):
            for _ in range(max(n, 1)):
                rows, cut = await overlap_hits(
                    ch, org, repo_id, files, [], ns="probe", run_id="probe"
                )
        with query_tag(_UNFILTERED_TAG):
            for _ in range(max(n, 1)):
                unfiltered = await ch.query_all(_UNFILTERED_SQL, base)
    until = time.time()
    runs = {str(r["run_id"]) for r in rows}
    return {
        "live_runs_returned": sum(1 for r in runs if r.startswith("live-")),
        "live_runs_expected": live,
        "finished_runs_returned": sum(1 for r in runs if r.startswith("done-")),
        "cut": cut,
        "unfiltered_rows_returned": len(unfiltered),
        "overlap_read": await _logged(_OVERLAP_TAG, since, until),
        "overlap_read_without_live_filter": await _logged(_UNFILTERED_TAG, since, until),
    }


async def _logged(tag: str, since: float, until: float) -> dict[str, Any]:
    """Per-statement figures of the statements tagged `tag` in the window."""
    ch = get_client()
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    row = await ch.query_one(
        """
        SELECT count() AS statements,
               quantile(0.5)(query_duration_ms) AS p50_ms,
               quantile(0.99)(query_duration_ms) AS p99_ms,
               avg(read_rows) AS read_rows,
               avg(read_bytes) AS read_bytes,
               max(memory_usage) AS max_memory
        FROM system.query_log
        WHERE type = 'QueryFinish'
          AND event_time BETWEEN toDateTime({since:UInt32}) AND toDateTime({until:UInt32})
          AND startsWith(log_comment, {tag:String})
        """,
        {"since": int(since), "until": int(until) + 2, "tag": tag},
    )
    return {k: round(float(v), 1) for k, v in (row or {}).items()}


async def _explain_for_run(org: str, repo_id: str) -> list[str]:
    """`EXPLAIN indexes = 1` of `run.get`'s read of one live run's intents."""
    rows = await get_client().query_all(
        """
        EXPLAIN indexes = 1
        SELECT path, symbol, source, kind, min(first_seen), max(last_seen)
        FROM loom.run_intents
        PREWHERE org = {org:String} AND repo_id = {repo_id:String}
        WHERE namespace = 'ns-0' AND run_id = 'live-0000'
        GROUP BY path, symbol, source, kind
        LIMIT 500
        """,
        {"org": org, "repo_id": repo_id},
    )
    return [str(next(iter(r.values()))) for r in rows]


def _percentile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    return round(ordered[min(len(ordered) - 1, int(q * len(ordered)))], 1)


async def _keeper_transactions() -> int:
    row = await get_client().query_one(
        "SELECT value FROM system.events WHERE event = 'ZooKeeperTransactions'"
    )
    return int((row or {}).get("value") or 0)


async def _statements(since: float, until: float) -> dict[str, Any]:
    """The `run.progress` statements of the window, from the query log, by their tag."""
    ch = get_client()
    # Only the query log: a flush of every system log waits on the slowest of them.
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    row = await ch.query_one(
        """
        SELECT count() AS statements,
               quantile(0.5)(query_duration_ms) AS p50_ms,
               quantile(0.99)(query_duration_ms) AS p99_ms,
               avg(read_rows) AS read_rows,
               avg(read_bytes) AS read_bytes,
               max(memory_usage) AS max_memory
        FROM system.query_log
        WHERE type = 'QueryFinish'
          AND event_time BETWEEN toDateTime({since:UInt32}) AND toDateTime({until:UInt32})
          AND startsWith(log_comment, 'run.progress ')
        """,
        {"since": int(since), "until": int(until) + 2},
    )
    return {k: round(float(v), 1) for k, v in (row or {}).items()}


async def _begin(client: httpx.AsyncClient, body: dict[str, Any]) -> str:
    r = await client.post("/v1/run.begin", json=body)
    r.raise_for_status()
    return str(r.json()["run_id"])


def _client(base_url: str, token: str) -> httpx.AsyncClient:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    limits = httpx.Limits(max_connections=256, max_keepalive_connections=256)
    return httpx.AsyncClient(base_url=base_url, headers=headers, timeout=30.0, limits=limits)


async def _send_share(
    share: int, shares: int, plan: dict[str, Any]
) -> tuple[list[float], list[float], dict[str, int]]:
    """Send the reports `i` with `i % shares == share`, each at `start + i / rate`, as a
    task of its own, so a slow answer delays no later report. Returns the latencies of
    the answered reports, how late each report started, and the errors by kind."""
    runs: list[list[str]] = plan["runs"]
    rate, start = plan["rate"], plan["start"]
    latencies: list[float] = []
    lags: list[float] = []
    errors: dict[str, int] = {}

    async def report(client: httpx.AsyncClient, i: int) -> None:
        namespace, run_id = runs[i % len(runs)]
        body = {
            "org": plan["org"],
            "namespace": namespace,
            "run_id": run_id,
            "turn_open": i % 5 != 4,
            "waiting": "permission" if i % 7 == 0 else "",
            "signal_seq": int(time.time() * 1000) + i,
            "last_action": f"tool call {i}",
        }
        t0 = time.perf_counter()
        try:
            r = await client.post("/v1/run.progress", json=body)
            if r.status_code != 200:
                errors[str(r.status_code)] = errors.get(str(r.status_code), 0) + 1
                return
        except httpx.HTTPError as e:
            errors[type(e).__name__] = errors.get(type(e).__name__, 0) + 1
            return
        latencies.append((time.perf_counter() - t0) * 1000)

    async with _client(plan["base_url"], plan["token"]) as client:
        tasks: list[asyncio.Task[None]] = []
        for i in range(share, plan["total"], shares):
            due = start + i / rate
            await asyncio.sleep(max(0.0, due - time.time()))
            lags.append((time.time() - due) * 1000)
            tasks.append(asyncio.create_task(report(client, i)))
        await asyncio.gather(*tasks)
    return latencies, lags, errors


def _send_share_process(
    share: int, shares: int, plan: dict[str, Any]
) -> tuple[list[float], list[float], dict[str, int]]:
    return asyncio.run(_send_share(share, shares, plan))


async def _progress_rate(args: argparse.Namespace) -> dict[str, Any]:
    runs: list[list[str]] = []
    async with _client(args.base_url, args.token) as client:
        for n in range(args.namespaces):
            namespace = f"ns-{n}"
            for k in range(args.runs_per_namespace):
                body = {
                    "org": args.org,
                    "namespace": namespace,
                    "agent": f"agent-{k}",
                    "goal": "seeded run",
                    "repo": f"github.com/acme/repo-{(n + k) % max(args.repos, 1)}",
                    "branch": f"feature/{k}",
                    "environment": "bench",
                }
                runs.append([namespace, await _begin(client, body)])
    shares = max(1, args.senders)
    plan = {
        "org": args.org,
        "base_url": args.base_url,
        "token": args.token,
        "runs": runs,
        "rate": args.progress_rate,
        "total": int(args.progress_rate * args.seconds),
        # The sender processes start before the first report is due.
        "start": time.time() + (2.0 if shares > 1 else 0.1),
    }
    keeper_before = await _keeper_transactions()
    loop = asyncio.get_running_loop()
    with ProcessPoolExecutor(shares, mp_context=multiprocessing.get_context("spawn")) as pool:
        parts = await asyncio.gather(
            *(
                loop.run_in_executor(pool, _send_share_process, k, shares, plan)
                for k in range(shares)
            )
        )
    until = time.time()
    keeper_after = await _keeper_transactions()
    latencies = [v for part in parts for v in part[0]]
    lags = [v for part in parts for v in part[1]]
    errors: dict[str, int] = {}
    for part in parts:
        for kind, count in part[2].items():
            errors[kind] = errors.get(kind, 0) + count
    elapsed = until - plan["start"]
    return {
        "org": args.org,
        "target_rate": args.progress_rate,
        "per_namespace_rate": round(args.progress_rate / max(args.namespaces, 1), 1),
        "senders": shares,
        "achieved_rate": round(len(latencies) / elapsed, 1) if elapsed else 0.0,
        "reports": plan["total"],
        "errors": errors,
        "p50_ms": _percentile(latencies, 0.50),
        "p95_ms": _percentile(latencies, 0.95),
        "p99_ms": _percentile(latencies, 0.99),
        # How late the senders started their reports: a high value means the senders, not
        # the server, set the rate.
        "send_lag_p99_ms": _percentile(lags, 0.99),
        "keeper_transactions_per_s": round((keeper_after - keeper_before) / elapsed, 1),
        "statements": await _statements(plan["start"], until),
    }


async def _main(args: argparse.Namespace) -> dict[str, Any]:
    await get_client().connect()
    try:
        if args.progress_rate:
            return await _progress_rate(args)
        if args.table == "run_state":
            return await _seed_run_state(args)
        if args.table == "run_checks":
            return await _seed_run_checks(args)
        if args.table == "run_intents":
            return await _seed_run_intents(args)
        if args.table == "code_run_links":
            return await _seed_code_run_links(args)
        if args.table == "code_pr_history":
            return await _seed_code_pr_history(args)
        raise SystemExit(f"unknown table {args.table!r}")
    finally:
        await get_client().disconnect()


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument(
        "--table",
        default="run_state",
        choices=["run_state", "run_checks", "run_intents", "code_run_links", "code_pr_history"],
    )
    p.add_argument("--org", default="", help="the org the rows go under (run-coord-<run>)")
    p.add_argument("--runs", type=int, default=10_000, help="runs to write (--table)")
    p.add_argument("--active", type=int, default=5_000, help="of them, active (--table)")
    p.add_argument(
        "--point-reads", type=int, default=0, help="seeded runs to read one by one (--table)"
    )
    p.add_argument(
        "--fleet-reads",
        type=int,
        default=0,
        help="reads of every seeded namespace's active runs (--table run_state)",
    )
    p.add_argument(
        "--checks-per-run", type=int, default=20, help="checks a run (--table run_checks)"
    )
    p.add_argument(
        "--days",
        type=int,
        default=30,
        help="days the checks ran, the links were recorded or the pull requests merged over "
        "(--table run_checks, code_run_links, code_pr_history)",
    )
    p.add_argument(
        "--commits-per-run", type=int, default=50, help="commits a run (--table code_run_links)"
    )
    p.add_argument(
        "--pending", type=int, default=0, help="commits left pending (--table code_run_links)"
    )
    p.add_argument(
        "--prs", type=int, default=100_000, help="merged pull requests (--table code_pr_history)"
    )
    p.add_argument("--live", type=int, default=50, help="live runs (--table run_intents)")
    p.add_argument("--paths", type=int, default=200, help="path rows a live run holds")
    p.add_argument(
        "--finished-days",
        type=int,
        default=0,
        help="days of finished runs, 50 a day (at most 30, the TTL)",
    )
    p.add_argument("--overlap-reads", type=int, default=50, help="overlap reads to measure")
    p.add_argument("--namespaces", type=int, default=20)
    p.add_argument("--repos", type=int, default=10)
    p.add_argument("--progress-rate", type=float, default=0.0, help="run.progress calls a second")
    p.add_argument("--seconds", type=float, default=60.0)
    p.add_argument("--runs-per-namespace", type=int, default=5)
    p.add_argument(
        "--senders", type=int, default=1, help="processes that send the reports (--progress-rate)"
    )
    p.add_argument("--base-url", default="http://localhost:7777")
    p.add_argument("--token", default="", help="a writer's bearer for every namespace")
    args = p.parse_args(argv)
    args.org = args.org or f"run-coord-{uuid.uuid4().hex[:8]}"
    print(json.dumps(asyncio.run(_main(args)), indent=2, default=str))


if __name__ == "__main__":
    main()
