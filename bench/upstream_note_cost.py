"""What upstream notes add to the reads that carry them, in a namespace of a million edges.

`--build` writes three namespaces of one org through a server, and edges straight into
its ClickHouse (the `LOOM_CH_*` settings, from the environment or `.env`). Each holds the
memory `up/policy` and `--dependents` memories (1,000) written to rest on it. In `notes`
each of them has a `depends_on` edge to `up/policy`; `uncounted` holds no counted edge,
and `baseline` no edge. In `notes` and `uncounted`, `precedes` edges out of keys under
the dependents' (`dep/0001/<n>`), each dependent's dated over the last `--months` month
partitions, bring the namespace to `--edges` edges (1,000,000). Edges link memory keys,
so they sort among a page's keys, and a read of the page's edges selects a granule
around each of its keys in each part. `up/policy` is then revised in all three, so every
dependent in `notes` carries a note. `--other-edges N` also writes N `precedes` edges
into namespaces of `--edges` edges each beside them (`other-000`, ...), so the edge reads
run in a table of that size.

`--run` reads the dependents `--build` linked, then sends memory.get (of a dependent),
memory.search, memory.health and namespace.worklist (`upstream_changed`) `--calls` times
to each namespace, one call to each in turn; first alone, then beside a writer that sets
a memory in `notes` every `--writer-interval-ms`. For each read and namespace it reports
the p50, p95 and p99 with the client round trip, and what the requests' statements read
(`system.query_log` under each request's tag): rows, the rows of the statements that
read the edges, ClickHouse time and the projections used, each a call. For `notes` and
`uncounted` it reports the p99 they add over `baseline`: in `uncounted` what a page
without counted edges pays, in `notes` what a page of dependents pays. `--run` exits 1
when a read's p99 in `notes` passes its bound (memory.get 25 ms, memory.search 200 ms,
memory.health 400 ms, namespace.worklist 3,000 ms) or a read in `notes` answered without
its notes. `--erase` erases the namespaces `--build` writes, given the same `--edges` and
`--other-edges`.

`--scenario chain` measures memory.chain in `notes` instead. `--build --scenario chain`
adds to a built `notes` the memory `chain/seed`, which on its why side rests on one key
(hop 1), that on one (hop 2), that on 197 (hop 3) and each of those on 5 (hop 4); its
impact side holds the same `depends_on` edges the other way. The rows, each of random
words, are written through the server, the edges straight into ClickHouse. A walk's last
read takes a frontier of 197 keys, the most its cap of 200 keys leaves, and a walk four
deep ends cut. `--run --scenario chain` sends memory.chain (`direction: both`) at depths
3 and 4 to `notes` alone and holds each p99 to the op's catalog budget (500 ms; the
`depth_4` shape's 800 ms); an answer whose deepest node is short of the depth asked
counts as untreated.

Free: the server runs the fake embedder and the fake LLM, and `--build` refuses a
ClickHouse that holds another org's memory, so point it only at one started for it.

    PYTHONPATH=$PWD .venv/bin/python -m bench.upstream_note_cost --base-url http://localhost:7790 \\
        --org upstream-cost --build
    PYTHONPATH=$PWD .venv/bin/python -m bench.upstream_note_cost --base-url http://localhost:7790 \\
        --org upstream-cost --run --out bench/out/upstream_note_cost.json
    PYTHONPATH=$PWD .venv/bin/python -m bench.upstream_note_cost --base-url http://localhost:7790 \\
        --org upstream-cost --build --scenario chain
    PYTHONPATH=$PWD .venv/bin/python -m bench.upstream_note_cost --base-url http://localhost:7790 \\
        --org upstream-cost --run --scenario chain --out bench/out/upstream_chain_cost.json
    PYTHONPATH=$PWD .venv/bin/python -m bench.upstream_note_cost --base-url http://localhost:7790 \\
        --org upstream-cost --erase
"""

from __future__ import annotations

import argparse
import asyncio
import functools
import json
import os
import secrets
import sys
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from bench._http import post, post_json
from bench.bench_namespaces import erase_bench_namespaces_sync, register_bench_namespace_sync
from scripts.ops.benchmark import percentile

SUBJECT = "upstream-note-cost-bench"
TOKEN_TTL_S = 6 * 3600
AGENT = "bench"
NOTES, UNCOUNTED, BASELINE = "notes", "uncounted", "baseline"
# The namespaces holding the same memories, each sent every read.
NAMESPACES = (NOTES, UNCOUNTED, BASELINE)
UPSTREAM = "up/policy"
QUERY = "deploy freeze policy for the release train"
# The p99 each read is held to in `notes`, in ms.
BOUNDS_MS = {
    "memory.get": 25,
    "memory.search": 200,
    "memory.health": 400,
    "namespace.worklist": 3_000,
}
# Writes sent at once while building.
WRITERS = 8
# The chain scenario's seed, in `notes`, and the keys each of its hop 3 keys rests on.
CHAIN_SEED = "chain/seed"
CHAIN_FAN = 5
# The keys at hop 3 of each side: the most a walk's cap of 200 keys leaves after hops 1
# and 2 and one key of hop 4.
CHAIN_WIDE = 197
CHAIN_DEPTHS = (3, 4)


class HarnessError(RuntimeError):
    """The harness cannot go on: the store is not its own, the fixture is there already, or
    a namespace was not registered or erased."""


def dependent(i: int) -> str:
    return f"dep/{i:04d}"


def fixture_namespaces(args: argparse.Namespace) -> list[str]:
    """The namespaces `--build` writes: `NAMESPACES`, then those holding `--other-edges`
    at `--edges` each."""
    others = -(-args.other_edges // args.edges)
    return [*NAMESPACES, *(f"other-{i:03d}" for i in range(others))]


@dataclass(frozen=True)
class Read:
    op: str
    # The body of call `i`, beside org and namespace.
    body: Callable[[int], dict[str, Any]]
    # Whether an answer from `notes` carries what the read exists to measure.
    noted: Callable[[dict[str, Any]], bool]
    # The p99 the read is held to in `notes`, in ms.
    bound_ms: float
    # The read in the report: its op, and the shape that tells two reads of one op apart.
    name: str = ""

    @property
    def label(self) -> str:
        return self.name or self.op


def reads(dependents: int) -> list[Read]:
    return [
        Read(
            "memory.get",
            lambda i: {"agent": AGENT, "memory_key": dependent(i % dependents)},
            lambda out: bool(out.get("upstream_changes")),
            BOUNDS_MS["memory.get"],
        ),
        Read(
            "memory.search",
            lambda i: {"query": QUERY},
            lambda out: any(h.get("upstream_changed") for h in out["results"]),
            BOUNDS_MS["memory.search"],
        ),
        # A count cut at its slice may answer 0: that it ran is the namespace's edges,
        # and that it answered is a count.
        Read(
            "memory.health",
            lambda i: {},
            lambda out: (
                out["staleness"]["upstream_edges"]
                and out["staleness"]["upstream_flagged"] is not None
            ),
            BOUNDS_MS["memory.health"],
        ),
        Read(
            "namespace.worklist",
            lambda i: {"kinds": ["upstream_changed"]},
            lambda out: any(e["kind"] == "upstream_changed" for e in out["entries"]),
            BOUNDS_MS["namespace.worklist"],
        ),
    ]


def deepest(out: dict[str, Any]) -> int:
    """The hop of a chain answer's deepest node; 0 for the seed alone."""
    return max((int(n["hop"]) for n in out["nodes"]), default=0)


def chain_reads() -> list[Read]:
    """memory.chain both ways at each of `CHAIN_DEPTHS`, each held to its catalog budget."""
    from server.settings.catalog import OP_BUDGETS_P99_MS, OP_SHAPE_BUDGETS_P99_MS

    def read(depth: int) -> Read:
        bound = OP_BUDGETS_P99_MS["memory.chain"]
        if depth == 4:
            bound = OP_SHAPE_BUDGETS_P99_MS["memory.chain"]["depth_4"]
        return Read(
            "memory.chain",
            lambda i: {"memory_key": CHAIN_SEED, "direction": "both", "depth": depth},
            lambda out: deepest(out) >= depth,
            bound,
            f"memory.chain depth {depth}",
        )

    return [read(depth) for depth in CHAIN_DEPTHS]


def chain_links() -> list[tuple[str, str]]:
    """The chain fixture's `depends_on` edges, (from, to): on the why side the seed rests
    on hop 1, which rests on hop 2, which rests on `CHAIN_WIDE` keys, each resting on
    `CHAIN_FAN`; on the impact side each of those keys rests on the one before it."""
    links: list[tuple[str, str]] = []
    for side in ("why", "impact"):
        hop1, hop2 = f"chain/{side}/1", f"chain/{side}/2"
        pairs = [(CHAIN_SEED, hop1), (hop1, hop2)]
        for i in range(CHAIN_WIDE):
            wide = f"chain/{side}/3/{i:03d}"
            pairs.append((hop2, wide))
            pairs += [(wide, f"chain/{side}/4/{i:03d}/{j}") for j in range(CHAIN_FAN)]
        # Impact walks from what rests on a key: the same edges the other way.
        links += pairs if side == "why" else [(b, a) for a, b in pairs]
    return links


# --- the store ---------------------------------------------------------------------------


@contextmanager
def _clickhouse() -> Iterator[tuple[Any, asyncio.AbstractEventLoop]]:
    """The server's ClickHouse client and the loop it runs on."""
    from server.core import ch as core_ch

    core_ch.set_query_tag("bench.upstream_note_cost")
    loop = asyncio.new_event_loop()
    ch = core_ch.get_client()
    loop.run_until_complete(ch.connect())
    try:
        yield ch, loop
    finally:
        loop.run_until_complete(ch.disconnect())
        loop.close()


async def _own_store(ch: Any, org: str) -> None:
    rows = await ch.query_all(
        "SELECT count() AS n FROM loom.memory WHERE org != {org:String}", params={"org": org}
    )
    if int(rows[0]["n"]):
        raise HarnessError(
            f"this ClickHouse holds {rows[0]['n']} memory rows of other orgs: point the"
            " harness only at a store started for it"
        )


async def _edges(ch: Any, org: str, namespace: str, n: int, under: list[str], months: int) -> None:
    """`n` `precedes` edges out of keys `<key>/<number>` under the keys `under`, so they
    sort among them; each key's spread over the last `months` month partitions."""
    await ch.execute(
        f"""
        INSERT INTO loom.operator_edges
            (org, namespace, from_key, to_key, relation, author, created_at)
        WITH {{under:Array(String)}} AS under, length(under) AS k
        SELECT {{org:String}}, {{ns:String}},
               concat(under[number % k + 1], '/', toString(number)),
               concat(under[number % k + 1], '/', toString(number + k)),
               'precedes', 'bench', now() - toIntervalMonth(intDiv(number, k) % {int(months)})
        FROM numbers({int(n)})
        """,
        params={"org": org, "ns": namespace, "under": under},
    )


async def _held(ch: Any, org: str, names: list[str]) -> list[str]:
    """Those of `names` that hold edges or memories in the org."""
    rows = await ch.query_all(
        "SELECT DISTINCT namespace FROM loom.operator_edges"
        " WHERE org = {org:String} AND namespace IN {names:Array(String)}"
        " UNION DISTINCT SELECT DISTINCT namespace FROM loom.memory"
        " WHERE org = {org:String} AND namespace IN {names:Array(String)}",
        params={"org": org, "names": names},
    )
    return sorted(str(r["namespace"]) for r in rows)


async def _dependents(ch: Any, org: str) -> int:
    """The memories `--build` linked to `up/policy` in `notes`."""
    rows = await ch.query_all(
        "SELECT count() AS n FROM loom.operator_edges FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String} AND to_key = {up:String}"
        " AND relation = 'depends_on' AND tombstoned_at IS NULL",
        params={"org": org, "ns": NOTES, "up": UPSTREAM},
    )
    return int(rows[0]["n"])


async def _chain_built(ch: Any, org: str) -> bool:
    """Whether `notes` holds the chain fixture's seed."""
    rows = await ch.query_all(
        "SELECT count() AS n FROM loom.memory"
        " WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = {seed:String}",
        params={"org": org, "ns": NOTES, "seed": CHAIN_SEED},
    )
    return bool(int(rows[0]["n"]))


async def _chain_edges(ch: Any, org: str, links: list[tuple[str, str]]) -> None:
    """The chain fixture's edges in `notes`, as `_edges` writes its own."""
    await ch.execute(
        """
        INSERT INTO loom.operator_edges
            (org, namespace, from_key, to_key, relation, author, created_at)
        SELECT {org:String}, {ns:String}, link.1, link.2, 'depends_on', 'bench', now()
        FROM (SELECT arrayJoin(arrayZip({froms:Array(String)}, {tos:Array(String)})) AS link)
        """,
        params={
            "org": org,
            "ns": NOTES,
            "froms": [a for a, _ in links],
            "tos": [b for _, b in links],
        },
    )


async def _reads_of(ch: Any, op: str, request_ids: list[str]) -> dict[str, Any]:
    """What the statements of these requests read, a call."""
    from server.core import ch_names

    await ch.execute("SYSTEM FLUSH LOGS query_log")
    [row] = await ch.query_all(
        """
        SELECT count() AS statements, sum(read_rows) AS rows, sum(read_bytes) AS read_bytes,
               sumIf(read_rows, has(tables, {edges:String})) AS edge_rows,
               sum(query_duration_ms) AS ch_ms,
               groupUniqArrayArray(projections) AS projections
        FROM system.query_log
        WHERE type = 'QueryFinish' AND event_date >= yesterday()
          AND startsWith(log_comment, {op:String})
          AND splitByChar(' ', log_comment)[2] IN {ids:Array(String)}
        """,
        params={
            "op": op + " ",
            "ids": request_ids,
            "edges": f"{ch_names.physical('loom')}.operator_edges",
        },
    )
    n = max(1, len(request_ids))
    counts = ("statements", "rows", "read_bytes", "edge_rows")
    out = {k: round(int(row[k] or 0) / n, 1) for k in counts}
    return out | {
        "ch_ms": round(float(row["ch_ms"] or 0) / n, 1),
        "projections": row["projections"],
    }


# --- build ---------------------------------------------------------------------------------


def _build(args: argparse.Namespace, http: httpx.Client) -> None:
    send = functools.partial(post_json, http, timeout_s=120)

    def each(calls: list[tuple[str, dict[str, Any]]]) -> None:
        """Send the `(op, body)` calls, `WRITERS` at a time."""
        with ThreadPoolExecutor(WRITERS) as pool:
            list(pool.map(lambda c: send(f"/v1/{c[0]}", {"org": args.org} | c[1]), calls))

    def memory_set(ns: str, key: str, value: str) -> tuple[str, dict[str, Any]]:
        return "memory.set", {"namespace": ns, "agent": AGENT, "memory_key": key, "value": value}

    def link(key: str) -> tuple[str, dict[str, Any]]:
        body = {"namespace": NOTES, "from_key": key, "to_key": UPSTREAM}
        return "memory.link", body | {"relation": "depends_on"}

    began = time.monotonic()
    names = fixture_namespaces(args)
    dependents = [dependent(i) for i in range(args.dependents)]
    with _clickhouse() as (ch, loop):
        loop.run_until_complete(_own_store(ch, args.org))
        if held := loop.run_until_complete(_held(ch, args.org, names)):
            raise HarnessError(f"{', '.join(held)} hold rows already: run --erase first")
        for ns in names:
            if not register_bench_namespace_sync(
                send, org=args.org, namespace=ns, description="upstream note cost fixture"
            ):
                raise HarnessError(f"{ns} was not registered: nothing is written to it")
        each([memory_set(ns, UPSTREAM, "Releases freeze on Thursdays.") for ns in NAMESPACES])
        each(
            [
                memory_set(ns, key, f"Dependent {key} follows the deploy freeze policy.")
                for ns in NAMESPACES
                for key in dependents
            ]
        )
        each([link(key) for key in dependents])
        for ns, n in ((NOTES, args.edges - args.dependents), (UNCOUNTED, args.edges)):
            loop.run_until_complete(_edges(ch, args.org, ns, n, dependents, args.months))
        others = zip(names[len(NAMESPACES) :], range(0, args.other_edges, args.edges), strict=True)
        for ns, start in others:
            n = min(args.edges, args.other_edges - start)
            loop.run_until_complete(_edges(ch, args.org, ns, n, ["k"], args.months))
    time.sleep(1.1)  # the second the links were written has passed
    each([memory_set(ns, UPSTREAM, "Releases freeze on Wednesdays.") for ns in NAMESPACES])
    print(f"built in {time.monotonic() - began:.0f} s", flush=True)


def _words() -> str:
    """Random words: rows of one text would read as duplicates and conflicts of each other,
    and their write passes would version each many times."""
    return " ".join(secrets.token_hex(4) for _ in range(6))


def _build_chain(args: argparse.Namespace, http: httpx.Client) -> None:
    """The chain fixture, added to a built `notes`: its rows through the server, so a walk
    shows them, and its edges straight into ClickHouse."""
    send = functools.partial(post_json, http, timeout_s=120)
    began = time.monotonic()
    links = chain_links()
    keys = sorted({k for link in links for k in link})
    with _clickhouse() as (ch, loop):
        loop.run_until_complete(_own_store(ch, args.org))
        if not loop.run_until_complete(_dependents(ch, args.org)):
            raise HarnessError(f"{NOTES} is not built: run --build first")
        if loop.run_until_complete(_chain_built(ch, args.org)):
            raise HarnessError(f"{NOTES} holds {CHAIN_SEED} already: run --erase first")
        body = {"org": args.org, "namespace": NOTES, "agent": AGENT}
        with ThreadPoolExecutor(WRITERS) as pool:
            list(
                pool.map(
                    lambda key: send(
                        "/v1/memory.set", body | {"memory_key": key, "value": _words()}
                    ),
                    keys,
                )
            )
        loop.run_until_complete(_chain_edges(ch, args.org, links))
    print(
        f"built {len(keys)} rows and {len(links)} edges in {time.monotonic() - began:.0f} s",
        flush=True,
    )


# --- run -----------------------------------------------------------------------------------


def _call(http: httpx.Client, op: str, body: dict[str, Any]) -> tuple[float, str, dict[str, Any]]:
    """One call: its time in ms with the round trip, its request id and its answer."""
    began = time.perf_counter()
    r = post(http, f"/v1/{op}", body, timeout_s=60)
    return (time.perf_counter() - began) * 1000, r.headers["X-Request-Id"], r.json()


@contextmanager
def _writer(http: httpx.Client, org: str, interval_s: float) -> Iterator[None]:
    """A memory set in `notes` every `interval_s` for the block."""
    stop = threading.Event()

    def write() -> None:
        n = 0
        while not stop.wait(interval_s):
            body = {"org": org, "namespace": NOTES, "agent": AGENT, "memory_key": f"writer/{n}"}
            post_json(http, "/v1/memory.set", body | {"value": f"Write {n} beside the reads."})
            n += 1

    thread = threading.Thread(target=write, daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()


# What the statements of a read's requests read, a call: `_reads_of` on the run's store.
ReadsOf = Callable[[str, list[str]], dict[str, Any]]


def _measure(
    args: argparse.Namespace,
    http: httpx.Client,
    mode: str,
    read: Read,
    reads_of: ReadsOf,
    namespaces: tuple[str, ...] = NAMESPACES,
) -> dict[str, Any]:
    """`read` sent `args.calls` times to each of `namespaces`, one call to each in turn,
    and what the calls took and read; with `baseline` among them, what each of the others
    adds over it."""
    times: dict[str, list[float]] = {ns: [] for ns in namespaces}
    ids: dict[str, list[str]] = {ns: [] for ns in namespaces}
    untreated = 0
    for i in range(args.calls):
        for ns in namespaces:
            took, request_id, out = _call(
                http, read.op, {"org": args.org, "namespace": ns} | read.body(i)
            )
            times[ns].append(took)
            ids[ns].append(request_id)
            if ns == NOTES and not read.noted(out):
                untreated += 1
    row: dict[str, Any] = {"mode": mode, "op": read.op, "read": read.label}
    row |= {"bound_ms": read.bound_ms, "untreated": untreated}
    for ns in namespaces:
        spread = {f"p{p}_ms": round(percentile(times[ns], p / 100), 1) for p in (50, 95, 99)}
        row[ns] = spread | reads_of(read.op, ids[ns])
    if BASELINE in namespaces:
        for ns in (NOTES, UNCOUNTED):
            row[ns]["added_p99_ms"] = round(row[ns]["p99_ms"] - row[BASELINE]["p99_ms"], 1)
    row["over"] = row[NOTES]["p99_ms"] > read.bound_ms
    return row


def _measure_all(
    args: argparse.Namespace,
    http: httpx.Client,
    sent: list[Read],
    reads_of: ReadsOf,
    namespaces: tuple[str, ...] = NAMESPACES,
) -> list[dict[str, Any]]:
    results = []
    for mode in ("alone", "writer"):
        beside = (
            _writer(http, args.org, args.writer_interval_ms / 1000)
            if mode == "writer"
            else nullcontext()
        )
        with beside:
            for read in sent:
                results.append(_measure(args, http, mode, read, reads_of, namespaces))
                print(json.dumps(results[-1]), flush=True)
    return results


def _report(results: list[dict[str, Any]]) -> str:
    lines = [
        "| Mode | Read | Namespace | p50 | p95 | p99 | Bound | Added p99 | Rows a call |"
        " Read bytes a call | Edge rows a call | Statements a call |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for r in results:
        for ns in (NOTES, UNCOUNTED):
            if ns not in r:
                continue
            n = r[ns]
            bound = r["bound_ms"] if ns == NOTES else "-"
            lines.append(
                f"| {r['mode']} | {r['read']} | {ns} | {n['p50_ms']} | {n['p95_ms']}"
                f" | {n['p99_ms']} | {bound} | {n.get('added_p99_ms', '-')} | {n['rows']:,}"
                f" | {n['read_bytes']:,} | {n['edge_rows']:,} | {n['statements']} |"
            )
    return "\n".join(lines)


def _run(args: argparse.Namespace, http: httpx.Client) -> int:
    with _clickhouse() as (ch, loop):
        dependents = loop.run_until_complete(_dependents(ch, args.org))
        if not dependents:
            raise HarnessError(f"{NOTES} holds no memory linked to {UPSTREAM}: run --build first")
        sent, namespaces = reads(dependents), NAMESPACES
        if args.scenario == "chain":
            if not loop.run_until_complete(_chain_built(ch, args.org)):
                raise HarnessError(f"{NOTES} holds no {CHAIN_SEED}: run --build --scenario chain")
            sent, namespaces = chain_reads(), (NOTES,)

        def reads_of(op: str, request_ids: list[str]) -> dict[str, Any]:
            return loop.run_until_complete(_reads_of(ch, op, request_ids))

        results = _measure_all(args, http, sent, reads_of, namespaces)
    memory = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(
        json.dumps(
            {
                "machine": {"cores": os.cpu_count(), "memory_gb": round(memory / 2**30)},
                "scenario": args.scenario,
                "calls": args.calls,
                "dependents": dependents,
                "results": results,
            },
            indent=2,
        )
        + "\n"
    )
    print(_report(results))
    failed = [r for r in results if r["over"] or r["untreated"]]
    for r in failed:
        print(f"{r['mode']} {r['op']}: p99 over its bound or answered without notes")
    return 1 if failed else 0


def _client(base_url: str, org: str) -> httpx.Client:
    """A client whose token is an admin of the org: an erasure of a list of namespaces
    takes no less."""
    from server.auth import keyring
    from server.auth.jwt import mint_token

    keyring.load_for_offline_mint()
    token = mint_token(
        subject=SUBJECT,
        org=org,
        namespaces=["*"],
        roles=["org_admin"],
        ttl_seconds=TOKEN_TTL_S,
        is_service_account=True,
    )
    return httpx.Client(base_url=base_url, timeout=60, headers={"Authorization": f"Bearer {token}"})


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    p.add_argument("--base-url", required=True)
    p.add_argument("--org", required=True, help="the org the fixture is written in")
    step = p.add_mutually_exclusive_group(required=True)
    step.add_argument("--build", action="store_true", help="write the fixture")
    step.add_argument("--run", action="store_true", help="send the reads and report")
    step.add_argument("--erase", action="store_true", help="erase the fixture")
    p.add_argument("--edges", type=int, default=1_000_000, help="edges in a namespace")
    p.add_argument(
        "--dependents", type=int, default=1_000, help="memories resting on up/policy (--build)"
    )
    p.add_argument("--months", type=int, default=12, help="month partitions the edges span")
    p.add_argument("--other-edges", type=int, default=0, help="edges in other namespaces")
    p.add_argument("--calls", type=int, default=100, help="calls a read and namespace")
    p.add_argument("--writer-interval-ms", type=float, default=100)
    p.add_argument(
        "--scenario",
        choices=("notes", "chain"),
        default="notes",
        help="notes: the reads that carry upstream notes; chain: memory.chain (--build, --run)",
    )
    p.add_argument("--out", default="bench/out/upstream_note_cost.json")
    args = p.parse_args(argv)
    if not 0 < args.dependents <= args.edges:
        p.error("--dependents must be between 1 and --edges")
    with _client(args.base_url, args.org) as http:
        try:
            health = http.get("/v1/health").json()
            if not (health.get("fake_embedding") and health.get("fake_llm")):
                raise HarnessError("the server is not on the fake embedder and the fake LLM")
            if args.build and args.scenario == "chain":
                _build_chain(args, http)
            elif args.build:
                _build(args, http)
            elif args.run:
                return _run(args, http)
            else:
                names = fixture_namespaces(args)
                send = functools.partial(post_json, http, timeout_s=600)
                if erase_bench_namespaces_sync(send, org=args.org, namespaces=names) != len(names):
                    raise HarnessError("the erasure was refused: see the command logged above")
        except HarnessError as e:
            print(f"error: {e}", file=sys.stderr)
            return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
