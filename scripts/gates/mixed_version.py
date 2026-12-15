"""Builds N-1 and N side by side on one ClickHouse (a rolling upgrade).

Boots the base build (default: the merge base with origin/main) on an empty
ClickHouse, then this checkout, which applies its newer migrations, then the
base again: the N-1 replica restarting on N's schema. A third process runs
this checkout with a changed dashboard bundle, as N+1's frontend would be.
Then it writes from each build and reads from the other, and checks:

- memories, runs and conflict verdicts one build wrote read back whole on the
  other, and survive the other build's version writes;
- a read at another time answers with a coverage block on N, and on a base build
  that has no such field serves today's row and names the field in `ignored_args`;
- a search or an ask at another time answers with a coverage block on N; a base
  build with no such search refuses a time field it has no argument for or names it
  in `ignored_args`, answers `as_of` on `memory.search` and `memory.ask` with a date
  filter on today's rows, and returns no coverage block for any of them;
- a `context.pack` with documents and a `memory.ask` that N serves under a run leave a
  receipt for the document passage each shows, which `run.reliance` lists on either
  build; the same reads served by a base build without passage receipts list the
  run's memory and no document (what a run lists is skipped where N-1 has no receipt
  table: N writes no receipt while such a replica serves);
- a `run.complete` that names the version of each memory it relied on
  (`used_versions`) is served by a base build that does not know the field, which
  stores the keys and names the field in `ignored_args`, from the op and from the
  Python run scope; a run N closes with the version it was served reads
  `reported_and_served`, and after a grade by such a base build reads `reported` with
  no version (what the run reads is skipped where N-1 has no receipt table);
- a document N deleted and the base build restored reads on N, at a time between the
  two, as deleted then, or, when the base build's record of the restore keeps no
  delete time, as restored since with the gap `not_recorded`;
- `memory.changes` on N lists, with a coverage block, the keys both builds wrote,
  and a base build that has no such op answers 404; `memory.history` with `since`
  and `until` lists the period's revisions on N, and a base build that does not
  read the two fields names them in `ignored_args`;
- a session capture sent with `proposed` to a base build that does not know the field
  is served there: it names the field in `ignored_args`, and N lists the facts it wrote
  (skipped where N-1 knows the field); so is one sent with `expire_offered_before` alone
  (skipped where N-1 knows that field);
- while N-1 serves, N refuses `knowledge.schema_checks.set`,
  `knowledge.schema_checks.run`, and `knowledge.query_history.add` with `query_log`
  false, with a 503 and a 30-second retry, and N-1 answers
  `knowledge.schema_checks.set` as 404 (each skipped where N-1 carries the migration
  N waits for, and such an N-1 serves `knowledge.schema_checks.list`); N serves
  `knowledge.schema_checks.list` and `knowledge.schema_checks.get` beside either base;
- a report filed through N that cites a schema check's result as evidence
  (`schema_check:<result id>`) is served by N with the reference, and N takes more
  evidence on it; a base build that does not know the reference kind serves the report
  without the reference and refuses more evidence on it with a 422, and a base build
  that knows the kind serves the reference (skipped where the base build has no report
  table);
- a review of a document stored without `target_revision`, as a build that does not
  know the column writes it, reads on N as a review that stored no revision once the
  text is stored again under the same hash: `last_review.target_revision` is null and
  `rewritten_since_review` is false; a base build that does not know the column serves
  the item with neither field, and one that knows it answers as N does (skipped where
  N-1 has no stewardship ops);
- while N-1 serves, N refuses a part of a shipped index (`code.paths_ingest`) with a
  503 and a 30-second retry, and N-1 answers the op as 404 (skipped where N-1 carries
  the staging tables);
- a column only a newer schema has (`ALTER ADD` here, as N+1's migration
  would) survives a version write by a build that does not know it
  (server/core/rmt_carry.py);
- a request field only the newer build knows (`live_sources` on
  `knowledge.search`) is answered by a build that knows it and named in
  `ignored_args` by one that does not, and neither refuses the request;
- a `knowledge.search` with `glossary` is answered with a `glossary` block by a
  build that knows the field and named in `ignored_args` by one that does not, and
  neither refuses the request;
- a lexical `knowledge.search` with `order: "recent"` over one document is
  answered with that document as one unscored hit by a build that knows the
  field and named in `ignored_args` by one that does not, and neither refuses
  the request;
- the second page of that search, read with the `next_cursor` of a build that
  knows `cursor`, holds the older of two documents and not the newer from a
  build that knows the field, and is named in `ignored_args` by one that does
  not;
- a `knowledge.upsert` and a `knowledge.bulk_add` entry that name a revision that is
  not live are stored by neither on N, which answers `outcome: conflict` with
  `current` and the entry `conflict` in `outcomes`; a base build that does not know
  `expected_revision` names it in `ignored_args` on the upsert and answers neither
  `outcome` nor `outcomes` (skipped where it answers `outcome` without the guard);
- a lexical `knowledge.search` on N over a namespace whose one document N-1
  added answers that document as a hit: the chunk length N ranks with is
  computed by ClickHouse for the insert of a build that does not name it;
- a row link of a pair of entities that N-1 inserts, and then deletes by
  making its row `high` over one of them, enters and leaves the `by_fact`
  projection N's migration put on `loom.entity_edge_rows`;
- N answers `knowledge.get` and `knowledge.search` of a copy of an assigned
  source two days unverified as for a missing document; N-1 answers both
  without an error, which prints whether it served the copy, and stays ready
  after N set an override of the withhold setting;
- a preview of an assignment sent to an N-1 that does not serve it answers 404
  and neither build then lists a source of the name;
- a build that boots on a ledger with migrations it does not carry logs the
  WARNING naming them;
- every asset a build's dashboard page names loads from a replica of the other
  build (needs npm);
- after the cross-boot each build answers ready;
- each build answers `insights.query` on the analyst entities at N's version,
  and no logged statement text or error holds the scope key or its pads
  (both skipped where N-1 has no analysis plane);
- with every process on `LOOM_BACKGROUND_WORKERS=auto`, exactly one process
  runs the workers, and it is N+1: its tree carries one no-op migration more,
  so N hands the lease over to it.

The rules these check are docs/architecture/rolling-upgrades.md. ClickHouse
runs in a throwaway container on its default config, so custom settings take
`SQL_`. `LOOM_CH_CONTAINER` gives the throwaway container an isolated name,
as in `dev/ci_start_clickhouse.sh`. The gate needs docker; without it, or `git`,
it skips with exit 0, or fails with `--require` (CI).

With `--schema-from-head` this checkout boots first on the empty ClickHouse and the
base build starts once, on the schema this checkout created: for a published base
build whose migrations the ClickHouse release under test refuses. That run checks
that the base build serves beside this checkout, not that it installs or that this
checkout migrates a schema the base build created.

    python scripts/gates/mixed_version.py [--base REV] [--schema-from-head] [--keep] [--require]
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import dataclasses
import hashlib
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:  # run as a file: this checkout's server, not an installed one
    sys.path.insert(0, str(ROOT))

from server.core.sql_literal import sql_string  # noqa: E402
from server.insights.domain import analysis as boundary  # noqa: E402
from server.knowledge.domain import assigned_source  # noqa: E402
from server.knowledge.domain.search_order import UNSCORED_SOURCE  # noqa: E402

CH_IMAGE = os.environ.get("LOOM_CLICKHOUSE_IMAGE", "clickhouse/clickhouse-server:26.10.4.207")
CH_PASSWORD = "loomdev"
JWT_SECRET = "mixed-version-gate-secret-" + "0" * 32
# How long the carrying processes may take to acknowledge a change of loom.memory's
# columns (server/core/rmt_carry.py `ACK_WAIT_S`).
CARRY_ACK_WAIT_S = 120.0
# The N+1 bundle: one line more in the entry module changes its hashed name.
NEXT_BUNDLE_LINE = '\nconsole.debug("mixed-version gate: the N+1 bundle");\n'
# How long a published asset or a settled lease may take to show.
SETTLE_S = 90.0
# How long a build may take to answer an op.
CALL_TIMEOUT_S = 60.0
# The most of a build's log a failed call prints.
LOGGED_MAX = 20000
# Where the record after a request's last one starts. uvicorn's `ERROR:` is left out:
# the traceback under it belongs to the request above.
_LOG_LINE = re.compile(r"^(?:\[req=|\d{4}-\d\d-\d\d |INFO:)", re.MULTILINE)
# How long a row link written or deleted beside a response may take to show.
LINK_WAIT_S = 30.0
# How long a process may take to adopt an override of a setting: the default of
# `runtime_overrides_refresh_seconds`, which no build of the gate changes, and one
# refresh's own time.
OVERRIDE_WAIT_S = 15.0
# The entry another Loom instance indexes, and what configures the head build to take a
# shipped index for it. The base build is not given the entry: a build that does not
# read `indexer` clones the entry's remote.
SHIPPED = {"org": "mixed-shipped", "namespace": "code-shipped"}
SHIPPED_ENV = {
    "LOOM_CODE_PATHS_APPLY_ENABLED": "true",
    "LOOM_CODE_REPOS_JSON": json.dumps(
        [{**SHIPPED, "repo": "gate/shipped", "indexer": "external"}]
    ),
}


_PORTS: list[int] = []


def _free_port() -> int:
    if _PORTS:
        return _PORTS.pop(0)
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _skip(why: str, *, required: bool) -> int:
    if required:
        print(f"mixed-version gate cannot run: {why}")
        return 1
    print(f"mixed-version gate skipped: {why}")
    return 0


def clickhouse_run_args(name: str, port: int) -> list[str]:
    """`docker run` for a throwaway ClickHouse named `name` on host port `port`, up to
    the image: the caller appends its own options, then the image."""
    cfg = ROOT / "deploy" / "clickhouse-config"
    mounts = [
        (ROOT / "deploy" / "lemmagen3", "/var/lib/clickhouse/lemmagen3"),
        (cfg / "lemmatizers.xml", "/etc/clickhouse-server/config.d/lemmatizers.xml"),
        (cfg / "nlp_user_settings.xml", "/etc/clickhouse-server/users.d/nlp_user_settings.xml"),
        (cfg / "keeper.xml", "/etc/clickhouse-server/config.d/keeper.xml"),
    ]
    cmd = ["docker", "run", "-d", "--name", name, "-p", f"127.0.0.1:{port}:8123"]
    cmd += ["-e", "CLICKHOUSE_DB=loom", "-e", "CLICKHOUSE_USER=loom"]
    cmd += [
        "-e",
        f"CLICKHOUSE_PASSWORD={CH_PASSWORD}",
        "-e",
        "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
    ]
    cmd += ["--ulimit", "nofile=262144:262144"]
    for src, dst in mounts:
        cmd += ["-v", f"{src}:{dst}:ro"]
    return cmd


@contextlib.contextmanager
def clickhouse(keep: bool) -> Iterator[int]:
    port = _free_port()
    name = os.environ.get("LOOM_CH_CONTAINER") or f"loom-mixed-{os.getpid()}"
    cmd = clickhouse_run_args(name, port)
    subprocess.run([*cmd, CH_IMAGE], check=True, capture_output=True)
    try:
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            with contextlib.suppress(httpx.HTTPError):
                if httpx.get(f"http://127.0.0.1:{port}/ping", timeout=2).status_code == 200:
                    break
            time.sleep(1)
        else:
            raise RuntimeError("ClickHouse did not start")
        yield port
    finally:
        if not keep:
            # `-v`: the image declares its data directory as an anonymous volume.
            subprocess.run(["docker", "rm", "-f", "-v", name], capture_output=True)


def sql(
    port: int,
    query: str,
    params: dict[str, str] | None = None,
    settings: dict[str, Any] | None = None,
) -> str:
    """`query`'s answer; `params` bind its `{name:Type}` placeholders. A
    setting that changes how the statement is logged goes with the request,
    since in a SETTINGS clause it does not cut the statement's own text."""
    bound = {f"param_{k}": v for k, v in (params or {}).items()}
    r = httpx.post(
        f"http://127.0.0.1:{port}/",
        params={"user": "loom", "password": CH_PASSWORD, **bound, **(settings or {})},
        content=query.encode(),
        timeout=60,
    )
    if r.status_code != 200:
        raise RuntimeError(f"ClickHouse: {r.text[:400]}")
    return r.text.strip()


def worktree_copy(into: Path) -> Path:
    """This checkout's files, tracked and untracked (not ignored), uncommitted edits included."""
    names = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files", "-co", "--exclude-standard", "-z"],
        check=True,
        capture_output=True,
    ).stdout.split(b"\0")
    for name in filter(None, names):
        src = ROOT / name.decode()
        if src.is_file():
            dst = into / name.decode()
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
    return into


def add_noop_migration(tree: Path) -> str:
    """One migration more than `tree` carries, so it boots with a higher
    schema_version, as N+1 would."""
    migrations = tree / "schemas" / "migrations"
    last = max(int(f.name[:3]) for f in migrations.glob("[0-9][0-9][0-9]_*.sql"))
    name = f"{last + 1:03d}_mixed_version_gate.sql"
    (migrations / name).write_text(
        "-- The mixed-version gate's N+1: no schema change.\nSELECT 1;\n"
    )
    return name


def build_frontend(tree: Path, *, node_modules: Path | None = None) -> bool:
    """`frontend/dist` for a tree that has none; False without npm."""
    front = tree / "frontend"
    if (front / "dist" / "index.html").exists():
        return True
    if not shutil.which("npm") or not (front / "package.json").exists():
        return False
    if not (front / "node_modules").exists():
        if node_modules is not None and node_modules.exists():
            (front / "node_modules").symlink_to(node_modules)
        else:
            subprocess.run(["npm", "ci", "--no-audit", "--no-fund"], cwd=front, check=True)
    subprocess.run(["npm", "run", "build"], cwd=front, check=True, capture_output=True)
    return True


def base_tree(rev: str, into: Path) -> Path:
    into.mkdir(parents=True)
    archive = subprocess.run(
        ["git", "-C", str(ROOT), "archive", rev], check=True, capture_output=True
    ).stdout
    subprocess.run(["tar", "-x", "-C", str(into)], input=archive, check=True)
    return into


class Server:
    """One Loom process of one build; `restart` keeps its port."""

    def __init__(
        self, name: str, tree: Path, ch_port: int, logs: Path, extra: dict[str, str] | None = None
    ) -> None:
        self.name, self.tree, self.ch_port = name, tree, ch_port
        self.extra = dict(extra or {})  # settings of this process alone
        self.port = _free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.log = logs / f"{name}.log"
        self.proc: subprocess.Popen[bytes] | None = None
        self.workers = "off"

    def env(self) -> dict[str, str]:
        env = {k: v for k, v in os.environ.items() if not k.startswith("LOOM_")}
        env.update(
            PYTHONPATH=str(self.tree),
            LOOM_CH_HOST="127.0.0.1",
            LOOM_CH_PORT=str(self.ch_port),
            LOOM_CH_USER="loom",
            LOOM_CH_PASSWORD=CH_PASSWORD,
            LOOM_CH_SECURE="false",
            LOOM_AUTH_REQUIRED="true",
            LOOM_OAUTH_ENABLED="true",  # a sign-in on every build, so they answer each other's
            LOOM_JWT_SECRET=JWT_SECRET,
            LOOM_EMBEDDING_MODEL="fake-ngram-1024",
            LOOM_LLM_PROVIDER="fake",
            LOOM_BACKGROUND_WORKERS=self.workers,
            # The analysis probe's refused reads, which the gate searches the logs for.
            LOOM_CH_ANALYSIS_PROBE_INTERVAL_S="5",
            LOOM_LATENCY_BUDGET_MULTIPLIER="10",
            # Low enough that the fake embedder judges the two region facts close.
            LOOM_CONFLICT_THRESHOLD="0.5",
            LOOM_OTEL_ENABLED="false",
            LOOM_INSTANCE_LABEL=f"ci:mixed-version-{self.name}",
        )
        if self.workers != "off":
            env["LOOM_DEPLOYMENT"] = "1"  # one shared lease, not one per instance label
        env.update(self.extra)
        return env

    def start(self) -> None:
        out = self.log.open("ab")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "server.main:app"]
            + ["--host", "127.0.0.1", "--port", str(self.port)],
            cwd=self.tree,
            env=self.env(),
            stdout=out,
            stderr=subprocess.STDOUT,
            start_new_session=True,  # its workers child stops with it
        )
        deadline = time.monotonic() + 600  # an empty database replays the journal
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"{self.name} exited at boot:\n{self.tail()}")
            with contextlib.suppress(httpx.HTTPError):
                if httpx.get(f"{self.url}/v1/health", timeout=2).status_code == 200:
                    return
            time.sleep(1)
        raise RuntimeError(f"{self.name} never became healthy:\n{self.tail()}")

    def ready(self) -> tuple[bool, list[str]]:
        """Whether `/v1/health/ready` answers 200 within SETTLE_S, and the
        checks that failed last."""
        deadline = time.monotonic() + SETTLE_S
        failing: list[str] = []
        while True:
            with contextlib.suppress(httpx.HTTPError, ValueError):
                r = httpx.get(f"{self.url}/v1/health/ready", timeout=10)
                if r.status_code == 200:
                    return True, []
                failing = list(r.json().get("failing") or [r.status_code])
            if time.monotonic() > deadline:
                return False, failing
            time.sleep(2)

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            with contextlib.suppress(subprocess.TimeoutExpired):
                self.proc.wait(30)
        if self.proc:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(self.proc.pid, signal.SIGKILL)
            self.proc.wait()
        self.proc = None

    def restart(self) -> None:
        self.stop()
        self.start()

    def tail(self, n: int = 6000) -> str:
        return self.log.read_text(errors="replace")[-n:] if self.log.exists() else ""

    def logged(self, request_id: str) -> str:
        """What this build logged for `request_id`, through the traceback under its
        last line; the end of the log when it logged nothing for it."""
        text = self.log.read_text(errors="replace") if self.log.exists() else ""
        first, last = text.find(request_id), text.rfind(request_id)
        if first < 0:
            return self.tail()
        start = text.rfind("\n", 0, first) + 1
        end = text.find("\n", last)
        after = _LOG_LINE.search(text, end + 1) if end >= 0 else None
        return text[start : after.start() if after else len(text)][-LOGGED_MAX:]

    def call(
        self, token: str, op: str, body: dict[str, Any], headers: dict[str, str] | None = None
    ) -> dict[str, Any]:
        """The op's answer; `headers` are sent beside the token (`X-Loom-Run-Id`). A
        build that answers 5xx or not at all fails the call with what it logged for the
        request: the reply names only the request id."""
        request_id = uuid.uuid4().hex
        sent = {**(headers or {}), "Authorization": f"Bearer {token}", "X-Request-Id": request_id}
        try:
            r = httpx.post(f"{self.url}/v1/{op}", json=body, headers=sent, timeout=CALL_TIMEOUT_S)
        except httpx.TimeoutException as e:
            raise AssertionError(
                f"{self.name} {op}: no answer in {CALL_TIMEOUT_S:.0f} s\n{self.logged(request_id)}"
            ) from e
        if r.status_code >= 500:
            raise AssertionError(
                f"{self.name} {op}: {r.status_code} {r.text[:400]}\n{self.logged(request_id)}"
            )
        if r.status_code != 200:
            raise AssertionError(f"{self.name} {op}: {r.status_code} {r.text[:400]}")
        return dict(r.json())

    def page_assets(self) -> list[str]:
        """The `/assets/...` files this replica's dashboard page names."""
        page = httpx.get(f"{self.url}/", timeout=30).text
        return sorted(set(re.findall(r'(?:src|href)="(/assets/[^"]+)"', page)))

    def leader(self) -> tuple[bool, str]:
        r = httpx.get(f"{self.url}/v1/health", params={"include": "workers"}, timeout=10)
        lease = dict(r.json().get("workers_leader") or {})
        reason = str(lease.get("reason") or "")
        return bool(lease.get("held")) and reason.startswith("holds "), reason


class StoreRows:
    """The gate's ClickHouse as a store's row writer reaches it: the rows are inserted
    as the writer built them."""

    def __init__(self, port: int) -> None:
        self.port = port

    async def insert(self, table: str, rows: list[dict[str, Any]]) -> None:
        lines = "\n".join(json.dumps(row, default=str) for row in rows)
        sql(self.port, f"INSERT INTO {table} FORMAT JSONEachRow\n{lines}")


def mint(org: str, ns: str, role: str = "admin") -> str:
    os.environ.setdefault("LOOM_JWT_SECRET", JWT_SECRET)
    import jwt

    from server.auth.jwt import mint_token

    raw = mint_token(
        subject="sa:mixed-version",
        org=org,
        namespaces=[ns],
        roles=[role],
        ttl_seconds=3600,
        secret=JWT_SECRET,
    )
    # Signed as kid `default` (the root secret), which every build verifies.
    claims = jwt.decode(raw, JWT_SECRET, algorithms=["HS256"], options={"verify_aud": False})
    return jwt.encode(claims, JWT_SECRET, algorithm="HS256", headers={"kid": "default"})


def _no_such_op(refusal: AssertionError, op: str) -> bool:
    """Whether a build refused `op` with 404, as a build with no such op does. Read from
    the status `Server.call` writes first, not from the body or the log lines after it."""
    return f"{op}: 404 " in str(refusal).partition("\n")[0].partition("{")[0]


class Scenario:
    """The checks, each run in both directions between the two builds."""

    def __init__(self, old: Server, new: Server, nxt: Server, ch_port: int) -> None:
        self.builds = {"N-1": old, "N": new}
        self.new = new
        self.next = nxt
        self.ch_port = ch_port
        self.org = f"mixed-{uuid.uuid4().hex[:8]}"
        self.ident = {"org": self.org, "namespace": "mixed", "agent": "gate"}
        self.token = mint(self.org, "mixed")
        self.failures: list[str] = []

    def check(self, cond: bool, what: str) -> None:
        print(("  ok    " if cond else "  FAIL  ") + what)
        if not cond:
            self.failures.append(what)

    def call(
        self, build: str, op: str, body: dict[str, Any], token: str | None = None
    ) -> dict[str, Any]:
        return self.builds[build].call(token or self.token, op, body)

    def get(self, build: str, key: str) -> dict[str, Any]:
        out = self.call(build, "memory.get", {**self.ident, "memory_key": key})
        return dict(out.get("memory") or out)

    def run_all(self) -> list[str]:
        self.all_ready()
        ids = self.memories_read_across()
        self.absence_precondition_across()
        self.past_time_get_across()
        self.past_time_list_across()
        self.past_time_search_across()
        self.past_time_skills_across()
        self.past_time_documents_across()
        self.passage_receipts_across()
        self.reported_versions_across()
        self.base_restore_read_at_a_time()
        self.memory_changes_across()
        self.memory_amend_across()
        self.held_capture_across()
        self.capture_offer_across()
        self.schema_checks_wait_for_the_fleet()
        self.check_evidence_across()
        self.review_without_revision_across()
        self.shipments_wait_for_the_fleet()
        for a, b in (("N", "N-1"), ("N-1", "N")):
            self.run_completes_across(a, b)
            self.verdict_survives(a, b)
        self.unknown_column_survives(ids)
        self.live_selection_across()
        self.glossary_across()
        self.search_by_date_across()
        self.search_cursor_across()
        self.guarded_writes_across()
        self.stored_length_across()
        self.decision_schema_across()
        self.withheld_copy_across()
        self.assignment_preview_unknown_to_base()
        self.links_by_fact_maintained()
        self.newer_ledger_warns()
        self.analysis_across()
        self.sign_in_across()
        self.dashboard_loads_across()
        self.shared_history_across()
        self.one_leader()
        return self.failures

    def all_ready(self) -> None:
        for label, srv in {**self.builds, "N+1": self.next}.items():
            ok, failing = srv.ready()
            self.check(
                ok,
                f"{label} answers ready after the cross-boot"
                + (f" ({failing})" if failing else ""),
            )

    def memories_read_across(self) -> dict[str, str]:
        ids = {}
        for label in self.builds:
            body = {**self.ident, "memory_key": f"facts/{label}", "value": f"by {label}"}
            ids[label] = str(self.call(label, "memory.set", body)["memory_id"])
        for label, other in (("N", "N-1"), ("N-1", "N")):
            got = self.get(label, f"facts/{other}")
            self.check(got.get("value") == f"by {other}", f"{label} reads what {other} wrote")
        return ids

    def shared_history_across(self) -> None:
        """A promote by each build, and a demote by N-1, are in the history of shared
        copies: the view copies a row whichever build inserted it. After each write N
        states where the history of the namespace's shared copies starts and lists no
        gap of them with a count: a copy whose row the history did not receive is
        counted as written before it, and a key whose demote it did not receive as
        still arriving."""
        scope = {"org": self.org, "namespace": self.ident["namespace"]}
        # Each build promotes a fact on its own subject: a promote refuses a text the conflict
        # threshold judges close to a shared copy under another key, as `by N` is to `by N-1`.
        facts = {
            "N-1": "The harbour pilot boards at the outer buoy.",
            "N": "Invoices are archived after seven years.",
        }

        def held(what: str) -> None:
            block = self.call("N", "namespace.history_coverage", scope).get("coverage") or {}
            dated = [
                k
                for k in block.get("kinds") or []
                if k.get("kind") == "shared" and k.get("retained_from")
            ]
            counted = [
                g for g in block.get("gaps") or [] if g.get("kind") == "shared" and g.get("count")
            ]
            self.check(bool(dated) and not counted, f"the history of shared copies holds {what}")

        for label in self.builds:
            fact = {**self.ident, "memory_key": f"shared/{label}"}
            self.call(label, "memory.set", {**fact, "value": facts[label]})
            self.call(label, "memory.promote", fact)
            held(f"the copy {label} promoted")
        demoted = self.call("N-1", "memory.demote", {**scope, "memory_key": "shared/N-1"})
        self.check(demoted.get("demoted") is True, "N-1 demotes the copy it promoted")
        held("the demote by N-1")

    def past_time_get_across(self) -> None:
        """A read at another time on each build. N answers from the key's history with a
        verdict and a `coverage` block. A base build that has no `known_as_of` serves
        today's row, names the field in `ignored_args` and returns no `coverage`, which
        is how a caller tells that the time asked was not answered."""
        asked = datetime.now(UTC) - timedelta(seconds=1)
        body = {**self.ident, "memory_key": "facts/N", "known_as_of": asked.isoformat()}
        new = self.call("N", "memory.get", body)
        self.check(
            isinstance(new.get("coverage"), dict) and bool(new.get("verdict")),
            "N answers a read at another time with a verdict and a coverage block",
        )
        old = self.call("N-1", "memory.get", body)
        if "coverage" in old:
            self.check(bool(old.get("verdict")), "N-1 answers a read at another time as N does")
            return
        self.check(
            "known_as_of" in (old.get("ignored_args") or []),
            "N-1 names the time field it did not apply in ignored_args",
        )
        self.check(
            old.get("value") == "by N" and "verdict" not in old,
            "N-1 serves today's row for a read at another time, with no coverage",
        )

    def past_time_skills_across(self) -> None:
        """A skill and a guide read at another time on each build. N answers with a
        `coverage` block, for a skill and a guide that do not exist too. A base build
        that reads neither at a time refuses `known_as_of` or names it in `ignored_args`,
        and returns no `coverage`, which is how a caller tells that the time asked was
        not answered. A base build with no such op answers 404, which a caller reads as
        no answer."""
        asked = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
        scope = {"org": self.org, "namespace": self.ident["namespace"]}
        reads = (("skill.get", {"name": "mixed-version-notes"}), ("namespace.guide_get", {}))
        for op, named in reads:
            body = {**scope, **named, "known_as_of": asked}
            new = self.call("N", op, body)
            self.check(
                isinstance(new.get("coverage"), dict),
                f"N answers {op} with known_as_of with a coverage block",
            )
            try:
                old = self.call("N-1", op, body)
            except AssertionError as refusal:
                absent = _no_such_op(refusal, op)
                self.check(
                    absent or "PAST_TIME_UNSUPPORTED" in str(refusal),
                    f"N-1 answers a {op} it does not have as 404"
                    if absent
                    else f"N-1 refuses {op} with known_as_of only as a time field it cannot read",
                )
                continue
            if isinstance(old.get("coverage"), dict):
                continue
            self.check(
                "known_as_of" in (old.get("ignored_args") or []),
                f"N-1 answers {op} with known_as_of with no coverage and names the field",
            )

    def past_time_documents_across(self) -> None:
        """A document read and a document search at another time on each build. N answers
        with its block: `history_coverage` on `knowledge.get`, whose `coverage` says how
        much of the text came back, and `coverage` on `knowledge.search`. A base build
        that reads only today's documents refuses `known_as_of` or names it in
        `ignored_args`, and returns no block, which is how a caller tells that the time
        asked was not answered."""
        asked = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
        scope = {"org": self.org, "namespace": self.ident["namespace"]}
        reads = (
            ("knowledge.get", {"source_uri": "doc://mixed-version-notes"}, "history_coverage"),
            ("knowledge.search", {"query": "by N"}, "coverage"),
        )
        for op, named, block in reads:
            body = {**scope, **named, "known_as_of": asked}
            new = self.call("N", op, body)
            self.check(
                isinstance(new.get(block), dict),
                f"N answers {op} with known_as_of with a {block} block",
            )
            try:
                old = self.call("N-1", op, body)
            except AssertionError as refusal:
                self.check(
                    "PAST_TIME_UNSUPPORTED" in str(refusal),
                    f"N-1 refuses {op} with known_as_of only as a time field it cannot read",
                )
                continue
            if isinstance(old.get(block), dict):
                continue
            self.check(
                "known_as_of" in (old.get("ignored_args") or []),
                f"N-1 answers {op} with known_as_of with no {block} and names the field",
            )

    def passage_receipts_across(self) -> None:
        """One document and one memory that match a question; the same `context.pack`
        with documents and the same `memory.ask`, served by each build under its own
        run. N receipts the passage each answer shows, so `run.reliance` lists the
        document under N's runs, and the base build reads that row as N does. A base
        build without passage receipts writes its answer's memory row alone: once that
        row is listed, its run names no document. A base build that writes them lists
        the document as N does. A base build without the receipt table cannot erase a
        receipt, so N writes none while it serves (`server/memory/app/read_receipts.py`):
        both builds serve the two reads, and what a run lists is skipped."""
        scope = {"org": self.org, "namespace": self.ident["namespace"]}
        text = f"the gate keeps {uuid.uuid4().hex[:8]} spare gaskets in the east locker"
        uri, key = "doc://mixed-version-gaskets", "facts/gaskets"
        self.call("N", "knowledge.add", {**scope, "content": text, "source_uri": uri})
        self.call("N", "memory.set", {**self.ident, "memory_key": key, "value": text})
        migrations = self.builds["N-1"].tree / "schemas" / "migrations"
        recorded = any(migrations.glob("*_read_receipts.sql"))
        receipts = self.builds["N-1"].tree / "server" / "memory" / "app" / "read_receipts.py"
        base_writes = recorded and "def ask_items(" in receipts.read_text()
        if not recorded:
            print("  skip  run.reliance: N writes no receipt while N-1 has no receipt table")
        cited = f"knowledge:{scope['namespace']}/{uri}"
        packed = {"include_knowledge": True, "only_sections": ["memories", "knowledge"]}
        reads = (
            ("a pack", "context.pack", packed, lambda out: cited in str(out.get("rendered"))),
            ("an ask", "memory.ask", {}, lambda out: int(out.get("knowledge_hits") or 0) > 0),
        )

        def listed(build: str, run_id: str, kind: str, item: str, *, wait: bool = True) -> bool:
            """Whether `run.reliance` on `build` lists the item under the run, within
            LINK_WAIT_S when `wait`: a receipt is written after its answer."""
            deadline = time.monotonic() + (LINK_WAIT_S if wait else 0)
            while True:
                items = self.call(build, "run.reliance", {**scope, "run_id": run_id}).get("items")
                held = any((i.get("kind"), i.get("key")) == (kind, item) for i in items or [])
                if held or time.monotonic() > deadline:
                    return held
                time.sleep(0.5)

        for what, op, named, shows in reads:
            runs = {}
            for label, build in self.builds.items():
                goal = {**self.ident, "goal": f"{op} on {label}"}
                run = runs[label] = str(self.call(label, "run.begin", goal)["run_id"])
                body, under = {**self.ident, "query": text, **named}, {"X-Loom-Run-Id": run}
                deadline = time.monotonic() + LINK_WAIT_S  # the document's chunks land late
                while not (shown := shows(build.call(self.token, op, body, under))):
                    if time.monotonic() > deadline:
                        break
                    time.sleep(0.5)
                self.check(shown, f"{label} shows the document's passage in {op}")
            if not recorded:
                continue
            self.check(
                listed("N", runs["N"], "document", uri),
                f"{what} N served lists its document under the run",
            )
            if op == "context.pack":
                self.check(
                    listed("N-1", runs["N"], "document", uri),
                    "N-1 reads the passage receipt N wrote",
                )
            # The memory row of the base build's answer is in the insert a passage row
            # would share: once it is listed, a passage row would be too.
            self.check(
                listed("N", runs["N-1"], "memory", key),
                f"{what} N-1 served lists its memory under the run",
            )
            if base_writes:
                print(f"  skip  {what} N-1 served leaves no passage receipt: N-1 writes them")
                self.check(
                    listed("N", runs["N-1"], "document", uri),
                    f"{what} N-1 served lists its document under the run",
                )
            else:
                self.check(
                    not listed("N", runs["N-1"], "document", uri, wait=False),
                    f"{what} N-1 served leaves no passage receipt",
                )

    def reported_versions_across(self) -> None:
        """A report that names the version it relied on (`used_versions` on
        `run.complete`). A base build that does not know the field stores the keys,
        ignores the versions and names the field in `ignored_args`, from the op and from
        the Python run scope. A run N closes with the version it was served reads
        `reported_and_served`; a grade by such a base build writes the row again without
        the column, and N then reads the report as `reported` with no version. A base
        build that knows the field keeps the versions in each. What the run reads is
        skipped where N-1 has no receipt table: N writes no receipt while it serves."""
        scope = {"org": self.org, "namespace": self.ident["namespace"]}
        key = "facts/reported-version"
        text = f"the gate reports relying on {uuid.uuid4().hex[:8]}"
        self.call("N", "memory.set", {**self.ident, "memory_key": key, "value": text})
        tree = self.builds["N-1"].tree
        models = tree / "server" / "tasks" / "api" / "models_run.py"
        knows = models.is_file() and "used_versions" in models.read_text()
        recorded = any((tree / "schemas" / "migrations").glob("*_read_receipts.sql"))

        def row(run_id: str) -> dict[str, Any]:
            out = self.call("N", "run.get", {**self.ident, "run_id": run_id})
            return dict(out.get("run") or out)

        def kept(run_id: str, versions: list[str]) -> bool:
            """Whether N reads the run as closed with the key and `versions`."""
            run = row(run_id)
            return (
                run.get("status") == "completed"
                and run.get("memories_used") == [key]
                and list(run.get("used_versions") or []) == versions
            )

        version = str(self.get("N", key).get("version"))
        stored = [version] if knows else []
        run_id = str(
            self.call("N-1", "run.begin", {**self.ident, "goal": "closed on N-1"})["run_id"]
        )
        report = {"run_id": run_id, "memories_used": [key], "used_versions": [version]}
        closed = self.call("N-1", "run.complete", {**self.ident, "status": "completed", **report})
        named = "used_versions" in (closed.get("ignored_args") or [])
        self.check(
            kept(run_id, stored) and named != knows,
            "N-1 serves a complete that carries versions and "
            + ("stores them" if knows else "names them ignored"),
        )
        scoped = asyncio.run(self.closed_by_run_scope(key, int(version)))
        self.check(kept(scoped, stored), "the Python run scope closes a run on N-1 with a version")
        if not recorded:
            print("  skip  a reported version read on N: N-1 has no receipt table")
            return
        run_id = str(self.call("N", "run.begin", {**self.ident, "goal": "closed on N"})["run_id"])
        under = {"X-Loom-Run-Id": run_id}
        read = self.builds["N"].call(
            self.token, "memory.get", {**self.ident, "memory_key": key}, under
        )
        version = str(dict(read.get("memory") or read).get("version"))
        report = {"run_id": run_id, "memories_used": [key], "used_versions": [version]}
        self.call("N", "run.complete", {**self.ident, "status": "completed", **report})

        def reads(state: str, reported_version: str) -> bool:
            """Whether `run.reliance` on N reads the key so, within LINK_WAIT_S: a
            receipt is written after its answer."""
            deadline = time.monotonic() + LINK_WAIT_S
            while True:
                items = self.call("N", "run.reliance", {**scope, "run_id": run_id}).get("items")
                item = next((i for i in items or [] if i.get("key") == key), {})
                held = (item.get("state"), item.get("reported_version")) == (
                    state,
                    reported_version,
                )
                if held or time.monotonic() > deadline:
                    return held
                time.sleep(0.5)

        self.check(
            reads("reported_and_served", version),
            "a run completed on N with the version it was served reads reported_and_served",
        )
        self.call("N-1", "run.grade", {**self.ident, "run_id": run_id, "grade": "pass"})
        graded = row(run_id).get("grade") == "pass" and kept(run_id, stored)
        if knows:
            self.check(
                graded and reads("reported_and_served", version),
                "a grade by N-1 keeps the version the run reported",
            )
        else:
            self.check(
                graded and reads("reported", ""),
                "a grade by N-1 leaves the run reading reported, with no version",
            )

    async def closed_by_run_scope(self, key: str, version: int) -> str:
        """The run the Python SDK's run scope opened and closed on N-1, naming `key` at
        `version` as a hit it relied on."""
        sys.path.insert(0, str(ROOT / "sdk" / "python"))
        from loom import Agent

        base = self.builds["N-1"].url
        async with Agent(**self.ident, base_url=base, api_key=self.token) as agent:
            async with agent.run.scope(goal="closed by the run scope on N-1") as run:
                run.used({"memory_key": key, "version": version})
            return str(run.run_id)

    def base_restore_read_at_a_time(self) -> None:
        """A document N deleted and N-1 restored, read on N at a time between the two. A
        restore removes the delete's retirement rows, so only the restore's record says
        the document was deleted then. A base build whose record keeps no delete time
        leaves N unable to tell: N serves the document marked `restored_since` and lists
        the gap `not_recorded`. A base build whose record keeps it is read as N's own
        restore is: the document was deleted then. A base build with no such op restores
        nothing."""
        named = {
            "org": self.org,
            "namespace": self.ident["namespace"],
            "source_uri": "gate://restored-by-base",
        }
        text = "The lock keeper logs each vessel that passes the upper gate."
        what = "N reads a document N-1 restored, at a time before the restore"
        try:
            self.call("N", "knowledge.add", {**named, "content": text})
            self.call("N", "knowledge.delete", named)
            time.sleep(1.1)  # the delete is recorded to the second: ask in a later one
            asked = datetime.now(UTC).isoformat()
            time.sleep(1.1)
            restored = self.call("N-1", "knowledge.restore", named)
        except AssertionError as e:
            if not _no_such_op(e, "knowledge.restore"):
                print(f"  {e}")
                self.check(False, "N deletes a document and N-1 restores it")
            return
        if not restored.get("restored"):
            self.check(False, f"N-1 restores a document N deleted: {restored.get('reason')}")
            return
        # The base build writes its record after it answers.
        deadline = time.monotonic() + LINK_WAIT_S
        while True:
            try:
                out = self.call("N", "knowledge.get", {**named, "known_as_of": asked})
            except AssertionError as e:
                print(f"  {e}")
                self.check(False, f"{what}: N answers knowledge.get")
                return
            gaps = (out.get("history_coverage") or {}).get("gaps") or []
            unrecorded = out.get("restored_since") is True and any(
                gap.get("kind") == "documents" and gap.get("reason") == "not_recorded"
                for gap in gaps
            )
            if out.get("found") is False or unrecorded or time.monotonic() > deadline:
                break
            time.sleep(0.5)
        self.check(
            out.get("found") is False or unrecorded,
            f"{what}, as deleted then or as restored since with the gap not_recorded",
        )

    def past_time_list_across(self) -> None:
        """A list at another time on each build. N answers from the version history with
        a `coverage` block. A base build that lists only today's rows refuses
        `known_as_of` or names it in `ignored_args`, and answers `as_of` with no
        `coverage`, which is how a caller tells that the time asked was not answered."""
        asked = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
        for field in ("known_as_of", "as_of"):
            body = {**self.ident, field: asked}
            new = self.call("N", "memory.list", body)
            self.check(
                isinstance(new.get("coverage"), dict),
                f"N answers a list with {field} with a coverage block",
            )
            try:
                old = self.call("N-1", "memory.list", body)
            except AssertionError as refusal:
                self.check(
                    field == "known_as_of" and "PAST_TIME_UNSUPPORTED" in str(refusal),
                    f"N-1 refuses a list with {field} only as a time field it cannot read",
                )
                continue
            if "coverage" in old:
                continue
            self.check(
                field == "as_of" or field in (old.get("ignored_args") or []),
                f"N-1 answers a list with {field} with no coverage, or names the field",
            )

    def past_time_search_across(self) -> None:
        """A search and an ask at another time on each build. N answers from the version
        history with a `coverage` block. A base build that searches only today's rows
        answers a time field it has no argument for (`known_as_of` on the three ops,
        `as_of` on `search.query`) in one of two ways: it refuses the field, or it
        serves today's rows and names the field in `ignored_args`. It answers `as_of`
        on `memory.search` and `memory.ask` with a date filter on today's rows. None of
        the three carries `coverage`, which is how a caller tells that the time asked
        was not answered."""
        asked = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
        scope = {"org": self.org, "namespace": self.ident["namespace"]}
        for op in ("memory.search", "memory.ask", "search.query"):
            for field in ("known_as_of", "as_of"):
                body = {**scope, "query": "by N", field: asked}
                if op == "memory.ask":
                    body["allow_synthesis"] = False
                new = self.call("N", op, body)
                self.check(
                    isinstance(new.get("coverage"), dict),
                    f"N answers {op} with {field} with a coverage block",
                )
                try:
                    old = self.call("N-1", op, body)
                except AssertionError as refusal:
                    self.check(
                        "PAST_TIME_UNSUPPORTED" in str(refusal),
                        f"N-1 refuses {op} with {field} only as a time field it cannot read",
                    )
                    continue
                if "coverage" in old:
                    continue
                date_filter = field == "as_of" and op != "search.query"
                self.check(
                    date_filter or field in (old.get("ignored_args") or []),
                    f"N-1 answers {op} with {field} with no coverage only for a date "
                    "filter, or names the field",
                )

    def memory_changes_across(self) -> None:
        """The change list and a period of one key's history on each build. N lists the
        keys both builds wrote, with a `coverage` block and no text. A base build with
        no `memory.changes` answers 404, which a caller reads as no answer; one that
        does not read `since` and `until` on `memory.history` names them in
        `ignored_args`, which is how a caller tells the period was not applied."""
        since = (datetime.now(UTC) - timedelta(hours=1)).isoformat()
        scope = {"org": self.org, "namespace": self.ident["namespace"]}
        new = self.call("N", "memory.changes", {**scope, "since": since})
        listed = {c.get("memory_key") for c in new.get("changes") or []}
        self.check(
            isinstance(new.get("coverage"), dict) and {"facts/N", "facts/N-1"} <= listed,
            "N lists the keys both builds wrote as changes, with a coverage block",
        )
        self.check(
            all("value" not in c for c in new.get("changes") or []),
            "N's change list carries no text",
        )
        try:
            old = self.call("N-1", "memory.changes", {**scope, "since": since})
        except AssertionError as refusal:
            self.check(
                _no_such_op(refusal, "memory.changes"),
                "N-1 answers a change list it does not have as 404",
            )
        else:
            self.check(isinstance(old.get("coverage"), dict), "N-1 answers a change list as N does")
        period = {**self.ident, "memory_key": "facts/N-1", "since": since}
        period["until"] = datetime.now(UTC).isoformat()
        rows = self.call("N", "memory.history", period).get("rows") or []
        self.check(
            bool(rows) and all(isinstance(r.get("held_for"), dict) for r in rows),
            "N lists a period of the history of a key N-1 wrote, each revision with its period",
        )
        old = self.call("N-1", "memory.history", period)
        ignored = set(old.get("ignored_args") or [])
        self.check(
            bool(old.get("rows")) and ({"since", "until"} <= ignored or not ignored),
            "N-1 lists the key's history, and names since and until when it does not read them",
        )

    def memory_amend_across(self) -> None:
        """A correction of a past period on each build. N writes the correction and the
        head's copy above it. A base build with no `memory.amend` answers 404, which a
        caller reads as nothing written, and serves the head N amended with its text
        unchanged: both rows are ordinary versions to it."""
        now = datetime.now(UTC)
        key = {**self.ident, "memory_key": "facts/amended"}
        held = "the owner is A"
        start = (now - timedelta(days=30)).isoformat()
        self.call("N", "memory.set", {**key, "value": held, "valid_at": start})
        span = {
            "valid_from": (now - timedelta(days=20)).isoformat(),
            "valid_to": (now - timedelta(days=10)).isoformat(),
        }
        body = {**key, "value": "the owner was B", **span}
        new = self.call("N", "memory.amend", body)
        self.check(
            bool(new.get("amended")) and new.get("head_version") == new["correction_version"] + 2,
            "N amends a past period with a correction and the head's copy two stamps above",
        )
        self.check(
            self.get("N-1", "facts/amended").get("value") == held,
            "N-1 serves the head N amended, with its text unchanged",
        )
        try:
            old = self.call("N-1", "memory.amend", body)
        except AssertionError as refusal:
            self.check(
                _no_such_op(refusal, "memory.amend"),
                "N-1 answers an amend it does not have as 404",
            )
        else:
            self.check(bool(old.get("amended")), "N-1 amends a past period as N does")
        self.check(
            self.get("N", "facts/amended").get("value") == held,
            "N serves the amended key's current text after N-1 was asked to amend it",
        )

    def capture_offer_across(self) -> None:
        """A session capture sent with `expire_offered_before` alone, as after review is
        turned off, to a base build that does not know the field: N-1 names it in
        `ignored_args`, expires nothing and serves the capture's facts, which N lists for
        the session. Skipped where N-1 knows the field."""
        models = self.builds["N-1"].tree / "server" / "memory" / "api" / "models_bulk.py"
        if models.is_file() and "expire_offered_before:" in models.read_text():
            print("  skip  an offer time on N-1: N-1 knows expire_offered_before")
            return
        session = f"offered-{uuid.uuid4().hex[:8]}"
        body = {
            **self.ident,
            "session_id": session,
            "expire_offered_before": datetime.now(UTC).isoformat(),
            "defer": False,
            "messages": [{"role": "user", "content": "The gate releases on Fridays."}],
        }
        old = self.call("N-1", "memory.set_from_messages", body)
        written = {str(w.get("memory_key")) for w in old.get("written") or []}
        self.check(
            "expire_offered_before" in (old.get("ignored_args") or []),
            "N-1 names expire_offered_before in ignored_args",
        )
        listed = self.call("N", "memory.list", {**self.ident, "session_id": session, "limit": 50})
        served = {str(e.get("memory_key")) for e in listed.get("entries") or []}
        self.check(
            bool(written) and written <= served,
            "N serves the facts of a capture N-1 was sent an offer time with",
        )

    def held_capture_across(self) -> None:
        """A session capture sent with `proposed` to a base build that does not know the
        field: N-1 names it in `ignored_args`, holds nothing and serves the capture's
        facts, which N lists for the session. Skipped where N-1 knows the field: it then
        holds the capture as N does."""
        models = self.builds["N-1"].tree / "server" / "memory" / "api" / "models_bulk.py"
        if models.is_file() and "proposed: bool" in models.read_text():
            print("  skip  a held capture on N-1: N-1 knows proposed")
            return
        session = f"held-{uuid.uuid4().hex[:8]}"
        said = "The gate deploys on Tuesdays and Thursdays."
        body = {
            **self.ident,
            "session_id": session,
            "proposed": True,
            "defer": False,
            "messages": [{"role": "user", "content": said}],
        }
        old = self.call("N-1", "memory.set_from_messages", body)
        written = {str(w.get("memory_key")) for w in old.get("written") or []}
        self.check(
            "proposed" in (old.get("ignored_args") or []) and not old.get("proposed"),
            "N-1 names proposed in ignored_args and holds nothing",
        )
        listed = self.call("N", "memory.list", {**self.ident, "session_id": session, "limit": 50})
        served = {str(e.get("memory_key")) for e in listed.get("entries") or []}
        self.check(
            bool(written) and written <= served,
            "N serves the facts of a capture N-1 did not hold",
        )

    def refusal(
        self, build: str, op: str, body: dict[str, Any], token: str | None = None
    ) -> tuple[int, Any]:
        """The status `build` answers `op` with, and the `retry_after_s` of its refusal."""
        r = httpx.post(
            f"{self.builds[build].url}/v1/{op}",
            json=body,
            headers={"Authorization": f"Bearer {token or self.token}"},
            timeout=CALL_TIMEOUT_S,
        )
        with contextlib.suppress(ValueError, AttributeError, KeyError):
            return r.status_code, r.json()["detail"].get("retry_after_s")
        return r.status_code, None

    def schema_checks_wait_for_the_fleet(self) -> None:
        """What N refuses while a replica of N-1 serves. N-1's erasure has no step for
        a schema check, and its worker drafts from a source registered for schema
        checks only, so N answers a set, a run and such an add 503 with a 30-second
        retry, before it writes a row or contacts the source. N-1 answers the op it
        does not have as 404. A base build that carries the migration N waits for is no
        such replica, and serves the list as N does. N serves the list and one check
        beside either base: a read has no fleet gate."""
        scope = {"org": self.org, "namespace": self.ident["namespace"]}
        migrations = self.builds["N-1"].tree / "schemas" / "migrations"
        target = {**scope, "target_kind": "memory", "target_key": "facts/N"}
        detach = {**target, "objects": []}
        self.check(
            self.refusal("N", "knowledge.schema_checks.list", scope)[0] == 200,
            "N lists schema checks while N-1 serves",
        )
        self.check(
            self.refusal("N", "knowledge.schema_checks.get", target)[0] == 200,
            "N reads a schema check while N-1 serves",
        )
        if any(migrations.glob("*_knowledge_schema_checks.sql")):
            print("  skip  knowledge.schema_checks.set: N-1 has the schema-check table")
            self.check(
                self.refusal("N-1", "knowledge.schema_checks.list", scope)[0] == 200,
                "N-1 lists schema checks beside N",
            )
        else:
            self.check(
                self.refusal("N", "knowledge.schema_checks.set", detach) == (503, 30),
                "N refuses a schema check with a 503 and a 30-second retry while N-1 serves",
            )
            self.check(
                self.refusal("N", "knowledge.schema_checks.run", target) == (503, 30),
                "N refuses to run a schema check with a 503 and a 30-second retry while N-1 serves",
            )
            self.check(
                self.refusal("N-1", "knowledge.schema_checks.set", detach)[0] == 404,
                "N-1 answers a schema check it does not have as 404",
            )
        if any(migrations.glob("*_query_history_sources_query_log.sql")):
            print("  skip  knowledge.query_history.add: N-1 knows a source for checks only")
            return
        source = {"name": "gate", "host": "source.invalid", "user": "reader", "password": "-"}
        add = {**scope, **source, "databases": ["sales"], "query_log": False}
        self.check(
            self.refusal("N", "knowledge.query_history.add", add) == (503, 30),
            "N refuses a source for schema checks only with a 503 and a 30-second retry "
            "while N-1 serves",
        )

    def check_evidence_across(self) -> None:
        """A report that cites a schema check's result as evidence, filed through N
        about a shared memory. The result row is written here: the gate's servers reach
        no source. A base build that does not know the reference kind serves the report
        without the reference and refuses more evidence on it, since it validates the
        stored list with the new one; N serves the reference and takes more evidence. A
        base build that knows the kind serves the reference as N does. Skipped where
        N-1 has no report table: N files no report while such a replica serves."""
        migrations = self.builds["N-1"].tree / "schemas" / "migrations"
        if not any(migrations.glob("*_knowledge_reports.sql")):
            print("  skip  knowledge.reports.submit: N-1 has no report table")
            return
        scope = {"org": self.org, "namespace": self.ident["namespace"]}
        key, result_id = "recipes/checked", str(uuid.uuid4())
        self.call("N", "memory.set", {**self.ident, "memory_key": key, "value": "orders by day"})
        target = {"org": self.org, "ns": scope["namespace"], "agent": self.ident["agent"]}
        sql(
            self.ch_port,
            "INSERT INTO loom.knowledge_schema_checks (org, namespace, agent, target_kind,"
            " target_key, at, event, event_id, definition_id, outcome, actor, source_class)"
            " SELECT {org:String}, {ns:String}, {agent:String}, 'memory', {key:String},"
            " now64(3), 'result', {id:UUID}, generateUUIDv4(), 'drift', 'process:gate',"
            " 'derived'",
            {**target, "key": key, "id": result_id},
        )
        cited = f"schema_check:{result_id}"
        about = {"kind": "outdated", "target_kind": "memory", "target_key": key}
        words = {"problem": "The recipe names a column its table lost.", "evidence": [cited]}
        filed = self.call("N", "knowledge.reports.submit", {**self.ident, **about, **words})
        report = {**scope, "report_id": filed["report_id"]}

        def served(build: str) -> list[str] | None:
            got = self.call(build, "knowledge.reports.get", report)
            return list(got["report"]["evidence"]) if got.get("found") else None

        self.check(served("N") == [cited], "N serves a report's reference to a check result")
        rules = self.builds["N-1"].tree / "server" / "knowledge" / "domain" / "reports.py"
        if '"schema_check"' in rules.read_text():
            print("  skip  knowledge.reports.evidence: N-1 knows a check result as evidence")
            self.check(served("N-1") == [cited], "N-1 serves the reference beside N")
            return
        self.check(
            served("N-1") == [], "N-1 serves the report without the reference it does not know"
        )
        begun = self.call("N", "run.begin", {**self.ident, "goal": "count orders by day"})
        more = {**report, "evidence": [f"run:{begun['run_id']}"]}
        self.check(
            self.refusal("N-1", "knowledge.reports.evidence", more)[0] == 422,
            "N-1 refuses more evidence on a report that cites a check result",
        )
        self.check(
            self.refusal("N", "knowledge.reports.evidence", more)[0] == 200,
            "N takes more evidence on a report that cites a check result",
        )
        self.check(served("N") == [cited, *more["evidence"]], "N serves the reference and the run")

    def review_without_revision_across(self) -> None:
        """A document under stewardship whose `review` row holds no `target_revision`,
        as a build that does not know the column writes it. The row is inserted here: a
        review is recorded by a person, and the gate's token is a service account's.
        The text is then stored again with other spacing, which keeps the content hash
        and numbers a later revision. N reads the review as one that stored no
        revision: `last_review.target_revision` is null and `rewritten_since_review` is
        false, where a revision read as 0 would set the flag. A base build that does
        not know the column serves the item with neither field; one that knows it
        answers as N does. Skipped where N-1 has no stewardship ops."""
        scope = {"org": self.org, "namespace": "mixed-stewardship"}
        token = mint(self.org, scope["namespace"])
        uri = "handbook/tide-tables.md"
        target = {**scope, "target_kind": "document", "target_key": uri}
        text = "The tide tables are printed each spring.\nThey list every harbour."
        respaced = text.replace("\n", "\n\n").replace(" are ", "  are ")
        stored = {"org": self.org, "ns": scope["namespace"], "uri": uri}
        live = (
            " FROM loom.documents FINAL WHERE org = {org:String} AND namespace = {ns:String}"
            " AND source_uri = {uri:String} AND superseded_at IS NULL"
        )

        def served(build: str) -> tuple[dict[str, Any], dict[str, Any]]:
            """The build's item of the document and the item's last review."""
            item = dict(self.call(build, "stewardship.get", target, token).get("item") or {})
            return item, dict(item.get("last_review") or {})

        try:
            self.call("N-1", "knowledge.add", {**scope, "source_uri": uri, "content": text}, token)
            try:
                self.call("N-1", "stewardship.assign", {**target, "review_every_days": 90}, token)
            except AssertionError as refusal:
                if not _no_such_op(refusal, "stewardship.assign"):
                    raise
                print("  skip  stewardship.get: N-1 has no stewardship ops")
                return
            # The columns a build without `target_revision` names, on the live head.
            sql(
                self.ch_port,
                "INSERT INTO loom.stewardship_events (org, namespace, target_kind, target_key,"
                " agent, at, event, result, sha256, target_version, actor)"
                " SELECT org, namespace, 'document', source_uri, '-', now64(3), 'review',"
                " 'confirmed', content_sha256, version, 'human:gate@example.com'" + live,
                stored,
            )
            reviewed = int(sql(self.ch_port, "SELECT revision" + live, stored))
            self.call(
                "N-1", "knowledge.upsert", {**scope, "source_uri": uri, "content": respaced}, token
            )
            rewritten = int(sql(self.ch_port, "SELECT revision" + live, stored))
            item, review = served("N")
            self.check(
                rewritten > reviewed
                and item.get("state") == "current"
                and review.get("result") == "confirmed",
                "the text stored again holds a later revision under the reviewed hash",
            )
            self.check(
                review.get("target_revision") is None
                and item.get("rewritten_since_review") is False,
                "N reads a review stored without a revision as no revision and no flag",
            )
            old, old_review = served("N-1")
            migrations = self.builds["N-1"].tree / "schemas" / "migrations"
            if any(migrations.glob("*_stewardship_target_revision.sql")):
                print("  skip  stewardship.get: N-1 knows the revision a review read")
                self.check(
                    old.get("state") == "current"
                    and old_review.get("target_revision") is None
                    and old.get("rewritten_since_review") is False,
                    "N-1 answers a review stored without a revision as N does",
                )
                return
            self.check(
                old.get("state") == "current"
                and "rewritten_since_review" not in old
                and "target_revision" not in old_review,
                "N-1 serves the item without the flag and the review without a revision",
            )
        except AssertionError as e:
            print(f"  {e}")
            self.check(False, "each build answers a review stored without a revision")

    def shipments_wait_for_the_fleet(self) -> None:
        """What N refuses of a shipped index while a replica of N-1 serves. N-1 has no
        worker that applies one, and its ingest pass and tier workers index the entry
        themselves and write the state the apply writes. So N answers a part 503 with
        a 30-second retry before it stores a row, and N-1 answers the op it does not
        have as 404. A base build that carries the staging tables is no such replica."""
        migrations = self.builds["N-1"].tree / "schemas" / "migrations"
        if any(migrations.glob("*_code_paths_staging.sql")):
            print("  skip  code.paths_ingest: N-1 has the staging tables")
            return
        token = mint(SHIPPED["org"], SHIPPED["namespace"])
        part = {**SHIPPED, "batch_id": str(uuid.uuid4()), "seq": 0, "payload": "-"}
        self.check(
            self.refusal("N", "code.paths_ingest", part, token) == (503, 30),
            "N refuses a part of a shipped index with a 503 and a 30-second retry while N-1 serves",
        )
        self.check(
            self.refusal("N-1", "code.paths_ingest", part, token)[0] == 404,
            "N-1 answers a part of a shipped index, an op it does not have, as 404",
        )

    def live_selection_across(self) -> None:
        """A `knowledge.search` naming one absent source: a build that knows the field
        answers a `live` section with its one outcome, a build that does not names the
        field in `ignored_args`. Neither refuses, and neither stays silent."""
        named = {"namespace": self.ident["namespace"], "name": "absent"}
        body = {
            "org": self.org,
            "namespace": self.ident["namespace"],
            "query": "mixed-version live selection",
            "live_sources": [named],
        }
        for label in self.builds:
            try:
                out = self.call(label, "knowledge.search", body)
            except AssertionError as e:
                print(f"  {e}")
                out = {}
            outcomes = (out.get("live") or {}).get("sources") or []
            answered = len(outcomes) == 1 and all(
                outcomes[0].get(key) == value for key, value in named.items()
            )
            ignored = "live_sources" in (out.get("ignored_args") or [])
            self.check(
                answered or ignored,
                f"{label} answers a live selection or names it in ignored_args",
            )

    def glossary_across(self) -> None:
        """A `knowledge.search` with `glossary`: a build that knows the field answers a
        `glossary` block saying what it did, a build that does not names both fields in
        `ignored_args`. Neither refuses, and neither stays silent."""
        body = {
            "org": self.org,
            "namespace": self.ident["namespace"],
            "query": "mixed-version glossary",
            "glossary": True,
            "glossary_namespaces": [self.ident["namespace"]],
        }
        for label in self.builds:
            try:
                out = self.call(label, "knowledge.search", body)
            except AssertionError as e:
                print(f"  {e}")
                out = {}
            answered = bool((out.get("glossary") or {}).get("status"))
            ignored = {"glossary", "glossary_namespaces"} <= set(out.get("ignored_args") or [])
            self.check(
                answered or ignored,
                f"{label} answers a glossary block or names both glossary fields in ignored_args",
            )

    def search_by_date_across(self) -> None:
        """A lexical `knowledge.search` with `order: "recent"` over one document N wrote:
        a build that knows the field answers the document as one unscored hit, a build
        that does not names the field in `ignored_args`. Neither refuses, and neither
        stays silent."""
        scope = {"org": self.org, "namespace": self.ident["namespace"]}
        uri = "gate://order-recent"
        text = "The harbour pilot boards the vessel at the outer buoy."
        search = {
            **scope,
            "query": "harbour",
            "search_mode": "lexical",
            "order": "recent",
            "namespace_scope": "this",
        }
        try:
            self.call("N", "knowledge.add", {**scope, "source_uri": uri, "content": text})
        except AssertionError as e:
            print(f"  {e}")
            self.check(False, "N answers knowledge.add")
        for label in self.builds:
            try:
                out = self.call(label, "knowledge.search", search)
            except AssertionError as e:
                print(f"  {e}")
                out = {}
            hits = [hit for hit in out.get("results") or [] if hit.get("source_uri") == uri]
            ordered = len(hits) == 1 and hits[0].get("source") == UNSCORED_SOURCE
            ignored = "order" in (out.get("ignored_args") or [])
            self.check(
                ordered or ignored,
                f"{label} orders a search by date or names order in ignored_args",
            )

    def search_cursor_across(self) -> None:
        """The second page of a lexical `knowledge.search` with `order: "recent"` over
        two documents N wrote, read with the `next_cursor` N answers for a page of one:
        a build that knows `cursor` answers the older document and not the newer, a
        build that does not names `cursor` in `ignored_args`, where the caller stops.
        Neither refuses, and neither answers the first page again in silence."""
        scope = {"org": self.org, "namespace": self.ident["namespace"]}
        newer, older = "gate://cursor-newer", "gate://cursor-older"
        search = {
            **scope,
            "query": "lighthouse",
            "search_mode": "lexical",
            "order": "recent",
            "namespace_scope": "this",
            "top_k": 1,
        }
        cursor = None
        try:
            for uri, at in ((newer, "2024-03-20T09:00:00Z"), (older, "2024-03-10T09:00:00Z")):
                text = f"The lighthouse keeper logs the tide for {uri}."
                document = {"source_uri": uri, "content": text, "source_modified_at": at}
                self.call("N", "knowledge.add", {**scope, **document})
            cursor = self.call("N", "knowledge.search", search).get("next_cursor")
        except AssertionError as e:
            print(f"  {e}")
        self.check(bool(cursor), "N answers a next_cursor for a page of one of two documents")
        if not cursor:
            return
        for label in self.builds:
            try:
                out = self.call(label, "knowledge.search", {**search, "cursor": cursor})
            except AssertionError as e:
                print(f"  {e}")
                out = {}
            served = [hit.get("source_uri") for hit in out.get("results") or []]
            continued = served == [older]
            ignored = "cursor" in (out.get("ignored_args") or [])
            self.check(
                continued or ignored,
                f"{label} continues a search after its cursor or names cursor in ignored_args",
            )

    def guarded_writes_across(self) -> None:
        """On each build, a `knowledge.upsert` and then a `knowledge.bulk_add` entry with
        `expected_revision: 5` over a document N wrote at revision 1. A build that knows
        the field stores neither and answers `conflict`, naming revision 1. One that does
        not stores both: it names the field in `ignored_args` on the upsert and drops it
        from the entry silently, so a client tells only by the missing `outcome` and
        `outcomes`. A base build that answers `outcome` without the guard gives a client
        no such sign for the entry, and is skipped."""
        scope = {"org": self.org, "namespace": self.ident["namespace"]}
        for label in self.builds:
            uri = f"gate://guarded-{label.lower()}"
            entry = {"source_uri": uri, "content": f"{label} bulk text", "expected_revision": 5}
            try:
                self.call("N", "knowledge.upsert", {**scope, "source_uri": uri, "content": "first"})
                single = self.call(
                    label,
                    "knowledge.upsert",
                    {
                        **scope,
                        "source_uri": uri,
                        "content": f"{label} text",
                        "expected_revision": 5,
                    },
                )
                bulk = self.call(label, "knowledge.bulk_add", {**scope, "entries": [entry]})
            except AssertionError as e:
                print(f"  {e}")
                self.check(False, f"{label} answers a guarded knowledge.upsert and bulk_add")
                continue
            guarded = single.get("outcome") == "conflict"
            if guarded or label == "N":
                entries = bulk.get("outcomes") or [{}]
                self.check(
                    guarded
                    and (single.get("current") or {}).get("revision") == 1
                    and entries[0].get("outcome") == "conflict",
                    f"{label} stores no write that names a revision that is not live",
                )
                continue
            self.check(
                "expected_revision" in (single.get("ignored_args") or []),
                "N-1 names expected_revision in ignored_args when it does not apply it",
            )
            if "outcome" in single:
                print("  skip  N-1 answers outcome without applying expected_revision")
                continue
            self.check(
                "outcomes" not in bulk,
                "N-1 answers a guarded upsert without outcome and a guarded bulk_add without "
                "outcomes",
            )

    def stored_length_across(self) -> None:
        """A lexical `knowledge.search` on N over a namespace whose one document N-1
        added: N answers the document as a hit. N ranks with the mean of the stored chunk
        length, which ClickHouse computes for the insert of a build that does not name
        the column. A length of 0 gives a mean of 0, and then the search has no hit. The
        namespace holds no other document, whose length would give a mean above 0."""
        scope = {"org": self.org, "namespace": "mixed-stats"}
        token = mint(self.org, scope["namespace"])
        uri = "gate://stored-length"
        text = "The tide gauge at the breakwater reports every six minutes."
        search = {
            **scope,
            "query": "breakwater",
            "search_mode": "lexical",
            "namespace_scope": "this",
        }
        try:
            document = {**scope, "source_uri": uri, "content": text}
            self.call("N-1", "knowledge.add", document, token)
            out = self.call("N", "knowledge.search", search, token)
        except AssertionError as e:
            print(f"  {e}")
            out = {}
        served = [hit.get("source_uri") for hit in out.get("results") or []]
        self.check(served == [uri], "N ranks a lexical search over a document N-1 added")

    def decision_schema_across(self) -> None:
        """A namespace whose `decision` schema N-1 registered with the fields it knows:
        N's `decision.record` and `decision.outcome` add the optional provenance fields to
        that schema, never a second schema of the name, and N-1 records into it after
        them. What N reads of its decision after N-1 records an outcome on it is printed,
        not checked: a base build that knows the fields keeps them (rule 287)."""
        scope = {"org": self.org, "namespace": "mixed-decisions"}
        token = mint(self.org, scope["namespace"])
        decision = {
            **scope,
            "agent": "gate",
            "category": "deploy",
            "reasoning": "The runner image drifted twice this month.",
            "outcome": "pin the runner image by digest",
        }

        def answered(label: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
            try:
                out = self.call(label, op, body, token)
            except AssertionError as e:
                print(f"  {e}")
                out = {}
            self.check(bool(out), f"{label} answers {op} beside a schema N-1 registered")
            return out

        answered("N-1", "decision.record", {**decision, "scenario": "which image N-1 pins"})
        # The consumer an agent's command line names, which N stores as how the answer came.
        mine = {**decision, "scenario": "which image N pins", "consumer": "loom-cli-agent"}
        recorded = answered("N", "decision.record", mine)
        self.check(recorded.get("answered_via") == "agent_http", "N stores how a decision came")
        key = recorded.get("memory_key", "")
        outcome = {**scope, "memory_key": key, "realized_outcome": "held"}
        answered("N", "decision.outcome", outcome)
        answered("N-1", "decision.record", {**decision, "scenario": "which image N-1 pins next"})
        answered("N-1", "decision.outcome", {**outcome, "realized_outcome": "held again"})
        chain = answered("N", "decision.chain", {**scope, "memory_key": key})
        seed = chain.get("seed_decision") or {}
        print(f"  after an N-1 outcome N reads answered_via {seed.get('answered_via', '')!r}")
        listed = answered("N", "memory_schema.list", scope)
        schemas = [s for s in listed.get("schemas") or [] if s.get("name") == "decision"]
        names = {f.get("name") for s in schemas for f in s.get("fields") or []}
        self.check(
            len(schemas) == 1 and {"answered_via", "addressed_to", "question_id"} <= names,
            "N adds the provenance fields to the decision schema N-1 registered",
        )

    def withheld_copy_across(self) -> None:
        """A copy of an assigned source nobody verified for two days, in a namespace of
        its own. N answers `knowledge.get` of it as it answers an address that holds
        nothing, and `knowledge.search` without it. N-1 answers both without an error:
        a base build without the bound on a read of one document serves the copy, one
        with it does not, and which it did is printed, not checked. N-1 stays ready and
        answers after N set an override of the withhold setting, which a base build
        that does not know the setting ignores."""
        from server.knowledge.store import sources as sources_store

        scope = {"org": self.org, "namespace": "mixed-copies"}
        token = mint(self.org, scope["namespace"])
        operator = mint(self.org, "*", role="platform_admin")
        rows = StoreRows(self.ch_port)
        source = assigned_source.encode_assigned_source(
            **scope,
            name="gate-notes",
            source_id=str(uuid.uuid4()),
            worker_subject="sa:mixed-version-worker",
            registrant="sa:mixed-version",
            config=assigned_source.AssignedSourceConfig(
                version=1,
                reader="pages",
                ref="gate-1",
                generation=1,
                profile_digest="0" * 64,
                selection="selected",
                changed_since=False,
                max_documents=assigned_source.DEFAULT_MAX_DOCUMENTS,
                paused=False,
            ),
            items=(assigned_source.AssignedItem(id="page-1"),),
        )
        verified = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0).isoformat()
        state = {"status": "ok", "verified_at": verified, "turn_ended_at": verified}
        uri = assigned_source.assigned_uri(source.source_id, "page-1")
        absent = assigned_source.assigned_uri(str(uuid.uuid4()), "page-1")
        text = "The lamp room log lists every lens the keeper polished."
        search = {**scope, "query": "lamp room lens", "namespace_scope": "this"}
        setting = "knowledge_source_worker_copy_withhold_seconds"

        def read(label: str) -> tuple[dict[str, Any], list[str]]:
            """The build's `knowledge.get` of the copy and the addresses its search hit."""
            got = self.call(label, "knowledge.get", {**scope, "source_uri": uri}, token)
            found = self.call(label, "knowledge.search", search, token)
            return got, [str(hit.get("source_uri")) for hit in found.get("results") or []]

        try:
            # The rows first: a process that read the namespace before them would keep,
            # for the life of its stamp cache, that it holds no assigned source.
            asyncio.run(
                sources_store.write_state(
                    **scope, name=source.name, state_value="", detail=state, ch=rows
                )
            )
            asyncio.run(sources_store.insert_assigned_source(source, ch=rows))
            self.call("N", "knowledge.add", {**scope, "source_uri": uri, "content": text}, token)
            stored = sql(
                self.ch_port,
                "SELECT count() FROM loom.documents FINAL WHERE org = {org:String} "
                "AND namespace = {ns:String} AND source_uri = {uri:String} "
                "AND superseded_at IS NULL",
                {"org": self.org, "ns": scope["namespace"], "uri": uri},
            )
            self.check(stored == "1", "the copy N added is stored, so a read could serve it")
            got, hits = read("N")
            nothing = self.call("N", "knowledge.get", {**scope, "source_uri": absent}, token)
            as_absent = json.loads(json.dumps(got).replace(uri, absent))
            self.check(
                got.get("found") is False and as_absent == nothing,
                "N answers knowledge.get of a withheld copy as for a missing document",
            )
            self.check(uri not in hits, "N leaves a withheld copy out of knowledge.search")
            got, hits = read("N-1")
            served = [
                op
                for op, shown in (
                    ("knowledge.get", got.get("found")),
                    ("knowledge.search", uri in hits),
                )
                if shown
            ]
            print(f"  note  N-1 serves the withheld copy on: {', '.join(served) or 'no read'}")
            self.check(
                isinstance(got.get("found"), bool),
                "N-1 answers knowledge.get and knowledge.search of a withheld copy",
            )
            try:
                # The smallest bound a build accepts: the copy stays withheld on N.
                self.call("N", "admin/settings.set", {"name": setting, "value": 3600}, operator)
                time.sleep(OVERRIDE_WAIT_S)
                ok, failing = self.builds["N-1"].ready()
                read("N-1")
                self.check(
                    ok,
                    "N-1 stays ready and answers under an override of the withhold bound"
                    + (f" ({failing})" if failing else ""),
                )
            finally:
                self.call("N", "admin/settings.set", {"name": setting, "clear": True}, operator)
        except AssertionError as e:
            print(f"  {e}")
            self.check(False, "each build answers the reads of a withheld copy")
        finally:
            # The later checks run with no assigned source in the store.
            retired = dataclasses.replace(source, active=False)
            asyncio.run(sources_store.insert_source(retired, ch=rows))

    def assignment_preview_unknown_to_base(self) -> None:
        """A preview of an assignment sent to N-1. A base build that does not serve the
        operation answers 404 and writes nothing, so neither build then lists a source
        of the name. A base build that serves it is not checked: its answer is its own."""
        op = "knowledge.source.worker_assign_preview"
        scope = {"org": self.org, "namespace": "mixed-preview"}
        token = mint(self.org, scope["namespace"])
        body = {
            **scope,
            "name": "gate-preview",
            "worker_subject": "sa:mixed-version-worker",
            "reader": "pages",
            "ref": "gate-1",
            "generation": 1,
            "profile_digest": "0" * 64,
            "selection": "selected",
            "items": [{"id": "page-1"}],
        }
        try:
            self.call("N-1", op, body, token)
        except AssertionError as refusal:
            if not _no_such_op(refusal, op):
                # A refusal with another status is the answer of a build that serves it.
                print(f"  note  N-1 serves {op}: {str(refusal).partition(chr(10))[0][:200]}")
                return
        else:
            print(f"  note  N-1 serves {op}")
            return
        try:
            listed = {
                label: [
                    str(source.get("name"))
                    for source in self.call(label, "knowledge.source.list", scope, token).get(
                        "sources"
                    )
                    or []
                ]
                for label in self.builds
            }
        except AssertionError as e:
            print(f"  {e}")
            self.check(False, "each build lists the sources after a preview N-1 does not serve")
            return
        self.check(
            all("gate-preview" not in names for names in listed.values()),
            "the preview sent to N-1 answers 404 and neither build lists a source of the name",
        )

    def links_by_fact_maintained(self) -> None:
        """N-1 writes a row naming two entities, then makes it `high` naming one of
        them, which deletes the pair's row link with a lightweight `DELETE`. The link
        is in the `by_fact` projection N's migration added after the first write and
        in none of its parts after the second. The read names the link's row-key
        columns, which a build that inserts without them leaves empty and the
        projection still serves. Both run beside the response and fail open there, so
        the gate reads the projection and not the reply."""
        body = {**self.ident, "memory_key": "links/by-fact", "value": "Ana pilots in Porto"}
        for write, held, what in (
            ({"entities": ["Ana", "Porto"]}, 1, "insert of a row link enters"),
            ({"entities": ["Ana"], "sensitivity": "high"}, 0, "delete of a row link leaves"),
        ):
            try:
                self.call("N-1", "memory.set", {**body, **write})
            except AssertionError as e:
                print(f"  {e}")
                self.check(False, "N-1 answers memory.set")
            self.check(
                self.links_in_projection(("ana", "porto"), held),
                f"N-1's {what} the by_fact projection",
            )

    def links_in_projection(self, pair: tuple[str, str], want: int) -> bool:
        """Whether the `by_fact` projection of `loom.entity_edge_rows` comes to hold
        `want` links of `pair` in the gate's org within LINK_WAIT_S."""
        deadline = time.monotonic() + LINK_WAIT_S
        while True:
            held = sql(
                self.ch_port,
                "SELECT count() FROM mergeTreeProjection(loom, entity_edge_rows, by_fact) "
                "WHERE org = {org:String} AND (entity_a, entity_b) = ({a:String}, {b:String}) "
                # No key from a build that names its columns without the three, its
                # row's from one that writes it.
                "AND (agent, session_id, memory_key) IN "
                "(('', '', ''), ({agent:String}, {session:String}, {key:String}))",
                {
                    "org": self.org,
                    "a": pair[0],
                    "b": pair[1],
                    "agent": str(self.ident.get("agent") or ""),
                    "session": str(self.ident.get("session_id") or "-"),
                    "key": "links/by-fact",
                },
            )
            if held == str(want) or time.monotonic() > deadline:
                return held == str(want)
            time.sleep(0.5)

    def absence_precondition_across(self) -> None:
        for label in ("N", "N-1"):
            body = {
                **self.ident,
                "memory_key": f"conditional/{label}",
                "memory_type": "episodic",
                "value": {"first": True},
                "if_match_sha256": "absent",
                "clear_expiry": True,
            }
            srv = self.builds[label]
            reply = httpx.post(
                f"{srv.url}/v1/memory.set",
                json=body,
                headers={"Authorization": f"Bearer {self.token}"},
                timeout=CALL_TIMEOUT_S,
            )
            self.check(
                reply.status_code == 200 if label == "N" else reply.status_code in (200, 409),
                f"{label} accepts absence or refuses it without an unconditional write",
            )
            if reply.status_code == 409:
                self.check(
                    reply.json().get("detail", {}).get("code") == "PRECONDITION_FAILED",
                    f"{label} refuses unsupported absence as a precondition failure",
                )
                self.check(
                    not self.get("N", body["memory_key"])["found"],
                    f"{label} leaves the absent key untouched on refusal",
                )
                self.call("N", "memory.set", body)
            changed = httpx.post(
                f"{srv.url}/v1/memory.set",
                json={**body, "value": {"clobbered": True}},
                headers={"Authorization": f"Bearer {self.token}"},
                timeout=CALL_TIMEOUT_S,
            )
            self.check(changed.status_code == 409, f"{label} refuses absence when a row exists")
            other = "N-1" if label == "N" else "N"
            row = self.get(other, body["memory_key"])
            self.check(
                row.get("value") == {"first": True},
                f"{other} reads the conditional creation unchanged",
            )
            self.call(
                other,
                "memory.set",
                {
                    **body,
                    "value": {"revised": True},
                    "if_match_sha256": row["content_sha256"],
                },
            )
            self.check(
                self.get(label, body["memory_key"]).get("value") == {"revised": True},
                f"{label} reads the other build's hash-conditional revision",
            )

    def analysis_across(self) -> None:
        if not (self.builds["N-1"].tree / "server/insights/domain/analysis.py").exists():
            print("  skip  insights.query: N-1 has no analysis plane")
            return
        # N first: it answers only once its own entities are written and probed.
        for label in ("N", "N-1"):
            self.check(self.answers_insights(label), f"{label} answers insights.query")
        self.ordinary_events_across()
        names = boundary.SettingNames("SQL_")  # the gate runs the default config
        version = sql(
            self.ch_port,
            "SELECT trim(BOTH '\\'' FROM value) FROM system.settings_profile_elements "
            "WHERE profile_name = {user:String} AND setting_name = {name:String}",
            {"user": boundary.ANALYST_USER, "name": names.version},
        )
        self.check(
            version == str(boundary.ENTITY_VERSION),
            f"the analyst entities are at N's version ({version})",
        )
        policy = sql(
            self.ch_port,
            "SELECT select_filter FROM system.row_policies WHERE short_name = {name:String} "
            "AND database = 'loom' AND table = 'memory'",
            {"name": boundary.POLICY_NAME},
        )
        try:
            secrets = boundary.policy_spellings(policy)
        except ValueError as e:
            self.check(False, f"the memory policy names the scope key ({e})")
            return
        # An older build's probe errors can hold the pads in clear in the
        # server log: its search starts now.
        since = sql(self.ch_port, "SELECT now()")
        self.logs_hold_no_key(since, {"k": "[" + ", ".join(map(sql_string, secrets)) + "]"})

    def ordinary_events_across(self) -> None:
        """Actual requests from each build retain every ordinary catalog value."""
        table = next(t for t in boundary.TABLES if t.name == boundary.ORDINARY_EVENTS_VIEW)
        columns = ", ".join(f"toString({c.name})" for c in table.columns)
        for writer in self.builds:
            agent = "event_" + uuid.uuid4().hex
            key = "events/" + writer
            self.call(
                writer,
                "memory.set",
                {
                    **self.ident,
                    "agent": agent,
                    "memory_key": key,
                    "value": {"writer": writer},
                },
            )
            where = (
                f"org = {sql_string(self.org)} AND namespace = 'mixed' "
                f"AND agent = {sql_string(agent)} AND operation = 'memory.set' "
                f"AND memory_key = {sql_string(key)}"
            )
            physical = f"SELECT {columns} FROM loom.agent_events WHERE {where}"
            statement = f"SELECT {columns} FROM loom.{table.name} WHERE {where}"
            deadline = time.monotonic() + SETTLE_S
            while True:
                raw = sql(self.ch_port, physical + " FORMAT JSONCompactEachRow")
                if raw or time.monotonic() > deadline:
                    break
                time.sleep(0.1)
            expected = [json.loads(line) for line in raw.splitlines()]
            self.check(len(expected) == 1, f"{writer} emits one real ordinary event")
            totals = (
                "toString(count()), toString(sum(input_tokens)), toString(sum(upstream_cost_usd))"
            )
            wanted = json.loads(
                sql(
                    self.ch_port,
                    f"SELECT {totals} FROM loom.agent_events WHERE {where} "
                    "FORMAT JSONCompactEachRow",
                )
            )
            aggregate = f"SELECT {totals} FROM loom.{table.name} WHERE {where}"
            for reader in self.builds:
                result = self.call(
                    reader,
                    "insights.query",
                    {
                        "org": self.org,
                        "namespace": "mixed",
                        "sql": statement,
                    },
                )
                self.check(
                    result["rows"] == expected,
                    f"{reader} reads all ordinary fields written by {writer}",
                )
                result = self.call(
                    reader,
                    "insights.query",
                    {
                        "org": self.org,
                        "namespace": "mixed",
                        "sql": aggregate,
                    },
                )
                self.check(
                    result["rows"] == [wanted],
                    f"{reader} aggregates {writer}'s ordinary event exactly",
                )
        self.event_access_across()

    def event_access_across(self) -> None:
        marker = "event_private_" + uuid.uuid4().hex
        sql(
            self.ch_port,
            "INSERT INTO loom.agent_events_private "
            "(org, namespace, agent, request_id, mirror_marked, model, input_tokens) VALUES ("
            f"{sql_string(self.org)}, 'mixed', 'gate', {sql_string(marker)}, 1, 'private', 987)",
        )
        for label in self.builds:
            for table in boundary.EVENT_STORAGE_TABLES:
                response = httpx.post(
                    f"{self.builds[label].url}/v1/insights.query",
                    json={
                        "org": self.org,
                        "namespace": "mixed",
                        "sql": f"SELECT count() FROM loom.{table}",
                    },
                    headers={"Authorization": f"Bearer {self.token}"},
                    timeout=CALL_TIMEOUT_S,
                )
                self.check(response.status_code == 422, f"{label} cannot read physical {table}")
            ledger = self.call(
                label,
                "insights.query",
                {
                    "org": self.org,
                    "namespace": "mixed",
                    "sql": (
                        f"SELECT model, input_tokens FROM loom.{boundary.EVENTS_VIEW} "
                        f"WHERE request_id = {sql_string(marker)}"
                    ),
                },
            )
            self.check(ledger["rows"] == [["", 0]], f"{label} reads the masked event")

    def answers_insights(self, label: str) -> bool:
        """Whether `label` answers insights.query within SETTLE_S: a process
        answers once its own probe has passed."""
        body = {"org": self.org, "namespace": "mixed", "sql": "SELECT count() FROM loom.memory"}
        deadline = time.monotonic() + SETTLE_S
        while True:
            r = httpx.post(
                f"{self.builds[label].url}/v1/insights.query",
                json=body,
                headers={"Authorization": f"Bearer {self.token}"},
                timeout=CALL_TIMEOUT_S,
            )
            if r.status_code == 200 or time.monotonic() > deadline:
                return r.status_code == 200
            time.sleep(2)

    def logs_hold_no_key(self, since: str, needles: dict[str, str]) -> None:
        """No statement text or error in query_log, and no server log error
        since `since`, holds a spelling of the key; each search first shows a
        refused read of the probe reached that log."""
        sql(self.ch_port, "SYSTEM FLUSH LOGS query_log")
        refused = sql(
            self.ch_port,
            "SELECT count() FROM system.query_log WHERE user = {user:String} "
            "AND exception LIKE '%UNKNOWN_SETTING%'",
            {"user": boundary.ANALYST_USER},
        )
        self.check(refused != "0", f"the probe's refused reads are logged ({refused})")
        logged = sql(
            self.ch_port,
            "SELECT count() FROM system.query_log WHERE "
            "multiSearchAnyCaseInsensitive(query, {k:Array(String)}) "
            "OR multiSearchAnyCaseInsensitive(formatted_query, {k:Array(String)}) "
            "OR multiSearchAnyCaseInsensitive(log_comment, {k:Array(String)}) "
            "OR multiSearchAnyCaseInsensitive(exception, {k:Array(String)})",
            needles,
            boundary.LOG_TEXT_CUT,
        )
        self.check(logged == "0", "no logged statement or error holds the scope key")
        # The server log records each refused read's error, whatever log_queries says.
        deadline = time.monotonic() + SETTLE_S
        while True:
            sql(self.ch_port, "SYSTEM FLUSH LOGS text_log")
            quoted = sql(
                self.ch_port,
                "SELECT count() FROM system.text_log WHERE event_time >= {since:DateTime} "
                "AND level = 'Error' AND position(message, 'SQL_loom_') > 0 "
                "AND message LIKE '%UNKNOWN_SETTING%'",
                {"since": since},
            )
            if quoted != "0" or time.monotonic() > deadline:
                break
            time.sleep(2)
        self.check(quoted != "0", f"a probe's refused read reached the server log ({quoted})")
        errors = sql(
            self.ch_port,
            "SELECT count() FROM system.text_log WHERE event_time >= {since:DateTime} "
            "AND level = 'Error' AND multiSearchAnyCaseInsensitive(message, {k:Array(String)})",
            {"since": since, **needles},
            boundary.LOG_TEXT_CUT,
        )
        self.check(errors == "0", "no server log error holds the scope key")

    def run_completes_across(self, a: str, b: str) -> None:
        run_id = self.call(a, "run.begin", {**self.ident, "goal": f"begun on {a}"})["run_id"]
        done = {**self.ident, "run_id": run_id, "status": "completed"}
        self.call(b, "run.complete", done)
        run = self.call(a, "run.get", {**self.ident, "run_id": run_id})
        run = dict(run.get("run") or run)
        self.check(
            run.get("status") == "completed" and run.get("goal") == f"begun on {a}",
            f"a run begun on {a} and completed on {b} keeps its goal",
        )

    def verdict_survives(self, a: str, b: str) -> None:
        # Each direction has its own subject, so its pair is not judged against the other's.
        subject = "Logs" if a == "N" else "Backups"
        key = f"retention/{a}"
        for days in (30, 90):
            body = {**self.ident, "memory_key": f"{key}/{days}"}
            out = self.call(a, "memory.set", {**body, "value": f"{subject} are kept {days} days."})
        verdict = self.get(a, f"{key}/90")
        self.check(verdict.get("status") == "conflicted", f"{a} judges the second fact conflicted")
        tags = {"org": self.org, "memory_id": out["memory_id"], "tags": ["touched"]}
        self.call(b, "memory.update_by_id", tags)
        after = self.get(a, f"{key}/90")
        self.check(
            after.get("status") == "conflicted"
            and after.get("conflict_with") == verdict.get("conflict_with"),
            f"{a}'s conflict verdict survives {b}'s version write",
        )

    def unknown_column_survives(self, ids: dict[str, str]) -> None:
        """A column only a newer schema has (added here as N+1's migration
        would) survives a version write by a build that does not know it."""
        sql(self.ch_port, "ALTER TABLE loom.memory ADD COLUMN gate_probe String DEFAULT ''")
        sql(
            self.ch_port,
            "INSERT INTO loom._migrations (filename, checksum, applied_by) "
            "VALUES ('998_gate_probe.sql', 'gate', 'mixed-version-gate')",
        )
        # What N+1's boot does before it writes the column: wait for every carrying
        # process to acknowledge it. The version writes below then come at once.
        self.await_carry_acks()
        for label in self.builds:
            where = f"org = '{self.org}' AND memory_key = 'facts/{label}'"
            sql(
                self.ch_port,
                "INSERT INTO loom.memory SELECT * REPLACE "
                "('kept' AS gate_probe, version + 1 AS version) "
                f"FROM loom.memory FINAL WHERE {where}",
            )
            tags = {"org": self.org, "memory_id": ids[label], "tags": ["v2"]}
            self.call(label, "memory.update_by_id", tags)
            probe = sql(self.ch_port, f"SELECT gate_probe FROM loom.memory FINAL WHERE {where}")
            self.check(probe == "kept", f"{label}'s version write keeps a column it does not know")
        # The drop adds no ledger row, so a build sees it only by loom.memory's metadata
        # time, which counts whole seconds: the drop lands in a later second than the add.
        time.sleep(1)
        sql(self.ch_port, "ALTER TABLE loom.memory DROP COLUMN gate_probe")
        # A build names the column in its next version write until it reads its lists again.
        self.await_carry_acks()

    def await_carry_acks(self) -> None:
        """Every live `loom.carry_acks` row has loom.memory's current columns
        (the fingerprint of server/core/rmt_carry.py)."""
        names = sql(
            self.ch_port,
            "SELECT name FROM system.columns WHERE database = 'loom' AND table = 'memory' "
            "AND default_kind NOT IN ('MATERIALIZED', 'ALIAS', 'EPHEMERAL')",
        ).split("\n")
        want = hashlib.sha256("\n".join(sorted(names)).encode()).hexdigest()[:16]
        deadline = time.monotonic() + CARRY_ACK_WAIT_S
        while True:
            acks = sql(
                self.ch_port,
                "SELECT JSONExtractString(fingerprints, 'loom.memory') FROM loom.carry_acks FINAL "
                "WHERE at > now64(3) - toIntervalSecond(30) "
                "AND JSONHas(fingerprints, 'loom.memory') FORMAT TSV",
            )
            behind = [a for a in acks.split("\n") if a and a != want]
            if not behind:
                return
            if time.monotonic() > deadline:
                raise RuntimeError(f"carrying processes never acknowledged the columns: {behind}")
            time.sleep(0.5)

    def newer_ledger_warns(self) -> None:
        sql(
            self.ch_port,
            "INSERT INTO loom._migrations (filename, checksum, applied_by) "
            "VALUES ('999_gate_future.sql', 'gate', 'mixed-version-gate')",
        )
        self.new.restart()
        log = self.new.tail()
        self.check(
            "999_gate_future.sql" in log and "schema is newer than this build" in log,
            "N booting on a newer ledger logs the WARNING naming the file",
        )

    def sign_in_across(self) -> None:
        """A sign-in whose steps land on both builds fails cleanly, as a client
        can retry, and leaves the grant to the build that started it."""
        new, old = self.builds["N"], self.builds["N-1"]
        r = httpx.post(
            f"{new.url}/oauth/device_authorization", data={"client_id": "loom-cli"}, timeout=30
        )
        self.check(r.status_code == 200, f"N starts a device grant ({r.status_code})")
        if r.status_code != 200:
            return
        poll = {
            "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
            "device_code": r.json()["device_code"],
            "client_id": "loom-cli",
        }
        answer = httpx.post(f"{old.url}/oauth/token", data=poll, timeout=30)
        self.check(
            answer.status_code < 500, f"N-1 answers N's device poll cleanly ({answer.status_code})"
        )
        again = httpx.post(f"{new.url}/oauth/token", data=poll, timeout=30)
        pending = again.status_code == 400 and "authorization_pending" in again.text
        self.check(pending, "N's device grant outlives a poll N-1 answered")
        refresh = {
            "grant_type": "refresh_token",
            "refresh_token": "not-a-token",
            "client_id": "loom-cli",
        }
        for label, srv in self.builds.items():
            got = httpx.post(f"{srv.url}/oauth/token", data=refresh, timeout=30)
            refused = got.status_code == 400 and "invalid_grant" in got.text
            # A build that serves no sign-in has no token endpoint at all.
            self.check(
                refused or (label == "N-1" and got.status_code == 404),
                f"{label} refuses an unknown refresh as invalid_grant ({got.status_code})",
            )
            if label == "N-1" and "Loom-Sessions" in got.headers:
                print("  note  N-1 keeps sessions; a refresh it answers is not checked")
                return
        self.check("Loom-Sessions" not in answer.headers, "N-1's answers say they are N-1's")
        self.refresh_across(old.url, kept=True)
        self.refresh_across(new.url, kept=False)

    def refresh_across(self, url: str, *, kept: bool) -> None:
        """The SDK refreshing a session against `url`: N-1's refusal leaves it
        to ask again, N's ends it."""
        sys.path.insert(0, str(ROOT / "sdk" / "python"))
        from loom import credentials
        from loom.errors import AuthInvalid, BackendUnavailable, LoomError

        real = credentials.CREDENTIALS_FILE
        with tempfile.TemporaryDirectory() as tmp:
            credentials.CREDENTIALS_FILE = Path(tmp) / "credentials"
            spent = {"access_token": "x", "refresh_token": "not-a-token", "expires_in": 0}
            credentials._save("gate", url, spent, session="s", marked=True)
            failed: Exception | None = None
            try:
                credentials.access_token("gate", refused="x")
            except LoomError as e:
                failed = e
            finally:
                stored = credentials.stored_login(url, "gate") is not None
                credentials.CREDENTIALS_FILE = real
        want = BackendUnavailable if kept else AuthInvalid
        label = "N-1" if kept else "N"
        self.check(
            isinstance(failed, want) and stored == kept,
            f"the SDK {'keeps' if kept else 'ends'} a session {label} refuses ({failed!r})",
        )

    def dashboard_loads_across(self) -> None:
        """A page served by one build asks any replica for its assets."""
        pages = {"N-1": self.builds["N-1"], "N": self.new, "N+1": self.next}
        built = {label: (srv.tree / "frontend" / "dist").exists() for label, srv in pages.items()}
        if not built["N"]:
            print("  note  no npm: the dashboard bundles are not built, nor checked")
            return
        for a, b in (("N", "N+1"), ("N+1", "N"), ("N", "N-1"), ("N-1", "N")):
            page, other = pages[a], pages[b]
            if not built[a]:
                print(f"  note  {a}'s bundle is not built; its page is not checked")
                continue
            assets = page.page_assets()
            missing = [p for p in assets if not self.resolves(other, p)]
            self.check(
                bool(assets) and not missing,
                f"every asset of {a}'s page loads from {b} ({len(assets)} files)"
                + (f"; missing {missing}" if missing else ""),
            )

    @staticmethod
    def resolves(srv: Server, path: str) -> bool:
        """200 for `path` on `srv` within SETTLE_S: a replica publishes after boot."""
        deadline = time.monotonic() + SETTLE_S
        while True:
            with contextlib.suppress(httpx.HTTPError):
                if httpx.get(f"{srv.url}{path}", timeout=10).status_code == 200:
                    return True
            if time.monotonic() > deadline:
                return False
            time.sleep(2)

    def one_leader(self) -> None:
        """Every process on `auto`: one holds the workers lease, and it is N+1,
        the build with the higher schema_version."""
        servers = {"N-1": self.builds["N-1"], "N": self.new, "N+1": self.next}
        for srv in servers.values():
            srv.workers = "auto"
            srv.restart()
        # N takes the lease first and hands it over once N+1's beats name it. A
        # first beat goes out before its lease exists, so N+1 may hold it before
        # the older builds read a beat of N+1's naming it: wait for both.
        deadline = time.monotonic() + SETTLE_S
        steady = 0
        holders: list[str] = []
        reasons: dict[str, str] = {}
        while time.monotonic() < deadline and steady < 3:
            state = {k: s.leader() for k, s in servers.items()}
            holders = [k for k, (held, _) in state.items() if held]
            reasons = {k: why for k, (_, why) in state.items()}
            aside = all("to a newer build" in reasons[k] for k in ("N-1", "N"))
            steady = steady + 1 if holders == ["N+1"] and aside else 0
            time.sleep(2)
        self.check(
            holders == ["N+1"],
            f"one process of the newest build runs the workers ({holders}; {reasons})",
        )
        for label in ("N-1", "N"):
            self.check(
                "to a newer build" in reasons[label],
                f"{label} leaves the lease to N+1 ({reasons[label]})",
            )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument(
        "--base", default="", help="the N-1 revision (default: merge base with origin/main)"
    )
    ap.add_argument(
        "--schema-from-head",
        action="store_true",
        help="head creates the schema and the base build starts on it: for a published "
        "base whose migrations this ClickHouse release refuses",
    )
    ap.add_argument("--keep", action="store_true", help="keep ClickHouse and the logs")
    ap.add_argument(
        "--port-base", type=int, default=0, help="use PORT..PORT+3 (default: free ports)"
    )
    ap.add_argument(
        "--require", action="store_true", help="fail instead of skipping when it cannot run"
    )
    args = ap.parse_args(argv)
    if args.port_base:
        _PORTS.extend(range(args.port_base, args.port_base + 4))
    if not shutil.which("docker") or not shutil.which("git"):
        return _skip("needs docker and git", required=args.require)
    if subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
        return _skip("the docker daemon is not reachable", required=args.require)
    base = args.base
    if not base:
        mb = subprocess.run(
            ["git", "-C", str(ROOT), "merge-base", "HEAD", "origin/main"],
            capture_output=True,
            text=True,
        )
        if mb.returncode != 0:
            return _skip(
                "no origin/main to take the base build from (pass --base)",
                required=args.require,
            )
        base = mb.stdout.strip()
    work = Path(tempfile.mkdtemp(prefix="loom-mixed-"))
    failures: list[str] = []
    servers: list[Server] = []
    try:
        with clickhouse(args.keep) as ch_port:
            try:
                old = Server("base", base_tree(base, work / "base"), ch_port, work)
                new = Server("head", ROOT, ch_port, work, SHIPPED_ENV)
                nxt = Server("next", worktree_copy(work / "next"), ch_port, work)
                servers += [old, new, nxt]
                print(f"next carries {add_noop_migration(nxt.tree)}")
                if build_frontend(ROOT):
                    print("dashboard bundles: base, head, and head with one line more")
                    build_frontend(old.tree)
                    with (nxt.tree / "frontend" / "src" / "main.tsx").open("a") as f:
                        f.write(NEXT_BUNDLE_LINE)
                    build_frontend(nxt.tree, node_modules=ROOT / "frontend" / "node_modules")
                if args.schema_from_head:
                    print("head boots on an empty ClickHouse and applies its migrations")
                    new.start()
                    print(f"base {base[:12]} starts on head's schema")
                    old.start()
                else:
                    print(f"base {base[:12]} boots on an empty ClickHouse")
                    old.start()
                    print("head boots and applies its migrations")
                    new.start()
                    print("base restarts on head's schema")
                    old.restart()
                nxt.start()
                failures = Scenario(old, new, nxt, ch_port).run_all()
            except Exception:
                # Read while ClickHouse is up: once it is removed, every log ends in
                # the build's failed reconnects, not in what failed the gate.
                for s in servers:
                    print(f"--- {s.name} log tail ---\n{s.tail()}")
                raise
    finally:
        for s in servers:
            s.stop()
        if not args.keep:
            shutil.rmtree(work, ignore_errors=True)
        else:
            print(f"logs kept in {work}")
    if failures:
        print(f"mixed-version gate: {len(failures)} failure(s)")
        return 1
    print("mixed-version gate: ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
