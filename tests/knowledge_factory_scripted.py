"""The scripted server the unit tests of the knowledge factory example run against, with
the tokens it reads and the helpers that run the example's two commands on it. No store."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import copy
import functools
import json
import re
import threading
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import ModuleType
from typing import Any

import httpx
import pytest

from server.core.naming import named
from server.memory.domain.context_layout import dispute_item_line, place_dispute_items
from server.operations.registry import OPERATIONS_BY_NAME
from tests.knowledge_factory_example import load_example

ORG, TEAM, OWN = "example-org", "kf-team-x", "kf-reporter-x"
REVIEWER, CURATOR, REPORTER = "kf-reviewer", "sa:kf-curator", "sa:kf-reporter"
RANK = {"viewer": 10, "writer": 20, "admin": 30}
READS = frozenset(
    {
        "ops.capabilities",
        "collection.list",
        "namespace.get",
        "grants.list",
        "namespace.list_mine",
        "memory.get",
        "memory.definitions.list",
        "memory.definitions.disputes",
        "memory.lineage",
        "memory.history",
        "knowledge.get",
        "knowledge.search",
        "knowledge.reports.get",
        "knowledge.reports.list",
        "knowledge.corrections.get",
        "knowledge.corrections.list",
        "run.get",
        "run.reliance",
        "run.revision_runs",
        "audit.list",
        "memory.search",
        "search.query",
        "memory.proposals",
        "memory.provenance",
        "stewardship.list",
        "stewardship.get",
        "erasure.status",
        "erasure.list",
    }
)
# Ops the transport does not gate on the body's namespace: the handler decides.
UNGATED = frozenset(
    {
        "ops.capabilities",
        "collection.create",
        "collection.list",
        "namespace.list_mine",
        "namespace.register",
        "erasure.request",
        "erasure.status",
        "erasure.list",
    }
)
# Ops whose answer a model writes. The example calls none of them.
MODEL_WRITTEN = frozenset(
    {
        "assistant.ask",
        "code.ask",
        "memory.ask",
        "knowledge.synthesize",
        "knowledge.gaps.draft",
        "memory.consolidate",
        "tracker.answer",
    }
)


def token(
    subject: str,
    namespaces: list[str],
    roles: list[str],
    *,
    human: bool = False,
    ns_roles: dict[str, str] | None = None,
) -> str:
    """An unsigned token with the claims the SDK reads; `sa` is the scripted server's."""
    claims: dict[str, Any] = {"sub": subject, "org": ORG, "namespaces": namespaces, "roles": roles}
    claims.update(sa=not human, **({"ns_roles": ns_roles} if ns_roles else {}))
    payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return f"e30.{payload}.unsigned"


def tokens(**changed: str) -> dict[str, str]:
    made = {
        "reviewer": token(REVIEWER, [TEAM], ["admin"], human=True),
        "curator": token(CURATOR, [TEAM], ["writer"]),
        "reporter": token(REPORTER, [TEAM, OWN], ["writer"]),
    }
    return {**made, **changed}


def claims_of(request: httpx.Request) -> dict[str, Any]:
    payload = request.headers["authorization"].split(".")[1]
    return dict(json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))))


def refusal(code: str, **more: Any) -> dict[str, Any]:
    return {"detail": {"code": code, "message": code.lower(), **more}}


def not_routed() -> httpx.Response:
    """What a build answers for an op it does not serve."""
    return httpx.Response(404, json={"detail": "Not Found"})


def coded(status: int, code: str) -> httpx.Response:
    return httpx.Response(status, json=refusal(code))


def refused_for(reason: str) -> httpx.Response:
    """A refused resolution, as the server answers it: the reason is in the detail."""
    return httpx.Response(422, json=refusal("VALIDATION_FAILED", reason=reason))


def rate_limited(wait: int = 1) -> httpx.Response:
    """A call the rate limiter refused before it ran, as the server answers it: the
    wait is in the header and in the detail."""
    detail = refusal("RATE_LIMITED", retry_after_s=wait, category="capacity", retryable=True)
    return httpx.Response(429, json=detail, headers={"Retry-After": str(wait)})


def actor(who: dict[str, Any]) -> str:
    return ("process:" if who["sa"] else "human:") + str(who["sub"])


# What a scripted server can get wrong of a namespace's review policy: the policy
# admitted from a writer, a stored policy that holds no write, one that lets a write over
# a fact land, one that holds a person's write, a set that drops the stored tags, and a
# held write whose answer names no `review_required`.
WRITER_SETS_POLICY = "a writer sets the review policy"
POLICY_HOLDS_NOTHING = "the review policy holds nothing"
WRITE_OVER_FACT_LANDS = "a write over a fact lands under the review policy"
POLICY_HOLDS_A_PERSON = "the review policy holds a person's write"
POLICY_SET_DROPS_TAGS = "a set of the review policy drops the tags"
HELD_WRITE_SAYS_NOTHING = "a held write names no review_required"
# The advisory line of a write the review policy stored as a proposal.
REVIEW_REQUIRED = "review_required: the write is stored as a proposal"

# What a scripted server can get wrong of `run.revision_runs`: every run or every report
# listed under the newest or the oldest revision, no grade on a listed run, no reports
# served to an administrator, and one revision for every text. A fault of one run names
# it by the order the namespace's runs were begun in.
RUNS_UNDER_NEWEST = "the listing holds every run under the newest revision"
REPORTS_UNDER_NEWEST = "the listing holds every report under the newest revision"
REPORTS_UNDER_OLDEST = "the listing holds every report under the oldest revision"
LISTS_NO_GRADE = "the listing holds no grade"
SERVES_NO_REPORTS = "the listing serves no reports"
ONE_REVISION = "the listing holds one revision for every text"
# What it can get wrong of a report filed with `related`: the link dropped, the related
# report's id answered in place of a new one, and the related report reopened, or given
# the new report's evidence or resolving revision.
DROPS_THE_LINK = "a related report keeps no link"
ANSWERS_THE_RELATED_ID = "a related report answers the related report's id"
REOPENS_THE_RELATED = "a related report reopens the related report"
ADDS_EVIDENCE_TO_THE_RELATED = "a related report adds its evidence to the related report"
RESOLVES_THE_RELATED_AGAIN = "a related report changes the related report's resolving revision"


def unlisted(number: int) -> str:
    """The fault of a listing that leaves out the `number`-th run begun."""
    return f"the listing leaves out run {number}"


def misfiled(number: int) -> str:
    """The fault of a listing that holds the `number`-th run begun under the oldest
    revision alone."""
    return f"the listing holds run {number} under the oldest revision"


def regraded(number: int, grade: str) -> str:
    """The fault of a listing that holds the `number`-th run begun with `grade`."""
    return f"the listing grades run {number} {grade}"


MCP_PATH = "/mcp"
# The least time between two rows of the scripted audit log: the log's precision.
AUDIT_TICK = timedelta(milliseconds=1)
# The integers a client that holds numbers as doubles reads whole.
JS_SAFE = 2**53 - 1
# The guidance of a definition hit whose dispute was not derived in time.
UNMARKED = {"next_step": "validate_lead", "reasons": ["dispute_unknown"], "dispute": "unknown"}


def lean(value: Any, top: bool = True) -> Any:
    """An answer as the MCP transport serves it: without the keys whose value is None,
    an empty string, an empty list or an empty object, at every depth, and with an
    integer no double holds as decimal text. A list at the top level stays."""
    if isinstance(value, dict):
        out = {}
        for name, item in value.items():
            kept = lean(item, False)
            if kept not in (None, "", [], {}) or (top and isinstance(item, list)):
                out[name] = kept
        return out
    if isinstance(value, list):
        return [lean(item, False) for item in value]
    if isinstance(value, int) and not isinstance(value, bool) and abs(value) > JS_SAFE:
        return str(value)
    return value


def folded(name: str) -> str:
    """A name as two definitions are compared on it: case and spacing folded."""
    return " ".join(name.lower().split())


def session_run(subject: str, session: str) -> str:
    """The id of the run the server opens for the MCP session `session` of `subject`."""
    return "mcp-" + sha256(f"{ORG}|{subject}|{session}".encode()).hexdigest()[:40]


def tool_result(body: dict[str, Any], error: bool = False) -> dict[str, Any]:
    """The result of a `tools/call`: the answer as text and as structured content."""
    content = [{"type": "text", "text": json.dumps(body)}]
    return {"content": content, "structuredContent": body, **({"isError": True} if error else {})}


def tool_refusal(code: str, **more: Any) -> httpx.Response:
    """Scripted for a call over MCP: `loom_op` refuses the op before it runs, with a
    code and no status."""
    result = tool_result({"error": code.lower(), "code": code, **more}, error=True)
    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 0, "result": result})


def error_frame(number: int = -32603, **data: Any) -> httpx.Response:
    """Scripted for a call over MCP: a JSON-RPC error frame, with `data` when given."""
    error = {"code": number, "message": "Internal error", **({"data": data} if data else {})}
    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 0, "error": error})


class ScriptedLoom:
    """Plays Loom for the ops the example calls. `script[(op, n)]` replaces the answer to
    the n-th call of `op` with a response or an error, or runs a function after it, whose
    response, when it returns one, is sent in place of the server's. `script[(stage, op, n)]`
    does the same for the n-th call of `op` inside one stage, once `follow_stages` tells
    the server which stage runs: a call added to one stage does not shift another's.
    `lag` serves one subject's reads of one op from the state before the last write.
    `wrong` names what this server gets wrong: an op whose role gate is off, or one of
    the behaviours of `FAULTS`. `replays` makes an accept of an applied plan answer the
    stored outcomes, where the server refuses it with them. `served` holds the receipts:
    for each run that labelled a read, the versions of each key it was served, by
    content hash; `unlabelled` holds those of the reads that named no run, by key.
    `listing_receipts_late` answers of `run.revision_runs` lack the receipts of the run
    begun last, and the `listing_grades_late` answers after them lack its grade.

    `POST /mcp` answers `initialize` and routes a `tools/call` of `loom_op` or
    `loom_search` to the handler of the op it names, under the same role checks and
    the same script keys, and frames the answer as the MCP transport does: the result
    of `loom_search` carries the text of its memory hits. Such a call
    is in `calls` with its `tool` and its `session`, and each post is in `posts`.
    `script[(stage, "/mcp", n)]` replaces the n-th post of a stage, `initialize`
    included."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        # Each `POST /mcp`: its stage, session id, subject and JSON-RPC envelope.
        self.posts: list[dict[str, Any]] = []
        self.lacks_mcp = False
        self.script: dict[tuple[Any, ...], Any] = {}
        # The stage that runs, '' until `follow_stages` names one, and the collections
        # one `collection.list` page holds.
        self.stage = ""
        self.page = 500
        # The rows one `audit.list` page holds at most.
        self.audit_page = 500
        self.wrong: set[str] = set()
        self.replays = False
        self.lacks_ops: set[str] = set()
        self.lacks_fields: set[tuple[str, str]] = set()
        self.trace_log = False
        self.trace_late = 0
        self.served: dict[str, dict[str, dict[str, set[int]]]] = {}
        self.unlabelled: dict[str, dict[str, set[int]]] = {}
        self.receipts_late = 0
        self.listing_receipts_late = 0
        self.listing_grades_late = 0
        # The version of the shared copy each promotion wrote, in order.
        self.copies: list[int] = []
        # A promotion writes the copy, then its search document: this many searches of
        # the shared scope still read the search document of the promotion before.
        self.search_documents_late = 0
        # This many searches derive no dispute in time: their definition hits read `unknown`.
        self.marks_late = 0
        # This many searches that run the term leg answer without it: no governed hit
        # (the source row is an ordinary one) and `term_leg: "timed_out"`.
        self.legs_late = 0
        self.erasure: dict[str, Any] = {"status": "completed", "residue_count": 0}
        # The hash a review is recorded against in place of the one it names; '' for none.
        self.review_binds = ""
        tables = ("namespaces", "grants", "rows", "shared", "documents", "runs", "reports")
        # A collection by name, and the names of the deleted ones, which are never free.
        tables += ("collections", "deleted", "corrections", "stewardship", "history")
        # An allow of two definitions, by the namespace and the two keys in order.
        tables += ("allows",)
        self.state: dict[str, Any] = {name: {} for name in (*tables, "erasures")} | {"audit": []}
        self.before = copy.deepcopy(self.state)
        self.lagging: dict[tuple[str, str], list[Any]] = {}
        # Above 2^53 and not a double: a reader that holds it as a number rounds it.
        self.clock = 1796381474080645465
        self.issued = 0

    def lag(self, subject: str, op: str, reads: int) -> None:
        self.lagging[(subject, op)] = [self.before, reads]

    def ops(self, op: str, subject: str | None = None) -> list[dict[str, Any]]:
        return [c for c in self.calls if c["op"] == op and subject in (None, c["subject"])]

    def new_id(self) -> str:
        self.issued += 1
        return str(uuid.UUID(int=self.issued))

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if not request.headers["authorization"].startswith("Bearer "):
            # The client sends the userinfo of a base URL in place of its token.
            return coded(401, "AUTH_INVALID")
        who = claims_of(request)
        if request.url.path == "/v1/whoami":
            names = {"subject": who["sub"], "org": who["org"], "is_service_account": who["sa"]}
            return httpx.Response(200, json={"authenticated": True, **names})
        if request.url.path == MCP_PATH:
            return self.mcp(request, who)
        op = request.url.path.removeprefix("/v1/")
        request_id = request.headers["x-request-id"]
        call = {"op": op, "subject": who["sub"], "body": json.loads(request.content)}
        call.update(run=request.headers.get("x-loom-run-id", ""), request_id=request_id)
        call["stage"] = self.stage
        self.calls.append(call)
        scripted = self.scripted(op)
        if isinstance(scripted, Exception):
            raise scripted
        if isinstance(scripted, httpx.Response):
            return scripted
        status, body = self.answer(op, who, call)
        replaced = scripted(self) if callable(scripted) else None
        if isinstance(replaced, httpx.Response):
            return replaced
        return httpx.Response(status, json=body, headers={"X-Request-Id": request_id})

    def scripted(self, op: str) -> Any:
        """What the script holds for the call of `op` that was just recorded: the key
        of its stage first, then the key of the op alone."""
        staged = sum(1 for sent in self.ops(op) if sent["stage"] == self.stage)
        found = self.script.get((op, len(self.ops(op))))
        return self.script.get((self.stage, op, staged), found)

    # ---- the MCP endpoint --------------------------------------------------------------

    def mcp(self, request: httpx.Request, who: dict[str, Any]) -> httpx.Response:
        """One `POST /mcp`: `initialize`, or a `tools/call` routed to the op's handler."""
        envelope = json.loads(request.content)
        session = request.headers.get("mcp-session-id", "")
        post = {"stage": self.stage, "session": session, "subject": who["sub"]}
        self.posts.append({**post, "envelope": envelope})
        staged = sum(1 for sent in self.posts if sent["stage"] == self.stage)
        scripted = self.script.get((self.stage, MCP_PATH, staged))
        if isinstance(scripted, Exception):
            raise scripted
        if isinstance(scripted, httpx.Response):
            return scripted
        if self.lacks_mcp:
            return not_routed()
        params = envelope["params"]
        if envelope["method"] == "initialize":
            served = {"protocolVersion": params["protocolVersion"], "capabilities": {"tools": {}}}
            served["serverInfo"] = {"name": "loom", "version": "scripted"}
            return httpx.Response(
                200, json={"jsonrpc": "2.0", "id": envelope["id"], **{"result": served}}
            )
        assert envelope["method"] == "tools/call", envelope["method"]
        tool, arguments = params["name"], params["arguments"]
        assert tool in ("loom_op", "loom_search"), tool
        op = arguments["op"] if tool == "loom_op" else "search.query"
        call = {"op": op, "subject": who["sub"], "stage": self.stage, "request_id": ""}
        call["body"] = arguments["arguments"] if tool == "loom_op" else arguments
        # The server labels a session's search with the session's own run.
        call["run"] = session_run(who["sub"], session) if op == "search.query" else ""
        call.update(tool=tool, session=session)
        self.calls.append(call)
        scripted = self.scripted(op)
        if isinstance(scripted, Exception):
            raise scripted
        if isinstance(scripted, httpx.Response):
            return self.framed(envelope, scripted)
        status, body = self.answer(op, who, call)
        replaced = scripted(self) if callable(scripted) else None
        if isinstance(replaced, httpx.Response):
            return self.framed(envelope, replaced)
        return self.framed(envelope, httpx.Response(status, json=body))

    def framed(self, envelope: dict[str, Any], answer: httpx.Response) -> httpx.Response:
        """An op's HTTP answer as the MCP transport frames it: a 200 as a result without
        its empty values, a 4xx as a result with the error flag, its code and its
        status, a 404 that names no code as `UNKNOWN_OP`, and a 401 or a 5xx as a
        JSON-RPC error frame. An answer that is no JSON object, or is a frame already,
        is sent as it is."""
        try:
            body = answer.json()
        except ValueError:
            return answer
        if not isinstance(body, dict) or "jsonrpc" in body:
            return answer
        status = answer.status_code
        detail = body.get("detail") if isinstance(body.get("detail"), dict) else {}
        frame: dict[str, Any] = {"jsonrpc": "2.0", "id": envelope["id"]}
        searched = (envelope.get("params") or {}).get("name") == "loom_search"
        if status == 200 and searched and isinstance(body.get("memory"), dict):
            frame["result"] = self.search_result(body)
        elif status == 200:
            frame["result"] = tool_result(lean(body))
        elif status == 404 and not detail:
            frame["result"] = tool_result({"error": "no op", "code": "UNKNOWN_OP"}, error=True)
        elif status < 500 and status != 401:
            frame["result"] = tool_result({**detail, "status": status}, error=True)
        else:
            data = {**detail, "status": status}
            frame["error"] = {"code": -32000, "message": "tool execution failed", "data": data}
        return httpx.Response(200, json=frame)

    def search_result(self, body: dict[str, Any]) -> dict[str, Any]:
        """The result of `loom_search`: the answer without its empty values as
        structured content, and the text of its memory hits as the server prints it,
        one line a hit with its step, the lead of a hit that is another hit's claim,
        and under a hit one item per other claim that is no hit."""
        wrong = self.wrong
        hits = copy.deepcopy(body["memory"].get("results") or [])
        for hit in hits if "an MCP search serves another guidance" in wrong else []:
            if "use_guidance" in hit:
                hit["use_guidance"]["next_step"] = "inspect_only"
        disputes = [
            (hit["memory_key"], (hit.get("use_guidance") or {}).get("definition_dispute"))
            for hit in hits
        ]
        placed = place_dispute_items(disputes)
        lines = [f"loom_search: {len(hits)} memory hits.", "", "Memory hits:"]
        for hit, lead, claims in zip(hits, *placed, strict=True):
            step = (hit.get("use_guidance") or {}).get("next_step")
            text = f"{lead} " * bool(lead) + hit["content_excerpt"][:200]
            lines.append(
                f"  - [{hit['memory_key']}] (ns=-) {text}" + f" [use: {step}]" * bool(step)
            )
            lines += [f"      {dispute_item_line(c, body_chars=200, read=False)}" for c in claims]
        if "the MCP text names a high row" in wrong:
            rows = self.state["rows"].values()
            lines += [f"  - [{r['memory_key']}]" for r in rows if r.get("sensitivity") == "high"]
        for hit in hits if "an MCP hit carries no guidance" in wrong else []:
            hit.pop("use_guidance", None)
        structured = lean({**body, "memory": {**body["memory"], "results": hits}})
        text = [{"type": "text", "text": "\n".join(lines)}]
        return {"content": text, "structuredContent": structured}

    def role(self, who: dict[str, Any], namespace: str) -> int:
        flat = namespace in who["namespaces"] and not who.get("ns_roles")
        held = max((RANK.get(role, 0) for role in who["roles"]), default=0) if flat else 0
        granted = self.state["grants"].get(namespace, {}).get(who["sub"], "")
        return max(held, RANK.get(granted, 0))

    def answer(self, op: str, who: dict[str, Any], call: dict[str, Any]) -> Any:
        handler = getattr(self, "on_" + op.replace(".", "_"), None)
        if op in self.lacks_ops or handler is None:
            return 404, {"detail": "Not Found"}
        needed = OPERATIONS_BY_NAME[op].required_role
        gated = op not in UNGATED and op not in self.wrong
        if gated and self.role(who, call["body"].get("namespace", "")) < needed:
            return 403, refusal("AUTH_INSUFFICIENT")
        lagging = self.lagging.get((who["sub"], op))
        if lagging and lagging[1] > 0:
            lagging[1] -= 1
            live, self.state = self.state, lagging[0]
            try:
                return handler(who, call["body"], call)
            finally:
                self.state = live
        if op not in READS:
            self.before = copy.deepcopy(self.state)
        return handler(who, call["body"], call)

    # ---- the registry ----------------------------------------------------------------

    def on_ops_capabilities(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        ops = []
        for name, op in OPERATIONS_BY_NAME.items():
            fields = [f for f in op.input_model.model_fields if (name, f) not in self.lacks_fields]
            if name not in self.lacks_ops:
                ops.append({"name": name, "request_fields": fields})
        return 200, {"ops": ops, "build_commit": "scripted", "schema_version": "1"}

    def on_namespace_get(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        found = self.state["namespaces"].get(body["namespace"])
        return 200, {"found": found is not None, **(found or {})}

    def on_grants_list(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        grants = self.state["grants"].get(body["namespace"], {})
        return 200, {"rows": [{"subject": s, "role": r} for s, r in grants.items()]}

    def on_namespace_list_mine(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        held = self.state["grants"].items()
        granted = {ns: by[who["sub"]] for ns, by in held if who["sub"] in by}
        rows = [{"namespace": ns, "role": role} for ns, role in granted.items()]
        rows += [{"namespace": ns, "role": "jwt"} for ns in who["namespaces"] if ns not in granted]
        return 200, {"rows": rows}

    def in_use(self, namespace: str) -> bool:
        """A name is in use once it is registered, holds a grant, or any earlier request
        named it: the server keeps a row for a read that ran over its latency budget,
        and here every request does."""
        named = [c for c in self.calls[:-1] if c["body"].get("namespace") == namespace]
        state = self.state
        return bool(namespace in state["namespaces"] or state["grants"].get(namespace) or named)

    def on_namespace_register(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """A registration replaces the stored tags and keeps the stored review policy
        unless it names one."""
        namespace, wrong = body["namespace"], self.wrong
        admitted = WRITER_SETS_POLICY in wrong and "review_policy" in body
        below = self.role(who, namespace) < RANK["admin"]
        if self.in_use(namespace) and below and not admitted:
            return 403, refusal("AUTH_INSUFFICIENT")
        held = self.state["namespaces"].get(namespace) or {}
        policy = body.get("review_policy")
        kept = {name: body[name] for name in ("tags", "kind", "owner_email", "description")}
        if policy is not None and POLICY_SET_DROPS_TAGS in wrong:
            kept["tags"] = []
        kept["review_policy"] = held.get("review_policy", "off") if policy is None else policy
        self.state["namespaces"][namespace] = kept
        self.state["grants"].setdefault(namespace, {})[who["sub"]] = "admin"
        return 200, {"namespace": namespace, "review_policy": kept["review_policy"]}

    # ---- memory ----------------------------------------------------------------------

    def row(self, body: Any, agent: str | None = None) -> Any:
        key = "|".join((body["namespace"], agent or body["agent"], body["memory_key"]))
        return self.state["rows"].get(key)

    def write(self, who: Any, body: Any, value: Any, **more: Any) -> dict[str, Any]:
        self.clock += 1001
        text = json.dumps(value, sort_keys=True).encode()
        row = {"memory_key": body["memory_key"], "value": value, "version": self.clock}
        row.update(content_sha256=sha256(text).hexdigest(), actor=actor(who), status="active")
        row.update({"memory_type": "semantic", "source_resource_id": "", "agent": body["agent"]})
        row.update(source_class="agent", source_trace="")
        row.update(more)
        key = "|".join((body["namespace"], body["agent"], body["memory_key"]))
        # A key keeps its row's id through every version.
        held = self.state["rows"].get(key)
        row["memory_id"] = held["memory_id"] if held else self.new_id()
        self.state["rows"][key] = row
        self.versioned(key, row)
        # A memory write leaves its own audit row, which names the writer as kind and
        # subject and no request, and holds the key, the row's id and the hash.
        wrote = {name: row[name] for name in ("memory_key", "memory_id", "content_sha256")}
        self.audit_row("memory.set", body["namespace"], actor(who), request_id="", **wrote)
        return row

    def versioned(self, key: str, row: dict[str, Any]) -> None:
        """Add the version `row` holds to the history of its key."""
        names = ("memory_id", "version", "content_sha256", "source_trace")
        version = {name: row[name] for name in names} | {"version_text": str(row["version"])}
        self.state["history"].setdefault(key, []).append(version)

    def stale(self, what: str, held: str) -> tuple[int, Any] | None:
        """The 409 for a call that names a hash the row does not hold; None when this
        server accepts it. `held` is the hash the refusal names."""
        if what in self.wrong:
            return None
        named = "0" * 64 if what + " names another hash" in self.wrong else held
        return 409, refusal("PRECONDITION_FAILED", current_sha256=named)

    def under_review(self, who: Any, body: Any) -> bool:
        """Whether the namespace's review policy decides what a write stores: a write
        without `proposed` by a service account to the rows the whole namespace is
        served, those of no user and no session, under a stored `independent`."""
        stored = self.state["namespaces"].get(body["namespace"]) or {}
        on = stored.get("review_policy") == "independent" and POLICY_HOLDS_NOTHING not in self.wrong
        covered = who["sa"] or POLICY_HOLDS_A_PERSON in self.wrong
        shared = (body.get("user_id") or "-", body.get("session_id") or "-") == ("-", "-")
        return on and covered and shared and not body.get("proposed")

    def holds_fact(self, body: Any) -> bool:
        """Whether the key holds an accepted fact under any identity of the namespace."""
        rows = self.state["rows"].items()
        held = [row for key, row in rows if key.startswith(body["namespace"] + "|")]
        return any((r["memory_key"], r["status"]) == (body["memory_key"], "active") for r in held)

    def on_memory_set(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        current, match = self.row(body), body.get("if_match_sha256")
        held = current["content_sha256"] if current else "absent"
        refused = self.stale("stale write", held if current else "") if match else None
        if refused and match != held:
            return refused
        # Under the review policy a covered write over a key that holds a fact is
        # refused, after the precondition, and any other is stored as a proposal.
        review = self.under_review(who, body)
        if review and self.holds_fact(body):
            if WRITE_OVER_FACT_LANDS not in self.wrong:
                return 409, refusal("KEY_HOLDS_FACT")
            review = False
        proposed = (body.get("proposed") or review) and "proposals are active" not in self.wrong
        row = self.write(
            who,
            body,
            body["value"],
            status="proposed" if proposed else "active",
            memory_type=body.get("memory_type") or "semantic",
            source_resource_id=body.get("source_resource_id") or "",
            sensitivity=body.get("sensitivity") or "",
        )
        wrote = {name: row[name] for name in ("memory_key", "content_sha256", "status")}
        if review and proposed and HELD_WRITE_SAYS_NOTHING not in self.wrong:
            wrote["advisories"] = [REVIEW_REQUIRED]
        return 200, wrote

    def receipt(self, call: Any, row: dict[str, Any]) -> None:
        """Keep the revision of the stored row a read labelled with a run served. A
        lagging read leaves its receipt too, so receipts are no part of the state a lag
        replays."""
        version, over_mcp = row["version"], bool(call.get("tool"))
        if not call["run"]:
            # A read that names no run leaves its receipt under no run.
            held = self.unlabelled.setdefault(row["memory_key"], {})
            held.setdefault(row["content_sha256"], set()).add(version)
            return
        if over_mcp and "an MCP search writes no receipt" in self.wrong:
            return
        if over_mcp and "an MCP search is served the copy before" in self.wrong:
            version = self.copies[-2]
        held = self.served.setdefault(call["run"], {}).setdefault(row["memory_key"], {})
        held.setdefault(row["content_sha256"], set()).add(version)

    def on_memory_get(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        row = self.row(body)
        if row is None:
            return 200, {"found": False}
        self.receipt(call, row)
        # As the server answers: the row's fields, and not the key the request named.
        served = {name: value for name, value in row.items() if name != "memory_key"}
        return 200, {"found": True, **served, "version_text": str(row["version"])}

    def on_memory_history(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """Every version written of the row a body names, the newest first."""
        key = "|".join((body["namespace"], body["agent"], body["memory_key"]))
        rows = self.state["history"].get(key, [])
        return 200, {"rows": copy.deepcopy(rows[::-1]), "next_cursor": None}

    def on_memory_promote(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        row = self.row(body)
        refused = self.stale("stale approval", row["content_sha256"])
        if refused and body["approved_sha256"] != row["content_sha256"]:
            return refused
        event = self.promote(who, body)
        self.audited("memory.promote", who, call)
        return 200, {"promotion_event": event}

    def promote(self, who: Any, body: Any) -> str:
        """Write the shared copy of the row a body names and return the promotion's event."""
        row = self.row(body)
        shared = {name: row[name] for name in ("memory_key", "value", "content_sha256")}
        shared.update(promoted_by=actor(who), rationale=body["rationale"], mechanism="review")
        shared.update(promotion_event=self.new_id(), namespace=body["namespace"])
        # A promotion writes a new copy, at a version of its own.
        self.clock += 1001
        self.copies.append(self.clock)
        shared["version"] = self.clock
        self.state["shared"][body["namespace"] + "|" + body["memory_key"]] = shared
        return str(shared["promotion_event"])

    def governed(self, shared: dict[str, Any]) -> bool:
        """A definition is governed while its source row holds the approved text."""
        source = {"namespace": shared["namespace"], "memory_key": shared["memory_key"]}
        row = self.row(source, agent="-")
        if "a reviewed definition lapses" in self.wrong:
            return False
        return row is not None and row["content_sha256"] == shared["content_sha256"]

    def on_memory_definitions_list(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        listed = []
        for shared in self.state["shared"].values():
            if shared["namespace"] == body["namespace"]:
                governed = self.governed(shared)
                verdict = ("governed", "") if governed else ("lapsed", "changed")
                names = {"memory_key": shared["memory_key"], "verdict": verdict[0]}
                listed.append({**names, "lapse_reason": verdict[1]})
        return 200, {"definitions": listed}

    # ---- disputes ----------------------------------------------------------------------

    def definitions(self, namespace: str) -> list[dict[str, Any]]:
        """The live definitions saved for the whole namespace under a `definition/` key."""
        rows = self.state["rows"].items()
        held = [row for key, row in rows if key.startswith(f"{namespace}|-|definition/")]
        return [r for r in held if (r["memory_type"], r["status"]) == ("definition", "active")]

    def apart(self, first: dict[str, Any], second: dict[str, Any]) -> bool:
        """Whether two definitions declare different values of one `applies_to` key."""
        one, other = (row["value"].get("applies_to") or {} for row in (first, second))
        differ = any(folded(one[key]) != folded(other[key]) for key in one.keys() & other.keys())
        return differ and "applies_to separates nothing" not in self.wrong

    def dispute(self, namespace: str, keys: tuple[str, ...], names: list[str]) -> dict[str, Any]:
        """One dispute as the read serves it: its claims by key, the allows recorded for
        two of them, and its state. An allow is current while both rows hold the hashes
        it named."""
        rows = [self.row({"namespace": namespace, "memory_key": key}, agent="-") for key in keys]
        exceptions, states = [], []
        for number, first in enumerate(rows):
            for second in rows[number + 1 :]:
                if first["value"].get("body") == second["value"].get("body"):
                    continue
                pair = (first["memory_key"], second["memory_key"])
                held = self.state["allows"].get("|".join((namespace, *pair)))
                hashes = [first["content_sha256"], second["content_sha256"]]
                current = held is not None and (
                    held["sha256"] == hashes or "an allow survives an edit" in self.wrong
                )
                if held is not None:
                    shown = {name: held[name] for name in ("allowed_at", "allowed_by", "reason")}
                    shown.update(memory_key_a=pair[0], memory_key_b=pair[1], current=current)
                    exceptions.append(shown)
                apart = self.apart(first, second)
                states.append("alternatives" if apart else "allowed" if current else "suspected")
        state = next(s for s in ("suspected", "allowed", "alternatives") if s in states)
        claims = []
        for row in rows:
            value = row["value"]
            fields = ("memory_key", "memory_id", "version", "content_sha256", "actor")
            claim = {name: row[name] for name in (*fields, "source_class", "source_resource_id")}
            claim.update(term=value["term"], aliases=value.get("aliases", []))
            claim.update(body=value.get("body"), applies_to=value.get("applies_to", {}))
            claims.append({**claim, "reports": [], "reports_incomplete": False})
        if state == "allowed" and "an allowed claim lists another hash" in self.wrong:
            claims[0]["content_sha256"] = "0" * 64
        served = {"names": names, "claims": claims, "state": state, "exceptions": exceptions}
        return {**served, "confirmations": []}

    def on_memory_definitions_disputes(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """The names two or more compared definitions hold with different texts, or the
        one that holds `term`. A row labelled `high` is not compared: it adds one to
        `skipped` and nothing else."""
        wrong, rows = self.wrong, self.definitions(body["namespace"])
        high = [row for row in rows if row.get("sensitivity") == "high"]
        compared = rows if "a high row is compared" in wrong else [r for r in rows if r not in high]
        by_name: dict[str, list[dict[str, Any]]] = {}
        for row in compared:
            value = row["value"]
            for name in {folded(text) for text in (value["term"], *value.get("aliases", []))}:
                by_name.setdefault(name, []).append(row)
        groups: dict[tuple[str, ...], list[str]] = {}
        for name, held in by_name.items():
            if "a dispute keeps the newer claim alone" in wrong:
                held = [max(held, key=lambda row: row["version"])]
            if len({json.dumps(row["value"].get("body")) for row in held}) > 1:
                groups.setdefault(tuple(sorted(r["memory_key"] for r in held)), []).append(name)
        term = folded(body["term"]) if body.get("term") else None
        disputes = [
            self.dispute(body["namespace"], keys, sorted(names))
            for keys, names in groups.items()
            if term is None or term in names
        ]
        if disputes and call.get("tool") and "an MCP read lists another hash" in wrong:
            disputes[0]["claims"][0]["content_sha256"] = "0" * 64
        skipped = len(rows) - len(compared)
        skipped *= 0 if "a high row is not counted" in wrong else 1
        skipped *= 2 if "a high row is counted twice" in wrong else 1
        counted = len(compared) + (len(high) if "a high row is compared too" in wrong else 0)
        answer = {"disputes": disputes, "compared": counted, "skipped": skipped, "capped": False}
        answer.update(unread_names=[], reports_unread=False)
        for what, field in (("key", "memory_key"), ("hash", "content_sha256"), ("words", "value")):
            if f"a skipped row's {what} is served" in wrong:
                answer["skipped_rows"] = [{field: row[field]} for row in high]
        return 200, answer

    def guidance(self, namespace: str, key: str) -> dict[str, Any] | None:
        """The use guidance of a search hit of the definition `key`, derived from the
        state the dispute read answers from: the other compared definitions that hold
        one of its names with another text, never a row labelled `high`, and the state
        of their dispute with the allows recorded for it. None for a key that is in no
        dispute."""
        wrong = self.wrong
        rows = self.definitions(namespace)
        if "a high row is a claim of a hit" not in wrong:
            rows = [row for row in rows if row.get("sensitivity") != "high"]

        def held(row: dict[str, Any]) -> set[str]:
            value = row["value"]
            return {folded(text) for text in (value["term"], *value.get("aliases", []))}

        mine = next((row for row in rows if row["memory_key"] == key), None)
        others = [
            row
            for row in rows
            if mine is not None
            and row is not mine
            and held(row) & held(mine)
            and row["value"].get("body") != mine["value"].get("body")
        ]
        if mine is None or not others:
            return None
        claimed = [mine, *others]
        names = sorted(set().union(*(held(row) for row in claimed)))
        served = self.dispute(namespace, tuple(sorted(r["memory_key"] for r in claimed)), names)
        state = served["state"]
        if served["exceptions"] and "a hit stays allowed after an edit" in wrong:
            state = "allowed"
        if "a hit stays unresolved after an allow" in wrong:
            state = "suspected"
        fields = ("memory_key", "memory_id", "version", "content_sha256", "actor", "term")
        listed = [
            {name: claim[name] for name in (*fields, "applies_to", "body")}
            for claim in served["claims"]
            if claim["memory_key"] != key
        ]
        if "a hit's other claim holds a stale hash" in wrong:
            first = self.state["history"][f"{namespace}|-|{listed[0]['memory_key']}"][0]
            listed[0]["content_sha256"] = first["content_sha256"]
        changed = {"memory_key": "definition/another", "version": 1, "applies_to": {"team": "Any"}}
        for name, other in changed.items():
            if f"a hit's other claim holds another {name}" in wrong:
                listed[0][name] = other
        if "a hit leaves the other claim out" in wrong:
            listed = []
        unresolved = state == "suspected" and "a suspected hit reads none" not in wrong
        detail = {"state": state, "names": names, "others": listed, "incomplete": False}
        detail["applies_to"] = mine["value"].get("applies_to", {})
        guidance: dict[str, Any] = {
            "next_step": "clarify_dispute" if unresolved else "validate_lead",
            "reasons": ["dispute_unresolved"] if unresolved else ["no_attestation"],
            "dispute": "unresolved" if unresolved else "none",
        }
        if "a hit carries no dispute object" not in wrong:
            guidance["definition_dispute"] = detail
        return guidance

    def on_conflicts_resolve(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """An allow of two definitions: an administrator's, of two rows of the namespace,
        by the content hash of each as it reads now and with a reason. It changes no
        row. A caller who does not administer the namespace is answered as for an
        unknown memory."""
        assert body["decision"] == "allow" and body.get("peer_id"), body
        namespace = body["namespace"]
        rows = [self.row_by_id(namespace, body[name]) for name in ("memory_id", "peer_id")]
        admin = self.role(who, namespace) >= RANK["admin"]
        if not (admin or "a writer's allow is recorded" in self.wrong) or None in rows:
            return 200, {"resolved": False, "decision": "allow", "affected_memory_ids": []}
        if not body.get("reason"):
            return 422, refusal("VALIDATION_FAILED")
        held = [row["content_sha256"] for row in rows]
        if [body.get("approved_sha256"), body.get("peer_approved_sha256")] != held:
            current = {"current_sha256": held[0], "peer_current_sha256": held[1]}
            return 409, refusal("PRECONDITION_FAILED", **current)
        first, second = sorted(rows, key=lambda row: row["memory_key"])
        if "an allow is recorded for another pair" in self.wrong:
            others = [r for r in self.definitions(namespace) if r not in rows]
            first, second = sorted((first, others[0]), key=lambda row: row["memory_key"])
        self.clock += 1001
        allow = {"sha256": [first["content_sha256"], second["content_sha256"]]}
        allow.update(allowed_at=self.now().isoformat(), allowed_by=actor(who))
        allow["reason"] = body["reason"][:512]
        self.state["allows"]["|".join((namespace, first["memory_key"], second["memory_key"]))] = (
            allow
        )
        self.audited("conflicts.resolve", who, call)
        done = {"resolved": True, "decision": "allow", "affected_memory_ids": []}
        return 200, {**done, "resolved_at": allow["allowed_at"], "total": None, "ignored_args": []}

    def on_memory_lineage(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        # A row that no promotion names answers with these fields empty.
        shared = self.state["shared"].get(body["namespace"] + "|" + body["memory_key"], {})
        names = ("promoted_by", "rationale", "promotion_event", "mechanism")
        return 200, {name: shared.get(name, "") for name in names}

    def on_memory_search(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        if body.get("scope") == "shared" and body.get("min_body_chars"):
            # A body floor turns the term leg off: the hit is the copy's search document,
            # which a promotion writes at the copy's version. Its text is the copy's, and
            # the answer holds its version as a number.
            late = self.search_documents_late > 0
            self.search_documents_late -= int(late)
            if late and len(self.copies) < 2:
                # The first promotion's search document is not written yet.
                return 200, {"results": [], "term_leg": "off"}
            copies = self.state["shared"].values()
            hits = [
                {
                    "memory_key": shared["memory_key"],
                    "agent": "_shared",
                    "version": self.copies[-2] if late else shared["version"],
                    "content_excerpt": json.dumps(shared["value"]),
                }
                for shared in copies
                if shared["namespace"] == body["namespace"]
            ]
            return 200, {"results": hits, "term_leg": "off"}
        query = body["query"].lower()
        hits: list[dict[str, Any]] = []
        # The stored row each hit's text came from: a governed hit's is the shared copy.
        read: list[dict[str, Any]] = []
        withheld = self.legs_late > 0
        self.legs_late -= int(withheld)
        for shared in self.state["shared"].values() if not withheld else []:
            names = [shared["value"]["term"], *shared["value"]["aliases"]]
            named = any(re.search(rf"\b{re.escape(name.lower())}\b", query) for name in names)
            governed = self.governed(shared)
            if shared["namespace"] == body["namespace"] and named and governed:
                text = json.dumps(shared["value"])
                hit = {"memory_key": shared["memory_key"], "governed": True, "agent": "_shared"}
                hits.append({**hit, "version": 0, "content_excerpt": text})
                source = {"namespace": shared["namespace"], "memory_key": shared["memory_key"]}
                misfiled = "a governed hit's receipt names the source row" in self.wrong
                read.append(self.row(source, agent="-") if misfiled else shared)
        served = {hit["memory_key"] for hit in hits}
        words = set(re.findall(r"[a-z]+", query))
        statuses = {"active", "proposed"} if "search serves proposals" in self.wrong else {"active"}
        hidden = {"reflection"}
        for key, row in self.state["rows"].items():
            text = json.dumps(row["value"])
            ordinary = row["status"] in statuses and row["memory_type"] not in hidden
            # A row labelled `high` is served by no search.
            if row.get("sensitivity") == "high" and "a high row is a hit" not in self.wrong:
                continue
            if not key.startswith(body["namespace"] + "|") or row["memory_key"] in served:
                continue
            if ordinary and words & set(re.findall(r"[a-z]+", text.lower())):
                hit = {"memory_key": row["memory_key"], "agent": row["agent"]}
                hits.append({**hit, "version": row["version"], "content_excerpt": text})
                read.append(row)
        # A hit's dispute is derived under a deadline: a late one reads `unknown`.
        late = self.marks_late > 0
        self.marks_late -= int(late)
        for hit in hits:
            guidance = self.guidance(body["namespace"], hit["memory_key"])
            if guidance is not None:
                hit["use_guidance"] = UNMARKED if late else guidance
        for stored in read if "a search writes no receipt" not in self.wrong else []:
            self.receipt(call, stored)
        if call["run"] in self.state["runs"]:
            self.state["runs"][call["run"]]["searched"] += [hit["memory_key"] for hit in hits]
        leg = "timed_out" if withheld or "the term leg times out" in self.wrong else "complete"
        return 200, {"results": hits, "term_leg": leg}

    def on_search_query(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """The search across sources, of this namespace: its memory section is the
        memory search's, each hit without a version, and the other sections are empty."""
        assert body["namespace_scope"] == "this", body
        asked = {"query": body["query"], "namespace": body["namespace"]}
        _, found = self.on_memory_search(who, asked, call)
        hits = [{k: v for k, v in hit.items() if k != "version"} for hit in found["results"]]
        if "search.query serves another guidance" in self.wrong:
            for hit in hits:
                if "use_guidance" in hit:
                    hit["use_guidance"] = {**hit["use_guidance"], "reasons": ["dispute_unknown"]}
        memory = {"results": hits, "term_leg": found["term_leg"]}
        empty = {name: {"results": []} for name in ("knowledge", "conversations")}
        return 200, {"memory": memory, **empty, "profile": None}

    def on_memory_proposals(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        rows = self.state["rows"].items()
        listed = [r for k, r in rows if k.startswith(body["namespace"] + "|")]
        if "proposals are not listed" in self.wrong:
            listed = []
        return 200, {"proposals": [row for row in listed if row["status"] == "proposed"]}

    def on_memory_proposal_decide(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        accept = body["decision"] == "accept"
        if accept and who["sa"]:
            # A person accepts a proposal: the role alone does not admit a service account.
            return 403, refusal("AUTH_INSUFFICIENT")
        admitted = "memory.proposal_decide" in self.wrong
        if not admitted and self.role(who, body["namespace"]) < RANK["admin"]:
            # No namespace here is a writer's own, where it would decide its captures.
            return 403, refusal("AUTH_INSUFFICIENT")
        results = []
        for key, row in self.state["rows"].items():
            name = row["memory_key"]
            if not key.startswith(body["namespace"] + "|") or name not in body["memory_keys"]:
                continue
            # A decision names the hash of the text its reviewer read, and the reviewer
            # who accepts is not the proposer: the team namespace here requires
            # independent review. A key it does not decide keeps its status.
            named = body.get("approved_sha256", {}).get(name) == row["content_sha256"]
            own = row["actor"] == actor(who) and "a proposer accepts" not in self.wrong
            decided = row["status"] == "proposed" and named and not (accept and own)
            if decided:
                row["status"] = "active" if accept else "rejected"
            reason = "" if decided else "refused"
            result = {"memory_key": name, "decided": decided, "status": row["status"]}
            results.append({**result, "reason": reason})
        self.audited("memory.proposal_decide", who, call)
        return 200, {"decided": sum(result["decided"] for result in results), "results": results}

    def on_memory_provenance(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        row = self.row(body)
        names = ("source_resource_id", "source_class", "source_trace")
        return 200, {"found": True, **{name: row[name] for name in names}}

    def on_procedure_add(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        key = "procedure_" + re.sub(r"[^a-z0-9]+", "_", body["name"].lower()).strip("_")
        value = {name: body[name] for name in ("name", "situation", "steps")}
        self.write(who, {**body, "memory_key": key}, value, memory_type="procedural")
        return 200, {"memory_key": key}

    # ---- documents, runs, audit and erasure -------------------------------------------

    def on_knowledge_upsert(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """A first publication is revision 1; an edit of the address is the next
        revision, under an id of its own."""
        key = body["namespace"] + "|" + body["source_uri"]
        revision = self.state["documents"].get(key, {}).get("revision", 0) + 1
        document = {"doc_id": self.new_id(), "revision": revision, "content": body["content"]}
        self.state["documents"][key] = document
        return 200, {"doc_id": document["doc_id"]}

    def on_knowledge_get(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        found = self.state["documents"].get(body["namespace"] + "|" + body["source_uri"])
        return 200, {"found": found is not None, **(found or {})}

    # ---- collections -------------------------------------------------------------------

    def on_collection_create(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        name = body["namespace"]
        held = self.state["collections"].get(name)
        if name in self.state["deleted"] or (held and held["creator"] != who["sub"]):
            return 409, refusal("COLLECTION_NAME_TAKEN")
        if held is None:
            # The creator becomes its admin; no other token reaches it without a grant.
            kept = {"creator": who["sub"], "description": body.get("description", "")}
            self.state["collections"][name] = kept
            self.state["grants"].setdefault(name, {})[who["sub"]] = "admin"
        # The caller's own collection by that name answers `created: false`.
        return 200, {"namespace": name, "parent": "", "created": held is None, "title": ""}

    def on_collection_list(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """The collections the caller's grants reach, by name, one page at a time."""
        after = body.get("cursor") or ""
        names = sorted(n for n in self.state["collections"] if n > after and self.role(who, n))
        page = names[: self.page]
        roles = {rank: role for role, rank in RANK.items()}
        entries = [
            {
                "namespace": name,
                "parent": "",
                "personal": False,
                "role": roles[self.role(who, name)],
                "description": self.state["collections"][name]["description"],
                "title": "",
            }
            for name in page
        ]
        more = len(names) > len(page)
        return 200, {"collections": entries, "next_cursor": page[-1] if more else None}

    def on_collection_delete(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """The erasure of what the collection held runs inside the request; the name
        then leaves the list and is never free again."""
        name = body["namespace"]
        kept = self.state["documents"].items()
        self.state["documents"] = {k: v for k, v in kept if not k.startswith(name + "|")}
        del self.state["collections"][name], self.state["grants"][name]
        self.state["deleted"][name] = True
        erasure_id = self.new_id()
        self.state["erasures"][erasure_id] = {"namespace": name, **self.erasure}
        answer = {"erasure_id": erasure_id, "erasure_status": self.erasure["status"]}
        return 200, {"namespace": name, "deleted": True, **answer}

    def on_grants_create(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        self.state["grants"].setdefault(body["namespace"], {})[body["subject"]] = body["role"]
        return 200, {name: body[name] for name in ("org", "namespace", "subject", "role")}

    def on_grants_revoke(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """The subject's grant on the namespace goes; `revoked` says whether it held one."""
        held = self.state["grants"].get(body["namespace"], {}).pop(body["subject"], None)
        at = "2000-01-01T00:00:00Z" if held else None
        return 200, {"revoked": held is not None, "revoked_at": at}

    # ---- reports -----------------------------------------------------------------------

    def cited(self, namespace: str, ref: str) -> bool:
        """Whether a reference names a run of the namespace or a reflection it holds."""
        kind, _, ident = ref.partition(":")
        if kind == "run":
            return self.state["runs"].get(ident, {}).get("namespace") == namespace
        rows = self.state["rows"].items()
        held = any(k.startswith(namespace + "|") and r["memory_key"] == ref for k, r in rows)
        return kind == "reflection" and held

    def on_knowledge_reports_submit(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        basis = [body[name] for name in ("namespace", "kind", "target_key", "problem")]
        twice = "a second submit files a second report" in self.wrong
        if twice:
            # A call over MCP holds no request id: its place among the calls names it.
            basis.append(call["request_id"] or str(len(self.calls)))
        report_id = sha256(json.dumps([who["sub"], *basis]).encode()).hexdigest()[:32]
        reports = self.state["reports"]
        related = [i for i in dict.fromkeys(body.get("related") or []) if i]
        if related and ANSWERS_THE_RELATED_ID in self.wrong:
            report_id = related[0]
        if report_id not in reports:
            # A first filing names the row as `memory.get` serves it now, and references
            # its reporter reads.
            row = self.row({**body, "memory_key": body["target_key"]})
            if row is None:
                return 404, refusal("RESOURCE_NOT_FOUND")
            read = (int(body["target_version"]), body["target_sha256"])
            # The server that files a repeat as a new report also checks no revision.
            if read != (row["version"], row["content_sha256"]) and not twice:
                return 409, refusal("PRECONDITION_FAILED")
            # The body's `run_id` is cited too, unless it names no run.
            run = named(body["run_id"])
            refs = [*body["evidence"], *([f"run:{run}"] if run else [])]
            if not all(self.cited(body["namespace"], ref) for ref in refs):
                return 422, refusal("VALIDATION_FAILED")
            # A related report is one its filer reads: a missing one and one the filer
            # may not read are refused alike.
            if not all(self.reads_report(who, body["namespace"], i) for i in related):
                return 422, refusal("VALIDATION_FAILED")
            report = {"report_id": report_id, "version": 1, "state": "open", "kind": body["kind"]}
            report.update({name: body[name] for name in ("namespace", "agent", "problem")})
            report.update(target_kind=body["target_kind"], target_key=body["target_key"])
            report.update(target_version=row["version"], evidence=list(body["evidence"]))
            report.update(target_sha256=row["content_sha256"], run_id=run)
            report.update(related=[] if DROPS_THE_LINK in self.wrong else related)
            report.update(reporter=who["sub"], assignee="", resolution_revision="")
            reports[report_id] = report
            for linked in related:
                self.misrelate(reports[linked], report)
        held = reports[report_id]
        return 200, {name: held[name] for name in ("report_id", "state", "version")}

    def reads_report(self, who: Any, namespace: str, report_id: str) -> bool:
        """Whether the caller reads the report: its reporter, or an administrator of
        the namespace that holds it."""
        held = self.state["reports"].get(report_id)
        if held is None or held["namespace"] != namespace:
            return False
        return held["reporter"] == who["sub"] or self.role(who, namespace) >= RANK["admin"]

    def misrelate(self, linked: dict[str, Any], report: dict[str, Any]) -> None:
        """What this server gets wrong of the report `linked` when `report` names it as
        related: a link is written on the new report alone."""
        if REOPENS_THE_RELATED in self.wrong:
            linked.update(state="open", version=linked["version"] + 1)
        if ADDS_EVIDENCE_TO_THE_RELATED in self.wrong:
            linked["evidence"] = [*linked["evidence"], *report["evidence"]]
        if RESOLVES_THE_RELATED_AGAIN in self.wrong:
            # The revision the related report was about, which resolves nothing.
            linked["resolution_revision"] = str(linked["target_version"])

    def reported(self, report: dict[str, Any]) -> Any:
        """The row a report is about, as it is now."""
        key = {"namespace": report["namespace"], "memory_key": report["target_key"]}
        return self.row(key, agent=report["agent"])

    def unresolved(self, report: dict[str, Any], revision: str) -> str:
        """Why `revision` resolves no report, '' when it does. A resolution names the
        revision readers are served now, which is newer than the reported one and whose
        text the shared copy at its key holds."""
        row = self.reported(report)
        copy = self.state["shared"].get(report["namespace"] + "|" + report["target_key"])
        if row["version"] <= report["target_version"]:
            return "" if "a resolve needs no newer revision" in self.wrong else "not_newer"
        if int(revision) != row["version"]:
            return "not_served_revision"
        if copy is not None and copy["content_sha256"] != row["content_sha256"]:
            return "awaits_promotion"
        return ""

    def on_knowledge_reports_get(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        held = self.state["reports"].get(body["report_id"])
        # A report is read by its reporter and by the namespace's administrators.
        if held is None or not self.reads_report(who, body["namespace"], body["report_id"]):
            return 200, {"found": False}
        row = self.reported(held)
        unserved = ("namespace", "agent", "target_sha256")
        shown = {name: value for name, value in held.items() if name not in unserved}
        # A related report is served only while the caller reads it.
        readable = [i for i in held["related"] if self.reads_report(who, body["namespace"], i)]
        shown["related"] = readable
        shown["target_version_text"] = str(held["target_version"])
        shown["target_changed"] = row is None or row["version"] != held["target_version"]
        return 200, {"found": True, "report": shown}

    def on_knowledge_reports_list(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """The namespace's reports, about one target when the body names one and filed
        by `reporter` when it names one: all of them for an administrator, the caller's
        own for anyone else, and at most `limit`."""
        every = self.role(who, body["namespace"]) >= RANK["admin"]
        filters = ("target_kind", "target_key", "reporter")
        about = {name: body[name] for name in filters if body.get(name)}
        listed = []
        for held in self.state["reports"].values():
            if held["namespace"] != body["namespace"]:
                continue
            if any(held[name] != value for name, value in about.items()):
                continue
            if every or held["reporter"] == who["sub"]:
                names = ("report_id", "state", "kind", "target_key", "reporter", "version")
                listed.append({name: held[name] for name in names})
        limit = int(body.get("limit") or 50)
        return 200, {"reports": listed[:limit], "truncated": len(listed) > limit}

    def on_knowledge_reports_update(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        held = self.state["reports"].get(body["report_id"])
        if held is None or held["namespace"] != body["namespace"]:
            return 404, refusal("RESOURCE_NOT_FOUND")
        if held["state"] == "resolved":
            return 422, refusal("VALIDATION_FAILED")
        if body["action"] == "resolve":
            why = self.unresolved(held, body["resolution_revision"])
            if why:
                if "a refused resolve resolves" in self.wrong:
                    held.update(state="resolved", version=held["version"] + 1)
                return 422, refusal("VALIDATION_FAILED", reason=why)
            held.update(state="resolved", resolution_revision=body["resolution_revision"])
        else:
            held.update(state="taken", assignee=who["sub"])
        held["version"] += 1
        self.audited("knowledge.reports.update", who, call)
        return 200, {name: held[name] for name in ("report_id", "state", "version")}

    # ---- corrections -------------------------------------------------------------------

    def read_ref(self, namespace: str, ref: str) -> dict[str, Any] | None:
        """A reference as the correction keeps it: `memory:<memory_id>` with the row's
        version and hash, `document:<address>` or `document:<address>@<revision>` with
        the document's revision. None for a record the namespace does not hold."""
        kind, _, ident = ref.partition(":")
        kept = {"ref": ref, "kind": kind, "revision": 0, "sha256": ""}
        if kind == "memory":
            row = self.row_by_id(namespace, ident)
            if row is None:
                return None
            kept.update(revision=row["version"], sha256=row["content_sha256"])
        else:
            address, _, revision = ident.partition("@")
            document = self.state["documents"].get(namespace + "|" + address)
            if document is None or revision not in ("", str(document["revision"])):
                return None
            kept.update(revision=document["revision"])
        if "an open reads no revision" in self.wrong:
            kept.update(revision=0, sha256="")
        return {**kept, "revision_text": str(kept["revision"])}

    def row_by_id(self, namespace: str, memory_id: str) -> Any:
        rows = self.state["rows"].items()
        mine = (row for key, row in rows if key.startswith(namespace + "|"))
        return next((row for row in mine if row["memory_id"] == memory_id), None)

    def accepts(self, who: Any, held: dict[str, Any]) -> bool:
        """An accept is an administrator's who is a person and did not write the plan."""
        admin = self.role(who, held["namespace"]) >= RANK["admin"]
        return admin and not who["sa"] and held["opened_by"] != actor(who)

    def correction(self, who: Any, held: dict[str, Any]) -> dict[str, Any]:
        """A stored correction as `who` is served it."""
        waits = held["plan_state"] == "awaiting_review"
        actions = ["cancel"] if held["state"] == "open" or waits else []
        actions += ["apply"] if waits and self.accepts(who, held) else []
        hidden = ("base", "asked")
        shown = {name: value for name, value in held.items() if name not in hidden}
        return copy.deepcopy({**shown, "actions": actions})

    def held_correction(self, who: Any, body: Any, *, own: bool = False) -> Any:
        """The correction a body names, for its opener and, unless `own`, for an
        administrator of the namespace; None for anyone else and for an id nobody holds."""
        held = self.state["corrections"].get(body["correction_id"])
        if held is None or held["namespace"] != body["namespace"]:
            return None
        opened = held["opened_by"] == actor(who)
        admin = not own and self.role(who, body["namespace"]) >= RANK["admin"]
        return held if opened or admin else None

    def on_knowledge_corrections_open(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """One correction for each opener and set of inputs: a repeat answers the newest
        attempt while it is open or its plan awaits review, and is a new attempt after."""
        basis = [body["namespace"], actor(who), *body["inputs"]]
        base = sha256(json.dumps(basis).encode()).hexdigest()[:20]
        attempts = [c for c in self.state["corrections"].values() if c["base"] == base]
        newest = attempts[-1] if attempts else None
        resumes = newest is not None and (
            newest["state"] == "open" or newest["plan_state"] == "awaiting_review"
        )
        if resumes and "an open of the same inputs is a new correction" not in self.wrong:
            return 200, {"correction": self.correction(who, newest), "resumed": True}
        inputs = [self.read_ref(body["namespace"], ref) for ref in body["inputs"]]
        if None in inputs:
            return 422, refusal("VALIDATION_FAILED", reason="input_not_found")
        attempt = len(attempts) + 1
        held = {"correction_id": f"cor-{base}-{attempt:02d}", "base": base, "attempt": attempt}
        held.update(namespace=body["namespace"], opened_by=actor(who), state="open", result="")
        held.update(inputs=inputs, stages=[], plan=[], asked=None, outcomes=[])
        held.update(plan_sha256="", plan_state="", plan_items=0)
        self.state["corrections"][held["correction_id"]] = held
        return 200, {"correction": self.correction(who, held), "resumed": False}

    def on_knowledge_corrections_checkpoint(
        self, who: Any, body: Any, call: Any
    ) -> tuple[int, Any]:
        held = self.held_correction(who, body, own=True)
        if held is None:
            return 404, refusal("RESOURCE_NOT_FOUND")
        if held["state"] != "open":
            return 409, refusal("PRECONDITION_FAILED", reason="state", state=held["state"])
        inspected = []
        for ref in body["inspected"]:
            read = self.read_ref(body["namespace"], ref)
            if read is None or "a checkpoint reads nothing" in self.wrong:
                kind = ref.partition(":")[0]
                read = {
                    "ref": ref,
                    "kind": kind,
                    "revision": 0,
                    "sha256": "",
                    "state": "unreadable",
                }
            inspected.append({"state": "read", **read})
        stage = {name: body[name] for name in ("stage", "outcome")}
        held["stages"].append({**stage, "inspected": inspected})
        return 200, {"correction": self.correction(who, held)}

    def plan_items(self, namespace: str, plan: list[dict[str, Any]]) -> Any:
        """The items of a submitted plan as a correction serves them, each quote checked
        in the revision it cites; a refusal for a citation that quotes no words, which
        the body alone decides, and for a target that is not the row as read."""
        if any(not cited["quote"] for asked in plan for cited in asked["citations"]):
            return 422, refusal("VALIDATION_FAILED")
        items = []
        for asked in plan:
            target, citations = asked["target"], []
            row = self.row_by_id(namespace, target["memory_id"])
            read = (int(target["version"]), target["content_sha256"])
            if row is None or read != (row["version"], row["content_sha256"]):
                return 409, refusal("PRECONDITION_FAILED", reason="target_changed")
            for cited in asked["citations"]:
                ref = cited["ref"]
                document = self.state["documents"].get(namespace + "|" + ref["key"]) or {}
                found = ref["version"] == document.get("revision")
                found = found and cited["quote"] in document.get("content", "")
                if "a quote is not found" in self.wrong:
                    found = False
                verdict = ("found", "") if found else ("not_in_cited_revision", "quote_absent")
                names = {"namespace": namespace, "key": ref["key"], "version": ref["version"]}
                # A found citation is served with the document's text around the quote
                # and the quote's place in it: here the passage is the quote alone.
                quote = " ".join(cited["quote"].split())
                shown = {"passage": quote, "quote_spans": [[0, len(quote)]]} if found else {}
                shown = shown or {"passage": "", "quote_spans": []}
                citations.append({**names, "verdict": verdict[0], "reason": verdict[1], **shown})
            served = {name: asked[name] for name in ("item", "action", "target")}
            items.append({**served, "proposed": asked["value"], "citations": citations})
        return items

    def on_knowledge_corrections_close(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """A close stores the plan and its hash. Sent again with the stored plan it
        answers the correction; another plan is refused."""
        held = self.held_correction(who, body, own=True)
        if held is None:
            return 404, refusal("RESOURCE_NOT_FOUND")
        plan = body["plan"]
        replaces = "a second close replaces the plan" in self.wrong
        if held["state"] != "open" and not replaces:
            if held["state"] == "closed" and plan == held["asked"]:
                return 200, {"correction": self.correction(who, held)}
            return 409, refusal("PRECONDITION_FAILED", reason="state", state=held["state"])
        items = self.plan_items(body["namespace"], plan)
        if isinstance(items, tuple):
            return items
        hashed = sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest()
        held.update(state="closed", result=body["result"], asked=copy.deepcopy(plan), plan=items)
        held.update(plan_sha256=hashed, plan_state="awaiting_review", plan_items=len(items))
        return 200, {"correction": self.correction(who, held)}

    def on_knowledge_corrections_get(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """A correction for its opener and the namespace's administrators; anyone else
        is answered as for an id nobody holds."""
        held = self.held_correction(who, body)
        stored = self.state["corrections"].get(body["correction_id"])
        if held is None and stored and "a writer reads any correction" in self.wrong:
            held = stored
        if held is None:
            told = stored and "a hidden correction names its state" in self.wrong
            return 200, {
                "found": False,
                "correction": None,
                **({"state": "closed"} if told else {}),
            }
        return 200, {"found": True, "correction": self.correction(who, held)}

    def on_knowledge_corrections_list(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """Every correction of the namespace for an administrator, a caller's own for
        anyone else."""
        admin = self.role(who, body["namespace"]) >= RANK["admin"]
        names = ("correction_id", "state", "plan_state", "opened_by", "attempt")
        items = [
            {name: held[name] for name in names}
            for held in self.state["corrections"].values()
            if held["namespace"] == body["namespace"] and (admin or held["opened_by"] == actor(who))
        ]
        return 200, {"items": items, "next_cursor": ""}

    def on_knowledge_corrections_cancel(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """An open correction is cancelled; a plan that awaits review is rejected."""
        held = self.held_correction(who, body)
        if held is None:
            return 404, refusal("RESOURCE_NOT_FOUND")
        if held["state"] == "open":
            held["state"] = "cancelled"
        elif held["plan_state"] == "awaiting_review":
            if "a cancel leaves the plan waiting" not in self.wrong:
                held["plan_state"] = "rejected"
        elif held["plan_state"] != "rejected":
            return 409, refusal("PRECONDITION_FAILED", reason="state", state=held["state"])
        self.audited("knowledge.corrections.cancel", who, call)
        return 200, {"correction": self.correction(who, held)}

    def superseded(self, held: dict[str, Any]) -> list[dict[str, Any]]:
        """The `stale` outcome of each item of a plan one of whose citations names a
        revision that is no longer its document's newest."""
        documents, moved = self.state["documents"], []
        for asked in held["asked"]:
            for ref in (cited["ref"] for cited in asked["citations"]):
                head = documents.get(held["namespace"] + "|" + ref["key"])
                if head is None or head["revision"] != ref["version"]:
                    moved.append({"item": asked["item"], "state": "stale", "reason": "superseded"})
                    break
        return moved

    def on_knowledge_corrections_apply(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """The accept: by a person who administers the namespace and did not write the
        plan, of a plan that awaits review, by its hash. A plan that cites a superseded
        revision is stored `stale` and refused. Each item of any other is written as
        the reviewer's own row with the correction as its trace, and promoted. An
        accept of a plan that takes no decision is refused with its state and outcomes."""
        held = self.state["corrections"].get(body["correction_id"])
        if held is None or held["namespace"] != body["namespace"]:
            return 404, refusal("RESOURCE_NOT_FOUND")
        if not self.accepts(who, held):
            return 403, refusal("AUTH_INSUFFICIENT")
        waits = held["plan_state"] == "awaiting_review"
        applied = held["plan_state"] == "applied"
        if applied and self.replays and body["approved_sha256"] == held["plan_sha256"]:
            self.audited("knowledge.corrections.apply", who, call)
            served = self.correction(who, held)
            return 200, {"correction": served, "outcomes": served["outcomes"], "reports": []}
        again = applied and "a second accept publishes again" in self.wrong
        if not (waits or again) and "a rejected plan is accepted" not in self.wrong:
            stored = {"state": held["state"], "plan_state": held["plan_state"]}
            stored["outcomes"] = copy.deepcopy(held["outcomes"])
            return 409, refusal("PRECONDITION_FAILED", reason="state", **stored)
        refused = self.stale("stale accept", held["plan_sha256"])
        if refused and body["approved_sha256"] != held["plan_sha256"]:
            return refused
        moved = self.superseded(held)
        if moved and "a stale plan is accepted" not in self.wrong:
            if "a stale accept leaves the plan waiting" not in self.wrong:
                held.update(plan_state="stale", outcomes=moved)
                for item in held["plan"]:
                    for cited in item["citations"]:
                        cited.update(verdict="unchecked", reason="superseded")
            items = [{"item": found["item"], "reason": found["reason"]} for found in moved]
            stored = {"reason": "stale", "plan_state": "stale", "items": items}
            return 409, refusal("PRECONDITION_FAILED", **stored)
        for asked in held["asked"]:
            held["outcomes"].append(self.publish(who, held, asked))
        held["plan_state"] = "applied"
        self.audited("knowledge.corrections.apply", who, call)
        served = self.correction(who, held)
        return 200, {"correction": served, "outcomes": served["outcomes"], "reports": []}

    def publish(self, who: Any, held: dict[str, Any], asked: dict[str, Any]) -> dict[str, Any]:
        """One item of an accepted plan: the row, its promotion and the item's outcome."""
        namespace = held["namespace"]
        row = self.row_by_id(namespace, asked["target"]["memory_id"])
        trace = f"correction:{held['correction_id']}:{asked['item']}"
        key = {"namespace": namespace, "agent": row["agent"], "memory_key": row["memory_key"]}
        source = {"source_class": "derived", "source_trace": trace}
        source["source_resource_id"] = asked["citations"][0]["ref"]["key"]
        written = self.write(who, key, asked["value"], memory_type=row["memory_type"], **source)
        outcome = {"item": asked["item"], "state": "applied", "memory_id": written["memory_id"]}
        outcome.update(version=written["version"], version_text=str(written["version"]))
        outcome.update(content_sha256=written["content_sha256"], promoted=False, promotion_event="")
        if "an accept does not promote" not in self.wrong:
            promotion = {**key, "approved_sha256": written["content_sha256"], "rationale": trace}
            event = self.promote(who, promotion)
            outcome.update(promoted=True, promotion_event=event)
        return outcome

    # ---- stewardship -------------------------------------------------------------------

    def now(self) -> datetime:
        """The scripted clock as a date: the instant the next version would be written at."""
        return datetime.fromtimestamp(0, UTC) + timedelta(microseconds=self.clock // 1000)

    def steward_item(self, held: dict[str, Any]) -> dict[str, Any]:
        """A target under stewardship as every op serves it. Its state is derived from
        its newest review and the row's live text: a review of other text reads out of
        date, and only a confirmed review of the live text has a next review."""
        row = self.live_row(held)
        newest = held["reviews"][-1] if held["reviews"] else None
        fresh = "current" if "a new assignment reads current" in self.wrong else "never_reviewed"
        state, due, last = fresh, None, None
        if newest is not None:
            of_live = newest["sha256"] == row["content_sha256"]
            state = "out_of_date" if not of_live else newest["result"]
            if state == "confirmed":
                late = "the next review is 60 days after the review" in self.wrong
                days = 60 if late else held["review_every_days"]
                state, due = "current", (newest["at"] + timedelta(days=days)).isoformat()
            last = self.steward_review(newest)
        names = ("target_kind", "target_key", "agent", "steward", "review_every_days")
        item = {name: held[name] for name in names}
        item.update(responsible=held["steward"], assigned_by=held["assigned_by"], problem=None)
        item.update(assigned_at=held["assigned_at"].isoformat())
        return {**item, "state": state, "next_review_at": due, "last_review": last}

    def live_row(self, held: dict[str, Any]) -> Any:
        """The memory row a target under stewardship names, as it is now."""
        named = {"namespace": held["namespace"], "memory_key": held["target_key"]}
        return self.row(named, agent=held["agent"])

    def steward_review(self, review: dict[str, Any]) -> dict[str, Any]:
        """One review as an answer holds it: no content and no content hash."""
        served = {"reviewed_by": review["by"], "reviewed_at": review["at"].isoformat()}
        served.update(result=review["result"], target_version=review["version"])
        return {**served, "target_version_text": str(review["version"])}

    def stewarded(self, body: Any) -> tuple[str, Any]:
        """The key of the target a body names, and its assignment when it has one."""
        key = "|".join((body["namespace"], body["target_kind"], body["target_key"], body["agent"]))
        return key, self.state["stewardship"].get(key)

    def on_stewardship_assign(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """An assignment that says what is stored answers `changed: false`. A steward is
        stored as its subject in lower case."""
        key, held = self.stewarded(body)
        asked = {"steward": body["steward"].lower(), "review_every_days": body["review_every_days"]}
        if held is not None and {name: held[name] for name in asked} == asked:
            return 200, {"changed": False, "item": self.steward_item(held)}
        self.clock += 1001
        names = ("namespace", "target_kind", "target_key", "agent")
        held = {**{name: body[name] for name in names}, **asked, "reviews": []}
        held.update(assigned_by=actor(who), assigned_at=self.now())
        self.state["stewardship"][key] = held
        self.audited("stewardship.assign", who, call)
        return 200, {"changed": True, "item": self.steward_item(held)}

    def on_stewardship_list(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        held = [
            h for h in self.state["stewardship"].values() if h["namespace"] == body["namespace"]
        ]
        if body.get("mine"):
            held = [found for found in held if found["steward"] == who["sub"].lower()]
        return 200, {"items": [self.steward_item(found) for found in held], "truncated": False}

    def on_stewardship_get(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        _, held = self.stewarded(body)
        if held is None:
            return 200, {"found": False, "item": None, "reviews": []}
        row = self.live_row(held)
        reviews = [
            {
                **self.steward_review(found),
                "of_current_content": found["sha256"] == row["content_sha256"],
            }
            for found in reversed(held["reviews"])
        ]
        return 200, {"found": True, "item": self.steward_item(held), "reviews": reviews}

    def on_stewardship_review(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """A review is a person's, of a target under stewardship, and names the hash of
        the live text. A confirmed one attests the memory: a new version of the row
        with the same text."""
        if who["sa"]:
            return 403, refusal("AUTH_INSUFFICIENT")
        _, held = self.stewarded(body)
        if held is None:
            return 422, refusal("VALIDATION_FAILED")
        row = self.live_row(held)
        refused = self.stale("stale review", row["content_sha256"])
        if refused and body["if_match_sha256"] != row["content_sha256"]:
            return refused
        self.clock += 1001
        if body["result"] == "confirmed":
            row["version"] = self.clock
            self.versioned("|".join((held["namespace"], held["agent"], held["target_key"])), row)
        review = {"by": actor(who), "at": self.now(), "result": body["result"]}
        review.update(sha256=self.review_binds or body["if_match_sha256"], version=row["version"])
        held["reviews"].append(review)
        self.audited("stewardship.review", who, call)
        return 200, {"item": self.steward_item(held)}

    def on_run_begin(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        run_id = uuid.UUID(self.new_id()).hex
        run = {"namespace": body["namespace"], "status": "active", "grade": "", "searched": []}
        # A run begun in an MCP session names the run the server opened for the session.
        session = call.get("session") and "a run names no session run" not in self.wrong
        metadata = {"session_run": session_run(who["sub"], call["session"])} if session else {}
        run.update(run_id=run_id, metadata=metadata)
        self.state["runs"][run_id] = {**run, "grade_source": "", "memories_used": []}
        self.audited("run.begin", who, call)
        return 200, {"run_id": run_id}

    def on_run_complete(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        used = body.get("memories_used") or []
        self.state["runs"][body["run_id"]].update(status=body["status"], memories_used=used)
        if "run.complete leaves no audit row" not in self.wrong:
            self.audited("run.complete", who, call)
        if body.get("reflection"):
            key = {**body, "memory_key": "reflection:" + body["run_id"]}
            self.write(who, key, body["reflection"], memory_type="reflection")
        harm = len(used) if body["outcome"] == "negative" else 0
        applied = 0 if "no credit" in self.wrong else len(used)
        credit = {"used_applied": applied, "evidence_applied": 0, "harm_applied": harm}
        return 200, {**credit, "procedure_runs_recorded": 0}

    def on_run_get(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        run = self.state["runs"].get(body["run_id"])
        if run is None or run["namespace"] != body["namespace"]:
            return 200, {"found": False, "run": None, "recalled": -1, "recalled_keys": []}
        # A trace row is written after its search answered: the first reads lack it.
        late = self.trace_log and self.trace_late > 0
        self.trace_late -= int(late)
        keys = list(dict.fromkeys(run["searched"])) if self.trace_log and not late else []
        recalled = len(keys) if self.trace_log else -1
        return 200, {"found": True, "run": run, "recalled": recalled, "recalled_keys": keys}

    def receipts(self, run_id: str, run: dict[str, Any]) -> dict[str, dict[str, set[int]]]:
        """The receipts of one run: those filed under its own id and those filed under
        the run of the MCP session it was begun in."""
        own = "reliance reads the run's own id alone" in self.wrong
        under = [run_id, *([] if own else [run["metadata"].get("session_run", "")])]
        merged: dict[str, dict[str, set[int]]] = {}
        for name in under:
            for key, held in self.served.get(name, {}).items():
                for content, versions in held.items():
                    merged.setdefault(key, {}).setdefault(content, set()).update(versions)
        return merged

    def on_run_reliance(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        run = self.state["runs"].get(body["run_id"])
        if run is None or run["namespace"] != body["namespace"]:
            return 200, {"found": False, "items": [], "truncated": False}
        # A receipt is written after its read answered: the first reads lack it.
        late = self.receipts_late > 0
        self.receipts_late -= int(late)
        served = {} if late else self.receipts(body["run_id"], run)
        reported = list(dict.fromkeys(run["memories_used"]))
        items = []
        # Reported keys first, in the order reported; one content is one revision under
        # every version it was read at, the highest version first; no hash in the answer.
        for key in [*reported, *(key for key in served if key not in reported)]:
            held = [sorted(versions) for versions in served.get(key, {}).values()]
            revisions = sorted(held, key=max, reverse=True)
            recorded = "reported" if held else "not_recorded"
            state = recorded if key in reported else "returned"
            item = {"kind": "memory", "key": key, "state": state}
            item["revisions"] = [{"versions": [str(v) for v in found]} for found in revisions]
            items.append(item)
        return 200, {"found": True, "items": items, "truncated": False}

    def revisions(self, namespace: str, key: str) -> list[dict[str, Any]]:
        """Each content of the memory `key` that a read was served, the newest served
        first: its hash, the versions it was read at, and the runs of `namespace` that
        were served it, in the order begun."""
        held: dict[str, dict[str, Any]] = {}
        for content, versions in self.unlabelled.get(key, {}).items():
            held[content] = {"sha256": content, "versions": set(versions), "runs": []}
        for run_id, run in self.state["runs"].items():
            if run["namespace"] != namespace:
                continue
            for content, versions in self.receipts(run_id, run).get(key, {}).items():
                found = held.setdefault(content, {"sha256": content, "versions": set(), "runs": []})
                found["versions"] |= versions
                found["runs"].append(run_id)
        return sorted(held.values(), key=lambda found: max(found["versions"]), reverse=True)

    def relisted(
        self, revisions: list[dict[str, Any]], numbers: dict[str, int], late: bool
    ) -> None:
        """Move the runs of `revisions` as the faults of this server name: a run left
        out, the run begun last while its receipts are late, every run under the newest
        revision, and a run under the oldest revision alone."""
        wrong, newest = self.wrong, max(numbers, key=lambda run_id: numbers[run_id], default="")
        for found in revisions:
            kept = [r for r in found["runs"] if unlisted(numbers[r]) not in wrong]
            found["runs"] = [r for r in kept if not (late and r == newest)]
        every = list(dict.fromkeys(r for found in revisions for r in found["runs"]))
        moved = [r for r in every if misfiled(numbers[r]) in wrong]
        if RUNS_UNDER_NEWEST in wrong:
            for found in revisions:
                found["runs"] = every if found is revisions[0] else []
        for found in revisions if moved else []:
            kept = [r for r in found["runs"] if r not in moved]
            found["runs"] = [*kept, *moved] if found is revisions[-1] else kept

    def tied(self, revisions: list[dict[str, Any]], namespace: str, key: str) -> int:
        """Put each report on the memory `key` under the revision it names, the newest
        filed first: the one whose hash it stored, else the one that holds its version.
        Returns how many name no revision of `revisions`."""
        wrong, other = self.wrong, 0
        for found in revisions:
            found["reports"] = []
        about = (namespace, "memory", key)
        for report in reversed(list(self.state["reports"].values())):
            if (report["namespace"], report["target_kind"], report["target_key"]) != about:
                continue
            by_hash = [f for f in revisions if f["sha256"] == report["target_sha256"]]
            by_version = [f for f in revisions if report["target_version"] in f["versions"]]
            named = (by_hash or by_version or [None])[0]
            if revisions and REPORTS_UNDER_NEWEST in wrong:
                named = revisions[0]
            if revisions and REPORTS_UNDER_OLDEST in wrong:
                named = revisions[-1]
            if named is None:
                other += 1
            else:
                named["reports"].append(report)
        return other

    def on_run_revision_runs(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """The revisions of one memory key that reads were served, from the receipts:
        one element per content, the newest served first, with the runs of the namespace
        that were served it, each with the grade it holds now, and for an administrator
        of the namespace the reports that name it."""
        assert body.get("kind", "memory") == "memory", body
        wrong, namespace, key = self.wrong, body["namespace"], body["key"]
        runs = self.state["runs"]
        numbers = {
            run_id: number
            for number, run_id in enumerate(
                (run_id for run_id, run in runs.items() if run["namespace"] == namespace), start=1
            )
        }
        newest = max(numbers, key=lambda run_id: numbers[run_id], default="")
        # A receipt is written after its read answered, and a grade after its run closed.
        late = self.listing_receipts_late > 0
        self.listing_receipts_late -= int(late)
        ungraded = not late and self.listing_grades_late > 0
        self.listing_grades_late -= int(ungraded)
        revisions = self.revisions(namespace, key)
        if ONE_REVISION in wrong and revisions:
            versions = set().union(*(found["versions"] for found in revisions))
            every = list(dict.fromkeys(r for found in revisions for r in found["runs"]))
            revisions = [{"sha256": "", "versions": versions, "runs": every}]
        self.relisted(revisions, numbers, late)
        other = self.tied(revisions, namespace, key)
        admin = self.role(who, namespace) >= RANK["admin"] and SERVES_NO_REPORTS not in wrong

        def listed(run_id: str) -> dict[str, Any]:
            run, number = runs[run_id], numbers[run_id]
            grade = (
                "" if LISTS_NO_GRADE in wrong or (ungraded and run_id == newest) else run["grade"]
            )
            forced = [g for g in ("pass", "fail") if regraded(number, g) in wrong]
            grade = forced[0] if forced else grade
            shown = {"namespace": namespace, "run_id": run_id, "status": run["status"]}
            shown.update(grade=grade, grade_source=run["grade_source"] if grade else "")
            return {
                **shown,
                "graded_at": "",
                "duration_ms": 0,
                "reported": key in run["memories_used"],
            }

        def element(found: dict[str, Any]) -> dict[str, Any]:
            # The runs served the revision most recently first.
            held = [listed(run_id) for run_id in reversed(found["runs"])]
            grades = {
                name: sum(1 for run in held if run["grade"] == name) for name in ("pass", "fail")
            }
            grades["ungraded"] = len(held) - sum(grades.values())
            reports = found["reports"]
            closed = sum(1 for report in reports if report["state"] in ("resolved", "dismissed"))
            ids = [report["report_id"] for report in reports]
            resolved = [
                report["report_id"]
                for report in reversed(list(self.state["reports"].values()))
                if report["resolution_revision"]
                and int(report["resolution_revision"]) in found["versions"]
            ]
            shown: dict[str, Any] = {"versions": [str(v) for v in sorted(found["versions"])]}
            shown.update(comparable=True, revision_recorded=True, runs=len(held))
            shown.update(runs_readable=len(held), grades=grades, runs_listed=held)
            counted = {"open": len(reports) - closed, "closed": closed, "ids": ids}
            shown.update(reports=counted if admin else None)
            shown.update(resolved_reports=resolved if admin else None)
            return shown

        answer: dict[str, Any] = {"found": bool(revisions), "kind": "memory", "key": key}
        answer.update(report=None, reason="", revisions=[element(found) for found in revisions])
        answer.update(revisions_total=len(revisions), truncated=False, reports_truncated=False)
        answer.update(reports_on_other_revisions=other if admin else None, statement="")
        return 200, answer

    def on_run_grade(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        run = self.state["runs"][body["run_id"]]
        self.audited("run.grade", who, call)
        if run["status"] == "active":
            return 200, {"graded": 0, "skipped_active": 1}
        run.update(grade=body["grade"], grade_source=body["source"])
        return 200, {"graded": 1, "skipped_active": 0}

    def audit_row(
        self,
        event_type: str,
        namespace: str,
        by: str,
        request_id: str | None = None,
        **subject: Any,
    ) -> dict[str, Any]:
        """Add one audit row, for the request that is being answered unless one is
        named. Its time is the wall clock's, which the example's `since` is taken from,
        and never that of an earlier row."""
        rows = self.state["audit"]
        at = datetime.now(UTC).replace(microsecond=0)
        at = max(at, datetime.fromisoformat(rows[-1]["ts"]) + AUDIT_TICK) if rows else at
        request = self.calls[-1]["request_id"] if request_id is None else request_id
        row = {"ts": at.isoformat(), "event_type": event_type, "namespace": namespace}
        row.update(actor=by, subject=json.dumps(subject), request_id=request)
        rows.append(row)
        return row

    def audited(self, event_type: str, who: Any, call: Any) -> None:
        """The row of an audited op, which names the caller by its bare subject."""
        self.audit_row(event_type, call["body"]["namespace"], who["sub"])

    def on_audit_list(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """One page of the namespace's audit rows, newest first: those of the event
        type, of the actors and from the instant the body names, after the place its
        cursor holds. A server that does not know `actor` serves the page unfiltered
        and names the field in `ignored_args`."""
        knows = "audit.list does not know actor" not in self.wrong
        since = datetime.fromisoformat(body["since"]) if body.get("since") else None
        rows = []
        for row in reversed(self.state["audit"]):
            if row["namespace"] != body["namespace"]:
                continue
            if body.get("event_type") and row["event_type"] != body["event_type"]:
                continue
            if knows and body.get("actor") is not None and row["actor"] not in body["actor"]:
                continue
            if since is None or datetime.fromisoformat(row["ts"]) >= since:
                rows.append(row)
        start = int(body.get("cursor") or 0)
        end = start + min(int(body.get("limit") or 50), self.audit_page)
        page: dict[str, Any] = {"rows": rows[start:end]}
        page["next_cursor"] = str(end) if end < len(rows) else None
        if "actor" in body and not knows:
            page["ignored_args"] = ["actor"]
        return 200, page

    def on_erasure_request(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        namespace = body["scope_value"]
        if self.role(who, namespace) < RANK["admin"]:
            return 403, refusal("AUTH_INSUFFICIENT")
        for table in ("rows", "shared", "documents", "history", "allows"):
            kept = self.state[table].items()
            self.state[table] = {k: v for k, v in kept if not k.startswith(namespace + "|")}
        for table in ("runs", "reports", "corrections", "stewardship"):
            kept = self.state[table].items()
            self.state[table] = {k: v for k, v in kept if v["namespace"] != namespace}
        erasure_id = self.new_id()
        self.state["erasures"][erasure_id] = {"namespace": namespace, **self.erasure}
        return 200, {"erasure_id": erasure_id, **self.erasure}

    def on_erasure_status(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        erasure = self.state["erasures"].get(body["erasure_id"])
        if erasure is None:
            # As the server answers an id its ledger does not show: no status.
            return 200, {"found": False, "erasure_id": body["erasure_id"], "residue_count": 0}
        shown = {name: erasure[name] for name in ("status", "residue_count")}
        return 200, {"found": True, "erasure_id": body["erasure_id"], **shown}

    def on_erasure_list(self, who: Any, body: Any, call: Any) -> tuple[int, Any]:
        """The erasures of the namespaces the caller belongs to, newest first."""
        rows = []
        for erasure_id, erasure in reversed(self.state["erasures"].items()):
            if self.role(who, erasure["namespace"]):
                scope = {"scope_type": "namespace", "scope_value": erasure["namespace"]}
                shown = {name: erasure[name] for name in ("status", "residue_count")}
                rows.append({"erasure_id": erasure_id, **scope, **shown})
        return 200, {"rows": rows[: body["limit"]]}


def patched_example(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """The example, with no pause between two reads of a poll."""
    example = load_example()
    monkeypatch.setattr(example, "VISIBILITY_POLL_S", 0)
    monkeypatch.setattr(example, "ERASURE_POLL_S", 0)
    return example


def scripted_server(
    monkeypatch: pytest.MonkeyPatch, kind: type[ScriptedLoom] = ScriptedLoom
) -> ScriptedLoom:
    """A scripted server of `kind` that answers every client the example builds."""
    loom = kind()
    client = functools.partial(httpx.AsyncClient, transport=httpx.MockTransport(loom))
    monkeypatch.setattr(httpx, "AsyncClient", client)
    return loom


@contextlib.contextmanager
def loopback(loom: ScriptedLoom) -> Iterator[str]:
    """Serve `loom` on 127.0.0.1 at a free port for the length of a test and yield the
    address, so a child process reads the same scripted state the example's in-process
    client does. One request is answered at a time, and a call that arrived here is in
    `calls` with `front: "loopback"`: the example's own calls carry no such mark."""
    answering = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def answer(self) -> None:
            body = self.rfile.read(int(self.headers.get("content-length") or 0))
            url = f"http://{self.headers['host']}{self.path}"
            request = httpx.Request(self.command, url, headers=dict(self.headers), content=body)
            with answering:
                held = len(loom.calls)
                response = loom(request)
                for call in loom.calls[held:]:
                    call["front"] = "loopback"
            self.send_response(response.status_code)
            for name in ("content-type", "x-request-id", "retry-after"):
                if name in response.headers:
                    self.send_header(name, response.headers[name])
            self.send_header("Content-Length", str(len(response.content)))
            self.end_headers()
            self.wfile.write(response.content)

        do_GET = do_POST = answer

        def log_message(self, format: str, *args: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    serving = threading.Thread(target=server.serve_forever, daemon=True)
    serving.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        serving.join()


def recorded_waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """The waits a run asks for from here on, in order, none of them slept. A pause of
    zero, which a poll makes between two reads, is not a wait."""
    asked: list[float] = []
    sleep = asyncio.sleep

    async def paused(seconds: float) -> None:
        if seconds > 0:
            asked.append(seconds)
        await sleep(0)

    monkeypatch.setattr(asyncio, "sleep", paused)
    return asked


def follow_stages(example: ModuleType, loom: ScriptedLoom, monkeypatch: pytest.MonkeyPatch) -> None:
    """Tell `loom` which stage runs, so its script can name a call by its stage."""
    run_stage = example.Factory.run_stage

    async def staged(self: Any, name: str, entry: dict[str, Any]) -> None:
        loom.stage = name
        await run_stage(self, name, entry)

    monkeypatch.setattr(example.Factory, "run_stage", staged)


BASE = "http://example.invalid"


def arguments(path: Path, keys: dict[str, str] | None = None, base: str = BASE) -> list[str]:
    out = ["--result", str(path), "--base-url", base]
    for role, key in (tokens() if keys is None else keys).items():
        out += [f"--{role}-api-key", key]
    return out


def owners(**changed: str) -> dict[str, str]:
    """The two tokens `cleanup` takes: the reviewer's and the reporter's."""
    made = tokens(**changed)
    return {role: made[role] for role in ("reviewer", "reporter")}


def read(path: Path) -> dict[str, Any]:
    return dict(json.loads(path.read_text()))


async def run(
    kf: ModuleType,
    path: Path,
    keys: dict[str, str] | None = None,
    base: str = BASE,
    case: str = "",
    flags: tuple[str, ...] = (),
) -> tuple[int, dict[str, Any]]:
    """Run the example, its default case unless `case` names one, with the `flags` of
    that case; return its exit code and the result file."""
    names = ["--org", ORG, "--team-namespace", TEAM, "--reporter-namespace", OWN]
    chosen = [*(["--case", case] if case else []), *flags]
    code = await kf.main(["run", *arguments(path, keys, base), *names, *chosen])
    return code, read(path)


async def cleanup(
    kf: ModuleType,
    path: Path,
    *,
    consent: bool = True,
    keys: dict[str, str] | None = None,
    base: str = BASE,
) -> int:
    flags = ["--accept-org-cache-loss"] if consent else []
    keys = owners() if keys is None else keys
    return int(await kf.main(["cleanup", *arguments(path, keys, base), *flags]))


def lost(loom: ScriptedLoom) -> None:
    """Scripted after a call: the server did what it asked and the answer did not arrive."""
    raise httpx.ReadError("the connection closed before the response")


def page(status: int = 200) -> httpx.Response:
    """An answer that is not the server's: a proxy's page."""
    return httpx.Response(status, text="<html>A proxy's page</html>")


def garbled(loom: ScriptedLoom) -> httpx.Response:
    """Scripted after a call: the server did what it asked and a page came back."""
    return page()


def checks(result: dict[str, Any]) -> dict[str, bool]:
    return {check["name"]: check["passed"] for check in result["checks"]}


def stage(result: dict[str, Any], name: str) -> dict[str, Any]:
    return next(entry for entry in result["stages"] if entry["stage"] == name)


def misses(result: dict[str, Any]) -> set[tuple[str, str]]:
    return {(found["kind"], found["what"]) for found in stage(result, "preflight")["misses"]}
