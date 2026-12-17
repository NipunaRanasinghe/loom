"""`skill.list` and `skill.get` over HTTP and MCP, and `loom skill list | show` against a
running server.

The catalog holds the three skills the server image ships; the namespace these tests
read under holds no skill of its own. They fail when a listing or a read differs from
the files in this checkout, when a read that finds nothing answers anything but the one
empty body, when a caller outside the namespace or a token bounded below it is served,
or when the commands print anything but what the ops answer.

Runs against a real Control Plane + ClickHouse (LOOM_BASE_URL, LOOM_CH_*).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.integration._resources import unique_org

ROOT = Path(__file__).resolve().parents[2]
ORG = unique_org("skill-catalog")
NS = f"skills-{uuid.uuid4().hex[:6]}"
BUILTINS = ["loom", "loom-code", "loom-memory"]
FOLDERS = {
    "loom": "skills/loom",
    "loom-code": "server/transport/served_skills/loom-code",
    "loom-memory": "server/transport/served_skills/loom-memory",
}
MISSING = {
    "found": False,
    "namespace": "",
    "name": "",
    "kind": "",
    "description": "",
    "listing_line": "",
    "frontmatter": {},
    "notice": "",
    "binding": {"namespace": "", "writable": False},
    "content": "",
    "files": [],
    "origin": {"source": {"repo": "", "path": "", "commit": ""}},
    "build_commit": "",
    "revision": 0,
    "content_sha256": "",
    "state": "",
    "revision_state": "",
    "unserved_content": "",
    "unserved_files": [],
    "author": "",
    "approved_by": "",
    "published_at": None,
    "contributors": [],
    "open_draft": None,
    "operations": [],
    "history": [],
    # Filled for a draft alone.
    "no_publisher": "",
    "self_publish": False,
    # Filled for a revision that is a fork.
    "forked": False,
    "forked_from": None,
    # Filled by a read that asks for evidence alone; a missing skill names none.
    "evidence_count": 0,
    "evidence": [],
    "evidence_withheld": False,
    # Filled by a read at a record time alone.
    "recorded_at": None,
    "since": "",
    "superseded_at": None,
    "coverage": None,
}


@pytest.fixture
def viewer(mint_test_token: Any) -> str:
    token: str = mint_test_token(
        org=ORG, namespaces=[NS], roles=["viewer"], subject="sa:skill-catalog"
    )
    return token


def _post(base: str, token: str, op: str, namespace: str = NS, **fields: Any) -> httpx.Response:
    with httpx.Client(base_url=base, timeout=30.0) as c:
        return c.post(
            f"/v1/{op}",
            json={"org": ORG, "namespace": namespace, **fields},
            headers={"Authorization": f"Bearer {token}"},
        )


def _ok(base: str, token: str, op: str, **fields: Any) -> dict[str, Any]:
    r = _post(base, token, op, **fields)
    assert r.status_code == 200, r.text
    answer: dict[str, Any] = r.json()
    return answer


def _on_disk(name: str, path: str) -> bytes:
    return (ROOT / FOLDERS[name] / path).read_bytes()


def test_the_list_answers_the_three_built_in_skills(control_plane_url: str, viewer: str) -> None:
    for kind in ("all", "builtin"):
        answer = _ok(control_plane_url, viewer, "skill.list", kind=kind)
        assert [s["name"] for s in answer["skills"]] == BUILTINS
        assert {(s["namespace"], s["kind"]) for s in answer["skills"]} == {("", "builtin")}
        assert (answer["total"], answer["next_cursor"]) == (3, "")
    assert _ok(control_plane_url, viewer, "skill.list", kind="team") == {
        "skills": [],
        "total": 0,
        "next_cursor": "",
        "namespaces_skipped": [],
        "namespaces_not_listed": [],
    }


def test_a_query_a_count_and_a_page_agree_on_the_total(control_plane_url: str, viewer: str) -> None:
    matched = _ok(control_plane_url, viewer, "skill.list", query="LOOM-")
    assert [s["name"] for s in matched["skills"]] == ["loom-code", "loom-memory"]
    assert matched["total"] == 2
    counted = _ok(control_plane_url, viewer, "skill.list", query="LOOM-", count_only=True)
    assert counted == {
        "skills": [],
        "total": 2,
        "next_cursor": "",
        "namespaces_skipped": [],
        "namespaces_not_listed": [],
    }
    first = _ok(control_plane_url, viewer, "skill.list", limit=2)
    assert [s["name"] for s in first["skills"]] == BUILTINS[:2] and first["total"] == 3
    rest = _ok(control_plane_url, viewer, "skill.list", limit=2, cursor=first["next_cursor"])
    assert [s["name"] for s in rest["skills"]] == BUILTINS[2:] and rest["next_cursor"] == ""
    # A cursor the op did not issue, and a request past its bounds, are the caller's error.
    assert _post(control_plane_url, viewer, "skill.list", cursor="nope").status_code == 422
    assert _post(control_plane_url, viewer, "skill.list", query="x" * 129).status_code == 422
    assert _post(control_plane_url, viewer, "skill.list", limit=201).status_code == 422


@pytest.mark.parametrize("name", BUILTINS)
def test_a_built_in_is_read_as_the_checkout_holds_it(
    control_plane_url: str, viewer: str, name: str
) -> None:
    build = httpx.get(f"{control_plane_url}/v1/health", timeout=30.0).json()["build_commit"]
    answer = _ok(control_plane_url, viewer, "skill.get", name=name, kind="builtin")
    assert answer["found"] is True
    assert (answer["namespace"], answer["name"], answer["kind"]) == ("", name, "builtin")
    assert answer["content"] == _on_disk(name, "SKILL.md").decode("utf-8")
    assert answer["frontmatter"]["name"] == name
    assert answer["description"] == answer["frontmatter"]["description"]
    reference = _on_disk(name, "reference.md")
    listed = {
        "path": "reference.md",
        "bytes": len(reference),
        "sha256": hashlib.sha256(reference).hexdigest(),
        "text": "",
    }
    assert answer["files"] == [listed]
    # The commit is the serving build's; a build that does not know it answers none.
    commit = "" if build == "unknown" else build
    assert answer["origin"] == {"source": {"repo": "", "path": FOLDERS[name], "commit": commit}}
    assert answer["build_commit"] == commit
    assert "Built into this Loom server" in answer["notice"]
    with_text = {**listed, "text": reference.decode("utf-8")}
    for fields in ({"include_files": True}, {"path": "reference.md"}):
        read = _ok(control_plane_url, viewer, "skill.get", name=name, kind="builtin", **fields)
        assert read["files"] == [with_text]
    unknown = _ok(control_plane_url, viewer, "skill.get", name=name, kind="builtin", path="x.md")
    assert unknown["found"] is True and unknown["files"] == []


def test_every_read_that_finds_nothing_answers_one_body(
    control_plane_url: str, viewer: str
) -> None:
    for fields in (
        {"name": "no-such-skill", "kind": "builtin"},
        {"name": "loom", "kind": "team"},
        {"name": "loom"},
        {"name": "deploy-notes", "kind": "team", "include_files": True},
    ):
        assert _ok(control_plane_url, viewer, "skill.get", **fields) == MISSING, fields


@pytest.mark.parametrize(
    ("op", "fields"),
    [("skill.list", {"kind": "builtin"}), ("skill.get", {"name": "loom", "kind": "builtin"})],
)
def test_a_built_in_is_read_only_by_a_viewer_of_the_namespace_named(
    control_plane_url: str, viewer: str, mint_test_token: Any, op: str, fields: dict[str, Any]
) -> None:
    assert _post(control_plane_url, viewer, op, **fields).status_code == 200
    # The text is the same for every tenant, and the gate is still the namespace's.
    assert _post(control_plane_url, viewer, op, namespace="other", **fields).status_code == 403
    # A token bounded to one user of the namespace is refused at admission.
    narrowed = mint_test_token(
        org=ORG, namespaces=[NS], roles=["viewer"], subject="sa:skill-narrow", read_user_id="u1"
    )
    refused = _post(control_plane_url, narrowed, op, **fields)
    assert refused.status_code == 403, refused.text
    assert not {"skills", "content"} & set(refused.json())


def test_both_ops_are_called_by_name_through_loom_op_over_mcp(
    control_plane_url: str, viewer: str
) -> None:
    def call(n: int, op: str, **arguments: Any) -> dict[str, Any]:
        body = {
            "jsonrpc": "2.0",
            "id": n,
            "method": "tools/call",
            "params": {
                "name": "loom_op",
                "arguments": {"op": op, "arguments": {"org": ORG, "namespace": NS, **arguments}},
            },
        }
        answered = httpx.post(
            f"{control_plane_url}/mcp",
            json=body,
            headers={"Authorization": f"Bearer {viewer}", "Accept": "application/json"},
            timeout=60,
        )
        assert answered.status_code == 200, answered.text[:400]
        result = answered.json()["result"]
        assert result.get("isError") is not True, result
        structured: dict[str, Any] = result["structuredContent"]
        return structured

    listed = call(1, "skill.list")
    assert [s["name"] for s in listed["skills"]] == BUILTINS
    read = call(2, "skill.get", name="loom-code", kind="builtin")
    assert read["found"] is True
    assert read["content"] == _on_disk("loom-code", "SKILL.md").decode("utf-8")
    # Neither is a tool of the listing a client gets by default.
    tools = httpx.post(
        f"{control_plane_url}/mcp",
        json={"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
        headers={"Authorization": f"Bearer {viewer}", "Accept": "application/json"},
        timeout=60,
    ).json()["result"]["tools"]
    assert not {"loom_skill_list", "loom_skill_get"} & {t["name"] for t in tools}


@pytest.mark.asyncio
async def test_the_commands_print_what_the_server_answers(
    control_plane_url: str,
    viewer: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from loom import cli

    monkeypatch.setenv("LOOM_API_KEY", viewer)
    monkeypatch.delenv("LOOM_PROFILE", raising=False)
    monkeypatch.setattr("loom.credentials.CREDENTIALS_FILE", tmp_path / "credentials")
    capsys.readouterr()

    async def run(*argv: str) -> int:
        # the CLI runs its own event loop
        return await asyncio.to_thread(cli.main, ["skill", *argv, "--server", control_plane_url])

    assert await run("list", "--json") == 0
    assert json.loads(capsys.readouterr().out) == _ok(control_plane_url, viewer, "skill.list")

    assert await run("show", "loom-memory", "--builtin", "--json") == 0
    expected = _ok(control_plane_url, viewer, "skill.get", name="loom-memory", kind="builtin")
    assert json.loads(capsys.readouterr().out) == expected

    assert await run("show", "loom", "--builtin") == 0
    out = capsys.readouterr().out
    guide = _on_disk("loom", "SKILL.md").decode("utf-8")
    assert out.startswith("Built into this Loom server")
    assert out.index("mentor.guide") < out.index(guide.rstrip("\n")) < out.index("\nfiles:\n")
    assert "  reference.md  " in out

    assert await run("show", f"{NS}/deploy-notes") == 1
    printed = capsys.readouterr()
    assert printed.out == "" and "no such skill" in printed.err
