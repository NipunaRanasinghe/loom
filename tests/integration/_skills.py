"""One org and namespace for a skill review test: its callers, a folder and the hash of
a folder.

A caller is a person or a service account, minted with the delegation claims a test
names, so a test says who saved a revision and who decides it.
"""

from __future__ import annotations

import hashlib
import time
import uuid
from typing import Any

import httpx

from tests.integration._resources import unique_org

SKILL_MD = "---\nname: {name}\ndescription: {description}\n---\n\n{body}\n"


def folder(
    name: str,
    body: str = "Roll back with the last tag.",
    description: str = "How this team deploys.",
) -> list[dict[str, str]]:
    return [
        {"path": "SKILL.md", "text": SKILL_MD.format(name=name, description=description, body=body)}
    ]


def manifest_sha(files: list[dict[str, str]]) -> str:
    """The content hash as the wire documents it, computed without the server's code."""
    lines = sorted(
        (f["path"].encode(), hashlib.sha256(f["text"].encode()).hexdigest()) for f in files
    )
    manifest = b"".join(digest.encode() + b"  " + path + b"\n" for path, digest in lines)
    return hashlib.sha256(manifest).hexdigest()


def draft_no_publisher() -> str:
    """What the server under test answers as `no_publisher` for a draft of a namespace
    that holds no admin grant. Read from this process's settings and launch environment,
    which are the server's only when the suite runs in the environment the server was
    launched with, as CI's jobs run both (`_resources.decides_as_single_user`)."""
    from server.auth.single_user import reachable_only_locally
    from server.settings import settings

    if settings.auth_actually_required():
        return "no_other_admin"
    single_user = settings.effective_identity_provider() == "single-user"
    return "" if single_user and reachable_only_locally() else "sign_in_off"


def draft_hint(namespace: str) -> dict[str, Any]:
    """The fields a save or a fork answers about who may publish its draft, for a draft of
    a namespace that holds no admin grant, saved by a caller who may not publish it
    themselves (`server.identity.app.skill_publishers.publishing_of`), on the server
    `draft_no_publisher` reads."""
    from server.identity.domain.skill_decide import draft_next

    code = draft_no_publisher()
    told = draft_next(namespace, code=code, self_publish=False, publishers=[], more=False)
    return {"no_publisher": code, "self_publish": False, "publishers": [], "next": told}


class Space:
    """One org and namespace of a test, and the tokens of its callers."""

    def __init__(self, base: str, label: str) -> None:
        self.base = base
        self.org = unique_org(label)
        self.ns = f"skills-{uuid.uuid4().hex[:8]}"

    def name(self, label: str = "deploy-notes") -> str:
        return f"{label}-{uuid.uuid4().hex[:6]}"

    def person(self, subject: str, role: str = "admin") -> str:
        return self.token(subject, role, is_service_account=False)

    def token(self, subject: str, role: str = "writer", **claims: Any) -> str:
        """A service account's token unless `claims` say otherwise."""
        from server.auth.jwt import mint_token

        return mint_token(
            subject=subject,
            org=self.org,
            namespaces=[self.ns],
            roles=[role],
            ttl_seconds=600,
            **claims,
        )

    def post(self, op: str, token: str | None, **fields: Any) -> httpx.Response:
        body = {"org": self.org, "namespace": self.ns, **fields}
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        with httpx.Client(base_url=self.base, timeout=60.0) as c:
            return c.post(f"/v1/{op}", json=body, headers=headers)

    def ok(self, op: str, token: str | None, **fields: Any) -> dict[str, Any]:
        r = self.post(op, token, **fields)
        assert r.status_code == 200, r.text
        answer: dict[str, Any] = r.json()
        return answer

    def save(self, token: str, files: list[dict[str, str]], **fields: Any) -> dict[str, Any]:
        """The saved draft: its `revision` and `content_sha256`."""
        saved = self.ok("skill.save", token, files=files, **fields)
        assert saved["written"], saved
        return saved

    def publish(self, token: str | None, name: str, saved: dict[str, Any]) -> httpx.Response:
        return self.post(
            "skill.decide",
            token,
            name=name,
            decision="publish",
            revision=saved["revision"],
            approved_sha256=saved["content_sha256"],
        )

    def acts(self, ch_client: Any, name: str) -> list[dict[str, Any]]:
        """The skill's rows as stored, by `seq`."""
        found = ch_client.query(
            "SELECT seq, act, revision, content_sha256, actor, note FROM loom.skills "
            "WHERE org = {org:String} AND namespace = {ns:String} AND name = {name:String} "
            "ORDER BY seq, act",
            parameters={"org": self.org, "ns": self.ns, "name": name},
        )
        return list(found.named_results())

    def receipts(self, ch_client: Any, name: str, count: int) -> list[tuple[int, str, str]]:
        """The skill's fetch receipts, `(version, content_sha256, operation)` in the
        order served, once `count` are stored: a receipt is written after the answer."""
        deadline = time.monotonic() + 20
        while True:
            found = ch_client.query(
                "SELECT version, content_sha256, operation FROM loom.read_receipts "
                "WHERE org = {org:String} AND namespace = {ns:String} AND kind = 'skill' "
                "AND item_key = {name:String} ORDER BY ts, version DESC",
                parameters={"org": self.org, "ns": self.ns, "name": name},
            )
            rows = [tuple(row) for row in found.result_rows]
            if len(rows) >= count:
                return rows
            assert time.monotonic() < deadline, f"{count} receipts of {name} never landed: {rows}"
            time.sleep(0.2)
