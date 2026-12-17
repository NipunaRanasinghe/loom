"""The last-admin guards count live admin grants through the repository.

`tests/unit/test_pending_grant_confers_nothing.py` runs the count on
`clickhouse local`; this file checks, without a binary, that the count skips
pending rows and that the guards count through it.
"""

from __future__ import annotations

from typing import Any

import pytest


class _Recorder:
    def __init__(self) -> None:
        self.sql: list[str] = []
        self.params: list[dict[str, Any]] = []

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        self.sql.append(sql)
        self.params.append(params or {})
        return None

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        self.sql.append(sql)
        self.params.append(params or {})
        return []


@pytest.fixture
def ch(monkeypatch: pytest.MonkeyPatch) -> _Recorder:
    rec = _Recorder()
    monkeypatch.setattr("server.core.ch.get_client", lambda: rec)

    async def aliases(org: str, subject: str, **_: Any) -> list[str]:
        return [subject]

    monkeypatch.setattr("server.auth.aliases.subject_aliases", aliases)
    return rec


async def test_count_active_admins_skips_pending_rows(ch: _Recorder) -> None:
    from server.identity.store import grants as grants_repo

    assert await grants_repo.count_active_admins("o", "ns") == 0
    (sql,) = ch.sql
    assert "status = 'active'" in sql and "status = ''" not in sql


async def test_count_active_admins_leaves_nobody_out(ch: _Recorder) -> None:
    """Fails when the count the last-admin guards send gains a `NOT IN`, or a parameter
    it does not bind."""
    from server.identity.store import grants as grants_repo

    assert await grants_repo.count_active_admins("o", "ns") == 0
    (sql,), (params,) = ch.sql, ch.params
    assert "NOT IN" not in sql and "subs" not in sql
    assert params == {"org": "o", "ns": "ns"}


async def test_active_admin_subjects_leaves_out_subjects_lower_cased(ch: _Recorder) -> None:
    """Fails when the subjects left out are compared as stored, so a grant spelled in
    another case is named, when the read stops skipping pending and revoked rows, or
    when it names a service account's grant, whose holder publishes nothing that needs a
    person."""
    from server.identity.store import grants as grants_repo

    left_out = ["Alice@Example.com", "sa:Nightly"]
    assert await grants_repo.active_admin_subjects("o", "ns", excluding=left_out, limit=4) == []
    (sql,), (params,) = ch.sql, ch.params
    assert "lower(subject) NOT IN {subs:Array(String)}" in sql
    assert "role = 'admin'" in sql and "revoked_at IS NULL AND status = 'active'" in sql
    assert "NOT startsWith(lower(subject), 'sa:')" in sql
    assert params == {
        "org": "o",
        "ns": "ns",
        "n": 4,
        "subs": ["alice@example.com", "sa:nightly"],
    }


@pytest.mark.usefixtures("no_directory_ties")
async def test_leave_refuses_the_last_live_admin(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core.errors import PreconditionFailedError
    from server.identity.api.models import NamespaceLeaveInput
    from server.identity.app import namespace_membership as namespace
    from server.identity.domain.grants import GrantState
    from server.identity.store import grants as grants_repo

    async def active(*_a: Any, **_k: Any) -> GrantState:
        return GrantState.from_row({"role": "admin", "status": "active"})

    async def one_admin(*_a: Any, **_k: Any) -> int:
        return 1

    monkeypatch.setattr(grants_repo, "find_any_grant", active)
    monkeypatch.setattr(grants_repo, "find_active_grant", active)
    monkeypatch.setattr(grants_repo, "count_active_admins", one_admin)
    monkeypatch.setattr(namespace, "get_client", lambda: _Recorder())
    with pytest.raises(PreconditionFailedError):
        await namespace.handle_namespace_leave(
            NamespaceLeaveInput(org="o", namespace="ns", subject="eve")
        )
