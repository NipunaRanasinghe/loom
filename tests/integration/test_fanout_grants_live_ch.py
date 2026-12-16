"""A subject's grant map lists the same live grants as the grant read over its aliases, on a
real ClickHouse: the namespaces the map ranks above 0 (`context._granted_from`) equal
`context._granted_namespaces` over `aliases.subject_aliases`, the creator's joined in
for an inheriting service account. Under the Postgres authority the search fan-out takes
the first, and a ClickHouse-only deployment the second.

A defect these fail on: a map that admits a spelling the aliases leave out (an
unverified or deactivated account's email, a released alias), or leaves out one they
tie (an SSO-linked email, a subject in another case).

Skips without LOOM_CH_HOST.
"""

from __future__ import annotations

import functools
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from server.auth import aliases, context  # noqa: E402
from server.core import grant_cache  # noqa: E402
from tests.integration._in_process import run  # noqa: E402
from tests.integration._resources import unique_org  # noqa: E402


def _account(
    org: str,
    handle: str,
    email: str,
    *,
    password: str = "",
    active: bool = True,
    released: tuple[str, ...] = (),
) -> dict[str, Any]:
    return {
        "org": org,
        "namespace": f"personal-{handle}",
        "owner_email": handle,
        "contact_email": email,
        "password_hash": password,
        "active": active,
        "released_aliases": list(released),
    }


def _grant(
    org: str, namespace: str, subject: str, *, status: str = "active", revoked: bool = False
) -> dict[str, Any]:
    return {
        "org": org,
        "namespace": namespace,
        "subject": subject,
        "role": "viewer",
        "granted_by": "owner",
        "revoked_at": datetime.now(UTC).replace(tzinfo=None, microsecond=0) if revoked else None,
        "version": 1,
        "status": status,
    }


def _insert(ch_client: Any, table: str, rows: list[dict[str, Any]]) -> None:
    columns = list(rows[0])
    ch_client.insert(table, [[r[c] for c in columns] for r in rows], column_names=columns)


def test_the_map_and_the_alias_read_list_the_same_live_grants(ch_client: Any) -> None:
    org = unique_org("fanout-map")
    _insert(
        ch_client,
        "loom.namespaces",
        [
            _account(org, "ann", "ann@example.com"),  # an SSO account: verified
            _account(org, "bob", "bob@example.com", password="h"),  # self-signup: unverified
            _account(org, "cat", "cat@example.com", password="h"),  # linked below: verified
            _account(org, "dan", "dan@example.com", active=False),  # deactivated
            _account(org, "eve", "eve@example.com", released=("old@example.com",)),
        ],
    )
    _insert(
        ch_client,
        "loom.sso_links",
        [
            {
                "email": "cat@example.com",
                "org": org,
                "namespace": "personal-cat",
                "linked": 1,
                "linked_by": "owner",
                "linked_at": datetime.now(UTC),
                "version": 1,
            }
        ],
    )
    _insert(
        ch_client,
        "loom.namespace_grants",
        [
            _grant(org, "ann-own", "ann"),
            _grant(org, "ann-email", "ann@example.com"),
            _grant(org, "ann-case", "Ann"),
            _grant(org, "ann-pending", "ann", status="pending"),
            _grant(org, "ann-revoked", "ann", revoked=True),
            _grant(org, "bob-email", "bob@example.com"),
            _grant(org, "cat-email", "cat@example.com"),
            _grant(org, "dan-email", "dan@example.com"),
            _grant(org, "eve-old", "old@example.com"),
            _grant(org, "eve-own", "eve"),
            _grant(org, "bot-own", "sa:bot"),
        ],
    )
    # (subject, the inheriting creator whose grants it reads through) -> its live grants
    expected = {
        ("ann", None): {"ann-own", "ann-email", "ann-case"},
        ("ANN@example.com", None): {"ann-own", "ann-email", "ann-case"},
        ("bob", None): set(),
        ("cat", None): {"cat-email"},
        ("dan", None): set(),
        ("old@example.com", None): {"eve-old"},
        ("eve", None): {"eve-own"},
        ("sa:bot", "ann"): {"bot-own", "ann-own", "ann-email", "ann-case"},
    }

    async def both(subject: str, creator: str | None) -> tuple[set[str], set[str]]:
        holders = [subject, *([creator] if creator else [])]
        mapped = context._granted_from([await grant_cache.grant_map(org, s) for s in holders])
        spellings = [s for h in holders for s in await aliases.subject_aliases(org, h)]
        return mapped, await context._granted_namespaces(org, spellings)

    for (subject, creator), live in expected.items():
        mapped, read = run(functools.partial(both, subject, creator))
        assert mapped == read == live, (subject, mapped, read)
