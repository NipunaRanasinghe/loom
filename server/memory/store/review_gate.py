"""The read of the namespace review rule a commit function makes before its commit
section, and the writer it judges. The composition root supplies the writer: the store
cannot read the request's token."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from server.core import pg_mirrors
from server.core.error_summary import error_summary
from server.core.errors import OverloadedError
from server.core.repo_base import _CHClient, _default_client
from server.memory.domain import review_policy
from server.memory.domain.proposal_review import row_field
from server.memory.store.sql import _SEQUENTIAL

log = logging.getLogger("loom.memory.review_gate")

_writer: Callable[[], str] | None = None


def use_writer(writer: Callable[[], str] | None) -> None:
    """Hand in the request's writer (`server.wiring.wire`)."""
    global _writer
    _writer = writer


def writer() -> str:
    """Who the request writes as; '' where nothing is wired, which is not a person."""
    return _writer() if _writer is not None else ""


async def read(ch: _CHClient, org: str, namespaces: Sequence[str]) -> dict[str, str]:
    """The stored rule of each of `namespaces`, '' for one with no row, read from a
    replica that has every change of the rule."""
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        rows = await ch.query_all(
            "SELECT namespace, toString(review_policy) AS review_policy "
            "FROM loom.namespaces FINAL "
            "WHERE org = {org:String} AND namespace IN {namespaces:Array(String)} "
            "LIMIT {n:UInt32} " + _SEQUENTIAL,
            params={"org": org, "namespaces": list(namespaces), "n": len(namespaces)},
        )
    found = {str(r["namespace"]): str(r["review_policy"]) for r in rows}
    return {namespace: found.get(namespace, "") for namespace in namespaces}


async def _read_or_refuse(ch: _CHClient, org: str, namespaces: Sequence[str]) -> dict[str, str]:
    """`read`, refusing the write with 503 when it fails: an unread rule stores nothing."""
    try:
        return await read(ch, org, namespaces)
    except Exception as e:  # an unread rule refuses the write
        log.warning("review rule read failed: %s", error_summary(e))
        raise OverloadedError(review_policy.RULE_UNREAD, retry_after_s=1) from e


async def rule_of(ch: _CHClient, org: str, namespace: str) -> dict[tuple[str, str], str]:
    """The rule of one namespace, for an operation that decides on it before its commit.
    The operation holds the answer in `review_policy.known`, so the commit check of its
    writes reads the rule no second time. A failed read refuses the write with 503."""
    got = await _read_or_refuse(ch, org, [namespace])
    return {(org, namespace): got[namespace]}


def _asked(rows: Sequence[Mapping[str, Any]], writer: str) -> dict[str, set[str]]:
    """org -> the namespaces whose rule a commit of `rows` by `writer` is judged by:
    none for a person, inside the restore permit, or for a batch with no candidate."""
    asked: dict[str, set[str]] = {}
    if review_policy.is_person(writer) or review_policy.restoring_now():
        return asked
    for row in rows:
        if review_policy.candidate(row):
            asked.setdefault(str(row_field(row, "org")), set()).add(
                str(row_field(row, "namespace"))
            )
    return asked


def orgs_asked(rows: Sequence[Mapping[str, Any]], *, writer: str) -> list[str]:
    """The organisations `rules_for` reads a rule in for this batch."""
    return sorted(_asked(rows, writer))


async def rules_for(
    rows: Sequence[Mapping[str, Any]], *, writer: str, ch: _CHClient | None
) -> dict[tuple[str, str], str]:
    """The rule of every namespace the batch brings a candidate row to, for the commit
    check (`review_policy.enforce_policy`). The rules an operation already read
    (`review_policy.known`) are used as they are; the rest are read, one statement an
    organisation, through `ch` (the process's client when None). A failed read refuses
    the write with 503. It is never cached: a rule turned on holds for the next write."""
    known = review_policy.known_rules()
    rules: dict[tuple[str, str], str] = {}
    for org, namespaces in sorted(_asked(rows, writer).items()):
        unread = sorted(n for n in namespaces if (org, n) not in known)
        rules.update({(org, n): known[(org, n)] for n in namespaces if (org, n) in known})
        if not unread:
            continue
        got = await _read_or_refuse(ch or _default_client(), org, unread)
        rules.update({(org, n): rule for n, rule in got.items()})
    return rules
