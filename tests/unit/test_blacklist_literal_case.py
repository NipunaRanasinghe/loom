"""A literal never-save pattern (`substring`) matches a value in any case, and a regex as
written, on every path that checks one: the write path's matcher (`memory.set`,
`memory.update`, `memory.bulk_set`, proposals, copies, extraction and the derived-text
stores all call `blacklist_guard.find_match`), an import's source refusals
(`match_value`), and the sweep, in its SQL and in the matcher it judges the authority's
heads with.

These tests fail when "User prefers" refuses "User prefers tabs" but stores "user prefers
tabs", when a regex is folded, or when the sweep finds other rows than a write refuses."""

from __future__ import annotations

import json

import pytest

from server.memory.app import blacklist_guard as guard
from server.memory.app import blacklist_sweep as sweep


def _pattern(pattern: str, pattern_type: str = "substring") -> guard.BlacklistPattern:
    return guard.BlacklistPattern(
        pattern_id="p1",
        org="o",
        namespace="team",
        pattern=pattern,
        pattern_type=pattern_type,
        scope="namespace",
        reason="",
        compiled=guard.compile_regex(pattern) if pattern_type == "regex" else None,
    )


# Values as a write stores them: their JSON text.
_CASES = ["User prefers tabs", "user prefers tabs", "USER PREFERS TABS", "Our user Prefers it"]


@pytest.mark.parametrize("value", _CASES)
def test_a_literal_pattern_refuses_the_value_in_any_case(value: str) -> None:
    assert guard.match_value([_pattern("User prefers")], json.dumps(value)) is not None


def test_a_literal_pattern_still_needs_its_text() -> None:
    assert guard.match_value([_pattern("User prefers")], json.dumps("user preferences")) is None


def test_a_regex_is_matched_as_written() -> None:
    regex = _pattern("User prefers", "regex")
    assert guard.match_value([regex], json.dumps("User prefers tabs")) is not None
    assert guard.match_value([regex], json.dumps("user prefers tabs")) is None
    folded = _pattern("(?i)User prefers", "regex")
    assert guard.match_value([folded], json.dumps("user prefers tabs")) is not None


@pytest.mark.asyncio
async def test_the_write_path_refuses_the_value_in_any_case(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`find_match`, the check every write path makes, over the cached patterns."""

    async def _loaded(policy: object = None) -> None:
        return None

    monkeypatch.setattr(guard, "_ensure_loaded", _loaded)
    monkeypatch.setattr(guard, "_cache", [_pattern("User prefers")])
    for value in _CASES:
        hit = await guard.find_match(org="o", namespace="team", value=json.dumps(value))
        assert hit is not None and hit.pattern_id == "p1", value


def test_the_sweep_matches_a_literal_in_any_case_and_a_regex_as_written() -> None:
    where, _ = sweep.sweep_where("substring", "namespace", "team")
    assert "positionCaseInsensitiveUTF8(value, {pat:String}) > 0" in where
    assert "position(value," not in where
    where_re, _ = sweep.sweep_where("regex", "namespace", "team")
    assert "match(value, {pat:String})" in where_re
    literal = sweep._matcher("User prefers", "substring")
    assert all(literal(json.dumps(v)) for v in _CASES)
    assert not literal(json.dumps("user preferences"))
    regex = sweep._matcher("User prefers", "regex")
    assert regex(json.dumps("User prefers tabs")) and not regex(json.dumps("user prefers tabs"))
