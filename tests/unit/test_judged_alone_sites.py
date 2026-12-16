"""A site that skips a definition for being judged against no row under another key reads
`memory_types.judged_alone` (or `JUDGED_ALONE_TYPES`), so a requirement, hypothesis or
experiment row is skipped there too. Every definition test left under server/, in Python
or in SQL (`DEFINITION` bound as a parameter by name or by position, or a `memory_type`
compared with the literal 'definition'), is one about definitions alone, listed here with
why: a new cross-key site must choose."""

from __future__ import annotations

import re
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
_DEFINITION_TEST = re.compile(
    r"""(?<!def )\bis_definition\(|[!=]= DEFINITION\b|": DEFINITION\b|, DEFINITION\b|"""
    r"""memory_type !?= 'definition'"""
)

# path -> (count, why each test there is about definitions alone)
DEFINITION_ONLY: dict[str, tuple[int, str]] = {
    "server/memory/domain/memory_types.py": (
        2,
        "the definition predicates themselves, and the namespace-wide row test",
    ),
    "server/memory/domain/definition_review.py": (
        2,
        "a definition draft's review and its proposed definition/ key",
    ),
    "server/memory/domain/definition_disputes.py": (
        1,
        "a dispute between the claims of one defined term",
    ),
    "server/memory/domain/ask_definitions.py": (
        5,
        "memory.ask prints a definition's other claims under its line",
    ),
    "server/memory/domain/ask_budget.py": (
        1,
        "memory.ask counts the lines a definition's other claims take",
    ),
    "server/memory/app/search/dispute_mark.py": (
        1,
        "a search marks a disputed definition's hit",
    ),
    "server/memory/app/promote.py": (
        2,
        "a definition is promoted from its namespace-wide row with its names checked",
    ),
    "server/memory/app/learnings.py": (
        1,
        "a definition draft reaches memory only through memory.promote",
    ),
    "server/memory/app/dedup.py": (
        1,
        "a promoted definition names its draft only through an explicit candidate",
    ),
    "server/knowledge/app/correction_plan.py": (
        3,
        "a correction of the namespace-wide definition row the shared layer governs",
    ),
    "server/knowledge/app/corrections_apply.py": (
        2,
        "applying a correction of the namespace-wide definition row",
    ),
    "server/memory/store/shared.py": (
        2,
        "the promoted definitions of the shared layer, read by their term and aliases",
    ),
    "server/memory/store/pg_shared.py": (
        1,
        "the live definition heads of the shared layer, read by their names or whole",
    ),
    "server/memory/store/past_time.py": (
        1,
        "the shared definitions a read at a record bound serves",
    ),
    "server/memory/store/definition_claims.py": (
        1,
        "the namespace-wide definition heads a dispute check reads",
    ),
    "server/memory/store/curator.py": (
        2,
        "a definition that names a document as its source, for the citing scan",
    ),
}


def _sites() -> Counter[str]:
    found: Counter[str] = Counter()
    for path in sorted((ROOT / "server").rglob("*.py")):
        hits = len(_DEFINITION_TEST.findall(path.read_text()))
        if hits:
            found[str(path.relative_to(ROOT))] = hits
    return found


def test_every_definition_test_left_is_about_definitions_alone() -> None:
    assert _sites() == Counter({path: count for path, (count, _why) in DEFINITION_ONLY.items()})


def test_each_reason_says_why() -> None:
    for path, (_count, why) in DEFINITION_ONLY.items():
        assert len(why) >= 20, path


def test_the_pattern_finds_a_definition_test_and_not_its_declaration() -> None:
    assert _DEFINITION_TEST.findall("if is_definition(row) or memory_type == DEFINITION:") == [
        "is_definition(",
        "== DEFINITION",
    ]
    assert _DEFINITION_TEST.findall(
        """params={"type": DEFINITION} AND memory_type != 'definition'"""
    ) == ['": DEFINITION', "memory_type != 'definition'"]
    assert _DEFINITION_TEST.findall("return org, DEFINITION_KEY_PREFIX, end, DEFINITION") == [
        ", DEFINITION"
    ]
    assert not _DEFINITION_TEST.findall("def is_definition(row):\n    x != DEFINITION_KEY_PREFIX")
