"""Exhaustive model: a working-memory block loses no write that committed across the full
stop that moves it to Postgres (server/memory/app/working_memory.py `_write_pg`,
server/memory/store/pg_working_memory.py, server/memory/app/working_memory_boot.py).

One block. First the earlier build serves alone: its writes run one at a time under the
block's lease, each an append of a new piece or a delete, which writes a tombstone; each
lands or stops before its insert. Then the boot copy runs with no process serving and copies
the block's live head into Postgres, a tombstone not at all. Then the Postgres build serves
alone, statement by statement under read committed, as Postgres runs them:

  INSERT ... ON CONFLICT (pk) DO UPDATE ... WHERE false (`upsert_lock`, what the build
      sends): waits while another transaction owns the row; then inserts a placeholder
      (version 0) when no row is committed, else locks the committed row. A row deleted
      while it waited sends it back to the insert. The head is then read under that lock.
  INSERT ... ON CONFLICT DO NOTHING (`do_nothing`): waits while another transaction
      inserted, updated or deleted the row; a row only locked is a conflict at once.
  SELECT ... FOR UPDATE: does not see another transaction's uncommitted insert; waits
      while another transaction locked, updated or deleted the row; once that one ends, a
      deleted row is skipped (no row) and an updated one followed and locked.

A Postgres write: its lock statements, then the change (an append adds its piece; a
delete that finds the placeholder rolls back and answers `deleted: false`), then UPDATE
or DELETE, then COMMIT, which may land with its answer lost. A writer may stop before
COMMIT. Up to three Postgres writers.

Guarantees: no writer's lock statements end with no row to change (NOROW), and at rest
the block Postgres holds is the replay, in commit order, of every write that committed in
either build (LOST): an append answered success is in it, and a delete answered success
removed what came before it. Variants that must fail: no copy (`no_copy`), a tombstone
copied as a live block (`copy_tombstone`), the placeholder insert followed by
`SELECT ... FOR UPDATE` (`do_nothing`: an append queued behind a delete finds no row), and
`SELECT ... FOR UPDATE` alone (`no_placeholder`: two first appends both find none).

Runs under `python3 -I tests/unit/test_working_memory_heads_model.py` as well as under
pytest.
"""

from __future__ import annotations

from collections import deque
from itertools import product

OLD_WRITES = 2  # the earlier build's writes before the stop
PG_WRITERS = 3

NOROW = "NOROW: a write's lock statements ended with no row to change"
LOST = "LOST: the block Postgres holds is not the replay of the writes that committed"

# Each broken variant, and the guarantee it must break.
BROKEN = {
    "no_copy": LOST,
    "copy_tombstone": LOST,
    "do_nothing": NOROW,
    "no_placeholder": NOROW,
}


def replay(log: tuple[tuple, ...]) -> frozenset[int] | None:
    """The block's pieces after the committed writes `log`; None once deleted."""
    value: frozenset[int] | None = None
    for op in log:
        value = (value or frozenset()) | {op[1]} if op[0] == "a" else None
    return value


def _old_build() -> set[tuple]:
    """Every (ClickHouse head, committed log) the earlier build can leave: the head is
    (pieces, tombstoned), and its writes run one at a time under the lease."""
    ends = set()
    for n in range(OLD_WRITES + 1):
        for ops in product(("a", "d"), repeat=n):
            for landed in product((True, False), repeat=n):
                head: tuple[frozenset[int], bool] | None = None
                log: tuple[tuple, ...] = ()
                for piece, (op, lands) in enumerate(zip(ops, landed, strict=True), start=-n):
                    if not lands:
                        continue
                    if op == "a":
                        pieces = head[0] if head and not head[1] else frozenset()
                        head = (pieces | {piece}, False)
                        log += (("a", piece),)
                    elif head and not head[1]:  # a delete of a missing block writes nothing
                        head = (head[0], True)
                        log += (("d",),)
                ends.add((head, log))
    return ends


def _copied(head: tuple | None, variant: str) -> tuple | None:
    """The row the boot copy commits: (version, pieces), or None."""
    if head is None or variant == "no_copy":
        return None
    pieces, tombstoned = head
    if tombstoned and variant != "copy_tombstone":
        return None
    return (1, pieces)


def run(variant: str = "design") -> tuple[bool, str | None, int]:
    """Explore every interleaving; (holds, the broken guarantee, states)."""
    total = 0
    for head, log in sorted(_old_build(), key=repr):
        ok, why, n = _explore(variant, _copied(head, variant), log)
        total += n
        if not ok:
            return False, why, total
    return True, None, total


def _explore(variant: str, start: tuple | None, old_log: tuple) -> tuple[bool, str | None, int]:
    stmts = variant if variant in ("do_nothing", "no_placeholder") else "upsert_lock"
    first = {"upsert_lock": "lock", "do_nothing": "ins", "no_placeholder": "sel"}[stmts]
    # (committed, owner, kind, tentative, writers, log, started); committed and tentative
    # are (version, pieces) or None; kind is what the owner did: lock, ins, upd or del; a
    # writer is (id, op, stage, head).
    init = (start, None, None, None, (), old_log, 0)
    seen = {init}
    queue = deque([init])

    def steps(s: tuple) -> list[tuple]:
        committed, owner, kind, tent, writers, log, started = s
        out: list[tuple] = []
        if started < PG_WRITERS:
            for op in (("a", started), ("d",)):
                w = (started, op, first, None)
                out.append((committed, owner, kind, tent, (*writers, w), log, started + 1))
        for i, (wid, op, stage, head) in enumerate(writers):
            rest = writers[:i] + writers[i + 1 :]
            mine = owner == wid

            def put(
                stage2=None,
                head2=None,
                owner2=owner,
                kind2=kind,
                tent2=tent,
                committed2=committed,
                log2=log,
                i=i,
                rest=rest,
                wid=wid,
                op=op,
            ):
                """The writer moved to `stage2` (gone with None), and the row's state."""
                ws = rest if stage2 is None else (*rest[:i], (wid, op, stage2, head2), *rest[i:])
                out.append((committed2, owner2, kind2, tent2, ws, log2, started))

            if stage != "commit":  # a stop before COMMIT rolls back
                if mine:
                    put(owner2=None, kind2=None, tent2=None)
                else:
                    put()
            if stage == "lock":
                if owner is None:
                    if committed is None:
                        put("change", (0, frozenset()), wid, "ins", (0, frozenset()))
                    else:
                        put("change", committed, wid, "lock", committed)
            elif stage == "ins":
                if owner is not None and kind in ("ins", "upd", "del"):
                    pass  # waits for the other transaction
                elif owner is None and committed is None:
                    put("sel", None, wid, "ins", (0, frozenset()))
                else:
                    put("sel")
            elif stage == "sel":
                if mine:
                    put("change", tent)
                elif (owner is not None and kind == "ins") or (owner is None and committed is None):
                    out.append(("NOROW",))
                elif owner is None:
                    put("change", committed, wid, "lock", committed)
            elif stage == "change":
                version, pieces = head
                if op[0] == "a":
                    after = (version + 1, pieces | {op[1]})
                    put("commit", head, wid, "upd", after)
                elif version == 0:
                    put(owner2=None, kind2=None, tent2=None)  # deleted: false, rolls back
                else:
                    put("commit", head, wid, "del", None)
            elif stage == "commit":  # lands, its answer heard or lost
                put(owner2=None, kind2=None, tent2=None, committed2=tent, log2=(*log, op))
        return out

    while queue:
        s = queue.popleft()
        if s[0] == "NOROW":
            return False, NOROW, len(seen)
        committed, owner, _, _, writers, log, _ = s
        if not writers and owner is None:
            if replay(log) != (None if committed is None else committed[1]):
                return False, LOST, len(seen)
        for nxt in steps(s):
            if nxt not in seen:
                seen.add(nxt)
                queue.append(nxt)
    return True, None, len(seen)


def test_the_design_holds() -> None:
    ok, why, states = run()
    assert ok, why
    assert states > 1000


def test_each_broken_variant_breaks_its_guarantee() -> None:
    for variant, guarantee in BROKEN.items():
        ok, why, _ = run(variant)
        assert not ok and why == guarantee, (variant, why)


if __name__ == "__main__":
    holds, broken, n = run()
    print("design:", "PASS" if holds else f"FAIL {broken}", f"({n} states)")
    for v in BROKEN:
        vok, vwhy, vn = run(v)
        print(f"  {v}:", "holds" if vok else f"refuted ({vwhy})", f"({vn} states)")
