"""memory.instructions_sync: which memories a repository's instruction files carry.

The store, the head read and the namespace checks are replaced by `World`, which keeps the
refs table in memory and reads it back as `FINAL` would (the newest version of each key).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core.errors import ValidationError
from server.memory.api.models_instructions import InstructionMarker, InstructionsSyncInput
from server.memory.api.ops_instructions import _sync_audit_subject, memory_instructions_sync
from server.memory.app import instruction_hide, instructions
from server.memory.domain.instruction_lines import NIL_ID, id12, marker_for
from server.memory.store.instructions import Located, LocateTooBroad, MemoryRef, RefRow
from server.observability import degradations
from server.operations.base import Role
from tests.unit.clock_fake import ManualClock

ORG = "acme"
TAG = "repo:0123456789"
REPO = "0123456789"
NOW = 1_800_000_000.0
NOW_MS = int(NOW * 1000)
C1, C2, C3 = "1" * 40, "2" * 40, "3" * 40
T1, T2, T3 = int(NOW) - 300, int(NOW) - 200, int(NOW) - 100
H1, H2 = "a" * 8, "b" * 8
BOTH = ("claude-code", "codex")


def mid(i: int) -> str:
    return f"{i:08x}-aaaa-4bbb-8ccc-dddddddddddd"


def head(memory_id: str, *, status: str = "active", tagged: bool = True) -> dict[str, Any]:
    """A key's head as `guidance_heads` reads it."""
    return {
        "memory_id": memory_id,
        "status": status,
        "tags": [TAG] if tagged else [],
        "tombstoned_at": None,
    }


def marker(
    i: int, sha: str = H1, path: str = "AGENTS.md", loaded_by: Sequence[str] = BOTH
) -> InstructionMarker:
    return InstructionMarker(
        marker=marker_for(mid(i), sha + "0" * 56), path=path, loaded_by=list(loaded_by)
    )


@dataclass
class World:
    """The refs table, the memories a locate finds, and the namespaces the token reaches."""

    table: list[RefRow] = field(default_factory=list)
    located: list[Located] = field(default_factory=list)
    heads: dict[tuple[str, ...], Any] = field(default_factory=dict)
    locates: list[tuple[list[str], list[str]]] = field(default_factory=list)
    inserts: list[list[RefRow]] = field(default_factory=list)
    reaches: list[tuple[str, Role]] = field(default_factory=list)
    too_broad: bool = False
    writable: set[str] = field(default_factory=lambda: {"P"})
    readable: set[str] = field(default_factory=set)
    unverified: set[str] = field(default_factory=set)
    taken_up: list[str] = field(default_factory=list)

    # ---- setup

    def memory(self, i: int, ns: str = "P", *, status: str = "active", tagged: bool = True) -> None:
        """A memory of `ns` tagged for the repository, as a locate and a head read find it."""
        self.located.append(
            Located(
                namespace=ns,
                agent="a",
                user_id="u",
                session_id="-",
                memory_key=f"k{i}",
                memory_id=mid(i),
                tags=(TAG,),
                status="active",
                live=True,
                reinforcement_count=0,
                updated_at=datetime(2026, 12, 1, tzinfo=UTC),
            )
        )
        self.heads[(ORG, ns, "a", "u", "-", f"k{i}")] = head(mid(i), status=status, tagged=tagged)

    def ref(self, i: int, ns: str = "P", **kw: Any) -> RefRow:
        row = RefRow(
            namespace=ns,
            memory_id=mid(i),
            agent="a",
            user_id="u",
            session_id="-",
            memory_key=f"k{i}",
            **({"content_sha8": H1, "path": "AGENTS.md", "version": 1} | kw),
        )
        self.table.append(row)
        return row

    def watermark(self, ns: str, committed_at: int) -> None:
        self.table.append(
            RefRow(namespace=ns, memory_id=NIL_ID, state="synced", committed_at=committed_at)
        )

    def latest(self) -> dict[tuple[str, str], RefRow]:
        """The table as `FINAL` reads it: the newest version of each key."""
        out: dict[tuple[str, str], RefRow] = {}
        for r in self.table:
            if r.key not in out or r.version >= out[r.key].version:
                out[r.key] = r
        return out

    def row(self, i: int, ns: str = "P") -> RefRow:
        return self.latest()[(ns, mid(i))]

    # ---- the replaced store and checks

    async def refs_for_repo(self, org: str, repo_id: str) -> dict[tuple[str, str], RefRow]:
        assert (org, repo_id) == (ORG, REPO)
        return self.latest()

    async def insert_refs(self, org: str, repo_id: str, rows: Sequence[RefRow]) -> None:
        assert (org, repo_id) == (ORG, REPO)
        self.inserts.append(list(rows))
        self.table.extend(rows)

    async def locate_repo_keys(
        self,
        org: str,
        namespaces: Sequence[str],
        repo_tag: str,
        *,
        scope: Any,
        prefixes: Sequence[str] = (),
    ) -> list[Located]:
        self.locates.append((list(namespaces), list(prefixes)))
        if self.too_broad:
            raise LocateTooBroad("Code: 158. DB::Exception: Limit for rows exceeded")
        return [
            r
            for r in self.located
            if r.namespace in namespaces and r.memory_id[:13] in prefixes and repo_tag in r.tags
        ]

    async def read_heads(self, keys: Sequence[tuple[str, ...]]) -> dict[Any, Any]:
        """`guidance_heads`: a key's head, a tombstoned one included."""
        return {k: self.heads[k] for k in keys if k in self.heads}

    async def row_reach(self, org: str, ns: str, role: Role = Role.VIEWER) -> bool | None:
        self.reaches.append((ns, role))
        if ns in self.unverified:
            return None
        if role == Role.WRITER:
            return ns in self.writable
        return ns in self.writable or ns in self.readable

    async def taken(self, org: str, home: str) -> list[str]:
        return list(self.taken_up)

    def viewer_checks(self) -> list[str]:
        return [ns for ns, role in self.reaches if role == Role.VIEWER]


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    w = World()
    monkeypatch.setattr(instructions, "store", w)
    monkeypatch.setattr(instructions, "guidance_heads", w.read_heads)
    monkeypatch.setattr(instructions, "row_reach", w.row_reach)
    monkeypatch.setattr(
        "server.identity.app.namespace_membership.taken_up_memory_namespaces", w.taken
    )
    monkeypatch.setattr(instructions.time, "time", ManualClock(t=NOW).time)
    degradations.begin()
    return w


async def sync(**kw: Any) -> Any:
    body: dict[str, Any] = {"org": ORG, "repo": TAG, "namespaces": ["P"]} | kw
    return await instructions.handle_instructions_sync(InstructionsSyncInput(**body))


# ---- markers at a commit


async def test_present_written_with_server_version(world: World) -> None:
    world.memory(1)
    out = await sync(commit=C1, committed_at=T1, repo_name="o/app", markers=[marker(1)])
    assert (out.applied, out.present, out.unmatched, out.reason) == (True, 1, 0, "")
    row = world.row(1)
    assert row == RefRow(
        namespace="P",
        memory_id=mid(1),
        agent="a",
        user_id="u",
        session_id="-",
        memory_key="k1",
        repo_name="o/app",
        path="AGENTS.md",
        content_sha8=H1,
        state="present",
        loaded_by=BOTH,
        commit=C1,
        committed_at=T1,
        version=NOW_MS,
    )
    wm = world.latest()[("P", NIL_ID)]
    assert (wm.state, wm.commit, wm.committed_at, wm.user_id, wm.memory_key) == (
        "synced",
        C1,
        T1,
        "-",
        "",
    )


async def test_content_sha8_comes_from_the_marker(world: World) -> None:
    world.memory(1)
    await sync(commit=C1, committed_at=T1, markers=[marker(1, sha=H2)])
    assert world.row(1).content_sha8 == H2


async def test_missing_marker_declines(world: World) -> None:
    world.memory(1)
    await sync(commit=C1, committed_at=T1, markers=[marker(1)])
    out = await sync(commit=C2, committed_at=T2, markers=[])
    assert (out.applied, out.declined) == (True, 1)
    row = world.row(1)
    assert (row.state, row.content_sha8, row.commit, row.loaded_by) == ("declined", H1, C2, BOTH)


async def test_watermark_is_per_namespace(world: World) -> None:
    """CI syncing T at C never stops a later sync of C from applying P."""
    world.writable = {"P", "T"}
    world.memory(1, "P")
    world.ref(2, "T", state="present")
    world.watermark("T", T1)
    out = await sync(
        namespaces=["P", "T"], commit=C1, committed_at=T1, markers=[marker(1), marker(2)]
    )
    assert (out.applied, out.present, out.unmatched) == (True, 1, 0)
    assert world.row(1, "P").state == "present"
    assert [r.namespace for r in world.inserts[0]] == ["P", "P"]  # the ref and P's watermark


async def test_watermark_row_written_per_applied_namespace(world: World) -> None:
    world.writable = {"P", "Q"}
    out = await sync(namespaces=["P", "Q"], commit=C1, committed_at=T1)
    assert out.applied
    assert sorted(r.namespace for r in world.inserts[0] if r.memory_id == NIL_ID) == ["P", "Q"]


async def test_watermark_version_is_its_commit_time(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two syncs of P overlap: both read no watermark, and the one at the older commit
    lands last with the later clock. P's watermark stays at the newer commit."""
    before = world.latest()
    await sync(commit=C2, committed_at=T2)

    async def read_before(org: str, repo_id: str) -> dict[tuple[str, str], RefRow]:
        return before

    monkeypatch.setattr(world, "refs_for_repo", read_before)
    monkeypatch.setattr(instructions.time, "time", ManualClock(t=NOW + 5).time)
    assert (await sync(commit=C1, committed_at=T1)).applied
    wm = world.latest()[("P", NIL_ID)]
    assert (wm.commit, wm.committed_at, wm.version) == (C2, T2, T2 * 1000)


async def test_unchanged_present_not_rewritten(world: World) -> None:
    world.memory(1)
    await sync(commit=C1, committed_at=T1, markers=[marker(1)])
    out = await sync(commit=C2, committed_at=T2, markers=[marker(1)])
    assert out.present == 0
    assert [r.memory_id for r in world.inserts[1]] == [NIL_ID]


async def test_older_commit_not_applied(world: World) -> None:
    world.memory(1)
    world.memory(2)
    world.ref(2)
    world.watermark("P", T2)
    out = await sync(commit=C1, committed_at=T1, markers=[marker(1)], declined=[marker(2, sha=H2)])
    assert (out.applied, out.present, out.declined, out.unmatched) == (False, 0, 1, 0)
    assert (mid(1), "P") not in {(r.memory_id, r.namespace) for r in world.table}
    assert world.row(2).declined_sha8 == H2


async def test_equal_committed_at_not_applied(world: World) -> None:
    world.memory(1)
    world.watermark("P", T1)
    out = await sync(commit=C2, committed_at=T1, markers=[marker(1)])
    assert not out.applied and world.inserts == []


async def test_future_committed_at_refused(world: World) -> None:
    world.memory(1)
    with pytest.raises(ValidationError, match="future"):
        await sync(commit=C1, committed_at=int(NOW) + 86_401, markers=[marker(1)])
    assert world.inserts == [] and world.reaches == []
    out = await sync(commit=C1, committed_at=int(NOW) + 86_400, markers=[marker(1)])
    assert out.present == 1


def test_commit_and_its_time_go_together() -> None:
    with pytest.raises(ValueError, match="go together"):
        InstructionsSyncInput(org=ORG, repo=TAG, commit=C1)
    with pytest.raises(ValueError, match="markers need the commit"):
        InstructionsSyncInput(org=ORG, repo=TAG, markers=[marker(1)])
    # A marker with no path would count as outside the loaded files and decline its ref.
    with pytest.raises(ValueError, match="markers need the path"):
        InstructionsSyncInput(
            org=ORG, repo=TAG, commit=C1, committed_at=T1, markers=[marker(1, path="")]
        )
    review = InstructionsSyncInput(
        org=ORG, repo=TAG, declined=[marker(1, path="")], kept=[marker(2, path="")]
    )
    assert (review.declined[0].path, review.kept[0].path) == ("", "")


async def test_markers_outside_loaded_paths_unmatched(world: World) -> None:
    world.memory(1)
    world.memory(2)
    out = await sync(
        commit=C1,
        committed_at=T1,
        markers=[marker(1, path="GEMINI.md"), marker(2, path=".claude/rules/db.md")],
    )
    assert (out.present, out.unmatched) == (1, 1)
    assert (mid(1), "P") not in {(r.memory_id, r.namespace) for r in world.table}


async def test_first_path_wins(world: World) -> None:
    world.memory(1)
    await sync(
        commit=C1,
        committed_at=T1,
        markers=[marker(1, sha=H2, path="sub/AGENTS.md"), marker(1, path="AGENTS.md")],
    )
    assert (world.row(1).path, world.row(1).content_sha8) == ("AGENTS.md", H1)


async def test_loaded_by_stored_and_compared(world: World) -> None:
    world.memory(1)
    await sync(commit=C1, committed_at=T1, markers=[marker(1, loaded_by=["codex"])])
    assert world.row(1).loaded_by == ("codex",)
    out = await sync(commit=C2, committed_at=T2, markers=[marker(1, loaded_by=["codex"])])
    assert out.present == 0
    out = await sync(
        commit=C3, committed_at=T3, markers=[marker(1, loaded_by=["codex", "claude-code"])]
    )
    assert out.present == 1 and world.row(1).loaded_by == BOTH


# ---- resolving a marker


async def test_unknown_prefix_located_once(world: World) -> None:
    world.memory(1)
    world.memory(2)
    world.memory(3)
    world.ref(3)
    await sync(commit=C1, committed_at=T1, markers=[marker(1), marker(2), marker(3)])
    assert world.locates == [(["P"], [mid(1)[:13], mid(2)[:13]])]
    assert {world.row(i).state for i in (1, 2, 3)} == {"present"}


async def test_no_locate_when_every_marker_has_a_ref(world: World) -> None:
    world.ref(1)
    out = await sync(commit=C1, committed_at=T1, markers=[marker(1)])
    assert out.unmatched == 0 and world.locates == []


@pytest.mark.parametrize("why", ["conflicted", "untagged", "tombstoned", "no_head", "restored"])
async def test_resolution_needs_active_tagged_head(world: World, why: str) -> None:
    world.memory(1, status="conflicted" if why == "conflicted" else "active")
    head_key = (ORG, "P", "a", "u", "-", "k1")
    if why == "untagged":
        world.heads[head_key]["tags"] = []
    if why == "tombstoned":  # deleted since: the head read keeps the tombstone
        world.heads[head_key]["tombstoned_at"] = datetime(2026, 12, 2, tzinfo=UTC)
    if why == "no_head":  # erased since
        del world.heads[head_key]
    if why == "restored":  # the key's head is another memory now
        world.heads[head_key]["memory_id"] = mid(9)
    out = await sync(commit=C1, committed_at=T1, markers=[marker(1)])
    assert (out.present, out.unmatched) == (0, 1)


async def test_a_prefix_two_memories_share_is_unmatched(world: World) -> None:
    world.memory(1)
    world.located.append(replace(world.located[0], memory_key="other"))
    world.heads[(ORG, "P", "a", "u", "-", "other")] = head(mid(1))
    out = await sync(commit=C1, committed_at=T1, markers=[marker(1)])
    assert (out.present, out.unmatched) == (0, 1)


async def test_restored_namespace_rows_apart(world: World) -> None:
    """A restore keeps memory ids: one id has a row in P and one in Q, and a sync of P
    touches only P's."""
    world.writable = {"P", "Q"}
    world.ref(1, "P")
    world.ref(1, "Q")
    out = await sync(commit=C1, committed_at=T1, markers=[marker(1)])
    assert out.unmatched == 0
    await sync(commit=C2, committed_at=T2, markers=[])
    assert (world.row(1, "P").state, world.row(1, "Q").state) == ("declined", "present")


async def test_a_marker_two_refs_share_declines_neither(world: World) -> None:
    """A restore keeps memory ids: with refs in P and Q, a sync of both at a commit that
    still holds the marker resolves it nowhere, and declines neither ref."""
    world.writable = {"P", "Q"}
    world.ref(1, "P", state="present")
    world.ref(1, "Q", state="kept")
    out = await sync(namespaces=["P", "Q"], commit=C1, committed_at=T1, markers=[marker(1)])
    assert (out.applied, out.declined, out.unmatched) == (True, 0, 1)
    assert (world.row(1, "P").state, world.row(1, "Q").state) == ("present", "kept")
    assert {r.memory_id for r in world.inserts[0]} == {NIL_ID}


async def test_markers_of_other_namespaces_not_located(world: World) -> None:
    """A team rule CI synced into T, which this token cannot write: unmatched, and no
    locate."""
    world.memory(2, "T")
    world.ref(2, "T")
    out = await sync(commit=C1, committed_at=T1, markers=[marker(2)])
    assert (out.applied, out.unmatched) == (True, 1)
    assert world.locates == []


async def test_unwritable_namespace_unmatched(world: World) -> None:
    """A memory in a namespace the token reads but cannot write answers as a random
    marker does, and nothing is written there."""
    world.readable = {"X"}
    world.memory(1, "X")
    out = await sync(namespaces=["P", "X"], commit=C1, committed_at=T1, markers=[marker(1)])
    random = await sync(namespaces=["P", "X"], commit=C2, committed_at=T2, markers=[marker(77)])
    assert (out.present, out.unmatched, out.reason) == (0, 1, "")
    assert (random.present, random.unmatched) == (0, 1)
    assert {r.namespace for r in world.table} == {"P"}
    # The marker resolves only in P; X is looked in only to name it to this reader.
    assert world.locates[0] == (["P"], [mid(1)[:13]])
    assert (out.unwritable_namespaces, random.unwritable_namespaces) == (["X"], [])


async def test_sync_locate_ceiling_answers_unmatched(world: World) -> None:
    world.memory(1)
    world.ref(2)
    world.too_broad = True
    out = await sync(commit=C1, committed_at=T1, markers=[marker(1), marker(2)])
    assert (out.reason, out.applied, out.present, out.unmatched) == ("", True, 1, 1)
    assert (world.row(2).state, world.row(2).commit) == ("present", C1)
    assert any("locate_too_broad" in note for note in degradations.current())


# ---- reviews: declined, kept, undeclined


async def test_declines_apply_without_commit(world: World) -> None:
    world.memory(1)
    out = await sync(declined=[marker(1)])
    assert (out.applied, out.declined) == (False, 1)
    row = world.row(1)
    assert (row.state, row.content_sha8, row.commit, row.committed_at) == ("declined", H1, "", 0)


async def test_later_write_wins(world: World) -> None:
    """A line declined, then merged after a reopen: the later sync writes present at a
    newer version, whatever the commit dates."""
    world.memory(1)
    await sync(declined=[marker(1)])
    declined = world.row(1)
    out = await sync(commit=C1, committed_at=T1, markers=[marker(1)])
    assert out.present == 1
    assert world.row(1).state == "present" and world.row(1).version > declined.version


async def test_kept_written(world: World) -> None:
    world.ref(1, state="present", loaded_by=("codex",))
    out = await sync(kept=[marker(1)])
    assert out.kept == 1
    row = world.row(1)
    assert (row.state, row.commit, row.loaded_by, row.path) == ("kept", "", ("codex",), "AGENTS.md")


async def test_kept_survives_present_sync(world: World) -> None:
    world.ref(1, state="kept")
    out = await sync(commit=C1, committed_at=T1, markers=[marker(1)])
    assert world.row(1).state == "kept" and out.present == 0
    await sync(commit=C2, committed_at=T2, markers=[marker(1, sha=H2)])
    assert (world.row(1).state, world.row(1).content_sha8) == ("present", H2)


async def test_declined_rewrite_survives_next_sync(world: World) -> None:
    """A decline of a memory whose line stays sets only `declined_sha8`; the next sync,
    which still finds the older line, keeps it."""
    world.ref(1, state="present")
    out = await sync(declined=[marker(1, sha=H2)])
    assert out.declined == 1
    row = world.row(1)
    assert (row.state, row.content_sha8, row.declined_sha8) == ("present", H1, H2)
    await sync(commit=C1, committed_at=T1, markers=[marker(1)])
    row = world.row(1)
    assert (row.state, row.content_sha8, row.declined_sha8) == ("present", H1, H2)


async def test_declined_without_ref_then_present_keeps_declined_hash(world: World) -> None:
    """A rewrite declined before its older line was ever synced stays declined once the
    older line is."""
    world.memory(1)
    await sync(declined=[marker(1, sha=H2)])
    await sync(commit=C1, committed_at=T1, markers=[marker(1)])
    row = world.row(1)
    assert (row.state, row.content_sha8, row.declined_sha8) == ("present", H1, H2)


async def test_carried_columns_on_every_write(world: World) -> None:
    world.ref(1, state="present", loaded_by=("claude-code",), declined_sha8=H2, repo_name="o/a")
    await sync(kept=[marker(1, path="")])
    row = world.row(1)
    assert (row.loaded_by, row.declined_sha8, row.repo_name, row.path) == (
        ("claude-code",),
        H2,
        "o/a",
        "AGENTS.md",
    )
    await sync(commit=C1, committed_at=T1, markers=[])
    row = world.row(1)
    assert (row.state, row.loaded_by, row.declined_sha8) == ("declined", ("claude-code",), H2)


WITH_USER_INFO = "https://ci:made-up@git.example/acme/api.git"
NAMED = "https://git.example/acme/api.git"


async def test_a_repo_name_is_stored_carried_and_answered_without_the_user_info_of_a_url(
    world: World,
) -> None:
    """Fails when a sync stores the user info of the URL sent as `repo_name`, when a sync
    that sends none carries a stored one forward with its user info, or when a memory
    read answers a stored ref's `repo_name` with it."""
    world.memory(1)
    await sync(commit=C1, committed_at=T1, repo_name=WITH_USER_INFO, markers=[marker(1)])
    assert world.row(1).repo_name == world.latest()[("P", NIL_ID)].repo_name == NAMED

    world.ref(2, state="present", repo_name=WITH_USER_INFO)
    await sync(kept=[marker(2, path="")])
    assert (world.row(2).state, world.row(2).repo_name) == ("kept", NAMED)

    world.ref(3, state="declined", repo_name=WITH_USER_INFO)
    await sync(undeclined=[id12(mid(3))])
    assert world.row(3).repo_name == NAMED

    stored = MemoryRef(
        repo_id="0123456789",
        repo_name=WITH_USER_INFO,
        path="AGENTS.md",
        commit=C1,
        state="present",
        content_sha8=H1,
        declined_sha8="",
    )
    answered = instructions._instruction_ref(stored, H1)
    assert answered.repo_name == NAMED and "made-up" not in answered.model_dump_json()


async def test_a_stored_repo_name_the_type_refuses_is_answered_empty(world: World) -> None:
    """Fails when a memory read answers a stored ref's `repo_name` that the wire type of
    a repository reference refuses (a value that is not read as a URL and may hold user
    info) as written, when a sync that sends no name writes it to the ref's row, when a
    decline of a line that stays or an undecline, which copy the stored row, write it,
    or when a sync that sends a name and builds the row stores another name."""
    refused = "ci:made-up@git.example/acme/api"
    stored = MemoryRef(
        repo_id="0123456789",
        repo_name=refused,
        path="AGENTS.md",
        commit=C1,
        state="present",
        content_sha8=H1,
        declined_sha8="",
    )
    answered = instructions._instruction_ref(stored, H1)
    assert answered.repo_name == "" and "made-up" not in answered.model_dump_json()

    world.ref(2, state="present", repo_name=refused)
    await sync(kept=[marker(2, path="")])
    assert (world.row(2).state, world.row(2).repo_name) == ("kept", "")

    world.ref(3, state="present", repo_name=refused)
    await sync(repo_name="acme/api", declined=[marker(3, sha=H2)])
    assert (world.row(3).declined_sha8, world.row(3).repo_name) == (H2, "")
    world.ref(4, state="declined", declined_sha8=H2, repo_name=refused)
    await sync(repo_name="acme/api", undeclined=[id12(mid(4))])
    assert (world.row(4).declined_sha8, world.row(4).repo_name) == ("", "")

    world.ref(5, state="present", repo_name=refused)
    await sync(repo_name="acme/api", kept=[marker(5, path="")])
    assert (world.row(5).state, world.row(5).repo_name) == ("kept", "acme/api")


async def test_one_row_per_key_per_insert(world: World) -> None:
    world.memory(1)
    await sync(commit=C1, committed_at=T1, markers=[marker(1)], declined=[marker(1, sha=H2)])
    keys = [r.key for r in world.inserts[0]]
    assert len(keys) == len(set(keys)) == 2
    row = world.row(1)
    assert (row.state, row.declined_sha8) == ("present", H2)


async def test_undeclined_clears_decline(world: World) -> None:
    world.ref(1, state="declined", declined_sha8=H2)
    out = await sync(undeclined=[id12(mid(1))])
    assert (out.undeclined, out.unmatched) == (1, 0)
    row = world.row(1)
    assert (row.state, row.content_sha8, row.declined_sha8) == ("declined", "", "")
    assert world.locates == []


async def test_undeclined_clears_declined_rewrite(world: World) -> None:
    world.ref(1, state="present", declined_sha8=H2)
    out = await sync(undeclined=[id12(mid(1))])
    assert out.undeclined == 1
    row = world.row(1)
    assert (row.state, row.content_sha8, row.declined_sha8) == ("present", H1, "")


async def test_undeclined_without_ref_unmatched(world: World) -> None:
    world.memory(1)
    out = await sync(undeclined=[id12(mid(1))])
    assert (out.undeclined, out.unmatched) == (0, 1)
    assert world.inserts == [] and world.locates == []


# ---- namespaces


async def test_no_namespace(world: World) -> None:
    out = await sync(namespaces=["Z"], commit=C1, committed_at=T1)
    assert (out.reason, out.refused_namespace) == ("no_namespace", "")
    assert world.inserts == []


async def test_not_writable_reason(world: World) -> None:
    world.readable = {"X"}
    out = await sync(namespaces=["Z", "X"], commit=C1, committed_at=T1, markers=[marker(1)])
    assert (out.reason, out.refused_namespace) == ("not_writable", "X")
    assert world.inserts == []


async def test_unverified_reach_fails_closed(world: World) -> None:
    world.unverified = {"P"}
    out = await sync(commit=C1, committed_at=T1)
    assert out.reason == "no_namespace" and world.inserts == []


async def test_optional_namespace_refused_is_skipped(world: World) -> None:
    world.readable = {"X"}
    out = await sync(optional_namespaces=["X", "Q"], commit=C1, committed_at=T1)
    assert (out.reason, out.applied) == ("", True)
    out = await sync(namespaces=["Z"], optional_namespaces=["P"], commit=C2, committed_at=T2)
    assert (out.reason, out.applied) == ("", True)


async def test_too_many_namespaces(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    world.writable = {f"n{i}" for i in range(17)}

    async def mine(org: str) -> list[str]:
        return sorted(world.writable)

    monkeypatch.setattr("server.auth.context.resolve_my_namespaces", mine)
    out = await sync(namespaces=[], commit=C1, committed_at=T1)
    assert out.reason == "too_many_namespaces" and world.inserts == []
    world.writable.discard("n0")
    out = await sync(namespaces=[], commit=C1, committed_at=T1)
    assert out.reason == "" and len(world.inserts[0]) == 16


async def test_a_soft_deleted_namespace_is_never_written_unasked(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The token may write all 17, but `namespace.delete` soft-deleted `n0`: a call that
    names none neither counts it toward the limit nor writes it."""
    world.writable = {f"n{i}" for i in range(17)}

    async def mine(org: str) -> list[str]:
        return sorted(world.writable)

    async def deleted(org: str) -> frozenset[str]:
        return frozenset({"n0"})

    monkeypatch.setattr("server.auth.context.resolve_my_namespaces", mine)
    monkeypatch.setattr("server.identity.app.namespace_kinds.deleted", deleted)
    out = await sync(namespaces=[], commit=C1, committed_at=T1)
    assert out.reason == "" and len(world.inserts[0]) == 16
    assert "n0" not in {r.namespace for r in world.inserts[0]}


async def test_taken_up_namespaces_written_when_writable(world: World) -> None:
    world.writable = {"P", "T"}
    world.taken_up = ["T"]
    world.memory(1, "T")
    out = await sync(include_taken_up=True, commit=C1, committed_at=T1, markers=[marker(1)])
    assert out.present == 1 and world.row(1, "T").state == "present"


async def test_sync_reports_unwritable_taken_up_namespace(world: World) -> None:
    world.readable = {"X"}
    world.taken_up = ["X"]
    world.memory(1, "X")
    world.memory(2, "P")
    out = await sync(
        include_taken_up=True, commit=C1, committed_at=T1, markers=[marker(1), marker(2)]
    )
    assert (out.reason, out.applied, out.present, out.unmatched) == ("", True, 1, 1)
    assert out.unwritable_namespaces == ["X"]
    assert {r.namespace for r in world.table} == {"P"}

    # X synced at the commit by a writer: its markers are recorded there.
    world.watermark("X", T1)
    out = await sync(include_taken_up=True, commit=C1, committed_at=T1, markers=[marker(1)])
    assert out.unwritable_namespaces == []


async def test_unwritable_from_an_undecline_needs_no_locate(world: World) -> None:
    world.readable = {"X"}
    world.taken_up = ["X"]
    world.ref(1, "X", state="declined")
    world.watermark("X", T3)
    out = await sync(include_taken_up=True, undeclined=[id12(mid(1))])
    assert (out.unmatched, out.unwritable_namespaces) == (1, ["X"])
    assert world.locates == []


@pytest.mark.parametrize("why", ["not_readable", "unverified"])
async def test_an_unreadable_taken_up_namespace_is_never_named(world: World, why: str) -> None:
    world.taken_up = ["X"]
    if why == "unverified":
        world.unverified = {"X"}
    world.memory(1, "X")
    out = await sync(include_taken_up=True, commit=C1, committed_at=T1, markers=[marker(1)])
    assert (out.unmatched, out.unwritable_namespaces) == (1, [])


async def test_unwritable_reads_nothing_when_the_refs_answer(world: World) -> None:
    """Every marker resolved, or a team marker whose ref sits in X with X synced at the
    commit: no viewer check and no locate."""
    world.readable = {"X"}
    world.taken_up = ["X"]
    world.ref(1, "P")
    world.ref(2, "X")
    world.watermark("X", T1)
    out = await sync(
        include_taken_up=True, commit=C1, committed_at=T1, markers=[marker(1), marker(2)]
    )
    assert (out.unmatched, out.unwritable_namespaces) == (1, [])
    assert world.viewer_checks() == [] and world.locates == []


async def test_sync_reports_unwritable_when_own_namespace_current(world: World) -> None:
    world.readable = {"X"}
    world.taken_up = ["X"]
    world.watermark("P", T1)
    world.memory(1, "X")
    for _ in range(2):  # a same-commit retry gets the same answer
        world.locates.clear()
        out = await sync(include_taken_up=True, commit=C1, committed_at=T1, markers=[marker(1)])
        assert (out.reason, out.applied, out.unmatched) == ("", False, 0)
        assert out.unwritable_namespaces == ["X"]
        assert world.locates == [(["X"], [mid(1)[:13]])]
    assert world.inserts == []

    # The marker's ref sits in X and X's watermark is older: named with no locate.
    world.ref(1, "X")
    world.locates.clear()
    out = await sync(include_taken_up=True, commit=C1, committed_at=T1, markers=[marker(1)])
    assert out.unwritable_namespaces == ["X"] and world.locates == []

    # X synced at the commit: nothing named, no viewer check, no locate.
    world.watermark("X", T1)
    world.reaches.clear()
    out = await sync(include_taken_up=True, commit=C1, committed_at=T1, markers=[marker(1)])
    assert out.unwritable_namespaces == []
    assert world.viewer_checks() == [] and world.locates == []


async def test_a_marker_whose_ref_sits_here_is_never_unwritable(world: World) -> None:
    world.readable = {"X"}
    world.taken_up = ["X"]
    world.watermark("P", T1)
    world.ref(1, "P")
    out = await sync(include_taken_up=True, commit=C1, committed_at=T1, markers=[marker(1)])
    assert out.unwritable_namespaces == [] and world.viewer_checks() == []


# ---- the op


def test_repo_given_as_a_remote_url_is_its_tag() -> None:
    from server.code.domain.index.remote import repo_tag

    url = "https://user:secret@github.com/Owner/App.git"
    assert instructions.normalise_repo(url) == repo_tag(url)
    assert instructions.normalise_repo(TAG) == TAG
    with pytest.raises(ValidationError) as e:
        instructions.normalise_repo("not a repository")
    assert "not a repository" not in str(e.value)


def test_audit_subject_compact() -> None:
    url = "https://user:secret@github.com/owner/app.git"
    body = InstructionsSyncInput(
        org=ORG, repo=url, commit=C1, committed_at=T1, markers=[marker(1)], declined=[marker(2)]
    )
    out = instructions.InstructionsSyncOutput(applied=True, present=1, declined=1)
    subject = _sync_audit_subject(body, out)
    assert subject == {
        "repo": instructions.normalise_repo(url),
        "commit": C1,
        "markers": 1,
        "declined": 1,
        "kept": 0,
        "undeclined": 0,
        "applied": True,
        "rows": 2,
    }
    assert "secret" not in str(subject) and "loom:" not in str(subject)


def test_the_op_is_a_row_scoped_audited_write() -> None:
    """The transport asks for VIEWER so that a token that writes nowhere is answered
    `not_writable`; the handler checks WRITER on each namespace it records in."""
    op = memory_instructions_sync
    assert (op.required_role, op.audit, op.writes, op.idempotent) == (Role.VIEWER, True, True, True)
    assert op.skip_namespace_authz and op.row_scoped and not op.session_content
    assert op.maturity == "experimental" and not op.read_only


async def test_forget_called(world: World) -> None:
    instruction_hide._ORG.put(ORG, False)
    instruction_hide._PRESENT.put((ORG, REPO), {})
    instruction_hide._PRESENT.put(("other", REPO), {})
    await sync(commit=C1, committed_at=T1)
    assert instruction_hide._ORG.get(ORG) is True
    assert (ORG, REPO) not in instruction_hide._PRESENT
    assert ("other", REPO) in instruction_hide._PRESENT
