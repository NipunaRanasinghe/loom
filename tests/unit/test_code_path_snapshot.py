"""The format of a shipped index (`server.code.domain.index.path_snapshot`): a record
built from store rows reads back equal, a line carries only the columns the format
ships, `check` refuses what the apply must not write, the part encoder and decoder are
each other's inverse within their caps, and a header that does not fit the running
process says which value differs."""

from __future__ import annotations

import base64
import dataclasses
import gzip
import hashlib
import json
import uuid
from typing import Any

import pydantic
import pytest

from server.code.app.index import history_bound
from server.code.domain.index import path_snapshot as fmt
from server.settings import settings
from tests.unit import code_paths_kit as kit


def _text(value: Any) -> Any:
    """A store value as the format ships it."""
    if isinstance(value, bytes):
        return value.decode().rstrip("\x00")
    return str(value) if isinstance(value, uuid.UUID) else value


def test_a_record_round_trips_the_store_rows() -> None:
    record = kit.store_record()
    (line,) = fmt.encode_lines([record])
    assert line.endswith(b"\n") and line.count(b"\n") == 1
    again, why = fmt.parse_line(line)
    assert again == record and why == ""

    # every column the format ships equals the store row's, as text
    rows = kit.STORE_ROWS
    assert isinstance(again, fmt.PathSnapshot) and again.file is not None
    for name in fmt.FileRecord.model_fields:
        assert getattr(again.file, name) == _text(rows["file"][name]), name
    for field, model in (
        ("chunks", fmt.ChunkRecord),
        ("symbols", fmt.SymbolRecord),
        ("edges", fmt.EdgeRecord),
        ("misses", fmt.MissRecord),
        ("guards", fmt.GuardRecord),
        ("facets", fmt.FacetRecord),
    ):
        (shipped,), (stored,) = getattr(again, field), rows[field]
        for name in model.model_fields:
            assert getattr(shipped, name) == _text(stored[name]), f"{field}.{name}"
    # the names the key-diffs read
    assert again.symbols[0].id == "s:add" and again.facets[0].kind == "tag"
    assert [r.path for r in (*again.edges, *again.misses, *again.guards)] == [kit.PATH] * 3
    assert again.facets[0].indexed_commit == ""  # NUL padding is no commit

    # and the line holds nothing else: no tenant, version, label, vector or row path
    sent = json.loads(line)
    assert set(sent) == {"path", "file", "chunks", "symbols", "edges", "misses", "guards", "facets"}
    for field in ("chunks", "symbols", "edges", "misses", "guards", "facets"):
        assert not {
            "org",
            "namespace",
            "version",
            "created_at",
            "tombstoned_at",
            "embedding",
            "embedding_model",
            "embedding_dim",
            "tier",
            "path",
        } & set(sent[field][0]), field
    assert "org" not in sent["file"] and "path" not in sent["file"]


def test_a_deleted_path_and_the_live_paths_are_lines_of_their_own() -> None:
    lines = list(
        fmt.encode_lines([fmt.deleted_record("src/old.py"), *fmt.live_path_lines(["a", "b"])])
    )
    assert lines == [b'{"path":"src/old.py","deleted":true}\n', b'{"live_paths":["a","b"]}\n']
    gone, listed = (fmt.parse_line(line)[0] for line in lines)
    assert isinstance(gone, fmt.PathSnapshot) and gone.deleted and gone.file is None
    assert isinstance(listed, fmt.LivePaths) and listed.live_paths == ["a", "b"]
    # a list as another encoder may space it
    spaced = fmt.parse_line(b' { "live_paths" : ["a"] }')
    assert spaced == (fmt.LivePaths(live_paths=["a"]), "")
    many = list(fmt.live_path_lines(str(i) for i in range(fmt.LIVE_PATHS_PER_LINE + 1)))
    assert [len(m.live_paths) for m in many] == [fmt.LIVE_PATHS_PER_LINE, 1]
    assert list(fmt.live_path_lines([])) == []


def _line(**changes: Any) -> bytes:
    """The stored record's line with `changes` merged in: a top-level key, or
    `<list>.<key>` on the list's first row, or `file.<key>`."""
    sent = json.loads(next(iter(fmt.encode_lines([kit.store_record()]))))
    for where, value in changes.items():
        head, _, key = where.partition(".")
        if not key:
            sent[head] = value
        elif head == "file":
            sent["file"][key] = value
        else:
            sent[head][0][key] = value
    return json.dumps(sent).encode()


@pytest.mark.parametrize(
    "where",
    [
        "org",
        "namespace",
        "version",
        "file.org",
        "file.version",
        "file.path",
        "chunks.namespace",
        "chunks.version",
        "chunks.embedding",
        "chunks.embedding_model",
        "chunks.embedding_dim",
        "chunks.path",
        "symbols.tier",
        "symbols.path",
        "symbols.tombstoned_at",
        "edges.tier",
        "edges.path",
        "misses.path",
        "guards.path",
        "facets.path",
        "facets.created_at",
    ],
)
def test_a_line_with_a_column_the_format_does_not_ship_is_refused(where: str) -> None:
    value: Any = [0.5] if where.endswith("embedding") else "other/path.py"
    record, why = fmt.parse_line(_line(**{where: value}))
    field = where.replace(".", ".0.") if not where.startswith("file.") else where
    # the field, never its value
    assert record is None and why == f"not a path record (at {field}: extra_forbidden)"


@pytest.mark.parametrize(
    ("change", "where"),
    [
        ({"chunks.start_line": "3"}, "chunks.0.start_line: int_type"),
        ({"chunks.start_line": -1}, "chunks.0.start_line: greater_than_equal"),
        ({"chunks.start_line": 2**32}, "chunks.0.start_line: less_than_equal"),
        ({"chunks.kind": "method"}, "chunks.0.kind: literal_error"),
        ({"file.chunk_count": 65536}, "file.chunk_count: less_than_equal"),
        ({"edges.edge_kind": "imports"}, "edges.0.edge_kind: literal_error"),
        ({"misses.candidates": 70000}, "misses.0.candidates: less_than_equal"),
        ({"misses.disposition": "resolved"}, "misses.0.disposition: literal_error"),
        ({"guards.site_guards": [[256]]}, "guards.0.site_guards.0.0: less_than_equal"),
        ({"facets.ordinal": 65536}, "facets.0.ordinal: less_than_equal"),
        ({"deleted": "no"}, "deleted: bool_type"),
        ({"path": 7}, "path: string_type"),
    ],
)
def test_a_value_its_column_cannot_hold_is_refused(change: dict[str, Any], where: str) -> None:
    assert fmt.parse_line(_line(**change)) == (None, f"not a path record (at {where})")


def test_a_line_that_is_no_json_object_is_refused() -> None:
    for line in (b"", b"[]", b'{"path": "a"', b"\xff\xfe"):
        record, why = fmt.parse_line(line)
        assert record is None and why.startswith("not a path record (at "), line
    listed = fmt.parse_line(b'{"live_paths": [1]}')
    assert listed == (None, "not a path record (at live_paths.0: string_type)")


def _with(record: fmt.PathSnapshot, **changes: Any) -> fmt.PathSnapshot:
    """The record rebuilt with `changes`: `path`, `deleted`, `file`, or `<list>.<key>`
    on the list's first row."""
    data = record.model_dump()
    for where, value in changes.items():
        head, _, key = where.partition(".")
        if not key:
            data[head] = value
        elif head == "file":
            data["file"][key] = value
        else:
            data[head][0][key] = value
    return fmt.PathSnapshot.model_validate(data)


def test_record_problem_names_a_bad_path_hash_or_commit() -> None:
    good = kit.store_record()
    unstamped = {"file.indexed_commit": "", "file.blob_sha": "", "path": "a b/ü.py"}
    for fine in (good, fmt.deleted_record("src/old.py"), _with(good, **unstamped)):
        assert fmt.record_problem(fine) == ""

    for path, why in (
        ("", "names no path"),
        ("/etc/passwd", "the path is absolute"),
        ("src/../../etc/passwd", "`..` segment"),
        ("./src/a.py", "`.` or `..` segment"),
        ("src//a.py", "an empty"),
        ("src/a.py/", "an empty"),
        ("src/\x00a.py", "holds a NUL"),
        ("a/" * 2048 + "b", "longer than 4096"),
    ):
        assert why in fmt.record_problem(_with(good, path=path)), path[:40]

    bad_hash = "0" * 64
    for change, field in (
        ({"chunks.content_hash": bad_hash}, "chunks.0.content_hash"),
        ({"chunks.content": "def add(a, b):\n    return a - b\n"}, "chunks.0.content_hash"),
        ({"chunks.chunk_id": "not-a-uuid"}, "chunks.0.chunk_id"),
        ({"chunks.chunk_id": good.chunks[0].chunk_id.upper()}, "chunks.0.chunk_id"),
        ({"chunks.chunk_id": good.chunks[0].chunk_id.replace("-", "")}, "chunks.0.chunk_id"),
        ({"chunks.indexed_commit": "HEAD"}, "chunks.0.indexed_commit"),
        ({"file.indexed_commit": "--output=/tmp/x"}, "file.indexed_commit"),
        ({"file.indexed_commit": "C" * 40}, "file.indexed_commit"),
        ({"file.blob_sha": "abc"}, "file.blob_sha"),
        ({"file.content_hash": "a" * 40}, "file.content_hash"),
        ({"symbols.indexed_commit": "a" * 39}, "symbols.0.indexed_commit"),
        ({"edges.indexed_commit": "main"}, "edges.0.indexed_commit"),
        ({"misses.indexed_commit": "a" * 41}, "misses.0.indexed_commit"),
        ({"guards.indexed_commit": "x" * 40}, "guards.0.indexed_commit"),
        ({"facets.indexed_commit": "0"}, "facets.0.indexed_commit"),
    ):
        message = fmt.record_problem(_with(good, **change))
        assert message == f"{kit.PATH}: {field} is not what its column holds"

    no_row = f"{kit.PATH}: a deleted path carries no row"
    assert fmt.record_problem(_with(good, deleted=True)) == no_row
    assert fmt.record_problem(_with(fmt.deleted_record("a.py"), file={})) == (
        "a.py: a deleted path carries no row"
    )
    assert fmt.record_problem(_with(good, file=None)) == (
        f"{kit.PATH}: a path snapshot carries its file row"
    )
    crowded = good.model_copy(update={"facets": [good.facets[0]] * 65536})
    assert fmt.record_problem(crowded) == f"{kit.PATH}: facets holds more than 65535 rows"


def test_slice_parts_fit_the_part_size_and_rebuild_the_body() -> None:
    record = kit.store_record()
    records = [record.model_copy(update={"path": f"src/f{i}.py"}) for i in range(300)]
    body = b"".join(fmt.encode_lines(records))
    longest = max(len(line) for line in fmt.encode_lines(records))
    part_chars = 256  # a part holds less than one line, so parts cut lines
    payloads = list(fmt.slice_parts(fmt.encode_lines(records), part_chars))
    assert len(payloads) > 300 and longest > part_chars
    assert all(len(p) <= part_chars for p in payloads)
    assert all(fmt.part_problem(p) == "" for p in payloads)
    slices = [fmt.decode_part(p) for p in payloads]
    assert b"".join(slices) == body
    assert any(not s.endswith(b"\n") for s in slices)

    # one part holds a body under the part size, and the same body gives the same parts
    (whole,) = fmt.slice_parts(fmt.encode_lines(records), fmt.MAX_PART_CHARS)
    assert fmt.decode_part(whole) == body
    assert list(fmt.slice_parts(fmt.encode_lines(records), part_chars)) == payloads
    # an empty body is one part
    (empty,) = fmt.slice_parts(iter(()), 4096)
    assert fmt.decode_part(empty) == b"" and fmt.part_problem(empty) == ""
    # text that does not compress still fits its part
    noise = hashlib.sha256(b"seed").digest() * 4096
    cut = list(fmt.slice_parts([base64.b85encode(noise) + b"\n"], 1024))
    assert all(len(p) <= 1024 for p in cut)
    assert b"".join(fmt.decode_part(p) for p in cut) == base64.b85encode(noise) + b"\n"

    for size in (0, fmt.MIN_PART_CHARS - 1, fmt.MAX_PART_CHARS + 1):
        with pytest.raises(ValueError, match="a part is 64"):
            list(fmt.slice_parts([b"{}\n"], size))


def _payload(data: bytes) -> str:
    return base64.b64encode(data).decode()


def test_decode_part_refuses_what_is_not_one_gzip_member_or_inflates_too_far(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    member = gzip.compress(b'{"path":"a"}\n')
    assert fmt.decode_part(_payload(member)) == b'{"path":"a"}\n'
    for payload, why in (
        ("not base64 !", "not base64 text"),
        (_payload(member)[:-1], "not base64 text"),
        (_payload(b'{"path":"a"}\n'), "not a gzip member"),
        (_payload(member[: len(member) // 2]), "not one complete gzip member"),
        (_payload(member + member), "bytes after its gzip member"),
        (_payload(member + b"x"), "bytes after its gzip member"),
        (_payload(b""), "not one complete gzip member"),
    ):
        with pytest.raises(ValueError, match=why):
            fmt.decode_part(payload)

    monkeypatch.setattr(fmt, "MAX_DECODED_PART_BYTES", 1000)
    assert fmt.decode_part(_payload(gzip.compress(b"x" * 1000))) == b"x" * 1000
    with pytest.raises(ValueError, match="inflates past 1000 bytes"):
        fmt.decode_part(_payload(gzip.compress(b"x" * 1001)))
    with pytest.raises(ValueError, match="inflates past 1000 bytes"):
        fmt.decode_part(_payload(gzip.compress(b"x" * 50_000_000)))


def test_a_part_is_judged_without_inflating_it(monkeypatch: pytest.MonkeyPatch) -> None:
    bomb = _payload(gzip.compress(b"x" * 50_000_000))
    assert fmt.part_problem(bomb) == ""  # the apply's decoder stops it, not the upload
    assert fmt.part_problem("not base64 !") == "the part is not base64 text"
    assert fmt.part_problem(_payload(b"plain text")) == "the part is not a gzip member"
    assert fmt.part_problem("") == "the part is not a gzip member"
    monkeypatch.setattr(fmt, "MAX_PART_CHARS", 16)
    assert fmt.part_problem("A" * 17) == "a part is at most 16 characters; this one is 17"


def test_mismatch_names_the_first_difference_and_both_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = kit.entry()
    ours = kit.header(cfg)
    assert fmt.mismatch(ours, cfg) == ""

    def differs(**changes: Any) -> str:
        return fmt.mismatch(ours.model_copy(update=changes), cfg)

    assert differs(format_version=2) == (
        "the indexer's format_version is 2 and this deployment's is 1"
    )
    assert differs(build="0.0.1") == (
        f"the indexer's build is 0.0.1 and this deployment's is {ours.build}"
    )
    assert differs(extractor_stamp="feed") == (
        f"the indexer's extractor_stamp is feed and this deployment's is {ours.extractor_stamp}"
    )
    edge = ours.stage_stamps["edge"]
    assert differs(stage_stamps={**ours.stage_stamps, "edge": "0" * 16}) == (
        f"the indexer's extractor_stamp_edge is {'0' * 16} and this deployment's is {edge}"
    )
    without = {k: v for k, v in ours.stage_stamps.items() if k != "guard"}
    assert differs(stage_stamps=without).startswith(
        "the indexer's extractor_stamp_guard is (unset) and this deployment's is "
    )
    cpp = ours.language_stamps["cpp"]
    assert differs(language_stamps={**ours.language_stamps, "cpp": "beef"}) == (
        f"the indexer's extractor_stamp_lang_cpp is beef and this deployment's is {cpp}"
    )
    # a shape key that differs, one the indexer lacks and one only it has
    assert differs(shape={**ours.shape, "code_chunk_max_chars": "4000"}) == (
        "the indexer's shape.code_chunk_max_chars is 4000 and this deployment's is "
        f"{settings.code_chunk_max_chars}"
    )
    lacking = {k: v for k, v in ours.shape.items() if k != "git_branch"}
    assert differs(shape=lacking) == (
        "the indexer's shape.git_branch is (unset) and this deployment's is \"main\""
    )
    assert differs(shape={**ours.shape, "code_zz_later": "true"}) == (
        "the indexer's shape.code_zz_later is true and this deployment's is (unset)"
    )
    # the first difference, in the order build, stamps, shape
    both = differs(build="0.0.1", shape={**ours.shape, "namespace": '"other"'})
    assert both.startswith("the indexer's build is 0.0.1")
    # the entry on this side: another namespace name is another chunk id
    assert fmt.mismatch(ours, kit.entry(namespace="code-y")) == (
        'the indexer\'s shape.namespace is "code-x" and this deployment\'s is "code-y"'
    )
    # another repository under the same namespace, branch and scope is another index:
    # another owner or name, and the same owner and name on another host
    other = kit.entry(repo="acme/other", git_remote="https://example.invalid/acme/other.git")
    assert fmt.mismatch(ours, other) == (
        "the indexer's shape.repo is \"example.invalid/acme/x\" and this deployment's is "
        '"example.invalid/acme/other"'
    )
    elsewhere = kit.entry(git_remote="git@git.example.test:acme/x.git")
    assert fmt.mismatch(ours, elsewhere) == (
        "the indexer's shape.repo is \"example.invalid/acme/x\" and this deployment's is "
        '"git.example.test/acme/x"'
    )
    # the same repository in another spelling is the same: case, `.git`, a credential
    for remote in ("https://Example.INVALID/Acme/X", "https://loom:s3cret@example.invalid/acme/x"):
        assert fmt.mismatch(ours, kit.entry(repo="Acme/X", git_remote=remote)) == ""
    # an indexer whose remote is a local mirror is read by its `repo`, as GitHub's: it
    # fits a serving entry that names the bare owner and name
    bare = kit.entry(git_remote="https://github.com/acme/x.git")
    for mirror in ("/srv/mirrors/x.git", "file:///srv/mirrors/x.git"):
        assert fmt.mismatch(kit.header(kit.entry(git_remote=mirror)), bare) == ""
    assert fmt.mismatch(ours, bare).startswith("the indexer's shape.repo is ")
    # a value too long for one sentence is cut
    long = fmt.mismatch(ours, kit.entry(exclude=tuple(f"vendor{i}/" for i in range(200))))
    assert long.startswith("the indexer's shape.exclude is [] and this deployment's is [")
    assert long.endswith("…") and len(long) < 260

    monkeypatch.setattr(fmt, "__version__", "9.9.9")
    assert fmt.mismatch(ours, cfg) == (
        f"the indexer's build is {ours.build} and this deployment's is 9.9.9"
    )
    assert fmt.refusal("why") == (
        "index shipment refused: why; run the indexer instance at this deployment's build "
        "with the same entry settings, then ship a complete snapshot"
    )


_ENTRY_CHANGES: dict[str, Any] = {
    "repo": "acme/other",
    "namespace": "code-y",
    "git_branch": "release",
    "path_prefixes": ("src/",),
    "exclude": ("vendor/",),
    "embed_exclude": ("tests/**",),
    "include_contrib_paths": ("contrib/lib",),
    "include_contrib": True,
    "exclude_generated": True,
    "ignore_file": "",
}
_SETTING_CHANGES: dict[str, Any] = {
    "code_chunk_max_chars": 4000,
    "code_ingest_max_file_bytes": 12345,
    "code_ingest_denylist_builtin": True,
    "code_sql_statement_records": True,
    "code_sql_chunk_target_chars": 777,
    "code_py_sql_islands": True,
    "code_sql_column_lineage": True,
    "code_shell_islands": True,
    "code_shell_chunk_target_chars": 888,
    "code_host_islands": True,
}


def test_shape_holds_the_entry_scope_and_the_row_shaping_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = kit.entry()
    base = fmt.shape_of(cfg)
    assert set(base) == {*_ENTRY_CHANGES, *_SETTING_CHANGES}
    assert all(json.loads(v) is not None or v == "null" for v in base.values())
    assert base["namespace"] == '"code-x"' and base["path_prefixes"] == "[]"
    # the remote's host and path, in lower case; never its credential
    assert base["repo"] == '"example.invalid/acme/x"'
    secret = dataclasses.replace(cfg, git_remote="https://loom:s3cret@Example.Invalid/acme/x.git")
    assert fmt.shape_of(secret) == base
    assert "s3cret" not in kit.header(secret).canonical() and "loom:" not in json.dumps(base)
    assert fmt.shape_of(dataclasses.replace(cfg, repo="ACME/X")) == base
    for name, value in _ENTRY_CHANGES.items():
        # the repository is read off the remote: another one has another remote
        fields = {"repo": value, "git_remote": f"https://example.invalid/{value}.git"}
        changed = fmt.shape_of(
            dataclasses.replace(cfg, **(fields if name == "repo" else {name: value}))
        )
        assert {k for k in base if changed[k] != base[k]} == {name}, name
    for name, value in _SETTING_CHANGES.items():
        if getattr(settings, name) == value:  # the default: any other value will do
            value = not value if isinstance(value, bool) else value + 1
        with monkeypatch.context() as m:
            m.setattr(settings, name, value)
            changed = fmt.shape_of(cfg)
        assert {k for k in base if changed[k] != base[k]} == {name}, name
    # order is no difference; what the entry does not index is not its shape
    reordered = dataclasses.replace(
        cfg, exclude=("b/", "a/"), path_prefixes=("lib/", "", "src/"), github_token="t"
    )
    assert fmt.shape_of(reordered) == fmt.shape_of(
        dataclasses.replace(cfg, exclude=("a/", "b/"), path_prefixes=("src/", "lib/"))
    )


def test_the_chain_is_as_long_as_the_history_bound_reads() -> None:
    assert fmt.CHAIN_MAX == history_bound.CHAIN_COMMITS


def test_a_header_is_a_delta_or_a_complete_snapshot_at_a_commit() -> None:
    cfg = kit.entry()
    complete = kit.header(cfg, chain=[(kit.COMMIT, 1700000000), (kit.BASE, 1699990000)])
    delta = kit.header(cfg, base_sha=kit.BASE, remote_head=kit.TIP, ahead=2)
    assert complete.complete and not delta.complete
    # the stored form reads back equal, and equal headers store alike
    for head in (complete, delta):
        assert fmt.PathsHeader.model_validate_json(head.canonical()) == head
        assert head.canonical() == kit.header(cfg, **head.model_dump()).canonical()
    assert json.loads(complete.canonical())["chain"][0] == [kit.COMMIT, 1700000000]

    def refused(**changes: Any) -> str:
        fields = {**complete.model_dump(), **changes}
        with pytest.raises(pydantic.ValidationError) as e:
            fmt.PathsHeader(**fields)
        return str(e.value.errors(include_url=False)[0]["msg"])

    assert "commit_sha must be 40 hex" in refused(commit_sha="--output=/tmp/x")
    assert "commit_sha must be 40 hex" in refused(commit_sha="abc1234")
    assert "commit_sha must be 40 hex" in refused(commit_sha="C" * 40)
    assert "base_sha must be 40 hex" in refused(base_sha="HEAD", complete=False)
    assert "remote_head must be 40 hex" in refused(remote_head="origin/main")
    assert "exactly one" in refused(base_sha=kit.BASE)  # a base and complete
    assert "exactly one" in refused(complete=False)  # neither
    assert "chain starts at commit_sha" in refused(chain=[(kit.BASE, 1)])
    assert "chain holds" in refused(chain=[(kit.COMMIT, 1), ("main", 2)])
    assert "chain holds" in refused(chain=[(kit.COMMIT, -1)])
    assert "shape holds" in refused(shape={"exclude": "x" * 4097})
    assert "stage_stamps holds" in refused(stage_stamps={"chunk": "x" * 65})
    for field, value in (
        ("total_parts", 0),
        ("total_parts", fmt.MAX_PARTS + 1),
        ("paths", -1),
        ("ahead", -2),
        ("build", ""),
        ("build", "x" * 65),
        ("chain", [(kit.COMMIT, 1)] * (fmt.CHAIN_MAX + 1)),
        ("shape", {str(i): "1" for i in range(65)}),
        ("org", "acme"),
        ("namespace", "code-x"),
    ):
        with pytest.raises(pydantic.ValidationError) as e:
            fmt.PathsHeader(**{**complete.model_dump(), field: value})
        assert e.value.errors()[0]["loc"] == (field,), field
