"""The generated regions of docs/reference/ match the code they are rendered from."""

from __future__ import annotations

import re

import pytest

from scripts.codegen import docs_reference as gen
from server.operations.toolsets import CURATED_TOOLSETS, curated_roster

PAGES = sorted(p for p in gen.REFERENCE.glob("*.md") if gen.REGION.search(p.read_text()))


def test_every_renderer_has_a_page() -> None:
    names = {m.group("name") for p in PAGES for m in gen.REGION.finditer(p.read_text())}
    assert names == set(gen.RENDERERS), names ^ set(gen.RENDERERS)


@pytest.mark.parametrize("page", PAGES, ids=lambda p: p.name)
def test_generated_regions_are_current(page) -> None:
    text = page.read_text(encoding="utf-8")
    assert gen.render_page(text, {}) == text, (
        f"docs/reference/{page.name} is stale: run {gen.COMMAND}"
    )


def test_every_operation_has_a_row() -> None:
    from server.operations import registry

    text = (gen.REFERENCE / "operations.md").read_text(encoding="utf-8")
    missing = [op.name for op in registry.ALL_OPERATIONS if f"| [`{op.name}`](" not in text]
    assert not missing, missing


def test_every_group_field_page_is_current() -> None:
    pages = gen.render_group_pages()
    on_disk = {p.name for p in gen.GROUP_DIR.glob("*.md")}
    assert on_disk == set(pages), on_disk ^ set(pages)
    stale = [n for n, text in pages.items() if (gen.GROUP_DIR / n).read_text() != text]
    assert not stale, f"stale field pages {stale}: run {gen.COMMAND}"


def test_listed_under_all_column_matches_the_mcp_listing(monkeypatch) -> None:
    from server.operations import registry
    from server.operations.toolsets import _MCP_HIDDEN_OPS, SYNTHETIC_TOOL_OPS
    from server.settings import settings
    from server.transport.mcp_tools import listed_ops

    monkeypatch.setattr(settings, "mcp_code_tools", True)
    listed = {op.name for op in listed_ops("all")} | (SYNTHETIC_TOOL_OPS - _MCP_HIDDEN_OPS)
    wrong = [
        op.name
        for op in registry.ALL_OPERATIONS
        if gen._listed_under_all(op) != (op.name in listed)
    ]
    assert not wrong, wrong


def _tabled_ops(cell: str) -> set[str]:
    """The ops a reference cell names: `memory.set/update` is two ops of one family, and
    a bare `grep` after `code.search` is one more op of the family named before it."""
    ops: set[str] = set()
    family = ""
    for span in re.findall(r"`([^`]+)`", cell):
        head, *leaves = span.split("/")
        if "." in head:
            family = head.rsplit(".", 1)[0]
            ops.add(head)
        else:
            ops.add(f"{family}.{head}")
        ops.update(f"{family}.{leaf}" for leaf in leaves)
    return ops


@pytest.mark.parametrize("toolset", sorted(CURATED_TOOLSETS))
def test_the_mcp_reference_names_every_op_each_curated_roster_lists(toolset: str) -> None:
    page = (gen.REFERENCE / "mcp.md").read_text(encoding="utf-8")
    rows = dict(re.findall(r"^\| `(\w+)`\s*\|([^|]*)\|", page, re.MULTILINE))
    missing = curated_roster(toolset, code_tools=False) - _tabled_ops(rows[toolset])
    assert not missing, f"docs/reference/mcp.md: the `{toolset}` row leaves out {sorted(missing)}"


def test_status_switches_list_what_loads_false_not_what_is_declared_false(monkeypatch) -> None:
    """The conflict resolver is declared false and resolved on at load with a real
    provider; the env of the process that renders the page changes nothing."""
    from server.settings import Settings

    assert Settings.model_fields["memory_conflict_resolver_enabled"].default is False
    monkeypatch.setenv("LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED", "false")
    monkeypatch.setenv("LOOM_CODE_ORG_READABLE", "true")
    # Built under this env, not taken from a cache another test filled.
    gen._loaded_defaults.cache_clear()
    try:
        rendered = gen.render_status_switches()
    finally:
        gen._loaded_defaults.cache_clear()
    assert "`LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED`" not in rendered
    assert "| `LOOM_CODE_ORG_READABLE` |" in rendered


def test_status_ops_lists_each_experimental_op_once_and_counts_the_rest() -> None:
    from server.operations import registry

    groups = gen._op_groups()
    rendered = gen.render_status_ops().splitlines()
    total = len(registry.ALL_OPERATIONS)
    rows = {}
    for line in rendered:
        m = re.match(r"\| `([a-z_]+)` \| (\d+) \| (.*) \|$", line)
        if m:
            rows[m.group(1)] = (int(m.group(2)), re.findall(r"\[`([^`]+)`\]", m.group(3)))
    assert set(rows) == set(groups)
    for group, (stable, experimental) in rows.items():
        want = [op.name for op in groups[group] if op.maturity == "experimental"]
        assert experimental == want, group
        assert stable == len(groups[group]) - len(want), group
    listed = [name for _, names in rows.values() for name in names]
    assert sum(stable for stable, _ in rows.values()) + len(listed) == total
    assert rendered[0] == f"{total} operations, {len(listed)} of them experimental."


def _address_lines() -> dict[str, str]:
    """Each op's address line on its group page: the line that names its route and tool."""
    lines: dict[str, str] = {}
    for text in gen.render_group_pages().values():
        for m in re.finditer(r"^`POST /v1/(?P<op>[a-z0-9_.]+)` · .*$", text, re.MULTILINE):
            lines[m.group("op")] = m.group(0)
    return lines


def _mcp_serves_somewhere(op) -> bool:
    """Whether `tools/call` answers the op on some connection: any op MCP does not hide,
    a hidden one where the upload switch serves it, and a hidden read of the assistant
    toolset. Asked of the functions the transport calls, not of the generator."""
    from server.operations.toolsets import MCP_ASSISTANT_OPS, hidden_from_mcp

    if not hidden_from_mcp(op.name, code_upload_tools=True):
        return True
    return op.name in MCP_ASSISTANT_OPS and op.read_only


def test_no_mcp_tool_is_named_for_an_op_mcp_does_not_serve() -> None:
    """A line that carries `loom_<op>` for an op `tools/call` refuses on every connection
    sends a reader to a tool that does not exist; the index marks the same ops `hidden`."""
    from server.operations import registry
    from server.operations.toolsets import _MCP_HIDDEN_OPS

    lines = _address_lines()
    assert set(lines) == {op.name for op in registry.ALL_OPERATIONS}
    unserved = [op for op in registry.ALL_OPERATIONS if not _mcp_serves_somewhere(op)]
    assert unserved, "the registry has ops MCP hides everywhere"
    for op in registry.ALL_OPERATIONS:
        line = lines[op.name]
        if op in unserved:
            assert " · not served over MCP · " in line and "loom_" not in line, line
        else:
            assert f" · MCP `{op.mcp_tool_name}`" in line and "not served" not in line, line

    index = gen.render_operations()
    for op in registry.ALL_OPERATIONS:
        row = next(r for r in index.splitlines() if r.startswith(f"| [`{op.name}`]("))
        cell = row.split(" | ")[-2]
        assert (cell == "hidden") == (op.name in _MCP_HIDDEN_OPS), row
        assert cell in {"yes", "no", "hidden"}, row
    for intro in (index, gen.render_group("memory", gen._op_groups()["memory"])):
        assert "and, unless its line says otherwise, as the MCP tool `loom_<op>`" in intro


def test_an_op_served_in_one_place_names_the_place() -> None:
    """A hidden op one kind of connection serves names that connection: a bare tool name
    reads as a tool every connection calls, and no tool name as one none does."""
    from server.operations import registry
    from server.operations.toolsets import _MCP_HIDDEN_OPS
    from server.settings import Settings

    lines = _address_lines()
    assistant = " on the `assistant` toolset only · "
    upload = " where `LOOM_MCP_CODE_UPLOAD_TOOLS` is set · "
    assert "mcp_code_upload_tools" in Settings.model_fields  # the switch the line names
    assert f"MCP `loom_memory_search`{assistant}" in lines["memory.search"]
    # Callable by name on every listing: the plain address, as any op MCP serves.
    assert "MCP `loom_knowledge_search` · " in lines["knowledge.search"]
    assert f"MCP `loom_code_scip_ingest`{upload}" in lines["code.scip_ingest"]
    assert f"MCP `loom_code_scip_status`{upload}" in lines["code.scip_status"]
    assert f"MCP `loom_code_paths_ingest`{upload}" in lines["code.paths_ingest"]
    assert f"MCP `loom_code_paths_status`{upload}" in lines["code.paths_status"]
    for op in registry.ALL_OPERATIONS:
        line = lines[op.name]
        one_place = op.name in _MCP_HIDDEN_OPS and _mcp_serves_somewhere(op)
        assert one_place == (assistant in line or upload in line), line
        # The place says where the op is listed too: no second clause about `all`.
        assert not (op.name in _MCP_HIDDEN_OPS and "not listed under" in line), line
