"""The host-census retirement drill: its order, and the guest it is confined to."""

from __future__ import annotations

import json
import re
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

import scripts.gates.docker_census_drill as drill

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ["docker", "compose", "-f", "compose.yaml"]
CONTAINER = "a" * 64


def _fake(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, *, paused_refusal: str) -> list[object]:
    monkeypatch.chdir(tmp_path)
    events: list[object] = []
    reads = iter(
        [
            [{"participant_id": "w1", "expired": False}],
            [{"participant_id": "w1", "expired": True}],
            [{"participant_id": "w1", "expired": True}, {"participant_id": "w2", "expired": True}],
            [],
        ]
    )

    def outside(_compose: list[str], *args: str, host: bool = False) -> object:
        if args[0] == "retirement-gates":
            assert host
            events.append(("gates", args[1]))
            return {"census": None, "blockers": ["7 (python): runs in the namespace"]}
        assert not host
        events.append(args[0])
        if args[0] == "orphans":
            assert args[1] == CONTAINER
        return next(reads)

    def subprocess_run(argv: list[str], **_kwargs: object) -> SimpleNamespace:
        assert tuple(argv[-len(drill.RETIRE_COMMAND) - 1 : -1]) == drill.RETIRE_COMMAND
        override = Path(argv[argv.index("run") - 1])
        assert argv[argv.index("run") - 2] == "-f"
        assert json.loads(override.read_text()) == drill.RETIRE_OVERRIDE
        paused = ("pause", "loom") in events and ("unpause", "loom") not in events
        events.append(("retire", argv[-1], "paused" if paused else "gone"))
        if paused:
            return SimpleNamespace(returncode=1, stdout="", stderr=paused_refusal)
        # The first retirement after the kill finds the old run's queries still settling.
        if sum(1 for e in events if e == ("retire", argv[-1], "gone")) == 1:
            return SimpleNamespace(returncode=1, stdout="", stderr=drill.REFUSAL)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(drill, "outside", outside)
    monkeypatch.setattr(subprocess, "run", subprocess_run)
    monkeypatch.setattr(time, "sleep", lambda _s: None)
    monkeypatch.setattr(drill, "run", lambda *args: events.append(tuple(args[len(COMPOSE) :])))
    return events


def test_a_paused_run_blocks_and_a_replaced_one_is_retired_from_the_host(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    events = _fake(monkeypatch, tmp_path, paused_refusal=drill.REFUSAL)
    captured = drill.paused_run_refuses(COMPOSE, CONTAINER)
    drill.replaced_run_retires(COMPOSE, CONTAINER, captured)
    assert events == [
        "orphans",
        ("pause", "loom"),
        "orphans",
        ("retire", "w1", "paused"),
        ("gates", "w1"),
        ("unpause", "loom"),
        ("kill", "loom"),
        ("up", "-d", "--force-recreate", "--wait", "--wait-timeout", "300", "loom"),
        "orphans",
        ("retire", "w1", "gone"),
        ("gates", "w1"),
        ("retire", "w1", "gone"),
        ("retire", "w2", "gone"),
        ("gates", "w2"),
        ("retire", "w2", "gone"),
        "census-retired",
    ]


def test_a_paused_run_that_retires_for_another_reason_fails_and_unpauses(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    events = _fake(monkeypatch, tmp_path, paused_refusal="boom")
    with pytest.raises(AssertionError, match="paused container"):
        drill.paused_run_refuses(COMPOSE, CONTAINER)
    assert events[-1] == ("unpause", "loom")


def test_the_retirement_is_the_documented_command() -> None:
    replicas = (ROOT / "docs/operations/replicas.md").read_text()
    (override,) = re.findall(r"cat > retire-from-host.yaml <<'EOF'\n(.*?)\nEOF\n", replicas, re.S)
    assert yaml.safe_load(override) == drill.RETIRE_OVERRIDE
    command = re.sub(r"\s*\\\n\s*", " ", replicas)
    assert (
        "docker compose -f compose.yaml -f retire-from-host.yaml run --rm --no-deps "
        + " ".join(drill.RETIRE_COMMAND)
        + " <participant_id>"
    ) in command


def test_the_drill_refuses_outside_its_guest(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LOOM_CENSUS_DRILL_GUEST", raising=False)
    monkeypatch.setattr(drill, "run", lambda *_a, **_k: pytest.fail("ran outside the guest"))
    with pytest.raises(SystemExit, match="virtual machine"):
        drill.drill("loom:census-drill", "clickhouse/clickhouse-server:26.9")


def test_the_fork_smoke_never_runs_the_privileged_retirement() -> None:
    smoke = (ROOT / "scripts/gates/docker_provider_smoke.py").read_text()
    quickstart = (ROOT / "scripts/gates/docker_quickstart_smoke.py").read_text()
    for source in (smoke, quickstart):
        assert "--pid=host" not in source and "docker_census_drill" not in source


def test_the_guest_job_holds_no_credential_and_shares_nothing_with_the_runner() -> None:
    workflow = yaml.safe_load((ROOT / ".github/workflows/docker-smoke.yml").read_text())
    job = workflow["jobs"]["census-drill"]
    assert workflow["permissions"] == {"contents": "read"} and "permissions" not in job
    (checkout,) = [s for s in job["steps"] if s.get("uses", "").startswith("actions/checkout@")]
    assert checkout["with"]["persist-credentials"] is False
    text = yaml.safe_dump(job)
    assert "secrets." not in text and "github.token" not in text
    (step,) = [s for s in job["steps"] if "docker_census_drill_vm.sh" in s.get("run", "")]
    assert set(step["env"]) == {"CLICKHOUSE_IMAGE"}
    vm = (ROOT / "scripts/gates/docker_census_drill_vm.sh").read_text()
    # No shared folder, no Docker socket, no runner environment into the guest: the
    # data disk holds the archive, the image and the drill's command, read-only.
    for shared in ("-virtfs", "-fsdev", "/docker.sock", "vhost-user", "GITHUB_", "ACTIONS_"):
        assert shared not in vm, shared
    assert "readonly=on" in vm and "LABEL=drill" in vm
    assert "LOOM_CENSUS_DRILL_GUEST=1 python3 scripts/gates/docker_census_drill.py" in vm


def test_the_guest_waits_for_dockerd_before_loading_the_image() -> None:
    vm = (ROOT / "scripts/gates/docker_census_drill_vm.sh").read_text()
    drill_sh = vm[vm.index('cat >"$work/data/drill.sh"') : vm.index("size=$((")]
    assert drill_sh.index("until docker info") < drill_sh.index("docker load")


def test_the_guest_log_is_printed_with_workflow_commands_off() -> None:
    vm = (ROOT / "scripts/gates/docker_census_drill_vm.sh").read_text()
    lines = vm.splitlines()
    printed = lines.index('  tail -n 200 "$1"')
    assert lines[printed - 1] == '  echo "::stop-commands::$token"'
    assert lines[printed + 1] == '  echo "::$token::"'
    assert lines[printed - 2] == "  token=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \\n')"
    # Every guest log reaches the job's output through show() alone.
    assert vm.count("tail ") == 1 and vm.count('cat "$work/') == 0
    assert 'show "$work/prepare.log"' in vm and 'show "$work/serial.log"' in vm


def test_the_image_under_test_only_boots_without_a_network() -> None:
    vm = (ROOT / "scripts/gates/docker_census_drill_vm.sh").read_text()
    prepare = vm.index("boot prepare ")
    drill_boot = vm.index("boot drill ")
    # Nothing of the checkout or the image exists before the networked boot ends.
    assert prepare < vm.index("git archive") < vm.index("docker save") < drill_boot
    assert "-nic user" in vm[prepare : vm.index("\n", prepare)]
    assert "-nic none" in vm[drill_boot : vm.index("\n", drill_boot)]
    assert vm.count("-nic ") == 2 and "-netdev" not in vm


def test_the_guest_holds_no_serial_port_open_while_it_works() -> None:
    vm = (ROOT / "scripts/gates/docker_census_drill_vm.sh").read_text()
    runs = [line for line in vm.splitlines() if line.startswith("  - sh -c ")]
    assert len(runs) == 2
    for run in runs:
        # The login prompt can hang up the port, so only short copies write to it.
        assert "> /dev/ttyS0 2>&1" not in run
        assert run.count("> /dev/ttyS0") == 2 and "rc=" in run


def test_a_replaced_run_that_never_retires_fails_with_its_gates(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    events = _fake(monkeypatch, tmp_path, paused_refusal=drill.REFUSAL)
    clock = iter(range(0, 10_000, 30))
    monkeypatch.setattr(time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *_a, **_k: SimpleNamespace(returncode=1, stdout="", stderr=drill.REFUSAL),
    )
    with pytest.raises(AssertionError, match="runs in the namespace"):
        drill.replaced_run_retires(COMPOSE, CONTAINER, [{"participant_id": "w1"}])
    assert events.count(("gates", "w1")) == drill.RETRY_S // 30


def test_a_paused_run_refused_for_another_reason_than_the_census_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    events = _fake(monkeypatch, tmp_path, paused_refusal=drill.REFUSAL)
    original = drill.outside

    def outside(compose: list[str], *args: str, host: bool = False) -> object:
        if args[0] == "retirement-gates":
            return {"census": 3, "blockers": [], "running": None}
        return original(compose, *args, host=host)

    monkeypatch.setattr(drill, "outside", outside)
    with pytest.raises(AssertionError, match="refused by the census"):
        drill.paused_run_refuses(COMPOSE, CONTAINER)
    assert events[-1] == ("unpause", "loom")


@pytest.mark.parametrize("state", ["queued", "active"])
def test_the_provider_change_is_a_rebuild_over_seeded_vectors(
    monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    """The drill stores vectors before its provider change: over none, the change
    switches at once (`active`) and waits on no participant, which the drill refuses."""
    events: list[str] = []
    monkeypatch.setattr(drill, "data_check", lambda _compose, step: events.append(step))

    def configure(_base: str, model: str, *_a: object) -> dict[str, str]:
        events.append(model)
        return {"state": state}

    monkeypatch.setattr(drill, "configure", configure)
    monkeypatch.setattr(
        drill, "wait_status", lambda *_a, **_k: {"embedding_model": "docker-smoke-16"}
    )
    if state == "active":
        with pytest.raises(AssertionError):
            drill.reconfigure("http://loom", COMPOSE)
    else:
        drill.reconfigure("http://loom", COMPOSE)
    assert events == ["seed", "docker-smoke-16"]
