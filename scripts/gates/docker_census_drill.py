#!/usr/bin/env python3
"""The host-census retirement drill: retire a killed and replaced container's
participants from the Docker host's initial PID namespace, then reconfigure.

    python3 scripts/gates/docker_census_drill.py --image loom:census-drill \
        --clickhouse-image clickhouse/clickhouse-server:TAG

The retirement runs as root in the host's PID namespace with CAP_SYS_PTRACE and no
AppArmor profile (docs/architecture/provider-reconfiguration.md, where a stopped
participant can be retired), so it runs only on a host made for it: the disposable
virtual machine docker-smoke.yml's census-drill job boots, which holds no Actions
credential. It refuses to run anywhere without LOOM_CENSUS_DRILL_GUEST=1.
Stdlib only, like the quickstart smoke it borrows its stack from.
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from scripts.gates.docker_provider_smoke import configure, data_check, wait_status  # noqa: E402
from scripts.gates.docker_quickstart_smoke import (  # noqa: E402
    provider_fixture,
    run,
    update_env,
)

# `loom participant retire` as docs/operations/replicas.md gives it: `docker compose run`
# takes no `--pid` or `--security-opt`, so an override sets them for the one-off
# container. Docker's default AppArmor profile denies reading the namespace links of
# processes outside it.
RETIRE_OVERRIDE = {
    "services": {
        "loom": {
            "pid": "host",
            "user": "0",
            "cap_add": ["SYS_PTRACE"],
            "security_opt": ["apparmor=unconfined"],
        }
    }
}
RETIRE_COMMAND = ("--entrypoint", "loom", "loom", "participant", "retire", "--participant")
REFUSAL = "no verifiable exact physical-death proof"
PASS = "PASS census drill"
RETRY_S = 180


def host_compose(compose: list[str]) -> list[str]:
    """`compose` with the override that puts a one-off container in the host's view."""
    override = Path(compose[-1]).with_name("retire-from-host.json")
    override.write_text(json.dumps(RETIRE_OVERRIDE))
    return [*compose, "-f", str(override)]


def outside(compose: list[str], *args: str, host: bool = False) -> Any:
    """A data check from a one-off container of the image: `loom` may be paused or gone.
    `host`: from the host's PID namespace, as the retirement runs."""
    source = (ROOT / "scripts/gates/docker_provider_data.py").read_text()
    argv = host_compose(compose) if host else compose
    result = subprocess.run(
        [*argv, "run", "--rm", "--no-deps", "-T", "--entrypoint", "python", "loom", "-", *args],
        input=source,
        text=True,
        check=True,
        capture_output=True,
        timeout=120,
    )
    lines = result.stdout.strip().splitlines()
    return json.loads(lines[-1]) if lines else []


def retire_from_host(compose: list[str], participant: str) -> tuple[int, str]:
    argv = [*host_compose(compose), "run", "--rm", "--no-deps", "-T"]
    result = subprocess.run(
        [*argv, *RETIRE_COMMAND, participant],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    print(result.stdout + result.stderr, end="")
    return result.returncode, result.stderr


def container_id(compose: list[str]) -> str:
    found = subprocess.run(
        [*compose, "ps", "-q", "--no-trunc", "loom"], capture_output=True, text=True, check=True
    )
    (container,) = found.stdout.split()
    return container


def paused_run_refuses(compose: list[str], container: str) -> list[dict[str, Any]]:
    """A paused container's run, its heartbeats expired, still blocks retirement."""
    captured: list[dict[str, Any]] = outside(compose, "orphans", container)
    assert captured, "The running container has no participant"
    run(*compose, "pause", "loom")
    try:
        deadline = time.monotonic() + 180
        while not all(row["expired"] for row in captured):
            assert time.monotonic() < deadline, f"Heartbeats did not expire: {captured}"
            time.sleep(5)
            captured = outside(compose, "orphans", container)
        for row in captured:
            code, refusal = retire_from_host(compose, row["participant_id"])
            assert code == 1 and REFUSAL in refusal, (
                "A paused container's run must block its retirement"
            )
            gates = outside(compose, "retirement-gates", row["participant_id"], host=True)
            print(f"Paused retirement gates: {json.dumps(gates)}")
            # The census is what refuses: the frozen run is still in its namespace.
            assert gates["census"] is None and any(
                b.endswith("runs in the namespace") for b in gates["blockers"]
            ), f"A paused run must be refused by the census: {gates}"
    finally:
        run(*compose, "unpause", "loom")
    return captured


def replaced_run_retires(
    compose: list[str], container: str, captured: list[dict[str, Any]]
) -> None:
    """`docker kill` and a forced recreation leave the old container's participants
    unretired; once its run is gone, the host's census retires them."""
    run(*compose, "kill", "loom")
    run(*compose, "up", "-d", "--force-recreate", "--wait", "--wait-timeout", "300", "loom")
    left = outside(compose, "orphans", container)
    assert {row["participant_id"] for row in left} >= {row["participant_id"] for row in captured}
    for row in left:
        # The killed run's queries end on the server in their own time, as an operator
        # finds when the command first refuses and is run again.
        deadline = time.monotonic() + RETRY_S
        while retire_from_host(compose, row["participant_id"])[0] != 0:
            gates = outside(compose, "retirement-gates", row["participant_id"], host=True)
            print(f"Replaced retirement gates: {json.dumps(gates)}")
            assert time.monotonic() < deadline, (
                f"The host's census must retire a killed and replaced container's participant: "
                f"{gates}"
            )
            time.sleep(10)
    outside(compose, "census-retired", json.dumps([row["participant_id"] for row in left]))


def reconfigure(base: str, compose: list[str]) -> None:
    """A provider change, which waits on every unretired participant, completes. Stored
    vectors make it a rebuild: with none, a change switches at once and waits on nothing."""
    data_check(compose, "seed")
    saved = configure(base, "docker-smoke-16", 16, "docker-smoke-embedding-key")
    assert saved["state"] == "queued", saved
    status = wait_status(base, lambda row: row["pending"] is None and row["source"] == "dashboard")
    assert status["embedding_model"] == "docker-smoke-16", status


def provider_app(override: Path) -> None:
    """The quickstart provider phase's composition: the real app, upstream HTTP redirected."""
    configuration = json.loads(override.read_text())
    loom = configuration["services"]["loom"]
    loom["entrypoint"] = [
        "python",
        "-m",
        "uvicorn",
        "docker_provider_app:app",
        "--host",
        "0.0.0.0",
        "--port",
        "7777",
        "--workers",
        "2",
        "--timeout-graceful-shutdown",
        "10",
    ]
    loom["volumes"] = [
        f"{ROOT / 'tests/fixtures/docker_provider_app.py'}:/app/docker_provider_app.py:ro"
    ]
    override.write_text(json.dumps(configuration))


def drill(image: str, clickhouse_image: str) -> None:
    if os.environ.get("LOOM_CENSUS_DRILL_GUEST") != "1":
        raise SystemExit("The census drill runs only in its disposable virtual machine")
    from scripts.release.build_stack_bundle import build
    from server import __version__

    with tempfile.TemporaryDirectory(prefix="loom-census-drill-") as temp:
        root = Path(temp)
        archive, checksum = build(__version__, root / "bundle", clickhouse_image)
        stack = root / "stack"
        env = {
            **os.environ,
            "LOOM_INSTALL_DIR": str(stack),
            "LOOM_INSTALL_BUNDLE": str(archive),
            "LOOM_INSTALL_CHECKSUM": str(checksum),
            "LOOM_SKIP_START": "1",
        }
        run("sh", str(ROOT / "install.sh"), env=env)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        repository, tag = image.rsplit(":", 1)
        update_env(
            stack / ".env",
            {
                "LOOM_IMAGE_REPOSITORY": repository,
                "LOOM_VERSION": tag,
                "LOOM_PORT": str(port),
                "LOOM_CODE_INGEST_ENABLED": "false",
            },
        )
        override = provider_fixture(image, root)
        provider_app(override)
        compose = [
            "docker",
            "compose",
            "--project-directory",
            str(stack),
            "--env-file",
            str(stack / ".env"),
            "-f",
            str(stack / "compose.yaml"),
            "-f",
            str(override),
        ]
        base = f"http://127.0.0.1:{port}"
        try:
            # The extractor is not needed: the server's readiness does not wait on it.
            run(*compose, "up", "-d", "--wait", "--wait-timeout", "600", "loom")
            container = container_id(compose)
            captured = paused_run_refuses(compose, container)
            replaced_run_retires(compose, container, captured)
            reconfigure(base, compose)
            print(
                f"{PASS}: a paused run blocks; a killed and replaced one is retired "
                "from the host's census, and a provider change completes"
            )
        except BaseException:
            subprocess.run([*compose, "logs", "--tail", "100"], check=False)
            raise
        finally:
            subprocess.run([*compose, "down", "--volumes", "--remove-orphans"], check=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True, help="the built server image, repository:tag")
    parser.add_argument("--clickhouse-image", required=True, help="the release the bundle names")
    args = parser.parse_args()
    drill(args.image, args.clickhouse_image)
