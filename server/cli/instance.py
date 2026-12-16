"""`loom instance export` and `loom instance import`: move orgs from one deployment into
another (`docs/operations/consolidation.md`)."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from server.cli._apply import add_apply_flags


def register_instance_cli(sub: Any) -> None:
    p = sub.add_parser(
        "instance",
        help="Move orgs between deployments: export a bundle on the source, import it on the "
        "target by a reviewed plan.",
    )
    isub = p.add_subparsers(dest="subcommand", required=True)  # tags cli.instance.<cmd>
    e = isub.add_parser(
        "export",
        help="Write the selected orgs' namespaces, accounts, grants, memories and documents "
        "into a new bundle directory. Reads only.",
    )
    e.add_argument(
        "--org", dest="orgs", action="append", required=True, help="An org to export (repeat)"
    )
    e.add_argument(
        "--namespace",
        dest="namespaces",
        action="append",
        default=None,
        help="Export only this namespace, with the accounts that own it or hold grants on it "
        "(repeat; default: every memory namespace of the orgs)",
    )
    e.add_argument("--out", required=True, type=Path, help="A new or empty directory")
    e.set_defaults(func=_cmd_export)
    i = isub.add_parser(
        "import",
        help="Plan a bundle's import against this deployment and print it; with --apply and "
        "the plan's digest, write it.",
    )
    i.add_argument("--bundle", required=True, type=Path, help="The bundle directory")
    i.add_argument(
        "--map", type=Path, default=None, help="The YAML map of orgs, namespaces and subjects"
    )
    i.add_argument(
        "--expect-plan",
        default="",
        help="The digest the dry run printed: --apply refuses a plan that changed since",
    )
    add_apply_flags(i, writes="write the plan")
    i.set_defaults(func=_cmd_import, apply_gated=False)  # its own hint names the digest


def _cmd_export(args: argparse.Namespace) -> int:
    from server.auth import revocation, scim
    from server.cli._ch import reads, run_connected
    from server.cli._proc import TERMINATED_EXIT, Terminated, cancel_on_sigterm
    from server.cli.instance_bundle import TransferRefused
    from server.cli.instance_export import export

    async def _run(ch: Any) -> dict[str, Any]:
        # Its REVOKED marks would miss a revocation, or a SCIM deactivation, not yet copied.
        await revocation.require_copied()
        await scim.require_copied()
        # SIGTERM unwinds the export too, so its writer removes what it wrote.
        return await cancel_on_sigterm(
            export(ch, orgs=args.orgs, namespaces=args.namespaces, out=args.out)
        )

    try:
        m = run_connected(_run, org_free=reads("exports the selected orgs' rows"))
    except TransferRefused as e:
        raise SystemExit(str(e)) from None
    except Terminated:
        raise SystemExit(TERMINATED_EXIT) from None
    for org, names in m["namespaces"].items():
        print(f"{org}: {len(names)} namespace(s)")
    for name, s in m["sections"].items():
        print(f"  {name}: {s['rows']} row(s)")
    print(f"  originals: {m['originals']}")
    print(f"wrote {args.out}")
    return 0


def _cmd_import(args: argparse.Namespace) -> int:
    from server.auth import revocation, scim
    from server.cli._ch import check_acceptance, run_connected
    from server.cli.instance_bundle import Bundle, BundleError, TransferRefused
    from server.cli.instance_import import apply, plan_import
    from server.core import org_quota
    from server.core.ch import sequential_reads
    from server.identity.domain.instance_map import MapError, load_map
    from server.memory.app.blacklist_guard import whole_checks
    from server.settings import settings

    try:  # the bundle's messages name its files; the operator's path names the bundle
        bundle = Bundle.open(args.bundle)
    except (BundleError, OSError) as e:
        raise SystemExit(f"{args.bundle}: {e}") from None
    try:
        rules = load_map(args.map.read_text() if args.map else "")
    except (MapError, OSError) as e:
        raise SystemExit(str(e)) from None

    async def _run(ch: Any) -> int:
        # Its check of the bundle's people against the target's revocations and SCIM
        # deactivations would miss one not yet copied.
        await revocation.require_copied()
        await scim.require_copied()
        # Every read sees the target's latest writes, on whichever replica it lands: what a
        # rerun must not write again is decided by them. No request waits on the run, so
        # the blacklist checks each value whole rather than within a request's budget.
        with sequential_reads(), whole_checks():
            return await _plan_and_apply(ch)

    async def _plan_and_apply(ch: Any) -> int:
        # Under the Postgres authority the check and the writes are held to the target orgs'
        # limits, which this process has not read.
        await org_quota.load_once()
        try:  # a record the bundle's reader refuses: named as `Bundle.open` names its refusal
            planned = await plan_import(ch, bundle, rules)
        except TransferRefused as e:
            raise SystemExit(f"{args.bundle}: {e}") from None
        p = planned.plan
        print("\n".join(planned.lines))
        if p.problems:
            return 1
        if args.dry_run:
            print(
                "dry run: nothing was written; re-run with --apply --expect-plan "
                f"{p.digest} to write",
                file=sys.stderr,
            )
            return 0
        if args.expect_plan != p.digest:
            print(
                f"--expect-plan {args.expect_plan!r} is not this plan ({p.digest}): review it",
                file=sys.stderr,
            )
            return 2
        # The target orgs are declared, and a recording cell records them, only to write a
        # reviewed plan.
        await check_acceptance(orgs=planned.orgs)
        try:
            # On chDB the command is the only process on the store: no server runs.
            receipt = await apply(
                ch, bundle, p, planned.targets, owns_store=settings.storage == "chdb"
            )
        except BundleError as e:  # a file changed since the dry run read it
            raise SystemExit(f"{e}: the import stopped part way; run it again") from None
        except TransferRefused as e:
            raise SystemExit(str(e)) from None
        print(json.dumps(receipt, indent=2, default=str))
        return 0

    return run_connected(_run, orgs=())
