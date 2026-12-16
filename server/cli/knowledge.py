"""`loom knowledge sync`: one sync pass over a repository namespace's document
sources and the decisions mined from them, in-process with no token (operator only), the pass the
knowledge_source_sync worker runs (server/knowledge/app/source_sync.py). `loom knowledge
migrate-originals`: the originals held in ClickHouse moved to the document bucket
(server/knowledge/app/originals.py). `loom knowledge copy-threads`: the conversation
thread rows ClickHouse holds copied into their Postgres heads
(server/knowledge/app/threads_boot.py). `loom knowledge copy-saved`: the saved state of the
conversation messages ClickHouse holds copied into their Postgres heads
(server/knowledge/app/saved_boot.py). `loom knowledge source`: the sources over a running
server (server/cli/knowledge_source.py). `loom knowledge vector-search`: a namespace's
document vector search method over a running server
(server/cli/knowledge_vector_search.py). `loom knowledge schema-checks`: a namespace's
schema checks listed, run, read, attached and detached over a running server
(server/cli/knowledge_schema_checks.py). `loom knowledge query-history`: a namespace's
registered ClickHouse sources over a running server
(server/cli/knowledge_query_history.py)."""

from __future__ import annotations

import argparse
import sys
import time
from typing import TYPE_CHECKING, Any

from server.cli._ch import dry_run_orgs, run_connected
from server.cli._client import option, printed_command, session_words
from server.cli.knowledge_query_history import register_knowledge_query_history_cli
from server.cli.knowledge_schema_checks import register_knowledge_schema_checks_cli
from server.cli.knowledge_source import register_knowledge_source_cli
from server.cli.knowledge_vector_search import register_knowledge_vector_search_cli

if TYPE_CHECKING:
    from server.knowledge.app.originals import Migrated


def register_knowledge_cli(sub: Any) -> None:
    p = sub.add_parser(
        "knowledge",
        help="Knowledge documents, their sources and their schema checks (`loom docs` "
        "reaches a server from any terminal with your stored session).",
    )
    ksub = p.add_subparsers(dest="subcommand", required=True)
    p_sync = ksub.add_parser(
        "sync",
        help="Run one sync pass over a repository namespace's document sources now: list "
        "each source's changed files (every file with --full), write the changed ones as "
        "documents and retire those a full listing no longer has, then mine each document "
        "written since it was last mined for decisions (model calls, within "
        "LOOM_KNOWLEDGE_SOURCE_SYNC_CAP_SHARE of the namespace's cost cap), bounded like a "
        "worker pass by LOOM_KNOWLEDGE_SOURCE_SYNC_DOCUMENTS_PER_PASS; run it again to go "
        "on. Leaves a manual knowledge_source_sync row in loom.worker_status. Exits 1 when a "
        "source's turn or a document's extraction failed.",
    )
    p_sync.add_argument("--org", required=True, help="The org of the namespace the sources live in")
    p_sync.add_argument("--namespace", required=True, help="The namespace the sources live in")
    p_sync.add_argument("--source", default="", help="Only the source of this name")
    p_sync.add_argument(
        "--full",
        action="store_true",
        help="Record a full sync request for each source, as knowledge.source.sync_now "
        "full=true does, so every file is listed and waiting files are retried; a run "
        "while that request is unfinished goes on with it",
    )
    p_sync.set_defaults(func=_cmd_sync)
    register_knowledge_source_cli(ksub)
    register_knowledge_vector_search_cli(ksub)
    register_knowledge_schema_checks_cli(ksub)
    register_knowledge_query_history_cli(ksub)
    p_move = ksub.add_parser(
        "migrate-originals",
        help="Move the document originals still held in ClickHouse, that a document, upload "
        "or ingestion needs, to LOOM_DOCUMENT_S3_BUCKET: each is copied to its own object, "
        "hash-verified and switched, fenced by the erasure ledger. Needs "
        "LOOM_DOCUMENT_OBJECT_STORE=s3 on every replica first (a dry run does not). "
        "Idempotent. Exits 1 when an original was not moved, a namespace was refused, or a "
        "switch could not be confirmed; each is listed. See docs/features/knowledge.md, "
        "Where originals are stored.",
    )
    p_move.add_argument("--org", default="", help="Only this org's originals")
    p_move.add_argument("--namespace", default="", help="Only this namespace of --org")
    p_move.add_argument(
        "--dry-run",
        action="store_true",
        help="Count the originals held in ClickHouse; move none. Exits 1 when a namespace would "
        "be refused",
    )
    p_move.set_defaults(func=_cmd_migrate_originals)
    p_threads = ksub.add_parser(
        "copy-threads",
        help="Under the Postgres authority, copy the conversation thread rows ClickHouse "
        "holds into their Postgres heads, the walk a boot runs, with no time bound: for a "
        "table larger than a boot copies. Run it with every server and worker of the "
        "deployment stopped; cut short, it goes on from where it stopped when run again, and "
        "returns at once once the copy has ended. See docs/operations/upgrades.md.",
    )
    p_threads.set_defaults(func=_cmd_copy_threads)
    p_saved = ksub.add_parser(
        "copy-saved",
        help="Under the Postgres authority, copy the saved state of the conversation messages "
        "ClickHouse holds into their Postgres heads, the walk a boot runs, with no time bound: "
        "for more saved messages than a boot copies. Run it with every server and worker of "
        "the deployment stopped; cut short, it goes on from where it stopped when run again, "
        "and returns at once once the copy has ended. See docs/operations/upgrades.md.",
    )
    p_saved.set_defaults(func=_cmd_copy_saved)


def _cmd_sync(args: argparse.Namespace) -> int:
    from server.knowledge.app.mcp_worker_runtime import source_worker_runtime
    from server.knowledge.app.source_sync import run_sync
    from server.knowledge.domain.sources import CUT_DOCUMENTS, normalize_name
    from server.settings import settings

    async def _run(_ch: Any) -> int:
        started = time.monotonic()
        # A worker source's copy reads through the provisioned source workers.
        async with source_worker_runtime(settings.knowledge_source_worker_routes_file):
            result = await run_sync(
                org=args.org,
                namespace=args.namespace,
                only=normalize_name(args.source),
                full=bool(args.full),
            )
        limit = "document" if result.cut_reason == CUT_DOCUMENTS else "time"
        # Files a required regression suite holds: counted only when there are any.
        held = f"{result.checks_held} held by a required suite, " if result.checks_held else ""
        print(
            f"{args.namespace}: {result.synced} of {result.sources} source(s) synced, "
            f"{result.changed} written, {result.removed + result.retired} retired, "
            f"{result.unconverted} unconverted, {result.skipped} skipped, {held}"
            f"{result.extracted} mined for decisions"
            + (f"; stopped at the per-pass {limit} limit, run again to go on" if result.cut else "")
        )
        if held:
            # The source list names each held file with the hash results are recorded under.
            listing = ["loom", "knowledge", "source", "list"]
            listing += option("--namespace", args.namespace)
            print(f"held files: {printed_command(listing, session_words(args))}")
        for line in result.errors:
            print(f"error: {line}", file=sys.stderr)
        await _record(args.namespace, started, result)
        return 1 if result.failed or result.errors else 0

    return run_connected(_run, orgs=(args.org,))


def _cmd_migrate_originals(args: argparse.Namespace) -> int:
    from server.settings import settings

    if args.namespace and not args.org:
        print("error: --namespace needs --org", file=sys.stderr)
        return 2
    # A dry run only reads ClickHouse: it sizes the move before the store is switched.
    if not args.dry_run and settings.document_object_store != "s3":
        print(
            "error: set LOOM_DOCUMENT_OBJECT_STORE=s3 (and LOOM_DOCUMENT_S3_BUCKET) first, "
            "so no new original is written to ClickHouse behind the move",
            file=sys.stderr,
        )
        return 2

    async def _run(_ch: Any) -> int:
        from server.core import object_store
        from server.knowledge.app.originals import Migrated, migrate_originals

        if args.dry_run:
            counted = await migrate_originals(org=args.org, namespace=args.namespace, dry_run=True)
            print(
                f"{counted.pending} original(s), {counted.bytes} bytes, held in ClickHouse; "
                f"{counted.unneeded} more nothing needs now, left to the sweep; "
                f"{len(counted.refused)} namespace(s) a run would refuse"
            )
            for line in counted.refused:
                print(f"refused: {line}", file=sys.stderr)
            return 1 if counted.refused else 0
        object_store.require_client()
        result = Migrated()
        try:
            await migrate_originals(org=args.org, namespace=args.namespace, out=result)
        finally:
            # Printed even when an error stops the run: a switched row is not walked again.
            _report_migrated(result)
        return 1 if result.errors or result.refused or result.unconfirmed else 0

    return run_connected(_run, orgs=dry_run_orgs(args))


def _cmd_copy_threads(args: argparse.Namespace) -> int:
    from server.core import pg

    if not pg.enabled():
        print(
            "error: ClickHouse-only keeps conversation threads in ClickHouse; nothing to copy",
            file=sys.stderr,
        )
        return 2

    async def _run(ch: Any) -> int:
        from server import boot
        from server.knowledge.app import threads_boot

        # As a boot opens it: the Postgres migrations create the heads' table.
        await boot.start_postgres(ch)
        copied = await threads_boot.walk(
            ch,
            say=lambda c: print(f"copied {c.rows} thread rows in {c.pages} pages", flush=True),
        )
        print(
            f"the copy has ended: {copied.rows} thread rows copied by this run, {copied.skipped} "
            "left in ClickHouse holding text or a key Postgres cannot store"
        )
        return 0

    return run_connected(_run)


def _cmd_copy_saved(args: argparse.Namespace) -> int:
    from server.core import pg

    if not pg.enabled():
        print(
            "error: ClickHouse-only keeps saved messages in ClickHouse; nothing to copy",
            file=sys.stderr,
        )
        return 2

    async def _run(ch: Any) -> int:
        from server import boot
        from server.knowledge.app import saved_boot

        # As a boot opens it: the Postgres migrations create the heads' table.
        await boot.start_postgres(ch)
        copied = await saved_boot.walk(
            ch,
            say=lambda c: print(f"copied {c.heads} saved messages in {c.pages} pages", flush=True),
        )
        print(
            f"the copy has ended: {copied.heads} saved messages copied by this run, "
            f"{copied.unstorable} kept in ClickHouse alone with a head Postgres cannot store, "
            f"{copied.left_out} left out for an erasure not completed"
        )
        return 0

    return run_connected(_run)


def _report_migrated(result: Migrated) -> None:
    print(
        f"{result.moved} original(s) moved to the bucket ({result.bytes} bytes), "
        f"{result.skipped} gone, replaced or erased meanwhile, {result.unneeded} nothing "
        f"needs now (left to the sweep), {len(result.errors)} not moved, "
        f"{len(result.unconfirmed)} switched but unconfirmed, {len(result.refused)} "
        "namespace(s) refused"
    )
    if result.moved:
        print(
            "the ClickHouse copies stay until loom.document_blobs merges their parts; "
            "OPTIMIZE TABLE loom.document_blobs FINAL drops them now"
        )
    for line in result.errors:
        print(f"error: {line}", file=sys.stderr)
    for line in result.refused:
        print(f"refused: {line}", file=sys.stderr)
    for line in result.unconfirmed:
        print(f"switched, unconfirmed: {line}", file=sys.stderr)


async def _record(namespace: str, started: float, result: Any) -> None:
    """The manual pass's row in loom.worker_status, written now (the process exits)."""
    from server.knowledge.workers.source_sync import outcome
    from server.workers import status_store

    try:
        counts = outcome(result)
        pass_started, pass_finished = status_store.wall_from_monotonic(started)
        if getattr(result, "private_work", False):
            failed = bool(result.failed or result.errors)
            await status_store.record_manual_pass(
                "knowledge_source_sync",
                namespace=namespace,
                status="failed" if failed else "ok",
                started=pass_started,
                finished=pass_started,
                error_class="SYNC_FAILED" if failed else "",
                error="SYNC_FAILED" if failed else "",
            )
            return
        await status_store.record_manual_pass(
            "knowledge_source_sync",
            namespace=namespace,
            status="failed" if result.failed else "ok",
            started=pass_started,
            finished=pass_finished,
            items_planned=counts["items_planned"],
            items_done=counts["items_done"],
            rows_written=counts["rows_written"],
            partial_failures=result.failed,
            detail=status_store.detail_text(counts, {"command": "loom knowledge sync"}),
        )
    except Exception as e:  # noqa: BLE001 — health reporting never fails the command
        message = "SYNC_FAILED" if getattr(result, "private_work", False) else str(e)
        print(f"note: worker_status row not written: {message}", file=sys.stderr)
