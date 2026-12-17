"""The request fields a client checks the server applied.

A server a release behind serves a call whose field it does not know: it answers 200
without it and names a top-level field in `ignored_args`, and drops a field of each bulk
entry without naming it. This table names, per op, the fields a client checks and, per
field, the answer field only a server that applied it sends with a value ('':
`ignored_args` alone tells). The Python and TypeScript SDKs raise `NotAppliedError`
(`OlderReplicaError` for `expected_revision`) when an answer shows a sent field was not
applied; the SDK generators copy the table into `loom.ops.APPLIED_FIELDS` and each
TypeScript `OpSpec.appliedFields`. A field of each item of a list is written
`entries[].<name>` and must name a proof."""

APPLIED_FIELDS: dict[str, dict[str, str]] = {
    # A server a release behind answers every row of the namespace, unfiltered, as though
    # each were about the document; it names the fields in `ignored_args`.
    "audit.list": {"document": "", "document_day": "", "document_source": ""},
    # A read that asked for the reading order: an older server answers the stored order,
    # and names `order` in `ignored_args`.
    "code.review_brief": {"order": ""},
    # The switches of automatic anchors, which `ignored_args` alone tells.
    "code.repo.set_documents": {"auto_anchor_exclude": "", "auto_anchors": "", "body_marks": ""},
    # A server a release behind stores offers alone and answers without `read_back`.
    "code.repo.set_pr_decisions": {"read_back": "read_back"},
    # A server a release behind searches `namespace` alone, and names `namespaces` in
    # `ignored_args`.
    "decision.precedents": {"namespaces": ""},
    # A server a release behind writes the decision without its depends_on edges, and
    # supersedes none of the decisions `supersedes` names.
    "decision.record": {"depends_on": "", "supersedes": ""},
    # A server a release behind answers every erasure the caller may see, as though each
    # were the person's, and names `person_email` in `ignored_args`.
    "erasure.list": {"person_email": ""},
    # A namespace's rules, the protected prefixes among them; a server that stores them
    # answers them in `document_rules`. A server that does not keep the `link_suggestions`
    # switch names it in `ignored_args`; nothing else in the answer tells.
    "namespace.register": {
        "document_auto_anchors": "document_rules",
        "document_repo": "document_rules",
        "document_review": "document_rules",
        "link_suggestions": "",
        "protected_prefixes": "document_rules",
    },
    # A server that counts answers the counts on the rows it may; `ignored_args` tells.
    "namespace.list_mine": {"include_review_counts": ""},
    "knowledge.source.add": {
        "repo": "",
        "members_notified": "",
        "backfill_days": "",
        "recording_links": "",
    },
    "knowledge.source.update": {
        "repo": "",
        "members_notified": "",
        "read_again": "",
        "recording_links": "",
        "confirm": "",
        "optout_reaction": "",
    },
    # A guarded write answers `outcome`; a guarded bulk add answers `outcomes`. A bulk add
    # that reads `derived_from` answers `sources_linked`, one that reads `replaces`
    # `replaces_linked`. `change_note`, `decisions` and `expected_draft_sha256` change no
    # answer field of every answer: `ignored_args` alone tells.
    "knowledge.add": {
        "change_note": "",
        "decisions": "",
        "derived_from": "",
        "expected_draft_sha256": "",
        "expected_revision": "outcome",
        "replaces": "",
    },
    "knowledge.bulk_add": {
        "entries[].derived_from": "sources_linked",
        "entries[].expected_revision": "outcomes",
        "entries[].replaces": "replaces_linked",
    },
    "knowledge.delete": {"expected_revision": "outcome"},
    # Reads, whose fields `ignored_args` alone tells: a missing document answers
    # `line_count` null whether or not `lines` was applied, a document without hidden
    # passages answers alike with or without `include_hidden`, and a document that is no
    # meeting or chat answers no turns with or without `include_turns`.
    "knowledge.get": {
        "draft": "",
        "draft_id": "",
        "include_hidden": "",
        "include_turns": "",
        "lines": "",
        "turns_cursor": "",
    },
    "knowledge.citations.check": {"include_turns": ""},
    "knowledge.grep": {"include_hidden": ""},
    "knowledge.inspect": {
        "check_texts": "",
        "decisions_of": "",
        "document_budget_bytes": "",
        "finding": "",
        "sample_cursor": "",
        "section_budget_bytes": "",
    },
    "knowledge.list": {
        "cause": "",
        "deleted_only": "",
        "delimiter": "",
        "exclude_replaced": "",
        "has_open_draft": "",
        "hidden_not_checked": "",
        "holds_hidden_text": "",
        "mine": "",
        "my_drafts": "",
        "property_equals": "",
        "protected": "",
        "repo": "",
        "rests_on": "",
        "stale": "",
    },
    # A recheck answers a job like an upload's ingest.
    "knowledge.ingest": {"recheck_hidden": ""},
    "knowledge.outline": {"include_hidden": ""},
    # A meeting's or chat's hit answers its first and last cited turns with or without
    # `include_turns`: `ignored_args` alone tells.
    "knowledge.search": {"include_hidden": "", "include_turns": ""},
    "knowledge.synthesize": {"include_hidden": "", "include_turns": ""},
    # A server that confirms answers `confirm_results`; one that protects, `protected`.
    "knowledge.update_metadata": {
        "auto_anchors": "",
        "check": "",
        "confirm": "confirm_results",
        "expected_revision": "outcome",
        "hidden_visible": "hidden_visible",
        "replaces": "",
        "protected": "protected",
    },
    # `change_note`, `decisions` and `expected_draft_sha256` change no answer field of
    # every answer: `ignored_args` alone tells.
    "knowledge.upsert": {
        "change_note": "",
        "decisions": "",
        "derived_from": "",
        "expected_draft_sha256": "",
        "expected_revision": "outcome",
        "replaces": "",
    },
    # The documents part, whose fields are absent when empty: `ignored_args` alone tells.
    "memory.for_file": {"include_documents": ""},
    # A server a release behind answers every hit, whatever its date, and names the date
    # window in `ignored_args`.
    "memory.search": {"since": "", "until": ""},
    # A server a release behind stores the edge as a plain re-link: the call's fields and
    # the caller as its author, at to_key.
    "memory.link": {"reaffirm": "", "successor_key": ""},
    # The answer echoes no class: `ignored_args` alone tells.
    "memory.set_from_messages": {"source_class": ""},
    # No answer field proves it was applied: `ignored_args` alone tells.
    "namespace.worklist": {"upstream_key": ""},
    # A server a release behind lists every run of the namespaces read, as though each
    # were the pull request's, and lists no presence of other namespaces' runs; it names
    # `pr_number` and `my_repos` in `ignored_args`.
    "run.active": {"my_repos": "", "pr_number": ""},
    # A window, as for memory.search; `include_turns` as for knowledge.search.
    "search.query": {"include_turns": "", "since": "", "until": ""},
    # A server a release behind lists the namespace's briefs unfiltered, closed workstreams
    # among them, and names the filters in `ignored_args`; an empty list proves nothing.
    "session.brief_list": {
        "branch": "",
        "key_prefixes": "",
        "repo": "",
        "saved_within_days": "",
        "state": "",
    },
    # A server a release behind makes the decision a dry run asks it to judge, and answers
    # without `dry_run`.
    "skill.decide": {"dry_run": "dry_run"},
    # A server a release behind lists every question, another person's too, and counts no
    # fleet's questions; `ignored_args` alone tells.
    "task.counts": {"question_namespaces": ""},
    "task.list": {"for_me": ""},
}
