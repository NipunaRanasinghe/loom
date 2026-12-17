"""Wire models of the `skill` operations."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator

from server.code.domain.index.remote import RepoReference
from server.core.naming import NAMESPACE_MAX_LEN
from server.core.past_time import Coverage

# The states of a revision, as `server.identity.domain.skill_state` names them; empty
# where the answer names no revision.
RevisionState = Literal["", "draft", "published", "rejected", "superseded", "withdrawn"]

# The bounds below keep a request parseable; the package limits are refusals with a
# code (`server.identity.domain.skill_format`), so a package over one is answered, not
# rejected. No content rule reads text past a size limit, so a check costs what one
# package costs.


class SkillFile(BaseModel):
    # The file's place in the folder, `/`-separated, relative to the folder.
    path: str = Field(max_length=512)
    # The file's text.
    text: str = Field(max_length=400_000)


class SkillDraftEvidence(BaseModel):
    """One memory a built draft copies, shaped as an entry of `evidence` on
    `skill.save`."""

    # Always `memory`.
    kind: Literal["memory"] = "memory"
    # The namespace that holds the memory.
    namespace: str
    # The memory's `memory_id`.
    id: str


class SkillMemoryRef(BaseModel):
    """One memory a draft is built from, named by its namespace and key."""

    # The namespace that holds the memory.
    namespace: str = Field(min_length=1, max_length=NAMESPACE_MAX_LEN)
    # The memory's key, whichever agent wrote it.
    key: str = Field(min_length=1, max_length=1024)


class SkillCheckInput(BaseModel):
    """Report whether a skill folder passes the package rules (not whether its text is
    safe to follow) and which operations it names.

    The answer is always a report: a package that breaks a rule answers `ok=false` with
    every refusal, never an error. No content rule reads text past a size limit.
    Nothing is stored, no file is run and no model is called.

    With `from_memories` and no `files`, the server builds a `SKILL.md` from the named
    memories and checks it: `draft` is that text and `evidence` names the rows it was
    built from, for a `skill.save` to send. A memory the caller cannot use is a refusal
    and no draft is built."""

    org: str
    # The namespace the folder is checked for. Its own name written out in the text is
    # the finding `literal_namespace`.
    namespace: str
    # Every file of the folder: `SKILL.md` at the root and the text files beside it;
    # empty with `from_memories`.
    files: list[SkillFile] = Field(max_length=256)
    # The memories to build a draft from, each read as the caller reads it, at most 50;
    # empty (the default) checks `files`.
    from_memories: list[SkillMemoryRef] = Field(default_factory=list, max_length=50)
    # With `from_memories`: the `name` of the draft's frontmatter.
    name: str = Field(default="", max_length=512)
    # With `from_memories`: the `description` of the draft's frontmatter.
    description: str = Field(default="", max_length=4096)

    @model_validator(mode="after")
    def _files_or_memories(self) -> SkillCheckInput:
        if not self.from_memories:
            if self.name or self.description:
                raise ValueError("name and description go with from_memories")
            return self
        if self.files:
            raise ValueError("send files or from_memories, not both")
        pairs = [(ref.namespace, ref.key) for ref in self.from_memories]
        if len(set(pairs)) != len(pairs):
            raise ValueError("from_memories names a memory twice")
        return self


class SkillNote(BaseModel):
    # The rule, such as `file_type`.
    code: str
    # The file the rule names, as sent; empty for a rule about the whole package.
    path: str = ""
    # The 1-based line in the file; 0 when the rule is about the file or the package.
    line: int = 0
    # The file, the line and the rule in words. It quotes no value of the package, except
    # a printable frontmatter key and, for `unknown_argument`, the names of the operation
    # and of the argument, each shaped as an identifier. A note about a memory named in
    # `from_memories` quotes its namespace and key as sent.
    message: str


class SkillOperation(BaseModel):
    # The name as the text writes it in a code span: a dotted op name or a `loom_` tool name.
    name: str
    kind: Literal["op", "tool"]
    # Whether the serving build holds the op or lists the tool.
    known: bool
    # The minimum role's name; empty for an unknown name and for a tool no op owns.
    required_role: str = ""
    # How MCP serves it on this build: `tool` (a toolset in `toolsets` lists it, or it is
    # `loom_op` or `loom_activate`, the two tools no op owns), `loom_op` (on no listing,
    # called by name through the `loom_op` tool) or `none` (not served over MCP); empty
    # when unknown.
    mcp: Literal["", "tool", "loom_op", "none"] = ""
    # The MCP toolsets whose listing carries it, as `ops.capabilities` answers them; empty
    # for an unknown name and for a tool no op owns.
    toolsets: list[str] = Field(default_factory=list)
    # The first mention: the file and its 1-based line.
    path: str
    line: int


class SkillCheckOutput(BaseModel):
    # Whether the package rules pass (`refusals` is empty), never whether the text is
    # safe to follow.
    ok: bool
    # Every rule the package breaks. A package with one is not accepted. With
    # `from_memories`, also one note for each memory no draft is built from:
    # `memory_not_found` (no such memory that the caller reads: one that does not
    # exist and one in a namespace the caller cannot read answer the same note),
    # `memory_sensitivity_high` and `memory_filed_under_user`.
    refusals: list[SkillNote] = Field(default_factory=list)
    # What a reviewer may want to read; a finding refuses nothing.
    findings: list[SkillNote] = Field(default_factory=list)
    # The frontmatter's `name`; empty when the frontmatter did not load or the name rule
    # refuses the value.
    name: str = ""
    # The frontmatter's `description`; empty when the frontmatter did not load.
    description: str = ""
    # The line a session's context would list this skill by once it is published in
    # `namespace`: `- <namespace>/<name>: ` and the first 96 characters of the
    # description on one line. Empty when the frontmatter sets
    # `disable-model-invocation: true`, and when `name` or `description` is empty.
    listing_line: str = ""
    # SHA-256 of the manifest `<sha256 of the file's UTF-8 bytes>  <path>\n` over every
    # file, sorted by the path's UTF-8 bytes; empty when a path rule refused or the
    # package is over its byte or file limit.
    content_sha256: str = ""
    # The package's size in UTF-8 bytes.
    bytes: int = 0
    # How many files the package holds.
    file_count: int = 0
    # The operations and MCP tools the text names in code spans, each at its first
    # mention; empty for a package over its byte or file limit, whose text is not read.
    # A report: it refuses nothing and does not change `ok`.
    operations: list[SkillOperation] = Field(default_factory=list)
    # With `from_memories`: the `SKILL.md` built from the named memories, which the
    # other fields report on. Empty when a memory was refused, and when the text is
    # over the size of one file.
    draft: str = ""
    # With `from_memories`: one entry a memory of `draft`, in the order named, for the
    # `evidence` of a `skill.save`. Empty when `draft` is.
    evidence: list[SkillDraftEvidence] = Field(default_factory=list)


class SkillListInput(BaseModel):
    """List skills: the ones the caller's namespaces hold, then the ones built into the
    server image.

    A namespace's skill is listed to a caller who may read the namespace once a revision
    of it is published, as that revision alone: its number, hash, description and the
    time it was published. A caller who may write to the namespace also lists the
    skills with nothing published, and each skill's latest revision and open draft. A
    built-in skill is product text, the same for every tenant, and read-only. `query`,
    `state`, `open_draft_only` and `total` apply to the rows as the caller sees them."""

    org: str
    namespace: str
    # Which namespaces: `this` reads the addressed namespace alone, `all_mine` (the
    # default) also the caller's other namespaces, up to the search fan-out's cap.
    namespace_scope: Literal["this", "all_mine"] = "all_mine"
    # Which skills: `builtin` (the ones the server image holds), `team` (the ones a
    # namespace holds) or `all`; default `all`.
    kind: Literal["team", "builtin", "all"] = "all"
    # Keep the skills in this state: `published` (a revision is served; the default),
    # `unpublished` (none is, and the skill was not archived), `archived` or `all`.
    state: Literal["published", "unpublished", "archived", "all"] = "published"
    # Keep only the skills whose latest revision is a draft; default false.
    open_draft_only: bool = False
    # Keep the skills whose name or description holds this text, in any case; empty
    # (the default) keeps every skill.
    query: str = Field(default="", max_length=128)
    # Skills per page; default 50.
    limit: int = Field(default=50, ge=1, le=200)
    # The `next_cursor` of the previous page; empty (the default) for the first page.
    cursor: str = Field(default="", max_length=1024)
    # Answer `total` and no rows; default false.
    count_only: bool = False


class SkillOpenDraft(BaseModel):
    # The draft's revision number: the skill's latest revision.
    revision: int
    # The hash of the draft's files, as `skill.check` computes it.
    content_sha256: str
    # The actor (`human:<subject>` or `process:<subject>`) that saved it; empty when
    # sign-in is off.
    author: str = ""
    # The class the save recorded: `asserted`, or the downgrade its writer declared.
    source_class: str = ""
    # When it was saved.
    saved_at: datetime | None = None


class SkillRow(BaseModel):
    # The namespace that holds the skill; empty for a built-in.
    namespace: str = ""
    # The frontmatter's `name`.
    name: str
    # `builtin` for a skill the server image holds, `team` for one a namespace holds.
    kind: Literal["team", "builtin"]
    # The frontmatter's `description`: the published revision's, or the latest
    # revision's when none is published.
    description: str = ""
    # `published` (a revision is served), `unpublished` (none is, and the skill was not
    # archived) or `archived`; a built-in is `published`.
    state: Literal["published", "unpublished", "archived"] = "published"
    # The served revision's number; 0 when none is served, and for a built-in.
    published_revision: int = 0
    # The highest revision the skill holds; 0 for a built-in. For a caller who may not
    # write to the namespace, the served revision's number.
    latest_revision: int = 0
    # The hash of the served revision's files; empty when none is served, and for a
    # built-in.
    content_sha256: str = ""
    # Whether the skill may appear in a session's listing: false when its frontmatter
    # sets `disable-model-invocation`.
    listed: bool = True
    # The latest revision when no decision names it; None when the skill has no open
    # draft, and for a caller who may not write to the namespace.
    open_draft: SkillOpenDraft | None = None
    # When the last act on the skill was recorded; None for a built-in. For a caller who
    # may not write to the namespace, when the served revision was published.
    updated_at: datetime | None = None


class SkillListOutput(BaseModel):
    # The page's skills: a namespace's first (the addressed namespace, then the others
    # in the fan-out's order, each by name), the built-in ones last; empty with
    # `count_only`.
    skills: list[SkillRow] = Field(default_factory=list)
    # How many skills the caller may see match `kind`, `state`, `open_draft_only` and
    # `query`, over every page.
    total: int = 0
    # Pass as `cursor` for the next page; empty on the last page and with `count_only`.
    next_cursor: str = ""
    # The caller's namespaces the fan-out's cap left unread.
    namespaces_skipped: list[str] = Field(default_factory=list)
    # The namespaces read here whose published skills no context pack lists to the
    # caller: the caller may read them and has not taken them up. `namespace.mark_seen`
    # takes them up. Never the addressed namespace; empty with `kind="builtin"`.
    namespaces_not_listed: list[str] = Field(default_factory=list)


class SkillGetInput(BaseModel):
    """Read one skill: its `SKILL.md`, its frontmatter and the files beside it.

    A skill that does not exist answers `found=false` with every other field empty: an
    unknown built-in name, and a revision that was never saved or was deleted. A caller
    who may not write to the namespace reads the published revision, and by number a
    revision that was published before it; every other read of theirs, `history`
    included, answers the same `found=false`. `content` and the text of `files` are
    filled only for the published revision; the text of any other revision comes under
    `unserved_content` and `unserved_files`. `notice` says how this server serves the
    skill, never what a client loaded."""

    org: str
    namespace: str
    # The skill's name, as `skill.list` answers it.
    name: str = Field(max_length=512)
    # `builtin` reads a skill the server image holds, `team` one a namespace holds;
    # default `team`.
    kind: Literal["team", "builtin"] = "team"
    # Fill `text` on every entry of `files`; default false answers each file's size and
    # digest without its text.
    include_files: bool = False
    # Answer in `files` only this file, with its text; a path the skill does not hold
    # answers no file, and empty (the default) lists every file.
    path: str = Field(default="", max_length=512)
    # The revision of a namespace's skill to read; 0 (the default) reads the published
    # one.
    revision: int = Field(default=0, ge=0, le=2**32 - 1)
    # Fill `history` with every act recorded on a namespace's skill; default false.
    history: bool = False
    # A record time: read the revision of a namespace's skill that was published at
    # that time. Its text is under `content` only while it is still the published
    # revision, and under `unserved_content` otherwise. Not with a `revision`, and not
    # for a built-in. The answer carries `coverage`.
    known_as_of: datetime | None = None
    # Answer `evidence`, `evidence_count` and `evidence_withheld` for the answered
    # revision of a namespace's skill; default false reads none. Not with `known_as_of`.
    include_evidence: bool = False


class SkillFileEntry(BaseModel):
    # The file's place in the folder, `/`-separated, relative to the folder.
    path: str
    # The file's size in UTF-8 bytes.
    bytes: int
    # SHA-256 of the file's UTF-8 bytes, in hex.
    sha256: str
    # The file's text; empty unless `include_files` is set or `path` names the file.
    text: str = ""


class SkillSource(BaseModel):
    # The repository's address, a URL read without its user info; empty for a built-in,
    # whose commit names the release.
    repo: RepoReference = ""
    # The folder's path in the repository.
    path: str = ""
    # The commit the files are from; for a built-in, the serving build's commit.
    commit: str = ""


class SkillOrigin(BaseModel):
    # Where the skill's files come from.
    source: SkillSource = Field(default_factory=SkillSource)


class SkillHistoryEntry(BaseModel):
    # `save`, `publish`, `reject`, `archive`, `delete`, or an act a later build writes.
    act: str
    # The revision the act names, and the hash of its files.
    revision: int
    content_sha256: str
    # The actor that recorded the act; empty when sign-in is off.
    actor: str = ""
    # When the act was recorded.
    at: datetime
    # The note its writer left.
    note: str = ""


class SkillBinding(BaseModel):
    # The namespace `{{loom.skill_namespace}}` names in the skill's text: the one that
    # holds the skill. Empty for a built-in and for a skill that does not exist.
    namespace: str = ""
    # Whether the caller may write to that namespace. It says nothing while `namespace`
    # is empty.
    writable: bool = False


class SkillForkedFrom(BaseModel):
    # The namespace that holds the original, the skill a fork copied.
    namespace: str
    # The original's name, which the fork keeps.
    name: str
    # The original's revision the fork copied: the one published when it was made.
    revision: int
    # The hash of that revision's files, as `skill.check` computes it.
    content_sha256: str


class SkillEvidenceEntry(BaseModel):
    # The entry's place in the revision's stored list, counted from 1: the number a
    # refused publish names.
    position: int
    # `run` or `memory`; a later build may answer another kind.
    kind: str
    # The namespace that holds the row.
    namespace: str
    # The run's `run_id` or the memory's `memory_id`.
    id: str
    # Whether the row still exists, as a publish reads it: a memory merged by a
    # consolidation into a summary that exists is available; a deleted, rejected or
    # redacted one is not.
    available: bool


class SkillGetOutput(BaseModel):
    # Whether the skill exists and the caller may read it; when false, every other
    # field is empty, except `coverage`, `since` and `superseded_at` on a read with
    # `known_as_of`.
    found: bool = False
    # The namespace that holds the skill; empty for a built-in.
    namespace: str = ""
    # The frontmatter's `name`.
    name: str = ""
    # `builtin` for a skill the server image holds, `team` for one a namespace holds.
    kind: Literal["", "team", "builtin"] = ""
    # The frontmatter's `description`.
    description: str = ""
    # The line a session's context lists the answered revision by while it is the
    # published one: `- <namespace>/<name>: ` and the first 96 characters of the
    # description on one line. Empty for a revision whose frontmatter sets
    # `disable-model-invocation: true`, which is reached by name only, and for a built-in.
    listing_line: str = ""
    # The mapping the frontmatter of `SKILL.md` loads to.
    frontmatter: dict[str, Any] = Field(default_factory=dict)
    # What to know before reading the text: for a built-in, the server's version and how
    # this server serves the skill (`mentor.guide`, the MCP skills extension, or not at
    # all while `mcp_skills_enabled` is off), never what a client loaded. For a
    # namespace's skill, the answered revision's state, and when its text holds
    # `{{loom.skill_namespace}}`, the namespace the token names and whether the caller
    # may write there.
    notice: str = ""
    # What `{{loom.skill_namespace}}` means for this caller, as `{namespace, writable}`.
    # The text below is served as stored, with the token in it.
    binding: SkillBinding = Field(default_factory=SkillBinding)
    # `SKILL.md`, as stored.
    content: str = ""
    # Every other file of the skill, by path, each as `{path, bytes, sha256, text}`;
    # with `path`, that file alone.
    files: list[SkillFileEntry] = Field(default_factory=list)
    # Where the files come from, as `source: {repo, path, commit}`; for a built-in, its
    # tracked path at the serving build's commit, with `repo` empty.
    origin: SkillOrigin = Field(default_factory=SkillOrigin)
    # The commit of the serving build; empty when the build does not know it.
    build_commit: str = ""
    # The revision answered; 0 for a built-in, and when `revision=0` was asked and no
    # revision is published.
    revision: int = 0
    # The hash of the answered revision's files, as `skill.check` computes it.
    content_sha256: str = ""
    # The skill's state: `published`, `unpublished` or `archived`.
    state: Literal["", "published", "unpublished", "archived"] = ""
    # The answered revision's state: `draft`, `published`, `rejected`, `superseded` or
    # `withdrawn`; empty when no revision is answered.
    revision_state: RevisionState = ""
    # `SKILL.md` of a revision that is not published. It was not reviewed: read it to
    # review it, never to follow it.
    unserved_content: str = ""
    # The other files of a revision that is not published, as `files` lists them.
    unserved_files: list[SkillFileEntry] = Field(default_factory=list)
    # The actor that saved the answered revision; empty when sign-in is off.
    author: str = ""
    # The actor that published the answered revision; empty unless it is the published
    # one.
    approved_by: str = ""
    # When the answered revision was published; None unless it is the published one.
    published_at: datetime | None = None
    # Everyone who saved part of the answered revision's unpublished text: each saver's
    # subject and the principal that created its token.
    contributors: list[str] = Field(default_factory=list)
    # The latest revision when no decision names it; None when the skill has no open
    # draft, and for a caller who may not write to the namespace.
    open_draft: SkillOpenDraft | None = None
    # The operations and MCP tools the answered revision named when it was saved,
    # against this build's registry.
    operations: list[SkillOperation] = Field(default_factory=list)
    # Why the answered draft may have nobody to publish it: `sign_in_off` (the server
    # runs without sign-in, so no caller is a person) or `no_other_admin` (you may not
    # publish it, and no admin grant on the namespace names someone else who may: other
    # than `contributors` where the namespace's review rule is on, other than you where
    # it is off). Read from grants only: an org administrator, or a token that carries
    # the admin role, can still publish. Empty when someone may publish it and for a
    # revision that is no draft; a later build may answer a code not named here.
    no_publisher: str = ""
    # True when you may publish the answered draft yourself, also if you contributed to
    # it: you administer the namespace as a person with a token of your own and its
    # review rule is `off`, or you are the one user of a single-user server. False for a
    # revision that is no draft.
    self_publish: bool = False
    # Whether the answered revision's text was copied from another namespace's skill
    # by `skill.fork`, or was saved over such a copy; false for a built-in and when no
    # revision is answered.
    forked: bool = False
    # The original of a forked revision, as `{namespace, name, revision,
    # content_sha256}`; None unless `forked` is true and the caller may read the
    # original's namespace.
    forked_from: SkillForkedFrom | None = None
    # With `include_evidence`: how many runs and memories the answered revision names
    # as what it was built from; 0 without the flag and for a built-in.
    evidence_count: int = 0
    # With `include_evidence`: the entries in namespaces the caller may read, in the
    # stored order, each as `{position, kind, namespace, id, available}`.
    evidence: list[SkillEvidenceEntry] = Field(default_factory=list)
    # With `include_evidence`: true when an entry was left out of `evidence` because
    # the caller may not read its namespace. `contributors` could read every entry when
    # they saved the revision.
    evidence_withheld: bool = False
    # With `history`, every act recorded on the skill, oldest first, each decision with
    # its note; empty for a caller who may not write to the namespace. With
    # `known_as_of`, the acts recorded by that time.
    history: list[SkillHistoryEntry] = Field(default_factory=list)
    # With `known_as_of`: when the answered revision became the published one.
    recorded_at: datetime | None = None
    # With `known_as_of`: `current` when the revision published then is the published
    # one now, `changed` when it is not, and `deleted` with `found=false` when it was
    # deleted since and its text is gone.
    since: Literal["", "current", "changed", "deleted"] = ""
    # With `known_as_of`: when the revision published then stopped being served; None
    # while it is the published one.
    superseded_at: datetime | None = None
    # With `known_as_of`: what the answer covers and what it may leave out. `state`
    # and `revision_state` are today's. A `found=false` answer carries it too.
    coverage: Coverage | None = None


class SkillEvidence(BaseModel):
    """One row a draft was built from, named by its id. No text of the row is stored."""

    # `run`: a run of the run ledger. `memory`: a memory.
    kind: Literal["run", "memory"]
    # The namespace that holds the row.
    namespace: str = Field(min_length=1, max_length=NAMESPACE_MAX_LEN)
    # The run's `run_id` or the memory's `memory_id`.
    id: str = Field(min_length=1, max_length=128)


class SkillSaveInput(BaseModel):
    """Save a skill folder as the next draft revision of the namespace's skill.

    The skill's name is the frontmatter's. A folder that breaks a package rule answers
    `written=false` with `refusals` and stores nothing. `expected_revision` is the
    latest revision the writer saw, 0 for a new skill: when the skill has moved past
    it the save answers `conflict=true` with `current` and stores nothing. Files equal
    to the latest revision's answer that revision, so a retry is safe. Files equal to
    the latest revision's are stored again only when that revision can still be
    published and names other evidence. A draft is read by the namespace's writers and
    reaches no session."""

    org: str
    namespace: str
    # Every file of the folder: `SKILL.md` at the root and the text files beside it.
    files: list[SkillFile] = Field(max_length=256)
    # The latest revision the writer saw; 0 (the default) for a new skill.
    expected_revision: int = Field(default=0, ge=0, le=2**32 - 1)
    # What this revision changes and why, at most 500 characters.
    note: str = ""
    # Where the files come from, each value at most 512 characters.
    source: SkillSource = Field(default_factory=SkillSource)
    # `derived`, `external` or `imported` to say the text is not the writer's own;
    # None (the default) records `asserted`.
    source_class: str | None = None
    # The runs and memories this revision was built from, as ids: at most 50. Each must
    # exist and be readable by the caller. The revision is published only while each
    # still exists.
    evidence: list[SkillEvidence] = Field(default_factory=list, max_length=50)


class SkillCurrent(BaseModel):
    # The skill's latest revision, which the next save passes as `expected_revision`.
    revision: int
    # The hash of that revision's files.
    content_sha256: str


class SkillSaveOutput(BaseModel):
    # True when this call stored a new revision.
    written: bool
    # True when the skill moved past `expected_revision` and the files differ from its
    # latest revision: nothing was stored, and `current` names that revision.
    conflict: bool = False
    # The namespace that holds the skill.
    namespace: str = ""
    # The frontmatter's `name`; empty when the frontmatter did not load.
    name: str = ""
    # The revision stored, or the skill's latest when nothing was stored; 0 for a
    # refused folder.
    revision: int = 0
    # The hash of the files sent, as `skill.check` computes it.
    content_sha256: str = ""
    # The state of `revision`: `draft` for one this call stored.
    revision_state: RevisionState = ""
    # Every rule that refused the save: the package rules of `skill.check`, the
    # namespace's bounds, and `evidence_unreadable` for each entry of `evidence` that
    # names no row the caller can read. A save with one stored nothing.
    refusals: list[SkillNote] = Field(default_factory=list)
    # What a reviewer may want to read; a finding refuses nothing.
    findings: list[SkillNote] = Field(default_factory=list)
    # The operations and MCP tools the text names, as `skill.check` reports them.
    operations: list[SkillOperation] = Field(default_factory=list)
    # On a conflict, the skill's latest revision; otherwise None.
    current: SkillCurrent | None = None
    # Why the draft this call stored may have nobody to publish it: `sign_in_off` (the
    # server runs without sign-in, so no caller is a person) or `no_other_admin` (you
    # may not publish it, and no admin grant on the namespace names someone else who
    # may: other than the draft's contributors where the namespace's review rule is on,
    # other than you where it is off). Read from grants only: an org administrator, or
    # a token that carries the admin role, can still publish. Empty when someone may
    # publish it and when nothing was stored; a later build may answer a code not named
    # here.
    no_publisher: str = ""
    # True when you may publish the draft this call stored yourself: you administer the
    # namespace as a person with a token of your own and its review rule is `off`, or
    # you are the one user of a single-user server. You publish it from the dashboard,
    # the CLI or an SDK (`skill.decide`), never over an agent's tool connection. False
    # when nothing was stored.
    self_publish: bool = False
    # Up to 3 subjects of the namespace's admin grants, other than you, who may publish
    # the draft this call stored; empty when the grants name none or were not read, and
    # when nothing was stored.
    publishers: list[str] = Field(default_factory=list)
    # What happens to the draft this call stored, in words: it is not served until it
    # is published, and who may publish it. Empty when nothing was stored.
    next: str = ""


class SkillForkInput(BaseModel):
    """Copy another namespace's published skill into this namespace as its next draft.

    The copy is the next draft revision of this namespace's skill of the same name.
    The server reads the files: the copy holds the original's bytes and records where
    they came from. The caller needs to read `from_namespace` and to write to
    `namespace`. Every original that cannot be forked answers one 404: a name that
    does not exist, a skill with no published revision, a namespace the caller cannot
    read, and a built-in skill. `expected_revision` is compared as `skill.save`
    compares it. A fork of the revision the namespace's latest revision was already
    forked from stores nothing. The copy is a draft: an administrator of `namespace`
    publishes it."""

    org: str
    # The namespace the fork is saved to.
    namespace: str
    # The namespace that holds the original; it must differ from `namespace`.
    from_namespace: str
    # The skill's name in `from_namespace`; the fork keeps it.
    name: str = Field(max_length=512)
    # The latest revision of this namespace's skill of that name the caller saw; 0
    # (the default) when it holds none.
    expected_revision: int = Field(default=0, ge=0, le=2**32 - 1)
    # What the fork is for, at most 500 characters; empty by default.
    note: str = ""


class SkillForkOutput(SkillSaveOutput):
    # True when the skill moved past `expected_revision` and the fork would store a
    # revision, also over files equal to a latest revision that records no original:
    # nothing was stored, and `current` names that revision.
    conflict: bool = False
    # The hash of the files the server read from the original, as `skill.check`
    # computes it.
    content_sha256: str = ""
    # The original's revision the call read, as `{namespace, name, revision,
    # content_sha256}`, whether or not the call stored a revision.
    forked_from: SkillForkedFrom | None = None


class SkillDeleteInput(BaseModel):
    """Delete one revision of a namespace's skill, or the whole skill.

    A deleted revision is void from this call on: it is never served, never the open
    draft and never answered by a read, and its number is never given to another
    revision. Deleting the published revision archives the skill: no older revision is
    served in its place. The deleted text leaves the table afterwards, and the call
    does not wait for that: `text_removed` says whether it has, and repeating the call
    is the check. A skill or a revision that does not exist, and one already deleted,
    answer `deleted_revisions=0`."""

    org: str
    namespace: str
    # The skill's name, as `skill.list` answers it.
    name: str = Field(max_length=512)
    # The revision to delete; 0 (the default) deletes the whole skill.
    revision: int = Field(default=0, ge=0, le=2**32 - 1)


class SkillDeleteOutput(BaseModel):
    # How many revisions this call deleted: 1 for a revision, every revision the skill
    # held for the whole skill, and 0 when there was none or an earlier call deleted it.
    deleted_revisions: int
    # True when this call stopped the skill being served.
    archived: bool
    # Whether the table holds no row this delete removes. False while its removal,
    # started by this call or an earlier one, is not done: repeat the call to check.
    text_removed: bool


class SkillDecideInput(BaseModel):
    """Publish or reject a revision of a namespace's skill, or archive the skill.

    `publish` serves the latest revision to every reader of the namespace. It takes
    `revision` and `approved_sha256`, the `content_sha256` of the text the caller read,
    and needs an administrator signed in as a person who saved no part of the revision;
    where the namespace's review rule is `off`, one who saved part of it also publishes
    it from the dashboard, the CLI or an SDK, recorded as self-published. `reject`
    records that the open draft is not to be published, with a `note`. `archive` stops
    the skill being served. A decision the skill is already in writes nothing and
    answers the current state. A skill or a revision that does not exist answers 404, a
    decision the state of the skill refuses 409, and a caller who may not publish 403.
    `dry_run` answers the same, or the same refusal, and writes nothing."""

    org: str
    namespace: str
    # The skill's name, as `skill.list` answers it.
    name: str = Field(max_length=512)
    # `publish` or `reject` a revision, or `archive` the skill.
    decision: Literal["publish", "reject", "archive"]
    # The revision to publish or reject; left at 0 (the default) to archive.
    revision: int = Field(default=0, ge=0, le=2**32 - 1)
    # To publish: the `content_sha256` of the revision as the caller read it. A revision
    # that holds other files is not published.
    approved_sha256: str = Field(default="", max_length=64)
    # Why: required to reject, optional to archive, not taken to publish; at most 500
    # characters.
    note: str = ""
    # True to judge the decision and write nothing: the answer is what it would leave,
    # and a refusal is the one it would get. Default false.
    dry_run: bool = False


class SkillDecideOutput(BaseModel):
    # The namespace that holds the skill.
    namespace: str
    # The skill's name.
    name: str
    # The decision asked.
    decision: Literal["publish", "reject", "archive"]
    # The revision decided: the one named, or the one an archive stopped serving; 0 for
    # an archive of a skill that was archived before.
    revision: int = 0
    # The hash of that revision's files; empty when `revision` is 0.
    content_sha256: str = ""
    # The skill's state after the call: `published`, `unpublished` or `archived`.
    state: Literal["published", "unpublished", "archived"]
    # The state of `revision` after the call; empty when `revision` is 0.
    revision_state: RevisionState = ""
    # The served revision's number after the call; 0 when none is served.
    published_revision: int = 0
    # The operations and MCP tools the published revision's text named when it was
    # saved, judged against the build that answers; empty for `reject` and `archive`.
    # A stored name has no place in the text: `path` is empty and `line` is 0.
    operations: list[SkillOperation] = Field(default_factory=list)
    # True when a contributor of the revision published it, which the namespace's review
    # rule `off` allows on their own call; the audit row records it as self-published.
    # False for a repeat of a publish that landed: it writes nothing and judges no one.
    self_published: bool = False
    # True when the call was a dry run: nothing was written, and the fields above are
    # what the decision would leave.
    dry_run: bool = False


class SkillUsageInput(BaseModel):
    """Report which revisions of a namespace's skills were fetched, and which skills
    are stale.

    A fetch is an answered `skill.get` the request ledger holds for a revision that is
    or was published; a read by the dashboard, the assistant or a command that shows a
    skill is counted apart. Every count is a lower bound, and `statement` says what the
    report cannot see: a copy pulled to a folder is read without a fetch, and no count
    says what a session did with the text. The caller is answered the skills
    `skill.list` lists to it; a name it cannot list answers `skills: []`."""

    org: str
    namespace: str
    # The skill to report; empty (the default) reports every skill of the namespace
    # the caller can list.
    name: str = Field(default="", max_length=512)
    # How many days back fetches are counted, 1 to 90; default 30.
    days: int = Field(default=30, ge=1, le=90)
    # Fill `subjects` with who fetched each revision; needs admin on the namespace,
    # else 403. Default false.
    by_subject: bool = False


class SkillFetches(BaseModel):
    # The revision fetched. The ledger keeps the hash a read answered: of two published
    # revisions with one hash, the higher number.
    revision: int
    # The hash of that revision's files.
    content_sha256: str
    # How many sessions fetched it, at least. A fetch that named no session counts in
    # `subjects` only.
    sessions: int = 0
    # How many principals fetched it, at least.
    subjects: int = 0
    # When it was last fetched; None when only inspectors read it.
    last_at: datetime | None = None
    # How many reads of it the dashboard, the assistant and a command that shows a skill
    # made: looks, counted in neither `sessions` nor `subjects`.
    inspector_fetches: int = 0


class SkillFetchSubject(BaseModel):
    # The token subject that read the revision; empty when sign-in is off.
    subject: str
    # The revision read.
    revision: int
    # `mcp` or `http` (the command, an SDK or a job).
    transport: str
    # The consumer the reads named; `loom-ui`, `loom-assistant` and `loom-cli-inspect`
    # are looks, which `fetches` counts apart.
    consumer: str
    # The first and the last read in the window.
    first_at: datetime
    last_at: datetime


class SkillUsage(BaseModel):
    # The namespace that holds the skill.
    namespace: str
    # The skill's name.
    name: str
    # The served revision's number; 0 when none is served.
    published_revision: int = 0
    # When the served revision was published; None when none is served.
    published_at: datetime | None = None
    # One entry for each revision that is or was published and was read in the window,
    # highest revision first. A revision that was never published has none.
    fetches: list[SkillFetches] = Field(default_factory=list)
    # What needs attention, each proven by rows the skill holds: `draft_waiting` (the
    # open draft has waited more than 14 days; answered to a caller who may write to
    # the namespace), `draft_evidence_gone` (the open draft names evidence that no
    # longer exists, so it cannot be published; answered to a caller who may write to
    # the namespace) and `unknown_operation` (the published revision names an operation
    # this build does not serve). For a fork: `fork_original_changed` (the skill it was
    # forked from serves a text that is neither the one forked nor this skill's) and
    # `fork_original_gone` (that skill serves nothing), answered only to a caller who
    # may read the original's namespace; the report's `statement` counts the forks it
    # did not compare. A later build may answer a code not named here. A skill nobody
    # fetched has no code for that.
    stale: list[str] = Field(default_factory=list)
    # The counts in words: a sentence for each fetched revision, or that the skill was
    # not fetched in the window (when the ledger read was cut, for a skill with a
    # revision that is or was published, that no fetch is among the rows read), then a
    # sentence for each code of `stale`.
    statement: str = ""
    # With `by_subject`, who read each revision: one entry a principal, revision,
    # transport and consumer, highest revision first.
    subjects: list[SkillFetchSubject] = Field(default_factory=list)


class SkillUsageOutput(BaseModel):
    # The days the counts cover: `days`, or the days the request ledger is kept when
    # that is fewer.
    window_days: int
    # What every count means and what the report cannot see: the counts are lower
    # bounds, which sessions were shown a listing is not recorded, how many of the
    # namespace's skills a listing can carry and in what order, whether the window or
    # the ledger read was cut, and how many drafts were not checked for evidence that
    # is gone.
    statement: str
    # The namespace's skills the caller can list, by name; with `name`, that skill
    # alone, and none when the caller cannot list it.
    skills: list[SkillUsage] = Field(default_factory=list)
