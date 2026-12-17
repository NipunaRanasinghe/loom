# Sharing knowledge

A collection is a namespace that only grants open. A grant can name a person signed in
to Loom, or an end user, group or agent of a service in front of Loom. A collection
inherits the grants of the collection it sits in. This page describes that model, why it
has this shape, and what it costs.

## The model

```mermaid
flowchart LR
    G["end-user token<br/>(signed per request)"] -->|"sub: user:u1<br/>agent: agent:a1"| R["request runs as user:u1"]
    R --> P["principals:<br/>user:u1, its groups, agent:a1, everyone"]
    P --> M["each principal's grants<br/>(cached grant maps)"]
    T["collection tree<br/>(loom.collections)"] --> D{"best role on the collection<br/>or an ancestor"}
    M --> D
    D -->|">= required"| A["admitted"]
    D -->|"otherwise"| X["refused"]
```

- **Collections.** A collection is a namespace with `kind = 'collection'` and a row in
  `loom.collections` naming its parent. `collection.create` makes one (the creator holds
  `admin`), `collection.move` puts it under another collection or detaches it,
  `collection.list` lists the ones the caller can read, each with the caller's role there
  and its title and description (the dashboard's Library shows them). With
  `include_document_counts=true`, each returned collection also carries its direct live
  document count, excluding child collections. Counts read the same current document
  metadata as `knowledge.list`, which can lag a commit awaiting publication. Without
  that option, `document_count` is null. Only namespaces authorized for the returned
  page are counted, in one grouped query.
  `collection.delete` takes one out of the directory and the tree (its children become
  top-level) once an erasure of it has taken what it holds off disk
  (`namespace.delete` refuses a collection). A
  deleted collection's name is never used again, and no grant reaches it any more. A
  document lives in one collection and follows its grants from the moment it is written;
  `knowledge.move` writes it into another, whose grants it follows from then on, and
  deletes it where it was ([moving documents](../features/knowledge.md#moving-documents)).
- **Collections in the namespace lists.** `namespace.list_mine` gives a collection
  `kind = 'collection'` from its directory row; a `col-` name with no row takes
  `collection`, or `personal` for `col-me-…`, from its reserved prefix, so it still reads
  as a collection. Each `list_mine` row also carries the directory's `title`. A refusal
  on a collection says "cannot access the collection org/name", chosen by the prefix
  alone, so it reads the same whether or not the collection exists. The dashboard never
  shows a collection as a namespace: the Library lists them, the token form and Flow give
  them a Collections heading of their own, and admin Users tags each grant on one inline
  ("collection Research · writer"), each by its title, and another person's own collection
  as "personal collection".
- **A collection's name and its title.** The name is the address: grants, search scope,
  audit and erasure key on it, so it is unique in the org and never reused. The title is
  what people see; titles repeat. `collection.create` with `derive_name` takes a title
  and derives the name (`server/identity/domain/collection_names.py`): the title's slug
  (`col-q3-plans`), else the slug with a four-character suffix hashed from the request,
  so a retry walks the same names. For a derived create, within one parent a title names
  one collection (at the top level, one per creator): a create whose title one already
  has answers it with `created: false`, which makes it safe to retry and a folder upload
  safe to repeat. A create that names the collection keeps the title it is given, without
  that check. A title is what people read, not an identity: two titles can look alike
  (letters from different scripts do), and the address tells the collections apart; the
  dashboard shows it beside a title that looks like another. The title sits in
  `loom.namespaces.title`, beside the description: every writer of an existing directory
  row copies the row whole, so a build that does not know the column keeps it. A name
  already used answers `COLLECTION_NAME_TAKEN`, saying whether a deleted collection held
  it, with a free name to use instead.
- **Only grants open a collection**, and only one in the tree: a `col-` name that was
  deleted, or never created, admits no one but a platform admin. A collection is known by
  its name (`col-…`; the prefix is reserved: `namespace.register` and `namespace.restore`
  refuse it), so `check_authorized` hands it to `server/auth/sharing.py` before any other
  rule, with no read. A token's namespace claim, an org admin role and the code-namespace
  rules reach no collection; a scoped or delegated token reaches one no further than its
  own claim names it, and a delegated one no further than its creator's role there. A
  token with an `ns_write` claim writes no collection outside it (it holds `viewer` there
  at most), as on any namespace. A platform admin passes, for operator erasure and export.
- **Principals.** A request holds its subject, every group whose members include it, the
  agent its end-user token signs in, and `everyone`. A grant names any of them: a login
  handle or email, an `sa:` service account, `user:<id>`, `group:<id>`, `agent:<id>` or
  `everyone`. Groups, agents and `everyone` hold grants on collections only.
- **Inheritance.** A collection's role for a request is the best role any of its
  principals holds on the collection or on one of its ancestors, at most eight up. A child
  only adds to what its parents give. To make a child narrower, detach it: it then keeps
  its own grants only.
- **Imported copies.** A grant on a collection, or on one it sits in, opens every copy
  its `collection_wide` sources imported, whatever the provider permits
  ([who reads a source's copies](../features/knowledge.md#who-reads-a-sources-copies)). A
  connected source stops, and its copies are retired, when its owner no longer holds
  `writer` on the collection in their own name
  ([connected accounts](document-sources.md#connected-accounts)).
- **Personal collections.** Each end user has one, `col-me-<hash of org and user>`; a
  request names it `namespace: "@me"`, which only the server maps. Its name says whose it
  is: it admits that user (as admin) and no one else (an org admin's export of that user
  reads it, see below), takes no grant, sits in no tree, and needs no setup (its
  directory row appears with its first write). It holds the user's own documents (their
  files, a chat's attachments), chunked and embedded whatever their text holds, and the
  memories a chat writes for them. A message the user saves from a chat is not a
  document there; see [Saved messages](#saved-messages).

## Saved messages

A chat's saved message is a conversation turn flagged for its user:
`conversation.save_message` saves one, `conversation.unsave_message` withdraws it,
`conversation.list_saved_messages`, `conversation.saved_status` and
`conversation.search_saved_messages` read them
([Saving single messages](../features/conversations-and-sessions.md#saving-single-messages)).
The same five ops serve both ways a chat runs in front of Loom:

- **A chat that records its conversations** in its own namespace writes the transcript
  with a namespace-scoped writer token and calls these ops with a token pinned to the
  user (`read_user_id`). Saving a turn the transcript holds flags it in place, so the
  message is stored and embedded once; the transcript row decides its owner, so two
  users never both save one turn, and compaction keeps a saved turn.
- **A chat that signs end-user tokens** calls them with `namespace: "@me"`. The other
  conversation ops refuse an end-user token (it is pinned to one user, and a thread has
  no user axis to bound), so no transcript lives in a personal collection: a save there
  stores the text the request sends as a saved-only row, and unsaving it removes the row.
  As under the pinned token above, a body naming another user is refused with 403.

A save that is not indexed answers `indexed: false` with a `reason` (listed on the
feature page). A client draws a conversation's saved state with one
`conversation.saved_status` call, and a user erasure takes the user's conversation rows,
saved ones included.

## Collection spend policy

[`collection.budget_set`](../reference/operations/collection.md#collectionbudget_set)
lets a collection's admin change its USD cap over the current hour and the 24 before
it, its separate named-user cap and its budget warning inbox. An omitted field keeps its
stored value; a zero cap inherits the server default, and an empty inbox disables
warnings. A warning inbox must belong to the same collection. Personal, missing and
retired collections cannot be configured through this operation.

The audited operation holds the directory-row claim from read through write and carries
every unrelated directory column forward. It changes no collection membership, tree,
visibility or login state. `namespace.register` refuses collection names. Budget status
and admission guards read the same directory columns for collections as for other
namespaces; the operation changes no spend events or enforcement thresholds. Both
adjacent builds read the same stored fields, so the operation requires no schema change.
The Library's collection menu provides the same budget controls.

## Identity

A service in front of Loom (a chat app) signs a short-lived token for each request it
makes for one of its users, with a key registered for it as an end-user issuer
(`LOOM_JWT_END_USER_ISSUERS_JSON`: issuer → the orgs it may sign for, and its RS256 keys,
fetched from its `jwks_url` or listed by kid). The token names the user (`sub:
user:<id>`), one of those orgs, its own id (`jti`), and, when the request runs inside one
of its agents, that agent (`agent: agent:<id>`). `server.auth.jwt` verifies it into the
request's identity: subject `user:<id>`, the `viewer` role of an org member with no claim,
and reads pinned to that user's rows (`read_scope = own_user`). There is no long-lived
secret per customer, and no header can name a different user.

| An end-user token may name              | It may not                                                   |
| --------------------------------------- | ------------------------------------------------------------ |
| one user and one agent, in a listed org | name an org its issuer does not list, or none                |
|                                         | carry namespaces, roles or a read scope                      |
|                                         | lack a `jti`                                                 |
|                                         | live longer than `LOOM_JWT_END_USER_MAX_TTL_SECONDS` (5 min) |
|                                         | be signed by a key of another issuer                         |

An end-user key verifies only its own issuer's tokens, and only as an end user: it can
never sign a Loom-shaped token (another `sub`, roles, Loom's own issuer). The agent is a
signed claim because an agent's grants widen what the request reaches; the service
decides who may use which agent before it signs one in, so Loom keeps no copy of that.

An issuer's `orgs` are exact names or `prefix*` patterns, never `*`: one issuer serves the
orgs of its own deployment, and a stolen key reaches no other. A process fetches a
`jwks_url` at the first token it sees from the issuer, and again at a use past
`LOOM_JWT_END_USER_JWKS_REFRESH_SECONDS` (5 min) while the old keys serve; a token whose
`kid` the keys lack fetches again at most every 30 s, so a key the issuer rotates in
verifies within that. When a fetch fails the last keys serve until
`LOOM_IDENTITY_PROVIDER_KEYS_STALE_S` after the last fetch that worked; with none, the
issuer's tokens are answered 503, never admitted (`server/auth/issuer_keys.py`). A key is
never both an end user's and a federated one (`LOOM_JWT_PUBLIC_KEYS_JSON`), compared by key,
not kid: a federated key verifies Loom-shaped tokens.

Ids are lowercase (`server/core/principals.py`), so two spellings never name one user; a
SCIM member is the service's own lowercase user id, not an identity provider's. Of the
org-level ops (those that name no namespace to gate), an end user may call only
`collection.create`, `collection.list`, `namespace.list_mine`, `grants.pending_for_me` and
`mentor.guide` (the static agent guide).
An end-user token is served by the op endpoint and `knowledge.download`; MCP, `/v1/me/*`,
the admin routes and the task watch refuse it (403). A trusted caller
(`LOOM_TRUSTED_CALLERS`) acts for Loom subjects only and cannot assert a subject spelled
like a grant principal (`user:`, `group:`, `agent:`, `everyone`, in any case, bare or
after a `/`). One user is cut off by revoking their tokens (`loom revoke-token --subject
<org>/user:<id>`, the org named: `user:<id>` names one person per org, so a bare id
revokes no end user's token) and grants, or by erasing them. `/oauth/revoke` revokes
nothing for an end-user token: its `jti` is its issuer's to choose, and the revocation
list spans the deployment, so revoking it there could name another org's token or subject.

**Everyone** is a built-in principal every request acting in the org holds: a grant to
`everyone` on a collection opens it to the whole org (a chat app's "public"), with no
group to keep in step with the org's users. No token is ever `everyone`.

**An agent's files** go in a collection of its own (say `col-agent-<id>`) granted to
`agent:<id>`: whoever the service signs in with that agent reads them. An agent's search
and listing name its collections explicitly (`knowledge.search` and `knowledge.list` with
`namespaces`), each checked as a read of its own, so it never reaches another agent's
files; a chat's attachments go in the user's `@me` with the conversation as their
`session_id`.

**Groups** come from one place: SCIM `/scim/v2/Groups`, written with a token of the org's
admin. The group lands in that org; a member is a user id, held as `user:<id>`.
Membership is read by Loom on every request, never claimed by a token, so removing a
member takes effect within the consistency window below.

## Invitations

`grants.invite` gives a person a role by what an admin knows of them. An email verified
for an account (an SSO account or an `sso_links` row) is granted at once through
`grants.create`, under that account's handle. So is a login handle that owns an active
namespace of the org (an account's own, or one registered for that owner) or holds a
live grant there (a person whose tokens Loom did not mint at sign-in has no account
row), under the spelling stored for it. The answer names the subject as `grants.create`
writes it: a handle that is itself another account's verified email moves onto that
account's handle. Only a verified tie counts for an email: a row's `owner_email` and a
grant's subject are whatever their writer typed, and `namespace.register` takes any
owner. A handle may count on the same fields because sign-up refuses a name a namespace
is owned under or a grant names (`self_signup.refuse_empowered`), so no account made
later takes a grant meant for it. A request with no token, which only a server with auth
off serves, grants any other person as typed: no one signs in there to accept a link.
Any other email, one plain address as sign-up checks it (a dot-atom local part of at
most 64 bytes and a domain IDNA encodes, with a dot and a top-level label of two letters
or more or `xn--`, 254 bytes in all, so no list, display name or comment), gets an
invitation: a `loom.namespace_invites` row and the link
`/spaces#invite=<secret>&org=…&namespace=…`. The link is the credential. Only the
secret's SHA-256 is stored, as the row's `invite_id`, and the link works once, for seven
days by default (`invite_ttl_seconds`). The answer carries the link for the admin to
pass on, and the server may also email it, as below. An invitation is made only on an active
namespace, where its link can be accepted. With a token, any other handle is refused
with 404, so a typo is never kept as a grant for whoever signs up under that handle
later.

Where sign-in is single sign-on only (`oauth_login_provider = "oidc"`), the identity
provider verifies every account's email, so an email no account holds is granted as typed
through `grants.create` instead, and reaches that person at their first sign-in. There is
no link to pass on. The address is checked as for a link: a list, a display name or a
domain without a dot is refused, since no identity provider signs anyone in as it.

For a person whose tokens Loom does not mint at sign-in (an upstream gateway's,
`loom mint-token`'s, or a trusted caller's on their behalf), a handle Loom has not seen
yet is refused, and an email gets a link too, accepted by whoever opens it signed in.
Only an admin through a grant makes one: an admin whose role there is only a token's
claim is refused, as below. `grants.create` grants either as typed, for a subject the
token's minter names. The `gateway` identity provider does not mark such a server: a
password server with sign-up off infers it too, and there a grant by email would reach
nobody.

The server sends mail when `smtp_url`, `mail_from` and `public_base_url` are set, and
only to an address an account of the namespace's org signs in with, whatever its domain.
An invitation goes to a password account's address (its `contact_email`,
`namespaces.holds_login_email`); a person granted at once by a verified email is sent a
notice that links to the page that shows the namespace: the Library for a collection,
Repositories for a code namespace, the bug board for a tracker namespace, Memories for
any other. Any other address gets no email: Loom knows no one there, and the inviter
passes the link on.

A namespace's admins whose accounts have an email are told of a new `namespace.join`
request there, or a member's request for a higher role, with a link to the page that
shows the namespace. The email is sent once the grant's claim is released.
`namespaces.login_emails` finds the account an admin's grant names, by handle or by a
verified email, and each mailbox, as the limits below fold an address, gets one email.
The same request again, or one made with no token, tells no one. At most four mailboxes
are asked, the first in address order (one past its limit is not replaced by the next),
one per mail thread, so no send queues behind another of the request and one request
spends a bounded share of the org's hourly mail; any other admin sees the request in the
dashboard. A request that reads the mail limits answers once its emails are sent or past
`smtp_timeout_seconds`, held to a `mail` budget of 3,000 ms.

A namespace with no live admin grant (registered by a first write, which writes no grant,
or left by an erased account's revoked grants) has no admin to decide a request. Its
requests wait on the org's admins, the principals who can already adopt it
(`/v1/admin/namespace.adopt`). `grants.pending_for_me` reads them in the same statement as
the requests in the namespaces the caller administers, one pass over the org's grants that
counts each namespace's live admins, when the caller holds `org_admin` (a platform admin
too) on a token with no per-namespace roles. The statement leaves out the namespaces the
directory restricts, those whose directory row is inactive or missing and, for a claim
that names namespaces, those it does not name, except where a platform admin's own
authority reaches past the claim (a `write_namespaces` claim still holds it); the
handler then keeps a request only where the gate admits the caller at admin, the same
check `grants.approve` makes, once per namespace. So every row listed is one its reader
can decide, and these rows say `has_admin: false`. Rows the gate refuses are skipped by
reading further windows of at least 500 rows, at most four a poll; behind a longer run of
refused rows, older requests on namespaces with no admin are not listed until that run
shrinks, while one more read past the cap lists the older requests in the caller's own
namespaces. The gate keeps out another org's admins and every restricted namespace, which
no org authority reaches, so the list never names one to an org admin who may not know of
it. With no one able to decide it, `namespace.join` refuses a request on a restricted
namespace with no admin (409, `reason: "no_admin"`) instead of filing it. The caller
already knows the name there: they hold a grant or request on it, or it is a listed
repository, whose listing already says it has no maintainer. No one is emailed about a
request on a namespace with no admin: `org_admin` is a token role with no account behind
it, and a platform admin runs the deployment for every org.

A password account's address is whatever its sign-up typed, unchecked: where sign-up is
open, anyone can make an outside address count by signing up under it, and the limits
below, not membership, then bound the mail that address gets.

The server's mail is no relay for a namespace admin or a requester, whom any sign-up can
make: it sends at most 100 emails an hour per org, which more sign-ups do not multiply,
20 an hour per sender (the inviter, or the person behind a join request; a delegated
token counts as its creator) and 3 a day per mailbox (an address with its `+tag` and the
dots of its local part dropped and its domain in IDNA's ASCII form, since a provider may
ignore them; two people whose addresses differ only so share one limit), counted in
`loom.auth_attempts` across the deployment (`server.auth.attempts`). Past any limit the
invitation is still made, and its link is the inviter's to pass on; a grant is made
without its notice, and a join request waits in the dashboard untold.

`grants.accept_invite` gives the invitation's role to the signed-in caller, under the
handle they sign in with, stamped `granted_by` the invitation's maker. Only a person's
token accepts: a service account, a grant principal, a trusted caller acting for someone
(the person opens the link signed in themselves) or a token of another org is refused. A
namespace-scoped token (one with `ns_roles`) is answered 400 `IDENTITY_INCOMPLETE` at
the gate, as for every op that checks no namespace role there: the person accepts signed
in, or with a token that carries no namespace roles. Under a lease per invitation
(`grant_claims.invite_change`) it checks that the link is open, the namespace active and
the maker still an admin, and marks the invitation accepted. It answers the namespace's
kind, so the dashboard opens a collection, a repository or a tracker where a notice
links it. It grants after leaving the lease, so the grant's own claims, and an admin
grant's fan-out to a repository's branches, are never taken under it. One link never
admits two people: after a failed grant the link opens again only when no grant at or
above its role stands, so a failure after the grant row landed (a lost reply, a step
after the write) leaves it used. A higher role the caller holds already stands. Its
accepter opening the link again, as after a reply that was lost, is answered the role
they hold now and writes nothing, while that role is at least the invitation's, even
after an admin cancelled the used link. Once the namespace is deleted it is answered as
gone, as a first accept is. A lower role or none is answered as used: the grant failed
and the link could not be reopened, or it was lowered or revoked since. So is a retry
that lands while the first accept's grant is still being written, as the grant runs in
that request right after the spend: the server has no request deadline to tell a grant
still running from one that is gone. The dashboard sends one accept per link at a time,
so its own second press never lands there.

An invitation never outlasts its maker's admin. Its maker is the account the admin
rests on: the caller, or a delegated token's creator, whose live grant holds the token to
it. `grants.invite` and `grants.accept_invite` both read that account's grants as the gate
reads them (`authz.subject_grant_role`): on a collection its own, its groups' and
everyone's, there or on a collection above; elsewhere its grant, or an inheriting service
account's creator's. The maker's account must also be active and their subject not
revoked, as for a token they delegated (`delegation.creator_account_active`,
`revocation.is_revoked` at the time the link was made). Short of any of these, the link is
not made, or admits nobody; a failed read answers 503, so the dashboard keeps the link. An
admin whose token alone makes them one (a platform admin, an operator's token) holds no
grant that a later read could tell from a revoked one, so they cannot make a link: an
admin through a grant invites the person. The open invitations name each maker, and
`grants.list_invites` marks a link whose maker does not stand now `stopped`: it admits
nobody while they do not, and again if they come to stand again, as a delegated token
does; only a cutoff of the maker's tokens after the link was made ends it. It stays listed
until it is cancelled or expires.

Self sign-up makes accounts in `self_signup_org` only. On a password server, a link to a
namespace of another org is accepted by an account an operator made there.

A password account's email is never verified, which is why an email reaches one only
through an invitation: the link went to that address, and opening it proves the reader
got it. The whole link is a fragment, which a browser never sends to a server or puts in a
Referer. Namespaces in your org moves it out of the address into the tab's session
storage, where it waits until the person accepts it or closes the card, or the server
refuses it; where the browser refuses that storage, the page holds it until it reloads. It
is kept for one person and shown to no one else: the one signed in when the page took it
or, for a link taken while signed in to another org, the first account signed in to the
org it names (the page asks for that sign-in) that opens Namespaces in your org. A page
signed in to the keeper's org as anyone else drops it unread, so however the keeper left
the tab, the next account signed in there is never offered it, and a page in any third
org shows nothing.

## Consistency

Every change to a grant, a group or the tree writes a row to `loom.acl_versions` for its
org and kind (`grants`, `groups`, `collections`; `grant_cache.changed`) before it returns.
Each process polls the watermark every `LOOM_ACL_WATERMARK_POLL_SECONDS` (1 s), one
sequential statement for every change count (`sum(changes)` per org and kind; a sum only
grows, whatever merges or clocks do), and drops what that kind of change makes stale when
its count moves: the org's cached grant maps, its groups, or its tree. Grant churn in a
tenant therefore re-reads only grant maps, one statement per subject that asks, never the
tree or the group table. The poll reads at most three rows per org once merged: 3,000 rows
in 2 ms at 1,000 orgs and 30,000 rows in 10 ms at 10,000 orgs (p50 of 9), per process per
interval. So a revoke, a removed member, a move or a detach is enforced in every process,
on that server or another, within about one poll interval, and at once in the process that
made it.

A process whose last poll is older than `LOOM_ACL_WATERMARK_MAX_STALE_SECONDS` (10 s)
serves no cached grant and reads per request; a failed read then falls back only to an
entry read at the last watermark it saw. The 10 s grant-cache TTL stays as a backstop
for a watermark row that was never written, and for grant changes made by a build that
predates the table during a rolling upgrade.

Under the Postgres authority the counts are generations in `loom.cache_generations`, one row
per org and kind, which each web process hears on a session of its own instead of polling,
with the same stale bound ([storage layout](storage-layout.md#cache-generations)).

A collection's name, not a lookup, decides that it is one, so a namespace that already
used the `col-` prefix admits only a platform admin after the upgrade; the server logs the
active ones at boot.

## Read cost

`namespace` follows `org` in every knowledge sort key, so a search over the collections
a request may read is one statement per leg with `namespace IN {readable}`, pruned on the
primary key. Rows read are bounded by the readable rows plus one granule per readable
collection, whatever the tenant's size.

Measured on ClickHouse 26.9 with `loom.chunks`' own DDL (3,072-dimension vectors), 12
chunks per collection, the readable set scattered through the sort order (p50 of 5):

| Readable collections | Tenant of 12,000 collections: rows read | p50   | Tenant of 48,000 collections: rows read | p50    |
| -------------------- | --------------------------------------- | ----- | --------------------------------------- | ------ |
| 1                    | 3,352                                   | 11 ms | 3,352                                   | 11 ms  |
| 10                   | 16,948                                  | 20 ms | 16,948                                  | 20 ms  |
| 1,000                | 145,676 (all)                           | 38 ms | 442,877                                 | 54 ms  |
| 10,000               | 145,676 (all)                           | 78 ms | 577,676                                 | 110 ms |

`LOOM_KNOWLEDGE_SEARCH_MAX_NAMESPACES` (10,000) caps one search; the rest come back in
`namespaces_skipped`. Smaller granules read fewer rows for a handful of collections but
were 6–8 times slower at 1,000, so the default granule stays.

A lexical or hybrid search first reads the BM25 statistics (chunk count and mean length) of
the namespaces its process has not cached yet, in one statement; each process keeps them
for a few minutes. Cold, on a tenant of 10,000 collections and 320,000 chunks (p50 of 5):

| Readable collections | Rows read | Read    | Memory  | p50   |
| -------------------- | --------- | ------- | ------- | ----- |
| 1                    | 1,675     | 0.1 MB  | 5.8 MB  | 5 ms  |
| 10                   | 16,731    | 0.7 MB  | 5.6 MB  | 8 ms  |
| 1,000                | 319,866   | 19.1 MB | 26.8 MB | 12 ms |
| 10,000               | 320,000   | 19.1 MB | 41.9 MB | 35 ms |

A watermark move re-reads only what its kind made stale, in each process, once per value
and on its next use. On the 48,000-collection tenant (5,000 users, 200 groups of 25,
84,000 grant rows; p50 of 7):

| Change   | Re-read                                        | Rows read | p50   |
| -------- | ---------------------------------------------- | --------- | ----- |
| a grant  | one subject's grant map, per subject that asks | 84,000    | 12 ms |
| a group  | the org's groups                               | 200       | 2 ms  |
| the tree | the org's tree                                 | 48,000    | 8 ms  |

Under ClickHouse-only a grant map read scans the org's grants: `loom.namespace_grants` is
ordered by namespace, not by subject, and a skip index on the subject prunes nothing at
this granule size. Under the Postgres authority it reads the subject's rows alone, on the
head's `(lower(subject), org)` index. There a group change re-reads, per principal that
asks, the groups listing that principal, on the member rows' `(org, member)` index, in
place of the org's groups, and the tree comes from its head.

## Erasure

Every document and chunk carries who wrote it and what it is: the agent, the end user,
the session it was written in (a chat, an agent run), the token's principal and the
content's class. Access never reads them; a write declares the agent, the session and a
downgraded class (`derived`, `external`, `imported`), the end user comes from the token,
and `knowledge.search` returns all of them on each hit and filters on the session and the
class. A rewrite of the same text keeps them; new text, or a new original, takes the
writer's.

A user erasure (`scope_type = user_id`) deletes every version of the documents and chunks
that user wrote in any namespace of the org (an end-user token, or a token minted with
`--read-user-id`, stamps its `user_id`), after superseding another writer's versions that
one of theirs replaced, so none reads as live again. It deletes their uploaded originals
that no other writer's live document shares (each upload by an end user is recorded in
`loom.blob_uploads`, because the document version that named it may have been replaced and
merged away since), revokes and then deletes every grant naming `user:<id>`, blanks their
id as the issuer of the grants they gave others (those grants stay) and as the maker of
their invitations, closing the open ones, removes them from every group, blanks their id
as the creator of the collections they made (the collections stay), and retires their
personal collection's directory row (`namespace.delete` and `collection.delete` refuse a
personal collection: it goes only with its user's erasure). An accept or an invitation
already past its maker check as that step runs can still write their id, as a grant's
issuer or an invitation's maker, as a `grants.create` in flight can; such a link admits
nobody, since the step revokes the user's grants first. The request ledger keeps the
user's calls for cost with their `user:<id>` subject scrubbed, and the user's newest-call
row is deleted. Deleting a SCIM group revokes the grants that named it, so a group made
later under the same id starts with none. Collections that hold other writers' documents
stay: Loom deletes only what its writer asked to delete. `collection.delete` purges what
its collection held (a namespace erasure that takes the rows off disk) before the
collection leaves the tree. A user-scope `erasure.export` returns the chunks and the
conversation rows (transcript turns, saved messages and threads) that user owns in the
collections its caller may read, and in the user's own personal collection. An org admin
may erase a collection's rows without reading them; a platform admin sees every
collection. Each section's read leaves out what the caller may not see before its limit,
so a hidden row never takes a visible row's place on the page.

## Namespace guides

A shared namespace is usable only when a newcomer knows its conventions: which key
prefixes mean what, what a tag marks, which rows to ignore. The rows do not say. Each
namespace therefore has a guide (`namespace.guide_*`, [namespaces and
sharing](../features/namespaces-and-sharing.md#a-namespaces-guide)): Markdown text and a
one-line summary that its writers keep current and every reader is shown.

`loom.namespace_guides` holds one row per revision, ordered by `(org, namespace,
revision)`; the highest revision is the guide, and the older ones are its history. A
save is optimistic: it names the revision it was read at, and under a deployment-wide
lease on the namespace's guide (`server.core.leases.holding`) the server compares that
with the current revision and inserts the next one only on a match. Without the lease,
two replicas inside ClickHouse's visibility lag could both find revision N current and
both write N+1. A mismatch writes nothing and returns the current guide: the agent that
lost merges its edit into that text, which it does better than a text merge on the
server would.

A save's audit row records the revision it was made from and the text's length and
SHA-256, never the text, summary or note (`Operation.audit_subject`): `loom.audit_log`
outlives an erasure. The directory's search matches a guide's summary, the one part the
org sees; matching the text would let someone who may not read the guide rebuild it a
character at a time. An end user's personal collection (`col-me-…`) takes no guide,
since only their erasure removes it and that scope does not reach the table.

A guide is the namespace's, not its writer's: it describes how the namespace's data is
laid out, as a category description or a profile schema does, and carries no `user_id`.
So a namespace erasure deletes it, and a user erasure, which follows the `user_id` of
memory rows, leaves it, with the writer's actor on the revisions they wrote. The guide
is not a place for facts about anyone: the docs and the skill send those to memory,
where the user's erasure reaches them.

The guide is shown where an agent already looks: the session-start pack, the
`namespace.browse` directory (a public row's guide summary to everyone, a private code
row's, which is listed to people who may not read it, to its members only, and a
restricted row's to no one) and `namespace.get`.
One text serves agents and people, so there is no second copy to drift.

### Alternatives not taken for guides

- **A memory row at a reserved key.** The conflict resolver, extraction, dedup and
  search would all treat a README as a fact, and a memory write has no compare-and-set.
- **Separate guides for agents and people.** Both need the same facts, and two texts
  drift apart.
- **Sections with a revision each.** Two agents editing different sections at once
  would both land, at the cost of a section API; a whole-text revision keeps the API to
  one text, and a conflict costs one merge and one retry.
- **Merging concurrent edits on the server.** A three-way merge of prose either
  conflicts on most real edits or silently produces text neither writer wrote.

## Alternatives not taken

- **An owner column on documents.** Every read path would add a row predicate, one miss
  would leak, and the column would not prune (it is not in the sort key), so a user's
  search would still read the whole tenant.
- **A personal-documents table with `user_id` in the sort key.** It fixes the cost of
  a user's own documents by building a second document store: chunking, lexical
  statistics, embedding retries and erasure twice, and documents that can never join a
  collection.
- **Saved messages as documents in the personal collection**
  (`chat/<conversation>/<message>` through `knowledge.upsert`). It needs no op of its
  own, but it serves only a chat that signs end-user tokens, so a chat that records its
  conversations would need the conversation ops anyway: two ways to save one message. A
  document gets no role or sensitivity check, and a client finds a conversation's saved
  state by listing a URI prefix. A saved message is a conversation row in both setups.
- **One namespace per tenant with row-level ACLs.** Every read filters rows one by one and
  prunes nothing, and a move or a revoke rewrites every affected chunk row.
- **An ACL key in the sort order.** A request's readable set is a union over its
  principals and differs per user; no one sort order clusters every user's union.
- **Group membership in a token claim.** A claim is fixed until the token expires, so a
  removed member keeps access for the token's life.
- **A confirmation email for every password account.** Verified emails would let a grant
  by email bind at sign-in, but every server would need mail to sign anyone up; an
  invitation works with or without mail.
- **A pending grant by email, bound at the first sign-in under that email.** A password
  sign-up names any email it likes, so whoever registered the address first would take
  the grant.
- **The invitation's secret in the query string.** It would reach access logs and Referer
  headers.
- **A list of email domains the server may mail.** It fits a company with one domain, not
  an org whose members sign in under several; the org's accounts already say who is in it.
- **Binding acceptance to the invited address.** A password account has no verified email
  to compare, so only the link can prove the address was reached.
- **Cancelling a maker's invitations when their grant is revoked.** A best-effort cascade
  would leave a link open when it fails; reading the grant at acceptance fails closed.
- **Inheritance resolved at write time.** Moving a collection would rewrite the grants of
  every descendant; resolving at check time from a cached tree costs a walk of at most
  eight parents.
- **Letting the directory row's owner decide a request on a namespace with no admin.** The
  owner of a row registered by a first write is whoever wrote first, often a harness or a
  bot, and holds no admin grant, so it could not approve the request it was shown.
- **Platform admins alone deciding it.** An org run by `org_admin` tokens would have
  nobody, and the deployment's operators would become the inbox of every org's requests.
- **Filing a request on a restricted namespace with no admin.** Nobody could see or decide
  it while the namespace has no admin, and the requester would read it as waiting; the
  refusal says so at once, and they ask again once it has one.

## Related

- [Security](security.md): tokens, the gate, restricted namespaces.
- [Identities and namespaces](../concepts/identities-and-namespaces.md).
- [Tokens and grants](../guides/tokens-and-grants.md).
- [Choose retrieval scope from the audience](../guides/audience-scoped-retrieval.md):
  what a host adds when a reply has more readers than the person who asked.
