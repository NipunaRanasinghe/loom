"""Canonical repository remotes for self-service code indexes."""

from __future__ import annotations

import hashlib
import posixpath
import re
from dataclasses import dataclass
from typing import Annotated
from urllib.parse import unquote, urlsplit, urlunsplit

from pydantic import AfterValidator

from server.core.invisible_chars import strip_invisible

_REPO_ID = re.compile(r"[0-9a-f]{10}")
_SLUG_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
_SCP_RE = re.compile(r"^(?P<user>[A-Za-z0-9_.-]+)@(?P<host>[A-Za-z0-9.-]+):(?P<path>[^\s]+)$")
# The remote-helper prefixes (`<helper>::`) a value starts with: any number, none too.
_HELPER_PREFIX = r"(?:[a-z0-9+.-]+::)*"
# A URL's scheme, after any remote-helper prefixes. `user@host:path` has no scheme and
# holds an SSH login name alone.
_SCHEME = re.compile(_HELPER_PREFIX + r"[a-z][a-z0-9+.-]*://", re.IGNORECASE)
# The user info of the authority that follows: all of it up to its last `@`.
_USER = re.compile(r"[^/?#]*@")
# A host and a `:` followed by anything but a port (a run of digits, an empty one too,
# that ends the authority): the `:` stands inside a user info that holds a raw `/`, `?`
# or `#`, which ends at the next `@`. A `[` that opens the authority starts a host in
# brackets, read whole with the `:` it holds; anywhere else it is a character of the run.
_NO_PORT = re.compile(r"(?:\[[^\]/?#@]*\]|(?!\[)[^/?#@:]*):(?![0-9]*(?:[/?#]|$))[^@]*@")
# Above every field's own bound (the largest is 512), which is checked first; only a
# field that declares no bound meets this one. The rule never reads megabytes.
# not a setting: the wire bound of a repository reference
REFERENCE_CHARS_MAX = 1024
# The one host a fork lookup asks (`code.repos`), as `repo_key` spells it.
PUBLIC_HOST = "github.com"
_KNOWN_HOSTS = {
    PUBLIC_HOST: "github",
    "gitlab.com": "gitlab",
    "bitbucket.org": "bitbucket",
}


@dataclass(frozen=True, slots=True)
class RemoteSpec:
    repo: str
    url: str
    provider: str
    host: str


def _clean_path(path: str) -> str:
    clean = path.strip("/")
    if clean.lower().endswith(".git"):
        clean = clean[:-4]
    parts = clean.split("/")
    # A dot segment, spelled out or percent-encoded, names the same repository as the
    # path without it: refused, so one repository has one spelling here.
    if not clean or any(not part or unquote(part) in {".", ".."} for part in parts):
        raise ValueError("repository URL must name a repository path")
    return clean


def parse_remote(value: str) -> RemoteSpec:
    """Return a credential-free canonical identity and clone URL.

    A bare ``owner/name`` is a GitHub repository. HTTPS and
    SSH remotes may point at any host; local paths and URLs containing credentials
    are refused because the registry is shared server state.
    """
    raw = (value or "").strip().rstrip("/")
    if not raw or any(c in raw for c in ("\n", "\r", "\0")):
        raise ValueError("repository must be owner/name or an HTTPS/SSH Git URL")
    if (
        _SLUG_RE.fullmatch(raw)
        and ".." not in raw
        and all(part.lower() not in {".", "..", ".git"} for part in raw.split("/"))
    ):
        return RemoteSpec(raw, f"https://github.com/{raw}.git", "github", "github.com")

    scp = _SCP_RE.fullmatch(raw)
    if scp:
        host = scp.group("host").lower()
        path = _clean_path(scp.group("path"))
        provider = _KNOWN_HOSTS.get(host, "git")
        repo = path if provider == "github" else f"{host}/{path}"
        return RemoteSpec(repo, raw if raw.endswith(".git") else f"{raw}.git", provider, host)

    parsed = urlsplit(raw)
    if parsed.scheme not in {"https", "ssh"} or not parsed.hostname:
        raise ValueError("repository must use HTTPS or SSH; local and file remotes are not allowed")
    if parsed.username and parsed.scheme == "https":
        raise ValueError(
            "repository URLs must not contain credentials; pass the access token separately"
        )
    if parsed.password or parsed.query or parsed.fragment:
        raise ValueError("repository URL must not contain credentials, a query, or a fragment")
    host = parsed.hostname.lower()
    if not host.isascii() or "%" in host:
        raise ValueError("repository host must be an ASCII name (punycode for any other)")
    path = _clean_path(parsed.path)
    provider = _KNOWN_HOSTS.get(host, "git")
    repo = path if provider == "github" else f"{host}/{path}"
    netloc = host
    if parsed.port:
        netloc = f"{host}:{parsed.port}"
    if parsed.scheme == "ssh" and parsed.username:
        netloc = f"{parsed.username}@{netloc}"
    url = urlunsplit((parsed.scheme, netloc, f"/{path}.git", "", ""))
    return RemoteSpec(repo, url, provider, host)


# Hosts that serve one host's repositories under another name, and the hosts that take
# any port for their own. Used by `repo_key` and `public_provider`.
_HOST_ALIASES = {
    "www.github.com": "github.com",
    "www.gitlab.com": "gitlab.com",
    "www.bitbucket.org": "bitbucket.org",
    "ssh.github.com": "github.com",
    "altssh.gitlab.com": "gitlab.com",
    "altssh.bitbucket.org": "bitbucket.org",
}
_ANY_PORT_HOSTS = {"github.com", "gitlab.com", "bitbucket.org"}
_DEFAULT_PORTS = {None, 22, 80, 443}


def _remote_parts(value: str) -> tuple[str, int | None, str] | None:
    """(host, port, path) of a URL or `user@host:path` remote, None for anything else."""
    scp = _SCP_RE.fullmatch(value)
    if scp:
        return scp.group("host"), None, scp.group("path")
    if "://" not in value:
        return None
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError:
        return None
    if parsed.scheme == "file" or not parsed.hostname:
        return None  # a local mirror: the entry's name says which repository it is
    return parsed.hostname, port, parsed.path


def _host_key(host: str) -> str:
    host = host.lower()
    try:
        host = host.encode("idna").decode("ascii")  # NFKC-maps a fullwidth letter
    except UnicodeError:
        pass
    host = host.rstrip(".")
    return _HOST_ALIASES.get(host, host)


def repo_key(repo: str, git_remote: str) -> str:
    """One key per repository, for telling whether two entries index the same one, and
    for nothing else: clones, mirrors and provider calls use `parse_remote`. The remote
    decides when it is a URL or `user@host:path` with a host; a local path or `file://`
    mirror leaves the entry's `repo` to decide (a bare `owner/name` is GitHub unless its
    first segment holds a dot, which makes it the host).
    The host is lower-cased and IDNA-folded, its trailing dot, default port (any port on
    github.com, gitlab.com and bitbucket.org) and aliases dropped; the path is
    percent-decoded, its dot segments and empty parts folded, its leading and trailing
    `/` and `.git` dropped, and lower-cased."""
    raw = (repo or "").strip()
    parts = _remote_parts((git_remote or "").strip()) or _remote_parts(raw)
    if parts is None:
        # A GitHub login holds no dot, so a dotted first segment is the host.
        first, _, rest = raw.partition("/")
        if "." in first and rest:
            name, _, digits = first.partition(":")
            parts = (name, int(digits) if digits.isdigit() else None, rest)
        else:
            parts = ("github.com" if _SLUG_RE.fullmatch(raw) else "", None, raw)
    host, port, path = parts
    host = _host_key(host)
    if port not in _DEFAULT_PORTS and host not in _ANY_PORT_HOSTS:
        host = f"{host}:{port}"
    path = posixpath.normpath("/" + unquote(path)).strip("/").lower()
    while path.endswith(".git"):
        path = path[:-4].rstrip("/")
    return f"{host}/{path}" if host else path


def stated_repo_key(value: str) -> str:
    """`repo_key` of a value that names its host: a URL, a `user@host:path` remote or
    `host/owner/name` (a dotted first segment). '' for a bare `owner/name`: `repo_key`
    reads that as GitHub's, which the caller did not say."""
    raw = (value or "").strip()
    if _remote_parts(raw) is None:
        first, _, rest = raw.partition("/")
        if "." not in first or not rest:
            return ""
    return repo_key(raw, "")


def provider_for(remote: str) -> str:
    try:
        return parse_remote(remote).provider
    except ValueError:
        return "git"


def _forgejo_repo_url(remote: str) -> tuple[str, str, str]:
    """(`https://<host>[:port]`, owner, name) of a Forgejo remote, HTTPS or SSH: the
    host serves its API and web pages over HTTPS, on the port of an HTTPS remote.
    ValueError for a remote that names no `<owner>/<name>`."""
    spec = parse_remote(remote)
    owner, _, name = spec.repo.removeprefix(f"{spec.host}/").partition("/")
    if not owner or not name or "/" in name:
        raise ValueError("a Forgejo remote names <owner>/<repository>")
    port = urlsplit(spec.url).port if spec.url.startswith("https:") else None
    return f"https://{spec.host}{f':{port}' if port else ''}", owner, name


def forgejo_api_repo(remote: str) -> str:
    """`https://<host>[:port]/api/v1/repos/<owner>/<name>` for a Forgejo remote, HTTPS or
    SSH: the API is served over HTTPS on the remote's host. ValueError for a remote that
    names no `<owner>/<name>`."""
    origin, owner, name = _forgejo_repo_url(remote)
    return f"{origin}/api/v1/repos/{owner}/{name}"


def public_provider(remote: str) -> str:
    """`github`, `gitlab` or `bitbucket` for a remote on one of their hosts, under any of
    its aliases (`altssh.gitlab.com`); '' for any other host and for no URL."""
    parts = _remote_parts((remote or "").strip())
    return _KNOWN_HOSTS.get(_host_key(parts[0]), "") if parts else ""


def pr_web_url(repo: str, number: int, *, git_remote: str, pr_source: str) -> str:
    """The web page of pull request `number`, by where the entry's PR history is read
    (`RepoConfig.pr_source`): Forgejo's `/pulls/N` on the host and port of its
    `git_remote`, the API's own; GitHub's `/pull/N` for an `owner/name` GitHub entry.
    '' for any other source, whose server's link form is not known, and without a
    repository or number."""
    if not number:
        return ""
    if pr_source == "forgejo" and git_remote:
        try:
            origin, owner, name = _forgejo_repo_url(git_remote)
        except ValueError:
            return ""
        return f"{origin}/{owner}/{name}/pulls/{number}"
    if pr_source != "github" or not repo or "." in repo.split("/", 1)[0]:
        return ""
    return f"https://github.com/{repo}/pull/{number}"


def without_user_info(remote: str) -> str:
    """A repository reference (a checkout's git remote, or the value an op or a command
    takes) as Loom reads it: every character that renders as nothing removed wherever it
    stands, the white space around the value stripped, then the user info of a URL with
    a scheme, which can be a credential, cut after any remote-helper prefixes. The cut
    takes the authority up to its last `@`; when the authority that remains holds no `@`
    and a `:` followed by anything but a port, it takes the text through the next `@`
    (a user info that holds a raw `/`, `?` or `#`); and it repeats until nothing more is
    cut. Such a user info is kept where it reads as a host and a path: with no `:`
    before the `/`, `?` or `#`, with digits alone or nothing between the `:` and it, or
    opening with a `[` that does not close right before the `:`. A value is read as a
    URL only when it starts with its scheme (after any remote-helper prefix); any other
    text, a `user:password@host/owner/name` without a scheme included, is kept as
    written. Nothing else of the value changes: the scheme as typed, a host in brackets,
    a port, an `@` after the authority, the login of `user@host:path`, an id, a name and
    a local path are read as given. The value is read in one pass. The Python SDK
    (`without_user_info` in loom/_checkout.py) and the coding-agent plugins
    (`withoutUserInfo` in lib/code-shunt.mjs) hold the same rule."""
    value = strip_invisible(remote).strip()
    scheme = _SCHEME.match(value)
    if scheme is None:
        return value
    at = scheme.end()
    # Each cut starts where the last one ended: the value is never rebuilt.
    while cut := _USER.match(value, at) or _NO_PORT.match(value, at):
        at = cut.end()
    return value[: scheme.end()] + value[at:]


# The prefixes `_SCHEME` skips, alone: the pattern matches at the start of every value,
# the empty text where the value starts with none.
_HELPERS = re.compile(_HELPER_PREFIX, re.IGNORECASE)
# A `:` and an `@` after it with no `/`, `\` or `:` between them: `user:password@`.
# `login@host:path` has its `:` after its `@`. The `:` in the class ends a search at the
# next `:`, so the value is searched in one pass.
_PASSWORD = re.compile(r":[^/\\@:]*@")
# It names the form the type always takes: a `login@host:path` whose path starts with a
# part that holds an `@` is refused.
_NOT_A_URL = (
    "a repository reference that may hold user info is written as a URL that starts with its "
    "scheme, such as ssh://login@host/path"
)


def _may_hold_user_info(read: str) -> bool:
    """Whether a value `without_user_info` read may still hold user info: it is not
    read as a URL (no scheme at its start, after any remote-helper prefix), it holds an
    `@`, and after the prefix it holds `://`, or a `:` followed by an `@` with no `/`,
    `\\` or `:` between them. The rule knows where a user info ends only in a URL that
    starts with its scheme, so it cannot cut one out of such a value."""
    if "@" not in read or _SCHEME.match(read):
        return False
    prefix = _HELPERS.match(read)
    assert prefix is not None  # the pattern matches the empty text
    rest = read[prefix.end() :]
    return "://" in rest or _PASSWORD.search(rest) is not None


def reference_or_refusal(value: str) -> tuple[str, str]:
    """(`value` as `without_user_info` reads it, '') for a reference an op takes, or
    ('', why it is refused) with a text that holds none of it: one over
    REFERENCE_CHARS_MAX characters, unread, and one that is not read as a URL and may
    hold user info (`_may_hold_user_info`). The value is read once."""
    if len(value) > REFERENCE_CHARS_MAX:
        return "", f"a repository reference is at most {REFERENCE_CHARS_MAX} characters"
    read = without_user_info(value)
    if _may_hold_user_info(read):
        return "", _NOT_A_URL
    return read, ""


def stored_reference(value: str) -> str:
    """A stored reference as it is answered or carried into a new row: read as an op
    reads one, and '' for a value the wire type refuses, which a row can hold but no
    answer shows."""
    return reference_or_refusal(value)[0]


def _read_reference(value: str | None) -> str | None:
    """A reference an op takes, read by `without_user_info`; None stays None. One that
    `reference_or_refusal` refuses is refused with its text, which holds none of it."""
    if value is None:
        return None
    read, refused = reference_or_refusal(value)
    if refused:
        raise ValueError(refused)
    return read


# An op field that takes a repository reference is declared with one of these, so what
# the op stores, matches, answers and quotes is the value `without_user_info` reads
# (tests/unit/test_repo_reference_fields.py walks every op's input for it). The type
# refuses a value that is not read as a URL and may hold user info. The bound a
# field declares is checked first, on the value as sent: `RepoReference` for
# `repo: str = Field(...)`, `OptionalRepoReference` for `repo: str | None = Field(...)`,
# and a list item that declares a bound states it before the validator:
# `list[Annotated[str, Field(min_length=1, max_length=N), READ_REFERENCE]]`.
READ_REFERENCE = AfterValidator(_read_reference)
RepoReference = Annotated[str, READ_REFERENCE]
OptionalRepoReference = Annotated[str | None, READ_REFERENCE]


def remote_parts(remote: str) -> list[str]:
    """The path parts of a remote or a `host/owner/name` reference as `without_user_info`
    reads it, lower-cased, with the scheme, the login of `user@host:path`, the port and
    `.git` dropped."""
    u = re.sub(r"^[a-z+]+://", "", without_user_info(remote or ""), flags=re.I)
    u = re.sub(r"^[^@/]+@", "", u)
    u = re.sub(r":(\d+)?/", "/", u, count=1).replace(":", "/", 1)
    u = re.sub(r"\.git$", "", u.rstrip("/"), flags=re.I).rstrip("/").lower()
    return [p for p in u.split("/") if p]


def host_owner_name(remote: str) -> str:
    """`host/owner/name` of a remote (`remote_parts`), as the Python SDK's
    `canonical_remote` gives it; '' when it has no owner/name."""
    parts = remote_parts(remote)
    return "/".join(parts[:3]) if len(parts) >= 3 else ""


def repo_tag(remote: str) -> str:
    """The `repo:<id>` tag the coding plugins stamp on session memories for this remote:
    10 hex of sha256 over its `host/owner/name`. '' when the remote has no owner/name."""
    path = host_owner_name(remote)
    return "repo:" + hashlib.sha256(path.encode()).hexdigest()[:10] if path else ""


def written_ref(ref: str) -> str:
    """A repository reference as it may be shown back: stripped, and a git remote, or
    any reference with an `@`, reduced as `without_user_info` reads it to
    `host/owner/name` or to as much of it as it names, so no scheme, user info, port or
    `.git` is kept."""
    ref = ref.strip()
    if "://" not in ref and "@" not in ref:
        return ref
    return "/".join(remote_parts(ref)[:3])


def repo_id_of(ref: str) -> str:
    """The 10-hex id a repository reference names without the registry: `repo:<id>`,
    `<id>`, a git remote URL or `host/owner/name` (`repo_tag`); '' for anything else."""
    bare = ref.strip().removeprefix("repo:")
    return bare if _REPO_ID.fullmatch(bare) else repo_tag(ref).removeprefix("repo:")
