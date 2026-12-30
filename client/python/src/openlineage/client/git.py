# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import configparser
import logging
import os
import re
from pathlib import Path

log = logging.getLogger(__name__)


def _find_git_dir(cwd: str | None = None) -> Path | None:
    """Walk up from *cwd* (or CWD) to find the ``.git`` directory.

    Handles linked worktrees: when ``git worktree add`` creates a secondary
    worktree, ``.git`` is a *file* containing a ``gitdir:`` pointer to the
    real git directory.  This function follows that pointer transparently.

    Returns the resolved ``.git`` directory path, or ``None`` if no git
    repository is found before reaching the filesystem root.
    """
    return _git_dir_from_root(_find_git_root(cwd))


def _find_git_root(cwd: str | None = None) -> Path | None:
    """Walk upward to find the folder containing the checkout's .git entry."""
    start = Path(cwd).resolve() if cwd is not None else Path.cwd()
    for directory in [start, *start.parents]:
        git_path = directory / ".git"
        if git_path.is_dir() or git_path.is_file():
            return directory
    return None


def _git_dir_from_root(root: Path | None) -> Path | None:
    """Locate Git metadata in a known checkout, following worktree pointers."""
    if root is None:
        return None
    git_path = root / ".git"
    if git_path.is_dir():
        return git_path
    if git_path.is_file():
        content = git_path.read_text().strip()
        if content.startswith("gitdir: "):
            raw = Path(content.removeprefix("gitdir: "))
            return (git_path.parent / raw).resolve() if not raw.is_absolute() else raw
    return None


def get_git_project_path(project_dir: str, root: Path) -> str:
    """Return the project folder relative to the already located checkout."""
    project = Path(project_dir).resolve(strict=True)
    relative = project.relative_to(root).as_posix()
    return "" if relative == "." else relative


def _common_git_dir(git_dir: Path) -> Path:
    """Locate shared configuration and refs, keeping HEAD in the worktree directory."""
    commondir = git_dir / "commondir"
    if commondir.is_file():
        return (git_dir / commondir.read_text().strip()).resolve()
    return git_dir


def _read_head_content(git_dir: Path) -> str | None:
    """Return the raw content of HEAD, or ``None`` if HEAD does not exist."""
    head_file = git_dir / "HEAD"
    return head_file.read_text().strip() if head_file.exists() else None


def _read_head_sha(git_dir: Path) -> str | None:
    """Resolve HEAD to its commit SHA, following symbolic refs."""
    content = _read_head_content(git_dir)
    if content is None:
        return None
    if content.startswith("ref: "):
        return _resolve_ref(git_dir, content.removeprefix("ref: "))
    return content  # detached HEAD — already a SHA


def _resolve_ref(git_dir: Path, ref: str) -> str | None:
    """Resolve a ref name (e.g. ``refs/heads/main``) to a SHA.

    Checks loose ref files first, then falls back to ``packed-refs``.
    """
    git_dir = _common_git_dir(git_dir)
    loose = git_dir / ref
    if loose.exists():
        return loose.read_text().strip()
    packed = git_dir / "packed-refs"
    if packed.exists():
        for line in packed.read_text().splitlines():
            if line.startswith("#") or line.startswith("^"):
                continue
            sha, _, ref_name = line.partition(" ")
            if ref_name == ref:
                return sha
    return None


def _find_tag_in_packed_refs(git_dir: Path, head_sha: str) -> str | None:
    """Scan ``packed-refs`` for a tag pointing at *head_sha*.

    Handles both lightweight tags (SHA matches directly) and annotated tags
    (tag-object SHA followed by a ``^<commit-sha>`` dereference line).
    """
    packed = _common_git_dir(git_dir) / "packed-refs"
    if not packed.exists():
        return None
    prev_tag_name: str | None = None
    for line in packed.read_text().splitlines():
        if line.startswith("#"):
            continue
        if line.startswith("^"):
            # Dereference: previous entry was an annotated tag object
            if prev_tag_name and line[1:] == head_sha:
                return prev_tag_name
            prev_tag_name = None
            continue
        sha, _, ref_name = line.partition(" ")
        if ref_name.startswith("refs/tags/"):
            tag_name = ref_name.removeprefix("refs/tags/")
            if sha == head_sha:  # lightweight tag
                return tag_name
            prev_tag_name = tag_name  # might be annotated — wait for ^ line
        else:
            prev_tag_name = None
    return None


_SCHEME_CHARS = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+._-")


def _scan_scheme(url: str, pos: int) -> int:
    """End index of the scheme/helper-name token starting at ``pos``."""
    while pos < len(url) and url[pos] in _SCHEME_CHARS:
        pos += 1
    return pos


def _is_port(text: str) -> bool:
    """Port shape only (no int conversion): empty, or digits with an
    optional leading ``+`` (git/OpenSSH accept ``+22``)."""
    if text.startswith("+"):
        text = text[1:]
        return bool(text) and text.isascii() and text.isdigit()
    return text == "" or (text.isascii() and text.isdigit())


def strip_url_credentials(url: str) -> str:
    """Remove credentials embedded in a repo URL.

    CI clones often embed a token in the ``origin`` URL
    (``https://x-access-token:<token>@github.com/org/repo.git``). The
    sourceCodeLocation facet only needs the repo identity, so userinfo is
    dropped for every scheme except ssh (a token may be the username
    itself); for ssh (``ssh://git@host/repo.git``) the username is part
    of the repo identity and only a password is removed. Remote-helper
    prefixes (``https::https://...``) are unwrapped so the underlying
    transport decides, and query/fragment parts are dropped since they
    can carry a token and are not part of the repo identity; ``file://``
    URLs keep theirs, as a local path may legitimately contain them.
    Scp-like URLs (``git@github.com:org/repo.git``) and helper commands
    (``ext::ssh -i key git@host``) are returned unchanged. Host, port
    and path are preserved exactly.

    The parse is a single linear scan with an explicit grammar (scheme
    token, authority, port shape); malformed authorities whose password
    contains a delimiter are recovered structurally, never by regex.
    """
    # URL parsers ignore tab/CR/LF anywhere in the URL, so remove them
    # before looking for the authority.
    url = url.strip().translate({ord(c): None for c in "\t\r\n"})
    # Remote-helper syntax is "<helper>::<address>". Unwrap prefixes by
    # offset (no copying, no depth cap) while the address itself starts
    # as a URL or another helper; a command such as
    # "ext::ssh -i /keys/https://team/key git@host" merely contains
    # "://" and is left unchanged.
    pos = 0
    while True:
        name_end = _scan_scheme(url, pos)
        if name_end == pos or url[name_end : name_end + 2] != "::":
            break
        addr = name_end + 2
        addr_end = _scan_scheme(url, addr)
        if not (
            url.startswith(("//", "://"), addr)
            or (addr_end > addr and url[addr_end : addr_end + 3] == "://")
            or (addr_end > addr and url[addr_end : addr_end + 2] == "::")
        ):
            return url
        pos = addr
    prefixes, url = url[:pos], url[pos:]
    # "://" is a scheme separator only after a scheme token (or empty,
    # keeping the current "://host" -> "//host" behaviour); otherwise
    # this is scp-like or a local path, returned unchanged even if the
    # path contains "://".
    sep = url.find("://")
    if sep == 0 or (sep > 0 and _scan_scheme(url, 0) == sep):
        scheme, rest = url[:sep], url[sep + 3 :]
    elif url.startswith("//"):
        scheme, rest = "", url[2:]
    else:
        return prefixes + url
    if scheme.lower() != "file":
        # curl skips extra slashes after the scheme, so
        # "https:///user:secret@host/repo" still has userinfo in the
        # authority. file:///path is a real empty-authority form.
        rest = rest.lstrip("/")

    def split_authority(text: str) -> tuple[str, str]:
        end = len(text)
        for delimiter in "/?#":
            index = text.find(delimiter)
            if index != -1:
                end = min(end, index)
        return text[:end], text[end:]

    netloc, suffix = split_authority(rest)
    # A password containing "/", "?" or "#" ends the authority early and
    # pushes the "@" into the suffix ("https://user:pa/ss@host/repo").
    # Recover only when the authority cannot be host:port (the part
    # after the first ":" is not a port shape) and the suffix "@" comes
    # before any whitespace or second "?" / "#", so an "@" in an
    # ordinary path, query or fragment is not mistaken for userinfo.
    # Invalid authorities resolve toward stripping, not preserving.
    # Recovery iterates by offset (a password may contain several
    # delimiter/@ layers); each layer consumes input through an "@",
    # so the scan stays linear.
    if scheme.lower() != "file":
        base = 0
        recovered_user = None
        # Cache each delimiter's next index; re-finding from base on
        # every layer rescans the tail when a delimiter is absent.
        next_delimiter = {delimiter: rest.find(delimiter) for delimiter in "/?#"}
        while True:
            end = len(rest)
            for delimiter, index in next_delimiter.items():
                if index != -1 and index < base:
                    index = next_delimiter[delimiter] = rest.find(delimiter, base)
                if index != -1:
                    end = min(end, index)
            netloc = rest[base:end]
            bracketed_host = netloc.startswith("[") and ":" in netloc[1 : netloc.find("]") + 1]
            if "@" in netloc or bracketed_host:
                break
            user, colon, port = netloc.partition(":")
            if not colon or any(c.isspace() for c in netloc) or _is_port(port):
                break
            if not user and ":" in port:
                # Colon-heavy / unbracketed-IPv6 shape, not empty-user
                # userinfo (":pa/...@host" has no second colon).
                break
            at = rest.find("@", end)
            if at <= end:
                break
            segment = rest[end + 1 : at]
            if any(c.isspace() for c in rest[end:at]):
                break
            if "?" in segment or "#" in segment:
                # A "?" / "#" inside the password also blocks recovery
                # unless a path follows the "@" ("...pa/ss?word@host/repo"
                # is userinfo; ".../repo?email=a@b.example" is not).
                slash = rest.find("/", at + 1)
                if (
                    slash == -1
                    or rest.find("?", at + 1, slash) != -1
                    or rest.find("#", at + 1, slash) != -1
                    or any(c.isspace() for c in rest[at + 1 : slash])
                ):
                    break
            if recovered_user is None:
                recovered_user = user
            base = at + 1
        if base:
            parts = scheme.lower().split("+")
            keep_user = "ssh" in parts and not {"http", "https", "ftp", "ftps"} & set(parts)
            prefix = f"{recovered_user}@" if keep_user and recovered_user else ""
            rest = prefix + rest[base:]
            netloc, suffix = split_authority(rest)
    # Query and fragment are not part of the repo identity and can
    # carry a token; file:// URLs keep theirs.
    if scheme.lower() != "file":
        suffix = suffix.split("?", 1)[0].split("#", 1)[0]
    if "@" in netloc:
        userinfo, _, host = netloc.rpartition("@")
        # "git+ssh" style schemes count as their parts; only a pure ssh
        # transport keeps the username.
        parts = scheme.lower().split("+")
        if "ssh" in parts and not {"http", "https", "ftp", "ftps"} & set(parts):
            username = userinfo.partition(":")[0]
            netloc = f"{username}@{host}" if username else host
        else:
            netloc = host
    return prefixes + (f"{scheme}://{netloc}{suffix}" if scheme else f"//{netloc}{suffix}")


def get_git_repo_url(repo_url: str | None = None, git_dir: Path | None = None) -> str | None:
    """Return a repo URL suitable for SourceCodeLocationJobFacet.

    If *repo_url* is given it is used directly; otherwise the ``origin``
    remote URL is read from ``.git/config`` via :mod:`configparser`.
    Pass *git_dir* to skip the ``.git`` directory search.
    Embedded credentials are stripped either way (see
    :func:`strip_url_credentials`). Returns ``None`` if no URL can be
    determined.
    """
    if repo_url:
        return strip_url_credentials(repo_url)
    if git_dir is None:
        git_dir = _find_git_dir()
    if git_dir is None:
        return None
    config_file = _common_git_dir(git_dir) / "config"
    if not config_file.exists():
        return None
    # RawConfigParser disables %-interpolation so URLs like
    # https://host/repo%2Fname.git don't raise InterpolationSyntaxError.
    config = configparser.RawConfigParser(strict=False)
    config.read(config_file)
    url: str | None = config.get('remote "origin"', "url", fallback=None)
    return strip_url_credentials(url) if url else None


def get_git_version(git_dir: Path) -> str | None:
    """Return the current HEAD commit SHA."""
    return _read_head_sha(git_dir)


def get_git_branch(git_dir: Path) -> str | None:
    """Return the current branch name, or ``None`` in detached HEAD state."""
    content = _read_head_content(git_dir)
    prefix = "ref: refs/heads/"
    return content.removeprefix(prefix) if content and content.startswith(prefix) else None


def get_ci_pr_number() -> str | None:
    """Detect the PR/MR number from CI platform environment variables.

    Supports GitHub Actions (GITHUB_REF), GitLab CI (CI_MERGE_REQUEST_IID),
    Bitbucket Pipelines (BITBUCKET_PR_ID) and Azure Pipelines
    (SYSTEM_PULLREQUEST_PULLREQUESTNUMBER / SYSTEM_PULLREQUEST_PULLREQUESTID).
    Returns None if not running in a CI context or no PR is associated.
    """
    # GitLab CI: set automatically for merge request pipelines
    gitlab_mr_iid = os.getenv("CI_MERGE_REQUEST_IID")
    if gitlab_mr_iid:
        return gitlab_mr_iid

    # Bitbucket Pipelines: set only for pull request pipelines
    bitbucket_pr_id = os.getenv("BITBUCKET_PR_ID")
    if bitbucket_pr_id:
        return bitbucket_pr_id

    # Azure Pipelines, GitHub-hosted repo: the visible number differs from the ID
    azure_pr_number = os.getenv("SYSTEM_PULLREQUEST_PULLREQUESTNUMBER")
    if azure_pr_number:
        return azure_pr_number

    # Azure Pipelines, Azure Repos: the ID is the visible number
    azure_pr_id = os.getenv("SYSTEM_PULLREQUEST_PULLREQUESTID")
    if azure_pr_id:
        return azure_pr_id

    # GitHub Actions: GITHUB_REF can be "refs/pull/{number}/merge" or
    # "refs/pull/{number}/head" for pull request refs.
    github_ref = os.getenv("GITHUB_REF")
    if github_ref:
        match = re.match(r"refs/pull/(\d+)/(?:merge|head)", github_ref)
        if match:
            pr_number: str = match.group(1)
            return pr_number

    return None


def get_git_tag(git_dir: Path) -> str | None:
    """Return a tag pointing at HEAD, or ``None`` if HEAD is untagged.

    Checks loose tag files in ``refs/tags/`` first, then ``packed-refs``.
    """
    head_sha = _read_head_sha(git_dir)
    if not head_sha:
        return None

    # rglob covers nested tag namespaces like refs/tags/release/v1.2.3.
    # Note: loose annotated tag files store a tag-object SHA, not a commit SHA,
    # so they won't match here. They are nearly always packed by git gc, so
    # _find_tag_in_packed_refs handles the annotated case in practice.
    tags_dir = _common_git_dir(git_dir) / "refs" / "tags"
    if tags_dir.exists():
        for tag_file in tags_dir.rglob("*"):
            if tag_file.is_file() and tag_file.read_text().strip() == head_sha:
                return tag_file.relative_to(tags_dir).as_posix()

    return _find_tag_in_packed_refs(git_dir, head_sha)
