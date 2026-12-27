"""Read a committed file of an SDV ``-raw`` repo: from a local checkout when there is one, else over HTTP.

One convention for every reader of the raw repos (``hoopR-mbb-raw``, ``cfbfastR-cfb-raw``, ...), so a build
runs unchanged beside its checkouts on a server and clone-free in CI:

====================================  ===========================================================================
``SDV_RAW_<REPO>``                    One repo's checkout, or a URL base serving its root. ``<REPO>`` is the name
                                      upper-cased with ``_`` for ``-``: ``SDV_RAW_HOOPR_MBB_RAW``. Beats the next.
``SDV_RAW_ROOT``                      A directory holding the checkouts side by side, each under its repo's name.
neither                               ``https://raw.githubusercontent.com/sportsdataverse/<repo>/main``.
``SDV_RAW_MODE=local-strict``         A file the checkout lacks is an error, never an HTTP read.
``SDV_RAW_MODE=http``                 Always HTTP, even with a checkout set (to compare the two).
====================================  ===========================================================================

A capture may be committed as ``x.json`` or ``x.json.gz``: either name finds it, and the bytes decide whether to
decompress. The NBA and WNBA stats stores (``SDV_PY_NBA_RAW_JSON_DIR``, ``SDV_PY_WNBA_RAW_JSON_DIR``) read their
captures through the same two helpers and keep their own variables: those stores also write what they fetch, so
``SDV_RAW_ROOT`` deliberately does not turn them on.
"""

from __future__ import annotations

import gzip
import json
import logging
import os
import re
import subprocess
import sys
import zlib
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sportsdataverse.errors import AssetFetchError, NoDataError, RawStoreMissError

if TYPE_CHECKING:
    from requests import Response

__all__ = ["RawCheckout", "raw_checkout", "raw_read", "raw_read_json"]

logger = logging.getLogger("sdv.raw_source")

GITHUB_RAW = "https://raw.githubusercontent.com/sportsdataverse"
BRANCH = "main"

#: Held while a checkout is pulled. The server's own pull sweep takes the same lock.
_PULL_LOCK = Path("/tmp/git_pull_sdv.lock")

_MODES = ("", "http", "local-strict")
_GZIP_MAGIC = b"\x1f\x8b"

#: ``(root, directory)`` -> whether its last hit was the ``.gz`` name, so a sweep over HTTP asks once per game.
_LAST_HIT_GZ: dict[tuple[str, str], bool] = {}


def is_url(root: str) -> bool:
    """Whether a root is served over HTTP(S) rather than being a directory."""
    return root.startswith(("http://", "https://"))


def decompress(data: bytes) -> bytes:
    """``data`` gunzipped when it is gzip by its first two bytes (whatever the file was called), else as it is.

    Raises:
        ValueError: The bytes start as gzip but are damaged or cut short.
    """
    if not data.startswith(_GZIP_MAGIC):
        return data
    try:
        return gzip.decompress(data)
    except (OSError, EOFError, zlib.error) as exc:
        raise ValueError(f"damaged gzip data: {exc}") from exc


def candidates(root: str, relpath: str) -> list[str]:
    """The names ``relpath`` may be committed under, in the order to try them.

    ``.gz`` first, then plain. Over HTTP, where each try is a request, the name that last answered for this
    directory comes first.
    """
    plain = relpath.lstrip("/").removesuffix(".gz")
    names = [plain + ".gz", plain]
    if is_url(root) and _LAST_HIT_GZ.get((root, plain.rpartition("/")[0])) is False:
        names.reverse()
    return names


def remember(root: str, name: str) -> None:
    """Note which of :func:`candidates` answered."""
    _LAST_HIT_GZ[(root, name.rpartition("/")[0])] = name.endswith(".gz")


def stored_path(path: Path) -> Path | None:
    """The file holding the capture named ``path``: ``path.gz`` when that is on disk, else ``path``, else ``None``.

    The order is :func:`candidates`', so the file this names is the one a reader takes. Resume checks ask this
    rather than ``path.exists()``, which calls a compressed capture missing and downloads it again.
    """
    plain = path.with_name(path.name.removesuffix(".gz"))
    for name in (plain.with_name(plain.name + ".gz"), plain):
        if name.is_file():
            return name
    return None


def _mode() -> str:
    mode = os.environ.get("SDV_RAW_MODE", "").strip().lower()
    if mode not in _MODES:
        raise ValueError(f"SDV_RAW_MODE={mode!r}: use 'local-strict' or 'http', or leave it unset")
    return mode


def _env_name(repo: str) -> str:
    return "SDV_RAW_" + re.sub(r"[^A-Za-z0-9]", "_", repo).upper()


def _roots(repo: str) -> tuple[Path | None, str]:
    """The local checkout set for ``repo`` (``None`` without one) and the URL base that serves it."""
    url = f"{GITHUB_RAW}/{repo}/{BRANCH}"
    own = os.environ.get(_env_name(repo), "").strip()
    if own:
        return (None, own.rstrip("/")) if is_url(own) else (Path(own), url)
    shared = os.environ.get("SDV_RAW_ROOT", "").strip()
    return (Path(shared) / repo if shared else None), url


def _read_local(root: Path, relpath: str) -> bytes | None:
    for name in candidates(str(root), relpath):
        path = root / name
        if path.is_file():
            return path.read_bytes()
    return None


def _read_http(base: str, relpath: str) -> bytes | None:
    from sportsdataverse.dl_utils import download

    for name in candidates(base, relpath):
        url = f"{base}/{name}"
        try:
            resp: Response = download(url, cache_ttl=0)
        except NoDataError:
            continue
        if resp.status_code != 200:
            raise AssetFetchError(f"HTTP {resp.status_code} for {url}")
        remember(base, name)
        return resp.content
    return None


def raw_read(repo: str, relpath: str) -> bytes | None:
    """Read one committed file of an SDV ``-raw`` repo, decompressed.

    Args:
        repo: Repository name, e.g. ``"hoopR-mbb-raw"``.
        relpath: Path under the repo root, with or without ``.gz``.

    Returns:
        The file's bytes, gunzipped when they are gzip, or ``None`` when the repo does not have the file.

    Raises:
        RawStoreMissError: ``SDV_RAW_MODE=local-strict`` and there is no local checkout, or it lacks the file.
        AssetFetchError: The host answered with something other than the file or a 404, so whether the file
            exists is unknown.
        ValueError: The file is damaged gzip, or ``SDV_RAW_MODE`` is not a known mode.

    Example:
        A game from GitHub, then the same call from the checkouts under ``/srv/sdv``::

            import os
            from sportsdataverse.raw_source import raw_read

            raw = raw_read("wehoop-wnba-raw", "wnba/json/final/401736110.json")
            os.environ["SDV_RAW_ROOT"] = "/srv/sdv"
            raw = raw_read("wehoop-wnba-raw", "wnba/json/final/401736110.json")
    """
    mode = _mode()
    checkout, url = _roots(repo)
    if mode != "http" and checkout is not None:
        data = _read_local(checkout, relpath)
        if data is not None:
            return decompress(data)
    if mode == "local-strict":
        where = (
            f"{checkout} does not hold it" if checkout else f"no checkout is set ({_env_name(repo)} or SDV_RAW_ROOT)"
        )
        raise RawStoreMissError(f"SDV_RAW_MODE=local-strict: cannot read {repo}/{relpath}: {where}")
    data = _read_http(url, relpath)
    return None if data is None else decompress(data)


def raw_read_json(repo: str, relpath: str) -> Any:
    """:func:`raw_read`, parsed as JSON; ``None`` when the repo does not have the file.

    Args:
        repo: Repository name, e.g. ``"hoopR-mbb-raw"``.
        relpath: Path under the repo root, with or without ``.gz``.

    Returns:
        The parsed payload, or ``None``.

    Raises:
        RawStoreMissError: See :func:`raw_read`.
        AssetFetchError: See :func:`raw_read`.
        ValueError: The file is damaged, or not JSON.
    """
    data = raw_read(repo, relpath)
    return None if data is None else json.loads(data)


@dataclass(frozen=True)
class RawCheckout:
    """The local checkout a build is about to read (see :func:`raw_checkout`)."""

    path: Path
    #: The commit it is on, for the build's own record.
    head: str
    #: Commits ``origin/main`` does not have yet: captures that are newer than GitHub's.
    ahead: int


def _git(path: Path, *args: str) -> str:
    proc = subprocess.run(["git", "-C", str(path), *args], capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"git {args[0]} failed in {path}: {proc.stderr.strip()}")
    return proc.stdout.strip()


@contextmanager
def _pull_lock() -> Iterator[None]:
    """Hold :data:`_PULL_LOCK`. Windows has no ``flock``, and no sweep to keep out."""
    if sys.platform == "win32":
        yield
        return

    import fcntl

    # Append mode: opening must not truncate a file another process holds.
    with open(_PULL_LOCK, "a", encoding="utf-8") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def raw_checkout(repo: str) -> RawCheckout | None:
    """Bring the local checkout of ``repo`` up to ``origin/main`` before a build reads it, and say what it is on.

    Call it once at the start of a build. A checkout behind GitHub is pulled, fast-forward only. One that is
    ahead (a scraper's commits, not pushed yet) is read as it is.

    Args:
        repo: Repository name, e.g. ``"hoopR-mbb-raw"``.

    Returns:
        The checkout, or ``None`` when reads of ``repo`` go over HTTP.

    Raises:
        RuntimeError: The checkout can't be compared with GitHub or fast-forwarded: building from it would
            use stale files.
        ValueError: ``SDV_RAW_MODE`` is not a known mode.
    """
    path, _ = _roots(repo)
    if _mode() == "http" or path is None or not path.is_dir():
        return None
    with _pull_lock():
        _git(path, "fetch", "--quiet", "origin", BRANCH)
        ahead, behind = map(int, _git(path, "rev-list", "--left-right", "--count", "HEAD...FETCH_HEAD").split())
        if behind:
            _git(path, "merge", "--ff-only", "--quiet", "FETCH_HEAD")
        head = _git(path, "rev-parse", "HEAD")
    logger.info("%s: reading %s at %s (%d ahead, was %d behind)", repo, path, head[:12], ahead, behind)
    return RawCheckout(path=path, head=head, ahead=ahead)
