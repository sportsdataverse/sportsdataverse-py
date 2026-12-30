"""Raw-bundle read/write helpers for captured NCAA game pages.

Each captured contest is stored as one gzip-compressed JSON file at
``root/{league}/raw/{season}/{contest_id}.json.gz`` containing the raw
``play_by_play`` / ``box_score`` / ``individual_stats`` payloads plus their
source URLs and capture timestamp.

An optional tab backfilled after its contest was bundled lives beside the bundles, one file per tab, at
``root/{league}/raw_tabs/{tab}/{season}/{contest_id}.json.gz`` in the same format. A bundle is never
rewritten for it: gzip files do not delta-compress, so git would store every rewritten bundle whole.
The parse stage merges them, but skips contests it already parsed unless run with ``--force``.
"""

from __future__ import annotations

import gzip
import json
import logging
import zlib
from pathlib import Path
from typing import Any

from . import _storage

__all__ = [
    "bundle_path",
    "is_captured",
    "read_bundle",
    "read_bundle_with_tabs",
    "tab_has_rows",
    "tab_tree",
    "write_bundle",
]

RAW_TREE = "raw"


def tab_tree(tab: str) -> str:
    """The tree (under ``root/{league}/``) holding the backfilled pages of one optional *tab*.

    Args:
        tab: ``team_stats`` or ``officials``.

    Returns:
        ``raw_tabs/{tab}``, to pass as *tree* to the other functions here.
    """
    return f"raw_tabs/{tab}"


def tab_has_rows(tab: str, html: str | None) -> bool:
    """Whether an optional tab's page has any data; ``officials`` posts days after the game, blank until then.

    Args:
        tab: ``team_stats`` or ``officials``.
        html: The stored page; ``None`` or ``""`` has no rows.

    Returns:
        True when the tab's parser finds at least one row.
    """
    from sportsdataverse.mbb.mbb_ncaa_box_tabs import parse_ncaa_bb_officials, parse_ncaa_bb_team_stats

    parsers = {"officials": parse_ncaa_bb_officials, "team_stats": parse_ncaa_bb_team_stats}
    return bool(html) and parsers[tab](html or "").height > 0


def bundle_path(root: str | Path, league: str, season: str, contest_id: str, *, tree: str = RAW_TREE) -> Path:
    """Return the on-disk path for a captured contest bundle.

    Args:
        root: Root of the raw data tree.
        league: ``"mbb"`` / ``"wbb"``.
        season: Ending-year season.
        contest_id: Contest id.
        tree: Tree under ``root/{league}/``: ``raw`` (default) or a :func:`tab_tree`.

    Returns:
        The path; the file need not exist.
    """
    return Path(root) / league / tree / season / f"{contest_id}.json.gz"


def write_bundle(
    root: str | Path,
    league: str,
    season: str,
    contest_id: str,
    pages: dict[str, Any],
    urls: dict[str, Any],
    captured_at: str,
    *,
    tree: str = RAW_TREE,
) -> Path:
    """Gzip-write the contract bundle for a contest, atomically.

    Args:
        root: Root directory of the raw data tree.
        league: League slug (e.g. ``"mbb"``).
        season: Season label, used verbatim in the path (e.g. ``"2025-26"``).
        contest_id: Contest identifier as a string (never cast to int).
        pages: Dict with keys ``play_by_play``, ``box_score``, ``individual_stats``.
        urls: Dict of source URLs matching ``pages`` keys.
        captured_at: ISO-8601 capture timestamp (caller-supplied).
        tree: Tree under ``root/{league}/`` to write to: ``raw`` (default) or a :func:`tab_tree`.

    Returns:
        The path the bundle was written to.
    """
    path = bundle_path(root, league, season, contest_id, tree=tree)

    _store_bundle(path, league, season, contest_id, pages, urls, captured_at, replace=True)
    return path


def _store_bundle(
    path: Path,
    league: str,
    season: str,
    contest_id: str,
    pages: dict[str, Any],
    urls: dict[str, Any],
    captured_at: str,
    *,
    replace: bool,
) -> bool:
    """Stage before locking. Only fresh captures must yield to another successful capture."""
    bundle = {
        "contest_id": contest_id,
        "league": league,
        "season": season,
        "captured_at": captured_at,
        "urls": urls,
        "pages": pages,
    }
    payload = json.dumps(bundle).encode("utf-8")

    # Never embed the random staging name in a published gzip header.
    with _storage.staged_file(path) as tmp:
        with tmp.open("wb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb") as f:
            f.write(payload)
        if replace:
            _storage.publish(tmp, path)
        else:
            with _storage.page_lock(path):
                if path.exists():
                    return False
                _storage.publish(tmp, path)
    return True


def read_bundle(path: str | Path) -> dict[str, Any]:
    """Gunzip and parse a contest bundle written by :func:`write_bundle`."""
    with gzip.open(path, "rb") as f:
        bundle: object = json.loads(f.read().decode("utf-8"))
    if not isinstance(bundle, dict):
        raise ValueError("Expected a JSON object in the NCAA contest bundle")
    # Standalone exports can be renamed. Within the capture trees the path
    # defines which contest a base bundle or a tab is allowed to augment.
    file = Path(path)
    archive = file.parent.parent.name == RAW_TREE or file.parent.parent.parent.name == "raw_tabs"
    if archive and file.name.endswith(".json.gz"):
        for key, expected in (("season", file.parent.name), ("contest_id", file.name.removesuffix(".json.gz"))):
            if key in bundle and str(bundle[key]) != expected:
                raise ValueError(f"NCAA bundle {key} conflicts with {file}")
    return bundle


def stored_tab(path: str | Path, tab: str) -> str | None:
    """The page a tab backfill stored at *path* (``""``: the site has none).

    Args:
        path: A file under a :func:`tab_tree`.
        tab: The tab that tree holds.

    Returns:
        The page, or ``None`` when there is no file or it cannot be read, so it is fetched again.
    """
    try:
        pages = read_bundle(path).get("pages")
        page = pages.get(tab) if isinstance(pages, dict) else None
        if not isinstance(page, str):
            raise ValueError(f"Expected a stored {tab} page")
        return page
    except FileNotFoundError:
        return None
    except (OSError, EOFError, ValueError, zlib.error) as exc:
        logging.getLogger(__name__).warning("%s is unreadable, treated as missing: %s", path, exc)
        return None


def read_bundle_with_tabs(path: str | Path, tabs: tuple[str, ...]) -> dict[str, Any]:
    """:func:`read_bundle`, plus the backfilled page of each of *tabs* the bundle lacks or holds blank.

    Args:
        path: A bundle under ``root/{league}/raw/{season}/``.
        tabs: Optional tab names to look for in the sibling ``raw_tabs/`` trees.

    Returns:
        The bundle dict; a tab with no readable backfilled file stays as the bundle has it.

    Raises:
        FileNotFoundError: There is no bundle at *path*.

    Example:
        Quick start::

            from sportsdataverse.scrape.ncaa.bundle import read_bundle_with_tabs
            read_bundle_with_tabs("wbb/raw/2015/385627.json.gz", ("officials",))["pages"]["officials"]

    See Also:
        :func:`~sportsdataverse.scrape.ncaa.capture.capture_tabs`: Writes the backfilled pages.
    """
    path = Path(path)
    bundle = read_bundle(path)
    pages = dict(bundle.get("pages") or {})
    league_dir = path.parent.parent.parent
    for tab in tabs:
        if tab_has_rows(tab, pages.get(tab)):
            continue
        backfilled = stored_tab(league_dir / tab_tree(tab) / path.parent.name / path.name, tab)
        if backfilled or (backfilled is not None and tab not in pages):
            pages[tab] = backfilled
    return {**bundle, "pages": pages}


def is_captured(root: str | Path, league: str, season: str, contest_id: str, *, tree: str = RAW_TREE) -> bool:
    """Return True if a bundle already exists for this contest in *tree*."""
    return bundle_path(root, league, season, contest_id, tree=tree).exists()
