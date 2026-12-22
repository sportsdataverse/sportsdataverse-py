"""Raw-bundle read/write helpers for captured NCAA game pages.

Each captured contest is stored as one gzip-compressed JSON file at
``root/{league}/raw/{season}/{contest_id}.json.gz`` containing the raw
``play_by_play`` / ``box_score`` / ``individual_stats`` payloads plus their
source URLs and capture timestamp.

An optional tab backfilled after its contest was bundled lives beside the bundles, one file per tab, at
``root/{league}/raw_tabs/{tab}/{season}/{contest_id}.json.gz`` in the same format. A bundle is never
rewritten for it: gzip files do not delta-compress, so git would store every rewritten bundle whole.
"""

from __future__ import annotations

import gzip
import json
import os
from pathlib import Path
from typing import Any

__all__ = ["bundle_path", "write_bundle", "read_bundle", "read_bundle_with_tabs", "is_captured", "tab_tree"]

RAW_TREE = "raw"


def tab_tree(tab: str) -> str:
    """The tree (under ``root/{league}/``) holding the backfilled pages of one optional *tab*."""
    return f"raw_tabs/{tab}"


def bundle_path(root: str | Path, league: str, season: str, contest_id: str, *, tree: str = RAW_TREE) -> Path:
    """Return the on-disk path for a captured contest bundle (*tree*: ``raw``, or a :func:`tab_tree`)."""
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
    path.parent.mkdir(parents=True, exist_ok=True)

    bundle = {
        "contest_id": contest_id,
        "league": league,
        "season": season,
        "captured_at": captured_at,
        "urls": urls,
        "pages": pages,
    }
    payload = json.dumps(bundle).encode("utf-8")

    tmp_path = path.with_suffix(path.suffix + ".tmp")
    with gzip.open(tmp_path, "wb") as f:
        f.write(payload)
    os.replace(tmp_path, path)

    return path


def read_bundle(path: str | Path) -> dict[str, Any]:
    """Gunzip and parse a contest bundle written by :func:`write_bundle`."""
    with gzip.open(path, "rb") as f:
        return json.loads(f.read().decode("utf-8"))


def read_bundle_with_tabs(path: str | Path, tabs: "tuple[str, ...]") -> dict[str, Any]:
    """:func:`read_bundle`, plus the backfilled page of each of *tabs* the bundle itself lacks.

    Args:
        path: A bundle under ``root/{league}/raw/{season}/``.
        tabs: Optional tab names to look for in the sibling ``raw_tabs/`` trees.

    Returns:
        The bundle dict; a tab with no backfilled file stays absent from ``pages``.
    """
    path = Path(path)
    bundle = read_bundle(path)
    pages = dict(bundle.get("pages") or {})
    league_dir = path.parent.parent.parent
    for tab in tabs:
        sidecar = league_dir / tab_tree(tab) / path.parent.name / path.name
        if tab not in pages and sidecar.exists():
            pages.update(read_bundle(sidecar)["pages"])
    return {**bundle, "pages": pages}


def is_captured(root: str | Path, league: str, season: str, contest_id: str, *, tree: str = RAW_TREE) -> bool:
    """Return True if a bundle already exists for this contest in *tree*."""
    return bundle_path(root, league, season, contest_id, tree=tree).exists()
