"""Table readers shared by the stats.ncaa.org box-score parsers (B-L28).

One body each for the cell, row, id, integer and frame helpers that the basketball
(:mod:`sportsdataverse.mbb.mbb_ncaa_box_tabs`), football
(:mod:`sportsdataverse.cfb.cfb_ncaa_box`) and college-baseball
(:mod:`sportsdataverse.baseball.college_baseball.college_baseball_ncaa_box`) box tabs read
their HTML tables with. stats.ncaa.org renders every sport's box tabs from one template.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas

if TYPE_CHECKING:
    import pandas as pd


# an /individual_stats player table's id. The first number is the team's entry in this one contest, not its team id
_PLAYER_TABLE_ID_RE = re.compile(r"^competitor_\d+_year_stat_category_(\d+)_data_table")
_TEAM_HREF_RE = re.compile(r"^/teams/(\d+)")
_PLAYER_HREF_RE = re.compile(r"^/players/(\d+)")


def _cells(tr: Any) -> list[str]:
    return [c.get_text(" ", strip=True) for c in tr.find_all(["th", "td"])]


def _rows(table: Any) -> list[list[str]]:
    return [_cells(tr) for tr in table.find_all("tr")]


def _cid(contest_id: str | int | None) -> str | None:
    return str(contest_id) if contest_id is not None else None


def _int(v: str) -> int | None:
    return int(v) if v and v.lstrip("-").isdigit() else None


def _finish(rows: list[dict], schema: dict, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    df = pl.DataFrame(rows, schema=schema) if rows else pl.DataFrame(schema=schema)
    return _as_pandas(df) if return_as_pandas else df


def _linked_id(node: Any, href_re: re.Pattern[str]) -> str | None:
    """The id in ``node``'s first link that matches ``href_re`` (``/teams/589036`` -> ``"589036"``), else None."""
    a = node.find("a", href=href_re) if node is not None else None
    m = href_re.match(a["href"]) if a is not None else None
    return m.group(1) if m else None


def _table_heading(table: Any) -> Any:
    """The element of a player table's card that names the team and the category (``California Rushing``), or None."""
    card = table.find_parent(class_="card")
    header = card.find(class_="card-header") if card is not None else None
    return next((d for d in header.find_all("div") if d.find("div") is None), None) if header is not None else None


def _player_tables(soup: Any) -> list[tuple[Any, str | None, str | None]]:
    """Every ``/individual_stats`` player table with its team: ``(table, team_id, team)``.

    ``team_id`` is the season's stats.ncaa.org team id, from the team link in the table's heading. An opponent outside the
    NCAA has no team page, so its id is None; its name is the heading without the category's words, which the other team's
    linked heading for the same category gives.
    """
    found = []
    category_words: dict[str, str] = {}
    for t in soup.find_all("table"):
        m = _PLAYER_TABLE_ID_RE.match(t.get("id") or "")
        if not m:
            continue
        category = m.group(1)
        heading = _table_heading(t)
        text = heading.get_text(" ", strip=True) if heading is not None else ""
        link = heading.find("a", href=_TEAM_HREF_RE) if heading is not None else None
        team = link.get_text(" ", strip=True) if link is not None else None
        if team:
            category_words[category] = text[len(team) :]
        found.append((t, category, _linked_id(heading, _TEAM_HREF_RE), team, text))
    tables = []
    for t, category, team_id, team, text in found:
        words = category_words.get(category)
        inferred = text[: -len(words)].strip() if not team and words and text.endswith(words) else None
        tables.append((t, team_id, team or inferred or None))
    return tables


_PLAYER_KEYS = ("contest_id", "team_id", "team", "player_id", "number", "name", "position")


def _stat_columns(labels: list[str], stat_name: Callable[[str], str]) -> list[str]:
    """Disambiguate repeated normalized headings without overwriting identity fields."""
    used = set(_PLAYER_KEYS)
    columns = []
    for label in labels:
        base = name = stat_name(label)
        occurrence = 1
        while name in used:
            occurrence += 1
            name = f"{base}_{occurrence}"
        columns.append(name)
        used.add(name)
    return columns


def _player_stats_frames(
    soup: Any,
    contest_id: str | None,
    category_of: Callable[[list[str]], str],
    stat_name: Callable[[str], str],
    return_as_pandas: bool,
) -> dict[str, pl.DataFrame | pd.DataFrame]:
    """The ``/individual_stats`` player tables -> one frame per stat category, both teams together.

    ``player_id`` is the id in the player's own link, the one the roster pages use; None on a row with no link (the team's
    own rows, a player without a page).
    """
    buckets: dict[str, list[dict]] = {}
    for t, team_id, team in _player_tables(soup):
        trs = t.find_all("tr")
        if len(trs) < 2:
            continue
        header = _cells(trs[0])
        # stat columns = everything past the fixed #/Name/P triple
        stat_cols = _stat_columns(header[3:], stat_name)
        for tr in trs[1:]:
            r = _cells(tr)
            if len(r) < 3 or not any(r):
                continue
            row = {
                "contest_id": contest_id,
                "team_id": team_id,
                "team": team,
                "player_id": _linked_id(tr, _PLAYER_HREF_RE),
                "number": r[0] or None,
                "name": r[1] or None,
                "position": r[2] or None,
            }
            for col, val in zip(stat_cols, r[3:], strict=False):
                row[col] = val or None
            buckets.setdefault(category_of(header), []).append(row)
    ids = dict.fromkeys(_PLAYER_KEYS, pl.Utf8)
    out: dict = {}
    for cat, rows in buckets.items():
        df = pl.DataFrame(rows, schema_overrides=ids, infer_schema_length=None)
        out[cat] = _as_pandas(df) if return_as_pandas else df
    return out
