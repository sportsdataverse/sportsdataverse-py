"""NCAA Division I team membership AS OF one season, for the MBB / WBB crosswalks.

Port of wehoop's ``.bb_espn_team_directory()`` (sportsdataverse/wehoop#143).
:func:`~sportsdataverse._crosswalk_basketball_sources.espn_team_directory`
calls :func:`ncaa_season_directory` for ``"mbb"`` / ``"wbb"`` with a season.
The shared adapters are read through the sources module at call time, so a
test that patches them there patches them here too.
"""

from __future__ import annotations

import functools
import re
from collections.abc import Callable
from typing import Any

import polars as pl

from sportsdataverse import _crosswalk_basketball_sources as src
from sportsdataverse._common_crosswalk_basketball import str_id

# A team that is in no Division I group or reference list still counts as a
# member when its own side carries a Division I conference id in this many games.
MIN_CONFERENCE_GAMES = 10
_NAME_COLUMNS = ["abbreviation", "display_name", "short_name", "team", "mascot"]
# Schedule column suffix per directory column; each side is ``{home,away}_{suffix}``.
_SCHEDULE_FIELDS = {
    "team_id": "id",
    "conference_id": "conference_id",
    "abbreviation": "abbreviation",
    "display_name": "display_name",
    "short_name": "short_display_name",
    "team": "location",
    "mascot": "name",
}


def core_index_ids(label: str, fetch: Callable[[dict[str, Any]], Any], kind: str) -> list[str]:
    """Every ``{kind}/{id}`` id of a paged Core v2 ``{items: [{$ref}]}`` index.

    Args:
        label: Name of the fetch, quoted into the error message.
        fetch: Takes the extra query params (``{}`` on page 1, ``{"page": n}``
            after) and returns the raw JSON body.
        kind: ``"teams"`` or ``"groups"``, the ``$ref`` path segment.

    Returns:
        The ids, in index order, as strings.

    Raises:
        CrosswalkSourceError: A fetch failed, a multi-page read came up short
            of ``count``, or an item's ``$ref`` carries no numeric id.
    """

    def _page(params: dict[str, Any]) -> tuple[dict[str, Any], list[Any]]:
        try:
            raw = fetch(params)
        except Exception as exc:
            raise src.CrosswalkSourceError(f"{label} could not be produced: {type(exc).__name__}: {exc}") from exc
        page_items = raw.get("items") if isinstance(raw, dict) else None
        if not isinstance(page_items, list):
            raise src.CrosswalkSourceError(f"{label}: malformed page {params or 1} (no items list)")
        return raw, page_items

    first, first_items = _page({})
    items = first_items.copy()
    # The first page's paging fields hold for the whole read.
    try:
        pages, count = int(first.get("pageCount") or 1), int(first.get("count") or 0)
    except (TypeError, ValueError) as exc:
        raise src.CrosswalkSourceError(f"{label}: malformed pageCount/count: {exc}") from exc
    for page in range(2, pages + 1):
        more = _page({"page": page})[1]
        if not more:
            raise src.CrosswalkSourceError(f"{label}: page {page} of {pages} is empty")
        items.extend(more)
    if len(items) < count:
        raise src.CrosswalkSourceError(f"{label}: read {len(items)} of {count} items across {pages} pages")
    return _index_ids(label, kind, items)


def _index_ids(label: str, kind: str, items: list[Any]) -> list[str]:
    """Read the completed index without letting repeated pages satisfy the count."""
    pattern = re.compile(rf"/{kind}/(\d+)")
    ids: list[str] = []
    for item in items:
        match = pattern.search(str(item.get("$ref") or "")) if isinstance(item, dict) else None
        if match is None:
            raise src.CrosswalkSourceError(f"{label}: an item carries no numeric {kind} id: {item!r}")
        ids.append(match.group(1))
    if len(set(ids)) != len(ids):
        raise src.CrosswalkSourceError(f"{label}: duplicate {kind} id across index entries")
    return ids


def schedule_loader(league: str) -> Callable[[int], pl.DataFrame]:
    """``load_{league}_schedule`` for ``"mbb"`` / ``"wbb"``."""
    if league == "mbb":
        from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule as loader
    elif league == "wbb":
        from sportsdataverse.wbb.wbb_loaders import load_wbb_schedule as loader
    else:
        raise ValueError(f"no NCAA schedule for league {league!r}")
    load: Callable[[int], pl.DataFrame] = loader
    return load


def season_team_profile(league: str) -> Callable[..., pl.DataFrame]:
    """``espn_{league}_season_team`` for ``"mbb"`` / ``"wbb"``."""
    if league == "mbb":
        from sportsdataverse.mbb.mbb_espn_ext import espn_mbb_season_team as profile
    elif league == "wbb":
        from sportsdataverse.wbb.wbb_espn_ext import espn_wbb_season_team as profile
    else:
        raise ValueError(f"no NCAA season team profile for league {league!r}")
    fetch: Callable[..., pl.DataFrame] = profile
    return fetch


def _schedule_teams(league: str, season: int) -> pl.DataFrame:
    """One row per team side of each game: ``team_id``, its OWN ``conference_id``, names, ``game_id``."""
    schedule = src.require_source(f"load_{league}_schedule({season})", lambda: schedule_loader(league)(season))
    if schedule.height == 0:
        raise src.CrosswalkSourceError(
            f"ESPN {league} {season}: empty schedule (load_{league}_schedule(): not published yet -- a new "
            "season's file appears in October -- or the download failed)"
        )
    sides = []
    for prefix in ("home", "away"):
        fields = {name: f"{prefix}_{suffix}" for name, suffix in _SCHEDULE_FIELDS.items()}
        missing = [c for c in ["game_id", *fields.values()] if c not in schedule.columns]
        if missing:
            raise src.CrosswalkSourceError(f"ESPN {league} {season}: schedule missing team or game columns {missing}")
        sides.append(
            schedule.select(
                *(
                    (
                        str_id(schedule, col) if name in ("team_id", "conference_id") else pl.col(col).cast(pl.Utf8)
                    ).alias(name)
                    for name, col in fields.items()
                ),
                str_id(schedule, "game_id").alias("game_id"),
            )
        )
    return pl.concat(sides).filter(pl.col("team_id").is_not_null())


def _profile_row(league: str, season: int, team_id: str, **kwargs: Any) -> dict[str, Any]:
    """Names of a listed team with no schedule row, from its Core v2 season profile."""
    profile = src.require_source(
        f"espn_{league}_season_team({season}, {team_id})",
        functools.partial(season_team_profile(league), season, int(team_id), **kwargs),
    )
    if profile.height == 0 or "id" not in profile.columns or str(profile["id"][0]) != team_id:
        raise src.CrosswalkSourceError(f"ESPN {league} {season}: missing season profile for team {team_id}")
    first = profile.row(0, named=True)
    return {
        "team_id": team_id,
        "abbreviation": first.get("abbreviation"),
        "display_name": first.get("display_name"),
        "short_name": first.get("short_display_name"),
        "team": first.get("location"),
        "mascot": first.get("name"),
    }


def _with_current_names(out: pl.DataFrame, league: str, **kwargs: Any) -> pl.DataFrame:
    """Replace each name with ESPN's current non-null one where ESPN still lists the team.

    Torvik's alias table and Fox's names follow ESPN's CURRENT names (IU Indy,
    East Texas A&M); a departed program keeps the season's.
    """
    now = src.require_source(f"espn_{league}_teams()", lambda: src._current_directory(league, **kwargs))
    now = now.select(str_id(now, "team_id"), *(pl.col(c).cast(pl.Utf8).alias(f"{c}__now") for c in _NAME_COLUMNS))
    ids_now = now["team_id"].to_list()
    if not ids_now or not all(isinstance(t, str) and t.isdigit() for t in ids_now):
        raise src.CrosswalkSourceError(f"ESPN {league}: empty or malformed current Division I team list")
    assert out.schema["team_id"] == now.schema["team_id"] == pl.Utf8
    return (
        out.join(now.unique(subset=["team_id"], keep="first"), on="team_id", how="left", maintain_order="left")
        .with_columns(pl.coalesce(f"{c}__now", c).alias(c) for c in _NAME_COLUMNS)
        .select("team_id", *_NAME_COLUMNS)
    )


def _active_team_ids(games: pl.DataFrame) -> list[str]:
    """Return qualifying IDs from one season, counting repeated games only once per team."""
    per_team = games.unique(subset=["team_id", "game_id"]).group_by("team_id").len()
    # _schedule_teams normalized these IDs to strings and removed nulls.
    ids: list[str] = per_team.filter(pl.col("len") >= MIN_CONFERENCE_GAMES)["team_id"].to_list()
    return ids


def ncaa_season_directory(league: str, season: int, **kwargs: Any) -> pl.DataFrame:
    """Division I members AS OF *season*, with current names where ESPN has them.

    See :func:`~sportsdataverse._crosswalk_basketball_sources.espn_team_directory`
    for the rules.

    Args:
        league: ``"mbb"`` or ``"wbb"``.
        season: Season, ENDING year.
        **kwargs: Forwarded to the ESPN accessors.

    Returns:
        ``pl.DataFrame`` with ``team_id`` (``Utf8``), the five name columns and
        ``conference_name``, one row per member.

    Raises:
        CrosswalkSourceError: A source is missing, empty or incomplete.
    """
    accessors = src._ncaa_group_accessors(league)
    if accessors is None:
        raise ValueError(f"no NCAA group tree for league {league!r}")
    root = src._NCAA_ROOT_GROUP

    def _index(key: str) -> Callable[[dict[str, Any]], Any]:
        accessor = accessors[key]
        return lambda params: accessor(season, 2, root, limit=1000, return_parsed=False, params=params, **kwargs)

    core = core_index_ids(f"espn_{league}_season_group_teams({season}, 2, {root})", _index("teams"), "teams")
    conferences = core_index_ids(
        f"espn_{league}_season_group_children({season}, 2, {root})", _index("children"), "groups"
    )
    if not core or not conferences:
        raise src.CrosswalkSourceError(f"ESPN {league} {season}: incomplete Division I team or conference index")

    teams = _schedule_teams(league, season)
    played = teams.filter(pl.col("game_id").is_not_null())

    # Each side carries its OWN conference: the opponent's never counts.
    active = _active_team_ids(played.filter(pl.col("conference_id").is_in(conferences)))
    if league == "mbb":
        # ESPN's men's group keeps departed programs (Hartford 2024-2027, St.
        # Francis Brooklyn 2024), so a group team the reference does not list
        # needs ten games of its own that season (hoopR #304).
        busy = set(_active_team_ids(played))
        core = [t for t in core if t in busy]

    conf = src.sdv_conference_map(league, season)
    assert conf.schema["team_id"] == teams.schema["team_id"] == pl.Utf8
    # The SDV conference reference also lists members that neither ESPN's group
    # nor the schedule labels carry (Dayton 2024 and Texas A&M-Corpus Christi
    # 2010 have only null conference ids on the WBB schedule).
    listed = list(dict.fromkeys([*core, *conf["team_id"].drop_nulls().to_list()]))
    ids = list(dict.fromkeys([*listed, *active]))

    out = (
        teams.filter(pl.col("team_id").is_in(ids))
        .unique(subset=["team_id"], keep="first", maintain_order=True)
        .select("team_id", *_NAME_COLUMNS)
    )
    # A listed team with no game in that season's schedule (Utah State
    # 2002-03): fetch only those teams' season profiles.
    seen = set(out["team_id"].to_list())
    rows = [_profile_row(league, season, t, **kwargs) for t in listed if t not in seen]
    if rows:
        out = pl.concat([out, pl.DataFrame(rows, schema=out.schema)])
    return _with_current_names(out, league, **kwargs).join(
        conf, on="team_id", how="left", maintain_order="left", validate="1:1"
    )
