"""WBB cross-source identity crosswalks (ESPN / Fox Sports / Bart Torvik).

Port of ``wehoop/R/wbb_crosswalk.R``. ESPN is the anchor: one row per ESPN
team per season, joined to Fox Sports (by normalized full mascot name, via a
curated alias bridge) and Bart Torvik (by normalized school/location name,
via a second curated alias pass). Fox game ids and the Yahoo team / game ids
are opt-in (``fox=True`` / ``yahoo=True``).

The two alias tables below are **transcribed verbatim from the R source** —
they are data, not logic. Do not re-derive or "fix" entries; a divergence here
silently changes which teams match.

Public surface:

* :func:`wbb_team_crosswalk` -- ESPN x Fox x Torvik team-id crosswalk.
* :func:`wbb_schedule_crosswalk` -- ESPN x Torvik game-id crosswalk.
* :func:`wbb_player_crosswalk` -- ESPN x Fox player-id crosswalk.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import polars as pl

if TYPE_CHECKING:
    import pandas as pd

from sportsdataverse._common_crosswalk_basketball import (
    assemble_player_espn_fox,
    normalize_college_team,
    normalize_team,
    pair_key,
    str_id,
)
from sportsdataverse._crosswalk_basketball_fox_yahoo import with_fox_games, with_yahoo_games, with_yahoo_teams
from sportsdataverse._crosswalk_basketball_torvik import check_bart_games
from sportsdataverse._crosswalk_basketball_sources import (
    bart_super_sked,
    espn_scoreboard_games,
    drop_unconfirmed_fox_sections,
    espn_team_directory,
    fox_season_teams,
    next_season_movers,
    require_source,
    torvik_teams,
)

__all__ = [
    "wbb_team_crosswalk",
    "wbb_schedule_crosswalk",
    "wbb_player_crosswalk",
]

# ---------------------------------------------------------------------------
# Torvik -> ESPN location alias table (VERBATIM from wehoop .wbb_bart_alias).
# Maps a Torvik `team` name to the matching ESPN `team` (location/school).
# Applied BEFORE normalizing so the resulting keys align.
# ---------------------------------------------------------------------------
BART_ALIAS: dict[str, str] = {
    "Connecticut": "UConn",
    "Mississippi": "Ole Miss",
    "N.C. State": "NC State",
    "Appalachian St.": "App State",
    "Southeastern Louisiana": "SE Louisiana",
    "Albany": "UAlbany",
    "Illinois Chicago": "UIC",
    "Hawaii": "Hawai'i",
    "Penn": "Pennsylvania",
    "St. Thomas": "St. Thomas-Minnesota",
    "Tennessee Martin": "UT Martin",
    "Louisiana Monroe": "UL Monroe",
    "Nebraska Omaha": "Omaha",
    "Sam Houston St.": "Sam Houston",
    "Nicholls St.": "Nicholls",
    "Cal Baptist": "California Baptist",
    "Texas A&M Corpus Chris": "Texas A&M-Corpus Christi",
    "IU Indy": "IU Indianapolis",
    "Grambling St.": "Grambling",
    "Loyola MD": "Loyola Maryland",
    "McNeese St.": "McNeese",
    "Seattle": "Seattle U",
    "Miami FL": "Miami",
    "UMKC": "Kansas City",
    "FIU": "Florida International",
    "LIU": "Long Island University",
    "USC Upstate": "South Carolina Upstate",
}

# ---------------------------------------------------------------------------
# Fox display_name -> ESPN display_name alias table (VERBATIM from wehoop
# .wbb_fox_display_alias). Both sides are already normalized keys.
# ---------------------------------------------------------------------------
FOX_DISPLAY_ALIAS: dict[str, str] = {
    # Fox keeps "State" / drops university suffixes differently
    "american eagles": "american university eagles",
    "appalachian state mountaineers": "app state mountaineers",
    "central connecticut state blue devils": "central connecticut blue devils",
    "delaware fightin blue hens": "delaware blue hens",
    "east tennessee state buccaneers": "east tennessee state bucs",
    "fdu knights": "fairleigh dickinson knights",
    "grambling state lady tigers": "grambling lady tigers",
    "iu indy jaguars": "iu indianapolis jaguars",
    "jackson state tigers": "jackson state lady tigers",
    "liu sharks": "long island university sharks",
    "louisiana monroe warhawks": "ul monroe warhawks",
    "mcneese cowgirls": "mcneese cowgirls",
    "nicholls state colonels": "nicholls colonels",
    # Fox "Southeastern Louisiana" vs ESPN "SE Louisiana"
    "southeastern louisiana lady lions": "se louisiana lady lions",
    "seattle redhawks": "seattle u redhawks",
    "siu edwardsville cougars": "siu edwardsville cougars",
    "southern university jaguars": "southern jaguars",
    "st thomas tommies": "st thomas minnesota tommies",
    "tennessee martin skyhawks": "ut martin skyhawks",
    "tennessee state tigers": "tennessee state lady tigers",
    "uconn huskies": "uconn huskies",
    "uic flames": "uic flames",
    "university at albany great danes": "ualbany great danes",
    "umass minutewomen": "massachusetts minutewomen",
    "usc upstate spartans": "south carolina upstate spartans",
    # Fox "Miami (Fl)" vs ESPN "Miami"
    "miami fl hurricanes": "miami hurricanes",
    # Fox "Penn" vs ESPN "Pennsylvania"
    "penn quakers": "pennsylvania quakers",
    # Fox "St. Francis (Pa)" vs ESPN "Saint Francis"
    "st francis pa red flash": "saint francis red flash",
}

TEAM_COLUMNS = [
    "season",
    "espn_team_id",
    "espn_abbreviation",
    "espn_display_name",
    "espn_short_name",
    "espn_location",
    "espn_mascot",
    "espn_conference",
    "fox_team_id",
    "fox_team_name",
    "fox_section",
    "bart_team",
    "bart_conf",
    "yahoo_team_id",
    "yahoo_team_name",
    "fox_match_confidence",
    "bart_match_confidence",
    "match_method",
]

SCHEDULE_COLUMNS = [
    "season",
    "game_date",
    "home_espn_team_id",
    "away_espn_team_id",
    "espn_game_id",
    "bart_muid",
    "bart_team1",
    "bart_team2",
    "bart_winner",
    "fox_game_id",
    "yahoo_game_id",
    "match_method",
    "match_confidence",
]


def _apply_bart_alias(values: list[str | None]) -> list[str | None]:
    """Apply :data:`BART_ALIAS` to Torvik team names (pass-through on a miss)."""
    return [BART_ALIAS.get(v, v) if v is not None else v for v in values]


def _apply_fox_alias(values: list[str]) -> list[str]:
    """Apply :data:`FOX_DISPLAY_ALIAS` to normalized Fox keys (pass-through)."""
    return [FOX_DISPLAY_ALIAS.get(v, v) for v in values]


def _bart_keys(values: list[str | None]) -> list[str]:
    return [normalize_college_team(v) for v in _apply_bart_alias(values)]


def _fox_team_candidates(fox: pl.DataFrame | None) -> pl.DataFrame:
    """Resolve aliases before retaining the first provider row for each school."""
    if fox is None or fox.is_empty():
        return pl.DataFrame(
            schema={"fox_team_id": pl.Utf8, "fox_team_name": pl.Utf8, "fox_section": pl.Utf8, "fox_key": pl.Utf8}
        )
    keys = _apply_fox_alias([normalize_team(v) for v in fox["fox_team_name"].to_list()])
    return (
        fox.select(
            str_id(fox, "fox_team_id"),
            pl.col("fox_team_name").cast(pl.Utf8),
            pl.col("fox_section").cast(pl.Utf8),
        )
        .with_columns(pl.Series("fox_key", keys, dtype=pl.Utf8))
        .unique(subset=["fox_key"], keep="first", maintain_order=True)
    )


def _bart_team_candidates(bart: pl.DataFrame | None) -> pl.DataFrame:
    """Keep the first Torvik spelling and conference for each normalized school."""
    if bart is None or bart.is_empty():
        return pl.DataFrame(schema={"bart_team": pl.Utf8, "bart_conf": pl.Utf8, "bart_key": pl.Utf8})
    return (
        bart.select(
            pl.col("team").cast(pl.Utf8).alias("bart_team"),
            pl.col("conf").cast(pl.Utf8).alias("bart_conf"),
        )
        .with_columns(pl.Series("bart_key", _bart_keys(bart["team"].to_list()), dtype=pl.Utf8))
        .unique(subset=["bart_key"], keep="first", maintain_order=True)
    )


def _assemble_team_crosswalk(
    espn: pl.DataFrame,
    fox: pl.DataFrame | None,
    bart: pl.DataFrame | None,
    season: int,
) -> pl.DataFrame:
    """Pure assembler behind :func:`wbb_team_crosswalk` (no network).

    Port of ``.bb_assemble_team_crosswalk_wbb``.

    Args:
        espn: ESPN team directory with ``team_id``, ``abbreviation``,
            ``display_name``, ``short_name``, ``team``, ``mascot`` and
            (optionally) ``conference_name``.
        fox: Fox directory with ``fox_team_id``, ``fox_team_name``,
            ``fox_section``; may be ``None`` or empty.
        bart: Torvik ratings with ``team`` and ``conf``; may be ``None``/empty.
        season: Season stamp.

    Returns:
        ``pl.DataFrame`` with :data:`TEAM_COLUMNS`.
    """
    espn = espn.unique(subset=["team_id"], keep="first", maintain_order=True)
    espn2 = espn.select(
        pl.col("team_id").cast(pl.Int32).alias("espn_team_id"),
        pl.col("abbreviation").cast(pl.Utf8).alias("espn_abbreviation"),
        pl.col("display_name").cast(pl.Utf8).alias("espn_display_name"),
        pl.col("short_name").cast(pl.Utf8).alias("espn_short_name"),
        pl.col("team").cast(pl.Utf8).alias("espn_location"),
        pl.col("mascot").cast(pl.Utf8).alias("espn_mascot"),
        (
            pl.col("conference_name").cast(pl.Utf8)
            if "conference_name" in espn.columns
            else pl.lit(None, dtype=pl.Utf8)
        ).alias("espn_conference"),
    ).with_columns(
        pl.Series("fox_key", [normalize_team(v) for v in espn["display_name"].to_list()], dtype=pl.Utf8),
        pl.Series("bart_key", [normalize_college_team(v) for v in espn["team"].to_list()], dtype=pl.Utf8),
    )

    return (
        espn2.join(_fox_team_candidates(fox), on="fox_key", how="left", maintain_order="left")
        .join(_bart_team_candidates(bart), on="bart_key", how="left", maintain_order="left")
        .with_columns(
            pl.lit(season, dtype=pl.Int32).alias("season"),
            pl.lit(None, dtype=pl.Utf8).alias("yahoo_team_id"),
            pl.lit(None, dtype=pl.Utf8).alias("yahoo_team_name"),
            pl.when(pl.col("fox_team_id").is_not_null())
            .then(pl.lit(1.0))
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("fox_match_confidence"),
            pl.when(pl.col("bart_team").is_not_null())
            .then(pl.lit(1.0))
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("bart_match_confidence"),
            pl.when(pl.col("fox_team_id").is_not_null() & pl.col("bart_team").is_not_null())
            .then(pl.lit("fox+bart"))
            .when(pl.col("fox_team_id").is_not_null())
            .then(pl.lit("fox_only"))
            .when(pl.col("bart_team").is_not_null())
            .then(pl.lit("bart_only"))
            .otherwise(pl.lit("espn_only"))
            .alias("match_method"),
        )
        .select(TEAM_COLUMNS)
    )


def _assemble_schedule_crosswalk(
    espn_games: pl.DataFrame,
    bart_games: pl.DataFrame,
    team_xwalk: pl.DataFrame,
    season: int,
) -> pl.DataFrame:
    """Pure assembler behind :func:`wbb_schedule_crosswalk` (no network).

    Port of ``.bb_assemble_schedule_crosswalk_wbb``. Torvik rows whose team
    names cannot be resolved to ESPN ids are KEPT (as ``bart_only``) rather
    than dropped -- the WBB variant differs from MBB here.

    Args:
        espn_games: ``espn_game_id``, ``game_date``, ``home_espn_team_id``,
            ``away_espn_team_id``.
        bart_games: ``muid``, ``game_date``, ``team1``, ``team2``, ``winner``.
        team_xwalk: Output of :func:`_assemble_team_crosswalk`.
        season: Season stamp.

    Returns:
        ``pl.DataFrame`` with :data:`SCHEDULE_COLUMNS`.
    """
    # Caller-supplied crosswalks can cover several years. A historical
    # provider alias must never win setdefault ahead of this season's row.
    if "season" in team_xwalk.columns:
        team_xwalk = team_xwalk.filter(pl.col("season").cast(pl.Int64, strict=False) == season)
    lookup = team_xwalk.filter(pl.col("bart_team").is_not_null())
    resolve: dict[str, int] = {}
    for key, tid in zip(_bart_keys(lookup["bart_team"].to_list()), lookup["espn_team_id"].to_list(), strict=True):
        resolve.setdefault(key, tid)

    espn2 = espn_games.select(
        pl.col("game_date"),
        pl.col("home_espn_team_id").cast(pl.Int32),
        pl.col("away_espn_team_id").cast(pl.Int32),
        str_id(espn_games, "espn_game_id"),
    ).with_columns(
        pl.Series(
            "pair_key",
            [
                pair_key(h, a)
                for h, a in zip(
                    espn_games["home_espn_team_id"].to_list(), espn_games["away_espn_team_id"].to_list(), strict=True
                )
            ],
            dtype=pl.Utf8,
        )
    )
    espn2 = espn2.unique(subset=["espn_game_id"], keep="first", maintain_order=True)

    t1 = [resolve.get(k) for k in _bart_keys(bart_games["team1"].to_list())]
    t2 = [resolve.get(k) for k in _bart_keys(bart_games["team2"].to_list())]
    bart2 = bart_games.select(
        pl.col("game_date"),
        str_id(bart_games, "muid").alias("bart_muid"),
        pl.col("team1").cast(pl.Utf8).alias("bart_team1"),
        pl.col("team2").cast(pl.Utf8).alias("bart_team2"),
        pl.col("winner").cast(pl.Utf8).alias("bart_winner"),
    ).with_columns(pl.Series("pair_key", [pair_key(a, b) for a, b in zip(t1, t2, strict=True)], dtype=pl.Utf8))
    bart2 = bart2.unique(subset=["bart_muid"], keep="first", maintain_order=True)

    return (
        espn2.join(
            bart2,
            on=["game_date", "pair_key"],
            how="full",
            coalesce=True,
            maintain_order="left_right",
        )
        .with_columns(
            pl.lit(season, dtype=pl.Int32).alias("season"),
            pl.lit(None, dtype=pl.Utf8).alias("fox_game_id"),
            pl.lit(None, dtype=pl.Utf8).alias("yahoo_game_id"),
            pl.when(pl.col("espn_game_id").is_not_null() & pl.col("bart_muid").is_not_null())
            .then(pl.lit("both"))
            .when(pl.col("espn_game_id").is_not_null())
            .then(pl.lit("espn_only"))
            .otherwise(pl.lit("bart_only"))
            .alias("match_method"),
        )
        .with_columns(
            pl.when(pl.col("match_method") == "both")
            .then(pl.lit(1.0))
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("match_confidence")
        )
        .select(SCHEDULE_COLUMNS)
    )


def _season_team_matches(
    season: int, fox: pl.DataFrame | None, bart: pl.DataFrame | None, kwargs: dict[str, Any]
) -> pl.DataFrame:
    """Fetch missing directories only. Explicit empty frames disable their respective source."""
    espn = espn_team_directory("wbb", season=season, **kwargs)
    if fox is None:
        fox = require_source(f"fox_season_teams('wbb', {season})", lambda: fox_season_teams("wbb", season, **kwargs))
    if bart is None:
        # torvik_teams imports the provider itself, so a missing/broken
        # bart_wbb module surfaces as CrosswalkSourceError, and a caller who
        # supplied `bart` never pays for (or trips over) the import at all.
        bart = require_source(f"bart_wbb_ratings(year={season})", lambda: torvik_teams("wbb", season, **kwargs))
    out = _assemble_team_crosswalk(espn, fox, bart, season)
    if out["fox_section"].is_not_null().any():
        out = drop_unconfirmed_fox_sections(out, next_season_movers("wbb", season))
    return out


def wbb_team_crosswalk(
    season: int | None = None,
    *,
    fox: pl.DataFrame | None = None,
    bart: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
    strict: bool = False,
    yahoo: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Build the WBB cross-source team crosswalk (ESPN / Fox / Torvik / Yahoo).

    One row per ESPN team, keyed on ``espn_team_id``. Fox is joined on the
    normalized full mascot name (with the curated :data:`FOX_DISPLAY_ALIAS`
    bridge); Torvik on the normalized school name after the
    :data:`BART_ALIAS` pass. Yahoo is opt-in (``yahoo=True``).

    Args:
        season: Season year (e.g. ``2026``). Defaults to the most recent WBB
            season.
        fox: Pre-fetched frame with ``fox_team_id`` / ``fox_team_name`` /
            ``fox_section``. ``None`` fetches *season*'s conference standings
            live (:func:`~sportsdataverse._crosswalk_basketball_sources.fox_season_teams`);
            Fox has none before 2018-19, so earlier seasons get null ``fox_*``.
            Pass an empty frame to skip Fox entirely.
        bart: Pre-fetched ``bart_wbb_ratings()`` frame. ``None`` fetches live;
            women's Torvik starts in 2021, so earlier seasons get null ``bart_*``.
        return_as_pandas: Return pandas instead of polars.
        strict: Accepted for parity with the schedule and player crosswalks,
            which forward it; the team build has no per-item fetch loop to
            relax, so every source failure raises.
        yahoo: Fill ``yahoo_team_id`` / ``yahoo_team_name`` from Yahoo's
            Division I listing (one call), joined on the full name, then the
            school, then the nickname. A failed Yahoo fetch logs a warning and
            leaves them null; Yahoo teams no ESPN team took are logged.
        **kwargs: Forwarded to the underlying HTTP calls.

    Returns:
        ``pl.DataFrame`` (or pandas), one row per ESPN team, with
        :data:`TEAM_COLUMNS`.

    Note:
        Every source is read AS OF *season*. ``espn_conference`` is the
        conference the team was in that season under that season's name, from
        the SDV reference release (``wbb_groups``; see
        :func:`~sportsdataverse._crosswalk_basketball_sources.sdv_conference_map`).
        The rows are that season's Division I members: ESPN's Division I group
        for the season, the reference's teams, and any team whose own side of
        at least ten games in the season's schedule carries a Division I
        conference id (see
        :func:`~sportsdataverse._crosswalk_basketball_sources.espn_team_directory`).
        Names are ESPN's current ones for teams it still lists, else the
        season's.
        ``fox_section`` is that season's Fox conference, nulled where Fox lists
        the team under the conference it moved to the next season (see
        :func:`~sportsdataverse._crosswalk_basketball_sources.drop_unconfirmed_fox_sections`).

    Raises:
        CrosswalkSourceError: A source that was not passed in pre-fetched could
            not be produced: Fox or Torvik failed, or returned no teams for a
            season they cover, or the conference reference, ESPN's Division I
            index or the published schedule for *season* could not be read (the
            newest season's schedule appears in October). Building on a missing source would emit a well-formed
            crosswalk whose columns are silently all-null, so it fails here
            instead. Pass an explicit empty frame (``fox=pl.DataFrame()``) to
            opt Fox or Torvik out.

    Example:
        Quick start::

            from sportsdataverse.wbb import wbb_team_crosswalk
            df = wbb_team_crosswalk(season=2026)
            print(df.shape)

        Skip Fox::

            import polars as pl
            df = wbb_team_crosswalk(season=2026, fox=pl.DataFrame())

        Pipeline next step (one line)::

            df.filter(pl.col("match_method") == "fox+bart").head()

        See Also:
            * `wehoop`_ -- R sister package this ports
            * `Bart Torvik`_ -- women's T-Rank source

        .. _wehoop: https://wehoop.sportsdataverse.org
        .. _Bart Torvik: https://barttorvik.com/ncaaw
    """
    from sportsdataverse.wbb.wbb_schedule import most_recent_wbb_season

    season = int(season) if season is not None else most_recent_wbb_season()
    out = _season_team_matches(season, fox, bart, kwargs)
    if yahoo:
        out = with_yahoo_teams("wbb", out, **kwargs)
    return out.to_pandas() if return_as_pandas else out


def wbb_schedule_crosswalk(
    season: int | None = None,
    *,
    return_as_pandas: bool = False,
    strict: bool = False,
    fox: bool = False,
    yahoo: bool = False,
    bart: pl.DataFrame | None = None,
    bart_games: pl.DataFrame | None = None,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Build the WBB cross-source schedule crosswalk (ESPN / Torvik / Fox / Yahoo).

    One row per game. Dates are reduced to the Eastern-Time game date before
    joining and Torvik's unordered ``team1``/``team2`` join through a sorted
    ESPN team-pair key, so home/away is taken from the ESPN side only. Torvik
    games whose teams cannot be resolved to ESPN ids survive as ``bart_only``.

    Args:
        season: Season year (e.g. ``2026``). Defaults to the most recent WBB
            season.
        return_as_pandas: Return pandas instead of polars.
        strict: Raise on the first failed per-date ESPN scoreboard fetch (a 404 is still
            skipped) instead of skipping isolated failures. Default ``False`` matches the R
            producers; a provider whose every item failed raises either way. An item
            the host *answered* -- including a 404 -- counts as answered.
        fox: Fill ``fox_game_id`` from Fox's Division I scoreboard, one Fox call
            per game date. A Fox game matches the row on the same US-Eastern
            date holding every Fox team that resolves to ESPN (by name, through
            :data:`FOX_DISPLAY_ALIAS`), in either home/away order. A failed Fox
            fetch logs a warning and leaves the column null.
        yahoo: Fill ``yahoo_game_id`` = ``ncaaw.g.{YYYYMMDD ET}{home Yahoo id, 4
            digits}``, checked against the ids Yahoo lists for the season's
            dates so a neutral-site game takes Yahoo's home side and a game
            Yahoo does not list (a non-Division-I home team) stays null. A
            failed Yahoo fetch logs a warning; without the team listing the ids
            stay null, without the id list the unverified home-side id is kept.
        bart: Pre-fetched Torvik ``team`` / ``conf`` frame for the team
            crosswalk this joins through (see :func:`wbb_team_crosswalk`).
            ``None`` fetches it live.
        bart_games: Pre-parsed Torvik super schedule (the
            :func:`~sportsdataverse._crosswalk_basketball_sources.bart_super_sked`
            frame). ``None`` fetches it live. barttorvik.com answers 403 to
            datacenter IPs, so a producer there passes both from a snapshot.
        **kwargs: Forwarded to the underlying HTTP calls.

    Returns:
        ``pl.DataFrame`` (or pandas) with :data:`SCHEDULE_COLUMNS`.

    Raises:
        CrosswalkSourceError: The per-date ESPN scoreboard failed every
            per-item fetch and answered none -- the signature of an unreachable
            or rate-limited host -- or, with ``strict``, any one fetch failed.
            Isolated failures are skipped and logged as a warning.
        ValueError: ``bart_games`` is missing a column, its ``game_date`` is not
            ``Date``, or it holds another season (a stale snapshot).

    Example:
        Quick start::

            from sportsdataverse.wbb import wbb_schedule_crosswalk
            df = wbb_schedule_crosswalk(season=2026)
            print(df["match_method"].value_counts())

        Pipeline next step (one line)::

            df.filter(pl.col("match_method") == "both").select("espn_game_id", "bart_muid").head()

        See Also:
            * `wehoop`_ -- R sister package this ports

        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    from sportsdataverse.wbb.wbb_schedule import most_recent_wbb_season

    season = int(season) if season is not None else most_recent_wbb_season()
    # An empty Fox frame skips the ~60 s enumeration: only espn_team_id and
    # bart_team are needed here (mirrors the R builder's `.empty_fox`).
    team_xwalk = wbb_team_crosswalk(season=season, fox=pl.DataFrame(), bart=bart, strict=strict, yahoo=yahoo, **kwargs)
    bart_games = (
        bart_super_sked("wbb", season, **kwargs) if bart_games is None else check_bart_games(bart_games, season)
    )
    dates = sorted({d for d in bart_games["game_date"].to_list() if d is not None})
    espn_games = espn_scoreboard_games("wbb", dates, strict=strict, **kwargs)
    out = _assemble_schedule_crosswalk(espn_games, bart_games, team_xwalk, season)
    if fox:
        out = with_fox_games("wbb", out, team_xwalk, alias=FOX_DISPLAY_ALIAS, **kwargs)
    if yahoo:
        out = with_yahoo_games("wbb", season, out, team_xwalk, **kwargs)
    return out.to_pandas() if return_as_pandas else out


def wbb_player_crosswalk(
    season: int | None = None,
    min_confidence: float = 0.92,
    *,
    return_as_pandas: bool = False,
    strict: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Build the WBB cross-source player crosswalk (ESPN / Fox).

    One row per ESPN athlete per team. Fox is matched by normalized name
    within each team block -- exact first, then Jaro-Winkler at or above
    ``min_confidence`` with a jersey tiebreak. Torvik has no per-player table
    for WBB, so it is not joined; Yahoo columns are null placeholders.

    Args:
        season: Season year (e.g. ``2026``). Defaults to the most recent WBB
            season.
        min_confidence: Jaro-Winkler floor for fuzzy matches (R default 0.92).
        return_as_pandas: Return pandas instead of polars.
        strict: Raise on the first failed per-team ESPN or Fox roster fetch (a 404 is still
            skipped) instead of skipping isolated failures. Default ``False`` matches the R
            producers; a provider whose every item failed raises either way. An item
            the host *answered* -- including a 404 -- counts as answered.
        **kwargs: Forwarded to the underlying HTTP calls.

    Returns:
        ``pl.DataFrame`` (or pandas), one row per ESPN athlete, 17 columns
        ending in ``match_method`` / ``match_confidence`` / ``match_keys``.

    Raises:
        CrosswalkSourceError: The per-team ESPN or Fox rosters failed every
            per-item fetch and answered none -- the signature of an unreachable
            or rate-limited host -- or, with ``strict``, any one fetch failed.
            Isolated failures are skipped and logged as a warning.

    Example:
        Quick start::

            from sportsdataverse.wbb import wbb_player_crosswalk
            df = wbb_player_crosswalk(season=2026)
            print(df["match_method"].value_counts())

        Tighten the fuzzy floor::

            strict = wbb_player_crosswalk(season=2026, min_confidence=0.97)

        Pipeline next step (one line)::

            df.filter(pl.col("match_method") == "fuzzy_jw").head()

        See Also:
            * `wehoop`_ -- R sister package this ports

        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    from sportsdataverse._crosswalk_basketball_sources import FetchTally, espn_rosters, fox_rosters
    from sportsdataverse.wbb.wbb_schedule import most_recent_wbb_season

    season = int(season) if season is not None else most_recent_wbb_season()
    # Only the ESPN / Fox team ids are read, so skip Torvik (403s datacenter IPs).
    team_xwalk = wbb_team_crosswalk(season=season, bart=pl.DataFrame(), strict=strict, **kwargs)
    frames: list[pl.DataFrame] = []
    espn_tally = FetchTally("espn_wbb_team_roster", strict=strict)
    fox_tally = FetchTally("fox_wbb_team_roster", strict=strict)
    for row in team_xwalk.iter_rows(named=True):
        espn = espn_rosters("wbb", row["espn_team_id"], row["espn_abbreviation"], season, tally=espn_tally, **kwargs)
        if espn.height == 0:
            continue
        fox = fox_rosters("wbb", row["espn_team_id"], row["fox_team_id"], tally=fox_tally, **kwargs)
        frames.append(assemble_player_espn_fox(espn, fox, season, min_confidence))
    espn_tally.finish()
    fox_tally.finish()
    out = (
        pl.concat(frames, how="diagonal_relaxed")
        if frames
        else assemble_player_espn_fox(
            pl.DataFrame(
                schema={
                    "espn_team_id": pl.Int32,
                    "team_abbreviation": pl.Utf8,
                    "espn_athlete_id": pl.Utf8,
                    "espn_full_name": pl.Utf8,
                    "espn_jersey": pl.Utf8,
                    "espn_position": pl.Utf8,
                }
            ),
            pl.DataFrame(),
            season,
        )
    )
    return out.to_pandas() if return_as_pandas else out
