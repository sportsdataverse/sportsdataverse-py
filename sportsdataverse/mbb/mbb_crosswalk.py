"""MBB cross-source identity crosswalks (ESPN / Fox / Bart Torvik / KenPom).

Port of ``hoopR/R/mbb_crosswalk.R``. ESPN is the anchor: one row per ESPN team
per season, joined to Fox Sports (normalized full mascot name via a curated
alias bridge), Bart Torvik and KenPom (each on the normalized school/location
name after its own curated alias pass). Fox game ids and the Yahoo
team / game ids are opt-in (``fox=True`` / ``yahoo=True``).

The three alias tables below are **transcribed verbatim from the R source** --
they are data, not logic. Do not re-derive or "fix" entries.

Public surface:

* :func:`mbb_team_crosswalk` -- ESPN x Fox x Torvik x KenPom team crosswalk.
* :func:`mbb_schedule_crosswalk` -- ESPN x Torvik game-id crosswalk.
* :func:`mbb_player_crosswalk` -- ESPN x Fox player-id crosswalk.
"""

from __future__ import annotations

import io
import logging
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
from sportsdataverse.mbb.mbb_ncaa_team_ids import _league_data_bytes

logger = logging.getLogger(__name__)

__all__ = [
    "mbb_team_crosswalk",
    "mbb_schedule_crosswalk",
    "mbb_player_crosswalk",
]

# ---------------------------------------------------------------------------
# Torvik -> ESPN location alias table (VERBATIM from hoopR .mbb_bart_alias).
# No "St. Thomas" entry: ESPN now lists team 2900 as plain "St. Thomas", the
# name Torvik and KenPom already use.
# ---------------------------------------------------------------------------
BART_ALIAS: dict[str, str] = {
    "Mississippi": "Ole Miss",
    "Connecticut": "UConn",
    "McNeese St.": "McNeese",
    "N.C. State": "NC State",
    "Nebraska Omaha": "Omaha",
    "Texas A&M Corpus Chris": "Texas A&M-Corpus Christi",
    "Seattle": "Seattle U",
    "Nicholls St.": "Nicholls",
    "Sam Houston St.": "Sam Houston",
    "Cal Baptist": "California Baptist",
    "Appalachian St.": "App State",
    "Miami FL": "Miami",
    "Illinois Chicago": "UIC",
    "Southeastern Louisiana": "SE Louisiana",
    "UMKC": "Kansas City",
    "Hawaii": "Hawai'i",
    "FIU": "Florida International",
    "Albany": "UAlbany",
    "LIU": "Long Island University",
    "Tennessee Martin": "UT Martin",
    "Penn": "Pennsylvania",
    "IU Indy": "IU Indianapolis",
    "Loyola MD": "Loyola Maryland",
    "Grambling St.": "Grambling",
    "USC Upstate": "South Carolina Upstate",
    "Louisiana Monroe": "UL Monroe",
    # From hoopR's data-raw/dict_hoopR.csv: names its Trank (and older KenPom)
    # column uses for teams ESPN now lists under another location.
    "College of Charleston": "Charleston",
    "Detroit": "Detroit Mercy",
    "Houston Baptist": "Houston Christian",
    "IUPUI": "IU Indianapolis",
    "LIU Brooklyn": "Long Island University",
    "Louisiana Lafayette": "Louisiana",
    "North Carolina St.": "NC State",
    "Fort Wayne": "Purdue Fort Wayne",
    "Texas A&M-Commerce": "East Texas A&M",
    "Dixie St.": "Utah Tech",
    "New Orleans": "LSU New Orleans",
}

# ---------------------------------------------------------------------------
# KenPom -> ESPN location alias table (VERBATIM from hoopR .mbb_kp_alias).
# Every Torvik alias also applies to KenPom (same terse style); the last four
# handle KenPom-specific divergences.
# ---------------------------------------------------------------------------
KP_ALIAS: dict[str, str] = {
    # shared with Torvik
    "Mississippi": "Ole Miss",
    "Connecticut": "UConn",
    "McNeese St.": "McNeese",
    "N.C. State": "NC State",
    "Nebraska Omaha": "Omaha",
    "Texas A&M Corpus Chris": "Texas A&M-Corpus Christi",
    "Seattle": "Seattle U",
    "Nicholls St.": "Nicholls",
    "Sam Houston St.": "Sam Houston",
    "Cal Baptist": "California Baptist",
    "Appalachian St.": "App State",
    "Miami FL": "Miami",
    "Illinois Chicago": "UIC",
    "Southeastern Louisiana": "SE Louisiana",
    "UMKC": "Kansas City",
    "Hawaii": "Hawai'i",
    "FIU": "Florida International",
    "Albany": "UAlbany",
    "LIU": "Long Island University",
    "Tennessee Martin": "UT Martin",
    "Penn": "Pennsylvania",
    "IU Indy": "IU Indianapolis",
    "Loyola MD": "Loyola Maryland",
    "Grambling St.": "Grambling",
    "USC Upstate": "South Carolina Upstate",
    "Louisiana Monroe": "UL Monroe",
    # From hoopR's data-raw/dict_hoopR.csv: names its Trank (and older KenPom)
    # column uses for teams ESPN now lists under another location.
    "College of Charleston": "Charleston",
    "Detroit": "Detroit Mercy",
    "Houston Baptist": "Houston Christian",
    "IUPUI": "IU Indianapolis",
    "LIU Brooklyn": "Long Island University",
    "Louisiana Lafayette": "Louisiana",
    "North Carolina St.": "NC State",
    "Fort Wayne": "Purdue Fort Wayne",
    "Texas A&M-Commerce": "East Texas A&M",
    "Dixie St.": "Utah Tech",
    "New Orleans": "LSU New Orleans",
    # KenPom-specific
    "CSUN": "Cal State Northridge",
    "SIUE": "SIU Edwardsville",
    "Southeast Missouri": "Southeast Missouri State",
    "Texas A&M Commerce": "East Texas A&M",
}

# ---------------------------------------------------------------------------
# Fox display_name -> ESPN display_name alias table (VERBATIM from hoopR
# .mbb_fox_display_alias). Both sides are already normalized keys. No
# "st thomas tommies" entry: Fox's "St. Thomas Tommies" already matches ESPN.
# ---------------------------------------------------------------------------
FOX_DISPLAY_ALIAS: dict[str, str] = {
    # Fox drops "University", uses shortened or alternative forms
    "american eagles": "american university eagles",
    "appalachian state mountaineers": "app state mountaineers",
    "central connecticut state blue devils": "central connecticut blue devils",
    "delaware fightin blue hens": "delaware blue hens",
    "fdu knights": "fairleigh dickinson knights",
    "grambling state tigers": "grambling tigers",
    "iu indy jaguars": "iu indianapolis jaguars",
    "liu sharks": "long island university sharks",
    "louisiana monroe warhawks": "ul monroe warhawks",
    "miami fl hurricanes": "miami hurricanes",
    "nicholls state colonels": "nicholls colonels",
    "penn quakers": "pennsylvania quakers",
    "queens university royals": "queens university royals",
    "seattle redhawks": "seattle u redhawks",
    "southeastern louisiana lions": "se louisiana lions",
    "southern indiana screaming eagles": "southern indiana screaming eagles",
    "southern university jaguars": "southern jaguars",
    "st francis pa red flash": "saint francis red flash",
    "tennessee martin skyhawks": "ut martin skyhawks",
    "uconn huskies": "uconn huskies",
    "uic flames": "uic flames",
    "umass minutemen": "massachusetts minutemen",
    "unlv runnin rebels": "unlv rebels",
    "university at albany great danes": "ualbany great danes",
    "usc upstate spartans": "south carolina upstate spartans",
    "utah runnin utes": "utah utes",
    "lindenwood lions": "lindenwood lions",
}

# Name columns joined from the bundled ``mbb_team_names.csv`` (see
# :func:`_team_names`), in hoopR's order.
NAME_COLUMNS = [
    "ncaa_team",
    "espn_pbp_name",
    "warren_nolan_team",
    "team_247",
    "sref_slug",
    "sref_team",
]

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
    "kp_team",
    "kp_conf",
    *NAME_COLUMNS,
    "yahoo_team_id",
    "yahoo_team_name",
    "fox_match_confidence",
    "bart_match_confidence",
    "kp_match_confidence",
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
    "kp_game_id",
    "fox_game_id",
    "yahoo_game_id",
    "match_method",
    "match_confidence",
]


def _apply_alias(values: list[str | None], table: dict[str, str]) -> list[str | None]:
    return [table.get(v, v) if v is not None else v for v in values]


def _bart_keys(values: list[str | None]) -> list[str]:
    return [normalize_college_team(v) for v in _apply_alias(values, BART_ALIAS)]


def _kp_keys(values: list[str | None]) -> list[str]:
    return [normalize_college_team(v) for v in _apply_alias(values, KP_ALIAS)]


# ---------------------------------------------------------------------------
# Bundled KenPom team/conference directory.
#
# Provenance: hoopR's ``data-raw/kp_team_info_2027.csv`` (2002-2027), generated by that
# repo's ``data-raw/pull_team_links.R`` and shipped in hoopR itself as the
# exported ``hoopR::teams_links`` data object (``pull_team_links.R:93-94``) --
# the exact input the R producer's ``mbb_team_crosswalk()`` reads. It is the
# KenPom *directory* (school name + conference abbreviation per season), not
# ratings: no paid KenPom subscription, credential or request is involved
# here or upstream.
#
# sdv-py vendors it at ``sportsdataverse/mbb/data/kp_team_info.csv`` rather
# than reading the sibling hoopR checkout at runtime (a sibling-path read
# breaks CI on any machine without that checkout). Kept as CSV, not parquet:
# ``mbb/data/*`` is already declared in ``[tool.setuptools.package-data]`` so
# no packaging change is needed, the sibling bundled tables there are CSV, and
# a text file diffs readably when a season is appended. The cost of CSV over
# zstd parquet is ~166 KB of wheel and a single ~10 ms parse on first use
# (lazy + cached below), which is not worth an opaque binary blob.
#
# Trimmed to the three columns the crosswalk joins on (``Team`` / ``Conf`` /
# ``Year``); the four ``*.link`` columns upstream are KenPom URL fragments
# nothing here reads, and dropping them creates no duplicate rows.
#
# Refresh for a future season: re-run hoopR's ``data-raw/pull_team_links.R``
# (needs KenPom login -- a hoopR-maintainer step, not an sdv-py one), then
# from the refreshed ``data-raw/kp_team_info_<year>.csv``::
#
#     import polars as pl
#     pl.read_csv("data-raw/kp_team_info_<year>.csv").select(
#         "Team", "Conf", "Year"
#     ).write_csv("sportsdataverse/mbb/data/kp_team_info.csv")
#
# The file is append-only by season, so the diff is the new year's rows.
# ---------------------------------------------------------------------------
_KP_TEAMS_CACHE: dict[str, pl.DataFrame] = {}


def _kenpom_teams(season: int) -> pl.DataFrame:
    """Bundled KenPom ``Team`` / ``Conf`` directory rows for *season*.

    Port of the R builder's ``hoopR::teams_links`` lookup, minus its fallback:
    R substitutes the newest bundled year when *season* is outside the captured
    range (``mbb_crosswalk.R:349-354``), which stamps another season's
    conferences on this one. A season the bundle does not carry yields no rows,
    so the crosswalk's ``kp_*`` columns stay null for it.

    Args:
        season: Season year (e.g. ``2026``).

    Returns:
        ``pl.DataFrame`` with ``Team`` / ``Conf`` (both ``Utf8``); zero rows when
        the bundle has no *season*.
    """
    if "all" not in _KP_TEAMS_CACHE:
        _KP_TEAMS_CACHE["all"] = pl.read_csv(
            io.BytesIO(_league_data_bytes("mbb", "kp_team_info.csv")),
            schema_overrides={"Team": pl.Utf8, "Conf": pl.Utf8, "Year": pl.Int32},
        )
    out = _KP_TEAMS_CACHE["all"].filter(pl.col("Year") == season).select("Team", "Conf")
    if out.height == 0:
        logger.warning("bundled KenPom directory has no season %s; kp_* columns stay null", season)
    return out


# ---------------------------------------------------------------------------
# Bundled team-name table (NCAA / ESPN PBP / Warren Nolan / 247 / Sports-Reference).
#
# Provenance: hoopR's ``data-raw/mbb_team_names.csv``, built by that repo's
# ``data-raw/mbb_team_names.R`` from ``data-raw/dict_hoopR.csv`` and shipped in
# hoopR as the ``hoopR::mbb_team_names`` data object -- the table
# ``mbb_team_crosswalk()`` joins on ``espn_team_id``. Copied byte for byte;
# refresh by copying the file again after re-running that script. Empty cells
# read as null. The names are season-agnostic, as the 2023 source recorded
# them (some predate a rename).
# ---------------------------------------------------------------------------
_TEAM_NAMES_CACHE: dict[str, pl.DataFrame] = {}


def _team_names() -> pl.DataFrame:
    """Bundled ``mbb_team_names.csv``: one row per ESPN team, every column ``Utf8`` but the id.

    Returns:
        ``pl.DataFrame`` with ``espn_team_id`` (``Int32``, unique), ``kp_team`` and
        :data:`NAME_COLUMNS`; unknown names are null, never ``""``.
    """
    if "all" not in _TEAM_NAMES_CACHE:
        raw = pl.read_csv(io.BytesIO(_league_data_bytes("mbb", "mbb_team_names.csv")), infer_schema=False)
        _TEAM_NAMES_CACHE["all"] = raw.with_columns(pl.col("espn_team_id").cast(pl.Int32))
    return _TEAM_NAMES_CACHE["all"]


def _assemble_team_crosswalk(
    espn: pl.DataFrame,
    fox: pl.DataFrame | None,
    bart: pl.DataFrame | None,
    kp: pl.DataFrame | None,
    season: int,
) -> pl.DataFrame:
    """Pure assembler behind :func:`mbb_team_crosswalk` (no network).

    Port of ``.bb_assemble_team_crosswalk_mbb``. Torvik and KenPom share the
    same ESPN-side normalized key but each apply their own alias table, so the
    key is duplicated into ``ct_key_bart`` / ``ct_key_kp`` before joining.

    Args:
        espn: ESPN team directory (see the WBB assembler for the columns).
        fox: Fox directory; may be ``None``/empty.
        bart: Torvik ratings with ``team`` / ``conf``; may be ``None``/empty.
        kp: KenPom teams with ``Team`` / ``Conf``; may be ``None``/empty.
        season: Season stamp.

    Returns:
        ``pl.DataFrame`` with :data:`TEAM_COLUMNS`.
    """
    espn = espn.unique(subset=["team_id"], keep="first", maintain_order=True)
    ct_keys = [normalize_college_team(v) for v in espn["team"].to_list()]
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
        pl.Series("ct_key_bart", ct_keys, dtype=pl.Utf8),
        pl.Series("ct_key_kp", ct_keys, dtype=pl.Utf8),
    )

    if fox is None or fox.height == 0:
        fox2 = pl.DataFrame(
            schema={"fox_team_id": pl.Utf8, "fox_team_name": pl.Utf8, "fox_section": pl.Utf8, "fox_key": pl.Utf8}
        )
    else:
        keys = [FOX_DISPLAY_ALIAS.get(k, k) for k in (normalize_team(v) for v in fox["fox_team_name"].to_list())]
        fox2 = (
            fox.select(
                str_id(fox, "fox_team_id"),
                pl.col("fox_team_name").cast(pl.Utf8),
                pl.col("fox_section").cast(pl.Utf8),
            )
            .with_columns(pl.Series("fox_key", keys, dtype=pl.Utf8))
            .unique(subset=["fox_key"], keep="first", maintain_order=True)
        )

    if bart is None or bart.height == 0:
        bart2 = pl.DataFrame(schema={"bart_team": pl.Utf8, "bart_conf": pl.Utf8, "ct_key_bart": pl.Utf8})
    else:
        bart2 = (
            bart.select(
                pl.col("team").cast(pl.Utf8).alias("bart_team"),
                pl.col("conf").cast(pl.Utf8).alias("bart_conf"),
            )
            .with_columns(pl.Series("ct_key_bart", _bart_keys(bart["team"].to_list()), dtype=pl.Utf8))
            .unique(subset=["ct_key_bart"], keep="first", maintain_order=True)
        )

    if kp is None or kp.height == 0:
        kp2 = pl.DataFrame(schema={"kp_team": pl.Utf8, "kp_conf": pl.Utf8, "ct_key_kp": pl.Utf8})
    else:
        team_col = "Team" if "Team" in kp.columns else "team"
        conf_col = "Conf" if "Conf" in kp.columns else "conf"
        kp2 = (
            kp.select(
                pl.col(team_col).cast(pl.Utf8).alias("kp_team"),
                pl.col(conf_col).cast(pl.Utf8).alias("kp_conf"),
            )
            .with_columns(pl.Series("ct_key_kp", _kp_keys(kp[team_col].to_list()), dtype=pl.Utf8))
            .unique(subset=["ct_key_kp"], keep="first", maintain_order=True)
        )

    names2 = _team_names().select("espn_team_id", *NAME_COLUMNS)
    assert names2.schema["espn_team_id"] == espn2.schema["espn_team_id"]

    fox_ok = pl.col("fox_team_id").is_not_null()
    bart_ok = pl.col("bart_team").is_not_null()
    kp_ok = pl.col("kp_team").is_not_null()
    return (
        espn2.join(fox2, on="fox_key", how="left", maintain_order="left")
        .join(bart2, on="ct_key_bart", how="left", maintain_order="left")
        .join(kp2, on="ct_key_kp", how="left", maintain_order="left")
        .join(names2, on="espn_team_id", how="left", maintain_order="left")
        .with_columns(
            pl.lit(season, dtype=pl.Int32).alias("season"),
            pl.lit(None, dtype=pl.Utf8).alias("yahoo_team_id"),
            pl.lit(None, dtype=pl.Utf8).alias("yahoo_team_name"),
            pl.when(fox_ok).then(pl.lit(1.0)).otherwise(pl.lit(None, dtype=pl.Float64)).alias("fox_match_confidence"),
            pl.when(bart_ok).then(pl.lit(1.0)).otherwise(pl.lit(None, dtype=pl.Float64)).alias("bart_match_confidence"),
            pl.when(kp_ok).then(pl.lit(1.0)).otherwise(pl.lit(None, dtype=pl.Float64)).alias("kp_match_confidence"),
            pl.when(fox_ok & bart_ok & kp_ok)
            .then(pl.lit("fox+bart+kp"))
            .when(fox_ok & bart_ok)
            .then(pl.lit("fox+bart"))
            .when(fox_ok & kp_ok)
            .then(pl.lit("fox+kp"))
            .when(bart_ok & kp_ok)
            .then(pl.lit("bart+kp"))
            .when(fox_ok)
            .then(pl.lit("fox_only"))
            .when(bart_ok)
            .then(pl.lit("bart_only"))
            .when(kp_ok)
            .then(pl.lit("kp_only"))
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
    """Pure assembler behind :func:`mbb_schedule_crosswalk` (no network).

    Port of ``.bb_assemble_schedule_crosswalk_mbb``. Unlike the WBB variant,
    Torvik rows are DROPPED when either team fails to resolve to an ESPN id.

    Args:
        espn_games: ``espn_game_id``, ``game_date``, ``home_espn_team_id``,
            ``away_espn_team_id``.
        bart_games: ``muid``, ``game_date``, ``team1``, ``team2``, ``winner``.
        team_xwalk: Output of :func:`_assemble_team_crosswalk`.
        season: Season stamp.

    Returns:
        ``pl.DataFrame`` with :data:`SCHEDULE_COLUMNS`.
    """
    lookup = team_xwalk.filter(pl.col("bart_team").is_not_null())
    resolve: dict[str, int] = {}
    # Each normalized key must retain its source ESPN id, even for duplicate aliases.
    for key, tid in zip(_bart_keys(lookup["bart_team"].to_list()), lookup["espn_team_id"].to_list(), strict=True):
        resolve.setdefault(key, tid)

    espn2 = (
        espn_games.select(
            pl.col("game_date"),
            pl.col("home_espn_team_id").cast(pl.Int32),
            pl.col("away_espn_team_id").cast(pl.Int32),
            str_id(espn_games, "espn_game_id"),
        )
        .with_columns(
            pl.Series(
                "pair_key",
                [
                    pair_key(h, a)
                    for h, a in zip(
                        espn_games["home_espn_team_id"].to_list(),
                        espn_games["away_espn_team_id"].to_list(),
                        strict=True,
                    )
                ],
                dtype=pl.Utf8,
            )
        )
        .unique(subset=["espn_game_id"], keep="first", maintain_order=True)
    )

    t1 = [resolve.get(k) for k in _bart_keys(bart_games["team1"].to_list())]
    t2 = [resolve.get(k) for k in _bart_keys(bart_games["team2"].to_list())]
    keep = [a is not None and b is not None for a, b in zip(t1, t2, strict=True)]
    bart2 = (
        bart_games.select(
            pl.col("game_date"),
            str_id(bart_games, "muid").alias("bart_muid"),
            pl.col("team1").cast(pl.Utf8).alias("bart_team1"),
            pl.col("team2").cast(pl.Utf8).alias("bart_team2"),
            pl.col("winner").cast(pl.Utf8).alias("bart_winner"),
        )
        .with_columns(pl.Series("pair_key", [pair_key(a, b) for a, b in zip(t1, t2, strict=True)], dtype=pl.Utf8))
        .filter(pl.Series(keep, dtype=pl.Boolean))
        .unique(subset=["bart_muid"], keep="first", maintain_order=True)
    )

    return (
        espn2.join(bart2, on=["game_date", "pair_key"], how="full", coalesce=True, maintain_order="left_right")
        .with_columns(
            pl.lit(season, dtype=pl.Int32).alias("season"),
            pl.lit(None, dtype=pl.Utf8).alias("kp_game_id"),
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


def mbb_team_crosswalk(
    season: int | None = None,
    *,
    fox: pl.DataFrame | None = None,
    bart: pl.DataFrame | None = None,
    kenpom: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
    strict: bool = False,
    yahoo: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Build the MBB cross-source team crosswalk (ESPN / Fox / Torvik / KenPom / Yahoo).

    One row per ESPN team, keyed on ``espn_team_id``. Fox joins on the
    normalized mascot name via :data:`FOX_DISPLAY_ALIAS`; Torvik and KenPom
    each join on the normalized school name after :data:`BART_ALIAS` /
    :data:`KP_ALIAS`. The NCAA, ESPN play-by-play, Warren Nolan, 247Sports and
    Sports-Reference names (:data:`NAME_COLUMNS`) come from the bundled
    ``mbb_team_names.csv`` (hoopR's ``mbb_team_names``), joined on
    ``espn_team_id``.

    Args:
        season: Season year (e.g. ``2026``). Defaults to the most recent MBB
            season.
        fox: Pre-fetched frame with ``fox_team_id`` / ``fox_team_name`` /
            ``fox_section``. ``None`` fetches *season*'s conference standings
            live (:func:`~sportsdataverse._crosswalk_basketball_sources.fox_season_teams`);
            Fox has none before 2017-18, so earlier seasons get null ``fox_*``.
            Pass an empty frame to skip Fox.
        bart: Pre-fetched ``torvik_ratings()`` frame. ``None`` fetches live;
            Torvik starts in 2008, so earlier seasons get null ``bart_*``.
        kenpom: KenPom teams frame with ``Team`` / ``Conf``. ``None`` (the
            default) uses the KenPom team/conference directory bundled with
            sdv-py (hoopR's ``teams_links``, seasons 2002-2027), filtered to
            *season*. A season the bundle does not carry gets null ``kp_*``
            columns -- never another season's labels. Pass an empty frame to
            skip KenPom. No KenPom subscription or credential is involved: the
            bundled data is the public directory, not ratings.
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
        the SDV reference release (``mbb_groups``; see
        :func:`~sportsdataverse._crosswalk_basketball_sources.sdv_conference_map`).
        The rows are that season's Division I members: ESPN's Division I group
        for the season (a team only the group lists needs ten games that
        season, which leaves out Hartford 2024-2027 and St. Francis Brooklyn
        2024), the reference's teams, and any team whose own side of
        at least ten games in the season's schedule carries a Division I
        conference id (see
        :func:`~sportsdataverse._crosswalk_basketball_sources.espn_team_directory`).
        Names are ESPN's current ones for teams it still lists, else the
        season's.
        ``fox_section`` is that season's Fox conference, nulled where Fox lists
        the team under the conference it moved to the next season (see
        :func:`~sportsdataverse._crosswalk_basketball_sources.drop_unconfirmed_fox_sections`).
        The :data:`NAME_COLUMNS` are the exception: each team has one set of
        names (as the 2023 source recorded them, so some predate a rename),
        applied to every season; an unknown name is null, never a guess.

    Raises:
        CrosswalkSourceError: A source that was not passed in pre-fetched could
            not be produced: Fox or Torvik failed, or returned no teams for a
            season they cover, or the conference reference, ESPN's Division I
            index or the published schedule for *season* could not be read (the
            newest season's schedule appears in October). Building on a missing source would emit a well-formed
            crosswalk whose columns are silently all-null, so it fails here
            instead. Pass an explicit empty frame (``fox=pl.DataFrame()``) to
            opt Fox, Torvik or KenPom out.

    Example:
        Quick start::

            from sportsdataverse.mbb import mbb_team_crosswalk
            df = mbb_team_crosswalk(season=2026)
            print(df.shape)

        Skip Fox::

            import polars as pl
            df = mbb_team_crosswalk(season=2026, fox=pl.DataFrame())

        Pipeline next step (one line)::

            df.filter(pl.col("match_method") == "espn_only").select("espn_display_name").head()

        See Also:
            * `hoopR`_ -- R sister package this ports
            * `Bart Torvik`_ -- T-Rank source

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _Bart Torvik: https://barttorvik.com
    """
    from sportsdataverse.mbb.mbb_schedule import most_recent_mbb_season

    season = int(season) if season is not None else most_recent_mbb_season()
    espn = espn_team_directory("mbb", season=season, **kwargs)
    if fox is None:
        fox = require_source(f"fox_season_teams('mbb', {season})", lambda: fox_season_teams("mbb", season, **kwargs))
    if bart is None:
        # torvik_teams imports the provider itself, so a missing/broken torvik
        # module surfaces as CrosswalkSourceError, and a caller who supplied
        # `bart` never pays for (or trips over) the import at all.
        bart = require_source(f"torvik_ratings(year={season})", lambda: torvik_teams("mbb", season, **kwargs))
    if kenpom is None:
        kenpom = _kenpom_teams(season)
    out = _assemble_team_crosswalk(espn, fox, bart, kenpom, season)
    if out["fox_section"].is_not_null().any():
        out = drop_unconfirmed_fox_sections(out, next_season_movers("mbb", season))
    if yahoo:
        out = with_yahoo_teams("mbb", out, **kwargs)
    return out.to_pandas() if return_as_pandas else out


def mbb_schedule_crosswalk(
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
    """Build the MBB cross-source schedule crosswalk (ESPN / Torvik / Fox / Yahoo).

    One row per game. Dates reduce to the Eastern-Time game date before
    joining and Torvik's unordered ``team1``/``team2`` join through a sorted
    ESPN team-pair key. Torvik games whose teams cannot be resolved to ESPN
    ids are dropped (the MBB variant differs from WBB here). ``kp_game_id`` is
    a null placeholder -- the R builder's optional KenPom enrichment needs a
    paid subscription and is not ported.

    Args:
        season: Season year (e.g. ``2026``). Defaults to the most recent MBB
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
        yahoo: Fill ``yahoo_game_id`` = ``ncaab.g.{YYYYMMDD ET}{home Yahoo id, 4
            digits}``, checked against the ids Yahoo lists for the season's
            dates so a neutral-site game takes Yahoo's home side and a game
            Yahoo does not list (a non-Division-I home team) stays null. A
            failed Yahoo fetch logs a warning; without the team listing the ids
            stay null, without the id list the unverified home-side id is kept.
        bart: Pre-fetched Torvik ``team`` / ``conf`` frame for the team
            crosswalk this joins through (see :func:`mbb_team_crosswalk`).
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

            from sportsdataverse.mbb import mbb_schedule_crosswalk
            df = mbb_schedule_crosswalk(season=2026)
            print(df["match_method"].value_counts())

        Pipeline next step (one line)::

            df.filter(pl.col("match_method") == "both").select("espn_game_id", "bart_muid").head()

        See Also:
            * `hoopR`_ -- R sister package this ports

        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    from sportsdataverse.mbb.mbb_schedule import most_recent_mbb_season

    season = int(season) if season is not None else most_recent_mbb_season()
    team_xwalk = mbb_team_crosswalk(season=season, fox=pl.DataFrame(), bart=bart, strict=strict, yahoo=yahoo, **kwargs)
    bart_games = (
        bart_super_sked("mbb", season, **kwargs) if bart_games is None else check_bart_games(bart_games, season)
    )
    dates = sorted({d for d in bart_games["game_date"].to_list() if d is not None})
    espn_games = espn_scoreboard_games("mbb", dates, strict=strict, **kwargs)
    out = _assemble_schedule_crosswalk(espn_games, bart_games, team_xwalk, season)
    if fox:
        out = with_fox_games("mbb", out, team_xwalk, alias=FOX_DISPLAY_ALIAS, **kwargs)
    if yahoo:
        out = with_yahoo_games("mbb", season, out, team_xwalk, **kwargs)
    return out.to_pandas() if return_as_pandas else out


def mbb_player_crosswalk(
    season: int | None = None,
    min_confidence: float = 0.92,
    *,
    return_as_pandas: bool = False,
    strict: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Build the MBB cross-source player crosswalk (ESPN / Fox).

    One row per ESPN athlete per team. Fox is matched by normalized name
    within each team block -- exact first (jersey-tiebroken, per hoopR), then
    Jaro-Winkler at or above ``min_confidence``. Torvik is not joined, and
    neither is KenPom: the published ``mbb_player_crosswalk`` asset
    (:func:`load_mbb_player_crosswalk`) carries an 18th column,
    ``kp_player_id``, which hoopR-mbb-data adds after this builder runs.

    Args:
        season: Season year (e.g. ``2026``). Defaults to the most recent MBB
            season.
        min_confidence: Jaro-Winkler floor for fuzzy matches (R default 0.92).
        return_as_pandas: Return pandas instead of polars.
        strict: Raise on the first failed per-team ESPN or Fox roster fetch (a 404 is still
            skipped) instead of skipping isolated failures. Default ``False`` matches the R
            producers; a provider whose every item failed raises either way. An item
            the host *answered* -- including a 404 -- counts as answered.
        **kwargs: Forwarded to the underlying HTTP calls.

    Returns:
        ``pl.DataFrame`` (or pandas), one row per ESPN athlete, 17 columns.

    Raises:
        CrosswalkSourceError: The per-team ESPN or Fox rosters failed every
            per-item fetch and answered none -- the signature of an unreachable
            or rate-limited host -- or, with ``strict``, any one fetch failed.
            Isolated failures are skipped and logged as a warning.

    Example:
        Quick start::

            from sportsdataverse.mbb import mbb_player_crosswalk
            df = mbb_player_crosswalk(season=2026)
            print(df["match_method"].value_counts())

        Tighten the fuzzy floor::

            strict = mbb_player_crosswalk(season=2026, min_confidence=0.97)

        Pipeline next step (one line)::

            df.filter(pl.col("match_method") == "fuzzy_jw").head()

        See Also:
            * `hoopR`_ -- R sister package this ports

        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    from sportsdataverse._crosswalk_basketball_sources import FetchTally, espn_rosters, fox_rosters
    from sportsdataverse.mbb.mbb_schedule import most_recent_mbb_season

    season = int(season) if season is not None else most_recent_mbb_season()
    # Only the ESPN / Fox team ids are read, so skip Torvik (403s datacenter IPs).
    team_xwalk = mbb_team_crosswalk(season=season, bart=pl.DataFrame(), strict=strict, **kwargs)
    frames: list[pl.DataFrame] = []
    espn_tally = FetchTally("espn_mbb_team_roster", strict=strict)
    fox_tally = FetchTally("fox_mbb_team_roster", strict=strict)
    for row in team_xwalk.iter_rows(named=True):
        espn = espn_rosters("mbb", row["espn_team_id"], row["espn_abbreviation"], season, tally=espn_tally, **kwargs)
        if espn.height == 0:
            continue
        fox = fox_rosters("mbb", row["espn_team_id"], row["fox_team_id"], tally=fox_tally, **kwargs)
        frames.append(assemble_player_espn_fox(espn, fox, season, min_confidence, exact_tiebreak=True))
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
            exact_tiebreak=True,
        )
    )
    return out.to_pandas() if return_as_pandas else out
