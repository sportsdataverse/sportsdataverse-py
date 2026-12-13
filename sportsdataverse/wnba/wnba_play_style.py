"""WNBA player play-style archetypes (NM-0406): ``wnba_play_styles``.

The college recipe (:mod:`sportsdataverse.mbb.mbb_play_style`) on the WNBA's ESPN releases. The NBA
model (:mod:`sportsdataverse.nba.nba_play_style`) reads synergy, hustle, matchup and tracking
tables that stats.wnba.com does not publish, so the WNBA clusters on what the box and the
play-by-play carry: per-100 box rates, the rim / mid-range / three split of a player's attempts,
the assisted share of her made field goals, the share of her games she started and her minutes
per game as a share of a 40-minute game.

Where it differs from college:

* **Regular-season record games only.** ESPN files the All-Star game and (2021+) the Commissioner's
  Cup final as ``season_type`` 2; a game the schedule types ``ALLSTAR`` or ``CC`` is dropped. The pro
  player-box rule (``EXHIBITION_SHARE`` in :mod:`sportsdataverse._common.player_box_expected`) also
  drops a game of a team with a sliver of the season's games: a guard for an All-Star game the
  schedule leaves untyped (none in 2006-2026; the NBA has some).
* **Shot split.** The ESPN WNBA play-by-play gives a missed shot ``score_value`` 0, so the three-
  point attempts come from the box and the rim share (layup, dunk, tip) from the play-by-play: its
  share of the play-by-play's own field-goal attempts, applied to the box's. The two sources' attempt
  counts drift by up to 28 a player-season in 2006-2020 (within two from 2021), so neither count is
  subtracted from the other. Mid-range is the rest of the box's attempts. A shooting play counts as
  a field-goal attempt unless its type or text names a free throw: ESPN's placeholder types (``No
  Shot``, ``Not Available``, the turnover types) carry real attempts in their text.
* **No dunk share.** The WNBA logs a handful of dunks a season (0 to 18, 2006-2026).

Seasons from 2006 (an earlier one raises :class:`~sportsdataverse.errors.SeasonNotFoundError`):
2002's box has no field-goal attempts and 2003-2005's box is missing games the play-by-play has
(2003: 182 of 237). The method is
:mod:`sportsdataverse._common.play_style`: features z-scored within the season, centers fit on
2006-2022 and frozen in ``nba/models/wnba_play_style_player.json`` (the WNBA's artifacts sit with
the NBA's), 2023-2026 held out, refit by ``tools/models/play_style/fit_play_style.py``. A player
qualifies with at least a quarter of the season's most minutes.

One row per player-season, summed over her teams (a traded player is one player in the
standardization and in year-over-year persistence), with ``team_id`` the team she played the most
regular-season minutes for. Rows are keyed by the ESPN ids the features come from;
``wnba_player_id`` adds the stats.wnba.com person id from the player crosswalk release (null where
it has no match).
"""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from functools import cache
from importlib.resources import files
from typing import Final

import pandas as pd
import polars as pl

from sportsdataverse._common.play_style import ASSIGN_SCHEMA, assign_play_style
from sportsdataverse._common.player_box_expected import _drop_exhibitions
from sportsdataverse.errors import SeasonNotFoundError
from sportsdataverse.mbb.mbb_play_style import COLLEGE_PLAY_STYLE_FEATURES, COLLEGE_PLAY_STYLE_PHRASES
from sportsdataverse.mbb.mbb_player_value_constants import _COUNT_COLS, _played_rows, player_per100_features
from sportsdataverse.wnba.wnba_loaders import (
    load_wnba_pbp,
    load_wnba_player_boxscore,
    load_wnba_player_crosswalk,
    load_wnba_schedule,
)

__all__ = [
    "WNBA_PLAY_STYLE_FEATURES",
    "WNBA_PLAY_STYLE_FIRST_SEASON",
    "wnba_play_style_features",
    "wnba_play_styles",
]

#: First season with play styles: 2002's box has no attempts, 2003-2005's box is missing games.
WNBA_PLAY_STYLE_FIRST_SEASON: Final[int] = 2006

#: Player qualifier: season minutes at least this share of the season's most minutes.
PLAYER_MIN_SHARE: Final[float] = 0.25

#: The clustering features, in artifact order: the college set without the dunk share.
WNBA_PLAY_STYLE_FEATURES: Final[tuple[str, ...]] = tuple(f for f in COLLEGE_PLAY_STYLE_FEATURES if f != "dunk_share")

#: The label phrase of each feature (see :func:`sportsdataverse._common.play_style.label_centers`).
WNBA_PLAY_STYLE_PHRASES: Final[dict[str, str]] = {f: COLLEGE_PLAY_STYLE_PHRASES[f] for f in WNBA_PLAY_STYLE_FEATURES}

_KEY = ["player_id", "season"]
_RIM = r"(?i)lay\s*up|dunk|tip"
#: A shooting play that names a free throw in its type or text (``Free_Throw_Clear_Path_1_of_2``, a
#: ``DelayTech Foul`` or ``Not Available`` row whose text is a free throw) is not a field-goal attempt.
_FREE_THROW = r"(?i)free[\s_]*throw"
_REGULAR_SEASON = 2
#: ESPN's schedule types of a ``season_type`` 2 game outside the regular-season record.
_EXHIBITION_TYPES = ("ALLSTAR", "CC")
_FEATURE_SCHEMA = {
    "player_id": pl.Utf8(),
    "season": pl.Int64(),
    "team_id": pl.Utf8(),
    "player": pl.Utf8(),
    "min": pl.Float64(),
}


def _regular_season(loader: Callable[..., pl.DataFrame], seasons: Sequence[int], cols: Sequence[str]) -> pl.DataFrame:
    """One release, season by season, ``season_type`` 2 only, the needed columns (schemas drift by year)."""
    frames = []
    for season in seasons:
        df = loader([season])
        if not df.is_empty():
            df = df.filter(pl.col("season_type") == _REGULAR_SEASON)
            frames.append(df.select([c for c in cols if c in df.columns]))
    return pl.concat(frames, how="diagonal_relaxed") if frames else pl.DataFrame()


def _record_games(box: pl.DataFrame, seasons: Sequence[int]) -> pl.DataFrame:
    """The box rows of the regular-season record games (the module docstring's exhibition rules)."""
    schedule = pl.concat(
        [load_wnba_schedule([s]).select("game_id", "season", "season_type", "type_abbreviation") for s in seasons],
        how="diagonal_relaxed",
    )
    have = set(schedule.get_column("season").unique().to_list()) if "season" in schedule.columns else set()
    if missing := sorted(set(box.get_column("season").unique().to_list()) - have):
        raise SeasonNotFoundError(f"no WNBA schedule for season(s) {missing}: it types the exhibition games")
    typed = schedule.filter((pl.col("season_type") == 2) & pl.col("type_abbreviation").is_in(_EXHIBITION_TYPES))
    assert typed.schema["game_id"] == box.schema["game_id"], (typed.schema["game_id"], box.schema["game_id"])
    return _drop_exhibitions(box).join(typed.select("game_id"), on="game_id", how="anti")


def _shot_features(pbp: pl.DataFrame) -> pl.DataFrame:
    """Per shooter-season: field-goal and rim attempts and the assisted share of made field goals.

    A made field goal's ``athlete_id_2`` is the assister; a miss's can be the blocker, so only makes
    count toward the assisted share.
    """
    shots = pbp.filter(
        (pl.col("shooting_play") == True)
        & pl.col("athlete_id_1").is_not_null()
        & ~pl.col("type_text").fill_null("").str.contains(_FREE_THROW)
        & ~pl.col("text").fill_null("").str.contains(_FREE_THROW),
    )
    made = pl.col("scoring_play") == True
    return (
        shots.with_columns(
            pl.col("athlete_id_1").cast(pl.Int64).cast(pl.Utf8).alias("player_id"),
            pl.col("season").cast(pl.Int64),
        )
        .group_by(_KEY)
        .agg(
            pl.len().cast(pl.Float64).alias("pbp_fga"),
            pl.col("type_text").str.contains(_RIM).sum().cast(pl.Float64).alias("pbp_rim"),
            ((made & pl.col("athlete_id_2").is_not_null()).sum() / made.sum().clip(lower_bound=1))
            .cast(pl.Float64)
            .alias("assisted_share"),
        )
    )


def _box_game_shots(box: pl.DataFrame, seasons: Sequence[int]) -> pl.DataFrame:
    """:func:`_shot_features` of the play-by-play's regular-season rows in the box's games."""
    pbp_cols = [
        "game_id",
        "athlete_id_1",
        "athlete_id_2",
        "season",
        "type_text",
        "text",
        "scoring_play",
        "shooting_play",
    ]
    pbp = _regular_season(load_wnba_pbp, seasons, pbp_cols)
    have = set(pbp.get_column("season").unique().to_list()) if "season" in pbp.columns else set()
    if missing := sorted(set(box.get_column("season").unique().to_list()) - have):
        raise SeasonNotFoundError(f"no WNBA play-by-play for season(s) {missing}: the shot features need it")
    games = box.select("game_id").unique()
    assert pbp.schema["game_id"] == games.schema["game_id"], (pbp.schema["game_id"], games.schema["game_id"])
    return _shot_features(pbp.join(games, on="game_id", how="semi"))


def wnba_play_style_features(seasons: int | list[int]) -> pl.DataFrame:
    """The WNBA play-style features, one row per qualifying regular-season player-season.

    Args:
        seasons: A season or list of seasons (2006+).

    Returns:
        ``player_id`` (Utf8, ESPN athlete id), ``season``, ``team_id`` (Utf8, ESPN; the team with
        her most minutes), ``player``, ``min`` and the raw features of
        :data:`WNBA_PLAY_STYLE_FEATURES`. Empty input returns that schema with zero rows.

    Raises:
        SeasonNotFoundError: A season before :data:`WNBA_PLAY_STYLE_FIRST_SEASON`, or a requested
            season whose schedule or play-by-play release is missing.
        ValueError: A qualifier with box attempts and no play-by-play shots.

    Example:
        Quick start::

            from sportsdataverse.wnba import wnba_play_style_features
            feats = wnba_play_style_features(2025)
            feats.sort("min", descending=True).head()

    See Also:
        :func:`wnba_play_styles`: the archetypes assigned from these features.

    """
    seasons_list = sorted({seasons} if isinstance(seasons, int) else set(seasons))  # a repeat is one season
    if any(s < WNBA_PLAY_STYLE_FIRST_SEASON for s in seasons_list):
        raise SeasonNotFoundError(f"season cannot be less than {WNBA_PLAY_STYLE_FIRST_SEASON}")
    box_cols = [
        "game_id", "athlete_id", "athlete_display_name", "season", "season_type", "team_id", "minutes", "starter",
        *_COUNT_COLS,
    ]  # fmt: skip
    box = _regular_season(load_wnba_player_boxscore, seasons_list, box_cols)
    if box.is_empty():
        return pl.DataFrame(schema=_FEATURE_SCHEMA | dict.fromkeys(WNBA_PLAY_STYLE_FEATURES, pl.Float64()))
    box = _record_games(box, seasons_list)
    played = _played_rows(box)
    main_team = (
        played.group_by(*_KEY, "team_id")
        .agg(pl.col("minutes").sum())
        .sort(["minutes", "team_id"], descending=[True, False])
        .unique(_KEY, keep="first", maintain_order=True)
        .select(*_KEY, "team_id")
    )
    agg = (
        played.group_by(_KEY)
        .agg(
            pl.col("athlete_display_name").first().alias("player"),
            pl.col("minutes").sum(),
            pl.len().alias("games"),
            pl.col("starter").cast(pl.Float64).mean().alias("starter_share"),
            *[pl.col(c).cast(pl.Float64).sum() for c in _COUNT_COLS],
        )
        .join(main_team, on=_KEY, how="left")
    )
    shots = _box_game_shots(box, seasons_list)
    assert all(agg.schema[k] == shots.schema[k] for k in _KEY)
    fga, three = pl.col("field_goals_attempted"), pl.col("three_point_field_goals_attempted")
    counted = (
        agg.join(shots, on=_KEY, how="left")
        .with_columns(
            # no attempts in the box: none to split and no makes to be assisted on
            pl.when(fga == 0)
            .then(0.0)
            # capped at the box's two-point attempts (never binds 2006-2026), so the box's three share stands
            .otherwise((fga * pl.col("pbp_rim") / pl.col("pbp_fga")).clip(upper_bound=fga - three))
            .alias("fga_rim"),
            pl.when(fga == 0).then(0.0).otherwise(pl.col("assisted_share")).alias("assisted_share"),
        )
        .with_columns(
            three.alias("fga_three"),
            (fga - three - pl.col("fga_rim")).alias("fga_mid"),
        )
    )
    role = counted.select(
        *_KEY,
        "player",
        "starter_share",
        "assisted_share",
        (pl.col("minutes") / pl.col("games") / 40.0).cast(pl.Float64).alias("mpg_share"),
    )
    out = (
        player_per100_features(counted)
        .join(role, on=_KEY, how="left")
        .filter(pl.col("min") >= PLAYER_MIN_SHARE * pl.col("min").max().over("season"))
    )
    out = out.select(*_KEY, "team_id", "player", "min", *WNBA_PLAY_STYLE_FEATURES)
    gaps = out.filter(pl.any_horizontal(pl.col(WNBA_PLAY_STYLE_FEATURES).is_null()))
    if gaps.height:  # box attempts and no play-by-play shots: no rim share to give her (no attempts: all zero)
        raise ValueError(f"{gaps.height} qualifiers have no play-by-play shots: {gaps.select(_KEY).head(5).rows()}")
    return out


def _stats_ids(seasons: Sequence[int]) -> pl.DataFrame:
    """``(season, player_id)`` to the stats.wnba.com ``wnba_player_id``, the best match per ESPN athlete."""
    frames = []
    for season in seasons:
        cw = load_wnba_player_crosswalk([season])  # a season without a published file comes back empty
        if cw.is_empty():
            continue
        frames.append(
            cw.select(
                pl.col("season").cast(pl.Int64),
                pl.col("espn_athlete_id").cast(pl.Int64).cast(pl.Utf8).alias("player_id"),
                pl.col("wnba_player_id").cast(pl.Int64),
                pl.col("match_confidence").cast(pl.Float64),
            ),
        )
    schema = {"season": pl.Int64, "player_id": pl.Utf8, "wnba_player_id": pl.Int64}
    if not frames:
        return pl.DataFrame(schema=schema)
    return (
        pl.concat(frames)
        .drop_nulls(["player_id", "wnba_player_id"])
        .sort(["match_confidence", "wnba_player_id"], descending=[True, False], nulls_last=True)
        .unique(["season", "player_id"], keep="first", maintain_order=True)
        .select(list(schema))
    )


@cache
def _artifact() -> dict:
    path = files("sportsdataverse.nba") / "models" / "wnba_play_style_player.json"
    return dict(json.loads(path.read_text(encoding="utf-8")))


def wnba_play_styles(seasons: int | list[int], *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """WNBA player play-style archetypes: box, shot and lineup-role features (NM-0406).

    The features and their sources are in :mod:`sportsdataverse.wnba.wnba_play_style`; the method
    (season-relative z-scores, centers fit on 2006-2022 and frozen, applied as-of) in
    :mod:`sportsdataverse._common.play_style`.

    Args:
        seasons: A season or list of seasons (2006+).
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per qualifying regular-season ``(player_id, season)``: ``player_id`` / ``team_id``
        (Utf8, ESPN ids; the team with her most minutes), ``wnba_player_id`` (Int64, the stats.wnba.com person id; null
        without a crosswalk match), ``season``, ``player``, ``min`` and the ``archetype``,
        ``cluster``, ``dist_to_center``, ``second_archetype`` and ``margin``. Empty input returns
        that schema.

    Raises:
        SeasonNotFoundError: As :func:`wnba_play_style_features`.
        ValueError: As :func:`wnba_play_style_features`.

    Example:
        Quick start::

            from sportsdataverse.wnba import wnba_play_styles
            styles = wnba_play_styles(2026)
            styles.group_by("archetype").len()

    See Also:
        :func:`wnba_play_style_features`: the features behind the archetypes.
        :func:`sportsdataverse.mbb.mbb_play_style.mbb_play_styles`: the college version on the same core.

    """
    ids = ["player_id", "season", "team_id", "player", "min"]
    cols = ["player_id", "wnba_player_id", "season", "team_id", "player", "min", *ASSIGN_SCHEMA]
    feats = wnba_play_style_features(seasons)
    if feats.is_empty():
        schema = {"player_id": pl.Utf8(), "wnba_player_id": pl.Int64(), "season": pl.Int64(), "team_id": pl.Utf8()}
        out = pl.DataFrame(schema=schema | {"player": pl.Utf8(), "min": pl.Float64()} | ASSIGN_SCHEMA)
    else:
        styles = assign_play_style(feats, _artifact(), ids)
        xw = _stats_ids(styles.get_column("season").unique().sort().to_list())
        assert all(styles.schema[k] == xw.schema[k] for k in ("season", "player_id")), (styles.schema, xw.schema)
        out = (
            styles.join(xw, on=["season", "player_id"], how="left")
            .select(cols)
            .sort("season", "cluster", "dist_to_center")
        )
        assert out.height == styles.height
    return out.to_pandas() if return_as_pandas else out
