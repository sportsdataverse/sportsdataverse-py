"""College basketball transfer moves and their team-strength impact (MBB core, WBB by ``league=``).

The basketball port of :mod:`sportsdataverse.cfb.cfb_transfer_impact`. A move is a player whose
previous Division I season was on another team; a team-season's ``net_transfer_talent`` is the value
arriving minus the value leaving, and ``pred_em_delta`` is the projected change in its adjusted
efficiency margin, from a ridge fitted on strictly earlier seasons.

Where it differs from football:

* **Moves come from the box score, not rosters.** The basketball roster releases under-report moves
  (see :func:`~sportsdataverse.mbb.mbb_transfer_projection.mbb_transfer_projection`), so a season is
  one a player has box-score minutes in, and his team that season is the one he played most for. A
  transfer who never plays for his new team is not a move.
* **The previous season need not be last season.** Until 2021 most transfers sat out a year, so the
  lookup goes back over up to three missed seasons to the last one he played in Division I.
* **A first season is never a move.** A player with no earlier Division I season in the window can be
  a freshman, a junior-college, Division II or overseas signing, or a gap in the data. The box score
  cannot tell them apart, so none of them is called a transfer.
* **Talent is prior-season value, not recruiting stars.** There is no recruit-star release for
  basketball. ``talent_points`` is box BPM above the replacement level times the player's share of
  his team's minutes (five shares a team), i.e. VORP on a full-season basis. A team's
  share-weighted box BPM adds up to its adjusted margin, so the measure is already in points per 100
  possessions of team margin, the unit of the response.
* **The response is the change in adjusted margin, not wins,** and the fit also carries last
  season's margin: strong teams fall back and weak ones recover whatever they do in the portal.
"""

from __future__ import annotations

from numbers import Integral

import pandas as pd
import polars as pl

from sportsdataverse._common.player_war import REPLACEMENT_LEVEL
from sportsdataverse.errors import SeasonNotFoundError
from sportsdataverse.mbb.mbb_player_value_constants import as_of_season_split, get_player_value_constants, ridge_fit
from sportsdataverse.mbb.mbb_player_war import _D1, _conferences
from sportsdataverse.mbb.mbb_transfer_projection import transfer_cohort

__all__ = ["mbb_transfer_impact", "mbb_transfer_moves"]

#: First season whose box score covers Division I (the women's box has about 80 teams before 2017).
_FIRST_SEASON = {"mens": 2006, "womens": 2017}
#: Seasons a player may have missed between his two Division I teams.
_MAX_GAP = 3
#: Seasons of history behind each target's fit (the football window).
_TRAIN_SEASONS = 5
_FEATURES = ["prior_adj_em", "net_transfer_talent"]
#: Old ESPN team id -> current one, where the id changed and the program did not: LIU's women in
#: 2019-20. The only such case among Division I teams, men 2006-2027 and women 2017-2027.
_TEAM_ALIASES: dict[str, dict[str, str]] = {"mens": {}, "womens": {"2341": "112358"}}
#: (player_id, team_id) rows of a second person filed under another player's id, proved by full
#: schedules for two teams on overlapping dates. None of the three changed Division I teams himself.
_NAMESAKES: dict[str, list[tuple[str, str]]] = {
    "mens": [
        ("4067017", "2579"),  # A.J. Lawson of South Carolina, 2019-2021 (the id's other is North Texas, McNeese)
        ("66768", "2655"),  # a Tulane player, 2014-2018, under Omer Yurtseven's id
        ("23570", "2029"),  # Larry Williams of Arkansas-Pine Bluff, 2006-2008 (the id's other is Auburn)
    ],
    "womens": [],
}

_MOVES_SCHEMA: dict[str, pl.PolarsDataType] = {
    "season": pl.Int64,
    "team_id": pl.Utf8,
    "player_id": pl.Utf8,
    "player": pl.Utf8,
    "direction": pl.Utf8,
    "prior_team_id": pl.Utf8,
    "prior_season": pl.Int64,
    "prior_min": pl.Float64,
    "prior_box_bpm": pl.Float64,
    "talent_points": pl.Float64,
}

_IMPACT_SCHEMA: dict[str, pl.PolarsDataType] = {
    "season": pl.Int64,
    "team_id": pl.Utf8,
    "transfers_in": pl.Int64,
    "transfers_out": pl.Int64,
    "talent_in": pl.Float64,
    "talent_out": pl.Float64,
    "net_transfer_talent": pl.Float64,
    "prior_adj_em": pl.Float64,
    "pred_em_delta": pl.Float64,
}


def _load_player_value(seasons: list[int], league: str) -> pl.DataFrame:
    """The ``{mbb,wbb}_player_value`` release (our box BPM and minutes per player-season-team)."""
    if league == "womens":
        from sportsdataverse.wbb.wbb_loaders import load_wbb_player_value as load
    else:
        from sportsdataverse.mbb.mbb_loaders import load_mbb_player_value as load
    return load(seasons)


def _load_ratings(seasons: list[int], league: str) -> pl.DataFrame:
    """The ``{mbb,wbb}_ratings`` release."""
    if league == "womens":
        from sportsdataverse.wbb.wbb_loaders import load_wbb_ratings as load
    else:
        from sportsdataverse.mbb.mbb_loaders import load_mbb_ratings as load
    return load(seasons)


def _season_list(seasons: int | list[int], league: str) -> list[int]:
    """The requested seasons, each with at least one covered season before it."""
    get_player_value_constants(league)  # raises on an unknown league
    out = [int(seasons)] if isinstance(seasons, (int, Integral)) else sorted(set(seasons))
    if out and min(out) <= _FIRST_SEASON[league]:
        raise SeasonNotFoundError(
            f"a {league} transfer needs an earlier covered season: season must be > {_FIRST_SEASON[league]}"
        )
    return out


def _current_team_ids(frame: pl.DataFrame, league: str) -> pl.DataFrame:
    """``frame`` with each :data:`_TEAM_ALIASES` id replaced by the program's current one."""
    return frame.with_columns(pl.col("team_id").replace(_TEAM_ALIASES[league]))


def _player_seasons(seasons: list[int], league: str) -> pl.DataFrame:
    """One row per (season, player_id) with Division I minutes: his main team and ``talent_points``.

    His team is the one he played most for. ESPN files a few box scores under the wrong team (the
    women's Drake-DePaul game of 2021-03-20 has 21 players on both sides), and one game must not make
    a move.
    A real mid-season transfer moves in whichever season the new team first has most of his minutes.
    Misfiled rows stay in the team's minutes, which the shares divide by (DePaul's 2021 women +4.1%,
    Drake's +3.3%).
    """
    keys = ["season", "team_id"]
    value = _current_team_ids(_load_player_value(seasons, league).filter(pl.col("min") > 0), league)
    d1 = _current_team_ids(_conferences(seasons, league).select(keys), league).unique()
    assert value.schema["team_id"] == d1.schema["team_id"] == value.schema["player_id"] == pl.Utf8
    replacement = REPLACEMENT_LEVEL[get_player_value_constants(league).bundle_prefix]
    share = 5.0 * pl.col("min") / pl.col("min").sum().over(keys)
    rows = value.join(d1, on=keys, how="semi").select(
        *keys,
        "player_id",
        "player",
        "min",
        "box_bpm",
        ((pl.col("box_bpm") - replacement) * share).alias("talent_points"),
    )
    namesakes = pl.DataFrame(_NAMESAKES[league], schema={"player_id": pl.Utf8, "team_id": pl.Utf8}, orient="row")
    return (
        rows.join(namesakes, on=["player_id", "team_id"], how="anti")  # after the share: they did play
        .sort("min", "team_id", descending=[True, False])
        .unique(["season", "player_id"], keep="first", maintain_order=True)
    )


def _window(seasons: list[int], league: str) -> pl.DataFrame:
    """:func:`_player_seasons` of ``seasons`` and every season their moves can start from."""
    first = max(min(seasons) - _MAX_GAP - 1, _FIRST_SEASON[league])
    return _player_seasons(list(range(first, max(seasons) + 1)), league)


def _moves(played: pl.DataFrame, seasons: list[int]) -> pl.DataFrame:
    """The moves into ``seasons`` among :func:`_window` rows, in :func:`mbb_transfer_moves`'s schema."""
    prior = played.rename({"season": "from_season", "team_id": "from_team_id"})
    moved = (
        transfer_cohort(played, max_gap=_MAX_GAP)
        .filter(pl.col("to_season").is_in(seasons))
        .join(prior, on=["player_id", "from_season", "from_team_id"], how="inner", validate="m:1")
        .rename(
            {
                "to_season": "season",
                "from_season": "prior_season",
                "from_team_id": "prior_team_id",
                "min": "prior_min",
                "box_bpm": "prior_box_bpm",
            }
        )
    )
    incoming = moved.with_columns(pl.col("to_team_id").alias("team_id"), pl.lit("in").alias("direction"))
    outgoing = moved.with_columns(pl.col("prior_team_id").alias("team_id"), pl.lit("out").alias("direction"))
    return (
        pl.concat([incoming, outgoing])
        .select([pl.col(c).cast(t) for c, t in _MOVES_SCHEMA.items()])
        .sort("season", "team_id", "direction", "player_id")
    )


def mbb_transfer_moves(
    seasons: int | list[int], *, league: str = "mens", return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Division I transfer moves, read from who played for whom in the box score.

    A move into season S is a player with minutes for a Division I team in S whose previous Division I
    season was on another team. That season is the latest one with minutes among the four before S, so
    a transfer who missed a year (or three), wherever he spent it, counts once, in the season he plays
    Division I again. A player with no Division I season in that window is not a move: he may be a
    freshman, a junior-college, Division II or overseas signing, or a gap in the data, and the box
    score cannot tell which.

    A player with minutes for two teams in one season belongs to the one he played more for, so a
    mid-season transfer moves once. LIU's women carry their current team id, 112358, in every season.

    Args:
        seasons: Destination season(s), named by the year they end (``2026`` is 2025-26). Men's
            sit-outs are complete from 2010 and women's from 2021, when the whole window is covered.
        league: ``"mens"`` or ``"womens"``.
        return_as_pandas: If True, return a pandas DataFrame; otherwise polars.

    Returns:
        One row per move side: ``season`` (Int64, the season he first plays most for the new team),
        ``team_id`` (Utf8 ESPN team id), ``player_id`` (Utf8 ESPN athlete id), ``player``,
        ``direction`` (``"in"`` for the new team, ``"out"`` for the old one), ``prior_team_id``,
        ``prior_season`` (Int64, his last Division I season), ``prior_min``, ``prior_box_bpm`` and
        ``talent_points`` (Float64: that season's box BPM above replacement times his share of the
        team's minutes, in points per 100 possessions of team margin; negative below replacement).
        An ``"out"`` row carries the season he plays elsewhere, which is later than the season his old
        team lost him when ``prior_season`` is not ``season - 1``. In a program's first Division I season,
        a player it already had counts as in from his last Division I team.

    Raises:
        SeasonNotFoundError: If a season has no covered season before it (men 2006, women 2017 and
            earlier).
        ValueError: If ``league`` is not ``"mens"`` or ``"womens"``.

    Example:
        Quick start::

            import polars as pl

            from sportsdataverse.mbb import mbb_transfer_moves

            moves = mbb_transfer_moves(2026)
            moves.filter(pl.col("direction") == "in").sort("talent_points", descending=True).head(10)

    See Also:
        * :func:`~sportsdataverse.mbb.mbb_transfer_projection.mbb_transfer_projection` -- each
          transfer's projected box BPM at his new team
        * `hoopR <https://hoopR.sportsdataverse.org>`_ -- men's basketball (R)
        * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball (R)
    """
    season_list = _season_list(seasons, league)
    out = _moves(_window(season_list, league), season_list) if season_list else pl.DataFrame(schema=_MOVES_SCHEMA)
    return out.to_pandas() if return_as_pandas else out


def _net_transfer_talent(seasons: list[int], league: str) -> pl.DataFrame:
    """Per (season, team_id): transfer counts and talent in, out and net, 0 for a team with no moves.

    A Division I team with no box-score minutes in the season has no row: its transfers are unknown, not 0.
    """
    played = _window(seasons, league)
    moves = _moves(played, seasons)
    into = pl.col("direction") == "in"
    # A departure counts in the season right after he last played. One who sat out left a season or more
    # before he shows up elsewhere: his old team's margin had already taken the loss, and nobody could
    # have known from the box score, so he is in the moves but not in this season's net.
    left = (pl.col("direction") == "out") & (pl.col("prior_season") == pl.col("season") - 1)
    pts = pl.col("talent_points")
    teams = played.filter(pl.col("season").is_in(seasons)).select("season", "team_id").unique()
    assert moves.schema["team_id"] == teams.schema["team_id"] == pl.Utf8
    return (
        teams.join(
            moves.group_by("season", "team_id").agg(
                into.sum().cast(pl.Int64).alias("transfers_in"),
                left.sum().cast(pl.Int64).alias("transfers_out"),
                pts.filter(into).sum().alias("talent_in"),
                pts.filter(left).sum().alias("talent_out"),
            ),
            on=["season", "team_id"],
            how="left",
            validate="1:1",
        )
        .with_columns(pl.col("transfers_in", "transfers_out", "talent_in", "talent_out").fill_null(0))
        .with_columns((pl.col("talent_in") - pl.col("talent_out")).alias("net_transfer_talent"))
    )


def _team_strength(seasons: list[int], league: str) -> pl.DataFrame:
    """Per (season, team_id) with 10+ games: ``adj_em`` minus that season's mean over those teams."""
    rated = _current_team_ids(_load_ratings(seasons, league), league).filter(_D1)
    return rated.select("season", "team_id", pl.col("adj_em") - pl.col("adj_em").mean().over("season"))


def _labeled(seasons: list[int], league: str) -> pl.DataFrame:
    """Every team-season's transfer talent, ``prior_adj_em`` and realized ``em_delta`` (null if unrated)."""
    em = _team_strength(list(range(min(seasons) - 1, max(seasons) + 1)), league)
    prior = em.select(pl.col("season") + 1, "team_id", pl.col("adj_em").alias("prior_adj_em"))
    net = _net_transfer_talent(seasons, league)
    assert net.schema["team_id"] == em.schema["team_id"] == pl.Utf8
    return (
        net.join(prior, on=["season", "team_id"], how="left", validate="1:1")
        .join(em, on=["season", "team_id"], how="left", validate="1:1")
        .with_columns((pl.col("adj_em") - pl.col("prior_adj_em")).alias("em_delta"))
        .drop("adj_em")
    )


def _score_season(labeled: pl.DataFrame, season: int, features: list[str], alpha: float) -> pl.DataFrame:
    """``season``'s rows with ``pred_em_delta`` from a ridge on the ``_TRAIN_SEASONS`` seasons before it."""
    train = as_of_season_split(labeled, season).filter(  # the as-of boundary
        pl.col("season") >= season - _TRAIN_SEASONS
    )
    train = train.drop_nulls([*features, "em_delta"])
    score = labeled.filter(pl.col("season") == season)
    if train.height == 0:
        return score.with_columns(pl.lit(None, dtype=pl.Float64).alias("pred_em_delta"))
    beta = ridge_fit(train.select(features).to_numpy(), train["em_delta"].to_numpy(), alpha)
    pred = sum((float(b) * pl.col(c) for b, c in zip(beta[1:], features)), pl.lit(float(beta[0])))
    return score.with_columns(pred.alias("pred_em_delta"))


def mbb_transfer_impact(
    target_season: int | list[int],
    *,
    league: str = "mens",
    alpha: float = 1.0,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Net transfer talent and the projected change in team strength per team-season.

    ``pred_em_delta`` comes from a ridge of the realized change in adjusted margin on last season's
    margin and ``net_transfer_talent``, fitted per target season on the five seasons before it (fewer
    near the start of the data). Nothing a target season's games produce enters its own forecast except
    who has played for whom, and for which team most: an in-season call counts only the transfers who
    have appeared so far. The second part touches 59 player-seasons with minutes for two Division I
    teams (7 men, 52 women, mostly box scores filed under the wrong team).

    Out of sample the transfer term helps, modestly. Mean absolute error in points per 100 possessions
    (``tools/models/cbb_transfer_impact/evaluate.py``; 95% t intervals on the season means; the moves are
    those of the whole target season, more than a preseason forecast would know):

    ================== ======= ========= ============== ===== ==============================
    Targets            Seasons No change Mean reversion Model Model minus mean reversion
    ================== ======= ========= ============== ===== ==============================
    Men 2012-2026      15      6.23      6.02           5.86  -0.16 [-0.26, -0.05]
    Men 2022-2026      5       6.48      6.31           5.98  -0.33 [-0.62, -0.04]
    Women 2021-2026    6       7.59      7.54           7.29  -0.26 [-0.45, -0.06]
    ================== ======= ========= ============== ===== ==============================

    Only the 15-season row is firm. The other two rest on five and six seasons, and an exact sign-flip
    test over those seasons gives p = 0.06 for each. How many transfers came in adds nothing once
    ``net_transfer_talent`` is in the fit.

    The correlation with the realized change is about 0.35, so most of a team's change comes from
    elsewhere (freshmen, development, injuries, graduation). Read it as an association, not as what a
    transfer class caused. The box BPM weights were fitted on 2025-2026, later than most of these
    targets. With every player given his team's average value instead, the gain over mean reversion is
    smaller: men -0.11, women -0.18. That check still uses the fitted replacement levels (2014-2019
    for men, 2017-2021 for women), so it is not free of later information either.

    Args:
        target_season: Season (or list) to score, named by the year it ends.
        league: ``"mens"`` or ``"womens"``.
        alpha: Ridge L2 penalty on the two slopes.
        return_as_pandas: If True, return a pandas DataFrame; otherwise polars.

    Returns:
        One row per Division I (season, team_id) with a box score, moves or not: ``transfers_in`` and
        ``transfers_out`` (Int64), ``talent_in``, ``talent_out`` and ``net_transfer_talent``
        (Float64, points per 100 possessions), ``prior_adj_em`` (last season's adjusted margin minus
        the Division I mean; null for a team not rated last season) and ``pred_em_delta`` (the
        projected change in that margin; null without ``prior_adj_em`` or an earlier season to fit
        on). Departures count when the player is on another team the very next season.

    Raises:
        SeasonNotFoundError: If a season has no covered season before it (men 2006, women 2017 and
            earlier).
        ValueError: If ``league`` is not ``"mens"`` or ``"womens"``.

    Example:
        Quick start::

            from sportsdataverse.mbb import mbb_transfer_impact
            imp = mbb_transfer_impact(2026)
            imp.sort("net_transfer_talent", descending=True).head(10)

    See Also:
        * :func:`~sportsdataverse.mbb.mbb_team_ratings.mbb_team_ratings` -- the adjusted margins
        * `hoopR <https://hoopR.sportsdataverse.org>`_ -- men's basketball (R)
        * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball (R)
    """
    targets = _season_list(target_season, league)
    out = pl.DataFrame(schema=_IMPACT_SCHEMA)
    if targets:
        first = max(min(targets) - _TRAIN_SEASONS, _FIRST_SEASON[league] + 1)
        labeled = _labeled(list(range(first, max(targets) + 1)), league)
        scored = pl.concat([_score_season(labeled, s, _FEATURES, alpha) for s in targets])
        out = scored.select([pl.col(c).cast(t) for c, t in _IMPACT_SCHEMA.items()]).sort("season", "team_id")
    return out.to_pandas() if return_as_pandas else out
