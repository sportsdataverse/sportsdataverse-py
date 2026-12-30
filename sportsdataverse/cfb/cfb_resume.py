"""Rating-based résumé metrics for college football (T2.1 Phase 3).

Complements -- does not replace -- the record-based SOV/SOS in
:mod:`sportsdataverse.cfb.cfb_standings` with rating-based strength of schedule,
quality wins, game control, and (Task 3.2) wins-above-bubble. All metrics are
derived from :func:`cfb_ratings.cfb_ratings` (team strength) joined onto the
played schedule (opponents + margins). Two play-level companions take an
``efficiency_ratings`` input frame: :func:`dominance_ratings` (spread-neutral win
probability, schedule-adjusted) and :func:`rating_intervals` (``adj_net`` with a
game-resampling interval).

``load_cfb_schedule`` / ``cfb_ratings`` are imported at module scope so tests can
monkeypatch them on this module's namespace (same pattern as ``cfb_ratings``).
"""

from __future__ import annotations

import datetime
import warnings
from typing import Literal, overload

import numpy as np
import pandas as pd
import polars as pl
from scipy.sparse import coo_matrix
from scipy.sparse.csgraph import connected_components
from scipy.stats import norm

from sportsdataverse._common.ratings import id_text
from sportsdataverse.cfb.cfb_adjusted_epa import _ADJ_EPA_LAMBDA, _ADJ_REQUIRED, _fit_team_strengths, _prepare
from sportsdataverse.cfb.cfb_game_predict import _slope_buckets
from sportsdataverse.cfb.cfb_loaders import load_cfb_schedule
from sportsdataverse.cfb.cfb_prediction_constants import REFERENCE_SD_MIN_GAMES, PredictConfig, get_constants
from sportsdataverse.cfb.cfb_ratings import cfb_ratings

__all__ = ["cfb_resume", "dominance_ratings", "rating_intervals"]

_RESUME_SCHEMA: dict[str, pl.PolarsDataType] = {
    "season": pl.Int64,
    "team_id": pl.Utf8,
    "sos": pl.Float64,
    "sos_rank": pl.Int64,
    "quality_wins": pl.Int64,
    "game_control": pl.Float64,
    "wins_above_fixed_rating": pl.Float64,
}
#: Reference teams for the schedule-strength columns: the k-th best rated FBS team that season (0 = league average).
#: ``bubble`` is the 12th: a model benchmark the size of a 12-team field, not the committee's own cut.
_REFERENCES: dict[str, int] = {"top5": 5, "top25": 25, "bubble": 12, "average": 0}
_SPLITS = ("past", "remaining", "season")
_RESUME_SCHEMA.update({f"sos_{ref}_{split}": pl.Float64 for ref in _REFERENCES for split in _SPLITS})
_RESUME_SCHEMA.update({f"record_difficulty_{ref}": pl.Float64 for ref in _REFERENCES})
_RESUME_SCHEMA["wins_above_bubble"] = pl.Float64
_RESUME_SCHEMA.update(
    {
        "win_quality": pl.Float64,
        "loss_quality": pl.Float64,
        "expected_wins": pl.Float64,
        "luck": pl.Float64,
        "capped_margin_net": pl.Float64,
        "capped_margin_net_fbs": pl.Float64,
    }
)
#: Deprecated alias of ``wins_above_fixed_rating`` (ACC-0110): the legacy name read as wins above bubble,
#: which is ``wins_above_bubble``. Still returned, last, for one release.
_RESUME_SCHEMA["wab"] = pl.Float64
_RESUME_COLUMNS = list(_RESUME_SCHEMA)
#: Margin cap (points) of the capped-margin least-squares ratings, per variant: ``pooled`` (every non-FBS team is one
#: team) and ``fbs`` (FBS-vs-FBS games only). Chosen from {14, 17, 21, 24, 28} by 5-fold CV over 2014-2023
#: (``tools/validation/cfb_resume_gates.py d6``): 28 for both, held-out MAE 12.91 pooled / 12.89 FBS-only, falling
#: with every step of the cap, so the largest value on the grid won.
_MARGIN_CAPS: dict[str, float] = {"pooled": 28.0, "fbs": 28.0}
_POOLED_FCS = "fcs"

# Real load_cfb_schedule column names -> the normalized names the core consumes.
_SCHEDULE_RENAME = {
    "home_id": "home_team_id",
    "away_id": "away_team_id",
    "home_points": "home_score",
    "away_points": "away_score",
}


def _normalize_schedule(schedule: pl.DataFrame) -> pl.DataFrame:
    """Map the real loader's ``home_id`` / ``home_points`` names to the core's, and
    pin both team-id columns to ``Utf8`` (the ratings join-key dtype) at the boundary."""
    ren = {src: dst for src, dst in _SCHEDULE_RENAME.items() if src in schedule.columns}
    schedule = schedule.rename(ren)
    # id_text, not cast(Utf8): a float id (a null-filled concat) must read "401", never "401.0"
    return schedule.with_columns(id_text(schedule, "home_team_id"), id_text(schedule, "away_team_id"))


def _team_game_rows(schedule: pl.DataFrame, ratings: pl.DataFrame) -> pl.DataFrame:
    """Explode each completed game into two team-perspective rows + join opponent adj_net."""
    played = schedule.filter(pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null())
    home = played.select(
        pl.col("home_team_id").alias("team_id"),
        pl.col("away_team_id").alias("opp_team_id"),
        (pl.col("home_score") - pl.col("away_score")).cast(pl.Float64).alias("team_margin"),
        pl.when(pl.col("neutral_site") == True).then(0).otherwise(1).alias("hfa_sign"),  # noqa: E712
    )
    away = played.select(
        pl.col("away_team_id").alias("team_id"),
        pl.col("home_team_id").alias("opp_team_id"),
        (pl.col("away_score") - pl.col("home_score")).cast(pl.Float64).alias("team_margin"),
        pl.when(pl.col("neutral_site") == True).then(0).otherwise(-1).alias("hfa_sign"),  # noqa: E712
    )
    rows = pl.concat([home, away]).with_columns(team_won=pl.col("team_margin") > 0)
    opp = ratings.select(pl.col("team_id").alias("opp_team_id"), pl.col("adj_net").alias("opp_adj_net"))
    assert rows.schema["opp_team_id"] == opp.schema["opp_team_id"], (
        f"opponent join-key dtype {rows.schema['opp_team_id']} != ratings team_id {opp.schema['opp_team_id']}"
    )
    return rows.join(opp, on="opp_team_id", how="left")


def _poisson_binomial_tail(p: np.ndarray, k: int) -> float:
    """P(at least ``k`` successes) in independent trials with success probabilities ``p``: exact, by recursion."""
    dist = np.zeros(len(p) + 1)
    dist[0] = 1.0
    for q in p:
        dist[1:] = dist[1:] * (1.0 - q) + dist[:-1] * q
        dist[0] *= 1.0 - q
    return float(dist[k:].sum())


def _reference_ratings(ratings: pl.DataFrame, schedule: pl.DataFrame) -> dict[str, float | None]:
    """The k-th best rating among the season's rated FBS teams per reference (``None`` when fewer are rated).

    FBS membership comes from the schedule's ``home_division`` / ``away_division`` when it carries them; otherwise
    every rated team counts.
    """
    rated = ratings.filter(pl.col("adj_net").is_not_null())
    if {"home_division", "away_division"} <= set(schedule.columns):
        fbs = pl.concat(
            [
                schedule.filter(pl.col("home_division") == "fbs").select(team_id="home_team_id"),
                schedule.filter(pl.col("away_division") == "fbs").select(team_id="away_team_id"),
            ]
        ).unique()
        rated = rated.join(fbs, on="team_id", how="semi")
    values = sorted(rated["adj_net"].to_list(), reverse=True)
    return {ref: (0.0 if k == 0 else (values[k - 1] if len(values) >= k else None)) for ref, k in _REFERENCES.items()}


def _played(schedule: pl.DataFrame, as_of_date: datetime.date | None) -> pl.Expr:
    """True on completed games, before ``as_of_date`` when it is set (the calendar day, as ``cfb_ratings`` cuts it)."""
    played = pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null()
    if as_of_date is None:
        return played
    date_col = next((c for c in ("date", "start_date") if c in schedule.columns), None)
    if date_col is None:
        raise ValueError("cfb_resume: as_of_date needs a 'date' or 'start_date' column in the schedule")
    day = pl.col(date_col)
    day = day.str.slice(0, 10).str.to_date() if schedule.schema[date_col] == pl.Utf8 else day.cast(pl.Date)
    return played & (day < pl.lit(as_of_date))


def _reference_rows(
    ratings: pl.DataFrame,
    schedule: pl.DataFrame,
    config: PredictConfig,
    as_of_date: datetime.date | None,
    refs: dict[str, float | None],
) -> pl.DataFrame:
    """One row per (team, scheduled game) with ``played``, ``won`` and each reference team's win probability."""
    games = schedule.with_columns(_played=_played(schedule, as_of_date).fill_null(False))
    has_division = {"home_division", "away_division"} <= set(schedule.columns)
    neutral = pl.col("neutral_site") == True
    sides = [
        games.select(
            team_id=pl.col(f"{team}_team_id"),
            opp_team_id=pl.col(f"{opp}_team_id"),
            h=pl.when(neutral).then(0).otherwise(sign).cast(pl.Float64),
            played="_played",
            won=(pl.col(f"{team}_score") > pl.col(f"{opp}_score")).fill_null(False),
            **({"opp_fbs": (pl.col(f"{opp}_division") == "fbs").fill_null(False)} if has_division else {}),
        )
        for team, opp, sign in (("home", "away", 1), ("away", "home", -1))
    ]
    rows = pl.concat(sides).filter(pl.col("team_id").is_not_null())
    has_games = "games" in ratings.columns
    opp = ratings.select(opp_team_id="team_id", opp_r="adj_net", **({"opp_g": "games"} if has_games else {}))
    assert rows.schema["opp_team_id"] == opp.schema["opp_team_id"]
    own = ratings.select("team_id", self_r="adj_net", **({"self_g": "games"} if has_games else {}))
    assert rows.schema["team_id"] == own.schema["team_id"]
    rows = rows.join(opp, on="opp_team_id", how="left").join(own, on="team_id", how="left")
    opp_r, h = rows["opp_r"].to_numpy().astype(float), rows["h"].to_numpy()
    # The slope predict_margin serves, by games behind the noisier rating in the game: the opponent's for a fixed
    # reference team (a hypothetical team, so the rated team's own byes must not move it), the fewer of the two for
    # `self`. Counts past the top bucket (ratings pooled over seasons) take the top slope. The flat net_points_scale
    # (the whole curve's average, attenuated by early-season noise) only when the ratings carry no game counts: at
    # season's end it priced every reference team ~20% too close to its opponents (2026 week 13: the 12th-best FBS
    # team 11.7 points above average instead of 14.4), which lifted wins_above_bubble most for weak schedules.
    slope = {ref: np.full(rows.height, config.net_points_scale) for ref in ("ref", "self")}
    # no buckets (an empty slope_by_games) keeps the flat slope, as slope_for_games does
    buckets = _slope_buckets(config=config) if has_games else []
    if buckets:
        top = max(hi for _, hi, _ in buckets)
        opp_g = rows["opp_g"].cast(pl.Float64).to_numpy()
        self_g = rows["self_g"].cast(pl.Float64).to_numpy()
        # np.minimum keeps a missing count missing (no bucket -> the flat slope); fmin takes the side that is known
        for ref, games in (("ref", np.minimum(opp_g, top)), ("self", np.minimum(np.fmin(self_g, opp_g), top))):
            for lo, hi, s in buckets:
                slope[ref] = np.where((games >= lo) & (games <= hi), s, slope[ref])
    # A reference team has no rating error of its own, so its games are narrower than a forecast's once the opponent's
    # rating rests on enough games. Fewer games, no counts or the flat slope keep the forecast width (it was fit with them).
    ref_sd = np.full(rows.height, config.margin_sd)
    if buckets and config.reference_margin_sd is not None:
        settled = rows["opp_g"].cast(pl.Float64).to_numpy() >= REFERENCE_SD_MIN_GAMES
        ref_sd = np.where(settled, config.reference_margin_sd, ref_sd)
    # An unrated opponent is a sure win only when it is not FBS (from the division columns when the schedule has
    # them); an unrated FBS opponent (say, early in a season) has no probability and is left out.
    fcs = ~rows["opp_fbs"].to_numpy() if "opp_fbs" in rows.columns else np.ones(rows.height, dtype=bool)
    # `self` is the team's own rating (expected wins and luck); an unrated team has no probability at all.
    self_r = rows["self_r"].to_numpy().astype(float)
    for ref, r_ref in [*refs.items(), ("self", self_r)]:
        if r_ref is None:  # fewer rated teams than the reference needs: every column for it is null
            rows = rows.with_columns(pl.lit(None, dtype=pl.Float64).alias(f"_p_{ref}"))
            continue
        margin = slope["self" if ref == "self" else "ref"] * (r_ref - opp_r) + h * config.hfa_points
        width = config.margin_sd if ref == "self" else ref_sd
        prob = np.where(np.isnan(opp_r), np.where(fcs, 1.0, np.nan), norm.cdf(margin / width))
        if ref == "self":
            prob = np.where(np.isnan(self_r), np.nan, prob)
        rows = rows.with_columns(pl.Series(f"_p_{ref}", prob, dtype=pl.Float64).fill_nan(None))
    return rows


def _record_difficulty(past_rows: pl.DataFrame, refs: dict[str, float | None]) -> pl.DataFrame:
    """Per team and reference: P(the reference team wins at least as many of the past games as the team did)."""
    out: dict[str, list] = {"team_id": [], **{f"record_difficulty_{ref}": [] for ref in _REFERENCES}}
    for (team,), g in past_rows.group_by("team_id"):
        out["team_id"].append(team)
        for ref in _REFERENCES:
            known = g.filter(pl.col(f"_p_{ref}").is_not_null())  # games with a probability
            tail = (
                None
                if refs[ref] is None
                else _poisson_binomial_tail(known[f"_p_{ref}"].to_numpy(), int(known["won"].sum()))
            )
            out[f"record_difficulty_{ref}"].append(tail)
    schema = {"team_id": pl.Utf8, **{f"record_difficulty_{ref}": pl.Float64 for ref in _REFERENCES}}
    return pl.DataFrame(out, schema=schema)


def _schedule_strength(
    ratings: pl.DataFrame,
    schedule: pl.DataFrame,
    config: PredictConfig,
    as_of_date: datetime.date | None,
) -> pl.DataFrame:
    """Reference-team schedule strength, record difficulty and wins above bubble, one row per team.

    For a reference team of rating ``r_ref`` against opponent ``j`` at the rated team's site ``h`` (+1 home, -1 away,
    0 neutral): ``P = Phi((slope * (r_ref - r_j) + h * hfa_points) / margin_sd)``, ``slope`` the games-played slope
    :func:`cfb_game_predict.predict_margin` serves for the opponent's ``games`` (the fewer of the two teams' for the
    team's own rating; the top bucket past its bound; ``net_points_scale`` when the ratings carry no ``games``), and
    ``reference_margin_sd`` for ``margin_sd`` where the opponent's rating rests on 8 or more games. An
    unrated opponent that is not FBS is a win, ``P = 1``; an unrated FBS opponent is left out. ``past`` games are
    completed ones before ``as_of_date`` (every completed game when it is ``None``); ``remaining`` the rest of the
    schedule.
    """
    refs = _reference_ratings(ratings, schedule)
    rows = _reference_rows(ratings, schedule, config, as_of_date, refs)
    past = pl.col("played") == True
    aggs: list[pl.Expr] = []
    for ref in _REFERENCES:
        p = pl.col(f"_p_{ref}")
        aggs += [
            p.filter(past).mean().alias(f"sos_{ref}_past"),
            p.filter(~past).mean().alias(f"sos_{ref}_remaining"),
            p.mean().alias(f"sos_{ref}_season"),
        ]
    won, bubble, own = pl.col("won") == True, pl.col("_p_bubble"), pl.col("_p_self")
    scored = past & bubble.is_not_null()
    wab = won.filter(scored).sum().cast(pl.Float64) - bubble.filter(scored).sum()
    # Win / loss quality split wins_above_bubble exactly: win_quality - loss_quality == wins_above_bubble.
    bubble_aggs = {
        "wins_above_bubble": wab,
        "win_quality": (1.0 - bubble).filter(scored & won).sum(),
        "loss_quality": bubble.filter(scored & ~won).sum(),
    }
    if refs["bubble"] is None:
        bubble_aggs = {k: pl.lit(None, dtype=pl.Float64) for k in bubble_aggs}
    self_scored = past & own.is_not_null()
    expected = pl.when(own.is_not_null().any()).then(own.filter(self_scored).sum())
    out = rows.group_by("team_id").agg(
        *aggs,
        **bubble_aggs,
        expected_wins=expected,
        luck=won.filter(self_scored).sum().cast(pl.Float64) - expected,
    )
    out = out.with_columns(pl.col(*bubble_aggs, "expected_wins", "luck").cast(pl.Float64))
    return out.join(_record_difficulty(rows.filter(past), refs), on="team_id", how="left")


def _capped_margin_ratings(
    schedule: pl.DataFrame, as_of_date: datetime.date | None, cap: float, *, fbs_only: bool
) -> tuple[pl.DataFrame, float]:
    """Least-squares point ratings from margins clipped to ``[-cap, cap]``: ``(frame, hfa)``.

    ``margin_home = r_home - r_away + hfa * home`` (``home`` 0 at a neutral site) over the completed games (before
    ``as_of_date`` when it is set), ratings centered on the FBS mean. ``fbs_only`` keeps FBS-vs-FBS games; otherwise
    every non-FBS team is pooled into one team, which gets no output row. Without division columns every team
    counts as FBS. ``frame``: ``team_id`` (Utf8), ``rating`` (Float64); empty (and ``hfa`` NaN) while the games do
    not yet link every team to every other (early in a season), since separate groups have no common scale.
    """
    empty = pl.DataFrame(schema={"team_id": pl.Utf8, "rating": pl.Float64})
    games = schedule.filter(_played(schedule, as_of_date).fill_null(False))
    if {"home_division", "away_division"} <= set(games.columns):
        home_fbs, away_fbs = pl.col("home_division") == "fbs", pl.col("away_division") == "fbs"
        if fbs_only:
            games = games.filter(home_fbs & away_fbs)
        else:
            games = games.with_columns(
                home_team_id=pl.when(home_fbs).then("home_team_id").otherwise(pl.lit(_POOLED_FCS)),
                away_team_id=pl.when(away_fbs).then("away_team_id").otherwise(pl.lit(_POOLED_FCS)),
            )
    # A game between two pooled non-FBS teams says nothing about anyone's rating.
    games = games.filter(
        pl.col("home_team_id").is_not_null()
        & pl.col("away_team_id").is_not_null()
        & (pl.col("home_team_id") != pl.col("away_team_id"))
    )
    if games.height == 0:
        return empty, float("nan")
    home, away = games["home_team_id"].to_list(), games["away_team_id"].to_list()
    teams = sorted(set(home) | set(away))
    col = {t: i for i, t in enumerate(teams)}
    hi, ai = np.array([col[t] for t in home]), np.array([col[t] for t in away])
    graph = coo_matrix((np.ones(len(hi)), (hi, ai)), shape=(len(teams), len(teams)))
    if connected_components(graph, directed=False)[0] > 1:
        return empty, float("nan")
    rows = np.arange(games.height)
    x = np.zeros((games.height, len(teams) + 1))
    x[rows, hi] = 1.0
    x[rows, ai] = -1.0
    x[:, -1] = ~games["neutral_site"].fill_null(False).to_numpy().astype(bool)
    y = np.clip((games["home_score"] - games["away_score"]).cast(pl.Float64).to_numpy(), -cap, cap)
    # Minimum-norm least squares: the ratings are fixed up to a constant, removed by centering on the FBS mean below.
    beta = np.linalg.lstsq(x, y, rcond=None)[0]
    fbs = np.array([t != _POOLED_FCS for t in teams])
    if not fbs.any():
        return empty, float(beta[-1])
    rating = beta[:-1][fbs] - beta[:-1][fbs].mean()
    return pl.DataFrame({"team_id": np.array(teams)[fbs], "rating": rating}, schema=empty.schema), float(beta[-1])


def _resume_core(
    ratings: pl.DataFrame,
    schedule: pl.DataFrame,
    config: PredictConfig,
    season_value: int | None,
    as_of_date: datetime.date | None = None,
) -> pl.DataFrame:
    """Aggregate the per-team résumé metrics from ratings + a normalized schedule."""
    rows = _team_game_rows(schedule, ratings)
    if rows.height == 0:
        return pl.DataFrame(schema=_RESUME_SCHEMA)

    # game_control = mean postgame win-expectancy Phi(team_margin / margin_sd); the same
    # Gaussian as win_prob_from_margin, computed vectorized over the played games.
    control = norm.cdf(rows["team_margin"].to_numpy() / config.margin_sd)

    # WAB: expected wins of a bubble-quality team (bubble_adj_net) playing this schedule.
    # Mirrors predict_margin/win_prob_from_margin, but the HFA is applied on the team's
    # ACTUAL home/away side (hfa_sign in {+1, -1, 0}), so a team's road games correctly
    # deny the bubble team home advantage (the design note's always-home form would
    # over-credit away games). nan where the opponent is unrated -> excluded from WAB.
    opp = rows["opp_adj_net"].to_numpy()
    rated = ~np.isnan(opp)
    bubble_margin = config.net_points_scale * (
        (config.bubble_adj_net - opp) + rows["hfa_sign"].to_numpy() * 2.0 * config.hfa_epa
    )
    bubble_wp = norm.cdf(bubble_margin / config.margin_sd)
    rows = rows.with_columns(
        pl.Series("_control", control, dtype=pl.Float64),
        pl.Series("_bubble_wp", bubble_wp, dtype=pl.Float64),
        pl.Series("_rated", rated, dtype=pl.Boolean),
    )

    capped = {
        variant: _capped_margin_ratings(schedule, as_of_date, cap, fbs_only=variant == "fbs")[0]
        for variant, cap in _MARGIN_CAPS.items()
    }
    agg = (
        rows.group_by("team_id")
        .agg(
            pl.col("opp_adj_net").mean().alias("sos"),
            ((pl.col("team_won") == True) & (pl.col("opp_adj_net") >= config.quality_win_threshold))  # noqa: E712
            .sum()
            .cast(pl.Int64)
            .alias("quality_wins"),
            pl.col("_control").mean().alias("game_control"),
            (
                ((pl.col("team_won") == True) & (pl.col("_rated") == True)).sum().cast(pl.Float64)  # noqa: E712
                - pl.col("_bubble_wp").filter(pl.col("_rated") == True).sum()  # noqa: E712
            ).alias("wins_above_fixed_rating"),
        )
        .with_columns(
            pl.col("wins_above_fixed_rating").alias("wab"),
            pl.lit(season_value).cast(pl.Int64).alias("season"),
            pl.col("sos").rank(method="dense", descending=True).cast(pl.Int64).alias("sos_rank"),
        )
        .join(_schedule_strength(ratings, schedule, config, as_of_date), on="team_id", how="left")
        .join(capped["pooled"].rename({"rating": "capped_margin_net"}), on="team_id", how="left")
        .join(capped["fbs"].rename({"rating": "capped_margin_net_fbs"}), on="team_id", how="left")
        .select(_RESUME_COLUMNS)
        .sort("sos_rank", "team_id")
    )
    return agg


@overload
def cfb_resume(
    seasons: int | list[int],
    *,
    as_of_date: datetime.date | None = ...,
    era: str = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
@overload
def cfb_resume(
    seasons: int | list[int],
    *,
    as_of_date: datetime.date | None = ...,
    era: str = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
def cfb_resume(
    seasons: int | list[int],
    *,
    as_of_date: datetime.date | None = None,
    era: str = "modern",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Rating-based résumé metrics: SoS, quality wins, game control, wins-above-bubble.

    For each team, joins every played opponent to its :func:`cfb_ratings.cfb_ratings`
    strength and rolls the games up into:

    - ``sos`` -- mean opponent ``adj_net`` over played games (rating-based strength
      of schedule; complements the record-based SOV/SOS in ``cfb_standings``).
    - ``quality_wins`` -- count of wins over opponents with ``adj_net`` at or above
      the era ``quality_win_threshold``.
    - ``game_control`` -- mean postgame win expectancy ``Phi(actual_margin /
      margin_sd)``, i.e. how *dominant* the results were, not just win/loss.
    - ``wins_above_fixed_rating`` -- wins above a fixed rating: actual wins minus
      the expected wins of a team rated ``bubble_adj_net`` (0.0 in the modern era,
      an average team) playing the same schedule, priced the original flat way (the
      flat ``net_points_scale`` slope, ``2 * hfa_epa`` home field on the team's
      actual side). Not a bubble measure: ``wins_above_bubble`` is. ``wab`` is a
      deprecated alias of it, returned for one more release.
    - reference-team schedule strength, record difficulty and
      ``wins_above_bubble``: the win probability of a fixed reference team (the
      5th, 25th or 12th-best rated FBS team, or an average one) on the team's
      schedule, ``Phi((slope * (r_ref - r_opp) + h * hfa_points) / margin_sd)``,
      ``slope`` the games-played slope :func:`cfb_game_predict.predict_margin`
      uses for the opponent's games played (the fewer of the two teams' for
      ``expected_wins``; the flat ``net_points_scale`` when the ratings carry
      no ``games``). Against an opponent rated on 8 or more games the fixed
      reference teams use the narrower ``reference_margin_sd`` (they carry no
      rating error of their own). ``as_of_date`` splits completed from remaining games for
      these columns only; the columns above use every completed game. The reference
      ratings come from the ratings passed in (pooled when several seasons are).
    - ``win_quality`` / ``loss_quality`` -- over the completed games, the sum
      across wins of the 12th-best team's probability of losing that game, and
      across losses of its probability of winning it (larger = worse losses);
      ``win_quality - loss_quality`` equals ``wins_above_bubble``.
    - ``expected_wins`` / ``luck`` -- the team's own-rating win probabilities
      summed over its completed games (the same model, ``r_ref`` = the team's
      ``adj_net``), and wins minus that.
    - ``capped_margin_net`` / ``capped_margin_net_fbs`` -- a points rating by
      least squares on game margins clipped to a cap chosen by cross-validation
      (home field fitted, FBS mean 0), over the completed games: every non-FBS
      opponent pooled into one team, or FBS-vs-FBS games only. An extra view of
      strength; the game predictions stay on ``adj_net``.

    Args:
        seasons: A single season or list of seasons.
        as_of_date: Leakage boundary forwarded to :func:`cfb_ratings.cfb_ratings`
            (ratings use only games before this date). ``None`` uses the full season.
        era: Era key into :data:`cfb_prediction_constants.CFB_CONSTANTS`.
        return_as_pandas: If True, return a pandas DataFrame; otherwise polars.

    Returns:
        One row per team: ``season``, ``team_id`` (Utf8), ``sos``, ``sos_rank``
        (Int64 dense rank, best = 1), ``quality_wins`` (Int64), ``game_control``
        (Float64), ``wins_above_fixed_rating`` (Float64), then the reference-team columns (Float64): for
        each reference ``top5`` / ``top25`` / ``bubble`` (the 5th / 25th / 12th-best
        rated FBS team) / ``average`` (rating 0), ``sos_<ref>_past`` /
        ``_remaining`` / ``_season`` (the reference team's mean win probability over
        completed, unplayed and all games, at the team's site, an FCS opponent a sure
        win) and ``record_difficulty_<ref>`` (the probability it wins at least as many
        of the completed games as the team did), and ``wins_above_bubble`` (wins minus
        the 12th-best team's expected wins), ``win_quality``, ``loss_quality``,
        ``expected_wins`` and ``luck`` (these two null for an unrated team),
        ``capped_margin_net`` and ``capped_margin_net_fbs`` (points per game
        against an average FBS team on a neutral field; null for a non-FBS team,
        and for every team while the games do not yet link all of them).
        Last, ``wab``: a deprecated copy of ``wins_above_fixed_rating``, dropped in
        the next release. Zero-row (typed) when no games are available.

    Example:
        Quick start::

            from sportsdataverse.cfb.cfb_resume import cfb_resume
            resume = cfb_resume(2023)
            resume.sort("sos_rank").head()

    See Also:
        * `cfbfastR`_ -- the R companion whose résumé/SoS surface this mirrors.

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    season_list = [seasons] if isinstance(seasons, int) else list(seasons)
    # cfb_ratings takes a RatingsConfig, not an era; era feeds get_constants below.
    ratings = cfb_ratings(seasons, as_of_date=as_of_date)
    schedule = load_cfb_schedule(season_list)
    if ratings.is_empty() or schedule.is_empty():
        empty = pl.DataFrame(schema=_RESUME_SCHEMA)
        return empty.to_pandas() if return_as_pandas else empty

    schedule = _normalize_schedule(schedule)
    season_value = season_list[0] if len(season_list) == 1 else None
    out = _resume_core(ratings, schedule, get_constants(era), season_value, as_of_date)
    return out.to_pandas() if return_as_pandas else out


_DOMINANCE_SCHEMA: dict[str, pl.PolarsDataType] = {
    "team_id": pl.Utf8,
    "plays": pl.Int64,
    "dominance": pl.Float64,
    "adj_dominance": pl.Float64,
}
_INTERVAL_SCHEMA: dict[str, pl.PolarsDataType] = {
    "team_id": pl.Utf8,
    "games": pl.Int64,
    "adj_net": pl.Float64,
    "adj_net_lo": pl.Float64,
    "adj_net_hi": pl.Float64,
}


_MIN_INTERVAL_GAMES = 3
_INTERVAL_EXPERIMENTAL_MSG = (
    "rating_intervals is experimental: it failed its pre-registered coverage gate (the odd-half 80% interval held the "
    "even-half refit 49% of the time, against a 75-85% band). Treat adj_net_lo / adj_net_hi as a rough sampling range "
    "of the team's own games, not a forecast or confidence interval; do not publish them."
)


def _fit_strengths(clean: pl.DataFrame, resp: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The adjusted-EPA engine's offense / defense strengths with ``resp`` as the per-play response."""
    offense, defense, _ = _fit_team_strengths(clean.with_columns(EPA=pl.col(resp)), _ADJ_EPA_LAMBDA)
    return offense, defense


def _team_games(clean: pl.DataFrame, offense: pl.DataFrame, defense: pl.DataFrame, resp: str) -> pl.DataFrame:
    """One row per team-game: ``adj_off`` (the team's mean ``resp`` on offense minus the opponent defense's strength)
    and ``adj_def`` (its mean ``resp`` allowed minus the opponent offense's strength); null on a side with no play."""
    off = (
        clean.group_by("game_id", "pos_team_id", "def_pos_team_id")
        .agg(_v=pl.col(resp).mean())
        .join(defense, left_on="def_pos_team_id", right_on="team_id", how="left")
        .select("game_id", team_id="pos_team_id", adj_off=pl.col("_v") - pl.col("adjmodelDef"))
    )
    dfn = (
        clean.group_by("game_id", "def_pos_team_id", "pos_team_id")
        .agg(_v=pl.col(resp).mean())
        .join(offense, left_on="pos_team_id", right_on="team_id", how="left")
        .select("game_id", team_id="def_pos_team_id", adj_def=pl.col("_v") - pl.col("adjmodelOff"))
    )
    assert off.schema["team_id"] == dfn.schema["team_id"]
    return off.join(dfn, on=["game_id", "team_id"], how="full", coalesce=True)


def _row_mean(a: np.ndarray) -> np.ndarray[tuple[int, ...], np.dtype[np.float64]]:
    """Average the last axis for either a team's games or one row per bootstrap draw.

    Keep NaN where all opponent strengths are missing. A single game vector
    yields a zero-dimensional array, while sampled games yield a vector.
    """
    n = (~np.isnan(a)).sum(axis=-1)
    means: np.ndarray[tuple[int, ...], np.dtype[np.float64]] = np.full(n.shape, np.nan, dtype=np.float64)
    np.divide(np.nansum(a, axis=-1), n, out=means, where=n > 0)
    return means


def _net_intervals(games: pl.DataFrame, n_boot: int, level: float, seed: int) -> pl.DataFrame:
    """Per team: ``mean(adj_off) - mean(adj_def)`` over its games and a ``level`` percentile interval from ``n_boot``
    resamples of its games (with replacement; the fitted opponent strengths are held fixed)."""
    rng = np.random.default_rng(seed)
    q = [(1.0 - level) / 2.0, (1.0 + level) / 2.0]
    out: dict[str, list] = {name: [] for name in _INTERVAL_SCHEMA}
    for (team,), g in games.sort("team_id", "game_id").group_by("team_id", maintain_order=True):
        off, dfn = g["adj_off"].to_numpy().astype(float), g["adj_def"].to_numpy().astype(float)
        idx = rng.integers(0, g.height, size=(n_boot, g.height))
        draws = _row_mean(off[idx]) - _row_mean(dfn[idx])
        lo, hi = np.nanquantile(draws, q) if not np.isnan(draws).all() else (np.nan, np.nan)
        point = float(_row_mean(off) - _row_mean(dfn))
        for name, value in zip(_INTERVAL_SCHEMA, (team, g.height, point, lo, hi), strict=True):
            out[name].append(value)
    return pl.DataFrame(out, schema=_INTERVAL_SCHEMA).fill_nan(None)


def dominance_ratings(plays: pl.DataFrame) -> pl.DataFrame:
    """One row per team: how far ahead it kept games, by spread-neutral win probability, raw and schedule-adjusted.

    Over the adjusted-EPA engine's plays (pass and rush plays with EPA that are not garbage time by the score-margin
    rule, as :func:`sportsdataverse.cfb.cfb_ratings.efficiency_ratings` keeps them) that carry ``wp_before_naive``:
    ``dominance`` is the mean pregame-spread-free win probability from the team's side (its own on offense, one minus
    the opponent's on defense). ``adj_dominance`` is the same quantity schedule-adjusted the way ``adj_net`` is: the
    engine's offense / defense ridge refit with ``wp_before_naive`` as the response, each game's offense value minus
    the opponent defense's fitted strength and defense value minus the opponent offense's, then the mean over games of
    the offense side minus that of the defense side (0 = an average team against an average schedule). Over
    2014-2023 its split-half (odd vs even games) Spearman-Brown reliability averaged 0.75
    (``tools/validation/cfb_resume_gates.py d5``).

    Args:
        plays: A cfbfastR-schema play-by-play frame with the
            :func:`~sportsdataverse.cfb.cfb_ratings.efficiency_ratings` columns plus ``wp_before_naive``, already
            filtered to the games (and as-of date) wanted; this function is pure.

    Returns:
        A ``polars.DataFrame``, one row per ``team_id`` (Utf8): ``plays`` (Int64, the team's kept plays on offense and
        defense), ``dominance`` (Float64, 0-1) and ``adj_dominance`` (Float64). Zero-row (typed) when no play is kept.

    Raises:
        KeyError: If ``plays`` is missing a required column.

    Example:
        Quick start::

            from sportsdataverse.cfb.cfb_resume import dominance_ratings
            dominance = dominance_ratings(pbp)
            dominance.sort("adj_dominance", descending=True).head()
    """
    _, clean = _prepare(plays, (*_ADJ_REQUIRED, "wp_before_naive"), None)
    clean = clean.filter(pl.col("wp_before_naive").is_not_null())
    if clean.height == 0:
        return pl.DataFrame(schema=_DOMINANCE_SCHEMA)
    offense, defense = _fit_strengths(clean, "wp_before_naive")
    adjusted = (
        _team_games(clean, offense, defense, "wp_before_naive")
        .group_by("team_id")
        .agg(adj_dominance=pl.col("adj_off").mean() - pl.col("adj_def").mean())
    )
    wp = pl.col("wp_before_naive")
    view = pl.concat([clean.select(team_id="pos_team_id", _v=wp), clean.select(team_id="def_pos_team_id", _v=1.0 - wp)])
    raw = view.group_by("team_id").agg(plays=pl.len().cast(pl.Int64), dominance=pl.col("_v").mean())
    return raw.join(adjusted, on="team_id", how="left").select(list(_DOMINANCE_SCHEMA)).sort("team_id")


def rating_intervals(plays: pl.DataFrame, *, n_boot: int = 500, level: float = 0.8, seed: int = 0) -> pl.DataFrame:
    """One row per team: the adjusted-EPA net rating with a game-resampling interval (EXPERIMENTAL).

    **Experimental.** This failed its pre-registered coverage gate: over 2014-2023 the 80% interval from a team's
    odd games held the refit on its even games 49% of the time (632 of 1,293 team-seasons), against a 75-85% band.
    It is kept as a rough sampling range of the team's own games, emits a ``UserWarning`` when called, and stays
    out of published datasets until a re-registered version passes. ``adj_net`` itself is unaffected.

    ``adj_net`` is the :func:`sportsdataverse.cfb.cfb_ratings.efficiency_ratings` figure (each game's offense EPA per
    play minus the opponent defense's fitted strength, its defense minus the opponent offense's, averaged over games,
    offense minus defense). The interval resamples the team's games with replacement ``n_boot`` times and takes the
    ``level`` central percentile range of the recomputed net. The opponent strengths stay at the season fit, so the
    interval carries the team's game-to-game noise, not the uncertainty in its opponents' ratings. It is not a
    forecast range: an exact interval for the mean would hold the other half's refit about 64% of the time (that half
    has its own noise), so this one is also narrower than the game-to-game noise alone implies
    (``tools/validation/cfb_resume_gates.py d7``). A team
    with fewer than 3 games has no interval.

    Args:
        plays: The :func:`~sportsdataverse.cfb.cfb_ratings.efficiency_ratings` input frame (already filtered to the
            games and as-of date wanted; this function is pure).
        n_boot: Resamples per team.
        level: Central coverage of the interval (0.8 = the 10th to the 90th percentile).
        seed: Seed of the resampling, for a reproducible interval.

    Returns:
        A ``polars.DataFrame``, one row per ``team_id`` (Utf8): ``games`` (Int64), ``adj_net``, ``adj_net_lo``,
        ``adj_net_hi`` (Float64; null below 3 games). Zero-row (typed) when no play is kept.

    Raises:
        KeyError: If ``plays`` is missing a required column.

    Example:
        Quick start::

            from sportsdataverse.cfb.cfb_resume import rating_intervals
            intervals = rating_intervals(pbp)
            intervals.sort("adj_net", descending=True).head()
    """
    warnings.warn(_INTERVAL_EXPERIMENTAL_MSG, UserWarning, stacklevel=2)
    _, clean = _prepare(plays, _ADJ_REQUIRED, None)
    if clean.height == 0:
        return pl.DataFrame(schema=_INTERVAL_SCHEMA)
    offense, defense = _fit_strengths(clean, "EPA")
    out = _net_intervals(_team_games(clean, offense, defense, "EPA"), n_boot, level, seed)
    # one or two games give one or three possible resampled means: no interval
    few = pl.col("games") < _MIN_INTERVAL_GAMES
    return out.with_columns(pl.when(few).then(None).otherwise(pl.col(c)).alias(c) for c in ("adj_net_lo", "adj_net_hi"))
