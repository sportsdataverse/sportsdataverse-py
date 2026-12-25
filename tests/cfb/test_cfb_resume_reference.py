"""Reference-team schedule strength, record difficulty and wins above bubble on the real 2023 season.

Fixtures (tests/fixtures/cfb_prediction): ``pbp_2023_sample.parquet`` -> ``efficiency_ratings``; ``results_2023.parquet``
(every 2023 game, all divisions).
"""

from __future__ import annotations

import dataclasses
import datetime
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from scipy.stats import norm

from sportsdataverse.cfb.cfb_game_predict import slope_for_games
from sportsdataverse.cfb.cfb_prediction_constants import REFERENCE_SD_MIN_GAMES, get_constants
from sportsdataverse.cfb.cfb_ratings import efficiency_ratings
from sportsdataverse.cfb.cfb_resume import (
    _REFERENCES,
    _normalize_schedule,
    _poisson_binomial_tail,
    _reference_ratings,
    _reference_rows,
    _resume_core,
)

_FIX = Path(__file__).resolve().parents[1] / "fixtures" / "cfb_prediction"
_CFG = get_constants("modern")
# Michigan (15-0), Washington (14-1), Iowa (10-4)
_TEAMS = ("130", "264", "2294")


@pytest.fixture(scope="module")
def ratings() -> pl.DataFrame:
    return efficiency_ratings(pl.read_parquet(_FIX / "pbp_2023_sample.parquet")).select("team_id", "adj_net")


@pytest.fixture(scope="module")
def schedule() -> pl.DataFrame:
    return _normalize_schedule(pl.read_parquet(_FIX / "results_2023.parquet"))


@pytest.fixture(scope="module")
def resume(ratings: pl.DataFrame, schedule: pl.DataFrame) -> pl.DataFrame:
    return _resume_core(ratings, schedule, _CFG, 2023)


def _width(opp_games: int) -> float:
    """A fixed reference team's margin width: the narrower one once the opponent's rating rests on 8 games."""
    return _CFG.reference_margin_sd if opp_games >= REFERENCE_SD_MIN_GAMES else _CFG.margin_sd


def _games(
    ratings: pl.DataFrame, schedule: pl.DataFrame, team: str, r_ref: float, *, slope_by=None, width_by=None
) -> tuple[np.ndarray, int]:
    """The team's completed games: the reference team's win probability in each (written out again) and its wins.

    ``slope_by(team, opp)`` gives each game's points slope; the flat ``net_points_scale`` when it is ``None``.
    ``width_by(opp)`` gives each game's margin width; ``margin_sd`` when it is ``None``.
    """
    p, wins = [], 0
    rmap = dict(zip(ratings["team_id"].to_list(), ratings["adj_net"].to_list(), strict=True))
    for g in schedule.filter((pl.col("home_team_id") == team) | (pl.col("away_team_id") == team)).iter_rows(named=True):
        home = g["home_team_id"] == team
        opp = g["away_team_id"] if home else g["home_team_id"]
        h = 0.0 if g["neutral_site"] else (1.0 if home else -1.0)
        mine, theirs = (g["home_score"], g["away_score"]) if home else (g["away_score"], g["home_score"])
        wins += int(mine > theirs)
        r_opp = rmap.get(opp)
        if r_opp is None:
            p.append(1.0)
            continue
        slope = _CFG.net_points_scale if slope_by is None else slope_by(team, opp)
        width = _CFG.margin_sd if width_by is None else width_by(opp)
        p.append(norm.cdf((slope * (r_ref - r_opp) + h * _CFG.hfa_points) / width))
    return np.array(p), wins


_TOP = 20  # the top games-played bucket's upper bound ("8-20")


def test_reference_slope_follows_games_played(schedule) -> None:
    """With game counts on the ratings, each game takes the games-played slope ``predict_margin`` serves: the
    opponent's count for a fixed reference team, the fewer of the two for the team's own rating, the top bucket past
    its bound. Not the flat ``net_points_scale``, the whole curve's average, which priced every reference team ~20%
    too close to its opponents at season's end and inflated wins_above_bubble."""
    full = efficiency_ratings(pl.read_parquet(_FIX / "pbp_2023_sample.parquet")).select("team_id", "adj_net", "games")
    mich = schedule.filter((pl.col("home_team_id") == "130") | (pl.col("away_team_id") == "130"))
    rated = set(full["team_id"].to_list())
    opps = [a if h == "130" else h for h, a in zip(mich["home_team_id"], mich["away_team_id"], strict=True)]
    opps = [o for o in opps if o in rated]
    # both sides of each bucket edge (3|4, 7|8), the top bound (20) and a pooled count past it (25) on Michigan's
    # opponents; Michigan itself on 5, which may move only its own expected wins, never a fixed reference's odds
    edges = (3, 4, 7, 8, 20, 25)
    assert len(opps) >= len(edges)
    counts = {**dict(zip(opps, edges, strict=False)), "130": 5}
    full = full.with_columns(
        games=pl.col("team_id").replace_strict(counts, default=pl.col("games"), return_dtype=pl.Int64)
    )
    gmap = dict(zip(full["team_id"].to_list(), full["games"].to_list(), strict=True))
    assert len({slope_for_games(c) for c in (3, 4, 7, 8)}) == 4

    refs = _reference_ratings(full, schedule)
    rows = _reference_rows(full, schedule, _CFG, None, refs).filter(pl.col("team_id") == "130")
    checked = 0
    for r in rows.iter_rows(named=True):
        if r["opp_r"] is None:  # FCS: a sure win whatever the slope
            continue
        g = gmap[r["opp_team_id"]]
        for col, r_ref, s, width in (
            ("_p_bubble", refs["bubble"], slope_for_games(min(g, _TOP)), _width(g)),
            ("_p_self", r["self_r"], slope_for_games(min(g, 5)), _CFG.margin_sd),
        ):
            want = norm.cdf((s * (r_ref - r["opp_r"]) + r["h"] * _CFG.hfa_points) / width)
            assert r[col] == pytest.approx(want, abs=1e-12), (g, col)
        checked += 1
    assert checked == len(opps)

    # On the real counts: wins_above_bubble is the written-out sum with the opponent's slope, and it moved off the
    # flat-slope value for every team checked.
    real = efficiency_ratings(pl.read_parquet(_FIX / "pbp_2023_sample.parquet")).select("team_id", "adj_net", "games")
    g0 = dict(zip(real["team_id"].to_list(), real["games"].to_list(), strict=True))
    got = _resume_core(real, schedule, _CFG, 2023)
    flat = _resume_core(real.drop("games"), schedule, _CFG, 2023)
    bubble = _reference_ratings(real, schedule)["bubble"]
    for team in _TEAMS:
        p, wins = _games(
            real,
            schedule,
            team,
            bubble,
            slope_by=lambda _t, o: slope_for_games(min(g0[o], _TOP)),
            width_by=lambda o: _width(g0[o]),
        )
        row = got.filter(pl.col("team_id") == team).row(0, named=True)
        assert row["wins_above_bubble"] == pytest.approx(wins - p.sum(), abs=1e-12)
        assert row["sos_bubble_past"] == pytest.approx(p.mean(), abs=1e-12)
        before = flat.filter(pl.col("team_id") == team)["wins_above_bubble"].item()
        assert abs(row["wins_above_bubble"] - before) > 0.05


def test_no_slope_buckets_keeps_the_flat_slope(schedule) -> None:
    """An era with an empty ``slope_by_games`` prices every game at the flat scale, as ``slope_for_games`` does."""
    from dataclasses import replace

    real = efficiency_ratings(pl.read_parquet(_FIX / "pbp_2023_sample.parquet")).select("team_id", "adj_net", "games")
    cfg = replace(_CFG, slope_by_games={})
    got = _resume_core(real, schedule, cfg, 2023)
    flat = _resume_core(real.drop("games"), schedule, cfg, 2023)
    assert got.select("team_id", "wins_above_bubble").equals(flat.select("team_id", "wins_above_bubble"))


def test_poisson_binomial_matches_monte_carlo_on_real_teams(ratings: pl.DataFrame, schedule: pl.DataFrame) -> None:
    """Gate (a): exact tail within 0.002 of 100,000 simulated seasons, three teams x four references."""
    refs = _reference_ratings(ratings, schedule)
    rng = np.random.default_rng(2023)
    for team in _TEAMS:
        for ref, r_ref in refs.items():
            p, wins = _games(ratings, schedule, team, r_ref)
            sims = (rng.random((100_000, len(p))) < p).sum(axis=1)
            assert abs(_poisson_binomial_tail(p, wins) - (sims >= wins).mean()) <= 0.002, (team, ref)


def test_columns_are_the_written_out_probabilities(ratings, schedule, resume) -> None:
    refs = _reference_ratings(ratings, schedule)
    for team in _TEAMS:
        row = resume.filter(pl.col("team_id") == team).row(0, named=True)
        for ref, r_ref in refs.items():
            p, wins = _games(ratings, schedule, team, r_ref)
            assert row[f"sos_{ref}_past"] == pytest.approx(p.mean(), abs=1e-12)
            assert row[f"sos_{ref}_season"] == pytest.approx(p.mean(), abs=1e-12)  # every 2023 game is played
            assert row[f"sos_{ref}_remaining"] is None
            assert row[f"record_difficulty_{ref}"] == pytest.approx(_poisson_binomial_tail(p, wins), abs=1e-12)
        p, wins = _games(ratings, schedule, team, refs["bubble"])
        assert row["wins_above_bubble"] == pytest.approx(wins - p.sum(), abs=1e-12)


def test_reference_order_and_unbeaten_record(resume, ratings, schedule) -> None:
    refs = _reference_ratings(ratings, schedule)
    assert refs["average"] == 0.0
    assert refs["top5"] > refs["bubble"] > refs["top25"]
    mich = resume.filter(pl.col("team_id") == "130").row(0, named=True)
    # a stronger reference wins more of the same games, so matching an unbeaten record is likelier for it
    assert mich["sos_top5_past"] > mich["sos_bubble_past"] > mich["sos_top25_past"] > mich["sos_average_past"]
    assert mich["record_difficulty_top5"] > mich["record_difficulty_bubble"] > mich["record_difficulty_average"]


def test_as_of_date_splits_past_from_remaining(ratings, schedule) -> None:
    """A game ON the cutoff date is remaining (strict <); every past-game column uses only the earlier games."""
    cut = datetime.date(2023, 9, 30)  # Michigan played at Nebraska that day
    out = (
        _resume_core(ratings, schedule, _CFG, 2023, as_of_date=cut)
        .filter(pl.col("team_id") == "130")
        .row(0, named=True)
    )
    refs = _reference_ratings(ratings, schedule)
    games = schedule.filter((pl.col("home_team_id") == "130") | (pl.col("away_team_id") == "130"))
    assert games.filter(pl.col("date") == cut).height == 1
    early = schedule.filter(pl.col("date") < cut)
    late = schedule.filter(pl.col("date") >= cut)
    p_all, _ = _games(ratings, schedule, "130", refs["bubble"])
    p_past, wins = _games(ratings, early, "130", refs["bubble"])
    p_rest, _ = _games(ratings, late, "130", refs["bubble"])
    assert len(p_past) == 4
    assert len(p_past) + len(p_rest) == len(p_all)
    assert out["sos_bubble_past"] == pytest.approx(p_past.mean(), abs=1e-12)
    assert out["sos_bubble_remaining"] == pytest.approx(p_rest.mean(), abs=1e-12)
    assert out["record_difficulty_bubble"] == pytest.approx(_poisson_binomial_tail(p_past, wins), abs=1e-12)
    assert out["wins_above_bubble"] == pytest.approx(wins - p_past.sum(), abs=1e-12)


def test_an_unrated_fcs_opponent_is_a_sure_win(ratings, schedule, resume) -> None:
    """Ohio State 2023 hosted Youngstown State (FCS, unrated): that game is P = 1 for every reference."""
    rated = set(ratings["team_id"].to_list())
    refs = _reference_ratings(ratings, schedule)
    games = schedule.filter((pl.col("home_team_id") == "194") | (pl.col("away_team_id") == "194"))
    opps = [a if h == "194" else h for h, a in zip(games["home_team_id"], games["away_team_id"], strict=True)]
    n_fcs = sum(o not in rated for o in opps)
    assert n_fcs == 1
    rmap = dict(zip(ratings["team_id"].to_list(), ratings["adj_net"].to_list(), strict=True))
    row = resume.filter(pl.col("team_id") == "194").row(0, named=True)
    for ref, r_ref in refs.items():
        fbs = 0.0
        for g, o in zip(games.iter_rows(named=True), opps, strict=True):
            if o in rated:
                h = 0.0 if g["neutral_site"] else (1.0 if g["home_team_id"] == "194" else -1.0)
                fbs += norm.cdf((_CFG.net_points_scale * (r_ref - rmap[o]) + h * _CFG.hfa_points) / _CFG.margin_sd)
        assert row[f"sos_{ref}_past"] * len(opps) == pytest.approx(fbs + n_fcs, abs=1e-9), ref


def test_reference_ratings_keep_fbs_teams_only(ratings, schedule) -> None:
    """With division columns, a rated team the schedule lists outside FBS does not set a reference rating."""
    best = ratings.sort("adj_net", descending=True)["team_id"][0]
    tagged = schedule.with_columns(
        home_division=pl.when(pl.col("home_team_id") == best).then(pl.lit("fcs")).otherwise(pl.lit("fbs")),
        away_division=pl.when(pl.col("away_team_id") == best).then(pl.lit("fcs")).otherwise(pl.lit("fbs")),
    )
    values = sorted(ratings.filter(pl.col("team_id") != best)["adj_net"].to_list(), reverse=True)
    refs = _reference_ratings(ratings, tagged)
    assert refs["top5"] == values[4] and refs["bubble"] == values[11] and refs["top25"] == values[24]
    assert refs["top5"] != _reference_ratings(ratings, schedule)["top5"]


def test_an_unrated_fbs_opponent_is_left_out_not_a_sure_win(ratings, schedule) -> None:
    """With division columns, an FBS opponent missing from the ratings gets no probability (only FCS is a sure win)."""
    tagged = schedule.with_columns(home_division=pl.lit("fbs"), away_division=pl.lit("fbs"))
    games = tagged.filter((pl.col("home_team_id") == "130") | (pl.col("away_team_id") == "130"))
    dropped = games["away_team_id"][0]  # Michigan's first opponent, East Carolina
    thin = ratings.filter(pl.col("team_id") != dropped)
    refs = _reference_ratings(thin, tagged)
    row = _resume_core(thin, tagged, _CFG, 2023).filter(pl.col("team_id") == "130").row(0, named=True)
    p, wins = _games(
        thin,
        tagged.filter((pl.col("home_team_id") != dropped) & (pl.col("away_team_id") != dropped)),
        "130",
        refs["bubble"],
    )
    assert len(p) == games.height - 1
    assert row["sos_bubble_past"] == pytest.approx(p.mean(), abs=1e-12)
    assert row["record_difficulty_bubble"] == pytest.approx(_poisson_binomial_tail(p, wins), abs=1e-12)
    assert row["wins_above_bubble"] == pytest.approx(wins - p.sum(), abs=1e-12)


def test_new_columns_in_the_empty_schema() -> None:
    from sportsdataverse.cfb.cfb_resume import _RESUME_SCHEMA

    for ref in _REFERENCES:
        assert f"record_difficulty_{ref}" in _RESUME_SCHEMA
        assert all(f"sos_{ref}_{s}" in _RESUME_SCHEMA for s in ("past", "remaining", "season"))
    assert _RESUME_SCHEMA["wins_above_bubble"] == pl.Float64


def test_reference_width_is_narrower_only_for_settled_opponents(schedule) -> None:
    """The looking-back width moves the fixed reference teams, never the team's own expected wins, and switches off
    with ``reference_margin_sd=None`` or while every opponent has fewer than 8 games."""
    real = efficiency_ratings(pl.read_parquet(_FIX / "pbp_2023_sample.parquet")).select("team_id", "adj_net", "games")
    wide = dataclasses.replace(_CFG, reference_margin_sd=None)
    assert _CFG.reference_margin_sd < _CFG.margin_sd
    new, old = (_resume_core(real, schedule, c, 2023).sort("team_id") for c in (_CFG, wide))
    own = ["team_id", "expected_wins", "luck", "game_control", "wins_above_fixed_rating"]
    assert new.select(own).equals(old.select(own))
    assert (new["wins_above_bubble"] - old["wins_above_bubble"]).abs().max() > 0.05
    early = real.with_columns(games=pl.lit(REFERENCE_SD_MIN_GAMES - 1, dtype=pl.Int64))
    a, b = (_resume_core(early, schedule, c, 2023).sort("team_id") for c in (_CFG, wide))
    assert a.equals(b)
