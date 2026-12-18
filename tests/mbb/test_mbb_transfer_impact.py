"""College basketball transfer moves and their team-strength impact (MBB core, WBB by ``league=``).

Every number here comes from real rows: the 2025-26 SEC and Big 12 teams' 2016-2026 player values and
ratings, and the league-wide frames the out-of-sample check reads. See
``tests/fixtures/cbb_transfer/README.md``.
"""

from __future__ import annotations

import importlib
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
import pytest
from polars.testing import assert_frame_equal, assert_frame_not_equal

from sportsdataverse.errors import SeasonNotFoundError
from sportsdataverse.mbb.mbb_transfer_impact import (
    _IMPACT_SCHEMA,
    _MOVES_SCHEMA,
    _score_season,
    _season_list,
    mbb_transfer_impact,
    mbb_transfer_moves,
)
from sportsdataverse.wbb import wbb_transfer_impact, wbb_transfer_moves

_mod = importlib.import_module("sportsdataverse.mbb.mbb_transfer_impact")
_ROOT = Path(__file__).resolve().parents[2]
_FIXTURES = _ROOT / "tests" / "fixtures" / "cbb_transfer"

_spec = importlib.util.spec_from_file_location(
    "cbb_transfer_evaluate", _ROOT / "tools" / "models" / "cbb_transfer_impact" / "evaluate.py"
)
evaluate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(evaluate)


_LOADERS = {"value": "_load_player_value", "ratings": "_load_ratings", "d1": "_conferences"}


def _fixture(kind: str, name: str = "mens_slice") -> pl.DataFrame:
    return pl.read_parquet(_FIXTURES / f"{name}_{kind}.parquet")


def _install(monkeypatch, name: str = "mens_slice", **replaced: pl.DataFrame) -> None:
    """Serve a real slice through the module's three loaders, with any frame in ``replaced`` instead."""
    for kind, loader in _LOADERS.items():
        frame = replaced[kind] if kind in replaced else _fixture(kind, name)
        monkeypatch.setattr(_mod, loader, lambda seasons, league, f=frame: f.filter(pl.col("season").is_in(seasons)))


def _into(moves: pl.DataFrame) -> list[tuple]:
    """``(season, prior_team_id, team_id, prior_season)`` of each arrival."""
    cols = ("season", "prior_team_id", "team_id", "prior_season")
    return moves.filter(pl.col("direction") == "in").select(cols).rows()


def test_a_direct_transfer_is_one_in_and_one_out_with_his_prior_season_value(monkeypatch) -> None:
    """KeShawn Murphy, Mississippi State (344) in 2024-25, Auburn (2) in 2025-26."""
    _install(monkeypatch)
    moves = mbb_transfer_moves(2026)
    assert moves.schema == _MOVES_SCHEMA
    murphy = moves.filter(pl.col("player_id") == "4683756")
    assert murphy.select("team_id", "direction", "prior_team_id", "prior_season").rows() == [
        ("2", "in", "344", 2025),
        ("344", "out", "344", 2025),
    ]
    # worked from the fixture by hand: (box BPM + 1.66) * 5 * his minutes / the team's
    team = _fixture("value").filter((pl.col("season") == 2025) & (pl.col("team_id") == "344"))
    him = team.filter(pl.col("player_id") == "4683756").row(0, named=True)
    expected = (him["box_bpm"] + 1.66) * 5 * him["min"] / team["min"].sum()
    assert murphy["talent_points"].to_list() == pytest.approx([expected, expected], abs=1e-4)
    assert expected > 5


def test_a_sit_out_year_is_one_move_in_the_season_he_plays_again(monkeypatch) -> None:
    """Davion Mitchell played for Auburn (2) in 2017-18, sat out, then played for Baylor (239) in 2019-20."""
    _install(monkeypatch)
    moves = mbb_transfer_moves([2019, 2020, 2021]).filter(pl.col("player_id") == "4278053")
    assert moves.select("season", "team_id", "direction", "prior_season").rows() == [
        (2020, "2", "out", 2018),
        (2020, "239", "in", 2018),
    ]
    impact = mbb_transfer_impact(2020)
    everyone = mbb_transfer_moves(2020)
    auburn_out = everyone.filter((pl.col("team_id") == "2") & (pl.col("direction") == "out"))
    auburn = impact.filter(pl.col("team_id") == "2").row(0, named=True)
    baylor = impact.filter(pl.col("team_id") == "239").row(0, named=True)
    # Baylor gains him; Auburn had already lost him a season earlier, so its 2020 net does not move
    assert baylor["transfers_in"] >= 1
    left_last_year = auburn_out.filter(pl.col("prior_season") == 2019)
    assert auburn["transfers_out"] == left_last_year.height < auburn_out.height
    assert auburn["talent_out"] == pytest.approx(left_last_year["talent_points"].sum())
    assert auburn["talent_out"] != pytest.approx(auburn_out["talent_points"].sum())


def test_a_first_season_or_a_stayer_is_not_a_move(monkeypatch) -> None:
    _install(monkeypatch)
    value = _fixture("value")
    played = value.filter((pl.col("season") == 2026) & (pl.col("min") > 0))
    before = value.filter(pl.col("season").is_between(2022, 2025) & (pl.col("min") > 0))
    newcomers = set(played["player_id"]) - set(before["player_id"])
    stayers = played.join(before.filter(pl.col("season") == 2025), on=["player_id", "team_id"], how="semi")
    moved = set(mbb_transfer_moves(2026)["player_id"])
    assert len(newcomers) > 50 and stayers.height > 50
    assert not moved & newcomers
    assert not moved & set(stayers["player_id"])


def test_a_swapped_box_score_moves_nobody(monkeypatch) -> None:
    """ESPN lists 21 players on both sides of the Drake-DePaul game of 2021-03-20.

    Counting every team a player has minutes for gave 17 moves between the two that season.
    """
    _install(monkeypatch, "womens_cases")
    both = _fixture("value", "womens_cases").filter(pl.col("season") == 2021).filter(pl.len().over("player_id") > 1)
    assert both["player_id"].n_unique() == 21
    moves = wbb_transfer_moves([2021, 2022])
    between = moves.filter((pl.col("direction") == "in") & pl.col("prior_team_id").is_in(["305", "2181"]))
    # Kierra Collier really did leave Drake for DePaul in 2021-22
    assert between.select("season", "player", "team_id").rows() == [(2022, "Kierra Collier", "305")]


def test_a_real_mid_season_transfer_moves_once(monkeypatch) -> None:
    """Mir McLean: 9 minutes for UConn (41) in November 2021, then 308 for Virginia (258) from January."""
    _install(monkeypatch, "womens_cases")
    moves = wbb_transfer_moves([2021, 2022, 2023, 2024]).filter(pl.col("player_id") == "4433737")
    assert _into(moves) == [(2022, "41", "258", 2021)]
    assert moves.height == 2
    # the women's replacement level, -1.99, not the men's
    team = _fixture("value", "womens_cases").filter((pl.col("season") == 2021) & (pl.col("team_id") == "41"))
    her = team.filter(pl.col("player_id") == "4433737").row(0, named=True)
    expected = (her["box_bpm"] + 1.99) * 5 * her["min"] / team["min"].sum()
    assert moves["talent_points"].to_list() == pytest.approx([expected, expected], abs=1e-4)


def test_a_new_team_id_is_not_a_new_team(monkeypatch) -> None:
    """LIU's women are 2341 through 2018-19 and 112358 from 2019-20; seven players stayed."""
    _install(monkeypatch, "womens_cases")
    value = _fixture("value", "womens_cases")
    stayed = value.filter((pl.col("season") == 2019) & (pl.col("team_id") == "2341")).join(
        value.filter((pl.col("season") == 2020) & (pl.col("team_id") == "112358")), on="player_id", how="semi"
    )
    assert stayed.height == 7
    assert not [m for m in _into(wbb_transfer_moves([2020, 2021, 2022])) if "2341" in m or m[1] == m[2]]
    liu = wbb_transfer_impact(2020).filter(pl.col("team_id") == "112358").row(0, named=True)
    assert liu["prior_adj_em"] is not None  # last season's rating is filed under the old id
    assert "112358" in wbb_transfer_impact(2019)["team_id"].to_list()  # and so is its box score


def test_two_players_under_one_id_are_kept_apart(monkeypatch) -> None:
    """Ids ESPN gave to two people, each with a full schedule for both teams in one season."""
    _install(monkeypatch, "mens_cases")
    moves = mbb_transfer_moves(list(range(2007, 2022)))
    assert {pid: _into(moves.filter(pl.col("player_id") == pid)) for pid in ("4067017", "66768", "23570")} == {
        "4067017": [(2020, "249", "2377", 2018)],  # North Texas to McNeese; South Carolina's Lawson never moved
        "66768": [(2020, "152", "46", 2018)],  # Yurtseven, NC State to Georgetown; not from Tulane
        "23570": [],  # Auburn's Larry Williams did not come from Arkansas-Pine Bluff
    }
    # South Carolina's Lawson is set aside, but his minutes still count in his teammates' shares
    team = _fixture("value", "mens_cases").filter((pl.col("season") == 2020) & (pl.col("team_id") == "2579"))
    mate = team.filter(pl.col("player_id") != "4067017").sort("min").row(-1, named=True)
    got = _mod._player_seasons([2020], "mens").filter(pl.col("player_id") == mate["player_id"])
    expected = (mate["box_bpm"] + 1.66) * 5 * mate["min"] / team["min"].sum()
    assert got["talent_points"].item() == pytest.approx(expected, abs=1e-4)


def test_the_season_team_is_the_one_he_played_most_for(monkeypatch) -> None:
    """A walk through the rules on the real slice, one player's rows rewritten at a time."""
    murphy = pl.col("player_id") == "4683756"  # 344 in 2023-2025, 2 in 2026
    value = _fixture("value")
    last = value.filter(murphy & (pl.col("season") == 2025))

    def arrivals(frame: pl.DataFrame) -> list[tuple]:
        _install(monkeypatch, value=frame)
        return _into(mbb_transfer_moves(2026).filter(murphy))

    assert arrivals(value) == [(2026, "344", "2", 2025)]
    fewer = last.with_columns(pl.lit("2").alias("team_id"), (pl.col("min") / 2).alias("min"))
    more = last.with_columns(pl.lit("2").alias("team_id"), (pl.col("min") * 2).alias("min"))
    assert arrivals(pl.concat([value, fewer])) == [(2026, "344", "2", 2025)]
    assert arrivals(pl.concat([value, more])) == []  # he was already Auburn's
    equal = last.with_columns(pl.lit("2").alias("team_id"))  # a tie goes to the first team id, whatever the row order
    assert arrivals(pl.concat([value, equal])) == arrivals(pl.concat([equal, value])) == []


def test_the_lookback_is_three_missed_seasons_and_no_more(monkeypatch) -> None:
    """Josh Mballa, Texas Tech (2641) in 2018-19 and Ole Miss (145) in 2022-23 (Buffalo is not in the slice)."""
    _install(monkeypatch)
    mballa = pl.col("player_id") == "4397084"
    assert _into(mbb_transfer_moves(2023).filter(mballa)) == [(2023, "2641", "145", 2019)]
    value = _fixture("value")
    earlier = pl.when(mballa & (pl.col("season") == 2019)).then(2018).otherwise(pl.col("season"))
    _install(monkeypatch, value=value.with_columns(earlier.cast(pl.Int64).alias("season")))
    assert mbb_transfer_moves(2023).filter(mballa).height == 0


def test_only_division_i_teams_and_players_with_minutes_count(monkeypatch) -> None:
    murphy = pl.col("player_id") == "4683756"
    d1, value = _fixture("d1"), _fixture("value")
    _install(monkeypatch, d1=d1.filter((pl.col("team_id") != "344") | (pl.col("season") != 2025)))
    assert "344" not in mbb_transfer_moves(2026).filter(pl.col("prior_season") == 2025)["prior_team_id"].to_list()
    assert _into(mbb_transfer_moves(2026).filter(murphy)) == [(2026, "344", "2", 2024)]  # his last D1 season
    _install(monkeypatch, d1=d1.filter((pl.col("team_id") != "2") | (pl.col("season") != 2026)))
    assert "2" not in mbb_transfer_impact(2026)["team_id"].to_list()

    benched = pl.when(murphy & (pl.col("season") == 2026)).then(0.0).otherwise(pl.col("min")).alias("min")
    _install(monkeypatch, value=value.with_columns(benched))
    assert mbb_transfer_moves(2026).filter(murphy).height == 0


def test_prior_margin_is_centered_on_teams_with_ten_games(monkeypatch) -> None:
    ratings = _fixture("ratings")
    short = (pl.col("season") == 2025) & (pl.col("team_id") == "344")
    _install(
        monkeypatch, ratings=ratings.with_columns(pl.when(short).then(9).otherwise(pl.col("games")).alias("games"))
    )
    impact = mbb_transfer_impact(2026)
    rated = ratings.filter((pl.col("season") == 2025) & (pl.col("team_id") != "344"))
    assert rated.height == 31
    expected = rated.select("team_id", (pl.col("adj_em") - pl.col("adj_em").mean()).cast(pl.Float64).alias("want"))
    got = impact.join(expected, on="team_id")
    assert (got["prior_adj_em"] - got["want"]).abs().max() < 1e-4
    assert abs(got["want"].mean()) < 1e-4 < abs(rated["adj_em"].mean())
    missing = impact.filter(pl.col("team_id") == "344").row(0, named=True)
    assert missing["prior_adj_em"] is None and missing["pred_em_delta"] is None


def _scrambled(frame: pl.DataFrame, column: str, first: int, last: int) -> pl.DataFrame:
    """``frame`` with ``column`` negated in seasons ``first`` to ``last``."""
    hit = pl.col("season").is_between(first, last)
    return frame.with_columns(pl.when(hit).then(-pl.col(column)).otherwise(pl.col(column)).alias(column))


def test_the_target_season_never_enters_its_own_forecast(monkeypatch) -> None:
    """The as-of boundary: what 2025 and 2026 produced cannot change the 2025 forecast.

    Box BPM, minutes and margins of both seasons are all rewritten. Mutation proof: with
    ``season <= target_season`` as the training filter, or with the target season's own box BPM or
    minutes in the talent measure, the first comparison fails.
    """
    value = _fixture("value")
    ratings = _fixture("ratings")
    _install(monkeypatch)
    real = mbb_transfer_impact(2025)
    assert real["pred_em_delta"].null_count() == 0 and real.height == 32

    _install(
        monkeypatch,
        value=_scrambled(value, "box_bpm", 2025, 2026).with_columns(
            pl.when(pl.col("season") >= 2025)
            .then(1001 - pl.col("min").rank("ordinal").over("season", "team_id").cast(pl.Float32))
            .otherwise(pl.col("min"))
            .alias("min")
        ),
        ratings=_scrambled(ratings, "adj_em", 2025, 2026),
    )
    assert_frame_equal(mbb_transfer_impact(2025), real)

    # and the check can fail: the season before the target does move the forecast, through either input
    for kwargs in (
        {"value": _scrambled(value, "box_bpm", 2024, 2024)},
        {"ratings": _scrambled(ratings, "adj_em", 2024, 2024)},
        # the fit reads exactly five seasons: 2020's change needs 2019's margin ...
        {"ratings": _scrambled(ratings, "adj_em", 2019, 2019)},
    ):
        _install(monkeypatch, **kwargs)
        assert_frame_not_equal(mbb_transfer_impact(2025), real)
    _install(monkeypatch, ratings=_scrambled(ratings, "adj_em", 2016, 2018))  # ... and nothing needs 2018's
    assert_frame_equal(mbb_transfer_impact(2025), real)


def test_a_season_scores_the_same_alone_or_in_a_list(monkeypatch) -> None:
    _install(monkeypatch)
    both = mbb_transfer_impact([2026, 2024])
    assert both["season"].unique().sort().to_list() == [2024, 2026]
    for season in (2024, 2026):  # 2026 too: the longer list must not lengthen its five-season fit
        assert_frame_equal(both.filter(pl.col("season") == season), mbb_transfer_impact(season))


def test_the_fit_skips_unrated_teams_and_needs_an_earlier_season() -> None:
    rows = [
        (2024, "1", 4.0, 1.0, 2.0),
        (2024, "2", -3.0, 0.5, -1.0),
        (2024, "3", 1.0, -2.0, 0.5),
        (2025, "1", 2.0, 1.5, None),
    ]
    frame = pl.DataFrame(
        rows, schema=["season", "team_id", "prior_adj_em", "net_transfer_talent", "em_delta"], orient="row"
    )
    features = ["prior_adj_em", "net_transfer_talent"]
    unrated = pl.DataFrame([(2024, "4", None, 9.0, None)], schema=frame.schema, orient="row")
    fit = _score_season(frame, 2025, features, 1.0)
    assert fit["pred_em_delta"].is_not_null().all()
    assert_frame_equal(_score_season(pl.concat([frame, unrated]), 2025, features, 1.0), fit)
    assert _score_season(frame, 2024, features, 1.0)["pred_em_delta"].null_count() == 3


def test_the_womens_functions_pass_their_arguments_on(monkeypatch) -> None:
    seen = {}

    def record(seasons, **kwargs):
        seen.update(kwargs)

    womens = importlib.import_module("sportsdataverse.wbb.wbb_transfer_impact")
    monkeypatch.setattr(womens, "mbb_transfer_moves", record)
    monkeypatch.setattr(womens, "mbb_transfer_impact", record)
    wbb_transfer_moves(2026, return_as_pandas=True)
    assert seen == {"league": "womens", "return_as_pandas": True}
    wbb_transfer_impact(2026, alpha=3.0, return_as_pandas=True)
    assert seen == {"league": "womens", "alpha": 3.0, "return_as_pandas": True}


def test_alpha_shrinks_the_slopes(monkeypatch) -> None:
    _install(monkeypatch)
    assert mbb_transfer_impact(2025)["pred_em_delta"].std() > 0.5
    assert mbb_transfer_impact(2025, alpha=1e12)["pred_em_delta"].std() < 1e-3


def test_impact_sums_the_moves_and_keeps_teams_with_none(monkeypatch) -> None:
    _install(monkeypatch)
    impact = mbb_transfer_impact(2021)
    assert impact.schema == _IMPACT_SCHEMA
    assert impact.height == 32  # every Division I team in the slice, moves or not
    assert (impact["transfers_in"] + impact["transfers_out"] == 0).any()
    moves = mbb_transfer_moves(2021)
    assert impact["transfers_in"].sum() == moves.filter(pl.col("direction") == "in").height
    assert impact["talent_in"].sum() == pytest.approx(
        moves.filter(pl.col("direction") == "in")["talent_points"].sum(), abs=1e-6
    )
    assert (impact["net_transfer_talent"] - impact["talent_in"] + impact["talent_out"]).abs().max() < 1e-9
    assert isinstance(mbb_transfer_impact(2021, return_as_pandas=True), pd.DataFrame)


def test_arguments() -> None:
    for bad in (2006, [2007, 2005]):
        with pytest.raises(SeasonNotFoundError):
            mbb_transfer_moves(bad)
    for fn in (wbb_transfer_moves, wbb_transfer_impact):  # the women's box is complete from 2017
        with pytest.raises(SeasonNotFoundError):
            fn(2017)
    assert _season_list(np.int64(2018), "womens") == [2018]
    with pytest.raises(ValueError, match="unknown league"):
        mbb_transfer_impact(2025, league="nba")
    assert mbb_transfer_moves([]).schema == _MOVES_SCHEMA
    assert mbb_transfer_impact([]).schema == _IMPACT_SCHEMA


def test_the_flat_check_changes_value_and_not_minutes(monkeypatch) -> None:
    """``--flat`` swaps the box BPM before the shares, so namesake and second-team rows stay in the team's minutes."""
    _install(monkeypatch)
    seasons = [2020, 2021]  # each has a namesake row to leave out
    real, strength = _mod._player_seasons(seasons, "mens"), _mod._team_strength(seasons, "mens")
    monkeypatch.setattr(_mod, "_load_player_value", evaluate.flat_player_value(_mod._load_player_value))
    flat = _mod._player_seasons(seasons, "mens")
    assert_frame_equal(
        flat.select("season", "player_id", "team_id", "min"), real.select("season", "player_id", "team_id", "min")
    )
    margin = flat.join(strength, on=["season", "team_id"], how="left")["adj_em"].fill_null(0.0)
    assert (flat["box_bpm"] - margin / 5).abs().max() < 1e-9
    level = _mod.REPLACEMENT_LEVEL["mbb"]
    shares = [f["talent_points"] / (f["box_bpm"] - level) for f in (real, flat)]
    assert (shares[0] - shares[1]).drop_nans().abs().max() < 1e-6


@pytest.mark.parametrize(
    ("league", "max_mae"),
    # observed 2026-12-15: 5.858 (mean reversion 6.016) and 7.285 (7.540)
    [("mens", 5.90), ("womens", 7.33)],
)
def test_transfer_talent_beats_mean_reversion_out_of_sample(league: str, max_mae: float) -> None:
    """The out-of-sample result in the docstring, recomputed from the league-wide frames."""
    labeled = pl.read_parquet(_FIXTURES / f"{league}_labeled.parquet")
    pred = evaluate.predictions(labeled, evaluate.TARGETS[league])
    assert pred["season"].n_unique() == len(evaluate.TARGETS[league])
    mae = {c: (pred[c] - pred["em_delta"]).abs().mean() for c in ("zero", "revert", "model")}
    assert mae["model"] < max_mae
    assert mae["model"] < mae["revert"] < mae["zero"]
    for cluster in ("season", "team_id"):
        diff, _lo, hi = evaluate.paired_ci(pred, "model", "revert", cluster)
        assert diff < hi < 0, cluster
    assert evaluate.season_test(pred, "model", "revert")[1] < 0  # the upper end of the season t interval
    recent = pred.filter(pl.col("season") >= 2022) if league == "mens" else pred
    assert evaluate.season_test(recent, "model", "revert")[2] == 0.0625  # the docstring's 0.06
    counted = (pred["counted"] - pred["em_delta"]).abs().mean()
    assert abs(counted - mae["model"]) < 0.01  # how many came adds nothing to how good they were
