"""``nhl_starting_goalies``: the chance each of a team's goalies starts.

Reads the released goalie boxscores of 2023-24 to 22 December 2026 and the 2026-27 schedule (see the fixtures README).
The shipped booster is fitted through 2025-26, so 2026-27 is a season it has not seen.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from importlib.resources import files
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nhl import nhl_goalie_saves, nhl_projected_starters
from sportsdataverse.nhl.nhl_starting_goalies import (
    _SCHEMA,
    FEATURE_NAMES,
    choice_probabilities,
    nhl_starting_goalies,
    starter_inputs,
    team_game_codes,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "nhl_prediction"
SIDE = ["game_id", "team"]


@pytest.fixture(scope="module")
def box() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "starting_goalies_box_2024_2027.parquet")


@pytest.fixture(scope="module")
def schedule() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "starting_goalies_schedule_2027.parquet")


def _run(box: pl.DataFrame, schedule: pl.DataFrame) -> pl.DataFrame:
    return nhl_starting_goalies(2027, load_goalie_boxscores=lambda _: box, load_schedule=lambda _: schedule)


@pytest.fixture(scope="module")
def goalies(box, schedule) -> pl.DataFrame:
    return _run(box, schedule)


@pytest.fixture(scope="module")
def inputs(box, schedule) -> pl.DataFrame:
    return starter_inputs(box, schedule, 2027)


def test_dense_team_game_codes_follow_candidate_order(inputs):
    sides = inputs.select(SIDE).rows()
    expected = {side: code for code, side in enumerate(sorted(set(sides)))}
    codes = team_game_codes(inputs)
    assert codes.dtype == np.int64
    np.testing.assert_array_equal(codes, [expected[side] for side in sides])


def test_schema_and_chances(goalies):
    assert goalies.schema == pl.Schema(_SCHEMA)
    assert goalies.drop("started").null_count().sum_horizontal().item() == 0
    assert goalies.select(pl.struct("game_id", "player_id").is_duplicated().any()).item() is False
    totals = goalies.group_by(SIDE).agg(pl.col("start_prob").sum())["start_prob"]
    assert np.allclose(totals, 1.0)
    assert goalies.select((pl.col("start_prob").diff().over(SIDE) <= 0).all()).item()


def test_beats_the_last_ten_starts_on_a_season_it_was_not_fitted_on(goalies, inputs):
    """1,200 team-games: the likeliest goalie started 76.0% of the time, the one with most of the last ten 55%."""
    played = goalies.join(inputs.select("game_id", "player_id", "s10", "recent_share"), on=["game_id", "player_id"])
    played = played.filter(pl.col("started").any().over(SIDE))
    assert played.select(pl.struct(SIDE).n_unique()).item() > 1180
    ours = played.sort("start_prob", descending=True).unique(SIDE, keep="first", maintain_order=True)
    most = played.sort("s10", "recent_share", descending=True).unique(SIDE, keep="first", maintain_order=True)
    assert ours["started"].mean() > 0.74
    assert ours["started"].mean() > most["started"].mean() + 0.15
    assert -played.filter("started")["start_prob"].log().mean() < 0.56


def test_chances_mean_what_they_say(goalies):
    played = goalies.filter(pl.col("started").is_not_null())
    bins = played.group_by((pl.col("start_prob") * 5).floor().alias("fifth")).agg(
        pl.col("start_prob").mean(), pl.col("started").mean().alias("rate"), pl.len()
    )
    assert bins.filter(pl.col("len") > 100).height == 5
    assert (bins["start_prob"] - bins["rate"]).abs().max() < 0.06


def test_reads_only_earlier_games(box, schedule, goalies):
    """Another goalie, another score and another winner from one day on leave the chances up to that day unchanged."""
    cut = "2026-11-21"
    later = pl.col("game_date").cast(pl.Utf8) >= cut
    flipped = box.with_columns(
        starter=pl.when(later).then(~pl.col("starter")).otherwise("starter"),
        toi=pl.when(later).then(pl.lit("30:00")).otherwise("toi"),
        shots_against=pl.when(later).then(pl.lit(50)).otherwise("shots_against"),
        goals_against=pl.when(later).then(pl.lit(9)).otherwise("goals_against"),
        decision=pl.when(later).then(pl.lit("W")).otherwise("decision"),
    )
    key = ["game_id", "player_id"]
    upto = pl.col("game_date") <= dt.date.fromisoformat(cut)
    was = goalies.filter(upto).drop("started").sort(key)
    assert was.filter(pl.col("game_date") == dt.date.fromisoformat(cut)).height > 0
    again = _run(flipped, schedule)
    assert was.equals(again.filter(upto).drop("started").sort(key))
    assert not goalies.sort(key)["start_prob"].equals(again.sort(key)["start_prob"])


def test_next_game_of_every_team(goalies, schedule, box):
    ahead = goalies.filter(pl.col("started").is_null())
    assert ahead["team"].n_unique() == 32
    assert ahead.select(pl.struct(SIDE).n_unique()).item() == 32
    unplayed = schedule.filter(~pl.col("game_id").is_in(box["game_id"].unique().implode()))
    for team, date in ahead.select("team", "game_date").unique().iter_rows():
        mine = unplayed.filter((pl.col("home_team_abbr") == team) | (pl.col("away_team_abbr") == team))
        assert mine["game_date"].min() == str(date)


def test_a_next_game_scores_as_it_does_once_played(box, schedule, goalies):
    """Dropping the last days' boxscores turns those games into next games, with the same chances."""
    cut = "2026-12-20"
    ahead = _run(box.filter(pl.col("game_date").cast(pl.Utf8) < cut), schedule).filter(pl.col("started").is_null())
    # both teams' next game: the other one's record is then read at the same day
    ahead = ahead.filter(pl.col("team").n_unique().over("game_id") == 2)
    both = ahead.join(goalies, on=["game_id", "player_id"], suffix="_played")
    assert both.filter(pl.col("started_played").is_not_null()).height > 30
    assert both.height == ahead.height
    assert np.allclose(both["start_prob"], both["start_prob_played"])


def test_inputs_of_a_captured_team(box, inputs):
    """The Devils' inputs, recounted from their boxscores alone."""
    games = (
        box.filter((pl.col("team_abbrev") == "NJD") & (pl.col("game_id") // 10_000 == 202602) & pl.col("starter"))
        .sort("game_date")
        .select("game_id", "game_date", "player_id", "decision")
    )
    starters, dates = games["player_id"].to_list(), games["game_date"].cast(pl.Utf8).str.to_date().to_list()
    rows = {(r["game_id"], r["player_id"]): r for r in inputs.filter(pl.col("team") == "NJD").iter_rows(named=True)}
    checked = 0
    for i in range(10, len(starters)):
        for p in set(starters[:i]):
            r = rows.get((games["game_id"][i], p))
            if r is None:
                assert p == 8482076  # Nico Daws, who dressed for Winnipeg from 29 October
                continue
            assert r["s10"] == pytest.approx(starters[i - 10 : i].count(p) / 10)
            assert r["last"] == (starters[i - 1] == p)
            seen = [d for d, s in zip(dates[:i], starters[:i], strict=True) if s == p]
            assert r["rest"] == min((dates[i] - seen[-1]).days, 30)
            assert r["starts7"] == sum((dates[i] - d).days <= 7 for d in seen)
            assert r["played_yesterday"] == ((dates[i] - dates[i - 1]).days == 1)
            assert r["team_games"] == i
            checked += 1
    assert checked > 40


def test_opening_night_reads_last_season(inputs):
    first = inputs.filter(pl.col("team_games") == 0)
    assert first["team"].n_unique() == 32
    assert (first["prev_share"] > 0).all()
    assert (first["s10"] == 0).all()


def test_starters_feed_the_saves_projection(goalies, box):
    ahead = goalies.filter(pl.col("started").is_null()).unique(SIDE, keep="first", maintain_order=True)
    pairs = ahead.filter(pl.col("team").n_unique().over("game_id") == 2)
    assert pairs.height >= 20
    saves = nhl_goalie_saves(2027, starters=pairs, load_goalie_boxscores=lambda _: box)
    assert saves.height == pairs.height
    assert saves["exp_saves"].is_between(15, 40).all()


def test_no_data_returns_the_documented_schema(schedule, box):
    assert _run(pl.DataFrame(), schedule).schema == pl.Schema(_SCHEMA)
    assert _run(box, pl.DataFrame()).schema == pl.Schema(_SCHEMA)
    assert _run(box.clear(), schedule.clear()).schema == pl.Schema(_SCHEMA)


def test_season_without_a_season_before_it_raises():
    with pytest.raises(ValueError, match="2011"):
        nhl_starting_goalies(2010)


def test_pandas_output(box, schedule, goalies):
    out = nhl_starting_goalies(
        2027, load_goalie_boxscores=lambda _: box, load_schedule=lambda _: schedule, return_as_pandas=True
    )
    assert list(out.columns) == goalies.columns
    assert len(out) == goalies.height


def test_choice_probabilities_by_hand():
    p = choice_probabilities(np.array([0.0, np.log(3.0), 5.0]), np.array([0, 0, 1]))
    assert np.allclose(p, [0.25, 0.75, 1.0])


def test_card_describes_the_shipped_booster():
    models = files("sportsdataverse.nhl").joinpath("models")
    card = json.loads(models.joinpath("nhl_starting_goalie.card.json").read_text(encoding="utf-8"))
    raw = models.joinpath("nhl_starting_goalie.ubj").read_bytes()
    assert card["sha256"] == hashlib.sha256(raw).hexdigest()
    assert tuple(card["features"]) == FEATURE_NAMES
    assert card["training_seasons"][1] < card["gate_holdout_seasons"][1]


@pytest.fixture(scope="module")
def snapshots():
    return pl.read_parquet(FIXTURES.parent / "nhl_pregame" / "nhl_pregame_snapshots_2027.parquet")


@pytest.fixture(scope="module")
def slate(goalies, snapshots):
    return goalies.filter(pl.col("game_id").is_in(snapshots["game_id"].unique().to_list()))


def test_pregame_reports_select_a_pair_and_flow_through_saves(slate, snapshots, box):
    # The four Confirmed goalies and two Expected goalies still visible an hour out
    # started all three games in the released boxes. Colorado and Anaheim differ
    # from the choice model. Earlier puck drops have no report yet at that lead.
    hour = pl.col("start_time_utc") - pl.duration(hours=1)
    picks = nhl_projected_starters(slate.drop("started"), snapshots, as_of=hour)
    assert picks.height == 28 and "started" not in picks.columns
    confirmed = picks.filter(pl.col("starter_source") == "Confirmed")
    assert set(confirmed.select("team", "player_id").rows()) == {
        ("MTL", 8484170),
        ("COL", 8478406),
        ("ANA", 8476316),
        ("SJS", 8477968),
    }
    model = nhl_projected_starters(slate, snapshots, as_of=pl.col("start_time_utc") - pl.duration(hours=3))
    assert model["starter_source"].unique().to_list() == ["model"]
    assert model.filter(pl.col("team") == "COL")["player_id"].item() == 8475809
    assert model.filter(pl.col("team") == "ANA")["player_id"].item() == 8478024
    assert picks.filter(pl.col("starter_source") == "model").equals(
        model.join(confirmed, on=SIDE, how="anti").sort("game_date", "game_id", "is_home")
    )
    assert picks.join(slate, on=[*SIDE, "player_id", "start_prob"], how="anti").is_empty()
    all_picks = nhl_projected_starters(slate, snapshots, as_of=hour, include_expected=True)
    named = all_picks.filter(pl.col("starter_source") != "model")
    assert named.height == 6
    assert named.join(slate.filter("started"), on=[*SIDE, "player_id"], how="anti").is_empty()

    saves = nhl_goalie_saves(2027, starters=picks, load_goalie_boxscores=lambda _: box)
    assert saves.height == 28
    # For the reported four this is the same set of goalies and the same saves
    # forecast as projecting from all observed starters, without using the result.
    official = nhl_goalie_saves(2027, load_goalie_boxscores=lambda _: box)
    for df in (saves, official):
        assert df.join(confirmed, on=[*SIDE, "player_id"], how="semi").height == 4
    assert (
        saves.join(confirmed, on=SIDE, how="semi")
        .sort(SIDE)
        .equals(official.join(confirmed, on=SIDE, how="semi").sort(SIDE))
    )


def test_reports_must_be_known_before_puck_drop(slate, snapshots):
    first = dt.datetime(2026, 11, 26, 0, 10, 47, tzinfo=dt.timezone.utc)
    previous = nhl_projected_starters(slate, snapshots, as_of=first - dt.timedelta(seconds=1))
    assert previous["starter_source"].unique().to_list() == ["model"]
    picks = nhl_projected_starters(slate, snapshots, as_of=first)
    assert picks.filter(pl.col("team") == "MIN")["starter_source"].item() == "Confirmed"
    # Winnipeg's confirmation appeared only after the game began.
    assert picks.filter(pl.col("team") == "WPG")["player_id"].item() == 8479973
    at_start = nhl_projected_starters(slate, snapshots, as_of=pl.col("start_time_utc"))
    assert at_start.equals(previous)
    with pytest.raises(ValueError, match="timezone-aware"):
        nhl_projected_starters(slate, snapshots, as_of=first.replace(tzinfo=None))


def test_reports_require_a_candidate_and_both_sides(slate, snapshots):
    # No Colorado candidate with the reported id. Seattle has no opponent forecast.
    partial = slate.filter(pl.col("player_id") != 8478406, pl.col("team") != "CHI")
    hour = pl.col("start_time_utc") - pl.duration(hours=1)
    picks = nhl_projected_starters(partial, snapshots, as_of=hour)
    assert "SEA" not in picks["team"].to_list()
    assert picks.filter(pl.col("team") == "COL").select("player_id", "starter_source").rows() == [(8475809, "model")]
    assert nhl_projected_starters(slate.clear(), snapshots, as_of=hour).schema == picks.schema


def test_report_changes_and_conflicting_selections(goalies):
    snapshots = pl.read_parquet(FIXTURES.parent / "nhl_pregame" / "goalies_2026020403.parquet")
    game = goalies.filter(pl.col("game_id") == 2026020403)
    change = dt.datetime(2026, 11, 27, 18, 0, 10, tzinfo=dt.timezone.utc)
    early = nhl_projected_starters(game, snapshots, as_of=change - dt.timedelta(seconds=1), include_expected=True)
    late = nhl_projected_starters(game, snapshots, as_of=change, include_expected=True)
    assert early.filter(pl.col("team") == "DAL").select("player_id", "starter_source").rows() == [(8479979, "Expected")]
    assert late.filter(pl.col("team") == "DAL").select("player_id", "starter_source").rows() == [(8479193, "Confirmed")]
    # Selecting each interval at its own start includes two Dallas ids. Neither
    # may override the forecast when the observations disagree.
    conflict = nhl_projected_starters(game, snapshots, as_of=pl.col("valid_from"))
    baseline = nhl_projected_starters(game, snapshots.clear(), as_of=change)
    assert baseline.height == 2 and baseline["starter_source"].unique().to_list() == ["model"]
    assert conflict.equals(baseline)


def test_recent_share_uses_the_latest_forty_starts(box):
    from sportsdataverse.nhl.nhl_starting_goalies import _recent_share

    starters = (
        box.filter(
            (pl.col("team_abbrev") == "EDM")
            & pl.col("starter")
            & pl.col("game_id").cast(pl.String).str.starts_with("2023")
        )
        .sort("game_date", "game_id")["player_id"]
        .to_list()
    )
    assert len(starters) > 40
    for n in (0, 1, 12, 39, 40, 41, len(starters)):
        history = starters[:n]
        # Index from the oldest game in the window, independently of the implementation.
        weights = [0.88 ** (n - 1 - i) for i in range(max(0, n - 40), n)]
        for player in set(starters):
            credit = sum(w for w, starter in zip(weights, history[-40:], strict=True) if player == starter)
            expected = credit / sum(weights) if n else 0.0
            assert _recent_share(history, player) == pytest.approx(expected, abs=1e-14)
