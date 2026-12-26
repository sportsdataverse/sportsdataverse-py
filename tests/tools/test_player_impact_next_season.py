"""``tools/models/player_impact_next_season/score.py`` on two seasons small enough to work out by hand."""

import json

import polars as pl
import pytest

from tools.models.player_impact_next_season import score as sc

COLS = [*sc.RATINGS, *sc.LATE_RATINGS]


def _ratings(season: int, values: dict[int, float]) -> pl.DataFrame:
    n = len(values)
    base = {"player_id": list(values), "season": [season] * n, "off_poss": [500] * n, "def_poss": [500] * n}
    return pl.DataFrame(base | {c: list(values.values()) for c in COLS})


def _game(season: int, gid: str, home: dict[int, tuple[float, float]], away: dict[int, tuple[float, float]]) -> list:
    return [
        {"season": season, "game_id": gid, "team_id": team, "player_id": p, "home": team == 1, "min": m, "pts": pts}
        for team, side in ((1, home), (2, away))
        for p, (m, pts) in side.items()
    ]


def test_frozen_values_minutes_and_newcomers() -> None:
    ratings = pl.concat([_ratings(2007, {10: 9.0, 20: 9.0}), _ratings(2008, {10: 2.0, 20: 1.0, 30: -1.0})])
    # 2008: team 1 (players 10 and 30) beats team 2 (player 20) by 10 at home
    rows = _game(2008, "a", {10: (120, 60), 30: (120, 50)}, {20: (240, 100)})
    # 2009: player 99 has no 2008 rating; player 20 has moved to team 1
    rows += _game(2009, "b", {10: (60, 50), 20: (180, 40)}, {99: (240, 95)})
    logs = pl.DataFrame(rows, schema_overrides={"min": pl.Float64, "pts": pl.Float64})
    games = sc.team_games(logs)
    out, info = sc.predict_season(2009, ratings, logs, games)
    pace = 1500 / 5 / 2
    assert info["pace"] == pace
    # home: a quarter of 2.0 and three quarters of 1.0, times five; away: the newcomer's value, player 30's -1.0
    assert out["rapm"].item() == pytest.approx((1.25 - -1.0) * 5 * pace / 100 + 10)
    # the rival knows teams only: 10 was on the +10 team, 20 on the -10 one, and the newcomer (30) on the +10 one
    assert out[sc.RIVAL].item() == pytest.approx((0.25 * 10 - 0.75 * 10) - 10 + 10)
    assert out["team_margin"].item() == pytest.approx(20 + 10)
    assert out["margin"].item() == -5
    assert info["share_of_minutes_rated"] == 0.5


def test_a_game_both_teams_log_as_away_gets_no_home_margin() -> None:
    ratings = pl.concat([_ratings(2007, {10: 9.0, 20: 9.0}), _ratings(2008, {10: 2.0, 20: 1.0, 30: -1.0})])
    rows = _game(2008, "a", {10: (120, 60), 30: (120, 50)}, {20: (240, 100)})  # home margin 10
    rows += _game(2009, "b", {10: (240, 95)}, {20: (240, 90)})
    rows += [r | {"home": False} for r in _game(2009, "c", {10: (240, 80)}, {20: (240, 90)})]
    logs = pl.DataFrame(rows, schema_overrides={"min": pl.Float64, "pts": pl.Float64})
    games = sc.team_games(logs)
    assert dict(games.select("game_id", "neutral").iter_rows()) == {"a": False, "b": False, "c": True}
    out, info = sc.predict_season(2009, ratings, logs, games)
    gap = (2.0 - 1.0) * 5 * info["pace"] / 100
    assert out["rapm"].to_list() == pytest.approx([gap + 10, gap])
    assert out["home_only"].to_list() == [10, 0]
    assert out["margin"].to_list() == [5, -10]


def test_paired_counts_seasons_and_signs() -> None:
    df = pl.DataFrame(
        {"season": [1, 1, 2, 3], "margin": [1.0, 2.0, 3.0, 4.0], "a": [1.0, 2.0, 3.0, 0.0], "b": [0.0, 0.0, 0.0, 4.0]}
    )
    m = sc.paired(df, "a", "b", 0.95)
    assert m["delta_mse"] == pytest.approx((-5 - 9 + 16) / 4)
    assert (m["seasons_better"], m["seasons"]) == (2, 3)
    assert m["interval"][0] < 0 < m["interval"][1]


def test_brier_parts_add_up_when_a_bin_holds_one_chance() -> None:
    import numpy as np

    p = np.repeat([0.2, 0.7], 50)
    y = np.concatenate([np.repeat([1.0, 0.0], [15, 35]), np.repeat([1.0, 0.0], [30, 20])])
    parts = sc.brier_parts(y, p, bins=2)
    assert parts["reliability"] - parts["resolution"] + parts["uncertainty"] == pytest.approx(np.mean((p - y) ** 2))


def test_team_total_rows_are_not_players(monkeypatch: pytest.MonkeyPatch) -> None:
    import sportsdataverse.wnba as wnba

    row = {"season": 2008, "season_type": "regular-season", "game_id": "g", "min": 40, "pts": 20}
    raw = pl.DataFrame(
        [
            row | {"team_id": 1, "player_id": None, "matchup": "LAS vs. SEA", "min": 200, "pts": 77},
            row | {"team_id": 1, "player_id": 10, "matchup": "LAS vs. SEA"},
            row | {"team_id": 2, "player_id": 20, "matchup": "SEA @ LAS", "pts": 15},
        ]
    )
    monkeypatch.setattr(wnba, "load_wnba_stats_player_game_logs", lambda seasons: raw)
    logs = sc.load_games("wnba", [2008])
    assert logs["player_id"].to_list() == [10, 20]
    assert sc.team_games(logs)["margin"].item() == 5


def test_win_chances_use_the_earlier_seasons_spread_only() -> None:
    from math import log
    from statistics import NormalDist

    # every forecast is 5 either way; season 1 misses by 10, so season 2's chances must come from a spread of 10
    side = [1.0, -1.0] * 10
    first = pl.DataFrame({"season": [1] * 20, "margin": [15 * x for x in side], "a": [5 * x for x in side]})
    won = [1.0] * 16 + [-1.0] * 4  # the forecast side wins 16 of 20
    second = pl.DataFrame({"season": [2] * 20, "margin": [6 * x * w for x, w in zip(side, won)], "a": first["a"]})
    q = NormalDist().cdf(5 / 10)
    want = -(0.8 * log(q) + 0.2 * log(1 - q))
    assert sc.metrics(pl.concat([first, second]), "a")["log_loss"] == pytest.approx(want)


def test_the_pass_mark_needs_both_parts() -> None:
    good = {"interval": [-3.0, -0.1], "seasons_better": 10, "seasons": 15}
    assert sc.passes(good)
    assert not sc.passes(good | {"interval": [-3.0, 0.1]})
    assert not sc.passes(good | {"seasons_better": 9})


def test_a_missing_rating_takes_the_newcomers_value() -> None:
    now = _ratings(2008, {10: 2.0, 20: 1.0, 30: -1.0}).with_columns(
        pl.when(pl.col("player_id") == 20).then(None).otherwise(pl.col("rapm")).alias("rapm")
    )
    values, fill = sc.player_values(now, _ratings(2007, {10: 0.0, 20: 0.0}), ["rapm"])
    assert fill == {"rapm": -1.0}
    assert dict(values.iter_rows()) == {10: 2.0, 20: -1.0, 30: -1.0}


@pytest.mark.parametrize(
    ("name", "failed", "seasons"),
    [
        ("nba", {"spm", "bpm"}, 15),
        ("wnba", {"spm", "bpm"}, 14),
        ("nba_2014_2026", {"spm"}, 13),
        ("wnba_2014_2026", {"spm", "bpm", "boban_projected_rating"}, 13),
    ],
)
def test_the_saved_verdicts_follow_from_the_saved_numbers(name: str, failed: set[str], seasons: int) -> None:
    saved = json.loads((sc.HERE / f"result_{name}.json").read_text())
    assert set(saved["rule"]) == {*sc.RATINGS, *sc.LATE_RATINGS}
    assert {c for c, v in saved["rule"].items() if not v["passed"]} == failed
    for col, verdict in saved["rule"].items():
        assert sc.passes(saved[verdict["read_on"]]["minus_rival"][col]) is verdict["passed"]
    assert len(saved["all_seasons"]["seasons"]) == seasons
