"""Unit + real-data tests for the general Elo engine (wexp.elo).

Real-data sanity floors are observed-with-margin on the NFL fixture
(2009/2020/2024 seasons); never lower them — debug the engine instead.
"""

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.wexp.elo import EloConfig, elo_ratings
from sportsdataverse.wexp.oracle_market import nfl_market_oracle_from_schedule
from sportsdataverse.wexp.scoring import brier_score, winner_accuracy

FIXDIR = Path(__file__).resolve().parents[1] / "fixtures" / "wexp"


@pytest.fixture(scope="module")
def nfl_games() -> pl.DataFrame:
    oracle = nfl_market_oracle_from_schedule(pl.read_parquet(FIXDIR / "nfl_schedule_sample.parquet"))
    return oracle.select(
        "game_id",
        "season",
        "week",
        "home_team",
        "away_team",
        "neutral_site",
        "home_margin",
        "home_win",
    )


def test_elo_output_contract_and_bounds(nfl_games):
    out = elo_ratings(nfl_games, EloConfig())
    assert out.height == nfl_games.height
    for c in ("home_elo_pre", "away_elo_pre", "p_home"):
        assert c in out.columns
    assert out["p_home"].null_count() == 0
    assert out["p_home"].min() > 0.0
    assert out["p_home"].max() < 1.0
    # week-1 season-2009 games start at init +/- HFA only
    wk1 = out.filter((pl.col("season") == 2009) & (pl.col("week") == 1))
    assert wk1["home_elo_pre"].to_list() == [1500.0] * wk1.height


def test_elo_prefers_home_and_learns(nfl_games):
    out = elo_ratings(nfl_games, EloConfig())
    # HFA pushes week-1 p_home above 0.5 (non-neutral games)
    wk1 = out.filter((pl.col("season") == 2009) & (pl.col("week") == 1) & (pl.col("neutral_site") == False))  # noqa: E712
    assert wk1["p_home"].min() > 0.5
    # after mid-season, ratings separate: accuracy beats the home rule on wk5+
    late = out.filter(pl.col("week") >= 5).drop_nulls(["home_win", "p_home"])
    y, p = late["home_win"].to_numpy(), late["p_home"].to_numpy()
    # observed acc 0.6313, brier 0.2186 (defaults, no tuning) on the fixture
    assert winner_accuracy(y, p) >= 0.58
    assert brier_score(y, p) <= 0.24


def test_elo_no_future_leak(nfl_games):
    """Poisoning a MID-WALK game's result must not change any pre-game value
    up to AND INCLUDING the poisoned game itself.

    A game's own margin can never affect its own pre-game rating — this is
    the through_week-INCLUSIVE production-bug class. Rows after the poisoned
    game legitimately differ (walk-forward propagation).
    """
    ordered = nfl_games.sort("season", "week", "game_id").with_row_index("__i")
    # poison the first week-8 game of 2020 — mid-walk, with downstream games
    target = ordered.filter((pl.col("season") == 2020) & (pl.col("week") == 8))
    assert target.height > 0
    idx = target["__i"][0]
    poisoned = ordered.with_columns(
        pl.when(pl.col("__i") == idx).then(pl.lit(-70.0)).otherwise(pl.col("home_margin")).alias("home_margin")
    ).drop("__i")
    base = elo_ratings(ordered.drop("__i"), EloConfig())
    out2 = elo_ratings(poisoned, EloConfig())
    # every row up to and including the poisoned game is byte-identical
    n = int(idx) + 1
    for col in ("home_elo_pre", "away_elo_pre", "p_home"):
        assert base[col].head(n).to_list() == out2[col].head(n).to_list()
    # and the poison DID propagate afterward (the walk is not a no-op)
    assert base["home_elo_pre"].to_list() != out2["home_elo_pre"].to_list()


def test_elo_season_carryover_reverts_toward_mean(nfl_games):
    full = elo_ratings(nfl_games, EloConfig(carryover=0.0))
    # with carryover=0 every season restarts at init: week-1 ratings all 1500
    wk1_2020 = full.filter((pl.col("season") == 2020) & (pl.col("week") == 1))
    assert wk1_2020["home_elo_pre"].to_list() == [1500.0] * wk1_2020.height
    # with carryover=1 the 2020 openers differ from init
    sticky = elo_ratings(nfl_games, EloConfig(carryover=1.0))
    wk1s = sticky.filter((pl.col("season") == 2020) & (pl.col("week") == 1))
    assert wk1s["home_elo_pre"].to_list() != [1500.0] * wk1s.height


def test_elo_neutral_site_gets_no_hfa():
    games = pl.DataFrame(
        {
            "game_id": ["a", "b"],
            "season": pl.Series([2023, 2023], dtype=pl.Int32),
            "week": pl.Series([1, 1], dtype=pl.Int32),
            "home_team": ["X", "Y"],
            "away_team": ["Z", "W"],
            "neutral_site": [True, False],
            "home_margin": [3.0, 3.0],
            "home_win": pl.Series([1, 1], dtype=pl.Int8),
        }
    )
    out = elo_ratings(games, EloConfig())
    p = {r["game_id"]: r["p_home"] for r in out.iter_rows(named=True)}
    assert p["a"] == pytest.approx(0.5)  # equal ratings, no HFA
    assert p["b"] > 0.5


def _conference_games() -> pl.DataFrame:
    # season 1: eight "A" teams and two "B" teams; A wins both cross-conference games, so the A mean
    # ends above 1500 and the B mean below. Season 2: one intra-conference game in each.
    rows = [
        (1, "A0", "B0", "A", "B", 20.0),
        (1, "A1", "A2", "A", "A", 3.0),
        (1, "A3", "A4", "A", "A", -7.0),
        (1, "A5", "A6", "A", "A", 1.0),
        (1, "A7", "B1", "A", "B", 14.0),
        (2, "A0", "A1", "A", "A", 3.0),
        (2, "B0", "B1", "B", "B", 3.0),
    ]
    return pl.DataFrame(
        {
            "game_id": [f"g{i}" for i in range(len(rows))],
            "season": pl.Series([r[0] for r in rows], dtype=pl.Int32),
            "week": pl.Series([1] * len(rows), dtype=pl.Int32),
            "home_team": [r[1] for r in rows],
            "away_team": [r[2] for r in rows],
            "neutral_site": [False] * len(rows),
            "home_margin": [r[5] for r in rows],
            "home_conference": [r[3] for r in rows],
            "away_conference": [r[4] for r in rows],
        }
    )


def test_elo_season_start_regresses_to_the_conference_mean():
    games = _conference_games()
    cfg = EloConfig(carryover=0.0, season_start_group="conference")
    out = elo_ratings(games, cfg)
    # end-of-season-1 ratings: replay season 1 as a second season with no reversion; each team plays
    # once, so every pre-game rating of the replay is that team's season-1 end
    end = elo_ratings(
        pl.concat([games.filter(pl.col("season") == 1), games.filter(pl.col("season") == 1).with_columns(season=2)]),
        EloConfig(carryover=1.0),
    ).filter(pl.col("season") == 2)
    a_end = {r["home_team"]: r["home_elo_pre"] for r in end.iter_rows(named=True)}
    a_end |= {r["away_team"]: r["away_elo_pre"] for r in end.iter_rows(named=True)}
    a_mean = sum(v for t, v in a_end.items() if t.startswith("A")) / 8
    assert a_mean > 1500.0
    s2 = {r["game_id"]: r for r in out.filter(pl.col("season") == 2).iter_rows(named=True)}
    # A has eight rated teams: carryover 0 puts every A team on the A mean
    assert s2["g5"]["home_elo_pre"] == pytest.approx(a_mean)
    assert s2["g5"]["away_elo_pre"] == pytest.approx(a_mean)
    # B has two (< MIN_GROUP_SIZE): the league mean, not the (low) B mean
    assert s2["g6"]["home_elo_pre"] == pytest.approx(1500.0)
    assert s2["g6"]["away_elo_pre"] == pytest.approx(1500.0)
    # a min_group_size of 2 lets B anchor itself, below the league mean
    low = elo_ratings(games, EloConfig(carryover=0.0, season_start_group="conference", min_group_size=2))
    assert low.filter(pl.col("game_id") == "g6")["home_elo_pre"].item() < 1500.0


def test_elo_season_start_target_ignores_this_seasons_games_and_old_teams():
    s1 = _conference_games().filter(pl.col("season") == 1)
    a_mean_end = elo_ratings(pl.concat([s1, s1.with_columns(season=2)]), EloConfig(carryover=1.0)).filter(
        pl.col("season") == 2
    )
    ends = dict(zip(a_mean_end["home_team"], a_mean_end["home_elo_pre"], strict=True)) | dict(
        zip(a_mean_end["away_team"], a_mean_end["away_elo_pre"], strict=True)
    )
    a_mean = sum(v for t, v in ends.items() if t.startswith("A")) / 8

    def season_two(margin: float, switcher_conf: str) -> pl.DataFrame:
        # week 1: a cross-conference game whose result must not reach A7's target;
        # week 2: A7's first game, and A2 (an "A" team last season) now labelled B
        s2 = pl.DataFrame(
            {
                "game_id": ["w1", "w2", "w3"],
                "season": pl.Series([2, 2, 2], dtype=pl.Int32),
                "week": pl.Series([1, 2, 2], dtype=pl.Int32),
                "home_team": ["A0", "A7", "A2"],
                "away_team": ["B0", "A1", "B1"],
                "neutral_site": [False] * 3,
                "home_margin": [margin, 3.0, 3.0],
                "home_conference": ["A", "A", switcher_conf],
                "away_conference": ["B", "A", "B"],
            }
        )
        cfg = EloConfig(carryover=0.0, season_start_group="conference")
        out = elo_ratings(pl.concat([s1, s2]), cfg)
        return {r["game_id"]: r for r in out.iter_rows(named=True)}

    blowout, upset = season_two(40.0, "B"), season_two(-40.0, "B")
    assert blowout["w2"]["home_elo_pre"] == pytest.approx(a_mean)
    assert upset["w2"]["home_elo_pre"] == pytest.approx(a_mean)  # this season's margin never moves the target
    # a team that changed conference regresses to last season's group (A), not its new one (B)
    assert blowout["w3"]["home_elo_pre"] == pytest.approx(a_mean)

    # an old team that did not play last season does not count toward a group's size: six "C" teams
    # played in season 0 only, one more in season 1, so C has one team last season and falls back
    old = pl.DataFrame(
        {
            "game_id": ["o1", "o2", "o3", "o4", "o5", "n1"],
            "season": pl.Series([0, 0, 0, 1, 2, 2], dtype=pl.Int32),
            "week": pl.Series([1, 1, 1, 1, 1, 1], dtype=pl.Int32),
            "home_team": ["C1", "C3", "C5", "C7", "C7", "C1"],
            "away_team": ["C2", "C4", "C6", "X", "Y", "Z"],
            "neutral_site": [False] * 6,
            "home_margin": [9.0, 9.0, 9.0, 30.0, 1.0, 1.0],
            "home_conference": ["C"] * 6,
            "away_conference": ["C", "C", "C", None, None, None],
        }
    )
    rated = elo_ratings(old, EloConfig(carryover=0.0, season_start_group="conference"))
    assert rated.filter(pl.col("game_id") == "o5")["home_elo_pre"].item() == pytest.approx(1500.0)


def _season_one_ends() -> dict[str, float]:
    # each team plays once in season 1: replaying it as a no-reversion season 2 exposes every end rating
    s1 = _conference_games().filter(pl.col("season") == 1)
    replay = elo_ratings(pl.concat([s1, s1.with_columns(season=2)]), EloConfig(carryover=1.0))
    replay = replay.filter(pl.col("season") == 2)
    ends = dict(zip(replay["home_team"], replay["home_elo_pre"], strict=True))
    return ends | dict(zip(replay["away_team"], replay["away_elo_pre"], strict=True))


def test_elo_partial_carryover_shrinks_toward_the_group_mean():
    ends = _season_one_ends()
    a_mean = sum(v for t, v in ends.items() if t.startswith("A")) / 8
    out = elo_ratings(_conference_games(), EloConfig(carryover=0.5, season_start_group="conference"))
    g5 = out.filter(pl.col("game_id") == "g5").row(0, named=True)
    # target + c * (rating - target), with the A mean (not init) as the target
    assert g5["home_elo_pre"] == pytest.approx(a_mean + 0.5 * (ends["A0"] - a_mean))
    assert g5["away_elo_pre"] == pytest.approx(a_mean + 0.5 * (ends["A1"] - a_mean))
    assert g5["home_elo_pre"] != pytest.approx(1500.0 + 0.5 * (ends["A0"] - 1500.0))


def test_elo_min_group_size_is_inclusive():
    # group A has exactly eight of last season's teams
    games = _conference_games()
    at = elo_ratings(games, EloConfig(carryover=0.0, season_start_group="conference", min_group_size=8))
    over = elo_ratings(games, EloConfig(carryover=0.0, season_start_group="conference", min_group_size=9))
    assert at.filter(pl.col("game_id") == "g5")["home_elo_pre"].item() > 1500.0  # 8 >= 8: the A mean
    assert over.filter(pl.col("game_id") == "g5")["home_elo_pre"].item() == pytest.approx(1500.0)  # 8 < 9


def test_elo_predictor_carries_the_group_columns():
    from sportsdataverse.wexp.backtest import elo_predictor

    games = _conference_games()
    cfg = EloConfig(carryover=0.0, season_start_group="conference")
    history = games.filter(pl.col("season") == 1)
    slate = games.filter(pl.col("season") == 2)
    got = elo_predictor(cfg)(history, slate, None)
    want = elo_ratings(games, cfg).filter(pl.col("season") == 2)["p_home"]
    assert got.to_list() == pytest.approx(want.to_list())


def test_elo_unplayed_only_team_does_not_fill_a_group():
    # six "G" teams complete season-1 games and a seventh appears only in an unplayed one: G has six
    # of last season's teams, below MIN_GROUP_SIZE, so a returning G team falls back to init
    games = pl.DataFrame(
        {
            # G5 and G6 beat non-G teams, so G's mean sits above init and a seventh member would matter
            "game_id": ["p1", "p2", "p3", "p4", "u1", "s2"],
            "season": pl.Series([1, 1, 1, 1, 1, 2], dtype=pl.Int32),
            "week": pl.Series([1, 1, 1, 1, 2, 1], dtype=pl.Int32),
            "home_team": ["G1", "G3", "G5", "G6", "G7", "G1"],
            "away_team": ["G2", "G4", "Y", "Z", "X", "G3"],
            "neutral_site": [False] * 6,
            "home_margin": [21.0, 14.0, 30.0, 10.0, None, 3.0],
            "home_conference": ["G"] * 6,
            "away_conference": ["G", "G", None, None, None, "G"],
        }
    )
    out = elo_ratings(games, EloConfig(carryover=0.0, season_start_group="conference"))
    s2 = out.filter(pl.col("game_id") == "s2").row(0, named=True)
    assert s2["home_elo_pre"] == pytest.approx(1500.0)
    assert s2["away_elo_pre"] == pytest.approx(1500.0)


def test_elo_min_group_size_must_be_positive():
    with pytest.raises(ValueError, match="min_group_size"):
        EloConfig(min_group_size=0)


def test_elo_one_group_matches_the_league_mean_target(nfl_games):
    # Elo is zero-sum from a common start, so one league-wide group's mean is init: same output
    base = elo_ratings(nfl_games, EloConfig(carryover=0.6))
    one = elo_ratings(
        nfl_games.with_columns(home_lg=pl.lit("NFL"), away_lg=pl.lit("NFL")),
        EloConfig(carryover=0.6, season_start_group="lg"),
    )
    assert one["p_home"].to_list() == pytest.approx(base["p_home"].to_list(), abs=1e-9)


def test_elo_season_start_group_needs_its_columns(nfl_games):
    with pytest.raises(ValueError, match="home_conference"):
        elo_ratings(nfl_games, EloConfig(season_start_group="conference"))


def _division_games(*, b1_conference: str | None = "B") -> pl.DataFrame:
    # division X holds B0, B1 and A2-A6 (seven teams); A0, A1 and A7 are in Y. X lost to A0, A7 and A1
    # in season 1, so the X mean sits below init and a division target is distinguishable from 1500
    games = _conference_games()
    x = ["B0", "B1", "A2", "A3", "A4", "A5", "A6"]
    division = {t: ("X" if t in x else "Y") for t in [*games["home_team"], *games["away_team"]]}
    games = games.with_columns(
        home_division=pl.col("home_team").replace_strict(division),
        away_division=pl.col("away_team").replace_strict(division),
    )
    if b1_conference is None:  # B1 carries no conference label at all
        games = games.with_columns(
            home_conference=pl.when(pl.col("home_team") == "B1").then(None).otherwise(pl.col("home_conference")),
            away_conference=pl.when(pl.col("away_team") == "B1").then(None).otherwise(pl.col("away_conference")),
        )
    return games


@pytest.mark.parametrize("b1_conference", ["B", None])
def test_elo_small_conference_falls_back_to_the_division_mean(b1_conference):
    ends = _season_one_ends()
    x_mean = sum(ends[t] for t in ["B0", "B1", "A2", "A3", "A4", "A5", "A6"]) / 7
    a_mean = sum(v for t, v in ends.items() if t.startswith("A")) / 8
    assert x_mean < 1500.0
    cfg = EloConfig(carryover=0.0, season_start_group="conference", fallback_group="division")
    out = elo_ratings(_division_games(b1_conference=b1_conference), cfg)
    s2 = {r["game_id"]: r for r in out.filter(pl.col("season") == 2).iter_rows(named=True)}
    # conference B has two teams (or B1 has no conference): the division X mean, not init
    assert s2["g6"]["home_elo_pre"] == pytest.approx(x_mean)
    assert s2["g6"]["away_elo_pre"] == pytest.approx(x_mean)
    # conference A is big enough, so its own mean wins over division Y
    assert s2["g5"]["home_elo_pre"] == pytest.approx(a_mean)


def test_elo_fallback_group_below_min_size_reaches_init():
    # min_group_size 8: conference A (8) still qualifies, division X (7) and conference B (2) do not
    cfg = EloConfig(carryover=0.0, season_start_group="conference", fallback_group="division", min_group_size=8)
    out = elo_ratings(_division_games(), cfg)
    g6 = out.filter(pl.col("game_id") == "g6").row(0, named=True)
    assert g6["home_elo_pre"] == pytest.approx(1500.0)
    assert out.filter(pl.col("game_id") == "g5")["home_elo_pre"].item() > 1500.0


def test_elo_fallback_group_needs_season_start_group():
    with pytest.raises(ValueError, match="fallback_group"):
        EloConfig(fallback_group="division")
    with pytest.raises(ValueError, match="differ"):
        EloConfig(season_start_group="conference", fallback_group="conference")


def test_elo_conference_level_comes_before_the_division_level():
    # A2 and A3 sit in conference A (8 teams) AND division X (7 teams): both levels qualify, so only
    # the finest-first order decides, and the A mean (above 1500) differs from the X mean (below)
    ends = _season_one_ends()
    a_mean = sum(v for t, v in ends.items() if t.startswith("A")) / 8
    x_mean = sum(ends[t] for t in ["B0", "B1", "A2", "A3", "A4", "A5", "A6"]) / 7
    games = _division_games()
    extra = games.filter(pl.col("game_id") == "g5").with_columns(
        game_id=pl.lit("g7"),
        home_team=pl.lit("A2"),
        away_team=pl.lit("A3"),
        home_division=pl.lit("X"),
        away_division=pl.lit("X"),
    )
    cfg = EloConfig(carryover=0.0, season_start_group="conference", fallback_group="division")
    g7 = elo_ratings(pl.concat([games, extra]), cfg).filter(pl.col("game_id") == "g7").row(0, named=True)
    assert g7["home_elo_pre"] == pytest.approx(a_mean)
    assert g7["away_elo_pre"] == pytest.approx(a_mean)
    assert a_mean != pytest.approx(x_mean)


def test_elo_fallback_group_needs_its_columns():
    with pytest.raises(ValueError, match="home_division"):
        elo_ratings(_conference_games(), EloConfig(season_start_group="conference", fallback_group="division"))


def test_elo_predictor_carries_the_fallback_columns():
    from sportsdataverse.wexp.backtest import elo_predictor

    games = _division_games()
    cfg = EloConfig(carryover=0.0, season_start_group="conference", fallback_group="division")
    got = elo_predictor(cfg)(games.filter(pl.col("season") == 1), games.filter(pl.col("season") == 2), None)
    want = elo_ratings(games, cfg).filter(pl.col("season") == 2)["p_home"]
    assert got.to_list() == pytest.approx(want.to_list())


def test_elo_division_label_follows_last_season():
    # every conference is one team (too small), so the division decides. X beats Y in seasons 1-2;
    # X0 plays season 2 labelled Y, so in season 3 it shares Y0's target (the Y mean, below init).
    # A stale label would put X0 in X, whose six other teams are too few: init, not the Y mean.
    rows = []
    for season in (1, 2):
        for i in range(7):
            div = "Y" if (season == 2 and i == 0) else "X"
            rows.append((season, f"X{i}", f"Y{i}", div, "Y", 0.0 if div == "Y" else 10.0))
    rows.append((3, "X0", "Y0", "Y", "Y", 3.0))
    games = pl.DataFrame(
        {
            "game_id": [f"d{i}" for i in range(len(rows))],
            "season": pl.Series([r[0] for r in rows], dtype=pl.Int32),
            "week": pl.Series([1] * len(rows), dtype=pl.Int32),
            "home_team": [r[1] for r in rows],
            "away_team": [r[2] for r in rows],
            "neutral_site": [False] * len(rows),
            "home_margin": [r[5] for r in rows],
            "home_conference": [f"c_{r[1]}" for r in rows],
            "away_conference": [f"c_{r[2]}" for r in rows],
            "home_division": [r[3] for r in rows],
            "away_division": [r[4] for r in rows],
        }
    )
    cfg = EloConfig(carryover=0.0, season_start_group="conference", fallback_group="division")
    s3 = elo_ratings(games, cfg).filter(pl.col("season") == 3).row(0, named=True)
    assert s3["home_elo_pre"] == pytest.approx(s3["away_elo_pre"])
    assert s3["home_elo_pre"] < 1500.0
