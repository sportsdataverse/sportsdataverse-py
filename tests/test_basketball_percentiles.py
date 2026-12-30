"""Team-game percentile ladders on real ESPN box scores (``tests/fixtures/basketball_percentiles/README.md``).

The oracle for the rates is the game page's own per-game function, :func:`team_game_rates`.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

import sportsdataverse
from sportsdataverse.analytics.basketball_percentiles import (
    PERCENTILES,
    PERCENTILES_SCHEMA,
    TEAM_GAME_METRICS,
    TEAM_GAMES_SCHEMA,
    basketball_percentiles,
    basketball_team_games,
)
from sportsdataverse.nba.nba_game_page import game_regulation_periods, team_game_rates

FIX = Path(__file__).parent / "fixtures" / "basketball_percentiles"
GAME_PAGE_RATES = ("efg_pct", "tov_pct", "orb_pct", "ft_rate", "possessions", "off_rtg", "pace")
SLICES = {"wnba": "wnba_2026", "nba": "nba_2020", "wbb": "wbb_2007"}


def _read(league: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    name = SLICES[league]
    return pl.read_parquet(FIX / f"{name}_team_box.parquet"), pl.read_parquet(FIX / f"{name}_schedule.parquet")


@pytest.fixture(scope="module")
def games() -> dict[str, pl.DataFrame]:
    return {lg: basketball_team_games(*_read(lg), lg) for lg in SLICES}


@pytest.mark.parametrize("league", list(SLICES))
def test_the_rates_are_the_game_pages(games, league):
    box, schedule = _read(league)
    ours = games[league]
    assert ours.schema == pl.Schema(TEAM_GAMES_SCHEMA) and ours.height > 0
    meta = {r["game_id"]: r for r in schedule.iter_rows(named=True)}
    ids = ours["game_id"].unique().sort()
    checked = 0
    for gid in ids.gather_every(max(1, len(ids) // 40)):
        m = meta[gid]
        page = team_game_rates(
            box.filter(pl.col("game_id") == gid),
            league=league,
            periods=int(m["status_period"]),
            regulation_periods=game_regulation_periods(
                league, season=m["season"], format_regulation_periods=m["format_regulation_periods"]
            ),
        ).with_columns(pl.col("team_id").cast(pl.Int64))
        both = page.join(ours.filter(pl.col("game_id") == gid), on="team_id", suffix="_ours", validate="1:1")
        assert both.height == 2
        for c in GAME_PAGE_RATES:
            assert both[f"{c}_ours"].to_list() == pytest.approx(both[c].to_list(), abs=1e-9), (gid, c)
            checked += both[c].drop_nulls().len()
    assert checked > 100


def test_exhibitions_and_the_play_in_are_out(games):
    _, schedule = _read("nba")
    kinds = schedule.group_by("season_type", "type_abbreviation").len().sort("season_type", "type_abbreviation").rows()
    assert kinds == [(2, "ALLSTAR", 1), (2, "STD", 28), (5, "STD", 1)]
    # the All-Star Game, the Rising Stars game (typed STD) and the Portland-Memphis play-in
    assert set(schedule["game_id"]) - set(games["nba"]["game_id"]) == {401197813, 401197814, 401236333}


def test_a_college_game_needs_two_division_one_teams():
    """2014-15 men: 400585684 was played against team 2823, which is not in Division I."""
    slices = FIX.parent / "rolling_windows"
    box = pl.read_parquet(slices / "mbb_team_box_2015_slice.parquet")
    schedule = pl.read_parquet(slices / "mbb_schedule_2015_slice.parquet")
    ours = basketball_team_games(box, schedule, "mbb")
    assert set(box["game_id"]) - set(ours["game_id"]) == {400585684}
    assert ours.height == 4 and ours["off_rtg"].null_count() == 0


def test_ladder_is_the_linear_quantile_of_the_season(games):
    ladder = basketball_percentiles(games["wnba"])
    assert ladder.schema == pl.Schema(PERCENTILES_SCHEMA)
    assert tuple(ladder["pctile"]) == PERCENTILES and ladder["season"].unique().to_list() == [2026]
    assert ladder["team_games"].unique().to_list() == [games["wnba"].height]
    for metric in TEAM_GAME_METRICS:
        values = sorted(games["wnba"][metric].drop_nulls().to_list())
        at = 0.9 * (len(values) - 1)
        lo = int(at)
        want = values[lo] + (at - lo) * (values[lo + 1] - values[lo])
        assert ladder.filter(pl.col("pctile") == 0.9)[metric].item() == pytest.approx(want, abs=1e-9), metric
        assert ladder[metric].is_sorted() and ladder[metric].null_count() == 0, metric


def test_unrecorded_stats_are_null_not_zero(games):
    """WBB 2006-07: no turnovers in the box, and no blocks, and half the games list 0 steals for both teams."""
    ours = games["wbb"]
    box, _ = _read("wbb")
    zero = box.group_by("game_id").agg(pl.col("blocks", "steals").fill_null(0).sum())
    no_steals = zero.filter(pl.col("steals") == 0)["game_id"]
    assert (zero["blocks"] == 0).all() and len(no_steals) == 228 and zero.height == 464
    assert set(ours.filter(pl.col("stl").is_null())["game_id"]) == set(no_steals)
    assert ours["possessions"].null_count() == ours["tov_pct"].null_count() == ours.height
    ladder = basketball_percentiles(ours)
    for metric in ("possessions", "pace", "off_rtg", "tov_pct", "blk", "blk_pct"):
        assert ladder[metric].null_count() == ladder.height, metric
    for metric in ("pts", "efg_pct", "ft_rate", "orb_pct"):
        assert ladder[metric].null_count() == 0, metric


def test_nba_team_rebounds_in_the_total_do_not_blank_or_inflate_rebounds(games):
    # In these 2019-20 boxes 48 of 60 totals also count 2 to 13 team rebounds; the columns themselves are right.
    box, _ = _read("nba")
    own = box["offensive_rebounds"].cast(pl.Int64) + box["defensive_rebounds"].cast(pl.Int64)
    assert (own != box["total_rebounds"]).sum() > 30
    ours = games["nba"].join(
        box.select(pl.col("game_id", "team_id").cast(pl.Int64), own.cast(pl.Float64).alias("own")),
        on=["game_id", "team_id"],
        validate="1:1",
    )
    assert ours["reb"].to_list() == ours["own"].to_list()
    assert ours["orb_pct"].null_count() == ours["drb_pct"].null_count() == 0
    # one side's offensive share and the other's defensive share are the same rebounds
    pair = ours.join(ours, left_on=["game_id", "team_id"], right_on=["game_id", "opponent_team_id"], suffix="_opp")
    assert (pair["orb_pct"] + pair["drb_pct_opp"]).to_list() == pytest.approx([1.0] * ours.height)


def test_seasons_stack_and_empty_inputs_keep_the_schema(games):
    two = basketball_percentiles(pl.concat([games["wnba"], games["nba"]]))
    assert two.select("season", "pctile").rows() == [(y, p) for y in (2020, 2026) for p in PERCENTILES]
    none = basketball_team_games(*(f.head(0) for f in _read("nba")), "nba")
    assert none.schema == pl.Schema(TEAM_GAMES_SCHEMA) and none.height == 0
    assert basketball_percentiles(none).schema == pl.Schema(PERCENTILES_SCHEMA)
    with pytest.raises(ValueError, match="league must be one of"):
        basketball_team_games(*_read("nba"), "nfl")


def test_package_level_export():
    assert sportsdataverse.basketball_percentiles is basketball_percentiles
    assert sportsdataverse.basketball_team_games is basketball_team_games


def test_the_doubled_2002_to_2012_nba_turnovers_are_undone():
    # The 2005 Finals: ESPN's total_turnovers is twice team_turnovers in all 14 rows, and team_turnovers is above
    # turnovers (the players' count) in 11 of them, e.g. 6/9/18. In the full 2010 season the play-by-play logs 14.09
    # turnovers a team-game, against 14.16 under team_turnovers, 13.49 under turnovers and 28.3 under total_turnovers.
    box = pl.read_parquet(FIX / "nba_2005_team_box.parquet")
    assert (box["total_turnovers"] == 2 * box["team_turnovers"]).all()
    assert (box["team_turnovers"] > box["turnovers"]).sum() == 11
    ours = basketball_team_games(box, pl.read_parquet(FIX / "nba_2005_schedule.parquet"), "nba")
    want = box.select(pl.col("game_id", "team_id").cast(pl.Int64), pl.col("team_turnovers").cast(pl.Float64))
    both = ours.join(want, on=["game_id", "team_id"], validate="1:1")
    assert both.height == 14 and both["tov"].to_list() == both["team_turnovers"].to_list()


@pytest.mark.parametrize("name,league,total", [("nba_2014", "nba", 6), ("wnba_2007", "wnba", 4)])
def test_as_many_team_turnovers_as_player_ones_is_not_a_doubled_count(name, league, total):
    # New York, 3 player + 3 team turnovers (NBA 2014) and 2 + 2 (WNBA 2007): the total is right in both
    box = pl.read_parquet(FIX / f"{name}_team_box.parquet")
    assert ((box["turnovers"] == box["team_turnovers"]) & (box["total_turnovers"] == total)).sum() == 1
    out = team_game_rates(box, league=league).sort("team_id")
    assert out["total_turnovers"].to_list() == box.sort("team_id")["total_turnovers"].to_list()


def test_the_game_story_reads_the_same_turnovers():
    from sportsdataverse.nba.nba_game_story import _team_rows

    box = pl.read_parquet(FIX / "nba_2005_team_box.parquet")
    rows = _team_rows(box, "nba").join(
        box.select(pl.col("game_id", "team_id").cast(pl.Int64), "team_turnovers"), on=["game_id", "team_id"]
    )
    assert rows.height == 14 and rows["tov"].to_list() == rows["team_turnovers"].cast(pl.Float64).to_list()


def _box_2008() -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """2007-08 team boxes with the player boxes' own rebound sums: 11 regular-season games and the Finals."""
    box = pl.read_parquet(FIX / "nba_2008_team_box.parquet")
    players = pl.read_parquet(FIX / "nba_2008_player_rebounds.parquet")
    return box, pl.read_parquet(FIX / "nba_2008_schedule.parquet"), players


def _with_players(rows: pl.DataFrame, players: pl.DataFrame) -> pl.DataFrame:
    ids = rows.with_columns(pl.col("game_id", "team_id").cast(pl.Int64))
    return ids.join(players, on=["game_id", "team_id"], suffix="_players", validate="1:1")


def test_the_2007_08_regular_season_rebounds_go_back_to_their_columns():
    from sportsdataverse.nba.nba_game_page import _repair_shifted_rebounds

    box, schedule, players = _box_2008()
    raw = _with_players(box, players)
    regular = pl.col("season_type") == 2
    # as published: the defensive column holds the players' offensive rebounds in the regular season only
    assert (raw.filter(regular)["defensive_rebounds"] == raw.filter(regular)["offensive_rebounds_players"]).all()
    assert (raw.filter(~regular)["defensive_rebounds"] == raw.filter(~regular)["defensive_rebounds_players"]).all()

    fixed = _repair_shifted_rebounds(box)
    both = _with_players(fixed, players)
    assert both.height == 34 and fixed.schema == box.schema
    for col in ("offensive_rebounds", "defensive_rebounds"):
        assert both[col].to_list() == both[f"{col}_players"].to_list(), col
    team = both["total_rebounds"].cast(pl.Int64) - both["offensive_rebounds"] - both["defensive_rebounds"]
    assert team.is_between(1, 19).all()  # the uncredited team rebounds, as in any other season
    assert _repair_shifted_rebounds(fixed).equals(fixed)

    ours = _with_players(basketball_team_games(box, schedule, "nba"), players)
    assert ours["reb"].to_list() == (ours["offensive_rebounds"] + ours["defensive_rebounds"]).to_list()


def test_every_possession_count_reads_the_repaired_2007_08_rebounds():
    from sportsdataverse._common.official_seasons import official_game_rows
    from sportsdataverse.nba.nba_game_page import team_game_rates
    from sportsdataverse.nba.nba_game_story import _team_rows
    from sportsdataverse.nba.nba_team_ratings import raw_game_efficiency

    box, schedule, players = _box_2008()
    truth = _with_players(box, players).with_columns(
        est=pl.col("field_goals_attempted").cast(pl.Float64)
        - pl.col("offensive_rebounds_players")
        + 0.44 * pl.col("free_throws_attempted")
    )
    poss = truth.with_columns(poss=(pl.col("est") + pl.col("team_turnovers")).mean().over("game_id"))
    by_game = dict(poss.select("game_id", "poss").unique().iter_rows())
    rates = pl.concat([team_game_rates(g) for _, g in box.group_by("game_id")])
    rows = official_game_rows(box, schedule, league="nba", season_type=None)
    for frame, col in ((rates, "possessions"), (_team_rows(box, "nba"), "poss"), (rows, "possessions")):
        got = dict(frame.select(pl.col("game_id").cast(pl.Int64), col).iter_rows())
        assert got == pytest.approx(by_game), col
    orb = _with_players(rates, players).with_columns(opp=pl.col("defensive_rebounds").sum().over("game_id"))
    want = orb["offensive_rebounds"] / (orb["offensive_rebounds"] + orb["opp"] - orb["defensive_rebounds"])
    assert orb["orb_pct"].to_list() == pytest.approx(want.to_list())

    # the ratings count the players' turnovers only
    own = truth.with_columns(poss=(pl.col("est") + pl.col("turnovers")).mean().over("game_id"))
    names = {"home_id": "home_team_id", "away_id": "away_team_id", "game_date": "date"}
    sched = schedule.rename(names)
    eff = raw_game_efficiency(sched, box).select(pl.col("game_id").cast(pl.Int64), "poss")
    assert dict(eff.iter_rows()) == pytest.approx(dict(own.select("game_id", "poss").unique().iter_rows()))


def test_sparse_ladders_survive_numpy_missing_values_and_ties(games):
    # A float array round trip represents unreported stats as NaN instead of null.
    source = games["wbb"]
    replay = source.with_columns(pl.Series(m, source[m].to_numpy()) for m in TEAM_GAME_METRICS)
    expected = basketball_percentiles(source)
    assert expected["stl"].n_unique() < expected.height
    assert expected["stl"].is_sorted()
    assert basketball_percentiles(replay).equals(expected)
