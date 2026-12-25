"""``{lg}_player_season_ranks`` on whole real seasons, against ESPN's own season averages."""

from __future__ import annotations

import math
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse._common.player_box_expected import PER36_MIN_N, player_game_box_rows, player_season_box_rates
from sportsdataverse._common.player_season_ranks import (
    LOWER_IS_BETTER,
    MIN_COHORT_PLAYERS,
    PLAYER_BOX_COLUMNS,
    PLAYER_SEASON_RANKS_SCHEMA,
    RANKED_RATES,
    _typical_team_games,
    player_season_ranks,
)
from sportsdataverse._common.rate_gates import PLAYER_BOX_MIN_N, PLAYER_RANK_MIN_N

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "bb_player_box_expected"
SEASONS = {"nba": 2024, "wnba": 2025}
# ESPN's season average -> the table's rate and its scale
ESPN = {
    "avgPoints": ("pts_pg", 1), "avgRebounds": ("reb_pg", 1), "avgAssists": ("ast_pg", 1),
    "avgSteals": ("stl_pg", 1), "avgBlocks": ("blk_pg", 1), "avgTurnovers": ("tov_pg", 1),
    "fieldGoalPct": ("fg_pct", 100), "threePointFieldGoalPct": ("fg3_pct", 100), "freeThrowPct": ("ft_pct", 100),
}  # fmt: skip


def _box(league: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"{league}_player_box_{SEASONS[league]}_league.parquet")


def _schedule(league: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / "pro_schedule_types.parquet").filter(league=league, season=SEASONS[league])


@pytest.fixture(scope="module")
def tables() -> dict[str, pl.DataFrame]:
    return {lg: player_season_ranks(_box(lg), league=lg, schedule=_schedule(lg)) for lg in SEASONS}


@pytest.fixture(scope="module")
def early() -> pl.DataFrame:
    """Two weeks of the 2025-26 men's season, 548 teams."""
    return player_season_ranks(pl.read_parquet(FIX / "mbb_player_box_2026_to_nov16.parquet"), league="mbb")


# Observed: 488 of the 571 NBA players and 171 of the 181 WNBA ones have ESPN's game count. ESPN also counts
# an appearance it lists at 0 minutes, which is no game here, so the others are short of it and never over.
@pytest.mark.parametrize(("league", "same_games", "players"), [("nba", 488, 571), ("wnba", 171, 181)])
def test_rates_are_espns_own_season_averages(
    tables: dict[str, pl.DataFrame], league: str, same_games: int, players: int
) -> None:
    espn = pl.read_parquet(FIX / f"{league}_espn_season_averages_{SEASONS[league]}.parquet")
    both = tables[league].join(espn, on=["season", "athlete_id"], how="inner", validate="1:1")
    assert tables[league].height == both.height == players
    assert (both["games"] <= both["gamesPlayed"]).all()
    same = both.filter(pl.col("games") == pl.col("gamesPlayed"))
    assert same.height == same_games
    for col, (rate, scale) in ESPN.items():
        d = same.select((pl.col(rate) * scale - pl.col(col)).abs()).drop_nulls().to_series()
        assert d.len() > 0.9 * same_games, rate
        # ESPN prints one decimal, so up to 0.05 is rounding. Observed past it, all NBA: one player's steals
        # (0.063), two's field goals (0.071) and one's threes (0.17), counted differently in the season line
        assert (d > 0.0501).sum() <= 2 and d.max() < 0.17, rate


# The 2023-24 titles as the NBA awarded them. Its minimum is 58 games, where this table's is minutes:
# Joel Embiid's 34.7 points in 39 games rank first here
def test_the_2024_nba_leaders_are_the_official_ones(tables: dict[str, pl.DataFrame]) -> None:
    names = _box("nba").unique("athlete_id").select(pl.col("athlete_id").cast(pl.Int64), "athlete_display_name")
    t = tables["nba"].join(names, on="athlete_id")
    assert t.filter(pl.col("pts_pg_rank") == 1)["athlete_display_name"].to_list() == ["Joel Embiid"]
    t = t.filter(pl.col("games") >= 58)
    leaders = {
        "pts_pg": ("Luka Doncic", 33.9), "reb_pg": ("Domantas Sabonis", 13.7), "ast_pg": ("Tyrese Haliburton", 10.9),
        "stl_pg": ("De'Aaron Fox", 2.0), "blk_pg": ("Victor Wembanyama", 3.6),
    }  # fmt: skip
    for rate, (who, value) in leaders.items():
        top = t.filter(pl.col(f"{rate}_rank") == pl.col(f"{rate}_rank").min())
        assert top["athlete_display_name"].to_list() == [who], rate
        assert round(top[rate].item(), 1) == value


# Observed floors: a quarter of 82 games of 48 minutes, and of 44 games of 40
@pytest.mark.parametrize(("league", "floor", "qualified"), [("nba", 984.0, 272), ("wnba", 440.0, 116)])
def test_the_minutes_minimum(tables: dict[str, pl.DataFrame], league: str, floor: float, qualified: int) -> None:
    t = tables[league]
    assert t["min_minutes"].unique().to_list() == [floor]
    assert t["qualified"].to_list() == (t["minutes"] >= floor).to_list()
    assert t["qualified"].sum() == qualified


def _gates(league: str) -> dict[str, float]:
    return {**PLAYER_BOX_MIN_N[league], **PER36_MIN_N[league], **PLAYER_RANK_MIN_N[league]}


@pytest.mark.parametrize("league", ["nba", "wnba", "mbb"])
def test_ranked_exactly_the_qualified_with_the_sample(
    tables: dict[str, pl.DataFrame], early: pl.DataFrame, league: str
) -> None:
    t = early if league == "mbb" else tables[league]
    gates = _gates(league)
    assert sorted(gates) == sorted(RANKED_RATES)  # every rate has a gate, and none is gated twice
    for m in RANKED_RATES:
        want = t.filter(pl.col("qualified") & pl.col(m).is_not_null() & (pl.col(f"{m}_n") >= gates[m]))
        got = t.filter(pl.col(f"{m}_rank").is_not_null())
        if want.height < MIN_COHORT_PLAYERS:
            assert got.is_empty(), m
            continue
        assert got["athlete_id"].to_list() == want["athlete_id"].to_list(), m
        v = got[m].to_numpy() * (1 if m in LOWER_IS_BETTER else -1)
        # average-tie ranks, counted out by hand
        rank = [float((v < x).sum() + ((v == x).sum() + 1) / 2) for x in v]
        np.testing.assert_allclose(got[f"{m}_rank"].to_numpy(), rank)
        np.testing.assert_allclose(got[f"{m}_pct"].to_numpy(), 100 * (len(v) + 1 - np.array(rank)) / (len(v) + 1))


def test_three_point_percentage_is_given_and_never_ranked(tables: dict[str, pl.DataFrame]) -> None:
    for lg, t in tables.items():
        assert math.isinf(PLAYER_RANK_MIN_N[lg]["fg3_pct"])
        assert t["fg3_pct"].count() > 100 and t["fg3_pct_rank"].count() == t["fg3_pct_pct"].count() == 0


def test_early_in_a_season_the_sample_gates_do_the_work(early: pl.DataFrame) -> None:
    # four games played: a quarter of 160 minutes, which one full game reaches
    assert early["min_minutes"].unique().to_list() == [40.0]
    q = early["qualified"].sum()
    assert early["pts_pg_rank"].count() == q
    # 220 minutes and 190 attempts: too few players are there yet for a ranking
    assert early["stl_per36_rank"].count() == 0 and early["ts_pct_rank"].count() == 0
    assert 0 < early["fg_pct_rank"].count() < q


def test_the_typical_team_is_counted_over_team_games() -> None:
    # 727 teams in the 2025-26 men's file, half of them outside Division I with a game or two
    games = pl.read_parquet(FIX / "mbb_team_games_2026.parquet")
    assert games.group_by("team_id").len()["len"].median() == 27.0
    assert _typical_team_games(games)["_team_games"].to_list() == [33.0]


@pytest.mark.parametrize("league", list(SEASONS))
def test_the_games_are_player_season_box_rates_games(tables: dict[str, pl.DataFrame], league: str) -> None:
    rates = player_season_box_rates(
        player_game_box_rows(_box(league), league=league, schedule=_schedule(league)), league=league
    )
    keep = ["season", "athlete_id", "team_id", "games", "minutes", "usg_pct", "pts_per36", "reb_per36", "ast_per36"]
    a, b = (x.select(keep).sort("athlete_id") for x in (tables[league], rates))
    assert a.select(keep[:4]).equals(b.select(keep[:4]))
    for c in keep[4:]:
        np.testing.assert_allclose(a[c].to_numpy(), b[c].to_numpy(), rtol=1e-12)


def test_a_stat_the_box_lacks_leaves_the_game_out_of_that_stat_only() -> None:
    box = _box("wnba")
    who = 3149391  # A'ja Wilson
    mine = box.filter((pl.col("athlete_id") == who) & (pl.col("season_type") == 2) & (pl.col("minutes") > 0))
    game = mine.sort("game_date")["game_id"][3]
    cut = box.with_columns(pl.when(pl.col("game_id") != game).then(pl.col("steals")).alias("steals"))
    before, after = (
        player_season_ranks(b, league="wnba", schedule=_schedule("wnba")).filter(athlete_id=who) for b in (box, cut)
    )
    out = mine.filter(pl.col("game_id") == game)
    assert after["stl_pg_n"].item() == before["games"].item() - 1 == after["games"].item() - 1
    assert after["stl_per36_n"].item() == before["stl_per36_n"].item() - int(out["minutes"].item())
    total = before["stl_pg"].item() * before["games"].item() - out["steals"].item()
    assert after["stl_pg"].item() == pytest.approx(total / after["stl_pg_n"].item())
    same = [c for c in PLAYER_SEASON_RANKS_SCHEMA if not c.startswith("stl_")]
    assert_frame_equal(after.select(same), before.select(same))


def test_schema_and_bad_league() -> None:
    empty = player_season_ranks(_box("nba").head(0), league="nba")
    assert dict(empty.schema) == PLAYER_SEASON_RANKS_SCHEMA and empty.height == 0
    assert set(PLAYER_BOX_COLUMNS) <= set(_box("nba").columns)
    with pytest.raises(ValueError, match="gleague"):
        player_season_ranks(_box("nba").head(5), league="gleague")


def test_the_wrapper_reads_the_release_and_its_schedule(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse.wnba import wnba_loaders, wnba_player_season_ranks

    monkeypatch.setattr(wnba_loaders, "load_wnba_player_boxscore", lambda seasons: _box("wnba"))
    monkeypatch.setattr(wnba_loaders, "load_wnba_schedule", lambda seasons: _schedule("wnba"))
    out = wnba_player_season_ranks(2025)
    assert_frame_equal(out, player_season_ranks(_box("wnba"), league="wnba", schedule=_schedule("wnba")))
    assert dict(out.schema) == PLAYER_SEASON_RANKS_SCHEMA
