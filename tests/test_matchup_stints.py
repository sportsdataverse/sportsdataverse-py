"""``matchup_stints`` on the four leagues' game-stint fixtures (``tests/fixtures/bb_game_stints`` / ``bb_game_impact``)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.game_stints import matchup_stints, matchup_stints_schema
from sportsdataverse.mbb.mbb_game_stints import ncaa_stint_rows
from sportsdataverse.nba.nba_game_stints import nba_stint_rows

FIX = Path(__file__).resolve().parent / "fixtures"
#: league -> (period length, overtime length)
PERIODS = {"mbb": (1200.0, 300.0), "wbb": (600.0, 300.0), "nba": (720.0, 300.0), "wnba": (600.0, 300.0)}
REGULATION = {"mbb": 2, "wbb": 4, "nba": 4, "wnba": 4}


def _college(lg: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    pbp = pl.read_parquet(FIX / "bb_game_stints" / f"ncaa_{lg}_pbp_2025.parquet")
    pos = pl.read_parquet(FIX / "bb_game_stints" / f"ncaa_{lg}_possessions_2025.parquet")
    rows = ncaa_stint_rows(pbp, pos, league={"mbb": "mens", "wbb": "womens"}[lg])
    final = pbp.group_by(pl.col("contest_id").alias("game_id")).agg(
        pl.col("home_score").max().alias("home_final"), pl.col("away_score").max().alias("away_final")
    )
    return rows, final


def _pro(lg: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    year, league_id = {"nba": (2025, "00"), "wnba": (2026, "10")}[lg]

    def read(name: str) -> pl.DataFrame:
        folder = "bb_game_stints" if name in ("pbp", "possessions") else "bb_game_impact"
        return pl.read_parquet(FIX / folder / f"{lg}_{name}_{year}.parquet")

    schedule = read("schedule")
    rows = nba_stint_rows(read("pbp"), read("game_lineups"), read("possessions"), schedule, league_id=league_id)
    final = schedule.select("game_id", pl.col("home_pts").alias("home_final"), pl.col("away_pts").alias("away_final"))
    return rows, final


@pytest.fixture(scope="module", params=["mbb", "wbb", "nba", "wnba"])
def case(request: pytest.FixtureRequest) -> tuple[str, pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    lg = request.param
    rows, final = (_college if lg in ("mbb", "wbb") else _pro)(lg)
    dtype = pl.Utf8() if lg in ("mbb", "wbb") else pl.Int64()
    return lg, rows, final, matchup_stints(rows, player_dtype=dtype)


def test_a_periods_stints_cover_its_clock(case: tuple[str, pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    lg, _, _, out = case
    length, ot = PERIODS[lg]
    per = out.group_by("game_id", "period").agg(pl.col("seconds").sum().round(6))
    expected = pl.when(pl.col("period") <= REGULATION[lg]).then(length).otherwise(ot)
    assert per.select((pl.col("seconds") == expected).all()).item()
    # each stint starts where the previous one in the period ended
    nxt = out.with_columns(pl.col("clock_in").shift(-1).over("game_id", "period", order_by="stint_number").alias("n"))
    assert nxt.filter(pl.col("n").is_not_null()).select((pl.col("clock_out") == pl.col("n")).all()).item()


def test_points_add_up_to_the_final(case: tuple[str, pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, _, final, out = case
    got = out.group_by("game_id").agg(pl.col("home_pts").sum(), pl.col("away_pts").sum()).join(final, on="game_id")
    assert got.height == out["game_id"].n_unique()
    assert got.select(
        ((pl.col("home_pts") == pl.col("home_final")) & (pl.col("away_pts") == pl.col("away_final"))).all()
    ).item()


def test_every_row_in_one_stint_and_a_stint_is_one_matchup(
    case: tuple[str, pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    _, rows, _, out = case
    assert out["n_actions"].sum() == rows.height
    assert out.select("game_id", "stint_number").is_unique().all()
    side = [f"{s}_player_{i}" for s in ("home", "away") for i in range(1, 6)]
    # consecutive stints of a game differ in the period or in someone on the floor
    moved = out.with_columns(
        pl.any_horizontal(
            [
                pl.col(c).ne_missing(pl.col(c).shift(1).over("game_id", order_by="stint_number"))
                for c in [*side, "period"]
            ]
        ).alias("m")
    ).filter(pl.col("stint_number") > 1)
    assert moved["m"].all()


def test_empty_input_and_schema() -> None:
    rows, _ = _college("mbb")
    empty = matchup_stints(rows.head(0), player_dtype=pl.Utf8())
    assert empty.height == 0 and empty.schema == pl.Schema(matchup_stints_schema(pl.Utf8()))
    out = matchup_stints(rows, player_dtype=pl.Utf8())
    assert out.schema == pl.Schema(matchup_stints_schema(pl.Utf8()))


#: Observed on the fixtures: one stint per run of the same ten players (a change on either side, or a new
#: period, starts the next).
STINTS = {"mbb": 411, "wbb": 409, "nba": 530, "wnba": 592}


def test_stint_counts_sorted_sides_and_row_order(case: tuple[str, pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    lg, rows, _, out = case
    assert out.height == STINTS[lg]
    for side in ("home", "away"):
        cols = [pl.col(f"{side}_player_{i}") for i in range(1, 6)]
        pairs = [(a <= b) | a.is_null() | b.is_null() for a, b in zip(cols, cols[1:])]
        assert out.select(pl.all_horizontal(pairs).all()).item()  # each side's set, sorted
    dtype = out.schema["home_player_1"]
    shuffled = matchup_stints(rows.sample(fraction=1.0, shuffle=True, seed=3), player_dtype=dtype)
    assert shuffled.equals(out)  # game order comes from ``order``, not the row order
