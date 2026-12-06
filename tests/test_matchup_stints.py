"""``matchup_stints`` on the four leagues' game-stint fixtures (``tests/fixtures/bb_game_stints`` / ``bb_game_impact``)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.game_impact import AWAY_SLOTS as AWAY
from sportsdataverse._common.game_impact import HOME_SLOTS as HOME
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


#: Observed on the fixtures: one stint per run of the same ten players with time on it (a change on either side,
#: or a new period, starts the next; the 0-second runs of a multi-player substitution fold into the next).
STINTS = {"mbb": 409, "wbb": 408, "nba": 522, "wnba": 499}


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


def test_no_zero_second_stints_numbered_per_game(case: tuple[str, pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, rows, _, out = case
    assert (out["seconds"] > 0).all()  # a multi-player substitution's half-made lineups fold into the next stint
    numbers = out.group_by("game_id").agg(
        pl.col("stint_number").min().alias("lo"), pl.col("stint_number").max().alias("hi"), pl.len()
    )
    assert numbers.select(((pl.col("lo") == 1) & (pl.col("hi") == pl.col("len"))).all()).item()
    # every row with time on it has its stint's ten players (the folded 0-second rows are the only exceptions)
    side = [pl.concat_list(s).list.drop_nulls().list.unique().list.sort() for s in (HOME, AWAY)]
    timed = (
        rows.filter(pl.col("seconds") > 0).sort("game_id", "order").with_columns(side[0].alias("h"), side[1].alias("a"))
    )
    stint_sets = out.select(
        "game_id",
        "period",
        "clock_in",
        "clock_out",
        pl.concat_list([f"home_player_{i}" for i in range(1, 6)]).list.drop_nulls().alias("sh"),
        pl.concat_list([f"away_player_{i}" for i in range(1, 6)]).list.drop_nulls().alias("sa"),
    )
    joined = timed.join(stint_sets, on=["game_id", "period"]).filter(
        (pl.col("clock") + pl.col("seconds") <= pl.col("clock_in") + 1e-9)
        & (pl.col("clock") >= pl.col("clock_out") - 1e-9)
    )
    assert joined.select(((pl.col("h") == pl.col("sh")) & (pl.col("a") == pl.col("sa"))).all()).item()


def test_a_player_listed_twice_counts_once_and_nulls_trail() -> None:
    rows, _ = _college("mbb")
    first = rows.with_row_index("_i").filter(pl.col("home_1").is_not_null())["_i"][0]
    doubled = (
        rows.with_row_index("_i")
        .with_columns(pl.when(pl.col("_i") == first).then(pl.col("home_1")).otherwise(pl.col("home_2")).alias("home_2"))
        .drop("_i")
    )
    out = matchup_stints(doubled, player_dtype=pl.Utf8())
    homes = out.select(pl.concat_list([f"home_player_{i}" for i in range(1, 6)]).alias("h"))["h"]
    for h in homes.to_list():
        known = [x for x in h if x is not None]
        assert len(set(known)) == len(known)  # nobody twice
        assert h[: len(known)] == known  # nulls only at the end


def test_stints_end_the_period_at_zero_even_if_the_last_row_does_not(
    case: tuple[str, pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    # a row builder that leaves a period's last row at a clock above 0 (CodeRabbit): the stints still tile it
    _, rows, _, out = case
    last = pl.col("order").rank("ordinal", descending=True).over("game_id", "period") == 1
    shifted = rows.with_columns(pl.when(last).then(pl.col("clock") + 20).otherwise(pl.col("clock")).alias("clock"))
    got = matchup_stints(shifted, player_dtype=out.schema["home_player_1"])
    ends = got.group_by("game_id", "period").agg(pl.col("clock_out").sort_by("stint_number").last())
    assert (ends["clock_out"] == 0).all()
    assert got.select("clock_in", "clock_out", "seconds").equals(out.select("clock_in", "clock_out", "seconds"))


def _synthetic(spec: list[tuple[float, list[int], int]]) -> pl.DataFrame:
    """One NBA period of stint rows: (seconds, home five, home points); the away five never changes."""
    rows, clock = [], 720.0
    for order, (seconds, home, pts) in enumerate(spec):
        clock -= seconds
        row = {"season": 2025, "game_id": "g", "home_team_id": 1, "away_team_id": 2, "period": 1, "order": order}
        row |= {"clock": clock, "seconds": seconds, "home_pts": pts, "away_pts": 0}
        row |= {"home_poss": int(seconds > 0), "away_poss": 0}
        row |= {f"home_{i + 1}": p for i, p in enumerate(home)} | {f"away_{i + 1}": 11 + i for i in range(5)}
        rows.append(row)
    return pl.DataFrame(rows, schema_overrides={"seconds": pl.Float64, "clock": pl.Float64})


L1, L0, L2 = [1, 2, 3, 4, 5], [1, 2, 3, 4, 9], [1, 2, 3, 4, 6]


def test_a_lineup_that_changes_and_changes_back_at_one_clock_stays_one_stint() -> None:
    # round 2: L1, L0 for 0 seconds, L1 again (76 such pairs in MBB 2025) is one stint, not two of the same ten
    out = matchup_stints(_synthetic([(100.0, L1, 2), (0.0, L0, 0), (620.0, L1, 3)]), player_dtype=pl.Int64())
    assert out.select("stint_number", "seconds", "home_pts", "home_poss", "n_actions").rows() == [(1, 720.0, 5, 2, 3)]
    assert out["home_player_5"].to_list() == [5]


def test_a_zero_second_run_folds_into_the_next_stint() -> None:
    # the free throw logged with a half-made lineup belongs to the lineup that plays next
    out = matchup_stints(_synthetic([(300.0, L1, 0), (0.0, L0, 1), (420.0, L2, 0)]), player_dtype=pl.Int64())
    assert out.select("home_player_5", "home_pts", "n_actions", "minutes").rows() == [(5, 0, 1, 5.0), (6, 1, 2, 7.0)]


def test_possessions_minutes_and_teams_add_up(case: tuple[str, pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, rows, _, out = case
    sums = ["home_poss", "away_poss"]
    want = rows.group_by("game_id").agg(pl.col(sums).sum(), pl.col("home_team_id", "away_team_id").first())
    got = out.group_by("game_id").agg(pl.col(sums).sum(), pl.col("home_team_id", "away_team_id").first())
    assert got.sort("game_id").equals(want.sort("game_id").select(got.columns))
    assert out.select(((pl.col("minutes") - pl.col("seconds") / 60).abs() < 1e-6).all()).item()
