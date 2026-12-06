"""``nba_pbp_possession_flags`` on the nine ``nba_pbp_canonical`` fixture games and one WNBA game (fixture README)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba.nba_pbp_canonical import _POSS_ADDED, nba_pbp_possession_flags

FIX = Path(__file__).parents[1] / "fixtures" / "nba_pbp_canonical"
MADE = (pl.col("action_type").str.strip_chars() == "Made Shot") & (pl.col("team_id") != 0)


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIX / "nba_pbp_canonical.parquet")


@pytest.fixture(scope="module")
def poss() -> pl.DataFrame:
    return pl.read_parquet(FIX / "nba_possessions.parquet")


@pytest.fixture(scope="module")
def out(pbp: pl.DataFrame, poss: pl.DataFrame) -> pl.DataFrame:
    return nba_pbp_possession_flags(pbp, poss)


def test_appends_columns_and_keeps_rows(pbp: pl.DataFrame, poss: pl.DataFrame, out: pl.DataFrame) -> None:
    assert out.columns == pbp.columns + list(_POSS_ADDED)
    assert out.select(pbp.columns).equals(pbp)
    assert nba_pbp_possession_flags(out, poss).equals(out)  # runs twice
    assert [out.schema[c] for c in _POSS_ADDED] == [pl.Int64, pl.Int64] + [pl.Boolean] * 4


def test_the_order_range_is_the_possession_number(pbp: pl.DataFrame, poss: pl.DataFrame, out: pl.DataFrame) -> None:
    by_number = pbp.join(
        poss.select("game_id", "possession_number", *_POSS_ADDED[:4]),
        on=["game_id", "possession_number"],
        how="left",
        maintain_order="left",
    )
    # every row gets the possession its own possession_number names
    assert out.select(by_number.columns).equals(by_number)
    assert out["offense_team_id"].null_count() == pbp["possession_number"].null_count() == 21


def test_offense_is_the_shooters_team(out: pl.DataFrame) -> None:
    made = out.filter(MADE)
    off = made.filter(pl.col("offense_team_id") != pl.col("team_id")).group_by("game_id").len()
    # Only in 0020000376, one of the 11 padded 2001 games the producer built 4 possessions for (one per period).
    # Over whole release seasons the offense is the shooter's team on 99.988% (2026), 99.922% (2016) and 99.947%
    # (2005) of made shots; 2001 is 99.555%, the padded games.
    assert off.rows() == [("0020000376", 34)]
    assert (made["offense_team_id"] != made["defense_team_id"]).all()


def test_flags_come_from_the_possessions(out: pl.DataFrame, poss: pl.DataFrame) -> None:
    per_poss = (
        out.filter(pl.col("is_transition").is_not_null())
        .group_by("game_id", "possession_number")
        .agg(pl.col("is_transition").first(), pl.col("is_garbage_time").first())
    )
    held = per_poss.join(
        poss.select(
            "game_id", "possession_number", pl.col("is_transition").alias("t"), pl.col("is_garbage_time").alias("g")
        ),
        on=["game_id", "possession_number"],
    )
    assert held.height == per_poss.height and (held["is_transition"] == held["t"]).all()
    assert (held["is_garbage_time"] == held["g"]).all()
    garbage = out.filter(pl.col("is_garbage_time") == True)["game_id"].unique().to_list()
    assert garbage == ["0029600021"]  # 1997 DAL 94 SAC 107: the only one of the nine with garbage time


def test_scoring_tags(out: pl.DataFrame, poss: pl.DataFrame) -> None:
    g = out.filter(pl.col("game_id") == "0022500597").sort("order_index")
    # Holmgren misses (35) and rebounds (36): Jalen Williams' three (37) is a second-chance shot, the miss is not
    assert g.filter(pl.col("order_index").is_between(35, 37))["is_second_chance"].to_list() == [False, False, True]
    tagged = out.filter((pl.col("is_second_chance") == True) | (pl.col("is_from_turnover") == True))
    at = pl.col("action_type").str.strip_chars()
    assert set(tagged.select(at).to_series()) <= {"Made Shot", "Missed Shot", "Free Throw"}
    assert (tagged["team_id"] == tagged["offense_team_id"]).all()  # the offense's attempts only
    assert (out["is_second_chance"].null_count(), out["is_from_turnover"].null_count()) == (21, 21)
    # Each second-chance row sits in a possession the release calls second-chance, except in 0020000376, the
    # padded 2001 game whose 4 possessions (one per period) make every shot after any offensive rebound one.
    j = out.filter(pl.col("is_second_chance") == True).join(
        poss.select("game_id", "possession_number", pl.col("is_second_chance").alias("poss_sc")),
        on=["game_id", "possession_number"],
    )
    assert j.filter(pl.col("poss_sc") == False)["game_id"].unique().to_list() == ["0020000376"]
    # From turnover: the possession after one with a turnover, in the same period
    ft = out.filter(pl.col("is_from_turnover") == True).select("game_id", "possession_number").unique()
    prev = ft.join(
        poss.select("game_id", pl.col("possession_number") + 1, "tov", "period"), on=["game_id", "possession_number"]
    )
    assert prev.height == ft.height and (prev["tov"] > 0).all()
    assert dict(out.group_by("game_id").agg((pl.col("is_from_turnover") == True).sum()).rows())["0020000376"] == 0


def test_team_rebounds_and_free_throw_placeholders(out: pl.DataFrame) -> None:
    g = out.filter(pl.col("game_id") == "0022500597").sort("order_index")

    def row(order: int) -> dict:
        return g.filter(pl.col("order_index") == order).row(0, named=True)

    # Adebayo misses (7), "HEAT Rebound" (8: team_id 0, the team in person_id): Powell's fadeaway (10) is second chance
    assert (row(8)["team_id"], row(8)["person_id"]) == (0, 1610612748)
    assert row(10)["is_second_chance"] is True
    # "HEAT Rebound" (227) after Powell's missed free throw 1 of 2 is the dead-ball placeholder, not a board
    assert row(227)["description"] == "HEAT Rebound"
    nxt = g.filter((pl.col("order_index") > 227) & (pl.col("action_type") == "Free Throw")).row(0, named=True)
    assert nxt["description"].startswith("Powell Free Throw 2 of 2") or nxt["sub_type"] == "Free Throw 2 of 2"
    assert nxt["is_second_chance"] is False


def test_no_tag_in_a_release_possession_without_an_offensive_rebound(
    pbp: pl.DataFrame, poss: pl.DataFrame, out: pl.DataFrame
) -> None:
    # a possession's tagged attempts start after its first offensive rebound; a release possession with no
    # offensive rebound never has a tagged row (the padded 2001 game aside)
    tagged = out.filter(pl.col("is_second_chance") == True).select("game_id", "possession_number").unique()
    zero = tagged.join(
        poss.filter(pl.col("oreb") == 0).select("game_id", "possession_number"), on=["game_id", "possession_number"]
    )
    assert zero["game_id"].unique().to_list() == ["0020000376"]
    shuffled = nba_pbp_possession_flags(
        pbp.sample(fraction=1.0, shuffle=True, seed=5), poss.sample(fraction=1.0, shuffle=True, seed=6)
    )
    key = ["game_id", "order_index"]
    cols = ["is_second_chance", "is_from_turnover"]
    assert shuffled.sort(key).select(*key, *cols).equals(out.sort(key).select(*key, *cols))


def _tags_at(pbp: pl.DataFrame, poss: pl.DataFrame, order: int) -> bool:
    # the input's row order must not matter: the rule reads the last shot or free throw before a rebound in game order
    tags = {
        nba_pbp_possession_flags(frame, poss).filter(
            (pl.col("game_id") == "0022500597") & (pl.col("order_index") == order)
        )["is_second_chance"][0]
        for frame in (pbp, pbp.reverse())
    }
    assert len(tags) == 1
    return tags.pop()


@pytest.mark.parametrize(
    ("sub_type", "live"),
    [
        ("Free Throw 2 of 2", True),  # the last of its trip: the team rebound after a miss is a live board
        ("Free Throw 1 of 1", True),
        ("Free Throw 1 of 2", False),  # not the last: the ball is dead
        ("Free Throw Flagrant 2 of 2", False),  # flagrant: the shooting team keeps the ball
        ("Free Throw Technical", False),  # no "n of m" (technical, clear path)
        ("Free Throw Technical 2 of 2", False),  # a technical keeps the ball even as the last of its trip
        ("Free Throw Clear Path", False),
    ],
)
def test_a_team_rebound_after_a_free_throw(pbp: pl.DataFrame, poss: pl.DataFrame, sub_type: str, live: bool) -> None:
    # Adebayo's miss (7) turned into a missed free throw of each kind: "HEAT Rebound" (8) is a board only when the
    # free throw was the last of its trip and not flagrant, and Powell's fadeaway (10) follows it
    hit = (pl.col("game_id") == "0022500597") & (pl.col("order_index") == 7)
    ft = pbp.with_columns(
        pl.when(hit).then(pl.lit("Free Throw")).otherwise(pl.col("action_type")).alias("action_type"),
        pl.when(hit).then(pl.lit(sub_type)).otherwise(pl.col("sub_type")).alias("sub_type"),
    )
    assert _tags_at(ft, poss, 10) is live


def test_a_team_rebound_is_its_location_side_not_its_person_id(pbp: pl.DataFrame, poss: pl.DataFrame) -> None:
    # 1997-2002 Charlotte team rows carry the New Orleans id in person_id; the side comes from location
    hit = (pl.col("game_id") == "0022500597") & (pl.col("order_index") == 8)
    assert pbp.filter(hit)["location"][0] in ("h", "v")
    other = pbp.with_columns(pl.when(hit).then(1610612740).otherwise(pl.col("person_id")).alias("person_id"))
    assert _tags_at(other, poss, 10) is True


def test_reverse_sorted_input_gives_the_same_tags(pbp: pl.DataFrame, poss: pl.DataFrame, out: pl.DataFrame) -> None:
    key, cols = ["game_id", "order_index"], ["is_second_chance", "is_from_turnover"]
    rev = nba_pbp_possession_flags(pbp.reverse(), poss.reverse())
    assert rev.sort(key).select(*key, *cols).equals(out.sort(key).select(*key, *cols))


def test_a_teams_own_turnover_is_not_its_next_possessions(pbp: pl.DataFrame, poss: pl.DataFrame) -> None:
    # give the possession before a from-turnover one the same offense: a team does not gain the ball from itself
    out = nba_pbp_possession_flags(pbp, poss)
    g = out.filter((pl.col("game_id") == "0022500597") & (pl.col("is_from_turnover") == True))
    number = g["possession_number"].min()
    offense = g.filter(pl.col("possession_number") == number)["offense_team_id"][0]
    hit = (pl.col("game_id") == "0022500597") & (pl.col("possession_number") == number - 1)
    own = poss.with_columns(pl.when(hit).then(offense).otherwise(pl.col("offense_team_id")).alias("offense_team_id"))
    after = nba_pbp_possession_flags(pbp, own)
    rows = after.filter((pl.col("game_id") == "0022500597") & (pl.col("possession_number") == number))
    assert not rows["is_from_turnover"].any()


def test_a_turnover_ending_a_period_does_not_carry_over(pbp: pl.DataFrame, poss: pl.DataFrame) -> None:
    # Give the 1st period's last possession of 0022500597 a turnover: the 2nd period's first possession must not
    # count as one after a turnover, which is a new period's inbound, not points off a turnover.
    g = poss.filter(pl.col("game_id") == "0022500597")
    last1 = g.filter(pl.col("period") == 1)["possession_number"].max()
    first2 = g.filter(pl.col("period") == 2)["possession_number"].min()
    hit = (pl.col("game_id") == "0022500597") & (pl.col("possession_number") == last1)
    out = nba_pbp_possession_flags(pbp, poss.with_columns(pl.when(hit).then(1).otherwise(pl.col("tov")).alias("tov")))
    opening = out.filter((pl.col("game_id") == "0022500597") & (pl.col("possession_number") == first2))
    assert opening.height > 0 and not opening["is_from_turnover"].any()


def test_wnba_has_no_possession_number_and_still_joins() -> None:
    pbp = pl.read_parquet(FIX / "wnba_pbp_one_game.parquet")
    poss = pl.read_parquet(FIX / "wnba_possessions_one_game.parquet")
    assert "possession_number" not in pbp.columns  # as the wnba_stats_pbp release ships
    out = nba_pbp_possession_flags(pbp, poss)
    assert out.select(pbp.columns).equals(pbp)
    made = out.filter(MADE)
    assert made.height == 52 and (made["offense_team_id"] == made["team_id"]).all()
    assert out["offense_team_id"].null_count() == 3
    assert ((out["is_transition"] == True).sum(), (out["is_garbage_time"] == True).sum()) == (69, 91)
    # 15: "Sun Rebound" (277), a team offensive rebound, makes Mabrey's three (280) one
    assert ((out["is_second_chance"] == True).sum(), (out["is_from_turnover"] == True).sum()) == (15, 38)


def test_errors(pbp: pl.DataFrame, poss: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match="cover the same order_index"):
        nba_pbp_possession_flags(pbp, pl.concat([poss, poss.head(1)]))
    with pytest.raises(ValueError, match="order range is invalid"):  # end before start
        nba_pbp_possession_flags(pbp, poss.with_columns(pl.col("end_order_index") - 1_000))
    with pytest.raises(ValueError, match="possessions is missing column"):
        nba_pbp_possession_flags(pbp, poss.drop("is_garbage_time"))
    with pytest.raises(ValueError, match="pbp is missing column"):
        nba_pbp_possession_flags(pbp.drop("order_index"), poss)
    for side in ("pbp", "possessions"):  # an integer id on one side only would never match the other
        frames = {"pbp": pbp, "possessions": poss}
        frames[side] = frames[side].with_columns(pl.col("game_id").cast(pl.Int64))
        with pytest.raises(ValueError, match="game_id dtypes differ"):
            nba_pbp_possession_flags(frames["pbp"], frames["possessions"])


def test_a_pbp_and_possessions_from_different_builds_raise(pbp: pl.DataFrame, poss: pl.DataFrame) -> None:
    # Swap the numbers of two neighbouring possessions, as a rebuild that re-orders rows does: every row of both
    # now falls in the range of a possession its own possession_number does not name.
    g = poss.filter(pl.col("game_id") == "0021500002").sort("possession_number")
    a, b = g["possession_number"][10], g["possession_number"][11]
    swapped = poss.with_columns(
        pl.when((pl.col("game_id") == "0021500002") & (pl.col("possession_number") == a))
        .then(b)
        .when((pl.col("game_id") == "0021500002") & (pl.col("possession_number") == b))
        .then(a)
        .otherwise(pl.col("possession_number"))
        .alias("possession_number")
    )
    with pytest.raises(ValueError, match="different builds"):
        nba_pbp_possession_flags(pbp, swapped)


def test_pandas_keeps_nullable_ids(pbp: pl.DataFrame, poss: pl.DataFrame) -> None:
    pdf = nba_pbp_possession_flags(pbp, poss, return_as_pandas=True)
    assert str(pdf["offense_team_id"].dtype) in {"Int64", "int64[pyarrow]"}
    assert str(pdf["defense_team_id"].dtype) in {"Int64", "int64[pyarrow]"}


def test_a_possession_without_an_order_range_covers_nothing(
    pbp: pl.DataFrame, poss: pl.DataFrame, out: pl.DataFrame
) -> None:
    # two periods' last possessions without a range: no error, their rows uncovered, every other row unchanged
    last = poss.group_by("game_id", "period").agg(pl.col("start_order_index").max()).sort("game_id", "period").head(2)
    hit = pl.struct("game_id", "period", "start_order_index").is_in(last.to_struct().implode())
    ranges = poss.filter(hit).select("game_id", "start_order_index", "end_order_index")
    nulled = poss.with_columns(
        *(pl.when(hit).then(None).otherwise(pl.col(c)).alias(c) for c in ("start_order_index", "end_order_index"))
    )
    got = nba_pbp_possession_flags(pbp, nulled)
    inside = pl.any_horizontal(
        (pl.col("game_id") == g) & pl.col("order_index").is_between(s, e) for g, s, e in ranges.iter_rows()
    )
    assert got.filter(inside)["offense_team_id"].null_count() == got.filter(inside).height > 0
    assert got.filter(inside == False).equals(out.filter(inside == False))


def test_a_possession_without_an_end_keeps_its_place(pbp: pl.DataFrame, poss: pl.DataFrame, out: pl.DataFrame) -> None:
    # a turnover possession with no end covers no row, but the next possession still follows a turnover
    nxt = poss.sort("game_id", "period", "start_order_index").with_columns(
        pl.col(c).shift(-1).over("game_id", "period").alias(f"__next_{c}")
        for c in ("offense_team_id", "start_order_index", "end_order_index")
    )
    scored = out.filter(pl.col("is_from_turnover") == True).select("game_id", "order_index")
    turn = next(
        t
        for t in nxt.filter(
            (pl.col("tov") > 0) & (pl.col("__next_offense_team_id") != pl.col("offense_team_id"))
        ).iter_rows(named=True)
        if scored.filter(
            (pl.col("game_id") == t["game_id"])
            & pl.col("order_index").is_between(t["__next_start_order_index"], t["__next_end_order_index"])
        ).height
    )
    hit = (pl.col("game_id") == turn["game_id"]) & (pl.col("start_order_index") == turn["start_order_index"])
    no_end = poss.with_columns(pl.when(hit).then(None).otherwise("end_order_index").alias("end_order_index"))
    got = nba_pbp_possession_flags(pbp, no_end)
    inside = (pl.col("game_id") == turn["game_id"]) & pl.col("order_index").is_between(
        turn["start_order_index"], turn["end_order_index"]
    )
    assert got.filter(inside)["offense_team_id"].null_count() == got.filter(inside).height
    assert got.filter(inside == False).equals(out.filter(inside == False))


def test_a_possession_without_a_start_is_as_if_absent(pbp: pl.DataFrame, poss: pl.DataFrame) -> None:
    # a mid-period turnover possession with no start: it has no place in the period, so the result is the one without it
    nxt = poss.sort("game_id", "period", "start_order_index").with_columns(
        pl.col("offense_team_id").shift(-1).over("game_id", "period").alias("__next")
    )
    turn = nxt.filter((pl.col("tov") > 0) & (pl.col("__next") != pl.col("offense_team_id"))).row(5, named=True)
    hit = (pl.col("game_id") == turn["game_id"]) & (pl.col("start_order_index") == turn["start_order_index"])
    no_start = poss.with_columns(pl.when(hit).then(None).otherwise("start_order_index").alias("start_order_index"))
    absent = poss.filter(hit == False)
    assert nba_pbp_possession_flags(pbp, no_start).equals(nba_pbp_possession_flags(pbp, absent))


def test_two_possessions_without_an_end_and_a_null_period(
    pbp: pl.DataFrame, poss: pl.DataFrame, out: pl.DataFrame
) -> None:
    # the game with the most from-turnover rows, so a null period has something to change
    game = out.filter(pl.col("is_from_turnover") == True)["game_id"].mode().sort()[0]
    first = poss.filter(pl.col("game_id") == game).sort("start_order_index").head(4)["start_order_index"].to_list()
    mine = (pl.col("game_id") == game) & pl.col("start_order_index").is_in(first)
    no_end = poss.with_columns(pl.when(mine).then(None).otherwise("end_order_index").alias("end_order_index"))
    got = nba_pbp_possession_flags(pbp, no_end)  # two null ends raised "cover the same order_index"
    assert got.height == pbp.height
    # possessions with a null period are not one group: none is "after" another's turnover
    no_period = poss.with_columns(
        pl.when(pl.col("game_id") == game).then(None).otherwise(pl.col("period")).alias("period")
    )
    flagged = nba_pbp_possession_flags(pbp, no_period)
    assert flagged.filter((pl.col("game_id") == game) & (pl.col("is_from_turnover") == True)).height == 0
