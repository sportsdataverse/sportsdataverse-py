"""``ncaa_possessions_canonical`` on six real contests (fixture README: possessions and pbp of the same contests)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_pbp_canonical import _POSS_ADDED, _possession_box, ncaa_possessions_canonical

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "bb_ncaa_pbp_canonical"
FLAGS = ("is_transition", "is_garbage_time", "is_assisted")


@pytest.fixture(scope="module")
def frames() -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    poss = pl.read_parquet(FIX / "possessions_mbb.parquet")
    pbp = pl.read_parquet(FIX / "possessions_mbb_pbp.parquet")
    return poss, pbp, ncaa_possessions_canonical(poss, pbp)


def test_appends_columns_keeps_rows_and_runs_twice(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    poss, pbp, out = frames
    assert out.columns == [c for c in poss.columns if c not in FLAGS] + list(_POSS_ADDED)
    assert out.select("contest_id", "poss_num", "pts").equals(poss.select("contest_id", "poss_num", "pts"))
    assert ncaa_possessions_canonical(out, pbp).equals(out)
    shuffled = ncaa_possessions_canonical(poss.sample(fraction=1.0, shuffle=True, seed=4), pbp)
    key = ["contest_id", "poss_num"]
    assert shuffled.sort(key).equals(out.sort(key))  # the possessions' row order does not matter


def test_points_are_the_offenses_own(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, pbp, out = frames
    # the release's pts also counts the defense's points its pbp files under a possession: only in 6388769
    differ = out.filter(pl.col("points") != pl.col("pts"))
    assert differ["contest_id"].unique().to_list() == ["6388769"]
    # every team's points over its possessions add up to its final score, except those two free throws
    scored = out.group_by("contest_id", "is_home_offense").agg(pl.col("points").sum())
    final = pbp.group_by("contest_id").agg(pl.col("home_score").max().alias("h"), pl.col("away_score").max().alias("a"))
    j = scored.join(final, on="contest_id").with_columns(
        pl.when(pl.col("is_home_offense")).then(pl.col("h")).otherwise(pl.col("a")).alias("final")
    )
    short = j.filter(pl.col("points") != pl.col("final"))
    assert short.select("contest_id", (pl.col("final") - pl.col("points")).alias("d")).rows() == [("6388769", 2)]


def test_sides_orientation_and_ids(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, _, out = frames
    home = out.filter(pl.col("is_home_offense") == True)
    assert (home["offense_team_id"] == home["home_team_id"]).all()
    assert home.select((pl.col("off_player_1_id") == pl.col("home_1_player_id")).all()).item()
    assert home.select((pl.col("def_player_5_id") == pl.col("away_5_player_id")).all()).item()
    away = out.filter(pl.col("is_home_offense") == False)
    assert away.select((pl.col("off_player_3_id") == pl.col("away_3_player_id")).all()).item()
    # Farmingdale St. is not Division I: no ESPN id and no player ids in the release, so its offense id and slots
    # are null, but its side is set and its slots follow the release's
    fd = out.filter((pl.col("contest_id") == "6398358") & (pl.col("poss_team") == "Farmingdale St."))
    assert fd.height > 50 and fd["offense_team_id"].null_count() == fd.height
    assert fd["is_home_offense"].null_count() == 0
    side = "home" if fd["is_home_offense"][0] else "away"
    assert fd.select(pl.col("off_player_1_id").eq_missing(pl.col(f"{side}_1_player_id")).all()).item()


def test_box_order_clock_and_flags(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    poss, _, out = frames
    assert {c: out.schema[c] for c in FLAGS} == dict.fromkeys(FLAGS, pl.Boolean())
    assert (out["is_assisted"] == (poss["is_assisted"] > 0)).all()  # the release counts assisted shots, 0 to 2
    assert (out["is_second_chance"] == (out["oreb"] > 0)).all()
    assert out.select((pl.col("fg2m") <= pl.col("fg2a")) & (pl.col("ftm") <= pl.col("fta"))).to_series().all()
    # possessions are consecutive runs of the pbp, and the clock runs down within one
    nxt = out.sort("contest_id", "poss_num").with_columns(
        pl.col("start_order_index").shift(-1).over("contest_id").alias("n")
    )
    assert nxt.filter(pl.col("n").is_not_null()).select((pl.col("end_order_index") < pl.col("n")).all()).item()
    assert (out["start_seconds_remaining"] >= out["end_seconds_remaining"]).all()
    # number_in_period counts 1..n within each period
    per = out.group_by("contest_id", "period").agg(
        pl.col("number_in_period").min().alias("lo"), pl.col("number_in_period").max().alias("hi"), pl.len()
    )
    assert per.select(((pl.col("lo") == 1) & (pl.col("hi") == pl.col("len"))).all()).item()
    assert out["seconds_to_first_shot"].dtype == pl.Float64 and out["duration_seconds"].null_count() == 0


def test_start_scores_follow_the_points(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, _, out = frames
    # the offense's score before a possession is its score before the previous possession plus what it scored
    # since; on two possessions in a row by the same side the step is exactly the earlier one's points
    o = out.sort("contest_id", "poss_num").with_columns(
        pl.col("start_score_off").shift(-1).over("contest_id").alias("n"),
        pl.col("is_home_offense").shift(-1).over("contest_id").alias("n_home"),
    )
    other = o.filter(pl.col("n").is_not_null() & (pl.col("n_home") != pl.col("is_home_offense")))
    assert other.select((pl.col("n") == pl.col("start_score_def")).mean()).item() > 0.99
    assert out.filter(pl.col("start_order_index") == 1)["start_score_off"].to_list() == [0] * 6


def test_errors_and_empty_input(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    poss, pbp, _ = frames
    with pytest.raises(ValueError, match="possessions is missing"):
        ncaa_possessions_canonical(poss.drop("first_shot_time"), pbp)
    with pytest.raises(ValueError, match="pbp is missing"):
        ncaa_possessions_canonical(poss, pbp.drop("event_team"))
    with pytest.raises(ValueError, match="contest_id dtypes differ"):
        ncaa_possessions_canonical(poss.with_columns(pl.col("contest_id").cast(pl.Int64)), pbp)
    empty = ncaa_possessions_canonical(poss.head(0), pbp.head(0))
    assert empty.height == 0 and empty.columns[-len(_POSS_ADDED) :] == list(_POSS_ADDED)


def test_clocks_come_from_the_first_and_last_rows(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    from sportsdataverse.mbb.mbb_ncaa_pbp_canonical import ncaa_pbp_canonical

    _, pbp, out = frames
    rows = ncaa_pbp_canonical(pbp).select("contest_id", "order_index", "seconds_remaining")
    for end in ("start", "end"):
        j = out.join(rows, left_on=["contest_id", f"{end}_order_index"], right_on=["contest_id", "order_index"])
        assert j.height == out.height and (j[f"{end}_seconds_remaining"] == j["seconds_remaining"]).all()
    # the clock is whole seconds, so a possession often starts and ends on the same one
    assert (out["start_seconds_remaining"] >= out["end_seconds_remaining"]).all()


def test_defensive_rebounds_are_the_defenses(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, pbp, out = frames
    boards = pbp.filter(pl.col("event_type") == "Defensive Rebound").height
    # nearly every defensive rebound ends the possession it belongs to, by the other side
    assert out["dreb"].sum() >= 0.95 * boards and (out["dreb"] <= 1).mean() > 0.99


def test_a_team_rebound_after_its_own_miss_is_offensive(
    frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    poss, pbp, out = frames

    # 6388905 possession 28: "Team, rebound offensivedeadball" right after the team's missed shot is an offensive
    # rebound; 6388769 possession 91 has one only after a free throw (dead), which is not
    def row(contest: str, number: int) -> dict:
        return out.filter((pl.col("contest_id") == contest) & (pl.col("poss_num") == number)).row(0, named=True)

    assert row("6388905", 28)["oreb"] >= 1 and row("6388905", 28)["is_second_chance"] is True
    # take that row's deadball rebound away: the possession loses its offensive rebound
    rows = pbp.with_row_index("__i")
    deadball = rows.filter(
        (pl.col("contest_id") == "6388905") & (pl.col("poss_num") == 28) & (pl.col("event_type") == "Deadball Rebound")
    )["__i"]
    plain = rows.with_columns(
        pl.when(pl.col("__i").is_in(deadball.implode()))
        .then(pl.lit("Timeout"))
        .otherwise(pl.col("event_type"))
        .alias("event_type")
    ).drop("__i")
    before = row("6388905", 28)["oreb"]
    after = ncaa_possessions_canonical(poss, plain).filter(
        (pl.col("contest_id") == "6388905") & (pl.col("poss_num") == 28)
    )["oreb"][0]
    assert after == before - deadball.len()
    # a deadball team rebound after a free throw is not an offensive one
    ft_only = pbp.filter(
        (pl.col("contest_id") == "6388769") & (pl.col("poss_num") == 91) & (pl.col("event_type") == "Offensive Rebound")
    )
    assert row("6388769", 91)["oreb"] == ft_only.height


def _oreb_without(poss: pl.DataFrame, pbp: pl.DataFrame, contest: str, order: int, number: int) -> int:
    """``oreb`` of a possession after the contest's ``order``-th row (1-based) is made a timeout."""
    i = pbp.with_row_index("__i").filter(pl.col("contest_id") == contest)["__i"][order - 1]
    edited = pbp.with_row_index("__i").with_columns(
        pl.when(pl.col("__i") == i).then(pl.lit("Timeout")).otherwise(pl.col("event_type")).alias("event_type")
    )
    got = ncaa_possessions_canonical(poss, edited.drop("__i"))
    return got.filter((pl.col("contest_id") == contest) & (pl.col("poss_num") == number))["oreb"][0]


def test_team_rebounds_past_fouls_but_not_at_the_buzzer(
    frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    poss, pbp, out = frames

    def oreb(contest: str, number: int) -> int:
        return out.filter((pl.col("contest_id") == contest) & (pl.col("poss_num") == number))["oreb"][0]

    # 6388907 #96-99: Pepperdine's missed two, a foul drawn and committed, then "Team, rebound offensivedeadball":
    # an offensive rebound, the fouls looked past
    assert _oreb_without(poss, pbp, "6388907", 99, 32) == oreb("6388907", 32) - 1
    # 6388907 #244-245: a missed two at 0:00 and the team rebound at the buzzer is a placeholder
    assert _oreb_without(poss, pbp, "6388907", 245, 63) == oreb("6388907", 63) == 0


def test_the_box_adds_up_to_each_teams_rows(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, pbp, out = frames
    own = pbp.filter(pl.col("event_team") == pl.col("poss_team"))
    by = ["contest_id", "poss_team"]
    rows = own.group_by(by).agg(
        (pl.col("event_type").is_in(["Free Throw"])).sum().alias("fta"),
        (pl.col("event_result").is_in(["made", "missed"]) & pl.col("shot_value").is_in([2, 3])).sum().alias("fga"),
        (pl.col("event_type") == "Turnover").sum().alias("tov"),
        (pl.col("event_type") == "Offensive Rebound").sum().alias("or_rows"),
    )
    box = out.group_by(by).agg(
        pl.col("fta").sum(),
        (pl.col("fg2a") + pl.col("fg3a")).sum().alias("fga"),
        pl.col("tov").sum(),
        pl.col("oreb").sum(),
    )
    j = box.join(rows, on=by, suffix="_rows")
    assert j.height == box.height
    assert j.select((pl.col("fta") == pl.col("fta_rows")).all(), (pl.col("fga") == pl.col("fga_rows")).all()).row(
        0
    ) == (
        True,
        True,
    )
    assert (j["tov"] == j["tov_rows"]).all()
    assert (j["oreb"] >= j["or_rows"]).all() and (j["oreb"] - j["or_rows"]).sum() > 0  # plus the team rebounds
    assert out.select((pl.col("fg3m") <= pl.col("fg3a")).all()).item()
    # every Defensive Rebound row, plus the fixture's one team (deadball) rebound by the defense after the offense's
    # missed field goal. 5 rows are filed under the rebounder's own next possession: 4 count in the one before; the
    # fifth (514743, possession 88) does not, that possession having no miss to end
    boards = pbp.filter((pl.col("event_type") == "Defensive Rebound") & pl.col("event_team").is_not_null())
    filed_next = boards.filter(pl.col("event_team") == pl.col("poss_team")).height
    assert filed_next == 5
    assert out["dreb"].sum() == boards.height + 1 - 1


def test_flags_and_first_shot_follow_the_release(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    poss, _, out = frames
    for c in FLAGS:
        assert (out[c] == (poss[c] > 0)).all()
    assert out["seconds_to_first_shot"].equals(poss["first_shot_time"].cast(pl.Float64).alias("seconds_to_first_shot"))
    assert out["duration_seconds"].equals(poss["last_event_time"].cast(pl.Float64).alias("duration_seconds"))


def test_the_defenses_rows_never_enter_the_offenses_box(
    frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    poss, pbp, out = frames
    # two substitution rows of one possession become an offensive rebound and a turnover by the defense: the
    # possession's oreb and tov do not change (the pbp files a few such rows under the other side's possession)
    rows = pbp.with_row_index("__i")
    subs = rows.filter(
        (pl.col("event_type") == "Leaves Game")
        & (pl.col("event_team") != pl.col("poss_team"))
        & (pl.col("poss_num") > 5)
    )
    pick = (
        subs.group_by("contest_id", "poss_num")
        .agg(pl.col("__i"))
        .filter(pl.col("__i").list.len() >= 2)
        .row(0, named=True)
    )
    first, second = pick["__i"][:2]
    edited = rows.with_columns(
        pl.when(pl.col("__i") == first)
        .then(pl.lit("Offensive Rebound"))
        .when(pl.col("__i") == second)
        .then(pl.lit("Turnover"))
        .otherwise(pl.col("event_type"))
        .alias("event_type")
    ).drop("__i")
    key = (pl.col("contest_id") == pick["contest_id"]) & (pl.col("poss_num") == pick["poss_num"])
    got = ncaa_possessions_canonical(poss, edited).filter(key).select("oreb", "tov")
    assert got.equals(out.filter(key).select("oreb", "tov"))


def test_number_in_period_and_scores_come_from_the_whole_pbp(
    frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    poss, pbp, out = frames
    # one possession asked for alone keeps its place in the period, which the whole contest's pbp gives
    some = poss.filter((pl.col("contest_id") == "6388769") & (pl.col("poss_num") == 60))
    got = ncaa_possessions_canonical(some, pbp)
    want = out.filter((pl.col("contest_id") == "6388769") & (pl.col("poss_num") == 60))
    assert got["number_in_period"].to_list() == want["number_in_period"].to_list() and want["number_in_period"][0] > 1
    # a scoreless row with null scores before a possession does not reset its start score
    one = out.filter(pl.col("start_score_off") > 0).row(0, named=True)
    rows = pbp.with_row_index("__i")
    before = rows.filter((pl.col("contest_id") == one["contest_id"]))["__i"][one["start_order_index"] - 2]
    blanked = rows.with_columns(
        *(
            pl.when(pl.col("__i") == before).then(None).otherwise(pl.col(c)).alias(c)
            for c in ("home_score", "away_score")
        )
    ).drop("__i")
    again = ncaa_possessions_canonical(poss, blanked).filter(
        (pl.col("contest_id") == one["contest_id"]) & (pl.col("poss_num") == one["poss_num"])
    )
    assert again.select("start_score_off", "start_score_def").row(0) == (one["start_score_off"], one["start_score_def"])


def test_an_empty_espn_id_is_null(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    # a non-Division I team as an empty string, not only as null: no error, a null id
    poss, pbp, out = frames
    contest = poss["contest_id"][0]
    blank = (
        pl.when(pl.col("contest_id") == contest).then(pl.lit("")).otherwise(pl.col("home_espn_team_id").cast(pl.Utf8))
    )
    got = ncaa_possessions_canonical(poss.with_columns(blank.alias("home_espn_team_id")), pbp)
    mine = pl.col("contest_id") == contest
    assert got.filter(mine)["home_team_id"].null_count() == got.filter(mine).height
    assert got.filter(mine == False)["home_team_id"].equals(out.filter(mine == False)["home_team_id"])


def test_a_rebound_filed_next_counts_only_in_the_possession_just_before(
    frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    # 6388769: Buffalo's defensive rebound filed under its possession 111 counts in Southern Miss.'s 110; with 110's
    # rows gone from the pbp, it counts nowhere (not in 109, Buffalo's own)
    poss, pbp, out = frames
    key = (pl.col("contest_id").cast(pl.Utf8) == "6388769") & pl.col("poss_num").is_in([109, 110])
    base = out.filter(key).select("poss_num", "dreb").sort("poss_num")
    gone = ncaa_possessions_canonical(
        poss, pbp.filter((pl.col("contest_id").cast(pl.Utf8) != "6388769") | (pl.col("poss_num") != 110))
    )
    after = gone.filter(key).select("poss_num", "dreb").sort("poss_num")
    assert (
        after.filter(pl.col("poss_num") == 109)["dreb"].item() == base.filter(pl.col("poss_num") == 109)["dreb"].item()
    )


@pytest.mark.parametrize(
    ("change", "credited"),
    [
        ({}, 1),  # A misses, B's rebound filed under B's next possession: back to A
        ({"team": "A"}, 0),  # the next possession is A's own
        ({"period": 2}, 0),  # the next possession is in another period
        ({"poss_num": 3}, 0),  # a possession missing between them
        ({"missed": False}, 0),  # A has no miss to end
        ({"dreb": 1}, 0),  # A already ended on a defensive rebound
    ],
)
@pytest.mark.parametrize("col", ["__dreb_next", "__oreb_next"])
def test_filed_next_credit_guards(change: dict[str, object], credited: int, col: str) -> None:
    """The rule on a two-possession box (both rebound kinds): each guard alone stops the credit."""
    from sportsdataverse.mbb.mbb_ncaa_pbp_canonical import _filed_next_credit

    nxt = {"team": "B", "period": 1, "poss_num": 2, **change}
    box = pl.DataFrame(
        {
            "contest_id": ["c", "c"],
            "poss_num": [1, nxt["poss_num"]],
            "__period": [1, nxt["period"]],
            "__team": ["A", nxt["team"]],
            "__missed": [change.get("missed", True), False],
            "dreb": [change.get("dreb", 0), 0],
            col: [0, 1],
        }
    )
    assert box.with_columns(_filed_next_credit(col).alias("credit"))["credit"].to_list() == [credited, 0]


def _at(pbp: pl.DataFrame, order: int) -> pl.Expr:
    """Row ``order`` of contest 6388907, its place in the contest as the function numbers it (``__o``)."""
    return (pl.col("contest_id").cast(pl.Utf8) == "6388907") & (pl.col("__o") == order)


def _numbered(pbp: pl.DataFrame) -> pl.DataFrame:
    return pbp.with_columns(pl.int_range(1, pl.len() + 1).over("contest_id").alias("__o"))


def _box(poss: pl.DataFrame, pbp: pl.DataFrame, poss_num: int) -> dict:
    out = ncaa_possessions_canonical(poss, pbp.drop("__o", strict=False))
    return (
        out.filter((pl.col("contest_id").cast(pl.Utf8) == "6388907") & (pl.col("poss_num") == poss_num))
        .select("oreb", "dreb", "is_second_chance")
        .row(0, named=True)
    )


def test_an_offensive_rebound_filed_under_the_other_team_counts_in_the_rebounders_possession(
    frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    # 6388907: Pepperdine's offensive rebound filed under UCLA's 109 (order 439, logged after the free throws its
    # "2ndchance" tag says it led to) extends Pepperdine's 108. UCLA's filed under Pepperdine's 74 (order 291) follows
    # only a dead ball (free throw 1 of 2 at 283; 73's live misses are rebounded), so it counts nowhere. Without the
    # two rows exactly 108 loses one
    poss, pbp, out = frames
    wrong = (
        (pl.col("contest_id").cast(pl.Utf8) == "6388907")
        & (pl.col("event_type") == "Offensive Rebound")
        & (pl.col("event_team") != pl.col("poss_team"))
    )
    assert pbp.filter(wrong).height == 2
    less = ncaa_possessions_canonical(poss, pbp.filter(wrong == False))
    lost = (
        out.select("contest_id", "poss_num", "oreb")
        .join(less.select("contest_id", "poss_num", pl.col("oreb").alias("oreb_less")), on=["contest_id", "poss_num"])
        .filter(pl.col("oreb") != pl.col("oreb_less"))
    )
    assert lost["poss_num"].to_list() == [108]
    assert (lost["oreb"] - lost["oreb_less"]).to_list() == [1]


def test_an_offensive_rebound_credit_needs_its_own_live_miss_and_one_left(
    frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    poss, pbp, _ = frames
    pbp = _numbered(pbp)
    base = _box(poss, pbp, 108)
    assert pbp.filter(_at(pbp, 439))["event_type"].item() == "Offensive Rebound"
    assert base["oreb"] == 1
    # the same rebound logged twice: 108 has one live miss (430) to rebound, so it gains one, not two
    twice = pl.concat([pbp, pbp.filter(_at(pbp, 439))]).sort("contest_id", "__o", maintain_order=True)
    assert _box(poss, twice, 108)["oreb"] == 1

    def edit(order: int, **values: object) -> pl.DataFrame:
        return pbp.with_columns(
            *(
                pl.when(_at(pbp, order)).then(pl.lit(v, dtype=pbp.schema[c])).otherwise(pl.col(c)).alias(c)
                for c, v in values.items()
            )
        )

    # the last live miss before it UCLA's (Pepperdine's made free throw at 436 a UCLA missed jumper): not
    # Pepperdine's to extend
    other = edit(436, event_type="Two Point Jumper", event_result="missed", event_team="UCLA", shot_value=2)
    assert _box(poss, other, 108)["oreb"] == 0
    # a UCLA free throw 1 of 2 missed at 435 is a dead ball: the last live miss is still Pepperdine's
    dead = edit(435, event_team="UCLA", event_result="missed")
    assert _box(poss, dead, 108)["oreb"] == 1
    # a miss with no team in between breaks the chain rather than being skipped, a dead-ball one too
    assert _box(poss, edit(435, event_result="missed", event_team=None), 108)["oreb"] == 0
    assert (
        _box(poss, edit(436, event_type="Two Point Jumper", event_result="missed", event_team=None, shot_value=2), 108)[
            "oreb"
        ]
        == 0
    )
    # 73's free throw 1 of 2 at 283 a live 1 of 1: UCLA's rebound at 291 has a live miss left in 73 to take
    assert _box(poss, pbp, 73)["oreb"] == 2
    assert _box(poss, edit(283, ft_attempts=1), 73)["oreb"] == 3


def test_an_offensive_rebound_alone_in_the_next_possession_goes_on_to_the_rebounders_after_it(
    frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    # 6388907 without UCLA's rows 440-441: 109 is Pepperdine's rebound row alone (the release splitting Pepperdine's
    # possession in three), so the rebound and the second chance go to Pepperdine's 110, not 108
    poss, pbp, _ = frames
    pbp = _numbered(pbp)
    split = pbp.filter((_at(pbp, 440) | _at(pbp, 441)) == False)
    assert (_box(poss, pbp, 108)["oreb"], _box(poss, pbp, 110)["oreb"]) == (1, 0)
    assert _box(poss, split, 108) == {"oreb": 0, "dreb": 0, "is_second_chance": False}
    assert _box(poss, split, 110)["oreb"] == 1
    assert _box(poss, split, 110)["is_second_chance"] is True


def test_a_possession_takes_both_filed_next_rebounds(
    frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    # 6388907: a UCLA defensive rebound filed in 109 just after Pepperdine's offensive rebound at 439 ends 108 too;
    # both credits read 108's box before either is added
    poss, pbp, _ = frames
    pbp = _numbered(pbp)
    board = pbp.filter(_at(pbp, 439)).with_columns(
        pl.lit("Defensive Rebound").alias("event_type"), pl.lit("UCLA").alias("event_team")
    )
    both = pl.concat([pbp, board]).sort("contest_id", "__o", maintain_order=True)
    base = _box(poss, pbp, 108)
    assert _box(poss, both, 108) == {**base, "dreb": base["dreb"] + 1}


def _oreb_box(pbp: pl.DataFrame, poss_num: int) -> int:
    box = _possession_box(pbp.drop("__o", strict=False))
    return box.filter((pl.col("contest_id").cast(pl.Utf8) == "6388907") & (pl.col("poss_num") == poss_num))[
        "oreb"
    ].item()


@pytest.mark.parametrize(
    "guard",
    ["period", "numbering", "team", "turnover", "unvalued shot"],
)
def test_the_onward_move_needs_every_guard(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame], guard: str) -> None:
    # 6388907 split as above (109 the rebound row alone): each broken guard keeps the rebound in 108
    _, pbp, _ = frames
    pbp = _numbered(pbp)
    split = pbp.filter((_at(pbp, 440) | _at(pbp, 441)) == False)
    assert (_oreb_box(split, 108), _oreb_box(split, 110)) == (0, 1)
    later = (pl.col("contest_id").cast(pl.Utf8) == "6388907") & (pl.col("poss_num") >= 110)
    in_110 = (pl.col("contest_id").cast(pl.Utf8) == "6388907") & (pl.col("poss_num") == 110)
    broken = {
        # the possession after in another period, numbered past +2, or the other team's
        "period": split.with_columns(
            pl.when(later).then(pl.lit(3, dtype=split.schema["period"])).otherwise("period").alias("period")
        ),
        "numbering": split.with_columns(
            pl.when(later).then(pl.col("poss_num") + 1).otherwise("poss_num").alias("poss_num")
        ),
        "team": split.with_columns(pl.when(in_110).then(pl.lit("UCLA")).otherwise("poss_team").alias("poss_team")),
        # 109 with a UCLA turnover of its own instead of rows 440-441
        "turnover": pbp.with_columns(
            *(
                pl.when(_at(pbp, 440)).then(pl.lit(v, dtype=pbp.schema[c])).otherwise(pl.col(c)).alias(c)
                for c, v in (("event_type", "Turnover"), ("event_result", None), ("shot_value", None))
            )
        ).filter(_at(pbp, 441) == False),
        # 109 with UCLA's jumper at 440 kept but its shot_value unknown (outside fg2a/fg3a, still a shot of its own)
        "unvalued shot": pbp.with_columns(
            pl.when(_at(pbp, 440)).then(None).otherwise(pl.col("shot_value")).alias("shot_value")
        ).filter(_at(pbp, 441) == False),
    }[guard]
    assert _oreb_box(broken, 108) == 1


def test_the_cap_floors_at_zero(frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    # 108 with two offensive rebounds of its own and one live miss: nothing left to rebound, so the credit is 0 (not -1)
    _, pbp, _ = frames
    pbp = _numbered(pbp)
    more = pbp.filter(_at(pbp, 431)).with_columns(
        pl.lit("Offensive Rebound").alias("event_type"), pl.lit("Pepperdine").alias("event_team")
    )
    plus = pl.concat([pbp, more, more]).sort("contest_id", "__o", maintain_order=True)
    assert _oreb_box(plus, 108) == 2


def test_an_offense_rebound_in_the_next_possession_is_its_own(
    frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    # without Pepperdine's 439, UCLA's own offensive rebound (441, after UCLA's miss at 440) stays in UCLA's 109
    _, pbp, _ = frames
    pbp = _numbered(pbp)
    own = pbp.with_columns(
        *(
            pl.when(_at(pbp, 441)).then(pl.lit(v)).otherwise(pl.col(c)).alias(c)
            for c, v in (("event_type", "Offensive Rebound"), ("event_team", "UCLA"))
        )
    ).filter(_at(pbp, 439) == False)
    assert (_oreb_box(own, 108), _oreb_box(own, 109)) == (0, 1)
