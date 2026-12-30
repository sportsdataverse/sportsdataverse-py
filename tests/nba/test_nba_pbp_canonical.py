"""``nba_pbp_canonical`` on nine real games from the ``nba_stats_pbp`` release (fixture README)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba.nba_pbp_canonical import (
    _SHARED,
    _ADDED,
    _DEF,
    _LINEUP_ADDED,
    _OFF,
    _fold,
    _home_away,
    _name_keys,
    _own_name,
    nba_pbp_canonical,
)

FIXTURE = Path(__file__).parents[1] / "fixtures" / "nba_pbp_canonical" / "nba_pbp_canonical.parquet"
NEW = [*_ADDED, *_LINEUP_ADDED]  # the fixture is NBA release rows, with the off/def slots
AT, ST = pl.col("action_type").str.strip_chars(), pl.col("sub_type")  # 2001 pads action_type


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIXTURE)


@pytest.fixture(scope="module")
def out(pbp: pl.DataFrame) -> pl.DataFrame:
    return nba_pbp_canonical(pbp)


def test_adds_columns_and_keeps_the_rest(pbp: pl.DataFrame, out: pl.DataFrame) -> None:
    assert out.columns == pbp.columns + NEW
    assert out.select(pbp.columns).equals(pbp)  # no existing value or row order changes
    assert nba_pbp_canonical(out).equals(out)  # runs twice
    shuffled = nba_pbp_canonical(pbp.sample(fraction=1.0, shuffle=True, seed=7))  # order_index orders, not rows
    key = ["game_id", "order_index", "action_number"]
    assert shuffled.sort(key).select(NEW).equals(out.sort(key).select(NEW))


def test_scores_carry_forward_to_the_final(out: pl.DataFrame) -> None:
    final = (
        out.sort("order_index")
        .group_by("game_id")
        .agg(
            pl.col("home_team_id").first(),
            pl.col("away_team_id").first(),
            pl.col("home_score").last(),
            pl.col("away_score").last(),
        )
    )
    assert sorted(final.rows()) == [
        ("0020000376", 1610612761, 1610612737, 72, 78),  # TOR 72 ATL 78 (2001 schedule), padded rows read
        ("0021200924", 1610612758, 1610612756, 121, 112),
        ("0021201092", 1610612756, 1610612754, 104, 112),
        ("0021500002", 1610612741, 1610612739, 97, 95),  # CHI 97 CLE 95, "0"/"0" placeholders ignored
        ("0022301093", 1610612755, 1610612760, 109, 105),  # a replay row leaves 108; the period row has the 109
        ("0022500232", 1610612750, 1610612743, 112, 123),  # the 60-55 "End of 4th Period" row lowers it: not read
        ("0022500597", 1610612748, 1610612760, 122, 120),
        ("0029600021", 1610612742, 1610612758, 94, 107),
        ("0029600879", 1610612766, 1610612748, 82, 76),  # one MIA row says "h": the location mode, not min
    ]
    # Two drops, both the source's: an Instant Replay "Support Ruling" restating a stale 108 after the free throw
    # made it 109 (the period row restores it), and an and-one's free throw (101-110) before its layup (100-110).
    drops = out.sort("game_id", "order_index").filter(
        (pl.col("home_score").diff().over("game_id") < 0) | (pl.col("away_score").diff().over("game_id") < 0)
    )
    assert drops.select("game_id", "order_index", "home_score").rows() == [
        ("0022301093", 496, 108),
        ("0022500232", 455, 100),
    ]
    assert out.dtypes[out.columns.index("home_score")] == pl.Int64


def test_free_throw_numbers(out: pl.DataFrame) -> None:
    ft = out.filter(AT == "Free Throw").select(ST, "ft_number", "ft_attempts").unique()
    got = {r[0]: r[1:] for r in ft.rows()}
    assert got["Free Throw 2 of 3"] == (2, 3)
    assert got["Free Throw Flagrant 1 of 2"] == (1, 2)
    assert got["Free Throw Technical"] == (None, None)
    assert out.filter(AT != "Free Throw")["ft_number"].null_count() == out.filter(AT != "Free Throw").height


def test_fouls(out: pl.DataFrame) -> None:
    fouls = out.filter(AT == "Foul")
    assert fouls["foul_class"].null_count() == 0  # the 28 padded 2001 fouls included
    assert out.filter(AT != "Foul")["foul_class"].null_count() == out.height - fouls.height
    by_sub = dict(fouls.select(ST, "foul_class").unique().rows())
    assert by_sub["Shooting"] == "shooting"  # the shared vocabulary of the v3 descriptors
    assert by_sub["Offensive Charge"] == "charge"
    assert by_sub["Personal Take"] == "take"
    assert by_sub["Technical"] == "technical"
    assert fouls.filter(pl.col("is_shooting_foul") == True).select(ST).unique().to_series().to_list() == ["Shooting"]
    assert fouls.filter(pl.col("is_looseball_foul") == True).select(ST).unique().to_series().to_list() == ["Loose Ball"]
    assert out.filter(pl.col("is_flagrant") == True)["sub_type"].to_list() == ["Flagrant Type 1"]
    assert out.select(pl.col("is_shooting_foul", "is_looseball_foul", "is_flagrant").null_count()).row(0) == (0, 0, 0)


def test_turnovers(out: pl.DataFrame) -> None:
    to = out.filter(AT == "Turnover")
    assert to["turnover_type"].null_count() == 0  # the 26 padded 2001 turnovers included
    by_sub = dict(to.select(ST, "turnover_type").unique().rows())
    assert by_sub["Bad Pass"] == "badpass"
    assert by_sub["Out of Bounds Lost Ball Turnover"] == "lostball"
    assert by_sub["Shot Clock Turnover"] == "shotclock"
    assert by_sub["Foul"] == "offensive"  # 2016's name for an offensive-foul turnover
    assert by_sub["Poss Lost Ball Turnover"] == "lostball"
    assert set(to.filter(pl.col("turnover_type") == "other")["sub_type"]) <= {"Backcourt Turnover", "Inbound Turnover"}
    team = to.filter(pl.col("is_team_turnover") == True)
    assert team.height == 13 and (team["player_name"].fill_null("") == "").all() and (team["team_id"] == 0).all()
    # 1997's "Simmons Bad Pass Turnover" has a blank player_name but his own person and team ids: not a team's
    simmons = to.filter(pl.col("description") == "Simmons Bad Pass Turnover (P1.T15)")
    assert simmons.select("person_id", "is_team_turnover").rows() == [(471, False)]
    assert not out.filter(AT != "Turnover")["is_team_turnover"].any()


def test_timeouts_and_challenges(out: pl.DataFrame) -> None:
    # 2001's 9 Regular, 2 Short and 4 "Official TV" timeouts are padded; the two 2013 games have 3 "Official"
    assert dict(out["timeout_type"].drop_nulls().value_counts().rows()) == {
        "full": 98,
        "short": 13,
        "official": 7,
        "challenge": 1,
    }
    ch = out.filter(pl.col("challenge_outcome").is_not_null()).select("sub_type", "challenge_outcome").unique()
    # every replay ruling, a coach's challenge or the referees' own review (``is_ref_review`` on the v3 rows)
    assert dict(ch.rows()) == {
        "Coach Challenge Overturn Ruling": "overturned",
        "Coach Challenge Ruling Stands": "stands",
        "Coach Challenge Support Ruling": "supported",
        "Support Ruling": "supported",
    }


def test_assisters(out: pl.DataFrame) -> None:
    a = out.filter(pl.col("assist_player_name").is_not_null())
    ids = {(g, n): i for g, n, i in a.select("game_id", "assist_player_name", "assist_player_id").unique().rows()}
    assert ids[("0022500597", "Jovic")] == 1631107  # Jović, accents folded
    assert ids[("0022500597", "Jal. Williams")] == 1631114  # own rows tell Jalen ...
    assert ids[("0022500597", "Jay. Williams")] == 1631119  # ... from Jaylin, both "J. Williams"
    assert ids[("0022500597", "K. Williams")] is None  # Kenrich has no row of his own
    assert ids[("0021500002", "Butler")] == 202710  # the release names him "Butler III"
    # Marcus ("Morris Sr." today) and Markieff are both "Morris" in 2013's descriptions: the box score gives them
    # 2 and 3 of these 5 assists, and the text cannot say which, so none is credited.
    assert ids[("0021200924", "Morris")] is None
    # Weeks later Marcus's own rows write "Morris Sr.", so "Morris" is Markieff again (box: Markieff 2, Marcus 1)
    assert ids[("0021201092", "Morris")] == 202693
    assert ids[("0021201092", "Morris Sr.")] == 202694
    assert ids[("0029600021", "Simmons")] is None  # 1997: his own rows carry no player_name
    nulls = a.filter(pl.col("assist_player_id").is_null()).group_by("game_id").len()
    assert sorted(nulls.rows()) == [("0021200924", 5), ("0022500597", 1), ("0029600021", 3)]
    assert (a["assist_player_id"] != a["person_id"].cast(pl.Int64)).all()  # never the shooter


def test_paint_is_a_two_in_the_lane(out: pl.DataFrame) -> None:
    at = pl.col("action_type").str.strip_chars()
    paint = out.filter(pl.col("is_paint") == True)
    # two hooks of game 0029600879 sit at (0, 0) because 1997 recorded no location: not known to be in the lane
    hooks = out.filter(
        (pl.col("game_id") == "0029600879") & (pl.col("sub_type") == "Hook Shot") & (pl.col("x_legacy") == 0)
    )
    assert hooks.height == 2 and not hooks["is_paint"].any()
    assert paint.height == 709 and set(paint.select(at).to_series()) == {"Made Shot", "Missed Shot"}
    assert (paint["shot_value"] == 2).all()
    assert paint.select((pl.col("x_legacy").abs() <= 80) & (pl.col("y_legacy") <= 137)).to_series().all()
    # a two just outside the lane, and every three, are not
    fga = out.filter(at.is_in(["Made Shot", "Missed Shot"]))
    assert not fga.filter((pl.col("shot_value") == 3) | (pl.col("x_legacy").abs() > 80))["is_paint"].any()
    assert out["is_paint"].null_count() == 0


def test_a_three_at_the_releases_zero_location_is_not_paint(pbp: pl.DataFrame) -> None:
    # 1997 writes 457 threes at (0, 0), a missing location; put one of the fixture's threes there
    three = pbp.with_row_index("_i").filter(pl.col("shot_value") == 3)["_i"][0]
    moved = (
        pbp.with_row_index("_i")
        .with_columns(
            pl.when(pl.col("_i") == three).then(0).otherwise(pl.col(c)).alias(c) for c in ("x_legacy", "y_legacy")
        )
        .drop("_i")
    )
    assert not nba_pbp_canonical(moved).filter(pl.col("shot_value") == 3)["is_paint"].any()


def test_a_name_two_teammates_share_points_to_nobody(pbp: pl.DataFrame) -> None:
    okc = pbp.filter((pl.col("game_id") == "0022500597") & (pl.col("player_name") == "Williams"))
    assert okc["person_id"].n_unique() == 2  # Jalen and Jaylin
    people = okc.select("game_id", "team_id", pl.col("person_id").cast(pl.Int64), "player_name", "player_name_i")
    assert _name_keys(people, ("player_name", "player_name_i")).height == 0  # "Williams", "J. Williams" dropped


def test_own_name_is_the_leading_name_only() -> None:
    desc = pl.DataFrame({"description": ["Morris STEAL (1 STL)", "Jump Ball Morris vs. Hibbert: Tip to Dragic"]})
    got = desc.select(_own_name(pl.lit("Morris"))).to_series().to_list()  # both Markieff's rows, 0021201092
    assert got == ["Morris", None]


def test_names_fold_accents_commas_and_case() -> None:
    names = pl.Series(["Jović", "Porter, Jr.", "Porter Jr.", "GRAVES", "Graves"])  # all as the release writes them
    assert pl.select(_fold(pl.lit(names))).to_series().to_list() == [
        "jovic",
        "porter jr.",
        "porter jr.",
        "graves",
        "graves",
    ]


def test_a_blank_sub_type_gets_no_class(pbp: pl.DataFrame) -> None:
    # 1997-2026 hold 4 Foul and 613 Turnover rows with a blank sub_type, and 2011/2013 turnovers with " ";
    # blank the first real one of each kind here, the second way
    first = (
        pbp.filter(pl.col("action_type").str.strip_chars().is_in(["Foul", "Turnover"])).group_by("action_type").first()
    )
    keys = first.select("game_id", "order_index").rows()
    hit = pl.struct("game_id", "order_index").is_in([{"game_id": g, "order_index": o} for g, o in keys])
    out = nba_pbp_canonical(pbp.with_columns(pl.when(hit).then(pl.lit(" ")).otherwise("sub_type").alias("sub_type")))
    assert out.filter(hit).select("foul_class", "turnover_type").null_count().row(0) == (len(keys), len(keys))


def test_missing_column_and_empty_input(pbp: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match="score_home"):
        nba_pbp_canonical(pbp.drop("score_home"))
    with pytest.raises(ValueError, match="team_id must be an integer"):
        nba_pbp_canonical(pbp.with_columns(pl.col("team_id").cast(pl.Utf8)))
    empty = nba_pbp_canonical(pbp.head(0))
    assert empty.height == 0 and empty.columns == pbp.columns + NEW


def test_pandas_keeps_nullable_ids(pbp: pl.DataFrame) -> None:
    pdf = nba_pbp_canonical(pbp, return_as_pandas=True)
    assert str(pdf["assist_player_id"].dtype) in {"Int64", "int64[pyarrow]"}


def _team_of(pbp: pl.DataFrame) -> pl.DataFrame:
    return (
        pbp.filter(pl.col("team_id") != 0)
        .group_by("game_id", "person_id")
        .agg(pl.col("team_id").mode().min().alias("team"))
    )


def test_both_lineup_orientations(pbp: pl.DataFrame, out: pl.DataFrame) -> None:
    for side in ("home", "away"):
        slots = [f"{side}_{n}_player_id" for n in range(1, 6)]
        placed = (
            out.select("game_id", f"{side}_team_id", *slots)
            .unpivot(index=["game_id", f"{side}_team_id"], value_name="pid")
            .drop_nulls("pid")
            .join(_team_of(pbp), left_on=["game_id", "pid"], right_on=["game_id", "person_id"])
        )
        assert placed.height > 20_000 and (placed["team"] == placed[f"{side}_team_id"]).all()  # each side's own players
    ten = [*[f"home_{n}_player_id" for n in range(1, 6)], *[f"away_{n}_player_id" for n in range(1, 6)]]
    both = [*[f"{r}_player_{n}_id" for r in ("off", "def") for n in range(1, 6)]]
    same = out.select(pl.concat_list(ten).list.sort() == pl.concat_list(both).list.sort())
    assert same.to_series().all()  # the same ten players in either orientation
    assert out.select(pl.col("off_player_1_id") == pl.col("off_player_1")).to_series().all()
    assert out.select(pl.col("def_player_5_id") == pl.col("def_player_5")).to_series().all()
    # home slot n is off slot n when the home side has the ball, def slot n when it defends: both happen
    slotted = out.filter(pl.col("off_player_1").is_not_null())
    on_offense = (slotted["home_1_player_id"] == slotted["off_player_1"]).sum()
    on_defense = (slotted["home_1_player_id"] == slotted["def_player_1"]).sum()
    assert on_offense > 1000 and on_defense > 1000 and on_offense + on_defense == slotted.height


def test_a_pbp_without_slots_gets_no_lineup_columns(pbp: pl.DataFrame) -> None:
    # the WNBA release has no off/def slots on its pbp
    bare = pbp.drop(*_OFF, *_DEF)
    got = nba_pbp_canonical(bare)
    assert got.columns == bare.columns + list(_ADDED)


def test_float_or_text_slots_give_the_same_lineups(pbp: pl.DataFrame, out: pl.DataFrame) -> None:
    # a pandas round trip with nulls turns the slots Float64; a CSV read can leave them text
    for dtype in (pl.Float64, pl.Utf8):
        got = nba_pbp_canonical(pbp.with_columns(pl.col(c).cast(dtype) for c in (*_OFF, *_DEF)))
        assert got.select(_LINEUP_ADDED).equals(out.select(_LINEUP_ADDED))


def test_float_or_text_ids_give_the_same_event_detail(pbp: pl.DataFrame, out: pl.DataFrame) -> None:
    # the shared columns' team-turnover rule compares person_id as a number (team_id must already be an integer)
    for dtype in (pl.Float64, pl.Utf8):
        got = nba_pbp_canonical(pbp.with_columns(pl.col("person_id").cast(dtype)))
        assert got.select(list(_SHARED)).equals(out.select(list(_SHARED))), dtype


def test_partial_slots_and_a_column_of_the_same_name_are_kept(pbp: pl.DataFrame) -> None:
    # without all ten slots no lineup column is built, and an input column of a lineup name stays as it was
    partial = pbp.drop("def_player_5").with_columns(pl.lit(7).alias("home_1_player_id"))
    got = nba_pbp_canonical(partial)
    assert got.columns == partial.columns + list(_ADDED)
    assert (got["home_1_player_id"] == 7).all()


def _unknown(pbp: pl.DataFrame, row: dict, slots: tuple[str, ...]) -> pl.DataFrame:
    """``pbp`` with the given slots of one row set to ids no row of the game carries."""
    hit = (pl.col("game_id") == row["game_id"]) & (pl.col("order_index") == row["order_index"])
    return pbp.with_columns(
        pl.when(hit).then(pl.lit(990 + i)).otherwise(pl.col(c)).alias(c) for i, c in enumerate(slots)
    )


def test_the_side_falls_back_through_the_five_and_then_the_defense(pbp: pl.DataFrame, out: pl.DataFrame) -> None:
    row = out.filter(pl.col("off_player_1").is_not_null()).row(100, named=True)
    want = (row["home_1_player_id"] == row["off_player_1"], row["away_1_player_id"] == row["off_player_1"])

    def sides(frame: pl.DataFrame) -> tuple[object, object]:
        got = nba_pbp_canonical(frame).filter(
            (pl.col("game_id") == row["game_id"]) & (pl.col("order_index") == row["order_index"])
        )
        return got["home_1_player_id"][0], got["away_1_player_id"][0]

    # the first offense player has no rows of his own: the next one decides (the defense unknown too, so it is
    # the offense's own fallback that does)
    h, a = sides(_unknown(pbp, row, (*_OFF[:1], *_DEF)))
    assert (h == 990, a == 990) == want
    # none of the five has rows (a 2023 playoff shot-clock turnover): the defense's team decides, opposite it
    h, a = sides(_unknown(pbp, row, _OFF))
    assert (h == 990, a == 990) == want
    # nobody on the floor has rows: no side
    assert sides(_unknown(pbp, row, (*_OFF, *_DEF))) == (None, None)
    # the offense acts for a team that is neither side (its first player's rows relabelled): no side either
    first = pl.col("person_id") == row["off_player_1"]
    third = _unknown(pbp, row, _DEF).with_columns(
        pl.when((pl.col("game_id") == row["game_id"]) & first).then(1).otherwise(pl.col("team_id")).alias("team_id")
    )
    assert sides(third) == (None, None)


def test_the_input_slots_keep_their_dtype(pbp: pl.DataFrame) -> None:
    floats = pbp.with_columns(pl.col(c).cast(pl.Float64) for c in (*_OFF, *_DEF))
    got = nba_pbp_canonical(floats)
    assert {c: got.schema[c] for c in (*_OFF, *_DEF)} == dict.fromkeys((*_OFF, *_DEF), pl.Float64())
    assert got.select(*_OFF, *_DEF).equals(floats.select(*_OFF, *_DEF))  # only the new columns are Int64
    text = pbp.with_columns(pl.col(c).cast(pl.Float64).cast(pl.Utf8) for c in (*_OFF, *_DEF))  # "203501.0"
    assert nba_pbp_canonical(text).select(_LINEUP_ADDED).equals(nba_pbp_canonical(pbp).select(_LINEUP_ADDED))


def test_home_away_tie_takes_the_smaller_id(pbp: pl.DataFrame) -> None:
    # one real game, with as many of the away team's "v" rows relabelled "h" as the home team has "h" rows: the two
    # teams tie under "h", and polars returns tied modes in no fixed order
    game = pbp["game_id"][0]
    rows = pbp.filter((pl.col("game_id") == game) & (pl.col("team_id") != 0) & pl.col("team_id").is_not_null())
    sides = _home_away(rows).row(0, named=True)
    home, away = sides["home_team_id"], sides["away_team_id"]
    n_home = rows.filter((pl.col("location") == "h") & (pl.col("team_id") == home)).height
    flip = rows.with_row_index("__i").filter((pl.col("location") == "v") & (pl.col("team_id") == away)).head(n_home)
    assert flip.height == n_home
    tied = (
        rows.with_row_index("__i")
        .with_columns(
            pl.when(pl.col("__i").is_in(flip["__i"].implode()))
            .then(pl.lit("h"))
            .otherwise("location")
            .alias("location")
        )
        .drop("__i")
    )
    picks = {_home_away(tied).row(0, named=True)["home_team_id"] for _ in range(20)}
    assert picks == {min(home, away)}


def test_a_release_with_the_shared_columns_keeps_them(pbp: pl.DataFrame, out: pl.DataFrame) -> None:
    # a release built with the v3 descriptors carries all nine; they are read, not rebuilt from sub_type
    carried = pbp.with_columns(out.select(list(_SHARED)).get_columns()).with_columns(
        pl.when(pl.col("foul_class").is_not_null()).then(pl.lit("from_the_release")).alias("foul_class")
    )
    again = nba_pbp_canonical(carried)
    assert set(again["foul_class"].drop_nulls()) == {"from_the_release"}


def test_a_bench_foul_is_technical_and_an_unnamed_class_is_null(pbp: pl.DataFrame) -> None:
    # real foul and free-throw rows relabelled: "Bench" (the old map's technical), a sub_type naming no class, and
    # a one-shot technical free throw, which has no "n of m"
    foul = pbp.with_row_index("r").filter(pl.col("action_type").str.strip_chars() == "Foul")["r"].head(2).to_list()
    ft = pbp.with_row_index("r").filter(pl.col("action_type").str.strip_chars() == "Free Throw")["r"][0]
    sub = {foul[0]: "Bench", foul[1]: "Unclassed Thing", ft: "Free Throw Technical"}
    r = pl.int_range(pl.len(), dtype=pl.UInt32)
    edited = pbp.with_columns(
        pl.when(r.is_in(list(sub)))
        .then(r.replace_strict(sub, default=None))
        .otherwise(pl.col("sub_type"))
        .alias("sub_type")
    )
    out = nba_pbp_canonical(edited)
    assert out["foul_class"][foul[0]] == "technical"
    assert out["foul_class"][foul[1]] is None
    assert out["ft_number"][ft] is None and out["ft_attempts"][ft] is None
    assert out.schema["ft_number"] == pl.Int32


def test_home_only_rows_keep_a_nullable_visitor_column(pbp: pl.DataFrame) -> None:
    home = pbp.filter((pl.col("location") == "h") & (pl.col("team_id") != 0))
    sides = _home_away(home)
    assert sides.height == home["game_id"].n_unique() > 0
    assert sides["home_team_id"].null_count() == 0
    assert sides["away_team_id"].dtype == pl.Int64
    assert sides["away_team_id"].null_count() == sides.height
