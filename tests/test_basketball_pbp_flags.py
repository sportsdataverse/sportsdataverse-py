"""``espn_descriptor_flags`` on real ESPN basketball rows.

Fixtures: the committed ESPN summary captures (``tests/fixtures/espn/basketball_pbp/``, through the
release builders) and 2027 release slices (``tests/fixtures/bb_pbp_descriptor_flags/``, provenance in
its README). Every count is checked against what the text itself says, so a rule that stops
matching fails here.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._basketball_pbp_flags import ESPN_DESCRIPTOR_SCHEMA, espn_descriptor_flags

FIX = Path(__file__).parent / "fixtures" / "bb_pbp_descriptor_flags"


@pytest.fixture(scope="module")
def mbb() -> pl.DataFrame:
    return espn_descriptor_flags(pl.read_parquet(FIX / "espn_mbb_pbp_2027.parquet"))


@pytest.fixture(scope="module")
def nba() -> pl.DataFrame:
    return espn_descriptor_flags(pl.read_parquet(FIX / "espn_nba_pbp_2027.parquet"))


@pytest.fixture(scope="module")
def wbb12() -> pl.DataFrame:
    return espn_descriptor_flags(pl.read_parquet(FIX / "espn_wbb_pbp_2012.parquet"))


def _n(df: pl.DataFrame, expr: pl.Expr) -> int:
    return df.filter(expr).height


def test_columns_and_dtypes(mbb: pl.DataFrame) -> None:
    src = pl.read_parquet(FIX / "espn_mbb_pbp_2027.parquet")
    assert mbb.columns == src.columns + list(ESPN_DESCRIPTOR_SCHEMA)
    assert {c: mbb.schema[c] for c in ESPN_DESCRIPTOR_SCHEMA} == ESPN_DESCRIPTOR_SCHEMA
    assert mbb.height == src.height


def test_empty_frame_gets_typed_columns() -> None:
    out = espn_descriptor_flags(pl.DataFrame(schema={"game_id": pl.Int32}))
    assert out.height == 0 and {c: out.schema[c] for c in ESPN_DESCRIPTOR_SCHEMA} == ESPN_DESCRIPTOR_SCHEMA


def test_missing_column_raises() -> None:
    with pytest.raises(ValueError, match="type_text"):
        espn_descriptor_flags(pl.DataFrame({"game_id": [1], "text": ["y"]}))


def test_optional_columns_may_be_missing_or_null() -> None:
    # an older or participant-less payload: no flags column, no athletes, no clock
    frame = pl.DataFrame(
        {"game_id": [1, 1], "type_text": ["JumpShot", "Defensive Rebound"], "text": ["A misses jumper", "B rebound"]}
    )
    out = espn_descriptor_flags(frame)
    assert out.columns == frame.columns + list(ESPN_DESCRIPTOR_SCHEMA)
    # no shooting_play column, but the text says "misses jumper"
    assert out["is_field_goal"].to_list() == [True, False] and out["is_rebound"].to_list() == [False, True]
    assert out["is_team_play"].to_list() == [False, False]  # no athlete anywhere in the game: no team rebound
    nulls = frame.with_columns(pl.lit(None, dtype=pl.Boolean).alias("shooting_play"))
    assert espn_descriptor_flags(nulls)["is_made_shot"].null_count() == 0


def test_a_second_call_replaces_the_columns(mbb: pl.DataFrame) -> None:
    assert espn_descriptor_flags(mbb).equals(mbb)


def test_row_order_does_not_change_the_links(mbb: pl.DataFrame) -> None:
    src = pl.read_parquet(FIX / "espn_mbb_pbp_2027.parquet")
    shuffled = espn_descriptor_flags(src.sample(fraction=1.0, shuffle=True, seed=7))
    key = ["game_id", "game_play_number"]
    assert shuffled.sort(key).equals(mbb.sort(key))
    assert mbb["is_blocked"].sum() > 0


def test_off_challenge_rows_do_not_retain_a_timeout(mbb: pl.DataFrame) -> None:
    off = mbb.filter(~pl.col("type_text").str.contains("Challenge"))
    assert off["challenge_timeout_retained"].null_count() == 0 and not off["challenge_timeout_retained"].any()


@pytest.mark.parametrize("lg", ["mbb", "nba"])
def test_text_counts(lg: str, request: pytest.FixtureRequest) -> None:
    df: pl.DataFrame = request.getfixturevalue(lg)
    tx = pl.col("text").str.to_lowercase()
    assert _n(df, pl.col("is_assisted") == True) == _n(df, tx.str.contains("assist"))
    for flag, word in [("is_pullup", "pullup"), ("is_step_back", "step back"), ("is_driving", "driving")]:
        on_fga = (pl.col("is_field_goal") == True) & (
            tx.str.contains(word) | pl.col("type_text").str.to_lowercase().str.contains(word)
        )
        assert _n(df, pl.col(flag) == True) == _n(df, on_fga), flag
    fga = df.filter(pl.col("is_field_goal") == True)
    assert fga["shot_family"].null_count() == 0
    assert df.filter(pl.col("is_field_goal") == False)["shot_family"].null_count() == df.height - fga.height
    ft = df.filter(pl.col("is_free_throw") == True)
    assert ft.height and ft["ft_number"].null_count() == ft.filter(pl.col("ft_kind") == "technical").height
    assert (ft["ft_number"] <= ft["ft_attempts"]).all()
    tov = df.filter(pl.col("is_turnover") == True)
    assert tov.height and tov["turnover_type_std"].null_count() == 0
    bad_pass = tov.filter(pl.col("turnover_type_std").is_in(["bad_pass", "out_of_bounds_bad_pass"])).height
    assert bad_pass == tov.filter(tx.str.contains("bad pass") | pl.col("type_text").str.contains("Bad Pass")).height


def test_college_links_blocks_and_steals_to_the_row_before(mbb: pl.DataFrame) -> None:
    # every block row belongs to one blocked shot (next row, or after the rebound); same for steals
    assert _n(mbb, pl.col("is_blocked") == True) == _n(mbb, pl.col("type_text") == "Block Shot")
    assert _n(mbb, pl.col("is_live_ball_turnover") == True) == _n(mbb, pl.col("type_text") == "Steal")
    assert _n(mbb, pl.col("is_steal") == True) == _n(mbb, pl.col("type_text") == "Steal")


def test_college_foul_class_is_unknown_but_technicals_are_named(mbb: pl.DataFrame) -> None:
    personal = mbb.filter(pl.col("type_text") == "PersonalFoul")
    assert personal.height and personal["foul_class"].null_count() == personal.height
    assert personal["is_shooting_foul"].null_count() == personal.height
    assert (mbb.filter(pl.col("type_text") == "Technical Foul")["foul_class"] == "technical").all()
    assert mbb.filter(pl.col("is_foul") == False)["is_shooting_foul"].null_count() == 0


def test_college_challenge_reads_the_text_not_the_swapped_label(mbb: pl.DataFrame) -> None:
    ch = mbb.filter(pl.col("type_text").str.contains("Challenge"))
    assert ch.height
    for row in ch.iter_rows(named=True):
        text = row["text"].lower()
        want = "overturned" if "(overturned)" in text else "stands"
        assert row["challenge_outcome"] == want
        assert row["challenge_timeout_retained"] == ("retain" in text)


def test_college_five_second_inbound(mbb: pl.DataFrame) -> None:
    rows = mbb.filter(pl.col("text").str.contains("5 sec inbound"))
    assert rows.height and (rows["turnover_type_std"] == "five_seconds").all()
    assert (rows["is_team_turnover"] == True).all()


def test_nba_type_labels(nba: pl.DataFrame) -> None:
    fouls = nba.filter(pl.col("is_foul") == True)
    assert fouls["foul_class"].null_count() == 0
    assert (nba.filter(pl.col("type_text") == "Shooting Foul")["is_shooting_foul"] == True).all()
    assert (nba.filter(pl.col("type_text").str.contains("Flagrant Foul"))["is_flagrant"] == True).all()
    blocks = nba.filter(pl.col("text").str.contains(" blocks "))
    assert blocks.height and (blocks["is_blocked"] == True).all() and (blocks["is_block"] == True).all()
    stands = nba.filter(pl.col("type_text") == "Coach's Challenge (Stands)")
    assert stands.height and (stands["challenge_outcome"] == "stands").all()


def test_links_stop_at_the_game_boundary(mbb: pl.DataFrame) -> None:
    # a missed shot ending game A must not take the block that opens game B
    src = pl.read_parquet(FIX / "espn_mbb_pbp_2027.parquet")
    block = src.filter(pl.col("type_text") == "Block Shot").head(1)
    shot = src.filter((pl.col("type_text") == "LayUpShot") & (pl.col("scoring_play") == False)).head(1)
    clock = shot["clock_display_value"]
    frame = pl.concat(
        [
            shot.with_columns(pl.lit(1, dtype=pl.Int32).alias("game_id")),
            block.with_columns(pl.lit(2, dtype=pl.Int32).alias("game_id"), clock.alias("clock_display_value")),
        ]
    )
    assert espn_descriptor_flags(frame)["is_blocked"].to_list() == [False, False]
    same = frame.with_columns(pl.lit(1, dtype=pl.Int32).alias("game_id"))
    assert espn_descriptor_flags(same)["is_blocked"].to_list() == [True, False]


def test_wbb_2010_to_2013_labels(wbb12: pl.DataFrame) -> None:
    # "Foul Turnover" types both kinds; the text says which
    ft = wbb12.filter(pl.col("type_text") == "Foul Turnover")
    fouls, tovs = (
        ft.filter(pl.col("text").str.starts_with("Foul on")),
        ft.filter(pl.col("text").str.ends_with("Turnover.")),
    )
    assert fouls.height and fouls["is_foul"].all() and not fouls["is_turnover"].any()
    assert fouls["foul_class"].null_count() == fouls.height  # "Foul on NAME" names no class
    assert tovs.height and tovs["is_turnover"].all() and not tovs["is_foul"].any()
    # the steal row ("NAME Steal.", typed "Lost Ball Turnover") is a steal, not a second turnover
    steals = wbb12.filter(pl.col("text").str.ends_with(" Steal."))
    assert steals.height and steals["is_steal"].all() and not steals["is_turnover"].any()
    linked = wbb12.with_columns(pl.col("is_steal").shift(-1).alias("_next_steal")).filter(pl.col("is_turnover"))
    assert linked["is_live_ball_turnover"].equals(linked["_next_steal"].fill_null(False))
    # "PersonalBlock" is the blocked-shot row, and the shot before it is blocked
    blocks = wbb12.filter(pl.col("type_text") == "PersonalBlock")
    assert blocks.height and blocks["is_block"].all() and not blocks["is_foul"].any()
    assert wbb12["is_blocked"].sum() == blocks.height


@pytest.fixture(scope="module")
def wnba_old() -> pl.DataFrame:
    return espn_descriptor_flags(pl.read_parquet(FIX / "espn_wnba_pbp_2006_2015.parquet"))


def test_wnba_2002_to_2012_text_forms(wnba_old: pl.DataFrame) -> None:
    g06 = wnba_old.filter(pl.col("game_id") == 260805013)
    # "Foul Turnover" / "X Foul" is the turnover of an "Offensive Foul" row on the same clock
    xfoul = g06.filter((pl.col("type_text") == "Foul Turnover") & pl.col("text").str.ends_with(" Foul"))
    off = g06.filter(pl.col("type_text") == "Offensive Foul")
    assert xfoul.height and xfoul["is_turnover"].all() and not xfoul["is_foul"].any()
    assert set(xfoul["clock_display_value"]) <= set(off["clock_display_value"]) and off["is_foul"].all()
    stolen = g06.filter(pl.col("text").str.contains("Stolen by"))
    assert stolen.height and stolen["is_steal"].all() and stolen["is_live_ball_turnover"].all()
    blocked = g06.filter(pl.col("text").str.contains("blocked by"))
    assert blocked.height and blocked["is_blocked"].all() and blocked["is_block"].all()


def test_personal_block_keeps_its_meaning_in_a_mixed_feed() -> None:
    # The same provider label describes a blocked shot in WBB and a blocking foul in the WNBA.
    rows = pl.concat(
        [
            pl.read_parquet(FIX / f"espn_{name}.parquet").filter(pl.col("type_text") == "PersonalBlock").head(1)
            for name in ("wbb_pbp_2012", "wnba_pbp_2006_2015")
        ],
        how="diagonal_relaxed",
    )
    flags = espn_descriptor_flags(rows)
    assert flags.select("game_id", "is_block", "is_foul", "foul_class").rows() == [
        (313150009, True, False, None),
        (400847198, False, True, "blocking"),
    ]


def test_wnba_personal_block_and_take_are_fouls(wnba_old: pl.DataFrame) -> None:
    rows = wnba_old.filter(pl.col("type_text").is_in(["PersonalBlock", "PersonalTake"]))
    assert set(rows["type_text"]) == {"PersonalBlock", "PersonalTake"}
    assert rows["is_foul"].all() and not rows["is_block"].any()
    assert set(rows["foul_class"]) == {"blocking", "take"}


def test_a_block_links_to_a_miss_a_second_earlier_but_never_a_make() -> None:
    # WBB 2010-13 clocks the block a second after the shot; a made shot is never blocked
    src = pl.read_parquet(FIX / "espn_wbb_pbp_2012.parquet")
    i = src.with_row_index("i").filter(pl.col("type_text") == "PersonalBlock")["i"][0]
    pair = src.slice(i - 1, 2).with_columns(pl.Series("clock_display_value", ["17:45", "17:44"]))
    assert pair["shooting_play"][0] and not pair["scoring_play"][0]
    assert espn_descriptor_flags(pair)["is_blocked"].to_list() == [True, False]
    made = pair.with_columns(
        pl.Series("scoring_play", [True, False]), pl.col("text").str.replace("missed", "made").alias("text")
    )
    assert made["text"][0] != pair["text"][0]
    assert espn_descriptor_flags(made)["is_blocked"].to_list() == [False, False]


def test_the_repaired_order_wins_over_espns(mbb: pl.DataFrame) -> None:
    # order_repairs / v3_placement put rows in order_index order; game_play_number stays ESPN's position.
    # The rows are shuffled too, so only order_index can put them back.
    src = pl.read_parquet(FIX / "espn_mbb_pbp_2027.parquet")
    scrambled = src.with_columns(
        pl.int_range(pl.len(), dtype=pl.Int64).over("game_id").alias("order_index"),
        pl.col("game_play_number").shuffle(seed=3).over("game_id"),
    ).sample(fraction=1.0, shuffle=True, seed=7)
    out = espn_descriptor_flags(scrambled).sort("game_id", "order_index")
    for c in ("is_blocked", "is_live_ball_turnover"):
        assert out[c].equals(mbb[c]), c


def test_an_incomplete_order_index_falls_back_to_espns_order(mbb: pl.DataFrame) -> None:
    src = pl.read_parquet(FIX / "espn_mbb_pbp_2027.parquet")
    holed = src.with_columns(
        # a reversed order with one hole: used, it would run every game backwards
        pl.when(pl.int_range(pl.len()).over("game_id") == 5)
        .then(None)
        .otherwise(pl.int_range(pl.len(), 0, -1).over("game_id"))
        .alias("order_index")
    )
    out = espn_descriptor_flags(holed)
    for c in ("is_blocked", "is_live_ball_turnover"):
        assert out[c].equals(mbb[c]), c


@pytest.mark.parametrize("dtype", [pl.Float64, pl.String, pl.Int64])
def test_shot_value_takes_any_dtype_of_points(dtype: pl.DataType) -> None:
    """A frame that went through pandas carries the points as floats."""
    df = pl.DataFrame(
        {"game_id": [1], "type_text": ["Jump Shot"], "text": ["A Bee makes 24-foot jumper"]}
    ).with_columns(
        pl.lit(True).alias("shooting_play"),
        pl.lit(True).alias("scoring_play"),
        pl.lit(3).cast(dtype).alias("score_value"),
    )
    assert espn_descriptor_flags(df)["shot_value"].to_list() == [3]


def _flags(rows: list[tuple[int, str, str]]) -> pl.DataFrame:
    return espn_descriptor_flags(pl.DataFrame(rows, schema=["game_id", "type_text", "text"], orient="row"))


def test_wnba_2005_to_2010_jump_ball_rows_are_kicked_balls() -> None:
    # real rows: WNBA.com has a kicked-ball violation at the clock of the first two, a jump-ball violation at the rest
    out = _flags(
        [
            (250918013, "Jumpball Violation", "Margo Dydek Jump Ball"),
            (300912014, "Jumpball Violation", "Sancho Lyttle Jump Ball"),
            (220804001, "Jumpball Violation", "Vickie Johnson Jump Ball"),
            (240724011, "Jumpball Violation", "Jump Ball"),
            (310918020, "Jumpball Violation", "Angel McCoughtry Jump Ball"),
            (320907008, "Jumpball Violation", "Tiffany Hayes Jump Ball"),
        ]
    )
    assert out["violation_type"].to_list() == ["kicked_ball"] * 2 + ["jump_ball"] * 4
    for dtype in (pl.String, pl.Categorical, pl.Float64):
        ids = pl.col("game_id") if dtype == pl.Float64 else pl.col("game_id").cast(pl.String)
        again = espn_descriptor_flags(out.select("type_text", "text", ids.cast(dtype)))
        assert again["violation_type"].to_list() == out["violation_type"].to_list(), dtype
    # a row that says "Violation" is what it says, in those years too
    said = _flags([(280928017, "Jumpball Violation Turnover", "Becky Hammon Jump Ball Violation")])
    assert said["turnover_type_std"].to_list() == ["jump_ball_violation"]
    # no published row reads so; the rule must still leave it alone
    named = _flags([(280928017, "Jumpball Violation", "Becky Hammon Jump Ball Violation")])
    assert named["violation_type"].to_list() == ["jump_ball"]


def test_nba_three_written_as_a_digit_and_out_of_bounds_after_the_turnover() -> None:
    out = _flags(
        [
            (400489103, "Fade Away Jump Shot", "Rudy Gay  misses 23-foot 3-point jumper"),
            (400828637, "Step Back Jump Shot", "Paul George  misses 25-foot 3 point shot"),
            (401360150, "Bad Pass\nTurnover", "Tre Mann bad pass out of bounds"),
            (400578532, "Out of Bounds - Lost Ball Turnover", "Trevor Ariza  lost ball out of bounds turnover"),
        ]
    )
    assert out["shot_value"].to_list() == [3, 3, None, None]
    assert out["turnover_type_std"].to_list()[2:] == ["out_of_bounds_bad_pass", "out_of_bounds_lost_ball"]


def test_g_league_two_point_shot_label_also_covers_threes() -> None:
    # real 2025-26 and 2026-27 rows: ESPN scores the first a 3 under that label
    rows = pl.DataFrame(
        [
            (
                401819107,
                "Two Point Shot",
                "Leaky Black makes 22-foot floating jump shot (Sharife Cooper assists)",
                True,
                3,
            ),
            (401819057, "Two Point Shot", "Jaden Akins makes 7-foot turnaround jump shot", True, 2),
            (401819057, "Two Point Shot", "Brice Williams misses 24-foot running jump shot", False, 0),
        ],
        schema=["game_id", "type_text", "text", "scoring_play", "score_value"],
        orient="row",
    )
    assert espn_descriptor_flags(rows)["shot_value"].to_list() == [3, 2, None]


def test_a_player_called_bench_gets_the_foul_the_text_names() -> None:
    rows = [
        (220719012, "ShootingFoul", "- Bench Shooting Foul"),
        (220719012, "Offensive Foul", "- Bench Offensive Foul"),
        (220719012, "LooseBallFoul", "- Bench Loose Ball Foul"),
        (220719012, "ClearPath Foul", "- Bench Clear Path Foul"),
        (220719012, "Technical Foul", "- Bench Technical Foul"),
    ]
    assert _flags(rows)["foul_class"].to_list() == ["shooting", "offensive", "loose_ball", "clear_path", "technical"]


def test_isolation_violation_is_a_turnover_type() -> None:
    out = _flags([(251209005, "Isolation Violation Turnover", "isolation violation")])
    assert out["is_turnover"].to_list() == [True] and out["turnover_type_std"].to_list() == ["isolation"]


def test_a_player_id_espn_puts_on_timeouts_stands_for_the_team() -> None:
    """The same id is a real player in 401830088 (2025-26) and the team's in 401918704 (2026-27)."""
    who = "DaH'Neisha Blige"
    rows = [
        (401830088, "Substitution", f"{who} subbing in for South Carolina State", 5324810),
        (401830088, "Defensive Rebound", f"{who} Defensive Rebound.", 5324810),
        (401918704, "ShortTimeOut", "Alabama A&M Timeout", 5324810),
        (401918704, "Dead Ball Rebound", f"{who} Deadball Rebound.", 5324810),
        (401918704, "Lost Ball Turnover", f"{who} shot clock turnover ", 5324810),
        (401918704, "Defensive Rebound", "A Player Defensive Rebound.", 1),
    ]
    out = espn_descriptor_flags(
        pl.DataFrame(rows, schema=["game_id", "type_text", "text", "athlete_id_1"], orient="row")
    )
    assert out["is_team_play"].to_list() == [False, False, False, True, True, False]
    assert out["is_team_turnover"].to_list() == [False, False, False, False, True, False]


def test_a_player_without_an_id_is_not_the_team() -> None:
    """MBB 2007 "Yves Mbala Defensive Rebound." has no athlete id: ``add_roles`` names the player from the text."""
    rows = [
        (270080139, "Yves Mbala Defensive Rebound.", None, "Yves Mbala", None),
        (270080139, "Yves Mbala Turnover.", None, None, "Yves Mbala"),
        (270080139, "Saint Louis Defensive Rebound.", None, None, None),
        (270080139, "Tommie Liddell Defensive Rebound.", 1, "Tommie Liddell", None),
        # MBB 2017 401945627: the text's name is the team's, whatever add_roles took it for
        (270080139, "Chicago State Defensive Rebound.", None, "Chicago State", None),
        (270080139, "-  Team Defensive Rebound.", None, "-  Team", None),
    ]
    names = ["game_id", "text", "athlete_id_1", "rebound_player_name", "turnover_player_name"]
    df = pl.DataFrame(rows, schema=names, orient="row", schema_overrides={"turnover_player_name": pl.String})
    df = df.with_columns(pl.lit("Not Available").alias("type_text"), pl.lit("Chicago State").alias("away_team_name"))
    want = [False, False, True, False, True, True]
    out = espn_descriptor_flags(df)
    assert out["is_team_play"].to_list() == want and out["is_team_turnover"].to_list() == [False] * 6
    # without the names a missing id is all there is to read
    bare = espn_descriptor_flags(df.drop("rebound_player_name", "turnover_player_name"))
    assert bare["is_team_play"].to_list() == [True, True, True, False, True, True]
