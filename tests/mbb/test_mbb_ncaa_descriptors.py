"""The shared play descriptors on real stats.ncaa.org pages (MBB + WBB, V2 LiveStats and V1 text).

Counts are taken from the raw page, independent of the adapter's patterns.
"""

from __future__ import annotations

import gzip
import re
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_descriptors import (
    NCAA_DESCRIPTOR_SCHEMA,
    NCAA_PBP_ADDED_SCHEMA,
    _tokens,
    add_ncaa_descriptors,
    add_ncaa_pbp_columns,
)
from sportsdataverse.mbb.mbb_ncaa_game_pbp import PBP_SCHEMA, parse_ncaa_bb_game_pbp
from sportsdataverse.scrape.ncaa.parse import wbb_period_model

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "ncaa"
V2 = {
    "qualifiers/pbp_6388769": ("mbb", "2026"),
    "qualifiers/pbp_6607173": ("mbb", "2027"),
    "qualifiers/pbp_6607592": ("mbb", "2027"),
    "qualifiers/pbp_6387146": ("wbb", "2026"),
    "qualifiers/pbp_6607281": ("wbb", "2027"),
    "descriptors/pbp_6616256": ("mbb", "2027"),
    "descriptors/pbp_6639989": ("wbb", "2027"),
    "descriptors/pbp_6624354": ("mbb", "2027"),
}
V1 = ("qualifiers/pbp_514736",)
#: 2009-10 pages in the mixed-case "First Last made Layup" layout bigballR does not split; the parser splits
#: them at the first event word (``mbb_ncaa_pbp_names._split_v1``). 1113049 also carries bare team rows
#: typed "Turnover" / "Commits Foul".
MIXED_CASE = ("qualifiers/pbp_1107641", "descriptors/pbp_1113049")


def _parse(name: str) -> tuple[str, pl.DataFrame]:
    league, season = V2.get(name, ("mbb", "2015"))
    html = gzip.decompress((FIXTURES / f"{name}.html.gz").read_bytes()).decode("utf-8")
    period_model = wbb_period_model(season) if league == "wbb" else (2, 1200, 300)
    return html, parse_ncaa_bb_game_pbp(html, name.rsplit("_", 1)[1], period_model=period_model)


@pytest.mark.parametrize("name", [*V2, *V1, *MIXED_CASE])
def test_columns_and_dtypes(name: str) -> None:
    _, df = _parse(name)
    assert df.columns[-len(NCAA_PBP_ADDED_SCHEMA) :] == list(NCAA_PBP_ADDED_SCHEMA)  # descriptors, then context
    assert dict(df.schema) == PBP_SCHEMA
    # event flags and the off-kind Falses are never null
    for c in ("is_field_goal", "is_turnover", "is_foul", "is_steal", "is_block", "is_live_ball_turnover"):
        assert df[c].null_count() == 0, c


@pytest.mark.parametrize("name", MIXED_CASE)
def test_a_mixed_case_2009_10_page_splits(name: str) -> None:
    # bigballR leaves "First Last made Layup" whole in event_type on most 2009-10 pages; split at the
    # event word, every row names a known event and the shots carry descriptors
    html, df = _parse(name)
    assert not df["event_type"].str.contains(r" made | missed |^made |^missed ").any()
    shots = df.filter(pl.col("is_field_goal"))
    assert shots.height == len(
        re.findall(r" (?:made|missed) (?:Two Point Jumper|Three Point Jumper|Layup|Dunk|Tip In)", html)
    )
    assert shots["event_result"].is_in(["made", "missed"]).all()
    # FIRST.LAST, upper case, on 94% (1107641) and 96% (1113049) of rows; the rest are team and timeout rows
    assert df["player_1"].str.contains(r"^[^a-z]+\.[^a-z]+").sum() >= 0.92 * df.height


@pytest.mark.parametrize("name", list(V2))
def test_v2_counts_match_the_page(name: str) -> None:
    html, df = _parse(name)
    fga = df.filter(pl.col("is_field_goal"))
    assert fga["shot_family"].null_count() == 0
    assert df["is_shooting_foul"].sum() == len(re.findall(r"foul personal shooting", html))
    assert df["is_one_and_one"].sum() == html.count("oneandone")
    assert df["is_driving"].sum() == html.count("drivinglayup")
    assert df["is_alley_oop"].sum() == html.count("alleyoop")
    assert df["ft_number"].is_not_null().sum() == len(re.findall(r"freethrow \dof\d", html))
    assert df["timeout_type"].is_not_null().sum() == len(re.findall(r"timeout (?:short|full)", html))
    deadball = df.filter(pl.col("is_deadball_rebound"))
    assert deadball["is_offensive_rebound"].sum() == html.count("offensivedeadball")
    # every block names its missed shot; a steal links to at most one turnover. A few steals follow no
    # opposing turnover on the page (6388769 at 2398 s and 6607283 one each; 6624354 credits a steal to
    # each team at 1430 s and logs neither turnover), so they link to nothing.
    assert df["is_blocked"].sum() == df["is_block"].sum() == len(re.findall(r",(?:</b>)? block\b(?!tieup)", html))
    steals = len(re.findall(r",(?:</b>)? steal\b", html))
    assert df["is_steal"].sum() == steals
    assert 0 <= steals - df["is_live_ball_turnover"].sum() <= 2
    assert df.filter(pl.col("event_description").str.contains(" blocked") & ~pl.col("is_blocked")).height == 0
    # V2 rows carry every token-read Boolean (a challenge never says whether the timeout was kept)
    bools = [c for c, t in NCAA_DESCRIPTOR_SCHEMA.items() if t == pl.Boolean and c != "challenge_timeout_retained"]
    assert df.select(bools).null_count().sum_horizontal()[0] == 0


def test_a_challenged_foul_call_is_no_foul() -> None:
    html, df = _parse("descriptors/pbp_6616256")
    row = df.filter(pl.col("event_description").str.contains("headcoachchallenge foul"))
    assert row.height == html.count("headcoachchallenge foul") == 1
    assert row.select("is_foul", "foul_class", "challenge_outcome").row(0) == (False, None, "stands")


def test_wbb_intentional_foul() -> None:
    _, df = _parse("descriptors/pbp_6639989")
    row = df.filter(pl.col("event_description").str.contains("foul intentional"))
    assert row.height >= 1 and set(row["foul_class"]) == {"intentional"}
    assert not row["is_flagrant"].any() and not row["is_shooting_foul"].any()


@pytest.mark.parametrize("name", V1)
def test_v1_reads_events_and_leaves_tokens_null(name: str) -> None:
    _, df = _parse(name)
    fga, fouls = df.filter(pl.col("is_field_goal")), df.filter(pl.col("is_foul"))
    assert fga.height and fouls.height
    assert fga["is_driving"].null_count() == fga.height  # no shot tokens on a V1 page
    assert fouls["foul_class"].null_count() == fouls.height and fouls["is_shooting_foul"].null_count() == fouls.height
    assert df.filter(~pl.col("is_field_goal"))["is_driving"].null_count() == 0  # False off shots
    # the V1 steal sits on a later row, 0-3 s after its turnover; the block just after its shot (one
    # 9 s later, 2233 -> 2242)
    assert df["is_live_ball_turnover"].sum() == df["is_steal"].sum() == 9
    assert df["is_blocked"].sum() == df["is_block"].sum() == 5
    timeouts = df.filter(pl.col("is_timeout"))
    assert set(timeouts["timeout_type"].drop_nulls()) == {"short", "official"}


def test_empty_second_call_and_game_boundary() -> None:
    _, a = _parse("qualifiers/pbp_6607173")
    _, b = _parse("qualifiers/pbp_514736")
    empty = add_ncaa_pbp_columns(a.clear())
    assert empty.height == 0 and dict(empty.schema) == PBP_SCHEMA
    assert add_ncaa_pbp_columns(a).equals(a)  # a second call replaces the columns
    assert add_ncaa_pbp_columns(pl.concat([a, b])).equals(pl.concat([a, b]))  # each game reads as alone
    # a V1 turnover, then the other team's steal a second later: linked in one game, never across two
    tov = b.filter(pl.col("is_turnover")).head(1).with_columns(pl.lit(100, dtype=pl.Int64).alias("game_seconds"))
    steal = b.filter(pl.col("is_steal") & (pl.col("event_team") != tov["event_team"][0])).head(1)
    steal = steal.with_columns(pl.lit(101, dtype=pl.Int64).alias("game_seconds"))
    assert add_ncaa_descriptors(pl.concat([tov, steal]))["is_live_ball_turnover"][0]
    other_game = steal.with_columns(pl.lit("other").alias("game_id"))
    assert not add_ncaa_descriptors(pl.concat([tov, other_game]))["is_live_ball_turnover"][0]
    next_period = steal.with_columns(pl.col("period") + 1)
    assert not add_ncaa_descriptors(pl.concat([tov, next_period]))["is_live_ball_turnover"][0]


def test_a_steal_credits_one_turnover() -> None:
    # turnover, steal, then a second turnover by the same team at that clock reading: the steal pairs
    # with the first (next row) and is not handed to the second (previous row) as well
    _, df = _parse("qualifiers/pbp_6607173")
    rows = df.with_row_index("r")
    tov = rows.filter(pl.col("is_live_ball_turnover")).row(0, named=True)
    steal = rows.filter((pl.col("r") > tov["r"]) & pl.col("is_steal")).row(0, named=True)
    copy = rows.filter(pl.col("r") == tov["r"]).with_columns(
        pl.lit(steal["game_seconds"], dtype=pl.Int64).alias("game_seconds")
    )
    dup = pl.concat([rows.filter(pl.col("r") <= steal["r"]), copy, rows.filter(pl.col("r") > steal["r"])]).drop("r")
    assert add_ncaa_descriptors(dup)["is_live_ball_turnover"].sum() == df["is_live_ball_turnover"].sum()


def test_held_ball_after_a_block_and_a_comma_in_a_name() -> None:
    _, df = _parse("descriptors/pbp_6624354")
    tie = df.filter(pl.col("event_description").str.contains("blocktieup"))
    assert tie.height == 1 and tie.select("is_block", "is_jump_ball").row(0) == (False, True)
    rows = df.filter(pl.col("event_description").str.contains(r"Jr\., assist$"))
    assert rows.select(_tokens(pl.col("event_description"))).to_series().to_list() == [
        "2pt layup fromturnover;pointsinthepaint;fastbreak;  made",
        "3pt jumpshot fastbreak;  made",
    ]
    # the comma inside the assister's name (real rows, MBB 2025-26 contests 6465311 and 6476495)
    real = pl.Series(
        [
            "Jerry Deng, 3pt jumpshot   made - Paul McNeil, Jr., assist",
            "Justin Neely, 2pt hookshot pointsinthepaint;  made - Donald Whitehead, Jr., assist",
        ]
    )
    assert pl.select(_tokens(pl.lit(real))).to_series().to_list() == [
        "3pt jumpshot   made",
        "2pt hookshot pointsinthepaint;  made",
    ]


def test_a_v1_steal_logged_before_its_turnover() -> None:
    # 521336 (2014-15) logs some steals 1-2 s before their turnover (176 -> 178): the backward link takes
    # them, each steal still pairing once; a V1 turnover names no type
    _, df = _parse("descriptors/pbp_521336")
    assert df["is_live_ball_turnover"].sum() == df["is_steal"].sum() == 8
    assert df["is_blocked"].sum() == df["is_block"].sum() == 7
    assert df.filter(pl.col("is_turnover"))["turnover_type_std"].null_count() == df["is_turnover"].sum()


def test_a_row_left_unsplit_nulls_the_game_descriptors() -> None:
    # 516062 (MBB 2014-15, V1) writes one player as the literal "null" ("null Leaves Game"); the split leaves that
    # row whole, and the _UNSPLIT guard then nulls every descriptor in the game rather than guess
    html = gzip.decompress((FIXTURES / "descriptors" / "pbp_516062.html.gz").read_bytes()).decode("utf-8")
    df = parse_ncaa_bb_game_pbp(html, "516062", period_model=(2, 1200, 300))
    assert df.filter(pl.col("event_type") == "null Leaves Game").height == 1
    assert df.select(list(NCAA_DESCRIPTOR_SCHEMA)).null_count().row(0) == (df.height,) * len(NCAA_DESCRIPTOR_SCHEMA)
