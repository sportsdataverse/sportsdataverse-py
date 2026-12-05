"""The shared play descriptors on real stats.ncaa.org pages (MBB + WBB, V2 LiveStats and V1 text).

Counts are taken from the raw page, independent of the adapter's patterns.
"""

from __future__ import annotations

import gzip
import re
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_descriptors import NCAA_DESCRIPTOR_SCHEMA, add_ncaa_descriptors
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
}
#: 1107641 (2009-10) is the "First Last made Layup" layout bigballR does not split: columns only
V1 = ("qualifiers/pbp_514736",)
UNSPLIT = ("qualifiers/pbp_1107641",)


def _parse(name: str) -> tuple[str, pl.DataFrame]:
    league, season = V2.get(name, ("mbb", "2015"))
    html = gzip.decompress((FIXTURES / f"{name}.html.gz").read_bytes()).decode("utf-8")
    period_model = wbb_period_model(season) if league == "wbb" else (2, 1200, 300)
    return html, parse_ncaa_bb_game_pbp(html, name.rsplit("_", 1)[1], period_model=period_model)


@pytest.mark.parametrize("name", [*V2, *V1, *UNSPLIT])
def test_columns_and_dtypes(name: str) -> None:
    _, df = _parse(name)
    assert df.columns[-len(NCAA_DESCRIPTOR_SCHEMA) :] == list(NCAA_DESCRIPTOR_SCHEMA)
    assert dict(df.schema) == PBP_SCHEMA
    # event flags and the off-kind Falses are never null
    for c in ("is_field_goal", "is_turnover", "is_foul", "is_steal", "is_block", "is_live_ball_turnover"):
        assert df[c].null_count() == 0, c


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
    # every steal names its turnover and every block its missed shot
    assert df["is_live_ball_turnover"].sum() == df["is_steal"].sum()
    assert df["is_blocked"].sum() == df["is_block"].sum()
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
    # the V1 steal sits on a later row, 0-3 s after its turnover
    assert df["is_live_ball_turnover"].sum() == df["is_steal"].sum()
    timeouts = df.filter(pl.col("is_timeout"))
    assert timeouts.height and set(timeouts["timeout_type"].drop_nulls()) <= {"short", "official"}


def test_empty_second_call_and_game_boundary() -> None:
    _, a = _parse("qualifiers/pbp_6607173")
    _, b = _parse("qualifiers/pbp_514736")
    empty = add_ncaa_descriptors(a.clear())
    assert empty.height == 0 and dict(empty.schema) == PBP_SCHEMA
    assert add_ncaa_descriptors(a).equals(a)  # a second call replaces the columns
    assert add_ncaa_descriptors(pl.concat([a, b])).equals(pl.concat([a, b]))  # each game reads as alone
    # a V1 turnover, then the other team's steal a second later: linked in one game, never across two
    tov = b.filter(pl.col("is_turnover")).head(1).with_columns(pl.lit(100, dtype=pl.Int64).alias("game_seconds"))
    steal = b.filter(pl.col("is_steal") & (pl.col("event_team") != tov["event_team"][0])).head(1)
    steal = steal.with_columns(pl.lit(101, dtype=pl.Int64).alias("game_seconds"))
    assert add_ncaa_descriptors(pl.concat([tov, steal]))["is_live_ball_turnover"][0]
    other_game = steal.with_columns(pl.lit("other").alias("game_id"))
    assert not add_ncaa_descriptors(pl.concat([tov, other_game]))["is_live_ball_turnover"][0]
