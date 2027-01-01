"""One id per college player across seasons and schools, on real rosters (``tests/fixtures/ncaa_player_careers``).

The oracles are things the linker is told to ignore: hometowns with ``use_home=False``, Yahoo's ids when they are not
passed in, and players whose schools are public record.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.mbb import link_player_careers, possible_career_links

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures/ncaa_player_careers"
LEAGUES = ("mbb", "wbb")


def _inputs(league: str) -> list[pl.DataFrame]:
    return [
        pl.read_parquet(FIXTURES / f"{league}_{n}.parquet")
        for n in ("team_rosters", "espn_ids", "schools", "other_ids")
    ]


def _spells(careers: pl.DataFrame, player: str) -> set[tuple[str, ...]]:
    """The schools of each career under a name, in order."""
    rows = careers.filter(pl.col("player") == player).sort("season")
    return {tuple(g["team"].unique(maintain_order=True)) for _, g in rows.group_by("person_id")}


@pytest.fixture(scope="module", params=LEAGUES)
def league(request) -> str:
    return request.param


@pytest.fixture(scope="module")
def careers(league) -> pl.DataFrame:
    return link_player_careers(*_inputs(league), league=league)


def test_every_roster_row_gets_one_id_and_no_one_plays_for_two_teams_in_a_season(league, careers):
    rosters = _inputs(league)[0]
    assert careers.height == rosters.height
    assert careers.unique(["season", "player_id"]).height == careers.height
    assert careers["person_id"].null_count() == 0
    assert careers.group_by("person_id", "season").agg(pl.col("team_id").n_unique())["team_id"].max() == 1
    assert careers["link"].null_count() == careers["person_id"].n_unique()
    assert careers["person_id"].str.slice(0, 1).unique().to_list() == [league[0]]


def test_row_order_changes_nothing(league, careers):
    rosters, *ids = _inputs(league)
    again = link_player_careers(rosters.sample(fraction=1.0, shuffle=True, seed=3), *ids, league=league)
    assert_frame_equal(again, careers)


def test_hometowns_agree_with_links_made_without_them(league):
    """Oracle: hometown and high school, which ESPN's ids know nothing about."""
    inputs = _inputs(league)
    home = inputs[0].select(
        pl.col("season").cast(pl.Int64),
        pl.col("player_id").cast(pl.Utf8),
        *[
            pl.col(c).str.to_lowercase().str.replace_all("[^a-z]", "").str.slice(0, 6)
            for c in ("hometown", "high_school")
        ],
    )
    linked = (
        link_player_careers(*inputs, league=league, use_home=False)
        .join(home, on=["season", "player_id"])
        .sort("person_id", "season")
        .with_columns(pl.col("hometown", "high_school").shift(1).over("person_id").name.suffix("_before"))
        .drop_nulls(["hometown", "hometown_before"])
    )
    same = (pl.col("hometown") == pl.col("hometown_before")) | (pl.col("high_school") == pl.col("high_school_before"))
    assert linked.height > 50
    assert linked.select(same.fill_null(False).mean()).item() > 0.97


def test_use_home_off_is_the_same_as_having_no_hometowns(league):
    rosters, *rest = _inputs(league)
    blank = link_player_careers(rosters.drop("hometown", "high_school"), *rest, league=league)
    assert link_player_careers(rosters, *rest, league=league, use_home=False).equals(blank)


def test_yahoo_ids_agree_with_links_made_without_them(league):
    rosters, espn, schools, others = _inputs(league)
    linked = link_player_careers(rosters, espn, schools, league=league).join(
        others.select("season", "player_id", "yahoo_player_id").drop_nulls(), on=["season", "player_id"]
    )
    per_id = linked.group_by("yahoo_player_id").agg(pl.col("person_id").n_unique(), pl.len().alias("seasons"))
    settled_by_yahoo = link_player_careers(rosters, espn, schools, others, league=league)
    joined = settled_by_yahoo.filter(pl.col("link") == "other id")["person_id"].n_unique()
    assert per_id.filter(pl.col("seasons") > 1).height > 20
    # Only the careers sampled because they need a Yahoo or Fox id are in two parts without one.
    assert 0 < per_id.filter(pl.col("person_id") > 1).height <= joined


def test_transfers_are_one_career():
    mens, womens = (link_player_careers(*_inputs(x), league=x) for x in LEAGUES)
    assert ("James Madison", "Massachusetts") in _spells(mens, "Greg Jones")
    assert ("Holy Cross", "Charleston So.", "Rhode Island") in _spells(mens, "RJ Johnson")
    assert ("Detroit Mercy", "Oakland", "South Fla.") in _spells(mens, "Isaiah Jones")
    assert ("Long Beach St.", "Seattle U", "South Dakota", "Northern Ariz.") in _spells(womens, "Olivia Moore")
    assert ("Little Rock", "Ball St.") in _spells(womens, "Skyla Knight")


def test_namesakes_stay_apart():
    mens, womens = (link_player_careers(*_inputs(x), league=x) for x in LEAGUES)
    assert {("Lipscomb",), ("American",)} <= _spells(mens, "Greg Jones")
    assert ("Kennesaw St.", "Mississippi St.") in _spells(mens, "RJ Johnson")
    assert _spells(womens, "Kiana Williams") == {("Stanford",), ("Bethune-Cookman", "Morehead St.")}


def test_one_espn_id_on_two_people_is_split():
    """ESPN files two Isaiah Joneses and two A.J. Lawsons under one id each: the class starts over, and more differs."""
    mens = link_player_careers(*_inputs("mbb"), league="mbb")
    assert ("Detroit Mercy",) in _spells(mens, "Isaiah Jones")
    assert _spells(mens, "AJ Lawson") == {("South Carolina",)}
    shared = mens.filter(
        pl.col("player").is_in(["AJ Lawson", "A.J. Lawson"]) & (pl.col("espn_athlete_id") == "4067017")
    )
    assert shared["person_id"].n_unique() == 2


def test_respelled_names_at_one_school_are_joined():
    mens, womens = (link_player_careers(*_inputs(x), league=x) for x in LEAGUES)
    for frame, names in ((mens, ["Azariah Sykes", "Sykes Azariah"]), (womens, ["Deleisa Brown", "Delesia Brown"])):
        rows = frame.filter(pl.col("player").is_in(names))
        assert rows.height == 2 and rows["person_id"].n_unique() == 1


def test_possible_career_links_lists_pairs_that_were_not_joined(league, careers):
    pairs = possible_career_links(*_inputs(league), league=league)
    assert pairs.height > 0
    assert set(pairs["reason"]) <= {"two espn ids", "height unknown", "common name", "long gap"}
    assert (pairs["person_id"] != pairs["person_id_later"]).all()
    assert (pairs["season_later"] - pairs["season"]).is_between(1, 5).all()
    assert set(pairs["person_id"]) | set(pairs["person_id_later"]) <= set(careers["person_id"])


def test_no_rows_in_no_rows_out():
    rosters, *ids = _inputs("mbb")
    assert link_player_careers(rosters.clear(), *ids).height == 0
    assert possible_career_links(rosters.clear(), *ids).height == 0


def test_an_unknown_league_is_refused():
    with pytest.raises(ValueError, match="league must be"):
        link_player_careers(*_inputs("mbb"), league="nba")


def test_published_tables_go_in_as_they_are(league, careers):
    """The aliases, the team crosswalk and the player crosswalk under the releases' own column names."""
    rosters, espn, schools, others = _inputs(league)
    aliases = espn.select(
        pl.lit("ncaa").alias("source"),
        pl.col("player_id").alias("source_player_id"),
        pl.col("espn_athlete_id").alias("athlete_id"),
        pl.col("season").cast(pl.Int32).alias("valid_from"),
    )
    other_source = aliases.with_columns(pl.lit("fox").alias("source"), pl.lit("1").alias("athlete_id"))
    teams = schools.select(
        pl.format("{}-{}", pl.col("season") - 1, (pl.col("season") % 100).cast(pl.Utf8).str.zfill(2)).alias("season"),
        pl.col("team_id").alias("ncaa_team_id"),
        "ncaa_org_id",
    )
    again = link_player_careers(
        rosters,
        pl.concat([aliases, other_source]),
        teams,
        others.rename({"player_id": "ncaa_player_id"}),
        league=league,
    )
    assert_frame_equal(again, careers)


def test_blank_and_repeated_id_rows_change_nothing(league, careers):
    rosters, espn, schools, others = _inputs(league)
    unknown = rosters.select(pl.col("season").cast(espn.schema["season"]), pl.col("player_id").cast(pl.Utf8)).join(
        espn.drop_nulls(), on=["season", "player_id"], how="anti"
    )
    blank = unknown.with_columns(pl.lit(" ").alias("espn_athlete_id")).select(espn.columns)
    assert blank.height > 0
    again = link_player_careers(rosters, pl.concat([espn, espn, blank]), schools, others, league=league)
    assert_frame_equal(again, careers)
