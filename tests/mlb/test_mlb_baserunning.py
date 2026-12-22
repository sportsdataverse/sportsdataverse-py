"""What ``advancement_opportunities`` reads off real plays, checked by hand against their own ``des``.

Corpus: ``tests/fixtures/mlb_fielding/baserunning_plays_2024.parquet`` (see its README). Four of its
games are there whole, so a play that must give no opportunity is in it too.
"""

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mlb.mlb_baserunning import _OPP_SCHEMA, advancement_opportunities, mlb_baserunning_value
from sportsdataverse.mlb.mlb_run_values import RUN_VALUES

PLAYS = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_fielding" / "baserunning_plays_2024.parquet"
VALUE_COLUMNS = ["runner_id", "opportunities", "outs_on_bases", "extra_bases_above_expected", "baserunning_runs"]
COUNTS = {
    "first_to_home": 2443,
    "first_to_third": 8161,
    "second_to_home": 4846,
    "tag_up": 1575,
    "tag_up_first": 5744,
    "tag_up_second": 3199,
}


@pytest.fixture(scope="module")
def plays() -> pl.DataFrame:
    return pl.read_parquet(PLAYS)


@pytest.fixture(scope="module")
def opps(plays: pl.DataFrame) -> pl.DataFrame:
    return advancement_opportunities(plays)


def _read(opps: pl.DataFrame, game_pk: int, at_bat_number: int) -> "dict[str, tuple[str, str]]":
    at = opps.filter((pl.col("game_pk") == game_pk) & (pl.col("at_bat_number") == at_bat_number))
    return {r["runner_id"]: (r["opp_type"], r["outcome"]) for r in at.iter_rows(named=True)}


@pytest.mark.parametrize(
    ("game_pk", "at_bat_number", "expected"),
    [
        # "Nico Hoerner singles ... Isaac Paredes to 3rd."
        (744810, 12, {"670623": ("first_to_third", "advanced")}),
        # "Dansby Swanson singles ... Isaac Paredes scores. Nico Hoerner to 2nd." Hoerner stole third during
        # the next plate appearance: its last pitch has him there, its first does not
        (744810, 13, {"663538": ("first_to_third", "held")}),
        # "Michael Busch doubles ... Ian Happ scores."
        (744810, 17, {"664023": ("first_to_home", "advanced")}),
        # "Jonah Bride singles ... Xavier Edwards scores. Jesús Sánchez to 3rd."
        (744878, 5, {"660821": ("first_to_third", "advanced"), "669364": ("second_to_home", "advanced")}),
        # two outs: "Griffin Conine scores. Dane Myers out at home on the throw", which ends the half inning
        (744878, 44, {"667472": ("second_to_home", "out")}),
        # one out, the inning goes on: "Luis García Jr. out at home on the throw"
        (744863, 78, {"671277": ("second_to_home", "out")}),
        # two outs, the batter is the third out at second; both runners were in before that
        (744877, 40, {"682729": ("second_to_home", "advanced")}),
        # two outs, the runner from first is the third out at third, so the one from second had stopped there
        (746334, 49, {"641487": ("second_to_home", "held")}),
        # "Spencer Horwitz out on a sacrifice fly ... Nathan Lukes scores." Guerrero stays on second
        (744882, 31, {"664770": ("tag_up", "advanced"), "665489": ("tag_up_second", "held")}),
        # "Salvador Perez flies out to center fielder Jacob Young. Tommy Pham to 3rd."
        (744795, 20, {"502054": ("tag_up_second", "advanced")}),
        # "Rhys Hoskins flies into a double play ... William Contreras out at home."
        (744825, 22, {"661388": ("tag_up", "out")}),
    ],
)
def test_the_outcome_is_the_one_the_play_text_tells(
    opps: pl.DataFrame, game_pk: int, at_bat_number: int, expected: "dict[str, tuple[str, str]]"
):
    assert _read(opps, game_pk, at_bat_number).items() >= expected.items()


@pytest.mark.parametrize(
    ("game_pk", "at_bat_number", "why"),
    [
        (744810, 15, "a ground ball that moved the runner from second to third is not a tag"),
        (744810, 52, "two outs: a fly ball ends the inning, nobody can tag"),
        (744882, 7, "a pop-up to the shortstop is not a tag"),
        (744882, 88, "the walk-off single ended the game before the other runners were done"),
        (744971, 66, "a pinch runner came in after the single, so the next pitch does not show who ran"),
    ],
)
def test_no_opportunity_where_there_was_none_or_no_one_can_tell(
    plays: pl.DataFrame, opps: pl.DataFrame, game_pk: int, at_bat_number: int, why: str
):
    here = plays.filter((pl.col("game_pk") == game_pk) & (pl.col("at_bat_number") == at_bat_number))
    assert here.select(pl.any_horizontal(pl.col("on_1b", "on_2b", "on_3b").is_not_null()).any()).item()
    assert _read(opps, game_pk, at_bat_number) == {}, why


def test_opportunities_of_the_2024_season(opps: pl.DataFrame):
    """Observed 2026-12-22. The reader before this one had 6,521 ``tag_up`` rows, 83.5% of them taken."""
    assert dict(opps.schema) == _OPP_SCHEMA
    assert opps.null_count().select("runner_id", "outcome", "took_extra", "outs").sum_horizontal().item() == 0
    assert not opps["runner_id"].str.contains(r"\.").any(), "ids must not be float strings"
    assert opps["took_extra"].to_list() == (opps["outcome"] == "advanced").cast(pl.Int8).to_list()
    assert opps.height == 25968
    seen = opps.group_by("opp_type").agg(pl.len(), pl.col("outcome").unique().sort()).sort("opp_type")
    assert dict(seen.select("opp_type", "len").iter_rows()) == COUNTS
    assert seen["outcome"].to_list() == [["advanced", "held", "out"]] * 6


def test_the_order_of_the_pitches_does_not_matter(plays: pl.DataFrame, opps: pl.DataFrame):
    assert advancement_opportunities(plays.reverse()).equals(opps)


def test_empty_pitches_give_the_empty_schemas():
    empty = pl.DataFrame(schema={"game_pk": pl.Int64})
    assert dict(advancement_opportunities(empty).schema) == _OPP_SCHEMA
    out = mlb_baserunning_value(empty)
    assert out.height == 0 and out.columns == VALUE_COLUMNS


def test_pitches_without_a_needed_column_are_refused(plays: pl.DataFrame):
    with pytest.raises(ValueError, match="post_bat_score"):
        mlb_baserunning_value(plays.drop("post_bat_score"))


def test_value_adds_up(plays: pl.DataFrame, opps: pl.DataFrame):
    """Against an average runner, what one runner is above it others are below: the league nets out near 0.

    Not at 0, because thin cells are pulled toward their play type: observed 2026-12-22, -22.3 runs over the
    25,968 opportunities of 2024, or -0.0009 each (under 0.1 runs for a regular).
    """
    out = mlb_baserunning_value(plays)
    assert out.columns == VALUE_COLUMNS
    assert out["opportunities"].sum() == opps.height
    assert out["outs_on_bases"].sum() == (opps["outcome"] == "out").sum()
    assert out["baserunning_runs"].sum() / opps.height == pytest.approx(0, abs=0.001)
    assert out.null_count().sum_horizontal().item() == 0


def test_an_out_on_the_bases_costs_more_than_holding(plays: pl.DataFrame):
    """Dane Myers, thrown out at home on play 44 of game 744878: the same runner had he stopped at third."""
    held = plays.with_columns(
        pl.when((pl.col("game_pk") == 744878) & (pl.col("at_bat_number") == 44))
        .then(pl.col("des").str.replace("Dane Myers out at home", "Dane Myers to 3rd", literal=True))
        .otherwise("des")
        .alias("des")
    )
    is_myers = pl.col("runner_id") == "667472"
    ran, stopped = (mlb_baserunning_value(p).filter(is_myers).row(0, named=True) for p in (plays, held))
    assert ran["outs_on_bases"] == stopped["outs_on_bases"] + 1
    assert stopped["baserunning_runs"] - ran["baserunning_runs"] == pytest.approx(-RUN_VALUES["cs"], abs=0.05)


def test_pandas_in_and_out(plays: pl.DataFrame):
    out = mlb_baserunning_value(plays.to_pandas(), return_as_pandas=True)
    assert out["baserunning_runs"].tolist() == mlb_baserunning_value(plays)["baserunning_runs"].to_list()
