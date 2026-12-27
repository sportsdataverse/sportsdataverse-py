"""The play-text CPOE estimate on a real game in progress, and on a finished one ESPN partly worded itself."""

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nfl import nfl_play_text_cpoe
from sportsdataverse.nfl.ep_wp import _load_model
from sportsdataverse.nfl.nfl_play_text_cpoe import PLAY_TEXT_CP_FEATURES, _attempts, _score
from tools.models.nfl_game_state_completion import own_plays, study

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


@pytest.fixture(scope="module")
def live() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "nfl_play_text_cpoe" / "live_401873147.parquet")


def test_a_live_game_gets_an_estimate_for_every_passer(live):
    out = nfl_play_text_cpoe(live).sort("pos_team")
    assert out.schema == {
        "pos_team": pl.Int64,
        "passer_player_name": pl.String,
        "Att": pl.Int64,
        "CPOE_att": pl.Int64,
        "xComp": pl.Float64,
        "xCompPct": pl.Float64,
        "CPOE": pl.Float64,
    }
    # ESPN's own line at that moment: Cousins 22 of 28, Daniels 13 of 19
    assert out.select("pos_team", "passer_player_name", "Att", "CPOE_att").rows() == [
        (16, "K.Cousins", 28, 28),
        (28, "J.Daniels", 19, 19),
    ]
    assert out["CPOE"].to_list() == pytest.approx([22 / 28 - 0.650787, 13 / 19 - 0.712079], abs=1e-5)
    assert (out["xComp"] / out["CPOE_att"]).to_list() == pytest.approx(out["xCompPct"].to_list())


def test_the_feed_had_no_air_yards_on_the_misses(live):
    """Why the estimate exists: ``cp`` is there for completions only."""
    throws = live.filter(pl.col("pass_attempt"))
    assert throws.filter(~pl.col("completion"))["cp"].null_count() == throws.filter(~pl.col("completion")).height > 0


def test_the_package_scores_what_the_study_tested(live):
    """The same plays through the study's own code give the same chances."""
    contender = next(c for c in study.PARTS["play_text"].contenders if c.name == "words_and_hit")
    model = _load_model("play_text_cp_model.ubj")
    assert model.feature_names == list(contender.features) == PLAY_TEXT_CP_FEATURES
    theirs = model.predict(study.matrix(own_plays.our_passes(live), contender.features))
    ours = _score(_attempts(live))["_cp"].to_numpy()
    assert len(ours) == 47
    np.testing.assert_allclose(np.sort(ours), np.sort(theirs), atol=1e-6)


def test_a_throw_without_a_length_is_left_out(live):
    """ESPN's own wording of a touchdown names no length; it must not read as an unlikely catch."""
    first = live.with_row_index().filter(pl.col("pass_attempt") & (pl.col("pos_team") == 16))["index"][0]
    changed = live.with_row_index().with_columns(
        pl.when(pl.col("index") != first).then("pass_length").alias("pass_length"),
        pl.when(pl.col("index") != first).then("pass_location").alias("pass_location"),
    )
    cousins = nfl_play_text_cpoe(changed).row(by_predicate=pl.col("pos_team") == 16, named=True)
    assert (cousins["Att"], cousins["CPOE_att"]) == (28, 27)
    assert cousins["xComp"] < nfl_play_text_cpoe(live).row(by_predicate=pl.col("pos_team") == 16, named=True)["xComp"]


def test_no_estimate_without_enough_described_throws(live):
    """Before week 8 of 2008 ESPN's text had no lengths at all."""
    none = nfl_play_text_cpoe(live.with_columns(pass_length=pl.lit(None, dtype=pl.String)))
    assert none["Att"].to_list() == nfl_play_text_cpoe(live)["Att"].to_list()
    assert none["CPOE_att"].to_list() == [0, 0]
    assert none.select("xComp", "xCompPct", "CPOE").null_count().row(0) == (2, 2, 2)


def test_a_spike_counts_as_an_attempt_only(live):
    index = live.with_row_index().filter(pl.col("pass_attempt") & ~pl.col("completion"))["index"][0]
    spiked = live.with_row_index().with_columns(
        qb_spike=pl.when(pl.col("index") == index).then(1).otherwise("qb_spike").cast(pl.Int8)
    )
    out = nfl_play_text_cpoe(spiked)
    assert (out["Att"].sum(), out["CPOE_att"].sum()) == (47, 46)


def test_no_plays_yet_and_missing_columns(live):
    assert nfl_play_text_cpoe(live.clear()).is_empty()
    with pytest.raises(ValueError, match="pass_length"):
        nfl_play_text_cpoe(live.drop("pass_length"))
    assert list(nfl_play_text_cpoe(live, return_as_pandas=True)["Att"]) == nfl_play_text_cpoe(live)["Att"].to_list()
