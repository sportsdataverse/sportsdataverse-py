"""WE/WPA/LI oracle gate vs statsapi win-probability + the WPA-sum identity.

Corpus: tests/fixtures/mlb_game_state/pbp_corpus.parquet includes game 7746
(2001-06-21), a game already inside the 1999-2002 RE24-era capture windows,
so this test can compare against tests/fixtures/mlb_game_state/winprob_game.
parquet (statsapi's own homeTeamWinProbability / leverageIndex for that same
game) on an era-matched basis. An earlier draft reused a modern 2024 game for
convenience, but applying a 1999-2002-built WE table to a 2024 game showed a
real, reproducible cross-era gap (several mid-game states off by ~0.09-0.13),
not a model bug -- see tests/fixtures/mlb_game_state/README.md.

Gate (never lower to pass -- debug the model):
  - corr(home_win_exp, statsapi home_team_win_probability) >= 0.95
    (observed 0.999); see the START-OF-PA alignment note below
  - each PA's own WPA against statsapi's ``home_team_win_probability_added`` at the
    SAME index: corr >= 0.98 (observed 0.991), worst PA within 0.05 (observed 0.040)
  - per-game |sum(home_wpa) - (+-0.5)| <= 0.02 (WPA-sum identity; 0 for a tie), over the
    games with recorded play-by-play (statsapi ships a handful of historical
    games -- verified live, not a capture artifact -- with an empty
    ``allPlays`` array; see the join-count floor below)

START-OF-PA alignment: ``home_win_exp`` is P(home win | state BEFORE the play)
-- genuinely pre-play (``pbp_base_out_states`` shifts the statsapi post-play
score back one PA so score_diff is start-of-PA, matching base/outs). statsapi's
``homeTeamWinProbability`` at ``atBatIndex=i`` is instead measured AFTER at-bat i
resolves (verified on this fixture: at idx=1 the WP had already dropped to 42.4
once the away run scored, while the correct pre-play score there is 0-0). So the
semantically-aligned comparison is statsapi[i] vs our state[i+1] -- the
end-of-PA_i state equals the start-of-PA_{i+1} state.

Second oracle, Baseball Savant: ``wpa_savant_games.parquet`` holds 60 games of 2024 and 2026 (the ones
with the most impossible values of the old release, and the ones with Savant's own largest swings) with
Savant's win expectancy per PA. Until December 2026 each WPA sat on the PA after the one that made it and came
from a one-season table of observed wins; on these games' released values that scored r = 0.00 with Savant.
"""

import numpy as np
import polars as pl

from sportsdataverse.mlb import _win_expectancy_model as model
from sportsdataverse.mlb.mlb_game_state_constants import spearman_corr
import pytest

from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states
from sportsdataverse.mlb.mlb_win_expectancy import build_we_table, mlb_win_expectancy, mlb_win_probability_added

FIXTURE_DIR = "tests/fixtures/mlb_game_state"
WE_GAME_ID = "7746"


def test_we_matches_statsapi_concurrent_validity():
    pbp = pl.read_parquet(f"{FIXTURE_DIR}/pbp_corpus.parquet")
    results = pl.read_parquet(f"{FIXTURE_DIR}/results_corpus.parquet")
    oracle = pl.read_parquet(f"{FIXTURE_DIR}/winprob_game.parquet")

    we = mlb_win_expectancy(pbp, results)
    one = we.filter(pl.col("game_id") == WE_GAME_ID)
    assert one.height > 0, f"game {WE_GAME_ID} missing from pbp_corpus -- capture regression"

    # statsapi WP is post-play; our home_win_exp is start-of-PA. Align them by
    # comparing statsapi[i] to our state[i+1] (post-play_i == pre-play_{i+1}).
    aligned = one.with_columns((pl.col("at_bat_index") - 1).alias("at_bat_index"))
    assert aligned.schema["at_bat_index"] == oracle.schema["at_bat_index"]
    j = aligned.join(oracle, on="at_bat_index", how="inner")
    assert j.height >= 60, f"joined only {j.height} plays (expected >= 60 for a full 9-inning game)"

    corr = spearman_corr(
        j["home_win_exp"].to_numpy(),
        j["home_team_win_probability"].to_numpy() / 100.0,
    )
    assert corr >= 0.95, f"corr(home_win_exp, statsapi WP) = {corr:.4f} (floor 0.95)"


def test_each_wpa_sits_on_the_pa_that_made_it_as_in_statsapi():
    pbp = pl.read_parquet(f"{FIXTURE_DIR}/pbp_corpus.parquet")
    results = pl.read_parquet(f"{FIXTURE_DIR}/results_corpus.parquet")
    oracle = pl.read_parquet(f"{FIXTURE_DIR}/winprob_game.parquet")
    wpa = mlb_win_probability_added(mlb_win_expectancy(pbp, results)).filter(pl.col("game_id") == WE_GAME_ID)
    j = wpa.join(oracle, on="at_bat_index", how="inner")
    assert j.height == oracle.height == 81
    theirs = pl.col("home_team_win_probability_added") / 100.0
    assert j.select(pl.corr("wpa", theirs)).item() >= 0.98
    assert j.select((pl.col("wpa") - theirs).abs().max()).item() <= 0.05


def _savant_games() -> pl.DataFrame:
    pbp = pl.read_parquet(f"{FIXTURE_DIR}/wpa_savant_games.parquet")
    results = pbp.group_by("game_id").agg(
        pl.col("result_home_score").last().alias("home_score"), pl.col("result_away_score").last().alias("away_score")
    )
    we = mlb_win_expectancy(pbp, results)
    wpa = mlb_win_probability_added(we)
    return pbp.join(
        we.join(wpa, on=["game_id", "at_bat_index"]),
        left_on=["game_id", "about_at_bat_index"],
        right_on=["game_id", "at_bat_index"],
        how="inner",
    )


def test_win_expectancy_and_wpa_match_savant_per_pa():
    j = _savant_games()
    assert j.height == 4691 and j["game_id"].n_unique() == 60
    we_gap = (j["home_win_exp"] - j["savant_home_win_exp"]).abs()
    wpa_gap = (j["wpa"] - j["savant_wpa"]).abs()
    assert j.select(pl.corr("wpa", "savant_wpa")).item() >= 0.995  # observed 0.9995
    assert we_gap.mean() <= 0.003 and wpa_gap.mean() <= 0.002  # observed 0.0011 and 0.0007
    assert we_gap.max() <= 0.10 and wpa_gap.max() <= 0.10  # observed 0.071 and 0.088


def test_every_swing_over_half_a_win_is_a_real_one():
    j = _savant_games()
    big = j.filter(pl.col("wpa").abs() > 0.5)
    assert big.height == j.filter(pl.col("savant_wpa").abs() > 0.5).height == 59
    assert big["savant_wpa"].abs().min() > 0.5  # observed 0.513
    # a swing that size is a hit that wins or turns the game, never an out
    assert set(big["event"].unique()) == {"Home Run", "Triple", "Double", "Single"}


def test_every_game_starts_even():
    pbp = pl.read_parquet(f"{FIXTURE_DIR}/pbp_corpus.parquet")
    we = mlb_win_expectancy(pbp, pl.read_parquet(f"{FIXTURE_DIR}/results_corpus.parquet"))
    first = we.sort("game_id", "at_bat_index").group_by("game_id").first()
    assert (first["home_win_exp"] - 0.5).abs().max() < 1e-9


def test_a_tied_final_is_worth_half_a_win():
    pbp = pl.read_parquet(f"{FIXTURE_DIR}/pbp_corpus.parquet").filter(pl.col("game_id") == "3930")
    we = mlb_win_expectancy(pbp, pl.read_parquet(f"{FIXTURE_DIR}/results_corpus.parquet")).sort("at_bat_index")
    assert we["home_win_exp"][-1] == 0.5


def test_a_seven_inning_game_is_scored_to_the_seventh():
    # a home lead entering the top of the last inning is worth more than the same lead with two to play
    pbp = pl.read_parquet(f"{FIXTURE_DIR}/wpa_savant_games.parquet")
    results = pbp.group_by("game_id").agg(
        pl.col("result_home_score").last().alias("home_score"), pl.col("result_away_score").last().alias("away_score")
    )
    nine = mlb_win_expectancy(pbp, results)
    same = mlb_win_expectancy(pbp, results.with_columns(pl.lit(None, dtype=pl.Int64).alias("scheduled_innings")))
    assert same.equals(nine)
    seven = mlb_win_expectancy(pbp, results.with_columns(pl.lit(7).alias("scheduled_innings")))
    leads = (
        pbp_base_out_states(pbp)
        .filter((pl.col("inning") == 7) & (pl.col("half") == "top") & (pl.col("score_diff") > 0))
        .filter((pl.col("base_state") == "___") & (pl.col("outs_start") == 0))
        .join(nine, on=["game_id", "at_bat_index"])
        .join(seven, on=["game_id", "at_bat_index"], suffix="_7")
    )
    assert leads.height >= 20
    assert (leads["home_win_exp_7"] > leads["home_win_exp"]).all()


def test_an_automatic_runner_moves_only_extra_innings():
    # 718735 went to the 10th; its runner on 2nd makes the bottom half worth more to the home team
    pbp = pl.read_parquet(f"{FIXTURE_DIR}/pbp_extra_innings_2023.parquet").filter(pl.col("game_id") == "718735")
    none = pl.DataFrame(schema={"game_id": pl.Utf8, "home_score": pl.Int64, "away_score": pl.Int64})
    with_runner = mlb_win_expectancy(pbp, none)
    without = mlb_win_expectancy(pbp.drop("runners", "matchup_batter_id"), none)
    states = pbp_base_out_states(pbp).select("game_id", "at_bat_index", "inning")
    j = with_runner.join(without, on=["game_id", "at_bat_index"], suffix="_no").join(
        states, on=["game_id", "at_bat_index"]
    )
    gap = (pl.col("home_win_exp") - pl.col("home_win_exp_no")).abs()
    assert j.filter(pl.col("inning") <= 9).select(gap.max()).item() < 1e-3
    assert j.filter(pl.col("inning") > 9).select(gap.max()).item() > 0.05


def test_prior_weight_must_be_positive():
    pbp = pl.read_parquet(f"{FIXTURE_DIR}/pbp_extra_innings_2023.parquet")
    results = pl.DataFrame({"game_id": ["718735"], "home_score": [1], "away_score": [0]})
    with pytest.raises(ValueError, match="prior_weight"):
        mlb_win_expectancy(pbp, results, prior_weight=0)


def test_wpa_sum_identity_per_game():
    pbp = pl.read_parquet(f"{FIXTURE_DIR}/pbp_corpus.parquet")
    results = pl.read_parquet(f"{FIXTURE_DIR}/results_corpus.parquet")

    we = mlb_win_expectancy(pbp, results)
    wpa = mlb_win_probability_added(we)
    per_game = wpa.group_by("game_id").agg(pl.col("wpa").sum().alias("s"))
    # home win +0.5, home loss -0.5, a game called tied (3930, 2000-04-03, 3-3 after six) 0
    won = results.select(
        "game_id",
        ((pl.col("home_score").cast(pl.Int64) - pl.col("away_score").cast(pl.Int64)).sign() / 2).alias("target"),
    )
    assert per_game.schema["game_id"] == won.schema["game_id"]
    chk = per_game.join(won, on="game_id", how="inner")
    # 27/4726 games in this corpus have a verified-live-empty statsapi
    # playByPlay (allPlays == []) -- a real historical data gap, not a
    # capture-retry artifact (re-fetched directly and confirmed empty).
    # Floor set from that observed count with a little headroom.
    assert chk.height >= results.height - 35, f"only {chk.height}/{results.height} games matched on join"

    max_gap = (chk["s"] - chk["target"]).abs().max()
    assert max_gap <= 0.02, f"max |sum(wpa) - target| = {max_gap:.4f} (floor 0.02)"


def test_a_game_listed_twice_in_the_results_counts_once():
    # results_corpus lists 5028 and 6146 twice (suspended games on two schedule dates): each PA counts once.
    pbp = pl.read_parquet(f"{FIXTURE_DIR}/pbp_corpus.parquet")
    results = pl.read_parquet(f"{FIXTURE_DIR}/results_corpus.parquet")
    assert sorted(results.filter(pl.col("game_id").is_duplicated())["game_id"].unique()) == ["5028", "6146"]
    states = pbp_base_out_states(pbp)
    matched = states.join(results.select(pl.col("game_id").unique()), on="game_id", how="semi")
    assert build_we_table(states, results)["n"].sum() == matched.height
    we = mlb_win_expectancy(pbp, results)
    assert not we.select("game_id", "at_bat_index").is_duplicated().any()


def test_conflicting_results_for_one_game_raise():
    pbp = pl.read_parquet(f"{FIXTURE_DIR}/pbp_corpus.parquet").filter(pl.col("game_id") == "5028")
    results = pl.read_parquet(f"{FIXTURE_DIR}/results_corpus.parquet").filter(pl.col("game_id") == "5028")
    bad = pl.concat([results.head(1), results.head(1).with_columns(pl.col("home_score") + 1)])
    with pytest.raises(ValueError, match="5028"):
        mlb_win_expectancy(pbp, bad)


def test_postseason_extra_innings_match_savant_without_the_automatic_runner():
    """Postseason extra innings open with the bases empty, in years whose regular-season ones do not."""
    pbp = pl.read_parquet(f"{FIXTURE_DIR}/pbp_postseason_extras_2024_2025.parquet")
    states = pbp_base_out_states(pbp)
    opens = states.filter(pl.col("at_bat_index") == pl.col("at_bat_index").min().over("game_id", "inning", "half"))
    assert opens.filter(pl.col("inning") > 9).height == 20  # 813032 went 18 innings
    assert opens["base_state"].unique().to_list() == ["___"]

    results = (
        pbp.sort("game_id", "at_bat_index")
        .group_by("game_id", maintain_order=True)
        .agg(
            pl.col("result_home_score").last().alias("home_score"),
            pl.col("result_away_score").last().alias("away_score"),
        )
    )
    wpa = mlb_win_probability_added(mlb_win_expectancy(pbp, results)).join(pbp, on=["game_id", "at_bat_index"])
    assert wpa.height == pbp.height == 236
    extra = wpa.filter(pl.col("about_inning") > 9)
    gap = (extra["wpa"] - extra["savant_delta_home_win_exp"]).abs()
    assert (gap.len(), gap.null_count()) == (83, 0)
    # observed 0.0007 on average and 0.0025 at most; valued with the automatic runner, 0.040 and 0.226
    assert gap.mean() < 0.001
    assert gap.max() < 0.004


def test_unknown_states_never_index_the_last_row_of_the_grid():
    pbp = pl.read_parquet(f"{FIXTURE_DIR}/wpa_savant_games.parquet")
    states = pbp_base_out_states(pbp).with_columns(pl.lit(9).alias("scheduled_innings"))
    indices = model.state_index(states)
    assert indices.dtype == np.int64 and set(indices) == set(range(24))
    # Remove the outs for a subset of the real plays. Only those rows lose their prediction.
    missing = states["outs_start"] == 0
    partial = states.with_columns(pl.when(~missing).then(pl.col("outs_start")).alias("outs_start"))
    np.testing.assert_array_equal(model.state_index(partial), np.where(missing.to_numpy(), -1, indices))
    assert model.add_home_win_exp(partial)["home_win_exp"].is_null().equals(missing)

    dist = model.run_distributions(model.run_counts(states), np.array(model._MLB_RUN_COUNTS), model.MLB_PRIOR_WEIGHT)
    grid = model.win_expectancy_grid(dist, 9)
    assert grid.shape == (11, 2, 24, 61) and grid.dtype == np.float64
    assert np.isfinite(grid).all()
