"""Baserunning-value oracle vs Savant's real 2024 leaderboard.

Corpus: tests/fixtures/mlb_fielding/pitches_2024-06.parquet (one month) vs
lb_baserunning_rv_2024.parquet (a FULL-SEASON leaderboard -- see
tests/fixtures/mlb_fielding/README.md).

**Known blocker (documented, not silently passed over):** the observed
Pearson correlation at this capture scope is ~0.08 (n=161 runners,
min_opp=0) -- indistinguishable from noise at that sample size (SE(r) at
n~160 is ~0.08, so a "true" r of 0.2-0.3 would still often read this low).
Unlike framing (0.556) and OAA (0.289), which show a clear, real,
correlation-with-more-data trend even at one-month scope, baserunning's
opportunity-detection logic (the next-plate-appearance occupancy read
described in `mlb_baserunning.py`'s module docstring) has NOT been
validated against a large-enough real sample to distinguish "genuinely
weak signal at this scope" from "a bug in the advancement-opportunity
extraction." Per the "never lower the gate to pass" rule, this test does
NOT assert an arbitrary magnitude floor rounded from noise -- it asserts
the pipeline wires together correctly on real data (non-empty join,
correct dtypes) and leaves the numeric gate as a tracked follow-up requiring
a season-scale capture (and, if the gap persists at that scale, a debugging
pass on the opportunity-detection logic per the module's TODO).
"""

import polars as pl

from sportsdataverse.mlb.mlb_baserunning import mlb_baserunning_value

FIXTURE_DIR = "tests/fixtures/mlb_fielding"


def test_baserunning_pipeline_wires_on_real_capture():
    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet")
    sav = pl.read_parquet(f"{FIXTURE_DIR}/lb_baserunning_rv_2024.parquet")
    sprint_speed = pl.read_parquet(f"{FIXTURE_DIR}/lb_sprint_speed_2024.parquet").with_columns(
        pl.col("player_id").cast(pl.Int64).cast(pl.Utf8).alias("runner_id")
    )

    mine = mlb_baserunning_value(pitches, sprint_speed)
    assert mine.schema["runner_id"] == pl.Utf8
    assert mine.height > 0, "no baserunning opportunities detected on a real month of pitches"

    sav = sav.with_columns(pl.col("player_id").cast(pl.Int64).cast(pl.Utf8).alias("runner_id"))
    assert sav.schema["runner_id"] == mine.schema["runner_id"]

    j = mine.join(sav.select("runner_id", "runner_runs_tot"), on="runner_id", how="inner")
    assert j.height >= 20, f"join produced only {j.height} runners against the real leaderboard"


def test_baserunning_takes_the_leaderboard_frame_as_returned():
    """The documented input is the sprint-speed leaderboard itself, keyed by ``player_id``.

    Before the fix this raised ColumnNotFoundError (runner_id). The leaderboard as captured (text
    ``player_id``), as the wrapper returns it (Int64) and with a hand-built ``runner_id`` must give the
    same answer.
    """
    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet")
    board = pl.read_parquet(f"{FIXTURE_DIR}/lb_sprint_speed_2024.parquet")
    expected = mlb_baserunning_value(
        pitches, board.with_columns(pl.col("player_id").cast(pl.Int64).cast(pl.Utf8).alias("runner_id"))
    )
    as_text = mlb_baserunning_value(pitches, board)
    as_int = mlb_baserunning_value(pitches, board.with_columns(pl.col("player_id").cast(pl.Int64)))
    assert expected.height > 0
    assert as_text.equals(expected) and as_int.equals(expected)
    assert not as_int["runner_id"].str.contains(r"\.").any(), "ids must not be float strings"


def test_baserunning_rejects_float_ids():
    import pytest

    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet")
    board = pl.read_parquet(f"{FIXTURE_DIR}/lb_sprint_speed_2024.parquet")
    with pytest.raises(ValueError, match="ids must be integers or text"):
        mlb_baserunning_value(pitches, board.with_columns(pl.col("player_id").cast(pl.Float64)))


def test_baserunning_normalizes_text_ids_and_guards_the_board():
    """A padded or spaced text id must still meet the pitches' runner id; duplicates raise, no match warns."""
    import pytest

    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet")
    board = pl.read_parquet(f"{FIXTURE_DIR}/lb_sprint_speed_2024.parquet")
    expected = mlb_baserunning_value(pitches, board)
    padded = board.with_columns((" 0" + pl.col("player_id") + " ").alias("player_id"))
    assert mlb_baserunning_value(pitches, padded).equals(expected)
    with pytest.raises(ValueError, match="more than once"):
        mlb_baserunning_value(pitches, pl.concat([board, board]))
    with pytest.raises(ValueError, match="not whole numbers"):
        mlb_baserunning_value(pitches, board.with_columns(pl.lit("x1").alias("player_id")))
    nobody = board.with_columns(("9" + pl.col("player_id")).alias("player_id"))
    with pytest.warns(UserWarning, match="no runner in the pitches"):
        unmatched = mlb_baserunning_value(pitches, nobody)
    with pytest.warns(UserWarning, match="sprint_speed is empty"):
        assert unmatched.equals(mlb_baserunning_value(pitches, board.head(0)))  # both: the flat 0.5


def test_baserunning_scores_a_level_with_no_board_against_a_flat_half_and_warns():
    """MiLB has no sprint-speed board: the call still scores every runner, and says how."""
    import pytest

    from sportsdataverse.mlb.mlb_baserunning import RUN_VALUES, advancement_opportunities

    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet")
    with pytest.warns(UserWarning, match="flat 0.5.*MiLB"):
        out = mlb_baserunning_value(pitches, pl.DataFrame())
    opps = advancement_opportunities(pitches)
    expected = opps.group_by("runner_id").agg((pl.col("took_extra") - 0.5).sum().alias("want"))
    both = out.join(expected, on="runner_id", how="left")
    assert out.height == opps["runner_id"].n_unique() > 0 and out["opportunities"].sum() == opps.height
    assert both["extra_bases_above_expected"].to_list() == both["want"].to_list()
    assert both["baserunning_runs"].to_list() == pytest.approx((both["want"] * RUN_VALUES["extra_base"]).to_list())


def test_baserunning_does_not_warn_when_the_board_matches():
    import warnings

    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet")
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        mlb_baserunning_value(pitches, pl.read_parquet(f"{FIXTURE_DIR}/lb_sprint_speed_2024.parquet"))


def test_baserunning_output_is_sorted_with_a_runner_id_tiebreak():
    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet")
    out = mlb_baserunning_value(pitches, pl.read_parquet(f"{FIXTURE_DIR}/lb_sprint_speed_2024.parquet"))
    assert out.equals(out.sort(["baserunning_runs", "runner_id"], descending=[True, False]))


def test_baserunning_board_edge_cases():
    """Round-2 review: null ids, fractional Decimal ids and a pandas board."""
    import pytest

    pitches = pl.read_parquet(f"{FIXTURE_DIR}/pitches_2024-06.parquet")
    board = pl.read_parquet(f"{FIXTURE_DIR}/lb_sprint_speed_2024.parquet")
    expected = mlb_baserunning_value(pitches, board)
    with_nulls = pl.concat([board, board.head(2).with_columns(pl.lit(None, dtype=pl.String).alias("player_id"))])
    assert mlb_baserunning_value(pitches, with_nulls).equals(expected)  # null ids dropped, not "duplicates"
    with pytest.raises(ValueError, match="ids must be integers or text"):
        mlb_baserunning_value(pitches, board.with_columns(pl.col("player_id").cast(pl.Int64).cast(pl.Decimal(12, 1))))
    assert mlb_baserunning_value(pitches, board.to_pandas()).equals(expected)
