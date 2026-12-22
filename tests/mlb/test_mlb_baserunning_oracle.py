"""Baserunning-value oracle vs Savant's real 2024 leaderboard, plus the sprint-speed board it can take.

Corpus: ``tests/fixtures/mlb_fielding/baserunning_plays_2024.parquet``, the plays of the full 2024 regular
season on which a runner could take an extra base, vs ``lb_baserunning_rv_2024.parquet`` (full season too).

The oracle column is ``runner_runs_xb``, Savant's runs from extra bases. ``runner_runs_tot`` adds stolen
bases, which this model does not value. The model was picked on 2021-2023 and scored once on 2024
(``tools/models/mlb_fielding/baserunning_baseline.py``).

Until 2026-12-22 this file could only check the wiring: the Pearson was 0.10 with the total and 0.19 with
the extra bases, over a full season. The reader took a runner stranded by the third out for one who
scored, counted ground balls as chances to tag up and a runner thrown out as one who made it, and the
value took each runner's own speed out, which Savant does not do.
"""

import polars as pl
import pytest

from sportsdataverse.mlb.mlb_baserunning import mlb_baserunning_value

FIXTURE_DIR = "tests/fixtures/mlb_fielding"
PLAYS = f"{FIXTURE_DIR}/baserunning_plays_2024.parquet"


def _against_savant(mine: pl.DataFrame, column: str) -> "tuple[float, int]":
    savant = pl.read_parquet(f"{FIXTURE_DIR}/lb_baserunning_rv_2024.parquet").select(
        pl.col("player_id").cast(pl.Int64).cast(pl.Utf8).alias("runner_id"), column
    )
    assert savant.schema["runner_id"] == mine.schema["runner_id"] == pl.Utf8
    both = mine.join(savant, on="runner_id", how="inner")
    return both.select(pl.corr("baserunning_runs", column)).item(), both.height


def test_baserunning_tracks_savants_extra_base_runs():
    """Observed 2026-12-22 on 2024, held out: Pearson 0.755 over all 180 runners of the board.

    The floor sits under the lowest season seen (2023, 0.731; 2021 0.760, 2022 0.803). The reader and value
    before this one gave 0.187.
    """
    r, n = _against_savant(mlb_baserunning_value(pl.read_parquet(PLAYS)), "runner_runs_xb")
    assert n == 180
    assert r >= 0.70


def test_a_speed_baseline_takes_speed_out():
    """With the sprint-speed board a runner is compared with runners as fast as he is.

    Observed 2026-12-22, runners with 30 or more opportunities: value per opportunity correlates -0.015 with
    sprint speed, against 0.489 without the board. It tracks Savant, whose runs reward speed, at 0.393 only.
    """
    pitches = pl.read_parquet(PLAYS)
    board = pl.read_parquet(f"{FIXTURE_DIR}/lb_sprint_speed_2024.parquet")
    speed = board.select(pl.col("player_id").alias("runner_id"), "sprint_speed")

    def with_speed(value: pl.DataFrame) -> float:
        rate = value.filter(pl.col("opportunities") >= 30).with_columns(
            (pl.col("baserunning_runs") / pl.col("opportunities")).alias("rate")
        )
        return rate.join(speed, on="runner_id").select(pl.corr("rate", "sprint_speed")).item()

    average, own = mlb_baserunning_value(pitches), mlb_baserunning_value(pitches, board)
    assert with_speed(average) >= 0.45
    assert abs(with_speed(own)) <= 0.05
    assert _against_savant(own, "runner_runs_xb")[0] < _against_savant(average, "runner_runs_xb")[0]


def test_baserunning_takes_the_leaderboard_frame_as_returned():
    """The documented input is the sprint-speed leaderboard itself, keyed by ``player_id``.

    Before the fix this raised ColumnNotFoundError (runner_id). The leaderboard as captured (text
    ``player_id``), as the wrapper returns it (Int64) and with a hand-built ``runner_id`` must give the
    same answer.
    """
    pitches = pl.read_parquet(PLAYS)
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
    pitches = pl.read_parquet(PLAYS)
    board = pl.read_parquet(f"{FIXTURE_DIR}/lb_sprint_speed_2024.parquet")
    with pytest.raises(ValueError, match="ids must be integers or text"):
        mlb_baserunning_value(pitches, board.with_columns(pl.col("player_id").cast(pl.Float64)))


def test_baserunning_normalizes_text_ids_and_guards_the_board():
    """A padded or spaced text id must still meet the pitches' runner id; duplicates raise, no match warns."""
    pitches = pl.read_parquet(PLAYS)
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
    from sportsdataverse.mlb.mlb_baserunning import RUN_VALUES, advancement_opportunities

    pitches = pl.read_parquet(PLAYS)
    with pytest.warns(UserWarning, match="flat 0.5.*MiLB"):
        out = mlb_baserunning_value(pitches, pl.DataFrame())
    opps = advancement_opportunities(pitches)
    expected = opps.group_by("runner_id").agg((pl.col("took_extra") - 0.5).sum().alias("want"))
    both = out.join(expected, on="runner_id", how="left")
    assert out.height == opps["runner_id"].n_unique() > 0 and out["opportunities"].sum() == opps.height
    assert both["extra_bases_above_expected"].to_list() == both["want"].to_list()
    assert both["baserunning_runs"].to_list() == pytest.approx(
        (both["want"] * RUN_VALUES["extra_base"] + both["outs_on_bases"] * RUN_VALUES["cs"]).to_list()
    )


def test_baserunning_does_not_warn_when_the_board_matches():
    import warnings

    pitches = pl.read_parquet(PLAYS)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        mlb_baserunning_value(pitches, pl.read_parquet(f"{FIXTURE_DIR}/lb_sprint_speed_2024.parquet"))


def test_baserunning_output_is_sorted_with_a_runner_id_tiebreak():
    pitches = pl.read_parquet(PLAYS)
    out = mlb_baserunning_value(pitches, pl.read_parquet(f"{FIXTURE_DIR}/lb_sprint_speed_2024.parquet"))
    assert out.equals(out.sort(["baserunning_runs", "runner_id"], descending=[True, False]))


def test_baserunning_board_edge_cases():
    """Round-2 review: null ids, fractional Decimal ids and a pandas board."""
    pitches = pl.read_parquet(PLAYS)
    board = pl.read_parquet(f"{FIXTURE_DIR}/lb_sprint_speed_2024.parquet")
    expected = mlb_baserunning_value(pitches, board)
    with_nulls = pl.concat([board, board.head(2).with_columns(pl.lit(None, dtype=pl.String).alias("player_id"))])
    assert mlb_baserunning_value(pitches, with_nulls).equals(expected)  # null ids dropped, not "duplicates"
    with pytest.raises(ValueError, match="ids must be integers or text"):
        mlb_baserunning_value(pitches, board.with_columns(pl.col("player_id").cast(pl.Int64).cast(pl.Decimal(12, 1))))
    assert mlb_baserunning_value(pitches, board.to_pandas()).equals(expected)
