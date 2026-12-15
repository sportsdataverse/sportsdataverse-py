"""nfl_adjusted_breakdowns on the 2024 NFL regular season (tests/fixtures/nfl_producer_twins/nfl_model_pbp_2024.parquet)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.cfb import cfb_adjusted_epa
from sportsdataverse.cfb.cfb_adjusted_breakdowns import _kept_plays, _slice_values
from sportsdataverse.nfl.nfl_adjusted_breakdowns import _PUBLISHED, _breakdown_plays, nfl_adjusted_breakdowns
from sportsdataverse.nfl.nfl_adjusted_epa import _nfl_plays

PLAYS = Path(__file__).parent.parent / "fixtures" / "nfl_producer_twins" / "nfl_model_pbp_2024.parquet"

_DOWN, _TOGO = pl.col("down"), pl.col("ydstogo")
_STANDARD = (_DOWN == 1) | ((_DOWN == 2) & (_TOGO < 8)) | (_DOWN.is_in([3, 4]) & (_TOGO < 5))
_PASS, _RUN = pl.col("play_type") == "pass", pl.col("play_type") == "run"
_SUCCESS = (pl.col("epa") > 0).cast(pl.Float64)
_EXPLOSIVE = ((_PASS & (pl.col("epa") >= 2.4)) | (_RUN & (pl.col("epa") >= 1.8))).cast(pl.Float64)
# Each published slice written out again from the nflverse columns, independent of the module's mapping.
_SLICES = {
    "epa_all": (pl.col("epa").is_not_null(), pl.col("epa")),
    "success_all": (pl.col("epa").is_not_null(), _SUCCESS),
    "epa_early_down": (_DOWN.is_in([1, 2]), pl.col("epa")),
    "epa_standard_down": (_STANDARD, pl.col("epa")),
    "epa_first_half": (pl.col("qtr").is_in([1, 2]), pl.col("epa")),
    "epa_pass": (_PASS, pl.col("epa")),
    "success_pass": (_PASS, _SUCCESS),
    "epa_rush": (_RUN, pl.col("epa")),
    "success_rush": (_RUN, _SUCCESS),
    "epa_passing_down": (_DOWN.is_in([2, 3, 4]) & ~_STANDARD, pl.col("epa")),
    "explosive_rate": (pl.col("epa").is_not_null(), _EXPLOSIVE),
    "success_late_down": (_DOWN.is_in([3, 4]), _SUCCESS),
    "epa_q4": (pl.col("qtr") == 4, pl.col("epa")),
}
# the college score-margin garbage-time rule by quarter (overtime as the 4th), written out again
_GARBAGE = {1: 43, 2: 37, 3: 27, 4: 21}


@pytest.fixture(scope="module")
def plays() -> pl.DataFrame:
    return pl.read_parquet(PLAYS).filter(pl.col("season_type") == "REG")


@pytest.fixture(scope="module")
def board(plays: pl.DataFrame) -> pl.DataFrame:
    return nfl_adjusted_breakdowns(plays)


@pytest.fixture(scope="module")
def kept(plays: pl.DataFrame) -> pl.DataFrame:
    limit = pl.col("qtr").clip(upper_bound=4).replace_strict(_GARBAGE, return_dtype=pl.Int64)
    return plays.filter(
        (_PASS | _RUN)
        & _DOWN.is_not_null()
        & pl.col("epa").is_not_null()
        & ~(pl.col("score_differential").abs() > limit).fill_null(False)
    )


def test_fixture_has_garbage_time_and_non_scrimmage_rows_to_drop(plays: pl.DataFrame, kept: pl.DataFrame) -> None:
    scrimmage = plays.filter((_PASS | _RUN) & _DOWN.is_not_null() & pl.col("epa").is_not_null())
    assert plays.height - scrimmage.height > 5_000
    assert scrimmage.height - kept.height > 300


def test_epa_all_is_cfb_adjusted_epa_on_the_same_plays(plays: pl.DataFrame) -> None:
    """The EPA-all slice is the college opponent adjustment's own fit on the mapped plays, team for team."""
    v = _slice_values(_kept_plays(_breakdown_plays(plays)), "epa_all")
    ref = cfb_adjusted_epa(_nfl_plays(plays))
    for side in ("off", "def"):
        s = v.filter(pl.col("side") == side)
        assert s.schema["team_id"] == ref.schema["team_id"]
        assert s.height == ref.height == 32
        gap = s.join(ref, on="team_id").select((pl.col("adj") - pl.col("m") - pl.col(f"adj_{side}_epa")).abs().max())
        assert gap.item() <= 1e-12, side


def test_slices_counts_and_raw_values(board: pl.DataFrame, kept: pl.DataFrame) -> None:
    """Each published slice's n and raw value per team, recomputed from the nflverse columns with its own filters."""
    assert {m for m, _ in _PUBLISHED} == set(_SLICES)
    for metric, (mask, value) in _SLICES.items():
        sl = kept.filter(mask.fill_null(False)).select("posteam", "defteam", y=value.cast(pl.Float64))
        for side, key in (("off", "posteam"), ("def", "defteam")):
            if (metric, side) not in _PUBLISHED:
                continue
            exp = sl.group_by(team_id=key).agg(n=pl.len(), raw=pl.col("y").mean())
            got = board.select("team_id", n=f"{metric}_{side}_n", raw=f"{metric}_{side}_raw")
            j = got.join(exp, on="team_id", how="full", suffix="_exp")
            assert j.height == 32, (metric, side)
            assert (j["n"] == j["n_exp"]).all(), (metric, side)
            assert (j["raw"] - j["raw_exp"]).abs().max() <= 1e-12, (metric, side)


def test_shrunk_is_the_closed_form_toward_the_league_mean(board: pl.DataFrame, kept: pl.DataFrame) -> None:
    for (metric, side), (tier, k) in _PUBLISHED.items():
        assert tier == "raw"
        mask, value = _SLICES[metric]
        m = kept.filter(mask.fill_null(False)).select(value.cast(pl.Float64).mean()).item()
        p = f"{metric}_{side}"
        exp = m + pl.col(f"{p}_n") / (pl.col(f"{p}_n") + k) * (pl.col(f"{p}_raw") - m)
        gap = board.select((pl.col(f"{p}_shrunk") - exp).abs().max()).item()
        assert gap <= 1e-12, p
        assert board[f"{p}_adj"].null_count() == 32, p


def test_columns_ranks_and_ids(board: pl.DataFrame) -> None:
    expected = ["team_id", "pos_team"]
    for metric in dict.fromkeys(m for m, _ in _PUBLISHED):
        for side in ("off", "def"):
            if (metric, side) in _PUBLISHED:
                expected += [f"{metric}_{side}_{c}" for c in ("raw", "adj", "shrunk", "n", "rank")]
    assert board.columns == expected
    assert board.schema["team_id"] == pl.Utf8
    assert (board["team_id"] == board["pos_team"]).all()
    for metric, side in _PUBLISHED:
        p = f"{metric}_{side}"
        best = board.sort(f"{p}_rank").row(0, named=True)[f"{p}_shrunk"]
        assert best == (board[f"{p}_shrunk"].max() if side == "off" else board[f"{p}_shrunk"].min()), p


def test_metrics_argument_and_unpublished_metric(plays: pl.DataFrame) -> None:
    out = nfl_adjusted_breakdowns(plays, metrics=["success_rush", "epa_pass"])
    assert out.columns[2::5] == ["success_rush_off_raw", "success_rush_def_raw", "epa_pass_off_raw"]
    with pytest.raises(ValueError, match="epa_red_zone"):
        nfl_adjusted_breakdowns(plays, metrics=["epa_red_zone"])


def test_missing_column_and_non_nflverse_frame_raise(plays: pl.DataFrame) -> None:
    with pytest.raises(KeyError, match="ydstogo"):
        nfl_adjusted_breakdowns(plays.drop("ydstogo"))
    with pytest.raises(KeyError, match="nflverse"):
        nfl_adjusted_breakdowns(plays.rename({"posteam": "pos_team"}))


def test_pandas_matches_polars(plays: pl.DataFrame, board: pl.DataFrame) -> None:
    out = nfl_adjusted_breakdowns(plays.to_pandas(), return_as_pandas=True)
    assert_frame_equal(pl.from_pandas(out), board, check_dtypes=False)
