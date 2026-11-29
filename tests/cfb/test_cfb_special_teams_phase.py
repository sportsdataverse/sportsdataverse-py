"""cfb_special_teams_phase on a real FBS season (tests/fixtures/cfb_special_teams_phase/fbs_st_plays_2025.parquet)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.cfb.cfb_special_teams_phase import (
    _FG_KAPPA,
    _K_PHASE,
    PHASES,
    _frame,
    _kept,
    _phase_plays,
    cfb_special_teams_phase,
)

PLAYS = Path(__file__).parent.parent / "fixtures" / "cfb_special_teams_phase" / "fbs_st_plays_2025.parquet"

# Written out again from the fixture's own columns, independent of the module: the margin thresholds by period and
# each phase's rows, rated team and sign.
_GARBAGE = {1: 43, 2: 37, 3: 27, 4: 21}
_ROWS = {
    "punt": ("punt", "pos_team_id", 1.0),
    "punt_return": ("punt", "def_pos_team_id", -1.0),
    "kickoff": ("kickoff_play", "def_pos_team_id", -1.0),
    "kick_return": ("kickoff_play", "pos_team_id", 1.0),
}


@pytest.fixture(scope="module")
def plays() -> pl.DataFrame:
    return pl.read_parquet(PLAYS)


@pytest.fixture(scope="module")
def board(plays: pl.DataFrame) -> pl.DataFrame:
    return cfb_special_teams_phase(plays)


@pytest.fixture(scope="module")
def kept(plays: pl.DataFrame) -> pl.DataFrame:
    limit = pl.col("period").clip(upper_bound=4).replace_strict(_GARBAGE, return_dtype=pl.Int64)
    return plays.filter(pl.col("EPA").is_not_null() & ~(pl.col("pos_score_diff_start").abs() > limit)).with_columns(
        pl.col("pos_team_id", "def_pos_team_id").cast(pl.Utf8)
    )


def test_fixture_has_garbage_time_rows_to_drop(plays: pl.DataFrame, kept: pl.DataFrame) -> None:
    assert plays.filter(pl.col("EPA").is_not_null()).height - kept.height > 100


def test_return_touchdowns_credit_the_returning_team() -> None:
    """Real return touchdowns: the return phase gains and the kicking phase loses, so each phase's team and sign are right."""
    returns = ["Kickoff Return Touchdown", "Punt Return Touchdown"]
    tds = pl.read_parquet(PLAYS).filter(pl.col("type.text").is_in(returns))
    assert tds.height > 50
    v = _phase_plays(_kept(_frame(tds))).group_by("phase").agg(lo=pl.col("v").min(), hi=pl.col("v").max())
    sign = {r["phase"]: r for r in v.iter_rows(named=True)}
    assert sign["kick_return"]["lo"] > 0 and sign["punt_return"]["lo"] > 0
    assert sign["kickoff"]["hi"] < 0 and sign["punt"]["hi"] < 0


def test_phase_counts_raw_shrunk_and_per_game(board: pl.DataFrame, kept: pl.DataFrame, plays: pl.DataFrame) -> None:
    games = (
        pl.concat([plays.select(t="pos_team_id", g="game_id"), plays.select(t="def_pos_team_id", g="game_id")])
        .group_by(pl.col("t").cast(pl.Utf8).alias("team_id"))
        .agg(g=pl.col("g").n_unique())
    )
    for phase, (flag, team, sign) in _ROWS.items():
        rows = kept.filter(pl.col(flag) == True).select(team_id=team, v=sign * pl.col("EPA"))  # noqa: E712
        m = float(rows["v"].mean())
        k = _K_PHASE[phase]
        exp = (
            rows.group_by("team_id")
            .agg(n=pl.len(), raw=pl.col("v").mean())
            .join(games, on="team_id")
            .with_columns(dev=pl.col("n") / (pl.col("n") + k) * (pl.col("raw") - m))
            .select(
                "team_id",
                pl.col("n").alias(f"{phase}_n"),
                pl.col("raw").alias(f"{phase}_epa_raw"),
                (m + pl.col("dev")).alias(f"{phase}_epa_shrunk"),
                (pl.col("dev") * pl.col("n") / pl.col("g")).alias(f"{phase}_epa_per_game"),
            )
            .sort("team_id")
        )
        got = board.filter(pl.col(f"{phase}_n").is_not_null()).select(exp.columns).sort("team_id")
        assert_frame_equal(got, exp, check_dtypes=False, abs_tol=1e-12)
    assert board.height == 136


def test_return_phases_mirror_the_kicking_phases(board: pl.DataFrame) -> None:
    for kick, ret in (("punt", "punt_return"), ("kickoff", "kick_return")):
        assert board[f"{kick}_n"].sum() == board[f"{ret}_n"].sum()
        total = (board[f"{kick}_n"] * board[f"{kick}_epa_raw"]).sum()
        assert total == pytest.approx(-(board[f"{ret}_n"] * board[f"{ret}_epa_raw"]).sum(), abs=1e-9)


def test_total_is_the_sum_of_phases_and_ranks_are_highest_first(board: pl.DataFrame) -> None:
    total = board.select(pl.sum_horizontal(pl.col(f"{p}_epa_per_game").fill_null(0.0) for p in PHASES)).to_series()
    assert (board["st_epa_per_game"] - total).abs().max() < 1e-15
    for value, rank in [(f"{p}_epa_shrunk", f"{p}_rank") for p in PHASES] + [("st_epa_per_game", "st_rank")]:
        top = board.sort(rank).row(0, named=True)
        assert top[value] == board[value].max()


def test_fg_is_the_attempt_weighted_shrunk_kicker_value(board: pl.DataFrame, kept: pl.DataFrame) -> None:
    att = kept.filter(
        (pl.col("fg_attempt") == True)
        & pl.col("fg_make_prob").is_not_null()
        & pl.col("fg_kicker_player_id").is_not_null()  # noqa: E712
    ).with_columns(d=pl.col("fg_made").cast(pl.Float64) - pl.col("fg_make_prob"))
    mu = float(att["d"].mean())
    kickers = att.group_by("fg_kicker_player_id", "pos_team_id").agg(n=pl.len(), raw=pl.col("d").mean())
    kickers = kickers.with_columns(s=mu + pl.col("n") / (pl.col("n") + _FG_KAPPA) * (pl.col("raw") - mu))
    exp = (
        kickers.group_by(team_id="pos_team_id")
        .agg(
            fg_att=pl.col("n").sum(),
            fg_moe_raw=(pl.col("raw") * pl.col("n")).sum() / pl.col("n").sum(),
            fg_moe_shrunk=(pl.col("s") * pl.col("n")).sum() / pl.col("n").sum(),
        )
        .sort("team_id")
    )
    got = board.filter(pl.col("fg_att").is_not_null()).select(exp.columns).sort("team_id")
    assert_frame_equal(got, exp, check_dtypes=False, abs_tol=1e-12)


def test_missing_column_raises(plays: pl.DataFrame) -> None:
    with pytest.raises(KeyError, match="fg_make_prob"):
        cfb_special_teams_phase(plays.drop("fg_make_prob"))


def test_no_special_teams_rows_gives_the_documented_columns_empty(plays: pl.DataFrame, board: pl.DataFrame) -> None:
    out = cfb_special_teams_phase(plays.head(0))
    assert out.height == 0
    assert out.schema == board.schema


def test_pandas_matches_polars(plays: pl.DataFrame, board: pl.DataFrame) -> None:
    pd_out = cfb_special_teams_phase(plays.to_pandas(), return_as_pandas=True)
    assert list(pd_out.columns) == board.columns
    assert_frame_equal(pl.from_pandas(pd_out), board, check_dtypes=False)
