"""nfl_special_teams_phase on the 2024 NFL regular season (tests/fixtures/nfl_producer_twins/nfl_model_pbp_2024.parquet)."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.nfl.model_vars import ERA_SEASON_CUTS
from sportsdataverse.nfl.nfl_fourth_down import fg_make_probability
from sportsdataverse.nfl.nfl_special_teams_phase import _FG_KAPPA, _K_PHASE, _make_prob, nfl_special_teams_phase

PLAYS = Path(__file__).parent.parent / "fixtures" / "nfl_producer_twins" / "nfl_model_pbp_2024.parquet"
PHASES = ("punt", "kickoff", "punt_return", "kick_return")

# Written out again from the nflverse columns, independent of the module: the college margin thresholds by quarter
# and each phase's rows, rated team and sign. nflverse puts the RECEIVING team in posteam on a kickoff and the
# kicking team in posteam on a punt.
_GARBAGE = {1: 43, 2: 37, 3: 27, 4: 21}
_ROWS = {
    "punt": ("punt", "posteam", 1.0),
    "punt_return": ("punt", "defteam", -1.0),
    "kickoff": ("kickoff", "defteam", -1.0),
    "kick_return": ("kickoff", "posteam", 1.0),
}


@pytest.fixture(scope="module")
def plays() -> pl.DataFrame:
    return pl.read_parquet(PLAYS).filter(pl.col("season_type") == "REG")


@pytest.fixture(scope="module")
def board(plays: pl.DataFrame) -> pl.DataFrame:
    return nfl_special_teams_phase(plays)


@pytest.fixture(scope="module")
def kept(plays: pl.DataFrame) -> pl.DataFrame:
    limit = pl.col("qtr").clip(upper_bound=4).replace_strict(_GARBAGE, return_dtype=pl.Int64)
    return plays.filter(pl.col("epa").is_not_null() & ~(pl.col("score_differential").abs() > limit).fill_null(False))


def test_fixture_has_garbage_time_kicks_to_drop(plays: pl.DataFrame, kept: pl.DataFrame) -> None:
    kicks = pl.col("play_type").is_in(["punt", "kickoff"]) & pl.col("epa").is_not_null()
    assert plays.filter(kicks).height - kept.filter(kicks).height > 50


def test_phase_counts_raw_shrunk_and_per_game(board: pl.DataFrame, kept: pl.DataFrame) -> None:
    assert board.height == 32
    assert board["games"].unique().to_list() == [17]
    for phase, (play_type, team, sign) in _ROWS.items():
        rows = kept.filter(pl.col("play_type") == play_type).select(team_id=team, v=sign * pl.col("epa"))
        m = float(rows["v"].mean())
        k = _K_PHASE[phase]
        exp = (
            rows.group_by("team_id")
            .agg(n=pl.len(), raw=pl.col("v").mean())
            .with_columns(dev=pl.col("n") / (pl.col("n") + k) * (pl.col("raw") - m))
            .select(
                "team_id",
                pl.col("n").alias(f"{phase}_n"),
                pl.col("raw").alias(f"{phase}_epa_raw"),
                (m + pl.col("dev")).alias(f"{phase}_epa_shrunk"),
                (pl.col("dev") * pl.col("n") / 17).alias(f"{phase}_epa_per_game"),
            )
            .sort("team_id")
        )
        assert_frame_equal(board.select(exp.columns).sort("team_id"), exp, check_dtypes=False, abs_tol=1e-12)


def test_the_kickoff_kicker_is_defteam(plays: pl.DataFrame) -> None:
    """The convention the phase rows rest on: on nflverse kickoffs the kicker is on defteam, not posteam."""
    ko = plays.filter((pl.col("play_type") == "kickoff") & pl.col("kicker_player_id").is_not_null())
    fg_team = (
        plays.filter((pl.col("play_type") == "field_goal") & pl.col("kicker_player_id").is_not_null())
        .group_by("kicker_player_id")
        .agg(team=pl.col("posteam").mode().first())
    )
    j = ko.join(fg_team, on="kicker_player_id")
    assert j.height > 1_000
    assert (j["defteam"] == j["team"]).mean() > 0.9
    assert (j["posteam"] == j["team"]).mean() < 0.05


def test_return_phases_mirror_the_kicking_phases(board: pl.DataFrame) -> None:
    for kick, ret in (("punt", "punt_return"), ("kickoff", "kick_return")):
        assert board[f"{kick}_n"].sum() == board[f"{ret}_n"].sum()
        total = (board[f"{kick}_n"] * board[f"{kick}_epa_raw"]).sum()
        assert total == pytest.approx(-(board[f"{ret}_n"] * board[f"{ret}_epa_raw"]).sum(), abs=1e-9)


def test_total_is_the_sum_of_phases_and_ranks_are_highest_first(board: pl.DataFrame) -> None:
    total = board.select(pl.sum_horizontal(pl.col(f"{p}_epa_per_game") for p in PHASES)).to_series()
    assert (board["st_epa_per_game"] - total).abs().max() < 1e-15
    for value, rank in [(f"{p}_epa_shrunk", f"{p}_rank") for p in PHASES] + [("st_epa_per_game", "st_rank")]:
        assert board.sort(rank).row(0, named=True)[value] == board[value].max()


def test_fg_is_the_attempt_weighted_shrunk_kicker_value(board: pl.DataFrame, kept: pl.DataFrame) -> None:
    att = kept.filter((pl.col("play_type") == "field_goal") & pl.col("kicker_player_id").is_not_null())
    # an attempt before fourth down has no fg_make_prob in nfl_model_pbp: the bundled model scores it
    era = np.eye(5)[np.searchsorted(ERA_SEASON_CUTS, att["season"].to_numpy(), side="left").clip(0, 4)]
    outdoors = (att["roof"] == "outdoors").fill_null(False).cast(pl.Float64).to_numpy()
    model = fg_make_probability(att["yardline_100"].cast(pl.Float64).to_numpy(), outdoors, era)
    att = att.with_columns(p=pl.coalesce("fg_make_prob", pl.Series(model)))
    assert att.height > 1000 and att["fg_make_prob"].null_count() > 50 and att["p"].null_count() == 0
    att = att.with_columns(d=(pl.col("field_goal_result") == "made").cast(pl.Float64) - pl.col("p"))
    mu = float(att["d"].mean())
    kickers = att.group_by("kicker_player_id", "posteam").agg(n=pl.len(), raw=pl.col("d").mean())
    kickers = kickers.with_columns(s=mu + pl.col("n") / (pl.col("n") + _FG_KAPPA) * (pl.col("raw") - mu))
    exp = (
        kickers.group_by(team_id="posteam")
        .agg(
            fg_att=pl.col("n").sum(),
            fg_moe_raw=(pl.col("raw") * pl.col("n")).sum() / pl.col("n").sum(),
            fg_moe_shrunk=(pl.col("s") * pl.col("n")).sum() / pl.col("n").sum(),
        )
        .sort("team_id")
    )
    assert_frame_equal(board.select(exp.columns).sort("team_id"), exp, check_dtypes=False, abs_tol=1e-12)


def test_the_fill_reproduces_every_fourth_down_probability(plays: pl.DataFrame) -> None:
    """Blank the fourth-down fg_make_prob nfl_model_pbp scored: the fill gives each one back exactly."""
    fourth = plays.filter((pl.col("play_type") == "field_goal") & pl.col("fg_make_prob").is_not_null())
    assert fourth.height > 900
    blanked = fourth.with_columns(fg_make_prob=pl.lit(None, dtype=pl.Float64))
    assert float((_make_prob(blanked) - fourth["fg_make_prob"]).abs().max()) < 1e-12


def test_the_fill_reads_a_null_roof_as_not_outdoors(plays: pl.DataFrame) -> None:
    """nfl_fourth_down._prepare encodes fg_roof as roof == "outdoors", so a null roof scores as a dome does."""
    row = plays.filter((pl.col("play_type") == "field_goal") & (pl.col("roof") == "outdoors")).head(1)
    row = row.with_columns(fg_make_prob=pl.lit(None, dtype=pl.Float64))
    dtype = row.schema["roof"]
    null_roof = _make_prob(row.with_columns(roof=pl.lit(None).cast(dtype)))[0]
    dome = _make_prob(row.with_columns(roof=pl.lit("dome").cast(dtype)))[0]
    assert null_roof == dome != _make_prob(row)[0]


def test_an_unloadable_model_warns_and_leaves_the_attempt_unrated(
    plays: pl.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sportsdataverse.nfl.nfl_fourth_down as fourth_down

    monkeypatch.setattr(fourth_down, "fg_make_probability", lambda *_: None)
    early = plays.filter((pl.col("play_type") == "field_goal") & pl.col("fg_make_prob").is_null())
    with pytest.warns(UserWarning, match="field-goal model did not load"):
        out = _make_prob(early)
    assert early.height > 50 and out.null_count() == early.height


def test_a_kick_with_no_team_is_nobodys_opportunity(plays: pl.DataFrame, board: pl.DataFrame) -> None:
    """A punt with null posteam and defteam (2011_13_DET_NO has one) adds no null-team row and moves no rank."""
    punt = plays.filter(pl.col("play_type") == "punt").head(1).with_columns(posteam=None, defteam=None)
    out = nfl_special_teams_phase(pl.concat([plays, punt]))
    assert out["team_id"].null_count() == 0
    assert_frame_equal(out, board)


def test_missing_column_raises(plays: pl.DataFrame) -> None:
    with pytest.raises(KeyError, match="kicker_player_id"):
        nfl_special_teams_phase(plays.drop("kicker_player_id"))


def test_pandas_matches_polars(plays: pl.DataFrame, board: pl.DataFrame) -> None:
    out = nfl_special_teams_phase(plays.to_pandas(), return_as_pandas=True)
    assert_frame_equal(pl.from_pandas(out), board, check_dtypes=False)
