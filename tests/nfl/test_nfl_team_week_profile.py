"""nfl_team_week_profile on the 2024 NFL season, regular and postseason (tests/fixtures/nfl_producer_twins/)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.nfl.nfl_team_week_profile import nfl_team_week_profile

PLAYS = Path(__file__).parent.parent / "fixtures" / "nfl_producer_twins" / "nfl_model_pbp_2024.parquet"

# Written out again, independent of the module: scrimmage plays and the neutral-script window.
_SCRIMMAGE = (
    pl.col("play_type").is_in(["pass", "run"])
    & pl.col("epa").is_not_null()
    & pl.col("posteam").is_not_null()
    & pl.col("down").is_not_null()
)
_NEUTRAL = (pl.col("wp") >= 0.2) & (pl.col("wp") <= 0.8) & (pl.col("half_seconds_remaining") > 120)
_EFFICIENCY = ["epa_per_play", "success_rate", "pass_epa", "rush_epa", "explosive_pass_rate", "epa_per_drive"]


@pytest.fixture(scope="module")
def plays() -> pl.DataFrame:
    return pl.read_parquet(PLAYS)


@pytest.fixture(scope="module")
def prof(plays: pl.DataFrame) -> pl.DataFrame:
    return nfl_team_week_profile(plays)


@pytest.fixture(scope="module")
def scrimmage(plays: pl.DataFrame) -> pl.DataFrame:
    return plays.filter(_SCRIMMAGE)


def test_one_row_per_game_team_and_side(prof: pl.DataFrame, plays: pl.DataFrame) -> None:
    assert prof.height == 4 * plays["game_id"].n_unique() == 4 * 285
    assert prof.select("game_id", "team", "side").is_duplicated().sum() == 0
    assert set(prof["season_type"].unique().to_list()) == {"REG", "POST"}


def _expected_game_values(scrimmage: pl.DataFrame, team: str) -> pl.DataFrame:
    """Every metric per game and team, from the plays: a diff for the snap clock, a sort for each drive's start."""
    sc = scrimmage.sort("game_id", "play_id").with_columns(
        secs=(-pl.col("game_seconds_remaining").diff()).over("game_id", "fixed_drive")
    )
    is_pass = pl.col("qb_dropback") == 1  # a scramble is a dropback, though nflverse calls it a run
    is_run, early = (pl.col("play_type") == "run") & (pl.col("qb_dropback") != 1), pl.col("down") <= 2
    passes = is_pass.cast(pl.Float64)
    plays = sc.group_by("game_id", team=team).agg(
        plays=pl.len(),
        epa_per_play=pl.col("epa").mean(),
        success_rate=pl.col("success").mean(),
        early_down_epa=pl.col("epa").filter(early).mean(),
        early_down_success_rate=pl.col("success").filter(early).mean(),
        pass_epa=pl.col("epa").filter(is_pass).mean(),
        pass_success_rate=pl.col("success").filter(is_pass).mean(),
        explosive_pass_rate=(pl.col("yards_gained") >= 20).filter(is_pass).cast(pl.Float64).mean(),
        rush_epa=pl.col("epa").filter(is_run).mean(),
        rush_success_rate=pl.col("success").filter(is_run).mean(),
        explosive_rush_rate=(pl.col("yards_gained") >= 10).filter(is_run).cast(pl.Float64).mean(),
        cpoe=pl.col("cpoe").filter(is_pass).mean(),
        neutral_epa_per_play=pl.col("epa").filter(_NEUTRAL).mean(),
        neutral_success_rate=pl.col("success").filter(_NEUTRAL).mean(),
        neutral_pass_rate=passes.filter(_NEUTRAL).mean(),
        neutral_proe=(passes - pl.col("xpass")).filter(_NEUTRAL).mean(),
        neutral_shotgun_rate=pl.col("shotgun").cast(pl.Float64).filter(_NEUTRAL).mean(),
        neutral_no_huddle_rate=pl.col("no_huddle").cast(pl.Float64).filter(_NEUTRAL).mean(),
        neutral_seconds_per_play=pl.col("secs").filter(_NEUTRAL & (pl.col("secs") >= 0)).mean(),
    )
    drives = (
        sc.group_by("game_id", "posteam", "defteam", "fixed_drive")
        .agg(epa=pl.col("epa").sum(), start=pl.col("yardline_100").sort_by("play_id").first())
        .group_by("game_id", team=team)
        .agg(drives=pl.len(), epa_per_drive=pl.col("epa").mean(), drive_start_yardline_100=pl.col("start").mean())
    )
    return plays.join(drives, on=["game_id", "team"])


def test_game_values_are_plain_means_over_the_games_plays(prof: pl.DataFrame, scrimmage: pl.DataFrame) -> None:
    for side, team in (("off", "posteam"), ("def", "defteam")):
        exp = _expected_game_values(scrimmage, team)
        assert len(exp.columns) == 2 + 2 + 20  # keys, plays and drives, 18 play metrics and 2 drive metrics
        got = prof.filter(pl.col("side") == side).select(exp.columns)
        assert_frame_equal(got.sort("game_id", "team"), exp.sort("game_id", "team"), check_dtypes=False, abs_tol=1e-9)


def test_offense_row_is_the_opponents_defense_row(prof: pl.DataFrame) -> None:
    off = prof.filter(pl.col("side") == "off").select("game_id", "team", "opponent", "plays", "drives", *_EFFICIENCY)
    dfn = prof.filter(pl.col("side") == "def").select(
        "game_id", team="opponent", opponent="team", plays="plays", drives="drives", *_EFFICIENCY
    )
    assert_frame_equal(off.sort("game_id", "team"), dfn.sort("game_id", "team"), check_column_order=False)


def test_season_to_date_is_strictly_earlier_weeks_summed_not_averaged(
    prof: pl.DataFrame, scrimmage: pl.DataFrame
) -> None:
    """Re-derived by a join on earlier weeks (not a running sum): plays over plays, never a mean of game means."""
    for side, team in (("off", "posteam"), ("def", "defteam")):
        per = scrimmage.group_by("week", team=team).agg(n=pl.len(), s=pl.col("epa").sum())
        rows = prof.filter(pl.col("side") == side).select("week", "team", "games_std", "epa_per_play_std")
        exp = (
            rows.join(per, on="team", suffix="_p")
            .filter(pl.col("week_p") < pl.col("week"))
            .group_by("week", "team")
            .agg(games=pl.len(), std=pl.col("s").sum() / pl.col("n").sum())
        )
        j = rows.join(exp, on=["week", "team"], how="left")
        first = j.filter(pl.col("games").is_null())
        assert first.height == 32 and first["epa_per_play_std"].null_count() == 32 and (first["games_std"] == 0).all()
        rest = j.filter(pl.col("games").is_not_null())
        assert (rest["games_std"] == rest["games"]).all()
        assert (rest["epa_per_play_std"] - rest["std"]).abs().max() <= 1e-12


def test_nothing_from_the_game_or_later_reaches_its_season_to_date(plays: pl.DataFrame, prof: pl.DataFrame) -> None:
    """For every week D, move every outcome of every play from week D on: no season to date through D changes."""
    std = [c for c in prof.columns if c.endswith(("_std", "_std_rank"))]
    shift = (pl.col("play_id") % 7 + 1).cast(pl.Float64) / 10  # a different nonzero amount per play
    for d in range(2, 23):
        late = pl.col("week") >= d
        moved = plays.with_columns(
            epa=pl.when(late).then(-pl.col("epa") + shift).otherwise(pl.col("epa")),
            success=pl.when(late).then(1 - pl.col("success")).otherwise(pl.col("success")),
            yards_gained=pl.when(late).then(pl.col("yards_gained") + 25).otherwise(pl.col("yards_gained")),
            cpoe=pl.when(late).then(pl.col("cpoe") + 10 * shift).otherwise(pl.col("cpoe")),
            wp=pl.when(late).then(1 - pl.col("wp")).otherwise(pl.col("wp")),
            xpass=pl.when(late).then(1 - pl.col("xpass")).otherwise(pl.col("xpass")),
            shotgun=pl.when(late).then(1 - pl.col("shotgun")).otherwise(pl.col("shotgun")),
            qb_dropback=pl.when(late).then(1 - pl.col("qb_dropback")).otherwise(pl.col("qb_dropback")),
            yardline_100=pl.when(late).then(100 - pl.col("yardline_100")).otherwise(pl.col("yardline_100")),
            game_seconds_remaining=pl.when(late)
            .then(pl.col("game_seconds_remaining") // 2)
            .otherwise(pl.col("game_seconds_remaining")),
            play_type=pl.when(late & (pl.col("play_type") == "run"))
            .then(pl.lit("pass"))
            .otherwise(pl.col("play_type")),
        )
        out = nfl_team_week_profile(moved)
        through = pl.col("week") <= d
        assert_frame_equal(out.filter(through).select(std), prof.filter(through).select(std))
        wk = pl.col("week") == d
        assert not out.filter(wk)["epa_per_play"].equals(prof.filter(wk)["epa_per_play"])
        if d < 22:
            nxt = pl.col("week") == d + 1
            assert not out.filter(nxt)["epa_per_play_std"].equals(prof.filter(nxt)["epa_per_play_std"])


def test_a_game_given_twice_raises(plays: pl.DataFrame) -> None:
    once = plays.filter(pl.col("week") == 1)
    with pytest.raises(ValueError, match="twice in one week"):
        nfl_team_week_profile(pl.concat([once, once.with_columns(game_id=pl.col("game_id") + "_dup")]))


def test_the_same_plays_given_twice_raise(plays: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match="repeated"):
        nfl_team_week_profile(pl.concat([plays, plays.filter(pl.col("week") == 1)]))


def test_a_drive_with_no_start_spot_is_not_a_start(plays: pl.DataFrame, prof: pl.DataFrame) -> None:
    """A drive whose first snap has no yardline_100 counts in epa_per_drive, not in drive_start_yardline_100."""
    sc = plays.filter(_SCRIMMAGE).sort("game_id", "play_id")
    first = sc.group_by("game_id", "fixed_drive", maintain_order=True).agg(pl.col("play_id").first())
    gid, drive, pid = (
        sc.join(first, on=["game_id", "fixed_drive", "play_id"]).select("game_id", "fixed_drive", "play_id").row(0)
    )
    blank = plays.with_columns(
        yardline_100=pl.when((pl.col("game_id") == gid) & (pl.col("play_id") == pid))
        .then(None)
        .otherwise(pl.col("yardline_100"))
    )
    out = nfl_team_week_profile(blank)
    team = sc.filter((pl.col("game_id") == gid) & (pl.col("play_id") == pid))["posteam"].item()
    key = (pl.col("game_id") == gid) & (pl.col("team") == team) & (pl.col("side") == "off")
    starts = (
        sc.filter((pl.col("game_id") == gid) & (pl.col("posteam") == team))
        .group_by("fixed_drive")
        .agg(pl.col("yardline_100").first(), pl.col("play_id").first())
        .filter(pl.col("fixed_drive") != drive)
    )
    assert out.filter(key)["drive_start_yardline_100"].item() == pytest.approx(starts["yardline_100"].mean())
    assert out.filter(key)["epa_per_drive"].item() == prof.filter(key)["epa_per_drive"].item()


def test_neutral_window_excludes_late_half_and_lopsided_snaps(plays: pl.DataFrame, prof: pl.DataFrame) -> None:
    """Flip every non-neutral snap to a pass: the neutral tendencies do not move and the all-plays ones do."""
    outside = _SCRIMMAGE & ~_NEUTRAL
    assert plays.filter(outside).height > 5_000
    moved = plays.with_columns(
        qb_dropback=pl.when(outside).then(1).otherwise(pl.col("qb_dropback")),
        shotgun=pl.when(outside).then(1).otherwise(pl.col("shotgun")),
    )
    out = nfl_team_week_profile(moved)
    for c in ("neutral_pass_rate", "neutral_proe", "neutral_shotgun_rate", "neutral_pass_rate_std"):
        assert_frame_equal(out.select(c), prof.select(c))
    assert not out["pass_epa"].equals(prof["pass_epa"])


def test_neutral_pass_rate_over_expected_is_centered(prof: pl.DataFrame) -> None:
    """xpass is a dropback probability, so PROE centers on xpass's own miss, not 3 points under it.

    On 2024's neutral snaps nflfastR's xpass expects 59.0% dropbacks against 57.4% thrown: the game means center
    near -0.016. Counting scrambles as runs, as nflverse's play_type does, puts them near -0.048.
    """
    off = prof.filter((pl.col("side") == "off") & (pl.col("season_type") == "REG"))
    assert -0.025 < float(off["neutral_proe"].mean()) < -0.008


def test_tied_values_share_the_lower_rank(prof: pl.DataFrame) -> None:
    ranked = [c for c in prof.columns if c.endswith("_std_rank")]
    ties = 0
    for c in ranked:
        v = c.removesuffix("_rank")
        g = (
            prof.filter(pl.col(v).is_not_null())
            .group_by("season", "week", "side", v)
            .agg(r=pl.col(c).unique(), n=pl.len())
        )
        assert (g["r"].list.len() == 1).all(), c
        ties += g.filter(pl.col("n") > 1).height
        # method "min": a value's rank is 1 + the rows ranked ahead of it, so after a tie of n the next rank skips n
        g = g.with_columns(r=pl.col("r").list.first()).sort("season", "week", "side", "r")
        ahead = (pl.col("n").cum_sum() - pl.col("n") + 1).over("season", "week", "side")
        assert (g["r"].cast(pl.Int64) == g.select(ahead.cast(pl.Int64)).to_series()).all(), c
    assert ties > 0  # the fixture has ties to check (rates of 0 or 1 early in the season)


def test_ranks_run_best_first_by_side_and_highest_first_for_tendencies(prof: pl.DataFrame) -> None:
    wk = prof.filter(pl.col("week") == 12)
    for side in ("off", "def"):
        s = wk.filter(pl.col("side") == side)
        assert s["epa_per_play_std_rank"].max() == s.height
        best = s.sort("epa_per_play_std_rank").row(0, named=True)["epa_per_play_std"]
        assert best == (s["epa_per_play_std"].max() if side == "off" else s["epa_per_play_std"].min())
        top = s.sort("neutral_pass_rate_std_rank").row(0, named=True)["neutral_pass_rate_std"]
        assert top == s["neutral_pass_rate_std"].max()
        field = s.sort("drive_start_yardline_100_std_rank").row(0, named=True)["drive_start_yardline_100_std"]
        lo, hi = s["drive_start_yardline_100_std"].min(), s["drive_start_yardline_100_std"].max()
        assert field == (lo if side == "off" else hi)


def test_postseason_carries_the_regular_season_to_date(prof: pl.DataFrame) -> None:
    sb = prof.filter((pl.col("week") == 22) & (pl.col("side") == "off"))
    assert sorted(sb["team"].to_list()) == ["KC", "PHI"]
    assert (sb["games_std"] >= 19).all()


def test_missing_column_raises(plays: pl.DataFrame) -> None:
    with pytest.raises(KeyError, match="xpass"):
        nfl_team_week_profile(plays.drop("xpass"))


def test_pandas_matches_polars(plays: pl.DataFrame, prof: pl.DataFrame) -> None:
    out = nfl_team_week_profile(plays.to_pandas(), return_as_pandas=True)
    assert_frame_equal(pl.from_pandas(out), prof, check_dtypes=False)
