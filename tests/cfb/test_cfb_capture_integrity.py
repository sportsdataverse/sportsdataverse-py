"""Replay incomplete or repeated slices of real CFB captures."""

from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.cfb.cfb_adjusted_epa import _REQUIRED_COLUMNS, _prepare
from sportsdataverse.cfb.cfb_advanced_stats import _adjusted, _team_season_raw
from sportsdataverse.cfb.cfb_alt_scramble_labels import add_alt_scramble_labels
from sportsdataverse.cfb.cfb_player_stats import espn_cfb_player_stats
from sportsdataverse.cfb.cfb_ratings import _prepare_rating_plays
from sportsdataverse.cfb.cfb_returning_production import _returning_from_frames
from sportsdataverse.cfb.cfb_roster_talent import blue_chip_ratio, cfb_roster_talent
from sportsdataverse.cfb.cfb_season_odds import _odds_schedule
from sportsdataverse.cfb.cfb_situational_stats import _drive_summary
from tests.cfb.test_cfb_alt_scramble_labels import ESPN, FOX
from tests.cfb.test_cfb_player_war import MODULE, _inputs
from tests.test_common_espn_player_stats import _serve

FIX = Path(__file__).parents[1] / "fixtures"
GAME = Path(__file__).parent / "fixtures/situational_snap/game_2025.parquet"
WEEKS = FIX / "cfb_adjusted_epa/fbs_plays_2026_wk1_4.parquet"


def test_nonfinite_epa_excluded_before_wp_filter():
    plays = pl.read_parquet(WEEKS)
    invalid = (
        plays.filter((pl.col("pass") == 1) | (pl.col("rush") == 1)).head(2).with_columns(pl.col("EPA") * float("nan"))
    )
    clean = _prepare(plays, _REQUIRED_COLUMNS)
    replay = _prepare(pl.concat([plays, invalid]), _REQUIRED_COLUMNS)
    for left, right in zip(clean, replay, strict=True):
        assert_frame_equal(left, right)


def test_unknown_epa_still_counts_as_a_play():
    plays = pl.read_parquet(GAME).select(
        season=pl.lit(2025),
        team_id="pos_team_id",
        opp_team_id="def_pos_team_id",
        epa=pl.col("EPA") * float("nan"),
        success="EPA_success",
        explosive="EPA_explosive",
        havoc="sack",
    )
    stats = _team_season_raw(plays)
    assert stats["plays"].sum() == plays.height
    for field in ("off_epa_play", "off_epa_success_rate", "def_epa_play"):
        assert stats[field].null_count() == stats.height


@pytest.mark.parametrize("missing", [None, float("nan"), float("inf")])
def test_adjusted_epa_uses_only_observed_plays_without_changing_other_metrics(missing):
    plays = (
        pl.read_parquet(GAME)
        .filter(pl.col("scrimmage_play") & pl.col("EPA").is_finite())
        .select(
            season=pl.lit(2025),
            team_id="pos_team_id",
            opp_team_id="def_pos_team_id",
            epa="EPA",
            success="EPA_success",
            explosive="EPA_explosive",
            havoc="sack",
        )
        .drop_nulls(["team_id", "opp_team_id"])
    )
    assert plays.height > 2
    partial = plays.with_columns(epa=pl.when(pl.int_range(pl.len()) > 0).then("epa").otherwise(missing))
    actual = _adjusted(partial, None).sort("team_id")
    epa = ["adj_off_epa_play", "adj_def_epa_play"]
    observed = _adjusted(plays.slice(1), None).sort("team_id")
    assert_frame_equal(actual.select("team_id", *epa), observed.select("team_id", *epa))
    assert_frame_equal(actual.drop(epa), _adjusted(plays, None).sort("team_id").drop(epa))


def test_truncated_play_descriptions_do_not_confirm_a_rush():
    espn = ESPN.head(1).with_columns(pl.col("text").str.split(" rush").list.first())
    fox = FOX.head(1).with_columns(pl.col("text").str.split(" steps").list.first())
    out = add_alt_scramble_labels(espn, fox, "fox")
    assert out.select("qb_scramble_alt", "qb_dropback_alt", "alt_label_source").row(0) == (None, None, None)


def test_cfb_routes_shared_core_statistics_capture_once(monkeypatch):
    # Exercise sport routing and identity fallback using the common Core v2 NBA capture.
    calls = _serve(monkeypatch)
    out = espn_cfb_player_stats(1966, 2024)
    assert out["athlete_id"].to_list() == [1966]
    assert [url for url in calls if "/statistics" in url] == [calls[0]]
    assert calls[0].endswith("/college-football/seasons/2024/types/2/athletes/1966/statistics/")


def test_no_targets_require_no_replacement_receivers():
    pbp, rosters, schedule = _inputs("2026_w01_04", max_week=1)
    prepared = MODULE._prepare(pbp.select(MODULE.PBP_COLUMNS).with_row_index("_row"), MODULE._fbs_flags(schedule))
    passes, rushes = MODULE._model_frames(prepared, MODULE._positions_frame(rosters), "pass")
    with pytest.raises(ValueError, match="at least one team"):
        MODULE._coverage_depth(passes, rushes, "pass", 0)
    assert MODULE._coverage_depth(passes.head(0), rushes, "qb", 1) == {"rec_targets": 0.0}


def test_rating_plays_follow_completed_game_ids_once():
    plays = pl.read_parquet(WEEKS)
    schedule = pl.read_parquet(FIX / "cfb_yards_projection/schedule_2026.parquet")
    out = _prepare_rating_plays(
        plays, pl.concat([schedule, schedule]), fbs_only=False, drop_kneels=False, as_of_date=None
    )
    eligible = set(schedule.filter("completed")["game_id"].cast(pl.String))
    expected = [game for game in plays["game_id"].cast(pl.String) if game in eligible]
    assert expected and out["game_id"].to_list() == expected


def test_replaying_roster_rows_does_not_inflate_returning_counts():
    production = pl.read_parquet(FIX / "cfb_projection/player_production_2016_2023.parquet").filter(
        pl.col("season") == 2023
    )
    roster = pl.read_parquet(FIX / "cfb_transfer/rosters_2023_2024.parquet").select(
        "season", pl.col("team_id").cast(pl.String), pl.col("athlete_id").cast(pl.String).alias("player_id")
    )
    # Historical production is keyed by lower-case school, the roster by ESPN team ID.
    schools = pl.read_parquet(FIX / "cfb_projection/teams_2023.parquet")
    roster = roster.join(schools, on="team_id", validate="m:1").select(
        "season", "player_id", pl.col("school").str.to_lowercase().alias("team_id")
    )
    expected = _returning_from_frames(production, roster)
    assert expected["n_returning"].sum() > 0
    assert_frame_equal(expected, _returning_from_frames(production, pl.concat([roster, roster])), check_row_order=False)


def test_replayed_recruits_do_not_change_class_points_or_star_shares():
    recruits = pl.read_parquet(FIX / "cfb_projection/recruits_2014_2023.parquet").filter(pl.col("season") >= 2020)
    replay = pl.concat([recruits, recruits.filter(pl.col("stars") >= 4)])
    assert_frame_equal(blue_chip_ratio(recruits), blue_chip_ratio(replay), check_row_order=False)
    assert_frame_equal(
        cfb_roster_talent(2023, recruits=recruits), cfb_roster_talent(2023, recruits=replay), check_row_order=False
    )


def test_schedule_replay_does_not_add_draws():
    schedule = pl.read_parquet(FIX / "cfb_package_schedule/schedule_2024_slice.parquet")
    _, games = _odds_schedule(schedule, None)
    _, replayed = _odds_schedule(pl.concat([schedule, schedule.head(4)]), None)
    assert games.height > 0
    assert_frame_equal(games, replayed)


def test_absent_drive_ids_preserve_plays_without_claiming_trips():
    plays = pl.read_parquet(GAME).with_columns(pl.lit(None).alias("drive.id"))
    result = _drive_summary(plays, red_zone=True)
    assert result["plays"] == plays.height
    assert result["trips"] == result["td_trips"] == result["fg_trips"] == 0
    assert result["points_per_trip"] is None


@pytest.mark.parametrize("flag", ["rz_play", "scoring_opp"])
def test_missing_scoring_drive_keeps_points_without_inflating_the_rate(flag):
    plays = pl.read_parquet(GAME).filter(
        pl.col("scrimmage_play") & (pl.col("period") == 3) & (pl.col("pos_team") == 238) & pl.col(flag)
    )
    scoring_drive = plays.filter(pl.col("pos_score_pts") > 0)["drive.id"].unique().item()
    partial = plays.with_columns(pl.when(pl.col("drive.id") != scoring_drive).then("drive.id").alias("drive.id"))
    result = _drive_summary(partial, red_zone=flag == "rz_play")
    assert result["plays"] == plays.height
    assert result["points"] == 7
    assert result["trips"] == 1
    assert result["points_per_trip"] is None
