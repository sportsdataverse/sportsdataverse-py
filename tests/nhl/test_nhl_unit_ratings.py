"""Offline tests for on-ice line/pair ratings (summed-member RAPM + observed on-ice xG)."""

from __future__ import annotations

from math import comb
from pathlib import Path

import polars as pl

from sportsdataverse.nhl.nhl_on_ice import nhl_line_games
from sportsdataverse.nhl.nhl_player_impact_constants import spearman_corr
from sportsdataverse.nhl.nhl_rapm import build_stints, nhl_skater_rapm
from sportsdataverse.nhl.nhl_shot_value import nhl_shot_value
from sportsdataverse.nhl.nhl_unit_ratings import nhl_unit_ratings
from sportsdataverse.nhl.nhl_xg import nhl_xg

FIX = Path(__file__).parent.parent / "fixtures" / "nhl_player_impact"
MODELS = FIX / "xg_models"


def _synthetic_stints() -> pl.DataFrame:
    # Two forward trios (home team): {1,2,3} dominates (high xGF, low xGA); {4,5,6}
    # is below-average (low xGF, high xGA). Each trio accumulates 25 minutes (1500s)
    # across many short stints -- comfortably above min_toi=20 -- while the 3rd trio
    # ({7,8,9}, added below) gets only 1 minute so min_toi drops it.
    rows = []
    gid = 1
    t = 0
    for _ in range(15):
        rows.append(
            {
                "game_id": gid,
                "period": 1,
                "start_s": t,
                "end_s": t + 100,
                "duration": 100,
                "home_ids": [1, 2, 3],
                "away_ids": [50, 51, 52],
                "home_goalie": None,
                "away_goalie": None,
                "strength_state": "5v5",
                "xgf_home": 0.5,
                "xgf_away": 0.05,
            }
        )
        t += 100
    for _ in range(15):
        rows.append(
            {
                "game_id": gid,
                "period": 1,
                "start_s": t,
                "end_s": t + 100,
                "duration": 100,
                "home_ids": [4, 5, 6],
                "away_ids": [50, 51, 52],
                "home_goalie": None,
                "away_goalie": None,
                "strength_state": "5v5",
                "xgf_home": 0.05,
                "xgf_away": 0.5,
            }
        )
        t += 100
    # A short-TOI trio (below min_toi threshold) that should be dropped.
    rows.append(
        {
            "game_id": gid,
            "period": 1,
            "start_s": t,
            "end_s": t + 60,
            "duration": 60,
            "home_ids": [7, 8, 9],
            "away_ids": [50, 51, 52],
            "home_goalie": None,
            "away_goalie": None,
            "strength_state": "5v5",
            "xgf_home": 0.2,
            "xgf_away": 0.0,
        }
    )
    return pl.DataFrame(rows)


def _synthetic_rapm() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "player_id": [1, 2, 3, 4, 5, 6, 7, 8, 9, 50, 51, 52],
            "xg_rapm_off": [0.6, 0.6, 0.6, -0.4, -0.4, -0.4, 0.1, 0.1, 0.1, 0.0, 0.0, 0.0],
            "xg_rapm_def": [0.3, 0.3, 0.3, -0.2, -0.2, -0.2, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            "xg_rapm": [0.9, 0.9, 0.9, -0.6, -0.6, -0.6, 0.1, 0.1, 0.1, 0.0, 0.0, 0.0],
            "toi_minutes": [15.0] * 9 + [30.0, 30.0, 30.0],
        }
    )


def test_dominant_trio_has_higher_unit_value_and_short_toi_units_dropped():
    stints = _synthetic_stints()
    rapm = _synthetic_rapm()
    units = nhl_unit_ratings(
        pl.DataFrame(), pl.DataFrame(), unit_type="forward_line", min_toi=20.0, _stints=stints, _rapm=rapm
    )
    assert units.height > 0
    dominant = units.filter(pl.col("unit_ids") == "1-2-3")
    weak = units.filter(pl.col("unit_ids") == "4-5-6")
    assert dominant.height == 1 and weak.height == 1
    assert dominant["unit_value"][0] > weak["unit_value"][0]
    assert dominant["on_ice_xgf_pct"][0] > 0.5
    # The 60s-TOI trio {7,8,9} (< min_toi=20 min) must be dropped.
    assert units.filter(pl.col("unit_ids") == "7-8-9").height == 0


def test_unit_ratings_empty_input_returns_documented_schema():
    out = nhl_unit_ratings(pl.DataFrame(), pl.DataFrame())
    assert out.height == 0
    assert set(out.columns) == {
        "team",
        "unit_ids",
        "unit_players",
        "toi_minutes",
        "on_ice_xgf",
        "on_ice_xga",
        "on_ice_xgf_pct",
        "summed_rapm",
        "unit_value",
    }


def test_internal_gate_summed_rapm_tracks_observed_on_ice_xg_diff():
    stints = _synthetic_stints()
    rapm = _synthetic_rapm()
    units = nhl_unit_ratings(
        pl.DataFrame(), pl.DataFrame(), unit_type="forward_line", min_toi=0.0, _stints=stints, _rapm=rapm
    )
    corr = spearman_corr(units["summed_rapm"].to_numpy(), (units["on_ice_xgf"] - units["on_ice_xga"]).to_numpy())
    assert corr >= 0.5, f"summed_rapm should track observed on-ice xG-diff: corr={corr:.3f}"


def test_tied_unit_values_sort_by_team_then_unit_ids():
    stints = _synthetic_stints().filter(pl.col("home_ids").list.first() != 7)
    stints = stints.with_columns(xgf_home=pl.lit(0.2), xgf_away=pl.lit(0.2)).reverse()  # {4,5,6} first
    rapm = _synthetic_rapm().with_columns(xg_rapm=pl.lit(0.1), xg_rapm_off=pl.lit(0.05), xg_rapm_def=pl.lit(0.05))
    units = nhl_unit_ratings(
        pl.DataFrame(), pl.DataFrame(), unit_type="forward_line", min_toi=0.0, _stints=stints, _rapm=rapm
    )
    assert units["unit_value"].n_unique() == 1
    keys = units.select("team", "unit_ids").rows()
    assert keys == sorted(keys) and ("1-2-3" in units["unit_ids"]) and units.height == 3


def test_units_are_rated_at_five_on_five_by_default():
    pbp = nhl_xg(pl.read_parquet(FIX / "pbp_sample.parquet"), model_dir=MODELS)
    shifts = pl.read_parquet(FIX / "shifts_sample.parquet")
    stints = build_stints(shifts, pbp)
    even = stints.filter(pl.col("strength_state") == "5v5")
    assert 0 < even["duration"].sum() < stints["duration"].sum()

    units = nhl_unit_ratings(pbp, shifts, min_toi=0.0, xg_scored=True)
    # every trio on the ice in a 5v5 stint gets its seconds, and nothing else counts
    trios = [comb(len(h), 3) + comb(len(a), 3) for h, a in even.select("home_ids", "away_ids").iter_rows()]
    seconds = sum(n * d for n, d in zip(trios, even["duration"].to_list()))
    assert abs(units["toi_minutes"].sum() - seconds / 60) < 1e-6
    rapm = nhl_skater_rapm(pbp, shifts, strength_states=["5v5"], _stints=stints)
    value = dict(zip(rapm["player_id"].to_list(), rapm["xg_rapm"].to_list()))
    summed = [sum(value[int(p)] for p in ids.split("-")) for ids in units["unit_ids"].to_list()]
    assert max(abs(a - b) for a, b in zip(units["summed_rapm"].to_list(), summed)) < 1e-9

    every = nhl_unit_ratings(pbp, shifts, min_toi=0.0, xg_scored=True, strength_states=None)
    assert every["toi_minutes"].sum() > units["toi_minutes"].sum()


def _shift_chart(pbp: pl.DataFrame) -> pl.DataFrame:
    """The plays' line changes, each under the team its players are listed on the ice for."""
    seats = [
        pbp.select("game_id", player=pl.col(f"{side}_on_{n}_id"), team_abbr=pl.col(f"{side}_abbr"))
        for side in ("home", "away")
        for n in range(1, 8)
    ]
    teams = pl.concat(seats).drop_nulls().unique()
    changes = pbp.filter(pl.col("event_type") == "CHANGE").with_row_index("_row")
    movers = changes.select(
        "_row", "game_id", player=pl.concat_str("ids_on", "ids_off", separator=", ", ignore_nulls=True)
    )
    movers = movers.with_columns(pl.col("player").str.split(", ")).explode("player", empty_as_null=True)
    named = movers.with_columns(pl.col("player").cast(pl.Int64)).join(teams, on=["game_id", "player"])
    named = named.group_by("_row").agg(pl.col("team_abbr").first())
    return changes.join(named, on="_row", how="left", maintain_order="left")


def test_with_positions_a_unit_is_a_real_line_with_all_of_its_xg():
    """The trios, pairs, seconds and expected goals of ``nhl_line_games``, on four real games."""
    pbp = pl.read_parquet(FIX / "shot_value_pbp.parquet")
    players = pl.read_parquet(FIX / "shot_value_players.parquet")
    lines = nhl_line_games(pbp, nhl_shot_value(pbp, xg_scored=True), players)
    changes = _shift_chart(pbp)
    assert changes["team_abbr"].null_count() <= 1  # a change of players no play lists
    stints = build_stints(changes, pbp)
    rapm = players.select("player_id", xg_rapm=pl.lit(0.1))  # four games are too few to fit one
    for unit_type, line_type in (("forward_line", "line"), ("defense_pair", "pair")):
        units = nhl_unit_ratings(
            pbp, changes, unit_type=unit_type, min_toi=1.0, players=players, _stints=stints, _rapm=rapm
        )
        mine = (
            lines.filter(pl.col("line_type") == line_type)
            .group_by("unit_ids")
            .agg(pl.col("ice_time", "on_for_xg", "on_against_xg").sum())
        )
        both = units.join(mine, on="unit_ids", how="full", coalesce=True).filter(pl.col("ice_time") >= 90)
        assert both.height >= 40 and both["toi_minutes"].null_count() == 0
        # a stint is timed by its events, so a line can gain or lose some seconds at a penalty: 27 and 52 at most
        seconds = both["toi_minutes"] * 60
        assert (seconds - both["ice_time"]).abs().max() <= 60
        assert abs(seconds.sum() / both["ice_time"].sum() - 1) < 0.01
        # 16.00 and 15.84 for the lines, 16.22 and 15.85 for the pairs; split over every trio it would be a tenth
        for ours, theirs in (("on_ice_xgf", "on_for_xg"), ("on_ice_xga", "on_against_xg")):
            assert abs(both[ours].sum() / both[theirs].sum() - 1) < 0.03


def test_a_unit_is_named_when_the_players_are():
    stints, rapm = _synthetic_stints(), _synthetic_rapm()
    names = pl.DataFrame({"player_id": [*range(1, 13), 50, 51, 52], "position_code": ["C", "L", "R"] * 5})
    names = names.with_columns(full_name=pl.lit("Ann Van ") + pl.col("player_id").cast(pl.Utf8))
    for players in (names, names.with_columns(last_name=pl.lit("Van ") + pl.col("player_id").cast(pl.Utf8))):
        units = nhl_unit_ratings(pl.DataFrame(), pl.DataFrame(), players=players, _stints=stints, _rapm=rapm)
        assert units.filter(pl.col("unit_ids") == "1-2-3")["unit_players"].to_list() == ["Van 1-Van 2-Van 3"]
    # two of the three are defencemen, so there is no forward line
    pair = names.with_columns(position_code=pl.Series(["C", "LD", "RD"] * 5))
    lines = nhl_unit_ratings(pl.DataFrame(), pl.DataFrame(), players=pair, _stints=stints, _rapm=rapm)
    assert "1-2-3" not in lines["unit_ids"].to_list()


def test_four_forwards_together_are_no_line():
    """As in ``nhl_line_games``: nobody can say which three of the four the line is."""
    first = pl.col("home_ids").list.contains(1)
    four = pl.when(first).then(pl.col("home_ids").list.concat(pl.lit([13]))).otherwise("home_ids")
    stints, rapm = _synthetic_stints().with_columns(home_ids=four), _synthetic_rapm()
    forwards = pl.DataFrame({"player_id": [*range(1, 14), 50, 51, 52], "position_code": ["C"] * 16})
    lines = nhl_unit_ratings(pl.DataFrame(), pl.DataFrame(), players=forwards, _stints=stints, _rapm=rapm)
    assert "4-5-6" in lines["unit_ids"].to_list()
    assert not any("1" in ids.split("-") for ids in lines["unit_ids"])
