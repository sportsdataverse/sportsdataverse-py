"""The four PWHL player-impact functions on real published PWHL pbp + shifts (C-NF-5, task 2.13).

Before 2.13 every one raised ``ColumnNotFoundError: "secondary_type"`` on ``load_pwhl_pbp`` output;
the shim tests only ever fed them NHL-shaped fixtures. The slices are five 2025 games from
fastRhockey-pwhl-data (see ``tests/fixtures/pwhl_player_impact/README.md``): 296 on-net shots, so
``pwhl_shot_xg`` fits its coordinate logistic rather than the under-200-shot constant fallback.

xG level gate (R846-1, measured 2026-12-24 on these five games): sum(xg) = 25.000 for 25 goals,
xG / goals = 1.0000 (an in-sample fit without its second step by strength; see the test). The NHL
boosters on the same PWHL shots read 0.66-0.74 of goals. The band below is derived from that
measurement; never lower the gate.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.nhl.nhl_gsax import nhl_goalie_gsax
from sportsdataverse.nhl.nhl_player_impact_constants import get_constants
from sportsdataverse.nhl.nhl_rapm import build_stints, nhl_skater_rapm
from sportsdataverse.nhl.nhl_shot_value import nhl_shot_value
from sportsdataverse.nhl.nhl_special_teams import nhl_special_teams_value
from sportsdataverse.nhl.nhl_unit_ratings import nhl_unit_ratings
from sportsdataverse.nhl.nhl_war import nhl_skater_war
from sportsdataverse.pwhl._impact_contract import adapt_pwhl_impact_inputs, adapt_pwhl_pbp
from sportsdataverse.pwhl.pwhl_player_impact import (
    pwhl_goalie_gsax,
    pwhl_shot_value,
    pwhl_skater_rapm,
    pwhl_skater_war,
    pwhl_special_teams_value,
    pwhl_unit_ratings,
)
from sportsdataverse.pwhl.pwhl_xg_proxy import fit_pwhl_coord_xg

FIX = Path(__file__).parent.parent / "fixtures" / "pwhl_player_impact"
MODELS = Path(__file__).parent.parent / "fixtures" / "nhl_player_impact" / "xg_models"

# build_stints compares game_seconds to boundary values with `==`; polars warns when one is None.
pytestmark = pytest.mark.filterwarnings("ignore:Comparisons with None always result in null:UserWarning")


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIX / "play_by_play_2025_slice.parquet")


@pytest.fixture(scope="module")
def shifts() -> pl.DataFrame:
    return pl.read_parquet(FIX / "shifts_2025_slice.parquet")


def _skaters(pbp: pl.DataFrame, shifts: pl.DataFrame) -> set[int]:
    goalies = set(pbp["goalie_id"].drop_nulls().to_list())
    return set(shifts["player_id"].to_list()) - goalies


def test_skater_rapm_fits_shift_chart_skaters(pbp, shifts):
    events, chart = adapt_pwhl_impact_inputs(pbp, shifts)
    # every typed HockeyTech shot carries its NHL shot type; the feed's "Default" stays null
    shots = pbp.filter(pl.col("event") == "shot")
    typed = shots.filter(pl.col("event_type").is_not_null() & (pl.col("event_type") != "Default")).height
    adapted = events.filter(pl.col("event_type").is_in(["SHOT", "GOAL"]))
    assert adapted.height == shots.height
    assert adapted["secondary_type"].is_not_null().sum() == typed > 0.5 * shots.height

    # the adapted chart holds the skaters only; build_stints also drops goalies, so check it here
    on_ice = chart.select(pl.concat_str("ids_on", "ids_off", separator=",").str.extract_all(r"\d+").explode())
    assert set(on_ice.to_series().drop_nulls().cast(pl.Int64).to_list()) == _skaters(pbp, shifts)

    rapm = pwhl_skater_rapm(pbp, shifts, model_dir=MODELS, lam=100.0)

    assert rapm.height > 0
    assert set(rapm["player_id"].to_list()) <= _skaters(pbp, shifts)
    assert rapm["toi_minutes"].min() > 0
    # five games, ~10 skaters on the ice for 18,600 s: skater-minutes ~= 18,600 / 60 * 10
    assert 2800 < rapm["toi_minutes"].sum() < 3500
    assert rapm["xg_rapm"].abs().sum() > 0
    # the shim's fit is the engine's fit on the adapted frame's own (PWHL) xG, not a re-score
    direct = nhl_skater_rapm(
        pl.DataFrame(), pl.DataFrame(), league="pwhl", lam=100.0, _stints=build_stints(chart, events)
    )
    assert rapm.equals(direct)


def test_unit_ratings_label_units_with_pwhl_teams(pbp, shifts):
    units = pwhl_unit_ratings(pbp, shifts, model_dir=MODELS, min_toi=0.0, strength_states=None)

    assert units.height > 0
    teams = set(pbp["home_team"].to_list()) | set(pbp["away_team"].to_list())
    assert set(units["team"].to_list()) <= teams
    assert (units["on_ice_xgf"] + units["on_ice_xga"]).sum() > 0
    # the engine keeps the adapter's (PWHL) xG: measured 22.825 on-ice xGF over all units vs 23.331
    # adapter shot xG, ratio 0.978 (a stint shared by several unit combos splits its xG between
    # them); the floor 0.95 dates from 24.725 vs 24.998, before the strength was replayed, and the ceiling
    # 1.0 holds by construction (units only split the stints' xG). The NHL boosters re-scoring the adapted frame gave
    # 68.162 (review R846-9). Never lower the gate.
    events, chart = adapt_pwhl_impact_inputs(pbp, shifts)
    shot_xg = events.filter(pl.col("event_type").is_in(["SHOT", "GOAL"]))["xg"].sum()
    assert 0.95 <= units["on_ice_xgf"].sum() / shot_xg <= 1.0 + 1e-9
    # nhl_unit_ratings is itself run-to-run unstable in row order and in unit_value at 1e-16
    direct = nhl_unit_ratings(events, chart, league="pwhl", xg_scored=True, min_toi=0.0, strength_states=None)

    a, b = units.sort("team", "unit_ids"), direct.sort("team", "unit_ids")
    assert a.columns == b.columns and a.height == b.height
    for col in a.columns:
        if a.schema[col] == pl.Float64:
            assert (a[col] - b[col]).abs().max() < 1e-9, col
        else:
            assert a[col].equals(b[col]), col


@pytest.mark.parametrize("table", [pwhl_unit_ratings, pwhl_skater_rapm, pwhl_skater_war, pwhl_goalie_gsax])
def test_a_shot_models_name_is_refused(pbp, shifts, table):
    """The PWHL functions take a fitted model. The NHL's "v2" is an error, not a silent fit on the frame."""
    with pytest.raises(ValueError, match="xg_model='v2'"):
        table(pbp, shifts, xg_model="v2")


def test_special_teams_value_reads_a_strength_on_every_stint(pbp, shifts):
    # five games are too few for the shot model's second fit by strength (one bucket of three has the 200 shots), and
    # without it the total is the goals exactly
    model = fit_pwhl_coord_xg(pbp, calibrate_strength=False)
    events, chart = adapt_pwhl_impact_inputs(pbp, shifts, xg_model=model)
    stints = build_stints(chart, events)
    # every second of the five games is in a stint and every stint carries a strength. Game 106
    # played a full 5-minute overtime; game 107 ended on a goal 19 seconds into one, scored with every
    # shift on the ice left open. build_stints closes each game one second past its last event
    assert stints["duration"].sum() == 3600 + 3900 + 3619 + 3600 + 3600 + 5
    assert stints.filter(pl.col("strength_state").is_null()).height == 0

    # xG level: pwhl_shot_xg on every on-net shot, all of it inside the stints (see module docstring)
    shots = events.filter(pl.col("event_type").is_in(["SHOT", "GOAL"]))
    goals = shots.filter(pl.col("event_type") == "GOAL").height
    assert shots["xg"].null_count() == 0
    assert 0.95 <= shots["xg"].sum() / goals <= 1.05
    assert abs(stints["xgf_home"].sum() + stints["xgf_away"].sum() - shots["xg"].sum()) < 1e-9
    # and it ranks: goals carry more xG than saved shots
    by_outcome = shots.group_by("event_type").agg(pl.col("xg").mean())
    xg_mean = dict(zip(by_outcome["event_type"].to_list(), by_outcome["xg"].to_list()))
    assert xg_mean["GOAL"] > 1.3 * xg_mean["SHOT"]

    st = pwhl_special_teams_value(pbp, shifts, model_dir=MODELS, xg_model=model)
    assert st.height > 0
    assert st["pp_toi_minutes"].sum() > 0
    assert st["pk_toi_minutes"].sum() > 0
    # the engine keeps the adapter's xG when told it is scored (no NHL-booster re-score)
    assert st.equals(nhl_special_teams_value(events, chart, league="pwhl", xg_scored=True))
    assert st.equals(nhl_special_teams_value(pl.DataFrame(), pl.DataFrame(), league="pwhl", _stints=stints))


def test_skater_war_faceoffs_and_penalties_match_the_feed(pbp, shifts):
    war = pwhl_skater_war(pbp, shifts, model_dir=MODELS)

    assert war.height > 0
    assert war["player_id"].is_null().sum() == 0
    assert 0 not in war["player_id"].to_list()  # no phantom player from unnamed faceoff sides
    assert war["ev_off"].abs().sum() > 0

    cfg = get_constants("pwhl")
    # even-strength components come from the 5v5 RAPM on the adapter's own (PWHL) xG
    events, chart = adapt_pwhl_impact_inputs(pbp, shifts)
    ev5 = nhl_skater_rapm(
        pl.DataFrame(), pl.DataFrame(), league="pwhl", strength_states=["5v5"], _stints=build_stints(chart, events)
    )
    ev = ev5.join(war.select("player_id", "ev_off"), on="player_id", how="inner")
    assert ev.height == ev5.height > 0
    expected_ev_off = (pl.col("xg_rapm_off") - cfg.replacement_rapm()[0]) * pl.col("toi_minutes") / 60.0
    assert ev.filter((pl.col("ev_off") - expected_ev_off).abs() > 1e-9).is_empty()

    # the home taker is player_id and the visiting one player_two_id; both are credited
    draws = pbp.filter(pl.col("event") == "faceoff")
    visiting = draws.with_columns(
        player_id=pl.col("player_two_id"),
        home_win=pl.when(pl.col("home_win") == "1").then(pl.lit("0")).otherwise(pl.lit("1")),
    )
    fo = (
        pl.concat([draws, visiting])
        .group_by("player_id")
        .agg(won=(pl.col("home_win") == "1").sum().cast(pl.Int64), total=pl.len().cast(pl.Int64))
    )
    # player_two_id took the penalty; player_id served it
    taken = (
        pbp.filter((pl.col("event") == "penalty") & (pl.col("player_two_id") != 0))
        .group_by(player_id="player_two_id")
        .agg(taken=pl.len().cast(pl.Int64))
    )
    expected = (
        fo.join(taken, on="player_id", how="full", coalesce=True)
        .fill_null(0)
        .with_columns(
            faceoffs=(pl.col("won") - 0.5 * pl.col("total")) * cfg.faceoff_goal_weight,
            pens=-pl.col("taken") * cfg.penalty_goal_weight,
        )
    )
    assert war.schema["player_id"] == expected.schema["player_id"]
    got = expected.join(war.select("player_id", "faceoffs", "pens"), on="player_id", how="left", suffix="_war")
    assert got.height == expected.height > 0
    assert got.filter(
        ((pl.col("faceoffs") - pl.col("faceoffs_war")).abs() > 1e-9)
        | ((pl.col("pens") - pl.col("pens_war")).abs() > 1e-9)
    ).is_empty()


def test_goalie_gsax_credits_each_shot_to_the_feed_goalie(pbp, shifts):
    gsax = pwhl_goalie_gsax(pbp, shifts, model_dir=MODELS)

    # one row per goalie the feed names on an on-net shot; HockeyTech's shot `goalie_id` is the goalie
    # who faced it, so the shot / goal counts and the xG sum follow from the feed directly
    events, _ = adapt_pwhl_impact_inputs(pbp, shifts)
    on_net = pbp.filter(pl.col("event") == "shot")
    faced = events.filter(pl.col("event_type").is_in(["SHOT", "GOAL"]) & (pl.col("empty_net") == False))
    assert gsax.schema["player_id"] == gsax.schema["shots"] == pl.Int64
    assert set(gsax["player_id"].to_list()) == set(on_net["goalie_id"].drop_nulls().to_list())
    assert gsax["shots"].sum() == faced.height > 250
    assert gsax["ga"].sum() == faced.filter(pl.col("event_type") == "GOAL").height > 0
    assert abs(gsax["xga"].sum() - faced["xg"].sum()) < 1e-9
    assert gsax.filter((pl.col("gsax") - (pl.col("xga") - pl.col("ga"))).abs() > 1e-9).is_empty()
    assert gsax["goalie"].is_null().sum() == 0
    assert gsax["gsax_per_60"].is_not_null().all()


def test_borrowed_booster_refuses_missing_geometry_on_hockeytech_capture(pbp):
    from sportsdataverse.pwhl.pwhl_player_impact import pwhl_xg

    events = adapt_pwhl_pbp(pbp, xg_model=fit_pwhl_coord_xg(pbp, calibrate_strength=False))
    # The adapter provides its own calibrated PWHL probabilities. Replacing
    # both absent NHL geometry fields with zero silently destroys those levels.
    # The model is fitted on the shots it scores, so its total stays near the 25 goals whatever the
    # features are (25.0002). The NHL boosters on zeroed geometry read 69.
    assert events["xg"].sum() == pytest.approx(25, rel=0.01)
    # How far goals sit above saved shots does depend on the features: 2.109, against 1.845 with shot
    # distance and angle zeroed, 1.981 and 2.084 with only x_coord or y_coord zeroed (the slice carries its own
    # distance and angle), 1.0 for a constant rate. It was 2.027 with the skater counts of the shift chart.
    mean_xg = dict(events.group_by("event_type").agg(pl.col("xg").mean()).iter_rows())
    assert mean_xg["GOAL"] / mean_xg["SHOT"] == pytest.approx(2.109, abs=0.006)
    with pytest.raises(ValueError, match="shot_angle, shot_distance"):
        pwhl_xg(events, model_dir=MODELS)


@pytest.fixture(scope="module")
def scored_inputs(pbp, shifts):
    # Fit once. Coordinate fitting varies across platforms, so pin the contract
    # at the league boundary instead of freezing one solver's probabilities.
    model = fit_pwhl_coord_xg(pbp)
    events, chart = adapt_pwhl_impact_inputs(pbp, shifts, xg_model=model)
    return model, events, chart


@pytest.mark.parametrize(
    ("wrapper", "engine"),
    [
        (pwhl_skater_rapm, nhl_skater_rapm),
        (pwhl_skater_war, nhl_skater_war),
        (pwhl_special_teams_value, nhl_special_teams_value),
        (pwhl_goalie_gsax, nhl_goalie_gsax),
        (pwhl_unit_ratings, nhl_unit_ratings),
        (pwhl_shot_value, nhl_shot_value),
    ],
    ids=lambda fn: fn.__name__,
)
def test_pwhl_keeps_its_scored_shots_and_rates(pbp, shifts, wrapper, engine, scored_inputs):
    model, events, chart = scored_inputs
    if wrapper is pwhl_shot_value:
        # Shot tables have the play-only event IDs. The impact adapter inserts line changes.
        plays = adapt_pwhl_pbp(pbp, xg_model=model)
        result = wrapper(pbp, xg_model=model)
        reference = engine(plays, league="pwhl", xg_scored=True, xg_model="v1")
        keys = ["game_id", "event_id"]
    else:
        units = wrapper is pwhl_unit_ratings
        options = {"min_toi": 0.0} if units else {}
        result = wrapper(pbp, shifts, xg_model=model, **options)
        reference = engine(events, chart, league="pwhl", xg_scored=True, xg_model="v1", **options)
        keys = ["team", "unit_ids"] if units else ["player_id"]
    assert reference.height > 0
    assert_frame_equal(result.sort(keys), reference.sort(keys))


def test_real_shift_coverage_threshold(shifts, monkeypatch) -> None:
    from sportsdataverse.pwhl import pwhl_player_impact as impact

    warnings = []
    monkeypatch.setattr(impact, "cli_warn", warnings.append)
    assert shifts.height > 10
    for frame in (shifts, shifts.head(10)):
        assert impact._insufficient_pwhl_shifts(frame, fn_name="pwhl_skater_rapm") is False
    assert not warnings
    assert impact._insufficient_pwhl_shifts(shifts.head(9), fn_name="pwhl_skater_rapm") is True
    assert len(warnings) == 1 and "9 rows < 10" in warnings[0]
