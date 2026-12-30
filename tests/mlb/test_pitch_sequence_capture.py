"""Reconcile Savant workload, velocity and pitch pairs with the raw game records."""

from collections import defaultdict
from statistics import mean

import polars as pl
import pytest

from sportsdataverse.mlb.mlb_pitch_fatigue import add_velo_drop_from_start
from sportsdataverse.mlb.mlb_pitch_features import add_sequence_features, pitch_features
from sportsdataverse.mlb.mlb_pitch_sequencing import mlb_sequence_run_value


@pytest.fixture(scope="module")
def pitches():
    return pl.read_parquet("tests/fixtures/mlb_pitching/pitches_2024-06-15.parquet").sort(
        "game_pk", "pitcher", "at_bat_number", "pitch_number"
    )


def test_lags_and_pair_values_use_same_appearance(pitches):
    sequence = add_sequence_features(pitch_features(pitches.reverse()))
    assert sequence.height == pitches.height == 4145
    expected = defaultdict(list)
    previous = {}
    for pitch, row in zip(pitches.iter_rows(named=True), sequence.iter_rows(named=True)):
        key = tuple(pitch[k] for k in ("game_pk", "pitcher", "at_bat_number", "batter"))
        prior = previous.get(key, {})
        for name in ("pitch_type", "release_pos_x", "release_pos_z", "plate_x", "plate_z"):
            assert row[f"prev_{name}"] == prior.get(name)
        if prior.get("pitch_type") is not None:
            expected[prior["pitch_type"], pitch["pitch_type"]].append(pitch["delta_run_exp"])
        previous[key] = pitch
    assert len(previous) == 1051
    pairs = mlb_sequence_run_value(sequence)
    assert pairs.height == len(expected)
    for before, after, value, n in pairs.iter_rows():
        observations = expected.pop((before, after))
        assert n == len(observations)
        known = [x for x in observations if x is not None]
        assert value == (pytest.approx(mean(known)) if known else None)


def test_ambiguous_or_missing_pitch_never_links_neighbors(pitches):
    pa = pitches.filter((pl.col("game_pk") == 744846) & (pl.col("at_bat_number") == 46))
    assert pa["pitch_type"].to_list() == ["SI", "SI", "SL", "SI"]
    # Replay the second observation twice, then omit it. In both cases
    # only the final SL -> SI transition is unambiguous.
    for replay in (pl.concat([pa, pa.slice(1, 1)]), pa.filter(pl.col("pitch_number") != 2)):
        sequence = add_sequence_features(pitch_features(replay))
        assert sequence.height == replay.height
        assert sequence["prev_pitch_type"].to_list() == [None] * (replay.height - 1) + ["SL"]
        assert mlb_sequence_run_value(sequence).rows() == [("SL", "SI", pa["delta_run_exp"][-1], 1)]


def test_velocity_reference_never_falls_back_to_another_pitch(pitches):
    starts = {}
    actual = add_velo_drop_from_start(pitches.reverse())
    for game, pitcher, speed, drop in actual.select(
        "game_pk", "pitcher", "release_speed", "velo_drop_from_start"
    ).iter_rows():
        initial = starts.setdefault((game, pitcher), speed)
        assert drop == (None if initial is None or speed is None else pytest.approx(initial - speed))
    assert len(starts) == 113
    assert starts[746381, 663321] is None
