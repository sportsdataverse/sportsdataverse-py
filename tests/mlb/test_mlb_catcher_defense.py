import polars as pl
import pytest

from sportsdataverse.mlb.mlb_catcher_defense import _loose_pitches, mlb_catcher_blocking, mlb_catcher_throwing


def _blocking_frame(*, use_des: bool = True):
    # 10 dirt pitches for catcher 1, all blocked (no WP/PB charged).
    # 10 dirt pitches for catcher 2, 5 blocked + 5 wild-pitches.
    n = 10
    plate_z = [1.0] * (n * 2)
    fielder_2 = [1] * n + [2] * n
    on_1b = [123] * (n * 2)
    data = {
        "plate_z": plate_z,
        "sz_top": [3.5] * (n * 2),
        "sz_bot": [1.5] * (n * 2),
        "fielder_2": fielder_2,
        "on_1b": on_1b,
    }
    if use_des:
        # Real-capture shape: WP is narrated in `des`, never a clean `events` value.
        des = [None] * n + [None] * 5 + ["Someone strikes out swinging. Wild pitch by pitcher X."] * 5
        data["des"] = des
    else:
        events = [None] * n + [None] * 5 + ["wild_pitch"] * 5
        data["events"] = events
    return pl.DataFrame(data)


def test_blocking_runs_catcher_ordering_and_schema():
    with pytest.warns(UserWarning, match="without `runners`"):
        out = mlb_catcher_blocking(_blocking_frame())
    assert out.schema["catcher_id"] == pl.Utf8
    assert set(out.columns) == {"catcher_id", "block_opps", "blocks_above_expected", "blocking_runs"}
    c1 = out.filter(pl.col("catcher_id") == "1").row(0, named=True)
    c2 = out.filter(pl.col("catcher_id") == "2").row(0, named=True)
    assert c1["block_opps"] == 10
    assert c2["block_opps"] == 10
    assert c1["blocking_runs"] > 0
    assert c1["blocking_runs"] > c2["blocking_runs"]


def test_blocking_runs_events_fallback_when_no_des():
    # Older feeds without `des` fall back to the `events` column.
    with pytest.warns(UserWarning, match="without `runners`"):
        out = mlb_catcher_blocking(_blocking_frame(use_des=False))
    c1 = out.filter(pl.col("catcher_id") == "1").row(0, named=True)
    c2 = out.filter(pl.col("catcher_id") == "2").row(0, named=True)
    assert c1["blocking_runs"] > c2["blocking_runs"]


def test_blocking_empty_input_returns_schema():
    out = mlb_catcher_blocking(pl.DataFrame(schema={"plate_z": pl.Float64}))
    assert out.height == 0
    assert set(out.columns) == {"catcher_id", "block_opps", "blocks_above_expected", "blocking_runs"}


def _real_game(game_pk: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    folder = "tests/fixtures/mlb_fielding"
    return tuple(
        pl.read_parquet(f"{folder}/{name}_2024.parquet").filter(pl.col("game_pk") == game_pk)
        for name in ("blocking_pitches", "loose_ball_runners")
    )


@pytest.mark.parametrize(
    ("game_pk", "at_bat_index", "expected"),
    [
        (744886, 14, [7, 8]),  # one runner moved up on two wild pitches in a row: from first, then from second
        (744836, 91, [4]),  # the batter reached on a passed third strike, so it is the last pitch
        (744958, 80, [1]),  # second to home on one wild pitch: the row starts at third, where nobody stood
        (745118, 50, [6]),  # two runners moved up two bases each on one pitch: one wild pitch, not three
    ],
)
def test_loose_balls_land_on_the_pitch_that_got_away(game_pk, at_bat_index, expected):
    pitches, runners = _real_game(game_pk)
    keyed = pitches.with_columns((pl.col("at_bat_number") - 1).alias("at_bat_index"))
    placed = _loose_pitches(keyed, runners).filter(pl.col("at_bat_index") == at_bat_index)
    assert sorted(placed["pitch_number"]) == expected


def test_blocking_refuses_runners_of_other_games():
    pitches, _ = _real_game(745118)
    _, runners = _real_game(745242)
    with pytest.raises(ValueError, match="none of the games"):
        mlb_catcher_blocking(pitches, runners)


def test_blocking_leaves_out_a_game_without_runners():
    # Counted, the other game would look like one without a wild pitch, and credit its catchers for it.
    pitches, runners = _real_game(745118)
    other, _ = _real_game(745242)
    with pytest.warns(UserWarning, match="left out 1 of 2 games"):
        out = mlb_catcher_blocking(pl.concat([pitches, other]), runners)
    assert out.sort("catcher_id").equals(mlb_catcher_blocking(pitches, runners).sort("catcher_id"))


def test_blocking_takes_float_runner_ids():
    # Savant's own CSV gives on_1b, on_2b and on_3b as floats.
    pitches, runners = _real_game(745118)
    floats = pitches.with_columns(pl.col("on_1b", "on_2b", "on_3b").cast(pl.Float64))
    assert (
        mlb_catcher_blocking(floats, runners)
        .sort("catcher_id")
        .equals(mlb_catcher_blocking(pitches, runners).sort("catcher_id"))
    )


def _throwing_inputs():
    # catcher 9 throws out 3/4 attempts; catcher 8 throws out 1/4 -- with a
    # catcher-independent (here: single-pool) expected CS rate, the better
    # thrower must score higher regardless of pop time.
    outcome = (["caught"] * 3 + ["success"] * 1) + (["caught"] * 1 + ["success"] * 3)
    catcher_id = (["9"] * 4) + (["8"] * 4)
    sb_attempts = pl.DataFrame({"catcher_id": catcher_id, "outcome": outcome})
    poptime = pl.DataFrame({"catcher_id": ["9", "8"], "pop_2b_sba": [1.90, 2.20]})
    return sb_attempts, poptime


def test_throwing_runs_better_thrower_higher():
    sb_attempts, poptime = _throwing_inputs()
    out = mlb_catcher_throwing(sb_attempts, poptime)
    assert out.schema["catcher_id"] == pl.Utf8
    assert set(out.columns) == {"catcher_id", "attempts", "cs_above_expected", "throwing_runs"}
    c9 = out.filter(pl.col("catcher_id") == "9").row(0, named=True)
    c8 = out.filter(pl.col("catcher_id") == "8").row(0, named=True)
    assert c9["attempts"] == 4 and c8["attempts"] == 4
    assert c9["throwing_runs"] > c8["throwing_runs"]


def test_throwing_dtype_guard_and_empty():
    _, poptime = _throwing_inputs()
    out = mlb_catcher_throwing(pl.DataFrame(schema={"catcher_id": pl.Utf8}), poptime)
    assert out.height == 0
    assert set(out.columns) == {"catcher_id", "attempts", "cs_above_expected", "throwing_runs"}


@pytest.mark.parametrize(("missing", "count"), [((), 22), (("on_2b", "on_3b"), 11), (("on_1b", "on_2b", "on_3b"), 2)])
def test_blocking_partial_base_coverage_preserves_reported_loose_balls(missing, count):
    # 268 pitches, including loose balls in PA 48 and 61 even without observable base occupancy.
    pitches = pl.read_parquet("tests/fixtures/mlb_fielding/pitches_2024-06.parquet").filter(pl.col("game_pk") == 746051)
    pitches = pitches.drop(missing).with_columns(pl.col("^on_[123]b$").fill_null(float("nan")))
    with pytest.warns(UserWarning, match="Missing runner columns" if missing else "without `runners`") as notes:
        out = mlb_catcher_blocking(pitches)
    assert ("Missing runner columns" in str(notes[0].message)) == bool(missing)
    assert out["block_opps"].sum() == count


def test_blocking_runner_movements_require_all_base_columns():
    pitches, runners = _real_game(745118)
    with pytest.raises(ValueError, match="on_2b"):
        mlb_catcher_blocking(pitches.drop("on_2b"), runners)
