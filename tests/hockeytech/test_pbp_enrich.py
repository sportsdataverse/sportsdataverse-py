"""Tests for pure PBP enrichment transforms: clock columns and coordinate transforms.

These are PURE frame->frame functions (no network) ported from fastRhockey's
``pwhl_pbp.R`` coordinate/clock logic.
"""

from __future__ import annotations

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.hockeytech._analytics import add_clock_columns
from tests.conftest import load_fixture

# ---------------------------------------------------------------------------
# Shared fixture helper
# ---------------------------------------------------------------------------


def _pbp():
    """Return parsed PBP for fixture game 42."""
    from sportsdataverse.hockeytech import _parsers as P

    return P.parse_pbp(load_fixture("hockeytech", "pwhl_pbp_42"), pbp_style="hockeytech_a", game_id=42)


# ---------------------------------------------------------------------------
# Clock columns -- add_clock_columns
# ---------------------------------------------------------------------------


def test_add_clock_columns_present():
    """All four clock columns must be present after enrichment."""
    from sportsdataverse.hockeytech._analytics import add_clock_columns

    out = add_clock_columns(_pbp())
    for col in ("minute_start", "second_start", "clock", "sec_from_start"):
        assert col in out.columns, f"Missing column: {col}"


def test_add_clock_columns_sec_from_start_nonneg():
    """sec_from_start must be non-negative for all non-null values."""
    from sportsdataverse.hockeytech._analytics import add_clock_columns

    out = add_clock_columns(_pbp())
    shots = out.filter(pl.col("event") == "shot")
    vals = shots["sec_from_start"].drop_nulls()
    assert vals.min() >= 0, f"Negative sec_from_start: {vals.min()}"


def test_add_clock_columns_sec_from_start_increases_within_period():
    """sec_from_start should be non-decreasing for shot/goal events within a period.

    Uses only shot/goal rows to avoid goalie_change events at 20:00 (end-of-period
    markers) that can appear after regular-time events.
    """
    from sportsdataverse.hockeytech._analytics import add_clock_columns

    out = add_clock_columns(_pbp())
    for period in ("1", "2", "3"):
        p = (
            out.filter(pl.col("period_of_game") == period)
            .filter(pl.col("event").is_in(["shot", "goal", "faceoff"]))
            .filter(pl.col("sec_from_start").is_not_null())
        )
        if p.height < 2:
            continue
        vals = p["sec_from_start"].to_list()
        diffs = [vals[i + 1] - vals[i] for i in range(len(vals) - 1)]
        assert all(d >= 0 for d in diffs), f"Period {period}: sec_from_start decreased: {diffs}"


def test_add_clock_columns_synthetic_period1_elapsed():
    """Deterministic check: elapsed 3:12 in period 1.

    minute_start=3, second_start=12
    clock = "16:48"  (20:00 - 3:12 = 16:48)
    sec_from_start = 3*60 + 12 = 192  (period 1, no offset)
    """
    from sportsdataverse.hockeytech._analytics import add_clock_columns

    df = pl.DataFrame(
        {
            "time_of_period": ["3:12"],
            "period_of_game": ["1"],
            "x_coord": [None],
            "y_coord": [None],
        },
        schema={
            "time_of_period": pl.Utf8,
            "period_of_game": pl.Utf8,
            "x_coord": pl.Float64,
            "y_coord": pl.Float64,
        },
    )
    out = add_clock_columns(df)
    assert out["minute_start"][0] == 3
    assert out["second_start"][0] == 12
    assert out["clock"][0] == "16:48"
    assert out["sec_from_start"][0] == 192


def test_add_clock_columns_synthetic_period2_offset():
    """Deterministic check: elapsed 0:00 in period 2 -> sec_from_start = 1200."""
    from sportsdataverse.hockeytech._analytics import add_clock_columns

    df = pl.DataFrame(
        {
            "time_of_period": ["0:00"],
            "period_of_game": ["2"],
            "x_coord": [None],
            "y_coord": [None],
        },
        schema={
            "time_of_period": pl.Utf8,
            "period_of_game": pl.Utf8,
            "x_coord": pl.Float64,
            "y_coord": pl.Float64,
        },
    )
    out = add_clock_columns(df)
    assert out["minute_start"][0] == 0
    assert out["second_start"][0] == 0
    assert out["clock"][0] == "20:00"
    assert out["sec_from_start"][0] == 1200  # period 2 offset = 1200


def test_add_clock_columns_synthetic_clock_boundary():
    """Deterministic check: elapsed 20:00 in period 1.

    The R formula produces minute = 19 - 20 = -1 for this edge case
    (a known quirk in the R source that we faithfully reproduce).
    sec_from_start = 20*60 + 0 = 1200.
    """
    from sportsdataverse.hockeytech._analytics import add_clock_columns

    df = pl.DataFrame(
        {
            "time_of_period": ["20:00"],
            "period_of_game": ["1"],
            "x_coord": [None],
            "y_coord": [None],
        },
        schema={
            "time_of_period": pl.Utf8,
            "period_of_game": pl.Utf8,
            "x_coord": pl.Float64,
            "y_coord": pl.Float64,
        },
    )
    out = add_clock_columns(df)
    assert out["minute_start"][0] == 20
    assert out["second_start"][0] == 0
    assert out["clock"][0] == "0:00"  # the R original read "-1:00"
    assert out["sec_from_start"][0] == 1200


def test_add_clock_columns_on_a_whole_minute_and_in_every_overtime():
    """3:00 played leaves 17:00, and a goal's row ("OT1") and a third overtime count from their own period."""
    plays = pl.DataFrame({"time_of_period": ["3:00", "1:30", "1:30", "0:05"], "period_of_game": ["1", "OT1", "4", "6"]})
    out = add_clock_columns(plays)
    assert out["clock"].to_list() == ["17:00", "18:30", "18:30", "19:55"]
    assert out["sec_from_start"].to_list() == [180, 3690, 3690, 6005]


def test_add_clock_columns_period3_offset():
    """Deterministic check: elapsed 1:30 in period 3 -> sec_from_start = 2490."""
    from sportsdataverse.hockeytech._analytics import add_clock_columns

    df = pl.DataFrame(
        {
            "time_of_period": ["1:30"],
            "period_of_game": ["3"],
            "x_coord": [None],
            "y_coord": [None],
        },
        schema={
            "time_of_period": pl.Utf8,
            "period_of_game": pl.Utf8,
            "x_coord": pl.Float64,
            "y_coord": pl.Float64,
        },
    )
    out = add_clock_columns(df)
    assert out["sec_from_start"][0] == 2400 + 90  # 2490


def test_add_clock_columns_empty_frame():
    """Empty frame returns the four clock columns (zero rows)."""
    from sportsdataverse.hockeytech._analytics import add_clock_columns

    df = pl.DataFrame(
        schema={
            "time_of_period": pl.Utf8,
            "period_of_game": pl.Utf8,
            "x_coord": pl.Float64,
            "y_coord": pl.Float64,
        }
    )
    out = add_clock_columns(df)
    for col in ("minute_start", "second_start", "clock", "sec_from_start"):
        assert col in out.columns
    assert out.height == 0


# ---------------------------------------------------------------------------
# Coordinate transforms -- add_coord_transforms
# ---------------------------------------------------------------------------


def test_add_coord_transforms_present():
    """All ten coordinate-transform columns must be present."""
    from sportsdataverse.hockeytech._analytics import add_coord_transforms

    out = add_coord_transforms(_pbp())
    for col in (
        "x_coord_original",
        "y_coord_original",
        "x_coord_neutral",
        "y_coord_neutral",
        "x_coord_fixed",
        "y_coord_fixed",
        "x_coord_right",
        "y_coord_right",
        "x_coord_vertical",
        "y_coord_vertical",
    ):
        assert col in out.columns, f"Missing column: {col}"


def test_a_goal_at_the_canvas_corner_has_no_location():
    """The AJHL gives goals (600, 300), a placeholder: it read as a real shot 43.9 ft out at 104.5 degrees."""
    from sportsdataverse.hockeytech import _parsers as P
    from sportsdataverse.hockeytech._analytics import add_coord_transforms, add_shot_distance_angle

    raw = P.parse_pbp(load_fixture("hockeytech", "ajhl_goals_18337"), pbp_style="hockeytech_b", game_id=18337)
    assert raw.filter((pl.col("x_coord") == 600) & (pl.col("y_coord") == 300)).height == 1
    raw = raw.with_columns(pl.lit(3, dtype=pl.Int64).alias("home_team_id"))
    out = add_shot_distance_angle(add_coord_transforms(raw))
    cols = [c for c in out.columns if "_coord" in c] + ["shot_distance", "shot_angle"]
    assert out.height == 3
    assert all(out[c].null_count() == 3 for c in cols), {c: out[c].to_list() for c in cols}


def test_add_coord_transforms_original_preserves_raw():
    """x_coord_original / y_coord_original must equal the raw x_coord / y_coord."""
    from sportsdataverse.hockeytech._analytics import add_coord_transforms

    raw = _pbp()
    out = add_coord_transforms(raw)
    raw_x = raw["x_coord"].drop_nulls().to_list()[:10]
    raw_y = raw["y_coord"].drop_nulls().to_list()[:10]
    out_x = out["x_coord_original"].drop_nulls().to_list()[:10]
    out_y = out["y_coord_original"].drop_nulls().to_list()[:10]
    assert out_x == raw_x, f"x_coord_original mismatch: {out_x} != {raw_x}"
    assert out_y == raw_y, f"y_coord_original mismatch: {out_y} != {raw_y}"


def test_add_coord_transforms_neutral_synthetic():
    """Deterministic check: neutral coords = raw - (300, 150)."""
    from sportsdataverse.hockeytech._analytics import add_coord_transforms

    df = pl.DataFrame(
        {
            "x_coord": [300.0],
            "y_coord": [150.0],
            "team_id": [None],
            "home_team_id": [None],
        },
        schema={
            "x_coord": pl.Float64,
            "y_coord": pl.Float64,
            "team_id": pl.Utf8,
            "home_team_id": pl.Utf8,
        },
    )
    out = add_coord_transforms(df)
    assert out["x_coord_neutral"][0] == pytest.approx(0.0)
    assert out["y_coord_neutral"][0] == pytest.approx(0.0)


def _one_event(ox: float, oy: float, team_id, home_team_id) -> pl.DataFrame:
    return pl.DataFrame(
        {"x_coord": [ox], "y_coord": [oy], "team_id": [team_id], "home_team_id": [home_team_id]},
        schema={"x_coord": pl.Float64, "y_coord": pl.Float64, "team_id": pl.Utf8, "home_team_id": pl.Utf8},
    )


def test_add_coord_transforms_centre_ice_is_origin_in_every_frame():
    """Canvas (300, 150) is center ice: (0, 0) in the fixed, right and vertical frames."""
    from sportsdataverse.hockeytech._analytics import add_coord_transforms

    for team in ("1", "3"):  # home, then visitor
        out = add_coord_transforms(_one_event(300.0, 150.0, team, "1")).row(0, named=True)
        for col in ("x_coord_fixed", "y_coord_fixed", "x_coord_right", "y_coord_right"):
            assert out[col] == pytest.approx(0.0), (team, col)
        assert out["x_coord_vertical"] == pytest.approx(0.0) and out["y_coord_vertical"] == pytest.approx(0.0)


def test_add_coord_transforms_rotations_home_and_visitor():
    """Canvas (60, 30) is x = -80, y = 34 ft: near the net the home team attacks (it shoots toward canvas x = 0).

    fixed = (-x, -y) for every event; right = home (-x, -y), visitor (x, y);
    vertical = (-y_right, x_right).
    """
    from sportsdataverse.hockeytech._analytics import add_coord_transforms

    home = add_coord_transforms(_one_event(60.0, 30.0, "1", "1")).row(0, named=True)
    away = add_coord_transforms(_one_event(60.0, 30.0, "3", "1")).row(0, named=True)
    for out in (home, away):
        assert (out["x_coord_fixed"], out["y_coord_fixed"]) == (pytest.approx(80.0), pytest.approx(-34.0))
    assert (home["x_coord_right"], home["y_coord_right"]) == (pytest.approx(80.0), pytest.approx(-34.0))
    assert (away["x_coord_right"], away["y_coord_right"]) == (pytest.approx(-80.0), pytest.approx(34.0))
    assert (home["x_coord_vertical"], home["y_coord_vertical"]) == (pytest.approx(34.0), pytest.approx(80.0))


def test_add_coord_transforms_unknown_side_is_null():
    """No team (faceoffs) or no home team id: the right and vertical frames are null, fixed is not."""
    from sportsdataverse.hockeytech._analytics import add_coord_transforms

    out = add_coord_transforms(_one_event(60.0, 30.0, None, "1")).row(0, named=True)
    assert out["x_coord_fixed"] == pytest.approx(80.0)
    assert all(out[c] is None for c in ("x_coord_right", "y_coord_right", "x_coord_vertical", "y_coord_vertical"))
    no_home = add_coord_transforms(_one_event(60.0, 30.0, "1", "1").drop("home_team_id")).row(0, named=True)
    assert no_home["x_coord_right"] is None and no_home["x_coord_fixed"] == pytest.approx(80.0)
    # enrich_pbp's home_team_id is "" when the game summary is unavailable
    empty = add_coord_transforms(_one_event(60.0, 30.0, "1", "")).row(0, named=True)
    assert empty["x_coord_right"] is None and empty["y_coord_vertical"] is None


def test_add_coord_transforms_real_game_keeps_every_shot_on_the_rink():
    """PWHL game 42: every shot and goal inside the rink in each frame; both teams attack +x when right."""
    from sportsdataverse.hockeytech import _parsers as P
    from sportsdataverse.hockeytech._analytics import enrich_pbp

    df = enrich_pbp(
        P.parse_pbp(load_fixture("hockeytech", "pwhl_pbp_42"), game_id=42),
        "pwhl",
        42,
        meta_payload=load_fixture("hockeytech", "pwhl_game_summary_42"),
        shifts_payload=load_fixture("hockeytech", "pwhl_gameshifts_42"),
    )
    shots = df.filter(pl.col("event").is_in(["shot", "goal"]) & pl.col("x_coord_original").is_not_null())
    shots = shots.with_columns(home=pl.col("team_id").cast(pl.Utf8) == pl.col("home_team_id").cast(pl.Utf8))
    assert shots["home"].sum() > 0 and (~shots["home"]).sum() > 0
    for col, lim in [("x_coord_fixed", 100), ("x_coord_right", 100), ("y_coord_vertical", 100),
                     ("y_coord_fixed", 42.5), ("y_coord_right", 42.5), ("x_coord_vertical", 42.5)]:  # fmt: skip
        assert shots[col].abs().max() <= lim, col
    med = shots.group_by("home").agg(pl.col("x_coord_right").median(), fixed=pl.col("x_coord_fixed").median())
    by = {r["home"]: r for r in med.iter_rows(named=True)}
    assert by[True]["x_coord_right"] > 0 and by[False]["x_coord_right"] > 0
    assert by[True]["fixed"] > 0 > by[False]["fixed"]
    # Faceoffs carry no team: their side is unknown, so the right frame is null but fixed is not.
    fo = df.filter((pl.col("event") == "faceoff") & pl.col("x_coord_original").is_not_null())
    assert fo.height > 0 and fo["x_coord_right"].is_null().all() and fo["x_coord_fixed"].is_not_null().all()


def test_enrich_pbp_coords_match_fastrhockey_oracle():
    """PWHL game 42: x_coord / y_coord are feet, cell for cell with fastRhockey's live ``pwhl_pbp(42)``.

    Oracle: ``r_pwhl_pbp_42_coords.csv`` (fastRhockey 122a6dac, R 4.6.1, live 2026-11-01), every row
    with a raw coordinate; ``pwhl_pbp_42_live.json`` is the gameCenterPlayByPlay body that R parsed
    (provenance in ``tests/fixtures/hockeytech/README.md``).
    """
    from sportsdataverse.hockeytech import _parsers as P
    from sportsdataverse.hockeytech._analytics import add_coord_transforms, enrich_pbp
    from tests.conftest import FIXTURES_ROOT

    py = enrich_pbp(
        P.parse_pbp(load_fixture("hockeytech", "pwhl_pbp_42_live"), pbp_style="hockeytech_a", game_id=42),
        "pwhl",
        42,
        meta_payload=load_fixture("hockeytech", "pwhl_game_summary_42"),
        shifts_payload=load_fixture("hockeytech", "pwhl_gameshifts_42"),
    ).with_row_index("row")
    r = pl.read_csv(FIXTURES_ROOT / "hockeytech" / "r_pwhl_pbp_42_coords.csv", null_values="NA")
    assert r.height == 164 and r["x_coord"].abs().max() <= 100 < r["x_coord_original"].max()
    missing = py.filter(pl.col("x_coord_original").is_null())  # the 9 events with no coordinate stay null
    assert missing.height == py.height - 164 == 9

    # Team orientation stays constant across periods. Read the original canvas
    # again, even on a frame that already carries the feet and right-facing axes.
    assert py["period_of_game"].n_unique() >= 3
    assert py["team_id"].drop_nulls().n_unique() == 2
    assert add_coord_transforms(py).equals(py)
    for col in ("x_coord", "y_coord", "x_coord_neutral", "y_coord_neutral", "x_coord_fixed", "y_coord_fixed",
                "x_coord_right", "y_coord_right", "x_coord_vertical", "y_coord_vertical", "y_coord_original"):  # fmt: skip
        assert missing[col].is_null().all(), col
    py = py.filter(pl.col("x_coord_original").is_not_null()).with_columns(pl.col("row").cast(pl.Int64))
    assert py["row"].to_list() == r["row"].to_list()
    assert py["event"].to_list() == r["event"].to_list()
    for col in ("x_coord_original", "y_coord_original", "x_coord", "y_coord", "x_coord_neutral", "y_coord_neutral",
                "x_coord_fixed", "y_coord_fixed", "x_coord_right", "y_coord_right", "x_coord_vertical",
                "y_coord_vertical", "shot_distance", "shot_angle"):  # fmt: skip
        got, want = py[col].to_list(), r[col].cast(pl.Float64).to_list()
        assert [g is None for g in got] == [w is None for w in want], col
        assert [g for g in got if g is not None] == pytest.approx([w for w in want if w is not None], abs=1e-9), col
    assert py["scoring_chance"].to_list() == r["scoring_chance"].to_list()


@pytest.mark.parametrize(
    ("stem", "league", "game_id", "style", "meta", "shifts"),
    [
        ("pwhl_pbp_42", "pwhl", 42, "hockeytech_a", "pwhl_game_summary_42", "pwhl_gameshifts_42"),
        ("ohl_pbp_27225", "ohl", 27225, "hockeytech_b", None, None),
    ],
)
def test_enrich_pbp_shot_geometry_unchanged_by_feet_x_coord(stem, league, game_id, style, meta, shifts):
    """x_coord / y_coord in feet leave shot_distance / shot_angle / scoring_chance exactly as before.

    Before the feet overwrite, enrich_pbp scored geometry on a copy converted from ``*_original``; that
    "before" path is rebuilt here and must match the shipped columns bit for bit, in both dialects.
    """
    from sportsdataverse.hockeytech import _parsers as P
    from sportsdataverse.hockeytech._analytics import add_shot_distance_angle, enrich_pbp, scoring_chances

    out = enrich_pbp(
        P.parse_pbp(load_fixture("hockeytech", stem), pbp_style=style, game_id=game_id),
        league,
        game_id,
        meta_payload=load_fixture("hockeytech", meta) if meta else {},
        shifts_payload=load_fixture("hockeytech", shifts) if shifts else {},
    )
    geo = ["shot_distance", "shot_angle", "scoring_chance"]
    before = scoring_chances(
        add_shot_distance_angle(
            out.drop(geo).with_columns(
                x_coord=pl.col("x_coord_original") / 3.0 - 100.0,
                y_coord=42.5 - (pl.col("y_coord_original") * 85.0 / 300.0),
            )
        )
    )
    assert out["shot_distance"].drop_nulls().len() > 50
    assert out.select(geo).equals(before.select(geo))


def test_add_coord_transforms_is_idempotent():
    """A second pass rebuilds from *_original: twice equals once (feet x_coord is never re-read as pixels)."""
    from sportsdataverse.hockeytech._analytics import add_coord_transforms

    raw = _pbp().with_columns(
        home_team_id=pl.lit("3"), team_id=pl.col("team_id").cast(pl.Utf8)
    )  # home side known -> right/vertical populated
    once = add_coord_transforms(raw)
    assert once["x_coord"].abs().max() <= 100 < once["x_coord_original"].max()
    assert add_coord_transforms(once).equals(once)
    # A freshly parsed frame stacked onto a transformed one: each row keeps its own canvas.
    mixed = add_coord_transforms(pl.concat([once, raw], how="diagonal_relaxed"))
    assert mixed.height == 2 * once.height
    assert mixed.head(once.height).equals(once)
    assert mixed.tail(once.height).equals(once)


def test_add_coord_transforms_empty_frame():
    """Empty frame returns all ten coord columns (zero rows)."""
    from sportsdataverse.hockeytech._analytics import add_coord_transforms

    df = pl.DataFrame(
        schema={
            "x_coord": pl.Float64,
            "y_coord": pl.Float64,
            "team_id": pl.Utf8,
            "home_team_id": pl.Utf8,
        }
    )
    out = add_coord_transforms(df)
    for col in (
        "x_coord_original",
        "y_coord_original",
        "x_coord_neutral",
        "y_coord_neutral",
        "x_coord_fixed",
        "y_coord_fixed",
        "x_coord_right",
        "y_coord_right",
        "x_coord_vertical",
        "y_coord_vertical",
    ):
        assert col in out.columns, f"Missing column: {col}"
    assert out.height == 0
    capture = _pbp()
    full = add_coord_transforms(capture)
    empty = add_coord_transforms(capture.head(0))
    assert empty.columns == full.columns
    # Without events the original input types survive. All ten derived
    # columns must still be present in the same order and have float types.
    assert empty.select(capture.columns).schema == capture.schema
    derived = [name for name in full.columns if name not in capture.columns]
    assert len(derived) == 10
    assert empty.select(derived).schema == full.select(derived).schema


def test_add_coord_transforms_null_coords_passthrough():
    """Rows with null x_coord/y_coord produce null in all transformed coord columns."""
    from sportsdataverse.hockeytech._analytics import add_coord_transforms

    df = pl.DataFrame(
        {
            "x_coord": [None],
            "y_coord": [None],
            "team_id": ["1"],
            "home_team_id": ["1"],
        },
        schema={
            "x_coord": pl.Float64,
            "y_coord": pl.Float64,
            "team_id": pl.Utf8,
            "home_team_id": pl.Utf8,
        },
    )
    out = add_coord_transforms(df)
    for col in (
        "x_coord_original",
        "y_coord_original",
        "x_coord_neutral",
        "y_coord_neutral",
        "x_coord_fixed",
        "y_coord_fixed",
        "x_coord_right",
        "y_coord_right",
        "x_coord_vertical",
        "y_coord_vertical",
    ):
        assert out[col][0] is None, f"Expected null for {col} on null-coord row"


def test_add_coord_transforms_shots_populated_on_real_data():
    """Shot rows in game 42 should have non-null coord transforms (shots have coords)."""
    from sportsdataverse.hockeytech._analytics import add_coord_transforms

    out = add_coord_transforms(_pbp())
    shots = out.filter(pl.col("event") == "shot")
    # All shots should have x_coord_original populated
    assert shots["x_coord_original"].drop_nulls().len() == shots.height
    assert shots["y_coord_original"].drop_nulls().len() == shots.height


@pytest.mark.parametrize("payload", [{}, None, {"GC": {"Pxpverbose": []}}])
def test_empty_schema_enrich_pbp_on_a_game_with_no_plays(payload):
    """B-GB-09: a game with no plays is the documented pbp table with zero rows (no phantom row on polars 1.x)."""
    from sportsdataverse.hockeytech import _parsers as P
    from sportsdataverse.hockeytech._analytics import enrich_pbp
    from tests.conftest import documented_schema

    df = P.parse_pbp(payload, game_id=42)
    meta, shifts = load_fixture("hockeytech", "pwhl_game_summary_42"), load_fixture("hockeytech", "pwhl_gameshifts_42")
    out = enrich_pbp(df, "pwhl", 42, meta_payload=meta, shifts_payload=shifts)
    assert out.height == 0 and dict(out.schema) == documented_schema("autodoc/pwhl/pwhl_pbp")
    pdf = enrich_pbp(df, "pwhl", 42, meta_payload=meta, shifts_payload=shifts, return_as_pandas=True)
    assert isinstance(pdf, pd.DataFrame) and len(pdf) == 0
    assert list(pdf.columns) == list(documented_schema("autodoc/pwhl/pwhl_pbp"))


def test_empty_schema_enrich_pbp_zero_rows_with_columns_and_real_games_stack():
    """R978-4/-6: a game whose plays all filter out (zero rows, parser columns) is the documented table too, and
    a no-play game, a PWHL game and an OHL game (the other payload dialect) stack vertically."""
    from sportsdataverse.hockeytech import _parsers as P
    from sportsdataverse.hockeytech._analytics import enrich_pbp
    from tests.conftest import documented_schema

    meta, shifts = load_fixture("hockeytech", "pwhl_game_summary_42"), load_fixture("hockeytech", "pwhl_gameshifts_42")
    played = enrich_pbp(_pbp(), "pwhl", 42, meta_payload=meta, shifts_payload=shifts)
    none = enrich_pbp(_pbp().head(0), "pwhl", 42, meta_payload=meta, shifts_payload=shifts)
    ohl = P.parse_pbp(load_fixture("hockeytech", "ohl_pbp_27225"), pbp_style="hockeytech_b", game_id=27225)
    other = enrich_pbp(ohl, "ohl", 27225, meta_payload={}, shifts_payload={})
    want = documented_schema("autodoc/pwhl/pwhl_pbp")
    assert none.height == 0 and dict(none.schema) == want
    assert dict(played.schema) == want
    assert played.columns == other.columns
    assert pl.concat([played, none, other], how="vertical_relaxed").height == played.height + other.height


def test_enriched_pbp_ids_int64():
    """B-H5 (task 5.2): the enriched pbp (``<lg>_pbp``) carries every id Int64, the parser's and the game-summary
    meta's alike; an OHL game with no summary has null meta ids, not ``""``."""
    from sportsdataverse.hockeytech import _parsers as P
    from sportsdataverse.hockeytech._analytics import enrich_pbp

    meta, shifts = load_fixture("hockeytech", "pwhl_game_summary_42"), load_fixture("hockeytech", "pwhl_gameshifts_42")
    played = enrich_pbp(_pbp(), "pwhl", 42, meta_payload=meta, shifts_payload=shifts)
    ohl = P.parse_pbp(load_fixture("hockeytech", "ohl_pbp_27225"), pbp_style="hockeytech_b", game_id=27225)
    other = enrich_pbp(ohl, "ohl", 27225, meta_payload={}, shifts_payload={})
    for df in (played, other):
        ids = {c: df.schema[c] for c in df.columns if c == "id" or c.endswith("_id")}
        assert {"game_id", "team_id", "player_id", "home_team_id", "away_team_id", "game_season_id"} <= set(ids)
        assert {c: t for c, t in ids.items() if t != pl.Int64} == {}
    assert played["home_team_id"].null_count() == 0 and other["home_team_id"].null_count() == other.height


def test_enriched_pbp_pandas_ids_are_nullable_int64():
    """R988-2: ``<lg>_pbp(..., return_as_pandas=True)`` turned the null-bearing ``team_id`` / ``player_team_id`` into
    float64 (``1.0``) and an OHL game with no summary got an all-NaN ``home_team_id``; the ids are pandas' nullable
    ``Int64``, the same values as the polars frame."""
    import pandas as pd

    from sportsdataverse.hockeytech import _parsers as P
    from sportsdataverse.hockeytech._analytics import enrich_pbp

    meta, shifts = load_fixture("hockeytech", "pwhl_game_summary_42"), load_fixture("hockeytech", "pwhl_gameshifts_42")
    ohl = P.parse_pbp(load_fixture("hockeytech", "ohl_pbp_27225"), pbp_style="hockeytech_b", game_id=27225)
    for args, kw in (
        ((_pbp(), "pwhl", 42), {"meta_payload": meta, "shifts_payload": shifts}),
        ((ohl, "ohl", 27225), {"meta_payload": {}, "shifts_payload": {}}),
    ):
        df = enrich_pbp(*args, **kw)
        pdf = enrich_pbp(*args, return_as_pandas=True, **kw)
        ids = [c for c, t in df.schema.items() if t == pl.Int64 and (c == "id" or c.endswith("_id"))]
        assert {"team_id", "home_team_id"} <= set(ids)
        assert {c: str(pdf[c].dtype) for c in ids} == dict.fromkeys(ids, "Int64")
        assert [None if v is pd.NA else int(v) for v in pdf["team_id"]] == df["team_id"].to_list()


def test_missing_penalty_length_does_not_shift_later_power_play_windows():
    """A gap in game 42 must not make the next valid penalty index a missing interval."""
    from sportsdataverse.hockeytech._analytics import backfill_power_play, enrich_pbp

    game = enrich_pbp(
        _pbp(),
        "pwhl",
        42,
        meta_payload=load_fixture("hockeytech", "pwhl_game_summary_42"),
        shifts_payload=load_fixture("hockeytech", "pwhl_gameshifts_42"),
    )
    # Clear derived flags on events to exercise the backfill again from the recorded penalties.
    action = pl.col("event").is_in(["shot", "faceoff"])
    game = game.with_columns(
        pl.when(action).then(None).otherwise(pl.col(c)).alias(c) for c in ("power_play", "short_handed")
    )
    missing = (pl.col("sec_from_start") == 1610) & (pl.col("event") == "penalty")
    assert game.filter(missing).height == 1
    damaged = game.with_columns(pl.when(missing).then(None).otherwise(pl.col("penalty_length")).alias("penalty_length"))
    actual = backfill_power_play(damaged)
    assert actual.height == game.height
    assert actual.filter(~missing).equals(backfill_power_play(game.filter(~missing)))
    assert actual.filter(action & (pl.col("sec_from_start") > 2674) & (pl.col("power_play") == "1")).height
