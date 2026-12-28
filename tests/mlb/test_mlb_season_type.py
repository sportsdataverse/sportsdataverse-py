"""Season-type selection for the MLB model builders (regular season vs postseason).

Every builder on the whole-year Savant pull selects its season type by Savant's
``game_type``: ``regular`` is ``R`` only, ``postseason`` is ``F``/``D``/``L``/``W``,
and spring training (``S``), exhibitions (``E``) and the All-Star Game (``A``)
belong to neither. The fixture is real Savant rows (12 games of 2025, every
game type; see ``tests/fixtures/mlb_statcast/README.md``), never synthetic.
"""

from __future__ import annotations

import warnings


import numpy as np
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.mlb.mlb_catcher_framing import mlb_catcher_framing
from sportsdataverse.mlb.mlb_command_plus import mlb_command_plus
from sportsdataverse.mlb.mlb_expected_home_runs import mlb_expected_home_runs
from sportsdataverse.mlb.mlb_expected_stats import mlb_expected_stats
from sportsdataverse.mlb.mlb_fielding_oaa import _prepare_oaa_frame, mlb_fielding_oaa
from sportsdataverse.mlb.mlb_hitting_constants import (
    MLB_SEASON_TYPE_GAME_TYPES,
    filter_season_type,
    season_type_fit_frame,
)
from sportsdataverse.mlb.mlb_pitch_era import mlb_pitch_era, siera_like, x_era
from sportsdataverse.mlb.mlb_pitch_features import pitch_features
from sportsdataverse.mlb.mlb_stuff_plus import STUFF_FEATURES, mlb_stuff_plus

# The game-types fixture is a sample with more postseason than regular-season
# rows; a real season has ~50x more regular-season rows, so the thin-fit warning
# does not apply to it (test_a_healthy_frame_does_not_warn pins the other side).
pytestmark = pytest.mark.filterwarnings("ignore:season_type='postseason'. the regular-season fit has")

FIXTURE = "tests/fixtures/mlb_statcast/search_game_types_2025.parquet"
POSTSEASON = ["F", "D", "L", "W"]
NEITHER = ["S", "E", "A"]
#: park factors are only a multiplier on xHR; a flat 100 keeps the test offline.
FLAT_PARKS = pl.DataFrame({"team_id": [108], "hr_factor": [100.0]})


@pytest.fixture(scope="module")
def pitches() -> pl.DataFrame:
    return pl.read_parquet(FIXTURE)


def _puller(frame: pl.DataFrame):
    return lambda start_dt, end_dt, **kw: frame


def _pa_end(frame: pl.DataFrame) -> pl.DataFrame:
    return frame.filter(pl.col("events").is_not_null() & (pl.col("events") != ""))


def _of(frame: pl.DataFrame, codes) -> pl.DataFrame:
    return frame.filter(pl.col("game_type").is_in(list(codes)))


def test_fixture_holds_every_game_type(pitches: pl.DataFrame) -> None:
    assert set(pitches["game_type"].unique()) == {"S", "E", "R", "A", "F", "D", "L", "W"}


def test_season_type_mapping() -> None:
    assert MLB_SEASON_TYPE_GAME_TYPES == {"regular": ("R",), "postseason": ("F", "D", "L", "W")}


def test_regular_excludes_every_other_game_type(pitches: pl.DataFrame) -> None:
    reg = filter_season_type(pitches)
    assert set(reg["game_type"].unique()) == {"R"}
    assert reg.height == _of(pitches, ["R"]).height
    assert reg.columns == pitches.columns


def test_postseason_holds_only_postseason_game_types(pitches: pl.DataFrame) -> None:
    post = filter_season_type(pitches, "postseason")
    assert set(post["game_type"].unique()) == set(POSTSEASON)
    assert post.height == _of(pitches, POSTSEASON).height
    # spring training, exhibition and All-Star rows are in neither table
    both = filter_season_type(pitches).height + post.height
    assert both == pitches.height - _of(pitches, NEITHER).height


def test_unknown_season_type_raises(pitches: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match="unknown season_type"):
        filter_season_type(pitches, "spring")
    with pytest.raises(ValueError, match="unknown season_type"):
        mlb_expected_stats("2025-01-01", "2025-12-01", puller=_puller(pitches), season_type="playoffs")


def _builders():
    return {
        "filter_season_type": lambda f: filter_season_type(f),
        "mlb_expected_stats": lambda f: mlb_expected_stats("2025-01-01", "2025-12-01", puller=_puller(f)),
        "mlb_expected_home_runs": lambda f: mlb_expected_home_runs(
            "2025-01-01", "2025-12-01", puller=_puller(f), park_factors=FLAT_PARKS
        ),
        "mlb_stuff_plus": lambda f: mlb_stuff_plus(pitch_features(f), level="arsenal"),
        "mlb_command_plus": lambda f: mlb_command_plus(pitch_features(f), level="pitcher"),
        "x_era": lambda f: x_era(f, 2025),
        "siera_like": lambda f: siera_like(f, 2025),
        "mlb_pitch_era": lambda f: mlb_pitch_era(f, 2025),
        "mlb_fielding_oaa": lambda f: mlb_fielding_oaa(f.filter(pl.col("type") == "X")),
        "mlb_catcher_framing": lambda f: mlb_catcher_framing(f),
    }


@pytest.mark.parametrize("name", list(_builders()))
def test_missing_game_type_column_raises(pitches: pl.DataFrame, name: str) -> None:
    with pytest.raises(ValueError, match="game_type"):
        _builders()[name](pitches.drop("game_type"))


def test_expected_stats_regular_pa_equals_regular_pa_enders(pitches: pl.DataFrame) -> None:
    out = mlb_expected_stats("2025-01-01", "2025-12-01", puller=_puller(pitches))
    want = _pa_end(_of(pitches, ["R"]))
    assert out["pa"].sum() == want.height == 234
    assert set(out["batter"]) == set(want["batter"])


def test_expected_stats_postseason_pa_equals_postseason_pa_enders(pitches: pl.DataFrame) -> None:
    out = mlb_expected_stats("2025-01-01", "2025-12-01", puller=_puller(pitches), season_type="postseason")
    want = _pa_end(_of(pitches, POSTSEASON))
    assert out["pa"].sum() == want.height == 295
    assert set(out["batter"]) == set(want["batter"])


def test_expected_stats_postseason_scores_against_the_regular_season_grid(pitches: pl.DataFrame) -> None:
    """Dropping S/E/A rows leaves the postseason table unchanged; dropping the
    regular season changes it (the grid is fit on R) and warns."""
    full = mlb_expected_stats("2025-01-01", "2025-12-01", puller=_puller(pitches), season_type="postseason")
    no_spring = pitches.filter(~pl.col("game_type").is_in(NEITHER))
    same = mlb_expected_stats("2025-01-01", "2025-12-01", puller=_puller(no_spring), season_type="postseason")
    assert full.sort("batter").equals(same.sort("batter"))
    post_only = _of(pitches, POSTSEASON)
    with pytest.warns(UserWarning, match="no regular-season"):
        own = mlb_expected_stats("2025-01-01", "2025-12-01", puller=_puller(post_only), season_type="postseason")
    assert own["pa"].sum() == full["pa"].sum()
    assert not np.allclose(own.sort("batter")["xwoba"].to_numpy(), full.sort("batter")["xwoba"].to_numpy())


def test_expected_home_runs_count_only_the_season_type(pitches: pl.DataFrame) -> None:
    for season_type, codes in (("regular", ["R"]), ("postseason", POSTSEASON)):
        out = mlb_expected_home_runs(
            "2025-01-01", "2025-12-01", puller=_puller(pitches), park_factors=FLAT_PARKS, season_type=season_type
        )
        hrs = _of(pitches, codes).filter(
            (pl.col("type") == "X")
            & (pl.col("events") == "home_run")
            & pl.col("launch_speed").is_not_null()
            & pl.col("launch_angle").is_not_null()
            & pl.col("hc_x").is_not_null()
        )
        assert out["hr"].sum() == hrs.height
        assert set(out["batter"]) <= set(_of(pitches, codes)["batter"])


def test_expected_home_runs_postseason_scores_against_the_regular_season_grid(pitches: pl.DataFrame) -> None:
    """The xHR grid is fit on R rows: dropping S/E/A leaves the postseason table
    unchanged, dropping the regular season changes it and warns."""

    def xhr(frame):
        return mlb_expected_home_runs(
            "2025-01-01", "2025-12-01", puller=_puller(frame), park_factors=FLAT_PARKS, season_type="postseason"
        ).sort("batter")

    full = xhr(pitches)
    assert full.equals(xhr(pitches.filter(~pl.col("game_type").is_in(NEITHER))))
    with pytest.warns(UserWarning, match="no regular-season"):
        own = xhr(_of(pitches, POSTSEASON))
    assert own["hr"].sum() == full["hr"].sum()
    assert not own.equals(full)


def test_stuff_and_command_plus_score_only_the_season_type(pitches: pl.DataFrame) -> None:
    feats = pitch_features(pitches)
    for season_type, codes in (("regular", ["R"]), ("postseason", POSTSEASON)):
        scoreable = _of(feats, codes).filter(pl.all_horizontal([pl.col(c).is_not_null() for c in STUFF_FEATURES]))
        stuff = mlb_stuff_plus(feats, season_type=season_type)
        assert stuff.height == scoreable.height
        # scoring the whole frame equals scoring the season type's rows alone, so
        # no other game type's pitcher or pitch reaches the table
        only = _of(feats, codes)
        for level, fn in (("pitcher", mlb_command_plus), ("arsenal", mlb_stuff_plus)):
            whole = fn(feats, level=level, season_type=season_type)
            alone = fn(only, level=level, season_type=season_type)
            assert set(whole["pitcher"]) == set(alone["pitcher"]), (level, season_type)
            assert whole.height == alone.height, (level, season_type)
        assert set(_of(feats, NEITHER)["pitcher"]) - set(only["pitcher"]), "fixture needs a pitcher outside the type"


def _tracked(frame: pl.DataFrame) -> pl.DataFrame:
    return frame.filter(pl.col("release_speed").is_not_null())


def test_pitch_features_regular_baseline_ignores_exhibition_pitches(pitches: pl.DataFrame) -> None:
    """A pitcher's regular-season z-scores must not move when exhibition pitches
    of his (with tracking data) are in the same frame. The fixture's spring
    training rows carry no tracking data, so exhibition rows stand in."""
    reg = _of(pitches, ["R"])
    pid = reg["pitcher"].mode()[0]
    extra = _tracked(_of(pitches, ["E"])).with_columns(pl.lit(pid).cast(reg["pitcher"].dtype).alias("pitcher"))
    assert extra.height > 0
    key = ["game_pk", "at_bat_number", "pitch_number"]
    whole = _of(pitch_features(pl.concat([reg, extra])), ["R"]).sort(key)
    alone = pitch_features(reg).sort(key)
    for z in STUFF_FEATURES:
        np.testing.assert_allclose(whole[z].to_numpy(), alone[z].to_numpy(), rtol=0, atol=1e-12)


# 2025 has no committed league baseline yet; the nearest season stands in (a UserWarning).
@pytest.mark.filterwarnings("ignore:No committed pitching baseline")
def test_x_era_and_siera_use_only_the_season_type(pitches: pl.DataFrame) -> None:
    for season_type, codes in (("regular", ["R"]), ("postseason", POSTSEASON)):
        rows = _of(pitches, codes)
        want = (
            rows.filter(pl.col("estimated_woba_using_speedangle").is_not_null())
            .group_by("pitcher")
            .agg(pl.col("estimated_woba_using_speedangle").mean().alias("want"))
        )
        got = x_era(pitches, 2025, season_type=season_type).join(want, on="pitcher", how="full", coalesce=True)
        assert got.height == want.height
        np.testing.assert_allclose(got["x_woba"].to_numpy(), got["want"].to_numpy())
        siera = siera_like(pitches, 2025, season_type=season_type)
        assert set(siera["pitcher"]) == set(_pa_end(rows)["pitcher"])
        assert mlb_pitch_era(pitches, 2025, season_type=season_type).height == max(siera.height, want.height)


def test_fielding_oaa_opportunities_cover_only_the_season_type(pitches: pl.DataFrame) -> None:
    bip = pitches.filter(pl.col("type") == "X")
    for season_type, codes in (("regular", ["R"]), ("postseason", POSTSEASON)):
        want = _prepare_oaa_frame(_of(bip, codes)).height
        oaa = mlb_fielding_oaa(bip, season_type=season_type)
        assert oaa["opportunities"].sum() == want
        split = mlb_fielding_oaa(bip, by_direction=True, season_type=season_type)
        assert split["opportunities"].sum() == want
        assert split["oaa"].sum() == pytest.approx(oaa["oaa"].sum())


def test_fielding_oaa_postseason_scores_against_the_regular_season_fit(pitches: pl.DataFrame) -> None:
    bip = pitches.filter(pl.col("type") == "X")
    full = mlb_fielding_oaa(bip, season_type="postseason", min_fit=20).sort("fielder_id", "position")
    no_spring = mlb_fielding_oaa(
        bip.filter(~pl.col("game_type").is_in(NEITHER)), season_type="postseason", min_fit=20
    ).sort("fielder_id", "position")
    assert full.equals(no_spring)
    with pytest.warns(UserWarning, match="no regular-season"):
        own = mlb_fielding_oaa(_of(bip, POSTSEASON), season_type="postseason", min_fit=20)
    own = own.sort("fielder_id", "position")
    assert own["opportunities"].to_list() == full["opportunities"].to_list()
    assert not np.allclose(own["oaa"].to_numpy(), full["oaa"].to_numpy())


def test_fielding_oaa_missing_fit_position_uses_its_own_postseason_landing_spots(pitches: pl.DataFrame) -> None:
    bip = pitches.filter(pl.col("type") == "X")
    # Withhold only regular-season center field, leaving every other position in the fit.
    partial = bip.filter(~((pl.col("game_type") == "R") & (pl.col("hit_location") == 8)))
    with pytest.warns(UserWarning, match="position 8 has no regular-season fit rows"):
        split = mlb_fielding_oaa(partial, season_type="postseason", by_direction=True)
    with pytest.warns(UserWarning, match="no regular-season"):
        own = mlb_fielding_oaa(_of(bip, POSTSEASON), season_type="postseason", by_direction=True)

    center = split.filter(pl.col("position") == 8).sort("fielder_id", "direction")
    assert center["opportunities"].sum() == 33
    assert set(center["direction"]) == {"in", "back", "lateral"}
    assert_frame_equal(
        center,
        own.filter(pl.col("position") == 8).sort("fielder_id", "direction"),
        check_exact=False,
        rel_tol=0.0,
        abs_tol=1e-12,
    )
    assert center["oaa"].sum() == pytest.approx(0.0)


def test_catcher_framing_shadow_limits_change_credit_but_keep_each_catchers_workload(pitches: pl.DataFrame) -> None:
    full = mlb_catcher_framing(pitches).sort("catcher_id")
    narrow = mlb_catcher_framing(pitches, shadow_lo=0.4, shadow_hi=0.6).sort("catcher_id")
    workload = ["catcher_id", "abs_era", "takes"]
    assert narrow.select(workload).equals(full.select(workload))
    for column in ("framing_runs", "strikes_gained"):
        assert not np.allclose(narrow[column].to_numpy(), full[column].to_numpy())
        assert narrow[column].sum() == pytest.approx(0.0)


def test_catcher_framing_takes_cover_only_the_season_type(pitches: pl.DataFrame) -> None:
    zone = ["plate_x", "plate_z", "sz_top", "sz_bot"]
    for season_type, codes in (("regular", ["R"]), ("postseason", POSTSEASON)):
        takes = _of(pitches, codes).filter(
            pl.col("description").is_in(["called_strike", "ball"])
            & pl.all_horizontal([pl.col(c).is_not_null() for c in zone])
        )
        out = mlb_catcher_framing(pitches, season_type=season_type)
        assert out["takes"].sum() == takes.height
        assert set(out["catcher_id"]) == {str(c) for c in takes["fielder_2"].unique()}


def test_catcher_framing_postseason_scores_against_the_regular_season_zone(pitches: pl.DataFrame) -> None:
    full = mlb_catcher_framing(pitches, season_type="postseason").sort("catcher_id")
    no_spring = pitches.filter(~pl.col("game_type").is_in(NEITHER))
    assert full.equals(mlb_catcher_framing(no_spring, season_type="postseason").sort("catcher_id"))
    with pytest.warns(UserWarning, match="no regular-season"):
        own = mlb_catcher_framing(_of(pitches, POSTSEASON), season_type="postseason").sort("catcher_id")
    assert own["takes"].to_list() == full["takes"].to_list()
    assert not np.allclose(own["strikes_gained"].to_numpy(), full["strikes_gained"].to_numpy())


def test_catcher_framing_postseason_is_centered_on_the_regular_season(pitches: pl.DataFrame) -> None:
    """The regular season sums to zero; October keeps its own distance from it."""
    assert abs(mlb_catcher_framing(pitches)["framing_runs"].sum()) < 1e-6
    october = mlb_catcher_framing(pitches, season_type="postseason")
    assert abs(october["framing_runs"].sum()) > 0.1, october["framing_runs"].sum()


def _fitted(name: str, frame: pl.DataFrame, season_type: str) -> pl.DataFrame:
    """The four builders that fit on the pull, sorted on their key."""
    if name == "xstats":
        out = mlb_expected_stats("2025-01-01", "2025-12-01", puller=_puller(frame), season_type=season_type)
        return out.sort("batter")
    if name == "xhr":
        out = mlb_expected_home_runs(
            "2025-01-01", "2025-12-01", puller=_puller(frame), park_factors=FLAT_PARKS, season_type=season_type
        )
        return out.sort("batter")
    if name == "oaa":
        out = mlb_fielding_oaa(frame.filter(pl.col("type") == "X"), season_type=season_type, min_fit=20)
        return out.sort("fielder_id", "position")
    return mlb_catcher_framing(frame, season_type=season_type).sort("catcher_id")


@pytest.mark.parametrize("name", ["xstats", "xhr", "oaa", "framing"])
def test_regular_table_fits_and_scores_only_regular_rows(pitches: pl.DataFrame, name: str) -> None:
    """Every value of the regular table, fitted ones included, is the table of
    the regular-season rows alone: no other game type reaches its fit."""
    whole = _fitted(name, pitches, "regular")
    alone = _fitted(name, _of(pitches, ["R"]), "regular")
    assert whole.height > 0
    assert whole.equals(alone)


@pytest.mark.parametrize(
    ("name", "counts", "sums", "rates"),
    [
        ("xstats", ["pa", "ab"], [], ["xwoba", "xba", "xslg"]),
        ("xhr", ["hr"], ["xhr_neutral", "xhr_park_adj"], []),
        ("oaa", ["opportunities"], ["oaa"], []),
        ("framing", ["takes"], ["strikes_gained", "framing_runs"], []),
    ],
)
def test_postseason_outcomes_never_reach_the_fit(
    pitches: pl.DataFrame, name: str, counts: list[str], sums: list[str], rates: list[str]
) -> None:
    """Doubling the postseason rows (as new games) doubles every postseason
    count and sum and leaves every rate unchanged, which holds only while the
    fit sees no postseason row."""
    post = _of(pitches, POSTSEASON)
    doubled = pl.concat([pitches, post.with_columns(pl.col("game_pk") + 10**9)])
    one = _fitted(name, pitches, "postseason")
    two = _fitted(name, doubled, "postseason")
    assert one.height == two.height > 0
    for c in counts:
        assert (two[c] == 2 * one[c]).all(), c
    for c in sums:
        np.testing.assert_allclose(two[c].to_numpy(), 2 * one[c].to_numpy(), rtol=1e-9, atol=1e-9, err_msg=c)
    for c in rates:
        np.testing.assert_allclose(two[c].to_numpy(), one[c].to_numpy(), rtol=1e-9, atol=1e-12, err_msg=c)


def test_null_game_type_rows_warn_and_drop(pitches: pl.DataFrame) -> None:
    nulled = pitches.with_columns(
        pl.when(pl.int_range(pl.len()) < 5).then(None).otherwise(pl.col("game_type")).alias("game_type")
    )
    with pytest.warns(UserWarning, match="5 rows have a null game_type"):
        out = filter_season_type(nulled)
    assert out.height == _of(nulled, ["R"]).height


def test_a_frame_without_regular_rows_warns_for_the_regular_table(pitches: pl.DataFrame) -> None:
    with pytest.warns(UserWarning, match="no regular-season"):
        assert filter_season_type(_of(pitches, POSTSEASON)).height == 0


def test_a_thin_regular_season_fit_warns_for_the_postseason(pitches: pl.DataFrame) -> None:
    late_september = pl.concat([_of(pitches, ["R"]).head(5), _of(pitches, POSTSEASON)])
    with pytest.warns(UserWarning, match="regular-season fit has 5 rows"):
        assert season_type_fit_frame(late_september, "postseason").height == 5


def test_pitch_features_postseason_only_pitcher_ignores_exhibition_pitches(pitches: pl.DataFrame) -> None:
    """A pitcher with no regular-season pitch is standardized on his postseason
    pitches, not on exhibition ones (spring training rows carry no tracking)."""
    post = _of(pitches, POSTSEASON)
    pid = post["pitcher"].mode()[0]
    mine = post.filter(pl.col("pitcher") == pid)
    extra = _tracked(_of(pitches, ["E"])).with_columns(pl.lit(pid).cast(pitches["pitcher"].dtype).alias("pitcher"))
    assert extra.height > 0
    key = ["game_pk", "at_bat_number", "pitch_number"]
    whole = _of(pitch_features(pl.concat([mine, extra])), POSTSEASON).sort(key)
    alone = pitch_features(mine).sort(key)
    for z in STUFF_FEATURES:
        np.testing.assert_allclose(whole[z].to_numpy(), alone[z].to_numpy(), rtol=0, atol=1e-12)


def test_a_healthy_frame_does_not_warn(pitches: pl.DataFrame) -> None:
    """Regular-season rows outnumbering the postseason (as in any real pull)
    give no thin-fit warning, from the helper or from a builder."""
    healthy = pl.concat([_of(pitches, ["R"]), _of(pitches, POSTSEASON).head(50)])
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert season_type_fit_frame(healthy, "postseason").height == _of(pitches, ["R"]).height
        mlb_expected_stats("2025-01-01", "2025-12-01", puller=_puller(healthy), season_type="postseason")


@pytest.mark.parametrize("name", [n for n in _builders() if n not in ("x_era", "siera_like", "mlb_pitch_era")])
def test_null_game_type_warns_once_per_builder_call(pitches: pl.DataFrame, name: str) -> None:
    nulled = pitches.with_columns(
        pl.when(pl.int_range(pl.len()) < 5).then(None).otherwise(pl.col("game_type")).alias("game_type")
    )
    with warnings.catch_warnings(record=True) as rec:
        warnings.simplefilter("always")
        _builders()[name](nulled)
    assert sum("null game_type" in str(w.message) for w in rec) == 1


def test_season_type_fit_frame_is_the_regular_season(pitches: pl.DataFrame) -> None:
    assert set(season_type_fit_frame(pitches, "postseason")["game_type"].unique()) == {"R"}
    assert set(season_type_fit_frame(pitches, "regular")["game_type"].unique()) == {"R"}


@pytest.mark.filterwarnings("ignore:No committed pitching baseline")
def test_pitch_era_keeps_the_season_of_a_siera_only_pitcher(pitches: pl.DataFrame) -> None:
    # Blank one pitcher's xwOBA so x_era has no row for him and siera_like does.
    pitcher = _pa_end(_of(pitches, ["R"]))["pitcher"][0]
    frame = pitches.with_columns(
        pl.when(pl.col("pitcher") == pitcher)
        .then(None)
        .otherwise(pl.col("estimated_woba_using_speedangle"))
        .alias("estimated_woba_using_speedangle")
    )
    out = mlb_pitch_era(frame, 2025)
    row = out.filter(pl.col("pitcher") == pitcher)
    assert row.height == 1 and row["x_era"][0] is None and row["siera_like"][0] is not None
    assert out["season"].null_count() == 0
    assert set(out["season"]) == {2025}


def test_fielding_oaa_warns_for_a_postseason_position_missing_from_the_fit(pitches: pl.DataFrame) -> None:
    bip = pitches.filter(pl.col("type") == "X")
    position = _prepare_oaa_frame(_of(bip, POSTSEASON))["position"].mode()[0]
    frame = pl.concat([_of(bip, ["R"]).filter(pl.col("hit_location") != position), _of(bip, POSTSEASON)])
    with pytest.warns(UserWarning, match=f"position {position} has no regular-season fit rows"):
        out = mlb_fielding_oaa(frame, season_type="postseason", min_fit=20)
    assert out.filter(pl.col("position") == position)["oaa"].sum() == pytest.approx(0.0, abs=1e-9)


@pytest.mark.parametrize("name", ["xstats", "xhr"])
def test_a_fit_without_batted_balls_warns_before_null_predictions(pitches: pl.DataFrame, name: str) -> None:
    frame = pl.concat([_of(pitches, ["R"]).filter(pl.col("type") != "X"), _of(pitches, POSTSEASON)])
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        _fitted(name, frame, "postseason")
    assert sum("no batted balls to build the grid" in str(w.message) for w in caught) == 1
