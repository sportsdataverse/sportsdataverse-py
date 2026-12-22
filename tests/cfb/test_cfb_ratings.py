"""Unit tests for sportsdataverse.cfb.cfb_ratings.

Structural / contract tests on a small synthetic 2-team league (offline,
deterministic): output schema, the reference-team fill (dropped by the
underlying ridge's ``model.matrix``-style parameterization, re-added here
via the intercept), and the empty-input contract.
"""

from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

import pandas as pd
import polars as pl
import pytest
from polars.testing import assert_frame_equal

# See the NOTE in cfb_ratings.py: `sportsdataverse/cfb/__init__.py` re-exports
# the `cfb_ratings` *function*, shadowing the submodule of the same name in
# the package's own namespace (same pattern as `cfb_adjusted_epa`) -- and per
# that same note, BOTH `from sportsdataverse.cfb import cfb_ratings as ...`
# AND `import sportsdataverse.cfb.cfb_ratings as ...` resolve to the function
# via getattr traversal, not the submodule. A `sys.modules` lookup by the
# fully-qualified string key sidesteps attribute traversal entirely, so
# `monkeypatch.setattr(_cfb_ratings_mod, "load_cfb_pbp", ...)` below patches
# the real submodule's namespace (the one `cfb_ratings()` actually reads from).
from sportsdataverse.cfb.cfb_adjusted_epa import cfb_adjusted_epa
from sportsdataverse.cfb.cfb_prediction_constants import spearman_corr
from sportsdataverse.cfb.cfb_ratings import cfb_ratings, efficiency_ratings, fei_ratings, special_teams_ratings

_cfb_ratings_mod = sys.modules["sportsdataverse.cfb.cfb_ratings"]

_EXPECTED_COLUMNS = {"team_id", "adj_off_epa", "adj_def_epa", "adj_net", "games", "off_pace"}
_FEI_EXPECTED_COLUMNS = {"team_id", "fei_off", "fei_def", "fei_net"}

# Real per-column dtypes for the 10 `cfb_adjusted_epa._REQUIRED_COLUMNS`.
# Hardcoded rather than an all-Utf8 schema: `_prepare`'s filter compares
# `pass`/`rush` to the int literal 1 and `wp_before` to float bounds, and
# polars type-checks those comparisons even against a zero-row frame -- an
# all-Utf8 empty frame raises ComputeError before ever reaching 0 rows.
_REQUIRED_SCHEMA: dict[str, pl.PolarsDataType] = {
    "game_id": pl.Utf8,
    "pos_team": pl.Utf8,
    "pos_team_id": pl.Utf8,
    "def_pos_team_id": pl.Utf8,
    "home": pl.Utf8,
    "neutral_site": pl.Boolean,
    "EPA": pl.Float64,
    "pass": pl.Int64,
    "rush": pl.Int64,
    "wp_before": pl.Float64,
    "period": pl.Int64,
    "pos_score_diff_start": pl.Int64,
}


def _mini_plays() -> pl.DataFrame:
    """Two teams, A's offense deterministically better than B's."""
    rows = []
    for i in range(40):
        rows.append(
            {
                "game_id": f"G{i // 2}",
                "week": 1,
                "pos_team": "A",
                "pos_team_id": "A",
                "def_pos_team_id": "B",
                "home": "A",
                "EPA": 0.30,
                "pass": 1,
                "rush": 0,
                "wp_before": 0.5,
                "period": 1,
                "pos_score_diff_start": 0,
                "neutral_site": False,
                "play_type": "Pass Reception",
            }
        )
        rows.append(
            {
                "game_id": f"G{i // 2}",
                "week": 1,
                "pos_team": "B",
                "pos_team_id": "B",
                "def_pos_team_id": "A",
                "home": "A",
                "EPA": -0.30,
                "pass": 0,
                "rush": 1,
                "wp_before": 0.5,
                "period": 1,
                "pos_score_diff_start": 0,
                "neutral_site": False,
                "play_type": "Rush",
            }
        )
    return pl.DataFrame(rows)


def test_efficiency_ratings_orders_teams() -> None:
    out = efficiency_ratings(_mini_plays())
    a = out.filter(pl.col("team_id") == "A").row(0, named=True)
    b = out.filter(pl.col("team_id") == "B").row(0, named=True)
    assert a["adj_net"] > b["adj_net"]
    assert out.schema["team_id"] == pl.Utf8
    assert set(out.columns) >= _EXPECTED_COLUMNS


def test_efficiency_ratings_reference_team_present_and_netted() -> None:
    # Every team gets its own offense and defense indicator (no dropped reference
    # level since the move onto `cfb_adjusted_epa`'s `_fit_team_strengths`), so
    # both teams carry a fitted strength and net a real value from their own
    # games. An earlier engine dropped "A" as the reference level and left B --
    # whose every opponent is A -- at a league-neutral 0.0.
    out = efficiency_ratings(_mini_plays())
    assert set(out["team_id"].to_list()) == {"A", "B"}
    a = out.filter(pl.col("team_id") == "A").row(0, named=True)
    b = out.filter(pl.col("team_id") == "B").row(0, named=True)
    assert a["adj_net"] > 0.0  # A's +0.30/play offense nets positive vs B
    assert b["adj_net"] < 0.0  # B's -0.30/play offense nets negative -- not 0.0
    assert a["adj_net"] > b["adj_net"]


_FIX_PBP_2023 = Path(__file__).resolve().parents[1] / "fixtures" / "cfb_prediction" / "pbp_2023_sample.parquet"


def test_efficiency_ratings_is_the_adjusted_epa_fit() -> None:
    """The ratings engine and `cfb_adjusted_epa` are one fit, so they cannot disagree.

    Until 2026-11-25 `efficiency_ratings` fit its own standardized ridge
    (lambda 0.035) on the spread-aware `0.1 <= wp_before <= 0.9` band; on this
    real 2023 slate its `adj_net` differed from `net_adj_epa` by up to 0.083
    (mean 0.029) per play.
    """
    pbp = pl.read_parquet(_FIX_PBP_2023)
    eff = efficiency_ratings(pbp)
    ref = cfb_adjusted_epa(pbp)
    assert eff.schema["team_id"] == ref.schema["team_id"] == pl.Utf8
    j = eff.join(ref, on="team_id", how="inner", suffix="_ref")
    assert j.height == ref.height >= 130, (j.height, ref.height)
    for mine, theirs in (
        ("adj_off_epa", "adj_off_epa_ref"),
        ("adj_def_epa", "adj_def_epa_ref"),
        ("adj_net", "net_adj_epa"),
    ):
        assert (j[mine] - j[theirs]).abs().max() < 1e-12, mine


def test_efficiency_ratings_plays_are_the_margin_rule() -> None:
    """Garbage time by the score margin reaches neither the fit nor a team's own EPA; no WP is read.

    On the real 2023 slate: dropping both win-probability columns moves nothing,
    +3 EPA on every garbage-time play moves nothing (neither the strength fit nor
    the netted own EPA sees those plays), and pushing competitive plays into
    garbage time does move the ratings -- the documented rule is the rule used.
    """
    pbp = pl.read_parquet(_FIX_PBP_2023)
    base = efficiency_ratings(pbp).sort("team_id")
    assert_frame_equal(base, efficiency_ratings(pbp.drop("wp_before", "wp_before_naive")).sort("team_id"))
    lim = pl.col("period").replace_strict({1: 43, 2: 37, 3: 27}, default=21, return_dtype=pl.Int64)
    garbage = pl.col("pos_score_diff_start").abs() > lim
    assert pbp.filter(garbage & ((pl.col("pass") == 1) | (pl.col("rush") == 1))).height > 1_000
    juiced = efficiency_ratings(pbp.with_columns(EPA=pl.when(garbage).then(pl.col("EPA") + 3.0).otherwise("EPA")))
    assert_frame_equal(
        base.select("team_id", "adj_off_epa", "adj_def_epa", "adj_net"),
        juiced.sort("team_id").select("team_id", "adj_off_epa", "adj_def_epa", "adj_net"),
    )
    blown_out = pbp.with_columns(
        pos_score_diff_start=pl.when(pl.int_range(pl.len()) % 7 == 0).then(50).otherwise("pos_score_diff_start")
    )
    moved = efficiency_ratings(blown_out).sort("team_id")
    assert (moved["adj_net"] - base["adj_net"]).abs().max() > 1e-3
    # `games` and `off_pace` (the totals tempo input) still count every pass/rush play
    assert_frame_equal(base.select("team_id", "games", "off_pace"), moved.select("team_id", "games", "off_pace"))


def test_efficiency_ratings_empty_input_returns_documented_schema() -> None:
    empty = pl.DataFrame(schema=_REQUIRED_SCHEMA)
    out = efficiency_ratings(empty)
    assert out.height == 0
    assert out.schema == {
        "team_id": pl.Utf8,
        "adj_off_epa": pl.Float64,
        "adj_def_epa": pl.Float64,
        "adj_net": pl.Float64,
        "games": pl.Int64,
        "off_pace": pl.Float64,
        "ratings_engine": pl.Utf8,
    }


def _mini_plays_with_st() -> pl.DataFrame:
    """``_mini_plays`` plus special-teams snaps (A better than B, same unit) and a no-ST team C.

    A and B both execute the SAME unit (kickoff) -- under z-scoring, a lone
    team in a unit has std 0 and contributes nothing, so competing teams must
    share a unit to produce a meaningful ordering.
    """
    rows = _mini_plays().to_dicts()
    for i in range(10):
        rows.append(
            {
                "game_id": f"GST{i}",
                "week": 1,
                "pos_team": "A",
                "pos_team_id": "A",
                "def_pos_team_id": "B",
                "home": "A",
                "EPA": 0.5,
                "pass": 0,
                "rush": 0,
                "wp_before": 0.5,
                "period": 1,
                "pos_score_diff_start": 0,
                "neutral_site": False,
                "play_type": "Kickoff",
            }
        )
        rows.append(
            {
                "game_id": f"GST{i}",
                "week": 1,
                "pos_team": "B",
                "pos_team_id": "B",
                "def_pos_team_id": "A",
                "home": "A",
                "EPA": -0.5,
                "pass": 0,
                "rush": 0,
                "wp_before": 0.5,
                "period": 1,
                "pos_score_diff_start": 0,
                "neutral_site": False,
                "play_type": "Kickoff",
            }
        )
    # Team C: pass/rush snaps only -- never appears on a special-teams play.
    for i in range(4):
        rows.append(
            {
                "game_id": f"GC{i}",
                "week": 1,
                "pos_team": "C",
                "pos_team_id": "C",
                "def_pos_team_id": "A",
                "home": "C",
                "EPA": 0.2,
                "pass": 1,
                "rush": 0,
                "wp_before": 0.5,
                "period": 1,
                "pos_score_diff_start": 0,
                "neutral_site": False,
                "play_type": "Pass Reception",
            }
        )
    return pl.DataFrame(rows)


def test_special_teams_ratings_orders_teams_and_fills_no_st_team() -> None:
    out = special_teams_ratings(_mini_plays_with_st())
    assert set(out.columns) == {"team_id", "adj_st_epa"}
    assert out.schema["team_id"] == pl.Utf8
    assert out.schema["adj_st_epa"] == pl.Float64
    assert set(out["team_id"].to_list()) == {"A", "B", "C"}

    a = out.filter(pl.col("team_id") == "A").row(0, named=True)
    b = out.filter(pl.col("team_id") == "B").row(0, named=True)
    c = out.filter(pl.col("team_id") == "C").row(0, named=True)
    assert a["adj_st_epa"] > b["adj_st_epa"]
    # C never executes a special-teams play -> no unit contributes a nonzero
    # centered deviation, so its per-unit sum is 0.0.
    assert c["adj_st_epa"] == 0.0


def test_special_teams_ratings_all_non_st_input_returns_zero_row_frame() -> None:
    out = special_teams_ratings(_mini_plays())
    assert out.height == 0
    assert out.schema == {"team_id": pl.Utf8, "adj_st_epa": pl.Float64}


def test_special_teams_ratings_tracks_sp_plus_special() -> None:
    pbp = pl.read_parquet("tests/fixtures/cfb_prediction/pbp_2023_sample.parquet")
    sp = pl.read_parquet("tests/fixtures/cfb_prediction/sp_plus_2023.parquet")
    st = special_teams_ratings(pbp)
    j = st.join(sp, on="team_id", how="inner")
    r = spearman_corr(j["adj_st_epa"].to_numpy(), j["sp_special"].to_numpy())
    # Centered per-unit EPA composite (2026-07-28, true EPA units) observed
    # 0.865 -- BETTER than the replaced z-scored composite's 0.768. Floor
    # RAISED just below the new observed value; do NOT lower it.
    assert r >= 0.84, r


def test_special_teams_ratings_credits_executing_team_not_the_defender() -> None:
    """Special teams is owned by the executing ``pos_team``; a team that only
    ever *defends* special teams (never punts/kicks/returns) earns no ST credit.
    This pins the offense-side-only rating (an off-minus-def net would instead
    give the defender a non-zero, noisy value)."""
    rows = []
    # A and B both execute special teams (>=2 executing teams keeps the ridge
    # well-posed) -- against each other and against D. D ONLY defends ST.
    for i in range(12):
        rows.append(
            {
                "game_id": f"K{i}",
                "week": 1,
                "pos_team": "A",
                "pos_team_id": "A",
                "def_pos_team_id": "B",
                "home": "A",
                "EPA": 0.4,
                "pass": 0,
                "rush": 0,
                "wp_before": 0.5,
                "period": 1,
                "pos_score_diff_start": 0,
                "neutral_site": False,
                "play_type": "Kickoff",
            }
        )
        rows.append(
            {
                "game_id": f"K{i}",
                "week": 1,
                "pos_team": "B",
                "pos_team_id": "B",
                "def_pos_team_id": "A",
                "home": "A",
                "EPA": -0.2,
                "pass": 0,
                "rush": 0,
                "wp_before": 0.5,
                "period": 1,
                "pos_score_diff_start": 0,
                "neutral_site": False,
                "play_type": "Punt",
            }
        )
        rows.append(
            {
                "game_id": f"KD{i}",
                "week": 1,
                "pos_team": "A",
                "pos_team_id": "A",
                "def_pos_team_id": "D",
                "home": "A",
                "EPA": 0.4,
                "pass": 0,
                "rush": 0,
                "wp_before": 0.5,
                "period": 1,
                "pos_score_diff_start": 0,
                "neutral_site": False,
                "play_type": "Kickoff",
            }
        )
    for i in range(6):  # D appears on scrimmage snaps so it is in the roster
        rows.append(
            {
                "game_id": f"D{i}",
                "week": 1,
                "pos_team": "D",
                "pos_team_id": "D",
                "def_pos_team_id": "A",
                "home": "D",
                "EPA": 0.1,
                "pass": 1,
                "rush": 0,
                "wp_before": 0.5,
                "period": 1,
                "pos_score_diff_start": 0,
                "neutral_site": False,
                "play_type": "Pass Reception",
            }
        )
    out = special_teams_ratings(pl.DataFrame(rows))
    d = out.filter(pl.col("team_id") == "D").row(0, named=True)
    assert d["adj_st_epa"] == 0.0  # D only defended ST -> zero credit (not off-minus-def)


def _mini_drives() -> pl.DataFrame:
    """Two teams, one drive per game per team; A's drives sum to +2.0 EPA, B's to -2.0."""
    rows = []
    for i in range(20):
        game_id = f"GD{i}"
        for _play in range(2):
            rows.append(
                {
                    "game_id": game_id,
                    "drive_id": f"{game_id}-A",
                    "pos_team": "A",
                    "pos_team_id": "A",
                    "def_pos_team_id": "B",
                    "home": "A",
                    "EPA": 0.05,
                    "pass": 1,
                    "rush": 0,
                    "wp_before": 0.5,
                    "period": 1,
                    "pos_score_diff_start": 0,
                    "neutral_site": False,
                    "play_type": "Pass Reception",
                }
            )
            rows.append(
                {
                    "game_id": game_id,
                    "drive_id": f"{game_id}-B",
                    "pos_team": "B",
                    "pos_team_id": "B",
                    "def_pos_team_id": "A",
                    "home": "A",
                    "EPA": -0.05,
                    "pass": 0,
                    "rush": 1,
                    "wp_before": 0.5,
                    "period": 1,
                    "pos_score_diff_start": 0,
                    "neutral_site": False,
                    "play_type": "Rush",
                }
            )
    return pl.DataFrame(rows)


def test_fei_ratings_orders_teams_by_net() -> None:
    out = fei_ratings(_mini_drives())
    assert set(out.columns) == _FEI_EXPECTED_COLUMNS
    assert out.schema["team_id"] == pl.Utf8
    a = out.filter(pl.col("team_id") == "A").row(0, named=True)
    b = out.filter(pl.col("team_id") == "B").row(0, named=True)
    assert a["fei_net"] > b["fei_net"]


def test_fei_ratings_reference_team_present_and_levels_league_relative() -> None:
    # "A" sorts first among {"A", "B"} so the ridge drops it as the reference
    # level on both offense and defense; fei_ratings must re-add it, not silently
    # omit it, and report both teams against the average team, not against A.
    out = fei_ratings(_mini_drives())
    assert set(out["team_id"].to_list()) == {"A", "B"}
    a = out.filter(pl.col("team_id") == "A").row(0, named=True)
    b = out.filter(pl.col("team_id") == "B").row(0, named=True)
    assert a["fei_net"] > 0 > b["fei_net"]
    for col in ("fei_off", "fei_def", "fei_net"):
        assert a[col] == pytest.approx(-b[col], abs=1e-12)


def test_fei_ratings_empty_input_returns_documented_schema() -> None:
    empty = pl.DataFrame(schema={**_REQUIRED_SCHEMA, "drive_id": pl.Utf8, "play_type": pl.Utf8})
    out = fei_ratings(empty)
    assert out.height == 0
    assert out.schema == {
        "team_id": pl.Utf8,
        "fei_off": pl.Float64,
        "fei_def": pl.Float64,
        "fei_net": pl.Float64,
    }


# ---------------------------------------------------------------------------
# cfb_ratings() -- public as-of-date orchestrator (Task 1.4)
# ---------------------------------------------------------------------------

_SEASON = 2024
_GAME_IDS = [1000 + i for i in range(10)]  # int (Int64) -- deliberately not Utf8
_GAME_DATES = [dt.date(2024, 9, 1) + dt.timedelta(weeks=i) for i in range(10)]
_CUTOFF = _GAME_DATES[5]  # keeps games 0-4, drops games 5-9

_RATINGS_COLUMNS = [
    "season",
    "team_id",
    "adj_off_epa",
    "adj_def_epa",
    "adj_st_epa",
    "adj_net",
    "fei_off",
    "fei_def",
    "fei_net",
    "games",
    "off_pace",
    "off_rank",
    "def_rank",
    "net_rank",
    "net_z",
    "fei_off_rank",
    "fei_def_rank",
    "fei_net_rank",
    "ratings_engine",
]

_RATINGS_SCHEMA: dict[str, pl.PolarsDataType] = {
    "season": pl.Int64,
    "team_id": pl.Utf8,
    "adj_off_epa": pl.Float64,
    "adj_def_epa": pl.Float64,
    "adj_st_epa": pl.Float64,
    "adj_net": pl.Float64,
    "fei_off": pl.Float64,
    "fei_def": pl.Float64,
    "fei_net": pl.Float64,
    "games": pl.Int64,
    "off_pace": pl.Float64,
    "off_rank": pl.Int64,
    "def_rank": pl.Int64,
    "net_rank": pl.Int64,
    "net_z": pl.Float64,
    "fei_off_rank": pl.Int64,
    "fei_def_rank": pl.Int64,
    "fei_net_rank": pl.Int64,
    "ratings_engine": pl.Utf8,
}


def _mini_season_plays() -> pl.DataFrame:
    """10 games, one per calendar week; A's offense deterministically beats B's."""
    rows = []
    for gid in _GAME_IDS:
        game_id = str(gid)
        rows.append(
            {
                "game_id": game_id,
                "pos_team": "A",
                "pos_team_id": "A",
                "def_pos_team_id": "B",
                "home": "A",
                "EPA": 0.30,
                "pass": 1,
                "rush": 0,
                "wp_before": 0.5,
                "period": 1,
                "pos_score_diff_start": 0,
                "neutral_site": False,
                "play_type": "Pass Reception",
                "drive_id": f"{game_id}-A",
            }
        )
        rows.append(
            {
                "game_id": game_id,
                "pos_team": "B",
                "pos_team_id": "B",
                "def_pos_team_id": "A",
                "home": "A",
                "EPA": -0.30,
                "pass": 0,
                "rush": 1,
                "wp_before": 0.5,
                "period": 1,
                "pos_score_diff_start": 0,
                "neutral_site": False,
                "play_type": "Rush",
                "drive_id": f"{game_id}-B",
            }
        )
        # A couple of special-teams snaps so `special_teams_ratings` exercises
        # its ridge-fit path (not just the all-non-ST zero-row branch).
        rows.append(
            {
                "game_id": game_id,
                "pos_team": "A",
                "pos_team_id": "A",
                "def_pos_team_id": "B",
                "home": "A",
                "EPA": 0.4,
                "pass": 0,
                "rush": 0,
                "wp_before": 0.5,
                "period": 1,
                "pos_score_diff_start": 0,
                "neutral_site": False,
                "play_type": "Kickoff",
                "drive_id": f"{game_id}-STA",
            }
        )
        rows.append(
            {
                "game_id": game_id,
                "pos_team": "B",
                "pos_team_id": "B",
                "def_pos_team_id": "A",
                "home": "A",
                "EPA": -0.4,
                "pass": 0,
                "rush": 0,
                "wp_before": 0.5,
                "period": 1,
                "pos_score_diff_start": 0,
                "neutral_site": False,
                "play_type": "Punt",
                "drive_id": f"{game_id}-STB",
            }
        )
    return pl.DataFrame(rows)


def _mini_season_schedule() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "game_id": _GAME_IDS,
            "season": [_SEASON] * len(_GAME_IDS),
            "date": _GAME_DATES,
        }
    )


def _patch_loaders(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_cfb_ratings_mod, "load_cfb_pbp", lambda seasons, return_as_pandas=False: _mini_season_plays())
    monkeypatch.setattr(
        _cfb_ratings_mod, "load_cfb_schedule", lambda seasons, return_as_pandas=False: _mini_season_schedule()
    )


def test_cfb_ratings_full_schema_and_ranks(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_loaders(monkeypatch)

    out = cfb_ratings(_SEASON)

    assert out.columns == _RATINGS_COLUMNS
    assert out.schema == _RATINGS_SCHEMA
    assert out["ratings_engine"].unique().to_list() == ["adj-epa-margin-2026-11-25"]
    assert out.schema["team_id"] == pl.Utf8
    assert set(out["team_id"].to_list()) == {"A", "B"}
    assert out["season"].to_list() == [_SEASON, _SEASON]

    a = out.filter(pl.col("team_id") == "A").row(0, named=True)
    b = out.filter(pl.col("team_id") == "B").row(0, named=True)
    assert a["adj_net"] > b["adj_net"]
    assert a["net_rank"] == 1
    assert b["net_rank"] == 2
    # adj_net is off-minus-def only -- special teams must NOT be folded in.
    assert a["adj_net"] == pytest.approx(a["adj_off_epa"] - a["adj_def_epa"])
    # FEI ranks follow the adj_* convention: off/net descending, def ASCENDING
    # (fei_def is drive EPA allowed, so the stingier defense ranks 1).
    assert a["fei_def"] < b["fei_def"]
    assert (a["fei_off_rank"], a["fei_def_rank"], a["fei_net_rank"]) == (1, 1, 1)
    assert (b["fei_off_rank"], b["fei_def_rank"], b["fei_net_rank"]) == (2, 2, 2)


def test_cfb_ratings_as_of_date_drops_later_games(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_loaders(monkeypatch)

    full = cfb_ratings(_SEASON)
    cutoff = cfb_ratings(_SEASON, as_of_date=_CUTOFF)

    full_games = full.filter(pl.col("team_id") == "A").row(0, named=True)["games"]
    cutoff_games = cutoff.filter(pl.col("team_id") == "A").row(0, named=True)["games"]
    assert cutoff_games < full_games


def test_cfb_ratings_return_as_pandas(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_loaders(monkeypatch)

    out = cfb_ratings(_SEASON, return_as_pandas=True)
    assert isinstance(out, pd.DataFrame)


def test_cfb_ratings_empty_seasons_returns_documented_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_cfb_ratings_mod, "load_cfb_pbp", lambda seasons, return_as_pandas=False: pl.DataFrame())
    monkeypatch.setattr(_cfb_ratings_mod, "load_cfb_schedule", lambda seasons, return_as_pandas=False: pl.DataFrame())

    out = cfb_ratings(_SEASON)
    assert out.height == 0
    assert out.schema == _RATINGS_SCHEMA


def _released_shaped_plays() -> pl.DataFrame:
    """`_mini_season_plays` re-expressed in the released `espn_cfb_pbp` names.

    That asset -- what `load_cfb_pbp` actually serves -- ships ESPN's dotted
    field names and omits `neutral_site` (a game attribute, carried on the
    schedule). Renaming the canonical fixture is deliberate: it keeps the two
    frames the same DATA, so the ratings must come out identical.
    """
    return (
        _mini_season_plays()
        .drop("neutral_site")
        .rename(
            {
                "pos_team_id": "start.pos_team.id",
                "def_pos_team_id": "start.def_pos_team.id",
                "home": "homeTeamId",
                "play_type": "type.text",
                "drive_id": "drive.id",
            }
        )
    )


def test_cfb_ratings_accepts_released_pbp_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    """The released ESPN-shaped frame must rate identically to the canonical one.

    Regression for the released feed raising `KeyError` on
    ['pos_team_id', 'def_pos_team_id', 'home', 'neutral_site'] (then
    `play_type` / `drive_id`) -- `cfb_ratings` advertises that it loads via
    `load_cfb_pbp`, but was only ever exercised against canonical fixtures.
    """
    _patch_loaders(monkeypatch)
    canonical = cfb_ratings(_SEASON)

    monkeypatch.setattr(
        _cfb_ratings_mod, "load_cfb_pbp", lambda seasons, return_as_pandas=False: _released_shaped_plays()
    )
    monkeypatch.setattr(
        _cfb_ratings_mod,
        "load_cfb_schedule",
        lambda seasons, return_as_pandas=False: _mini_season_schedule().with_columns(neutral_site=pl.lit(False)),
    )
    released = cfb_ratings(_SEASON)

    assert released.schema == _RATINGS_SCHEMA
    # Sort both: the ridge fit runs through a `group_by`, whose row order
    # polars does not guarantee -- comparing unsorted is flaky, not strict.
    assert_frame_equal(released.sort("team_id"), canonical.sort("team_id"))


def test_cfb_ratings_rejects_mismatched_hfa_namespace(monkeypatch: pytest.MonkeyPatch) -> None:
    """`pos_team` and `home` in different namespaces must raise, not silently
    mark every play a road game (HFA is derived from `pos_team == home`)."""
    plays = _released_shaped_plays().with_columns(pl.col("homeTeamId").cast(pl.Categorical))
    monkeypatch.setattr(_cfb_ratings_mod, "load_cfb_pbp", lambda seasons, return_as_pandas=False: plays)
    monkeypatch.setattr(
        _cfb_ratings_mod,
        "load_cfb_schedule",
        lambda seasons, return_as_pandas=False: _mini_season_schedule().with_columns(neutral_site=pl.lit(False)),
    )

    with pytest.raises(KeyError, match="must share a namespace"):
        cfb_ratings(_SEASON)


# ---------------------------------------------------------------------------
# gameonpaper parity filters: fbs_only + drop_kneels
# ---------------------------------------------------------------------------


def _division_schedule() -> pl.DataFrame:
    return _mini_season_schedule().with_columns(
        home_division=pl.lit("fbs"),
        away_division=pl.lit("fbs"),
    )


def _mini_row(game_id: str, *, offense: str, defense: str, epa: float, is_pass: bool) -> dict:
    return {
        "game_id": game_id,
        "pos_team": offense,
        "pos_team_id": offense,
        "def_pos_team_id": defense,
        "home": offense,
        "EPA": epa,
        "pass": 1 if is_pass else 0,
        "rush": 0 if is_pass else 1,
        "wp_before": 0.5,
        "period": 1,
        "pos_score_diff_start": 0,
        "neutral_site": False,
        "play_type": "Pass Reception" if is_pass else "Rush",
        "drive_id": f"{game_id}-{offense}",
    }


def test_cfb_ratings_fbs_only_drops_fcs_games(monkeypatch: pytest.MonkeyPatch) -> None:
    """An FBS-vs-FCS game must vanish under fbs_only=True -- the FCS team never
    enters the ridge and the FBS teams' ratings match a run that never saw it."""
    fcs_game = pl.DataFrame(
        [
            _mini_row("2000", offense="A", defense="C", epa=2.0, is_pass=True),
            _mini_row("2000", offense="C", defense="A", epa=-2.0, is_pass=False),
        ]
    )
    fcs_sched_row = pl.DataFrame(
        {
            "game_id": [2000],
            "season": [_SEASON],
            "date": [dt.date(2024, 11, 20)],
            "home_division": ["fbs"],
            "away_division": ["fcs"],
        }
    )

    monkeypatch.setattr(_cfb_ratings_mod, "load_cfb_pbp", lambda seasons, return_as_pandas=False: _mini_season_plays())
    monkeypatch.setattr(
        _cfb_ratings_mod, "load_cfb_schedule", lambda seasons, return_as_pandas=False: _division_schedule()
    )
    baseline = cfb_ratings(_SEASON)  # fbs_only defaults True

    plays_with_fcs = pl.concat([_mini_season_plays(), fcs_game], how="diagonal")
    sched_with_fcs = pl.concat([_division_schedule(), fcs_sched_row], how="diagonal")
    monkeypatch.setattr(_cfb_ratings_mod, "load_cfb_pbp", lambda seasons, return_as_pandas=False: plays_with_fcs)
    monkeypatch.setattr(_cfb_ratings_mod, "load_cfb_schedule", lambda seasons, return_as_pandas=False: sched_with_fcs)

    unfiltered = cfb_ratings(_SEASON, fbs_only=False)
    assert "C" in unfiltered["team_id"].to_list()

    filtered = cfb_ratings(_SEASON)
    assert "C" not in filtered["team_id"].to_list()
    assert_frame_equal(filtered.sort("team_id"), baseline.sort("team_id"))


def test_cfb_ratings_fbs_only_skips_without_division_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    """A schedule without division columns (slim fixtures) skips the FBS
    filter instead of raising -- default-on stays safe for slim inputs."""
    monkeypatch.setattr(_cfb_ratings_mod, "load_cfb_pbp", lambda seasons, return_as_pandas=False: _mini_season_plays())
    monkeypatch.setattr(
        _cfb_ratings_mod, "load_cfb_schedule", lambda seasons, return_as_pandas=False: _mini_season_schedule()
    )
    skipped = cfb_ratings(_SEASON)
    unfiltered = cfb_ratings(_SEASON, fbs_only=False)
    assert_frame_equal(skipped.sort("team_id"), unfiltered.sort("team_id"))


def test_cfb_ratings_drop_kneels_matches_kneel_free_baseline(monkeypatch: pytest.MonkeyPatch) -> None:
    """Kneel rows (narrated + anonymized-TEAM-run) are stripped; a pass play
    whose text mentions a kneel is kept (pass guard)."""
    base = _mini_season_plays().with_columns(
        cleaned_text=pl.lit(None, dtype=pl.Utf8),
        adj_TimeSecsRem=pl.lit(None, dtype=pl.Float64),
    )
    decoy = pl.DataFrame([_mini_row("1000", offense="A", defense="B", epa=0.1, is_pass=True)]).with_columns(
        cleaned_text=pl.lit("fake spike after the kneel discussion"),
        adj_TimeSecsRem=pl.lit(900.0),
    )
    kneels = pl.concat(
        [
            pl.DataFrame([_mini_row("1000", offense="A", defense="B", epa=-1.5, is_pass=False)]).with_columns(
                cleaned_text=pl.lit("Smith kneels at the A 25 yard line"),
                adj_TimeSecsRem=pl.lit(900.0),  # mid-quarter: text regex alone must catch it
            ),
            pl.DataFrame([_mini_row("1001", offense="B", defense="A", epa=-1.4, is_pass=False)]).with_columns(
                cleaned_text=pl.lit("TEAM run for a loss of 2 yards"),
                adj_TimeSecsRem=pl.lit(30.0),  # end-of-game clock heuristic
            ),
        ],
        how="diagonal",
    )

    kneel_free = pl.concat([base, decoy], how="diagonal")
    with_kneels = pl.concat([base, decoy, kneels], how="diagonal")

    monkeypatch.setattr(
        _cfb_ratings_mod, "load_cfb_schedule", lambda seasons, return_as_pandas=False: _mini_season_schedule()
    )

    monkeypatch.setattr(_cfb_ratings_mod, "load_cfb_pbp", lambda seasons, return_as_pandas=False: kneel_free)
    baseline = cfb_ratings(_SEASON)

    monkeypatch.setattr(_cfb_ratings_mod, "load_cfb_pbp", lambda seasons, return_as_pandas=False: with_kneels)
    polluted = cfb_ratings(_SEASON, drop_kneels=False)
    stripped = cfb_ratings(_SEASON)  # drop_kneels defaults True

    assert_frame_equal(stripped.sort("team_id"), baseline.sort("team_id"))
    with pytest.raises(AssertionError):
        assert_frame_equal(polluted.sort("team_id"), baseline.sort("team_id"))


def test_drop_kneel_downs_prefers_flag_and_validates() -> None:
    from sportsdataverse.cfb.cfb_ratings import _drop_kneel_downs

    flagged = pl.DataFrame(
        {
            "pass": [0, 0, 0],
            "kneel_down": [True, False, None],
            "cleaned_text": ["no kneel wording here", "kneels", "unknown flag"],  # flag must win over text
        }
    )
    out = _drop_kneel_downs(flagged)
    # null flag = "not a confirmed kneel" -> retained, not silently dropped
    assert out["kneel_down"].to_list() == [False, None]

    slim = pl.DataFrame({"pass": [0], "EPA": [0.1]})
    assert_frame_equal(_drop_kneel_downs(slim), slim)  # no flag, no text -> pass-through


@pytest.mark.parametrize(
    ("engine", "expected"),
    [
        ("current", "adj-epa-margin-2026-11-25"),
        ("pre", "spread-aware-pre-2026-11-25"),
    ],
)
def test_weekly_rebuild_replaces_published_engine(monkeypatch, engine, expected):
    from tools.validation import cfb_ratings_weekly_rebuild as rebuild_tool

    plays = _mini_plays()
    published = efficiency_ratings(plays).with_columns(
        season=pl.lit(2024, pl.Int64),
        through_week=pl.lit(1, pl.Int32),
        ratings_engine=pl.lit("stale-published-engine"),
    )
    monkeypatch.setattr(rebuild_tool, "load_cfb_ratings_weekly", lambda seasons: published)
    monkeypatch.setattr(rebuild_tool, "_season_plays", lambda season: plays)
    out = rebuild_tool.rebuild([2024], engine=engine)
    assert out.height == published.height
    assert out["ratings_engine"].unique().to_list() == [expected]
    assert_frame_equal(
        out.select("team_id", "adj_net_pre").sort("team_id"),
        published.select("team_id", pl.col("adj_net").alias("adj_net_pre")).sort("team_id"),
    )


def test_rebuilding_a_captured_snapshot_keeps_the_original_backtest_baseline(monkeypatch):
    """Seed a first-fit season without replacing the 2024 week-four baseline."""
    from tools.validation import cfb_ratings_weekly_rebuild as rebuild_tool

    fixtures = Path(__file__).parent / "fixtures" / "cfb_player_war"
    plays = pl.read_parquet(fixtures / "pbp_2024_w01_04.parquet")
    schedule = pl.read_parquet(fixtures / "schedule_2024_w01_04.parquet")
    # The capture labels every game "regular". The rebuild reads ESPN's numeric code.
    assert plays["season_type"].unique().to_list() == ["regular"]
    monkeypatch.setattr(rebuild_tool, "load_cfb_pbp", lambda seasons: plays.with_columns(seasonType=pl.lit(2)))
    monkeypatch.setattr(rebuild_tool, "load_cfb_schedule", lambda seasons: schedule)
    weekly = pl.read_parquet(_FIX_PBP_2023.with_name("ratings_weekly_2024.parquet"))
    home_ids = schedule["home_id"].cast(pl.String).to_list()
    published = weekly.filter((pl.col("through_week") == 4) & pl.col("team_id").is_in(home_ids))
    assert published.height == 34
    assert not published["adj_net_pre"].equals(published["adj_net"])
    # Diagonal concatenation by the release loader leaves a null adj_net_pre
    # on a season that has never been rebuilt. Keep the two vintages together.
    plays_2024 = rebuild_tool._season_plays(2024)
    plays_2026 = pl.read_parquet(_FIX_PBP_2023.parents[1] / "cfb_adjusted_epa" / "fbs_plays_2026_wk1_4.parquet")
    first_fit = rebuild_tool._pre_engine(plays_2026).with_columns(season=pl.lit(2026, pl.Int64), through_week=pl.lit(4))
    mixed = pl.concat([published, first_fit], how="diagonal_relaxed")
    assert mixed["adj_net_pre"].null_count() == first_fit.height == 138
    monkeypatch.setattr(rebuild_tool, "load_cfb_ratings_weekly", lambda seasons: mixed)
    monkeypatch.setattr(rebuild_tool, "_season_plays", {2024: plays_2024, 2026: plays_2026}.__getitem__)

    rebuilt = rebuild_tool.rebuild([2024, 2026])
    latest = rebuilt.filter(pl.col("season") == 2026)
    assert not latest["adj_net_pre"].equals(latest["adj_net"])
    for season, original, column in ((2024, published, "adj_net_pre"), (2026, first_fit, "adj_net")):
        assert_frame_equal(
            rebuilt.filter(pl.col("season") == season).select("team_id", "adj_net_pre").sort("team_id"),
            original.select("team_id", pl.col(column).alias("adj_net_pre")).sort("team_id"),
            check_exact=True,
        )


def test_pre_engine_rebuild_cannot_reuse_a_current_label(monkeypatch):
    """Replay both engines on the same 2026 FBS capture with both win probability columns."""
    from sportsdataverse.cfb.cfb_game_predict import assert_rating_scale
    from tools.validation import cfb_ratings_weekly_rebuild as rebuild_tool

    plays = pl.read_parquet(_FIX_PBP_2023.parents[1] / "cfb_adjusted_epa" / "fbs_plays_2026_wk1_4.parquet")
    current = efficiency_ratings(plays).with_columns(season=pl.lit(2026, pl.Int64), through_week=pl.lit(4))
    assert current["ratings_engine"].unique().to_list() == ["adj-epa-margin-2026-11-25"]
    monkeypatch.setattr(rebuild_tool, "load_cfb_ratings_weekly", lambda seasons: current)
    monkeypatch.setattr(rebuild_tool, "_season_plays", lambda season: plays)

    replay = rebuild_tool.rebuild([2026], engine="pre")
    assert replay.height == current.height == 138
    assert replay["ratings_engine"].unique().to_list() == ["spread-aware-pre-2026-11-25"]
    assert_frame_equal(
        replay.select("team_id", "adj_net_pre").sort("team_id"),
        current.select("team_id", pl.col("adj_net").alias("adj_net_pre")).sort("team_id"),
        check_exact=True,
    )
    with pytest.raises(ValueError, match="ratings_engine mismatch"):
        assert_rating_scale(replay, strict=True)


def test_rebuild_rejects_unknown_engine_before_loading_releases(monkeypatch):
    from tools.validation import cfb_ratings_weekly_rebuild as rebuild_tool

    monkeypatch.setattr(rebuild_tool, "load_cfb_ratings_weekly", lambda seasons: pytest.fail("unexpected release read"))
    with pytest.raises(ValueError, match="unsupported engine 'Pre'"):
        rebuild_tool.rebuild([2024], engine="Pre")
