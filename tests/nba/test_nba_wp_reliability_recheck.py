"""ACC-2026-0341: the NBA in-game WP reliability recheck (``tools/models/nba_prediction/nba_wp_reliability_recheck.py``).

Real fixtures only (``tests/fixtures/nba_prediction/wp_recheck/``, read from production ``nba.play_wp`` on
2026-12-15): the isotonic sizing check reproduces the 2026-12-15 numbers on the full fine-bin table, the
reliability table's sums match the raw cells, the seeded bootstrap is reproducible, and the queries are
read-only.
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[2]
FIX = ROOT / "tests" / "fixtures" / "nba_prediction" / "wp_recheck"
_spec = importlib.util.spec_from_file_location(
    "nba_wp_reliability_recheck", ROOT / "tools" / "models" / "nba_prediction" / "nba_wp_reliability_recheck.py"
)
assert _spec is not None and _spec.loader is not None
rc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rc)


def _load() -> tuple[pl.DataFrame, pl.DataFrame]:
    cells = pl.read_csv(FIX / "cells.csv", infer_schema_length=None, schema_overrides={"game_id": pl.Int64})
    return cells, pl.read_csv(FIX / "fine.csv", infer_schema_length=None)


def test_isotonic_sizing_reproduces_the_dec_2026_check() -> None:
    """Fit on 2023-24, scored on 2025-26: observed 2026-12-15 Brier 0.14480 -> 0.14585, ECE 0.0128 -> 0.0249 (gate fails)."""
    cells, fine = _load()
    r = rc.Recheck(cells, fine)
    m = r.fit_isotonic([2024])
    raw, iso = r.score_map([2026], None), r.score_map([2026], m)
    assert raw["brier"] == pytest.approx(0.14480, abs=5e-6)
    assert iso["brier"] == pytest.approx(0.14585, abs=5e-6)
    assert raw["ece"] == pytest.approx(0.0128, abs=5e-5)
    assert iso["ece"] == pytest.approx(0.0249, abs=5e-5)
    assert all(a <= b for a, b in zip(m[:-1], m[1:])), "the isotonic map must be non-decreasing"


def test_reliability_sums_match_the_counted_cells_and_the_bootstrap_is_reproducible() -> None:
    cells, fine = _load()
    a = rc.Recheck(cells, fine).reliability([2026, 2027])
    b = rc.Recheck(cells, fine).reliability([2026, 2027])
    assert a == b
    main = cells.filter(pl.col("bin") > 0, pl.col("season").is_in([2026, 2027]))
    assert main["final"].min() == 1 and main["tie"].max() == 0 and main["ymatch"].min() == 1
    assert a["plays"] == main["n"].sum() == sum(x["n"] for x in a["bins"])
    assert a["games"] == main["game_id"].n_unique() == 60
    six = main.filter(pl.col("bin") == 6)
    row = next(x for x in a["bins"] if x["bin"] == 6)
    assert row["mean_pred"] == pytest.approx(six["sp"].sum() / six["n"].sum())
    assert row["obs"] == pytest.approx((six["n"] * six["y"]).sum() / six["n"].sum())
    assert row["gap_ci"][0] <= row["gap"] <= row["gap_ci"][1]


def test_a_game_tied_on_its_last_pbp_row_is_dropped() -> None:
    """251215016 (2005-12-15) is final in the schedule but its pbp ends level at 87-87: it must not count."""
    cells, fine = _load()
    tied = cells.filter(pl.col("game_id") == 251215016)
    assert tied.height > 0 and tied["tie"].min() == 1 and tied["final"].min() == 1
    r = rc.Recheck(cells, fine)
    assert r.excluded["2006"] == {"games": 1, "plays": int(tied.filter(pl.col("bin") > 0)["n"].sum()),
                                  "not_final": 0, "tied_last_row": 1, "winner_mismatch": 0}  # fmt: skip
    assert 251215016 not in r.cells["game_id"].to_list()
    assert not r.cells.filter(~rc.COUNTED).height


def test_a_game_whose_pbp_winner_differs_from_the_schedule_is_dropped() -> None:
    """401468786 (2022-23) is final 113-119 in the schedule, but its pbp stops at 89-85: the outcome is wrong."""
    cells, fine = _load()
    bad = cells.filter(pl.col("game_id") == 401468786)
    assert bad.height > 0 and bad["final"].min() == 1 and bad["tie"].max() == 0 and bad["ymatch"].max() == 0
    r = rc.Recheck(cells, fine)
    assert r.excluded["2023"] == {"games": 1, "plays": int(bad.filter(pl.col("bin") > 0)["n"].sum()),
                                  "not_final": 0, "tied_last_row": 0, "winner_mismatch": 1}  # fmt: skip
    assert 401468786 not in r.cells["game_id"].to_list()


def test_the_bootstrap_resamples_whole_games_within_each_season() -> None:
    """Every replicate draws exactly each season's game count from that season (strata), one weight per game,
    and the reliability CI is the one those game weights give (not a resample of cells)."""
    cells, fine = _load()
    r = rc.Recheck(cells, fine)
    main = r.cells.filter(pl.col("bin") > 0, pl.col("season").is_in([2026, 2027]))
    games = main.group_by("game_id", "season").agg(pl.col("n", "sp", "sy").sum()).sort("game_id")
    seasons = games["season"].to_numpy()
    w = r._weights(seasons, "probe")
    assert w.shape == (rc.B, games.height)
    for s in (2026, 2027):
        assert (w[:, seasons == s].sum(axis=1) == (seasons == s).sum()).all()
    # the reference: bin 6's gap CI from the same game weights, rebuilt from per-game sums
    six = main.filter(pl.col("bin") == 6).group_by("game_id").agg(pl.col("n", "sp", "sy").sum())
    per = games.select("game_id").join(six, on="game_id", how="left").fill_null(0)
    w = r._weights(seasons, "reliability|[2026, 2027]")
    n, sp, sy = (per[c].to_numpy().astype(float) for c in ("n", "sp", "sy"))
    ref = rc._ci((w @ sp - w @ sy) / (w @ n))
    row = next(x for x in r.reliability([2026, 2027])["bins"] if x["bin"] == 6)
    assert row["gap_ci"] == pytest.approx(ref)


def test_a_ci_does_not_depend_on_what_ran_before_it() -> None:
    cells, fine = _load()
    fresh = rc.Recheck(cells, fine)
    alone = (fresh.reliability([2027]), fresh.diagnostics([2027]))
    busy = rc.Recheck(cells, fine)
    busy.diagnostics([2026, 2027])
    busy.reliability([2026])
    busy.reliability([2026, 2027])
    assert (busy.reliability([2027]), busy.diagnostics([2027])) == alone


def test_queries_are_read_only_and_take_integer_seasons() -> None:
    qs = rc.queries([2026, 2027], [2024, 2025])
    assert set(qs) == {"cells", "fine", "all_seasons"}
    for q in qs.values():
        assert q.startswith("\\copy (WITH res AS (SELECT")
        assert not re.search(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|TRUNCATE|GRANT)\b", q, re.IGNORECASE)
    assert "season IN (2024, 2025, 2026, 2027)" in qs["cells"]
    for name in ("cells", "fine"):  # the final flag comes from the schedule, the tie flag from the last pbp row
        assert "s.status_type_completed" in qs[name] and "AS tie" in qs[name] and "AS final" in qs[name]
    assert "status_type_completed" not in qs["all_seasons"]  # October's query, verbatim
    with pytest.raises(ValueError):
        rc.cells_sql(["2026; DROP TABLE nba.pbp"])  # type: ignore[list-item]
