"""The 2-for-1 measurement scripts, function by function, on the real 2023-24 NBA season.

``tools/models/nba_two_for_one_early_ends.py`` (early turnovers and foul trips) and the hurry functions of
``tools/models/ncaa_two_for_one_window.py``, which read the same columns for a pro season. The season is the
release capture in ``tests/fixtures/bb_possession_flags``, with ``fta`` / ``tov`` and the schedule from the one in
``tests/fixtures/bb_team_season_rates``. Each function is checked against a plain restatement of its rule; the
mutants that must turn these red are in ``tests/mutants/registry.yaml`` (group ``two-for-one-scripts``).
"""

from __future__ import annotations

import sys
from bisect import bisect_right
from collections import defaultdict
from math import ceil, floor, sqrt
from pathlib import Path
from types import ModuleType
from typing import Any

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_possession_flags import add_possession_flags, add_two_for_one_flags

ROOT = Path(__file__).resolve().parents[2]
FIX = ROOT / "tests" / "fixtures"
FLOOR = 27.0
EARLY = ("early_tov", "early_trip", "early_none")


@pytest.fixture(scope="module")
def scripts() -> tuple[ModuleType, ModuleType]:
    path = str(ROOT / "tools" / "models")
    sys.path.insert(0, path)
    try:
        import nba_two_for_one_early_ends as ends
        import ncaa_two_for_one_window as college
    finally:
        sys.path.remove(path)
    return ends, college


@pytest.fixture(scope="module")
def season(scripts: tuple[ModuleType, ModuleType], tmp_path_factory: pytest.TempPathFactory) -> pl.DataFrame:
    """``season_frame`` on the captures, laid out as the releases are."""
    flags = FIX / "bb_possession_flags"
    pbp = pl.read_parquet(flags / "nba_pbp_2024.parquet")
    poss = add_two_for_one_flags(
        add_possession_flags(pl.read_parquet(flags / "nba_possessions_2024.parquet"), pbp), pbp
    )
    key = ["game_id", "possession_number"]
    rates = FIX / "bb_team_season_rates"
    box = pl.read_parquet(rates / "nba_possessions_2024.parquet").select(*key, "fta", "tov")
    assert {k: poss.schema[k] for k in key} == {k: box.schema[k] for k in key}
    joined = poss.join(box, on=key, how="inner", validate="1:1")
    assert joined.height > 0.99 * poss.height
    root = tmp_path_factory.mktemp("releases")
    sched = pl.read_parquet(rates / "nba_schedule_2024.parquet")
    for kind, frame in (("possessions", joined), ("schedule", sched)):
        folder = root / "nba" / ("schedules" if kind == "schedule" else kind) / "parquet"
        folder.mkdir(parents=True)
        frame.write_parquet(folder / f"nba_{kind}_2024.parquet")
    return scripts[0].season_frame(root, "nba", 2024)


@pytest.fixture(scope="module")
def window(season: pl.DataFrame) -> pl.DataFrame:
    return season.filter(pl.col("group").is_not_null())


@pytest.fixture(scope="module")
def ordinary(season: pl.DataFrame) -> list[dict[str, Any]]:
    """Quarters 1-3 outside garbage time, as plain rows."""
    return season.filter((pl.col("period") < 4) & (pl.col("is_garbage_time") == False)).to_dicts()  # noqa: E712


def _quantiles(reps: list[float]) -> tuple[float, float]:
    lo, hi = np.quantile(reps, [0.05, 0.95])
    return float(lo), float(hi)


def test_groups_row_by_row(window: pl.DataFrame) -> None:
    for r in window.to_dicts():
        want = r["two_for_one"]
        if want == "other":
            if r["first_shot_clock"] is not None:
                want = "gap_shot"
            elif r["end_seconds_remaining"] < FLOOR:
                want = "gap_noshot"
            else:
                want = "early_tov" if r["tov"] > 0 else "early_trip" if r["fta"] > 0 else "early_none"
        assert r["group"] == want
    assert window.filter(pl.col("group").is_in(EARLY)).height > 600


def test_relabel_moves_only_its_rows(scripts: tuple[ModuleType, ModuleType], season: pl.DataFrame) -> None:
    ends = scripts[0]
    assert ends.relabel(season, "today").equals(season)
    old = season["two_for_one"].to_list()
    early = ends.relabel(season, "early")["two_for_one"].to_list()
    assert early == ["went" if g in EARLY else o for o, g in zip(old, season["group"].to_list(), strict=True)]
    shots = ends.relabel(season, "shots_only")["two_for_one"].to_list()
    first = season["first_shot_clock"].to_list()
    assert shots == ["other" if o == "held" and s is None else o for o, s in zip(old, first, strict=True)]
    assert old != early and old != shots


def test_expected_counts_restate(
    scripts: tuple[ModuleType, ModuleType], season: pl.DataFrame, window: pl.DataFrame, ordinary: list[dict[str, Any]]
) -> None:
    """Each possession's expected early ends: the ordinary rate of every second it was exposed, summed."""

    def lived(r: dict[str, Any]) -> float:
        sts = r["seconds_to_first_shot"]
        return max(0.0, sts if sts is not None else r["change_clock"] - r["end_seconds_remaining"])

    near = [r for r in ordinary if 60 < r["change_clock"] <= 120]
    going = [sum(floor(lived(r)) >= s for r in near) for s in range(60)]
    kinds = {
        "tov": lambda r: r["seconds_to_first_shot"] is None and r["tov"] > 0,
        "trip": lambda r: r["seconds_to_first_shot"] is None and r["tov"] == 0 and r["fta"] > 0,
    }
    got = scripts[0].expected(season, window)
    for kind, hit in kinds.items():
        seconds = [min(floor(lived(r)), 59) for r in near if hit(r)]
        rate = [seconds.count(s) / max(going[s], 1) for s in range(60)]
        want = []
        for r in window.to_dicts():
            spare = r["change_clock"] - FLOOR
            s = min(int(min(lived(r), spare)), 59)
            want.append(sum(rate[:s]) + (spare - s if lived(r) > spare else 1.0) * rate[s])
        assert got[f"{kind}_expected"].to_list() == pytest.approx(want)


def test_game_boot_does_not_depend_on_row_order(scripts: tuple[ModuleType, ModuleType], window: pl.DataFrame) -> None:
    """The interval is a function of the games, not of the order a group_by returns them in."""
    num, den = pl.col("group") == "went", pl.col("group").is_in(["went", "held"])
    runs = {scripts[0].game_boot(window.sample(fraction=1.0, shuffle=True, seed=s), num, den) for s in range(4)}
    assert len(runs) == 1
    est, lo, hi, n = runs.pop()
    counts = dict(window["group"].value_counts().iter_rows())
    assert n == counts["went"] + counts["held"] and est == pytest.approx(counts["went"] / n)
    assert lo < est < hi


def test_split_diff_restates(scripts: tuple[ModuleType, ModuleType], window: pl.DataFrame) -> None:
    """Each second's early ends go to the two sides at that second's go rate, at their mean net."""
    net: dict[int, dict[str, list[int]]] = defaultdict(lambda: {"went": [], "held": [], "early": []})
    for r in window.to_dicts():
        kind = "early" if r["group"] in EARLY else r["group"]
        if kind in ("went", "held", "early"):
            net[ceil(r["change_clock"])][kind].append(r["sequence_net"])
    num = den = 0.0
    for g in net.values():
        assert g["went"] and g["held"]
        go = len(g["went"]) / (len(g["went"]) + len(g["held"]))
        side = {
            k: (sum(g[k]) + p * sum(g["early"])) / (len(g[k]) + p * len(g["early"]))
            for k, p in (("went", go), ("held", 1 - go))
        }
        size = sum(len(v) for v in g.values())
        num, den = num + size * (side["went"] - side["held"]), den + size
    est, lo, hi, n = scripts[0].split_diff(window)
    assert est == pytest.approx(num / den) and n == den
    assert lo < est < hi


def test_noise_move_is_the_luck_in_a_rank(scripts: tuple[ModuleType, ModuleType], window: pl.DataFrame) -> None:
    """The mean rank move from resampling each team's games, against another resampler with its own draws."""
    games: dict[int, dict[str, list[int]]] = defaultdict(lambda: defaultdict(lambda: [0, 0]))
    for r in window.to_dicts():
        cell = games[r["offense_team_id"]][r["game_id"]]
        cell[0] += r["group"] == "went"
        cell[1] += r["group"] in ("went", "held")

    def ranks(rates: list[float]) -> np.ndarray:
        return pl.Series(rates).rank().to_numpy()

    cells = [np.array(list(g.values())) for g in games.values()]
    base = ranks([c[:, 0].sum() / c[:, 1].sum() for c in cells])
    rng, moves = np.random.default_rng(99), []
    for _ in range(400):
        draw = [c[rng.integers(0, len(c), len(c))] for c in cells]
        moves.append(np.abs(ranks([d[:, 0].sum() / d[:, 1].sum() for d in draw]) - base).mean())
    assert scripts[0].noise_move(window) == pytest.approx(np.mean(moves), abs=0.15)


def _hurry_rows(rows: list[dict[str, Any]], base: tuple[float, float]) -> list[dict[str, Any]]:
    """go, natural and excess per possession, by counting the ordinary shots that came as early."""
    mid = [r for r in rows if base[0] < r["change_clock"] <= base[1]]
    took = sorted(r["change_clock"] - r["first_shot_clock"] for r in mid if r["first_shot_clock"] is not None)
    out = []
    for r in rows:
        shot = r["first_shot_clock"]
        go = float(shot is not None and shot >= FLOOR)
        natural = bisect_right(took, r["change_clock"] - FLOOR + 1e-9) / len(mid)
        out.append({**r, "go": go, "natural": natural, "excess": go - natural})
    return out


def _in_window(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [r for r in rows if 33 < r["change_clock"] <= 46]


@pytest.mark.parametrize("base", [(120.0, 600.0), (60.0, 120.0)])
def test_natural_and_hurry_restate(
    scripts: tuple[ModuleType, ModuleType], ordinary: list[dict[str, Any]], base: tuple[float, float]
) -> None:
    college = scripts[1]
    frame = pl.DataFrame(ordinary, infer_schema_length=None)
    want = _hurry_rows(ordinary, base)
    got = college.with_natural(frame, FLOOR, base)
    for col in ("go", "natural", "excess"):
        assert got[col].to_list() == pytest.approx([r[col] for r in want])
    kept = _in_window(want)
    h = college.hurry(frame, FLOOR, base)
    assert h["n"] == len(kept) and h["games"] == len({r["game_id"] for r in kept})
    assert h["hurry"] == pytest.approx(np.mean([r["excess"] for r in kept]))
    by_game = defaultdict(list)
    for r in kept:
        by_game[r["game_id"]].append(r["excess"])
    cells = np.array([(sum(v), len(v)) for v in by_game.values()])
    rng = np.random.default_rng(99)
    draws = (cells[rng.integers(0, len(cells), len(cells))].sum(axis=0) for _ in range(1000))
    assert (h["lo"], h["hi"]) == pytest.approx(_quantiles([a / b for a, b in draws]), abs=0.004)


def test_team_hurry_uses_the_teams_own_pace(
    scripts: tuple[ModuleType, ModuleType], ordinary: list[dict[str, Any]]
) -> None:
    by_team = defaultdict(list)
    for r in ordinary:
        by_team[r["offense_team_id"]].append(r)
    rows = {t: _in_window(_hurry_rows(v, (120.0, 600.0))) for t, v in by_team.items()}
    mean = {t: float(np.mean([r["excess"] for r in v])) for t, v in rows.items()}
    league = sum(mean[t] * len(v) for t, v in rows.items()) / sum(map(len, rows.values()))
    got = scripts[1].team_hurry(pl.DataFrame(ordinary, infer_schema_length=None), FLOOR)
    assert got.height == 30 and got["z"].is_sorted(descending=True)
    for r in got.to_dicts():
        v = rows[r["team"]]
        var = float(np.mean([x["natural"] * (1 - x["natural"]) for x in v]))
        assert (r["n"], r["hurry"]) == (len(v), pytest.approx(mean[r["team"]]))
        assert r["z"] == pytest.approx((mean[r["team"]] - league) / sqrt(var / len(v)))
