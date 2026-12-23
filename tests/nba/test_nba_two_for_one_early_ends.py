"""The 2-for-1 measurement scripts, function by function, on the real 2023-24 NBA season.

``tools/models/nba_two_for_one_early_ends.py`` (early turnovers and foul trips) and the hurry functions of
``tools/models/ncaa_two_for_one_window.py``, which read the same columns for a pro season. The season is the
release capture in ``tests/fixtures/bb_possession_flags``, with ``fta`` / ``tov`` and the schedule from the one in
``tests/fixtures/bb_team_season_rates``. Each function is checked against a plain restatement of its rule; the
mutants that must turn these red are in ``tests/mutants/registry.yaml`` (group ``two-for-one-scripts``).
"""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Callable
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
EARLY = ("early_tov", "early_trip")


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


def _flagged(league: str, year: int) -> pl.DataFrame:
    """The capture's possessions with both flag sets and the ``fta`` / ``tov`` of the second capture."""
    flags, rates = FIX / "bb_possession_flags", FIX / "bb_team_season_rates"
    pbp = pl.read_parquet(flags / f"{league}_pbp_{year}.parquet")
    poss = pl.read_parquet(flags / f"{league}_possessions_{year}.parquet")
    poss = add_two_for_one_flags(add_possession_flags(poss, pbp), pbp)
    key = ["game_id", "possession_number"]
    box = pl.read_parquet(rates / f"{league}_possessions_{year}.parquet").select(*key, "fta", "tov")
    assert {k: poss.schema[k] for k in key} == {k: box.schema[k] for k in key}
    joined = poss.join(box, on=key, how="inner", validate="1:1")
    assert joined.height > 0.99 * poss.height
    return joined


def _season_frame(ends: ModuleType, league: str, year: int, poss: pl.DataFrame) -> pl.DataFrame:
    """``season_frame`` with the release loaders answering from the captures (NBA loaders take the START year)."""
    sched = pl.read_parquet(FIX / "bb_team_season_rates" / f"{league}_schedule_{year}.parquet")
    asked = [year - 1] if league == "nba" else [year]

    def answer(frame: pl.DataFrame) -> Callable[[list[int]], pl.DataFrame]:
        def load(seasons: list[int]) -> pl.DataFrame:
            assert seasons == asked
            return frame

        return load

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(ends, f"load_{league}_stats_possessions", answer(poss))
        patch.setattr(ends, f"load_{league}_stats_schedules", answer(sched))
        return ends.season_frame(league, year)


@pytest.fixture(scope="module")
def season(scripts: tuple[ModuleType, ModuleType]) -> pl.DataFrame:
    """``season_frame`` on the captures."""
    return _season_frame(scripts[0], "nba", 2024, _flagged("nba", 2024))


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


def _moved(got: list[Any], want: list[Any]) -> int:
    """How many values differ: a count, so a failure on a whole season prints one line."""
    return sum(g != w for g, w in zip(got, want, strict=True))


def _width(reps: list[float]) -> float:
    lo, hi = _quantiles(reps)
    return hi - lo


def _game_resamples(games: pl.Series, statistic: Callable[[np.ndarray], float]) -> list[float]:
    """``statistic`` of the row weights from 1,000 draws of as many whole games as there are."""
    index = games.rank("dense").to_numpy().astype(int) - 1
    n, rng = index.max() + 1, np.random.default_rng(99)
    return [statistic(np.bincount(rng.integers(0, n, n), minlength=n)[index].astype(float)) for _ in range(1000)]


def test_groups_row_by_row(window: pl.DataFrame) -> None:
    for r in window.to_dicts():
        want = r["two_for_one"]
        if want == "other":
            if r["first_shot_clock"] is not None:
                want = "gap_shot"
            elif r["end_seconds_remaining"] < FLOOR:
                want = "gap_noshot"
            else:
                want = "early_tov" if r["tov"] > 0 else "early_trip"
                assert r["tov"] > 0 or r["fta"] > 0
        assert r["group"] == want
    assert window.filter(pl.col("group").is_in(EARLY)).height > 600


def test_season_frame_keeps_the_summarys_possessions(scripts: tuple[ModuleType, ModuleType]) -> None:
    """Regular season, outside garbage time, late only within 10: each filter alone drops real rows here.

    The 2025 WNBA capture, because it holds playoff games too.
    """
    poss = _flagged("wnba", 2025)
    sched = pl.read_parquet(FIX / "bb_team_season_rates" / "wnba_schedule_2025.parquet")
    kinds = dict(sched.select("game_id", "season_type").iter_rows())
    got = _season_frame(scripts[0], "wnba", 2025, poss)
    kept = {(r["game_id"], r["possession_number"]) for r in got.filter(pl.col("group").is_not_null()).to_dicts()}
    want, dropped = set(), dict.fromkeys(("playoffs", "garbage", "margin"), 0)
    for r in poss.filter(pl.col("two_for_one").is_not_null()).to_dicts():
        fails = {
            "playoffs": kinds[r["game_id"]] != "regular-season",
            "garbage": r["is_garbage_time"],
            "margin": r["period"] >= 4 and abs(r["margin_at_change"]) > 10,
        }
        if not any(fails.values()):
            want.add((r["game_id"], r["possession_number"]))
        elif sum(fails.values()) == 1:
            dropped[next(k for k, v in fails.items() if v)] += 1
    assert len(kept ^ want) == 0
    assert min(dropped.values()) > 0, dropped
    assert {kinds[g] for g in got["game_id"].unique()} == {"regular-season"}


def test_an_early_end_of_neither_kind_raises(scripts: tuple[ModuleType, ModuleType]) -> None:
    """No season has one; a feed that did would be miscounted as a foul trip, so it stops instead."""
    poss = _flagged("wnba", 2025).with_columns(pl.lit(0, dtype=pl.Int64).alias(c) for c in ("fta", "tov"))
    with pytest.raises(ValueError, match="neither a turnover nor a foul trip"):
        _season_frame(scripts[0], "wnba", 2025, poss)


def test_a_season_the_release_lacks_stops_the_tool(scripts: tuple[ModuleType, ModuleType]) -> None:
    """The loaders only warn about a missing season; pooling the rest would write a partial table under the usual name."""
    with pytest.raises(ValueError, match="returned no rows"):
        _season_frame(scripts[0], "wnba", 2025, _flagged("wnba", 2025).clear())


@pytest.mark.parametrize(
    ("tool", "folders"),
    [
        ("nba_two_for_one_early_ends", 1),
        ("nba_two_for_one_league", 1),
        ("nba_two_for_one_window", 1),
        ("nba_two_for_one_parity", 2),
    ],
)
def test_the_retired_folder_arguments_are_refused(tool: str, folders: int, tmp_path: Path) -> None:
    """They used to pick the files read; ignoring them would rewrite the tables from other inputs than the ones named."""
    script = Path(__file__).parents[2] / "tools" / "models" / f"{tool}.py"
    run = subprocess.run([sys.executable, str(script), *[str(tmp_path)] * folders], capture_output=True, text=True)
    assert run.returncode == 2
    assert "unrecognized arguments" in run.stderr


def test_the_parity_tool_does_not_read_a_folder_as_its_table(tmp_path: Path) -> None:
    """The old command could name the producer folder alone."""
    script = Path(__file__).parents[2] / "tools" / "models" / "nba_two_for_one_parity.py"
    run = subprocess.run([sys.executable, str(script), str(tmp_path)], capture_output=True, text=True)
    assert run.returncode == 1
    assert "reference table not found" in run.stderr


def test_relabel_moves_only_its_rows(scripts: tuple[ModuleType, ModuleType], season: pl.DataFrame) -> None:
    ends = scripts[0]
    assert ends.relabel(season, "today").equals(season)
    old = season["two_for_one"].to_list()
    group = season["group"].to_list()
    scenarios = {
        "early": ("went", "went"),
        "both_held": ("held", "held"),
        "tov_went": ("went", "other"),
        "tov_went_trip_held": ("went", "held"),
        "tov_held_trip_went": ("held", "went"),
    }
    assert set(ends.SCENARIOS) == set(scenarios)
    for rule, (tov, trip) in scenarios.items():
        want = [{"early_tov": tov, "early_trip": trip}.get(g, o) for o, g in zip(old, group, strict=True)]
        assert _moved(want, old) > 0 and _moved(ends.relabel(season, rule)["two_for_one"].to_list(), want) == 0
    with pytest.raises(ValueError, match="unknown rule"):
        ends.relabel(season, "tov_gone")
    first = season["first_shot_clock"].to_list()
    want = ["other" if o == "held" and s is None else o for o, s in zip(old, first, strict=True)]
    assert _moved(want, old) > 0 and _moved(ends.relabel(season, "shots_only")["two_for_one"].to_list(), want) == 0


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


def test_rate_ratios_read_quarters_1_to_3_only(
    scripts: tuple[ModuleType, ModuleType], season: pl.DataFrame, window: pl.DataFrame
) -> None:
    """Late fouls would lift the trip ratio."""
    frame = scripts[0].natural(season, scripts[0].expected(season, window))
    got = {name: (n, value) for name, n, value, _lo, _hi in scripts[0].measures(season, frame)}
    rows = [r for r in frame.to_dicts() if r["period"] < 4]
    assert len(rows) < frame.height
    for kind in ("tov", "trip"):
        want = sum(r["group"] == f"early_{kind}" for r in rows) / sum(r[f"{kind}_expected"] for r in rows)
        assert got[f"{kind}_rate_ratio"][1] == pytest.approx(want)
    groups = window["group"].to_list()
    went = sum(g in ("went", "early_tov", "early_trip") for g in groups)
    assert got["go_rate_early"] == (went + groups.count("held"), pytest.approx(went / (went + groups.count("held"))))


def test_game_boot_does_not_depend_on_row_order(scripts: tuple[ModuleType, ModuleType], window: pl.DataFrame) -> None:
    """The interval is a function of the games, not of the order a group_by returns them in."""
    num, den = pl.col("group") == "went", pl.col("group").is_in(["went", "held"])
    runs = {scripts[0].game_boot(window.sample(fraction=1.0, shuffle=True, seed=s), num, den) for s in range(4)}
    assert len(runs) == 1
    est, lo, hi, n = runs.pop()
    counts = dict(window["group"].value_counts().iter_rows())
    assert n == counts["went"] + counts["held"] and est == pytest.approx(counts["went"] / n)
    went, kept = (window.select("game_id", x.alias("x")) for x in (num, den))
    reps = _game_resamples(
        window["game_id"], lambda w: (w * went["x"].to_numpy()).sum() / (w * kept["x"].to_numpy()).sum()
    )
    assert (hi - lo) == pytest.approx(_width(reps), rel=0.12)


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

    kinds = window.select(
        pl.when(pl.col("group").is_in(EARLY)).then(pl.lit("early")).otherwise(pl.col("group")).alias("k"),
        pl.col("change_clock").ceil().cast(pl.Int64).alias("b"),
        "sequence_net",
    )
    mask = {k: (kinds["k"] == k).to_numpy() for k in ("went", "held", "early")}
    sec, pts = kinds["b"].to_numpy(), kinds["sequence_net"].to_numpy()

    def statistic(w: np.ndarray) -> float:
        n = {k: np.bincount(sec[m], w[m], 47) for k, m in mask.items()}
        s = {k: np.bincount(sec[m], w[m] * pts[m], 47) for k, m in mask.items()}
        live = (n["went"] > 0) & (n["held"] > 0)
        n, s = ({k: v[live] for k, v in x.items()} for x in (n, s))
        p = n["went"] / (n["went"] + n["held"])
        went = (s["went"] + p * s["early"]) / (n["went"] + p * n["early"])
        held = (s["held"] + (1 - p) * s["early"]) / (n["held"] + (1 - p) * n["early"])
        return float(np.average(went - held, weights=sum(n.values())))

    assert statistic(np.ones(window.height)) == pytest.approx(est)
    assert (hi - lo) == pytest.approx(_width(_game_resamples(window["game_id"], statistic)), rel=0.12)


def test_corr_boot_centers_seasons_and_draws_every_team(
    scripts: tuple[ModuleType, ModuleType], window: pl.DataFrame
) -> None:
    """Each season's level comes out first, and a resample draws as many teams as there are.

    The captures hold one season, so its quarters stand in for seasons: their early-end and go rates sit at
    different levels, which an uncentered correlation would mix in.
    """
    quarters = window.filter(pl.col("period") <= 4)
    t = scripts[0].team_rows(quarters.with_columns(pl.col("period").cast(pl.Int64).alias("season")))
    assert t.height == 120 and t["go"].null_count() == 0
    rows = t.select("season", "offense_team_id", "go", "early_rate").to_dicts()
    level = {
        s: [np.mean([r[c] for r in rows if r["season"] == s]) for c in ("go", "early_rate")]
        for s in {r["season"] for r in rows}
    }
    teams = defaultdict(list)
    for r in rows:
        teams[r["offense_team_id"]].append([r["go"] - level[r["season"]][0], r["early_rate"] - level[r["season"]][1]])
    part = [np.array(v) for v in teams.values()]
    raw = np.corrcoef([r["go"] for r in rows], [r["early_rate"] for r in rows])[0, 1]
    want = np.corrcoef(np.vstack(part).T)[0, 1]
    assert abs(raw - want) > 0.05  # the centering matters on these rows
    est, lo, hi, n = scripts[0].corr_boot(t, "go", "early_rate")
    assert n == t.height and est == pytest.approx(want)
    rng = np.random.default_rng(99)
    reps = [
        np.corrcoef(np.vstack([part[i] for i in rng.integers(0, len(part), len(part))]).T)[0, 1] for _ in range(1000)
    ]
    assert (hi - lo) == pytest.approx(_width(reps), rel=0.12)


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
