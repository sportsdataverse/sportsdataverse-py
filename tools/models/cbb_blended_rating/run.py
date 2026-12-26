"""Blended college player rating (register row ACC-2026-0497): coverage, fit, rehearse, score, rate.

The plan, the seasons and the pass rule were written down before anything was fitted (2026-12-25). Seasons are
ending years. This builds and tests a rating; it publishes nothing.

Three changes came after practice runs on seasons through 2022 and before any later season was opened: minutes joined
the starting values, point 4 shrinks teammates' differences by a factor fitted per rating, and fitting seasons are
held to a looser lineup rule than the held-out ones.

The women's run (2026-12-26) has the same rules and one more: the blend has to beat the on-court rating at two season
weights, the plan's 0.5 and the women's own 0.75 (``model.ON_COURT``).

* ``coverage`` -- share of Division I games with known lineups. A season needs 90%.
* ``fit``      -- choose the settings and fit the constants on 2012 to 2022. Refuses any later season.
* ``rehearse`` -- the whole pass rule on fitted seasons only: fit on 2013 to 2017 (those that meet the lineup rule),
  score 2018, 2019, 2020 and 2022. A dry run of the code. It decides nothing.
* ``score``    -- the one look at 2023 to 2026. It needs constants that are committed, unchanged since, and fitted
  on final inputs, and it refuses to run twice.
* ``rate``     -- season tables from committed constants, one local parquet file per season. Not a test.

``--final-inputs`` says the files under ``--root`` were downloaded after the stats.ncaa.org rebuild finished
(NM-0311). Without it a fit is marked as a rehearsal, and ``score`` will not take it.

Usage::

    uv run python -m tools.models.cbb_blended_rating.run coverage --root DIR --seasons 2012 2013
    uv run python -m tools.models.cbb_blended_rating.run fit --root DIR --out constants.json [--final-inputs]
    uv run python -m tools.models.cbb_blended_rating.run rehearse --root DIR --out rehearsal.json
    uv run python -m tools.models.cbb_blended_rating.run score --root DIR --constants constants.json --out result.json
    uv run python -m tools.models.cbb_blended_rating.run rate --root DIR --constants constants.json --out FOLDER
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from collections.abc import Callable
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from tools.models.cbb_blended_rating import fit, model, rate, score
from tools.models.cbb_blended_rating.data import DATASETS, Season, load_seasons, person_bridge
from tools.models.cbb_blended_rating.model import Constants, Rating

HISTORY = list(range(2012, 2023))
HELD_OUT = [2023, 2024, 2025, 2026]
REHEARSAL_FIT, REHEARSAL_SCORE = [2013, 2014, 2015, 2016, 2017], [2018, 2019, 2020, 2022]
MIN_COVERAGE = 0.90
CARRY_OVER = [round(0.05 * i, 2) for i in range(31)]
NAME_CHANGES = Path(__file__).resolve().parents[3] / "tests/fixtures/ncaa_rapm"


def name_changes(league: str) -> pl.DataFrame:
    return pl.read_parquet(NAME_CHANGES / f"ncaa_{'wbb' if league == 'womens' else 'mbb'}_name_changes.parquet")


def end_raters(k: Constants) -> "list[str]":
    """The blend and its player rivals: the ratings points 3 and 4 compare."""
    return ["blend", "box_only", *k.on_court]


def refuse_held_out(seasons: "list[int]") -> None:
    """Fitting may not see a held-out season, or anything after it."""
    late = [s for s in seasons if s >= min(HELD_OUT)]
    if late:
        raise SystemExit(f"seasons {late} are held out: only `score` may open them, once")


def fingerprint(root: Path, seasons: "list[int]") -> "dict[str, str]":
    """Short sha256 of every input file, so a later run can show it read the same bytes."""
    names = [f"{d}_{s}.parquet" for s in seasons for d in DATASETS]
    return {n: hashlib.sha256((root / n).read_bytes()).hexdigest()[:16] for n in names}


def frozen_constants(path: Path, league: str) -> "tuple[Constants, dict[str, str]]":
    """Constants fit to score with: this league's, final inputs, committed, and untouched since the commit."""
    saved = json.loads(path.read_text(encoding="utf-8"))
    fitted_on = saved.get("league", "(no league recorded)")
    if fitted_on != league:
        raise SystemExit(f"these constants were fitted on the {fitted_on} seasons, not the {league}")
    if not saved["final_inputs"]:
        raise SystemExit("these constants are a rehearsal: refit with --final-inputs after the rebuild")

    def git(*args: str) -> str:
        done = subprocess.run(["git", "-C", str(path.resolve().parent), *args], capture_output=True, text=True)
        return done.stdout.strip() if done.returncode == 0 else ""

    if not git("ls-files", path.name) or git("status", "--porcelain", "--", path.name):
        raise SystemExit("commit the constants, unchanged, before the held-out look")
    k = Constants(**saved["constants"])
    if {n: len(c) for n, c in k.coef.items()} != {n: 2 * len(f) for n, f in model.FEATURES.items()}:
        raise SystemExit("these constants were fitted for other features than this code uses")
    if k.on_court != model.ON_COURT[league]:
        raise SystemExit("these constants name other on-court rivals than this code uses")
    if set(k.carry_over) != set(end_raters(k)):
        raise SystemExit("these constants have no carry-over factor for every rating")
    return k, saved["inputs"]


def season_ends(
    seasons: "dict[int, Season]", look: fit.Look, final: Rating, k: Constants
) -> "tuple[dict[str, Rating], Rating, pl.DataFrame]":
    """Point 4's season-end ratings, the next season's own on-court rating, and who moved."""
    whole = look.whole
    assert whole is not None
    year = whole.seen.season
    after = seasons[year + 1]
    team = model.team_rating(after.stints, k)[0]
    past = [seasons[y] for y in (year - 1, year - 2) if y in seasons]
    ends = {
        "blend": final,
        "box_only": model.prior_only(whole.features, "box", k, whole.intercept, whole.hca),
        **{n: model.on_court_only(whole.seen, past, whole.team, w) for n, w in k.on_court.items()},
    }
    return ends, model.on_court_only(after, [], team, decay=1.0), model.player_features(after, team, [final], k)


def carry_over(
    seasons: "dict[int, Season]", looks: "dict[int, fit.Look]", finals: "dict[int, Rating]", k: Constants
) -> "dict[str, float]":
    """For each season-end rating, the ``CARRY_OVER`` factor that lined up best with the next season on average."""
    lined_up: "dict[str, list[list[float]]]" = {n: [] for n in end_raters(k)}
    for year, look in looks.items():
        if year + 1 not in seasons or seasons[year + 1].coverage["mostly_rated"] < MIN_COVERAGE:
            continue
        ends, target, groups = season_ends(seasons, look, finals[year], k)
        for n, r in ends.items():
            lined_up[n].append([score.next_season(r, target, groups, m)["all"] or 0.0 for m in CARRY_OVER])
    return {n: CARRY_OVER[int(np.argmax(np.mean(v, axis=0)))] if v else 1.0 for n, v in lined_up.items()}


def evaluate(
    seasons: "dict[int, Season]", k: Constants, targets: "list[int]", *, ranges: bool = True
) -> "dict[str, Any]":
    """Every point of the pass rule on ``targets``. ``seasons`` also holds the years before them."""
    looks, finals = fit.walk(seasons, k, k.starting, targets)

    def past(year: int) -> "list[Season]":
        return [seasons[y] for y in (year - 1, year - 2) if y in seasons]

    def on_court(weight: float) -> "Callable[[int, fit.Look], Rating]":
        return lambda y, v: model.on_court_only(v.seen, past(y), v.team, weight)

    other = "P2" if k.starting == "P1" else "P1"
    raters = {
        "blend": lambda y, v: model.blend(v.seen, v.features, v.team, k.starting, k),
        "blend_other_start": lambda y, v: model.blend(v.seen, v.features, v.team, other, k),
        "box_only": lambda y, v: model.prior_only(v.features, "box", k, v.intercept, v.hca),
        **{n: on_court(w) for n, w in k.on_court.items()},
        "team_only": lambda y, v: model.team_only(v.features, v.intercept, v.hca),
        "starting_values_only": lambda y, v: model.prior_only(v.features, k.starting, k, v.intercept, v.hca),
    }
    rated: "dict[str, dict[int, Rating]]" = {n: {y: r(y, v) for y, v in looks.items()} for n, r in raters.items()}
    games = {
        n: pl.concat(
            [score.game_errors(looks[y].later, r).with_columns(pl.lit(y).alias("season")) for y, r in by.items()]
        )
        for n, by in rated.items()
    }
    against = {n: score.beats(games["blend"], games[n]) for n in games if n != "blend"}
    newest = max(targets)
    out: "dict[str, Any]" = {
        # First, by itself: the earlier held-out seasons were partly seen by a 2026-09 study of the same idea.
        "newest_season": {"season": newest, **{n: a["by_season"][newest] for n, a in against.items()}},
        "seasons": targets,
        "starting_values": k.starting,
        "recruiting": "not used: grades cover the 2025 and 2026 classes only",
        "error": {
            n: {
                "per_possession": float(g["sse"].sum()) / float(g["poss"].sum()),
                "game_margin_mae": g["game_error"].abs().mean(),
            }
            for n, g in games.items()
        },
        "against": against,
    }

    # Point 4: season-end ratings against the next season's on-court rating, fitted on that season alone.
    ahead = {}
    next_misses = []
    for year in targets:
        if year + 1 not in seasons:
            continue
        ends, target, groups = season_ends(seasons, looks[year], finals[year], k)
        ahead[year] = {n: score.next_season(r, target, groups, k.carry_over[n]) for n, r in ends.items()}
        if ranges:
            whole = looks[year].whole
            assert whole is not None
            final = model.blend(whole.seen, whole.features, whole.team, k.starting, k, compute_se=True)
            next_misses.append(fit.range_misses(final, target))
    out["next_season"] = ahead
    mean = {n: float(np.mean([a[n]["all"] for a in ahead.values()])) for n in end_raters(k)}
    out["next_season_mean"] = mean

    if next_misses:  # reported, not required: point 5 compares two ratings that share games, this one does not
        miss = np.concatenate(next_misses)
        out["range_80_next_season"] = {"players": len(miss), "held": float((miss <= fit.Z80 * k.range_scale).mean())}

    # Point 5: does the 80% range hold the season's final rating?
    if ranges:
        held = {}
        for year, v in looks.items():
            early = model.blend(v.seen, v.features, v.team, k.starting, k, compute_se=True)
            miss = fit.range_misses(early, finals[year])
            held[year] = {"players": len(miss), "held": float((miss <= fit.Z80 * k.range_scale).mean())}
            held[year]["scale_for_80"] = fit.range_scale(miss)
        total = sum(h["players"] for h in held.values())
        out["range_80"] = {"by_season": held, "held": sum(h["held"] * h["players"] for h in held.values()) / total}
    out["team_sum"] = {y: score.team_sums(finals[y], seasons[y].stints) for y in targets}
    out["by_group"] = {
        n: {y: score.by_group(looks[y].later, rated[n][y], looks[y].features) for y in targets} for n in end_raters(k)
    }
    checks = {
        "3 beats box only": out["against"]["box_only"]["pass"],
        "3 beats on-court only": all(out["against"][n]["pass"] for n in k.on_court),
        "4 next season": mean["blend"] > max(mean[n] for n in end_raters(k) if n != "blend"),
        "6 team sum": all(t["within_1"] >= 0.90 for t in out["team_sum"].values()),
    }
    if ranges:
        checks["5 error bars"] = 0.75 <= out["range_80"]["held"] <= 0.85
    out["checks"] = checks
    out["pass"] = ranges and all(checks.values())
    return out


def fitted(
    seasons: "dict[int, Season]", targets: "list[int]", *, league: str = "mens", ranges: bool = True
) -> "tuple[Constants, dict[str, object]]":
    """Moments, settings, coefficients and the range factor from ``targets``. Nothing later is touched.

    A season without enough known lineups is not a target. It still serves as the next season's past. Fitting asks
    for 90% of games with ten linked players on at least 95% of possessions; the held-out seasons are held to every
    possession (``rated``).
    """
    targets = [y for y in targets if seasons[y].coverage["mostly_rated"] >= MIN_COVERAGE]
    upto = {y: s for y, s in seasons.items() if y <= max(targets)}
    moments = model.box_moments([s for y, s in upto.items() if y in targets])
    start = Constants(moments, on_court=dict(model.ON_COURT[league]))
    k, tried = fit.tune(upto, start, targets)
    looks, finals = fit.walk(upto, k, k.starting, targets)
    k = replace(k, carry_over=carry_over(upto, looks, finals, k))
    if ranges:
        misses = [
            fit.range_misses(model.blend(v.seen, v.features, v.team, k.starting, k, compute_se=True), finals[y])
            for y, v in looks.items()
        ]
        k = replace(k, range_scale=fit.range_scale(np.concatenate(misses)))
    return k, tried


def _write(path: Path, payload: "dict[str, Any]") -> None:
    path.write_text(json.dumps(payload, indent=1) + "\n", encoding="utf-8")
    print(f"wrote {path}")


def main(argv: "list[str] | None" = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("step", choices=("coverage", "fit", "rehearse", "score", "rate"))
    ap.add_argument("--root", type=Path, required=True, help="folder of release files; missing ones are downloaded")
    ap.add_argument("--league", choices=("mens", "womens"), default="mens")
    ap.add_argument("--seasons", type=int, nargs="+", default=HISTORY, help="coverage and rate")
    ap.add_argument("--constants", type=Path)
    ap.add_argument("--out", type=Path)
    ap.add_argument("--final-inputs", action="store_true")
    ap.add_argument("--no-ranges", action="store_true", help="rehearse only: skip the error bars (minutes, 2 GB)")
    a = ap.parse_args(argv)
    changes = name_changes(a.league)
    if a.step != "coverage" and a.out is None:
        ap.error("--out is required")
    if min(a.seasons) < min(HISTORY):
        ap.error(f"the data start at {min(HISTORY)}")

    if a.step == "coverage":
        if not a.final_inputs:
            refuse_held_out(a.seasons)
        for year, s in load_seasons(a.seasons, a.root, league=a.league, name_changes=changes).items():
            c = s.coverage
            rule = "rated" if year in HELD_OUT else "mostly_rated"
            verdict = "counts" if c[rule] >= MIN_COVERAGE else "does not count"
            print(f"{year} {verdict}: games all known {c['rated']:.3f}, 95% known {c['mostly_rated']:.3f}")
        return 0
    if a.step == "fit":
        seasons = load_seasons(HISTORY, a.root, league=a.league, name_changes=changes)
        k, tried = fitted(seasons, fit.FIT_TARGETS, league=a.league)
        inputs = fingerprint(a.root, HISTORY)
        payload = {"league": a.league, "final_inputs": a.final_inputs, "constants": asdict(k)}
        _write(a.out, {**payload, "tried": tried, "inputs": inputs})
        return 0
    if a.step == "rehearse":
        seasons = load_seasons(HISTORY, a.root, league=a.league, name_changes=changes)
        k, tried = fitted(seasons, REHEARSAL_FIT, league=a.league, ranges=not a.no_ranges)
        report = evaluate(seasons, k, REHEARSAL_SCORE, ranges=not a.no_ranges)
        _write(a.out, {"rehearsal": True, "settings": {**asdict(k), "moments": None}, "tried": tried, **report})
        return 0
    if a.constants is None:
        ap.error(f"{a.step} needs --constants")
    if a.step == "rate":
        k, _ = frozen_constants(a.constants, a.league)
        years = list(range(min(HISTORY), max(a.seasons) + 1))
        seasons = load_seasons(years, a.root, league=a.league, name_changes=changes)
        rosters = {y: pl.read_parquet(a.root / f"team_rosters_{y}.parquet") for y in years}
        bridge = person_bridge(list(rosters.values()), changes)
        a.out.mkdir(parents=True, exist_ok=True)
        for year, (season, features, rating) in rate.ratings(seasons, k).items():
            if year in a.seasons:
                table = rate.season_table(season, features, rating, rosters[year], bridge, k)
                table.write_parquet(a.out / f"blended_rating_{a.league}_{year}.parquet")
                print(f"{year}: {table.height} players, {table['has_rating'].sum()} rated")
        return 0
    if a.out.exists():
        raise SystemExit(f"{a.out} exists: the held-out seasons are looked at once")
    k, inputs = frozen_constants(a.constants, a.league)
    seasons = load_seasons(HISTORY + HELD_OUT, a.root, league=a.league, name_changes=changes)
    if fingerprint(a.root, HISTORY) != inputs:
        raise SystemExit("the 2012 to 2022 files are not the ones the constants were fitted on")
    short = [y for y in HELD_OUT if seasons[y].coverage["rated"] < MIN_COVERAGE]
    if short:
        raise SystemExit(f"{short} miss the lineup rule: nothing was scored. The plan has to say what happens then")
    counted = {y: seasons[y].coverage for y in HELD_OUT}
    _write(a.out, {"rehearsal": False, "coverage": counted, **evaluate(seasons, k, HELD_OUT)})
    return 0


if __name__ == "__main__":
    sys.exit(main())
