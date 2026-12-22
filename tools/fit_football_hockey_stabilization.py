"""Stabilization points of the football and NHL rates: the sample where a rate is half signal.

The football and hockey half of ``tools/fit_rate_gates.py`` (basketball), on that tool's method and functions: a
player-season's or team-season's regular-season games in date order, odd against even, each half cut at the first
``n`` units; ``r(n) = n / (n + M)``, so ``r(M) = 0.5``. Rules, populations and seasons were fixed before the first run
in ``tools/validation/specs/2026-12-22-stabilization-and-conformal-prereg.md``. A study: nothing here is read by the
package and no published table or gate changes.

Usage::

    uv run python -m tools.fit_football_hockey_stabilization --data /tmp/stab --write
"""

from __future__ import annotations

import argparse
import math
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from functools import partial
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse._codegen_runtime import _fetch_release_parquet
from tools.fit_rate_gates import _corr, _half_rates, _halves, fit_m, gate

_BASE = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download"
FIXTURE = Path(__file__).resolve().parents[1] / "tests" / "fixtures" / "stabilization" / "football_hockey_fits.csv"

#: league -> (train, holdout) seasons: starting year in football, END year in the NHL.
SPANS: dict[str, tuple[range, range]] = {
    "nfl": (range(2010, 2020), range(2020, 2026)),
    "cfb": (range(2014, 2021), range(2021, 2026)),
    "nhl": (range(2011, 2021), range(2021, 2027)),
}
#: The college feed left the receiver off most incompletions in 2021-2024; the published per-target rates are withheld.
CFB_RECEIVING_HOLDOUT = range(2025, 2026)
#: Published qualifying floors, units per team game (the ``_rank`` population of the season tables).
FLOORS = {"passing": 14.0, "rushing": 6.25, "receiving": 1.875}
SEASON_GAMES = {"nfl": 17, "cfb": 12}
#: No published floor exists on the NHL box tables: these two are the study's own.
NHL_MIN = {"skater": 400.0, "goalie": 500.0}
MIN_ENTITIES = 60
HOLDS, WEAK = 0.40, 1 / 3
#: A team-game whose total yards sit this far from rushing plus passing yards is a feed error, dropped (after the first
#: run, so a deviation from the pre-registration): two of 20,590 college rows and no NFL one, UConn 2017 (11,571 yards: ESPN logs an
#: 11,131-yard penalty) and Arkansas 2014 (1,091 yards against 502).
MAX_YARD_GAP = 200.0
BOOTSTRAPS = 200

#: table -> rate -> (numerator, unit). Every rate is numerator / unit, both summed over games.
RATES: dict[str, dict[str, tuple[str, str]]] = {
    "passing": {
        "epa_per_dropback": ("EPA", "dropbacks"),
        "success_rate": ("success", "dropbacks"),
        "sack_rate": ("Sck", "dropbacks"),
        "comp_pct": ("Comp", "Att"),
        "yards_per_att": ("Yds", "Att"),
        "cpoe": ("comp_oe", "cpoe_att"),
        "td_rate": ("Pass_TD", "Att"),
        "int_rate": ("Int", "Att"),
    },
    "rushing": {
        "epa_per_carry": ("EPA", "Car"),
        "success_rate": ("success", "Car"),
        "yards_per_carry": ("Yds", "Car"),
    },
    "receiving": {
        "epa_per_target": ("EPA", "Tar"),
        "success_rate": ("success", "Tar"),
        "yards_per_target": ("Yds", "Tar"),
        "catch_rate": ("Rec", "Tar"),
    },
    "team": {
        f"{side}{name}": (f"{pre}{num}", f"{pre}{den}")
        for side, pre in (("off_", ""), ("def_", "o_"))
        for name, num, den in (
            ("epa_per_play", "EPA_overall_off", "scrimmage_plays"),
            ("yards_per_play", "total_off_yards", "scrimmage_plays"),
            ("epa_per_pass", "EPA_passing_overall", "passes"),
            ("epa_per_rush", "EPA_rushing_overall", "rushes"),
            ("stuff_rate", "rushing_stuff", "rushes"),
            ("opportunity_rate", "rushing_opportunity", "rushes"),
        )
    },
    "skater": {
        "goals_per_60": ("goals", "hours"),
        "points_per_60": ("points", "hours"),
        "shots_per_60": ("shots_on_goal", "hours"),
        "hits_per_60": ("hits", "hours"),
        "blocks_per_60": ("blocked_shots", "hours"),
        "shooting_pct": ("goals", "shots_on_goal"),
    },
    "goalie": {"save_pct": ("saves", "shots_against")},
    "nhl_team": {
        "goals_per_game": ("goals", "games"),
        "goals_against_per_game": ("o_goals", "games"),
        "shot_share": ("shots_on_goal", "shots_both"),
        "shooting_pct": ("goals", "shots_on_goal"),
        "save_pct": ("o_saved", "o_shots_on_goal"),
    },
}
CONTEXTS: tuple[tuple[str, str], ...] = (
    *((lg, t) for lg in ("nfl", "cfb") for t in ("passing", "rushing", "receiving", "team")),
    ("nhl", "skater_F"),
    ("nhl", "skater_D"),
    ("nhl", "goalie"),
    ("nhl", "nhl_team"),
)


def _read(data: Path, tag: str, name: str) -> pl.DataFrame:
    f = data / f"{tag}__{name}"
    if not f.exists():
        data.mkdir(parents=True, exist_ok=True)
        _fetch_release_parquet(f"{_BASE}/{tag}/{name}").write_parquet(f)
    return pl.read_parquet(f, use_pyarrow=True)


def _opponents(t: pl.DataFrame, cols: list[str]) -> pl.DataFrame:
    """``t`` (one row per team-game) with the other side's counts as ``o_<col>``; one-sided games are dropped."""
    opp = t.select("game_id", pl.col("team").alias("opp"), *[pl.col(c).alias(f"o_{c}") for c in cols])
    out = t.join(opp, on="game_id").filter(pl.col("team") != pl.col("opp"))
    if out.select(pl.struct("game_id", "team").is_duplicated().any()).item():
        raise ValueError("a game with more than two teams")
    return out


def _football(league: str, table: str, season: int, data: Path) -> pl.DataFrame:
    t = _read(data, f"espn_{league}_adv_{table}", f"adv_{table}_{season}.parquet").with_columns(
        pl.col("game_id", "season", "pos_team_id").cast(pl.Int64)
    )
    if league == "nfl":
        t = t.filter(pl.col("season_type") == 2).with_columns(pl.col("week").cast(pl.Int64).alias("game_date"))
    else:
        s = _read(data, "cfb_schedules", f"cfb_schedules_{season}.parquet").filter(pl.col("season_type") == "regular")
        sides = [
            s.select(
                pl.col("game_id", f"{x}_id").cast(pl.Int64), pl.col(f"{x}_division").alias("div"), "start_date"
            ).rename({f"{x}_id": "pos_team_id"})
            for x in ("home", "away")
        ]
        t = t.join(pl.concat(sides), on=["game_id", "pos_team_id"], how="inner", validate="m:1")
        t = t.with_columns(pl.col("start_date").alias("game_date"))
    t = t.rename({"pos_team_id": "team"})
    if table == "team":
        gap = pl.col("total_off_yards") - pl.col("rush_yards").fill_null(0) - pl.col("pass_yards").fill_null(0)
        bad = t.filter(gap.abs() > MAX_YARD_GAP)["game_id"].unique()
        t = t.filter(~pl.col("game_id").is_in(bad.implode()))
        cols = sorted({c for num, den in RATES["team"].values() for c in (num, den) if not c.startswith("o_")})
        t = _opponents(t.with_columns(pl.col(cols).cast(pl.Float64)), cols)
        t = t.with_columns(pl.col("team").cast(pl.Utf8).alias("team_id"))
    else:
        who = {"passing": "passer", "rushing": "rusher", "receiving": "receiver"}[table]
        unit = {"passing": pl.col("Att") + pl.col("Sck"), "rushing": pl.col("Car"), "receiving": pl.col("Tar")}[table]
        games = t.group_by("team").agg(pl.col("game_id").n_unique().alias("team_games"))
        t = t.drop_nulls(f"{who}_player_name").join(games, on="team", validate="m:1")
        t = t.with_columns(
            unit.cast(pl.Float64).alias("floor_unit"),
            (pl.col("SR") * unit).alias("success"),
            pl.format("{}|{}", "team", f"{who}_player_name").alias("team_id"),
        )
        if table == "passing":
            has = pl.col("xComp").is_not_null() & (pl.col("Att") > 0)
            # the NFL file counts the attempts CPOE is defined on; the college one scores every attempt
            att = pl.col("CPOE_att") if "CPOE_att" in t.columns else pl.col("Att")
            t = t.with_columns(
                pl.col("floor_unit").alias("dropbacks"),
                pl.when(has).then(pl.col("CPOE") * att).otherwise(0.0).fill_null(0.0).alias("comp_oe"),
                pl.when(has & pl.col("CPOE").is_not_null()).then(att).otherwise(0).alias("cpoe_att"),
            )
        total = pl.col("floor_unit").sum().over("team_id")
        t = t.filter(total >= FLOORS[table] * pl.col("team_games"))
    if league == "cfb":
        t = t.filter(pl.col("div") == "fbs")
    return t


def _hockey(table: str, end_year: int, data: Path) -> pl.DataFrame:
    kind = {"skater_F": "skater", "skater_D": "skater", "goalie": "goalie", "nhl_team": "team"}[table]
    t = _read(data, f"nhl_{kind}_boxscores", f"{kind}_box_{end_year}.parquet")
    # game_id is SSSSTTNNNN: type 02 is the regular season
    t = t.filter(pl.col("game_id").cast(pl.Int64) // 10_000 % 100 == 2).with_columns(pl.lit(end_year).alias("season"))
    if kind == "team":
        t = t.rename({"team_id": "team"}).with_columns(pl.col("goals", "shots_on_goal").cast(pl.Float64))
        t = _opponents(t, ["goals", "shots_on_goal"])
        return t.with_columns(
            pl.col("team").cast(pl.Utf8).alias("team_id"),
            pl.lit(1.0).alias("games"),
            (pl.col("shots_on_goal") + pl.col("o_shots_on_goal")).alias("shots_both"),
            (pl.col("o_shots_on_goal") - pl.col("o_goals")).alias("o_saved"),
        )
    if kind == "skater":
        t = t.filter((pl.col("position") == "D") if table == "skater_D" else (pl.col("position") != "D"))
        clock = pl.col("toi").str.split(":").list
        t = t.with_columns(
            ((clock.get(0).cast(pl.Float64) + clock.get(1).cast(pl.Float64) / 60) / 60).alias("hours")
        ).filter(pl.col("hours") > 0)
        enough = pl.col("hours").sum().over("player_id") * 60 >= NHL_MIN["skater"]
    else:
        t = t.filter(pl.col("shots_against") > 0)
        enough = pl.col("shots_against").sum().over("player_id") >= NHL_MIN["goalie"]
    return t.filter(enough).with_columns(pl.col("player_id").cast(pl.Utf8).alias("team_id"))


def rates_of(table: str) -> dict[str, tuple[str, str]]:
    """The rates of one context (forwards and defensemen share the skater set)."""
    return RATES["skater" if table.startswith("skater") else table]


def games(league: str, table: str, seasons: range, data: Path) -> pl.DataFrame:
    """One row per entity-game of ``table``: ``season, team_id`` (the entity), ``game_date`` and the rate counts."""
    cols = sorted({c for pair in rates_of(table).values() for c in pair})
    out = []
    for s in seasons:
        t = _hockey(table, s, data) if league == "nhl" else _football(league, table, s, data)
        out.append(
            t.select(
                pl.col("season").cast(pl.Int64),
                "team_id",
                pl.col("game_date").cast(pl.Utf8).str.zfill(2),
                pl.col("game_id").cast(pl.Int64),
                *[pl.col(c).cast(pl.Float64) for c in cols],
            )
        )
    return pl.concat(out)


def curve(t: pl.DataFrame, num: str, den: str) -> tuple[list[tuple[float, float, int]], list[pl.DataFrame]]:
    """``(n, r, entities)`` over a log grid of ``n`` units per half, and the half rates behind each point."""
    t = _halves(t.drop_nulls([num, den]))
    totals = t.group_by("season", "team_id").agg(pl.col(den).sum())[den].to_numpy() / 2
    lo, hi = np.quantile(totals, 0.15), np.quantile(totals, 0.97)
    pts, halves = [], []
    for n in np.unique(np.geomspace(max(lo / 4, t[den].filter(t[den] > 0).min()), hi * 0.9, 14)):
        w = _half_rates(t, num, den, den, float(n))
        if w.height >= MIN_ENTITIES:
            pts.append((float(((w["u_0"] + w["u_1"]) / 2).mean()), _corr(w["a"], w["b"]), w.height))
            halves.append(w)
    return pts, halves


def bootstrap(pts: list[tuple[float, float, int]], halves: list[pl.DataFrame], draws: int = BOOTSTRAPS) -> np.ndarray:
    """``M`` over ``draws`` resamples of the entities; one draw's weights are shared by every point of the curve."""
    keys = pl.concat([h.select("season", "team_id") for h in halves]).unique().sort("season", "team_id")
    keys = keys.with_row_index("i")
    rows = [
        h.join(keys, on=["season", "team_id"], how="left", validate="1:1").select("i", "a", "b").to_numpy().T
        for h in halves
    ]
    rng = np.random.default_rng(0)
    out = np.empty(draws)
    for d in range(draws):
        wt: np.ndarray = np.bincount(rng.integers(0, keys.height, keys.height), minlength=keys.height).astype(float)
        boot = []
        for (n, _, _), (i, a, b) in zip(pts, rows, strict=True):
            w = wt[i.astype(int)]
            da, db = a - np.average(a, weights=w), b - np.average(b, weights=w)
            r = (w * da * db).sum() / math.sqrt((w * da**2).sum() * (w * db**2).sum())
            boot.append((n, float(r), int(w.sum())))
        out[d] = fit_m(boot)
    return out


def verdict(train_m: float, hold_m: float) -> tuple[float, str]:
    """Holdout reliability at the train minimum, and the pre-registered word for it."""
    if not math.isfinite(train_m):
        return float("nan"), "never settles"
    r = gate(train_m) / (gate(train_m) + hold_m) if math.isfinite(hold_m) else 0.0
    return r, "holds" if r >= HOLDS else "weak" if r >= WEAK else "fails"


def fit(league: str, table: str, data: Path) -> list[dict]:
    """Train and holdout rows of every rate of one context."""
    train, hold = SPANS[league]
    if (league, table) == ("cfb", "receiving"):
        hold = CFB_RECEIVING_HOLDOUT
    rows = []
    for span, seasons in (("train", train), ("holdout", hold)):
        t = games(league, table, seasons, data)
        for rate, (num, den) in rates_of(table).items():
            pts, halves = curve(t, num, den)
            m = fit_m(pts)
            boot = bootstrap(pts, halves)
            lo, hi = np.quantile(boot, [0.05, 0.95], method="nearest")
            season_n = t.group_by("season", "team_id").agg(pl.col(den).sum())[den].median()
            rows.append(
                {
                    "league": league, "table": table, "rate": rate, "unit": den, "span": span,
                    "seasons": f"{seasons.start}-{seasons.stop - 1}", "m": m, "m_unclipped": fit_m(pts, math.inf), "m_lo90": float(lo), "m_hi90": float(hi),
                    "median_season_n": season_n, "entities": max(p[2] for p in pts),
                    "curve": ";".join(f"{n:.6g}:{r:.6g}:{k}" for n, r, k in pts),
                }
            )  # fmt: skip
    return rows


def _fit_context(data: Path, context: tuple[str, str]) -> list[dict]:
    return fit(*context, data)


def _num(m: float, unclipped: float | None = None) -> str:
    if math.isfinite(m):
        return f"{m:.3g}" if m < 1000 else f"{m:.0f}"
    return "never" if unclipped is None else f"never (~{unclipped:.0f})"


def season_floor(league: str, table: str) -> float | None:
    """The published qualifying floor over a full season, in the rate's unit (attempts count as dropbacks)."""
    return FLOORS[table] * SEASON_GAMES[league] if table in FLOORS else None


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--data", type=Path, required=True, help="cache folder for the release files")
    ap.add_argument("--write", action="store_true", help=f"write the curves to {FIXTURE}")
    args = ap.parse_args()
    with ProcessPoolExecutor(4, mp_context=multiprocessing.get_context("spawn")) as pool:
        rows = [r for part in pool.map(partial(_fit_context, args.data), CONTEXTS) for r in part]
    df = pl.DataFrame(rows)
    if args.write:
        FIXTURE.parent.mkdir(parents=True, exist_ok=True)
        df.write_csv(FIXTURE)
    print("| league | table | rate | unit | half signal at (90% range) | test seasons | published floor | verdict |")
    print("|---|---|---|---|---|---|---|---|")
    key = ["league", "table", "rate"]
    wide = df.filter(span="train").join(df.filter(span="holdout"), on=key, suffix="_h", maintain_order="left")
    for r in wide.iter_rows(named=True):
        rel, word = verdict(r["m"], r["m_h"])
        floor = season_floor(r["league"], r["table"])
        enough = "" if floor is None else f"{floor:.0f}, {'enough' if floor >= r['m_h'] else 'short'}"
        text = word if math.isnan(rel) else f"{word} ({rel:.2f})"
        print(
            f"| {r['league']} | {r['table']} | {r['rate']} | {r['unit']} | {_num(r['m'], r['m_unclipped'])} "
            f"({_num(r['m_lo90'])} to {_num(r['m_hi90'])}) | {_num(r['m_h'], r['m_unclipped_h'])} "
            f"({_num(r['m_lo90_h'])} to {_num(r['m_hi90_h'])}) | {enough} | {text} |"
        )


if __name__ == "__main__":
    main()
