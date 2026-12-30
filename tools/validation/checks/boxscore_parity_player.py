"""Player-level pbp-to-boxscore parity regression.

``boxscore_parity`` proves the team totals add up; it cannot see a carry
credited to the wrong runner or a returner whose id never resolved. This check
sums the pbp per ``(game_id, athlete_id, category)`` and joins ESPN's own
player box (the ``espn_cfb_player_box`` release, read from
``SDV_VALIDATION_DATA_ROOT``) on the athlete id.

Two rates per (category, stat, era), each against a committed floor:
  * ``exact`` -- of the lines found on both sides, the share that agree
  * ``coverage`` -- of ESPN's lines, the share the pbp produced at all. Ids
    that vanish (a garbled regex name, a lost roster join) drop this one.

Conventions match the team check: a sack is a carry for the sacked passer and
its yards are rushing yards; pass attempts exclude sacks. ESPN rows that are
not lines of the stat are dropped (tacklers with no sack, kickers with only
extra points). Before 2012 ESPN's player box lists about half the players
(O2), so coverage there is low by construction; the floors record it.

Both rates are graded only over games the pbp carries, so the check also
proves the population is whole:
  * ``games`` -- per season, the share of the games in ESPN's player box that
    the pbp carries under that same season, against its own floor
    (``floors_games``; a season with no floor yet is held to the lowest one).
    A dropped season, dropped games, games filed under a null or wrong season,
    and a season missing from the downloaded box fire here.
  * a floored era with no measured row (a null ``season`` / ``game_id``), a
    floored rate that measured nothing, an empty player box, or a missing
    required column each fire a WARN instead of reading as a clean run.

Refresh the floors with::

    python -m tools.validation.checks.boxscore_parity_player --refresh cfb_pbp

only after confirming a parity CHANGE is an improvement.

A refresh that would lower or remove a committed value is refused until rerun
with ``--accept-worse`` (or ``--accept-worse=PATH[,PATH]`` for named values only);
explain each one in the commit that lands the file.
"""

from __future__ import annotations

import glob
import json
import os
from pathlib import Path

import polars as pl

from tools.validation.checks._refresh_guard import lower_is_worse, parse_accept, write_guarded
from tools.validation.checks.boxscore_parity import _games_floors
from sportsdataverse.validation.findings import CheckContext, Finding, Severity

_FLOOR_DIR = Path(__file__).parent / "parity_floors"

#: Absolute percentage points an era may fall below its floor before firing.
DEFAULT_TOLERANCE_PP = 2.0

#: Snapshot key of the per-season ``games`` floors (share of ESPN's box games the pbp carries).
GAMES_KEY = "floors_games"

#: Percentage points a season's carried share may fall below its floor, about 4
#: games a season (as ``boxscore_parity.GAMES_TOLERANCE_PP``). ESPN's box is read
#: fresh each run, so a boxed game the pbp release lacks counts too. Both assets
#: come out of the same cfb-data daily build of the same game JSON, so in an open
#: season that gap means a failed pbp upload or ESPN games with no plays -- worth
#: a WARN, not a reason to widen the band.
GAMES_TOLERANCE_PP = 0.5

#: Era buckets: pre-2007 text, the 2007-13 "Last, First" feed, the 2014-19
#: vendor feed, and 2020 on (truncated / skipped-down feeds).
ERAS: tuple[tuple[str, int, int], ...] = (
    ("2004-06", 2004, 2006),
    ("2007-13", 2007, 2013),
    ("2014-19", 2014, 2019),
    ("2020+", 2020, 9999),  # open-ended: a new season must not fall out of the check
)

c = pl.col

_ID_COLUMNS = (
    "passer_player_id",
    "rusher_player_id",
    "receiver_player_id",
    "fg_kicker_player_id",
    "punter_player_id",
    "kickoff_return_player_id",
    "punt_return_player_id",
    "interception_player_id",
    "sack_player_id",
)
_FLAGS = (
    "pass_attempt",
    "completion",
    "sack",
    "rush",
    "int",
    "pass_td",
    "rush_td",
    "fg_attempt",
    "fg_made",
    "punt",
    "kickoff_tb",
    "kickoff_fair_catch",
    "punt_tb",
    "punt_fair_catch",
)
_REQUIRED = (
    "game_id",
    "season",
    *_ID_COLUMNS,
    *_FLAGS,
    "yds_receiving",
    "yds_rushed",
    "yds_sacked",
    "yds_punted",
    "yds_kickoff_return",
    "yds_punt_return",
    "yds_int_return",
)


class JoinKeyError(RuntimeError):
    """``game_id`` / ``athlete_id`` differ in dtype between pbp and ESPN, so the join would match nothing."""


def _b(col: str) -> pl.Expr:
    return (c(col) == True).fill_null(False)  # noqa: E712


def _n(col: str) -> pl.Expr:
    return c(col).fill_null(0)


def _int(col: str) -> pl.Expr:
    return c(col).str.replace_all(",", "").cast(pl.Float64, strict=False)


def _split(col: str, i: int, sep: str) -> pl.Expr:
    return c(col).str.split(sep).list.get(i, null_on_oob=True).cast(pl.Float64, strict=False)


def espn_box_glob() -> str:
    """Glob of ESPN's player-box parquet under ``SDV_VALIDATION_DATA_ROOT``.

    Returns:
        The expanded glob; it may match nothing.

    Example:
        Count the seasons on disk::

            import glob
            from tools.validation.checks import boxscore_parity_player

            len(glob.glob(boxscore_parity_player.espn_box_glob()))
    """
    return os.path.expandvars("${SDV_VALIDATION_DATA_ROOT}/cfb/player_box/parquet/player_box_*.parquet")


def floor_path(dataset: str) -> Path:
    """Path to the committed per-(category, stat, era) player floors for ``dataset``.

    Args:
        dataset: Registered dataset name.

    Returns:
        The floors JSON path; may not exist.

    Example:
        Inspect the shipped floors::

            import json
            from tools.validation.checks import boxscore_parity_player

            json.loads(boxscore_parity_player.floor_path("cfb_pbp").read_text())["floors"].keys()
    """
    return _FLOOR_DIR / f"{dataset}_player.json"


def pbp_player_lines(frame: pl.DataFrame) -> pl.DataFrame:
    """Sum the pbp to one row per ``(game_id, athlete_id, category)``, stats named like ESPN's keys.

    Args:
        frame: Play-by-play frame carrying the columns in ``_REQUIRED``.

    Returns:
        Long frame of player lines; stat columns are null where a category
        does not carry them.

    Example:
        Lines for one season::

            from tools.validation.checks import boxscore_parity_player
            from tools.validation.registry import resolve

            frame, _ = resolve("cfb_pbp")
            boxscore_parity_player.pbp_player_lines(frame).head()
    """

    def by(id_col: str, cat: str, mask: pl.Expr, **aggs: pl.Expr) -> pl.DataFrame:
        return (
            frame.filter(mask & c(id_col).is_not_null())
            .group_by("game_id", id_col)
            .agg(**aggs)
            .rename({id_col: "athlete_id"})
            .with_columns(category=pl.lit(cat))
        )

    comp, sack = _b("completion"), _b("sack")
    passing = by(
        "passer_player_id",
        "passing",
        _b("pass_attempt") | sack,
        completions=comp.sum(),
        passingAttempts=(_b("pass_attempt") & ~sack).sum(),
        passingYards=pl.when(comp).then(_n("yds_receiving")).otherwise(0).sum(),
        passingTouchdowns=_b("pass_td").sum(),
        interceptions=_b("int").sum(),
    )
    rushing = (
        pl.concat(
            [
                by(
                    "rusher_player_id",
                    "rushing",
                    _b("rush"),
                    rushingAttempts=pl.len(),
                    rushingYards=_n("yds_rushed").sum(),
                    rushingTouchdowns=_b("rush_td").sum(),
                ),
                by(
                    "passer_player_id",
                    "rushing",
                    sack,
                    rushingAttempts=pl.len(),
                    rushingYards=_n("yds_sacked").sum(),
                    rushingTouchdowns=pl.lit(0, pl.UInt32),
                ),
            ],
            how="diagonal_relaxed",
        )
        .group_by("game_id", "athlete_id", "category")
        .agg(c("rushingAttempts").sum(), c("rushingYards").sum(), c("rushingTouchdowns").sum())
    )
    receiving = by(
        "receiver_player_id",
        "receiving",
        comp,
        receptions=pl.len(),
        receivingYards=_n("yds_receiving").sum(),
        receivingTouchdowns=_b("pass_td").sum(),
    )
    kicking = by(
        "fg_kicker_player_id",
        "kicking",
        _b("fg_attempt"),
        fieldGoalsMade=_b("fg_made").sum(),
        fieldGoalAttempts=pl.len(),
    )
    punting = by("punter_player_id", "punting", _b("punt"), punts=pl.len(), puntYards=_n("yds_punted").sum())
    kick_ret = by(
        "kickoff_return_player_id",
        "kickReturns",
        c("yds_kickoff_return").is_not_null() & ~_b("kickoff_tb") & ~_b("kickoff_fair_catch"),
        kickReturns=pl.len(),
        kickReturnYards=_n("yds_kickoff_return").sum(),
    )
    punt_ret = by(
        "punt_return_player_id",
        "puntReturns",
        c("yds_punt_return").is_not_null() & ~_b("punt_tb") & ~_b("punt_fair_catch"),
        puntReturns=pl.len(),
        puntReturnYards=_n("yds_punt_return").sum(),
    )
    ints = by(
        "interception_player_id",
        "interceptions",
        _b("int"),
        interceptions=pl.len(),
        interceptionYards=_n("yds_int_return").sum(),
    )
    sacks = by("sack_player_id", "defensive", sack, sacks=pl.len().cast(pl.Float64))
    return pl.concat(
        [passing, rushing, receiving, kicking, punting, kick_ret, punt_ret, ints, sacks], how="diagonal_relaxed"
    )


#: category -> (stat, expression over an ESPN player-box row). 2004-05 files
#: published before October 18, 2026 carry passing as stat_1 ("c/att") and stat_2 (yards).
ESPN_STATS: dict[str, list[tuple[str, pl.Expr]]] = {
    "passing": [
        ("completions", pl.coalesce(_split("completions/passingAttempts", 0, "/"), _split("stat_1", 0, "/"))),
        ("passingAttempts", pl.coalesce(_split("completions/passingAttempts", 1, "/"), _split("stat_1", 1, "/"))),
        ("passingYards", pl.coalesce(_int("passingYards"), _int("stat_2"))),
        ("passingTouchdowns", _int("passingTouchdowns")),
        ("interceptions", _int("interceptions")),
    ],
    "rushing": [
        ("rushingAttempts", _int("rushingAttempts")),
        ("rushingYards", _int("rushingYards")),
        ("rushingTouchdowns", _int("rushingTouchdowns")),
    ],
    "receiving": [
        ("receptions", _int("receptions")),
        ("receivingYards", _int("receivingYards")),
        ("receivingTouchdowns", _int("receivingTouchdowns")),
    ],
    "kicking": [
        ("fieldGoalsMade", _split("fieldGoalsMade/fieldGoalAttempts", 0, "/")),
        ("fieldGoalAttempts", _split("fieldGoalsMade/fieldGoalAttempts", 1, "/")),
    ],
    "punting": [("punts", _int("punts")), ("puntYards", _int("puntYards"))],
    "kickReturns": [("kickReturns", _int("kickReturns")), ("kickReturnYards", _int("kickReturnYards"))],
    "puntReturns": [("puntReturns", _int("puntReturns")), ("puntReturnYards", _int("puntReturnYards"))],
    "interceptions": [("interceptions", _int("interceptions")), ("interceptionYards", _int("interceptionYards"))],
    "defensive": [("sacks", _int("sacks"))],
}

_ESPN_SOURCE_COLS = sorted(
    {
        "completions/passingAttempts",
        "passingYards",
        "passingTouchdowns",
        "interceptions",
        "rushingAttempts",
        "rushingYards",
        "rushingTouchdowns",
        "receptions",
        "receivingYards",
        "receivingTouchdowns",
        "fieldGoalsMade/fieldGoalAttempts",
        "punts",
        "puntYards",
        "kickReturns",
        "kickReturnYards",
        "puntReturns",
        "puntReturnYards",
        "interceptionYards",
        "sacks",
        "stat_1",
        "stat_2",
    }
)

#: ESPN rows that are not lines of the stat: tacklers with no sack, kickers with only extra points.
_ESPN_ROW_FILTER: dict[str, pl.Expr] = {
    "defensive": c("espn_sacks").fill_null(0) > 0,
    "kicking": c("espn_fieldGoalAttempts").fill_null(0) > 0,
}


def espn_player_lines(source_glob: str) -> pl.DataFrame:
    """Read ESPN's player box into one row per ``(game_id, athlete_id, category)``.

    Args:
        source_glob: Glob of ``player_box_*.parquet`` files.

    Returns:
        Long frame with ``season`` (Int64) and ``espn_<stat>`` Float64 columns;
        empty when the glob matches nothing.

    Example:
        Read the box under the data root::

            from tools.validation.checks import boxscore_parity_player as bpp

            bpp.espn_player_lines(bpp.espn_box_glob()).head()
    """
    frames = []
    for path in sorted(glob.glob(source_glob)):
        pb = pl.read_parquet(path)
        missing = [col for col in _ESPN_SOURCE_COLS if col not in pb.columns]
        pb = pb.with_columns(*[pl.lit(None, dtype=pl.String).alias(col) for col in missing])
        season = c("season").cast(pl.Int64, strict=False) if "season" in pb.columns else pl.lit(None, pl.Int64)
        for cat, stats in ESPN_STATS.items():
            part = pb.filter((c("category") == cat) & c("athlete_id").is_not_null())
            if part.height:
                frames.append(
                    part.select(
                        c("game_id").cast(pl.Int64),
                        c("athlete_id").cast(pl.Int64),
                        "athlete_name",
                        season=season,
                        category=pl.lit(cat),
                        **{f"espn_{s}": e for s, e in stats},
                    )
                )
    return pl.concat(frames, how="diagonal_relaxed") if frames else pl.DataFrame()


#: Schema of :func:`measure`'s result, so an empty measurement still has its columns.
_SUMMARY_SCHEMA = {
    "category": pl.String,
    "stat": pl.String,
    "era": pl.String,
    "exact": pl.UInt32,
    "differs": pl.UInt32,
    "espn_only": pl.UInt32,
    "pbp_only": pl.UInt32,
    "exact_pct": pl.Float64,
    "coverage_pct": pl.Float64,
}


def _era() -> pl.Expr:
    expr = pl.lit(None, pl.String)
    for name, lo, hi in reversed(ERAS):
        expr = pl.when(c("season").is_between(lo, hi)).then(pl.lit(name)).otherwise(expr)
    return expr


def measure(frame: pl.DataFrame, espn: pl.DataFrame) -> pl.DataFrame:
    """Compare pbp player lines with ESPN's, per (category, stat, era).

    Args:
        frame: Play-by-play frame carrying the columns in ``_REQUIRED``.
        espn: ESPN player lines from :func:`espn_player_lines`.

    Returns:
        One row per (category, stat, era) with line counts (``exact``,
        ``differs``, ``espn_only``, ``pbp_only``), ``exact_pct`` (of lines on
        both sides) and ``coverage_pct`` (of ESPN's lines). Empty (with those
        columns) when ESPN's side is empty.

    Raises:
        JoinKeyError: If ``game_id`` or ``athlete_id`` differ in dtype.

    Example:
        Measure the registered dataset::

            from tools.validation.checks import boxscore_parity_player as bpp
            from tools.validation.registry import resolve

            frame, _ = resolve("cfb_pbp")
            bpp.measure(frame, bpp.espn_player_lines(bpp.espn_box_glob()))
    """
    pbp = pbp_player_lines(frame)
    if espn.is_empty():
        return pl.DataFrame(schema=_SUMMARY_SCHEMA)
    for key in ("game_id", "athlete_id"):
        if pbp.schema[key] != espn.schema[key]:
            raise JoinKeyError(f"{key}: pbp {pbp.schema[key]} vs ESPN {espn.schema[key]}")
    games = _pbp_games(frame)
    espn = espn.join(games, on="game_id", how="semi")  # judge only games the pbp carries
    rows = []
    for cat, stats in ESPN_STATS.items():
        if any(f"espn_{s}" not in espn.columns for s, _ in stats):
            continue  # no ESPN line of this category in the box
        e = espn.filter((c("category") == cat) & _ESPN_ROW_FILTER.get(cat, pl.lit(True)))
        p = pbp.filter(c("category") == cat)
        j = e.join(p, on=["game_id", "athlete_id", "category"], how="full", coalesce=True)
        for s, _ in stats:
            if s not in j.columns:
                continue
            rows.append(
                j.select(
                    "game_id",
                    "category",
                    stat=pl.lit(s),
                    espn=c(f"espn_{s}").cast(pl.Float64),
                    pbp=c(s).cast(pl.Float64),
                )
            )
    if not rows:
        return pl.DataFrame(schema=_SUMMARY_SCHEMA)
    long = pl.concat(rows).join(games, on="game_id", how="inner").with_columns(era=_era())
    return (
        long.filter(c("era").is_not_null())
        .group_by("category", "stat", "era")
        .agg(
            exact=(c("espn").is_not_null() & c("pbp").is_not_null() & ((c("espn") - c("pbp")).abs() < 0.01)).sum(),
            differs=(c("espn").is_not_null() & c("pbp").is_not_null() & ((c("espn") - c("pbp")).abs() >= 0.01)).sum(),
            espn_only=(c("espn").is_not_null() & c("pbp").is_null()).sum(),
            pbp_only=(c("espn").is_null() & c("pbp").is_not_null()).sum(),
        )
        .with_columns(
            exact_pct=pl.when(c("exact") + c("differs") > 0).then(100.0 * c("exact") / (c("exact") + c("differs"))),
            coverage_pct=pl.when(c("exact") + c("differs") + c("espn_only") > 0).then(
                100.0 * (c("exact") + c("differs")) / (c("exact") + c("differs") + c("espn_only"))
            ),
        )
        .sort("category", "stat", "era")
        .cast(_SUMMARY_SCHEMA)
    )


#: metric -> (floors key in the snapshot, measured column)
METRICS: dict[str, tuple[str, str]] = {
    "exact": ("floors", "exact_pct"),
    "coverage": ("floors_coverage", "coverage_pct"),
}


def game_coverage(frame: pl.DataFrame, espn: pl.DataFrame) -> pl.DataFrame:
    """Per season, the share of the games in ESPN's player box that the pbp carries.

    :func:`measure` judges only games the pbp carries, and files each under the
    pbp's ``season``, so a season the pbp lost or a game filed under a null or
    wrong season would leave the era rates untouched. This counts ESPN's games
    instead, by the box's own ``season``: a game is carried only when the pbp
    has it under that same season (its first play's, as :func:`measure` takes it).

    Args:
        frame: Play-by-play frame carrying ``game_id`` and ``season``.
        espn: ESPN player lines from :func:`espn_player_lines`.

    Returns:
        One row per ESPN season: ``season``, ``n_espn``, ``n_carried`` and
        ``games_pct`` (100 * carried / ESPN games).

    Raises:
        JoinKeyError: If ``game_id`` differs in dtype between the two.

    Example:
        Count the carried games per season::

            from tools.validation.checks import boxscore_parity_player as bpp
            from tools.validation.registry import resolve

            frame, _ = resolve("cfb_pbp")
            print(bpp.game_coverage(frame, bpp.espn_player_lines(bpp.espn_box_glob())))
    """
    if frame.schema["game_id"] != espn.schema["game_id"]:
        raise JoinKeyError(f"game_id: pbp {frame.schema['game_id']} vs ESPN {espn.schema['game_id']}")
    carried = _pbp_games(frame).rename({"season": "pbp_season"})
    return (
        espn.filter(c("season").is_not_null())
        .select("game_id", "season")
        .sort("game_id", "season")
        .unique(subset="game_id", keep="first", maintain_order=True)
        .join(carried, on="game_id", how="left")
        .group_by("season")
        .agg(n_espn=pl.len(), n_carried=(c("pbp_season") == c("season")).fill_null(False).sum())
        .with_columns(games_pct=100.0 * c("n_carried") / c("n_espn"))
        .sort("season")
    )


def _pbp_games(frame: pl.DataFrame) -> pl.DataFrame:
    """One ``(game_id, season)`` per pbp game: the season of its first play."""
    return (
        frame.filter(c("game_id").is_not_null())
        .select("game_id", "season")
        .unique(subset="game_id", keep="first", maintain_order=True)
    )


def _warn(dataset: str, ctx: CheckContext, message: str, locator: dict, **kw: object) -> Finding:
    return Finding(
        "boxscore_parity_player",
        Severity.WARN,
        ctx.domain,
        dataset,
        message,
        locator=locator,
        needs_judgment=True,
        **kw,
    )


def run(dataset: str, frame: pl.DataFrame, ctx: CheckContext) -> list[Finding]:
    """Report (category, stat, era) player parity that fell below its floor.

    Skips (returning an empty list) when the floors are absent. Once they
    exist, an incomplete population is reported rather than graded as clean:
    a missing required column, an empty ESPN player box, a season short of its
    ``games`` floor (a season with no floor yet is held to the lowest committed
    one) or missing from the box, a floored era with no measured
    row, and a floored rate that measured nothing each fire a WARN.

    Args:
        dataset: Registered dataset name.
        frame: The data frame under validation.
        ctx: Check context; ``boxscore_parity_tolerance_pp`` and
            ``boxscore_parity_games_tolerance_pp`` override the tolerances.

    Returns:
        WARN Findings: one per (category, stat, era, metric) below floor minus
        tolerance or measured nothing, one per season short of its ``games``
        floor, one per floored era with no measured row, or a single one for
        missing required columns or an empty player box.

    Raises:
        JoinKeyError: Propagated from :func:`measure` and :func:`game_coverage`.

    Example:
        Run over the registered dataset::

            from tools.validation.checks import boxscore_parity_player
            from tools.validation.registry import resolve

            frame, ctx = resolve("cfb_pbp")
            boxscore_parity_player.run("cfb_pbp", frame, ctx)
    """
    fp = floor_path(dataset)
    if not fp.exists():
        return []
    snapshot = json.loads(fp.read_text(encoding="utf-8"))
    if missing := [col for col in _REQUIRED if col not in frame.columns]:
        return [
            _warn(
                dataset,
                ctx,
                f"player box-score parity not graded: {dataset} lacks required column(s) {missing}",
                {"metric": "missing", "columns": missing},
            )
        ]
    espn = espn_player_lines(espn_box_glob())
    if espn.is_empty():
        return [
            _warn(
                dataset,
                ctx,
                f"player box-score parity not graded: no ESPN player line under {espn_box_glob()}",
                {"metric": "missing"},
            )
        ]
    measured = measure(frame, espn)
    tol = ctx.thresholds.get("boxscore_parity_tolerance_pp", DEFAULT_TOLERANCE_PP)
    games_tol = ctx.thresholds.get("boxscore_parity_games_tolerance_pp", GAMES_TOLERANCE_PP)
    findings: list[Finding] = []

    # Completeness first: the rates below are graded only over games the pbp carries.
    coverage = {row["season"]: row for row in game_coverage(frame, espn).to_dicts()}
    for season, floor, note in _games_floors(snapshot, coverage):
        row = coverage.get(season)
        if row is None:
            findings.append(
                _warn(
                    dataset,
                    ctx,
                    f"player box-score parity not graded in {season}: ESPN's player box under "
                    f"{espn_box_glob()} has no game of that season",
                    {"season": season, "metric": "games"},
                    expected=round(floor, 2),
                )
            )
        elif row["games_pct"] < floor - games_tol:
            findings.append(
                _warn(
                    dataset,
                    ctx,
                    f"{dataset} carries {row['games_pct']:.1f}% of the {season} games in ESPN's player box "
                    f"({row['n_carried']:,} of {row['n_espn']:,}) vs floor {floor:.1f}%{note} "
                    f"(tolerance {games_tol}pp): games, their keys or their season are missing or mislabeled",
                    {"season": season, "metric": "games"},
                    expected=round(floor, 2),
                    actual=round(row["games_pct"], 2),
                    metric=round(row["games_pct"] - floor, 2),
                )
            )

    rows = {(f"{r['category']}.{r['stat']}", r["era"]): r for r in measured.to_dicts()}
    eras = {era for _, era in rows}
    floored = sorted(
        {(key, era) for fk, _ in METRICS.values() for key, per in snapshot.get(fk, {}).items() for era in per}
    )
    for era in sorted({era for _, era in floored} - eras):
        findings.append(
            _warn(
                dataset,
                ctx,
                f"player box-score parity not graded in {era}: no player line of that era was measured "
                f"(its seasons are missing from {dataset}, or their game_id / season keys are null)",
                {"era": era, "metric": "missing"},
            )
        )

    for key, era in floored:
        if era not in eras:
            continue  # reported once per era above
        category, stat = key.split(".", 1)
        row = rows.get((key, era), {})
        for metric, (floors_key, col) in METRICS.items():
            floor = snapshot.get(floors_key, {}).get(key, {}).get(era)
            if floor is None:
                continue
            locator = {"category": category, "stat": stat, "era": era, "metric": metric}
            value = row.get(col)
            if value is None:
                findings.append(
                    _warn(
                        dataset,
                        ctx,
                        f"{key} player parity ({metric}) not measured in {era}: "
                        f"no player line left to grade vs floor {floor:.1f}%",
                        locator,
                        expected=round(floor, 2),
                    )
                )
            elif value < floor - tol:
                findings.append(
                    _warn(
                        dataset,
                        ctx,
                        f"{key} player parity ({metric}) regressed in {era}: "
                        f"{value:.1f}% vs floor {floor:.1f}% (tolerance {tol}pp)",
                        locator,
                        expected=round(floor, 2),
                        actual=round(value, 2),
                        metric=round(value - floor, 2),
                    )
                )
    return findings


def _refresh(dataset: str, *, accept_worse: bool | tuple[str, ...] = False) -> int:
    from tools.validation.registry import resolve

    frame, _ = resolve(dataset)
    espn = espn_player_lines(espn_box_glob())
    measured = measure(frame, espn)
    if measured.is_empty():
        print(f"nothing measured -- is ESPN's player box under {espn_box_glob()}?")
        return 2
    payload: dict[str, object] = {"dataset": dataset, "tolerance_pp": DEFAULT_TOLERANCE_PP}
    for floors_key, col in METRICS.values():
        floors: dict[str, dict[str, float]] = {}
        for row in measured.to_dicts():
            if row[col] is not None:
                floors.setdefault(f"{row['category']}.{row['stat']}", {})[row["era"]] = round(row[col], 2)
        payload[floors_key] = floors
    payload[GAMES_KEY] = {str(r["season"]): round(r["games_pct"], 2) for r in game_coverage(frame, espn).to_dicts()}
    if rc := write_guarded(floor_path(dataset), payload, lower_is_worse, accept_worse=accept_worse):
        return rc
    print(f"wrote {floor_path(dataset)}: {measured.height} (category, stat, era) rows")
    return 0


if __name__ == "__main__":
    import sys

    args = sys.argv[1:]
    args, accept = parse_accept(args)
    if len(args) == 2 and args[0] == "--refresh":
        sys.exit(_refresh(args[1], accept_worse=accept))
    print(__doc__)
    sys.exit(2)
