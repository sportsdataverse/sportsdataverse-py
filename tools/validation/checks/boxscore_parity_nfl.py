"""NFL team box-score parity, graded on Game on Paper's displayed definitions.

Game on Paper's NFL game page shows a team box built from the play-by-play by
``NFLPlayProcess.create_box_score`` (its ``advBoxScore``), which nfl-data
publishes as the ``espn_nfl_adv_*`` releases. Where ESPN's own number is
missing, the page falls back to these columns (``officialTeamBox`` in the GoP
app). This check grades the columns the page reads, per team-game, against two
references that do not come from the same plays:

  * ``espn`` -- ESPN's official team box (``espn_nfl_team_box``, reshaped from
    the game summary's ``boxscore`` block, not from the plays), read from the
    data root next to the adv tables.
  * ``nflverse`` -- nflverse weekly team stats (``stats_team``), a committed
    oracle extracted with ``--extract-oracle``.

Displayed definitions (GoP column -> ESPN field -> nflverse column):

  * ``first_downs``: ``first_downs`` -> ``firstDowns`` (nflverse has no penalty
    first downs: ESPN only).
    A missing column counts as no matches and remains subject to the same floors.
  * ``total_yards``: ``off_yards`` -> ``totalYards`` ->
    ``passing_yards + rushing_yards - |sack_yards_lost|``
  * ``completions`` / ``pass_attempts``: ``Comp`` / ``Att`` summed over the
    team's ``adv_passing`` rows -> ``completionAttempts`` -> ``completions`` /
    ``attempts``
  * ``pass_yards``: ``pass_yards`` -> ``netPassingYards`` -> ``passing_yards``.
    GoP's column is gross (before sacks); ESPN's is net and nflverse's gross,
    so ESPN parity here measures the label gap, not a parser defect.
  * ``rushes`` / ``rush_yards``: ``rushes`` / ``rush_yards`` ->
    ``rushingAttempts`` / ``rushingYards`` -> ``carries`` / ``rushing_yards``
  * ``penalties`` / ``penalty_yards``: ``penalties`` / ``penalty_yards`` ->
    ``totalPenaltiesYards`` -> ``penalties`` / ``penalty_yards``
  * ``third_down_conversions`` / ``third_down_opportunities``: from
    ``adv_team_usage`` -> ``thirdDownEff`` (ESPN only)

Turnovers are left out: ``adv_turnover.turnovers`` is ESPN-sourced where ESPN
has it (``espn_sourced``), so grading it against ESPN would be circular.

Two rates are graded per (reference, stat, season) against committed floors
measured from the current published data: ``exact`` (share of joined
team-games where GoP equals the reference) and ``joined`` (share of GoP's
team-games that joined the reference at all, so a join that silently shrinks
cannot pass as a stable rate). Regular season and postseason only.

Regenerate the nflverse oracle, then refresh the floors::

    python -m tools.validation.checks.boxscore_parity_nfl --extract-oracle 2002 2026
    python -m tools.validation.checks.boxscore_parity_nfl --refresh

only after confirming a parity CHANGE is an improvement -- never to silence a
regression you have not explained. A refresh that would lower or remove any
floor is refused until rerun with ``--accept-worse``, and rates inside the
tolerance band are not written as floors (they could never fire).
"""

from __future__ import annotations

import argparse
import glob
import io
import json
import os
import urllib.request
from pathlib import Path

import polars as pl

from tools.validation.checks._parity_floors import grade, refresh
from sportsdataverse.validation.findings import CheckContext, Finding, Severity

DATASET = "nfl_espn_adv_team"
_HERE = Path(__file__).parent
_ORACLE_DIR = _HERE / "oracles"
_FLOOR_DIR = _HERE / "parity_floors"
_ESPN_DIR = "${SDV_VALIDATION_NFL_DATA_ROOT}/nfl/espn"
_NFLVERSE_URL = (
    "https://github.com/nflverse/nflverse-data/releases/download/stats_team/stats_team_week_{season}.parquet"
)
_SEASON_TYPES = (2, 3)  # ESPN: regular season, postseason
DEFAULT_TOLERANCE_PP = 2.0
_KEY = ["game_id", "team_id"]

c = pl.col

#: stat -> (ESPN column, nflverse column or None); GoP's column is the stat name.
STATS: dict[str, tuple[str, str | None]] = {
    "first_downs": ("espn_first_downs", None),
    "total_yards": ("espn_total_yards", "nflverse_total_yards"),
    "completions": ("espn_completions", "nflverse_completions"),
    "pass_attempts": ("espn_pass_attempts", "nflverse_attempts"),
    "pass_yards": ("espn_net_passing_yards", "nflverse_passing_yards"),
    "rushes": ("espn_rushing_attempts", "nflverse_carries"),
    "rush_yards": ("espn_rushing_yards", "nflverse_rushing_yards"),
    "penalties": ("espn_penalties", "nflverse_penalties"),
    "penalty_yards": ("espn_penalty_yards", "nflverse_penalty_yards"),
    "third_down_conversions": ("espn_third_down_conversions", None),
    "third_down_opportunities": ("espn_third_down_opportunities", None),
}
_NFLVERSE_COLUMNS = [
    "season",
    "game_id",
    "team",
    "completions",
    "attempts",
    "passing_yards",
    "sack_yards_lost",
    "carries",
    "rushing_yards",
    "penalties",
    "penalty_yards",
]
#: ESPN abbreviations that nflverse spells differently (nflverse uses the current
#: abbreviation in every season); every other team matches.
_ESPN_TO_NFLVERSE = {"WSH": "WAS", "LAR": "LA", "STL": "LA", "SD": "LAC", "OAK": "LV"}


def oracle_path() -> Path:
    """Path to the committed nflverse team-stats oracle.

    Returns:
        The oracle parquet path; may not exist.
    """
    return _ORACLE_DIR / f"{DATASET}_nflverse_team_stats.parquet"


def floor_path() -> Path:
    """Path to the committed per-(reference, stat, season) floors.

    Returns:
        The floors JSON path; may not exist.
    """
    return _FLOOR_DIR / f"{DATASET}.json"


class _InvalidBox(ValueError):
    """A source has ambiguous identities or invalid counts."""


def _ids(frame: pl.DataFrame, source: str, keys: list[str]) -> pl.DataFrame:
    """Do not let a fractional team ID truncate to a real team's key."""
    for key in keys:
        values = frame[key]
        ids = values.cast(pl.Int64, strict=False)
        if ids.null_count() or (ids <= 0).any() or values.dtype == pl.Boolean:
            raise _InvalidBox(f"{source}: invalid {key}")
        if (values.dtype.is_float() or values.dtype.is_decimal()) and (values != ids).any():
            raise _InvalidBox(f"{source}: fractional {key}")
        frame = frame.with_columns(ids)
    return frame


def _read(table: str, seasons: list[int], columns: list[str]) -> pl.DataFrame | None:
    root = os.path.expandvars(_ESPN_DIR)
    paths = sorted(p for s in seasons for p in glob.glob(f"{root}/{table}/{table}_{s}.parquet"))
    if not paths:
        return None
    keys = [k for k in ("game_id", "team_id", "pos_team_id") if k in columns]
    frames = []
    for path in paths:
        # A relaxed union can otherwise promote Boolean keys and counts to integers.
        frame = _ids(pl.read_parquet(path, columns=columns), table, keys)
        frames.append(_passing_counts(frame) if table == "adv_passing" else frame)
    return pl.concat(frames, how="vertical_relaxed")


def _split(col: str, sep: str, names: tuple[str, str]) -> list[pl.Expr]:
    parts = c(col).cast(pl.String).str.split(sep)
    left, right = (parts.list.get(i, null_on_oob=True).str.strip_chars().cast(pl.Int64, strict=False) for i in range(2))
    valid = (left >= 0) & (right >= 0) & (parts.list.len() == 2)
    if col != "totalPenaltiesYards":
        valid &= left <= right
    return [pl.when(valid).then(value).alias(name) for value, name in zip((left, right), names, strict=True)]


def _passing_counts(passing: pl.DataFrame) -> pl.DataFrame:
    """Normalize each raw count before combining files."""
    schema = passing.schema

    def count(name: str) -> pl.Expr:
        dtype = schema[name]
        if not (dtype.is_numeric() or dtype == pl.String):
            return pl.lit(None, dtype=pl.Int64)
        value = c(name).cast(pl.Int64, strict=False)
        valid = value >= 0
        if dtype.is_float() or dtype.is_decimal():
            valid &= c(name) == value
        return pl.when(valid).then(value)

    return passing.with_columns(Comp=count("Comp"), Att=count("Att"))


def _passing_totals(passing: pl.DataFrame) -> pl.DataFrame:
    """One unknown count makes its sum unknown. Impossible pairs invalidate both sums."""

    def total(name: str) -> pl.Expr:
        possible = (c("Comp") <= c("Att")).fill_null(True)
        return pl.when((possible & c(name).is_not_null()).all()).then(c(name).sum())

    return passing.group_by("game_id", team_id=c("pos_team_id")).agg(
        completions=total("Comp"),
        pass_attempts=total("Att"),
    )


def _same_dtypes(left: pl.DataFrame, right: pl.DataFrame, keys: list[str]) -> None:
    for k in keys:
        if left.schema[k] != right.schema[k]:
            raise TypeError(f"join key {k!r}: {left.schema[k]} vs {right.schema[k]}")


def gop_box(adv_team: pl.DataFrame) -> pl.DataFrame:
    """GoP's displayed team box, one row per ``(game_id, team_id)``.

    Args:
        adv_team: ``espn_nfl_adv_team`` rows (the frame under validation).

    Returns:
        ``season``, ``game_id``, ``team_id`` and one column per tracked stat;
        ``adv_passing`` and ``adv_team_usage`` are read from the data root for
        the same seasons (their stats are null when those files are absent).
    """
    regular = adv_team.filter(c("season_type").is_in(_SEASON_TYPES))
    regular = _ids(regular, "adv_team", ["game_id", "pos_team_id", "season"])
    seasons = sorted(regular.get_column("season").unique().to_list())
    team = regular.select(
        "season",
        "game_id",
        team_id=c("pos_team_id"),
        first_downs=c("first_downs") if "first_downs" in adv_team.columns else pl.lit(None, pl.Int64),
        total_yards=c("off_yards"),
        pass_yards=c("pass_yards"),
        rushes=c("rushes"),
        rush_yards=c("rush_yards"),
        penalties=c("penalties"),
        penalty_yards=c("penalty_yards"),
    )
    passing = _read("adv_passing", seasons, ["game_id", "pos_team_id", "Comp", "Att"])
    if passing is not None:
        team = team.join(_passing_totals(passing), on=_KEY, how="left")
    usage = _read(
        "adv_team_usage", seasons, ["game_id", "pos_team_id", "third_down_conversions", "third_down_opportunities"]
    )
    if usage is not None:
        team = team.join(usage.rename({"pos_team_id": "team_id"}), on=_KEY, how="left")
    return team


def espn_box(seasons: list[int]) -> pl.DataFrame | None:
    """ESPN's official team box for ``seasons``, parsed to integers.

    Args:
        seasons: Seasons to read from ``<data root>/nfl/espn/team_box``.

    Returns:
        One row per ``(game_id, team_id)`` with the ``espn_*`` columns and the
        team's nflverse abbreviation (``nflverse_game_id`` plus ``team``), or
        None when no ``team_box`` file is under the data root.
    """
    cols = [
        "game_id",
        "team_id",
        "team_abbreviation",
        "nflverse_game_id",
        "firstDowns",
        "totalYards",
        "completionAttempts",
        "netPassingYards",
        "rushingAttempts",
        "rushingYards",
        "totalPenaltiesYards",
        "thirdDownEff",
    ]
    box = _read("team_box", seasons, cols)
    if box is None:
        return None
    num = lambda col: c(col).cast(pl.Int64, strict=False)  # noqa: E731
    return box.select(
        *_KEY,
        "nflverse_game_id",
        team=c("team_abbreviation").replace(_ESPN_TO_NFLVERSE),
        espn_first_downs=num("firstDowns"),
        espn_total_yards=num("totalYards"),
        espn_net_passing_yards=num("netPassingYards"),
        espn_rushing_attempts=num("rushingAttempts"),
        espn_rushing_yards=num("rushingYards"),
        *_split("completionAttempts", "/", ("espn_completions", "espn_pass_attempts")),
        *_split("totalPenaltiesYards", "-", ("espn_penalties", "espn_penalty_yards")),
        *_split("thirdDownEff", "-", ("espn_third_down_conversions", "espn_third_down_opportunities")),
    )


def measure(
    gop: pl.DataFrame,
    espn: pl.DataFrame,
    nflverse: pl.DataFrame | None,
    *,
    issues: list[str] | None = None,
) -> pl.DataFrame:
    """Exact and joined rates per (reference, stat, season).

    Args:
        gop: Output of :func:`gop_box`.
        espn: Output of :func:`espn_box`.
        nflverse: The committed nflverse oracle, or None to grade ESPN only.
        issues: Collect conflicting duplicate diagnostics while grading unambiguous rows.
            Without this list an ambiguous source stops the measurement or floor refresh.

    Returns:
        ``reference``, ``stat``, ``season``, ``n`` (joined team-games with the
        reference value present), ``exact_pct`` (null when ``n`` is 0),
        ``joined_n`` (GoP team-games) and ``joined_pct``; every season GoP has gets a row per stat.
    """

    def once(source: str, frame: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
        # Repeated captures are fine when every graded value agrees.
        distinct = frame.unique()
        duplicates = distinct.select(keys).is_duplicated()
        if duplicates.any():
            conflict = distinct.filter(duplicates).select(keys).unique().sort(keys)
            message = f"{source}: {conflict.height} conflicting team-game keys, first {conflict.row(0)}"
            if issues is None:
                raise _InvalidBox(message)
            issues.append(message)
            return distinct.filter(~duplicates)
        return distinct

    _same_dtypes(gop, espn, _KEY)
    with_espn = once("GoP", gop, _KEY).join(
        once("ESPN", espn, _KEY).with_columns(__espn=pl.lit(True)), on=_KEY, how="left", coalesce=True
    )
    if issues is not None:
        for column in ("espn_completions", "espn_penalties", "espn_third_down_conversions"):
            missing = with_espn.filter(c("__espn") & c(column).is_null()).select(_KEY).sort(_KEY)
            if missing.height:
                issues.append(f"{column}: {missing.height} missing or invalid pairs, first {missing.row(0)}")
    refs = {"espn": (with_espn, c("__espn").fill_null(False), 0)}
    if nflverse is not None:
        nflverse = _ids(nflverse, "nflverse", ["season"])
        nv = nflverse.select(
            "season",
            nflverse_game_id=c("game_id"),
            team=c("team"),
            nflverse_total_yards=c("passing_yards") + c("rushing_yards") - c("sack_yards_lost").abs(),
            **{f"nflverse_{col}": c(col) for col in _NFLVERSE_COLUMNS[3:] if col != "sack_yards_lost"},
        )
        keys = ["season", "nflverse_game_id", "team"]
        _same_dtypes(with_espn, nv, keys)
        refs["nflverse"] = (
            # Only seasons the oracle covers: a season extracted later is not
            # graded against nflverse until the oracle is refreshed.
            with_espn.filter(c("season").is_in(nflverse.get_column("season").unique().implode())).join(
                once("nflverse", nv, keys).with_columns(__nflverse=pl.lit(True)),
                on=keys,
                how="left",
            ),
            c("__nflverse").fill_null(False),
            1,
        )
    rows = []
    for ref, (frame, joined, idx) in refs.items():
        per_season = frame.group_by("season").agg(joined_n=pl.len(), joined_pct=100.0 * joined.sum() / pl.len())
        for stat, pair in STATS.items():
            theirs = pair[idx]
            if theirs is None or stat not in frame.columns or theirs not in frame.columns:
                continue
            # Left from every season, so a join that matches nothing still
            # reports joined_pct = 0 instead of dropping the row.
            stat_rates = (
                frame.filter(c(theirs).is_not_null())
                .group_by("season")
                # A null GoP value is what the page shows as missing: never a match.
                .agg(n=pl.len(), exact_pct=100.0 * (c(stat) == c(theirs)).fill_null(False).sum() / pl.len())
            )
            rows.append(
                per_season.join(stat_rates, on="season", how="left").with_columns(
                    c("n").fill_null(0), reference=pl.lit(ref), stat=pl.lit(stat)
                )
            )
    if not rows:
        return pl.DataFrame()
    return pl.concat(rows).select("reference", "stat", "season", "n", "exact_pct", "joined_n", "joined_pct")


def _measure_frame(frame: pl.DataFrame, issues: list[str] | None = None) -> pl.DataFrame:
    gop = gop_box(frame)
    espn = espn_box(sorted(gop.get_column("season").unique().to_list()))
    if espn is None:
        return pl.DataFrame()
    nflverse = pl.read_parquet(oracle_path()) if oracle_path().exists() else None
    return measure(gop, espn, nflverse, issues=issues)


_REQUIRED = (
    "season",
    "season_type",
    "game_id",
    "pos_team_id",
    "off_yards",
    "pass_yards",
    "rushes",
    "rush_yards",
    "penalties",
    "penalty_yards",
)


def run(dataset: str, frame: pl.DataFrame, ctx: CheckContext) -> list[Finding]:
    """Report (reference, stat, season) rates that fell below their measured floor.

    Any dataset other than ``nfl_espn_adv_team`` returns no findings. For that
    dataset, missing floors, required columns or measurable rows return one WARN
    naming what is missing (a skip must not read as a clean run, and the cron
    opens its drift issue on this check's WARNs), and a
    floor whose grade could not be measured for a season present in ``frame``
    (say ``adv_passing`` is absent) is a WARN, not a silent pass; so is a floor
    season after the frame's first season that has no rows at all, and a season
    in ``frame`` that has no floors yet (measure it with ``--refresh``). Every
    graded (reference, stat, metric) also gets one INFO finding, its platform
    gate: the season nearest failing, its rate, floor and tolerance
    (:func:`~tools.validation.checks._parity_floors.grade`).

    Args:
        dataset: Registered dataset name; only ``nfl_espn_adv_team`` is graded.
        frame: ``espn_nfl_adv_team`` rows.
        ctx: Check context (``boxscore_parity_tolerance_pp`` overrides the
            default tolerance).

    Returns:
        One WARN per (reference, stat, season, metric) below floor minus
        tolerance or not measured, per floor season missing from ``frame`` and
        per ``frame`` season without floors; one INFO gate per (reference,
        stat, metric). Ambiguous keys and missing ESPN pairs also produce WARNs.

    Example:
        Run over the registered dataset::

            from tools.validation.checks import boxscore_parity_nfl
            from tools.validation.registry import resolve

            frame, ctx = resolve("nfl_espn_adv_team")
            for f in boxscore_parity_nfl.run("nfl_espn_adv_team", frame, ctx):
                print(f.message)
    """
    if dataset != DATASET:
        return []

    def finding(severity: Severity, message: str, **kw: object) -> Finding:
        return Finding("boxscore_parity_nfl", severity, ctx.domain, dataset, message, **kw)

    fp = floor_path()
    missing = [col for col in _REQUIRED if col not in frame.columns]
    if not fp.exists() or missing:
        why = f"no floors at {fp.name}" if not fp.exists() else f"missing columns {missing}"
        return [finding(Severity.WARN, f"GoP box parity skipped: {why}")]
    floors = json.loads(fp.read_text(encoding="utf-8"))
    issues: list[str] = []
    try:
        measured = _measure_frame(frame, issues)
    except _InvalidBox as exc:
        return [finding(Severity.WARN, f"GoP box parity skipped: {exc}")]
    warnings = [finding(Severity.WARN, message, needs_judgment=True) for message in issues]
    if measured.is_empty():
        return warnings + [
            finding(
                Severity.WARN,
                "GoP box parity skipped: nothing measured (no ESPN team_box under the data root, or no regular/post-season rows)",
            )
        ]
    tol = ctx.thresholds.get("boxscore_parity_tolerance_pp", DEFAULT_TOLERANCE_PP)
    seasons = {str(s) for s in frame.get_column("season").unique().to_list() if s is not None}
    return warnings + grade("boxscore_parity_nfl", dataset, ctx.domain, seasons, floors, measured, tol)


def _extract(first: int, last: int) -> int:
    frames = []
    for season in range(first, last + 1):
        try:
            # polars' native reader asks GitHub's release CDN for byte ranges,
            # which it answers with HTTP 501: fetch the bytes first.
            with urllib.request.urlopen(_NFLVERSE_URL.format(season=season), timeout=60) as resp:  # noqa: S310
                f = pl.read_parquet(io.BytesIO(resp.read()), columns=_NFLVERSE_COLUMNS)
        except Exception as exc:  # noqa: BLE001 -- a missing season is reported, not fatal
            print(f"skip {season}: {exc}")
            continue
        frames.append(f.with_columns(c("season").cast(pl.Int64)))
    if not frames:
        return 2
    oracle = pl.concat(frames, how="vertical_relaxed").sort("game_id", "team")
    _ORACLE_DIR.mkdir(parents=True, exist_ok=True)
    oracle.write_parquet(oracle_path())
    print(
        f"wrote {oracle_path()}: {oracle.height:,} team-games, seasons {oracle['season'].min()}-{oracle['season'].max()}"
    )
    return 0


def _refresh(*, accept_worse: bool | tuple[str, ...] = False) -> int:
    from tools.validation.registry import resolve

    frame, _ = resolve(DATASET)
    issues: list[str] = []
    try:
        measured = _measure_frame(frame, issues)
    except _InvalidBox as exc:
        print(exc)
        return 3
    if issues:
        for message in issues:
            print(message)
        return 3
    return refresh(DATASET, measured, floor_path(), DEFAULT_TOLERANCE_PP, accept_worse=accept_worse)


def main(argv: list[str] | None = None) -> int:
    """CLI: ``--extract-oracle FIRST LAST`` or ``--refresh``.

    Args:
        argv: Arguments (default ``sys.argv[1:]``).

    Returns:
        Exit 0 on success, 2 for missing inputs, 3 for a blocked floor refresh.
    """
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--extract-oracle", nargs=2, type=int, metavar=("FIRST", "LAST"))
    g.add_argument("--refresh", action="store_true")
    ap.add_argument(
        "--accept-worse",
        nargs="?",
        const="",
        metavar="PATH[,PATH]",
        help="write floors even where they fell, all of them or only those under the named paths (explain each)",
    )
    args = ap.parse_args(argv)
    if args.extract_oracle:
        return _extract(*args.extract_oracle)
    accept = args.accept_worse
    return _refresh(accept_worse=False if accept is None else (True if accept == "" else tuple(accept.split(","))))


if __name__ == "__main__":
    raise SystemExit(main())
