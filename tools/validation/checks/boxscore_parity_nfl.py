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

  * ``first_downs``: ``first_downs_created + penalty_first_downs_created`` ->
    ``firstDowns`` (nflverse has no penalty first downs: ESPN only)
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

from tools.validation.checks._refresh_guard import lower_is_worse, write_guarded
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


def _read(table: str, seasons: list[int], columns: list[str]) -> pl.DataFrame | None:
    root = os.path.expandvars(_ESPN_DIR)
    paths = sorted(p for s in seasons for p in glob.glob(f"{root}/{table}/{table}_{s}.parquet"))
    if not paths:
        return None
    frame = pl.concat([pl.read_parquet(p, columns=columns) for p in paths], how="vertical_relaxed")
    # Cast the join keys before any join: a dtype change upstream then fails
    # here, loudly, instead of in a join.
    return frame.with_columns(c([k for k in ("game_id", "team_id", "pos_team_id") if k in columns]).cast(pl.Int64))


def _split(col: str, sep: str, names: tuple[str, str]) -> list[pl.Expr]:
    parts = c(col).str.split(sep)
    return [parts.list.get(i, null_on_oob=True).cast(pl.Int64, strict=False).alias(n) for i, n in enumerate(names)]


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
    seasons = sorted(adv_team.get_column("season").unique().to_list())
    team = adv_team.filter(c("season_type").is_in(_SEASON_TYPES)).select(
        "season",
        c("game_id").cast(pl.Int64),
        team_id=c("pos_team_id").cast(pl.Int64),
        first_downs=c("first_downs_created") + c("penalty_first_downs_created").fill_null(0),
        total_yards=c("off_yards"),
        pass_yards=c("pass_yards"),
        rushes=c("rushes"),
        rush_yards=c("rush_yards"),
        penalties=c("penalties"),
        penalty_yards=c("penalty_yards"),
    )
    passing = _read("adv_passing", seasons, ["game_id", "pos_team_id", "Comp", "Att"])
    if passing is not None:
        team = team.join(
            passing.group_by("game_id", team_id=c("pos_team_id")).agg(
                completions=c("Comp").sum(), pass_attempts=c("Att").sum()
            ),
            on=_KEY,
            how="left",
        )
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


def measure(gop: pl.DataFrame, espn: pl.DataFrame, nflverse: pl.DataFrame | None) -> pl.DataFrame:
    """Exact and joined rates per (reference, stat, season).

    Args:
        gop: Output of :func:`gop_box`.
        espn: Output of :func:`espn_box`.
        nflverse: The committed nflverse oracle, or None to grade ESPN only.

    Returns:
        ``reference``, ``stat``, ``season``, ``n`` (joined team-games with the
        reference value present), ``exact_pct`` (null when ``n`` is 0) and
        ``joined_pct``; every season GoP has gets a row per stat.
    """
    # A re-scraped game can repeat in a release; one row per key (the last file
    # read, files sorted) keeps the left join from duplicating GoP rows. The
    # marker columns say a row joined, whatever its values.
    once = {"keep": "last", "maintain_order": True}
    _same_dtypes(gop, espn, _KEY)
    with_espn = gop.unique(_KEY, **once).join(
        espn.unique(_KEY, **once).with_columns(__espn=pl.lit(True)), on=_KEY, how="left", coalesce=True
    )
    refs = {"espn": (with_espn, c("__espn").fill_null(False), 0)}
    if nflverse is not None:
        nv = nflverse.select(
            nflverse_game_id=c("game_id"),
            team=c("team"),
            nflverse_total_yards=c("passing_yards") + c("rushing_yards") - c("sack_yards_lost").abs(),
            **{f"nflverse_{col}": c(col) for col in _NFLVERSE_COLUMNS[3:] if col != "sack_yards_lost"},
        )
        _same_dtypes(with_espn, nv, ["nflverse_game_id", "team"])
        refs["nflverse"] = (
            # Only seasons the oracle covers: a season extracted later is not
            # graded against nflverse until the oracle is refreshed.
            with_espn.filter(c("season").is_in(nflverse.get_column("season").unique().implode())).join(
                nv.unique(["nflverse_game_id", "team"], **once).with_columns(__nflverse=pl.lit(True)),
                on=["nflverse_game_id", "team"],
                how="left",
            ),
            c("__nflverse").fill_null(False),
            1,
        )
    rows = []
    for ref, (frame, joined, idx) in refs.items():
        per_season = frame.group_by("season").agg(team_games=pl.len(), joined_pct=100.0 * joined.sum() / pl.len())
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
    return pl.concat(rows).select("reference", "stat", "season", "n", "exact_pct", "joined_pct")


def _measure_frame(frame: pl.DataFrame) -> pl.DataFrame:
    gop = gop_box(frame)
    espn = espn_box(sorted(gop.get_column("season").unique().to_list()))
    if espn is None:
        return pl.DataFrame()
    nflverse = pl.read_parquet(oracle_path()) if oracle_path().exists() else None
    return measure(gop, espn, nflverse)


_REQUIRED = (
    "season",
    "season_type",
    "game_id",
    "pos_team_id",
    "first_downs_created",
    "penalty_first_downs_created",
    "off_yards",
    "pass_yards",
    "rushes",
    "rush_yards",
    "penalties",
    "penalty_yards",
)
_METRICS = {"exact": "exact_pct", "joined": "joined_pct"}


def run(dataset: str, frame: pl.DataFrame, ctx: CheckContext) -> list[Finding]:
    """Report (reference, stat, season) rates that fell below their measured floor.

    Any dataset other than ``nfl_espn_adv_team`` returns no findings. For that
    dataset, missing floors, required columns or measurable rows return one WARN
    naming what is missing (a skip must not read as a clean run, and the cron
    opens its drift issue on this check's WARNs), and a
    floor whose grade could not be measured for a season present in ``frame``
    (say ``adv_passing`` is absent) is a WARN, not a silent pass; so is a floor
    season after the frame's first season that has no rows at all.

    Args:
        dataset: Registered dataset name; only ``nfl_espn_adv_team`` is graded.
        frame: ``espn_nfl_adv_team`` rows.
        ctx: Check context (``boxscore_parity_tolerance_pp`` overrides the
            default tolerance).

    Returns:
        One WARN per (reference, stat, season, metric) below floor minus
        tolerance or not measured; one WARN when the check was skipped.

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
    measured = _measure_frame(frame)
    if measured.is_empty():
        return [
            finding(
                Severity.WARN,
                "GoP box parity skipped: nothing measured (no ESPN team_box under the data root, or no regular/post-season rows)",
            )
        ]
    tol = ctx.thresholds.get("boxscore_parity_tolerance_pp", DEFAULT_TOLERANCE_PP)
    seasons = {str(s) for s in frame.get_column("season").unique().to_list()}
    got = {(r["reference"], r["stat"], str(r["season"])): r for r in measured.to_dicts()}
    findings: list[Finding] = []
    # A floor season inside the frame's span but absent from it (its adv_team
    # file vanished) would otherwise go ungraded without a word.
    floored = {s for m in _METRICS for st in floors.get(m, {}).values() for by in st.values() for s in by}
    first = min(int(s) for s in seasons)
    for season in sorted(s for s in floored - seasons if int(s) >= first):
        findings.append(
            finding(
                Severity.WARN,
                f"GoP box parity not graded in {season}: the season has floors but no adv_team rows",
                locator={"season": int(season)},
                needs_judgment=True,
            )
        )
    for metric, col in _METRICS.items():
        for ref, stats in sorted(floors.get(metric, {}).items()):
            for stat, by_season in sorted(stats.items()):
                for season, floor in sorted(by_season.items()):
                    if season not in seasons:
                        continue
                    locator = {"reference": ref, "stat": stat, "season": int(season), "metric": metric}
                    row = got.get((ref, stat, season))
                    value = None if row is None else row[col]
                    if value is None:
                        findings.append(
                            finding(
                                Severity.WARN,
                                f"{stat!r} GoP box parity vs {ref} ({metric}) not measured in {season}: "
                                f"floor {floor:.1f}% (a source table or the join is missing)",
                                locator=locator,
                                expected=round(floor, 2),
                                needs_judgment=True,
                            )
                        )
                    elif value < floor - tol:
                        findings.append(
                            finding(
                                Severity.WARN,
                                f"{stat!r} GoP box parity vs {ref} ({metric}) regressed in {season}: "
                                f"{value:.1f}% vs floor {floor:.1f}% (tolerance {tol}pp, n={row['n']:,})",
                                locator=locator,
                                expected=round(floor, 2),
                                actual=round(value, 2),
                                metric=round(value - floor, 2),
                                needs_judgment=True,
                            )
                        )
    return findings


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
    measured = _measure_frame(frame)
    if measured.is_empty():
        print("nothing measured: is the ESPN team box under the data root?")
        return 2
    payload: dict[str, object] = {"dataset": DATASET, "tolerance_pp": DEFAULT_TOLERANCE_PP}
    unfireable = []
    for metric, col in _METRICS.items():
        floors: dict[str, dict[str, dict[str, float]]] = {}
        for row in measured.to_dicts():
            if row[col] is None:
                continue
            # A floor inside the tolerance band can never fire: leave it out and
            # say so, rather than commit a near-zero rate as the passing level.
            if row[col] < DEFAULT_TOLERANCE_PP:
                unfireable.append(f"{metric}/{row['reference']}/{row['stat']}/{row['season']}: {row[col]:.2f}")
                continue
            floors.setdefault(row["reference"], {}).setdefault(row["stat"], {})[str(row["season"])] = round(row[col], 2)
        payload[metric] = floors
    if unfireable:
        print(f"{len(unfireable)} rate(s) below the tolerance, not written as floors (each is a finding):")
        print("\n".join(f"  {u}" for u in unfireable))
    if rc := write_guarded(floor_path(), payload, lower_is_worse, accept_worse=accept_worse):
        return rc
    print(f"wrote {floor_path()}: {measured.height} (reference, stat, season) rows")
    return 0


def main(argv: list[str] | None = None) -> int:
    """CLI: ``--extract-oracle FIRST LAST`` or ``--refresh``.

    Args:
        argv: Arguments (default ``sys.argv[1:]``).

    Returns:
        Process exit code: 0 on success, 2 when nothing was written.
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
