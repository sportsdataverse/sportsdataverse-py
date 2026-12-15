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
regression you have not explained.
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
    """Path to the committed nflverse team-stats oracle."""
    return _ORACLE_DIR / f"{DATASET}_nflverse_team_stats.parquet"


def floor_path() -> Path:
    """Path to the committed per-(reference, stat, season) floors."""
    return _FLOOR_DIR / f"{DATASET}.json"


def _read(table: str, seasons: list[int], columns: list[str]) -> pl.DataFrame | None:
    root = os.path.expandvars(_ESPN_DIR)
    paths = [p for s in seasons for p in glob.glob(f"{root}/{table}/{table}_{s}.parquet")]
    if not paths:
        return None
    return pl.concat([pl.read_parquet(p, columns=columns) for p in paths], how="vertical_relaxed")


def _split(col: str, sep: str, names: tuple[str, str]) -> list[pl.Expr]:
    parts = c(col).str.split(sep)
    return [parts.list.get(i, null_on_oob=True).cast(pl.Int64, strict=False).alias(n) for i, n in enumerate(names)]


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
        "game_id",
        team_id=c("pos_team_id"),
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
    return team.with_columns(c(_KEY).cast(pl.Int64))


def espn_box(seasons: list[int]) -> pl.DataFrame | None:
    """ESPN's official team box for ``seasons``, parsed to integers.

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
        c(_KEY).cast(pl.Int64),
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
    # A re-scraped game can repeat in a release; one row per key keeps the left
    # join from duplicating GoP rows.
    with_espn = gop.unique(_KEY).join(espn.unique(_KEY), on=_KEY, how="left", coalesce=True)
    refs = {"espn": (with_espn, c("espn_total_yards").is_not_null(), 0)}
    if nflverse is not None:
        nv = nflverse.select(
            nflverse_game_id=c("game_id"),
            team=c("team"),
            nflverse_total_yards=c("passing_yards") + c("rushing_yards") - c("sack_yards_lost").abs(),
            **{f"nflverse_{col}": c(col) for col in _NFLVERSE_COLUMNS[3:] if col != "sack_yards_lost"},
        )
        refs["nflverse"] = (
            # Only seasons the oracle covers: a season extracted later is not
            # graded against nflverse until the oracle is refreshed.
            with_espn.filter(c("season").is_in(nflverse.get_column("season").unique().implode())).join(
                nv.unique(["nflverse_game_id", "team"]), on=["nflverse_game_id", "team"], how="left"
            ),
            c("nflverse_total_yards").is_not_null(),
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
                .agg(n=pl.len(), exact_pct=100.0 * (c(stat).fill_null(0) == c(theirs)).sum() / pl.len())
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

    Skips (empty list) for any other dataset, or when the floors, the required
    columns or the ESPN team box are absent: a check that aborts the run is
    worse than one that reports nothing.

    Args:
        dataset: Registered dataset name; only ``nfl_espn_adv_team`` is graded.
        frame: ``espn_nfl_adv_team`` rows.
        ctx: Check context (``boxscore_parity_tolerance_pp`` overrides the
            default tolerance).

    Returns:
        One WARN per (reference, stat, season, metric) below floor minus
        tolerance.

    Example:
        Run over the registered dataset::

            from tools.validation.checks import boxscore_parity_nfl
            from tools.validation.registry import resolve

            frame, ctx = resolve("nfl_espn_adv_team")
            for f in boxscore_parity_nfl.run("nfl_espn_adv_team", frame, ctx):
                print(f.message)
    """
    fp = floor_path()
    if dataset != DATASET or not fp.exists() or any(col not in frame.columns for col in _REQUIRED):
        return []
    floors = json.loads(fp.read_text(encoding="utf-8"))
    measured = _measure_frame(frame)
    if measured.is_empty():
        return []
    tol = ctx.thresholds.get("boxscore_parity_tolerance_pp", DEFAULT_TOLERANCE_PP)
    findings: list[Finding] = []
    for row in measured.sort(["reference", "stat", "season"]).to_dicts():
        for metric, col in _METRICS.items():
            floor = floors.get(metric, {}).get(row["reference"], {}).get(row["stat"], {}).get(str(row["season"]))
            if floor is None or row[col] is None or row[col] >= floor - tol:
                continue
            findings.append(
                Finding(
                    "boxscore_parity_nfl",
                    Severity.WARN,
                    ctx.domain,
                    dataset,
                    f"{row['stat']!r} GoP box parity vs {row['reference']} ({metric}) regressed in {row['season']}: "
                    f"{row[col]:.1f}% vs floor {floor:.1f}% (tolerance {tol}pp, n={row['n']:,})",
                    locator={
                        "reference": row["reference"],
                        "stat": row["stat"],
                        "season": row["season"],
                        "metric": metric,
                    },
                    expected=round(floor, 2),
                    actual=round(row[col], 2),
                    metric=round(row[col] - floor, 2),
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


def _refresh() -> int:
    from tools.validation.registry import resolve

    frame, _ = resolve(DATASET)
    measured = _measure_frame(frame)
    if measured.is_empty():
        print("nothing measured: is the ESPN team box under the data root?")
        return 2
    payload: dict[str, object] = {"dataset": DATASET, "tolerance_pp": DEFAULT_TOLERANCE_PP}
    for metric, col in _METRICS.items():
        floors: dict[str, dict[str, dict[str, float]]] = {}
        for row in measured.to_dicts():
            if row[col] is not None:
                floors.setdefault(row["reference"], {}).setdefault(row["stat"], {})[str(row["season"])] = round(
                    row[col], 2
                )
        payload[metric] = floors
    _FLOOR_DIR.mkdir(parents=True, exist_ok=True)
    with floor_path().open("w", encoding="utf-8", newline="\n") as fh:
        json.dump(payload, fh, indent=1, sort_keys=True)
        fh.write("\n")
    print(f"wrote {floor_path()}: {measured.height} (reference, stat, season) rows")
    return 0


def main(argv: list[str] | None = None) -> int:
    """CLI: ``--extract-oracle FIRST LAST`` or ``--refresh``."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--extract-oracle", nargs=2, type=int, metavar=("FIRST", "LAST"))
    g.add_argument("--refresh", action="store_true")
    args = ap.parse_args(argv)
    return _extract(*args.extract_oracle) if args.extract_oracle else _refresh()


if __name__ == "__main__":
    raise SystemExit(main())
