"""NBA / WNBA / MBB / WBB box-score parity, graded on Game on Paper's displayed definitions.

Game on Paper's basketball game page copies its main team and player box from
ESPN's box, so grading that box against ESPN would be circular. What it derives
from the plays is the situational box and shooting view, counted by
:func:`~sportsdataverse.nba.nba_game_splits.team_game_splits` and
:func:`~sportsdataverse.nba.nba_game_splits.player_game_splits` (called for all four
leagues with ``league=``). This check builds those frames the way the page does --
each game's plays through
:func:`~sportsdataverse.nba.nba_game_page.shot_coordinates`, then both split
functions with the game's player box and the season's regulation periods, as
:func:`~sportsdataverse.nba.nba_game_page.game_page_tables` calls them -- from the
published ``espn_<league>_pbp`` release, and grades the counts that have an ESPN
box equivalent:

  * ``espn_team`` (ESPN team box, ``espn_<league>_team_boxscores``; key
    ``game_id``, ``team_id``): ``points`` -> ``team_score``, ``fgm`` ->
    ``field_goals_made``, ``fga`` -> ``field_goals_attempted``, ``fg3m`` / ``fg3a``
    (the splits' ``fg3_fgm`` / ``fg3_fga``) -> ``three_point_field_goals_*``,
    ``ftm`` / ``fta`` -> ``free_throws_*``, ``tov`` -> ``total_turnovers``
    (player plus team turnovers), ``assisted_fgm`` -> ``assists``.
  * ``espn_player`` (ESPN player box, ``espn_<league>_player_boxscores``; key
    ``game_id``, ``team_id``, ``athlete_id``; players who played): ``points``,
    ``fga`` -> ``field_goals_attempted``, ``fg3a`` ->
    ``three_point_field_goals_attempted``, ``rebounds``, ``assists``.

Known mismatches the floors carry (measured 2026-12-15 on the graded sample, not
fixed here; every rate is in ``parity_floors/<dataset>.json``):

  * NBA "Heave Jump Shot" misses: the official box charges no attempt for them,
    and since sdv-py #1246 neither do the splits (NBA 401810985 has two). What is
    left of NBA team ``fga`` / ``fg3a`` (98.42% / 98.54% in 2026) are +/-1 gaps
    between ESPN's plays and its own box, not heaves (401810985 SAS, 401810649).
  * ESPN's play-by-play credits a basket, a rebound or an assist to a different
    player than its box does (NBA 401811024, 401810643; WNBA 401857058), so the
    pro player rates sit at 98.6-100% (NBA 2026: 99.15-99.57%, after the game below).
  * College made baskets whose play text carries no assist: team ``assisted_fgm``
    matches the box's ``assists`` in only 77-80% of MBB and WBB team-games.
  * College plays with no text or athlete ids for one team (MBB 401823340, team
    3155): that team's player points, shots and rebounds are lost.
  * Repeated plays in the published pbp (WBB 401806600: 22 duplicated rows, FGM
    33 / 25 against the box's 25 / 20).
  * A final game with no plays in the published pbp: NBA 401810469 (2026-01-20).
    Both its team rows and its players are misses, so every NBA 2026 rate sits
    0.2-0.3 points lower (team ``joined`` 99.77%).
  * NBA player box rows with no ``athlete_id`` (team 4 in 8 graded 2026 games, e.g.
    401810760): they cannot join; with 401810469, ``espn_player`` ``joined`` is
    99.66% in 2026.

Release lag is not a miss: the box release can run ahead of the pbp release
(MBB 401926860, boxed 2026-12-14, a day after the pbp's newest game), so only
box games dated on or before the pbp's newest ``game_date`` are graded.

Every game is graded for WNBA. NBA, MBB and WBB grade a deterministic sample,
the games whose ``game_id`` is a multiple of :data:`SAMPLE_EVERY` (a game once
sampled stays sampled as the season grows), so the weekly cron stays within a
few minutes: the two split functions take 0.13-0.38 s a game (about 2,070
graded games, 9 minutes on a loaded desktop). The floors file records the
sample rule it was measured with, and :func:`run` refuses floors measured under
another one.

Tolerance: the floors file stores the rows behind each floor (``n``). A season
graded on the same rows as its floor (a completed season: the sample is fixed by
``game_id``) keeps exactly :data:`DEFAULT_TOLERANCE_PP`. A season that grew
since (one still in progress, or a floor measured on a partial season) moves by
sampling noise alone, so its rate may also sit :data:`SAMPLING_Z` standard errors
of the floor-to-now move under its floor, whichever is wider:
``100 * sqrt(p(1-p) * (1/n_floor - 1/n_now))``, derived in
:mod:`tools.validation.checks._parity_floors`. A season graded on fewer rows than
its floor is a "rows lost" WARN at the plain tolerance. That band is wide only for the
noisy college ``assisted_fgm`` rates (about 6 points from 240 to 600 team-games
at 78%, so a 5-point drop there needs the season's rows to settle, or a refresh,
to show); the near-100% rates keep 2 points.

Two rates are graded per (reference, stat, season) against committed floors
measured from the current published data, as in ``boxscore_parity_nfl``, both
over ESPN's rows of the sampled games (its teams, and its players who played):
``exact`` (share where GoP's count equals ESPN's; a row GoP lacks is a miss) and
``joined`` (share GoP has at all: a sampled game missing from the pbp, or whose
splits came back empty, is a miss). Refresh the floors with::

    python -m tools.validation.checks.boxscore_parity_bball --refresh nba_espn_pbp

only after confirming a parity CHANGE is an improvement; a refresh that would
lower or remove a floor is refused until rerun with ``--accept-worse``.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
from pathlib import Path

import polars as pl

from sportsdataverse.nba.nba_game_page import game_regulation_periods, shot_coordinates
from sportsdataverse.nba.nba_game_splits import player_game_splits, team_game_splits
from sportsdataverse.nba.nba_second_chance import _SC_COLUMNS
from sportsdataverse.validation.findings import CheckContext, Finding, Severity
from tools.validation import box_audit
from tools.validation.checks._parity_floors import grade, refresh

CHECK = "boxscore_parity_bball"
#: registered dataset -> league
LEAGUES = {"nba_espn_pbp": "nba", "wnba_espn_pbp": "wnba", "mbb_espn_pbp": "mbb", "wbb_espn_pbp": "wbb"}
#: Grade the games whose ``game_id`` is a multiple of this (1: every game).
SAMPLE_EVERY = {"nba": 3, "wnba": 1, "mbb": 20, "wbb": 20}
DEFAULT_TOLERANCE_PP = 2.0
#: When a rate's season grew since its floor, it may also sit this many standard errors of the move under it.
SAMPLING_Z = 3.0
ROOT = "${SDV_VALIDATION_BBALL_DATA_ROOT}"
_FLOOR_DIR = Path(__file__).parent / "parity_floors"
_TEAM_KEY = ["game_id", "team_id"]
_PLAYER_KEY = ["game_id", "team_id", "athlete_id"]

#: The period clock each league's current pbp release ships (the other one is absent).
CLOCK = {
    "nba": "start_quarter_seconds_remaining",
    "wnba": "start_quarter_seconds_remaining",
    "mbb": "start_period_seconds_remaining",
    "wbb": "start_quarter_seconds_remaining",
}


def pbp_columns(league: str) -> tuple[str, ...]:
    """The play columns the page's split path reads, as read from a league's pbp release.

    ``shot_coordinates``, the splits and the second-chance counts they join read these (and only
    these: the check's frames equal ``game_page_tables``' from the full rows, see the tests).

    Args:
        league: ``"nba"``, ``"wnba"``, ``"mbb"`` or ``"wbb"``.

    Returns:
        The column names, the league's clock (:data:`CLOCK`) included.
    """
    return ("season", "season_type", *sorted(_SC_COLUMNS), CLOCK[league], *_PLAY_COLUMNS)


_PLAY_COLUMNS: tuple[str, ...] = (
    "game_date",
    "order_index",
    "points_attempted",
    "coordinate_x_raw",
    "coordinate_y_raw",
    "athlete_id_1",
    "athlete_id_2",
)

#: reference -> {stat: (GoP split column, ESPN box column)}
STATS: dict[str, dict[str, tuple[str, str]]] = {
    "espn_team": {
        "points": ("points", "team_score"),
        "fgm": ("fgm", "field_goals_made"),
        "fga": ("fga", "field_goals_attempted"),
        "fg3m": ("fg3_fgm", "three_point_field_goals_made"),
        "fg3a": ("fg3_fga", "three_point_field_goals_attempted"),
        "ftm": ("ftm", "free_throws_made"),
        "fta": ("fta", "free_throws_attempted"),
        "tov": ("tov", "total_turnovers"),
        "assisted_fgm": ("assisted_fgm", "assists"),
    },
    "espn_player": {
        "points": ("points", "points"),
        "fga": ("fga", "field_goals_attempted"),
        "fg3a": ("fg3a", "three_point_field_goals_attempted"),
        "rebounds": ("rebounds", "rebounds"),
        "assists": ("assists", "assists"),
    },
}

c = pl.col


def floor_path(dataset: str) -> Path:
    """Path to a dataset's committed per-(reference, stat, season) floors.

    Args:
        dataset: A key of :data:`LEAGUES`.

    Returns:
        The floors JSON path; may not exist.
    """
    return _FLOOR_DIR / f"{dataset}.json"


def read_box(league: str, table: str, seasons: list[int]) -> pl.DataFrame | None:
    """One league's ESPN ``team_box`` or ``player_box`` release rows for ``seasons``.

    Args:
        league: ``"nba"``, ``"wnba"``, ``"mbb"`` or ``"wbb"``.
        table: ``"team_box"`` or ``"player_box"``.
        seasons: Seasons to read from ``<data root>/<league>/<table>/<table>_<season>.parquet``.

    Returns:
        The rows, or None when no file is under the data root.
    """
    root = os.path.expandvars(ROOT)
    paths = sorted(p for s in seasons for p in glob.glob(f"{root}/{league}/{table}/{table}_{s}.parquet"))
    if not paths:
        return None
    # A relaxed union can turn Boolean counts into plausible ones and zeros.
    # Keep invalidity on the original row so sampling and DNP filtering still apply.
    fields = STATS["espn_team" if table == "team_box" else "espn_player"]
    boxes = []
    for path in paths:
        box = pl.read_parquet(path)
        schema = box.schema
        checks = {}
        for _, field in fields.values():
            if field in schema:
                checks[f"__invalid_{field}"] = _invalid_count(field, schema[field])
                if not (schema[field].is_numeric() or schema[field] == pl.String):
                    checks[field] = pl.lit(None, dtype=pl.Int64)
        boxes.append(box.with_columns(**checks))
    return pl.concat(boxes, how="diagonal_relaxed")


def sample(pbp: pl.DataFrame, league: str) -> pl.DataFrame:
    """The plays of the graded games: ``game_id`` a multiple of ``SAMPLE_EVERY[league]``.

    Args:
        pbp: Plays of one league.
        league: Key of :data:`SAMPLE_EVERY`.

    Returns:
        The sampled games' plays, in their input order.
    """
    return pbp.filter(c("game_id").cast(pl.Int64) % SAMPLE_EVERY[league] == 0)


def gop_splits(pbp: pl.DataFrame, player_box: pl.DataFrame | None, league: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    """GoP's team and player split frames for every game of ``pbp``, as the game page builds them.

    Args:
        pbp: Plays of one league in release order (one or more games).
        player_box: The league's ESPN player box (for the boxed players and bench points), or None.
        league: ``"nba"``, ``"wnba"``, ``"mbb"`` or ``"wbb"``.

    Returns:
        ``(team, player)``: :func:`team_game_splits` and :func:`player_game_splits` rows of every
        game, each with the game's ``season``.
    """
    boxes = {}
    if player_box is not None:
        _same_dtypes(pbp, player_box, ["game_id"])  # the lookup below is by game_id value
        boxes = {k[0]: v for k, v in player_box.partition_by("game_id", as_dict=True).items()}
    teams, players = [], []
    for (game_id,), plays in pbp.partition_by("game_id", as_dict=True, maintain_order=True).items():
        season = int(plays["season"][0])
        reg = game_regulation_periods(league, season=season)
        plays = shot_coordinates(plays)
        box = boxes.get(game_id)
        stamp = pl.lit(season, dtype=pl.Int64).alias("season")
        teams.append(team_game_splits(plays, box, league=league, regulation_periods=reg).with_columns(stamp))
        players.append(player_game_splits(plays, box, league=league, regulation_periods=reg).with_columns(stamp))
    if not teams:
        return pl.DataFrame(), pl.DataFrame()
    return pl.concat(teams), pl.concat(players)


def _same_dtypes(left: pl.DataFrame, right: pl.DataFrame, keys: list[str]) -> None:
    for k in keys:
        if left.schema[k] != right.schema[k]:
            raise TypeError(f"join key {k!r}: {left.schema[k]} vs {right.schema[k]}")


def _invalid_count(name: str, dtype: pl.DataType) -> pl.Expr:
    """Int64 casts alone truncate fractions and convert booleans into counts."""
    value = c(name)
    if not (dtype.is_numeric() or dtype == pl.String):
        return value.is_not_null()
    count = value.cast(pl.Int64, strict=False)
    bad = count.is_null() | (count < 0)
    if dtype.is_numeric() and not dtype.is_integer():
        bad |= value != count
    return value.is_not_null() & bad


def _rates(
    ref: str,
    gop: pl.DataFrame,
    espn: pl.DataFrame,
    key: list[str],
    issues: list[str] | None,
) -> list[pl.DataFrame]:
    """Exact and joined rates per (stat, season) of one reference, driven by ESPN's sampled box rows.

    ``joined`` is the share of ESPN's rows (the sampled games' teams, or their players who played)
    that GoP has: a game missing from the pbp, or one whose splits came back empty, is a miss.

    Raises:
        ValueError: If an ESPN box value is not an integer (the cast would turn it into a null and
            drop it from the rates without a word).
    """
    stats = STATS[ref]
    if gop.is_empty():
        # Even when every sampled game lacks splits, keep every official row as a miss.
        mine = espn.head(0).select(*key).with_columns(**{s: pl.lit(None, dtype=pl.Int64) for s in stats})
    else:
        mine = gop.select(*key, *[c(g).alias(s) for s, (g, _) in stats.items()])
    schema = espn.schema
    invalid = {}
    for _, field in stats.values():
        bad = _invalid_count(field, schema[field])
        marker = f"__invalid_{field}"
        invalid[field] = bad | c(marker).fill_null(False) if marker in schema else bad
    for row in espn.group_by("season").agg(**{e: bad.sum() for e, bad in invalid.items()}).sort("season").to_dicts():
        season = row.pop("season")
        if not any(row.values()):
            continue
        message = f"{ref} {season}: invalid counts: { {k: v for k, v in row.items() if v} }"
        if issues is None:
            raise ValueError(message)
        issues.append(message)
    # Withhold only the affected season's metric. Dropping damaged rows could improve its rate.
    as_int = {
        f"espn_{s}": (
            pl.when(~invalid[e].any().over("season")).then(c(e).cast(pl.Int64, strict=False))
            if schema[e].is_numeric() or schema[e] == pl.String
            else pl.lit(None, dtype=pl.Int64)
        )
        for s, (_, e) in stats.items()
    }
    theirs = espn.select(*key, season=c("season").cast(pl.Int64), **as_int)
    _same_dtypes(mine, theirs, key)
    # A re-scraped game can repeat in a release: one row per key keeps the join 1:1.
    mine, theirs = (f.unique(key, keep="last", maintain_order=True) for f in (mine, theirs))
    joined = theirs.join(mine.with_columns(__gop=pl.lit(True)), on=key, how="left")
    per_season = joined.group_by("season").agg(
        joined_n=pl.len(), joined_pct=100.0 * c("__gop").fill_null(False).sum() / pl.len()
    )
    out = []
    for stat in stats:
        rates = (
            joined.filter(c(f"espn_{stat}").is_not_null())
            .group_by("season")
            # a null GoP count (a lost row) is never a match
            .agg(n=pl.len(), exact_pct=100.0 * (c(stat) == c(f"espn_{stat}")).fill_null(False).sum() / pl.len())
        )
        out.append(
            per_season.join(rates, on="season", how="left").with_columns(
                c("n").fill_null(0), reference=pl.lit(ref), stat=pl.lit(stat)
            )
        )
    return out


def measure(
    team: pl.DataFrame,
    player: pl.DataFrame,
    team_box: pl.DataFrame | None,
    player_box: pl.DataFrame | None,
    *,
    issues: list[str] | None = None,
) -> pl.DataFrame:
    """Exact and joined rates per (reference, stat, season) of the graded games.

    Args:
        team: GoP team split rows (:func:`gop_splits`).
        player: GoP player split rows (:func:`gop_splits`).
        team_box: ESPN's team box of the graded games (:func:`sample`), or None to skip ``espn_team``.
        player_box: ESPN's player box of the graded games, or None to skip ``espn_player``.
        issues: Collect malformed count warnings and keep unaffected rates instead of raising.

    Returns:
        ``reference``, ``stat``, ``season``, ``n`` (ESPN rows with the value present),
        ``exact_pct`` (null when ``n`` is 0; a row GoP lacks is a miss), ``joined_n`` (ESPN rows)
        and ``joined_pct``.
    """
    parts = []
    if team_box is not None and team_box.height:
        parts += _rates("espn_team", team, team_box, _TEAM_KEY, issues)
    if player_box is not None and player_box.height:
        # the players who played: a DNP's zeros would match trivially
        played = player_box.filter(c("did_not_play").fill_null(False) == False)  # noqa: E712
        parts += _rates("espn_player", player, played, _PLAYER_KEY, issues)
    if not parts:
        return pl.DataFrame()
    return (
        pl.concat(parts)
        .select("reference", "stat", "season", "n", "exact_pct", "joined_n", "joined_pct")
        .sort("reference", "stat", "season")
    )


def _coverage(plays: pl.DataFrame, team: pl.DataFrame | None, player: pl.DataFrame | None) -> list[str]:
    """Check the reverse direction of the ESPN-driven grade, before key deduplication."""
    expected = set()
    for side in ("home_team_id", "away_team_id"):
        expected.update(plays.select("season", "game_id", side).unique().iter_rows())
    issues = []
    for ref, box, key in (("espn_team", team, _TEAM_KEY), ("espn_player", player, _PLAYER_KEY)):
        present = set()
        if box is not None:
            fields = ["season", *(name for _, name in STATS[ref].values())]
            if ref == "espn_player":
                fields.append("did_not_play")
            # Identical re-scrapes are harmless. Compare DNP flags before dropping bench rows.
            unique = box.select(*key, *fields).unique()
            conflicts = unique.group_by(key).len().filter(c("len") > 1).sort(key)
            if conflicts.height:
                issues.append(f"{ref}: {conflicts.height} conflicting box keys, first {conflicts.select(key).row(0)}")
            if ref == "espn_player":
                box = box.filter(~c("did_not_play").fill_null(False))
            present.update(box.select("season", *_TEAM_KEY).unique().iter_rows())
        missing = expected - present
        if missing:
            issues.append(f"{ref}: {len(missing)} missing (season, game, team) rows, first {min(missing, key=str)}")
    return issues


def measure_frame(pbp: pl.DataFrame, league: str, *, issues: list[str] | None = None) -> pl.DataFrame:
    """Sample ``pbp``, build GoP's splits and grade them against the ESPN boxes under the data root.

    Only the box games dated on or before the pbp's newest ``game_date`` are graded (release lag).

    Args:
        pbp: Plays of one league (the registered dataset's frame).
        league: ``"nba"``, ``"wnba"``, ``"mbb"`` or ``"wbb"``.
        issues: Collect coverage and count warnings for weekly runs and floor refreshes.

    Returns:
        :func:`measure`'s rates; empty when no ESPN box is under the data root.
    """
    if folder := os.environ.get("SDV_BOX_AUDIT_DIR"):
        box_audit.start_source(Path(folder), "ESPN " + league)
    seasons = sorted(pbp.get_column("season").unique().to_list())
    team_box = read_box(league, "team_box", seasons)
    player_box = read_box(league, "player_box", seasons)
    if team_box is None and player_box is None:
        return pl.DataFrame()
    plays = sample(pbp, league)
    team, player = gop_splits(plays, player_box, league)
    # The box release can run ahead of the pbp release: a game boxed after the pbp's newest
    # game date has no plays yet, which is lag, not a lost game.
    cutoff = pbp.get_column("game_date").max()
    graded = [
        None if box is None else sample(box, league).filter(c("game_date") <= cutoff) for box in (team_box, player_box)
    ]
    if folder:
        for level, ours, box in zip(("team", "player"), (team, player), graded, strict=True):
            if box is None:
                continue
            with box_audit.optional_detail(league, level):
                if level == "player":
                    # A DNP can have a zero line in the derived splits too. Never
                    # drop an unknown player or a conflicting played/DNP identity.
                    dnp = box.filter(c("did_not_play")).select(_PLAYER_KEY)
                    box = box.filter(~c("did_not_play").fill_null(False))
                    dnp = dnp.join(box.select(_PLAYER_KEY), on=_PLAYER_KEY, how="anti")
                    ours = ours.join(dnp, on=_PLAYER_KEY, how="anti")
                mapping = STATS["espn_" + level]
                keys = {"game_id": "game_id", "team_id": "team_id"}
                if level == "player":
                    keys["player_id"] = "athlete_id"
                box_audit.review(
                    Path(folder),
                    "ESPN " + league,
                    level,
                    ours.select(**keys, **{s: a for s, (a, _) in mapping.items()}),
                    box.select(**keys, **{s: b for s, (_, b) in mapping.items()}),
                    list(mapping),
                )
    if issues is not None:
        issues.extend(_coverage(plays, *graded))
    return measure(team, player, *graded, issues=issues)


def run(dataset: str, frame: pl.DataFrame, ctx: CheckContext) -> list[Finding]:
    """Report (reference, stat, season) rates that fell below their measured floor.

    Datasets other than the four ``<league>_espn_pbp`` return no findings. Missing floors, a
    floors file measured under another sample rule, missing columns or nothing measured return
    one WARN (a skip must not read as a clean run); see
    :func:`~tools.validation.checks._parity_floors.grade` for the rest.

    Args:
        dataset: Registered dataset name.
        frame: The league's ``espn_<league>_pbp`` plays.
        ctx: Check context (``boxscore_parity_tolerance_pp`` overrides the default tolerance).

    Returns:
        WARNs per rate below its floor minus the tolerance or not measured, and an INFO gate per
        (reference, stat, metric).

    Example:
        Run over a registered dataset::

            from tools.validation.checks import boxscore_parity_bball
            from tools.validation.registry import resolve

            frame, ctx = resolve("wnba_espn_pbp")
            for f in boxscore_parity_bball.run("wnba_espn_pbp", frame, ctx):
                print(f.message)
    """
    league = LEAGUES.get(dataset)
    if league is None:
        return []

    def skipped(why: str) -> list[Finding]:
        return [Finding(CHECK, Severity.WARN, ctx.domain, dataset, f"GoP box parity skipped: {why}")]

    if folder := os.environ.get("SDV_BOX_AUDIT_DIR"):
        box_audit.start_source(Path(folder), "ESPN " + league)
    fp = floor_path(dataset)
    missing = [col for col in pbp_columns(league) if col not in frame.columns]
    if not fp.exists() or missing:
        return skipped(f"no floors at {fp.name}" if not fp.exists() else f"missing columns {missing}")
    floors = json.loads(fp.read_text(encoding="utf-8"))
    if floors.get("sample_every") != SAMPLE_EVERY[league]:
        return skipped(
            f"{fp.name} was measured on every {floors.get('sample_every')}th game, the check samples every "
            f"{SAMPLE_EVERY[league]}th (refresh the floors)"
        )
    issues: list[str] = []
    measured = pl.DataFrame() if frame.is_empty() else measure_frame(frame, league, issues=issues)
    warnings = [Finding(CHECK, Severity.WARN, ctx.domain, dataset, msg, needs_judgment=True) for msg in issues]
    if measured.is_empty():
        return warnings + skipped("nothing measured (no plays, or no ESPN team_box / player_box under the data root)")
    tol = ctx.thresholds.get("boxscore_parity_tolerance_pp", DEFAULT_TOLERANCE_PP)
    seasons = {str(s) for s in frame.get_column("season").unique().to_list()}
    return warnings + grade(CHECK, dataset, ctx.domain, seasons, floors, measured, tol, z=SAMPLING_Z)


def main(argv: list[str] | None = None) -> int:
    """CLI: ``--refresh DATASET [--accept-worse[=PATH,...]]``, or ``--measure DATASET`` to print the rates.

    Args:
        argv: Arguments (default ``sys.argv[1:]``).

    Returns:
        Process exit code: 0 on success, 2 when nothing was measured, 3 when the guard refused.
    """
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--refresh", choices=sorted(LEAGUES))
    g.add_argument("--measure", choices=sorted(LEAGUES))
    ap.add_argument(
        "--accept-worse",
        nargs="?",
        const="",
        metavar="PATH[,PATH]",
        help="write floors even where they fell, all of them or only those under the named paths (explain each)",
    )
    args = ap.parse_args(argv)
    from tools.validation.registry import resolve

    dataset = args.refresh or args.measure
    league = LEAGUES[dataset]
    frame, _ = resolve(dataset)
    issues: list[str] = []
    measured = measure_frame(frame, league, issues=issues)
    for issue in issues:
        print(issue)
    if issues and args.refresh:
        return 3
    if args.measure:
        with pl.Config(tbl_rows=-1, tbl_cols=-1):
            print(measured)
        return 0 if measured.height and not issues else 2
    accept = args.accept_worse
    return refresh(
        dataset,
        measured,
        floor_path(dataset),
        DEFAULT_TOLERANCE_PP,
        z=SAMPLING_Z,
        accept_worse=False if accept is None else (True if accept == "" else tuple(accept.split(","))),
        extra={"sample_every": SAMPLE_EVERY[league]},
    )


if __name__ == "__main__":
    raise SystemExit(main())
