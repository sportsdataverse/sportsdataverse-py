"""Season crosswalk: NCAA ``contest_id`` -> ESPN event id (``espn_game_id``).

Distinct from sdv-py's ``ncaa_espn_team_crosswalk`` (a TEAM-id crosswalk) --
this one keys GAMES. Nothing in the ecosystem carried an ESPN event id against
an NCAA contest id before, so it is derived here and cached to disk:

    {root}/{league}/xwalk/espn_game_id/{season}.json

Building it is the ONLY step that touches the network (one sdv-py release-loader
call per season). :func:`load_espn_game_index` is then a pure offline read, which
is what ``ncaa_identity.enrich_parsed`` uses -- so parsing 18k bundles never
hits the wire.

**Both sides are already ESPN-team-id-bearing**, so no name matching is needed:

* NCAA side, the parsed game -- ``{root}/{league}/json/{contest_id}.json``:
  the contest's own page, so its teams, date and final are the contest's.
* NCAA side, the schedule pages -- ``{root}/{league}/schedules/parquet/{season}.parquet``
  carries ``contest_id``, ``game_date``, ``espn_team_id`` (the row's own team)
  and ``opponent_espn_team_id``. Each contest appears twice (once per team's
  schedule page); orientation comes from whether the row's ``team`` is the
  ``home`` or the ``away`` name. Used where the parsed game is absent or knows
  less: a schedule saved before December 30, 2026 can cut an opponent's name short
  ("Ohio" for Ohio St.), and some pages link a neighboring game's contest.
* ESPN side -- ``load_{mbb,wbb}_schedule(seasons=[season])``: ``game_id``,
  ``game_date``, ``home_id``, ``away_id`` and the final of a completed game.

**Four tiers, tried in order, each recorded in ``match_method``.** Every tier
drops any key resolving to more than one ESPN game before it joins, so an
ambiguous contest lands on NULL rather than a guess:

1. ``exact`` -- ``(game_date, home_espn_team_id, away_espn_team_id)``.
2. ``date_window`` -- same key, ESPN date shifted +/-1 day. Late tip-offs and
   timezone handling put a handful of games on the neighboring date.
3. ``unordered_pair`` -- exact date, home/away treated as an unordered pair.
   Neutral-site games are the bulk of this tier: the NCAA and ESPN sides
   disagree about which side is nominally "home".
4. ``single_team`` -- exact date plus the ONE ESPN team id we have, and only
   when that team has exactly one ESPN game that date. This is what covers
   games against a non-D-I opponent: stats.ncaa.org gives such an opponent no
   NCAA team id at all (and therefore no ESPN one), so tiers 1-3 cannot fire.

Then the finals are compared (``score``, :func:`_match_finals`): a contest whose
tiers found no game, or one with another final, takes the only ESPN game with
the same final and the same teams or, unless tiers 1-3 matched it, one of them
within a day. A final alone never drops a match, because ESPN's own is sometimes
a typo.

A contest that survives all of it keeps a NULL ``espn_game_id``. Rows are never
dropped for failing to match, and an ESPN game id claimed by two different
contests is voided on both sides rather than assigned to either.

**The ids here are ``Utf8``, on purpose** (task 5.2 kept this pin, B-GB-10): the crosswalk is a JSON file
keyed by the NCAA ``contest_id`` (stats.ncaa.org text), read back by ``ncaa_identity.enrich_parsed``
into the NCAA scrape outputs, which publish ``espn_game_id`` as text. Both sides are cast at this
boundary through ``Int64`` (:func:`_utf8_id`), so a float id never reads ``"123.0"``. A caller joining
the result to an ESPN frame (``Int64`` ids since 0.1.x) casts ``espn_game_id`` with
``pl.col("espn_game_id").cast(pl.Int64)``: every value is an ESPN event id.
"""

from __future__ import annotations

import json
import logging
import re
from functools import lru_cache
from pathlib import Path

import polars as pl

from ._storage import page_lock, publish, staged_file

from sportsdataverse._temporal import as_date

logger = logging.getLogger(__name__)


__all__ = [
    "MATCH_METHODS",
    "build_season_xwalk",
    "load_espn_game_index",
    "parsed_schedule_side",
    "stamp_parsed",
    "write_season_xwalk",
    "xwalk_path",
]

#: Tier labels, in the order they are attempted.
MATCH_METHODS = ("exact", "date_window", "unordered_pair", "single_team", "score")

_SIDE_SCHEMA = {
    "contest_id": pl.Utf8,
    "game_date": pl.Date,
    "home_espn_team_id": pl.Utf8,
    "away_espn_team_id": pl.Utf8,
    "home_score": pl.Int64,
    "away_score": pl.Int64,
}

_EXACT_KEYS = ["game_date", "home_espn_team_id", "away_espn_team_id"]
_PAIR_KEYS = ["game_date", "team_lo", "team_hi"]
_SINGLE_KEYS = ["game_date", "espn_team_id"]


def xwalk_path(root: str | Path, league: str, season: int) -> Path:
    """``{root}/{league}/xwalk/espn_game_id/{season}.json``."""
    return Path(root) / league / "xwalk" / "espn_game_id" / f"{season}.json"


def _utf8_id(column: str) -> pl.Expr:
    """Int-bearing id column -> Utf8. Via ``Int64`` so a float never renders ``"123.0"``."""
    return pl.col(column).cast(pl.Int64).cast(pl.Utf8)


def _pair_bounds() -> tuple[pl.Expr, pl.Expr]:
    return (
        pl.min_horizontal("home_espn_team_id", "away_espn_team_id").alias("team_lo"),
        pl.max_horizontal("home_espn_team_id", "away_espn_team_id").alias("team_hi"),
    )


def _scores(frame: pl.DataFrame) -> pl.DataFrame:
    """*frame* with Int64 ``home_score`` / ``away_score``, null where it has none (a capture taken before tip-off)."""
    return frame.with_columns(
        (pl.col(c) if c in frame.columns else pl.lit(None)).cast(pl.Int64).alias(c)
        for c in ("home_score", "away_score")
    )


def ncaa_schedule_side(root: str | Path, league: str, season: int) -> pl.DataFrame:
    """One row per contest: ``contest_id``, ``game_date``, both ESPN team ids, both scores.

    Empty frame (documented schema) when the season's schedules tree was never
    built -- the caller then writes an empty crosswalk rather than raising.
    """
    path = Path(root) / league / "schedules" / "parquet" / f"{season}.parquet"
    if not path.is_file():
        return pl.DataFrame(schema=_SIDE_SCHEMA)

    is_home = pl.col("team") == pl.col("home")
    is_away = pl.col("team") == pl.col("away")
    frame = _scores(pl.read_parquet(path)).select(
        pl.col("contest_id").cast(pl.Utf8),
        pl.col("game_date").str.to_date("%m/%d/%Y", strict=False).alias("game_date"),
        pl.when(is_home)
        .then(pl.col("espn_team_id"))
        .when(is_away)
        .then(pl.col("opponent_espn_team_id"))
        .otherwise(None)
        .cast(pl.Utf8)
        .alias("home_espn_team_id"),
        pl.when(is_away)
        .then(pl.col("espn_team_id"))
        .when(is_home)
        .then(pl.col("opponent_espn_team_id"))
        .otherwise(None)
        .cast(pl.Utf8)
        .alias("away_espn_team_id"),
        "home_score",
        "away_score",
    )
    # Both of a contest's two schedule-page rows describe the same game; prefer
    # the one that resolved BOTH sides (a row whose own team matched neither the
    # home nor the away name yields two nulls and is the weaker copy).
    return (
        frame.filter(pl.col("contest_id").is_not_null())
        .sort(pl.col("home_espn_team_id").is_null() | pl.col("away_espn_team_id").is_null())
        .unique(subset=["contest_id"], keep="first", maintain_order=True)
        .sort("contest_id")
    )


_MDY = re.compile(r"(\d{1,2})/(\d{1,2})/(\d{4}|\d{2})(?!\d)")


def _parsed_game_date(parsed: dict) -> str | None:
    """Zero-padded ``mm/dd/yyyy`` off the first family row whose ``game_date`` holds one.

    The box parser accepts unpadded dates and two-digit years (``1/5/26 7:00 PM``),
    so the date is matched rather than sliced; a two-digit year is 20xx.
    """
    for family in ("linescore", "pbp", "player_box", "team_box"):
        for row in parsed.get(family) or []:
            hit = _MDY.search(str(row.get("game_date") or "")) if isinstance(row, dict) else None
            if hit:
                month, day, year = hit.groups()
                return f"{int(month):02d}/{int(day):02d}/{year if len(year) == 4 else '20' + year}"
    return None


def _parsed_finals(parsed: dict) -> dict[str, int | None]:
    """``{"home": final, "away": final}`` off the line score; a side the page gives no final is absent."""
    return {
        str(row.get("home_away")): row.get("final")
        for row in parsed.get("linescore") or []
        if isinstance(row, dict) and row.get("final") is not None
    }


def parsed_schedule_side(root: str | Path, league: str, season: int) -> pl.DataFrame:
    """One row per PARSED contest of *season*: ``contest_id``, ``game_date``, both ESPN team ids, both scores.

    In season the schedule pages are captured once, before tip-off, so
    ``schedules/parquet/{season}.parquet`` has no ``contest_id`` or ESPN team id
    for the games played since. The daily run reads scoreboards instead, and
    2026-27 built a crosswalk of 0 contests, so every published 2027 row had a
    null ``espn_game_id``. A parsed contest
    (``{root}/{league}/json/{contest_id}.json``, or ``.json.gz``) carries the same keys: ``teams``
    holds each side's ESPN id and every family row holds the date. Season
    membership comes from ``schedule_master.parquet``.

    Args:
        root: Root of the raw data tree.
        league: ``"mbb"`` or ``"wbb"``.
        season: Season, ENDING year.

    Returns:
        ``pl.DataFrame`` with the :func:`ncaa_schedule_side` schema. Empty when
        the master index is absent or no contest of the season is parsed yet.
    """
    from .parse import parsed_path, read_parsed_text

    master = Path(root) / league / "schedule_master.parquet"
    if not master.is_file():
        return pl.DataFrame(schema=_SIDE_SCHEMA)
    ids = (
        pl.read_parquet(master, columns=["contest_id", "season"])
        .filter(pl.col("season").cast(pl.Utf8) == str(season))
        .get_column("contest_id")
        .cast(pl.Utf8)
        .drop_nulls()
        .unique()
        .sort()
        .to_list()
    )
    rows = []
    for contest_id in ids:
        path = parsed_path(root, league, contest_id)
        if path is None:
            continue
        try:
            parsed = json.loads(read_parsed_text(path))
        except (OSError, ValueError):
            continue
        sides = {t.get("side"): t.get("espn_team_id") for t in parsed.get("teams") or [] if isinstance(t, dict)}
        finals = _parsed_finals(parsed)
        rows.append(
            {
                "contest_id": contest_id,
                "game_date": _parsed_game_date(parsed),
                "home_espn_team_id": sides.get("home"),
                "away_espn_team_id": sides.get("away"),
                "home_score": finals.get("home"),
                "away_score": finals.get("away"),
            }
        )
    if not rows:
        return pl.DataFrame(schema=_SIDE_SCHEMA)
    return pl.DataFrame(rows, schema={**_SIDE_SCHEMA, "game_date": pl.Utf8}).with_columns(
        pl.col("game_date").str.to_date("%m/%d/%Y", strict=False),
        _utf8_id("home_espn_team_id"),
        _utf8_id("away_espn_team_id"),
    )


def _ncaa_side(root: str | Path, league: str, season: int) -> pl.DataFrame:
    """Parsed-contest rows, plus schedule-page rows for contests not parsed.

    Per contest the most complete row wins; on a tie the parsed game does. It is
    the contest's own page, while a team's schedule page can cut the opponent's
    name short ("Ohio" for Ohio St., so another team's id) or link the contest
    of a neighboring game (Morehead St., 2017-18).
    """
    both = pl.concat([parsed_schedule_side(root, league, season), ncaa_schedule_side(root, league, season)])
    missing = pl.sum_horizontal(pl.col("game_date", "home_espn_team_id", "away_espn_team_id").is_null())
    return (
        both.filter(pl.col("contest_id").is_not_null())
        .sort(missing, maintain_order=True)
        .unique(subset=["contest_id"], keep="first", maintain_order=True)
        .sort("contest_id")
    )


def espn_schedule_side(league: str, season: int) -> pl.DataFrame:
    """ESPN's own season schedule via the sdv-py release loaders (the one network call)."""
    if league == "wbb":
        from sportsdataverse.wbb import load_wbb_schedule as _load
    else:
        from sportsdataverse.mbb import load_mbb_schedule as _load

    final = pl.when(pl.col("status_type_completed"))
    return (
        _load(seasons=[season])
        .select(
            _utf8_id("game_id").alias("espn_game_id"),
            as_date(pl.col("game_date")),
            _utf8_id("home_id").alias("home_espn_team_id"),
            _utf8_id("away_id").alias("away_espn_team_id"),
            final.then(pl.col("home_score")).cast(pl.Int64).alias("home_score"),
            final.then(pl.col("away_score")).cast(pl.Int64).alias("away_score"),
        )
        .drop_nulls("espn_game_id")
    )


def _unambiguous(frame: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
    """``keys -> espn_game_id``, keeping only keys that resolve to exactly one game."""
    return (
        frame.group_by(keys)
        .agg(
            pl.col("espn_game_id").n_unique().alias("_candidates"),
            pl.col("espn_game_id").first().alias("espn_game_id"),
        )
        .filter(pl.col("_candidates") == 1)
        .drop("_candidates")
    )


def _apply_tier(
    pending: pl.DataFrame, lookup: pl.DataFrame, keys: list[str], method: str
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Left-join *pending* against *lookup*; return ``(matched, still_pending)``."""
    for k in keys:  # CLAUDE.md id discipline: a dtype mismatch here would match nothing, silently
        assert pending.schema[k] == lookup.schema[k], f"{k}: {pending.schema[k]} vs {lookup.schema[k]}"
    joined = pending.join(lookup, on=keys, how="left")
    matched = joined.filter(pl.col("espn_game_id").is_not_null()).with_columns(
        pl.lit(method, dtype=pl.Utf8).alias("match_method")
    )
    still = joined.filter(pl.col("espn_game_id").is_null()).drop("espn_game_id")
    return matched, still


def _team_finals(frame: pl.DataFrame, key: str) -> pl.DataFrame:
    """Two rows per game of *frame*, one per side: ``key``, ``game_date``, the team, the other team, both scores."""
    sides = ("home", "away"), ("away", "home")
    return pl.concat(
        frame.select(
            key,
            "game_date",
            pl.col(f"{own}_espn_team_id").alias("team"),
            pl.col(f"{other}_espn_team_id").alias("other"),
            pl.col(f"{own}_score").alias("points"),
            pl.col(f"{other}_score").alias("other_points"),
        )
        for own, other in sides
    ).drop_nulls(["team", "points", "other_points"])


def _match_finals(ncaa: pl.DataFrame, espn: pl.DataFrame, result: pl.DataFrame) -> pl.DataFrame:
    """Give a contest the one ESPN game with its teams and its final, where the tiers did not.

    The tiers know teams and dates only, so they cannot tell a played game from
    an unfinished second copy of it, or two meetings of the same teams apart
    when a date is wrong. A contest keeps the tiers' game when the finals agree
    and when no other single game fits: ESPN's final is sometimes a typo, and a
    game in progress has none. Where only one team is the same (the opponent is
    not in Division I, or ESPN files it under a second id) the game must also be
    within a day, because one team can win by the same score twice, and such a
    one-team match never replaces a game the tiers matched on both teams (another
    game between the same two teams still can).
    """
    same = _team_finals(ncaa, "contest_id").join(
        _team_finals(espn, "espn_game_id"), on=["team", "points", "other_points"], suffix="_espn"
    )
    near = (pl.col("game_date") - pl.col("game_date_espn")).abs() <= pl.duration(days=1)
    paired = result.filter(pl.col("match_method").is_in(["exact", "date_window", "unordered_pair"]))["contest_id"]
    near = near & pl.col("contest_id").is_in(paired.to_list()).not_()
    same = (
        same.filter(near | (pl.col("other") == pl.col("other_espn")))
        .select("contest_id", pl.col("espn_game_id").alias("same_final"))
        .unique()
    )
    agreed = result.join(
        same, left_on=["contest_id", "espn_game_id"], right_on=["contest_id", "same_final"], how="semi"
    )
    found = (
        same.join(agreed, on="contest_id", how="anti")
        .join(agreed, left_on="same_final", right_on="espn_game_id", how="anti")
        .filter(pl.len().over("contest_id") == 1)
    )
    moved = pl.col("same_final").is_not_null()
    return result.join(found, on="contest_id", how="left").select(
        "contest_id",
        pl.coalesce("same_final", "espn_game_id").alias("espn_game_id"),
        pl.when(moved).then(pl.lit("score")).otherwise(pl.col("match_method")).alias("match_method"),
    )


def _unmatched(contests: pl.DataFrame) -> pl.DataFrame:
    """Retain every contest even when no ESPN listing resolves to it."""
    return contests.select(
        "contest_id",
        pl.lit(None, dtype=pl.Utf8).alias("espn_game_id"),
        pl.lit(None, dtype=pl.Utf8).alias("match_method"),
    )


def _match_by_schedule(ncaa: pl.DataFrame, espn: pl.DataFrame) -> pl.DataFrame:
    """Apply the ordered date and team tiers. Ambiguous keys stay eligible for later tiers."""
    lo, hi = _pair_bounds()
    espn_long = pl.concat(
        [
            espn.select("espn_game_id", "game_date", pl.col(side).alias("espn_team_id"))
            for side in ("home_espn_team_id", "away_espn_team_id")
        ]
    )
    windowed = pl.concat([espn.with_columns(pl.col("game_date") + pl.duration(days=d)) for d in (-1, 1)])

    tiers = (
        ("exact", _EXACT_KEYS, lambda: _unambiguous(espn, _EXACT_KEYS), None),
        (
            "date_window",
            _EXACT_KEYS,
            lambda: _unambiguous(windowed, _EXACT_KEYS),
            None,
        ),
        (
            "unordered_pair",
            _PAIR_KEYS,
            lambda: _unambiguous(espn.with_columns(lo, hi), _PAIR_KEYS),
            (lo, hi),
        ),
        (
            "single_team",
            _SINGLE_KEYS,
            lambda: _unambiguous(espn_long, _SINGLE_KEYS),
            (pl.coalesce("home_espn_team_id", "away_espn_team_id").alias("espn_team_id"),),
        ),
    )

    pending = ncaa
    matched: list[pl.DataFrame] = []
    for method, keys, lookup_fn, extra in tiers:
        if pending.height == 0:
            break
        prepared = pending.with_columns(*extra) if extra else pending
        hit, pending = _apply_tier(prepared, lookup_fn(), keys, method)
        if hit.height:
            matched.append(hit.select("contest_id", "espn_game_id", "match_method"))
        pending = pending.select(ncaa.columns)

    return pl.concat([*matched, _unmatched(pending)])


def _void_conflicting_claims(result: pl.DataFrame, league: str, season: int) -> pl.DataFrame:
    """After final-score reconciliation, drop both assignments if two contests claim a game."""
    contested = (
        result.drop_nulls("espn_game_id")
        .group_by("espn_game_id")
        .agg(pl.len().alias("n"))
        .filter(pl.col("n") > 1)
        .get_column("espn_game_id")
        .to_list()
    )
    if contested:
        logger.warning(
            "ncaa_espn_game_xwalk: %s %s -- %d ESPN game ids claimed by >1 contest; voided",
            league,
            season,
            len(contested),
        )
        clash = pl.col("espn_game_id").is_in(contested)
        result = result.with_columns(
            pl.when(clash).then(None).otherwise(pl.col("espn_game_id")).alias("espn_game_id"),
            pl.when(clash).then(None).otherwise(pl.col("match_method")).alias("match_method"),
        )
    return result


def build_season_xwalk(root: str | Path, league: str, season: int) -> pl.DataFrame:
    """``contest_id -> espn_game_id`` for one season, with the tier that matched it.

    Returns:
        ``contest_id`` (Utf8), ``espn_game_id`` (Utf8, nullable),
        ``match_method`` (Utf8, one of :data:`MATCH_METHODS`, null when
        unmatched) -- one row per NCAA contest, none ever dropped.
    """
    ncaa = _ncaa_side(root, league, season)
    out_schema = {
        "contest_id": pl.Utf8,
        "espn_game_id": pl.Utf8,
        "match_method": pl.Utf8,
    }
    if ncaa.height == 0:
        logger.info(
            "ncaa_espn_game_xwalk: %s %s -- no NCAA contests (schedules or parsed); empty crosswalk",
            league,
            season,
        )
        return pl.DataFrame(schema=out_schema)

    espn = _scores(espn_schedule_side(league, season))
    if espn.height == 0:
        logger.warning("ncaa_espn_game_xwalk: %s %s -- ESPN loader returned 0 rows", league, season)
        return _unmatched(ncaa)

    candidates = _match_by_schedule(ncaa, espn)
    resolved = _match_finals(ncaa, espn, candidates)
    return _void_conflicting_claims(resolved, league, season).sort("contest_id")


def write_season_xwalk(root: str | Path, league: str, season: int, frame: pl.DataFrame) -> Path:
    """Write *frame* to :func:`xwalk_path` as plain utf-8 JSON (atomic)."""
    path = xwalk_path(root, league, season)
    with staged_file(path) as tmp:
        tmp.write_text(json.dumps(frame.to_dicts()), encoding="utf-8")
        # Serialize mapping replacement with the final game stamp check.
        with page_lock(Path(root) / league / "json"):
            publish(tmp, path)
    # The index is lru_cached, including the {} a missing file gave: drop it so this
    # process reads the crosswalk just written instead of emitting null ids.
    load_espn_game_index.cache_clear()
    return path


@lru_cache(maxsize=8)
def load_espn_game_index(root: str, league: str, season: int) -> dict[str, str]:
    """``{contest_id: espn_game_id}`` for one season -- offline, cached.

    Unmatched contests are omitted (the caller emits NULL for them), and a
    missing crosswalk file yields an empty dict rather than an exception, so a
    season whose crosswalk was never built still parses.
    """
    path = xwalk_path(root, league, season)
    if not path.is_file():
        return {}
    try:
        rows = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        logger.warning(
            "ncaa_espn_game_xwalk: unreadable crosswalk %s; ids emitted as nulls",
            path,
            exc_info=True,
        )
        return {}
    return {str(r["contest_id"]): str(r["espn_game_id"]) for r in rows if r.get("contest_id") and r.get("espn_game_id")}


def _stamp_record(text: str, *, espn_game_id: str | None) -> str | None:
    from .identity import _ESPN_GAME_ID_KEY, _PER_GAME_FAMILIES

    parsed = json.loads(text)
    rows = [r for f in _PER_GAME_FAMILIES for r in parsed.get(f) or [] if isinstance(r, dict)]
    rows += [t for t in parsed.get("teams") or [] if isinstance(t, dict)]
    if all(r.get(_ESPN_GAME_ID_KEY) == espn_game_id for r in rows):
        return None
    for row in rows:
        row[_ESPN_GAME_ID_KEY] = espn_game_id
    return json.dumps(parsed)


def stamp_parsed(root: str | Path, league: str, season: int) -> int:
    """Reconcile each parsed contest of *season* with the crosswalk's ``espn_game_id``.

    Parse stamps the id from the crosswalk on disk at parse time, and skips a
    contest already parsed. So a game parsed before its crosswalk row existed,
    which in season is every game parsed the night it was played, kept a null
    id for good. This pass is offline: it rewrites only the parsed JSON whose
    id differs from the crosswalk's, on every per-game family row and on
    ``teams``, the same keys parse writes. A contest the crosswalk lists as
    unmatched (no match, or a voided collision) is reset to null, so a rebuild
    that rejects an earlier match does not leave the old id behind. A contest
    absent from the crosswalk is left alone.

    Args:
        root: Root of the raw data tree.
        league: ``"mbb"`` or ``"wbb"``.
        season: Season, ENDING year.

    Returns:
        Number of parsed contest files rewritten.

    Raises:
        FileExistsError: The crosswalk was replaced during stamping. Rerun with the current mapping.
    """
    from functools import partial

    from .parse import _edit_record

    path = xwalk_path(root, league, season)
    try:
        if not path.is_file():
            return 0
        source = path.stat()
        xwalk = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        logger.warning("ncaa_espn_game_xwalk: unreadable crosswalk %s; nothing stamped", path, exc_info=True)
        return 0

    def check_source() -> None:
        # Called under the same league lock as write_season_xwalk. Stop the
        # old batch rather than restoring a match the new crosswalk rejected.
        current = path.stat()
        if (current.st_ino, current.st_mtime_ns, current.st_size) != (
            source.st_ino,
            source.st_mtime_ns,
            source.st_size,
        ):
            raise FileExistsError(f"Crosswalk replaced during stamp: {path}")

    stamped = 0
    for entry in xwalk:
        contest_id = entry.get("contest_id")
        if not contest_id:
            continue
        espn_game_id = str(entry["espn_game_id"]) if entry.get("espn_game_id") else None
        plain = Path(root) / league / "json" / f"{contest_id}.json"
        try:
            stamped += _edit_record(plain, partial(_stamp_record, espn_game_id=espn_game_id), check_source=check_source)
        except ValueError:
            logger.warning("Could not stamp %s", plain, exc_info=True)
    return stamped


def summarize(frame: pl.DataFrame) -> dict[str, int]:
    """Per-tier hit counts + the unmatched residue, for the build log."""
    counts = dict.fromkeys(MATCH_METHODS, 0)
    if frame.height:
        for row in (
            frame.drop_nulls("match_method").group_by("match_method").agg(pl.len().alias("n")).iter_rows(named=True)
        ):
            counts[row["match_method"]] = row["n"]
    counts["unmatched"] = int(frame.get_column("espn_game_id").null_count()) if frame.height else 0
    counts["contests"] = frame.height
    return counts


def _main(default_league: str, default_root: str) -> None:
    import argparse

    parser = argparse.ArgumentParser(
        description="Build the NCAA contest_id -> ESPN game_id crosswalk for one or more seasons."
    )
    parser.add_argument(
        "--root",
        default=default_root,
        help="Root of the raw data tree (default: repo root).",
    )
    parser.add_argument("--league", default=default_league, help=f"League slug (default: {default_league}).")
    parser.add_argument(
        "--seasons",
        nargs="+",
        type=int,
        required=True,
        help="Ending years, e.g. --seasons 2023 2024 2025 2026.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Report match rates without writing the crosswalk files.",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    for season in args.seasons:
        frame = build_season_xwalk(args.root, args.league, season)
        stats = summarize(frame)
        matched = stats["contests"] - stats["unmatched"]
        pct = round(100 * matched / stats["contests"], 2) if stats["contests"] else 0.0
        stamped = 0
        if not args.dry_run and stats["contests"]:
            write_season_xwalk(args.root, args.league, season, frame)
            stamped = stamp_parsed(args.root, args.league, season)
        print(
            f"{args.league} {season}: contests={stats['contests']} matched={matched} ({pct}%) "
            + " ".join(f"{m}={stats[m]}" for m in MATCH_METHODS)
            + f" unmatched={stats['unmatched']} parsed_stamped={stamped}",
            flush=True,
        )
