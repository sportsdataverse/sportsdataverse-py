"""Decoupled PARSE step: raw captured bundle -> combined parsed JSON.

Reads a raw bundle written by :mod:`ncaa_bundle` (``play_by_play`` /
``box_score`` / ``individual_stats`` pages) and runs it through the sdv-py
bigballR/cbb-explorer parser stack, producing ONE combined record with nine
datasets: ``pbp``, ``lineups``, ``player_box``, ``team_box``, ``shots``,
``possessions``, plus the tab families ``linescore`` (from the box_score page's
header, so every bundle has it), ``team_stats`` and ``officials`` (from the tabs of
those names, captured since 2026-11; older bundles yield no rows for them).

**Robustness contract:** each family is computed in its own
``try/except`` -- a parser bug in one family (e.g. a legacy box-score layout
tripping ``get_box_lineup``) logs a warning and yields ``[]`` for that family
only; it never aborts the others.

There are TWO distinct skip paths and both now log. An *exception* is caught
per family in :func:`parse_bundle`. A returned ``list[ParseError]`` is not an
exception, and used to be dropped by a bare ``continue`` with no record --
:func:`_log_family_skip` covers that path. It is per TEAM, so a skipped game
still writes the other team's rows and never registers as empty. Across ~6k real games some games WILL
hit parser edge cases -- a game with 5/6 families populated is a success, a
crashed run is not.

Call sequence per family (see ``tests/mbb/test_mbb_ncaa_lineup_aggregation_e2e.py``
for the ``get_box_lineup`` -> ``create_lineup_data`` sequence this mirrors):

* ``pbp`` -- ``parse_ncaa_bb_game_pbp(play_by_play_html, contest_id)``.
* ``lineups`` -- per team (home, away): ``get_box_lineup(individual_stats_html,
  TeamId(team))`` then ``create_lineup_data(play_by_play_html, box_lineup)``;
  the "good" stints from both teams are concatenated.
* ``player_box`` / ``team_box`` -- ``ncaa_mbb_player_stats(pbp)`` /
  ``ncaa_mbb_team_stats(pbp)``, aggregated directly off the parsed pbp frame
  (no extra HTML parse needed -- the box-score page carries no data these two
  don't already derive from play-by-play).
* ``shots`` -- ``get_box_lineup(individual_stats_html, TeamId(home))`` (fresh
  call, kept independent of the ``lineups`` family) feeds
  ``create_shot_event_data(box_score_html, box_lineup)`` (the SVG shot map
  lives on the ``box_score`` page, confirmed against the committed fixtures --
  NOT the ``individual_stats`` page despite the module docstring's generic
  "box-score-page" wording), then ``shot_events_to_frame(...)``.
* ``possessions`` -- ``ncaa_mbb_possessions(pbp)``.
"""

from __future__ import annotations

import gzip
import json
import logging
import sys
import os
import re
import zlib
from contextlib import suppress
from dataclasses import fields as dc_fields
from dataclasses import is_dataclass
from datetime import date, datetime
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Optional, Union

import polars as pl

from ._storage import page_lock, publish, staged_file
from .capture import _parse_shard  # B-L46: one body, the capture CLI's
from .identity import _rosters_dir, enrich_parsed
from sportsdataverse.mbb.mbb_ncaa_box_tabs import (
    parse_ncaa_bb_linescore,
    parse_ncaa_bb_officials,
    parse_ncaa_bb_team_stats,
)
from sportsdataverse.mbb.mbb_ncaa_boxscore_parser import get_box_lineup
from sportsdataverse.mbb.mbb_ncaa_data_quality import ParseError
from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp
from sportsdataverse.mbb.mbb_ncaa_models import LineupEvent, TeamId
from sportsdataverse.mbb.mbb_ncaa_pbp_parser import create_lineup_data
from sportsdataverse.mbb.mbb_ncaa_possession_seg import ncaa_mbb_possessions
from sportsdataverse.mbb.mbb_ncaa_shot_parser import create_shot_event_data
from sportsdataverse.mbb.mbb_ncaa_stats_agg import (
    ncaa_mbb_player_stats,
    ncaa_mbb_team_stats,
)
from sportsdataverse.mbb.mbb_shots_adapter import shot_events_to_frame
from sportsdataverse.scrape.ncaa._rules import (
    WBB_FIRST_QUARTERS_SEASON,
    WBB_HALVES_MODEL,
    WBB_QUARTERS_MODEL,
)

logger = logging.getLogger(__name__)

__all__ = ["parse_bundle", "write_parsed", "parse_and_write", "wbb_period_model"]

_SEASON_RE = re.compile(r"^(\d{4})-(\d{2})$")


def wbb_period_model(season: Optional[str]) -> "tuple[int, int, int]":
    """Period model for a WBB season: halves through 2015, quarters from 2016.

    NCAA women's basketball moved from two 20-minute halves to four 10-minute
    quarters for the 2015-16 season; the men's game never switched. Feeding the
    wrong model to :func:`~sportsdataverse.mbb.mbb_ncaa_game_pbp.parse_ncaa_bb_game_pbp`
    does not raise -- it silently yields a frame with no rows -- so the era must
    be resolved from the season rather than discovered on failure.

    Args:
        season: Season as an ending year (``"2015"``) or hyphenated span
            (``"2014-15"``); both forms appear in captured raw bundles.
            ``None`` or an unparseable value is treated as the modern era.

    Returns:
        ``(periods, regulation_period_seconds, overtime_seconds)`` --
        ``(2, 1200, 300)`` for seasons before 2016, four 600-second quarters otherwise
        (the tuples live in :mod:`sportsdataverse.scrape.ncaa._rules`).
        Never raises: an unrecognized season falls back to quarters, since the
        raw bundles always carry ``season`` and guessing modern is the smaller
        error for new data.

    Example:
        Resolve the model for either era::

            from sportsdataverse.scrape.ncaa.parse import wbb_period_model

            wbb_period_model("2015")     # (2, 1200, 300) -- halves
            wbb_period_model("2015-16")  # (4, 600, 300)  -- quarters

        Parse a captured bundle's play-by-play with the right model::

            from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp

            df = parse_ncaa_bb_game_pbp(
                pbp_html, contest_id, period_model=wbb_period_model(season)
            )

        See Also:
            * `wehoop`_ -- the R women's-basketball package this feed backs.

        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    year = _ending_year(season)
    if year and year < WBB_FIRST_QUARTERS_SEASON:
        return WBB_HALVES_MODEL
    return WBB_QUARTERS_MODEL


#: The per-game families, i.e. every key of the parsed record that is a list
#: of game rows. ``teams`` is deliberately absent: it is per-game reference data
#: added by :mod:`ncaa_identity`, not a play/stat family.
PER_GAME_FAMILIES: "tuple[str, ...]" = (
    "pbp",
    "lineups",
    "player_box",
    "team_box",
    "shots",
    "possessions",
    "linescore",
    "team_stats",
    "officials",
)


def _ending_year(season: Optional[str]) -> int:
    """``"2025-26"`` -> ``2026``; falls back to the current year on drift."""
    if season:
        m = _SEASON_RE.match(season)
        if m:
            start, suffix = int(m.group(1)), int(m.group(2))
            end = (start // 100) * 100 + suffix
            return end if end > start else end + 100
        try:
            return int(season)
        except ValueError:
            pass
    return datetime.now().year


def _jsonable(obj: Any) -> Any:
    """Recursively convert a parser-model value tree to plain JSON-able types.

    Handles the shapes the cbb-explorer dataclasses (``LineupEvent`` and its
    nested ``LineupEventStats``/``PlayerCodeId``/etc.) actually carry:
    dataclasses -> dict, ``Enum`` -> ``.value``, ``date``/``datetime`` ->
    ISO string, list/tuple/set/frozenset -> list, dict -> str-keyed dict.
    Everything else (str/int/float/bool/None) passes through unchanged.
    """
    if is_dataclass(obj) and not isinstance(obj, type):
        return {f.name: _jsonable(getattr(obj, f.name)) for f in dc_fields(obj)}
    if isinstance(obj, Enum):
        return obj.value
    if isinstance(obj, date):  # datetime is a date subclass
        return obj.isoformat()
    if isinstance(obj, dict):
        return {str(k): _jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set, frozenset)):
        return [_jsonable(v) for v in obj]
    return obj


#: First season in which the box-score SVG shot chart is effectively universal.
#: Before it, a missing chart is absent DATA rather than a parse failure; from
#: it, absence is a real gap worth a warning.
#:
#: MEASURED, not assumed -- the chart phased in gradually, so a cutover at the
#: first season that has ANY charts would warn on a known rollout. Share of 60
#: sampled MBB games per season whose shots parse:
#:
#:     2018   0/60      2019  15/60 (25%)
#:     2020  49/60      2021  58/60 (97%)
#:
#: 2021 is where "no chart" stops being normal.
_FIRST_SHOT_CHART_SEASON = 2021


def _clip(message: str, limit: int = 160) -> str:
    """One-line, length-capped form of a parser message for logging."""
    flat = " ".join(str(message).split())
    return flat if len(flat) <= limit else flat[:limit] + "..."


def _is_no_shot_map(err: ParseError) -> bool:
    """Whether a shots ParseError is just "this page has no shot chart"."""
    return any("no shot events found" in str(m).lower() for m in (err.messages or []))


def _family_failed(parse_errors: list[dict[str, str]], family: str, contest_id: str, exc: BaseException) -> None:
    """Log a family whose parse raised and record it for the ``parse_errors`` marker."""
    logger.warning("ncaa_parse: family=%s contest_id=%s failed", family, contest_id, exc_info=exc)
    parse_errors.append({"family": family, "error": _clip(f"{type(exc).__name__}: {exc}", 300)})


def _tab_family(
    parse_errors: list[dict[str, str]],
    family: str,
    contest_id: str,
    parser: "Callable[..., Any]",
    page: str,
) -> list[dict[str, Any]]:
    """One tab family's rows: an absent page is no rows, a parser crash is recorded like any family's."""
    if not page:
        return []
    try:
        return parser(page, contest_id).to_dicts()
    except Exception as exc:  # noqa: BLE001
        _family_failed(parse_errors, family, contest_id, exc)
        return []


def _with_marker(result: dict[str, Any], parse_errors: list[dict[str, str]]) -> dict[str, Any]:
    """Add ``parse_errors`` only when a family failed: a crashed family is an empty list exactly
    like a game with no shots or lineups, so the failure is recorded beside it. Absent = clean."""
    if parse_errors:
        result["parse_errors"] = parse_errors
    return result


def _log_family_skip(family: str, contest_id: str, team: str, errors: "list[ParseError]") -> None:
    """Record a family dropped for one TEAM via a returned ``ParseError``.

    The per-family ``try/except`` in :func:`parse_bundle` logs a warning, but
    only for an *exception*. These parsers do not raise -- they RETURN
    ``list[ParseError]`` -- so the caller took a bare ``continue`` and the
    family was emitted as ``[]`` with no record at all.

    That silence is why three separate defects (sibling player codes, player
    name changes, and re-derived codes) each deleted whole team-seasons
    unnoticed: the skip is per TEAM, so the game still writes the OTHER
    team's rows and never looks empty. Counting empty games cannot see it.
    """
    # Parser messages can embed the whole offending page; truncate hard or a
    # season's log is HTML.
    messages = [_clip(m) for err in errors[:2] for m in (err.messages or [])][:2]
    logger.warning(
        "ncaa_parse: family=%s contest_id=%s team=%s SKIPPED (%d parse error(s)): %s",
        family,
        contest_id,
        team,
        len(errors),
        "; ".join(messages) or "<no message>",
    )


def _parse_lineups(contest_id: str, pbp_df: pl.DataFrame, pbp_html: str, stats_html: str) -> "list[dict[str, Any]]":
    """Both teams' box lineups -> stint events (good stints only)."""
    home_team = pbp_df["home"][0]
    away_team = pbp_df["away"][0]
    events: "list[LineupEvent]" = []
    for team_name in (home_team, away_team):
        if not team_name:
            continue
        box_lineup = get_box_lineup(
            f"individual_stats_{contest_id}.html",
            stats_html,
            TeamId(team_name),
            format_version=1,
            home_team=home_team,
            away_team=away_team,
        )
        if isinstance(box_lineup, list):  # list[ParseError]
            _log_family_skip("lineups", contest_id, team_name, box_lineup)
            continue
        lineup_result = create_lineup_data(f"pbp_{contest_id}.html", pbp_html, box_lineup, format_version=1)
        if isinstance(lineup_result, list):  # list[ParseError]
            _log_family_skip("lineups", contest_id, team_name, lineup_result)
            continue
        good, bad = lineup_result
        if not good:
            # THE THIRD SILENT PATH. The two branches above cover a returned
            # ParseError, and `parse_bundle` catches exceptions -- but a team
            # whose box lineup parses cleanly and whose stints ALL come back
            # bad reaches here with `good == []`, extends nothing, and is
            # dropped without an error, an exception, or a skip line.
            #
            # That is exactly the sibling-code signature (every stint flagged
            # `player_count_error`), and it is how Kansas 2010/2011 came out
            # of a corpus re-parse at 1/36 and 0/38 games while the run
            # reported EXIT=0, failed=0 on every shard and zero skip warnings.
            #
            # An empty result is not always wrong -- a team can legitimately
            # have no usable stint -- so this is a warning, not an error.
            logger.warning(
                "ncaa_parse: family=lineups contest_id=%s team=%s produced NO good stints "
                "(%d bad, roster=%d) -- parsed successfully but contributed nothing",
                contest_id,
                team_name,
                len(bad),
                len(box_lineup.players),
            )
        events.extend(good)
    return [_jsonable(ev) for ev in events]


def _parse_shots(
    contest_id: str,
    pbp_df: pl.DataFrame,
    stats_html: str,
    box_html: str,
    season: Optional[str],
    league: str,
) -> "list[dict[str, Any]]":
    """The SVG shot map on the ``box_score`` page, keyed off the home team's box lineup."""
    home_team = pbp_df["home"][0]
    if not home_team:
        return []
    box_lineup: Union[LineupEvent, "list[ParseError]"] = get_box_lineup(
        f"individual_stats_{contest_id}.html",
        stats_html,
        TeamId(home_team),
        format_version=1,
        home_team=home_team,
        away_team=pbp_df["away"][0],
    )
    if isinstance(box_lineup, list):
        _log_family_skip("shots", contest_id, home_team, box_lineup)
        return []
    shots = create_shot_event_data(f"box_score_{contest_id}.html", box_html, box_lineup)
    if not shots or isinstance(shots[0], ParseError):
        # A missing SVG shot map is EXPECTED before 2019 (the page carries no
        # shot chart at all), so it is absent data rather than a dropped
        # family -- warning on it floods every pre-2019 season and buries the
        # real signal. From 2019 the chart SHOULD be there, so its absence is
        # a real gap and must still be logged: the season gate is what keeps
        # this an era carve-out instead of a blanket silencer.
        first = shots[0] if shots else None
        # `_ending_year` never returns None -- it falls back to the current
        # year on drift, which lands in the post-2019 era and therefore LOGS.
        # An unparseable season is treated as recent, so a real gap is not
        # silenced by a malformed season string.
        pre_shot_chart_era = _ending_year(season) < _FIRST_SHOT_CHART_SEASON
        if isinstance(first, ParseError) and not (pre_shot_chart_era and _is_no_shot_map(first)):
            _log_family_skip("shots", contest_id, home_team, [first])
        return []
    frame = shot_events_to_frame(
        shots,
        season=_ending_year(season),
        league="womens" if league == "wbb" else "mens",
    )
    return frame.to_dicts()


def parse_bundle(
    bundle: "dict[str, Any]",
    *,
    league: str,
    root: "Optional[Union[str, Path]]" = None,
    order_repairs: bool = False,
) -> "dict[str, Any]":
    """Parse one raw captured bundle into the combined per-game datasets.

    Args:
        bundle: A raw bundle as returned by :func:`ncaa_bundle.read_bundle`
            (``contest_id``, ``season``, ``pages`` with ``play_by_play`` /
            ``box_score`` / ``individual_stats`` HTML).
        league: ``"mbb"`` (default) or ``"wbb"`` -- selects the pbp period
            model (halves vs. quarters) and the shots frame's league label.
        root: Repo root, for the offline identity join against the committed
            ``{league}/rosters/`` + ``{league}/teams/`` trees. Defaults to this
            repo. A season whose trees were never built still parses -- the id
            columns come back as nulls.
        order_repairs: Parse the pbp with
            ``parse_ncaa_bb_game_pbp(..., order_repairs=True)`` (the event-order policy's
            stats.ncaa.org repairs and the rebuilt running score). ``player_box``,
            ``team_box``, ``shots`` and ``possessions`` read that pbp; ``lineups`` reads the
            page itself and is unaffected. Default False.

    Returns:
        ``{"contest_id": str, "pbp": [...], "lineups": [...], "player_box":
        [...], "team_box": [...], "shots": [...], "possessions": [...],
        "linescore": [...], "team_stats": [...], "officials": [...], "teams": [...]}`` -- every dataset a ``list[dict]``. Any family whose
        parse failed is an empty list (never raises), and the record then also
        carries ``"parse_errors": [{"family": ..., "error": ...}, ...]`` naming
        each failed family (or ``identity``); the key is absent on a clean parse. ``teams`` is the
        two-row readable team identity added by :mod:`ncaa_identity`, which
        also stamps ids + properly-cased names onto the other families.

        EVERY row of the per-game families carries ``contest_id`` (Utf8,
        equal to the top-level key) -- that is the join key across families,
        and it replaces the parser stack's own ``game_id``.
    """
    contest_id = str(bundle["contest_id"])
    pages = bundle.get("pages") or {}
    pbp_html = pages.get("play_by_play") or ""
    box_html = pages.get("box_score") or ""
    stats_html = pages.get("individual_stats") or ""
    season = bundle.get("season")

    result: "dict[str, Any]" = {
        "contest_id": contest_id,
        "pbp": [],
        "lineups": [],
        "player_box": [],
        "team_box": [],
        "shots": [],
        "possessions": [],
        "linescore": [],
        "team_stats": [],
        "officials": [],
    }

    parse_errors: list[dict[str, str]] = []
    pbp_df: Optional[pl.DataFrame] = None
    try:
        # Explicit branch rather than **kwargs: unpacking a dict hides which
        # keyword is being set, so a type checker matches it against the wrong
        # parameter (here `fix_technicals: bool`) and the men's path loses its
        # signature check entirely.
        if league == "wbb":
            pbp_df = parse_ncaa_bb_game_pbp(
                pbp_html, contest_id, period_model=wbb_period_model(season), order_repairs=order_repairs
            )
        else:
            pbp_df = parse_ncaa_bb_game_pbp(pbp_html, contest_id, mens=True, order_repairs=order_repairs)
        result["pbp"] = pbp_df.to_dicts()
    except Exception as exc:  # noqa: BLE001 -- one family's failure must not abort the others
        _family_failed(parse_errors, "pbp", contest_id, exc)

    try:
        if pbp_df is not None and pbp_df.height > 0:
            result["lineups"] = _parse_lineups(contest_id, pbp_df, pbp_html, stats_html)
    except Exception as exc:  # noqa: BLE001
        _family_failed(parse_errors, "lineups", contest_id, exc)

    try:
        if pbp_df is not None and pbp_df.height > 0:
            result["player_box"] = ncaa_mbb_player_stats(pbp_df).to_dicts()
    except Exception as exc:  # noqa: BLE001
        _family_failed(parse_errors, "player_box", contest_id, exc)

    try:
        if pbp_df is not None and pbp_df.height > 0:
            result["team_box"] = ncaa_mbb_team_stats(pbp_df).to_dicts()
    except Exception as exc:  # noqa: BLE001
        _family_failed(parse_errors, "team_box", contest_id, exc)

    try:
        if pbp_df is not None and pbp_df.height > 0:
            result["shots"] = _parse_shots(contest_id, pbp_df, stats_html, box_html, season, league)
    except Exception as exc:  # noqa: BLE001
        _family_failed(parse_errors, "shots", contest_id, exc)

    try:
        if pbp_df is not None and pbp_df.height > 0:
            result["possessions"] = ncaa_mbb_possessions(pbp_df).to_dicts()
    except Exception as exc:  # noqa: BLE001
        _family_failed(parse_errors, "possessions", contest_id, exc)

    # The tab families read their own page and need no pbp. The linescore sits in the header of every
    # tab, so it comes from box_score and covers every bundle ever captured; team_stats and officials
    # exist only in bundles captured since those tabs were added (an absent page is no rows, not an error).
    for family, parser, page in (
        ("linescore", parse_ncaa_bb_linescore, box_html),
        ("team_stats", parse_ncaa_bb_team_stats, pages.get("team_stats") or ""),
        ("officials", parse_ncaa_bb_officials, pages.get("officials") or ""),
    ):
        result[family] = _tab_family(parse_errors, family, contest_id, parser, page)

    # ONE per-game identifier column, on every family, named the same thing the
    # top-level key is. The parser stack emits `game_id` on five of the six
    # (`lineups` has none, and `shots` hardcodes it to None -- so reading the
    # families' own value would leave shots unjoinable). Stamping the bundle's
    # contest_id instead makes every family agree by construction. Pure dict work, so
    # deliberately NOT inside a try: it cannot fail and must not be skipped.
    for family in PER_GAME_FAMILIES:
        for row in result[family]:
            row.pop("game_id", None)
            row["contest_id"] = contest_id

    # Identity join LAST, over whatever the families produced -- a pure
    # additive pass, so a family that failed above simply has no rows to stamp.
    # Its own failure must not lose the parse either.
    try:
        enrich_parsed(
            result,
            root=root,
            league=league,
            season=_ending_year(season),
        )
    except Exception as exc:  # noqa: BLE001
        _family_failed(parse_errors, "identity", contest_id, exc)

    return _with_marker(result, parse_errors)


def parsed_path(root: str | Path, league: str, contest_id: str) -> Path | None:
    """The stored parsed file of a contest, compressed or plain; ``None`` when it has neither.

    Args:
        root: The -raw repo root.
        league: ``"mbb"`` or ``"wbb"``.
        contest_id: Contest identifier.

    Returns:
        ``{contest_id}.json.gz`` when it exists, else ``{contest_id}.json`` when that does. The
        compressed file wins because :func:`write_parsed` removes the plain one only after it
        has written the compressed one, so where both exist the plain one is the older.
    """
    plain = Path(root) / league / "json" / f"{contest_id}.json"
    packed = plain.with_name(plain.name + ".gz")
    return packed if packed.is_file() else plain if plain.is_file() else None


def read_parsed_text(path: Path) -> str:
    """The JSON text of a parsed file, gunzipped when *path* ends in ``.gz``.

    A plain file compressed between :func:`parsed_path` and this read is read from its ``.gz``.

    Args:
        path: A path :func:`parsed_path` returned.

    Returns:
        The text exactly as :func:`write_parsed` serialised it.

    Raises:
        OSError: The file cannot be read, or its gzip stream is damaged or cut short.
        ValueError: The bytes are not utf-8.
    """
    try:
        data = path.read_bytes()
    except FileNotFoundError:
        if path.suffix == ".gz":
            raise
        # write_parsed(compress=True) replaced the plain file after parsed_path picked it.
        path = path.with_name(path.name + ".gz")
        data = path.read_bytes()
    if path.suffix == ".gz":
        if not data:  # gzip.decompress(b"") is b"", not an error
            raise OSError(f"{path} is not a complete gzip file: it is empty")
        try:
            data = gzip.decompress(data)
        except (EOFError, zlib.error) as exc:
            raise OSError(f"{path} is not a complete gzip file: {exc}") from exc
    return data.decode("utf-8")


class _ConcurrentUpdate(FileExistsError):
    """A full record cannot safely replace a different revision."""


_Revision = tuple[Path, int, int, int] | None


def _revision(plain: Path) -> _Revision:
    for path in (plain.with_suffix(".json.gz"), plain):
        with suppress(FileNotFoundError):
            stat = path.stat()
            return path, stat.st_ino, stat.st_mtime_ns, stat.st_size
    return None


def _save_record(
    plain: Path,
    before: _Revision,
    text: str,
    *,
    compress: bool = False,
    check_source: Callable[[], None] | None = None,
) -> Path:
    packed = compress or (before is not None and before[0].suffix == ".gz")
    path = plain.with_suffix(".json.gz") if packed else plain
    data = text.encode("utf-8")
    with staged_file(path) as tmp:
        tmp.write_bytes(gzip.compress(data, compresslevel=6, mtime=0) if packed else data)
        # Keep the persistent lock outside the directory of contest records.
        with page_lock(plain.parent):
            if before != _revision(plain):
                raise _ConcurrentUpdate(f"{plain} changed during publication")
            if check_source is not None:
                check_source()
            publish(tmp, path)
            if packed:
                plain.unlink(missing_ok=True)
    return path


def _read_for_edit(path: Path) -> str | None:
    """Skip unreadable inputs without swallowing errors publishing the update."""
    try:
        return read_parsed_text(path)
    except (OSError, ValueError):
        logger.warning("Could not read %s for update", path, exc_info=True)
        return None


def _edit_record(
    plain: Path,
    edit: Callable[[str], str | None],
    *,
    rosters_mtime: float | None = None,
    check_source: Callable[[], None] | None = None,
) -> bool:
    """Retry a roster join or ESPN stamp against the latest complete record."""
    for _ in range(3):
        before = _revision(plain)
        if before is None:
            return False
        # Recheck the revision we are about to edit, including after conversion.
        # A fresh parse may have newer identities than this worker's cached joins.
        if rosters_mtime is not None and before[2] / 1_000_000_000 >= rosters_mtime:
            return False
        text = _read_for_edit(before[0])
        if text is None:
            return False
        updated = edit(text)
        if updated is None or updated == text:
            with page_lock(plain.parent):
                if before != _revision(plain):
                    continue
                if rosters_mtime is not None:
                    os.utime(before[0])
                return False
        with suppress(_ConcurrentUpdate):
            _save_record(plain, before, updated, check_source=check_source)
            return True
    raise _ConcurrentUpdate(f"{plain} kept changing during update")


def write_parsed(
    root: str | Path, league: str, contest_id: str, parsed: dict[str, Any], *, compress: bool = False
) -> Path:
    """Write *parsed* under ``root/{league}/json/`` (utf-8 JSON, atomic), keeping one file per contest.

    Args:
        root: The -raw repo root.
        league: ``"mbb"`` or ``"wbb"``.
        contest_id: Contest identifier, the file name.
        parsed: The record :func:`parse_bundle` returned.
        compress: Write ``{contest_id}.json.gz`` and remove a plain ``{contest_id}.json``. A contest
            already stored compressed stays compressed whatever this says, so re-enriching or
            stamping it never brings a plain copy back.

    Returns:
        The path written.

    Raises:
        FileExistsError: Another worker published this contest during the write.
            Rebuild from current inputs before retrying a full replacement.
    """
    plain = Path(root) / league / "json" / f"{contest_id}.json"
    return _save_record(plain, _revision(plain), json.dumps(parsed), compress=compress)


def parse_and_write(
    bundle: "dict[str, Any]", root: "Union[str, Path]", *, league: str, order_repairs: bool = False
) -> Path:
    """Convenience: :func:`parse_bundle` then :func:`write_parsed`.

    Args:
        bundle: A raw bundle, as :func:`parse_bundle` takes it.
        root: The -raw repo root; the JSON lands in ``root/{league}/json/``.
        league: ``"mbb"`` or ``"wbb"``.
        order_repairs: Passed to :func:`parse_bundle`.

    Returns:
        The path of the written JSON.
    """
    parsed = parse_bundle(bundle, league=league, root=root, order_repairs=order_repairs)
    return write_parsed(root, league, parsed["contest_id"], parsed)


def _rosters_mtime(root: Path, league: str, season: int) -> float:
    """Newest roster file of *season*, 0.0 when none: a parsed contest older than it was enriched without it."""
    return max((p.stat().st_mtime for p in _rosters_dir(root, league, season).glob("*.json")), default=0.0)


def _reenrich(root: Path, league: str, bundle_path: Path, rosters_mtime: float) -> bool:
    """Re-run the identity join on a parsed contest that predates its season's rosters.

    Parse skips a contest it has already parsed, and stage 03 runs before stage 04 captures
    the season's rosters, so a game parsed before its rosters landed kept null shooter (and
    player) ids for good: 6,837 shots of Nov 1-2 2026. This heals it on the next run.

    Cheap by construction: only a contest whose JSON is older than the newest roster file and
    holds a null ``shooter_player_id`` is loaded, and only the offline identity join is re-run
    on it, never the parse. The file is rewritten only if that changed it, and touched
    otherwise, so a contest whose nulls are real (a non-D-I opponent) is checked once per
    roster update rather than every night.

    Returns:
        Whether the parsed JSON was rewritten.
    """
    contest_id = bundle_path.name[: -len(".json.gz")]

    def repair(text: str) -> str | None:
        if '"shooter_player_id": null' not in text:
            return None
        parsed = json.loads(text)
        enrich_parsed(parsed, root=root, league=league, season=_ending_year(bundle_path.parent.name))
        return json.dumps(parsed)

    return _edit_record(root / league / "json" / f"{contest_id}.json", repair, rosters_mtime=rosters_mtime)


def _reenrich_stale(root: Path, league: str, bundle_paths: list[str]) -> int:
    """:func:`_reenrich` each already-parsed contest; returns how many were rewritten."""
    rosters_mtime: dict[str, float] = {}
    reenriched = 0
    for path_str in bundle_paths:
        path = Path(path_str)
        season_dir = path.parent.name
        if season_dir not in rosters_mtime:
            rosters_mtime[season_dir] = _rosters_mtime(root, league, _ending_year(season_dir))
        try:
            reenriched += _reenrich(root, league, path, rosters_mtime[season_dir])
        except Exception:  # noqa: BLE001 -- a stale contest stays stale; it must not fail the parse
            logger.warning("ncaa_parse CLI: failed to re-enrich %s", path_str, exc_info=True)
    return reenriched


_ORDER_REPAIRS_HELP = (
    "Parse the pbp with order_repairs=True (event-order repairs and the rebuilt running score). "
    "Pair with --force to reach contests already parsed; without it only new contests get the columns."
)


_COMPRESS_HELP = (
    "Write {contest_id}.json.gz instead of {contest_id}.json and remove the plain file. "
    "Pair with --force to convert contests already parsed; without it only new contests are compressed."
)


def _find_bundles(raw_dir: Path, seasons: list[str] | None) -> list[Path]:
    """Every raw bundle under *raw_dir* (of *seasons* only, when given), sorted; exits 2 when there is none."""
    bundle_paths = sorted(raw_dir.glob("**/*.json.gz"))
    if seasons:
        wanted = {str(s) for s in seasons}
        bundle_paths = [p for p in bundle_paths if p.parent.name in wanted]
    if not bundle_paths:
        scope_msg = ",".join(sorted(seasons)) if seasons else "all seasons"
        print(
            f"ERROR: no bundles under {raw_dir} for {scope_msg} -- nothing to parse. "
            "Check --root (it must be the -raw repo root) and --season.",
            file=sys.stderr,
        )
        raise SystemExit(2)
    return bundle_paths


def _main(default_league: str, default_root: str) -> None:
    import argparse

    from .bundle import read_bundle_with_tabs
    from .capture import OPTIONAL_PAGE_KEYS, shard

    parser = argparse.ArgumentParser(description="Parse raw captured bundles into combined per-contest JSON.")
    parser.add_argument(
        "--root",
        default=default_root,
        help="Root of the raw data tree (default: repo root).",
    )
    parser.add_argument(
        "--shard",
        default="0/1",
        help="This process's shard as 'i/N' (default: 0/1, no sharding).",
    )
    parser.add_argument("--league", default=default_league, help="League slug (default: mbb).")
    parser.add_argument(
        "--season",
        action="append",
        default=None,
        help=(
            "Restrict to a season directory (repeatable, e.g. --season 2025 --season 2026). "
            "Default: every season under the raw tree."
        ),
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help=(
            "Re-parse contests whose JSON already exists. Without this the stage skips them, "
            "so a parser or enrichment improvement can never reach already-parsed games."
        ),
    )
    parser.add_argument("--order-repairs", action="store_true", help=_ORDER_REPAIRS_HELP)
    parser.add_argument("--compress", action="store_true", help=_COMPRESS_HELP)
    args = parser.parse_args()
    i, n = _parse_shard(args.shard)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    root = Path(args.root)
    bundle_paths = _find_bundles(root / args.league / "raw", args.season)

    # Split the BUNDLES across shards, then classify each shard's own share. The raw tree is
    # the same for every shard, but the json tree changes as the other shards write, so
    # splitting a pending list each shard built from its own snapshot could hand a contest to
    # two shards or to none.
    mine = shard([str(p) for p in bundle_paths], i, n)
    pending: list[str] = []
    stale: list[str] = []
    for path_str in mine:
        contest_id = Path(path_str).name[: -len(".json.gz")]
        # --force makes the stage genuinely re-runnable: identity enrichment and
        # parser fixes land AFTER a season is parsed, and skip-if-exists means
        # those games keep their stale output forever otherwise.
        if args.force or parsed_path(root, args.league, contest_id) is None:
            pending.append(path_str)
        else:
            stale.append(path_str)
    scope = ",".join(sorted(args.season)) if args.season else "all"
    print(
        f"seasons={scope} bundles={len(bundle_paths)} pending={len(pending)} "
        f"force={args.force} order_repairs={args.order_repairs} shard={i}/{n} assigned={len(mine)}"
    )

    counts = {"parsed": 0, "failed": 0, "with_parse_errors": 0}
    for path_str in pending:
        try:
            bundle = read_bundle_with_tabs(path_str, OPTIONAL_PAGE_KEYS)
            parsed = parse_bundle(bundle, league=args.league, root=root, order_repairs=args.order_repairs)
            write_parsed(root, args.league, parsed["contest_id"], parsed, compress=args.compress)
            counts["parsed"] += 1
            if parsed.get("parse_errors"):
                counts["with_parse_errors"] += 1
        except Exception:  # noqa: BLE001 -- one bad bundle must not abort the run
            logger.warning("ncaa_parse CLI: failed to parse %s", path_str, exc_info=True)
            counts["failed"] += 1

    # Self-heal the contests the skip above never revisits (see _reenrich); --force re-parsed them all.
    counts["reenriched"] = _reenrich_stale(root, args.league, stale)
    print(" ".join(f"{k}={v}" for k, v in counts.items()))
    if counts["failed"] or counts["with_parse_errors"]:
        # Every game was still written (a crashed family carries its parse_errors
        # marker); the exit code is what lets a producer job notice.
        raise SystemExit(1)
