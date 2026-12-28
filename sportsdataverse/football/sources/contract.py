"""The ESPN-summary contract an alternate-source adapter must satisfy (private, experimental).

An adapter turns a Shield / CBS / Yahoo / Fox / NCAA payload into a dict shaped like the
ESPN ``summary`` endpoint so the unmodified ``NFLPlayProcess`` / ``CFBPlayProcess`` can
consume it through ``espn_{nfl,cfb}_pbp(summary=)``. This module is the checkable half
of that contract: the field lists (with the reason each field matters) and a validator
that returns a structured report instead of letting the processor crash or, worse, run
to completion on garbage.

Field levels:

* ``required`` -- the processor raises or yields zero plays without it
  (``ColumnNotFoundError`` / ``KeyError`` / ``NoDataError``).
* ``value`` -- the processor runs but the output is wrong (possession, field position,
  clock, timeouts). Checked for presence and for an all-null column.
* ``repaired`` -- a ``value`` field the processors *reconstruct* when it is absent or null, so
  its absence is a warning, never a contract failure. Only ``plays[].end.team.id`` qualifies:
  both processors fill it from the next play's start team (``cfb_pbp.py:1501-1535``,
  ``nfl_pbp.py:703``), and ESPN's own pre-2010 CFB feeds ship no ``end.team`` at all -- game
  252532751 (2005) processes to 163 plays with zero null ``end.team.id`` and zero null ``EPA``.
* ``gop`` -- Game on Paper dereferences it unguarded (``python/app.py:199-322``
  bracket reads, ``GamePage.astro:72-95`` header fields); missing means an HTTP 404 or a
  blank header, not a processor failure.
* ``gop_soft`` -- Game on Paper reads it *with* a fallback, so its absence costs a label and
  nothing else: a warning, never ``gop_missing``. The four ``drives[]`` presentation fields
  qualify (``DriveRow.astro:81`` ``{drive.displayResult || 'In Progress'}``, ``:98``
  ``drive.result || drive.displayResult || 'In Progress'``, ``latestDrive.ts:41``
  ``drive?.team?.shortDisplayName ?? "Unknown"``), and ESPN's pre-2010 CFB feeds carry none of
  them -- game 252532751 (2005) has 27 drives with no ``displayResult``, ``result`` or
  ``description``.

Evidence for every level lives in
``background-research/2026-09-16-cfb-alt-sources/A_cfbplayprocess_contract.md`` (§1b, §1c,
§4b) and ``2026-09-16-nfl-shield-live/{A_nflplayprocess_contract,D_gop_nfl_consumption}.md``.
"""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass, field
from typing import Any

from sportsdataverse.football.drive_start import _opening_kickoff

LEAGUES = ("nfl", "cfb")

#: Header paths (dotted; ``[i]`` indexes a list). Level per the module docstring.
HEADER_FIELDS: tuple[tuple[str, str], ...] = (
    ("header.id", "gop"),
    ("header.season.year", "required"),
    ("header.week", "required"),  # key must exist; the value may be null
    ("header.competitions[0].date", "gop"),
    ("header.competitions[0].neutralSite", "gop"),
    ("header.competitions[0].playByPlaySource", "required"),
    ("header.competitions[0].boxscoreSource", "required"),
    ("header.competitions[0].status.type.completed", "required"),
    ("header.competitions[0].status.type.name", "gop"),
    ("header.competitions[0].status.type.state", "gop"),
    ("header.competitions[0].status.type.detail", "gop"),
    ("header.competitions[0].status.type.description", "gop"),
    ("drives.previous", "required"),
)

#: Per-competitor paths (``header.competitions[0].competitors[i]``).
COMPETITOR_FIELDS: tuple[tuple[str, str], ...] = (
    ("homeAway", "required"),
    ("team.id", "required"),
    ("team.location", "required"),
    ("team.abbreviation", "required"),
    ("team.name", "value"),  # the mascot; "" matches every Timeout row (see _check_values)
    ("team.displayName", "gop"),
    ("team.color", "gop"),
    ("score", "gop"),
    ("linescores", "gop"),
)

#: Per-play paths (``drives.previous[].plays[]`` and ``drives.current.plays[]``).
PLAY_FIELDS: tuple[tuple[str, str], ...] = (
    ("id", "required"),
    ("sequenceNumber", "value"),
    ("period.number", "value"),
    ("clock.displayValue", "value"),
    ("type.text", "value"),
    ("type.id", "gop"),
    ("type.abbreviation", "gop"),  # key only: ESPN itself emits null on Sack / Pass Incompletion
    ("text", "value"),
    ("start.team.id", "value"),
    ("start.down", "value"),
    ("start.distance", "value"),
    ("start.yardLine", "value"),  # hidden gate: yardsToEndzone is dropped when yardLine is null
    ("start.yardsToEndzone", "value"),
    ("end.team.id", "repaired"),  # both processors fill it from the next play's start team
    ("end.down", "required"),
    ("end.distance", "required"),
    ("end.yardLine", "value"),
    ("end.yardsToEndzone", "required"),
    ("homeScore", "required"),
    ("awayScore", "required"),
    ("scoringPlay", "value"),
    ("statYardage", "required"),
)

#: Per-drive meta paths (``drives.previous[]``).
DRIVE_FIELDS: tuple[tuple[str, str], ...] = (
    ("id", "required"),
    ("start.yardLine", "value"),
    ("team.shortDisplayName", "gop_soft"),  # Drives panel / Latest strip, both fallback-guarded
    ("displayResult", "gop_soft"),
    ("result", "gop_soft"),
    ("description", "gop_soft"),
)

#: Columns the processor derives from text only; every alternate source loses some of
#: them (scorecards, "Lost vs ESPN"). Stage 3 measures these per source x season.
KNOWN_LOSSY: dict[tuple[str, str], tuple[str, ...]] = {
    # ESPN's NFL feed is the GSIS feed re-skinned, but the adapter's summary still lacks what ESPN adds: measured on
    # 2026 CLE-JAX (135 paired plays), the wallclock (``secs_since_prev_snap``) and every id. Air yards, YAC and
    # the CP built on them arrive as Shield charts them: all 34 completions covered, 28 equal to ESPN's
    ("nfl", "shield"): ("secs_since_prev_snap", "*_player_id"),
    # CBS strips most GSIS formation prefixes: "Shotgun" survives in 82 of 179 2026 games, "No Huddle" in 12
    ("nfl", "cbs"): ("air_yards", "yards_after_catch", "cp", "cpoe", "shotgun", "no_huddle", "hurry_up", "*_player_id"),
    ("nfl", "yahoo"): (
        "air_yards",
        "yards_after_catch",
        "cp",
        "cpoe",
        "shotgun",
        "no_huddle",
        "punt_fair_catch",
        "pass_breakup_player_name",
        "punt_return_player_name",
        "*_player_id",
    ),
    # Fox's vendor grammar writes no formation: no "Shotgun", no "No Huddle"
    ("nfl", "fox"): (
        "shotgun",
        "no_huddle",
        "air_yards",
        "cp",
        "cpoe",
        "*_player_id",
        "advBoxScore.espn_team",
        "advBoxScore.espn_players",
    ),
    # Passer, rusher, receiver, sacker, interceptor, punter, kicker, returner and the fumble roles
    # now arrive as participants (CBS subplays + text, ``cfb.cbs_pbp.participants``). Still lost,
    # measured on 693 paired snaps of five games: the kickoff kicker and kick/punt returner (the
    # processor fills those only from text, never from participants), the PBU and QB-hurry players
    # (CBS charts neither), and every id (CBS player ids are not ESPN's).
    ("cfb", "cbs"): (
        "shotgun",  # the vendor grammar writes no formation (0 of 871 2026 games)
        "no_huddle",
        "yds_receiving",
        "yds_rushed",
        "yds_kickoff",
        "yds_punted",
        "kickoff_player_name",
        "kickoff_return_player_name",
        "punt_return_player_name",
        "pass_breakup_player_name",
        "qb_hurry_player_name*",
        "firstD_by_penalty",
        "*_player_id",
    ),
    ("cfb", "yahoo"): (
        "yds_rushed",
        "yds_receiving",
        "air_yards",
        "yards_after_catch",
        "yds_fg",
        # fg_kicker / fumble_recovered / interception names now come from the text's id
        # placeholders (yahoo_pbp.participants). These stay: Yahoo's text names only the team for
        # a kickoff, never a forcer or a pass breakup, and the processor fills the punt returner
        # and the XP kicker from participants only over a text name it never extracts from
        # Yahoo's grammar.
        "yds_kickoff",
        "kickoff_player_name",
        "punt_return_player_name",
        "penalty_no_play",
        "penalty_declined",
        "firstD_by_penalty",
        "xp_kicker_player_name",
        "fumble_forced_player_name",
        "pass_breakup_player_name",
        "*_player_id",
    ),
    # the adapter's participants frame (names only) now fills the sacker and FG kicker
    ("cfb", "ncaa"): (
        "kickoff_return_player_name",
        "yds_receiving",  # classic grammar only
        "*_player_id",
    ),
    ("cfb", "fox"): (
        "shotgun",
        "no_huddle",
        "receiver_player_name",
        "passer_player_name",  # half the rows
        "yds_punted",
        "yds_kickoff",
        "kickoff_player_name",
        "pass_breakup_player_name",
        "kickoff_return_player_name",
        "*_player_id",
        "scoringType.*",
        "pointAfterAttempt.*",
    ),
}

_CLOCK = re.compile(r"^\d{1,2}:\d{2}$")
#: Share of sampled plays whose ``yardsToEndzone`` may disagree with ``yardLine`` before the
#: field is called mirrored. Measured on the committed real ESPN summaries: at most 14.6%
#: (the NFL fixture's timeout rows carry the previous spot), a fully mirrored one at least
#: 95.6%, and an away-side-only mirror (B-H3) about the away share of snaps.
_MIRRORED_SHARE = 0.25
#: Sources whose own ``yardLine`` orientation is not checked: ESPN's feed varies it by game and
#: even within one (400876049 runs it from the other goal line on 188 of 192 plays, 401761665
#: switches mid-game on 87 of 192), and the processors read ``yardsToEndzone``, so ESPN is never
#: vetoed on it. ``None`` is a caller that did not name a source.
_UNCHECKED_FIELD_SOURCES = (None, "espn")
_MISSING = object()


@dataclass
class ContractReport:
    """Result of :func:`_validate_summary`.

    Returns:
        A dataclass with these fields.

        | field | type | description |
        |---|---|---|
        | league | str | ``"nfl"`` or ``"cfb"`` |
        | n_plays | int | plays across ``drives.previous`` + ``drives.current`` |
        | n_drives | int | drives across both groupings |
        | missing | list[str] | ``required``- and ``value``-level paths absent from every row (both fail ``ok``) |
        | (``repaired``-level absence goes to ``warnings``: the processor reconstructs the field) | | |
        | invalid | list[str] | value rules violated (empty mascot, foreign team ids, bad clock, all-null column, ...) |
        | gop_missing | list[str] | ``gop``-level paths absent (page 404 / blank header, processor unaffected) |
        | warnings | list[str] | degradations that do not fail the contract (sparse feed, competitor order, late-inserted or duplicate play ids) |
        | null_rate | dict[str, float] | per row-collection path present: rows whose value is absent or null, over all rows |
    """

    league: str
    n_plays: int = 0
    n_drives: int = 0
    missing: list[str] = field(default_factory=list)
    invalid: list[str] = field(default_factory=list)
    gop_missing: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    null_rate: dict[str, float] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        """True when the processor can run and its output is not known-garbage."""
        return not self.missing and not self.invalid

    @property
    def gop_ok(self) -> bool:
        """True when, additionally, Game on Paper renders the result without a 404."""
        return self.ok and not self.gop_missing

    def summary(self) -> dict[str, Any]:
        """Compact JSON-able view for provenance stamps and logs."""
        out = asdict(self)
        out["ok"] = self.ok
        out["gop_ok"] = self.gop_ok
        out["null_rate"] = {k: round(v, 4) for k, v in self.null_rate.items() if v > 0}
        return out


def _get(obj: Any, path: str) -> Any:
    """Resolve a dotted path with ``[i]`` list indexes; ``_MISSING`` when any hop is absent."""
    cur = obj
    for token in path.split("."):
        m = re.fullmatch(r"([^\[]+)(?:\[(\d+)\])?", token)
        if m is None:
            return _MISSING
        key, idx = m.group(1), m.group(2)
        if not isinstance(cur, dict) or key not in cur:
            return _MISSING
        cur = cur[key]
        if idx is not None:
            if not isinstance(cur, list) or int(idx) >= len(cur):
                return _MISSING
            cur = cur[int(idx)]
    return cur


def _iter_drives(summary: dict) -> list[dict]:
    drives = summary.get("drives")
    if not isinstance(drives, dict):
        return []
    out = [d for d in drives.get("previous") or [] if isinstance(d, dict)]
    cur = drives.get("current")
    if isinstance(cur, dict) and cur:
        out.append(cur)
    return out


def _iter_plays(drives: list[dict]) -> list[dict]:
    return [p for d in drives for p in (d.get("plays") or []) if isinstance(p, dict)]


def _bucket(report: ContractReport, level: str, path: str) -> None:
    if level == "gop":
        report.gop_missing.append(path)
    elif level == "gop_soft":
        # Game on Paper reads these with a fallback ("In Progress", "Unknown"), so the page
        # still renders; ESPN's pre-2010 CFB feeds ship no drive result fields at all
        report.warnings.append(f"{path} absent: Game on Paper falls back to a placeholder label")
    elif level == "repaired":
        # absent on every row is the normal shape of a pre-2010 ESPN CFB feed; the
        # processor reconstructs it, so this must not fail the contract
        report.warnings.append(f"{path} absent: the processor fills it from the next play's start team")
    else:
        report.missing.append(path)


def _check_rows(report: ContractReport, rows: list[dict], fields: tuple[tuple[str, str], ...], prefix: str) -> None:
    """Row-collection check: a path is *missing* when no row carries it; a null rate is recorded per path.

    An all-null column is ``invalid`` at both ``required`` and ``value`` level: the key exists
    so the processor does not raise, it just computes on nothing (an all-null ``statYardage``
    zeroes every yardage column, an all-null ``homeScore`` erases the score after the play).
    """
    if not rows:
        return
    n = len(rows)
    for path, level in fields:
        values = [_get(r, path) for r in rows]
        present = [v for v in values if v is not _MISSING]
        if not present:
            _bucket(report, level, f"{prefix}.{path}")
            continue
        if level in ("value", "required", "repaired"):
            nulls = n - sum(v is not None for v in present)
            rate = nulls / n
            report.null_rate[f"{prefix}.{path}"] = rate
            if rate >= 1.0 and level != "repaired":
                report.invalid.append(f"{prefix}.{path}: present but null on every row")


def _check_competitors(report: ContractReport, competitors: list[dict]) -> set[str]:
    """Validate each competitor and collect team IDs for checking individual plays."""
    team_ids: set[str] = set()
    sides = [c.get("homeAway") for c in competitors if isinstance(c, dict)]
    if sorted(s for s in sides if s) != ["away", "home"]:
        report.invalid.append(f"competitors.homeAway must be exactly {{home, away}}, got {sides}")
    elif sides[0] != "home":
        report.warnings.append("competitors[0] is not the home team; GOP assumes home-first (GamePage.astro:74-77)")
    for i, c in enumerate(competitors):
        team = c.get("team") if isinstance(c, dict) else None
        if not isinstance(team, dict):
            report.invalid.append(f"competitors[{i}].team is missing or not an object")
            continue
        tid = team.get("id")
        try:
            if tid is None:
                raise TypeError("missing team id")
            if int(tid) < 0:
                report.invalid.append(f"competitors[{i}].team.id {tid!r} is negative (ESPN TBD placeholder)")
        except (TypeError, ValueError):
            report.invalid.append(f"competitors[{i}].team.id {tid!r} is not int-castable")
        else:
            team_ids.add(str(tid))
        if "name" in team and not team.get("name"):
            report.invalid.append(f"competitors[{i}].team.name is empty: every Timeout row would match both teams")
    return team_ids


def _check_play_ids(report: ContractReport, plays: list[dict]) -> None:
    ids: list[int] = []
    for p in plays:
        try:
            ids.append(int(p["id"]))
        except (KeyError, TypeError, ValueError):
            report.invalid.append(f"play id {p.get('id')!r} is not int-castable")
            break
    if ids:
        # ESPN's own feeds carry late-inserted plays (larger id, earlier slot); the processor
        # sorts by id and reorders them (CFB season >= 2014). Report, don't fail.
        violations = sum(b <= a for a, b in zip(ids, ids[1:], strict=False))
        if violations:
            report.warnings.append(f"play ids not increasing in feed order on {violations} rows (late inserts?)")
        dupes = len(ids) - len(set(ids))
        if dupes:
            report.warnings.append(f"{dupes} duplicate play ids (the dedupe step keeps the first)")


def _check_values(report: ContractReport, summary: dict, plays: list[dict], team_ids: set[str]) -> None:
    """Value rules the processor silently depends on."""
    pbp_source = _get(summary, "header.competitions[0].playByPlaySource")
    if pbp_source == "none":
        report.warnings.append('playByPlaySource == "none": the processor skips all processing')

    completed = _get(summary, "header.competitions[0].status.type.completed")
    if completed is True and 0 < len(plays) < 50:
        report.warnings.append(f"completed game with {len(plays)} plays: corrupt_pbp_check() short-circuits below 50")

    _check_play_ids(report, plays)
    bad_clock = sum(
        1 for p in plays if (v := _get(p, "clock.displayValue")) not in (_MISSING, None) and not _CLOCK.match(str(v))
    )
    if bad_clock:
        report.invalid.append(f'clock.displayValue not "MM:SS" on {bad_clock} plays')

    if team_ids:
        foreign = {
            str(v)
            for p in plays
            for side in ("start", "end")
            if (v := _get(p, f"{side}.team.id")) not in (_MISSING, None) and str(v) not in team_ids
        }
        if foreign:
            report.invalid.append(f"play team ids not in header competitors: {sorted(foreign)}")


def _check_field_position(report: ContractReport, summary: dict, plays: list[dict]) -> None:
    """``yardsToEndzone`` must agree with ``yardLine`` (B-GB-08), sampled over the plays.

    ``yardLine`` is measured from the home goal line, so ``yardsToEndzone == 100 - yardLine``
    when the home team has the ball and ``== yardLine`` when the away team does. Spots on the
    goal lines are skipped (ESPN's pre-2005 CFB feeds ship ``yardsToEndzone == 0`` everywhere).
    Known limit: the share is over all plays, so a mirror of one side only is caught when that
    side has more than ``_MIRRORED_SHARE`` of the plays.
    """
    competitors = _get(summary, "header.competitions[0].competitors")
    home_ids = {
        str((c.get("team") or {}).get("id"))
        for c in (competitors if isinstance(competitors, list) else [])
        if isinstance(c, dict) and c.get("homeAway") == "home"
    }
    sampled = mirrored = 0
    for p in plays:
        tid, line, to_go = (_get(p, f"start.{k}") for k in ("team.id", "yardLine", "yardsToEndzone"))
        if tid in (_MISSING, None) or not all(isinstance(v, (int, float)) and 0 < v < 100 for v in (line, to_go)):
            continue
        sampled += 1
        mirrored += to_go != ((100 - line) if str(tid) in home_ids else line)
    if sampled and mirrored / sampled > _MIRRORED_SHARE:
        report.invalid.append(
            f"start.yardsToEndzone disagrees with yardLine on {mirrored} of {sampled} plays (mirrored field position?)"
        )


def _check_drive_starts(report: ContractReport, drives: list[dict]) -> None:
    """A drive a kickoff opens must start where the kick ended, not where it was teed up.

    ESPN states it that way, and Game on Paper prints it as the drive's start. A kick still in the air
    (the newest row of a live game) and one whose end is its own spot say nothing, so they are skipped,
    and one drive alone is not enough: a penalty on the return can put the ball on the tee's own line.
    """
    sampled = teed = 0
    for drive in drives:
        plays = [p for p in drive.get("plays") or [] if isinstance(p, dict)]
        kickoff = _opening_kickoff(plays)
        if kickoff is None:
            continue
        spot, ended = _get(kickoff, "start.yardLine"), _get(kickoff, "end.yardLine")
        if any(v in (_MISSING, None) for v in (spot, ended)) or spot == ended:
            continue
        sampled += 1
        teed += _get(drive, "start.yardLine") == spot
    if teed > 1 and teed / sampled > _MIRRORED_SHARE:
        report.invalid.append(
            f"drives[].start.yardLine is the kicking team's spot on {teed} of {sampled} drives a kickoff opens"
        )


def _validate_summary(summary: Any, league: str, source: str | None = None) -> ContractReport:
    """Check a candidate ESPN-shaped summary against the processor + GOP contract.

    Args:
        summary: The dict an adapter produced (or a real ESPN summary payload).
        league: ``"nfl"`` or ``"cfb"``.
        source: the source that produced ``summary`` (``"espn"``, ``"fox"``, ...). An adapted
            source's ``yardsToEndzone`` must also agree with its ``yardLine``, and a drive a kickoff
            opens must start where the kick ended; ESPN's and an unnamed source's are not checked
            (see ``_UNCHECKED_FIELD_SOURCES``).

    Returns:
        :class:`ContractReport`. ``report.ok`` means the processor can run it; ``report.gop_ok``
        means Game on Paper can render the result. Field lists: :data:`HEADER_FIELDS`,
        :data:`COMPETITOR_FIELDS`, :data:`PLAY_FIELDS`, :data:`DRIVE_FIELDS`.

    Raises:
        ValueError: unknown league.
    """
    if league not in LEAGUES:
        raise ValueError(f"league must be one of {LEAGUES}, got {league!r}")
    report = ContractReport(league=league)
    if not isinstance(summary, dict):
        report.missing.append("<summary is not a dict>")
        return report

    for path, level in HEADER_FIELDS:
        if _get(summary, path) is _MISSING:
            _bucket(report, level, path)

    competitors = _get(summary, "header.competitions[0].competitors")
    if not isinstance(competitors, list) or not competitors:
        report.missing.append("header.competitions[0].competitors")
    else:
        _check_rows(report, competitors, COMPETITOR_FIELDS, "competitors[]")

    drives = _iter_drives(summary)
    plays = _iter_plays(drives)
    report.n_drives, report.n_plays = len(drives), len(plays)
    if drives:
        _check_rows(report, drives, DRIVE_FIELDS, "drives[]")
    if not plays:
        report.missing.append("drives[].plays[]")
    else:
        _check_rows(report, plays, PLAY_FIELDS, "plays[]")

    team_ids = _check_competitors(report, competitors) if isinstance(competitors, list) else set()
    _check_values(report, summary, plays, team_ids)
    if source not in _UNCHECKED_FIELD_SOURCES:
        _check_field_position(report, summary, plays)
        _check_drive_starts(report, drives)
    return report
