"""NCAA (stats.ncaa.org) contest pages -> an ESPN-summary-shaped dict ``CFBPlayProcess`` consumes.

The projection, and **only** the projection: the parse is the graduated one
(:func:`sportsdataverse.cfb.cfb_ncaa_pbp.parse_cfb_ncaa_pbp` +
:func:`sportsdataverse.cfb.cfb_ncaa_box` + :func:`sportsdataverse.cfb.to_cfbfastr`), which
already owns every NCAA text quirk anyone has paid for -- side-code splitting, the drive-title
team vote, event-sourced running scores, the ``_own_side`` orientation fix, the NC1-NC10 round
of fixes, and cfbfastR's own conventions (a kickoff row's possession is the **returning** team;
``yards_to_goal_end`` is measured for whoever holds the ball **after** the play). None of that
is re-derived here. This module re-skins that frame as ESPN: absolute yard lines, ESPN's play
types, the try folded into its touchdown, the drive grouping and a renderable header.

The output is validated by :func:`sportsdataverse.football.sources.contract._validate_summary`
and consumed through ``espn_cfb_pbp(summary=)``; the dispatcher registers it as ``source="ncaa"``
for the CFB (:mod:`sportsdataverse.football.sources.dispatch`).

Everything here is ``_``-prefixed and nothing is re-exported from ``sportsdataverse.cfb``: like
the Shield and Yahoo adapters this is a private, experimental surface, so no codegen or
reference-doc regeneration is involved.

Why this source matters out of proportion to its place in the failover order: **it is the only
source that carries an FCS-hosted game, in any era.** Fox, CBS and Yahoo were each measured
empty on FCS-hosted CFB (Fox 0/4, CBS 404, Yahoo HTTP 200 with zero plays); the NCAA archive has
19,998 payloads back to fall 2013, all of them with play-by-play, and 43% of them are FCS-vs-FCS.

Documented divergences from a real ESPN summary (measured, Stage 2 ``s2-ncaa-cfb`` gate):

* **No ESPN play ids.** The emitted id is ``{espn_event_id}{index:04d}``: stable, unique and
  increasing, but it joins nothing ESPN-sourced. Parity has to join on game state.
* **Overtime is synthesized**, one row per OT drive with no down and no distance, because
  stats.ncaa.org's pbp pages omit OT entirely (``to_cfbfastr`` rebuilds them from the drives tab
  and the scoring summary). Win probability on those rows is not meaningful.
* **Text grammar is NCAA LiveStats'**, and names are ``Last,First``. The processor already
  strips the clock, jersey and formation prefixes, and ESPN's own 2025+ CFB feed uses the same
  grammar, so most text-derived columns survive; the ones that do not are
  :data:`...contract.KNOWN_LOSSY` for ``("cfb", "ncaa")`` and dispatch stamps them into
  provenance.
* ``boxscore`` is empty: ESPN's box is the only source of ESPN athlete ids.
* **Participants are names, never ids.** The adapter hands the processor a ``participants=``
  frame built from the page's own actors (passer, rusher, receiver, kicker, punter, returner,
  sackers, tacklers, hurriers, pass defender, forcer, penalized player), keyed by the play ids
  above and written "First Last" (``to_cfbfastr``'s ``_first_last``, cfbfastR's and ESPN's form).
  Tackles follow ESPN's CFB encoding: one ``tackler``, or two ``assisted_by``. Every athlete id
  is null: NCAA states no ESPN id and none is invented.
* **No odds.** The stored closing line (``odds_override``) is the only line a failover game gets.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass as _dataclass
from typing import Any

import polars as pl

from sportsdataverse._codegen_runtime import _id_text
from sportsdataverse.cfb.ncaa_pbp.fetch import _espn_team_ids_from_bundle, _has_plays, _ncaa_team_ids
from sportsdataverse.cfb.yahoo_pbp.to_espn_summary import ESPN_PLAY_TYPES
from sportsdataverse.football.drive_start import _drive_start

#: ``type.text`` -> ``(type.id, type.abbreviation)``. The shared ESPN table (the Yahoo CFB
#: adapter enumerated it from 24 captured ESPN college-football summaries) inverted, plus the
#: labels ``to_cfbfastr`` emits that Yahoo never produces. ``type.id`` is a Game on Paper
#: presentation field; a label with no ESPN id known from a captured payload gets ``None``
#: rather than an invented number.
_TYPE_BY_TEXT: dict[str, tuple[str | None, str | None]] = {
    text: (type_id, abbreviation) for type_id, (text, abbreviation) in ESPN_PLAY_TYPES.items()
}
_TYPE_BY_TEXT.update(
    {
        "Interception Return": ("26", "INTR"),
        "Kickoff Return (Offense)": ("53", "K"),
        "Blocked Punt": ("17", None),
        "Blocked Punt Touchdown": ("35", "TD"),
        "Blocked Field Goal Touchdown": ("38", "TD"),
        "Missed Field Goal Return Touchdown": ("40", "TD"),
        "Punt Team Fumble Recovery": ("55", None),
        "Punt Team Fumble Recovery Touchdown": ("56", "TD"),
        "Kickoff Team Fumble Recovery": ("57", None),
        "Kickoff Team Fumble Recovery Touchdown": ("58", "TD"),
        "Fumble Recovery (Opponent) Touchdown": ("39", "TD"),
        "End of Half": ("65", "EH"),
        "End of Game": ("66", "EG"),
        "Unknown": (None, None),
    }
)

#: ``play_type`` labels ESPN folds into the touchdown they follow.
_TRY_TYPES = frozenset({"Extra Point Good", "Extra Point Missed", "Two Point Pass", "Two Point Rush"})
#: Labels that stop the clock rather than describing a snap; the play *before* one of these ends
#: at the next real snap's spot, not at the stoppage row's.
_STOPPAGE = frozenset({"Timeout", "End Period", "End of Half", "End of Game"})
#: Labels on which the offense keeps the ball, so a row with no next snap still has a derivable
#: end spot from its own yardage.
_KEEPS_THE_BALL = frozenset({"Rush", "Pass Reception", "Pass Incompletion", "Sack", "Penalty"})

_ORDINAL = {1: "1st", 2: "2nd", 3: "3rd", 4: "4th"}

#: ``type.text`` -> the ``(end.down, end.distance)`` ESPN's own CFB summaries state instead of the
#: next snap's. Counted over 60 captured ESPN summaries: every touchdown label and every made
#: field goal is ``(-1, -1)`` (171/171 Passing Touchdown, 128/128 Field Goal Good, 7/7
#: Interception Return Touchdown, ...), and a **returned** kickoff is ``(-1, 10)`` -- not the 1st
#: and 10 the receiving team actually faces. The distinction is not cosmetic: the EP model reads
#: ``down``, so emitting the next snap's 1 & 10 on a kickoff return moved EP_end by about one
#: point on every one of them.
_FIXED_END_DOWN: dict[str, tuple[int, int]] = {
    "Kickoff Return (Offense)": (-1, 10),
    "Field Goal Good": (-1, -1),
}


#: ESPN participant ``type`` (snake-cased, as :mod:`sportsdataverse.football.play_participants`
#: writes it) -> the ``to_cfbfastr`` name columns that fill it, in ESPN's order. Tackles follow
#: ESPN's CFB encoding: one tackler is a ``tackler``, two are two ``assisted_by``; a sack's
#: bracketed names are ``sacked_by`` only. ``kicker`` is ESPN's for kickoffs and field goals alike
#: (the processor keeps it as the FG kicker only on an attempt), and the interceptor is ESPN's
#: ``pass_defender``, like the player who broke the pass up.
_PARTICIPANT_ROLES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("passer", ("passer_player_name",)),
    ("rusher", ("rusher_player_name",)),
    ("receiver", ("receiver_player_name",)),
    ("kicker", ("fg_kicker_player_name", "kickoff_player_name")),
    ("punter", ("punter_player_name",)),
    ("returner", ("punt_returner_player_name", "kickoff_returner_player_name")),
    ("sacked_by", ("sack_player_name", "sack_player_name2")),
    ("tackler", ("solo_tackle_1_player_name",)),
    ("assisted_by", ("assist_tackle_1_player_name", "assist_tackle_2_player_name")),
    ("hurrier", ("qb_hurry_player_name", "qb_hurry_player_name2")),
    ("pass_defender", ("interception_player_name", "pass_breakup_player_name")),
    ("forced_by", ("fumble_forced_player_name",)),
    ("penalized", ("penalty_player_name",)),
)

#: The long (play, participant) schema of ``football.play_participants._build_long_frame``.
_PARTICIPANT_LONG_SCHEMA: dict[str, Any] = {
    "game_id": pl.Int64,
    "play_id": pl.Utf8,
    "athlete_id": pl.Utf8,
    "athlete_ref": pl.Utf8,
    "position_id": pl.Utf8,
    "participant_type": pl.Utf8,
    "player_name": pl.Utf8,
}


def _participant_rows(row: Mapping[str, Any], game_id: int, play_id: str) -> list[dict[str, Any]]:
    """One long participant row per name the ``to_cfbfastr`` row carries, ids null.

    stats.ncaa.org states no ESPN athlete id, so ``athlete_id`` / ``position_id`` stay null rather
    than carrying an NCAA or invented one; the processor fills names only from such a frame.
    """
    return [
        {
            **dict.fromkeys(_PARTICIPANT_LONG_SCHEMA),
            "game_id": game_id,
            "play_id": play_id,
            "participant_type": role,
            "player_name": name,
        }
        for role, columns in _PARTICIPANT_ROLES
        # one row per player and role, in the columns' order
        for name in dict.fromkeys(n for n in (row.get(c) for c in columns) if n)
    ]


def _participants_frame(rows: Sequence[Mapping[str, Any]]) -> pl.DataFrame | None:
    """The wide ``participants=`` frame (``espn_cfb_play_participants``' shape) or None when empty.

    Pivoted by the same code the ESPN path uses, so the columns are ``{type}_player_name`` /
    ``_player_id`` / ``_position_id`` / ``_player_names`` / ``_player_ids`` keyed by the
    ``play_id`` this adapter assigns (``{espn_event_id}{index:04d}``).
    """
    from sportsdataverse.football.play_participants import _pivot_wide

    if not rows:
        return None
    return _pivot_wide(pl.DataFrame(list(rows), schema=_PARTICIPANT_LONG_SCHEMA))


def _norm(name: str | None) -> str:
    """Normalize a team label for cross-surface matching (the mapper's own rule)."""
    from sportsdataverse.cfb.cfb_ncaa_cfbfastr import _norm_team

    normalized = _norm_team(name)
    if not isinstance(normalized, str):
        raise TypeError("expected a normalized team label")
    return normalized


def _parse_bundle(
    bundle: Mapping[str, Any], season: int | None
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """``(cfbfastR frame, raw pbp frame, linescore frame, drive-title frame)`` for one bundle.

    Exactly the producer's own wiring (``ncaa_mfb_03_games_parse`` + ``builders.build_pbp_cfbfastr``),
    so a game adapted here and the same game in the published ``ncaa_mfb_pbp_cfbfastr`` asset come
    from one code path.
    """
    from sportsdataverse.cfb.cfb_ncaa_box import (
        parse_cfb_ncaa_drives,
        parse_cfb_ncaa_linescore,
        parse_cfb_ncaa_scoring_summary,
    )
    from sportsdataverse.cfb.cfb_ncaa_cfbfastr import to_cfbfastr
    from sportsdataverse.cfb.cfb_ncaa_pbp import parse_cfb_ncaa_drive_titles, parse_cfb_ncaa_pbp

    contest_id = bundle.get("contest_id")
    pbp_html = bundle.get("play_by_play") or ""
    box_html = bundle.get("box_score") or ""
    pbp = parse_cfb_ncaa_pbp(pbp_html, contest_id=contest_id)
    linescore = parse_cfb_ncaa_linescore(box_html, contest_id=contest_id)
    drives = parse_cfb_ncaa_drives(bundle.get("drives") or "", contest_id=contest_id)
    drive_titles = parse_cfb_ncaa_drive_titles(pbp_html, contest_id=contest_id)
    cfbfastr = to_cfbfastr(
        pbp,
        season=season,
        drives=drives,
        linescore=linescore,
        drive_titles=drive_titles,
        ot_drives=drives,
        scoring_summary=parse_cfb_ncaa_scoring_summary(box_html, contest_id=contest_id),
    )
    return cfbfastr, pbp, linescore, drive_titles


def _page_drive_yards(bundle: Mapping[str, Any]) -> dict[tuple[Any, Any, Any], int]:
    """Net yards the page's own drives tab states, keyed on ``(drive number, team, result)``.

    The three together, because the drives tab and the play-by-play number their drives apart by one
    on some pages: a row that names another club or another ending is a different drive, and the
    caller measures that one from its spots instead.
    """
    from sportsdataverse.cfb.cfb_ncaa_box import parse_cfb_ncaa_drives

    drives = parse_cfb_ncaa_drives(bundle.get("drives") or "", contest_id=bundle.get("contest_id"))
    return {
        (d["drive_number"], d["team"], d["end_how"]): int(d["yards"])
        for d in drives.iter_rows(named=True)
        if d["end_how"] and d["yards"] is not None
    }


def _clocks(rows: Sequence[Mapping[str, Any]], drive_titles: pl.DataFrame) -> tuple[list[str], int]:
    """A display clock for every row, and how many of them the page did not state.

    stats.ncaa.org prints ``(MM:SS)`` in front of a play only when the game's stat crew entered
    one, and on a large minority of pages -- 85-89% of rows in 6 of the 22 games the Stage 2 gate
    sampled -- it never does. The clock is an **EP and WP input**, so filling those rows with
    ``0:00`` puts every play at the end of its quarter and moves EP by 0.5-1.5 points a row: on
    the clockless games EP_start correlation against ESPN was .80-.88 with a 0:00 fill, against
    .96-.998 on the games that state a clock.

    Two real sources fill them, in order: the drive's own ``h5`` title, which states the clock the
    drive **started** at, and then the last clock actually stated -- carried forward, which is
    what ESPN's own CFB feed does anyway (it repeats one clock across consecutive plays; the
    Stage 2 Yahoo gate measured 9.5% row-level agreement between ESPN's clock and Yahoo's). A
    period with neither starts at 15:00. Nothing is interpolated: a carried clock is a real clock
    from the same drive, not a guess at elapsed time.
    """
    by_drive = {}
    if drive_titles.height and {"drive_number", "start_clock"} <= set(drive_titles.columns):
        by_drive = {t["drive_number"]: t["start_clock"] for t in drive_titles.to_dicts() if t.get("start_clock")}
    out: list[str] = []
    carried = 0
    last_clock = "15:00"
    last_period, last_drive = None, None
    for row in rows:
        period, drive = row.get("period"), row.get("drive_number")
        if period != last_period:
            last_clock, last_period = "15:00", period
        stated = row.get("clock.minutes") is not None or row.get("clock.seconds") is not None
        if stated:
            last_clock = _clock(row.get("clock.minutes"), row.get("clock.seconds"))
        else:
            if drive != last_drive and by_drive.get(drive):
                last_clock = _clock(*_split_clock(by_drive[drive]))
            carried += 1
        last_drive = drive
        out.append(last_clock)
    return out, carried


def _split_clock(text: str) -> tuple[int | None, int | None]:
    """``"07:12"`` -> ``(7, 12)``; anything else -> ``(None, None)``."""
    parts = str(text or "").split(":")
    if len(parts) != 2 or not all(p.strip().isdigit() for p in parts):
        return None, None
    return int(parts[0]), int(parts[1])


def _is_final(pbp: pl.DataFrame) -> bool:
    """True when the play-by-play page reaches the end of the game.

    The last row of a completed contest page is the ``End of game, clock 00:00.`` period marker.
    A page captured (or truncated) mid-game has no such row, which is the only shape signal a
    payload gives -- stats.ncaa.org states no status of its own. Read off the **raw** parse
    because ``to_cfbfastr`` appends synthesized overtime rows after it.
    """
    if not pbp.height or "play_text" not in pbp.columns:
        return False
    return bool(pbp.get_column("play_text").str.contains(r"(?i)end of game").fill_null(False).any())


def _sides(cfbfastr: pl.DataFrame, linescore: pl.DataFrame) -> tuple[str | None, str | None]:
    """``(home team name, away team name)`` -- the linescore is the only surface that states it."""
    row = cfbfastr.row(0, named=True) if cfbfastr.height else {}
    home, away = row.get("home"), row.get("away")
    if home and away:
        return home, away
    if linescore.height and {"team", "home_away"} <= set(linescore.columns):
        by_side = {r["home_away"]: r["team"] for r in linescore.to_dicts() if r.get("team")}
        return by_side.get("home", home), by_side.get("away", away)
    return home, away


def _clock(minutes: int | None, seconds: int | None) -> str:
    """``(7, 12)`` -> ``"7:12"``. NCAA text states a clock only where the page prints one."""
    if minutes is None and seconds is None:
        return "0:00"
    return f"{int(minutes or 0)}:{int(seconds or 0):02d}"


def _down_distance_text(row: Mapping[str, Any]) -> str | None:
    """``"2nd & Goal at UK 3"`` -- the only ``downDistanceText`` the processor reads (goal test)."""
    down = row.get("down")
    if not down:
        return None
    label = _ORDINAL.get(int(down), f"{int(down)}th")
    togo = "Goal" if row.get("Goal_To_Go") else str(int(row.get("distance") or 0))
    spot = row.get("yard_line")
    return f"{label} & {togo}" + (f" at {spot}" if spot else "")


def _point_after(row: Mapping[str, Any]) -> dict[str, Any]:
    """ESPN's ``pointAfterAttempt`` for one NCAA try row (``abbreviation`` + ``value`` are read)."""
    label = row.get("play_type")
    two_point = label in ("Two Point Pass", "Two Point Rush")
    good = bool(row.get("score_pts")) and int(row.get("score_pts") or 0) != 0
    if two_point:
        text = "Two Point Conversion Good" if good else "Two Point Attempt Failed"
        return {"id": 62 if good else 63, "text": text, "abbreviation": text, "value": 2 if good else 0}
    good = label == "Extra Point Good"
    text = "Extra Point Good" if good else "Extra Point Missed"
    return {"id": 61 if good else 64, "text": text, "abbreviation": text, "value": 1 if good else 0}


def _trailing_end(play: dict[str, Any], home_id: str, away_id: str) -> dict[str, Any]:
    """The end state of a play the feed states no next snap for, derived from its own yardage.

    Fires on the last row of every game and on the newest row of every truncated (in-progress)
    payload -- the row Game on Paper renders at the top of the page. Taking the play's own start
    would say the ball never moved, so a 19-yard gain would be scored as a 0-yard one against a
    spot no feed reports. The NCAA parse usually states the end spot itself
    (``yards_to_goal_end``, lifted from the play text's "to the ALA31"); where it does not, a
    scrimmage snap's end is ``start - yards gained``, and a kick or a turnover -- where the
    yardage says nothing about where the next team starts -- keeps the start spot.

    **The frame is the trailing row's problem too, not just the spot.** ``to_cfbfastr`` flips
    ``yards_to_goal_end`` into the new offense's frame only on the arm that can see the next snap
    (``cfb_ncaa_cfbfastr``'s ``nxt is not None`` branch), so on the row that has none the spot is
    still in the OLD offense's frame -- and the club in ``start.team.id`` no longer has the ball.
    Passing both through said the punting team ended **5** yards from scoring right after punting
    it away (``truncated_6386315``; the same contest's complete page states 95, for the receiving
    team). A kickoff is the exception the mapper documents -- its spot is already in the receiving
    team's frame, so it needs no flip, only its club (``_kickoff_frame`` has put the row on the
    kicking team) -- and a safety keeps the old offense's frame by cfbfastR convention.

    With no next snap to say so, a kickoff's text has to: a fair catch inside the 25 comes out to
    it, and a return the kicking club recovered is that club's ball where the text says it was.
    """
    start = play["start"]
    to_endzone = play.pop("_yards_to_goal_end", None)
    label = play["type"]["text"]
    keeps_the_ball = label in _KEEPS_THE_BALL or label in _STOPPAGE or label == "Safety"
    end_team = str(start["team"]["id"])
    if to_endzone is None:
        gained = int(play.get("statYardage") or 0) if label in _KEEPS_THE_BALL else 0
        to_endzone = start["yardsToEndzone"]
        if to_endzone is not None and gained:
            to_endzone = max(0, min(100, int(to_endzone) - gained))
    elif not keeps_the_ball:
        end_team = str(away_id) if end_team == str(home_id) else str(home_id)
        if not label.startswith("Kickoff"):
            to_endzone = max(0, min(100, 100 - int(to_endzone)))
        elif _kickers_recovered(play["text"]):
            end_team = str(start["team"]["id"])
            to_endzone = _recovery_to_endzone(play["text"], 100 - int(to_endzone))
        elif "fair catch" in play["text"].lower() and "penalty" not in play["text"].lower():
            to_endzone = min(int(to_endzone), 75)
    down, distance = _FIXED_END_DOWN.get(label, (start["down"], start["distance"]))
    return {
        "down": down,
        "distance": distance,
        "yardLine": _yard_line(to_endzone, end_team == str(home_id)),
        "yardsToEndzone": to_endzone,
        "team": {"id": end_team},
    }


def _yard_line(to_endzone: int | None, is_home: bool) -> int | None:
    """ESPN's absolute yard line (0 = away end zone, 100 = home end zone)."""
    if to_endzone is None:
        return None
    return (100 - int(to_endzone)) if is_home else int(to_endzone)


#: A returned kickoff that was fumbled: the returning club, as its yard lines name it, and what follows the last
#: "recovered by".
_FUMBLED_RETURN_RE = re.compile(r"kickoff \d+ yards to the ([^\d]+?) ?\d+ .*\bfumbled by\b.*\brecovered by (.+)$", re.S)


def _is_snap(play: Mapping[str, Any]) -> bool:
    """A scrimmage snap; the page gives a kickoff a down too."""
    return bool(play["start"]["down"]) and not play["type"]["text"].startswith("Kickoff")


def _kickers_recovered(text: str) -> bool:
    """Whether the kicking club fell on a fumbled kickoff return."""
    match = _FUMBLED_RETURN_RE.search(text)
    return match is not None and not match.group(2).startswith(f"{match.group(1)} ")


def _recovery_to_endzone(text: str, default: int) -> int:
    """The kicking club's distance to score from where it fell on the return, else ``default``."""
    match = _FUMBLED_RETURN_RE.search(text)
    spot = re.search(r" at ([^\d,]+?) ?(\d+)\b", match.group(2)) if match else None
    if match is None or spot is None:
        return default
    return int(spot.group(2)) if spot.group(1) == match.group(1) else 100 - int(spot.group(2))


def _kickoff_frame(plays: list[dict[str, Any]], home_id: str, away_id: str) -> int:
    """Re-frame every kickoff row onto the **kicking** team, ESPN's convention. Returns the count.

    ESPN's raw summary puts a kickoff's ``start.team.id`` and yard line on the team that kicked
    -- its own 35, absolute yard line 35 when it is the home club -- and ``CFBPlayProcess`` then
    derives ``pos_team`` as the *return* team from it (``kicking_team`` / ``return_team``).
    ``to_cfbfastr`` states the same spot (``yards_to_goal`` 65, measured in the kicker's
    direction, which is the C15 convention) but leaves ``pos_team`` as the **drive's** team,
    which on a stats.ncaa.org page is whichever club's drive the row was printed under. Passing
    that through unchanged made the processor read the kicking team backwards on **50 of 52**
    kickoff rows over the first six Stage 2 gate games -- every kickoff's EPA, and the
    ``pos_team_receives_2H_kickoff`` flag that feeds win probability.

    The kicking team is derived, never assumed: it is the club that does **not** have the ball
    when play resumes -- the next scrimmage snap's possession -- except on a return touchdown,
    where the feed names the scorer, and on a fumbled return its text says the kicking club
    recovered. A kickoff with no snap after it (the newest row of a live page) is the other club's
    than the mapper's: ``to_cfbfastr`` keeps every kickoff on the receiving team.
    """
    sides = (str(home_id), str(away_id))

    def other(team: Any) -> str | None:
        return next((t for t in sides if t != str(team)), None)

    reframed = 0
    for i, play in enumerate(plays):
        label = play["type"]["text"]
        if not label.startswith("Kickoff"):
            continue
        if label == "Kickoff Return Touchdown" and play["_scoring_team"]:
            kick_team = other(play["_scoring_team"])
        elif label == "Kickoff Team Fumble Recovery Touchdown" and play["_scoring_team"]:
            kick_team = str(play["_scoring_team"])
        else:
            snap = next((p for p in plays[i + 1 :] if (p["start"]["down"] or 0) >= 1), None)
            receiving = (snap or play)["start"]["team"]["id"]
            kick_team = other(receiving) if str(receiving) in sides else None
            # the page prints the row under the club that was to receive it: two witnesses, since abbreviations vary
            if snap and str(play["start"]["team"]["id"]) == kick_team and _kickers_recovered(play["text"]):
                kick_team = str(snap["start"]["team"]["id"])
        if not kick_team or kick_team == str(play["start"]["team"]["id"]):
            continue
        play["start"]["team"]["id"] = kick_team
        play["start"]["yardLine"] = _yard_line(play["start"]["yardsToEndzone"], kick_team == str(home_id))
        reframed += 1
    return reframed


def _fill_end_state(plays: list[dict[str, Any]], home_id: str, away_id: str) -> None:
    """Fill every play's ``end`` from its own end spot and the **next** snap, across drives.

    ``yards_to_goal_end`` already answers "where did the ball finish, in whose frame" -- the
    mapper measures it for the team holding the ball *after* the play, flipping it on a change
    of possession and setting it to 0 on a touchdown, which is cfbfastR's convention and ESPN's.
    So the end **spot** comes from the play itself; only ``down``/``distance`` (which the NCAA
    page never states for an end state) are read off the next real snap, exactly as ESPN builds
    its own -- and the search crosses drive boundaries, because a punt ends in the receiving
    team's frame on the first row of the next drive.

    A **touchdown** takes ESPN's scoring end state: ``down -1``, ``distance 0``,
    ``yardsToEndzone 0``, credited to **the team the feed says scored**. That is the defense on a
    pick six or a blocked-kick return -- ``score_pts`` is signed relative to the team in
    possession, so a negative value names the defense, and crediting possession instead would
    flip the spot 100 yards.
    """
    for i, play in enumerate(plays):
        nxt = next((p for p in plays[i + 1 :] if p["type"]["text"] not in _STOPPAGE), None)
        if play["_touchdown"]:
            team = play["_scoring_team"] or play["start"]["team"]["id"]
            play["end"] = {
                "down": -1,
                "distance": -1,
                "yardLine": 100 if str(team) == str(home_id) else 0,
                "yardsToEndzone": 0,
                "team": {"id": team},
            }
        elif nxt is None:
            play["end"] = _trailing_end(play, home_id, away_id)
        else:
            to_endzone = play.pop("_yards_to_goal_end", None)
            end_team = nxt["start"]["team"]["id"] or play["start"]["team"]["id"]
            if to_endzone is None:
                to_endzone = nxt["start"]["yardsToEndzone"]
            elif (
                play["type"]["text"].startswith("Kickoff")
                and "fair catch" in play["text"].lower()
                and not nxt["type"]["text"].startswith("Kickoff")  # the half ended on the catch
            ):
                # a kickoff fair caught inside the 25 comes out to it: the text states the catch, the next snap the ball
                to_endzone = min(to_endzone, nxt["start"]["yardsToEndzone"] or to_endzone)
            elif (
                play["type"]["text"].startswith("Kickoff")
                and str(end_team) == str(play["start"]["team"]["id"])  # the kicking club got the ball back
                and not nxt["type"]["text"].startswith("Kickoff")
            ):
                # the page's end spot is in the returning club's frame, and before the recovery was run back
                to_endzone = nxt["start"]["yardsToEndzone"]
            down, distance = _FIXED_END_DOWN.get(play["type"]["text"], (nxt["start"]["down"], nxt["start"]["distance"]))
            play["end"] = {
                "down": down,
                "distance": distance,
                "yardLine": _yard_line(to_endzone, str(end_team) == str(home_id)),
                "yardsToEndzone": to_endzone,
                "team": {"id": end_team},
            }
        play.pop("_yards_to_goal_end", None)
        for key in ("_touchdown", "_scoring_team"):
            play.pop(key, None)


def _competitor(
    side: str, order: int, espn_team_id: str, school: str | None, full_name: str | None, score: Any, winner: bool
) -> dict[str, Any]:
    """One ``header.competitions[0].competitors[]`` entry, home first.

    ``team.name`` is the mascot, and it must not be empty: the processor charges a ``Timeout``
    row to whichever club's name parts the text contains (longest match wins), and ``""`` is
    contained in every string, so an empty mascot charges every timeout to both clubs. The
    contest page's own team link states ``"{school} {mascot}"`` ("Florida St. Seminoles"), so the
    mascot is the label minus the linescore's school name -- a real token from the payload. A
    page that links no label falls back to the school itself rather than inventing one.
    """
    label = str(school or "").strip() or f"Team {espn_team_id}"
    full = str(full_name or "").strip() or label
    mascot = full[len(label) :].strip() if full.startswith(label) else ""
    mascot = mascot or label
    return {
        "id": str(espn_team_id),
        "uid": f"s:20~l:23~t:{espn_team_id}",
        "order": order,
        "homeAway": side,
        "winner": bool(winner),
        "team": {
            "id": str(espn_team_id),
            "uid": f"s:20~l:23~t:{espn_team_id}",
            "location": label,
            "name": mascot,
            "nickname": full,
            "abbreviation": label[:4].upper(),
            "displayName": full,
            "shortDisplayName": label,
            "color": None,
            "alternateColor": None,
            "logos": [],
        },
        "score": str(score if score is not None else 0),
        "linescores": [],
        "record": [],
    }


def _status(final: bool, period: int | None, clock: str) -> dict[str, Any]:
    """``header.competitions[0].status``; stats.ncaa.org states no status, so it is read by shape."""
    period = int(period or 0)
    if final:
        detail = "Final" if period <= 4 else "Final/OT"
        return {
            "clock": 0.0,
            "displayClock": "0:00",
            "period": period,
            "type": {
                "id": "3",
                "name": "STATUS_FINAL",
                "state": "post",
                "completed": True,
                "description": "Final",
                "detail": detail,
                "shortDetail": detail,
            },
        }
    detail = f"{clock} - {_ORDINAL.get(period, str(period))}" if period <= 4 else f"{clock} - OT"
    return {
        "clock": 0.0,
        "displayClock": clock,
        "period": period,
        "type": {
            "id": "2",
            "name": "STATUS_IN_PROGRESS",
            "state": "in",
            "completed": False,
            "description": "In Progress",
            "detail": detail,
            "shortDetail": detail,
        },
    }


def _pickcenter(odds: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    """The stored closing line as a one-provider ``pickcenter`` (NCAA carries no odds at all)."""
    if not odds or odds.get("gameSpread") is None or odds.get("overUnder") is None:
        return []
    return [
        {
            "provider": {"id": "0", "name": "stored closing line", "priority": 0},
            "spread": abs(float(odds["gameSpread"])),
            "overUnder": float(odds["overUnder"]),
            "homeTeamOdds": {"favorite": bool(odds.get("homeFavorite"))},
            "awayTeamOdds": {"favorite": not bool(odds.get("homeFavorite"))},
        }
    ]


def _net_yards(start: Mapping[str, Any], plays: Sequence[Mapping[str, Any]]) -> int:
    """The drive's net yards from its own spots, for a drive the drives page does not cover.

    Measured from the spot the offense took over at to the spot its last snap ended, or to where that
    snap was taken when the ball then went to the other club or through the uprights (a field goal's
    ``end`` is already the next kickoff's spot). A drive that is only its kickoff gained nothing.
    """
    last = next((p for p in reversed(plays) if p["type"]["text"] not in _STOPPAGE), plays[-1])
    if last["type"]["text"].startswith("Kickoff"):
        return 0
    kept = str(last["end"]["team"]["id"]) == str((start.get("team") or {}).get("id"))
    spot = last["end"] if kept and "Field Goal" not in last["type"]["text"] else last["start"]
    if start.get("yardsToEndzone") is None or spot.get("yardsToEndzone") is None:
        return 0
    return int(start["yardsToEndzone"]) - int(spot["yardsToEndzone"])


def _drive(event_id: str, index: int, meta: Mapping[str, Any], plays: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """One ``drives.previous[]`` / ``drives.current`` entry; ESPN's drive id is ``{event}{index}``."""
    result = meta.get("result")
    label = meta.get("team")
    # ESPN's drive.yards is the drive's NET yards, and the processor SUMS it, so it has to be a
    # number on every drive: a column of nulls arrives as Utf8 and the box score raises.
    start = _drive_start(plays)
    yards = int(meta["yards"]) if meta.get("yards") is not None else _net_yards(start, plays)
    return {
        "id": f"{event_id}{index}",
        "description": f"{len(plays)} plays, {yards} yards",
        "team": {
            "shortDisplayName": label,
            "displayName": label,
            "name": label,
            "abbreviation": label,
        },
        "start": {
            "period": {"number": plays[0]["period"]["number"], "type": "quarter"},
            "clock": {"displayValue": plays[0]["clock"]["displayValue"]},
            "yardLine": start.get("yardLine"),
            "text": plays[0]["start"].get("downDistanceText"),
        },
        "end": {
            "period": {"number": plays[-1]["period"]["number"], "type": "quarter"},
            "clock": {"displayValue": plays[-1]["clock"]["displayValue"]},
            "yardLine": plays[-1]["end"]["yardLine"],
        },
        "timeElapsed": {"displayValue": None},
        "yards": yards,
        "isScore": bool(meta.get("scoring")),
        "offensivePlays": len(plays),
        "result": result,
        "shortDisplayResult": result,
        "displayResult": result,
        "plays": list(plays),
    }


def _header(
    event_id: str,
    season: int | None,
    week: int | None,
    home_id: str,
    away_id: str,
    home_name: str | None,
    away_name: str | None,
    full_names: Mapping[str, str | None],
    home_score: int,
    away_score: int,
    final: bool,
    period: int | None,
    clock: str,
    kickoff: str | None,
) -> dict[str, Any]:
    """The renderable ``header``: season / week / competitors / status."""
    return {
        "id": event_id,
        "uid": f"s:20~l:23~e:{event_id}",
        "season": {"year": season, "type": 2},
        "week": week,
        "timeValid": True,
        "competitions": [
            {
                "id": event_id,
                "uid": f"s:20~l:23~e:{event_id}~c:{event_id}",
                "date": kickoff,
                "neutralSite": False,
                "conferenceCompetition": False,
                "boxscoreAvailable": False,
                "commentaryAvailable": False,
                "liveAvailable": False,
                "onWatchESPN": False,
                "recent": False,
                "boxscoreSource": "none",
                "playByPlaySource": "full",
                "status": _status(final, period, clock),
                "competitors": [
                    _competitor(
                        "home",
                        0,
                        home_id,
                        home_name,
                        full_names.get("home"),
                        home_score,
                        final and home_score > away_score,
                    ),
                    _competitor(
                        "away",
                        1,
                        away_id,
                        away_name,
                        full_names.get("away"),
                        away_score,
                        final and away_score > home_score,
                    ),
                ],
            }
        ],
    }


@_dataclass(frozen=True)
class _Contest:
    event_id: str
    home_id: str
    away_id: str
    home_name: str | None
    away_name: str | None


_DriveGroup = tuple[dict[str, Any], list[dict[str, Any]]]


def _projection_clocks(rows: list[dict[str, Any]], drive_titles: pl.DataFrame, notes: list[str]) -> list[str]:
    clocks, carried_clocks = _clocks(rows, drive_titles)
    if carried_clocks:
        notes.append(
            f"{carried_clocks} of {len(rows)} plays state no clock on the page: each takes its drive's "
            "stated start clock, then the last clock stated (the clock is an EP/WP input)"
        )
    if any(r.get("ot_synthesized") for r in rows):
        notes.append(
            "overtime is synthesized: stats.ncaa.org pbp pages omit OT drives, so one row per OT "
            "drive is rebuilt from the drives tab with no down or distance"
        )
    return clocks


def _fold_try(
    row: Mapping[str, Any], emitted: list[dict[str, Any]], last_touchdown: int, home_score: int, away_score: int
) -> None:
    """Update the latest touchdown and the scoreboard on intervening stoppages."""
    target = emitted[last_touchdown]
    text = row.get("play_text") or ""
    if text and text not in target["text"]:
        target["text"] = f"{target['text']} ({text})"
    target["pointAfterAttempt"] = _point_after(row)
    for later in emitted[last_touchdown:]:
        later["homeScore"], later["awayScore"] = home_score, away_score


def _play_record(
    contest: _Contest,
    row: Mapping[str, Any],
    sequence: int,
    label: str,
    clock: str,
    pos: str | None,
    home_score: int,
    away_score: int,
) -> dict[str, Any]:
    """Project one snap or stoppage before the next play determines its end state."""
    pos_is_home = pos == contest.home_id
    type_id, abbreviation = _TYPE_BY_TEXT.get(label, (None, None))
    to_endzone = row.get("yards_to_goal")
    touchdown = bool(row.get("touchdown"))
    # ``score_pts`` is signed relative to the team in possession, so a negative value on a
    # touchdown names the DEFENSE as the scorer (a pick six, a blocked-kick return).
    scoring_team = None
    if touchdown:
        points = int(row.get("score_pts") or 0)
        scoring_team = pos if points >= 0 else (contest.away_id if pos_is_home else contest.home_id)
    return {
        "id": f"{contest.event_id}{sequence:04d}",
        "sequenceNumber": str(sequence),
        "type": {"id": type_id, "text": label, "abbreviation": abbreviation},
        "text": row.get("play_text") or "",
        "awayScore": away_score,
        "homeScore": home_score,
        "period": {"number": row.get("period")},
        "clock": {"displayValue": clock},
        "scoringPlay": bool(row.get("scoring_play")),
        "priority": bool(row.get("scoring_play")),
        "statYardage": int(row.get("yards_gained") or 0),
        "start": {
            "down": int(row.get("down") or 0),
            "distance": int(row.get("distance") or 0),
            "yardLine": _yard_line(to_endzone, pos_is_home),
            "yardsToEndzone": to_endzone,
            "downDistanceText": _down_distance_text(row),
            "team": {"id": pos},
        },
        "end": {},
        "_yards_to_goal_end": row.get("yards_to_goal_end"),
        "_touchdown": touchdown,
        "_scoring_team": scoring_team,
    }


def _group_play(
    drives: list[_DriveGroup],
    row: Mapping[str, Any],
    play: dict[str, Any],
    team: str | None,
    page_yards: Mapping[tuple[Any, Any, Any], int],
) -> None:
    meta = {
        "number": row.get("drive_number"),
        "team": team,
        "result": row.get("drive_result"),
        "scoring": row.get("drive_scoring"),
        "yards": page_yards.get((row.get("drive_number"), row.get("pos_team"), row.get("drive_result"))),
    }
    if drives and drives[-1][0]["number"] == meta["number"]:
        if _is_snap(play) and not any(map(_is_snap, drives[-1][1])):
            drives[-1][0].update(meta)  # the club that snaps it: a kickoff names the one that was to receive it
        drives[-1][1].append(play)
    else:
        drives.append((meta, [play]))


def _project_plays(
    contest: _Contest,
    rows: list[dict[str, Any]],
    drive_titles: pl.DataFrame,
    page_yards: Mapping[tuple[Any, Any, Any], int],
    notes: list[str],
    participants: list[dict[str, Any]] | None,
) -> tuple[list[_DriveGroup], dict[str, Any]]:
    """Keep possession and score in source order, then reframe kicks before filling end states."""
    home_id, away_id = contest.home_id, contest.away_id
    id_by_team = {_norm(contest.home_name): home_id, _norm(contest.away_name): away_id}
    name_by_id = {home_id: contest.home_name, away_id: contest.away_name}

    clocks = _projection_clocks(rows, drive_titles, notes)
    emitted: list[dict[str, Any]] = []
    drives: list[_DriveGroup] = []
    last_touchdown: int | None = None
    last_team: str | None = None
    last_home_score, last_away_score = 0, 0
    carried = 0
    for index, row in enumerate(rows):
        label = row.get("play_type") or "Unknown"
        pos = id_by_team.get(_norm(row.get("pos_team")))
        if pos is None:
            # a drive title the linescore spells differently, or a row the page left unattributed:
            # carry the previous row's possession rather than emitting a null, which the processor
            # forward-fills anyway -- but on the way nulls start.yardLine and floats the column.
            pos = last_team
            carried += 1
        last_team = pos or last_team
        pos_is_home = pos == home_id
        pos_score, def_score = row.get("pos_team_score"), row.get("def_pos_team_score")
        home_score = pos_score if pos_is_home else def_score
        away_score = def_score if pos_is_home else pos_score
        home_score = last_home_score if home_score is None else int(home_score)
        away_score = last_away_score if away_score is None else int(away_score)

        if label in _TRY_TYPES:
            # ESPN folds the try into its touchdown: same play id, one text, one score step. The
            # try is NOT always the row right after the touchdown -- a timeout, a penalty on the
            # try or a replay review sits between them -- so this anchors on the newest touchdown
            # rather than on ``emitted[-1]``, which would hang ``pointAfterAttempt`` off a Timeout
            # row and leave the touchdown stepping the scoreboard by 6.
            if last_touchdown is None:
                notes.append(f"{label} with no touchdown to fold into (play {len(emitted) + 1})")
                continue
            _fold_try(row, emitted, last_touchdown, home_score, away_score)
            last_home_score, last_away_score = home_score, away_score
            continue

        last_home_score, last_away_score = home_score, away_score
        play = _play_record(contest, row, len(emitted) + 1, label, clocks[index], pos, home_score, away_score)
        emitted.append(play)
        if participants is not None:
            participants.extend(_participant_rows(row, int(contest.event_id), play["id"]))
        if play["_touchdown"]:
            last_touchdown = len(emitted) - 1
        _group_play(drives, row, play, (name_by_id.get(pos) if pos else None) or row.get("pos_team"), page_yards)
    if carried:
        notes.append(f"{carried} plays name a team the linescore does not: possession carried from the preceding play")
    reframed = _kickoff_frame(emitted, home_id, away_id)
    if reframed:
        notes.append(f"{reframed} kickoff rows were re-framed onto the kicking team (ESPN's convention)")
    _fill_end_state(emitted, home_id, away_id)
    return drives, emitted[-1] if emitted else {}


def _drive_sections(event_id: str, drives: list[_DriveGroup], final: bool, notes: list[str]) -> dict[str, Any]:
    previous = [_drive(event_id, i, meta, plays) for i, (meta, plays) in enumerate(drives, start=1) if plays]
    current: dict[str, Any] | None = None
    if previous and not final:
        # a truncated page's last drive is still open: it becomes ``drives.current`` so Game on
        # Paper renders it as the current drive and the processor still sees its plays. It has not
        # ended, so it states no outcome, whatever the page's drive title says.
        current = previous.pop()
        current["result"] = current["shortDisplayResult"] = current["displayResult"] = "In Progress"
        current["isScore"] = False
        notes.append("the page does not reach the end of the game: the open drive was moved to drives.current")
    return {"previous": previous, **({"current": current} if current else {})}


def _contest_summary(
    contest: _Contest,
    idmap_row: Mapping[str, Any],
    sections: dict[str, Any],
    full_names: Mapping[str, str | None],
    last_play: Mapping[str, Any],
    venue: Mapping[str, Any],
    final: bool,
    odds: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Project the last known clock and score into the response header."""
    event_id, home_id, away_id = contest.event_id, contest.home_id, contest.away_id
    home_name, away_name = contest.home_name, contest.away_name
    season = idmap_row.get("season")
    period = (last_play.get("period") or {}).get("number")
    clock = (last_play.get("clock") or {}).get("displayValue") or "0:00"
    home_score = int(last_play.get("homeScore") or 0)
    away_score = int(last_play.get("awayScore") or 0)
    return {
        "boxscore": {"teams": [], "players": []},
        "format": {"regulation": {"periods": 4}},
        "gameInfo": {"venue": {"fullName": venue.get("venue")}, "attendance": venue.get("attendance")},
        "drives": sections,
        "leaders": [],
        "broadcasts": [],
        "predictor": {},
        "pickcenter": _pickcenter(odds),
        "againstTheSpread": [],
        "odds": [],
        "winprobability": [],
        "header": _header(
            event_id,
            int(season) if season is not None else None,
            idmap_row.get("week"),
            home_id,
            away_id,
            home_name,
            away_name,
            full_names,
            home_score,
            away_score,
            final,
            period,
            clock,
            venue.get("game_date"),
        ),
        "scoringPlays": [],
        "videos": [],
        "standings": {},
    }


def _ncaa_to_espn_summary(
    bundle: Mapping[str, Any],
    idmap_row: Mapping[str, Any],
    *,
    odds: Mapping[str, Any] | None = None,
    team_ids: Mapping[str, str] | None = None,
    participants: list[dict[str, Any]] | None = None,
) -> tuple[dict[str, Any], list[str]]:
    """Project one stats.ncaa.org contest (final or truncated) onto an ESPN-summary-shaped dict.

    Args:
        bundle: the contest's ``play_by_play`` / ``box_score`` / ``drives`` HTML pages (an archive
            payload, or :func:`...fetch._fetch_bundle`'s live equivalent).
        idmap_row: the game's id-map row
            (:data:`sportsdataverse.football.sources.idmap.GAME_SCHEMA`). ``espn_event_id`` is
            required; ``home_espn_team_id`` / ``away_espn_team_id`` are used when present and
            otherwise come from ``team_ids``. ``CFBPlayProcess`` casts ``team.id`` to ``int`` and
            uses it for logos, possession and the box score, so they must be ESPN's.
        odds: ``{gameSpread, overUnder, homeFavorite, gameSpreadAvailable, overUnderAvailable}`` (a stored closing
            line) -- NCAA states no odds of its own.
        team_ids: ``{"home"/"away": espn_team_id}`` resolved from the vendored crosswalk or
            ESPN's schedule, used for whichever side the id-map row does not carry.
        participants: a list to collect the long participant rows into (one per named actor
            and role, keyed by the play id assigned here, ids null); :func:`_participants_frame`
            pivots it into the ``participants=`` frame. ``None`` collects nothing.

    Returns:
        ``(summary, notes)``.

        | item | type | description |
        |---|---|---|
        | summary | dict | An ESPN-summary-shaped payload: `header`, `drives.previous` (+ `drives.current` on a truncated page), `gameInfo`, `pickcenter` and empty `boxscore` / passthrough arrays. Feed it to `espn_cfb_pbp(summary=)`. |
        | notes | list[str] | Adapter-side degradations worth surfacing in provenance, all six of them: rows the page states no clock for (an EP/WP input, carried from the drive's stated start clock), synthesized overtime rows, a try with no touchdown to fold into, rows whose possession was carried forward, kickoff rows re-framed onto the kicking team, and the open drive synthesized for a truncated page. |

    Raises:
        KeyError: ``idmap_row`` states no ``espn_event_id``.
        ValueError: the bundle carries no play-by-play, or the ESPN team ids for both sides
            could not be resolved (possession could not be attributed to either club).

    Example:
        Adapt an archive payload and process it::

            import gzip, json
            from sportsdataverse.cfb import CFBPlayProcess
            from sportsdataverse.cfb.ncaa_pbp.to_espn_summary import _ncaa_to_espn_summary

            with gzip.open("mfb/raw/2026/6400689.json.gz", "rt") as fh:
                bundle = json.load(fh)
            row = {"espn_event_id": "401752665", "season": 2025,
                   "home_espn_team_id": "52", "away_espn_team_id": "333"}
            summary, notes = _ncaa_to_espn_summary(bundle, row)
            proc = CFBPlayProcess(gameId=401752665, join_participants=False)
            proc.espn_cfb_pbp(summary=summary)
            result = proc.run_processing_pipeline()
    """
    event_id = _id_text(idmap_row["espn_event_id"])
    season = idmap_row.get("season")
    cfbfastr, pbp, linescore, drive_titles = _parse_bundle(bundle, int(season) if season is not None else None)
    if not cfbfastr.height:
        raise ValueError("bundle carries no play-by-play")

    home_name, away_name = _sides(cfbfastr, linescore)
    resolved = dict(team_ids or {})
    home_id = _id_text(idmap_row.get("home_espn_team_id")) or _id_text(resolved.get("home")) or None
    away_id = _id_text(idmap_row.get("away_espn_team_id")) or _id_text(resolved.get("away")) or None
    if not home_id or not away_id or home_id == away_id:
        # A null team id must not reach the frame: the processor forward-fills possession and
        # floats the whole column, and with both sides equal every play is credited to one club
        # -- silently, since the contract's all-null test only fires at a null rate of 1.0.
        raise ValueError("no ESPN team ids for both sides: possession cannot be attributed")

    notes: list[str] = []
    page_yards = _page_drive_yards(bundle)
    final = _is_final(pbp)
    # "{school} {mascot}" off the page's own team links, matched to the linescore's school name
    full_names = {
        side: next(
            (label for label in _ncaa_team_ids(bundle.get("play_by_play") or "") if name and label.startswith(name)),
            name,
        )
        for side, name in (("home", home_name), ("away", away_name))
    }
    contest = _Contest(event_id, home_id, away_id, home_name, away_name)
    drives, last_play = _project_plays(contest, cfbfastr.to_dicts(), drive_titles, page_yards, notes, participants)
    sections = _drive_sections(event_id, drives, final, notes)
    venue = linescore.row(0, named=True) if linescore.height else {}
    return _contest_summary(contest, idmap_row, sections, full_names, last_play, venue, final, odds), notes


def _resolve_bundle(espn_id: int, contest_id: str | None, row: Mapping[str, Any]) -> tuple[dict[str, Any], str]:
    """Try the local archive and its deployed copy before the opt-in live fetch."""
    from sportsdataverse.cfb.ncaa_pbp.fetch import _api_bundle, _archive_bundle, _fetch_bundle
    from sportsdataverse.football.sources.dispatch import SourceUnavailable

    if not contest_id:
        raise SourceUnavailable(f"cfb {espn_id}: no ncaa_game_id (stats.ncaa.org contest id) in the id map")
    season = int(season_value) if (season_value := row.get("season")) is not None else None
    bundle = _archive_bundle(contest_id, season=season)
    if bundle is not None:
        return bundle, "archive"
    bundle = _api_bundle(contest_id, season=season)
    if bundle is not None:
        return bundle, "data_api"
    try:
        return _fetch_bundle(contest_id), "live"
    except Exception as exc:  # network / browser / proxy -> the next source
        raise SourceUnavailable(
            f"cfb {espn_id}: stats.ncaa.org contest {contest_id} is in neither the local archive "
            f"nor the Data API, and the live fetch failed: {type(exc).__name__}: {exc}"
        ) from exc


def _ncaa_adapter(league: str, espn_id: int, ctx: Any) -> Any:
    """Dispatch adapter for ``source="ncaa"`` (CFB). Registered in :mod:`...sources.dispatch`.

    Raises:
        SourceUnavailable: every hand-over, and there are seven -- the contest id cannot be
            resolved without inventing one; no leg of archive -> Data API -> live produces a
            bundle (the live path is opt-in, see :data:`...fetch.LIVE_FETCH_ENV`); the payload is
            not a bundle-shaped mapping; the bundle carries no play-by-play markup at all -- the
            shape stats.ncaa.org answers HTTP 200 with for a game it does not hold, including
            every FBS game outside the FBS/FCS divisions it sweeps; no ESPN team id resolves for
            both clubs; the projection rejects the bundle (:class:`ValueError`, re-wrapped); and
            the served drive chart carries no plays across **both** groupings.
    """
    from sportsdataverse.cfb.ncaa_pbp.fetch import _resolve_contest_id
    from sportsdataverse.football.sources.dispatch import AdaptedGame, SourceUnavailable
    from sportsdataverse.football.sources.idmap import _odds_override_from_row

    row = dict(ctx.idmap_row or {})
    row.setdefault("espn_event_id", str(espn_id))
    bundle = ctx.payload
    contest_id, resolved_by = _resolve_contest_id(ctx.idmap_row)
    if bundle is None:
        bundle, source = _resolve_bundle(espn_id, contest_id, row)
    else:
        source = "payload"
    if not isinstance(bundle, Mapping):
        raise SourceUnavailable(f"cfb {espn_id}: ncaa payload is a {type(bundle).__name__}, not a contest bundle")
    if not _has_plays(bundle):
        # checked BEFORE the id-map fields: "NCAA does not carry this game" is a fact about the
        # source and is true whatever the row holds, and it is the message the fall-through log
        # should carry.
        raise SourceUnavailable(
            f"cfb {espn_id}: stats.ncaa.org contest {contest_id or bundle.get('contest_id')} carries no play-by-play"
        )

    team_ids: dict[str, str] = {}
    # ids through _id_text first: a NaN id is truthy and pandas.NA raises on truthiness
    if not (_id_text(row.get("home_espn_team_id")) and _id_text(row.get("away_espn_team_id"))):
        from sportsdataverse.cfb.cfb_ncaa_box import parse_cfb_ncaa_linescore

        # The completeness test is PER SIDE and spans both sources, because that is how
        # ``_ncaa_to_espn_summary`` resolves them: the id-map row first, then this fallback.
        # Counting ``team_ids`` alone refused a game whose id map carried one club and whose
        # crosswalk carried the other -- a servable game, handed on for nothing.
        def _unresolved() -> set:
            return {
                side
                for side in ("home", "away")
                if not (_id_text(row.get(f"{side}_espn_team_id")) or team_ids.get(side))
            }

        linescore = parse_cfb_ncaa_linescore(bundle.get("box_score") or "")
        sides = {r["team"]: r["home_away"] for r in linescore.to_dicts() if r.get("team")}
        team_ids = _espn_team_ids_from_bundle(bundle.get("play_by_play") or "", sides)
        if ctx.payload is None and _unresolved():
            # last leg, and network-bound: ESPN's own schedule for the game's date. Skipped on the
            # injected-payload path, which is what keeps an offline replay offline.
            from sportsdataverse.cfb.ncaa_pbp.fetch import _espn_team_ids_from_schedule

            date = linescore.row(0, named=True).get("game_date") if linescore.height else None
            team_ids = {**_espn_team_ids_from_schedule(espn_id, date), **team_ids}
        if _unresolved():
            raise SourceUnavailable(f"cfb {espn_id}: no ESPN team id for both clubs (id map, crosswalk, schedule)")
        resolved_by = f"{resolved_by}+crosswalk" if resolved_by != "unresolved" else "crosswalk"

    odds = ctx.odds_override or _odds_override_from_row(ctx.idmap_row)
    participant_rows: list[dict[str, Any]] = []
    try:
        summary, notes = _ncaa_to_espn_summary(bundle, row, odds=odds, team_ids=team_ids, participants=participant_rows)
    except ValueError as exc:
        raise SourceUnavailable(f"cfb {espn_id}: {exc}") from exc
    served = summary["drives"]["previous"] + [d for d in (summary["drives"].get("current"),) if d]
    if not any(d.get("plays") for d in served):
        # checked over BOTH groupings, since a truncated page's only drive is the open one, which
        # lives under ``current``; the contract would otherwise fail on ``drives[].plays[]``.
        raise SourceUnavailable(f"cfb {espn_id}: ncaa drive chart carries no plays")
    return AdaptedGame(
        summary=summary,
        # the caller's frame (ESPN athlete-id space) wins; otherwise the page's own names
        participants=ctx.participants if ctx.participants is not None else _participants_frame(participant_rows),
        odds_override=ctx.odds_override,
        native_ids={
            "espn_event_id": str(espn_id),
            "ncaa_contest_id": contest_id or bundle.get("contest_id"),
            "ncaa_id_resolved_by": resolved_by,
            "ncaa_bundle_source": source,  # "payload" | "archive" | "data_api" | "live"
            "ncaa_captured_at": bundle.get("captured_at"),
        },
        notes=notes,
    )


def _register_ncaa() -> None:
    """Register :func:`_ncaa_adapter` with the dispatcher (called on import)."""
    from sportsdataverse.football.sources.dispatch import _register

    _register("cfb", "ncaa")(_ncaa_adapter)


_register_ncaa()
