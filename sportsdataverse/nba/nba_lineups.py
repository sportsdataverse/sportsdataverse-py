"""On-court lineup reconstruction for the v3 pbp engine.

Provides utilities consumed by the Phase 1 lineup engine:

- :func:`boxscore_home_away` — extract home/away team ids from a
  ``boxScoreTraditional`` payload.
- :func:`parse_rotation_resultsets` — convert raw ``nba_stats_gamerotation``
  resultSets JSON into a ``{"HomeTeam": [...], "AwayTeam": [...]}`` dict.
- :func:`players_on_court_from_rotation` — pure rotation-based on-court
  reconstruction (no network calls) from a pre-parsed rotation dict.
- :func:`players_on_court_from_pbp` — pure gamerotation-*free* on-court
  reconstruction from boxscore starters + play-by-play substitutions only.
- :func:`players_on_court` — public entry point; delegates to
  :func:`players_on_court_from_rotation`.

Two independent producers reconstruct the same ``LINEUPS_SCHEMA`` frame:

- The **rotation** producer (:func:`players_on_court_from_rotation`) uses the
  ``nba_gamerotation`` endpoint (per-player stints keyed on ``PERSON_ID``).
- The **pbp** producer (:func:`players_on_court_from_pbp`) needs no rotation
  feed — it seeds each team's 5 and updates them from the play-by-play itself
  (see the pbp-producer algorithm note below).  It agrees with the rotation
  producer on ≈0.97 of fully-covered actions across the fixture games, and is
  validated against it by the ``test_pbp_agrees_with_rotation`` meta-oracle.

pbp-producer algorithm (per-period first-appearance seeding)
------------------------------------------------------------
The NBA play-by-play stream emits **no** substitution events at period starts,
so a period-ending lineup cannot simply be carried into the next period.  The
pbp producer therefore processes periods in ascending order and RE-SEEDS each
one from the play-by-play:

- **Period 1**: seed both teams from the boxscore starters
  (:func:`_starters_from_boxscore_v3`).
- **Each later period P**: re-seed via :func:`_period_starters` — a player who
  appears in an event (or is subbed *out*) before ever being subbed *in* that
  period must have been on court at the period start.  The prior period's
  ending lineup is used only as a carry-forward fallback for a silent starter.

Within a period the running 5-slot lists are updated on each row: a
substitution's own action row snapshots the PRE-sub lineup (the swap takes
effect on the next action), and a *contiguous run* of substitutions sharing one
game-clock tick is applied together so mid-run rows see the settled lineup —
both conventions match the boundary-based rotation producer.  Same-family
teammates in ``SUB: X FOR Y`` strings are disambiguated by the first-initial
keys :func:`_boxscore_name_map` registers (e.g. ``"t. antetokounmpo"``).

Algorithm (hoopR port)
----------------------
The rotation-based reconstruction is a faithful port of hoopR's
``.players_on_court_v3()`` (R/nba_stats_pbp.R lines 857-1041).

For each team, ``nba_gamerotation`` provides stint rows with
``IN_TIME_REAL`` / ``OUT_TIME_REAL`` as tenths-of-second elapsed from
game start.  Each PBP row's elapsed time is computed from its period and
``seconds_remaining`` clock with the game's OWN regulation shape (league and
era, from the game id -- :func:`_regulation_clock`): NBA four 12-minute
quarters; WNBA four 10-minute quarters from 2006 and two 20-minute halves
before; 5-minute overtimes everywhere.  For ``P`` regulation periods of ``L``
seconds:

  regulation:  elapsed = ((period - 1) * L + (L - seconds_remaining)) * 10
  OT:          elapsed = (P * L + (period - P - 1) * 300 + (300 - seconds_remaining)) * 10

Hard-coding the NBA's 720 s quarters for a WNBA game shifts every event 120 s
per period later than the rotation clock (480 s by the fourth quarter), so the
lineups land on the wrong stints -- a WNBA player who checked in with 8 s left
was credited with the last eight minutes.

``_resolve_team_oncourt`` maps elapsed times to a sorted 5-player lineup
using a boundary-interval approach (equivalent to R's ``findInterval``):

1. Collect unique in/out time boundaries and compute midpoints.
2. For each interval, the active players are those whose stint spans the
   midpoint (``in_time <= mid`` and ``out_time > mid``).
3. A final "game-end" row covers ``t == max_boundary``.
4. For each PBP event, the interval index is determined by boundary
   disambiguation (see Boundary disambiguation below).

Boundary disambiguation
-----------------------
When a PBP event's elapsed time exactly coincides with a rotation boundary,
we need to decide whether the event sees the lineup *before* or *after* the
rotation change.  Two heuristics resolve this:

- **Period-start**: an event with ``seconds_remaining`` at or above the
  regulation period length (720 NBA) or ``>= 300`` (OT) is at the very start of a period — it sees the new
  lineup set after the period-transition substitutions.  POST-boundary
  (``side='right'``) is correct here.

- **Team-separated substitution ordering**: for each team, we track the
  earliest substitution, in the frame's own event order (a complete, unique
  integer ``order_index``, else row position), recorded at each elapsed time in the PBP.  If a same-team
  substitution at time T comes before the current event, the rotation boundary
  at T was created by that substitution *before* this event — POST-sub
  (``side='right'``).  If no same-team sub preceded this event at T, the event
  sees the PRE-boundary lineup (``side='left'``).  Typing order
  (``action_number``) is not used: it is not the event order when the frame is
  sorted by the provider's placement.

  Home and away sub maps are kept *separate* so that a substitution by the
  away team at time T does not influence the boundary resolution for a home
  team event at the same T.

- **A player with rows still to come**: one exception to POST-sub. A player whose
  own sub at T is still to come, and who has a non-sub row of his own still to come
  at T, stays on court in place of his substitute for every row until his last such
  row (his substitute is named in his ``SUB: X FOR Y`` row and matched to the
  rotation by last name, the exact name before a suffix-stripped one). So a shooter
  is not replaced before his last free throw, nor a fouler before his foul, even
  when a teammate's sub at the same clock comes first. Rows after his last own row
  follow the team's first sub, as a substitute at a free-throw tick enters before
  the trip's last shot.
"""

from __future__ import annotations

import logging
import re
import unicodedata
from collections.abc import Callable, Sequence
from collections.abc import Iterable as _Iterable

import numpy as np
import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse._basketball_untimed_overtime import untimed_periods
from sportsdataverse.nba.nba_pbp_constants import LINEUPS_SCHEMA

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Period-range boxscoretraditionalv3 params (quarter-box grounding, Task 1)
# ---------------------------------------------------------------------------

#: RangeType for period-opening on-court range-boxscores. Verified 2026-07 by
#: reading pbpstats' own ``StartOfPeriod._get_period_boxscore_request_params``
#: ("rt2_start_window" mode) and by a live capture against 3 real games
#: (``0022300001``, ``0022200001``, ``0022100001``): ``RangeType=2`` with a
#: window opening at the period's elapsed-time tick reproduces the boxscore
#: starters exactly for period 1 on every fixture game.
_QUARTER_BOX_RANGE_TYPE: str = "2"

#: Window width (tenths of a second) added to a period's opening elapsed tick
#: to form ``EndRange``. Matches pbpstats' own convention exactly
#: (``EndRange = period_start_tenths + 10``, i.e. a 1-second opening window).
_QUARTER_BOX_WINDOW_WIDTH_TENTHS: int = 10


def _period_start_range(period: int) -> tuple[str, str]:
    """(StartRange, EndRange) tenths-of-a-second window at a period's opening tick.

    Verified against a real ``boxscoretraditionalv3`` capture (Task 1, 3 fixture
    games): this window's candidate roster equals the boxscore starters exactly
    for **period 1** on every fixture game. For periods 2+, the raw candidate
    list can exceed 5 players per team when a substitution happens at (or
    essentially at) the period-opening tick -- the endpoint has no built-in way
    to disambiguate "about to sub out" from "about to sub in" at an exact
    boundary tie. pbpstats resolves this with a secondary substitution-order
    narrowing pass (and a ``RangeType=1`` fallback); this function only pins
    the verified request window -- narrowing is a downstream (Task 2) concern.

    Args:
        period: 1-indexed period number (5+ = overtime, 5 minutes each).

    Returns:
        ``(start_range, end_range)`` as decimal strings, in tenths of a second
        elapsed since game start.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_lineups import _period_start_range
            start, end = _period_start_range(1)
            print(start, end)  # "0" "10"
    """
    elapsed_s = (period - 1) * 720 if period <= 4 else 2880 + (period - 5) * 300
    t = elapsed_s * 10
    return str(t), str(t + _QUARTER_BOX_WINDOW_WIDTH_TENTHS)


#: Zero-duration ``minutes`` sentinels observed in ``boxscoretraditionalv3``
#: player ``statistics`` (real capture, Task 1 Step 3): the plain ``"MM:SS"``
#: forms actually emitted (``None``/``""`` for DNP, ``"0:00"``/``"00:00"`` for
#: zero recorded time). The ISO-8601 ``PT..M..S`` forms are included
#: defensively for parity with :func:`_parse_box_minutes`-style parsers
#: elsewhere in this module family, even though this endpoint has not been
#: observed to emit them.
_MINUTES_ZERO = {None, "", "0:00", "00:00", "PT00M00.00S", "PT00M00S"}


def _period_rosters(bt: dict, sides: tuple[int, int] | None = None) -> dict[int, list[dict]]:
    """Keep each available side only when its declared team IDs agree."""
    rosters: dict[int, list[dict]] = {}
    for index, side in enumerate(("homeTeam", "awayTeam")):
        team = bt.get(side)
        if not team:
            continue
        ids = (team.get("teamId"), bt.get(side + "Id"))
        # The WNBA store probes these readers and drops malformed periods
        # on conversion errors. Do not swallow corrupt non-numeric IDs.
        present = {int(tid) for tid in ids if tid is not None}
        if len(present) != 1:
            continue
        tid = present.pop()
        if tid in rosters and sides is None:
            # Two sides claim the same ID and no full-game IDs can disambiguate it.
            return {}
        if tid > 0 and (sides is None or tid == sides[index]):
            rosters[tid] = team.get("players") or []
    return rosters


def _period_box_oncourt(period_box_payload: dict, sides: tuple[int, int] | None = None) -> dict[int, list[int]]:
    """team_id -> on-court person_ids from one period's range-boxscore.

    A player showing the **zero-minutes sentinel** in the period-opening
    ``_period_start_range`` window (a fixed 1-second range, see
    :func:`_period_start_range`) is the on-court-at-period-start signal —
    narrowing raw candidate lists that can run up to 9 per team (Task 1
    finding) down toward the true on-court 5.

    This polarity is the **opposite** of the naive reading of pbpstats'
    period-starter boxscore fallback (``StartOfPeriod
    ._get_starters_from_boxscore_request``, ``pbpstats/resources/enhanced_pbp
    /start_of_period.py``), which sorts a *dynamic*, several-seconds-wide
    range by *highest* recorded seconds. It was deliberately re-derived
    empirically against this project's own fixed 1-second window rather than
    assumed, because a real capture shows **two distinct data regimes**
    across the fixtures — not a single boundary-tie artifact:

    - **Quiet periods** (no substitution at the period-opening tick — every
      fixture's period 1, plus several later periods on quieter fixtures):
      the range-box candidate list is exactly the 5 on-court players per
      team, and *every one of them* reads the zero-minutes sentinel (the
      1-second window is too narrow for the endpoint to accrue a non-zero
      ``"MM:SS"`` reading for anyone who was already on court). The
      zero-filter here is exact — narrowing to precisely 5 reproduces the
      true period-start lineup with no ambiguity.
    - **Real-rotation periods** (a substitution lands at, or essentially at,
      the period-opening tick): the raw candidate list balloons past 5 (up
      to 9 observed) and splits into a **mixed** zero/non-zero pattern — some
      candidates read the zero sentinel, others read a small non-zero value
      (``"0:01"``, ``"0:09"``, etc.) depending on how much of the 1-second
      window each candidate's stint overlapped. Empirically (see
      ``tests/nba/test_nba_lineups.py::test_quarter_box_agreement_floors``
      for the per-fixture counts) this split does **not** cleanly separate
      the true on-court five from the players who just left or are about to
      enter — the zero-reading group in these periods is smaller than 5
      (as few as 0 observed). The zero-filter therefore *undercounts* rather
      than misidentifying: it never produces a wrong set of exactly 5, it
      just fails to reach 5 at all.
    - Because this filter can only ever *positively confirm* players via the
      zero-sentinel signal — never invent a false positive from an unrelated
      bench player (who never appears in the raw candidate list at all) —
      the caller's ``len(...) == 5`` gate is what makes this safe across both
      regimes: a quiet period clears the gate with the correct 5, and a
      real-rotation period reliably undercounts below 5 and the caller
      correctly falls back to pbp seeding instead of trusting a partial or
      ambiguous set.

    **WNBA quarters (2006 on) work the other way round.** The corrected window
    lists exactly the five on court, with small non-zero minutes, so every
    listed player counts. An overtime window can also list players from the end
    of the fourth quarter: more than five, which the caller rejects. A payload
    captured before the windows were corrected lists another moment and gives
    no one (:func:`~sportsdataverse.scrape.stats.periods.window_is_corrected`).
    The first half of the two-halves era keeps the zero-minutes rule.

    Args:
        sides: Expected home and away team IDs from the game, if known.
        period_box_payload: One period's raw range-boxscore payload (the same
            ``boxscoretraditionalv3`` shape as :func:`_starters_from_boxscore_v3`,
            captured at the window from :func:`_period_start_range`).

    Returns:
        ``{team_id: [person_id, ...]}``. A team can have 0, 5, or more than 5
        entries depending on how many candidates cleared the zero-sentinel
        filter — callers must check ``len(...) == 5`` before trusting the
        result as an exact seed. Empty dict on malformed/empty input (never
        raises).

    Example:
        Quick start::

            import json, pathlib
            from sportsdataverse.nba.nba_lineups import _period_box_oncourt
            periods = json.loads(pathlib.Path("boxv3_periods.json").read_text())
            on_court = _period_box_oncourt(periods["2"])
            print({tid: len(ids) for tid, ids in on_court.items()})
    """
    from sportsdataverse.scrape.stats.periods import window_is_corrected

    bt = (period_box_payload or {}).get("boxScoreTraditional") or {}
    game_id = str(bt.get("gameId") or "")
    wnba_quarters = game_id.startswith("10") and _regulation_clock(game_id)[0] == 4
    trusted = not wnba_quarters or window_is_corrected(period_box_payload, "10")
    out: dict[int, list[int]] = {}
    for tid, players in _period_rosters(bt, sides).items():
        out[tid] = [
            int(p["personId"])
            for p in players
            if trusted and (wnba_quarters or (p.get("statistics") or {}).get("minutes") in _MINUTES_ZERO)
        ]
    return out


# ---------------------------------------------------------------------------
# Network fetchers (module-level so tests can monkeypatch them)
# ---------------------------------------------------------------------------


def _fetch_pbp(game_id: str, league_id: str = "00") -> dict:
    """Fetch raw play-by-play v3 payload from stats.nba.com.

    Args:
        game_id: Ten-character NBA game identifier.
        league_id: League identifier (accepted for API symmetry; not forwarded
            to ``nba_stats_playbyplayv3`` which does not expose it).

    Returns:
        Raw ``dict`` from ``nba_stats_playbyplayv3``.
    """
    from sportsdataverse.nba.nba_stats import nba_stats_playbyplayv3

    payload: dict = nba_stats_playbyplayv3(game_id=game_id, return_parsed=False)
    return payload


def _fetch_rotation(game_id: str, league_id: str = "00") -> dict:
    """Fetch raw gamerotation payload from stats.nba.com.

    Args:
        game_id: Ten-character NBA game identifier.
        league_id: League identifier (default ``"00"`` for NBA).

    Returns:
        Raw ``dict`` from ``nba_stats_gamerotation``.
    """
    from sportsdataverse.nba.nba_stats import nba_stats_gamerotation

    payload: dict = nba_stats_gamerotation(game_id=game_id, league_id=league_id, return_parsed=False)
    return payload


def _fetch_box(game_id: str, league_id: str = "00") -> dict:
    """Fetch raw boxscore traditional v3 payload from stats.nba.com.

    Args:
        game_id: Ten-character NBA game identifier.
        league_id: League identifier (accepted for API symmetry; not forwarded
            to ``nba_stats_boxscoretraditionalv3`` which does not expose it).

    Returns:
        Raw ``dict`` from ``nba_stats_boxscoretraditionalv3``.
    """
    from sportsdataverse.nba.nba_stats import nba_stats_boxscoretraditionalv3

    payload: dict = nba_stats_boxscoretraditionalv3(game_id=game_id, return_parsed=False)
    return payload


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _bt(box: dict) -> dict:
    """Return the ``boxScoreTraditional`` sub-dict, or empty dict if absent."""
    return (box or {}).get("boxScoreTraditional") or {}


def _played(stats: dict) -> bool:
    """Return True when *stats* contains non-zero recorded playing time.

    The ``minutes`` field in ``boxscoretraditionalv3`` is a ``"MM:SS"``
    string (e.g. ``"34:12"``).  A DNP player has ``""`` or ``None``.
    A player who entered but recorded no clock time has ``"0:00"``.

    Args:
        stats: The ``statistics`` sub-dict from a player entry, or ``{}``.

    Returns:
        ``True`` when the player recorded positive minutes; ``False``
        for DNP (empty string, ``None``) or zero-duration (``"0:00"``).
    """
    mins = (stats or {}).get("minutes") or ""
    if not mins:
        return False
    # Parse "MM:SS"; treat "0:00" and "00:00" as not played
    parts = mins.split(":")
    try:
        total_seconds = int(parts[0]) * 60 + int(parts[1]) if len(parts) == 2 else 0
    except (ValueError, IndexError):
        return False
    return total_seconds > 0


def _starters_from_boxscore_v3(raw_box: dict) -> dict[int, list[int]]:
    """Extract each team's 5 starters from a boxscoretraditionalv3 payload.

    A player is a starter when its ``position`` field is non-empty.  If a
    side yields != 5 positional starters, pad from remaining players who
    recorded playing time (``minutes`` > ``"0:00"`` in their ``statistics``)
    until 5.  Did-not-play players (empty or zero ``minutes``) are excluded
    from the pad pool.

    Args:
        raw_box: Raw dict from ``nba_stats_boxscoretraditionalv3``.

    Returns:
        ``{team_id: [person_id, ...]}`` (5 ids per team). Empty dict on
        malformed/empty input (never raises).

    Example:
        Quick start::

            import json, pathlib
            from sportsdataverse.nba.nba_lineups import _starters_from_boxscore_v3
            box = json.loads(pathlib.Path("boxscoretraditionalv3.json").read_text())
            print(_starters_from_boxscore_v3(box))
    """
    bt = (raw_box or {}).get("boxScoreTraditional") or {}
    out: dict[int, list[int]] = {}
    for side in ("homeTeam", "awayTeam"):
        team = bt.get(side) or {}
        tid = team.get("teamId")
        players = team.get("players") or []
        if not tid or not players:
            continue
        starters = [int(p["personId"]) for p in players if p.get("personId") and (p.get("position") or "").strip()]
        if len(starters) != 5:
            pool = [int(p["personId"]) for p in players if p.get("personId") and _played(p.get("statistics") or {})]
            starters = (starters + [p for p in pool if p not in starters])[:5]
        out[int(tid)] = starters
    return out


def _boxscore_name_map(raw_box: dict) -> dict[int, dict[str, list[int]]]:
    """Map each team's roster family-name -> [person_ids] (list handles collisions).

    In addition to the bare ``familyname_lower`` key, an ``"i. familyname"`` key
    (first-initial + family name) is registered for every player.  This is how
    the NBA pbp stream disambiguates same-family teammates in substitution
    strings — e.g. ``"SUB: T. Antetokounmpo FOR G. Antetokounmpo"`` — so
    :func:`_resolve_sub_in` can match the incoming name uniquely even when the
    bare family name collides.

    Args:
        raw_box: Raw dict from ``nba_stats_boxscoretraditionalv3``.

    Returns:
        ``{team_id: {familyname_lower: [person_id, ...],
        "i. familyname": [person_id]}}``.  Empty on malformed input (never raises).
    """
    bt = (raw_box or {}).get("boxScoreTraditional") or {}
    out: dict[int, dict[str, list[int]]] = {}
    for side in ("homeTeam", "awayTeam"):
        team = bt.get(side) or {}
        tid = team.get("teamId")
        if not tid:
            continue
        out[int(tid)] = _team_name_map(team.get("players") or [])
    return out


def _team_name_map(players: _Iterable[dict]) -> dict[str, list[int]]:
    """Index a single team's roster by surname and first initial."""
    m: dict[str, list[int]] = {}
    for p in players:
        pid = p.get("personId")
        fam = _fold_name(p.get("familyName"))
        if not (pid and fam):
            continue
        m.setdefault(fam, []).append(int(pid))
        first = _fold_name(p.get("firstName"))
        if first:
            m.setdefault(f"{first[0]}. {fam}", []).append(int(pid))
    return m


def _parse_sub_in_name(description: str) -> str | None:
    """Return the lowercased INCOMING family name from a ``SUB: X FOR Y`` string.

    Args:
        description: Play description string, e.g. ``"SUB: Vonleh FOR Horford"``.

    Returns:
        Lowercased family name of the incoming player, or ``None`` if the
        description is not a substitution string.
    """
    if not description:
        return None
    match = re.search(r"SUB:\s*(.+?)\s+FOR\s+", description, flags=re.IGNORECASE)
    if not match:
        return None
    return _fold_name(match.group(1))


#: Letters NFKD leaves whole, folded by hand so the box score's spelling meets the ASCII one.
_NAME_FOLD = str.maketrans(
    {"đ": "d", "ð": "d", "ø": "o", "ł": "l", "ß": "ss", "æ": "ae", "œ": "oe", chr(0x131): "i"}
)  # dotless i


def _fold_name(name: str | None) -> str:
    """Lower-case *name* and strip its accents: the key every substitution name is matched on.

    The box score and the pbp actor columns spell a name with its accents (``"Vučević"``,
    ``"Marković"``); the ``SUB: X FOR Y`` description writes it in ASCII (``"Vucevic"``). Keyed
    unfolded, the incoming player was never found, his slot was left empty, and the gap patch put
    the outgoing player back on the floor until he re-entered, when the side held him twice
    (0022500314 CHI, 0022600138 MIL).

    Args:
        name: A family name, ``"F. Family"`` form or ``SUB:`` name; ``None`` reads as empty.

    Returns:
        The folded name (``""`` for an empty one).
    """
    text = unicodedata.normalize("NFKD", (name or "").strip().lower())
    return "".join(ch for ch in text if not unicodedata.combining(ch)).translate(_NAME_FOLD)


def _shows_on_court(row: dict) -> bool:
    """Whether a non-substitution row proves its actor was on the floor.

    A technical foul (``action_type`` ``Foul`` with a ``Technical`` sub type, or ``T.FOUL`` /
    ``Technical`` in the description) and an ejection can be charged to a player on the bench, or
    to a coach. Counted as an appearance, a bench technical at a period's opening tick made the
    player a period starter, so his later ``SUB: X FOR Y`` entry put him in a second slot
    (0022500595 DET, Stewart, third quarter).

    Args:
        row: A pbp row dict carrying ``description`` and, when the frame has them,
            ``action_type`` / ``sub_type``.

    Returns:
        ``False`` for a technical foul or an ejection, else ``True``.
    """
    action = (row.get("action_type") or "").strip().lower()
    if action == "ejection":
        return False
    desc = (row.get("description") or "").upper()
    if action == "foul" or "FOUL" in desc:
        return (
            "technical" not in (row.get("sub_type") or "").lower() and "T.FOUL" not in desc and "TECHNICAL" not in desc
        )
    return True


#: ``(regulation periods, seconds per regulation period)`` -- the NBA shape, and
#: the fallback for an id whose league or season cannot be decoded.
_NBA_CLOCK: tuple[int, float] = (4, 720.0)

#: Summer League (``"15"``) plays four 10-minute quarters (NBA Summer League rules;
#: no capture of one is committed to verify against). Its overtime format is not
#: verified either, so overtime stays on the shared 5-minute rule.
_SUMMER_LEAGUE_CLOCK: tuple[int, float] = (4, 600.0)


def _regulation_clock(game_id: object, league_id: str | None = None) -> tuple[int, float]:
    """``(regulation periods, seconds per period)`` for a game's league and era.

    *league_id* wins when given; otherwise the league is read off the stats id
    prefix. WNBA (``"10"``) plays two 20-minute halves through 2005 and four
    10-minute quarters from 2006
    (:func:`sportsdataverse.scrape.stats.periods.regulation_shape`, the same
    table the ``-raw`` capture windows use; the season comes from the id, and a
    WNBA game whose id cannot be decoded gets the current quarters). Summer
    League (``"15"``) plays four 10-minute quarters. NBA (``"00"``) and G League
    (``"20"``) play four 12-minute quarters.
    """
    from sportsdataverse.scrape.stats.periods import regulation_shape, season_of

    gid = str(game_id or "").zfill(10)
    league = (
        str(league_id).zfill(2) if league_id is not None else (gid[:2] if gid[:2] in ("00", "10", "15", "20") else "00")
    )
    if league == "15":
        return _SUMMER_LEAGUE_CLOCK
    if league != "10":
        return _NBA_CLOCK
    if not gid.isdigit():
        return (4, 600.0)
    try:
        periods, secs = regulation_shape(season_of(gid, "10"), "10")
    except (KeyError, ValueError):
        return (4, 600.0)
    return periods, float(secs)


def _elapsed_time(period: int, seconds_remaining: float, clock: tuple[int, float] = _NBA_CLOCK) -> float:
    """Convert period + seconds_remaining to tenths-of-second elapsed from game start.

    Mirrors the formula ``gamerotation`` uses for ``IN_TIME_REAL`` and
    ``OUT_TIME_REAL``, for a game with ``clock = (P, L)`` (*P* regulation
    periods of *L* seconds, :func:`_regulation_clock`):

    - Regulation: ``((period-1)*L + (L-sr))*10`` -- NBA ``L = 720``
    - Overtime (5-minute periods): ``(P*L + (period-P-1)*300 + (300-sr))*10``

    The G League's 2:00 overtimes (2020-21 and 2021-22) take the same formula: its rotation
    writes them as the last two minutes of a 5-minute one (a substitution with 24.4 s left in
    the first overtime of 2022100419 is at 31556, not 29956).
    """
    n_periods, period_len = clock
    if period <= n_periods:
        return ((period - 1) * period_len + (period_len - seconds_remaining)) * 10.0
    return (n_periods * period_len + (period - n_periods - 1) * 300.0 + (300.0 - seconds_remaining)) * 10.0


def _is_period_start(period: int, seconds_remaining: float, clock: tuple[int, float] = _NBA_CLOCK) -> bool:
    """Return True if this clock value is at the very start of *period*.

    A regulation period is ``clock[1]`` seconds (720 NBA); an overtime is 300.
    An event whose ``seconds_remaining`` equals or exceeds the period length is
    at the start boundary and should see the POST-rotation lineup.
    """
    n_periods, period_len = clock
    return seconds_remaining >= (period_len if period <= n_periods else 300.0)


#: Team stints off ``5 x`` game length by more than this => malformed rotation.
_ROTATION_COVERAGE_TOLERANCE = 0.02


def _rotation_coverage_error(rotation: dict[str, list[dict]]) -> float:
    """Worst per-team relative gap between rotation stint time and five players' worth of game.

    Each team has exactly five players on court for the whole game, so each
    team's stints (``OUT_TIME_REAL - IN_TIME_REAL``) must sum to ``5 x`` the
    game's final ``OUT_TIME_REAL`` -- one end for both teams, so a team whose
    stints stop early (no overtime rows) or are missing entirely does not pass.
    A payload that overlaps stints (7-10 "on court" at once) or drops some is
    malformed; mapped faithfully it credits players with minutes they never
    played. Returns ``max |sum / (5 x end) - 1|`` over both teams (``1.0`` for
    a team with no stints), ``0.0`` when neither team has any, and ``inf`` when
    any stint has a negative or inverted clock (WNBA 2004-05 payloads carry
    ``IN_TIME_REAL = -2320`` and stop at 600 s).
    """
    teams = [
        rotation.get("HomeTeam") or rotation.get("homeTeam") or [],
        rotation.get("AwayTeam") or rotation.get("awayTeam") or [],
    ]
    spans = [
        [(float(s.get("IN_TIME_REAL") or 0.0), float(s.get("OUT_TIME_REAL") or 0.0)) for s in stints]
        for stints in teams
    ]
    if any(t_in < 0 or t_out < t_in for team in spans for t_in, t_out in team):
        return float("inf")
    end = max((t_out for team in spans for _, t_out in team), default=0.0)
    if end <= 0:
        return 0.0
    return max(abs(sum(t_out - t_in for t_in, t_out in team) / (5.0 * end) - 1.0) for team in spans)


def _build_sub_map(
    pbp_rows: list[dict],
    pbp_times: list[float],
    team_id: int,
) -> dict[float, list[tuple[int, int | None, str | None]]]:
    """Return ``elapsed -> [(order key, outgoing id, incoming name), ...]`` for *team_id* substitutions.

    Only rows where ``is_substitution is True`` and ``team_id`` matches are
    considered. Each list is sorted by the ``_order`` key (the row's place in the
    frame's event order), so its first entry is the earliest boundary-creating
    event for that team at that time. The outgoing id is the sub row's
    ``person_id`` and the incoming name comes from its ``SUB: X FOR Y`` description
    (:func:`_parse_sub_in_name`); either is ``None`` when the row lacks it.
    """
    sub_map: dict[float, list[tuple[int, int | None, str | None]]] = {}
    for row, elapsed in zip(pbp_rows, pbp_times, strict=True):
        if row.get("is_substitution") and row.get("team_id") == team_id:
            out_id = row.get("person_id")
            sub_map.setdefault(elapsed, []).append(
                (
                    int(row["_order"]),
                    int(out_id) if out_id else None,
                    _parse_sub_in_name(row.get("description") or ""),
                )
            )
    for subs in sub_map.values():
        subs.sort(key=lambda s: s[0])
    return sub_map


_NAME_SUFFIX = re.compile(r"\s+(?:jr|sr|ii|iii|iv|v)\.?$")


def _stint_name_map(stints: list[dict]) -> tuple[dict[str, set[int]], dict[str, set[int]]]:
    """Map folded ``PLAYER_LAST`` and ``"f. last"`` keys to the stints' person ids.

    Args:
        stints: Rotation stint dicts with ``PERSON_ID``, ``PLAYER_FIRST`` and ``PLAYER_LAST``.

    Returns:
        ``(exact, loose)``: *exact* keys the name as the rotation writes it; *loose* keys it
        with any suffix stripped. The rotation writes ``"Bullock Jr."`` where the ``SUB:``
        description may write ``"Bullock"`` (0021900505, 0022200410), but a team can hold both
        ``"Jackson Jr."`` and ``"Jackson"``, so the exact key is tried first.
    """
    exact: dict[str, set[int]] = {}
    loose: dict[str, set[int]] = {}
    for s in stints:
        full = _fold_name(s.get("PLAYER_LAST"))
        if not full:
            continue
        pid = int(s["PERSON_ID"])
        first = _fold_name(s.get("PLAYER_FIRST"))
        for names, last in ((exact, full), (loose, _NAME_SUFFIX.sub("", full))):
            names.setdefault(last, set()).add(pid)
            if first:
                names.setdefault(f"{first[0]}. {last}", set()).add(pid)
    return exact, loose


def _keep_actor_lineup(
    pre: list[int | None],
    post: list[int | None],
    actor: int,
    in_name: str | None,
    names: tuple[dict[str, set[int]], dict[str, set[int]]],
) -> list[int | None] | None:
    """The *post* lineup with *actor* kept on court in place of his own substitute.

    A player whose own sub at a tick is still to come, with an event of his own still to come
    at that tick, is on court until it: a shooter is never replaced before his last free throw,
    even when a teammate's sub at the same clock comes first (0022400832, 1021800054). His
    substitute is the one entrant (in *post* but not *pre*) that his sub's incoming *in_name*
    matches. Everyone else follows the team-wide rule, which matches the rule that a substitute
    at a free-throw tick enters before the trip's last shot.

    Args:
        pre: The lineup before the boundary.
        post: The lineup after it, possibly with an earlier actor already kept.
        actor: The outgoing player to keep.
        in_name: The folded incoming name from his ``SUB:`` row.
        names: ``(exact, loose)`` from :func:`_stint_name_map`.

    Returns:
        The kept lineup, sorted and padded to five, or ``None`` when *actor* is not leaving at
        this boundary or his substitute cannot be matched to exactly one entrant.
    """
    p, q = {x for x in pre if x is not None}, {x for x in post if x is not None}
    key, entrants = in_name or "", q - p
    # shortcut: a "Jackson" SUB row picks an entering "Jackson" over an entering "Jackson Jr.";
    # if the provider dropped the suffix there it names the wrong one. Seen on no game; revisit if it is.
    cand = names[0].get(key, set()) & entrants or names[1].get(_NAME_SUFFIX.sub("", key), set()) & entrants
    if actor not in p - q or len(cand) != 1:
        return None
    five = sorted((q - cand) | {actor})
    return [*five, *[None] * (5 - len(five))]


def _own_rows(
    pbp_rows: list[dict], pbp_times: list[float], sub_map: dict[float, list[tuple[int, int | None, str | None]]]
) -> dict[float, dict[int, list[int]]]:
    """``tick -> person id -> orders`` of that player's non-sub rows at each of the team's sub ticks."""
    own: dict[float, dict[int, list[int]]] = {}
    for row, elapsed in zip(pbp_rows, pbp_times, strict=True):
        pid = row.get("person_id")
        if pid and elapsed in sub_map and not row.get("is_substitution"):
            own.setdefault(elapsed, {}).setdefault(int(pid), []).append(int(row["_order"]))
    return own


def _brings_on(in_name: str | None, pid: int, names: tuple[dict[str, set[int]], dict[str, set[int]]]) -> bool:
    """Whether a ``SUB:`` row's incoming *in_name* names *pid* alone (an exact name first, then without a suffix)."""
    key = in_name or ""
    return (names[0].get(key) or names[1].get(_NAME_SUFFIX.sub("", key), set())) == {pid}


def _pending_subs(
    subs: list[tuple[int, int | None, str | None]],
    an: int,
    own: dict[int, list[int]],
    names: tuple[dict[str, set[int]], dict[str, set[int]]],
) -> list[tuple[int, int | None, str | None]]:
    """The subs at this tick whose outgoing player is still on court for the row at order *an*.

    The sub is his next one after the row, he has a non-sub row of his own from the row up to it, and
    he is on court at the row: his last sub at the tick up to and including the row, if any, brought
    him on rather than took him off. 0021600342 (4th 4:02) lists Payne out before Aldrich's free
    throws and again after them, with an ejection row of his own last; Payne is off for the free
    throws. A row of his after his own sub (a technical, an ejection) does not keep him.

    Args:
        subs: The tick's ``(order, outgoing id, incoming folded name)`` subs, in order.
        an: The order of the row being resolved.
        own: ``person id -> orders`` of each player's non-sub rows at this tick.
        names: ``(exact, loose)`` from :func:`_stint_name_map`.
    """
    pending = []
    for s in subs:
        pid = s[1]
        if s[0] <= an or not pid or any(t[1] == pid and an < t[0] < s[0] for t in subs):
            continue  # not his next sub after the row
        moves = [t for t in subs if t[0] <= an and (t[1] == pid or _brings_on(t[2], pid, names))]
        if moves and max(moves)[1] == pid:
            continue  # his last sub up to the row took him off
        if any(an <= o < s[0] for o in own.get(pid, ())):
            pending.append(s)
    return pending


def _keep_pending(
    pre: list[int | None],
    post: list[int | None],
    pending: list[tuple[int, int | None, str | None]],
    names: tuple[dict[str, set[int]], dict[str, set[int]]],
) -> list[int | None]:
    """*post* with each *pending* sub's outgoing player kept on court (:func:`_keep_actor_lineup`)."""
    lineup = post
    for _, out_id, in_name in pending:
        kept = _keep_actor_lineup(pre, lineup, int(out_id or 0), in_name, names)
        lineup = kept if kept is not None else lineup
    return lineup


def _rotation_fives(
    boundaries: np.ndarray, in_times: np.ndarray, out_times: np.ndarray, person_ids: np.ndarray
) -> list[list[int | None]]:
    """One five per half-open interval, then the five at the inclusive game end."""

    def five(active: np.ndarray) -> list[int | None]:
        # hoopR keeps the five smallest distinct IDs when stints overlap.
        players: list[int] = sorted(set(active.tolist()))[:5]
        return players + [None] * (5 - len(players))

    midpoints = (boundaries[:-1] + boundaries[1:]) / 2.0
    lineups = [five(person_ids[(in_times <= mid) & (out_times > mid)]) for mid in midpoints]
    end = boundaries[-1]
    lineups.append(five(person_ids[(in_times <= end) & (out_times >= end)]))
    return lineups


def _resolve_team_oncourt(
    stints: list[dict],
    pbp_rows: list[dict],
    pbp_times: list[float],
    pbp_period_start: list[bool],
    sub_map: dict[float, list[tuple[int, int | None, str | None]]],
) -> list[list[int | None]]:
    """Map PBP elapsed times to sorted 5-player lineups using rotation stints.

    Port of hoopR's ``.resolve_team_oncourt()`` (nba_stats_pbp.R), extended
    with period-start and team-separated substitution-ordering disambiguation
    for events that land exactly on rotation boundaries.

    Args:
        stints: List of stint dicts with keys ``PERSON_ID``, ``IN_TIME_REAL``,
            ``OUT_TIME_REAL`` (all numeric, in tenths-of-second elapsed from
            game start).
        pbp_rows: Per-row dicts from the PBP frame (used for the ``_order`` key).
        pbp_times: Per-row elapsed times in tenths-of-second (same units as
            ``IN_TIME_REAL``/``OUT_TIME_REAL``).
        pbp_period_start: Per-row boolean — True if the event is at the very
            start of its period (``seconds_remaining >= period_length``).
        sub_map: ``{elapsed: [(_order, outgoing id, incoming name), ...]}`` for
            substitutions belonging to *this* team only, in event order (see
            :func:`_build_sub_map`). A row on a boundary before all of them sees the
            pre-boundary lineup; after any of them, the post-boundary one, except
            that a player whose own sub at that tick is still to come, and who has a
            non-sub row of his own still to come there, stays on court in place of his
            substitute (:func:`_keep_pending`).

    Returns:
        List of length ``len(pbp_times)``, each element a list of up to 5
        ``int`` player IDs (sorted ascending) padded with ``None`` to length 5.
    """
    if not stints or not pbp_times:
        lineup: list[int | None] = [None] * 5
        return [lineup] * len(pbp_times)

    in_times = np.array([float(s["IN_TIME_REAL"]) for s in stints])
    out_times = np.array([float(s["OUT_TIME_REAL"]) for s in stints])
    person_ids = np.array([int(s["PERSON_ID"]) for s in stints])

    boundaries = np.unique(np.concatenate([in_times, out_times]))
    n_bounds = len(boundaries)

    if n_bounds < 2:
        # Edge case: all stints have the same in/out time.
        active = list(dict.fromkeys(person_ids.tolist()))[:5]
        lineup_edge: list[int | None] = (active + [None] * 5)[:5]
        return [lineup_edge] * len(pbp_times)

    n_intervals = n_bounds - 1
    all_lineups = _rotation_fives(boundaries, in_times, out_times, person_ids)

    # Build a fast boundary-membership set for O(1) lookup.
    boundary_set: set[float] = set(boundaries.tolist())
    names, own_rows = _stint_name_map(stints), _own_rows(pbp_rows, pbp_times, sub_map)

    result: list[list[int | None]] = []
    for row, elapsed, is_ps in zip(pbp_rows, pbp_times, pbp_period_start, strict=True):
        an = int(row["_order"])

        if elapsed not in boundary_set or is_ps:
            # Right-biased within a stint. A period start also takes the NEW
            # period's lineup, even when it shares an elapsed time with a sub.
            idx = int(np.searchsorted(boundaries, elapsed, side="right") - 1)
        else:
            # Exactly on a boundary; use same-team substitution ordering to
            # decide whether this event sees the pre- or post-rotation lineup.
            subs = sub_map.get(elapsed, [])
            post_idx = max(0, min(int(np.searchsorted(boundaries, elapsed, side="right") - 1), n_intervals))
            if not subs or subs[0][0] >= an:
                # No same-team sub preceded this event → PRE-boundary lineup.
                idx = int(np.searchsorted(boundaries, elapsed, side="left") - 1)
            else:
                # A same-team sub at this time preceded this event → POST-sub, except
                # that a player whose own sub is still to come, and who has a non-sub row of
                # his own still to come, stays on through his last such row.
                idx = post_idx
                pending = _pending_subs(subs, an, own_rows.get(elapsed, {}), names)
                if pending:
                    pre_idx = max(0, min(int(np.searchsorted(boundaries, elapsed, side="left") - 1), n_intervals))
                    result.append(_keep_pending(all_lineups[pre_idx], all_lineups[post_idx], pending, names))
                    continue

        idx = max(0, min(idx, n_intervals))
        result.append(all_lineups[idx])

    return result


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def boxscore_home_away(box: dict) -> tuple[int, int]:
    """Return ``(home_team_id, away_team_id)`` from a boxscore payload.

    Args:
        box: Raw boxscore payload dict (the ``boxScoreTraditional`` wrapper
            from ``nba_stats_boxscoretraditionalv3``).

    Returns:
        A ``(home_team_id, away_team_id)`` tuple of ``int``.  A malformed or
        empty payload returns ``(0, 0)`` rather than raising.

    Example:
        Quick start::

            import json, pathlib
            from sportsdataverse.nba.nba_lineups import boxscore_home_away
            box = json.loads(pathlib.Path("boxscoretraditionalv3.json").read_text())
            home, away = boxscore_home_away(box)
            print(home, away)
    """
    b = _bt(box)
    return int(b.get("homeTeamId") or 0), int(b.get("awayTeamId") or 0)


def parse_rotation_resultsets(raw_rotation: dict) -> dict[str, list[dict]]:
    """Convert raw ``nba_stats_gamerotation`` payload into a tidy team-keyed dict.

    Args:
        raw_rotation: Raw dict returned by
            ``nba_stats_gamerotation(return_parsed=False)``.  Expected shape::

                {
                  "resultSets": [
                    {"name": "HomeTeam", "headers": [...], "rowSet": [...]},
                    {"name": "AwayTeam", "headers": [...], "rowSet": [...]},
                  ]
                }

    Returns:
        ``{"HomeTeam": [{col: val, ...}, ...], "AwayTeam": [...]}`` where each
        dict has at least the keys ``PERSON_ID``, ``TEAM_ID``,
        ``IN_TIME_REAL``, ``OUT_TIME_REAL``.  Returns ``{}`` on malformed input
        rather than raising.

    Example:
        Quick start::

            import json, pathlib
            from sportsdataverse.nba.nba_lineups import parse_rotation_resultsets
            raw = json.loads(pathlib.Path("gamerotation.json").read_text())
            rotation = parse_rotation_resultsets(raw)
            print(len(rotation["HomeTeam"]), "home stints")
    """
    out: dict[str, list[dict]] = {}
    result_sets = (raw_rotation or {}).get("resultSets") or []
    for rs in result_sets:
        name = rs.get("name", "")
        headers: list[str] = rs.get("headers") or []
        row_set: list[list] = rs.get("rowSet") or []
        if not headers or not row_set:
            continue
        # Preserve only named, supplied cells. Missing trailing provider
        # fields remain absent rather than acquiring a fabricated value.
        records = [dict(zip(headers, row, strict=False)) for row in row_set]
        out[name] = records
    return out


def _group_periods(rows: list[dict]) -> dict[int, list[dict]]:
    periods: list[int] = sorted({int(r["period"]) for r in rows})
    rows_by_period: dict[int, list[dict]] = {p: [] for p in periods}
    for r in rows:
        rows_by_period[int(r["period"])].append(r)
    return rows_by_period


def _ordered_rotation_rows(enhanced_pbp: pl.DataFrame) -> tuple[list[dict], bool]:
    need_cols = ["game_id", "action_number", "period", "seconds_remaining", "is_substitution", "team_id"]
    # person_id (the outgoing player) and description (the incoming name) place each sub per player.
    need_cols += [c for c in ("person_id", "description") if c in enhanced_pbp.columns]
    # order_index is carried onto each lineup row as the pbp row key (null when the frame has none).
    need_cols += [c for c in ("order_index",) if c in enhanced_pbp.columns]
    pbp_rows = enhanced_pbp.select(need_cols).to_dicts()
    # A same-clock tie resolves in the frame's event order: ``order_index`` when the frame
    # carries a complete, unique integer one, else row position. Never ``action_number``
    # (typing order). The pbp and quarter-box paths below still fall back to ``action_number``.
    has_order = (
        "order_index" in enhanced_pbp.columns
        and enhanced_pbp["order_index"].dtype.is_integer()
        and enhanced_pbp["order_index"].null_count() == 0
        and enhanced_pbp["order_index"].n_unique() == enhanced_pbp.height
    )
    if "order_index" in enhanced_pbp.columns and not has_order:
        logger.warning(
            "players_on_court_from_rotation: order_index is not a complete, unique integer column "
            "(dtype %s); same-clock ties follow the row order instead",
            enhanced_pbp["order_index"].dtype,
        )
    order = enhanced_pbp["order_index"].to_list() if has_order else range(enhanced_pbp.height)
    for r, o in zip(pbp_rows, order, strict=True):
        r["_order"] = int(o)
    return pbp_rows, has_order


def _validated_rotation_stints(rotation: dict[str, list[dict]]) -> tuple[list[dict], list[dict]] | None:
    """Reject empty or inconsistent minutes before constructing a lineup for either side."""
    # Accept both capitalization variants.
    home_stints = rotation.get("HomeTeam") or rotation.get("homeTeam") or []
    away_stints = rotation.get("AwayTeam") or rotation.get("awayTeam") or []

    if not home_stints and not away_stints:
        logger.warning("players_on_court_from_rotation: rotation dict has no stints — returning empty frame")
        return None

    # Overlapping, dropped, negative or inverted stints map to plausible-looking
    # but wrong lineups with every slot filled, so no downstream null check sees them.
    coverage_err = _rotation_coverage_error(rotation)
    if coverage_err > _ROTATION_COVERAGE_TOLERANCE:
        logger.warning(
            "players_on_court_from_rotation: stints off five players' game time by %.1f%% — returning empty frame",
            coverage_err * 100,
        )
        return None

    return home_stints, away_stints


def _rotation_boundaries(pbp_rows: list[dict], league_id: str | None) -> tuple[list[float], list[bool]]:
    """Compute elapsed times and period starts once for both teams."""
    # The rotation clock runs on the game's own period lengths (WNBA quarters
    # are 600 s, its pre-2006 halves 1200 s) -- never assume the NBA's 720 s.
    clock = _regulation_clock(pbp_rows[0]["game_id"], league_id)
    pbp_times: list[float] = []
    pbp_period_start: list[bool] = []
    for r in pbp_rows:
        period = int(r["period"])
        sr = float(r["seconds_remaining"] or 0.0)
        pbp_times.append(_elapsed_time(period, sr, clock))
        pbp_period_start.append(_is_period_start(period, sr, clock))

    return pbp_times, pbp_period_start


def _rotation_lineup_frame(
    pbp_rows: list[dict],
    has_order: bool,
    home_lineups: list[list[int | None]],
    away_lineups: list[list[int | None]],
) -> pl.DataFrame:
    """Keep original row order and pad unavailable lineup slots through the fifth player."""
    out_rows: list[dict] = []
    for event, home, away in zip(pbp_rows, home_lineups, away_lineups, strict=True):
        row: dict = {
            "game_id": event["game_id"],
            "action_number": int(event["action_number"]),
            "order_index": event.get("order_index") if has_order else None,
            "period": int(event["period"]),
        }
        for side, five in (("home", home), ("away", away)):
            for j in range(5):
                row[f"{side}_player_{j + 1}"] = five[j] if j < len(five) else None
        out_rows.append(row)
    return pl.DataFrame(out_rows, schema=LINEUPS_SCHEMA)


#: The first clock of a period played to a target score, as a rotation reads it (99:00).
_TARGET_SCORE_CLOCK = 5940.0


def _untimed_rotation_stints(stints: list[dict], first: int) -> list[dict]:
    """A side's stints with the times inside its untimed periods, from *first* on, on the scale of the others.

    The rotation takes the clock of such a period from 99:00, so the first second of an overtime is not 2880 but
    2880 - (5940 - 300), a negative time. The periods' ends are written as if they had been 12:00 or 5:00 long.
    """
    shift = (_TARGET_SCORE_CLOCK - (300.0 if first > _NBA_CLOCK[0] else _NBA_CLOCK[1])) * 10.0
    moved = []
    for s in stints:
        times = {k: float(s.get(k) or 0.0) for k in ("IN_TIME_REAL", "OUT_TIME_REAL")}
        moved.append(s | {k: v + shift if v < 0 else v for k, v in times.items()})
    return moved


def _period_opening(period: int) -> float:
    """The rotation time at which a G League *period* opens."""
    return _elapsed_time(period, 300.0 if period > _NBA_CLOCK[0] else _NBA_CLOCK[1])


def _fills_the_floor(stints: list[dict], end: float) -> bool:
    """Whether a side's stints, all begun before *end*, give it five players until then."""
    on_floor = sum(min(s["OUT_TIME_REAL"], end) - s["IN_TIME_REAL"] for s in stints)
    return (
        all(s["OUT_TIME_REAL"] >= s["IN_TIME_REAL"] for s in stints)
        and abs(on_floor / (5.0 * end) - 1.0) <= _ROTATION_COVERAGE_TOLERANCE
    )


def _walk_untimed_period(
    plays: list[dict], names: dict[int, dict[str, list[int]]], opening: dict[int, list[int]]
) -> list[dict]:
    """Lineup rows of an untimed period from its *opening* fives, home first; none when the plays contradict them."""
    if any(_plays_off_the_floor(plays, names, five, team_id) for team_id, five in opening.items()):
        return []
    (home_team_id, home), (away_team_id, away) = opening.items()
    walked = _walk_period(plays, names, list(home), list(away), home_team_id, away_team_id)
    for row in walked:
        for side in ("home", "away"):
            slots = [f"{side}_player_{i}" for i in range(1, 6)]
            five = sorted(row[c] or 0 for c in slots)
            if five[0] <= 0:  # someone came on whose name the rotation doesn't have
                return []
            row.update(zip(slots, five, strict=True))
    return walked


def _lineups_around_untimed_periods(
    enhanced_pbp: pl.DataFrame,
    rotation: dict[str, list[dict]],
    untimed: set[int],
    home_team_id: int,
    away_team_id: int,
) -> pl.DataFrame:
    """The lineups of a G League game whose last period or periods have no clock.

    The timed periods are placed by time, as in any game. An untimed one opens with the rotation's five, which its
    plays often can't tell (a player can stand a whole overtime without a row), and its substitutions follow in
    the order of the plays. Zero rows when the rotation does not fill the timed periods, does not give five
    players a side as an untimed one opens, or is contradicted by who acts there.
    """

    def rejected(why: str) -> pl.DataFrame:
        logger.warning("players_on_court_from_rotation(%s): %s", enhanced_pbp["game_id"][0], why)
        return pl.DataFrame(schema=LINEUPS_SCHEMA)

    rows, has_order = _ordered_rotation_rows(enhanced_pbp)
    rows = [r | {"_row": i} for i, r in enumerate(rows)]
    first = min(untimed)
    timed = [r for r in rows if int(r["period"]) < first]
    if not timed or {int(r["period"]) for r in rows if int(r["period"]) >= first} != untimed:
        return rejected("a period without a clock comes before one with a clock")
    times, starts = _rotation_boundaries(timed, "20")
    fives: list[list[list[int | None]]] = []
    opening: dict[int, dict[int, list[int]]] = {period: {} for period in sorted(untimed)}
    names: dict[int, dict[str, list[int]]] = {}
    for team_id, side in ((home_team_id, "HomeTeam"), (away_team_id, "AwayTeam")):
        stints = _untimed_rotation_stints(rotation.get(side) or rotation.get(side[0].lower() + side[1:]) or [], first)
        before = [s for s in stints if s["IN_TIME_REAL"] < _period_opening(first)]
        if not _fills_the_floor(before, _period_opening(first)):
            return rejected("the stints don't fill the periods that have a clock")
        for period, teams in opening.items():
            at = _period_opening(period)
            teams[team_id] = sorted(
                {int(s["PERSON_ID"]) for s in stints if s["IN_TIME_REAL"] <= at < s["OUT_TIME_REAL"]}
            )
            if len(teams[team_id]) != 5:
                return rejected(f"the stints give team {team_id} no five as period {period} opens")
        exact, loose = _stint_name_map(stints)
        names[team_id] = {name: sorted(ids) for name, ids in (loose | exact).items()}
        fives.append(_resolve_team_oncourt(before, timed, times, starts, _build_sub_map(timed, times, team_id)))

    walked: list[dict] = []
    order = [r["_row"] for r in timed]
    for period, teams in opening.items():
        plays = sorted((r for r in rows if int(r["period"]) == period), key=lambda r: r["_order"])
        lineups = _walk_untimed_period(plays, names, teams)
        if not lineups:
            return rejected(f"the plays of period {period} contradict the stints")
        walked += [row | {"order_index": row["order_index"] if has_order else None} for row in lineups]
        order += [r["_row"] for r in plays]
    placed = _rotation_lineup_frame(timed, has_order, *fives)
    return pl.concat([placed, pl.DataFrame(walked, schema=LINEUPS_SCHEMA)])[np.argsort(order)]


def players_on_court_from_rotation(
    enhanced_pbp: pl.DataFrame,
    rotation: dict[str, list[dict]],
    *,
    home_team_id: int,
    away_team_id: int,
    league_id: str | None = None,
) -> pl.DataFrame:
    """Reconstruct the 5-on-5 on-court lineup via the rotation (gamerotation) algorithm.

    Pure function — no network calls.  Port of hoopR's ``.players_on_court_v3()``
    (R/nba_stats_pbp.R lines 857-1041).

    The rotation dict may use either ``"HomeTeam"``/``"AwayTeam"`` or
    ``"homeTeam"``/``"awayTeam"`` as keys — both are accepted.

    Args:
        enhanced_pbp: Output of
            :func:`~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`.
            Must contain ``game_id``, ``action_number``, ``period``,
            ``seconds_remaining``, ``is_substitution``, and ``team_id``.
            A substitution that shares its clock with other rows takes effect
            in event order: the ``order_index`` column when the frame carries
            a complete, unique integer one (``enhanced_pbp_from_payload``
            always does), otherwise the row order, so a frame without it must
            be in event order.
        rotation: Parsed rotation dict, typically from
            :func:`parse_rotation_resultsets`.  Each team's list contains stint
            dicts with numeric ``PERSON_ID``, ``IN_TIME_REAL``, ``OUT_TIME_REAL``.
        home_team_id: Integer team ID of the home team.
        away_team_id: Integer team ID of the away team.
        league_id: ``"00"`` NBA, ``"10"`` WNBA, ``"15"`` Summer League, ``"20"``
            G League. Sets the period lengths the rotation clock runs on; when
            ``None`` the league is read off the game id.

    Returns:
        :class:`polars.DataFrame` conforming to ``LINEUPS_SCHEMA`` with one
        row per action in *enhanced_pbp* (same row count, same ordering).
        Never raises — an empty or malformed rotation (stints that do not sum
        to five players' game time, or carry negative / inverted clocks) logs
        a warning and returns a zero-row frame, so callers fall back to another
        lineup source. In a G League period without a clock the rotation gives
        the opening fives and the order of the substitutions the rest; the frame
        is empty there too when the two contradict each other.

    Example:
        Quick start::

            import json, pathlib
            import polars as pl
            from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
            from sportsdataverse.nba.nba_lineups import (
                boxscore_home_away, parse_rotation_resultsets,
                players_on_court_from_rotation,
            )
            box = json.loads(pathlib.Path("boxscoretraditionalv3.json").read_text())
            pbp = json.loads(pathlib.Path("playbyplayv3.json").read_text())
            rot = json.loads(pathlib.Path("gamerotation.json").read_text())
            enh = enhanced_pbp_from_payload(pbp)
            home, away = boxscore_home_away(box)
            rotation = parse_rotation_resultsets(rot)
            df = players_on_court_from_rotation(
                enh, rotation, home_team_id=home, away_team_id=away
            )
            print(df.shape)

        See Also:
            * `hoopR`_ -- R package providing equivalent lineup utilities
            * `nba_api`_ -- reference Python client for stats.nba.com

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
    """
    if enhanced_pbp.is_empty():
        return pl.DataFrame(schema=LINEUPS_SCHEMA)
    untimed = untimed_periods(enhanced_pbp)
    if untimed:
        return _lineups_around_untimed_periods(enhanced_pbp, rotation, untimed, home_team_id, away_team_id)

    stints = _validated_rotation_stints(rotation)
    if stints is None:
        return pl.DataFrame(schema=LINEUPS_SCHEMA)
    home_stints, away_stints = stints
    pbp_rows, has_order = _ordered_rotation_rows(enhanced_pbp)
    pbp_times, pbp_period_start = _rotation_boundaries(pbp_rows, league_id)

    # Build per-team substitution maps (elapsed → [(order, outgoing id, incoming name), ...]).
    # Kept separate so that an away sub at time T does not affect home boundary
    # resolution at the same T.
    home_sub_map = _build_sub_map(pbp_rows, pbp_times, home_team_id)
    away_sub_map = _build_sub_map(pbp_rows, pbp_times, away_team_id)

    # Resolve lineups for each team independently.
    home_lineups = _resolve_team_oncourt(home_stints, pbp_rows, pbp_times, pbp_period_start, home_sub_map)
    away_lineups = _resolve_team_oncourt(away_stints, pbp_rows, pbp_times, pbp_period_start, away_sub_map)

    return _rotation_lineup_frame(pbp_rows, has_order, home_lineups, away_lineups)


def players_on_court(
    enhanced_pbp: pl.DataFrame,
    rotation: dict[str, list[dict]],
    *,
    home_team_id: int,
    away_team_id: int,
    league_id: str | None = None,
) -> pl.DataFrame:
    """Reconstruct the 5-on-5 on-court lineup for every play-by-play action.

    Delegates to :func:`players_on_court_from_rotation` using the
    ``nba_gamerotation`` rotation data (hoopR algorithm port).

    The rotation dict should be produced by :func:`parse_rotation_resultsets`.
    Both ``"HomeTeam"``/``"AwayTeam"`` and ``"homeTeam"``/``"awayTeam"`` keys
    are accepted.

    Args:
        enhanced_pbp: Output of
            :func:`~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`.
            Must contain ``game_id``, ``action_number``, ``period``, and
            ``seconds_remaining``. Same-clock ties follow a complete, unique
            integer ``order_index``, otherwise the row order (see
            :func:`players_on_court_from_rotation`).
        rotation: Parsed rotation dict from :func:`parse_rotation_resultsets`.
        home_team_id: Integer team ID of the home team.
        away_team_id: Integer team ID of the away team.
        league_id: League id forwarded to :func:`players_on_court_from_rotation`
            (sets the rotation clock's period lengths); ``None`` reads it off
            the game id.

    Returns:
        :class:`polars.DataFrame` conforming to ``LINEUPS_SCHEMA`` with one
        row per action in *enhanced_pbp*.  Never raises.

    Example:
        Quick start::

            import json, pathlib
            import polars as pl
            from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
            from sportsdataverse.nba.nba_lineups import (
                boxscore_home_away, parse_rotation_resultsets, players_on_court,
            )
            box = json.loads(pathlib.Path("boxscoretraditionalv3.json").read_text())
            pbp = json.loads(pathlib.Path("playbyplayv3.json").read_text())
            rot = json.loads(pathlib.Path("gamerotation.json").read_text())
            enh = enhanced_pbp_from_payload(pbp)
            home, away = boxscore_home_away(box)
            rotation = parse_rotation_resultsets(rot)
            df = players_on_court(enh, rotation, home_team_id=home, away_team_id=away)
            print(df.shape)

        See Also:
            * `hoopR`_ -- R package providing equivalent lineup utilities
            * `nba_api`_ -- reference Python client for stats.nba.com

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
    """
    return players_on_court_from_rotation(
        enhanced_pbp,
        rotation,
        home_team_id=home_team_id,
        away_team_id=away_team_id,
        league_id=league_id,
    )


def _on_court_rotation_else_pbp(
    enhanced_pbp: pl.DataFrame,
    rotation: dict[str, list[dict]],
    raw_box: dict,
    *,
    home_team_id: int,
    away_team_id: int,
    league_id: str | None = None,
    period_boxscores: Callable[[], dict[int, dict]] | None = None,
) -> pl.DataFrame:
    """Rotation-derived lineups, or pbp-derived ones when the rotation is empty or malformed.

    The shared fallback for the per-game engines (``nba_on_court``, the WNBA and
    G League engines): a rejected rotation returns a zero-row frame, and a
    zero-row lineup frame would attach null players to every possession.

    *period_boxscores* is called only then. When it returns any period's box score,
    the periods are seeded from those (:func:`players_on_court_from_quarter_boxscores`);
    without it, or when it returns none, from the play-by-play alone.
    """
    oc = players_on_court_from_rotation(
        enhanced_pbp, rotation, home_team_id=home_team_id, away_team_id=away_team_id, league_id=league_id
    )
    if oc.is_empty() and not enhanced_pbp.is_empty():
        boxes = period_boxscores() if period_boxscores is not None else {}
        if boxes:
            return players_on_court_from_quarter_boxscores(
                enhanced_pbp, boxes, raw_box, home_team_id=home_team_id, away_team_id=away_team_id
            )
        oc = players_on_court_from_pbp(enhanced_pbp, raw_box, home_team_id=home_team_id, away_team_id=away_team_id)
    return oc


def _seed_five(starters: list[int]) -> list[int | None]:
    """Return a 5-slot list seeded from *starters* (first 5, rest None).

    Args:
        starters: List of player ids (typically 5 from boxscore starters).

    Returns:
        A ``List[Optional[int]]`` of length 5.
    """
    five: list[int | None] = [None] * 5
    for i, pid in enumerate(starters[:5]):
        five[i] = int(pid)
    return five


#: A slot whose player went off while the running lineup already held the one coming on, so the
#: walk was wrong before that row (see :func:`_apply_pbp_sub`). No player id is 0.
_VACANT = 0

#: A slot whose new player could not be named from the substitution. The first player to act, or to
#: go off, without a slot held it all along (:func:`_backfill_five`). No player id is negative.
#: :func:`_finish_lineups` writes both markers out as null, never as the player who left.
_UNKNOWN = -1


def _backfill_five(five: list[int | None], pid: int | None, held: Sequence[dict] = (), side: str = "") -> None:
    """Fill the first open slot in *five* with *pid*, if *pid* is not already present.

    An open slot is ``None``, :data:`_VACANT` or :data:`_UNKNOWN`. Mutates *five* in place. An
    :data:`_UNKNOWN` slot was opened by a substitution whose incoming player could not be named, and
    *pid* is that player, so the rows walked since then are filled too.

    Args:
        five: Running 5-slot list for a team.
        pid: Player id to insert, or ``None`` (no-op).
        held: The period's snapshot rows so far, in order (mutated in place).
        side: ``"home"`` or ``"away"``, the side of *held* that *five* belongs to.
    """
    if not pid or pid in five:
        return
    slot = next((i for i, v in enumerate(five) if v is None or v <= 0), None)
    if slot is None:
        return
    if five[slot] == _UNKNOWN:
        col = f"{side}_player_{slot + 1}"
        for row in reversed(held):
            if row[col] != _UNKNOWN or any(row[f"{side}_player_{i}"] == pid for i in range(1, 6)):
                break
            row[col] = pid
    five[slot] = pid


def _resolve_sub_in(
    description: str,
    name_map_team: dict[str, list[int]],
    five: Sequence[int | None],
) -> int | None:
    """Resolve the incoming player id from a substitution description.

    Prefers a candidate currently **off** court (not in *five*) when
    there are name collisions on the roster.

    Args:
        description: Raw substitution description, e.g. ``"SUB: Vonleh FOR Horford"``.
        name_map_team: ``{familyname_lower: [person_id, ...]}`` for the
            substituting team (from :func:`_boxscore_name_map`).
        five: The team's current running 5-slot list.

    Returns:
        Resolved ``person_id`` int, or ``None`` if the name cannot be matched
        or the match is ambiguous. A name that matches no one on the team is logged: the
        incoming player is then unknown until a later row shows him (:data:`_UNKNOWN`).
    """
    name = _parse_sub_in_name(description)
    if not name:
        return None
    candidates = name_map_team.get(name, [])
    if len(candidates) == 1:
        return candidates[0]
    if not candidates:
        logger.warning("substitution %r: no player named %r on the team", description, name)
        return None
    # collision: prefer a candidate currently OFF court
    off = [c for c in candidates if c not in five]
    if len(off) == 1:
        return off[0]
    return None  # ambiguous -> leave slot for first-appearance backfill


def _apply_pbp_sub(five: list[int | None], sub_out: int | None, sub_in: int | None) -> None:
    """Apply a substitution to *five* in place.

    When *sub_out* is present in *five*, it is replaced by *sub_in*.
    If *sub_out* is not found (data gap), *sub_in* is backfilled into a
    free slot instead.

    When *sub_in* is ``None`` (no player, or more than one, fits the ``SUB: X FOR Y`` name), the
    slot is marked :data:`_UNKNOWN`. The outgoing player never keeps it: he is known to be off.

    An incoming player already in *five* means the running lineup was wrong before this row
    (he was never on the floor). He keeps his slot and the outgoing player's slot is marked
    :data:`_VACANT`: the next actor who shows on court fills it (:func:`_backfill_five`), and
    the gap patch never puts the outgoing player back there. The side never lists one player
    twice.

    Args:
        five: The team's current running 5-slot list (mutated in place).
        sub_out: The outgoing player id (``person_id`` on a sub row).
        sub_in: The incoming player id resolved via :func:`_resolve_sub_in`.
    """
    if sub_out and sub_out in five:
        five[five.index(sub_out)] = _UNKNOWN if sub_in is None else _VACANT if sub_in in five else sub_in
    elif sub_in and sub_in not in five:
        _backfill_five(five, sub_in)


def _period_starters(
    period_rows: list[dict],
    team_id: int,
    name_map: dict[int, dict[str, list[int]]],
    carry: list[int | None],
) -> list[int | None]:
    """Infer *team_id*'s on-court-at-period-start 5 from that period's pbp rows.

    Re-seeds a period's lineup directly from the play-by-play — the NBA stream
    emits **no** substitution events at period starts, so the ending lineup of
    the prior period cannot simply be carried forward. Instead, a player who
    appears in an event (or is subbed *out*) before ever being subbed *in* this
    period must have been on court at the period start.

    Args:
        period_rows: The rows for one period, in order. Each dict carries
            ``team_id``, ``person_id``, ``description``, ``is_substitution``.
        team_id: The team whose 5 starters we are inferring.
        name_map: ``{team_id: {familyname_lower: [person_id, ...]}}`` from
            :func:`_boxscore_name_map` (used to resolve ``SUB: X FOR Y`` in-names).
        carry: The team's lineup as it stood at the END of the prior period —
            used only to fill remaining slots for a silent starter who stayed on
            court but produced no event before being subbed off.

    Returns:
        A 5-slot ``List[Optional[int]]`` (from :func:`_seed_five`) of the
        players on court for *team_id* at the start of this period.
    """
    starters: list[int] = []  # ordered, <=5: on-court-at-start
    entered_via_sub: set[int] = set()  # subbed IN this period -> off the bench -> not a starter
    for r in period_rows:
        if int(r["team_id"] or 0) != team_id:
            continue
        pid = int(r["person_id"]) if r["person_id"] else None
        if r["is_substitution"]:
            # OUTGOING (person_id) was on court before this sub -> a starter
            # unless they entered via an earlier sub this period.
            _seat_starter(starters, pid, entered_via_sub)
            sub_in = _resolve_sub_in(r["description"] or "", name_map.get(team_id, {}), starters)
            if sub_in:
                entered_via_sub.add(sub_in)
        elif _shows_on_court(r):
            # non-sub event: actor was on court; a starter unless they entered via sub earlier.
            _seat_starter(starters, pid, entered_via_sub)
    # Fill any remaining slots from carry-forward (silent starter who stayed on
    # from the prior period but produced no event before being subbed off).
    for pid in carry or []:
        _seat_starter(starters, pid, entered_via_sub)
    return _seed_five(starters)


def _seat_starter(starters: list[int], pid: int | None, entered_via_sub: set[int]) -> None:
    """Append *pid* to the period's starters unless it is unknown, a sub-in, already there, or a sixth."""
    if pid and pid > 0 and pid not in entered_via_sub and pid not in starters and len(starters) < 5:
        starters.append(pid)


def _row_elapsed_key(r: dict) -> tuple[int, float]:
    """Return a ``(period, clock)`` tick key for grouping same-clock rows.

    Two rows share a key when they are in the same period at the same game
    clock — i.e. they land on the same rotation boundary.  Real clocks group
    by tick; null clocks are treated as individually distinct so that two
    consecutive null-clock subs never collapse into the same boundary.

    Args:
        r: A per-row dict carrying ``period``, ``seconds_remaining``, and
            ``action_number``.

    Returns:
        A ``(period, clock)`` tuple usable as a dict/equality key.
    """
    sr = r.get("seconds_remaining")
    if sr is not None:
        return (int(r["period"]), float(sr))
    # Null-clock rows get a per-row-unique sentinel so each is its own group.
    return (int(r["period"]), -1.0 - float(r["action_number"]))


def _snapshot_row(
    r: dict,
    home5: list[int | None],
    away5: list[int | None],
) -> dict:
    """Return one output row snapshotting the current *home5* / *away5* lineups.

    Args:
        r: The source pbp row (for ``game_id`` / ``action_number`` / ``order_index`` / ``period``).
        home5: The home team's running 5-slot list.
        away5: The away team's running 5-slot list.

    Returns:
        A dict with the ``LINEUPS_SCHEMA`` id columns plus the 10 slot columns.
    """
    return {
        "game_id": r["game_id"],
        "action_number": r["action_number"],
        "order_index": r.get("order_index"),
        "period": r["period"],
        **{f"home_player_{i + 1}": home5[i] for i in range(5)},
        **{f"away_player_{i + 1}": away5[i] for i in range(5)},
    }


def _walk_period(
    period_rows: list[dict],
    name_map: dict[int, dict[str, list[int]]],
    home5: list[int | None],
    away5: list[int | None],
    home_team_id: int,
    away_team_id: int,
) -> list[dict]:
    """Walk one period from its opening lineups, returning a snapshot row per pbp row.

    Consecutive substitutions on one game-clock tick are applied together, because the rotation
    producer collapses them into a single boundary: the first substitution row has the lineup
    before the batch and the others the settled one. Only an unbroken run of substitutions is
    batched (a non-sub event ends it), so the coarse 1-second pbp clock never lumps unrelated
    plays together.

    Args:
        period_rows: The period's rows, in order.
        name_map: ``{team_id: {name: [person_id, ...]}}``.
        home5: Home running 5-slot list (mutated in place).
        away5: Away running 5-slot list (mutated in place).
        home_team_id: Home team id.
        away_team_id: Away team id.

    Returns:
        One :func:`_snapshot_row` per row of *period_rows*.
    """
    sides = {home_team_id: (home5, "home"), away_team_id: (away5, "away")}
    out: list[dict] = []
    i = 0
    while i < len(period_rows):
        r = period_rows[i]
        five, side = sides.get(int(r["team_id"] or 0), (None, ""))
        pid = int(r["person_id"]) if r["person_id"] else None
        if not r["is_substitution"] or five is None:
            if five is not None and _shows_on_court(r):
                _backfill_five(five, pid, out, side)
            out.append(_snapshot_row(r, home5, away5))
            i += 1
            continue

        key = _row_elapsed_key(r)
        j = i
        while j < len(period_rows) and period_rows[j]["is_substitution"] and _row_elapsed_key(period_rows[j]) == key:
            j += 1
        run = period_rows[i:j]
        subs = []
        for sub in run:
            five, side = sides.get(int(sub["team_id"] or 0), (None, ""))
            if five is None:
                continue
            leaving = int(sub["person_id"]) if sub["person_id"] else None
            subs.append((sub, five, side, leaving))
        # a player going off without a slot was on until now: he is who an unnamed substitution brought on
        for _, five, side, leaving in subs:
            if _UNKNOWN in five:
                _backfill_five(five, leaving, out, side)
        out.append(_snapshot_row(r, home5, away5))
        for sub, five, _, leaving in subs:
            coming = _resolve_sub_in(sub["description"] or "", name_map.get(int(sub["team_id"] or 0), {}), five)
            _apply_pbp_sub(five, leaving, coming)
        out.extend(_snapshot_row(r2, home5, away5) for r2 in run[1:])
        i = j
    return out


def _plays_off_the_floor(
    period_rows: list[dict],
    name_map: dict[int, dict[str, list[int]]],
    five: Sequence[int | None],
    team_id: int,
) -> int:
    """How many of *team_id*'s plays in the period belong to a player who isn't on the floor, starting from *five*.

    Args:
        period_rows: The period's rows, in order.
        name_map: ``{team_id: {name: [person_id, ...]}}``.
        five: The team's opening lineup to test (not changed).
        team_id: The team the lineup belongs to.

    Returns:
        ``0`` when the plays agree with *five*.
    """
    slots = [f"home_player_{i}" for i in range(1, 6)]
    walked = _walk_period(period_rows, name_map, list(five), [None] * 5, team_id, -1)
    return sum(
        1
        for r, on in zip(period_rows, walked, strict=True)
        if int(r["team_id"] or 0) == team_id
        and int(r["person_id"] or 0) > 0
        and not r["is_substitution"]
        and _shows_on_court(r)
        and int(r["person_id"]) not in {on[c] for c in slots}
    )


def players_on_court_from_pbp(
    enhanced_pbp: pl.DataFrame,
    raw_box: dict,
    *,
    home_team_id: int,
    away_team_id: int,
) -> pl.DataFrame:
    """Reconstruct the 5-on-5 on-court lineup from pbp subs + boxscore starters.

    Pure function (no network). A gamerotation-free alternative to
    :func:`players_on_court_from_rotation` returning the identical
    ``LINEUPS_SCHEMA`` frame (one row per action, slots sorted ascending or
    ``None``). See the module design for the algorithm.

    Args:
        enhanced_pbp: Output of ``enhanced_pbp_from_payload``. Must carry
            ``game_id``, ``action_number``, ``order_index``, ``period``,
            ``team_id``, ``person_id``, ``description``, ``is_substitution``.
        raw_box: Raw ``boxscoretraditionalv3`` dict (starters + name map).
        home_team_id: Home team id (from ``boxscore_home_away``).
        away_team_id: Away team id (from ``boxscore_home_away``).

    Returns:
        :class:`polars.DataFrame` conforming to ``LINEUPS_SCHEMA``. Empty input
        returns a zero-row frame (never raises).

    Example:
        Quick start::

            import json, pathlib
            from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
            from sportsdataverse.nba.nba_lineups import (
                boxscore_home_away, players_on_court_from_pbp,
            )
            box = json.loads(pathlib.Path("boxscoretraditionalv3.json").read_text())
            pbp = json.loads(pathlib.Path("playbyplayv3.json").read_text())
            enh = enhanced_pbp_from_payload(pbp)
            home, away = boxscore_home_away(box)
            oc = players_on_court_from_pbp(enh, box, home_team_id=home, away_team_id=away)
            print(oc.shape)

        See Also:
            * `hoopR`_ -- R package providing equivalent lineup utilities
            * `nba_api`_ -- reference Python client for stats.nba.com

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
    """
    if enhanced_pbp.is_empty():
        return pl.DataFrame(schema=LINEUPS_SCHEMA)

    starters = _starters_from_boxscore_v3(raw_box)
    home5: list[int | None] = _seed_five(starters.get(home_team_id, []))
    away5: list[int | None] = _seed_five(starters.get(away_team_id, []))

    sort_col = "order_index" if "order_index" in enhanced_pbp.columns else "action_number"
    rows = (
        enhanced_pbp.sort(sort_col)
        .select(
            [
                "game_id",
                "action_number",
                "period",
                "seconds_remaining",
                "team_id",
                "person_id",
                "description",
                "is_substitution",
                *_event_kind_columns(enhanced_pbp),
                *[c for c in ("order_index", "player_name", "player_name_i") if c in enhanced_pbp.columns],
            ]
        )
        .to_dicts()
    )

    name_map = _sub_name_map(rows, raw_box, _boxscore_name_map(raw_box), _name_map_from_pbp_actors(rows))

    # Group rows by period, preserving the sorted (order_index) order within each.
    rows_by_period = _group_periods(rows)
    periods = list(rows_by_period)

    out_rows: list[dict] = []
    for pi, period in enumerate(periods):
        period_rows = rows_by_period[period]
        # Re-seed each period's 5-per-team FROM the play-by-play. The NBA stream
        # emits no substitution events at period starts, so the prior period's
        # ending lineup cannot be carried unchanged (that is the bug this fixes).
        # Period 1 keeps the boxscore-starters seeding; every later period is
        # re-seeded via first-appearance inference, using the prior period's
        # ending lineup only as a carry-forward fallback for silent starters.
        if pi > 0:
            home5 = _period_starters(period_rows, home_team_id, name_map, home5)
            away5 = _period_starters(period_rows, away_team_id, name_map, away5)

        out_rows += _walk_period(period_rows, name_map, home5, away5, home_team_id, away_team_id)

    _seat_by_minutes(out_rows, [r for p in periods for r in rows_by_period[p]], raw_box, home_team_id, away_team_id)
    return _finish_lineups(out_rows)


def _event_kind_columns(enhanced_pbp: pl.DataFrame) -> list[str]:
    """The ``action_type`` / ``sub_type`` columns :func:`_shows_on_court` reads, where the frame has them."""
    return [c for c in ("action_type", "sub_type") if c in enhanced_pbp.columns]


def _patch_slot_gaps(df: pl.DataFrame) -> pl.DataFrame:
    """Fill each empty slot from its own last (else next) player, never into a second slot of a side.

    A period opens with an empty slot when one player on the floor never appears in its rows. The
    patch seats the slot's previous player, the best guess the pbp allows, but not when the side
    holds him in another slot at any point of the period: he is then not the one who never
    appears, and the slot stays empty. The slots are patched in order and each is checked against
    the ones already patched, so two empty slots whose patch is the same player keep him in the
    first.

    Args:
        df: ``LINEUPS_SCHEMA`` rows of one or more games, in game order.

    Returns:
        *df* with the slots patched; a side never lists a player twice.
    """
    out = df
    for side in ("home", "away"):
        cols = [f"{side}_player_{i}" for i in range(1, 6)]
        for c in cols:  # one at a time: a slot's check sees the slots patched before it
            out = out.with_columns(pl.col(c).forward_fill().backward_fill().over("game_id").alias("_guess"))
            elsewhere = pl.any_horizontal([(pl.col("_guess") == pl.col(o)).fill_null(False) for o in cols if o != c])
            taken = elsewhere.any().over("game_id", "period", "_guess")
            out = out.with_columns(
                pl.when(pl.col(c).is_not_null()).then(pl.col(c)).when(taken == False).then("_guess").alias(c)
            ).drop("_guess")
    return out


def _row_lengths(rows: list[dict]) -> list[float]:
    """Seconds each row's lineup stood, up to the next row or the end of the period; 0 where a clock is missing.

    A substitution row can still hold the lineup from before it, so the time after it goes to the
    next row of the period, which holds the new one.
    """
    out = [0.0] * len(rows)
    for i, (r, following) in enumerate(zip(rows, [*rows[1:], None], strict=True)):
        same = following is not None and following["period"] == r["period"]
        left = following["seconds_remaining"] if following and same else 0.0
        if r["seconds_remaining"] is not None and left is not None:
            out[i + 1 if same and r.get("is_substitution") else i] += max(0.0, r["seconds_remaining"] - left)
    return out


def _box_player_seconds(raw_box: dict | None, team_id: int) -> dict[int, float]:
    """Seconds the raw full-game box score gives each player of *team_id* who has a ``MM:SS`` there."""
    bt = (raw_box or {}).get("boxScoreTraditional") or {}
    out = {}
    for team in (bt.get("homeTeam") or {}, bt.get("awayTeam") or {}):
        for p in (team.get("players") or []) if int(team.get("teamId") or 0) == team_id else []:
            clock = re.fullmatch(r"(\d+):(\d+)", (p.get("statistics") or {}).get("minutes") or "")
            if clock and p.get("personId"):
                out[int(p["personId"])] = 60.0 * int(clock[1]) + int(clock[2])
    return out


def _seat_by_minutes(
    out_rows: list[dict], rows: list[dict], raw_box: dict | None, home_team_id: int, away_team_id: int
) -> None:
    """Seat the player whose box score minutes name him in a side's empty slot, in place.

    A player can stand on the floor for a whole quarter without one row in the feed (0020700319:
    Fred Jones, 12 minutes). The box score still counts his time: his minutes there exceed what the
    walk gave him by the length of the empty stretch. He is seated when he is the only teammate off
    the floor who is short by even half of it and the two lengths agree within 15 seconds or a
    tenth. The side's whole empty time is tried first, then each period's. A stretch the minutes
    would fit just as well without, a few seconds next to an empty quarter, could be anyone's.
    Anything less clear, or shorter than half a minute, stays empty.

    Hiding one player's quarter in 90 games with a full rotation (1998, 2008 and 2015) and asking
    for him back gave the whole quarter 689 times, all of it but a short stretch 37 times, nobody
    twice and a wrong player never.

    Args:
        out_rows: The walk's snapshot rows, one per row of *rows* (mutated).
        rows: The pbp rows in the same order, with ``period`` and ``seconds_remaining``.
        raw_box: Raw full-game ``boxscoretraditionalv3`` dict, or ``None`` (nothing is seated).
        home_team_id: Home team id.
        away_team_id: Away team id.
    """
    length = _row_lengths(rows)
    for side, team_id in (("home", home_team_id), ("away", away_team_id)):
        cols = [f"{side}_player_{i}" for i in range(1, 6)]
        missing = _box_player_seconds(raw_box, team_id)  # less what the walk gave him: the time he is short
        for row, seconds in zip(out_rows, length, strict=True):
            for player_id in {row[c] for c in cols} & missing.keys():
                missing[player_id] -= seconds
        short = [i for i, row in enumerate(out_rows) if any((row[c] or 0) <= 0 for c in cols)]
        periods = sorted({out_rows[i]["period"] for i in short})
        for stretch in [periods, *([p] for p in periods if len(periods) > 1)]:
            _seat_stretch(out_rows, [i for i in short if out_rows[i]["period"] in stretch], cols, length, missing)


def _seat_stretch(
    out_rows: list[dict], short: list[int], cols: list[str], length: list[float], missing: dict[int, float]
) -> None:
    """Fill one empty slot of each *short* row with the one player whose *missing* seconds match, if there is one."""
    empty = [(i, c) for i in short if (c := next((c for c in cols if (out_rows[i][c] or 0) <= 0), None))]
    total = sum(length[i] for i, _ in empty)
    on = {out_rows[i][c] for i, _ in empty for c in cols}
    fits = [p for p, seconds in missing.items() if p not in on and seconds >= total / 2]
    within = max(15.0, total / 10)
    if total < 30 or len(fits) != 1 or abs(missing[fits[0]] - total) > within:
        return
    runs: list[list[tuple[int, str]]] = []
    for i, c in empty:
        if runs and runs[-1][-1] == (i - 1, c) and out_rows[i - 1]["period"] == out_rows[i]["period"]:
            runs[-1].append((i, c))
        else:
            runs.append([(i, c)])
    owed = missing[fits[0]]
    for run in runs:
        seconds = sum(length[i] for i, _ in run)
        if abs(owed - (total - seconds)) <= within:
            continue  # the minutes fit without this stretch too
        for i, c in run:
            out_rows[i][c] = fits[0]
        missing[fits[0]] -= seconds


def _finish_lineups(out_rows: list[dict]) -> pl.DataFrame:
    """Build the ``LINEUPS_SCHEMA`` frame from the walked rows: patch the gaps, check, sort.

    Every side of every row then names five distinct players or leaves a slot empty: a side is
    never given one player twice (the published 0022500595 / 0022500314 / 0022600138 lineups
    were). A row still short of five is logged with its game and actions, so the stretch stays
    visible: :func:`sportsdataverse._common.game_impact.game_lineups_used` drops it from the
    five-man units, and :func:`sportsdataverse.nba.nba_game_impact.lineup_totals_check` names
    the game.

    Args:
        out_rows: The walk's snapshot rows (``LINEUPS_SCHEMA`` keys).

    Returns:
        The frame, each side's slots sorted ascending (the rotation producer's convention).
    """
    slots = [f"{side}_player_{i}" for side in ("home", "away") for i in range(1, 6)]
    df = _patch_slot_gaps(pl.DataFrame(out_rows, schema=LINEUPS_SCHEMA)).with_columns(
        pl.when(pl.col(c) <= 0).then(None).otherwise(pl.col(c)).alias(c) for c in slots
    )
    for side in ("home", "away"):
        known = pl.concat_list([f"{side}_player_{i}" for i in range(1, 6)]).list.drop_nulls().list.len()
        short = df.filter(known < 5)
        for gid, lo, hi, n in (
            short.group_by("game_id")
            .agg(pl.col("action_number").min().alias("lo"), pl.col("action_number").max().alias("hi"), pl.len())
            .sort("game_id")
            .iter_rows()
        ):
            logger.warning(
                "on-court %s side has fewer than five known players on %d actions of game %s (actions %s..%s)",
                side,
                n,
                gid,
                lo,
                hi,
            )

    # Sort each team's 5 ascending per row (matches rotation producer convention)
    df = (
        df.with_columns(
            [
                pl.concat_list([f"home_player_{i}" for i in range(1, 6)]).list.sort(nulls_last=True).alias("_h"),
                pl.concat_list([f"away_player_{i}" for i in range(1, 6)]).list.sort(nulls_last=True).alias("_a"),
            ]
        )
        .with_columns(
            [pl.col("_h").list.get(i - 1).alias(f"home_player_{i}") for i in range(1, 6)]
            + [pl.col("_a").list.get(i - 1).alias(f"away_player_{i}") for i in range(1, 6)]
        )
        .drop(["_h", "_a"])
    )

    return df.select(list(LINEUPS_SCHEMA.keys()))


def _name_map_from_period_boxes(
    period_boxscores: dict[int, dict], sides: tuple[int, int] | None = None
) -> dict[int, dict[str, list[int]]]:
    """Build a :func:`_boxscore_name_map`-shaped map from the UNION of every period's range-box.

    :func:`_period_starters` / :func:`_apply_tick_subs` need a
    ``{team_id: {familyname_lower: [person_id, ...]}}`` name map to resolve
    ``SUB: X FOR Y`` descriptions. :func:`players_on_court_from_quarter_boxscores`
    has no single full-game boxscore to draw that from — only the per-period
    range payloads its caller supplies — so this merges every period's player
    rows by team ID and person ID. A missing side in one period does not
    shift a player's name onto the opposite roster.
    """
    merged: dict[int, dict[int, dict]] = {}
    for payload in (period_boxscores or {}).values():
        bt = (payload or {}).get("boxScoreTraditional") or {}
        for tid, players in _period_rosters(bt, sides).items():
            bucket = merged.setdefault(tid, {})
            for p in players:
                pid = p.get("personId")
                if pid and p.get("familyName"):
                    bucket[int(pid)] = p
    return {tid: _team_name_map(bucket.values()) for tid, bucket in merged.items()}


def _name_map_from_pbp_actors(rows: list[dict]) -> dict[int, dict[str, list[int]]]:
    """Learn a ``{team_id: {name_lower: [person_id, ...]}}`` map from every row's own actor identity.

    :func:`_name_map_from_period_boxes` only knows the players present at a
    period's exact opening tick — a team's bench players who enter *and*
    (in a blowout) never touch a period boundary are invisible to it. That
    gap is common enough on a real fixture (a team with heavy bench rotation
    can be missing 40%+ of its roster from the period-box union) that
    leaving those players unresolvable corrupts :func:`_apply_tick_subs`
    resolution for the remainder of the game once they enter.

    Every ``enhanced_pbp`` row — not just substitutions — already carries the
    acting player's own identity as a structured ``(person_id, player_name,
    player_name_i)`` triple (``player_name_i`` is the NBA's own
    ``"F. Familyname"`` initial-qualified form, matching
    :func:`_boxscore_name_map`'s two-tier key convention exactly). Harvesting
    that pair from EVERY row — shots, rebounds, fouls, turnovers, a
    substitution's own outgoing half, etc. — covers any player who records
    at least one action anywhere in the game, a much broader net than
    either the period-box union or a substitutions-only harvest. The only
    players still unresolvable afterward are those who record literally zero
    actions of their own for the rest of the game after entering (true
    stat-less garbage-time appearances) — the terminal ffill/bfill pass in
    :func:`players_on_court_from_quarter_boxscores` absorbs that residual gap.

    Args:
        rows: Per-row pbp dicts (the same shape built inside
            :func:`players_on_court_from_quarter_boxscores`) carrying
            ``team_id``, ``person_id``, ``player_name``, ``player_name_i``.

    Returns:
        ``{team_id: {name_lower: [person_id, ...]}}``. Empty dict on
        malformed/empty input (never raises).
    """
    out: dict[int, dict[str, list[int]]] = {}
    for r in rows or []:
        tid = int(r.get("team_id") or 0)
        pid = r.get("person_id")
        if not tid or not pid:
            continue
        pid = int(pid)
        bucket = out.setdefault(tid, {})
        for raw_name in (r.get("player_name"), r.get("player_name_i")):
            name = _fold_name(raw_name)
            if not name:
                continue
            ids = bucket.setdefault(name, [])
            if pid not in ids:
                ids.append(pid)
    return out


def _merge_name_maps(
    *maps: dict[int, dict[str, list[int]]],
) -> dict[int, dict[str, list[int]]]:
    """Union multiple ``{team_id: {name_lower: [person_id, ...]}}`` maps, deduping ids per key.

    Args:
        *maps: Any number of name-map dicts (e.g. from
            :func:`_name_map_from_period_boxes` and
            :func:`_name_map_from_pbp_actors`).

    Returns:
        A single merged ``{team_id: {name_lower: [person_id, ...]}}``.
    """
    merged: dict[int, dict[str, list[int]]] = {}
    for m in maps:
        for tid, names in (m or {}).items():
            bucket = merged.setdefault(tid, {})
            for name, ids in names.items():
                lst = bucket.setdefault(name, [])
                for pid in ids:
                    if pid not in lst:
                        lst.append(pid)
    return merged


def _loose_name_matches(name: str, people: Sequence[tuple[int, str, str]]) -> list[int]:
    """Person ids a substitution name can mean when it is not spelled as the box score has it.

    The feed abbreviates a first name to as many letters as it needs (``"Je. Green"``,
    ``"Shaw. Williams"``, ``"Mark Morris"``) and may leave out a suffix (``"Porter"`` for
    ``"Porter Jr."``) or write a name family first (``"Ming"`` for Yao Ming).

    Args:
        name: The folded incoming name.
        people: ``(person_id, folded first name, folded family name)`` of the team.

    Returns:
        The ids of the first reading that fits anyone, in *people* order.
    """
    bare = _NAME_SUFFIX.sub("", name)
    readings = [
        lambda _first, last: last == name,
        lambda _first, last: _NAME_SUFFIX.sub("", last) == bare,
        lambda first, _last: first == bare,
    ]
    abbreviated = re.match(r"^([^.\s]+)(?:\.\s*|\s+)(.+)$", name)
    if abbreviated:
        start, family = abbreviated[1], abbreviated[2]
        readings = [
            lambda first, last: last == family and first.startswith(start),
            lambda first, last: _NAME_SUFFIX.sub("", last) == _NAME_SUFFIX.sub("", family) and first.startswith(start),
            *readings,
        ]
    for fits in readings:
        ids = list(dict.fromkeys(pid for pid, first, last in people if fits(first, last)))
        if ids:
            return ids
    return []


def _box_score_names(raw_box: dict | None) -> tuple[dict[int, list[tuple[int, str, str]]], dict[int, str]]:
    people: dict[int, list[tuple[int, str, str]]] = {}
    firsts: dict[int, str] = {}
    bt = (raw_box or {}).get("boxScoreTraditional") or {}
    for side in ("homeTeam", "awayTeam"):
        team = bt.get(side) or {}
        for p in team.get("players") or []:
            if team.get("teamId") and p.get("personId"):
                firsts[int(p["personId"])] = _fold_name(p.get("firstName"))
                person = (int(p["personId"]), _fold_name(p.get("firstName")), _fold_name(p.get("familyName")))
                people.setdefault(int(team["teamId"]), []).append(person)
    return people, firsts


def _sub_name_map(
    rows: list[dict],
    raw_box: dict | None,
    *maps: dict[int, dict[str, list[int]]],
) -> dict[int, dict[str, list[int]]]:
    """The merged name *maps*, plus every incoming name of the game's substitutions they lack.

    A substitution names its incoming player only in the text, and the text does not always
    spell him as the box score or his own rows do. An unmatched name is looked up, in order:

    1. In the outgoing half of the team's other substitutions, which pair the feed's own spelling
       with a ``person_id``.
    2. By :func:`_loose_name_matches` on the box score roster and the names on his own rows (the
       box score carries current names: Enes Kanter's rows still say ``"Kanter"``).

    Args:
        rows: The game's pbp rows (``team_id``, ``person_id``, ``description``,
            ``is_substitution`` and, when present, ``player_name``).
        raw_box: Raw full-game ``boxscoretraditionalv3`` dict, or ``None``.
        *maps: Name maps to merge first (:func:`_merge_name_maps`).

    Returns:
        ``{team_id: {name: [person_id, ...]}}``. A name nobody fits stays absent.
    """
    merged = _merge_name_maps(*maps)
    people, firsts = _box_score_names(raw_box)

    outgoing: dict[int, dict[str, list[int]]] = {}
    subs = [r for r in rows if r["is_substitution"] and r["team_id"]]
    for r in rows:
        tid, pid = int(r["team_id"] or 0), int(r["person_id"] or 0)
        if not tid or not pid:
            continue
        alias = (pid, firsts.get(pid, ""), _fold_name(r.get("player_name")))
        if alias[2] and alias not in people.setdefault(tid, []):
            people[tid].append(alias)
        left = (
            re.search(r"\s+FOR\s+(.+)$", r["description"] or "", flags=re.IGNORECASE) if r["is_substitution"] else None
        )
        if left:
            ids = outgoing.setdefault(tid, {}).setdefault(_fold_name(left[1]), [])
            if pid not in ids:
                ids.append(pid)

    for r in subs:
        tid, name = int(r["team_id"]), _parse_sub_in_name(r["description"] or "")
        names = merged.setdefault(tid, {})
        if not name:
            continue
        # the feed writes "Robinson" for Thomas Robinson and for his teammate Glenn Robinson III
        ids = list(dict.fromkeys([*names.get(name, []), *outgoing.get(tid, {}).get(name, [])]))
        ids = ids or _loose_name_matches(name, people.get(tid, []))
        if ids:
            names[name] = ids
    return merged


def _quarter_box_rows(enhanced_pbp: pl.DataFrame) -> list[dict]:
    sort_col = "order_index" if "order_index" in enhanced_pbp.columns else "action_number"
    rows: list[dict] = (
        enhanced_pbp.sort(sort_col)
        .select(
            [
                "game_id",
                "action_number",
                "period",
                "seconds_remaining",
                "team_id",
                "person_id",
                "player_name",
                "player_name_i",
                "description",
                "is_substitution",
                *_event_kind_columns(enhanced_pbp),
                *[c for c in ("order_index",) if c in enhanced_pbp.columns],
            ]
        )
        .to_dicts()
    )
    return rows


def _quarter_box_name_map(
    rows: list[dict], period_boxscores: dict[int, dict], raw_box: dict | None, sides: tuple[int, int]
) -> dict[int, dict[str, list[int]]]:
    """Resolve substitutes from period boxes, actions and the full roster when available."""
    return _sub_name_map(
        rows,
        raw_box,
        _name_map_from_period_boxes(period_boxscores, sides),
        _name_map_from_pbp_actors(rows),
        _boxscore_name_map(raw_box) if raw_box else {},
    )


def _quarter_box_seed(
    on: list[int],
    pbp_seed: list[int | None],
    period_rows: list[dict],
    name_map: dict[int, dict[str, list[int]]],
    team_id: int,
) -> list[int | None]:
    """Prefer the exact range-box five unless the inferred lineup explains more plays."""
    if len(on) == 5:
        if set(on) != set(pbp_seed):
            wrong = _plays_off_the_floor(period_rows, name_map, on, team_id)
            if wrong and wrong > _plays_off_the_floor(period_rows, name_map, pbp_seed, team_id):
                return pbp_seed  # the box names players the period's own plays contradict
        return list(on)
    return pbp_seed


def _quarter_lineups(
    rows_by_period: dict[int, list[dict]],
    period_boxscores: dict[int, dict],
    starters: dict[int, list[int]],
    name_map: dict[int, dict[str, list[int]]],
    home_team_id: int,
    away_team_id: int,
) -> list[dict]:
    """Carry each team's closing five forward, reseed, then replay substitutions in order."""
    home5: list[int | None] = [None] * 5
    away5: list[int | None] = [None] * 5
    out_rows: list[dict] = []
    for period, period_rows in rows_by_period.items():
        # Infer both sides from the prior period before making any substitutions.
        home_pbp_seed = _period_starters(period_rows, home_team_id, name_map, home5)
        away_pbp_seed = _period_starters(period_rows, away_team_id, name_map, away5)
        if period == 1:  # the listed starters beat inference, as in players_on_court_from_pbp
            if len(starters.get(home_team_id, [])) == 5:
                home_pbp_seed = _seed_five(starters[home_team_id])
            if len(starters.get(away_team_id, [])) == 5:
                away_pbp_seed = _seed_five(starters[away_team_id])
        box = period_boxscores.get(period)
        on = _period_box_oncourt(box, (home_team_id, away_team_id)) if box is not None else {}
        home5 = _quarter_box_seed(on.get(home_team_id, []), home_pbp_seed, period_rows, name_map, home_team_id)
        away5 = _quarter_box_seed(on.get(away_team_id, []), away_pbp_seed, period_rows, name_map, away_team_id)
        out_rows += _walk_period(period_rows, name_map, home5, away5, home_team_id, away_team_id)
    return out_rows


def players_on_court_from_quarter_boxscores(
    enhanced_pbp: pl.DataFrame,
    period_boxscores: dict[int, dict],
    raw_box: dict | None = None,
    *,
    home_team_id: int,
    away_team_id: int,
) -> pl.DataFrame:
    """Reconstruct the 5-on-5 on-court lineup, seeding each period exactly where possible.

    This uses the same substitution walk, forward and backward filling, and sort order as
    :func:`players_on_court_from_pbp`. Each team starts a period with the five players identified
    by :func:`_period_box_oncourt` when possible. The inferred lineup wins if the box does not
    identify exactly five players or if the inferred lineup leaves fewer actions attributed to
    players off the floor (as in WNBA game 1020700066). Ties favor the box.

    For the fallback, the first period uses listed starters when available. Otherwise
    :func:`_period_starters` uses first appearances and carries over the previous period's
    closing lineup to fill gaps. Supply ``raw_box`` to identify substitutes who appear in
    neither a period-opening box nor a recorded action, such as a late bench player who
    records no stats. Without the full roster these substitutions may remain unresolved.

    Args:
        enhanced_pbp: Output of
            :func:`~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`.
            Must carry ``game_id``, ``action_number``, ``order_index``,
            ``period``, ``team_id``, ``person_id``, ``player_name``,
            ``player_name_i``, ``description``, ``is_substitution``.
        period_boxscores: ``{period: raw_boxscoretraditionalv3_range_payload}``
            — one entry per period, captured at that period's
            :func:`_period_start_range` window. A missing period key falls
            back to pbp seeding for that period only (never raises).
        raw_box: Optional raw full-game ``boxscoretraditionalv3`` payload (the
            same one :func:`players_on_court_from_pbp` and
            :func:`boxscore_home_away` consume) — supplies the full-roster
            name map described above, and the listed starters that seed the first
            period when its own box doesn't. ``None`` (default) falls back to
            resolving names from ``period_boxscores`` + pbp actors only, and to
            inferring the first period's five from its plays.
        home_team_id: Home team id (from :func:`boxscore_home_away`).
        away_team_id: Away team id (from :func:`boxscore_home_away`).

    Returns:
        :class:`polars.DataFrame` conforming to ``LINEUPS_SCHEMA``. Empty
        ``enhanced_pbp`` returns a zero-row frame (never raises).

    Example:
        Quick start::

            import json, pathlib
            from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
            from sportsdataverse.nba.nba_lineups import (
                boxscore_home_away, players_on_court_from_quarter_boxscores,
            )
            box = json.loads(pathlib.Path("boxscoretraditionalv3.json").read_text())
            pbp = json.loads(pathlib.Path("playbyplayv3.json").read_text())
            periods = json.loads(pathlib.Path("boxv3_periods.json").read_text())
            period_boxscores = {int(k): v for k, v in periods.items()}
            enh = enhanced_pbp_from_payload(pbp)
            home, away = boxscore_home_away(box)
            oc = players_on_court_from_quarter_boxscores(
                enh, period_boxscores, box, home_team_id=home, away_team_id=away
            )
            print(oc.shape)

        See Also:
            * `pbpstats`_ -- reference implementation of the boxscore-range
              period-starter narrowing this function mirrors
            * `hoopR`_ -- R package providing equivalent lineup utilities
            * `nba_api`_ -- reference Python client for stats.nba.com

        .. _pbpstats: https://github.com/dblackrun/pbpstats
        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
    """
    if enhanced_pbp is None or enhanced_pbp.is_empty():
        return pl.DataFrame(schema=LINEUPS_SCHEMA)

    rows = _quarter_box_rows(enhanced_pbp)
    name_map = _quarter_box_name_map(rows, period_boxscores, raw_box, (home_team_id, away_team_id))
    rows_by_period = _group_periods(rows)
    starters = _starters_from_boxscore_v3(raw_box) if raw_box else {}
    out_rows = _quarter_lineups(rows_by_period, period_boxscores, starters, name_map, home_team_id, away_team_id)
    ordered_rows = [row for period_rows in rows_by_period.values() for row in period_rows]
    _seat_by_minutes(out_rows, ordered_rows, raw_box, home_team_id, away_team_id)
    return _finish_lineups(out_rows)


def nba_on_court(
    game_id: str,
    league_id: str = "00",
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Fetch and reconstruct the 5-on-5 on-court lineup for every play-by-play action.

    Makes three live network calls (play-by-play v3, game rotation, boxscore
    traditional v3), then chains
    :func:`~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`,
    :func:`parse_rotation_resultsets`, :func:`boxscore_home_away`, and
    :func:`players_on_court_from_rotation` to build a tidy lineup frame.

    The three module-level fetchers (:func:`_fetch_pbp`, :func:`_fetch_rotation`,
    :func:`_fetch_box`) are monkeypatchable for offline tests.

    Args:
        game_id: Ten-character NBA game identifier (e.g. ``"0022200001"``).
        league_id: League identifier (default ``"00"`` for NBA).  In Phase 1,
            only ``nba_gamerotation`` forwards ``league_id``; ``playbyplayv3``
            and ``boxscoretraditionalv3`` have no ``league_id`` parameter, so
            a non-``"00"`` value does not change the pbp or boxscore output.
            Full WNBA/G-League support is a later phase.
        return_as_pandas: If ``True``, return a :class:`pandas.DataFrame`
            instead of :class:`polars.DataFrame`.

    Returns:
        Polars (or pandas) DataFrame with schema ``LINEUPS_SCHEMA``, one row
        per play-by-play action.  Never raises — empty/malformed payloads
        return a zero-row frame.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_lineups import nba_on_court
            df = nba_on_court("0022200001")
            print(df.shape)

        Pandas output::

            df_pd = nba_on_court("0022200001", return_as_pandas=True)
            print(type(df_pd))

        See Also:
            * `hoopR`_ -- R package providing equivalent lineup utilities
            * `nba_api`_ -- reference Python client for stats.nba.com

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
    """
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload

    raw_pbp = _fetch_pbp(game_id, league_id)
    raw_rot = _fetch_rotation(game_id, league_id)
    raw_box = _fetch_box(game_id, league_id)

    enh = enhanced_pbp_from_payload(raw_pbp, league_id=league_id)
    rot = parse_rotation_resultsets(raw_rot)
    home, away = boxscore_home_away(raw_box)

    df = _on_court_rotation_else_pbp(enh, rot, raw_box, home_team_id=home, away_team_id=away, league_id=league_id)
    if return_as_pandas:
        return _as_pandas(df)
    return df


def lineup_join_keys(pbp: pl.DataFrame, lineups: pl.DataFrame) -> list[str]:
    """The keys that join a ``game_lineups`` frame to its pbp: ``order_index`` when it lines up, else ``action_number``.

    ``action_number`` repeats on paired events (block + miss, steal + turnover), so a raw join on it
    multiplies a pair's rows. ``order_index`` is the pbp row key, but it moves when the
    order repairs change, so it is used only when the lineup frame carries it on every row and every
    pbp row of a game the lineups cover finds a lineup row at its ``order_index`` with its own
    ``action_number`` (both releases built by the same code). The pbp may be a subset of the lineup
    rows (EPV keeps only rows inside a possession) and may hold games the lineups lack. The check
    cannot see two rows of one pair swapped, which is harmless: a pair shares its clock, so its ten.
    Releases built before the lineups carried it fall back to ``action_number``; a release that carries
    it but does not line up falls back with a logged warning naming the first game.

    Args:
        pbp: The play-by-play frame, with ``game_id`` and ``action_number`` (and ``order_index``) cast
            to the lineup frame's dtypes.
        lineups: The ``game_lineups`` frame (:data:`~sportsdataverse.nba.nba_pbp_constants.LINEUPS_SCHEMA`).

    Returns:
        list[str]: ``["game_id", "order_index"]`` or ``["game_id", "action_number"]``.

    Example:
        Join a same-build lineup release to its pbp::

            from sportsdataverse.nba.nba_lineups import lineup_join_keys
            keys = lineup_join_keys(pbp, lineups)
            joined = pbp.join(lineups.unique(keys), on=keys, how="left")

    See Also:
        * `hoopR`_ / `wehoop`_ — the R packages read the on-court slots off the pbp itself.

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    fallback = ["game_id", "action_number"]
    if lineups.is_empty() or any("order_index" not in f.columns for f in (pbp, lineups)):
        return fallback
    if lineups["order_index"].null_count():
        game = lineups.filter(pl.col("order_index").is_null())["game_id"][0]
        logger.warning("lineup_join_keys: order_index is null in game %s; joining on action_number", game)
        return fallback
    pairs = (
        pbp.select("game_id", "order_index", pl.col("action_number").alias("_pbp_action"))
        .join(lineups.select("game_id").unique(), on="game_id", how="semi")
        .join(
            lineups.select("game_id", "order_index", "action_number").unique(["game_id", "order_index"]),
            on=["game_id", "order_index"],
            how="left",
        )
    )
    if pairs.is_empty():
        return fallback
    bad = pairs.filter(pl.col("action_number").is_null() | (pl.col("action_number") != pl.col("_pbp_action")))
    if bad.height:
        # a different build: name it, since the fallback otherwise reproduces the old join silently
        logger.warning(
            "lineup_join_keys: %d pbp row(s) do not line up with the lineups' order_index (first: game %s); "
            "joining on action_number",
            bad.height,
            bad["game_id"][0],
        )
        return fallback
    return ["game_id", "order_index"]
