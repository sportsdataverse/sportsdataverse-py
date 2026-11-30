"""Yahoo shangrila play text -> an ESPN-shaped per-play participants frame.

Yahoo writes every actor of a play as an id placeholder (``"[ncaaf.p.334576] passed to
[ncaaf.p.462857] for 14 yard gain, tackled by [ncaaf.p.415705]"``) and lists the players, with
their jersey (``uniformNumber``) and position, in the game's two lineups. The summary adapter
(:mod:`.to_espn_summary`) resolves the placeholders to names and keeps nothing else; this module
reads the role of each placeholder off the clause around it and emits the frame
:func:`sportsdataverse.football.play_participants.coalesce_participants` joins, keyed by the
ESPN play id the adapter assigns (``{espn_event_id}{playId:04d}``; a try is folded into its
touchdown, so its actors land on the touchdown's id).

Roles use ESPN's participant vocabulary and ESPN's encoding, measured on the ESPN feed of the
same games:

* **Passing:** ``passer`` + ``receiver`` (an incompletion's target too), ``sackedBy`` on a sack.
* **Interception:** ``passDefender`` and ``returner`` for the interceptor.
* **Tackles:** one tackler is a ``tackler``; two are two ``assistedBy`` with no tackler, which is
  how ESPN encodes a shared tackle in college football (``cfb_tackle_encoding.md``).
* **Scores:** a touchdown's carrier is also its ``scorer``; a made PAT is the ``patScorer``, a
  two-point try a ``patPasser`` and (when converted) a ``patScorer``.
* **Not stated by Yahoo:** the kickoff kicker ("Alabama kicked off") and the penalized player
  ("Auburn committed 5 yard penalty") are team-only in the text, so those roles never appear.

**Ids.** Yahoo's player ids are not ESPN athlete ids: ``{type}_player_id`` stays null (the id
map carries no player crosswalk), and the Yahoo id is kept apart in ``{type}_yahoo_id``.
``{type}_player_jersey`` (Utf8) and ``{type}_player_position`` (ESPN's abbreviation) come from
the lineups; ``{type}_position_id`` carries the matching ESPN position id, which is what
:mod:`sportsdataverse.football.positions` and the usage box read.
"""

from __future__ import annotations

import re
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import polars as pl

from sportsdataverse.football.play_participants import _pivot_wide
from sportsdataverse.football.positions import position_abbr

#: One Yahoo player placeholder; group 1 is the bare id (``ncaaf.p.334576``).
_P = r"\[(ncaaf\.p\.\d+)\]"

#: Stands in for the tackle clause's roles, which depend on how many players it names.
_TACKLE = "_tackle"
#: ``(pattern, roles)``: each capture group's ESPN participant type, in group order; ``None``
#: skips a group (a player another rule already gives this role). Applied to every non-try
#: row; a player can match several rules (an interceptor is ``passDefender`` and ``returner``).
_PLAY_RULES: Tuple[Tuple[re.Pattern[str], Tuple[Optional[str], ...]], ...] = (
    (re.compile(_P + r" passed to " + _P), ("passer", "receiver")),
    (re.compile(_P + r" incomplete pass(?: intended for " + _P + ")?"), ("passer", "receiver")),
    (re.compile(_P + r" pass intercepted"), ("passer",)),
    # "[DB] intercepted [QB] for 16 yards": the second player is the passer again
    (re.compile(_P + r" intercepted " + _P), ("passDefender", None)),
    (re.compile(_P + r" intercepted " + _P), ("returner", None)),
    (re.compile(_P + r" rushed\b"), ("rusher",)),
    (re.compile(_P + r" sacked by " + _P + r"(?: and " + _P + ")?"), ("passer", "sackedBy", "sackedBy")),
    (re.compile(_P + r" punted\b"), ("punter",)),
    (re.compile(_P + r" returned (?:punt|kickoff)"), ("returner",)),
    (re.compile(_P + r" (?:kicked|missed) an? \d+-yard field goal"), ("kicker",)),
    (re.compile(_P + r" kicked an? \d+-yard field goal"), ("scorer",)),
    (re.compile(_P + r" fumbled\b"), ("fumbler",)),
    (re.compile(r"forced by " + _P), ("forcedBy",)),
    (re.compile(_P + r" recovered fumble"), ("recoverer",)),
    (re.compile(r"tackled by " + _P + r"(?: and " + _P + ")?"), (_TACKLE, _TACKLE)),
)
#: Rows Yahoo files as a separate try; their actors go on the touchdown they were folded into.
_TRY_RULES: Tuple[Tuple[re.Pattern[str], Tuple[Optional[str], ...]], ...] = (
    (re.compile(_P + r" made PAT\b|" + _P + r" PAT is good"), ("patScorer", "patScorer")),
    (re.compile(_P + r" pass to " + _P), ("patPasser", "patScorer")),
    (re.compile(_P + r" pass attempt"), ("patPasser",)),
    (re.compile(_P + r" run\b"), ("patScorer",)),
)
_TRY_KINDS = frozenset({"EXTRA_POINT_ATTEMPT", "TWO_POINT_PASS", "TWO_POINT_RUSH", "TWO_POINT_ATTEMPT"})
_TRY_FAILED_RE = re.compile(r"(?i)\battempt failed\b")
#: Roles that carry the ball, so the one whose sentence ends in "touchdown" scored it. The
#: interceptor is both ``passDefender`` and ``returner``; one is enough.
_CARRIERS = frozenset({"receiver", "rusher", "returner", "recoverer"})
_SENTENCE_END = re.compile(r"\.\s|$")
_PLACEHOLDER_RE = re.compile(_P)

#: Yahoo ``positionIds[0]`` -> ESPN position id (:data:`...football.positions.POSITIONS`), from
#: the 57 ``footballPositions`` every shangrila CFB payload lists. Yahoo's own abbreviations are
#: not usable (``LO`` is both a left tackle and a left outside linebacker). The four with no ESPN
#: equivalent (``SLOT_BACK``, ``SPECIAL_TEAMS``, ``ATHLETE``, ``UNDEFINED_POSITION``) are absent,
#: so they resolve to null rather than a guess; ``KICKER_PUNTER`` is decided by the role.
_YAHOO_POSITION_TO_ESPN: Dict[str, int] = {
    "WIDE_RECEIVER": 1,
    "LEFT_OFFENSIVE_TACKLE": 2,
    "LEFT_OFFENSIVE_GUARD": 3,
    "CENTER": 4,
    "RIGHT_OFFENSIVE_GUARD": 5,
    "RIGHT_OFFENSIVE_TACKLE": 6,
    "TIGHT_END": 7,
    "QUARTERBACK": 8,
    "RUNNING_BACK": 9,
    "FULLBACK": 10,
    "LEFT_DEFENSIVE_END": 11,
    "NOSE_TACKLE": 12,
    "RIGHT_DEFENSIVE_END": 13,
    "LEFT_OUTSIDE_LINEBACKER": 14,
    "LEFT_INSIDE_LINEBACKER": 15,
    "RIGHT_INSIDE_LINEBACKER": 16,
    "RIGHT_OUTSIDE_LINEBACKER": 17,
    "LEFT_CORNERBACK": 18,
    "RIGHT_CORNERBACK": 19,
    "STRONG_SAFETY": 20,
    "FREE_SAFETY": 21,
    "KICKER": 22,
    "KICKER_FG": 22,
    "KICKER_KO": 22,
    "PUNTER": 23,
    "LEFT_DEFENSIVE_TACKLE": 24,
    "RIGHT_DEFENSIVE_TACKLE": 25,
    "WEAKSIDE_LINEBACKER": 26,
    "MIDDLE_LINEBACKER": 27,
    "STRONGSIDE_LINEBACKER": 28,
    "CORNERBACK": 29,
    "LINEBACKER": 30,
    "DEFENSIVE_END": 31,
    "DEFENSIVE_TACKLE": 32,
    "DEFENSIVE_BACK": 35,
    "SAFETY": 36,
    "DEFENSIVE_LINEMAN": 37,
    "LONG_SNAPPER": 39,
    "OFFENSIVE_LINEMAN": 45,
    "OFFENSIVE_TACKLE": 46,
    "OFFENSIVE_GUARD": 47,
    "GUARD": 73,
    "TACKLE": 74,
    "PUNT_RETURNER": 76,
    "KICK_RETURNER": 77,
    "HOLDER": 79,
    "INSIDE_LINEBACKER": 90,
    "HALFBACK": 101,
    "LEFT_LINEBACKER": 105,
    "RIGHT_LINEBACKER": 106,
    "OUTSIDE_LINEBACKER": 107,
    "EDGE": 264,
}

_LONG_SCHEMA: Dict[str, Any] = {
    "game_id": pl.Int64,
    "play_id": pl.Utf8,
    "athlete_id": pl.Utf8,
    "position_id": pl.Utf8,
    "participant_type": pl.Utf8,
    "player_name": pl.Utf8,
    "jersey": pl.Utf8,
    "yahoo_player_id": pl.Utf8,
}


def _lineup_details(game: Mapping[str, Any]) -> Dict[str, Dict[str, Optional[str]]]:
    """Yahoo player id -> ``{name, jersey, position}`` (position = Yahoo ``positionIds[0]``)."""
    out: Dict[str, Dict[str, Optional[str]]] = {}
    for side in ("homeTeamLineup", "awayTeamLineup"):
        for entry in game.get(side) or []:
            player = (entry or {}).get("player") or {}
            pid = player.get("playerId")
            if not pid:
                continue
            jersey = player.get("uniformNumber")
            positions = player.get("positionIds") or []
            out[str(pid)] = {
                "name": player.get("displayName"),
                "jersey": (str(jersey).strip() or None) if jersey is not None else None,
                "position": str(positions[0]) if positions else None,
            }
    return out


def _espn_position_id(yahoo_position: Optional[str], role: str) -> Optional[int]:
    """ESPN position id for a Yahoo position; ``KICKER_PUNTER`` is a punter only when punting."""
    if yahoo_position == "KICKER_PUNTER":
        return 23 if role == "punter" else 22
    return _YAHOO_POSITION_TO_ESPN.get(yahoo_position or "")


def _tackle_roles(match: re.Match[str]) -> List[Tuple[str, str, int]]:
    """``tackled by A`` -> A the ``tackler``; ``tackled by A and B`` -> both ``assistedBy`` (ESPN's CFB shared tackle)."""
    first, second = match.group(1), match.group(2)
    if second is None:
        return [("tackler", first, match.start(1))]
    return [("assistedBy", first, match.start(1)), ("assistedBy", second, match.start(2))]


def _apply_rules(
    text: str, rules: Sequence[Tuple[re.Pattern[str], Tuple[Optional[str], ...]]]
) -> List[Tuple[str, str, int]]:
    """Every ``(role, yahoo_id, offset)`` the rules find in ``text``, in text order."""
    found: List[Tuple[str, str, int]] = []
    for pattern, roles in rules:
        for match in pattern.finditer(text):
            if roles[0] == _TACKLE:
                found.extend(_tackle_roles(match))
                continue
            for group, role in enumerate(roles, start=1):
                pid = match.group(group) if group <= (pattern.groups or 0) else None
                if role is not None and pid is not None:
                    found.append((role, pid, match.start(group)))
    return sorted(found, key=lambda r: r[2])


def _scorer(text: str, found: Sequence[Tuple[str, str, int]]) -> Optional[Tuple[str, str, int]]:
    """The carrier whose own sentence ends in a touchdown (the receiver, not the passer; the recoverer of a fumble)."""
    for role, pid, offset in found:
        if role not in _CARRIERS:
            continue
        rest = text[offset:]
        end = _SENTENCE_END.search(rest)
        if "touchdown" in rest[: end.start() if end else len(rest)].lower():
            return ("scorer", pid, offset)
    return None


def _play_roles(text: str, kind: str) -> List[Tuple[str, str]]:
    """``(ESPN participant type, Yahoo player id)`` pairs one Yahoo row states, in ESPN's order of appearance.

    Args:
        text: the row's raw ``text``, placeholders unresolved.
        kind: the row's ``playTypeId``; a try (PAT / two-point) reads only its try roles.

    Returns:
        The pairs, each once ("[p] fumbled. [p] fumbled" is one fumbler); a player given two roles
        (an interceptor who returns the ball) appears once per role.
    """
    if kind in _TRY_KINDS:
        found = _apply_rules(text, _TRY_RULES)
        if _TRY_FAILED_RE.search(text):
            found = [r for r in found if r[0] != "patScorer"]
    else:
        found = _apply_rules(text, _PLAY_RULES)
        scorer = _scorer(text, found)
        if scorer is not None:
            # stable sort: the scorer follows the carrier it shares an offset with, as ESPN lists them
            found = sorted([*found, scorer], key=lambda r: r[2])
    return list(dict.fromkeys((role, pid) for role, pid, _ in found))


def _long_rows(
    plays: Iterable[Mapping[str, Any]],
    play_ids: Mapping[str, str],
    lineup: Mapping[str, Mapping[str, Optional[str]]],
    game_id: int,
) -> List[Dict[str, Any]]:
    """One row per (play, role, player), keyed by the ESPN play id the adapter emitted for the row."""
    rows: List[Dict[str, Any]] = []
    for play in plays:
        espn_play_id = play_ids.get(str(play.get("playId")))
        if espn_play_id is None:
            continue
        for role, pid in _play_roles(str(play.get("text") or ""), str(play.get("playTypeId") or "")):
            details = lineup.get(pid) or {}
            position_id = _espn_position_id(details.get("position"), role)
            rows.append(
                {
                    "game_id": int(game_id),
                    "play_id": str(espn_play_id),
                    "athlete_id": None,  # Yahoo ids are not ESPN ids; the id map has no player crosswalk
                    "position_id": None if position_id is None else str(position_id),
                    "participant_type": _underscore_type(role),
                    "player_name": details.get("name"),
                    "jersey": details.get("jersey"),
                    "yahoo_player_id": pid,
                }
            )
    return rows


def _underscore_type(role: str) -> str:
    """ESPN's camelCase participant type -> the ``{type}`` prefix ``_pivot_wide`` writes (``assistedBy`` -> ``assisted_by``)."""
    return re.sub(r"(?<!^)(?=[A-Z])", "_", role).lower()


def _yahoo_participants(game: Mapping[str, Any], play_ids: Mapping[str, str], game_id: int) -> pl.DataFrame:
    """The participants frame for one Yahoo game, in the shape ``coalesce_participants`` joins.

    Args:
        game: The shangrila game object (``playByPlay`` plus ``homeTeamLineup`` / ``awayTeamLineup``).
        play_ids: Yahoo ``playId`` (as text) -> the ESPN play id the summary adapter emitted for that
            row; a try maps to its touchdown's id (:func:`.to_espn_summary._yahoo_to_espn_summary`
            fills it through ``play_ids=``).
        game_id: The ESPN event id.

    Returns:
        One row per play with an actor, keyed ``game_id`` / ``play_id`` (Int64), with the
        ``_pivot_wide`` families per ESPN participant type (``{type}_player_name`` / ``_player_id``
        (always null) / ``_position_id`` and the ``_player_names`` / ``_player_ids`` lists) plus
        ``{type}_player_jersey``, ``{type}_player_position`` and ``{type}_yahoo_id`` for the
        first player of each type. Zero rows when the text names no actor.
    """
    lineup = _lineup_details(game)
    long = pl.DataFrame(_long_rows(game.get("playByPlay") or [], play_ids, lineup, game_id), schema=_LONG_SCHEMA)
    if long.height == 0:
        return pl.DataFrame(schema={"game_id": pl.Int64, "play_id": pl.Int64})
    wide = _pivot_wide(long.drop("jersey", "yahoo_player_id"))
    first = long.unique(subset=["play_id", "participant_type"], keep="first", maintain_order=True).with_columns(
        position=pl.col("position_id").map_elements(position_abbr, return_dtype=pl.Utf8),
        play_id=pl.col("play_id").cast(pl.Int64),
    )
    for value, suffix in (
        ("jersey", "player_jersey"),
        ("position", "player_position"),
        ("yahoo_player_id", "yahoo_id"),
    ):
        extra = first.pivot(
            on="participant_type", index=["game_id", "play_id"], values=value, aggregate_function="first"
        )
        extra = extra.rename({c: f"{c}_{suffix}" for c in extra.columns if c not in ("game_id", "play_id")})
        wide = wide.join(extra, on=["game_id", "play_id"], how="left")
    return wide


def _unassigned_placeholders(game: Mapping[str, Any], play_ids: Mapping[str, str]) -> int:
    """How many player placeholders on emitted rows no role rule claimed: a text form the grammar does not know yet."""
    missed = 0
    for play in game.get("playByPlay") or []:
        if play_ids.get(str(play.get("playId"))) is None:
            continue
        text = str(play.get("text") or "")
        claimed = {pid for _, pid in _play_roles(text, str(play.get("playTypeId") or ""))}
        missed += sum(1 for pid in _PLACEHOLDER_RE.findall(text) if pid not in claimed)
    return missed
