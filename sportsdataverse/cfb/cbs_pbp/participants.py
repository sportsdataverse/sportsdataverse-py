"""CBS NAPI college-football plays -> the wide ``participants=`` frame ``CFBPlayProcess`` joins.

CBS types every snap into ``subplays`` that name each actor with **CBS's own** player id and a
short name (``"S. Alexander"``): rusher, passer, receiver, kicker, punter, returner, sacker,
interceptor, fumbler and fair-catcher. The adapter used to discard them and hand the processor
the caller's frame, so every structured role was lost and only the text was regexed. This
module rebuilds them in the shape :func:`sportsdataverse.football.play_participants._pivot_wide`
emits for ESPN, keyed by the play id the adapter assigns, with ESPN's own participant type
names (``rusher``, ``sacked_by``, ``pass_defender``, ``pat_scorer``, ...).

Roles CBS states only in the text are parsed from it, under the same ESPN names:

* ``tackler`` / ``assisted_by`` -- "Tackled by Z.Brown; K.Sabb at FSU 43". One name is a solo
  ``tackler``; two are two ``assisted_by`` and no ``tackler``, which is how ESPN's college feed
  encodes a shared tackle. A team name ("Tackled by UK") credits no player. Only the text
  before the first ``PENALTY`` is read, as in ``cfb_ncaa_pbp._tacklers``.
* ``penalized`` -- "PENALTY on UK-C.Works": the first accepted foul's player (ESPN never lists
  two), else the first one named. A team-only foul ("PENALTY on VAN-VAN") credits no player.
* ``forced_by`` / ``recoverer`` / ``fumbler`` -- "FUMBLES forced by", "RECOVERED by AUB-K.Faulk".
* ``receiver`` on an incompletion -- "Pass incomplete intended for R.Wingo", the target ESPN
  lists as the receiver.

**Ids.** A CBS player id is not an ESPN athlete id, so it never reaches ``athlete_id``: with
no map every id is null and the names carry the roles. An id-map row may carry a
``cbs_espn_athlete_ids`` mapping (:data:`ATHLETE_MAP_KEY`, CBS id -> ESPN id); a subplay
actor it resolves gets the ESPN id, every other id stays null. No producer writes that map
yet, so today the frame is name-only.
"""

from __future__ import annotations

import re
from typing import Any
from collections.abc import Iterable, Mapping, Sequence

import polars as pl

from sportsdataverse.dl_utils import underscore
from sportsdataverse.football.cbs_common import _as_ruled, _norm_text, _subplay_body

#: Key on the id-map row holding ``{cbs player id: espn athlete id}``. Absent today.
ATHLETE_MAP_KEY = "cbs_espn_athlete_ids"

#: Subplay body id field -> ESPN participant type, for every subplay kind that names one.
#: ``returned_by`` is resolved per kind in :func:`_role_of`.
_ROLE_BY_FIELD = {
    "rusher": "rusher",
    "passer": "passer",
    "receiver": "receiver",
    "kicker": "kicker",
    "punter": "punter",
    "sacked_by": "sackedBy",
    "intercepted_by": "passDefender",
    "caught_by": "returner",
    "fumbled_by": "fumbler",
}
#: A folded try's actors, as ESPN files them on the touchdown row.
_TRY_ROLE = {"kicker": "patScorer", "rusher": "patScorer", "receiver": "patScorer", "passer": "patPasser"}

#: One CBS text name: initials then a surname ("S.Alexander", "C.J.Smith", "R.Coleman-Williams").
_NAME = r"(?:[A-Z]\.)+\s?[A-Z][A-Za-z'\-]+(?:\s(?:Jr|Sr)\.?|\s(?:II|III|IV))?"
_TACKLE_RE = re.compile(rf"(?i:tackled by)\s+((?:{_NAME})(?:\s*;?\s*{_NAME})*)")
_NAME_RE = re.compile(_NAME)
_PENALTY_RE = re.compile(rf"PENALTY on [A-Z&]+-({_NAME})\b([^.]*?\b(accepted|declined|offsetting)\b)?")
_FORCED_RE = re.compile(rf"forced by ({_NAME})")
_RECOVERED_RE = re.compile(rf"RECOVERED by [A-Z&]+-({_NAME})")
_FUMBLER_RE = re.compile(rf"({_NAME}) FUMBLES")
_TARGET_RE = re.compile(rf"(?i:incomplete intended for)\s+({_NAME})")

_LONG_SCHEMA = {
    "game_id": pl.Int64,
    "play_id": pl.Utf8,
    "athlete_id": pl.Utf8,
    "athlete_ref": pl.Utf8,
    "position_id": pl.Utf8,
    "participant_type": pl.Utf8,
    "player_name": pl.Utf8,
}


def _display(name: str | None) -> str | None:
    """One spelling for both CBS forms: text ``"S.Alexander"`` and subplay ``"S. Alexander"``."""
    text = re.sub(r"\s+", " ", str(name or "")).strip()
    if not text:
        return None
    return re.sub(r"^((?:[A-Z]\.)+)\s*(?=[A-Z])", r"\1 ", text)


def _role_of(kind: str, field: str) -> str | None:
    """ESPN participant type for one subplay id field, or None when ESPN lists no such role."""
    if field == "returned_by":
        if kind in ("KickReturn", "PuntReturn"):
            return "returner"
        if kind == "FumbleReturn":
            return "recoverer"
        return None  # an interception return repeats the interceptor
    return _ROLE_BY_FIELD.get(field)


def _subplay_actors(subplays: Sequence[Mapping[str, Any]], try_row: bool) -> list[tuple[str, str, str]]:
    """``(espn type, cbs id, name)`` for every actor CBS's subplays name, in subplay order."""
    out: list[tuple[str, str, str]] = []
    for subplay in subplays:
        kind = str(subplay.get("type") or "")
        body = _subplay_body(subplay)
        for field, value in body.items():
            if f"{field}_name" not in body:
                continue
            role = _TRY_ROLE.get(field) if try_row else _role_of(kind, field)
            name = _display(body.get(f"{field}_name"))
            cbs_id = str(value or "").strip()
            if role and name and cbs_id not in ("", "0"):
                out.append((role, cbs_id, name))
    return out


def _scorer(subplays: Sequence[Mapping[str, Any]]) -> tuple[str, str] | None:
    """``(cbs id, name)`` of the last ball-carrier on a touchdown: rusher, receiver or returner."""
    found: tuple[str, str] | None = None
    for subplay in subplays:
        body = _subplay_body(subplay)
        for field in ("returned_by", "receiver", "rusher"):
            cbs_id, name = str(body.get(field) or "").strip(), _display(body.get(f"{field}_name"))
            if cbs_id not in ("", "0") and name:
                found = (cbs_id, name)
                break
    return found


def _penalized(text: str) -> str | None:
    """The player on the first accepted foul, else on the first foul named; None for a team foul."""
    fouls = [(m.group(1), (m.group(3) or "").lower()) for m in _PENALTY_RE.finditer(text)]
    accepted = [name for name, ruling in fouls if ruling == "accepted"]
    pick = accepted[0] if accepted else (fouls[0][0] if fouls else None)
    return _display(pick)


def _text_actors(text: str) -> list[tuple[str, str]]:
    """``(espn type, name)`` for the roles CBS states only in the play text."""
    out: list[tuple[str, str]] = []
    before = text.split("PENALTY")[0]  # the play's own tacklers, not a foul's aftermath
    tackle = _TACKLE_RE.search(before)
    tacklers = [_display(n) for n in _NAME_RE.findall(tackle.group(1))] if tackle else []
    if len(tacklers) == 1:
        out.append(("tackler", str(tacklers[0])))
    else:
        out.extend(("assistedBy", str(n)) for n in tacklers[:2])
    for role, pattern in (("fumbler", _FUMBLER_RE), ("forcedBy", _FORCED_RE), ("recoverer", _RECOVERED_RE)):
        match = pattern.search(text)
        if match:
            out.append((role, str(_display(match.group(1)))))
    target = _TARGET_RE.search(before)
    if target:
        out.append(("receiver", str(_display(target.group(1)))))
    penalized = _penalized(text)
    if penalized:
        out.append(("penalized", penalized))
    return out


def _play_rows(
    game_id: int,
    play_id: str,
    play: Mapping[str, Any],
    kind: str,
    touchdown: bool,
    athlete_ids: Mapping[str, str],
) -> list[dict[str, Any]]:
    """Long participant rows for one CBS play folded onto ESPN row ``play_id``."""
    subplays = [s for s in ((play.get("subplays") or {}).get("subplay") or []) if isinstance(s, Mapping)]
    actors: list[tuple[str, str | None, str]] = list(_subplay_actors(subplays, kind == "try"))
    if kind == "play":
        if touchdown:
            scorer = _scorer(subplays)
            if scorer:
                actors.append(("scorer", scorer[0], scorer[1]))
        named = {(role, name) for role, _, name in actors}
        for role, name in _text_actors(_as_ruled(_norm_text(play.get("description")))):
            if (role, name) not in named and not (role == "receiver" and any(r == "receiver" for r, _ in named)):
                actors.append((role, None, name))
                named.add((role, name))
    return [
        {
            "game_id": int(game_id),
            "play_id": str(play_id),
            "athlete_id": athlete_ids.get(cbs_id) if cbs_id else None,
            "athlete_ref": None,
            "position_id": None,
            "participant_type": underscore(role),
            "player_name": name,
        }
        for role, cbs_id, name in actors
    ]


def _cbs_participants(
    game_id: int,
    collected: Iterable[tuple[Mapping[str, Any], Mapping[str, Any], str, bool]],
    athlete_ids: Mapping[str, Any] | None = None,
) -> pl.DataFrame:
    """The wide ``participants=`` frame for one adapted CBS game.

    Args:
        game_id: the ESPN event id stamped on every row.
        collected: ``(emitted ESPN row, CBS play, kind, touchdown)`` per CBS play, as the
            adapter folded it -- ``kind`` is ``"play"`` for a row of its own and ``"try"`` for a
            point-after folded into its touchdown. The ESPN row's ``id`` is the join key.
        athlete_ids: ``{cbs player id: espn athlete id}`` (:data:`ATHLETE_MAP_KEY`); None or
            empty leaves every id null.

    Returns:
        The frame :func:`sportsdataverse.football.play_participants.play_participants_from_items`
        returns (``game_id``, Int64 ``play_id``, ``{type}_player_name`` / ``_player_id`` /
        ``_position_id`` and the ``_player_names`` / ``_player_ids`` lists), or an empty frame
        when no play names an actor.
    """
    from sportsdataverse.football.play_participants import _EMPTY_SCHEMA, _pivot_wide

    # A caller can supply integer and text keys for one CBS athlete. Never
    # resolve conflicting ESPN ids by insertion order.
    candidates: dict[str, set[str]] = {}
    for key, value in (athlete_ids or {}).items():
        if key is not None and value is not None:
            candidates.setdefault(str(key), set()).add(str(value))
    id_map = {key: next(iter(ids)) for key, ids in candidates.items() if len(ids) == 1}
    rows: list[dict[str, Any]] = []
    for row, play, kind, touchdown in collected:
        rows.extend(_play_rows(game_id, str(row["id"]), play, kind, touchdown, id_map))
    long = pl.DataFrame(rows, schema=_LONG_SCHEMA).unique(
        subset=["play_id", "participant_type", "player_name", "athlete_id"], keep="first", maintain_order=True
    )
    if long.is_empty():
        return pl.DataFrame(schema=_EMPTY_SCHEMA)
    return _pivot_wide(long)
