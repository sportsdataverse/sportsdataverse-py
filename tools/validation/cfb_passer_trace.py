"""Trace contested CFB passers across ESPN drive plays and NCAA scorebooks.

Run python -m tools.validation.cfb_passer_trace ESPN/cfb/json/raw NCAA/mfb/json.
Only the independently checked game, team name and play crosswalk is an input.
No source can be used to assign player credit automatically.
"""

from __future__ import annotations

import argparse
import gzip
import zlib
import json
import re
from collections import Counter
from pathlib import Path

# ESPN game, NCAA contest, offense IDs and names, and unresolved ESPN play keys
# within the NCAA archive (2013 onwards). Never infer offense by home/away.
_CROSSWALK = (
    (400869336, 200562, 2050, "Ball St.", [400869336101849907]),
    (
        400950579,
        61559,
        16,
        "Sacramento St.",
        [
            400950579103944921,
            400950579103944923,
            400950579104849910,
            400950579104849912,
            400950579104849913,
        ],
    ),
    (
        401012765,
        1521810,
        30,
        "Southern California",
        [
            401012765104967604,
            401012765104967606,
            401012765104967607,
            401012765104967608,
        ],
    ),
    (
        401249031,
        1977250,
        21,
        "San Diego St.",
        [
            401249031102868503,
            401249031102895002,
            401249031103849924,
            401249031103868507,
            401249031103895015,
        ],
    ),
)


def _whole(value: object) -> bool:
    return type(value) is int


def _signature(play: dict) -> tuple[str | None, tuple]:
    start = play["start"]
    down, distance = start["down"], start["distance"]
    period, yards = play["period"]["number"], play["statYardage"]
    if not all(map(_whole, (period, down, distance, yards))) or period < 1 or not 1 <= down <= 4 or distance < 0:
        raise ValueError(f"Incomplete ESPN pass state for {play['id']}")
    complete = {"Pass Reception": True, "Pass Incompletion": False}[play["type"]["text"]]
    # Midfield alone needs no side. Do not compare a bare yard number on another spot.
    spot = (start.get("possessionText") or "").split()
    if spot == ["50"]:
        side, line = None, 50
    elif len(spot) == 2 and spot[1].isascii() and spot[1].isdigit() and 0 < int(spot[1]) <= 50:
        side, line = spot[0], int(spot[1])
    else:
        raise ValueError(f"Invalid possession spot for {play['id']}")
    return side, (down, distance, line, complete, yards)


def _credit_gap(row: dict) -> str | None:
    """Only apply text vetoes to the same pass state. Never derive a player from free text."""
    passer = row.get("passer")
    if not isinstance(passer, str) or passer.strip().casefold() in {"", "team", "unknown", "n/a", "null", "none"}:
        return "missing_named_passer"
    text = row.get("play_text")
    if not isinstance(text, str) or not text.strip():
        return "missing_play_text"
    if re.search(r"\bno[ -]+play\b", text, re.I):
        return "annulled_in_text"
    opposite = "incomplete" if row["pass_complete"] else "complete"
    if re.search(rf"\bpass\s+{opposite}\b", text, re.I):
        return "conflicting_pass_result"
    return None


def candidates(play: dict, team: str, scorebook: dict, *, gaps: list[str] | None = None) -> list[dict]:
    """Return named, counted passes on single-period drives with the same state and result."""
    side, signature = _signature(play)
    period = play["period"]["number"]
    drives: dict[int, list[dict]] = {}
    for d in scorebook["drives"]:
        index = d.get("drive_number")
        if _whole(index) and index > 0:
            drives.setdefault(index, []).append(d)
    play_counts = Counter((p.get("drive_number"), p.get("play_number")) for p in scorebook["pbp"])
    results = []
    fields = ("down", "distance", "yard_line_number", "pass_complete", "yards_gained")
    for p in scorebook["pbp"]:
        drive, number = p.get("drive_number"), p.get("play_number")
        if (p.get("offense") and p.get("offense") != team) or (p.get("play_type") and p.get("play_type") != "pass"):
            continue
        if p.get("no_play") is True:
            continue
        # A known mismatch rules out a contender. A missing measurement
        # on an otherwise compatible pass cannot establish uniqueness.
        known = {k for k in fields if type(p.get(k)) is (bool if k == "pass_complete" else int)}
        if any(k in known and p[k] != expected for k, expected in zip(fields, signature)):
            continue
        if side is not None and p.get("yard_line_side") and side != p.get("yard_line_side"):
            continue
        gap: str | None
        # Retain uncertain drive evidence until after all other known fields
        # have ruled out unrelated plays. A drive spanning periods may match.
        entries = drives.get(drive, []) if _whole(drive) else []
        info = entries[0] if len(entries) == 1 else {}
        start, end = info.get("start_period"), info.get("end_period")
        if type(start) is int and type(end) is int and 0 < start <= end and not start <= period <= end:
            continue
        if not _whole(drive) or drive < 1 or not _whole(number) or number < 1:
            gap = "invalid_play_key"
        elif len(entries) != 1:
            gap = "missing_drive" if not entries else "repeated_drive"
        elif info.get("team") != team or p.get("offense") != team:
            gap = "unconfirmed_offense"
        elif not p.get("play_type"):
            gap = "unconfirmed_pass"
        elif not _whole(start) or not _whole(end) or start != period or end != period:
            gap = "unconfirmed_drive_period"
        elif play_counts[drive, number] != 1:
            gap = "repeated_play_key"
        elif len(known) < len(fields):
            gap = "unverified_" + next(k for k in fields if k not in known)
        elif side is not None and not p.get("yard_line_side"):
            gap = "unverified_yard_line_side"
        elif p.get("no_play") is not False:
            gap = "unconfirmed_live_play"
        else:
            gap = _credit_gap(p)
        if gap:
            if gaps is not None:
                label = number if _whole(number) else "?"
                gaps.append(f"{drive}/{label} {gap}")
            continue
        results.append({key: p[key] for key in ("drive_number", "play_number", "passer", "play_text")})
    return results


def _tag_claims(rows: list[dict]) -> None:
    """A seemingly unique scorebook play may also match another ESPN play on the panel."""
    incomplete = {r["contest"] for r in rows if "issue" in r}
    claims = Counter((r["contest"], p["drive_number"], p["play_number"]) for r in rows for p in r["candidates"])
    for row in rows:
        matches = row["candidates"]
        if not matches:
            row["match"] = "invalid_evidence" if "issue" in row else "unmatched"
        elif len(matches) > 1:
            row["match"] = "multiple_candidates"
        else:
            key = (row["contest"], matches[0]["drive_number"], matches[0]["play_number"])
            unique = "incomplete_panel" if row["contest"] in incomplete else "unique_on_panel"
            row["match"] = "shared_candidate" if claims[key] > 1 else unique


def _pass_evidence(play: dict, team: str, scorebook: dict) -> dict:
    try:
        gaps: list[str] = []
        matches = candidates(play, team, scorebook, gaps=gaps)
        if gaps:
            return {"candidates": matches, "issue": ", ".join(gaps)}
        return {"candidates": matches}
    except (KeyError, ValueError, TypeError, AttributeError) as exc:
        return {"candidates": [], "issue": f"{type(exc).__name__}: {exc}"}


def _source_id(value: object) -> int | None:
    """The panel contains 18-digit play IDs. Never compare via a float."""
    if (
        isinstance(value, str)
        and value.isascii()
        and value.isdigit()
        and len(value) <= 19
        and not value.startswith("0")
    ):
        value = int(value)
    return value if type(value) is int and 0 < value < 2**63 else None


def _selected_passes(plays: list, ids: list[int]) -> dict[int, dict]:
    """Report absent and repeated ESPN plays independently of every other contest."""
    selected: dict[int, list[dict]] = {key: [] for key in ids}
    unkeyed = 0
    for play in plays:
        key = _source_id(play.get("id")) if isinstance(play, dict) else None
        if key is None:
            unkeyed += 1
        elif key in selected:
            selected[key].append(play)
    result: dict[int, dict] = {}
    for key, found in selected.items():
        if len(found) != 1:
            result[key] = {"issue": "repeated_espn_play" if found else "missing_espn_play"}
        else:
            result[key] = {"play": found[0]}
        if unkeyed:
            result[key]["unkeyed_plays"] = unkeyed
    return result


def _read_record(pairs: list[tuple[str, object]]) -> dict:
    record = dict(pairs)
    if len(record) != len(pairs):
        raise ValueError("conflicting source fields")
    return record


def trace(raw: Path, ncaa: Path) -> list[dict]:
    rows = []
    for game, contest, team_id, team, ids in _CROSSWALK:
        stage = "espn"
        try:
            summary = json.loads((raw / f"{game}.json").read_bytes(), object_pairs_hook=_read_record)
            stage = "ncaa"
            with gzip.open(ncaa / f"{contest}.json.gz", "rt", encoding="utf-8") as source:
                scorebook = json.load(source, object_pairs_hook=_read_record)
            stage = "crosswalk"
            if (
                _source_id(summary["header"]["id"]) != game
                or _source_id(scorebook["espn_game_id"]) != game
                or _source_id(scorebook["contest_id"]) != contest
                or not scorebook["drives"]
                or not scorebook["pbp"]
                or [_source_id(t["espn_team_id"]) for t in scorebook["teams"] if t["team"] == team] != [team_id]
            ):
                raise ValueError(f"Missing scorebook or changed crosswalk for {game}")
            stage = "espn_drives"
            drives = summary["drives"]["previous"]
            if not isinstance(drives, list) or any(not isinstance(d.get("plays"), list) for d in drives):
                raise ValueError("unverified drive")
            plays = [play for drive in summary["drives"]["previous"] for play in drive.get("plays", [])]
        except (OSError, EOFError, ValueError, TypeError, KeyError, AttributeError, zlib.error, RecursionError) as exc:
            # Retain one failure per target so neighboring contests can still be
            # reviewed. Keep the CLI nonzero, and never echo raw provider fields.
            for key in ids:
                rows.append(
                    dict(
                        game=game,
                        contest=contest,
                        team=team,
                        play=key,
                        candidates=[],
                        issue=f"{stage}_{type(exc).__name__}",
                    )
                )
            continue
        for play_id, selection in _selected_passes(plays, ids).items():
            row: dict = {"game": game, "contest": contest, "play": play_id, "team": team, "candidates": []}
            rows.append(row)
            if "unkeyed_plays" in selection:
                row.update(unkeyed_plays=selection["unkeyed_plays"], issue="unkeyed_espn_plays")
            if "issue" in selection:
                row["issue"] = selection["issue"]
                continue
            play = selection["play"]
            start = play.get("start")
            offense = start.get("team") if isinstance(start, dict) else None
            if not isinstance(offense, dict) or _source_id(offense.get("id")) != team_id:
                row["issue"] = "unconfirmed_espn_offense"
                continue
            row.update(
                text=play.get("text"), start=start.get("downDistanceText"), **_pass_evidence(play, team, scorebook)
            )
    _tag_claims(rows)
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("ncaa", type=Path)
    args = parser.parse_args()
    evidence = trace(args.raw, args.ncaa)
    print(json.dumps(evidence, indent=2))
    if any("issue" in row for row in evidence):
        raise SystemExit(2)
