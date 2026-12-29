"""Audit a single mlb_pitches season and optionally reconcile complete Stats API game captures.

python -m tools.validation.mlb_pitch_release 2026 mlb_pitches_2026.parquet 824445.json.gz

Only the supplied games are cross-checked. Placeholder rows remain in the file total and
are reported separately. An unflagged historical pitch is not necessarily authentic.
"""

from __future__ import annotations

import argparse
import gzip
import json
from collections import Counter
from pathlib import Path

import polars as pl

KEYS = ["game_pk", "at_bat_index", "pitch_number"]
ABS = ["abs_challenge_team_id", "abs_challenge_player_id", "abs_challenge_overturned"]
BASE = [*KEYS, "call_code", "is_placeholder"]


def _validate(frame: pl.DataFrame, season: int) -> dict:
    if type(season) is not int or season < 1988 or frame.is_empty() or not set(BASE) <= set(frame.columns):
        raise ValueError("Missing pitch release or invalid season")
    for key in KEYS:
        values = frame[key]
        minimum = 0 if key == "at_bat_index" else 1
        if not values.dtype.is_integer() or values.null_count() or values.min() < minimum:
            raise ValueError(f"Invalid {key}")
    if frame.select(KEYS).is_duplicated().any():
        raise ValueError("Duplicate game, plate appearance and pitch key")
    flags = frame["is_placeholder"]
    if flags.dtype != pl.Boolean or flags.null_count() or (season >= 2000 and flags.any()):
        raise ValueError("Missing or out-of-era placeholder flag")
    fields = set(ABS).intersection(frame.columns)
    if fields or season >= 2026:
        if len(fields) != len(ABS) or frame.schema[ABS[2]] != pl.Boolean:
            raise ValueError("Missing challenge columns or invalid decision type")
        for key in ABS[:2]:
            if not frame.schema[key].is_integer() or (frame[key] <= 0).any():
                raise ValueError(f"Invalid {key}")
        populated = pl.sum_horizontal(pl.col(ABS).is_not_null())
        invalid = ~populated.is_in([0, 3]) | ((populated > 0) & pl.col("is_placeholder"))
        if frame.filter(invalid).height:
            raise ValueError("Partial or placeholder challenge")
    return {
        "season": season,
        "games": frame["game_pk"].n_unique(),
        "rows": frame.height,
        "placeholders": flags.sum(),
        "unflagged": frame.height - flags.sum(),
        "missing_calls": frame["call_code"].null_count(),
        "challenges": frame[ABS[2]].count() if fields else None,
    }


def _number(value: object, minimum: int = 0) -> int:
    if type(value) is not int or value < minimum:
        raise ValueError(f"Invalid source count or key {value!r}")
    return value


def _review(event: dict) -> tuple:
    review = event.get("reviewDetails")
    if review is None:
        return None, None, None
    if review.get("inProgress") is not False or type(review.get("isOverturned")) is not bool:
        raise ValueError("Unresolved pitch review")
    return _number(review["challengeTeamId"], 1), _number(review["player"]["id"], 1), review["isOverturned"]


def _source(plays: list[dict]) -> tuple[dict, Counter, Counter]:
    pitches = {}
    reviews: Counter = Counter()
    counts: Counter = Counter()
    for play in plays:
        index = _number(play["atBatIndex"])
        half = play["about"]["halfInning"]
        if half not in ("top", "bottom"):
            raise ValueError("Unknown half inning")
        for event in play["playEvents"]:
            # pitchIndex also includes some pickoffs and step-offs.
            if event.get("isPitch") is False:
                continue
            if event.get("isPitch") is not True:
                raise ValueError("Unknown pitch status")
            key = (index, _number(event["pitchNumber"], 1))
            call = event["details"]["call"]["code"]
            if key in pitches or not isinstance(call, str) or not call.strip():
                raise ValueError(f"Duplicate pitch or missing call at {key}")
            team, player, decision = _review(event)
            pitches[key] = (call, team, player, decision)
            counts["home" if half == "top" else "away"] += 1
            if team is not None:
                reviews[team, decision] += 1
    return pitches, reviews, counts


def _official(feed: dict, season: int) -> dict:
    game = _number(feed["gamePk"], 1)
    meta, live = feed["gameData"], feed["liveData"]
    if meta["game"]["pk"] != game or meta["game"]["season"] != str(season) or meta["status"]["codedGameState"] != "F":
        raise ValueError(f"{game}: expected a final game of {season}")
    plays = live["plays"]["allPlays"]
    indexes = [_number(play["atBatIndex"]) for play in plays]
    complete = all(p["about"]["isComplete"] is True for p in plays)
    if not indexes or sorted(indexes) != list(range(len(plays))) or not complete:
        raise ValueError(f"{game}: partial or duplicate plate appearances")
    pitches, reviews, counts = _source(plays)
    expected: Counter = Counter()
    teams = {_number(meta["teams"][side]["id"], 1) for side in ("home", "away")}
    if len(teams) != 2 or not pitches:
        raise ValueError(f"{game}: missing opponent or pitches")
    for side in ("home", "away"):
        pitching = live["boxscore"]["teams"][side]["teamStats"]["pitching"]
        if counts[side] != _number(pitching["numberOfPitches"]):
            raise ValueError(f"{game}: {side} pitch total disagrees with box")
        if season >= 2026 or meta.get("absChallenges"):
            totals = meta["absChallenges"][side]
            team = meta["teams"][side]["id"]
            expected[team, True] = _number(totals["usedSuccessful"])
            expected[team, False] = _number(totals["usedFailed"])
    if +expected != reviews:
        raise ValueError(f"{game}: challenge counts disagree with team totals")
    return pitches


def _compare(frame: pl.DataFrame, expected: dict) -> dict:
    actual = {}
    for row in frame.iter_rows(named=True):
        key = row["at_bat_index"], row["pitch_number"]
        actual[key] = (row["call_code"], *(row.get(field) for field in ABS))
    missing = sorted(expected.keys() - actual.keys())
    extra = sorted(actual.keys() - expected.keys())
    changed = sorted(key for key in expected.keys() & actual.keys() if actual[key] != expected[key])
    return {"missing": missing, "extra": extra, "changed": changed}


def audit(frame: pl.DataFrame, season: int, feeds: list[dict]) -> dict:
    """Report differences by game and pitch key. A partial feed cannot certify a game."""
    totals = _validate(frame, season)
    checked: dict[int, dict] = {}
    for feed in feeds:
        game = _number(feed["gamePk"], 1)
        if game in checked:
            raise ValueError(f"Duplicate capture of game {game}")
        try:
            expected = _official(feed, season)
        except (KeyError, ValueError, TypeError, AttributeError) as exc:
            checked[game] = {"invalid_source": str(exc) or type(exc).__name__}
            continue
        checked[game] = _compare(frame.filter(pl.col("game_pk") == game), expected)
    return {**totals, "checked_games": checked}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("season", type=int)
    parser.add_argument("pitches", type=Path)
    parser.add_argument("feeds", nargs="*", type=Path)
    args = parser.parse_args()
    cols = pl.read_parquet_schema(args.pitches)
    frame = pl.read_parquet(args.pitches, columns=[c for c in BASE + ABS if c in cols])
    feeds = []
    for path in args.feeds:
        content = path.read_bytes()
        feeds.append(json.loads(gzip.decompress(content) if path.suffix == ".gz" else content))
    report = audit(frame, args.season, feeds)
    print(json.dumps(report, indent=2))
    return int(bool(report["missing_calls"]) or any(any(diff.values()) for diff in report["checked_games"].values()))


if __name__ == "__main__":
    raise SystemExit(main())
