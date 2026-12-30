"""Audit a single mlb_pitches season and optionally reconcile complete Stats API game captures.

python -m tools.validation.mlb_pitch_release 2026 mlb_pitches_2026.parquet 824445.json.gz

Only the supplied games are cross-checked. Placeholder rows remain in the file total and
are reported separately. An unflagged historical pitch is not necessarily authentic.
The matchup IDs and after-pitch counts are compared wherever supplied. A missing
column is not comparable. Invalid source boxes cannot establish release parity.
"""

from __future__ import annotations

import argparse
import gzip
import json
import zlib
from collections import Counter
from collections.abc import Iterable
from pathlib import Path

import polars as pl

KEYS = ["game_pk", "at_bat_index", "pitch_number"]
ABS = ["abs_challenge_team_id", "abs_challenge_player_id", "abs_challenge_overturned"]
BASE = [*KEYS, "call_code", "is_placeholder"]
MATCHUP = ["batter_id", "pitcher_id"]
LIMITS = {"balls": 4, "strikes": 3, "outs": 3}
CONTEXT = [*MATCHUP, *LIMITS]


def _validate(frame: pl.DataFrame, season: int) -> dict:
    if type(season) is not int or season < 1988 or frame.is_empty() or not set(BASE) <= set(frame.columns):
        raise ValueError("Missing pitch release or invalid season")
    for key in KEYS:
        values = frame[key]
        minimum = 0 if key == "at_bat_index" else 1
        if not values.dtype.is_integer() or values.null_count() or (values < minimum).any():
            raise ValueError(f"Invalid {key}")
    if frame.select(KEYS).is_duplicated().any():
        raise ValueError("Duplicate game, plate appearance and pitch key")
    calls = frame["call_code"]
    if calls.dtype != pl.String:
        raise ValueError("Invalid pitch call type")
    flags = frame["is_placeholder"]
    if flags.dtype != pl.Boolean or flags.null_count() or (season >= 2000 and flags.any()):
        raise ValueError("Missing or out-of-era placeholder flag")
    for key in CONTEXT:
        if key not in frame:
            continue
        values = frame[key]
        if not values.dtype.is_integer() or values.null_count():
            raise ValueError(f"Missing or non-integer {key}")
        if key in MATCHUP:
            if (values < 1).any():
                raise ValueError(f"Invalid {key}")
        elif (values < 0).any() or (values > LIMITS[key]).any():
            raise ValueError(f"Invalid {key}")
    if set(MATCHUP) <= set(frame.columns) and (frame["batter_id"] == frame["pitcher_id"]).any():
        raise ValueError("Pitcher and batter must differ")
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
        "missing_calls": (calls.str.strip_chars().fill_null("") == "").sum(),
        "challenges": frame[ABS[2]].count() if fields else None,
        "absent_context_columns": [field for field in CONTEXT if field not in frame],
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


def _context(play: dict, event: dict) -> dict:
    matchup = play["matchup"]
    batter = _number(matchup["batter"]["id"], 1)
    pitcher = _number(matchup["pitcher"]["id"], 1)
    if batter == pitcher:
        raise ValueError("Pitcher and batter must differ")
    counts = {name: _number(event["count"][name]) for name in LIMITS}
    for name, value in counts.items():
        if value > LIMITS[name]:
            raise ValueError(f"Invalid source {name}")
    return {"batter_id": batter, "pitcher_id": pitcher, **counts}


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
            if event["details"].get("code", call) != call:
                raise ValueError(f"Conflicting pitch call codes at {key}")
            team, player, decision = _review(event)
            pitches[key] = (call, team, player, decision, _context(play, event))
            counts["home" if half == "top" else "away"] += 1
            if team is not None:
                reviews[team, decision] += 1
    return pitches, reviews, counts


def _inning_index(plays: list[dict], innings: list[dict]) -> None:
    """Check both the play partition and the event offsets, including pitchless appearances."""
    cursor = 0
    for inning, group in enumerate(innings, 1):
        if _number(group["startIndex"]) != cursor:
            raise ValueError(f"Inconsistent start of inning {inning}")
        start = cursor
        for half in ("top", "bottom"):
            if not isinstance(group[half], list):
                raise ValueError("Invalid half-inning partition")
            for index in group[half]:
                if _number(index) != cursor or cursor >= len(plays):
                    raise ValueError("Invalid plate appearance index")
                play = plays[cursor]
                about = play["about"]
                if (
                    play["atBatIndex"] != cursor
                    or _number(about["atBatIndex"]) != cursor
                    or _number(about["inning"], 1) != inning
                    or about["halfInning"] != half
                    or type(about["isTopInning"]) is not bool
                    or about["isTopInning"] != (half == "top")
                ):
                    raise ValueError(f"Conflicting inning for plate appearance {cursor}")
                _event_index(play, cursor)
                cursor += 1
        if cursor == start or _number(group["endIndex"]) != cursor - 1:
            raise ValueError(f"Inconsistent end of inning {inning}")
    if cursor != len(plays):
        raise ValueError("Incomplete inning partition")


def _runner_events(play: dict, cursor: int) -> None:
    """Runner offsets address runners, while each runner's playIndex addresses playEvents."""
    events, runners = play["playEvents"], play["runners"]
    actions = play["actionIndex"]
    # Not every action is indexed. Verify only the advertised references.
    if (
        not isinstance(actions, list)
        or [_number(i) for i in actions] != sorted(set(actions))
        or any(i >= len(events) or events[i]["type"] != "action" for i in actions)
    ):
        raise ValueError(f"Invalid action index at plate appearance {cursor}")
    offsets = play["runnerIndex"]
    if (
        not isinstance(runners, list)
        or not isinstance(offsets, list)
        or [_number(i) for i in offsets] != list(range(len(runners)))
    ):
        raise ValueError(f"Invalid runner index at plate appearance {cursor}")
    recorded: set[int] = set()
    outs = _number(play["count"]["outs"])
    if outs > 3:
        raise ValueError(f"Impossible out count at plate appearance {cursor}")
    for runner in runners:
        if _number(runner["details"]["playIndex"]) >= len(events):
            raise ValueError(f"Unlinked runner at plate appearance {cursor}")
        movement = runner["movement"]
        number = movement["outNumber"]
        if movement["isOut"] is not (number is not None):
            raise ValueError(f"Runner out marker disagrees at plate appearance {cursor}")
        if number is not None:
            if _number(number, 1) > outs or number in recorded:
                raise ValueError(f"Invalid runner out number at plate appearance {cursor}")
            recorded.add(number)


def _event_index(play: dict, cursor: int) -> None:
    events = play["playEvents"]
    if not isinstance(events, list) or not isinstance(play["pitchIndex"], list):
        raise ValueError(f"Invalid event list at plate appearance {cursor}")
    offsets = [_number(i) for i in play["pitchIndex"]]
    # Pickoffs can appear in pitchIndex, so require containment rather than equality.
    indexed = set(offsets)
    if offsets != sorted(indexed) or any(i >= len(events) for i in indexed):
        raise ValueError(f"Invalid pitch index at plate appearance {cursor}")
    for pos, event in enumerate(events):
        if event["type"] == "action" and pos in indexed:
            raise ValueError(f"Non-pitch action in pitch index at plate appearance {cursor}")
        if (event["type"] == "pitch") != event["isPitch"]:
            raise ValueError(f"Pitch classification mismatch at plate appearance {cursor}")
        if _number(event["index"]) != pos or (event["isPitch"] and pos not in indexed):
            raise ValueError(f"Unindexed event at plate appearance {cursor}")
    _runner_events(play, cursor)


def _pitch_counts(stats: dict, label: str) -> Counter:
    values = Counter({name: _number(stats[name]) for name in ("numberOfPitches", "balls", "strikes")})
    count = values["numberOfPitches"]
    if _number(stats["pitchesThrown"]) != count or values["balls"] + values["strikes"] != count:
        raise ValueError(f"{label}: inconsistent pitches, balls or strikes")
    for field in ("outs", "battersFaced", "hits", "strikeOuts", "baseOnBalls", "hitBatsmen"):
        values[field] = _number(stats[field])
    innings, partial = divmod(values["outs"], 3)
    if stats.get("inningsPitched") != f"{innings}.{partial}":
        raise ValueError(f"{label}: innings do not account for outs")
    return values


def _opposition(teams: dict) -> None:
    """Pitcher lines and opponent batting must describe the same game."""
    for side, opponent in (("home", "away"), ("away", "home")):
        pitching = teams[side]["teamStats"]["pitching"]
        batting = teams[opponent]["teamStats"]["batting"]
        for field in ("battersFaced", "hits", "strikeOuts", "baseOnBalls", "hitBatsmen"):
            key = {"battersFaced": "plateAppearances", "hitBatsmen": "hitByPitch"}.get(field, field)
            if pitching[field] != _number(batting[key]):
                raise ValueError(f"{side}: {field} disagrees with {opponent} {key}")


def _pitch_splits(plays: list[dict], clubs: dict) -> None:
    """Verify official ball/strike totals. Balls put into play count as strikes in pitching lines."""
    by_pitcher: Counter = Counter()
    seen: set[str] = set()
    identifiers = any("playId" in e for p in plays for e in p["playEvents"] if e["isPitch"])
    for play in plays:
        side = "home" if play["about"]["isTopInning"] else "away"
        for event in play["playEvents"]:
            if not event["isPitch"]:
                continue
            if identifiers:
                key = event.get("playId")
                if not isinstance(key, str) or not key.strip() or key in seen:
                    raise ValueError("Missing or repeated pitch playId")
                seen.add(key)
            detail = event["details"]
            flags = [detail.get(k) for k in ("isBall", "isStrike", "isInPlay")]
            if any(type(v) is not bool for v in flags) or sum(flags) != 1:
                raise ValueError("Ambiguous ball, strike or in-play flags")
            known = {"B": 0, "*B": 0, "H": 0, "C": 1, "S": 1, "F": 1, "W": 1, "L": 1, "X": 2, "D": 2, "E": 2}
            code = detail["call"]["code"]
            if code in known and not flags[known[code]]:
                raise ValueError("Pitch call differs from outcome flags")
            pitcher = play["matchup"]["pitcher"]["id"]
            by_pitcher[side, pitcher, "balls" if flags[0] else "strikes"] += 1
    for side in ("home", "away"):
        for player in clubs[side]["pitchers"]:
            line = clubs[side]["players"][f"ID{player}"]["stats"]["pitching"]
            for field in ("balls", "strikes"):
                if by_pitcher[side, player, field] != line[field]:
                    raise ValueError(f"{side} pitcher {player} {field} disagree with plays")


def _box_pitches(box: dict, side: str) -> None:
    expected = _pitch_counts(box["teamStats"]["pitching"], side)
    actual: Counter = Counter()
    seen: set[int] = set()
    if not isinstance(box["pitchers"], list):
        raise ValueError(f"{side}: invalid pitcher list")
    for item in box["pitchers"]:
        player = _number(item, 1)
        individual = box["players"][f"ID{player}"]
        if player in seen or _number(individual["person"]["id"], 1) != player:
            raise ValueError(f"{side}: duplicate or misidentified pitcher {player}")
        seen.add(player)
        actual.update(_pitch_counts(individual["stats"]["pitching"], f"{side} pitcher {player}"))
    for key, entry in box["players"].items():
        if entry["stats"].get("pitching") and _number(entry["person"]["id"], 1) not in seen:
            raise ValueError(f"{side}: unlisted pitcher {key}")
    if not seen or actual != expected:
        raise ValueError(f"{side}: individual pitching totals disagree with team")


def _final_line(live: dict, last: dict) -> None:
    """The final inning may have no home at-bats. A played half must report its runs."""
    line = live["linescore"]
    current = live["plays"]["currentPlay"]
    innings = live["plays"]["playsByInning"]
    if (
        _number(current["atBatIndex"]) != last["atBatIndex"]
        or _number(current["about"]["atBatIndex"]) != last["atBatIndex"]
        or _number(current["about"]["inning"], 1) != len(innings)
        or current["about"]["halfInning"] != last["about"]["halfInning"]
        or current["about"]["isComplete"] is not True
        or _number(line["currentInning"], 1) != len(innings)
        or line["isTopInning"] is not last["about"]["isTopInning"]
        or line["inningHalf"].lower() != last["about"]["halfInning"]
        or len(line["innings"]) != len(innings)
    ):
        raise ValueError("Final play and inning ledger disagree")
    runs: Counter = Counter()
    for number, (row, partition) in enumerate(zip(line["innings"], innings, strict=True), 1):
        if _number(row["num"], 1) != number:
            raise ValueError(f"Invalid linescore inning {number}")
        for side, half in (("away", "top"), ("home", "bottom")):
            if not partition[half]:
                if side != "home" or number != len(innings) or _number(row[side].get("runs", 0)) != 0:
                    raise ValueError(f"Inconsistent unplayed half in inning {number}")
                continue
            runs[side] += _number(row[side]["runs"])
            end = live["plays"]["allPlays"][partition[half][-1]]
            for club in ("away", "home"):
                if _number(end["result"][club + "Score"]) != runs[club]:
                    raise ValueError(f"{club}: running score disagrees in inning {number}")
    boxes = live["boxscore"]["teams"]
    for side, opponent in (("home", "away"), ("away", "home")):
        totals = (
            line["teams"][side]["runs"],
            current["result"][side + "Score"],
            last["result"][side + "Score"],
            boxes[side]["teamStats"]["batting"]["runs"],
            boxes[opponent]["teamStats"]["pitching"]["runs"],
        )
        if any(_number(value) != runs[side] for value in totals):
            raise ValueError(f"{side}: final runs disagree with inning ledger")


def _score_progression(live: dict) -> None:
    """Catch offsetting plate appearance errors that preserve every half-inning total."""
    plays = live["plays"]
    score = {"home": 0, "away": 0}
    rbis = {"home": 0, "away": 0}
    scoring: list[int] = []
    for index, play in enumerate(plays["allPlays"]):
        result, about = play["result"], play["about"]
        side, opponent = ("away", "home") if about["isTopInning"] else ("home", "away")
        if _number(result[opponent + "Score"]) != score[opponent]:
            raise ValueError(f"Fielding side score changed at plate appearance {index}")
        runs = _number(result[side + "Score"]) - score[side]
        # A plate appearance can include steals or wild pitches before the batter finishes.
        if runs < 0 or runs > 4 or _number(result["rbi"]) > runs:
            raise ValueError(f"Invalid runs or RBI at plate appearance {index}")
        if about["isScoringPlay"] is not (runs > 0):
            raise ValueError(f"Inconsistent scoring flag at plate appearance {index}")
        if runs:
            scoring.append(index)
        score[side] += runs
        rbis[side] += result["rbi"]
    if not isinstance(plays["scoringPlays"], list) or [_number(i) for i in plays["scoringPlays"]] != scoring:
        raise ValueError("Scoring index differs from recorded runs")
    for side, value in rbis.items():
        if _number(live["boxscore"]["teams"][side]["teamStats"]["batting"]["rbi"]) != value:
            raise ValueError(f"{side}: batting RBI disagree with plays")


def _runner_scores(plays: list[dict]) -> Counter:
    """Several movements may describe one runner. Only the terminal score contributes."""
    credits: Counter = Counter()
    previous = 0
    for index, play in enumerate(plays):
        result = play["result"]
        total = result["homeScore"] + result["awayScore"]
        scorers: set[int] = set()
        driven = 0
        label = f"at plate appearance {index}"
        for row in play["runners"]:
            movement, detail = row["movement"], row["details"]
            scored = movement["end"] == "score"
            if detail.get("isScoringEvent") is not scored or (scored and movement["isOut"]):
                raise ValueError(f"Invalid runner score marker {label}")
            credit = detail.get("rbi")
            if type(credit) is not bool or (credit and not scored):
                raise ValueError(f"Invalid runner RBI marker {label}")
            if scored:
                player = (detail.get("runner") or {}).get("id")
                if type(player) is not int or player < 1 or player in scorers:
                    raise ValueError(f"Unknown or repeated scoring runner {label}")
                scorers.add(player)
                driven += credit
        if len(scorers) != total - previous:
            raise ValueError(f"Runner count disagrees with runs {label}")
        if driven != result["rbi"]:
            raise ValueError(f"Runner credits disagree with RBI {label}")
        side = "away" if play["about"]["isTopInning"] else "home"
        kind = result.get("eventType")
        if not isinstance(kind, str) or not kind.strip():
            raise ValueError(f"Missing batting outcome {label}")
        bases = {"single": 1, "double": 2, "triple": 3, "home_run": 4}.get(kind)
        if bases is not None:
            batter = _number(play["matchup"]["batter"]["id"], 1)
            credits[side, batter, "hits"] += 1
            credits[side, batter, "totalBases"] += bases
            if bases > 1:
                credits[side, batter, {2: "doubles", 3: "triples", 4: "homeRuns"}[bases]] += 1
        for scorer in scorers:
            credits[side, scorer, "runs"] += 1
        if driven:
            credits[side, _number(play["matchup"]["batter"]["id"], 1), "rbi"] += driven
        previous = total
    return credits


def _batting_credits(teams: dict, credits: Counter) -> None:
    """Detect switched credits even when both clubs and the linescore agree."""
    for side in ("home", "away"):
        box = teams[side]
        if not isinstance(box["batters"], list):
            raise ValueError(f"{side}: invalid batter index")
        batters = {_number(player, 1) for player in box["batters"]}
        if len(batters) != len(box["batters"]):
            raise ValueError(f"{side}: repeated batter index")
        seen: set[int] = set()
        for key, entry in box["players"].items():
            line = entry["stats"].get("batting")
            if not line:
                continue  # Includes pitchers without a batting line.
            player = _number(entry["person"]["id"], 1)
            if player not in batters or key != f"ID{player}":
                raise ValueError(f"{side}: unlinked batting line for {player}")
            seen.add(player)
            for stat in ("runs", "rbi", "hits", "doubles", "triples", "homeRuns", "totalBases"):
                count = line.get(stat)
                if type(count) is not int or count < 0:
                    raise ValueError(f"{side}: missing or invalid {stat} for batter {player}")
                if count != credits[side, player, stat]:
                    raise ValueError(f"{side}: {stat} disagree for batter {player}")
        if any(club == side and player not in seen for club, player, _ in credits):
            raise ValueError(f"{side}: scoring credit without batting line")


def _eligible_challenger(member: dict, player: int, fielding: bool, context: dict) -> bool:
    if not fielding:
        return player == context["batter_id"]
    if player == context["pitcher_id"]:
        return True
    positions = member.get("allPositions") or [member.get("position") or {}]
    return any(position.get("code") == "2" for position in positions)


def _official(feed: dict, season: int) -> dict:
    game = _number(feed["gamePk"], 1)
    meta, live = feed["gameData"], feed["liveData"]
    if (
        _number(meta["game"]["pk"], 1) != game
        or meta["game"]["season"] != str(season)
        or meta["status"]["codedGameState"] != "F"
    ):
        raise ValueError(f"{game}: expected a final game of {season}")
    plays = live["plays"]["allPlays"]
    indexes = [_number(play["atBatIndex"]) for play in plays]
    complete = all(p["about"]["isComplete"] is True for p in plays)
    if not indexes or sorted(indexes) != list(range(len(plays))) or not complete:
        raise ValueError(f"{game}: partial or duplicate plate appearances")
    _inning_index(plays, live["plays"]["playsByInning"])
    pitches, reviews, counts = _source(plays)
    expected: Counter = Counter()
    teams = {_number(meta["teams"][side]["id"], 1) for side in ("home", "away")}
    if len(teams) != 2 or not pitches:
        raise ValueError(f"{game}: missing opponent or pitches")
    for side in ("home", "away"):
        box = live["boxscore"]["teams"][side]
        if _number(box["team"]["id"], 1) != meta["teams"][side]["id"]:
            raise ValueError(f"{game}: {side} box team mismatch")
        pitching = box["teamStats"]["pitching"]
        if counts[side] != _number(pitching["numberOfPitches"]):
            raise ValueError(f"{game}: {side} pitch total disagrees with box")
        _box_pitches(box, side)
        by_pitcher: Counter = Counter()
        for key, (_, team, player, _, context) in pitches.items():
            fielding = plays[key[0]]["about"]["isTopInning"] == (side == "home")
            person = context["pitcher_id" if fielding else "batter_id"]
            entry = box["players"].get(f"ID{person}")
            if not entry or _number(entry["person"]["id"], 1) != person or (fielding and person not in box["pitchers"]):
                raise ValueError(f"{game}: matchup player missing from {side} box at {key}")
            if fielding:
                by_pitcher[person] += 1
            if team != box["team"]["id"]:
                continue
            member = box["players"].get(f"ID{player}")
            if not member or _number(member["person"]["id"], 1) != player:
                raise ValueError(f"{game}: challenge player missing from {side} box at {key}")
            if not _eligible_challenger(member, player, fielding, context):
                raise ValueError(f"{game}: inconsistent challenge player role for {side} at {key}")
        for pitcher in box["pitchers"]:
            reported = box["players"][f"ID{pitcher}"]["stats"]["pitching"]["numberOfPitches"]
            if by_pitcher[pitcher] != reported:
                raise ValueError(f"{game}: {side} pitcher {pitcher} pitch total disagrees with plays")
        if season >= 2026 or meta.get("absChallenges"):
            totals = meta["absChallenges"][side]
            team = meta["teams"][side]["id"]
            expected[team, True] = _number(totals["usedSuccessful"])
            expected[team, False] = _number(totals["usedFailed"])
    if +expected != reviews:
        raise ValueError(f"{game}: challenge counts disagree with team totals")
    _final_line(live, plays[-1])
    _score_progression(live)
    _batting_credits(live["boxscore"]["teams"], _runner_scores(plays))
    _pitch_splits(plays, live["boxscore"]["teams"])
    _opposition(live["boxscore"]["teams"])
    return pitches


def _compare(frame: pl.DataFrame, expected: dict) -> dict:
    actual = {}
    for row in frame.iter_rows(named=True):
        key = row["at_bat_index"], row["pitch_number"]
        actual[key] = row
    missing = sorted(expected.keys() - actual.keys())
    extra = sorted(actual.keys() - expected.keys())
    differences = []
    available = set(frame.columns)
    for key in sorted(expected.keys() & actual.keys()):
        call, team, player, decision, context = expected[key]
        reference = {"call_code": call, ABS[0]: team, ABS[1]: player, ABS[2]: decision}
        reference.update({field: value for field, value in context.items() if field in available})
        row = actual[key]
        fields = [name for name, value in reference.items() if row.get(name) != value]
        if fields:
            differences.append({"key": key, "fields": fields})
    report: dict = {"missing": missing, "extra": extra, "changed": [diff["key"] for diff in differences]}
    if differences:
        report["field_differences"] = differences
    return report


def audit(frame: pl.DataFrame, season: int, feeds: Iterable[dict]) -> dict:
    """Report differences by game and pitch key. A partial feed cannot certify a game."""
    totals = _validate(frame, season)
    checked: dict[int, dict] = {}
    # Group only row offsets. Release frames are narrow, but raw season feeds can be many gigabytes.
    positions = frame.select("game_pk").with_row_index().group_by("game_pk").agg("index")
    by_game = dict(positions.iter_rows())
    for feed in feeds:
        game = _number(feed["gamePk"], 1)
        if game in checked:
            raise ValueError(f"Duplicate capture of game {game}")
        try:
            expected = _official(feed, season)
        except (KeyError, ValueError, TypeError, AttributeError) as exc:
            checked[game] = {"invalid_source": str(exc) or type(exc).__name__}
            continue
        part = frame[by_game[game]] if game in by_game else frame.head(0)
        checked[game] = _compare(part, expected)
    return {**totals, "scope": "selected_games" if checked else "asset_only", "checked_games": checked}


def _unique(pairs: list[tuple]) -> dict:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate JSON field")
    return fields


def _feeds(paths: list[Path], invalid: list[dict]) -> Iterable[dict]:
    for path in paths:
        try:
            content = path.read_bytes()
            raw = gzip.decompress(content) if content.startswith(b"\x1f\x8b") else content
            feed = json.loads(raw, object_pairs_hook=_unique)
            _number(feed["gamePk"], 1)
        except (OSError, EOFError, zlib.error, TypeError, KeyError, ValueError) as exc:
            invalid.append({"file": path.name, "error": type(exc).__name__})
            continue
        yield feed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("season", type=int)
    parser.add_argument("pitches", type=Path)
    parser.add_argument("feeds", nargs="*", type=Path)
    args = parser.parse_args()
    invalid: list[dict] = []
    try:
        cols = pl.read_parquet_schema(args.pitches)
        frame = pl.read_parquet(args.pitches, columns=[c for c in BASE + ABS + CONTEXT if c in cols])
        report = audit(frame, args.season, _feeds(args.feeds, invalid))
    except (OSError, ValueError, TypeError, pl.exceptions.PolarsError, pl.exceptions.PanicException) as exc:
        parser.error(str(exc))
    report["invalid_files"] = invalid
    print(json.dumps(report, indent=2))
    differences = any(any(diff.values()) for diff in report["checked_games"].values())
    return int(bool(invalid or report["missing_calls"] or differences))


if __name__ == "__main__":
    raise SystemExit(main())
