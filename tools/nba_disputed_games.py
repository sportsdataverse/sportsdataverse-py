"""Compare the four historical score disputes with fresh captures without changing them.

Run python -m tools.nba_disputed_games DIRECTORY against the flat files documented
in tests/fixtures/nba_disputes/README.md. A clean diagnostic still needs a new fit
and independent control checks before publication.
"""

from __future__ import annotations

import argparse
import json
from collections import Counter
from pathlib import Path
from typing import TypedDict

import polars as pl

GAMES = {1997: ("0029600070", "0029600332", "0029600370"), 2004: ("0020300778",)}
OFF = [f"off_player_{i}" for i in range(1, 6)]
DEF = [f"def_player_{i}" for i in range(1, 6)]


class _ScoringEvent(TypedDict):
    """A score change aligned across the v2 archive and processed play log."""

    event_num: int
    clock: str | None
    away_score: int
    home_score: int
    period: int
    points: int
    order_index: int
    person_id: int
    team_id: int
    possession_number: int


class _DisputedCredit(TypedDict):
    team_id: int
    person_id: int
    observed_points: int
    official_points: int
    event_numbers: list[int]
    offsetting_team_id: int | None
    offsetting_event_numbers: list[int]


def _count(value: object) -> bool:
    """A recorded nonnegative integer, including whole-valued parquet floats."""
    return (type(value) is int and value >= 0) or (isinstance(value, float) and value.is_integer() and value >= 0)


def _score(value: object) -> int:
    """The play feed may store running points as numeric strings."""
    if isinstance(value, str):
        value = value.strip()
        if value.isascii() and value.isdecimal():
            return int(value)
    if isinstance(value, (int, float)) and _count(value):
        return int(value)
    raise ValueError(f"Invalid running score {value!r}")


def _lineup(row: dict, team: int, scorer: int, roster: dict[int, int]) -> bool:
    players = [row[c] for c in OFF + DEF]
    return (
        len(set(players)) == 10
        and scorer in players[:5]
        and all(roster.get(p) == team for p in players[:5])
        and all(p in roster and roster[p] != team for p in players[5:])
    )


def _scoring(events: pl.DataFrame, possessions: pl.DataFrame, teams: tuple, roster: dict[int, int]) -> tuple:
    """Cross-check the running score and both published views of each scoring lineup."""
    rows = {r["possession_number"]: r for r in possessions.iter_rows(named=True)}
    if (
        not rows
        or None in rows
        or len(rows) != possessions.height
        or set(rows) != set(range(1, len(rows) + 1))
        or events["order_index"].null_count()
        or events["order_index"].n_unique() != events.height
    ):
        raise ValueError("Missing or duplicate possession or event key")
    numbers = events.sort("order_index")["possession_number"].drop_nulls()
    if not numbers.is_sorted() or set(numbers) != set(rows):
        raise ValueError("Missing or out-of-order possession boundary")
    scores: Counter = Counter()
    by_player: Counter = Counter()
    by_possession: Counter = Counter()
    unresolved = []
    previous = 0
    for event in events.sort("order_index").iter_rows(named=True):
        total = event["points_total"]
        if not total or total == previous:
            continue
        team, scorer = event["team_id"], event["person_id"]
        delta = total - previous
        if delta not in (1, 2, 3) or team not in teams or not _count(scorer) or not scorer:
            raise ValueError("Unattributed scoring event")
        # Administrative events need no possession. Every scoring change does.
        if event["possession_number"] is None:
            raise ValueError("Scoring event has no possession number")
        by_possession[event["possession_number"], team] += delta
        by_player[team, scorer] += delta
        scores[team] += delta
        if tuple(scores[t] for t in teams) != (_score(event["score_home"]), _score(event["score_away"])):
            raise ValueError("Event attribution contradicts running score")
        row = rows.get(event["possession_number"])
        if (
            row is None
            or row["offense_team_id"] != team
            or row["defense_team_id"] != teams[1 - teams.index(team)]
            or not _lineup(row, team, scorer, roster)
            or not _lineup(event, team, scorer, roster)
            or any({event[c] for c in side} != {row[c] for c in side} for side in (OFF, DEF))
        ):
            unresolved.append(event["order_index"])
        previous = total
    # Two possessions can exchange points without changing a team or player total.
    expected = {(n, r["offense_team_id"]): r["points"] for n, r in rows.items()}
    mismatches = sorted(
        {n for n, t in expected.keys() | by_possession.keys() if expected.get((n, t), 0) != by_possession[n, t]}
    )
    return scores, by_player, unresolved, mismatches


def inspect_game(directory: Path, year: int, game_id: str) -> dict:
    """Keep official totals, lineup exceptions and scorer deltas independent."""

    def read(stem: str) -> pl.DataFrame:
        return pl.scan_parquet(directory / f"{stem}_{year}.parquet").filter(pl.col("game_id") == game_id).collect()

    schedule = read("nba_schedule")
    player_log = read("player_game_logs")
    team_log = read("team_game_logs")
    events = read("nba_play_by_play")
    possessions = read("nba_possessions")
    if schedule.height != 1 or team_log.height != 2 or events.is_empty():
        raise ValueError(f"{game_id}: missing or duplicate game sources")
    game = schedule.row(0, named=True)
    teams = (game["home_team_id"], game["away_team_id"])
    valid_teams = all(_count(team) and team for team in teams) and len(set(teams)) == 2
    if not valid_teams or set(team_log["team_id"]) != set(teams):
        raise ValueError(f"{game_id}: inconsistent schedule or team log IDs")
    for source, values in (
        ("schedule", [game["home_pts"], game["away_pts"]]),
        ("team log", team_log["pts"].to_list()),
        ("player log", player_log["pts"].to_list()),
    ):
        if not all(_count(value) for value in values):
            raise ValueError(f"{game_id}: invalid {source} points")
    roster = dict(player_log.select("player_id", "team_id").iter_rows())
    if (
        len(roster) != player_log.height
        or not all(_count(player) and player for player in roster)
        or set(roster.values()) != set(teams)
    ):
        raise ValueError(f"{game_id}: inconsistent player roster")
    if set(possessions["offense_team_id"]) != set(teams):
        raise ValueError(f"{game_id}: incomplete totals or unknown team")
    for row in possessions.iter_rows(named=True):
        if {row["offense_team_id"], row["defense_team_id"]} != set(teams) or not _count(row["points"]):
            raise ValueError(f"{game_id}: invalid sides or points on possession {row['possession_number']}")
    scores, by_player, unresolved, mismatches = _scoring(events, possessions, teams, roster)
    official = {(t, p): pts for t, p, pts in player_log.select("team_id", "player_id", "pts").iter_rows()}
    result = {}
    for side in ("home", "away"):
        team = game[f"{side}_team_id"]
        logged = team_log.filter(pl.col("team_id") == team)["pts"].item()
        if logged != game[f"{side}_pts"] or logged != sum(v for (t, _), v in official.items() if t == team):
            raise ValueError(f"{game_id}: inconsistent official scores")
        compiled = possessions.filter(pl.col("offense_team_id") == team)["points"].sum()
        result[side] = {
            "team_id": team,
            "official": logged,
            "possessions": compiled,
            "events": scores[team],
            "events_minus_possessions": scores[team] - compiled,
            "official_minus_events_by_player": {
                str(int(p)): official.get((t, p), 0) - by_player[t, p]
                for t, p in sorted(official.keys() | by_player.keys())
                if t == team and official.get((t, p), 0) != by_player[t, p]
            },
        }
    return {
        "game_id": game_id,
        "plays": len(events),
        "rows": len(possessions),
        **result,
        "review_order_indices": unresolved,
        "review_possession_numbers": mismatches,
    }


def _v2_events(archive: Path, gid: str) -> pl.DataFrame:
    """Reject ambiguous source IDs even if deduplicating by score would hide them."""
    events = pl.read_parquet(archive / "nba_v2_events.parquet").filter(game_id=gid)
    numbers = events["event_num"].cast(pl.Int64)
    if numbers.null_count() or numbers.n_unique() != events.height:
        raise ValueError(f"{gid}: missing or duplicate NBA v2 event number")
    return events.sort(pl.col("event_num").cast(pl.Int64))


def scoring_trace(directory: Path, archive: Path, year: int, gid: str) -> list[_ScoringEvent]:
    """Align score changes rather than event IDs, which differ between the feeds."""
    events = (
        pl.scan_parquet(directory / f"nba_play_by_play_{year}.parquet")
        .filter(game_id=gid)
        .sort("order_index")
        .collect()
    )
    original = _v2_events(archive, gid)
    if events["order_index"].null_count() or events["order_index"].n_unique() != events.height:
        raise ValueError(f"{gid}: missing or duplicate processed order index")
    changes = []
    last = 0
    for event in events.iter_rows(named=True):
        total = event["points_total"]
        if total and total != last:
            changes.append(event)
            last = total
    trace: list[_ScoringEvent] = []
    previous = (0, 0)
    for row in original.drop_nulls("score").iter_rows(named=True):
        score = tuple(map(_score, row["score"].split(" - ")))
        # Start/end period markers also carry the unchanged score.
        if score == previous:
            continue
        if len(score) != 2 or not (
            (score[0] == previous[0] and score[1] - previous[1] in (1, 2, 3))
            or (score[1] == previous[1] and score[0] - previous[0] in (1, 2, 3))
        ):
            raise ValueError(f"{gid}: scoring mismatch at NBA v2 event {row['event_num']}: {previous} to {score}")
        event = changes[len(trace)] if len(trace) < len(changes) else None
        if (
            event is None
            or event["points_total"] != sum(score)
            or score != (_score(event["score_away"]), _score(event["score_home"]))
            or str(event["person_id"]) != row["player1_id"]
            or str(event["team_id"]) != row["player1_team_id"]
        ):
            raise ValueError(f"{gid}: scoring mismatch at NBA v2 event {row['event_num']}")
        if not _count(event["possession_number"]) or not event["possession_number"]:
            raise ValueError(f"{gid}: invalid scoring possession at order {event['order_index']}")
        trace.append(
            {
                "event_num": int(row["event_num"]),
                "clock": row.get("time_quarter"),
                "away_score": score[0],
                "home_score": score[1],
                "period": row["period"],
                "points": sum(score) - sum(previous),
                "order_index": event["order_index"],
                "person_id": event["person_id"],
                "team_id": event["team_id"],
                "possession_number": event["possession_number"],
            }
        )
        previous = score
    if len(trace) != len(changes) or not trace:
        raise ValueError(f"{gid}: missing scoring evidence")
    return trace


def disputed_credits(game: dict, trace: list[_ScoringEvent]) -> list[_DisputedCredit]:
    """Show the observed scoring events for each disputed team/player pair.

    A scorer may appear on both sides of the discrepancy. Offsetting claims
    keep their own event numbers and cross-reference the opposite team.
    A missing basket has no event ID and cannot be located from the official total alone.
    """
    credits: list[_DisputedCredit] = []
    for side, other in (("home", "away"), ("away", "home")):
        team = game[side]["team_id"]
        opposite = game[other]
        events = [row for row in trace if row["team_id"] == team]
        if sum(row["points"] for row in events) != game[side]["events"]:
            raise ValueError(f"{game['game_id']}: incomplete scoring trace for {side}")
        for player, gap in game[side]["official_minus_events_by_player"].items():
            shots = [row for row in events if row["person_id"] == int(player)]
            observed = sum(row["points"] for row in shots)
            # Equal and opposite gaps can signal an attribution error. Keep both claims for review.
            paired = opposite["official_minus_events_by_player"].get(player) == -gap
            partner = opposite["team_id"] if paired else None
            credits.append(
                {
                    "team_id": team,
                    "person_id": int(player),
                    "observed_points": observed,
                    "official_points": observed + gap,
                    "event_numbers": [row["event_num"] for row in shots],
                    "offsetting_team_id": partner,
                    "offsetting_event_numbers": [
                        row["event_num"]
                        for row in trace
                        if row["team_id"] == partner and row["person_id"] == int(player)
                    ],
                }
            )
    return credits


def quarter_trace(directory: Path, game: dict) -> list[dict]:
    """Locate score divergence between NBA v2 events and official regulation lines."""
    gid = game["game_id"]
    events = _v2_events(directory, gid)
    lines = [row for row in json.loads((directory / "nba_v2_lines.json").read_bytes()) if row["GAME_ID"] == gid]
    teams = [game[side]["team_id"] for side in ("home", "away")]
    if len(lines) != 2 or {line["TEAM_ID"] for line in lines} != set(teams):
        raise ValueError(f"{gid}: expected a line for each team")
    for line in lines:
        for key in ("PTS", "PTS_QTR1", "PTS_QTR2", "PTS_QTR3", "PTS_QTR4"):
            if not _count(line.get(key)):
                raise ValueError(f"{gid}: invalid {key} for team {line['TEAM_ID']}")
        for key, value in line.items():
            if key.startswith("PTS_OT") and value is not None and (not _count(value) or value != 0):
                raise ValueError(f"{gid}: unexpected overtime evidence in {key}")
    if set(events["period"]) != {1, 2, 3, 4}:
        raise ValueError(f"{gid}: expected unique events from four periods")
    totals = {line["TEAM_ID"]: 0 for line in lines}
    trace = []
    for quarter in range(1, 5):
        scores = events.filter(pl.col("period") == quarter).drop_nulls("score")
        if scores.is_empty():
            raise ValueError(f"{gid}: no scoring evidence in quarter {quarter}")
        event = scores.row(-1, named=True)
        away, home = map(_score, event["score"].split(" - "))
        for line in lines:
            totals[line["TEAM_ID"]] += line[f"PTS_QTR{quarter}"]
        trace.append(
            {
                "period": quarter,
                "last_scoring_event": event["event_num"],
                "home_gap": totals[teams[0]] - home,
                "away_gap": totals[teams[1]] - away,
            }
        )
    # Cleveland's four quarter totals contradict the PTS column in the very same V2 response.
    listed = {row["TEAM_ID"]: row["PTS"] for row in lines}
    for side, team in zip(("home", "away"), teams, strict=True):
        if listed[team] != game[side]["official"]:
            raise ValueError(f"{gid}: line score and schedule disagree")
        trace[-1][side + "_final_minus_quarters"] = listed[team] - totals[team]
    return trace


def review_periods(game: dict, quarters: list[dict], trace: list[_ScoringEvent]) -> list[dict]:
    """Locate changes in the official-minus-event gap without inventing corrections."""
    if [row["period"] for row in quarters] != [1, 2, 3, 4]:
        raise ValueError("expected all four periods in order")
    result = []
    for side in ("home", "away"):
        team = game[side]
        previous = 0
        for row in quarters:
            change = row[side + "_gap"] - previous
            previous += change
            if not change:
                continue
            # Only excess points can be linked to an observed scoring play.
            # A compatible shot is a review candidate, never a correction.
            candidates = [
                event["event_num"]
                for event in trace
                if event["team_id"] == team["team_id"]
                and event["period"] == row["period"]
                and event["points"] == -change
                and team["official_minus_events_by_player"].get(str(event["person_id"])) == change
            ]
            result.append(dict(side=side, period=row["period"], change=change, candidate_events=candidates))
        residual = quarters[-1][side + "_final_minus_quarters"]
        if residual:
            result.append(dict(side=side, period=None, change=residual, candidate_events=[]))
        if previous + residual != team["official"] - team["events"]:
            raise ValueError(f"{game['game_id']}: period differences do not reconcile for {side}")
    return result


def disputed(game: dict) -> bool:
    """Never let equal team totals hide player or lineup discrepancies."""
    return bool(game["review_order_indices"] or game["review_possession_numbers"]) or any(
        side["official_minus_events_by_player"] or side["events_minus_possessions"]
        for side in (game["home"], game["away"])
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--v2", type=Path, help="Include quarter discrepancies from the historical NBA v2 archives")
    args = parser.parse_args()
    results = [inspect_game(args.directory, season, gid) for season, ids in GAMES.items() for gid in ids]
    if args.v2:
        for game in results:
            game["quarters"] = quarter_trace(args.v2, game)
            year = next(year for year, ids in GAMES.items() if game["game_id"] in ids)
            game["scoring_trace"] = scoring_trace(args.directory, args.v2, year, game["game_id"])
            game["disputed_credits"] = disputed_credits(game, game["scoring_trace"])
            game["review_periods"] = review_periods(game, game["quarters"], game["scoring_trace"])
    print(json.dumps(results, indent=2))
    unresolved = any(disputed(result) for result in results)
    if args.v2:
        unresolved |= any(
            value != 0
            for game in results
            for quarter in game["quarters"]
            for key, value in quarter.items()
            if key.endswith(("_gap", "_final_minus_quarters"))
        )
    raise SystemExit(int(unresolved))
