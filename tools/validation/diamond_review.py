"""Compare pre-linked MLB game captures without dropping absent source fields.

Run python -m tools.validation.diamond_review GAME.json.gz on a JSON object
containing mlb, espn and yahoo provider payloads for one independently linked
game. Optional statcast rows are audited against the same official box.

For minor leagues pass --minor-sport SPORT_ID with mlb (the Stats API feed) and
schedule (the matching schedule game plus the parent date). This narrower scope
compares two endpoints of one provider. See tests/fixtures/mlb_release/milb_*.
"""

from __future__ import annotations

import argparse
import gzip
import json
import zlib
from collections.abc import Callable
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl

from tools.validation.checks import boxscore_parity_mlb_milb as box
from tools.validation.checks import boxscore_parity_sources as src

_MLB = (*box.MLB_BATTING, "e")
_SOURCES: dict[str, tuple[str, Callable[[dict[str, Any]], box.Lines], tuple[str, ...]]] = {
    "official": ("mlb", box.feed_box_lines, _MLB),
    "plays": ("mlb", box.feed_lines, _MLB),
    "espn": ("espn", box.espn_box_lines, tuple(box.ESPN_BATTING)),
    "yahoo": ("yahoo", box.yahoo_box_lines, ("r", "h", "e")),
}


def _savant(
    rows: Any, pk: int | None, official: box.Lines, failures: dict[str, str]
) -> list[tuple[str, str, int, int]]:
    """Reconcile terminal pitches without folding them into the four-provider denominator."""
    if not isinstance(rows, list) or not rows or not all(isinstance(row, dict) for row in rows):
        failures["statcast"] = "invalid_payload"
        return []
    if any("game_pk" in row for row in rows) and any(
        type(row.get("game_pk")) is not int or row["game_pk"] != pk for row in rows
    ):
        failures["statcast"] = "wrong_game"
        return []
    if any(type(row.get(key)) is not int for row in rows for key in ("at_bat_number", "pitch_number")):
        failures["statcast"] = "invalid_order"
        return []
    try:
        pitches = pl.DataFrame(rows, infer_schema_length=None)
        totals = box.statcast_lines(pitches)
        if pitches["inning_topbot"].n_unique() != 2:
            failures["statcast"] = "missing_half"
            return []
        if pitches["at_bat_number"].n_unique() != pitches["at_bat_number"].max():
            failures["statcast"] = "missing_at_bat"
        compared = box.compare_lines(totals, official)
    except (KeyError, TypeError, ValueError, OverflowError, pl.exceptions.PolarsError) as exc:
        failures["statcast"] = type(exc).__name__
        return []
    if len(compared) != 18:
        failures["statcast_box"] = "incomplete"
    if any(left != right for _, _, left, right in compared):
        failures["statcast_box"] = "conflict"
    return compared


def _minor_schedule(game: dict, sport: int, pk: int | None, official: box.Lines) -> None:
    """Require the separately captured schedule to identify the same final game and sides."""
    feed, scheduled = game["mlb"], game["schedule"]
    data = feed["gameData"]
    meta = data["game"]
    day = scheduled["date"]
    try:
        calendar_date = date.fromisoformat(day)
    except (ValueError, TypeError) as exc:
        raise ValueError("game_identity") from exc
    if (
        type(sport) is not int
        or sport <= 1
        or pk is None
        or type(scheduled["gamePk"]) is not int
        or scheduled["gamePk"] != pk
        or type(meta["pk"]) is not int
        or meta["pk"] != pk
        or calendar_date.isoformat() != day
        or day != data["datetime"]["officialDate"]
        or meta["season"] != day[:4]
        or not isinstance(meta["type"], str)
        or not meta["type"].strip()
        or meta["type"] != scheduled["gameType"]
    ):
        raise ValueError("game_identity")
    if data["status"]["codedGameState"] != "F" or scheduled["status"]["codedGameState"] != "F":
        raise ValueError("not_final")
    for side in ("away", "home"):
        club = data["teams"][side]
        entry = scheduled["teams"][side]
        level = club["sport"]["id"]
        team = entry["team"]["id"]
        if type(level) is not int or level != sport or type(team) is not int or team != club["id"]:
            raise ValueError(f"{side}_club")
        if type(entry["score"]) is not int or entry["score"] != official[side]["r"]:
            raise ValueError(f"{side}_runs")


def _minor_plays(feed: dict) -> dict:
    """Require a complete ordered capture but allow extras and an unplayed final bottom half."""
    live = feed["liveData"]
    clubs = live["boxscore"]["teams"]
    # The official team reader already rejects duplicates within one side.
    players = {
        side: {row["person"]["id"] for row in clubs[side]["players"].values() if row["stats"].get("batting")}
        for side in ("home", "away")
    }
    if players["home"] & players["away"]:
        raise ValueError("ambiguous_batter")
    totals = {"home": 0, "away": 0}
    scoring = []
    previous = -1
    outs = 0
    for i, play in enumerate(live["plays"]["allPlays"]):
        about = play["about"]
        index, inning, top = about["atBatIndex"], about["inning"], about["isTopInning"]
        if type(index) is not int or index != i or about["isComplete"] is not True:
            raise ValueError(f"incomplete_play_{i}")
        if type(inning) is not int or inning <= 0 or type(top) is not bool:
            raise ValueError(f"inning_{i}")
        half = 2 * (inning - 1) + int(not top)
        if half not in (previous, previous + 1):
            raise ValueError(f"half_sequence_{i}")
        after_inning = half == previous and outs == 3
        if half != previous:
            if previous >= 0 and outs != 3:
                raise ValueError(f"unfinished_half_before_{i}")
            outs = 0
        previous = half
        batter = play["matchup"]["batter"]["id"]
        pitcher = play["matchup"]["pitcher"]["id"]
        if type(pitcher) is not int or pitcher <= 0 or pitcher == batter:
            raise ValueError(f"matchup_{i}")
        batting_ids = players["away" if top else "home"]
        actors = [batter, *(move["details"]["runner"]["id"] for move in play["runners"])]
        if any(type(actor) is not int or actor not in batting_ids for actor in actors):
            raise ValueError(f"batting_side_{i}")
        rbi = play["result"]["rbi"]
        if type(rbi) is not int or not 0 <= rbi <= 4:
            raise ValueError(f"rbi_{i}")
        if about["halfInning"] != ("top" if top else "bottom"):
            raise ValueError(f"half_label_{i}")
        runs = 0
        for runner in play["runners"]:
            move = runner["movement"]
            out, end = move["isOut"], move["end"]
            if (
                type(out) is not bool
                or (out and end is not None)
                or (not out and end not in ("1B", "2B", "3B", "score"))
            ):
                raise ValueError(f"runner_destination_{i}")
            earned = runner["details"].get("earned")
            if earned is not None and (type(earned) is not bool or (earned and end != "score")):
                raise ValueError(f"earned_run_{i}")
            outs += int(out)
            runs += int(end == "score")
        # Allow an unfinished final half for walk-offs and shortened games.
        if outs > 3:
            raise ValueError(f"excess_outs_{i}")
        if after_inning:
            raise ValueError(f"play_after_third_out_{i}")
        if rbi > runs:
            raise ValueError(f"rbi_above_runs_{i}")
        if runs:
            totals["away" if top else "home"] += runs
            scoring.append(dict(index=i, inning=inning, top=top, runs=runs, rbi=rbi, **totals))
    plays = live["plays"]["allPlays"]
    _minor_events(plays)
    if not plays:
        raise ValueError("no_plays")
    last = plays[-1]["about"]
    away, home = totals["away"], totals["home"]
    finish = "review_length"
    if last["isTopInning"]:
        if outs == 3 and home > away:
            finish = "unplayed_bottom"
    elif outs == 3:
        finish = "complete_bottom"
    elif scoring and scoring[-1]["index"] == len(plays) - 1 and home > away >= home - scoring[-1]["runs"]:
        finish = "walkoff_candidate"
    return dict(finish=finish, outs=outs, inning=last["inning"], scoring=scoring, runs=totals)


def _minor_events(plays: list[dict]) -> None:
    """A projected feed retains original play indices, even when event bodies are absent."""
    for i, play in enumerate(plays):
        kind = play["result"].get("eventType")
        if not isinstance(kind, str) or not kind.strip():
            raise ValueError(f"missing_result_{i}")
        batter = play["matchup"]["batter"]["id"]
        linked = False
        seen: set[tuple] = set()
        terminal: set[int] = set()
        for row in play["runners"]:
            detail, move = row["details"], row["movement"]
            runner = detail["runner"]["id"]
            event = detail.get("eventType")
            if not isinstance(event, str) or not event.strip():
                raise ValueError(f"missing_runner_event_{i}")
            index = detail.get("playIndex")
            if type(index) is not int or index < 0:
                raise ValueError(f"invalid_runner_index_{i}")
            key = (runner, index, event, move["end"])
            if key in seen:
                raise ValueError(f"repeated_runner_movement_{i}")
            seen.add(key)
            if move["isOut"] or move["end"] == "score":
                if runner in terminal:
                    raise ValueError(f"repeated_terminal_runner_{i}")
                terminal.add(runner)
            linked |= runner == batter and event == kind
        # Pickoffs and other runner-only results do not always charge the batter.
        if not linked and kind in {
            "single",
            "double",
            "triple",
            "home_run",
            "walk",
            "intent_walk",
            "hit_by_pitch",
            "field_out",
            "force_out",
            "strikeout",
            "grounded_into_double_play",
            "sac_bunt",
            "sac_fly",
        }:
            raise ValueError(f"unlinked_batter_event_{i}")


def _minor_batters(feed: dict) -> dict[str, Any]:
    """Compare player credits directly. The same team total can hide a swapped hit."""
    plays, official = src.mlb_box(feed)[0], src.mlb_official_box(feed)[0]
    left, right = (
        {(row["team_id"], row["player_id"]): row for row in frame.iter_rows(named=True)} for frame in (plays, official)
    )
    changes = []
    for key in sorted(left.keys() | right.keys()):
        for stat in box.MLB_BATTING:
            actual = left.get(key, {}).get(stat)
            expected = right.get(key, {}).get(stat)
            if actual != expected:
                changes.append((key, stat, actual, expected))
    return {"paired": len(left.keys() & right.keys()), "differences": changes}


def review(game: dict[str, Any], *, minor_sport: int | None = None) -> dict[str, Any]:
    """Report every required count, incomplete feed and disagreement by side."""
    lines: dict[str, box.Lines] = {}
    failures = {}
    sources = _SOURCES if minor_sport is None else {k: v for k, v in _SOURCES.items() if v[0] == "mlb"}
    for source, (provider, reader, _) in sources.items():
        if not isinstance(game.get(provider), dict):
            failures[source] = "missing_payload"
            continue
        try:
            lines[source] = reader(game[provider])
        except (
            AttributeError,
            KeyError,
            IndexError,
            TypeError,
            ValueError,
            OverflowError,
            pl.exceptions.PolarsError,
        ) as exc:
            failures[source] = type(exc).__name__
    # The play reader also serves isolated runner and fielding examples.
    # A whole-game comparison needs actual plate appearances for both sides.
    if "plays" in lines:
        for side in ("away", "home"):
            if not lines["plays"][side]["pa"]:
                lines["plays"][side] = {k: v for k, v in lines["plays"][side].items() if k == "e"}
                other = "home" if side == "away" else "away"
                lines["plays"][other].pop("e", None)
                failures[f"plays_{side}"] = "no_plate_appearances"
    mlb = game.get("mlb")
    pk = mlb.get("gamePk") if isinstance(mlb, dict) else None
    if not isinstance(pk, int) or isinstance(pk, bool) or pk <= 0:
        failures["game_pk"] = "invalid"
        pk = None
    ending = None
    batters = None
    if minor_sport is not None:
        try:
            _minor_schedule(game, minor_sport, pk, lines.get("official", {}))
        except (KeyError, TypeError, AttributeError):
            failures["schedule"] = "incomplete"
        except ValueError as exc:
            failures["schedule"] = str(exc)
        if "plays" in lines and "official" in lines:
            try:
                ending = _minor_plays(game["mlb"])
                if ending["finish"] == "review_length":
                    failures["minor_finish"] = "verify_shortened_or_incomplete"
                if any(ending["runs"][club] != lines["official"][club]["r"] for club in ("home", "away")):
                    failures["minor_score"] = "runner_total_disagreement"
                batters = _minor_batters(game["mlb"])
                if batters["differences"]:
                    failures["batters"] = "different_credits"
            except (KeyError, TypeError, AttributeError, OverflowError, pl.exceptions.PolarsError):
                failures["minor_plays"] = "incomplete"
            except ValueError as exc:
                failures["minor_plays"] = str(exc)
    rows: list[dict[str, Any]] = []
    for side in ("away", "home"):
        for stat in _MLB:
            values = {
                s: lines.get(s, {}).get(side, {}).get(stat) for s, (_, _, fields) in sources.items() if stat in fields
            }
            missing = [s for s, v in values.items() if v is None]
            conflict = len({v for v in values.values() if v is not None}) > 1
            rows.append({"side": side, "stat": stat, "values": values, "missing": missing, "conflict": conflict})
    statcast = _savant(game["statcast"], pk, lines.get("official", {}), failures) if "statcast" in game else None
    unknown = sum(len(r["missing"]) for r in rows)
    conflicts = sum(r["conflict"] for r in rows)
    return {
        "game_pk": pk,
        "scope": "minor_schedule_and_feed" if minor_sport is not None else "cross_provider",
        "minor_sport": minor_sport,
        "minor_batters": batters,
        "minor_ending": ending,
        "statcast": statcast,
        "status": "review" if failures or unknown or conflicts else "clean",
        "missing_counts": unknown,
        "conflicts": conflicts,
        "failures": failures,
        "rows": rows,
    }


def main(argv: list[str] | None = None) -> int:
    """Write the scorecard and exit 0 on agreement, 1 for review or 2 on invalid input."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--minor-sport", type=int)
    args = parser.parse_args(argv)
    try:
        raw = args.capture.read_bytes()
        game = json.loads(gzip.decompress(raw) if raw.startswith(b"\x1f\x8b") else raw)
        if not isinstance(game, dict):
            raise ValueError("expected one capture object")
        output = review(game, minor_sport=args.minor_sport)
        print(json.dumps(output, allow_nan=False))
    except (OSError, EOFError, ValueError, zlib.error) as exc:
        parser.error(str(exc))
    return int(output["status"] != "clean")


if __name__ == "__main__":
    raise SystemExit(main())
