"""Trace one weekly ESPN NFL player difference back to recorded play credits."""

from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path
from decimal import Decimal

import polars as pl

from tools.validation.box_audit import verified_detail

from tools.validation.checks import boxscore_parity_sources as src


def _key(value: object) -> str | int | None:
    if isinstance(value, str) and value.isascii() and value.isdigit() and len(value) <= 19:
        return value if 0 < int(value) < 2**63 else None
    return value if type(value) is int and 0 < value < 2**63 else None


def _identity(frame: pl.DataFrame, column: str) -> pl.Expr:
    """Preserve string identities, including leading zeros, as the box reducer does."""
    if frame.schema.get(column) == pl.String:
        return pl.col(column)
    return src._nfl_whole(frame, column)


_Credit = tuple[str | int | None, int | None]


def _summary(rows: list[_Credit]) -> dict:
    """Preserve unknown contributions and show a bounded, deterministic sample."""
    known = [amount for _, amount in rows if amount is not None]
    missing = len(rows) - len(known)
    sample = sorted(rows, key=lambda row: (row[0] is None, row[0] or 0, row[1] is None, row[1] or 0))[:5]
    return {
        "rows": len(rows),
        "unknown_amounts": missing,
        "known_subtotal": sum(known) if known else None,
        "total": sum(known) if rows and not missing else None,
        "sample": [{"play_id": play, "amount": amount} for play, amount in sample],
    }


_GAME_CONTEXT = ("homeTeamId", "awayTeamId", "start.def_pos_team.id")
_PASSERS = ("passer_player_id", "receiver_player_id")
_EVENT_FLAGS = (
    "completion",
    "target",
    "pass_attempt",
    "rush",
    "sack",
    "int",
    "pass_td",
    "rush_td",
    "touchdown",
    "scoringPlay",
    "offense_score_play",
    "isPenalty",
    "isTurnover",
)


def _context(scope: pl.DataFrame) -> pl.DataFrame:
    """Select only fields needed to explain the selected credits, including absent columns."""
    return scope.select(
        *(_identity(scope, key).alias(key) for key in (*_GAME_CONTEXT, *_PASSERS, "end.pos_team.id")),
        *(
            src._nfl_whole(scope, key).alias(key)
            for key in (
                "air_yards",
                "yards_after_catch",
                "statYardage",
                "start.yardsToEndzone",
                "end.yardsToEndzone",
                "drive_offense_yards",
            )
        ),
        *(
            pl.col(key) if scope.schema.get(key) == pl.Boolean else pl.lit(None, dtype=pl.Boolean).alias(key)
            for key in _EVENT_FLAGS
        ),
        has_lateral=pl.col("yds_lateral").is_not_null() if "yds_lateral" in scope else pl.lit(None, dtype=pl.Boolean),
    )


def _check_credit(row: dict, team: str | int, flag: str, yards: str | None, amount: int | None) -> list[str]:
    """Corroboration only. A gain on a penalty, turnover or lateral may differ from play yardage."""
    issues = []
    home, away, defense = (_key(row[k]) for k in _GAME_CONTEXT)
    if None in (home, away, defense):
        issues.append("unknown_matchup")
    elif str(team) == str(defense) or {str(team), str(defense)} != {str(home), str(away)}:
        issues.append("conflicting_matchup")

    required: dict[str, bool] = {}
    if flag in ("completion", "target", "int", "pass_td"):
        required["pass_attempt"] = True
    if flag in ("completion", "target", "pass_attempt", "int", "pass_td"):
        required.update(sack=False, rush=False)
    if flag in ("rush", "rush_td"):
        required.update(pass_attempt=False, completion=False)
    if flag == "target" and _key(row["passer_player_id"]) is None:
        issues.append("missing_target_passer")
    if flag in ("completion", "pass_td"):
        required.update(completion=True, target=True, int=False)
        if any(_key(row[k]) is None for k in _PASSERS):
            issues.append("missing_passer_or_receiver")
    if flag == "int":
        required["completion"] = False
    if flag in ("pass_td", "rush_td"):
        required.update(touchdown=True, scoringPlay=True, offense_score_play=True)
        required["rush"] = flag == "rush_td"
        required["rush_td" if flag == "pass_td" else "pass_td"] = False
    for key, expected in required.items():
        if row[key] is None:
            issues.append("unknown_" + key)
        elif row[key] is not expected:
            issues.append("conflicting_" + key)

    if yards:
        if amount is None:
            issues.append("unknown_gain")
        elif any(row[k] is not False for k in ("isPenalty", "isTurnover", "has_lateral")):
            issues.append("gain_not_comparable")
        else:
            # A field flip at a change of possession uses different coordinates.
            end_team = _key(row["end.pos_team.id"])
            start, end = row["start.yardsToEndzone"], row["end.yardsToEndzone"]
            if str(end_team) != str(team):
                issues.append("unknown_gain_side" if end_team is None else "changed_gain_side")
            elif start is None or end is None:
                issues.append("incomplete_field_position")
            elif not 0 <= start <= 100 or not 0 <= end <= 100:
                issues.append("invalid_field_position")
            elif start - end != amount:
                issues.append("conflicting_field_gain")
            if row["drive_offense_yards"] is not None and row["drive_offense_yards"] != amount:
                issues.append("conflicting_drive_gain")
            net = row["statYardage"]
            if net != amount:
                issues.append("unknown_play_gain" if net is None else "conflicting_play_gain")
            if yards == "yds_receiving":
                air, after = row["air_yards"], row["yards_after_catch"]
                if air is None or after is None:
                    issues.append("unknown_air_or_yac")
                elif air + after != amount:
                    issues.append("conflicting_air_plus_yac")
    return issues


def football(plays: pl.DataFrame, example: dict, *, supported_plays: list[_Credit] | None = None) -> dict:
    """Inspect the requested NFL stat. Other players' credits never enter the player's totals.

    The grader includes credits with an unknown penalty flag. Keep that convention
    visible and separate from explicit no-plays. Side rows without a known player
    provide context only. A missing credit is not evidence of a recorded zero.
    """
    game, team, player = (_key(example.get(k)) for k in ("game_id", "team_id", "player_id"))
    stat = example.get("stat")
    if game is None or team is None or player is None or stat not in src.ESPN_NFL:
        raise ValueError("invalid NFL comparison key or statistic")
    flag, yards, actor = src._NFL_CREDITS[stat]
    flags = []
    if not plays.height or "game_id" not in plays:
        return {"flags": ["No NFL play evidence for this game"]}
    scope = plays.filter(_identity(plays, "game_id").cast(pl.String) == str(game))
    if not scope.height:
        return {"flags": ["No NFL play evidence for this game"]}
    if scope.schema.get(flag) != pl.Boolean:
        return {"flags": ["Missing or invalid NFL credit flag"]}
    penalty = "penalty_no_play"
    no_play = pl.col(penalty) if scope.schema.get(penalty) == pl.Boolean else pl.lit(None, dtype=pl.Boolean)
    lines = scope.select(
        play=_identity(scope, "id"),
        side=_identity(scope, "start.pos_team.id"),
        who=_identity(scope, actor),
        applies=pl.col(flag),
        excluded=no_play,
        amount=src._nfl_whole(scope, yards) if yards else pl.lit(1),
    )
    context = _context(scope)
    issue_counts: Counter[str] = Counter()
    issue_samples: list[dict] = []
    supported: list[_Credit] = []
    occurrences = Counter(lines["play"])
    counted: list[_Credit] = []
    nullified: list[_Credit] = []
    unassigned: list[_Credit] = []
    unknown_penalty = unknown_flag = unidentified = repeated = other_side = 0
    for i, (play, side, who, applies, excluded, amount) in enumerate(lines.iter_rows()):
        if side != team:
            other_side += int(who == player and applies is True)
            continue
        if who == player and applies is None:
            unknown_flag += 1
        if applies is not True:
            continue
        if _key(who) is None and excluded is not True:
            unassigned.append((_key(play), amount))
        elif who == player:
            bucket = nullified if excluded else counted
            bucket.append((_key(play), amount))
            if excluded is not True:
                issues = _check_credit(context.row(i, named=True), team, flag, yards, amount)
                issue_counts.update(issues)
                if issues:
                    issue_samples.append({"play_id": _key(play), "issues": issues})
                    issue_samples.sort(key=lambda item: (item["play_id"] is None, item["play_id"] or 0, item["issues"]))
                    del issue_samples[5:]
                if not issues and excluded is False and _key(play) is not None and occurrences[play] == 1:
                    supported.append((_key(play), amount))
            unknown_penalty += int(excluded is None)
            if _key(play) is None:
                unidentified += 1
            elif occurrences[play] > 1:
                repeated += 1
    for condition, label in (
        (issue_counts, "Player credit needs context review"),
        (not counted, "No recorded player credit for this stat"),
        (any(v is None for _, v in counted), "Unknown yardage on credited plays"),
        (nullified, "Player credits on nullified plays"),
        (unassigned, "Team credits without a usable player ID"),
        (unknown_penalty, "Unknown no-play status"),
        (unknown_flag, "Unknown player credit flag"),
        (other_side, "Player appears with another or unknown possession team"),
        (unidentified, "Player credit without a usable play ID"),
        (repeated, "Player credit shares a play ID with another row"),
    ):
        if condition:
            flags.append(label)
    if supported_plays is not None:
        supported_plays.extend(supported)
    return {
        "scope": "game_team_player_stat",
        "unit": "yards" if yards else "events",
        "counted": _summary(counted),
        "credit_context": {
            "issues": dict(issue_counts),
            "sample": issue_samples,
            "supported_rows": len(supported),
            "supported_subtotal": _summary(supported)["known_subtotal"],
            "unverified_rows": len(counted) - len(supported),
        },
        "nullified": _summary(nullified),
        "unassigned_team": _summary(unassigned),
        "unknown_penalty_rows": unknown_penalty,
        "unknown_flag_rows": unknown_flag,
        "other_side_rows": other_side,
        "missing_play_id_rows": unidentified,
        "repeated_play_id_rows": repeated,
        "flags": flags,
    }


def _receiving_trace(
    plays: pl.DataFrame, game: str | int, team: str | int, player: str | int, expected: int, changes: dict
) -> dict:
    """Compare the release's credited plays to the measured rebuild, not the official sum."""
    supported: list[_Credit] = []
    evidence = football(
        plays, dict(game_id=game, team_id=team, player_id=player, stat="rec_yards"), supported_plays=supported
    )
    counted = evidence.get("counted", {})
    observed = counted.get("total")
    if observed is None:
        state = "incomplete" if counted.get("rows") else "unavailable"
    elif observed != expected:
        state = "changed_input"
    elif evidence["flags"]:
        state = "reproduced_with_warnings"
    else:
        state = "reproduced"
    # An opposing delta alone never nominates a player. A supported single play
    # can explain the exact signed gap only when the local replay matches.
    delta = changes[player]
    opposing = sorted(k for k, v in changes.items() if v == -delta)
    matches = (
        sorted(key for key, amount in supported if key is not None and amount == delta) if state == "reproduced" else []
    )
    witnesses = dict(
        play_count=len(matches),
        play_sample=matches[:5],
        opposite_player_count=len(opposing),
        opposite_player_sample=opposing[:5],
        single_play_pair=len(matches) == len(opposing) == 1,
    )
    return dict(player_id=player, expected_rebuild=expected, state=state, evidence=evidence, exact_gap=witnesses)


def _receiver_moves(before: pl.DataFrame, after: pl.DataFrame, team: str | int) -> dict:
    """Compare retained, uniquely identified completions within a single game."""
    fields = {"id", "start.pos_team.id", "completion", "penalty_no_play", "receiver_player_id", "yds_receiving"}
    missing = sorted(fields - set(before.columns) | (fields - set(after.columns)))
    if missing or before.is_empty() or after.is_empty():
        return dict(status="unavailable", missing=missing)

    def projection(frame: pl.DataFrame) -> tuple[dict, dict, int]:
        lines = frame.select(
            play=_identity(frame, "id"),
            side=_identity(frame, "start.pos_team.id"),
            actor=_identity(frame, "receiver_player_id"),
            yards=src._nfl_whole(frame, "yds_receiving"),
            excluded=pl.col("penalty_no_play"),
            complete=pl.col("completion"),
        )
        counts = Counter(lines["play"])
        usable = {}
        reasons = {}
        unkeyed = 0
        for play, side, who, yards, excluded, complete in lines.iter_rows():
            if _key(play) is None:
                unkeyed += 1
            elif counts[play] > 1:
                reasons[play] = "duplicate_play"
            elif side != team:
                reasons[play] = "unknown_side" if _key(side) is None else "other_side"
            elif excluded is not False:
                reasons[play] = "nullified" if excluded is True else "unknown_no_play"
            elif complete is not True:
                reasons[play] = "not_completed" if complete is False else "unknown_completion"
            elif _key(who) is None:
                reasons[play] = "unknown_receiver"
            elif yards is None:
                reasons[play] = "unknown_gain"
            else:
                usable[play] = (who, yards)
        return usable, reasons, unkeyed

    old, left_issues, left_missing = projection(before)
    new, right_issues, right_missing = projection(after)

    def explain(keys: set, issues: dict) -> dict:
        counts = Counter(issues.get(k, "absent") for k in keys)
        return dict(
            counts=dict(counts), examples=[dict(play_id=k, reason=issues.get(k, "absent")) for k in sorted(keys)[:5]]
        )

    shared = old.keys() & new.keys()
    moves = []
    for key in sorted(shared):
        (previous, left), (current, right) = old[key], new[key]
        if previous != current:
            moves.append(
                dict(
                    play_id=key,
                    previous=previous,
                    current=current,
                    before_yards=left,
                    after_yards=right,
                    same_gain=left == right,
                )
            )
    return dict(
        status="observed" if shared else "no_shared_completion",
        shared=len(shared),
        unkeyed_rows=dict(before=left_missing, after=right_missing),
        lost_evidence=explain(old.keys() - shared, right_issues),
        gained_evidence=explain(new.keys() - shared, left_issues),
        only_before=len(old) - len(shared),
        only_after=len(new) - len(shared),
        moves=moves,
    )


def _move_residuals(changes: dict, measured: dict) -> list[dict]:
    """Compare signed credit movement to weekly gaps. Neither release is assumed official."""
    if changes["status"] != "observed":
        return []
    impacts: Counter = Counter()
    references: dict[tuple, list] = {}
    for move in changes["moves"]:
        for person, amount in ((move["previous"], -move["before_yards"]), (move["current"], move["after_yards"])):
            impacts[person] += amount
            references.setdefault((type(person).__name__, person), []).append(move["play_id"])
    result = []
    for (_, person), ids in sorted(references.items()):
        delta = measured.get(person)
        net = impacts[person]
        result.append(
            dict(
                player_id=person,
                moved_yards=net,
                weekly_gap=delta,
                residual=delta - net if delta is not None else None,
                play_count=len(ids),
                play_sample=ids[:5],
            )
        )
    return result


def receiving_review(
    summary: dict, detail: bytes, *, plays: pl.DataFrame | None = None, prior_plays: pl.DataFrame | None = None
) -> dict:
    """Rank observed player discrepancies by game and side in a verified weekly table.

    Opposing changes may point to lateral or scorer attribution. A zero net
    among measured rows does not establish team parity or suggest a repair.
    """
    if prior_plays is not None and plays is None:
        raise ValueError("Prior plays need a current release")
    rows, _ = verified_detail(summary, detail, "player", "ESPN NFL players-player")
    expected: dict[tuple, int] = {}
    related: dict[tuple, dict[str, dict]] = {}
    unknown: dict[tuple, Counter] = {}
    for game, team, player, kind, stat, official, rebuilt in rows.select(
        "game_id", "team_id", "player_id", "kind", "stat", "official", "rebuilt"
    ).iter_rows():
        side = (game, team)
        if kind != "difference":
            unknown.setdefault(side, Counter())[kind] += 1
            continue
        if stat not in ("rec_yards", "pass_yards", "completions", "receptions", "targets"):
            continue
        if any(_key(key) is None for key in (game, team, player)):
            raise ValueError("invalid football identity in discrepancy")
        values = related.setdefault(side, {}).setdefault(stat, {})
        if player in values:
            raise ValueError("repeated NFL player discrepancy")
        values[player] = int(Decimal(rebuilt)) - int(Decimal(official))
        if stat == "rec_yards":
            expected[game, team, player] = int(Decimal(rebuilt))
    cases = []
    for (game, team), stats in related.items():
        if "rec_yards" not in stats:
            continue
        values = stats["rec_yards"]
        net = sum(values.values())
        absolute = sum(map(abs, values.values()))
        cases.append(
            dict(
                game_id=game,
                team_id=team,
                related={
                    stat: [dict(player_id=k, delta=d) for k, d in sorted(changes.items())]
                    for stat, changes in sorted(stats.items())
                    if stat != "rec_yards"
                },
                unmeasured=dict(unknown.get((game, team), {})),
                net=net,
                absolute=absolute,
                offset_yards=(absolute - abs(net)) // 2,
                players=[dict(player_id=k, delta=values[k]) for k in sorted(values)],
            )
        )
        if plays is not None:
            scope = (
                plays.filter(_identity(plays, "game_id").cast(pl.String) == str(game))
                if "game_id" in plays
                else plays.clear()
            )
            if prior_plays is not None:
                prior = (
                    prior_plays.filter(_identity(prior_plays, "game_id").cast(pl.String) == str(game))
                    if "game_id" in prior_plays
                    else prior_plays.clear()
                )
                transitions = _receiver_moves(prior, scope, team)
                transitions["player_impacts"] = _move_residuals(transitions, values)
                cases[-1]["receiver_changes"] = transitions
            cases[-1]["play_traces"] = [
                _receiving_trace(scope, game, team, who, expected[game, team, who], values) for who in sorted(values)
            ]
    cases.sort(key=lambda c: (-c["absolute"], c["game_id"], c["team_id"]))
    return dict(
        cases=cases,
        absolute=sum(c["absolute"] for c in cases),
        net=sum(c["net"] for c in cases),
        measured_differences=sum(len(c["players"]) for c in cases),
    )


def main(argv: list[str] | None = None) -> int:
    """Read an unpacked weekly table. Absent related differences are not proof of agreement."""
    from tools.validation.box_history import _evidence_json

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--plays", type=Path, help="Optional local ESPN NFL play release Parquet for credit replay")
    parser.add_argument(
        "--prior-plays", type=Path, help="Earlier local Parquet to locate receiver changes on shared completions"
    )
    args = parser.parse_args(argv)
    root = args.directory / "ESPN NFL players-player"
    try:
        data = receiving_review(
            _evidence_json(root.with_suffix(".json").read_bytes()),
            root.with_suffix(".parquet").read_bytes(),
            prior_plays=pl.read_parquet(args.prior_plays) if args.prior_plays is not None else None,
            plays=pl.read_parquet(args.plays) if args.plays is not None else None,
        )
    except (OSError, ValueError, TypeError, KeyError, pl.exceptions.PolarsError, pl.exceptions.PanicException):
        parser.error("Missing or invalid weekly NFL player table or play evidence")
    print(json.dumps(data, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
