"""Side and player evidence for weekly NCAA batting examples. No name reassignment."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
import re

import polars as pl

from tools.validation.checks import boxscore_parity_sources as src


@dataclass
class _Panel:
    values: dict[str, dict[str, int | None]]
    bad_keys: int
    invalid: Counter[str]
    impossible: Counter[str]

    def total(self, stat: str) -> int | None:
        lines = self.values[stat]
        if self.bad_keys or not lines or None in lines.values():
            return None
        return sum(v for v in lines.values() if v is not None)


def _lines(frame: pl.DataFrame, example: dict) -> _Panel:
    """Keep undamaged counts on other lines when a key or statistic is incomplete."""
    rows = frame.filter((pl.col("game_id") == example["game_id"]) & (pl.col("team_id") == example["team_id"]))
    if rows.height > 10_000:
        raise ValueError("too many batting lines")
    keys = Counter(rows["player_id"].to_list())
    panel = _Panel({stat: {} for stat in src.NCAA_BATTING}, 0, Counter(), Counter())
    for line in rows.iter_rows(named=True):
        player = line["player_id"]
        if not isinstance(player, str) or not player.strip() or player.strip() != player or keys[player] != 1:
            panel.bad_keys += 1
            continue
        known: dict[str, int] = {}
        for stat, values in panel.values.items():
            value = line.get(stat)
            if type(value) is int and value >= 0:
                known[stat] = value
            elif value is not None:
                panel.invalid[stat] += 1
            values[player] = known.get(stat)
        # These are lower bounds even if one component is unknown.
        if "ab" in known and known.get("h", 0) + known.get("k", 0) > known["ab"]:
            panel.impossible["hits_and_strikeouts_above_ab"] += 1
        if "h" in known and sum(known.get(k, 0) for k in ("2b", "3b", "hr")) > known["h"]:
            panel.impossible["extra_base_hits_above_hits"] += 1
    return panel


def _deltas(left: dict[str, int | None], right: dict[str, int | None]) -> dict[str, int]:
    deltas = {}
    for player in left.keys() & right.keys():
        ours, ref = left[player], right[player]
        if ours is not None and ref is not None:
            deltas[player] = ours - ref
    return deltas


def _unpaired(values: dict[str, int | None], other: dict[str, int | None], bad_keys: int) -> int | None:
    """Only credit exclusive lines when every key and exclusive value is known."""
    exclusive = [values[k] for k in values.keys() - other.keys()]
    if bad_keys or None in exclusive or not values or not other:
        return None
    return sum(v for v in exclusive if v is not None)


def _credits(left: _Panel, right: _Panel, flags: list[str]) -> dict:
    """Report unmatched and unknown counts separately from offsetting credit errors."""
    stats = {}
    for stat, ours in left.values.items():
        official = right.values[stat]
        deltas = _deltas(ours, official)
        surplus = sum(v for v in deltas.values() if v > 0)
        deficit = -sum(v for v in deltas.values() if v < 0)
        bad_keys = left.bad_keys + right.bad_keys
        extra = _unpaired(ours, official, bad_keys)
        absent = _unpaired(official, ours, bad_keys)
        residual = None if extra is None or absent is None else extra - absent
        shared_net = surplus - deficit
        stats[stat] = {
            "shared_net": shared_net,
            "rebuilt_only_sum": extra,
            "official_only_sum": absent,
            "unpaired_net": residual,
            "unpaired_opposes_shared": None
            if residual is None or len(deltas) != len(ours.keys() & official.keys())
            else residual * shared_net < 0,
            "rebuilt_player_sum": left.total(stat),
            "official_player_sum": right.total(stat),
            "compared": len(deltas),
            "unknown_shared": len(ours.keys() & official.keys()) - len(deltas),
            "different": sum(v != 0 for v in deltas.values()),
            "surplus": surplus,
            "deficit": deficit,
        }
    if any(row["unpaired_opposes_shared"] for row in stats.values()):
        flags.append("Exclusive batting lines offset a shared-player discrepancy")
    if any(row["surplus"] and row["deficit"] for row in stats.values()):
        flags.append("Opposing player credit differences can cancel")
    if any(row["different"] for key, row in stats.items() if key != "ab"):
        flags.append("Shared batter lines disagree beyond at bats")
    if any(row["unknown_shared"] for row in stats.values()):
        flags.append("Incomplete shared batting counts")
    if left.bad_keys or right.bad_keys:
        flags.append("Blank or repeated batter keys")
    if left.invalid or right.invalid or left.impossible or right.impossible:
        flags.append("Invalid or inconsistent batting counts")
    return {
        "scope": "supplied_identified_batter_lines",
        "stats": stats,
        "bad_keys": [left.bad_keys, right.bad_keys],
        "invalid_counts": [left.invalid, right.invalid],
        "impossible_lines": [left.impossible, right.impossible],
    }


def _event_checks(plays: pl.DataFrame) -> pl.DataFrame:
    """A play number must identify one event in the entire contest, including the other side."""
    citable = pl.lit(False)
    if "play_number" in plays and plays.schema["play_number"].is_integer():
        key = pl.col("play_number")
        citable = key.is_not_null() & (key > 0) & key.is_unique()
    sac = pl.col("sac_type").fill_null("").str.strip_chars().str.to_lowercase()
    valid = sac.is_in(["", "fly", "bunt", "sf", "sh", "sac_hit"])
    if plays.schema.get("is_sacrifice") == pl.Boolean:
        valid &= pl.col("is_sacrifice").eq_missing(sac != "")
    else:
        valid = pl.lit(False)
    return plays.with_columns(_citable=citable, _unknown_sacrifice=~valid)


def _candidate(ours: dict, official: dict, player: str | None) -> bool:
    # A single long prefix on just one side is a clue, never a safe join.
    if not player or player in ours or not official.get(player):
        return False
    candidates = [key for key in ours if len(key) >= 10 and player.startswith(key)]
    if len(candidates) != 1:
        return False
    prefix = candidates[0]
    return (
        prefix not in official
        and ours[prefix] == official[player]
        and sum(key.startswith(prefix) for key in official) == 1
    )


def _run_evidence(side: pl.DataFrame, credit: dict, flags: list[str]) -> dict:
    """Count discrepancies on individual plays before they can cancel at team level."""
    issues: Counter[str] = Counter()
    samples: list[int] = []
    totals = Counter({"r": 0, "rbi": 0})
    for row in side.iter_rows(named=True):
        runs, rbi, runners = row.get("runs_scored"), row.get("rbi"), row.get("scoring_runners")
        problems = []
        for key, value in (("r", runs), ("rbi", rbi)):
            if type(value) is not int or not 0 <= value <= 4:
                problems.append(f"invalid_{key}")
            else:
                totals[key] += value
        if type(runs) is int and 0 <= runs <= 4:
            if type(rbi) is int and 0 <= rbi <= 4 and rbi > runs:
                problems.append("rbi_exceed_runs")
            if row.get("is_scoring_play") is not (runs > 0):
                problems.append("scoring_flag")
            if not isinstance(runners, list) or len(runners) != runs:
                problems.append("runner_count")
            elif any(not isinstance(name, str) or not name.strip() for name in runners):
                problems.append("unnamed_runner")
            elif len(set(runners)) != runs:
                problems.append("repeated_runner_label")
        if problems and row["_citable"] and len(samples) < 5:
            samples.append(row["play_number"])
        issues.update(problems)
    observed = {k: None if issues[f"invalid_{k}"] else v for k, v in totals.items()}
    for stat, total in observed.items():
        if total is None:
            continue
        for source in ("rebuilt", "official"):
            value = credit["stats"][stat][f"{source}_player_sum"]
            if value is not None and value != total:
                issues[f"{source}_{stat}_sum"] += 1
    if issues:
        flags.append("Review run and RBI attribution")
    return {"play_totals": observed, "issues": issues, "play_number_sample": samples}


def _outcome_evidence(side: pl.DataFrame, flags: list[str]) -> dict:
    """A runner out need not be a batter out. Counts are pre-delivery and can be absent."""
    issues: Counter[str] = Counter()
    samples: list[int] = []
    observed = 0
    hits = {"single", "double", "triple", "home_run"}
    non_hits = {"walk", "hit_by_pitch", "fielders_choice", "strikeout", "groundout", "lineout", "flyout", "popup"}
    for row in side.iter_rows(named=True):
        problems = []
        outs = row.get("outs_on_play")
        if type(outs) is not int or not 0 <= outs <= 3:
            problems.append("invalid_outs")
        else:
            if row.get("is_out") is True and not outs:
                problems.append("missing_batter_out")
            if row.get("is_double_play") is True and outs < 2:
                problems.append("double_play_outs")
        kind = row.get("play_type")
        if isinstance(kind, str) and (kind in hits or kind in non_hits) and row.get("is_hit") is not (kind in hits):
            problems.append("hit_marker")
        balls, strikes = row.get("count_balls"), row.get("count_strikes")
        if balls is not None or strikes is not None:
            if type(balls) is int and 0 <= balls <= 3 and type(strikes) is int and 0 <= strikes <= 2:
                observed += 1
            else:
                problems.append("invalid_pitch_count")
        if problems and row["_citable"] and len(samples) < 5:
            samples.append(row["play_number"])
        issues.update(problems)
    if issues:
        flags.append("Review outs, hits and pitch counts")
    return {"valid_pitch_counts": observed, "issues": issues, "play_number_sample": samples}


def _runner_links(side: pl.DataFrame, panels: tuple[_Panel, _Panel], flags: list[str]) -> dict:
    """Use identifiable secondary mentions as a lower bound. Do not publish names or transfer credits."""
    names = side.select(
        key=src._surname(pl.col("batter")), name=pl.col("batter").str.replace_all(r",\s+", ",")
    ).unique()
    known: dict[str, set[str]] = {}
    for key, name in names.iter_rows():
        if key and name:
            known.setdefault(key, set()).add(name)
    candidates: list[tuple[str | None, str, int | None]] = []
    for row in side.iter_rows(named=True):
        # Capture only an explicit Last,First subject. More complex wording stays unresolved.
        for clause in row["description"].split("; ")[1:]:
            marker = re.search(r"(?i)\b(stole\s+(?:second|third|home)|caught\s+stealing)\b", clause)
            if not marker:
                continue
            stat = "sb" if marker[1].lower().startswith("stole") else "cs"
            prefix = r"^([^\W\d_][\w'-]*,[^\W\d_][\w'-]*)"
            if stat == "cs":
                prefix += r"(?:\s+(?:is\s+)?out)?"
            subject = re.fullmatch(prefix, clause[: marker.start()].rstrip(), re.I)
            candidates.append(
                (
                    subject[1] if subject else None,
                    stat,
                    row.get("play_number") if row["_citable"] else None,
                )
            )
    evidence: Counter[str] = Counter()
    samples: list[int] = []
    linked: dict[tuple[str, str], set[int]] = {}
    if candidates:
        subjects = pl.DataFrame({"name": [r[0] for r in candidates]}, schema={"name": pl.String})
        keys = subjects.select(src._surname(pl.col("name"))).to_series()
        for (name, stat, index), key in zip(candidates, keys, strict=True):
            labels = known.get(key, set())
            if index is None:
                reason = "uncitable"
            elif key is None:
                reason = "unparsed"
            elif len(labels) > 1:
                reason = "ambiguous"
            elif name not in labels:
                reason = "unseen"
            else:
                linked.setdefault((stat, key), set()).add(index)
                continue
            evidence[reason] += 1
            if index is not None and index not in samples and len(samples) < 5:
                samples.append(index)
    shortfalls: dict[str, dict] = {}
    for label, panel in zip(("rebuilt", "official"), panels, strict=True):
        unknown = 0
        deficit: Counter[str] = Counter()
        for (stat, key), indices in linked.items():
            count = panel.values[stat].get(key)
            if count is None:
                unknown += 1
            elif count < len(indices):
                deficit[stat] += len(indices) - count
        shortfalls[label] = {"unknown_lines": unknown, "minimum_missing": dict(deficit)}
        if deficit or unknown:
            flags.append(f"Check {label} secondary runner coverage")
    if evidence:
        flags.append("Review unresolved secondary runner links")
    return {
        "resolved_play_links": sum(map(len, linked.values())),
        "unresolved": evidence,
        "play_number_sample": samples,
        "coverage": shortfalls,
    }


def _steals(side: pl.DataFrame, credit: dict, flags: list[str]) -> dict:
    """Locate runner wording independently of the primary event. Never infer a player."""
    markers = {
        "sb": re.compile(r"(?i)\bstole\s+(?:second|third|home)\b"),
        "cs": re.compile(r"(?i)\bcaught\s+stealing\b"),
    }
    missing = side.filter(pl.col("description").fill_null("").str.strip_chars() == "").height
    result = {}
    for stat, pattern in markers.items():
        total = secondary = multiple = unlinked = 0
        sample: list[int] = []
        for row in side.iter_rows(named=True):
            clauses = row["description"].split("; ")
            counts = [len(pattern.findall(text)) for text in clauses]
            observed = sum(counts)
            marked = row["play_type"] == ("stolen_base" if stat == "sb" else "caught_stealing")
            if marked and not observed:
                unlinked += 1
            if observed or marked:
                total += observed
                secondary += sum(counts[1:])
                multiple += int(observed > 1)
                if row["_citable"] and len(sample) < 5:
                    sample.append(row["play_number"])
        differences = {}
        for source in ("rebuilt", "official"):
            recorded = credit["stats"][stat][source + "_player_sum"]
            differences[source] = None if missing or unlinked or recorded is None else total - recorded
        if missing or unlinked or any(delta != 0 for delta in differences.values()):
            flags.append(f"Review {stat} descriptions against player lines")
        result[stat] = dict(
            mentions=total,
            secondary=secondary,
            multi_credit_plays=multiple,
            marked_without_wording=unlinked,
            play_number_sample=sample,
            mentions_minus_players=differences,
        )
    return {"missing_descriptions": missing, **result}


def _bunt_review(side: pl.DataFrame, relevant: pl.DataFrame, deltas: dict[str, int]) -> dict:
    """Separate error-assisted advances from known outs. Neither establishes sacrifice credit."""
    names: dict[str, set[str]] = {}
    for name, key in side.select("batter", key=src._surname(pl.col("batter"))).unique().iter_rows():
        if name and key:
            names.setdefault(key, set()).add(name)
    counts: Counter[str] = Counter()
    examples = []
    for play in relevant.with_columns(key=src._surname(pl.col("batter"))).iter_rows(named=True):
        key = play["key"]
        if not play["_citable"] or play["_unknown_sacrifice"] or len(names.get(key, ())) != 1:
            counts["ambiguous"] += 1
            continue
        outs = play.get("outs_on_play")
        error = play.get("error_position")
        movement = play.get("runners_advanced")
        runs = play.get("runs_scored")
        if type(outs) is not int or not 0 <= outs <= 3:
            reason = "unknown_outs"
        elif outs:
            reason = "recorded_out"
        elif (
            isinstance(error, str)
            and error.strip()
            and (
                (type(runs) is int and runs > 0)
                or (
                    isinstance(movement, list)
                    and any(
                        isinstance(m, str) and m.strip() and not m.startswith(str(play["batter"]) + "->")
                        for m in movement
                    )
                )
            )
        ):
            reason = "error_with_advance"
        else:
            reason = "other_no_out"
        counts[reason] += 1
        examples.append(dict(play_number=play["play_number"], context=reason, rebuilt_minus_official_ab=deltas[key]))
    return dict(contexts=counts, examples=sorted(examples, key=lambda row: row["play_number"])[:5])


def _score_changes(game: pl.DataFrame, flags: list[str]) -> dict:
    """Use adjacent observations only. A missing or repeated sequence number breaks the chain."""
    required = {"play_number", "score_home", "score_away", "runs_scored", "inning_top_bot"}
    if missing := required - set(game.columns):
        flags.append("Missing NCAA scoreboard inputs")
        return dict(status="unavailable", missing=sorted(missing))
    previous = None
    issues: Counter[str] = Counter()
    checked = 0
    samples: list[dict] = []
    for row in game.filter("_citable").sort("play_number").select(*sorted(required)).iter_rows(named=True):
        index = row["play_number"]
        score = (row["score_away"], row["score_home"])
        if any(type(v) is not int or v < 0 for v in score):
            previous = None
            issues["invalid_score"] += 1
            continue
        if previous is not None and index == previous[0] + 1:
            changes = [new - old for new, old in zip(score, previous[1])]
            half = row["inning_top_bot"]
            runs = row["runs_scored"]
            problems = []
            if min(changes) < 0:
                problems.append("score_decrease")
            if half not in ("top", "bot"):
                problems.append("unknown_half")
            elif changes[1 if half == "top" else 0]:
                problems.append("fielding_score_changed")
            if type(runs) is not int or runs < 0:
                problems.append("missing_runs")
            elif sum(changes) != runs:
                problems.append("run_difference")
            checked += 1
            if problems and len(samples) < 5:
                samples.append(dict(play_number=index, changes=changes, issues=problems))
            issues.update(problems)
        previous = index, score
    if issues or checked != game.height - 1:
        flags.append("Check NCAA scoring transitions")
    return dict(checked=checked, unverified=game.height - 1 - checked, issues=issues, sample=samples)


def baseball(plays: pl.DataFrame, example: dict, player_pair: tuple) -> dict:
    """Compare player credits within one school and contest. Paired diagnostics list rebuilt first."""
    game = plays.filter(pl.col("contest_id") == example["game_id"])
    game = _event_checks(game)
    side = game.filter(pl.col("batting") == example["team_id"])
    if side.is_empty():
        return {"flags": ["School label absent from raw plays"], "status": "unavailable"}
    left, right = (_lines(frame, example) for frame in player_pair[:2])
    ours, official = left.values["ab"], right.values["ab"]
    deltas = _deltas(ours, official)
    different = [k for k, delta in deltas.items() if delta]
    differences = sorted(deltas[k] for k in different)
    flags: list[str] = []
    credit = _credits(left, right, flags)
    run_evidence = _run_evidence(side, credit, flags)
    if differences:
        flags.append("Shared batter lines disagree on at bats")
    if ours.keys() != official.keys():
        flags.append("Unpaired batter keys")
    if left.total("ab") is None or right.total("ab") is None:
        flags.append("Incomplete batting lines")
    possible = not left.bad_keys and not right.bad_keys and _candidate(ours, official, example.get("player_id"))
    if possible:
        flags.append("Possible shortened batter name")
    sac = pl.col("sac_type").fill_null("").str.strip_chars()
    bunt = pl.col("description").fill_null("").str.contains(r"(?i)\bbunt\b")
    ab = src._ncaa_at_bat()
    choice = ab & (pl.col("play_type") == "fielders_choice") & bunt
    side = side.with_columns(description=src._runner_text())
    # Only exact surname keys. A suspected abbreviation cannot move a play into this sample.
    relevant = side.filter(choice & src._surname(pl.col("batter")).is_in(different))
    sample: list[int] = []
    if "play_number" in relevant and relevant.schema["play_number"].is_integer():
        sample = (
            relevant.filter(pl.col("_citable") & ~pl.col("_unknown_sacrifice"))["play_number"].sort().head(5).to_list()
        )
    counts = side.select(
        uncitable_plays=(~pl.col("_citable")).sum(),
        unverified_sacrifices=pl.col("_unknown_sacrifice").sum(),
        at_bats=ab.sum(),
        sacrifices=(sac != "").sum(),
        unnamed_at_bats=(ab & src._surname(pl.col("batter")).is_null()).sum(),
        bunt_choices=choice.sum(),
        unknown_types=pl.col("play_type").fill_null("unknown").is_in(["unknown", ""]).sum(),
    ).row(0, named=True)
    if counts["uncitable_plays"]:
        flags.append("Missing or repeated play numbers")
    if counts["unverified_sacrifices"]:
        flags.append("Unknown or conflicting sacrifice markers")
    if left.total("ab") is not None and left.total("ab") != counts["at_bats"]:
        flags.append("Player at bats do not sum to the play count")
    if counts["bunt_choices"]:
        flags.append("Check bunt choices counted as at bats")
    if counts["unnamed_at_bats"] or counts["unknown_types"]:
        flags.append("Incomplete batter or play evidence")
    return {
        "flags": flags,
        "scope": "school_game_ab",
        **counts,
        "batting_credit": credit,
        "run_evidence": run_evidence,
        "score_changes": _score_changes(game, flags),
        "runner_evidence": _steals(side, credit, flags),
        "runner_links": _runner_links(side, (left, right), flags),
        "outcome_evidence": _outcome_evidence(side, flags),
        "bunt_choices_on_differing_lines": relevant.height,
        "bunt_play_number_sample": sample,
        "bunt_review": _bunt_review(side, relevant, deltas),
        "rebuilt_player_ab": left.total("ab"),
        "official_player_ab": right.total("ab"),
        "shared_batters_compared": len(deltas),
        "different_batters": len(differences),
        "rebuilt_minus_official_sample": differences[:5],
        "rebuilt_only_batters": len(ours.keys() - official.keys()),
        "official_only_batters": len(official.keys() - ours.keys()),
        "possible_short_name": possible,
    }
