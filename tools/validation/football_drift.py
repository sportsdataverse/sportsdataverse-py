"""Reconcile #415 on downloaded football releases without fetching or changing them.

Run from a checkout with python -m tools.validation.football_drift ROOT.
Use the three GitHub release tag names as subdirectories of ROOT. The output
is JSON Lines, one record per input file plus one per finding. Point to a
complete set of seasons when comparing with validation-cron. This diagnostic
does not replace the validation gate.

Pass --identities <cfbfastR-cfb-raw/cfb> --reparse to see every affected
key, description and original participant ID beside the current parser
matches. A missing current row means a key mismatch, not a missing raw play.
The December 2026 audit found the four unmatched keys in the raw drives of
400869336 and 401249031. Each had a numeric role token and no passing box
match for the recorded ID. The same held for seven of the 24 still unnamed
passers. The other 17 had no usable participant. The remaining 34 of 62
release findings already had a name on replay. Including game_rosters/json
now corroborates two additional throws by Brandon Summers in 292480221.
His unique game jersey, passing line and yards agree. With these rosters,
36 passers are named and 22 remain unnamed on the 58 matched keys.
For a CFB-only replay, run
python -m tools.validation.football_drift ROOT --college-only --identities CFB --reparse
where ROOT/espn_cfb_model_pbp holds the release parquets and CFB contains
json/raw, play_participants/json and game_rosters/json from the same checkout.
Each numeric passer gets a jersey_match with the original token, offense,
candidate IDs and an exact, ambiguous or absent verdict. The outer status
describes participant evidence alone. Inspect current separately for excluded
keys. A roster candidate alone never establishes a name. Among the 24
matched numeric plays, two were exact, seven ambiguous and 15 absent.
Four more raw keys were excluded on replay and are reported separately
with reason 'unmatched play'.

The 1999 NFL descriptions
used bracketed numbers for all 169 passers, 101 rushers and 142 receivers.
These are diagnostic counts. No capture or release record is edited.
"""

from __future__ import annotations

import argparse
import json
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from pathlib import Path

import polars as pl

from tools.validation.checks import definitional, schema_contract
from tools.validation.registry import DATASETS, _resolve_spec

RELEASES = {
    "nfl_model_pbp": ("nfl_model_pbp", "model_pbp"),
    "cfb_model_pbp": ("espn_cfb_model_pbp", "model_pbp"),
    "nfl_espn_adv_team": ("espn_nfl_adv_team", "adv_team"),
}


def _description_sources(rule_name: str, frame: pl.DataFrame) -> dict[str, int]:
    """Explain #415 historical name mismatches without changing the verdict."""
    role = rule_name.removesuffix("_name_appears_in_desc")
    if role not in {"passer", "receiver", "rusher", "td"} or role == rule_name:
        return {}
    rule = next(rule for rule in definitional.RULES["nfl_model_pbp"] if rule.name == rule_name)
    name = pl.col(f"{role}_player_name")
    compact = name.str.replace(r"^([A-Z]\.) +", "$1")
    desc = pl.col("desc")
    review = desc == "*** play under review ***"
    spacing = (compact != name) & desc.str.contains(compact, literal=True)
    return (
        frame.filter(rule.violation)
        .select(initial_spacing=spacing.sum(), review_placeholder=review.sum(), other=(~(spacing | review)).sum())
        .row(0, named=True)
    )


def replay(root: Path, *, college_only: bool = False) -> Iterator[dict]:
    """Report even clean files and retain the exact keys for each sampled violation."""
    for dataset, (tag, stem) in RELEASES.items():
        if college_only and dataset != "cfb_model_pbp":
            continue
        paths = sorted((root / tag).glob(f"{stem}_[0-9][0-9][0-9][0-9].parquet"))
        if not paths:
            raise FileNotFoundError(f"No season assets for {tag} under {root}")
        for path in paths:
            spec = replace(DATASETS[dataset], parquet_glob=str(path))
            frame, ctx = _resolve_spec(spec)
            evidence = {"dataset": dataset, "asset": path.name}
            yield {**evidence, "rows": frame.height}
            for check in (schema_contract, definitional):
                for finding in check.run(dataset, frame, ctx):
                    detail = finding.to_dict()
                    if dataset == "nfl_model_pbp" and check is definitional:
                        counts = _description_sources(finding.locator["rule"], frame)
                        if counts:
                            detail["description_sources"] = counts
                    yield {**evidence, **detail}


def _identity_rows(dataset: str, frame: pl.DataFrame) -> Iterator[dict]:
    """Use the validator predicates on every row, not just sampled finding keys."""
    keys = DATASETS[dataset].join_keys
    for rule in definitional.RULES[dataset]:
        if rule.name not in definitional._ATTRIBUTION:
            continue
        text, name, pattern = definitional._ATTRIBUTION[rule.name]
        player_id = name.removesuffix("name") + "id"
        for row in (
            frame.filter(rule.violation)
            .select(
                *keys,
                source=text,
                numeric=pl.col(name).is_null() & pl.col(text).str.contains(pattern).fill_null(False),
                participant_id=pl.col(player_id) if player_id in frame.columns else pl.lit(None),
                released_name=name,
            )
            .iter_rows(named=True)
        ):
            yield {**row, "role": name.split("_")[0]}


@dataclass
class _CollegeEvidence:
    # Replay the very same bytes used to decide identity, including current-drive corrections.
    summary: dict = field(compare=False)
    plays: dict[str, tuple[str | None, str]]
    passing: dict[tuple[str, str], set[str]]
    participants: list[dict]
    roster: list[dict]


def _capture_rows(folder: Path, game: int, source: str, label: str) -> list[dict]:
    path = folder / source / "json" / f"{game}.json"
    if not path.exists():
        return []
    capture = json.loads(path.read_bytes())
    rows = capture["data"]
    if str(capture["game_id"]) != str(game) or any(str(r.get("game_id", game)) != str(game) for r in rows):
        raise ValueError(f"Wrong {label} capture for {game}")
    return rows


def _cfb_evidence(folder: Path, game: int) -> _CollegeEvidence:
    """Keep exact play IDs. No nearest-play or jersey substitution."""
    raw = json.loads((folder / "json" / "raw" / f"{game}.json").read_bytes())
    if str(raw["header"]["id"]) != str(game):
        raise ValueError(f"Wrong game summary for {game}")
    plays: dict[str, tuple[str | None, str]] = {}
    drives = raw["drives"]
    # Mirror the processor: current can repeat a corrected snapshot.
    for drive in [*(drives.get("previous") or []), drives.get("current") or {}]:
        for play in drive.get("plays") or []:
            offense = str(((play.get("start") or {}).get("team") or {}).get("id") or "")
            plays[str(play["id"])] = play.get("text"), offense
    passing: dict[tuple[str, str], set[str]] = {}
    for team in raw.get("boxscore", {}).get("players", []):
        team_id = str((team.get("team") or {}).get("id") or "")
        for group in team.get("statistics", []):
            if group["name"] == "passing":
                for player in group.get("athletes", []):
                    athlete = player.get("athlete") or {}
                    if team_id and athlete.get("id") and athlete.get("displayName"):
                        key = team_id, str(athlete["id"])
                        passing.setdefault(key, set()).add(athlete["displayName"])
    return _CollegeEvidence(
        raw,
        plays,
        passing,
        _capture_rows(folder, game, "play_participants", "participant"),
        _capture_rows(folder, game, "game_rosters", "roster"),
    )


def _reconcile(row: dict, evidence: _CollegeEvidence) -> dict:
    play = str(row["id"])
    raw = [evidence.plays[play][0]] if play in evidence.plays else []
    ids = [part.get("passer_player_id") for part in evidence.participants if str(part["play_id"]) == play]
    result = {"raw_text": raw, "captured_ids": ids}
    if len(raw) != 1 or raw[0] != row["source"]:
        return {**result, "status": "unmatched source"}
    if len(ids) != 1 or not ids[0]:
        return {**result, "status": "missing or ambiguous participant"}
    if row["participant_id"] is not None and str(row["participant_id"]) != str(ids[0]):
        return {**result, "status": "id conflict"}
    names = evidence.passing.get((evidence.plays[play][1], str(ids[0])), set())
    if len(names) != 1:
        return {**result, "status": "no unique passing box match"}
    return {**result, "status": "corroborated", "box_name": next(iter(names))}


def _jersey_match(row: dict, evidence: _CollegeEvidence) -> dict:
    """Audit a numeric or alphanumeric token without assigning an athlete."""
    token = row["source"].lstrip().removeprefix("-").split()[0]
    team = evidence.plays.get(str(row["id"]), (None, ""))[1]
    candidates = [
        r for r in evidence.roster if team and str(r.get("team_id")) == team and str(r.get("jersey")).strip() == token
    ]
    ids = row["captured_ids"]
    athlete = ids[0] if ids and ids[0] else row["participant_id"]
    info = {
        "token": token,
        "offense": team,
        "roster_ids": sorted(str(c["athlete_id"]) for c in candidates if c.get("athlete_id")),
        "passing_box_ids": sorted(player for offense, player in evidence.passing if offense == team),
    }
    if row["status"] == "unmatched source" or not row["current"]:
        return {**info, "status": "absent", "reason": "unmatched play"}
    if len(row["current"]) != 1 or len(ids) > 1 or row["status"] == "id conflict":
        return {**info, "status": "ambiguous", "reason": "conflicting play or participant"}
    if not candidates:
        reason = "no offense jersey" if evidence.roster else "no game roster"
        return {**info, "status": "absent", "reason": reason}
    # A provider ID can distinguish duplicate jerseys but must never be replaced
    # by a different player who happens to wear the same number.
    if athlete is not None:
        candidates = [c for c in candidates if str(c.get("athlete_id")) == str(athlete)]
    if len(candidates) != 1:
        return {**info, "status": "ambiguous", "reason": "no unique roster identity"}
    current = row["current"][0]
    player = str(candidates[0].get("athlete_id"))
    name = candidates[0].get("full_name")
    if not (
        isinstance(name, str)
        and any(char.isalpha() for char in name)
        and name.lstrip().removeprefix("-").strip().casefold() != token.casefold()
        and player.isascii()
        and player.isdecimal()
        and int(player) > 0
        and evidence.passing.get((team, player)) == {name}
        and current["text"] == row["source"]
        and str(current["passer_player_id"]) == player
        and current["passer_player_name"] == name
    ):
        return {**info, "status": "ambiguous", "reason": "roster, passing box or replay disagree"}
    return {**info, "status": "exact", "athlete_id": player, "name": name}


def _reparse(evidence: _CollegeEvidence, game: int) -> dict[str, list[dict]]:
    """Run one complete captured game offline. Retain duplicate keys rather than picking a row."""
    from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

    processor = CFBPlayProcess(
        gameId=game,
        join_participants=False,
        participants=evidence.participants or None,
        game_roster=evidence.roster or None,
    )
    processor.espn_cfb_pbp(summary=evidence.summary)
    processor.run_processing_pipeline()
    current: dict[str, list[dict]] = {}
    frame = processor.plays_frame
    if frame is None:
        raise ValueError(f"No processed plays for {game}")
    for record in frame.select("id", "text", "passer_player_name", "passer_player_id").iter_rows(named=True):
        current.setdefault(str(record["id"]), []).append(record)
    return current


def identities(root: Path, cfb: Path, *, reparse: bool = False, college_only: bool = False) -> Iterator[dict]:
    """Audit all CFB passer gaps and the 1999 NFL roles against their original descriptions."""
    counts: Counter[tuple] = Counter()
    datasets = ("cfb_model_pbp",) if college_only else ("cfb_model_pbp", "nfl_model_pbp")
    for dataset in datasets:
        tag, stem = RELEASES[dataset]
        files = sorted(
            (root / tag).glob(
                stem + ("_1999.parquet" if dataset == "nfl_model_pbp" else "_[0-9][0-9][0-9][0-9].parquet")
            )
        )
        if not files:
            raise FileNotFoundError(tag)
        for path in files:
            season = int(path.stem[-4:])
            frame = pl.read_parquet(path)
            games: dict[int, _CollegeEvidence] = {}
            current: dict[int, dict] = {}
            for row in _identity_rows(dataset, frame):
                if dataset == "cfb_model_pbp":
                    game = int(row["game_id"])
                    if game not in games:
                        games[game] = _cfb_evidence(cfb, game)
                    row.update(_reconcile(row, games[game]))
                    if reparse:
                        if game not in current:
                            current[game] = _reparse(games[game], game)
                        row["current"] = current[game].get(str(row["id"]), [])
                        if row["numeric"]:
                            row["jersey_match"] = _jersey_match(row, games[game])
                else:
                    row["status"] = "numeric role token" if row["numeric"] else "review"
                counts[dataset, season, row["role"], row["numeric"], row["status"]] += 1
                yield {"dataset": dataset, "season": season, **row}
    for (dataset, season, role, numeric, status), n in sorted(counts.items()):
        yield {"dataset": dataset, "season": season, "role": role, "numeric": numeric, "status": status, "count": n}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument(
        "--identities", type=Path, metavar="CFB", help="Read the cfb/ capture tree and report identity evidence instead"
    )
    parser.add_argument(
        "--reparse", action="store_true", help="Include all current CFB parser matches per exact play key"
    )
    parser.add_argument("--college-only", action="store_true", help="Read only CFB model releases")
    args = parser.parse_args()
    if args.reparse and not args.identities:
        parser.error("--reparse requires --identities")
    for record in (
        identities(args.root, args.identities, reparse=args.reparse, college_only=args.college_only)
        if args.identities
        else replay(args.root, college_only=args.college_only)
    ):
        print(json.dumps(record, default=str, allow_nan=False))


if __name__ == "__main__":
    main()
