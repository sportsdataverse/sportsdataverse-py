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
The 1999 NFL descriptions
used bracketed numbers for all 169 passers, 101 rushers and 142 receivers.
These are diagnostic counts. No capture or release record is edited.
"""

from __future__ import annotations

import argparse
import json
from collections import Counter
from collections.abc import Iterator
from dataclasses import replace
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


def _cfb_evidence(folder: Path, game: int) -> tuple[dict, dict, dict]:
    """Keep exact play IDs. No nearest-play or jersey substitution."""
    raw = json.loads((folder / "json" / "raw" / f"{game}.json").read_bytes())
    if str(raw["header"]["id"]) != str(game):
        raise ValueError(f"Wrong game summary for {game}")
    plays: dict[str, list[str | None]] = {}
    drives = raw["drives"]
    # Mirror the processor: current can repeat a corrected snapshot.
    for drive in [*(drives.get("previous") or []), drives.get("current") or {}]:
        for play in drive.get("plays") or []:
            plays[str(play["id"])] = [play.get("text")]
    passing: dict[str, set[str]] = {}
    for team in raw.get("boxscore", {}).get("players", []):
        for group in team.get("statistics", []):
            if group["name"] == "passing":
                for player in group.get("athletes", []):
                    athlete = player.get("athlete") or {}
                    if athlete.get("id") and athlete.get("displayName"):
                        passing.setdefault(str(athlete["id"]), set()).add(athlete["displayName"])
    participants: dict[str, list[str | int | None]] = {}
    path = folder / "play_participants" / "json" / f"{game}.json"
    if path.exists():
        capture = json.loads(path.read_bytes())
        if str(capture["game_id"]) != str(game):
            raise ValueError(f"Wrong participant capture for {game}")
        for part in capture["data"]:
            participants.setdefault(str(part["play_id"]), []).append(part.get("passer_player_id"))
    return plays, participants, passing


def _reconcile(row: dict, evidence: tuple[dict, dict, dict]) -> dict:
    plays, participants, passing = evidence
    play = str(row["id"])
    raw = plays.get(play, [])
    ids = participants.get(play, [])
    result = {"raw_text": raw, "captured_ids": ids}
    if len(raw) != 1 or raw[0] != row["source"]:
        return {**result, "status": "unmatched source"}
    if len(ids) != 1 or not ids[0]:
        return {**result, "status": "missing or ambiguous participant"}
    if row["participant_id"] is not None and str(row["participant_id"]) != str(ids[0]):
        return {**result, "status": "id conflict"}
    names = passing.get(str(ids[0]), set())
    if len(names) != 1:
        return {**result, "status": "no unique passing box match"}
    return {**result, "status": "corroborated", "box_name": next(iter(names))}


def _reparse(folder: Path, game: int) -> dict[str, list[dict]]:
    """Run one complete captured game offline. Retain duplicate keys rather than picking a row."""
    from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

    raw = json.loads((folder / "json" / "raw" / f"{game}.json").read_bytes())
    path = folder / "play_participants" / "json" / f"{game}.json"
    captures = json.loads(path.read_bytes()) if path.exists() else None
    roster_path = folder / "game_rosters" / "json" / f"{game}.json"
    roster = json.loads(roster_path.read_bytes()) if roster_path.exists() else None
    if roster is not None and str(roster["game_id"]) != str(game):
        raise ValueError(f"Wrong roster capture for {game}")
    processor = CFBPlayProcess(gameId=game, join_participants=False, participants=captures, game_roster=roster)
    processor.espn_cfb_pbp(summary=raw)
    processor.run_processing_pipeline()
    current: dict[str, list[dict]] = {}
    frame = processor.plays_frame
    if frame is None:
        raise ValueError(f"No processed plays for {game}")
    for record in frame.select("id", "text", "passer_player_name", "passer_player_id").iter_rows(named=True):
        current.setdefault(str(record["id"]), []).append(record)
    return current


def identities(root: Path, cfb: Path, *, reparse: bool = False) -> Iterator[dict]:
    """Audit all CFB passer gaps and the 1999 NFL roles against their original descriptions."""
    counts: Counter[tuple] = Counter()
    for dataset in ("cfb_model_pbp", "nfl_model_pbp"):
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
            games: dict[int, tuple] = {}
            current: dict[int, dict] = {}
            for row in _identity_rows(dataset, frame):
                if dataset == "cfb_model_pbp":
                    game = int(row["game_id"])
                    if game not in games:
                        games[game] = _cfb_evidence(cfb, game)
                    row.update(_reconcile(row, games[game]))
                    if reparse:
                        if game not in current:
                            current[game] = _reparse(cfb, game)
                        row["current"] = current[game].get(str(row["id"]), [])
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
    args = parser.parse_args()
    if args.reparse and not args.identities:
        parser.error("--reparse requires --identities")
    for record in (
        identities(args.root, args.identities, reparse=args.reparse) if args.identities else replay(args.root)
    ):
        print(json.dumps(record, default=str, allow_nan=False))


if __name__ == "__main__":
    main()
