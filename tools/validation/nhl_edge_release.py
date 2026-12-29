"""Review one NHL EDGE season parquet offline.

python -m tools.validation.nhl_edge_release skater 2024 FILE --capture SEASON.json.gz

An optional season capture has pages[kind][id][page] and, for players, club_stats[club]
in the format of tests/fixtures/nhl_edge/season_pages_20232024.json.gz. Supply the
entire comparison cohort on both sides. Without it only internal checks run.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import math
import zlib
from collections import Counter, defaultdict
from pathlib import Path

import polars as pl

from sportsdataverse.nhl.nhl_edge_season import EdgeKind, nhl_edge_season_rows

_CLUB_FIELDS = {
    "skater": {"games_played": "gamesPlayed", "goals": "goals", "assists": "assists", "sog": "shots"},
    "goalie": {"games_played": "gamesPlayed", "wins": "wins", "shots_against": "shotsAgainst", "saves": "saves"},
}


def _unique_fields(pairs: list[tuple[str, object]]) -> dict:
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate capture key")
    return obj


def _asset(frame: pl.DataFrame, kind: EdgeKind, season: int, game_type: int) -> dict[int, dict]:
    schema = nhl_edge_season_rows({}, season, kind, game_type=game_type).schema
    if frame.is_empty() or dict(frame.schema) != dict(schema):
        raise ValueError(f"empty or unexpected {kind} schema")
    key = "team_id" if kind == "team" else "player_id"
    by_id = {}
    for row in frame.iter_rows(named=True):
        entity = row[key]
        if not entity or entity < 0 or entity in by_id:
            raise ValueError(f"invalid or duplicate {key} {entity}")
        if row["season"] != season or row["game_type"] != game_type:
            raise ValueError(f"{entity}: wrong season or game type")
        for column, value in row.items():
            if isinstance(value, float) and not math.isfinite(value):
                raise ValueError(f"{entity}: nonfinite {column}")
            if isinstance(value, float) and column.endswith("_percentile") and not 0 <= value <= 1:
                raise ValueError(f"{entity}: out-of-range {column}")
            measurement = "speed" in column or column.startswith("distance_km")
            if (isinstance(value, int) or (measurement and isinstance(value, float))) and value < 0:
                raise ValueError(f"{entity}: negative {column}")
        if not row["games_played"]:
            raise ValueError(f"{entity}: no games played")
        if kind == "skater":
            counts = row["goals"], row["assists"], row["points"]
            if None in counts or row["goals"] + row["assists"] != row["points"]:
                raise ValueError(f"{entity}: incomplete or inconsistent skater points")
        if kind == "goalie":
            counts = row["shots_against"], row["saves"], row["goals_against"]
            if None in counts or row["shots_against"] != row["saves"] + row["goals_against"]:
                raise ValueError(f"{entity}: incomplete or inconsistent shots against")
        if kind == "team":
            record = row["wins"], row["losses"], row["ot_losses"]
            if None in record or sum(record) != row["games_played"]:
                raise ValueError(f"{entity}: incomplete or inconsistent team record")
        by_id[entity] = row
    return by_id


def _replay(pages: dict, kind: EdgeKind, season: int, game_type: int) -> pl.DataFrame:
    """Check detail ownership first. Other pages do not identify their player or team."""
    cohort = {}
    for raw, bundle in pages.items():
        entity = int(raw)
        if entity <= 0 or str(entity) != raw:
            raise ValueError(f"invalid {kind} key {raw!r}")
        detail = bundle.get(f"{kind}-detail") or {}
        owner = (detail.get("team" if kind == "team" else "player") or {}).get("id")
        if type(owner) is not int or owner != entity:
            raise ValueError(f"{entity}: invalid {kind} detail owner")
        if not detail.get("seasonsWithEdgeStats"):
            raise ValueError(f"{entity}: missing season evidence")
        cohort[entity] = bundle
    replay = nhl_edge_season_rows(cohort, season, kind, game_type=game_type)
    if replay.height != len(cohort):
        raise ValueError("EDGE substituted a different season or game type")
    return replay


def _clubs(clubs: dict, actual: dict[int, dict], kind: EdgeKind, season: int, game_type: int) -> None:
    """Sum every club stint, since the current team on EDGE is not a historical join key."""
    totals: dict[int, Counter] = defaultdict(Counter)
    for club, stats in clubs.items():
        if str(stats["season"]) != f"{season - 1}{season}" or stats["gameType"] != game_type:
            raise ValueError(f"{club}: wrong club season or game type")
        seen = set()
        for stint in stats[kind + "s"]:
            player = stint["playerId"]
            if type(player) is not int or player <= 0 or player in seen:
                raise ValueError(f"{club}: invalid or duplicate player {player}")
            seen.add(player)
            for field, source in _CLUB_FIELDS[kind].items():
                value = stint[source]
                if type(value) is not int or value < 0:
                    raise ValueError(f"{club} {player}: invalid {source}")
                totals[player][field] += value
    if actual.keys() != totals.keys():
        raise ValueError(f"player coverage differs from clubs: {sorted(actual.keys() ^ totals.keys())}")
    for player, counts in totals.items():
        for field, count in counts.items():
            if actual[player][field] != count:
                raise ValueError(f"{player}: {field} is {actual[player][field]}, club total is {count}")


def review(path: Path, kind: EdgeKind, season: int, game_type: int, capture: Path | None = None) -> dict:
    """Validate the bytes recorded in the receipt, before any cross-season concatenation."""
    data = path.read_bytes()
    frame = pl.read_parquet(data)
    actual = _asset(frame, kind, season, game_type)
    report = {
        "kind": kind,
        "season": season,
        "game_type": game_type,
        "rows": frame.height,
        "sha256": hashlib.sha256(data).hexdigest(),
        "scope": "asset_only",
    }
    if capture is None:
        return report
    raw = capture.read_bytes()
    source = json.loads(gzip.decompress(raw) if raw.startswith(b"\x1f\x8b") else raw, object_pairs_hook=_unique_fields)
    replay = _replay(source["pages"][kind], kind, season, game_type)
    expected = _asset(replay, kind, season, game_type)
    if actual.keys() != expected.keys():
        missing = sorted(expected.keys() - actual.keys())
        extra = sorted(actual.keys() - expected.keys())
        raise ValueError(f"{kind} coverage: missing {missing}, extra {extra}")
    for entity, row in expected.items():
        for column, value in row.items():
            if actual[entity][column] != value:
                raise ValueError(f"{kind} {entity}: {column} differs from EDGE capture")
    if kind != "team":
        _clubs(source["club_stats"], actual, kind, season, game_type)
    report["scope"] = "pages" if kind == "team" else "pages_and_clubs"
    report["capture_sha256"] = hashlib.sha256(raw).hexdigest()
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=["skater", "goalie", "team"])
    parser.add_argument("season", type=int)
    parser.add_argument("asset", type=Path)
    parser.add_argument("--game-type", type=int, choices=[2, 3], default=2)
    parser.add_argument("--capture", type=Path)
    args = parser.parse_args()
    try:
        result = review(args.asset, args.kind, args.season, args.game_type, args.capture)
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        EOFError,
        zlib.error,
        pl.exceptions.PolarsError,
        pl.exceptions.PanicException,
    ) as exc:
        parser.error(str(exc))
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
