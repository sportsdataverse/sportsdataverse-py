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
import re
import zlib
from collections import Counter, defaultdict
from pathlib import Path

import polars as pl

from sportsdataverse.nhl.nhl_edge_season import _COLUMNS, EdgeKind, nhl_edge_season_rows

_CLUB_FIELDS = {
    "skater": {
        "games_played": "gamesPlayed",
        "goals": "goals",
        "assists": "assists",
        "sog": "shots",
        "points": "points",
    },
    "goalie": {
        "games_played": "gamesPlayed",
        "wins": "wins",
        "losses": "losses",
        "ot_losses": "overtimeLosses",
        "shots_against": "shotsAgainst",
        "saves": "saves",
        "goals_against": "goalsAgainst",
    },
}


def _unique_fields(pairs: list[tuple[str, object]]) -> dict:
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate capture key")
    return obj


def _shot_locations(row: dict, entity: int, kind: EdgeKind) -> None:
    """Reconcile EDGE location bands without assigning shots from unclassified areas."""
    if kind == "team" and all(
        row[field] is None for field, cell in _COLUMNS[kind].items() if cell.path[0] == "shotLocationTotals"
    ):
        return  # Explicit 404s yield a fully null team page. Replay still checks the detail summary.
    goalie = kind == "goalie"
    shot_key, goal_key, pct_key = (
        ("shots_against", "goals_against", "save_pct") if goalie else ("sog", "goals", "shooting_pct")
    )
    # NHL EDGE publishes shooting fractions to four decimals and save fractions to six.
    tolerance = (0.5e-6 if goalie else 0.5e-4) + 1e-12
    remaining_shots = remaining_goals = 0
    for suffix in ("", "_high", "_mid", "_long"):
        shots, goals, rate = (row[key + suffix] for key in (shot_key, goal_key, pct_key))
        label = f"{entity}: {suffix.lstrip('_') or 'overall'}"
        if shots is None or goals is None:
            raise ValueError(f"{label} incomplete shot location counts")
        if goals > shots:
            raise ValueError(f"{label} goals exceed shots")
        if goalie and row["saves" + suffix] != shots - goals:
            raise ValueError(f"{label} saves disagree with shots against")
        numerator = shots - goals if goalie else goals
        if shots == 0:
            if rate is not None:
                raise ValueError(f"{label} {pct_key} without shots")
        elif rate is None or not math.isclose(rate, numerator / shots, rel_tol=0, abs_tol=tolerance):
            raise ValueError(f"{label} {pct_key} differs from shot counts")
        if not suffix:
            remaining_shots, remaining_goals = shots, goals
        else:
            remaining_shots -= shots
            remaining_goals -= goals
    # The remaining shots may include goals, but there cannot be more goals than shots.
    if not 0 <= remaining_goals <= remaining_shots:
        raise ValueError(f"{entity}: impossible unclassified shots or goals")


def _speed_bands(row: dict, entity: int) -> None:
    """Band labels use mph. Reported peaks use km/h, rounded to 3 or 4 decimals."""
    for peak, precision, bands in (
        ("top_speed", 3, (("speed_bursts_18", 18), ("speed_bursts_20", 20), ("speed_bursts_22", 22))),
        (
            "top_shot_speed",
            4,
            (
                ("shots_70_to_80_mph", 70),
                ("shots_80_to_90_mph", 80),
                ("shots_90_to_100_mph", 90),
                ("shots_over_100_mph", 100),
            ),
        ),
    ):
        value = row[peak]
        if value is None and all(row[col] is None for col, _ in bands):
            continue
        if value is None or any(row[col] is None for col, _ in bands):
            raise ValueError(f"{entity}: {peak} has incomplete bands")
        # A peak does not establish a qualifying burst, so only test positive counts.
        for col, mph in bands:
            if row[col] and value + 0.5 * 10 ** (-precision) < mph * 1.609344:
                raise ValueError(f"{entity}: {col} exceeds {peak}")


def _movement(row: dict, entity: int, kind: EdgeKind) -> None:
    """Test only related measurements. Unclassified ice time can leave a positive distance residual."""
    for lower, upper in (
        ("avg_shot_speed", "top_shot_speed"),
        ("distance_km_max_period", "distance_km_max_game"),
        ("distance_km_max_game", "distance_km"),
    ):
        if row[lower] is not None and row[upper] is not None and row[lower] > row[upper]:
            raise ValueError(f"{entity}: {lower} exceeds {upper}")
    # Four distances each round to the nearest 0.0001 km. Missing strengths give a lower bound only.
    distances = [row["distance_km" + suffix] for suffix in ("_es", "_pp", "_pk")]
    if row["distance_km"] is not None and sum(d for d in distances if d is not None) > row["distance_km"] + 0.00020001:
        raise ValueError(f"{entity}: strength distances exceed total")
    for suffix in ("", "_es", "_pp", "_pk"):
        parts = [row[zone + "_time_pct" + suffix] for zone in ("oz", "nz", "dz")]
        if all(part is None for part in parts):
            continue
        if any(part is None for part in parts):
            raise ValueError(f"{entity}: incomplete zone time{suffix}")
        # A player can log zero tracked time on a special team (2023, 8481441).
        if not any(parts) and suffix and row["distance_km" + suffix] == 0:
            continue
        precision = 7 if kind == "team" else 8
        if not math.isclose(sum(parts), 1, abs_tol=1.5 * 10 ** (-precision)):
            raise ValueError(f"{entity}: zone time{suffix} does not sum to one")


def _goalie_strength(row: dict, entity: int) -> None:
    """A rounded 5v5 rate must admit an integer save count within the overall box."""
    games = row["games_above_900"]
    if games is not None and games > row["games_played"]:
        raise ValueError(f"{entity}: games above .900 exceed appearances")
    shots, rate = row["shots_against_5v5"], row["save_pct_5v5"]
    if shots is None and rate is None and row["shots_against_5v5_per_60"] is None:
        return  # Missing page. Do not substitute zeros.
    if shots is None or (shots and rate is None):
        raise ValueError(f"{entity}: incomplete 5v5 shots or rate")
    if shots > row["shots_against"]:
        raise ValueError(f"{entity}: 5v5 shots exceed total")
    if shots == 0:
        if rate not in (None, 0) or row["shots_against_5v5_per_60"] not in (None, 0):
            raise ValueError(f"{entity}: nonzero 5v5 rate without shots")
        return
    # Preserve both possible counts at a half-step rounding boundary.
    tolerance = 0.5e-4 + 1e-12
    lower = max(shots - row["goals_against"], math.ceil((rate - tolerance) * shots))
    upper = min(row["saves"], math.floor((rate + tolerance) * shots))
    if lower > upper:
        raise ValueError(f"{entity}: 5v5 save percentage inconsistent with counts")


def _check_entity(row: dict, entity: int, kind: EdgeKind, season: int, game_type: int) -> None:
    if row["season"] != season or row["game_type"] != game_type:
        raise ValueError(f"{entity}: wrong season or game type")
    for column, value in row.items():
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError(f"{entity}: nonfinite {column}")
        if column.endswith("_rank") and value == 0:
            raise ValueError(f"{entity}: invalid {column}")
        rate = "_pct" in column or column.endswith("_percentile")
        if isinstance(value, float) and rate and not 0 <= value <= 1:
            raise ValueError(f"{entity}: out-of-range {column}")
        measurement = (
            "speed" in column
            or column.startswith("distance_km")
            or column
            in {
                "goals_against_avg",
                "goal_support_avg",
                "shots_against_5v5_per_60",
            }
        )
        if (isinstance(value, int) or (measurement and isinstance(value, float))) and value < 0:
            raise ValueError(f"{entity}: negative {column}")
    if not row["games_played"]:
        raise ValueError(f"{entity}: no games played")
    if kind == "skater":
        counts = row["goals"], row["assists"], row["points"]
        if None in counts or row["goals"] + row["assists"] != row["points"]:
            raise ValueError(f"{entity}: incomplete or inconsistent skater points")
        if row["sog"] is None or row["sog"] < row["goals"]:
            raise ValueError(f"{entity}: missing or inconsistent skater sog")
    if kind == "goalie":
        decisions = row["wins"], row["losses"], row["ot_losses"]
        if None in decisions or sum(decisions) > row["games_played"]:
            raise ValueError(f"{entity}: inconsistent goalie decisions")
        counts = row["shots_against"], row["saves"], row["goals_against"]
        if None in counts or row["shots_against"] != row["saves"] + row["goals_against"]:
            raise ValueError(f"{entity}: incomplete or inconsistent shots against")
        _goalie_strength(row, entity)
    if kind == "team":
        record = row["wins"], row["losses"], row["ot_losses"]
        if None in record or sum(record) != row["games_played"]:
            raise ValueError(f"{entity}: incomplete or inconsistent team record")
        if game_type == 2 and row["points"] != 2 * row["wins"] + row["ot_losses"]:
            raise ValueError(f"{entity}: inconsistent team points")
    if kind != "goalie":
        _movement(row, entity, kind)
        _speed_bands(row, entity)
    _shot_locations(row, entity, kind)


def _residuals(row: dict, kind: EdgeKind, game_type: int) -> dict[str, int | None]:
    """Report each independent arithmetic discrepancy. Unknown counts stay distinct from zeros."""
    residuals: dict[str, int | None] = {}

    def compare(name: str, field: str, parts: tuple[str, ...], *, cap: bool = False) -> None:
        terms = [row[key] for key in (field, *parts)]
        if any(type(v) is not int or v < 0 for v in terms):
            residuals[name] = None
            return
        gap = terms[0] - sum(terms[1:])
        if gap and (gap < 0 or not cap):
            residuals[name] = gap

    if kind == "skater":
        compare("points", "points", ("goals", "assists"))
        compare("sog", "sog", ("goals",), cap=True)
    else:
        compare("decisions", "games_played", ("wins", "losses", "ot_losses"), cap=kind == "goalie")
        if kind == "goalie":
            compare("shots_against", "shots_against", ("saves", "goals_against"))
        elif game_type == 2:
            compare("standings", "points", ("wins", "wins", "ot_losses"))
    return residuals


def _diagnose(frame: pl.DataFrame, kind: EdgeKind, season: int, game_type: int) -> dict:
    """Account for every row without validating a duplicate by taking its first occurrence."""
    key = "team_id" if kind == "team" else "player_id"
    frequency = Counter(frame[key].to_list())
    missing: Counter[str] = Counter()
    errors: Counter[str] = Counter()
    samples: list[dict] = []
    arithmetic: Counter[str] = Counter()
    unknown: Counter[str] = Counter()
    for index, row in enumerate(frame.iter_rows(named=True)):
        entity = row[key]
        try:
            if entity is None or entity <= 0:
                raise ValueError("invalid identity")
            if frequency[entity] > 1:
                raise ValueError("duplicate identity")
            _check_entity(row, entity, kind, season, game_type)
        except ValueError as exc:
            problem = str(exc).removeprefix(f"{entity}: ")
            errors[problem] += 1
            absent = [k for k in _CLUB_FIELDS.get(kind, {}) if row[k] is None]
            missing.update(absent)
            residuals = (
                _residuals(row, kind, game_type) if row["game_type"] == game_type and row["season"] == season else {}
            )
            for name, gap in residuals.items():
                if gap is None:
                    unknown[name] += 1
                else:
                    arithmetic[name] += 1
            if len(samples) < 10:
                samples.append(
                    {
                        "input_row": index,
                        key: entity,
                        "reason": problem,
                        "missing_fields": absent,
                        "residuals": residuals,
                    }
                )
    return {
        "rows_checked": frame.height,
        "rejected_rows": sum(errors.values()),
        "by_reason": dict(errors),
        "inconsistent_counts": dict(arithmetic),
        "unverifiable_counts": dict(unknown),
        "missing_on_rejected_rows": dict(missing),
        "sample": samples,
    }


def _check_schema(frame: pl.DataFrame, kind: EdgeKind, season: int, game_type: int) -> None:
    schema = nhl_edge_season_rows({}, season, kind, game_type=game_type).schema
    if frame.is_empty() or dict(frame.schema) != dict(schema):
        raise ValueError(f"empty or unexpected {kind} schema")


def _asset(frame: pl.DataFrame, kind: EdgeKind, season: int, game_type: int) -> dict[int, dict]:
    _check_schema(frame, kind, season, game_type)
    key = "team_id" if kind == "team" else "player_id"
    by_id = {}
    for row in frame.iter_rows(named=True):
        entity = row[key]
        if not entity or entity < 0 or entity in by_id:
            raise ValueError(f"invalid or duplicate {key} {entity}")
        _check_entity(row, entity, kind, season, game_type)
        by_id[entity] = row
    return by_id


def _game_evidence(bundle: dict, entity: int, season: int, game_type: int) -> None:
    """Availability alone cannot distinguish two seasons that both list playoffs."""
    prefix = f"{season - 1}{game_type:02}"
    owner = (bundle.get("team-detail") or {}).get("team", {}).get("commonName", {}).get("default")
    linked = False
    for page, data in bundle.items():
        if data is None:
            continue  # Explicit 404.
        if not isinstance(data, dict) or not data:
            raise ValueError(f"{entity}: malformed {page}")
        for key in ("topSkatingSpeeds", "hardestShots", "skatingDistanceLast10", "savePctg5v5Last10", "savePctgLast10"):
            for game in data.get(key, []):
                recorded = game.get("gameType", game_type)
                if type(recorded) is not int or recorded != game_type:
                    raise ValueError(f"{entity}: wrong game type in {page}")
                link = game.get("gameCenterLink")
                if not isinstance(link, str) or not re.search(rf"/{prefix}[0-9]{{4}}\Z", link):
                    raise ValueError(f"{entity}: wrong season or game type in {page}")
                linked = True
                if owner:
                    home = game.get("isHomeTeam")
                    side = game.get("homeTeam" if home else "awayTeam", {})
                    if type(home) is not bool or side.get("commonName", {}).get("default") != owner:
                        raise ValueError(f"{entity}: wrong club in {page}")
    if not linked:
        raise ValueError(f"{entity}: no game links for season verification")


def _measurements(bundle: dict, entity: int, kind: EdgeKind) -> None:
    """Check selector uniqueness and raw types before the reader takes the first match or casts a value."""
    for field, cell in _COLUMNS[kind].items():
        page = bundle[cell.page]
        if page is None:
            continue
        block, *path = cell.path
        node = page.get(block)
        if cell.row:
            if not isinstance(node, list):
                raise ValueError(f"{entity}: invalid {block} rows")
            matches = [item for item in node if all(item.get(k) == v for k, v in cell.row.items())]
            if len(matches) > 1:
                raise ValueError(f"{entity}: duplicate {block} selector")
            if not matches:
                if all(value == "all" for value in cell.row.values()):
                    raise ValueError(f"{entity}: missing {block} aggregate")
                continue  # A strength the player never played can be absent.
            node = matches[0]
        if not isinstance(node, dict) or not node:
            raise ValueError(f"{entity}: invalid {block} aggregate")
        for key in path:
            if node is None:
                break
            if not isinstance(node, dict):
                raise ValueError(f"{entity}: malformed {field}")
            node = node.get(key)
        valid = isinstance(node, str) if cell.dtype == pl.String else type(node) in (int, float)
        if cell.dtype == pl.Int64 and isinstance(node, float) and not node.is_integer():
            valid = False
        if block == "shotLocationTotals" and cell.dtype == pl.Int64:
            valid = type(node) is int
        if isinstance(node, float) and not math.isfinite(node):
            raise ValueError(f"{entity}: nonfinite {field}")
        if node is not None and not valid:
            raise ValueError(f"{entity}: invalid capture type for {field}")


def _summary(bundle: dict, row: dict, entity: int, kind: EdgeKind) -> None:
    """The detail summary is owned by the entity. A shot-location page has no such identifier."""
    detail = bundle[f"{kind}-detail"]
    if kind == "goalie":
        key, fields = "shotLocationSummary", {"goalsAgainst": "goals_against", "saves": "saves"}
    else:
        key, fields = "sogSummary", {"shots": "sog", "goals": "goals"}
    totals = [line for line in detail.get(key, []) if line.get("locationCode") == "all"]
    if len(totals) != 1:
        raise ValueError(f"{entity}: missing or duplicate {key} total")
    for source, field in fields.items():
        value = totals[0].get(source)
        if (
            type(value) is not int
            or value < 0
            or (bundle[_COLUMNS[kind][field].page] is not None and value != row[field])
        ):
            raise ValueError(f"{entity}: {field} differs from detail summary")
    if kind == "skater":
        goals = detail["player"].get("goals")
        if type(goals) is not int or goals != row["goals"]:
            raise ValueError(f"{entity}: goals differ from player detail")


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
        listed = detail.get("seasonsWithEdgeStats")
        if not isinstance(listed, list) or not listed:
            raise ValueError(f"{entity}: missing season evidence")
        entries = [item for item in listed if str(item.get("id")) == f"{season - 1}{season}"]
        types = entries[0].get("gameTypes") if len(entries) == 1 else None
        if not isinstance(types, list) or any(type(t) is not int for t in types) or types.count(game_type) != 1:
            raise ValueError(f"{entity}: ambiguous or substituted season or game type")
        _game_evidence(bundle, entity, season, game_type)
        _measurements(bundle, entity, kind)
        cohort[entity] = bundle
    replay = nhl_edge_season_rows(cohort, season, kind, game_type=game_type)
    if replay.height != len(cohort):
        raise ValueError("EDGE substituted a different season or game type")
    return replay


def _clubs(clubs: dict, actual: dict[int, dict], kind: EdgeKind, season: int, game_type: int) -> None:
    """Sum every club stint, since the current team on EDGE is not a historical join key."""
    totals: dict[int, Counter] = defaultdict(Counter)
    for club, stats in clubs.items():
        if (
            str(stats["season"]) != f"{season - 1}{season}"
            or type(stats["gameType"]) is not int
            or stats["gameType"] != game_type
        ):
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
            if kind == "skater":
                if stint["goals"] + stint["assists"] != stint["points"] or stint["goals"] > stint["shots"]:
                    raise ValueError(f"{club} {player}: inconsistent skater stint")
            elif (
                stint["saves"] + stint["goalsAgainst"] != stint["shotsAgainst"]
                or stint["wins"] + stint["losses"] + stint["overtimeLosses"] > stint["gamesPlayed"]
            ):
                raise ValueError(f"{club} {player}: inconsistent goalie stint")
    if actual.keys() != totals.keys():
        raise ValueError(f"player coverage differs from clubs: {sorted(actual.keys() ^ totals.keys())}")
    for player, counts in totals.items():
        for field, count in counts.items():
            if actual[player][field] != count:
                raise ValueError(f"{player}: {field} is {actual[player][field]}, club total is {count}")


def review(path: Path, kind: EdgeKind, season: int, game_type: int, capture: Path | None = None) -> dict:
    """Validate the bytes recorded in the receipt, before any cross-season concatenation."""
    if type(game_type) is not int or type(season) is not int:
        raise ValueError("Expected integer season and game type")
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
        _summary(source["pages"][kind][str(entity)], row, entity, kind)
        for column, value in row.items():
            if actual[entity][column] != value:
                raise ValueError(f"{kind} {entity}: {column} differs from EDGE capture")
    if kind != "team":
        _clubs(source["club_stats"], actual, kind, season, game_type)
    report["scope"] = "pages" if kind == "team" else "pages_and_clubs"
    report["capture_sha256"] = hashlib.sha256(raw).hexdigest()
    return report


def _compare_capture(frame: pl.DataFrame, capture: Path, kind: EdgeKind, season: int, game_type: int) -> dict:
    """Localize disagreements even when other asset rows cannot pass strict review."""
    raw = capture.read_bytes()
    source = json.loads(gzip.decompress(raw) if raw.startswith(b"\x1f\x8b") else raw, object_pairs_hook=_unique_fields)
    pages = source["pages"][kind]
    expected = _asset(_replay(pages, kind, season, game_type), kind, season, game_type)
    for entity, row in expected.items():
        _summary(pages[str(entity)], row, entity, kind)
    if kind != "team":
        _clubs(source["club_stats"], expected, kind, season, game_type)

    key = "team_id" if kind == "team" else "player_id"
    valid = frame.filter((pl.col("season") == season) & (pl.col("game_type") == game_type) & (pl.col(key) > 0))
    freq = Counter(valid[key].to_list())
    missing = sorted(expected.keys() - freq.keys())
    extra = sorted(freq.keys() - expected.keys())
    excluded = sorted(k for k, n in freq.items() if n > 1)
    changed: Counter[str] = Counter()
    samples: list[dict] = []
    different = compared = 0
    for actual in valid.sort(key).iter_rows(named=True):
        entity = actual[key]
        if freq[entity] != 1 or entity not in expected:
            continue
        compared += 1
        fields = [field for field, value in expected[entity].items() if actual[field] != value]
        if fields:
            different += 1
            changed.update(fields)
            if len(samples) < 10:
                samples.append({key: entity, "fields": fields})
    return dict(
        capture_sha256=hashlib.sha256(raw).hexdigest(),
        compared=compared,
        different=different,
        missing=len(missing),
        missing_sample=missing[:10],
        extra=len(extra),
        extra_sample=extra[:10],
        duplicate_identities=len(excluded),
        duplicate_sample=excluded[:10],
        unusable_rows=frame.height - valid.height,
        by_field=dict(changed),
        sample=samples,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=["skater", "goalie", "team"])
    parser.add_argument("season", type=int)
    parser.add_argument("asset", type=Path)
    parser.add_argument("--game-type", type=int, choices=[2, 3], default=2)
    parser.add_argument("--capture", type=Path)
    parser.add_argument(
        "--diagnose",
        action="store_true",
        help="Identify malformed asset rows and return 1 for any rejected rows. Cannot certify capture parity.",
    )
    args = parser.parse_args()
    try:
        if args.diagnose:
            raw = args.asset.read_bytes()
            frame = pl.read_parquet(raw)
            _check_schema(frame, args.kind, args.season, args.game_type)
            result = _diagnose(frame, args.kind, args.season, args.game_type)
            if args.capture:
                result["comparison"] = _compare_capture(frame, args.capture, args.kind, args.season, args.game_type)
            result.update(
                scope="diagnostic_only",
                kind=args.kind,
                season=args.season,
                game_type=args.game_type,
                sha256=hashlib.sha256(raw).hexdigest(),
            )
        else:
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
    diff = result.get("comparison", {})
    return int(bool(result.get("rejected_rows")) or any(diff.get(k) for k in ("missing", "extra", "different")))


if __name__ == "__main__":
    raise SystemExit(main())
