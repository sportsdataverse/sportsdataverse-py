"""Verify an ESPN basketball publication against independent finals and expected file hashes.

This checks saved files only. See basketball-readback.md for the manifest contract.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any

import polars as pl

_LEAGUES = {"mbb": 41, "wbb": 54, "nba": 46, "wnba": 59}
_CORE = {"pbp", "team_box", "player_box"}
_ROSTERS = {"game_rosters", "rosters"}
_FINALS = ["game_id", "season", "home_id", "away_id", "home_score", "away_score", "status_type_completed"]
_SIDE = ["game_id", "team_id"]
_PERSON = [*_SIDE, "athlete_id"]
_COLUMNS = {
    "pbp": [*_SIDE, "game_play_number", "id", "home_team_id", "away_team_id", "home_score", "away_score"],
    "team_box": [*_SIDE, "team_score", "team_uid"],
    "player_box": [*_PERSON, "team_score", "points", "did_not_play"],
    "game_rosters": _PERSON,
    "rosters": ["team_id", "athlete_id"],
}


def _unique(items: list[tuple[str, Any]]) -> dict:
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("duplicate manifest key")
    return result


def _digest(path: Path) -> str:
    sha = hashlib.sha256()
    with path.open("rb") as fp:
        for block in iter(lambda: fp.read(1 << 20), b""):
            sha.update(block)
    return sha.hexdigest()


def _inside(root: Path, part: str) -> Path:
    file = (root / part).resolve()
    if not file.is_relative_to(root.resolve()) or Path(part).is_absolute() or file.suffix != ".parquet":
        raise ValueError("expected a relative Parquet file within the selected directory")
    return file


def _validate(plan: dict, require_rosters: bool) -> None:
    if not isinstance(plan, dict) or plan.get("league") not in _LEAGUES:
        raise ValueError("expected one ESPN basketball league")
    if type(plan.get("season")) is not int or not 1900 <= plan["season"] <= 2200:
        raise ValueError("missing or invalid season")
    files = plan.get("files")
    if not isinstance(files, dict) or set(files) not in (_CORE, _CORE | _ROSTERS):
        raise ValueError("expected pbp, team_box, player_box and optionally both roster files")
    if require_rosters and not _ROSTERS <= files.keys():
        raise ValueError("the daily check requires game_rosters and rosters")
    for entry in files.values():
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("path"), str)
            or not isinstance(entry.get("sha256"), str)
            or not re.fullmatch("[0-9a-f]{64}", entry.get("sha256", ""))
        ):
            raise ValueError("each table needs path and lowercase sha256")


def _read(path: Path, cols: list[str], year: int) -> pl.DataFrame:
    # The pro roster exports store game_id or athlete_id as decimal strings.
    # Never truncate floating-point identifiers to make them join.
    with path.open("rb") as source:
        df = pl.read_parquet(source, columns=cols)
    if df.is_empty():
        raise ValueError(f"{path.name} has no rows")
    for key, dtype in df.schema.items():
        if key == "did_not_play":
            if dtype != pl.Boolean:
                raise ValueError(f"{path.name} has invalid {key} dtype {dtype}")
            continue
        if key in ("status_type_completed", "team_uid") or dtype.is_integer():
            continue
        if key in ("game_id", "athlete_id") and dtype == pl.String and not df[key].str.contains(r"[^0-9]").any():
            continue
        raise ValueError(f"{path.name} has invalid {key} dtype {dtype}")
    if df["season"].null_count() or not (df["season"] == year).all():
        raise ValueError("invalid season")
    return df.drop("season").with_columns(
        pl.all().exclude("status_type_completed", "team_uid", "did_not_play").cast(pl.Int64)
    )


def _finals(schedule: Path, year: int) -> pl.DataFrame:
    rows = _read(schedule, _FINALS, year)
    if rows.schema["status_type_completed"] != pl.Boolean or rows["status_type_completed"].null_count():
        raise ValueError("ambiguous completion flags")
    games = rows.filter(pl.col("status_type_completed")).drop("status_type_completed")
    bad = games.filter(
        pl.any_horizontal(pl.all().is_null())
        | (pl.col("home_id") == pl.col("away_id"))
        | (pl.col("home_score") == pl.col("away_score"))
        | pl.any_horizontal(pl.col("game_id", "home_id", "away_id") <= 0)
        | pl.any_horizontal(pl.col("home_score", "away_score") < 0)
    )
    if (
        games.is_empty()
        or not bad.is_empty()
        or rows["game_id"].null_count()
        or rows["game_id"].n_unique() != rows.height
    ):
        raise ValueError("missing, duplicated or invalid schedule finals")
    return games


def _flag(findings: dict, name: str, bad: pl.DataFrame) -> None:
    if not bad.is_empty():
        keys = [
            k
            for k in (
                *_PERSON,
                "game_play_number",
                "team_score",
                "points",
                "did_not_play",
                "players",
                "expected",
                "home_score",
                "away_score",
                "home_score_expected",
                "away_score_expected",
            )
            if k in bad.columns
        ]
        findings[name] = {"rows": bad.height, "examples": bad.select(keys).unique().sort(keys).head(10).to_dicts()}


def _player_scores(findings: dict, players: pl.DataFrame, sides: pl.DataFrame) -> None:
    # ESPN active is not a participation flag. A DNP may have null or zero
    # points. Reject unknown statuses and incomplete lines before summing:
    # a missing zero-point player would otherwise leave a plausible total.
    points = pl.col("points")
    dnp = pl.col("did_not_play")
    invalid = dnp.is_null() | (~dnp & (points.is_null() | (points < 0))) | (dnp & (points.fill_null(0) != 0))
    _flag(findings, "player_box.invalid_points", players.filter(invalid))
    totals = players.group_by(_SIDE).agg(
        pl.col("athlete_id").filter(~dnp).drop_nulls().n_unique().alias("players"),
        pl.when(~invalid.any()).then(points.filter(~dnp).sum()).alias("points"),
    )
    _flag(findings, "player_box.incomplete", totals.filter(pl.col("players") < 5))
    _flag(
        findings,
        "player_box.points",
        totals.join(sides, on=_SIDE).filter(points.ne_missing(pl.col("expected"))),
    )


def _compare(games: pl.DataFrame, data: dict[str, pl.DataFrame], league: str) -> dict:
    findings: dict = {}
    sides = pl.concat([games.select("game_id", team_id=f"{s}_id", expected=f"{s}_score") for s in ("home", "away")])
    uid = pl.concat_str([pl.lit(f"s:40~l:{_LEAGUES[league]}~t:"), pl.col("team_id")])
    _flag(findings, "team_box.identity", data["team_box"].filter(pl.col("team_uid").ne_missing(uid)))
    for name, frame in data.items():
        if name == "pbp":
            continue
        keys = [k for k in _PERSON if k in frame.columns]
        _flag(
            findings, name + ".bad_key", frame.filter(pl.any_horizontal(pl.col(keys).is_null() | (pl.col(keys) <= 0)))
        )
        _flag(findings, name + ".duplicate", frame.filter(pl.struct(keys).is_duplicated()))
        if name == "rosters":
            continue
        if "athlete_id" in frame.columns:
            _flag(
                findings,
                name + ".both_sides",
                frame.filter(pl.col("team_id").n_unique().over("game_id", "athlete_id") > 1),
            )
        _flag(findings, name + ".missing_side", sides.join(frame, on=_SIDE, how="anti"))
        _flag(findings, name + ".unexpected_side", frame.join(sides, on=_SIDE, how="anti"))
        if "team_score" in frame.columns:
            _flag(
                findings,
                name + ".score",
                frame.join(sides, on=_SIDE).filter(pl.col("team_score").ne_missing(pl.col("expected"))),
            )
    players = data["player_box"]
    _player_scores(findings, players, sides)
    if "game_rosters" in data:
        _flag(findings, "player_box.missing_player", data["game_rosters"].join(players, on=_PERSON, how="anti"))
        _flag(findings, "game_rosters.missing_player", players.join(data["game_rosters"], on=_PERSON, how="anti"))
        _flag(
            findings, "rosters.missing_player", data["game_rosters"].join(data["rosters"], on=_PERSON[1:], how="anti")
        )
    plays = data["pbp"]
    _flag(findings, "pbp.missing_game", games.join(plays, on="game_id", how="anti"))
    _flag(findings, "pbp.unexpected_game", plays.join(games, on="game_id", how="anti"))
    _flag(
        findings,
        "pbp.invalid_play",
        plays.filter(
            pl.any_horizontal(pl.col("id", "game_play_number").is_null())
            | pl.struct("game_id", "id").is_duplicated()
            | pl.struct("game_id", "game_play_number").is_duplicated()
        ),
    )
    _flag(findings, "pbp.wrong_team", plays.filter(pl.col("team_id").is_not_null()).join(sides, on=_SIDE, how="anti"))
    _flag(
        findings,
        "pbp.matchup",
        plays.join(games, on="game_id").filter(
            pl.col("home_team_id").ne_missing(pl.col("home_id")) | pl.col("away_team_id").ne_missing(pl.col("away_id"))
        ),
    )
    order = pl.col("game_play_number")
    end = plays.group_by("game_id").agg(
        pl.col("home_score", "away_score").sort_by(order).last(),
        (order.min().ne(1) | order.max().ne(order.n_unique())).alias("gap"),
    )
    _flag(findings, "pbp.sequence_gap", end.filter("gap"))
    _flag(
        findings,
        "pbp.final_score",
        end.join(games, on="game_id", suffix="_expected").filter(
            pl.any_horizontal(
                [pl.col(key).ne_missing(pl.col(key + "_expected")) for key in ("home_score", "away_score")]
            )
        ),
    )
    return findings


def _wp_check(baseline: Path, candidate: Path) -> str:
    """Verify a probability-only rescore against an independent play snapshot."""
    if baseline.samefile(candidate):
        raise ValueError("probability baseline aliases the release")
    digest = _digest(baseline)
    before = pl.read_parquet(baseline)
    after = pl.read_parquet(candidate)
    if digest != _digest(baseline):
        raise ValueError("probability baseline changed while reading")
    probabilities = ["pregame_home_prob", "home_win_prob"]
    allowed = [*probabilities, "wp_pace_prior"]
    kept = [c for c in before.columns if c not in allowed]
    if (
        set(after.columns) != set(kept + allowed)
        or any(before.schema[c] != after.schema[c] for c in kept)
        or not before.select(kept).equals(after.select(kept))
    ):
        raise ValueError("probability rescore changed unrelated fields, types or row order")
    if after.schema["wp_pace_prior"] != pl.Boolean or after["wp_pace_prior"].null_count():
        raise ValueError("invalid pace prior flag")
    for name in probabilities:
        values = after[name]
        if not values.dtype.is_float() or values.null_count() or not values.is_between(0, 1).all():
            raise ValueError(f"invalid probability {name}")
    if (
        after.group_by("game_id")
        .agg(pl.col("pregame_home_prob").n_unique())
        .filter(pl.col("pregame_home_prob") != 1)
        .height
    ):
        raise ValueError("pregame probability varies within a game")
    return digest


def audit(
    manifest: Path,
    schedule: Path,
    releases: Path,
    mirrors: Path | None = None,
    *,
    require_rosters: bool = False,
    wp_baseline: Path | None = None,
) -> dict:
    """Read one complete season. No network or production state is accessed."""
    plan = json.loads(manifest.read_bytes(), object_pairs_hook=_unique)
    _validate(plan, require_rosters)
    files = plan["files"]
    year = plan["season"]
    schedule_hash = _digest(schedule)
    games = _finals(schedule, year)
    if _digest(schedule) != schedule_hash:
        raise ValueError("schedule changed while reading")
    data = {}
    checks = {}
    findings: dict = {}
    paths = {schedule.resolve()}
    for name, entry in sorted(files.items()):
        path = _inside(releases, entry["path"])
        if path in paths or any(path.samefile(other) for other in paths):
            raise ValueError("independent schedule and distinct table files required")
        paths.add(path)
        digest = _digest(path)
        df = _read(path, ["season", *_COLUMNS[name]], year)
        data[name] = df
        if digest != _digest(path):
            raise ValueError(f"{name} changed while reading")
        checks[name] = {"rows": df.height, "sha256": digest, "path": entry["path"]}
        if digest != entry["sha256"]:
            findings[name + ".release_digest"] = {"expected": entry["sha256"], "actual": digest}
        if mirrors:
            copy = _inside(mirrors, entry["path"])
            if copy == path or (copy.exists() and copy.samefile(path)):
                raise ValueError("release and mirror paths must differ")
            observed = _digest(copy) if copy.exists() else None
            checks[name]["mirror_sha256"] = observed
            if observed != digest:
                findings[name + ".mirror_digest"] = {"expected": digest, "actual": observed}
    if wp_baseline is not None:
        if plan["league"] not in {"mbb", "wbb"}:
            raise ValueError("probability baseline requires mbb or wbb")
        plays = _inside(releases, files["pbp"]["path"])
        checks["pbp"]["wp_baseline_sha256"] = _wp_check(wp_baseline, plays)
        if _digest(plays) != checks["pbp"]["sha256"]:
            raise ValueError("plays changed during probability checks")
    findings.update(_compare(games, data, plan["league"]))
    return dict(
        status="review" if findings else "clean",
        league=plan["league"],
        season=year,
        schedule_sha256=schedule_hash,
        finals=games.height,
        checks=checks,
        findings=findings,
        rosters_checked="rosters" in checks,
        mirrors_checked=mirrors is not None,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--manifest", type=Path, required=True, help="Expected file paths and SHA-256 digests from staging (JSON)"
    )
    parser.add_argument("--schedule", type=Path, required=True, help="Independent full-season ESPN schedule (Parquet)")
    parser.add_argument("--releases", type=Path, required=True, help="Directory with captured release assets")
    parser.add_argument("--out", type=Path, required=True, help="New .json report path (never overwritten)")
    parser.add_argument("--mirrors", type=Path, help="Check identical relative names under a separate root")
    parser.add_argument(
        "--require-rosters", action="store_true", help="Require both daily roster files in the manifest"
    )
    parser.add_argument("--wp-baseline", type=Path, help="Independent college PBP before a probability-only rescore")
    args = parser.parse_args(argv)
    try:
        result = audit(
            args.manifest,
            args.schedule,
            args.releases,
            args.mirrors,
            require_rosters=args.require_rosters,
            wp_baseline=args.wp_baseline,
        )
        if args.out.suffix != ".json":
            raise ValueError("--out requires a new .json file")
        with args.out.open("x", encoding="utf8") as f:
            json.dump(result, f, indent=2, allow_nan=False)
            f.write("\n")
    except (OSError, ValueError, TypeError, pl.exceptions.PolarsError, pl.exceptions.PanicException) as exc:
        print(f"Invalid basketball readback: {exc}", file=sys.stderr)
        return 2
    print(json.dumps({"status": result["status"], "findings": list(result["findings"])}))
    return 0 if result["status"] == "clean" else 2


if __name__ == "__main__":
    raise SystemExit(main())
