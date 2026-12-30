"""Report separate NBA schedule, scoring, lineup count and release card failures.

Run python -m tools.validation.nba_release_review DIRECTORY YEAR [YEAR ...].
Diagnostics use the files as supplied. Only the strict published reader can
verify them, and this diagnostic never returns data for production use.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import polars as pl

from sportsdataverse.nba.nba_rapm import build_rapm_design
from tools.verified_nba_release import _check_games, load

_LINEUP = [f"{side}_player_{n}" for side in ("off", "def") for n in range(1, 6)]
_EVIDENCE_ERRORS = (OSError, ValueError, TypeError, KeyError, AttributeError, pl.exceptions.PolarsError)


def _failure(exc: Exception) -> str:
    if isinstance(exc, OSError):
        return f"{type(exc).__name__}: {Path(exc.filename).name if exc.filename else 'release file'}"
    return str(exc)


def _whole(frame: pl.DataFrame, fields: list[str], *, minimum: int = 0) -> None:
    """Preserve whole counts promoted to floats, without accepting lossy casts."""
    for name in fields:
        values = frame[name]
        if not (values.dtype.is_integer() or values.dtype.is_float()) or values.null_count():
            raise ValueError(f"Missing or invalid {name}")
        if (values < minimum).any() or (
            values.dtype.is_float() and (~values.is_finite() | (values != values.floor())).any()
        ):
            raise ValueError(f"Invalid whole number in {name}")


def lineup_coverage(rows: pl.DataFrame) -> dict:
    """Expose the complete-lineup mask used for both NBA and WNBA player counts."""
    key = "possession_number" if "possession_number" in rows else "input_row_index"
    # Some historical WNBA exports do not include possession numbers. The zero-based
    # index locates a row in the supplied frame only, never a synthetic possession.
    indexed = rows if key == "possession_number" else rows.select("game_id", *_LINEUP).with_row_index(key)
    if not indexed.schema[key].is_integer():
        indexed = indexed.with_columns(pl.col(key).cast(pl.String))
    offense = pl.concat_list(_LINEUP[:5]).list.drop_nulls()
    defense = pl.concat_list(_LINEUP[5:]).list.drop_nulls()
    diagnostics = indexed.select(
        "game_id",
        key,
        partial=pl.any_horizontal(pl.col(_LINEUP).is_null()),
        repeated_offense=offense.list.n_unique() < offense.list.len(),
        repeated_defense=defense.list.n_unique() < defense.list.len(),
        on_both_sides=offense.list.set_intersection(defense).list.len() > 0,
    )
    partial = diagnostics.filter("partial")
    collisions = diagnostics.filter(pl.any_horizontal("repeated_offense", "repeated_defense", "on_both_sides"))
    return {
        "complete": rows.height - partial.height,
        "excluded": partial.height,
        "sample": partial.select("game_id", key).head(10).to_dicts(),
        "slot_conflicts": {
            "rows": collisions.height,
            "games": collisions["game_id"].n_unique(),
            "partial": collisions["partial"].sum(),
            "offense": collisions["repeated_offense"].sum(),
            "defense": collisions["repeated_defense"].sum(),
            "both_sides": collisions["on_both_sides"].sum(),
            "sample": collisions.head(10).to_dicts(),
        },
    }


def count_differences(rows: pl.DataFrame, impact: pl.DataFrame) -> dict:
    """Compare the intersection as well as players appearing on only one side."""
    _whole(impact, ["player_id"], minimum=1)
    _whole(impact, ["off_poss", "def_poss"])
    # The sparse design sums duplicate entries. Validate its complete rows before that happens.
    complete = rows.select(_LINEUP).drop_nulls()
    _whole(complete, _LINEUP, minimum=1)
    repeated = rows.drop_nulls(_LINEUP).filter(pl.concat_list(_LINEUP).list.n_unique() != len(_LINEUP))
    if repeated.height:
        example = repeated.select(*[k for k in ("game_id", "possession_number") if k in repeated]).head(1).to_dicts()
        raise ValueError(f"Repeated player in {repeated.height} complete lineups, first occurrence {example}")
    return _fit_counts(rows, impact)


def _fit_counts(rows: pl.DataFrame, impact: pl.DataFrame) -> dict:
    """Compare the recorded matrix counts independently of lineup validity."""
    matrix, _, ids = build_rapm_design(rows)
    counts = matrix.sum(axis=0).A1.tolist()
    rebuilt = dict(zip(ids, zip(counts[: len(ids)], counts[len(ids) :])))
    fitted = {
        player: (off, defense)
        for player, off, defense in impact.select("player_id", "off_poss", "def_poss").iter_rows()
    }
    if not fitted or not rebuilt or len(fitted) != impact.height:
        raise ValueError("Empty design or ambiguous fitted player IDs")
    common = rebuilt.keys() & fitted.keys()
    return {
        "only_in_possessions": sorted(rebuilt.keys() - fitted.keys()),
        "only_in_fit": sorted(fitted.keys() - rebuilt.keys()),
        "off_poss": sorted(p for p in common if rebuilt[p][0] != fitted[p][0]),
        "def_poss": sorted(p for p in common if rebuilt[p][1] != fitted[p][1]),
    }


def review(directory: Path, year: int) -> dict:
    """Report independent problems even when a disputed year has no alignment stamp."""

    def read(stem: str) -> pl.DataFrame:
        path = directory / f"nba_{stem}_{year}.parquet"
        if not path.is_file():
            raise ValueError(f"Missing release file: {path.name}")
        frame = pl.read_parquet(path)
        if frame["season"].unique().to_list() != [year]:
            raise ValueError(f"Unexpected season in {stem}")
        return frame

    schedule = read("schedule").filter(pl.col("season_type") == "regular-season")
    games = schedule.drop_nulls(["home_pts", "away_pts"])
    possessions = read("possessions")
    rows = possessions.filter(pl.col("game_id").str.starts_with("002"))
    if schedule["game_id"].null_count() or possessions["game_id"].null_count():
        raise ValueError("Missing game id")
    missing = sorted(set(games["game_id"]) - set(rows["game_id"]))
    extra = sorted(set(rows["game_id"]) - set(games["game_id"]))
    errors = {}
    if (
        not games.height
        or schedule["game_id"].n_unique() != schedule.height
        or schedule.filter(pl.col("home_pts").is_null() != pl.col("away_pts").is_null()).height
        or missing
        or extra
    ):
        errors["schedule"] = "Incomplete or inconsistent regular-season game list"
    try:
        _whole(rows, ["possession_number"], minimum=1)
        _whole(rows, ["points"])
        _whole(games, ["home_pts", "away_pts"])
        _check_games(rows, games)
    except _EVIDENCE_ERRORS as exc:
        errors["scores_or_sequence"] = _failure(exc)
    coverage = differences = player_count = None
    try:
        coverage = lineup_coverage(rows)
        impact = read("player_impact").filter(pl.col("season_type") == "Regular Season")
        player_count = impact.height
        differences = count_differences(rows, impact)
        if any(differences.values()):
            errors["player_counts"] = "Regular season player set or possession totals differ"
    except _EVIDENCE_ERRORS as exc:
        errors["player_counts"] = _failure(exc)
    try:
        load(directory, year, published=True)
    except _EVIDENCE_ERRORS as exc:
        errors["published_fit"] = _failure(exc)
    return {
        "games": games.height,
        "missing": missing,
        "extra": extra,
        "possessions": rows.height,
        "players": player_count,
        "lineup_coverage": coverage,
        "player_differences": differences,
        "errors": errors,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("years", nargs="+", type=int)
    args = parser.parse_args()
    reports = {}
    for year in args.years:
        try:
            reports[year] = review(args.directory, year)
        except _EVIDENCE_ERRORS as exc:
            reports[year] = {"errors": {"inputs": _failure(exc)}}
    print(json.dumps(reports, indent=2, allow_nan=False))
    return int(any(r["errors"] for r in reports.values()))


if __name__ == "__main__":
    raise SystemExit(main())
