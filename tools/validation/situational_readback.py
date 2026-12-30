"""Compare one season of situational_team with independent two-sided game boxes."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import polars as pl

from sportsdataverse._common.situational_splits import FAMILIES, SHOOTING_COUNTS

OWN = list(SHOOTING_COUNTS)
COUNTS = [*OWN, *("opp_" + name for name in OWN)]
SIDE = ["game_id", "team_id"]


def _require(
    frame: pl.DataFrame, season: int, keys: list[str], counts: list[str], *, allow_unidentified: bool = False
) -> None:
    cols = ["season", *keys, *counts]
    if frame.is_empty() or not set(cols).issubset(frame.columns):
        raise ValueError(f"empty input or missing columns {sorted(set(cols) - set(frame.columns))}")
    required = [c for c in cols if not (allow_unidentified and c == "team_id")]
    if any(frame.select(required).null_count().row(0)) or set(frame["season"]) != {season}:
        raise ValueError("nulls or unexpected season")
    if frame.select(keys).is_duplicated().any():
        raise ValueError(f"duplicate {keys}")
    for k in keys:
        if frame.filter(pl.col(k).cast(pl.String).str.strip_chars() == "").height:
            raise ValueError(f"blank {k}")
    for c in counts:
        if not frame[c].dtype.is_integer() or (frame[c] < 0).any():
            raise ValueError(f"expected nonnegative integer {c}")


def _shooting(frame: pl.DataFrame, prefix: str = "") -> None:
    """Check each box or split before aggregation can hide opposing errors."""
    fgm, fga, threes, attempts, ftm, fta = (
        pl.col(prefix + c).cast(pl.Int64) for c in ("fgm", "fga", "fg3m", "fg3a", "ftm", "fta")
    )
    checks = {
        "field goal makes exceed attempts": fgm > fga,
        "free throw makes exceed attempts": ftm > fta,
        "three point makes exceed attempts": threes > attempts,
        "threes exceed field goal totals": (threes > fgm) | (attempts > fga),
        "two point makes exceed attempts": (fgm - threes) > (fga - attempts),
    }
    failures = frame.select(expr.any().alias(label) for label, expr in checks.items()).row(0, named=True)
    for label, failed in failures.items():
        if failed:
            raise ValueError(f"{prefix}{label}")


def _totals(box: pl.DataFrame) -> pl.DataFrame:
    if box.group_by("game_id").len().filter(pl.col("len") != 2).height:
        raise ValueError("each final requires two box sides")
    paired = (
        box.select(*SIDE, *OWN)
        .join(box.select(*SIDE, *OWN), on="game_id")
        .filter(pl.col("team_id").ne_missing(pl.col("team_id_right")))
    )
    return paired.group_by("team_id").agg(
        pl.len().alias("games"),
        *[pl.col(c).cast(pl.Int64).sum() for c in OWN],
        *[pl.col(c + "_right").cast(pl.Int64).sum().alias("opp_" + c) for c in OWN],
    )


def assess(table: pl.DataFrame, box: pl.DataFrame, finals: pl.DataFrame, season: int, *, scoped: bool = False) -> dict:
    """Require exact coverage, independent totals and split conservation. No FT tolerance."""
    _require(finals, season, SIDE, [], allow_unidentified=scoped)
    _require(box, season, SIDE, OWN, allow_unidentified=scoped)
    _require(table, season, ["team_id", "family", "split"], ["games", "pts", "opp_pts", *COUNTS])
    if not finals.select(SIDE).sort(SIDE).equals(box.select(SIDE).sort(SIDE)):
        raise ValueError("final game/team keys disagree with boxes")
    _shooting(box)
    audited = finals
    if scoped:
        # Scope comes only from the independent schedule. Never infer eligibility
        # from whichever teams happened to survive the warehouse load.
        if finals.schema.get("audit_team") != pl.Boolean or finals["audit_team"].null_count():
            raise ValueError("each schedule side requires an explicit audit_team flag")
        if finals.filter(pl.col("audit_team") & pl.col("team_id").is_null()).height:
            raise ValueError("an audited team has no identity")
        if (
            finals.filter(pl.col("team_id").is_not_null())
            .group_by("team_id")
            .agg(pl.col("audit_team").n_unique())
            .filter(pl.col("audit_team") > 1)
            .height
        ):
            raise ValueError("inconsistent audit_team membership")
        audited = finals.filter(pl.col("audit_team"))
        if audited["game_id"].n_unique() != finals["game_id"].n_unique():
            raise ValueError("a game has no audited team")
    if set(table["team_id"]) != set(audited["team_id"]):
        raise ValueError("team coverage differs")
    for family, split in table.select("family", "split").unique().iter_rows():
        if split not in FAMILIES.get(family, ()):
            raise ValueError(f"unknown split {family}/{split}")
    if table.select("team_id", "family").unique().height != table["team_id"].n_unique() * len(FAMILIES):
        raise ValueError("incomplete split families")
    whole = table.filter(family="all")
    for prefix in ("", "opp_"):
        _shooting(table, prefix)
        score = 2 * pl.col(prefix + "fgm") + pl.col(prefix + "fg3m") + pl.col(prefix + "ftm")
        if table.filter(pl.col(prefix + "pts") != score).height:
            raise ValueError(f"{prefix}pts disagree with shooting totals")
    if table.filter(
        (pl.col("games") <= 0)
        | (pl.col("games") > pl.col("games").filter(pl.col("family") == "all").first().over("team_id"))
    ).height:
        raise ValueError("impossible split games")
    changes: list[dict] = []

    def compare(actual: pl.DataFrame, reference: pl.DataFrame, cols: list[str]) -> None:
        joined = actual.join(reference.select("team_id", *cols), on="team_id", suffix="_expected", validate="m:1")
        for c in cols:
            for team, family, value, expected in (
                joined.filter(pl.col(c) != pl.col(c + "_expected"))
                .select("team_id", "family", c, c + "_expected")
                .iter_rows()
            ):
                changes.append(dict(team_id=team, family=family, stat=c, actual=value, expected=expected))

    compare(whole, _totals(box), ["games", *COUNTS])
    parts = (
        table.filter(pl.col("family") != "all").group_by("team_id", "family").agg(pl.col(COUNTS).cast(pl.Int64).sum())
    )
    compare(parts, whole, COUNTS)
    changes.sort(key=lambda x: (x["team_id"], x["family"], x["stat"]))
    return {"season": season, "games": finals.height // 2, "teams": whole.height, "differences": changes}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("table", "box", "finals"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--season", type=int, required=True)
    parser.add_argument(
        "--scoped", action="store_true", help="Use independent audit_team flags on both sides of the finals file"
    )
    args = parser.parse_args()
    try:
        if any(a.samefile(b) for a, b in [(args.table, args.box), (args.box, args.finals), (args.table, args.finals)]):
            raise ValueError("inputs must be independent files")
        result = assess(
            pl.read_parquet(args.table),
            pl.read_parquet(args.box),
            pl.read_parquet(args.finals),
            args.season,
            scoped=args.scoped,
        )
    except (OSError, ValueError, pl.exceptions.PolarsError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, indent=2))
    return int(bool(result["differences"]))


if __name__ == "__main__":
    raise SystemExit(main())
