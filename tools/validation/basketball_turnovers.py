"""Reconcile historical NBA and WNBA v3 turnover labels without writing release files.

Run python -m tools.validation.basketball_turnovers nba 2004 published.parquet
and optionally add --candidate staged.parquet. NBA uses the season ending year.
Exit 1 for outstanding or out-of-scope differences and 2 for unusable evidence.
A zero exit applies only to this partition, never to season coverage or scoring.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import Counter
from io import BytesIO
from pathlib import Path

import polars as pl

from sportsdataverse.nba.nba_v3_descriptors import add_v3_descriptors

_KEY = ["game_id", "order_index"]
_LABEL = "turnover_type_std"
# Only these six labels were added for the historical v3 correction.
_HISTORICAL = {"double_personal", "opposite_basket", "post_up", "punched_ball", "stolen_pass", "swinging_elbows"}


def _read(path: Path) -> tuple[pl.DataFrame, str]:
    data = path.read_bytes()
    return pl.read_parquet(BytesIO(data)), hashlib.sha256(data).hexdigest()


def _validate(frame: pl.DataFrame, league: str, season: int) -> None:
    if league not in ("nba", "wnba") or type(season) is not int or not 1997 <= season <= 2096:
        raise ValueError("invalid league or season")
    required = {*_KEY, _LABEL, "action_number", "action_type", "sub_type", "is_turnover", "team_id", "person_id"}
    if frame.is_empty() or required - set(frame.columns):
        raise ValueError(f"empty or missing turnover evidence: {sorted(required - set(frame.columns))}")
    prefix, year = ("00", season - 1) if league == "nba" else ("10", season)
    pattern = rf"^{prefix}[0-9]{year % 100:02d}[0-9]{{5}}$"
    if frame.schema["game_id"] != pl.String or not frame["game_id"].str.contains(pattern).fill_null(False).all():
        raise ValueError("game IDs disagree with league or season")
    if "season" in frame:
        years = frame["season"].cast(pl.String).unique().to_list()
        if years != [str(season)] and not (league == "nba" and years == [f"{year}-{season % 100:02d}"]):
            raise ValueError("season column disagrees with requested season")
    # A turnover and its steal may share an action number. The order key remains distinct.
    order = frame["order_index"]
    if not order.dtype.is_integer() or order.null_count() or (order < 0).any():
        raise ValueError("missing or invalid event order")
    if frame.select(_KEY).is_duplicated().any():
        raise ValueError("missing or ambiguous game and order key")
    actions = frame["action_type"]
    if actions.dtype != pl.String or actions.null_count():
        raise ValueError("missing action type")
    flag = frame["is_turnover"]
    if flag.dtype != pl.Boolean or flag.null_count() or not flag.any():
        raise ValueError("missing or invalid turnover flags")
    if (flag != (frame["action_type"] == "Turnover").fill_null(False)).any():
        raise ValueError("turnover flag contradicts the raw action")
    numbers = frame["action_number"].filter(flag)
    if not numbers.dtype.is_integer() or numbers.null_count() or (numbers < 0).any():
        raise ValueError("invalid turnover action number")
    if frame.select("game_id", "action_number").filter(flag).is_duplicated().any():
        raise ValueError("duplicate turnover action in game")
    for key in ("person_id", "team_id"):
        ids = frame[key].filter(flag)
        # A team turnover may put the franchise in person_id and zero in team_id.
        if not ids.dtype.is_integer() or ids.null_count() or (ids < (1 if key == "person_id" else 0)).any():
            raise ValueError(f"invalid turnover {key}")
    if frame.schema[_LABEL] != pl.String or frame.schema["sub_type"] != pl.String:
        raise ValueError("expected string labels and raw subtypes")
    if frame[_LABEL].filter(~flag).is_not_null().any():
        raise ValueError("invalid labels or a turnover label on another action")
    # Archived "No Turnover" plays intentionally have an empty subtype and an unspecified label.
    missing = frame["sub_type"].fill_null("").str.strip_chars() == ""
    if (missing & flag).any():
        if (
            "description" not in frame
            or not frame["description"].filter(missing & flag).str.contains(r"\bNo Turnover\b").fill_null(False).all()
        ):
            raise ValueError("missing turnover subtype without No Turnover evidence")


def _steal_links(derived: pl.DataFrame) -> dict:
    """Preserve a turnover's label even if its apparent defensive credit needs review."""

    def prior(key: str) -> pl.Expr:
        return pl.col(key).shift(1).over("game_id", order_by="order_index")

    checks = {
        "missing_turnover": ~prior("is_turnover").fill_null(False),
        "action_mismatch": pl.col("action_number").ne_missing(prior("action_number")),
    }
    for key in ("team_id", "person_id"):
        if not derived.schema[key].is_integer():
            raise ValueError(f"invalid steal {key}")
        checks[key] = (pl.col(key) <= 0).fill_null(True) | (pl.col(key) == prior(key))
    for key in ("period", "clock"):
        if key in derived:
            checks[key] = pl.col(key).is_null() | pl.col(key).ne_missing(prior(key))
    links = derived.select(*_KEY, "is_steal", **checks).filter("is_steal")
    suspect = links.filter(pl.any_horizontal(*checks))
    return {
        "checked": links.height,
        "suspect": suspect.height,
        "by_reason": {k: int(suspect[k].sum()) for k in checks},
        "sample": suspect.sort(_KEY).head(10).drop("is_steal").to_dicts(),
    }


def _expected_labels(frame: pl.DataFrame) -> tuple[pl.Series, dict]:
    # Recompute on the full event stream. Filtering to turnovers first loses the following steal.
    derived = add_v3_descriptors(frame)
    blank = frame["action_type"].str.strip_chars() == ""
    if (blank & ~(derived["is_steal"] | derived["is_block"])).any():
        raise ValueError("missing action type outside a v3 steal or block")
    for key in ("is_steal", "is_block", "is_live_ball_turnover", "is_team_turnover"):
        if key in frame and (frame[key].dtype != pl.Boolean or not frame[key].equals(derived[key])):
            raise ValueError(f"{key} contradicts raw v3 events")
    return derived[_LABEL].filter(frame["is_turnover"]), _steal_links(derived)


def _check_candidate(source: pl.DataFrame, staged: pl.DataFrame) -> None:
    if source.schema != staged.schema or source.columns != staged.columns or source.height != staged.height:
        raise ValueError("candidate changed schema, column order or row count")
    changed = [c for c in source.columns if c != _LABEL and not source[c].equals(staged[c])]
    if changed:
        raise ValueError(f"candidate changed non-label columns: {changed}")


def audit(source: Path, league: str, season: int, candidate: Path | None = None) -> dict:
    """List exact differences for one captured partition, keeping unrelated label drift separate."""
    frame, digest = _read(source)
    _validate(frame, league, season)
    expected, links = _expected_labels(frame)
    staged_digest = None
    flag = frame["is_turnover"]
    turns = frame.filter(flag)
    observed = turns[_LABEL]
    if candidate is not None:
        staged, staged_digest = _read(candidate)
        _check_candidate(frame, staged)
        if staged[_LABEL].filter(~flag).is_not_null().any():
            raise ValueError("candidate added a turnover label to another action")
        observed = staged[_LABEL].filter(flag)
    panel = turns.select(*_KEY, "action_number", "sub_type", before=_LABEL).with_columns(
        expected=expected, observed=observed
    )
    changed = pl.col("before").ne_missing(pl.col("expected"))
    remaining = pl.col("observed").ne_missing(pl.col("expected"))
    target = ((pl.col("before") == "unspecified") & pl.col("expected").is_in(_HISTORICAL)).fill_null(False)
    detail = (
        panel.with_columns(target=target, remaining=remaining, other=(changed | remaining) & ~target)
        .filter(changed | remaining)
        .sort(_KEY)
    )
    counts = Counter(detail.filter(pl.col("target"))["expected"])
    return {
        "league": league,
        "season": season,
        "source_sha256": digest,
        "candidate_sha256": staged_digest,
        "rows": frame.height,
        "steal_links": links,
        "turnovers": turns.height,
        "historical": sum(counts.values()),
        "by_label": dict(sorted(counts.items())),
        "other_differences": detail["other"].sum(),
        "remaining": detail["remaining"].sum(),
        "events": detail.to_dicts(),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("league", choices=("nba", "wnba"))
    parser.add_argument("season", type=int)
    parser.add_argument("source", type=Path)
    parser.add_argument("--candidate", type=Path)
    args = parser.parse_args()
    try:
        report = audit(args.source, args.league, args.season, args.candidate)
    except (OSError, ValueError, TypeError, pl.exceptions.PolarsError, pl.exceptions.PanicException) as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2, allow_nan=False))
    return int(bool(report["remaining"] or report["other_differences"] or report["steal_links"]["suspect"]))


if __name__ == "__main__":
    raise SystemExit(main())
