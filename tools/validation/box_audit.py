"""Reconcile two local, game-level counting-stat files without changing either.

Use --player when the grain is game/team/player. Each side must already
have one row per key. Supply --expected with a unique game_id per completed
game to catch games missing on BOTH sides. No network, writes only to --out.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import logging
import sys
from decimal import Decimal, InvalidOperation
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import polars as pl

c = pl.col


@contextmanager
def optional_detail(source: str, level: str) -> Iterator[None]:
    """The optional diagnostic must not prevent grading the original data."""
    try:
        yield
    except (Exception, pl.exceptions.PanicException) as exc:  # noqa: BLE001 -- omit only this optional artifact
        logging.getLogger(__name__).warning("No %s %s detail (%s)", source, level, type(exc).__name__)


def start_source(folder: Path, source: str) -> None:
    """Invalidate only this source's prior diagnostic files, even if loading fails."""
    if Path(source).name != source or "/" in source or "\\" in source:
        raise ValueError("Expected a source label")
    for level in ("team", "player"):
        for ext in ("json", "parquet"):
            with optional_detail(source, level):
                (folder / f"{source}-{level}.{ext}").unlink(missing_ok=True)


def _bad_key(keys: list[str], frame: pl.DataFrame) -> pl.Expr:
    checks = []
    for key in keys:
        dtype = frame.get_column(key).dtype
        if dtype == pl.String:
            checks.append(c(key).str.strip_chars() == "")
        elif dtype != pl.Null and not dtype.is_integer():
            raise TypeError(f"{key} must be text or integer, got {dtype}")
        checks.append(c(key).is_null())
    return pl.any_horizontal(checks)


def _number(name: str, dtype: pl.DataType) -> pl.Expr:
    # Integer casts alone silently truncate fractional floating point counts.
    x = c(name)
    if dtype.is_float():
        x = pl.when(x.is_finite() & (x == x.floor())).then(x)
    elif dtype != pl.Null and dtype != pl.String and not dtype.is_integer():
        raise TypeError(f"Unsupported count type for {name}: {dtype}")
    return x.cast(pl.Int64, strict=False)


def _reference(frame: pl.DataFrame, keys: list[str], box: pl.DataFrame, label: str) -> pl.DataFrame:
    ids = frame.select(keys)
    if ids.is_empty() or ids.is_duplicated().any() or ids.filter(_bad_key(keys, ids)).height:
        raise ValueError(f"{label} must contain unique valid keys")
    if ids.schema != box.select(keys).schema:
        raise TypeError(f"{label} key types differ from the box")
    return ids


def _rollups(
    frame: pl.DataFrame,
    roster: pl.DataFrame,
    totals: pl.DataFrame,
    stats: list[str],
) -> Iterator[tuple[str, pl.DataFrame]]:
    """Return one row per roster side and stat. Null sums mean insufficient player evidence."""
    keys = roster.columns
    side = ["game_id", "team_id"]
    # Include invalid or unexpected players when checking completeness. A missing
    # identifier cannot justify assigning their line to a known participant.
    unexpected = frame.select(keys).join(roster, on=keys, how="anti")
    ambiguous = frame.filter(pl.struct(keys).is_duplicated()).select(keys)
    missing = roster.join(frame, on=keys, how="anti")
    gaps = pl.concat([unexpected, ambiguous, missing])
    sides = roster.select(side).unique()
    if not gaps.filter(_bad_key(["game_id"], gaps)).is_empty():
        covered = sides.clear()
    else:
        unknown_team = gaps.filter(_bad_key(["team_id"], gaps)).select("game_id")
        covered = sides.join(gaps.select(side), on=side, how="anti").join(unknown_team, on="game_id", how="anti")
    eligible = frame.join(covered, on=side, how="semi")
    sums = []
    for i, stat in enumerate(stats):
        value = _number(stat, frame.schema[stat]).cast(pl.Int128)
        sums.append(pl.when(value.is_not_null().all()).then(value.sum()).alias(f"_sum{i}"))
    grouped = eligible.group_by(side).agg(*sums)
    official = totals.select(*side, *(c(stat).alias(f"_total{i}") for i, stat in enumerate(stats)))
    joined = official.join(grouped, on=side, how="left", validate="1:1")
    for i, stat in enumerate(stats):
        raw = f"_total{i}"
        yield (
            stat,
            joined.select(
                *side, _pbp=c(f"_sum{i}"), _box=c(raw), _value=_number(raw, joined.schema[raw]).cast(pl.Int128)
            ),
        )


def _matchups(schedule: pl.DataFrame, box: pl.DataFrame) -> pl.DataFrame:
    """Require one distinct pair per scheduled game, with the same key types as the inputs."""
    if "status_type_completed" in schedule:
        status = schedule["status_type_completed"]
        if status.dtype != pl.Boolean or not status.fill_null(False).all():
            raise ValueError("Expected completed games only")
    sides = []
    for role in ("home_id", "away_id"):
        if role not in schedule:
            raise ValueError("Expected home_id and away_id in matchup schedule")
        sides.append(
            _reference(schedule.select("game_id", team_id=c(role)), ["game_id", "team_id"], box, "Scheduled sides")
        )
    pairs = pl.concat(sides)
    if pairs.is_duplicated().any():
        raise ValueError("Scheduled opponents must be distinct")
    return pairs


def _final_scores(schedule: pl.DataFrame) -> pl.DataFrame:
    result = []
    for role in ("home", "away"):
        field = f"{role}_score"
        if field not in schedule:
            raise ValueError("Expected home_score and away_score from the schedule")
        value = _number(field, schedule.schema[field])
        if schedule.filter(value.is_null() | (value < 0)).height:
            raise ValueError("Schedule scores must be nonnegative whole numbers")
        result.append(schedule.select("game_id", team_id=c(f"{role}_id"), _box=value))
    return pl.concat(result)


def _opposing_teams(frame: pl.DataFrame) -> pl.DataFrame:
    keys = ["game_id", "team_id", "player_id"]
    distinct = frame.select(keys).filter(~_bad_key(keys, frame)).unique()
    return distinct.filter(pl.len().over("game_id", "player_id") > 1)


def _bounds(stats: list[str], nonnegative: list[str], at_most: list[tuple[str, str]]) -> list[tuple[str, str | None]]:
    bounds: list[tuple[str, str | None]] = [(field, None) for field in nonnegative]
    for pair in at_most:
        if len(pair) != 2 or pair[0] == pair[1]:
            raise ValueError("Provide two different count fields per bound")
        bounds.append((pair[0], pair[1]))
    if len(set(bounds)) != len(bounds) or any(a not in stats or (b is not None and b not in stats) for a, b in bounds):
        raise ValueError("Bounds must be distinct and use requested stats")
    return bounds


def _equations(stats: list[str], rules: list[list[str]]) -> Iterator[tuple[str, list[str]]]:
    """Each left side has a single definition. Repeated terms express integer weights."""
    defined: set[str] = set()
    for rule in rules:
        if len(rule) < 3 or not set(rule) <= set(stats):
            raise ValueError("A sum requires a requested total and at least two requested terms")
        total, *terms = rule
        if total in defined or total in terms:
            raise ValueError("Duplicate or self-referencing sum")
        defined.add(total)
        yield total, terms


def _check_additive(stats: list[str], additive: list[str] | None, team_totals: pl.DataFrame | None) -> list[str]:
    if additive is None:
        return stats
    if team_totals is None or not additive or len(additive) != len(set(additive)) or not set(additive) <= set(stats):
        raise ValueError("Additive stats must be distinct requested counts with a team reference")
    return additive


_FIELDS = {"stats", "nonnegative", "additive"}
_SWITCHES = {"player", "matchups", "one_team"}
_SCORE_FIELDS = {"player_score", "final_score"}
_LISTS = {"at_most", "sums"}
_OPTIONS = _FIELDS | _SWITCHES | _SCORE_FIELDS | _LISTS


def distinct(pairs: list[tuple]) -> dict:
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("Duplicate validation option")
    return obj


def _profile(raw: bytes) -> dict:
    """Load only validation options. A rules file never controls data or output paths."""

    def field(value: object) -> bool:
        return isinstance(value, str) and bool(value.strip()) and value == value.strip()

    def fields(value: object) -> bool:
        return isinstance(value, list) and bool(value) and all(field(s) for s in value)

    result = json.loads(raw.decode("utf8"), object_pairs_hook=distinct)
    if not isinstance(result, dict) or "stats" not in result or set(result) - _OPTIONS:
        raise ValueError("Expected validation options including stats")
    for name, value in result.items():
        valid = (
            name in _FIELDS
            and fields(value)
            or name in _SWITCHES
            and type(value) is bool
            or name in _SCORE_FIELDS
            and field(value)
            or name in _LISTS
            and isinstance(value, list)
            and bool(value)
            and all(fields(group) for group in value)
        )
        if not valid:
            raise ValueError(f"Invalid validation option {name}")
    return result


class _JobError(Exception):
    def __init__(self, stage: str, error: BaseException):
        self.stage = stage
        self.reason = type(error).__name__
        super().__init__(stage)


@contextmanager
def _stage(name: str, active: bool = True) -> Iterator[None]:
    try:
        yield
    except _ERRORS as error:
        if not active:
            raise
        raise _JobError(name, error) from error


def _digest(path: Path) -> str:
    result = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(block)
    return result.hexdigest()


def audit(
    rebuilt: pl.DataFrame,
    official: pl.DataFrame,
    stats: list[str],
    *,
    player: bool = False,
    expected: pl.DataFrame | None = None,
    expected_keys: pl.DataFrame | None = None,
    team_totals: pl.DataFrame | None = None,
    sparse: bool = False,
    matchups: bool = False,
    final_score: str | None = None,
    one_team: bool = False,
    nonnegative: list[str] | None = None,
    at_most: list[tuple[str, str]] | None = None,
    sums: list[list[str]] | None = None,
    additive: list[str] | None = None,
    player_score: str | None = None,
) -> pl.DataFrame:
    """Return every ambiguous key, gap and difference, never treating absence as a measured zero.

    Sparse is for NFL player category joins, where an absent category on the
    official side is normal and the rebuilt side may have materialized zeros.
    """
    keys = ["game_id", "team_id"] + (["player_id"] if player else [])
    if team_totals is not None and (not player or expected_keys is None or sparse):
        raise ValueError("Team totals require dense player data and independent expected keys")
    if not stats or any(not s.strip() for s in stats) or len(set(stats)) != len(stats) or set(stats).intersection(keys):
        raise ValueError("Supply distinct counting stats outside the key")
    parts: list[pl.DataFrame] = []

    def record(rows: pl.DataFrame, kind: str, field: str | None = None) -> None:
        if not rows.height:
            return
        parts.append(
            rows.select(
                *(c(k) if k in rows else pl.lit(None).alias(k) for k in keys),
                kind=pl.lit(kind),
                stat=pl.lit(field, dtype=pl.String),
                official=c("_box").cast(pl.String) if field else pl.lit(None, dtype=pl.String),
                rebuilt=c("_pbp").cast(pl.String) if field else pl.lit(None, dtype=pl.String),
            )
        )

    def clean(df: pl.DataFrame, side: str) -> pl.DataFrame:
        bad = _bad_key(keys, df)
        record(df.filter(bad), f"invalid_{side}_key")
        flags = [f"_reported_{s}" for s in stats] if sparse and side == "official" else []
        valid = df.filter(~bad).select(keys + stats + flags)
        dup = valid.select(keys).is_duplicated()
        record(valid.filter(dup).unique(keys), f"duplicate_{side}_key")
        return valid.filter(~dup)

    # An entirely absent key can come from a JSON column inferred as Null.
    # Align that type only. Never coerce real IDs to make a join succeed.
    for key in keys:
        a = rebuilt.get_column(key).dtype
        b = official.get_column(key).dtype
        if a == pl.Null and b != pl.Null:
            rebuilt = rebuilt.with_columns(c(key).cast(b))
        elif b == pl.Null and a != pl.Null:
            official = official.with_columns(c(key).cast(a))
        elif a == b == pl.Null and expected_keys is not None:
            dtype = expected_keys.get_column(key).dtype
            rebuilt = rebuilt.with_columns(c(key).cast(dtype))
            official = official.with_columns(c(key).cast(dtype))
        elif (
            a == b == pl.Null
            and key == "team_id"
            and (matchups or final_score is not None)
            and expected is not None
            and "home_id" in expected
        ):
            team_type = expected.schema["home_id"]
            rebuilt = rebuilt.with_columns(c(key).cast(team_type))
            official = official.with_columns(c(key).cast(team_type))
        elif a == b == pl.Null and key == "game_id" and expected is not None:
            game_type = expected.get_column(key).dtype
            rebuilt = rebuilt.with_columns(c(key).cast(game_type))
            official = official.with_columns(c(key).cast(game_type))
        if rebuilt.schema[key] != official.schema[key]:
            raise TypeError(f"{key} types differ: {rebuilt.schema[key]} vs {official.schema[key]}")
    left, right = clean(rebuilt, "rebuilt"), clean(official, "official")
    for total, terms in _equations(stats, sums or []):
        equation = total + " = " + " + ".join(terms)
        for label, frame in [("rebuilt", left), ("official", right)]:
            measured_total = _number(total, frame.schema[total]).cast(pl.Int128)
            derived = pl.sum_horizontal(
                *(_number(t, frame.schema[t]).cast(pl.Int128) for t in terms), ignore_nulls=False
            )
            values = frame.select(*keys, _pbp=c(total), _box=derived, _failed=measured_total != derived)
            record(values.filter(c("_failed").is_null()), f"{label}_equation_unverified", equation)
            record(values.filter(c("_failed")), f"{label}_equation", equation)
    for field, limit in _bounds(stats, nonnegative or [], at_most or []):
        name = f"{field} <= {limit}" if limit is not None else f"{field} >= 0"
        for label, frame in [("rebuilt", left), ("official", right)]:
            measured = _number(field, frame.schema[field])
            bound = _number(limit, frame.schema[limit]) if limit is not None else pl.lit(0)
            rows = frame.select(
                *keys,
                _pbp=c(field),
                _box=c(limit) if limit is not None else pl.lit(0),
                _failed=measured > bound if limit is not None else measured < bound,
            )
            record(rows.filter(c("_failed").is_null()), f"{label}_bound_unverified", name)
            record(rows.filter(c("_failed")), f"{label}_bound", name)
    if one_team:
        if not player:
            raise ValueError("One-team checks require player data")
        for label, frame in [("rebuilt", rebuilt), ("official", official)]:
            record(_opposing_teams(frame), f"{label}_opposing_teams")
    team_fields = _check_additive(stats, additive, team_totals)
    if player_score is not None:
        if not player or player_score not in stats or expected_keys is None or sparse:
            raise ValueError("Player score requires a dense player count and independent roster")
        matchups = True
    if final_score is not None:
        if player or final_score not in stats:
            raise ValueError("Final score must name one of the team stats")
        matchups = True
    if matchups and expected is None:
        raise ValueError("Matchups require expected finals")
    if expected is not None:
        if (
            expected.is_empty()
            or expected["game_id"].n_unique() != expected.height
            or expected.filter(_bad_key(["game_id"], expected)).height
        ):
            raise ValueError("Expected games must be nonempty with one valid id per final")
        if expected.schema["game_id"] != rebuilt.schema["game_id"]:
            raise TypeError("Expected schedule game_id type differs from the box")
        for side, frame in [("rebuilt", rebuilt), ("official", official)]:
            games = frame.filter(~_bad_key(["game_id"], frame)).select("game_id").unique()
            finals = expected.select("game_id")
            record(finals.join(games, on="game_id", how="anti"), f"missing_{side}_game")
            record(games.join(finals, on="game_id", how="anti"), f"unexpected_{side}_game")
        if matchups:
            scheduled = _matchups(expected, left)
            side_keys = ["game_id", "team_id"]
            for label, frame in [("rebuilt", rebuilt), ("official", official)]:
                observed = frame.filter(~_bad_key(side_keys, frame)).select(side_keys).unique()
                record(scheduled.join(observed, on=side_keys, how="anti"), f"missing_{label}_team")
                record(observed.join(scheduled, on=side_keys, how="anti"), f"unexpected_{label}_team")
            if final_score is not None:
                scores = _final_scores(expected)
                for label, frame in [("rebuilt", left), ("official", right)]:
                    observed_scores = frame.select(*side_keys, _pbp=c(final_score))
                    compared = scores.join(observed_scores, on=side_keys, validate="1:1")
                    value = _number("_pbp", compared.schema["_pbp"])
                    record(compared.filter(value.is_null()), f"{label}_final_unverified", final_score)
                    record(compared.filter(value != c("_box")), f"{label}_final_difference", final_score)
    if expected_keys is not None:
        roster = _reference(expected_keys, keys, left, "Expected participants")
        if one_team and _opposing_teams(roster).height:
            raise ValueError("Roster player belongs to opposing teams")
        if matchups:
            roster_teams = roster.select("game_id", "team_id").unique()
            if (
                roster_teams.height != scheduled.height
                or roster_teams.join(scheduled, on=["game_id", "team_id"], how="anti").height
            ):
                raise ValueError("Roster and scheduled sides disagree")
        if expected is not None:
            games = roster.select("game_id").unique()
            if games.height != expected.height or not games.join(expected, on="game_id", how="anti").is_empty():
                raise ValueError("Expected participants and finals cover different games")
        for side, frame in [("rebuilt", rebuilt), ("official", official)]:
            observed = frame.select(keys).filter(~_bad_key(keys, frame)).unique()
            record(roster.join(observed, on=keys, how="anti"), f"missing_{side}_participant")
            record(observed.join(roster, on=keys, how="anti"), f"unexpected_{side}_participant")
        if player_score is not None and expected is not None:
            references = _final_scores(expected).rename({"_box": player_score})
            for side, frame in [("rebuilt", rebuilt), ("official", official)]:
                for stat, totals in _rollups(frame, roster, references, [player_score]):
                    record(totals.filter(c("_pbp").is_null()), f"unverified_{side}_final_sum", stat)
                    record(totals.filter(c("_pbp") != c("_value")), f"{side}_final_sum_difference", stat)
        if team_totals is not None:
            sides = _reference(team_totals, keys[:2], left, "Team totals")
            roster_sides = roster.select(keys[:2]).unique()
            record(roster_sides.join(sides, on=keys[:2], how="anti"), "missing_team_total")
            record(sides.join(roster_sides, on=keys[:2], how="anti"), "unexpected_team_total")
            for side, frame in [("rebuilt", rebuilt), ("official", official)]:
                for stat, totals in _rollups(frame, roster, team_totals, team_fields):
                    unknown = c("_pbp").is_null() | c("_value").is_null()
                    record(totals.filter(unknown), f"unverified_{side}_sum", stat)
                    record(totals.filter(c("_pbp") != c("_value")), f"{side}_sum_difference", stat)
    if expected is None and expected_keys is None and rebuilt.is_empty() and official.is_empty():
        raise ValueError("No usable rows on either side")
    # Exclude all occurrences of ambiguous identities before joining. Never
    # compare a duplicate to an arbitrary first/last row or fan out the join.
    for side, one, other in [("official", left, official), ("rebuilt", right, rebuilt)]:
        unmatched = one.join(other.select(keys), on=keys, how="anti")
        record(unmatched, f"missing_{side}_row")
        if unmatched.height:
            for s in stats:
                bad_count = unmatched.filter(c(s).is_not_null() & _number(s, unmatched.schema[s]).is_null())
                raw = c(s)
                record(
                    bad_count.select(
                        *keys,
                        _pbp=raw if side == "official" else pl.lit(None),
                        _box=raw if side == "rebuilt" else pl.lit(None),
                    ),
                    "invalid_count",
                    s,
                )
    paired = left.select(*keys, *(c(s).alias(f"_v{i}") for i, s in enumerate(stats))).join(
        right.select(
            *keys,
            *(c(s).alias(f"_r{i}") for i, s in enumerate(stats)),
            *([f"_reported_{s}" for s in stats] if sparse else []),
        ),
        on=keys,
        how="inner",
        validate="1:1",
    )
    for i, s in enumerate(stats):
        rows = paired.select(
            *keys,
            _reported=c(f"_reported_{s}").fill_null(False) if sparse else pl.lit(True),
            _pbp=c(f"_v{i}"),
            _box=c(f"_r{i}"),
        )
        actual = _number("_pbp", rows.schema["_pbp"])
        truth = _number("_box", rows.schema["_box"])
        missing = c("_box").is_null()
        if sparse:
            missing = missing & (c("_reported") | ~(c("_pbp").is_null() | (actual == 0).fill_null(False)))
        record(rows.filter(missing), "unreported_official", s)
        record(rows.filter(c("_pbp").is_null() & c("_box").is_not_null()), "unreported_rebuilt", s)
        record(
            rows.filter((actual.is_null() & c("_pbp").is_not_null()) | (truth.is_null() & c("_box").is_not_null())),
            "invalid_count",
            s,
        )
        record(rows.filter(actual != truth), "difference", s)
    if not parts:
        return (
            left.select(keys)
            .head(0)
            .with_columns(*(pl.lit(None, dtype=pl.String).alias(k) for k in ("kind", "stat", "official", "rebuilt")))
        )
    return pl.concat(parts, how="vertical_relaxed").sort(*keys, "kind", "stat")


def save(path: Path, rows: pl.DataFrame, *, exclusive: bool = False) -> dict[str, int]:
    """Save the full drill-down and return counts for the workflow summary."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if exclusive:
        with path.open("xb") as stream:
            rows.write_parquet(stream)
    else:
        rows.write_parquet(path)
    return dict(rows.group_by("kind").len().sort("kind").iter_rows())


_ERRORS = (
    OSError,
    TypeError,
    ValueError,
    OverflowError,
    RecursionError,
    pl.exceptions.PolarsError,
    pl.exceptions.PanicException,
)
_JOB_FILES = {"official", "rebuilt", "rules", "expected", "expected_keys", "team_totals"}


def _job(root: Path, item: dict, out: Path) -> argparse.Namespace:
    if set(item) - _JOB_FILES - {"name"} or not {"official", "rebuilt", "rules"} <= item.keys():
        raise ValueError("Invalid suite job fields")
    options: dict = dict.fromkeys(_OPTIONS | _JOB_FILES)
    options.update(dict.fromkeys(_SWITCHES, False))
    for name in sorted(_JOB_FILES & item.keys()):
        with _stage(f"path_{name}"):
            raw = item[name]
            if not isinstance(raw, str) or not raw.strip() or Path(raw).anchor or ":" in raw or ".." in Path(raw).parts:
                raise ValueError(f"Expected a local relative path for {name}")
            source = (root / raw).resolve(strict=True)
            if not source.is_relative_to(root) or source.is_relative_to(out.parent.resolve()) or not source.is_file():
                raise ValueError(f"Invalid file for {name}")
            options[name] = source
    return argparse.Namespace(out=out, **options)


def _suite(path: Path, out: Path, *, reject_identical: bool = False) -> int:
    """Keep successful jobs and report incomplete validation as exit 2."""
    jobs = json.loads(path.read_text(encoding="utf8"), object_pairs_hook=distinct)
    if not isinstance(jobs, list) or not jobs:
        raise ValueError("Expected a nonempty list of jobs")
    names: set[str] = set()
    for item in jobs:
        name = item.get("name") if isinstance(item, dict) else None
        if not isinstance(name, str) or not name.strip() or name.strip() != name or name in names:
            raise ValueError("Expected a unique nonempty name for each job")
        names.add(name)
    root = path.resolve(strict=True).parent
    out.mkdir(parents=True, exist_ok=False)
    results = []
    code = 0
    for index, item in enumerate(jobs, 1):
        target = out / f"{index:03}.parquet"
        try:
            with _stage("configuration"):
                args = _job(root, item, target)
            receipt = _run(args, suite=True, reject_identical=reject_identical)
        except _JobError as error:
            results.append(dict(name=item["name"], status="invalid", stage=error.stage, error=error.reason))
            code = 2
            continue
        except _ERRORS as error:
            results.append(dict(name=item["name"], status="invalid", error=type(error).__name__))
            code = 2
            continue
        flagged = bool(receipt["findings"])
        code = max(code, int(flagged))
        results.append(dict(name=item["name"], status="review" if flagged else "clean", file=target.name, **receipt))
    payload = json.dumps({"exit_code": code, "jobs": results})
    with (out / "summary.json").open("x", encoding="utf8") as stream:
        stream.write(payload + "\n")
    print(payload)
    return code


def _run(args: argparse.Namespace, *, suite: bool = False, reject_identical: bool = False) -> dict:
    digest = None
    if args.rules is not None:
        if any(getattr(args, name) for name in _OPTIONS):
            raise ValueError("Do not mix --rules with individual check options")
        with _stage("rules", suite):
            raw = args.rules.read_bytes()
            digest = hashlib.sha256(raw).hexdigest()
            for key, value in _profile(raw).items():
                setattr(args, key, value)
    fingerprints: dict[str, str] = {}
    frames = {}
    for role in sorted(_JOB_FILES - {"rules"}):
        path = getattr(args, role)
        if path is not None:
            with _stage(f"read_{role}", suite):
                if suite:
                    raw = path.read_bytes()
                    fingerprints[role] = hashlib.sha256(raw).hexdigest()
                    frames[role] = pl.read_parquet(raw)
                    del raw
                else:
                    frames[role] = pl.read_parquet(path, glob=False)
    if reject_identical and fingerprints["official"] == fingerprints["rebuilt"]:
        raise _JobError("identical_inputs", ValueError())
    with _stage("compare", suite):
        issues = audit(
            frames["rebuilt"],
            frames["official"],
            args.stats,
            player=args.player,
            one_team=args.one_team,
            nonnegative=args.nonnegative,
            at_most=args.at_most,
            sums=args.sums,
            additive=args.additive,
            player_score=args.player_score,
            matchups=args.matchups,
            final_score=args.final_score,
            expected=frames.get("expected"),
            expected_keys=frames.get("expected_keys"),
            team_totals=frames.get("team_totals"),
        )
    with _stage("write", suite):
        counts = save(args.out, issues, exclusive=True)
        stamps = (
            dict(
                inputs_sha256=fingerprints,
                identical_inputs=fingerprints["official"] == fingerprints["rebuilt"],
                findings_sha256=_digest(args.out),
            )
            if suite
            else {}
        )
    return {
        **stamps,
        "findings": counts,
        "rules_sha256": digest,
        "schedule_checked": args.expected is not None,
        "matchups_checked": args.matchups or args.final_score is not None or args.player_score is not None,
        "player_score": args.player_score,
        "additive": (args.additive or args.stats) if args.team_totals else None,
        "final_score": args.final_score,
        "one_team_checked": args.one_team,
        "participants_checked": args.expected_keys is not None,
        "team_totals_checked": args.team_totals is not None,
    }


def main(argv: list[str] | None = None) -> int:
    """Check aligned local Parquet files, returning 0 clean, 1 findings or 2 invalid input."""
    parser = argparse.ArgumentParser(description=__doc__)
    argv = sys.argv[1:] if argv is None else argv
    if any(arg == "--suite" or arg.startswith("--suite=") for arg in argv):
        parser.add_argument("--suite", type=Path, required=True)
        parser.add_argument("--out", type=Path, required=True)
        parser.add_argument(
            "--reject-identical", action="store_true", help="Reject byte-identical official and rebuilt boxes"
        )
        options = parser.parse_args(argv)
        try:
            return _suite(options.suite, options.out, reject_identical=options.reject_identical)
        except _ERRORS as error:
            parser.error(str(error))
    parser.epilog = "For repeatable batches use --suite JOBS.json --out NEW_DIRECTORY."
    parser.add_argument("--rebuilt", type=Path, required=True)
    parser.add_argument("--official", type=Path, required=True)
    parser.add_argument("--expected", type=Path)
    parser.add_argument("--final-score", help="Team stat to compare against scheduled home_score and away_score")
    parser.add_argument("--matchups", action="store_true", help="Check both home_id and away_id from --expected")
    parser.add_argument("--expected-keys", type=Path, help="Independent game/team or game/team/player keys")
    parser.add_argument("--team-totals", type=Path, help="Team boxes with the same additive player stat names")
    config = parser.add_mutually_exclusive_group(required=True)
    config.add_argument("--stats", nargs="+")
    config.add_argument("--rules", type=Path, help="JSON validation options in place of individual checks")
    parser.add_argument("--additive", nargs="+", help="Subset of stats to sum against --team-totals")
    parser.add_argument("--player-score", help="Player stat to sum against scheduled scores with --expected-keys")
    parser.add_argument(
        "--sum",
        dest="sums",
        action="append",
        nargs="+",
        help="TOTAL TERM TERM [...]. Repeat a term to weight it. Repeatable",
    )
    parser.add_argument(
        "--nonnegative", action="append", metavar="STAT", help="Require a nonnegative count. Repeatable"
    )
    parser.add_argument(
        "--at-most",
        action="append",
        nargs=2,
        metavar=("STAT", "LIMIT_STAT"),
        help="Check a count against another stat. Repeatable",
    )
    parser.add_argument("--player", action="store_true")
    parser.add_argument("--one-team", action="store_true", help="Require a single team per game and player ID")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.out.exists() or args.out.is_symlink():
        parser.error("choose a new findings path")
    try:
        receipt = _run(args)
    except _ERRORS as error:
        parser.error(str(error))
    print(json.dumps(receipt))
    return int(bool(receipt["findings"]))


def _weekly_identity(rows: pl.DataFrame, keys: list[str], stem: str) -> None:
    """Validate the scheduled audit grain before trusting row counts or joining keys."""
    if any(rows.schema[field] != pl.String for field in ("kind", "stat", "official", "rebuilt")):
        raise ValueError(f"invalid finding field type for {stem}")
    identity_kinds = ["invalid_official_key", "invalid_rebuilt_key"]
    known = [
        *identity_kinds,
        "duplicate_official_key",
        "duplicate_rebuilt_key",
        "missing_rebuilt_row",
        "missing_official_row",
        "unreported_rebuilt",
        "unreported_official",
        "invalid_count",
        "difference",
    ]
    if rows.filter(~c("kind").is_in(known)).height:
        raise ValueError(f"unknown finding kind for {stem}")
    invalid = _bad_key(keys, rows)
    if rows.filter(invalid != c("kind").is_in(identity_kinds)).height:
        raise ValueError(f"inconsistent key finding for {stem}")


def _weekly_values(rows: pl.DataFrame, stem: str) -> None:
    """Reject contradictions in measured values, keeping unreported counts separate from zeros."""
    measured = c("kind").is_in(["unreported_rebuilt", "unreported_official", "difference", "invalid_count"])
    if rows.filter(measured & (c("stat").is_null() | (c("stat").str.strip_chars() == ""))).height:
        raise ValueError(f"missing detail statistic for {stem}")
    if rows.filter(~measured & pl.any_horizontal(c("stat", "official", "rebuilt").is_not_null())).height:
        raise ValueError(f"unknown detail statistic or value on a key finding for {stem}")
    invalid = (
        ((c("kind") == "unreported_rebuilt") & (c("rebuilt").is_not_null() | c("official").is_null()))
        | ((c("kind") == "unreported_official") & c("official").is_not_null())
        | ((c("kind") == "invalid_count") & c("official").is_null() & c("rebuilt").is_null())
    )
    if rows.filter(invalid).height:
        raise ValueError(f"inconsistent missing value for {stem}")
    # Detail files serialize whole-valued floating counts as strings too.
    pairs = rows.filter(c("kind") == "difference").select("official", "rebuilt").unique()
    for pair in pairs.iter_rows():
        try:
            left, right = map(Decimal, pair)
        except (TypeError, InvalidOperation) as exc:
            raise ValueError(f"invalid difference for {stem}") from exc
        if (
            any(not x.is_finite() or x != x.to_integral_value() or not -(2**63) <= x < 2**63 for x in (left, right))
            or left == right
        ):
            raise ValueError(f"invalid difference for {stem}")


def _weekly_consistency(rows: pl.DataFrame, keys: list[str], stem: str) -> None:
    """Validate combinations emitted by audit. Invalid identities cannot be deduplicated."""
    valid = rows.filter(~c("kind").is_in(["invalid_official_key", "invalid_rebuilt_key"]))
    if valid.select(*keys, "stat", "kind").is_duplicated().any():
        raise ValueError(f"repeated finding for {stem}")
    structural = valid.filter(c("stat").is_null())
    missing = structural.filter(c("kind").is_in(["missing_official_row", "missing_rebuilt_row"]))
    if missing.join(structural, on=keys, how="inner").height != missing.height:
        raise ValueError(f"contradictory structural findings for {stem}")
    measured = valid.filter(c("stat").is_not_null() & (c("kind") != "invalid_count"))
    if measured.select(*keys, "stat").is_duplicated().any():
        raise ValueError(f"conflicting measurements for {stem}")
    if measured.join(structural, on=keys, how="semi").height:
        raise ValueError(f"measurement on excluded identity for {stem}")
    invalid = valid.filter(c("kind") == "invalid_count")
    if invalid.join(measured.filter(c("kind") == "difference"), on=[*keys, "stat"], how="semi").height:
        raise ValueError(f"conflicting invalid measurement for {stem}")


def verified_detail(
    summary: dict, data: bytes, level: str, stem: str, *, legacy: bool = False
) -> tuple[pl.DataFrame, dict[str, int]]:
    """Compare the detail file and its summary before reporting an apparent zero."""
    keys = ["game_id", "team_id"] + (["player_id"] if level == "player" else [])
    if level not in ("team", "player"):
        raise ValueError("unsupported weekly level")
    raw = pl.read_parquet(io.BytesIO(data))
    rows = raw.select(*keys, "kind", "stat", "official", "rebuilt")
    if len(raw.columns) != len(rows.columns):
        raise ValueError(f"wrong finding grain for {stem}")
    if not isinstance(summary, dict) or "error" in summary or not isinstance(summary.get("counts"), dict):
        raise ValueError(f"missing counts for {stem}")
    if (not legacy or "sha256" in summary) and summary.get("sha256") != hashlib.sha256(data).hexdigest():
        raise ValueError(f"detail digest mismatch for {stem}")
    for side in ("official", "rebuilt"):
        if type(summary.get(side)) is not int or summary[side] < 0:
            raise ValueError(f"invalid denominator for {stem}")
    if not summary["official"] and not summary["rebuilt"]:
        raise ValueError(f"both sources empty for {stem}")
    if any(not isinstance(kind, str) or not kind.strip() for kind in rows["kind"].unique()):
        raise ValueError(f"missing finding kind for {stem}")
    _weekly_identity(rows, keys, stem)
    _weekly_values(rows, stem)
    _weekly_consistency(rows, keys, stem)
    observed = dict(rows.group_by("kind").len().iter_rows())
    if observed != summary["counts"] or any(type(v) is not int for v in summary["counts"].values()):
        raise ValueError(f"row counts differ for {stem}")
    if not observed and (not summary["official"] or not summary["rebuilt"]):
        raise ValueError(f"empty source without findings for {stem}")
    return rows, observed


def review(
    folder: Path,
    source: str,
    level: str,
    rebuilt: pl.DataFrame,
    official: pl.DataFrame,
    stats: list[str],
    *,
    sparse: bool = False,
) -> None:
    """Record a weekly level independently of the established parity rates."""
    stem = folder / f"{source}-{level}"
    folder.mkdir(parents=True, exist_ok=True)
    try:
        rows = audit(rebuilt, official, stats, player=level == "player", sparse=sparse)
        detail = Path(str(stem) + ".parquet")
        result = {
            "counts": save(detail, rows),
            "sha256": hashlib.sha256(detail.read_bytes()).hexdigest(),
            "official": official.height,
            "rebuilt": rebuilt.height,
        }
    except (pl.exceptions.PolarsError, OSError, TypeError, ValueError, KeyError) as exc:
        result = {"error": type(exc).__name__}
    Path(str(stem) + ".json").write_text(json.dumps(result), encoding="utf8")


if __name__ == "__main__":
    raise SystemExit(main())
