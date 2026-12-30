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
_FGM, _FGA = "field_goals_made", "field_goals_attempted"
_THREES, _THREE_ATT = "three_point_field_goals_made", "three_point_field_goals_attempted"
_FTM, _FTA = "free_throws_made", "free_throws_attempted"
_SHOOTING = (_FGM, _FGA, _THREES, _THREE_ATT, _FTM, _FTA)
_REBOUNDS = ("offensive_rebounds", "defensive_rebounds", "rebounds")
# Team rebounds and turnovers may include unassigned credits.
_LOWER_BOUND = (*_REBOUNDS, "turnovers")
_COUNTS = (*_SHOOTING, "assists", "steals", "blocks", *_LOWER_BOUND)
_BOX_CONTEXT = ("team_uid", "team_winner", "team_home_away", "home_away", "opponent_team_id", "opponent_team_score")
_CLOCK_FLOATS = ("clock_seconds", "start_period_seconds_remaining", "start_quarter_seconds_remaining")
_CLOCK_TEXT = ("clock_display_value", "time")
_CLOCK = ("period_number", "clock_minutes", *_CLOCK_TEXT, *_CLOCK_FLOATS)
_TRIP_KEYS = ("ft_number", "ft_attempts", "ft_trip_id")
_SHOT_FLAGS = ("is_field_goal", "is_free_throw", "is_made_shot", "is_missed_shot")
_PLAY_FLAGS = ("scoring_play", "is_assisted", *_SHOT_FLAGS)
_CREDITS = ("shooter_player_id", "athlete_id_1", "assist_player_id")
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


def _read(path: Path, cols: list[str], year: int, *, box: bool = False) -> pl.DataFrame:
    # The pro roster exports store game_id or athlete_id as decimal strings.
    # Never truncate floating-point identifiers to make them join.
    with path.open("rb") as source:
        if "game_play_number" in cols:
            schema = pl.read_parquet_schema(source)
            cols = [
                *cols,
                *(
                    key
                    for key in (
                        *_PLAY_FLAGS,
                        *_TRIP_KEYS,
                        "wallclock",
                        "score_source",
                        "points_attempted",
                        "score_value",
                        "athlete_id_2",
                        *_CREDITS,
                        *_CLOCK,
                    )
                    if key in schema and (key != "wallclock" or schema[key] in (pl.Null, pl.String))
                ),
            ]
            source.seek(0)
        if box:
            schema = pl.read_parquet_schema(source)
            cols = [*cols, *(key for key in (*_COUNTS, *_BOX_CONTEXT) if key in schema and key not in cols)]
            if "team_uid" in cols and "athlete_id" not in cols and "total_rebounds" in schema:
                cols = [key for key in cols if key != "rebounds"] + ["total_rebounds"]
            source.seek(0)
        df = pl.read_parquet(source, columns=cols)
    if "total_rebounds" in df:
        df = df.rename({"total_rebounds": "rebounds"})
    if df.is_empty():
        raise ValueError(f"{path.name} has no rows")
    for key, dtype in df.schema.items():
        if key in ("score_source", "wallclock") and dtype in (pl.String, pl.Null):
            continue
        if key == "score_source":
            raise ValueError(f"{path.name} has invalid {key} dtype {dtype}")
        if key in _BOX_CONTEXT and dtype == pl.Null:
            continue
        if key in _CLOCK_FLOATS and dtype.is_float():
            continue
        if key in ("team_uid", "team_home_away", "home_away", *_CLOCK_TEXT):
            if dtype != pl.String:
                raise ValueError(f"{path.name} has invalid {key} dtype {dtype}")
            continue
        if key in ("did_not_play", "play_by_play_available", "team_winner", *_PLAY_FLAGS):
            if dtype != pl.Boolean:
                raise ValueError(f"{path.name} has invalid {key} dtype {dtype}")
            continue
        if key in (*_COUNTS, *_TRIP_KEYS, "points_attempted", "athlete_id_2", *_CREDITS) and dtype == pl.Null:
            continue
        if key == "status_type_completed" or dtype.is_integer():
            continue
        if (
            key in ("game_id", "athlete_id", "athlete_id_2", *_CREDITS)
            and dtype == pl.String
            and not df[key].str.contains(r"[^0-9]").any()
        ):
            continue
        raise ValueError(f"{path.name} has invalid {key} dtype {dtype}")
    if df["season"].null_count() or not (df["season"] == year).all():
        raise ValueError("invalid season")
    return df.drop("season").with_columns(
        pl.all()
        .exclude(
            "status_type_completed",
            *_PLAY_FLAGS,
            *_CLOCK_FLOATS,
            *_CLOCK_TEXT,
            "score_source",
            "wallclock",
            "team_uid",
            "team_home_away",
            "home_away",
            "team_winner",
            "did_not_play",
            "play_by_play_available",
        )
        .cast(pl.Int64)
    )


def _finals(schedule: Path, year: int) -> pl.DataFrame:
    columns = _FINALS.copy()
    with schedule.open("rb") as source:
        if "play_by_play_available" in pl.read_parquet_schema(source):
            columns.append("play_by_play_available")
    rows = _read(schedule, columns, year)
    if rows.schema["status_type_completed"] != pl.Boolean or rows["status_type_completed"].null_count():
        raise ValueError("ambiguous completion flags")
    games = rows.filter(pl.col("status_type_completed")).drop("status_type_completed")
    bad = games.filter(
        pl.any_horizontal(pl.all().exclude("play_by_play_available").is_null())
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
                "play_by_play_available",
                "reason",
                "team_score",
                "points",
                "did_not_play",
                "players",
                "observed",
                "unverified",
                "expected",
                "home_score",
                "away_score",
                "home_score_expected",
                "away_score_expected",
            )
            if k in bad.columns
        ]
        findings[name] = {"rows": bad.height, "examples": bad.select(keys).unique().sort(keys).head(10).to_dicts()}


def _valid_key(keys: list[str]) -> pl.Expr:
    return pl.all_horizontal(pl.col(keys) > 0).fill_null(False)


def _missing_people(findings: dict, source: str, expected: pl.DataFrame, observed: pl.DataFrame) -> pl.DataFrame:
    keys = _PERSON[1:] if source == "rosters" else _PERSON
    missing = expected.join(observed, on=keys, how="anti")
    if not missing.is_empty():
        name = source + ".missing_player"
        _flag(findings, name, missing)
        pairs = missing.select(_PERSON[1:]).unique().height
        findings[name].update(games=missing["game_id"].n_unique(), team_athlete_pairs=pairs)
    return missing


def _invalid_count(stat: str, *, player: bool) -> pl.Expr:
    value = pl.col(stat)
    invalid = value.is_null() | (value < 0)
    if not player:
        return invalid
    dnp = pl.col("did_not_play")
    return dnp.is_null() | (~dnp & invalid) | (dnp & (value.fill_null(0) != 0))


def _partial_scores(findings: dict, name: str, frame: pl.DataFrame, counts: dict[str, pl.Expr]) -> None:
    """Bound a partial scoring line using only known, nonnegative counts."""
    score = pl.col("points" if name == "player_box" else "team_score").cast(pl.Int128)
    unknown = pl.lit(None, dtype=pl.Int128)
    made, threes, free = (counts.get(key, unknown) for key in (_FGM, _THREES, _FTM))
    partial = made.is_null() | threes.is_null() | free.is_null()
    shooting = [value.fill_null(0) >= 0 for key, value in counts.items() if key in _SHOOTING]
    if not shooting:
        return
    valid = pl.all_horizontal(shooting)
    lines = frame.filter(partial & valid & (score >= 0))
    if lines.is_empty():
        return
    # A three is also a field goal. When threes are unknown, at most every basket was a three.
    minimum = 2 * pl.coalesce(made, threes, 0) + threes.fill_null(0) + free.fill_null(0)
    baskets = pl.coalesce(made, counts.get(_FGA, unknown))
    max_threes = pl.min_horizontal(baskets, pl.coalesce(threes, counts.get(_THREE_ATT, unknown)))
    maximum = 2 * baskets + max_threes + pl.coalesce(free, counts.get(_FTA, unknown))
    outside = lines.filter((score < minimum) | (score > maximum)).with_columns(
        observed=score, expected=pl.when(score < minimum).then(minimum).otherwise(maximum)
    )
    _flag(findings, f"{name}.outside_scoring_bounds", outside)
    # With only FGM absent, the score minus free throws and the three-point bonus must be even.
    residual = score - free - threes
    odd = lines.filter(made.is_null() & (residual % 2 != 0)).with_columns(observed=residual)
    _flag(findings, f"{name}.odd_field_goal_points", odd)


def _check_shots(findings: dict, name: str, frame: pl.DataFrame) -> None:
    """Check each line independently, even if errors cancel in the game totals."""
    player = name == "player_box"
    for stat in _COUNTS:
        if stat in frame:
            bad = frame.filter(_invalid_count(stat, player=player)).with_columns(observed=pl.col(stat))
            _flag(findings, f"{name}.invalid_{stat}", bad)

    # Widen before arithmetic so a corrupt integer cannot wrap to a plausible score.
    counts = {key: pl.col(key).cast(pl.Int128) for key in _COUNTS if key in frame}
    if all(key in counts for key in _REBOUNDS):
        offensive, defensive, rebounds = (counts[key] for key in _REBOUNDS)
        total = offensive + defensive
        _flag(
            findings,
            f"{name}.rebound_identity",
            frame.filter(rebounds != total).with_columns(observed=rebounds, expected=total),
        )
    _partial_scores(findings, name, frame, counts)
    for made, attempts in ((_FGM, _FGA), (_THREES, _THREE_ATT), (_FTM, _FTA), (_THREES, _FGM), (_THREE_ATT, _FGA)):
        if made in counts and attempts in counts:
            bad = frame.filter(counts[made] > counts[attempts]).with_columns(
                observed=counts[made], expected=counts[attempts]
            )
            _flag(findings, f"{name}.{made}_above_{attempts}", bad)
    if not player and {"assists", _FGM} <= counts.keys():
        impossible = frame.filter(counts["assists"] > counts[_FGM]).with_columns(
            observed=counts["assists"], expected=counts[_FGM]
        )
        _flag(findings, "team_box.assists_above_makes", impossible)
    if {_FGM, _FGA, _THREES, _THREE_ATT} <= counts.keys():
        twos = counts[_FGM] - counts[_THREES]
        attempts_two = counts[_FGA] - counts[_THREE_ATT]
        bad = frame.filter(twos > attempts_two).with_columns(observed=twos, expected=attempts_two)
        _flag(findings, f"{name}.two_point_makes_above_attempts", bad)
    if {_FGM, _THREES, _FTM} <= counts.keys():
        score = pl.col("points" if player else "team_score")
        expected = 2 * counts[_FGM] + counts[_THREES] + counts[_FTM]
        bad = frame.filter(score != expected).with_columns(expected=expected)
        _flag(findings, f"{name}.scoring_identity", bad)


def _known_counts(findings: dict, players: pl.DataFrame, teams: pl.DataFrame, shared: list[str]) -> None:
    """Bound partial boxes by known counts. Exclude ambiguous players and incoherent shot splits."""
    fields: dict[str, pl.Expr] = {key: pl.col(key).cast(pl.Int128) for key in shared}
    for made, attempts, label in (
        (_FGM, _FGA, "field_goal"),
        (_THREES, _THREE_ATT, "three_point"),
        (_FTM, _FTA, "free_throw"),
    ):
        if made in fields and attempts in fields:
            fields[label + "_misses"] = pl.when(fields[made] >= 0).then(fields[attempts] - fields[made])
    if "field_goal_misses" in fields and "three_point_misses" in fields:
        for whole, part, label in (
            (_FGM, _THREES, "two_point_makes"),
            ("field_goal_misses", "three_point_misses", "two_point_misses"),
        ):
            fields[label] = pl.when(fields[part] >= 0).then(fields[whole] - fields[part])
    contributors = players.filter(pl.col("identified") & ~pl.col("did_not_play"))
    known = contributors.group_by(_SIDE).agg(**{name: value.filter(value >= 0).sum() for name, value in fields.items()})
    official = teams.filter(~pl.struct(_SIDE).is_duplicated()).select(*_SIDE, **fields)
    compared = known.join(official, on=_SIDE, suffix="_official")
    for name in fields:
        observed, expected = pl.col(name), pl.col(name + "_official")
        bad = compared.filter((expected >= 0) & (observed > expected)).select(
            *_SIDE, observed=observed, expected=expected
        )
        _flag(findings, f"player_box.known_{name}_above_team", bad)


def _player_totals(
    findings: dict,
    identified: pl.DataFrame,
    teams: pl.DataFrame,
    sides: pl.DataFrame,
    participant: pl.Expr,
    covered: pl.Expr,
) -> None:
    """Compare only common columns. A partial line invalidates that stat, not unrelated totals."""
    shared = [key for key in _COUNTS if key in teams and key in identified]
    if not shared:
        return
    _known_counts(findings, identified, teams, shared)
    shared = [key for key in shared if key not in _LOWER_BOUND]
    if not shared:
        return
    totals = identified.group_by(_SIDE).agg(
        pl.when(covered & ~_invalid_count(key, player=True).any())
        .then(pl.col(key).cast(pl.Int128).filter(participant).sum())
        .alias(key)
        for key in shared
    )
    # Never let a duplicated official row multiply a mismatch or choose an arbitrary winner.
    official = teams.filter(~pl.struct(_SIDE).is_duplicated()).select(*_SIDE, *shared)
    paired = sides.select(_SIDE).join(totals, on=_SIDE, how="left").join(official, on=_SIDE, how="left", suffix="_box")
    for key in shared:
        total, target = pl.col(key), pl.col(key + "_box")
        unknown = total.is_null() | target.is_null() | (target < 0)
        bad = paired.filter(unknown | (total != target)).select(
            *_SIDE, observed=total, expected=target, unverified=unknown
        )
        if not bad.is_empty():
            label = f"player_box.{key}"
            _flag(findings, label, bad)
            count = bad["unverified"].sum()
            findings[label].update(unverified_sides=count, mismatched_sides=bad.height - count)


def _check_assists(findings: dict, players: pl.DataFrame, teams: pl.DataFrame) -> None:
    """One player cannot assist their own baskets, even if the team total is plausible."""
    if not all(_FGM in frame and "assists" in frame for frame in (teams, players)):
        return
    verified = teams.filter(~pl.struct(_SIDE).is_duplicated() & pl.col("assists").is_between(0, pl.col(_FGM))).select(
        *_SIDE, team_makes=_FGM
    )
    eligible = players.filter(~pl.col("did_not_play") & pl.col("identified"))
    other_makes = pl.col("team_makes").cast(pl.Int128) - pl.col(_FGM).cast(pl.Int128)
    impossible = eligible.join(verified, on=_SIDE).filter(
        pl.col(_FGM).is_between(0, pl.col("team_makes")) & (pl.col("assists") > other_makes)
    )
    _flag(
        findings,
        "player_box.assists_above_teammate_makes",
        impossible.with_columns(observed=pl.col("assists"), expected=other_makes),
    )


def _player_scores(
    findings: dict, players: pl.DataFrame, sides: pl.DataFrame, teams: pl.DataFrame, missing: pl.DataFrame | None
) -> None:
    # ESPN active is not a participation flag. A DNP may have null or zero
    # points. Reject unknown statuses and incomplete lines before summing:
    # a missing zero-point player would otherwise leave a plausible total.
    points = pl.col("points")
    dnp = pl.col("did_not_play")
    invalid = dnp.is_null() | (~dnp & (points.is_null() | (points < 0))) | (dnp & (points.fill_null(0) != 0))
    _flag(findings, "player_box.invalid_points", players.filter(invalid))
    # A duplicate or an athlete credited to both sides cannot be assigned
    # reliably. Count only unambiguous participants, even if they scored zero.
    valid = _valid_key(_PERSON)
    unique = valid & (valid.sum().over("game_id", "athlete_id") == 1)
    identified = players.with_columns(unique.alias("identified"))
    _check_assists(findings, identified, teams)
    participant = ~dnp & pl.col("identified")
    covered = (participant.sum() >= 5) & ~(~dnp & ~pl.col("identified")).any()
    if missing is not None and not missing.is_empty():
        gaps = missing.select(_SIDE).unique().with_columns(roster_gap=pl.lit(True))
        identified = identified.join(gaps, on=_SIDE, how="left")
        covered = covered & ~pl.col("roster_gap").fill_null(False).any()
    _player_totals(findings, identified, teams, sides, participant, covered)
    totals = identified.group_by(_SIDE).agg(
        participant.sum().alias("players"),
        points.cast(pl.Int128).filter(participant & ~invalid).sum().alias("observed"),
        pl.when(covered & ~invalid.any()).then(points.cast(pl.Int128).filter(participant).sum()).alias("points"),
    )
    _flag(findings, "player_box.incomplete", totals.filter(pl.col("players") < 5))
    bad = sides.join(totals, on=_SIDE, how="left").filter(points.ne_missing(pl.col("expected")))
    if not bad.is_empty():
        excess = bad.filter(points.is_null() & (pl.col("observed") > pl.col("expected")))
        _flag(findings, "player_box.known_points_above_final", excess)
        _flag(findings, "player_box.points", bad.drop("observed"))
        unknown = bad["points"].null_count()
        findings["player_box.points"].update(unverified_sides=unknown, mismatched_sides=bad.height - unknown)


def _check_context(findings: dict, games: pl.DataFrame, data: dict[str, pl.DataFrame], uid: pl.Expr) -> None:
    """Compare supplied box metadata to the independent schedule, even for DNP rows."""
    schedule = pl.concat(
        [
            games.select(
                "game_id",
                team_id=f"{side}_id",
                venue=pl.lit(side),
                winner=pl.col(f"{side}_score") > pl.col(f"{other}_score"),
                opponent=f"{other}_id",
                opponent_score=f"{other}_score",
            )
            for side, other in (("home", "away"), ("away", "home"))
        ]
    )
    for name in ("team_box", "player_box"):
        frame = data[name]
        if name == "player_box" and "team_uid" in frame:
            _flag(findings, "player_box.identity", frame.filter(pl.col("team_uid").ne_missing(uid)))
        fields = {
            "team_winner": "winner",
            "team_home_away": "venue",
            "home_away": "venue",
            "opponent_team_id": "opponent",
            "opponent_team_score": "opponent_score",
        }
        supplied = [key for key in fields if key in frame]
        if not supplied:
            continue
        keys = _PERSON if name == "player_box" else _SIDE
        paired = frame.select(*keys, *supplied).join(schedule, on=_SIDE)
        for key in supplied:
            expected = pl.col(fields[key])
            bad = paired.filter(pl.col(key).ne_missing(expected)).with_columns(observed=pl.col(key), expected=expected)
            _flag(findings, f"{name}.{key}", bad)


def _compare(games: pl.DataFrame, data: dict[str, pl.DataFrame], league: str) -> dict:
    findings: dict = {}
    sides = pl.concat([games.select("game_id", team_id=f"{s}_id", expected=f"{s}_score") for s in ("home", "away")])
    uid = pl.concat_str([pl.lit(f"s:40~l:{_LEAGUES[league]}~t:"), pl.col("team_id")])
    _flag(findings, "team_box.identity", data["team_box"].filter(pl.col("team_uid").ne_missing(uid)))
    _check_context(findings, games, data, uid)
    people = {}
    for name, frame in data.items():
        if name == "pbp":
            continue
        keys = [k for k in _PERSON if k in frame.columns]
        valid = _valid_key(keys)
        _flag(findings, name + ".bad_key", frame.filter(~valid))
        keyed = frame.filter(valid)
        _flag(findings, name + ".duplicate", keyed.filter(pl.struct(keys).is_duplicated()))
        if "athlete_id" in keys:
            people[name] = keyed
        if name == "rosters":
            continue
        if "athlete_id" in frame.columns:
            _flag(
                findings,
                name + ".both_sides",
                keyed.filter(pl.col("team_id").n_unique().over("game_id", "athlete_id") > 1),
            )
        _flag(findings, name + ".missing_side", sides.join(keyed, on=_SIDE, how="anti"))
        _flag(findings, name + ".unexpected_side", frame.join(sides, on=_SIDE, how="anti"))
        if "team_score" in frame.columns:
            _flag(
                findings,
                name + ".score",
                frame.join(sides, on=_SIDE).filter(pl.col("team_score").ne_missing(pl.col("expected"))),
            )
    for name in ("team_box", "player_box"):
        _check_shots(findings, name, data[name])
    missing = None
    if "game_rosters" in data:
        missing = _missing_people(findings, "player_box", people["game_rosters"], people["player_box"])
        absent = _missing_people(findings, "game_rosters", people["player_box"], people["game_rosters"])
        # An active player missing from the game roster leaves that side's totals unverified.
        missing = pl.concat([missing.select(_SIDE), absent.filter(~pl.col("did_not_play")).select(_SIDE)])
        _missing_people(findings, "rosters", people["game_rosters"], people["rosters"])
    _player_scores(findings, data["player_box"], sides, data["team_box"], missing)
    _play_scores(findings, games, sides, data["pbp"])
    return findings


def _check_play_clocks(findings: dict, plays: pl.DataFrame, league: str, year: int) -> list[str]:
    """Use display time as the witness for derived clocks, including pro tenths."""
    remaining = "start_period_seconds_remaining" if league == "mbb" else "start_quarter_seconds_remaining"
    fields = ("period_number", "clock_minutes", "clock_seconds", "time", remaining)
    if "clock_display_value" not in plays:
        return ["clock_display_value", *fields]

    def parse(key: str) -> tuple[pl.Expr, pl.Expr]:
        # ESPN also emits unpadded tenths like 0:0.9.
        pattern = r"^([0-9]{1,2}):([0-5]?[0-9](?:\.[0-9]+)?)$"
        raw = pl.col(key).str
        return raw.extract(pattern, 1).cast(pl.Int64), raw.extract(pattern, 2).cast(pl.Float64)

    m, s = parse("clock_display_value")
    plays = plays.with_columns(_m=m, _s=s)
    minutes, seconds = pl.col("_m"), pl.col("_s")
    total = minutes * 60 + seconds
    valid = total.is_not_null() & (seconds < 60)
    _flag(findings, "pbp.clock_format", plays.filter(~valid))
    if "period_number" in plays:
        period = pl.col("period_number")
        # ESPN labels college seasons by end year. The women's feeds
        # retain half numbers and a twenty-minute clock in older releases.
        halves = league == "mbb" or (league == "wbb" and year < 2016) or (league == "wnba" and year < 2006)
        periods, length = (2, 1200) if halves else (4, 720 if league == "nba" else 600)
        cap = pl.when(period <= periods).then(length).otherwise(300)
        _flag(findings, "pbp.clock_bounds", plays.filter((period.fill_null(0) <= 0) | (valid & (total > cap))))
    for key, expected in (("clock_minutes", minutes), ("clock_seconds", seconds), ("time", total), (remaining, total)):
        if key not in plays:
            continue
        if key == "time":
            mins, secs = parse(key)
            observed = mins * 60 + secs
        else:
            observed = pl.col(key)
        _flag(findings, "pbp.clock_" + key.removeprefix("clock_"), plays.filter(valid & observed.ne_missing(expected)))
    return [key for key in fields if key not in plays]


def _throw_trips(plays: pl.DataFrame) -> dict:
    """A partial trip may be a legitimate exception. Keep the declared order as evidence only."""
    missing = {*_TRIP_KEYS, "is_free_throw", "shooter_player_id", "period_number"} - set(plays.columns)
    if missing:
        return dict(status="unavailable", missing=sorted(missing))
    events = plays.with_columns(identified=_unique_credits()).filter("is_free_throw")
    usable = pl.col("identified") & _valid_key(["ft_trip_id"])
    number = pl.col("ft_number").cast(pl.Int128)
    size = pl.col("ft_attempts")
    trips = (
        events.filter(usable)
        .sort("game_id", "game_play_number")
        .group_by("game_id", "ft_trip_id")
        .agg(
            first_play=pl.col("game_play_number").first(),
            last_play=pl.col("game_play_number").last(),
            attempts=pl.len(),
            expected=size.first(),
            unnumbered=(number.is_null() | size.is_null()).any(),
            invalid=((number <= 0) | (size <= 0) | (number > size)).any(),
            changed_size=size.drop_nulls().n_unique() > 1,
            sequence=(number.diff() != 1).any(),
            mixed=pl.any_horizontal(
                pl.col(k).drop_nulls().n_unique() > 1 for k in ("team_id", "shooter_player_id", "period_number")
            ),
            missing_context=(~_valid_key(["team_id", "shooter_player_id", "period_number"])).any(),
        )
        .with_columns(incomplete=~pl.col("unnumbered") & (pl.col("attempts") != pl.col("expected")))
    )
    flags = ("unnumbered", "invalid", "changed_size", "sequence", "mixed", "missing_context", "incomplete")
    review = trips.filter(pl.any_horizontal(*flags))
    return dict(
        trips=trips.height,
        unassigned=events.filter(~usable).height,
        review=review.height,
        reasons={key: int(review[key].sum()) for key in flags},
        sample=review.sort("game_id", "first_play").head(10).to_dicts(),
    )


def _paired_clocks(pairs: pl.DataFrame) -> dict:
    """Wallclock deltas are supporting evidence. Never reorder plays from these values."""
    if "wallclock" not in pairs or pairs.schema["wallclock"] not in (pl.Null, pl.String):
        return dict(status="unavailable")

    def instant(name: str) -> pl.Expr:
        return pl.col(name).cast(pl.String).str.to_datetime("%+", time_zone="UTC", strict=False)

    elapsed = (instant("wallclock") - instant("prior_wallclock")).dt.total_microseconds()
    rows = pairs.select(*_SIDE, "prior_game_play_number", "game_play_number", elapsed_us=elapsed)
    known = rows["elapsed_us"].drop_nulls()
    return dict(
        reversed=int((known < 0).sum()),
        same=int((known == 0).sum()),
        forward=int((known > 0).sum()),
        unknown=rows.height - known.len(),
        sample=rows.head(10).to_dicts(),
    )


def _consecutive_scores(plays: pl.DataFrame) -> dict:
    """A review lead only. Keep both provider rows, including both score snapshots."""
    keys = ["game_id", "period_number", "team_id", "shooter_player_id", "score_value"]
    missing = sorted((set(keys) | {"home_score", "away_score"}) - set(plays.columns))
    if missing:
        return dict(status="unavailable", missing=missing)
    hit = pl.col("is_field_goal") & pl.col("scoring_play") & pl.col("score_value").is_in([2, 3])
    ordered = plays.with_columns(trusted=hit & _unique_credits() & _valid_key(keys)).sort("game_id", "game_play_number")
    same = pl.all_horizontal(pl.col(keys) == pl.col(keys).shift())
    adjacent = pl.col("game_play_number").cast(pl.Int128).diff() == 1
    fields = ["id", "game_play_number", "home_score", "away_score"]
    if "wallclock" in ordered:
        fields.append("wallclock")
    if "clock_display_value" in ordered:
        fields.append("clock_display_value")
    pairs = (
        ordered.select(
            *keys,
            *fields,
            **{"prior_" + k: pl.col(k).shift() for k in fields},
            candidate=pl.col("trusted") & pl.col("trusted").shift() & same & adjacent,
        )
        .filter("candidate")
        .drop("candidate")
    )
    return dict(
        pairs=pairs.height,
        second_by_side=pairs.group_by(*_SIDE, maintain_order=True)
        .agg(second_points=pl.col("score_value").sum(), pairs=pl.len())
        .head(10)
        .to_dicts(),
        timing=_paired_clocks(pairs),
        sample=pairs.drop("wallclock", "prior_wallclock", strict=False).head(10).to_dicts(),
    )


def _shot_flags(plays: pl.DataFrame, teams: pl.DataFrame | None = None, players: pl.DataFrame | None = None) -> dict:
    """College feeds can carry a shot value on missed attempts. Use markers for credit."""
    missing = {*_SHOT_FLAGS, "scoring_play", "score_value", "points_attempted"} - set(plays.columns)
    if missing:
        return dict(status="unavailable", missing=sorted(missing))
    field, free, made, missed = map(pl.col, _SHOT_FLAGS)
    score, attempt, value = pl.col("scoring_play"), pl.col("points_attempted"), pl.col("score_value")
    diagnostics = {
        "unknown": pl.any_horizontal(pl.col(*_SHOT_FLAGS, "scoring_play").is_null()),
        "shot_family": (field & free) | (score & ~(field | free)),
        "outcome": (field & (made == missed)) | (~field & (made | missed)),
        "attempt": (field & ~attempt.is_in([2, 3]).fill_null(False)) | (free & attempt.ne_missing(1)),
        "marker": field & made.ne_missing(score),
        "credit": score & value.ne_missing(attempt),
    }
    inconsistent = pl.any_horizontal(*diagnostics.values())
    bad = plays.filter(inconsistent).select(*_SIDE, "game_play_number", "id", **diagnostics)
    result: dict = dict(
        rows=bad.height,
        reasons={key: int(bad[key].sum()) for key in diagnostics},
        sample=bad.sort("game_id", "game_play_number", "id").head(10).to_dicts(),
    )
    result["consecutive"] = _consecutive_scores(plays)
    if teams is not None or players is not None:
        valid = ~inconsistent & _unique_credits() & _valid_key(_SIDE)
        attempts = plays.with_columns(valid=valid).filter(field | free | inconsistent)
        if teams is not None:
            result["teams"] = _shot_lines(attempts, teams)
        result["anonymous"] = _anonymous(attempts)
        if players is not None:
            result["players"] = _shot_lines(attempts, players, player=True)
    return result


def _anonymous(attempts: pl.DataFrame) -> dict:
    """Trace missing shooters without mistaking a participant (often the passer) for the scorer."""
    if "shooter_player_id" not in attempts:
        return {"status": "unavailable"}
    unknown = attempts.filter(pl.col("valid") & ~_valid_key(["shooter_player_id"]))
    participant = pl.col("athlete_id_1") if "athlete_id_1" in unknown else pl.lit(None, dtype=pl.Int64)
    passer = pl.col("assist_player_id") if "assist_player_id" in unknown else pl.lit(None, dtype=pl.Int64)
    rows = unknown.with_columns(
        primary=participant,
        passer=passer,
        passer_only=(participant.is_not_null() & (participant == passer)).fill_null(False),
        credit=pl.when(pl.col("scoring_play")).then(pl.col("points_attempted")).otherwise(0),
    ).sort("game_id", "game_play_number", "id")
    grouped = rows.group_by(*_SIDE, "points_attempted", "scoring_play", maintain_order=True).agg(
        attempts=pl.len(),
        first_play=pl.col("game_play_number").first(),
        last_play=pl.col("game_play_number").last(),
    )
    return dict(
        attempts=rows.height,
        points=int(rows["credit"].sum()),
        no_primary=rows["primary"].null_count(),
        passer_only=int(rows["passer_only"].sum()),
        group_count=grouped.height,
        groups=grouped.head(20).to_dicts(),
        conflicts=rows.filter("passer_only").select(*_SIDE, "game_play_number", "id", "passer").head(10).to_dicts(),
    )


_BINS = ("two_made", "two_missed", "three_made", "three_missed", "free_made", "free_missed")


def _shot_bins(frame: pl.DataFrame) -> pl.DataFrame:
    """Disjoint shot categories keep a missed three out of two-point misses."""
    made, shots, threes, long_shots, ft, trips = (pl.col(k).cast(pl.Int64) for k in _SHOOTING)
    two = made - threes
    return frame.select(
        *_PERSON,
        **dict(zip(_BINS, (two, shots - long_shots - two, threes, long_shots - threes, ft, trips - ft), strict=True)),
    )


def _residuals(unique: pl.DataFrame, sums: pl.DataFrame) -> tuple[dict, pl.DataFrame]:
    """Observed credits are lower bounds. Never fill an absent official count."""
    official = _shot_bins(unique)
    valid = pl.all_horizontal(pl.col(_BINS).is_not_null() & (pl.col(_BINS) >= 0))
    observed = _shot_bins(sums)
    comparable = official.filter(valid)
    gaps = comparable.join(observed, on=_PERSON, how="left", suffix="_seen").select(
        *_PERSON, **{stat: pl.col(stat) - pl.col(stat + "_seen").fill_null(0) for stat in _BINS}
    )
    changed = gaps.filter(pl.any_horizontal(pl.col(_BINS) != 0)).sort(_PERSON)
    return dict(
        invalid_or_incomplete=official.height - comparable.height,
        unlinked=observed.join(comparable, on=_PERSON, how="anti").height,
        differing=changed.height,
        shortfall={k: int(changed[k].clip(lower_bound=0).sum()) for k in _BINS},
        excess={k: int(-changed[k].clip(upper_bound=0).sum()) for k in _BINS},
        examples=changed.head(10).to_dicts(),
    ), gaps


def _shot_candidates(attempts: pl.DataFrame, box: pl.DataFrame, sums: pl.DataFrame, gaps: pl.DataFrame) -> dict:
    """A sole box candidate is a review lead, never evidence to rewrite the shooter."""
    unknown = attempts.filter(pl.col("valid") & ~_valid_key(["shooter_player_id"]))
    if unknown.is_empty():
        return {"traced": 0, "unique": 0, "ambiguous": 0, "blocked": 0, "examples": []}
    # Withhold the game if either roster or event keys cannot be reconciled.
    bad = pl.concat(
        [
            attempts.filter(~pl.col("valid")).select("game_id"),
            box.filter(
                pl.col("did_not_play").is_null()
                | ~_valid_key(_PERSON)
                | pl.struct("game_id", "athlete_id").is_duplicated()
            ).select("game_id"),
            box.filter(~pl.col("did_not_play")).join(gaps, on=_PERSON, how="anti").select("game_id"),
            sums.join(gaps, on=_PERSON, how="anti").select("game_id"),
        ]
    )
    affected = set(bad["game_id"])
    missing: dict[tuple, list[dict]] = {}
    for row in unknown.sort("game_id", "game_play_number", "id").iter_rows(named=True):
        missing.setdefault((row["game_id"], row["team_id"]), []).append(row)
    split: dict[tuple, list[dict]] = {}
    for row in gaps.join(unknown.select(_SIDE).unique(), on=_SIDE).iter_rows(named=True):
        split.setdefault((row["game_id"], row["team_id"]), []).append(row)
    single = multiple = blocked = 0
    sample: list[dict] = []
    for key, shots in missing.items():
        lines = split.get(key, [])

        def category(shot: dict) -> str:
            return _BINS[{1: 4, 2: 0, 3: 2}[shot["points_attempted"]] + int(not shot["scoring_play"])]

        bins = [category(s) for s in shots]
        if key[0] in affected or any(
            any(line[stat] < 0 for line in lines) or sum(line[stat] for line in lines) != bins.count(stat)
            for stat in _BINS
        ):
            blocked += len(shots)
            continue
        for shot, stat in zip(shots, bins, strict=True):
            ids = [line["athlete_id"] for line in lines if line[stat] > 0]
            if len(ids) > 1:
                multiple += 1
            elif shot.get("assist_player_id") == ids[0]:
                blocked += 1
            else:
                single += 1
                if len(sample) < 10:
                    sample.append(
                        dict(
                            game_id=key[0],
                            team_id=key[1],
                            play=shot["game_play_number"],
                            category=stat,
                            athlete_id=ids[0],
                        )
                    )
    return dict(traced=unknown.height, unique=single, ambiguous=multiple, blocked=blocked, examples=sample)


def _shot_lines(attempts: pl.DataFrame, box: pl.DataFrame, *, player: bool = False) -> dict:
    """Recompute made and attempted splits from observed plays. Never fill an absent line with zeros."""
    stats = [stat for stat in _SHOOTING if stat in box]
    if not stats:
        return dict(status="unavailable", missing=list(_SHOOTING))
    key = _PERSON if player else _SIDE
    source = attempts
    if player:
        if "shooter_player_id" not in attempts:
            return dict(status="unavailable", missing=["shooter_player_id"])
        attempts = attempts.with_columns(
            athlete_id=pl.col("shooter_player_id"), valid=pl.col("valid") & _valid_key(["shooter_player_id"])
        )
    field, free, score = map(pl.col, ("is_field_goal", "is_free_throw", "scoring_play"))
    three = field & (pl.col("points_attempted") == 3)
    outcomes = zip(_SHOOTING, (field & score, field, three & score, three, free & score, free), strict=True)
    sums = attempts.filter("valid").group_by(key).agg(**{stat: flag.sum() for stat, flag in outcomes if stat in stats})
    if player:
        unique = box.filter(
            _valid_key(key) & ~pl.struct("game_id", "athlete_id").is_duplicated() & ~pl.col("did_not_play")
        )
    else:
        unique = box.filter(_valid_key(key) & ~pl.struct(key).is_duplicated())
    missing_attempts = unique.join(sums, on=key, how="anti").filter(pl.any_horizontal(pl.col(stats) > 0))
    partial = attempts.filter(~pl.col("valid")).select("game_id").unique()
    joined = sums.join(unique.select(*key, *stats), on=key, suffix="_box")
    comparable = {stat: (pl.col(stat + "_box") >= 0).fill_null(False) for stat in stats}
    gaps = {stat: comparable[stat] & (pl.col(stat) != pl.col(stat + "_box")) for stat in stats}
    rows = joined.filter(pl.any_horizontal(*gaps.values()))
    residuals: dict = {}
    if player and len(stats) == len(_SHOOTING):
        residuals, differences = _residuals(unique, sums)
        residuals["candidates"] = _shot_candidates(source, box, sums, differences)
    return dict(
        residuals=residuals,
        matched=joined.height,
        ambiguous_or_missing_box=sums.height - joined.height,
        without_attempts=unique.height - joined.height,
        unexplained_lines=missing_attempts.height,
        unexplained_sample=missing_attempts.sort(key).select(*key, *stats).head(5).to_dicts(),
        partial_disagreements=rows.join(partial, on="game_id", how="semi").height,
        excluded=attempts.filter(~pl.col("valid")).height,
        missing=[stat for stat in _SHOOTING if stat not in box],
        measured=joined.select(**{k: v.sum() for k, v in comparable.items()}).row(0, named=True),
        differences=joined.select(**{k: v.sum() for k, v in gaps.items()}).row(0, named=True),
        rows=rows.height,
        sample=rows.sort(key).head(10).to_dicts(),
    )


def _unique_credits() -> pl.Expr:
    """Never combine a repeated event with its other versions."""
    return _valid_key(["game_id", "id", "game_play_number"]) & ~pl.any_horizontal(
        pl.struct("game_id", k).is_duplicated() for k in ("id", "game_play_number")
    )


def _player_credit_totals(plays: pl.DataFrame, players: pl.DataFrame) -> dict:
    """Compare observed credits, keeping missing and ambiguous evidence separate."""
    missing = {"scoring_play", "score_value", "shooter_player_id"} - set(plays.columns)
    if missing:
        return {"status": "unavailable", "missing": sorted(missing)}
    good = (
        _unique_credits()
        & pl.col("scoring_play").is_not_null()
        & (
            ~pl.col("scoring_play")
            | (_valid_key(["team_id", "shooter_player_id"]) & pl.col("score_value").is_between(1, 3).fill_null(False))
        )
    )
    panel = plays.with_columns(valid=good)
    incomplete = panel.filter(~pl.col("valid")).select("game_id").unique()
    marked = panel.filter(pl.col("valid") & pl.col("scoring_play")).rename({"shooter_player_id": "athlete_id"})
    totals = marked.group_by(_PERSON).agg(
        observed=pl.col("score_value").cast(pl.Int128).sum(),
        first_play=pl.col("game_play_number").min(),
        last_play=pl.col("game_play_number").max(),
    )
    return _credit_gaps(plays, players, totals, incomplete, "points")


def _assist_credits(plays: pl.DataFrame, players: pl.DataFrame) -> dict:
    """Count only assisted field goals with an identified, independent passer."""
    missing = {"scoring_play", "score_value", "assist_player_id", "shooter_player_id", "is_assisted"} - set(
        plays.columns
    )
    if "assists" not in players:
        missing.add("assists")
    if missing:
        return dict(status="unavailable", missing=sorted(missing))
    tagged = pl.col("is_assisted")
    identified = pl.col("assist_player_id").is_not_null()
    independent = pl.col("shooter_player_id") != pl.col("assist_player_id")
    field_goal = pl.col("scoring_play") & pl.col("score_value").is_in([2, 3])
    reasons = {
        "marker": tagged.ne_missing(identified),
        "not_field_goal": identified & ~field_goal.fill_null(False),
        "invalid_pair": identified
        & ~(_valid_key(["team_id", "assist_player_id", "shooter_player_id"]) & independent).fill_null(False),
        "event": ~_unique_credits(),
    }
    if "athlete_id_2" in plays:
        reasons["passer_conflict"] = identified & (pl.col("athlete_id_2") != pl.col("assist_player_id")).fill_null(
            False
        )
    panel = plays.with_columns(**reasons)
    invalid = pl.any_horizontal(*reasons)
    bad = panel.filter(invalid)
    valid = panel.filter(identified & ~invalid).rename({"assist_player_id": "athlete_id"})
    totals = valid.group_by(_PERSON).agg(
        observed=pl.len(), first_play=pl.col("game_play_number").min(), last_play=pl.col("game_play_number").max()
    )
    return dict(
        reasons={k: int(bad[k].sum()) for k in reasons},
        credited=valid.height,
        review=bad.sort("game_id", "game_play_number", "id")
        .select(*_SIDE, "id", "game_play_number", "assist_player_id", "shooter_player_id", *reasons)
        .head(10)
        .to_dicts(),
        gaps=_credit_gaps(plays, players, totals, bad.select("game_id").unique(), "assists"),
    )


def _credit_gaps(
    plays: pl.DataFrame, players: pl.DataFrame, totals: pl.DataFrame, incomplete: pl.DataFrame, stat: str
) -> dict:
    active = players.filter(
        ~pl.struct("game_id", "athlete_id").is_duplicated()
        & _valid_key(_PERSON)
        & ~pl.col("did_not_play")
        & (pl.col(stat) >= 0)
    ).select(*_PERSON, stat)
    covered = active.join(totals, on=_PERSON, how="left").join(
        incomplete.with_columns(partial=pl.lit(True)), on="game_id", how="left"
    )
    covered = covered.with_columns(
        partial=pl.col("partial").fill_null(False) | ~pl.col("game_id").is_in(plays["game_id"].unique().implode())
    )
    delta = pl.col("observed").cast(pl.Int128) - pl.col(stat)
    cases = covered.filter((delta != 0) | (pl.col("observed").is_null() & (pl.col(stat) > 0))).with_columns(delta=delta)
    return dict(
        over=cases.filter(delta > 0).height,
        under=cases.filter(delta < 0).height,
        missing=cases["observed"].null_count(),
        unmatched=totals.join(active, on=_PERSON, how="anti").height,
        partial=cases.filter("partial").height,
        sample=cases.sort(_PERSON).head(10).to_dicts(),
    )


def _credit_identity(plays: pl.DataFrame, players: pl.DataFrame) -> dict:
    """Keep scoring-side and credited athlete evidence independent of the score totals."""
    missing = sorted({"scoring_play", *_CREDITS} - set(plays.columns))
    if "scoring_play" not in plays or "shooter_player_id" not in plays:
        return dict(status="unavailable", missing=missing)
    marked = plays.filter("scoring_play").select(*_SIDE, "game_play_number", "id", *(k for k in _CREDITS if k in plays))
    roster = (
        players.filter(_valid_key(_PERSON))
        .group_by("game_id", "athlete_id")
        .agg(copies=pl.len(), box_team=pl.col("team_id").first(), inactive=pl.col("did_not_play").first())
    )
    scorer = pl.col("shooter_player_id")
    known = scorer.fill_null(0) > 0
    panel = marked.join(
        roster, left_on=["game_id", "shooter_player_id"], right_on=["game_id", "athlete_id"], how="left"
    )
    reasons = {
        "unidentified": ~known,
        "no_unique_box": known & (pl.col("copies").fill_null(0) != 1),
        "opposite_box": (pl.col("copies") == 1) & (pl.col("box_team") != pl.col("team_id")),
        "inactive_or_unknown": (pl.col("copies") == 1) & pl.col("inactive").fill_null(True),
    }
    if "athlete_id_1" in panel:
        reasons["primary_disagrees"] = known & (pl.col("athlete_id_1") != scorer)
    if "assist_player_id" in panel:
        reasons["self_assist"] = known & (pl.col("assist_player_id") == scorer)
    bad = panel.filter(pl.any_horizontal(*reasons.values())).with_columns(**reasons)
    return dict(
        missing=missing,
        marked=marked.height,
        rows=bad.height,
        reasons={key: int(bad[key].sum()) for key in reasons},
        sample=bad.sort("game_id", "game_play_number", "id").select(*marked.columns, *reasons).head(10).to_dicts(),
    )


def _period_credits(games: pl.DataFrame, plays: pl.DataFrame) -> dict:
    """Compare markers to changes between consecutive period-ending snapshots."""
    missing = sorted({"period_number", "scoring_play", "score_value"} - set(plays.columns))
    if missing:
        return dict(status="unavailable", missing=missing)
    order, period, score, points = map(pl.col, ("game_play_number", "period_number", "scoring_play", "score_value"))
    frame = plays.join(games.select("game_id", "home_id", "away_id"), on="game_id").sort("game_id", "game_play_number")
    ordered = (
        _unique_credits()
        & (order.cast(pl.Int128).diff().over("game_id").fill_null(order) == 1)
        & period.cast(pl.Int128).diff().over("game_id").fill_null(period).is_between(0, 1)
        & (period > 0)
    ).fill_null(False)
    excluded = frame.filter(~ordered).select("game_id").unique()
    panel = frame.join(excluded, on="game_id", how="anti")
    sides = ("home", "away")
    owned = {side: pl.col("team_id") == pl.col(side + "_id") for side in sides}
    valid = score.is_not_null() & (~score | (points.is_between(1, 3) & pl.any_horizontal(*owned.values())))
    metrics: dict[str, pl.Expr] = {}
    for side in sides:
        end = pl.col(side + "_score")
        metrics[side + "_end"] = pl.when(end.last() >= 0).then(end.last().cast(pl.Int128))
        metrics[side + "_marked"] = points.filter(score & owned[side]).cast(pl.Int128).sum()
    grouped = panel.group_by("game_id", "period_number", maintain_order=True).agg(
        first_play=order.min(), last_play=order.max(), trusted=valid.fill_null(False).all(), **metrics
    )

    def delta(side: str) -> pl.Expr:
        end = pl.col(side + "_end")
        return end - pl.when(period == 1).then(0).otherwise(end.shift().over("game_id"))

    compared = grouped.with_columns(**{side + "_change": delta(side) for side in sides})
    usable = compared.filter(pl.col("trusted") & pl.all_horizontal(pl.col("home_change", "away_change") >= 0))
    gaps = usable.filter(pl.any_horizontal(*(pl.col(s + "_marked") != pl.col(s + "_change") for s in sides)))
    return dict(
        excluded_games=excluded.height,
        unverified_periods=compared.height - usable.height,
        compared=usable.height,
        differences=gaps.height,
        sample=gaps.drop("trusted").head(10).to_dicts(),
    )


def _score_credits(games: pl.DataFrame, plays: pl.DataFrame) -> dict:
    """Keep provider scoring annotations separate from final score agreement.

    In college feeds missed attempts can carry a positive shot value too.
    A flagged subtotal is not a replacement for the official box.
    """
    missing = {"score_value", "scoring_play"} - set(plays.columns)
    if missing:
        return {"status": "unavailable", "missing": sorted(missing)}
    sides = pl.concat([games.select("game_id", team_id=f"{s}_id", expected=f"{s}_score") for s in ("home", "away")])
    marked = pl.col("scoring_play")
    valid = pl.col("score_value").is_between(1, 3).fill_null(False)
    ambiguous = pl.any_horizontal(
        *(
            pl.struct("game_id", key).is_duplicated() | (pl.col(key).fill_null(0) <= 0)
            for key in ("id", "game_play_number")
        )
    )
    tagged = plays.join(sides, on=_SIDE, how="left").with_columns(
        unknown=marked.is_null(),
        invalid=marked.fill_null(False) & ~valid,
        unassigned=marked.fill_null(False) & pl.col("expected").is_null(),
        repeated=ambiguous,
    )
    blockers = ("unknown", "invalid", "unassigned", "repeated")
    excluded = tagged.filter(pl.any_horizontal(*blockers)).select("game_id").unique()
    sums = (
        tagged.join(excluded, on="game_id", how="anti")
        .group_by(_SIDE)
        .agg(
            observed=pl.col("score_value").filter(marked).cast(pl.Int128).sum(),
            attempts=marked.sum(),
        )
    )
    # A side having no marked event is not proof of a zero-point game.
    supported = sums.filter(pl.col("attempts") > 0)
    gaps = sides.join(supported, on=_SIDE, how="anti")
    differences = sides.join(supported, on=_SIDE).filter(pl.col("observed") != pl.col("expected"))
    return {
        "status": "review" if gaps.height or differences.height or excluded.height else "matched",
        "unverified_sides": gaps.height,
        "excluded_games": excluded.height,
        "blocked_rows": {key: int(tagged[key].sum()) for key in blockers},
        "discrepancies": differences.height,
        "sample": differences.sort(_SIDE).head(10).to_dicts(),
    }


def _marked_steps(changes: pl.DataFrame, games: pl.DataFrame) -> dict:
    """Check scoring tags only against adjacent, unambiguous scoreboard observations."""
    missing = {"scoring_play", "score_value"} - set(changes.columns)
    if missing:
        return {"status": "unavailable", "missing": sorted(missing)}
    panel = changes.join(games.select("game_id", "home_id", "away_id"), on="game_id").sort(
        "game_id", "game_play_number"
    )
    home, away = pl.col("home_change"), pl.col("away_change")
    normal = (home.is_between(1, 3) & (away == 0)) | (away.is_between(1, 3) & (home == 0))
    flat = (home == 0) & (away == 0)
    tagged = pl.col("scoring_play")
    side = pl.when(home > 0).then("home_id").otherwise("away_id")
    reasons = {
        "no_change": tagged & flat,
        "unmarked_score": ~tagged & normal,
        "wrong_side": tagged & normal & pl.col("team_id").is_not_null() & (pl.col("team_id") != side),
        "wrong_value": tagged & normal & pl.col("score_value").is_not_null() & (pl.col("score_value") != home + away),
        "correction": tagged & ~(flat | normal),
    }
    review = panel.filter(pl.any_horizontal(*reasons.values())).with_columns(**reasons)
    return {
        "rows": review.height,
        "reasons": {key: int(review[key].sum()) for key in reasons},
        "sample": review.select(*_SIDE, "id", "game_play_number", "score_value", "home_change", "away_change", *reasons)
        .head(10)
        .to_dicts(),
    }


def _score_dips(plays: pl.DataFrame) -> dict:
    """Find a temporarily lower scoreboard restored with no intervening scoring tag."""
    missing = sorted({"period_number", "scoring_play"} - set(plays.columns))
    if missing:
        return dict(status="unavailable", missing=missing)
    scores = ["home_score", "away_score"]
    period = ["game_id", "period_number"]
    ordered = plays.sort("game_id", "game_play_number")
    continuous = (_unique_credits() & _valid_key(period) & pl.all_horizontal(pl.col(scores) >= 0)).fill_null(False)
    boundary = (
        ~continuous
        | ~continuous.shift()
        | pl.any_horizontal(pl.col([*period, *scores]) != pl.col([*period, *scores]).shift())
        | (pl.col("game_play_number").cast(pl.Int128).diff() != 1)
    ).fill_null(True)
    runs = (
        ordered.with_columns(run=boundary.cast(pl.UInt64).cum_sum(), usable=continuous)
        .group_by("run", maintain_order=True)
        .agg(
            pl.col([*period, *scores]).first(),
            start=pl.col("game_play_number").first(),
            end=pl.col("game_play_number").last(),
            trusted=pl.col("usable").all(),
            unmarked=(~pl.col("scoring_play").fill_null(True)).all(),
            first_unmarked=~pl.col("scoring_play").first().fill_null(True),
        )
    )
    adjacent = pl.col("start").cast(pl.Int128) - pl.col("end").shift().cast(pl.Int128) == 1
    joined = (
        adjacent
        & pl.col("trusted")
        & pl.col("trusted").shift()
        & pl.all_horizontal(pl.col(period) == pl.col(period).shift())
    )
    restored = pl.all_horizontal(pl.col(scores).shift() == pl.col(scores).shift(-1))
    lower = pl.all_horizontal(pl.col(scores) <= pl.col(scores).shift()) & pl.any_horizontal(
        pl.col(scores) < pl.col(scores).shift()
    )
    evidence = (
        runs.select(
            *period,
            "start",
            "end",
            restore=pl.col("start").shift(-1),
            home_loss=pl.col("home_score").shift().cast(pl.Int128) - pl.col("home_score"),
            away_loss=pl.col("away_score").shift().cast(pl.Int128) - pl.col("away_score"),
            dip=joined & joined.shift(-1) & lower & restored & pl.col("unmarked") & pl.col("first_unmarked").shift(-1),
        )
        .filter("dip")
        .drop("dip")
    )
    return dict(windows=evidence.height, sample=evidence.head(10).to_dicts())


def _score_transitions(plays: pl.DataFrame, games: pl.DataFrame) -> dict:
    """Locate feed corrections separately from terminal score agreement.

    Never bridge a gap, duplicate ordinal, missing score or game boundary.
    """
    order = "game_play_number"
    keys = ["game_id", order]
    scores = ["home_score", "away_score"]
    fields = [*keys, "id", *scores]
    frame = plays.select(*fields, "team_id", *(k for k in ("scoring_play", "score_value") if k in plays)).sort(keys)
    usable = (
        ~pl.struct(keys).is_duplicated() & pl.all_horizontal(pl.col(keys) > 0) & pl.all_horizontal(pl.col(scores) >= 0)
    ).fill_null(False)
    paired = usable & usable.shift(1, fill_value=False) & (pl.col(order).cast(pl.Int128).diff() == 1)
    panel = frame.with_columns(
        paired=paired.over("game_id"),
        home_change=pl.col(scores[0]).cast(pl.Int128).diff().over("game_id"),
        away_change=pl.col(scores[1]).cast(pl.Int128).diff().over("game_id"),
    )
    changes = panel.filter("paired")
    home, away = pl.col("home_change"), pl.col("away_change")
    reasons = {
        "decrease": (home < 0) | (away < 0),
        "both_teams": (home != 0) & (away != 0),
        "above_three": (home > 3) | (away > 3),
    }
    review = changes.filter(pl.any_horizontal(*reasons.values())).with_columns(**reasons).drop("paired")
    return {
        "compared": changes.height,
        "uncompared": frame.height - frame["game_id"].n_unique() - changes.height,
        "rows": review.height,
        "games": review["game_id"].n_unique(),
        "reasons": {key: int(review[key].sum()) for key in reasons},
        "sample": review.select(*fields, "home_change", "away_change", *reasons).head(10).to_dicts(),
        "markers": _marked_steps(changes, games),
        "temporary_dips": _score_dips(plays),
    }


def _play_scores(findings: dict, games: pl.DataFrame, sides: pl.DataFrame, plays: pl.DataFrame) -> None:
    missing = games.join(plays, on="game_id", how="anti")
    _flag(findings, "pbp.missing_game", missing)
    if not missing.is_empty() and "play_by_play_available" in missing.columns:
        available = missing["play_by_play_available"]
        findings["pbp.missing_game"]["availability"] = {
            "advertised": available.sum(),
            "unavailable": (~available).sum(),
            "unknown": available.null_count(),
        }
    _flag(findings, "pbp.unexpected_game", plays.join(games, on="game_id", how="anti"))
    _flag(
        findings,
        "pbp.invalid_play",
        plays.filter(
            pl.any_horizontal(pl.col("id", "game_play_number").fill_null(0) <= 0)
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
    scores = ["home_score", "away_score"]
    _flag(findings, "pbp.negative_score", plays.filter(pl.any_horizontal(pl.col(scores) < 0)))
    _flag(findings, "pbp.missing_score", plays.filter(pl.any_horizontal(pl.col(scores).is_null())))
    order = pl.col("game_play_number")
    # Do not break ties on file order, or let a missing ordinal pick the final score.
    end = plays.group_by("game_id").agg(
        pl.col(scores).filter(order == order.max()).first(),
        (order.min().ne(1) | order.max().ne(order.n_unique())).alias("gap"),
        (order.has_nulls() | (order.max() <= 0) | ((order == order.max()).sum() != 1)).alias("ambiguous"),
    )
    _flag(findings, "pbp.sequence_gap", end.filter("gap"))
    _flag(findings, "pbp.ambiguous_end", end.filter("ambiguous").select("game_id"))
    final = end.filter(~pl.col("ambiguous")).join(games, on="game_id", suffix="_expected")
    conflicts = final.filter(pl.any_horizontal([pl.col(k).ne_missing(pl.col(k + "_expected")) for k in scores]))
    reason = (
        pl.when(pl.any_horizontal(pl.col(scores).is_null()))
        .then(pl.lit("incomplete"))
        .when(
            (pl.col("home_score") == pl.col("away_score_expected"))
            & (pl.col("away_score") == pl.col("home_score_expected"))
        )
        .then(pl.lit("reversed"))
        .otherwise(pl.lit("mismatch"))
    )
    conflicts = conflicts.with_columns(reason=reason)
    _flag(findings, "pbp.final_score", conflicts)
    if not conflicts.is_empty():
        findings["pbp.final_score"]["reasons"] = dict(conflicts.group_by("reason").len().sort("reason").iter_rows())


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


def _score_origin(plays: pl.DataFrame) -> dict:
    """A scoreboard reconstructed from the tags cannot independently corroborate them."""
    source = "score_source"
    if source not in plays:
        return dict(status="unavailable", missing=[source])
    label = pl.col(source)
    games = (
        plays.group_by("game_id")
        .agg(
            provider=label.eq("espn").fill_null(False).sum(),
            reconstructed=label.eq("rebuilt").fill_null(False).sum(),
            unknown=(~label.is_in(["espn", "rebuilt"]).fill_null(False)).sum(),
        )
        .sort("game_id")
    )
    complete = games.filter(pl.col("unknown") == 0)
    mixed = complete.filter((pl.col("provider") > 0) & (pl.col("reconstructed") > 0))
    return dict(
        provider_games=complete.filter(pl.col("reconstructed") == 0).height,
        rebuilt_games=complete.filter(pl.col("provider") == 0).height,
        mixed_games=mixed.height,
        unknown_games=games.height - complete.height,
        review=games.filter((pl.col("provider") > 0) | (pl.col("unknown") > 0)).head(10).to_dicts(),
    )


def _credit_report(games: pl.DataFrame, data: dict[str, pl.DataFrame]) -> dict:
    return dict(
        score_origin=_score_origin(data["pbp"]),
        score_transitions=_score_transitions(data["pbp"], games),
        free_throw_trips=_throw_trips(data["pbp"]),
        shot_flags=_shot_flags(data["pbp"], data["team_box"], data["player_box"]),
        assist_credits=_assist_credits(data["pbp"], data["player_box"]),
        player_credit_totals=_player_credit_totals(data["pbp"], data["player_box"]),
        credit_identity=_credit_identity(data["pbp"], data["player_box"]),
        period_credits=_period_credits(games, data["pbp"]),
        score_credits=_score_credits(games, data["pbp"]),
    )


def _game_review(game_id: int, games: pl.DataFrame, data: dict[str, pl.DataFrame]) -> dict:
    """Refocus bounded examples without restricting any season checks."""
    if type(game_id) is not int or not 0 < game_id < 2**63:
        raise ValueError("invalid review game ID")
    match = pl.col("game_id") == game_id
    game = games.filter(match)
    if game.height != 1:
        raise ValueError("review game must identify one scheduled final")
    subset = {name: data[name].filter(match) for name in sorted(_CORE)}
    counts = {name: df.height for name, df in subset.items()}
    missing = [name for name, n in counts.items() if not n]
    return dict(
        final=game.row(0, named=True),
        rows=counts,
        missing=missing,
        credits=None if missing else _credit_report(game, subset),
    )


def _credit_review(report: dict) -> dict:
    """Expose unresolved evidence separately from the existing release checks."""
    unavailable: set[str] = set()
    review: set[str] = set()

    def check(name: str, panel: dict, fields: tuple[str, ...]) -> None:
        if panel.get("status") == "unavailable" or any(k not in panel for k in fields):
            unavailable.add(name)
        elif any(panel[k] for k in fields):
            review.add(name)

    check("score_origin", report["score_origin"], ("mixed_games", "unknown_games"))
    check("period_credits", report["period_credits"], ("excluded_games", "unverified_periods", "differences"))
    check("score_credits", report["score_credits"], ("unverified_sides", "excluded_games", "discrepancies"))
    changes = report["score_transitions"]
    check("score_transitions", changes, ("rows", "uncompared"))
    check("scoring_markers", changes["markers"], ("rows",))
    check("credit_identity", report["credit_identity"], ("rows",))
    if report["credit_identity"].get("missing"):
        unavailable.add("credit_identity")
    check("free_throw_trips", report["free_throw_trips"], ("review", "unassigned"))
    shots = report["shot_flags"]
    check("shot_flags", shots, ("rows",))
    check("consecutive", shots.get("consecutive", {}), ("pairs",))
    for key in ("teams", "players"):
        lines = shots.get(key, {})
        section = "shot_flags." + key
        check(section, lines, ("rows", "unexplained_lines", "excluded", "ambiguous_or_missing_box"))
        if (
            lines.get("missing")
            or not lines.get("matched")
            or any(v != lines["matched"] for v in lines["measured"].values())
        ):
            unavailable.add(section)
    gaps = ("over", "under", "missing", "unmatched")
    check("player_credit_totals", report["player_credit_totals"], gaps)
    assists = report["assist_credits"]
    check("assist_credits", assists.get("gaps", {}), gaps)
    if any(assists.get("reasons", {}).values()):
        review.add("assist_credits")
    return dict(required=bool(review or unavailable), review=sorted(review), unavailable=sorted(unavailable))


def audit(
    manifest: Path,
    schedule: Path,
    releases: Path,
    mirrors: Path | None = None,
    *,
    require_rosters: bool = False,
    wp_baseline: Path | None = None,
    review_game: int | None = None,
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
        box = name in ("team_box", "player_box")
        df = _read(path, ["season", *_COLUMNS[name]], year, box=box)
        data[name] = df
        if digest != _digest(path):
            raise ValueError(f"{name} changed while reading")
        checks[name] = {"rows": df.height, "sha256": digest, "path": entry["path"]}
        if box:
            checks[name]["available_counts"] = [key for key in _COUNTS if key in df]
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
    skipped_clocks = _check_play_clocks(findings, data["pbp"], plan["league"], year)
    result = dict(
        status="review" if findings else "clean",
        league=plan["league"],
        season=year,
        schedule_sha256=schedule_hash,
        finals=games.height,
        skipped_comparisons=[key for key in _COUNTS if key not in data["team_box"] or key not in data["player_box"]],
        skipped_clock_checks=skipped_clocks,
        checks=checks,
        findings=findings,
        **_credit_report(games, data),
        rosters_checked="rosters" in checks,
        mirrors_checked=mirrors is not None,
    )
    result["credit_review"] = _credit_review(result)
    if review_game is not None:
        result["game_review"] = _game_review(review_game, games, data)
    return result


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
    parser.add_argument(
        "--review-game", type=int, help="Show credit evidence for one ESPN final alongside full-season checks"
    )
    parser.add_argument(
        "--fail-on-credit-review",
        action="store_true",
        help="Return 1 for unresolved scoring evidence after the season checks pass",
    )
    args = parser.parse_args(argv)
    try:
        result = audit(
            args.manifest,
            args.schedule,
            args.releases,
            args.mirrors,
            require_rosters=args.require_rosters,
            wp_baseline=args.wp_baseline,
            review_game=args.review_game,
        )
        if args.out.suffix != ".json":
            raise ValueError("--out requires a new .json file")
        with args.out.open("x", encoding="utf8") as f:
            json.dump(result, f, indent=2, allow_nan=False)
            f.write("\n")
    except (OSError, ValueError, TypeError, pl.exceptions.PolarsError, pl.exceptions.PanicException) as exc:
        print(f"Invalid basketball readback: {exc}", file=sys.stderr)
        return 2
    print(
        json.dumps(
            {"status": result["status"], "findings": list(result["findings"]), "credit_review": result["credit_review"]}
        )
    )
    if result["status"] != "clean":
        return 2
    return int(args.fail_on_credit_review and result["credit_review"]["required"])


if __name__ == "__main__":
    raise SystemExit(main())
