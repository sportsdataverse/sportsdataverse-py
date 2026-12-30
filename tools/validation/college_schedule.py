"""Explain NCAA college basketball coverage gaps without creating or excusing a game link."""

from __future__ import annotations

import datetime as dt
from collections import defaultdict
from pathlib import Path

import polars as pl

from tools.validation.raw_repo import RawRepo, id_text


def _id(value: object) -> str:
    key = id_text(value)
    if not key or not key.isascii() or not key.isdecimal() or key.startswith("0"):
        raise ValueError("invalid school id")
    return key


def _pairs(frame: pl.DataFrame, column: str) -> dict[str, str]:
    """Require a one-to-one mapping within this season before interpreting an absent school."""
    result: dict[str, str] = {}
    reverse: dict[str, str] = {}
    for espn, ncaa in frame.select("espn_team_id", column).iter_rows():
        key, value = _id(espn), _id(ncaa)
        if result.setdefault(key, value) != value or reverse.setdefault(value, key) != key:
            raise ValueError("conflicting school ids")
    return result


def _claims(frame: pl.DataFrame, column: str, expected: dict[str, str]) -> dict[str, str]:
    """A misassigned NCAA key disputes both schools, without hiding unrelated gaps."""
    reverse = {ncaa: espn for espn, ncaa in expected.items()}
    status: dict[str, str] = {}
    for espn, ncaa in frame.select("espn_team_id", column).iter_rows():
        team, school = id_text(espn), id_text(ncaa)
        if team and school and expected.get(team) == school:
            status.setdefault(team, "matched")
        else:
            if team is not None and team in expected:
                status[team] = "conflict"
            if school is not None and school in reverse:
                status[reverse[school]] = "conflict"
    return status


def _calendar(schedule: pl.DataFrame) -> dict[tuple[str, str, dt.date | None], list[dict]]:
    rows: dict[tuple[str, str, dt.date | None], list[dict]] = defaultdict(list)
    fields = ["team_id", "opponent_id", "game_date", "detail", "contest_id", "home_score", "away_score"]
    extra = ("team", "opponent", "home", "away", "opponent_espn_team_id", "is_neutral", "attendance")
    fields.extend(name for name in extra if name in schedule.columns)
    for row in schedule.select(fields).iter_rows(named=True):
        team, opponent = id_text(row["team_id"]), id_text(row["opponent_id"])
        if not team or not opponent:
            continue
        try:
            day = dt.datetime.strptime(str(row["game_date"]).split(" ", 1)[0], "%m/%d/%Y").date()
        except ValueError:
            day = None
        rows[team, opponent, day].append(row)
    return rows


def _dispute(home: list[dict], away: list[dict], a: str, b: str) -> str | None:
    """An ESPN final can only be annotated with two consistent NCAA cancellation rows."""
    if not home or not away:
        return "missing_side"
    if len(home) != 1 or len(away) != 1:
        return "repeated_side"
    names = (home[0].get("team"), away[0].get("team"))
    if not all(isinstance(name, str) and name.strip() for name in names) or names[0] == names[1]:
        return "team_labels"
    for row, opponent, label in ((home[0], b, names[1]), (away[0], a, names[0])):
        if id_text(row.get("opponent_espn_team_id")) != opponent:
            return "opponent_id"
        if row.get("opponent") != label or (row.get("home"), row.get("away")) != names:
            return "team_labels"
        if row["detail"] not in ("Canceled", "Cancelled"):
            return "status"
        if any(row[key] is not None for key in ("contest_id", "home_score", "away_score")):
            return "contest_or_score"
    return None


def _corroborate(home: dict, away: dict, listings: dict[str, list[dict]], season: int) -> str | None:
    """Only add cancellation context when both calendar entries agree with school records."""
    for row in (home, away):
        records = listings.get(_id(row["team_id"]), [])
        if len(records) != 1:
            return "school_listing_count"
        listing = records[0]
        if listing.get("team") != row["team"]:
            return "school_listing_name"
        if "season_ncaa" in listing and listing["season_ncaa"] != f"{season - 1}-{season % 100:02}":
            return "school_listing_season"
        if "is_neutral" in row and type(row["is_neutral"]) is not bool:
            return "venue_conflict"
        if row.get("attendance") not in (None, 0, "0") or isinstance(row.get("attendance"), bool):
            return "attendance_recorded"
    return "venue_conflict" if home.get("is_neutral") != away.get("is_neutral") else None


def _dependencies(missing: dict[str, list[str]], blocked: dict[str, set[str]]) -> dict:
    """Report prerequisites for investigation, without assuming any restored game link."""
    by_game: dict[str, list[str]] = defaultdict(list)
    for team, games in missing.items():
        for game in set(games):
            by_game[game].append(team)
    single: dict[str, list[str]] = defaultdict(list)
    paired: dict[str, list[str]] = defaultdict(list)
    other = {}
    for game, teams in sorted(by_game.items()):
        if game in blocked:
            other[game] = {"missing": sorted(teams), "unresolved": sorted(blocked[game])}
        elif len(teams) == 1:
            single[teams[0]].append(game)
        else:
            paired[",".join(sorted(teams))].append(game)
    return {"one_school": dict(single), "school_pairs": dict(paired), "other_blockers": other}


def _evidence(league: str, season: int, lost: pl.DataFrame, teams: pl.DataFrame, schedule: pl.DataFrame) -> dict:
    for frame in (teams, schedule):
        if set(frame["season"].cast(pl.String)) != {str(season)} or set(frame["league"]) != {league}:
            raise ValueError("wrong or missing season evidence")
    csv = Path(__file__).parents[2] / "sportsdataverse" / league / "data" / f"ncaa_espn_team_crosswalk_{league}.csv"
    schools = pl.read_csv(csv, infer_schema=False).filter(pl.col("season") == f"{season - 1}-{season % 100:02}")
    expected = _pairs(schools, "ncaa_team_id")
    if schools.is_empty():
        raise ValueError("no bundled season crosswalk")
    listed = _claims(teams, "ncaa_team_id", expected)
    scheduled = _claims(schedule, "team_id", expected)
    calendar = _calendar(schedule)
    listings: dict[str, list[dict]] = defaultdict(list)
    for row in teams.iter_rows(named=True):
        if school := id_text(row["ncaa_team_id"]):
            listings[school].append(row)
    missing: dict[str, list[str]] = defaultdict(list)
    conflicts, unknown, cancellations, bad_games = set(), set(), [], []
    blocked: dict[str, set[str]] = defaultdict(set)
    sources = {}
    disputed = {}
    candidates: dict[tuple[str, str, dt.date], list[str]] = defaultdict(list)
    for game, date, home, away in lost.select("espn_game_id", "date", "home_id", "away_id").iter_rows():
        try:
            a, b = _id(home), _id(away)
        except ValueError:
            bad_games.append(game)
            continue
        if a == b:
            bad_games.append(game)
            continue
        for team in (a, b):
            if team not in expected:
                unknown.add(team)
                blocked[game].add(team)
                continue
            pair = (listed.get(team, "absent"), scheduled.get(team, "absent"))
            if pair == ("absent", "absent"):
                missing[team].append(game)
            elif pair != ("matched", "matched"):
                conflicts.add(team)
                blocked[game].add(team)
                sources[team] = {"teams": pair[0], "schedules": pair[1]}
        if a not in expected or b not in expected:
            continue
        home_rows = calendar.get((expected[a], expected[b], date), [])
        away_rows = calendar.get((expected[b], expected[a], date), [])
        if any(row["detail"] in ("Canceled", "Cancelled") for row in home_rows + away_rows):
            candidates[(min(a, b), max(a, b), date)].append(game)
            undated = (expected[a], expected[b], None) in calendar or (expected[b], expected[a], None) in calendar
            reason = "invalid_date" if undated else _dispute(home_rows, away_rows, a, b)
            if not reason and not {a, b} & conflicts:
                reason = _corroborate(home_rows[0], away_rows[0], listings, season)
            if reason or {a, b} & conflicts:
                disputed[game] = reason or "school_conflict"
    for games in candidates.values():
        if len(games) > 1:
            disputed.update(dict.fromkeys(games, "multiple_finals"))
        elif games[0] not in disputed:
            cancellations.append(games[0])
    return {
        "missing_schools": [
            {"espn": team, "ncaa": expected[team], "games": sorted(games)} for team, games in sorted(missing.items())
        ],
        "school_dependencies": _dependencies(missing, blocked),
        "affected_games": len({game for games in missing.values() for game in games}),
        "school_sources": dict(sorted(sources.items())),
        "disputed_cancellations": dict(sorted(disputed.items())),
        "inconsistent_schools": sorted(conflicts),
        "outside_crosswalk": sorted(unknown),
        "invalid_matchups": sorted(bad_games),
        "canceled_by_both": sorted(cancellations),
    }


def school_scope(repo: RawRepo, league: str, season: int, lost: pl.DataFrame) -> dict:
    """Identify holes in the NCAA season inputs, retaining every missed ESPN final in the finding."""
    if league not in ("mbb", "wbb"):
        return {}
    if not {"home_id", "away_id"} <= set(lost.columns):
        return {"school_evidence": "no matchup ids"}
    paths = [f"{league}/{family}/parquet/{season}.parquet" for family in ("teams", "schedules")]
    try:
        repo.materialize(paths)
        teams, schedule = (pl.read_parquet(repo.root / path) for path in paths)
        return {"school_evidence": _evidence(league, season, lost, teams, schedule)}
    except (
        OSError,
        RuntimeError,
        ValueError,
        TypeError,
        pl.exceptions.PolarsError,
        pl.exceptions.PanicException,
    ) as exc:
        # These optional inputs must never erase the primary missing-game alert.
        return {"school_evidence": f"unavailable ({type(exc).__name__})"}
