"""ESPN football payloads in the shared record: read, checked against nflverse, and given back exactly.

Every payload is a capture already in this repository. Counts in the docstrings were observed on these files.
"""

from __future__ import annotations

import gzip
import json
from collections.abc import Iterator
from functools import lru_cache
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse._common.canon_adapt_espn_football import espn_football_record
from sportsdataverse._common.canon_record import GameRecord, _orphans, concat_records, record_problems
from sportsdataverse._common.canon_render_espn_summary import render_espn_summary

TESTS = Path(__file__).parents[1]
FOLDERS = ("cfb/fixtures", "nfl/fixtures")
NFL = TESTS / "nfl" / "fixtures"

Json = dict[str, Any]


def _payload(path: Path) -> Json | None:
    """The file as a football summary payload; None when it is something else."""
    raw = gzip.decompress(path.read_bytes()) if path.suffix == ".gz" else path.read_bytes()
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    is_summary = isinstance(data, dict) and isinstance(data.get("drives"), dict) and data.get("header")
    return data if is_summary else None


def _captures() -> list[Path]:
    """The first capture of every fixture folder, and every tenth of the rest (all 580 were checked when written)."""
    picked = []
    for root in FOLDERS:
        for folder in sorted({path.parent for path in (TESTS / root).rglob("*.json*")}):
            files = sorted(folder.glob("*.json*"))
            picked += files[::10]
    return picked


@lru_cache(maxsize=1)
def _games() -> list[tuple[str, Json, GameRecord]]:
    loaded = ((path, _payload(path)) for path in _captures())
    return [(path.name, data, espn_football_record(data)) for path, data in loaded if data is not None]


def _key(record: GameRecord) -> str:
    return str(record["games"]["game_key"][0])


def test_the_sample_is_wide_enough() -> None:
    games = _games()
    leagues = {record["games"]["league"][0] for _, _, record in games}
    assert leagues == {"cfb", "nfl"}
    assert len(games) >= 60


def test_every_payload_comes_back_exactly() -> None:
    """Values, their types and the order of every object's keys."""
    wrong = [name for name, data, r in _games() if json.dumps(render_espn_summary(r, _key(r))) != json.dumps(data)]
    assert wrong == []


def test_stacked_games_keep_local_row_order_and_links() -> None:
    # A short, trimmed capture can have plays but no linked tries or penalties.
    linked = next(game for game in _games() if game[2]["events"]["parent_event_key"].drop_nulls().len())
    other = next(game for game in _games() if _key(game[2]) != _key(linked[2]))
    games = [linked, other]
    stacked = concat_records([record for _, _, record in games])
    for _, payload, record in games:
        assert json.dumps(render_espn_summary(stacked, _key(record))) == json.dumps(payload)
    assert render_espn_summary(stacked, "") == {}

    events = stacked["events"]
    reference = "parent_event_key"
    assert events[reference].null_count() > 0
    assert _orphans(events, reference, events, "event_key") == 0
    parent = events[reference].drop_nulls()[0]
    remaining = events.filter(pl.col("event_key") != parent)
    children = events.filter(pl.col(reference) == parent)
    assert _orphans(events, reference, remaining, "event_key") == children.height
    assert record_problems(stacked) == []


def test_every_record_is_sound() -> None:
    assert {name: record_problems(r) for name, _, r in _games() if record_problems(r)} == {}


def _verbatim(skeleton: Any, path: tuple[str, ...] = ()) -> Iterator[tuple[str, bool]]:
    """Each scalar of a skeleton: its path, and whether it is a copy instead of a reference."""
    if isinstance(skeleton, dict) and "$canon" in skeleton:
        yield ".".join(path), False
    elif isinstance(skeleton, dict) and "$row" in skeleton:
        yield from _verbatim(skeleton["$value"], path)
    elif isinstance(skeleton, dict):
        for name, value in skeleton.items():
            yield from _verbatim(value, (*path, name))
    elif isinstance(skeleton, list):
        for value in skeleton:
            yield from _verbatim(value, path)
    elif skeleton is not None:
        yield ".".join(path), True


def test_the_plays_come_from_the_record_not_from_a_copy() -> None:
    """A payload stored whole would also come back exactly. These values must all be references.

    On the 580 captures none of them was a copy in 111,878 plays and 14,665 drives.
    """
    copied: dict[str, int] = {}
    seen: dict[str, int] = {}
    for _, _, record in _games():
        sections = record["source_payload"].filter(pl.col("section") == "drives")["json"]
        for text in sections:
            for path, copy in _verbatim(json.loads(text)["previous"] if "previous" in json.loads(text) else []):
                seen[path] = seen.get(path, 0) + 1
                copied[path] = copied.get(path, 0) + copy
    for path in (
        *("id", "team.id", "result", "yards", "offensivePlays"),
        *("plays.id", "plays.type.id", "plays.type.text", "plays.text", "plays.homeScore", "plays.awayScore"),
        *("plays.wallclock", "plays.start.team.id", "plays.end.team.id"),
    ):
        assert seen[path] > 100, path
        assert copied[path] == 0, path


@pytest.mark.parametrize(
    ("table", "column", "value", "path"),
    [
        ("text", "text", "changed", ("text",)),
        ("events", "home_score_after", 99, ("homeScore",)),
        ("events", "source_type_text", "changed", ("type", "text")),
        ("football_plays", "distance", 77, ("start", "distance")),
        ("football_plays", "yardline_100", 33, ("start", "yardsToEndzone")),
    ],
)
def test_a_change_to_the_record_shows_in_the_payload(
    table: str, column: str, value: object, path: tuple[str, ...]
) -> None:
    record = espn_football_record(_eagles())
    changed = record[table].with_columns(pl.lit(value).cast(record[table].schema[column]).alias(column))
    given = render_espn_summary(GameRecord("football", {**record.tables, table: changed}), _key(record))
    found = []
    for drive in given["drives"]["previous"]:
        for play in drive["plays"]:
            at = play
            for step in path:
                at = at.get(step, {})
            found.append(at)
    expected = {value, 100 - value} if path[-1] == "yardsToEndzone" and isinstance(value, int) else {value}
    assert sum(one in expected for one in found if not isinstance(one, dict)) > 50


def _eagles() -> Json:
    """Eagles at Buccaneers, 2024 week 4."""
    path = next(p for p in sorted(NFL.rglob("*401671740*.json*")) if _payload(p))
    data = _payload(path)
    assert data is not None
    return data


@lru_cache(maxsize=1)
def _with_nflverse() -> pl.DataFrame:
    """The plays of eight NFL games (2007 to 2024) beside nflverse's rows for them."""
    theirs = pl.read_parquet(NFL / "nflverse" / "espn_nflverse_view.parquet")
    schedule = pl.read_parquet(NFL / "nflverse" / "espn_nflverse_view_schedule.parquet")
    frames = []
    for game_id, espn in schedule.select("game_id", pl.col("espn").cast(pl.String)).iter_rows():
        data = next((d for p in sorted(NFL.rglob(f"*{espn}*.json*")) if (d := _payload(p))), None)
        assert data is not None, game_id
        record = espn_football_record(data)
        plays = record["events"].filter(pl.col("parent_event_key").is_null())
        frames.append(
            plays.join(record["football_plays"].drop("game_key"), on="event_key", how="left").with_columns(
                game_id=pl.lit(game_id),
                play_id=pl.col("event_key").str.slice(len(espn)).cast(pl.Float64),
                has_ball=pl.when(pl.col("offense_team_key") == record["games"]["home_team_key"][0])
                .then(pl.lit("home"))
                .otherwise(pl.lit("away")),
            )
        )
    theirs = theirs.with_columns(pl.col("play_id").cast(pl.Float64))
    return pl.concat(frames).join(theirs, on=["game_id", "play_id"], how="inner", suffix="_nflverse")


@pytest.mark.parametrize(
    ("ours", "theirs", "compared", "differ"),
    [
        ("down", "down_nflverse", 1121, 0),
        ("distance", "ydstogo", 1121, 0),
        ("goal_to_go", "goal_to_go_nflverse", 1121, 0),
        ("period", "qtr", 1263, 0),
        ("interception", "interception_nflverse", 1137, 0),
        ("sack", "sack_nflverse", 1137, 0),
        # a kickoff ESPN types as a penalty, so it is read from the kicking side
        ("yardline_100", "yardline_100_nflverse", 1204, 1),
        # a row whose text was cut before the penalty it names
        ("yards_gained", "yards_gained_nflverse", 873, 1),
        # a kickoff fumble ESPN calls a return touchdown
        ("touchdown", "touchdown_nflverse", 1203, 1),
        # a two-point try nflverse adds a row later
        ("home_score_after", "total_home_score", 1263, 1),
    ],
)
def test_the_plays_agree_with_nflverse(ours: str, theirs: str, compared: int, differ: int) -> None:
    both = _with_nflverse().filter(pl.col(ours).is_not_null() & pl.col(theirs).is_not_null())
    assert both.height == compared
    assert both.filter(pl.col(ours).cast(pl.Float64) != pl.col(theirs).cast(pl.Float64)).height == differ


def test_the_team_with_the_ball_agrees_with_nflverse() -> None:
    """Kickoffs included: the receiving team has the ball, as in nflverse."""
    both = _with_nflverse().filter(pl.col("offense_team_key").is_not_null() & pl.col("posteam_type").is_not_null())
    assert both.filter(pl.col("event_type") == "kickoff").height == 78
    # one penalty between a touchdown and the kickoff
    assert both.filter(pl.col("has_ball") != pl.col("posteam_type"))["event_type"].to_list() == ["penalty"]


def test_a_touchdown_and_its_try_are_two_events() -> None:
    for _, data, record in _games():
        events = record["events"]
        tries = events.filter(pl.col("link_type") == "try_after")
        scored = events.filter(pl.col("event_key").is_in(tries["parent_event_key"].implode()))
        assert scored["points"].to_list() == [6] * tries.height
        rows = [p for d in data["drives"].get("previous") or [] for p in d.get("plays") or []]
        # A try is worth what its row adds to ESPN's running score past the touchdown's six. That is more than two only where
        # the score jumps about, and the record says so (Georgia at Alabama, 2024: 7, 14, 7, 14, 0, 14, 0, then 21 at a
        # touchdown).
        total = [p["homeScore"] + p["awayScore"] for p in rows]
        added = {p["id"]: now - before for p, before, now in zip(rows, [0, *total], total, strict=False)}
        assert tries["points"].to_list() == [added[key] - 6 for key in tries["source_row_key"]]
        assert (tries["points"] <= 2).all() or record["provenance"]["conflict"].any()
        assert events["source_row_key"].n_unique() == len({p["id"] for p in rows} | set(events["source_row_key"]))


def test_points_add_up_to_the_final_score() -> None:
    """In every game whose scores ESPN keeps straight, both teams' points are their final scores."""
    checked = 0
    for name, _, record in _games():
        game = record["games"].row(0, named=True)
        if record["provenance"].is_empty() or record["provenance"]["conflict"].any():
            continue
        points = dict(record["events"].group_by("scoring_team_key").agg(pl.col("points").sum()).iter_rows())
        teams = (game["home_team_key"], game["away_team_key"])
        assert tuple(points.get(team, 0) for team in teams) == (game["home_final"], game["away_final"]), name
        checked += 1
    assert checked >= 10


def test_a_try_espn_does_not_name_is_read_from_the_points() -> None:
    """Vikings at Bears, 2014: touchdowns worth 7 with no ``pointAfterAttempt``."""
    data = next(d for p in sorted(NFL.rglob("*400554340*.json*")) if (d := _payload(p)))
    plays = [p for d in data["drives"]["previous"] for p in d["plays"]]
    assert not any((p.get("pointAfterAttempt") or {}).get("id") for p in plays)
    tries = espn_football_record(data)["events"].filter(
        pl.col("event_family") == "try", pl.col("link_type").is_not_null()
    )
    assert tries.select("event_type", "outcome", "points").rows() == [("extra_point", "good", 1)] * 4


def test_yards_mixed_with_a_penalty_are_left_out_and_flagged() -> None:
    record = espn_football_record(_eagles())
    named = record["text"].filter(pl.col("text").str.contains("PENALTY"))["row_key"]
    plays = record["football_plays"].filter(pl.col("event_key").is_in(named.implode()) & pl.col("down").is_not_null())
    assert plays.height > 0
    assert plays["yards_gained"].null_count() == plays.height
    flags = record["event_flags"].filter(pl.col("needs_text"))["event_key"]
    scrimmage = record["events"].filter(
        pl.col("event_key").is_in(named.implode()), pl.col("event_type").is_in(["rush", "pass"])
    )
    assert scrimmage.filter(~pl.col("event_key").is_in(flags.implode())).height == 0


def test_a_payload_of_another_sport_raises() -> None:
    with pytest.raises(ValueError):
        espn_football_record({"header": {"id": "1", "uid": "s:40~l:46~e:1", "competitions": [{"competitors": []}]}})


def test_a_game_without_drives_has_no_events() -> None:
    data = {name: part for name, part in _eagles().items() if name not in ("drives", "scoringPlays")}
    record = espn_football_record(data)
    assert record["events"].is_empty()
    assert record_problems(record) == []
    assert render_espn_summary(record, _key(record)) == data
