"""MLB's live feed in the shared play-by-play record, on real games and MLB's own box scores and linescores."""

from __future__ import annotations

import gzip
import json
import re
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse._common.canon_record import GameRecord, concat_records, make_record, validate_record
from sportsdataverse._common.canon_vocab import canonical_vocab, sources
from sportsdataverse.mlb._canon_adapt import mlb_map, mlb_record

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
SAVED = sorted((FIXTURES / "mlb_canon").glob("*.json.gz"))
WHOLE = {"155817", "632728", "661524", "718310", "745282", "746942", "750690"}
MILB = ("815177", "785566", "26193")
PLACEHOLDERS = "155817"
HITS = ["single", "double", "triple", "home_run"]
#: Game, pitcher, figure, the record's and the box score's, where two pitchers shared a plate appearance.
SHARED_AT_BATS = [
    ("632728", 570666, "baseOnBalls", 1, 0),
    ("632728", 570666, "battersFaced", 4, 3),
    ("632728", 570666, "numberOfPitches", 21, 16),
    ("632728", 622088, "baseOnBalls", 0, 1),
    ("632728", 622088, "battersFaced", 0, 1),
    ("632728", 622088, "numberOfPitches", 0, 5),
    ("746942", 601713, "numberOfPitches", 94, 93),
    ("746942", 676710, "numberOfPitches", 22, 23),
]
SIDES = {"away": "top", "home": "bottom"}


def _read(path: Path) -> Any:
    data = path.read_bytes()
    return json.loads(gzip.decompress(data) if path.suffix == ".gz" else data)


def _record(payload: dict[str, Any]) -> GameRecord:
    return validate_record(make_record("baseball", mlb_record([payload])))


@pytest.fixture(scope="module")
def games() -> dict[str, dict[str, Any]]:
    """Game id to its live feed. Game 745282 is put together from the three smaller payloads of the feed's parts."""
    parts = {
        name: _read(FIXTURES / "mlb_api" / f"{file}_745282.json")
        for name, file in (("plays", "play_by_play"), ("linescore", "linescore"), ("boxscore", "boxscore"))
    }
    return {path.name.split(".")[0]: _read(path) for path in SAVED} | {"745282": {"gamePk": 745282, "liveData": parts}}


@pytest.fixture(scope="module")
def records(games) -> dict[str, GameRecord]:
    return {game: _record(payload) for game, payload in games.items()}


@pytest.fixture(scope="module")
def record(records) -> GameRecord:
    return validate_record(concat_records(records.values()))


def _plays(found: GameRecord) -> pl.DataFrame:
    return found["events"].join(found["baseball_plays"].drop("game_key"), on="event_key")


def _at_bats(payload: dict[str, Any]) -> list[dict[str, Any]]:
    return payload["liveData"]["plays"]["allPlays"]


def _paths(value: Any, above: str = "") -> Iterator[str]:
    """The dotted names of the values in a payload. The rows of a list share their names."""
    if isinstance(value, dict):
        for name, inner in value.items():
            yield from _paths(inner, f"{above}.{name}" if above else name)
    elif isinstance(value, list):
        for inner in value:
            yield from _paths(inner, above)
    else:
        yield above


def _batting(plays: pl.DataFrame) -> dict[str, int]:
    """A batting line, in MLB's names."""
    kinds = Counter(plays["event_type"])
    return {
        "plateAppearances": plays.filter(pl.col("is_pa")).height,
        "atBats": plays.filter(pl.col("is_ab")).height,
        "runs": plays["points"].sum(),
        "hits": sum(kinds[hit] for hit in HITS),
        "doubles": kinds["double"],
        "triples": kinds["triple"],
        "homeRuns": kinds["home_run"],
        "rbi": plays["rbi"].sum(),
        "baseOnBalls": kinds["walk"] + kinds["intent_walk"],
        "strikeOuts": sum(count for kind, count in kinds.items() if kind.startswith("strikeout")),
        "hitByPitch": kinds["hit_by_pitch"],
        "sacBunts": kinds["sac_bunt"] + kinds["sac_bunt_double_play"],
        "sacFlies": kinds["sac_fly"] + kinds["sac_fly_double_play"],
    }


def test_the_saved_games(games):
    assert set(games) == WHOLE


def test_every_field_of_the_feed_has_a_place_or_a_reason(games):
    plays, around = set(), set()
    for payload in games.values():
        plays |= set(_paths(_at_bats(payload)))
        data = payload.get("gameData", {})
        whole = [name for name in ("teams", "venue") if name in data]
        around |= {"gamePk", *(f"gameData.{name}" for name in whole), *(f"liveData.{n}" for n in payload["liveData"])}
        around |= {f"gameData.{name}" for name in _paths({k: v for k, v in data.items() if k not in whole})}
    for part, names in (("plays", plays), ("game", around)):
        lost = {name for name in names if not any(re.fullmatch(rule["field"], name) for rule in mlb_map()[part])}
        assert names and not lost, f"{part}: {sorted(lost)} have no rule"


def test_the_places_the_map_names_exist(record):
    known = {f"{name}.{column}" for name, frame in record.tables.items() for column in frame.columns}
    places = {
        place
        for part in ("plays", "game")
        for rule in mlb_map()[part]
        for place in re.findall(r"\b[a-z_]+\.[a-z_]+\b", rule["to"])
    }
    assert places and places <= known


def test_the_map_uses_only_the_vocabulary():
    mapped, families = mlb_map(), canonical_vocab("baseball")["families"]
    for family, kinds in mapped["event_types"].items():
        assert set(kinds) <= set(families[family]), family
    every = {kind for kinds in mapped["event_types"].values() for kind in kinds}
    assert {kind for part in ("no_at_bat", "not_in_play", "play_unknown") for kind in mapped[part]} <= every
    assert set(mapped["renamed"].values()) <= every
    assert sources()["mlb"]["sports"] == ["baseball"]


def test_no_play_or_pitch_is_unknown(record):
    assert "unknown" not in set(record["events"]["event_family"])
    assert "unknown" not in set(record["baseball_pitches"]["result"])


def test_every_plate_appearance_is_one_event(games, records):
    for game, payload in games.items():
        ids = records[game]["events"]["source_event_id"]
        mine = ids.filter(~ids.str.contains(":"))
        assert mine.to_list() == [str(at_bat["about"]["atBatIndex"]) for at_bat in _at_bats(payload)], game


def test_the_bases_the_outs_and_the_score_are_the_feeds(games, records):
    """They are counted from the runners. The feed says what they are after each plate appearance."""
    compared = Counter()
    for game, payload in games.items():
        rows = {row["source_event_id"]: row for row in _plays(records[game]).iter_rows(named=True)}
        for at_bat in _at_bats(payload):
            row = rows[str(at_bat["about"]["atBatIndex"])]
            assert row["outs_after"] == at_bat["count"]["outs"], row["event_key"]
            score = (at_bat["result"]["awayScore"], at_bat["result"]["homeScore"])
            assert (row["away_score_after"], row["home_score_after"]) == score, row["event_key"]
            compared["plate appearances"] += 1
            if row["outs_after"] < 3:
                on = [at_bat["matchup"].get(f"postOn{base}") for base in ("First", "Second", "Third")]
                keys = [None if runner is None else f"mlb:{runner['id']}" for runner in on]
                assert [row["b1_after"], row["b2_after"], row["b3_after"]] == keys, row["event_key"]
                compared["bases"] += 1
    assert compared == {"plate appearances": 537, "bases": 408}


def test_the_batting_lines_are_the_box_scores(games, records):
    """Every team's and every batter's."""
    checked = 0
    for game, payload in games.items():
        found, box = records[game], payload["liveData"]["boxscore"]["teams"]
        plays = _plays(found)
        batters = found["event_participants"].filter(pl.col("role") == "batter").select("event_key", "player_key")
        for side, half in SIDES.items():
            mine = plays.filter(pl.col("half") == half).join(batters, on="event_key")
            lines = [(mine, box[side]["teamStats"]["batting"], _batting(mine))]
            for player in box[side]["players"].values():
                his = mine.filter(pl.col("player_key") == f"mlb:{player['person']['id']}")
                counted = _batting(his)
                del counted["runs"]  # those he drove in or was at bat for, not his own
                lines.append((his, player["stats"]["batting"], counted))
            for _, theirs, counted in lines:
                kept = {name: value for name, value in counted.items() if name in theirs}
                assert kept == {name: theirs[name] for name in kept}, (game, side)
                checked += len(kept)
    assert checked == 2234


def test_the_pitching_lines_are_the_box_scores(games, records):
    """Runs by the pitcher responsible, earned ones, outs, batters and pitches of every pitcher.

    The event has the pitcher who finished the plate appearance. In game 632728 one came in during a walk, which is
    charged to the pitcher before him. In game 746942 a plate appearance began in June and ended in August.
    """
    differ, checked = [], 0
    for game, payload in games.items():
        found, box = records[game], payload["liveData"]["boxscore"]["teams"]
        thrown = found["baseball_pitches"].filter(pl.col("is_pitch")).group_by("event_key").len("thrown")
        pitchers = found["event_participants"].filter(pl.col("role") == "pitcher").select("event_key", "player_key")
        plays = _plays(found).join(thrown, on="event_key", how="left").join(pitchers, on="event_key")
        runs = found["baseball_runner_movements"].filter(pl.col("is_scoring"))
        for side, half in (("home", "top"), ("away", "bottom")):
            for player in box[side]["players"].values():
                theirs, key = player["stats"]["pitching"], f"mlb:{player['person']['id']}"
                his = plays.filter(pl.col("half") == half, pl.col("player_key") == key)
                line = _batting(his)
                counted = {name: line[name] for name in ("hits", "homeRuns", "baseOnBalls", "strikeOuts")}
                counted["battersFaced"] = line["plateAppearances"]
                counted["outs"] = (his["outs_after"] - his["outs_before"]).sum()
                charged = runs.filter(pl.col("responsible_pitcher_key") == key)
                counted |= {"runs": charged.height, "earnedRuns": charged.filter(pl.col("earned")).height}
                if game != PLACEHOLDERS:
                    counted["numberOfPitches"] = his["thrown"].sum()
                for name, value in counted.items():
                    if name in theirs:
                        checked += 1
                        if value != theirs[name]:
                            differ.append((game, player["person"]["id"], name, value, theirs[name]))
    assert (sorted(differ), checked) == (SHARED_AT_BATS, 519)


def test_the_team_totals_of_pitches_and_fielding_are_the_box_scores(games, records):
    for game, payload in games.items():
        found, box = records[game], payload["liveData"]["boxscore"]["teams"]
        halves = found["events"].select("event_key", "half")
        pitches = found["baseball_pitches"].join(halves, on="event_key").filter(pl.col("is_pitch"))
        people = found["event_participants"].join(halves, on="event_key")
        for side, half in (("home", "top"), ("away", "bottom")):
            stats = box[side]["teamStats"]
            if game != PLACEHOLDERS:
                assert pitches.filter(pl.col("half") == half).height == stats["pitching"]["numberOfPitches"], game
            for role, name in (("putout", "putOuts"), ("assist", "assists"), ("error", "errors")):
                mine = people.filter(pl.col("half") == half, pl.col("role") == role)["count"].sum()
                assert mine == stats["fielding"][name], (game, side, name)


def test_a_dropped_foul_is_an_error_of_its_plate_appearance(records):
    found = records["661524"]["event_participants"].filter(pl.col("role") == "error", pl.col("position").is_null())
    assert found.select("event_key", "player_key", "count").rows() == [("mlb:661524:41", "mlb:547989", 1)]


def test_steals_are_the_box_scores(games, records):
    made = Counter()
    for game, payload in games.items():
        found, box = records[game], payload["liveData"]["boxscore"]["teams"]
        moved = found["baseball_runner_movements"].join(found["events"].select("event_key", "half"), on="event_key")
        for side, half in SIDES.items():
            reasons = Counter(moved.filter(pl.col("half") == half)["movement_reason"])
            stolen = sum(count for reason, count in reasons.items() if reason.startswith("stolen_base"))
            caught = sum(count for reason, count in reasons.items() if "caught_stealing" in reason)
            theirs = box[side]["teamStats"]["batting"]
            assert (stolen, caught) == (theirs["stolenBases"], theirs["caughtStealing"]), (game, side)
            made += Counter(stolen=stolen, caught=caught)
    assert made == {"stolen": 7, "caught": 4}


def test_every_half_inning_is_the_linescores(games, records):
    """Runs, hits and runners left on base. Left on is who batted or was placed and neither scored nor was out."""
    checked = 0
    for game, payload in games.items():
        found = records[game]
        plays, scheduled = _plays(found), payload["liveData"]["linescore"]["scheduledInnings"]
        rule = found["games"]["extra_inning_rule"][0]
        for inning in payload["liveData"]["linescore"]["innings"]:
            for side, half in SIDES.items():
                mine = plays.filter(pl.col("period") == inning["num"], pl.col("half") == half)
                turn = found["possessions"].filter(pl.col("possession_key") == f"mlb:{game}:{inning['num']}:{half}")
                if "runs" not in inning[side]:
                    assert mine.height == turn.height == 0
                    continue
                line = _batting(mine)
                placed = int(rule == "runner_on_2b" and inning["num"] > scheduled)
                left = line["plateAppearances"] + placed - line["runs"] - mine["outs_after"][-1]
                theirs = inning[side]
                assert (line["runs"], line["hits"], left) == (theirs["runs"], theirs["hits"], theirs["leftOnBase"])
                assert turn["points"].to_list() == [theirs["runs"]] and turn["n_events"].to_list() == [mine.height]
                checked += 1
    assert checked == 129


def test_a_half_inning_ends_on_three_outs_or_with_the_game(records):
    for game, found in records.items():
        ends = found["possessions"]["end_type"].to_list()
        assert set(ends[:-1]) == {"three_outs"} and ends[-1] in ("three_outs", "end_of_game"), game


def test_the_finals_are_the_linescores(games, records):
    for game, payload in games.items():
        row, teams = records[game]["games"].row(0, named=True), payload["liveData"]["linescore"]["teams"]
        assert (row["away_final"], row["home_final"]) == (teams["away"]["runs"], teams["home"]["runs"]), game


def test_the_game_rows(records):
    rows = {game: found["games"].row(0, named=True) for game, found in records.items()}
    assert {game: row["league"] for game, row in rows.items() if row["league"] != "mlb"} == {
        "745282": None,  # its parts do not say
        "750690": "milb",
    }
    extra = rows["718310"]
    assert (extra["scheduled_innings"], extra["extra_inning_rule"]) == (9, "runner_on_2b")
    # the time of a resumed game is that of the day it began, and the feed's own words for it are the later day's
    resumed = rows["746942"]
    assert (str(resumed["game_date"]), str(resumed["resumed_date"])) == ("2024-06-26", "2024-08-26")
    assert resumed["start_time_utc"].isoformat() == "2024-06-26T23:10:00+00:00"
    assert (resumed["start_time_local"], resumed["day_night"]) == (None, None)
    old = rows[PLACEHOLDERS]
    assert (old["doubleheader_game"], old["day_night"], old["start_time_utc"], old["sky"]) == (2, "day", None, None)


def test_one_player_in_both_box_scores_keeps_each_teams_place(records):
    """Danny Jansen batted for Toronto on the first day of the game and played for Boston on the last."""
    plays = _plays(records["746942"])
    slots = plays.filter(pl.col("is_pa")).group_by("half").agg(pl.col("batting_order_slot").head(9))
    assert {half: found for half, found in slots.iter_rows()} == {half: list(range(1, 10)) for half in SIDES.values()}


def test_a_feed_of_placeholders_has_no_pitches(record):
    old = pl.col("game_key") == f"mlb:{PLACEHOLDERS}"
    counts = record["baseball_plays"].filter(old)
    assert record["baseball_pitches"].filter(old).is_empty()
    assert counts["balls"].null_count() == counts["strikes"].null_count() == counts.height > 0
    assert record["events"].filter(old)["source_row_key"].null_count() == counts.height


def test_the_count_is_the_one_before_the_last_pitch(record):
    rows = record["baseball_plays"].join(record["events"].select("event_key", "event_type"), on="event_key")
    rows = rows.filter(pl.col("balls").is_not_null())
    assert rows["balls"].max() == 3 and rows["strikes"].max() == 2
    assert set(rows.filter(pl.col("event_type") == "strikeout")["strikes"]) == {2}
    assert set(rows.filter(pl.col("event_type") == "walk")["balls"]) == {3}


def test_a_strikeout_whose_batter_is_safe(records):
    """The third strike got away: he is on first, and the strikeout has no out."""
    found = records["718310"]
    play = _plays(found).filter(pl.col("outcome") == "safe").row(0, named=True)
    moved = found["baseball_runner_movements"].filter(pl.col("event_key") == play["event_key"])
    batter = moved.filter(pl.col("start_base") == 0).row(0, named=True)
    assert play["event_type"] == "strikeout" and play["outs_after"] == play["outs_before"]
    assert (batter["end_base"], batter["is_out"], play["b1_after"]) == (1, False, batter["runner_key"])


@pytest.mark.parametrize("game", MILB)
def test_a_feed_cut_down_to_its_results(game):
    """These have no pitches, counts or starting bases: those are null, and the batting totals still agree."""
    payload = _read(FIXTURES / "mlb_release" / f"milb_{game}.json.gz")["mlb"]
    found = _record(payload)
    plays = _plays(found)
    for side, half in SIDES.items():
        theirs = payload["liveData"]["boxscore"]["teams"][side]["teamStats"]["batting"]
        counted = _batting(plays.filter(pl.col("half") == half))
        shared = set(counted) & set(theirs)
        assert {"plateAppearances", "atBats", "runs", "hits"} <= shared
        assert {name: counted[name] for name in shared} == {name: theirs[name] for name in shared}
    empty = ["b1_before", "b1_after", "b2_after", "b3_after", "balls", "strikes", "bat_side"]
    assert found["baseball_pitches"].is_empty() and plays.select(empty).null_count().row(0) == (plays.height,) * 7


def test_a_plate_appearance_still_going_on_is_no_event(games):
    payload = json.loads(json.dumps(games["718310"]))
    at_bats = _at_bats(payload)
    whole = _record(payload)["events"].height
    at_bats[-1]["about"]["isComplete"] = False
    at_bats[-1]["runners"] = []
    assert _record(payload)["events"].height == whole - 1


def test_a_half_inning_still_going_on_has_no_end(games):
    """The first 30 at-bats of a real game, as the feed stood in the bottom of the 4th with two outs."""
    payload = json.loads(json.dumps(games["718310"]))
    payload["liveData"]["plays"]["allPlays"] = _at_bats(payload)[:30]
    whole = _record(payload)["possessions"]["end_type"].to_list()
    payload["gameData"]["status"]["codedGameState"] = "I"
    found = _record(payload)
    assert found["games"]["status"].item() == "in_progress"
    assert (
        found["possessions"]["end_type"].to_list() == [*whole[:-1], None] == ["three_outs"] * (len(whole) - 1) + [None]
    )


def test_a_type_the_map_does_not_have_is_unknown(games):
    payload = json.loads(json.dumps(games["750690"]))
    at_bat = _at_bats(payload)[0]
    at_bat["result"]["eventType"] = "a_new_type"
    row = _plays(_record(payload)).row(0, named=True)
    assert (row["event_family"], row["event_type"], row["source_type_id"]) == ("unknown", "unknown", "a_new_type")
    assert (row["is_pa"], row["is_ab"], row["in_play"]) == (None, None, None)


def test_a_payload_without_its_game_is_refused():
    with pytest.raises(ValueError, match="gamePk"):
        mlb_record([{"liveData": {"plays": {"allPlays": []}}}])


def test_no_games_give_empty_tables():
    assert mlb_record([]) == {}
