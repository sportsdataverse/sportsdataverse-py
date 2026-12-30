"""The NHL map of the shared play-by-play record, on 13 real games and the league's own schedule and box scores."""

from __future__ import annotations

import gzip
import json
import re
from collections import Counter
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse._common.canon_record import GameRecord, concat_records, make_record, validate_record
from sportsdataverse._common.canon_vocab import canonical_vocab, sources
from sportsdataverse.nhl import _canon_adapt as adapter
from sportsdataverse.nhl._canon_adapt import nhl_map, nhl_record

SAVED = sorted((Path(__file__).resolve().parents[1] / "fixtures" / "nhl_canon").glob("*.json.gz"))
SHOOTOUTS = {"2012020100", "2019030016", "2026020550"}
NO_CHART = {"2026020530", "2026020550"}
SIDES = {"home": "homeTeam", "away": "awayTeam"}
IN_PLAY = pl.col("period_type") != "shootout"


@pytest.fixture(scope="module")
def games() -> dict[str, dict[str, Any]]:
    """Game id to the saved feeds."""
    return {path.name.split(".")[0]: json.loads(gzip.decompress(path.read_bytes())) for path in SAVED}


@pytest.fixture(scope="module")
def records(games) -> dict[str, GameRecord]:
    return {
        game: validate_record(make_record("hockey", nhl_record([saved["pbp"]], saved["shifts"])))
        for game, saved in games.items()
    }


@pytest.fixture(scope="module")
def record(records) -> GameRecord:
    return validate_record(concat_records(records.values()))


@pytest.fixture(scope="module")
def plays(record) -> pl.DataFrame:
    """Every event with its hockey columns and the game's home team."""
    home = record["games"].select("game_key", "home_team_key")
    return record["events"].join(record["hockey_events"].drop("game_key"), on="event_key").join(home, on="game_key")


def _fields(value: Mapping[str, Any], above: str = "") -> Iterator[str]:
    """The dotted names of a play's fields. A name in several languages is one field."""
    for name, inner in value.items():
        if isinstance(inner, dict) and name in ("details", "periodDescriptor"):
            yield from _fields(inner, f"{name}.")
        else:
            yield above + name


def test_the_saved_games():
    assert len(SAVED) == 13


def test_every_field_of_the_feed_has_a_place_or_a_reason(games):
    seen: dict[str, set[str]] = {"plays": set(), "game": set(), "roster": set(), "shifts": set()}
    for saved in games.values():
        seen["game"] |= set(saved["pbp"])
        seen["plays"] |= {name for play in saved["pbp"]["plays"] for name in _fields(play)}
        seen["roster"] |= {name for player in saved["pbp"]["rosterSpots"] for name in player}
        seen["shifts"] |= {name for row in saved["shifts"] for name in row}
    for part, names in seen.items():
        rules = nhl_map()[part]
        lost = {name for name in names if not any(re.fullmatch(rule["field"], name) for rule in rules)}
        assert names and not lost, f"{part}: {sorted(lost)} have no rule"


def test_the_places_the_map_names_exist(record):
    known = {f"{name}.{column}" for name, frame in record.tables.items() for column in frame.columns}
    places = {
        place
        for part in ("plays", "game", "roster", "shifts")
        for rule in nhl_map()[part]
        for place in re.findall(r"\b\w+\.\w+\b", rule["to"])
    }
    assert places <= known


def test_the_map_uses_only_the_vocabulary():
    mapped, families = nhl_map(), canonical_vocab("hockey")["families"]
    for value in mapped["events"].values():
        family, kind = value.split(".")
        assert kind in families[family], value
    assert set(mapped["shot_types"].values()) == set(families["shot"]["shot"]["subtypes"])
    kinds = set(mapped["penalties"].values()) | {"double_minor"}
    assert kinds == set(families["penalty"]["penalty"]["subtypes"])


def test_every_play_is_one_event_and_no_type_is_unknown(games, records):
    for game, saved in games.items():
        events = records[game]["events"]
        assert sorted(events["source_event_id"]) == sorted(str(play["eventId"]) for play in saved["pbp"]["plays"])
        assert "unknown" not in set(events["event_family"])
        typed = events.filter(pl.col("event_type").is_in(["shot", "penalty_shot", "shootout_attempt", "penalty"]))
        said = {
            str(p["eventId"]): p["details"].get("shotType") or p["details"].get("typeCode")
            for p in saved["pbp"]["plays"]
            if p.get("details")
        }
        assert all((said[i] is None) == (kind is None) for i, kind in typed["source_event_id", "event_subtype"].rows())


def test_the_final_scores_are_the_schedules(games, records):
    for game, saved in games.items():
        row = records[game]["games"].row(0, named=True)
        for side, theirs in SIDES.items():
            assert row[f"{side}_final"] == saved["schedule"][theirs]["score"], game
            assert row[f"{side}_team_key"] == f"nhl:{saved['schedule'][theirs]['id']}", game


def test_the_goals_run_to_the_final_except_for_a_shootouts_winner(records):
    for game, found in records.items():
        events, row = found["events"], found["games"].row(0, named=True)
        assert (row["decided_by"] == "so") == (game in SHOOTOUTS)
        for side in SIDES:
            before, after = events[f"{side}_score_before"], events[f"{side}_score_after"]
            assert before[0] == 0 and before[1:].to_list() == after[:-1].to_list(), game
            won = row[f"{side}_final"] == max(row["home_final"], row["away_final"])
            assert row[f"{side}_final"] - after[-1] == int(game in SHOOTOUTS and won), game


def test_the_score_after_each_goal_is_the_feeds(games, records):
    for game, saved in games.items():
        after = {
            row["source_event_id"]: (row["home_score_after"], row["away_score_after"])
            for row in records[game]["events"].iter_rows(named=True)
        }
        for play in saved["pbp"]["plays"]:
            if play["typeDescKey"] == "goal" and play["periodDescriptor"]["periodType"] != "SO":
                assert after[str(play["eventId"])] == (play["details"]["homeScore"], play["details"]["awayScore"])


def test_shots_and_goals_are_the_leagues_in_every_period(games, records):
    """In one game the league's box counts a shot on goal fewer in the second period than its plays have."""
    differ, periods = [], 0
    for game, saved in games.items():
        events, home = records[game]["events"], records[game]["games"]["home_team_key"][0]
        for outcomes, rows in (
            (["goal", "saved"], saved["shots_by_period"]),
            (["goal"], saved["linescore"]["byPeriod"]),
        ):
            for row in (r for r in rows if r["periodDescriptor"]["periodType"] != "SO"):
                number = row["periodDescriptor"]["number"]
                mine = events.filter(pl.col("period") == number, pl.col("outcome").is_in(outcomes))
                at_home = mine.filter(pl.col("team_key") == home).height
                periods += 1
                if (at_home, mine.height - at_home) != (row["home"], row["away"]):
                    differ.append((game, number, len(outcomes)))
    assert differ == [("2026020530", 2, 2)] and periods == 96


def _box(saved: Mapping[str, Any], *groups: str) -> Iterator[dict[str, Any]]:
    for side in SIDES.values():
        for group in groups:
            yield from saved["box"][side][group]


def test_the_players_of_the_plays_are_the_box_scores(games, records):
    """Goals, assists, shots, hits, blocks, giveaways, takeaways and penalty minutes of every skater."""
    differ, checked = [], 0
    for game, saved in games.items():
        kept = records[game]
        people = kept["event_participants"].drop("game_key", "team_key", "jersey", "position", "source")
        people = people.join(kept["events"], on="event_key").join(kept["hockey_events"], on="event_key")
        people = people.filter(IN_PLAY).with_columns(minutes=pl.col("penalty_minutes").fill_null(0))
        role, outcome = pl.col("role"), pl.col("outcome")
        # the box gives no blocked shot to a teammate of the shooter
        stats = {
            "goals": (role == "shooter") & (outcome == "goal"),
            "assists": role == "assist",
            "sog": (role == "shooter") & outcome.is_in(["goal", "saved"]),
            "hits": role == "hitter",
            "blockedShots": (role == "blocker") & (pl.col("reason").fill_null("") != "teammate-blocked"),
            "giveaways": role == "giveaway_by",
            "takeaways": role == "takeaway_by",
        }
        found = {
            stat: dict(people.filter(where).group_by("source_player_id").len().iter_rows())
            for stat, where in stats.items()
        }
        minutes = people.filter(role == "penalty_on").group_by("source_player_id").agg(pl.col("minutes").sum())
        found["pim"] = dict(minutes.iter_rows())
        for player in _box(saved, "forwards", "defense"):
            for stat, count in found.items():
                checked += 1
                if player[stat] != count.get(str(player["playerId"]), 0):
                    differ.append((game, stat, player["name"]["default"]))
    # the box adds the ten minutes of a match penalty, which the play's five do not have
    assert differ == [("2023020003", "pim", "B. Howden"), ("2026020530", "sog", "J. Pelletier")]
    assert checked == 13 * 36 * 8


def test_the_time_on_ice_of_the_shifts_is_the_box_scores(games, records):
    """The chart of the 2020 round robin game lacks shifts of nineteen skaters."""
    differ: Counter[str] = Counter()
    for game, saved in games.items():
        shifts = records[game]["hockey_shifts"]
        assert shifts.is_empty() == (game in NO_CHART)
        if game in NO_CHART:
            continue
        played = dict(
            shifts.group_by("player_key").agg((pl.col("end_s") - pl.col("start_s")).sum().cast(pl.Int64)).iter_rows()
        )
        for player in _box(saved, "forwards", "defense", "goalies"):
            minutes, seconds = player["toi"].split(":")
            differ[game] += int(minutes) * 60 + int(seconds) != played.get(f"nhl:{player['playerId']}", 0)
    assert {game: n for game, n in differ.items() if n} == {"2019030016": 19}


def test_the_players_on_the_ice_give_the_box_scores_plus_minus(games, records):
    """A goal counts unless its team had more skaters, extra attackers aside. A penalty shot's scorer gets one too."""
    for game, saved in games.items():
        if game in NO_CHART:
            continue
        events = records[game]["events"].join(records[game]["hockey_events"], on="event_key")
        home, plus = records[game]["games"]["home_team_key"][0], Counter[str]()
        for goal in events.filter(IN_PLAY, pl.col("outcome") == "goal").iter_rows(named=True):
            own, other = ("home", "away") if goal["team_key"] == home else ("away", "home")
            skaters = {s: goal[f"skaters_{s}"] - (goal[f"{s}_goalie_key"] is None) for s in (own, other)}
            if goal["event_type"] == "penalty_shot":
                scorer = records[game]["event_participants"].filter(
                    pl.col("event_key") == goal["event_key"], pl.col("role") == "shooter"
                )
                plus[scorer["player_key"][0]] += 1
            elif skaters[own] <= skaters[other]:
                plus.update(goal[f"on_ice_{own}"])
                plus.subtract(goal[f"on_ice_{other}"])
        for player in _box(saved, "forwards", "defense"):
            assert plus[f"nhl:{player['playerId']}"] == player["plusMinus"], (game, player["name"]["default"])


def test_the_charts_skaters_are_as_many_as_the_situation_says(plays):
    """At a shot, faceoff, hit or penalty; the round robin game, whose chart lacks shifts, is the worst at 94%."""
    known = plays.filter(
        pl.col("on_ice_source") == "shifts",
        pl.col("event_family").is_in(["shot", "faceoff", "physical", "penalty"]),
        pl.col("event_type") != "penalty_shot",
    )
    same = pl.all_horizontal(pl.col(f"on_ice_{s}").list.len() == pl.col(f"skaters_{s}") for s in SIDES)
    by_game = known.group_by("game_key").agg(same.mean().alias("same")).sort("same")
    assert by_game["game_key"][0] == "nhl:2019030016" and by_game["same"][0] > 0.93
    assert by_game["same"][1] > 0.97 and by_game.height == len(SAVED) - len(NO_CHART)


def test_the_clock_and_the_order(plays):
    ordered = plays.select((pl.col("game_s_elapsed").diff().over("game_key") >= 0).all())
    assert ordered.item() and plays["game_s_elapsed"].null_count() == 0
    assert plays.filter(IN_PLAY)["clock_s"].min() == 0.0
    regulation = plays.filter(pl.col("period_type") == "regulation")
    assert (regulation["game_s_elapsed"] + regulation["game_s_remaining"]).unique().to_list() == [3600.0]
    # the feed lists this game's opening faceoff after the first period's end
    first = plays.filter(pl.col("game_key") == "nhl:2012020100")["event_type"].head(2).to_list()
    assert first == ["period_start", "faceoff"]


def test_overtimes(record):
    games = {key[4:]: row for key, *row in record["games"].select(
        "game_key", "ot_format", "ot_period_seconds", "decided_by", "season", "is_postseason"
    ).iter_rows()}  # fmt: skip
    assert games["2012020100"] == ["4v4", 300.0, "so", 2013, False]
    assert games["2023020325"] == ["3v3", 300.0, "ot", 2024, False]
    assert games["2019030016"] == ["3v3", 300.0, "so", 2020, True]
    assert games["2022030311"] == ["5v5", 1200.0, "ot", 2023, True]
    assert games["2014030133"] == [None, None, "regulation", 2015, True]
    last = record["events"].filter(pl.col("game_key") == "nhl:2022030311", pl.col("outcome") == "goal").tail(1)
    assert last.select("period", "game_s_elapsed", "clock_s").row(0) == (7, 3600.0 + 3 * 1200 + 1187, 13.0)


def test_the_home_team_attacks_the_positive_end(plays):
    shots = plays.filter(pl.col("event_type") == "shot")
    at_home = pl.col("team_key") == pl.col("home_team_key")
    toward = shots.group_by("game_key").agg(((pl.col("x_ft") > 0) == at_home).mean().alias("toward"))
    assert toward["toward"].min() > 0.93 and shots["x_ft"].null_count() == 0
    goals = shots.filter(pl.col("outcome") == "goal", pl.col("empty_net") == False)
    assert goals["shot_distance_ft"].median() < shots["shot_distance_ft"].median()


def test_the_side_read_from_the_zones_is_the_side_the_feed_names(games):
    """The seasons before the feed names a side rest on this vote, so it is checked where it does."""
    periods = 0
    for saved in games.values():
        pbp = saved["pbp"]
        plays = adapter._plays(pbp)
        game = adapter._Game("", pbp["homeTeam"]["id"], pbp["awayTeam"]["id"], 300, {}, {})
        signs = adapter._side_signs(game, plays)
        named = {p.period: p.raw["homeTeamDefendingSide"] for p in plays if p.raw.get("homeTeamDefendingSide")}
        assert all(signs[period] == {"left": 1, "right": -1}[side] for period, side in named.items())
        periods += len(named)
    assert periods == 40


def test_the_goalie_in_the_net_faces_the_shot(record, plays):
    """The chart's goalie, where there is one, is the goalie the shot names, and an empty net has none."""
    faced = record["event_participants"].filter(pl.col("role") == "goalie").select("event_key", goalie="player_key")
    shots = plays.filter(pl.col("event_type").is_in(["shot", "penalty_shot"])).join(faced, on="event_key", how="left")
    in_net = pl.when(pl.col("team_key") == pl.col("home_team_key")).then("away_goalie_key").otherwise("home_goalie_key")
    shots = shots.with_columns(in_net=in_net)
    held = shots.drop_nulls("goalie")
    assert held.height > 1000 and (held["goalie"] == held["in_net"]).all()
    empty = shots.filter(pl.col("empty_net") == True)
    assert empty.height == 5 and empty["in_net"].null_count() == empty["goalie"].null_count() == empty.height


def test_a_goalie_no_shot_settles_is_unknown():
    """Without a chart, the goalie between two different goalies' shots is not guessed."""
    game = adapter._Game("", 1, 2, 300, {}, {})

    def shot(goalie: int | None) -> adapter._Play:
        return adapter._Play({}, {"eventOwnerTeamId": 2, "goalieInNetId": goalie}, "shot-on-goal", 1, "REG", 0)

    known = adapter._known_goalies(game, [shot(None), shot(30), shot(None), shot(30), shot(None), shot(31), shot(None)])
    assert known[1] == [30, 30, 30, 30, None, 31, 31]
    assert known[2] == [None] * 7


def test_penalty_shots_and_shootouts(plays):
    alone = plays.filter(pl.col("event_type").is_in(["penalty_shot", "shootout_attempt"]))
    found = Counter((row["event_type"], row["outcome"]) for row in alone.iter_rows(named=True))
    assert found["penalty_shot", "goal"] == 1 and found["penalty_shot", "no_goal"] == 1
    assert found["shootout_attempt", "no_goal"] == 1
    attempts = alone.filter(pl.col("event_type") == "shootout_attempt")
    assert set(attempts["game_key"].str.slice(4)) == SHOOTOUTS and attempts["points"].sum() == 0
    assert attempts["skaters_home"].null_count() == attempts["home_goalie_key"].null_count() == attempts.height
    rounds = attempts.group_by("game_key", "team_key", maintain_order=True).agg("shootout_round")["shootout_round"]
    assert all(r.to_list() == list(range(1, len(r) + 1)) for r in rounds)


def test_the_players_of_a_play_are_on_the_right_side(record, plays):
    people = record["event_participants"].join(plays.select("event_key", "reason", own="team_key"), on="event_key")
    other = {"goalie", "faceoff_loser", "hittee", "drawn_by"}
    mate = (pl.col("role") == "blocker") & (pl.col("reason") == "teammate-blocked")
    across = pl.col("role").is_in(other) | ((pl.col("role") == "blocker") & ~mate.fill_null(False))
    assert people["team_key"].null_count() == people["name_text"].null_count() == 0
    wrong = people.filter((pl.col("team_key") == pl.col("own")) == across)
    assert wrong.is_empty()
    assert people.filter(mate).height > 10


def test_timeouts_belong_to_the_team_that_called_them(games, plays):
    timeouts = plays.filter(pl.col("event_type") == "timeout")
    at_home = timeouts.with_columns(home=pl.col("team_key") == pl.col("home_team_key"))
    said = Counter(
        word
        for saved in games.values()
        for play in saved["pbp"]["plays"]
        for word in {(play.get("details") or {}).get(k) for k in ("reason", "secondaryReason")}
        if word in ("home-timeout", "visitor-timeout")
    )
    assert timeouts.height == said.total() > 5
    assert at_home["home"].sum() == said["home-timeout"]
    assert plays.filter(pl.col("event_type") == "stoppage")["team_key"].null_count() > 400


def test_penalties(plays):
    penalties = plays.filter(pl.col("event_type") == "penalty")
    assert penalties["penalty_name"].null_count() == penalties["event_subtype"].null_count() == 0
    match = penalties.filter(pl.col("event_subtype") == "match")
    assert match.select("game_key", "penalty_minutes").rows() == [("nhl:2023020003", 5.0)]
    shots = penalties.filter(pl.col("event_subtype") == "penalty_shot")
    assert set(shots["penalty_minutes"]) == {0.0} and shots["penalty_name"].str.starts_with("ps-").all()
    bench = penalties.filter(pl.col("is_bench") == True)
    assert bench.height > 0 and set(bench["event_subtype"]) == {"minor"}


def test_the_roster_has_every_player_of_the_plays(record):
    roster = record["game_roster"].select("game_key", "team_key", "player_key")
    people = record["event_participants"].join(roster, on=["game_key", "team_key", "player_key"], how="anti")
    assert people.is_empty() and roster.height == 13 * 40


def test_a_chart_without_ends_or_with_repeats(games, records):
    """Five goalies' periods end at 00:00 in one chart, and others list shifts, or parts of them, twice."""
    rows = [row for row in games["2019030016"]["shifts"] if row["typeCode"] == 517 and row["endTime"] == "00:00"]
    whole = records["2019030016"]["hockey_shifts"].filter(pl.col("start_s") == 0, pl.col("end_s") == 1200)
    assert len(rows) == 5 and {f"nhl:{row['playerId']}" for row in rows} <= set(whole["player_key"])
    for game, repeats in (("2023020042", 5), ("2023020955", 6)):
        listed = [row for row in games[game]["shifts"] if row["typeCode"] == 517]
        assert len(listed) - records[game]["hockey_shifts"].height == repeats
    for found in records.values():
        ends = found["hockey_shifts"].sort("player_key", "period", "start_s")
        before = pl.col("end_s").shift().over("player_key", "period")
        assert ends.filter(pl.col("end_s") <= before).is_empty()


def test_a_game_without_a_chart_has_no_players_on_the_ice(records):
    for game in NO_CHART:
        row = records[game]["games"].row(0, named=True)
        events = records[game]["hockey_events"]
        assert not row["has_lineups"] and events["on_ice_home"].null_count() == events.height
        assert events["home_goalie_key"].null_count() < events.height / 4


def test_the_source_has_a_bit_of_its_own():
    bits = [row["bit"] for row in sources().values()]
    assert len(bits) == len(set(bits)) and sources()["nhl"]["bit"] == 13


def test_switch_gap_is_unknown_until_the_next_goalie_is_observed(games, records):
    """NJ changed goalies at the second intermission. The chart resolves 34 plays the shots alone cannot."""
    pbp = games["2023020955"]["pbp"]
    feed = adapter._plays(pbp)
    no_chart = nhl_record([pbp])["hockey_events"]
    chart = records["2023020955"]["hockey_events"]
    first, last = [next(i for i, p in enumerate(feed) if p.raw["eventId"] == event) for event in (809, 906)]
    assert last - first == 35
    assert no_chart["away_goalie_key"][first] == "nhl:8482076"
    assert no_chart["away_goalie_key"][last] == "nhl:8481033"
    for i in range(first + 1, last):
        assert no_chart["away_goalie_key"][i] is None
        assert chart["away_goalie_key"][i] == ("nhl:8482076" if feed[i].period == 2 else "nhl:8481033")
        assert chart["home_goalie_key"][i] == no_chart["home_goalie_key"][i] == "nhl:8480843"


def test_empty_net_and_opposing_goalie_cannot_anchor_a_gap(games):
    pbp = games["2023020955"]["pbp"]
    feed = adapter._plays(pbp)
    game = adapter._Game("", 24, 1, 300, {p["playerId"]: p for p in pbp["rosterSpots"]}, {})
    shot = next(p for p in feed if p.raw["eventId"] == 809)
    empty = next(p for p in feed if p.raw["situationCode"] == "0651")
    # Fault injection on the captured plays: a stale id on a pulled-net play, then a wrong-team id.
    faceoff = next(p for p in feed if p.raw["eventId"] == 51)
    assert faceoff.kind == "faceoff"
    assert adapter._known_goalies(game, [faceoff._replace(details=shot.details)])[1] == [None]
    stale = empty._replace(details=shot.details)
    wrong = shot._replace(details={**shot.details, "goalieInNetId": 8480843})
    assert adapter._known_goalies(game, [stale, wrong])[1] == [None, None]
    assert adapter._known_goalies(game, [shot, wrong])[1] == [8482076, 8482076]


def test_shootout_cannot_supply_a_goalie_for_regulation(games):
    pbp = games["2026020550"]["pbp"]
    team, opponent = pbp["homeTeam"]["id"], pbp["awayTeam"]["id"]
    game = adapter._Game("", team, opponent, 300, {p["playerId"]: p for p in pbp["rosterSpots"]}, {})
    tail = adapter._plays(pbp)[-10:]
    assert tail[0].period_type == "OT"
    assert any(p.period_type == "SO" and p.details.get("goalieInNetId") for p in tail)
    assert adapter._known_goalies(game, tail) == {team: [None] * len(tail), opponent: [None] * len(tail)}
