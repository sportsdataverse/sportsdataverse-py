"""The HockeyTech map of the shared play-by-play record, on 78 real games of five leagues and their published boxes."""

from __future__ import annotations

import gzip
import json
import re
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse._common.canon_record import GameRecord, concat_records, make_record, validate_record
from sportsdataverse._common.canon_vocab import canonical_vocab, sources
from sportsdataverse.hockeytech import LEAGUES, enrich_pbp
from sportsdataverse.hockeytech import _canon_adapt as adapter
from sportsdataverse.hockeytech._canon_adapt import hockeytech_map, hockeytech_record
from sportsdataverse.hockeytech._parsers import parse_pbp, parse_shifts

from tests.hockeytech.shot_panels import PANELS, ROOT, check_inventory, game_key

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "hockeytech"
SAVED = sorted(ROOT.rglob("*.json.gz"))
SIDES = ("home", "away")
THEIRS = {"home": "home", "away": "visitor"}


def _json(name: str) -> Any:
    return json.loads((FIX / name).read_text(encoding="utf-8"))


def test_shot_game_inventory():
    check_inventory(SAVED)


@pytest.mark.parametrize("name", PANELS)
def test_each_panel_detects_a_missing_capture(name):
    omitted = PANELS[name][0]
    with pytest.raises(ValueError, match=re.escape(f"{name} missing {omitted.name}")):
        check_inventory(path for path in SAVED if path != omitted)


def test_duplicate_game_is_rejected_across_windows():
    path = PANELS["original"][0]
    with pytest.raises(ValueError, match=f"Duplicate {game_key(path)}"):
        check_inventory([*SAVED, PANELS["december"][0].parent / path.name])


@pytest.fixture(scope="module")
def frames() -> dict[str, tuple[pl.DataFrame, dict[str, Any]]]:
    """Game key to what ``{league}_pbp`` gives for the game, and the league's own box."""
    out = {}
    for path in SAVED:
        key = game_key(path)
        _, league, number = key.split(":")
        saved = json.loads(gzip.decompress(path.read_bytes()))
        plays = parse_pbp(saved["pbp"], pbp_style=LEAGUES[league].pbp_style, game_id=int(number))
        summary = {"GC": {"Gamesummary": saved["summary"]}}
        pbp = enrich_pbp(plays, league, int(number), meta_payload=summary, shifts_payload={})
        out[key] = (pbp, saved["box"])
    assert len(out) == len(SAVED), "A capture duplicated a league and game ID"
    return out


@pytest.fixture(scope="module")
def records(frames) -> dict[str, GameRecord]:
    return {
        key: validate_record(make_record("hockey", hockeytech_record(pbp, key.split(":")[1])))
        for key, (pbp, _) in frames.items()
    }


@pytest.fixture(scope="module")
def record(records) -> GameRecord:
    return validate_record(concat_records(records.values()))


@pytest.fixture(scope="module", params=tuple(PANELS))
def panel(request, records):
    """Reconcile each window independently."""
    keys = [game_key(path) for path in PANELS[request.param]]
    assert len(keys) == (37 if request.param == "original" else 20)
    return request.param, validate_record(concat_records([records[key] for key in keys]))


@pytest.fixture(scope="module")
def pwhl_frames() -> tuple[pl.DataFrame, pl.DataFrame]:
    """One PWHL game: its plays, with the chart's skaters, and its shifts."""
    chart = _json("pwhl_gameshifts_42.json")
    plays = parse_pbp(_json("pwhl_pbp_42.json"), pbp_style="hockeytech_a", game_id=42)
    pbp = enrich_pbp(plays, "pwhl", 42, meta_payload=_json("pwhl_game_summary_42.json"), shifts_payload=chart)
    return pbp, parse_shifts(chart, game_id=42)


@pytest.fixture(scope="module")
def pwhl(pwhl_frames) -> GameRecord:
    pbp, shifts = pwhl_frames
    return validate_record(make_record("hockey", hockeytech_record(pbp, "pwhl", shifts)))


def test_every_source_column_has_a_place_or_a_reason(frames, pwhl_frames):
    mapped = hockeytech_map()
    seen = {"pbp": {c for pbp, _ in frames.values() for c in pbp.columns}, "shifts": set(pwhl_frames[1].columns)}
    seen["pbp"] |= set(pwhl_frames[0].columns)
    for name, columns in seen.items():
        rules = mapped[name]
        lost = {c for c in columns if not any(re.fullmatch(rule["column"], c) for rule in rules)}
        assert not lost, f"{name}: {sorted(lost)} have no rule"
        assert all(rule["to"] for rule in rules)


def test_the_places_the_map_names_exist(record):
    places = {
        p
        for name in ("pbp", "shifts")
        for rule in hockeytech_map()[name]
        for p in re.findall(r"\b\w+\.\w+\b", rule["to"])
    }
    known = {f"{name}.{column}" for name, frame in record.tables.items() for column in frame.columns}
    assert places <= known


def test_the_map_uses_only_the_vocabulary():
    mapped, families = hockeytech_map(), canonical_vocab("hockey")["families"]
    for value in mapped["events"].values():
        family, kind = value.split(".")
        assert kind in families[family], value
    assert set(mapped["shot_types"].values()) <= set(families["shot"]["shot"]["subtypes"])
    assert {rule["subtype"] for rule in mapped["penalties"]} == set(families["penalty"]["penalty"]["subtypes"])


def test_every_row_of_the_feed_is_in_one_event(frames, records):
    for key, (pbp, _) in frames.items():
        rows = [int(n) for text in records[key]["events"]["source_row_key"] for n in text.split(",")]
        assert sorted(rows) == list(range(1, pbp.height + 1)), key


def test_a_goal_is_one_event_and_no_type_is_unknown(frames, panel):
    name, record = panel
    events = record["events"]
    assert "unknown" not in set(events["event_family"])
    goals = events.filter((pl.col("outcome") == "goal") & (pl.col("event_type") != "shootout_attempt"))
    in_the_feed = sum(frames[key][0].filter(pl.col("event") == "goal").height for key in record["games"]["game_key"])
    assert goals.height == in_the_feed == {"original": 231, "december": 145, "late": 136}[name]
    assert goals["source_row_key"].str.contains(",").all()
    assert goals["points"].to_list() == [1] * in_the_feed


def test_a_goal_row_that_does_not_follow_its_shot_is_still_the_same_goal(records):
    """A penalty stands between the two rows in the OHL game, and another shot in the ECHL's."""
    for key, rows in (("hockeytech:ohl:28288", "136,138"), ("hockeytech:echl:24320", "3,5")):
        goal = records[key]["events"].filter(pl.col("source_row_key") == rows).row(0, named=True)
        assert (goal["event_type"], goal["outcome"], goal["points"]) == ("penalty_shot", "goal", 1), key


def test_shots_and_goals_are_the_box_scores_in_every_period(frames, records):
    """The box counts a penalty shot on net, and the feed does not say whether one that did not score was."""
    unsure = 0
    for key, (_, box) in frames.items():
        shots = records[key]["events"].filter(pl.col("event_type").is_in(["shot", "penalty_shot"]))
        home = records[key]["games"]["home_team_key"][0]
        for side in SIDES:
            ours = shots.filter((pl.col("team_key") == home) == (side == "home"))
            found = {
                p: (on_net, scored, maybe)
                for p, on_net, scored, maybe in ours.group_by("period")
                .agg(
                    (pl.col("outcome") != "no_goal").sum(),
                    (pl.col("outcome") == "goal").sum().alias("scored"),
                    (pl.col("outcome") == "no_goal").sum().alias("maybe"),
                )
                .iter_rows()
            }
            for period in box["shotsByPeriod"][THEIRS[side]]:
                on_net, scored, maybe = found.pop(int(period), (0, 0, 0))
                their_shots = int(box["shotsByPeriod"][THEIRS[side]][period])
                assert on_net <= their_shots <= on_net + maybe, (key, side, period)
                assert scored == int(box["goalsByPeriod"][THEIRS[side]][period]), (key, side, period)
                unsure += maybe
            assert not found, (key, side)
    assert unsure == 5


def test_the_score_runs_to_the_final(records):
    for key, record in records.items():
        events, game = record["events"], record["games"].row(0, named=True)
        for side in SIDES:
            before, after = events[f"{side}_score_before"], events[f"{side}_score_after"]
            assert before[0] == 0
            assert before[1:].to_list() == after[:-1].to_list(), key
            decider = game[f"{side}_final"] - after[-1]
            assert decider == (
                game["decided_by"] == "so" and game[f"{side}_final"] == max(game["home_final"], game["away_final"])
            )


def test_how_the_games_were_decided(panel):
    name, record = panel
    decided = dict(record["games"].group_by("decided_by").len().iter_rows())
    assert (
        decided
        == {
            "original": {"regulation": 23, "ot": 7, "so": 7},
            "december": {"regulation": 16, "ot": 4},
            "late": {"regulation": 20},
        }[name]
    )


def test_ahl_playoff_overtime(record):
    playoff = record["games"].filter(pl.col("game_key") == "hockeytech:ahl:1027696").row(0, named=True)
    assert (playoff["ot_format"], playoff["ot_period_seconds"], playoff["season"]) == ("5v5", 1200.0, 2025)


def test_the_clock_and_the_order(record):
    timed = record["events"].filter(pl.col("event_type") != "shootout_attempt")
    assert timed["game_s_elapsed"].null_count() == 0
    assert timed.select((pl.col("game_s_elapsed").diff().over("game_key") >= 0).all()).item()
    assert timed["clock_s"].min() >= 0
    in_regulation = timed.filter(pl.col("period_type") == "regulation")
    assert (in_regulation["game_s_elapsed"] + in_regulation["game_s_remaining"]).unique().to_list() == [3600.0]


def test_the_home_team_attacks_the_positive_end(record):
    shots = (
        record["events"].filter(pl.col("event_type") == "shot").select("event_key", "game_key", "team_key", "outcome")
    )
    shots = shots.join(record["hockey_events"].drop("game_key"), on="event_key")
    shots = shots.join(record["games"].select("game_key", "home_team_key"), on="game_key")
    at_home = pl.col("team_key") == pl.col("home_team_key")
    toward = shots.select(((pl.col("x_ft") > 0) == at_home).mean()).item()
    assert toward > 0.95
    goals = shots.filter((pl.col("outcome") == "goal") & (pl.col("empty_net") == False))
    assert goals["shot_distance_ft"].median() < shots["shot_distance_ft"].median()


def test_a_goal_has_the_skaters_it_names(panel):
    """Pin the exceptions separately in each panel."""
    name, record = panel
    goals = record["hockey_events"].filter(pl.col("on_ice_source") == "goal")
    goals = goals.join(record["events"].filter(pl.col("event_type") == "shot").select("event_key"), on="event_key")
    named = goals.filter(
        *(pl.col(f"on_ice_{side}").list.len() == pl.col(f"skaters_{side}").clip(upper_bound=5) for side in SIDES)
    )
    assert (named.height, goals.height) == {"original": (222, 226), "december": (144, 145), "late": (135, 136)}[name]
    if name == "late":
        assert set(goals["event_key"]) - set(named["event_key"]) == {"hockeytech:ohl:29317:112"}
    if name == "december":
        assert set(goals["event_key"]) - set(named["event_key"]) == {"hockeytech:qmjhl:33082:108"}


def test_only_a_shootout_has_no_skaters(record):
    unknown = record["hockey_events"].filter(pl.col("skaters_home").is_null()).select("event_key")
    shootouts = record["events"].filter(pl.col("event_type") == "shootout_attempt").select("event_key")
    assert set(unknown["event_key"]) == set(shootouts["event_key"]) and shootouts.height == 54


def test_the_goalie_in_the_net_faces_the_shot(panel):
    """Every shot has the goalie the replay puts in the net, and a goal into an empty net has none."""
    name, record = panel
    shots = (
        record["events"].filter(pl.col("event_type").is_in(["shot", "penalty_shot"])).select("event_key", "team_key")
    )
    faced = record["event_participants"].filter(pl.col("role") == "goalie").select("event_key", goalie="player_key")
    shots = shots.join(record["hockey_events"], on="event_key").join(faced, on="event_key", how="left")
    shots = shots.join(record["games"].select("game_key", "home_team_key"), on="game_key")
    in_net = pl.when(pl.col("team_key") == pl.col("home_team_key")).then("away_goalie_key").otherwise("home_goalie_key")
    shots = shots.with_columns(in_net=in_net)
    into_empty = shots.filter(pl.col("empty_net") == True)
    empty = 9 if name == "late" else 11
    assert (into_empty.height, into_empty["in_net"].null_count()) == (empty, empty)
    assert into_empty["goalie"].null_count() == empty
    held = shots.drop_nulls("goalie")
    assert (
        held.height == {"original": 2313, "december": 1185, "late": 1203}[name]
        and held.filter(pl.col("goalie").ne_missing(pl.col("in_net"))).is_empty()
    )


def test_a_season_is_the_year_it_ends(records):
    for path in SAVED:
        game = records[game_key(path)]["games"].row(0, named=True)
        assert game["season"] == (
            2027 if path.parent.name == "2027" else game["game_date"].year + (game["game_date"].month > 8)
        )
        assert path.parent.name != "2027" or game["game_date"].year == 2026


def test_only_the_pwhl_lets_a_short_handed_goal_end_a_penalty(frames, pwhl_frames, monkeypatch):
    rules = []
    replay = adapter.game_strength

    def spy(*args: Any, **kwargs: Any) -> Any:
        rules.append(kwargs["jailbreak"])
        return replay(*args, **kwargs)

    monkeypatch.setattr(adapter, "game_strength", spy)
    hockeytech_record(pwhl_frames[0], "pwhl")
    hockeytech_record(frames["hockeytech:ohl:28211"][0], "ohl")
    assert rules == [True, False]


def test_the_players_of_a_play_are_on_the_right_side(record):
    people = record["event_participants"].join(
        record["events"].select("event_key", own="team_key", family="event_family"), on="event_key"
    )
    own = {"shooter", "assist", "hitter", "penalty_on", "served_by", "goalie_in", "goalie_out", "faceoff_winner"}
    assert people.filter(pl.col("role").is_in(own) & (pl.col("team_key") != pl.col("own"))).is_empty()
    assert people.filter(~pl.col("role").is_in(own) & (pl.col("team_key") == pl.col("own"))).is_empty()
    sides = people.group_by("game_key", "player_key").agg(pl.col("team_key").n_unique())
    assert sides["team_key"].max() == 1


def test_penalties_keep_their_words_and_get_a_kind(panel):
    name, record = panel
    penalties = record["events"].filter(pl.col("event_type") == "penalty").select("event_key", "event_subtype")
    penalties = penalties.join(record["hockey_events"], on="event_key")
    assert penalties["penalty_name"].null_count() == 0
    kinds = dict(penalties.group_by("event_subtype").len().iter_rows())
    assert (
        kinds
        == {
            "late": {"major": 24, None: 10, "misconduct": 7, "minor": 151},
            "december": {"minor": 163, "major": 13, "misconduct": 1, "double_minor": 3, None: 17},
            "original": {
                "minor": 418,
                "major": 28,
                "double_minor": 6,
                "misconduct": 5,
                "game_misconduct": 3,
                "penalty_shot": 2,
                "match": 1,
                None: 6,  # no minutes and no word for the kind
            },
        }[name]
    )
    assert penalties["is_bench"].sum() == {"original": 12, "december": 4, "late": 2}[name]


def test_a_pwhl_game_has_its_shifts(pwhl, pwhl_frames):
    shifts = pwhl["hockey_shifts"]
    assert shifts.height == pwhl_frames[1].height
    ended = shifts.drop_nulls("end_s")
    assert (ended["end_s"] >= ended["start_s"]).all()
    assert (ended["start_s"].min(), ended["end_s"].max()) == (0.0, 1200.0)
    assert set(shifts["team_key"]) == set(pwhl["games"].select("home_team_key", "away_team_key").row(0))
    on_ice = pwhl["hockey_events"].filter(pl.col("on_ice_source") == "shifts")
    goalies = {f"hockeytech:pwhl:{n}" for n in pwhl_frames[0]["goalie_id"].drop_nulls().unique()}
    assert not goalies & set(on_ice["on_ice_home"].explode()) and on_ice.height > 100


def test_a_league_without_a_checked_replay_gets_no_skaters(frames):
    pbp, _ = frames["hockeytech:ohl:28211"]
    tables = hockeytech_record(pbp, "whl")
    validate_record(make_record("hockey", tables))
    assert tables["hockey_events"]["skaters_home"].null_count() == tables["events"].height
    assert tables["games"]["game_key"][0] == "hockeytech:whl:28211"


def test_an_unknown_league_is_refused(frames):
    with pytest.raises(ValueError, match="not a HockeyTech league"):
        hockeytech_record(frames["hockeytech:ohl:28211"][0], "nhl")


def test_the_source_has_a_bit_of_its_own():
    bits = [row["bit"] for row in sources().values()]
    assert len(bits) == len(set(bits)) and sources()["hockeytech"]["bit"] == 12
