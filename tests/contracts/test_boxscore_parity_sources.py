"""Unit tests for the source-by-source box rebuilds (tools/validation/checks/boxscore_parity_sources.py)."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.checks import boxscore_parity_sources as src

TEAM = ["game_id", "team_id"]
PLAYER = [*TEAM, "player_id"]


def _row(frame: pl.DataFrame, **key: object) -> dict:
    return frame.row(by_predicate=pl.all_horizontal(pl.col(k) == v for k, v in key.items()), named=True)


def test_compare_counts_an_unbuilt_row_as_a_miss_only_where_the_box_has_a_value() -> None:
    ours = pl.DataFrame({"game_id": [1], "team_id": [10], "pts": [7], "blk": [2]})
    official = pl.DataFrame({"game_id": [1, 1], "team_id": [10, 20], "pts": [8, 5], "blk": [2, 0]})
    got = {r["stat"]: r for r in src.compare(ours, official, TEAM, ["pts", "blk"]).to_dicts()}
    assert (got["pts"]["exact"], got["pts"]["ours_low"], got["pts"]["joined_pct"]) == (0, 2, 50.0)
    assert (got["blk"]["exact"], got["blk"]["nonzero_n"]) == (2, 1)
    left = src.misses(ours, official, TEAM, ["pts", "blk"])
    assert left.select("team_id", "stat", "diff", "joined").rows() == [(10, "pts", -1, True), (20, "pts", -5, False)]


def test_compare_refuses_mixed_key_types_and_repeated_keys() -> None:
    a = pl.DataFrame({"game_id": [1], "team_id": [10], "pts": [7]})
    with pytest.raises(TypeError, match="game_id"):
        src.compare(a, a.with_columns(pl.col("game_id").cast(pl.String)), TEAM, ["pts"])
    with pytest.raises(ValueError, match="official: repeated"):
        src.compare(a, pl.concat([a, a]), TEAM, ["pts"])


def _v3(**over: object) -> dict:
    flags = ("made_shot", "missed_shot", "free_throw", "steal", "block", "turnover", "foul", "technical", "rebound")
    base = {"game_id": "g", "team_id": 1, "person_id": 5, "player_name": "Dončić", "shot_value": None}
    base |= {"player_name_i": None}
    base |= {"assist_player_name": None, "description": "", "is_offensive_rebound": None}
    return {**base, **{f"is_{f}": False for f in flags}, **over}


def test_stats_v3_box_applies_the_league_rules() -> None:
    plays = [
        _v3(person_id=6, player_name="Kleber", is_made_shot=True, shot_value=3, assist_player_name="Doncic"),
        _v3(is_missed_shot=True, shot_value=2),
        _v3(is_free_throw=True, description="Doncic Free Throw 1 of 2 (1 PTS)"),
        _v3(is_free_throw=True, description="MISS Doncic Free Throw 2 of 2"),
        _v3(is_foul=True, is_technical=True),
        _v3(is_foul=True),
        _v3(is_rebound=True, is_offensive_rebound=True),
        # the team's own rebound and turnover: the team id sits in the person column
        _v3(team_id=0, person_id=1_610_612_742, player_name=None, is_rebound=True),
        _v3(team_id=0, person_id=1_610_612_742, player_name=None, is_turnover=True),
    ]
    team, player = src.stats_v3_box(pl.DataFrame(plays, infer_schema_length=None))
    luka = _row(player, player_id=5)
    assert {k: luka[k] for k in ("points", "fga", "ftm", "fta", "pf", "oreb", "ast")} == {
        "points": 1, "fga": 1, "ftm": 1, "fta": 2, "pf": 1, "oreb": 1, "ast": 1,
    }  # fmt: skip
    assert _row(player, player_id=6)["fg3m"] == 1
    assert _row(team, team_id=1_610_612_742)["reb"] == _row(team, team_id=1_610_612_742)["tov"] == 0


def test_stats_v3_box_leaves_an_assist_open_when_two_teammates_share_the_name() -> None:
    plays = [
        _v3(person_id=7, player_name="Jones", is_steal=True),
        _v3(person_id=8, player_name="Jones", is_steal=True),
        _v3(is_made_shot=True, shot_value=2, assist_player_name="Jones"),
    ]
    team, player = src.stats_v3_box(pl.DataFrame(plays, infer_schema_length=None))
    assert team["ast"].sum() == 1
    assert player["ast"].sum() == 0


def test_stats_v3_box_reads_an_initial_and_the_second_player_of_a_double_foul() -> None:
    plays = [
        _v3(person_id=7, player_name="James", player_name_i="L. James", is_steal=True),
        _v3(person_id=8, player_name="James", player_name_i="B. James", is_steal=True),
        _v3(is_made_shot=True, shot_value=2, assist_player_name="L. James"),
        _v3(team_id=2, person_id=9, player_name="Poeltl", player_name_i="J. Poeltl", is_steal=True),
        _v3(
            person_id=7,
            player_name="James",
            is_foul=True,
            description=" Foul : Double Personal - James (2 PF), Poeltl (2 PF)",
        ),
    ]
    team, player = src.stats_v3_box(pl.DataFrame(plays, infer_schema_length=None))
    assert (_row(player, player_id=7)["ast"], _row(player, player_id=8)["ast"]) == (1, 0)
    assert (_row(player, player_id=7)["pf"], _row(player, player_id=9)["pf"]) == (1, 1)
    assert (_row(team, team_id=1)["pf"], _row(team, team_id=2)["pf"]) == (1, 1)


def test_stats_v3_box_reads_a_longer_prefix_from_the_play_text() -> None:
    plays = [
        _v3(
            person_id=7,
            player_name="Williams",
            player_name_i="J. Williams",
            is_steal=True,
            description="Jal. Williams STEAL",
        ),
        _v3(
            person_id=8,
            player_name="Williams",
            player_name_i="J. Williams",
            is_steal=True,
            description="Jay. Williams STEAL",
        ),
        _v3(is_made_shot=True, shot_value=2, assist_player_name="Jal. Williams"),
    ]
    _, player = src.stats_v3_box(pl.DataFrame(plays, infer_schema_length=None))
    assert (_row(player, player_id=7)["ast"], _row(player, player_id=8)["ast"]) == (1, 0)


def test_stats_v3_box_keeps_names_and_fouls_inside_one_game_and_team() -> None:
    text = " Foul : Double Personal - Smith (1 PF), Jones (2 PF)"
    plays = [
        _v3(person_id=7, player_name="Smith", is_foul=True, description=text),
        _v3(team_id=2, person_id=9, player_name="Jones", is_steal=True),
        # another player called Jones on the first team, and one in another game: neither fouled
        _v3(person_id=8, player_name="Jones", is_steal=True),
        _v3(game_id="h", team_id=2, person_id=10, player_name="Jones", is_steal=True),
        # a team row under a third id must not become an opponent
        _v3(team_id=0, person_id=1_610_612_740, player_name=None, is_turnover=True),
        # a double technical is nobody's personal foul, and a missed shot has no assist
        _v3(
            person_id=7,
            player_name="Smith",
            is_foul=True,
            is_technical=True,
            description="Double Technical - Smith, Jones",
        ),
        _v3(person_id=7, player_name="Smith", is_missed_shot=True, shot_value=3, assist_player_name="Jones"),
        # a block the feed gives to nobody
        _v3(team_id=0, person_id=0, player_name=None, is_block=True),
    ]
    team, player = src.stats_v3_box(pl.DataFrame(plays, infer_schema_length=None))
    assert {(r["game_id"], r["player_id"]): r["pf"] for r in player.to_dicts()} == {
        ("g", 7): 1, ("g", 8): 0, ("g", 9): 1, ("h", 10): 0,
    }  # fmt: skip
    assert _row(team, team_id=1_610_612_740)["pf"] == 0
    assert (team["ast"].sum(), player["ast"].sum(), team["blk"].sum(), _row(player, player_id=7)["fg3a"]) == (
        0,
        0,
        0,
        1,
    )


def test_stats_v3_box_leaves_team_rebounds_out_of_both_ends() -> None:
    at = {"team_id": 0, "person_id": 1_610_612_742, "player_name": None, "is_rebound": True}
    plays = [_v3(**at, is_offensive_rebound=True), _v3(**at, is_offensive_rebound=False), _v3(is_block=True)]
    team, _ = src.stats_v3_box(pl.DataFrame(plays, infer_schema_length=None))
    row = _row(team, team_id=1_610_612_742)
    assert (row["oreb"], row["dreb"], _row(team, team_id=1)["blk"]) == (0, 0, 1)


def test_espn_nfl_box_skips_nullified_plays() -> None:
    flags = {v[0] for v in src._NFL_CREDITS.values()}
    play = {"game_id": 1, "start.pos_team.id": 3, "penalty_no_play": False, **dict.fromkeys(flags, False)}
    play |= {"passer_player_id": 9, "receiver_player_id": 8, "rusher_player_id": None, "yds_receiving": 12.0}
    play |= {"yds_rushed": None, "completion": True, "pass_attempt": True, "target": True}
    sack = {**play, "completion": False, "pass_attempt": False, "target": False, "receiver_player_id": None}
    picked = {**play, "completion": False, "int": True}
    run = {**sack, "passer_player_id": None, "rush": True, "rusher_player_id": 7, "yds_rushed": -3.0}
    rows = [play, {**play, "penalty_no_play": True}, sack, picked, run]
    frame = pl.DataFrame(rows, schema_overrides={"rusher_player_id": pl.Int64, "yds_rushed": pl.Float64})
    frame = frame.with_columns(pl.col("yds_rushed").cast(pl.Float64))
    team, player = src.espn_nfl_box(frame)
    assert _row(team, team_id=3)["pass_yards"] == 12
    assert (_row(player, player_id=9)["completions"], _row(player, player_id=8)["receptions"]) == (1, 1)
    assert (_row(player, player_id=9)["pass_attempts"], _row(player, player_id=9)["interceptions"]) == (2, 1)
    assert (_row(player, player_id=8)["targets"], _row(player, player_id=7)["rush_yards"]) == (2, -3)


def _nhl(kind: str, **over: object) -> dict:
    base = {
        "game_id": 1,
        "period_type": "REGULAR",
        "event_type": kind,
        "event_team_abbr": "TOR",
        "event_player_1_id": 34,
    }
    base |= {"event_player_2_id": None, "event_player_3_id": None, "event_player_2_type": None}
    base |= {"event_player_3_type": None, "secondary_type": None, "reason": None, "penalty_minutes": None}
    return {**base, "home_goalie_id": 60, "away_goalie_id": 70, **over}


def test_nhl_box_applies_the_league_rules() -> None:
    plays = [
        _nhl(
            "GOAL",
            secondary_type="wrist",
            event_player_2_id=16,
            event_player_2_type="Assist",
            event_player_3_id=88,
            event_player_3_type="Assist",
        ),  # fmt: skip
        _nhl("GOAL"),  # put in by a defender: a goal, not a shot on goal
        _nhl("GOAL", period_type="SHOOTOUT", secondary_type="wrist"),
        _nhl("BLOCKED_SHOT", event_player_2_id=44, reason="blocked"),
        _nhl("BLOCKED_SHOT", event_player_2_id=45),  # before 2023-24 the feed gives no reason
        _nhl("BLOCKED_SHOT", event_player_2_id=44, reason="teammate-blocked"),
        _nhl("GIVEAWAY", event_player_1_id=60),  # the goalie's, home or away
        _nhl("GIVEAWAY", event_player_1_id=70),
        _nhl("TAKEAWAY", event_player_1_id=60),
        _nhl("HIT", event_player_1_id=70),
        *[_nhl(kind) for kind in ("GIVEAWAY", "TAKEAWAY", "HIT")],
        _nhl("PENALTY", penalty_minutes=5, secondary_type="match-penalty"),
        _nhl("PENALTY", event_player_1_id=None, penalty_minutes=2),  # bench minor
    ]
    team, player = src.nhl_box(pl.DataFrame(plays, infer_schema_length=None))
    got = _row(team, team_id="TOR")
    assert got == {
        "game_id": 1, "team_id": "TOR", "goals": 2, "assists": 2, "shots_on_goal": 1, "hits": 1,
        "blocked_shots": 2, "giveaways": 1, "takeaways": 1, "pim": 15,
    }  # fmt: skip
    assert _row(player, player_id=44)["blocked_shots"] == 1


def test_pwhl_box_credits_the_right_player_and_team() -> None:
    base = {"game_id": 1, "team_id": "2", "player_team_id": None, "player_id": 11, "player_two_id": None}
    base |= {"player_three_id": None, "penalty_length": None, "home_team_id": "3", "away_team_id": "2"}
    plays = [
        {**base, "event": "shot"},
        {**base, "event": "penaltyshot"},
        {**base, "event": "blocked_shot", "player_two_id": 21},
        {**base, "event": "goal", "player_two_id": 12, "player_three_id": 13},
        {**base, "event": "penalty", "player_two_id": 14, "penalty_length": "2"},
        {**base, "event": "hit", "team_id": None, "player_team_id": "2"},  # some rows name only the player's team
    ]
    schema = {"player_team_id": pl.String, "player_two_id": pl.Int64, "player_three_id": pl.Int64}
    team, player = src.pwhl_box(pl.DataFrame(plays, schema_overrides={**schema, "penalty_length": pl.String}))
    assert _row(team, team_id=2)["shots"] == 2
    assert _row(player, player_id=21)["blocked_shots"] == _row(team, team_id=3)["blocked_shots"] == 1
    assert _row(team, team_id=2)["assists"] == 2
    assert _row(team, team_id=2)["hits"] == 1
    assert _row(player, player_id=14)["penalty_minutes"] == 2


def test_pwhl_block_with_unknown_shooting_side_stays_unassigned() -> None:
    path = Path(__file__).parents[1] / "fixtures/pwhl_player_impact/play_by_play_2025_slice.parquet"
    blocks = pl.read_parquet(path).filter(pl.col("event") == "blocked_shot")
    block = blocks.drop_nulls(["home_team_id", "away_team_id", "player_two_id", "team_id"]).head(1)
    assert block.height == 1
    # Game 105 credits the visiting team on this home shot before the identity is removed.
    assert block["game_id"].item() == 105
    team, player = src.pwhl_box(block)
    assert team["team_id"].to_list() == player["team_id"].to_list() == [1]
    for damaged in (
        block.with_columns(pl.lit(None).alias("team_id"), pl.lit(None).alias("player_team_id")),
        block.with_columns(team_id=pl.lit("0")),
        block.with_columns(away_team_id=pl.col("home_team_id")),
    ):
        team, player = src.pwhl_box(damaged)
        for frame in (team, player):
            assert frame["team_id"].to_list() == [None]
            assert frame["blocked_shots"].to_list() == [1]


def _move(runner: int, event: str, end: "str | None" = None, out: bool = False, **details: object) -> dict:
    return {
        "movement": {"end": end, "isOut": out},
        "details": {"runner": {"id": runner}, "eventType": event, "earned": False, **details},
    }


def _payload(plays: list) -> dict:
    rows = [
        {
            "result": {"type": "atBat", "eventType": kind, "rbi": rbi},
            "about": {"halfInning": "top"},
            "matchup": {"batter": {"id": batter}, "pitcher": {"id": 99}},
            "runners": moves,
        }
        for kind, batter, rbi, moves in plays
    ]
    line = {"plateAppearances": 1, "hits": 1}
    box = {"team": {"id": 100}, "players": {"ID1": {"person": {"id": 1}, "stats": {"batting": line, "pitching": {}}}}}
    empty = {"team": {"id": 200}, "players": {}}
    return {
        "gamePk": 5,
        "gameData": {"teams": {"away": {"id": 100}, "home": {"id": 200}}},
        "liveData": {"plays": {"allPlays": rows}, "boxscore": {"teams": {"away": box, "home": empty}}},
    }


def test_mlb_box_counts_plate_appearances_steals_and_inherited_runs() -> None:
    plays = [
        ("single", 1, 0, [_move(1, "single", "1B")]),
        ("sac_fly", 2, 1, [_move(2, "sac_fly", out=True), _move(1, "sac_fly", "score", responsiblePitcher={"id": 98})]),
        ("walk", 3, 0, [_move(3, "walk", "1B")]),
        (
            "caught_stealing_2b",
            4,
            0,
            [_move(3, "caught_stealing_2b", out=True, movementReason="r_caught_stealing_2b")],
        ),  # batter 4 gets no appearance
        (
            "strikeout",
            5,
            0,
            [
                _move(5, "strikeout", out=True),
                _move(6, "caught_stealing_2b", "2B", movementReason="r_caught_stealing_2b"),  # safe on an error
                _move(7, "caught_stealing_2b", "3B", movementReason="r_adv_play"),  # moved up on the same throw
            ],
        ),
    ]
    bat, arm = src.mlb_box(_payload(plays))
    assert _row(bat, player_id=1)["r"] == 1
    assert (_row(bat, player_id=2)["pa"], _row(bat, player_id=2)["ab"], _row(bat, player_id=2)["rbi"]) == (1, 0, 1)
    assert _row(bat, player_id=3)["cs"] == 1
    assert (_row(bat, player_id=6)["cs"], _row(bat, player_id=7)["cs"]) == (1, 0)
    assert bat.filter(pl.col("player_id") == 4)["pa"].sum() == 0
    assert (_row(arm, player_id=99)["outs"], _row(arm, player_id=98)["r"]) == (3, 1)


@pytest.mark.parametrize(
    ("play", "runner"),
    [
        ("ordinary_caught_stealing", 120891),  # Tim Raines, 1989: thrown out at second
        ("safe_on_error", 119432),  # Lloyd Moseby, 1988: the shortstop dropped the throw
    ],
)
def test_mlb_box_charges_a_real_caught_stealing_out_or_safe(play: str, runner: int) -> None:
    fixture = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_release" / "mlb_feed_plays_charged.json.gz"
    bat, _ = src.mlb_box(json.loads(gzip.decompress(fixture.read_bytes()))[play])
    assert bat.filter(pl.col("cs") > 0).select("player_id", "cs").rows() == [(runner, 1)]


def test_mlb_box_charges_the_bottom_half_and_counts_a_split_steal_once() -> None:
    score = _move(1, "stolen_base_2b", "score", earned=True)
    payload = _payload(
        [("strikeout", 5, 0, [_move(5, "strikeout", out=True), _move(1, "stolen_base_2b", "2B"), score])]
    )
    payload["liveData"]["plays"]["allPlays"][0]["about"]["halfInning"] = "bottom"
    bat, arm = src.mlb_box(payload)
    assert (_row(bat, player_id=1)["sb"], _row(bat, player_id=5)["so"], _row(bat, player_id=5)["team_id"]) == (
        1,
        1,
        200,
    )
    assert (_row(arm, player_id=99)["er"], _row(arm, player_id=99)["so"], _row(arm, player_id=99)["team_id"]) == (
        1,
        1,
        100,
    )


def test_mlb_official_box_reads_the_payloads_own_lines() -> None:
    bat, arm = src.mlb_official_box(_payload([]))
    assert _row(bat, player_id=1)["h"] == 1
    assert arm.is_empty()


@pytest.mark.parametrize(
    "written", ["Leonard,Brooks", "Leonard, B.", "B. Leonard", "Brooks Leonard", "LEONARD", "Leonard Jr.,Brooks"]
)
def test_surname_reads_every_scorer_style(written: str) -> None:
    assert pl.DataFrame({"n": [written]}).select(src._surname(pl.col("n"))).item() == "leonard"


def test_ncaa_baseball_box_and_its_official_side_share_keys() -> None:
    base = {"contest_id": "7", "batting": "Rice", "batter": "Leonard,B", "sac_type": None, "description": "", "rbi": 0}
    base |= {"runs_scored": 0, "scoring_runners": []}
    plays = [
        {**base, "play_type": "home_run", "rbi": 1, "runs_scored": 1, "scoring_runners": ["Leonard,B"]},
        {**base, "play_type": "flyout", "sac_type": "fly"},
        {**base, "play_type": "strikeout"},
        {**base, "play_type": "groundout", "sac_type": "bunt"},
        {**base, "play_type": "out", "description": "Leonard,B caught stealing second c to ss."},
        {**base, "batter": None, "play_type": "unknown", "description": "Diaz caught stealing second c to ss."},
        {**base, "play_type": "caught_stealing", "description": "Leonard,B out at second c to ss, caught stealing."},
        {**base, "play_type": "out", "description": "Leonard,B out on batter's interference."},
        {**base, "play_type": "out", "description": "Leonard,B out at first c to 1b."},  # as often a runner
    ]
    schema = {"sac_type": pl.String, "scoring_runners": pl.List(pl.String)}
    team, player = src.ncaa_baseball_box(pl.DataFrame(plays, schema_overrides=schema))
    line = _row(player, player_id="leonard")
    assert [line[k] for k in ("ab", "h", "hr", "r", "rbi", "k", "sf", "sh", "cs")] == [3, 1, 1, 1, 1, 1, 1, 1, 2]
    assert _row(team, team_id="Rice")["cs"] == 3

    zero = {k: "0" for k in src.NCAA_BATTING}
    page = {"contest_id": "7", "team_id": "55", "category": "batting", "number": "3", "position": "CF"}
    stats = [
        {**page, "name": "Brooks Leonard", **zero, "ab": "3", "h": "1"},
        {**page, "name": "Rice", "number": None, "position": None, **zero, "ab": "2"},
    ]
    oteam, oplayer = src.ncaa_baseball_official_box(pl.DataFrame(stats))
    assert src.compare(player, oplayer, PLAYER, ["ab", "h"])["exact_pct"].to_list() == [100.0, 100.0]
    assert _row(oteam, team_id="Rice")["ab"] == 2


def test_ncaa_baseball_official_box_leaves_a_stat_the_page_lacks_ungraded() -> None:
    page = {"contest_id": "7", "team_id": "55", "category": "batting", "number": "3", "position": "CF"}
    frame = pl.DataFrame([{**page, "name": "Rice", "number": None, "position": None, "ab": "2"}])
    team, _ = src.ncaa_baseball_official_box(frame)
    assert (team["ab"].item(), team["sf"].item()) == (2, None)
    ours = team.with_columns(sf=pl.lit(4, pl.Int64))
    assert src.compare(ours, team, TEAM, ["ab", "sf"])["stat"].to_list() == ["ab"]


def test_compare_takes_any_iterable_and_leaves_a_zero_total_without_a_bias() -> None:
    a = pl.DataFrame({"game_id": [1], "team_id": [10], "pts": [7], "blk": [0]})
    got = src.compare(a, a, TEAM, (s for s in ("pts", "blk")))
    assert got["bias_pct"].to_list() == [0.0, None]
    assert src.misses(a, a, TEAM, []).is_empty()


def test_ncaa_baseball_player_box_drops_teammates_with_one_name_and_credits_the_rows_own_runner() -> None:
    base = {"contest_id": "7", "batting": "Rice", "batter": "Diaz,A", "sac_type": None, "rbi": 0, "runs_scored": 0}
    base |= {
        "scoring_runners": [],
        "play_type": "stolen_base",
        "description": "Diaz,A stole second, Ruiz,B stole third.",
    }
    schema = {"sac_type": pl.String, "scoring_runners": pl.List(pl.String)}
    team, player = src.ncaa_baseball_box(pl.DataFrame([base], schema_overrides=schema))
    assert (_row(team, team_id="Rice")["sb"], player["sb"].to_list()) == (2, [1])
    page = {"contest_id": "7", "team_id": "55", "category": "batting", "number": "3", "position": "CF", "ab": "1"}
    lines = [{**page, "name": n} for n in ("Ana Diaz", "Bo Diaz", "Cy Ruiz")]
    _, official = src.ncaa_baseball_official_box(
        pl.DataFrame([*lines, {**page, "name": "Rice", "number": None, "position": None}])
    )
    assert official["player_id"].to_list() == ["ruiz"]


def _runner_plays() -> pl.DataFrame:
    # Unedited columns of 19 plays, selected by contest_id and play_number from
    # ncaa_baseball_pbp_2026.parquet, SHA-256 c9b4b05cdb9a8965cf008681fc18d674c006dd7ec6e581a2124eeadd5e3887ad.
    path = Path(__file__).parent / "fixtures" / "ncaa_secondary_runners.json"
    return pl.DataFrame(
        json.loads(path.read_text(encoding="utf8")),
        schema_overrides={"sac_type": pl.String, "scoring_runners": pl.List(pl.String)},
    )


def test_ncaa_baseball_secondary_runners_against_official_batting_lines() -> None:
    # Corresponding sb/cs from ncaa_baseball_player_stats_2026.parquet, SHA-256
    # 8ef5257a2a41ec5d7a8f645dfdc9889d189cd0dc5274a7dc46d6ea9fe940ee3a.
    team, player = src.ncaa_baseball_box(_runner_plays())
    actual = {(r["game_id"], r["player_id"]): (r["sb"], r["cs"]) for r in player.to_dicts()}
    assert actual["6486554", "newman"] == actual["6486554", "rogers"] == (1, 0)
    assert actual["6486771", "biddick"] == actual["6486771", "rogers"] == (1, 0)
    assert actual["6489276", "smith"] == (1, 0)
    assert actual["6515617", "smith"] == actual["6515617", "tidwell"] == (1, 0)
    assert actual["6515624", "rogers"] == (0, 1)
    # An advance followed by another runner stealing home. Only that runner
    # gets the steal, including where the advancing player stole on another play.
    assert actual["6512643", "kennedy"] == actual["6512643", "smolinski"] == (1, 0)
    assert actual["6512643", "vasquez"] == actual["6516281", "ecker"] == (0, 0)
    assert actual["6516281", "kosuda"] == (0, 1)
    assert team["sb"].sum() == 10 and team["cs"].sum() == 2
    # Two Colasantes. The official player key is a surname, so do not infer it.
    assert actual["6491932", "colasante"] == (0, 0)
    assert player["sb"].sum() == 9 and player["cs"].sum() == 2


def test_ncaa_baseball_preserves_an_explicit_steal_and_credits_a_batter_after_a_walk() -> None:
    path = Path(__file__).parent / "fixtures" / "ncaa_runner_advances.json"
    plays = pl.DataFrame(
        json.loads(path.read_bytes()), schema_overrides={"sac_type": pl.String, "scoring_runners": pl.List(pl.String)}
    )
    _, player = src.ncaa_baseball_box(plays)
    # 2026 official lines. The Fresno scoring text says "stole first base".
    assert _row(player, game_id="6524647", player_id="young")["sb"] == 1
    assert _row(player, game_id="6500153", player_id="pomper")["sb"] == 2


def test_ncaa_baseball_absent_stealer_cannot_credit_an_advancing_runner() -> None:
    partial = _runner_plays().filter((pl.col("contest_id") == "6512643") & (pl.col("play_number") != 7))
    team, player = src.ncaa_baseball_box(partial)
    assert team["sb"].sum() == 2
    assert _row(player, game_id="6512643", player_id="smolinski")["sb"] == 1
    # Kennedy still appears as a scoring runner, with no independent batter line.
    assert _row(player, game_id="6512643", player_id="kennedy")["sb"] == 0


def test_ncaa_baseball_partial_game_cannot_borrow_a_runner_from_another_game() -> None:
    plays = _runner_plays()
    # Smith also bats for the same team in 6515617, which cannot identify him in 6489276.
    partial = plays.filter(~((pl.col("contest_id") == "6489276") & (pl.col("play_number") == 1)))
    team, player = src.ncaa_baseball_box(partial)
    assert _row(team, game_id="6489276")["sb"] == 1
    assert _row(player, game_id="6486554", player_id="rogers")["sb"] == 1
    assert player.filter(pl.col("game_id") == "6489276")["player_id"].to_list() == ["curley"]


def test_compare_counts_rows_only_the_plays_have_and_refuses_bad_input() -> None:
    official = pl.DataFrame({"game_id": [1], "team_id": [10], "pts": [7]})
    ours = pl.DataFrame({"game_id": [1, 1], "team_id": [10, 11], "pts": [7, 50]})
    assert src.compare(ours, official, TEAM, ["pts"]).select("exact", "ours_only").row(0) == (1, 1)
    with pytest.raises(ValueError, match="fractions"):
        src.compare(ours.with_columns(pts=pl.lit(7.6)), official, TEAM, ["pts"])
    with pytest.raises(ValueError, match="repeated"):
        src.compare(pl.concat([ours, ours]), official, TEAM, ["pts"])
