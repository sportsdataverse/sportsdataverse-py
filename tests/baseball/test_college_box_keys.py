"""Cross-check NCAA individual, situational and play pages from the same contests."""

from pathlib import Path

import polars as pl

from sportsdataverse.baseball.college_baseball import college_baseball_ncaa_box as baseball
from sportsdataverse.baseball.college_baseball.college_baseball_ncaa_pbp import parse_college_baseball_ncaa_pbp
from sportsdataverse.baseball.college_softball import college_softball_ncaa_box as softball
from sportsdataverse.baseball.college_softball.college_softball_ncaa_pbp import parse_college_softball_ncaa_pbp


def _capture(name):
    return (Path("tests/fixtures/college_baseball_ncaa") / f"{name}.html").read_text(encoding="utf8")


def test_kansas_replacements_keep_individual_batting_splits():
    players = baseball.parse_college_baseball_ncaa_player_stats(
        _capture("bsb_individual_stats_6357953"), contest_id="6357953"
    )["batting"]
    splits = baseball.parse_college_baseball_ncaa_situational_stats(
        _capture("bsb_situational_stats_6357953"), contest_id="6357953"
    )["batting"]
    for player_id, name, position, hits, ab in (
        ("9115847", "Ballinger, Brady", "1B", 2, 5),
        ("9116321", "Williams, TJ", "1B", 0, 0),
        ("9115460", "Counsell, Brady", "LF", 1, 4),
        ("8901605", "Koszewski, Mike", "LF", 1, 1),
    ):
        player = players.filter(pl.col("player_id") == player_id)
        assert player.select("name", "position", "h", "ab").rows() == [
            (" ".join(reversed(name.split(", "))), position, str(hits), str(ab))
        ]
        split = splits.filter((pl.col("team_seq") == 0) & (pl.col("player") == name))
        assert split["position"].item() == position.lower()
        left, right = split.select("vs_lhp", "vs_rhp").row(0)
        totals = [sum(map(int, values)) for values in zip((left or "0-0").split("-"), right.split("-"))]
        assert totals == [hits, ab]


def test_baseball_force_out_does_not_erase_other_runner_advances():
    plays = parse_college_baseball_ncaa_pbp(_capture("mba_pbp_6356679"), contest_id="6356679")
    chosen = plays.filter(pl.col("play_number").is_in([5, 95]))
    assert chosen["description"].str.contains("out at second").all()
    assert chosen.select("runners_advanced", "scoring_runners", "outs_on_play", "runs_scored").rows() == [
        (["Barth, T.->third"], ["Hauge, J."], 1, 1),
        (["Ashton, K.->third"], ["Williams, T."], 1, 1),
    ]


def test_softball_pitching_and_batting_reconcile_to_team_page():
    players = softball.parse_college_softball_ncaa_player_stats(
        _capture("wsb_individual_stats_6548848"), contest_id="6548848"
    )
    stats = softball.parse_college_softball_ncaa_team_stats(_capture("wsb_team_stats_6548848"), contest_id="6548848")
    totals = stats.filter(pl.col("period") == "total")
    for category, fields in (("batting", ("ab", "h", "rbi", "k")), ("pitching", ("ha", "so", "bf"))):
        individual = players[category].filter(pl.col("player_id").is_not_null())
        assert individual["player_id"].n_unique() == individual.height
        for field in fields:
            total = totals.filter(pl.col("stat") == field.upper())
            for side in ("away", "home"):
                team = individual.filter(pl.col("team") == total[f"{side}_team"].item())
                assert team[field].cast(pl.Int64).sum() == int(total[f"{side}_value"].item())


def test_softball_pitching_changes_leave_the_score_untouched():
    plays = parse_college_softball_ncaa_pbp(_capture("wsb_pbp_6548848"), contest_id="6548848")
    changes = plays.filter(pl.col("description").str.contains(r"^\w+ to p[. ]"))
    assert changes["description"].to_list() == ["Wolfe to p for Dew.", "Shearer to p.", "Miller to p for Wolfe."]
    assert changes["play_type"].to_list() == ["substitution"] * 3
    assert changes["runs_scored"].to_list() == [0, 0, 0]
    assert plays.filter(pl.col("is_scoring_play")).select("scoring_runners", "score_away", "score_home").rows() == [
        (["Hasapis"], 1, 0),
        (["Wyrick"], 1, 1),
        (["McMenamin"], 2, 1),
        (["York"], 3, 1),
    ]
