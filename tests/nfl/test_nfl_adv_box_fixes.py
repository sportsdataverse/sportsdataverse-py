"""NFL advanced box (``create_box_score``) fixes from the 2026-10-08 percentile audit, on real ESPN data.

Fixtures (processed offline, no network):

* ``summary_401872922.json`` -- JAX (home, 30) vs CLE (5): home-offense red-zone snaps, three
  JAX kneels, sacks, late downs and drives from both offenses.
* ``summary_401128075_trimmed.json.gz`` -- JAX @ IND, 2019 week 11: a returner's muffed punt
  recovered by the punting team (a special-teams fumble whose pos_team is the kicking team).
* ``summary_401772726_trimmed.json.gz`` -- CLE @ BAL, 2025 week 2: Dillon Gabriel threw three passes
  and completed all three; ESPN's feed gives air yards on completions only.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

import sportsdataverse.nfl.nfl_pbp as mod
from sportsdataverse.football.usage_box import create_usage_box

FIX = Path(__file__).parent / "fixtures"


def _run(game_id: int, name: str) -> tuple[mod.NFLPlayProcess, dict]:
    path = FIX / name
    if name.endswith(".gz"):
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            summary = json.load(fh)
    else:
        summary = json.loads(path.read_text())
    proc = mod.NFLPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_nfl_pbp(summary=summary)
    return proc, proc.run_processing_pipeline()["advBoxScore"]


def _process(game_id: int, name: str) -> tuple[pl.DataFrame, dict]:
    proc, box = _run(game_id, name)
    return proc.plays_frame, box


@pytest.fixture(scope="module")
def jax_ind() -> tuple[pl.DataFrame, dict]:
    return _process(401872922, "summary_401872922.json")


def _t(name: str) -> pl.Expr:
    return (pl.col(name) == True).fill_null(False)  # noqa: E712


def _rows(box: dict, section: str, key: str = "pos_team") -> dict[int, dict]:
    return {int(r[key]): r for r in box[section]}


def test_red_zone_and_goal_to_go_read_yards_to_the_end_zone(jax_ind):
    # B2: start.yardLine is home-relative; the home offense's red zone was read from the wrong end
    plays, box = jax_ind
    snaps = plays.filter(_t("scrimmage_play"))
    home_rz = snaps.filter((pl.col("pos_team") == pl.col("homeTeamId")) & (pl.col("start.yardsToEndzone") <= 20))
    assert home_rz.height > 0
    assert (snaps["rz_play"] == (snaps["start.yardsToEndzone"] <= 20)).all()
    assert (snaps["goal_to_go"] == (snaps["start.distance"] == snaps["start.yardsToEndzone"])).all()
    situational = _rows(box, "situational")
    rz = snaps.filter(pl.col("start.yardsToEndzone") <= 20)
    for team, grp in rz.group_by("pos_team"):
        row = situational[int(team[0])]
        assert row["EPA_success_rz"] == grp["EPA_success"].sum()
        assert row["EPA_success_rate_rz"] == pytest.approx(grp["EPA_success"].mean(), abs=0.005)


def test_kneels_are_not_scrimmage_plays_and_leave_the_rush_rates(jax_ind):
    # B4: kneels are 0-or-worse rushes (stuffs, TFL havoc); the CFB box drops them via scrimmage_play
    plays, box = jax_ind
    kneels = plays.filter(_t("kneel_down"))
    assert kneels.height == 3
    assert not kneels["scrimmage_play"].any()
    assert not kneels["stuffed_run"].any() and not kneels["stopped_run"].any()  # 0-or-worse, but not runs
    rushes = plays.filter(_t("rush") & _t("scrimmage_play"))
    team = _rows(box, "team")[30]
    jax = rushes.filter(pl.col("pos_team") == 30)
    assert team["rushes"] == jax.height
    assert team["rushing_stuff"] == jax["stuffed_run"].sum()


def test_late_down_pass_and_rush_success_rates_use_their_own_denominators(jax_ind):
    # 3a: the pass and rush rates were both over every late down, so they summed to the overall rate
    _, box = jax_ind
    for row in box["situational"]:
        for kind in ("pass", "rush"):
            den = row[f"late_down_{kind}"]
            rate = row[f"EPA_success_late_down_{kind}_rate"]
            if den:
                assert rate == pytest.approx(row[f"EPA_success_late_down_{kind}"] / den)
            else:
                assert rate is None


def test_drive_metrics_take_one_row_per_drive(jax_ind):
    # 3b: drive-level columns repeat on every play; a play-weighted mean over-weights long drives
    plays, box = jax_ind
    drives = plays.filter(_t("scrimmage_play")).unique(["drive.id"], keep="first", maintain_order=True)
    offense = _rows(box, "drives")
    defense = _rows(box, "defensive", "def_pos_team")
    for team, grp in drives.group_by("pos_team"):
        row = offense[int(team[0])]
        assert row["drives"] == grp.height
        assert row["drive_total_gained_yards"] == grp["drive.yards"].sum()
        assert row["yards_per_drive"] == pytest.approx(grp["drive.yards"].mean(), abs=0.005)
        assert row["plays_per_drive"] == pytest.approx(grp["drive.offensivePlays"].mean(), abs=0.005)
    for team, grp in drives.group_by("def_pos_team"):
        stopped = 100 * grp["drive_stopped"].cast(pl.Float64).mean()
        assert defense[int(team[0])]["drive_stopped_rate"] == pytest.approx(stopped, abs=0.005)


def test_interception_drives_count_as_stopped(jax_ind):
    # ESPN writes an interception drive as "INT" / "INT TD"; the stop regex looked for "interception"
    plays, _ = jax_ind
    picked = plays.filter(pl.col("drive.result").is_in(["INT", "INT TD"]))
    assert picked.height > 0
    assert picked["drive_stopped"].all()


def test_fumbles_count_every_play_on_the_team_that_fumbled():
    # 3d: total_fumbles was scrimmage-only and keyed by pos_team (the KICKING team on a punt),
    # while fumbles_lost counts every play; a muffed punt was lost but never fumbled
    plays, box = _process(401128075, "summary_401128075_trimmed.json.gz")
    fumbles = plays.filter(_t("fumble_or_muff"))
    assert fumbles.filter(pl.col("fumbling_team") != pl.col("pos_team")).height > 0
    turnover = _rows(box, "turnover")
    for team, grp in fumbles.group_by("fumbling_team"):
        assert turnover[int(team[0])]["total_fumbles"] == grp.height
    for row in turnover.values():
        assert row["total_fumbles"] >= row["fumbles_lost_pbp"]
        assert row["fumbles_recovered"] == row["total_fumbles"] - row["fumbles_lost_pbp"]


def test_team_pass_box_carries_sack_yards_beside_sack_inclusive_passes(jax_ind):
    # G1: passes / yards_per_pass already count sacks (as 0 yards); sack_yards carries their yards
    plays, box = jax_ind
    dropbacks = plays.filter(_t("pass") & _t("scrimmage_play"))
    team = _rows(box, "team")
    for tid in (30, 5):
        mine = dropbacks.filter(pl.col("pos_team") == tid)
        sacks = mine.filter(_t("sack_vec"))
        assert sacks.height > 0
        assert team[tid]["passes"] == mine.height == mine["pass_attempt"].sum() + sacks.height
        assert team[tid]["sack_yards"] == sacks["yds_sacked"].sum()
        assert team[tid]["sack_yards"] < 0
    assert (team[30]["sack_yards"], team[5]["sack_yards"]) == (-11, -21)


def test_team_pass_box_yards_per_dropback_counts_sack_yards(jax_ind):
    # SDV's `yardsdropback` basis: (pass_yards + sack_yards) / passes, beside the unchanged yards_per_pass
    _, box = jax_ind
    team = _rows(box, "team")
    for tid in (30, 5):
        r = team[tid]
        assert r["yards_per_dropback"] == pytest.approx((r["pass_yards"] + r["sack_yards"]) / r["passes"])
        assert r["yards_per_dropback"] < r["yards_per_pass"]
    # CLE: 205 yards (ESPN's box too) on 27 dropbacks, sacked for -21: 184 / 27 = 6.81, not 205 / 27 = 7.59
    assert (team[5]["pass_yards"], team[5]["passes"]) == (205, 27)
    assert team[5]["yards_per_dropback"] == pytest.approx(184 / 27)
    assert team[5]["yards_per_pass"] == pytest.approx(205 / 27)
    # JAX: 245 on 24, sacked for -11: 234 / 24 = 9.75
    assert team[30]["yards_per_dropback"] == pytest.approx(9.75)


def test_expected_turnovers_take_passes_defended_from_espn_box(jax_ind):
    # xTO's pass term is the opponent's ESPN box PD, which in the NFL already counts the INTs
    summary = json.loads((FIX / "summary_401872922.json").read_text())
    pd = {}
    for pg in summary["boxscore"]["players"]:
        for cat in pg["statistics"]:
            if cat["name"] == "defensive":
                i = cat["keys"].index("passesDefended")
                pd[int(pg["team"]["id"])] = sum(int(a["stats"][i]) for a in cat["athletes"])
    _, box = jax_ind
    for tid, r in _rows(box, "turnover").items():
        opp_pd = pd[5 if tid == 30 else 30]
        assert r["passes_defended"] == opp_pd
        assert r["expected_turnovers"] == pytest.approx(0.5 * r["total_fumbles"] + 0.22 * opp_pd)


@pytest.mark.parametrize(
    ("game_id", "name"),
    [(401872922, "summary_401872922.json"), (401128075, "summary_401128075_trimmed.json.gz")],
)
def test_rush_flags_gate_on_rush_and_opportunity_means_four_plus_yards(game_id, name):
    # opportunity_run was `yds_rushed <= 4` (short runs counted as opportunities) and the three
    # rush flags gated on type.text == "Rush", dropping rushing TDs; CFB gates on `rush` with >= 4
    plays, box = _process(game_id, name)
    runs = plays.filter(_t("rush") & _t("scrimmage_play"))
    yds = runs["yds_rushed"]
    assert (runs["opportunity_run"] == (yds >= 4)).all()
    assert (runs["highlight_run"] == (yds >= 8)).all()
    # the standard line-yards band caps the decomposition input at 10 (task 2.1; it was 8)
    assert (runs["adj_rush_yardage"] == pl.Series([min(y, 10) for y in yds.to_list()], dtype=pl.Float64)).all()
    assert (yds >= 11).any()  # the cap is exercised
    # the boundary is in the data and lands on the right side: 3 yards no, 4 yards yes
    three, four = runs.filter(pl.col("yds_rushed") == 3), runs.filter(pl.col("yds_rushed") == 4)
    assert three.height > 0 and four.height > 0
    assert not three["opportunity_run"].any() and four["opportunity_run"].all()
    if game_id == 401128075:
        # a rushing TD is a rush the old type.text gate dropped
        td = runs.filter(pl.col("type.text") == "Rushing Touchdown")
        assert td.height > 0
        assert (td["opportunity_run"] == (td["yds_rushed"] >= 4)).all()
        assert td["adj_rush_yardage"].null_count() == 0
    team_box = _rows(box, "team")
    for team, grp in runs.group_by("pos_team"):
        row = team_box[int(team[0])]
        assert row["rushing_opportunity_rate"] == pytest.approx((grp["yds_rushed"] >= 4).mean(), abs=0.005)


def test_a_loss_on_a_fumble_typed_rush_is_a_stuff_and_a_short_rushing_td_a_stopped_run():
    # PHI @ TB, 2024 week 4: an aborted snap ESPN types "Fumble Recovery (Own)" is a rush in the
    # stuff-rate denominator, so it must be a stuff; a 1-yard rushing TD is a stopped run. Both were
    # dropped while the flags gated on type.text == "Rush".
    plays, box = _process(401671740, "summary_401671740_trimmed.json.gz")
    runs = plays.filter(_t("rush") & _t("scrimmage_play"))
    aborted = runs.filter(pl.col("text").str.contains("B.Mayfield FUMBLES (Aborted) at PHI 3", literal=True))
    assert aborted.height == 1
    assert aborted.row(0, named=True)["type.text"] == "Fumble Recovery (Own)"
    assert aborted["yds_rushed"].to_list() == [0]
    assert aborted["stuffed_run"].to_list() == [True] and aborted["stopped_run"].to_list() == [True]
    tds = runs.filter((pl.col("type.text") == "Rushing Touchdown") & (pl.col("yds_rushed") == 1))
    assert tds.height == 3
    assert tds["stopped_run"].all() and not tds["stuffed_run"].any()
    yds = runs["yds_rushed"]
    assert (runs["stuffed_run"] == (yds <= 0)).all() and (runs["stopped_run"] == (yds <= 2)).all()
    team = _rows(box, "team")
    assert (team[27]["rushing_stuff"], team[27]["rushing_stopped"]) == (5, 9)  # TB; R.White's wiped-out run is none
    assert (team[21]["rushing_stuff"], team[21]["rushing_stopped"]) == (3, 8)  # PHI; nor is J.Hurts's


@pytest.fixture(scope="module")
def cle_bal() -> tuple[mod.NFLPlayProcess, dict]:
    return _run(401772726, "summary_401772726_trimmed.json.gz")


def _passers(box: dict) -> dict[str, dict]:
    return {r["passer_player_name"]: r for r in box["pass"]}


_ATTEMPT = pl.col("pass") & pl.col("pass_attempt") & pl.col("scrimmage_play")


def test_a_perfect_passer_gets_no_cpoe_from_a_feed_that_scores_only_completions(cle_bal):
    """2025 published Gabriel at CPOE +0.35 and nobody below zero: only passers without a miss had a value."""
    proc, box = cle_bal
    attempts = proc.plays_frame.filter(_ATTEMPT)
    assert attempts.filter("completion")["cp"].count() > 40
    assert attempts.filter(~pl.col("completion"))["cp"].count() == 0
    passers = _passers(box)
    assert (passers["D.Gabriel"]["Comp"], passers["D.Gabriel"]["Att"]) == (3, 3)
    assert {r[c] for r in passers.values() for c in ("xComp", "xCompPct", "CPOE")} == {None}


def test_cpoe_is_published_once_the_feed_scores_the_misses_too(cle_bal):
    proc, _ = cle_bal
    scored = proc.plays_frame.with_columns(cp=pl.when(_ATTEMPT).then(0.6))
    passers = _passers(proc.create_box_score(scored))
    assert passers["J.Flacco"]["xComp"] == pytest.approx(45 * 0.6)
    assert passers["J.Flacco"]["CPOE"] == pytest.approx(25 / 45 - 0.6)
    assert passers["D.Gabriel"]["CPOE"] == pytest.approx(1 - 0.6)

    # one unscored attempt is still a partial sum for that passer alone
    flacco_miss = _ATTEMPT & ~pl.col("completion") & (pl.col("passer_player_name") == "J.Flacco")
    first = scored.filter(flacco_miss)["game_play_number"][0]
    partial = _passers(
        proc.create_box_score(scored.with_columns(cp=pl.when(pl.col("game_play_number") != first).then(pl.col("cp"))))
    )
    assert partial["J.Flacco"]["CPOE"] is None
    assert partial["L.Jackson"]["CPOE"] == pytest.approx(19 / 29 - 0.6)


@pytest.mark.parametrize(("share", "published"), [(0.0, False), (0.3, False), (0.7, True)])
def test_cpoe_waits_until_most_of_the_misses_are_scored(cle_bal, share, published):
    """Dillon Gabriel missed nobody, so only the game's other misses can say whether the feed scores them."""
    proc, _ = cle_bal
    miss = _ATTEMPT & ~pl.col("completion")
    misses = proc.plays_frame.filter(miss)["game_play_number"].to_list()
    scored = pl.col("game_play_number").is_in(misses[: round(share * len(misses))])
    plays = proc.plays_frame.with_columns(cp=pl.when(_ATTEMPT & (~miss | scored)).then(0.6))
    assert (_passers(proc.create_box_score(plays))["D.Gabriel"]["CPOE"] is not None) is published


def test_a_frame_without_a_miss_publishes_no_cpoe(cle_bal):
    """No miss is no evidence that the feed scores them (a short ``?span=`` box)."""
    proc, _ = cle_bal
    plays = proc.plays_frame.filter(~(_ATTEMPT & ~pl.col("completion")))
    passers = _passers(proc.create_box_score(plays))
    assert passers["D.Gabriel"]["Att"] == passers["D.Gabriel"]["Comp"] == 3
    assert {r["CPOE"] for r in passers.values()} == {None}


def test_a_passer_who_only_took_sacks_has_no_expected_rate(cle_bal):
    proc, _ = cle_bal
    gabriel = pl.col("passer_player_name") == "D.Gabriel"
    scored = proc.plays_frame.with_columns(cp=pl.when(_ATTEMPT & ~gabriel.fill_null(False)).then(0.6))
    only_sacks = scored.with_columns(
        pass_attempt=pl.col("pass_attempt") & ~gabriel.fill_null(False),
        completion=pl.col("completion") & ~gabriel.fill_null(False),
    )
    row = _passers(proc.create_box_score(only_sacks))["D.Gabriel"]
    assert (row["Att"], row["CompPct"]) == (0, 0)
    assert (row["xCompPct"], row["CPOE"]) == (None, None)


@pytest.mark.parametrize(
    "name, kind, returner, yards",
    [
        # "Jamal Agnew 102 Yrd KO Return TWO-POINT CONVERSION ATTEMPT. ..."
        ("summary_401326132_trimmed.json.gz", "kick", "J.Agnew", 102),
        # "Steven Sims Jr. 91 Yrd KO Return D.Hopkins extra point is GOOD, ..."
        ("era_play_order/summary_401127996_trimmed.json.gz", "kick", "S.Sims", 91),
        # "Jarvis Landry 69 Yrd Punt Return A.Franks extra point is GOOD, ..."
        ("era_play_order/summary_400791544_trimmed.json.gz", "punt", "J.Landry", 69),
    ],
)
def test_a_return_touchdown_in_the_short_text_reaches_the_special_teams_box(name, kind, returner, yards):
    """ESPN rewrites most return touchdowns from 2014 to the scoring-summary text, which named no returner, so the box
    dropped the return: the published seasons 2015-2022 kept 5 of the 117 nflverse counts."""
    plays, _ = _process(int(name.split("_")[-2]), name)
    box = create_usage_box(plays, league="nfl")
    (mine,) = [r for r in box["st_returners"] if r["player_name"] == returner]
    assert mine[f"{kind}_return_tds"] == 1 and mine[f"{kind}_return_long"] == yards
    team, allowed = f"{kind}_return_tds", "kickoff_return_tds_allowed" if kind == "kick" else "punt_return_tds_allowed"
    assert sum(r[team] for r in box["st_team"]) == sum(r[allowed] for r in box["st_team"]) == 1
    # the text names the returner only, and the first pass read him as the kicker or punter ("Jarvis Landry 69 Yrd")
    kickers = [r["player_name"] for s in ("st_kickers", "st_punters") for r in box[s]]
    assert kickers and not [n for n in kickers if n and ("Yd" in n or "Yrd" in n)]


def test_the_yd_kickoff_return_wording_names_no_kicker():
    """ESPN's other short wording ("Tony Pollard 100 Yd Kickoff Return"), on 401326132's play: the kicker's pattern
    reads the name before "Yd Kickoff", and named him "Jamal Agnew 102 Yd"."""
    with gzip.open(FIX / "summary_401326132_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        raw = fh.read()
    assert "Jamal Agnew 102 Yrd KO Return" in raw
    summary = json.loads(raw.replace("Jamal Agnew 102 Yrd KO Return", "Jamal Agnew 102 Yd Kickoff Return"))
    proc = mod.NFLPlayProcess(gameId=401326132, join_participants=False)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    box = create_usage_box(proc.plays_frame, league="nfl")
    assert [r["kick_return_tds"] for r in box["st_returners"] if r["player_name"] == "J.Agnew"] == [1]
    assert not [r for r in box["st_kickers"] if r["player_name"] and "Agnew" in r["player_name"]]


def test_an_nfl_punt_return_keeps_its_touchdown_under_the_punting_teams_type():
    """The NFL processor types a scoring punt without a possession change "Punt Team Fumble Recovery Touchdown":
    250911025, "O.Amey for 75 yards, TOUCHDOWN". Landry's return stands in, under that type."""
    plays, _ = _process(400791544, "era_play_order/summary_400791544_trimmed.json.gz")
    landry = (pl.col("type.text") == "Punt Return Touchdown") & pl.col("text").str.contains("Jarvis Landry 69")
    assert plays.filter(landry).height == 1
    plays = plays.with_columns(
        pl.when(landry).then(pl.lit("Punt Team Fumble Recovery Touchdown")).otherwise("type.text").alias("type.text")
    )
    box = create_usage_box(plays, league="nfl")
    assert [r["punt_return_tds"] for r in box["st_returners"] if r["player_name"] == "J.Landry"] == [1]
    assert sum(r["punt_return_tds_allowed"] for r in box["st_team"]) == 1


def test_a_touchdown_by_the_kicking_team_is_not_the_returners():
    """2010 GB @ DAL: McCann fumbles the kickoff return and Green Bay's Collins takes it in for 26 yards."""
    plays, _ = _process(301107009, "era_play_order/summary_301107009_trimmed.json.gz")
    box = create_usage_box(plays, league="nfl")
    assert [r["kick_returns"] > 0 for r in box["st_returners"] if r["player_name"] == "B.McCann"] == [True]
    assert sum(r["kick_return_tds"] for r in box["st_returners"]) == 0
    assert sum(r["kick_return_tds"] + r["kickoff_return_tds_allowed"] for r in box["st_team"]) == 0
    crosby = [r for r in box["st_kickers"] if r["player_name"] == "M.Crosby"]
    assert [(r["kickoff_returns_allowed"] > 0, r["kickoff_return_tds_allowed"]) for r in crosby] == [(True, 0)]


def _landry(text: str) -> tuple[pl.DataFrame, dict]:
    """2015 MIA @ WSH with the text of Landry's 69-yard return touchdown replaced."""
    with gzip.open(FIX / "era_play_order" / "summary_400791544_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    plays = [p for d in summary["drives"]["previous"] for p in d["plays"] if "69 Yrd Punt Return" in p.get("text", "")]
    assert len(plays) == 1
    plays[0]["text"] = text
    proc = mod.NFLPlayProcess(gameId=400791544, join_participants=False)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame, create_usage_box(proc.plays_frame, league="nfl")


def test_a_muffed_punt_the_punting_team_scores_is_no_return_touchdown():
    """The shape of 2019 NYJ @ NE (401127861), where Olszewski's muff was his published return touchdown."""
    _, box = _landry(
        "T.Way punts 54 yards to MIA 31, Center-N.Sundberg. J.Landry MUFFS catch, touched at MIA 8, "
        "RECOVERED by WAS-T.Robinson at MIA 0. TOUCHDOWN."
    )
    assert [r["punt_returns_allowed"] > 0 for r in box["st_punters"] if r["player_name"] == "T.Way"] == [True]
    assert sum(r["punt_return_tds_allowed"] for r in box["st_punters"]) == 0
    assert sum(r["punt_return_tds"] for r in box["st_returners"]) == 0
    assert sum(r["punt_return_tds"] + r["punt_return_tds_allowed"] for r in box["st_team"]) == 0


def test_a_short_text_punt_keeps_its_length():
    """nflverse has this punt at 54 yards from its own 15. ESPN's start is the return length (69), so the spot comes
    from the snap before; without the length the return alone came off the net."""
    plays, _ = _process(400791544, "era_play_order/summary_400791544_trimmed.json.gz")
    landry = plays.filter(pl.col("text").str.contains("Yrd Punt Return"))
    assert landry["yds_punted"].to_list() == [54]


def test_a_blocked_extra_point_does_not_block_the_punt():
    """2016 DET (400874641): "Andre Roberts 55 Yrd Punt Return M.Prater extra point is Blocked (S.Marks)"; that game
    is not a fixture, so its try is put on Landry's return."""
    plays, _ = _landry("Jarvis Landry 69 Yrd Punt Return A.Franks extra point is Blocked (S.Marks), Center-J.Denney.")
    landry = plays.filter(pl.col("text").str.contains("Yrd Punt Return"))
    assert landry["punt_blocked"].to_list() == [False] and landry["yds_punt_return"].to_list() == [69]


def test_a_fumbled_try_does_not_cancel_the_return_touchdown():
    _, box = _landry(
        "Jarvis Landry 69 Yrd Punt Return TWO-POINT CONVERSION ATTEMPT. FUMBLES (Aborted), RECOVERED by WAS-T.Robinson."
    )
    assert sum(r["punt_return_tds"] for r in box["st_returners"]) == 1
