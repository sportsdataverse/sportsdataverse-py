"""CFB-side Fox adapter: geometry, drive regrouping, no-coverage and dispatch. Zero network."""

from __future__ import annotations

import copy
import json
import pathlib

import polars as pl
import pytest

from sportsdataverse.cfb.fox_pbp.to_espn_summary import (
    ESPN_PLAY_TYPES,
    _fox_adapter,
    _fox_cfb_to_espn_summary,
    _resolve_fox_event_id,
)
from sportsdataverse.football.sources.contract import _validate_summary
from sportsdataverse.football.sources.dispatch import SourceUnavailable, _process_game

FIXTURES = pathlib.Path(__file__).resolve().parents[1] / "fixtures" / "fox"
ROW = {
    "espn_event_id": "401856679",
    "season": 2026,
    "season_type": 2,
    "week": 2,
    "home_espn_team_id": "130",  # Michigan
    "away_espn_team_id": "201",  # Oklahoma
}


def _load(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


class _Ctx:
    def __init__(self, payload=None, idmap_row=None, odds_override=None):
        self.payload = payload
        self.idmap_row = idmap_row
        self.participants = None
        self.odds_override = odds_override


@pytest.fixture(scope="module")
def final():
    return _load("fox_cfb_401856679.json")


@pytest.fixture(scope="module")
def adapted(final):
    return _fox_cfb_to_espn_summary(final, ROW)


def _plays(summary):
    drives = summary["drives"]
    groupings = list(drives["previous"]) + ([drives["current"]] if drives.get("current") else [])
    return [p for d in groupings for p in d["plays"]]


def test_the_adapted_summary_satisfies_the_contract(adapted):
    summary, _ = adapted
    report = _validate_summary(summary, "cfb")
    assert report.ok, (report.missing, report.invalid)
    assert report.gop_ok, report.gop_missing
    assert report.n_plays > 150


def test_every_emitted_type_id_is_in_the_espn_college_vocabulary(adapted):
    summary, _ = adapted
    for play in _plays(summary):
        assert play["type"]["id"] in ESPN_PLAY_TYPES
        assert play["type"]["text"] == ESPN_PLAY_TYPES[play["type"]["id"]][0]
        assert "abbreviation" in play["type"]  # Game on Paper bracket-reads it


def test_field_position_is_absolute_not_yards_to_goal(adapted):
    """The defect in the shipped ``cfb_pbp_fox``: it reads ``yardStart`` as yards-to-goal, which
    mirrors the field on every away-offense play (50.0% / 53.7% of spots right)."""
    summary, _ = adapted
    home = ROW["home_espn_team_id"]
    scrimmage = [p for p in _plays(summary) if p["start"]["down"] and p["start"]["yardLine"] is not None]
    home_rows = [p for p in scrimmage if str(p["start"]["team"]["id"]) == home]
    away_rows = [p for p in scrimmage if str(p["start"]["team"]["id"]) != home]
    assert home_rows and away_rows
    assert all(p["start"]["yardsToEndzone"] == 100 - p["start"]["yardLine"] for p in home_rows)
    assert all(p["start"]["yardsToEndzone"] == p["start"]["yardLine"] for p in away_rows)


def test_a_row_grouped_with_the_possession_that_just_ended_is_flipped(adapted):
    """Fox files the receiving team's first stoppage under the punting team's drive; taking the
    group's team there put the ball 98 yards from where it was (6.1 EPA on the punt)."""
    summary, notes = adapted
    assert any("possession flipped" in n for n in notes)
    plays = _plays(summary)
    punts = [(i, p) for i, p in enumerate(plays) if p["type"]["id"] == "52"]
    assert punts
    for index, punt in punts:
        nxt = next((p for p in plays[index + 1 :] if p["type"]["id"] not in ("2", "21", "65", "66", "74", "75")), None)
        if nxt is not None:
            assert str(nxt["start"]["team"]["id"]) != str(punt["start"]["team"]["id"])


def test_a_made_field_goal_ends_where_it_was_kicked_from(adapted):
    summary, _ = adapted
    made = [p for p in _plays(summary) if p["type"]["id"] == "59"]
    assert made
    for play in made:
        assert play["end"]["yardsToEndzone"] == play["start"]["yardsToEndzone"]
        assert play["end"]["down"] == -1


def test_an_fcs_hosted_game_hands_over_by_shape():
    """Fox, CBS and Yahoo all serve FCS-hosted games as HTTP 200 with no plays, in every era."""
    payload = _load("fox_cfb_no_coverage.json")
    meta = _load("fox_cfb_no_coverage_meta.json")
    assert payload["header"]["leftTeam"]["name"], "the fixture must carry a real header"
    with pytest.raises(SourceUnavailable, match="carries no play-by-play"):
        _fox_adapter("cfb", 0, _Ctx(payload=payload, idmap_row={**ROW, "espn_event_id": "0"}))
    assert meta["n_plays"] == 0


def test_the_crosswalk_is_the_only_fallback_and_never_invents_an_id(monkeypatch):
    assert _resolve_fox_event_id("401856679", {"fox_event_id": "43065"}) == ("43065", "idmap")
    import sportsdataverse.cfb.fox_pbp.to_espn_summary as module

    monkeypatch.setattr(module, "_crosswalk_fox_id", lambda espn_id, seasons: None)
    assert _resolve_fox_event_id("401856679", {"season": 2026})[0] is None
    with pytest.raises(SourceUnavailable, match="not computable"):
        _fox_adapter("cfb", 401856679, _Ctx(idmap_row={"season": 2026}))


def test_dispatch_serves_the_game_from_fox(final):
    served = _process_game(
        "cfb",
        int(ROW["espn_event_id"]),
        source="fox",
        fallthrough=False,
        payloads={"fox": final},
        idmap_row=ROW,
        odds_override={"gameSpread": 5.5, "overUnder": 43.5, "homeFavorite": False, "gameSpreadAvailable": True},
    )
    assert served.provenance["served"] == "fox"
    assert served.provenance["contract"]["ok"]
    assert served.provenance["lossy_columns"]
    assert served.plays_frame.height > 150
    assert served.plays_frame["EPA"].null_count() < served.plays_frame.height


#: supp-012: observed 2026-10-11 against ESPN's own summary of 401856679 (164 / 164 plays, 137 paired):
#: agreement type.* .9781, rush .9854, start.yardLine / end.pos_team.id / pass / td_play 1.0; corr
#: EP_start .9996, EP_end .9719, EPA .9380, wp_before .9996, wp_after .9964 (.9987 since EX-3.4-b, PR #834).
#: Floors, never lowered.
ESPN_REFERENCE_PINNED = {
    "paired_share": 0.95,
    "agreement": {
        "type.id": 0.97,
        "type.text": 0.97,
        "type.abbreviation": 0.97,
        "start.yardLine": 0.99,
        "end.pos_team.id": 0.99,
        "rush": 0.98,
        "pass": 0.99,
        "td_play": 0.99,
    },
    "correlation": {"EP_start": 0.999, "EP_end": 0.97, "EPA": 0.93, "wp_before": 0.999, "wp_after": 0.995},
}


def test_fox_cfb_espn_reference_parity(final):
    """Fox CFB vs the ESPN summary of the same game (supp-012): per-play floors, as the CBS/Yahoo gates pin."""
    from tests.football.sources._espn_reference import espn_reference_report

    odds = {"gameSpread": 5.5, "overUnder": 43.5, "homeFavorite": False, "gameSpreadAvailable": True}
    report = espn_reference_report("cfb", int(ROW["espn_event_id"]), "fox", final, ROW, odds)
    assert report.check(ESPN_REFERENCE_PINNED) == [], report.gates()
    print("FOX_CFB_ESPN_REFERENCE_OK", report.gates()["paired_share"])


#: How a pandas-built id-map row carries a missing team id: NaN is truthy, ``pandas.NA`` raises on truthiness.
_MISSING_IDS = pytest.mark.parametrize(
    "missing", [float("nan"), __import__("pandas").NA, None, ""], ids=["nan", "pd_na", "none", "blank"]
)


@_MISSING_IDS
def test_a_missing_team_id_hands_over_whatever_form_it_takes(final, missing):
    """The guard tested raw truthiness: NaN passed (and failed later in the summary), pandas.NA raised."""
    with pytest.raises(SourceUnavailable, match="no ESPN team ids"):
        _fox_adapter("cfb", 401856679, _Ctx(payload=final, idmap_row={**ROW, "home_espn_team_id": missing}))


def test_a_fox_spike_is_an_incomplete_attempt_by_its_passer(final):
    # Fox marks a spike with a PASS event and "X spikes the ball." (2026 raw: 116 CFB rows); one fixture
    # incompletion rewritten into that form, through the adapter and the processor
    payload = copy.deepcopy(final)
    play = payload["pbp"]["sections"][0]["groups"][0]["plays"][4]
    play["playDescription"] = "J.Mateer spikes the ball."
    play["modalPlay"]["play"]["events"] = [{"leftToRight": True, "text": "PASS", "yardEnd": 47, "yardStart": 47}]
    served = _process_game(
        "cfb",
        int(ROW["espn_event_id"]),
        source="fox",
        fallthrough=False,
        payloads={"fox": payload},
        idmap_row=ROW,
        odds_override={"gameSpread": 5.5, "overUnder": 43.5, "homeFavorite": False, "gameSpreadAvailable": True},
    )
    spike = served.plays_frame.filter(pl.col("text") == "J.Mateer spikes the ball.")
    assert spike.height == 1
    row = spike.row(0, named=True)
    assert (row["type.text"], row["completion"], row["pass_attempt"], row["statYardage"]) == (
        "Pass Incompletion",
        False,
        True,
        0,
    )
    assert (row["qb_spike"], row["passer_player_name"]) == (True, "J.Mateer")


def test_an_event_less_spike_is_still_an_incompletion():
    from sportsdataverse.football.fox_common import _classify

    play = {"title": "1st & 10 · GT 40", "playDescription": "GT spikes the ball."}
    assert _classify(play, [], "home", {"GT": "home"}, 2)[0] == "3"  # not "2", the End Period type


def test_fox_foul_yards_read_the_enforced_distance(final):
    # Fox's half-distance face mask ("(15 Yards), 4 yards, accepted") and a play with an accepted and a declined
    # foul: the processor reads the enforced yards (2026 raw forms; no ESPN season writes either)
    payload = copy.deepcopy(final)
    plays = payload["pbp"]["sections"][0]["groups"][0]["plays"]
    face_mask = "J.Mateer rushed for 2 yards. Tackled by F.Boucard at MICH 7. PENALTY on MICH-F.Boucard, Face Mask (15 Yards), 4 yards, accepted."
    two_fouls = (
        "J.Mateer rushed for 3 yards. PENALTY on OKLA-L.Reichert, Offensive Holding, 10 yards, accepted. PENALTY on "
        "OKLA-Z.Owens, Offensive Holding, 10 yards, declined. No Play."
    )
    # Fox states yards on the declined foul too; listed first with other yards, it is not the one enforced
    declined_first = (
        "J.Mateer steps back to pass. Pass incomplete. PENALTY on MICH-A.Back, Illegal Contact, 5 yards, declined. "
        "PENALTY on MICH-B.Back, Roughing the Passer, 15 yards, accepted."
    )
    # CBS writes the same two fouls without the commas
    cbs = (
        "J.Mateer steps back to pass. Pass incomplete. PENALTY on MICH-A.Back Illegal Contact 5 yards declined. "
        "PENALTY on MICH-B.Back Roughing the Passer 15 yards accepted."
    )
    plays[1]["playDescription"], plays[2]["playDescription"] = face_mask, two_fouls
    plays[3]["playDescription"], plays[4]["playDescription"] = declined_first, cbs
    served = _process_game(
        "cfb",
        int(ROW["espn_event_id"]),
        source="fox",
        fallthrough=False,
        payloads={"fox": payload},
        idmap_row=ROW,
        odds_override={"gameSpread": 5.5, "overUnder": 43.5, "homeFavorite": False, "gameSpreadAvailable": True},
    )
    frame = served.plays_frame
    texts = (face_mask, two_fouls, declined_first, cbs)
    yards = {t: frame.filter(pl.col("text") == t)["yds_penalty"].to_list() for t in texts}
    assert [abs(v[0]) for v in yards.values()] == [4, 10, 15, 15]


def test_a_call_the_replay_overturned_is_read_from_the_ruling(final):
    # Fox writes "<call>. The Replay Official reviewed X and the play was overturned. <ruling>" (2026 raw: 636 CFB
    # rows). The ruling is the play, and Fox's event can be the call's: 43685's spike that stood as a lost fumble
    # (PASS + RET events), 43663's incompletion that stood as a catch (an INC event)
    payload = copy.deepcopy(final)
    plays = payload["pbp"]["sections"][0]["groups"][0]["plays"]
    spike = (
        "J.Mateer spikes the ball. The Replay Official reviewed the fumble and the play was overturned. J.Mateer "
        "rushed for -1 yards. J.Mateer FUMBLES. Fumble RECOVERED by MICH-J.Williams at OKLA 46."
    )
    catch = (
        "J.Mateer steps back to pass. Pass incomplete intended for I.Sategna. The Replay Official reviewed the pass "
        "completion and the play was overturned. J.Mateer pass complete. Catch made by I.Sategna for 6 yards. "
        "Tackled by MICH at OKLA 41."
    )
    plays[4]["playDescription"] = spike
    plays[4]["modalPlay"]["play"]["events"] = [
        {"leftToRight": True, "text": "PASS", "yardStart": 47, "yardEnd": 46},
        {"leftToRight": True, "text": "RET", "yardStart": 46, "yardEnd": 46},
    ]
    plays[1]["playDescription"] = catch
    plays[1]["modalPlay"]["play"]["events"] = [{"leftToRight": True, "text": "INC", "yardStart": 35}]
    summary, _ = _fox_cfb_to_espn_summary(payload, ROW)
    by_call = {p["text"].split("(Original Play: ")[-1]: p for p in _plays(summary) if "CALL OVERTURNED" in p["text"]}
    lost = by_call["J.Mateer spikes the ball.)"]
    assert lost["text"].startswith("J.Mateer rushed for -1 yards.")  # ESPN's form: the ruling, then the call
    assert lost["type"]["id"] == "29"  # Fumble Recovery (Opponent), not the spike's incompletion
    caught = by_call["J.Mateer steps back to pass. Pass incomplete intended for I.Sategna.)"]
    assert (caught["type"]["id"], caught["statYardage"]) == ("24", 6)
    served = _process_game(
        "cfb",
        int(ROW["espn_event_id"]),
        source="fox",
        fallthrough=False,
        payloads={"fox": payload},
        idmap_row=ROW,
        odds_override={"gameSpread": 5.5, "overUnder": 43.5, "homeFavorite": False, "gameSpreadAvailable": True},
    )
    row = served.plays_frame.filter(pl.col("text") == lost["text"]).row(0, named=True)
    # the processor reads the ruling too: no spike, a lost fumble
    assert (row["qb_spike"], row["fumble_vec"], row["pass_attempt"]) == (False, True, False)


def test_a_reversal_keeps_the_calls_no_play_when_the_ruling_restates_its_foul():
    from sportsdataverse.football.fox_common import _overturned

    # 2026 game 43898: the ruling restates the accepted Roughing the Passer but drops "No Play." -- the
    # interception stays wiped and the offense keeps the ball
    foul = "PENALTY on SCAR-T.Pikes, Roughing the Passer, 15 yards, accepted."
    text = (
        f"J.Mateer pass INTERCEPTED at OKLA 22. {foul} No Play. The Replay Official reviewed the targeting and the "
        f"play was overturned. J.Mateer pass INTERCEPTED at OKLA 22. {foul}"
    )
    assert _overturned(text, "cfb")[0].endswith("accepted. No Play.")
    # the restatement is compared without case
    assert _overturned(text[::-1].replace("accepted"[::-1], "ACCEPTED"[::-1], 1)[::-1], "cfb")[0].endswith("No Play.")
    # every foul is read: a declined one listed before the restated accepted foul does not hide it
    declined = "PENALTY on SCAR-A.Back, Illegal Contact, 5 yards, declined."
    assert _overturned(text.replace(f"22. {foul}", f"22. {declined} {foul}"), "cfb")[0].endswith("accepted. No Play.")
    # a ruling that removed the call's foul stands as ruled (2026 game 43992: the call keeps the foul, the ruling drops it)
    removed = text.rsplit(f" {foul}", 1)[0]
    assert _overturned(removed, "cfb")[0] == "J.Mateer pass INTERCEPTED at OKLA 22."
    # an upheld review is left as Fox wrote it
    upheld = "A.Back rushed for 2 yards. The Replay Official reviewed the spot and the play was upheld."
    assert _overturned(upheld, "cfb") == (upheld, upheld, "")


def test_a_coach_challenge_and_a_touchdown_the_ruling_took_away():
    from sportsdataverse.football.fox_common import _overturned, _ruled_play

    # a coach's challenge reads the same way (2026: 4 CFB and 56 NFL rows)
    challenged = (
        "A.Back rushed for 3 yards. MICH challenged the fumble and the play was overturned. A.Back rushed for 3 "
        "yards. A.Back FUMBLES. Fumble RECOVERED by MICH-B.Back at OKLA 40."
    )
    ruling, written, call = _overturned(challenged, "cfb")
    assert (call, written.startswith(ruling)) == ("A.Back rushed for 3 yards.", True)
    # 43557: the call's TD event, on a ruling of "rushed for 6 yards ... at SAC 1", is a 6-yard rush, not a score
    assert _ruled_play("A.Dendy rushed for 6 yards. Tackled by SAC at SAC 1.", "68", 7) == ("5", 6)
    # 43109: an incompletion the ruling made a touchdown takes the ruling's yards, not the call's 0
    assert _ruled_play("J.Curtis pass complete. Catch made by W.Taylor for 19 yards. TOUCHDOWN.", "67", 0) == ("67", 19)
    # a run the ruling keeps a run takes the ruling's gain, not the call's event
    assert _ruled_play("R.Robinson rushed for 4 yards. Tackled by CHAR at UAB 48.", "5", 6) == ("5", 4)
    # 43591: a punt the ruling states as a run is the run
    assert _ruled_play("J.Gregg rushed for -14 yards. Tackled by MICH at OKLA 30.", "52", 0) == ("5", -14)
    # 43898: a kick reversed to the kicking team's foul is kicked again
    onside = (
        "T.Sandell kicks onside from OKLA 35 to OKLA 45. RECOVERED by J.Jordan. The Replay Official reviewed the kick "
        "touched and the play was overturned. PENALTY on OKLA-J.Nesta, Illegal Crackback, 5 yards, accepted."
    )
    assert _overturned(onside, "cfb")[0].endswith("accepted. No Play.")


@pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")
def test_a_college_game_in_the_nfls_wording_keeps_the_college_penalty_rule(final, monkeypatch):
    """Fox writes "PENALTY on FSU-..., 10 yards, accepted" in college too; three-letter codes read like the NFL's."""
    from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
    from sportsdataverse.cfb.cfb_situational_stats import create_situational_stats
    from sportsdataverse.nfl import nfl_pbp

    def nfl_rule(frame):
        raise AssertionError("a college frame was counted by the NFL rule")

    monkeypatch.setattr(nfl_pbp, "_nfl_enforced_fouls", nfl_rule)
    fox = json.loads(json.dumps(final).replace("OKLA", "OKL").replace("MICH", "MIC"))
    proc = CFBPlayProcess(gameId=401856679, join_participants=False)
    proc.espn_cfb_pbp(summary=_fox_cfb_to_espn_summary(fox, ROW)[0])
    box = proc.run_processing_pipeline()["advBoxScore"]["team"]
    assert proc.plays_frame["text"].str.contains(r"PENALTY on (?:OKL|MIC)-").any()
    teams = create_situational_stats(proc.plays_frame, "130", "201")["teams"]
    for row in box:
        assert teams[str(row["pos_team"])]["penalties_situational"]["accepted"] == row["penalties"]
