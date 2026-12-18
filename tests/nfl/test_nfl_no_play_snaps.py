"""A snap a penalty wiped out ("No Play") is no snap; its penalty and EPA stay."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.espn_nflverse_view import _kicker_has_the_ball
from sportsdataverse.nfl.nfl_pbp import NFLPlayProcess, _end_spot_from_next_snap, _nfl_no_play

_FIXTURES = Path(__file__).parent / "fixtures"
_HOLD = "PENALTY on SF-J.Staley, Offensive Holding, 10 yards, enforced at OAK 7"


@pytest.mark.parametrize(
    ("text", "espn_type", "scoring", "season", "wiped"),
    [
        (f"A.Dixon left guard for 16 yards. {_HOLD} - No Play.", "Rush", False, 2022, True),
        (f"{_HOLD} - No Play.", "Penalty", False, 2010, True),
        # only the touchdown is taken back: "A.Dixon credited with 9-yard rush"
        (f"A.Dixon left guard for 16 yards, TOUCHDOWN NULLIFIED by Penalty. {_HOLD}.", "Rush", False, 2010, False),
        (
            f"A.Dixon left guard for 16 yards. {_HOLD}. No player announced (mic not working)",
            "Rush",
            False,
            2010,
            False,
        ),
        # a kick is taken back whole, marker or not (2902010222447)
        (f"J.Reed 27 yard field goal is GOOD, NULLIFIED by Penalty. {_HOLD}.", "Field Goal Good", False, 2008, True),
        # the foul told before the reversal isn't told again after it
        (
            f"Pass for 9. {_HOLD} - No Play. The play was REVERSED. Pass for 4 yards.",
            "Pass Reception",
            False,
            2022,
            False,
        ),
        # the try's no-play, on the touchdown's row
        (
            f"5 yards, TOUCHDOWN. C.Santos extra point is GOOD. {_HOLD} - No Play.",
            "Passing Touchdown",
            True,
            2014,
            False,
        ),
        # a false start and the snap after it on one row, September 2012
        ("PENALTY on SD, False Start, 5 yards - No Play. R.Brown to OAK 6 for 2 yards", "Rush", False, 2012, False),
        ("R.Brown to OAK 6 for 2 yards. PENALTY on SD, False Start, 5 yards - No Play.", "Rush", False, 2022, True),
        ("A.Dixon left guard for 16 yards.", "Rush", False, 2022, False),
        (None, "Rush", False, 2004, False),
    ],
)
def test_no_play(text, espn_type, scoring, season, wiped):
    row = {"text": text, "orig_play_type": espn_type, "scoringPlay": scoring, "season": season, "end.down": 2}
    frame = pl.DataFrame([row], schema_overrides={"text": pl.String})
    assert frame.select(_nfl_no_play()).item() is wiped


def _plays(changes: dict | None = None) -> pl.DataFrame:
    """NYJ-PHI 2021, with ``{play id: {field: value}}`` written over ESPN's plays (a dict value is merged)."""
    raw = (_FIXTURES / "kickoff_misfiled_401326517_trimmed.json.gz").read_bytes()
    summary = json.loads(gzip.decompress(raw))
    for play in (p for drive in summary["drives"]["previous"] for p in drive["plays"]):
        for field, value in (changes or {}).get(play["id"], {}).items():
            play[field] = {**play[field], **value} if isinstance(value, dict) else value
    proc = NFLPlayProcess(gameId=401326517)
    proc.espn_nfl_pbp(summary=summary)
    return pl.DataFrame(proc.run_processing_pipeline()["plays"], infer_schema_length=None)


def test_a_wiped_out_snap_keeps_its_penalty_and_epa():
    plays = _plays()
    wiped = plays.filter(pl.col("penalty_no_play"))
    assert wiped["orig_play_type"].to_list() == [
        "Penalty",
        "Sack",
        "Rush",
        "Penalty",
        "Pass Incompletion",
        "Penalty",
        "Pass Reception",
    ]
    assert set(wiped["type.text"]) == {"Penalty"}
    assert (
        not wiped.select(pl.any_horizontal("scrimmage_play", "rush", "pass", "pass_attempt", "sack")).to_series().any()
    )
    assert wiped["penalty_flag"].all() and wiped["EPA"].is_not_null().all()
    assert wiped["EPA_penalty"].to_list() == wiped["EPA"].to_list()
    assert (wiped["EPA"].abs() > 0.1).all()  # only a try or a kickoff gains nothing


def test_a_safety_the_foul_gave_scores_but_is_no_snap():
    """3311100103300: "... Offensive Holding, 1 yard, enforced in End Zone, SAFETY - No Play."."""
    text = "R.Fitzpatrick pass short right. PENALTY on PHI, Offensive Holding, 1 yard, enforced in End Zone, SAFETY - No Play."
    plays = _plays({"4013265171298": {"type": {"id": "20", "text": "Safety"}, "text": text, "scoringPlay": True}})
    row = plays.filter(pl.col("id") == 4013265171298).row(0, named=True)
    assert row["type.text"] == "Safety" and row["safety"] is True and row["penalty_no_play"] is True
    assert row["scrimmage_play"] is False


def test_a_wiped_out_kick_ends_where_the_offense_snaps_next():
    """400951576716: ESPN ends a nullified good kick 95 from the goal; the next snap is from the 5."""
    spot = {"start.team.id": 1, "end.pos_team.id": 1, "start.pos_team.id": 1, "game_id": 1, "half": 1}
    rows = [
        {**spot, "type.text": "Field Goal Good", "text": "field goal is GOOD", "start.yardsToEndzone": 10},
        {**spot, "type.text": "Rush", "text": "runs", "start.yardsToEndzone": 5},
    ]
    # kicked again: ESPN starts a field goal at the kick spot, and its yard line is the line of scrimmage
    again = {**spot, "type.text": "Field Goal Good", "text": "field goal is GOOD", "start.yardsToEndzone": 13}
    assert _ends(rows, wiped=True) == 5 and _ends(rows, wiped=False) == 95
    assert _ends([rows[0], again], wiped=True) == 5 and _ends([rows[0], again], wiped=False) == 95
    # and so is the one after it, when ESPN typed that "Penalty" (3010240262412)
    twice = {**again, "type.text": "Penalty", "text": "27 yard field goal is GOOD, NULLIFIED by Penalty", "foul": True}
    assert _ends([rows[0], twice], wiped=True) == 5
    # a kick the other team takes over after is its punt, not a kick to run again
    punt = {**rows[0], "type.text": "Punt", "text": "punts 50 yards", "end.pos_team.id": 2}
    assert _ends([punt, {**rows[1], "start.pos_team.id": 2}], wiped=True) == 95
    # ESPN types most of them "Penalty" (4008745092319)
    typed = {**rows[0], "type.text": "Penalty", "text": "27 yard field goal is GOOD, NULLIFIED by Penalty"}
    assert _ends([typed, again], wiped=True) == 5


def _ends(rows: list[dict], *, wiped: bool) -> int:
    """Where the first of two snaps ends when ESPN says 95 yards from the goal."""
    snaps = []
    for i, row in enumerate(rows):
        clock = {f"{side}.{c}": 900 - i for side in ("start", "end") for c in ("TimeSecsRem", "adj_TimeSecsRem")}
        ids = {
            "id": i,
            "sequenceNumber": i,
            "statYardage": 0,
            "scoringPlay": False,
            "penalty_no_play": wiped and (i == 0 or row.get("foul", False)),
        }
        snaps.append({**row, **clock, **ids, "start.yard": 5, "end.yardsToEndzone": 95})
    return _end_spot_from_next_snap(pl.DataFrame(snaps))["end.yardsToEndzone"][0]


def test_a_play_that_stands_is_not_cut_at_another_snaps_foul():
    """3209160194017: Nicks caught 50 yards; the false start told after it belongs to the next snap."""
    plays = _plays()
    catch = plays.filter((pl.col("type.text") == "Pass Reception") & (pl.col("penalty_flag") == False)).row(
        0, named=True
    )  # noqa: E712
    side = catch["homeTeamAbbrev"] if catch["pos_team"] == catch["homeTeamId"] else catch["awayTeamAbbrev"]
    spot = 100 - catch["start.yardsToEndzone"]
    foul = f" PENALTY on {side}-X.Yz, Offensive Holding, 5 yards, enforced at {side} {spot}"
    cut = _plays({str(catch["id"]): {"text": catch["text"] + foul + "."}})
    told = _plays(
        {str(catch["id"]): {"text": catch["text"] + foul + " - No Play. The play was REVERSED. " + catch["text"]}}
    )
    yards = [p.filter(pl.col("id") == catch["id"])["yds_receiving"].item() for p in (plays, cut, told)]
    assert yards == [catch["yds_receiving"], 0, catch["yds_receiving"]]


def _wiped(text: str, espn_type: str, **fields) -> dict:
    """NYJ-PHI's wiped-out sack (4013265171298), told another way."""
    play = {"type": {"id": "0", "text": espn_type}, "text": text, "scoringPlay": False, **fields}
    return _plays({"4013265171298": play}).filter(pl.col("id") == 4013265171298).row(0, named=True)


def test_a_wiped_out_good_kick_is_followed_by_the_next_snap():
    """4010309311632: a good kick a foul took back scored nothing, so the next snap's down is where it ends."""
    text = "(Field Goal formation) J.Elliott 27 yard field goal is GOOD, NULLIFIED by Penalty. "
    text += "PENALTY on NYJ-X.Yz, Face Mask, 15 yards, enforced at PHI 39 - No Play."
    row = _wiped(text, "Field Goal Good", end={"down": 4, "distance": 25})
    assert (row["end.down"], row["end.distance"]) == (1, 10)
    assert row["type.text"] == "Penalty" and not row["fg_attempt"]


def test_a_wiped_out_kick_at_the_gun_is_kicked_again_from_its_spot():
    """4013261274615: the clock reads 0:00, but the foul gives another snap, so the half isn't over."""
    text = "J.Elliott 47 yard field goal is No Good. PENALTY on NYJ-X.Yz, Defensive Offside, 5 yards, enforced at PHI 39 - No Play."
    out = {"clock": {"displayValue": "0:00"}}
    kick = {"type": {"text": "Field Goal Missed"}, "text": text, "start": {"yardsToEndzone": 69}, **out}
    later = {str(i): out for i in (4013265171328,)}
    row = _plays({"4013265171298": kick, **later}).filter(pl.col("id") == 4013265171298).row(0, named=True)
    # ESPN starts a kick 8 yards behind the line of scrimmage, which its yard line has (61)
    assert row["start.yardsToEndzone"] == 61 and row["end.TimeSecsRem"] == 0
    assert (row["end.down"], row["end.yardsToEndzone"]) == (1, 46)


def test_a_wiped_out_play_at_the_gun_ends_its_half_only_when_no_snap_follows():
    foul = " PENALTY on NYJ-X.Yz, Defensive Offside, 5 yards, enforced at NYJ 15 - No Play."
    miss = {"type": {"text": "Pass Incompletion"}, "text": "J.Hurts pass incomplete short right." + foul}
    out = {"clock": {"displayValue": "0:00"}}
    more = _plays({"4013265171906": miss, **dict.fromkeys(("4013265171935", "4013265171954", "4013265171969"), out)})
    assert more.filter(pl.col("id") == 4013265171906)["EP_end"].item() > 2  # from the 10
    run = {"text": "M.Carter up the middle to PHI 10 for 5 yards." + foul, "start": {"yardsToEndzone": 15}}
    last = _plays({"4013265171969": {**run, "end": {"yardsToEndzone": 10, "down": 1, "distance": 10}}})
    assert last.filter(pl.col("id") == 4013265171969)["EP_end"].item() < 0  # the 2nd half's snaps don't count


def test_a_wiped_out_punt_typed_penalty_starts_where_it_was_punted():
    """4016718372494: ESPN's start reads the punter's own 14 as 14 from the goal."""
    text = "A.Siposs punts 50 yards to NYJ 11. PENALTY on PHI-X.Yz, Player Out of Bounds on Kick, 5 yards, enforced at PHI 39 - No Play."
    assert _wiped(text, "Penalty", start={"yardsToEndzone": 39})["start.yardsToEndzone"] == 61


def test_a_wiped_out_kicks_length_gains_no_first_down():
    """4017729422789: a 5-yard foul on a 32-yard kick, 4th and 14."""
    text = "J.Elliott 32 yard field goal is GOOD, NULLIFIED by Penalty. "
    text += "PENALTY on NYJ-X.Yz, Too Many Men on Field, {} yards, enforced at NYJ 39 - No Play."
    short, long = (_wiped(text.format(n), "Field Goal Good", statYardage=32) for n in (5, 10))
    assert short["first_down_penalty"] is False and long["first_down_penalty"] is True


_TRY = "J.Elliott extra point is GOOD. PENALTY on PHI-X.Yz, Offensive Holding, 10 yards, enforced at NYJ 15 - No Play."
_KICKOFF = "J.Elliott kicks 65 yards from PHI 35 to NYJ 0. PENALTY on PHI, Offside on Free Kick, 5 yards - No Play."


@pytest.mark.parametrize(
    ("text", "espn_type", "down", "yards", "ep"),
    [
        (_TRY, "Extra Point Good", 0, 15, 0.92),  # 2510090141496
        (
            "(Kick formation) PENALTY on PHI-X.Yz, False Start, 5 yards - No Play.",
            "Penalty",
            2,
            15,
            0.92,
        ),  # 4008746013587
        (_TRY, "Penalty", 3, 15, 0.92),  # 4017728511290
        (
            "PENALTY on PHI-X.Yz, False Start, 5 yards, enforced at NYJ 2 - No Play.",
            "Penalty",
            0,
            2,
            0.92,
        ),  # 4018729943068
        (_KICKOFF, "Kickoff", 0, 65, None),  # 4005542622402: EP_start_touchback
        ("PENALTY on PHI-X.Yz, Delay of Game, 5 yards, enforced at PHI 35 - No Play.", "Penalty", 0, 65, -0.92),
        ("PENALTY on PHI-X.Yz, Offside on Free Kick, 5 yards - No Play.", "Penalty", 1, 71, 0.92),  # 2811090341686
    ],
)
def test_a_wiped_out_try_or_kickoff_is_run_again(text, espn_type, down, yards, ep):
    row = _wiped(text, espn_type, start={"down": down, "distance": 10, "yardsToEndzone": yards})
    assert row["type.text"] == "Penalty" and row["EPA"] == 0 and row["EPA_penalty"] == 0
    assert row["EP_start"] == row["EP_end"] == (row["EP_start_touchback"] if ep is None else ep)


def test_a_touchdown_whose_try_was_wiped_out_keeps_its_epa():
    """4005542932688: ESPN tells the try in the touchdown's row."""
    plays = _plays()
    td = plays.filter(pl.col("type.text") == "Passing Touchdown").row(0, named=True)
    foul = " PENALTY on PHI-X.Yz, False Start, 5 yards, enforced at NYJ 2 - No Play."
    row = _plays({str(td["id"]): {"text": td["text"] + foul}}).filter(pl.col("id") == td["id"]).row(0, named=True)
    assert row["type.text"] == "Passing Touchdown" and row["EPA"] == pytest.approx(td["EPA"], abs=0.5)


def test_a_two_point_try_replay_reversed_reads_the_last_ruling():
    """4011280321645: told as "ATTEMPT SUCCEEDS", reversed, told again as "ATTEMPT FAILS"; the touchdown scored 6."""
    td = _plays().filter(pl.col("type.text") == "Passing Touchdown").row(0, named=True)
    told = " TWO-POINT CONVERSION ATTEMPT. D.Haskins pass to J.Sprinkle is {}. ATTEMPT {}."
    text = td["text"].split(" J.Elliott")[0].split(" M.Ammendola")[0] + told.format("complete", "SUCCEEDS")
    text += " The Replay Official reviewed the pass completion ruling, and the play was REVERSED."
    text += told.format("incomplete", "FAILS")
    row = _plays({str(td["id"]): {"text": text}}).filter(pl.col("id") == td["id"]).row(0, named=True)
    assert row["two_point_conv_result"] == "failure" and row["EP_end"] == 6


def test_the_row_after_a_wiped_out_try_reads_its_value():
    """3210140213726 went to EPA -4.52, and timeout 4018729943107 kept an EP of 5.64, from the wiped-out try before it."""
    wiped = {"type": {"text": "Extra Point Good"}, "text": _TRY, "scoringPlay": False}
    wiped["start"] = {"down": 0, "yardsToEndzone": 15}
    timeout = {"type": {"text": "Timeout"}, "text": "Timeout #1 by NYJ at 06:38.", "scoringPlay": False}
    plays = _plays({"4013265171298": wiped, "4013265171328": timeout})
    row = plays.filter(pl.col("id") == 4013265171328).row(0, named=True)
    assert row["EP_start"] == row["EP_end"] == 0.92 and row["EPA"] == 0


@pytest.mark.parametrize("stoppage", [False, True])
@pytest.mark.parametrize(
    ("before", "espn_type", "text", "yards"),
    [
        (2312210290207, "Extra Point Good", _TRY, 15),
        (2312210290207, "Penalty", "PENALTY on DET-X.Yz, False Start, 5 yards, enforced at CAR 2 - No Play.", 2),
        (2312210290301, "Kickoff", _KICKOFF, 65),
    ],
)
def test_a_wiped_out_try_or_kickoff_moves_no_other_plays_win_probability(before, espn_type, text, yards, stoppage):
    """231221029 with one more try or kickoff before the first: 3010100063960, the good extra point after, had WPA -0.258."""

    def run(added: bool) -> pl.DataFrame:
        summary = json.loads(gzip.decompress((_FIXTURES / "summary_231221029_trimmed.json.gz").read_bytes()))
        drives = summary["drives"]["previous"]
        plays, i = next((d["plays"], i) for d in drives for i, p in enumerate(d["plays"]) if p["id"] == str(before))
        play = plays[i] = {**plays[i], "id": str(max(before, 2312210290299))}
        new = {**play, "id": str(int(play["id"]) - 3), "type": {"text": espn_type}, "text": text, "scoringPlay": False}
        new["start"] = {**play["start"], "down": 0, "yardsToEndzone": yards}
        new.pop("scoringType", None)
        timeout = {
            **new,
            "id": str(int(play["id"]) - 2),
            "type": {"text": "Official Timeout"},
            "text": "Official Timeout.",
        }
        plays[i:i] = [new, timeout][: 1 + stoppage] if added else []
        proc = NFLPlayProcess(gameId=231221029)
        proc.espn_nfl_pbp(summary=summary)
        proc.run_processing_pipeline()
        return proc.plays_frame.sort("game_play_number")

    play_id = max(before, 2312210290299)  # the try's id follows the touchdown's
    old, new = run(False), run(True)
    extra = new.join(old, on="id", how="anti")
    assert extra["type.text"].to_list() == ["Penalty", "Official Timeout"][: 1 + stoppage]
    assert extra["wpa"].to_list() == [0.0] * extra.height
    # it stands on the board of the try or kickoff that counts
    stands = new.filter(pl.col("id") == int(play_id)).row(0, named=True)
    for row in extra.filter((pl.col("type.text") == "Penalty") | (before == 2312210290207)).iter_rows(named=True):
        same = row["start.pos_team.id"] == stands["start.pos_team.id"]
        assert row["wp_before"] == pytest.approx(stands["wp_before"] if same else 1 - stands["wp_before"], abs=1e-6)
    both = old.join(new, on="id", suffix="_new")
    assert both.height == old.height
    for col in ("wp_before", "wp_after"):
        moved = both.filter((pl.col(col) - pl.col(f"{col}_new")).abs() > 1e-6)
        assert moved.is_empty(), moved.select("id", "type.text", col, f"{col}_new")


@pytest.mark.parametrize(
    ("fouls", "down", "distance", "first"),
    [
        # 4013263823688: ESPN's yards are -5, though the foul is on the defense
        ("PENALTY on NYJ-X.Yz, Defensive Offside, 5 yards, enforced at NYJ 40 - No Play.", 3, 1, True),
        ("PENALTY on NYJ-X.Yz, Defensive Offside, 5 yards, enforced at NYJ 40 - No Play.", 3, 6, False),
        ("PENALTY on PHI-X.Yz, False Start, 5 yards, enforced at NYJ 40 - No Play.", 3, 1, False),
        # 4017727574813: the second foul came after the play, the first one still moves the chains
        (
            "PENALTY on NYJ-X.Yz, Defensive Pass Interference, 38 yards, enforced at NYJ 40 - No Play."
            "PENALTY on NYJ, Unsportsmanlike Conduct, 1 yard, enforced between downs.",
            3,
            10,
            True,
        ),
    ],
)
def test_the_fouls_own_yards_give_a_wiped_out_play_its_first_down(fouls, down, distance, first):
    start = {"down": down, "distance": distance, "yardsToEndzone": 40}
    row = _wiped(f"J.Hurts pass incomplete short left. {fouls}", "Pass Incompletion", start=start, statYardage=-5)
    assert row["penalty_1st_conv"] is first and row["first_down_penalty"] is first


def test_a_safety_the_foul_took_back_is_no_safety():
    """401872944609: "SAFETY NULLIFIED by Penalty ... - No Play", typed "Safety", with no score."""
    row = _wiped(
        "Sacked in End Zone, SAFETY NULLIFIED by Penalty. PENALTY on NYJ, Holding, 5 yards - No Play.", "Safety"
    )
    assert row["type.text"] == "Penalty" and not row["safety"]
    assert abs(row["EPA"]) < 3


def test_a_wiped_out_gain_earns_no_first_down_by_a_declined_foul():
    """4017728533595: a hold wiped out a 10-yard catch; the defense's foul on it was declined."""
    text = "Pass short right for 30 yards. Penalty on NYJ-X.Yz, Defensive Holding, declined. "
    text += "PENALTY on PHI-X.Yz, Offensive Holding, 10 yards, enforced at PHI 39 - No Play."
    row = _wiped(text, "Pass Reception", statYardage=30)
    assert row["penalty_declined"] and not row["first_down_yards"] and not row["first_down_created"]


def test_a_wiped_out_kickoff_stays_the_receivers():
    """A kickoff row starts with the receiver; only a free kick ESPN typed "Penalty" starts with the kicker."""
    text = "J.Fox kicks 66 yards from DET 35 to NYJ -1. PENALTY on DET, Illegal Formation, 5 yards - No Play."
    rows = pl.DataFrame({"orig_play_type": ["Kickoff", "Penalty"], "text": text, "kickoff_play": False})
    assert rows.select(_kicker_has_the_ball())["text"].to_list() == [False, True]
