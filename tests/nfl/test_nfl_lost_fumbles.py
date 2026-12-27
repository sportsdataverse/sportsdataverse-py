"""Who lost each fumble, on real ESPN games and plays (offline).

Four games whose lost fumbles missed ESPN's own box score before the play text was read for them, captured 2026-12-27:

* ``summary_401671719_trimmed.json.gz`` -- TEN @ CHI, 2024 week 1. The Bears' returner muffs a kickoff the Titans
  recover, which ESPN types "Fumble Recovery (Opponent)" with the kicker as the offense.
* ``summary_401873009_trimmed.json.gz`` -- DAL @ PHI, 2026 week 7. A fumbled snap the Cowboys recover on a play their own
  penalty wiped out, and a fumble returned for a touchdown that replay turned into an incompletion.
* ``summary_331013027_trimmed.json.gz`` -- PHI @ TB, 2013 week 6. A replayed fumble whose text ESPN cut off after
  "REVERSED", so only its play type tells the ball was lost.
* ``summary_221013024_trimmed.json.gz`` -- KC @ SD, 2002 week 6. The 2002-04 wording, "San Diego fumble by Curtis
  Conway (SDG), recovered by Eric Warfield (KAN)".

The single plays below come from sportsdataverse-data's ``espn_nfl_pbp``, by ESPN play id.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

import sportsdataverse.nfl.nfl_pbp as mod

FIX = Path(__file__).parent / "fixtures"


@pytest.mark.parametrize("game_id", [401671719, 401873009, 331013027, 221013024])
def test_a_games_lost_fumbles_are_the_box_scores(game_id):
    with gzip.open(FIX / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    espn = {
        int(team["team"]["id"]): int(stat["displayValue"])
        for team in summary["boxscore"]["teams"]
        for stat in team["statistics"]
        if stat["name"] == "fumblesLost"
    }
    proc = mod.NFLPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_nfl_pbp(summary=summary)
    box = proc.run_processing_pipeline()["advBoxScore"]["turnover"]
    assert {row["pos_team"]: row["fumbles_lost_pbp"] for row in box} == espn


# (text, home, away, ESPN's type, the side that lost it). "first" is the side that fumbled first, by possession
TOLD = [
    # 401671719: the receiver muffs a kickoff
    (
        "N.Folk kicks 63 yards from TEN 35 to CHI 2. V.Jones MUFFS catch, touched at CHI 3, RECOVERED by "
        "TEN-J.Chestnut at CHI 23.",
        ("CHI", "TEN", "Fumble Recovery (Opponent)"),
        "home",
    ),
    # 2610010204259: the offense fumbles three times and loses the last
    (
        "FUMBLES, recovered by NYJ-B.Smith at IND 33. B.Smith to IND 37 for -4 yards. FUMBLES, recovered by "
        "NYJ-L.Coles at IND 40. L.Coles to IND 27 for 13 yards. Lateral to N.Mangold to IND 27 for no gain. FUMBLES, "
        "RECOVERED by IND-J.David at IND 34. J.David to IND 39 for 5 yards (L.Washington).",
        ("NYJ", "IND", "Fumble Recovery (Opponent)"),
        "home",
    ),
    # 401772826, without its flag: Houston loses it, then Seattle gives it back
    (
        "C.Stroud sacked at HST 12 for -12 yards (E.Jones). FUMBLES (E.Jones) [E.Jones], RECOVERED by SEA-D.Thomas at "
        "HST 5. D.Thomas to HST 1 for 4 yards (W.Marks). FUMBLES (W.Marks), touched at HST -1, RECOVERED by "
        "HST-B.Berrios at HST -8. Touchback.",
        ("SEA", "HOU", "Penalty (Safety)"),
        "both",
    ),
    # 3309150092003: a catch fumbled out of the end zone is the other team's ball
    (
        "(Shotgun) A.Rodgers pass short right to J.Jones to WAS 1 for 9 yards (D.Hall). FUMBLES (D.Hall), ball out of "
        "bounds in End Zone, Touchback.",
        ("GB", "WSH", "Pass"),
        "first",
    ),
    # 401671844: the punter picks up the bad snap
    (
        "M.Orzech to GB 20 for -15 yards. FUMBLES, recovered by GB-D.Whelan at GB 17. D.Whelan punts 35 yards to CHI "
        "30, downed by GB-R.Rochell.",
        ("GB", "CHI", "Punt Team Fumble Recovery"),
        "none",
    ),
    # 401873288: the returner's ball goes out of bounds
    (
        "A.McNamara punts 61 yards to PIT 17, Center-T.Hennessy. K.Wetjen to PIT 30 for 13 yards (J.Ruckert). FUMBLES "
        "(J.Ruckert), ball out of bounds at PIT 31.",
        ("PIT", "NYJ", "Punt Team Fumble Recovery"),
        "none",
    ),
    # 221013024, 230914021: 2002-04 names both men's clubs
    (
        "San Diego fumble by Curtis Conway (SDG), recovered by Eric Warfield (KAN), returned for no gain.",
        ("SD", "KC", "Fumble Recovery (Opponent)"),
        "first",
    ),
    (
        "NE fumble by Lonie Paxton (NWE), recovered by Ken Walter (NWE), advanced for no gain.",
        ("PHI", "NE", "Fumble Recovery (Own)"),
        "none",
    ),
    # 261001001: a text with no fumble in it leaves ESPN's type; with a plain type there is nothing to say
    ("Rush", ("ATL", "ARI", "Fumble Recovery (Opponent)"), "first"),
    ("Rush", ("ATL", "ARI", "Rush"), None),
]


@pytest.mark.parametrize(("text", "game", "lost"), TOLD)
def test_the_text_tells_who_lost_the_ball(text, game, lost):
    home, away, kind = game
    row = {"_clean_text": text, "homeTeamAbbrev": home, "awayTeamAbbrev": away, "_play_type": kind}
    told = mod._nfl_parse_fumbles(row)
    assert (told and told["lost"]) == lost


def test_a_ball_muffed_out_of_the_end_zone_is_the_receivers():
    # 4011281222138
    text = (
        "G.Zuerlein kicks 63 yards from LA 35 to NO 2. D.Harris MUFFS catch, ball out of bounds in End Zone, Touchback."
    )
    row = {"_clean_text": text, "homeTeamAbbrev": "LAR", "awayTeamAbbrev": "NO", "_play_type": "Kickoff"}
    assert mod._nfl_parse_fumbles(row) == {"fumbler": None, "lost": "none"}


@pytest.mark.parametrize(
    ("text", "void"),
    [
        # 400791725279: the box score books the safety and no lost fumble
        ("Ryan Tannehill Fumble Out of Bounds in End Zone for Safety", True),
        # 2910040233362: the kicking team gets its onside kick back
        (
            "N.Kaeding kicks onside 16 yards from SD 30 to SD 46. R.Mundy MUFFS catch, RECOVERED by SD-T.Dobbins at SD "
            "46. T.Dobbins to SD 46 for no gain (P.Bailey).",
            True,
        ),
        # 3011070214058
        (
            "(No Huddle, Shotgun) P.Manning sacked at PHI 46 for -5 yards (T.Cole). PENALTY on PHI-T.Cole, Unnecessary "
            "Roughness, 15 yards, enforced at PHI 46. Manning fumbled, recovered by PHI-A.Dixon. The penalty nullified "
            "the fumble.",
            True,
        ),
        # 401671719
        ("V.Jones MUFFS catch, touched at CHI 3, RECOVERED by TEN-J.Chestnut at CHI 23.", False),
        (None, False),
    ],
)
def test_a_fumble_the_box_score_leaves_out(text, void):
    frame = pl.DataFrame(
        {"text": [text], "penalty_no_play": [False]}, schema={"text": pl.Utf8, "penalty_no_play": pl.Boolean}
    )
    assert frame.select(mod._nfl_void_fumble()).item() is void
