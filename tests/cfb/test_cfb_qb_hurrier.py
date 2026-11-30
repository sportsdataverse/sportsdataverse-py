"""The QB hurrier columns: ``qb_hurry_player_name`` / ``_jersey`` / ``_id`` (and ``...2``).

ESPN's play text names who hurried the throw ("QB hurried by #94 B.Mohr", "... by #8 J.Fedd and #59
J.Lopez"; before 2014 "hurried by Kalvin Cressel."). The name and jersey are read from the text; the id
is the defense's athlete with that jersey and surname in the game roster or box score, with the name
tiers of ``__attach_player_ids`` as the fallback.

Fixtures (real ESPN captures, see ``tests/cfb/fixtures/README.md``): ``summary_401856682.json`` (Ohio
State @ Texas, 2025); ``summary_401754579.json`` (Georgia Tech @ NC State, 2025) with
``qb_hurry/game_roster_401754579.json.gz`` (that game's roster from ``cfbfastR-cfb-raw`` at
``b598a0f3c0``, cut to the id, team, name and jersey fields); ``summary_401754571.json`` (Syracuse @
Georgia Tech, 2025); ``summary_272650152_trimmed.json.gz`` (2007). The texts in ``REAL_TEXTS`` are
verbatim plays: 2026 games from ``cfbfastR-cfb-raw``, and the "Last,First" one from
``summary_401752844.json`` (2025); the fifth is cut before the replay note that follows it.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb import cfb_actor_details
from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _qb_hurrier_cols

# a fixture's pregame odds or play order are not what these tests read
pytestmark = [
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]

FIX = Path(__file__).parent / "fixtures"
COLS = [
    "qb_hurry_player_name",
    "qb_hurry_player_jersey",
    "qb_hurry_player_id",
    "qb_hurry_player_name2",
    "qb_hurry_player_jersey2",
    "qb_hurry_player_id2",
]


def _plays(name: str, game_roster=None) -> pl.DataFrame:
    opener = gzip.open if name.endswith(".gz") else open
    with opener(FIX / name, "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(
        gameId=int(name.split("_")[1].split(".")[0]), join_participants=False, game_roster=game_roster
    )
    proc.espn_cfb_pbp(summary=summary)
    out = proc.run_processing_pipeline()
    return pl.from_dicts(out["plays"], infer_schema_length=None)


def _row(df: pl.DataFrame, play_id: int) -> dict:
    return df.filter(pl.col("id") == play_id).select("qb_hurry", *COLS).to_dicts()[0]


@pytest.fixture(scope="module")
def osu_tex() -> pl.DataFrame:
    return _plays("summary_401856682.json")


def test_a_jersey_form_hurrier_matches_the_defense_box_score(osu_tex):
    """'#97 A.January' -> Texas's (251) athlete with jersey 97 and surname January in the box score."""
    got = _row(osu_tex, 401856682193)
    assert got["qb_hurry"] is True
    assert (got["qb_hurry_player_name"], got["qb_hurry_player_jersey"], got["qb_hurry_player_id"]) == (
        "A.January",
        "97",
        5079504,
    )
    box = json.loads((FIX / "summary_401856682.json").read_text(encoding="utf-8"))["boxscore"]["players"]
    found = {
        (a["athlete"]["jersey"], a["athlete"]["lastName"], t["team"]["id"])
        for t in box
        for s in t["statistics"]
        for a in s["athletes"]
        if a["athlete"]["id"] == "5079504"
    }
    assert found == {("97", "January", "251")}


def test_two_hurriers_fill_both_column_sets(osu_tex):
    """'hurried by #94 J.Moore and #14 C.Alliegro': the second goes to the ...2 columns."""
    got = _row(osu_tex, 401856682713)
    assert got == {
        "qb_hurry": True,
        "qb_hurry_player_name": "J.Moore",
        "qb_hurry_player_jersey": "94",
        "qb_hurry_player_id": 4870950,
        "qb_hurry_player_name2": "C.Alliegro",
        "qb_hurry_player_jersey2": "14",
        "qb_hurry_player_id2": 5120968,
    }


def test_no_hurry_leaves_the_columns_null(osu_tex):
    assert osu_tex.schema["qb_hurry_player_jersey"] == pl.String
    assert osu_tex.schema["qb_hurry_player_id"] == osu_tex.schema["qb_hurry_player_id2"] == pl.Int64
    quiet = osu_tex.filter(pl.col("qb_hurry") == False)
    assert quiet.height > 100
    assert all(quiet[c].null_count() == quiet.height for c in COLS)
    # only the one two-hurrier play fills the second set
    assert osu_tex["qb_hurry_player_name2"].drop_nulls().to_list() == ["C.Alliegro"]


def test_a_hurrier_the_box_score_misses_matches_on_the_game_roster():
    """NC State's '#4 T.Thomas' has no box-score line: no id from the box alone, the roster's
    Tra Thomas once the game roster is supplied (by jersey + surname or, with that step off, by name)."""
    plays = (401754579246, 401754579712)
    box_only = _plays("summary_401754579.json")
    for pid in plays:
        got = _row(box_only, pid)
        assert (got["qb_hurry_player_name"], got["qb_hurry_player_jersey"], got["qb_hurry_player_id"]) == (
            "T.Thomas",
            "4",
            None,
        )
    with gzip.open(FIX / "qb_hurry" / "game_roster_401754579.json.gz", "rt", encoding="utf-8") as fh:
        roster = json.load(fh)
    with_roster = _plays("summary_401754579.json", game_roster=roster)
    assert [_row(with_roster, pid)["qb_hurry_player_id"] for pid in plays] == [5081777, 5081777]


def test_the_roster_jersey_keys_read_last_name_or_the_name_less_its_first_word():
    """The jersey lookup from the game roster alone (no summary, so no box score): the producer's roster
    gives ``last_name``; the live path's (``_game_roster_entries``) gives only ``full_name``."""
    with gzip.open(FIX / "qb_hurry" / "game_roster_401754579.json.gz", "rt", encoding="utf-8") as fh:
        roster = json.load(fh)
    proc = CFBPlayProcess(gameId=401754579, join_participants=False)
    ids = proc._CFBPlayProcess__jersey_ids(roster)
    assert ids[("#4 thomas", "152")] == 5081777  # Tra Thomas, NC State
    live = [{k: v for k, v in a.items() if k != "last_name"} for a in roster]
    assert proc._CFBPlayProcess__jersey_ids(live) == ids
    no_jersey = [{k: v for k, v in a.items() if k != "jersey"} for a in roster]
    assert proc._CFBPlayProcess__jersey_ids(no_jersey) == {}


def test_the_jersey_match_finds_a_surname_the_name_tiers_miss(monkeypatch):
    """Georgia Tech's '#99 J.van den Berg' (2025): jersey 99 + surname 'van' finds him in the box score;
    the name tiers alone (both jersey steps switched off: the hurrier's and cfb_actor_details') do not."""
    pid = 401754571116
    got = _row(_plays("summary_401754571.json"), pid)
    assert (got["qb_hurry_player_name"], got["qb_hurry_player_jersey"], got["qb_hurry_player_id"]) == (
        "J.van den Berg",
        "99",
        4875381,
    )
    monkeypatch.setattr(CFBPlayProcess, "_JERSEY_ID_COLS", ())
    monkeypatch.setattr(cfb_actor_details, "_fill_ids", lambda play_df, *_: play_df)
    assert _row(_plays("summary_401754571.json"), pid)["qb_hurry_player_id"] is None


def test_the_pre_2014_full_name_form():
    """2007: 'hurried by Chris Chancellor.' resolves by name; 'hurried by Rashaad Jackson.' names a
    player neither the box score nor a roster holds, so his id stays null."""
    df = _plays("summary_272650152_trimmed.json.gz")
    chancellor = _row(df, 272650152042)
    assert (chancellor["qb_hurry_player_name"], chancellor["qb_hurry_player_id"]) == ("Chris Chancellor", 176657)
    assert chancellor["qb_hurry_player_jersey"] is None
    jackson = _row(df, 272650152003)
    assert (jackson["qb_hurry_player_name"], jackson["qb_hurry_player_id"]) == ("Rashaad Jackson", None)
    # "..., broken up by DaJuan Morgan": the name stops at the comma
    assert _row(df, 272650152024)["qb_hurry_player_name"] == "Rashaad Jackson"


REAL_TEXTS = [
    # (text, name, jersey, name2)
    (
        "(09:53) No Huddle-Shotgun #13 C.Carr pass incomplete short right thrown to UNC36 broken up by "
        "#91 L.Jackson QB hurried by #9 M.Abou Jaoude",
        "M.Abou Jaoude",
        "9",
        None,
    ),
    (
        "(08:25) No Huddle-Shotgun #11 L.Stanzani pass incomplete short left to #8 E.Brooks thrown to LIU24 "
        "QB hurried by #33 L.Harris III",
        "L.Harris III",
        "33",
        None,
    ),
    (
        "(01:11) Shotgun #5 D.Moore pass incomplete short right to #1 D.Moore thrown to ORE50 QB hurried by "
        "#19 D.Jackson Jr. and #88 L.Dean",
        "D.Jackson Jr.",
        "19",
        "L.Dean",
    ),
    (
        "Shotgun #6 J.Richter pass incomplete short right to #1 R.Bond thrown to MSU09 QB hurried by #1 K.Soares, Jr.",
        "K.Soares, Jr.",
        "1",
        None,
    ),
    # the second jersey name is the interception returner, not a second hurrier
    (
        "(11:19) Shotgun #12 C.Creel pass intercepted by #16 M.Moore at NDSU40 QB hurried by #41 P.Haugo #16 "
        "M.Moore return 4 yards to the NDSU44, End Of Play.",
        "P.Haugo",
        "41",
        None,
    ),
    (
        "(09:15) Shotgun #1 N.Kim pass incomplete short right thrown to EMU29 QB hurried by #8 D.Jeanty PENALTY SAC "
        "Holding (#22 E.Mullican) 10 yards from EMU26 to EMU36, 1ST DOWN. NO PLAY",
        "D.Jeanty",
        "8",
        None,
    ),
    # no name after the phrase, and the "Last,First" form: no name
    (
        "(00:12) No Huddle-Shotgun #12 D.DeShields pass complete short right to #8 D.Clark caught at WOF16, for 10 "
        "yards to the WOF14 QB hurried by (#14 Z.Rogan), 1ST DOWN",
        None,
        None,
        None,
    ),
    (
        "(08:47) No Huddle-Shotgun Gronowski,Mark pass incomplete short middle thrown to RU20 QB hurried by "
        "Thompson,Jordan and Djabome,Dariel PENALTY RU Holding (Mascoe,Bo) 10 yards from RU24 to RU14, 1ST DOWN. "
        "NO PLAY.",
        None,
        None,
        None,
    ),
]


@pytest.mark.parametrize(("text", "name", "jersey", "name2"), REAL_TEXTS)
def test_the_text_forms(text, name, jersey, name2):
    got = pl.DataFrame({"text": [text]}).with_columns(_qb_hurrier_cols()).to_dicts()[0]
    assert (got["qb_hurry_player_name"], got["qb_hurry_player_jersey"], got["qb_hurry_player_name2"]) == (
        name,
        jersey,
        name2,
    )
