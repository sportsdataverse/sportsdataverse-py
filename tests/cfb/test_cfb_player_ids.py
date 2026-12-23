"""The box score settles who a CFB play-text name is, and who threw a pass the text leaves nameless.

Real captures, whole games trimmed from ``cfbfastR-cfb-raw`` (see ``tests/cfb/fixtures/README.md``). Every expected
count is ESPN's own player box in the same capture.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _norm_player_name
from sportsdataverse.cfb.cfb_player_ids import (
    _contradicts,
    _counted_category,
    _drop_contradicted_ids,
    _fill_sole_passer,
    _name_parts,
)
from sportsdataverse.football.espn_box import parse_espn_player_box

#: The 2004-09 captures carry no odds, and 401309548's feed steps a period back once; neither touches a name.
pytestmark = [
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]

FIX = Path(__file__).parent / "fixtures" / "player_ids"
ATTEMPT = (pl.col("pass") == True) & (pl.col("sack") == False)
CARRY = (pl.col("rush") == True) | (pl.col("sack") == True)


def _game(game_id: int, participants: list | None = None) -> tuple[pl.DataFrame, dict]:
    """``(plays, boxscore)`` of one capture through the whole parser, offline."""
    with gzip.open(FIX / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    box = summary["boxscore"]
    proc = CFBPlayProcess(gameId=game_id, join_participants=False, participants=participants)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame, box


def _line(box: dict, athlete_id: int, category: str) -> dict:
    """One athlete's official row in a box category."""
    rows = parse_espn_player_box(box)
    return next(r for r in rows if r["category"] == category and int(r["athlete_id"]) == athlete_id)


def _throws(row: dict) -> tuple[int, int]:
    """``(completions, attempts)`` of an official passing row."""
    completions, attempts = row["completions/passingAttempts"].split("/")
    return int(completions), int(attempts)


@pytest.fixture(scope="module")
def texas() -> tuple[pl.DataFrame, dict]:
    return _game(252460251)


@pytest.fixture(scope="module")
def washington() -> tuple[pl.DataFrame, dict]:
    return _game(401309839)


def test_a_teammate_gets_no_id_from_his_surname(texas):
    plays, box = texas
    selvin = plays.filter(pl.col("rusher_player_name") == "Selvin Young")
    assert selvin.height == 8
    assert selvin["rusher_player_id"].to_list() == [None] * 8
    # every role, not only the rusher: the same game has him fumbling
    assert plays.filter(pl.col("fumble_player_name") == "Selvin Young")["fumble_player_id"].to_list() == [None]
    vince = 135107
    carries = plays.filter(CARRY & pl.any_horizontal(pl.col("rusher_player_id", "passer_player_id") == vince))
    assert carries.height == _line(box, vince, "rushing")["rushingAttempts"] == 7


def test_one_player_under_two_names_keeps_his_id():
    # Maryland @ Duke, 2009: the text calls quarterback Thaddeus Lewis "Justin Lewis"
    plays, box = _game(292970150)
    justin = plays.filter(ATTEMPT & (pl.col("passer_player_name") == "Justin Lewis"))
    assert justin.height == 44
    assert justin["passer_player_id"].unique().to_list() == [191344]
    assert _throws(_line(box, 191344, "passing"))[1] == 43


def test_the_box_overrules_a_first_name_the_text_got_wrong():
    # Troy @ South Carolina, 2004: three carries read "Andy Boyd" (a receiver), and ESPN credits them to Cory Boyd
    plays, box = _game(242692579)
    boyds = plays.filter(pl.col("rusher_player_name").is_in(["Andy Boyd", "Cory Boyd"]))
    assert boyds["rusher_player_name"].value_counts().sort("count").rows() == [("Andy Boyd", 3), ("Cory Boyd", 4)]
    assert boyds["rusher_player_id"].unique().to_list() == [146825]
    assert _line(box, 146825, "rushing")["rushingAttempts"] == 7


def test_a_kicker_is_not_his_quarterback():
    # Kansas @ West Virginia, 2012: the box counts no kickoffs, so nothing overrules the first name
    plays, box = _game(323360277)
    corey = plays.filter(pl.col("kickoff_player_name") == "Corey Smith")
    assert corey.height == 10
    assert corey["kickoff_player_id"].to_list() == [None] * 10
    geno = 488025
    assert (
        _throws(_line(box, geno, "passing"))[1] == plays.filter(ATTEMPT & (pl.col("passer_player_id") == geno)).height
    )


def test_a_kicker_called_by_his_full_name_keeps_his_id():
    # Miami @ Pittsburgh, 2021: "Andres Borregales" kicks off, and the box calls him Andy
    plays, box = _game(401282674)
    andres = plays.filter(pl.col("kickoff_player_name") == "Andres Borregales")
    assert andres.height == 11
    assert andres["kickoff_player_id"].unique().to_list() == [4569923]
    assert _line(box, 4569923, "kicking")["athlete"] == "Andy Borregales"


def test_espn_naming_him_on_the_play_vouches_for_the_text_name():
    # Western Kentucky @ Florida Atlantic, 2014: the text says "Greg Howell", ESPN's participant is Buddy Howell. They
    # file him as the rusher only, and the box counts no fumbles.
    with gzip.open(FIX / "participants_400548051.json.gz", "rt", encoding="utf-8") as fh:
        participants = json.load(fh)
    plays, _ = _game(400548051, participants)
    fumble = plays.filter(pl.col("fumble_player_name") == "Greg Howell")
    assert fumble.select("rusher_player_name", "rusher_player_id", "fumble_player_id").rows() == [
        ("Buddy Howell", 3122716, 3122716)
    ]


def test_a_team_code_before_a_surname_is_no_first_name():
    # Oregon State @ Arizona, 2023: "recovered by OSU BOLDEN, Silas", captured as "OSU BOLDEN"
    plays, _ = _game(401524039)
    recovered = plays.filter(pl.col("fumble_recovered_player_name").str.starts_with("OSU "))
    assert recovered.select("fumble_recovered_player_name", "fumble_recovered_player_id").rows() == [
        ("OSU BOLDEN", 4590532),
        ("OSU CHILES", 5075805),
    ]


def test_one_box_count_is_enough_to_keep_the_id():
    # Texas A&M @ Oklahoma, 2009: EZ Nwachukwu's one official catch is "Uzoma Nwachukwu" in the text, and so is a punt
    # return the box gives to no one
    plays, box = _game(293180201)
    catch = plays.filter((pl.col("receiver_player_name") == "Uzoma Nwachukwu") & (pl.col("completion") == True))
    assert catch["receiver_player_id"].to_list() == [483059]
    assert _line(box, 483059, "receiving")["receptions"] == 1


@pytest.mark.parametrize(
    ("role", "play", "category"),
    [
        ("passer", {"pass": True, "sack": False}, "passing"),
        ("passer", {"pass": True, "sack": True}, "rushing"),
        ("passer", {"pass": False}, None),
        ("rusher", {"rush": True}, "rushing"),
        ("rusher", {"rush": False}, None),
        ("receiver", {"completion": True}, "receiving"),
        ("receiver", {"completion": False}, None),
        ("punt_return", {"punt_fair_catch": False}, "puntReturns"),
        ("punt_return", {"punt_fair_catch": True}, None),
        ("kickoff", {}, None),
    ],
)
def test_what_the_box_counts(role, play, category):
    assert _counted_category(role, play) == category


def test_a_box_row_without_a_numeric_id_or_a_name_is_skipped(washington):
    plays, box = washington
    team = pl.col("passer_player_name").is_in(["Dylan Morris"])
    blank = plays.with_columns(
        pl.when(team).then(pl.lit("TEAM")).otherwise(pl.col("passer_player_name")).alias("passer_player_name"),
        pl.when(team).then(None).otherwise(pl.col("passer_player_id")).alias("passer_player_id"),
    )
    for field, value in (("id", "x9"), ("displayName", None)):
        broken = json.loads(json.dumps(box))
        for side in broken["players"]:
            for stat in side["statistics"]:
                for row in stat["athletes"]:
                    if row["athlete"]["displayName"] == "Dylan Morris":
                        row["athlete"][field] = value
        assert _fill_sole_passer(blank, broken).equals(blank)


def test_an_id_from_espn_is_never_dropped(texas):
    plays, box = texas
    records = [("vince young", 135107, "251")]
    role = [("rusher_player_name", "rusher_player_id", "pos_team")]
    filed = plays.with_columns(
        pl.when(pl.col("rusher_player_name") == "Selvin Young")
        .then(135107)
        .otherwise(pl.col("rusher_player_id"))
        .alias("rusher_player_id")
    )
    # both names in the text, so it vouches for neither and only ESPN's id on the play can decide
    filed = filed.with_columns(pl.concat_str("text", pl.lit(" Vince Young fakes.")).alias("text"))
    blank = filed.with_columns(pl.lit(None, pl.Int64).alias("rusher_player_id"))
    selvin = pl.col("rusher_player_name") == "Selvin Young"
    matched = _drop_contradicted_ids(filed, blank, role, records, box, _norm_player_name)
    given = _drop_contradicted_ids(filed, filed, role, records, box, _norm_player_name)
    assert matched.filter(selvin)["rusher_player_id"].null_count() == 8
    assert given.filter(selvin)["rusher_player_id"].to_list() == [135107] * 8


@pytest.mark.parametrize(
    ("text", "official", "contradicts"),
    [
        ("Selvin Young", "Vince Young", True),
        ("Martellus Bennett", "Michael Bennett", True),
        ("Marlon Price", "Mario Price", True),
        ("Carnell Williams", "Cadillac Williams", True),  # one man: the box count keeps him, not the name
        ("S.Young", "Vince Young", True),
        ("V.Young", "Vince Young", False),
        ("Mike Thomas", "Michael Thomas", False),
        ("Cam Newton", "Cameron Newton", False),
        ("ornell Brockington", "Cornell Brockington", False),
        ("pass complete Logan Payne", "Logan Payne", False),
        ("Michea Spurlock", "Micheal Spurlock", False),
        ("Wright-Jackson", "Leon Wright-Jackson", False),
        ("N.Williams", "Ryan Williams", True),
        ("BJ Hill", "Darius Hill", True),
        ("JJ Finley", "Joe Jon Finley", False),
        ("Andres Borregales", "Andy Borregales", False),
        ("PnSt Robert Bolden", "Rob Bolden", False),
        ("Ark Brandon Allen", "Austin Allen", True),
        ("Johnnie Lee Higgins", "Johnnie Higgins", False),
        ("Jordan Travis Travis", "Jordan Travis", False),
        ("Mike G. Williams", "Mike T. Williams", True),
    ],
)
def test_which_first_names_contradict(text, official, contradicts):
    assert _contradicts(_name_parts(text, _norm_player_name), _norm_player_name(official)) is contradicts


@pytest.mark.parametrize(("name", "athlete_id"), [("Dylan Morris", 4569598), ("Camron Humphrey", 4048241)])
def test_the_only_box_passer_threw_the_nameless_passes(washington, name, athlete_id):
    plays, box = washington
    his = plays.filter(ATTEMPT & (pl.col("passer_player_id") == athlete_id))
    assert his["passer_player_name"].unique().to_list() == [name]
    completions, attempts = _throws(_line(box, athlete_id, "passing"))
    assert 0 <= attempts - his.height <= 1
    assert 0 <= completions - his.filter(pl.col("completion") == True).height <= 1


def test_two_box_passers_leave_the_play_to_the_team():
    # Robert Morris @ Central Michigan, 2021: four passers for Central Michigan (2117), one for Robert Morris
    plays, box = _game(401309548)
    nameless = plays.filter(ATTEMPT & pl.col("text").str.contains(r"^pass incomplete"))
    by_team = {t: set(d["passer_player_name"]) for (t,), d in nameless.group_by("pos_team")}
    assert by_team == {2117: {"TEAM"}, 2523: {"George Martin"}}
    passers = [r["team_id"] for r in parse_espn_player_box(box) if r["category"] == "passing"]
    assert (passers.count(2117), passers.count(2523)) == (4, 1)


def test_a_second_box_passer_leaves_every_throw_to_the_team(washington):
    # Morris's official line has room for all of them, but another Washington passer in the box could be the one
    plays, box = washington
    blank = plays.with_columns(
        pl.when(pl.col("passer_player_id") == 4569598)
        .then(pl.lit("TEAM"))
        .otherwise(pl.col("passer_player_name"))
        .alias("passer_player_name"),
        pl.col("passer_player_id").replace(4569598, None),
    )
    two = json.loads(json.dumps(box))
    for side in two["players"]:
        passing = next(s for s in side["statistics"] if s["name"] == "passing")
        if passing["athletes"][0]["athlete"]["displayName"] == "Dylan Morris":
            passing["athletes"].append(
                {"athlete": {"id": "1", "displayName": "Second Passer"}, "stats": passing["athletes"][0]["stats"]}
            )
    assert _fill_sole_passer(blank, box)["passer_player_id"].eq_missing(plays["passer_player_id"]).all()
    assert _fill_sole_passer(blank, two).equals(blank)


def test_only_a_nameless_throw_with_no_athlete_is_filled(washington):
    plays, box = washington
    throw = plays.filter(pl.col("passer_player_id") == 4569598).head(1)["id"].item()
    this = pl.col("id") == throw
    nobody = plays.with_columns(
        pl.when(this).then(pl.lit("TEAM")).otherwise(pl.col("passer_player_name")).alias("passer_player_name"),
        pl.when(this).then(None).otherwise(pl.col("passer_player_id")).alias("passer_player_id"),
    )
    spike = nobody.with_columns(
        pl.when(this).then(pl.lit("TEAM pass incomplete")).otherwise(pl.col("text")).alias("text")
    )
    other = nobody.with_columns(
        pl.when(this).then(99).otherwise(pl.col("passer_player_id")).cast(pl.Int64).alias("passer_player_id")
    )
    # 46 official attempts and 46 throws: a sack counted as a throw would leave no room
    sacked = nobody.with_columns(
        pl.when((pl.col("sack") == True) & (pl.col("pos_team") == 264))
        .then(pl.lit("Dylan Morris"))
        .otherwise(pl.col("passer_player_name"))
        .alias("passer_player_name")
    )
    filled = [
        _fill_sole_passer(frame, box).filter(this)["passer_player_id"].item()
        for frame in (nobody, spike, other, sacked)
    ]
    assert filled == [4569598, None, 99, 4569598]


def test_more_throws_than_the_box_leave_the_play_to_the_team(washington):
    # a drive ESPN files twice: the same real plays again put Washington over Morris's official attempts
    plays, box = washington
    name, athlete_id = pl.col("passer_player_name"), pl.col("passer_player_id")
    nameless = pl.col("text").str.contains(r"^pass (?:in)?complete")
    blank = plays.with_columns(
        pl.when(nameless).then(pl.lit("TEAM")).otherwise(name).alias("passer_player_name"),
        pl.when(nameless).then(None).otherwise(athlete_id).alias("passer_player_id"),
    )
    once = _fill_sole_passer(blank, box)
    twice = _fill_sole_passer(pl.concat([blank, blank.filter(nameless & (pl.col("pos_team") == 264))]), box)
    assert once.filter(nameless & (pl.col("pos_team") == 264))["passer_player_id"].unique().to_list() == [4569598]
    assert twice.filter(nameless & (pl.col("pos_team") == 264))["passer_player_id"].unique().to_list() == [None]
    # the other team's count still fits, so its throws are named either way
    assert twice.filter(nameless & (pl.col("pos_team") == 149))["passer_player_id"].unique().to_list() == [4048241]


def test_zero_in_passer_name_needs_offensive_passing_box():
    with gzip.open(FIX / "participants_400795589.json.gz", "rt", encoding="utf-8") as fh:
        participants = json.load(fh)
    plays, box = _game(400795589, participants)
    throws = plays.filter(pl.col("text").str.starts_with("Esayah Obad0 ") & pl.col("pass"))
    assert _throws(_line(box, 538378, "passing")) == (16, 27)
    assert throws.filter(ATTEMPT).height == 27
    assert throws.filter(pl.col("sack")).height == 5
    assert throws["passer_player_name"].to_list() == ["Esayah Obado"] * 32
    # The play feed's 31 participant IDs differ from the box ID. The other play has no participant.
    assert throws.filter(pl.col("passer_player_id") == 3935088).height == 31
    blank = throws.with_columns(passer_player_name=pl.lit(None, dtype=pl.String))
    partial = blank.filter(pl.col("text").str.contains("pass incomplete"))
    assert _fill_sole_passer(partial, box).equals(partial)
    assert _fill_sole_passer(blank, {}).equals(blank)
    _, wrong_box = _game(313350058)
    assert _fill_sole_passer(blank, wrong_box).equals(blank)


def test_second_clause_must_name_a_box_passer():
    plays, _ = _game(313350058)
    snap = plays.filter(pl.col("id") == 313350058237)
    assert snap["passer_player_name"].item() == "Geno Smith"
