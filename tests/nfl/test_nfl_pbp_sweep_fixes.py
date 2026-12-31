"""Round-3 fixes from the processor-invariant sweep (S1-SWEEP, PR #510), on real ESPN data.

Fixtures are nfl-raw summaries trimmed to the keys the processor reads (header,
drives, boxscore, gameInfo, pickcenter), processed offline through
``espn_nfl_pbp(summary=...)``:

* ``summary_221013007_trimmed.json.gz`` -- MIA @ DEN, 2002 week 6 ("First Last (TM)" text)
* ``summary_250918004_trimmed.json.gz`` and ``summary_250918026_trimmed.json.gz`` --
  NFL feed-filled MIN @ CIN and ATL @ SEA, 2005 week 2 (170 and 156 plays)
* ``summary_401671878_trimmed.json.gz`` and ``summary_401772921_trimmed.json.gz`` --
  LAC @ HOU, 2024 wild card and GB @ DAL, 2025 week 4 (defensive PAT returns)
* ``summary_250918027_trimmed.json.gz`` and ``summary_251009025_trimmed.json.gz`` --
  NFL feed-filled BUF @ TB and IND @ SF (142 and 144 plays, as below)
* ``summary_260101021_trimmed.json.gz`` and ``summary_300103013_trimmed.json.gz`` --
  NFL feed-filled WAS @ PHI, 2005 week 17 and BAL @ OAK, 2009 week 17
* ``summary_271209009_trimmed.json.gz`` -- NFL feed-filled OAK @ GB, 2007 week 14
* ``summary_251031023_trimmed.json.gz`` -- BAL @ PIT, 2005 week 8, text filled by nfl-data's
  ``apply_feed_text`` from the NFL feed (2005_08_BAL_PIT, 164 plays)
* ``summary_400791541_trimmed.json.gz`` -- IND @ BUF, 2015 week 1 (first-quarter TD filed last)
* ``summary_251113015_trimmed.json.gz`` -- NE @ MIA, 2005 week 10 (score drops, "Sack" stubs)
* ``summary_290927014_trimmed.json.gz`` -- GB @ STL, 2009 week 3 (blocked FG, "Josh.Brown")
* ``summary_291018018_trimmed.json.gz`` -- NYG @ NO, 2009 week 6 (``&apos;`` in the text)
* ``summary_400791508_trimmed.json.gz`` -- WSH @ PHI, 2015 week 16 (end.team flips, "PAT failed")
* ``summary_400874485_trimmed.json.gz`` -- NYG @ PHI, 2016 week 16 ("34 Yrd Interception Return")
* ``summary_261022011_trimmed.json.gz`` -- WSH @ IND, 2006 week 7 (the try booked on the kickoff row)
* ``summary_291115014_trimmed.json.gz`` -- NO @ STL, 2009 week 10 (end.team flipped on the final play)
* ``summary_271209010_trimmed.json.gz`` -- TEN @ SD, 2007 week 14 (the per-row score leads by a row)
* ``summary_240919004_trimmed.json.gz`` -- MIA @ CIN, 2004 week 2 ("A.J. Feeley", "T.J.
  Houshmandzadeh", and two untyped two-minute-warning rows)
* ``summary_400951676_trimmed.json.gz`` -- SF @ SEA, 2017 week 2 (six home points carried by no
  scoring row; the header's final anchors the repair)
* ``summary_400791590_trimmed.json.gz`` -- DAL @ NO, 2015 week 4 (a pick-six ESPN types
  "Interception Return", not "... Touchdown")
* ``summary_401547449_trimmed.json.gz`` -- LA @ IND, 2023 week 4 (two touchdowns with a
  successful two-point conversion, each followed by a clock-stoppage row)
* ``summary_401128075_trimmed.json.gz`` -- JAX @ IND, 2019 week 11 (IND up 31-13 returns a
  JAX try for a defensive two-point conversion)
* ``summary_401030824_trimmed.json.gz`` -- LAC @ DEN, 2018 week 17 (DEN's failed two-point
  try returned by LAC; the text carries both results)
* ``summary_401671740_trimmed.json.gz`` -- PHI @ TB, 2024 week 4 (a blocked extra point
  returned for two inside the touchdown row, with no standalone try row)
* ``summary_301003002_trimmed.json.gz`` -- NYJ @ BUF, 2010 week 4 (seven extra points on
  standalone try rows)
* ``summary_400874512_trimmed.json.gz`` -- BAL @ CLE, 2016 week 2 (a blocked extra point
  returned for two on a standalone try row, CLE up 20-0)
* ``summary_221013028_trimmed.json.gz`` -- NO @ WSH, 2002 week 6 (a timeout between a
  touchdown and its extra point, twice)
* ``summary_231221029_trimmed.json.gz`` -- DET @ CAR, 2003 week 16 (a punt return and a
  fumble return for touchdowns, each followed by its extra point)
* ``summary_241010028_trimmed.json.gz`` -- BAL @ WSH, 2004 week 5 (a "Washington timeout"
  row, carried by BAL, between BAL's fumble return touchdown and its extra point)
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl import NFLPlayProcess

FIX = Path(__file__).parent / "fixtures"


def _process(game_id: int, name: str = "summary") -> pl.DataFrame:
    with gzip.open(FIX / f"{name}_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = NFLPlayProcess(gameId=game_id)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame.sort("game_play_number")


@pytest.fixture(scope="module")
def mia_den_2002() -> pl.DataFrame:
    return _process(221013007)


@pytest.fixture(scope="module")
def ne_mia_2005() -> pl.DataFrame:
    return _process(251113015)


@pytest.fixture(scope="module")
def gb_stl_2009() -> pl.DataFrame:
    return _process(290927014)


@pytest.fixture(scope="module")
def nyg_no_2009() -> pl.DataFrame:
    return _process(291018018)


@pytest.fixture(scope="module")
def wsh_phi_2015() -> pl.DataFrame:
    return _process(400791508)


def _row(frame: pl.DataFrame, play_id: int) -> dict:
    return frame.filter(pl.col("id") == play_id).row(0, named=True)


# ---------------------------------------------------------------------------
# N18 -- home/away WP after a play is the next play's home/away WP before
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("which", ["wsh_phi_2015", "mia_den_2002"])
def test_home_wp_after_is_never_the_complement_of_the_next_play(request, which):
    f = request.getfixturevalue(which).with_columns(pl.col("home_wp_before").shift(-1).alias("_next"))
    changed = f.filter(
        (pl.col("start.pos_team.id") != pl.col("end.pos_team.id"))
        & pl.col("home_wp_after").is_not_null()
        & pl.col("_next").is_not_null()
    )
    assert changed.height >= 10
    complemented = changed.filter(
        ((pl.col("home_wp_after") - (1 - pl.col("_next"))).abs() < 0.01)
        & ((pl.col("home_wp_after") - pl.col("_next")).abs() > 0.05)
    )
    assert complemented.select("id", "type.text").rows() == []
    assert (changed["home_wp_after"] + changed["away_wp_after"] - 1).abs().max() < 1e-6


# ---------------------------------------------------------------------------
# N19 -- an ESPN end.team flip on a play that kept the ball does not flip wp_after
# ---------------------------------------------------------------------------


def test_end_team_flip_on_a_kept_possession_keeps_the_next_plays_perspective(wsh_phi_2015):
    # ESPN's raw end.team, which the processor now replaces with the next play's (EX-1.5-d)
    with gzip.open(FIX / "summary_400791508_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        raw = json.load(fh)
    espn_flip = [
        int(p["id"])
        for d in raw["drives"]["previous"]
        for p in d["plays"]
        if p.get("end", {}).get("team", {}).get("id") != p.get("start", {}).get("team", {}).get("id")
    ]
    f = wsh_phi_2015.with_columns(
        pl.col("start.pos_team.id").shift(-1).alias("_next_pos"),
        pl.col("wp_before").shift(-1).alias("_lead_wp_before"),
    )
    flipped = f.filter(
        pl.col("id").is_in(espn_flip)
        & (pl.col("_next_pos") == pl.col("start.pos_team.id"))
        & (pl.col("scoringPlay") == False)  # noqa: E712
        & pl.col("type.text").is_in(["Rush", "Pass Reception", "Pass Incompletion", "Sack"])
    )
    assert flipped.height >= 5  # ESPN's end.team is wrong on eight rows of this game
    # since EX-1.5-d these are ordinary kept possessions: wp_after is the model's end state in the
    # offense's frame, near the next snap's wp_before (measured max 0.141), never its complement
    assert (flipped["end.pos_team.id"] == flipped["start.pos_team.id"]).all()
    assert (flipped["wp_after"] - flipped["_lead_wp_before"]).abs().max() < 0.15
    lead = flipped["_lead_wp_before"]
    assert (((flipped["wp_after"] - (1 - lead)).abs() > 0.05) | ((lead - 0.5).abs() < 0.05)).all()
    assert flipped["wpa"].abs().max() < 0.25


@pytest.fixture(scope="module")
def phi_nyg_2006() -> pl.DataFrame:
    return _process(260917021)


@pytest.fixture(scope="module")
def nyg_phi_2016() -> pl.DataFrame:
    return _process(400874485)


@pytest.fixture(scope="module")
def no_nyj_2013() -> pl.DataFrame:
    return _process(331103020)


@pytest.fixture(scope="module")
def stl_no_2009() -> pl.DataFrame:
    return _process(291115014)


def test_final_row_home_wp_matches_the_result(stl_no_2009, wsh_phi_2015, mia_den_2002):
    # NO 28 @ STL 23: ESPN flips end.team to NO on M.Bulger's last incompletion; the
    # game-over wp_after is judged for the team that threw it, not for ESPN's end team
    last = _row(stl_no_2009, 2911150143853)
    assert last["wp_after"] == 0.0 and last["home_wp_after"] == 0.0 and last["away_wp_after"] == 1.0
    for f, home_won in ((stl_no_2009, False), (wsh_phi_2015, False), (mia_den_2002, False)):
        tail = f.filter(pl.col("home_wp_after").is_not_null()).tail(1).row(0, named=True)
        assert tail["home_wp_after"] == (1.0 if home_won else 0.0)


# ---------------------------------------------------------------------------
# N21 -- a touchdown whose try is written in the text ends at 6, 7 or 8
# ---------------------------------------------------------------------------


def test_touchdown_end_ep_reads_the_inline_try(wsh_phi_2015):
    f = wsh_phi_2015
    assert _row(f, 400791508224)["EP_end"] == 7  # "Ryan Mathews 1 Yard Rush C.Sturgis extra point is GOOD"
    assert _row(f, 400791508947)["EP_end"] == 7  # "... for 12 Yrds D.Hopkins extra point is GOOD"
    assert (
        _row(f, 400791508641)["EP_end"] == 6
    )  # "Jordan Reed 22 Yd pass from Kirk Cousins (Dustin Hopkins PAT failed)"
    assert _row(f, 4007915084040)["EP_end"] == 8  # "... TWO-POINT CONVERSION ATTEMPT. ... ATTEMPT SUCCEEDS."
    tds = f.filter(
        pl.col("type.text").is_in(["Passing Touchdown", "Rushing Touchdown"])
        & pl.col("text").str.contains(r"extra point is|PAT|Kick\)|TWO-POINT")
    )
    assert tds.height >= 6
    assert set(tds["EP_end"].to_list()) <= {6.0, 7.0, 8.0}


# ---------------------------------------------------------------------------
# N22 -- a blocked field goal stays a blocked field goal
# ---------------------------------------------------------------------------


def test_blocked_field_goal_is_not_relabeled_an_extra_point(gb_stl_2009):
    r = _row(gb_stl_2009, 2909270140220)  # "Josh.Brown 48 yard field goal is BLOCKED (J.Jolly), ... RECOVERED by GB"
    assert r["type.text"] == "Blocked Field Goal"
    assert r["fg_attempt"] is True and r["fg_made"] is False
    assert r["EP_end"] < 0 and r["EPA"] < -1.5  # a turnover swing, not the -0.92 of a missed PAT


# ---------------------------------------------------------------------------
# N24 -- a team's score never drops (a feed error is repaired)
# ---------------------------------------------------------------------------


def test_score_drops_are_repaired(ne_mia_2005):
    f = ne_mia_2005
    for col in ("homeScore", "awayScore", "end.homeScore", "end.awayScore"):
        assert (f[col].diff().fill_null(0) >= 0).all(), col
    # ESPN wrote 7-12 on two non-scoring plays of a 7-6 drive, then 7-6 again
    assert [_row(f, i)["end.awayScore"] for i in (2511130152735, 2511130152756, 2511130152798)] == [6, 6, 6]
    assert _row(f, 2511130153777)["end.homeScore"] == 16  # ESPN wrote 10 after a scoring play made it 16
    assert f.tail(1).select("end.homeScore", "end.awayScore").row(0) == (16, 23)  # the header's final


@pytest.fixture(scope="module")
def ind_wsh_2006() -> pl.DataFrame:
    return _process(261022011)


def test_a_try_recorded_on_the_next_row_is_kept(ind_wsh_2006):
    # WSH's two-point try at 0:25 is booked on the kickoff row (36-20 -> 36-22,
    # scoringPlay False) and the game ends 36-22; a rise the feed never takes back is real
    f = ind_wsh_2006
    assert _row(f, 2610220114009)["end.awayScore"] == 22
    assert f.tail(1).select("end.homeScore", "end.awayScore").row(0) == (36, 22)  # the header's final
    assert (f["end.awayScore"].diff().fill_null(0) >= 0).all()


@pytest.fixture(scope="module")
def sd_ten_2007() -> pl.DataFrame:
    return _process(271209010)


def test_a_score_booked_on_the_row_before_the_kick_stays_on_the_kick(sd_ten_2007):
    # the 2007 feed's per-row score leads by a row: the incompletion before Nate
    # Kaeding's 20-yarder already reads 3; the kick is the scoring row
    f = sd_ten_2007
    assert _row(f, 2712090102153)["end.awayScore"] == 0
    fg = _row(f, 2712090102175)
    assert (fg["start.awayScore"], fg["end.awayScore"]) == (0, 3)


# ---------------------------------------------------------------------------
# N25 -- a defensive return touchdown is not an offensive pass_td / rush_td
# ---------------------------------------------------------------------------


def test_interception_return_touchdown_is_not_a_passing_touchdown(mia_den_2002):
    r = _row(
        mia_den_2002, 2210130072701
    )  # "... intercepted by Patrick Surtain (MIA). Returned for a 40 yard touchdown."
    assert r["type.text"] == "Interception Return Touchdown" and r["int"] is True and r["td_play"] is True
    assert r["pass_td"] is False and r["rush_td"] is False
    assert not r["yds_receiving"]


# ---------------------------------------------------------------------------
# N26 -- a sack is never a pass attempt, whatever the text says
# ---------------------------------------------------------------------------


def test_sack_stubs_are_not_pass_attempts(phi_nyg_2006):
    sacks = phi_nyg_2006.filter(pl.col("type.text") == "Sack")
    assert sacks.height >= 7 and (sacks["text"] == "Sack").all()
    assert sacks["sack"].all()
    assert not sacks["pass_attempt"].any() and not sacks["target"].any()


# ---------------------------------------------------------------------------
# N20 -- ESPN's pre-2015 "Pass Interception" rows are pass plays
# ---------------------------------------------------------------------------


def test_pre_2015_interceptions_are_pass_plays(mia_den_2002):
    ints = mia_den_2002.filter(pl.col("id").is_in([2210130071212, 2210130072309]))
    assert ints["type.text"].to_list() == ["Interception Return", "Interception Return"]
    assert ints["int"].all() and ints["pass"].all() and ints["pass_attempt"].all()
    assert not mia_den_2002.filter((pl.col("int") == True) & (pl.col("pass") == False)).height  # noqa: E712


# ---------------------------------------------------------------------------
# N28 -- scoring-summary text ("51 Yd Field Goal", "Pass From X for N Yrds") is parsed
# ---------------------------------------------------------------------------


def test_scoring_summary_kickers_passers_and_receivers(wsh_phi_2015):
    f = wsh_phi_2015
    assert _row(f, 4007915081769)["fg_kicker_player_name"] == "C.Sturgis"  # "Caleb Sturgis 34 Yd Field Goal"
    assert _row(f, 4007915082166)["fg_kicker_player_name"] == "D.Hopkins"
    reed = _row(f, 400791508947)  # "Jordan Reed Pass From Kirk Cousins for 12 Yrds D.Hopkins extra point is GOOD"
    assert (reed["passer_player_name"], reed["receiver_player_name"]) == ("K.Cousins", "J.Reed")
    thompson = _row(f, 4007915083091)
    assert (thompson["passer_player_name"], thompson["receiver_player_name"]) == ("K.Cousins", "C.Thompson")
    # "Pierre Garcon Pass From Kirk Cousins for 13 Yrds TWO-POINT CONVERSION ATTEMPT.
    # K.Cousins pass to J.Crowder is complete. ATTEMPT SUCCEEDS.": the try's target is not the receiver
    garcon = _row(f, 4007915084040)
    assert (garcon["passer_player_name"], garcon["receiver_player_name"]) == ("K.Cousins", "P.Garcon")


def test_scoring_summary_interceptor_is_named(nyg_phi_2016):
    f = nyg_phi_2016
    r = _row(f, 400874485377)  # "Malcolm Jenkins 34 Yrd Interception Return C.Sturgis extra point is GOOD, ..."
    assert r["int_td"] is True and r["interception_player_name"] == "M.Jenkins"
    assert _row(f, 400874485857)["fg_kicker_player_name"] == "R.Gould"  # "Robbie Gould 35 Yd Field Goal"


@pytest.mark.parametrize(
    ("text", "kicker", "interceptor"),
    [
        # verbatim ESPN scoring-summary rows (nfl-raw 2015-16); the spelled-out name
        # folds to the "X.Surname" form the player's other rows use
        ("Caleb Sturgis 34 Yd Field Goal ", "C.Sturgis", None),
        ("Malcolm Jenkins 34 Yd Interception Return (Caleb Sturgis Kick)", None, "M.Jenkins"),
        ("Marcus Cooper 60 Yd Interception Return  ", None, "M.Cooper"),
        (
            "Malcolm Jenkins 34 Yrd Interception Return C.Sturgis extra point is GOOD, Center-R.Lovato",
            None,
            "M.Jenkins",
        ),
    ],
)
def test_scoring_summary_kicker_and_interceptor_fold_to_the_abbreviated_form(text, kicker, interceptor):
    from sportsdataverse.nfl.nfl_pbp import _NFL_LEGACY_FG_KICKER_RE, _NFL_LEGACY_INTERCEPTOR_RE, _abbreviated_name

    r = (
        pl.DataFrame({"text": [text]})
        .with_columns(k=_abbreviated_name(_NFL_LEGACY_FG_KICKER_RE), i=_abbreviated_name(_NFL_LEGACY_INTERCEPTOR_RE))
        .row(0, named=True)
    )
    assert (r["k"], r["i"]) == (kicker, interceptor)


# ---------------------------------------------------------------------------
# N31 -- a field goal starts at ESPN's own line of scrimmage
# ---------------------------------------------------------------------------


def test_field_goals_start_at_the_snap_spot(wsh_phi_2015, ne_mia_2005, mia_den_2002, gb_stl_2009):
    assert _row(wsh_phi_2015, 4007915081769)["start.yardsToEndzone"] == 16  # "34 Yd Field Goal" from the PHI 16
    assert _row(wsh_phi_2015, 4007915082166)["start.yardsToEndzone"] == 10  # "28 Yd Field Goal" from the 10
    # ESPN's own yard line wins over the kick distance: "pushed ob at SL 8" then a
    # 25-yard kick on 4th-and-6 from the 8 (a 7-yard hold), not from the 7
    assert _row(gb_stl_2009, 2909270140918)["start.yardsToEndzone"] == 8
    assert _row(gb_stl_2009, 2909270140220)["start.yardsToEndzone"] == 31  # 48-yard attempt, 4th-and-8 from the 31
    # 2005: the text is empty (no kick distance), ESPN's yard line is the only spot
    fgs = ne_mia_2005.filter(pl.col("fg_attempt") == True)  # noqa: E712
    assert fgs.height == 5 and fgs["start.yardsToEndzone"].null_count() == 0
    assert _row(ne_mia_2005, 2511130151894)["start.yardsToEndzone"] == 17
    # 2002: ESPN's yardsToEndzone is 0 on every play; its yard line is right
    assert _row(mia_den_2002, 2210130070109)["start.yardsToEndzone"] == 15  # "33 yard field goal by Jason Elam"
    assert _row(mia_den_2002, 2210130073209)["start.yardsToEndzone"] == 37  # "55 yard field goal by Jason Elam"


# ---------------------------------------------------------------------------
# N15 -- "Direct snap to X." is not the receiver
# ---------------------------------------------------------------------------


def test_direct_snap_taker_is_not_the_receiver(no_nyj_2013):
    r = _row(no_nyj_2013, 3311030201335)  # "Direct snap to J.Cribbs.  J.Cribbs pass deep right to Z.Sudfeld to NO 15"
    assert (r["passer_player_name"], r["receiver_player_name"]) == ("J.Cribbs", "Z.Sudfeld")


# ---------------------------------------------------------------------------
# N16 -- ids resolve for four-letter initials and every name suffix is stripped
# ---------------------------------------------------------------------------


def test_four_letter_initials_resolve_to_an_id():
    with gzip.open(FIX / "summary_290927014_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = NFLPlayProcess(gameId=290927014)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    # ESPN writes the kicker "Josh.Brown"; the box lists "Josh Brown" (STL)
    f = proc.plays_frame.filter(pl.col("id").is_in([2909270142420, 2909270141570])).with_columns(
        fg_kicker_player_name=pl.lit("Josh.Brown"), kickoff_player_name=pl.lit("Josh.Brown")
    )
    out = proc._NFLPlayProcess__attach_player_ids(f)
    assert out["fg_kicker_player_id"].to_list()[0] == out["kickoff_player_id"].to_list()[1]
    assert out["fg_kicker_player_id"].to_list()[0] is not None


@pytest.mark.parametrize(
    ("name", "stripped"),
    [
        ("D.Jones Jr.", "D.Jones"),
        ("J.Ruffin, Jr.", "J.Ruffin"),
        ("R.Royal, III", "R.Royal"),
        ("W.Snead IV", "W.Snead"),
        ("K.Williams V", "K.Williams"),
        ("M.Smith lll", "M.Smith"),
        ("A.St. Brown", "A.St. Brown"),
    ],
)
def test_name_suffixes_are_stripped_like_the_shared_grammar(name, stripped):
    from sportsdataverse.nfl.nfl_pbp import _NFL_NAME_SUFFIX_RE

    assert _NFL_NAME_SUFFIX_RE.sub("", name) == stripped


# ---------------------------------------------------------------------------
# N17 -- the 2008-10 feed's HTML entities are unescaped at the boundary
# ---------------------------------------------------------------------------


def test_html_entities_are_unescaped_at_load(nyg_no_2009):
    f = nyg_no_2009
    assert not f["text"].str.contains("&apos;").any()
    ko = _row(f, 2910180182224)  # "T.Morstead kicks 49 yards ... W.Beatty (didn't try to advance) to NYG 21"
    assert ko["kickoff_return_player_name"] == "W.Beatty"
    assert "S.O'Hara" in _row(f, 2910180184340)["text"]


# ---------------------------------------------------------------------------
# N27 -- the 2002-09 "First Last (TM) verb" grammar
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("grammar", "text", "name"),
    [
        ("PUNT_RETURNER", "Punt by Todd Sauerbrun (CAR) returned 9 yards by Antwaan Randle El (PIT) to", "A.Randle El"),
        ("PUNT_RETURNER", "Punt by Mark Royals (MIA) returned by Bradford Banta (DET) to the Miami 20.", "B.Banta"),
        ("KICK_RETURNER", "Kickoff returned by Kyle Vanden Bosch (ARI) for 7 yards.", "K.Vanden Bosch"),
        ("RECEIVER", "Marc Bulger (STL) pass complete to Joe Dean Davenport (IND) for 4 yards.", "J.Dean Davenport"),
        ("RECEIVER", "Chris Redman (BAL) pass left side complete to Terry Jones Jr. (BAL) for 4 yards.", "T.Jones"),
        ("PASSER", "Alex Van Pelt (BUF) pass incomplete.", "A.Van Pelt"),
        ("INTERCEPTOR", "pass intercepted by Ricky Manning Jr. (CAR), returned for 4 yards.", "R.Manning"),
        ("INTERCEPTOR", "middle pass intercepted by Clay Matthews at the AFC 31", "C.Matthews"),
        (
            "RECOVERER",
            "fumble by A (B), recovered by Kimo von Oelhoffen (PIT), returned for no gain.",
            "K.von Oelhoffen",
        ),
        ("RECOVERER", "fumbled, recovered by SEA Eric Berry at the SEA 20.", "E.Berry"),
        ("RECOVERER", "Bears punt blocked, recovered by Terry Jackson.", "T.Jackson"),
        ("RECOVERER", "fumbled, recovered by Ellis at the 20.", None),
    ],
)
def test_a_tagged_name_keeps_its_whole_surname(grammar, text, name):
    from sportsdataverse.nfl import nfl_pbp

    pattern = getattr(nfl_pbp, f"_NFL_TAGGED_{grammar}_RE")
    assert pl.DataFrame({"text": [text]}).select(nfl_pbp._abbreviated_name(pattern)).item() == name


@pytest.mark.parametrize(
    ("grammar", "text", "name"),
    [
        (
            "PUNT",
            "Jeremy Kapinos punt for 41 yards, returned by Lardarius Webb for 3 yards to the BALTIMORE 32.",
            "L.Webb",
        ),
        (
            "KICK",
            "Lawrence Tynes kickoff for 62 yards returned by Joe Adams for 15 yards to the CAROLINA 18.",
            "J.Adams",
        ),
        # midfield has no club ("to 50"); most of these are in the league's own wording
        ("PUNT", "Sam Koch punt for 61 yards, returned by Ted Ginn Jr. for 31 yards to the 50 yard line.", "T.Ginn"),
        (
            "PUNT",
            "K.Huber punts 45 yards to NE 27, Center-C.Harris. J.Edelman to 50 for 23 yards (A.Bee).",
            "J.Edelman",
        ),
        ("KICK", "J.Tucker kicks 65 yards from BAL 35 to end zone. J.Cook to 50 for 52 yards (A.Bee).", "J.Cook"),
    ],
)
def test_the_wording_names_its_returner(grammar, text, name):
    """The league-style rewrite of ESPN's long wording has no landing spot and no snapper before him."""
    from sportsdataverse.nfl import nfl_pbp
    from sportsdataverse.nfl.vendor_wording import _league_wording

    pattern = getattr(nfl_pbp, f"_NFL_{grammar}_RETURNER_RE")
    assert pl.Series([_league_wording(text)]).str.extract(pattern, 1).item() == name


def test_legacy_team_tagged_text_names_players(mia_den_2002):
    f = mia_den_2002
    assert (
        _row(f, 2210130070105)["rusher_player_name"] == "C.Portis"
    )  # "Clinton Portis (DEN) rushed left side for 1 yard."
    pas = _row(f, 2210130070101)  # "Brian Griese (DEN) pass left side complete to Clinton Portis (DEN) for 9 yards."
    assert (pas["passer_player_name"], pas["receiver_player_name"]) == ("B.Griese", "C.Portis")
    assert (
        _row(f, 2210130070409)["passer_player_name"] == "B.Griese"
    )  # "Brian Griese (DEN) sacked for a loss of 17 yards."
    punt = _row(
        f, 2210130070304
    )  # "Punt by Mark Royals (MIA) returned 15 yards by Deltha O'Neal (DEN) to the Miami 26."
    assert (punt["punter_player_name"], punt["punt_return_player_name"]) == ("M.Royals", "D.O'Neal")
    assert (
        _row(f, 2210130070201)["kickoff_return_player_name"] == "T.Minor"
    )  # "Kickoff returned by Travis Minor (MIA) for 28 yards."
    assert (
        _row(f, 2210130070109)["fg_kicker_player_name"] == "J.Elam"
    )  # "33 yard field goal by Jason Elam (DEN) is good."
    assert _row(f, 2210130071212)["interception_player_name"] == "M.Reagor"  # "... intercepted by Montae Reagor (DEN)."
    fum = _row(
        f, 2210130071105
    )  # "Denver fumble by Mike Anderson (DEN), recovered by Larry Chester (MIA), returned for no gain."
    assert (fum["fumble_player_name"], fum["fumble_recovered_player_name"]) == ("M.Anderson", "L.Chester")
    assert _row(f, 2210130070909)["xp_kicker_player_name"] == "O.Mare"  # "Extra point by Olindo Mare (MIA) is good."
    assert _row(f, 2210130072915)["xp_kicker_player_name"] == "J.Elam"  # "Extra point by Jason Elam (DEN) is good."
    for flag, col in (
        ("rush", "rusher_player_name"),
        ("punt", "punter_player_name"),
        ("pass_attempt", "passer_player_name"),
    ):
        rows = f.filter(pl.col(flag) == True)  # noqa: E712
        assert rows[col].null_count() <= 0.05 * rows.height, (col, rows[col].null_count(), rows.height)


# ---------------------------------------------------------------------------
# N29 -- the 4th-down surface hands sdv's EP/WP the game roof, not nfl4th's model_roof
# ---------------------------------------------------------------------------


def test_fourth_down_prepare_passes_the_game_roof_to_sdv_models(monkeypatch):
    import pandas as pd

    import sportsdataverse.nfl.nfl_fourth_down as fd

    seen = []

    def spy(fn):
        def wrapper(df, *a, **k):
            seen.append(df["roof"].to_list())
            return fn(df, *a, **k)

        return wrapper

    monkeypatch.setattr(fd, "calculate_expected_points", spy(fd.calculate_expected_points))
    monkeypatch.setattr(fd, "calculate_win_probability", spy(fd.calculate_win_probability))
    view = pd.DataFrame(
        {
            "play_id": [1, 2, 3],
            "game_id": [401671835] * 3,
            "season": [2024] * 3,
            "posteam": ["4", "7", "4"],
            "defteam": ["7", "4", "7"],
            "home_team": ["4"] * 3,
            "away_team": ["7"] * 3,
            "roof": ["closed", "open", "outdoors"],
            "qtr": [2, 3, 4],
            "quarter_seconds_remaining": [120.0, 600.0, 30.0],
            "ydstogo": [3.0, 8.0, 1.0],
            "yardline_100": [40.0, 55.0, 2.0],
            "score_differential": [-3.0, 7.0, 0.0],
            "posteam_timeouts_remaining": [3, 2, 1],
            "defteam_timeouts_remaining": [2, 3, 1],
            "home_opening_kickoff": [1, 1, 1],
            "spread_line": [-2.5] * 3,
            "total_line": [44.5] * 3,
        }
    )
    d = fd._prepare(view)
    fd._calc_wp(d)  # nfl4th's WP averages its own model with sdv's EP and WP scorers
    assert seen and all(roofs == ["closed", "open", "outdoors"] for roofs in seen)
    # nfl4th's own fd / 2pt features keep nfl4th's mapping (open/closed -> retractable)
    assert d["retractable"].tolist() == [1, 1, 0] and d["dome"].tolist() == [0, 0, 0]


# ---------------------------------------------------------------------------
# Stage-1 tail: FG-formation penalties, mistyped admin rows, double initials
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def mia_cin_2004() -> pl.DataFrame:
    return _process(240919004)


def test_a_penalty_in_field_goal_formation_is_not_a_field_goal_attempt(nyg_phi_2016, wsh_phi_2015):
    """A "(Field Goal formation)" clause is a formation annotation, not an attempt."""
    pen = _row(nyg_phi_2016, 4008744853519)
    # "(5:36) (Field Goal formation) PENALTY on NYG-B.Jones, False Start, ... - No Play."
    assert pen["type.text"] == "Penalty"
    assert pen["fg_attempt"] is False
    assert pen["fg_kicker_player_name"] is None
    # a real kick in the same game still reads as an attempt
    fg = _row(nyg_phi_2016, 400874485857)  # "Robbie Gould 35 Yd Field Goal"
    assert fg["fg_attempt"] is True and fg["fg_kicker_player_name"] == "R.Gould"
    # the punt twin needs no guard: ``punt`` reads type.text only, never the text
    punt_pen = wsh_phi_2015.filter(pl.col("text").str.contains(r"\(Punt formation\) PENALTY"))
    assert punt_pen.height == 1
    assert punt_pen["punt"].to_list() == [False]
    assert punt_pen["type.text"].to_list() == ["Penalty"]


def test_mistyped_two_minute_warning_rows_are_admin_rows(mia_den_2002, mia_cin_2004):
    """ESPN types the 2002-04 two-minute-warning rows as a play; retype them."""
    # 2002: ESPN labeled them "Missed Field Goal Return", which booked fg_attempt
    for play_id in (2210130071207, 2210130073201):
        r = _row(mia_den_2002, play_id)
        assert r["text"].strip() == "2 minute warning."
        assert r["type.text"] == "Two-minute warning"
        assert r["fg_attempt"] is False and r["play"] is False
    assert mia_den_2002.filter(pl.col("type.text") == "Missed Field Goal Return").height == 0
    # the game's real missed field goal is untouched
    missed = _row(mia_den_2002, 2210130070604)  # "48 yard field goal by Olindo Mare (MIA) is no good."
    assert missed["fg_attempt"] is True and missed["fg_kicker_player_name"] == "O.Mare"
    # 2003-04: ESPN ships no type at all on those rows
    for play_id in (2409190041608, 2409190043804):
        r = _row(mia_cin_2004, play_id)
        assert r["type.text"] == "Two-minute warning" and r["play"] is False


def test_double_initial_names_fold_like_the_abbreviated_grammar(mia_cin_2004):
    """Double initials ("A.J. Feeley", "T.J. Houshmandzadeh") fold to the box's key."""
    pas = _row(mia_cin_2004, 2409190040204)  # "A.J. Feeley (MIA) pass left side complete to ..."
    assert pas["passer_player_name"] == "A.J.Feeley" and pas["passer_player_id"] == 2704
    rush = _row(mia_cin_2004, 2409190040805)  # "A.J. Feeley (MIA) rushed left side for 3 yards."
    assert rush["rusher_player_name"] == "A.J.Feeley" and rush["rusher_player_id"] == 2704
    ret = _row(mia_cin_2004, 2409190041101)  # "Kickoff returned by T.J. Houshmandzadeh (CIN) for 19 yards."
    assert ret["kickoff_return_player_name"] == "T.J.Houshmandzadeh"
    assert ret["kickoff_return_player_id"] == 2753
    # a single-initial name in the same game is unchanged, and no fold doubles the dot
    single = _row(mia_cin_2004, 2409190040403)
    assert single["receiver_player_name"] == "L.Gordon"
    for col in ("passer_player_name", "rusher_player_name", "receiver_player_name"):
        assert mia_cin_2004.filter(pl.col(col).str.contains(r"\.\.")).height == 0


# ---------------------------------------------------------------------------
# N36 -- the header's final score anchors the repair (CFB's C29)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def sf_sea_2017() -> pl.DataFrame:
    return _process(400951676)


def test_a_rise_to_the_header_final_that_the_game_keeps_is_kept(sf_sea_2017):
    """SEA's second field goal exists only in the header: 6 -> 12 on a non-scoring row.

    Without the anchor the persistence rule reverts that rise (it is neither a scoring
    row nor the row after one), so the game ended 6-9 -- a SEA loss on a SEA win, which
    also left the last row's ``home_wp_after`` at 0.0.
    """
    f = sf_sea_2017
    assert f.tail(1).select("end.homeScore", "end.awayScore").row(0) == (12, 9)  # the header's final
    # the rise lands on the kickoff after the kick ("B.Walsh kicks 63 yards from SEA 35 ...")
    assert _row(f, 4009516763785)["end.homeScore"] == 12
    for col in ("homeScore", "awayScore"):
        assert (f[col].diff().fill_null(0) >= 0).all(), col
    assert float(f["home_wp_after"].drop_nulls()[-1]) > 0.9  # SEA won


def test_an_untyped_safety_hands_over_to_the_free_kick() -> None:
    plays = _process(250918027)
    sack, kick = _row(plays, 2509180271206), _row(plays, 2509180271225)
    assert sack["safety"] and not sack["scoringPlay"] and sack["type.text"] == "Sack"
    assert sack["home_wp_after"] == pytest.approx(kick["home_wp_before"], abs=1e-6)


def test_a_penalty_that_ends_the_half_is_not_on_the_kickoff() -> None:
    plays = _process(251009025)
    throw, penalty, kick = (_row(plays, ident) for ident in (2510090251851, 2510090251872, 2510090251922))
    assert penalty["end_of_half"] and penalty["type.text"] == "Penalty"
    assert throw["home_wp_after"] == pytest.approx(penalty["home_wp_before"], abs=1e-6)
    assert penalty["home_wp_after"] == pytest.approx(kick["home_wp_before"], abs=1e-6)


@pytest.mark.parametrize("game, play", [(251031023, 2510310230404), (321014021, 3210140213726)])
def test_standing_pat_keeps_its_value_through_a_dead_ball_foul(game, play):
    row = _row(_process(game), play)
    assert row["penalty_in_text"] and not row["end_of_half"]
    assert row["type.text"] == "Extra Point Good"
    assert row["EPA"] == pytest.approx(1 - row["EP_start"])
    assert row["EPA"] == pytest.approx(0.08)


def test_a_field_goal_waits_for_its_own_play() -> None:
    """2005_08_BAL_PIT, nflverse 3517 and 3804. Both teams hit their finals on Stover's kick in ESPN."""
    plays = _process(251031023)
    stover = _row(plays, 2510310233517)
    reed = _row(plays, 2510310233804)
    assert (stover["homeScore"], stover["awayScore"]) == (17, 19)
    assert (reed["start.homeScore"], reed["start.awayScore"]) == (17, 19)
    assert (reed["homeScore"], reed["awayScore"]) == (20, 19)
    assert reed["wpa"] > 0
    assert reed["home_wp_after"] == pytest.approx(_row(plays, 2510310233823)["home_wp_before"])


@pytest.mark.parametrize(
    ("game_id", "field_goal", "td", "kick", "before"),
    [
        (260101021, 2601010210368, 2601010210589, 2601010210606, 0),
        (300103013, 3001030132756, 3001030133097, 3001030133115, 14),
    ],
)
def test_a_later_touchdown_waits_for_its_drive(game_id, field_goal, td, kick, before) -> None:
    """A missing final PAT in WAS-PHI or a misclocked opposing field goal in BAL-OAK."""
    plays = _process(game_id)
    assert _row(plays, field_goal)["awayScore"] == before
    assert _row(plays, td)["start.awayScore"] == before
    assert _row(plays, td)["awayScore"] == before + 6
    assert _row(plays, kick)["awayScore"] == before + 7


def test_a_nullified_return_cannot_claim_points_from_a_muffed_punt() -> None:
    """2007_14_OAK_GB, nflverse 2632, 2697, 2931. The touchdown on Bigby's pick was erased."""
    plays = _process(271209009)
    punt, kick, interception = (_row(plays, ident) for ident in (2712090092632, 2712090092697, 2712090092931))
    assert not interception["td_play"] and interception["scoringPlay"]
    assert (punt["homeScore"], kick["homeScore"], interception["start.homeScore"]) == (30, 31, 31)


def test_a_misfiled_touchdown_with_earlier_snaps_on_the_next_drive_stays_put() -> None:
    """2017_02_NYJ_OAK. nfl-raw drives.previous[].plays in order, just the eight fields read here."""
    from sportsdataverse.nfl.nfl_pbp import _appended_score_order

    with gzip.open(FIX / "era_play_order/score_order_400951669.json.gz", "rt", encoding="utf-8") as fh:
        plays = json.load(fh)
    # nflverse still has 14-0 at 10:36 and 10:01. Both rushes sit on
    # Oakland's drive after the 9:08 touchdown in ESPN's sequence order.
    assert _appended_score_order(plays) == {}


def test_a_misfiled_touchdown_does_not_take_points_from_an_earlier_drive() -> None:
    """2015_01_IND_BUF, nflverse 1603. ESPN filed the first touchdown after the final kneel."""
    plays = _process(400791541)
    assert _row(plays, 4007915414531)["period.number"] == 1
    kickoff = _row(plays, 4007915411185)
    assert kickoff["start.homeScore"] == kickoff["homeScore"] == 7
    assert _row(plays, 4007915411603)["homeScore"] == 10
    assert plays["id"][-1] == 4007915414493


# --- O3: a defensive return TD is not the offense's touchdown -------------------------------------


def test_pick_six_typed_interception_return_is_not_a_passing_touchdown():
    # "T.Romo pass short left intended for D.Street INTERCEPTED by T.McBride ... T.McBride for 20
    # yards, TOUCHDOWN." ESPN types the row "Interception Return", which is not in
    # ``defense_score_vec``, so ``pass & td_play`` booked it as Romo's passing touchdown. The replay
    # REVERSED the score ("T.McBride ran ob at DAL 1", ESPN scoringPlay False): no td_play either (C-NF-6).
    row = _row(_process(400791590), 4007915903306)
    assert row["type.text"] == "Interception Return"
    assert not row["td_play"] and row["int"]
    assert not row["pass_td"] and not row["rush_td"]
    assert row["yds_receiving"] == 0
    assert row["yds_int_return"] == 20


# --- N38: an admin row after a score carries the post-score EP, not the score's -------------------


def test_clock_stoppage_after_a_score_does_not_inherit_the_realized_ep():
    # The timeout ESPN emits between a touchdown and the kickoff inherits ``lag_EP_end``, which
    # after "TWO-POINT CONVERSION ATTEMPT ... ATTEMPT SUCCEEDS" is the realized 8.0 rather than a
    # field-position expectation, so EP_start/EP_end published 8.0 -- outside the [-7, 7] band the
    # invariants assert.  Both stoppages take the post-score 0.92 the WP path already uses.
    f = _process(401547449)
    scored = f.filter(pl.col("EP_end") == 8.0)
    assert scored["type.text"].to_list() == ["Passing Touchdown", "Passing Touchdown"]

    # every clock-stoppage row that follows a score takes the post-score 0.92 the WP path
    # already uses, whatever the score was worth
    after_score = f.filter(
        pl.col("type.text").is_in(["Official Timeout", "Timeout", "Two-minute warning"])
        & (pl.col("lag_scoringPlay") == True)  # noqa: E712
    )
    assert after_score.height == 8
    assert after_score["EP_start"].to_list() == [0.92] * 8
    assert after_score["EP_end"].to_list() == [0.92] * 8
    assert after_score["EPA"].to_list() == [0.0] * 8

    # nothing else is out of band, and EPA on the admin rows is still zero
    assert f["EP_start"].drop_nulls().abs().max() <= 7.0
    non_scoring = f.filter(pl.col("EP_end").is_not_null() & (pl.col("scoring_play") == False))  # noqa: E712
    assert non_scoring["EP_end"].abs().max() <= 7.0


# --- a defensive two-point conversion is scored as a try -------------------------------------------


@pytest.mark.parametrize(
    ("game", "play", "home", "away"),
    [(401671878, 4016718784272, 25, 12), (401772921, 4017729215125, 2, 13)],
)
def test_untyped_defensive_pat_returns_belong_to_their_own_touchdown(game, play, home, away) -> None:
    """nflverse 2024_19_LAC_HOU 3568 and 2025_04_GB_DAL 1166 score the blocked PAT as -2.96 EPA."""
    rows = _process(game)
    i = rows["id"].to_list().index(play)
    td, pat = rows.slice(i - 1, 2).iter_rows(named=True)
    assert td["type.text"] == "Passing Touchdown"
    assert pat["orig_play_type"] is None
    assert pat["type.text"] == "Defensive 2pt Conversion"
    assert (pat["homeScore"], pat["awayScore"]) == (home, away)
    assert pat["EP_start"] == 0.92 and pat["EP_end"] == -2
    assert pat["EPA"] == pytest.approx(-2.92)
    assert td["home_wp_after"] == pytest.approx(pat["home_wp_before"])
    kick = rows.slice(i + 1).filter(pl.col("type.text") == "Kickoff").row(0, named=True)
    assert pat["home_wp_after"] == pytest.approx(kick["home_wp_before"])
    assert pat["wpa"] < 0


@pytest.mark.parametrize(("game", "play"), [(250918004, 2509180043999), (250918026, 2509180263362)])
def test_untyped_completed_two_point_passes_use_try_ep_and_wp(game, play) -> None:
    """nflverse 2005_02_MIN_CIN 3999 and 2005_02_ATL_SEA 3362 record successful tries."""
    rows = _process(game)
    i = rows["id"].to_list().index(play)
    td, pat, kick = rows.slice(i - 1, 3).iter_rows(named=True)
    assert pat["orig_play_type"] is None
    assert pat["type.text"] == "Two-Point Conversion Good"
    assert pat["EP_start"] == 0.92 and pat["EP_end"] == 2
    assert pat["EPA"] == pytest.approx(1.08)
    assert td["home_wp_after"] == pytest.approx(pat["home_wp_before"])
    assert pat["home_wp_after"] == pytest.approx(kick["home_wp_before"])
    # MIN trails 37-8 late. The two WP estimates coincide (nflverse
    # also scores this at under 0.001). ATL's try cuts the lead to three.
    if game == 250918004:
        assert pat["wpa"] == 0 and pat["wp_before"] < 0.001
    else:
        assert 0.04 < pat["wpa"] < 0.05


def test_incomplete_pass_at_a_missing_snap_spot_is_not_a_touchdown() -> None:
    """2005_02_ATL_SEA 2475 in nflverse is an incomplete pass from Vick to Dunn."""
    play = _row(_process(250918026), 2509180262475)
    assert play["orig_play_type"] == "Pass" and play["start.yardsToEndzone"] == 50
    assert play["end.yardLine"] == 50 and play["end.yard"] == 50
    assert play["type.text"] == "Pass Incompletion"
    assert play["pass_attempt"] and not play["completion"]
    assert not play["pass_td"] and not play["scoring_play"]


@pytest.mark.parametrize(
    ("game", "play", "end", "epa"),
    [
        (250918026, 2509180262475, 50, -0.48),  # away offense, incomplete: read from the goal line it cost 7.54
        (250918026, 2509180260294, 51, -0.83),  # home offense, whose 0 turned round was 100: 2.48 for a loss of 1
        (250918027, 2509180271038, 45, 0.23),  # home offense, 5 yards: 3.24
    ],
)
def test_a_snap_at_midfield_starts_at_the_fifty(game, play, end, epa) -> None:
    """ESPN's 2005 games send 0 and no side for a snap at the 50; nflverse has yardline_100 50 on all three."""
    row = _row(_process(game), play)
    assert row["start.yardsToEndzone"] == 50 and row["start.yardLine"] == 50
    assert row["end.yardsToEndzone"] == end
    assert row["EPA"] == pytest.approx(epa, abs=0.02)


@pytest.mark.parametrize(
    ("game", "play", "completion", "yards"),
    [
        (321125018, 3211250183275, True, 6),  # Brees to Henderson, the ruling followed by "Pass 6, YAC 0"
        (321028006, 3210280064601, False, 0),  # Romo to Bryant, cut off at "pass incomplete d"
    ],
)
def test_a_pass_replay_overturned_counts_as_it_was_ruled(game, play, completion, yards) -> None:
    """ESPN typed every pass "Pass" through 2013, and the first of the two tellings used to decide it."""
    row = _row(_process(game), play)
    assert row["orig_play_type"] == "Pass"
    assert row["completion"] is completion
    assert row["type.text"] == ("Pass" if completion else "Pass Incompletion")
    assert row["yds_receiving"] == yards


def test_defensive_two_point_conversion_is_scored_as_a_try() -> None:
    """401128075: IND returns a JAX try for two, IND up 31-13 in the fourth.

    The kicking team goes from a try's expected value to -2, so EPA is about -2.9, and an
    18 -> 20 point deficit this late cannot swing win probability. It published EPA -7.26:
    "Defensive 2pt Conversion" was missing from the fixed-EP try list, so the model scored
    ESPN's down-0 start state as a scrimmage snap (EP 5.26). The CFB twin is #571.
    """
    plays = _process(401128075).with_row_index("i")
    d2p = plays.filter(pl.col("type.text") == "Defensive 2pt Conversion")
    assert d2p.height == 1
    r = d2p.row(0, named=True)
    assert r["EP_start"] == 0.92
    assert -4 <= r["EPA"] <= -2, r["EPA"]
    assert abs(r["wpa"]) < 0.05, r["wpa"]

    td, _, kickoff = plays.filter(pl.col("i").is_between(r["i"] - 1, r["i"] + 1)).iter_rows(named=True)
    assert (td["type.text"], kickoff["type.text"]) == ("Passing Touchdown", "Kickoff")
    # JAX (30) scores and tries; IND (11) receives the kickoff JAX then makes
    assert [td["pos_team"], r["pos_team"], kickoff["pos_team"]] == [30, 30, 11]
    # WP hands over across the three rows: the try starts where the TD ended, and ends
    # where the kickoff starts, restated from the receiver's frame into JAX's
    assert abs(td["wp_after"] - r["wp_before"]) < 0.01
    assert r["wp_after"] == pytest.approx(1 - kickoff["wp_before"])
    assert r["home_wp_after"] == pytest.approx(kickoff["home_wp_before"])


# --- two_point_conv_result is the offense's try ---------------------------------------------------


def test_two_point_result_is_the_offences_when_the_defence_returns_the_try() -> None:
    """401030824: DEN's try fails and LAC returns it for two (Q4 10:10, DEN down 3-14).

    The text carries both results -- "ATTEMPT FAILS. DEFENSIVE TWO-POINT ATTEMPT. C.Hayward
    intercepted the try attempt. ATTEMPT SUCCEEDS." -- and the SUCCEEDS is the defense's.
    Reading it booked DEN a made two: two_point_conv_result "success" and a touchdown EP_end
    of 8. The standalone "Defensive 2pt Conversion" row that follows carries the -2, so the
    touchdown realizes 6.
    """
    plays = _process(401030824)
    td = plays.filter(
        (pl.col("type.text") == "Passing Touchdown") & pl.col("text").str.contains("DEFENSIVE TWO-POINT")
    ).row(0, named=True)
    d2p = plays.filter(pl.col("type.text") == "Defensive 2pt Conversion").row(0, named=True)
    assert td["two_point_conv_result"] == d2p["two_point_conv_result"] == "failure"
    assert td["EP_end"] == 6
    assert d2p["EP_end"] == -2
    # the two points are LAC's (away): 14 -> 16, and DEN (home) 3 -> 9
    assert (d2p["awayScore"], d2p["homeScore"]) == (16, 9)


# --- a defensive two folded into the touchdown row -----------------------------------------------


def test_defensive_two_folded_into_the_touchdown_row_nets_four() -> None:
    """401671740: PHI blocks TB's extra point and K.Ringo returns it for two (Q3 6:49, TB 24-14).

    ESPN emits no "Defensive 2pt Conversion" row here: the return rides in the touchdown row's
    text. That row published EP_end 6 (a missed kick) and no row carried the defense's -2. It
    now realizes 6 - 2 = 4 and carries defensive_two_point_conv, as nflverse flags the try row.
    Where ESPN does emit the standalone row (401030824), the flag and the -2 stay on it alone.
    """
    plays = _process(401671740)
    assert plays.filter(pl.col("type.text") == "Defensive 2pt Conversion").height == 0
    flagged = plays.filter(pl.col("defensive_two_point_conv") == True)  # noqa: E712
    assert flagged.height == 1
    td = flagged.row(0, named=True)
    assert td["type.text"] == "Rushing Touchdown"
    assert td["defensive_two_point_attempt"] is True
    assert td["EP_end"] == 4

    plays = _process(401030824)
    flagged = plays.filter(pl.col("defensive_two_point_conv") == True)  # noqa: E712
    assert flagged["type.text"].to_list() == ["Defensive 2pt Conversion"]
    td = plays.filter(pl.col("text").str.contains("DEFENSIVE TWO-POINT") & (pl.col("type.text") == "Passing Touchdown"))
    assert td["EP_end"].to_list() == [6]


# --- a try row starts where the touchdown ended --------------------------------------------------


def test_a_try_row_starts_where_the_touchdown_ended() -> None:
    """Row N's wp_after is row N+1's wp_before across touchdown -> try.

    The try row's wp_before was the WP model on ESPN's placeholder try state (down 0 or -1,
    at the 2, the 0 or the 100), which it read as another snap near the goal line: 0.10
    above nflfastR's PAT WP on average. A made extra point then published a negative WPA,
    -0.21 for NYJ's in 301003002 (0.41 -> 0.20). The touchdown's end state (the board with the
    TD counted, the other team about to receive) is the side that matches the PAT WP.
    400874512 is the report case: the defensive-two row started at 0.827 against the
    touchdown's 0.751. A timeout between the two (221013028) scores the same placeholder, so
    the touchdown hands over through it.
    """
    plays = _process(301003002).with_columns(
        pl.col("wp_after").shift(1).alias("prev_wp_after"),
        pl.col("start.pos_team.id").shift(1).alias("prev_pos_team"),
    )
    xps = plays.filter(pl.col("type.text") == "Extra Point Good")
    assert xps.height == 7
    assert (xps["prev_pos_team"] == xps["start.pos_team.id"]).all()
    assert (xps["wp_before"] - xps["prev_wp_after"]).abs().max() < 1e-6
    # a made extra point cannot cost the kicking team win probability
    assert xps["wpa"].min() > -0.005, xps["wpa"].to_list()

    plays = _process(400874512)
    i = plays.with_row_index("i").filter(pl.col("type.text") == "Defensive 2pt Conversion")["i"][0]
    td, d2p = plays.slice(i - 1, 2).iter_rows(named=True)
    assert td["start.pos_team.id"] == d2p["start.pos_team.id"] == 5
    assert d2p["wp_before"] == pytest.approx(td["wp_after"], abs=1e-6)

    plays = _process(221013028).with_columns(
        pl.col("type.text").shift(1).alias("prev_type"),
        pl.col("wp_before").shift(1).alias("timeout_wp_before"),
        pl.col("wp_after").shift(2).alias("td_wp_after"),
    )
    xps = plays.filter((pl.col("type.text") == "Extra Point Good") & (pl.col("prev_type") == "Timeout"))
    assert xps.height == 2
    for r in xps.iter_rows(named=True):
        assert r["timeout_wp_before"] == pytest.approx(r["td_wp_after"], abs=1e-6)
        assert r["wp_before"] == pytest.approx(r["td_wp_after"], abs=1e-6)
        assert r["wpa"] > 0, r["wpa"]


def test_a_try_after_a_return_touchdown_starts_where_the_touchdown_ended() -> None:
    """The try after a return or defensive touchdown hands over from the touchdown too.

    ESPN flips such a touchdown's end.team to the scorer, and its end state was scored with
    the start team's margin: DET at its own 1 "up 14" after DET's punt return made it 20-6.
    With no usable end state, the try kept the model's value for ESPN's placeholder try
    state, and the touchdown borrowed its wp_after from the try. Both rows carried the
    placeholder, and the made extra points cost DET 0.09 and 0.29. The touchdown's end state
    is now the scorer's board with the TD counted, and the try takes it: 0.038 and 0.112 for
    DET, against nflfastR's PAT WP of 0.031 and 0.110.
    """
    plays = _process(231221029).with_columns(
        pl.col("type.text").shift(1).alias("td_type"),
        pl.col("start.pos_team.id").shift(1).alias("td_start"),
        pl.col("end.pos_team.id").shift(1).alias("td_end"),
        pl.col("wp_after").shift(1).alias("td_wp_after"),
    )
    xps = plays.filter(
        (pl.col("type.text") == "Extra Point Good") & (pl.col("td_start") != pl.col("start.pos_team.id")),
    )
    assert xps["td_type"].to_list() == ["Punt Return Touchdown", "Fumble Return Touchdown"]
    for r in xps.iter_rows(named=True):
        assert r["td_end"] == r["start.pos_team.id"] == 8
        # continuous through the flip: the touchdown's wp_after is CAR's, the try's DET's
        assert r["wp_before"] == pytest.approx(1 - r["td_wp_after"], abs=1e-6)
        # a made extra point gains the kicking team a little, as it does after any touchdown
        assert 0 < r["wpa"] < 0.05, r["wpa"]
    # the board before the try is the kickoff to come over the try's outcomes (fix/try-wp-after),
    # a hair under the scorer's end state #581 pinned (0.038, 0.112)
    assert xps["wp_before"].to_list() == pytest.approx([0.033, 0.112], abs=0.005)


def test_a_timeout_between_a_touchdown_and_its_try_is_stated_for_its_own_team() -> None:
    """A clock stoppage between a touchdown and its try takes the touchdown's end state too.

    ESPN credits the stoppage to either team. After Ed Reed's fumble return cut WSH's lead to
    10-6, the "Washington timeout" row carries BAL, while the touchdown row started with WSH,
    so the timeout was never handed over. It kept the model's placeholder (0.56 for BAL, first
    and 0 at the 0) and the touchdown borrowed its wp_after from it (WPA -0.39 for WSH). The
    extra point hands over from the touchdown at 0.298, so it started 0.26 below the timeout.
    The timeout now takes the touchdown's end state stated for BAL, 0.298 (nflfastR's PAT WP
    0.316), and the touchdown's WPA is -0.13.
    """
    plays = _process(241010028).with_row_index("i")
    i = plays.filter(
        (pl.col("type.text") == "Timeout") & (pl.col("type.text").shift(1) == "Fumble Return Touchdown"),
    )["i"][0]
    td, timeout, xp = plays.slice(i - 1, 3).iter_rows(named=True)
    assert (td["start.pos_team.id"], td["end.pos_team.id"]) == (28, 33)
    assert timeout["start.pos_team.id"] == xp["start.pos_team.id"] == 33
    assert xp["type.text"] == "Extra Point Good"
    # the touchdown's wp_after is WSH's; the timeout and the extra point are BAL's
    assert timeout["wp_before"] == pytest.approx(1 - td["wp_after"], abs=1e-6)
    assert timeout["wp_after"] == pytest.approx(timeout["wp_before"], abs=1e-6)
    assert xp["wp_before"] == pytest.approx(timeout["wp_after"], abs=1e-6)
    # the board before the try (fix/try-wp-after), against the 0.298 end state #581 pinned
    assert xp["wp_before"] == pytest.approx(0.319, abs=0.005)
    assert 0 < xp["wpa"] < 0.05, xp["wpa"]


# --- a try ends on the board the kickoff starts from ----------------------------------------


def _try_kickoff_pairs(plays: pl.DataFrame) -> list[tuple[dict, dict]]:
    rows = plays.sort("game_play_number").to_dicts()
    out = []
    for i, r in enumerate(rows):
        if r["type.text"] not in ("Extra Point Good", "Extra Point Missed") or (r["period.number"] or 0) > 4:
            continue
        j = i + 1
        while j < len(rows) and rows[j]["type.text"] in (
            "Timeout",
            "End Period",
            "Two-Minute Warning",
            "Official Timeout",
        ):
            j += 1
        if j < len(rows) and "kickoff" in str(rows[j]["type.text"]).lower():
            out.append((r, rows[j]))
    return out


def test_a_try_ends_on_the_board_the_kickoff_starts_from() -> None:
    """231221029 (DET @ CAR 2003): a try's wp_after is the next kickoff's wp_before restated
    for the kicking team, so a made extra point's WPA is its own small gain, not the model's
    reading of ESPN's placeholder end state (306 made XPs read negative before).
    """
    plays = _process(231221029)
    pairs = _try_kickoff_pairs(plays)
    assert len(pairs) >= 3, len(pairs)
    for t, k in pairs:
        same = k["start.pos_team.id"] == t["start.pos_team.id"]
        expect = k["wp_before"] if same else 1 - k["wp_before"]
        assert t["wp_after"] == pytest.approx(expect, abs=1e-6), (t["id"], t["wp_after"], k["wp_before"])
        if t["type.text"] == "Extra Point Good":
            assert t["wpa"] > -0.01, (t["id"], t["wpa"])


@pytest.mark.parametrize("game_id", [251113015, 261126002, 271209010])
def test_each_live_play_ends_at_the_next_live_board(game_id: int) -> None:
    """A score's WPA read the scorer as still on the ball, and the kickoff took the excess back for no play."""
    plays = _process(game_id).filter(pl.col("home_wp_before").is_not_null())
    assert plays["scoringPlay"].sum() >= 10 and plays["home_wp_after"][-1] in (0.0, 1.0)
    live = plays.filter(~pl.col("type.text").is_in(["Timeout", "Official Timeout", "End Period", "Two-minute warning"]))
    assert live["home_wp_after"][:-1].to_list() == pytest.approx(live["home_wp_before"][1:].to_list(), abs=1e-6)


@pytest.mark.parametrize(
    ("game_id", "ids", "pause"),
    [
        (240919004, [2409190041204, 2409190041205, 2409190041206], "Timeout"),
        (231221029, [2312210292101, 2312210292103, 2312210292104], "Unknown"),
    ],
)
def test_each_live_play_reads_past_a_timeout_or_quarter_marker(game_id, ids, pause) -> None:
    """A timeout sits on the next snap's board; an untyped quarter marker keeps its own, which differs."""
    before, marker, snap = _process(game_id).filter(pl.col("id").is_in(ids)).to_dicts()
    assert marker["type.text"] == pause and marker["wpa"] == 0
    assert (abs(marker["home_wp_before"] - snap["home_wp_before"]) < 1e-6) is (pause == "Timeout")
    assert before["home_wp_after"] == pytest.approx(snap["home_wp_before"], abs=1e-6)


def test_a_stoppage_row_carries_the_next_plays_win_probability_in_every_view() -> None:
    """nflfastR fills wp, vegas_wp and home_wp of a non-play up from the next play; the site charts wp_before."""
    plays = _process(240919004)
    stop = pl.col("type.text").is_in(["Timeout", "Official Timeout", "Two-minute warning"])
    ours = pl.col("start.pos_team.id") == pl.col("homeTeamId")
    home = {"home_wp": pl.col("home_wp"), "vegas": pl.when(ours).then("vegas_wp").otherwise(1 - pl.col("vegas_wp"))}
    views = plays.with_columns(**{f"_{name}": view for name, view in home.items()}).with_columns(
        **{f"_{name}_next": pl.when(~stop).then(view).backward_fill() for name, view in home.items()}
    )
    rows = views.filter(stop, pl.col("_home_wp_next").is_not_null())
    assert rows.height >= 5
    for name in home:
        assert (rows[f"_{name}"] - rows[f"_{name}_next"]).abs().max() < 1e-6
    assert (rows["wp"] - rows["wp_before_naive"]).abs().max() < 1e-9
    assert (rows["wp"] + rows["def_wp"] - 1).abs().max() < 1e-9


@pytest.mark.parametrize(
    ("game_id", "folder"),
    [
        (260910005, "era_play_order/"),  # lost 14-19, the other team's ball at the end: it read 1.0
        (231116002, ""),  # lost 10-12 on a closing safety, whose margin is already the starting team's
    ],
)
def test_the_last_play_ends_with_the_winner_in_both_views(game_id: int, folder: str) -> None:
    last = _process(game_id, f"{folder}summary").tail(1).to_dicts()[0]
    assert last["start.pos_team.id"] != last["end.pos_team.id"] and last["end.homeScore"] < last["end.awayScore"]
    assert last["home_wp_after"] == last["home_wp_after_naive"] == 0.0


def test_dead_ball_penalty_before_try_and_quarter_marker_have_no_wpa() -> None:
    plays = _process(240919004)
    marker, penalty = plays.filter(pl.col("id").is_in([2409190040906, 2409190042102])).to_dicts()
    assert marker["type.text"] == "Unknown" and marker["text"] == "Start of the 2nd quarter."
    assert penalty["type.text"] == "Penalty"
    assert marker["wpa"] == penalty["wpa"] == 0
    td, attempt, kickoff = plays.filter(pl.col("id").is_in([2409190042101, 2409190042103, 2409190042201])).to_dicts()
    assert td["home_wp_after"] == pytest.approx(attempt["home_wp_before"], abs=1e-6)
    assert penalty["home_wp_before"] == pytest.approx(attempt["home_wp_before"], abs=1e-6)
    assert attempt["home_wp_after"] == pytest.approx(kickoff["home_wp_before"], abs=1e-6)
    assert 0 < attempt["wpa"] < 0.01


def test_a_score_ends_where_the_next_play_starts() -> None:
    """401326517: but for the touchdown whose kickoff ESPN filed elsewhere."""
    plays = _process(401326517, "kickoff_misfiled")
    live = plays.filter(~pl.col("type.text").is_in(["Timeout", "Official Timeout", "End Period", "Two-minute warning"]))
    live = live.with_columns(
        nxt=pl.col("home_wp_before").shift(-1), kick=pl.col("type.text").shift(-1).str.contains("Kickoff")
    )
    live = live.filter(pl.col("scoringPlay") & pl.col("kick"))
    assert live.height >= 7 and (live["nxt"] - live["home_wp_after"]).abs().max() < 1e-6


def test_a_try_after_an_unflagged_return_touchdown_still_hands_over() -> None:
    """261126002 (2006): a punt return touchdown ESPN never flagged as a scoringPlay, then
    its extra point and the kickoff. The touchdown's type says what its flag does not, so
    the try starts on the touchdown's board, and its WPA is a made kick's small gain
    rather than the placeholder's swing.
    """
    plays = _process(261126002).sort("game_play_number")
    rows = plays.to_dicts()
    found = 0
    for i, r in enumerate(rows):
        if r["type.text"] not in ("Extra Point Good", "Extra Point Missed") or i == 0:
            continue
        td = rows[i - 1]
        if (
            td["start.pos_team.id"] != td["end.pos_team.id"]
            and td["scoringPlay"] is not True
            and "Touchdown" in str(td["type.text"])
        ):
            found += 1
            assert td["end.pos_team.id"] == r["start.pos_team.id"]
            assert r["wp_before"] == pytest.approx(1 - td["wp_after"], abs=1e-6)
            # ESPN's score columns never move in this feed, so the board's level is not
            # trustworthy; what the fix guarantees is the chain, asserted above and below
            nxt = rows[i + 1]
            if "kickoff" in str(nxt["type.text"]).lower():
                same = nxt["start.pos_team.id"] == r["start.pos_team.id"]
                assert r["wp_after"] == pytest.approx(nxt["wp_before"] if same else 1 - nxt["wp_before"], abs=1e-6)
    assert found >= 1


def test_a_try_hands_to_the_kickoff_through_every_penalty_walked_off_before_it() -> None:
    """261022011 (2006): an extra point, two penalties walked off on the kickoff spot, then
    the kickoff. Every penalty in the run is dead-ball on the kickoff's board: the try's
    wp_after is the kickoff's wp_before restated for the kicking team, and neither penalty
    row moves win probability. (With only the last penalty recognized, the try never
    reached the kickoff's board.)
    """
    rows = _process(261022011).sort("game_play_number").to_dicts()
    i = next(k for k, r in enumerate(rows) if str(r["id"]) == "2610220111662")
    xp = rows[i]
    assert xp["type.text"] == "Extra Point Good"
    pens, j = [], i + 1
    while rows[j]["type.text"] in ("Penalty", "Timeout", "End Period", "Two-Minute Warning", "Official Timeout"):
        if rows[j]["type.text"] == "Penalty":
            pens.append(rows[j])
        j += 1
    ko = rows[j]
    assert len(pens) == 2 and "kickoff" in str(ko["type.text"]).lower()
    ko_wb = ko["wp_before"] if ko["start.pos_team.id"] == xp["start.pos_team.id"] else 1 - ko["wp_before"]
    assert xp["wp_after"] == pytest.approx(ko_wb, abs=1e-6)
    for pen in pens:
        assert pen["wpa"] == pytest.approx(0.0, abs=1e-6)


def test_the_2002_feed_wording_charts_a_pass_direction(mia_den_2002):
    # 2002-04 write the direction "pass incomplete to the right side." / "pass [incomplete] across the middle";
    # the charted-pass phrase read neither, so the processor charted no direction on these passes
    passes = mia_den_2002.filter(pl.col("pass") == True)  # noqa: E712
    for phrase, direction in (
        ("pass incomplete to the right", "right"),
        ("pass incomplete to the left", "left"),
        ("pass across the middle", "middle"),
        ("pass incomplete across the middle", "middle"),
    ):
        rows = passes.filter(pl.col("text").str.contains(phrase, literal=True))
        assert rows.height > 0, phrase
        assert rows["pass_direction"].to_list() == [direction] * rows.height, phrase


@pytest.mark.parametrize(
    ("text", "by", "stands", "wiped", "forced"),
    [
        ("D.Henry left end to TEN 30 for 4 yards (T.Watt). FUMBLES (T.Watt), recovered by PIT.", "T.Watt", 1, 0, True),
        (
            "LeSean McCoy rush for 5 yards, fumbled, forced by Champ Bailey, recovered by AFC.",
            "Champ Bailey",
            1,
            0,
            True,
        ),
        # a name the short-name reader can't read still names him
        ("C.Benson up the middle for 2 yards. FUMBLES (Chris Long), recovered by CHI.", None, 1, 0, True),
        ("J.Allen FUMBLES (Aborted) at BUF 20, and recovers at BUF 18.", None, 1, 0, False),
        ("J.Allen FUMBLES (Aborted) at BUF 20. K.Allen to BUF 25. FUMBLES (T.Watt).", "T.Watt", 1, 0, True),
        ("M.Vick to ATL 20 for 3 yards. FUMBLES (Team), recovered by ATL.", None, 1, 0, False),
        ("D.Henry to TEN 30 for 4 yards. FUMBLES, recovered by TEN-D.Henry at TEN 31.", None, 1, 0, False),
        # only ESPN's player list has him
        ("Budda Baker 36 Yd Fumble Return (Phil Dawson Kick)", "Chandler Jones", 1, 0, True),
        # the replay took the fumble away
        (
            "J.Avant to PHI 20 (S.Springs). FUMBLES (S.Springs). Philadelphia challenged the fumble ruling, and the play "
            "was REVERSED. J.Avant to PHI 19 (S.Springs).",
            "S.Springs",
            0,
            0,
            False,
        ),
        ("D.Culpepper sacked (B.Robinson). FUMBLES (B.Robinson). PENALTY on CIN - No Play.", "B.Robinson", 1, 1, False),
        # the forcer's name comes from before the reversal; the fumble that stands was nobody's doing
        (
            "J.Allen to BUF 30. FUMBLES (D.Flannigan-Fowles). The Replay Official reviewed the play, and the play was "
            "REVERSED. J.Allen to BUF 31. FUMBLES, recovered by BUF.",
            "D.Flannigan-Fowles",
            1,
            0,
            False,
        ),
        (None, None, None, None, False),
    ],
)
def test_a_fumble_is_forced_when_somebody_is_named_and_the_play_counts(text, by, stands, wiped, forced):
    from sportsdataverse.nfl.nfl_pbp import _add_forced_fumbles

    frame = pl.DataFrame(
        {"text": [text] * 3, "fumble_forced_player_name": [by] * 3, "fumble_vec": [stands] * 3, "wiped": [wiped] * 3},
        schema={"text": pl.String, "fumble_forced_player_name": pl.String, "fumble_vec": pl.Int64, "wiped": pl.Int64},
    ).with_columns(
        pl.col("fumble_vec").cast(pl.Boolean),
        penalty_no_play=pl.col("wiped").cast(pl.Boolean),
        havoc=False,
        def_pos_team=pl.lit(1),
        forced_fumble_team=pl.Series([1, 2, 1]),  # the second one by the offense, as when a punt's coverage does it
        kickoff_play=pl.Series([False, False, True]),
    )
    out = _add_forced_fumbles(frame)
    assert out["forced_fumble"].to_list() == [forced] * 3
    assert out["havoc"].to_list() == [forced, False, False]


def test_an_old_interception_return_keeps_its_minus_sign(mia_cin_2004):
    """The 2002-04 text writes a loss as "Returned for -2 yards."; ESPN's statYardage agrees."""
    want = {2409190041404: -2, 2409190041504: 0, 2409190042101: 50}  # lost 2, no gain, a 50 yard touchdown
    got = {play_id: _row(mia_cin_2004, play_id) for play_id in want}
    assert {k: r["yds_int_return"] for k, r in got.items()} == want
    assert {k: r["statYardage"] for k, r in got.items()} == want
