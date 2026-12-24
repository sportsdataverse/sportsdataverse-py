"""Stats Perform's play sentences (Fox, and CBS in early 2021) in the league's wording."""

import pytest

from sportsdataverse.nfl.vendor_wording import _current_form, _nfl_wording

SENTENCES = [
    (
        "D.Swift rushed right guard for 4 yards. Tackled by H.Phillips; J.Greenard at CHI 34.",
        "D.Swift right guard to CHI 34 for 4 yards (H.Phillips; J.Greenard).",
    ),
    (
        "T.Burks rushed up the middle for 1 yards. TOUCHDOWN.",
        "T.Burks up the middle for 1 yard, TOUCHDOWN.",
    ),
    (
        "M.Rudolph pass short right complete. Catch made by L.Nichols for 2 yards. Tackled by J.Battle at CIN 11.",
        "M.Rudolph pass short right to L.Nichols to CIN 11 for 2 yards (J.Battle).",
    ),
    (
        "B.Mayfield steps back to pass. Sacked at TB 32 for -8 yards (G.Karlaftis).",
        "B.Mayfield sacked at TB 32 for -8 yards (G.Karlaftis).",
    ),
    (
        "J.Daniels steps back to pass. Pass incomplete short left intended for S.Diggs (D.Banks).",
        "J.Daniels pass incomplete short left to S.Diggs (D.Banks).",
    ),
    ("K.Murray spikes the ball.", "K.Murray spiked the ball to stop the clock."),
    # a club code and the next sentence are not a player
    (
        "T.Gill punts 31 yards to KC 45, Center-Z.Triner. Downed by TB. PENALTY on KC-C.Roland-Wallace, Defensive "
        "Holding, 10 yards, accepted.",
        "T.Gill punts 31 yards to KC 45, Center-Z.Triner, downed by TB. PENALTY on KC-C.Roland-Wallace, Defensive "
        "Holding, 10 yards, accepted.",
    ),
    # nothing to rewrite
    (
        "PENALTY on TB-B.Mayfield, Delay of Game, 5 yards, accepted. No Play.",
        "PENALTY on TB-B.Mayfield, Delay of Game, 5 yards, accepted. No Play.",
    ),
    ("", ""),
]


@pytest.mark.parametrize(("fox", "league"), SENTENCES, ids=[s[0][:40] or "empty" for s in SENTENCES])
def test_a_fox_sentence_reads_as_the_league_writes_it(fox, league):
    assert _nfl_wording(fox, "TB", "KC", None) == league


def test_rewriting_twice_changes_nothing():
    for fox, _ in SENTENCES:
        once = _nfl_wording(fox, "TB", "KC", None)
        assert _nfl_wording(once, "TB", "KC", None) == once


OLDER = [
    # CBS, weeks 1 to 5 of 2021 (401326127 and others)
    (
        "S.Barkley rushed right guard to NYG 26 for 5 yards. Tackled by L.Collins at NYG 26.",
        "S.Barkley right guard to NYG 26 for 5 yards (L.Collins).",
    ),
    (
        "A.Gibson rushed left guard to WSH 36 for 1 yards. Tackled by L.Carter J.Peppers at WSH 36.",
        "A.Gibson left guard to WSH 36 for 1 yard (L.Carter; J.Peppers).",
    ),
    (
        "D.Jones rushed up the middle to WSH End Zone for 6 yards. D.Jones for 6 yards TOUCHDOWN.",
        "D.Jones up the middle for 6 yards, TOUCHDOWN.",
    ),
    (
        "D.Jones pass short left complete to WSH 33. Catch made by S.Shepard at WSH 33. Gain of 13 yards. Tackled by "
        "K.Fuller at WSH 33.",
        "D.Jones pass short left to S.Shepard to WSH 33 for 13 yards (K.Fuller).",
    ),
    (
        "T.Heinicke steps back to pass. T.Heinicke pass incomplete deep left intended for L.Thomas.",
        "T.Heinicke pass incomplete deep left to L.Thomas.",
    ),
    (
        "T.Heinicke steps back to pass. T.Heinicke sacked at WSH 14 for -16 yards (A.Ojulari)",
        "T.Heinicke sacked at WSH 14 for -16 yards (A.Ojulari).",
    ),
]


@pytest.mark.parametrize(("cbs", "league"), OLDER, ids=[s[0][:40] for s in OLDER])
def test_the_2021_cbs_form_reads_as_the_league_writes_it(cbs, league):
    assert _nfl_wording(_current_form(cbs), "WSH", "NYG", None) == league


def test_todays_form_is_left_alone_by_the_older_forms_step():
    for fox, _ in SENTENCES:
        assert _current_form(fox) == fox
