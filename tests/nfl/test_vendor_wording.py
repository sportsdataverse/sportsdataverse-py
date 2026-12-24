"""Fox's play sentences in the league's wording: real sentences, and what each becomes."""

import pytest

from sportsdataverse.nfl.fox_pbp.wording import _nfl_wording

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
