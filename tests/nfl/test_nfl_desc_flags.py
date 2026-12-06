"""nflfastR's out-of-bounds and replay flags on the ESPN play frame.

The flags themselves are oracle-tested against nflverse in ``shield_pbp/test_nflverse_columns.py``
(``_add_desc_flags`` on the GSIS description). This checks that ``NFLPlayProcess.plays_frame``
publishes them on ESPN's text, one capture per era (2009, 2015, 2025): with their dtypes, row for
row, and with reviews of both outcomes in the set.
"""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse.nfl.shield_pbp.description import _add_desc_flags
from tests.nfl._whole_game import run

pytestmark = [pytest.mark.whole_game, pytest.mark.xdist_group("nfl_whole_game")]

_GAMES = (291018018, 400791493, 401772726)
_FLAGS = {"out_of_bounds": pl.Int8, "replay_or_challenge": pl.Int8, "replay_or_challenge_result": pl.String}


@pytest.mark.parametrize("game_id", _GAMES)
def test_plays_frame_carries_the_nflfastr_flags(game_id):
    plays = run(game_id).plays
    assert {c: plays.schema[c] for c in _FLAGS} == _FLAGS
    want = _add_desc_flags(plays.select(pl.col("text").alias("desc"))).select(
        pl.col(c).cast(t) for c, t in _FLAGS.items()
    )
    assert plays.select(*_FLAGS).equals(want)


def test_flags_fire_and_a_kick_out_of_bounds_is_not_a_ball_carrier():
    plays = pl.concat([run(g).plays.select("text", *_FLAGS) for g in _GAMES])
    results = set(plays["replay_or_challenge_result"].drop_nulls())
    assert {"reversed", "upheld"} <= results
    assert plays["out_of_bounds"].sum() > 0
    # nflfastR's out of bounds is a ball carrier's ("ran ob" / "pushed ob"), never a punt's
    punt_oob = plays.filter(pl.col("text").str.contains(r"punts .* out of bounds"))
    assert punt_oob.height > 0
    assert punt_oob["out_of_bounds"].sum() == 0


# Read off the play text by hand, not from _add_desc_flags: the one check here the helper cannot satisfy by
# definition (2015, Chiefs at Texans).
_PINNED = {
    400791493104: (1, 0, None),  # "A.Smith pass short right to A.Wilson pushed ob at KC 42"
    4007914932783: (1, 1, "reversed"),  # "Houston challenged ... REVERSED ... ran ob at KC"
    4007914934223: (0, 1, "upheld"),  # "Kansas City challenged the first down ruling, and the play was Upheld"
}


def test_known_plays_carry_the_flags_their_text_reads():
    plays = run(400791493).plays.filter(pl.col("id").is_in(list(_PINNED)))
    got = {r[0]: r[1:] for r in plays.select("id", *_FLAGS).iter_rows()}
    assert got == _PINNED


# The P1 text columns, read off each play's text by hand: (qb_hit, qb_hit_1_player_name, qb_scramble, run_gap,
# touchback, penalty_type).
_TEXT_COLS = ("qb_hit", "qb_hit_1_player_name", "qb_scramble", "run_gap", "touchback", "penalty_type")
_PINNED_TEXT = {
    401772726827: (1, "M.Garrett", 0, None, 0, None),  # "sacked at BLT 12 ... (sack split by M.Garrett and C.Thomas)"
    4017727262341: (1, "M.Garrett", 0, None, 0, None),  # "sacked at CLV 14 for -9 yards (M.Garrett)"
    40177272663: (1, "K.Van Noy", 0, None, 0, None),  # "... (C.Awuzie) [K.Van Noy]"
    401772726160: (0, None, 0, None, 0, "False Start"),  # "PENALTY on CLV-D.Jones, False Start, 5 yards ..."
    2910180182127: (0, None, 0, None, 0, None),  # "sacked at NYG 25 ... (R.Harper). FUMBLES": a sack, not a hit
    4007914932655: (0, None, 1, "end", 0, None),  # "A.Smith scrambles right end to HST 37"
    4007914931848: (0, None, 0, "guard", 0, None),  # "J.Grimes right guard to HST 34"
    4007914931727: (0, None, 0, None, 1, None),  # "D.Colquitt punts 48 yards to end zone, ..., Touchback."
}


def test_known_plays_carry_the_text_columns_their_text_reads():
    plays = pl.concat([run(g).plays.select("id", *_TEXT_COLS) for g in _GAMES], how="vertical_relaxed")
    got = {r[0]: r[1:] for r in plays.filter(pl.col("id").is_in(list(_PINNED_TEXT))).iter_rows()}
    assert got == _PINNED_TEXT


def test_a_folded_try_crew_goes_to_the_try_row_not_the_touchdown():
    from sportsdataverse.nfl import split_pat_rows

    plays = split_pat_rows(run(401772726).plays)
    crew = {r[0]: r[1:] for r in plays.select("id", "holder_player_name", "long_snapper_player_name").iter_rows()}
    # "L.Jackson pass short right to T.Wallace for 15 yards, TOUCHDOWN. T.Loop extra point is GOOD,
    # Center-N.Moore, Holder-J.Stout."
    assert crew[4017727261185] == (None, None)
    assert crew[4017727261186] == ("J.Stout", "N.Moore")


def test_text_rules_on_gamebook_forms_the_whole_game_fixtures_lack():
    from sportsdataverse.nfl.nfl_text_flags import add_qb_hit, fill_crew_from_text

    rows = [  # (text, type.text, sack, penalty_no_play), all real ESPN texts
        ("M.Bulger sacked at SL 41 for -2 yards (R.Ayodele, C.Grant).", "Sack", True, False),  # 2009 comma split
        (
            "J.Goff sacked at DET 45 for -6 yards (sack split by A.Van Ginkel and T.Ingram-Dawkins).",
            "Sack",
            True,
            False,
        ),
        ("A.Dalton sacked at ATL 39 for -10 yards (T.McKinley; J.Crawford).", "Sack", True, False),  # 2018 semicolon
        ("X.Name sacked at DEN 30 for -7 yards (Split Sack by S.Ray and D.Wolfe).", "Sack", True, False),  # 2016
        ("X.Name sacked at NE 20 for -5 yards (Team).", "Sack", True, False),  # credited to no player: no hit
        # 2009: the fumble was reversed, the sack stands
        (
            "(Shotgun) B.Croyle sacked at KC 14 for -7 yards (J.Johnson). FUMBLES (J.Johnson), RECOVERED by "
            "BLT-T.Suggs at KC 13. The Replay Assistant challenged the fumble ruling, and the play was REVERSED. "
            "(Shotgun) B.Croyle sacked at KC 13 for -8 yards (J.Johnson).",
            "Sack",
            True,
            False,
        ),
        ("J.Bates 45 yard field goal is GOOD, Center-A.Van Ginkel, Holder-J.De Leon.", "Field Goal Good", False, False),
        # ESPN's scoring-summary touchdown form (2015-22): the try's crew belongs to the try row, not this one
        (
            "Travis Kelce Pass From Patrick Mahomes for 20 Yrds H.Butker extra point is GOOD, Center-J.Winchester, "
            "Holder-T.Townsend.",
            "Passing Touchdown",
            False,
            False,
        ),
        # 2008: a kick a penalty wiped out names its crew, but a no-play has none
        (
            "M.Stover extra point is GOOD, Center-M.Katula, Holder-S.Koch.PENALTY on BLT-J.Bannan, False Start, "
            "5 yards, enforced at PHI 2 - No Play.",
            "Penalty",
            False,
            True,
        ),
    ]
    cols = ("text", "type.text", "sack", "penalty_no_play")
    df = pl.DataFrame([dict(zip(cols, r, strict=True)) for r in rows]).with_columns(
        holder_player_name=pl.lit(None, dtype=pl.String), long_snapper_player_name=pl.lit(None, dtype=pl.String)
    )
    out = fill_crew_from_text(add_qb_hit(df))
    names = ["R.Ayodele", "A.Van Ginkel", "T.McKinley", "S.Ray", None, "J.Johnson", None, None, None]
    assert out["qb_hit_1_player_name"].to_list() == names
    assert out["qb_hit"].to_list() == [1, 1, 1, 1, 0, 1, 0, 0, 0]
    crew = list(zip(out["holder_player_name"], out["long_snapper_player_name"], strict=True))
    assert crew[6:] == [("J.De Leon", "A.Van Ginkel"), (None, None), (None, None)]


def test_a_spike_in_any_feeds_words_is_a_spike_with_its_passer():
    import polars as pl

    from sportsdataverse.nfl.nfl_pbp import _NFL_PASSER_RE, _NFL_SPIKE_RE

    texts = [
        "(:31) (Shotgun) J.Goff spiked the ball to stop the clock.",  # GSIS / ESPN / CBS
        "J.Goff spikes the ball.",  # Fox's vendor grammar (2026 raw)
        "B.Mayfield pass short left to T.Spikes to TB 30 for 5 yards (D.Ward).",  # a name, not a spike
    ]
    out = pl.DataFrame({"text": texts}).select(
        pl.col("text").str.contains(_NFL_SPIKE_RE).alias("spike"), pl.col("text").str.extract(_NFL_PASSER_RE, 1)
    )
    assert out["spike"].to_list() == [True, True, False]
    assert out["text"].to_list()[:2] == ["J.Goff", "J.Goff"]
