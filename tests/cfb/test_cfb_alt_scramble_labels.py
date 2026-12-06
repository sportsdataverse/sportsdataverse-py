"""Fox / CBS scramble and dropback labels joined onto ESPN CFB plays (``cfb_alt_scramble_labels``), on real 2026 text."""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_alt_scramble_labels import add_alt_scramble_labels, cbs_alt_plays

# ESPN's rows and Fox's own words for the same 2026 Charleston Southern at Clemson snaps (third quarter)
ESPN = pl.DataFrame(
    {
        "id": ["1", "2", "3", "4"],
        "period.number": [3, 3, 3, 3],
        "text": [
            "(06:20) No Huddle-Shotgun #2 T.Reynolds rush left for 9 yards gain to the CSU35 (#94 S.Hamilton; #7 T.Snipe)",
            "(07:33) Shotgun #7 J.Echols pass incomplete short right to #10 T.Smith thrown to CSU22 broken up by #13 W.Heldt",
            "(09:43) Shotgun #0 H.Watters rush left for 13 yards gain to the CSU21 (#26 C.Kubah-Taylor), 1ST DOWN",
            "(02:40) Shotgun #0 H.Watters rush middle for 1 yard loss to the CSU04 (#24 L.Anderson)",
        ],
        "rush": [True, False, True, True],
        "pass": [False, True, False, False],
        "sack": [False, False, False, False],
    }
)
FOX = pl.DataFrame(
    {
        "period": [3, 3, 3],
        "clock": ["6:22", "7:33", "9:43"],
        "text": [
            "T.Reynolds scrambles for 9 yards. Tackled by S.Hamilton, T.Snipe at CHSO 35.",
            "J.Echols steps back to pass. Pass incomplete intended for T.Smith.",
            "H.Watters rushed for 13 yards. Tackled by C.Kubah-Taylor at CHSO 21.",
        ],
    }
)


def test_a_fox_scramble_and_dropback_land_on_their_espn_plays():
    out = add_alt_scramble_labels(ESPN, FOX, "fox")
    assert out["id"].to_list() == ESPN["id"].to_list()  # rows and order kept
    # a scramble (ESPN calls it a rush), a dropback pass, a designed run, and a play Fox has no word on
    assert out.select("qb_scramble_alt", "qb_dropback_alt", "alt_label_source").rows() == [
        (1, 1, "fox"),
        (0, 1, "fox"),
        (0, 0, "fox"),
        (None, None, None),
    ]
    assert out.columns[-3:] == ["qb_scramble_alt", "qb_dropback_alt", "alt_label_source"]


def test_the_clock_must_agree_within_12_seconds_and_a_recompute_replaces():
    late = FOX.with_columns(pl.Series("clock", ["6:40", "7:33", "9:43"]))  # 20 s from ESPN's 06:20
    out = add_alt_scramble_labels(ESPN, late, "fox")
    assert out["qb_scramble_alt"].to_list()[0] is None
    again = add_alt_scramble_labels(add_alt_scramble_labels(ESPN, FOX, "fox"), FOX, "fox")
    assert again.columns == add_alt_scramble_labels(ESPN, FOX, "fox").columns


def test_cbs_plays_and_the_source_check():
    cbs = {"plays": {"plays": [{"quarter": "3", "time_remaining": "6:22", "description": FOX["text"][0]}]}}
    assert add_alt_scramble_labels(ESPN, cbs_alt_plays(cbs), "cbs")["alt_label_source"].to_list()[0] == "cbs"
    with pytest.raises(ValueError, match="fox' or 'cbs"):
        add_alt_scramble_labels(ESPN, FOX, "yahoo")


def test_a_different_players_play_at_the_same_clock_is_no_match():
    # Fox's 2:41 play is someone else's: the lead surname keys the match, not the clock alone
    other = pl.concat(
        [FOX, pl.DataFrame({"period": [3], "clock": ["2:41"], "text": ["J.Haynes scrambles for 4 yards."]})]
    )
    assert add_alt_scramble_labels(ESPN, other, "fox")["qb_scramble_alt"].to_list()[3] is None
