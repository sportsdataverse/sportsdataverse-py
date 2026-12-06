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
            # Fox writes a dropback that turned into a scramble this way; it is ESPN's rush
            "T.Reynolds steps back to pass. T.Reynolds scrambles for 9 yards. Tackled by S.Hamilton, T.Snipe at CHSO 35.",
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
    once = add_alt_scramble_labels(ESPN, FOX, "fox")
    assert add_alt_scramble_labels(once, FOX, "fox").equals(once)


def test_the_same_passers_spike_and_run_seconds_apart_keep_their_own_labels():
    # 2026: Fox's 0:25 "Alejado scrambles" is the (00:24) rush, not the (00:25) spike before it
    espn = pl.DataFrame(
        {
            "id": ["s", "r"],
            "period.number": [2, 2],
            "text": [
                "(00:25) Shotgun #3 C.Alejado pass incomplete, Spike",
                "(00:24) Shotgun #3 C.Alejado rush middle for 5 yards gain to the ARK40",
            ],
            "rush": [False, True],
            "pass": [True, False],
            "sack": [False, False],
        }
    )
    fox = pl.DataFrame(
        {
            "period": [2, 2],
            "clock": ["0:25", "0:25"],
            "text": ["C.Alejado spikes the ball.", "C.Alejado scrambles for 5 yards."],
        }
    )
    assert add_alt_scramble_labels(espn, fox, "fox")["qb_scramble_alt"].to_list() == [0, 1]


def test_a_row_without_a_clock_prefix_falls_back_to_the_display_clock_within_12_seconds():
    bare = ESPN.head(1).with_columns(pl.col("text").str.replace(r"^\(06:20\) ", ""))
    near = bare.with_columns(pl.lit("6:18").alias("clock.displayValue"))
    stale = bare.with_columns(pl.lit("9:47").alias("clock.displayValue"))  # a repeat from minutes earlier
    assert add_alt_scramble_labels(near, FOX, "fox")["qb_scramble_alt"].to_list() == [1]
    assert add_alt_scramble_labels(stale, FOX, "fox")["qb_scramble_alt"].to_list() == [None]


def test_overtime_pairs_a_players_plays_in_order():
    # no game clock in overtime (every play "0:00" or none); Fox files every overtime as period 5, ESPN 5, 6, 7
    espn = pl.DataFrame(
        {
            "id": ["a", "b"],
            "period.number": [6, 6],
            "text": [
                "(00:00) #3 M.Burch rush left for 4 yards gain",
                "(00:00) #3 M.Burch rush middle for 9 yards gain",
            ],
            "rush": [True, True],
            "pass": [False, False],
            "sack": [False, False],
        }
    )
    fox = pl.DataFrame(
        {
            "period": [5, 5],
            "clock": ["0:00", "0:00"],
            "text": ["M.Burch rushed for 4 yards.", "M.Burch steps back to pass. M.Burch scrambles for 9 yards."],
        }
    )
    assert add_alt_scramble_labels(espn, fox, "fox")["qb_scramble_alt"].to_list() == [0, 1]


def test_a_plays_kind_reads_the_play_not_its_try_or_foul():
    espn = pl.DataFrame(
        {
            "id": ["td"],
            "period.number": [1],
            # a scramble for a touchdown, then a two-point pass: the play is the run
            "text": [
                "(12:12) #1 C.Brown rush left for 7 yards gain to the KU00 for a TOUCHDOWN, 2 point pass attempt failed"
            ],
            "rush": [True],
            "pass": [False],
            "sack": [False],
        }
    )
    fox = pl.DataFrame({"period": [1], "clock": ["12:12"], "text": ["C.Brown scrambles for 7 yards. TOUCHDOWN."]})
    assert add_alt_scramble_labels(espn, fox, "fox")["qb_scramble_alt"].to_list() == [1]
    # "G.Rush punts" names a punter, not a run
    punt = pl.DataFrame({"period": [1], "clock": ["12:12"], "text": ["G.Rush punts 40 yards."]})
    from sportsdataverse.cfb.cfb_alt_scramble_labels import _alt_kind

    assert punt.select(_alt_kind())["literal"].to_list() == ["other"]


def test_an_uncovered_game_gets_the_columns_all_null_and_fox_payloads_flatten():
    from pathlib import Path
    import json

    from sportsdataverse.cfb.cfb_alt_scramble_labels import fox_alt_plays

    out = add_alt_scramble_labels(ESPN, fox_alt_plays({}), "fox")
    assert out.columns[-3:] == ["qb_scramble_alt", "qb_dropback_alt", "alt_label_source"]
    assert out["alt_label_source"].null_count() == out.height
    fixture = Path(__file__).resolve().parent / "fixtures" / "fox" / "fox_cfb_401856679.json"
    flat = fox_alt_plays(json.loads(fixture.read_text(encoding="utf-8")))
    assert flat.height > 150 and flat["clock"].str.contains(r"^\d{1,2}:\d{2}$").mean() > 0.9
    assert set(flat["period"].drop_nulls().unique().to_list()) <= {1, 2, 3, 4, 5}


def test_cbs_plays_and_the_source_check():
    # a CBS game_scoring_plays payload's "plays" is the list of plays (2026 raw)
    cbs = {"plays": [{"quarter": "3", "time_remaining": "6:22", "description": FOX["text"][0]}]}
    assert add_alt_scramble_labels(ESPN, cbs_alt_plays(cbs), "cbs")["alt_label_source"].to_list()[0] == "cbs"
    with pytest.raises(ValueError, match="fox' or 'cbs"):
        add_alt_scramble_labels(ESPN, FOX, "yahoo")


def test_a_different_players_play_at_the_same_clock_is_no_match():
    # Fox's 2:41 play is someone else's: the lead surname keys the match, not the clock alone
    other = pl.concat(
        [FOX, pl.DataFrame({"period": [3], "clock": ["2:41"], "text": ["J.Haynes scrambles for 4 yards."]})]
    )
    assert add_alt_scramble_labels(ESPN, other, "fox")["qb_scramble_alt"].to_list()[3] is None


def test_a_lead_name_behind_the_clock_and_a_second_pass_and_no_flag_columns():
    # no jersey: "(06:20) T.Reynolds rush ..." still names its lead player
    bare = ESPN.head(1).with_columns(pl.col("text").str.replace(r"#2 ", ""))
    assert add_alt_scramble_labels(bare, FOX, "fox")["qb_scramble_alt"].to_list() == [1]
    # both ESPN runs want Fox's 10:00 play; the one that loses it takes the 10:09 play instead
    espn = pl.DataFrame(
        {
            "id": ["a", "b"],
            "period.number": [1, 1],
            "text": ["(10:01) #3 A.Back rush left for 2 yards", "(10:04) #3 A.Back rush right for 3 yards"],
        }
    )
    fox = pl.DataFrame(
        {
            "period": [1, 1],
            "clock": ["10:00", "10:09"],
            "text": ["A.Back rushed for 2 yards.", "A.Back scrambles for 3."],
        }
    )
    out = add_alt_scramble_labels(espn, fox, "fox")
    assert out["qb_scramble_alt"].to_list() == [0, 1]
    # with no pass / sack columns, a dropback reads the play's kind: ESPN's pass row is one
    no_flags = add_alt_scramble_labels(ESPN.drop("rush", "pass", "sack"), FOX, "fox")
    assert no_flags["qb_dropback_alt"].to_list()[:3] == [1, 1, 0]
