"""Offline structural tests for the stats.ncaa.org college-football pbp parser.

Parses committed real-game fixtures (never synthetic) and asserts the structured
frame: schema stability, empty-input contract, down/distance/yard-line extraction,
play-type classification (0 unknowns), player/direction/yardage lifts, flags, and
the frame-wide ``qb_scramble`` derivation. The full 6-game capture corpus lives in
the ``ncaa-mfb-hoops-raw`` producer repo; three games are vendored here to prove
the parser generalizes across games.
"""

from __future__ import annotations

import re
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_ncaa_pbp import (
    _SCRIMMAGE_TYPES,
    _split_tacklers,
    _decompose_play_text,
    DRIVE_TITLES_SCHEMA,
    PBP_SCHEMA,
    _own_side_codes,
    parse_cfb_ncaa_drive_titles,
    parse_cfb_ncaa_pbp,
)

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "cfb_ncaa"
GAME = FIX / "cfb_ncaa_pbp_5362535.html"


def _df() -> pl.DataFrame:
    return parse_cfb_ncaa_pbp(GAME.read_text(encoding="utf-8"), contest_id="5362535")


@pytest.mark.parametrize(
    ("text", "complete"),
    [
        # ESPN play IDs 400869336101849907, 401249031102868503 and
        # 401249031102895002 in the college release audit. The fourth
        # disputed play repeats the same incomplete-pass description.
        ("- 15 pass complete to - 25 for a loss of 2 yards to the BalSt 48", True),
        ("- 1q pass incomplete", False),
        ("- 1q pass complete to Nolan Givan for a loss of 12 yards to the ColSt 31", True),
    ],
)
def test_missing_passer_cannot_be_inferred_from_the_pass_result(text: str, complete: bool) -> None:
    play = _decompose_play_text(text)
    assert play["play_type"] == "pass"
    assert play["pass_complete"] is complete
    assert play["passer"] is None


def test_returns_documented_schema() -> None:
    df = _df()
    assert df.columns == list(PBP_SCHEMA.keys())
    assert df.height > 0


def test_empty_input_is_zero_row_with_schema() -> None:
    df = parse_cfb_ncaa_pbp("")
    assert df.height == 0
    assert df.columns == list(PBP_SCHEMA.keys())


def test_down_distance_yardline_extracted() -> None:
    df = _df()
    dd = df.filter(pl.col("down").is_not_null())
    assert dd.height > 0
    assert dd.get_column("down").is_between(1, 4).all()
    assert dd.get_column("yard_line").str.contains(r"^[A-Z]{1,4}\d+$").all()


def test_scoring_drive_flagged() -> None:
    df = _df()
    af = df.filter(pl.col("offense") == "Air Force")
    assert af.height > 0
    assert af.get_column("drive_scored").any()
    assert "TD" in af.get_column("drive_result").to_list()


def test_play_text_preserved() -> None:
    df = _df()
    hit = df.filter(pl.col("play_text").str.contains("Anthony,Malakai rush left"))
    assert hit.height >= 1
    assert hit.get_column("down").to_list()[0] == 1


def test_contest_id_stamped() -> None:
    df = _df()
    assert (df.get_column("contest_id") == "5362535").all()


# --- play_text decomposition ----------------------------------------------


def test_every_play_is_classified() -> None:
    df = _df()
    assert df.filter(pl.col("play_type").is_null()).height == 0
    assert df.filter(pl.col("play_type") == "unknown").height == 0
    kinds = set(df.get_column("play_type").unique().to_list())
    assert {"rush", "pass", "punt", "kickoff", "field_goal"} <= kinds


def test_rush_fields_extracted() -> None:
    df = _df().filter(pl.col("play_type") == "rush")
    assert df.get_column("rusher").is_not_null().all()
    assert df.get_column("yards_gained").is_not_null().all()
    assert df.filter(pl.col("rusher") == "Corbett,Jermaine").get_column("yards_gained").min() < 0


def test_pass_fields_extracted() -> None:
    df = _df().filter(pl.col("play_type") == "pass")
    assert df.get_column("passer").is_not_null().all()
    comp = df.filter(pl.col("pass_complete") == True)  # noqa: E712
    assert comp.get_column("receiver").is_not_null().all()
    assert comp.get_column("yards_gained").is_not_null().all()
    inc = df.filter(pl.col("pass_complete") == False)  # noqa: E712
    assert (inc.get_column("yards_gained") == 0).all()


def test_special_teams_players() -> None:
    df = _df()
    assert df.filter(pl.col("play_type") == "punt").get_column("punter").is_not_null().all()
    assert df.filter(pl.col("play_type") == "kickoff").get_column("kicker").is_not_null().all()


def test_markers_flagged_not_plays() -> None:
    df = _df()
    markers = {"drive_start", "timeout", "period_marker", "coin_toss"}
    assert df.filter(pl.col("play_type").is_in(list(markers))).height > 0


# --- comprehensive field extraction ---------------------------------------


def test_yard_line_split_full_coverage() -> None:
    df = _df()
    yl = df.filter(pl.col("yard_line").is_not_null())
    assert yl.get_column("yard_line_side").is_not_null().all()
    assert yl.get_column("yard_line_number").is_not_null().all()


def test_directions_extracted() -> None:
    df = _df()
    assert df.filter(pl.col("play_type") == "rush").get_column("run_direction").is_not_null().all()
    assert df.filter(pl.col("play_type") == "pass").get_column("pass_direction").is_not_null().all()


def test_flags_present_and_true_somewhere() -> None:
    df = _df()
    for flag in (
        "is_first_down",
        "is_touchdown",
        "is_turnover",
        "out_of_bounds",
        "no_play",
        "fair_catch",
        "penalty_flag",
    ):
        assert df.filter(pl.col(flag) == True).height > 0, flag  # noqa: E712


def test_assisted_tackle_split() -> None:
    df = _df()
    row = df.filter((pl.col("tackler_1") == "Santiago,David") & (pl.col("tackler_2") == "Zdroik,Payton"))
    assert row.height >= 1


def test_penalty_fully_parsed() -> None:
    df = _df().filter(pl.col("penalty_type").is_not_null())
    assert df.height > 0
    assert df.get_column("penalty_team").is_not_null().all()
    assert df.get_column("penalty_yards").is_not_null().all()
    assert "Wilborn Jr.,James" in df.get_column("penalty_player").drop_nulls().to_list()


def test_special_teams_yardage() -> None:
    df = _df()
    assert df.filter(pl.col("play_type") == "kickoff").get_column("kick_yards").is_not_null().all()
    assert df.filter(pl.col("play_type") == "punt").get_column("punt_yards").is_not_null().all()
    fg = df.filter(pl.col("play_type") == "field_goal")
    assert fg.get_column("fg_distance").is_not_null().all()
    assert fg.get_column("fg_made").is_not_null().all()


def test_touchdown_runs_flagged() -> None:
    df = _df()
    td = df.filter(pl.col("is_touchdown") == True)  # noqa: E712
    assert td.height >= 1
    assert td.get_column("end_yard_line").str.contains("00").any()


def test_qb_scramble_derived() -> None:
    df = _df()
    assert df.filter(pl.col("play_type") != "rush").get_column("qb_scramble").is_null().all()
    assert df.filter(pl.col("play_type") == "rush").get_column("qb_scramble").is_not_null().all()
    qbs = set(df.filter(pl.col("passer").is_not_null()).get_column("passer").to_list())
    flagged = df.filter(pl.col("qb_scramble") == True)  # noqa: E712
    assert set(flagged.get_column("rusher").to_list()) <= qbs


def test_return_as_pandas() -> None:
    import pandas as pd

    df = parse_cfb_ncaa_pbp(GAME.read_text(encoding="utf-8"), return_as_pandas=True)
    assert isinstance(df, pd.DataFrame)
    assert list(df.columns) == list(PBP_SCHEMA.keys())


def test_parser_generalizes_across_fixtures() -> None:
    files = sorted(FIX.glob("cfb_ncaa_pbp_*.html"))
    assert len(files) >= 3, "need multiple captured games to test generalization"
    for f in files:
        d = parse_cfb_ncaa_pbp(f.read_text(encoding="utf-8"))
        assert d.height > 50, f.name  # a full game
        assert d.filter(pl.col("play_type") == "unknown").height == 0, f.name
        # a rush naming an individual carrier must resolve a rusher; team-credited
        # rushes ("Akron rush ... End Of Play") legitimately don't.
        bad = d.filter(
            (pl.col("play_type") == "rush")
            & pl.col("rusher").is_null()
            & pl.col("play_text").str.contains(r",[A-Z][\w.'\-]+ rush")
        )
        assert bad.height == 0, f.name


# --- 2025-season page variants (FCS/G5 captures, 2026-08-19) ---------------
# Regression fixtures from the 1,685-game 2025 sweep in ncaa-mfb-football-raw:
#   6386335 Tulsa @ East Carolina -- multi-word team + a drive title with NO result token
#   6386574 Rice @ South Fla.     -- mixed-case yard-line side code ("Ric25")


def _variant(cid: str) -> str:
    return (FIX / f"mfb_play_by_play_{cid}.html").read_text(encoding="utf-8")


def test_multiword_team_not_truncated_when_result_missing() -> None:
    # lazy `.+?` + mandatory result used to donate "Carolina" to result -> offense "East"
    df = parse_cfb_ncaa_pbp(_variant("6386335"), contest_id="6386335")
    assert set(df.get_column("offense").unique().to_list()) == {"Tulsa", "East Carolina"}


def test_mixed_case_side_code_parses() -> None:
    # [A-Z]-only side codes nulled every Rice drive + yard line
    df = parse_cfb_ncaa_pbp(_variant("6386574"), contest_id="6386574")
    assert set(df.get_column("offense").unique().to_list()) == {"Rice", "South Fla."}
    assert df.get_column("yard_line_side").null_count() == 0
    assert "Ric" in df.get_column("yard_line_side").unique().to_list()
    assert df.filter(pl.col("end_yard_line").str.starts_with("Ric")).height > 0


def test_drive_titles_schema_and_checkpoints() -> None:
    df = parse_cfb_ncaa_drive_titles(_variant("6386335"), contest_id="6386335")
    assert df.columns == list(DRIVE_TITLES_SCHEMA.keys())
    assert df.get_column("drive_number").to_list() == list(range(1, df.height + 1))
    assert set(df.get_column("team").unique().to_list()) == {"Tulsa", "East Carolina"}
    assert df.get_column("contest_id").unique().to_list() == ["6386335"]
    # every title parsed: checkpoints + drive stats populated on every row
    for c in ("start_clock", "start_yard_line", "n_plays", "yards", "top", "score_away", "score_home"):
        assert df.get_column(c).null_count() == 0, c
    # the missing-result variant: one drive has result null but team intact
    no_result = df.filter(pl.col("result").is_null())
    assert no_result.height == 1 and no_result.item(0, "team") == "East Carolina"
    # running score is a monotone checkpoint ending at the final (27-41)
    total = df.get_column("score_away") + df.get_column("score_home")
    assert (total.diff().fill_null(0) >= 0).all()
    assert (df.item(-1, "score_away"), df.item(-1, "score_home")) == (27, 41)
    # drive numbering aligns with the play-level frame
    pbp = parse_cfb_ncaa_pbp(_variant("6386335"))
    assert df.height == pbp.get_column("drive_number").max()


def test_drive_titles_mixed_case_side_and_pandas() -> None:
    import pandas as pd

    df = parse_cfb_ncaa_drive_titles(_variant("6386574"))
    assert df.filter(pl.col("start_yard_line").str.starts_with("Ric")).height > 0
    pdf = parse_cfb_ncaa_drive_titles(_variant("6386574"), return_as_pandas=True)
    assert isinstance(pdf, pd.DataFrame) and list(pdf.columns) == list(DRIVE_TITLES_SCHEMA.keys())


def test_drive_titles_empty() -> None:
    df = parse_cfb_ncaa_drive_titles("")
    assert df.height == 0 and df.columns == list(DRIVE_TITLES_SCHEMA.keys())


def test_drive_titles_nickname_side_codes() -> None:
    """Some pages use team NICKNAMES as yard-line side codes (up to 8 letters)."""
    html = (
        '<div class="drives">'
        '<h5 class="non_scoring_play">Morgan St. FUMB 15:00,BEARS38, 2 plays, -7 yards, 1:29 0 - 0</h5>'
        '<h5 class="non_scoring_play">Norfolk St. FG 13:31,SPARTANS25, 16 plays, 3 yards, 8:10 3 - 3</h5>'
        "</div>"
    )
    df = parse_cfb_ncaa_drive_titles(html)
    assert df.get_column("team").to_list() == ["Morgan St.", "Norfolk St."]
    assert df.get_column("start_yard_line").to_list() == ["BEARS38", "SPARTANS25"]
    assert df.get_column("yards").to_list() == [-7, 3]


# --- yardage in 2019-era text ---------------------------------------------
# 1735106 Villanova @ Colgate (2019) -- "for loss of N yards", a fumble advance
#   whose later "for 1 yard" clause is not the play's gain, "to the 50 yardline"
# 6386303 New Haven @ WSTCNN (2025) -- sacks + kneels also read "for loss of N yards"


def test_loss_of_yardage_is_negative() -> None:
    """'rush/sacked/kneel ... for loss of N yards' is -N (2019 text and 2025 sacks/kneels)."""
    for cid in ("1735106", "6386303"):
        df = parse_cfb_ncaa_pbp(_variant(cid), contest_id=cid)
        loss = df.filter(
            pl.col("play_type").is_in(["rush", "sack", "kneel"])
            & pl.col("play_text").str.contains(r"for loss of \d+ yard")
        )
        assert loss.height >= 5, cid
        want = (-loss.get_column("play_text").str.extract(r"for loss of (\d+) yard", 1).cast(pl.Int64)).to_list()
        assert loss.get_column("yards_gained").to_list() == want, cid


def test_fumble_advance_keeps_the_play_clause_yardage() -> None:
    df = parse_cfb_ncaa_pbp(_variant("1735106"))
    row = df.filter(pl.col("play_text").str.starts_with("Smith, Danny rush for loss of 4 yards to the VU34, fumble"))
    assert row.height == 1
    assert row.item(0, "yards_gained") == -4


def test_midfield_end_yard_line() -> None:
    df = parse_cfb_ncaa_pbp(_variant("1735106"))
    mid = df.filter(pl.col("play_text").str.contains("to the 50 yardline"))
    assert mid.height == 3
    assert mid.get_column("end_yard_line").to_list() == ["50", "50", "50"]


# --- side codes with digits / hyphens -------------------------------------
# 1736435 SFA @ Lamar University (2019) -- side code "SFA2": "SFA225" is SFA2 + 25
# 1735539 Shorter @ ETSU (2019)         -- side code "SU-ETSU" (hyphen)


def test_digit_side_code_split_from_yard_number() -> None:
    df = parse_cfb_ncaa_pbp(_variant("1736435"))
    yl = df.filter(pl.col("yard_line").is_not_null())
    assert set(yl.get_column("yard_line_side").unique().to_list()) == {"SFA2", "LU"}
    assert yl.get_column("yard_line_number").is_between(0, 50).all()
    row = df.filter(pl.col("yard_line") == "SFA225").row(0, named=True)
    assert (row["yard_line_side"], row["yard_line_number"]) == ("SFA2", 25)


def test_hyphenated_side_code_parses() -> None:
    df = parse_cfb_ncaa_pbp(_variant("1735539"))
    assert set(df.get_column("offense").unique().to_list()) == {"Shorter", "ETSU"}
    snaps = df.filter(pl.col("play_type").is_in(["rush", "pass", "sack"]))
    assert snaps.get_column("yard_line").null_count() == 0
    assert set(snaps.get_column("yard_line_side").unique().to_list()) == {"SU-ETSU", "ETSU"}
    titles = parse_cfb_ncaa_drive_titles(_variant("1735539"))
    assert titles.get_column("team").null_count() == 0
    assert titles.filter(pl.col("start_yard_line") == "SU-ETSU25").height > 0


def test_pass_result_does_not_depend_on_the_passer_name_format() -> None:
    """2019 pages print "First Last" names the "Last,First" pattern cannot match; a completion is still one."""
    df = parse_cfb_ncaa_pbp(_variant("1735539"))
    passes = df.filter(pl.col("play_type") == "pass")
    comp = passes.filter(pl.col("play_text").str.contains(" pass complete"))
    assert comp.height >= 10
    assert comp.get_column("pass_complete").to_list() == [True] * comp.height
    assert comp.get_column("yards_gained").null_count() == 0
    inc = passes.filter(pl.col("play_text").str.contains(" pass incomplete"))
    assert inc.height > 0 and inc.get_column("pass_complete").to_list() == [False] * inc.height


# --- NC5: replay reviews reprint the ORIGINAL call ------------------------
# 6389205 Minnesota @ Ohio St. (2025): "PLAY OVERTURNED. (Original Play: ... TOUCHDOWN ...)"
# 6386512 Houston @ Oregon St. (2025): "PLAY STANDS." after an own recovery


def test_review_reprint_feeds_no_flag_but_play_text_keeps_it() -> None:
    df = parse_cfb_ncaa_pbp(_variant("6389205"))
    reviewed = df.filter(pl.col("play_text").str.contains("Original Play:"))
    assert reviewed.height >= 3
    # the overturned call carried TOUCHDOWN / a goal-line spot / a tackle; the ruling did not
    short = reviewed.filter(
        pl.col("play_text").str.starts_with("Donaldson Jr,CJ rush left for 1 yard gain to the MINN01")
    )
    assert short.height == 1
    r = short.row(0, named=True)
    assert (r["is_touchdown"], r["yards_gained"], r["end_yard_line"], r["tackler_1"]) == (
        False,
        1,
        "MINN01",
        "Roberson,Jeff",
    )
    assert "Original Play:" in r["play_text"]
    over = reviewed.filter(
        pl.col("play_text").str.starts_with("Shotgun Jackson,Bo rush middle for 5 yards gain to the MINN00 TOUCHDOWN")
    )
    assert over.row(0, named=True)["tackler_1"] is None  # the tackle belongs to the overturned call
    assert over.row(0, named=True)["is_touchdown"] is True
    stands = parse_cfb_ncaa_pbp(_variant("6386512")).filter(pl.col("play_text").str.contains("PLAY STANDS"))
    assert stands.height >= 1 and stands.get_column("is_first_down").all()


# --- NC3 / NC4: 2019-era "First Last" names and damaged tackler separators ----
# 1735890 LSU @ Vanderbilt (2019): "SH," formation prefix, "First Last" names everywhere,
#   "C. Ed.-Helaire", tacklers glued with no separator ("Kristian FultonJaCoby Stevens")
# 1735120 Wagner @ UConn (2019): "LAST, First" with a space, tacklers joined by a mangled
#   ":" ("MORGAN, D.J.3aPAUL, Keyshawn")


def test_first_last_names_are_extracted() -> None:
    df = parse_cfb_ncaa_pbp(_variant("1735890"))
    rush = df.filter(pl.col("play_type") == "rush")
    assert rush.height > 40
    assert rush.get_column("rusher").null_count() == 0
    assert "KeShawn Vaughn" in rush.get_column("rusher").to_list()
    assert "C. Ed.-Helaire" in rush.get_column("rusher").to_list()
    assert rush.filter(pl.col("play_text").str.starts_with("SH, ")).get_column("formation").unique().to_list() == [
        "SH,"
    ]
    passes = df.filter(pl.col("play_type") == "pass")
    assert passes.get_column("passer").null_count() == 0
    comp = passes.filter(pl.col("pass_complete") == True)  # noqa: E712
    assert comp.get_column("receiver").null_count() == 0
    assert {"Joe Burrow", "Riley Neal"} <= set(passes.get_column("passer").unique().to_list())
    ko = df.filter(pl.col("play_type") == "kickoff")
    assert ko.get_column("kicker").null_count() == 0
    assert "C. Ed.-Helaire" in ko.get_column("returner").to_list()
    punts = df.filter(pl.col("play_type") == "punt")
    assert punts.filter(pl.col("punter").is_null()).get_column("play_text").str.contains("punt BLOCKED").all()
    assert punts.get_column("punter").null_count() < punts.height
    sacks = df.filter(pl.col("play_type") == "sack")
    assert sacks.height > 0 and sacks.get_column("passer").null_count() == 0


def test_last_first_with_space_and_initials() -> None:
    df = parse_cfb_ncaa_pbp(_variant("1735120"))
    assert "BEAUDRY, Mike" in df.get_column("passer").to_list()
    assert "DRAYTON, Matt" in df.get_column("receiver").to_list()  # sentence period dropped
    assert "McKENZIE, D" in df.get_column("rusher").to_list()  # a bare initial
    assert (
        df.filter(pl.col("play_type").is_in(["rush", "pass"])).get_column("rusher").null_count()
        < df.filter(pl.col("play_type") == "pass").height + 3
    )


def test_tacklers_split_on_the_mangled_separator_or_left_null() -> None:
    df = parse_cfb_ncaa_pbp(_variant("1735120"))
    row = df.filter(pl.col("play_text").str.contains("MORGAN, D.J.3aPAUL, Keyshawn")).row(0, named=True)
    assert (row["tackler_1"], row["tackler_2"]) == ("MORGAN, D.J.", "PAUL, Keyshawn")
    assert not df.get_column("tackler_1").fill_null("").str.contains("3a").any()
    df = parse_cfb_ncaa_pbp(_variant("1735890"))
    single = df.filter(pl.col("play_text").str.ends_with("(Kristian Fulton).")).row(0, named=True)
    assert (single["tackler_1"], single["tackler_2"]) == ("Kristian Fulton", None)
    glued = df.filter(pl.col("play_text").str.contains("Kristian FultonJaCoby Stevens")).row(0, named=True)
    # separator lost, but Fulton (above) and Stevens are each named alone elsewhere in the game
    assert (glued["tackler_1"], glued["tackler_2"]) == ("Kristian Fulton", "JaCoby Stevens")
    alone = df.filter(pl.col("play_text").str.contains("Cameron TiddCaleb Peart")).row(0, named=True)
    # neither is named alone, but only one capital can start the second name
    assert (alone["tackler_1"], alone["tackler_2"]) == ("Cameron Tidd", "Caleb Peart")


def test_a_tackler_group_reads_as_the_rosters_have_it_or_not_at_all() -> None:
    """400 groups of the 2013 to 2026 pages the parser could not read, with the reading both teams' rosters give."""
    groups = pl.read_csv(FIX / "tackler_groups.csv", schema_overrides={"tackler_2": pl.Utf8})
    read = 0
    for group, *expected in groups.select("group", "tackler_1", pl.col("tackler_2").fill_null("")).iter_rows():
        names = _split_tacklers(group)[:2]
        if names:
            read += 1
            assert [re.sub(r"\W", "", n) for n in names] == [re.sub(r"\W", "", n) for n in expected if n], group
    assert read == 348


@pytest.mark.parametrize(
    ("group", "names"),
    [
        ("Kelvin UmePete Balthrop", ["Kelvin Ume", "Pete Balthrop"]),
        ("Zach VIGILPaul PIUKALA", ["Zach VIGIL", "Paul PIUKALA"]),
        ("Nate McBrideDevonte Wyatt", ["Nate McBride", "Devonte Wyatt"]),
        ("Brandon IvoryTrey DePriest", ["Brandon Ivory", "Trey DePriest"]),
        ("Kacy Rodgers IIJamal Carter", ["Kacy Rodgers II", "Jamal Carter"]),
        (". Williams, Jr.Michael Hurns", ["Williams, Jr.", "Michael Hurns"]),
        ("David GriffithQuentin MoonBrett Taylor", ["David Griffith", "Quentin Moon", "Brett Taylor"]),
        ("Shaheed SalmonRay Ray Smith", ["Shaheed Salmon", "Ray Ray Smith"]),
        ("Big Kat Bryant", ["Big Kat Bryant"]),
        ("Mark Geers3aUdeogu, Ugo", ["Mark Geers", "Udeogu, Ugo"]),
        ("VIGIL, NickGLOVER-WRIGHT,", ["VIGIL, Nick", "GLOVER-WRIGHT"]),
        ("MEITZENHEIMER,3aWOODWARD, David", ["MEITZENHEIMER", "WOODWARD, David"]),
        ("Lee,Jalen B.; Ollman,Joe", ["Lee,Jalen B.", "Ollman,Joe"]),
        ("Hunter, Jacobi:Hall, P. J.", ["Hunter, Jacobi", "Hall, P. J."]),
        ("Watkins, DamonThomas, Will II", ["Watkins, Damon", "Thomas, Will II"]),
        ("OGBURN,Jr., Da", ["OGBURN,Jr., Da"]),
        ("Royal, III,Ronnie", ["Royal, III,Ronnie"]),
        ("MacCormack III,Bo", ["MacCormack III,Bo"]),
        (",N. Delaney-ManLipscomb,Brian", ["N. Delaney-Man", "Lipscomb,Brian"]),
        # a first name with a capital inside stays whole, and so does the next surname
        ("GOFF, TraDariuADAMS, Blake", ["GOFF, TraDariu", "ADAMS, Blake"]),
        ("SIMON,DaShawnTERRELL,Jr.,Dav", ["SIMON,DaShawn", "TERRELL,Jr.,Dav"]),
        ("LEE, DaJonMcCORD, Shawn", ["LEE, DaJon", "McCORD, Shawn"]),
        ("Curney, EdStephens-McQueen, T.", ["Curney, Ed", "Stephens-McQueen, T."]),
        ("Vinson,HalLondonII,Bryan", ["Vinson,Hal", "LondonII,Bryan"]),
        ("WASHINGTON, JesALEXANDER III", ["WASHINGTON, Jes", "ALEXANDER III"]),
        ("BLASSER, KenUKELEGHARANYA R", ["BLASSER, Ken", "UKELEGHARANYA R"]),
        # two readings, or none
        ("Dan DelGrosso Carter Raleigh", []),
        ("WIGGINSV. SMITH", []),
        ("Simon D. Walker", []),
        ("Harris,JAdams III", []),
        ("Jones, A.Sayles III", []),
        ("COUNCE, CPRATHER JR.", []),
        ("QUINTON,JOCHI,V", []),
        ("ROTHSCHILLER, JBARNWELL, Jr.", []),
        # the team, not a player
        ("San Diego State", []),
        ("Army West Point", []),
        ("touch by receiving team", []),
    ],
)
def test_names_that_run_together(group: str, names: list[str]) -> None:
    """Groups as the saved pages print them."""
    assert _split_tacklers(group) == names


def test_every_named_stop_of_a_page_has_a_tackler() -> None:
    """South Dakota St. at Missouri St., 2015, whose pages separate no two tacklers."""
    df = parse_cfb_ncaa_pbp(_variant("230304"))
    row = df.filter(pl.col("play_text").str.contains("Jesse BobbitJe Ryan Butler")).row(0, named=True)
    assert (row["tackler_1"], row["tackler_2"]) == ("Jesse Bobbit", "Je Ryan Butler")
    runs = df.filter((pl.col("play_type") == "rush") & pl.col("play_text").str.contains(r"\([A-Z][a-z]"))
    assert runs.height == 52 and runs.get_column("tackler_1").null_count() == 0


def test_the_name_after_an_incompletion_broke_the_pass_up() -> None:
    """2019 pages put the breakup in the tackler's place; nobody is tackled on an incompletion."""
    for game, breakups in {"1735106": 3, "1735120": 5, "1735539": 2, "1735890": 11, "1736435": 7}.items():
        incomplete = parse_cfb_ncaa_pbp(_variant(game)).filter(
            (pl.col("pass_complete") == False) & pl.col("is_turnover").is_null() & (pl.col("no_play") == False)
        )
        assert incomplete.get_column("tackler_1").null_count() == incomplete.height
        assert incomplete.get_column("broken_up_by").count() == breakups  # both teams' official PBU


def test_a_fumble_keeps_the_man_who_forced_the_stop_and_names_who_recovered() -> None:
    df = parse_cfb_ncaa_pbp(_variant("1735539"))
    sack = df.filter(pl.col("play_text").str.starts_with("Tyler Pullum sacked for loss of 9")).row(0, named=True)
    assert (sack["tackler_1"], sack["fumble_recovered_by"], sack["fumble_recovery_team"]) == (
        "Jalen Porter",
        "Nasir Player",
        "ETSU",
    )
    # a returner who falls on his own fumble: his team keeps it
    kick = df.filter(pl.col("play_text").str.contains("fumble by Jeffery Brewer")).row(0, named=True)
    assert (kick["fumble_recovered_by"], kick["fumble_recovery_team"]) == ("Jeffery Brewer", "Shorter")


# --- NC2: touchdown and PAT printed in one row (1735120) -----------------------


def test_td_and_pat_in_one_row_is_the_scoring_play() -> None:
    df = parse_cfb_ncaa_pbp(_variant("1735120"))
    both = df.filter(pl.col("play_text").str.contains("TOUCHDOWN") & pl.col("play_text").str.contains("kick attempt"))
    assert both.height == 6
    assert set(both.get_column("play_type").to_list()) == {"rush", "pass"}
    assert both.get_column("is_touchdown").all()
    row = both.filter(pl.col("play_text").str.starts_with("BEAUDRY, Mike rush for 2 yards")).row(0, named=True)
    assert (row["rusher"], row["yards_gained"], row["end_yard_line"]) == ("BEAUDRY, Mike", 2, "WAGNER0")


# --- NC1: a recovered fumble is a turnover only when the OTHER team recovered ---
# 6386512 Houston @ Oregon St. (2025): own recoveries ("... recovered by OSU ..." in an
#   Oregon St. drive); 6386493 Western Ky. @ LSU (2025): one own, one by the defense


def test_own_recovery_is_not_a_turnover() -> None:
    df = parse_cfb_ncaa_pbp(_variant("6386512"))
    own = df.filter(
        pl.col("play_text").str.contains("fumbled by")
        & pl.col("play_text").str.contains("recovered by OSU")
        & (pl.col("offense") == "Oregon St.")
    )
    assert own.height >= 2
    assert own.get_column("is_fumble").all()
    assert not own.get_column("is_turnover").any()
    assert own.get_column("turnover_type").null_count() == own.height
    df = parse_cfb_ncaa_pbp(_variant("6386493"))
    lsu = df.filter(pl.col("play_text").str.contains("recovered by LSU Van Buren")).row(0, named=True)
    wku = df.filter(pl.col("play_text").str.contains("recovered by WKU Flowers")).row(0, named=True)
    assert (lsu["offense"], lsu["is_turnover"], lsu["turnover_type"]) == ("LSU", False, None)
    assert (wku["offense"], wku["is_turnover"], wku["turnover_type"]) == ("LSU", True, "fumble")


# --- own-side vote tie-break (NC9) --------------------------------------------


def test_own_side_tie_broken_by_kickoff_geometry() -> None:
    """A tied first-snap vote is settled by where the kickoffs were spotted, never by name order.

    Samford @ The Citadel (6414322): the true assignment is the one that sorts SECOND
    (Samford -> SAM, The Citadel -> CIT), so an alphabetical fallback would mirror the game.
    The real rows are sliced to equally many own-side and opponent-side drive starts.
    """
    rows = parse_cfb_ncaa_pbp(
        (FIX / "mfb_play_by_play_6414322.html").read_text(encoding="utf-8"), contest_id="6414322"
    ).to_dicts()
    truth = {"Samford": "SAM", "The Citadel": "CIT"}
    assert _own_side_codes(rows) == truth
    firsts: dict[int, dict] = {}
    for r in rows:
        if r["yard_line_side"] and r["play_type"] in _SCRIMMAGE_TYPES:
            firsts.setdefault(r["drive_number"], r)
    own = [dn for dn, r in firsts.items() if truth[r["offense"]] == r["yard_line_side"]]
    opp = [dn for dn, r in firsts.items() if truth[r["offense"]] != r["yard_line_side"]]
    n = min(len(own), len(opp))
    assert n >= 1
    keep = set(own[:n]) | set(opp[:n])
    tied = [r for r in rows if r["drive_number"] in keep or r["play_type"] == "kickoff"]
    assert _own_side_codes(tied) == truth
    # no kickoffs either: the documented last resort is the alphabetical pairing
    assert _own_side_codes([r for r in tied if r["play_type"] != "kickoff"]) == {"Samford": "CIT", "The Citadel": "SAM"}


def test_a_yard_line_token_is_not_a_player_name() -> None:
    """ "pass incomplete ... thrown to NHVN21" names a SPOT, not a receiver.

    The bare "First Last" name form must end on a non-word character, or it reads the
    side code out of the yard-line token and emits it as ``receiver`` (inflating
    ``target``). Every committed fixture is checked: no participant may be a bare
    all-caps code.
    """
    df = parse_cfb_ncaa_pbp(_variant("6386300"), contest_id="6386300")
    # a row whose text names only the SPOT must leave receiver null
    spot_only = df.filter(
        pl.col("play_text").str.contains("thrown to NHVN") & ~pl.col("play_text").str.contains(" to [A-Z][a-z]")
    )
    assert spot_only.height > 0
    assert spot_only.get_column("receiver").null_count() == spot_only.height
    for path in sorted(FIX.glob("*.html")):
        every = parse_cfb_ncaa_pbp(path.read_text(encoding="utf-8"), contest_id="x")
        for col in ("rusher", "passer", "receiver", "kicker", "punter", "returner"):
            codes = [
                v
                for v in every.get_column(col).drop_nulls().to_list()
                # a side code: a short bare all-caps token ("NHVN", "AU", "AKRON").
                # A 2019-era lone surname ("ALEXANDER-STEVE") is intended, as is "TEAM".
                if v.isupper() and not set(v) & set(",. -'") and len(v) <= 5 and v != "TEAM"
            ]
            assert codes == [], f"{path.name}:{col} -> {codes}"


def test_initials_keep_their_own_period() -> None:
    """ "Hutchinson,K.D." is two initials, not a word with a sentence period."""
    df = parse_cfb_ncaa_pbp(_variant("6386493"), contest_id="6386493")
    assert "Hutchinson,K.D." in df.get_column("receiver").to_list()
    old = parse_cfb_ncaa_pbp(_variant("1736435"), contest_id="1736435")
    assert "Walker, A.J." in old.get_column("rusher").to_list()


@pytest.mark.parametrize(
    ("text", "distance", "made"),
    [
        # real play text, contest/game_play_number noted
        ("MOFFITT, Shawn field goal attempt from 32 GOOD, clock 00:58.", 32, True),  # 688871 #82 (2013)
        (
            "Jesse Aguilar field goal attempt from 45 MISSED - wide left, spot at SJ28, clock 09:34.",
            45,
            False,
        ),  # 688872 #111 (2013)
        (
            "STINNETT,Cade field goal attempt from 51 MISSED - short, spot at NCAT34, clock 14:55.",
            51,
            False,
        ),  # 1519846 #151 (2018)
        (
            "Layous,Samer field goal attempt from 34 yards NO GOOD (H: Mannino,Sonny, LS: McElderry,Aidan), clock 00:24.",
            34,
            False,
        ),  # 6386297 #92 (2025)
    ],
)
def test_field_goal_outcome_in_both_text_eras(text: str, distance: int, made: bool) -> None:
    """The 2013-2023 "MISSED" wording sets fg_made False; it was null for ~1,100 misses a season."""
    out = _decompose_play_text(text)
    assert (out["play_type"], out["fg_distance"], out["fg_made"]) == ("field_goal", distance, made)


@pytest.mark.parametrize(
    ("text", "kind", "kicker", "returner"),
    [
        # an onside kick: "<kicker> onside kickoff" (347 in 2025; the kicker and returner went unread)
        (
            "(01:30) Kobzeff,Ryan onside kickoff 14 yards to the FS49 Watson,Kaina return 0 yards to the FS49.",
            "kicker",
            "Kobzeff,Ryan",
            "Watson,Kaina",
        ),
        # no kicker named
        (
            "kickoff 64 yards to the SCSU01 Jones,Johnny return 6 yards to the SCSU07 (Wynn,Jeremiah).",
            "kicker",
            None,
            "Jones,Johnny",
        ),
        # a quoted nickname between the returner and "return"
        (
            '(12:42) Junko,Caleb kickoff 61 yards to the NC ST04 Scott,Jayden "Duke" return 38 yards to the NC ST42.',
            "kicker",
            "Junko,Caleb",
            "Scott,Jayden",
        ),
        # a curly apostrophe inside a name: it used to cut the name short ("Malau")
        (
            "(00:11) Winsor,AJ punt 53 yards to the FRES45 Malau\u2019ulu,Jordan return 11 yards to the OST44.",
            "punter",
            "Winsor,AJ",
            "Malau\u2019ulu,Jordan",
        ),
        # no punter named
        (
            "punt 37 yards to the ASU20 Matthews,Ja'Coby return for loss of 1 yard to the ASU19.",
            "punter",
            None,
            "Matthews,Ja'Coby",
        ),
        # a kick of "1 yard" or a negative distance
        (
            "Daffer,Owen onside kickoff 1 yard to the SUBR36 Lee,Frank return 0 yards to the SUBR36.",
            "kicker",
            "Daffer,Owen",
            "Lee,Frank",
        ),
        (
            "Nick Carden punt -6 yards to the AAMUFB30, OJ ONeal return 4 yards to the AAMUFB26.",
            "punter",
            "Nick Carden",
            "OJ ONeal",
        ),
    ],
)
def test_a_kick_returner_is_read_whatever_precedes_the_kick(
    text: str, kind: str, kicker: "str | None", returner: str
) -> None:
    """The kick regexes needed "<kicker> kickoff|punt"; an onside kick, an unnamed kicker, a nickname or a curly
    apostrophe lost the returner, and the validation's returner rules flagged those 45 2025 rows."""
    out = _decompose_play_text(text)
    assert (out[kind], out["returner"]) == (kicker, returner)


@pytest.mark.parametrize(
    ("text", "field", "yards"),
    [
        ("Daffer,Owen onside kickoff 1 yard to the SUBR36 Lee,Frank return 0 yards to the SUBR36.", "kick_yards", 1),
        # the page's sign error on a touchback: the distance stays unknown rather than -50
        ("Cottingham, M. kickoff -50 yards to the PVAM0, touchback.", "kick_yards", None),
        ("Nick Carden punt -6 yards to the AAMUFB30, OJ ONeal return 4 yards to the AAMUFB26.", "punt_yards", None),
        ("Smith,Joe punt 1 yard to the ABC30, out of bounds.", "punt_yards", 1),
    ],
)
def test_a_kick_distance_is_read_only_when_it_is_not_negative(text: str, field: str, yards: "int | None") -> None:
    assert _decompose_play_text(text)[field] == yards


def test_a_nickname_after_any_actor_is_skipped() -> None:
    """A quoted nickname stopped every actor regex, not only the returner's (2013-2026: 241 rushes, 16 passes)."""
    rush = _decompose_play_text(
        'No Huddle-Shotgun Scott,Jayden "Duke" rush right for 1 yard gain to the UM46 (Kelly,Nick).'
    )
    assert (rush["rusher"], rush["run_direction"], rush["tackler_1"]) == ("Scott,Jayden", "right", "Kelly,Nick")
    pas = _decompose_play_text(
        'No Huddle-Shotgun Lacey Jr.,Karle "KJ" pass complete short left to Bishop Jr.,Jermaine.'
    )
    assert (pas["passer"], pas["receiver"]) == ("Lacey Jr.,Karle", "Bishop Jr.,Jermaine")
    # a challenge's quoted subject is not a nickname and keeps its flag
    review = _decompose_play_text(
        "Hackett,Mason rush left for 2 yards gain to the BU08 (Hubbard,Dawson). "
        'BU is challenging the ruling on the field - "Fumble". PLAY STANDS.'
    )
    assert review["is_fumble"] is True


# --- named defenders and the try unit (PR E, NCAA leg) -------------------------------------------

_BUNDLES = Path(__file__).resolve().parent / "ncaa_pbp" / "fixtures"


def _bundle_pbp(name: str) -> pl.DataFrame:
    import gzip
    import json

    with gzip.open(_BUNDLES / f"{name}.json.gz", "rt", encoding="utf-8") as fh:
        return parse_cfb_ncaa_pbp(json.load(fh)["play_by_play"])


@pytest.mark.parametrize(
    ("column", "phrase"),
    [
        ("hurrier_1", "QB hurried by"),
        ("broken_up_by", "broken up by"),
        ("forced_by", "forced by"),
        ("holder", "(H: "),
        ("long_snapper", "LS: "),
    ],
)
@pytest.mark.parametrize("name", ["final_fbs_6386337", "final_fcs_6386315"])
def test_every_named_defender_and_try_unit_phrase_is_lifted(name, column, phrase) -> None:
    """Each phrase on a real page fills its column, and the column is never filled without it."""
    df = _bundle_pbp(name)
    said = pl.col("play_text").str.contains(phrase, literal=True)
    assert df.filter(said).height > 0 or column == "forced_by"
    assert df.filter(said & pl.col(column).is_null()).height == 0
    assert df.filter(~said & pl.col(column).is_not_null()).height == 0


def test_named_actors_read_the_pages_own_names() -> None:
    df = _bundle_pbp("final_fbs_6386337")

    def first(col: str) -> dict:
        return df.filter(pl.col(col).is_not_null()).row(0, named=True)

    two = first("hurrier_2")  # "QB hurried by Batiste,Deshaun and Sweeney,Jayden."
    assert (two["hurrier_1"], two["hurrier_2"]) == ("Batiste,Deshaun", "Sweeney,Jayden")
    assert first("forced_by")["forced_by"] == "Horton,Zyere"
    kick = first("holder")  # "(H: Lupo,Logan, LS: Lee,Jackson)"
    assert (kick["holder"], kick["long_snapper"]) == ("Lupo,Logan", "Lee,Jackson")
    # the holder group is not a tackle
    assert kick["tackler_1"] is None
    assert df["hurrier_2"].drop_nulls().len() == 1


def test_a_penalty_notes_bracketed_player_is_not_a_named_defender() -> None:
    """Only the play before "PENALTY" is read, as for the tacklers."""
    out = _decompose_play_text(
        "(05:42) Shotgun Raiola,Dylan pass incomplete deep right to Neyor,Isaiah thrown to IND30 "
        "PENALTY IND Pass Interference (Johnson,Jamier) 15 yards from NEB35 to NEB50, 1ST DOWN. NO PLAY."
    )
    assert out["penalty_player"] == "Johnson,Jamier"
    assert all(out[k] is None for k in ("hurrier_1", "broken_up_by", "forced_by", "holder", "tackler_1"))


@pytest.mark.parametrize(
    ("text", "actors"),
    [
        # 2013-18
        ("SAINT JUSTE, D. rush for 2 yards to the UH27 (Looney, James:Mekari, Tony).", {"rusher": "SAINT JUSTE, D."}),
        ("KILLINS, JR., Adrian rush for 3 yards to the UCF34 (THOMAS, Micah).", {"rusher": "KILLINS, JR., Adrian"}),
        (
            "BROWN JR., J. rush for 1 yard to the UT37 (Solomon,A.).",
            {"rusher": "BROWN JR., J.", "tackler_1": "Solomon,A."},
        ),
        ("Newman, J rush up middle for 3 yards to the USU3 (LEFEGED JR, T.).", {"tackler_1": "LEFEGED JR, T."}),
        ("Shotgun, No Huddle, Jamabo rush for 7 yards to the UCLA32 (Drew, Damariay).", {"rusher": "Jamabo"}),
        # 2021-26
        (
            "Van Dyke,Tyler pass complete to Harley,Mike for 5 yards to the UM33 (Woods,J'Marick).",
            {"passer": "Van Dyke,Tyler", "receiver": "Harley,Mike"},
        ),
        (
            "(15:00) de Laura,Jayden pass complete to Stribling,De'Zhaun for 7 yards to the WSU32 (Camarena,Evan).",
            {"passer": "de Laura,Jayden", "receiver": "Stribling,De'Zhaun"},
        ),
        (
            "(10:48) Shotgun McNamara,Cade pass incomplete short left to Vander Zee,Reece thrown to IOWA37",
            {"receiver": "Vander Zee,Reece", "formation": "Shotgun"},
        ),
        ("Kneel down by Rogers,Will at MSU01 for loss of 2 yards.", {"rusher": "Rogers,Will", "play_type": "kneel"}),
        ("(01:57) Kneel down by Castellanos,Tommy at ALA31 for loss of 2 yards.", {"rusher": "Castellanos,Tommy"}),
        # the team takes the knee: the box gives it to no player
        ("Kneel down by Western Ky. at WKU25 for loss of 3 yards.", {"rusher": None, "yards_gained": -3}),
        # the word after a "First Last," starts the next clause
        (
            "Kyle Shurmur pass incomplete to Kalija Lipscomb, QB hurry by Harris, Charles.",
            {"play_type": "pass", "receiver": "Kalija Lipscomb"},
        ),
        (
            "Adrian Martinez pass incomplete to JD Spielman, PENALTY NIU personal foul (FOSTER, Traysho) 15 yards to "
            "the NIU19, 1ST DOWN NEB, NO PLAY.",
            {"receiver": "JD Spielman"},
        ),
        # a school's state in brackets stopped nobody, a nickname in brackets is part of the name (all 2026)
        ("(00:06) Kneel down by Miami (OH) at MIA17 for loss of 1 yard.", {"tackler_1": None}),
        (
            "No Huddle-Shotgun Triplett,Jayden pass incomplete short middle thrown to LN(PA)33 broken up by Keys,Byron.",
            {"tackler_1": None, "broken_up_by": "Keys,Byron"},
        ),
        (
            "No Huddle-Shotgun Flottmeyer,Jackson pass complete short left to Clark,Julius caught at UST42, for 2 yards "
            "to the UST42 (St. Thomas (MN)).",
            {"receiver": "Clark,Julius", "tackler_1": None},
        ),
        (
            "No Huddle-Shotgun Smith Jr.,Kenny rush middle for 5 yards loss to the MON16 (Walker,Scott (Tre)).",
            {"tackler_1": "Walker,Scott", "tackler_2": None},
        ),
        (
            "(01:16) No Huddle-Shotgun Hellums,Cale pass complete short middle to Howard,Samari caught at Bryant26, for "
            "12 yards to the Bryant25 QB hurried by Walker,Scott (Tre) (Carter,Ezra), 1ST DOWN.",
            {"hurrier_1": "Walker,Scott", "tackler_1": "Carter,Ezra"},
        ),
        (
            "No Huddle-Shotgun Boyd,Quinn rush left for 4 yards gain to the STON12 fumbled by Boyd,Quinn at STON08 forced "
            "by Tyler Williams,Ryan recovered by BRY Walker,Scott (Tre) at STON12, End Of Play.",
            {"forced_by": "Tyler Williams,Ryan", "tackler_1": None},
        ),
        # and a player whose first name is QB keeps it
        (
            "Shotgun Baxter,CJ rush right for 2 yards gain to the UK38 (Reese,QB; Woodson,Caleb).",
            {"rusher": "Baxter,CJ", "tackler_1": "Reese,QB", "tackler_2": "Woodson,Caleb"},
        ),
        # an enforced foul: the box credits the run to the foul's spot, the number in parentheses, unless it is longer
        (
            "No Huddle-Shotgun Taylor,Will rush left for 19 yards gain (12) to the SCS00, End Of Play P"
            "ENALTY CLE Illegal Block in Back (Ngata,Joseph) 10 yards from SCS07 to SCS17.",
            {"play_type": "rush", "rusher": "Taylor,Will", "yards_gained": 12},
        ),
        (
            "No Huddle-Shotgun Sherrod,Malik rush left for 2 yards gain (3) to the USU30 (Tafisi,MJ; Ha"
            "rris,Simeon) PENALTY USU Holding (Migao,Enoka) 10 yards from USU29 to USU19, 1ST DOWN.",
            {"play_type": "rush", "yards_gained": 2},
        ),
        # a run that names no runner (2025) is still a run
        (
            "No Huddle-Shotgun rush right for 0 yards to the SCSU07 (Barker,Joshua).",
            {"play_type": "rush", "rusher": None, "yards_gained": 0, "formation": "No Huddle-Shotgun"},
        ),
        (
            "rush for 4 yards loss to the UCA17 fumbled by at recovered by MSU Shelley,Jason at UCA17, End Of Play.",
            {"play_type": "rush", "rusher": None, "yards_gained": -4},
        ),
        # a lone V is an initial, and an accented letter is a letter
        (
            "Driskel,J. middle pass complete to Showers,V. for 5 yards to the UF41 (EMILIEN, V.).",
            {"receiver": "Showers,V.", "tackler_1": "EMILIEN, V."},
        ),
        ("Lee, V. pass incomplete to Summers, M..", {"passer": "Lee, V.", "receiver": "Summers, M."}),
        (
            "(02:11) No Huddle-Shotgun Muñoz,Richie pass complete short left to Bennee,Noah caught at WSU31, for 9 "
            "yards to the WSU41 (Vedder,Zelmar), 1ST DOWN.",
            {"passer": "Muñoz,Richie", "receiver": "Bennee,Noah"},
        ),
        ("\u0160imi\u0107,Ana rush for 5 yards to the UF41.", {"play_type": "rush", "rusher": "\u0160imi\u0107,Ana"}),
        # a timeout noted on a play is not the play; a bare one still is
        (
            "SMITH, Alonzo rush for 2 yards to the MIAMI12 (DILL, DAndre), timeout Central Michigan, clock 05:59.",
            {"play_type": "rush", "rusher": "SMITH, Alonzo", "yards_gained": 2},
        ),
        (
            "1st and 10, timeout USF, clock 10:02, FLOWERS, Quinto rush for 17 yards to the SU2, 1ST DOWN USF "
            "(Scissum, C.).",
            {"play_type": "rush", "rusher": "FLOWERS, Quinto", "yards_gained": 17},
        ),
        ("1st and 10, timeout UAB, clock 01:12.", {"play_type": "timeout"}),
        ("Timeout South Alabama, clock 02:00.", {"play_type": "timeout"}),
        # a run out of punt formation
        (
            "PUNT, Trevor Spence rush for 4 yards to the ISU38, 1ST DOWN ISU (Feeney, Travis).",
            {"play_type": "rush", "rusher": "Trevor Spence", "yards_gained": 4},
        ),
        ("PUNT, Case Cookus punt 26 yards to the ASU3, downed.", {"play_type": "punt", "punter": "Case Cookus"}),
    ],
)
def test_names_of_several_words_and_kneels_name_the_player(text, actors):
    row = _decompose_play_text(text)
    assert {k: row[k] for k in actors} == actors
