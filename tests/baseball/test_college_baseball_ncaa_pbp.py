"""Offline structural tests for the stats.ncaa.org college-baseball pbp parser.

Parses committed real-game fixtures (never synthetic): three D1 games captured
2026-07-17. Asserts schema stability, the empty-input contract, full play-type
classification (0 unknown), decomposition correctness, and two strong end-to-end
invariants -- ``runs_scored`` sums to the final score, and ``scoring_runners``
has one entry per run.
"""

from __future__ import annotations

from pathlib import Path

import time
import polars as pl
import pytest

from sportsdataverse.baseball.college_baseball.college_baseball_ncaa_pbp import (
    PBP_SCHEMA,
    _decompose,
    decompose_college_baseball_plays,
    parse_college_baseball_ncaa_pbp,
)

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "college_baseball_ncaa"
GAMES = sorted(FIX.glob("mba_pbp_*.html"))


def _parse(p: Path) -> pl.DataFrame:
    return parse_college_baseball_ncaa_pbp(p.read_text(encoding="utf-8"), contest_id=p.stem.split("_")[-1])


def test_fixtures_present() -> None:
    assert len(GAMES) >= 3, "need multiple captured games"


def test_returns_documented_schema() -> None:
    df = _parse(GAMES[0])
    assert df.columns == list(PBP_SCHEMA.keys())
    assert df.height > 50


def test_empty_input_is_zero_row_with_schema() -> None:
    df = parse_college_baseball_ncaa_pbp("")
    assert df.height == 0
    assert df.columns == list(PBP_SCHEMA.keys())


def test_zero_unknown_play_type_all_games() -> None:
    for p in GAMES:
        df = _parse(p)
        assert df.filter(pl.col("play_type") == "unknown").height == 0, p.name


def test_runs_scored_reconciles_to_final_score() -> None:
    # every run is counted exactly once: sum(runs_scored) == final away+home.
    for p in GAMES:
        df = _parse(p)
        final = (df.get_column("score_away").max() or 0) + (df.get_column("score_home").max() or 0)
        assert df.get_column("runs_scored").sum() == final, p.name


def test_scoring_runners_has_one_name_per_run() -> None:
    for p in GAMES:
        df = _parse(p)
        bad = df.filter(pl.col("scoring_runners").list.len() != pl.col("runs_scored"))
        assert bad.height == 0, p.name


def test_inning_and_half_and_teams() -> None:
    df = _parse(GAMES[0])
    assert df.get_column("inning").min() == 1
    assert set(df.get_column("inning_top_bot").unique().to_list()) <= {"top", "bot"}
    # batting/fielding are the two team names, never equal
    assert df.filter(pl.col("batting") == pl.col("fielding")).height == 0


def test_substitutions_have_no_batter() -> None:
    df = _parse(GAMES[0])
    subs = df.filter(pl.col("play_type") == "substitution")
    assert subs.height > 0
    assert subs.get_column("batter").is_null().all()
    # every play but a substitution or a "No play." row (``other``) resolves a batter
    non_sub = df.filter(pl.col("play_type").is_in(["substitution", "other"]) == False)  # noqa: E712
    assert non_sub.get_column("batter").is_not_null().all()


def test_hits_and_outs_and_counts() -> None:
    df = _parse(GAMES[0])
    hits = df.filter(pl.col("is_hit") == True)  # noqa: E712
    assert hits.height > 0
    assert set(hits.get_column("play_type").unique().to_list()) <= {"single", "double", "triple", "home_run"}
    # a pitch count implies both balls and strikes are set
    counted = df.filter(pl.col("count_balls").is_not_null())
    assert counted.get_column("count_strikes").is_not_null().all()
    assert counted.get_column("count_balls").is_between(0, 4).all()
    assert counted.get_column("count_strikes").is_between(0, 3).all()


def test_double_play_is_two_outs() -> None:
    dps = _parse(GAMES[0]).filter(pl.col("is_double_play") == True)  # noqa: E712
    if dps.height:  # DP present in this game
        assert (dps.get_column("outs_on_play") == 2).all()


def test_specific_decomposition() -> None:
    # contest 6357953: "Osoria, D. singled to center field, 2 RBI ...3a Ballinger, B
    # scored3a Brooks, M. scored." -> single, 2 RBI, 2 runs, both runners named.
    df = parse_college_baseball_ncaa_pbp(
        (FIX / "mba_pbp_6357953.html").read_text(encoding="utf-8"), contest_id="6357953"
    )
    hit = df.filter(pl.col("description").str.starts_with("Osoria, D. singled to center field, 2 RBI"))
    assert hit.height == 1
    row = hit.row(0, named=True)
    assert row["play_type"] == "single"
    assert row["rbi"] == 2
    assert row["runs_scored"] == 2
    assert row["fielded_position"] == "center field"
    assert set(row["scoring_runners"]) == {"Ballinger, B", "Brooks, M."}


def test_return_as_pandas() -> None:
    import pandas as pd

    df = parse_college_baseball_ncaa_pbp(GAMES[0].read_text(encoding="utf-8"), return_as_pandas=True)
    assert isinstance(df, pd.DataFrame)
    assert list(df.columns) == list(PBP_SCHEMA.keys())


# --- decompose_college_baseball_plays (row-level entry point) --------------


def test_decompose_rows_matches_html_parse() -> None:
    """Legacy-shaped rows (combined ``score`` string) resolve into the same
    columns/values the HTML path produces -- the reconciliation contract for
    the R-era baseballr-data trees."""
    from sportsdataverse.baseball.college_baseball import decompose_college_baseball_plays

    rows = [
        {
            "inning": 1,
            "inning_top_bot": "top",
            "batting": "Texas A&M",
            "fielding": "Florida",
            "score": "0-0",
            "description": "Moss, J. singled to left field (1-2 KBFX).",
        },
        {
            "inning": 9,
            "inning_top_bot": "bot",
            "score": "3-2",
            "description": "Langford struck out swinging (2-2 FBKS).",
        },
    ]
    df = decompose_college_baseball_plays(rows)
    assert df.columns == list(PBP_SCHEMA.keys())
    assert df.get_column("play_number").to_list() == [1, 2]
    r0 = df.row(0, named=True)
    assert r0["play_type"] == "single" and r0["is_hit"] is True
    assert (r0["score_away"], r0["score_home"]) == (0, 0)
    assert r0["pitch_sequence"] == "KBFX"
    r1 = df.row(1, named=True)
    assert r1["play_type"] == "strikeout" and r1["strikeout_type"] == "swinging"
    assert (r1["score_away"], r1["score_home"]) == (3, 2)


def test_decompose_empty_is_zero_row_with_schema() -> None:
    from sportsdataverse.baseball.college_baseball import decompose_college_baseball_plays

    df = decompose_college_baseball_plays([])
    assert df.height == 0 and df.columns == list(PBP_SCHEMA.keys())


def test_count_columns_stay_integer_under_pandas() -> None:
    """B-L36: the documented integer count columns are nullable Int64 under pandas, not float64."""
    p = GAMES[0]
    pdf = parse_college_baseball_ncaa_pbp(
        p.read_text(encoding="utf-8"), contest_id=p.stem.split("_")[-1], return_as_pandas=True
    )
    assert pdf["count_balls"].isna().any() and pdf["count_balls"].notna().any()  # the capture has both
    assert {str(pdf[c].dtype) for c in ("count_balls", "count_strikes", "rbi", "inning")} == {"Int64"}


# Real descriptions from captured stats.ncaa.org pages (baseballr-data ncaa/raw/<season>), one per runner-clause
# format: run-on with no separator (2012-2021), colon (2016-2021), "3a"/";" (2022+), plus the clause shapes that
# used to drop a run. (description, runs_scored, scoring_runners, outs_on_play)
_RUNNER_CASES = [
    # 2016 contest 292583: clauses run on after the count; two runs, no separator anywhere
    (
        "PARRISH, M. singled to left field, RBI (0-2) TAYLOR, B. advanced to second HALLUM, C. scored.",
        1,
        ["HALLUM, C."],
        0,
    ),
    (
        "Adams, K. walked, RBI Van Asch, J. advanced to second Blaustein, D advanced to third Hogan, M. scored.",
        1,
        ["Hogan, M."],
        0,
    ),
    # 2016 / 2020: after a colon
    ("Nichting singled through the right side, RBI (2-2 SBSB): Sherer scored, unearned.", 1, ["Sherer"], 0),
    (
        "BROOKS, D. singled through the left side, RBI (0-0): MILLER-GREEN advanced to second: NIELSEN, P. scored.",
        1,
        ["NIELSEN, P."],
        0,
    ),
    # 2012 contest 755683: the second out of a double play
    ("BEGEMAN grounded into double play 2b to ss to 1b (0-1) DEEDS out on the play.", 0, [], 2),
    # a runner who moves up and then scores in one clause (2024)
    (
        "COZART doubled down the 1b line; HOGUE advanced to third, scored on a throwing error by 2b, unearned.",
        1,
        ["HOGUE"],
        0,
    ),
    # the runner leads the row (2024)
    ("Mihos, D. scored on a wild pitch.", 1, ["Mihos, D."], 0),
    # the batter comes all the way round (2013)
    ("Vitaletti tripled to center field, scored on a throwing error by cf, unearned.", 1, ["Vitaletti"], 0),
    # a comma before "scored" (2013)
    ("Gilbert, T. singled to right field, RBI (1-0 B) Dixon, B, scored.", 1, ["Dixon, B"], 0),
    # a one-letter first initial on a home run (2024)
    ("C Mcguire homered to left center, RBI (0-0).", 1, ["C Mcguire"], 0),
    # the page prints the runner's name where "scored" belongs (2019 contest 1654161, 2023 contest 2398659)
    (
        "Hayes, Carter singled to left field, RBI Verlin, Nate advanced to second Free, James scored.",
        1,
        ["Free, James"],
        0,
    ),
    (
        "Ryan, Tyler doubled down the lf line, RBI Hayes, Carter advanced to third Verlin, Nate Verlin, Nate.",
        1,
        ["Verlin, Nate"],
        0,
    ),
    # the same row without its RBI, which would give the run back by itself
    (
        "Ryan, Tyler doubled down the lf line Hayes, Carter advanced to third Verlin, Nate Verlin, Nate.",
        1,
        ["Verlin, Nate"],
        0,
    ),
    (
        "Williams doubled down the rf line, 2 RBI; Hanson advanced to third; Chatfield scored; Atkinson Atkinson, unearned.",
        2,
        ["Chatfield", "Atkinson"],
        0,
    ),
    # ... or as the last item of the runner's own advance (2019 contest 1661692) or the batter's (2023 contest 2406783)
    (
        "Hunter Ruhstorfer singled to right field Dylan Watson advanced to second Kamrin Markwardt advanced to third"
        " on an error by rf, Kamrin Markwardt, unearned.",
        1,
        ["Kamrin Markwardt"],
        0,
    ),
    (
        "S. Mongelli stole second, advanced to third on a throwing error by c, S. Mongelli, unearned.",
        1,
        ["S. Mongelli"],
        0,
    ),
    # "advanced to home" is a run (2023 contest 2396369); thrown out at home is not
    (
        "HILLIER, Three grounded out to 2b, RBI; FOSTER, Cam advanced to second; TROYER, Camden advanced to third;"
        " KEETER, Nathan advanced to home on a fielder's choice.",
        1,
        ["KEETER, Nathan"],
        1,
    ),
    ("PICKENS doubled to right center (1-0) BIRKOFER advanced to home, out at home rf to ss to c.", 0, [], 1),
    # a real repeated given name or a commentary row is not a doubled-name run (2019 contest 1656406, 2023 contest
    # 2398026, 2018 contest 106623)
    ("Hague, Teddy pinch hit for Otaka, Dai Dai.", 0, [], 0),
    ("ARIBAL, Matt pinch ran for GAZDAR, Jon Jon.", 0, [], 0),
    ("Terrific sliding catch. Dah-nuh-nuh. Dah-nuh-nuh.", 0, [], 0),
    # a steal of home whose runner's name also closes the clause is one run, not two
    ("S. Mongelli stole home, S. Mongelli, unearned.", 1, ["S. Mongelli"], 0),
    # "advanced from" a base, then scored (2026 contest 6501583)
    (
        "Bloomer,Chase singled to right field (2-1 BKB)3a Mitchell,Mack advanced from second base, scored on play and a"
        " throwing error by Zirwas,Devan (E3)3a Niedzwiedz,Ryan advanced to second base.",
        1,
        ["Mitchell,Mack"],
        0,
    ),
    # a steal of home that also says "scored" is one run (2026 contest 6501583)
    ("Franck,Gage stole home, scored.", 1, ["Franck,Gage"], 0),
    # a run-on "advanced from" runner clause splits off too (CodeRabbit on #1356)
    ("Smith singled to right field, RBI Jones advanced from second base, scored.", 1, ["Jones"], 0),
    # present-tense pages (2022-2024): each run is its own sentence, or leads the row (2023 contests 2391328, 2390316)
    ("Simon homers on a line drive to left field. Brown scores. Cates scores", 3, ["Brown", "Cates", "Simon"], 0),
    ("Booker scores on steal of home", 1, ["Booker"], 0),
    (
        "Castillo hits a ground ball and reaches on an error by shortstop Weaver. Goudeau scores. Vidato scores",
        2,
        ["Goudeau", "Vidato"],
        0,
    ),
    ("Weaver grounds out to third baseman Castillo. Johnson II scores", 1, ["Johnson II"], 1),
    # two spaces before "scores" (2023 contests 2402326, 2405089)
    ("Easley  scores on wild pitch", 1, ["Easley"], 0),
    (
        "Cinton hits a ground ball and reaches on an error by shortstop Weaver. Escobar  scores",
        1,
        ["Escobar"],
        0,
    ),
]


def test_scorer_comments_on_past_tense_pages_add_no_runs() -> None:
    """2025 contest 6301797 / 2012 contest 761583: a present-tense scorer comment restates the run the row before
    already counted, so on a past-tense page it is neither a run nor a home run."""
    wp, hr = (
        decompose_college_baseball_plays([{"description": a}, {"description": b}]).to_dicts()
        for a, b in (
            (
                "Christensen advanced to second on a wild pitch; Autrey, H. advanced to third; Marthilj, T. scored.",
                "Marthiljohni scores on wild pitch on second pitch of at-bat.",
            ),
            (
                "Fratantuono homered down the rf line, 3 RBI (0-2) Fitzgerald scored H Bennett scored.",
                "Dominic Fratantuono homers just inside the right field foul pole - 2nd of.",
            ),
        )
    )
    assert [r["runs_scored"] for r in wp] == [1, 0]
    assert [r["runs_scored"] for r in hr] == [3, 0]
    assert hr[1]["play_type"] != "home_run"


def test_present_tense_rows_classify() -> None:
    """2023 contests 2391617 / 2390316 / 2392056: the present-tense verbs map to the past-tense play types."""
    rows = decompose_college_baseball_plays(
        [
            {"description": "Micah singles on a ground ball to third baseman Holmes. Jackson scores"},
            {"description": "Brown walks, McClendon pitching"},
            {"description": "Willis strikes out looking"},
            {"description": "Mims steals 2nd"},
            {"description": "Figueroa advances to 3rd on passed ball"},
            {"description": "Mims hits a ground ball and reaches on an error by shortstop Jones"},
            {"description": "Lineup changed: Fluet in at pitcher"},
        ]
    ).to_dicts()
    assert [(r["play_type"], r["is_out"]) for r in rows] == [
        ("single", False),
        ("walk", False),
        ("strikeout", True),
        ("stolen_base", False),
        ("passed_ball", False),
        ("reached_on_error", False),
        ("substitution", False),
    ]
    assert rows[-1]["batter"] is None


@pytest.mark.parametrize(("desc", "runs", "runners", "outs"), _RUNNER_CASES)
def test_runner_clauses_in_every_page_format(desc: str, runs: int, runners: "list[str]", outs: int) -> None:
    row = decompose_college_baseball_plays([{"description": desc}]).row(0, named=True)
    assert (row["runs_scored"], row["scoring_runners"], row["outs_on_play"]) == (runs, runners, outs)


def test_run_on_batter_clause_stops_before_the_runners() -> None:
    """The batter clause used to swallow the runner text, so a fielder's choice read as the batter's out (2020)."""
    row = decompose_college_baseball_plays(
        [
            {
                "description": "Bicos reached on a fielders choice (0-0) Faria advanced to second Kanbara out at third p to 3b."
            }
        ]
    ).row(0, named=True)
    assert (row["play_type"], row["is_out"], row["outs_on_play"]) == ("fielders_choice", False, 1)
    assert row["runners_advanced"] == ["Faria->second"]


def test_bare_initial_names_and_no_play_rows_classify() -> None:
    rows = decompose_college_baseball_plays(
        [{"description": "BAINER L flied out to rf (2-1)."}, {"description": "No play."}]
    ).to_dicts()
    assert [(r["batter"], r["play_type"]) for r in rows] == [("BAINER L", "flyout"), (None, "other")]


def test_bare_initial_substitution_has_no_batter() -> None:
    """A real legacy-era row ("B Hughes to p for J Barroqueir.") must stay a substitution with no batter."""
    row = decompose_college_baseball_plays([{"description": "B Hughes to p for J Barroqueir."}]).row(0, named=True)
    assert (row["play_type"], row["batter"]) == ("substitution", None)


def test_runner_led_row_and_out_after_advance() -> None:
    """2020 contest 1829869 / 2012 contest 755683: the lead runner's own advance is recorded, and a runner
    who advances and is then put out counts the out."""
    lead, thrown_out = decompose_college_baseball_plays(
        [
            {"description": "Fogel, A. advanced to second Kaler, K. advanced to third on a wild pitch."},
            {
                "description": "PICKENS doubled to right center (1-0) BIRKOFER advanced to third, out at home rf to ss to c."
            },
        ]
    ).to_dicts()
    assert (lead["play_type"], lead["runners_advanced"]) == ("wild_pitch", ["Fogel, A.->second", "Kaler, K.->third"])
    assert (thrown_out["play_type"], thrown_out["outs_on_play"]) == ("double", 1)
    # the lead runner's own run counts too (contest 2396369's clause, as a row of its own)
    home = decompose_college_baseball_plays(
        [{"description": "KEETER, Nathan advanced to home on a fielder's choice."}]
    ).row(0, named=True)
    assert (home["runs_scored"], home["scoring_runners"]) == (1, ["KEETER, Nathan"])


def test_repeated_given_name_inside_a_batter_name_does_not_split_the_clause() -> None:
    """A doubled token mid-name ("A Dai Dai singled") is not the doubled-name scoring clause."""
    row = decompose_college_baseball_plays([{"description": "A Dai Dai singled to left field."}]).row(0, named=True)
    assert (row["batter"], row["play_type"], row["is_hit"], row["runs_scored"]) == ("A Dai Dai", "single", True, 0)


def test_present_tense_steal_of_home_is_a_stolen_base_and_one_run() -> None:
    """2023 contest 2390316: "Booker scores on steal of home" is the steal itself, counted once."""
    row = decompose_college_baseball_plays([{"description": "Booker scores on steal of home"}]).row(0, named=True)
    assert (row["play_type"], row["runs_scored"], row["scoring_runners"]) == ("stolen_base", 1, ["Booker"])


@pytest.mark.parametrize(
    ("where", "description", "play_type", "scorers", "advances", "outs"),
    [
        (
            "2022 2167832",
            "Gellos,D singled to left field (0-0): 48 advanced to second.",
            "single",
            [],
            ["48->second"],
            0,
        ),
        (
            "2022 2167832",
            "Gellos,D advanced to second on a wild pitch: 48 advanced to third.",
            "wild_pitch",
            [],
            ["Gellos,D->second", "48->third"],
            0,
        ),
        (
            "2022 2167832",
            "Sherick,K tripled down the rf line, 2 RBI (3-1): Gellos,D scored: 48 scored.",
            "triple",
            ["Gellos,D", "48"],
            [],
            0,
        ),
        (
            "2017 g4315387",
            "32 reached on a fielders choice, RBI: 7 out at second 2b to ss: 1 scored.",
            "fielders_choice",
            ["1"],
            [],
            1,
        ),
        (
            "2017 g4319668",
            "Mikula,A tripled to left center, 3 RBI: Milillo,D scored: 4 scored: Mcdermott,M scored, unearned.",
            "triple",
            ["Milillo,D", "4", "Mcdermott,M"],
            [],
            0,
        ),
    ],
)
def test_a_uniform_number_after_a_colon_is_a_runner(
    where: str, description: str, play_type: str, scorers: list, advances: list, outs: int
) -> None:
    """Pages that part clauses with ":" and print a number for a name: the number moves, not the batter."""
    play = _decompose(description)
    got = (play["play_type"], play["scoring_runners"], play["runners_advanced"], play["outs_on_play"])
    assert got == (play_type, scorers, advances, outs), where
    assert play["runs_scored"] == len(scorers), where


@pytest.mark.parametrize(
    ("where", "description", "scorers"),
    [
        (
            "2022 g5212400",
            "Glass homers on a fly ball to left field. Henderson scores. 9 scores",
            ["Henderson", "9", "Glass"],
        ),
        (
            "2022 g5212400",
            "Lewis singles on a hard ground ball to center fielder Scott. 9 scores. Glass scores",
            ["9", "Glass"],
        ),
        ("2022 g5288649", "Glider Jr grounds out, shortstop Vivier to first baseman Martinez. 5 scores", ["5"]),
        ("2022 g5288778", "54 scores on error by catcher LaCourse", ["54"]),
    ],
)
def test_a_uniform_number_scores_on_a_present_tense_page(where: str, description: str, scorers: list) -> None:
    play = _decompose(description, present=True)
    assert (play["runs_scored"], play["scoring_runners"]) == (len(scorers), scorers), where
    assert _decompose(description)["runs_scored"] == 0, "a past-tense page's comments never score"


# Rows as published, with the page's own score after each: one run told twice. (contest, half, rows, scorer rows)
_RESTATED_RUNS = [
    (
        "2024 4535928",
        [
            ("Janek, W. struck out swinging (1-2 KFBS).", 10, 1),
            ("Tatom, J. stole home.", 11, 1),
            ("Tatom stole home on a delayed steal on the throw back to the mound.", 11, 1),
        ],
        [0, 1, 0],
    ),
    (
        "2022 2169460",
        [
            ("J. Rivera grounded out to 2b (2-1 BFB).", 3, 7),
            ("Riopelle scored, unearned.", 3, 8),
            ("Riopelle scored on dead ball..ball bounced and was caught/trapped by umpire.", 3, 8),
        ],
        [0, 1, 0],
    ),
    (  # the comment comes first
        "2019 1662151",
        [
            ("PAHUKOA, D. flied out to cf (0-2 FS).", 8, 1),
            ("Robbins scored on a dead ball3a ball lodged in catchers equipment after F8.", 8, 1),
            ("ROBBINS, G. scored.", 8, 2),
        ],
        [0, 0, 1],
    ),
    (  # the run is a clause of the batter's row
        "2025 6311927",
        [
            ("Pop fly fell into shallow left-center field.", 4, 2),
            (
                "PITTS, R singled to first base, bunt, RBI (0-0)3a WHITTLE, D advanced to second3a GIBBS, D scored.",
                4,
                3,
            ),
            ("Gibbs scored ahead of catcher's tag.", 4, 3),
        ],
        [0, 1, 0],
    ),
]


@pytest.mark.parametrize(("where", "rows", "runs"), _RESTATED_RUNS)
def test_a_comment_that_repeats_a_run_does_not_score_again(where: str, rows: list, runs: list) -> None:
    plays = decompose_college_baseball_plays(
        [{"inning": 7, "inning_top_bot": "top", "description": d, "score_away": a, "score_home": h} for d, a, h in rows]
    ).to_dicts()
    assert [p["runs_scored"] for p in plays] == runs, where
    comment = next(p for p, n in zip(plays[1:], runs[1:], strict=True) if n == 0)
    assert (comment["play_type"], comment["batter"], comment["scoring_runners"]) == ("other", None, []), where
    assert comment["is_scoring_play"] is False, where


@pytest.mark.parametrize(
    ("rows", "runs"),
    [
        (  # 2017 contest g4347795: S. Little follows W. Little home
            [
                ("Thompson flied out to cf (2-2 FBBF).", 3, 1),
                ("S. Little tripled to right center, RBI (3-1 BBBK): W. Little scored.", 4, 1),
                ("S. Little scored on a wild pitch.", 5, 1),
            ],
            [0, 1, 1],
        ),
        (  # 2019 contest 1655206: Na. Jones, then N. Jones
            [
                ("JONES, N. walked (3-2 KBBFBB).", 0, 1),
                ("JONES, Na. stole home.", 1, 1),
                ("KAUFFMAN tripled down the rf line, RBI (1-2 BKFF) JONES, N. scored.", 2, 1),
            ],
            [0, 1, 1],
        ),
    ],
)
def test_two_runners_of_one_name_both_score(rows: list[tuple[str, int, int]], runs: list[int]) -> None:
    """The score moves on both rows, so neither one is a comment on the other."""
    plays = decompose_college_baseball_plays(
        [{"inning": 8, "inning_top_bot": "top", "description": d, "score_away": a, "score_home": h} for d, a, h in rows]
    )
    assert plays["runs_scored"].to_list() == runs


def test_steal_of_home_comment_on_a_past_tense_page_stays_unknown() -> None:
    """A past-tense page's present-tense scorer comment is never re-read as a play (round-2 review of #1368)."""
    rows = decompose_college_baseball_plays(
        [
            {"description": "Martinez stole second."},
            {"description": "Martinez stole second."},
            {"description": "Booker scores on steal of home"},
        ]
    ).to_dicts()
    assert (rows[-1]["play_type"], rows[-1]["runs_scored"]) == ("unknown", 0)


# Real descriptions from the published ncaa_baseball_pbp seasons, a wording per row; every one was "unknown", a plain
# "out" or an unflagged sacrifice before. (season, description, play_type, sac_type, outs_on_play)
_WORDING_CASES = [
    # sacrifices: the tag of 2012-2025 pages, then the 2026 wording
    (2014, "Laird out at first c to 2b, SAC, bunt (1-0) McMullen advanced to third.", "groundout", "bunt", 1),
    (2026, "Lutterman,Hudson sacrifice fly to cf, RBI (0-0); Gates,Sam scored.", "flyout", "fly", 1),
    (
        2026,
        "Galloway,Jacob sacrifice bunt, p to 1b (0-1 K); Vance,Cooper advanced to second base.",
        "groundout",
        "bunt",
        1,
    ),
    (
        2026,
        "Siervo,Joe sacrifice fly to left center putout by lf, RBI (3-2 KFBBB); McAloose,Michael scored; Leonard,Brooks"
        " out at 2B on the play, lf to ss to 2b, in a double play.",
        "flyout",
        "fly",
        2,
    ),
    # a name or a pitch sequence that only looks like the tag
    (2015, "PLESAC, Zach struck out looking.", "strikeout", None, 1),
    (2021, "Susac, Daniel singled down the rf line.", "single", None, 0),
    (2012, "WROZEK grounded out to 1b unassisted (0-2 SF).", "groundout", None, 1),
    # runners put out
    (2015, "WOODS, J. out at second c to 2b, caught stealing.", "caught_stealing", None, 1),
    (2026, "Crighton,Jack out caught stealing at second base, c to 2b.", "caught_stealing", None, 1),
    (2020, "H. Hopkins picked off, out at first p to 1b.", "pickoff", None, 1),
    (
        2022,
        "T. Washingto picked off, advanced to second; A. Gryniewic out at home c to 1b to c, caught stealing.",
        "caught_stealing",
        None,
        1,
    ),
    (2023, "Hartong picked off.", "unknown", None, 0),  # a comment on the row before, which holds the out
    # the batter thrown out at first, or safe
    (2019, "GUERRA out at first 1b to p (0-1 K).", "groundout", None, 1),
    (
        2021,
        "J. Volpicell reached first on a fielding error by 3b J. Jackson advanced to second.",
        "reached_on_error",
        None,
        0,
    ),
    (2019, "Brandon Bay reached on catchers interference.", "catcher_interference", None, 0),
    (2014, "Vehlewald infield fly to 3b (2-1 BFB).", "popup", None, 1),
    (2026, "Pennella,JP ground-rule doubled to left field (0-1 S).", "double", None, 0),
    (2013, "ALLBRITTON, flied out to rf (0-0).", "flyout", None, 1),
    # a batter who reaches and is thrown out makes an out; the lead runner's out is not counted twice
    (2013, "Spiess singled, out at second rf to ss.", "single", None, 1),
    (2019, "Forte advanced to second on a balk.", "balk", None, 0),
    # rows that are not a play
    (2024, "Failed sacrifice bunt attempt.", "other", None, 0),
    (2014, "infield fly rule called.", "other", None, 0),
    (2022, "H: 1 LOB: 1", "other", None, 0),
    (2025, "Call was confirmed, runner out at second.", "other", None, 0),
]


@pytest.mark.parametrize(("season", "desc", "play_type", "sac_type", "outs"), _WORDING_CASES)
def test_wording_of_every_season_classifies(
    season: int, desc: str, play_type: str, sac_type: "str | None", outs: int
) -> None:
    row = decompose_college_baseball_plays([{"description": desc}]).row(0, named=True)
    assert (row["play_type"], row["sac_type"], row["outs_on_play"]) == (play_type, sac_type, outs), season
    assert row["is_sacrifice"] is (sac_type is not None)
    if play_type == "other":
        assert row["batter"] is None


def test_every_finished_half_inning_has_three_outs() -> None:
    """The outs of a half-inning add to three on every captured page, except a last half ended by a walk-off."""
    for p in GAMES:
        halves = _parse(p).group_by("inning", "inning_top_bot", maintain_order=True).agg(pl.col("outs_on_play").sum())
        assert halves.head(halves.height - 1)["outs_on_play"].to_list() == [3] * (halves.height - 1), p.name


def test_runner_put_out_after_an_advance_leads_the_row() -> None:
    """2012 contest 755563: the row opens with one runner's advance, but the play is the other runner's caught stealing."""
    row = decompose_college_baseball_plays(
        [{"description": "Mach advanced to second Champagne out at third c to 3b, caught stealing."}]
    ).row(0, named=True)
    assert (row["play_type"], row["batter"], row["is_out"], row["outs_on_play"]) == (
        "caught_stealing",
        "Champagne",
        True,
        1,
    )


def test_fielders_are_the_first_to_touch_the_ball() -> None:
    dp, err = decompose_college_baseball_plays(
        [
            {"description": "BEGEMAN grounded into double play 2b to ss to 1b (0-1) DEEDS out on the play."},
            {"description": "J. Volpicell reached first on a fielding error by 3b J. Jackson advanced to second."},
        ]
    ).to_dicts()
    assert (dp["fielded_position"], err["error_position"]) == ("2b", "3b")


@pytest.mark.parametrize(
    ("description", "batter", "play_type"),
    [
        ("O'#393aCONNELL struck out swinging (1-2 FBFS).", "O'CONNELL", "strikeout"),
        ("Van der Wel popped up to ss (1-1 SB).", "Van der Wel", "popup"),
        ("De la Cruz hit by pitch (1-0 H).", "De la Cruz", "hit_by_pitch"),
        ("de Jesus, A. fouled out to 1b.", "de Jesus, A.", "foulout"),
        ("J. jr walked.", "J. jr", "walk"),
    ],
)
def test_names_with_a_lower_case_part_or_an_escaped_apostrophe(description: str, batter: str, play_type: str) -> None:
    # real rows of the 2016 and 2026 pages
    play = _decompose(description)
    assert (play["batter"], play["play_type"]) == (batter, play_type)


# Real rows, one or more per era the wording appears in; the first item is "season contest". A "g" contest is the
# legacy R scrape. Expected values are read off the play text by hand.
@pytest.mark.parametrize(
    ("where", "description", "expected"),
    [
        # a dropped third strike is a strikeout and no out; a runner's out on the same row still counts
        (
            "2012 6355199",
            "HERNANDEZ,R struck out swinging, reached first on a wild pitch.",
            {"play_type": "strikeout", "strikeout_type": "swinging", "is_out": False, "outs_on_play": 0},
        ),
        (
            "2019 1647612",
            "EMERSON struck out swinging, reached first on a wild pitch (0-2 KSS).",
            {"play_type": "strikeout", "is_out": False, "outs_on_play": 0},
        ),
        (
            "2026 6482806",
            "Sanders,Troy struck out on a dropped third strike and reached on a wild pitch (0-3 KFS).",
            {"batter": "Sanders,Troy", "play_type": "strikeout", "is_out": False, "outs_on_play": 0},
        ),
        (
            "2012 767507",
            "White struck out swinging, reached first on a throwing error by c (1-2 BKSK) Ridings out at home 2b to c.",
            {"play_type": "strikeout", "is_out": False, "outs_on_play": 1, "error_position": "c"},
        ),
        (
            "2026 6558891",
            "Jason Green struck out swinging, reached first on a throwing error by c (0-2 KKS)3a Nick Cote out at second "
            "1b unassisted.",
            {"play_type": "strikeout", "is_out": False, "outs_on_play": 1},
        ),
        # a strikeout or a hit that ends in a double play stays the batter's strikeout or hit
        (
            "2012 756329",
            "Hein struck out swinging, hit into double play c to 1b (2-2 BBKFS) Shryock out on the play.",
            {"play_type": "strikeout", "is_double_play": True, "outs_on_play": 2, "fielded_position": "c"},
        ),
        (
            "2026 6482831",
            "Scaldeferri struck out swinging, hit into double play c unassisted (3-2 BFBBSFS); Cameron, G. out on the "
            "play, interference.",
            {"play_type": "strikeout", "is_double_play": True, "outs_on_play": 2, "fielded_position": "c"},
        ),
        (
            "2024 4541719",
            "Ragsdale singled up the middle, hit into double play cf to 2b to c (0-2 KK)3a Frias advanced to third, out "
            "on the play, assist by 2b, assist by 1b.",
            {"play_type": "single", "is_hit": True, "is_double_play": True, "outs_on_play": 2},
        ),
        # a triple play whose text does not say how the ball was hit
        (
            "2012 756367",
            "Vogelsang hit into triple play 3b to 2b, interference (0-1 K) Mercado out on the play Pak out on the play.",
            {"batter": "Vogelsang", "play_type": "groundout", "hit_trajectory": None, "outs_on_play": 3},
        ),
        (
            "2026 6498346",
            "N. Grajales hit into triple play 3b to 2b to 1b3a P. Agosto out on the play3a E. Feliciano out on the play.",
            {"play_type": "groundout", "is_double_play": False, "outs_on_play": 3, "fielded_position": "3b"},
        ),
        # "3a" glued to the position
        (
            "2018 100003",
            "Reynolds reached on a fielding error by ss3a Hamilton advanced to second3a Zubia advanced to third.",
            {"error_position": "ss", "runners_advanced": ["Hamilton->second", "Zubia->third"]},
        ),
        (
            "2022 2167817",
            "Jack Renwick reached on an error by ss3a Nolen Hester advanced to third.",
            {"play_type": "reached_on_error", "error_position": "ss", "runners_advanced": ["Nolen Hester->third"]},
        ),
        # who fielded it: the runner's clause on a fielder's choice, one man alone, the 2026 "putout by"
        (
            "2012 755539",
            "Hoelscher reached on a fielders choice Rathjen out at second ss to 2b.",
            {"play_type": "fielders_choice", "fielded_position": "ss", "outs_on_play": 1},
        ),
        (
            "2022 2168064",
            "Duffey reached on a fielder's choice (0-1)3a Haskin out at second p to ss3a Coolahan advanced to third.",
            {"fielded_position": "p", "outs_on_play": 1, "runners_advanced": ["Coolahan->third"]},
        ),
        (
            "2012 6355422",
            "STEWART lined into double play 1b unassisted (0-2); PERRET out on the play.",
            {"play_type": "double_play", "fielded_position": "1b", "outs_on_play": 2},
        ),
        (
            "2026 6437860",
            "Alvarez,Noah flied out to left center putout by cf (1-2 KBK).",
            {"play_type": "flyout", "fielded_position": "cf"},
        ),
        (
            "2012 758090",
            "Warren singled up the middle, out at second cf to c to 2b, 2 RBI Rockett scored Good scored.",
            {"play_type": "single", "fielded_position": "cf", "outs_on_play": 1, "runs_scored": 2},
        ),
        # every base gained, the batter's or stealer's own included; a base is never the fielder
        (
            "2026 6437845",
            "Goldenetz,Trevor singled to shallow right field (3-2 KBKBBF)3a Borgogno,Ty advanced from first base to third "
            "base.",
            {"fielded_position": "shallow right field", "runners_advanced": ["Borgogno,Ty->third"]},
        ),
        (
            "2012 6355182",
            "Pope stole second, advanced to third on a throwing error by c.",
            {"play_type": "stolen_base", "fielded_position": None, "runners_advanced": ["Pope->second", "Pope->third"]},
        ),
        (
            "2019 1647633",
            "SCHULEFAND singled to left field, advanced to second on the throw, RBI LITTLE scored.",
            {"runners_advanced": ["SCHULEFAND->second"], "scoring_runners": ["LITTLE"], "rbi": 1},
        ),
        (
            "2018 103362",
            "MONTENEGR0 reached on an error by ss, advanced to second on the throw (1-2 BKS) SILVESTRONE advanced to third "
            "SABIDO, F. scored, unearned.",
            {
                "batter": "MONTENEGR0",
                "fielded_position": None,
                "runners_advanced": ["MONTENEGR0->second", "SILVESTRONE->third"],
            },
        ),
        (
            "2013 660000",
            "HEALY stole second NOTT stole third, advanced to home on an error by 3b, unearned.",
            {"runs_scored": 1, "scoring_runners": ["NOTT"]},
        ),
        # names
        ("2012 756761", "delaFERAUDE grounded out to 3b.", {"batter": "delaFERAUDE", "play_type": "groundout"}),
        (
            "2023 2391561",
            "S. deMayo struck out swinging (0-2 FFFS).",
            {"batter": "S. deMayo", "play_type": "strikeout"},
        ),
        ("2022 g5197154", ". Minnis walked.", {"batter": ". Minnis", "play_type": "walk"}),
        ("2023 2391566", "Peña struck out swinging (3-2 KBBFBS).", {"batter": "Peña", "outs_on_play": 1}),
        ("2017 g4319564", "31 flied out to lf.", {"batter": "31", "play_type": "flyout"}),
        ("2017 g4326995", "J. Challenge struck out swinging.", {"batter": "J. Challenge", "play_type": "strikeout"}),
        (
            "2022 g5230936",
            "A. Williams Failed pickoff attempt, advanced to second.",
            {"batter": "A. Williams", "play_type": "runner_advance", "runners_advanced": ["A. Williams->second"]},
        ),
        (
            "2021 g5019555",
            "Trey GOSSETT Scored, on the batted ball",
            {"batter": "Trey GOSSETT", "runs_scored": 1, "scoring_runners": ["Trey GOSSETT"]},
        ),
        # a note about a review repeats an out; a real out that only says "the play" does not
        ("2022 2174831", "The call of out at first is confirmed.", {"play_type": "other", "outs_on_play": 0}),
        (
            "2026 6499571",
            "The previous call was confirmed, runner is out at 1b.",
            {"play_type": "other", "outs_on_play": 0},
        ),
        ("2024 4526466", "GS is challenging the call of out at 1st.", {"play_type": "other", "outs_on_play": 0}),
        (
            "2012 762816",
            "Opel out on the play, caught stealing, out at second p to 2b to 3b to ss.",
            {"batter": "Opel", "play_type": "caught_stealing", "outs_on_play": 1},
        ),
        (
            "2026 6486531",
            "Urban,Joey out at home, c unassisted after advancing on wild pitch.",
            {"batter": "Urban,Joey", "play_type": "out", "is_out": True, "outs_on_play": 1},
        ),
        # the batter reached: both outs are the runners' (12 seasons)
        (
            "2012 761340",
            "Cooperstone reached on a fielders choice, grounded into double play 3b to 2b (2-2 FBFB) Green, Gavin out on the "
            "play Alexander out on the play.",
            {"play_type": "double_play", "is_out": False, "is_double_play": True, "outs_on_play": 2},
        ),
        (
            "2022 2175415",
            "Rappoli reached on a fielder's choice, grounded into double play 3b to 2b to 1b to ss (1-0 B)3a Brasher out on "
            "the play3a Marra out on the play.",
            {"play_type": "double_play", "is_out": False, "outs_on_play": 2},
        ),
        (
            "2017 216029",
            "HANSON, J. grounded into triple play 3b to ss to 1b (0-0): PALACE, N. out on the play: JACOB, C. out on the play.",
            {"batter": "HANSON, J.", "play_type": "groundout", "hit_trajectory": "ground", "outs_on_play": 3},
        ),
        (
            "2013 661275",
            "Maezes out at third c to 3b, stole third.",
            {"batter": "Maezes", "play_type": "out", "outs_on_play": 1, "runners_advanced": []},
        ),
        (
            "2026 6483591",
            "Markham,Houston advanced from first base to third base on a throwing error by DiRito,Nick (E1), on a failed "
            "pickoff attempt.",
            {
                "batter": "Markham,Houston",
                "play_type": "runner_advance",
                "runners_advanced": ["Markham,Houston->third"],
            },
        ),
        ("2024 4525771", "Dante D?Amor walked (3-0 BBBB).", {"batter": "Dante D?Amor", "play_type": "walk"}),
        (
            "2022 g5197154",
            ". Patty advanced to second on a wild pitch.",
            {"batter": ". Patty", "play_type": "wild_pitch", "runners_advanced": [". Patty->second"]},
        ),
        (
            "2016 294261",
            "25 Thrasher stole second.",
            {"batter": "25 Thrasher", "runners_advanced": ["25 Thrasher->second"]},
        ),
        (
            "2017 g4296758",
            "Morrow bunted and reached on a base hit",
            {"batter": "Morrow", "play_type": "single", "is_hit": True},
        ),
        (
            "2017 g4296758",
            "Holliman hit a sacrifice bunt and was putout (2-3)",
            {"play_type": "groundout", "outs_on_play": 1},
        ),
        (
            "2020 g4946724",
            "Tarik LATCHMANSINGH reached base on Brandin Johnsons bobble(E5)",
            {"batter": "Tarik LATCHMANSINGH", "play_type": "reached_on_error"},
        ),
        # a hit keeps the place it went, whoever makes the later out
        (
            "2017 g4324191",
            "Matthew Lillard singled to right field, out at second 1b unassisted.",
            {"fielded_position": "right field", "outs_on_play": 1},
        ),
        # uniform numbers and "ten" after the separator
        (
            "2023 2408130",
            "5 reached on a fielder's choice, RBI3a 10 out at first ss to 1b3a 4 advanced to third3a 6 scored, unearned.",
            {
                "batter": "5",
                "runners_advanced": ["4->third"],
                "scoring_runners": ["6"],
                "runs_scored": 1,
                "outs_on_play": 1,
            },
        ),
        (
            "2026 6501446",
            "Hanley flied out to lf, SAC, RBI (0-0)3a ten Oever scored.",
            {"play_type": "flyout", "scoring_runners": ["ten Oever"], "runs_scored": 1},
        ),
        # home is a run, not a base gained
        (
            "2023 2396369",
            "HILLIER, Three grounded out to 2b, RBI; FOSTER, Cam advanced to second; TROYER, Camden advanced to third; "
            "KEETER, Nathan advanced to home on a fielder's choice.",
            {"runners_advanced": ["FOSTER, Cam->second", "TROYER, Camden->third"], "runs_scored": 1},
        ),
        # a dropped third strike that ends in an out
        (
            "2022 g5204440",
            "Williams struck out swinging, reached first on a wild pitch, grounded out to c unassisted3a Kosmider advanced to second.",
            {"play_type": "strikeout", "is_out": True, "outs_on_play": 1},
        ),
        # a base the runner is put out at is not a base gained
        (
            "2017 209413",
            "Pope singled through the right side (0-0): A. Robinson advanced to second, out at second rf to ss.",
            {"play_type": "single", "runners_advanced": [], "outs_on_play": 1},
        ),
        (
            "2023 2392004",
            "Fitzwater struck out swinging, reached first on a wild pitch, out at second c to ss.",
            {"play_type": "strikeout", "is_out": True, "outs_on_play": 1},
        ),
        (
            "2022 g5263361",
            "T. Shadle reached on a throwing error by p, out at second rf to c to cf (3-1 BBBK)3a K. Espineli scored3a N. "
            "Farrell scored.",
            {"play_type": "reached_on_error", "fielded_position": None, "error_position": "p", "outs_on_play": 1},
        ),
    ],
)
def test_real_rows_of_every_era(where: str, description: str, expected: dict) -> None:
    play = _decompose(description)
    assert {k: play[k] for k in expected} == expected, where


def test_present_tense_rows_name_the_base_and_the_out() -> None:
    # 2023 contest 2389633, 2022 legacy contest g5212400, 2023 legacy contest g5406775
    moved, choice, steal = decompose_college_baseball_plays(
        [
            {"description": "Eavenson advances to 2nd on wild pitch"},
            {"description": "Stallings grounds into fielder's choice to shortstop Avent"},
            {"description": "Miller steals 2nd"},
        ]
    ).to_dicts()
    assert (moved["play_type"], moved["runners_advanced"]) == ("wild_pitch", ["Eavenson->second"])
    assert (choice["play_type"], choice["outs_on_play"]) == ("fielders_choice", 1)
    assert (steal["play_type"], steal["runners_advanced"]) == ("stolen_base", ["Miller->second"])


def test_a_long_row_of_particles_is_read_in_linear_time():
    """ "D. de" once had two readings, so 20 of them took ten seconds."""
    start = time.perf_counter()
    decompose_college_baseball_plays([{"contest_id": "1", "inning": 1, "description": "D. de " * 40 + "x"}])
    assert time.perf_counter() - start < 2


# Real rows whose scorer had another name or a stray word stuck to it. Two names before one "scored" are both runs only
# when the RBI count says so. A doubled name is a run the page's own score column misses.
@pytest.mark.parametrize(
    ("description", "scorers"),
    [
        # 2012, one RBI: the first name lost its verb, only the last one scored
        ("Drake,T. singled, RBI Sullivan,M. Granger,S. scored.", ["Granger,S."]),
        ("WALKER,Glenn doubled, RBI KNOWLES,A BRIGHT,Ethan scored.", ["BRIGHT,Ethan"]),
        ("W. Hass singled to center field, RBI J. Selden Mi. Nickles E. Iannuzzi scored.", ["E. Iannuzzi"]),  # 2021
        # 2012 and 2016, two and three RBI: both scored
        (
            "WALKER,Glenn tripled to left center, 2 RBI CURTIS,Steph CRUZ,J scored, unearned.",
            ["CURTIS,Steph", "CRUZ,J"],
        ),
        (
            "GERMAINE, J. doubled, 2 RBI BRUMFIELD, L CHEEK, A. scored, unearned.",
            ["BRUMFIELD, L", "CHEEK, A."],
        ),
        (
            "RIVERA,M. homered to right center, 3 RBI (0-0) RORIE,James KING,Jason scored.",
            ["RORIE,James", "KING,Jason", "RIVERA,M."],
        ),
        (  # 2018: the third runner has his own clause
            "Nelson, P. doubled to left field, 3 RBI (2-2 BSBFFF) Glover, M. Cohen, S. scored Robinson, L. scored.",
            ["Glover, M.", "Cohen, S.", "Robinson, L."],
        ),
        # a doubled name is that runner's own run (2017, 2018, 2020)
        (
            "R. Ross singled down the rf line, 2 RBI J. Heller advanced to third D. Palmer D. Palmer Z. Seder scored.",
            ["D. Palmer", "Z. Seder"],
        ),
        (
            "Justin Banks doubled down the lf line, 3 RBI Christopher Tran scored Andrew DiRito Andrew DiRito "
            "Mitchell Walsh scored.",
            ["Christopher Tran", "Andrew DiRito", "Mitchell Walsh"],
        ),
        (
            "CASTRONOVO, Vincenzo tripled to left center, 2 RBI DITULLIO, Tommy DITULLIO, Tommy CILIENTO, James scored.",
            ["DITULLIO, Tommy", "CILIENTO, James"],
        ),
        # a scorer's tag or word next to the name (2013, 2016, 2018, 2019, 2022, 2025)
        (
            "WILKERSON,Br reached on an error by p, advanced to second, BUNT, SAC NALES,Mark scored, unearned.",
            ["NALES,Mark"],
        ),
        (
            "Dropped foul ball, E9DF, McColl,Patrick advanced to third, scored on the error, unearned Klug,Mitch advanced "
            "to third, scored on the error, unearned.",
            ["McColl,Patrick", "Klug,Mitch"],
        ),
        ("Sean Maki , RBI Noah Milliard scored, advanced on an error by 3b, unearned.", ["Noah Milliard"]),
        ("SORRELS interference, scored.", ["SORRELS"]),
        (
            "Sievers, J. singled, advanced to second on an error by cf, interference3a Olejnik, D. interference, scored, "
            "unearned.",
            ["Olejnik, D."],
        ),
        ("KIRKENDOLL singled up the middle, RBI (0-1 K)3a SHERIDAN, C. unearned, scored.", ["SHERIDAN, C."]),
        # names that only look like two, or like a tag, stay whole (2014, 2015, 2017, 2019)
        ("HARISIS, Greg singled through the left side, RBI VIZCAINO, JR, Jose scored.", ["VIZCAINO, JR, Jose"]),
        ("Czinege, T. singled through the left side, RBI May, Jr., D. scored.", ["May, Jr., D."]),
        ("RUSS,Ty advanced to third on a wild pitch BLANC,JR.,Er scored on a wild pitch.", ["BLANC,JR.,Er"]),
        ("Hampson,Ju singled to left field, RBI (3-2)3a Tripoli,T advanced to second3a Bunt,C scored.", ["Bunt,C"]),
        ("Tim DeGraw singled to right field, RBI Dai Dai Otaka scored.", ["Dai Dai Otaka"]),  # 2017
        # one style with bare initials (2018)
        ("B Eisler doubled, out at third lf to ss to 3b, 2 RBI M Stoots W Jackson scored.", ["M Stoots", "W Jackson"]),
        # a runner with no verb at all, whom the RBI count scores (2018, 2022)
        ("T. Bolden doubled down the rf line, RBI (1-1 BF)3a G. Smith.", ["G. Smith"]),
        ("Dickson singled to right field, RBI (1-1)3a Hill advanced to second3a Hammit.", ["Hammit"]),
        ("Rushing homered to left field, 2 RBI (2-1 KBB)3a J. Payton.", ["J. Payton", "Rushing"]),
        (
            "Moore,C singled through the right side, RBI (1-2 KFB)3a Schnurbusch advanced to second3a Chrisman,M.",
            ["Chrisman,M"],
        ),
        (
            "Kunert, L. reached on a fielders choice, RBI (0-1 K)3a Smith, T. out at second 2b to ss3a Fry, D..",
            ["Fry, D."],
        ),
        (
            "Metzinger singled to right field, advanced to second on the throw, RBI3a Knapczyk advanced to third3a Bianco, unearned.",
            ["Bianco"],
        ),  # 2025
        # the same name run on to the clause before it (2012, 2013, 2017)
        ("DALL doubled to left center, RBI (0-0) CHRISTMAN.", ["CHRISTMAN"]),
        ("Munger, R. singled through the left side, advanced to second, RBI (0-1) McCabe, G..", ["McCabe, G."]),
        ("V.Haddox singled to right field, 2 RBI: Y.Hughes scored: Adams.", ["Y.Hughes", "Adams"]),
        ("LEIMKUEHLER doubled to right center, 2 RBI (3-2 FSBBBF): KING: GARELLA scored.", ["KING", "GARELLA"]),
        ("DIROMA homered to right field, 2 RBI, unearned (1-0 B) NELSON, unearned.", ["NELSON", "DIROMA"]),
        ("Taylor,C homered to right field, 3 RBI Gruber,C Schultz,A.", ["Gruber,C", "Schultz,A", "Taylor,C"]),  # 2016
        (
            "MAHONEY singled up the middle, 2 RBI (1-1 FB): SNIATYNSKI, unearned: REESER.",
            ["SNIATYNSKI", "REESER"],
        ),  # 2017
        # two surnames in one: the RBI count says two scored (2015, 2016)
        ("MARANTO doubled down the rf line, 2 RBI (0-2 KS) SMALL MALLOY.", ["SMALL", "MALLOY"]),
        ("MARTINEZ doubled to left center, 2 RBI (2-2 KKBB) HENSON PHILLIPS, unearned.", ["HENSON", "PHILLIPS"]),
        (
            "FERGUSON, C. doubled to center field, 2 RBI (1-0 B) LENNINGTON RIPPEE, R..",
            ["LENNINGTON", "RIPPEE, R."],
        ),
        ("Dilley,J. lined out to rf, SF, RBI (2-1 BBS)3a Ogden,J., unearned.", ["Ogden,J."]),  # 2024
        # a name with a lower-case end (2017, 2018, 2024)
        (
            "Easton G singled to left field, out at second lf to 2b, 2 RBI (2-0 BB): Joseph C scored: Luis o scored.",
            ["Joseph C", "Luis o"],
        ),
        ("Zac Duval doubled down the lf line, RBI Mac Daniel singleton scored.", ["Mac Daniel singleton"]),
        ("M. Goudeau singled to left field, RBI3a J. Lazo advanced to third3a N. Burns ll scored.", ["N. Burns ll"]),
        # a scorer's comment about a run is not one more run (2022, 2026)
        ("Wild Pitch that scored Fabian came on first pitch of at bat to Langford.", []),
        ("Hartmann's run scored eighth was all one sequence.", []),
        # a name that opens and closes his advance is a run even past the RBI count: the official scores (13, 18 and 6
        # runs) have it, the page's running score does not (2021, 2022, 2018)
        (
            "M. Stary reached first on a fielding error by rf, RBI, advanced to third D. Rodriguez advanced to third on"
            " a throwing error by rf, D. Rodriguez, unearned M. Castro scored, unearned.",
            ["D. Rodriguez", "M. Castro"],
        ),
        (
            "A. Ludwick singled, RBI; D. Wilson advanced to second on a throwing error by ss, D. Wilson; V. Capolupo"
            " scored.",
            ["D. Wilson", "V. Capolupo"],
        ),
        (
            "J. Cartagena reached first on an error by 3b, advanced to third, 2 RBI R. Missiti advanced to second on an"
            " error by 3b, R. Missiti, unearned D. Walsh scored on an error by 3b, D. Walsh, unearned.",
            ["R. Missiti", "D. Walsh"],
        ),
        # his name closes the batter's own advance, before the RBI tag (2022, 2017)
        ("C. Lee doubled, advanced to third on an error by p, C. Lee, RBI; M. Manint scored.", ["M. Manint", "C. Lee"]),
        (
            "Jordan Patterson singled, advanced to second on an error by lf, Jordan Patterson, unearned, RBI Cam Esposito"
            " scored, unearned.",
            ["Cam Esposito", "Jordan Patterson"],
        ),
        # one RBI and two surnames: the page does not say which one scored (2017)
        (
            "DUBET singled to right field, advanced to third on a fielding error by rf, RBI (1-1 BK) MAHONEY REESER.",
            [],
        ),
        # this page writes full names, so two words are one player (2015)
        (
            "VIMAEL MACHIN doubled to left center, 2 RBI MATT DAVIS advanced to third JIMMY KERRIGAN scored LOGAN FARRAR.",
            ["JIMMY KERRIGAN", "LOGAN FARRAR"],
        ),
        ("A. Vining singled, RBI3a K. Hanna stole second, K. Hanna.", ["K. Hanna"]),
        # made up: the fielder is not a runner, and a name that closes a counted run is not a second one
        ("Smith singled, RBI; Jones advanced to second on an error by de la Cruz.", []),
        ("Smith singled, RBI; Jones advanced to second on an error by De la Cruz.", []),
        ("Smith singled, RBI; Jones advanced to second on an error by Juan de la Cruz.", []),
        ("Smith singled, RBI; Jones advanced to second on an error by shortstop Brown.", []),
        ("Smith doubled, 2 RBI; Jones, A. advanced to home, Jones, A., unearned.", ["Jones, A."]),
        ("Smith singled, RBI; Review.", []),
        ("SMITH singled, RBI (0-0) VAN HORN, J..", ["VAN HORN, J."]),
        ("Smith doubled, 2 RBI; Jones advanced to home, Jones, unearned.", ["Jones"]),
        ("Bo singled, 2 RBI (0-0)3a A. Dy scored on an error by 3b, A. Dy, unearned.", ["A. Dy"]),
        # made up: two names without a verb and one RBI; the page does not say which one scored
        ("Bo singled, RBI (0-0)3a C. Dy3a E. Fox.", []),
        ("Dickson singled to right field (1-1)3a Hill advanced to second3a Hammit.", []),  # no RBI, no run
        # the runner, not the pitcher, leads a failed pickoff (2015, 2017)
        ("Davis,J. advanced to third Pierson failed pickoff attempt, scored on an error by p.", ["Pierson"]),
    ],
)
def test_scorers_are_single_names(description: str, scorers: list) -> None:
    out = _decompose(description)
    assert out["scoring_runners"] == scorers
    assert out["runs_scored"] == len(scorers)


@pytest.mark.parametrize(
    ("description", "expected"),
    [
        ("SORRELS interference, scored.", {"batter": "SORRELS", "runs_scored": 1}),
        (
            "Owens interference, out at first 1b unassisted.",
            {"batter": "Owens", "play_type": "groundout", "outs_on_play": 1},
        ),
        ("Hurwitz, M. interference, advanced to second.", {"batter": "Hurwitz, M.", "play_type": "runner_advance"}),
        (
            "Scott, S. interference, advanced to second3a Kennelly, J. advanced to third.",
            {"batter": "Scott, S.", "play_type": "runner_advance"},
        ),
        ("C Putz interference, advanced to second3a S Myers stole third.", {"play_type": "stolen_base"}),
        (
            "Garrison, T. struck out swinging (3-2 BBKBFS): Bender, D. interference, out at second 2b unassisted.",
            {"play_type": "strikeout", "outs_on_play": 2, "fielded_position": None},
        ),
        (  # with no separator, the out was lost
            "CORFMAN struck out swinging (0-2) GROGG interference, out at second ss unassisted.",
            {"play_type": "strikeout", "outs_on_play": 2},
        ),
        (
            "Martorelli,V singled Welsh, J. advanced to second Nethaway, J. interference, out at second 2b unassisted.",
            {"runners_advanced": ["Welsh, J.->second"], "outs_on_play": 1},
        ),
        (
            "Smiciklas, M reached on a fielders choice, advanced to second (0-1) Labosky, J. interference, advanced to "
            "third.",
            {"runners_advanced": ["Smiciklas, M->second", "Labosky, J.->third"]},
        ),
        # the run stays unearned, and the batter's own interference keeps its play
        ("KIRKENDOLL singled up the middle, RBI (0-1 K)3a SHERIDAN, C. unearned, scored.", {"unearned": True}),
        # RBI with no verb for the batter: the runner's clause is his own
        (
            "Sean Maki , RBI Noah Milliard scored, advanced on an error by 3b, unearned.",
            {"batter": "Sean Maki", "scoring_runners": ["Noah Milliard"]},
        ),
    ],
)
def test_a_scorers_word_after_a_name_changes_nothing_else(description: str, expected: dict) -> None:
    out = _decompose(description)
    assert {k: out[k] for k in expected} == expected
