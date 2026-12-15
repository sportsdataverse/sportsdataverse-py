"""Unit tests for play enrichment columns added to CFB and NFL PBP processors.

Covers two families of additions:
  1. Pass/rush matrix fields (pass_depth, pass_direction, rush_direction) that power
     the Game on Paper pass-target matrix and rush-direction matrix.
  2. nflfastR-compatible scoring event result columns (field_goal_result,
     extra_point_result, two_point_conv_result) derived from ESPN's structured
     scoringType and pointAfterAttempt API fields.

All logic is tested with synthetic Polars DataFrames (no network required) plus
column-presence integration tests against cached fixtures.
"""

from __future__ import annotations

import inspect
import json
import re
from pathlib import Path

import polars as pl
import pytest

# The processors' own patterns (cfb_pbp.py and nfl_pbp.py both read these, which
# test_processors_read_the_shared_patterns pins), so a change to either shows up here.
from sportsdataverse.football.espn_text import PASS_DEPTH_RE as _DEPTH_RE
from sportsdataverse.football.espn_text import PASS_DIRECTION_RE as _DIR_RE
from sportsdataverse.football.espn_text import rush_direction as _rush_direction

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _apply_matrix_exprs(df: pl.DataFrame) -> pl.DataFrame:
    return df.with_columns(
        pass_depth=pl.when(pl.col("pass") == True).then(pl.col("text").str.extract(_DEPTH_RE, 1)).otherwise(None),
        pass_direction=pl.when(pl.col("pass") == True).then(pl.col("text").str.extract(_DIR_RE, 1)).otherwise(None),
        rush_direction=pl.when(pl.col("rush") == True).then(_rush_direction("text")).otherwise(None),
    )


# ---------------------------------------------------------------------------
# Pass depth + direction
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "text,depth,direction",
    [
        # Real ESPN play text. College, the 2025 vendor template:
        (
            "(00:24) No Huddle-Shotgun #1 T.Castellanos pass incomplete deep right to #0 D.Robinson thrown to CLE30 "
            "broken up by #23 A.Hampton",
            "deep",
            "right",
        ),
        (
            "(10:05) No Huddle-Shotgun #4 L.Fife pass complete short left to #5 D.Faupel caught at NMSU29, for 3 "
            "yards to the NMSU29 (#8 C.Hood)",
            "short",
            "left",
        ),
        # The phrase ends the text: a trailing-space match read neither word
        ("(10:29) Shotgun #8 J.Sharman pass incomplete short right", "short", "right"),
        ("(10:28) No Huddle-Shotgun #12 D.DeShields pass incomplete short", "short", None),
        # The older college wording
        (
            "(7:25) Shotgun JENNINGS, Kevin pass up the middle complete for 14 yards to PITTMAN JR., Randy to the "
            "BC0, 1ST DOWN, TOUCHDOWN SMU, clock 07:25 (Scoring play confirmed).",
            None,
            "middle",
        ),
        # NFL (2006-2025):
        (
            "(14:18) (Shotgun) K.Murray pass short left to T.McBride pushed ob at ARI 36 for 11 yards (I.Yiadom).",
            "short",
            "left",
        ),
        # An incompletion ending on its direction: the loose match lost 5,437 of these, all incompletions
        ("(15:00) (Shotgun) G.Minshew pass incomplete short right.", "short", "right"),
        ("(14:09) J.Allen pass incomplete deep right. thrown away from outside the pocket", "deep", "right"),
        # A scramble is no charted pass, whatever its text says after the run
        ("(5:29) (Shotgun) M.Stafford scrambles right end ran ob at MIN 12 for 5 yards (H.Smith).", None, None),
        (
            "(1:49) (Shotgun) G.Minshew scrambles right end ran ob at MIA 9 for 5 yards (J.Holland). The Replay "
            "Official reviewed the short of the line to gain ruling, and the play was REVERSED.",
            None,
            None,
        ),
        # A scramble then a pass in one text: the pass's own phrase, not the scramble's direction
        (
            "(13:24) J.Cutler scrambles up the middle to MIN 11 for 2 yards. J.Cutler pass incomplete short left "
            "to E.Bennett.",
            "short",
            "left",
        ),
        # 2006's free-text annotation is no charted phrase: "deep" here is the end zone
        (
            "(4:22) J.Kitna pass to M.Furrey for 13 yards, TOUCHDOWN. Pass thrown right corner 5 yards deep end zone.",
            None,
            None,
        ),
        # NFL 2002-04 feed wording (real 2002 text; the Griese rows are MIA @ DEN, 221013007): "to the" / "across the"
        ("Brian Griese (DEN) pass incomplete to the right side.", None, "right"),
        ("Brian Griese (DEN) pass incomplete to the left side.", None, "left"),
        ("Brian Griese (DEN) pass across the middle complete to Rod Smith (DEN) for 8 yards.", None, "middle"),
        ("Brian Griese (DEN) pass incomplete across the middle.", None, "middle"),
        (
            "Kerry Collins (NYG) pass across the middle intercepted by Tony Parrish (SFO). Returned for 6 yards.",
            None,
            "middle",
        ),
        # No depth or direction tokens (a screen, a sack)
        ("pass complete to RB for 4 yards", None, None),
        ("sacked for a loss of 5 yards", None, None),
    ],
)
def test_pass_depth_direction(text: str, depth, direction):
    df = pl.DataFrame({"text": [text], "pass": [True], "rush": [False]})
    result = _apply_matrix_exprs(df)
    assert result["pass_depth"][0] == depth, f"text={text!r}"
    assert result["pass_direction"][0] == direction, f"text={text!r}"


def test_pass_fields_null_for_non_pass():
    """Rush plays must get null pass_depth and pass_direction."""
    df = pl.DataFrame({"text": ["run short left for 5 yards"], "pass": [False], "rush": [True]})
    result = _apply_matrix_exprs(df)
    assert result["pass_depth"][0] is None
    assert result["pass_direction"][0] is None


def test_processors_read_the_shared_patterns():
    """Both processors extract pass_depth / pass_direction with espn_text's patterns, not an inline copy."""
    from sportsdataverse.cfb import cfb_pbp
    from sportsdataverse.nfl import nfl_pbp

    def assignment(col: str, pattern: str) -> str:
        # the whole column assignment, so swapping the two patterns between columns fails too
        return (
            rf'\b{col}=pl\.when\(pl\.col\("pass"\) == True\)\s*'
            rf'\.then\(pl\.col\("text"\)\.str\.extract\({re.escape(pattern)}, 1\)\)\s*\.otherwise\(None\)'
        )

    cfb_src, nfl_src = inspect.getsource(cfb_pbp), inspect.getsource(nfl_pbp)
    for src, depth, direction in (
        (cfb_src, "_espn_text.PASS_DEPTH_RE", "_espn_text.PASS_DIRECTION_RE"),
        (nfl_src, "_PASS_DEPTH_RE", "_PASS_DIRECTION_RE"),
    ):
        assert len(re.findall(assignment("pass_depth", depth), src)) == 1
        assert len(re.findall(assignment("pass_direction", direction), src)) == 1
        # and no other pass_depth / pass_direction assignment beside them
        assert len(re.findall(r"\bpass_depth=pl\.when", src)) == 1
        assert len(re.findall(r"\bpass_direction=pl\.when", src)) == 1
    # rush_direction reads espn_text's rush clause in both, and nothing else assigns it
    for src, helper in ((cfb_src, "_espn_text.rush_direction"), (nfl_src, "_rush_direction")):
        rush = rf'\brush_direction=pl\.when\(pl\.col\("rush"\) == True\)\s*\.then\({re.escape(helper)}\("text"\)\)'
        assert len(re.findall(rush, src)) == 1
        assert len(re.findall(r"\brush_direction=", src)) == 1


# Real ESPN NFL text, as above
_NFL_TEXTS = [
    "(14:18) (Shotgun) K.Murray pass short left to T.McBride pushed ob at ARI 36 for 11 yards (I.Yiadom).",
    "(15:00) (Shotgun) G.Minshew pass incomplete short right.",
    "(14:09) J.Allen pass incomplete deep right. thrown away from outside the pocket",
    "(5:29) (Shotgun) M.Stafford scrambles right end ran ob at MIN 12 for 5 yards (H.Smith).",
    "(1:49) (Shotgun) G.Minshew scrambles right end ran ob at MIA 9 for 5 yards (J.Holland). The Replay Official "
    "reviewed the short of the line to gain ruling, and the play was REVERSED.",
    "(13:24) J.Cutler scrambles up the middle to MIN 11 for 2 yards. J.Cutler pass incomplete short left to E.Bennett.",
    "(4:22) J.Kitna pass to M.Furrey for 13 yards, TOUCHDOWN. Pass thrown right corner 5 yards deep end zone.",
]


def test_nfl_matrix_fields_agree_with_nflverse_columns():
    """nfl_pbp's nflverse-parity pass_length / pass_location read the same depth and direction."""
    text = pl.col("text")
    df = pl.DataFrame({"text": _NFL_TEXTS}).with_columns(
        depth=text.str.extract(_DEPTH_RE, 1),
        direction=text.str.extract(_DIR_RE, 1),
        pass_length=text.str.extract(r"pass (?:incomplete )?(short|deep)", 1),
        pass_location=text.str.extract(r"(?:short|deep) (left|middle|right)", 1),
    )
    assert df["depth"].to_list() == df["pass_length"].to_list()
    assert df["direction"].to_list() == df["pass_location"].to_list()


# ---------------------------------------------------------------------------
# Rush direction
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "text,direction",
    [
        # Verbatim play text from the espn_nfl_pbp / espn_cfb_pbp releases, with season, game_id and play id.
        # NFL gap phrases:
        # 2024 401671798 4016717981531
        (
            "D.Achane left guard to MIA 7 for 1 yard (A.Mosby).PENALTY on GB-K.Enagbare, Defensive Offside, 5 yards, "
            "enforced at MIA 6 - No Play.",
            "left",
        ),
        # 2024 401671848 401671848855
        ("T.Hill left end pushed ob at NYJ 21 for 6 yards (B.Echols).", "left"),
        # 2025 401772510 4017725102803
        ("(Shotgun) J.Hurts scrambles right end to PHI 23 for 8 yards (K.Murray).", "right"),
        # 2025 401772510 4017725103861
        ("(Shotgun) J.Hurts scrambles up the middle to DAL 33 for 4 yards (K.Clark).", "middle"),
        # 2003-04 feed (both leagues): "rushed left|right side". 2003 230914012 2309140121502; 2004 243110251 2431102512205
        ("Priest Holmes (KAN) rushed left side for 15 yards.", "left"),
        ("Cedric Benson (TEX) rushed right side for 18 yards.", "right"),
        # College: the 2025+ vendor's "rush left|middle|right". 2026 401856766 401856766215
        ("(13:14) #7 B.Hall rush right for 0 yards to the UNC35 (#11 M.Short)", "right"),
        # sentence-final: the loose match missed it. 2024 401636866 401636866102934701
        ("Cook,Cam rush middle.", "middle"),
        # comma-bounded: the loose match missed it. 2012 322592653 322592653042
        (
            "Jameon Lewis rush right, fumbled, recovered by MisSt Jameon Lewis at the Troy 32, Jameon Lewis for 2 "
            "yards, to the Troy 30, tackled by Dimitri Miles.",
            "right",
        ),
        # 2012 322450151 322450151152
        (
            "Michael Dobson rush up the middle, fumbled, forced by Brandon Grier, recovered by AppSt Ronald Blair at "
            "the ECaro 40, Ronald Blair for a loss of 3 yards, to the ECaro 43, tackled by Jeremy Grove.",
            "middle",
        ),
        # 2012's "rush up middle". 2012 323292638 323292638073
        (
            "ROSS, Charles rush up middle for 4 yards to the UTEP0, TOUCHDOWN, clock 14:54, BOSWELL, Chris kick "
            "attempt GOOD.",
            "middle",
        ),
        # The feed repeats the run after "fumbled": a fumble does not end the rush clause.
        # 2025 401761589 401761589103975801
        (
            "Cameren Smith run for a loss of 12 yards to the APP 23 Cameren Smith fumbled, recovered by APP Kyle "
            "Arnholt  Smith,Cameren rush left for loss of 12 yards to the APP15, fumble by Smith,Cameren recovered "
            "by APP Arnholt,Kyle, Arnholt,Kyle rush (King,Jonny).",
            "left",
        ),
        # A direction outside the rush clause is not the run's (the loose match read each one).
        # 2025 401772741 4017727413115: an illegal forward pass typed Rush
        (
            "(Shotgun) P.Mahomes pass incomplete short left to N.Gray.PENALTY on KC-P.Mahomes, Illegal Forward Pass, "
            "5 yards, enforced at BLT 15.",
            None,
        ),
        # 2024 401671736 4016717363800: the try's gap, not the touchdown run's
        (
            "Saquon Barkley 4 Yd Rush TWO-POINT CONVERSION ATTEMPT. S.Barkley rushes right guard. ATTEMPT SUCCEEDS.",
            None,
        ),
        # 2010 301017019 3010170194045: an aborted snap, then a pass
        (
            "(Shotgun) D.Stanton to DET 17 for -8 yards (C.Canty). FUMBLES (C.Canty), and recovers at DET 17. "
            "D.Stanton pass incomplete short right to N.Burleson (A.Ross).",
            None,
        ),
        # A team, not a direction: "MIDDLE TENN" / "Middle Tenn." match no gap phrase.
        # 2012 322730059 322730059129; 2026 401871055 401871055747; 2012 322522393 322522393058
        ("Benny Cunningham rush for 5 yards to the GTech 38, MIDDLE TENN penalty 10 yard holding accepted.", None),
        ("(00:55) Kneel down by Middle Tenn. at FIU03 for loss of 2 yards", None),
        (
            "Jeremiah Bryson rush for 7 yards to the MTnSt 6, tackled by Brent Harstad, MIDDLE TENN penalty 6 yard "
            "personal foul on N/A accepted.",
            None,
        ),
        # Rows of cfbfastR's tests/testthat/fixtures/parity/direction_oracle.parquet: sdv-py's rush_direction__out
        # snapshot, which R's .pbp_add_pass_direction_cols() reproduces on every row (test-parity_air_yards.R).
        # 2004's "rushed up the middle". 2004 242670248 2426702481810
        ("Kevin Kolb (HOU) rushed up the middle for a 7 yard touchdown.", "middle"),
        # "rush over left tackle". 2010 303270193 303270193170
        (
            "Thomas Merriweather rush over left tackle for 1 yard to the MiaOh 36, tackled by Adrian Robinson.",
            "left",
        ),
        # The 2025 vendor with a declined penalty after the run. 2025 401752773 401752773492
        (
            "(04:17) Shotgun #20 D.Washington rush middle for 1 yard loss to the EIU04 (#24 N.Vecchiarelli) PENALTY "
            "ALA Holding declined",
            "middle",
        ),
        # The 2025 vendor's "No Huddle-Shotgun" opener. 2025 401752773 401752773672
        (
            "(03:26) No Huddle-Shotgun #0 A.Dear rush left for 8 yards gain to the EIU14 (#49 J.Garza; #24 N.Vecchiarelli)",
            "left",
        ),
        # A run that states no direction. 2023 401520145 401520145103849908
        ("Deion Hankins run for 4 yds to the UTEP 29", None),
        # The Yahoo NFL re-skin's shape (yahoo_pbp/to_espn_summary.py): a side with no gap, before the
        # yardage. tests/nfl/yahoo_pbp/test_to_espn_summary.py checks it on a real Yahoo game.
        ("T.Etienne left for 4 yards (tackled by D.Godchaux).", "left"),
        # Not release text: no run-typed row of the 2003-26 seasons measured opens with a penalty or a
        # try, so these pin the design -- a clause that opens the text does not end the rush clause.
        ("PENALTY on DAL-T.Smith, False Start, 5 yards, declined. E.Elliott left end to DAL 40 for 4 yards.", "left"),
        ("TWO-POINT CONVERSION ATTEMPT. S.Barkley rushes right guard. ATTEMPT SUCCEEDS.", "right"),
        # Not release text either: one pin per clause-end marker, each reading a direction if its marker
        # stops ending the clause.
        ("J.Doe rush for 3 yards. PENALTY on DAL-B.Roe, Holding, 10 yards, enforced at left end.", None),
        ("D.Henry rush for 5 yards, lateral to A.Brown, A.Brown left end for 10 yards.", None),
        ("J.Doe rush for 5 yards, laterals to A.Brown, A.Brown left end for 10 yards.", None),
        ("J.Doe rush for 5 yards, lateralled to A.Brown, A.Brown right end for 10 yards.", None),
        ("J.Doe rush for 1 yard for a TOUCHDOWN (2pt: J.Doe rush right, GOOD).", None),
        ("J.Doe rush for 1 yard for a TOUCHDOWN. 2-point conversion: J.Doe rush right, good.", None),
        (None, None),
    ],
)
def test_rush_direction(text: str | None, direction):
    df = pl.DataFrame({"text": [text], "pass": [False], "rush": [True]}, schema_overrides={"text": pl.Utf8})
    result = _apply_matrix_exprs(df)
    assert result["rush_direction"][0] == direction, f"text={text!r}"


def test_rush_direction_null_for_non_rush():
    """Pass plays must get null rush_direction."""
    df = pl.DataFrame({"text": ["pass complete short left for 10 yards"], "pass": [True], "rush": [False]})
    result = _apply_matrix_exprs(df)
    assert result["rush_direction"][0] is None


# ---------------------------------------------------------------------------
# Column-presence integration test: CFB pipeline (offline fixture)
# ---------------------------------------------------------------------------

_CFB_FIX = Path(__file__).parent / "cfb" / "fixtures" / "summary_401628455.json"


@pytest.mark.skipif(not _CFB_FIX.exists(), reason="CFB fixture not present")
def test_cfb_pipeline_produces_matrix_columns(monkeypatch):
    """Full CFB pipeline adds pass_depth, pass_direction, rush_direction to plays."""
    from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

    summary = json.loads(_CFB_FIX.read_text())

    class _Resp:
        def json(self):
            return summary

    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp.download", lambda *a, **k: _Resp())
    proc = CFBPlayProcess(
        gameId=401628455,
        odds_override={"gameSpread": -7.5, "overUnder": 52.5, "homeFavorite": True, "gameSpreadAvailable": True},
    )
    proc.espn_cfb_pbp()
    proc.run_processing_pipeline()

    df = pl.DataFrame(proc.plays_json, infer_schema_length=400)
    assert "pass_depth" in df.columns
    assert "pass_direction" in df.columns
    assert "rush_direction" in df.columns

    # pass_depth / pass_direction only populated for pass plays
    pass_rows = df.filter(pl.col("pass") == True)
    if len(pass_rows) > 0:
        non_null_depth = pass_rows["pass_depth"].drop_nulls()
        if len(non_null_depth) > 0:
            assert non_null_depth.is_in(["short", "deep"]).all()
        non_null_dir = pass_rows["pass_direction"].drop_nulls()
        if len(non_null_dir) > 0:
            assert non_null_dir.is_in(["left", "middle", "right"]).all()

    # rush_direction only populated for rush plays
    rush_rows = df.filter(pl.col("rush") == True)
    if len(rush_rows) > 0:
        non_null_rush_dir = rush_rows["rush_direction"].drop_nulls()
        if len(non_null_rush_dir) > 0:
            assert non_null_rush_dir.is_in(["left", "middle", "right"]).all()

    # non-pass plays must have null pass_depth / pass_direction
    non_pass = df.filter(pl.col("pass") == False)
    assert non_pass["pass_depth"].null_count() == len(non_pass)
    assert non_pass["pass_direction"].null_count() == len(non_pass)

    # non-rush plays must have null rush_direction
    non_rush = df.filter(pl.col("rush") == False)
    assert non_rush["rush_direction"].null_count() == len(non_rush)


# ---------------------------------------------------------------------------
# Scoring event result columns
# ---------------------------------------------------------------------------


def _apply_fg_result(df: pl.DataFrame) -> pl.DataFrame:
    """Mirrors the field_goal_result logic from __add_play_category_flags."""
    return df.with_columns(
        field_goal_result=pl.when(pl.col("fg_attempt") == True)
        .then(
            pl.when(pl.col("fg_made") == True)
            .then(pl.lit("made"))
            .when(pl.col("type.text").str.contains(r"(?i)blocked"))
            .then(pl.lit("blocked"))
            .otherwise(pl.lit("missed"))
        )
        .otherwise(None)
    )


def _apply_pat_results(df: pl.DataFrame) -> pl.DataFrame:
    """Mirrors the extra_point_result / two_point_conv_result logic."""
    return df.with_columns(
        extra_point_result=pl.when(pl.col("pointAfterAttempt.abbreviation").str.contains(r"(?i)extra point"))
        .then(
            pl.when(pl.col("pointAfterAttempt.value") == 1.0)
            .then(pl.lit("good"))
            .when(pl.col("pointAfterAttempt.abbreviation").str.contains(r"(?i)block"))
            .then(pl.lit("blocked"))
            .otherwise(pl.lit("failed"))
        )
        .otherwise(None),
        two_point_conv_result=pl.when(pl.col("pointAfterAttempt.abbreviation").str.contains(r"(?i)two.?point"))
        .then(pl.when(pl.col("pointAfterAttempt.value") == 2.0).then(pl.lit("success")).otherwise(pl.lit("failure")))
        .otherwise(None),
    )


@pytest.mark.parametrize(
    "fg_attempt,fg_made,type_text,expected",
    [
        (True, True, "Field Goal Good", "made"),
        (True, False, "Field Goal Missed", "missed"),
        (True, False, "Field Goal Blocked", "blocked"),
        (False, False, "Rush", None),
        (False, False, "Passing Touchdown", None),
    ],
)
def test_field_goal_result(fg_attempt: bool, fg_made: bool, type_text: str, expected):
    df = pl.DataFrame({"fg_attempt": [fg_attempt], "fg_made": [fg_made], "type.text": [type_text]})
    result = _apply_fg_result(df)
    assert result["field_goal_result"][0] == expected, f"type_text={type_text!r}"


@pytest.mark.parametrize(
    "abbrev,value,expected_ep,expected_2pt",
    [
        # Extra point made
        ("Extra Point Good", 1.0, "good", None),
        # Failed extra point (no-good)
        ("Extra Point No Good", 0.0, "failed", None),
        # Blocked extra point
        ("Extra Point Blocked", 0.0, "blocked", None),
        # Successful two-point conversion via pass
        ("Two Point Pass", 2.0, None, "success"),
        # Failed two-point conversion via pass
        ("Two Point Pass", 0.0, None, "failure"),
        # Successful two-point conversion via rush
        ("Two Point Rush", 2.0, None, "success"),
        # Non-TD play has null pointAfterAttempt
        (None, None, None, None),
    ],
)
def test_pat_results(abbrev, value, expected_ep, expected_2pt):
    df = pl.DataFrame(
        {
            "pointAfterAttempt.abbreviation": pl.Series([abbrev], dtype=pl.String),
            "pointAfterAttempt.value": pl.Series([value], dtype=pl.Float64),
        }
    )
    result = _apply_pat_results(df)
    assert result["extra_point_result"][0] == expected_ep, f"abbrev={abbrev!r} value={value}"
    assert result["two_point_conv_result"][0] == expected_2pt, f"abbrev={abbrev!r} value={value}"


@pytest.mark.skipif(not _CFB_FIX.exists(), reason="CFB fixture not present")
def test_cfb_pipeline_produces_scoring_result_columns(monkeypatch):
    """Full CFB pipeline adds field_goal_result, extra_point_result, two_point_conv_result."""
    from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

    summary = json.loads(_CFB_FIX.read_text())

    class _Resp:
        def json(self):
            return summary

    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp.download", lambda *a, **k: _Resp())
    proc = CFBPlayProcess(
        gameId=401628455,
        odds_override={"gameSpread": -7.5, "overUnder": 52.5, "homeFavorite": True, "gameSpreadAvailable": True},
    )
    proc.espn_cfb_pbp()
    proc.run_processing_pipeline()

    df = pl.DataFrame(proc.plays_json, infer_schema_length=400)

    assert "field_goal_result" in df.columns
    # Values must be in the allowed set (or null for non-FG plays)
    fg_rows = df.filter(pl.col("fg_attempt") == True)
    if len(fg_rows) > 0:
        fgr = fg_rows["field_goal_result"].drop_nulls()
        assert fgr.is_in(["made", "missed", "blocked"]).all()

    # extra_point_result and two_point_conv_result only present when ESPN provides
    # pointAfterAttempt data (modern API).
    if "extra_point_result" in df.columns:
        ep_vals = df["extra_point_result"].drop_nulls()
        if len(ep_vals) > 0:
            assert ep_vals.is_in(["good", "failed", "blocked"]).all()
    if "two_point_conv_result" in df.columns:
        tpc_vals = df["two_point_conv_result"].drop_nulls()
        if len(tpc_vals) > 0:
            assert tpc_vals.is_in(["success", "failure"]).all()
