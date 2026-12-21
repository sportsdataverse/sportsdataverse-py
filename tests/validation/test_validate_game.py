"""The packaged per-game gate (``sportsdataverse.validation.validate_game``).

Scoping (severity per league / source / era) and the report contract are checked on
small frames; ``test_real_games_pass`` runs the real processors offline on committed
fixtures and asserts the gate's verdict on main's current output. 0 network.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.validation import (
    NOT_APPLICABLE,
    RULE_SCOPE,
    SOURCE_COLUMNS,
    Finding,
    GameReport,
    Rule,
    validate_game,
)
from sportsdataverse.validation import pbp_invariants as inv
from sportsdataverse.validation.findings import Severity

# Processing a default-odds capture warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it.
pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")

FIXTURES = Path(__file__).resolve().parents[1]

#: Games whose processed output carries no ``error``-severity finding on main.
CLEAN = (
    ("nfl", 401872922, "nfl/fixtures/summary_401872922.json"),
    ("nfl", 401220341, "nfl/fixtures/summary_401220341_trimmed.json.gz"),
    ("nfl", 400951676, "nfl/fixtures/summary_400951676_trimmed.json.gz"),
    ("cfb", 401856682, "cfb/fixtures/summary_401856682.json"),
    ("cfb", 401858439, "cfb/fixtures/summary_401858439.json"),
    ("cfb", 401754598, "cfb/fixtures/summary_401754598.json"),
)


def _frame(**cols) -> pl.DataFrame:
    """A minimal frame carrying only what the rules under test read."""
    base = {
        "id": [1, 2, 3],
        "game_id": [42, 42, 42],
        "season": [2023, 2023, 2023],
        "period.number": [1, 1, 1],
        "type.id": ["5", "5", "5"],
        "type.abbreviation": ["RUSH", "RUSH", "RUSH"],
    }
    base.update(cols)
    return pl.DataFrame(base, strict=False)


def _load(rel: str) -> dict:
    path = FIXTURES / rel
    return json.loads(gzip.decompress(path.read_bytes())) if path.suffix == ".gz" else json.loads(path.read_text())


def _process(league: str, game_id: int, rel: str):
    """Run the real processor offline; returns ``(plays_frame, summary, game)``."""
    if league == "nfl":
        import sportsdataverse.nfl.nfl_pbp as mod

        cls, fetch = mod.NFLPlayProcess, "espn_nfl_pbp"
    else:
        import sportsdataverse.cfb.cfb_pbp as mod

        cls, fetch = mod.CFBPlayProcess, "espn_cfb_pbp"

    def _boom(*a, **k):
        raise AssertionError("network call on the offline path")

    mod.download = _boom
    proc = cls(gameId=game_id, join_participants=False)
    getattr(proc, fetch)(summary=_load(rel))
    game = proc.run_processing_pipeline(validate=True)
    return proc, game


# --- report contract --------------------------------------------------------


def test_report_is_json_serialisable_and_stable():
    report = validate_game(_frame(**{"type.id": ["5", None, "5"]}), "nfl")
    assert isinstance(report, GameReport)
    assert report.game_id == 42 and report.season == 2023 and report.n_rows == 3
    payload = report.to_dict()
    assert json.loads(json.dumps(payload)) == payload
    assert list(payload) == [
        "game_id",
        "league",
        "source",
        "season",
        "processing_version",
        "n_rows",
        "ok",
        "n_errors",
        "n_warnings",
        "n_not_applicable",
        "errors",
        "warnings",
        "counts_by_rule",
        "not_applicable",
    ]
    assert payload["counts_by_rule"]["type.null_id"] == 1
    assert not payload["ok"] and payload["n_errors"] == 1
    row = report.to_row()
    assert row["failed_rule_ids"] == ["type.null_id"]
    assert all(not isinstance(v, (dict, list)) or k.endswith("_ids") for k, v in row.items())
    assert json.loads(json.dumps(row)) == row


def test_finding_carries_the_denominator_and_samples():
    report = validate_game(_frame(**{"type.id": ["5", None, "5"]}), "nfl")
    (finding,) = report.errors
    assert isinstance(finding, Finding)
    assert (finding.rule_id, finding.severity, finding.n_rows, finding.n_checked) == ("type.null_id", "error", 1, 3)
    assert finding.sample_row_ids == [2]
    assert finding.message


def test_unknown_league_is_rejected():
    with pytest.raises(ValueError, match="league must be"):
        validate_game(_frame(), "mbb")


def test_empty_frame_is_ok_not_a_crash():
    report = validate_game(pl.DataFrame({"id": []}), "cfb")
    assert report.ok and report.n_rows == 0 and report.counts_by_rule == {}


# --- scoping ----------------------------------------------------------------


def test_era_scope_demotes_outside_its_window():
    """``type.null_id`` is an error from 2010; the 2002-09 summaries carry typeless rows."""
    modern = _frame(**{"type.id": ["5", None, "5"]})
    assert [f.rule_id for f in validate_game(modern, "nfl").errors] == ["type.null_id"]
    legacy = modern.with_columns(pl.Series("season", [2006] * 3))
    report = validate_game(legacy, "nfl")
    assert report.ok
    assert [f.rule_id for f in report.warnings] == ["type.null_id"]
    # the count is kept whatever the severity -- scoping never hides a rule
    assert report.counts_by_rule["type.null_id"] == 1


def test_era_scope_is_per_league():
    """``ytg.start_matches_down_distance_text`` is an NFL-2025+ error; CFB's residual is ESPN's."""
    rule = RULE_SCOPE["ytg.start_matches_down_distance_text"]
    assert rule.severity_for("nfl", 2025) is Severity.ERROR
    assert rule.severity_for("nfl", 2019) is Severity.WARN
    assert rule.severity_for("cfb", 2025) is Severity.WARN


def test_source_scope_skips_espn_only_rules():
    """A rule that judges ESPN's own feed says nothing about an adapted source."""
    assert RULE_SCOPE["poss.end_team_flips_without_change"].sources == ("espn",)
    assert RULE_SCOPE["poss.end_team_flips_without_change"].applies("nfl", "espn")
    assert not RULE_SCOPE["poss.end_team_flips_without_change"].applies("nfl", "shield")
    frame = _frame(**{"type.abbreviation": [None, None, None]})
    espn = validate_game(frame, "nfl", source="espn")
    assert "type.null_abbreviation" in espn.counts_by_rule
    # ... and a rule with no source restriction still runs for every source
    cbs = validate_game(frame, "nfl", source="cbs")
    assert cbs.counts_by_rule == espn.counts_by_rule


def test_every_scoped_rule_id_exists_in_the_rule_table():
    """RULE_SCOPE cannot drift away from the rules it scopes (a typo would silently stop scoping)."""
    known = {
        r.rule
        for r in inv.evaluate(_full_frame(), summary=None, box=None, league="nfl")
        + inv.evaluate(_full_frame(), summary=None, box=None, league="cfb")
    }
    # the rules RULE_SCOPE names that a bare frame cannot produce are named here explicitly
    frame_only = set(RULE_SCOPE) - known
    assert frame_only <= {
        "box.usage_shares_sum_to_one",  # needs an advBoxScore
        "plays.unexplained_drop",  # needs a summary
        "score.scoring_play_without_change",
        "wp.wpa_sums_to_result",
        "wp.home_wp_continuity",
        "wp.home_wp_after_complemented",
    }, sorted(frame_only)


def test_feed_order_rules_are_warnings_not_errors():
    """``period.monotone`` measures ESPN's own row order, so it must not fail a build."""
    assert RULE_SCOPE["period.monotone"].severity is Severity.WARN
    out_of_order = _frame(**{"period.number": [1, 2, 1]})
    report = validate_game(out_of_order, "cfb")
    assert report.ok and [f.rule_id for f in report.warnings] == ["period.monotone"]
    assert report.counts_by_rule["period.monotone"] == 1


def test_unresolvable_season_fails_closed():
    """An era-scoped error rule keeps its severity when the season cannot be resolved."""
    frame = _frame(**{"type.id": ["5", None, "5"]}).drop("season")
    report = validate_game(frame, "nfl")
    assert not report.ok and [f.rule_id for f in report.errors] == ["type.null_id"]
    assert report.season is None


def test_adapter_defects_are_not_excused_by_source_scope():
    """``down.scrimmage_distance_ge_1`` reads only ``start.distance`` -- every source is judged."""
    rule = RULE_SCOPE["down.scrimmage_distance_ge_1"]
    assert rule.applies("nfl", "cbs") and rule.applies("cfb", "shield")
    assert rule.severity_for("nfl", 2024) is Severity.ERROR


def test_default_rule_keeps_the_tables_severity():
    rule = Rule("made.up")
    assert rule.severity_for("nfl", 2002) is Severity.ERROR
    assert rule.applies("cfb", "yahoo")


def _full_frame() -> pl.DataFrame:
    """Enough columns that most rule groups evaluate (values are internally consistent)."""
    from tests.contracts.test_pbp_invariants import _game

    return _game()


# --- real games -------------------------------------------------------------


@pytest.mark.parametrize(("league", "game_id", "rel"), CLEAN, ids=[f"{lg}-{gid}" for lg, gid, _ in CLEAN])
def test_real_games_pass(league, game_id, rel):
    """main's current output on six committed fixtures carries no error-severity finding."""
    proc, game = _process(league, game_id, rel)
    report = validate_game(proc.plays_frame, league, header=game["header"], summary=game, box=game.get("advBoxScore"))
    assert report.errors == [], [f.to_dict() for f in report.errors]
    assert report.ok and report.game_id == game_id and report.league == league
    assert report.n_rows == proc.plays_frame.height
    # the processor hook produces the same verdict as the direct call
    assert game["validation"]["ok"] is True
    assert game["validation"]["counts_by_rule"] == report.counts_by_rule


def test_validate_is_opt_in():
    """``validate=False`` (the default) attaches nothing."""
    league, game_id, rel = CLEAN[3]
    import sportsdataverse.cfb.cfb_pbp as mod

    def _boom(*a, **k):
        raise AssertionError("network call on the offline path")

    mod.download = _boom
    proc = mod.CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=_load(rel))
    assert "validation" not in proc.run_processing_pipeline()


# --- adapted sources: column aliases + not-applicable rules ------------------


def _ncaa_frame() -> pl.DataFrame:
    """A real stats.ncaa.org game mapped to cfbfastR names, from a committed page. 0 network."""
    from sportsdataverse.cfb import to_cfbfastr
    from sportsdataverse.cfb.cfb_ncaa_box import (
        parse_cfb_ncaa_drives,
        parse_cfb_ncaa_linescore,
        parse_cfb_ncaa_scoring_summary,
    )
    from sportsdataverse.cfb.cfb_ncaa_pbp import parse_cfb_ncaa_drive_titles, parse_cfb_ncaa_pbp

    fix = FIXTURES / "fixtures" / "cfb_ncaa"
    pbp_html = (fix / "mfb_play_by_play_6386512.html").read_text(encoding="utf-8")
    box_html = (fix / "mfb_box_score_6386512.html").read_text(encoding="utf-8")
    drives = parse_cfb_ncaa_drives((fix / "mfb_drives_6386512.html").read_text(encoding="utf-8"), contest_id="6386512")
    return to_cfbfastr(
        parse_cfb_ncaa_pbp(pbp_html, contest_id="6386512"),
        season=2025,
        drives=drives,
        linescore=parse_cfb_ncaa_linescore(box_html, contest_id="6386512"),
        drive_titles=parse_cfb_ncaa_drive_titles(pbp_html),
        ot_drives=drives,
        scoring_summary=parse_cfb_ncaa_scoring_summary(box_html, contest_id="6386512"),
    )


def test_ncaa_aliases_carry_the_mappers_own_values():
    """``SOURCE_COLUMNS["ncaa"]`` is renames and arithmetic identities, nothing invented."""
    from sportsdataverse.validation.report import _as_source

    frame = _ncaa_frame()
    view = _as_source(frame, "ncaa")
    # the EP aliases read add_ep_wp's columns: test_ncaa_ep_wp_rules_evaluate_on_the_scored_frame
    assert set(SOURCE_COLUMNS["ncaa"]) - {"EP_start", "EP_end"} <= set(view.columns)
    for espn, native in (
        ("start.yardsToEndzone", "yards_to_goal"),
        ("end.yardsToEndzone", "yards_to_goal_end"),
        ("start.down", "down"),
        ("start.distance", "distance"),
        ("period.number", "period"),
        ("type.text", "play_type"),
        ("text", "play_text"),
        ("id", "id_play"),
        ("drive.id", "drive_id"),
        ("scoringPlay", "scoring_play"),
        ("fg_attempt", "fg_inds"),
    ):
        assert view.get_column(espn).to_list() == frame.get_column(native).to_list(), espn
    # the source's own orig_play_type is the raw NCAA structural type, so the alias
    # must WIN over it -- otherwise the field-goal rules read "field_goal" and never scope
    assert frame.get_column("orig_play_type").to_list() != frame.get_column("play_type").to_list()
    assert view.get_column("orig_play_type").to_list() == frame.get_column("play_type").to_list()
    # "M:SS" -- the shape clock.monotone_within_period parses
    clock = view.filter(pl.col("clock.seconds") < 10).get_column("clock.displayValue").drop_nulls()
    assert clock.len() and all(len(v.split(":")[1]) == 2 for v in clock)
    # the score aliases resolve the offense/defense pair onto home/away, and start is
    # the previous row's end (0-0 before the first row)
    home_end = view.get_column("end.homeScore")
    assert view.get_column("start.homeScore").to_list() == [0, *home_end.to_list()[:-1]]
    resolved = view.select(
        (
            pl.when(pl.col("pos_team") == pl.col("home"))
            .then(pl.col("pos_team_score"))
            .otherwise(pl.col("def_pos_team_score"))
            == pl.col("end.homeScore")
        ).all()
    ).item()
    assert resolved
    assert frame.columns == _ncaa_frame().columns  # the caller's frame is not mutated


def test_ncaa_alias_is_skipped_when_its_inputs_are_missing():
    """A slim frame keeps validating: an alias whose source columns are absent is dropped."""
    from sportsdataverse.validation.report import _as_source

    slim = pl.DataFrame({"yards_to_goal": [40, 30], "play_text": ["a", "b"]})
    view = _as_source(slim, "ncaa")
    assert view.get_column("start.yardsToEndzone").to_list() == [40, 30]
    assert "end.homeScore" not in view.columns and "type.text" not in view.columns


def test_every_ncaa_rule_is_evaluated_or_explicitly_not_applicable():
    """The gate's whole point: no rule silently disappears on the NCAA mapper path."""
    from sportsdataverse.validation.report import _as_source

    proc, game = _process("cfb", 401856682, "cfb/fixtures/summary_401856682.json")
    catalog = {
        r.rule for r in inv.evaluate(proc.plays_frame, summary=game, box=game.get("advBoxScore"), league="cfb")
    } | {
        # NFL-only box comparisons: ESPN charges sacks to passing, NCAA to rushing,
        # so _box never emits these three for a cfb game
        "box.plays_rush_yards_vs_espn",
        "box.plays_sacks_vs_espn",
        "box.adv_rush_yards_vs_espn",
    }
    unsupported = set(NOT_APPLICABLE["ncaa"])
    assert unsupported <= catalog, sorted(unsupported - catalog)  # no typo'd rule id
    from sportsdataverse.cfb import add_ep_wp

    # scored, as ncaa-mfb-football-data's QA gate validates it
    results = inv.evaluate(_as_source(add_ep_wp(_ncaa_frame()), "ncaa"), league="cfb")
    evaluated = {r.rule for r in results} - unsupported
    assert evaluated | unsupported == catalog, sorted(catalog - evaluated - unsupported)
    # an evaluated rule with an empty denominator is a silent skip wearing a hat,
    # unless its scope waits on an event this one game did not produce
    empty = {r.rule for r in results if r.rule in evaluated and not r.n_checked}
    assert empty <= {"flags.offense_td_flag_on_return_td"}, sorted(empty)


#: The EP / WP rules that judge ``add_ep_wp``'s columns on the NCAA path; the rest of the
#: ``ep.*`` / ``wp.*`` / ``epa.*`` family is in ``NOT_APPLICABLE["ncaa"]`` with its reason.
NCAA_EP_WP_RULES = {
    "ep.start_range",
    "ep.end_range_non_scoring",
    "ep.offense_td_end_not_realized",
    "wp.wp_before_range",
    "wp.wp_after_range",
    "wp.home_wp_continuity",
    "wp.play_coverage",
    "wp.play_accounting",
}


def test_ncaa_ep_wp_rules_evaluate_on_the_scored_frame():
    """Check each applicable rule on scored NCAA plays and require model inputs for evaluation."""
    from sportsdataverse.cfb import add_ep_wp

    family = {r for r in NOT_APPLICABLE["ncaa"] if r.split(".")[0] in ("ep", "wp", "epa")}
    assert family == {
        "ep.epa_identity",
        "ep.mirrored_next_snap",
        "ep.offense_td_pat_in_text_unresolved",
        "ep.offense_td_failed_try_scored_as_made",
        "wp.home_wp_after_complemented",
        "wp.final_home_wp_matches_result",
        "wp.terminal_row",
        "wp.wpa_sums_to_result",
        "epa.team_sum_matches_box",
    }
    from sportsdataverse.validation.report import _as_source

    scored = add_ep_wp(_ncaa_frame())
    report = validate_game(scored, "cfb", source="ncaa")
    assert not NCAA_EP_WP_RULES & (set(report.not_applicable) | set(report.counts_by_rule))  # in scope, passing
    view = _as_source(scored, "ncaa")
    assert view["EP_start"].to_list() == scored["ep_before"].to_list()
    assert view["EP_end"].to_list() == scored["ep_after"].to_list()
    checked = {r.rule: r for r in inv.evaluate(view, league="cfb")}
    assert checked["wp.play_coverage"].n_checked == checked["wp.play_accounting"].n_checked == scored.height
    for rule in NCAA_EP_WP_RULES:
        assert checked[rule].n_checked > 0 and checked[rule].n_violations == 0, (rule, checked[rule])
    unscored = {r.rule for r in inv.evaluate(_as_source(_ncaa_frame(), "ncaa"), league="cfb")}
    assert not NCAA_EP_WP_RULES & unscored


def test_ncaa_touchdown_end_rule_is_capped_at_warn():
    """A game has a handful of touchdowns, so one bad source row is a large share: on the NCAA path
    ep.offense_td_end_not_realized warns and never fails the game (it stays an error elsewhere)."""
    from sportsdataverse.cfb import add_ep_wp
    from sportsdataverse.validation.report import _WARN_ONLY, _as_source

    assert {s: set(r) for s, r in _WARN_ONLY.items()} == {"ncaa": {"ep.offense_td_end_not_realized"}}
    scored = add_ep_wp(_ncaa_frame())
    td = (pl.col("rush_td") == 1) | (pl.col("pass_td") == 1)
    broken = scored.with_columns(ep_after=pl.when(td).then(4.0).otherwise(pl.col("ep_after")))
    report = validate_game(broken, "cfb", source="ncaa")
    rule = "ep.offense_td_end_not_realized"
    assert report.counts_by_rule.get(rule)
    assert rule in {f.rule_id for f in report.warnings} and rule not in {f.rule_id for f in report.errors}
    espn = validate_game(_as_source(broken, "ncaa"), "cfb", source="espn")  # the cap is NCAA's only
    assert rule in {f.rule_id for f in espn.errors}


def test_not_applicable_is_reported_and_suppresses_the_rule():
    """A not-applicable rule is counted, listed, and never contributes a finding."""
    report = validate_game(_ncaa_frame(), "cfb", source="ncaa")
    assert report.not_applicable == sorted(NOT_APPLICABLE["ncaa"])
    assert report.to_dict()["n_not_applicable"] == len(NOT_APPLICABLE["ncaa"])
    assert report.to_row()["n_not_applicable"] == len(NOT_APPLICABLE["ncaa"])
    assert not set(report.counts_by_rule) & set(NOT_APPLICABLE["ncaa"])
    # ytg.continuity_next_snap DOES evaluate once the aliases land -- being
    # not-applicable is what keeps its (double-flipped) verdict out of the report
    from sportsdataverse.validation.report import _as_source

    fired = {r.rule for r in inv.evaluate(_as_source(_ncaa_frame(), "ncaa"), league="cfb") if r.n_violations}
    assert "ytg.continuity_next_snap" in fired
    assert "ytg.continuity_next_snap" not in report.counts_by_rule
    # an ESPN game is untouched by the ncaa map
    assert validate_game(_frame(), "cfb").not_applicable == []


def test_a_challenge_quote_is_not_an_incomplete_pass():
    """``flags.completion_on_incomplete_text`` read the text of the *challenge*, not the play."""
    frame = _frame(
        completion=[True, True, True],
        text=[
            "pass complete to Olson for 26 yards. FST is challenging the ruling on the field - "
            '"Incomplete pass". PLAY STANDS.',
            "pass incomplete deep left to Brown",
            "pass complete short right to Hester",
        ],
    )
    (result,) = [r for r in inv.evaluate(frame, league="cfb") if r.rule == "flags.completion_on_incomplete_text"]
    assert (result.n_checked, result.n_violations) == (3, 1)
    assert result.samples[0]["id"] == 2


# --- C-L51: a real processed game driven red -----------------------------------------------------
# Every real-game test above asserts the gate stays GREEN; none shows it can go red on a real frame.
# Each case takes 401872922's real processed plays, plants one processor-shaped defect, and requires
# the named error-severity rule to fire on exactly the planted rows.


@pytest.fixture(scope="module")
def nfl_401872922():
    proc, game = _process("nfl", 401872922, "nfl/fixtures/summary_401872922.json")
    return proc.plays_frame, game


def _plant_on_first(frame: pl.DataFrame, where: pl.Expr, **set_cols) -> tuple[pl.DataFrame, object]:
    target = frame.filter(where)["id"][0]
    hit = pl.col("id") == target
    return (
        frame.with_columns([pl.when(hit).then(v).otherwise(pl.col(c)).alias(c) for c, v in set_cols.items()]),
        target,
    )


@pytest.mark.parametrize(
    ("rule", "where", "plant", "row_level"),
    [
        # One scrimmage play's EPA off by a point: the team EPA total no longer reconciles with the box
        # (a model-column defect; the finding is per team, so no play id is sampled).
        (
            "epa.team_sum_matches_box",
            (pl.col("scrimmage_play") == True) & pl.col("EPA").is_not_null(),  # noqa: E712
            {"EPA": pl.col("EPA") + 1.0},
            False,
        ),
        # A completed pass also flagged as a rush (a play-type flag defect).
        (
            "flags.rush_and_pass",
            (pl.col("pass") == True) & (pl.col("completion") == True),  # noqa: E712
            {"rush": pl.lit(True)},
            True,
        ),
    ],
    ids=["epa-team-sum", "rush-and-pass"],
)
def test_a_planted_defect_in_a_real_game_goes_red(nfl_401872922, rule, where, plant, row_level):
    frame, game = nfl_401872922
    clean = validate_game(frame, "nfl", header=game["header"], summary=game, box=game.get("advBoxScore"))
    assert clean.ok and rule not in clean.counts_by_rule
    bad, target = _plant_on_first(frame, where, **plant)
    report = validate_game(bad, "nfl", header=game["header"], summary=game, box=game.get("advBoxScore"))
    fired = [f for f in report.errors if f.rule_id == rule]
    assert not report.ok and len(fired) == 1, (rule, [f.to_dict() for f in report.errors])
    assert fired[0].n_rows == 1, fired[0].to_dict()
    if row_level:
        assert target in fired[0].sample_row_ids, fired[0].to_dict()
    print("VALIDATE_GAME_RED_OK", rule)


def test_a_run_credited_to_the_spot_of_the_foul_is_the_only_no_play_yardage():
    """401858439 #370, a TD run nullified by a holding enforced at the HOW04, credits the 2 yards to the spot (#1556);
    the run's full 6 yards on the same NO PLAY is a defect, and so are the 2 on a row the processor's guard refuses."""
    from sportsdataverse.cfb import cfb_pbp

    for name in ("_CREDITED_RUSH_RE", "_CATCH_END_RE", "_ENFORCED_FROM_RE"):
        assert getattr(inv, name) == getattr(cfb_pbp, name), name
    proc, game = _process("cfb", 401858439, "cfb/fixtures/summary_401858439.json")
    kw = {"header": game["header"], "summary": game, "box": game.get("advBoxScore")}
    play = pl.col("id") == 401858439370
    assert proc.plays_frame.filter(play).select("penalty_no_play", "yds_rushed").row(0) == (True, 2)
    assert "flags.no_play_yardage_credited" not in validate_game(proc.plays_frame, "cfb", **kw).counts_by_rule
    for plant in ({"yds_rushed": pl.lit(6)}, {"rush": pl.lit(False)}):
        bad = proc.plays_frame.with_columns(
            pl.when(play).then(v).otherwise(pl.col(k)).alias(k) for k, v in plant.items()
        )
        fired = [f for f in validate_game(bad, "cfb", **kw).errors if f.rule_id == "flags.no_play_yardage_credited"]
        assert len(fired) == 1 and fired[0].sample_row_ids == [401858439370], (plant, [f.to_dict() for f in fired])


@pytest.mark.parametrize("game_id", [401754598, 401858439])
def test_the_live_rush_yards_count_the_runs_the_box_credits(game_id):
    """401754598 #323 (typed Penalty) and 401858439 #370 (nullified, credited 2): the box's rushes, the plays' too."""
    proc, game = _process("cfb", game_id, f"cfb/fixtures/summary_{game_id}.json")
    report = validate_game(proc.plays_frame, "cfb", header=game["header"], summary=game, box=game.get("advBoxScore"))
    assert "box.adv_rush_yards_vs_live_plays" not in report.counts_by_rule


def test_a_catch_credited_to_the_spot_of_the_foul_is_no_no_play_yardage():
    """401752946 #760, "for 44 yards to the OSU00 TOUCHDOWN nullified by penalty ... 10 yards from OSU42", is credited
    the 2 yards to the spot (#1556); the catch's full 44 is a defect."""
    proc, game = _process("cfb", 401752946, "cfb/fixtures/summary_401752946_trimmed.json.gz")
    kw = {"header": game["header"], "summary": game, "box": game.get("advBoxScore")}
    play = pl.col("id") == 401752946760
    assert proc.plays_frame.filter(play).select("penalty_no_play", "yds_receiving").row(0) == (True, 2)

    def fired_on(frame: pl.DataFrame) -> bool:
        found = [f for f in validate_game(frame, "cfb", **kw).errors if f.rule_id == "flags.no_play_yardage_credited"]
        return any(401752946760 in f.sample_row_ids for f in found)

    assert not fired_on(proc.plays_frame)
    assert fired_on(
        proc.plays_frame.with_columns(yds_receiving=pl.when(play).then(44).otherwise(pl.col("yds_receiving")))
    )


def test_float_scores_validate_like_int_scores():
    """C-M9: a pandas hop or float parquet makes the four score columns Float64; under polars 2.0 the
    ``score.delta_value`` rule's ``is_in([0, 1, ...])`` raised InvalidOperationError and the gate crashed.
    Real NFL 401872922 (the processor's own output), scores cast to Float64: the same verdict as Int64."""
    proc, game = _process("nfl", 401872922, "nfl/fixtures/summary_401872922.json")
    score = list(inv._SCORE)
    floats = proc.plays_frame.with_columns(pl.col(score).cast(pl.Float64))
    assert all(floats.schema[c] == pl.Float64 for c in score)
    kw = {"header": game["header"], "summary": game, "box": game.get("advBoxScore")}
    as_int = validate_game(proc.plays_frame, "nfl", **kw)
    as_float = validate_game(floats, "nfl", **kw)
    assert as_float.errors == [] and as_float.ok
    assert as_float.counts_by_rule == as_int.counts_by_rule


def test_ncaa_kick_flags_are_read_not_aliased():
    """An alias wins over a same-named column, so a kick flag to_cfbfastr emits must have no alias in report.py, or
    validation keeps reading the alias (#1603 review)."""
    from sportsdataverse.cfb.cfb_ncaa_cfbfastr import CFBFASTR_SCHEMA
    from sportsdataverse.validation.report import SOURCE_COLUMNS

    emitted = {"kickoff_fair_catch", "kickoff_oob", "kickoff_downed", "punt_fair_catch", "punt_oob", "punt_downed"}
    assert emitted <= set(CFBFASTR_SCHEMA)
    assert emitted.isdisjoint(SOURCE_COLUMNS["ncaa"])
