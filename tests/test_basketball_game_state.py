"""Game-state columns (``_basketball_game_state``) on ESPN, stats.ncaa.org and stats.nba.com v3 pbp.

The oracles are never the polars rules themselves: stats.nba.com's own ``(P#.T#)`` / ``PN`` foul counters, the
stats.ncaa.org ``oneandone`` foul token, sdv-py's separate NBA possession-flag code
(:func:`~sportsdataverse.nba.nba_possession_flags.add_two_for_one_flags` /
:func:`~sportsdataverse.nba.nba_possession_flags.add_possession_flags`), and plain-Python re-implementations.
"""

from __future__ import annotations

import gzip
import json
from functools import cache
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse._basketball_game_state import (
    GAME_STATE_SCHEMA,
    INTENTIONAL_MARGIN,
    INTENTIONAL_SECONDS,
    _mens_clock_on,
    _possession_flags,
    mens_college_shot_clock,
)
from sportsdataverse._basketball_pbp_flags import _row_order
from sportsdataverse._basketball_possession_context import (
    V3_CONTEXT_SCHEMA,
    _v3_events,
    espn_possession_context,
    ncaa_possession_context,
    possession_context,
    v3_possession_context,
)
from sportsdataverse._espn_basketball_pbp import enrich_release_pbp
from sportsdataverse.mbb.mbb_ncaa_descriptors import add_ncaa_pbp_columns
from sportsdataverse.mbb.mbb_ncaa_game_pbp import ncaa_mbb_game_pbp, ncaa_mbb_play_by_play
from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_game_page import _CLOCK_COLUMNS
from sportsdataverse.nba.nba_possession_flags import GARBAGE_TIME_BANDS, add_possession_flags, add_two_for_one_flags
from sportsdataverse.nba.nba_possessions import build_possessions

from sportsdataverse.scrape.ncaa.parse import parse_bundle
from sportsdataverse.wbb.wbb_ncaa_game_pbp import ncaa_wbb_game_pbp

from tests.test_basketball_possession_context import FINALS, HELPERS, NCAA, _final, _ncaa

FX = Path(__file__).resolve().parent / "fixtures"
V3 = sorted(FX.glob("*_engine/*/playbyplayv3.json*"))
_LINEUPS = [f"{side}_player_{i}" for side in ("off", "def") for i in range(1, 6)]


@cache
def _v3(path: Path) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """(pbp, possessions, pbp + the engine's full output) for one v3 fixture."""
    raw = json.loads(gzip.decompress(path.read_bytes()) if path.suffix == ".gz" else path.read_text())
    pbp = enhanced_pbp_from_payload(raw)
    poss = build_possessions(pbp)
    indexed, ev = _v3_events(pbp, poss)
    full = indexed.join(possession_context(ev).rename(lambda c: f"ctx_{c}"), left_on="_ord", right_on="ctx__ord")
    return pbp, poss, full.join(ev.select("_ord", "_poss"), on="_ord")


@cache
def _espn(path: Path) -> pl.DataFrame:
    return _final(path)[1]


V3_IDS = [f"{p.parent.parent.name}/{p.parent.name}" for p in V3]
PRO = [p for p in FINALS if p.name.split("_")[0] in ("nba", "wnba")]


@pytest.mark.parametrize("path", V3, ids=V3_IDS)
def test_v3_foul_counters_match_the_text(path: Path) -> None:
    _, _, full = _v3(path)
    if full.is_empty():
        pytest.skip("empty payload")
    text = full.filter(pl.col("team_fouls_period").is_not_null() | pl.col("in_penalty").is_not_null())
    assert text.height
    # the text writes the count only short of the penalty, PN from the penalty on
    count_off = text.filter(
        (pl.col("in_penalty") == False) & (pl.col("ctx_team_fouls_period") != pl.col("team_fouls_period"))
    )
    pen_off = text.filter(pl.col("ctx_in_penalty") != pl.col("in_penalty"))
    if not path.parent.name.startswith("001"):
        assert count_off.height == 0 and pen_off.height == 0
    else:  # preseason exhibitions (an international opponent, trial rules) count a few fouls their own way
        assert count_off.height + pen_off.height <= 4


def _expected_fouls(rows: list[dict[str, Any]], pro: bool, reg: int, team: str, period: str) -> list[Any]:
    """Plain-Python re-implementation of ``team_fouls_period`` / ``in_penalty`` (one pair per foul row)."""
    uncounted = ("offensive", "charge", "technical", "double_technical", "defensive_three_seconds")
    n: dict[Any, int] = {}
    late: dict[Any, int] = {}
    out = []
    for r in rows:
        if not r["is_foul"]:
            continue
        fper = r[period] if pro else min(r[period], reg)
        key = (r[team], fper)
        if pro:
            counts = r["foul_class"] not in uncounted
        else:
            counts = r["foul_class"] not in ("technical", "double_technical") or r.get("foul_tech_class") in (
                "classa",
                "contactdeadball",
            )
        n[key] = n.get(key, 0) + counts
        if pro and r["_sec"] <= 120:
            late[(r[team], r[period])] = late.get((r[team], r[period]), 0) + counts
        if pro:
            limit = 4 if r[period] > reg else 5
            pen = n[key] >= limit or late.get((r[team], r[period]), 0) >= 2
        else:
            pen = n[key] >= (5 if reg == 4 else 7)
        out.append((n[key], pen))
    return out


@pytest.mark.parametrize("path", FINALS, ids=[p.name for p in FINALS])
def test_espn_team_fouls_match_a_plain_count(path: Path) -> None:
    rows = _rows(_espn(path))
    pro = path.name.split("_")[0] in ("nba", "wnba")
    got = [(r["team_fouls_period"], r["in_penalty"]) for r in rows if r["is_foul"]]
    assert got == _expected_fouls(rows, pro, _regulation(rows), "team_id", "period_number")


def test_espn_overtime_and_last_two_minute_penalties_occur() -> None:
    rows = [r for p in PRO for r in _rows(_espn(p))]
    pen = [r for r in rows if r["is_foul"] and r["in_penalty"]]
    assert any(r["period_number"] > 4 and r["team_fouls_period"] == 4 for r in pen)  # an overtime's 4th foul
    assert any(r["_sec"] <= 120 and r["team_fouls_period"] < 5 for r in pen)  # the last two minutes' 2nd


@pytest.mark.parametrize("name", list(NCAA))
def test_ncaa_team_fouls_match_a_plain_count(name: str) -> None:
    _, df = _ncaa(name, *NCAA[name])
    clock = df["clock"].str.extract_groups(r"^(\d+):(\d+)")
    df = df.with_columns(
        (clock.struct.field("1").cast(pl.Float64) * 60 + clock.struct.field("2").cast(pl.Float64)).alias("_sec")
    )
    rows = df.to_dicts()
    reg = 2 if df.filter(pl.col("period") == 1)["_sec"].max() > 900 else 4
    got = [(r["team_fouls_period"], r["in_penalty"]) for r in rows if r["is_foul"]]
    assert got == _expected_fouls(rows, False, reg, "event_team", "period")


@pytest.mark.parametrize("path", V3, ids=V3_IDS)
def test_v3_two_for_one_and_transition_match_the_nba_rules(path: Path) -> None:
    pbp, poss, full = _v3(path)
    if full.is_empty():
        pytest.skip("empty payload")
    mine = (
        full.filter(pl.col("_poss").is_not_null())
        .group_by("_poss")
        .agg(pl.col("ctx_two_for_one").first(), pl.col("ctx_is_transition").first())
        .rename({"_poss": "possession_number"})
    )
    ref = add_two_for_one_flags(poss, pbp).join(
        add_possession_flags(poss.with_columns(pl.lit(None, dtype=pl.Int64).alias(c) for c in _LINEUPS), pbp).select(
            "possession_number", pl.col("is_transition").alias("ref_transition")
        ),
        on="possession_number",
    )
    j = ref.join(mine, on="possession_number")
    assert j.height == ref.height
    assert j.filter(~pl.col("two_for_one").eq_missing(pl.col("ctx_two_for_one"))).is_empty()
    off = j.filter(~pl.col("ref_transition").eq_missing(pl.col("ctx_is_transition")))
    # the engine types one start after a timeout ahead of the rebound we see; no other differ (a team rebound of
    # a miss is a dead-ball start on both sides)
    known = {("0022100001", 17)}
    assert {(path.parent.name, n) for n in off["possession_number"]} <= known


@pytest.mark.parametrize("path", V3, ids=V3_IDS)
def test_v3_start_types_match_the_engine(path: Path) -> None:
    # v3 leaves a free throw's shot_result empty: a make is read from the score it stamps, as the engine does
    pbp, poss, full = _v3(path)
    if full.is_empty():
        pytest.skip("empty payload")
    ours = full.filter(pl.col("_poss").is_not_null()).group_by("_poss").agg(pl.col("ctx_possession_start_type").first())
    prev_end = poss.join(
        pbp.select(pl.col("order_index").alias("end_order_index"), "event_type"), on="end_order_index", how="left"
    ).select((pl.col("possession_number") + 1).alias("possession_number"), "event_type")
    j = (
        poss.select("possession_number", "possession_start_type")
        .join(ours.rename({"_poss": "possession_number", "ctx_possession_start_type": "ours"}), on="possession_number")
        .join(prev_end, on="possession_number", how="left")
    )
    made = pl.col("ours").is_in(["after_made_fg", "after_made_ft"])
    engine_made = j.filter(pl.col("possession_start_type") == "OffMadeShot")
    assert engine_made.height > 0 and engine_made.filter(~made).is_empty()
    assert (engine_made["ours"] == "after_made_ft").to_list() == (engine_made["event_type"] == "free_throw").to_list()
    assert j.filter(
        pl.col("possession_start_type").is_in(["OffMissedShot", "OffLiveBallTurnover", "OffDeadball"]) & made
    ).is_empty()
    # a miss won by a player's rebound vs by a team rebound (out of bounds): the engine's OffMissedShot / OffDeadball
    assert (j.filter(pl.col("possession_start_type") == "OffMissedShot")["ours"] == "after_def_rebound").all()
    assert (
        j.filter(pl.col("possession_start_type") == "OffLiveBallTurnover")["ours"] == "after_live_ball_turnover"
    ).all()
    team = j.filter((pl.col("possession_start_type") == "OffDeadball") & (pl.col("event_type") == "rebound"))
    # 0011700010 #168: a team rebound then a player rebound of one blocked miss; the engine keys on the team row
    # (a held ball after the team rebound is the hand-over: after_jump_ball)
    off = team.filter(~pl.col("ours").is_in(["after_other_dead_ball", "after_jump_ball", "period_start"]))[
        "possession_number"
    ]
    assert {(path.parent.name, n) for n in off} <= {("0011700010", 168)}


def test_a_held_ball_after_a_team_rebound_starts_the_possession() -> None:
    # 0022400718: Duren's putback blocked, a Cavaliers team rebound, then the Duren-Mobley jump ball opens the
    # possession: it starts after the jump ball, clocked from it; a held ball after a make stays in the make's
    path = next(p for p in V3 if p.parent.name == "0022400718")
    _, _, full = _v3(path)
    first = full.filter(pl.col("_poss").is_not_null()).group_by("_poss").agg(pl.all().sort_by("_ord").first())
    jump = first.filter(pl.col("description").str.starts_with("Jump Ball Duren vs. Mobley"))
    assert jump["ctx_possession_start_type"].to_list() == ["after_jump_ball"]
    assert jump["ctx_seconds_into_possession"].to_list() == [0.0]


@pytest.mark.parametrize("path", V3, ids=V3_IDS)
def test_v3_running_score_never_returns_to_zero(path: Path) -> None:
    # pre-2017-18 payloads write "0" on both sides of every non-scoring row: no score, not a 0-0 game (a replay
    # can still take points back, so the score is not monotone)
    pbp, poss, _ = _v3(path)
    if pbp.is_empty():
        pytest.skip("empty payload")
    _, ev = _v3_events(pbp, poss)
    total = ev.sort("_ord").select((pl.col("_home_score") + pl.col("_away_score")).forward_fill())[:, 0]
    scored = total.drop_nulls()
    assert scored.len() > 0 and (scored > 0).any()
    assert (scored.slice(int((scored > 0).arg_max())) > 0).all()


def test_tied_free_throws_and_unstamped_scores_keep_the_close_game() -> None:
    # Hornets–Heat. James ties at 89. The timeout and foul carry the old feed's 0-0
    # placeholder before Belinelli ties at 90. Neither unstamped row erases the lead.
    pbp, poss, full = _v3(FX / "nba_engine" / "0021000075" / "playbyplayv3.json.gz")
    _, ev = _v3_events(pbp, poss)
    span = pl.col("order_index").is_between(423, 428)
    scores = ev.filter(span).select(pl.col("_home_score", "_away_score").forward_fill())
    assert scores.rows() == [(89, 89), (89, 90), (89, 90), (89, 90), (90, 90), (91, 90)]
    close = full.filter(span)
    assert close["ctx_is_clutch"].to_list() == [True] * 6
    assert close["ctx_is_garbage_time"].to_list() == [False] * 6
    assert close["ctx_is_intentional_foul"].to_list() == [False] * 6


def test_v3_period_clocks_restart_inside_each_reversed_game() -> None:
    games = [_v3(FX / "nba_engine" / gid / "playbyplayv3.json.gz") for gid in ("0021000075", "0022400718")]
    plays = pl.concat([game[0] for game in games]).reverse()
    possessions = pl.concat([game[1] for game in games]).reverse()
    ctx = v3_possession_context(plays, possessions)
    assert ctx.select("game_id", "order_index").equals(plays.select("game_id", "order_index"))
    openings = (
        ctx.filter(pl.col("possession_start_type").is_not_null())
        .sort("order_index")
        .group_by("game_id", "period")
        .first()
    )
    assert openings.height == 8
    assert openings["possession_start_type"].to_list() == ["period_start"] * 8
    assert openings["seconds_into_possession"].to_list() == [0.0] * 8


def test_v3_adapter_columns_and_errors() -> None:
    pbp, poss, _ = _v3(FX / "nba_engine" / "0022400718" / "playbyplayv3.json.gz")
    out = v3_possession_context(pbp, poss)
    assert out.columns == pbp.columns + list(V3_CONTEXT_SCHEMA)
    assert dict(out.select(list(V3_CONTEXT_SCHEMA)).schema) == V3_CONTEXT_SCHEMA
    # the v3 text's own counters are kept, untouched
    assert out.select("team_fouls_period", "in_penalty").equals(pbp.select("team_fouls_period", "in_penalty"))
    # a row no possession covers (the end-of-period rows) has no possession context
    covered = out["possession_start_type"].is_not_null()
    assert 0 < covered.sum() < out.height
    assert v3_possession_context(out, poss).equals(out)  # a second call replaces the columns
    assert v3_possession_context(pbp.clear(), poss).columns == out.columns
    with pytest.raises(ValueError, match="offense_team_id"):
        v3_possession_context(pbp, poss.drop("offense_team_id"))
    with pytest.raises(ValueError, match="dtypes"):
        v3_possession_context(pbp, poss.with_columns(pl.col("game_id").cast(pl.Int64)))


@pytest.mark.parametrize("name", list(NCAA))
def test_ncaa_one_and_one_fouls_are_in_the_bonus(name: str) -> None:
    league, season = NCAA[name]
    _, df = _ncaa(name, league, season)
    fouls = df.filter(pl.col("is_foul") == True)
    one_and_one = fouls.filter(pl.col("is_one_and_one") == True)
    assert (one_and_one["in_penalty"] == 1).all()
    halves = df["period"].max() <= 3 and df.filter(pl.col("period") == 1)["clock"].max() > "10:00"
    if halves:  # a one-and-one is the bonus short of the double bonus: the 7th to 9th foul of the half
        assert one_and_one["team_fouls_period"].is_between(7, 9).all()
    assert fouls["team_fouls_period"].null_count() == 0 and fouls["in_penalty"].null_count() == 0


def test_ncaa_fixtures_have_one_and_ones() -> None:
    assert sum(_ncaa(n, *NCAA[n])[1]["is_one_and_one"].sum() for n in NCAA) > 10


@pytest.mark.parametrize(
    ("between", "first_shot", "want"),
    [
        ([], 667.0, True),
        ([], 666.0, True),
        ([], 665.0, False),
        # NBA 2014: a turnover at 1:23, a substitution at 1:13, the three at 1:07: 16 s, no fast break
        ([("is_substitution", 669.0)], 665.0, False),
        ([("is_foul", 669.0)], 665.0, False),
        # a rebound does hand the ball over
        ([("is_rebound", 669.0)], 665.0, True),
        # MBB 2007: a steal with no turnover row
        ([("is_steal", 669.0)], 665.0, True),
        # MBB 2007 270170201: the foul row came before the rebound that won the ball, on the new possession
        ([("is_foul", 673.0), ("won", 673.0)], 665.0, True),
        # MBB 320632168: a stray rebound row opens a possession that a rebound did not win
        ([("is_foul", 669.0), ("stray", 669.0)], 665.0, False),
        # NBA 401585188: a make at 4:31, a defensive three seconds' technical at 4:05, a shot at 4:01
        ([("technical", 669.0)], 665.0, False),
    ],
    ids=[
        "7s",
        "8s",
        "9s",
        "substitution",
        "foul",
        "rebound",
        "steal",
        "foul-then-won-rebound",
        "stray-rebound",
        "technical",
    ],
)
def test_a_row_after_the_hand_over_does_not_restart_a_fast_breaks_clock(
    between: list[tuple[str, float]], first_shot: float, want: bool
) -> None:
    rows = [("is_field_goal", 700.0, 0), ("is_turnover", 674.0, 0)]
    rows += [("is_rebound", s, 1) if c in ("won", "stray") else (c, s, 0) for c, s in between]
    rows += [("is_field_goal", first_shot, 1)]
    flags = ("is_field_goal", "is_free_throw", "is_rebound", "is_turnover", "is_jump_ball", "is_foul", "is_steal")
    ev = pl.DataFrame(
        [{**{f: f == c for f in flags}, "_sec": s, "_poss": p, "_ord": i} for i, (c, s, p) in enumerate(rows)]
    )
    start = "after_def_rebound" if "won" in dict(between) else "after_live_ball_turnover"
    technical = pl.lit("technical" if "technical" in dict(between) else None, dtype=pl.String)
    ev = ev.with_columns(
        pl.when(pl.col("_sec") == 669.0).then(technical).alias("ft_kind"),
        pl.col("is_free_throw") | ((pl.col("_sec") == 669.0) & technical.is_not_null()),
        pl.lit("g").alias("game_id"),
        pl.lit(1).alias("_period"),
        pl.lit(True).alias("_pro"),
        pl.lit(4).alias("_reg_periods"),
        pl.lit(start).alias("possession_start_type"),
        pl.lit(False).alias("is_ato"),
        pl.lit(0).alias("_home_score"),
        pl.lit(0).alias("_away_score"),
    )
    assert _possession_flags(ev)["is_transition"][-1] is want


def _rows(df: pl.DataFrame) -> list[dict[str, Any]]:
    """The rows in the play order the engine reads (order_index where usable, then game_play_number)."""
    clock = next(c for c in ("start_quarter_seconds_remaining", "start_period_seconds_remaining") if c in df.columns)
    ordered = df.sort(*(_row_order(df) or []), maintain_order=True)
    return [{**r, "_sec": float(r[clock])} for r in ordered.iter_rows(named=True)]


def _regulation(rows: list[dict[str, Any]]) -> int:
    return 2 if max(r["_sec"] for r in rows if r["period_number"] == 1) > 900 else 4


def _expected_class(rows: list[dict[str, Any]], i: int, reg: int) -> str:
    """Plain-Python re-implementation of the college foul-class inference for foul row ``i``."""
    r = rows[i]
    at_clock = [
        (k, x) for k, x in enumerate(rows) if x["period_number"] == r["period_number"] and x["_sec"] == r["_sec"]
    ]
    k_ft, nxt = next(
        ((k, x) for k, x in enumerate(rows) if k >= i and x["is_free_throw"] and x["ft_kind"] in (None, "regular")),
        (None, None),
    )
    follows = (
        nxt is not None
        and nxt["team_id"] != r["team_id"]
        and nxt["period_number"] == r["period_number"]
        and r["_sec"] - nxt["_sec"] <= 5.0
    )
    tov = [k for k, x in at_clock if x["is_turnover"] and x["athlete_id_1"] == r["athlete_id_1"]]
    if tov and (not follows or min(tov) < k_ft):
        return "offensive"
    shot_before = any(x["is_field_goal"] and x["team_id"] != r["team_id"] and k <= i for k, x in at_clock)
    half = min(r["period_number"], reg)
    n = sum(
        1
        for x in rows[: i + 1]
        if x["is_foul"]
        and x["team_id"] == r["team_id"]
        and min(x["period_number"], reg) == half
        and x["foul_class"] not in ("technical", "double_technical")
    )
    short_of_bonus = n < (5 if reg == 4 else 7)
    return "shooting" if follows and (shot_before or short_of_bonus) else "personal"


COLLEGE = [p for p in FINALS if p.name.split("_")[0] in ("mbb", "wbb")]


@pytest.mark.parametrize("path", COLLEGE, ids=[p.name for p in COLLEGE])
def test_college_foul_classes_are_inferred(path: Path) -> None:
    df = _espn(path)
    rows = _rows(df)
    fouls = [i for i, r in enumerate(rows) if r["is_foul"]]
    if not fouls:
        pytest.skip("no fouls")
    assert all(rows[i]["foul_class"] is not None for i in fouls)
    reg = _regulation(rows)
    for i in fouls:
        if rows[i]["type_text"] == "PersonalFoul":
            assert rows[i]["foul_class"] == _expected_class(rows, i, reg), rows[i]["text"]
            assert rows[i]["is_shooting_foul"] == (rows[i]["foul_class"] == "shooting")
            assert rows[i]["is_offensive_foul"] == (rows[i]["foul_class"] == "offensive")


def test_college_inference_fills_trip_kinds() -> None:
    for path in COLLEGE:
        rows = _rows(_espn(path))
        first: dict[int, int] = {}
        for k, r in enumerate(rows):
            if r["ft_trip_id"] is not None:
                first.setdefault(r["ft_trip_id"], k)
        for trip, k in first.items():
            r = rows[k]
            # the other team's last foul before the trip, within the trip gap: its kind follows from that foul
            foul = next((x for x in reversed(rows[:k]) if x["is_foul"]), None)
            if foul and foul["team_id"] != r["team_id"] and foul["period_number"] == r["period_number"]:
                if foul["_sec"] - r["_sec"] <= 5.0:
                    assert r["ft_trip_kind"] is not None, (path.name, trip, r["text"])
    classes = pl.concat([_espn(p).select("foul_class") for p in COLLEGE])["foul_class"]
    assert {"shooting", "personal", "offensive"} <= set(classes.drop_nulls().unique())
    kinds = pl.concat([_espn(p).select("ft_trip_kind") for p in COLLEGE])["ft_trip_kind"]
    assert {"shooting", "bonus", "and_one", "technical"} <= set(kinds.drop_nulls().unique())


def _margin_before(rows: list[dict[str, Any]], i: int, team: Any, home: Any) -> int:
    prev = rows[i - 1] if i else {"home_score": 0, "away_score": 0}
    lead = (prev["home_score"] or 0) - (prev["away_score"] or 0)
    return lead if team == home else -lead


@pytest.mark.parametrize("path", PRO, ids=[p.name for p in PRO])
def test_pro_late_fouls_match_a_plain_reimplementation(path: Path) -> None:
    df = _espn(path)
    rows = _rows(df)
    home = df["home_team_id"][0]
    reg = _regulation(rows)
    for i, r in enumerate(rows):
        defensive = (
            r["is_foul"]
            and r["foul_class"]
            in ("personal", "take", "transition_take", "loose_ball", "blocking", "clear_path", "inbound")
            and r["offense_team_id"] is not None
            and r["team_id"] != r["offense_team_id"]
        )
        spendable = r["foul_class"] not in ("transition_take", "clear_path")  # free throws at any count
        give = defensive and spendable and r["in_penalty"] is False and r["_sec"] <= 24.0
        own = _margin_before(rows, i, r["team_id"], home)
        late = r["period_number"] >= reg and r["_sec"] <= INTENTIONAL_SECONDS
        intentional = defensive and late and -INTENTIONAL_MARGIN <= own <= -1
        assert r["is_foul_to_give"] == give, (r["text"], r["_sec"])
        assert r["is_intentional_foul"] == intentional, (r["text"], r["_sec"], own)


def test_late_fouls_happen() -> None:
    both = pl.concat([_espn(p).select("is_foul_to_give", "is_intentional_foul") for p in PRO])
    assert both["is_foul_to_give"].sum() > 0 and both["is_intentional_foul"].sum() > 0


@pytest.mark.parametrize("path", FINALS, ids=[p.name for p in FINALS])
def test_garbage_time_matches_the_bands(path: Path) -> None:
    df = _espn(path)
    rows = _rows(df)
    reg = _regulation(rows)
    hit: dict[Any, bool] = {}
    for r in rows:
        if r["possession_number"] is None:
            continue
        m = abs((r["home_score"] or 0) - (r["away_score"] or 0))
        band = any(r["period_number"] == reg and r["_sec"] <= left and m >= floor for left, floor in GARBAGE_TIME_BANDS)
        band = band or (r["period_number"] > reg and m >= 15)
        hit[r["possession_number"]] = hit.get(r["possession_number"], False) or band
    for r in rows:
        if r["possession_number"] is not None:
            assert r["is_garbage_time"] == hit[r["possession_number"]]


def test_columns_and_unknown_league() -> None:
    wnba = next(p for p in FINALS if p.name.startswith("wnba"))
    df = _espn(wnba)
    assert dict(df.select(list(GAME_STATE_SCHEMA)).schema) == GAME_STATE_SCHEMA
    assert df.filter(pl.col("is_foul") == True)["in_penalty"].null_count() == 0  # enrich passes pro from the league
    # without the league, 10-minute quarters are WNBA or women's college: the pro/college columns read null
    bare = espn_possession_context(df)
    assert bare.filter(pl.col("is_foul") == True)["in_penalty"].null_count() == bare["is_foul"].sum()
    assert bare["team_fouls_period"].null_count() == bare.height  # not a college count in pro clothing
    assert bare["two_for_one"].null_count() == bare.height and bare["is_transition"].null_count() == bare.height
    college = pl.concat([_espn(p) for p in COLLEGE], how="diagonal_relaxed")
    assert college["two_for_one"].null_count() == college.height


OT_FINAL = next(p for p in FINALS if p.name == "nba_final_400578575.json.gz")
_CLOCK = "start_quarter_seconds_remaining"


def _counted_fouls(df: pl.DataFrame, period: int) -> pl.DataFrame:
    uncounted = ["offensive", "charge", "technical", "double_technical", "defensive_three_seconds"]
    return df.with_row_index("r").filter(
        (pl.col("is_foul") == True) & (pl.col("period_number") == period) & ~pl.col("foul_class").is_in(uncounted)
    )


def test_an_overtimes_fourth_foul_is_the_penalty() -> None:
    # a real overtime: one team's first four counted fouls moved to 4:50 .. 4:20 (before the last two minutes, in
    # order): the 4th is in the penalty (an overtime allows three), the 3rd is not
    df = _espn(OT_FINAL)
    fouls = _counted_fouls(df, 5)
    team = fouls.group_by("team_id").len().filter(pl.col("len") >= 4)["team_id"][0]
    rows = fouls.filter(pl.col("team_id") == team)["r"].head(4).to_list()
    clocks = dict(zip(rows, (290, 280, 270, 260)))
    edited = df.with_row_index("r").with_columns(
        pl.col("r").replace_strict(clocks, default=pl.col(_CLOCK)).cast(df.schema[_CLOCK]).alias(_CLOCK)
    )
    out = espn_possession_context(edited.drop("r"), pro=True)
    assert out["team_fouls_period"][rows[2]] == 3 and out["in_penalty"][rows[2]] is False
    assert out["team_fouls_period"][rows[3]] == 4 and out["in_penalty"][rows[3]] is True


def test_a_pro_foul_to_give_needs_a_shot_clock_left() -> None:
    # a real defensive foul short of the penalty, moved to 0:20 and to 0:27 of its quarter: a foul to give only
    # with a shot clock (24 s) or less left
    df = _espn(OT_FINAL).with_row_index("r")
    foul = df.filter(
        (pl.col("is_foul") == True)
        & (pl.col("foul_class") == "personal")
        & (pl.col("in_penalty") == False)
        & (pl.col("team_id") != pl.col("offense_team_id"))
    ).row(0, named=True)
    for sec, want in ((20, True), (27, False)):
        edited = df.with_columns(
            pl.when(pl.col("r") == foul["r"]).then(sec).otherwise(pl.col(_CLOCK)).cast(df.schema[_CLOCK]).alias(_CLOCK)
        ).drop("r")
        assert espn_possession_context(edited, pro=True)["is_foul_to_give"][foul["r"]] is want
    # a transition take at 0:20 gives free throws and the ball whatever the count; with no clock, unknown
    at20 = pl.when(pl.col("r") == foul["r"]).then(20).otherwise(pl.col(_CLOCK)).cast(df.schema[_CLOCK]).alias(_CLOCK)
    take = pl.when(pl.col("r") == foul["r"]).then(pl.lit("transition_take")).otherwise(pl.col("foul_class"))
    edited = df.with_columns(at20, take.alias("foul_class")).drop("r")
    assert espn_possession_context(edited, pro=True)["is_foul_to_give"][foul["r"]] is False
    no_clock = pl.when(pl.col("r") == foul["r"]).then(None).otherwise(pl.col(_CLOCK)).alias(_CLOCK)
    out = espn_possession_context(df.with_columns(no_clock).drop("r"), pro=True).row(foul["r"], named=True)
    assert out["is_foul_to_give"] is None and out["in_penalty"] is None and out["is_intentional_foul"] is None


def test_a_pro_game_in_halves_has_a_30_second_clock() -> None:
    # the WNBA played halves with a 30-second clock through 2005: a real halves game read as pro, one defensive foul
    # short of the penalty moved to 0:27 and to 0:31 of its half, is a foul to give only at 0:27 (24 s would say no)
    clock = "start_period_seconds_remaining"  # a halves game's period clock
    halves = next(p for p in COLLEGE if _espn(p)["period_number"].max() == 2)
    df = espn_possession_context(_espn(halves), pro=True).with_row_index("r")
    foul = df.filter(
        (pl.col("is_foul") == True)
        & (pl.col("foul_class") == "personal")
        & (pl.col("in_penalty") == False)
        & (pl.col("team_id") != pl.col("offense_team_id"))
    ).row(0, named=True)
    for sec, want in ((27, True), (31, False)):
        edited = df.with_columns(
            pl.when(pl.col("r") == foul["r"]).then(sec).otherwise(pl.col(clock)).cast(df.schema[clock]).alias(clock)
        ).drop("r")
        assert espn_possession_context(edited, pro=True)["is_foul_to_give"][foul["r"]] is want


def test_mens_college_shot_clock_by_season() -> None:
    assert [mens_college_shot_clock(s) for s in (1993, 1994, 2015, 2016)] == [45.0, 35.0, 35.0, 30.0]


def _giveable(team: str, offense: str) -> pl.Expr:
    """A non-penalty defensive personal foul."""
    return (
        (pl.col("is_foul") == True)
        & (pl.col("foul_class") == "personal")
        & (pl.col("in_penalty") == False)
        & (pl.col(team) != pl.col(offense))
    )


@pytest.mark.parametrize(
    ("league", "season", "sec", "want"),
    [
        ("mbb", 2015, 33, True),
        ("mbb", 2015, 37, False),
        ("mbb", 2016, 33, False),
        ("wbb", 2015, 27, True),
        ("wbb", 2015, 33, False),
    ],
)
def test_a_mens_college_game_through_2014_15_has_a_35_second_clock(
    league: str, season: int, sec: int, want: bool
) -> None:
    # a real ESPN game with its header season set: one defensive foul short of the bonus, moved to 0:33 of its period,
    # is a foul to give on men's 2014-15 35-second clock, not on 2015-16's 30 (nor at 0:37); women's stays 30
    giveable = _giveable("team_id", "offense_team_id")
    path = next(p for p in FINALS if p.name.startswith(f"{league}_") and _espn(p).filter(giveable).height)
    final = json.loads(gzip.decompress(path.read_bytes()))
    final["header"]["season"]["year"] = season
    pbp = HELPERS[league](final).with_row_index("r")
    r = enrich_release_pbp(pbp.drop("r"), final).with_row_index("r")
    foul = r.filter(giveable).row(0, named=True)["r"]
    clock = next(c for c in _CLOCK_COLUMNS if c in pbp.columns)
    edited = pbp.with_columns(
        pl.when(pl.col("r") == foul).then(sec).otherwise(pl.col(clock)).cast(pbp.schema[clock]).alias(clock)
    ).drop("r")
    assert enrich_release_pbp(edited, final)["is_foul_to_give"][foul] is want


def _clocks(col: pl.Series) -> list[float | None]:
    return pl.DataFrame({"d": col}).select(_mens_clock_on(pl.col("d"), col.dtype).alias("d"))["d"].to_list()


def test_the_mens_clock_by_game_date() -> None:
    text = [
        "06/30/1993",
        "07/01/1993",
        "01/03/2015",
        "06/30/2015",
        "07/01/2015",
        "12/03/2026",
        "2015-01-03",
        " 01/03/2015 ",
        "01/03/15",
        "n/a",
    ]
    want = [45.0, 35.0, 35.0, 35.0, 30.0, 30.0, 35.0, 35.0, None, None, None]
    assert _clocks(pl.Series([*text, None], dtype=pl.String)) == want
    # a build whose loader typed the column: a date, or all null
    days = pl.Series(["06/30/2015", "07/01/2015"]).str.strptime(pl.Date, "%m/%d/%Y")
    assert _clocks(days) == [35.0, 30.0]
    assert _clocks(days.cast(pl.Datetime)) == [35.0, 30.0]
    assert _clocks(pl.Series([None, None])) == [None, None]


def _foul_at_033(date: str) -> tuple[pl.DataFrame, int]:
    """A real stats.ncaa.org game dated ``date``, its first giveable defensive foul (short of the bonus) at 0:33."""
    name = "descriptors/pbp_6616256"
    _, df = _ncaa(name, *NCAA[name])
    df = df.with_row_index("r")
    foul = ncaa_possession_context(df).filter(_giveable("event_team", "poss_team")).row(0, named=True)["r"]
    edited = df.with_columns(
        pl.when(pl.col("r") == foul).then(pl.lit("00:33")).otherwise(pl.col("clock")).alias("clock"),
        pl.lit(date).alias("game_date"),
    )
    return edited.drop("r"), foul


@pytest.mark.parametrize(
    ("mens", "date", "want"),
    [(False, "01/03/2015", False), (True, "01/03/2015", True), (True, "12/03/2026", False), (True, "n/a", False)],
)
def test_the_ncaa_context_reads_the_mens_clock(mens: bool, date: str, want: bool) -> None:
    # a foul to give only on a 35 s clock: a men's game dated 2014-15; an unparseable date reads 30
    edited, foul = _foul_at_033(date)
    assert add_ncaa_pbp_columns(edited, mens=mens)["is_foul_to_give"][foul] is want


def test_the_mens_clock_needs_a_game_date() -> None:
    edited, _ = _foul_at_033("01/03/2015")
    with pytest.raises(ValueError, match="game_date"):
        ncaa_possession_context(edited.drop("game_date"), mens=True)


def test_one_build_gives_each_game_its_own_mens_clock() -> None:
    # two games of different eras in one frame: the 2014-15 one has 35 seconds, the 2026-27 one 30
    old, foul = _foul_at_033("01/03/2015")
    new = old.with_columns(pl.lit("12/03/2026").alias("game_date"), (pl.col("game_id") + "x").alias("game_id"))
    out = add_ncaa_pbp_columns(pl.concat([old, new]), mens=True)["is_foul_to_give"]
    assert (out[foul], out[old.height + foul]) == (True, False)


def _bundle(page: "_Page", season: str) -> dict[str, Any]:
    return {"contest_id": "521336", "season": season, "pages": {"play_by_play": page.html}}


class _Page:
    def __init__(self, html: str) -> None:
        self.html = html

    def fetch_game_pbp(self, game_id: object, *, force: bool = False) -> str:
        return self.html


@pytest.mark.parametrize(
    ("page", "scrape", "want"),
    [
        ("pbp_521336", lambda f: ncaa_mbb_game_pbp("521336", fetcher=f), True),
        ("pbp_521336", lambda f: ncaa_mbb_play_by_play(["521336"], fetcher=f), True),
        ("pbp_521336", lambda f: ncaa_wbb_game_pbp("521336", fetcher=f, season=2015), False),  # a women's scrape
        ("pbp_521336", lambda f: parse_bundle(_bundle(f, "2015"), league="mbb"), True),  # the nightly raw parse
        ("pbp_521336", lambda f: parse_bundle(_bundle(f, "2015"), league="wbb"), False),
    ],
)
def test_the_ncaa_scrapers_pass_the_mens_clock(monkeypatch, page: str, scrape: Any, want: bool) -> None:
    # the men's scrapers ask for the men's clock; the women's never do. The parser's own game_date (01/03/2015) reads
    # as 2014-15's 35 seconds
    import sportsdataverse.mbb.mbb_ncaa_game_pbp as m

    seen: list[tuple[bool, list[float | None]]] = []
    real = m.add_ncaa_pbp_columns

    def spy(pbp: pl.DataFrame, *, mens: bool = False) -> pl.DataFrame:
        seen.append((mens, _clocks(pbp["game_date"].unique())))
        return real(pbp, mens=mens)

    monkeypatch.setattr(m, "add_ncaa_pbp_columns", spy)
    scrape(_Page(gzip.decompress((FX / "ncaa" / "descriptors" / f"{page}.html.gz").read_bytes()).decode("utf-8")))
    assert seen and set(map(str, seen)) == {str((want, [35.0]))}


def test_a_pro_game_in_halves_has_no_fourth_foul_overtime_rule() -> None:
    # the 2002 WNBA release marks no overtime's 4th foul PN: a halves game read as pro, its second half relabelled an
    # overtime, is in the penalty on the fifth foul or the second in the last two minutes, never on the fourth
    clock = "start_period_seconds_remaining"
    halves = next(p for p in COLLEGE if _espn(p)["period_number"].max() == 2)
    raw = _espn(halves).with_columns(pl.col("period_number").replace(2, 3))
    rows = espn_possession_context(raw, pro=True).filter(
        (pl.col("period_number") == 3) & pl.col("team_fouls_period").is_not_null()
    )
    # a counted foul is one that moves team_fouls_period; count the late ones
    counted = pl.col("team_fouls_period") != pl.col("team_fouls_period").shift(1, fill_value=0).over("team_id")
    late = rows.with_columns(
        ((pl.col(clock) <= 120) & counted).cast(pl.Int32).cum_sum().over("team_id").alias("n_late")
    )
    want = (pl.col("team_fouls_period") >= 5) | (pl.col("n_late") >= 2)
    assert late.filter((pl.col("team_fouls_period") == 4) & (pl.col("n_late") < 2)).height > 0
    assert (late["in_penalty"] == late.select(want).to_series()).all()


def test_a_womens_college_quarter_is_the_bonus_on_the_fifth_foul() -> None:
    # every regulation foul of the women's college quarters finals, against a count of its own: a team foul is any
    # but a technical (ESPN names no technical class), and the fifth of a quarter is the bonus
    seen = set()
    for path in (p for p in COLLEGE if p.name.startswith("wbb")):
        df = _espn(path)
        assert df["period_number"].max() >= 4
        tech = pl.col("foul_class").is_in(["technical", "double_technical"]).fill_null(False)
        counted = (pl.col("is_foul") == True) & (tech == False)
        rows = (
            df.with_row_index("r")
            .filter(counted & (pl.col("period_number") <= 4))
            .with_columns(pl.int_range(1, pl.len() + 1).over("team_id", "period_number", order_by="r").alias("n"))
        )
        assert rows["team_fouls_period"].null_count() == 0 and rows["in_penalty"].null_count() == 0
        assert (rows["team_fouls_period"] == rows["n"]).all()
        assert (rows["in_penalty"] == (rows["n"] >= 5)).all()
        seen |= set(rows["in_penalty"].to_list())
    assert seen == {True, False}


def test_a_game_without_its_first_period_has_no_foul_count() -> None:
    # a real college game cut to its second half: halves or quarters is unknown, so the counts are too
    name = "descriptors/pbp_6616256"
    _, df = _ncaa(name, *NCAA[name])
    out = ncaa_possession_context(df.filter(pl.col("period") > 1))
    fouls = out.filter(pl.col("is_foul") == True)
    assert fouls.height and fouls["team_fouls_period"].null_count() == fouls.height
    assert fouls["in_penalty"].null_count() == fouls.height


def test_overtime_blowouts_are_garbage_time() -> None:
    # a real overtime with the home side 20 points further ahead: every overtime possession is garbage time
    df = _espn(OT_FINAL)
    up = df.with_columns(
        pl.when(pl.col("period_number") == 5)
        .then(pl.col("home_score") + 20)
        .otherwise(pl.col("home_score"))
        .alias("home_score")
    )
    out = espn_possession_context(up, pro=True).filter(
        (pl.col("period_number") == 5) & pl.col("possession_number").is_not_null()
    )
    assert out.height and out["is_garbage_time"].all()
    assert df.filter(pl.col("period_number") == 5)["is_garbage_time"].any() is False


def test_a_college_overtime_continues_the_second_half_count() -> None:
    # a real half's last 40 rows relabelled an overtime (period 3): the fouls there count on from the half
    name = "descriptors/pbp_6616256"
    _, df = _ncaa(name, *NCAA[name])
    last = df.with_row_index("r").filter(pl.col("period") == 2)["r"].tail(40).to_list()
    edited = df.with_row_index("r").with_columns(
        pl.when(pl.col("r").is_in(last)).then(3).otherwise(pl.col("period")).alias("period")
    )
    out = ncaa_possession_context(edited.drop("r")).with_columns(edited["r"])
    ot = out.filter((pl.col("period") == 3) & (pl.col("is_foul") == True))
    # exactly the count the rows had as the half's end: the overtime carries it on
    base = ncaa_possession_context(df).with_row_index("r").filter(pl.col("r").is_in(ot["r"].implode()))
    assert ot.height and ot["team_fouls_period"].to_list() == base["team_fouls_period"].to_list()
    # the 7th to 9th foul of the half is the bonus (one-and-one), the 6th is not
    fouls = out.filter((pl.col("is_foul") == True) & pl.col("team_fouls_period").is_not_null())
    assert (fouls.filter(pl.col("team_fouls_period") == 6)["in_penalty"] == 0).all()
    assert (fouls.filter(pl.col("team_fouls_period") >= 7)["in_penalty"] == 1).all()
