"""The possession-context columns on real ESPN finals and stats.ncaa.org pages.

Each rule is checked against the raw text (trip counts from the "1 of m" free throws) or a plain-Python
reading of the rows written apart from the polars rules (ATO, start after a steal, putback, clutch, and-one
pairing), plus hand-checked rows.
"""

from __future__ import annotations

import gzip
import json
import re
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse._basketball_possession_context import (
    NCAA_CONTEXT_SCHEMA,
    ESPN_CONTEXT_SCHEMA,
    _starts,
    espn_possession_context,
    ncaa_possession_context,
    possession_context,
)
from sportsdataverse._espn_basketball_pbp import enrich_release_pbp
from sportsdataverse.mbb import helper_mbb_play_by_play
from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp
from sportsdataverse.nba.nba_play_by_play import helper_nba_play_by_play
from sportsdataverse.scrape.ncaa.parse import wbb_period_model
from sportsdataverse.wbb.wbb_play_by_play import helper_wbb_play_by_play
from sportsdataverse.wnba.wnba_play_by_play import helper_wnba_play_by_play

FX = Path(__file__).resolve().parent / "fixtures"
FINALS_DIR = FX / "espn" / "basketball_pbp" / "final"
FINALS = sorted(FINALS_DIR.glob("*.json.gz"))
HELPERS = {
    "mbb": helper_mbb_play_by_play,
    "nba": helper_nba_play_by_play,
    "wbb": helper_wbb_play_by_play,
    "wnba": helper_wnba_play_by_play,
}
NCAA = {
    "qualifiers/pbp_6388769": ("mbb", "2026"),
    "qualifiers/pbp_6607173": ("mbb", "2027"),
    "qualifiers/pbp_6607592": ("mbb", "2027"),
    "qualifiers/pbp_6387146": ("wbb", "2026"),
    "qualifiers/pbp_6607281": ("wbb", "2027"),
    "descriptors/pbp_6616256": ("mbb", "2027"),
    "descriptors/pbp_6639989": ("wbb", "2027"),
    "descriptors/pbp_6624354": ("mbb", "2027"),
}


def _final(path: Path) -> tuple[dict[str, Any], pl.DataFrame]:
    final = json.loads(gzip.decompress(path.read_bytes()))
    return final, enrich_release_pbp(HELPERS[path.name.split("_")[0]](final), final)


def _ncaa(name: str, league: str = "mbb", season: str = "2015") -> tuple[str, pl.DataFrame]:
    html = gzip.decompress((FX / "ncaa" / f"{name}.html.gz").read_bytes()).decode("utf-8")
    model = wbb_period_model(season) if league == "wbb" else (2, 1200, 300)
    return html, parse_ncaa_bb_game_pbp(html, name.rsplit("_", 1)[1], period_model=model)


def _espn_rows(df: pl.DataFrame) -> list[dict[str, Any]]:
    clock = (
        "start_quarter_seconds_remaining"
        if "start_quarter_seconds_remaining" in df.columns
        else "start_period_seconds_remaining"
    )
    return [
        {
            **r,
            "_poss": r["possession_number"],
            "_team": r["team_id"],
            "_sec": float(r[clock]),
            "_period": r["period_number"],
        }
        for r in df.iter_rows(named=True)
    ]


def _ncaa_rows(df: pl.DataFrame) -> list[dict[str, Any]]:
    def sec(clock: str) -> float:
        m, s = clock.split(":")
        return int(m) * 60 + float(s)

    return [
        {**r, "_poss": r["poss_num"], "_team": r["event_team"], "_sec": sec(r["clock"]), "_period": r["period"]}
        for r in df.iter_rows(named=True)
    ]


def _action(r: dict[str, Any]) -> bool:
    return bool(r["is_field_goal"] or r["is_free_throw"] or r["is_turnover"])


ALL = [*(pytest.param(p, id=p.name) for p in FINALS), *(pytest.param(n, id=n) for n in NCAA)]


def _load(case: Path | str) -> tuple[str, pl.DataFrame, list[dict[str, Any]]]:
    if isinstance(case, Path):
        final, df = _final(case)
        return json.dumps(final), df, _espn_rows(df)
    html, df = _ncaa(case, *NCAA[case])
    return html, df, _ncaa_rows(df)


@pytest.mark.parametrize("case", ALL)
def test_columns_and_period_starts(case: Path | str) -> None:
    _, df, rows = _load(case)
    schema = ESPN_CONTEXT_SCHEMA if isinstance(case, Path) else NCAA_CONTEXT_SCHEMA
    assert df.columns[-len(schema) :] == list(schema) and dict(df.select(list(schema)).schema) == schema
    for c in ("is_putback", "is_clutch"):
        assert df[c].null_count() == 0, c
    # every period opens exactly one possession as period_start
    firsts = {}
    for r in rows:
        if r["_poss"] is not None and r["_poss"] not in firsts:
            firsts[r["_poss"]] = r
    starts = [r["_period"] for r in firsts.values() if r["possession_start_type"] == "period_start"]
    assert sorted(starts) == sorted({r["_period"] for r in firsts.values()})


@pytest.mark.parametrize(
    ("case", "poss", "want"),
    [
        # a player's defensive board on the old possession wins the miss; the new one opens on a dead-ball team row
        ("qualifiers/pbp_6607173", 33, "after_def_rebound"),
        # the dead-ball team rebound of free throw 1 of 2 is logged after 2 of 2, whose miss a player rebounds
        (FINALS_DIR / "wnba_final_400421428.json.gz", 66, "after_def_rebound"),
        # a defensive team rebound (the ball out off the shooter): an inbound
        (FINALS_DIR / "nba_final_400578320.json.gz", 41, "after_other_dead_ball"),
    ],
    ids=["ncaa-player-board-first", "wnba-ft-deadball-out-of-order", "espn-team-rebound"],
)
def test_team_rebound_starts_by_hand(case: Path | str, poss: int, want: str) -> None:
    _, _, rows = _load(case)
    assert next(r for r in rows if r["_poss"] == poss)["possession_start_type"] == want


_MISS = {"is_field_goal": True, "is_missed_shot": True}
_FT_MISS = {"is_free_throw": True, "ft_kind": "regular"}
_PLAYER_REB = {"is_rebound": True}
_TEAM_REB = {"is_rebound": True, "is_team_play": True}
_DEADBALL_REB = {"is_rebound": True, "is_team_play": True, "is_deadball_rebound": True}


@pytest.mark.parametrize(
    ("old", "new", "want"),
    [
        ([_MISS, _TEAM_REB], [], "after_other_dead_ball"),
        ([_MISS], [_TEAM_REB], "after_other_dead_ball"),
        ([_MISS, _PLAYER_REB, _TEAM_REB], [], "after_def_rebound"),
        ([_FT_MISS, _FT_MISS, _PLAYER_REB, _DEADBALL_REB], [], "after_def_rebound"),
        ([_FT_MISS, _FT_MISS, _PLAYER_REB], [_DEADBALL_REB], "after_def_rebound"),
    ],
    ids=["team-old", "team-new", "player-then-team-old", "ft-deadball-old", "ft-deadball-new"],
)
def test_a_team_rebound_after_a_players_board_does_not_win_the_miss(
    old: list[dict[str, object]], new: list[dict[str, object]], want: str
) -> None:
    # rows after a jump ball: the old possession's, then the new one's, which closes on a made field goal
    out = _new_possession([(0, {"is_jump_ball": True}), *((0, r) for r in old), *((1, r) for r in new)])
    assert out["possession_start_type"].to_list() == [want]


def _new_possession(rows: list[tuple[int, dict[str, object]]]) -> pl.DataFrame:
    """``_starts`` of possession 1, the rows given (possession, flags) then possession 1's made field goal.

    Row i is at 600 - i seconds unless its flags set ``_sec``.
    """
    rows = [*rows, (1, {"is_field_goal": True, "is_made_shot": True})]
    flags = ("is_rebound", "is_team_play", "is_timeout", "is_field_goal", "is_made_shot", "is_missed_shot")
    flags += ("_shoot_by_other", "_bonus_by_other", "is_free_throw", "_made_ft", "is_live_ball_turnover")
    flags += ("is_turnover", "is_jump_ball", "is_deadball_rebound")
    base = {"game_id": "g", "_period": 1, "_period_len": 720.0, "timeout_type": None, "ft_kind": None}
    ev = pl.DataFrame(
        [
            {**base, **dict.fromkeys(flags, False), "_sec": 600.0 - i, **r, "_poss": poss, "_ord": i}
            for i, (poss, r) in enumerate(rows)
        ]
    )
    return _starts(ev).filter(pl.col("_poss") == 1)


_JUMP = {"is_jump_ball": True}
_TIE_UP = {"is_jump_ball": True, "_sec": 598.0}  # at the team rebound's clock (row 2)
_MAKE = {"is_field_goal": True, "is_made_shot": True}
_TIMEOUT = {"is_timeout": True, "timeout_type": "full"}


@pytest.mark.parametrize(
    ("rows", "want", "start_sec", "to_base"),
    [
        # a tie-up on the rebound: the team rebound closes the old possession and records the held ball, at its clock
        ([(0, _JUMP), (0, _MISS), (0, _TEAM_REB), (1, _TIE_UP)], "after_jump_ball", 598.0, 0),
        # a held ball 20 s after the team rebound's inbound is no hand-over: the dead-ball start stands
        (
            [(0, _JUMP), (0, _MISS), (0, _TEAM_REB), (1, {"is_jump_ball": True, "_sec": 578.0})],
            "after_other_dead_ball",
            599.0,
            0,
        ),
        # no hand-over since the old possession began (its first row is the period's): the held ball is it
        ([(0, {}), (1, _JUMP)], "after_jump_ball", 599.0, 0),
        # a timeout before the held ball is no timeout after the hand-over
        (
            [(0, _JUMP), (0, _MISS), (0, _TEAM_REB), (0, {**_TIMEOUT, "_sec": 598.0}), (1, _TIE_UP)],
            "after_jump_ball",
            598.0,
            1,
        ),
        # a held ball after a player's board or a make stays in the possession that began
        ([(0, _JUMP), (0, _MISS), (0, _PLAYER_REB), (1, _JUMP)], "after_def_rebound", 599.0, 0),
        ([(0, _JUMP), (0, _MAKE), (1, _JUMP)], "after_made_fg", 599.0, 0),
    ],
    ids=["tie-up", "held-ball-later", "held-ball-no-hand-over", "timeout-before-held-ball", "board", "make"],
)
def test_a_held_ball_opening_a_possession_is_its_hand_over(
    rows: list[tuple[int, dict[str, object]]], want: str, start_sec: float, to_base: int
) -> None:
    out = _new_possession(rows)
    assert out["possession_start_type"].to_list() == [want]
    assert out["_start_sec"].to_list() == [start_sec]
    assert out["_to_base"].to_list() == [to_base]


@pytest.mark.parametrize("case", ALL)
def test_free_throw_trips(case: Path | str) -> None:
    text, df, rows = _load(case)
    ft = df.filter(pl.col("ft_trip_id").is_not_null())
    trips = ft.group_by("ft_trip_id").agg(
        pl.len().alias("n"), pl.col("ft_attempts").max().alias("m"), pl.col("ft_number")
    )
    numbered = trips.filter(pl.col("m").is_not_null())
    # every numbered trip is whole (the fixtures hold no missed one-and-one front end), and holds one "1 of m". A
    # lane violation by the shooting team takes its last free throw away: only that one may be missing
    for r in numbered.filter(pl.col("n") != pl.col("m")).iter_rows(named=True):
        last = max(i for i, p in enumerate(rows) if p["ft_trip_id"] == r["ft_trip_id"])
        lost = [
            p
            for p in rows[last + 1 :]
            if p["is_turnover"] and p["_team"] == rows[last]["_team"] and p["_sec"] == rows[last]["_sec"]
        ]
        assert r["n"] == r["m"] - 1 and sorted(r["ft_number"]) == list(range(1, r["m"]))
        assert [p["turnover_type_std"] for p in lost] == ["lane_violation"]
    # stats.ncaa.org: the page's "freethrow 1of2" tokens; ESPN: each play's own text ("makes free throw
    # flagrant 1 of 2"), not its type
    plays = text if isinstance(case, str) else "\n".join(df["text"].drop_nulls())
    first_of = r"freethrow 1of\d" if isinstance(case, str) else r"(?i)free throw (?:\w+ )?1 of \d"
    assert numbered.height == len(re.findall(first_of, plays))
    assert ft["ft_trip_id"].min() == 1 and ft["ft_trip_id"].max() == trips.height


@pytest.mark.parametrize("case", ALL)
def test_and_ones_pair_with_their_trip(case: Path | str) -> None:
    _, _, rows = _load(case)
    makes = [i for i, r in enumerate(rows) if r["is_and_one"]]
    trips = {r["ft_trip_id"] for r in rows if r["ft_trip_kind"] == "and_one"}
    assert len(makes) == len(trips)
    if isinstance(case, Path) and case.name.startswith("nba"):
        assert makes  # every NBA final holds and-ones; a rule that finds none must fail here
    for i in makes:  # the shooter's team's lone free throw: the next one within the trip gap, or one listed
        # just before the make at its clock (a source can write the and-one's free throw first)
        nxt = next((r for r in rows[i + 1 :] if r["is_free_throw"]), None)
        prv = next((r for r in reversed(rows[:i]) if r["is_free_throw"]), None)
        after = (
            nxt is not None
            and nxt["_team"] == rows[i]["_team"]
            and nxt["ft_attempts"] == 1
            and nxt["ft_trip_kind"] == "and_one"
            and rows[i]["_sec"] - nxt["_sec"] <= 5
        )
        before = (
            prv is not None
            and prv["_team"] == rows[i]["_team"]
            and prv["ft_attempts"] == 1
            and prv["ft_trip_kind"] == "and_one"
            and prv["_sec"] == rows[i]["_sec"]
        )
        assert after or before


def _code(r: dict[str, Any], trip_fouls: set[tuple[Any, float, Any]]) -> str | None:
    """The hand-over a row makes, read row by row: a make, a miss, a turnover or a jump ball.

    A technical or flagrant free throw keeps the ball, unless another team's shooting or classed non-shooting
    foul shares its clock (stats.ncaa.org labels by clock, so it may be that trip's).
    """
    made_ft = r["scoring_play"] if "scoring_play" in r else r["event_result"] == "made"
    kept = r["ft_kind"] in ("technical", "flagrant") and not any(
        (r["_period"], r["_sec"]) == (p, sec) and team != r["_team"] for p, sec, team in trip_fouls
    )
    ft = r["is_free_throw"] and not kept
    if r["is_field_goal"] and r["is_made_shot"]:
        return "after_made_fg"
    if ft and made_ft:
        return "after_made_ft"
    if r["is_live_ball_turnover"]:
        return "after_live_ball_turnover"
    if r["is_turnover"]:
        return "after_dead_ball_turnover"
    if r["is_jump_ball"]:
        return "after_jump_ball"
    if (r["is_field_goal"] and r["is_missed_shot"]) or ft:
        return "after_def_rebound"
    return None


@pytest.mark.parametrize("case", ALL)
def test_starts_clock_and_ato(case: Path | str) -> None:
    from sportsdataverse._basketball_possession_context import _NON_SHOOTING

    _, _, rows = _load(case)
    trip_fouls = {
        (r["_period"], r["_sec"], r["_team"])
        for r in rows
        if r["is_foul"] and (r["is_shooting_foul"] or r["foul_class"] in _NON_SHOOTING)
    }
    starts: dict[Any, int] = {}
    for k, r in enumerate(rows):
        if r["_poss"] is not None:
            starts.setdefault(r["_poss"], k)
    prev_start = None
    for poss, s0 in starts.items():
        first = rows[s0]
        if first["possession_start_type"] == "period_start" or prev_start is None:
            prev_start = s0
            continue
        # the last hand-over since the previous possession began, in this period
        h = max(
            (k for k in range(prev_start, s0) if rows[k]["_period"] == first["_period"] and _code(rows[k], trip_fouls)),
            default=None,
        )
        code = _code(rows[h], trip_fouls) if h is not None else None
        want = code or ("after_def_rebound" if first["is_rebound"] else "after_other_dead_ball")
        # the clock runs from the hand-over, or from a first-row rebound that won a miss
        won_miss = bool(first["is_rebound"]) and code in (None, "after_def_rebound")
        # a miss won by a team alone (out of bounds, an inbound): only team rebounds between the miss and this row
        window = range(h + 1, s0 + 1) if code == "after_def_rebound" else ([s0] if won_miss else [])
        rebs = [rows[k] for k in window if rows[k]["is_rebound"]]
        if rebs and all(x["is_team_play"] for x in rebs):
            want = "after_other_dead_ball"
        # a held ball opening the possession is its hand-over when the start would otherwise be a dead ball
        # (after a team rebound only at its clock: a tie-up on the rebound)
        tie_up = h is None or any(x["is_team_play"] and x["_sec"] == first["_sec"] for x in rebs)
        jump = bool(first["is_jump_ball"]) and want == "after_other_dead_ball" and tie_up
        if jump:
            want = "after_jump_ball"
        assert first["possession_start_type"] == want, (poss, first.get("text") or first.get("event_description"))
        start = first["_sec"] if won_miss or jump or h is None else rows[h]["_sec"]
        assert first["seconds_into_possession"] == max(start - first["_sec"], 0.0)
        # ATO: a team timeout after that point and before the possession's first action
        base = s0 if won_miss else (s0 - 1 if jump or h is None else h)
        j = next((k for k in range(s0, len(rows)) if rows[k]["_poss"] == poss and _action(rows[k])), None)
        end = j if j is not None else max(k for k in range(s0, len(rows)) if rows[k]["_poss"] == poss) + 1
        team_to = any(x["is_timeout"] and x["timeout_type"] != "official" for x in rows[base + 1 : end])
        assert first["is_ato"] == team_to, (poss, first.get("text") or first.get("event_description"))
        prev_start = s0


@pytest.mark.parametrize("case", ALL)
def test_putback_and_clutch(case: Path | str) -> None:
    _, _, rows = _load(case)
    reg = 2 if max(r["_sec"] for r in rows if r["_period"] == 1) > 900 else 4
    last: dict[str, Any] | None = None  # the last live offensive rebound, attempt or dead ball
    home = "home_score"
    margin = 0
    for i, r in enumerate(rows):
        if r["is_field_goal"]:
            want = (
                last is not None
                and last["kind"] == "oreb"
                and last["team"] == r["_team"]
                and last["poss"] == r["_poss"]
                and last["sec"] - r["_sec"] <= 3.0  # the documented putback window
                and not r["is_assisted"]
            )
            assert r["is_putback"] == want
        live_oreb = r["is_offensive_rebound"] and not r["is_deadball_rebound"] and not r["is_team_play"]
        # any other rebound, a free throw, a timeout, a held ball or a foul (but the next shot's own) kills the ball: an
        # inbound comes before the next shot
        next_shot = next((x["_sec"] for x in rows[i + 1 :] if x["is_field_goal"]), None)
        foul = r["is_foul"] and r["_sec"] != next_shot
        dead = any(r[c] for c in ("is_rebound", "is_free_throw", "is_timeout", "is_jump_ball")) or foul
        if live_oreb or r["is_field_goal"] or dead:
            last = {
                "kind": "oreb" if live_oreb else "other",
                "team": r["_team"],
                "poss": r["_poss"],
                "sec": r["_sec"],
            }
        assert r["is_clutch"] == (r["_period"] >= reg and r["_sec"] <= 300 and abs(margin) <= 5)
        if r[home] is not None and r["away_score"] is not None:
            margin = r[home] - r["away_score"]


def test_hand_checked_rows() -> None:
    _, df = _final(FX / "espn" / "basketball_pbp" / "final" / "nba_final_400578320.json.gz")
    # 9:21 Q2: Kidd-Gilchrist's 1 of 2 and 2 of 2, with Kemba Walker's technical keyed between them
    at = df.filter(pl.col("clock_display_value") == "9:21").filter(pl.col("is_free_throw"))
    shooting = at.filter(pl.col("text").str.contains("Kidd-Gilchrist"))
    tech = at.filter(pl.col("text").str.contains("technical"))
    assert (
        shooting.height == 2
        and shooting["ft_trip_id"].n_unique() == 1
        and set(shooting["ft_trip_kind"]) == {"shooting"}
    )
    assert tech["ft_trip_kind"].to_list() == ["technical"] and tech["ft_trip_id"][0] != shooting["ft_trip_id"][0]
    # two shots with no time left: a 57-footer is a heave, a 10-footer is not
    buzzer = df.filter((pl.col("clock_display_value") == "0:0.0") & pl.col("is_field_goal"))
    assert dict(zip(buzzer["shot_distance"], buzzer["is_end_period_heave"])) == {10.0: False, 57.0: True}


def test_mixed_case_and_v1_pages() -> None:
    # the mixed-case 2009-10 page now splits into events, so it carries context; the V1 text names no "n of m"
    _, mixed = _ncaa("qualifiers/pbp_1107641")
    assert mixed["possession_start_type"].null_count() == 0  # every row, as on the V1 page below
    _, v1 = _ncaa("qualifiers/pbp_514736")
    assert v1["possession_start_type"].null_count() < v1.height
    fouled = v1.filter(pl.col("is_and_one").is_null())
    assert fouled.height and fouled["is_field_goal"].all()


def test_game_boundary_empty_and_second_call() -> None:
    # two leagues whose clock tells pro from college (a 10-minute-quarters game needs ``pro=``)
    _, a = _final(FINALS[0])
    _, b = _final(next(p for p in FINALS if p.name.startswith("nba")))
    both = pl.concat([a, b], how="diagonal_relaxed")
    again = espn_possession_context(both)
    for gid, frame in ((a["game_id"][0], a), (b["game_id"][0], b)):
        got = again.filter(pl.col("game_id") == gid).select(list(ESPN_CONTEXT_SCHEMA))
        assert got.equals(frame.select(list(ESPN_CONTEXT_SCHEMA)))  # each game reads as alone
    assert espn_possession_context(a).equals(a)  # a second call replaces the columns
    empty = espn_possession_context(a.clear())
    assert empty.height == 0 and dict(empty.select(list(ESPN_CONTEXT_SCHEMA)).schema) == ESPN_CONTEXT_SCHEMA
    with pytest.raises(ValueError, match="_poss"):
        possession_context(a.with_row_index("_ord"))
    with pytest.raises(ValueError, match="unique"):  # per-game row numbers would cross games in the joins
        possession_context(
            a.with_columns(
                pl.lit(0).alias("_ord"),
                pl.col("period_number").alias("_period"),
                pl.lit(0.0).alias("_sec"),
                pl.col("team_id").alias("_team"),
                pl.col("possession_number").alias("_poss"),
                pl.col("offense_team_id").alias("_offense"),
                pl.col("home_score").alias("_home_score"),
                pl.col("away_score").alias("_away_score"),
            )
        )


def test_a_late_lone_free_throw_is_no_and_one() -> None:
    # a real and-one, its free throw moved 20 s later on the clock (past the trip gap): the make is no and-one
    _, df = _ncaa("qualifiers/pbp_6388769", *NCAA["qualifiers/pbp_6388769"])
    rows = df.with_row_index("r")
    make = rows.filter(pl.col("is_and_one")).row(0, named=True)
    ft = rows.filter((pl.col("r") > make["r"]) & pl.col("is_free_throw")).row(0, named=True)
    assert ft["ft_trip_kind"] == "and_one"
    m, sec = divmod(int(ft["clock"][:2]) * 60 + int(ft["clock"][3:5]) - 20, 60)
    moved = rows.with_columns(
        pl.when(pl.col("r") == ft["r"]).then(pl.lit(f"{m:02d}:{sec:02d}")).otherwise(pl.col("clock")).alias("clock")
    ).drop("r")
    out = ncaa_possession_context(moved)
    assert out["is_and_one"][make["r"]] is False and out["ft_trip_kind"][ft["r"]] != "and_one"


def test_an_and_one_free_throw_listed_before_its_make() -> None:
    # a real and-one, its free throw listed just before the make at the make's clock (0.4-0.7% of a season's
    # and-ones are written this way): still an and-one, its trip still and_one
    _, df = _ncaa("qualifiers/pbp_6388769", *NCAA["qualifiers/pbp_6388769"])
    rows = df.with_row_index("r")
    make = rows.filter(pl.col("is_and_one")).row(0, named=True)
    ft = rows.filter((pl.col("r") > make["r"]) & pl.col("is_free_throw")).row(0, named=True)
    order = [r for r in range(rows.height) if r != ft["r"]]
    order.insert(order.index(make["r"]), ft["r"])
    moved = (
        rows.with_columns(
            pl.when(pl.col("r") == ft["r"]).then(pl.lit(make["clock"])).otherwise(pl.col("clock")).alias("clock")
        )
        .join(pl.DataFrame({"r": order, "_new": range(len(order))}, schema={"r": pl.UInt32, "_new": pl.Int64}), on="r")
        .sort("_new")
    )
    out = ncaa_possession_context(moved.drop("r", "_new")).with_columns(moved["r"])
    assert out.filter(pl.col("r") == make["r"])["is_and_one"].item() is True
    assert out.filter(pl.col("r") == ft["r"])["ft_trip_kind"].item() == "and_one"


def test_a_putback_after_a_missed_and_one_free_throw_takes_none_of_it() -> None:
    # the reviewer's case: a real and-one, its free throw missed, an offensive rebound and a made putback all at
    # the make's clock; the putback sees the same foul and free throw but is not a second and-one
    _, df = _ncaa("qualifiers/pbp_6388769", *NCAA["qualifiers/pbp_6388769"])
    rows = df.with_row_index("r").with_columns(pl.col("r").cast(pl.Int64))
    make = rows.filter(pl.col("is_and_one")).row(0, named=True)
    ft = rows.filter((pl.col("r") > make["r"]) & pl.col("is_free_throw")).row(0, named=True)
    at = {c: pl.lit(make[c], dtype=rows.schema[c]) for c in ("period", "clock")}
    reb = rows.filter(pl.col("is_rebound") & (pl.col("event_team") == make["event_team"])).head(1)
    extra = pl.concat([reb.with_columns(**at), rows.filter(pl.col("r") == make["r"])])
    extra = extra.with_columns(pl.Series("r", [-1, -2], pl.Int64))
    rows = rows.with_columns(
        pl.when(pl.col("r") == ft["r"]).then(pl.lit("missed")).otherwise(pl.col("event_result")).alias("event_result")
    )
    cut = rows["r"].to_list().index(ft["r"]) + 1
    edited = pl.concat([rows.head(cut), extra, rows.slice(cut)])
    out = ncaa_possession_context(edited.drop("r")).with_columns(edited["r"])
    assert out.filter(pl.col("r") == make["r"])["is_and_one"].item() is True
    assert out.filter(pl.col("r") == -2)["is_and_one"].item() is False


def test_a_second_make_at_the_clock_takes_no_claimed_free_throw() -> None:
    # a real and-one whose make is duplicated after its made free throw (a feed's repeated row): the copy sees
    # the same foul and the free throw just before it, but the free throw is the first make's
    _, df = _ncaa("qualifiers/pbp_6388769", *NCAA["qualifiers/pbp_6388769"])
    rows = df.with_row_index("r").with_columns(pl.col("r").cast(pl.Int64))
    make = rows.filter(pl.col("is_and_one")).row(0, named=True)
    ft = rows.filter((pl.col("r") > make["r"]) & pl.col("is_free_throw")).row(0, named=True)
    copy = rows.filter(pl.col("r") == make["r"]).with_columns(r=pl.lit(-1, pl.Int64))
    cut = rows["r"].to_list().index(ft["r"]) + 1
    edited = pl.concat([rows.head(cut), copy, rows.slice(cut)])
    out = ncaa_possession_context(edited.drop("r")).with_columns(edited["r"])
    assert out.filter(pl.col("r") == make["r"])["is_and_one"].item() is True
    assert out.filter(pl.col("r") == -1)["is_and_one"].item() is False


def test_a_technical_free_throw_hands_nothing_over() -> None:
    # a real and-one whose made free throw ends the possession; read as a technical (its foul too), the ball
    # stays, so the next possession starts after the made field goal
    _, df = _ncaa("descriptors/pbp_6616256", *NCAA["descriptors/pbp_6616256"])
    rows = df.with_row_index("r")
    nxt = rows.filter(pl.col("poss_num") != pl.col("poss_num").shift(1)).filter(
        pl.col("possession_start_type") == "after_made_ft"
    )
    ft = next(
        f
        for f in rows.filter(pl.col("ft_trip_kind") == "and_one").iter_rows(named=True)
        if f["event_result"] == "made"
        and nxt.filter(pl.col("r") > f["r"])["r"].min() is not None
        and rows.filter((pl.col("r") > f["r"]) & (pl.col("r") < nxt.filter(pl.col("r") > f["r"])["r"].min()))
        .filter(pl.col("is_free_throw") | pl.col("is_field_goal") | pl.col("is_turnover"))
        .height
        == 0
    )
    start = nxt.filter(pl.col("r") > ft["r"])["r"].min()
    at_clock = (pl.col("period") == ft["period"]) & (pl.col("clock") == ft["clock"]) & pl.col("is_foul")
    tech = rows.with_columns(
        pl.when(pl.col("r") == ft["r"]).then(pl.lit("technical")).otherwise(pl.col("ft_kind")).alias("ft_kind"),
        # the foul at its clock becomes a technical too, so no shooting trip shares the clock
        pl.when(at_clock).then(False).otherwise(pl.col("is_shooting_foul")).alias("is_shooting_foul"),
        pl.when(at_clock).then(None).otherwise(pl.col("foul_class")).alias("foul_class"),
    ).drop("r")
    assert ncaa_possession_context(tech)["possession_start_type"][start] == "after_made_fg"


def test_an_and_one_then_a_quick_two_shot_trip() -> None:
    # a real and-one 1 of 1 (14:38) and the same team's next trip, a 1 of 2 and 2 of 2 (9:37), moved onto the
    # and-one's clock: one run of three free throws must still read as two trips, 1 + 2
    _, df = _ncaa("descriptors/pbp_6616256", *NCAA["descriptors/pbp_6616256"])
    rows = df.with_row_index("r")
    one = rows.row(48, named=True)
    two = rows.filter((pl.col("r") >= 110) & pl.col("is_free_throw")).head(2)
    assert one["ft_trip_kind"] == "and_one" and two["ft_number"].to_list() == [1, 2]
    assert two["ft_attempts"].to_list() == [2, 2] and set(two["event_team"]) == {one["event_team"]}
    moved = rows.with_columns(
        pl.when(pl.col("r").is_in(two["r"].implode()))
        .then(pl.lit(one["clock"]))
        .otherwise(pl.col("clock"))
        .alias("clock")
    ).drop("r")
    trip = ncaa_possession_context(moved)["ft_trip_id"]
    ids = [trip[48], *(trip[i] for i in two["r"])]
    assert ids[0] != ids[1] and ids[1] == ids[2]


@pytest.mark.parametrize(
    ("first", "second", "moved"),
    [
        pytest.param((185, 188), (200, 199), None, id="same-team-31s-later"),
        pytest.param((256, 257), (280, 281), "18:22", id="other-team-same-clock"),
    ],
)
def test_a_new_run_starts_after_a_trip_missing_its_second_shot(
    first: tuple[int, int], second: tuple[int, int], moved: str | None
) -> None:
    # two real 1 of 2 / 2 of 2 trips (rows in shot order; the page lists 200 before 199); the first loses its
    # 2 of 2 (a source dropping a row). Its 1 of 2 stands alone, and the next trip (31 s later by the same
    # team, or moved onto the same clock for the other team) stays whole
    _, df = _ncaa("qualifiers/pbp_6388769", *NCAA["qualifiers/pbp_6388769"])
    rows = df.with_row_index("r")
    assert rows["ft_trip_id"][first[0]] == rows["ft_trip_id"][first[1]] != rows["ft_trip_id"][second[0]]
    assert rows["ft_number"].gather([*first, *second]).to_list() == [1, 2, 1, 2]
    edited = rows.filter(pl.col("r") != first[1])
    if moved:
        at = pl.col("r").is_in(list(second))
        edited = edited.with_columns(pl.when(at).then(pl.lit(moved)).otherwise(pl.col("clock")).alias("clock"))
    trip = dict(zip(*ncaa_possession_context(edited).select("r", "ft_trip_id")))
    assert trip[second[0]] == trip[second[1]] != trip[first[0]]
    assert sum(t == trip[first[0]] for t in trip.values()) == 1


def test_the_other_teams_lone_free_throw_is_no_and_one() -> None:
    # a real and-one, its free throw handed to the other team: the make has no and-one
    _, df = _ncaa("qualifiers/pbp_6388769", *NCAA["qualifiers/pbp_6388769"])
    rows = df.with_row_index("r")
    make = rows.filter(pl.col("is_and_one")).row(0, named=True)
    ft = rows.filter((pl.col("r") > make["r"]) & pl.col("is_free_throw")).row(0, named=True)
    other = next(t for t in rows["event_team"].drop_nulls().unique() if t != make["event_team"])
    swapped = rows.with_columns(
        pl.when(pl.col("r") == ft["r"]).then(pl.lit(other)).otherwise(pl.col("event_team")).alias("event_team")
    )
    assert ncaa_possession_context(swapped)["is_and_one"][make["r"]] is False


def test_a_long_shot_before_the_last_seconds_is_no_heave() -> None:
    # the hand-checked 57-footer at 0:00, moved to 10 s left: no longer an end-of-period heave
    from sportsdataverse.nba.nba_game_page import _CLOCK_COLUMNS

    _, df = _final(FX / "espn" / "basketball_pbp" / "final" / "nba_final_400578320.json.gz")
    rows = df.with_row_index("r")
    heave = rows.filter(pl.col("is_end_period_heave") & (pl.col("shot_distance") == 57.0)).row(0, named=True)
    at = pl.col("r") == heave["r"]
    early = rows.with_columns(
        pl.when(at).then(pl.lit(10, dtype=rows.schema[c])).otherwise(pl.col(c)).alias(c)
        for c in _CLOCK_COLUMNS
        if c in rows.columns
    ).drop("r")
    assert espn_possession_context(early)["is_end_period_heave"][heave["r"]] is False
    # with no clock at all the shot cannot be placed: unknown, not a heave
    blind = rows.with_columns(
        pl.when(at).then(None).otherwise(pl.col(c)).alias(c) for c in _CLOCK_COLUMNS if c in rows.columns
    ).drop("r")
    assert espn_possession_context(blind)["is_end_period_heave"][heave["r"]] is None


def test_espn_possessions_are_the_second_chance_counts_on_a_repaired_game() -> None:
    # an order-repaired final (rows keep ESPN's game_play_number, order_index holds the repaired order): the
    # published possession and offense are second_chance_plays' own on that frame, in the repaired order
    from sportsdataverse.nba.nba_second_chance import second_chance_plays

    path = FX / "espn" / "basketball_pbp" / "final" / "wbb_final_401582323.json.gz"
    final = json.loads(gzip.decompress(path.read_bytes()))
    df = enrich_release_pbp(helper_wbb_play_by_play(final, order_repairs=True), final)
    order = df["order_index"].cast(pl.Int64)
    assert not order.equals(df["game_play_number"].cast(pl.Int64).rank("ordinal").cast(pl.Int64) - 1)
    sc = second_chance_plays(df.drop(list(ESPN_CONTEXT_SCHEMA)))
    for c in ("possession_number", "offense_team_id"):
        assert df[c].cast(pl.Int64).equals(sc[c].cast(pl.Int64)), c
    # and both number the possessions along the repaired order
    poss = sc.with_columns(order.alias("_o")).sort("_o")["possession_number"].drop_nulls()
    assert (poss.diff().drop_nulls() >= 0).all()


def test_a_half_starting_late_on_the_clock_is_still_20_minutes() -> None:
    # a real men's game with every first-half row before 18:45 dropped (a page starting late): the half is still
    # 20 minutes, so the first possession counts from 20:00, not from a 19:00 inferred from its first clock
    _, df = _ncaa("qualifiers/pbp_6388769", *NCAA["qualifiers/pbp_6388769"])
    late = df.filter((pl.col("period") != 1) | (pl.col("clock") <= "18:45"))
    assert late.filter(pl.col("period") == 1)["clock"].max() < "19:00"
    out = ncaa_possession_context(late).filter(pl.col("possession_start_type") == "period_start")
    first = out.filter(pl.col("period") == 1).row(0, named=True)
    m, sec = first["clock"].split(":")
    assert first["seconds_into_possession"] == 1200 - (int(m) * 60 + float(sec))


def test_an_and_one_reads_its_own_next_free_throw() -> None:
    # a real and-one whose free throw loses its "n of m" (as on a V1 page): unknown, not the next numbered one's
    _, df = _ncaa("qualifiers/pbp_6388769", *NCAA["qualifiers/pbp_6388769"])
    rows = df.with_row_index("r")
    make = rows.filter(pl.col("is_and_one")).row(0, named=True)
    ft = rows.filter((pl.col("r") > make["r"]) & pl.col("is_free_throw")).row(0, named=True)
    blank = rows.with_columns(
        pl.when(pl.col("r") == ft["r"]).then(None).otherwise(pl.col(c)).alias(c) for c in ("ft_attempts", "ft_number")
    )
    assert ncaa_possession_context(blank)["is_and_one"][make["r"]] is None


@pytest.mark.parametrize(
    ("change", "want"),
    [
        ({"is_deadball_rebound": True}, False),  # the ball knocked out off the defense
        ({"is_team_play": True}, False),
        ({"is_rebound": False, "is_offensive_rebound": False, "is_foul": True}, False),
        ({"is_rebound": False, "is_offensive_rebound": False, "is_foul": True, "at_the_shot": True}, True),
        ({"is_rebound": False, "is_offensive_rebound": False, "is_jump_ball": True}, False),
    ],
    ids=["deadball-rebound", "team-rebound", "foul", "foul-on-the-shot", "held-ball"],
)
def test_a_dead_ball_after_the_rebound_is_no_putback(change: dict[str, bool], want: bool) -> None:
    # a real putback with a dead ball keyed between its live offensive rebound and the shot: the shot follows an
    # inbound, so it is no putback. A foul at the shot's own clock is the foul on the shot
    _, df = _ncaa("qualifiers/pbp_6388769", *NCAA["qualifiers/pbp_6388769"])
    rows = df.with_row_index("r")
    shot = next(  # one later than its rebound, so the two clocks tell the fouls apart
        r
        for r in rows.filter(pl.col("is_putback")).iter_rows(named=True)
        if rows["is_offensive_rebound"][r["r"] - 1] and rows["clock"][r["r"] - 1] != r["clock"]
    )
    oreb = rows.filter((pl.col("r") < shot["r"]) & pl.col("is_offensive_rebound")).row(-1, named=True)
    dead = rows.filter(pl.col("r") == oreb["r"]).with_columns(
        pl.lit(shot["clock"] if "at_the_shot" in change else oreb["clock"]).alias("clock"),
        *(pl.lit(v).alias(c) for c, v in change.items() if c != "at_the_shot"),
    )
    edited = pl.concat([rows.filter(pl.col("r") <= oreb["r"]), dead, rows.filter(pl.col("r") > oreb["r"])])
    out = ncaa_possession_context(edited.drop("r"))
    assert out["is_putback"][shot["r"] + 1] is want and rows["is_putback"][shot["r"]] is True


def test_a_shooting_trip_at_a_technicals_clock_still_hands_over() -> None:
    # 6616256, 05:57 of the second half: a shooting foul and a coach technical at one clock, and stats.ncaa.org
    # labels all four free throws technical. The trip still ends the possession: 05:45 starts after_made_ft
    _, df = _ncaa("descriptors/pbp_6616256", *NCAA["descriptors/pbp_6616256"])
    fts = df.filter((pl.col("period") == 2) & (pl.col("clock") == "05:57") & pl.col("is_free_throw"))
    assert fts.height == 4 and set(fts["ft_kind"]) == {"technical"}
    row = df.row(445, named=True)
    assert (row["clock"], row["possession_start_type"], row["seconds_into_possession"]) == (
        "05:45",
        "after_made_ft",
        12.0,
    )


def test_espn_rows_without_a_game_id_and_without_a_clock() -> None:
    from sportsdataverse.nba.nba_game_page import _CLOCK_COLUMNS

    _, df = _final(FINALS[0])
    orphan = df.with_columns(
        pl.when(pl.int_range(pl.len()) == 5).then(None).otherwise(pl.col("game_id")).alias("game_id")
    )
    with pytest.warns(UserWarning, match="dropped"):  # second_chance_plays names the dropped row
        out = espn_possession_context(orphan)
    assert out.height == df.height and out.row(5, named=True)["possession_number"] is None
    with pytest.raises(ValueError, match="period clock"):
        espn_possession_context(df.drop([c for c in _CLOCK_COLUMNS if c in df.columns]))


def test_a_timeout_before_a_team_rebound_of_a_technical_is_an_ato() -> None:
    # 400579399, 3:33 a made field goal, 3:21 a defensive 3-seconds technical, its free throw missed and the
    # shooting team's rebound opening the next possession. A team timeout keyed before that rebound comes after the
    # hand-over (the make), so the possession is after a timeout
    _, df = _final(FX / "espn" / "basketball_pbp" / "final" / "nba_final_400579399.json.gz")
    rows = df.with_row_index("r")
    reb = rows.row(158, named=True)
    assert (reb["clock_display_value"], reb["type_text"], reb["possession_start_type"]) == (
        "3:21",
        "Offensive Rebound",
        "after_made_fg",
    )
    assert reb["seconds_into_possession"] == 12.0 and reb["is_ato"] is False
    clock = [c for c in df.columns if c in ("clock_display_value", "start_quarter_seconds_remaining", "period_number")]
    timeout = rows.filter(pl.col("is_timeout") & (pl.col("team_id") == reb["team_id"])).head(1)
    timeout = timeout.with_columns(pl.lit(reb[c], dtype=df.schema[c]).alias(c) for c in clock)
    edited = pl.concat([rows.head(158), timeout, rows.slice(158)]).drop("r")
    edited = edited.with_columns(
        (pl.int_range(pl.len()) + 1).cast(df.schema["game_play_number"]).alias("game_play_number")
    )
    out = espn_possession_context(edited).row(159, named=True)
    assert out["type_text"] == "Offensive Rebound" and out["possession_number"] == reb["possession_number"]
    assert out["is_ato"] is True


def test_an_and_one_before_a_technical_free_throw_is_no_and_one() -> None:
    # a real and-one whose free throw is read as a technical one (ESPN names no "n of m" on those): a known no
    _, df = _ncaa("qualifiers/pbp_6388769", *NCAA["qualifiers/pbp_6388769"])
    rows = df.with_row_index("r")
    make = rows.filter(pl.col("is_and_one")).row(0, named=True)
    ft = rows.filter((pl.col("r") > make["r"]) & pl.col("is_free_throw")).row(0, named=True)
    at = pl.col("r") == ft["r"]
    tech = rows.with_columns(
        pl.when(at).then(pl.lit("technical")).otherwise(pl.col("ft_kind")).alias("ft_kind"),
        *(pl.when(at).then(None).otherwise(pl.col(c)).alias(c) for c in ("ft_attempts", "ft_number")),
    )
    assert ncaa_possession_context(tech)["is_and_one"][make["r"]] is False


def test_a_side_that_scored_twice_running_did_not_start_on_its_own_basket() -> None:
    """College through 2007-08 lists no turnover: the one that handed the ball over is unseen, so no make gets it."""
    pbp = pl.read_parquet(FX / "second_chance" / "wbb_260402633_pbp.parquet")
    out = enrich_release_pbp(pbp, {})
    first = (
        out.filter(pl.col("possession_number").is_not_null())
        .unique("possession_number", keep="first")
        .sort("possession_number")
    )
    again = (pl.col("offense_team_id") == pl.col("offense_team_id").shift(1)) & (
        pl.col("period_number") == pl.col("period_number").shift(1)
    )
    runs = first.filter(again)
    assert runs.height == 8
    assert set(runs["possession_start_type"]) <= {"after_other_dead_ball", "after_def_rebound"}
    assert runs["seconds_into_possession"].max() == 0
    assert "after_made_fg" in set(first.filter(~again)["possession_start_type"])


@pytest.mark.parametrize(
    ("team", "want"),
    [(99, ("after_live_ball_turnover", 4.0, True)), (2633, ("after_other_dead_ball", 0.0, False))],
    ids=["by-the-side-with-the-ball-next", "by-the-other-side"],
)
def test_a_steal_listed_without_its_turnover_hands_the_ball_over(team: int, want: tuple[str, float, bool]) -> None:
    # 260402633 (no turnovers): Augustus scores at 12:36 and her team again at 12:07. A steal between, at 12:11, as
    # ESPN lists it in men's 2005-06 to 2008-09, is the turnover the feed leaves out, and starts a fast break
    pbp = pl.read_parquet(FX / "second_chance" / "wbb_260402633_pbp.parquet").sort("game_play_number")
    basket = (pl.col("period_number") == 1) & (pl.col("clock_display_value") == "12:07")
    at = pbp.with_row_index("r").filter(basket)["r"][0]
    clocks = [c for c in ("start_quarter_seconds_remaining", "start_half_seconds_remaining") if c in pbp.columns]
    steal = pbp.slice(at, 1).with_columns(
        pl.lit("Steal").cast(pbp.schema["type_text"]).alias("type_text"),
        pl.lit("Seimone Augustus Steal.").alias("text"),
        pl.lit(team).cast(pbp.schema["team_id"]).alias("team_id"),
        *(pl.lit(False).alias(c) for c in ("shooting_play", "scoring_play")),
        *(pl.col(c) + 4 for c in clocks),
        pl.lit("12:11").alias("clock_display_value"),
    )
    edited = pl.concat([pbp.head(at), steal, pbp.slice(at)]).with_columns(
        (pl.int_range(pl.len()) + 1).cast(pbp.schema["game_play_number"]).alias("game_play_number")
    )
    out = enrich_release_pbp(edited, {}).sort("game_play_number")
    assert out["is_steal"][at] is True and out["is_turnover"].sum() == 0
    row = out.row(at + 1, named=True)
    assert (row["possession_start_type"], row["seconds_into_possession"], row["is_transition"]) == want


def test_the_steal_flag_may_be_left_out_but_the_flags_the_rules_need_may_not() -> None:
    pbp = pl.read_parquet(FX / "second_chance" / "wbb_260402633_pbp.parquet")
    flagged = enrich_release_pbp(pbp, {})
    want = espn_possession_context(flagged)
    assert espn_possession_context(flagged.drop("is_steal")).equals(want.drop("is_steal"))
    with pytest.raises(ValueError, match="is_rebound"):
        espn_possession_context(flagged.drop("is_rebound"))
