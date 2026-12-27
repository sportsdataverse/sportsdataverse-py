"""``parse_ncaa_bb_game_pbp(order_repairs=True)``: the event-order policy's stats.ncaa.org rules.

Real pages only (``tests/fixtures/ncaa/order_repairs/README.md``).
"""

from __future__ import annotations

import warnings
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_game_pbp import PBP_SCHEMA, _is_bad_foul, parse_ncaa_bb_game_pbp
from sportsdataverse.mbb.mbb_ncaa_pbp_order import _ORDER_COLUMNS, _oreb_after_missed_last_ft, _running_score

FX = Path(__file__).resolve().parents[1] / "fixtures" / "ncaa" / "order_repairs"
RAW = [
    "period",
    "clock",
    "game_time",
    "game_seconds",
    "home_score",
    "away_score",
    "event_team",
    "event_description",
    "player_1",
    "player_2",
    "event_type",
    "event_result",
    "shot_value",
]


def _parse(contest: str, **kw: Any) -> pl.DataFrame:
    return parse_ncaa_bb_game_pbp((FX / f"pbp_{contest}.html").read_text(encoding="utf-8"), contest, **kw)


def _tick(df: pl.DataFrame, period: int, game_time: str) -> list[tuple]:
    return (
        df.filter((pl.col("period") == period) & (pl.col("game_time") == game_time))
        .select("player_1", "event_type", "event_result")
        .rows()
    )


def test_default_keeps_bigballr_order_and_columns() -> None:
    off = _parse("3953854")
    assert off.columns == list(PBP_SCHEMA)
    # bigballR's priority sorts the rebound ahead of the trip whose last FT it rebounds
    gillis = [r for r in _tick(off, 1, "19:03") if r[0] == "MASON.GILLIS"]
    assert gillis[1:4] == [
        ("MASON.GILLIS", "Offensive Rebound", None),
        ("MASON.GILLIS", "Free Throw", "made"),
        ("MASON.GILLIS", "Free Throw", "missed"),
    ]


def test_r3_moves_the_rebound_to_just_after_its_missed_last_ft() -> None:
    on = _parse("3953854", order_repairs=True)
    assert on.columns == [*PBP_SCHEMA, *_ORDER_COLUMNS]
    assert _tick(on, 1, "19:03")[-4:] == [
        ("MASON.GILLIS", "Free Throw", "made"),
        ("MASON.GILLIS", "Free Throw", "missed"),
        ("MASON.GILLIS", "Offensive Rebound", None),
        ("MASON.GILLIS", "Layup", "made"),
    ]
    moved = on.filter(pl.col("order_repair").is_not_null())
    assert moved["order_repair"].unique().to_list() == ["oreb_after_missed_last_ft"]
    assert moved.select("game_time", "player_1").rows() == [
        ("12:13", "ZACH.EDEY"),
        ("19:03", "MASON.GILLIS"),
        ("37:27", "BRIAN.WADDELL"),
    ]
    # every moved rebound now directly follows a missed FT of its own team
    nxt = on.with_columns(pl.col("event_type", "event_result", "event_team").shift(1).name.suffix("_prev"))
    prev = nxt.filter(pl.col("order_repair").is_not_null())
    assert prev["event_type_prev"].to_list() == ["Free Throw"] * 3
    assert prev["event_result_prev"].to_list() == ["missed"] * 3
    assert (prev["event_team_prev"] == prev["event_team"]).all()


def test_repair_moves_rows_only_inside_their_tick() -> None:
    off, on = _parse("3953854"), _parse("3953854", order_repairs=True)
    assert sorted(map(str, off.select(RAW).rows())) == sorted(map(str, on.select(RAW).rows()))
    # file order stays clock order, and game_play_number is 1..n in it
    assert on["game_play_number"].to_list() == list(range(1, on.height + 1))
    key = on.select(pl.col("period") * 100_000 + pl.col("game_seconds")).to_series()
    assert (key.diff().drop_nulls() >= 0).all()


def test_r3_is_idempotent() -> None:
    rows = _parse("3953854", order_repairs=True).to_dicts()
    before = [r["event_description"] for r in rows]
    _oreb_after_missed_last_ft(rows, _is_bad_foul)
    assert [r["event_description"] for r in rows] == before


def test_missing_score_rows_sort_on_the_carried_score() -> None:
    # MBB 180935 posts a score on scoring rows only. bigballR sorts the scoreless rows
    # last in their second, so a foul lands after the free throws it awarded.
    off, on = _parse("180935"), _parse("180935", order_repairs=True)
    assert off["home_score"].null_count() == on["home_score"].null_count() == 321  # content untouched

    def fouls_after_their_fts(df: pl.DataFrame) -> int:
        rows = df.to_dicts()
        return sum(
            1
            for i, r in enumerate(rows)
            if r["event_type"] == "Commits Foul"
            and any(
                p["event_type"] == "Free Throw" and (p["period"], p["game_seconds"]) == (r["period"], r["game_seconds"])
                for p in rows[max(0, i - 6) : i]
            )
        )

    assert fouls_after_their_fts(off) == 15
    assert fouls_after_their_fts(on) == 9
    assert on["order_repair"].null_count() == on.height  # pre-2019 pages carry no "NofM" label


def test_scoreless_assist_still_merges_onto_its_basket() -> None:
    # 180935 lists a scoreless assist ahead of its made shot (clock 15:45, KING -> HESS). The carried
    # score alone would sort it ahead of the shot and merge it onto the previous row.
    off, on = _parse("180935"), _parse("180935", order_repairs=True)
    assisted = on.filter(pl.col("player_2").is_not_null())
    assert assisted.height == off.filter(pl.col("player_2").is_not_null()).height == 31
    assert assisted["event_result"].to_list() == ["made"] * 31
    assert set(assisted["event_type"]) <= {"Two Point Jumper", "Three Point Jumper", "Layup", "Dunk", "Tip In", "Hook"}
    king = on.filter(pl.col("player_2") == "TEVIN.KING").select("game_time", "player_1", "event_type").rows()
    assert ("04:15", "AJ.HESS", "Three Point Jumper") in king


#: Every stats.ncaa.org page in the fixtures, with the rows R3 moves on it. Pins the "no rebound
#: after the FT" check (1613299 and the V1 page would gain a move) and the same-score check (6416178).
_R3_MOVES = {
    "order_repairs/pbp_3953854.html": [
        (1, "12:13", "ZACH.EDEY"),
        (1, "19:03", "MASON.GILLIS"),
        (2, "37:27", "BRIAN.WADDELL"),
    ],
    "order_repairs/pbp_6640714.html": [(1, "04:23", "ETHAN.BROWN"), (2, "31:45", "TEAM")],
    "bigballr/html/pbp_5733807.html": [(3, "40:30", "HANNAH.HIDALGO")],
}
_NCAA_PAGES = sorted(str(p.relative_to(FX.parent)).replace("\\", "/") for p in FX.parent.rglob("*.html"))


@pytest.mark.parametrize("page", _NCAA_PAGES)
def test_r3_moves_exactly_the_known_rows_on_every_fixture_page(page: str) -> None:
    with warnings.catch_warnings():
        # Older layouts warn UnsupportedPageFormatWarning; tests/mbb/test_mbb_ncaa_game_pbp.py asserts it.
        warnings.simplefilter("ignore")
        df = parse_ncaa_bb_game_pbp(
            (FX.parent / page).read_text(encoding="utf-8", errors="replace"), "0", order_repairs=True
        )
    moved = df.filter(pl.col("order_repair").is_not_null()).select("period", "game_time", "player_1").rows()
    assert moved == _R3_MOVES.get(page, [])


def _gillis_tick() -> list[dict]:
    """The 1st-half 19:03 tick of 3953854 in bigballR's order: Gillis's rebound before his FT trip."""
    rows = _parse("3953854").filter((pl.col("period") == 1) & (pl.col("game_time") == "19:03")).to_dicts()
    return [r for r in rows if r["event_type"] != "Layup"]  # the made putback; rows end at the FT 2of2


def _moved(rows: list[dict]) -> list[str]:
    _oreb_after_missed_last_ft(rows, _is_bad_foul)
    return [r["event_type"] for r in rows if r.get("order_repair")]


def test_r3_fires_on_the_real_tick() -> None:
    assert _moved(_gillis_tick()) == ["Offensive Rebound"]


@pytest.mark.parametrize(
    "change",
    [
        pytest.param(
            lambda t: t.append({**t[0], "event_type": "Commits Foul", "event_description": "foul technical"}),
            id="technical-foul",
        ),
        pytest.param(
            lambda t: t.append(
                {
                    **t[0],
                    "event_type": "Layup",
                    "event_result": "missed",
                    "event_team": next(r["event_team"] for r in t if r["event_type"] == "Offensive Rebound"),
                }
            ),
            id="own-missed-fg",
        ),
        pytest.param(
            lambda t: [r.update(event_team="OTHER") for r in t if r["event_type"] == "Offensive Rebound"],
            id="other-team-rebound",
        ),
        pytest.param(
            lambda t: [r.update(home_score=-1) for r in t if r["event_type"] == "Offensive Rebound"], id="other-score"
        ),
    ],
)
def test_r3_guards_hold_on_the_real_tick(change) -> None:
    tick = _gillis_tick()
    change(tick)
    assert _moved(tick) == []


def test_r3_skips_a_rebound_an_earlier_unrebounded_miss_may_own() -> None:
    tick = _gillis_tick()
    team = next(r["event_team"] for r in tick if r["event_type"] == "Offensive Rebound")
    shot = {
        **tick[0],
        "game_seconds": tick[0]["game_seconds"] - 2,
        "event_type": "Layup",
        "event_result": "missed",
        "event_team": team,
    }
    rows = [shot, *tick]
    _oreb_after_missed_last_ft(rows, _is_bad_foul)
    assert not any(r.get("order_repair") for r in rows)


def test_r3_moves_a_rebound_once_across_two_trips_in_one_second() -> None:
    tick = _gillis_tick()
    team = next(r["event_team"] for r in tick if r["event_type"] == "Offensive Rebound")
    trip = [r for r in tick if r["event_type"] == "Free Throw"]
    foul = {
        **tick[0],
        "event_type": "Commits Foul",
        "event_result": None,
        "event_team": "OTHER",
        "event_description": "foul personal",
    }
    rows = [*tick, foul, *({**r} for r in trip)]
    _oreb_after_missed_last_ft(rows, _is_bad_foul)
    order = [(r["event_type"], r["event_team"] == team) for r in rows]
    reb = order.index(("Offensive Rebound", True))
    assert order[reb - 1] == ("Free Throw", True) and order[reb + 1] == ("Commits Foul", False)
    assert sum(1 for r in rows if r.get("order_repair")) == 1


def test_r3_leaves_a_rebound_behind_an_earlier_rebounded_trip() -> None:
    # The first trip has its own rebound in the second, so the earlier offensive rebound is not
    # that trip's; the second trip must not reach past the first to take it either.
    tick = _gillis_tick()
    trip = [r for r in tick if r["event_type"] == "Free Throw"]
    dead = {
        **trip[-1],
        "event_type": "Deadball Rebound",
        "event_result": None,
        "event_team": "OTHER",
        "event_description": "rebound deadball",
    }
    foul = {
        **tick[0],
        "event_type": "Commits Foul",
        "event_result": None,
        "event_team": "OTHER",
        "event_description": "foul personal",
    }
    rows = [*tick, dead, foul, *({**r} for r in trip)]
    _oreb_after_missed_last_ft(rows, _is_bad_foul)
    assert not any(r.get("order_repair") for r in rows)


def test_carried_score_keeps_substitution_groups_whole() -> None:
    # Scoreless subs keep bigballR's last-in-second slot: carrying a score into them split
    # 180935's sub groups around a trip (a shooter left between his own FTs).
    off, on = _parse("180935"), _parse("180935", order_repairs=True)

    def lineup_changes(df: pl.DataFrame, side: str) -> int:
        lu = df.select(pl.concat_list([f"{side}_{i}" for i in range(1, 6)]).list.sort().list.join("|")).to_series()
        return int((lu != lu.shift(1)).sum())

    def leaves_then_acts(df: pl.DataFrame) -> int:
        rows, n = df.to_dicts(), 0
        for i, r in enumerate(rows):
            if r["event_type"] == "Leaves Game":
                tick = (r["period"], r["game_seconds"])
                n += any(
                    (p["period"], p["game_seconds"]) == tick
                    and p["player_1"] == r["player_1"]
                    and p["event_type"] != "Enters Game"
                    for p in rows[i + 1 :]
                )
        return n

    for side in ("home", "away"):
        assert lineup_changes(on, side) == lineup_changes(off, side)
    assert leaves_then_acts(on) == leaves_then_acts(off) == 0


def test_empty_page_carries_the_order_columns() -> None:
    assert parse_ncaa_bb_game_pbp("", "0", order_repairs=True).columns == [
        *PBP_SCHEMA,
        "game_play_number",
        "order_repair",
        "home_running_score",
        "away_running_score",
        "score_source",
        "home_score_rebuilt",
        "away_score_rebuilt",
        "score_rebuilt_flag",
    ]
    assert parse_ncaa_bb_game_pbp("", "0").columns == list(PBP_SCHEMA)


def _dips(df: pl.DataFrame, home: str, away: str) -> int:
    return df.filter((pl.col(home) < pl.col(home).shift(1)) | (pl.col(away) < pl.col(away).shift(1))).height


@pytest.mark.parametrize(
    ("contest", "final", "n_differ"),
    [("239521", (78, 72), 8), ("239656", (82, 81), 7)],  # NM-0178: a score typo, a period-boundary score
)
def test_p6_rebuilt_score_removes_page_content_dips(contest: str, final: tuple, n_differ: int) -> None:
    on = _parse(contest, order_repairs=True)
    assert _dips(on, "home_score", "away_score") == 1  # the posted score stays as the page has it
    assert _dips(on, "home_running_score", "away_running_score") == 0
    assert on["score_source"].unique().to_list() == ["rebuilt"]
    assert on.select("home_running_score", "away_running_score").row(-1) == final  # the line score's totals
    differ = on.filter(
        (pl.col("home_score") != pl.col("home_running_score")) | (pl.col("away_score") != pl.col("away_running_score"))
    )
    assert differ.height == n_differ  # rows where the running score corrects the posted one


def test_running_score_falls_back_to_the_posted_score_when_the_rebuild_misses_the_final() -> None:
    # 239546's line score (103-71) matches neither the rebuilt (107-73) nor the posted (106-73) final.
    on = _parse("239546", order_repairs=True)
    assert on["score_source"].unique().to_list() == ["ncaa"]
    assert on["home_running_score"].to_list() == on["home_score"].to_list()
    assert on["away_running_score"].to_list() == on["away_score"].to_list()


def test_running_score_fills_the_rows_the_page_posts_without_a_score() -> None:
    on = _parse("180935", order_repairs=True)
    assert on["score_source"].unique().to_list() == ["rebuilt"]
    assert on["home_score"].null_count() == 321
    assert on["home_running_score"].null_count() == on["away_running_score"].null_count() == 0
    assert _dips(on, "home_running_score", "away_running_score") == 0


def test_running_score_without_a_line_score_total_keeps_the_posted_score() -> None:
    rows = [
        {"event_result": "made", "shot_value": 2, "event_team": "H", "home_score": 2, "away_score": 0},
        {"event_result": None, "shot_value": None, "event_team": "A", "home_score": None, "away_score": None},
        {"event_result": "made", "shot_value": 3, "event_team": "A", "home_score": 2, "away_score": 3},
    ]
    assert _running_score(rows, "H", "A", (2, 3)) == ([(2, 0), (2, 0), (2, 3)], "rebuilt")
    assert _running_score(rows, "H", "A", None) == ([(2, 0), (2, 0), (2, 3)], "ncaa")
    assert _running_score([], "H", "A", None) == ([], "ncaa")
    # no parsed shot: a 0-0 line score is not "reached" by a 0-0 rebuild
    scoreless = [{"event_result": None, "shot_value": None, "event_team": "H", "home_score": 0, "away_score": 0}]
    assert _running_score(scoreless, "H", "A", (0, 0)) == ([(0, 0)], "ncaa")


def test_running_score_orients_a_home_first_page() -> None:
    # 1613299 (Illinois at Maryland at MSG, 2019) writes its score home-first; bigballR reads it away-first, so
    # with fix_score_order=False the posted pair sits on the wrong teams. Line score: Maryland 67, Illinois 78.
    page = FX.parent / "bigballr" / "html" / "pbp_1613299.html"
    html = page.read_text(encoding="utf-8", errors="replace")
    on = parse_ncaa_bb_game_pbp(html, "1613299", order_repairs=True, fix_score_order=False)
    assert on["score_source"].unique().to_list() == ["rebuilt"]
    assert on.select("home_running_score", "away_running_score").row(-1) == (67, 78)
    assert on.select("home_score", "away_score").row(-1) == (78, 67)  # as bigballR has it
    # forced onto the posted-score fallback, the pair is oriented to the made shots' teams
    rows = on.to_dicts()
    score, source = _running_score(rows, rows[0]["home"], rows[0]["away"], None)
    assert source == "ncaa"
    assert score[-1] == (67, 78)


def test_running_score_fallback_keeps_an_away_first_page_as_posted() -> None:
    rows = [
        {"event_result": "made", "shot_value": 2, "event_team": "H", "home_score": 2, "away_score": 0},
        {"event_result": "made", "shot_value": 3, "event_team": "A", "home_score": 2, "away_score": 3},
        {"event_result": "made", "shot_value": 2, "event_team": "A", "home_score": 2, "away_score": 5},
    ]
    assert _running_score(rows, "H", "A", None) == ([(2, 0), (2, 3), (2, 5)], "ncaa")
    swapped = [{**r, "home_score": r["away_score"], "away_score": r["home_score"]} for r in rows]
    assert _running_score(swapped, "H", "A", None) == ([(2, 0), (2, 3), (2, 5)], "ncaa")


def test_running_score_without_made_shot_evidence_keeps_the_posted_orientation() -> None:
    # 5809546 (MBB 2025) parses no event type at all, so no made shot: the rebuild cannot reach the line score
    # (84-69) and the orientation vote is 0-0, so the posted pair is carried as the page has it.
    on = _parse("5809546", order_repairs=True)
    assert on["score_source"].unique().to_list() == ["ncaa"]
    assert on.select("home_running_score", "away_running_score").row(-1) == (84, 69)
    assert on["home_running_score"].to_list() == on["home_score"].fill_null(strategy="forward").fill_null(0).to_list()
    assert on["away_running_score"].to_list() == on["away_score"].fill_null(strategy="forward").fill_null(0).to_list()
    # nor a rebuilt score: with no shot parsed it would read 0-0 all game, so it is null
    assert on.select("home_score_rebuilt", "away_score_rebuilt", "score_rebuilt_flag").null_count().row(0) == (494,) * 3


@pytest.mark.parametrize(
    ("contest", "kw", "final"),
    [("1112376", {"mens": True}, (77, 62)), ("1350175", {"period_model": (2, 1200, 300)}, (75, 65))],
)
def test_a_mixed_case_2009_10_dip_game_rebuilds_to_the_line_score(contest: str, kw: dict, final: tuple) -> None:
    # Two of the 309 released 2009-10 dip games (MBB, WBB halves) whose "First Last made Layup" rows the
    # parser left unsplit, so no shot and a null rebuild; split now, the rebuild reaches the line score.
    on = _parse(contest, order_repairs=True, **kw)
    assert not on["event_type"].str.contains(" made | missed ").any()
    assert _dips(on, "home_score", "away_score") == 1
    assert _dips(on, "home_score_rebuilt", "away_score_rebuilt") == 0
    assert on["score_source"].unique().to_list() == ["rebuilt"]
    assert on.select("home_score_rebuilt", "away_score_rebuilt").row(-1) == final


@pytest.mark.parametrize(
    ("contest", "source", "rebuilt_final", "n_flag"),
    [
        ("239521", "rebuilt", (78, 72), 8),  # a one-row score typo
        ("239656", "rebuilt", (82, 81), 7),  # a period-boundary score
        ("239546", "ncaa", (107, 73), 220),  # a half-boundary dip whose rebuild misses the line score (103-71)
    ],
)
def test_rebuilt_score_never_dips_and_flags_where_it_differs(
    contest: str, source: str, rebuilt_final: tuple, n_flag: int
) -> None:
    # ACC-2026-0129: three of the audit's 3,486 released dip games.
    on = _parse(contest, order_repairs=True)
    assert _dips(on, "home_score", "away_score") == 1  # the posted score stays as the page has it
    assert _dips(on, "home_score_rebuilt", "away_score_rebuilt") == 0
    assert on.select("home_score_rebuilt", "away_score_rebuilt").row(-1) == rebuilt_final
    assert on["score_source"].unique().to_list() == [source]
    assert on["score_rebuilt_flag"].null_count() == 0
    assert on["score_rebuilt_flag"].sum() == n_flag
    if source == "rebuilt":  # the P6 running score is the rebuild when it reproduces the line score
        assert on["home_score_rebuilt"].equals(on["home_running_score"])
        assert on["away_score_rebuilt"].equals(on["away_running_score"])
    else:  # otherwise P6 carries the posted score, dip and all, and the flag marks where the rebuild differs
        assert _dips(on, "home_running_score", "away_running_score") == 1
        differ = (pl.col("home_score_rebuilt") != pl.col("home_running_score")) | (
            pl.col("away_score_rebuilt") != pl.col("away_running_score")
        )
        assert on["score_rebuilt_flag"].equals(on.select(differ.alias("score_rebuilt_flag")).to_series())


def test_rebuilt_flag_reads_a_home_first_page_oriented() -> None:
    # 1613299 posts its score home-first (78-67 on the last row for Maryland 67, Illinois 78). The flag compares
    # the rebuild with the posted pair oriented to the made shots' teams, so only 2 rows differ, not every one.
    page = FX.parent / "bigballr" / "html" / "pbp_1613299.html"
    html = page.read_text(encoding="utf-8", errors="replace")
    on = parse_ncaa_bb_game_pbp(html, "1613299", order_repairs=True, fix_score_order=False)
    assert on.select("home_score_rebuilt", "away_score_rebuilt").row(-1) == (67, 78)
    assert on.select("home_score", "away_score").row(-1) == (78, 67)
    assert on["score_rebuilt_flag"].sum() == 2
    assert not on["score_rebuilt_flag"][-1]
    # with the posted pair already on its own teams the flag marks the same 2 rows
    fixed = parse_ncaa_bb_game_pbp(html, "1613299", order_repairs=True)
    assert fixed["score_rebuilt_flag"].equals(on["score_rebuilt_flag"])


def test_rebuilt_score_on_a_wbb_quarter_boundary_dip() -> None:
    # 321580 (WBB 2017, quarters): a sub at 00:00 of the 2nd quarter posts the 1st quarter's 19-20 after 30-37.
    from sportsdataverse.scrape.ncaa.parse import wbb_period_model

    page = (FX / "pbp_321580.html").read_text(encoding="utf-8")
    on = parse_ncaa_bb_game_pbp(page, "321580", period_model=wbb_period_model("2017"), order_repairs=True)
    assert _dips(on, "home_score", "away_score") == 1
    assert _dips(on, "home_score_rebuilt", "away_score_rebuilt") == 0
    assert on["score_source"].unique().to_list() == ["rebuilt"]
    assert on.select("home_score_rebuilt", "away_score_rebuilt").row(-1) == (75, 66)  # the line score's totals
    flagged = on.filter(pl.col("score_rebuilt_flag") == True)
    assert flagged.select(
        "period", "clock", "home_score", "away_score", "home_score_rebuilt", "away_score_rebuilt"
    ).rows() == [(2, "00:00", 19, 20, 30, 37)]
