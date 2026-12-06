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
    CONTEXT_SCHEMA,
    ESPN_CONTEXT_SCHEMA,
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
FINALS = sorted((FX / "espn" / "basketball_pbp" / "final").glob("*.json.gz"))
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
    schema = ESPN_CONTEXT_SCHEMA if isinstance(case, Path) else CONTEXT_SCHEMA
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


@pytest.mark.parametrize("case", ALL)
def test_free_throw_trips(case: Path | str) -> None:
    text, df, _ = _load(case)
    ft = df.filter(pl.col("ft_trip_id").is_not_null())
    trips = ft.group_by("ft_trip_id").agg(
        pl.len().alias("n"), pl.col("ft_attempts").max().alias("m"), pl.col("ft_number")
    )
    numbered = trips.filter(pl.col("m").is_not_null())
    # every numbered trip is whole (the fixtures hold no missed one-and-one front end), and holds one "1 of m"
    assert numbered.filter(pl.col("n") != pl.col("m")).height == 0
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
    for i in makes:  # the next free throw is the shooter's team's lone one, within the trip gap
        nxt = next(r for r in rows[i + 1 :] if r["is_free_throw"])
        assert nxt["_team"] == rows[i]["_team"] and nxt["ft_attempts"] == 1 and nxt["ft_trip_kind"] == "and_one"
        assert rows[i]["_sec"] - nxt["_sec"] <= 5


def _hand_over(r: dict[str, Any]) -> bool:
    """The rows that hand the ball over: a make, a miss, a turnover or a jump ball."""
    return bool(r["is_field_goal"] or r["is_free_throw"] or r["is_turnover"] or r["is_jump_ball"])


@pytest.mark.parametrize("case", ALL)
def test_ato_and_steal_starts(case: Path | str) -> None:
    _, _, rows = _load(case)
    starts = {}
    for k, r in enumerate(rows):
        if r["_poss"] is not None:
            starts.setdefault(r["_poss"], k)
    prev_start = None
    for poss, s0 in starts.items():
        # the possession's clock starts at the last hand-over since the previous possession began, or at
        # its own first-row rebound
        if rows[s0]["is_rebound"] or prev_start is None:
            h = s0
        else:
            h = max((k for k in range(prev_start, s0) if _hand_over(rows[k])), default=None)
        j = next((k for k in range(s0, len(rows)) if rows[k]["_poss"] == poss and _action(rows[k])), None)
        end = j if j is not None else max(k for k in range(s0, len(rows)) if rows[k]["_poss"] == poss) + 1
        if h is None:  # nothing handed the ball over (a source that splits one team's possession in two)
            prev_start = s0
            continue
        team_to = any(x["is_timeout"] and x["timeout_type"] != "official" for x in rows[h + 1 : end])
        if rows[s0]["possession_start_type"] != "period_start":
            assert rows[s0]["is_ato"] == team_to, (poss, rows[s0].get("text") or rows[s0].get("event_description"))
            if rows[h]["is_live_ball_turnover"] and not rows[s0]["is_rebound"]:
                assert rows[s0]["possession_start_type"] == "after_live_ball_turnover"
        prev_start = s0


@pytest.mark.parametrize("case", ALL)
def test_putback_and_clutch(case: Path | str) -> None:
    _, _, rows = _load(case)
    reg = 2 if max(r["_sec"] for r in rows if r["_period"] == 1) > 900 else 4
    last: dict[str, Any] | None = None  # the last live offensive rebound or field-goal attempt
    home = "home_score"
    margin = 0
    for r in rows:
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
        if (r["is_offensive_rebound"] and not r["is_deadball_rebound"]) or r["is_field_goal"]:
            last = {
                "kind": "fga" if r["is_field_goal"] else "oreb",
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


def test_unsplit_and_v1_pages() -> None:
    # the unsplit 2009-10 page carries no descriptors, so no context; the V1 text names no "n of m"
    _, unsplit = _ncaa("qualifiers/pbp_1107641")
    assert unsplit.select(list(CONTEXT_SCHEMA)).null_count().row(0) == (unsplit.height,) * len(CONTEXT_SCHEMA)
    _, v1 = _ncaa("qualifiers/pbp_514736")
    assert v1["possession_start_type"].null_count() < v1.height
    fouled = v1.filter(pl.col("is_and_one").is_null())
    assert fouled.height and fouled["is_field_goal"].all()


def test_game_boundary_empty_and_second_call() -> None:
    _, a = _final(FINALS[0])
    _, b = _final(FINALS[-1])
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


def test_a_technical_free_throw_hands_nothing_over() -> None:
    # a real and-one whose made free throw ends the possession; read as a technical, the ball stays, so the
    # next possession starts after the made field goal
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
    tech = rows.with_columns(
        pl.when(pl.col("r") == ft["r"]).then(pl.lit("technical")).otherwise(pl.col("ft_kind")).alias("ft_kind")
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
def test_a_trip_missing_its_second_shot_leaves_the_next_whole(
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


def test_espn_play_order_is_the_row_order() -> None:
    # order_repairs moves rows but leaves game_play_number at ESPN's array position: reversing the numbers
    # must change nothing, since possessions and rules both follow the rows
    _, df = _final(FINALS[0])
    flipped = df.with_columns(
        (pl.col("game_play_number").cast(pl.Int64).max() - pl.col("game_play_number").cast(pl.Int64)).cast(
            df.schema["game_play_number"]
        )
    )
    got = espn_possession_context(flipped).select(list(ESPN_CONTEXT_SCHEMA))
    assert got.equals(df.select(list(ESPN_CONTEXT_SCHEMA)))
