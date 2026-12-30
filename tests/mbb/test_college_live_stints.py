"""Live college lineups from ESPN's plays, on games read while they were being played (README beside the fixtures)."""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.live_stints import _BOX_COLS, _PLAY_COLS, LIVE_STINTS_SCHEMA
from sportsdataverse.mbb import mbb_live_stints
from sportsdataverse.mbb.mbb_pbp import _mbb_pbp_from_summary
from sportsdataverse.nba.nba_game_page import game_page_frames
from sportsdataverse.wbb import helper_wbb_play_by_play, wbb_live_stints
from sportsdataverse.wbb.wbb_pbp import _summary_fields, helper_wbb_pbp

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "college_live_stints"
SDSU, UCLA = 21, 26


def _summary(name: str) -> dict:
    return json.loads(gzip.decompress((FIXTURES / f"{name}.json.gz").read_bytes()))


@pytest.fixture(scope="module")
def ucla() -> dict[str, pl.DataFrame]:
    """The frames the game page builds from the live payload."""
    game = _mbb_pbp_from_summary(
        401926140, _summary("mbb_401926140_live"), raw=False, return_parsed=False, return_as_pandas=False
    )
    frames = game_page_frames(game, league="mbb")
    return {"plays": frames["pbp"], "player_box": frames["player_box"]}


@pytest.fixture(scope="module")
def overtime() -> dict[str, pl.DataFrame]:
    return {n: pl.read_parquet(FIXTURES / f"mbb_401804831_{n}.parquet") for n in ("plays", "player_box")}


def _wbb(name: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    summary = _summary(name)
    plays = helper_wbb_play_by_play(helper_wbb_pbp(401912976, _summary_fields(summary, raw=False)))
    box = [
        {"game_id": 401912976, "team_id": int(t["team"]["id"]), "athlete_id": int(a["athlete"]["id"])}
        | {"starter": bool(a.get("starter"))}
        for t in summary["boxscore"]["players"]
        for s in t["statistics"]
        for a in s["athletes"]
    ]
    return plays, pl.DataFrame(box)


def test_a_live_game_says_who_is_on_the_floor(ucla):
    """Read with 5:40 left. The box, a separate count by ESPN, agrees with every player's minutes to the half minute."""
    out = mbb_live_stints(**ucla)
    assert out.schema == LIVE_STINTS_SCHEMA
    now = out.filter(pl.col("on_floor") == True)
    assert now.group_by("team_id").len().sort("team_id").rows() == [(SDSU, 5), (UCLA, 5)]
    assert now.select("period", "clock_out").unique().rows() == [(2, 340.0)]
    minutes = out.group_by(pl.col("athlete_id").cast(pl.Int32)).agg(pl.col("minutes").sum())
    box = ucla["player_box"].filter(pl.col("minutes") > 0).select("athlete_id", box="minutes")
    both = box.join(minutes, on="athlete_id", how="full", coalesce=True, validate="1:1")
    assert both.height == 18 and both.null_count().row(0) == (0, 0, 0)
    assert both.select((pl.col("box") - pl.col("minutes")).abs().max()).item() <= 0.55


def test_the_five_a_side_carry_the_whole_score_and_clock(ucla, overtime):
    """Five times the clock and five times the points: 34:20 of the live game, 45 minutes of the overtime one."""
    for frames, seconds, score in ((ucla, 2060.0, None), (overtime, 2700.0, (94, 97))):
        last = frames["plays"].sort("game_play_number").row(-1, named=True)
        home, away = last["home_score"], last["away_score"]
        assert score in (None, (home, away))
        out = mbb_live_stints(**frames)
        side = frames["plays"].select("home_team_id", "away_team_id").row(0)
        sums = out.group_by("team_id").agg(pl.col("seconds", "pts", "opp_pts", "plus_minus").sum())
        got = {row[0]: row[1:] for row in sums.iter_rows()}
        assert got[side[0]] == (5 * seconds, 5 * home, 5 * away, 5 * (home - away))
        assert got[side[1]] == (5 * seconds, 5 * away, 5 * home, 5 * (away - home))


def test_a_finished_game_has_nobody_on_the_floor(overtime):
    out = mbb_live_stints(**overtime)
    assert out["on_floor"].sum() == 0 and out["on_floor"].null_count() == 0
    assert out.filter(pl.col("period") == 3)["clock_in"].max() == 300.0
    # no stint crosses a period, and one player's never overlap
    per = out.sort("athlete_id", "period", "clock_in", descending=[False, False, True])
    after = pl.col("clock_out").shift(1).over("athlete_id", "period")
    assert per.filter(pl.col("clock_in") > after).height == 0
    assert out.select((pl.col("clock_in") - pl.col("clock_out") - pl.col("seconds")).abs().max()).item() == 0


def test_a_free_throw_counts_for_the_five_at_its_foul(ucla):
    """8:11 left: a foul (play 379), Philon out and Perry in for UCLA, then Booker makes the free throw (386). The point
    is Philon's, who was on for the foul, and not Perry's."""
    philon, perry = 5144546, 5060706
    before, after = (
        dict(
            mbb_live_stints(ucla["plays"].filter(pl.col("game_play_number") <= last), ucla["player_box"])
            .group_by("athlete_id")
            .agg(pl.col("plus_minus").sum())
            .iter_rows()
        )
        for last in (385, 386)
    )
    assert after[philon] - before[philon] == 1
    assert after[perry] == before[perry]


def test_games_are_told_apart_and_the_order_of_the_rows_does_not_matter(ucla, overtime):
    frames = {
        n: pl.concat([f[n].select(pl.col(c).cast(t) for c, t in schema.items()) for f in (ucla, overtime)]).sample(
            fraction=1, shuffle=True, seed=1
        )
        for n, schema in (("plays", _PLAY_COLS), ("player_box", _BOX_COLS))
    }
    together = mbb_live_stints(**frames)
    assert together["game_id"].n_unique() == 2
    for one in (ucla, overtime):
        alone = mbb_live_stints(**one)
        assert together.filter(pl.col("game_id") == alone["game_id"][0]).equals(alone)


def test_a_womens_game_grows_from_read_to_read():
    early, late = (wbb_live_stints(*_wbb(f"wbb_401912976_{when}")) for when in ("early", "late"))
    for out, period in ((early, 1), (late, 3)):
        now = out.filter(pl.col("on_floor") == True)
        assert now.group_by("team_id").len()["len"].to_list() == [5, 5]
        assert now["period"].unique().to_list() == [period]
    assert late["seconds"].sum() > early["seconds"].sum()
    # quarters, not halves: a stint from a period's start begins at ten minutes
    assert late["clock_in"].max() == 600.0
    pandas = wbb_live_stints(*_wbb("wbb_401912976_late"), return_as_pandas=True)
    assert type(pandas).__module__.startswith("pandas") and len(pandas) == late.height


def test_a_side_without_exactly_five_is_left_out_not_guessed(ucla):
    """One missing "subbing out" row leaves six listed for UCLA: its stints stop there and SDSU's do not."""
    subs = ucla["plays"].filter(
        (pl.col("type_text") == "Substitution")
        & (pl.col("team_id") == UCLA)
        & pl.col("text").str.contains("subbing out")
        & (pl.col("period_number") == 2)
    )
    dropped = subs.sort("game_play_number")["game_play_number"][0]
    out = mbb_live_stints(ucla["plays"].filter(pl.col("game_play_number") != dropped), ucla["player_box"])
    whole = mbb_live_stints(**ucla)
    seconds = {n: f.group_by("team_id").agg(pl.col("seconds").sum()) for n, f in (("cut", out), ("whole", whole))}
    cut, full = (dict(seconds[n].iter_rows()) for n in ("cut", "whole"))
    assert cut[SDSU] == full[SDSU]
    assert cut[UCLA] < full[UCLA]


def test_a_player_who_has_just_come_on_is_on_the_floor(ucla):
    """At a stoppage the newest five have run no clock together yet: all ten still show, the new ones at 0 seconds."""
    plays = ucla["plays"].sort("game_play_number")
    entered = plays.filter((pl.col("type_text") == "Substitution") & pl.col("text").str.contains("subbing in"))
    at = entered["game_play_number"][-1]
    now = mbb_live_stints(plays.filter(pl.col("game_play_number") <= at), ucla["player_box"]).filter(
        pl.col("on_floor") == True
    )
    assert now.height == 10
    assert now.filter(pl.col("seconds") == 0).height > 0


def test_a_game_whose_substitutions_espn_did_not_list_has_no_rows(ucla):
    """Most games before February 2025: the starters would otherwise show all forty minutes. Before the second half a
    game can really have none yet."""
    none = ucla["plays"].filter(pl.col("type_text") != "Substitution")
    assert mbb_live_stints(none, ucla["player_box"]).height == 0
    early = mbb_live_stints(none.filter(pl.col("game_play_number") <= 20), ucla["player_box"])
    assert early["on_floor"].sum() == 10


def test_no_starters_no_rows(ucla):
    """Before the tip ESPN marks nobody, and the frames can be empty altogether."""
    unmarked = ucla["player_box"].with_columns(starter=pl.lit(False))
    for plays, box in ((ucla["plays"], unmarked), (ucla["plays"].clear(), ucla["player_box"])):
        out = mbb_live_stints(plays, box)
        assert out.height == 0 and out.schema == LIVE_STINTS_SCHEMA
    pandas = mbb_live_stints(**ucla, return_as_pandas=True)
    assert len(pandas) == mbb_live_stints(**ucla).height and str(pandas["athlete_id"].dtype) == "int64"


def _last_batch(ucla, rows: list[tuple[int, str, str]]) -> pl.DataFrame:
    """The live game with more rows at its last stoppage, copied from its own last substitution."""
    plays = ucla["plays"].sort("game_play_number")
    sub = plays.filter(pl.col("type_text") == "Substitution").tail(1)
    end = plays["game_play_number"].max()
    clock = plays.tail(1).select("period_number", "clock_minutes", "clock_seconds").row(0, named=True)
    more = [
        sub.with_columns(
            pl.lit(end + i, dtype=plays.schema["game_play_number"]).alias("game_play_number"),
            *(pl.lit(v, dtype=plays.schema[c]).alias(c) for c, v in clock.items()),
            pl.lit(UCLA, dtype=plays.schema["team_id"]).alias("team_id"),
            pl.lit(who, dtype=plays.schema["athlete_id_1"]).alias("athlete_id_1"),
            pl.lit(kind).alias("type_text"),
            pl.lit(text).alias("text"),
        )
        for i, (who, kind, text) in enumerate(rows, start=1)
    ]
    return pl.concat([plays, *more])


def test_off_and_back_on_at_one_stoppage_is_one_place_on_the_floor(ucla):
    """Offense for defense around a foul: the player's two stints both end at the stoppage, and he is on once."""
    five = mbb_live_stints(**ucla).filter((pl.col("on_floor") == True) & (pl.col("team_id") == UCLA))["athlete_id"]
    bench = ucla["player_box"].filter((pl.col("team_id") == UCLA) & ~pl.col("athlete_id").is_in(five.implode()))
    a, b = five[0], int(bench["athlete_id"][0])
    out, on = (("Substitution", f"X subbing {w} for UCLA") for w in ("out", "in"))
    plays = _last_batch(ucla, [(a, *out), (b, *on), (a, "PersonalFoul", "Foul"), (b, *out), (a, *on)])
    now = mbb_live_stints(plays, ucla["player_box"]).filter((pl.col("on_floor") == True) & (pl.col("team_id") == UCLA))
    assert sorted(now["athlete_id"]) == sorted(five)


def test_a_player_without_an_id_counts_and_has_no_rows(ucla):
    """ESPN's nameless rows read "  subbing in for TEAM" with a null id. The four beside him keep their stints; when
    one leaves who never came on, nobody can say which of the five he was, so the side is left out from there."""
    whole = mbb_live_stints(**ucla)
    five = whole.filter((pl.col("on_floor") == True) & (pl.col("team_id") == UCLA))["athlete_id"]
    out, on = (("Substitution", f"  subbing {w} for UCLA") for w in ("out", "in"))

    def ucla_now(rows):
        live = mbb_live_stints(_last_batch(ucla, rows), ucla["player_box"]).filter(pl.col("on_floor") == True)
        assert live.filter(pl.col("team_id") == SDSU).height == 5
        return sorted(live.filter(pl.col("team_id") == UCLA)["athlete_id"])

    assert ucla_now([(five[0], *out), (None, *on)]) == sorted(five[1:])
    assert ucla_now([(five[0], *out), (None, *on), (None, *out), (five[0], *on)]) == sorted(five)
    assert ucla_now([(None, *out)]) == []  # not the old five: one of them has left
    assert ucla_now([(None, *out), (None, *on)]) == []


def test_the_docstrings_quote_the_measured_figures():
    """``tools/live_stints_coverage.py`` measures them; its result is committed beside it."""
    measured = json.loads((ROOT / "tools" / "live_stints_coverage.json").read_text(encoding="utf-8"))
    for league, function in (("mbb", mbb_live_stints), ("wbb", wbb_live_stints)):
        figures = measured[league]
        text = " ".join((function.__doc__ or "").split())
        assert f"{figures['clock_left_out']:.1%} of the clock" in text
        assert f"within one of the box's {figures['minutes_within_one_of_the_box']:.0%} of the time" in text
        assert f"{figures['games']} games of {figures['season'] - 1}-{figures['season'] % 100}" in text
        assert figures["clock_left_out"] < 0.5 * figures["clock_left_out_in_sequence_order"]
        assert 0.01 < figures["season_share_of_games_with_a_nameless_substitution"] < 0.02
