"""Game story on real hockey, baseball and soccer games: the pre-registered gates and the shootout / extra-inning rules.

Fixtures: ``tests/fixtures/game_story/`` (provenance in that directory's README): released NHL, PWHL and MLB rows of
a few real games, and raw ESPN Premier League summaries.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.game_story import GAME_STORY_SCHEMAS, drop_rows_without_game_id
from sportsdataverse.mlb.mlb_game_story import mlb_game_story
from sportsdataverse.nhl.nhl_game_story import nhl_game_story
from sportsdataverse.pwhl.pwhl_game_story import pwhl_game_story
from sportsdataverse.soccer.soccer_game_story import soccer_game_story

FB = Path(__file__).resolve().parents[1] / "fixtures" / "game_story"


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(FB / name)


def _assert_schemas(story: dict) -> None:
    assert set(story) == set(GAME_STORY_SCHEMAS)
    for k, v in story.items():
        assert v.schema == pl.Schema(GAME_STORY_SCHEMAS[k]), k


def _gates(story: dict, *, exact: bool) -> None:
    """G1 on decided games, G3 on every game, and (``exact``) the accounting adding up to the margin."""
    s = story["summary"]
    for row in s.iter_rows(named=True):
        gid = row["game_id"]
        e = story["edges"].filter(pl.col("game_id") == gid)
        if row["decided"]:
            assert e.filter(pl.col("rank") == 1)["points_worth"][0] > 0, gid  # G1
        acct = e.filter(pl.col("kind") == "accounting")["points_worth"].sum()
        if exact:
            assert acct == pytest.approx(row["margin"], abs=1e-9), gid
        per = story["periods"].filter(pl.col("game_id") == gid)
        assert row["periods_agree"], gid  # G3
        assert (per["home_pts"].sum(), per["away_pts"].sum()) == (
            row["home_score"],
            row["away_score"],
        ), gid


def test_nhl_gates_shootout_and_overtime() -> None:
    pbp, sched, sk = (
        _read("nhl_pbp_games.parquet"),
        _read("nhl_schedule_games.parquet"),
        _read("nhl_skater_box_games.parquet"),
    )
    story = nhl_game_story(pbp, sched, sk)
    _assert_schemas(story)
    _gates(story, exact=True)
    s = story["summary"]
    so = s.filter(pl.col("game_id") == 2024020022).row(0, named=True)  # PHI at SEA, won in a shootout
    per = story["periods"].filter(pl.col("game_id") == 2024020022)
    assert per["period_label"].to_list() == ["P1", "P2", "P3", "OT", "SO"]
    assert per.filter(pl.col("period_label") == "SO").select(pl.col("home_pts") + pl.col("away_pts")).item() == 1
    e = story["edges"].filter((pl.col("game_id") == 2024020022) & (pl.col("edge") == "shootout")).row(0, named=True)
    assert (e["winner_value"], e["loser_value"]) == (1.0, 0.0) and so["overtime"]
    # the shootout settles it: its row carries the swing from the end of overtime to the result
    m = story["moment"].filter(pl.col("game_id") == 2024020022).row(0, named=True)
    assert m["text"] == "Shootout" and m["winner_wpa"] > 0
    assert story["performers"].height == 2 * s.height


def test_nhl_moment_is_the_largest_swing() -> None:
    """G2 against the WP model run here, outside the story."""
    from sportsdataverse.nhl.nhl_market import (
        nhl_in_game_win_prob,
        win_prob_from_margin,
    )
    from sportsdataverse.nhl.nhl_prediction_constants import get_constants

    pbp, sched, sk = (
        _read("nhl_pbp_games.parquet"),
        _read("nhl_schedule_games.parquet"),
        _read("nhl_skater_box_games.parquet"),
    )
    story = nhl_game_story(pbp, sched, sk)
    prior = win_prob_from_margin(get_constants("nhl").hfa)
    for gid in story["summary"].filter(pl.col("overtime") == False)["game_id"].to_list():  # no shootout row
        one = pbp.filter(pl.col("game_id") == gid).sort("event_idx")
        wp = nhl_in_game_win_prob(one, prior)["home_win_prob"]
        wpa = (wp - wp.shift(1).fill_null(prior)).abs()
        best = one["event_idx"][int(wpa.arg_max())]
        assert story["moment"].filter(pl.col("game_id") == gid)["order"][0] == best


def test_pwhl_gates_and_deciding_score() -> None:
    story = pwhl_game_story(
        _read("pwhl_pbp_games.parquet"),
        _read("pwhl_schedule_games.parquet"),
        _read("pwhl_skater_box_games.parquet"),
        _read("pwhl_xg_games.parquet"),
    )
    _assert_schemas(story)
    _gates(story, exact=True)
    assert set(story["moment"]["rule"].to_list()) == {"deciding_score"}
    so = story["summary"].filter(pl.col("overtime") & (pl.col("n_periods") > 4))
    assert so.height >= 1
    gid = so["game_id"][0]
    assert story["periods"].filter(pl.col("game_id") == gid)["period_label"].to_list()[-1] == "SO"
    assert story["moment"].filter(pl.col("game_id") == gid)["text"][0] == "Shootout"
    assert {"xg", "goaltending"} <= set(story["edges"]["edge"].to_list())


def test_pwhl_without_xg_keeps_the_goal_accounting() -> None:
    story = pwhl_game_story(
        _read("pwhl_pbp_games.parquet"),
        _read("pwhl_schedule_games.parquet"),
        _read("pwhl_skater_box_games.parquet"),
    )
    assert set(story["edges"]["kind"].to_list()) == {"accounting"}
    _gates(story, exact=True)


def test_mlb_gates_extra_innings_and_wpa_alignment() -> None:
    pbp, sched, wpa, re24 = (_read(f"mlb_{k}_games.parquet") for k in ("pbp", "schedule", "wpa", "re24"))
    story = mlb_game_story(pbp, sched, wpa, re24)
    _assert_schemas(story)
    _gates(story, exact=False)
    extra = story["summary"].filter(pl.col("overtime"))
    assert extra.height >= 1
    per = story["periods"].filter(pl.col("game_id") == extra["game_id"][0])
    assert per["period_label"].to_list()[9] == "10" and per["is_overtime"].to_list()[9]
    # these files key a PA's WPA to the next index: the moment's wpa is the next row's
    for m in story["moment"].iter_rows(named=True):
        nxt = wpa.filter(
            (pl.col("game_id").cast(pl.Int64) == m["game_id"]) & (pl.col("at_bat_index") == m["order"] + 1)
        )
        assert nxt["wpa"][0] == pytest.approx(m["wpa"])
        want = wpa.filter(pl.col("game_id").cast(pl.Int64) == m["game_id"]).filter(pl.col("at_bat_index") > 0)
        assert abs(m["wpa"]) == pytest.approx(want["wpa"].abs().max())  # G2
    # each side's starter-plus-bullpen runs saved: within a run or so of the margin
    acct = story["edges"].filter(pl.col("kind") == "accounting").group_by("game_id").agg(pl.col("points_worth").sum())
    gap = acct.join(story["summary"].select("game_id", "margin"), on="game_id")
    assert (gap["points_worth"] - gap["margin"]).abs().max() < 1.5


@pytest.mark.parametrize("closing_row", [True, False])
def test_mlb_wpa_on_its_own_pa_gives_the_same_story(closing_row: bool) -> None:
    """The corrected layout (each PA's own WPA, the closing row null or absent) needs no shift."""
    pbp, sched, wpa, re24 = (_read(f"mlb_{k}_games.parquet") for k in ("pbp", "schedule", "wpa", "re24"))
    own = wpa.sort("game_id", "at_bat_index").with_columns(pl.col("wpa").shift(-1).over("game_id"))
    own = own if closing_row else own.drop_nulls("wpa")
    want = mlb_game_story(pbp, sched, wpa, re24)
    assert want["moment"].height == 3
    got = mlb_game_story(pbp, sched, own, re24)
    for k in want:
        assert got[k].equals(want[k]), k
    # seasons republished one at a time: old and corrected games in one frame
    one = wpa["game_id"][0]
    mixed = pl.concat([wpa.filter(pl.col("game_id") == one), own.filter(pl.col("game_id") != one)])
    got = mlb_game_story(pbp, sched, mixed, re24)
    for k in want:
        assert got[k].equals(want[k]), k


def _summaries() -> list[dict]:
    out = []
    for f in sorted(FB.glob("eng1_*.json.gz")):
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            out.append(json.load(fh))
    return out


def test_soccer_gates_draw_and_own_goal() -> None:
    story = soccer_game_story(_summaries())
    _assert_schemas(story)
    _gates(story, exact=True)
    s = story["summary"]
    assert (s["decided"] == False).sum() >= 1  # a draw: no winner, no moment
    draws = s.filter(pl.col("decided") == False)["game_id"].to_list()
    assert story["moment"].filter(pl.col("game_id").is_in(draws)).height == 0
    assert "own_goals_for" in story["edges"].filter(pl.col("winner_value") > 0)["edge"].to_list()
    assert set(story["moment"]["rule"].to_list()) == {"deciding_score"}
    # the deciding goal: the winner is ahead after it and never level or behind again
    for m in story["moment"].iter_rows(named=True):
        row = s.filter(pl.col("game_id") == m["game_id"]).row(0, named=True)
        sign = 1 if row["winner_team_id"] == row["home_team_id"] else -1
        assert sign * (m["home_score"] - m["away_score"]) > 0


def test_nhl_extra_attacker_goal_is_even_strength() -> None:
    """2024020009's home goal at 6v5 (goalie pulled, opponent not short) is even strength, not a power play."""
    pbp, sched, sk = (
        _read("nhl_pbp_games.parquet"),
        _read("nhl_schedule_games.parquet"),
        _read("nhl_skater_box_games.parquet"),
    )

    def one(d: pl.DataFrame) -> pl.DataFrame:
        return d.filter(pl.col("game_id").cast(pl.Int64) == 2024020009)

    story = nhl_game_story(one(pbp), one(sched), one(sk))
    s = story["summary"].row(0, named=True)
    goals = one(pbp).filter(pl.col("event_type") == "GOAL")
    home_goals = goals.filter(pl.col("event_team_type") == "home")
    pp_home = home_goals.filter(
        (pl.col("home_skaters").clip(upper_bound=5) > pl.col("away_skaters")) & (pl.col("empty_net") == False)
    )
    e = story["edges"].filter(pl.col("edge") == "power_play_goals").row(0, named=True)
    home_pp = e["winner_value"] if s["winner_team_id"] == s["home_team_id"] else e["loser_value"]
    assert home_pp == pp_home.height
    assert home_goals.filter(pl.col("strength_state") == "6v5").height == 1


def test_mlb_matrix_of_another_season_raises() -> None:
    pbp, sched, wpa, re24 = (_read(f"mlb_{k}_games.parquet") for k in ("pbp", "schedule", "wpa", "re24"))
    with pytest.raises(ValueError, match="no run expectancy"):
        mlb_game_story(pbp, sched, wpa, re24.with_columns(pl.col("season") + 1))


def test_mlb_partial_matrix_raises() -> None:
    pbp, sched, wpa, re24 = (_read(f"mlb_{k}_games.parquet") for k in ("pbp", "schedule", "wpa", "re24"))
    one = sched["game_pk"][0]
    sched = sched.with_columns(pl.when(pl.col("game_pk") == one).then(2099).otherwise(pl.col("season")).alias("season"))
    with pytest.raises(ValueError, match=r"season\(s\) \[2099\]"):
        mlb_game_story(pbp, sched, wpa, re24)


def test_mlb_automatic_runner_who_scores_starts_on_second() -> None:
    import importlib

    mod = importlib.import_module("sportsdataverse.mlb.mlb_game_story")
    pbp, sched, re24 = (
        _read("mlb_pbp_716356.parquet"),
        _read("mlb_schedule_716356.parquet"),
        _read("mlb_re24_2023.parquet"),
    )
    st = mod._states(pbp, re24, mod._games(sched))
    opens = st.filter(
        (pl.col("inning") > 9) & (pl.col("at_bat_index") == pl.col("at_bat_index").min().over("inning", "half"))
    )
    # every extra half opens with him on 2nd; two show him only through the run he scores
    assert opens["base_state"].to_list() == ["_2_"] * 4
    assert opens.filter(pl.col("runs_on_play") > 0).height == 2
    reg_opens = st.filter(
        (pl.col("inning") <= 9) & (pl.col("at_bat_index") == pl.col("at_bat_index").min().over("inning", "half"))
    )
    assert reg_opens["base_state"].unique().to_list() == ["___"]
    # a World Series game has no automatic runner: its extra halves open empty
    pbp, sched = _read("mlb_pbp_748542.parquet"), _read("mlb_schedule_748542.parquet")
    ws = mod._states(pbp, re24, mod._games(sched))
    ws_opens = ws.filter(
        (pl.col("inning") > 9) & (pl.col("at_bat_index") == pl.col("at_bat_index").min().over("inning", "half"))
    )
    assert ws_opens.height == 4
    assert ws_opens["base_state"].unique().to_list() == ["___"]


def _mlb_632666() -> tuple[pl.DataFrame, ...]:
    """Marlins 1 at Mets 2 on 2021-09-28, 9 innings of a 7-inning game first listed, without a score, on 09-01."""
    return (*(_read(f"mlb_{k}_632666.parquet") for k in ("pbp", "schedule", "wpa")), _read("mlb_re24_2021.parquet"))


def test_mlb_postponed_listing_gives_way_to_the_final() -> None:
    pbp, sched, wpa, re24 = _mlb_632666()
    assert sched["home_score"].to_list() == [None, 2]
    want = mlb_game_story(pbp, sched.drop_nulls("home_score"), wpa, re24)
    assert want["summary"].select("home_score", "away_score", "periods_agree").rows() == [(2, 1, True)]
    for rows in (sched, sched.reverse()):
        got = mlb_game_story(pbp, rows, wpa, re24)
        for k in want:
            assert got[k].equals(want[k]), k


def test_mlb_seven_inning_game_goes_to_extras_in_the_8th() -> None:
    import importlib

    mod = importlib.import_module("sportsdataverse.mlb.mlb_game_story")
    pbp, sched, wpa, re24 = _mlb_632666()
    per = mlb_game_story(pbp, sched, wpa, re24)["periods"]
    assert per.filter(pl.col("is_overtime"))["period_label"].to_list() == ["8", "9"]
    # the 8th opens on a double play that puts out the runner placed on 2nd: no base shows him after it
    st = mod._states(pbp, re24, mod._games(sched))
    opens = st.filter(pl.col("at_bat_index") == pl.col("at_bat_index").min().over("inning", "half"))
    assert opens.filter(pl.col("inning") > 7)["base_state"].to_list() == ["_2_"] * 4
    assert opens.filter(pl.col("inning") <= 7)["base_state"].unique().to_list() == ["___"]


def test_mlb_regulation_innings_match_the_stats_api() -> None:
    """Every doubleheader, 7-inning and postseason final of 2019 to 2022, against the API's ``scheduledInnings``."""
    import importlib

    mod = importlib.import_module("sportsdataverse.mlb.mlb_game_story")
    sched = _read("mlb_schedule_doubleheaders_2019_2022.parquet")
    want = sched.select(pl.col("game_pk").alias("game_id"), "api_scheduled_innings").unique()
    got = mod._games(sched).join(want, on="game_id")
    assert got.height == want.height == sched["game_pk"].n_unique()
    assert got.filter(pl.col("api_scheduled_innings") == 7).height == 232
    assert got.filter(pl.col("regulation_periods") != pl.col("api_scheduled_innings")).height == 0
    # a schedule that carries the API's own field is taken at its word
    own = mod._games(
        sched.rename({"api_scheduled_innings": "scheduled_innings"}).with_columns(double_header=pl.lit("N"))
    )
    assert own.sort("game_id")["regulation_periods"].equals(got.sort("game_id")["regulation_periods"])


def test_soccer_summary_passed_twice_counts_once() -> None:
    once, twice = soccer_game_story(_summaries()), soccer_game_story(_summaries() * 2)
    for k in ("summary", "edges", "periods", "performers"):
        assert twice[k].equals(once[k]), k


def test_soccer_without_key_events_has_no_accounting() -> None:
    raw = _summaries()
    scored = next(
        p for p in raw if any("oal" in str(e.get("type", {}).get("text", "")) for e in p.get("keyEvents", []))
    )
    gid = int(scored["header"]["id"])
    stripped = {**scored, "keyEvents": []}
    story = soccer_game_story([stripped])
    edges = story["edges"].filter(pl.col("game_id") == gid)
    assert edges.filter(pl.col("kind") == "accounting").height == 0


def test_soccer_two_finals_for_one_game_raise() -> None:
    raw = _summaries()
    stale = {**raw[0], "header": {**raw[0]["header"]}}
    comp = stale["header"]["competitions"][0]
    stale["header"]["competitions"] = [
        {**comp, "competitors": [{**c, "score": str(int(c.get("score") or 0) + 1)} for c in comp["competitors"]]}
    ]
    with pytest.raises(ValueError, match="different finals"):
        soccer_game_story([raw[0], stale])


def test_mlb_matrix_missing_a_state_raises() -> None:
    pbp, sched, wpa, re24 = (_read(f"mlb_{k}_games.parquet") for k in ("pbp", "schedule", "wpa", "re24"))
    gap = re24.filter(((pl.col("base_state") == "1__") & (pl.col("outs") == 0)) == False)
    with pytest.raises(ValueError, match="some PAs' base-out states"):
        mlb_game_story(pbp, sched, wpa, gap)


def _null_first(df: pl.DataFrame, key: str, n: int) -> pl.DataFrame:
    return df.with_columns(pl.when(pl.int_range(pl.len()) < n).then(None).otherwise(pl.col(key)).alias(key))


@pytest.mark.parametrize("league", ["nhl", "pwhl", "mlb"])
def test_rows_without_a_game_id_are_dropped_with_a_warning(league: str) -> None:
    """A row without a game key belongs to no game: dropped with one warning, as in every other adapter."""
    if league == "mlb":
        pbp, sched, wpa, re24 = (_read(f"mlb_{k}_games.parquet") for k in ("pbp", "schedule", "wpa", "re24"))
        with pytest.warns(UserWarning, match=r"dropped rows without a game_id \(3 pbp, 1 wpa\)$") as rec:
            got = mlb_game_story(_null_first(pbp, "game_pk", 3), sched, _null_first(wpa, "game_id", 1), re24)
        want = mlb_game_story(pbp.slice(3), sched, wpa.slice(1), re24)
    elif league == "nhl":
        pbp, sched, sk = (_read(f"nhl_{k}_games.parquet") for k in ("pbp", "schedule", "skater_box"))
        with pytest.warns(UserWarning, match=r"dropped rows without a game_id \(3 pbp, 1 skater_box\)$") as rec:
            got = nhl_game_story(_null_first(pbp, "game_id", 3), sched, _null_first(sk, "game_id", 1))
        want = nhl_game_story(pbp.slice(3), sched, sk.slice(1))
    else:
        pbp, sched, sk, xg = (_read(f"pwhl_{k}_games.parquet") for k in ("pbp", "schedule", "skater_box", "xg"))
        msg = r"dropped rows without a game_id \(3 pbp, 1 skater_box, 2 xg_shots\)$"
        with pytest.warns(UserWarning, match=msg) as rec:
            got = pwhl_game_story(
                _null_first(pbp, "game_id", 3), sched, _null_first(sk, "game_id", 1), _null_first(xg, "game_id", 2)
            )
        want = pwhl_game_story(pbp.slice(3), sched, sk.slice(1), xg.slice(2))
    assert sum("game_id" in str(w.message) for w in rec) == 1
    assert got["summary"]["game_id"].null_count() == 0
    for k in got:
        assert got[k].equals(want[k]), k


def test_nan_and_blank_game_ids_count_as_missing() -> None:
    """A pandas-built float id keeps NaN and a string id can be blank: both belong to no game."""
    fl = pl.DataFrame({"game_id": [1.0, float("nan"), None, 2.0]})
    st = pl.DataFrame({"game_id": ["1", "", "  ", None, "2"]})
    with pytest.warns(UserWarning, match=r"dropped rows without a game_id \(2 fl, 3 st\)$"):
        f2, s2 = drop_rows_without_game_id(fl=fl, st=st)
    assert f2["game_id"].to_list() == [1.0, 2.0]
    assert s2["game_id"].to_list() == ["1", "2"]


def test_mlb_pbp_that_already_has_game_id_works() -> None:
    """pbp and schedule key on game_pk; a stray game_id column next to it must not collide with the rename."""
    pbp, sched, wpa, re24 = (_read(f"mlb_{k}_games.parquet") for k in ("pbp", "schedule", "wpa", "re24"))
    want = mlb_game_story(pbp, sched, wpa, re24)
    got = mlb_game_story(
        pbp.with_columns(game_id=pl.col("game_pk")), sched.with_columns(game_id=pl.col("game_pk")), wpa, re24
    )
    for k in want:
        assert got[k].equals(want[k]), k


def test_soccer_summary_without_a_game_id_is_skipped_with_a_warning() -> None:
    raw = _summaries()
    no_id = {**raw[0], "header": {k: v for k, v in raw[0]["header"].items() if k != "id"}}
    with pytest.warns(UserWarning, match=r"skipped 1 summaries without a game id$"):
        got = soccer_game_story([no_id, *raw[1:]])
    want = soccer_game_story(raw[1:])
    for k in got:
        assert got[k].equals(want[k]), k


def test_mlb_repeated_wpa_and_re24_rows_count_once() -> None:
    pbp, sched, wpa, re24 = (_read(f"mlb_{k}_games.parquet") for k in ("pbp", "schedule", "wpa", "re24"))
    once = mlb_game_story(pbp, sched, wpa, re24)
    twice = mlb_game_story(pbp, sched, pl.concat([wpa, wpa]), pl.concat([re24, re24]))
    for k in once:
        assert twice[k].equals(once[k]), k


def test_mlb_nan_re24_raises_and_nan_wpa_counts_as_missing() -> None:
    pbp, sched, wpa, re24 = (_read(f"mlb_{k}_games.parquet") for k in ("pbp", "schedule", "wpa", "re24"))
    with pytest.raises(ValueError, match="missing or NaN"):
        mlb_game_story(
            pbp,
            sched,
            wpa,
            re24.with_columns(
                pl.when(pl.int_range(pl.len()) == 0).then(float("nan")).otherwise(pl.col("re")).alias("re")
            ),
        )
    nan_wpa = wpa.with_columns(
        pl.when(pl.col("at_bat_index") == 5).then(float("nan")).otherwise(pl.col("wpa")).alias("wpa")
    )
    got, want = (
        mlb_game_story(pbp, sched, nan_wpa, re24),
        mlb_game_story(pbp, sched, nan_wpa.with_columns(pl.col("wpa").fill_nan(None)), re24),
    )
    assert got["performers"]["value"].is_nan().sum() == 0
    for k in got:
        assert got[k].equals(want[k]), k
