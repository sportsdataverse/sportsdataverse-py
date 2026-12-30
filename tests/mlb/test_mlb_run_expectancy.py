"""Tests for the RE24 base-out-state substrate + run-expectancy matrix."""

import json

import polars as pl
import pytest

from sportsdataverse.mlb.mlb_run_expectancy import (
    _season_game_pks,
    mlb_run_expectancy_matrix,
    pbp_base_out_states,
    run_value,
)


def _half():
    # One (game G1, inning 1, top) half-inning, 3 PAs:
    #  PA0: bases empty, 0 out -> single (runner to 1st), 0 runs, 0 out after
    #  PA1: runner on 1st, 0 out -> HR (2 runs), bases empty after, 0 out after
    #  PA2: bases empty, 0 out -> strikeout, 0 runs, 1 out after
    return pl.DataFrame(
        {
            "game_id": ["G1", "G1", "G1"],
            "about_inning": [1, 1, 1],
            "about_half_inning": ["top", "top", "top"],
            "about_at_bat_index": [0, 1, 2],
            "count_outs": [0, 0, 1],
            "result_home_score": [0, 0, 0],
            "result_away_score": [0, 2, 2],
            "matchup_post_on_first_id": ["10", None, None],
            "matchup_post_on_second_id": [None, None, None],
            "matchup_post_on_third_id": [None, None, None],
        }
    )


def test_base_out_reconstruction():
    out = pbp_base_out_states(_half()).sort("at_bat_index")
    rows = out.to_dicts()
    assert [r["base_state"] for r in rows] == ["___", "1__", "___"]
    assert [r["outs_start"] for r in rows] == [0, 0, 0]
    assert [r["runs_on_play"] for r in rows] == [0, 2, 0]
    # runs rest of inning from each PA (suffix sum): 2, 2, 0
    assert [r["runs_rest_of_inning"] for r in rows] == [2, 2, 0]


def _two_halves():
    # Game G1, top 1st then bottom 1st -- the single-half fixture above can't
    # exercise the cross-half-inning score carry (over("game_id") vs
    # over(half_grp) are identical within one half).
    #  top    PA0: away HR (away 1-0), 0 out after
    #  top    PA1: strikeout, 1 out after
    #  bottom PA2: home HR (tie 1-1), 0 out after   <-- FIRST PA of a new half
    #  bottom PA3: strikeout, 1 out after
    return pl.DataFrame(
        {
            "game_id": ["G1", "G1", "G1", "G1"],
            "about_inning": [1, 1, 1, 1],
            "about_half_inning": ["top", "top", "bottom", "bottom"],
            "about_at_bat_index": [0, 1, 2, 3],
            "count_outs": [0, 1, 0, 1],
            "result_home_score": [0, 0, 1, 1],
            "result_away_score": [1, 1, 1, 1],
            "matchup_post_on_first_id": [None, None, None, None],
            "matchup_post_on_second_id": [None, None, None, None],
            "matchup_post_on_third_id": [None, None, None, None],
        }
    )


def test_cross_half_inning_score_carry_and_pre_play_score_diff():
    rows = pbp_base_out_states(_two_halves()).sort("at_bat_index").to_dicts()
    # runs_on_play must carry the score across the half boundary: PA2 (bottom
    # 1st, first PA of the half) scored 1, NOT 2. With over(half_grp) + fill 0
    # it would read 2 (total - 0); over("game_id") gives the correct 2 - 1 = 1.
    assert [r["runs_on_play"] for r in rows] == [1, 0, 1, 0]
    # score_diff is START-OF-PA (pre-play): away leads 1-0 going into PA1 and
    # PA2; the tie has not yet happened at the start of PA2 (post-play of PA2).
    assert [r["score_diff"] for r in rows] == [0, -1, -1, 0]
    # base/outs reset at the half boundary (PA2 starts fresh at ___/0).
    assert [r["base_state"] for r in rows] == ["___", "___", "___", "___"]
    assert [r["outs_start"] for r in rows] == [0, 0, 0, 0]


def test_run_sum_invariant_over_corpus():
    # The load-bearing invariant the README + capture script claim: within a
    # game, sum(runs_on_play) equals the game's final total. Exercises the
    # cross-half-inning carry over thousands of real multi-half games (with
    # over(half_grp) instead of over("game_id"), this fails wholesale).
    pbp = pl.read_parquet("tests/fixtures/mlb_game_state/pbp_corpus.parquet")
    results = pl.read_parquet("tests/fixtures/mlb_game_state/results_corpus.parquet")
    states = pbp_base_out_states(pbp)
    per_game = states.group_by("game_id").agg(pl.col("runs_on_play").sum().alias("runs_sum"))
    assert per_game.schema["game_id"] == results.schema["game_id"]
    chk = per_game.join(
        results.with_columns((pl.col("home_score") + pl.col("away_score")).alias("final_total")),
        on="game_id",
        how="inner",
    )
    assert chk.height >= 4600, f"only {chk.height} games joined -- corpus/results regression"
    mismatches = chk.filter(pl.col("runs_sum") != pl.col("final_total"))
    assert mismatches.height == 0, f"{mismatches.height} games where sum(runs_on_play) != final total"


def test_run_value_uses_matrix():
    m = pl.DataFrame({"base_state": ["___", "1__"], "outs": [0, 0], "re": [0.48, 0.86], "n": [1, 1]})
    # single with nobody on, 0 out: state ___/0 -> 1__/0, 0 runs => 0.86 - 0.48 + 0 = 0.38
    assert abs(run_value("___", 0, "1__", 0, 0, m) - 0.38) < 1e-9


def test_matrix_from_synthetic_pbp_has_24_states():
    pbp = pl.read_parquet("tests/fixtures/mlb_game_state/pbp_corpus.parquet")
    m = mlb_run_expectancy_matrix(pbp=pbp)
    assert set(m.columns) == {"base_state", "outs", "re", "n"}
    assert m.height <= 24 and m["re"].min() >= 0.0


# Real statsapi captures (2023): 718735 CLE @ SEA (10 inn) and 718511 (11 inn;
# the bottom-11 automatic runner scores on the half's first PA, a double, so
# he is on no base afterwards and only ``runners`` shows him).
EXTRA_INNINGS_FIXTURE = "tests/fixtures/mlb_game_state/pbp_extra_innings_2023.parquet"


def _half_openers(pbp):
    states = pbp_base_out_states(pbp).sort(["game_id", "at_bat_index"])
    return states.group_by(["game_id", "inning", "half"], maintain_order=True).first()


def test_extra_innings_automatic_runner_on_second():
    # Since 2020 each extra half-inning starts with a runner placed on 2nd.
    pbp = pl.read_parquet(EXTRA_INNINGS_FIXTURE)
    firsts = _half_openers(pbp)

    extra = firsts.filter(pl.col("inning") >= 10)
    assert extra.height == 6  # 718735 top/bottom 10; 718511 top/bottom 10 and 11
    assert extra["base_state"].unique().to_list() == ["_2_"]
    assert extra["outs_start"].unique().to_list() == [0]
    scored = extra.filter((pl.col("game_id") == "718511") & (pl.col("inning") == 11) & (pl.col("half") == "bottom"))
    assert scored["runs_on_play"].to_list() == [1]

    regulation = firsts.filter(pl.col("inning") <= 9)
    assert regulation.height == 36  # 18 regulation half-innings per game
    assert regulation["base_state"].unique().to_list() == ["___"]


def test_extra_innings_rest_of_half_and_runs_unchanged():
    pbp = pl.read_parquet(EXTRA_INNINGS_FIXTURE)
    states = pbp_base_out_states(pbp).sort(["game_id", "at_bat_index"])
    # 2nd/3rd PA of 718735 top 10 still read the previous PA's post-occupancy.
    top10 = states.filter((pl.col("game_id") == "718735") & (pl.col("inning") == 10) & (pl.col("half") == "top"))
    assert top10["base_state"].to_list()[:3] == ["_2_", "_2_", "12_"]
    # Every run counted once: per-game runs_on_play sums to the final score.
    final = pbp.sort("about_at_bat_index").group_by("game_id").last()
    runs = states.group_by("game_id").agg(pl.col("runs_on_play").sum())
    j = final.join(runs, on="game_id", validate="1:1")
    assert (j["runs_on_play"] == j["result_home_score"] + j["result_away_score"]).all()


def test_extra_innings_without_signal_columns_keeps_empty_start():
    # Older captures (the 1999-2002 oracle corpus) carry neither
    # matchup_batter_id nor runners; behavior there must not change.
    pbp = pl.read_parquet(EXTRA_INNINGS_FIXTURE).drop("matchup_batter_id", "runners")
    assert _half_openers(pbp)["base_state"].unique().to_list() == ["___"]


# Real statsapi schedule for 2000-04-12/13 (trimmed to gamePk, date, status, teams): game 5028 was
# suspended on the 12th and resumed on the 13th, so the schedule lists it on both dates.
SCHEDULE_FIXTURE = "tests/fixtures/mlb_game_state/schedule_2000_04_12_13.json"
CORPUS = "tests/fixtures/mlb_game_state/pbp_corpus.parquet"


def test_season_game_pks_lists_a_suspended_game_once(monkeypatch):
    import sportsdataverse.mlb.mlb_api_extra as api_extra

    with open(SCHEDULE_FIXTURE, encoding="utf-8") as fh:
        raw = json.load(fh)
    listed = [g["gamePk"] for d in raw["dates"] for g in d["games"] if g["status"]["codedGameState"] == "F"]
    assert listed.count(5028) == 2
    monkeypatch.setattr(api_extra, "mlb_schedule", lambda **_: raw)
    pks = _season_game_pks(2000)
    assert pks.count(5028) == 1
    assert pks == list(dict.fromkeys(listed))


def test_twice_collected_games_count_once():
    # The corpus collected 5028 and 6146 twice (both listed on two schedule dates): 155 repeated PAs.
    pbp = pl.read_parquet(CORPUS)
    states = pbp_base_out_states(pbp)
    for game_id in ("5028", "6146"):
        raw = pbp.filter(pl.col("game_id") == game_id)
        assert raw.height == 2 * raw["about_at_bat_index"].n_unique()
        assert states.filter(pl.col("game_id") == game_id).height == raw["about_at_bat_index"].n_unique()
    deduped = pbp.unique(subset=["game_id", "about_at_bat_index"], keep="first", maintain_order=True)
    assert states.height == deduped.height == pbp.height - 155
    assert mlb_run_expectancy_matrix(pbp=pbp).equals(mlb_run_expectancy_matrix(pbp=deduped))


def test_final_schedule_keeps_doubleheader_and_excludes_cancelled_and_playoffs(monkeypatch):
    import sportsdataverse.mlb.mlb_api_extra as api_extra

    dates = []
    for path in (
        "mlb_api/schedule_2024_09_29",
        "mlb_game_state/schedule_2024_09_30",
        "mlb_api/schedule_postseason_2024",
    ):
        with open(f"tests/fixtures/{path}.json", encoding="utf-8") as f:
            dates.extend(json.load(f)["dates"])
    calls = []

    def read(*, season, game_type):
        calls.append((season, game_type))
        return {"dates": dates}

    monkeypatch.setattr(api_extra, "mlb_schedule", read)
    ids = _season_game_pks([2024, 2024])
    assert calls == [(2024, "R")]
    assert len(ids) == len(set(ids)) == 16
    assert ids[-2:] == [747139, 747064]
    assert ids[:-2] == [g["gamePk"] for g in dates[0]["games"] if g["status"]["detailedState"] == "Final"]
    del dates[1]["games"][0]["gamePk"]
    with pytest.raises(ValueError, match="gamePk"):
        _season_game_pks(2024)
