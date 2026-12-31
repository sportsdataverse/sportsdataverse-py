"""The per-stat rating's test against the published one: its models, settings, stored scores and guards.

Fixtures and provenance: ``tests/fixtures/{nba,wnba}_stat_memory/README.md``.
"""

from __future__ import annotations

import datetime as dt
import importlib.util
import json
import pickle
from dataclasses import asdict
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_box_prior import BOX_PRIOR_FEATURES
from sportsdataverse.nba.nba_current_impact import current_impact_prior
from sportsdataverse.nba.nba_stat_memory import NBA_STAT_MEMORY_PARAMS, player_stat_games, stat_line
from sportsdataverse.wnba.wnba_current_impact import (
    WNBA_BOX_PRIOR_PAD_POSS,
    WNBA_CURRENT_IMPACT_PARAMS,
    WNBA_STAT_MEMORY,
    WNBA_STAT_MEMORY_PARAMS,
    wnba_current_impact_prior,
)

_ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("gate_stat_memory", _ROOT / "tools" / "gate_stat_memory.py")
gate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gate)  # type: ignore[union-attr]
_FX = _ROOT / "tests" / "fixtures" / "nba_stat_memory"
_WFX = _FX.parent / "wnba_stat_memory"


@pytest.fixture(scope="module")
def scores() -> pl.DataFrame:
    return pl.read_parquet(_FX / "gate_scores.parquet")


def _result(scores: pl.DataFrame, first: int, last: int) -> dict[str, dict]:
    part = scores.filter(pl.col("season").is_between(first, last))
    return {k: gate.compare(part, k) for k in gate.GROUPS}


@pytest.mark.parametrize(("folder", "params"), [(_FX, NBA_STAT_MEMORY_PARAMS), (_WFX, WNBA_STAT_MEMORY_PARAMS)])
def test_params_are_the_fit(folder, params) -> None:
    got = asdict(params)
    for k, v in json.loads((folder / "fit_params.json").read_text())["params"].items():
        assert got[k] == v, k


def test_models_learn_from_earlier_seasons_only(tmp_path) -> None:
    """One model a season, 2006-2027, each trained on every season before it; a leaking one is refused."""
    models = gate.load_models(_FX / "box_prior_models.json")
    assert list(models) == list(range(gate.START, gate.LAST + 1))
    for s, m in models.items():
        assert m.train_seasons == list(range(gate.FIRST, s))
        assert list(m.feature_names) == list(BOX_PRIOR_FEATURES)
    assert json.loads(gate.dump_models(models)) == json.loads((_FX / "box_prior_models.json").read_text())

    body = json.loads((_FX / "box_prior_models.json").read_text())
    body["models"][-1]["train_seasons"].append(gate.LAST)
    (tmp_path / "leak.json").write_text(json.dumps(body))
    with pytest.raises(ValueError, match="learned from season 2027"):
        gate.load_models(tmp_path / "leak.json")


def test_the_scores_pass_every_frozen_rule(scores) -> None:
    """2014-2026, scored once: observed 0.534 bp (0.280 to 0.761), 12 of 13 seasons."""
    res = _result(scores, 2014, 2026)
    assert gate.verdict(res) == dict.fromkeys(
        ("main", "certainty", "no_harm_early", "no_harm_moved", "no_harm_rookie"), True
    )
    assert res["all"]["gain_bp"] == pytest.approx(0.534, abs=1e-3)
    assert res["all"]["ci95_bp"] == pytest.approx([0.280, 0.761], abs=1e-3)
    assert (res["all"]["seasons_better"], res["all"]["seasons"]) == (12, 13)
    assert _result(scores, *gate.TUNE)["all"]["gain_bp"] == pytest.approx(0.695, abs=1e-3)


def test_the_verdict_can_fail(scores) -> None:
    """With the two versions swapped the same scores break the main and the certainty rules."""
    swapped = scores.with_columns(pl.col("version").replace({"published": "stat", "stat": "published"}))
    rules = gate.verdict(_result(swapped, 2014, 2026))
    assert not any(rules.values())


def test_one_season_is_judged_on_the_pooled_gain(scores) -> None:
    res = _result(scores, 2019, 2019)
    assert res["all"]["ci95_bp"] is None
    assert gate.verdict(res) == {"main": False}  # 2019 is the one season the published rating won
    assert gate.verdict(_result(scores, 2026, 2026)) == {"main": True}


@pytest.mark.parametrize("seasons", [(2014, 2026), (2013, 2014), (2026, 2027)])
def test_used_seasons_are_refused(tmp_path, seasons) -> None:
    with pytest.raises(SystemExit, match="scored once"):
        gate.main(["gate", str(tmp_path), "--raw", str(tmp_path), "--seasons", *map(str, seasons)])


@pytest.mark.parametrize("since", [(), ("--since", "2026-12-21")])
def test_the_forward_check_starts_when_the_version_was_frozen(tmp_path, since) -> None:
    with pytest.raises(SystemExit, match="from 2026-12-22 on"):
        gate.main(["gate", str(tmp_path), "--raw", str(tmp_path), "--seasons", "2027", "2027", *since])


@pytest.mark.parametrize("seasons", [("2014", "2026"), ("2007", "2027")])
def test_the_combining_step_gets_no_used_season(tmp_path, seasons) -> None:
    with pytest.raises(SystemExit, match="scored once"):
        gate.main(["gate", str(tmp_path), "--version", "combine", "--raw", str(tmp_path), "--seasons", *seasons])


@pytest.mark.parametrize("since", [(), ("--since", "2026-12-31")])
def test_the_combining_steps_forward_check_starts_after_its_rule(tmp_path, since) -> None:
    args = ["gate", str(tmp_path), "--version", "combine", "--raw", str(tmp_path), "--seasons", "2027", "2027", *since]
    with pytest.raises(SystemExit, match="2027-01-01 on"):
        gate.main(args)


def test_the_combining_step_is_nba_only(tmp_path) -> None:
    with pytest.raises(SystemExit):
        gate.main(["gate", str(tmp_path), "--version", "combine", "--league", "wnba", "--raw", str(tmp_path)])


def test_two_named_versions_compare_the_same_way(scores) -> None:
    """The comparison follows the names it is given, and swapping them flips the gain."""
    part = scores.filter(pl.col("season").is_between(2007, 2013))
    gain = gate.compare(part, "all")["gain_bp"]
    named = part.with_columns(pl.col("version").replace({"published": "stat", "stat": "combine"}))
    assert gate.judge(named, "stat", "combine")["groups"]["all"]["gain_bp"] == gain > 0
    assert gate.compare(part, "all", "stat", "published")["gain_bp"] == pytest.approx(-gain)


def test_a_combiner_that_read_its_own_season_is_refused(tmp_path) -> None:
    (tmp_path / "combiners").mkdir()
    for season, trained_on in ((2013, (2012, 2013)), (2012, (2011,))):
        fitted = gate.StatCombiner(season=season, trained_on=trained_on, models={})
        (tmp_path / "combiners" / "2013.pkl").write_bytes(pickle.dumps(fitted))
        with pytest.raises(ValueError, match="2013.pkl is season"):
            gate.load_combiner(tmp_path, 2013)


def test_a_combiners_people_are_the_seasons_own(tmp_path) -> None:
    """Age and height come from the season's own file, not from the latest one."""
    page = json.loads((_ROOT / "tests/fixtures/nba_stats/endpoints/leaguedashplayerbiostats.json").read_text())
    table = page["resultSets"][0]
    who, height = (table["headers"].index(c) for c in ("PLAYER_ID", "PLAYER_HEIGHT_INCHES"))
    for season, extra in ((2012, 0), (2013, 1)):
        folder = tmp_path / "leaguedashplayerbiostats" / str(season)
        folder.mkdir(parents=True)
        rows = [[v + extra if i == height else v for i, v in enumerate(r)] for r in table["rowSet"]]
        body = page | {"resultSets": [table | {"rowSet": rows}]}
        (folder / "regular-season_totals.json").write_text(json.dumps(body))
    was, now = (gate.season_people(s, str(tmp_path)) for s in (2012, 2013))
    assert was.columns == ["player_id", "season", "age", "height_in"]
    assert was["player_id"].to_list() == [r[who] for r in table["rowSet"]]
    assert was["height_in"].to_list() == [r[height] for r in table["rowSet"]]
    assert (now["height_in"] - was["height_in"]).unique().to_list() == [1.0]
    with pytest.raises(SystemExit, match="2011 leaguedashplayerbiostats"):
        gate.season_people(2011, str(tmp_path))


def test_outputs_are_bound_to_the_files_they_came_from(tmp_path) -> None:
    source, stamp = tmp_path / "games_2013.parquet", tmp_path / "stat" / "built_from.json"
    source.write_bytes((_FX / "games_2012_2013_slice.parquet").read_bytes())
    gate.bind(stamp, [source])
    gate.bind(stamp, [source])
    source.write_bytes((_FX / "bio_2013_slice.parquet").read_bytes())
    with pytest.raises(SystemExit, match="games_2013.parquet"):
        gate.bind(stamp, [source])
    stamp.unlink()
    (stamp.parent / "priors_2013.parquet").touch()
    with pytest.raises(SystemExit, match="does not say"):
        gate.bind(stamp, [source])


def test_priors_refuse_combiners_of_other_inputs(tmp_path, monkeypatch) -> None:
    """The combiners' own record is checked before any prior is built on them."""
    monkeypatch.setattr(gate, "_games", lambda *a: None)
    (tmp_path / "combine_bio.parquet").write_bytes((_FX / "bio_2013_slice.parquet").read_bytes())
    gate.bind(tmp_path / "combiners" / "inputs.json", [tmp_path / "combine_bio.parquet"])
    (tmp_path / "combine_bio.parquet").write_bytes(b"corrected")
    with pytest.raises(SystemExit, match="combine_bio.parquet"):
        gate.priors(tmp_path, None, None, "", 2013, 1, "combine")
    assert not (tmp_path / "combine").exists()


_THREE = ("published", "stat", "combine")


@pytest.fixture
def corpus(tmp_path, monkeypatch):
    """Three versions of a 2026-27 that is the 100 real games of the slice."""
    logs, teams, poss, bio = (
        pl.read_parquet(_FX / f"{f}_2013_slice.parquet") for f in ("player_logs", "team_logs", "possessions", "bio")
    )
    monkeypatch.setattr(gate, "START", 2027)
    monkeypatch.setattr(gate, "SEASON_GAMES", 100)
    reads: list[int] = []
    monkeypatch.setattr(gate._d38, "_logs", lambda season, raw: reads.append(season) or (logs, teams))
    monkeypatch.setattr(gate._d38, "_poss", lambda season, poss_dir: poss)
    monkeypatch.setattr(gate, "_bio", lambda season, raw: bio)
    games = tmp_path / "games_2027.parquet"
    player_stat_games(logs, poss).with_columns(pl.lit(2027).alias("season")).write_parquet(games)
    inputs = gate._inputs(tmp_path, 2027, None, "")
    assert gate._inputs(tmp_path, 2027, None, "") == inputs
    assert sorted(reads) == [2026, 2027]  # copied once, for every version
    assert not (tmp_path / "inputs" / "bio_2026.parquet").exists()  # nothing reads it
    gate.bind(tmp_path / "combiners" / "inputs.json", [games])
    for v in _THREE:
        gate.bind(tmp_path / v / "built_from.json", [games, *inputs])
        poss.write_parquet(tmp_path / v / "poss_2027.parquet")
    return poss, lambda: gate.check_corpus(tmp_path, list(_THREE), range(2027, 2028))


def test_the_versions_are_scored_on_one_complete_season(corpus, tmp_path, monkeypatch) -> None:
    poss, check = corpus
    check()
    short = poss.filter(pl.col("game_id") != poss["game_id"][0])
    short.write_parquet(tmp_path / "combine" / "poss_2027.parquet")
    with pytest.raises(SystemExit, match="different 2027 possessions"):
        check()
    for v in _THREE:
        short.write_parquet(tmp_path / v / "poss_2027.parquet")
    with pytest.raises(SystemExit, match="1 games of 2027 have no possessions"):
        check()
    monkeypatch.setattr(gate, "SEASON_GAMES", 1230)
    with pytest.raises(SystemExit, match="100 of 1,230 games"):
        check()


def test_the_versions_share_one_per_game_table(corpus, tmp_path) -> None:
    other = tmp_path / "games_2028.parquet"
    other.write_bytes((tmp_path / "games_2027.parquet").read_bytes())
    stamp = tmp_path / "stat" / "built_from.json"
    names = list(json.loads(stamp.read_text()))
    stamp.unlink()
    (stamp.parent / "poss_2027.parquet").rename(tmp_path / "kept")
    gate.bind(stamp, [other, *(tmp_path / f for f in names if not f.startswith("games_"))])
    (tmp_path / "kept").rename(stamp.parent / "poss_2027.parquet")
    with pytest.raises(SystemExit, match="different --last"):
        corpus[1]()


def test_published_priors_read_the_recorded_models(tmp_path, monkeypatch) -> None:
    """The workers get the copy in OUT, so a change of the original cannot slip in."""
    jobs: list[tuple] = []

    class Pool:
        def __init__(self, *a, **k) -> None: ...
        def __enter__(self):
            return self

        def __exit__(self, *a) -> None: ...
        def map(self, fn, todo):
            jobs.extend(todo)
            return []

    monkeypatch.setattr(gate, "ProcessPoolExecutor", Pool)
    monkeypatch.setattr(gate, "_inputs", lambda *a: [])
    for f in ("games_2013.parquet", "box_prior_models.json"):
        (tmp_path / f).touch()
    models = (_FX / "box_prior_models.json").read_bytes()
    original = tmp_path / "elsewhere.json"
    original.write_bytes(models)
    monkeypatch.setattr(gate, "_games", lambda *a: None)
    kept = tmp_path / "box_prior_published.json"
    for source in (original, kept):  # a second run may name the copy itself
        jobs.clear()
        gate.priors(tmp_path, source, None, "", 2013, 1)
        assert {j[4] for j in jobs} == {kept}
    assert kept.read_bytes() == models


@pytest.mark.parametrize("name", ["games_2027.parquet", "inputs/bio_2027.parquet", "inputs/logs_2026.parquet"])
def test_a_rebuilt_input_stops_the_gate(corpus, tmp_path, name) -> None:
    (tmp_path / name).write_bytes(b"corrected")
    with pytest.raises(SystemExit, match="start a new OUT"):
        corpus[1]()


@pytest.mark.parametrize(
    ("version", "name", "since"), [("stat", "", "2026-12-22"), ("combine", "combine_", "2027-01-01")]
)
def test_a_new_season_is_scored_once(tmp_path, version, name, since) -> None:
    (tmp_path / f"gate_{name}2027_2027.json").touch()
    args = ["gate", str(tmp_path), "--version", version, "--raw", str(tmp_path), "--since", since, "--seasons", "2027"]
    with pytest.raises(SystemExit, match="one score of 2027"):
        gate.main([*args, "2027"])
    with pytest.raises(SystemExit, match="one at a time"):
        gate.main([*args, "2028"])


def test_moved_and_rookie_flags() -> None:
    """Three real players of 2012-13: a summer move, the same team as the year before, and a first season."""
    games = pl.read_parquet(_FX / "games_2012_2013_slice.parquet")
    moves = gate.Moves(games)
    new_team, stayed, rookie = 255, 2034, 203100
    team = {p: games.filter((pl.col("player_id") == p) & (pl.col("season") == 2013))["team_id"][0] for p in (255, 2034)}
    players = np.array([[new_team, new_team], [stayed, stayed], [rookie, stayed]])
    teams = np.array([team[new_team], team[stayed], team[stayed]])
    assert moves.moved(players[:2], teams[:2], 2013).tolist() == [True, False]
    assert moves.rookie(players, 2013).tolist() == [False, False, True]

    traded = games.filter((pl.col("player_id") == 202970) & (pl.col("season") == 2013)).sort("game_date")
    first, last = traded["team_id"][0], traded["team_id"][-1]
    assert first != last
    assert moves.moved(np.array([[202970]]), np.array([last]), 2013).tolist() == [True]


def test_wnba_models_stop_before_the_holdout() -> None:
    """One WNBA model a season, 2006-2013, each trained on every season before it."""
    models = gate.load_models(_WFX / "box_prior_models.json")
    assert list(models) == list(range(gate.START, 2014))
    for s, m in models.items():
        assert m.train_seasons == list(range(gate.FIRST, s))
        assert list(m.feature_names) == list(BOX_PRIOR_FEATURES)


@pytest.mark.parametrize("seasons", [(2014, 2026), (2013, 2014), (2026, 2027)])
def test_wnba_used_seasons_are_refused(tmp_path, seasons) -> None:
    with pytest.raises(SystemExit, match="scored once on 2026-12-26"):
        gate.main(["gate", str(tmp_path), "--league", "wnba", "--raw", str(tmp_path), "--seasons", *map(str, seasons)])


def test_wnba_new_seasons_need_a_rule_first(tmp_path) -> None:
    """One season passes on the pooled gain alone, which is the NBA's forward rule, not the WNBA's."""
    with pytest.raises(SystemExit, match="no scoring rule yet"):
        gate.main(["gate", str(tmp_path), "--league", "wnba", "--raw", str(tmp_path), "--seasons", "2027", "2027"])


def test_a_directory_keeps_its_league(tmp_path) -> None:
    """Another league's output directory is refused before anything is read."""
    (tmp_path / "league.txt").write_text("nba")
    with pytest.raises(SystemExit, match="holds league nba"):
        gate.main(["gate", str(tmp_path), "--league", "wnba"])


def test_wnba_prior_takes_the_line() -> None:
    """wnba_current_impact_prior(line=) is the shared prior on that line at the WNBA padding (real 2013 games)."""
    names = ("player_logs", "team_logs", "possessions", "bio")
    p, t, poss, bio = (pl.read_parquet(_WFX / f"{n}_2013_slice.parquet") for n in names)
    d = dt.date(2013, 6, 15)
    line = stat_line(player_stat_games(p, poss), WNBA_STAT_MEMORY, d, 2013)
    args = (p, t, poss, bio, gate.load_models(_WFX / "box_prior_models.json")[2013], d)
    base = wnba_current_impact_prior(*args).sort("player_id")
    got = wnba_current_impact_prior(*args, line=line).sort("player_id")
    assert got.equals(current_impact_prior(*args, pad_poss=WNBA_BOX_PRIOR_PAD_POSS, line=line).sort("player_id"))
    assert got["player_id"].equals(base["player_id"]) and got.height > 100
    assert (got["o_prior"] - base["o_prior"]).abs().max() > 0.05
    assert WNBA_STAT_MEMORY_PARAMS != WNBA_CURRENT_IMPACT_PARAMS


def test_wnba_scores_fail_the_certainty_rule() -> None:
    """2014-2026, scored once: observed 0.732 bp (-0.247 to 1.704), 9 of 13 seasons. Every other rule holds."""
    res = _result(pl.read_parquet(_WFX / "gate_scores.parquet"), 2014, 2026)
    rules = gate.verdict(res)
    assert not rules.pop("certainty")
    assert rules == dict.fromkeys(("main", "no_harm_early", "no_harm_moved", "no_harm_rookie"), True)
    assert res["all"]["gain_bp"] == pytest.approx(0.732, abs=1e-3)
    assert res["all"]["ci95_bp"] == pytest.approx([-0.247, 1.704], abs=1e-3)
    assert (res["all"]["seasons_better"], res["all"]["seasons"]) == (9, 13)


def test_wnba_tuning_scores() -> None:
    """2007-2013, where the settings were chosen: observed 1.409 bp (0.702 to 2.195), 7 of 7 seasons."""
    scores = pl.read_parquet(_WFX / "gate_scores.parquet")
    res = _result(scores, *gate.TUNE)["all"]
    assert res["gain_bp"] == pytest.approx(1.409, abs=1e-3)
    assert res["ci95_bp"] == pytest.approx([0.702, 2.195], abs=1e-3)
    assert res["seasons_better"] == res["seasons"] == 7


def test_wnba_duplicate_weeks_cannot_reweight_the_spent_holdout() -> None:
    scores = pl.read_parquet(_WFX / "gate_scores.parquet").filter(season=2026, group="all")
    week = scores.filter(pl.col("as_of") == pl.col("as_of").min())
    assert set(week["version"]) == {"published", "stat"}
    with pytest.raises(ValueError, match="one pair"):
        gate.compare(pl.concat([scores, week]), "all")
    with pytest.raises(ValueError, match="one pair"):
        gate.compare(scores.slice(1), "all")
