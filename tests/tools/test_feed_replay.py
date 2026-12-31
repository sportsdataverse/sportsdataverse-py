"""Changed-file evidence for the supplemental replay panel (real checked-in captures)."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal
from tools import pr_data_diff as dd

ROOT = Path(__file__).resolve().parents[2]


def test_direct_adapter_and_reader_comparisons(tmp_path):
    cases = dd._complete_plan(list(dd.feeds.extra_cases(ROOT)), {}, set())["replay_cases"]
    results = dd.run_cases(cases, ROOT, ROOT)
    assert not {k: v["error"] for k, v in results.items() if v["error"]}

    def panel(label):
        return [v["frames"] for v in results.values() if v["case"]["parser"] == label]

    assert [len(p[""]) for p in panel("espn.tourschedule")] == [3, 3]
    assert panel("espn.coaches")[0][""].height > 0
    _check_fox_tables(panel)
    _check_lineups(panel("mbb.ncaa_lineups"))
    _check_stints(panel("nhl.stints")[0])
    fox = panel("cfb.fox_summary")
    ncaa = panel("cfb.ncaa_summary")
    assert sum(len(f["plays"]) for f in fox) == 351
    assert sum(len(f["plays"]) for f in ncaa) == 510
    assert sum(len(f["participants"]) for f in ncaa) == 1070
    hockey = panel("hockeytech.events")
    assert sum(len(f["events"]) for f in hockey) == 495
    for frames in hockey:
        for col in ("event", "game_id", "penalty_length"):
            assert frames["events"][col].to_list() == frames["events_pandas"][col].to_list()
        if "on_ice" in frames:
            assert frames["on_ice"].height == 39
            assert not frames["missing_duration"].height
    for mode in ("pandas", "polars"):
        direct = [
            v for v in results.values() if v["case"]["parser"] == "espn.direct_plays" and v["case"]["mode"] == mode
        ]
        total = sum(len(v["frames"][""]) for v in direct)
        total += sum(len(f) for k, f in panel("espn.event_eras")[0].items() if k.endswith(mode))
        assert total == 1617
        for section in ("boxscore_player", "boxscore_team", "plays", "winprobability"):
            assert any(
                v["frames"][""].height and v["native"]
                for v in results.values()
                if v["case"]["parser"] == "espn.summary." + section and v["case"]["mode"] == mode
            )
    assert len(panel("generated.news")[0][""]) == 5
    assert len(panel("generated.plays")[0][""]) == 25

    base, head = tmp_path / "base", tmp_path / "head"
    meta = {"mapped": {}, "uncovered": [], "fixture_index": dd._fixture_index(ROOT, cases)}
    dd.write_profile(base, results, meta)
    report = dd.diff_profiles(base, base)
    assert report.n_compared == sum(len(r["frames"]) for r in results.values())
    assert not report.changed and not report.not_compared
    assert "sportsdataverse._codegen_runtime" in report.ran
    assert len(report.generated) == 2
    text = dd.render(report)
    assert "espn_nba_game_plays" in text and "401584793" in text and "parse_event_plays" in text

    paths = sorted({m.replace(".", "/") + ".py" for m, _, _ in dd.feeds.PANELS.values()})
    text = dd.render(report, changed_files=paths)
    assert all(p in text for p in paths) and "no case" not in text.split("**Not compared**")[0]
    assert sum(report.panels.values()) == 71
    sparse = panel("cfb.fox_gamelog")[0]
    sparse["sparse_pandas"] = sparse["sparse_pandas"].with_columns(pl.col("value").shift(-1))
    mbb = panel("mbb.ncaa_lineups")[0]
    mbb["event_substitutions"] = mbb["event_substitutions"].slice(1)
    stints = panel("nhl.stints")[0]
    stints["through_519"] = stints["before_519"]

    fox[0]["plays"] = fox[0]["plays"].with_columns(pl.col("type").reverse())
    ncaa[0]["participants"] = ncaa[0]["participants"].with_columns(pl.col("player_name").reverse())
    hockey[0]["events"] = hockey[0]["events"].reverse()
    for c in cases:
        if c["parser"].startswith("generated."):
            meta["fixture_index"][c["fixture"]]["sha256"] = None
    dd.write_profile(head, results, meta)
    report = dd.diff_profiles(base, head)
    text = dd.render(report, cap=None)
    assert "game 6470186, event 24 (P1 17:15)" in text
    assert any("[sparse_pandas]" in f.key and f.rows[0][0] == "`value`" for f in report.changed)
    assert any("[through_519]" in f.key for f in report.changed)
    assert not report.generated and "sportsdataverse._codegen_runtime" not in report.ran
    assert {f.rows[0][0] for f in report.changed} >= {"`type`", "`player_name`", "(row order)"}
    # The NBA capture also backs two direct event-play modes.
    assert len(report.not_compared) == 4
    assert all("missing capture fingerprint" in why for _, why in report.not_compared)


def test_missing_penalty_duration_and_secondary_inputs():
    case = next(
        c
        for c in dd.feeds.extra_cases(ROOT)
        if c["parser"] == "hockeytech.events" and c["fixture"].endswith("_42.json")
    )
    case["id"] = "pwhl"
    index = dd._fixture_index(ROOT, [case])
    assert set(index) == {case["fixture"], *dd.feeds.HOCKEY_INPUTS}
    parse = dd._resolve(case, ROOT)

    def missing(payload, **kwargs):
        events = parse(payload, **kwargs)
        if kwargs.get("return_as_pandas"):
            return events
        return events.with_columns(
            pl.when(
                (pl.col("event") == "penalty")
                & (pl.col("time_of_period") == "6:50")
                & (pl.col("period_of_game") == "2")
            )
            .then(None)
            .otherwise(pl.col("penalty_length"))
            .alias("penalty_length")
        )

    frames = dd.feeds.invoke(missing, json.loads((ROOT / case["fixture"]).read_bytes()), case, ROOT, {})
    assert frames["missing_duration"]["sec_from_start"].to_list() == [1610]


def test_transport_traces_remain_distinct_from_frame_coverage(tmp_path):
    traces = dd.http.collect(ROOT)
    assert len(traces) == dd.http.COUNT == 576
    assert not any(dd.http.compare(traces, traces).values())
    a, b, c, d, e = list(traces)[:5]
    changed = dict(traces)
    del changed[a]
    changed[b] = {**changed[b], "routes": []}
    changed[c] = {**changed[c], "attempts": []}
    changed[d] = {**changed[d], "results": []}
    changed[e] = {**changed[e], "input": None}
    assert dd.http.compare(traces, changed) == {
        "missing": [a],
        "changed routes": [b],
        "changed retry counts": [c],
        "changed results": [d],
        "different inputs": [e],
        "errors": [],
    }
    for side, observed in [("base", traces), ("head", changed)]:
        dd.write_profile(tmp_path / side, {}, {"mapped": {}, "uncovered": [], "http_traces": observed})
    report = dd.diff_profiles(tmp_path / "base", tmp_path / "head")
    assert report.failure and not report.n_compared
    text = dd.render(report, changed_files=["sportsdataverse/dl_utils.py"])
    assert "576 expected traces" in text and "1 changed routes" in text and "1 changed retry counts" in text
    assert "sportsdataverse.dl_utils" not in report.ran


def _check_fox_tables(panel):
    for label, n in [("roster", 80), ("gamelog", 400), ("boxscore", 843), ("odds", 2)]:
        frames = panel(f"cfb.fox_{label}")[0]
        for key, frame in frames.items():
            if key.endswith("_polars"):
                assert_frame_equal(frame, frames[key.replace("_polars", "_pandas")], check_exact=True)
        full = frames["complete_polars"].to_dicts()
        assert len(full) == n
        sparse = frames["sparse_polars"].to_dicts()
        if label == "odds":
            assert sparse == [{**full[0], "spread": None, "to_win": None, "total": None}, full[1]]
            continue
        if label == "roster":
            assert sparse == [{**full[0], "ht": None}, *full[1:]]
            rejected = [{**full[0], **{k: None for k in ("player", "pos", "age", "ht", "wt", "college")}}, *full[1:]]
        else:
            # Date and opponent precede the log's 14 values, player precedes the seven passing stats.
            index, width = (6, 14) if label == "gamelog" else (3, 7)
            assert sparse == full[:index] + full[index + 1 :]
            rejected = full[width:]
        for variant in ("duplicate_index", "missing_index"):
            assert frames[f"{variant}_polars"].to_dicts() == rejected


def _check_lineups(games):
    from tests.mbb.test_mbb_ncaa_game_pbp_parity import GAMES, _fixture_html, parse_ncaa_bb_game_pbp

    for mode in ("event", "possession"):
        assert sum(len(g[f"{mode}_plays"]) for g in games) == 1907
        assert sum(len(g[f"{mode}_substitutions"]) for g in games) == 494
        assert sum(len(g[f"{mode}_starters"]) for g in games) == 18
        for game, frames in zip(GAMES["mbb"], games, strict=True):
            actual = frames[f"{mode}_plays"]
            expected = parse_ncaa_bb_game_pbp(_fixture_html(game), game, event_lineups=mode == "event")
            assert_frame_equal(actual.drop("event_index"), expected, check_exact=True)
            assert not frames[f"{mode}_unresolved"].height
            assert frames[f"{mode}_first_appearances"].height
        assert games[0][f"{mode}_starters"]["starters"][0].to_list() == [
            "TOMISLAV.IVISIC",
            "JAKE.DAVIS",
            "DAVID.MIRKOVIC",
            "KEATON.WAGLER",
            "KYLAN.BOSWELL",
        ]


def _check_stints(stints):
    full, before, through = stints["full"], stints["before_519"], stints["through_519"]
    assert [(f.height, f["duration"].sum()) for f in [full, before, through]] == [
        (1241, 10803),
        (199, 1557),
        (200, 1560),
    ]
    assert full.filter(pl.col("duration") != pl.col("end_s") - pl.col("start_s")).is_empty()
    goal = (pl.col("game_id") == 2024020001) & (pl.col("end_s") == 519)
    old, new = (f.filter(goal).row(0, named=True) for f in [before, through])
    assert old["away_ids"] == new["away_ids"] == [8475287, 8476292, 8476474, 8478399, 8480192]
    assert new["xgf_away"] > old["xgf_away"]
    assert through.filter((pl.col("game_id") == 2024020001) & (pl.col("start_s") == 519))["xgf_away"].to_list() == [0.0]
    assert_frame_equal(full.filter(goal), through.filter(goal), check_exact=True)


def test_panel_inputs_are_bound_to_reviewed_readers():
    cases = dd._complete_plan([c for c in dd.feeds.extra_cases(ROOT) if c["parser"] in dd.feeds.PANELS], {}, set())[
        "replay_cases"
    ]
    index = dd._fixture_index(ROOT, cases)
    assert len(index) == 13 and all(entry["sha256"] for entry in index.values())
    for c in cases:
        dd._validate_case(c, dd.PLAN_VERSION)
        for key in ("invoke", "attr", "fixture"):
            with pytest.raises(ValueError):
                dd._validate_case({**c, key: "unregistered"}, dd.PLAN_VERSION)
        with pytest.raises(ValueError):
            dd._validate_case(c, 8)
