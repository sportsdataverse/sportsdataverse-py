"""Changed-file evidence for the supplemental replay panel (real checked-in captures)."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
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
        assert total == 1496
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

    fox[0]["plays"] = fox[0]["plays"].with_columns(pl.col("type").reverse())
    ncaa[0]["participants"] = ncaa[0]["participants"].with_columns(pl.col("player_name").reverse())
    hockey[0]["events"] = hockey[0]["events"].reverse()
    for c in cases:
        if c["parser"].startswith("generated."):
            meta["fixture_index"][c["fixture"]]["sha256"] = None
    dd.write_profile(head, results, meta)
    report = dd.diff_profiles(base, head)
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
