"""Use the captured NWSL season and CBS failures to distinguish coverage from data."""

from pathlib import Path

from tools import pr_data_diff as dd

ROOT = Path(__file__).parents[2]


def test_empty_stages_cannot_supply_positive_evidence(tmp_path):
    plan = dd.build_plan(ROOT)
    cases = [c for c in plan["replay_cases"] if c["parser"] in ("nwsl_api.stages", "nwsl_api.standings")]
    assert len(cases) == 4
    results = dd.run_cases(cases, ROOT, ROOT)
    manifest = dd.write_profile(tmp_path, results, {"negative_examples": dd._negative_examples(ROOT)})
    evidence = manifest["reader_evidence"]
    assert list(evidence["nwsl_api.stages"].values()) == ["empty", "empty"]
    assert list(evidence["nwsl_api.standings"].values()) == ["nonempty", "nonempty"]
    assert evidence["cbs_napi.league"] == {"auth_401": "refused"}
    assert evidence["cbs_napi.game_scoring_plays"] == {"warnings_404": "no data"}
    assert evidence["nhl_api_web.smartlinks"] == {"smartlinks_empty": "empty"}
    assert evidence["cbs_napi.game_boxscore"] == {"boxscore_auth_401": "refused"}
    assert all("refused" in evidence[f"cbs_napi.game_{key}"].values() for key in ("lineup", "outcomes"))
    assert evidence["on3.team_ranking"] == {"on3_examples": "no data"}
    assert "on3.team_ranking" in plan["uncovered"]
    groups = dd._active_gap_groups(plan["coverage"]["gaps"], evidence)
    assert "nhl_api_web.smartlinks" in groups["No rows in archive"]
    assert "cbs_napi.game_boxscore" in groups["Access refused in archive"]
    active = [k for k, row in plan["coverage"]["gaps"].items() if row["status"] == "active"]
    assert sorted(sum(groups.values(), [])) == sorted(active)
    assert len(manifest["cases"]) == 4
    # One failed backend must remain visible alongside the successful one.
    key = next(iter(evidence["nwsl_api.standings"]))
    manifest["cases"][key]["error"] = "read failed"
    assert set(dd._reader_evidence(manifest)["nwsl_api.standings"].values()) == {"nonempty", "unverified"}
    mixed = {"reader_evidence": dd._reader_evidence(manifest)}
    assert not dd._positive_changes(manifest, mixed)
    remaining = next(cid for cid in evidence["nwsl_api.standings"] if cid != key)
    manifest["cases"][remaining]["error"] = "read failed"
    lost = {"reader_evidence": dd._reader_evidence(manifest)}
    assert dd._positive_changes(mixed, lost) == {"Lost nonempty coverage": ["nwsl_api.standings"]}
    assert dd._positive_changes(lost, mixed) == {"Gained nonempty coverage": ["nwsl_api.standings"]}
    assert not dd._positive_changes({}, mixed)
    assert not dd._positive_changes(mixed, {})
