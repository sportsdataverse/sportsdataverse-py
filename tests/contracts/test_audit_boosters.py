"""Read actual shipped boosters. A card copied from another fit must not validate."""

import json
import shutil

from tools.models.audit_boosters import ROOT, audit, inspect_artifact, problems, season_sets


def test_shipped_boosters_agree_with_declared_evidence():
    rows = audit()
    assert not problems(rows)
    assert "mbb/models/wbb_in_game_wp.ubj: missing artifact" in problems(
        [r for r in rows if r["artifact"] != "mbb/models/wbb_in_game_wp.ubj"]
    )


def test_real_card_mismatches_are_reported(tmp_path):
    relative = "sportsdataverse/nba/models/wnba_in_game_wp.ubj"
    path = tmp_path / relative
    path.parent.mkdir(parents=True)
    shutil.copyfile(ROOT / relative, path)
    card = json.loads((ROOT / relative).with_suffix(".card.json").read_bytes())
    assert season_sets(card, ranges=False) == (set(card["training_seasons"]), set(card["holdout_seasons"]))
    card["features"].reverse()
    card["holdout_seasons"].append(card["training_seasons"][0])
    path.with_suffix(".card.json").write_text(json.dumps(card), encoding="utf8")
    assert set(inspect_artifact(path, tmp_path)["conflicts"].split(", ")) == {
        "feature order",
        "season overlap",
        "trainer path",
    }


def test_real_epv_card_cannot_move_a_training_window(tmp_path):
    relative = "sportsdataverse/mbb/models/mbb_epv.ubj"
    path = tmp_path / relative
    path.parent.mkdir(parents=True)
    shutil.copyfile(ROOT / relative, path)
    card = json.loads((ROOT / relative).with_suffix(".card.json").read_bytes())
    for key in ("fit_report", "fitting_script"):
        dest = tmp_path / card[key]
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / card[key], dest)
    sidecar = path.with_suffix(".card.json")
    sidecar.write_text(json.dumps(card), encoding="utf8")
    assert not inspect_artifact(path, tmp_path)["conflicts"]
    # Isolate the league check from unrelated feature and round differences.
    saved = (tmp_path / card["fit_report"]).read_bytes()
    report = json.loads(saved)
    report["league_id"] = "wbb"
    (tmp_path / card["fit_report"]).write_text(json.dumps(report), encoding="utf8")
    assert inspect_artifact(path, tmp_path)["conflicts"] == "fit report"
    (tmp_path / card["fit_report"]).write_bytes(saved)
    card["training_seasons"].pop(0)
    sidecar.write_text(json.dumps(card), encoding="utf8")
    assert inspect_artifact(path, tmp_path)["conflicts"] == "embedded training seasons, fit report"


def test_even_an_unattributed_archive_booster_needs_artifact_evidence(tmp_path):
    relative = "sportsdataverse/nfl/models/ep_model.ubj"
    path = tmp_path / relative
    path.parent.mkdir(parents=True)
    shutil.copyfile(ROOT / relative, path)
    row = inspect_artifact(path, tmp_path)
    assert any(issue.startswith("nfl/models/ep_model.ubj: missing card") for issue in problems([row]))
