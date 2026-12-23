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
    relative = "sportsdataverse/nba/models/nba_in_game_wp.ubj"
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
