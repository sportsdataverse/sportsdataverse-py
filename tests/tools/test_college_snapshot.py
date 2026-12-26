"""A partial replay must require the requested dataset and identify it by tag."""

import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.football_snapshot import _college_details, _college_error_keys, _college_plays, snapshot


def test_college_scope_still_requires_college_seasons(tmp_path):
    with pytest.raises(FileNotFoundError, match="espn_cfb_model_pbp"):
        snapshot(tmp_path, college_only=True)


def test_equal_counts_do_not_hide_a_changed_violation(tmp_path):
    # Project five real violations from the pinned season. Both windows share
    # the same first three rows, which is the validator's entire sample.
    capture = json.loads((Path(__file__).parents[1] / "fixtures/ci/cfb-play-keys.json").read_bytes())
    rows = pl.DataFrame(capture["rows"], schema_overrides={"passer_player_name": pl.String})
    asset = capture["asset"]
    roots = (tmp_path / "prior", tmp_path / "next")
    change = {"asset": "cfb_model_pbp/" + asset}
    for name, root, window in zip(("before", "after"), roots, (rows.head(4), rows[[0, 1, 2, 4]]), strict=True):
        path = root / "espn_cfb_model_pbp" / asset
        path.parent.mkdir(parents=True)
        window.write_parquet(path)
        change[name] = hashlib.sha256(path.read_bytes()).hexdigest()
    _college_details([change], *roots)
    delta = change["plays"]
    keys = rows.select("game_id", "id").to_dicts()
    assert delta["shared"] == 3
    assert delta["rules"]["passer_populated_on_pass"] == {
        "severity": "error",
        "removed": [keys[3]],
        "added": [keys[4]],
        "retained": 3,
    }
    with pytest.raises(ValueError, match="snapshot mismatch"):
        _college_details([change], *reversed(roots))
    with pytest.raises(ValueError, match="duplicate"):
        _college_plays(rows, pl.concat([rows, rows]), rows["season"][0])


def test_current_error_keys_include_all_violations_even_beyond_the_sample(tmp_path):
    capture = json.loads((Path(__file__).parents[1] / "fixtures/ci/cfb-play-keys.json").read_bytes())
    rows = pl.DataFrame(capture["rows"], schema_overrides={"passer_player_name": pl.String})
    asset = "cfb_model_pbp/" + capture["asset"]
    path = tmp_path / "espn_cfb_model_pbp" / capture["asset"]
    path.parent.mkdir()
    rows.reverse().write_parquet(path)
    label = "definitional/passer_populated_on_pass"
    finding = {"violations": rows.height}
    assets = {asset: {"sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "errors": {label: finding}}}
    assert _college_error_keys(tmp_path, assets) == [
        {"asset": asset, "check": label, **key} for key in rows.select("game_id", "id").sort("game_id", "id").to_dicts()
    ]
    finding["violations"] -= 1
    with pytest.raises(ValueError, match="Violation count"):
        _college_error_keys(tmp_path, assets)
    rows.head(3).write_parquet(path)
    with pytest.raises(ValueError, match="snapshot mismatch"):
        _college_error_keys(tmp_path, assets)
