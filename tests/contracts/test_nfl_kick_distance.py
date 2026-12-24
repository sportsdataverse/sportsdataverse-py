"""Real extra points and nullified kicks from nfl_model_pbp 1999-2002."""

import json
from pathlib import Path

import polars as pl

from sportsdataverse.validation.findings import CheckContext, Severity
from tools.validation.checks import definitional


def test_kick_diagnostics_preserve_every_error_and_keep_optional_columns_optional():
    rows = json.loads(Path(__file__).with_name("nfl_kick_distance.json").read_text(encoding="utf8"))
    frame = pl.DataFrame(rows)
    ctx = CheckContext(domain="nfl", dataset="nfl_model_pbp", schema={}, join_keys=("game_id", "play_id"))
    for source in (frame, frame.drop("extra_point_attempt")):
        findings = definitional.run("nfl_model_pbp", source, ctx)
        hit = next(f for f in findings if f.locator["rule"] == "kick_distance_requires_kick_play")
        assert hit.metric == 8 and hit.severity is Severity.ERROR
        assert "desc" in hit.sample[0]
        if "extra_point_attempt" in source.columns:
            assert hit.locator["extra_points"] == hit.locator["nullified_kickoffs"] == 4
            assert hit.locator["unexplained_distances"] == 0
        else:
            assert "extra_points" not in hit.locator
