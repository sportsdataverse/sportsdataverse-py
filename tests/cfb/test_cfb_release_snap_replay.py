"""#415 real snap failures on espn_cfb_model_pbp, replayed against cfbfastR-cfb-raw@e76013546f.

Each fixture retains the complete drives, box, scoring plays, game, header
and available odds. The expected state is keyed by the exact ESPN play ID.
No data fetching and no matching to a nearby play.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from tools.validation.checks.definitional import RULES

FIX = Path(__file__).parent / "fixtures" / "snap_replay"
CASES = {
    302542097: [(302542097001, 1, 10, 70)],
    302892534: [(302892534163, 1, 10, 99)],
    312532449: [(312532449107, 2, 11, 67)],
    312600055: [(312600055096, 1, 10, 99)],
    322522026: [(322522026125, 2, None, 9), (322522026133, 2, None, 6)],
    322802247: [(322802247118, 2, None, 9)],
    322802449: [(322802449055, 3, 6, 16)],
    332502449: [(332502449156, 3, 8, 58)],
    332852449: [(332852449106, 2, 6, 83)],
    400799943: [(400799943103908313, 1, 1, 1)],
    400868938: [(400868938105000255, 1, 10, 15)],
    401420807: [(401420807103854608, 2, 10, 20)],
}

pytestmark = [
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]


@pytest.mark.parametrize("game", CASES)
def test_release_snap_keys_survive_and_no_bounds_fail_on_replay(game):
    with gzip.open(FIX / f"{game}.json.gz", "rt", encoding="utf8") as f:
        summary = json.load(f)
    proc = CFBPlayProcess(gameId=game, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    frame = proc.plays_frame
    ids = [row[0] for row in CASES[game]]
    matching = frame.filter(pl.col("id").is_in(ids)).sort("id")
    # Three 2012 negatives (-155, -48, -44) have no reliable line to gain.
    # They must stay unknown, even on a second down inside the ten.
    assert matching.select("id", "start.down", "start.distance", "start.yardsToEndzone").rows() == CASES[game]
    if game == 401420807:
        assert matching.select("completion", "pass").row(0) == (True, True)
    checks = {
        "completion_requires_pass",
        "scrimmage_down_in_1_4",
        "distance_non_negative",
        "scrimmage_yards_to_endzone_1_99",
    }
    failures = frame.select(**{r.name: r.violation.sum() for r in RULES["cfb_model_pbp"] if r.name in checks})
    assert failures.to_dicts() == [dict.fromkeys(checks, 0)]
