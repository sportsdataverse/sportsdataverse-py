"""Opening rows projected from the 24 December replay of the frozen #1612 cohort."""

import json

import pytest

from tools.validation.cfb_opening_review import review


ROWS = [
    {
        "game": 400787442,
        "season": 2015,
        "status": "changed",
        "home_win": True,
        "cohort": "same book correction",
        "paired": [
            {"id": 400787442101849902, "home_wp_before": 0.48829367756843567, "new_home_wp": 0.48829367756843567}
        ],
    },
    {
        "game": 400869211,
        "season": 2016,
        "status": "changed",
        "home_win": True,
        "cohort": "no eligible book",
        "paired": [
            {"id": 400869211101849902, "home_wp_before": 0.41597503423690796, "new_home_wp": 0.5946972966194153}
        ],
    },
]


def test_first_play_gets_one_vote_per_game(tmp_path):
    path = tmp_path / "replay.jsonl"
    source = "".join(json.dumps(row) + "\n" for row in ROWS)
    path.write_text(source, encoding="utf8")
    report = review(path)
    assert report["needs_dated_quotes"] == [{"game": 400869211, "season": 2016}]
    assert report["overall"]["games"] == 2
    assert report["by_availability"]["eligible"]["delta"] == 0
    delta = (1 - 0.5946972966194153) ** 2 - (1 - 0.41597503423690796) ** 2
    assert report["overall"]["delta"] == pytest.approx(delta / 2)
    path.write_text(source + source, encoding="utf8")
    with pytest.raises(ValueError, match="repeated game"):
        review(path)


def test_unclassified_game_cannot_be_treated_as_eligible(tmp_path):
    path = tmp_path / "replay.jsonl"
    path.write_text(json.dumps(dict(ROWS[0], cohort=None)), encoding="utf8")
    with pytest.raises(ValueError, match="Unknown opening cohort"):
        review(path)
