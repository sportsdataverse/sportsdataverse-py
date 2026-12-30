"""Replay the December 28 examples using game slices from byte-verified releases."""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation import box_evidence, box_report
from tools.validation.box_baseball_evidence import _candidate

_FIXTURES = Path(__file__).parent / "fixtures" / "weekly_box_examples"


def _load(tags, folder):
    frames = [pl.read_parquet(_FIXTURES / f"{tag}.parquet") for tag in tags]
    return box_report.SourceBatch(season=2026, newest=2026, frames=frames, inputs=[])


def test_weekly_evidence_is_additive_and_survives_history(tmp_path, monkeypatch):
    # Replay the original unresolved attribution before applying the new roster guard.
    monkeypatch.setattr(box_report.box_v3_identity, "adjust", lambda plays, player, rebuilt: rebuilt)
    source = "WNBA.com"
    monkeypatch.setattr(box_report, "SOURCES", {source: box_report.SOURCES[source]})
    monkeypatch.setattr(box_report, "_load", _load)
    path = tmp_path / "weekly.json"
    assert box_report.main(["--out", str(path)]) == 0
    levels = json.loads(path.read_text(encoding="utf8"))["sources"][source]["levels"]
    assert "evidence" not in levels["team"]
    player = levels["player"]
    assert player["example"] == {
        "game_id": "1022600001",
        "player_id": 1629566,
        "team_id": 1611661313,
        "stat": "ast",
        "official": 1,
        "rebuilt": 0,
    }
    evidence = player["evidence"]
    assert evidence["player"]["direct_events"] > 0
    assert evidence["player"]["unique_passer_mentions"] == 0
    assert evidence["assists"]["name_not_observed"] >= 1
    assert "Xu" not in json.dumps(evidence)
    assert "game 1022600001" in path.with_suffix(".md").read_text(encoding="utf8")
    week = box_report.trend([path])[source]["reports"][0]
    assert week["levels"]["player"]["evidence"] == evidence


@pytest.mark.parametrize(
    ("contest", "school", "player", "ab"),
    [
        ("6483552", "Troy", None, 29),
        ("6437824", "Sacramento St.", "pimentelguerrero", 3),
    ],
)
def test_baseball_isolates_official_example_and_preserves_unpaired_keys(contest, school, player, ab):
    name = "NCAA baseball"
    frames = _load(box_report.SOURCES[name][0], None).frames
    pairs = box_report._college_baseball(*frames)
    level = "player" if player else "team"
    keys = {"game_id": contest, "team_id": school}
    if player:
        keys["player_id"] = player
    ours, official, _ = pairs[level]
    assert official.filter(**keys)["ab"].item() == ab
    if player:
        assert ours.filter(**keys)["ab"].item() == ab
        # The diagnostic must still identify the original unresolved name on raw credits.
        _, raw = box_report.src.ncaa_baseball_box(frames[0])
        assert raw.filter(**keys).is_empty()
        pairs[level] = (raw, official, pairs[level][2])
    else:
        assert ours.filter(**keys)["ab"].item() == 30
    levels = {level: {"example": {**keys, "stat": "ab", "official": ab, "rebuilt": 0 if player else 30}}}
    box_evidence.attach(name, frames, pairs, levels)
    evidence = levels[level]["evidence"]
    assert evidence["possible_short_name"] is bool(player)
    if player:
        assert evidence["official_only_batters"] > 0
        assert evidence["rebuilt_only_batters"] > 0
    else:
        assert evidence["at_bats"] == evidence["rebuilt_player_ab"] == 30
        assert evidence["official_player_ab"] == 29
        assert evidence["rebuilt_minus_official_sample"] == [1]
        assert evidence["sacrifices"] == 2
        assert evidence["bunt_choices"] == 3  # play 14 belongs to a different batter
        assert evidence["bunt_choices_on_differing_lines"] == 2
        assert evidence["bunt_play_number_sample"] == [28, 95]
        pairs["player"] = (pairs["player"][0], pairs["player"][1].with_columns(ab=pl.lit(None)), ["ab"])
        box_evidence.attach(name, frames, pairs, levels)
        assert levels[level]["evidence"]["official_player_ab"] is None


def test_prefix_must_be_long_unique_and_unpaired():
    name, short = "pimentelguerrero", "pimentelgue"
    assert not _candidate({short: 3}, {name: 3, short + "r": 2}, name)
    assert not _candidate({short: 3}, {name: 3, short: 1}, name)
    assert not _candidate({short: 2}, {name: 3}, name)
    assert not _candidate({short[:6]: 3}, {name: 3}, name)


def test_trace_failure_is_local_and_cannot_leak_text(monkeypatch):
    frames = _load(box_report.SOURCES["WNBA.com"][0], None).frames
    levels = {"player": {"games": 1, "example": {"game_id": "1022600001"}}, "team": {"example": None}}

    def broken(*args):
        raise ValueError("never export this")

    monkeypatch.setattr(box_evidence, "basketball", broken)
    box_evidence.attach("WNBA.com", frames, {}, levels)
    assert levels["player"]["games"] == 1
    assert levels["player"]["evidence"]["reason"] == "ValueError"
    assert "never export" not in json.dumps(levels)
    assert "evidence" not in levels["team"]
    unsafe = {"example": {"game_id": "|bad"}, "evidence": {"flags": ["<hidden>"]}}
    assert box_evidence.summary(unsafe).endswith("see JSON counts")


def test_corrupted_game_key_does_not_materialize_an_entire_season(monkeypatch):
    plays = _load(box_report.SOURCES["WNBA.com"][0], None).frames[0].select("game_id")
    levels = {"player": {"example": {"game_id": "1022600001"}}}
    box_evidence.attach("WNBA.com", [pl.concat([plays] * 22)], {}, levels)
    assert levels["player"]["evidence"]["status"] == "unavailable"
    for malformed in ({"flags": [None]}, {"flags": [], "count": float("nan")}):
        monkeypatch.setattr(box_evidence, "basketball", lambda *args, value=malformed: value)
        box_evidence.attach("WNBA.com", [plays], {}, levels)
        assert levels["player"]["evidence"]["status"] == "unavailable"
        json.dumps(levels, allow_nan=False)
