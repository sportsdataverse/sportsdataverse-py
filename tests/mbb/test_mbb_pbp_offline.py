"""``espn_mbb_pbp`` offline on a committed ESPN capture (C-L18: the module's only other test is live-gated).

The capture is 401830342, UTU @ MVSU, 2025-11-15, double overtime (provenance:
``tests/fixtures/espn/basketball_pbp/README.md``). Every value is read back against the
raw ESPN payload, never against stored processor output.
"""

from __future__ import annotations

import copy
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb import espn_mbb_pbp, mbb_pbp

CAPTURE = Path(__file__).resolve().parents[1] / "fixtures" / "espn" / "basketball_pbp" / "mbb_401830342.json.gz"


class _Resp:
    def __init__(self, payload: dict) -> None:
        self._payload = payload

    def json(self) -> dict:
        return copy.deepcopy(self._payload)


def test_mbb_pbp_offline_reads_every_play_off_the_raw_clock(monkeypatch) -> None:
    with gzip.open(CAPTURE, "rt", encoding="utf-8") as f:
        raw = json.load(f)
    monkeypatch.setattr(mbb_pbp, "download", lambda url, **kwargs: _Resp(raw))
    out = espn_mbb_pbp(game_id=401830342, return_parsed=False)
    plays = pl.from_dicts(out["plays"], infer_schema_length=None)

    assert out["gameId"] == 401830342
    assert plays["id"].to_list() == [int(p["id"]) for p in raw["plays"]]
    assert plays["period.number"].to_list() == [p["period"]["number"] for p in raw["plays"]]
    assert plays["period.number"].max() == 4  # two halves + 2OT

    clock = [60 * int(m) + int(s) for m, s in (p["clock"]["displayValue"].split(":") for p in raw["plays"])]
    assert plays["start.period_seconds_remaining"].to_list() == clock
    assert plays["start.game_seconds_remaining"].to_list() == [
        c + 1200 if p["period"]["number"] == 1 else c for c, p in zip(clock, raw["plays"])
    ]
    assert (plays["end.game_seconds_remaining"] <= plays["start.game_seconds_remaining"]).all()

    final = {int(t["id"]): int(t["score"]) for t in raw["header"]["competitions"][0]["competitors"]}
    last = plays.row(-1, named=True)
    assert (last["homeScore"], last["awayScore"]) == (final[last["homeTeamId"]], final[last["awayTeamId"]])


@pytest.mark.parametrize("end", [100, None], ids=["first-half", "double-overtime"])
def test_team_timeout_ids_follow_the_capture_through_overtime(monkeypatch, end: int | None) -> None:
    with gzip.open(CAPTURE, "rt", encoding="utf-8") as f:
        raw = json.load(f)
    # Replay both a first-half snapshot and the complete game. TV timeouts have no team.
    events = raw["plays"][:end]
    monkeypatch.setattr(mbb_pbp, "download", lambda url, **kwargs: _Resp({**raw, "plays": events}))
    result = espn_mbb_pbp(game_id=401830342, return_parsed=False)
    expected = {int(team["id"]): {"1": [], "2": []} for team in raw["header"]["competitions"][0]["competitors"]}
    for play in events:
        if play["type"]["id"] in {"578", "579"}:
            half = "1" if play["period"]["number"] == 1 else "2"
            expected[int(play["team"]["id"])][half].append(int(play["id"]))
    assert result["timeouts"] == expected
    assert [(p["id"], p["homeScore"], p["awayScore"]) for p in result["plays"]] == [
        (int(p["id"]), p["homeScore"], p["awayScore"]) for p in events
    ]


def test_raw_summary_keeps_historical_section_defaults_and_order():
    summary = json.loads(gzip.decompress(CAPTURE.read_bytes()))
    summary.pop("videos", None)
    summary.pop("article", None)
    kwargs = dict(raw=True, return_parsed=False, return_as_pandas=False)
    first = mbb_pbp._mbb_pbp_from_summary(401830342, summary, **kwargs)
    assert list(first)[0] == "boxscore" and list(first)[-1] == "timeouts"
    assert first["article"] == [] and first["videos"] == {}
    assert first["plays"] == summary["plays"]
    first["article"].append(first["header"])
    assert mbb_pbp._mbb_pbp_from_summary(401830342, summary, **kwargs)["article"] == []


def test_halves_repair_respects_overtime_and_terminal_clocks():
    from sportsdataverse.mbb.mbb_play_by_play import _repair_halves_clock

    summary = json.loads(gzip.decompress(CAPTURE.read_bytes()))
    released = mbb_pbp._mbb_pbp_from_summary(401830342, summary, raw=False, return_parsed=True, return_as_pandas=False)
    quarters = released.with_columns(start_quarter_seconds_remaining=pl.col("start_period_seconds_remaining"))
    fixed = _repair_halves_clock(quarters)
    assert fixed["period_number"].max() == 4
    for period in (1, 2, 3, 4):
        group = fixed.filter(pl.col("period_number") == period)
        assert group["end_game_seconds_remaining"][-1] == {1: 1200, 2: 0, 3: 0, 4: None}[period]
