"""ESPN NHL pbp clock columns on real captures (task 2.15, C-NF-4).

ESPN's NHL ``clock.displayValue`` is ELAPSED time in the period. The oracle is that raw clock
and, for the 2024 Stanley Cup Final G7, the NHL API's own ``timeRemaining`` on the same goals.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nhl import nhl_pbp

FIXTURES = Path(__file__).parent.parent / "fixtures"
CAPTURES = {
    # 2024 SCF G7 FLA-EDM, postseason, regulation only.
    401675111: FIXTURES / "espn" / "summary_nhl.json",
    # 2024 WCF G1 DAL-EDM, postseason, double overtime (20-minute OT periods).
    401672983: FIXTURES / "nhl_espn_pbp" / "summary_401672983.json",
    # 2025-01-11 MTL-DAL, regular season, 5-minute overtime and shootout.
    401688272: FIXTURES / "nhl_espn_pbp" / "summary_401688272.json",
}
COLS = [f"{edge}.{scope}_seconds_remaining" for edge in ("start", "end") for scope in ("period", "game")]


def test_typing_compatibility_in_fresh_wildcard_imports():
    script = """
import typing as _typing
from sportsdataverse.nhl.nhl_pbp import *
module = {key for key in globals() if not key.startswith("_")}
assert module == {
    "annotations", "Dict", "download", "espn_nhl_pbp", "flatten_json_iterative",
    "helper_nhl_game_data", "helper_nhl_pbp", "helper_nhl_pbp_features", "helper_nhl_pickcenter",
    "json", "key_check", "nhl_pbp_disk", "np", "os", "pd", "pl", "re",
}, module
assert Dict is _typing.Dict
del Dict
from sportsdataverse.nhl import *
assert Dict is _typing.Dict
"""
    subprocess.run([sys.executable, "-c", script], check=True, cwd=FIXTURES.parents[1])


def _plays(game_id: int, monkeypatch: pytest.MonkeyPatch) -> pl.DataFrame:
    summary = json.loads(CAPTURES[game_id].read_text(encoding="utf-8"))
    monkeypatch.setattr(nhl_pbp, "_download_json", lambda *a, **k: summary)
    plays = pl.DataFrame(nhl_pbp.espn_nhl_pbp(game_id)["plays"], infer_schema_length=None)
    assert plays.height == len(summary["plays"])
    return plays.select("period.number", "clock.displayValue", "seasonType", *COLS)


@pytest.mark.parametrize("game_id", sorted(CAPTURES))
def test_clock_remaining_end_not_after_start(game_id: int, monkeypatch: pytest.MonkeyPatch) -> None:
    df = _plays(game_id, monkeypatch)
    for scope in ("period", "game"):
        start, end = pl.col(f"start.{scope}_seconds_remaining"), pl.col(f"end.{scope}_seconds_remaining")
        assert df.filter(end > start).height == 0, scope
        # The game's last row has no next row; every other row has an end.
        assert df[f"end.{scope}_seconds_remaining"].null_count() == 1
        assert df[f"end.{scope}_seconds_remaining"][-1] is None


@pytest.mark.parametrize("game_id", sorted(CAPTURES))
def test_clock_remaining_decreases_within_period(game_id: int, monkeypatch: pytest.MonkeyPatch) -> None:
    df = _plays(game_id, monkeypatch).with_columns(
        d=pl.col("start.game_seconds_remaining").diff().over("period.number"),
        last=pl.col("period.number") != pl.col("period.number").shift(-1),
        next_start=pl.col("start.game_seconds_remaining").shift(-1),
        next_pstart=pl.col("start.period_seconds_remaining").shift(-1),
    )
    assert df.filter(pl.col("d") > 0).height == 0
    # Within a period a row ends where the next starts; the last row of a period ends at 0:00.
    mid = df.filter(pl.col("last") == False)
    assert (mid["end.game_seconds_remaining"] == mid["next_start"]).all()
    assert (mid["end.period_seconds_remaining"] == mid["next_pstart"]).all()
    assert (df.filter(pl.col("last") == True)["end.period_seconds_remaining"].drop_nulls() == 0).all()


@pytest.mark.parametrize("game_id", sorted(CAPTURES))
def test_clock_remaining_is_period_length_less_elapsed(game_id: int, monkeypatch: pytest.MonkeyPatch) -> None:
    df = _plays(game_id, monkeypatch)
    mm = df["clock.displayValue"].str.split(":").list
    elapsed = mm.get(0).cast(pl.Int64) * 60 + mm.get(1).cast(pl.Int64)
    remaining = df["start.period_seconds_remaining"].cast(pl.Int64)
    total = elapsed + remaining
    periods = df["period.number"]
    postseason = int(df["seasonType"][0]) == 3
    for p, length in {1: 1200, 2: 1200, 3: 1200, 4: 1200 if postseason else 300, 5: 1200 if postseason else 0}.items():
        assert (total.filter(periods == p) == length).all(), p
    assert df["start.game_seconds_remaining"][0] == 3600
    # Regulation offsets: period p's game clock = (3 - p) * 1200 + its period clock.
    reg = df.filter(pl.col("period.number") <= 3)
    off = reg["start.game_seconds_remaining"] - reg["start.period_seconds_remaining"]
    assert (off == (3 - reg["period.number"]) * 1200).all()


def test_clock_remaining_matches_nhl_api_goals(monkeypatch: pytest.MonkeyPatch) -> None:
    """Same game, independent feed: the NHL API's ``timeRemaining`` on each goal."""
    api = json.loads((FIXTURES / "nhl_api_web" / "pbp_2024_scf_g7.json").read_text(encoding="utf-8"))

    def secs(s: str) -> int:
        m, x = s.split(":")
        return 60 * int(m) + int(x)

    want = [
        (p["periodDescriptor"]["number"], secs(p["timeRemaining"])) for p in api["plays"] if p["typeDescKey"] == "goal"
    ]
    summary = json.loads(CAPTURES[401675111].read_text(encoding="utf-8"))
    monkeypatch.setattr(nhl_pbp, "_download_json", lambda *a, **k: summary)
    goals = pl.DataFrame(nhl_pbp.espn_nhl_pbp(401675111)["plays"], infer_schema_length=None).filter(
        pl.col("type.text") == "Goal"
    )
    got = [(int(p), int(s)) for p, s in goals.select("period.number", "start.period_seconds_remaining").rows()]
    assert want == got == [(1, 933), (1, 796), (2, 289)]


# ESPN capture -> (NHL API play-by-play of the same game, floor of plays matched on (period, elapsed)).
NHL_API = {
    401675111: (FIXTURES / "nhl_api_web" / "pbp_2024_scf_g7.json", 329),
    401672983: (FIXTURES / "nhl_espn_pbp" / "nhl_api_pbp_2023030321.json", 437),
    401688272: (FIXTURES / "nhl_espn_pbp" / "nhl_api_pbp_2024020673.json", 357),
}


@pytest.mark.parametrize("game_id", sorted(NHL_API))
def test_clock_remaining_matches_nhl_api_time_remaining(game_id: int, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every NHL API play's (period, timeInPeriod) found in ESPN has ESPN's remaining == its timeRemaining."""
    path, floor = NHL_API[game_id]
    api = json.loads(path.read_text(encoding="utf-8"))

    def secs(s: str) -> int:
        m, x = s.split(":")
        return 60 * int(m) + int(x)

    df = _plays(game_id, monkeypatch)
    mm = df["clock.displayValue"].str.split(":").list
    elapsed = (mm.get(0).cast(pl.Int64) * 60 + mm.get(1).cast(pl.Int64)).to_list()
    espn = dict(zip(zip(df["period.number"].to_list(), elapsed), df["start.period_seconds_remaining"].to_list()))
    pairs = [
        ((p["periodDescriptor"]["number"], secs(p["timeInPeriod"])), secs(p["timeRemaining"])) for p in api["plays"]
    ]
    matched = [(k, r) for k, r in pairs if k in espn]
    assert len(matched) >= floor
    assert [(k, r) for k, r in matched if espn[k] != r] == []


@pytest.mark.parametrize("game_id", sorted(CAPTURES))
def test_every_play_carries_play_id_the_espn_id(game_id: int, monkeypatch: pytest.MonkeyPatch) -> None:
    """``play_id`` is the ESPN play ``id`` (Int64), right after it, on every play."""
    summary = json.loads(CAPTURES[game_id].read_text(encoding="utf-8"))
    monkeypatch.setattr(nhl_pbp, "_download_json", lambda *a, **k: summary)
    plays = nhl_pbp.espn_nhl_pbp(game_id)["plays"]
    keys = list(plays[0])
    assert keys.index("play_id") == keys.index("id") + 1
    assert [p["play_id"] for p in plays] == [p["id"] for p in plays] == [int(p["id"]) for p in summary["plays"]]
    assert pl.DataFrame(plays, infer_schema_length=None).schema["play_id"] == pl.Int64


# One regular-season game an era ESPN writes differently: goals and penalties only, playByPlaySource "none" (2002-04);
# sequence numbers past Int32 (2009-10 to 2015-16).
ERAS = [221121014, 231121002, 291120002, 400442646, 400815181]


@pytest.mark.parametrize("game_id", ERAS)
@pytest.mark.parametrize("saved", [False, True])
def test_every_play_of_the_older_seasons_is_read(game_id: int, saved: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    folder = FIXTURES / "nhl_espn_pbp"
    raw = json.loads((folder / f"summary_{game_id}.json").read_text(encoding="utf-8"))["plays"]
    if saved:  # the path nhl_pbp_disk documents
        plays = nhl_pbp.helper_nhl_pbp(game_id, nhl_pbp.nhl_pbp_disk(f"summary_{game_id}", str(folder)))["plays"]
    else:
        summary = json.loads((folder / f"summary_{game_id}.json").read_text(encoding="utf-8"))
        monkeypatch.setattr(nhl_pbp, "_download_json", lambda *a, **k: summary)
        plays = nhl_pbp.espn_nhl_pbp(game_id)["plays"]
    assert [p["sequenceNumber"] for p in plays] == [int(p["sequenceNumber"]) for p in raw]
    assert [(p["type.text"], p["period.number"], p["clock.displayValue"]) for p in plays] == [
        (p["type"]["text"], p["period"]["number"], p["clock"]["displayValue"]) for p in raw
    ]


@pytest.mark.parametrize("count", [0, 1, 2])
def test_a_game_with_a_play_or_two_is_read(count: int) -> None:
    path = FIXTURES / "nhl_espn_pbp" / "summary_221121014.json"  # 2002-03 lists goals and penalties only
    summary = json.loads(path.read_text(encoding="utf-8"))
    summary["plays"] = summary["plays"][:count]
    assert len(nhl_pbp.helper_nhl_pbp(221121014, summary)["plays"]) == count


def test_disk_rejects_incomplete_or_plays_only_summary(tmp_path: Path) -> None:
    game_id = 401675111
    saved = tmp_path / f"{game_id}.json"
    body = CAPTURES[game_id].read_bytes()
    with pytest.raises(FileNotFoundError):
        nhl_pbp.nhl_pbp_disk(game_id, tmp_path)
    saved.write_bytes(body[: len(body) // 2])
    with pytest.raises(json.JSONDecodeError):
        nhl_pbp.nhl_pbp_disk(game_id, tmp_path)
    saved.write_text(json.dumps(json.loads(body)["plays"]), encoding="utf-8")
    with pytest.raises(ValueError, match="JSON object"):
        nhl_pbp.nhl_pbp_disk(game_id, tmp_path)


def test_team_sides_follow_espn_labels_and_reject_duplicates():
    body = json.loads(CAPTURES[401675111].read_text(encoding="utf-8"))
    sides = body["header"]["competitions"][0]["competitors"]
    expected = {side["homeAway"]: int(side["team"]["id"]) for side in sides}
    sides.reverse()
    _, init = nhl_pbp.helper_nhl_game_data(body, nhl_pbp.helper_nhl_pickcenter(body))
    assert (init["homeTeamId"], init["awayTeamId"]) == (expected["home"], expected["away"])
    sides[1]["homeAway"] = sides[0]["homeAway"]
    with pytest.raises(ValueError, match="one home"):
        nhl_pbp.helper_nhl_game_data(body, init)
