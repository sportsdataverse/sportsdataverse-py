"""Tests for the public api-web -> microstat pbp converter (``nhl_microstat_pbp``).

Every payload here is a recorded api-web response: ``web_pbp_2023020001.json``
(the first game of the committed microstat corpus) and the 2024 Stanley Cup
Final game 7 payload the api-web parser tests already use.
"""

from __future__ import annotations

import importlib
import json
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

import sportsdataverse.nhl.nhl_api_web as api_web
from sportsdataverse.nhl.nhl_expected_assists import nhl_expected_assists
from sportsdataverse.nhl.nhl_faceoff_value import nhl_faceoff_value
from sportsdataverse.nhl.nhl_microstat_pbp import (
    MICROSTAT_PBP_SCHEMA,
    nhl_microstat_pbp,
    nhl_web_pbp_to_microstat,
)
from sportsdataverse.nhl.nhl_penalty_value import nhl_penalty_value
from sportsdataverse.nhl.nhl_zone_transitions import nhl_zone_transitions

FIXTURES = Path(__file__).parent.parent / "fixtures"
CORPUS = FIXTURES / "nhl_microstat" / "pbp_2024_slice.parquet"


def _load(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def raw_2023020001() -> dict:
    return _load(FIXTURES / "nhl_microstat" / "web_pbp_2023020001.json")


@pytest.fixture(scope="module")
def raw_scf_g7() -> dict:
    return _load(FIXTURES / "nhl_api_web" / "pbp_2024_scf_g7.json")


def test_matches_the_committed_corpus_row_for_row(raw_2023020001: dict) -> None:
    # The corpus was built by tools/models/nhl_microstat/capture_corpus.py from the
    # same feed; the public converter must reproduce it exactly. The one deliberate
    # difference is season: the corpus holds the start year, the converter the end
    # year, as the loaders and the release tags do.
    got = nhl_web_pbp_to_microstat(raw_2023020001)
    corpus = pl.read_parquet(CORPUS).filter(pl.col("game_id") == "2023020001")
    assert corpus.height == 328
    assert_frame_equal(got.drop("season"), corpus.drop("season"))
    assert got["season"].unique().to_list() == [2024]


def test_schema_ids_and_event_index(raw_scf_g7: dict) -> None:
    got = nhl_web_pbp_to_microstat(raw_scf_g7)
    assert got.schema == pl.Schema(MICROSTAT_PBP_SCHEMA)
    assert got.height == len(raw_scf_g7["plays"])
    assert got["event_idx"].to_list() == list(range(got.height))
    assert got["game_id"].unique().to_list() == ["2023030417"]
    assert got["home_team_id"].unique().to_list() == [str(raw_scf_g7["homeTeam"]["id"])]
    assert got["season"].unique().to_list() == [2024]
    ids = pl.concat([got[c].drop_nulls() for c in ("winning_player_id", "scoring_player_id", "event_owner_team_id")])
    assert ids.len() > 0
    assert not ids.str.contains(r"\.").any()
    faceoffs = got.filter(pl.col("type_desc_key") == "faceoff")
    assert faceoffs["zone_code"].is_in(["O", "D", "N"]).all()
    assert faceoffs["winning_player_id"].is_not_null().all()
    assert got["situation_code"].drop_nulls().str.contains(r"^\d{4}$").all()


def test_microstat_models_return_rows(raw_2023020001: dict, raw_scf_g7: dict) -> None:
    pbp = nhl_web_pbp_to_microstat([raw_2023020001, raw_scf_g7])
    assert pbp["game_id"].unique(maintain_order=True).to_list() == ["2023020001", "2023030417"]
    for model in (nhl_faceoff_value, nhl_penalty_value, nhl_zone_transitions, nhl_expected_assists):
        out = model(pbp)
        assert out.height > 0, model.__name__
        assert out["player_id"].dtype == pl.Utf8


def test_empty_inputs_keep_the_schema(raw_scf_g7: dict) -> None:
    no_plays = {**raw_scf_g7, "plays": []}
    for payloads in ([], no_plays):
        out = nhl_web_pbp_to_microstat(payloads)
        assert out.height == 0
        assert out.schema == pl.Schema(MICROSTAT_PBP_SCHEMA)


def test_fetch_one_request_per_game_in_order(
    monkeypatch: pytest.MonkeyPatch, raw_2023020001: dict, raw_scf_g7: dict
) -> None:
    by_id = {2023020001: raw_2023020001, 2023030417: raw_scf_g7}
    calls: list[tuple[int, bool]] = []
    sleeps: list[float] = []

    def fake_web_pbp(game_id: int, *, return_parsed: bool = True, **_: object) -> dict:
        calls.append((game_id, return_parsed))
        return by_id[game_id]

    monkeypatch.setattr(api_web, "nhl_web_pbp", fake_web_pbp)
    # The package re-exports the function under the module's name, so reach the module itself.
    module = importlib.import_module("sportsdataverse.nhl.nhl_microstat_pbp")
    monkeypatch.setattr(module.time, "sleep", sleeps.append)

    got = nhl_microstat_pbp([2023030417, 2023020001], sleep_seconds=0.5)
    assert calls == [(2023030417, False), (2023020001, False)]
    assert sleeps == [0.5]
    assert_frame_equal(got, nhl_web_pbp_to_microstat([raw_scf_g7, raw_2023020001]))

    calls.clear()
    single = nhl_microstat_pbp(2023020001, return_as_pandas=True)
    assert calls == [(2023020001, False)]
    assert len(single) == 328


def test_refuses_a_game_that_is_not_final(raw_2023020001: dict) -> None:
    assert raw_2023020001["gameState"] in ("FINAL", "OFF")
    live = {**raw_2023020001, "gameState": "LIVE"}
    with pytest.raises(ValueError, match="not final"):
        nhl_web_pbp_to_microstat(live)
    assert nhl_web_pbp_to_microstat(live, require_final=False).height == 328
    # An absent or null state is not known to be final either.
    absent = {k: v for k, v in raw_2023020001.items() if k != "gameState"}
    for payload in (absent, {**raw_2023020001, "gameState": None}):
        with pytest.raises(ValueError, match="not final"):
            nhl_web_pbp_to_microstat(payload)
        assert nhl_web_pbp_to_microstat(payload, require_final=False).height == 328


def test_penalty_and_assist_fields_carry_values(raw_scf_g7: dict) -> None:
    # The four models also return rows when a field they read is all-null, so
    # check the fields themselves on the recorded game.
    got = nhl_web_pbp_to_microstat(raw_scf_g7)
    plays = raw_scf_g7["plays"]
    penalties = [p for p in plays if p["typeDescKey"] == "penalty"]
    goals = [p for p in plays if p["typeDescKey"] == "goal"]
    assisted = [g for g in goals if "assist1PlayerId" in g["details"]]
    assert penalties and assisted
    pen = got.filter(pl.col("type_desc_key") == "penalty")
    assert pen["penalty_type_code"].is_not_null().sum() == len(penalties)
    assert pen["committed_player_id"].is_not_null().sum() == sum(
        "committedByPlayerId" in p["details"] for p in penalties
    )
    assert got["assist1_player_id"].is_not_null().sum() == len(assisted)
    assert got["scoring_player_id"].is_not_null().sum() == len(goals)
