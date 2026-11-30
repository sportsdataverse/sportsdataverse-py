"""The documented offline rebuild makes no request and accepts a summary saved verbatim from ESPN (audit #26, #29)."""

import json
import shutil
import socket
from pathlib import Path

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

FIX = Path(__file__).parent / "fixtures"
GAME = 401856682
ODDS = {
    "gameSpread": -2.5,
    "overUnder": 50.5,
    "homeFavorite": True,
    "gameSpreadAvailable": True,
    "overUnderAvailable": True,
}


def test_participant_ids_survive_without_a_roster():
    """Audit #27: with participants supplied and no roster, every receiver ESPN names keeps ESPN's athlete id
    (two incomplete-pass targets on 401856682, 4685706 and 5141384, used to come out null), as Int64."""
    import polars as pl

    parts = pl.read_json(FIX / f"participants_{GAME}.json")
    game = CFBPlayProcess(gameId=GAME, participants=parts, join_participants=False)
    game.espn_cfb_pbp(summary=json.loads((FIX / f"summary_{GAME}.json").read_text(encoding="utf-8")))
    game.run_processing_pipeline()
    plays = game.plays_frame
    assert plays.schema["receiver_player_id"] == pl.Int64
    named = plays.join(
        parts.select("play_id", pl.col("receiver_player_id").cast(pl.Int64).alias("espn_id")),
        left_on="id",
        right_on="play_id",
    ).filter(pl.col("espn_id").is_not_null() & pl.col("receiver_player_name").is_not_null())
    assert named.height > 10
    assert named.filter(pl.col("receiver_player_id") != pl.col("espn_id")).height == 0
    assert named.filter(pl.col("receiver_player_id").is_null()).height == 0
    assert {4685706, 5141384} <= set(named["receiver_player_id"].to_list())
    # ESPN files one returner per play: its id goes only to the return role the play names (round-2 review)
    for role in ("punt_return", "kickoff_return"):
        orphan = plays.filter(pl.col(f"{role}_player_id").is_not_null() & pl.col(f"{role}_player_name").is_null())
        assert orphan.height == 0, f"{role}: {orphan.select('id', 'text').rows()[:3]}"


def test_id_only_row_list_participants_keep_their_ids():
    """A row list with names nulled (``play_participants_from_items(..., athlete_lookup={})`` emits these) and
    text play ids keeps every receiver id the typed frame keeps."""
    import polars as pl

    typed = pl.read_json(FIX / f"participants_{GAME}.json")
    rows = [
        {**r, "play_id": str(r["play_id"]), **{k: None for k in r if k.endswith("_name")}} for r in typed.to_dicts()
    ]
    summary = json.loads((FIX / f"summary_{GAME}.json").read_text(encoding="utf-8"))
    counts = []
    for parts in (typed, rows):
        game = CFBPlayProcess(gameId=GAME, participants=parts, join_participants=False)
        game.espn_cfb_pbp(summary=json.loads(json.dumps(summary)))
        game.run_processing_pipeline()
        counts.append(game.plays_frame["receiver_player_id"].drop_nulls().len())
    assert counts[0] > 50 and counts[1] == counts[0]


def test_disk_rebuild_of_a_verbatim_summary_is_offline(tmp_path, monkeypatch):
    shutil.copy(FIX / f"summary_{GAME}.json", tmp_path / f"{GAME}.json")  # as ESPN sent it: no `videos` key
    assert "videos" not in json.loads((tmp_path / f"{GAME}.json").read_text(encoding="utf-8"))

    attempts = []

    def _no_network(*a, **k):
        attempts.append(a[1:] or k)  # recorded, not just raised: the pipeline catches broad exceptions
        raise OSError("network blocked by the offline-rebuild test")

    monkeypatch.setattr(socket.socket, "connect", _no_network)
    monkeypatch.setattr(socket, "getaddrinfo", _no_network)
    game = CFBPlayProcess(gameId=GAME, path_to_json=str(tmp_path), join_participants=False, odds_override=ODDS)
    game.cfb_pbp_disk()
    out = game.run_processing_pipeline()
    assert attempts == [], f"the offline rebuild reached the network: {attempts}"
    assert out["odds_source"] == "injected"
    assert out["gameSpread"] == -2.5 and len(out["plays"]) > 100
