"""The file cache stores the ESPN envelope before parsing."""

import gzip
import json
from pathlib import Path

import pytest

from sportsdataverse.wnba import wnba_pbp

CAPTURES = Path(__file__).parents[1] / "fixtures/espn/basketball_pbp"


@pytest.mark.parametrize("game_id", [230830006, 401736255])
def test_saved_summary_keeps_downloaded_play_order(tmp_path, monkeypatch, game_id):
    body = gzip.decompress((CAPTURES / f"wnba_{game_id}.json.gz").read_bytes())
    (tmp_path / f"{game_id}.json").write_bytes(body)
    monkeypatch.setattr(wnba_pbp, "_download_json", lambda *_a, **_kw: json.loads(body))
    disk = wnba_pbp.wnba_pbp_disk(game_id, tmp_path)
    assert disk == json.loads(body)
    assert disk["plays"] == wnba_pbp.espn_wnba_pbp(game_id, raw=True)["plays"]


def test_missing_incomplete_and_plays_only_files_are_distinct(tmp_path):
    game_id = 401736255
    path = tmp_path / f"{game_id}.json"
    with pytest.raises(FileNotFoundError):
        wnba_pbp.wnba_pbp_disk(game_id, tmp_path)
    body = gzip.decompress((CAPTURES / f"wnba_{game_id}.json.gz").read_bytes())
    path.write_bytes(body[: len(body) // 2])
    with pytest.raises(json.JSONDecodeError):
        wnba_pbp.wnba_pbp_disk(game_id, tmp_path)
    path.write_text(json.dumps(json.loads(body)["plays"]), encoding="utf-8")
    with pytest.raises(ValueError, match="JSON object"):
        wnba_pbp.wnba_pbp_disk(game_id, tmp_path)
