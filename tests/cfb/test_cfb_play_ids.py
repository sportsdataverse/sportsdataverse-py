"""``load_cfb_pbp_r`` keeps one dtype for ``id_play`` across files that store it as a double and as text."""

import polars as pl

from sportsdataverse.cfb import cfb_loaders


def test_old_and_rebuilt_seasons_stack_as_whole_numbers(monkeypatch) -> None:
    seasons = {
        "2024": pl.DataFrame({"id_play": [401635534101849916.0, None], "game_id": [401635534, 401635534]}),
        "2026": pl.DataFrame({"id_play": ["401767424100", "-401767424101"], "game_id": [401767424, 401767424]}),
    }
    monkeypatch.setattr(cfb_loaders, "_read_release_parquet", lambda url: seasons[url[-12:-8]])
    out = cfb_loaders.load_cfb_pbp_r([2024, 2026])
    assert out.schema["id_play"] == pl.Int64
    assert out["id_play"].to_list() == [int(401635534101849916.0), None, 401767424100, -401767424101]
