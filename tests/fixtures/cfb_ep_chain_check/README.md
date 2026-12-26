# One college game for the expected points chain check

`game_401551789.parquet`: the 169 play rows of Michigan 34, Washington 13 (January 8, 2024), cut to the 15 columns
`tools/models/cfb_ep_chain_check/check.py` reads. Source: `play_by_play_2023.parquet` on the `espn_cfb_pbp` release of
sportsdataverse-data, downloaded December 26, 2026. Used by `tests/tools/test_cfb_ep_chain_check.py`.
