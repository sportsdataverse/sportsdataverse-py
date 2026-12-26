# Three college games for the expected points chain check

Every play row of three games, cut to the 15 columns `tools/models/cfb_ep_chain_check/check.py` reads. Source: the
`espn_cfb_pbp` release of sportsdataverse-data, downloaded December 26, 2026. Used by
`tests/tools/test_cfb_ep_chain_check.py`.

| File | Game | Source file | Rows |
|---|---|---|---|
| `game_401551789.parquet` | Michigan 34, Washington 13 (January 8, 2024) | `play_by_play_2023.parquet` | 169 |
| `game_401405144.parquet` | Ohio State 43, Maryland 30 (November 19, 2022) | `play_by_play_2022.parquet` | 192 |
| `game_401636866.parquet` | UCF 35, TCU 34 (September 14, 2024) | `play_by_play_2024.parquet` | 291 |

The last two hold penalties on tries and kickoffs, and a two point pass, that the feed files as first downs.
