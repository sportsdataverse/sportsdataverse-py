# MLB player value fixtures

Real rows for `tests/mlb/test_mlb_player_value.py`, cut from published files on 2026-12-25 by
`tools/models/mlb_player_value/cut_fixtures.py` (columns the code reads, nothing recomputed). The days are June 7 to 9,
2024 (44 games, 400 runs) and June 10 to 11, 1995 (27 games, 237 runs).

> The information used here was obtained free of charge from and is copyrighted by Retrosheet. Interested parties may
> contact Retrosheet at "www.retrosheet.org".

| File | Source (release on `sportsdataverse/sportsdataverse-data` unless said) | Rows |
|---|---|---|
| `pbp_2024.parquet`, `pbp_1995.parquet` | `load_mlb_pbp`, the days above | 3,343 and 2,103 |
| `runners_2024.parquet`, `runners_1995.parquet` | `load_mlb_runners`, the same games in file order | 4,516 and 2,883 |
| `statcast_2024.parquet` | `load_mlb_statcast`, the same games | 13,077 pitches |
| `xera.parquet` | `load_mlb_xera`, 2024, the pitchers of those games | 319 |
| `leverage_index.parquet` | `load_mlb_leverage_index`, those games and pitchers | 4,945 |
| `schedule_2024.parquet`, `schedule_1995.parquet` | `load_mlb_schedule`, whole seasons 2022 to 2024 and 1993 to 1995, postponed games included | 8,811 and 5,943 |
| `retrosheet_fielding_1995.parquet` | `load_mlb_retrosheet_fielding`, the 1995 days | 697 |
| `register.parquet` | `load_mlb_chadwick_register` (ODC-By), the players in the file above | 469 |
| `season_parts_2022_2024.parquet` | `mlb_player_value_parts` on the whole seasons, summed by player, club and part. 2024 has every part, 2022 and 2023 only `batting` and `pitching` (playing time for replacement level). `game_pk` is the player's last game | 10,983 |

`season_parts_2022_2024.parquet` is our own output, so the tests that read it check only what is done with the sums
(replacement level, wins, order), never the parts themselves.
