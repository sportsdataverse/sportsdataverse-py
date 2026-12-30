# Weekly box score examples

These five extracts preserve every column and the original order of the rows matching WNBA game 1022600001 or NCAA contests 6437824 and 6483552. Filter the first row group on game_id or contest_id, respectively, then write with PyArrow and Zstandard. No names or values were repaired. The parent files matched the December 28 weekly report (run 52392296855) by byte length and SHA-256 before extraction.

Each extract is named for its release tag in [sportsdataverse-data](https://github.com/sportsdataverse/sportsdataverse-data/releases). Original assets and SHA-256 digests follow.

- wnba_stats_pbp / wnba_play_by_play_2026.parquet / a098bc45892d407a144eafbf2bab6ac27ee6a69161ce077e859c538ee80675e5
- wnba_stats_team_boxscores / team_boxscores_2026.parquet / 7836bd899f3429d84d44f3ea822e3ba5c04797efae3aec6adaaffbb616480497
- wnba_stats_player_boxscores / player_boxscores_2026.parquet / 90014c4de750fbdce70a448984d6415d7bd78d85e27dadf5b3054341e5c29cd1
- ncaa_baseball_pbp / ncaa_baseball_pbp_2026.parquet / c9b4b05cdb9a8965cf008681fc18d674c006dd7ec6e581a2124eeadd5e3887ad
- ncaa_baseball_player_stats / ncaa_baseball_player_stats_2026.parquet / 8ef5257a2a41ec5d7a8f645dfdc9889d189cd0dc5274a7dc46d6ea9fe940ee3a
