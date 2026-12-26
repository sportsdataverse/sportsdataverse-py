# nba_lineup_fifth_player

Raw stats.nba.com `playbyplayv3`, `boxscoretraditionalv3` and `boxscoretraditionalv3_period` payloads of three
regular-season games, gzipped copies of the files in hoopR-nba-stats-raw (`nba_stats/json/{endpoint}/{season}/`).
None is edited. Used by `tests/nba/test_nba_lineup_fifth_player.py`.

| Game | Why it is here |
|---|---|
| `0020700319` (2007-08) | Fred Jones plays the whole fourth quarter without one row in the play-by-play |
| `0021401102` (2014-15) | Philadelphia's plays write "Robinson" for Thomas Robinson and for Glenn Robinson III |
| `0021800143` (2018-19) | Noah Vonleh plays the whole second overtime without one row; the league's rotation file is unusable for this game |
