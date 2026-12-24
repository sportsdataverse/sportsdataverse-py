# World Cup history fixtures

Captured 2026-12-24 for `tests/tools/test_build_soccer_world_cup.py`: every file `tools/build_soccer_world_cup.py` reads
for the 1930, 2010 and 2022 tournaments, gzipped.

| Folder | Source | License |
|---|---|---|
| `json/` | `https://raw.githubusercontent.com/openfootball/worldcup.json/80111f3af1dc58cadda66ac90f139cd440ad1dd4/` | CC0 1.0 |
| `text/` | `https://raw.githubusercontent.com/openfootball/worldcup/25260b1d629c74ade80b5724b0b7e21cd1104458/` | CC0 1.0 |
| `espn/` | `https://site.api.espn.com/apis/site/v2/sports/soccer/fifa.world/scoreboard?limit=500&dates=<year>` | public feed |

The path under each folder is the path at the source. The openfootball files are whole and unchanged. The ESPN scoreboards
keep only each event's `id` and `date` and each team's `id` and `displayName`, which is all the builder reads.

Why these three tournaments: 1930 has the oldest layout (no shirt numbers, one yellow or red card in all), 2010 counts
elapsed minutes and has the two North Korean players named PAK Nam Chol, and 2022 has a final decided on penalties.
