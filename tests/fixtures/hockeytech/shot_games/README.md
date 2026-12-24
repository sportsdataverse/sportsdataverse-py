# HockeyTech games with their box scores

Finished games, one gzipped JSON each (`{league}_{game_id}.json.gz`), saved live on 2026-12-24 through `hockeytech_api`.
`tests/hockeytech/test_strength.py` replays their penalties.

| key | feed | what is kept |
|---|---|---|
| `pbp` | `statviewfeed` / `gameCenterPlayByPlay` | every play; birth dates and portrait links dropped |
| `summary` | `gc` / `gamesummary` | the date, season, team ids and team names `enrich_pbp` reads |
| `box` | `gc` / `gamesummary` | `goalies` (each stint), `shotsByPeriod`, `goalsByPeriod`, `penaltyshots`, `shootout` |

| league | game | why |
|---|---|---|
| AHL | 1027461 | a regular-season overtime goal at five against four, after two overlapping minors |
| AHL | 1027696 | 2025 playoffs, three overtimes |
| AHL | 1027826 | overtime goal |
| OHL | 28288 | overtime goal |
