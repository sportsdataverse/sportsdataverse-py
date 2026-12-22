# stat_yardage

ESPN college football summaries (`site.api.espn.com/apis/site/v2/sports/football/college-football/summary?event=<id>`),
each reduced to `boxscore`, `drives`, `gameInfo`, `header`, `pickcenter` and `scoringPlays` (the `trimmed` form in
`../README.md`; the whole game is kept) and named `<id>_trimmed.json.gz`. Read from
`cfbfastR-cfb-raw/cfb/json/raw/<id>.json` on its `main` branch, 2026-12-22. `tests/cfb/test_cfb_stat_yardage.py` reads
them.

Each holds one play whose `statYardage` ESPN itself filled with an impossible number:

| Game | Play | ESPN's `statYardage` | ESPN's start and end `yardsToEndzone` | Next snap | Real yards |
|---|---|---|---|---|---|
| 400937467, Connecticut at Virginia 2017 | 400937467101858801 | 11131 | 64, 49 | 49 | 15 |
| 400547851, Arkansas at Texas Tech 2014 | 400547851102949901 | 561 | 54, -503 | 37 | 17 |
| 401012776, Arizona State at USC 2018 | 401012776102877001 | -5114 | 42, 5300 | 52 | -10 |
| 401424416, Albany at Baylor 2022 | 401424416104866901 | 1105 | 15, -950 | 30 | -15 |

They are four of the six impossible CFB plays in the published `espn_cfb_pbp` seasons 2004-2026 (3,306,500
rows, read 2026-12-22). The other two are a -134 on a kickoff (262660248) and a -100 on an interception (401014978).
