<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NHL api-web fixture payloads](#nhl-api-web-fixture-payloads)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NHL api-web fixture payloads

Captured 2026-05-24 from `https://api-web.nhle.com/v1/`. Used by
`tests/test_nhl_api_web_parsers.py` to exercise parsers offline.

| File | Endpoint | Notes |
|---|---|---|
| `pbp_2024_scf_g7.json`           | `/gamecenter/2023030417/play-by-play` | 2024 Stanley Cup Final G7 EDM @ FLA — 331 plays |
| `boxscore_2024_scf_g7.json`      | `/gamecenter/2023030417/boxscore`     | Same game; 40 players × 36 stat cols across 6 (team × position) buckets |
| `landing_2024_scf_g7.json`       | `/gamecenter/2023030417/landing`      | Game header + summary (scoring, threeStars, penalties) |
| `right_rail_2024_scf_g7.json`    | `/gamecenter/2023030417/right-rail`   | Series + shots + game info + linescore — 6 sub-frames |
| `schedule_2024_06_24.json`       | `/schedule/2024-06-24`                | Week-of view, 1 game |
| `score_2024_06_24.json`          | `/score/2024-06-24`                   | Single-day score, 1 game |
| `scoreboard_now.json`            | `/scoreboard/now`                     | Multi-day scoreboard, 11 days |
| `standings_now.json`             | `/standings/now`                      | All 32 NHL teams × 84 stat cols |
| `standings_season.json`          | `/standings-season`                   | 108 NHL seasons since 1917-18 |
| `club_schedule_edm_2024.json`    | `/club-schedule-season/EDM/20232024`  | Edmonton's full 2023-24 schedule (115 games incl. playoffs) |
| `club_stats_edm_2024.json`       | `/club-stats/EDM/20232024/2`          | Skaters (27) + goalies (3) for the regular season |
| `roster_edm_2024.json`           | `/roster/EDM/20232024`                | 24 players across forwards / defensemen / goalies |
| `player_mcdavid_landing.json`    | `/player/8478402/landing`             | Connor McDavid; 130-column rich profile |
| `player_mcdavid_gamelog.json`    | `/player/8478402/game-log/20232024/2` | 76 regular-season games |
| `skater_leaders_now.json`        | `/skater-stats-leaders/current?categories=points&limit=10` | Top 10 by points |
| `goalie_leaders_now.json`        | `/goalie-stats-leaders/current?categories=wins&limit=10`   | Top 10 by wins |
| `draft_picks_2024_r1.json`       | `/draft/picks/2024/1`                 | Full 1st round of the 2024 NHL Draft (32 picks) |

Captured 2026-11-30 with `tools/codegen/capture_fixtures.py` (the fastRhockey api-web parity wrappers):

| File | Endpoint | Notes |
|---|---|---|
| `partner_game_odds.json` | `/partner-game/US/now`                    | DraftKings board for 2026-11-30, 6 games, 5-6 lines per team |
| `playoff_bracket.json`   | `/playoff-bracket/2025`                   | Complete 2025 bracket, 15 series |
| `playoff_carousel.json`  | `/playoff-series/carousel/20242025`       | 2024-25 carousel, 4 rounds / 15 series |
| `ppt_replay.json`        | `/ppt-replay/2025020500/261`              | MTL @ NYR 2025-12-13, Bolduc goal (event 261) |
| `ppt_replay_goal.json`   | `/ppt-replay/goal/2025020500/261`         | Same goal; the host 307-redirects to `/ppt-replay/...` |
| `team_prospects.json`    | `/prospects/EDM`                          | 7 forwards, 2 defensemen, 2 goalies |
| `tv_schedule.json`       | `/network/tv-schedule/2025-04-01`         | 30 NHL Network airings |
| `postal_lookup.json`     | `/postal-lookup/10001`                    | Bare array: 3 teams with local rights (NJD, NYI, NYR) |
| `location.json`          | `/location`                               | `{"country": "US"}` |

`/where-to-watch` answered 404 and `/smartlinks` an empty array (with or without `handle`) on
2026-11-30, so neither has a fixture; their schemas carry an `unverified:` reason.

The `right_rail_raw` block of two games in the public
[fastRhockey-nhl-raw](https://github.com/sportsdataverse/fastRhockey-nhl-raw) repository
(`nhl/json/raw/<game id>.json`, read 2026-12-22), as `/gamecenter/<game id>/right-rail` sent it:

| File | Game | Notes |
|---|---|---|
| `right_rail_2025020001_played.json`   | 2025020001 | Season series of 2 games, both played |
| `right_rail_2026020001_unplayed.json` | 2026020001 | Season series of 3 games, 2 not played yet, so those rows have no `score` |
