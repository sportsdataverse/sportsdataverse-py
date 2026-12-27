<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [HockeyTech fixtures](#hockeytech-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# HockeyTech fixtures

Captured JSON payloads from `lscluster.hockeytech.com` / `cluster.leaguestat.com`
(JSONP `angular.callbacks._N(...)` wrapper already stripped). The whole games behind the AHL, OHL, QMJHL and
ECHL shot tables are in `shot_games/`, with a README of their own. Provenance:

| stem | league | endpoint | game/season |
|------|--------|----------|-------------|
| pwhl_schedule_2025 | pwhl | modulekit/scorebar | sent season_id 5; holds 200 rows across 6 seasons (90 in season 5), because scorebar ignores season_id |
| ahl_schedule_94 | ahl | modulekit/schedule | season_id 94 (2026-27 regular season), live 2026-10-08 via `hockeytech_api`, trimmed to its first 2 final and first 3 unplayed games (rows unmodified), key redacted |
| ajhl_goals_18337 | ajhl | statviewfeed/gameCenterPlayByPlay | game_id 18337, live 2026-12-27 via `hockeytech_api`: its three goals, cut to event, team id, period, time and location (no player: this is a junior league). One goal is at (600, 300), the feed's placeholder |
| pwhl_schedule_8 | pwhl | modulekit/schedule | season_id 8 (2025-26 regular season), all 120 games; live 2026-10-08 via `hockeytech_api`, key redacted |
| pwhl_pbp_42 | pwhl | statviewfeed/gameCenterPlayByPlay | game_id 42 |
| pwhl_gameshifts_42 | pwhl | modulekit/gameshifts | game_id 42 |
| pwhl_gameshifts_339_dec2026 | pwhl | modulekit/gameshifts | game_id 339, live 2026-12-26, untrimmed, key redacted. Its six unclosed shifts now end at 00:00; the reply saved earlier in fastRhockey-pwhl-raw has them empty and is the same in every other shift |
| pwhl_gameshifts_4_trimmed | pwhl | modulekit/gameshifts | game_id 4, live 2026-12-26, trimmed to goalie 6 and skater 23 (their shifts unmodified), key redacted |
| pwhl_seasons | pwhl | modulekit/seasons | all as committed 2026-06-09 (#95): ids 1-10, ending at the "2026-27 Pre-Season" (the live feed added id 11, the 2026-27 regular season, later). Kept as a real preseason-before-regular-season snapshot |
| pwhl_standings_5 | pwhl | statviewfeed/teams | season_id 5 |
| pwhl_teams_5 | pwhl | modulekit/teamsbyseason | season_id 5 |
| pwhl_roster_1_5 | pwhl | modulekit/roster | team 1 season 5 |
| pwhl_player_stats_27 | pwhl | modulekit/player seasonstats | player 27 |
| pwhl_leaders_5 | pwhl | statviewfeed/leadersExtended | season_id 5 |
| pwhl_game_summary_42 | pwhl | gc/gamesummary | game_id 42 |
| pwhl_pbp_42_live | pwhl | statviewfeed/gameCenterPlayByPlay | game_id 42, live 2026-11-01 14:30 EST: the exact body fastRhockey parsed for `r_pwhl_pbp_42_coords.csv` (JSONP stripped, untrimmed, no key in the body). Differs from `pwhl_pbp_42` only in `playerImageURL` (no `https://`) |
| r_pwhl_pbp_42_coords.csv | pwhl | R oracle | fastRhockey `pwhl_pbp(game_id = 42)` run live from source (`pkgload::load_all`, fastRhockey 1.0.0.9000 at git SHA 122a6dacad9e7baf36f351a399b8465b155cccc4, R 4.6.1 (2026-06-24 ucrt)), 2026-11-01 14:30 EST. `.hockeytech_api` was wrapped to save each raw body, so its gameCenterPlayByPlay is `pwhl_pbp_42_live`; its gamesummary and gameshifts match `pwhl_game_summary_42` / `pwhl_gameshifts_42` on every field the pbp reads (they differ only in the key, callback, shootout and tbd fields). Columns: 0-based `row`, `event`, the team ids, the ten coordinate columns plus `x_coord` / `y_coord` (feet), `shot_distance`, `shot_angle`, `scoring_chance`; the 164 rows with a raw coordinate. `NA` is null (`write.csv`). Read by `tests/hockeytech/test_pbp_enrich.py` |
| pwhl_svf_gamesummary_164 | pwhl | statviewfeed/gameSummary | game_id 164 (TOR 2, NY 1, 2025-03-19), live 2026-10-12 via `hockeytech_api` (JSONP stripped, untrimmed, no key in the body); drives `pwhl_game_info` / `pwhl_player_box` |
| pwhl_svf_player_12 | pwhl | statviewfeed/player | player_id 12 (Megan Keller), live 2026-10-12 via `hockeytech_api` (JSONP stripped, untrimmed, no key in the body); drives `pwhl_player_info` |
| pwhl_transactions | pwhl | modulekit/transactions | newest page (20 of 171); maintainers' capture archive (live 2026-07-12), key redacted |
| pwhl_brackets_9 | pwhl | modulekit/brackets | season_id 9 (2 rounds, 3 series); maintainers' capture archive (2026-07-12), key redacted |
| pwhl_player_gamebygame | pwhl | modulekit/player gamebygame | player 12 season 10, a real reply with `games: []`; maintainers' capture archive (2026-07-12), key redacted |
| pwhl_player_gamebygame_12_dec2026 | pwhl | modulekit/player gamebygame | player 12, all six games in the 2026-12-25 response via `hockeytech_api`, only `SiteKit.Player.games` retained |
| pwhl_player_gamebygame_27_5 | pwhl | modulekit/player gamebygame | player 27 season 5, live 2026-10-07 via `hockeytech_api`, trimmed to 5 of 9 games, key redacted |
| crosswalk/ahl_echl_nhl_2025_2026 | ahl, echl, nhl | modulekit/statviewtype `topscorers`; NHL stats REST `bios` | 2024-25 and 2025-26 (AHL seasons 86 and 90, ECHL 70 and 73), live 2026-12-27, trimmed to 21 professionals and the fields the crosswalk reads. **The birth dates are not real:** each was replaced by a random one, the same for one player everywhere, keeping which of year, month and day differ between his records. The key was not kept. Never add a real birth date or a junior player here |
| crosswalk/league_moves_2011_2026 (parquet) | nhl and 18 HockeyTech leagues | `hockey_player_crosswalk(range(2010, 2027))` through `all_moves` of `tools/fit_hockey_league_translation.py` | 16,220 moves: a season of 20 games or more in one league and of 10 or more in another the season after, live 2026-12-27. Counts are the feeds'; `person` is a number drawn for this file, with no name, id or birth date, because many are juniors |
| ahl_seasons | ahl | modulekit/seasons | all; maintainers' capture archive (live 2026-07-12), trim marker dropped, key redacted |
| ohl / whl / qmjhl / echl / sphl / chl / ushl / bchl / ajhl / sjhl / ojhl / cchl / gojhl / mhl / nojhl / vijhl / kijhl / mjhl `_seasons` | (18 leagues) | modulekit/seasons | all; live 2026-10-05 via `hockeytech_api(lg, "modulekit", "seasons", {})`, untrimmed, key redacted. `tests/hockeytech/test_season_names.py` reads every league's season names from these and from `ahl_seasons` / `pwhl_seasons` |
| ahl_pbp\_\* / ohl_pbp\_\* / whl_pbp\_\* / qmjhl_pbp\_\* | (juniors) | gameCenterPlayByPlay (dialect b) | per league |

HTTP-200 reply bodies that are not data, used by `tests/hockeytech/test_client.py`
to pin `hockeytech_api`'s error vocabulary:

| file | league | endpoint | provenance |
|------|--------|----------|------------|
| mjhl_gamesummary_7301_access_denied.txt | mjhl | gc/gamesummary, game 7301 | live 2026-10-05 (sdv-js T22a, `analytics/live-2026-10-05/mjhl_summary_7301.txt`); plain text, the key has no gamecenter access |
| pwhl_second_players.json | pwhl | gameCenterPlayByPlay, one faceoff, hit, goalie change, bench minor and served penalty a season | games already saved in `sportsdataverse/fastRhockey-pwhl-raw`, ids in `game_id`; same file as fastRhockey's |
| pwhl_streaks_undefined_tab.json | pwhl | modulekit/streaks | live 2026-07-12, maintainers' capture archive, key redacted |
| pwhl_svf_streaks_invalidview.json | pwhl | statviewfeed/streaks | live 2026-07-12, maintainers' capture archive |

Refresh: re-run `tests/fixtures/hockeytech/_capture.py` (committed in task A1.3)
against a completed game.

The 2025-26 regular season standings were fetched on 2026-12-27 through the
league readers from HockeyTech `statviewfeed/teams` (overall, by division,
sorted by points). The untrimmed responses, with JSONP removed, are
`ahl_standings_90.json`, `echl_standings_73.json`, `ohl_standings_83.json`
and `qmjhl_standings_211.json`. The season IDs come from each league's
`modulekit/seasons` capture.
