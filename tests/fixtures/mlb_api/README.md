<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [MLB Stats API fixture payloads](#mlb-stats-api-fixture-payloads)
  - [0.0.55 — list-shaped prose endpoints (auto `@return` tables)](#0055--list-shaped-prose-endpoints-auto-return-tables)
  - [0.0.56 — dedicated game-endpoint parsers](#0056--dedicated-game-endpoint-parsers)
  - [Umpires](#umpires)
  - [Runners and pitches](#runners-and-pitches)
  - [Play-by-play of the majors and the minors](#play-by-play-of-the-majors-and-the-minors)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# MLB Stats API fixture payloads

Captured 2026-05-24 from `https://statsapi.mlb.com/api/v1/`. Used by
`tests/test_mlb_api_parsers.py` to exercise parsers offline.

| File | Endpoint | Notes |
|---|---|---|
| `schedule_2024_09_29.json`       | `/schedule?sportId=1&date=2024-09-29` | 15 games on the final day of the regular season |
| `teams_2024.json`                | `/teams?sportId=1&season=2024`        | 30 MLB teams |
| `team_roster_yankees_2024.json`  | `/teams/147/roster?season=2024`       | NYY full-season roster (~54 players) |
| `standings_2024.json`            | `/standings?leagueId=103,104&season=2024` | 6 divisions × 5 teams each = 30 teams |
| `person_stats_judge_2024.json`   | `/people/592450/stats?stats=season&season=2024` | Aaron Judge's 2024 season splits |
| `venues_active.json`             | `/venues?activeStatus=Y`              | 1,646 active venues (MLB + MiLB + amateur) |
| `sports.json`                    | `/sports`                             | 20 sports (MLB, AAA, AA, A+, A, Rookie, KBO, NPB, etc.) |
| `divisions.json`                 | `/divisions`                          | 61 divisions across all sport IDs |

## 0.0.55 — list-shaped prose endpoints (auto `@return` tables)

Captured 2026-06-12. These feed `returns_schema: native/mlb_api/<short>` via
`tools/codegen/native_fixture_map.yaml` so the generic `parse_mlb_api_list` /
`parse_mlb_api_schedule` parsers emit documented `@return` column tables.

| File | Endpoint | Notes |
|---|---|---|
| `leagues.json`                   | `/leagues?sportId=1`                       | 15 leagues (MLB AL/NL + MiLB) × 40 cols |
| `awards.json`                    | `/awards`                                  | 682 award definitions |
| `award_recipients_almvp.json`    | `/awards/ALMVP/recipients`                 | 95 AL MVP recipients |
| `team_147.json`                  | `/teams/147`                               | single team (NYY) detail |
| `team_alumni_147_2024.json`      | `/teams/147/alumni?season=2024&group=hitting` | 31 NYY hitting alumni |
| `team_affiliates_147.json`       | `/teams/affiliates?teamIds=147`            | 11 NYY org affiliates |
| `season_2024.json`               | `/seasons/2024?sportId=1`                  | single season metadata |
| `venue_3313.json`                | `/venues/3313`                             | single venue detail |
| `sport_players_2024.json`        | `/sports/1/players?season=2024`            | 1,454 MLB players |
| `umpires.json`                   | `/jobs/umpires`                            | 98 active umpires |
| `schedule_postseason_2024.json`  | `/schedule/postseason?season=2024&sportId=1` | 43 postseason games |

## 0.0.56 — dedicated game-endpoint parsers

Captured 2026-06-12 from game `745282`. These use purpose-built parsers
(`parse_mlb_api_boxscore` / `_linescore` / `_play_by_play` / `_win_probability`)
because their payloads nest under keys the generic `parse_mlb_api_list`
does not recognize.

| File | Endpoint | Notes |
|---|---|---|
| `boxscore_745282.json`           | `/game/745282/boxscore`        | per-player batting + pitching box |
| `linescore_745282.json`          | `/game/745282/linescore`       | per-inning home/away line score |
| `play_by_play_745282.json`       | `/game/745282/playByPlay`      | per-play event log (`allPlays`) |
| `win_probability_745282.json`    | `/game/745282/winProbability`  | per-play win-probability series |

## Umpires

Real live feeds from the `baseballr-mlb-raw` archive (`mlb/raw/statsapi/<year>/<game_pk>.json.gz`),
copied 2026-12-22 and cut to the game's id, date and umpires (`gameData.game`, `gameData.datetime`,
`liveData.boxscore.officials` and its `Umpires` note).

| File | Endpoint | Notes |
|---|---|---|
| `feed_officials_446251.json`     | `/v1.1/game/446251/feed/live`  | 2015 NLDS, six umpires |
| `feed_officials_194639.json`     | `/v1.1/game/194639/feed/live`  | 1988, MLB's record has one of the crew |

## Runners and pitches

`feed_plays_716390.json` is a real live feed from the same archive (Tampa Bay at Boston, 2023), copied
2026-12-24 and cut to the game's id and ten of its 63 plays (0 to 5, 13, 18, 19 and 54: substitutions and
mound visits among the pitches, one runner who moves twice). The parquet files are the rows the
sportsdataverse-data releases `mlb_runners` and `mlb_pitches` hold for the same plays (`release_runners_716390`,
`release_pitches_716390`) and for all of game 745282 (`release_runners_745282`), downloaded the same day: a
second, separately built reading of those games. The pitches of 745282 are not here because MLB re-measured
some spin rates between that capture and the release.

## Play-by-play of the majors and the minors

`feed_half_innings_<game_pk>.json` are real live feeds (`/v1.1/game/<game_pk>/feed/live`), captured 2026-12-25 and cut to
the game, its two teams and whole half-innings; hot and cold zones are left out. `baseballr_half_innings.parquet` is what
baseballr's `mlb_pbp(add_base_state = TRUE)` returned for the same plays that day, as text, without links and URL names.

| Game | Level | Why |
|---|---|---|
| `816933` | Triple-A, 2026 | tracked pitches, challenged balls and strikes |
| `587429` | Triple-A, 2019 | a reviewed play |
| `578943` | Class A Short Season, 2019 | a runner placed on second in the tenth, then replaced |
| `137101` | MLB, 1955 | no pitches recorded |

To refresh, re-capture with the same URLs and overwrite the files
(stem-matched). The parser tests are payload-agnostic so newer captures
will keep working as long as the schema doesn't change.

The patch files for game 745282 were captured 2026-12-29 from
`/api/v1.1/game/745282/feed/live/diffPatch` with startTimecode=20240929_193623.
The diff uses endTimecode=20240929_193638. The empty patch repeats the start time.
The single-time request omits endTimecode. Its full feed is trimmed to gamePk,
link and metaData. The two bounded responses retain every operation.
