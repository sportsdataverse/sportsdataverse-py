<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [ESPN universal-endpoint fixture payloads](#espn-universal-endpoint-fixture-payloads)
  - [Parser-repair captures (2026-10-18)](#parser-repair-captures-2026-10-18)
  - [Returns-table captures (2026-10-07)](#returns-table-captures-2026-10-07)
  - [Schedule and teams captures (2026-06-08, `tools/capture_espn_fixtures.py`)](#schedule-and-teams-captures-2026-06-08-toolscapture_espn_fixturespy)
  - [Provider-gate captures (2026-10-11, task 1.4)](#provider-gate-captures-2026-10-11-task-14)
  - [MBB bare-year season captures (2026-10-13, task 2.9)](#mbb-bare-year-season-captures-2026-10-13-task-29)
  - [Leaders (byathlete) captures (2026-10-26)](#leaders-byathlete-captures-2026-10-26)
  - [Core v2 teams, standings and injuries captures (2026-12-03)](#core-v2-teams-standings-and-injuries-captures-2026-12-03)
  - [Core v2 athlete and leaders parser captures (2026-12-05, #1520)](#core-v2-athlete-and-leaders-parser-captures-2026-12-05-1520)
  - [Daily snapshot captures (2026-12-15)](#daily-snapshot-captures-2026-12-15)
  - [Site v2 and Core v2 parser captures (2026-12-15, ACC-0336)](#site-v2-and-core-v2-parser-captures-2026-12-15-acc-0336)
  - [Dead-route re-probe captures (2026-12-15, ACC-0336)](#dead-route-re-probe-captures-2026-12-15-acc-0336)
  - [PWHL captures (2026-12-22, #1730)](#pwhl-captures-2026-12-22-1730)
  - [Live parser captures (2026-12-23)](#live-parser-captures-2026-12-23)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# ESPN universal-endpoint fixture payloads

Captured 2026-05-23 from `site.api.espn.com` and `sports.core.api.espn.com`
against the NBA league. Used by `tests/test_espn_universal_parsers.py`.

| File | Endpoint | Notes |
|---|---|---|
| `team_schedule_nba.json`     | Site v2 `teams/13/schedule`                    | LAL, 10 events |
| `team_roster_nba.json`       | Site v2 `teams/13/roster`                      | LAL, 17 athletes + 1 coach |
| `news_nba.json`              | Site v2 `news?limit=5`                         | 5 articles |
| `injuries_nba.json`          | Site v2 `injuries`                             | 26 teams reporting |
| `venues_core_nba.json`       | Core v2 `venues?limit=5`                       | 5 `$ref`-only items |
| `events_core_nba.json`       | Core v2 `events?limit=3`                       | 1 `$ref` item (off-season) |
| `athlete_statslog_lbj.json`  | Core v2 `athletes/1966/statisticslog`          | LeBron, 23 `entries` |
| `recruiting_years_mbb.json`  | Core v2 MBB `recruiting` (captured 2026-07-07) | 23 `$ref`-only year items |
| `recruiting_athletes_mbb_2026.json` | Core v2 MBB `recruiting/2026/athletes?limit=5` (captured 2026-07-07) | 5 INLINE athlete objects (not $ref-only) |
| `recruiting_rankings_mbb_2026.json` | Core v2 MBB `recruiting/2026/rankings` (captured 2026-07-07) | 1 `$ref` ranking-set item ("ESPN Class Rankings") |
| `rankings_cfb.json` | Site v2 `football/college-football/rankings` (captured 2026-10-08) | 5 polls (AP, AFCA Coaches, FCS, D-II, D-III), 2026 week 6; 125 ranked + 83 receiving votes. All five `rankings_*` captures are trimmed to the top-level `rankings` list, dropping each team's `logos` list and the season's `$ref` links (never read by `parse_rankings`) |
| `rankings_mbb.json` | Site v2 `basketball/mens-college-basketball/rankings` (captured 2026-10-08) | 2 polls (AP, Coaches), 2025-26 postseason week 3 (`occurrence` number 20); 50 ranked + 27 receiving votes |
| `rankings_wbb.json` | Site v2 `basketball/womens-college-basketball/rankings` (captured 2026-10-08) | 2 polls (AP, Coaches), 2025-26 postseason week 3; 50 ranked + 25 receiving votes |
| `rankings_mch.json` | Site v2 `hockey/mens-college-hockey/rankings` (captured 2026-10-08) | 1 poll (USCHO Men's), 2026-27 week 2; 20 ranked + 15 receiving votes; no `firstPlaceVotes` on ranked entries |
| `rankings_wch.json` | Site v2 `hockey/womens-college-hockey/rankings` (captured 2026-10-08) | 1 poll (USCHO Women's), 2026-27 week 3; 15 ranked + 5 receiving votes |
| `summary_nba.json`           | Site v2 `summary?event=401585607`              | 2024-03-17 regular season TOR@ORL; ~700KB, 19 top-level sections |
| `summary_nba_2007_team_box.json` | Site v2 `summary?event=271128023` (<https://site.api.espn.com/apis/site/v2/sports/basketball/nba/summary?event=271128023>), read from hoopR-nba-raw `nba/json/raw/271128023.json` at commit d17c1ab | 2007-11-29 regular season GS@SAC; trimmed to `header` + `boxscore` (teams and players), plays and the rest dropped; ESPN doubles the team turnover here: `turnovers=17 teamTurnovers=17 totalTurnovers=34` (GS), `20/20/40` (SAC) |
| `summary_mlb.json`           | Site v2 `summary?event=401701044`              | 2024 World Series G5 LAD@NYY; ~1.8MB, 22 top-level sections |
| `summary_nfl.json`           | Site v2 `summary?event=401671889`              | Super Bowl LIX KC@PHI; ~950KB, 19 sections (uses drives.previous[]) |
| `summary_nhl.json`           | Site v2 `summary?event=401675111`              | 2024 Stanley Cup Final G7 EDM@FLA; ~880KB, 19 sections (no winprob) |
| `summary_wnba.json`          | Site v2 `summary?event=401726992`              | 2024 WNBA Finals G5 MIN@NY; ~760KB, 19 sections |
| `team_roster_{mlb,nfl,nhl,wnba}.json` | Site v2 `teams/{id}/roster` | Cross-league parity captures for `parse_team_roster` (MLB=NYY id 10, NFL=KC id 12, NHL=EDM id 22, WNBA=NYL id 20) |
| `team_schedule_{mlb,nfl,nhl,wnba}.json` | Site v2 `teams/{id}/schedule` | Cross-league captures for `parse_team_schedule` |
| `news_{mlb,nfl,nhl,wnba}.json` | Site v2 `news?limit=5` | Cross-league captures for `parse_news` |
| `injuries_{mlb,nfl,nhl,wnba}.json` | Site v2 `injuries` | Cross-league captures for `parse_injuries`; NFL is the largest (~15 MB) |
| `depthcharts_{nfl,nba,mlb}.json` | Site v2 `teams/{id}/depthcharts` (captured 2026-09-02) | One team each for `parse_depthchart_snapshot`: NFL=ARI id 22 (3 groups / 68 slots, incl. the wr1/wr2/wr3 slots that share one position id), NBA=ATL id 1 (1 / 39), MLB=SEA id 29 (1 / 76) |
| `depthcharts_nhl.json` | Site v2 `teams/25/depthcharts` (captured 2026-09-02) | The empty case: HTTP 200 with the `depthchart` key **absent entirely** (558 bytes), as WNBA and CFB still answer. NHL itself publishes depth charts in season (`team_depthcharts_nhl.json`, 2026-12-15) |
| `standings_nbagl.json` | Site v2 alt `apis/v2/sports/basketball/nba-development/standings?season=2026` (captured 2026-10-05) | NBA G League 2025-26: 2 conferences, 31 teams. Used by `tests/nbagl/test_nbagl_espn.py` |
| `teams_nbagl.json` | Site v2 `basketball/nba-development/teams` (captured 2026-10-05) | NBA G League, 34 teams |
| `scoreboard_nbagl.json` | Site v2 `basketball/nba-development/scoreboard?dates=20260115&limit=500` (captured 2026-10-05) | NBA G League, 7 completed games on 2026-01-15 |

Endpoints are league-agnostic so capturing against NBA is sufficient — the
parsers run identically against MLB, NFL, NHL, WNBA, MBB, WBB, CFB payloads
of the same shape family.

To refresh, re-capture with the same URLs and overwrite the files
(stem-matched). The parser tests are payload-agnostic so newer captures
will keep working as long as the schema doesn't change.

## Parser-repair captures (2026-10-18)

Three endpoints whose parsers had never seen a real payload (their schemas were `unverified`), captured
2026-10-18 (the five non-NBA `athlete_stats` and the NFL `season_draft` for their per-league schemas) by `tools/codegen/capture_fixtures.py --endpoints ...` with the wrapper's documented example
(raw, `return_parsed=False`, NOT trimmed: the stat lists are the rows). Each fixes one parser: Web v3 athlete
stats keep their rows under `categories[].statistics[]`, the Core v2 competitor statistics answer one `splits`
object, and the Core v2 season draft is an index whose `rounds` is a `$ref`.

| file | endpoint | league | URL |
|---|---|---|---|
| `athlete_stats_nba.json` | espn_web_v3 `athlete_stats` | nba | <https://site.web.api.espn.com/apis/common/v3/sports/basketball/nba/athletes/4239/stats> |
| `event_competitor_statistics_nba.json` | espn_core_v2 `event_competitor_statistics` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/competitors/15/statistics> |
| `season_draft_nba.json` | espn_core_v2 `season_draft` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/draft> |
| `season_draft_nfl.json` | espn_core_v2 `season_draft` | nfl | <https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2024/draft> |
| `athlete_stats_wnba.json` | espn_web_v3 `athlete_stats` | wnba | <https://site.web.api.espn.com/apis/common/v3/sports/basketball/wnba/athletes/3149391/stats> |
| `athlete_stats_mbb.json` | espn_web_v3 `athlete_stats` | mbb | <https://site.web.api.espn.com/apis/common/v3/sports/basketball/mens-college-basketball/athletes/4684793/stats> |
| `athlete_stats_wbb.json` | espn_web_v3 `athlete_stats` | wbb | <https://site.web.api.espn.com/apis/common/v3/sports/basketball/womens-college-basketball/athletes/4433403/stats> |
| `athlete_stats_nfl.json` | espn_web_v3 `athlete_stats` | nfl | <https://site.web.api.espn.com/apis/common/v3/sports/football/nfl/athletes/3139477/stats> |
| `athlete_stats_mlb.json` | espn_web_v3 `athlete_stats` | mlb | <https://site.web.api.espn.com/apis/common/v3/sports/baseball/mlb/athletes/39832/stats> |

## Returns-table captures (2026-10-07)

One live payload per ESPN endpoint that had no returns schema, captured by
`tools/codegen/capture_fixtures.py` with the wrapper's documented example (raw, `return_parsed=False`)
for one representative league, then trimmed to 25 elements per list (`recruiting_athletes` to 100,
which keeps every parsed column). `generate.py --schemas` turns each into `schemas/<short>.yaml`.

| file | endpoint | league | URL |
|---|---|---|---|
| `athlete_contracts_nba.json` | espn_core_v2 `athlete_contracts` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/athletes/4239/contracts> |
| `athlete_core_nba.json` | espn_core_v2 `athlete_core` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/athletes/4239> |
| `athlete_gamelog_nba.json` | espn_web_v3 `athlete_gamelog` | nba | <https://site.web.api.espn.com/apis/common/v3/sports/basketball/nba/athletes/4239/gamelog> |
| `athlete_hotzones_mlb.json` | espn_core_v2 `athlete_hotzones` | mlb | <https://sports.core.api.espn.com/v2/sports/baseball/leagues/mlb/athletes/4239/hotzones> |
| `athlete_overview_nba.json` | espn_web_v3 `athlete_overview` | nba | <https://site.web.api.espn.com/apis/common/v3/sports/basketball/nba/athletes/4239/overview> |
| `athlete_seasons_nba.json` | espn_core_v2 `athlete_seasons` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/athletes/4239/seasons> |
| `athlete_splits_nba.json` | espn_web_v3 `athlete_splits` | nba | <https://site.web.api.espn.com/apis/common/v3/sports/basketball/nba/athletes/4239/splits> |
| `athlete_statisticslog_nba.json` | espn_core_v2 `athlete_statisticslog` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/athletes/4239/statisticslog> |
| `athletes_index_nba.json` | espn_core_v2 `athletes_index` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/athletes?active=true&limit=100&page=1> |
| `award_nba.json` | espn_core_v2 `award` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/awards/1> |
| `awards_nba.json` | espn_core_v2 `awards` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/awards?limit=200> |
| `coach_mlb.json` | espn_core_v2 `coach` | mlb | <https://sports.core.api.espn.com/v2/sports/baseball/leagues/mlb/coaches/1> |
| `coach_record_mlb.json` | espn_core_v2 `coach_record` | mlb | <https://sports.core.api.espn.com/v2/sports/baseball/leagues/mlb/coaches/1/record/0> |
| `conferences_nba.json` | espn_site_v2 `conferences` | nba | <https://site.api.espn.com/apis/site/v2/sports/basketball/nba/groups> |
| `event_broadcasts_nba.json` | espn_core_v2 `event_broadcasts` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/broadcasts> |
| `event_competition_nba.json` | espn_core_v2 `event_competition` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793> |
| `event_competitor_nba.json` | espn_core_v2 `event_competitor` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/competitors/15> |
| `event_competitor_linescores_nba.json` | espn_core_v2 `event_competitor_linescores` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/competitors/15/linescores> (captured 2026-12-03 for `tests/codegen/test_wrapper_parse_wiring.py`) |
| `event_competitor_roster_nba.json` | espn_core_v2 `event_competitor_roster` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/competitors/15/roster> |
| `event_competitors_nba.json` | espn_core_v2 `event_competitors` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/competitors> |
| `event_nba.json` | espn_core_v2 `event` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793> |
| `event_odds_nba.json` | espn_core_v2 `event_odds` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/odds> |
| `event_official_detail_nba.json` | espn_core_v2 `event_official_detail` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/officials/1> |
| `event_officials_nba.json` | espn_core_v2 `event_officials` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/officials> |
| `event_play_nba.json` | espn_core_v2 `event_play` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/plays/4015847934> |
| `event_plays_nba.json` | espn_core_v2 `event_plays` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/plays?limit=1000> |
| `event_powerindex_nba.json` | espn_core_v2 `event_powerindex` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/powerindex> |
| `event_predictor_nba.json` | espn_core_v2 `event_predictor` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/predictor> |
| `event_probabilities_nba.json` | espn_core_v2 `event_probabilities` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/probabilities?limit=300> |
| `event_situation_nba.json` | espn_core_v2 `event_situation` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/situation> |
| `event_status_nba.json` | espn_core_v2 `event_status` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/status> |
| `events_nba.json` | espn_core_v2 `events` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events?limit=500> |
| `franchise_nba.json` | espn_core_v2 `franchise` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/franchises/2> |
| `franchises_nba.json` | espn_core_v2 `franchises` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/franchises?limit=200> |
| `league_root_nba.json` | espn_core_v2 `league_root` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba> |
| `position_nba.json` | espn_core_v2 `position` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/positions/1> |
| `positions_nba.json` | espn_core_v2 `positions` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/positions?limit=200> |
| `recruiting_athletes_cfb.json` | espn_core_v2 `recruiting_athletes` | cfb | <https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/recruiting/2026/athletes?limit=1000&page=1> |
| `recruiting_rankings_cfb.json` | espn_core_v2 `recruiting_rankings` | cfb | <https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/recruiting/2026/rankings> |
| `recruiting_years_cfb.json` | espn_core_v2 `recruiting_years` | cfb | <https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/recruiting> |
| `season_athletes_nba.json` | espn_core_v2 `season_athletes` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/athletes?limit=100&page=1> |
| `season_awards_nba.json` | espn_core_v2 `season_awards` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/awards?limit=200> |
| `season_coaches_nba.json` | espn_core_v2 `season_coaches` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/coaches?limit=500> |
| `season_futures_nba.json` | espn_core_v2 `season_futures` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/futures> |
| `season_group_cfb.json` | espn_core_v2 `season_group` | cfb | <https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/seasons/2024/types/2/groups/80> |
| `season_groups_nba.json` | espn_core_v2 `season_groups` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/types/2/groups> |
| `season_info_nba.json` | espn_core_v2 `season_info` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024> |
| `season_pointer_nba.json` | espn_core_v2 `season_pointer` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/season> |
| `season_powerindex_nba.json` | espn_core_v2 `season_powerindex` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/powerindex> |
| `season_recruits_cfb.json` | espn_core_v2 `season_recruits` | cfb | <https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/seasons/2024/recruits?limit=1000&page=1> |
| `season_team_nba.json` | espn_core_v2 `season_team` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/teams/4> |
| `season_teams_nba.json` | espn_core_v2 `season_teams` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/teams?limit=1000&page=1> |
| `season_type_nba.json` | espn_core_v2 `season_type` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/types/2> |
| `season_types_nba.json` | espn_core_v2 `season_types` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/types> |
| `season_week_nba.json` | espn_core_v2 `season_week` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/types/2/weeks/1> |
| `season_week_rankings_cfb.json` | espn_core_v2 `season_week_rankings` | cfb | <https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/seasons/2024/types/2/weeks/1/rankings> |
| `season_weeks_nba.json` | espn_core_v2 `season_weeks` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/types/2/weeks> |
| `seasons_nba.json` | espn_core_v2 `seasons` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons?limit=200> |
| `team_core_nba.json` | espn_core_v2 `team_core` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/teams/4> |
| `team_nba.json` | espn_site_v2 `team` | nba | <https://site.api.espn.com/apis/site/v2/sports/basketball/nba/teams/4> |
| `tournaments_nba.json` | espn_core_v2 `tournaments` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/tournaments?limit=200> |
| `transactions_nba.json` | espn_site_v2 `transactions` | nba | <https://site.api.espn.com/apis/site/v2/sports/basketball/nba/transactions?limit=500> |
| `venue_nfl.json` | espn_core_v2 `venue` | nfl | <https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/venues/3663> |
| `venues_nba.json` | espn_core_v2 `venues` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/venues?limit=1000> |

## Schedule and teams captures (2026-06-08, `tools/capture_espn_fixtures.py`)

Captured on 2026-06-08 (commit `3352368a03`) by `tools/capture_espn_fixtures.py`: each
`scoreboard_<lg>.json` is the raw dict the generated `espn_<lg>_scoreboard(..., return_parsed=False)`
returned for the tool's `_SCOREBOARD_KWARGS`, and each `teams_<lg>.json` is the raw Site v2
`teams?limit=1000` page. The 8 hand-written `espn_<lg>_schedule` / `espn_<lg>_teams` families
run offline on them (`tests/<lg>/test_<lg>_schedule_teams_offline.py`, via
`tests/espn_family_offline.py`).

| file | request | contents |
|---|---|---|
| `scoreboard_cfb.json` | `espn_cfb_scoreboard(dates=20241012, week=7, season_type=2)` | 17 events, 2024 week 7 (2024-10-12/13) |
| `scoreboard_mbb.json` | `espn_mbb_scoreboard(dates=20241201)` | 1 event, 2024-12-01 |
| `scoreboard_mlb.json` | `espn_mlb_scoreboard(dates=20241025)` | 1 event, 2024 World Series game 1 (2024-10-26 UTC) |
| `scoreboard_nba.json` | `espn_nba_scoreboard(dates=20241201)` | 10 events, 2024-12-01/02 UTC |
| `scoreboard_nfl.json` | `espn_nfl_scoreboard(week=6, season_type=2)` | 15 events: no `dates`, so the CURRENT season's week 6 at capture time (2025 season, 2025-10-10/13) |
| `scoreboard_nhl.json` | `espn_nhl_scoreboard(dates=20241201)` | 5 events, 2024-12-01/02 UTC |
| `scoreboard_nhl_pregame.json` | `espn_nhl_scoreboard(dates=20261125)`, fetched 2026-11-26T00:10:47Z | 14 events (6 `in`, 8 `pre`), 28 probable goalies (24 Confirmed, 4 Expected) |
| `scoreboard_wbb.json` | `espn_wbb_scoreboard(dates=20241201)` | 6 events, 2024-12-01/02 UTC |
| `scoreboard_wnba.json` | `espn_wnba_scoreboard(dates=20240622)` | 3 events, 2024-06-22/23 UTC |
| `teams_cfb.json` | `GET https://site.api.espn.com/apis/site/v2/sports/football/college-football/teams?limit=1000` | 755 teams |
| `teams_mbb.json` | `GET https://site.api.espn.com/apis/site/v2/sports/basketball/mens-college-basketball/teams?limit=1000` | 362 teams |
| `teams_mlb.json` | `GET https://site.api.espn.com/apis/site/v2/sports/baseball/mlb/teams?limit=1000` | 30 teams |
| `teams_nba.json` | `GET https://site.api.espn.com/apis/site/v2/sports/basketball/nba/teams?limit=1000` | 30 teams |
| `teams_nfl.json` | `GET https://site.api.espn.com/apis/site/v2/sports/football/nfl/teams?limit=1000` | 32 teams |
| `teams_nhl.json` | `GET https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/teams?limit=1000` | 32 teams |
| `teams_wbb.json` | `GET https://site.api.espn.com/apis/site/v2/sports/basketball/womens-college-basketball/teams?limit=1000` | 361 teams |
| `teams_wnba.json` | `GET https://site.api.espn.com/apis/site/v2/sports/basketball/wnba/teams?limit=1000` | 15 teams |

The standings and leaders captures of the same commit use the tool's `_STANDINGS_KWARGS` /
`_LEADERS_KWARGS` (season 2024).

## Provider-gate captures (2026-10-11, task 1.4)

One request each, from a residential IP on 2026-10-11 (`requests.get`, no credentials):

| file | request | contents |
|---|---|---|
| `scoreboard_cfb_2014_placeholder.json` | `GET http://site.api.espn.com/apis/site/v2/sports/football/college-football/scoreboard?dates=2014&groups=80&limit=500` (HTTP 200, 4.4 MB) | Trimmed to `events[82:87]` (top-level `leagues`, `groups`, `provider`, `week` kept whole): ESPN's real placeholder event (a bare `{}`, event 84 of 500) between two real games on each side. The 2010 season scoreboard the cfb guard was written for no longer carries a placeholder in its first 500 events (re-checked the same day); 2014 still does. |
| `error_404_body.json` | `GET https://site.api.espn.com/apis/site/v2/sports/basketball/mens-college-basketball/summary?event=1` (HTTP 404), captured 2026-10-11 | ESPN's real 404 body, byte-for-byte: `{code, message}` (not the `{code, detail}` signature `scrape/espn/persist.py` checks, B-L4). |
| `athlete_statistics_core_nba_1966_2024.json` | `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/types/2/athletes/1966/statistics/` (HTTP 200) | LeBron James, 2023-24 regular season, byte-for-byte: 3 categories, 112 stats. Drives `tests/test_common_espn_player_stats.py` (B-M33). |
| `athlete_statistics_core_nhl_3895074_2024.json` | `GET https://sports.core.api.espn.com/v2/sports/hockey/leagues/nhl/seasons/2024/types/2/athletes/3895074/statistics/` (HTTP 200, captured 2026-10-22) | Connor McDavid, 2023-24 regular season, byte-for-byte: 84 stats, 11 with no `value` (`displayValue` "0", and "0:00" for `timeBetweenFights`). Drives the B-L20 test in `tests/test_common_espn_player_stats.py` (task 5.1, R979-5). |

## MBB bare-year season captures (2026-10-13, task 2.9)

`curl -s` from a residential IP on 2026-10-13, no credentials, events byte-for-byte. They drive
`tests/mbb/test_mbb_schedule.py` (B-M13, review R855-1): the season sweep reads the calendar,
then requests each game day.

| file | request | contents |
|---|---|---|
| `scoreboard_mbb_dates_2024.json` | `GET https://site.api.espn.com/apis/site/v2/sports/basketball/mens-college-basketball/scoreboard?dates=2024&groups=50&limit=500` (HTTP 200, 8.8 MB, 500 events) | `leagues` whole (its `calendar` lists the 2023-24 season's 148 game days, 2023-11-06 .. 2024-04-08), the first 3 `events`, `eventsDate`. The full answer's events span 2024-01-01 .. 2024-01-13 only: ESPN reads a bare year as the calendar year and stops at `limit` (the B-M13 live TP). |
| `mbb_season_days_2024.json` | the same URL with `dates=` 20231106, 20231220, 20240120, 20240210, 20240309, 20240321, 20240408 (HTTP 200 each: 184, 43, 145, 155, 102, 16, 1 events) | One object keyed by the requested day; each value is that answer's first 2 `events` (1 on 20240408) plus `eventsDate`. Season 2024 throughout; season type 3 (NCAA tournament) on 20240321 and 20240408. |

- `wbb_calendar_2001.json`: `leagues[0].calendar` of `site.api.espn.com/apis/site/v2/sports/basketball/womens-college-basketball/scoreboard?groups=50&dates=2001` (125 dates, 2000-11-10 to 2001-04-01), captured 2026-10-17.

## Leaders (byathlete) captures (2026-10-26)

`urllib` GET from a residential IP on 2026-10-26, no credentials, `User-Agent: Mozilla/5.0`, byte-for-byte.
They drive the `parse_leaders` tests in `tests/test_espn_universal_parsers.py`. Base:
`https://site.web.api.espn.com/apis/common/v3/sports`.

| file | request | contents |
|---|---|---|
| `leaders_cfb_2023_offense_passing.json` | `/football/college-football/statistics/byathlete?season=2023&seasontype=2&category=offense:passing&limit=10` (HTTP 200, 145 KB) | 10 `athletes` (Bo Nix first, 4,508 passing yards), 10 `categories`, 60 `glossary` entries; `pagination.count` 196. The passing ranks are filled; a bare `category=passing` answers HTTP 400 the same day. |
| `leaders_mbb_2024_sort_avg_points.json` | `/basketball/mens-college-basketball/statistics/byathlete?season=2024&seasontype=2&sort=offensive.avgPoints:desc&limit=10` (HTTP 200, 72 KB) | 10 `athletes` in descending `offensive.avgPoints` order, 3 `categories`. |
| `leaders_ufl_no_leaderboard.json` | `/football/ufl/statistics/byathlete?limit=10` (HTTP 200, 285 B) | `{currentSeason}` alone: what every league ESPN keeps no leaderboard for answers (UFL, XFL, CFL, the soccer leagues, college baseball/hockey, the NBA summer leagues, on the same day's sweep). |

The older `leaders_<league>.json` (season 2024, `tools/capture_espn_fixtures.py`) are the same `athletes[]` shape.
No league answered with the older `categories[].leaders[]` shape on the 2026-10-26 sweep of all 40 wrappers.

## Core v2 teams, standings and injuries captures (2026-12-03)

Captured live 2026-12-03 from a residential connection, one league per sport family, for
`tests/codegen/test_core_v2_wiring.py`. The unseasoned `athletes/{id}/injuries` path answered 404 for
every league tried (nba, nfl, nhl, mlb, cfb), so the injuries captures use the season path.

| File | Endpoint | League | Request |
|---|---|---|---|
| `teams_core_nba.json` | espn_core_v2 `teams_core` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/teams?limit=1000&page=1>; 30 team `$ref`s |
| `teams_core_nfl.json` | espn_core_v2 `teams_core` | nfl | <https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/teams?limit=1000&page=1>; 32 team `$ref`s |
| `teams_core_mlb.json` | espn_core_v2 `teams_core` | mlb | <https://sports.core.api.espn.com/v2/sports/baseball/leagues/mlb/teams?limit=1000&page=1>; 30 team `$ref`s |
| `teams_core_nhl.json` | espn_core_v2 `teams_core` | nhl | <https://sports.core.api.espn.com/v2/sports/hockey/leagues/nhl/teams?limit=1000&page=1>; 32 team `$ref`s |
| `teams_core_soccer.json` | espn_core_v2 `teams_core` | soccer | <https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/teams?limit=1000&page=1>; 20 team `$ref`s |
| `teams_core_lacrosse.json` | espn_core_v2 `teams_core` | lacrosse | <https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/teams?limit=1000&page=1>; 20 team `$ref`s |
| `teams_core_golf.json` | espn_core_v2 `teams_core` | golf | <https://sports.core.api.espn.com/v2/sports/golf/leagues/tgl/teams?limit=1000&page=1>; 7 team `$ref`s |
| `standings_core_nba.json` | espn_core_v2 `standings_core` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/standings>; one `$ref` to the season's standings |
| `standings_core_cfb.json` | espn_core_v2 `standings_core` | cfb | <https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/standings>; one `$ref` to the season's standings |
| `standings_core_mlb.json` | espn_core_v2 `standings_core` | mlb | <https://sports.core.api.espn.com/v2/sports/baseball/leagues/mlb/standings>; one `$ref` to the season's standings |
| `standings_core_nhl.json` | espn_core_v2 `standings_core` | nhl | <https://sports.core.api.espn.com/v2/sports/hockey/leagues/nhl/standings>; one `$ref` to the season's standings |
| `standings_core_soccer.json` | espn_core_v2 `standings_core` | soccer | <https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/standings>; one `$ref` to the season's standings |
| `athlete_injuries_nba.json` | espn_core_v2 `athlete_injuries` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2027/athletes/4873201/injuries>; an athlete on the injury report when captured |
| `athlete_injuries_nfl.json` | espn_core_v2 `athlete_injuries` | nfl | <https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2026/athletes/4698113/injuries>; an athlete on the injury report when captured |
| `athlete_injuries_nhl.json` | espn_core_v2 `athlete_injuries` | nhl | <https://sports.core.api.espn.com/v2/sports/hockey/leagues/nhl/seasons/2027/athletes/5291946/injuries>; an athlete on the injury report when captured |
| `athlete_injuries_mlb.json` | espn_core_v2 `athlete_injuries` | mlb | <https://sports.core.api.espn.com/v2/sports/baseball/leagues/mlb/seasons/2026/athletes/4837406/injuries>; an athlete on the injury report when captured |

## Core v2 athlete and leaders parser captures (2026-12-05, #1520)

Raw (`return_parsed=False` shape, NOT trimmed) captures of the three Core v2 routes `parse_items` read as
0x0: their rows sit under `splits.categories[].stats[]`, `events.items[]` and `categories[].leaders[]`.
Each now has its own parser (`parse_athlete_career_stats`, `parse_athlete_eventlog`, `parse_core_leaders`).

| file | endpoint | league | URL |
|---|---|---|---|
| `athlete_career_stats_nba.json` | espn_core_v2 `athlete_career_stats` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/athletes/4239/statistics>; 114 stats in 3 categories |
| `athlete_eventlog_nba.json` | espn_core_v2 `athlete_eventlog` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/athletes/3945274/eventlog>; 20 games of the 2027 season, one page |
| `season_type_leaders_nba.json` | espn_core_v2 `season_type_leaders` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/types/2/leaders>; 16 categories of 25 leaders |
| `athlete_eventlog_nhl_3895074_p1.json` | espn_core_v2 `athlete_eventlog` | nhl | <https://sports.core.api.espn.com/v2/sports/hockey/leagues/nhl/athletes/3895074/eventlog>; page 1 of 2, 25 of 31 games |
| `athlete_eventlog_nhl_3895074_p2.json` | espn_core_v2 `athlete_eventlog` | nhl | <https://sports.core.api.espn.com/v2/sports/hockey/leagues/nhl/athletes/3895074/eventlog?page=2>; page 2 of 2, the other 6 of 31 games |
| `season_type_leaders_mlb_2024_2.json` | espn_core_v2 `season_type_leaders` | mlb | <https://sports.core.api.espn.com/v2/sports/baseball/leagues/mlb/seasons/2024/types/2/leaders>; 20 categories, 500 rows, 11 leaders without a team link (`opponentAvg`) |
| `season_type_leaders_eng1_2025_1.json` | espn_core_v2 `season_type_leaders` | soccer (eng.1) | <https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2025/types/1/leaders>; 12 categories, 300 rows, with soccer's `shortDisplayValue` |

## Daily snapshot captures (2026-12-15)

Captured live from a residential IP on 2026-12-15 for the daily surfaces of `sportsdataverse/espn_daily_snapshots.py`
(`parse_transactions_snapshot`, `parse_coaches_snapshot`, `parse_futures_snapshot`, `parse_event_odds_snapshot`), used by
`tests/test_espn_snapshots.py`. Trimmed to a few rows with real values; `logos` / `links` dropped.

| file | endpoint | notes |
|---|---|---|
| `transactions_nfl.json` | <https://site.api.espn.com/apis/site/v2/sports/football/nfl/transactions?limit=500> | first 6 of the 500 on page 1 (`count` 2565, `pageCount` 6), every top-level key kept |
| `transactions_nfl_p1.json` / `transactions_nfl_p2.json` | <https://site.api.espn.com/apis/site/v2/sports/football/nfl/transactions?limit=500> and `&page=2` | pages 1 and 2 of 6 (`pageIndex` 1 / 2, `count` 2565), each trimmed to its first 2 and last 2 rows (page 1: 2026-12-14 .. 11-04, page 2: 11-04 .. 09-22) with `team` cut to `id` / `abbreviation` / `displayName`; the pager's `since_date` test |
| `transactions_nba_2025.json` / `transactions_nba_2026.json` / `transactions_nba_2027.json` | <https://site.api.espn.com/apis/site/v2/sports/basketball/nba/transactions?limit=500&season=2025>, the same with no `season`, and `season=2027` | captured 2026-12-25: the feed is filed by calendar year (`requestedYear`). 2025: first 5 and last of 481 rows. 2026: first 2 and the 3 rows up to 2026-01-05 of 459. 2027: as captured, `count: 0` and no `transactions` key. `team` cut as above; the January tests |
| `transactions_cfb.json` | <https://site.api.espn.com/apis/site/v2/sports/football/college-football/transactions?limit=500> | as captured: HTTP 200 with `count: 0` and no `transactions` key (MBB and WBB answer the same) |
| `season_coaches_nfl.json` | <https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2026/coaches?limit=500> | as captured: 32 `$ref`-only items |
| `season_coach_nfl.json` | the first item's `$ref` (coach 4872749) | as captured: `experience: 0`, `team.$ref` .../teams/22 |
| `season_coach_mbb.json` | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/mens-college-basketball/seasons/2027/coaches/32116> | as captured: no `experience` key, `team.$ref` .../teams/2 |
| `season_futures_nfl.json` | <https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2026/futures> | 2 of 21 markets (1208 Regular Season MVP, athlete books; 1561 Super Bowl Winner, team books), 4 books each |
| `season_futures_wbb.json` | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2027/futures> | as captured: no markets |
| `scoreboard_odds_nba.json` | <https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard> | 2 pregame events, each with one DraftKings `odds` entry (moneyline / pointSpread / total, open and close); `footer`, broadcasts, leaders, venue and competitor stats dropped |
| `scoreboard_odds_nfl.json` | <https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard?dates=20261217> | the one pregame event that day (401873124), same trim |
| `scoreboard_odds_nfl_final.json` | <https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard> | 2 of 15 week-15 events, all final and carrying no `odds` |

## Site v2 and Core v2 parser captures (2026-12-15, ACC-0336)

Five wrappers whose `parse_items` read none of the live payload (0x0); each now has its own parser
(`parse_statistics_league`, `parse_site_draft`, `parse_team_depthcharts`, `parse_event_play_personnel`) or reuses
`parse_core_leaders`. Captured by `tools/codegen/capture_fixtures.py --endpoints <short> --league <league>` with the
wrapper's documented example (raw, `return_parsed=False`). The `statistics_league_*` (nfl 20.9 MB raw) and
`team_depthcharts_*` captures are trimmed of every `links`, `logos` and `headshot` key, which no parser reads (the cfb,
mbb, nhl, wnba and epl statistics also of each leader's unread `statistics` block, 32 MB raw for cfb); the rest are
untrimmed. The soccer leagues (epl, laliga, bundesliga, seriea, ligue1, mls, ligamx, ucl, uel, nwsl, wc) answered the
same list shape on 2026-12-15; `statistics_league_epl.json` stands for them.

| file | endpoint | league | URL |
|---|---|---|---|
| `statistics_league_nfl.json` | espn_site_v2 `statistics_league` | nfl | <https://site.api.espn.com/apis/site/v2/sports/football/nfl/statistics>; 2026 regular season, 16 categories, 785 leaders |
| `draft_nba.json` | espn_site_v2 `draft` | nba | <https://site.api.espn.com/apis/site/v2/sports/basketball/nba/draft?season=2024>; 58 picks, 22 traded |
| `draft_wnba.json` | espn_site_v2 `draft` | wnba | <https://site.api.espn.com/apis/site/v2/sports/basketball/wnba/draft?season=2024>; 36 picks, pick 30 has no `alternativeId` |
| `team_depthcharts_nfl.json` | espn_site_v2 `team_depthcharts` | nfl | <https://site.api.espn.com/apis/site/v2/sports/football/nfl/teams/4/depthcharts>; 3 groups, 67 slots |
| `team_depthcharts_nhl.json` | espn_site_v2 `team_depthcharts` | nhl | <https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/teams/4/depthcharts>; 3 groups (Default, Power Play, Penalty Kill), 45 slots |
| `statistics_league_nhl.json` | espn_site_v2 `statistics_league` | nhl | <https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/statistics>; 9 categories, 394 leaders |
| `statistics_league_cfb.json` | espn_site_v2 `statistics_league` | cfb | <https://site.api.espn.com/apis/site/v2/sports/football/college-football/statistics>; 13 categories, 650 leaders |
| `statistics_league_mbb.json` | espn_site_v2 `statistics_league` | mbb | <https://site.api.espn.com/apis/site/v2/sports/basketball/mens-college-basketball/statistics>; 14 categories, 700 leaders |
| `statistics_league_wnba.json` | espn_site_v2 `statistics_league` | wnba | <https://site.api.espn.com/apis/site/v2/sports/basketball/wnba/statistics>; 2026 off season, 15 categories, 750 leaders, 7 without a team (free agents); 404 on an earlier probe the same day |
| `statistics_league_epl.json` | espn_site_v2 `statistics_league` | epl | <https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/statistics>; soccer's shape: `stats` is the category list (goals, assists), 100 leaders |
| `leaders_core_nba.json` | espn_core_v2 `leaders_core` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/leaders>; all-time, 5 categories of 25 |
| `event_competitor_leaders_nba.json` | espn_core_v2 `event_competitor_leaders` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401584793/competitions/401584793/competitors/15/leaders>; 6 categories, 42 rows |
| `event_play_personnel_nhl.json` | espn_core_v2 `event_play_personnel` | nhl | <https://sports.core.api.espn.com/v2/sports/hockey/leagues/nhl/events/401560286/competitions/401560286/plays/401560286000000530/personnel>; 6 skaters a side |

## Dead-route re-probe captures (2026-12-15, ACC-0336)

Raw captures (`capture_fixtures.py`, NOT trimmed) of the routes recorded dead on 2026-10-07, taken with real ids
after a re-probe in eight leagues. Each URL is the one ESPN's own `$ref` links point at. Replayed by
`tests/codegen/test_espn_dead_routes.py`.

| file | endpoint | league | URL |
|---|---|---|---|
| `event_competitor_record_nba.json` | espn_core_v2 `event_competitor_record` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/401937107/competitions/401937107/competitors/30/records>; 5 records |
| `event_propbets_nfl.json` | espn_core_v2 `event_propbets` | nfl | <https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/events/401873133/competitions/401873133/odds/100/propBets?limit=500>; 117 props of a scheduled game, provider 100 |
| `event_leaders_nfl.json` | espn_core_v2 `event_leaders` | nfl | <https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/events/401873098/competitions/401873098/leaders>; a played game |
| `coach_season_nba.json` | espn_core_v2 `coach_season` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2027/coaches/52120> |
| `athlete_awards_nba.json` | espn_core_v2 `athlete_awards` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/athletes/1966/awards?limit=500>; 42 awards |
| `league_calendar_nba.json` | espn_core_v2 `league_calendar` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/calendar/ondays>; the 2027 season's game days |
| `season_draft_rounds_nba.json` | espn_core_v2 `season_draft_rounds` | nba | <https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2026/draft/rounds>; 2 rounds, 60 picks |
| `season_qbr_nfl.json` | espn_core_v2 `season_qbr` | nfl | <https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2025/types/2/groups/9/qbr/0?limit=500>; 28 qualified passers |
| `athlete_vs_athlete_mlb.json` | espn_core_v2 `athlete_vs_athlete` | mlb | <https://sports.core.api.espn.com/v2/sports/baseball/leagues/mlb/athletes/39832/vsathlete/32081>; Ohtani against Gerrit Cole |
| `athlete_bio_nba.json` | espn_web_v3 `athlete_bio` | nba | <https://site.web.api.espn.com/apis/common/v3/sports/basketball/nba/athletes/1966/bio>; team history and awards |
| `season_qbr_week_nfl.json` | espn_core_v2 `season_qbr_week` | nfl | <https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2024/types/2/weeks/1/qbr/0?limit=500>; re-captured 2026-12-15 whole (32 passers; the 2026-10-07 capture was page 1 of 2) |
| `league_calendar_nfl.json` | espn_core_v2 `league_calendar` | nfl | <https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/calendar/ondays>; 76 game days and 4 season types with 26 week entries (label, detail, start, end) |
| `season_draft_rounds_mlb.json` | espn_core_v2 `season_draft_rounds` | mlb | <https://sports.core.api.espn.com/v2/sports/baseball/leagues/mlb/seasons/2026/draft/rounds>; count 0, ESPN lists no rounds |

## PWHL captures (2026-12-22, #1730)

Untrimmed response bodies, captured 2026-12-22 04:07 UTC. Used by `tests/codegen/test_pwhl_espn.py`.

| File | Endpoint | Notes |
|---|---|---|
| `scoreboard_pwhl.json` | Site v2 `hockey/pwhl/scoreboard?dates=20261217&limit=500` | 2 finals: VAN 0, MIN 2; SJ 2, HAM 3 in a shootout |
| `summary_pwhl.json` | Site v2 `hockey/pwhl/summary?event=401935222` | VAN at MIN. ESPN sets `boxscoreAvailable: false`: `plays` and every box score statistics list are empty |
| `teams_pwhl.json` | Site v2 `hockey/pwhl/teams?limit=1000` | 12 teams |
| `standings_pwhl.json` | v2 `hockey/pwhl/standings` (no season sent) | 2026-27, 2 conferences of 6 teams |

## Live parser captures (2026-12-23)

One real response per endpoint, saved on 2026-12-23 (UTC) from the call in the table with `return_parsed=False`.
Arrays are cut to their first entries. In the `cdn_*` pages, the blocks no parser reads (ads, analytics, navigation, news) are
removed; `standings`, and the player box in `cdn_playbyplay_nfl.json`, keep more entries so every column still appears.
Each parses to the same columns and types as the full response. Do not hand-edit.

| File | Call |
|---|---|
| `athlete_fights_mma.json` | `espn_mma_player_fights(league='ufc', athlete_id='4049391')` |
| `athlete_record_mma.json` | `espn_mma_player_record(league='ufc', athlete_id='4049391')` |
| `cdn_boxscore_nba.json` | `espn_nba_cdn_boxscore(game_id='401705127')` |
| `cdn_playbyplay_nfl.json` | `espn_nfl_cdn_playbyplay(game_id='401671881')` |
| `cdn_rankings_cfb.json` | `espn_cfb_cdn_rankings(season=2024, week=5, season_type=2)` |
| `cdn_schedule_nfl.json` | `espn_nfl_cdn_schedule(season=2024, week=5, season_type=2)` |
| `cdn_scoreboard_nba.json` | `espn_nba_cdn_scoreboard(date='20250115')` |
| `circuit_racing.json` | `espn_racing_circuit(league='f1', circuit_id=601)` |
| `circuits_racing.json` | `espn_racing_circuits(league='f1')` |
| `event_competitions_mma.json` | `espn_mma_game_competitions(league='ufc', event_id='600061400')` |
| `event_competitions_racing.json` | `espn_racing_game_competitions(league='f1', event_id='600057451')` |
| `event_competitions_tennis.json` | `espn_tennis_game_competitions(league='atp', event_id='189-2026')` |
| `event_competitor_status_racing.json` | `espn_racing_game_team_status(league='f1', event_id='600057451', cid='401839147', team_id='4665')` |
| `event_statistics_racing.json` | `espn_racing_game_statistics(league='f1', event_id='600057451', cid='401839147')` |
| `leaderboard_golf.json` | `espn_golf_leaderboard(league='pga', event_id='401811941')` |
| `season_athlete_eventlog_mma.json` | `espn_mma_season_player_eventlog(league='ufc', season=2026, athlete_id='4049391')` |
| `season_athlete_eventlog_racing.json` | `espn_racing_season_player_eventlog(league='f1', season=2026, athlete_id='4665')` |
| `season_athlete_eventlog_tennis.json` | `espn_tennis_season_player_eventlog(league='atp', season=2026, athlete_id='9250')` |
| `season_athlete_racing.json` | `espn_racing_season_player(league='f1', season=2026, athlete_id='4665')` |
| `season_athlete_statistics_tennis.json` | `espn_tennis_season_player_statistics(league='atp', season=2026, season_type=2, athlete_id='9250')` |
| `season_athlete_tennis.json` | `espn_tennis_season_player(league='atp', season=2026, athlete_id='9250')` |
| `season_manufacturer_racing.json` | `espn_racing_season_manufacturer(league='f1', season=2026, manufacturer_id=106967)` |
| `season_manufacturers_racing.json` | `espn_racing_season_manufacturers(league='f1', season=2026)` |
| `season_type_standing_racing.json` | `espn_racing_season_type_standing(league='f1', season=2026, season_type=2, standings_id=0)` |
| `season_type_standings_racing.json` | `espn_racing_season_type_standings(league='f1', season=2026, season_type=2)` |
| `season_week_ranking_tennis.json` | `espn_tennis_season_week_ranking(league='atp', season=2026, season_type=2, week=51, ranking_id=1)` |
| `teams_site_mlb.json` | `espn_mlb_teams_site()` |
| `teams_site_nba.json` | `espn_nba_teams_site()` |
| `teams_site_nfl.json` | `espn_nfl_teams_site()` |
| `teams_site_nhl.json` | `espn_nhl_teams_site()` |
| `tournament_season_tennis.json` | `espn_tennis_tournament_season(league='atp', tournament_id='189', season=2026)` |
| `tournament_seasons_tennis.json` | `espn_tennis_tournament_seasons(league='atp', tournament_id='189')` |
| `tournament_tennis.json` | `espn_tennis_tournament(league='atp', tournament_id='189')` |
