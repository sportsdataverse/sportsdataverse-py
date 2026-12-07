<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [stats.nba.com / stats.wnba.com capture fixtures](#statsnbacom--statswnbacom-capture-fixtures)
  - [2026-08-23 stats-surface expansion captures](#2026-08-23-stats-surface-expansion-captures)
  - [2026-08-26 video-endpoint re-probe captures](#2026-08-26-video-endpoint-re-probe-captures)
  - [2026-12-07 "Inside the Game" captures](#2026-12-07-inside-the-game-captures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# stats.nba.com / stats.wnba.com capture fixtures

The original pilot captures (cap_leaguedashplayerstats_*, cap_playercareerstats_nba, cap_scoreboardv3_nba, cap_shotlocations_nba) come from the 0.0.72 capture sweep.

## 2026-08-23 stats-surface expansion captures

Captured live from a residential IP with curl_cffi `impersonate="chrome"`:

| fixture | endpoint / host | request |
|---|---|---|
| cap_playbyplayv2_wnba.json | stats.wnba.com/stats/playbyplayv2 | GameID=1022400050 |
| cap_boxscoretraditionalv3_wnba.json | stats.wnba.com/stats/boxscoretraditionalv3 | GameID=1022400001 |
| cap_boxscoresummaryv3_wnba.json | stats.wnba.com/stats/boxscoresummaryv3 | GameID=1022400001 |
| cap_homepagev2_wnba.json | stats.wnba.com/stats/homepagev2 | Season=2024, Team, Traditional |
| cap_playercareerbycollegerollup_wnba.json | stats.wnba.com/stats/playercareerbycollegerollup | Season=2024, Totals |
| cap_scoreboardv2_nba.json | stats.nba.com/stats/scoreboardv2 | GameDate=2025-01-15 |

## 2026-08-26 video-endpoint re-probe captures

Captured live from a residential IP with curl_cffi `impersonate="chrome"`. These
three endpoints ship `resultSets` as the video envelope
`{Meta: {videoUrls: [...]}, playlist: [...]}` (a dict, not the tabular
`[{name, headers, rowSet}]` list) — the earlier capture sweep's shape detector
misread that as dead. `cap_videodetailsasset_nba.json` is truncated to the first
3 of 609 `videoUrls`/`playlist` items (the full payload is ~838KB).

| fixture | endpoint / host | request |
|---|---|---|
| cap_videodetailsasset_nba.json | stats.nba.com/stats/videodetailsasset | ContextMeasure=FGM, PlayerID=2544, TeamID=1610612747, Season=2022-23, SeasonType=Regular Season, LastNGames=0, Month=0, OpponentTeamID=0, Period=0 |
| cap_videoevents_nba.json | stats.nba.com/stats/videoevents | GameID=0022201086, GameEventID=7 |
| cap_videoeventsasset_nba.json | stats.nba.com/stats/videoeventsasset | GameID=0022201086, GameEventID=7 |

## 2026-12-07 "Inside the Game" captures

Captured live from a residential IP with curl_cffi `impersonate="chrome"`. None of these
endpoints uses `resultSets`: each answers `{params (or leagueId/seasonYear/...), <key>: [{row}, ...]}`,
which `parse_nba_stats_result_sets` reads as one result set named after the key. Each body is
trimmed with `tools/codegen/vendor_captures.trim` (first 2 rows plus any row adding a new
field/type pair), which keeps the parsed columns and dtypes of the full body; the full row
counts are in the last column.

| fixture | endpoint / host | request | full rows |
|---|---|---|---|
| cap_shotqualityleaders_nba.json | stats.nba.com/stats/shotqualityleaders | LeagueID=00, Season=2025-26, SeasonType=Regular Season, TeamID=0 | 125 |
| cap_gravityleaders_nba.json | stats.nba.com/stats/gravityleaders | LeagueID=00, Season=2025-26, SeasonType=Regular Season, TeamID=0 | 234 |
| cap_leverageleaders_nba.json | stats.nba.com/stats/leverageleaders | LeagueID=00, Season=2025-26, SeasonType=Regular Season, TeamID=0 | 234 |
| cap_zonedefenseteamleaders_nba.json | stats.nba.com/stats/zonedefenseteamleaders | LeagueID=00, Season=2025-26, SeasonType=Regular Season, type=defense | 30 |
| cap_handlescore_nba.json | stats.nba.com/stats/handlescore | LeagueID=00, Season=2025-26, SeasonType=Regular Season | 2,456 |
| cap_dunkscoreleaders_nba.json | stats.nba.com/stats/dunkscoreleaders | LeagueID=00, Season=2025-26, SeasonType=Regular Season, TeamID=0 | 11,533 |
| cap_shotqualityleaders_wnba.json | stats.wnba.com/stats/shotqualityleaders | LeagueID=10, Season=2025, SeasonType=Regular Season, TeamID=0 | 61 |
| cap_gravityleaders_wnba.json | stats.wnba.com/stats/gravityleaders | LeagueID=10, Season=2025, SeasonType=Regular Season, TeamID=0 | 62 |
