<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Fox Bifrost fixtures](#fox-bifrost-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Fox Bifrost fixtures

Real captures from `api.foxsports.com/bifrost/v1` (public data-tier key),
captured 2026-08-07. Used by `tests/test_fox_wbb_wnba_offline.py`.

| File | URL |
|---|---|
| `wnba_team_3_standings.json` | `/wnba/team/3/standings` (league-wide WNBA standings; team directory source) |
| `wcbk_team_11_standings.json` | `/wcbk/team/11/standings` (Big East standings from the UConn seed) |
| `nba_team_1_standings.json` | `/nba/team/1/standings` (league-wide NBA standings, all 30 teams; team directory source) |

Captured 2026-06-09/12 by the maintainers' Fox crawl, used by
`tests/test_fox_layout.py` (shared layout layer + per-league builder):

| File | URL |
|---|---|
| `cbk_league_teamnav.json` | `/cbk/league/teamnav` (flat `navItems` team directory) |
| `cbk_league_conferences.json` | `/cbk/league/conferences` (`groups[].items[]` conference directory) |
| `cbk_league_scores.json` | `/cbk/league/scores` (`groupList` / `dailyList` nav selections) |
| `cbk_team_roster.json` | `/cbk/team/27/roster` |
| `cbk_team_gamelog.json` | `/cbk/team/27/gamelog` |
| `cbk_event_data_pbp_first_half.json` | `/cbk/event/262052/data`, **trimmed** to `pbp.sections[0].groups[0]` (1ST HALF, 158 plays) |
| `cfb_event_standings.json` | `/cfb/event/{id}/standings` |
| `cbk_league_polls.json` | `/cbk/league/polls` (AP, Coaches, RPI -- RPI has no change column) |
| `wcbk_league_polls.json` | `/wcbk/league/polls` (AP, Coaches, RPI) |
| `cfb_league_polls.json` | `/cfb/league/polls` (CFP committee, AP, Coaches) |
| `nfl_league_header.json` | `/nfl/league/header` |
| `nfl_team_header.json` | `/nfl/team/10/header` |
| `nfl_league_playernews.json` | `/nfl/league/playernews` |
| `nfl_league_stats.json` | `/nfl/league/stats` (`leadersSections`) |
| `nba_league_odds.json` | `/nba/league/odds` (`six-pack` modules) |
| `nba_event_matchup.json` | `/nba/event/{id}/matchup` |
| `nba_event_recap.json` | `/nba/event/{id}/recap` (`topPerformers`) |
| `ufl_event_odds.json` | `/ufl/event/{id}/odds` (a populated `sixPack`) |
| `ufl_league_stats_con_team.json` | `/ufl/league/stats-con/team/{cat}/0` |
| `wnba_team_stats.json` | `/wnba/team/3/stats` (`leadersSections`) |
| `soccer_league_scores_segment.json` | `/soccer/league/scores-segment/c1d20260519` |
| `topevents_scoreboard_segment_1.json` | `/topevents/scoreboard/segment/1` |
| `explore_browse_sports_main.json` | `/explore/browse/sports/main` |
| `search_entities.json` | `/search/entities?text=chiefs` |
| `trending_videos.json` | `/general/trending/videos` (feed key), **trimmed** to the first 3 results |

Two files in the table above are marked **trimmed**: they are unmodified captured JSON with a
list truncated (the CMS documents and the pbp half are otherwise ~1 MB each).
Every value asserted in the tests comes from the capture as served.

Captured 2026-12-15, used by `tests/test_fox_layout.py::test_parse_odds_section_list_six_pack`.
Basketball and hockey answer `event/{id}/odds` with `sectionList` only (no top-level `sixPack`);
each file is **trimmed** to the `six-pack` module (the chart, breakdown and props modules dropped):

| File | URL |
|---|---|
| `nba_event_106422_odds.json` | `/nba/event/106422/odds` |
| `wnba_event_2278_odds.json` | `/wnba/event/2278/odds` |
| `cbk_event_262052_odds.json` | `/cbk/event/262052/odds` |
| `wcbk_event_389046_odds.json` | `/wcbk/event/389046/odds` |
| `nhl_event_44398_odds.json` | `/nhl/event/44398/odds` (`PUCK LINE` header in place of `SPREAD`) |

Captured 2026-12-22, used by `tests/test_fox_layout.py` and `tests/cfb/test_cfb_fox_ext.py` (NM-0581, NM-0587).
One answer stacks several leaderboards, each with its own headers; every board is **trimmed** to its first 3 rows:

| File | URL |
|---|---|
| `cbk_league_stats_con_scoring_0.json` | `/cbk/league/stats-con/player/scoring/0` |
| `cfb_league_stats_con_passing_0.json` | `/cfb/league/stats-con/player/passing/0?groupId=2` |
| `cfb_league_stats_con_passing_1.json` | `/cfb/league/stats-con/player/passing/1?groupId=2` |

The CFB Fox pbp fixture lives separately at
`tests/cfb/fixtures/fox_cfb_event_41616_data.json`.
