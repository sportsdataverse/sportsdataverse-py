<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Archive crosswalk fixtures](#archive-crosswalk-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Archive crosswalk fixtures

Real, trimmed inputs for `tests/test_crosswalk_basketball_archive.py`, copied 2026-10-11.

| Path | Source |
|---|---|
| `nba_stats/json/boxscoretraditionalv3/2015/0041400405.json`, `0041400406.json` | `hoopR-nba-stats-raw` (stats.nba.com, 2015 NBA Finals games 5 and 6), unmodified |
| `nba_stats/json/boxscoresummaryv2/2015/0041400405.json` | `hoopR-nba-stats-raw`, unmodified. Game 6 has no summary on purpose, so its date comes from the game log. |
| `nba_stats/json/leaguegamelog/2015/playoffs.json` | `hoopR-nba-stats-raw`, `rowSet` trimmed to game `0041400406` |
| `wnba_stats/json/boxscoretraditionalv3/2015/1041500305.json`, `boxscoresummaryv2/2015/1041500305.json` | `wehoop-wnba-stats-raw` (stats.wnba.com, 2015 WNBA Finals game 5), unmodified |
| `espn/{nba,wnba}_schedule_2015.parquet` | `hoopR-nba-data` / `wehoop-wnba-data` `schedules/parquet/*_schedule_2015.parquet`, filtered to those games and the columns the builder reads |
| `espn/{nba,wnba}_game_rosters_2015.parquet` | `*/game_rosters/parquet/game_rosters_2015.parquet`, filtered the same way |
| `nba_stats/json/boxscoretraditionalv3/2026/0022500026.json`, `0022500056.json`, `boxscoresummaryv2/2026/` (same games) | `hoopR-nba-stats-raw` (stats.nba.com, DEN-POR 2025-10-31 and POR-GSW 2025-11-21, both with Yang Hansen, listed there as "Hansen Yang"), unmodified, copied 2026-11-30 |
| `espn/nba_schedule_2026.parquet`, `espn/nba_game_rosters_2026.parquet` | `hoopR-nba-data` `schedules/parquet/nba_schedule_2026.parquet` and `game_rosters/parquet/game_rosters_2026.parquet`, filtered to ESPN games 401809508 and 401809798 and the columns the builder reads, 2026-11-30 |
| `nba_stats/json/boxscoretraditionalv3/2025/0032400011.json`, `0032400021.json`, `0032400031.json`, `boxscoresummaryv2/2025/` (same games) | `hoopR-nba-stats-raw` (stats.nba.com, 2025 All-Star Sunday: both semifinals and the final, one date), unmodified, copied 2026-12-11 |
| `nba_stats/json/boxscoretraditionalv3/2018/0031700002.json`, `0031700003.json`, `boxscoresummaryv2/2018/` (same games) | `hoopR-nba-stats-raw` (stats.nba.com, 2018-02-16 Rising Stars WLDUSA and Celebrity Game LKRCLP; the Celebrity box has no players), unmodified, copied 2026-12-11 |
| `espn/nba_schedule_{2018,2025}.parquet`, `espn/nba_game_rosters_{2018,2025}.parquet` | `hoopR-nba-data` `schedules/parquet/nba_schedule_{season}.parquet` and `game_rosters/parquet/game_rosters_{season}.parquet`, filtered to ESPN games 401018033 (USA v World) and 401752955-57 (2025 All-Star Sunday) and the 2015 fixture's columns, 2026-12-11 |
| `fox_nba_scores_segment_20150614.json`, `fox_nba_scores_segment_20150616.json` | `api.foxsports.com/bifrost/v1/nba/league/scores-segment/{date}` (the same two Finals games), captured 2026-10-11; image, sort and favorite keys dropped |
| `yahoo_wnba_league_teams.json` | Yahoo shangrila `leagueTeams?league=wnba`, captured 2026-10-11 (today's 15 teams); logo, color, alias, division, conference and standings keys dropped |
| `yahoo_wnba_game_ids_20151014.json` | Yahoo shangrila `leagueGameIdsByDate?leagues=wnba&startRange=2015-10-14&endRange=2015-10-14&season=2015` (2015 WNBA Finals game 5), captured 2026-10-11, unmodified |
| `rescheduled/nba_stats/json/{boxscoresummaryv2,boxscoretraditionalv3}/2026/0022500529.json`, `0022501003.json` | `hoopR-nba-stats-raw` (stats.nba.com): MIA-CHI, postponed from 2026-01-08 to 01-29, and SAS-GSW, first scheduled 2026-03-18 and played 04-01. Unmodified, copied 2026-12-25 |
| `rescheduled/wnba_stats/json/{boxscoresummaryv2,boxscoretraditionalv3}/2019/1021900049.json`, `1021900079.json` | `wehoop-wnba-stats-raw` (stats.wnba.com): WAS-LVA 2019-06-20, and WAS-LVA suspended 2019-07-05 and finished 08-05. Unmodified, copied 2026-12-25 |
| `rescheduled/*/json/leaguegamelog/*/regular-season.json` | The same repositories, `rowSet` trimmed to those games |
| `rescheduled/espn/*` | `sportsdataverse-data` releases `espn_{nba,wnba}_schedules` and `espn_{nba,wnba}_game_rosters`, filtered to those games (with ESPN's postponed listing 401810384) and the columns the builder reads, 2026-12-25 |
