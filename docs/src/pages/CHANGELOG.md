---
title: Changelog
---

# Changelog

The newest releases. Changes merged since 0.2.0 are under [Unreleased](/changelog-unreleased); older releases are in the [archive](/changelog-archive).

## 0.2.0 Release: December 11, 2026

**Highlights**

0.2.0 is the stable release after the 0.2.0b1 beta, and the first stable release since 0.1.4. `pip install -U
sportsdataverse` installs it, with no `--pre`. Before you upgrade, read the
[0.2.0 migration guide](https://py.sportsdataverse.org/docs/guides/migration-0-2-0) and the breaking changes in this
section and in the 0.2.0b1 section (on the docs site, in the changelog archive).

- **Breaking changes since the beta, among them:** `espn_{mbb,wbb,nba,wnba}_pbp()` return the release play-by-play
  frame (the old dict is `return_parsed=False`). Live `pwhl_pbp` and every HockeyTech `<league>_pbp` return `x_coord` /
  `y_coord` in feet. CFB ratings are refit (`efficiency_ratings` runs the `cfb_adjusted_epa` fit and leaves garbage
  time out), and `cfb_playoff_seeds` uses the 2026 CFP rule by default. `nba_draft_model` projects from the draft
  pick, plain RAPM fits at one penalty per league, and the `nfl_model_pbp` Shield schema changes. NBA, WNBA and G
  League stats play-by-play orders rows within a clock tick by v3 `actionId` (a few repaired rows go back to the
  position they were typed in), so row order and `order_index` change until each season is republished.
  `espn_<league>_player_injuries` takes a required `season` and is removed for ten leagues whose route fails, and
  `espn_<league>_teams_core` names its team URL column `$ref`. An ESPN 400 naming an unsupported query parameter
  raises `ValueError`, one saying a resource is not supported raises `NoDataError`. ESPN `cpoe` is in percentage
  points. Basketball release ids are Int32 and NBA bridge ids Int64; football `fixed_drive` / `series`, `load_cfb_pbp`
  ids and the processed `yds_penalty` are Int64. MLB Statcast models score the regular season by default, NHL in-game
  win probability needs a `period` column, and the Yahoo editorial functions are gone.
- **Basketball analytics across the NBA, WNBA, men's and women's college.** Team strength and season rates, WAR, play
  styles, lineup, on/off and WOWY tables, game flow and game stories, official and coach seasons, and EPV on every
  play-by-play event. Season sims, pregame projections, bracketology and tournament-run tables cover the rest of a
  season.
- **College football and the NFL.** CFB adds opponent-adjusted breakdowns, an adjusted EPA ledger, hierarchical
  ratings, special teams phase ratings, player havoc counts and `cfb_resume` extras, with named tacklers, hurriers and
  penalized players on the processed play-by-play. `espn_nfl_pbp_nflverse` reads ESPN play-by-play as nflverse
  `play_by_play`, and the NFL adds `nfl_adjusted_epa_ledger` and an opt-in starting-QB layer.
- **New sources.** 16 ESPN Fantasy wrappers, PGA TOUR and ESPN golf, PLL and ESPN lacrosse, the keyless Polymarket US
  API, Kalshi order-book pricing, Transfermarkt soccer data with crosswalks, and 11 more NHL api-web wrappers.
- **Baseball and the CLI.** `mlb_markov_run_expectancy`, `load_mlb_chadwick_register` and ESPN MLB box scores
  join the MLB set. The `sdv` command line is rebuilt on cyclopts and Rich, with unchanged commands, flags and exit
  codes.

### Breaking changes

- **`nfl_model_pbp` / Shield play-by-play schema:** `drive_start_yard_line` / `drive_end_yard_line` are nflverse's text
  (`"BAL 20"`; were Int64), drive transitions nflverse's codes, team columns name relocated clubs LV / LAC / LA in every
  season, playoff weeks run 18-22. Republish every season together; never mix them. (#1028)
- **Basketball:** plain RAPM (`nba_rapm`, the `player_impact` RAPM and the factor split) fits at one ridge penalty per
  league in every season (`RAPM_PENALTY`: NBA 2,683, WNBA 1,931); RidgeCV's per-season pick made the RAPM scale jump
  between seasons, so values fit before are not comparable with these. (#1121)
- **CFB / NFL:** the ESPN processed pbp's `yds_penalty` is `Int64`, like the other yardages; it was a numeric
  `String` (a regex extract never cast). NFL `PIPELINE_VERSION` went to 9 (14 at release).
  Releases change at their next rebuild. (#1544)
- **CFB:** `cfb_playoff_seeds` without `season`, and `sim`-keyed standings, use the 2026 CFP rule and the current
  conference tiebreakers (the 2026 ACC policy among them); pass `season=2025` for the previous ones. (#1058)
- **CFB:** `CONFERENCE_TIEBREAKERS` values are season-scoped epoch lists (`{"from", "rungs", "pool"}`), not rung
  lists, mirroring cfbseedR 0.2.0. (#1058)
- **CFB:** `efficiency_ratings` / `cfb_ratings` run the `cfb_adjusted_epa` fit (spread-free WP band), so
  `adj_net` narrows and `CFB_CONSTANTS` are refit; `RatingsConfig.min/max_competitive_wp` are removed. (#1296)
- **CFB:** `load_cfb_pbp` returns `id` and `sequenceNumber` as Int64 for every season; 8 assets (2006-2016) publish
  them as integer strings, so a load mixing those seasons with others used to come back String. (#1606)
- **CFB:** adjusted EPA and `efficiency_ratings` leave score-margin garbage time out of the fit and own EPA (need
  `period`, `pos_score_diff_start`); `adj_net` widens and `CFB_CONSTANTS` are refit, so `load_cfb_ratings_weekly`
  snapshots built before this release do not fit them until the republish. (#1300)
- **ESPN:** `espn_<league>_player_injuries` takes a required `season` and requests
  `/seasons/{season}/athletes/{athlete_id}/injuries`; the unseasoned path answered 404 (a `NoDataError`).
  It returns one row per report ESPN currently lists and takes `limit` and `page`. (#1484)
- **ESPN:** `espn_<league>_teams_core` names its team URL column `$ref`, not `team_$ref`, adds
  `count` and `page_count`. (#1484)
- **ESPN:** an ESPN 400 saying a resource is "not supported" (probabilities for an NHL, soccer or
  unstarted game; all-time leaders outside the four pro leagues) raises `NoDataError`, not
  `ValueError`. The scoreboard `dates` docs no longer advertise ranges, which ESPN rejects. (#1224)
- **ESPN:** any ESPN HTTP 400 whose message names a "query param" as not supported raises `ValueError`, like any bad
  request; it was `NoDataError`. `espn_<league>_players_index(active=True)` in the 30 league prefixes that reject
  `active` is one case. (#1526, #1540)
- **ESPN:** removed `espn_<league>_player_injuries` for mls, ligamx, ucl, uel, nwsl, wc, wwc, college_baseball,
  college_softball and cfl (HTTP 500, or no CFL athletes, 2026-12-04/05); `espn_<league>_injuries` remains but on
  2026-12-05 returned no entries for the CFL and soccer, and HTTP 500 for college baseball and softball. (#1508)
- **Football:** `fixed_drive`, `series` and `series_success` are Int64 in the ESPN NFL and CFB processors, as
  nfl-data's published ESPN pbp and the `load_cfb_pbp` docs carry them (the shared port emitted Int32). (#1568)
- **MBB / NBA loaders:** ids are Int32 on every ESPN basketball release loader, so they join without a cast:
  `load_{mbb,nba}_game_rosters` `game_id` / `rosters` `athlete_id` (String before), the `*_crosswalk` `espn_*`
  ids and `player_core` `athlete_id` (Int64 before), and the `load_ncaa_mbb_*` `espn_*` ids (String). (#1044)
- **MBB / NBA:** `espn_mbb_pbp()` / `espn_nba_pbp()` return the release play-by-play frame (`load_<lg>_pbp`'s
  columns and dtypes, `athlete_name_*`, `score_source`); the old dict is `return_parsed=False`. (#1045)
- **MBB / WBB:** a custom `fetcher=` passed to the NCAA play-by-play drivers must accept
  `fetch_game_pbp(id, force=True)`, which the retry of an empty scrape now passes so it skips the page cache. (#1406)
- **MBB/WBB:** `ncaa_espn_team_crosswalk` returns `espn_team_id` as Int32, the dtype of the crosswalk and NCAA releases,
  and `return_as_pandas=True` keeps nullable Int32 ids as pandas `Int32` instead of float. (#1186)
- **MLB:** `mlb_expected_stats`, `mlb_expected_home_runs`, `mlb_stuff_plus`, `mlb_command_plus`, `x_era`,
  `siera_like`, `mlb_pitch_era`, `mlb_fielding_oaa` and `mlb_catcher_framing` score the regular season only by
  default (`season_type="regular"`), so the postseason and spring rows 0.2.0b1 scored drop out; a Statcast frame
  without `game_type` (a Savant pull cached before 0.2.0) raises `ValueError`: re-pull it. (#1621)
- **NBA / WNBA:** read-only raw-store mode with no store root now raises `RawStoreMissError` on every fetch instead
  of fetching live, and a read-only `compile_nba_season` with no captured leaguegamelog raises instead of a live
  discovery call. (#1406)
- **NBA player props:** `player_rates` returns `games` as Int64, as documented (it was UInt32 on
  non-empty input). Its docstring now says it drops zero- and negative-minute rows and how a traded
  player's `team_id` is chosen. (#1122)
- **NBA/WNBA/G League:** `enhanced_pbp_from_payload` orders rows within a clock tick by v3 `actionId`, not
  `actionNumber`; a sub typed between a trip's free throws moves just before the last one, flagged in the new
  `order_repair` column. Row order and `order_index` change in every season until republished. A few other
  rows go back to the position they were typed in (#1485, #1494, #1498, under Fixed). (#1473)
- **NBA:** `load_nba_team_crosswalk`, `load_nba_schedule_crosswalk` and `load_nba_player_crosswalk` return the NBA Stats
  bridge ids (`nba_team_id`, `nba_home_team_id` / `nba_away_team_id`, `nba_player_id`) as Int64, as NBA Stats ships them
  and the WNBA crosswalks already did; the zero-padded `nba_game_id` stays String. (#1186)
- **NBA:** `nba_draft_model` and `nba_rookie_projection` now project from the draft pick with fitted pick
  curves that tie the pick baseline, one row per drafted pick; combine data is no longer read, `draft_prob`
  is gone, and a non-NBA `league` raises. (#1322)
- **NFL:** ESPN `cpoe` is now in percentage points, `100 * (completion - cp)`, matching nflfastR and the Shield pbp. It
  was a 0-1 difference, so ESPN CPOE read 100x smaller than nflverse (2025 mean 0.28 vs 28.7). (#1261)
- **NFL:** the Shield pbp `series` and `series_success` are Int64, as the ESPN processors carry them since #1568
  (they were Int32); `load_nfl_model_pbp` casts the published seasons to Int64 at load (#1618). (#1569)
- **NHL:** `in_game_features` and `nhl_in_game_win_prob` need a `period` column (the overtime clock restarts each
  period) and raise `ValueError` without one; `in_game_features` adds `reg_sec_remaining` and `is_overtime`. (#1622)
- **PWHL/HockeyTech:** live `pwhl_pbp` and every `<league>_pbp` (AHL, OHL, WHL, QMJHL, ECHL and the other 14) return
  `x_coord` / `y_coord` in feet, as fastRhockey and `load_pwhl_pbp` do; they were the raw 600x300 canvas, which stays
  in `x_coord_original` / `y_coord_original`. Drop any manual `/3 - 100` conversion you applied. (#1049)
- **Release utilities:** `sportsdataverse_upload(..., overwrite=False)` raises when a data file already exists instead
  of retrying with `--clobber` and replacing it; the timestamp and package-function sidecars are still refreshed. A
  retry after any other failure clobbers only the files an earlier attempt already sent. (#1399)
- **WBB/WNBA:** `espn_wbb_pbp()` / `espn_wnba_pbp()` return the release play-by-play frame (`load_<lg>_pbp`'s
  columns, order and dtypes, `athlete_name_*`, `score_source`); the old dict is `return_parsed=False`. (#1048)
- **WBB/WNBA:** ids join without a cast: WNBA `game_rosters` / `officials` `game_id`, `rosters` / `player_core`
  `athlete_id` and WBB `game_rosters` `game_id` are Int32, as are the crosswalk `espn_*` ids; the WNBA
  crosswalk `wnba_*` team / player ids are Int64, as WNBA Stats ships them. (#1047)
- **WBB:** the `load_ncaa_wbb_pbp` / `_player_box` / `_team_box` / `_possessions` / `_shots` loaders cast their `espn_*`
  ids to Int32, as the `load_ncaa_mbb_*` ones do. (#1186)
- **Yahoo:** `yahoo_cfb_player_season_stats` raises `ValueError` before any request unless `qualified` is exactly
  `False`: Yahoo answers `qualified=true` with HTTP 400 whatever `sortStat`/`sortStatId` is sent. (#1516)
- **Yahoo:** `yahoo_cfb_scoreboard` raises `AssetFetchError` for a listing without `data.leagues` (a 204) or a chunk
  of 150 listed ids with no games back (only null or unrequested ids count as none), and warns per chunk when some
  are missing; it returned an empty frame. A listed week with no games still returns the 20 columns. (#1516)
- **Yahoo:** `yahoo_editorial_scoreboard`, `yahoo_editorial_boxscore` and `parse_yahoo_editorial` are gone. Yahoo's
  editorial feed has returned 404 since 2026-11-20; use `yahoo_scoreboard_game` and `yahoo_playbook_boxscore`. (#1250)

### Added

- **Basketball season stats:** a player's made-attempted text (`"83-111"`) is followed by numeric `freeThrowsMade` /
  `freeThrowsAttempted` rows (likewise FG, 3PT and the per-game averages), the names the team table uses. (#1201)
- **Basketball:** `*_team_season_rates` carries `lg_ft_pct`, the league's free-throw percentage in the
  season and split, and the rate rows carry `ftm`. (#1192)
- **Basketball:** `mbb_pregame_projections` / `nba_pregame_projections` rate every game of a season from the ratings
  as of its date with the pregame card's closed form (college with the season sim's preseason prior, 4 games men,
  3 women); `mbb_team_ratings` adds the prior-blended `adj_*_blend`, `rank_blend` and `prior_games`. (#1193)
- **Basketball:** `mbb_team_strength` / `wbb_team_strength` add `adj_off_rtg_ridge` / `adj_def_rtg_ridge` /
  `adj_net_rtg_ridge` (with `_rank` / `_pct` / `_n`): the NBA / WNBA possession ridge on the stats.ncaa.org
  possessions, beside the unchanged fixed-point `adj_*_rtg`, which SOS, SOV and bracketology keep. (#1127)
- **Basketball:** `nba_enhanced_pbp` / `enhanced_pbp_from_payload` (NBA, WNBA and G League v3 play-by-play) gain
  the shared play descriptors through `add_v3_descriptors`, plus the counters the v3 text carries (fouls, penalty,
  official, assister, timeouts left, jump-ball recoverer); steals and blocks link to their turnover and shot. (#1546)
- **Basketball:** `nba_epv.epv_level` now requires each game's date (`game_order`) (BB-D24). (#1120)
- **Basketball:** `nba_epv.epv_level` scales a booster's EPV by the season's points per possession before each
  game; the college boosters carry it, the NBA booster does not (BB-D24). (#1118)
- **Basketball:** `nba_lineup_count_rows` takes an optional `pbp` for the pro shot-zone counts (a rim
  attempt is a two under 4 feet) (BB-D32). (#1158)
- **Basketball:** `nba_player_play_styles` gives each player-season an offensive and a defensive play-style
  archetype (Synergy mix, shot profile, tracking; matchups, hustle); `nba_team_play_styles` a defensive
  one (BB-D20). (#1112)
- **Basketball:** `nba_player_war`, `wnba_player_war`, `mbb_player_war` and `wbb_player_war` give our own WAR and VORP
  from our BPM, RAPM and BOBAN (college: box BPM), team-anchored and centered so replacement level is 0, with `_rank`,
  `_pct` and `_n` (BB-D26). (#1114)
- **Basketball:** `nba_pregame_projections` adds BB-D25's in-game WP prior beside the team_strength projection:
  `wp_prior_home_prob`, `_exp_home_margin`, the game-model ratings and ranks, `_poss`, `_hfa` (points) and
  `_margin_sd`, the number the win-probability chart starts from; `rated_home_probs` returns its inputs. (#1217)
- **Basketball:** `nba_rated_priors` rates every NBA / WNBA game from the as-of team ratings; `home_prior`,
  `score_win_prob` and `game_page_tables` take it as `rated_home_prob`, the prior when there is no line
  (BB-D25). (#1116)
- **Basketball:** `nba_season_sim` and `wnba_season_sim` simulate the rest of a regular season as of a date on
  the BB-D19 possession ridge: projected W-L, division, seed, top-6, play-in, playoff and lottery odds (BB-D18). (#1080)
- **Basketball:** `nba_season_standings` / `wnba_season_standings` apply the leagues' tiebreakers, and
  `nba_draft_lottery_odds` / `wnba_draft_lottery_odds` give the exact draft-lottery tables (BB-D18). (#1080)
- **Basketball:** `nba_team_luck`, `wnba_team_luck`, `mbb_team_luck` and `wbb_team_luck` give Pythagorean expected wins
  against actual wins (`luck_wins`) and the close-game record (BB-D3's close games, within 5 in the last 5:00), with
  `_rank`, `_pct` and `_n` (BB-D22). (#1102)
- **Basketball:** `nba_team_season_rates`, `wnba_team_season_rates`, `mbb_team_season_rates` and
  `wbb_team_season_rates` give ORtg/DRtg/net, pace and the four factors for and against from
  possessions, split all/home/away/close/clutch, with `_rank`, `_pct` and `_n` (BB-D3). (#1073)
- **Basketball:** `nba_team_strength`, `wnba_team_strength`, `mbb_team_strength` and `wbb_team_strength`
  give adjusted O/D/net ratings (NBA/WNBA from a possession ridge; college from `mbb_ratings`/`wbb_ratings`),
  SOS and strength of victory beside pace and the four factors, with `_rank`, `_pct` and `_n` (BB-D19). (#1078)
- **Basketball:** `ncaa_espn_player_crosswalk(season, league)` maps the stats.ncaa.org player id to the ESPN athlete
  id for one season, from published releases, with `match_method`, `match_confidence` and `unmatched_reason`
  (BB-D37). (#1157)
- **Basketball:** `parse_ncaa_bb_game_pbp` (MBB and WBB) gains the ESPN release's descriptor columns, read
  from the LiveStats tokens and bigballR's event types, plus `is_one_and_one` and `foul_tech_class`; steals
  and blocks link to their turnover and shot. The frame grows from 44 to 96 columns (108 at release). (#1534)
- **Basketball:** `roster_tiers` puts a traded player on each team (on another conference's team, ranked in that
  conference) and `roster_tier_shape` gives the median roster league-wide and per conference. (#1303)
- **Basketball:** `season_prior` / `preseason_prior` build the prior; `adjust_efficiency` and
  `possession_ridge_ratings` take `prior=` to shrink toward it instead of toward average. (#1084)
- **Basketball:** `war_lo` / `war_hi` give a 90% interval for `war` from a 1000-replicate bootstrap that resamples each
  team-season's games, so a game's possessions and margin move together. (#1114)
- **Basketball:** `{lg}_player_war` adds `pts_pg` / `reb_pg` / `ast_pg` with `_rank` / `_pct` / `_n` (games, gated by
  the fitted `PLAYER_BOX_MIN_N`), and `player_war_league_averages` whose `n` is each ranked cohort. (#1197)
- **Basketball:** `{lg}_player_war` adds `war_tier` (Star top 5% to Fringe, among the players on for a tenth of the
  season's possessions per team), `team_ids` and in college `conference_id` / `war_tier_conf`. (#1303)
- **Basketball:** `{mbb,wbb,nba,wnba}_matchup_stints`: per game, each stretch with the same ten players on the
  floor, on the shared stint core, for all four leagues. A period's stints add up to its length; the
  `ncaa_*_matchup_stints` release loses the gaps between a stint's last action and the next's first. (#1549)
- **Basketball:** `{nba,wnba,mbb,wbb}_coach_seasons` and `_coach_careers` give head-coach seasons and
  careers joined to team results: W-L, points, ORtg/DRtg/net, pace and the four factors over the games
  each coach was on the bench for, with `_rank`, `_pct` and `_n` (BB-D8). (#1109)
- **Basketball:** `{nba,wnba,mbb,wbb}_game_flow` give n-0 runs, scoring droughts, kills (three straight stops) and
  double kills, lead changes, ties, time leading, largest lead and comeback, and game control (margin and WP averaged
  over the game clock) per team and game; `*_team_season_flow` adds `_rank`, `_pct` and `_n` (BB-D27). (#1107)
- **Basketball:** `{nba,wnba,mbb,wbb}_game_player_impact` give the game impact box (minutes, on-court
  possessions, +/- and ORtg/DRtg/net with `_n` per player and game), and `*_game_lineups_used` the
  five-man units of each game (BB-D6). (#1103)
- **Basketball:** `{nba,wnba,mbb,wbb}_game_stints` give every stint a player spent on the floor: period,
  clock in and out, points for and against and possessions. Each team's stint +/- sums to five times its
  final margin wherever the source lineup lists five players (BB-D32). (#1158)
- **Basketball:** `{nba,wnba,mbb,wbb}_game_units` give every 1- to 5-man set of teammates in a game, with
  ORtg/DRtg/net, the four factors and the rim / mid-range / three shares for and against, and
  `*_game_on_off` each player's in-game on and off splits (BB-D32). (#1158)
- **Basketball:** `{nba,wnba,mbb,wbb}_lineup_seasons` give each team's season 2-, 3- and 5-man units:
  minutes, possessions, ORtg/DRtg/net and the four factors (college adds rim/mid/3 shares and make
  rates), each rate with `_rank` / `_pct` / `_n`, rolled up from the game impact box (BB-D4). (#1108)
- **Basketball:** `{nba,wnba,mbb,wbb}_player_on_off` add the off side over the player's span with the
  team (`*_off_span`, `<rating>_diff_span`, `team_games_span`, `span_first_date` / `span_last_date`),
  so a traded or mid-season player's on/off covers his time with that team. (#1176)
- **Basketball:** `{nba,wnba,mbb,wbb}_player_on_off` give each player's team-season with him on and off the floor:
  minutes, possessions, points, ORtg/DRtg/net, the on-off differences and their ranks (BB-D5). (#1110)
- **Basketball:** `{nba,wnba,mbb,wbb}_player_wowy` split a team's season four ways for every pair of teammates
  (together, each alone, neither); on + off and the four splits add up to the team's season. (#1110)
- **Basketball:** `{nba,wnba,mbb,wbb}_situational_team_games` give the team situational splits one game at
  a time; a split's rows add up to the team's `*_situational_team` season row. (#1175)
- **Basketball:** `{nba,wnba,mbb,wbb}_situational_{team,player,lineup}` split possessions by clutch, period, half,
  garbage time, leading/tied/trailing, venue, top-N opponent, transition and (pros) second chance; within each
  family the splits add up to the `all` row (BB-D21). (#1111)
- **Basketball:** `{nba,wnba,mbb,wbb}_team_game_four_factors` price each team-game's four factors in points
  against the season's league-average offense; with `residual_pts` they add up exactly to `pts_vs_exp`,
  the points above a league-average offense on the same possessions. (#1192)
- **Basketball:** `{nba,wnba,mbb,wbb}_team_game_possessions` give the season team rates' possession
  counts per team, game and split (`poss`, `opp_poss`, `pts`, `opp_pts`, `seconds`); a split's rows add up
  to the team's season row. (#1175)
- **Basketball:** `{nba,wnba,mbb,wbb}_team_season_rates` and `_lineup_seasons` split `net_rtg` into four-factor points
  per 100 against the league average (`off_*_pts`, `def_*_pts` and their sums `efg_pts`, `tov_pts`, `orb_pts`,
  `ft_pts`), which add up to `net_rtg` exactly, plus `lg_rtg` (BB-D42). (#1287)
- **Basketball:** `{nba,wnba}_player_factor_rapm` split each player-season's plain RAPM into Dean Oliver's four factors,
  offense and defense (shooting, turnovers, rebounding, free throws) plus a bookkeeping remainder, with ranks and
  game-clustered SEs; the parts add up to `o_rapm` and `d_rapm` up to floating-point error (BB-D10). (#1117)
- **Basketball:** a private id map (`basketball.sources.idmap`) rewrites NBA / WNBA stats and cdn live ids
  and stats.ncaa.org game and team ids into ESPN ids and back, keeping unmatched ids as explicit rows;
  served by the Data API `/v1/{league}/idmap/{id}`. (#1064)
- **Basketball:** coach games are credited per game to the coach of record: stats.nba.com's staff and
  ESPN's per-coach records for the pros, the stats.ncaa.org coach cards (`ncaa_team_coaches`) for
  college, not KenPom. (#1109)
- **Basketball:** ESPN pbp adds team fouls, penalty, foul-to-give, intentional-foul, 2-for-1, transition and
  garbage-time columns (college foul classes inferred); stats.ncaa.org gets the foul columns and fills `in_penalty`;
  `v3_possession_context` adds the possession context to stats.nba.com v3 pbp. (#1570)
- **Basketball:** in the NBA and WNBA the source spread stays in `war_bpm` / `war_rapm` / `war_boban`. (#1114)
- **Basketball:** it matches 99.7-99.9% of 2023-24 and 2024-25 roster players in both leagues and agrees row for row
  with the `source == "ncaa"` rows of `load_{mbb,wbb}_player_aliases`. (#1157)
- **Basketball:** NBA 2024-25 five-man units over 200 possessions sit a median 1.5 net from
  stats.nba.com's lineups (points equal on most units); college counts equal the NCAA team box. (#1108)
- **Basketball:** on 2023-24 the team clutch net tracks stats.nba.com's at r 0.98, player clutch net at r 0.94
  (150+ possessions), second-chance points at r 0.998, and quarter points miss by 2.8 a team-quarter. (#1111)
- **Basketball:** per-game and per-75 basis columns for the leaderboards (BB-G8): `*_team_season_rates` adds
  `plus_minus`, `pts_pg` / `opp_pts_pg` / `plus_minus_pg` and `*_per75` twins, `*_lineup_seasons` the per-75 three,
  `*_team_season_flow` `kills_per75`; each with `_rank` / `_pct` / `_n`, ranked where its rating is. (#1173)
- **Basketball:** points are credited per scoring action and free throws to the lineup at the foul;
  the +/- equals stats.nba.com's box on 91% of 2025-26 NBA and 98.5% of 2026 WNBA player-games, the
  rest being on-court lineup errors in the source. (#1103)
- **Basketball:** the `espn_mbb_pbp`, `espn_wbb_pbp`, `espn_nba_pbp` and `espn_wnba_pbp` returns tables list and
  describe the descriptor flags, possession context and game-state columns those functions add, from `is_field_goal`
  to `is_garbage_time`; `add_ctg_shot_zones` lists and describes the stats.nba.com v3 descriptors and counters. (#1596)
- **Basketball:** the `load_nba_*` ESPN release loaders now link their hoopR-nba-data dataset page
  (schema, coverage and caveats) in the docstring and on the loaders page, as the MBB, WBB and WNBA
  loaders already do. (#1203)
- **Basketball:** the ESPN pbp (through `enrich_release_pbp`) and `parse_ncaa_bb_game_pbp` gain the possession context:
  start type, ATO, seconds into the possession, putback, and-one, free-throw trip id and kind, end-of-period heave and
  clutch; ESPN adds its `possession_number` and `offense_team_id`. (#1553)
- **Basketball:** the ESPN release pbp gains row-level descriptor flags read from the play text: event
  Booleans, shot family and modifiers, free-throw number/kind, foul class, standardized turnover type,
  violation/timeout types and challenge outcome; college blocks and steals link to their shot. (#1524)
- **Basketball:** the internal `sportsdataverse._common.league_context` holds the shared season-table
  helpers: ranks, `_conf_pct`/`_pos_pct` cohort percentiles, `_n`, and the football F1
  league-average rows. Cohort floors are 5 teams and 10 players. (#1072)
- **Basketball:** the luck exponent is fitted per league on held-out-checked seasons by `tools/fit_team_luck_pythag.py`
  (NBA 14.02, WNBA 10.64, MBB 8.07, WBB 6.80). (#1102)
- **Basketball:** the NBA / WNBA in-game WP boosters ship model cards (`<lg>_in_game_wp.card.json`) from
  `tools/models/nba_prediction/wp_model_cards.py`: holdout Brier and calibration by period, horn behavior. (#1116)
- **Basketball:** the replacement level (the least-used 15% of possessions) and points per win are fitted per league
  by `tools/fit_player_war.py` (NBA -1.98 per 100 and 31.56, WNBA -3.18 and 31.31, MBB -1.66, WBB -1.99). (#1114)
- **Basketball:** the ten players on the floor for each shot that matches its possession (NBA, WNBA) or its
  stats.ncaa.org play-by-play event (MBB, WBB 2026-27 on), with `matched` / `full_lineup` flags and a
  per-season coverage gate, in `sportsdataverse._common.shot_lineups` (BB-D36). (#1170)
- **Basketball:** WAR repairs the release's pro BPM team constant (five times too large) and ignores its `war`
  column, which double-counts possessions and adds up to more wins than the league played. (#1114)
- **CFB / NFL / NBA / WNBA / MBB / WBB / MLB / NHL:** `load_<league>_team_aliases()` (8 leagues) and
  `load_<league>_player_aliases()` (nfl, cfb, nba, wnba, mbb, wbb) map Fox, Yahoo, CBS, CFBD, 247Sports, On3,
  KenPom, Torvik, NCAA and league-stats team and player ids to ESPN ids, with seasons. (#1069)
- **CFB / NFL:** the ESPN processed pbp gains `success_yards` (50 / 70 / 100% of the distance by down),
  `explosive_yards` (10+ rush / 15+ pass), `fake_punt` and `fake_fg`. NFL `PIPELINE_VERSION` went to 11. (#1558)
- **CFB / NFL:** the ESPN processed pbp gains shared possession flags: `drive_start_transition` (nflverse's
  vocabulary), `short_field`, `after_timeout`, `secs_since_prev_snap`, `two_minute_drill`, `hurry_up` and
  `garbage_time` (Connelly's rule for CFB, a score / time rule for the NFL). NFL `PIPELINE_VERSION` went to 10. (#1551)
- **CFB alt sources:** the Yahoo adapter passes a participants frame read from the play text's id placeholders
  (tacklers, sackers, scorers, returners, jerseys, positions; ESPN ids stay null), so the Yahoo path fills the FG
  kicker, fumble recoverer and interceptor and no longer names the passer "TEAM". (#1409)
- **CFB box score:** the team row adds `rushing_attempts` / `rushing_yards`, the NCAA box totals with sacks and
  kneels included. They match ESPN on 100% / 80% of team-games. `rushes` / `rush_yards` stay designed rushes. (#1245)
- **CFB play frame:** `CFBPlayProcess.plays_frame` gains nflfastR's `fixed_drive`, `fixed_drive_result`, `series`,
  `series_success` and `series_result`, from the NFL processor's port, now shared as
  `football.fixed_drives.add_fixed_drives_series`. The `load_cfb_pbp` release gains them on its next reprocess. (#1547)
- **CFB play frame:** `CFBPlayProcess.plays_frame` gains nflfastR's `qb_epa`: EPA, except a completion the receiver
  fumbled away is re-spotted at the catch's gain and scored with the bundled EP model. The `load_cfb_pbp` release
  gains it on its next reprocess. (#1533)
- **CFB play frame:** `CFBPlayProcess.plays_frame` gains nflfastR's `two_point_attempt` / `two_point_pass` /
  `two_point_rush` (Boolean), one row per try, kicks returned for two excluded; EP and WPA are unchanged. The
  `load_cfb_pbp` release gains them on its next reprocess. (#1531)
- **CFB player havoc:** `cfb.cfb_player_havoc(seasons)` gives each defender's tackles for loss, sacks, pass
  breakups, interceptions and forced fumbles per game, with season `_rank` / `_pct` / `_n` (from 6 games).
  Counting stats from ESPN's box and play text, not a grade, and no PFF data. (#1242)
- **CFB:** `cfb_adjusted_breakdowns` adds opponent-adjusted team breakdowns on the plays `cfb_adjusted_epa` scores (EPA
  on all downs, success rate, early downs, standard downs, first half; offense and defense), each shrunk toward the
  league mean by n / (n + k) for display, with the raw value and play count alongside. (#1371)
- **CFB:** `cfb_adjusted_breakdowns` adds pass and rush breakdowns: success rate on pass plays (offense) and on rush
  plays (both sides) publish the adjusted value; EPA on pass plays (offense) and rush plays (both sides) publish the
  raw value shrunk toward the league mean, because the adjustment missed the pre-registered reliability rule. (#1374)
- **CFB:** `cfb_adjusted_breakdowns` adds the remaining published breakdowns, all as raw values shrunk toward the
  league mean: pass defense (EPA, success), passing-down and first-quarter offense, offensive explosive rate,
  third/fourth-down success and second-quarter EPA (both sides) and defensive isoPPP. (#1376)
- **CFB:** `cfb_adjusted_epa_ledger` lays out the season adjusted EPA game by game: raw net, the schedule term, each
  game's weight and contribution (they sum to `net_adj_epa`), and with `influence=True` a leave-one-game-out refit
  giving how far each game moved the team's season value. (#1335)
- **CFB:** `cfb_alt_scramble_labels.add_alt_scramble_labels` (opt-in) joins Fox / CBS scramble and dropback labels
  onto processed ESPN CFB plays (`qb_scramble_alt`, `qb_dropback_alt`, `alt_label_source`; null where unmatched).
  (#1587)
- **CFB:** `cfb_hierarchical_ratings` rates teams as of a slot with the hierarchical team-strength model, an EM ridge
  over completed games before the slot carried over season to season from 2014. (#1370)
- **CFB:** `cfb_playoff_seeds(season=...)` selects the 2026 CFP field (ACC / Big Ten / Big 12 / SEC champions,
  the best-ranked Group-of-6 team, champion or not, Notre Dame if top 12, at-large) or the 2024-2025 rule;
  `cfb_standings` and `cfb_simulations` pick it from a `season`-keyed input. (#1058)
- **CFB:** `cfb_predict_games(..., model="hierarchical", hierarchical=...)` serves its margins and win probabilities.
  It is opt-in; the default stays the closed form, totals stay closed-form, and it raises rather than fall back. (#1370)
- **CFB:** `cfb_ratings_compute_results()`, a `cfb_simulations` generator driven by fixed team ratings (`"points"`,
  `"adj_epa"` or `"raw_epa"`) with games-played buckets; the port of cfbseedR's `cfbseedR_ratings_compute_results()`,
  checked against its 2025 fixture. (#1325)
- **CFB:** `cfb_resume` adds `capped_margin_net` / `capped_margin_net_fbs`, least squares on margins capped at 28
  points with FCS opponents pooled or dropped; an extra view, game predictions stay on `adj_net`. (#1380)
- **CFB:** `cfb_resume` adds `win_quality` / `loss_quality` (the 12th-best team's chance of losing each win and of
  winning each loss, summed; they split `wins_above_bubble`) and `expected_wins` / `luck` (own-rating win odds). (#1380)
- **CFB:** `cfb_resume` adds reference-team schedule strength (`sos_<ref>_past` / `_remaining` / `_season` for the
  5th, 25th and 12th-best rated FBS team and an average team), record difficulty (`record_difficulty_<ref>`, an exact
  Poisson-binomial tail) and `wins_above_bubble`; `as_of_date` splits completed from remaining games for them. (#1375)
- **CFB:** `cfb_simulations(tiebreaker_data=...)` passes analytics ratings, CFP rankings and APR to every standings
  call, so the Big Ten / Big 12 / ACC / MAC analytics rungs no longer fall to a coin toss in simulation. (#1058)
- **CFB:** `cfb_special_teams_phase` rates each team's punts, kickoffs, punt returns and kick returns as EPA per
  opportunity, shrunk toward the league mean of the phase by n / (n + k), with a per-game value per phase and their
  sum; field goals are rated as makes over expected per attempt with a beta-binomial prior per kicker. (#1378)
- **CFB:** `CFBPlayProcess(resolve_missing=...)` is passed to `espn_cfb_play_participants`, so a caller serving
  requests can skip the up-to-50 per-athlete lookups for names the participants sidecar omits. (#1034)
- **CFB:** `CONFERENCE_TIEBREAKERS` gains the American, Conference USA, Mountain West and Sun Belt procedures, the
  ACC 2026 policy and the MAC's published three-step procedure (cfbseedR 0.2.0 parity), plus `teams`
  `conf_division` / `postseason_eligible` and `tiebreaker_data` `cfp_rankings` / `apr` inputs. (#1058)
- **CFB:** `CONFERENCE_TIEBREAKERS` registers the re-formed Pac-12's published 2026 procedure, with a separate
  `two_team` list used once a tie is cut to two; earlier Pac-12 seasons keep the generic cascade. (#1260)
- **CFB:** `dominance_ratings(plays)`: spread-neutral win probability over a team's plays, schedule-adjusted the way
  `adj_net` is (split-half reliability 0.75 over 2014-2023). (#1380)
- **CFB:** `kickoff_tb` / `punt_tb` follow the ESPN processor (2018 fair-catch rule; 53.2% of 2024 kickoffs vs
  ESPN's 53.7%); a wiped-out play is no touchback or scramble; breakup / spike / review stay null on the older
  grammar, while declined / offsetting fouls fall back to the text. (#1582)
- **CFB:** `lateral_play`, `lateral_player_name` and `lateral_player_id` on the ESPN play-by-play,
  naming the first player to take a lateral, as the NFL frame's `lateral_player_name` does. (#1257)
- **CFB:** `load_cfb_adjusted_breakdowns` loads the `cfb_adjusted_breakdowns` release (2004+): one row per team-season,
  with raw, adjusted, shrunk, plays and rank per side for each published breakdown (success rate and EPA by play type,
  down, half and quarter, explosive rate and EPA per successful play). (#1381)
- **CFB:** `load_cfb_model_pbp`, `load_cfb_drives` and `load_cfb_team_box` add `load_cfb_schedule`'s `season_type`
  and `season_type_id` (#1397)
- **CFB:** `load_cfb_pbp` / `load_cfb_player_box` add `load_cfb_schedule`'s `season_type` and `season_type_id` (pbp
  falls back to `seasonType`); `CFBPlayProcess` reads them from the summary header. Filter on `season_type` before
  `week <= N`: postseason weeks restart at 1, and early FCS playoff rounds are labeled "regular". (#1391)
- **CFB:** `load_cfb_players_crosswalk(seasons)` reads the per-season ESPN athlete <-> CBS / Fox / Yahoo player
  crosswalk (2016 on) that cfbfastR-cfb-data publishes on the `cfb_crosswalk` release. (#1521)
- **CFB:** `load_cfb_special_teams_phase` loads the `cfb_special_teams_phase` release (2014+): one row per team-season
  (FBS-vs-FBS games) with punt, kickoff, punt return and kick return EPA per opportunity, raw, shrunk and per game, the
  special-teams total and FG makes over expected. Kick returns are labeled noisier. (#1384)
- **CFB:** `load_cfb_team_adjustment_ledger` loads the `cfb_team_adjustment_ledger` release (2004+), the season
  adjusted EPA of `cfb_team_summaries` laid out game by game: one row per team-game, contributions summing to
  `net_adj_epa`. (#1349)
- **CFB:** `parse_cfb_ncaa_pbp` appends 17 play-text flags: `air_yards`, pass breakups, QB hurries, onside kicks,
  touchbacks, muffs and blocked kicks (with their players), declined / offsetting fouls, review and ruling, the
  timeout team, spikes, targeting and laterals. Breakups, spikes and reviews are null on the older grammar. The
  hurrier column now reads the older "QB hurry by", so `to_cfbfastr` gets 2013-2023 hurries. (#1581)
- **CFB:** `rating_intervals(plays)`: `adj_net` with an 80% interval from resampling the team's own games, a sampling
  range rather than a forecast range. (#1380)
- **CFB:** `to_cfbfastr` carries the NCAA parser's scramble, run / pass direction, pass depth, air yards and
  play-text flags (breakups, hurries, kick events, review, timeout team, spike, targeting, laterals). (#1582)
- **CFB:** `to_cfbfastr` emits `kickoff_fair_catch` / `kickoff_oob` / `kickoff_downed` and the punt three, by the ESPN
  kick rule; a run-out after a return or recovery is not the kick's. A downed flag is null when the text states no
  outcome (a bare 2022+ punt). A wiped-out play clears all six. (#1608)
- **CFB:** a pre-registered split-half reliability rule (2014-2023) decided which sides publish the adjusted value;
  first-half EPA publishes the raw value with the same shrinkage. Fitter:
  `tools/fit_cfb_adjusted_breakdowns.py`. (#1371)
- **CFB:** against the selection-day committee ranking (2014-2023) `wins_above_bubble` ties `wab` (Spearman +0.0003,
  95% CI -0.019 to +0.018); `wab` keeps its definition here and is deprecated, if at all, in a later release. (#1375)
- **CFB:** every game-level loader adds `is_postseason`: a postseason season type, or a game whose schedule notes name
  an FCS, D-II or D-III bracket round, which ESPN can label "regular" (blank notes in 2016-2018 read False) (#1397)
- **CFB:** every pbp actor slot gets `{role}_player_jersey` and `{role}_player_position` (text, then roster or box
  score; participant position, then roster), and a jersey + surname fill the ids the participants feed omits, such
  as fair catchers and onside kickers. (#1414)
- **CFB:** red zone, third/fourth-down EPA, quarters 3-4, offensive isoPPP and the defensive passing-down, Q1 and
  explosive splits are not published: their split-half reliability is below the pre-registered 0.40. (#1376)
- **CFB:** the CBS play-by-play source now names its players: the adapter builds a participants frame
  from CBS's typed subplays and its tackle, foul and fumble text, so passer, receiver, rusher, sacker,
  tacklers and the penalized player reach the pbp; ids stay null rather than carrying CBS's own. (#1407)
- **CFB:** the NCAA source passes the processor its own participants ("First Last", null ids): tacklers, sackers,
  hurriers, pass defender, forcer, penalized player. `ncaa_mfb_pbp_cfbfastr` keeps them plus holder, long snapper,
  `formation` and `out_of_bounds`; tackler sets match ESPN's on 89.3% of plays both credit. (#1413)
- **CFB:** the processed pbp gains `qb_spike`, `xp_blocked` and `xp_block_player_name` from the play text, and a
  declined or offsetting foul's `yds_penalty` is 0 unless the text enforces another foul (the old guard tested
  `penalty_detail` labels it never takes). (#1544)
- **CFB:** the processed pbp names ESPN's tacklers, penalized player, scorer and PAT actors in nflverse slots
  (`solo_tackle_1`, `assist_tackle_1/2`, `tackle_for_loss_1/2`, `penalty`, `td`, `two_point_*`, `xp_kicker`
  ...), matching ESPN's box score for 83.6% of 2025-26 defenders on solo tackles. Null before 2014. (#1410)
- **CFB:** the processed pbp names who hurried the throw: `qb_hurry_player_name` / `_jersey` / `_id` (and `...2`),
  the id matched on the defense by jersey + surname. The phrase is on 8.6% of 2026 FBS dropbacks and 21.8% of
  incompletions: a floor, not a pressure rate. (#1393)
- **CFB:** the processed pbp reads the play text for `shotgun`, `no_huddle`, `out_of_bounds`, the penalty from-spot,
  the interception spot, replay review, the FG/PAT holder and long snapper, and text fallbacks for the tacklers and
  the penalized player (`text_tackler_{1,2}_player_name`, `text_penalty_player_name`). (#1408)
- **CFB:** the shrinkage constants come from `tools/fit_cfb_special_teams_phase.py` (2014-2023 split-half and
  kicker tables, committed as test fixtures). (#1378)
- **CFB:** the text's holder and long snapper get `_player_id` / `_jersey` / `_position`, matched by jersey and
  surname on the kicking team; tackle slots match on the end-of-play defense, so a text-named return tackler gets an
  id and position. (#1426)
- **CFB:** where ESPN names no tackler, the tackle slots take their names from the play text (one name the
  solo tackler, two the assisting pair; the id stays null), adding names on 145 of 7,773 plays in a 2026 sample;
  the penalized name comes from `text_penalty_player_name`. (#1420)
- **CLI:** `sdv` is rebuilt on cyclopts and Rich (Python 3.11+): styled team and athlete cards, game and function
  tables, did-you-mean suggestions on a `find-team` miss, and `sdv --help` in about 0.3 s instead of 4 s. Commands,
  flags, `--json` output and exit codes are unchanged. (#1057)
- **Codegen:** loader schemas accept a naive `Datetime(time_unit=..., time_zone=None)` column type. (#1043)
- **College basketball:** `mbb_bracketology` (and `wbb_`) seeds the First Four, labels the bubble
  and gives auto-bids to the conference-tournament champions (BB-D17) (#1079)
- **College basketball:** `mbb_epv_player_games` / `_lineup_games` / `_team_games` (and the `wbb_epv_*` twins) roll
  EPV added up to each player's own actions and on-court +/-, each unit and each team-game (BB-D24). (#1118)
- **College basketball:** `mbb_epv_plays` / `wbb_epv_plays` give EPV and EPV added on every men's and women's
  college play-by-play event, from boosters fitted on 2022-24 and gated on 2025 and 2026; 2027 is the
  pre-registered confirmation of the men's as-of level, added after 2026 was seen (BB-D24). (#1118)
- **College basketball:** `mbb_play_styles` / `wbb_play_styles` extend the box archetypes with shot (assisted,
  dunk shares) and lineup-role features; KMeans centers fit on training seasons, frozen and applied as-of. (#1112)
- **College basketball:** `mbb_season_projections` / `wbb_season_projections` run a seeded Monte
  Carlo of the rest of a season: projected W-L, conference standings, title, auto-bid, at-large and
  bid %, and the seed distribution (BB-D17) (#1079)
- **College basketball:** `mbb_strength_of_schedule` (and `wbb_`) adds the NCAA RPI, a NET-style
  estimate and NET-ranked quads with `_rank` / `_pct` / `_n`, and takes an `as_of_date` (BB-D17) (#1079)
- **College basketball:** `mbb_team_strength` / `wbb_team_strength` seed the possession ridge from each team's
  previous season-end rating by default (`prior="last_season"`; `prior=None` keeps the old fit), cutting the
  as-of game-margin error by 0.25 (men's) and 0.34 (women's) points. (#1291)
- **College basketball:** `mbb_tournament_ineligible()` reads a bundled, source-cited list of programs barred from the
  NCAA tournament, 2010-2027 (reclassifying, APR, infractions and self-imposed bans); bracketology, the season sim and
  strength of schedule bar them by default (`ineligible=None`). (#1125)
- **College rim:** `mbb/wbb_game_units` and the college EPV tables carry a per-game `rim_source` (`chart` /
  `stand-in`); `mbb_lineup_seasons` documents the 2019-2021 shot-chart coverage. (#1602)
- **College season stats:** `helper_{mbb,wbb}_team_season_opponent_stats` sums each team's opponents' points, FG, 3PT
  and FT made / attempted from the team box, as `opponent` rows of `team_season_stats`. (#1201)
- **Docs:** `hockeytech`, `registry`, `schemas` and `validation` each get a generated page under
  `reference/subpackages/`, checked by the coverage, sources and returns gates; `validate_game` moves there from
  the package helpers page, and `hockeytech.enrich_pbp` gains a returns table. (#1416)
- **Docs:** `wexp` gets its generated page under `reference/subpackages/` and joins the coverage, sources and
  returns gates: every Example that needs a frame builds it from released data, and the 20 frame-returning functions
  have returns tables captured on NFL 2022-23 and CFB 2024. (#1423)
- **Docs:** two new tutorials: `21_plotting_with_sdvplot` (team logos and colors on nflverse EPA charts) and
  `22_espn_core_v2_players` (athlete lookup, stats, event log, `player_injuries`); tutorial 15 re-rendered. (#1518)
- **errors:** `V3PlacementWarning`, a `UserWarning` subclass a producer can turn into an error. (#1491)
- **ESPN Fantasy:** 16 `espn_fantasy_*` wrappers in `sportsdataverse.providers.espn_fantasy` read ESPN Fantasy's public
  data for every game (ffl/fba/flb/fhl/wfba): games, players, pro schedules, default scoring, news, and public
  leagues' teams, rosters, matchups, box scores, draft, transactions and player pool. No cookies. (#1347)
- **ESPN play-by-play:** `espn_{nba,wnba,mbb,wbb}_pbp`, `load_{nba,wnba,mbb,wbb,cfb,cfb_model}_pbp`, the
  `CFBPlayProcess` plays and the `espn_nhl_pbp` plays carry `play_id`, an Int64 copy of the ESPN play `id`
  right after it (loaders derive it per season; a release that ships one keeps it). NFL keeps nflverse's. (#1390)
- **ESPN snapshots:** `parse_probables_snapshot` reads a scoreboard's probable starters (NHL goalies, MLB
  pitchers, with ESPN's Expected / Confirmed), which `parse_scoreboard` drops; `pregame_state_as_of` keeps the
  `valid_from` / `valid_to` rows known at a decision time; `load_nhl_pregame_snapshots` reads them. (#1307)
- **ESPN:** `espn_<league>_news(team=<team_id>)` returns only that team's articles (checked on nba, nfl and eng.1);
  the `team_news` deprecation now names that argument. (#1520, #1540)
- **Football usage box:** `player_usage` and `position_group_usage` gain `rush_epa` / `target_epa` (the two halves of
  `epa`) and `epa_per_rush` / `epa_per_target`, CFB and NFL; `aggregate_usage_box` recomputes them, null for a
  season row with a game built before the split (and absent when no frame in the call carries it). (#1486)
- **Game splits:** `team_game_splits` and `player_game_splits` carry the `sc_*` columns, and the game story's
  `second_chance_points` reads `team_second_chance_box`'s `sc_pts`. (#1412)
- **Game story:** `nba_game_story` (NBA, WNBA, college), `cfb_game_story`, `nfl_game_story`: how the winner won it, as
  `summary`, ranked `edges` in points (basketball's four factors sum to the margin), `moment` (largest WP swing),
  `periods`, `runs`, `performers`; `tools/validate_game_story.py` scores the gates on a season. (#1360)
- **Game story:** `nhl_game_story`, `pwhl_game_story`, `mlb_game_story`, `soccer_game_story` (ESPN, any league):
  hockey (goals by situation and the shootout's goal, xG, goaltending), baseball (each staff's RE24 runs saved, home
  runs, RISP hits, the max-WPA plate appearance) and soccer (goals by kind, shots on target). (#1364)
- **Game story:** basketball edges add `second_chance_points`, counted from the plays (points after an offensive
  rebound on the same possession); 2024-25 NBA team totals 34,803 against NBA stats' 34,786. (#1392)
- **Golf:** `espn_golf_*` `league=` adds `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` and
  `womens-olympics-golf`; the TGL / WTGL team match-play shorts answer for those two only. (#1298)
- **Golf:** `sportsdataverse.golf` adds ESPN `espn_golf_*` wrappers for `league=` `pga`, `lpga`, `liv`, `eur` and
  `champions-tour` (31 endpoints, including a new `espn_golf_leaderboard`), parsed one row per player per event by
  `parse_golf_leaderboard`: position, to par, strokes, round scores, status, earnings. (#1284)
- **HTTP:** `SDV_PY_HTTP_MAX_WAIT` (whole seconds) overrides `download`'s 180 s total retry-wait budget, alongside
  `SDV_PY_HTTP_TIMEOUT` and `SDV_PY_HTTP_RETRIES`. (#1034)
- **HTTP:** with `SDV_PY_ESPN_PROXY=1`, a request both ESPN Site API hosts refuse (403) is tried once via ProxyBonanza,
  then Decodo, with credentials read from the environment; the proxy that answers is used first for 30 minutes.
  A caller's own `proxy=` and Core v2 are never proxied. (#1517)
- **Lacrosse:** `sportsdataverse.lacrosse` adds ESPN `espn_lacrosse_*` wrappers for `league=` `pll`,
  `mens-college-lacrosse` and `womens-college-lacrosse`: 35 endpoints, kept by a new `leagues.yaml` `endpoints:`
  allowlist to the ones ESPN serves data for (it has no lacrosse athletes, rosters or play-by-play). (#1278)
- **MBB / NBA:** `espn_{mbb,nba}_team_box`, `espn_{mbb,nba}_player_box` and `espn_{mbb,nba}_game_all`, hoopR's
  per-game names: the release box frames from one ESPN `summary` request, `game_all` with all three. (#1050)
- **MBB / WBB in-game WP:** a paired 2026 holdout gate against the replaced booster (game-clustered bootstrap)
  replaces the single-sample 2024 decile gate. (#1104)
- **MBB / WBB in-game WP:** model cards (`<lg>_in_game_wp.card.json`) from
  `tools/models/mbb_prediction/wp_model_cards.py`: 2026 holdout Brier and calibration by period, live and final,
  under the game-page and rated priors. (#1104)
- **MBB / WBB possessions:** `ncaa_possessions_canonical(possessions, pbp)` gives the NCAA possessions release the
  NBA release's names for the columns both can carry: ids and orientation, the order range and clock, start scores,
  the offense's box, the defense's rebounds and Boolean flags. (#1559)
- **MBB / WBB:** `mbb_schedule_crosswalk` / `wbb_schedule_crosswalk` take `bart=` and `bart_games=` Torvik snapshots, so
  a datacenter producer (barttorvik.com answers 403) builds without a Torvik request; a stale one raises. (#1065)
- **MBB / WBB:** `{mbb,wbb}_situational_team_games` carry `fga`, `fgm`, `fg3a`, `fg3m`, `fta`, `ftm`, `oreb`, `dreb`
  and `tov` on the `all` and `garbage` rows, summed from the `ncaa_{mbb,wbb}_pbp` events by the new
  `ncaa_team_game_counts`, so college shooting and four factors can leave garbage time out (GOP Q6). (#1190)
- **MBB / WBB:** a private stats.ncaa.org source adapter (`source="ncaa"`, `mbb.ncaa_pbp`) projects a published
  NCAA contest onto the ESPN summary the game page parses, with parity gates pinned on 16 real 2026-27 games;
  not selectable yet: minutes, free-throw order and two team boxes differ from ESPN's (`parity.HARD_GATES`). (#1169)
- **MBB / WBB:** the same pbp adds `foul_subtype`, `turnover_subtype` and `free_throws_awarded`, read from the
  vendor tokens in `event_description` (e.g. `personal`, `badpass`, `2freethrow`). (#1418)
- **MBB / WBB:** the stats.ncaa.org pbp (`parse_ncaa_bb_game_pbp`) adds the LiveStats flags `points_in_paint`,
  `from_turnover`, `second_chance`, `fast_break` and `in_penalty` (Int8, the NBA / WNBA CDN names; `in_penalty`
  is always null, as stats.ncaa.org has no such token), null on pre-LiveStats pages. (#1418)
- **MBB / WBB:** the stats.ncaa.org pbp adds `foul_descriptor`, the LiveStats qualifiers after the foul type
  (`shooting`, `oneandone`, `looseball`, `flagrant1`, `classa`, ...), lower-case and `;`-joined. (#1425)
- **MBB/WBB:** `mbb_/wbb_tournament_run_teams` and `_players` sum the ESPN game boxes per run; the player rows
  carry each per-game line against the regular season without the conference tournament (BB-D43). (#1313)
- **MBB/WBB:** `mbb_/wbb_tournament_run_teams` carry the run's `tournament_name` and `tournament_kind` (as on
  `mbb_/wbb_tournament_runs`), so a run table is read without a join to the games (BB-D43). (#1341)
- **MBB/WBB:** `mbb_team_season_rates` / `wbb_team_season_rates` take `pbp_counts=True`: four factors from each
  possession's own box, as the NBA's, so `clutch` has them; against the team box (2026) the same eFG% and TOV%, ORB%
  about 0.005 higher, FT rate 0.003 lower. A pbp matching no possession raises. (#1577)
- **MBB/WBB:** `mbb_tournament_runs` / `wbb_tournament_runs` key every tournament game (the NCAA tournament from the
  First Four, the conference tournaments, the NIT / WNIT, CBI, Crown, WBIT ...) to each side's run, with the tournament
  name and kind, the round, the run's record after each game and champion / eliminated / alive (BB-D43). (#1313)
- **MBB/WBB:** `ncaa_espn_schools(league=)` and `ncaa_espn_school_seasons(league=)`, exported from `sportsdataverse.mbb`
  and `sportsdataverse.wbb`, read the static NCAA school and school-season tables of the `{mbb,wbb}_crosswalk` releases.
  (#1188)
- **MBB/WBB:** `parse_ncaa_bb_game_pbp(..., order_repairs=True)` adds a running score rebuilt along the published
  order (`home_running_score`, `away_running_score`, `score_source`); where it reproduces the line score it removes
  the page's score dips, else it carries the posted score. Posted `home_score` / `away_score` stay. (#1620)
- **MBB/WBB:** `parse_ncaa_bb_game_pbp(..., order_repairs=True)` sorts a scoreless row on the last posted score,
  moves an offensive rebound that sorted ahead of its own missed last free throw to just after it (`order_repair`)
  and numbers rows in `game_play_number`. Off by default until released seasons are rebuilt. (#1471)
- **MBB:** `mbb_team_crosswalk()` adds `ncaa_team`, `espn_pbp_name`, `warren_nolan_team`, `team_247`, `sref_slug`
  and `sref_team` from the bundled `mbb/data/mbb_team_names.csv` (hoopR's `mbb_team_names`), joined on
  `espn_team_id`; the same for every season, null where unknown. (#1051)
- **MLB / college baseball:** `espn_mlb_team_box()`, `espn_mlb_player_box()`, their college twins and the
  `helper_espn_mlb_*_box()` payload helpers return baseballr's parsed ESPN box scores, parity-tested
  against baseballr on real games. (#1439)
- **MLB:** `load_mlb_chadwick_register()` loads the Chadwick Baseball Bureau person register (MLBAM, Retrosheet,
  Baseball-Reference, FanGraphs, NPB and Wikidata ids); `key_mlbam` is Int64 and joins `load_mlb_pbp` ids. (#1337)
- **MLB:** `load_mlb_expected_stats`, `_expected_hr`, `_oaa`, `_catcher_framing`, `_xera`, `_stuff_plus` and
  `_command_plus` take a keyword-only `season_type="regular"` or `"postseason"`, which reads the
  `{stem}_postseason_{season}` assets; an unpublished season is skipped with a warning. (#1621)
- **MLB:** `load_mlb_leverage_index` reads the `mlb_game_state` leverage index, one row per win-expectancy state
  bucket (the `load_mlb_we_table` key) for 2020 on. The 2020-2026 `mlb_game_state` tables were rebuilt so every
  extra half-inning opens with the automatic runner on 2nd. (#1354)
- **MLB:** `load_mlb_oaa_direction` (baseballr parity) reads OAA split into `in` / `back` / `lateral`, with the same
  `season_type` keyword. Codegen: a `releases.yaml` loader may declare `season_types: {name: url}`. (#1621)
- **MLB:** `mlb_base_out_transitions` counts base-out transitions between plate appearances (optionally keyed by outcome
  with `by_event=True`), and `mlb_markov_run_expectancy` solves them as an absorbing Markov chain into an RE24 matrix
  shaped like `mlb_run_expectancy_matrix`. (#1277)
- **MLB:** `mlb_expected_stats`, `mlb_expected_home_runs`, `mlb_stuff_plus`, `mlb_command_plus`, `x_era`, `siera_like`,
  `mlb_pitch_era`, `mlb_fielding_oaa` and `mlb_catcher_framing` take `season_type="regular"` (default) or
  `"postseason"`, scored against the regular-season fit. `mlb_batter_projection` stays regular season only. (#1621)
- **MLB:** `mlb_hitting_constants` adds `filter_season_type()`, `season_type_game_types()`,
  `season_type_fit_frame()` and `MLB_SEASON_TYPE_GAME_TYPES`; null or thin `game_type` input warns;
  a frame without `game_type` raises `ValueError`. (#1621)
- **Models:** `tools/models/model_ledger.json` (schema 1.1) gives every row `baseline`, `primary_metric`,
  `adoption_margin`, `status` and `lifecycle_note`, filled from committed evidence, and adds the NBA / WNBA season sim.
  New `tools/models/lifecycle/` checks: retire rule, season-sim win-total coverage, coefficient sign stability. (#1306)
- **Models:** a college (men's and women's) location shot-make model was gated against `mbb_shot_quality_model`
  and did not ship: a small gain (0.5% to 1.3% log loss), and calibration failures (men's slope 0.80 on 2025,
  1.21 on the 2026 holdout; women's 0.88 on 2024). The fitter and reports are in `tools/models/mbb_shot_value/`. (#1317)
- **Multi-season RAPM:** `nba_multiseason_rapm` pools several seasons into one ridge fit at the league penalty. Against
  an external 8-season RAPM (2019-20 to 2026-27) all 1,224 players match, Spearman 0.967 at 10,000+ possessions (0.911
  over all) and spread 0.90 of the external fit's. (#1241)
- **NBA / WNBA / MBB / WBB:** `espn_<lg>_pbp` labels each play's players by role (`{role}_player_id` / `_name` for the
  shooter, assister, blocker, stealer, turnover, fouler, rebounder, sub in / out and jump-ball winner / loser /
  recoverer) and adds `shot_distance` in feet, from the text's `N-foot` or else the shot coordinates. (#1421)
- **NBA / WNBA / MBB / WBB:** `game_excitement` / `season_game_excitement` (`nba_game_page`) add football's
  game excitement index with lead changes, biggest swing and season `gei_rank` / `gei_pct`; `GEI_SCALE`
  is refit per league (mean plays per game, `tools/fit_basketball_gei_scale.py`). (#1074)
- **NBA / WNBA / MBB / WBB:** `nba_game_lines.game_lines` (BB-D33) joins the odds store to ESPN games: opening and
  closing spread, total and moneylines, the no-vig market win probability, and the result against both. (#1163)
- **NBA / WNBA / MBB / WBB:** `season_game_excitement` adds each completed game's comeback low: `winner_team_id`,
  `winner_low_wp` (the winner's lowest WP after any play, 0-1) and that play's `winner_low_period` /
  `winner_low_clock`, from the WP series the index sums (GOP Q41). (#1190)
- **NBA / WNBA / MBB / WBB:** `shot_cells` / `shot_xfg` port BB-D9's per-shot expectation, as of the game date. (#1161)
- **NBA / WNBA / MBB / WBB:** `sportsdataverse.basketball.sources` (private, experimental) adds the
  ESPN-summary contract every basketball source adapter must satisfy and the per-league dispatch that
  runs it through `game_page_frames`; only ESPN is registered. (#1063)
- **NBA / WNBA / MBB / WBB:** `team_game_expected` (BB-D40) adds up the shot-quality model's expected points over the
  ESPN plays by situation (second chance, off turnover, fast break, paint) and zone, with xTS% and expected ratings;
  `game_page_frames(..., shot_cells=)` serves it live. (#1161)
- **NBA / WNBA / MBB / WBB:** `team_game_splits` / `player_game_splits` (BB-D31) count possessions from
  the ESPN plays and split them (transition, half-court, second chance, live / dead turnovers, shot zones,
  assisted share); `game_page_frames` serves both, live too. (#1156)
- **NBA / WNBA / MBB / WBB:** `{lg}_game_stints` carry the player's own `points`, `fgm` / `fga`, `fg3m` / `fg3a`,
  `ftm` / `fta`, `oreb` / `dreb` / `reb`, `ast`, `stl`, `blk`, `tov` and `pf` per stint, and the stint rows an
  `is_garbage_time` flag (GOP Q30). (#1202)
- **NBA / WNBA / MBB / WBB:** new `{nba,wnba,mbb,wbb}_game_player_box_splits`: each player's box from the pbp per game,
  per period (with `on_floor_at_end`) and with garbage time split out, on the situational splits' flag (GOP Q7, Q26).
  The new `nba_box_events` / `ncaa_box_events` give the counts per action. (#1202)
- **NBA / WNBA / MBB:** `nba_game_lines.player_props` gives the closing player lines with ESPN athlete ids, and
  `wp_variants` a naive (0.5 prior) and a market-prior per-play home WP from `score_win_prob` (all four). (#1163)
- **NBA / WNBA lineup seasons:** `nba_lineup_seasons` and `wnba_lineup_seasons` gain the 48 shot-zone columns of the
  college tables (`rim_rate`, `mid_rate`, `fg3_rate`, the `_pct` twins and `opp_` sides, with `_rank` / `_pct` / `_n`);
  the rim is a two from under 4 feet. The builder had never passed the pbp to its counts. (#1512)
- **NBA / WNBA neutral sites:** `nba_neutral_site_games()` reads a bundled, sourced list of games abroad and NBA
  Cup knockout games in Las Vegas; with a 2020-bubble date rule it marks the neutral games ESPN's flag misses. (#1136)
- **NBA / WNBA pbp:** `nba_pbp_possession_flags` gives each play-by-play row its possession's offense and defense
  team ids, `is_transition` and `is_garbage_time` from the `{nba,wnba}_stats_possessions` release (joined on the
  possession's order range), which the NCAA pbp already carries per row. (#1542)
- **NBA / WNBA possessions:** `nba_possessions_canonical(possessions, pbp)` adds the NCAA view's remaining columns
  (team ids and `is_home_offense`, start scores, `duration_seconds`, `is_assisted`, off/def player ids), so the
  four leagues share one possession schema. (#1560)
- **NBA / WNBA team ratings:** team-season rates, team strength, the season sim, rated priors and game flow drop
  the home term for those games, which count as neither home nor away. (#1136)
- **NBA / WNBA:** `add_possession_flags` appends `seconds_to_first_shot`, `is_transition` and
  `is_garbage_time` to the `*_stats_possessions` frame, changing nothing else: the college (bigballR)
  garbage-time rule, and a live start with the first shot within 10 seconds (BB-D7) (#1101)
- **NBA / WNBA:** `add_two_for_one_flags(rules="strict_window")` flags a fixed variant for comparison with
  other tables: change clock 34-40 s, went on a first shot within 7 s, 4th quarter within 10 points (#1387)
- **NBA / WNBA:** `add_two_for_one_flags` marks the end-of-period 2-for-1 choice (went / held / other) and
  its rest-of-period outcome on the possessions table; `two_for_one_summary` gives go rates and the
  clock-matched net with a game-level bootstrap interval (BB-D44) (#1346)
- **NBA / WNBA:** `game_sites.csv` (`nba_rest_travel.game_sites()`) adds `elevation_m` and `elev_source` for every
  arena, neutral site and 2020 bubble: USGS 3DEP EPQS in the US, hand-entered for Toronto and abroad. (#1467)
- **NBA / WNBA:** `nba_player_stats_advanced_context` replaces `player_stats_advanced`'s API ranks of 13 rated
  measures (net rating, TS%, usage, PIE, ...) with ranks among players over 1,600 possessions (WNBA 800), plus
  `<m>_pct`. (#1204)
- **NBA / WNBA:** `nba_team_ratings` / `wnba_team_ratings` add `<m>_rank`, `<m>_pct` and `<m>_n` for
  the seven ratings (BB-D2). The lowest DRtg ranks 1. Ranks are null under five qualified teams and for
  the All-Star teams. `_n` counts possessions (ratings) or games (pace). (#1072)
- **NBA / WNBA:** a game served from the cdn.nba.com / cdn.wnba.com live feed (`source="live"`) keeps the fouled
  player, referee, shot distance and area, possession team and the Int8 `points_in_paint`, `from_turnover`,
  `second_chance`, `fast_break` and `in_penalty` flags as columns; plain ESPN games are unchanged. (#1417)
- **NBA / WNBA:** a private cdn.nba.com / cdn.wnba.com live adapter maps liveData onto the ESPN summary the
  game page parses, registered as `source="live"` in the basketball dispatch but not selectable until the
  BB-D15 parity gates pass; its measured gaps against ESPN are in `KNOWN_LOSSY`. (#1067)
- **NBA / WNBA:** a private ESPN-vs-alternate parity harness (`basketball.sources.parity`) scores period and
  final scores, team box, player minutes and points, play counts, free-throw order, shot locations and win
  probability on 27 captured games against gates pinned from them; the live adapter passes every one. (#1070)
- **NBA / WNBA:** nba.com "Inside the Game" wrappers: `nba_stats_` shotqualityleaders, gravityleaders, leverageleaders,
  zonedefenseteamleaders, handlescore and dunkscoreleaders (2025-26 on; dunks 2024-25), and `wnba_stats_`
  shotqualityleaders and gravityleaders (2025 on); the stats parser reads their flat row-list bodies. (#1598)
- **NBA Cup:** `nba_cup_standings` ranks the groups with the official tiebreakers and wild card; `nba_cup_sim`
  gives the odds to advance and win. `nba_season_sim` plays the TBD Cup slots against simulated real opponents,
  falling back to a league-average one when the Cup schedule cannot be read. (#1099)
- **NBA pbp:** `nba_pbp_canonical` adds `is_paint` (a two in the lane) and `nba_pbp_possession_flags` adds the NCAA's
  event-level `is_second_chance` / `is_from_turnover`. The pbp needs `shot_value`, `x_legacy`, `y_legacy`, `sub_type`
  and `location`, and the possessions `period` and `tov`, which every release frame carries. (#1548)
- **NBA pbp:** `nba_pbp_canonical` adds the on-floor ten in both orientations under the NCAA names when the pbp has the
  release's off/def slots: `off_player_n_id` / `def_player_n_id` and `home_n_player_id` / `away_n_player_id`. (#1555)
- **NBA pbp:** `nba_pbp_canonical` gives the stats.nba.com pbp release the NCAA pbp's canonical columns: Int64 running
  score, home/away ids, free-throw counts, foul/turnover/timeout classes under the NCAA names, challenge outcome and
  the assister's id, without changing a release column. (#1527)
- **NBA season compile:** `compile_nba_season(..., league_id=)` takes the stats `LeagueID` (`"00"` NBA, the
  default; `"10"` WNBA; `"20"` G League) and sends it to game discovery and to every per-game fetch. For the
  WNBA the season is the calendar year and discovery reads `wnba_stats_leaguegamelog`. (#1090)
- **NBA/WNBA/G League:** the on-court lineup frames (`LINEUPS_SCHEMA`, the `{nba,wnba}_stats_game_lineups` releases)
  carry the pbp's `order_index`, the row key: `action_number` repeats on paired events (block + miss, steal +
  turnover), so a join on it multiplied those rows. (#1623)
- **NBA/WNBA/MBB/WBB:** `espn_<lg>_pbp(..., order_repairs=True)` moves an and-one basket ahead of its own free throw
  (R1) and a putback rebound ahead of its basket (R2) inside one clock tick, in games whose score is rebuilt, adding
  `order_index`, `order_repair` and `order_source`. Off by default. (#1482)
- **NBA/WNBA/MBB/WBB:** `repair_espn_pbp_order` applies R1 / R2 to a frame and re-sums a rebuilt score in the new
  order. (#1482)
- **NBA/WNBA/MBB/WBB:** `{nba,wnba,mbb,wbb}_official_seasons` give each official's season: games, both teams' fouls
  and free-throw attempts per game, pace, home win % and home-minus-away fouls (neutral sites left out), each with
  `_n`, from the ESPN officials, team box and schedule releases. (#1162)
- **NBA/WNBA/MBB/WBB:** `{nba,wnba,mbb,wbb}_player_season_box_rates` give points, rebounds and assists per 36 minutes
  ranked with `_n` / `_rank` / `_pct`; `{nba,wnba,mbb,wbb}_player_game_expected_box` give each player-game a per-minute
  and a usage-adjusted expectation from his season without that game, ESPN-keyed. (#1191)
- **NBA/WNBA/MBB/WBB:** `{nba,wnba,mbb,wbb}_player_shot_zones` and `_team_shot_zones` give each season's shot profile
  by zone (rim, mid, corner 3, above the break): attempts, makes, FG%, share of attempts and assisted share, for each
  player and each team and its opponents, with `_n` / `_rank` / `_pct`. (#1159)
- **NBA/WNBA/MBB/WBB:** the usage-adjusted points cut the per-minute MAE by 20-25% on held-out seasons in every league;
  rebounds by about 1%, assists not at all. Fitted by `tools/fit_player_box_expected.py`. (#1191)
- **NBA/WNBA/MBB/WBB:** the zone ranks need a split-half sample gate fitted by `tools/fit_shot_zone_gates.py`; a
  three-point make rate never reaches it within a season, so it is not ranked. (#1159)
- **NBA/WNBA:** `_playoff_series_teams` / `_playoff_series_players` sum the ESPN game boxes per series, and the player
  rows carry each per-game line against the player's regular season (`<stat>_pg_diff`, BB-D43). (#1305)
- **NBA/WNBA:** `espn_<lg>_pbp(..., v3_placement=True)` (and `helper_<lg>_play_by_play`) orders a rebuilt-score
  game inside each clock tick by the stats.nba.com / stats.wnba.com v3 event order (2013 on, at least 95% of rows
  aligned; else the R1 / R2 repairs). Off by default. (#1491)
- **NBA/WNBA:** `load_{nba,wnba}_stats_metric_curves` and `load_{nba,wnba}_stats_rolling_windows` read the published
  shot-distance curves and rolling-window shooting form (NBA 1996-97 on, WNBA 1997 on; `entity_id` / `team_id` Int64),
  and `load_nba_depth_charts` reads the daily ESPN NBA depth-chart snapshots (2026-27 on). (#1188)
- **NBA/WNBA:** `nba_player_impact_context` (`league_id="00"` / `"10"`) appends `<m>_n`, `<m>_rank` and `<m>_pct` to a
  `player_impact` table for its 13 metrics. The ranks use the on/off half-signal gates of the same side.
  `nba_player_impact_league_averages` adds the league-average rows. (#1137)
- **NBA/WNBA:** `nba_player_impact_context` also ranks `boban_filtered_skill` and `boban_projected_rating` (higher is
  better) and `boban_projected_sd` (ascending: 1 is the most certain projection). All three use the net on-court gate on
  `off_poss + def_poss`. (#1149)
- **NBA/WNBA:** `nba_playoff_series` / `wnba_playoff_series` key every postseason game to its series (one pair of teams
  per postseason; play-in games are not a series), with the round, the game number, the series score after each game
  and the winner once decided (BB-D43). (#1305)
- **NBA/WNBA:** `nba_team_game_possessions` / `wnba_team_game_possessions` return a `season_type` column on every call
  and take a list of season types (`["regular-season", "playoffs"]`), reading the releases once. (#1323)
- **NBA/WNBA:** `place_espn_by_v3` applies that placement to any ESPN frame given v3 rows and the schedule
  crosswalk, and re-sums a rebuilt score in the new order. (#1491)
- **NBA/WNBA:** `train_spm(..., weight="min", alpha=SPM_ALPHA_WEIGHTED)` is an opt-in minute-weighted SPM (prior scale
  `ADJ_RAPM_PRIOR_SCALE_WEIGHTED` 1.5). Unshipped: it fails the NBA `r_rapm_adj_min` floor. The default stays the
  published equal-weight fit (`SPM_ALPHA` 100, prior scale 2), so rebuilds reproduce the release. (#1309, #1331)
- **NBA/WNBA:** a missing v3 release or crosswalk row warns `V3PlacementWarning` and falls back to R1 / R2; a
  failed v3 or crosswalk fetch raises `AssetFetchError`. (#1491)
- **NBA/WNBA:** v3 placement adds `order_index`, `order_repair` and `order_source` (plus `v3_game_id` and
  `v3_action_number`) after `score_source`. A game that keeps ESPN's posted scores stays in array order. (#1491)
- **NBA:** `add_shot_make_prob` gives each field goal's make chance from the play-by-play alone (location, value,
  type), from a booster (`load_shot_make_model`) gated walk-forward in `tools/models/nba_shot_value/`: log loss
  3.0% to 4.0% under the zone table on every season since 2018-19, nearly all at the rim. (#1311)
- **NBA:** `add_shot_zones` gains `corner_min_abs_x` (default unchanged). (#1159)
- **NBA:** `career_rapm_target` fits an age-adjusted, time-weighted career RAPM, the target of box prior v2
  (`box_prior_features`, `train_box_prior`, `apply_box_prior`): padded league-relative box rates plus age,
  height, position and lineup context, walk-forward and cross-fitted in five player folds (BB-D38). (#1165)
- **NBA:** `load_nba_stats_injury_report(seasons)` reads the official injury report from the `nba_stats_injury_report`
  release (2018-19 on): every published version, one row per listing, with `game_id`, `team_id` and `person_id`
  joined and `match_method` saying how each player was matched. (#1043)
- **NBA:** `nba_current_impact_context` ranks `current_impact`'s three ratings within each `as_of` date, among the
  players who have played that season (`<m>_n` >= 1), with `<m>_n` / `<m>_rank` / `<m>_pct`. (#1204)
- **NBA:** `nba_current_impact` adds `o_prior_weight` / `d_prior_weight` / `prior_weight` (0-1): each side's
  posterior over no-update variance, the prior's weight in the estimate when no shock falls between games. (#1196)
- **NBA:** `nba_current_impact` rates each player's expected impact as of a date from the games before it:
  the box prior v2 on the 365 days of box lines before the date (`current_impact_prior`) plus a joint
  Kalman-filtered deviation, with entry, new-season and team-change shocks and daily drift (BB-D39). (#1168)
- **NBA:** `nba_draft_model(..., pre_draft_features=True)` and `nba_rookie_projection` attach each pick's college
  BPM / RAPM / seasons and EuroLeague-EuroCup production as information-only columns. (#1322)
- **NBA:** `nba_epv_player_games`, `nba_epv_lineup_games` and `nba_epv_team_games` roll EPV added up to
  each player's own actions and on-court +/-, each five-man unit and each team-game (BB-D24). (#1113)
- **NBA:** `nba_epv_plays` gives expected possession value (EPV) before and after every play-by-play
  event and the EPV added, basketball's EPA, from a booster fitted on 2022-24 and gated on the 2025
  holdout and 2026 confirmation seasons (BB-D24). (#1113)
- **NBA:** `nba_game_report(pregame=True)` reads the pregame report (starters, injuries, players to watch, team
  matchup and leaders, keys to the game), served only before tip-off. (#1604)
- **NBA:** `nba_game_report` reads an NBA.com Inside the Game blueprint report (2026-27 on, preseason included):
  every shot with its closest defender, contest attributes and expected FG%, the gravity / leverage / defensive
  spotlights, defining moments and top sets. A game without a report returns empty frames. (#1604)
- **NBA:** `nba_game_reports` stacks many games or a season, `nba_game_report_game_ids` lists a season's games
  from stats.nba.com's schedule, and `parse_nba_game_report` parses a saved page. (#1604)
- **NBA:** `nba_injury_report()` fetches and parses the league's official pre-game injury report PDFs
  (2018-12-17 onward), with `parse_nba_injury_report()`, `nba_injury_report_slots()` and
  `nba_injury_report_url()`; needs the new `[pdf]` extra (pdfplumber). (#1024)
- **NBA:** `nba_player_props` adds a last-10 line per stat (`stat_<stat>_recent_exp`) and `recent_weight`, and
  `prop_distribution` / `prob_over` price the recent-window mixture (`recent_value=`, `recent_weight=`); on held-out
  2018-19 it improves points CRPS by 0.035 (z 8.3). WNBA and G-League are unchanged. (#1316)
- **NBA:** `nba_player_props` projects steals, blocks, turnovers, field goals and free throws made
  (`stat_stl_exp` ... `stat_ftm_exp`), and `prop_distribution` / `prob_over` price them in the NBA. (#1308)
- **NBA:** `nba_possessions_canonical` adds `first_shot_type`, the offense's first field-goal attempt in the classes the
  current NCAA release uses (an alley-oop is a `Dunk`, a tip-in a `Layup`), so the NBA, WNBA and NCAA possession views
  share it. On NBA 2026 it is null exactly where the release's `seconds_to_first_shot` is, but on 1 possession. (#1572)
- **NBA:** `nba_reml_rapm` shrinks RAPM toward that prior at the fixed league penalty (3,728) by default;
  on held-out games it beats `nba_adj_rapm` by 1.64 bp of MSE in all 29 seasons 1998-2026. (#1165)
- **NBA:** `penalty="reml"` chooses offense and defense penalties per season by REML instead; it scores
  0.91 bp worse than the fixed default (27 of 29 seasons), see `tools/fit_box_prior_v2.py`. (#1165)
- **NBA:** on 28-day forward error over 2014-2026 it beats the season-to-date `nba_reml_rapm` by 5.53 bp of
  MSE (season-cluster bootstrap SE 0.35) in all 13 seasons, and its strongest tuned variant by 1.91 bp (SE
  0.20); the SDs are fitted on 2007-2013 by `tools/fit_current_impact.py`. (#1168)
- **NCAA MBB/WBB:** capture stores the `team_stats` and `officials` tabs, re-fetching officials posted late, and
  parse emits `linescore` (every bundle), `team_stats` and `officials`; `discover --scoreboard` is the
  nightly discovery mode. (#1066)
- **NCAA pbp:** `ncaa_pbp_canonical` gives the stats.ncaa.org pbp release the NBA pbp's canonical
  columns: order, Int64 ESPN offense/defense ids, off/def player slots and the event Booleans,
  without changing a release column. (#1514)
- **NCAA pbp:** `ncaa_pbp_shot_locations` pairs each field goal of the stats.ncaa.org pbp release with its charted
  shot (by time, then by sequence) and adds `shot_x`, `shot_y`, `shot_distance`, `shot_zone` and `shot_match`:
  of the field goals in charted contests, 99.9% in 2027 and 92-96% in 2019-2026, whose shots carry no timing. (#1539)
- **NFL box score:** the team row adds `rushing_attempts` / `rushing_yards` (kneels included) and `pass_yards_net`
  (gross passing yards less sack yards, ESPN's `netPassingYards`); `rushes` / `rush_yards` / `pass_yards` are
  unchanged. (#1247)
- **NFL play frame:** `NFLPlayProcess.plays_frame` gains nflfastR's `out_of_bounds` and `replay_or_challenge` (Int8)
  and `replay_or_challenge_result` (String), from the helper the nflverse view runs on the same text, so the two
  agree on every play row. ESPN's text has the wording from week 8 of 2008; earlier games read 0 / null. (#1515)
- **NFL play-by-play:** `enrich_nfl_pbp` adds nflfastR's `success` and `first_down` columns when the frame lacks
  them. (#1037)
- **NFL Shield pbp:** the 2024 dynamic kickoff's statIds 421-427 map to `kickoff_short_of_landing_zone`,
  `kickoff_landing_zone_touchback` and `kickoff_end_zone_touchback` (0/1; 0 before 2024). (#1443)
- **NFL:** `espn_nfl_pbp_nflverse` adds `qb_hit` / `qb_hit_1_player_*` (precision 0.97, recall 0.99),
  `assist_tackle_3/4_*`, SDV-only `holder_player_*` / `long_snapper_player_*`, and `espn_player_ids=True`
  (ESPN ids in the slots without a players table; `player_id_source` says which). (#1411)
- **NFL:** `espn_nfl_pbp_nflverse` adds GSIS player ids (`participants=`, `players=`), nflfastR text, drive and series
  columns and model columns (`enrich=True`); from 2014 most ids match nflverse at 95%+, EP at r 0.99. `NFLPlayProcess`
  now stamps `nflverse_game_id`, so the view needs no schedule. (#1270)
- **NFL:** `espn_nfl_pbp_nflverse` reads ESPN play-by-play as nflverse `play_by_play` (keys, teams, clock, flags, yards,
  split PAT rows, schedule columns). On every game of 2007, 2014, 2019 and 2024 most columns match nflverse at 99%+;
  `desc`, the clock, timeouts and (2007) the text-derived columns match less. (#1266)
- **NFL:** `fumble_player_*` takes ESPN's fumbler first and the text no longer names the forcer: every fumble whose
  ruling stands has an id on 48 2025-26 games (was 80% of fumble plays). (#1415)
- **NFL:** `load_nfl_percentiles(seasons)` loads nfl-data's team-game percentile ladder (`nfl_percentiles`, 1999 on),
  the NFL twin of `load_cfb_percentiles`: one row per percentile 1-99 of each per-game Binion box metric. (#1447)
- **NFL:** `nfl_adjusted_epa_ledger` lays out a team's season adjusted EPA game by game (raw net, schedule term, weight,
  contribution and leave-one-game-out influence) from nflverse or `NFLPlayProcess` frames; on a 2014-2023 walk-forward
  it beat the `method="pre598"` fit nfl-data used by 0.088 points of margin MAE, 95% CI [0.015, 0.170]. (#1372)
- **NFL:** `nfl_ratings` adds opponent-adjusted EPA per drive (`fei_off` / `fei_def` / `fei_net` and their ranks, the
  CFB drive columns) from the new `fei_ratings`; `nfl_ratings_weekly` carries them once rebuilt. (#1617)
- **NFL:** `NFL_SUMMARY_PREDICTION`, Game on Paper's pregame projection on the team summaries' `net_adj_epa`: a slope
  per games-played bucket and a maximum-likelihood win-probability scale, fit on 2006-2025 by `fit_pregame.py`
  (`tools/models/nfl_prediction/`), which also re-derives `NFL_CONSTANTS` (its script had been lost). (#1616)
- **NFL:** `split_pat_rows(plays)` gives each extra point / two-point try that ESPN folds into its touchdown row
  (about 2014 on) its own nflverse-style `XP_KICK` / `PAT2` row, id = touchdown id + 1 (`pat_of_id`); opt-in,
  `NFLPlayProcess` rows are unchanged. 99.8-100% of PAT results match nflverse on 2016, 2019 and 2024. (#1255)
- **NFL:** an opt-in starting-QB layer for the pregame spine (`nfl_qb_layer`): shrunk QB values, the expected starter
  per team-game from timestamped depth charts and the injury report, and margins priced as a mixture over who starts;
  fitted on 2015-2025 and scored once on 2026 weeks 5-18 before it is wired into `nfl_predict_games`. (#1340)
- **NFL:** both play-by-play processors emit nflverse's `play_type_nfl` and `aborted_play`: Shield from the feed's
  `playType` (an intercepted pass is `INTERCEPTION`), `NFLPlayProcess` from ESPN's play type and flags (98.5-99.5%
  agreement out of sample, 2007-2025); `aborted_play` is the description containing `"Aborted"`. (#1255)
- **NFL:** the `NFLPlayProcess` frame adds ESPN-id `{slot}_player_id` / `_player_name` for the tackle slots, `penalty`,
  `td`, `blocked` and the SDV-only `holder` / `long_snapper`, from ESPN's participants via the view's rules. (#1415)
- **NFL:** the ESPN play frame gains nflfastR's text columns `qb_hit` / `qb_hit_1_player_name`, `qb_scramble`,
  `qb_spike`, `run_gap`, `touchback` and `penalty_type`, and fills a missing holder / long snapper from
  "Holder-" / "Center-" in the text. (#1532)
- **NFL:** the Shield (`nfl_model_pbp`) pbp appends declined-foul detail (`penalty_declined`, `_type`, `_team`,
  `_player`) and holder / long snapper names and ids after the nflverse set, which is unchanged. It also appends
  `replay_assist` and its kind, `injury_mention`, `eligible_report`, `fg_miss_direction`, `direct_snap`,
  `st_formation`, and CFB's `rz_play`, `scoring_opp`, `under_2` and `middle_8`. (#1574)
- **NFL:** the Shield (`nfl_model_pbp`) pbp carries the shared possession and per-play flags, through an nflverse
  adapter: `short_field`, `after_timeout`, `secs_since_prev_snap`, `two_minute_drill`, `hurry_up`, `garbage_time`,
  `success_yards`, `explosive_yards`, `fake_punt` and `fake_fg` (a scramble scored as a run, as on ESPN). (#1575)
- **NFL:** the Shield pbp build (`build_pbp`, which `nfl_model_pbp` uses) adds `desc_with_jersey_numbers`, the feed's
  description with each player's jersey number, which nflfastR's name-to-id rules read (2020 HOU's two "D.Johnson");
  the release gets it at its next rebuild. (#1579)
- **NFL:** the Shield pbp builder and `enrich_nfl_pbp` add 73 nflverse `play_by_play` columns (stat-id flags, post-play
  score, yard line, feed times, description flags, `*_wp_post`, `play`, player aliases), and a try now gets
  nflfastR's value (field-goal make probability or 2 * 0.49) instead of the EP model's 1st-and-10 stand-in. (#1265)
- **NHL:** 11 api-web wrappers fastRhockey has: `nhl_partner_game_odds`, `nhl_playoff_bracket`, `nhl_location`,
  `nhl_playoff_carousel`, `nhl_ppt_replay`, `nhl_ppt_replay_goal`, `nhl_team_prospects`, `nhl_tv_schedule`,
  `nhl_where_to_watch`, `nhl_postal_lookup` and `nhl_smartlinks`, each parsed to a tidy frame. (#1438)
- **NHL:** `nhl_microstat_pbp` / `nhl_web_pbp_to_microstat` build the api-web pbp that `nhl_expected_assists`,
  `nhl_faceoff_value`, `nhl_penalty_value` and `nhl_zone_transitions` read, from game ids or raw payloads. (#1441)
- **NHL:** `nhl_predict_games` adds regulation 3-way probabilities and per-team regulation goal means;
  `nhl_score_distribution` / `nhl_total_goals_distribution` give scorelines and totals consistent with its
  win probability and total; `nhl_goalie_saves` projects a starter's saves with an interval. (#1280)
- **NHL:** `nhl_team_ratings` takes preloaded `pbp=`/`schedule=` and skips scheduled games with no pbp;
  `nhl_team_ratings_history` returns the as-of ratings for every game date of a season from one load,
  equal to the per-date calls. (#1444)
- **Odds:** `polymarket_us_market_book`, `_settlement`, `_by_id` and `_by_slug` wrap the last four keyless Polymarket US
  routes. The book is one row per bid or ask level; an unsettled market's 404 on `/settlement` raises `NoDataError`.
  (#1234)
- **Odds:** `polymarket_us_markets()` and `polymarket_us_market_bbo(slug)` wrap the keyless Polymarket US read API
  (`gateway.polymarket.us/v1`); a game-winner market's slug is `aec-` + a Gamma event's `usId`. `parse_polymarket` now
  unwraps single-key `{"markets": [...]}` / `{"marketData": {...}}` bodies. (#1229)
- **Paper Index:** `deserved_wins()` now returns `deserved_wins_sd`, the `sqrt(sum p(1 - p))` behind `luck_z`, so a
  team's deserved wins can be shown with the range chance alone gives (+-2 sd); the oracle fixtures are sha256-pinned to
  the values Game on Paper's own test pins, so a refit there fails that test until it is ported here. (#1456)
- **PGA TOUR GraphQL:** `pgatour_past_results` raises `NoDataError` for a season the tournament has no edition in
  (the API answers the current edition instead); `pgatour_past_champions` carries its `tournament_id`. (#1298)
- **PGA TOUR GraphQL:** `sportsdataverse.golf` adds ten runtime-only `pgatour_*` wrappers over the PGA TOUR's own
  API: schedule, leaderboard, scorecards, tee times, players, stat catalog and stat tables, FedExCup standings and
  ShotLink shots, each parsed to polars. The public site key is read at runtime (`PGA_API_KEY` overrides). (#1289)
- **PGA TOUR GraphQL:** eleven more runtime-only `pgatour_*` wrappers (21 in all): schedule years, tournaments,
  past champions and results, the field, hole-by-hole, leaderboard stats, course and hole difficulty, scorecard
  stats and a player's tournament results, each parsed to polars. (#1298)
- **PLL stats API:** `sportsdataverse.lacrosse` adds 19 runtime-only `pll_*` wrappers over the Premier Lacrosse League's
  own stats API: schedule, play-by-play, player and team box scores, standings, team and player season and advanced
  stats, leaders, rosters and player bios, plus the Global Lacrosse Games and WLL schedules. No key is needed. (#1297)
- **Prediction markets:** `join_espn_kalshi` and `join_espn_polymarket` join a parsed ESPN scoreboard to
  Kalshi winner markets or Polymarket Gamma events (nba, nfl, nhl) and say how in `matched_by`.
  `wexp.market.fair_win_probs` returns null with a reason when a draw is possible but unpriced. (#1227)
- **Prediction markets:** `kalshi_book_quotes` lays out both sides of a Kalshi order book, each ask derived from the
  opposite side's bid (YES ask = 1 - best NO bid). `kalshi_fill_price` walks that ladder for a number of contracts:
  average price, slippage, cost and whether the book fills it. (#1336)
- **Ratings:** `opponent_adjusted_ridge(weight_col=)` fits collapsed rows; `possession_ridge_ratings` uses it (NBA /
  WNBA output unchanged), and `tools/compare_college_team_strength.py` compares the two college methods. (#1127)
- **Ratings:** the NBA, WNBA, MBB, WBB and college hockey team ratings warn `RatingsConvergenceWarning`, naming the
  season, when a solve stops at its cap with a team's `adj_net` still moving (ratings unchanged): sparse early college
  slates, and seasons whose All-Star teams split in two (NBA 2023-24: 2 of 32 teams; 2024-25: 4 of 34). (#1489)
- **Second-chance stats:** `second_chance_plays`, `team_second_chance_box` and `player_second_chance_box` count
  the offense's plays after its first offensive rebound of a possession (FGA, FGM, 3s, FTs, points, assists) for
  NBA, WNBA, MBB and WBB; the season summaries are `team_/player_second_chance_season`. (#1412)
- **Soccer docs:** the `sportsdataverse.soccer` reference index now lists Football Charts (a REST API and a CC BY 4.0
  match dataset) under *See also*. (#1059)
- **Soccer:** `load_soccer_transfermarkt_{players,clubs,player_valuations,transfers,competitions}()` load the CC0
  Transfermarkt dataset (snapshot to 2026-07-06) with Int64 ids; `soccer_espn_transfermarkt_team_crosswalk()` maps ESPN
  team ids to Transfermarkt `club_id` (first tiers: 139/144 in the clubs table). (#1357)
- **Soccer:** `soccer_espn_reep_team_crosswalk()` maps ESPN soccer team ids (Utf8) to the CC0 reep id register and its
  Transfermarkt, FBref, Opta, FotMob and Wikidata ids: 8 leagues, 168/168 teams, names matched within country and
  hand-reviewed, gated at 92% overall and 75% per league. (#1351)
- **Soccer:** `soccer_espn_transfermarkt_player_crosswalk()` maps ESPN athlete ids on the first-tier rosters to
  Transfermarkt `player_id` by birth date and name (1 January dates need club or nationality evidence): 3,661 of 4,346,
  one-to-one, gated before scoring at 80% overall and 70% per league. (#1366)
- **stats.ncaa.org:** `ncaa_season_division_id(sport, season, division)` resolves the scoreboard id for all
  20 stats.ncaa.org sports from a bundled table (live once for a new season); `ncaa_season_divisions()` lists
  it, and `ncaa_scoreboard_contests(sport, dates)` lists a date's contests from one page. (#1066)
- **WBB WP:** a season whose box has no turnovers (ESPN 2004-2008) is rated from the schedule's final scores at
  the league's `avg_tempo` possessions instead of being refused; the season WP (MBB and WBB) adds a Boolean
  `wp_pace_prior` flagging games so rated; `raw_game_efficiency` takes `pace_prior_poss=`. (#1623)
- **wexp Elo:** `EloConfig(fallback_group="division")` sends a team in a small or unlabeled conference to its
  division's mean before `init`; the variant matrix gains `prior="carryover_conference"`. CFB 2007-2025, two-fold CV,
  same settings: log loss -0.86 per 1000 games (95% CI -1.27 to -0.44), from the non-FBS games. (#1475)
- **wexp Elo:** `EloConfig(season_start_group="conference")` regresses a returning team toward its conference's mean at
  season start, with conferences under `MIN_GROUP_SIZE` (7) teams on the league mean; the default keeps the league mean.
  CFB 2007-2025, two-fold CV: log loss -7.1 per 1000 games (95% CI -9.3 to -5.0), better in 18 of 18 seasons. (#1472)
- **WNBA:** `wnba_epv_player_games` / `_lineup_games` / `_team_games` roll EPV added up to players, units and
  team-games, as the NBA and college tables do (BB-D24). (#1120)
- **WNBA:** `wnba_epv_plays` gives EPV and EPV added on every WNBA play-by-play event, from a booster fitted on
  2022-24 and gated on 2025 and 2026, its scoring level read from each game's date (BB-D24). (#1120)
- **WNBA:** one 2026 gate-3 state bucket is an owner-accepted exception, not a pass; the model card and
  `epv_wnba_holdout.json` list it (BB-D24). (#1120)

### Changed

- **Basketball:** `add_epv` refuses a bundled booster fitted on another window, and served EPV values change for every
  NBA / WNBA season. (#1216)
- **Basketball:** `add_ncaa_pbp_columns` reads the qualifier columns from the text when parsed rows predate them;
  the NCAA EPV inputs, shot zones and box summary also read `points_in_paint`, `is_assisted` and `from_turnover`.
  (#1576)
- **Basketball:** `pace_n` counts the clock in regulation games, not games, and `{nba,wnba}_team_ratings`
  `adj_net_rtg_n` counts both ends (twice the box possessions), as `net_rtg_n` does elsewhere. (#1126)
- **Basketball:** a `Bench` foul on ESPN or stats.nba.com v3 rows reads `foul_class` `technical` (it named no class).
  (#1576)
- **Basketball:** both refits pass every gate on the 2025 holdout and the 2026 confirmation under unchanged gate rules
  (the WNBA's data-derived gate-2 threshold is recomputed, 0.0335 to 0.0333), so the WNBA's owner-accepted 2026
  gate-3 exception is retired. (#1216)
- **Basketball:** team-season-rate, lineup and on/off ranks now need the rate's own `<m>_n` to reach its half-signal
  sample (`rate_gates.TEAM_MIN_N` / `ON_OFF_MIN_N`, the split-half r = 0.5 point per league); clutch splits, most
  five-man units and college on/off differences rank nothing now, and their league averages follow. (#1126)
- **Basketball:** the clutch window (BB-D3, BB-D21, BB-D22 close games) now counts the possession live at
  the 5:00 mark; NBA 2023-24 clutch possessions sit 12 a team under stats.nba.com, not 23. (#1122)
- **Basketball:** the college and NBA / WNBA season sims start from a preseason prior: last season's final ratings,
  regressed to the mean and faded by games played (fit in `tools/fit_preseason_prior.py`), and the college sim
  draws rating noise, so early-season odds are no longer one game's noise (West Florida 32-0 is now 15-17). (#1084)
- **Basketball:** the NBA / WNBA on/off rank gates (`ON_OFF_MIN_N`) are refit with the off side over the player's
  tenure span, as `player_on_off` now counts it: NBA `off_rtg_diff` 2,400 -> 2,500, `def_rtg_diff` 3,400 -> 3,900 and
  `net_rtg_diff` 7,900 -> 7,100; WNBA `off_rtg_diff` 720 -> 750 (BB-D5). (#1221)
- **Basketball:** the NBA / WNBA player on/off counts the off side only over the player's tenure with the team, as
  stats.nba.com does: `*_off`, `<rating>_diff` and their ranks, percentiles and sizes follow; `*_off_span` repeats them.
  College keeps the whole season (`player_on_off(tenure=False)`). (#1218)
- **Basketball:** the NBA and WNBA EPV boosters are refit on an 8-second transition window (BB-D7's published
  `is_transition`), replacing 10 seconds; `EPV_TRANSITION_SECONDS` is 8.0, and `epv_states` takes the window as
  `transition_seconds`. College keeps its own 10 seconds (`COLLEGE_EPV_TRANSITION_SECONDS`). (#1216)
- **Basketball:** the same refit moves NBA `net_rtg_on` 3,200 -> 3,100 (release drift), so the player impact net ranks
  and `advanced_min_poss` (now 1,550) follow it. (#1221)
- **Basketball:** WNBA `net_rtg_diff` is no longer ranked (owner ruling: no half signal on the seasons after the fit).
  (#1221)
- **CFB box score:** the `create_box_score` rusher lines (`Car` / `Yds` / `YPC`) now use the NCAA convention ESPN's
  box uses: a passer's sacks are his rushes, and kneel-downs are `TEAM` rushes. `EPA` / `WPA` / `SR` stay on
  designed rushes. On the 2026-11-14 games, QB carries match ESPN on 85% of lines, up from 20%. (#1245)
- **CFB crosswalk:** `cfb_teams_crosswalk` keeps every division Yahoo carries since its shangrila move (#1250): FBS,
  FCS, D2, D3, NAIA and USCAA. Lower-division teams mostly have no ESPN match, so their `espn_*` ids are null.
  Penn now matches ESPN. (#1254)
- **CFB fourth down:** the bundled `fd_model.ubj` is refit on the rebuilt 2004-2025 corpus (registration R3),
  non-inferior to the previous booster on the 2026 regular-season holdout (Brier 0.20555 -> 0.20549). Its card now
  records seasons and rows, and `go_boost` / `go_wp` / `fg_wp` / `punt_wp` move slightly on every play. (#1463)
- **CFB play frame:** `out_of_bounds` is the ball carrier's, a returner included, never a kick that went out (that is
  `punt_oob` / `kickoff_oob`), and a review whose text states no ruling reads `denied`: nflfastR's meanings, as the
  NFL frame has them. The `load_cfb_pbp` release changes on its next reprocess. (#1541)
- **CFB xQBR:** the bundled `qbr_model.gate.json` is now cfbfastR-cfb-data's R2 record. It gates the same
  booster on a fresh holdout, 2026 weeks 5-14 (1,110 QB-games), because the weeks 1-4 holdout had already
  been spent: RMSE 12.19 -> 12.03, dMSE -3.94 [-6.19, -1.58]. The model bytes are unchanged. (#1461)
- **CFB xQBR:** the bundled `qbr_model.ubj` is refit on the published `adv_passing` rows after the
  December EP/WP retrain moved every EPA. Gated against the outgoing model on the frozen 2026 wk 1-4
  holdout (545 QB-games): RMSE vs ESPN raw QBR 11.98 -> 11.76, dMSE -5.05 [-8.14, -1.94]. (#1460)
- **CFB:** `cfb/fd_model` was gated on the 2026 regular season against an ordinal-era refit and two
  one-hot rebuilds; all four tie on Brier, so the shipped model stays. Its ledger row now holds that
  comparison and a 2026 holdout. (#1320)
- **CFB:** `cfb_compute_results()` draws margins with a CFB-fitted home field (59.4 ELO, 2.38 points) and SD (16.7),
  not nflseedR's NFL 20 / 13; both are now keyword arguments, shared with cfbseedR 0.3.0. (#1260)
- **CFB:** `cfb_simulations` plays the fixed CFP bracket (12@5, 11@6, 10@7, 9@8; quarterfinals 1 v 8/9, 2 v 7/10,
  3 v 6/11, 4 v 5/12; no reseeding) instead of reseeding every round. (#1058)
- **CFB:** `cfb_standings` `sov` / `sos` pool the opponents' conference record (summed wins over summed games), as
  cfbseedR does, instead of averaging opponents' win pct per game; values change wherever opponents played unequal
  conference game counts, and with them generic-cascade SOV/SOS tiebreaks and the no-rankings CFP seed order. (#1060)
- **CFB:** `cfb_standings` conference ranking is about 2x faster on large simulation stacks. (#1058)
- **CFB:** `fei_ratings` / `cfb_ratings` report `fei_off` / `fei_def` / `fei_net` relative to the average team
  (0 = average) instead of the ridge's reference team, the first team id as text; ranks are unchanged. (#1625)
- **CFB:** `rating_intervals` is now marked experimental: it warns when called and its docstring and `adj_net_lo` /
  `adj_net_hi` descriptions say it failed its pre-registered coverage gate (49% against a 75-85% band). It stays out
  of published datasets until a re-registered version passes. (#1380)
- **CFB:** EP, WP (spread and naive), FG, xPass, two-point and both CP boosters are retrained on finals
  reprocessed with the current processor (2004-2026; air-yards CP 2025-2026); the WP overtime correction
  is refit. (#1448)
- **CFB:** published `cfb_ratings` seasons keep the old reference-team levels until the release is rebuilt. (#1625)
- **CFB:** the processed pbp's `series` follows cfbfastR's `new_series` rule (`add_fixed_drives_series(series_from=)`),
  read past timeouts, which never start a series; `load_cfb_pbp` documents the fixed-drive / series columns. (#1557)
- **CFB:** WP models now read the published `pos_team_receives_2H_kickoff` as given; they were retrained on the
  corrected flag, so the processor no longer substitutes `1 - is_home` for it. (#1448)
- **CI:** the mutation registry, coverage and live suite run nightly, not on every merge; PRs and the
  pre-commit/pre-push hooks run the guard tests and the mutation dry-run (`run_mutants.py --paths`,
  `--changed-since`). (#1394)
- **CLI:** on Python 3.10, or without cyclopts or Rich installed, `sdv` runs the classic argparse CLI unchanged.
  The new CLI's `list-functions` and `function-count` accept any league or provider group. (#1057)
- **Codegen:** `releases.yaml` gains an `id_int32:` key (cast at the loader boundary, like `id_int64:`);
  `build_r_exports.py` takes package names to re-mine only those. `r_exports.yaml` carries hoopR's 1,316 exports and
  `r_parity_aliases.yaml` maps 176 renamed MBB / NBA functions (KenPom, stats.nba.com, the box/stats loaders). (#1044)
- **Codegen:** the spec-driven generators read the maintainers' reference checkout from `$SDV_REFS_REPO` only;
  the sibling-checkout and local-path fallbacks are gone. (#1055)
- **College basketball:** the men's rank sample gates are refit on box possessions at the college free-throw weight
  0.475: `off_rtg` now ranks from 280 possessions (was 270), `def_rtg` from 450 (460) and `tov_pct` from 460 (450);
  the women's gates are unchanged. (#1343)
- **College basketball:** the player-value features and the expected player box keep the pros' 0.44: refit at 0.475,
  box-BPM and the expected box failed their no-regression gates (numbers in `sportsdataverse._common.possessions`).
  (#1343)
- **College basketball:** the ratings engine keeps the pros' 0.44 free-throw possession weight. Its 0.475 refit passed
  the pre-registered pregame gate, but the models fit downstream of the engine would all need refitting for a
  negligible forecast gain (the numbers are in `sportsdataverse._common.possessions`). (#1353)
- **College pregame projections:** the women's `rated_home_prob` is now `Phi(1.1603 * exp_home_margin / margin_sd)`
  (`PREGAME_PROB_CALIBRATION`); it was under-confident (pre-registered 2026 holdout: slope 1.23 -> 1.04, log loss
  -0.0035). The men's number, margins, ratings and the pbp `pregame_home_prob` are unchanged. (#1458)
- **Common:** `opponent_adjusted_ridge` gains `home_prior`, the value a penalized home term shrinks toward. (#1625)
- **conda:** the recipe's `python_min` is 3.11 and it lists `cyclopts` and `rich`, the `sdv` CLI's dependencies;
  pip installs keep the 3.10 floor. (#1057)
- **Docs site:** the home page's Data sources strip reads `docs/src/data/providers.json`, which codegen writes from
  `sources.yaml` (providers flagged `featured`, then a "+N more" link to the intro sources table). (#1021)
- **Docs:** `nba_stats_drafthistory` and `wnba_stats_drafthistory` link each other's heading on py.sportsdataverse.org;
  six cricket Core v2 functions moved to `core/game-2` / `core/season-2` (old anchors forward). (#1537)
- **Docs:** docstrings describe the opponent-adjustment, replacement-level (VORP), Elo and market-blend methods on
  their own terms instead of naming an outside site or product as their origin. (#1299)
- **Docs:** provenance notes no longer point at private reference material; each now states the fact or a
  public source. (#1055)
- **Docs:** the 305 `league_param` wrappers (soccer, cricket, lacrosse, golf) list `league` as the first row of
  their reference page's parameter table, with the same text as the docstring's `Args` entry. (#1537)
- **Docs:** the reference pages render the docstring `See Also`: 579 ESPN wrappers link each sibling's heading (on its
  family page when split; plain code if no page documents it). A flat family's shared links head its pages once;
  links one endpoint adds stay on that wrapper, and loaders list theirs too. (#1537)
- **EPV (NBA/WNBA/MBB/WBB):** `shot_zone` reads the shared rim, college by the shot chart (2019+) with tip-ins as
  shots; all four boosters refit, every gate passes with the thresholds unchanged. College fits convert a season
  1,500 games at a time from the columns they read (peak ~15 GB; killed at 22 GB before). (#1594)
- **ESPN:** `espn_mbb_scoreboard` and `espn_wbb_scoreboard` default to `groups=50` (Division I).
  Without it ESPN returns a featured subset: 6 of 44 men's games on 2026-11-15. (#1224)
- **ESPN:** the `league_param` wrappers (soccer, cricket, lacrosse, golf) document `league`; 579 generated wrappers gain
  a `See Also` naming related wrappers: the replacement of a deprecated one, else its declared Site v2 / Core v2 /
  Web v3 counterpart or its league-wide / per-player partner (5 `related` pairs in the endpoint YAML). (#1519)
- **Exports:** `enrich_nfl_pbp` is exported from `sportsdataverse.nfl` and the top-level package, and
  `espn_injuries_snapshot` / `espn_depthcharts_snapshot` from the top level, so the docs pages and the sdv-docs
  index now list them. (#1021)
- **Kalshi:** the `kalshi_*` wrappers retry a request on `external-api.kalshi.com` when `api.elections.kalshi.com`
  fails with a connection error or a 5xx. A 4xx (bad ticker, bad parameter, rate limit) never fails over. (#1350)
- **MBB / WBB:** the college in-game WP cards name 2027 as the refit's pre-registered confirmation season
  (`holdout_gate.preregistered_confirmation`): the #1104 holdout gate runs on it once, unchanged. (#1143)
- **mbb NET estimate:** `season_resume` rates the NET estimate's AdjEM and WAB without the preseason prior, as the real
  NET has none; the résumé's `adj_em` / `wab` keep it. 2025 agreement with the NET: men 0.9939 -> 0.9962, women
  0.9931 -> 0.9935; women's quads match the final NET's less often (72% -> 63% of cells). (#1481)
- **mbb preseason prior, in-season:** the prior is recomputed on every run, so 2027 outputs switch method from the next
  producer pin; nothing in the rated-prior output records which target built it. (#1480)
- **mbb preseason prior:** the men's prior (`PRESEASON_PRIOR["mens"]`) regresses each team toward its conference's
  average last season (regression 0.8, was 0.9 toward the league); holdout log loss -0.0009. The women's keep the
  league target until their pregame calibration is refit with it. (#1480)
- **mbb/wbb preseason prior:** `preseason_prior(target="conference")` is available; both leagues keep the league
  target until the pregame calibration is refit on it. (#1477)
- **mbb/wbb ridge prior:** the last-season prior regresses each team toward its conference's mean last season
  (`COLLEGE_RIDGE_PRIOR_TARGET`; the independents never form a conference); refit at men's lambda 400 r 0.6307,
  women's 200 r 0.6868. Holdout 2024-2026 margin MAE against the league target: -0.036 / -0.022. (#1477)
- **MBB/WBB/WNBA:** the release loaders whose producer publishes a dataset page (`hoopR-mbb-data`, `wehoop-wbb-data`,
  `wehoop-wnba-data` `docs/datasets/*.md`) link it in their docstring (`Dataset page:`) and on the league's loaders
  reference page, from a new `dataset_page` key in `releases.yaml`. (#1187)
- **MBB/WBB:** lineup and unit `rim_*` use the shared rim: a two under 4 ft on the shot chart (2019+), else a dunk,
  layup, tip-in or hook in the paint. 2026 rim share of twos 67% -> 46% (WBB 61% -> 40%); 2019-21 are partly
  charted and mix the rules. Chart and game-expected rims are `< 4` ft. (#1589)
- **MLB / college baseball:** the R parity tables link 23 more sdv-py functions to their baseballr names (renamed
  ESPN season routes, `mlb_game_timecodes`, `statcast_leaderboards`) and list `mlb_game_story`. (#1433)
- **MLB:** the RE, WE and WPA builders and the `load_mlb_re24_matrix` / `_we_table` / `_wpa` loaders document unseen
  states: run expectancy leaves them missing (`run_value` is NaN), the WE lookup scores them with its prior. (#1436)
- **Models:** a ledger row's optional `reserved_seasons` (WNBA `pro_season_sim`: 2022, 2023, 2026) are refused by
  the retire rule and by `coverage.py`. (#1322)
- **Models:** the model ledger accepts `status: "baseline_tied"` for a shipped model that ties its baseline by
  construction (the NBA draft / rookie pick curves); the retire rule runs only its margin trigger on it. (#1322)
- **NBA / WNBA / G League stats:** an empty response returns the endpoint's documented columns and dtypes, not a 0x0
  frame; `return_as_pandas=True` gives nullable `Int64` id columns on every path (was `int64`, or `float64` with a
  missing value); `nba_stats_zonedefenseteamleaders` keeps the `typeGrouping` echo as `type_grouping`. (#1614)
- **NBA / WNBA:** `add_possession_flags`'s transition window (`TRANSITION_SECONDS`) is 8 seconds, not 10. On
  2023-24 it tracks Synergy's `Transition` play type better (r 0.892 vs 0.844, 0.97 vs 1.29 of its level). (#1132)
- **NBA / WNBA:** `load_nba_player_impact` / `load_wnba_player_impact` name the Kalman skill columns
  `boban_filtered_skill`, `boban_projected_rating`, `boban_projected_sd` (BOBAN, Bayesian Online
  Box-Augmented Net), renamed from `darko_*`. (#1100)
- **NBA / WNBA:** situational splits re-flag a possessions release that already carries BB-D7's flags, which
  the producers now publish, instead of raising on the clash. (#1132)
- **NBA / WNBA:** the cdn.nba.com / cdn.wnba.com live adapter is now in the basketball dispatch order after
  ESPN (`source="live"`), so Game on Paper can select it and an ESPN failure falls through to it. (#1070)
- **NBA season sim:** each scheduled game's expected margin now carries the fitted effect of rest, back-to-backs,
  three-in-fours, travel and time zones crossed, read off the schedule and a sourced arena table. (#1164)
- **NBA season sim:** walk-forward, that lowers per-game log loss, Brier and margin MAE on each of the 2023-24,
  2024-25 and 2025-26 held-out seasons; nearly all of it is the back-to-back (about 2 points). (#1164)
- **NBA/WNBA/G League:** `players_on_court_from_rotation` resolves a row at a substitution's clock in the frame's
  event order (`order_index`, else row position) instead of `action_number`, so lineups follow the rows' own order
  once v3 rows are ordered by `actionId`. No change on frames ordered by `action_number`. (#1474)
- **NBA/WNBA:** one rim (`_common/shot_rim.py`): under 4 ft by the whole-foot `shot_distance` where it settles it,
  else `x_legacy`/`y_legacy`, else a dunk/layup/tip-in (lineup `rim_*`, restricted area); game splits keep unlocated
  shots apart. Twos at 3.5-3.9 ft join: +9.2% NBA 2026, +9-25% WNBA since 2019, +1-6% before 2011. (#1588)
- **NBA/WNBA:** the as-of home term of the season sim's game model, and so of BB-D25's rated pregame prior
  (`nba_rated_priors`), is shrunk toward last season's (`nba_season_sim.HFA_PSEUDO_POSS`, from
  `tools/fit_pro_hfa_shrink.py`); it no longer swings by several points early in a season. (#1223)
- **NBA/WNBA:** the hand-written `load_nba_stats_*` / `load_wnba_stats_*` loaders in `nba_loaders_extra` /
  `wnba_loaders_extra` now carry the `Source:` release-tag line the generated loaders have. (#1187)
- **NBA:** `load_nba_stats_player_game_logs()` returns one row per player-game (`player_id`, `player_name`,
  `fantasy_pts` added): the `nba_stats_player_game_logs` assets held team rows until 2026-11-13. Those team rows
  moved to the new `load_nba_stats_team_game_logs()` (`nba_stats_team_game_logs`, 1996-97 onward). (#1185)
- **NBA:** `nba_player_props` shrinks per-minute rates toward the player's minutes-and-role tier (this season plus
  last regular season), so early-season lines no longer come from a raw two-game rate; on held-out 2021-22, CRPS
  improves on all nine stats. `player_rates(prior_logs=, league_id=)`; WNBA and G-League stay raw. (#1308)
- **NBA:** `score_shot_xpoints` (so `nba_shot_value`, its talent, selection and zone maps) scores NBA twos with that
  location model by default, threes with the zone value; `model="zone"` keeps the old table. The talent shrinkage
  `k` is refit for it (58.1, was 70.1; the G League keeps 70.1). (#1311)
- **NBA:** the 2-for-1 parity check commits only our own `strict_window` flags and an agreement summary
  (713 of 778 rows matched, 84.7% agree); its comparison table is read from a gitignored local path (#1389)
- **NBA:** the same candidate failed its gate (preseason bands too narrow), so `nba_season_sim` is unchanged;
  expansion teams keep the ridge posterior in both leagues. (#1328)
- **NFL box score:** `off_yards`, `total_off_yards`, `yards_per_play` and `total_yards` now leave out an interception's
  return yardage, as CFB does. The rusher lines' `Car` / `Yds` / `YPC` now count kneel-downs as the kneeler's carries,
  as nflverse and ESPN's box do; `EPA` / `WPA` / `SR` stay on designed rushes. (#1247)
- **NFL expected points:** `ep_model.ubj` is refit on nflfastR's training rows and roof mapping, which EP now reads too
  (CP, xYAC and xpass keep theirs); ESPN games take their roof from the venue id, since ESPN never says a venue is
  indoors and every ESPN game was scored as outdoors, domes included. (#1027)
- **NFL fourth down:** `fd_model.ubj` and `wp_model.ubj` now download from the `nfl_model_artifacts` release
  (nfl-data's gated refits) instead of the frozen `nfl_4th_down_models` tag. `go_boost`, `go_wp`, `fg_wp` and
  `punt_wp` move on every fourth down. (#1469)
- **NFL models:** download-on-demand models are now cached under `<cache_dir>/models/<release tag>/`; the old flat
  `<cache_dir>/models/` copies of `fd_model.ubj`, `wp_model.ubj` and `xyac_model.ubj` are ignored, so each downloads
  once again (fetch `xyac_model.ubj` before going offline). A `models_dir=` override still wins. (#1469)
- **NFL Shield play-by-play (`shield_pbp`):** `drive_*` come from Shield's drive records in each era's nflverse
  convention (1999-2000, 2001-2002, 2003+), `qb_dropback` follows nflfastR, and the new `drive` column switches Shield
  overtime win probability to nflfastR's rule-format branches. (#1028)
- **NFL:** `cfb_adjusted_epa` docs no longer call `method="current"` unvalidated for NFL; it passed its NFL test
  (2024-2025 holdout MAE -0.127) and nfl-data's team summaries now use it, not `pre598`. (#1386)
- **NFL:** `load_nfl_model_pbp` documents the 2026 asset's 463 columns, every one described; `series` and
  `series_success` are Int64 in every season, cast at load until 1999-2025 are republished. (#1618)
- **NFL:** `RatingsConfig.hfa_prior_games` / `hfa_prior_seasons` / `hfa_prior_taper` set the prior (4096 / 3 / 2;
  0 games fits freely); `efficiency_ratings` / `fei_ratings` take `hfa_prior=` and apply its weight untapered, and
  fit freely by default. (#1625)
- **NFL:** in-season `nfl_ratings` vintages move (most early) and final ratings don't: the `adj_*` / `fei_*` home
  term is pulled toward the prior seasons' mean (`season_hfa_prior`) with a weight that falls with the regular-season
  games played to exactly 0 at the last one (`hfa_prior_weight`); a full season is the free fit. (#1625)
- **NFL:** published `nfl_ratings_weekly` vintages keep the free home term until that release is rebuilt; the
  `fit_pregame` spine constants, the QB layer and `nfl_player_props` read those ratings. (#1625)
- **NFL:** the QB layer's base arm (`nfl_qb_layer`) uses the same tapered prior as `nfl_ratings`. (#1625)
- **NFL:** with filesystem caching on, a `load_nfl_model_pbp` frame cached before this release keeps
  Int32 `series` and `series_success` until it expires (24 hours by default): call
  `sportsdataverse.nfl.clear_cache()` after upgrading. (#1618)
- **NHL in-game WP:** `nhl_in_game_win_prob` scores a refit on 2010-11 to 2023-24: the score difference over the square
  root of the regulation time left, a fading pregame prior, an overtime term, and 1 / 0 once a lead stands with no
  regulation clock. On the 2024-25 and 2025-26 holdout Brier 0.1767 -> 0.1740, pulled-goalie ECE 0.052 -> 0.011. (#1622)
- **NHL in-game WP:** a tied end of regulation scores as the overtime it goes to (no jump at the overtime faceoff), and
  a shootout attempt's 1-v-0 skaters and empty net no longer read as a power play or a pulled goalie. (#1622)
- **NHL in-game WP:** the refit's level slips (constant prior): it under-predicts home wins by 0.005 overall (the
  2026-11-13 model over-predicted by 0.0012) and 0.010 on pulled-goalie plays (was 0.0075 under). (#1622)
- **NHL:** `load_nhl_pbp`, `load_nhl_pbp_full` and `load_nhl_pbp_lite` document shootout rows (`period_type` `SHOOTOUT`,
  null `xg`, scoring attempts as `GOAL`, a level running score from season 2015 on) and describe `event_type`,
  `period_type`, `home_score` and `away_score`; take a shootout game's final from `load_nhl_schedule`. (#1440)
- **NHL:** WAR's even-strength replacement level is fitted from the replacement pool's RAPM (`replacement_rapm`
  -0.12/-0.02 -> -0.058/-0.072) and the PP/PK xG rate refit on the fixed stints (5.91 -> 4.99), by the new
  `tools/fit_nhl_replacement_level.py` and `tools/fit_nhl_special_teams_rates.py`. (#1213)
- **On3:** `on3_coaches_history` documents its 64 columns. (#1614)
- **Packaging:** the `nflpro`, `pff`, `tests` and `all` extras raise their floors to the versions the lock already
  resolves: playwright >= 1.61, mypy >= 2.1, pytest >= 9, pytest-cov >= 7 and pytest-xdist >= 3.8. (#1038)
- **Paper Index (cfb):** the weights stay as fitted (a refit on the rebuilt `espn_cfb_pbp` was declined). The end-to-end
  pbp -> inputs -> share test now covers cfb, against Game on Paper's scoring of the rebuilt rows with the shipped
  weights (`paper_index_parity_cfb.json`, whose 12 games are the bundled cfb rows). (#1492)
- **README:** the X follow badges are static shields badges; the `twitter/follow` endpoint renders no count since
  X's API change. (#1021)
- **Release (all sports):** `write_rds` stores an integer column outside int32 as character, not a double that
  loses precision (87% of 2026 WBB play ids collided). From the next rebuild, hoopR / wehoop / cfbfastR read
  such ids (NBA / MBB / WBB / WNBA play `id`, 18-digit football ids, epoch-ms values) as character. (#1047)
- **SIHF:** the docstrings note that `data.sihf.ch` has answered HTTP 403 without an SIHF access key since 2026-11-30.
  (#1614)
- **Soccer:** `load_soccer_transfermarkt_*()` read the five tables from a new `soccer_transfermarkt` release mirror
  (parquet, sha256s, README with source, CC0 1.0 and the 2026-07-06 snapshot date) and fall back, with a warning,
  to the original gzip CSVs when it cannot be read. (#1363)
- **Soccer:** the ESPN <-> reep and Transfermarkt crosswalk returns tables describe each provider id with an example
  (the Sofascore column is empty in this register release), and the player crosswalk docstring lists its known limits:
  a wrong ESPN birth date, unused first names and differently spelled countries. (#1367)
- **WBB/WNBA:** `r_exports.yaml` carries wehoop's 750 exports (the 289 international ones were missing) and
  `r_parity_aliases.yaml` maps 123 renamed WBB / WNBA functions (stats.wnba.com, box/stats loaders, `hhs_*`). (#1047)
- **WBB:** the `espn_wbb_schedule` season example reads `load_wbb_schedule`; `dates=<year>` returns only
  ESPN's first scoreboard page. (#948, #1041)
- **WNBA season sim:** unchanged; its rest-and-travel fit failed the held-out gate. (#1164)
- **WNBA:** `pace_rank` (`wnba_team_season_rates`, `wnba_team_strength`) and `off_rtg_on_rank` / `off_rtg_diff_rank`
  (`wnba_player_on_off`) are named as owner-accepted exceptions: ranked although under a third signal on the
  2023-2025 holdout (0.33 / 0.27 / 0.31); no data or source defect was found. (#1142)
- **WNBA:** `wnba_season_sim`'s per-team rating draw now carries the preseason prior's fitted miss (`PRIOR_MISS_POSS`,
  1,060); its preseason 80% win bands covered 0.845 against 0.839 on unseen 1998-2009 seasons, against 0.991. (#1328)
- **WNBA:** `wnba_shot_value`'s `score_shot_xpoints` and `shooter_talent` are bound to `league_id="10"`: the
  zone table and the WNBA's `k`, never the NBA booster or the NBA's `k`. (#1311)

### Deprecated

- **Basketball:** `nba_rapm(alphas=)` (the old per-fit RidgeCV pick) warns `DeprecationWarning` and is removed in
  0.4.0; pass `alpha=` or let `league_id=` select the league penalty. (#1121)
- **ESPN:** the 40 `espn_<league>_player_news` wrappers warn and are removed in 0.4.0: on 2026-12-05 Site v2
  `athletes/{id}/news` answered no articles for every non-soccer athlete tried, and the same 10 for every soccer
  one. Use `espn_<league>_player_overview(..., return_parsed=False)`, whose `news` list carried the athlete's news
  where checked (nba, wnba, nfl, mlb, nhl, cfb, mbb, eng.1, usa.1), or `espn_fantasy_player_news` for the five
  fantasy games. (#1520, #1540)
- **ESPN:** the 82 Core v2 cricket wrappers warn and are removed in 0.4.0: Core v2 lists no cricket
  leagues and answers HTTP 400 "Invalid sport/league combination" for `/cricket/leagues/8048`
  (2026-12-03). Use the Site v2 cricket wrappers (`espn_cricket_scoreboard` and the rest). (#1490)
- **ESPN:** the Site v2 team routes `espn_<league>_team_record`, `_team_injuries`, `_team_news`,
  `_team_transactions`, `_team_leaders` and `_team_history` warn `DeprecationWarning` (removed in
  0.4.0): ESPN answers them with an empty object. Each warning names the league feed to use. (#1224)
- **NBA / WNBA:** `darko_filtered_skill`, `darko_projected_rating` and `darko_projected_sd` from the
  player-impact loaders are deprecated aliases of the `boban_*` columns, still returned, without a warning,
  and removed in 0.4.0; move to `boban_*`. (#1100)
- **NBA / WNBA:** the Cleaning the Glass flags from `add_play_context`, `add_transition`, `flag_garbage_time` and
  `wnba_play_context` are now `is_transition_ctg` and `is_garbage_time_ctg`. The old `is_transition` and
  `is_garbage_time` columns stay as deprecated copies until 0.4.0; move reads to `*_ctg`. (#1132)

### Fixed

- **Basketball free throws:** read by play type, so college feeds marking every free throw `shooting_play` false (332
  MBB, 322 WBB 2024-25 games) change the offense, open no window between free throws, and keep their FTA and the
  players' free-throw points in the splits. (#1430)
- **Basketball game splits:** `team_game_splits` / `player_game_splits` no longer count a missed heave ("Heave
  Jump Shot") in `fga`, `fg3a` or the zone attempts, as the official box doesn't. NBA split FGA / 3PA now
  match the box on all 8 2026-11-17/18 games, up from 4. (#1246)
- **Basketball game state:** a men's college `is_foul_to_give` uses the 35-second shot clock through 2014-15
  (`mens_college_shot_clock`, by the ESPN summary's season or the stats.ncaa.org page's date), and the flag
  descriptions keep each league's notes on its own table. (#1597)
- **Basketball play-by-play:** the NBA / WNBA / MBB / WBB release builders (`helper_<lg>_play_by_play`) read the
  betting line from `pickcenter` when the stored per-play keys say there is none, as newer captures do (MBB 401808271:
  TENN -5.5, was null). A stored available line is kept; no spread anywhere stays null. Fixes #1088. (#1097)
- **Basketball possessions:** a possession ends with its period, so a play before a period's first offense-naming play
  (a technical free throw) no longer counts as a second-chance point of the previous period's possession. (#1430)
- **Basketball schedules:** `load_{nba,wnba,mbb,wbb}_schedule` describe `home_score`, `away_score` and the
  `status_type_*` columns as ESPN's values passed through unchanged, not as play-time scores. (#1042)
- **Basketball second chance:** a stretch the feed wrote with the sides swapped is put back before `sc_pts`. (#1431)
- **Basketball second chance:** the `*_second_chance_*` functions, `team_game_splits` / `player_game_splits` and
  `game_page_tables` drop rows without a `game_id` (null, NaN or blank) with one `UserWarning`, as the game story
  does, instead of counting them as a zero-count game or raising. (#1424)
- **Basketball splits:** a possession scores the rise of the offense's kept score, so a stale ESPN row no longer
  loses `team_game_splits` points (`second_chance_pts` below `sc_pts`, negative `non_possession_points`). (#1431)
- **Basketball:** `add_epv` refuses states built on another transition window than its booster: `epv_states` now
  records the window as `transition_seconds`, so 8-second pro states can no longer score on the 10-second college
  booster without an error. (#1232)
- **Basketball:** `helper_{nba,wnba,mbb,wbb}_pbp` parse an ESPN live summary, which has no `article`,
  `predictor` or `espnWP`, as empty; the source contract (version 2) no longer requires those keys. (#1135)
- **Basketball:** `load_wbb_player_season_stats` starts at 2010; `load_mbb_pbp` / `_player_boxscore` / `_team_boxscore`
  and `load_wnba_team_boxscore` at 2003; `load_wbb_pbp` / `_player_boxscore` / `_team_boxscore` at 2004. (#1183)
- **Basketball:** `load_wbb_ratings` and `load_nba_player_impact` start at their first published season; the filled
  WBB/WNBA hole notes are gone and `load_mbb_pbp` (2004-2005) / `load_mbb_officials` (2010) name their holes. (#1183)
- **Basketball:** `mbb_player_war(2014)` no longer raises "stints' possessions differ from their game rows". A box
  row with minutes but no athlete (one per league in 2014) is now dropped from both the player-seasons and the WAR
  game rows, never kept as a nameless player. (#1119)
- **Basketball:** `nba_possession_rate_rows` gives WNBA 1997-2005 games their two 20-minute halves, so the clutch
  window reaches the 2nd half and each half's first possession starts at 20:00, not 10:00. (#1111)
- **Basketball:** `nba_pregame_projections` drops ESPN schedule rows labeled with another season, so the 1998-99
  lockout games the release files under both 1999 and 2000 no longer break the NBA 1999 / 2000 `rated_priors` (#1231)
- **Basketball:** `nba_season_sim` failed on the live 2026-27 season until December: the release lists the
  NBA Cup knockout games with TBD teams (`team_id` 0), and those games are now left out. (#1081)
- **Basketball:** a 2026-27 `nba_season_sim` before December projected each team over ~80 games: the TBD NBA Cup
  slots are now played against a league-average opponent at a neutral site, so every record sums to 82. (#1084)
- **Basketball:** a free throw's `game_stints` box counts follow its points onto the lineup at the foul, so a
  substitution recorded between the foul and the free throw no longer drops them (2025-26 NBA: 47 of 48). (#1268)
- **Basketball:** a free throw's foul is its own in every lineup and stint builder, EPV and college lineup seasons
  included: an earlier period's only while no clock has run in its period, and the one logged after it at the
  same clock reading when the latest is at another (2025-26 NBA: 56 free throws). (#1268)
- **Basketball:** a held ball that opens a possession at a team rebound's clock (a tie-up on the rebound), or after
  no hand-over, starts it `after_jump_ball`, clocked from the jump, not `after_other_dead_ball`. (#1595)
- **Basketball:** a pro game played in halves (the WNBA through 2005) times the foul to give against its 30-second
  shot clock, not the NBA's 24; its penalty keeps the pro rule per half, with no fourth-foul rule in overtime, as the
  2002 release's `PN` shows. (#1593)
- **Basketball:** a team rebound that alone wins a miss (out of bounds, an inbound) now starts the next possession
  as `after_other_dead_ball`, as the stats.nba.com engine types it, no longer transition; a miss a player's
  rebound won stays `after_def_rebound`. (#1592)
- **Basketball:** EPV start labels now count a score the team made on defense (a technical free throw, say) where the
  possessions release credits it, so they match the release's `points` (233 NBA 2024-25 and 39 WNBA 2025 possessions
  were short); the NBA and WNBA EPV boosters are refit on them. (#1220)
- **Basketball:** league-average rows drop a null season, and the docstrings describe `n` as the cohort count;
  five NBA examples import polars, and two returns descriptions are corrected. (#1082)
- **Basketball:** Live NBA, WNBA, MBB, and WBB game pages retain available team and player box-score rows
  when ESPN sends incomplete box scores. (#1129)
- **Basketball:** NBA, WNBA, MBB, and WBB game pages preserve play-by-play when ESPN box scores are unavailable. (#1128)
- **Basketball:** the ESPN pbp roles read pre-2014 labels by their text: a college or WNBA "Foul Turnover" is a foul
  or a turnover as its text says, and the WBB 2010-13 "PersonalBlock" row is the blocked shot (in the NBA and WNBA it
  stays a blocking foul). (#1524)
- **Basketball:** the factor-point column descriptions say what nulls a lineup part (a side with no possessions, not
  college clutch) and that `ft_pts` is the remainder part; they had it as plain free-throw points. (#1294)
- **Basketball:** the NBA / WNBA on/off rank gates (`ON_OFF_MIN_N`) are refit on the listed-games span: NBA
  `def_rtg_diff` 3,900 -> 4,000 and `net_rtg_diff` 7,100 -> 7,300, WNBA `off_rtg_diff` 750 -> 780; the on-court gates
  are unchanged (BB-D5). (#1243)
- **Basketball:** the NBA / WNBA on/off span opens at a player's first game listed for the team (box-score DNPs and
  inactive lists), not his debut, and closes at his last listed game. Off-court net-rating miss against stats.nba.com:
  0.40 -> 0.26 for 44 full-season players, 1.27 -> 0.59 for 26 traded / signed / waived (BB-D5). (#1240)
- **Basketball:** the parity harness's free-throw order gate matches ESPN's college `MadeFreeThrow` rows (it
  saw only technicals there), and a mismatch count within its bound no longer reads as a breach. (#1169)
- **Basketball:** the pbp descriptor flags link a block or steal in the frame's `order_index` order when it has one (the
  `order_repairs` / `v3_placement` order), not ESPN's `game_play_number`. (#1528)
- **Basketball:** the release loaders' season floors match each release's first published season after the 2026-11-13
  backfills: `load_mbb_player_season_stats` 2003; `load_nba_game_rosters`, `_officials`, `_team_season_stats` 1994;
  `load_wnba_team_season_stats` 1997; `load_wbb_standings` 2001; `load_wnba_player_core` 2002. (#1183)
- **Basketball:** the WNBA `functools.partial` bindings (`wnba_team_clutch`, `wnba_player_props`,
  `wnba_team_ratings`, the six `wnba_game_predict` ones) show `league_id='10'` in their signatures. (#1082)
- **Basketball:** the WNBA game impact box gives 1997-2005 games their two 20-minute halves; each
  half's first action counted from 10 minutes, cutting a team's minutes to about half the game. (#1108)
- **Basketball:** v3 reads a made free throw from the score it stamps (`shot_result` is empty on free throws), so
  `after_made_ft` starts are typed and transition-eligible; legacy-dialect `"0"`/`"0"` rows carry no score, so the
  running score no longer drops to zero mid-game. (#1592)
- **CFB (stats.ncaa.org):** kick returners and kickers are read after an onside kickoff, an unnamed kicker or a 1-yard
  or negative kick; a nickname after any player and a curly apostrophe no longer stop or cut a name. Validation now
  checks the NCAA kickoff and punt returners (2025: 6,353 and 3,538 returns, 4 unnamed). (#1603)
- **CFB / NFL play-by-play:** `pass_depth` / `pass_direction` read only ESPN's charted-pass phrase: the old match
  dropped NFL incompletions ending on the direction (5,437 in 2006-25) and charted 16,645 scrambles. ESPN's "deep"
  is 20+ air yards in college and 16+ in the NFL, not 12+. (#1355)
- **CFB / NFL:** `field_goal_result` is `blocked` when the play text says the kick was blocked, not only its type
  (2004-13 CFB types a block "Field Goal Missed"); the special-teams box counts a blocked field goal with no named
  blocker and credits the block to the team that did not kick. Rebuild the `usage_st_*` seasons to pick it up. (#1536)
- **CFB / NFL:** a kick a penalty wiped out is no attempt, no scrimmage play and has no `field_goal_result` (also when
  ESPN files the foul on the next row), and a block ESPN types "Field Goal Good" is not made. (#1556)
- **CFB / Yahoo:** `yahoo_cfb_teams`, `yahoo_cfb_scoreboard` and `yahoo_cfb_boxscore` read shangrila (Yahoo's
  editorial feed 404s since 2026-11-20): new scoreboard columns, lineup-only box, null `yahoo_global_game_id`.
  `cfb_schedule_crosswalk` raises when every Yahoo week is empty or 404. (#1250)
- **CFB box score:** a player ESPN spells two ways in one game ("Noah Kim" / "N. Kim") is one passer, rusher or
  receiver row, with one xQBR, as the NFL box already does. (#1042)
- **CFB pbp (2025 on):** ESPN's `fumbler` fills `fumble_player_id` only where the play text agrees (same surname: ESPN's
  id, the text's name), or where the text names no fumbler and ESPN's fumbler is not also its recoverer. (#1443)
- **CFB pbp (2025 on):** ESPN's `recoverer` copy of the fumbler is dropped when the text's first "recovered by ... #NN"
  names someone else (or the play is `Fumble Recovery (Opponent)`); real self-recoveries keep ESPN's id. (#1443)
- **CFB pbp:** `fumble_player_name` is the fumbler the text names: no `Yd` from "61 Yd Fumble Return", no team
  from 2004's "Cougars fumble by Michael Bumpus (WSU)", no returner, no overturned replay call; stats.ncaa's "to
  the MSU03 fumbled by #10 T.Green" names T.Green (3,351 of 46,272 published fumble rows). (#1052)
- **CFB pbp:** a kickoff fair-caught beyond the receiver's 25 is dead at the spot (Rule 6-5-1), not a touchback at
  the 25; the 2025 feed's wrong end on such a catch now takes the spot the next snap confirms. (#1054)
- **CFB pbp:** an "illegal fair catch signal" foul on a kickoff is no longer read as a fair catch: no touchback at
  the 25, and the stated return yards are kept. (#1054)
- **CFB pbp:** the recovered-by capture anchors on the jersey: a full name is never cut, a team ("NC St.") is never
  the player; a 2025 completed pass's fumbler filed as the passer is dropped. (#1443)
- **CFB play frame:** a run that drew the offense's foul enforced behind its end is credited to the spot of the
  foul (`yds_rushed`), as ESPN's box and the NFL processor do, from the credited yards the 2025+ vendor text
  writes in parentheses. (#1545)
- **CFB play-by-play:** `pos_score_pts` is the points scored on the play, signed for the possessing team (a defensive
  touchdown or a safety is negative). It was the move in the running margin, so a feed score that dipped to 0 and came
  back read values such as 14, 21 or -70. `pos_score_diff_end` and EPA/WPA are unchanged. Fixes #1089. (#1096)
- **CFB play-by-play:** feeds that number every overtime 5 count timeouts per overtime period (from drive pairs),
  so a team's OT3 timeout no longer reads as already spent. (#1042)
- **CFB play-by-play:** from the 2025 season one timeout covers the third overtime to the end of the game (NCAA
  Rule 3-1-3-h as amended 2025-04-16); earlier seasons keep one per overtime period. (#1053)
- **CFB play-by-play:** overtime timeout windows count each drive once, and only a drive with an overtime snap, so
  interleaved rows (401754372) or a timeout filed under a regulation drive (401760426) no longer open a phantom
  overtime period. (#1053)
- **CFB, NFL (Fox):** a lost fumble with no next snap ends with the recovering team where the play ends, not with
  the offense (2026: 14 CFB and 3 NFL game-final rows). (#1601)
- **CFB:** `cfb_adjusted_epa`, `cfb_adjusted_epa_by_game`, `cfb_adjusted_epa_ledger` and `cfb_ratings` keep a game a
  team defended but ran no kept play in (e.g. an option team on pass plays alone); they dropped it. `method="pre598"`
  still drops it. No all-downs season 2004-2026 has such a game, so published numbers do not move. (#1377)
- **CFB:** `cfb_compute_results()` gives a game whose `neutral` flag is null the home edge, as cfbseedR does;
  it used to treat it as neutral. (#1260)
- **CFB:** `cfb_predict_games(model="hierarchical")` refuses a game before the fit's season and slot (its result may be
  in the fit) or with a null slot, read from `games`' `season` / `week` / `season_type`; without them it warns. (#1379)
- **CFB:** `cfb_resume` prices its reference teams (`wins_above_bubble`, `sos_<ref>_*`, `record_difficulty_*`, win/loss
  quality, `expected_wins`) with `predict_margin`'s games-played slope when the ratings carry `games` (flat otherwise);
  the flat slope put the 2026 12th-best team 11.7 points above average, not 14.4, inflating weak schedules' WAB. (#1452)
- **CFB:** `cfb_simulations()` accepts `cfb_games_from_schedule()` output as is: the title-game and playoff rows
  it generates no longer raise a polars `ShapeError` when the input carries `home_points`/`away_points`. (#1315)
- **CFB:** `cfb_simulations` `first_round_bye` counts the bracket's real byes for any field size (it assumed four),
  and a division-format conference's ineligible division winner hands its berth to its own division. (#1058)
- **CFB:** `cfb_standings()` leaves a same-conference game out of the conference standings when its new optional
  `conf_game` is `False`, which `cfb_games_from_schedule()` carries from `conference_game`, so the Pac-12's 2026
  Flex Week and Mountain West non-conference meetings stay out of the conference record. (#1315)
- **CFB:** `cfb_standings()` restarts the conference tiebreak procedure at rung 1 whenever a rung
  eliminates teams, as the Big 12 and SEC policies require, so a tie cut to two is decided by the
  two-team rule instead of the next rung down. (#1130)
- **CFB:** `cfb_standings()`'s MAC cascade no longer stops at SportSource: the 2024 order applies through 2024,
  and from 2025 SportSource follows common opponents, then order of finish and opponents' win pct. (#1145)
- **CFB:** `cfb_standings()`'s SEC, Big Ten, ACC and Big 12 order-of-finish tiebreaker compares only
  opponents every tied team played, as those policies require; the Sun Belt rung is unchanged. (#1140)
- **CFB:** `cfb_standings(playoff_seeds=)`, `cfb_playoff_seeds()` and `cfb_simulations()` never CFP-seed a team whose
  `division` is not FBS (any case, ends trimmed; null eligible), as cfbseedR does; with `rankings`, Notre Dame's bid
  reads its committee rank, and a sim with no FBS team left raises. (#1445)
- **CFB:** `cfb_standings` / `cfb_simulations` join float team ids as integers (`87.0` is team `"87"`), and raise
  on duplicate team rows in `rankings` / `tiebreaker_data` instead of duplicating standings rows. (#1058)
- **CFB:** `CFBPlayProcess` drops the copies a live ESPN feed's snapshots left inside a drive (the whole drive or one
  play refiled under new ids), before the corrupt-game check. Four 2009-2015 games over 500 rows came back unenriched,
  and 709 games carried 11,893 duplicate plays (302820058: 400 rows for 166 plays). (#1036)
- **CFB:** `CFBPlayProcess` keeps the roster it fetches as `game_roster`, so the usage box gets positions and
  tacklers' teams from it. (#1034)
- **CFB:** `CFBPlayProcess` reads its game roster from the competitors and team-roster pages (3 requests for a
  current game; an older game's unnamed entries fetch only those athletes) instead of `espn_cfb_game_rosters`'
  one Core v2 request per athlete (~230 a game), which held every worker of GOP's API under throttling. (#1034)
- **CFB:** `stuffed_run` (0 or fewer yards) and `stopped_run` (2 or fewer) gate on `rush`, not the play type, kneels
  still excluded: a loss on a carry ESPN types as a fumble recovery or a safety is now a stuff. (#1288)
- **CFB:** a 2021-24 run whose foul is enforced behind its end is credited to the spot of the foul, read from
  ESPN's yard lines, as ESPN's box credits it (rusher-games matching the box: 185 → 205 of 245). Its rush metrics
  (line yards, highlight and opportunity runs) follow the credited yards; EPA and the penalty counterfactual keep
  the full gain. Seasons before 2021 keep the full gain. (#1564)
- **CFB:** a failed go-for-it or a touchdown on fourth down now hands the new offense the opposite
  `pos_team_receives_2H_kickoff` in the first half; it was always 0, biasing first-half `go_boost` and
  `fourth_down_recommendation` toward going for it on the retrained WP models. (#1449)
- **CFB:** a game whose ESPN header has no `week` processes, with `week` `None`; both pipelines raised
  `KeyError('week')`. A null `week` or `season` now gives an Int32 plays column, not dtype Null. (#1607)
- **CFB:** a one-provider pickcenter line replaces the default odds when the core odds request fails, participant
  athlete ids survive a missing roster, and `cfb_pbp_disk()` accepts a summary saved verbatim from ESPN. Failed
  participant, usage-box and roster fetches log a warning. (#1398)
- **CFB:** a pass or sack that ESPN typed "Rush" ("Andrew Luck pass complete to Drew Terrell for 29
  yards, fumbled, ...", "Tobias Oliver sacked by ...") takes the pass, incompletion, interception or
  sack type its text names: 36 rows in the 2004-26 releases counted as carries. (#1258)
- **CFB:** a play whose text carries both a run and a pass is never both: unreviewed, it is the play the text names
  first; reviewed, the ruling decides. A completion ESPN typed "Penalty" that stood, or a touchdown retyped
  "Passing Touchdown", is a pass, with its attempt and target. (#1618)
- **CFB:** a play's penalty effect (`penalty_no_play`, `penalty_1st_conv`, `penalty_enforcement`) reads its own
  ruling, so a touchdown's appended try or a review's reversed call no longer wipes it or awards a first down. (#1573)
- **CFB:** a run ESPN types "Penalty" and a catch enforced short of its end are credited to the spot of the foul, the
  rush metrics sum to the credited yards, and a penalty named for out of bounds is no kick out of bounds. (#1556)
- **CFB:** a run typed "Penalty" counts in the rusher box only, never in the team's plays, yards or first downs, and
  a pre-snap foul (offside, false start, delay of game) is no run. (#1556)
- **CFB:** a snap at ESPN's no-down sentinel (-1) or a negative distance takes the previous play's end state at
  its spot; failing that, 1st & 10, but a later down keeps a null distance (and null `standard_down` /
  `passing_down`), its "1st down" text still converting the series. (#1618)
- **CFB:** a snap ESPN ruled NO PLAY but typed as a play is no rush, pass, catch, target, sack or scrimmage play and
  gains nothing, as its `Penalty`-typed siblings. (#1573)
- **CFB:** a snap whose ESPN end yard line is off the field, and a returned fumble left at the fumble spot, now
  end where the next snap starts (401856886: EPA -7.02 -> +1.67 and -1.47 -> -7.29). (#1290)
- **CFB:** a touchdown or fumble that replay reversed no longer counts: the play is read from the
  ruling that stood, not ESPN's "(Original Play: ...)" account, and keeps no touchdown type (95
  rows in the 2004-26 releases booked six points, 96 a fumble). (#1257)
- **CFB:** a two-point rush (failed or not) is no longer `scoring_play`, matching cfbfastR's taxonomy;
  EPA and WP are unchanged. (#1429)
- **CFB:** about 275 runs and passes (2004-26) ESPN filed at down 0 or the 0/100 get a spot from the text, the drive's
  last snap or the touchback, and a down where one is recoverable (17 stay null); the snap-state checks skip ESPN's
  "End of OT" and "X ball on Y 25" notes typed as plays. 401761632's overtime touchdown keeps its WPA. (#1628)
- **CFB:** Conference USA keeps its 2024 cascade (CFP clause, composite, APR) through 2024; from 2025 it uses
  common opponents, a common-opponent descent, average computer ranking and opponents' win pct. (#1146)
- **CFB:** ESPN's blank period-0 rows are dropped, and a period-0 play with text takes its neighbor's period; a
  period clock past 15:00 reads 15:00. (#1618)
- **CFB:** on a lateral, the catch, carry or return is credited to the player who made it, not to
  the lateral's recipient whom ESPN's participants name (26 of 26 lateral receptions in 2026). (#1257)
- **CFB:** the default model cache is keyed by the tag (`~/.cache/sportsdataverse/cfb_models/cfb_model_artifacts/`),
  so a copy cached from the old tag is not reused; `SDV_PY_CFB_MODEL_DIR` is still read as `<dir>/fd_model.ubj`. (#1178)
- **CFB:** the fourth-down `fg_make_prob` is float64, not the booster's float32, so the 0.9 clamp and `fg_wp`'s
  `(1 - fg_make_prob)` no longer round in float32 (about 3e-6 points of `go_boost`); cfbfastR now matches to
  1e-6. (#1468)
- **CFB:** the fourth-down model's trimmed-install fallback now downloads `fd_model.ubj` from `cfb_model_artifacts`, the
  bundled model cfbfastR reads, not the retired, older `espn_cfb_model_artifacts` copy (sha256 `59e937ab` vs
  `31db81a0`). Installs with the bundled model are unchanged. (#1178)
- **CFB:** the NCAA parser's `fair_catch` no longer reads an "illegal fair catch signal" penalty on a returned kick
  as a fair catch (10 kicks, 2013-2026). (#1608)
- **CFB:** the passer is read behind 2005's lead clauses ("TEAM drive start at ...", "1st and 10, ", "clock
  04:00, ", "End of 1st half, ", "Fake punt, ") and 2021's doubled "pass incomplete pass complete"; a name holding
  "kneel" ("Mckneely-Harris", "Kneeland") no longer makes a run a kneel-down. (#1618)
- **CFB:** the real 2025 title-game pairs now match: ACC Virginia / Duke (was Georgia Tech), SEC
  Alabama / Georgia (was Georgia / Ole Miss). (#1140)
- **CFB:** the returns tables of `load_cfb_model_pbp`, `load_cfb_team_summaries` and its weekly twin list the
  columns the releases publish (the passer / rusher / receiver ids and names, `paper_index_wins`); model pbp
  ids are Int64. (#1606)
- **CFB:** the source dispatcher returns a game the processor won't model (no plays, or a final with too few or too
  many), with `plays_frame` None; it raised `AttributeError` reading a frame `CFBPlayProcess` never set. (#1607)
- **CFB:** xQBR's weighted EPA means leave out plays with no EPA, as cfbfastR does; a play with a weight
  but no EPA counted as an EPA of 0. (#1429)
- **Codegen:** the autodoc schema capture's per-call timeout (`SDV_AUTODOC_CALL_TIMEOUT`) now holds on Windows
  and off the main thread too. It needed SIGALRM, so there one hung call stalled the whole capture; it now stops
  waiting for that call on a daemon thread and moves on. (#1324)
- **Codegen:** the docs render parses each schema file once and uses libyaml's loader when PyYAML has it, cutting the
  YAML loads per render by half and `generate.py --check` by about a third. (#1404)
- **Codegen:** the drift hooks fire on every codegen input (the `tools/codegen/*.yaml` files, the changelog renderer
  and, at pre-push, the package's docstrings), and `--check` fails on a subpackage outside the coverage gates, a stale
  top-level docs directory, and maintainer-only text in the changelog pages. (#1404)
- **College baseball:** the stats.ncaa.org pbp parser counts runs printed as the runner's name instead of "scored",
  "advanced to home", and any runner clause with ", scored" ("advanced from second base, scored on ..."): 1,627 more
  released games reconcile to the linescore final 2012-2026. (#1356)
- **College baseball:** the stats.ncaa.org pbp parser finds runner clauses in every page format (run-on and
  colon-separated pages before 2022), so `runs_scored`, `scoring_runners`, `runners_advanced` and runner outs
  reconcile to the final in 94-99% of games 2012-2026, up from 0-73%. (#1333)
- **College baseball:** the stats.ncaa.org pbp parser reads present-tense pages ("Brown scores", "Simon homers",
  2020-2024), whose rows all parsed as zero runs; past-tense pages are unchanged. (#1368)
- **College basketball:** `mbb_strength_of_schedule` and `mbb_bracketology` (and the `wbb_` shims)
  failed on every real season with an Int32-vs-String team-id join; ids are now normalized (#1079)
- **College basketball:** box possessions weigh a free throw 0.475, not the pros' 0.44, in the game page rates,
  official season pace and four-factor points; a harness check flags possession-table games with more than four
  zero-length phantom possessions. (#1286)
- **College basketball:** conference-tournament finals in the 2023-and-earlier ESPN releases (no `TRNMNT` type) are
  found by their note, so a barred champion passes the auto-bid on; with both finalists barred it goes to the best
  eligible conference record. (#1125)
- **College basketball:** the season sim scores each résumé on the same teams as `season_bracketology`, so with nothing
  left to play its field and seeds are bracketology's exactly; near-tied teams could swap seed lines before. (#1348)
- **College basketball:** the women's quads use the women's NET ranges, and bracketology no longer
  reads the end-of-season standings for an as-of auto-bid (#1079)
- **College team stats:** the team statistics are ESPN's whole season (Core v2 season type 0), not the site
  endpoint's regular season: Duke 2025-26 read 973 field goals over 34 games, now 1,079 over 38. (#1201)
- **Cricket:** the ESPN cricket wrappers' docstring examples and the cricket tutorial name the IPL (`8048`), not the
  soccer slug `eng.1`, which Site v2 answers with no data. (#1487)
- **Crosswalk history:** a per-game fetch that fails on two runs (while the host answers other games) is recorded in
  `_missing.tsv`, and a retry of an already-failed game does not count toward the 10-in-a-row stop. (#1182)
- **Crosswalk history:** a per-game key that failed on three separate runs is recorded in `_missing.tsv` even when no
  later game in the run answers: a finished season's re-run requests only its broken games (Yahoo CFB 2020-10-24), so
  #1182's "a later game answered" rule never fired for them. `_failed.tsv` gets one line per failed run. (#1189)
- **Crosswalk history:** before, a run of broken games (Yahoo CFB 2020-10-24 answers HTTP 500 for every game) stopped
  every re-run at the same spot. (#1182)
- **Crosswalk history:** Fox CFB player names no longer take the team logo's alt text. (#1019)
- **Crosswalk history:** Yahoo CFB listings are fetched one date at a time (`dates=`): `leagueGameIdsByDate`
  ignores `startRange` / `endRange` for `ncaaf` and answered every range with the season's first 1,000 games. (#1019)
- **Crosswalks:** a Fox team without a logo is named from its stacked name, not "Default Logo". (#1535)
- **Crosswalks:** the alt-provider season parse takes Fox games from the stored scores-segment listings as
  well as the box scores, so a season Fox lists but never boxed (WBB 2019-2022) is no longer empty. Only
  finished games are taken from the listings, and a box row wins for a game in both. (#1535)
- **Crosswalks:** the Fox harvest fetches a box only for a played (`FINAL`) game, and the alt-provider season parse
  skips a stored empty box of a postponed, canceled or forfeited game (2,760 unplayed games dropped). (#1543)
- **Docs:** `nfl_qb_dropbacks.is_dropback` says a scramble counts as a dropback; the soccer player bridge and the
  `qb_layer_constants` ledger row cite their pre-registrations without an unresolvable commit. (#1369)
- **Docs:** a deprecated ESPN wrapper's summary line leads with "Deprecated, removed in 0.4.0" (and the
  replacement), as does a deprecated endpoint's docs-index row, so the reference index tables and the docs
  index mark it. An endpoint with no summary reads as its humanized name ("Season QBR week."). (#1503)
- **Docs:** returns tables for `nfl_qb_dropbacks`, `nfl_qb_values`, `nfl_expected_starters`, `nfl_qb_predict_games`,
  `cfb_adjusted_epa_ledger` and `load_mlb_chadwick_register`; pull requests now run the docs coverage gates. (#1352)
- **Docs:** returns tables for `nhl_goalie_saves`, `nhl_score_distribution`, `nhl_total_goals_distribution`;
  `minutes_exp` described on `nba_player_props` / `wnba_player_props`; 32 `pgatour_*` columns reworded. (#1302)
- **Docs:** returns tables show `Date`, `Datetime` and `List` columns as those types. They showed
  dates as `String` and lists as their inner type (`Int64`); the schema capture mapped them wrong.
  `Struct` columns now always show as `String` and `Decimal` columns as `Float64`. (#1321)
- **Docs:** the CFB Python <-> R table links the renamed cfbfastR loaders (`load_espn_cfb_*`). (#1429)
- **Docs:** the MLB and NHL parser docstrings name the `mlb_*()` / `nhl_*()` wrappers they parse (they said
  `mlb_api_*()` / `nhl_web_*()`), and docstrings and fixture READMEs no longer cite files that moved or were never
  committed. (#1345)
- **Docs:** the playoff-series and tournament-run returns tables describe their id, wins and losses columns, and
  `add_shot_make_prob` documents its returns table (the play-by-play columns plus `xfg`). (#1338)
- **Docs:** the soccer-only note on `season_type_leaders` (season type 1, not 2) now appears only in
  the soccer leagues' docstrings; it had been in every league's, cricket and the NBA included. (#1503)
- **ESPN:** `espn_<league>_player_career_stats`, `_player_eventlog` and `_season_type_leaders` parse to real rows,
  not an empty frame: one row per stat (`parse_athlete_career_stats`), per game (`parse_athlete_eventlog`) and per
  category and leader (`parse_core_leaders`, with `season` and `season_type`). (#1520, #1540)
- **ESPN:** `espn_<league>_players_index()` sends no `active` filter by default in the 30 league prefixes (29 ESPN
  leagues) whose Core v2 answers HTTP 400 "'active' query param not supported": soccer, the CFL, UFL, XFL, the WNBA,
  the G League, the NBL, FIBA, Olympic and summer-league basketball, and college baseball and softball. (#1526, #1540)
- **ESPN:** `espn_<league>_standings_core` returns the standings `$ref` ESPN answers; it was read
  with the Site v2 standings parser and returned no rows. (#1484)
- **ESPN:** `parse_athlete_gamelog` named every stat `stat_0..stat_13` and left `event_date`, `home_away` and the
  opponent columns null on every row: Web v3 keeps the stat names and each game's metadata at the payload's top
  level. (#1219)
- **ESPN:** an empty Core v2 list page is a zero-row frame with the wrapper's returns-table columns (`teams_core`,
  `player_injuries`, ...), not none; `player_injuries` is per league for NBA, NFL, MLB and NHL, the rest
  use the NBA table. (#1504)
- **ESPN:** each `espn_<league>_player_injuries` example names an athlete of that league; every
  league other than nba, nfl, nhl and mlb borrowed the NBA athlete 4873201. (#1502)
- **ESPN:** the eventlog example athlete is 3945274 (4239 answered 404), and the `injuries` returns table describes
  its rows as teams. (#1520, #1540)
- **Football / participants:** `espn_play_participants` no longer panics in polars 2.0 when the athlete
  lookup is empty. The long frame keeps `String` columns, so the empty-list `fill_null` never sees a
  `List(Null)` column. The panic got past `except Exception` and killed the GOP API worker. (#1251)
- **Football sources:** a CBS, Fox, NCAA or Yahoo game id missing from an id-map row (NaN or `pandas.NA`) falls
  through to the next source instead of fetching game "nan". (#1042)
- **Football:** `add_possession_flags` reads an optional input that is present but all-null in another dtype (the CBS
  adapter's Float64 `wallclock`) as missing instead of raising `SchemaError`, so CBS-sourced CFB games process
  again. (#1565)
- **Football:** `KNOWN_LOSSY` adds CBS NFL `no_huddle` / `hurry_up` and CBS CFB `shotgun` / `no_huddle`. (#1584)
- **Football:** `KNOWN_LOSSY` lists what the Shield adapter really loses (air yards, YAC, CP, the wallclock and the
  ids), and Fox CFB / NFL declare `shotgun` and `no_huddle`, which their text never writes. (#1583)
- **Football:** a Fox spike sent without its PASS event ("GT spikes the ball.", 17 CFB rows 2018-2026) is an
  incompletion, not an End Period row. (#1585)
- **Football:** a spike in the Fox, CBS CFB and Yahoo CFB adapters' words ("X spikes the ball.", "X spiked the
  ball") now sets `qb_spike` and names its passer, and a Fox spike is an incompletion, not a completion. (#1583)
- **Football:** Fox's foul wording now moves the enforced yards: the accepted foul's own "N yards, accepted" is
  read first (a half-distance face mask is 4; a declined foul listed first no longer leads), and Fox's accepted
  fouls feed the NFL first-down-by-penalty rules, side suffix ("/ Defense") included. (#1586)
- **Football:** tendencies count fourth-down decisions with Game on Paper's rule: a kick that stood counts despite a
  return flag, a non-kick snap a defensive foul made a first down is a go, kneels are out, agreement needs the exact
  call; 2025 NFL 3,975 -> 4,017. Published 2025-26 assets are rebuilt; earlier seasons keep the old rule. (#1609)
- **Fox (CFB, NFL):** a call the replay or a challenge overturned is typed from the ruling, not the call (2026: 640 CFB,
  160 NFL rows), in ESPN's text form ("CALL OVERTURNED. (Original Play: ...)" / "REVERSED."). 443 CFB rows matched to
  ESPN: wrong types 66 -> 39, wrong yards 103 -> 67. (#1599)
- **G League:** both repairs also run on G League v3 payloads; their effect there is not measured. (#1498)
- **Game story:** a football game's first play row counts as a score only when its type is one, and a game whose plays
  stop before the fourth quarter short of its final (or carry no period) is dropped with a `UserWarning`. (#1464)
- **Game story:** rows without a `game_id` are dropped with one warning instead of becoming a game of their own, and
  every multi-key sort keeps input order on ties. (#1388)
- **Game story:** the football moment (`cfb_game_story` / `nfl_game_story`) skips timeout rows, plays before the
  first snap that don't score (the pregame step), and, where both WP columns exist, non-scoring plays whose
  `home_wp_after` sits over 0.05 (0.15 across a timeout) from the next play's `home_wp_before` in the period. (#1457)
- **Game story:** without win probability, the `deciding_score` moment is the winner's first score after it was last
  level or behind; an earlier lead the other side later tied or overturned is no longer picked (released NBA
  401616465 and WBB 401724564, whose running scores dip on stale rows). (#1388)
- **Golf:** `parse_golf_leaderboard` adds `player_status_abbr` (`WD` / `DQ` / `CUT` / `F`; ESPN files WD and DQ under
  `STATUS_CUT`) and `playoff`, and `thru` counts holes completed (it read the last hole played, wrong on a split-tee
  start and null on LIV). (#1342)
- **Golf:** a 204 from the PGA TOUR API gives `pgatour_*` an empty answer, and a 200 without the
  operation's `data` raises `AssetFetchError` (both raised `NoDataError`); `pgatour_schedule` / `pgatour_tour_cup` type
  `season` as integer. (#1302)
- **Golf:** the `espn_golf_team_schedule` / `espn_golf_team_core` examples use a TGL team (pga answers HTTP 400), and
  `parse_pgatour_schedule_years` returns no row for an entry without a season. (#1332)
- **Hockey / basketball:** every season-keyed SHL and Basketligaen call failed ("no ssgt directory in the body",
  "0 ssgts in the body"): both sites renamed the `/statistics-v2/layout-info` key `seasonSeriesGameTypeTeams` to
  `originalSeasonSeriesGameTypeTeams`. The new key is read now, with the old one as a fallback. (#1083)
- **HTTP layer:** an unencodable JSON body is an immediate `ValueError`, not 16 retries;
  `_transport_errors` and the European hockey senders redact the error they chain, and honor an HTTP-date
  `Retry-After`; `no_espn_data` no longer decodes bodies over 4 KB to look for ESPN's `code: 404`. (#1403)
- **HTTP:** a 403 from `site.api.espn.com` is tried once, with no wait, on `site.web.api.espn.com` (and the
  reverse), which serves the same JSON; the refusing host is skipped for 30 minutes, and `SDV_PY_ESPN_TWIN=0` turns
  it off. Since 2026-12-02 `site.api` refuses DigitalOcean IPs. (#1476)
- **Lacrosse:** every `espn_lacrosse_*` example runs as written: real PLL / college event, team, group and franchise
  ids, and the college-only routes (rankings, weekly rankings, group children) name a college league. (#1301)
- **MBB / NBA:** the team-ratings and win-probability models turn ids into text through Int64, so a float-origin
  id can never become `"401….0"`. (#1044)
- **MBB / WBB / WNBA:** a game with a missing or duplicated `order_index` keeps `game_play_number` order, and a
  frame without `order_index` comes out byte-identical; released pbp carries none yet. (#1493)
- **MBB / WBB / WNBA:** the season win-probability compile (`build_mbb_season_wp`, `build_wbb_season_wp`,
  `build_wnba_season_wp`) sorts and scores a game in `order_index` order when every row carries a distinct one,
  so the R1 / R2 repairs (`order_repairs=True`) and the WNBA v3 placement are no longer undone. (#1493)
- **MBB / WBB in-game WP:** refit on the NBA / WNBA contract, so it converges as the clock runs out (a 1-point
  lead read 0.68 at 0.1 s); `in_game_features` adds `margin_per_sqrt_sec` and `sqrt_sec_left_60`. Holdout 2026
  Brier MBB 0.1330 -> 0.1325, WBB 0.1215 -> 0.1205; release WP now scores overtime on the period clock. (#1104)
- **MBB / WBB:** `load_mbb_player_crosswalk` starts at 2004 and `load_wbb_player_crosswalk` at 2007, the first seasons
  the `mbb_crosswalk` / `wbb_crosswalk` tags publish (both contiguous to 2027). (#1194)
- **MBB / WBB:** `mbb_player_crosswalk` / `wbb_player_crosswalk` no longer fetch Torvik, whose 403 on a datacenter IP
  failed the build; they read only the ESPN and Fox team ids off the team crosswalk. (#1065)
- **MBB / WBB:** `ncaa_espn_team_crosswalk()` falls back to the bundled copy, with a warning, when the release asset's
  parquet footer cannot be decoded (pyarrow raises a bare `OSError` there); it used to raise. (#1365)
- **MBB / WBB:** `parse_ncaa_bb_game_pbp` lineups are now the five on the floor at each row: a sub applies at its own
  dead ball, not the next possession, and a placeholder sub no longer nulls a game's lineups (2026: 1.4% of points
  were off their scorer's five, now 0.004%). `event_lineups=False` keeps bigballR's. (#1271)
- **MBB / WBB:** the college in-game win probability now knows who has the ball: the boosters read the new
  `in_game_features` column `home_possession` in place of `home_has_ball`, which they never used. Better than the
  boosters it replaces on every 2026 and 2024 cell (log loss -0.0005 to -0.0007); NBA / WNBA unchanged. (#1459)
- **MBB / WBB:** the lineup walk follows NCAA Rule 3-6.2: a player's own sub moves past his own acts in one clock
  reading, each team is balanced to five, and an unlogged sub-in goes on at the last dead ball. (#1271)
- **MBB / WBB:** the player and schedule crosswalk returns tables gain `ncaa_player_id` / `ncaa_contest_id` (String;
  null before the 2009-10 season), the stats.ncaa.org ids the producers now publish. (#1194)
- **MBB / WBB:** the stats.ncaa.org play-by-play retry of an empty scrape re-fetches instead of re-reading the cached
  page, and a page is written to the cache atomically, so a killed run cannot leave a truncated page. (#1406)
- **MBB/WBB:** `ncaa_mbb_possessions` / `ncaa_wbb_possessions` give each possession the five on its first row again,
  so a dead-ball sub inside a possession no longer splits it into two rows now that pbp lineups are event-level, which
  broke the 1:1 joins in the college situational splits. (#1285)
- **MBB:** `espn_mbb_pbp` leaves a game with no betting line null (`gameSpread`, `homeFavorite`, `homeTeamSpread`,
  with `gameSpreadAvailable` False), hoopR's NA; it invented a 2.5-point home-favored spread (and a 142 total). (#1044)
- **MBB:** `load_mbb_shots` accepts every published season (2003, 2006 onward); its floor was 2025, so 20
  published seasons raised `SeasonNotFoundError`. 2004 and 2005 have no asset and are skipped with a warning. (#1044)
- **MBB:** `mbb_shot_quality`'s zone model takes the smaller `point_value` when a cell splits evenly between 2s and 3s:
  polars returns tied modes in no fixed order, so the pick could change between runs. (#1563)
- **MBB:** `mbb_team_crosswalk()` joins St. Thomas and LSU New Orleans to Torvik and KenPom (361 of 362 2026 ESPN
  teams, from 359) and St. Thomas to Fox; the alias tables drop stale St. Thomas targets and take 11 older
  Torvik/KenPom names from hoopR's `dict_hoopR.csv`. (#1051)
- **MBB:** `mbb_team_crosswalk(2027)` fills `kp_team` / `kp_conf`; the bundled KenPom team directory now carries
  the 2027 season, without which every 2027 `kp_*` team column was null. (#1253)
- **MBB:** `ncaa_pbp_shot_locations` treats a NaN chart time as missing and takes a Float64 `shot_value`.
  `ncaa_pbp_canonical` and `ncaa_possessions_canonical` read an empty-string ESPN team id as null and read a padded,
  `"12.0"` or Float64 id as R's `as.integer` does. (#1566)
- **MBB:** `ncaa_possessions_canonical` counts an offensive rebound filed under the other team's possession in the
  rebounder's (before it, or after it when that has no play of its own), after its own live miss: 1,632 more `oreb`
  and 1,381 more `is_second_chance` in MBB 2026, 81% of them tagged "2ndchance" by the play-by-play. (#1580)
- **MBB:** `ncaa_possessions_canonical`'s `dreb` counts the defense's team rebound after the offense's miss, as
  `oreb` counts the offense's, and a defensive rebound filed under the rebounder's next possession in the one it ended
  (other team, same period, with a miss). Pooled 2026 ORB% 0.312 -> 0.307 MBB, the team box 0.306. (#1578)
- **MLB:** `build_we_table` and `mlb_win_expectancy` keep one results row per game, so a suspended game listed on
  two dates no longer counts twice in win expectancy; `run_value` returns NaN for a state missing from the matrix,
  as for a null one (it scored 0.0). (#1293)
- **MLB:** `leverage_index` credits each state with the swing of the plate appearance that starts there (it used the
  one before it, so every game's first PA got a constant). The published `mlb_leverage_index` 2020-2026 tables were
  rebuilt with it, reading WE from one table pooled over the 2015-2026 regular seasons. (#1362)
- **MLB:** `pbp_base_out_states` starts each 2020+ extra half-inning with the automatic runner on 2nd (`"_2_"`)
  instead of bases empty, so RE24 and win expectancy stop counting those plate appearances as bases-empty; it is
  detected from the half's first plate appearance, and frames without those columns are unchanged. (#1262)
- **MLB:** `pitch_features` standardizes each pitcher on their regular-season pitches, or their postseason ones when
  they have none; spring training and exhibition pitches count only for a pitcher with neither. (#1621)
- **MLB:** a suspended game the schedule lists on two dates is collected once by `mlb_run_expectancy_matrix`, and
  `pbp_base_out_states` counts a plate appearance repeated in its input once; such games were counted twice in RE24
  and win expectancy. (#1281)
- **MLB:** the Savant-built model tables count one season type, chosen by Savant's `game_type`; the whole-year pull
  mixed in spring training, exhibitions, the All-Star Game and the postseason (2025 expected stats: 214,511 PA
  rebuilt with the old code, against 183,387 regular-season PA). (#1621)
- **Models:** the lifecycle checks no longer pass a zero-width no-op case, report a selection with no in-season
  cutoff instead of raising, and reject non-finite coefficient estimates. (#1326)
- **Models:** the retire rule's "two consecutive seasons" is documented as consecutive scored seasons, and the
  cfb `qbr_model` ledger row records its 2026 holdout. (#1326)
- **NBA / WNBA / G League possessions:** a defense `violation` row (a delay of game) no longer names the offense of
  an end-of-period group; the other team's heave does (4 NBA 2025-26 possessions). (#1134)
- **NBA / WNBA / G League possessions:** a missed free throw in pre-2017-18 pbp (its `"0"` score strings) is a
  miss, not a make; the engine's `ftm` ran about 6,000 points an NBA season over, and possessions split at
  missed last free throws. (#1123)
- **NBA / WNBA / G League possessions:** a rebound row that follows no miss no longer opens a possession for the
  team that just had the ball: a putback's rebound logged after it stays in the putback's possession, and a
  placeholder or post-steal rebound does not set the offense, so the next basket is not lost. (#1134)
- **NBA / WNBA / G League possessions:** a score by the defense inside the other team's possession (a technical
  free throw, or a basket a misplaced boundary puts there) is credited to the scorer's next possession; it was
  dropped, and 255 of 1,230 NBA 2025-26 games' possession points missed the final score. (#1131)
- **NBA / WNBA / G League stats:** `{nba,wnba,nbagl}_stats_playbyplayv3` return one row per action
  (`game_id`, `action_number`, `clock`, `person_id`, `description`, ...); they returned a `(0, 0)` frame. (#1396)
- **NBA / WNBA / G League stats:** the `SeasonHighs` / `CareerHighs` sets of `*_stats_playerprofilev2()` and
  `*_stats_playercareerstats()` name the value column `stat_value` in both API layouts; the older one (no
  `game_id`) came back as `stats_value`. (#1434)
- **NBA / WNBA archive crosswalks:** a name written in another word order matches (`match_method` `name_order`) when no
  other unmatched name in that game and team has the same words. ESPN's "Yang Hansen" is stats' "Hansen Yang", the one
  player who played in 2025-26 and 2026-27 with no `nba_player_id` in `nba_player_crosswalk`. (#1428)
- **NBA / WNBA game excitement:** `season_game_excitement(..., schedule=)` leaves out the All-Star games and
  Rising Stars the schedule marks (`type_abbreviation` `ALLSTAR` or a `notes_headline` naming one), so they
  no longer appear or take a `gei_rank`, and `gei_n` counts real games only. (#1172)
- **NBA / WNBA in-game WP:** the refit boosters converge as the clock runs out at a fixed lead (they were flat from
  60 s to 0.1 s, so `score_win_prob` jumped 30-60 points at the horn); `in_game_features` adds `margin_per_sqrt_sec`
  and `sqrt_sec_left_60`. Holdout Brier NBA 2026 0.152 -> 0.145, WNBA 2025 0.190 -> 0.165. (#1075)
- **NBA / WNBA stats:** `nba_stats_leagueseasonmatchups()` and `wnba_stats_leagueseasonmatchups()`
  return the league's matchups again; their team filters defaulted to `"0"`, which this endpoint
  reads as a team and answered with 0 rows. They now default to blank. (#1244)
- **NBA / WNBA:** `*_RAW_JSON_READONLY=0` or `false` no longer turns read-only on (only `1`, `true` and `yes`
  do), and an unpadded game id is stored in its own season folder, not `2001/`. (#1406)
- **NBA / WNBA:** `nba_player_props` / `wnba_player_props` add `minutes_exp`, summing to 240 / 200 per
  team, and a team with no ratings row yet (an expansion team's first game) gets the league pace instead
  of raising `KeyError`. (#1276)
- **NBA / WNBA:** `nba_player_props` / `wnba_player_props` project a traded player for his latest team (his
  latest game with positive minutes); the newest-first box logs handed him to his first team. (#1292)
- **NBA / WNBA:** `nba_war` documents its possessions as counted once, `(off_poss + def_poss) / 2`; the
  `player_impact` releases passed the sum, doubling every WAR (2025-26 NBA league total 1,582, not 791). (#1204)
- **NBA / WNBA:** the live adapter rounds team shooting percentages half up as ESPN does (34-80 is 43%,
  not 42%), and `KNOWN_LOSSY` lists the score, clock, steal and jersey gaps the wider corpus measured. (#1070)
- **NBA / WNBA:** the player props leave out ESPN's All-Star teams: an All-Star keeps his team after the break. (#1292)
- **NBA / WNBA:** the player props tell an All-Star team from a real one by its roster (every player also logs for
  another team), so an expansion team's first game is projected again, not dropped as an exhibition. (#1319)
- **NBA / WNBA:** the v3 play-by-play's `violation_type` labels a `Double Lane` violation `double_lane` (was
  null: 3,350 NBA and 495 WNBA published rows). (#1571)
- **NBA EPV:** `nba_epv_plays` / `_player_games` / `_lineup_games` / `_team_games` no longer score preseason
  games (`game_id` `001...`); the booster was already fitted on the regular season only. (#1600)
- **NBA game impact and EPV:** lineups join the pbp on its row key `(game_id, order_index)` when both releases come
  from one build; a null or misaligned one logs a warning and joins on `action_number`, as does a release without it.
  Output is unchanged (a pair shares its ten). `nba_season_compile.PIPELINE_VERSION` went
  to 8 (#1550 and the event-order fixes). (#1623)
- **NBA game page:** `team_game_rates` returns a null `orb_pct` when either team's offensive plus defensive
  rebounds differ from its total, as ESPN's 2002-2012 NBA boxes do. (#757, #1041)
- **NBA pbp:** `enhanced_pbp_from_payload` and `nba_v3_to_v2_pbp` strip `actionType` / `subType`. Eleven 2000-01
  payloads pad `actionType` to 40 characters, so every action was `"other"` (code `"0"`) and `build_possessions` saw
  one possession per period. A `subType` of `" "` (2011-13, WNBA 2001 and 2026) now reads `""`. (#1550)
- **NBA possessions:** home and away are the two different teams with the most rows filed under their own sides, ties
  to the smaller id; EPV uses the same rule. One Heat steal filed home made the Heat both teams in `0029600879`
  (1996-97 MIA @ CHH), so every possession went to them; no other published game is affected. (#1462)
- **NBA/WNBA canonical columns:** `nba_pbp_canonical` and `nba_possessions_canonical` rechunk their input, so a
  season concat of one chunk per game no longer panics under polars 2.0. (#1623)
- **NBA/WNBA legacy pbp:** `flag_garbage_time` (the CTG `is_garbage_time_ctg` flag) and `nba_v3_to_v2_pbp`'s
  `score` / `score_margin` / `team_leading` no longer fall back to 0-0 on the `"0"` score strings that
  pre-2017-18 feeds (WNBA: pre-2017) write on every non-scoring row; they keep the running score. (#1124)
- **NBA/WNBA/G League:** `enhanced_pbp_from_payload` sorts a rebound typed before the same player's putback,
  which v3 `actionId` lists after the basket, back before the made shot, flagged `putback_reb_before_make` in
  `order_repair`. Row order changes in WNBA 2020 (3 games) and NBA 2015-16 (1 game) until republished. (#1485)
- **NBA/WNBA/G League:** `enhanced_pbp_from_payload` sorts an Instant Replay row that v3 `actionId` lists on the
  wrong side of a shot back to where it was typed, when its posted score confirms that slot, flagged
  `replay_at_typed_position` in `order_repair` (NBA 97 games, WNBA 15, until republished). (#1494)
- **NBA/WNBA/G League:** a clock tick's free throws that `actionId` lists out of typed order (a reversed trip, or one
  shooter's technicals after another's) sort as typed, with the rows typed between them, when the free throws' posted
  scores confirm it, flagged `ft_in_typed_order` (NBA 17 games, WNBA 3). (#1494)
- **NBA/WNBA/G League:** the same score-confirmed placement applies to a period's start or end row, flagged
  `period_row_at_typed_position` (NBA 10 games). (#1494)
- **NBA/WNBA/MBB/WBB pbp:** `game_spread` is stored unsigned: older captures baked ESPN's signed spread into it. The
  side stays in `home_team_spread` (positive = home favored), and a nonzero one sets `home_favorite`. (#1623)
- **NBA/WNBA/MBB/WBB:** `repair_espn_pbp_order` no longer depends on the order the rows arrive in: a shuffled or
  sorted frame gets the rows, scores and `end_*_seconds_remaining` / `lag_` / `lead_` columns the array-order frame
  gets (a rebuilt score is summed from the tick's lowest score less that row's points). (#1491)
- **NBA/WNBA:** `enhanced_pbp_from_payload` sorts a player rebound that v3 `actionId` lists just before the missed
  shot it rebounds (typed after it, with a make as the last shot before it) to just after the miss, flagged
  `reb_after_its_miss` in `order_repair` (NBA 4 games, until republished). (#1498)
- **NBA/WNBA:** `ft_in_trip_order` never moves technical free throws, free throws with no known shooter or tick, a
  shooter whose attempts split into more than one trip in a tick, or two trips whose runs share a row. (#1498)
- **NBA/WNBA:** `nba_adj_rapm` fits at a frozen ridge penalty per league (`ADJ_RAPM_PENALTY`, NBA 3,728, WNBA 2,683),
  not one picked per call, toward the SPM prior scaled by 2 (`ADJ_RAPM_PRIOR_SCALE`; both from
  `tools/fit_adj_rapm_penalty.py`). No season's spread collapses (WNBA 2004 sd 0.68 -> 1.63). (#1150)
- **NBA/WNBA:** `nba_adj_rapm` fits its ridge with an unpenalized intercept, so `o_adj_rapm` / `d_adj_rapm` are
  centered near 0 (2025-26 NBA +0.32 / +0.06); they read about +12 / -11 before. The fix also removes a
  playing-time lean from `adj_rapm`, and `adj_rapm = o + d` still holds exactly. (#1137)
- **NBA/WNBA:** `nba_bpm` applies the BPM 2.0 team adjustment at its published size (team rating / 5 per
  player) and splits it: `obpm` takes the team's offensive rating relative to the league, `dbpm = bpm - obpm`
  the defense. League obpm / dbpm now average 0; they read -2.94 / +2.90 before. (#1148)
- **NBA/WNBA:** `nba_impact_rows` now reads the pbp's `event_type`, `team_id` and `shot_value`, and `nba_score_rows`
  its `shot_value`: a caller passing a narrower column set must add them. (#1510)
- **NBA/WNBA:** `nba_shot_value_lineups` reads the endpoint's zone table, `ShotChartLineupLeagueAverage`; it looked
  for `LeagueAverages`, found nothing, and left every zone-scored lineup shot's `base_fg_pct` and `xpoints` null.
  (#1312)
- **NBA/WNBA:** `place_espn_by_v3` reads the v3 `team_id` when the release carries it and casts `team_id` and
  `person_id` to Int64, so the v3 order it ranks ESPN rows by includes `reb_after_its_miss`. No WNBA game
  changes. (#1498)
- **NBA/WNBA:** `players_on_court_from_rotation` keeps a player whose own sub at a clock is still to come on court
  through his last row there (free throws, a foul, a technical); a teammate's earlier sub at that clock took him
  off the floor for his own play. (#1562)
- **NBA/WNBA:** `reb_after_its_miss` counts a free throw as a make only when its description carries a "(N PTS)"
  tally; a free throw whose result the feed leaves unreadable moves nothing. (#1498)
- **NBA/WNBA:** `v3_placement=True` (`espn_nba_pbp`, `espn_wnba_pbp`, `helper_nba_play_by_play`,
  `helper_wnba_play_by_play`) reads the v3 posted score, so #1494's score-confirmed replay, period-row and free-throw
  repairs now apply when a game is placed. (#1495)
- **NBA/WNBA:** `v3_placement=True` pairs a sub only with a v3 action whose player going out matches ESPN's
  `athlete_id_2` (when both sides are mapped) and maps each v3 person to one athlete, so a run of subs numbered with
  a constant shift no longer trades players and a rebound credited differently cannot cost a sub its pair. (#1497)
- **NBA/WNBA:** a game that keeps ESPN's posted scores is still not placed, but its trial placement now reads the v3
  score too, so whether it is labeled `order_source` `espn_array+scores_kept` can change. (#1495)
- **NBA/WNBA:** a shooter's own sub no longer moves ahead of his last free throw; the lineup walk took him
  off the floor for his own play. (#1561)
- **NBA/WNBA:** a v3 `SUB` row now sorts after the outgoing player's own shot, free throw, rebound or
  turnover at that clock (new `order_repair` `own_sub_after_own_events`), unless he comes back on or is
  ejected there or the incoming player already has a row before it. (#1561)
- **NBA/WNBA:** in a released pbp whose `order_index` predates the event-order repair, free throws logged
  before a substitution can sit after it and now go to the lineup after it (0022500013, 0022500775); a republish
  fixes them. (#1510)
- **NBA/WNBA:** lineup and impact points come from each play (`shot_value`, 1 for a made free throw), not the
  change in the feed's running score, which some rows file wrongly (0022500232, 0022600101); `nba_game_flow`
  sums the same points into its running score. (#1510)
- **NBA/WNBA:** new `nba_lineup_totals_check` lists team-games whose five-man lineups do not add up to the team's
  points, possessions or minutes; `nba_impact_rows` warns `LineupTotalsWarning` naming them. A period with no 0:00
  row still counts its full length. (#1510)
- **NBA/WNBA:** one shooter's free-throw trip that `actionId` lists out of attempt order, typed in it, sorts by
  attempt number with the rows it spans when at most one attempt posts a score and the live ball backs it, flagged
  `ft_in_trip_order`: 27 rows in 3 NBA games (0049600063, 0049700045, 0011700007), none in the WNBA. (#1498)
- **NBA/WNBA:** the `nba_multiseason_rapm` reference page carries its returns table (`player_id`,
  `o_multiseason_rapm` / `d_multiseason_rapm` / `multiseason_rapm`, `off_poss`, `def_poss`, `n_seasons`). (#1241)
- **NBA/WNBA:** the live ball backs attempt order when every attempt's result is known, what follows the last attempt
  (a rebound after a miss, none after a make) fits attempt order and not the listed order, and no made attempt is
  followed in its tick by a ball row other than a free throw. A frame that ends before that row is unread. (#1498)
- **NBA/WNBA:** the made-attempt condition decides no release trip; edits of real trips test it. (#1498)
- **NBA/WNBA:** the pbp lineup walks no longer seat a bench player on a technical or an ejection, match an ASCII
  `SUB:` name to its accented spelling (an unmatched name is logged), and never put one player in two slots
  (0022500595, 0022500314, 0022600138); a slot with no safe filler stays empty and its actions are logged. (#1510)
- **NBA/WNBA:** the trip is judged again in the final order, after the other repairs; a trip that no longer fits
  stays as listed. In the release this keeps all 9 moved trips. (#1498)
- **NBA/WNBA:** without the live-ball condition the repair moved 45 trips (141 rows, 28 NBA games); the last attempt
  supported 9 (the 9 it now moves), ruled out 1 (0011700042, 1st 1:22) and fit both orders in 35. (#1498)
- **NBA:** `build_nba_player_identity_lookup` orders `player_box` by `game_date` before taking each athlete's last row.
  The published box is newest game first, so a traded player kept their first team (82 of 106 traded players in
  2024); they now keep their latest one. (#1194)
- **NBA:** `compile_nba_season(league_id="20")` (or `"10"`) with the NBA store set no longer compiles NBA games
  under the other league. Per-game caches are keyed by `lineup_source` too, so each game recompiles once. (#1406)
- **NBA:** `ft_in_trip_order` changes no ESPN game: none of the 3 v3 games it moves has an ESPN match. (#1498)
- **NBA:** `nba_draft_model` and `nba_rookie_projection` score live combine data. They raised on the
  wrappers' shared name columns, never read the five drill and shooting columns the wrappers name
  differently, and zero-filled missing measurements instead of using the training medians. (#1314)
- **NBA:** `nba_pbp_canonical`, `nba_pbp_possession_flags` and `nba_possessions_canonical` take the smaller team id when
  two teams tie for a `location`, as hoopR's port does: polars returns tied modes in no fixed order, so the pick could
  change between runs (no release game ties). (#1563)
- **NBA:** `nba_pbp_possession_flags` no longer groups possessions with a null period as one period, so none of them
  is "from turnover" off another's turnover, as in hoopR. (#1566)
- **NBA:** `nba_possessions_canonical` and `nba_pbp_possession_flags` take a possession without an order range (two
  raised "cover the same order_index"): it covers no row, and without a start it gets no `duration_seconds` and is
  no other possession's previous one, as in hoopR (#296). (#1566)
- **NBA:** as a side effect of the v3 rebound repair, one ESPN game changes order: 400828881 (2016), where 2 rows
  swap and Derrick Favors' missed jumper at 2nd 10:37 now precedes his own offensive rebound. (#1498)
- **NBA:** the archive crosswalks match more All-Star weekend games: a team the date pairing leaves open pairs on
  5+ shared player names with a unique best match (2025's semifinals were `espn_only`; 2018-20 Rising Stars had
  matched the Celebrity Game). (#1619)
- **NBA:** the raw store no longer caches a quarter box with an empty (throttled) period, which later runs read
  as a hit. Delete any `boxscoretraditionalv3_period` file whose periods are all `{}`: it still reads as a hit. (#1406)
- **NCAA (stats.ncaa.org):** after an Akamai session denial the fetcher jumps a random distance round the proxy pool,
  not one step: shards on a sticky-IP ring bunched up and kept landing on the IP just denied (baseball 2013 backfill:
  0.7 to 14 denials per saved contest). Other transport errors still step to the next proxy. (#1272)
- **NCAA baseball:** the release loaders accept every published season: pbp and the stat, linescore and games
  loaders from 2012, schedules, teams and rosters from 2011 (the floor was 2016, or 2012 for schedules). (#1437)
- **NCAA MBB/WBB:** `parse_ncaa_bb_officials` returns one row per official on pre-2017 stats.ncaa.org pages, which
  list the whole crew in one comma-separated cell; it returned one row holding all three names. A name suffix
  (", Jr.") stays with its name. Found by the 2026-11-13 D-I tab probe (median 1 row per game through 2016-17). (#1205)
- **NCAA MBB/WBB:** a side is mapped only from its own team's schedule row, and never onto the team the other side
  already resolves to. (#1206)
- **NCAA MBB/WBB:** game enrichment resolves a team whose game-page name ("FDU", "IU Indy") differs from the season's
  team list ("Fairleigh Dickinson", "IUPUI") through the schedules, so those programs' shots, pbp and box rows carry
  `ncaa_team_id` / `espn_team_id` again (ncaa-mbb-hoops-data#24, ncaa-wbb-hoops-data#23). (#1206)
- **NCAA MBB/WBB:** nightly discovery found no new games once a season's team pages were on disk (11/02:
  2 known vs 184 played), and a "Box score not available" page relaunched the browser until the proxy pool
  ran out; it is now `NotAvailableYetError` and the contest is retried later. (#1066)
- **NCAA MBB/WBB:** under `errors="skip"`, a rejected 2018-format page is `unsupported_layout: <format>`, not
  `empty`. (#948, #1041)
- **NCAA pbp:** `is_transition` flags every row of a possession opened, within 10 s of the previous event, by the
  offense's `Draw Foul` or the defense's `Commits Foul`. bigballR tested `"Draws Foul"` and each row's team, so it
  missed offense rows after a defensive foul. `fix_transition=False` keeps bigballR's flag. (#1522)
- **NCAA:** a deleted contest's bare 17-byte `Contest not found` body (its officials, team_stats and individual_stats
  tabs; the #1171 check matched only the long form) is `NoDataError` after one request, not an unsolved challenge that
  swept the proxy pool; `refresh_officials` skips a failing contest (new `failed` count) and halts only on a second
  failure in a row. (#1506)
- **NCAA:** a deleted stats.ncaa.org contest ("Contest not found ...", HTTP 200, 57 bytes) is an answer, not a
  challenge: the fetcher raises `NoDataError` and the capture moves on; the canary transports (`decodo_patchright`,
  `managed_cdp`) hand a short `"<tab> not available"` answer back instead of re-solving it. (#1171)
- **NCAA:** before this, deleted MBB exhibition 6646892 exhausted the proxy pool and halted every nightly MBB capture
  from 2026-11-01, stranding 178 games. (#1171)
- **NCAA:** capture's `pending=` line counts only contests with no bundle on disk, and prints the master's uncaptured
  count and each shard's `to_fetch`. The master's `captured` flag is never refreshed, so the old count included games
  already captured (2026-11-13: 691 shown, 196 real). The shard split is unchanged. (#1180)
- **NCAA:** stage 03 parse re-runs the identity join on an already-parsed contest that is older than its
  season's newest roster file and still has a null `shooter_player_id`, so games parsed before stage 04
  captured the rosters heal on the next run instead of keeping null shooter ids (6,837 shots of Nov 1-2 2026). (#1166)
- **NCAA:** the `contest_id` -> `espn_game_id` crosswalk builds in season from the parsed contests, and
  `stamp_parsed()` reconciles contests parsed before it (2026-27 had built 0, so every 2027 `ncaa_{mbb,wbb}_*`
  row had a null `espn_game_id`). (#1160)
- **NFL / CFB:** `pass_direction` reads the 2002-04 feed's "pass incomplete to the right side." and "pass [incomplete]
  across the middle" wording: 20,814 NFL passes of 2002-04 and 16,081 college passes of 2004 regain a direction; no
  2005-26 NFL pass row moves. (#1373)
- **NFL CPOE:** completion probability is scored only on nflfastR's valid passes (no throwaways or spikes), and
  `cp_model.ubj` is refit from 2009; team-week CPOE bias vs nflverse goes from -3.0 (2024) and -9.2 (2013)
  to near 0. (#1037)
- **NFL model play-by-play (Shield):** a postseason overtime holds three timeouts for each pair of periods, as a half
  does, and timeouts remaining never drop below zero. A playoff team's third overtime timeout (2003 CAR at STL, 2025
  BUF at DEN) counted down to -1 under a flat two-a-period cap; a regular-season overtime still starts at two. (#1382)
- **NFL non-play `home_wp` / `wpa`:** oriented by the row `wp` is filled from (nflfastR #606), not a stale `posteam`:
  fixes inverted `home_wp` on `END QUARTER 2` and on `END QUARTER 4` before overtime, and the play before's `wpa`
  (158 released 2025 rows: 100 `home_wp`, 58 `wpa`; 2026: 114, 71 and 43). `*_wp_post` use the same team. (#1450)
- **NFL pbp:** `NFLPlayProcess.plays_frame` has one column set: the 15 columns ESPN ships on some games only
  (`wallclock`, `pointAfterAttempt.*`, 2025+ `penalty.*` / `review.*` / `yardsAfterCatch`) are null where absent;
  `nfl_pbp_disk()` runs a summary without `videos`. NFL and CFB: the shared ESPN box parser reads `--` as null (#1513)
- **NFL pbp:** an interception's intended receiver ("intended for X") is the play's receiver and is charged the target,
  as in nflverse. A receiver name parsed from loose text ("short left.", "theme.", "stop") is now null. On 2026
  week 10, box targets match ESPN 100% (was 92%). (#1248)
- **NFL play-by-play (ESPN):** 2009-13 passes ESPN types plain "Pass" now count as completions when the text reads as
  a catch, a penalty-nullified pass is no attempt or target, fumble-typed runs are rushes, and the box score keeps one
  name per player. 2009-13 passer completions exact vs nflverse: 4% to 95%. (#1037)
- **NFL play-by-play:** a fumble or interception ends where the next snap starts, and EP_end flips only when possession
  changed; a punt-return fumble credits the force to the punting team and fills `kicking_team` / `return_team`.
  Turnover plays off nflfastR by more than 0.5 EPA: 71 to 27 on 154 games (#1025)
- **NFL play-by-play:** any play ends where the next snap starts when that spot agrees with the play's own yardage
  better than ESPN's end yard line, compared in the end team's frame; kicks are excluded, and a punt a flag retyped
  "Penalty" ends at the receiver's next snap. Summed |EPA - nflfastR| on 154 games: 3,296 to 2,881 (#1026)
- **NFL Shield PBP `play_type`:** a Shield `UNSPECIFIED` play with stats and a penalty or no pass / rush / punt / FG
  attempt is `no_play` (was null), as in nflfastR's `translate_play_type_nfl`; on 2025 that is 111 rows, and all 135
  `UNSPECIFIED` rows now match nflverse, whose 10 stat-less ones stay null (#1238)
- **NFL Shield PBP `play_type`:** follows nflfastR's `translate_play_type_nfl`: feed kick types win, a `PENALTY` play
  is `no_play` unless enforced between downs, and only passes / runs become `qb_spike` / `qb_kneel`. 2025 rebuilt:
  disagreements with nflverse 141 -> 122, none added. (#1138)
- **NFL Shield play-by-play:** a try after a defensive or return touchdown belongs to the team that scored, so the
  kickoff after it opens a new `fixed_drive` / `series`: 2015 agreement with nflverse 0.826 to 0.984. (#1028)
- **NFL win probability (ESPN):** a game ESPN has no line for (most of 2009-2011) takes the nflverse schedule's
  spread and total instead of home by 2.5; a supplied summary still makes no request. (#1037)
- **NFL:** `build_nfl_season(source="espn")` keeps the processor's dtypes: an all-null `*_player_id` is `Int64`,
  not `pl.Null`, and `Int32` columns stay `Int32` (cached frames rebuild); its returns tables type 20 more
  columns (`cp`, `cpoe`, `xyac_*`, `air_yards`, ...) that were `character` only because they were all null. (#1273)
- **NFL:** `build_nfl_season` caches a game only when every play is `status_type_completed`, so a game built at halftime
  or with no plays is rebuilt on the next call instead of being served for the cache TTL. (#1401)
- **NFL:** `clean_nfl_pbp()` no longer raises `InvalidOperationError: expected String type, got: null` on a frame where
  a team column is null on every row (a season with no second fumble recovery, any published `nfl_model_pbp` season):
  team columns are cast to String before the team-code fold. (#1177)
- **NFL:** `enrich_nfl_pbp` keeps every loaded model in its per-process cache; a 4-slot cache evicted each of the ~10
  boosters one enrich loads before its reuse, so every call reloaded them all. (#1401)
- **NFL:** `espn_nfl_pbp_nflverse` (default `split_pats=True`) and `split_pat_rows` no longer raise
  `SchemaError` on a game with no two-point try; 31 of 48 sampled 2025-26 games failed. (#1395)
- **NFL:** `espn_nfl_pbp_nflverse` spots split tries (the 2 / the 15, TD-row timeouts) and gives a penalized kickoff
  to the receiver, as nflverse does: `vegas_wpa` r vs nflverse 0.15-0.20 -> 0.84-0.87 (2014/2019/2024). (#1274)
- **NFL:** `fumble_vec` reads the ruling that stands, so a fumble the replay reversed is no fumble, and a muffed
  punt names its muffer in `fumble_player_*`. (#1422)
- **NFL:** `load_nfl_model_pbp`'s documented columns and empty-frame schema follow the 2026-10-29 rebuild:
  the new `drive` number, and `drive_start_yard_line`/`drive_end_yard_line` as nflverse's "ARI 10" text. (#1046)
- **NFL:** `nfl_availability_projection` bridges PFR-keyed snap counts to gsis ids (it projected nobody live), and
  `season_availability(player_ids=)` does the same; a crosswalk below a 98% match floor raises. (#1358)
- **NFL:** `nfl_fantasy_projection` and `score_fantasy` charge fumbles lost. The loader emits them only by play type
  (sack, rushing, receiving), so the scored `fumbles_lost` was always absent and counted zero; both now sum the three
  when the single column is missing or all null. (#1339)
- **NFL:** `nfl_player_projection` / `nfl_fantasy_projection` age players from live `load_nfl_rosters` frames
  (`gsis_id` + `birth_date`, aged as of about October 1 like the fitted corpus) instead of raising on null ages;
  availability reads live roster positions too. (#1344)
- **NFL:** `qb_epa` re-spots only a catch fumbled away (`fumble_lost`); overtime is its own half for `fixed_drive`;
  the penalty counterfactual reads the run's full gain, not the credit to the spot of the foul. (#1556)
- **NFL:** `stuffed_run` (0 or fewer yards) and `stopped_run` (2 or fewer) gate on `rush` (kneels excluded), not the
  play type: a loss on a carry ESPN types as a fumble recovery or a safety (110-230 a season since 2008) is a stuff,
  and a 1- or 2-yard rushing touchdown a stopped run; the team box stuff and stopped counts move with them. (#1334)
- **NFL:** a declined or offsetting foul moves no `yds_penalty` unless another foul on the play is enforced ("Face
  Mask (15 Yards), declined." was 15); the old guard read labels `penalty_detail` never holds. (#1568)
- **NFL:** a first down by penalty reads the side of the foul that gives it, not the play's first foul: 22 ESPN
  plays in 2002-2026 change (18 gain, 4 lose; nflverse agrees on all 13 it matches). NFL `PIPELINE_VERSION` went to 13.
  (#1590)
- **NFL:** a game whose ESPN header has no `week` processes, with `week` `None` (the 8 games Game on Paper hit,
  all 1999 playoffs); both pipelines raised `KeyError('week')`. (#1605)
- **NFL:** a sack's fumble or safety row reads "Sacked" in any case: Fox's "Sacked at" strip-sacks (84 2026 rows)
  and one ESPN safety (2015) become sacks and pass plays, as nflverse has them; Fox's lost strip-sacks emit ESPN's
  type 80 (46 rows). NFL `PIPELINE_VERSION` went to 14. (#1601)
- **NFL:** an `api.nfl.com` 2xx answer that carries a GraphQL `errors` list raises `AssetFetchError`. (#948, #1041)
- **NFL:** an ESPN game with no venue id (every game before 2006) or an unknown one takes its home
  team's roof that season (`model_vars.home_team_roof`), so 2002-2005 dome games no longer score EP/CP
  as outdoors; a neutral site stays outdoors. `nfl_build.PIPELINE_VERSION` went to 3. (#1029)
- **NFL:** on a lateral, the credited catcher, carrier or returner (receiver / rusher / returner name) reads the box
  score's display name when the id resolves, as every other play does, not the text's abbreviation ("A.St. Brown").
  The credit is unchanged. (#1359)
- **NFL:** the `build_nfl_season` / `calculate_epa` / `calculate_wpa` returns tables list `play_type_nfl` and
  `aborted_play` and type every `*_player_id` as an integer; `load_nfl_model_pbp`'s lists `success` and
  `first_down`. (#1269)
- **NFL:** the `load_nfl_*` cache hands pandas callers the loaders' own Arrow-backed dtypes, so a nullable Int64 id is
  `int64[pyarrow]` on a cache hit in every cache mode, not `float64` (`"123.0"` after `astype(str)`). (#1401)
- **NFL:** the `nfl_model_pbp` validation contract types `tackle_for_loss_2_player_id` / `_name` as String, as the
  republished release now does (nfl-data#96); they were pinned to polars' Null and failed the live check. (#1212)
- **NFL:** the CBS adapter restores ESPN's commas in an enforced foul (bare, dashed and 2021's "accepted" forms;
  "LARC" read as LAC), so `penalty_type`, first downs by penalty and `series` read. (#1584)
- **NFL:** the CBS foul repair also reads 2018-19's "Penalty on JAX J.Name False start 5 yards enforced", "Team
  penalty on NYJ ..." and "Ca. Davis" initials (title-cased, four CBS labels renamed as nflverse's): 2018-19
  untyped enforced foul plays 206 -> 1, 2021 3 -> 1. (#1585)
- **NFL:** the ESPN frame and `espn_nfl_pbp_nflverse` share nflverse's rules for `tackle_with_assist_1` (the text's
  "(A, B)" tackler, which ESPN lists only as `other`), `tackle_for_loss_1` (any run or catch for a loss) and `blocked`
  ("is BLOCKED (X)"); nflverse agreement 0.00 -> 0.95, 0.69 -> 0.99 and 2/7 -> 7/7 on 48 2025-26 games. (#1422)
- **NFL:** the Shield pbp build reads an all-null input (polars 2's `Null` dtype, e.g. `down`, `desc`,
  `fixed_drive_result`, `game_half`, a crew name) as a typed null instead of raising; so do the shared football
  play and possession flags (`start.down`, `drive.result`, `pos_score_diff_start`). (#1624)
- **NFL:** the Shield source resolves its venue uuids to a roof (18 dome / retractable and 42 open-air
  venues), so a Super Bowl at a dome keeps its roof and a Wembley game stays outdoors whatever Shield's
  `neutralSite` says. (#1032)
- **NFL:** the Shield source sets the header's `neutralSite` from the id map's `neutral_site`, so a
  London or Super Bowl game is not given the home team's dome. (#1029)
- **NFL:** the Yahoo adapter writes a run "to the left" as "left for N yards", not "left end": Yahoo gives a side,
  never a gap, so `run_gap` read a fabricated "end" on every side run. It is now null and `run_location` is kept.
  (#1529)
- **NHL / PWHL docs:** the R parity tables now list fastRhockey 1.1.0's `nhl_pbp_game_story` and `pwhl_game_story`,
  and `nhl_game_story` links to `nhl_pbp_game_story` instead of fastRhockey's api-web `nhl_game_story`. (#1432)
- **NHL / PWHL:** skater WAR subtracted team-level replacement rates (1.9 / 2.6 xG/60) from league-relative RAPM, so
  every average skater lost ~4.5 EV goals per 60; the replacement level is now on the RAPM scale,
  `ImpactConfig.replacement_rapm()` (NHL -0.12 / -0.02 xG/60), and an average skater earns positive EV GAR. (#1208)
- **NHL / PWHL:** special-teams value gave every skater on a PP/PK unit the unit's whole gap to the league rate, so GAR
  counted each PP goal ~5x and PK goal ~4x; each skater now takes an equal share. The NHL PP/PK rate is refitted on the
  retrained xG, 6.2 -> 5.91 xGF/60 (`tools/fit_nhl_special_teams_rates.py`). (#1211)
- **NHL in-game WP:** a 2010-2020 shootout game's last rows now read near 0.5, as they do from 2021 on; its winner is
  the side with more shootout `GOAL` events in the pbp (the schedule's scores are a placeholder through 2023). (#1627)
- **NHL in-game WP:** every shootout row scores as tied overtime. The 2010-2020 pbp adds the winner's shootout goal to
  the score, sometimes before the shootout is decided, and `nhl_in_game_win_prob` read it as a lead and settled the
  game at 1 / 0 (3,011 rows). The model file is unchanged. (#1627)
- **NHL:** `build_stints` gave intervals with no event a null `strength_state`, so ~23% of game time fell out of
  RAPM, WAR TOI, special-teams and unit ratings, and the 5v5 xG rate read 3.5/60 for ~2.7. (#1213)
- **NHL:** `ensure_xg_models` checks cached xG boosters against the `nhl_xg_models` release
  manifest on every load and replaces any that no longer match, so a retrain reaches an old
  cache. A download that does not match is refused. (#1181)
- **NHL:** `fit_pregame.py` now re-derives `avg_xgf` (2.00). Rerun on the republished pbp, `hfa`, `margin_sd`,
  `total_scale` and `avg_xgf` reproduce (`avg_total_goals` stays the seeded 6.05, not reproduced); on the 574
  2025-26 games after January 15 the mean home win probability reads 0.522 against 0.519 actual. (#1237)
- **NHL:** `nhl_predict_games`, `predict_total` and `nhl_game_total` no longer run about 2 goals low. The
  even-strength raw total was stretched around `avg_total_goals` (6.05) instead of its own mean, `2 * avg_xgf`
  (5.10); PWHL totals move by +0.6 goals for the same reason. (#1167)
- **NHL:** `nhl_unit_ratings` breaks `unit_value` ties by team and unit, so its row order is reproducible.
  (#948, #1041)
- **NHL:** `parse_nhl_web_boxscore` (and `nhl_boxscore`) write a name the feed ships with no space after the
  initial (`"J.Kulich"`) as `"J. Kulich"`; a name holding a space is unchanged. (#1275)
- **NHL:** pregame constants refitted on the retrained xG (`avg_xgf` 2.55 -> 2.00), with `hfa` and `margin_sd`
  fitted jointly: mean home win probability is 0.52, was 0.57 against 0.52 actual. The in-game WP model is
  retrained on the new pregame anchors. (#1200)
- **NHL:** the pregame total is fitted on settled scores (a shootout is one goal for its winner, not every
  scoring attempt), and `avg_total_goals` is the 2023-24 .. 2025-26 settled mean, 6.19 (was 6.05); on the
  2022-23 backtest the mean total bias goes from -0.31 to -0.17 goals a game. (#1283)
- **NHL:** those intervals now keep the strength and goalies of the latest event before them, except across a goalie
  pull or change or a skater-count change no event explains, and `as_of` now clips a stint that straddles it. (#1213)
- **NHL:** with the total centered, walk-forward holdout bias goes from -2.07 / -1.88 / -2.13 to -0.25 / -0.07 /
  -0.31 goals for 2023-24 / 2024-25 / 2025-26, and MAE from 2.49 to 1.87. (#1167)
- **Notebooks:** UFL and college softball game ids come from the scoreboard, the dead cricket calendar cell is gone,
  Torvik cells print one line on a 403, cells ending in `if`/`else` now show their frame or message, the college hockey
  player cell finds a working athlete, UFL says ESPN ships no plays, and no cell points at a private repository. (#1021)
- **Odds:** an empty Polymarket answer (an expired market's book, an empty page) is a zero-row frame with the route's
  documented columns and dtypes, not a frame with no columns. A flat-API parser opts in with `_documented_empty`, and
  its generated wrappers then pass each route's returns table as `documented_table=`. (#1236)
- **PFF / Statcast docs:** returns tables show the parsed types: `String` (were `List`) for PFF games `away_team`,
  `home_team`, `league`, `score`, leagues `seasons`, `week_groups`, `weeks`, players `draft`, `team`, franchise groups
  `heirarchy`, rushing direction `directions`; `List` (was `String`) for Statcast `linescore_innings`. (#1500)
- **PFF:** the `pff_api_position_report` and `pff_api_team_leaders` returns tables now list and describe PFF's
  `war` / `waa` win-value columns and their `_rank` / `_rank_of` (and, on leaders, `_percentile`) companions,
  which the wrappers already returned. Use `waa` for college; NCAA rows also carry an undocumented `war`. (#1256)
- **PLL / soccer docs:** returns tables show the parsed types: PLL `start_time` is `Datetime` and `home_period_scores`,
  `away_period_scores` and `all_years` are `List` (were `String` / `Int64`); soccer summary `opponent` is `Struct`
  (was `Int64`) and is now described. Captured struct columns document as `Struct`. Parser output is unchanged. (#1500)
- **polars 2.2:** the lock moves to polars 2.2 (2.0 on Python 3.10). ESPN soccer and cricket standings, NCAA box
  player stats and the Yahoo/Fox CFB frames keep a stat column first seen after row 100, where 2.2 raised and the
  parser returned an empty frame (2.0 dropped the column). (#1279)
- **PWHL:** `load_pwhl_schedules` (`game_id`, `home_team_id`, `away_team_id`) and `load_pwhl_rosters` (`team_id`,
  `player_id`, `jersey_number`) document Int64 ids, matching the republished 2024-2027 releases; an empty result
  carries the same dtypes, and the ids-and-joins and 0.2.0 migration guides drop them from the String list. (#1615)
- **PWHL:** `pwhl_goalie_gsax` now runs on `load_pwhl_pbp` / `load_pwhl_shifts` frames (it raised
  `ColumnNotFoundError`), crediting each on-net shot to the goalie the feed names on it; `nhl_goalie_gsax`
  returns `shots` as Int64. (#1435)
- **Raw payload schemas:** `espn_summary` accepts `espnWP` and `teamInfo` as either a dict or a list. NBA and WNBA
  summaries carry `espnWP` as an empty list (and WNBA raw captures `teamInfo` too), which `validate_payload` reported
  as a type error on every committed WNBA capture. (#1023)
- **Release loaders:** 25 loaders no longer raise `SeasonNotFoundError` for published seasons; each floor is the first
  published season. Seasons missing between the floor and the latest season are skipped, as before, and a live test
  checks every floor against its release. Fixes #1091. (#1098)
- **Release loaders:** `load_wbb_schedule` 2001, `load_wbb_team_crosswalk` 2002 and `load_wnba_schedule` 1997. (#1098)
- **Release loaders:** the new floors are MBB officials 2003, game rosters 2002 and schedule crosswalk 2008; NBA
  schedule / team crosswalks 2002; NCAA baseball stat loaders, pbp and games 2016; CFB power index 2005, returning
  production 2004 and team / schedule crosswalks 2004; ESPN NBA schedule, box and player loaders 1994. (#1098)
- **sdv-docs:** the index refresh verifies a download cached under a path containing `#` or `?`; it opened the wrong
  file and every refresh failed. (#1404)
- **sdv-docs:** the README, the intro page and the Install & CLI guide now pin `sportsdataverse[mcp]>=0.2.0b1`;
  unpinned, they resolved (or kept) 0.1.4, which has no `sdv-docs` command. (#1056)
- **Second-chance stats:** a supplied player box with no rows gives no rows, and the season sums raise on a fractional
  `season` / `season_type` instead of truncating it. (#1430)
- **Soccer, cricket:** `espn_<league>_summary(return_as_pandas=True)` now returns a dict of pandas DataFrames, as
  documented; it returned polars frames. `parse_soccer_summary` and `parse_cricket_summary` convert every
  section of the dict, not only a single requested section. (#1479)
- **Soccer:** retrying a cut-off StatsBomb open-data body now evicts the cached copy under every URL kloppy can
  have used: its live GitHub redirect (`hudl/open-data/refs/heads/...`) and its fallback form. Evicting one let the
  retry re-read the partial file when the two lookups disagreed; the eviction tests no longer hit the network. (#1259)
- **Sources:** football and basketball dispatch give the non-ESPN sources one wall-clock budget
  (`SDV_PY_SOURCE_TIMEOUT`, default 15 s, `0` = off) and football's id-map read 5 s with no retry, so a stalled
  alternate host or Data API hands over to ESPN instead of holding the request through every retry. (#1505)
- **stats.ncaa.org canary:** the canary's patchright and managed-CDP transports stop at an Akamai
  session denial (HTTP 403, under 1 KB) instead of spending every solve attempt on it, as the
  production fetcher has since #1039. (#1040)
- **stats.ncaa.org parity:** the `wp_corr` gate (each source's own prior) is re-derived after the college WP refit,
  0.94 -> 0.935 (worst MBB 401918967, 0.9358). The equal-prior gate is unchanged and still passes on every corpus
  game, so the adapter has not regressed. (#1465)
- **stats.ncaa.org:** a page the site answers with HTTP 5xx now fails after three proxies instead of sweeping the
  whole pool as an unsolved challenge (~2.5 h per page at 200 proxies), and the hoops capture counts that contest
  failed instead of halting as BAN-SUSPECT. (#1327)
- **stats.ncaa.org:** an Akamai HTTP 403 "Access Denied" in the browser transport now drops the session and rotates at
  once. It used to read as "bm-verify not passed" and spend three re-solve navigations on a refused session. (#1039)
- **stats.ncaa.org:** the browser transport needs patchright >= 1.64.3. On 1.61.2 Akamai answered 403
  "Access Denied" to every request after a Terms acceptance, so each acceptance captured one page. (#1038)
- **stats.ncaa.org:** the vendor browser transport (`NCAA_VENDOR`) no longer leaks a 2.6 MB Chromium profile
  into the temp directory on every launch (about 11,000 a day on a busy scraper); stale `patchright_udd_*`
  leftovers are swept automatically once a day old. (#1068)
- **Tools:** the nightly source-parity sweep records an unmodeled game as a row error instead of stopping. (#1607)
- **Validation:** `passing_down_definition` reads only scrimmage snaps, and `passer_populated_on_pass` only plays
  whose text names a passer. (#1618)
- **Validation:** the `nfl_model_pbp` schema snapshot follows the current release (`drive`, string drive yard
  lines, `tackle_with_assist_2_*`), and `kick_distance` allows a backwards punt (-11 floor). (#415, #1041)
- **Validation:** the CFB box rules count the penalty-typed runs the box credits to the spot of the foul, and
  `flags.no_play_yardage_credited` accepts a nullified run or catch credited to that spot, by the processor's own
  guards. (#1565)
- **WBB / WNBA player season stats:** `helper_{wbb,wnba}_player_season_stats` read the season's own `statistics[]` row,
  not ESPN's career `totals`, so a multi-season player no longer reports career numbers (Collier 2025: 33 games, not
  193). The team comes from that season's row. Fixes #1087. (#1094)
- **WBB / WNBA player season stats:** a traded player gets the whole-season "Totals" row, a season the payload does not
  cover gives no rows, and a payload without `statistics[]` still falls back to `totals`. (#1094)
- **WBB/MBB:** the `season` column of the WBB, NCAA WBB, NCAA MBB RAPM and ESPN WBB returns tables was described as
  the starting year; it is the ending year (2026 = 2025-26), as in the published files. (#1198)
- **WBB/WNBA:** `espn_{wbb,wnba,nba}_pbp` leave a game with no betting line null (spread, home favorite, home
  spread, total), as MBB does; they invented a 2.5-point home-favored line. NHL dropped its 1.5 / 5.5 line and
  reads a lone provider. The release builder nulls a stored invented line when no spread was available. (#1047)
- **WBB/WNBA:** release loader floors follow the published assets: WBB shots / game_rosters / standings /
  season stats / schedule_crosswalk, WNBA shots / game_rosters / officials / standings / season stats /
  crosswalks / draft, and WNBA Stats coaches / draft / game_rosters / officials / rosters. (#1047)
- **wexp:** `cfb_drive_deltas`, `cfb_drive_ep_responses`, `cfb_scoring_opportunities` and so `postgame_we` take the
  `load_cfb_pbp` frame as published: they read the ESPN ids from `pos_team_id` / `def_pos_team_id` instead of casting
  the team names in `pos_team` to Int64, which raised. Frames with the ids in `pos_team` still work. (#1427)
- **WNBA:** `box_features` replaces a team-game `min` under 90% of its players' summed minutes with that sum
  (stats.wnba.com's 1997-2004 leaguegamelog gives 0 or 12), so SPM and BPM there are no longer zero. (#1150)
- **WNBA:** `load_wnba_player_season_stats` accepts 1997-2001, published on 2026-11-13. The `load_wnba_draft` and
  `load_wnba_rosters` notes point to `load_wnba_stats_draft` / `load_wnba_stats_rosters` (1997 onward) for the seasons
  ESPN does not serve. (#1184)
- **WNBA:** player props now use a WNBA-fitted points SD law and count dispersion (per-league `LeagueConstants`), and
  `sportsdataverse.wnba` binds `prop_distribution`, `prob_over` and `team_pace_projection` to `league_id="10"`; all
  three previously priced WNBA props with the NBA constants. (#1264)
- **WNBA:** the 2026 season's lottery odds are no longer null: `WNBA_LOTTERY_CHANCES` holds the 2027 seven-slot
  table (329 / 329 / 161 / 93 / 52 / 24 / 12 of 1,000, the first two tied and split), and `lottery_chances()` warns,
  naming league, season and size, when a lottery size has no table instead of returning None silently. (#1509)
- **WNBA:** the win-probability model turns ids into text through Int64, so a float-origin id can never become
  `"401….0"`. (#1047)
- **Yahoo / HockeyTech:** a 200 GraphQL `errors` envelope with no usable `data` and a 2xx JSON scalar raise
  `AssetFetchError`; both parsed to zero rows. A failed PWHL seasons fetch warns when the bundled table answers and
  re-raises otherwise, where it fell back silently and raised `ValueError` for a season the table lacks. (#1403)

### Data

- **CFB / NFL:** the percentile ladders gain `run_stopped` and `power_success` (the box score's run-stop and
  power success rates; power success off 2+ attempts), republished for every season. (#1447)
- **CFB usage loaders:** `load_cfb_usage_players` and `load_cfb_usage_position_groups` return `rush_epa`,
  `target_epa`, `epa_per_rush` and `epa_per_target`, rebuilt from every cached game for 2004-2025
  (position groups 2014-2025); 2026 gains them at its next daily build. (#1496)
- **CFB:** 2004 and 2007 fall below every 2014-2025 season on split-half reliability; the docstring lists the caveats.
  (#1405)
- **CFB:** the `cfb_adjusted_breakdowns` release now covers 2004-2013, and `load_cfb_adjusted_breakdowns` reads 2004+.
  Those seasons sit outside the 2014-2023 tier fit; 2004-2007 have partial play-by-play coverage (67-90% of games).
  (#1405)
- **NFL:** `load_nfl_model_pbp()` documents nflfastR `clean_pbp`'s `passer` / `rusher` / `receiver` names and ids,
  on the release from its SCHEMA_REV 11 republish (nfl-data#95): 2003-2008 `receiver_id` names the target of all but
  ~300-400 throws a season (2003: 7,103 nulls -> 399), and a 1999-2005 charted scramble's QB is the `passer`. (#1179)
