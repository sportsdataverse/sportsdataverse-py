---
title: Changelog
---

# Changelog

The newest releases. Changes merged since 0.3.0 are under [Unreleased](/changelog-unreleased); older releases are in the [archive](/changelog-archive).

## 0.3.0 Release: December 29, 2026

**Highlights**

0.3.0 is the first release since 0.2.0 on December 11, 2026. `pip install -U sportsdataverse` installs it. Before you
upgrade, read the [0.3.0 migration guide](https://py.sportsdataverse.org/docs/guides/migration-0-3-0): it lists what
code has to change and which numbers move on their own.

- **Breaking changes, among them:** a gap no longer turns a whole-number column into decimals. ESPN soccer, cricket
  and golf ids are `Int64`, and so is `venue_id` in `load_mlb_park_dimensions()`. `espn_mlb_pbp()` returns one row per
  pitch and play event (`raw=True` keeps the old dict), Yahoo's tennis functions one row per match, and Yahoo's college
  football odds one row per game. `espn_*_game_propbets` takes a `provider_id` before `cid`, `espn_*_player_bio`
  returns a dict of two frames, and college football `yds_penalty` is signed by the fouling side. MLB baserunning and
  stolen-base values are rebuilt.
- **Defaults that move numbers:** NBA win probability during a game comes from a new formula, the NHL value functions
  score shots with `nhl_shot_quality` (`xg_model="v1"` keeps `nhl_xg`), NHL WAR uses 6.081 goals per win, college
  season win probability starts from the prior-blended projection, and tempo and pace leave overtime out.
- **Many more leagues.** Tennis, racing, MMA, both rugby codes, Australian football, volleyball, water polo and field
  hockey from ESPN; the own feeds of NASCAR, IndyCar, MotoGP, UFC, World Rugby, the NRL, the AFL, the WTA, the LPGA,
  the NLL, Unrivaled and others; fantasy leagues from MyFantasyLeague and Fleaflicker; and basketball from the
  Philippines, Indonesia, Sweden, Iceland, Hungary, Poland, Mexico, Argentina, Serbia, Italy's Serie A2 and Germany's
  ProA.
- **Baseball history.** Retrosheet from 1871, the Lahman database, the rest of the Chadwick register, umpires from
  1988, and an experimental `mlb_player_value`.
- **Hockey analytics.** Shot value, skater, line, team and goalie games for the NHL and PWHL, arena-adjusted shots,
  projected starters, player projections, live NHL play-by-play with expected goals, and NHL EDGE season tables.
- **Football.** Player WAR for the NFL and college, `calculate_cfb_player_stats()`, `load_nfl_espn_pbp()`, NFL
  contracts, Next Gen Stats team trends and projected college yards.
- **Basketball.** Stat calculators that work on any set of plays, projected box scores, percentiles, rolling windows,
  shot curves, transfer impact, a blended college player rating, college head and assistant coaches, and NBA and WNBA
  stints and on/off.
- **Everywhere.** Venues with weather, travel and rest; more than 280 new `load_*` functions; `sdv call`, `sdv load` and
  `sdv search` on the command line; and `load_field_descriptions()`, what every returned column means.

### Breaking changes

- **`espn_golf_leaderboard()` and `espn_golf_scoreboard()` return `event_id` and `player_id` as `Int64`, not text**,
  like most ESPN functions, so they join without a cast. Compare with `401811941`, not `"401811941"`, and cast
  stored text ids with `.cast(pl.Int64)`. (#1859)
- **`load_mlb_park_dimensions()` returns `venue_id` as `Int64`, not text.** It now joins `load_mlb_schedule()`
  on `season` and `venue_id` as it is. The published `mlb_parks` file changed on 2026-12-22, so every version of
  the package reads whole numbers now; cast a text key with `.cast(pl.Int64)` before joining. (#1812)
- **All sports:** a gap no longer turns a whole-number column into decimals (nullable `Int64` in pandas).
  Covers the JSON and HTML parsers, the game, schedule and roster readers, and NFL and CFB extra-point, penalty and
  catch yardage. Release loaders, Statcast and the analytics functions are unchanged. (#1880)
- **CFB play-by-play:** `yds_penalty` and `penalty_yards_signed` are signed by the fouling side in the offense's
  frame (positive when `penalized_team` is the defense, negative for the offense); the yards do not change. The team
  box's `penalty_yards` sums their magnitude: it subtracted a printed "(-N Yards)" before. (#1676)
- **ESPN soccer and cricket:** every `id` / `*_id` column is `Int64`, like the other ESPN readers; it was text. The
  ESPN ids of the three `soccer_espn_*_crosswalk` tables change with them. Compare with `359`, not `"359"`. (#2094)
- **ESPN:** `espn_*_game_propbets` takes a positional `provider_id` before `cid` (the route is now one book's
  `.../odds/{provider_id}/propBets`), so an old `(event_id, cid)` call sends `cid` as the provider id. (#1676)
- **ESPN:** `espn_*_player_bio` reads Web v3 and returns a dict of two frames (`team_history`, `awards`), and
  `espn_*_game_team_record` returns one row per record (overall, home, road, ...) with new columns. (#1676)
- **ESPN:** `season_qbr`, `season_qbr_week`, `player_vs_player` and `game_leaders` return one row per stat (or per
  category and leader) with new columns, in place of the one row per item whose stats sat in a string. (#1676)
- **MLB:** `advancement_opportunities` returns six kinds of play instead of three (adds first to home and tag-ups from
  first and second) and new columns (`outcome`, `outs`, the play's keys). It and `mlb_baserunning_value` need the
  inning, outs and score columns of the Statcast frame, and raise ValueError naming any that are missing. (#1763)
- **MLB:** `espn_mlb_pbp()` returns one row per pitch and play event (baseballr's table), not ESPN's summary dict.
  Pass `raw=True` for the dict, as before. (#2022)
- **MLB:** `mlb_baserunning_value` compares a runner with the average runner on plays of the same kind and depth, and
  charges outs on the bases (`outs_on_bases`). Pass the sprint-speed board, now optional, for runners as fast as he
  is. Every value changes. (#1763)
- **MLB:** `mlb_stolen_base_value`'s `sb_run_value` is now what the runner's attempts came to, steals and outs. It
  used to ignore the outcomes. The new `sb_runs_above_expected` compares that with the modeled odds. (#1763)
- **MLB:** a list left inside one cell of a Stats API table (`runners`, `play_events` in `mlb_play_by_play()`, ...) is
  now JSON text; it was Python's `str()` of the list. Read it with `json.loads`, not `ast.literal_eval`. (#1951)
- **Savant:** `mlb_statcast_leaderboard_park_factors` returns its ids, counts and indexes as numbers, not text. Drop any
  cast from text, and compare ids with integers. (#1879)
- **Yahoo tennis:** the tournament and by-date functions return one row per match (sides, seeds, set scores, winner,
  round, status), not one per tournament with matches as JSON text in `events`. `return_parsed=False` still gives
  Yahoo's payload, and `parse_yahoo_shangrila(raw)` the old table. (#1881)
- **Yahoo:** `yahoo_playbook_golf_tournament` returns a dict of two frames, `stat_types` and `events`. It returned one
  frame of stat types, without the tournament; read that frame from `["stat_types"]`. (#1879)
- **Yahoo:** `yahoo_playbook_league_odds(league="ncaaf")` returns one row per game, as the other leagues do. It gave one
  row with every game in one JSON cell. The conference list Yahoo sends beside the games is no longer in the table;
  `return_parsed=False` has it. (#2104)

### Added

- **`load_mlb_park_outlines()`: the shape of the outfield wall at 21 MLB parks.** One row per half degree from foul line
  to foul line, in feet from home plate, with the seasons each outline holds for. Measured in USGS lidar, good to about
  3 ft; join it on `venue_id`, keeping seasons from `valid_from` to `valid_to`. (#2135)
- **`load_nfl_espn_pbp()`:** reads the `espn_nfl_pbp` release, ESPN's NFL play-by-play with the parsed play, EPA, WPA
  and fourth-down columns, 2002 through the current season. (#1928)
- **AHL, OHL, QMJHL, ECHL:** `ahl_arena_adjusted_shots` takes out each arena's habit of recording shots too near the
  net or too far from it, which is 1 to 2 feet on average in these leagues. (#1927)
- **AHL, OHL, QMJHL, ECHL:** `ahl_shot_value` (and `ohl_`, `qmjhl_`, `echl_`) gives every shot on goal its expected
  goals, from a new bundled model of those leagues, with strength, danger, rebounds, flurries and location. (#1927)
- **AHL, OHL, QMJHL, ECHL:** `ahl_team_games`, `ahl_goalie_games` and `ahl_shooter_games` give one row per game and
  team, goalie or shooter. Team and goalie rows are split by strength, with time; goalies get goals saved above
  expected. (#1927)
- **Analytics:** `analytics.chain_maps` turns NBA, WNBA, college basketball, NFL, CFB, NHL and MLB play-by-play into
  one transition table: from each state, what happens next, how often, and what it is worth. (#1839)
- **Analytics:** `fantasy_luck` and `fantasy_playoff_odds` show who won more than their scores deserved, and who makes
  the playoffs from here, in any public ESPN or Sleeper head-to-head points league. (#1953)
- **Argentina's Liga Nacional and Liga Femenina:** `basketball.laliganacional` reads the current season's schedule,
  standings, rosters, box scores, plays and shots of both leagues from laliganacional.com.ar (#2095)
- **Baseball:** 19 `espn_mlb_*()` tables and nine `espn_college_baseball_*()` twins: rosters, depth charts, team
  statistics and records, rankings, leaders, futures, free agents, contracts and player game logs, checked against
  baseballr on the same responses. (#2053)
- **Baseball:** `espn_college_baseball_pbp()`, `espn_mlb_game_all()`, `espn_college_baseball_game_all()` and
  `helper_espn_mlb_pbp()`, checked value for value against baseballr on real games. (#2022)
- **Baseball:** `espn_mlb_pbp()` and `espn_college_baseball_pbp()` name five of a play's participants, up from three:
  new columns `athlete_id_4` and `athlete_id_5`. (#2050)
- **Baseball:** `espn_mlb_wp()`, `espn_mlb_betting()`, `espn_mlb_game_info()`, `espn_mlb_game_probables()` and
  `espn_mlb_team_odds_records()`, checked value for value against baseballr on real games. (#2050)
- **Baseball:** one team's score and records and one player's line and roster entry in a game:
  `espn_mlb_game_{team_score,team_records,player_box,team_roster_entry}()` and the
  `espn_college_baseball_game_*()` twins, checked against baseballr. (#2050)
- **Basketball, Spain (FEB):** `feb_results()` takes a `phase_id` and a `round_id` from the page's own menus: every
  group, the playoffs and the cups, round by round. `feb_schedule()` and `feb_standings()` take a `phase_id`; the
  calendar has the regular season's groups only. They returned only what the page shows first. (#2092)
- **Basketball, Taiwan (TPBL):** `tpbl_pbp()` returns the play-by-play of a finished game since 2024-25: shots with
  their place, fouls, rebounds, turnovers and substitutions, with the score after each play. (#2092)
- **Basketball, Taiwan (TPBL):** `tpbl_roster()` has the players' `birth_date`, and raw answers keep a player's
  `meta.birthday`; before, the reader took it out. Contact fields and other people's birth dates are still
  taken out. (#2171)
- **Basketball:** `basketball_team_games()` and `basketball_percentiles()` build the 1st to 99th percentile of 24
  team-game rates for an NBA, WNBA or college season. (#1775)
- **Basketball:** `hunbasket_*` reads Hungary's NB I/A, men and women, from hunbasket.hu: schedules, standings, box
  scores, rosters and player careers from 2008-09, play-by-play from 2017-18 and shot positions from 2021-22. (#2095)
- **Basketball:** `load_mbb_percentiles`, `load_wbb_percentiles`, `load_nba_percentiles`, `load_wnba_percentiles`: the
  1st to 99th percentile of each team-game rate in a season. (#1791)
- **Basketball:** `mpbl_*` (Philippines), `ibl_*` (Indonesia), `sbl_herr_*` / `sbl_dam_*` (Sweden, men and women) and
  `urvalsdeild_*` (Iceland) in `basketball.genius`: schedule, box scores, play-by-play and shots by season. (#2131)
- **CFB box score:** the team row adds `first_downs` and its `passing_` / `rushing_` / `penalty_first_downs` parts,
  touchdowns included unless goal-to-go: ESPN's count in 57.3% of 2006-26 team-games, 16.8% for the `*_created` sum.
  `espn_cfb_adv_team` and `espn_cfb_adv_team_gamelog` gain them once the games are reprocessed. (#1677)
- **CFB models:** `tools/cfb_release_cards.py upload` refuses a card whose shape (keys, array dimensions, value
  types) differs from the release's, failing closed, unless `--allow-card-shape-change` names the card and the
  cfbfastR version that reads it; `check` and `snapshot` report shape changes too. (#1676)
- **CFB models:** a guard test (and a nightly `check --live` step) fails when a `cfb_model_artifacts` card,
  gate record or booster disagrees with the bundled CFB models; `tools/cfb_release_cards.py` re-pins
  and re-uploads the cards from the bundle as the last step of a CFB model publish. (#1675)
- **CFB NCAA EP / WP:** `add_ep_wp` adds EP, EPA, WP and WPA (plus def/home/away WP) to the stats.ncaa.org
  `to_cfbfastr` frame with the bundled `ep_model` and `wp_naive`, settling a game only once it is over (`to_cfbfastr`'s
  new `game_completed`: untied, after a fourth-quarter "End of game" line or a 0:00 finish); parity gated. (#1656)
- **CFB player WAR:** `cfb_player_war` rates FBS offensive players by the nflWAR method on ESPN play-by-play,
  with naive chained WPA. Air/YAC split models from 2026, one pass model for 2014-2025, QBs only for
  2004-2013; untargeted interceptions stay with the passer. (#1657)
- **CFB player WAR:** a touchdown's WPA is valued before its try, and the try goes to no player; so does a
  later play on which ESPN's lagging score catches up a touchdown. (#1657)
- **CFB player WAR:** QBs are rated from the one pass model in every season, also in split seasons, where the
  split air model ranked starters below the low-leverage replacement QBs; receivers keep the air/YAC split. (#1657)
- **CFB player WAR:** replacement depth is set per season, as the fewest players covering the share of targets
  or rushes the NFL depths cover. (#1657)
- **CFB predictions:** Ratings carry an engine ID, preserved by published-data loaders when present.
  Pregame prediction warns on missing or mismatched provenance. Strict mode raises on known mismatches.
  The numeric scale guard remains. (#1799)
- **CFB usage loaders:** `load_cfb_usage_players`, `_position_groups` and `_teams` list these columns, null until
  the usage tags are rebuilt from play-by-play; `box_reconcile` checks the new rates and shares, and its
  `touch_share` check now runs. (#1668)
- **CFB, NFL, NBA, WNBA, MBB, WBB, MLB, NHL:** 28 loaders over ESPN's daily captures: head coaches
  (`load_<lg>_coaches`), futures (`load_<lg>_futures`), pregame lines (`load_<lg>_event_odds`), injuries and
  transactions (`load_nba_injuries`; the NFL's are `load_nfl_espn_injuries` / `load_nfl_espn_transactions`). (#2081)
- **CFB:** `calculate_cfb_player_stats()` and `calculate_cfb_team_stats()` add up passing, rushing and receiving stats
  with EPA from any set of plays, by season or game. `clean_cfb_pbp()` is cfbfastR's play cleaning in Python, equal
  to R's output on every column of 1,188,099 plays in six seasons (#1778)
- **CFB:** `cfb_committee_rankings()` orders each simulated season the way the playoff committee does, and
  `cfb_simulations(rankings=)` takes it (or any function) to seed every simulation from its own results.
  `cfb_ratings_compute_results(rating_sd="fitted")` keeps one rating error per team all season. (#1949)
- **CFB:** `cfb_game_story(pbp, schedule=...)` tells a game whose plays stop before the fourth quarter short of its
  final on the schedule's final (matched by team id) when a play carries an EPA, flagged by the new
  `summary.pbp_partial` (false in every other league's game story); the old feed's stubs stay dropped. (#1676)
- **CFB:** `cfb_ncaa_player_defense` counts tackles for loss, sacks, hurries, breakups, forced fumbles and
  recoveries per player from stats.ncaa.org play text, in seasons whose box scores leave them out. (#1998)
- **CFB:** `load_cfb_injuries()` loads the `espn_cfb_injuries` release: ESPN's college injury list as captured
  daily since 2026-09-03, one row per listed injury per `as_of_date`. (#1663)
- **CFB:** `load_cfb_matchup_features` (2014 on) and `load_cfb_matchup_line` (2015 on) load each FBS team's form before
  the game and the wide game-by-game table; `load_cfb_paper_index_games` loads the Paper Index per game. (#1960)
- **CFB:** `load_cfb_player_war()` loads the published cfbWAR seasons (2004 on) from the sportsdataverse-data
  `cfb_player_war` release: one row per season and rated FBS offensive player (`cfb_player_war()`'s 28 columns),
  with 50-draw drive-resample intervals. (#1660)
- **CFB:** `load_ncaa_mfb_player_defense`: tackles for loss, sacks, hurries, breakups, forced fumbles and recoveries
  per player and game, counted from stats.ncaa.org play text, 2013 onward. (#2079)
- **CFB:** `parse_cfb_ncaa_pbp` names who recovered a fumble and for which team, in `fumble_recovered_by` and
  `fumble_recovery_team`. (#1998)
- **CFB:** `project_cfb_yards(season, week)` projects each team's passing and rushing yards and splits them among
  its players, with an 80% range. It beat the season average in 2025 and 2026, which it was not fitted on. (#1984)
- **CFB:** Audit scoring-event attribution, EP field position and per-play WPA accounting. (#1729)
- **CFB:** Report exact, ambiguous and absent evidence for jersey-only passers in offline replay. (#2064)
- **CI:** a parser PR gets a data diff: `data-diff.yml` runs every parser on the committed fixtures at the base and head
  (`tools/pr_data_diff.py`) and posts one sticky comment of the frames that changed (columns, dtypes, rows, null rates,
  % of values changed, id dtypes) and of what was not compared; it never fails on a diff. (#1676)
- **CLI:** `call` and `load` write a table preview, CSV, JSON, NDJSON or Parquet; `sdv doctor`, `sdv config` and
  `sdv --install-completion` check the install, keep defaults and set up shell completion. (#1676)
- **CLI:** `sdv call <league> <function>` runs any public function, with flags and help built from its own
  signature and docstring; `sdv load <loader> --seasons ...` loads release data season by season with progress.
  (#1676)
- **CLI:** `sdv call` on a function that returns several frames previews each one, and `--format json` writes
  every frame's rows; `csv`, `ndjson` and `parquet` exit 2. (#1676)
- **CLI:** `sdv search`, `sdv docs` and `sdv columns` read the sdv-docs index (functions, parameters, returns
  tables, endpoints, datasets, R equivalents) without importing the package. (#1676)
- **College baseball:** `load_ncaa_baseball_espn_team_crosswalk` and `load_ncaa_baseball_espn_schools` map
  stats.ncaa.org teams to ESPN's college-baseball team ids, 2010 to 2026. (#2081)
- **College basketball:** `college_shot_events()` and `college_shot_attempts()` feed men's and women's shots to
  `rolling_windows()` and `metric_curves()`. (#1775)
- **College basketball:** `link_floor_names` matches on-floor names the roster spells differently, an option for
  on-court ratings that drop such possessions by default. (#2089)
- **College basketball:** `load_mbb_rolling_windows`, `load_wbb_rolling_windows`: every Division I shooter's make rate
  over the last 50 and 200 attempts, from the ESPN shots, with ids cast to Int64. (#1791)
- **College basketball:** `load_ncaa_mbb_metric_curves`, `load_ncaa_wbb_metric_curves`: field-goal percentage by shot
  distance for the league, every team and every player. (#1791)
- **College basketball:** `mbb_adjusted_breakdowns` / `wbb_adjusted_breakdowns` (and `adjusted_breakdowns` for frames
  you already hold) give each team's raw, opponent-adjusted and shrunk shooting, offensive rebounding and three-point
  share rates, for the four men's and five women's rate sides that held up on seasons not used to choose them. (#1992)
- **College basketball:** `solve_rapm_league(prior_variance=True)` widens the RAPM standard errors for the
  error of an estimated prior mean, read from `orapm_prior_se` and `drapm_prior_se` on `prior_mean`. Off by
  default; the ratings do not change. (#2078)
- **College:** `load_mbb_ncaa_tournament_games`, `load_wbb_ncaa_tournament_games` and four
  `load_ncaa_softball_*group*` loaders cover NCAA tournament games and softball conferences. (#1960)
- **Docs:** `load_field_descriptions()` loads what every returned column means as one table: about 229,500 columns of
  7,870 functions, 95% described, filtered by league or function. It is the reference pages' own text, rebuilt with each
  change to them. The `sdv-docs` index gains 8,063 descriptions the pages had and it lacked (#1790)
- **Docs:** a "Model write-ups" section in the guides says how five models were tested and where they
  fall short: basketball live win probability, possession value, current player impact, MLB player
  value and PWHL live win probability. (#2130)
- **ESPN lists:** The lists ESPN answers with links only (venues, coaches, players, seasons, positions and more, in 51
  leagues) take `follow_links=True`: it fetches each link, ten at a time, and returns the details as columns, as in
  `espn_nba_venues(follow_links=True)`. The default result is unchanged. (#2122)
- **ESPN power index:** `load_{nfl,nba,wnba,mbb}_team_power_index` load ESPN's FPI and BPI tables, one row per team
  and read date: NFL from 2015, NBA from 2017 (no 2021), WNBA from 2023, men's college from 2008. The current season
  gains a row per team every day. (#1780)
- **ESPN:** `espn_<league>_league_calendar` (Core v2 `calendar/{calendar_type}`): the listed dates and each season
  type's weeks (label, start, end), and `espn_<league>_season_draft_rounds` (Core v2 `draft/rounds`, one row per pick).
  (#1676)
- **ESPN:** `espn_transactions_snapshot`, `espn_coaches_snapshot`, `espn_futures_snapshot` and
  `espn_event_odds_snapshot` (with `parse_*_snapshot` flatteners) stamp ESPN's current-state transactions, coaches,
  futures and scoreboard odds with an `as_of_date`; transactions carry a dedupe `transaction_key`. (#1676)
- **Fantasy leagues, OpenF1, sumo and ultimate:** 83 functions for MyFantasyLeague (`mfl_*`), Fleaflicker
  (`fleaflicker_*`), OpenF1 (`openf1_*`), Sumo-API (`sumo_*`) and the Ultimate Frisbee Association (`ufa_*`).
  None needs a key; OpenF1's data is non-commercial, and Sumo-API asks for a credit line. (#2128)
- **Football game excitement:** `cfb_game_excitement` and `nfl_game_excitement` score every game's GEI, lead
  changes and biggest swing from per-play WP, ranked within the season like basketball's
  `season_game_excitement`; the GEI is Game on Paper's `calculateGEI` on the ESPN-processed plays. (#1638)
- **Football tendencies:** `tendencies()` reads an optional Boolean `ctx_tie` / `def_ctx_tie` column and counts
  `ties_{context}` / `def_ties_{context}` beside the wins, so losses are games minus wins minus ties. Without the
  column the output is unchanged, and `win_rate_{context}` stays wins over games. (#2080)
- **Football usage box:** player and position-group rows gain `adot` (`air_yards` / `air_yards_targets`), and
  `rz_touch_share` / `rz_target_share` over `team_rz_touches` / `team_rz_targets`; `team_usage` gains `touches`,
  `rz_touches`, `so_touches`. `aggregate_usage_box` recomputes them from season sums, never a mean of games. (#1668)
- **Formula 1:** `f1_season_results(season)` returns every finish of a season (one row per driver per race) in about
  five requests, where `f1_results` needs one per race (#1788)
- **Fox play-by-play:** `fox_nba_pbp`, `fox_wnba_pbp`, `fox_mbb_pbp`, `fox_wbb_pbp` and `fox_nhl_pbp` return Fox's
  running score as `left_score` and `right_score`, null where Fox sends none. (#1885)
- **Fox:** the eight `fox_<league>_league_leaders` functions gain a `leaderboard` column first. Fox stacks several
  top-25 boards in one frame, each with its own columns, so `ppg` or `pyds` is filled on its own board only; the
  passing yards board is on `page=1`. (#1822)
- **German ProA (2. Basketball Bundesliga):** 12 functions on the league's own site, seasons 2014-15 to now: schedule,
  standings, rosters, season totals, player profiles and game logs, and for each game the header, period scores, box
  scores, play-by-play and shot positions (`proa_schedule()`, `proa_pbp()`, `proa_shots()`). (#2095)
- **Hockey:** `hockeytech.hockey_league_translation(crosswalk, league, season)` turns last season's scoring in one
  league into the goals, assists and points a game expected in another: the NHL and 18 HockeyTech leagues. (#2132)
- **Hockey:** `hockeytech.hockey_player_crosswalk(seasons)` matches players across the NHL and the 20 HockeyTech leagues
  by name, birth date and season, and `hockeytech.hockey_league_overlap()` counts the players each pair of leagues
  shares. Birth dates are read while it runs and not returned. (#2121)
- **Italian league:** `lba_calendar` takes a `stage` of the playoffs (5 quarterfinals, 6 semifinals, 7 finals); without
  a round it returns all of the stage's games. The 2023-24 playoffs number the games of every stage from 1, and the
  site answered "round 1" with the semifinals only: that call now raises `AssetFetchError` and asks for a stage. (#2047)
- **Italy's Serie A2 men (LNP):** new `sportsdataverse.basketball.lnp`, ten functions from schedule to player seasons.
  Box scores go back to 2001-02, play-by-play to 2017-18 (2012-13 without players or clock). The site has no
  regular-season games for 2003-04 and 2004-05, and no shot positions. (#2095)
- **Ladies European Tour:** 13 functions on the tour's own data files, from 1979: `let_schedule()`, `let_leaderboard()`,
  `let_hole_scores()`, `let_results()`, `let_prize_money()`, `let_tee_times()`, standings, statistics and players.
  Each calls the source when you run it; no key is needed. (#1828)
- **Loaders:** 14 loaders for basketball tables built from the published releases: officials by season, team and
  player splits by game (`load_{nba,wnba,mbb,wbb}_game_team_splits` and so on) and NBA and WNBA shots
  with the ten players on the court (`load_{nba,wnba}_shot_lineups`). (#2046)
- **MBB / WBB:** `load_mbb_team_adjustment_ledger` (2005+) and `load_wbb_team_adjustment_ledger` (2017+) load how each
  game adds up to a team's season AdjEM. `main_group=True` and `team_names=True` on `mbb_adjustment_ledger` and its
  women's twin leave out teams with no schedule link to the rest and add display names. (#1784)
- **MBB / WBB:** `load_ncaa_{mbb,wbb}_{linescore,team_stats,officials}()` load points by period, team totals by
  period and the referees of each college game, from the 2026-27 season on. (#2106)
- **MBB / WBB:** `load_{mbb,wbb}_adjusted_breakdowns()`, `load_{mbb,wbb}_head_coaches()` and
  `load_{mbb,wbb}_assistant_coaches()` load opponent-adjusted team rates and coaches by season. The coach tables are
  CC BY-SA 4.0, partly from Wikipedia. (#2178)
- **MBB / WBB:** `mbb_adjustment_ledger` / `wbb_adjustment_ledger` (frame-level `adjustment_ledger`): per game and
  team, the game's term in the season AdjO / AdjD / AdjEM, its contribution (summing to the rating) and its
  leave-one-game-out influence on AdjEM. (#1676)
- **MBB / WBB:** `mbb_transfer_moves()`, `mbb_transfer_impact()` and their `wbb_` twins: Division I transfers, each
  team's net transfer talent, and the projected change in its adjusted margin, from a model fitted on earlier
  seasons. `transfer_cohort` gains `max_gap` to find transfers who sat out; its default is unchanged. (#1678)
- **MBB / WBB:** `odds_espn_team_crosswalk()` maps The Odds API's college team names to ESPN team ids with no fuzzy
  matching; unknown or ambiguous names keep a null id and raise a warning. (#1678)
- **MBB / WBB:** the ledger is gated on the real 2024-25 seasons: contributions sum to 6e-13, and the influence equals
  independent reruns to 1e-10 on 100 sampled games plus every team's-only game (216 men's, 189 women's). (#1676)
- **MBB, WBB:** `build_mbb_season_wp()` and `build_wbb_season_wp()` take `pregame=`, the source of the pregame
  number: the prior-blended projection or this season's weekly ratings. (#1950)
- **MBB, WBB:** `load_ncaa_mbb_blended_rating` and `load_ncaa_wbb_blended_rating`: one college player rating from
  the box score and on-court results together, for offense, defense and both, seasons 2013 to 2027. (#2069)
- **MBB, WBB:** `mbb_college_season.tournament_field_size(season, league)`, the size of the NCAA
  tournament field. (#2138)
- **MBB/WBB season sim:** each simulated field now plays its NCAA tournament (First Four, then the 64-team
  S-curve bracket, neutral-site), adding `reach_s16_prob` .. `reach_final_prob` and `champion_prob` (null once
  an NCAA tournament game is played); the tournament has its own generator, so other columns keep their draws. (#1640)
- **MBB/WBB:** `mbb_preseason_outlook()` / `wbb_preseason_outlook()` give every Division I team a rating and
  a projected record before its season, with 80% ranges checked on the 2022 to 2026 seasons. (#2000)
- **MBB/WBB:** `parse_ncaa_bb_game_pbp(..., order_repairs=True)` adds `home_score_rebuilt` / `away_score_rebuilt`
  (made shots' points summed in play order, so they never dip) and `score_rebuilt_flag` (true where they differ from
  the posted score); null on pages that parse no shot, and the posted scores stay. (#1676)
- **MBB:** `torvik_ratings_daily`: Bart Torvik's day-dated T-Rank ratings (the time machine, 2010 on) for every
  archived day of a season, or each team's rating as of a date, read live from the host's per-season bundle
  (nothing is stored or republished). (#1676)
- **Metric registry:** `comppct` (Completion %), `passing_td` and `pass_int` entries for the `cfb.passing` and
  `nfl.passing` columns, and `cpoe` for `nfl.passing`, each with a label, format and polarity. (#1666)
- **MLB:** 22 `load_mlb_retrosheet_*` loaders read Retrosheet's data files: games and box scores from 1871 (none for
  1876 to 1894), plays from 1900, event files, game logs, rosters, schedules, transactions, people, ballparks and the
  Negro Leagues; `load_mlb_retrosheet_wpbl()` reads the 2026 women's league. (#1905)
- **MLB:** 27 `load_mlb_lahman_*` loaders read the Lahman Baseball Database, 2025 edition: season stats since 1871,
  postseason, teams, managers, awards, Hall of Fame votes, All-Star games, salaries and colleges. Data by SABR under
  CC BY-SA 3.0: anything adapted from it keeps that license. (#1912)
- **MLB:** `load_mlb_chadwick_names()`, `load_mlb_chadwick_countries()` and `load_mlb_chadwick_links()` read the rest of
  the Chadwick Bureau's register: other names, country codes and outside ids. (#1905)
- **MLB:** `load_mlb_officials(seasons)` loads each game's umpires and positions from 1988 on, regular season and
  postseason; the 1988 to 1999 records are often partial. (#1769)
- **MLB:** `load_mlb_team_ids()` lists every team's Lahman, Retrosheet, Baseball-Reference, MLB and ESPN ids by
  season since 1871. Data by SABR under CC BY-SA 3.0. (#1921)
- **MLB:** `load_ncaa_baseball_player_batting_from_pbp` loads college batting lines added up from the plays for 2013 and
  2015-2023, whose NCAA box pages have no numbers. Not official: about 98% of lines match where both exist (#1869)
- **MLB:** `mlb_game_officials(game_pk)` returns a game's umpires, one row each with the position worked, and
  `parse_mlb_api_officials()` reads the same rows from a saved boxscore or live feed. (#1763)
- **MLB:** `mlb_game_pks`, `mlb_probables`, `mlb_batting_orders` and `mlb_game_info`, for the majors and every level of
  the minors; `mlb_stats` and `mlb_stats_leaders` take a position, a span of days and split codes. (#1974)
- **MLB:** `mlb_playerid_lookup()` finds players' MLBAM, Retrosheet, Baseball-Reference and FanGraphs ids from
  their names, and `mlb_playerid_reverse_lookup()` names from ids. (#1921)
- **MLB:** `mlb_spin_direction_comparison()` compares the spin direction of two pitches for every pitcher who
  throws both, 2020 on. (#1921)
- **MLB:** `parse_mlb_api_runners()` and `parse_mlb_api_pitches()` turn a raw play-by-play, live feed or win
  probability payload into one row per runner movement or pitch, in the `mlb_runners` and `mlb_pitches` columns. (#1951)
- **MLB:** `sb_attempts_from_statsapi()` finds every steal attempt in StatsAPI game feeds, with its catcher and pitch;
  Savant's pitch text narrates about 1 in 10. On its `catcher_throw` rows `mlb_catcher_throwing()` matches Savant's
  season values at r 0.86 to 0.93, 2016-2026. (#1679)
- **MLB:** Add experimental `mlb_player_value` and `mlb_player_value_parts`: runs above average and above
  replacement in 12 parts, with an 80% range, from 1988. It trails last season's run difference at predicting
  wins. Also `mlb_event_run_values`, `mlb_park_run_factors`, `mlb_runs_per_win`, `retrosheet_fielding_time`. (#1983)
- **MLB:** run and win expectancy by era (`mlb_retrosheet_run_expectancy`, `mlb_retrosheet_win_expectancy`), the
  value of every play, and team Elo since 1871 (`mlb_retrosheet_elo`), all from Retrosheet. (#1974)
- **MLS shots and match events:** `mls_match_events()` reads one match from the league's own feed: every shot with
  its location, xG, shooter and assist, plus fouls, cards, corners and substitutions. For personal, noncommercial use
  under the MLS terms; no dataset is published from it. (#1954)
- **MLS:** `mls_match_commentary(match_id=)` reads the text commentary of one match, one row per item, first item first.
  `event_id` joins it to the shots and events of `mls_match_events`. Personal, noncommercial use only. (#2077)
- **MLS:** `mls_match_report()` turns one match into six tables: score, team and player totals, shot map, running xG
  and key moments with the commentary's sentence. `mls_match_report_tables()` builds them from saved bodies. (#2090)
- **Model studies:** last season's NBA and WNBA player ratings on the games of 2014 to 2026, read once under the
  1999 to 2013 rule. `rapm`, `adj_rapm`, `box_prior` and `reml_rapm` pass in both leagues, as before; `spm` fails, and
  `bpm` and `boban_projected_rating` pass only in the NBA. No published rating changes. (#2085)
- **Model studies:** three basketball checks under `tools/models/`: flags for little-used players in plus-minus (gain
  comes from the real lineups, not the ratings), minutes when a player is out (likeness adds two seconds), and when a
  trailing college team should foul (plays alone can't say). No published model changes. (#2100)
- **Model studies:** three checks under `tools/models/`: NBA RAPM on points against a multinomial of point values
  (points win), whether football EP and WP miss in runs (EP no, WP gives back part of its last move), and how many
  leaderboard names survive a false-discovery correction. No published model changes. (#2082)
- **Model studies:** three more checks under `tools/models/`: a smoother football win probability (misses less in runs,
  scores the same), NBA aging curves that fill in the seasons after players leave (closer, but fails its rule), and one
  expected goals model for the NHL and PWHL (no better than one each). No published model changes. (#2088)
- **Model studies:** two more checks under `tools/models/`: a range on college fourth-down calls (honest, but its clear
  calls repeat 87% of the time, short of the 90% asked) and real margins in season simulators (better margins in the
  college leagues, no difference to who wins). Neither passes, and no published model changes. (#2091)
- **Model validation:** Check pitcher value direction and reproduce basketball training designs. (#1915)
- **Models** Audit bundled table provenance, recover five college player-value trainers, and record
  holdout evidence for basketball sample sizes and MLB pitching candidates. Existing model weights
  and ranking rules stay in place. (#1898)
- **More ESPN sports:** 279 functions in eight new modules: `racing` (Formula 1, IndyCar, NASCAR), `mma`, `rugby`,
  `rugby_league`, `australian_football`, `volleyball`, `water_polo` and `field_hockey`. They cover scores, results,
  standings and athletes, plus box scores and play-by-play where ESPN has them. (#1808)
- **National Lacrosse League and amateur golf:** 20 functions. `nll_*` reads the league's own feed (`nll_schedule()`,
  `nll_match_player_stats()`); `wagr_*` reads the World Amateur Golf Ranking, college events included (`wagr_events()`,
  `wagr_event_results()`). Each calls the source when you run it; no key is needed. (#1827)
- **NBA / WNBA team strength:** `nba_team_strength_from_frames()` builds the `nba_team_strength` table from
  possessions and schedule frames you already hold. It raises when they disagree: a `game_id` not the league's 10
  digits, a game missing or unscored in the schedule, a repeated possession, or shots that miss the points. (#1676)
- **NBA / WNBA:** `load_nba_stats_gravity`, `load_nba_stats_leverage` and `load_wnba_stats_gravity` load the leagues'
  player gravity and leverage boards. (#1960)
- **NBA / WNBA:** `nba_player_possessions_ended()` and `wnba_player_possessions_ended()` give the share of defensive
  possessions a player ends with a steal, a block the defense recovers or a charge drawn, with season ranks. Charges
  start in 2015-16 for the NBA; the WNBA doesn't publish them, so `charges_drawn` is null there. (#1958)
- **nba / wnba:** `season_game_excitement()` takes `rated_home_probs`, a rated pregame home win probability per
  `game_id`, so a game without a betting line gets the same excitement index as its win-probability chart when that
  chart starts from the rating (`score_win_prob(rated_home_prob=)`). (#2001)
- **NBA and WNBA:** `load_nba_stats_team_strength()` and `load_wnba_stats_team_strength()` load adjusted team
  ratings, schedule strength, pace and the four factors for every season since 1996-97 (WNBA: 1997). (#1775)
- **NBA and WNBA:** `{nba,wnba}_player_factor_rapm` also split `o_rapm` / `d_rapm` by transition: how often, scoring in
  transition and scoring the rest of the time, each with ranks and a standard error (32 new columns, 103 in all). Null
  for a season whose possessions carry no `is_transition`. Scoring in transition barely repeats year to year. (#1989)
- **NBA and WNBA:** the raw stats stores also read captures saved as `.json.gz`. The new
  `sportsdataverse.raw_source` reads any raw data repo from a local checkout (`SDV_RAW_ROOT`) or GitHub. (#2106)
- **NBA current impact:** `center_current_impact()` shifts `nba_current_impact()` ratings so 0 is the league average
  (possession-weighted, last 365 days). Uncentered, the published 2007-2027 ratings sit 0.56 to 1.10 per 100 too high.
  Ranks and gaps between players on a date do not change. (#1907)
- **NBA Stats:** `nba_stats_iststandings()` returns the NBA Cup group or wild-card standings, one row per team with its
  four group games side by side, from 2023-24. (#1769)
- **NBA, WNBA, MBB, WBB:** `calculate_<league>_player_stats()` and `calculate_<league>_team_stats()` add up box-score
  stats, possessions, ratings and the four factors from any set of ESPN plays, by season or game. Each stat equals the
  box score in 98.6% or more of 2025 player games (#1785)
- **NBA, WNBA, MBB, WBB:** `espn_<lg>_pbp` has `shot_value` (2 or 3) on makes and misses, null where neither
  the text nor ESPN's fields say. (#1863)
- **NBA, WNBA:** loaders for player stints, units of one to five players and on/off by game (`load_nba_game_stints`,
  `_units`, `_on_off` and the WNBA twins; 1997 on), `load_nba_stats_game_rotations` / `_hustle`,
  `load_nba_timeout_habits_team` / `_coach` and `load_wnba_stats_matchups`. (#2081)
- **NBA/WNBA capture:** a daily `capture_season(refresh=True)` keeps `coachingstafflog/{season}/{team}.json`, with
  every coach a team has listed this season and when each came and went. (#1999)
- **NBA/WNBA/MBB/WBB:** `*_situational_team()` counts each split's shots, free throws and turnovers on both
  ends; the college team tables gain the `chance` family (second and first chances). (#1986)
- **NBA:** `load_nba_best_stretches` rates every player over each run of one to five seasons, and
  `load_nba_players_from_college` and `load_nba_college_seasons` link college seasons to NBA careers. (#2015)
- **NBA:** `load_nba_stats_l2m()` reads every play the league reviewed in a Last Two Minute report since 2018-19, with
  its grade, and `load_nba_stats_referee_assignments()` the crew announced for each game since December 2015. (#2233)
- **NBA:** `load_nba_stats_matchups(season_type=...)` reads the tag's playoff files: `"regular-season"` (the
  default, as before), `"playoffs"` (2017-18 on), or `None` for both, the values `load_nba_stats_matchups_rollup`
  takes. (#1675)
- **NBA:** `load_nba_stats_shooting` loads nine tables of shooting by zone (1996-97 on), tracked shots and shot defense
  (2013-14 on) from stats.nba.com. (#2015)
- **NBA:** `nba_draft_model` adds `proj_value_4y` + an 80% interval; `nba_rookie_projection` adds
  `_p10`/`_p90` columns. Level gate FAILED (bias -0.284/-0.350/-0.270 vs ±15%; rank, MAE, coverage pass);
  the columns ship with that known bias. Read values as ranks. (#1676)
- **NBA:** `nba_model_validation.reliability(prior_for=...)` builds a separate prior for each half, and
  `validate_model(reliability_prior_for=...)` passes it on. One prior for both halves inflates the score. (#1877)
- **NBA:** `nba_projected_box` gives every player's next game before tip-off: chance of playing, minutes, points,
  rebounds, assists, threes, steals and turnovers, adding up to 240 minutes and the team's points. `project_box` runs
  it on frames in hand and `grade_projected_box` scores past projections (#1994)
- **NBA:** `NBA_STAT_MEMORY_PARAMS` holds the settings of the daily rating built on per-stat memory.
  `tools/gate_stat_memory.py` tests it against `nba_current_impact`: 0.53 basis points less squared error on
  2014-2026, better in 12 of 13 seasons. Off by default, and no published rating changes. (#1802)
- **NBA:** `nba_stats_playernextngames()` lists a player's coming games, and 41 `nba_stats_*` functions take
  `ist_round_nullable` for NBA Cup games. `nba_live_scoreboard()`, `nba_live_odds()` and `wnba_live_scoreboard()`
  read the leagues' live files. (#1919)
- **NBA:** `player_stat_games()` and `stat_line()` track each box stat with its own memory instead of one
  365-day window; `box_prior_features(line=)` and `current_impact_prior(line=)` accept the result. Off by
  default, and no published rating changes. (#1794)
- **NBA:** loaders for the `nba_current_impact`, `nba_shot_value`, `nba_tracking_value`, `nba_playtype` and
  `nba_play_context` releases: `load_nba_current_impact()`, `load_nba_shot_value()`, `load_nba_shot_xfg()`,
  `load_nba_tracking_value()`, `load_nba_playtype()` and `load_nba_play_context_{team,lineup,player,shots}()`. (#1663)
- **NBA:** the in-game WP model card's reliability table carries game-clustered bootstrap CIs, and a committed
  recheck script (`tools/models/nba_prediction/nba_wp_reliability_recheck.py`) reruns the check. (#1676)
- **NCAA basketball capture:** `--tab team_stats|officials` backfills one contest tab for games already
  captured, into its own files (`raw_tabs/`), and the parse stage reads them. (#1749)
- **NCAA capture:** `--refresh-before DATE` on the roster stage (`refresh_before` in `capture_rosters()`) fetches
  again each roster page saved before that day, so a finished season's pages show its final records. A new page
  without the roster or the coach card the saved one has replaces nothing. (#1966)
- **NCAA:** `sportsdataverse.scrape.ncaa.games` stores the game pages of a finished stats.ncaa.org season for any of
  the site's sports: it takes the games the daily scoreboards link to and saves each with all the tabs the site has for
  it, umpires included where the site lists a crew. (#1810)
- **NCAA:** `sportsdataverse.scrape.ncaa.pages --set players` stores stats.ncaa.org's player pages for the players on
  stored rosters who had a game. It fetches one page a career, apart from a few pages the site was slow to serve: a
  player has another id every season, and each shows all of them. (#1909)
- **NCAA:** `sportsdataverse.scrape.ncaa.pages --set teams` also stores stats.ncaa.org's team season statistics in
  every category, all national ranking lists and the coaches' career pages. (#1774)
- **NCAA:** `sportsdataverse.scrape.ncaa.pages` stores stats.ncaa.org's team-history, coach, attendance,
  schedule-strength, game-length and NET/RPI pages, resuming from the files on disk. (#1767)
- **NFL / NBA / NHL:** daily snapshots kept since December 2026: `load_nfl_futures`, `load_nhl_futures`,
  `load_nfl_coaches`, `load_nfl_odds`, `load_nba_odds`, `load_nfl_yahoo_injuries` and `load_nfl_transactions`. (#1960)
- **NFL air yards from Shield:** with `source="shield"` every charted throw has `airYards`, and completions without a
  lateral have `yardsAfterCatch`, so `air_yards`, `yards_after_catch`, `cp`, `cpoe` and the box's AirYds, aDOT,
  CompAirYds and YAC fill as they do from ESPN. (#2080)
- **NFL play-by-play:** penalty first downs of 2002-2004, inferred from the next snap because ESPN's text doesn't name
  them. 56-64% of those team-games now equal ESPN's total. (#1681)
- **NFL rebuild review** Maintainers can record the installed revision and punt table digest, then compare two
  season files by game and play. The report lists changed values, moves, additions and removals. (#1916)
- **NFL team box:** `first_downs` and its passing, rushing and penalty parts. 88% of team totals match ESPN.
  As in ESPN's box, a play that gained the line and also drew a penalty first down counts in both parts. (#1681)
- **NFL usage box:** `air_yards`, `air_yards_targets` and `adot` stay null: NFL play-by-play charts air yards on
  completions only, so a per-target aDOT there would be air yards per reception. (#1668)
- **NFL:** 13 `nfl_ngs_trends_*` functions read NFL.com's Next Gen Stats team trends, 2018 on: weekly EPA,
  tendencies, situational rates, playoff odds and leverage, coaches and written insights. They call NFL.com
  live each time and store nothing. (#1948)
- **NFL:** `load_nfl_contract_seasons()` (cap and cash by player and season) and `load_nfl_contract_history()` (one row
  per contract and team) unnest nflverse's contracts file once per player. The figures are Over The Cap's:
  non-commercial use only. (#1779)
- **NFL:** `load_nfl_player_war`, `load_nfl_team_summaries`, `load_nfl_passing`, `load_nfl_team_week_profile`,
  `load_nfl_adjusted_breakdowns`, `load_nfl_special_teams_phase` and `load_nfl_play_participants` (the players ESPN
  credits on each play, 2014 on). (#2081)
- **NFL:** `load_nfl_team_box`, `load_nfl_adv_team` and `load_nfl_paper_index_games` load team boxes, the advanced
  box's team section and the Paper Index per game, 2002 on. (#1960)
- **NFL:** `nfl_adjusted_breakdowns` and `nfl_special_teams_phase` bring the college boards to the NFL with
  constants refit on NFL seasons; `nfl_team_week_profile` builds the per-game offense-vs-defense matchup table
  with neutral-script tendencies and season-to-date values from strictly earlier weeks. (#1667)
- **NFL:** `nfl_play_text_cpoe()` estimates each passer's completion percentage over expected during a game, from
  the play text, while ESPN has no air yards on incompletions. Half of games land within 2.5 points. (#2150)
- **NFL:** `nfl_player_war` ports nflWAR (Yurko, Ventura and Horowitz 2019) to our model play-by-play:
  WPA wins above replacement per season for QBs, RBs, WRs and TEs, with a drive-resampled interval;
  it matches the R package on real 2017 games. (#1648)
- **NFL:** a study of expected completion percentage for the passing box (`tools/models/nfl_game_state_completion`).
  The game situation alone says no more than completion percentage; adding the play text's short or deep, middle and
  quarterback hit passes its written rule on 2026. Nothing is shipped. (#2105)
- **NHL and MLB models:** `tools/fit_nhl_goals_per_win.py` and `tools/models/mlb_pitching/fit_era_siera.py` fit
  goals per win and `siera_coef` from published data, and compare the seeded `x_era` baselines with real ones. (#2127)
- **NHL depth charts:** `load_nhl_depth_charts` reads ESPN's daily NHL depth charts (Default, Power Play and Penalty
  Kill groups) from the `espn_nhl_depthcharts` release, from 2026-27 on, keyed on ESPN ids. (#1676)
- **NHL, PWHL:** `nhl_unit_ratings` and `pwhl_unit_ratings` with `players=` (the rosters) rate real forward lines and
  defence pairs, with the players' names and all of the unit's expected goals. Without it a unit is still any three (or
  two) skaters on the ice. (#1931)
- **NHL:** `load_nhl_edge_skater_season`, `load_nhl_edge_goalie_season`, `load_nhl_edge_team_season` and
  `load_nhl_edge_skating_value` load the published NHL EDGE tracking tables from 2021-22 on: skating speed and
  distance, shot speed, zone time and shots by distance. (#2023)
- **NHL:** `nhl_arena_adjusted_shots` takes out each arena's habit of recording shots too near the net or too far
  from it. It matters most before 2023-24. `pwhl_arena_adjusted_shots` does it for the PWHL. (#1911)
- **NHL:** `nhl_edge_season()` gathers the league's puck and player tracking pages into one row per skater, goalie or
  team, 2021-22 onward, and is the `detail_frames` input `nhl_edge_skating_value()` lacked. `nhl_edge_season_ids()`
  lists a season's ids and `nhl_edge_season_rows()` builds the same table from saved pages. (#1959)
- **NHL:** `nhl_game_pbp(game_ids)` returns a game's play-by-play with expected goals while it is being played, in the
  shape of `load_nhl_pbp_full`; `include_shifts=True` adds line changes and the players on the ice.
  `nhl_web_pbp_to_full()` converts saved payloads without a request. (#2129)
- **NHL:** `nhl_line_games` gives the same counts for each forward line and defence pair, with the hits, takeaways,
  giveaways, faceoffs, blocks and penalties on both sides and the line's ice-time rank in the game. (#1911)
- **NHL:** `nhl_player_projection(season)` projects goals, assists, shots, hits, blocked shots, games and ice time for
  every skater of the last three seasons. It does not use age yet, so it runs high past 28. (#2077)
- **NHL:** `nhl_projected_starters()` uses pregame goalie reports to choose starters for `nhl_goalie_saves()`
  and keeps the original model probabilities. (#2168)
- **NHL:** `nhl_shot_quality` also scores the shots that open a period or follow a delayed penalty, which `nhl_xg`
  leaves empty. (#1911)
- **NHL:** `nhl_shot_quality` scores the chance a shot goes in, is on goal, leaves a rebound or is frozen. It reads a
  local `model_dir` until its models are released; `nhl_xg` and every table built on it are unchanged. (#1911)
- **NHL:** `nhl_shot_shift_context` says, for every shot, how long the shooter and both sides had been on the ice,
  the forwards and defenders out, and the length and time left of each side's penalty. (#1911)
- **NHL:** `nhl_shot_value` gives every shot attempt its flurry-adjusted, score and venue adjusted and created
  expected goals, its danger band and what happened next; `nhl_shot_value_summary` sums them per shooter, team or
  goalie. `nhl_shooting_talent` and `nhl_deserve_to_win` read the same frame. (#1911)
- **NHL:** `nhl_skater_games` gives every skater's game by situation: ice time, shifts, shots, expected goals and
  attempts on the ice and on the bench, and game score. `nhl_skater_totals` sums it over a season. (#1911)
- **NHL:** `nhl_skater_rapm`, `nhl_special_teams_value`, `nhl_unit_ratings`, `nhl_skater_war` and `nhl_goalie_gsax` take
  `xg_model="v2"` to score with `nhl_shot_quality`, against league rates fitted on that model. The default is
  unchanged. (#1929)
- **NHL:** `nhl_starting_goalies()` gives the chance that each of a team's goalies starts, for every game played and
  each team's next one. On seasons it was not fitted on, its first choice started 77% of the time. (#1982)
- **NHL:** `nhl_team_games` and `nhl_goalie_games` give one row per team, or per goalie, for each game and situation:
  time, shots and expected goals for and against, goals saved above expected, and box counts. (#1911)
- **NHL:** Request native play IDs with `include_source_event_id=True` while retaining the existing ordinal keys.
  Shift changes have no native ID. (#2204)
- **NHL:** ten loaders over the ratings and pregame tables, 2010 on: `load_nhl_skater_war`, `_skater_rapm`,
  `_goalie_gsax`, `_team_ratings`, `_unit_ratings`, `_special_teams_value`, `_game_predictions`, `_player_props`,
  `_score_distribution` and `_total_goals_distribution`. (#2081)
- **NHL:** the league's play-by-play and shift charts map onto the shared play-by-play record
  (`sportsdataverse.nhl._canon_adapt`, internal for now), checked against the league's own box scores. (#2110)
- **Open cricket data:** 10 functions read Cricsheet's files: `cricsheet_matches()`, `cricsheet_innings()`, every ball
  with `cricsheet_deliveries()`, and a register that maps players to Cricinfo and ESPN ids. The data is under
  ODC-BY 1.0: name Cricsheet as the source. (#1827)
- **Play-by-play:** an internal shared play-by-play record (`_common/canon_*`). ESPN football payloads go in and come
  back exactly, and Retrosheet's baseball tables fit it. No public function uses it yet. (#1997)
- **Play-by-play:** the shared play-by-play record (internal, `_common/canon_*`) has a row for each half inning of
  Retrosheet's games: the teams, the runs, the first and last event, and how it ended. (#2009)
- **Play-by-play:** the shared play-by-play record (internal, `_common/canon_*`) takes hockey, starting with the
  HockeyTech leagues. A goal is one event, and for the PWHL, AHL, OHL, QMJHL and ECHL each play has the skaters and
  goalies on the ice. (#2035)
- **Poland's PLK and Mexico's CIBACOPA:** `basketball.plk` reads schedules, standings, players, box scores, plays and
  shots from plk.pl (2003-04 on, plays from 2005-06, shots from 2012-13). `basketball.cibacopa` reads the league's games
  with their Genius match ids, teams, standings and players (#2095)
- **PWHL:** `pwhl_in_game_win_prob()` works on `pwhl_pbp()` and `load_pwhl_pbp()` plays; it raised
  `FileNotFoundError`. It uses the NHL model's coefficients, which passed on 162 held-out PWHL games. (#2103)
- **PWHL:** `pwhl_player_box` documents both returned frames (`skaters`, `goalies`) from a live capture of game 164.
  (#1676)
- **PWHL:** `pwhl_shot_value` and `pwhl_shooting_talent` do the same for PWHL play-by-play. (#1911)
- **PWHL:** `pwhl_skater_games`, `pwhl_line_games`, `pwhl_team_games`, `pwhl_goalie_games` and
  `pwhl_shot_shift_context` give the same tables from PWHL play-by-play and shifts. (#1911)
- **PWHL:** add ESPN scoreboard, game summary, teams and standings. ESPN sent no box score or play-by-play for the
  captured game, so use the HockeyTech functions for those. The HockeyTech loaders are unchanged. (#1730)
- **Ranked player seasons:** `player_season_ranks()` in `nba`, `wnba`, `mbb` and `wbb` gives every player's per-game,
  per-36, shooting and usage rates with ranks among players over a quarter of a team's minutes. Three-point percentage
  has no rank: it never settles within one season. (#2043)
- **Release checks:** Compare staged CFB inputs, overtime cohorts and disputed NBA seasons. (#1918)
- **Release loaders for 62 tags that had none (69 loaders):** CFB / NFL per-game advanced box (`load_{cfb,nfl}_adv_*`),
  NFL drives and player box, CFB / NFL reference tables, nba.com Inside the Game tables, ESPN NFL / MLB depth charts,
  college hockey group tables and the college softball ESPN crosswalk; each has a returns table. (#1676)
- **Release loaders:** 699 published columns that 51 loaders never listed are now in their Returns tables with
  descriptions, including the 2001 to 2024 layout of `load_nfl_depth_charts()`; the data returned does not
  change. (#2021)
- **Savant leaderboard archive:** `load_mlb_savant_leaderboard(board, seasons)` reads the 36 new `mlb_savant_<board>`
  releases, one file per season; the `custom` query builder has no archive. (#1677)
- **Serbia's Košarkaška liga Srbije (KLS):** `basketball.kls` reads the schedule, box scores, plays and player
  and team statistics of the 2023-24 season on, and the standings of every season but 2025-26, from kss-live.com (#2095)
- **Soccer and cricket:** the `header` frame of `espn_soccer_summary` and `espn_cricket_summary` gains `status_state`
  (`post` once the match is over), and soccer's `status_completed`. `is_final` never meant that: it marks the final of a
  competition. (#1822)
- **Soccer:** `load_soccer_world_cup_*()` reads eight tables of every men's World Cup, 1930 to 2026: matches, goals,
  lineups, bookings, shootouts, referees, squads and stadiums, with ESPN game and team ids. (#1902)
- **Soccer:** `soccer_match_measures`, `soccer_pass_network`, `soccer_progressive_actions` and
  `soccer_xthreat_timeline` turn SPADL actions into passing, pressing and territory measures. (#1981)
- **Soccer:** `soccer_team_xg` estimates a team's expected goals from its ESPN box score, for leagues without shot
  locations. It was tested against public expected goals of four competitions; the rule and the result are on the
  "Soccer team expected goals" page. (#2110)
- **Soccer:** `SoccerVAEP` values every action by what it does to the chance to score and to concede (VAEP on SPADL
  actions, Atomic-VAEP on `soccer_atomic_spadl()` ones), and `soccer_player_rating()` adds the values up per 90 minutes.
  `soccer_wyscout_spadl()` and `soccer_wyscout_minutes()` read the open Wyscout data: 1,941 matches, CC BY 4.0. (#2123)
- **stats.ncaa.org scraper:** `--compress` on the parse stage writes each parsed game as `{contest_id}.json.gz`
  (about 3% of the size) and removes the plain file. The parse and ESPN id stages read both forms, and a compressed
  game stays compressed when it is updated. (#1789)
- **Tennis:** `sportsdataverse.tennis` adds 34 `espn_tennis_*` functions for the ATP and WTA: matches with set and
  tiebreak scores, doubles pairs, tour calendars with champions, weekly rankings, draws and player logs. ESPN has no
  tennis odds, match statistics or point-by-point. (#1800)
- **Tests:** a guard fails when a file under `tests/` carries a Cloudflare-obfuscated e-mail (`data-cfemail`), a
  personal e-mail address (public role inboxes allowlisted) or KenPom's logged-in account bar, in any common escaping;
  11 personal club-staff addresses (143 occurrences in 40 SHL fixtures) are now `REDACTED@<domain>`. (#1676)
- **The leagues' own feeds:** 93 functions for NASCAR, IndyCar, MotoGP, UFC, World Rugby, the NRL, the AFL, FIVB
  volleyball, NCAA.com scoreboards, Champion Data netball, Squiggle, Boxerbook and Open Boxing (`nascar_race_results()`,
  `ufc_scorecards()`, ...). Each calls the feed when you run it; none needs a key. (#1817)
- **Tooling** Compare both DataFrame modes, warnings and native dtypes on four more providers’ captures. (#1692)
- **Tooling:** Check the minimal wheel and list functions crossing quality thresholds. (#1920)
- **Tour sites and Unrivaled:** 45 functions on the leagues' own data: WTA (`wta_rankings()`), LPGA and Epson Tour
  (`lpga_results()`), DP World Tour (`dpworld_rankings()`), Unrivaled (`unrivaled_box_score()`), and PGA TOUR priority
  rankings, points races and University. Each calls the site when you run it; no key of yours is needed. (#1825)
- **Tutorials:** eight new pages, each a tour and a recipe with a chart: tennis, motorsport, MMA and boxing, rugby and
  the AFL, cricket ball by ball, golf tours, volleyball with netball and NCAA sports, and Unrivaled. A new guide lists
  the leagues' own feeds with their limits, credit lines and season rules. (#1861)
- **Tutorials:** ten new pages, each a tour and a recipe with a chart: golf, lacrosse, soccer beyond ESPN, analysis
  tools, basketball and hockey leagues abroad, Yahoo and Fox, college recruiting, public ratings with Sleeper fantasy,
  and injury reports with weather, Summer League and Olympic basketball. (#1801)
- **US volleyball, softball and World Aquatics:** 42 functions for League One Volleyball (`lovb_*`), Major League
  Volleyball (`mlv_*`), the Athletes Unlimited Softball League (`ausl_*`) and World Aquatics (`world_aquatics_*`).
  None needs a key; the leagues' terms bar robots, so each call reads the site when you run it. (#2147)
- **Validation:** `boxscore_parity` and `boxscore_parity_player` report a WARN, not a clean run, when a season's
  games fall short of the new `games` floor (dropped, or filed under a null or wrong season), a floored season
  or era measures nothing, or a required column is missing. (#1676)
- **Validation:** `tools/validation/checks/boxscore_parity_sources.py` rebuilds team and player boxes from the
  stats.nba.com, stats.wnba.com, ESPN NFL, NHL, PWHL, MLB and stats.ncaa.org baseball plays and grades them against
  an official box, stat by stat. A measurement library: no floors, no cron run. (#1835)
- **Validation:** a box score check that holds MLB.com, ESPN, Yahoo and Statcast plays to another company's team
  box, for the majors and the minor leagues (`tools/validation/checks/boxscore_parity_mlb_milb.py`). (#1887)
- **Validation:** a scraping domain validates the raw per-game captures in 7 `*-raw` repos (integrity, completeness
  against the repo's schedule, guarded schema-drift baselines, freshness), wired into the weekly validation cron.
  (#1676)
- **Validation:** basketball (NBA / WNBA / MBB / WBB) box-score parity checks against ESPN boxes, graded on Game on
  Paper's pbp-derived splits; NFL and basketball box parity now feed the platform run ingest with per-(reference,
  stat) gates. (#1676)
- **Validation:** Check nightly mutations, notebook results and weekly box scores against recorded runs. (#1913)
- **Validation:** Reconcile CFB usage, NBA and WNBA turnover labels, MLB pitch reviews and NHL EDGE
  releases against local evidence without modifying published files. (#2232)
- **Validation:** Rehearse independent PRs offline and check main job provenance by run and attempt. (#2068)
- **Validation:** the weekly `validation-cron` grades `espn_cfb_pbp` against ESPN's team and player box
  (`boxscore_parity`, `boxscore_parity_player`) and opens the drift issue below a floor or when a dataset was
  not validated; `tools.validation.cli run --checks` picks checks (unknown names exit 2). (#1676)
- **Validation:** the weekly raw capture check covers the NCAA basketball and football raw repos and errors when a
  scraper misses a day of games: ESPN's schedules say which games were played. (#2117)
- **Validation:** the weekly raw-capture checks cover the NBA and WNBA stats repos. (#2106)
- **Validation:** the weekly raw-capture checks cover the PWHL and MLB repos, and report a finished game whose saved
  payload is still a pregame one. (#1769)
- **Venues:** `load_espn_venues()` gains `nfl_stadium_id`, nflverse's code for each NFL stadium, so the table joins to
  nflverse's schedules and play-by-play. (#2026)
- **Venues:** `load_espn_venues()` now also covers the NBA, WNBA, NFL, NHL and college football. (#1803)
- **Venues:** `load_game_locations("pwhl", seasons)` loads the site, distance, rest and travel of every PWHL team in
  every game since the league's first season (2024), with the Takeover Tour's games marked neutral. (#2010)
- **Venues:** `sportsdataverse.venues.load_espn_venues()` loads every college basketball venue with coordinates,
  elevation and time zone, and `team_game_locations()` puts an NBA, WNBA or college basketball schedule on it: distance,
  elevation and clock against home, rest days, and travel since the previous game. (#1771)
- **Venues:** `sportsdataverse.venues.load_game_locations(league, seasons)` loads the site, distance and elevation
  against home, rest and travel of every team in every game, for eight leagues. (#1803)
- **Venues:** `sportsdataverse.venues` adds free venue weather: `weather_stations_nearest()`, `weather_observed()`,
  `weather_observed_at_venue()`, `weather_forecast_as_issued()` and `weather_reanalysis()`. ERA5 rows are CC BY 4.0
  and need the credit in `venues.weather.ATTRIBUTION`. (#1676)
- **Venues:** `weather_observed_at_venue()` skips an airport whose reports come from farther away than
  `max_station_km`. `KLRY` was once in Denver and is now in Missouri. (#1882)
- **Venues:** the maintainers' game weather builder covers outdoor MLB games from 2010 and outdoor NHL games from 2011,
  with the roof as it was that night. No file is published yet. (#2028)
- **WNBA current impact:** `wnba_current_impact` runs the NBA filter at SDs fit on WNBA 2007-2013 over a
  WNBA-only box prior; `fit_box_prior_v2.py` and `fit_current_impact.py` take `--league`. Gate on 2014-2026:
  +7.77 bp of 28-day forward error over the season-to-date rating, 13 of 13 seasons. (#1650)
- **WNBA per-stat ratings (off by default):** `WNBA_STAT_MEMORY`, `WNBA_STAT_MEMORY_PARAMS` and
  `wnba_current_impact_prior(line=...)` let the rating's box prior read each stat at its own memory. Scored once
  on 2014-2026, the gain was not certain, so the published `wnba_current_impact` does not change (#1973)
- **WNBA:** `load_wnba_current_impact()`, `load_wnba_shot_value_players()`, `load_wnba_shot_value_teams()` and
  `load_wnba_playtype_impact()` load the `wnba_current_impact`, `wnba_shot_value` and `wnba_playtype_impact`
  releases. (#1663)
- **WNBA:** `wnba_injury_report()` fetches and parses the league's official injury report PDFs, every 15
  minutes from the first one on 2026-05-07, with `parse_wnba_injury_report()`, `wnba_injury_report_slots()`
  and `wnba_injury_report_url()`; needs the `[pdf]` extra. (#1772)
- **WNBA:** `wnba_play_styles` / `wnba_play_style_features`: player play-style archetypes from the ESPN box and
  play-by-play (box, shot and lineup-role features; 2006+), centers fit on 2006-2022 and frozen, with the
  stats.wnba.com id as `wnba_player_id`. (#1651)
- **Women's Pro Baseball League:** 15 functions on the league's own stats feed: schedule, standings, leaders, rosters,
  season stats, box scores, and every play and pitch (`wpbl_schedule()`, `wpbl_play_by_play()`, `wpbl_pitches()`).
  Each calls the feed when you run it; no key of yours is needed. (#1954)
- **Yahoo basketball:** `yahoo_{nba,wnba,mbb,wbb}_pbp()` read Yahoo's plays, one row each. `is_repeat` marks fouls,
  turnovers and free throws Yahoo lists twice. Without them 98% of NBA and WNBA team totals match the box score. (#1924)
- **Yahoo:** `yahoo_injuries_snapshot`, `yahoo_odds_snapshot` and `yahoo_transactions_snapshot` (with
  `parse_yahoo_*` flatteners) add Yahoo as a second host; Yahoo ids stay in `yahoo_*` columns and reach
  `espn_*team_id` only for NFL and NBA, where the team numbers match. (#1676)

### Changed

- **224 more columns have a description in the reference**: the XFL play-by-play model columns (38 of them say why they
  are always null there), ESPN NFL play participants, the NBA on-court builders, `soccer_events_to_frame` /
  `soccer_open_events`, `ncaa_wbb_player_lineups` and `calculate_xyac`. (#2039)
- **`nfl_kicker_rating()` uses each stadium's real altitude**, from `load_espn_venues()`, instead of sea level
  everywhere but Denver and Glendale. The weather and altitude terms were refitted on the same 2010-2018 kicks.
  Ratings correlate 0.999 with the old ones; Denver kickers drop by 2 to 5 points. (#1814)
- **ABA**: `aba_box_teams` returns `plus_minus` as `Float64` (was `Int64`): the site prints the players' sum divided by
  5, such as `-17.4`. The player box score keeps whole numbers. (#2030)
- **ABA**: `aba_pbp` raises a `UserWarning` when the site's last running score, or the points of the made shots, miss
  the final score. This includes games that already loaded. (#2030)
- **ACB:** play code 600 is named `MINUTE_MARKER` in `acb_pbp` (our name): it marks each minute, not an event. (#1932)
- **Analytics and type coverage.** Separate college forecast windows, player matching and scoring.
  Check return types in eight more modules and follow shared exports when previewing league docs. (#2227)
- **Baseball and hockey:** Separate runner scoring and check paired feed inputs for length mismatches. (#1938)
- **Basketball and hockey:** Separate lineup selection, possession scoring and feed validation. (#2195)
- **Basketball loaders:** the NBA and WNBA stats coaches docs say each file is usually taken after its season, so it can
  hold the next season's hires, and the ESPN NBA and men's college box docs explain `active` (on the floor at the end,
  not active for the game), `did_not_play` and `reason`. (#2146)
- **Basketball WAR:** the docs for `war_lo` / `war_hi` now say the nominal 90% interval leaves out the
  uncertainty in the rating itself, and what was tested. No value changes. (#1862)
- **Basketball** Compare ABA parser output in both pandas and Polars on recorded game and helper responses. (#1721)
- **Basketball:** `game_spread` is ESPN's home line in every season (negative = home favored), the
  negation of `home_team_spread`; newer seasons stored it unsigned. `home_team_spread` is unchanged. (#1675)
- **Basketball:** Check recovery after a failed match download and compare cached pandas and Polars rows. (#2067)
- **Basketball:** NBA shot models now reject malformed shot-type lists before scoring. (#2186)
- **Basketball:** Pin ESPN and NCAA possession starts across steals, technical shots and held balls. (#2066)
- **Basketball:** Replay WJBL and EASL captures in pandas and Polars during parser comparisons. (#1754)
- **Basketball:** Separate NCAA event classification and check Italian playoff stages against captured games. (#2057)
- **Basketligaen:** players' birth dates are kept, as a `Date`: `birth_date` in the athlete details, athlete profile,
  head-to-head and player crosswalk, `info_birth_date` in `sportality_stats_info()` and `sportality_athlete_career()`.
  Contact data, and the birth date of anyone who is not a player, is still removed. (#2169)
- **Box score checks:** Added a check of college baseball and softball plays against ESPN's team and player box. (#1886)
- **CBS:** the error from a `cbs_*` function now says why: CBS limits this API to its own apps (HTTP 401), so there is
  no key to add and a retry will not help. (#1822)
- **CFB / NFL play-by-play:** `first_down_created` marks the play that gave the first down, as ESPN's box counts it. It
  meant "the next snap is 1st down", so it missed touchdowns. Usage, tendencies and situational tables follow. (#1681)
- **CFB / NFL play-by-play:** ESPN counts every NFL run or pass touchdown as a first down. College touchdowns count
  only when the play reaches a line to gain. (#1681)
- **CFB / NFL usage and tendencies:** new third-down curves behind `third_down_expected`. The NFL has one fitted on
  2002-2014 and one on 2015-2025; `load_third_down_curve("nfl", season)` picks it, the newest without a season. (#1681)
- **CFB betting** The empty loader schema includes `over_under_available`, `odds_provider` and `odds_line_type`.
  Older releases may omit those fields. Existing quotes keep their original labels. (#1898)
- **CFB models:** `fg_model` is refit monotone in distance (`min_child_weight` 5) and `two_pt_model` on all
  3,560 flagged tries; the two-point model passed its gate, the FG a leave-one-season-out check, and both
  match the `cfb_model_artifacts` release. (#1632, #1634)
- **CFB play processing** Separate modules now derive win probability and yardage in the existing play order.
  The public processor still runs both stages and returns the same columns. (#1914)
- **CFB** Isolate game context and clock preparation before play ordering and feature calculations. (#1702)
- **CFB** Isolate play preparation and preserve snapshot removal before the completed-game size check. (#1695)
- **CFB:** `cfb_resume` prices its fixed reference teams with a narrower margin width (15.11 points, not 17.04) against
  opponents rated on 8 or more games. This moves `wins_above_bubble`, `win_quality`, `loss_quality`, `sos_*` and
  `record_difficulty_*`; game predictions, `expected_wins` and `luck` are unchanged. (#1984)
- **CFB:** `cfb_resume` returns the legacy wins-above-a-fixed-rating measure as `wins_above_fixed_rating`; it
  was `wab`, which read as wins above bubble (that is `wins_above_bubble`). Same values. (#1675)
- **CFB:** `load_cfb_pbp_r` returns `id_play` as Int64 (it was Float64), so seasons stored as numbers and
  as text stack. Ids published as doubles keep their rounding. (#1926)
- **CFB:** Check the first shootout attempt independently and verify tied overtime continuity. (#1740)
- **CFB:** Group play flags and trace release, betting and overtime discrepancies. (#1940)
- **CFB:** Separate CFB running score reconciliation from play processing. (#1747)
- **CFB:** Separate play clock, possession and field-position features. Compare scoring and stored NCAA IDs
  on captured games, and record replay input digests. (#1830)
- **CFB:** Separate possession and timeout flags from the play processor. (#1757)
- **CFB:** the third-down curve is fitted on 2022-2025. It is 3.6 points too high on short third downs in 2004-2013, 1.4
  in 2014-2021, and 1.2 on long ones in 2026 so far, so compare teams within a season. (#1681)
- **Checks:** Verify WBB exports, scheduled mutations, box denominators and locked Pillow wheels. (#1975)
- **CI:** Expand focused tests, installed-wheel checks, compatibility reports and mutation accounting.
  Add read-only tools for checking main, worktrees and staged NBA releases. (#1833)
- **CI:** Report nightly failures, time to verified main and outstanding mutation checks. (#1849)
- **CI:** Run CFB score, EPA and overtime checks on relevant PRs and merge groups. (#1742)
- **CI:** Run changed CFB test modules and seven more overtime and drive suites before merging. (#1751)
- **CI:** Verify the tested merge, report broken mutations first and trace completed main checks. (#1977)
- **Codegen** Share resolved wrapper metadata between the renderer and docs index. (#1696)
- **Codegen:** a flat-API endpoint YAML takes the same `deprecated: {replacement, note}` block the ESPN families do,
  checked the same way (known keys, a replacement that exists and is not deprecated); the generated wrapper warns
  `DeprecationWarning` on every call and its docstring leads with the notice. (#1676)
- **College baseball and softball play text:** `runners_advanced` lists every base gained, the batter's and base
  stealer's own included, and `fielded_position` names the first fielder (on a hit, where it went). (#1886)
- **College baseball and softball play-by-play:** `parse_college_baseball_ncaa_pbp()` types runner outs
  `caught_stealing` or `pickoff` (they were `out`), and adds `catcher_interference`, `balk` and
  `runner_placed`; visits, replay notes and inning totals are `other`. (#1844)
- **College basketball ratings:** women's 2009 and 2010 are rated from final scores: `adj_em`, its z-score, blend and
  ranks are filled, and `adj_o`, `adj_d`, `adj_tempo`, `raw_o`, `raw_d` and both side blends are null. (#1842)
- **College basketball ratings:** women's 2011-2016 and men's 2017 also rate the Division I games found in the
  `ncaa_{wbb,mbb}_team_box` releases, where ESPN has no team box. A typical women's team there goes from 2-6 rated
  games to 30, and Eastern Washington's 2016-17 men are rated. (#1842)
- **College basketball:** scored on 2013, a box-score prior lowers the three-season RAPM's average miss on held-out
  game margins by 0.06 points for men and 0.12 for women, with sound standard errors. No default changes. (#2136)
- **College basketball:** The RAPM solver now builds its weighted lineup matrix separately. (#2115)
- **College football:** Isolate drive clocks and trace release, odds and calibration evidence. (#2060)
- **College football:** Reconcile play changes, quote sources, ratings releases and overtime samples. (#1978)
- **College football:** Separate the play metric stages while preserving their evaluation order. (#1987)
- **Contributing:** `tools/pr_preflight.py` runs a pull request's own checks on the merge into `main`
  and lists every failure; the CI lint job no longer stops at its first one. (#1968)
- **Contributing:** The column description checks and reports read the schema inventory once per run
  and use the same safe YAML loader as the documentation generator. (#2002)
- **Data access:** Lookup return types now distinguish a single match from a list. Soccer and cricket
  summary parsers warn about malformed sections. Football source failures retain the last underlying
  exception. (#1813)
- **Data access:** Provider and parser return types now distinguish JSON arrays from objects.
  KenPom schedules keep empty overtime markers null even when the page omits the entity terminator. (#2184)
- **Data readers:** Preserve cached responses on interruption and check paired basketball identifiers. (#2190)
- **Data readers:** Type HockeyTech readers and strengthen play parsing and release evidence checks. (#2187)
- **Data validation:** the CFB line replay compares matched plays and first-play calibration by season and book.
  Football identity checks distinguish source gaps from missing processed plays. Weekly box reports track
  mismatches and missing inputs separately for each feed. (#1875)
- **Docs** Share endpoint visibility and schema lookups between the reference pages and search index. (#1704)
- **Docs:** 3,790 more returned columns have a description, most of them in the KenPom, Fox Sports, UEFA, FotMob,
  `nba_stats_*`, `wnba_stats_*` and `nbagl_stats_*` functions and the NFL, college football and college basketball
  loaders. Each was written from real values or the code that computes the column. (#1878)
- **Docs:** 4,738 more returns-table columns have descriptions (ESPN generic tables, native API families, hand-written
  functions, release loaders), each grounded in a real capture, the function's source or the release data and reviewed
  before landing; the deferred backlog drops from 14,403 to 9,476 cells. (#1676)
- **Docs:** `load_ncaa_mbb_player_box` and `load_ncaa_wbb_player_box` say that `pct_rima_trans`, `pct_rimm_trans`,
  `pct_tpa_trans` and `pct_tpm_trans` divide by all field-goal attempts or makes, not by the shot type's own. (#1676)
- **Docs:** About 430 returns-table descriptions in release loaders (CFB, NBA, WNBA, MBB, WBB, NHL, PWHL, PHF) were
  written or corrected against the release files. Two corrections: PWHL `time_on_ice` is decimal minutes, not seconds,
  and the PHF `start_power_play`, `end_power_play` and `power_play_seconds` columns are seconds, not flags. (#1950)
- **Docs:** column descriptions use gender-neutral wording (they / their, or the role: the passer,
  the tackler); 650 descriptions in `manual_column_descriptions.yaml` and the generated docs. (#1675)
- **Docs:** Sleeper's shared column names (`season`, `start_time`, `name` and others) carry Sleeper's meaning,
  not another feed's, and the API-key table lists TheSportsDB, PFF, PGA TOUR and ACB. (#1948)
- **Docs:** The basketball loader pages now say which seasons lack shot locations, points on misses, shot files, or
  bench players in the WBB player box (starters only through 2013). (#1877)
- **Documentation:** The NBA recipes compare daily and season schedules and explain unmatched players.
  Discovery checks now compare examples and reference pages with the offline index. (#1815)
- **Downloads:** Separate JSON cache admission and table decoding from HTTP policy. (#2058)
- **ESPN:** The downloader now checks alternate host responses in one helper, keeping the same retry budget. (#2115)
- **EuroLeague and EuroCup:** requests are 4 seconds apart, counted over both API hosts. (#2014)
- **F1** Make package exports explicit while preserving aliases, provider order and the F1 namespace. (#1705)
- **Faster football box scores:** `create_box_score()` reads only the columns each table needs, and the college penalty
  rule runs each text pattern once. Every number is unchanged. `football.box` adds `group_totals()` and
  `fill_numbers()`. (#1781)
- **Feeds:** Verify WPBL and MLS examples, Kalshi and Statcast values, and report cleanup failures. (#1976)
- **Football processing:** play labels, shared categories and drive and series boundaries are now separate steps.
  CFB situational tables calculate trips and denominators within each window. The refactor preserves play order,
  labels, possession IDs, scoring and box scores on 202 captured games. (#1876)
- **Football** Isolate CFB play deduplication and share ESPN QBR features across both leagues. (#1711)
- **Football** Reject summaries with a missing competitor team even if plays only name the other team. (#1693)
- **Football** Share passing touchdown and receiver name extraction across the CFB and NFL processors. (#1722)
- **Football** Skip unused box-score casts while preserving CFB and NFL statistics. (#1710)
- **Football** Type-check source ID mapping and both the CBS and Shield NFL summary adapters. (#1720)
- **Football:** CFB and NFL now share team rushing calculations while retaining their own
  attempt definitions. Pull requests replay additional captured plays and NCAA data. (#1816)
- **Football:** Processing now separates expected points, play attribution and NCAA feed conversion.
  Participant joins reject duplicate role rows for a play ID. Flat ESPN scoreboards keep their
  existing parser interface. (#1811)
- **Football:** Separate CFB box-score tables, NFL clock and possession preparation, and NFL rushing credits.
  Keep the published play and box-score schemas unchanged. (#1836)
- **Football:** Separate NFL box tables and the NFL and CFB player credit calculations. (#1856)
- **G League:** 3,798 more returned columns of the `nbagl_stats_*` functions have a description,
  the box-score stats and the team, player, game and season columns. (#1846)
- **Game data:** Separate NBA rotation selection, college basketball lineup and possession parsing,
  and college football scoring and standings calculations. (#2217)
- **Hockey:** Separate player rating inputs and verify official shot counts across four leagues. (#1939)
- **Hockey:** Type PWHL readers and compare shot calibration across two independent windows. (#2061)
- **Hockey:** Use the selected league and shot model for replacement-level penalty selection. (#2075)
- **International basketball docs:** the pages say what older German, Italian, Korean, NBL and NBL1 feeds leave out, and
  which Genius leagues have no game list. FEB plays are text only up to 2023-24, not just in 2020-21. (#1932)
- **International basketball:** if you already set `SDV_PY_PROXY`, readers on the shared session now go through that
  proxy too. To avoid it, set the per-source variable instead (`SDV_PY_KENPOM_PROXY`, for example), pass `proxy={}` on
  a call that takes it, or set `CBA_DIRECT=1` for the CBA. The proxy's login is never logged or shown. (#2014)
- **International basketball:** readers on the shared session raise after one HTTP 403 or bot-check page, but SCB sends
  a 403 once more with a new secret. Readers not on it still retry a bot-check 503: pleagueofficial.com, Unrivaled and
  FIBA game pages. (#2014)
- **KBL:** Compare all 22 KBL parsers against captures in pandas and Polars. (#1744)
- **Maintainers** Preview worktree cleanup and run quality checks on stacked SDV pull requests. (#1706)
- **Maintainers:** the nightly mutation registry reuses one hash-checked bytecode cache instead of recompiling
  every library for each run, so its shards should finish inside their time limit. (#1748)
- **Maintainers:** the nightly mutation registry runs in 14 shards instead of 12, because one shard reached its time
  limit on December 26 with three rows left. (#2112)
- **MBB / WBB:** `*_player_war` no longer counts overtime twice in `poss` (minutes already include it). In 2026 `poss`
  falls about 6 a player and WAR by 0.003 on average, at most 0.12, with ranks moving at most 29 places. (#1677)
- **MBB / WBB:** `adj_tempo` is per 40 minutes: overtime is scaled out before the opponent adjustment. Teams drop 0.5
  possessions on average (men) or 0.45 (women), at most 3; the median tempo rank moves 10-12 places in 2026. Efficiency
  ratings, margins and win probabilities do not move. Released ratings change when their assets are rebuilt. (#1677)
- **MBB, WBB:** `build_mbb_season_wp()` and `build_wbb_season_wp()` anchor on the prior-blended projection by
  default, so early games are no longer over-confident; `pregame="weekly"` keeps the old number. (#2167)
- **MBB, WBB:** `project_bracket(field_size=)` and `season_bracketology(field_size=)` default to the
  season's own size. `last_four_byes` are the last at-large teams that skip the opening games. (#2138)
- **MBB/WBB:** `ncaa_mbb_possessions` and `ncaa_wbb_possessions` keep a possession whose five is not fully
  known, with the unknown slots null, so points add up to the final; `drop_unknown_players=True` drops it,
  as bigballR does. (#1783)
- **MBB:** Declare handwritten MBB exports explicitly and add a reusable import comparison. (#1758)
- **MBB:** Report Torvik bundle access denials on the first response. Preserve the cause of
  football source failures and identify NCAA parsing failures by table. (#1831)
- **MBB:** Separate NCAA play parsing, clock calculations and table extraction.
  Extend captured release checks and report deferred mutations and interrupted cleanup. (#1834)
- **MLB** Stolen-base values now reuse the same runner and catcher groups for success rates and scoring. (#1766)
- **MLB:** `build_we_table` and `leverage_index` keep extra innings (`inning_capped` 10) apart from
  the 9th, and seven-inning games (`scheduled_innings` 7) apart from nine-inning ones;
  `leverage_index` needs `results=` with a table that holds both. (#2154)
- **MLB:** `mlb_player_value_parts` takes catcher blocking from `mlb_catcher_blocking` in place of its own estimate, and
  `mlb_player_value` now counts it in the total. Its opportunities are pitches with a runner on. (#2016)
- **MLB:** `mlb_win_expectancy()` starts every game at 0.5 (two equal teams, no home advantage), scores a tie 0.5, and
  takes `prior_weight` and an optional `scheduled_innings` in `results` (7-inning doubleheaders); in
  `mlb_win_probability_added()` a game's last row is null and its first now holds the first plate appearance. (#1796)
- **MLB:** `predict_sb_success()` warns when the history mixes seasons from before and after the
  2023 stolen-base rules. (#2138)
- **MLB:** `siera_like` uses coefficients fitted on next-season ERA instead of seeds that ran 0.86 runs low. On
  2024-2026 it misses that ERA by 1.07 runs (RMSE), where the seeds missed by 1.39. (#2133)
- **MLB:** The docs of the eight season-typed MLB model loaders no longer warn that a season may mix in spring training
  or the postseason: every published season, 2015 to 2026, now holds one season type. (#1763)
- **Model checks:** college basketball ratings now calculate possession and scoring terms separately.
  Model diagnostics verify input lengths before pairing coefficients with features. The booster audit checks
  the packaged weights against their evidence without changing predictions or ranks. (#1872)
- **Models:** Audit booster cards and replay historical win probabilities and proposed player-impact minimums. (#1853)
- **Models:** Check ordered MLB inputs, NBA scoring evidence and defensive role support. (#1979)
- **Models:** Compare MLB replay drift and report defensive sample support by season. (#1941)
- **Models:** Identify numerical DARKO fallbacks and audit basketball and pitch model inputs. (#2059)
- **NBA / MBB / WBB:** the docs say why early turnovers and foul trips stay `other` in the 2-for-1 flag, and why college
  has no flag: the rule that set the NBA window gives none there. Both measurement scripts ship with their CSVs
  (`tools/models/`). (#1678)
- **NBA / WNBA:** `adj_pace` and `raw_pace` are per regulation game, overtime scaled out (about 0.5 lower), so expected
  margins that read them shrink by about 1% of the rating gap. `raw_game_efficiency` gains `ot_periods`. (#1677)
- **NBA / WNBA:** `nba_decay_rapm(asof=...)` fits at the league's fixed `rapm_penalty`, not a cross-validated grid
  that grew with the possession count, so dated ratings change; `alphas=oracle_rapm_alphas(n)` restores the grid.
  Without `asof` the ratings are the same, solved exactly: five NBA seasons no longer need 20 GB. (#2109)
- **NBA:** `nba_in_game_win_prob` and `score_win_prob(league="nba")` use a new five-term formula, not XGBoost trees.
  The old model ignored the score for very big favorites and underdogs. Live chances and excitement change. (#2222)
- **NBA:** `nba_rookie_projection` returns `proj_soph_value` 4.68% higher for every pick (pick 1: 36.14 to 37.83). The
  curve is rescaled by 1.0468 to the level of the 2011-2015 classes; the order of the picks doesn't change. (#1676)
- **NBA:** Separate response validation and player matching and extend checked returns. (#2189)
- **NFL fourth downs:** the punt landing table is fit on 2010-2025 punts, not 1999-2025. On the 2026 punts its average
  landing spot is 1.9 yards off, where the old table's was 3.1, so punting looks slightly better in
  `get_4th_down_probs`: 89 of 7,727 recommendations in 2025-2026 move to "punt". (#1837)
- **NFL play-by-play:** where a foul was added to a play that stood, the play's own yards decide its first down, and the
  next snap tells whether a foul by the offense took it back. College counts the foul's yards, as ESPN does. (#1681)
- **NFL punters:** `nfl_punter_value` expects about one more net yard per punt from the new table, so every punter's
  net over expected drops by about a yard. Their order barely moves. (#1837)
- **NFL tests:** a test run keeps its NFL cache in memory and in a throwaway folder. It no longer reads, fills or
  clears a developer's saved seasons, in `SDV_PY_NFL_CACHE_DIR` or in the default folder. (#1922)
- **NFL** Check the model cache path and expected-points calls with mypy. (#1703)
- **NFL:** 3rd and 1 is now expected to convert 69% of the time since 2015 and 66% before, not 63%. Most of the change
  is corrected play data. `tools/fit_third_down_curves.py` rebuilds the files; each names its data. (#1681)
- **NFL:** `create_usage_box(league="nfl")` fills `air_yards`, `air_yards_targets` and `adot` where the misses are
  charted too, as in nfl-data's builds on the NFL's own charting. On ESPN's own plays, which chart completions
  alone, they stay null. (#2086)
- **NHL, PWHL:** `nhl_unit_ratings` and `pwhl_unit_ratings` rate lines and pairs at 5-on-5 only, from 5-on-5 player
  ratings. That predicts a line's later results better. `strength_states=None` counts every situation as before.
  (#1929)
- **NHL, PWHL:** the RAPM, WAR, line, special-teams and goals-saved functions raise `ValueError` for an unknown
  `league`, also on empty input. The PWHL ones raise it for a string `xg_model`: they take a fitted model. (#1929)
- **NHL:** `build_stints` runs 25 to 80 times faster (a full season in under 30 seconds), with the same output on the
  same events. (#1900)
- **NHL:** `nhl_player_projection()` projects games from age, ice time and the end of last season, missing by 19.7 games
  instead of 21.5. It reads birth dates from the NHL's bios report, or takes them in the new `births` argument. (#2132)
- **NHL:** `nhl_shot_value` takes `xg_model` and `players`, and `get_constants("nhl")` in `nhl_player_impact_constants`
  gives the second model's league rates. (#2070)
- **NHL:** `nhl_skater_war` divides by 6.081 goals per win instead of 6.596, so every `war` is 8.5% larger: the old
  value counted the Rangers and the Islanders as one club. The published `load_nhl_skater_war` tables use 6.081 in
  every season since December 27, 2026. PWHL values don't change. (#2133)
- **NHL:** `nhl_skater_war` scores the shots and builds the shift stints once, not twice. The numbers are the
  same. (#1929)
- **NHL:** `nhl_xg` drops the outcome chances and `x_on_goal` that `nhl_shot_quality` left on the plays, because they
  don't belong to the `xg` it writes. (#2070)
- **NHL:** `nhl_xg` warns when it cannot read the release's list of models and scores with the cached copy, which may
  be out of date. (#1911)
- **NHL:** the pregame settings behind `nhl_predict_games` and the other pregame tables are refitted to the second shot
  model, which the published plays now carry. Win probabilities and totals are about as accurate as before. (#2125)
- **NHL:** the RAPM, WAR, special teams, unit rating and goalie GSAx functions and `nhl_shot_value` score shots with
  `nhl_shot_quality` by default. `xg_model="v1"` keeps `nhl_xg`; a `model_dir` with only its files needs it too. The
  PWHL doesn't change. (#2070)
- **NHL:** with `xg_scored=True` the player and team value functions read the model from the plays: `nhl_shot_quality`
  when they have `x_on_goal`, else `nhl_xg`, as in the published plays. `xg_model=` overrides that. (#2070)
- **Odds** Replace wildcard imports while preserving package and top-level exports. (#1697)
- **On3:** Correct team ranking and draft query examples and replay the results across both table backends.
  Check changed documentation in one pass and validate protected paths on both sides of a merge. (#2216)
- **Paper Index (cfb):** `WEIGHTS["cfb"]` and `LEAGUE_PTS_PER_OPP["cfb"]` are Game on Paper's 2026-12-14 refit on
  the rev 23 `espn_cfb_pbp` (holdout 2024-2025, 1,902 games, Brier 0.0668). The cfb oracle, the parity fixture, the
  bundled rows and the GOP compute fixture are re-captured from that release. (#1661)
- **Parser checks** Compare six more basketball providers on real captures in pandas and Polars modes. (#1709)
- **Parser checks:** Check 470 more parsers, in 47 provider families, against real captures already in the repo
  (Euroleague, Polymarket, Sleeper, SHL, Liiga, ESPN Fantasy and others). (#1840)
- **Parser maintenance.** Modernize basketball annotations and separate play validation, college football
  parsing, replay reviews and season assembly into focused helpers. (#2219)
- **Parser maintenance:** Share basketball clock parsing, separate lineup and roster decisions and simplify
  hockey and college game processing. Extend strict return checks and tighten complexity limits. (#2200)
- **Play analysis and provider checks.** Report raw and aligned NBA win probability correlations, using
  verified same-clock replays for the existing threshold. Simplify scoring and archive reads, check returns
  in nine more modules and detect removed re-exports in documentation previews. (#2229)
- **Provider examples and analytics.** Refresh On3 examples and optional filters, rebuild references from disk,
  and tighten type checks across generation, basketball and field sports. (#2218)
- **Provider replay and ratings:** Compare sparse Fox drives, NCAA starters and NHL stints in pull requests.
  Check changed league references before the full push checks. Preserve college player ratings when the team
  attempted no free throws. (#2199)
- **Public API:** NBA league dashboards and MLB player stats now type runtime pandas flags explicitly.
  Source dispatch distinguishes programming errors from recoverable provider failures. The NCAA transport
  preserves programming errors without retrying. Tutorial links now resolve within their published versions. (#1874)
- **Quality** Protect twelve improved code quality metrics and the shared football QBR module. (#1719)
- **Quality** Run documentation and API count checks before push and on pull requests. (#1718)
- **Reader checks and analytics.** Verify six On3 readers and separate downloads, coordinates and frame conversion.
  NBA `top_k_ids` preserves numeric and missing IDs. Its return annotation is now `list[object]`. (#2225)
- **Readers:** Separate basketball response checks, football participant identifiers and box comparisons.
  Check more provider return types with mypy. (#2212)
- **Readers:** Split basketball response checks and NFL drive assembly into smaller helpers while preserving
  public entry points and recorded game results. (#2209)
- **Readers:** Type hockey game logs and isolate game readers and college offensive rating calculations. (#1980)
- **Release validation:** the NBA audit checks both opponents, scores and player coverage against the stamped pilot.
  The historical reconciliation keeps disputed games visible. Frozen CFB comparisons verify the holdout and training
  cohorts independently. Neither audit changes published data. (#1873)
- **Release:** `write_rds` holds one column in memory at a time, so a season of college play-by-play no
  longer needs more than 16 GB. The files are the same. (#2159)
- **SCB:** Replay SCB objects and arrays with the original request metadata. (#1755)
- **Sources** Share the alternate-source timeout and failure types across football and basketball. (#1693)
- **Stats capture:** `capture_season` and the refill treat a season capture stored as `.json.gz` as
  captured, read it, and refresh it in place, so a compressed raw repo is not downloaded again. (#2172)
- **stats.ncaa.org:** a new browser session reuses the site's script and stylesheet from the last one,
  about 520 KB less traffic per session. Pages, cookies and session headers are not carried. (#1761)
- **Tests:** Apply multiline mutations on Windows and check possession across CFB timeouts. (#1940)
- **Tooling** Check 1,000 handwritten modules with mypy and expose four football loader names to type checkers. (#1708)
- **Tooling** Check seven more modules with mypy and detect removed targets even when the count stays constant. (#1700)
- **Tooling** Compare ACB captures in PRs and report coverage by endpoint label and parser target. (#1701)
- **Tooling** Report test time by worker and check saved worktree paths and refs after cleanup. (#1712)
- **Tooling** Type-check the generator and maintenance tools and isolate autodoc timeouts. (#1713)
- **Tooling** Use one ESPN capture selection for return schemas and parser comparisons. (#1723)
- **Tooling:** Preview both type inventories and distinguish path-filtered docs from missing checks. (#2056)
- **Tutorials:** all 22 are rewritten: a shorter tour of each league on finished seasons that always have data, and a
  recipe that answers a real question with a chart (home advantage, fourth downs, tie-breaks, which driver to re-sign)
  (#1788)
- **Tutorials:** no cell hides a failed fetch or a wrong column name any more. The weekly refresh stops and names the
  cell that raised or came back empty (#1788)
- **Type checking:** The mypy gate now covers the Kalshi, Polymarket, TheSportsDB and OpenLigaDB parsers
  and the PWHL package exports. (#1691)
- **Typing:** Check five more modules with mypy and protect the improved quality metrics. (#1752)
- **Typing:** Distinguish pandas and Polars results for empty tables and nullable ID conversion. (#2065)
- **Typing:** Resolve HockeyTech and PWHL table types for pandas and Polars and preserve WNBA signatures. (#2075)
- **Typing:** Root package annotations now follow the league implementations selected at runtime.
  All handwritten modules are covered by the existing type checks. (#1821)
- **Typing:** Type-check eight ESPN team wrappers and four game roster wrappers. (#1743)
- **Validation:** Check basketball clocks, hockey game panels, retry limits and workflow attempt identities. (#2075)
- **Validation:** Check changed reference pages and report quality conflicts across branches.
  Verify draft rankings and preserve cached NBA games during interrupted writes. (#2211)
- **Validation:** Distinguish empty and restricted feeds from verified records, report exact test results by revision,
  and compare more hockey and recruiting readers against recorded data. (#2208)
- **Validation:** Flag changed capture inputs and reject duplicate replay IDs before comparing parser outputs. (#2192)
- **Validation:** Identify missing test receipts, explain mutation timing gaps and flag lost reader coverage.
  Keep standings, lineup and rating results stable while simplifying the calculations. (#2210)
- **Validation:** the weekly cron validates every `nfl_model_pbp` season (1999 on, not 2020 on), one
  season at a time (1.07 GB peak, against 13.85 GB for all 28 in one frame). (#1675)
- **Validation:** Trace NBA score gaps, Statcast contact fields, missing weeks and Pillow wheel support. (#1942)
- **Validation:** Verify scheduled test and coverage archives, trace disputed basketball and college football plays,
  and expand provider and player evaluation replays. (#2203)
- **Validation:** Weekly box reports now retain game and player discrepancies with their aggregate
  rates. Live test partitions record selection and results separately. Hockey reader documentation
  checks now include return tables and examples. (#2185)
- **WBB:** Declare WBB exports explicitly while preserving existing imports. (#1746)
- **Yahoo:** `yahoo_cfb_team_season_stats` and its legacy form warn for 2013 to 2016 and 2018 to 2021, when Yahoo's sack
  and interception totals are zero or too high. (#1822)

### Deprecated

- **CFB:** `cfb_resume`'s `wab` column is a deprecated copy of `wins_above_fixed_rating`, returned last for one
  more release and then dropped. (#1675)
- **ESPN:** deprecated (404 in every league probed, 2026-12-15): `event_scoringplays` (use the summary: `scoring_plays`
  for football, `plays` rows with `scoring_play` elsewhere), and `athlete_notes` (no replacement). (#1676)
- **ESPN:** deprecated (404 in every league probed, 2026-12-15): the Site v2 `calendar` (use `league_calendar`),
  `athlete_info` (use `athlete_core`) and `season_draft_round_picks` (use `season_draft_rounds`). (#1676)
- **ESPN:** deprecated (no rows or "not supported" in every league probed, 2026-12-15): `athlete_records`,
  `league_notes` and `season_freeagents`. (#1676)
- **NHL / MLB:** `nhl_where_to_watch`, `nhl_records_skater_career_leaders` and ten `mlb_*` statsapi routes (game color,
  analytics, guids, play analytics and context-metric averages, stats metrics, umpire games) answer 404 or 401 "Please
  Login" (2026-12-15); they warn and name a working replacement where one exists. (#1676)
- **SIHF / TBF:** every `sihf_*` (33) and `tbf_*` (32) wrapper warns `DeprecationWarning` before it requests:
  data.sihf.ch answers 403 "Public access to this API is not allowed" and miniappapi.tbf.org.tr a 403 Cloudflare bot
  challenge on every route (2026-12-15); neither host publishes an open replacement. (#1676)
- **Yahoo:** `yahoo_common_pills` (HTTP 404) and `yahoo_consensus_rankings_php` ("Unknown Query") warn
  `DeprecationWarning`: Yahoo no longer serves either query (2026-12-23 and 2026-12-26). No replacement. (#2104)

### Removed

- **MBB, WBB:** `mbb_college_season.FIELD_SIZE`, the constant 68. Use `tournament_field_size()`. (#2138)

### Fixed

- **`download()`:** an HTTPS request through a proxy sends `Host` with its `CONNECT` on Python 3.10 and 3.11 too, as
  3.12 and later do; ProxyBonanza answered 502 without it. (#1957)
- **`load_game_locations()`:** 1,071 college games ESPN lists at another school's site get the right one (East
  Carolina's men in Minneapolis, 2002 to 2013; 32 bowls of the 2002 to 2005 seasons), or none for the 54 whose site the
  venue table lacks. Travel distances and time-zone shifts change with them once the files are rebuilt. (#1892)
- **`project_bracket()`:** takes the `mbb_strength_of_schedule()` or `wbb_strength_of_schedule()` frame as it is and
  gives the field `mbb_bracketology()` gives. It raised a `TypeError` while some teams had no Division I game yet, and
  scored teams barred from the tournament. (#1964)
- **`pwhl_shot_xg()` fills `empty_net` and `penalty_shot` on shots that scored.** The feed records them on the goal row
  after the shot, so both were always empty. (#1847)
- **ABA box score:** a game whose team +/- of zero the site prints as `2.2204460492503E-16` is read, with 0.0,
  instead of refused, by every match-page function (`aba_box_teams()`, `aba_pbp()` and the others). (#2045)
- **ABA League:** `aba_calendar` reads 2020 and 2021, and `aba_standings` 2020 (plus ABA League 2's 2020 calendar and
  2018 standings). They stopped on forfeits, cancelled games and points marked provisional. (#1822)
- **ABA League:** requests wait 2 seconds per host, as robots.txt asks. `aba_shots`, `aba_score_flow` and
  `aba_score_difference` read a folder that ABA's robots.txt disallows; nothing else changed in them. (#2014)
- **ABA**: match pages the readers refused now load: double-overtime games, a team +/- printed with a decimal, a player
  row without paint/second-chance/fast-break points, no "game finished" line, or a wrong running score while every play
  is there. (#2030)
- **ABA**: match wrappers called in a row for one game parse its page once, so reading all its tables is faster. (#2030)
- **ACB:** `acb_competition_editions`, `acb_competition_current`, `acb_competition_rounds` and `acb_competition_weeks`
  ask for the Liga Endesa (`competition_ids=[1]`) when no competition is given. The API answers an empty list without
  one, so they returned no rows. (#2084)
- **ACB:** `acb_standings` rows are in table order. (#1822)
- **ACB:** the competition functions accept a competition id sent as text (`"1"`) instead of refusing the answer.
  (#2084)
- **ACB:** turnover tag 1 is named `TRAVELING` in `acb_pbp`, from the ACB's own code list. (#1936)
- **Argentina:** `laliganacional_standings()` raises `NoDataError` for a phase that is a bracket, not `AssetFetchError`.
  (#2145)
- **Atrium site 326 (Montenegro):** the site's year is the START year, so `season_end_year` is one more than before:
  "CKL 2026/27" had 2026 and now has 2027. Ask for it with `season=2027` and its `competition_id`. (#2152)
- **B.League (Japan):** five more foul codes have names, such as `foul_coach_technical`, and `bleague_schedule` reads
  days with canceled games and the older short club names. (#1890)
- **B.LEAGUE:** `bleague_schedule` raises `NoDataError` for an event that was not held that season, and reads days with
  a team that is not known yet (未定), which has a null club id. (#2033)
- **B.LEAGUE:** `bleague_schedule` reads days with upcoming games again; it took their ticket links for games. All-Star
  weekend games are rows with the printed team names and null club ids, not a failed day. (#2029)
- **B.League:** `bleague_standings()` reads the season under way again. Its page has two columns more than a finished
  season's (games played and the share played), and the reader refused it. Both are left out. A negative number of games
  behind is kept. (#2096)
- **B.LEAGUE:** an All-Star team is never given a club's id because of its name. (#2084)
- **B.LEAGUE:** three kinds of old schedule days are read instead of refused: with a guest club from abroad (January 14,
  2017), with a B1 club in a promotion game on B2's page (May 28, 2017 and May 27, 2018), and with teams that are not
  known and have no logo (May 12, 2019). Such a team has a name and no `team_id`. (#2099)
- **Basketball play context:** `is_putback` needs a player's rebound with no foul or held ball between it and the
  shot. (#2034)
- **Basketball play context:** `is_transition` counts from the last play of the possession before. A substitution,
  timeout, foul or technical free throw after it restarted the clock and made slow possessions fast breaks. (#2034)
- **Basketball readers:** the `plk`, `cibacopa`, `kls`, `lnp` and `laliganacional` functions raise `TypeError` for a
  query in `params`, which they used to drop. (#2145)
- **Basketball** Reject unsupported G League availability and box-log projections before fetching data.
  Preserve nullable NCAA IDs and resolve NBA teams from one ESPN directory. (#1898)
- **Basketball, BNXT League:** `sportpress_game_film()` accepts plays whose timeouts have each other's
  numbers; four games of 2023-24 were refused. (#2092)
- **Basketball, Genius:** a schedule page is read in full or refused. A game inside an HTML comment, a game block that
  cannot be read, and a page without games that names no or another competition now raise `AssetFetchError`. (#2156)
- **Basketball, Israel (IBBA):** `ibba_segev_pbp()` returns a game with whole plays and a winner a day after it began,
  also when the scorer never marked it finished, and `ibba_box_score()` accepts sides whose rounded minutes are up to 3
  off. Both were refused as "not final". (#2092)
- **Basketball:** `game_page_frames` builds for a live college game whose plays have named only one player each so far,
  and `espn_wnba_pbp` / `espn_wbb_pbp` read a game with an empty play list instead of raising. (#1769)
- **Basketball:** `score_win_prob` fills a play's missing clock from its own period, in all four leagues. One missing
  clock moved that play's chance to a wrong value or left it null. (#2222)
- **Basketball:** college games read from stats.ncaa.org pages no longer keep a reversed score when points tie:
  each basket shows whose column rose, a final listed the right way round stays, and unclear pages are refused.
  (#2007)
- **Basketball:** game splits and second-chance counts read NBA threes that lack `points_attempted` (most ESPN shots of
  2020-21 to 2023-24); stats.nba.com offensive rebounds follow the player's own counter when a board is listed before
  its miss; and a block of a team heave names its blocker. (#1852)
- **Basketball:** Keep ESPN plays and scores when a team abbreviation is missing (#2214)
- **Basketligaen:** `sportality_stats_info()` and `sportality_player_crosswalk()` no longer refuse a season in which the
  site lists a player without a club. In `sportality_stats_info()` the player's `info_team_*` columns are null, and
  a player row the site repeats cell for cell comes once. (#2096)
- **BBL (Germany):** team 2-point and field-goal totals are right for seasons up to 2016-17, where the source splits a
  team's 2-point shots over two fields. (#1890)
- **BNXT (Belgium and the Netherlands):** a mislabeled period marker no longer refuses a game in
  `sportpress_game_film`; the docs say box scores and plays cover every season from 2021-22. (#1890)
- **BNXT League:** `sportpress_game_box()` and `sportpress_game_film()` refuse a game of another competition even when
  its page has no content (HTTP 204), instead of returning an empty frame. A finished game sent without its
  competition is asked for again on the next call. (#2051)
- **BNXT League:** one malformed `side` in `sportpress_schedule()` no longer empties the schedule. (#2051)
- **Cache:** Reject boolean cache durations with TypeError and preserve zero-second bypasses. (#1741)
- **CBA (China):** every box score, play-by-play and season-list wrapper works again. The host stopped accepting POST
  in late 2026, so 15 wrappers such as `cba_pbp` raised `AssetFetchError`; requests are now GET. (#1890)
- **CBS college games:** an accepted foul listed beside a declined one ("2 yards accepted") counts, with its own
  yards. (#1677)
- **CBS NFL plays:** `statYardage` is ESPN's on sacks, interceptions and fumbled kick returns, plays listed without a
  snap are typed from their sentence, and games that state where a play ended start it where it began. A play that
  counted is no longer typed as a penalty because CBS lists the flag first (some 140 plays of 2020-26). (#1928)
- **CBS NFL scores:** returns, safeties, blocked kicks and unnamed tries count for the club that scored. 71 of 2,406
  games of 2018-26 now end with the right score. 17 still don't, where CBS left out scoring plays. (#1928)
- **CFB (CBS, Fox, Yahoo, NCAA):** the play text names the runner, passer, kicker and kneeling player it states, a run
  stops at the fumble, and names of two or more words stay whole. A strip-sack score goes to the defense. (#1896)
- **CFB / NFL pbp:** `rush_direction` reads only the rush clause ("left end", "up the middle", "rush left,"), so a
  two-point try's or illegal forward pass's direction no longer sets it and "rush middle." reads; 10 rows change
  across ten release seasons. (#1662)
- **CFB / NFL:** a play whose `statYardage` ESPN filled with an impossible number (11131, or the NFL's -999 and -100)
  takes the yards to the next snap, or null on a kick or return, and its drive follows. One 2017 game gave UConn 11,571
  yards and now gives 455. Published files change only when they are rebuilt. (#1770)
- **CFB and NFL usage box:** `st_kickers` files the extra point after a return touchdown under the team that
  scored it, not the opponent, so a kicker no longer gets a second row on the other team. The NFL's
  `xp_kicker_player_id` on those plays, null before, is now looked up on the scoring team. (#1677)
- **CFB and NFL win probability:** a try that ends the first half keeps the scorer's lead when the scorer also
  receives the second-half kickoff; a made kick there moved win probability by up to 97 points. (#1957)
- **CFB box score:** a foul the feed repeats word for word as a "PENALTY" row of its own counts once (26 rows of
  2022-2026), a play whose only foul is in an overturned call's note or a review's label no longer counts as a penalty
  (37 rows of 2024-2026), and Merrimack's fouls ("MC" in the feed) no longer go to its opponent (9 rows). (#1677)
- **CFB box score:** the team box's `penalties` / `penalty_yards` and the situational penalties count the enforced foul
  of a play that declines or offsets another, as ESPN's box does (2026 counts equal to ESPN's: 78% -> 83%). The
  situational ones need `text` and `penalty_offset`. (#1676)
- **CFB docs:** team-summaries descriptions follow the data build's fixes: `_rank` ties take the best
  place (1, 2, 2, 4); `pts_per_drive` / `pts_per_opp` score a drive from its plays where ESPN's label misleads. (#1676)
- **CFB NCAA cfbfastR frame:** `to_cfbfastr` puts printed overtime snaps in periods 5, 6, ... at 0:00 and walks their
  score to the final without rebuilding those drives (2014 pages), keeps every kickoff on the receiving team, and
  scores a try written "attempt good" but not an incomplete or intercepted one. (#1656)
- **CFB overtime EP:** an overtime snap outside a two-point shootout takes its EP from the overtime drive model,
  P(TD) x 7 + P(FG) x 3 at its own down, distance and yards to goal (`ot_drive_ep`, 4.67 from the 25), in the ESPN
  processor and `add_ep_wp`; the clockless EP model read about 1.6, so an overtime TD's EPA ran about 3 high. (#1659)
- **CFB overtime EPA:** an overtime possession that ends without points ends at 0, a new possession starts with
  no gap to the last one's end, the penalty counterfactual uses the drive model too, and a try ESPN typed
  "Penalty" is pinned at 0.92 like any try. (#1659)
- **CFB overtime scores through 2013:** a touchdown, kick or field goal ESPN's board booked early or late moves the
  score on its own row, when the plays add up to the final; 56 of 320 overtime games change. (#1957)
- **CFB play-by-play ids, two limits:** where the text names one player and ESPN's box score credits a teammate, the
  id follows the box score (about 64 matches, 261 ids). Of the about 2,305 ids now null, nine in ten from 2004-13,
  about 178 were right: nothing in those games proves the nickname. (#1677)
- **CFB play-by-play ids:** a play-text name no longer takes a same-surname teammate's ESPN id unless the box score's
  counts bear it out (Selvin Young's carries had Vince Young's id), and a nameless "pass incomplete to X" gets its
  passer where the team's box lists only one and the attempts fit. (#1677)
- **CFB play-by-play:** 11 completed 2025 games ended on a score that is not the final: a score ESPN books again on the
  next kickoff, a running score wrong from the first quarter, and plays filed after "End of 4th quarter". Each now ends
  on the header's final, and so do 74 more 2014-2026 games. (#1647)
- **CFB play-by-play:** `fumble_player_name` reads past spaced yard lines, turns "Last,First" into "First Last", and
  names the carrier of ", fumbled," lines; a fumble after a return takes the returner's roster id. (#1655)
- **CFB play-by-play:** `xp_kicker_player_id` no longer carries the other team's kicker where ESPN's `patScorer` is
  wrong (10 of 73,366 extra points of 2014-2026, all in 2026). The id becomes that of the kicker the play text names,
  or null when no single kicker of the game matches, so `st_kickers` files the try under the right player. (#2108)
- **CFB play-by-play:** `yds_punted` reads the punt distance only where "yards" follows it, so "punt for no gain" is
  0 and "punt for a 1ST down" is null; 64 distinct play texts change. (#1655)
- **CFB play-by-play:** a distance ESPN stored as 0 (goal to go from the 10 or farther, 2005-2013) earns no first down
  by yards unless the text says so. `start.distance` and the series columns don't change. (#1681)
- **CFB play-by-play:** a flag enforced after a kickoff touchback or fair catch moves the next snap off the 25 (47
  rows in 82 games), and 2025+ overtime timeouts follow the wall clock, so the snap after one shows it used. (#1655)
- **CFB play-by-play:** a play that declines one foul and enforces another penalizes the enforced foul's team (12 rows),
  2012-16's "TEXASSAN" is UTSA (91 more penalties move to it; its timeouts get a team), `yds_penalty` signs follow, and
  the box-score parity check counts the enforced foul, not a cut-off offsetting pair. (#1676)
- **CFB play-by-play:** a play wiped out by one foul while another was declined is no first down, and the next snap
  starts no new series; the enforced foul's yards were read as the play's gain. (#1681)
- **CFB play-by-play:** ESPN's feeds through 2013 often show a touchdown's or field goal's points on the plays before
  it. Most of those plays now show the score they were run at. 273210166 (Utah State at New Mexico State, 2007) had a
  touchdown on the 23 plays before it. Overtime, and any play after the scores stop adding up, are left alone. (#2024)
- **CFB play-by-play:** fouls, fumble recoveries, timeouts and spots go to the right team when the text uses a code the
  payload doesn't give ("UMD"), a name or code that looked like the opponent's ("OSU", "FLORIDA ST"), or "PENALTY Before
  the snap": 955 counted fouls and 127 fumbles lost. A muff recovered by catch interference is no turnover. (#1680)
- **CFB play-by-play:** kicks filed on the wrong side of the field are re-read with the receiver's next snap (a "loss of
  79" is a 19-yard return), ten picks typed "Passing Touchdown" are interceptions, and a grounded throw typed "Sack"
  is no attempt or target. Validation bounds a kick or return loss by the play's own spot. (#1676)
- **CFB play-by-play:** when ESPN files a game's opening drive again later under the same drive number, the copy at
  the start stays if its clocks, spots and gains are as good. Two games opened with a later play and the wrong
  kickoff team: 282432426 (Towson at Navy, 2008) and 302870277 (South Florida at West Virginia, 2010). (#2038)
- **CFB play-by-play:** where a touchdown row's net points are 8 (touchdown and two) or 6, `two_point_conv_result`
  follows them over ESPN's pointAfterAttempt, and `EP_end` follows the result. The two disagreed on 24 rows (2019-26);
  on 23 the 8 or 6 is consistent with the official final. (#1636)
- **CFB plays and series:** a period marker or possession note ESPN typed a run, pass or punt ("End of OT",
  "OKST ball on OKST 25.") is dropped like every other marker. A new series also starts where the ball changes hands
  inside one ESPN drive id, so a touchdown drive no longer ends "First down". (#1957)
- **CFB predictions:** `cfb_predict_games` takes `load_cfb_schedule` as shipped (ESPN's integer ids are cast to the
  ratings' `team_id` dtype; it raised on every package schedule), and an unrated team's `home_win_prob` is null,
  not NaN. `cfb_resume` and `cfb_season_odds` read a float team id as `"401"`, not `"401.0"`. (#1676)
- **CFB two-point model:** `prob_2pt` comes from a refit `two_pt_model` with three features (no `era`).
  The old fit averaged 0.50 on tries that convert 43%: it learned from the 1,960 rows ESPN labels.
  `calculate_two_point_probability` reads a pbp touchdown row's margin after the touchdown. (#457)
- **CFB** Two Youngstown State passes now credit Brandon Summers when the game roster and complete passing
  line agree. Regression tests cover historical snap repairs and opening possessions in overtime. (#1898)
- **CFB, NFL:** a `week` without `season_type` in `espn_<league>_cdn_schedule/_scoreboard` and
  `espn_cfb_cdn_rankings` (there `season` too) means the regular season. ESPN assumed the current
  phase: in bowl season week 1 was the bowls and later weeks were 0 games or an error. (#1760)
- **CFB, NFL:** player names are cut at whole words ("Arceto Clark", "Reid Forrest", "Todd Blythe"). "rush, fumbled"
  and "scramble" name the runner, a scoring summary names its receiver, and "III" keeps the surname before it. (#1845)
- **CFB:** "return for 0 yards , return for 13 yds" after a fumble counts the 13 yards in `yds_fumble_return`. (#1926)
- **CFB:** 2004's kicks ("Punt by Tom Malone (USC) no return by Hokies.") name the whole punter and returner, and a
  team is no longer written as a player. (#1926)
- **CFB:** `cfb_playoff_seeds()` and `cfb_standings()` give the four best-ranked champions of 2024 the
  top four seeds. Every other season is seeded straight, as before. (#2138)
- **CFB:** `cfb_special_teams_phase` rates the field goals tried before fourth down (6 to 9% a season), which it left
  out for want of `fg_make_prob`; its shrinkage constants are refit on play-by-play as of December 25, 2026. (#2004)
- **CFB:** `create_drive_summary` books an overtime-only drive to its plays' overtime with no time of possession;
  ESPN stamps some 15:00 (401677087: 3,846 s of possession in a 3,600 s game) or starts them in regulation. (#1731)
- **CFB:** `create_situational_stats` splits leading/tied/trailing, leading/trailing pace and garbage time on the
  score at the snap (`pos_score_diff_start`), not after the play: 2,228 of 2025's 125,733 snaps change state. (#1676)
- **CFB:** `espn_cfb_pbp` keeps one copy of the plays ESPN files twice: a drive filed again under a new drive id, in
  another quarter, without a clock or in other words, a score, or a flagged play with its words corrected. In about
  970 of 20,186 games it counted some plays, yards and EPA twice, the worst of them almost whole games. (#1677)
- **CFB:** `espn_cfb_pbp`: `gameSpreadAvailable` / `overUnderAvailable` are never null, True only for a market line; an
  `odds_override` without `overUnderAvailable` (the stored-odds rebuild) left it null in every published season. EPA, WP
  and the 2.5 / 55.5 default inputs are unchanged; published data picks this up at the next CFB reprocess. (#1675)
- **CFB:** `fox_cfb_play_process()` runs again: a Fox play with no spot left `start.yardsToEndzone` Float64, and
  the WP derivation's `is_in([2, 3])` raised under polars 2.0. A documented-integer play column that pandas made
  Float64 is cast back to its integer type when no value would change. (#1672)
- **CFB:** `lateral_player_name` ends at the clause after the name, so a team placeholder ("lateral to N/A
  for no gain", "to Team", "to WKU") is null and "lateral to #2 N.Amachree, End Of Play" keeps the name:
  107 rows of 2005-2026 change at the next reprocess. (#1675)
- **CFB:** `load_cfb_pbp` documents the seven columns the republished `espn_cfb_pbp` release added:
  `lateral_play`, `lateral_player_id`, `lateral_player_name`, `qb_epa`, `two_point_attempt`,
  `two_point_pass` and `two_point_rush`. (#1675)
- **CFB:** `load_cfb_pbp` returns the seven new columns in their documented dtypes on every season
  (`lateral_player_name` is an all-null column in the 2017-20 assets, so it came back as `Null`). (#1675)
- **CFB:** `load_cfb_usage_tackles` and `load_cfb_usage_position_group_tackles` document the
  `scrimmage_tackle_points` / `team_scrimmage_tackle_points` columns their releases carry. (#1675)
- **CFB:** `load_ncaa_mfb_player_stats` describes `yds_rush` as yards per carry, which it is, not the rushing total, and
  says which seasons have which statistics; six columns the college loaders return are now documented. (#2079)
- **CFB:** `ot_first_team` reads an overtime period's first play that is not a stoppage or a flag, whatever its
  down: in periods ESPN files as scoring rows at down 0 it named the team that answered a field goal (12 periods
  2022-25) or no team (26, 2019-25). (#1676)
- **CFB:** `parse_cfb_ncaa_pbp` no longer reads a school's state in brackets ("Miami (OH)", "LN(PA)23") as a tackler or
  a pass breakup, or a bracketed nickname ("Walker,Scott (Tre)") as the player. `cfb_ncaa_player_defense` puts a stop or
  recovery the page gives to the school on the `TEAM` row. (#2018)
- **CFB:** `parse_cfb_ncaa_pbp` puts the name after a 2010s incompletion in `broken_up_by`, not `tackler_1`, keeps the
  tackler on plays with a fumble, and separates two tacklers printed as one word when the game names each. (#1998)
- **CFB:** `two_point_attempt` counts every two-point shootout attempt; matching text and period label dropped 9 of
  401628439's 12. (#1731)
- **CFB:** `wp_after` (and `_naive`) is the next real play's `wp_before`, restated for the play's team, within a period
  or a half of regulation, and a try ESPN typed as a snap starts from the touchdown's end, so WPA telescopes: games
  off (final - opening home WP) by >0.01 467 -> 21 in a 593-game sample (2008/2014/2024-26). (#1669)
- **CFB:** `yds_fumble_return` reads the return after the fumble, so an interception or punt return before it is
  no longer booked as the fumble's: 319 release rows 2005-2026 move (318 to null, and 401013365 reads its 21-yard
  scoring return, not the 15-yard interception return). (#1675)
- **CFB:** `yds_receiving` reads the catch up to a lateral after it ("lateral to", "lat. to") or a turnover, and reads
  "for loss of N": about 208 release rows 2005-2025 move, 31 to null where the catch states no yards. (#1675)
- **CFB:** a 2009-16 review note no longer decides who fumbled. A fumble told ahead of the note stood, so its ball
  carrier is named (313370228010, Virginia Tech's Logan Thomas); a fumble named only in the note names nobody. (#1943)
- **CFB:** a 2025-26 kickoff or punt ESPN types by the fumble or flag after it is a kick again. A snap typed "Penalty"
  whose foul was declined or came after the play counts as the carry, attempt, sack or interception it was. (#1845)
- **CFB:** a field goal, punt or pass that ESPN types "Kickoff" is typed by its text, so it keeps its teams and
  expected points. Of the 26 released plays, 18 are 2025-26 field goals that were blocked or returned. (#1943)
- **CFB:** a fumble on a kickoff return that ESPN types as a fumble or a penalty belongs to the returning team. 66
  team-games had `turnovers_pbp` or `fumbles_lost_pbp` one off from ESPN's box; the play flags were wrong too. (#1680)
- **CFB:** a fumble recoverer no longer carries his team's short name ("KntSt Aaron Hull"), a sack-fumble names the
  sacker and not the man who recovered it, and long returner names are whole. (#1926)
- **CFB:** a kick that ends in a safety is a punt or kickoff, a tipped punt keeps its stated yards, and blocked or
  touchdown-row extra points before 2014 are attempts. A fumble return's "no gain" no longer replaces the gain. (#1845)
- **CFB:** a pick whose returner fumbled, typed a fumble recovery, is an interception and an attempt, not a completion
  (19 release rows: 2005 11, 2025 8); its fumble, turnover and drive split follow, and one 2005 row's `EPA` turns
  (252740142005: the defense kept the ball). (#1675)
- **CFB:** a regulation Timeout row takes the next snap's WP board in its half, as an overtime one does (in the 2014-25
  overtime games 44 of 3,192 with a next snap in the same quarter sat more than 0.10 off it). (#1676)
- **CFB:** a stale copy of an overtime drive filed under an earlier period, its snaps repeating the drive's later
  snaps word for word, is dropped (401282717: a false start, a completion and a run that never happened, ahead of
  the first overtime). (#1731)
- **CFB:** a strip-sack typed "Fumble Recovery (Opponent) Touchdown" is a pass and a sack (2 release rows, 2011).
  (#1675)
- **CFB:** a Timeout row takes the next snap's down, distance and spot (same team, same half), not ESPN's stale start,
  so it no longer reads as a skipped down (`down_skips` rows 2024/25/26: 116/182/353 -> 32/34/17); a play ending at
  the Timeout reads that start as its end (EPA moves on 35 punt and rush rows in a 593-game sample). (#1669)
- **CFB:** Align misplaced field goals and touchdowns with verified scoring events. (#1724)
- **CFB:** an interception the passer's team fumbled back into its own touchdown is that team's "Fumble Recovery
  (Own) Touchdown", with the interception kept on the passer; it was booked as the defense's score (one row in
  2004-2026: 401013365, EPA -9.42 to +4.58). (#1675)
- **CFB:** an offense's own fumble recovered for a touchdown that ESPN types as the defense's return is the offense's
  "Fumble Recovery (Own) Touchdown" (400869820's tying overtime score read EPA -12.06; it reads 1.94). (#1731)
- **CFB:** an overtime two-point try ESPN files with no team takes the scoring summary's team, else its drive's;
  5 of 762 overtime games 2004-26 credited a try to the wrong team (401426542: Houston's winning try, UTSA's). (#1731)
- **CFB:** Carry tied overtime win probability across rounds and recover mislabeled missed tries. (#1734)
- **CFB:** Correct mirrored field position on fumbles that change possession when the next first down confirms
  the new team's spot. Maryland's fumble at the Illinois one now costs 5.61 EPA instead of 12.78. (#1715)
- **CFB:** Correct mirrored turnover and return spots against the next first down. (#1726)
- **CFB:** Credit successful bundled two-point conversions before kickoff. (#1728)
- **CFB:** ESPN's short return touchdowns ("Barion Brown 99 Yd Kickoff Return", and the punt, fumble and blocked-kick
  forms) name the returner and his yards, and he is no longer the kicker or punter too. (#1926)
- **CFB:** in overtime a touchdown, field goal try or try ends the fixed drive, so the team that went second in one
  overtime and first in the next has two fixed drives, not one (400869820's Louisiana). (#1731)
- **CFB:** in overtime, `period` is the overtime of the row's possession where ESPN files later overtimes as period 5,
  so it can differ from `period.number` (ESPN's label, kept) and step back along the rows: Kennesaw State's last
  fourth down at UTEP (2024) read as the first overtime, -0.48 WPA; it reads -0.07. (#1731)
- **CFB:** Keep matrix assignments visible to the shared pattern check and run it before merge. (#1946)
- **CFB:** Orient enforced first downs using the next snap before computing expected points. (#1735)
- **CFB:** overtime WP: states the possession order can't have are worth the tie value and get no fourth-down board
  (16% of 2014-25 overtime fourth downs), the drive roll reads the spread (first snap vs horn 0.066 -> 0.028), and
  `live_bound` is fitted inside its range; 2014-21 level gap +0.14 -> -0.04 (design seen on 2004-25). (#1675)
- **CFB:** place a lone overtime touchdown in the second overtime when both drive endpoints and
  both teams' linescores confirm a scoreless first overtime. The original ESPN period stays in
  `period.number`, and no missing plays are added. (#2182)
- **CFB:** Prefer closing lines from pregame books and identify the core odds provider and quote type. (#1851)
- **CFB:** Recognize failed overtime shootout tries filed as own recoveries. (#1727)
- **CFB:** Reconcile delayed score credits and recover crossed regulation scoring drives. (#1738)
- **CFB:** Reconcile score drops in completed games when the scoring summary supports both final totals.
  A penalty before an overtime shootout attempt now carries the upcoming attempt's win probability. (#1716)
- **CFB:** Rejoin detached overtime scoring drives when the complete scoring sequence confirms their order. (#1737)
- **CFB:** Restore late regulation plays when both drive and clock confirm the order. (#1725)
- **CFB:** Restore the first letter of 2004 runner names when the name and team tag exceed 25 characters.
  The 577 affected rows previously read "enJarvus Green-Ellis" or "ornell Brockington" and now read
  "BenJarvus Green-Ellis" or "Cornell Brockington". (#1680)
- **CFB:** score bundled tries from the touchdown scorer's perspective, including returns
  and own recoveries. Preserve real overtime attempts and skip unavailable tries with
  no supporting score, result or play text. (#1690)
- **CFB:** the `load_cfb_usage_*` player loaders document and pin `player_id` as Int64, the dtype every
  season of their releases ships (it was documented as String). (#1675)
- **CFB:** the stats.ncaa.org parser reads "Lee, V." as V. Lee (it took the initial for a suffix) and keeps accented
  surnames ("Muñoz,Richie" is Richie Muñoz, not Richie). (#1926)
- **CFB:** the stats.ncaa.org parser reads a play that also mentions a timeout, a run out of punt formation, and
  "DEESE, JR, Derr" as Derr Deese JR. (#1926)
- **CFB:** the two-team Pac-12 of 2024 and 2025 no longer gets a simulated title game or a conference
  champion, so it can't take a playoff place reserved for champions. (#1949)
- **CFB:** the usage position-group and tackle loaders start at 2014 and `load_cfb_usage_st_blocks` at
  2008, where their releases start; an earlier season raises `SeasonNotFoundError` (it said 2004). (#1675)
- **CFB:** when ESPN files both attempts of an overtime two-point shootout period under one team, the made attempt
  takes the team the score says made it as `pos_team` and a failed one the other team (2019-26: 5 periods, e.g.
  401282146's T.J. Finley attempt moves from Alabama to Auburn). (#1669)
- **Checks:** Keep unpriced games visible and require complete scheduled evidence before reporting success. (#2055)
- **CI:** The merge verifier now checks applicable jobs on the reviewed PR, base and head. (#2115)
- **Code generation** Keep all 59 columns on sparse Liiga schedules. Check the generated Liiga
  and EuroLeague runtime modules against the captured schemas. (#1898)
- **College baseball and softball play text:** `error_position` no longer reads `ss3a`, and review notes such as "the
  call of out at first is confirmed" no longer add an out. (#1886)
- **College baseball and softball play text:** A batter who reaches on a dropped third strike is no longer an out, a
  strikeout or hit that ends in a double play keeps its type, and names such as `deMayo` and `Peña` are read. (#1886)
- **College baseball and softball play-by-play:** sacrifices are flagged in every season's wording, 2026 included.
  A batter thrown out after reaching counts as an out, and names printed with a trailing comma, infield
  flies and reaching on an error no longer parse as `unknown`. (#1844)
- **College baseball, softball:** `college_baseball_state()` reads regular-season games right. ESPN's
  rows there give the bases and outs before the play, not after it, and most states were wrong. (#2138)
- **College baseball:** "interference" after a runner's name is no longer read as part of the name, so a runner put out
  for interference on a strikeout counts as the second out. (#1901)
- **College baseball:** `runs_scored` counts a runner the page names without a verb ("RBI (0-0) CHRISTMAN."), but only
  when the RBI count says he scored. (#1901)
- **College baseball:** `scoring_runners` splits most names that ran together ("2 RBI CURTIS,Steph CRUZ,J scored") and
  keeps names with a lower-case ending ("Luis o scored"). (#1901)
- **College baseball:** play-by-play keeps names with a lower-case part ("De la Cruz", "ten Oever", "Daniel Rice iii")
  or an escaped apostrophe whole, so those plays get a batter and a play type. (#1860)
- **College basketball ratings** rate finished games that have no ESPN team box from the player box, when both teams
  have turnovers and points that add up to the final (88 games, 2003-2027), so ratings move at the next rebuild; they
  were left out silently, and games in neither box still are. (#1777)
- **College basketball ratings:** women's 2009, 2010 and 2012 keep Texas A&M-Corpus Christi, a Division I team whose
  games ESPN lists with no conference. (#1848)
- **College basketball:** bracketology and the season simulation find conference champions that ESPN typed as
  ordinary games or named only by round. Early-season events between two members of a conference no longer count as
  its tournament, so they no longer knock teams out of the projected automatic bids. (#1750)
- **College basketball:** game pages that use a school's other name ("FDU", "IU Indy", "NIU") now get its team ids
  even where the team's own schedule row is missing. (#2148)
- **College basketball:** in the ESPN games that list no turnovers (through 2007-08, and part of 2008-09), a side that
  scores twice in a row has two possessions, not one. Second-chance points there were about 1 a team-game too high.
  (#2031)
- **College basketball:** stats.ncaa.org plays give each team its own score on pages that list the home score first
  (1,196 games since 2009-10, nearly all at neutral sites). `fix_score_order=False` keeps the old reading. (#2089)
- **College basketball:** the men's play-by-play builder rebuilds the game and half clocks of seasons through
  2022, which ran 10 to 20 minutes high; the published files follow separately. The in-game win probability
  model is unchanged (a refit was not adopted), and scoring a season needs less memory. (#1765)
- **College basketball:** the NCAA team lists and their ESPN team ids gain 17 Division I team seasons they lacked,
  among them North Alabama and California Baptist 2019-20 and the women's Chicago State 2023-24 to 2025-26. (#2148)
- **College ESPN game ids:** a contest's own page now beats the teams' schedule pages. A game no id fits, or whose final
  differs, takes the one ESPN game with its teams and final or, if not already matched on both teams, one of its teams
  and its final within a day (`match_method` is `score` for both). (#2149)
- **College football (2025 on):** a run, a catch or an incompletion ESPN types "Penalty", for the foul enforced after
  it, counts as a play and a throw as a pass attempt. It has the ball's own yards and ends at the next snap's spot
  when that row has one (else at ESPN's). A first down the foul gave stays a penalty first down only. (#2025)
- **College football 2004:** a foul ESPN words by nickname ("15 yard penalty on Sooners.") is charged to that team,
  old nicknames (Orangemen) and shared ones (Tigers) included. Every such foul was charged to the offense, so
  `penalized_team`, the sign of `yds_penalty` and the box's penalties were wrong for fouls on the defense. (#2040)
- **College football docs:** about 190 column descriptions that were wrong, or borrowed from another
  table, now say what the column holds: the `load_cfb_*` and `load_ncaa_mfb_*` loaders, the Fox and
  247Sports pages, and `espn_cfb_schedule`. (#2006)
- **College football play-by-play:** a catch that ends in a safety is a completion, whichever source it comes from (53
  plays: ESPN 10, stats.ncaa.org 15, CBS 11, Fox 5, Yahoo 12), and in `clean_cfb_pbp`. A catch that the offense's foul
  wipes out still isn't one. (#1935)
- **College football:** `load_cfb_pbp_r()` returns `home_team_id` and `away_team_id` as `Int64` and the four timeout
  counts as `Int32` in every season. The release files store the ids as text and some seasons' timeouts as
  decimals. (#2231)
- **College football:** `parse_cfb_ncaa_pbp()` names both tacklers where a stats.ncaa.org page runs their
  names together ("Kelvin UmePete Balthrop", "GOFF, TraDariuADAMS, Blake"). Of the plays of 2013 to 2026,
  about 5,500 gain a name and 1,900 lose a wrongly cut one. (#2119)
- **College football:** Correct the opening overtime possession, late-filed second-overtime scores,
  automatic timeouts and kick penalties. Keep recovery credit separate from penalties and repeated
  pass descriptions, and retain compound surnames on fumbles. (#2166)
- **College football:** Keep Fox stats in their indexed columns when a cell is missing. (#2196)
- **College football:** Keep optional ESPN media IDs and team participant fields nullable across seasons,
  and charge team timeouts when a recorded snap shows the automatic break has already passed. (#2166)
- **College football:** Pass a complete NCAA game as `ncaa_plays` to `CFBPlayProcess` to fill missing
  tackles when the play and the defenders match uniquely. Existing ESPN credit stays in place. (#2166)
- **College football:** Recognize separately listed copies of two-point conversions and penalties assessed
  before a kickoff. Recover the down on a punt touchdown with a missing down marker. (#2206)
- **Croatia:** the Genius docs list the Premijer liga's `comp_id` for each season from 2016-17 (2017-18 is not on the
  site); 49946 is the second tier's 2026-27 id. (#1936)
- **Current impact:** a player carried from an earlier season who has not played yet this season now reports
  the variance the filter gives him on return (season shock and drift added, covariance reset), so his
  `prior_weight` and SDs on a date no longer change with the later dates requested; ratings are unchanged. (#1650)
- **Current impact:** a season with no usable previous-season points variance now runs at
  `noise_var_fallback`, not an older season's variance; `tools/fit_current_impact.py` records the league in
  its output directory and refuses a directory written for another league. (#1650)
- **Danish league:** `sportality_pbp` reads a game in which a team rebound names a player of the other team. The rebound
  stays with its team, without the name, as in the box score. (#2029)
- **Danish league:** a competition list under its older key is read, also beside an empty new key. (#2084)
- **Danish league:** a play that was entered after the game-end line no longer makes a finished game look unfinished.
  (#2029)
- **Data loading:** Keep KHL retries on the refreshed session and check paired WBB records before matching.
  Extend recorded reader checks and report missing captures and interrupted test jobs separately. (#2205)
- **Denmark:** a fixture without a date no longer refuses a whole `sportality_schedule` season. (#1890)
- **Discovery:** League searches and counts exclude imported dependencies. The reference index now shows
  signatures for 340 NBA, WNBA and G League stats wrappers. Docs search ranks matches from the league
  named in a query ahead of incidental mentions in other leagues. (#1687)
- **Docs** Find functions by compound league names such as `fiba_hub` and `nbl_au` in rebuilt indexes. (#1694)
- **Docs, ESPN requests:** 29 women's basketball `season` columns that hold whole numbers are described as years, no
  longer as "'YYYY-YY' string". The ESPN schedule, teams and play-by-play requests now go over https. (#2008)
- **Docs:** the `load_nba_pbp`, `load_wnba_pbp`, `load_mbb_pbp` and `load_wbb_pbp` pages list the 100 or so columns
  the files gained (player roles, play flags, possession context, second chance, play order), and an empty result
  carries them. `shot_value` is in WNBA 2005 to 2010. (#1925)
- **Docs:** the basketball play-by-play pages say which seasons lack baskets or free throws, count too many
  possessions, or do not number free throws, and that the NCAA 2010 files need a rebuild. (#1925)
- **Docs:** the CFB and WBB tutorials name 2004 as the first play-by-play season, not 2003 and 2002. (#1756)
- **Docs:** the Israeli `ibba_segev_*` game ids come from `ibba_games()` from 2020-21, not 2025-26, and the FEB club and
  team codes are described by what is known (null in 2020-21, filled in 2026-27). (#2051)
- **Docs:** the NBA Stats box score pages say they leave out preseason and All-Star games. (#1925)
- **Docs:** the returns tables of 87 functions now give the column types and order the parsers return: dates, date-times
  and lists were listed as text in 14 basketball and hockey sources, and numbers as text in some Savant ones. (#1858)
- **Docs:** the returns tables of the ASA goals-added, MLS match and standings, and NWSL lineup functions show each
  table returned, and 12 more (soccer, NFL, NBL, SHL, Basketligaen and Savant) match the live response. (#1879)
- **Documentation:** Check overloaded functions at their documented implementation
  and verify PWHL box ID types against the published tables. (#1823)
- **Downloads:** Propagate unexpected adapter errors without retrying the request. (#1917)
- **EASL:** `easl_pbp` has the game clock (`clock`, `clock_seconds`), which the server now sends. (#1890)
- **ESPN basketball play-by-play:** a made shot worded "made Free Throw" is a two-point field goal when the score rose
  by two (98 plays in the 2024-25 college seasons). (#2034)
- **ESPN basketball play-by-play:** a rebound or turnover by a player ESPN gave no id is the player's, not the team's
  (`is_team_play`, `is_team_turnover`), which also corrects how the next possession starts. (#2034)
- **ESPN basketball play-by-play:** the shooter and the assister no longer change places when the text and the box score
  use other first names for both ("Kateryna Dike" / "Katie Dike"). (#2034)
- **ESPN basketball plays:** fouls on players named "- Bench" (a 2002 WNBA game) get their own class, an isolation
  violation has a turnover type, and a player id ESPN also puts on a team's timeouts no longer hides team plays. (#1924)
- **ESPN basketball plays:** The WNBA's 2005-2010 "X Jump Ball" violations read as `kicked_ball`, as WNBA.com has them.
  A "3-point" miss is worth 3, and "bad pass / lost ball out of bounds" gets the `out_of_bounds_*` type. The G League's
  "Two Point Shot" label sets no value: a made three is a 3, and a miss whose text gives no value is null. (#1885)
- **ESPN college basketball play-by-play:** in 2007-08 and 2008-09 games that list no turnovers, free throws after a
  technical foul no longer split the shooting side's possession in two. (#2052)
- **ESPN college basketball play-by-play:** in games that list steals but no turnovers (2005-06 to 2008-09, some of
  2017-18), a side's possession after its own steal starts `after_live_ball_turnover`, not usually a dead ball. (#2052)
- **ESPN NFL play text:** reads the full-name wording of 23 games of 2009-16 ("Kyle Orton pass complete to Miles
  Austin for 15 yards") and a No Play that ESPN's text cuts off. (#1928)
- **ESPN parsers:** A payload with two keys that share one snake_case name, such as an MLB player's `debutYear` and
  `debut.year`, parses to one column with the first value present; it raised `AttributeError`. (#2122)
- **ESPN plays:** a warning says when ESPN has more pages than were returned, and the new `page` argument fetches them.
  Australian football has about 1,600 plays a game, and only the first 1,000 came back. (#1891)
- **ESPN plays:** every `espn_<league>_game_plays` gains `team_id`, `athlete_id` and `athlete2_id` after its other
  columns. The two players are in ESPN's order, which differs by sport: shooter then assister in basketball, pitcher
  then batter in baseball. (#1891)
- **ESPN snapshots:** In January, and for a `since_date` in an earlier year, `espn_transactions_snapshot()` also reads
  the feed of the year before. ESPN's default feed starts over on January 1, which lost late-December moves. (#1967)
- **ESPN:** `athlete_awards` returns every award `$ref` link (`limit`, not ESPN's 25-row page) with a working example
  id, and `athlete_vs_athlete` documents its MLB batter-versus-pitcher example. (#1676)
- **ESPN:** `espn_<league>_statistics_league` (soccer too), `_team_depthcharts`, `_leaders_core`,
  `_event_competitor_leaders`, `_event_play_personnel` and `_draft` (pass `season=`) return rows, not an empty frame;
  the Core v2 leaders add `event_id` and `active`, and `ESPN_DEPTHCHART_LEAGUES` lists the NHL. (#1676)
- **ESPN:** `event_competitor_record` reads `.../competitors/{id}/records`, the link ESPN publishes (`/record` is 404 in
  every league probed), and `coach_season` reads `seasons/{season}/coaches/{coach_id}`. (#1676)
- **ESPN:** `event_propbets` reaches ESPN's prop-bet route and `event_leaders` reads football and baseball games
  (basketball and hockey answer 400, documented); see Breaking for their new arguments and columns. (#1676)
- **ESPN:** nfl / cfb `season_qbr` default `group_id` to 9 / 80 (the route is 404 without a group), and `athlete_bio`
  moved from Site v2 (404) to Web v3. (#1676)
- **EuroLeague and EuroCup:** `euroleague_game_pbp` has `clock` and `clock_seconds`. The feed's `markertime` freezes
  its minute in EuroCup up to 2014-15 and prints exact minutes one too high up to 2015-16; it is unchanged. Both new
  columns are null where the feed does not settle the time. (#1932)
- **EuroLeague and EuroCup:** `euroleague_pbp` numbers each overtime (`quarter` 5, 6, 7); all were 5. (#1890)
- **FEB:** `feb_standings()` reads a table that marks a sanctioned club in a last column without a name, as in Segunda
  FEB and LF2 2020-21. (#2145)
- **FEB:** the docs of `feb_standings()` say that finished seasons print league points and no win percentage, so
  `win_pct` is null there. (#2157)
- **FIBA:** a count sent as text with a decimal (`"12.0"`) is an integer, so its column keeps its type. (#2084)
- **Football drive starts:** in the Yahoo, CBS, Fox and NCAA sources a drive that opens with a kickoff starts where the
  offense took over, as in ESPN's feed, not at the kickoff's own spot. The source contract refuses adapted summaries
  whose drives start at the tee. (#2080)
- **Football:** `tendencies` and the usage box score every drive from its plays (new `football.drive_points`, the
  nflfastR / cfbfastR way): the offense's own TD 7, made FG 3, else 0, so ESPN's header no longer credits a pick-six,
  hides a late field goal or credits both offenses. Pass whole games: a scrimmage-only frame now warns. (#1676)
- **Football:** Keep injected Fox CFB and NFL envelopes with missing event data offline. (#1753)
- **Football:** passing `tendencies` or the usage box a frame cut to snaps now raises a Python warning, so it shows
  without any logging setup; it was only logged. (#1677)
- **Football:** Show numeric role tokens in validation and recover CFB passer names confirmed by the box. (#1854)
- **Football:** the special teams boxes no longer credit a returner with the touchdown when the kicking team recovers
  a fumble or muff and scores (14 NFL kicks in 2002-2026, and 32 kickoffs and 51 punts in CFB in 2004-2026). (#1676)
- **Football:** When a play table omits `rush` or `pass`, fumble attribution uses the explicit play type to
  distinguish scrimmage plays from kickoff returns. Supplied flags are unchanged. (#1685)
- **FotMob:** the docs say that FotMob may refuse calls (`matchDetails` answered HTTP 403 on 2026-12-23), and a
  403 from it is no longer retried. (#1923)
- **Fox play-by-play, NFL and college:** a foul Fox calls "offset" is read as offsetting, and in the NFL boxes one it
  calls "accepted" as enforced. In eight NFL games, all 16 team totals now match ESPN's count and yards; 12 did. College
  games keep the college penalty rule in the situational stats, whatever their wording. (#1677)
- **Fox:** `fox_cfb_schedule` labels bowl and playoff games (`Bowls`, `Playoffs`) in `week_label`, which was null for
  them, and fetches the playoff segment. (#1822)
- **Fox:** `fox_nba_odds`, `fox_wnba_odds`, `fox_mbb_odds`, `fox_wbb_odds` and `fox_nhl_odds` return the six-pack
  (spread or puck line, to-win, total) again. The parser now reads Fox's `sectionList` `six-pack` module as well as the
  top-level `sixPack` key. (#1676)
- **Fox:** the basketball and hockey `fox_*_odds` functions, `fox_nfl_odds` and `fox_mlb_odds` return a zero-row frame
  with the documented columns for a game with no line. (#1676)
- **Game locations:** six games get a location: two San Francisco bowls, Webber International's 2008 and 2009 games in
  Lake Wales, FL, and the NHL's 2011 and 2019 Heritage Classics. Saint Peter's 2003 to 2005 home games keep their own
  stadium, in Jersey City. (#1990)
- **Game locations:** the NHL's outdoor game of February 27, 2016 (Colorado and Detroit) is placed at Coors Field, and
  the Colts' home games of 2006 and 2007 at the RCA Dome instead of the stadium that opened in 2008. The `elevation` of
  `load_cfb_team_info()` is documented as meters, carried as text. (#2026)
- **Genius basketball games:** a game whose scorer closed the last period but never the game is now read, when its
  newest play ends the last regulation period or an overtime at 0:00 and the score is not tied. (#2152)
- **Genius basketball schedules:** a schedule whose blocks name no team or competition (`LKL`) is read when the page's
  own competition field matches the one asked for. Every page with that field is now checked by it. (#2152)
- **Genius basketball schedules:** an empty team or venue name is null instead of an empty text. (#2152)
- **Genius basketball, games that have just ended:** such a game can still change, and an overtime may still follow.
  Read it again later when its plays have no `game` / `end` row. (#2152)
- **Genius basketball:** the per-league functions read 2015-16 games whose page has no id fields, and
  `genius_competitions()` takes a one-year season from the label when Genius files it under another year. (#2131)
- **Genius game aliases** (`esake_pbp()` and the like): a match page that came back empty or without a competition
  name is asked for again on the next call, not remembered for an hour. (#2051)
- **German ProA:** a finished game is no longer refused because another game is being played at that moment. The site
  sends the live game's updates to every visitor, and the `proa_*` game functions now leave them out. (#2145)
- **Hockey standings reference:** `points` in the `<league>_standings` tables is standings points, not goals plus
  assists, and `row` in `kijhl_standings` is regulation and overtime wins. (#2194)
- **Hockey** Require the fitted NHL shot features, preserve missing-strength coverage, and include
  the PWHL season and game type when the league identifies them. (#1898)
- **hockeytech**: `pwhl_game_shifts()` and the other HockeyTech leagues' shift readers treat a shift that the league
  never closed as open again. The feed now ends such a shift at `00:00`, which kept the player on the ice until the
  end of the period in `on_ice_home` / `on_ice_away`, the strength state and time on ice. (#2097)
- **HockeyTech:** a goal at the corner of the canvas, a placeholder in nine junior leagues, has no
  location, shot distance or angle. (#2138)
- **HockeyTech:** Keep later power-play windows usable when a penalty has no duration. (#2191)
- **HockeyTech:** play-by-play keeps the visiting faceoff taker, the player hit and the goalie going out
  (`goalie_out_*`); PWHL player impact charges a penalty to the player who took it, not the one who served it. (#1889)
- **HockeyTech:** play-by-play names the blocker of a blocked shot (`player_two_*`), and the shooter, goalie and team of
  a penalty shot and a shootout attempt (PWHL, AHL and the other leagues of that feed). (#1860)
- **Hungary:** `hunbasket_player()` and `hunbasket_player_career()` raise `AssetFetchError` for a player page that
  still shows a career, but not in the known tabs. They read it as a player without a career before. (#2157)
- **Hungary:** `hunbasket_player()` and `hunbasket_player_career()` read a player without a club or a career table
  (no career rows), and a birth year the site prints as `-000` is null. (#2145)
- **Hungary:** `hunbasket_schedule()` reads the men's 2009-10 and the women's 2012-13, where a later stage holds games
  under a regular-season code. A game that two stages list comes once, and an unknown day is null, not in year 1.
  (#2145)
- **International basketball:** a warning about odd values names a game only when every row is of that game. For a
  schedule it named the first one. (#2084)
- **International basketball:** P. LEAGUE+, Unrivaled and the FIBA game pages use `SDV_PY_PROXY` and stop at bot checks.
  `proxy={}` now covers the lookups DBL, FIBA and SCB make first, and TBF takes it. SCB asks again after a 403 only when
  its key was refused. (#2077)
- **Israel:** `ibba_games` gives no `segev_game_id` before 2020-21: those ids are gone or reused at Segev, so some
  returned another game's plays. `external_id` keeps the raw value. (#1890)
- **Italian league:** `lba_box_score` lists a player who changed clubs once when his two clubs meet, for the club he
  played for. The site can list him for both with the same stat line. The points and minutes of each club prove his;
  without proof the game raises `AssetFetchError` and names him. One who did not play is left out. (#2044)
- **Italian league:** `lba_calendar` of a finished regular season, asked without a round, now says that a round is
  needed, and its raw answer lists the rounds. Both looked as if the season had no games. (#2033)
- **Italian league:** `lba_calendar` reads a playoff round (2001 = game 1 of the quarterfinals) again. (#2029)
- **Italian league:** a round that the site's list of rounds lacks is refused: nothing says which stage of the
  playoffs its games are from. (#2084)
- **Italy Serie A2 (`lnp`):** `lnp_pbp` returns finished games whose period line merges or leaves out overtimes, or
  whose plays lack the end mark, once the box score (and for the end mark the schedule) proves them. (#2198)
- **Italy Serie A2 (`lnp`):** `overtimes` in `lnp_game` counts overtimes that the period line merges or leaves out,
  and a finished game whose period line lost a quarter is returned without that line. (#2198)
- **Italy Serie A2 (`lnp`):** a game whose period line does not add up to its final score is refused until its day is
  over, because it can be in overtime. (#2198)
- **KBL:** `kbl_pbp` leaves `clock_seconds_left` empty where the site gives more time than the period has. (#2033)
- **KBL:** `kbl_player_box()` and `kbl_team_box()` serve games before 2006-07 whose text-cast is empty or partial, when
  the points add up to the final score. Their plays stay refused. (#2162)
- **KBL:** `kbl_score_track` and `kbl_game_leaders` no longer request the box score, which they don't use,
  so a fault in it doesn't stop them. (#2084)
- **KBL:** `kbl_shots` gives every player the club of the box score. The chart can file a player who moved under his
  former club, also when that is the opponent. This costs one more request per game, also for
  `kbl_score_track` and `kbl_game_leaders`, which read the same answer. (#2033)
- **KBL:** the shot chart of a game that files a player under a third club is no longer refused. He gets the club of the
  box score. (#2029)
- **KenPom:** `kenpom_win_probability` returns `winprob_dataset`, `game_data` and `runs` (port of hoopR `kp_winprob()`,
  parsed from the page's embedded script; it returned `{}`), with the same dtypes for every game. (#1676)
- **KenPom:** a logged-in account whose subscription has lapsed raises `AssetFetchError` naming the renewal, instead of
  every wrapper returning `{}` from KenPom's subscribers-only notice page (HTTP 200, no login form). (#1676)
- **KenPom:** box-score pairs such as `fd_s` now use a plain hyphen (`4-2`); KenPom's non-breaking hyphen (U+2011) is
  replaced in every text column of the parsed tables. (#1676)
- **KenPom:** the `kenpom_efficiency` docs say that `off_rating_adjusted_rk`, `def_rating_adjusted_rk` and
  `tempo_adjusted_rk` hold the margin over the Division I average, and that the rank is in the `*_rk_rk` column. (#1676)
- **KenPom:** the depth chart's `number` is text, like every jersey. `kenpom_game_attributes`' example uses a slug
  KenPom serves, so its capture was redone; six captures whose live columns changed were refreshed, and every page's
  logged-in bar is redacted. (#1676)
- **KenPom:** the overtime and tournament columns of `kenpom_team()` are text for a team with no overtime
  or tournament game, so two teams' schedules stack. (#1948)
- **KenPom:** the three position tables of `kenpom_game_plan` keep the team's own row, which was dropped, and give each
  national rank its own `_rk` column. (#1879)
- **Loader docs, CFB percentiles:** the `_pct`, `_pos_pct` and `_conf_pct` texts give the real ceiling: the best of n
  scores 100 * n / (n + 1), not 100. (#1745)
- **Loader docs, CFB:** the returns tables of `load_cfb_team_summaries` and `load_cfb_team_summaries_weekly` list the
  15 published fumble-recovery and opponent field-goal luck columns. (#1745)
- **Loader docs, NFL passing:** `load_nfl_adv_passing` lists the published `CPOE_att` attempt count, and its docs say
  the four completion-probability fields are also null in preseason games and Pro Bowls. (#1714)
- **Loader docs, NFL:** `load_nfl_adv_player_usage`, `load_nfl_adv_position_group_usage` and `load_nfl_adv_team_usage`
  list their red-zone share, team touch and air-yard columns (air yards are null on every row). (#1745)
- **Loaders:** five loaders accept seasons that were published but refused: `load_cfb_team_talent` and
  `load_cfb_special_teams_phase` from 2004, `load_mlb_leverage_index` from 2015, and
  `load_nba_stats_player_boxscores` / `load_nba_stats_team_boxscores` from 1993-94. (#1756)
- **MBB / WBB crosswalks:** `{mbb,wbb}_team_crosswalk(season=...)` lists that season's Division I teams
  (ESPN's season group, the conference reference, and teams with ten own-conference games), not
  today's ESPN list; names stay ESPN's current ones. (#1629)
- **MBB / WBB:** `*_bracket_sim` aligns the field's `team_id` to the ratings' dtype the same way. (#1676)
- **MBB / WBB:** `exp_total` uses the season's own average tempo and the average game length. Error against later games
  falls slightly (men 2025: 13.05 to 12.97 points); the mean stays within 1 point once teams have 8 games. (#1677)
- **MBB / WBB:** `strength_of_schedule` ignores games that were never finished (ESPN ships canceled ones 0-0, which read
  as an away win): 18 men's and 24 women's games in 2026. Tied teams now come back in a fixed order. (#1677)
- **MBB / WBB:** ESPN shot files give every miss 0 points through 2013. Player value inputs, play style and the shot
  adapter now read two or three points from the play text there, so misses count again. (#1877)
- **MBB / WBB:** the reference shows what `adjusted_breakdowns()`, `mbb_adjusted_breakdowns()` and
  `wbb_adjusted_breakdowns()` return (#1996)
- **MBB / WBB:** the released ratings' `adj_tempo` still counts overtime until they are rebuilt. With this version
  they put `exp_total` about 1 point too high (men 2026); ratings computed with this version don't. (#1677)
- **MBB crosswalk:** a team in ESPN's men's Division I group that the conference reference does not list
  needs ten games that season, which leaves out Hartford 2024-2027 and St. Francis Brooklyn 2024 (2024
  now has 362 teams), as in hoopR #304. WBB membership is unchanged. (#1631)
- **MBB in-game WP holdout check:** scores the lineless prior again. The 2026 play-by-play release gained betting
  lines, which had replaced that prior in 4,759 of 6,275 games. The shipped model is unchanged. (#1745)
- **MBB, WBB:** `parse_ncaa_bb_game_pbp` ends a possession at a trip's last free throw, not at one followed
  by a substitution, and reads an own goal after a turnover as two points for the other team.
  `fix_ft_trips=False` and `fix_own_goals=False` keep bigballR's rules. (#1988)
- **MBB, WBB:** `parse_ncaa_bb_game_pbp` reads the 2009-10 pages that write `2PTR`, `PUTBACK`, `9:07` or
  `D,J. Cunnigham`, or leave overtime out of the line score. An assist goes to its own team's basket,
  not to the row before it (`fix_assists=False` keeps bigballR's rule). (#1971)
- **MBB, WBB:** possessions no longer count a foul as one: through 2013 ESPN types "Foul on X" as "Foul Turnover",
  which gave 24% to 40% too many (`possession_number`, the splits, second-chance and EPV inputs). (#1863)
- **MBB, WBB:** the projected field and every simulated season take 76 teams from 2027 (12 opening
  games); they used 68 in every season. Men's fields are 65 from 2001 to 2010 and women's 64 through 2021. (#2138)
- **MBB/WBB:** `parse_ncaa_bb_game_pbp` splits the mixed-case 2009-10 stats.ncaa.org rows at the event word; it left
  the whole text in `event_type` on ~95% of 2009-10 games. The split also parses more rows on 53 released 2011+ games,
  mostly accented names. (#1676)
- **MBB:** Include the season rating sources module in the declared exports. (#1855)
- **MBB:** the stats.ncaa.org play-by-play reads "SMITH,JR,IVY" as IVY.SMITH, the roster's name, not
  JR.SMITH: 32,455 plays of 2010 to 2023. Published files change only when next rebuilt. (#1863)
- **MLB catcher blocking:** `mlb_catcher_blocking()` takes `runners` (`load_mlb_runners()`) and counts every wild pitch
  and passed ball. The pitch text alone names 105 of 2024's 1,678. Blocking runs now correlate with Savant's at 0.89 to
  0.94 each season from 2018. Without `runners` it warns. (#2003)
- **MLB game story:** a game first listed as postponed keeps its final when you pass the whole `load_mlb_schedule`
  table (516 games since 2015 are listed that way), and the seven-inning doubleheaders of 2020 and 2021 go to extra
  innings in the 8th, with the runner placed on second. (#1995)
- **MLB, college baseball, college softball:** win probability added sits on the plate appearance that made it (it sat
  on the next one), and win expectancy comes from run distributions, not a one-season table with empty states.
  Against Savant for 2021, 2024 and 2026: WPA correlation 0.998, and no swing over half a win that Savant lacks. (#1796)
- **MLB, NHL:** `sportsdataverse.mlb.mlb_pbp` and `sportsdataverse.nhl.nhl_teams` are the functions again; each name
  gave the module of the same name, so calling it failed. (#1951)
- **MLB:** `advancement_opportunities` no longer counts a runner left on base by the third out as one who scored, a
  runner thrown out as one who made it, or a ground ball as a chance to tag up. On full-season 2024 the runs now
  match Savant's extra-base runs at 0.76 (was 0.19). (#1763)
- **MLB:** `load_mlb_pbp` returns `game_type` (`R`, `F`, `D`, `L`, `W`), so regular-season and postseason plays can be
  told apart. The release files of all 39 seasons carry it from December 24, 2026. (#1887, #1933)
- **MLB:** `mlb_baserunning_value` takes the sprint-speed leaderboard as returned (its `player_id`, integer or
  text) instead of raising ColumnNotFoundError on `runner_id`; a float id raises; tied runners sort by `runner_id`,
  so the order is stable. (#1676)
- **MLB:** `mlb_baserunning_value` warns when no runner has a speed on the sprint-speed board (an empty board,
  the wrong season, or MiLB, which has none) and still scores every runner against a flat 0.5. (#1676)
- **MLB:** `mlb_catcher_framing()` centers each regular season at zero. The league used to add up to about -320 runs,
  7 for a full-time catcher; against Savant's 2024 runs the correlation goes from 0.885 to 0.945. (#1965)
- **MLB:** `mlb_count_chain_steps()` leaves out plate appearances whose pitches the feed made up
  (`is_placeholder`), 8% of them in 1990 and 2% in 1999. (#2103)
- **MLB:** `mlb_pbp` returns one row per pitch and event, with counts and runners before it. It returned an empty
  table, as did `mlb_draft`, `mlb_game_content`, `mlb_game_context_metrics` and `mlb_meta`. (#1974)
- **MLB:** `mlb_stolen_base_value` gives a runner on no sprint-speed or pop-time board the rate of the others like
  him instead of a flat 0.5, and `sb_run_value` matches Savant's basestealing runs at 0.91 on 2024. (#1763)
- **MLS and NWSL docs:** MLS half lengths are described as milliseconds, not seconds, and NWSL short names say what
  they name. (#1879)
- **Models:** xgboost 3.1 or later is required. Older versions read most of the bundled models without an error and
  give wrong win probability, expected points and expected goals. (#1911)
- **NBA / WNBA / MBB / WBB:** `*_predict_games`, and the MBB / WBB `strength_of_schedule` and `*_season_sim`, accept
  ESPN's Int32 `home_id` / `away_id` from the package schedules: they are aligned to the ratings' dtype, so the join no
  longer fails. The season sims still need games against unrated opponents dropped first. (#1676)
- **NBA / WNBA / MBB / WBB:** `season_game_excitement()` and `nba_game_story()` read each game in its corrected
  play order (`order_index`) where every play has one, not by ESPN's `game_play_number`, so the score no longer
  steps back mid-game (404 of 435 games of the NBA 2026-27 file); a story's `order` is the place in that order. (#1818)
- **NBA / WNBA / MBB / WBB:** the in-game win probability fitting scripts read each game in its corrected play
  order (`order_index`), as the scoring does. The bundled models are unchanged: refit in that order, they tie. (#1843)
- **NBA / WNBA possessions:** `points` and the score margins are summed from the plays. The feed posts a wrong score
  on some plays, which made single possessions worth up to 103 points in 102 NBA and 22 WNBA games. (#2118)
- **NBA / WNBA:** `attach_possession_lineups` takes the ten on the floor at a possession's first live action, not at a
  substitution or timeout logged before it: 5.5% of 2025-26 NBA possessions change. The game stints count a possession
  on its own ten, and published files change only when a season is rebuilt. (#1947)
- **NBA / WNBA:** `load_nba_schedule` and `load_wnba_schedule` type the regular-season All-Star and Rising Stars
  games ESPN files as `STD` (NBA 2013-2017 and 2019, the 2018-2020 Rising Stars, WNBA 2001-2002) `ALLSTAR`
  (`STD_TYPED_EXHIBITIONS`). (#1649)
- **NBA / WNBA:** `nba_crosswalks_from_archive` / `wnba_crosswalks_from_archive` date a game by the team game log, the
  day it was played. The box score summary keeps a rescheduled game's first date, which left 11 NBA games of 2025-26
  unlinked or linked to the postponed listing. (#1947)
- **NBA / WNBA:** `player_season_box_rates` and `player_game_expected_box` drop the All-Star weekend games,
  which ESPN files as regular-season games under teams of their own (a team with under a quarter of the
  season's median games). LeBron James's 2024 line had 73 games, now 72. (#1645)
- **NBA / WNBA:** `player_season_box_rates` and `player_game_expected_box` drop the NBA Cup and WNBA
  Commissioner's Cup finals (the schedule's `CC`, `EXHIBITION_TYPES`), and the playoff players'
  regular-season baseline drops them and the All-Star games. LeBron James's 2024 line now has 71 games. (#1649)
- **NBA / WNBA:** a game never played (scored 0-0) no longer counts in either team's record in `nba_team_strength`,
  `nba_team_luck`, the coach season tables and the season sims' prior records. Regular-season effect: the cancelled
  2013-04-16 Pacers at Celtics, and the 2018-08-03 Aces forfeit, which the official standings do count. (#1676)
- **NBA / WNBA:** Shots filed at `(0, 0)` through 2009-10 (WNBA 2010) have no recorded location. Zones, curves,
  chain maps, play context, `is_paint` and `shot_cells` now keep only the dunks, layups and tip-ins among them at the
  rim. The rest (jumpers, hooks, threes) have no distance. (#1877)
- **NBA / WNBA:** v3 placement classes a coach's-challenge request (`type_text` "Challenge") as the timeout v3 files it
  as, not a replay, so it aligns to its v3 action, between the challenged play and the ruling (NBA 2024: 330/330
  aligned, from 1; WNBA 2025: 104/106). (#1669)
- **NBA and WNBA lineups:** `players_on_court_from_quarter_boxscores()` ignores a period box score that the period's own
  plays contradict, and opens a first period that has none with the listed starters. (#2074)
- **NBA and WNBA stats capture:** an answer for another season than the one asked is no longer
  saved, one already on disk is asked for again, and `playoffpicture` gets its season. (#2149)
- **NBA and WNBA:** a free throw is no longer lost from ESPN play-by-play when ESPN puts its text on the coach's
  challenge row beside it (one published game so far, the 2020 All-Star Game). (#2011)
- **NBA and WNBA:** a miss whose text means a two ("misses 24-foot jumper") is a two wherever ESPN placed it, there and
  in `calculate_nba_player_stats`, `calculate_wnba_player_stats` and their team versions. (#2020)
- **NBA and WNBA:** a period the league's feed only opened, or numbered 0, no longer adds minutes to stints, player
  impact and game flow. Four published games are affected; their files change when next rebuilt. A
  game called off before the fourth quarter now ends there in the game flow. (#2090)
- **NBA and WNBA:** V3 play-by-play now identifies six historical turnover types in `turnover_type_std`.
  Blank subtypes stay `unspecified`. Steal and live-ball flags are unchanged. (#2164)
- **NBA and WNBA:** with `v3_placement=True`, a coach's challenge request in `espn_<lg>_pbp()` plays no longer moves
  behind its ruling or the free throws ESPN lists after it; stats.nba.com sometimes files it after them. Published
  files change when they are next rebuilt. (#1963)
- **NBA Stats:** a result set with a null or numeric header parses (`column_<position>` for a null one); it raised.
  (#1947)
- **NBA, WNBA and college basketball:** `sc_play_pts` counts every basket told on a free throw's row ("made Layup. …
  made Free Throw.", "made 2 Free Throws."), less what the other team scored there and at most what the offense's
  score rose. Such a row counted as one free throw. Two plays in 98 seasons change. (#2027)
- **NBA, WNBA and college basketball:** a made basket in the ESPN play-by-play counts as the points it scored in the
  second-chance and game-split counts. The shot's location had turned some long twos into threes, most of all in NBA
  2001-02. (#2020)
- **NBA, WNBA, G League:** the opponent filter on `*_stats_playergamelogs()` and `*_stats_teamgamelogs()` works; it was
  sent under a name the server ignores, so every opponent's games came back. (#1919)
- **NBA, WNBA, MBB and WBB:** `espn_<lg>_pbp()` and `helper_<lg>_play_by_play()` read a finished game ESPN marks
  `playByPlaySource: "none"` when its plays reach the final score; they dropped 26 such NBA and WNBA games.
  Published files change when they are next rebuilt. (#2087)
- **NBA, WNBA, MBB and WBB:** `espn_<lg>_pbp()` running scores no longer fall in games whose feed is missing
  scoring plays but ends on the final (new `score_source` value `"patched"`); they kept ESPN's falling scores.
  Published files change when they are next rebuilt. (#1955)
- **NBA, WNBA, MBB, WBB:** `espn_<lg>_pbp` keeps the name the text gives a player the box score leaves out,
  and no longer credits the second player when ESPN drops the first. (#1863)
- **NBA, WNBA, MBB, WBB:** `espn_<lg>_pbp` lets the play text decide the event, and its players, when ESPN's
  `type_text` disagrees with it, as in 41 WNBA games of 2012 and 244 MBB games of 2018. (#1863)
- **NBA, WNBA, MBB, WBB:** `player_game_splits` keeps one player order for a game without a player box. (#1863)
- **NBA, WNBA, MBB, WBB:** `violation_type` and `turnover_type_std` read more kinds, such as kicked ball, delay of
  game and illegal screen. Published releases change only when they are next rebuilt. (#1863)
- **NBA, WNBA, MBB, WBB:** ESPN plays logged under a team that is not in the game (Houston as 2758 in 253510006) go to
  the right club, and their points with them: 14 published games, 10 of which ended on a wrong score. Files change
  when next rebuilt. (#2081)
- **NBA, WNBA, MBB, WBB:** free throws of a technical foul called after a second-chance basket no longer count as
  second-chance points in `second_chance_plays` and the second-chance boxes. Published files change when next rebuilt.
  (#2081)
- **NBA, WNBA, MBB, WBB:** season and game stats from plays drop missed NBA heaves (field goal attempts equal the box
  in 2,595 of 2,642 team games of 2025-26, up from 1,642) and count a "three" that put two on the score as a two, as
  the game splits now do. (#2090)
- **NBA, WNBA:** `espn_<lg>_pbp` gives a play ESPN labels a made free throw `score_value` 1 where ESPN sends 0:
  2013 to 2019, a tenth of NBA 2020 and a fifth of WNBA 2012. Summing the column missed those points. Published
  releases change only when they are next rebuilt. (#1925)
- **NBA, WNBA:** `is_steal` and `is_live_ball_turnover` count "X lost ball turnover Y", about 190 steals an NBA
  season from 2013 to 2018. (#1863)
- **NBA, WNBA:** `nba_rated_priors()` and `nba_pregame_projections()` rate the 2001-02 to 2014-15 Clippers, the 2005-07
  Hornets and the 1997 Charlotte Sting. ESPN and the leagues' stats sites spell those teams differently, so 1,373 games
  had no probability. (#2207)
- **NBA, WNBA:** `reb` in `basketball_team_games` is offensive plus defensive rebounds, the same in every season.
  (#1786)
- **NBA, WNBA:** the repair of doubled team turnovers no longer halves a right total in other seasons, where a team's
  player and team turnovers are equal (13 NBA and 6 WNBA team-games). (#1786)
- **NBA/WNBA tracking value:** `nba_tracking_shot_diet_value()` (and the WNBA wrapper) joins catch-&-shoot
  and pull-up on season, player and team ids, so a player stats.nba spells two ways ("Bobby Portis" /
  "Bobby Portis Jr.") is one row with a `shot_diet_delta`, not two half-null rows. (#1658)
- **NBA/WNBA:** `nba_coach_seasons()` and `wnba_coach_seasons()` credit far more games in seasons that changed
  coach: interim coaches count, and coaches ESPN dropped from its lists are asked for by id. (#1999)
- **NBA:** 2002-2012 team turnovers are right: ESPN's `total_turnovers` is twice `team_turnovers` there, and only boxes
  with no team turnover were repaired. Affects `team_game_rates`, `player_game_rates`, `nba_game_story` and
  `basketball_team_games`: turnover rate and pace come down, offensive rating and usage go up. (#1786)
- **NBA:** 2007-08 regular-season rebounds are read from the right columns. ESPN files them one column over, which put
  offensive rebounding near 42%. Affects `team_game_rates`, `basketball_team_games`, `nba_game_story`,
  `official_game_rows` and the box-score team ratings. (#1786)
- **NBA:** `build_archive_crosswalks` pairs 8 players whose ESPN and stats.nba names never matched (Nene, Flip
  Murray, Spanoulis, DJ Mbenga, Ayon, Kravtsov, Datome, Spellman) through an ESPN-to-stats id table, and its joins
  and sorts keep row order, so the greedy per-game match gives the same pairs on every run. (#1666)
- **NBA:** `build_play_context_shots` counts a putback only off an offensive rebound. A defensive rebound scored at the
  other end within two seconds was counted too (2.6% of 2025-26 putbacks). `is_second_chance_shot` also counts a shot
  after a team offensive rebound, as the possessions table does: about 15% more second-chance attempts. (#1947)
- **NBA:** `enhanced_pbp_from_payload()` gives two 1996-97 players' plays their box score ids: Melvin Booker's in 14
  games and Lionel Simmons' in one. The lineups counted them as two players or left their spot empty. (#2107)
- **NBA:** `load_nba_stats_matchups` documents `matchup_time_sec` (in every `totals` file) and the 2026-27
  totals file's Float64 counts. (#1675)
- **NBA:** `nba_l2m()` fills `pos_id` for 2026-27 games again: the league spells that field another way this season.
  (#2233)
- **NBA:** `nba_referee_assignments()` returns zero rows for a league the feed holds nothing on that day (2015-16,
  2016-17, or crews not posted yet) and, with `raw=True`, the payload; it raised `AssetFetchError`. (#2116)
- **NBA:** `orb_pct` and `drb_pct` are no longer null before 2020-21; ESPN's total also counts team rebounds, which
  the old rule read as a broken split. (#757, #1786)
- **NBA:** For shots filed at `(0, 0)` through 2009-10, `add_shot_make_prob` scores dunks, layups and tip-ins from 2 ft
  and leaves the rest null. `score_shot_xpoints`' location model follows, with the zone value for the rest. (#1897)
- **NBA:** Lineups built from plays and box scores keep a player who stood on the floor without a single play, found
  by his box score minutes, and tell apart teammates the feed writes the same way, such as Thomas Robinson and Glenn
  Robinson III. (#2097)
- **NBA:** stints, lineup units, on/off and game impact give a period the length its game's clock shows. All-Star
  weekend games in 20-minute halves or 8 to 11-minute quarters no longer credit starters with unplayed minutes. (#2072)
- **NBA:** the multi-file release loaders (`load_nba_stats_hustle_*`, `_synergy`, `_matchups*`) return the
  documented column order: the hustle player `totals` files put `box_outs` after `box_out_player_rebs`. (#1675)
- **NBA:** The release check recognizes the corrected 1997 and 2004 WAR files. Both seasons still lack
  complete game coverage and remain unavailable for verified fits. (#2115)
- **NBL (Australia):** a count sent as text with a decimal (`"5.0"`) is 5, not null. `is_home` is set when a match and a
  team name different ids of the same team; it was null. (#2084)
- **NBL, WNBL and NBL1 (Australia):** `nbl_rosetta_match_pbp` is in period order on every season, keeps a play the
  source lists twice once, and gives a null player to plays no player owns. (#1890)
- **NBL, WNBL, NBL1:** `nbl_rosetta_match_pbp()` reads a period or `action_id` sent as text like a number (`"5.0"` is
  5), keeps a repeated play once when its copies differ only in that, and reads a home team sent as its id alone. An
  `action_id` that is no whole number is null, with a warning. (#2051)
- **NBL, WNBL, NBL1:** a season with a malformed organization code raises `AssetFetchError` instead of
  `TypeError`. (#2051)
- **NBL1:** `nbl_rosetta_next_matches()` gives a team's division and conference by name (`"South Men"`, not
  `{"South Men"}`). (#2051)
- **NBL1:** the new `rosetta_player_id` holds the player id of 2021 to 2024 plays, which the box score lacks, and
  `nbl_rosetta_matches` drops a cross-league exhibition instead of refusing the season. (#1890)
- **NCAA basketball:** Player boxes keep assists, starts and minutes with the correct team and leave unresolved
  opponent IDs blank. Offline checks flag incomplete basketball releases and football source discrepancies. (#2202)
- **NCAA college baseball:** `parse_college_baseball_ncaa_pbp` reads runners printed as a uniform number after a colon
  or before "scores", and a scorer's comment that repeats a run is no longer a second run. (#1956)
- **NCAA fetcher:** a proxy that was denied, banned or timed out is not used again until every other one has
  had its turn, each browser launch gets a new exit IP on session-based proxies, and a cut-off tab page is
  no longer stored. (#1749)
- **NCAA football drives:** net yards come from the page's drives tab, a drive belongs to the club that snaps it, and
  fair-caught kickoffs and recovered returns start in the right place. When the newest play of a live game is a
  kickoff, the ball is the receiving club's. (#2080)
- **NCAA football, baseball, softball:** `team_id` from `parse_*_ncaa_player_stats()` is the team's stats.ncaa.org id
  (null for an opponent outside the NCAA); it was a different number every game. New: `team`, `player_id`. (#2036)
- **NCAA:** `sportsdataverse.scrape.ncaa.pages` stores the pages of coaches who coached several sports, and records
  a team the site has no season statistics for; it refused both, and two in a row stopped the run. (#1797)
- **NCAA:** Game capture now uses the supplied sport directory and season for both
  resumed and newly stored contests, including concurrent writers. (#1820)
- **NCAA:** Keep valid captured pages when another worker reports a missing page. Allow selected empty pages
  to be retried and prevent concurrent writes from sharing temporary files for bundles, parsed games and
  ESPN crosswalks. (#1792)
- **NCAA:** the team and season page capture stores older streak lists and the pages of coaches who never coached the
  sport asked for. It took both for refusals and stopped at two in a row. (#1810)
- **NFL (CBS):** a kickoff listed after its fumble or flag is a kickoff, with its kicking club and return yards, and an
  overturned two-point try keeps only its last ruling. (#1899)
- **NFL (CBS):** games from weeks 1 to 5 of 2021 parse, two-point tries stay with their touchdown, and an interception,
  a kickoff or a snap filed under the wrong drive goes to the club that had the ball. (#1899)
- **NFL (CBS):** timeout and period rows no longer share an id or take the one after a touchdown, which made
  `split_pat_rows` raise an error. (#1899)
- **NFL (ESPN and every source):** names with a space after the initial ("T. Collins"), "5 Yard Rush" and "Pass From"
  scoring lines, full names in the league's wording, "rush over left end" runs, extra points in 2001-05, sacks for no
  gain, punt yards on a muff, and a run, pass or sack that stood under an added penalty are read. (#1899)
- **NFL (ESPN):** a gain on a fumble ends where the carrier recovered the ball or was then stopped, where it was
  touched, or where it rolled out behind him. A defender stopped "for no gain" no longer zeroes the carrier's yards.
  In 4,994 games, 2002 to 2026, about 2,970 player lines now match ESPN's box score that did not. (#1896)
- **NFL (ESPN):** a pass, pick or snap ESPN types by the fumble after it is read from its words, and only from the
  ruling that stands. A snap the center fumbles is the ball carrier's run for no yards, or his net gain when he picks
  it up. (#1896)
- **NFL (every source):** after a replay reversal the receiver and the punt distance come from the ruling that stands.
  (#1899)
- **NFL (Fox):** runners, receivers, sackers and returners are read. Fox writes "D.Swift rushed right guard for 4
  yards. Tackled by H.Phillips at CHI 34."; the text is now put in the league's wording before it is parsed. (#1899)
- **NFL (NFL.com):** in older Chargers, Raiders and Rams games, filed under LAC, LV and LAR, a spot written
  "SD 35", "OAK 35" or "STL 35" is on that club's side of the field, and those clubs' fumble recoveries count. (#1899)
- **NFL (Yahoo):** the 2026 wording is read, "A.St. Brown" keeps his whole name, and a bad snap is a run from 2021.
  (#1899)
- **NFL and CFB play-by-play:** a game with an impossible `statYardage` (-100, -999) no longer crashes on
  polars 2.0.0. The repair read a two-chunk struct column, which polars 2.0.0 panics on and 2.2 does not.
  Values do not change. (#1837)
- **NFL extra points** that a penalty wiped out no longer count as tried or made, and a club's code is no longer read as
  a receiver. (#1928)
- **NFL midfield snaps:** A 2005 snap at midfield, where ESPN leaves the spot blank, starts at the 50. It was read as
  the goal line, which put EPA off by 3 to 7 points on about 30 plays. (#2037)
- **NFL models:** parallel workers downloading one on-demand model into a shared cache no longer share a temp
  file, which left one loading a 0-byte booster and nulled `go_wp` / `fg_wp` for the first game each worker
  scored (2025 Week 1 DAL@PHI and KC@LAC). (#1642)
- **NFL names with a space** ("Jz. Rodgers", "Dam. Williams") are read whole, and a pass thrown from past the line is
  the run it ended, for every source. (#1928)
- **NFL overturned passes:** A pass that replay overturned counts as it was ruled. In 2005 to 2013, 68 catches were
  filed as incompletions, most with no receiving yards, and two incompletions as catches. (#2037)
- **NFL play-by-play:** a note with a down but no possession team, such as a turnover on downs, no longer sets the
  `epa` and `wpa` of the play before it. It is rare: five notes in 1999-2026. (#1837)
- **NFL play-by-play:** a row with no possession team (END QUARTER, END GAME) has null `posteam_score`,
  `defteam_score` and `score_differential`, as in nflverse. It carried the away team's margin. (#1837)
- **NFL play-by-play:** a row with no possession team has null `posteam_timeouts_remaining` and
  `defteam_timeouts_remaining` too. (#1837)
- **NFL play-by-play:** in `build_pbp` / `shield_nfl_pbp`, and so `nfl_model_pbp`, a play that gained nothing has
  `yards_gained` 0 (2 on a good two-point try), as in nflverse, not null. A fourth-down incompletion now ends its
  drive and series in "Turnover on downs", which the null had hidden. (#1837)
- **NFL Shield** parses `UNSPECIFIED` plays without stats as `no_play` from 2001 onward,
  including declined penalties. The 1999 and 2000 seasons retain null play types. (#1732)
- **NFL Shield** The scoring team keeps possession on penalty-only conversion attempts confirmed by
  the play feed in regular-season and postseason games from 2003 through 2025. (#1759)
- **NFL team usage:** Count third-down kneels as attempts in the team box and season rate, as ESPN does.
  Kneels earn no conversions and stay out of expected conversions and player usage. (#1681)
- **NFL tendencies reference:** `load_nfl_team_tendencies`, `load_nfl_coach_tendencies` and `load_nfl_coach_careers`
  list the twelve `ties_*` columns the rebuilt files carry. (#2197)
- **NFL** Corrected three illegal forward pass credits, a Carolina touchdown, a Raiders safety, and the value of
  a good extra point followed by a dead-ball foul. Spread-free win probability now settles on the last snap
  when a stoppage follows. (#1898)
- **NFL, 2002-2004:** a foul goes to the team its text names ("5 yard penalty on Miami."); 31% went to the other side.
  The team box's penalty count now equals ESPN's in 77% of team-games; 17% did. Its `penalty_yards` no longer go
  negative. The play's penalized team and net yards, and the situational penalties, move with them. (#1677)
- **NFL.com-to-ESPN summary:** `statYardage` is the return on an interception, as at ESPN, and keeps the loss on an
  intentional grounding. (#1837)
- **NFL:** 96 more wiped-out plays of 2005-2026 count a penalty first down and 6 no longer do. nflverse agrees on
  all 102. Use the foul's yards even when ESPN gives the wrong sign or a second foul follows the play. (#1681)
- **NFL:** `air_wpa` / `yac_wpa` now value the spot where the pass arrives, as nflfastR master does (new down and
  distance, turnover on downs, end-zone touchdowns); the old port ignored air yards. Published values change at
  the next NFL model pbp rebuild. (#1652)
- **NFL:** `build_pbp` columns match nflverse on 1999-2004 games: feed types of kicks and intercepted passes, extra
  points typed `extra_point`, 1999-2002 clock formats, midfield as `MID 50`, reworded kneels and spikes. (#1782)
- **NFL:** `enrich_nfl_pbp` values regulation tries and kickoffs as nflfastR does (the next team's first snap);
  2025 try and kickoff `wp` MAE vs nflverse falls from 0.0196 to 0.0102 and `wpa` from 0.0162 to 0.0044, overtime
  unchanged. Published values change at the next NFL model pbp rebuild. (#1675)
- **NFL:** `espn_nfl_pbp_nflverse` types every kickoff a penalty wipes out as nflverse's `kickoff` and sets
  `kickoff_attempt` 0 only on a "No Play" re-kick, as nflverse does; with `enrich=True` a touchdown row whose ESPN text
  carries its try is valued as the play it is (in overtime it was valued as a try). (#1675)
- **NFL:** `espn_nfl_pbp` marks a fumble forced when the text or ESPN's player list names who forced it ("FUMBLES
  (T.Watt)"), not only on "forced by": 10,209 plays of 2005-2026 instead of 33. (#1970)
- **NFL:** `espn_nfl_pbp` reads surnames of two or three words in ESPN's 2002-2004 text ("Antwaan Randle El (PIT)"), so
  224 runs, punt returns and kick returns get their player, and 25 recoveries name the right one. (#1969)
- **NFL:** `espn_nfl_pbp` reads the returner and the yards from ESPN's short scoring text ("Tony Pollard 100 Yd Kickoff
  Return"), so return touchdowns reach the special teams boxes. The published 2015-2022 sections held 5 of the 117
  kickoff and punt return touchdowns nflverse counts. (#1676)
- **NFL:** `fit_nfl_field_position_ep()` drops preseason plays (`season_type` 1), which the `espn_nfl_pbp` release
  holds from 2026. The bundled curve is unchanged: it was fit on earlier seasons. (#1819)
- **NFL:** `fit_nfl_field_position_ep` fits processed ESPN plays, where it raised DuplicateError. Plays without ESPN's
  drive columns (nflverse's) raise ValueError, where they gave an empty curve. (#1676)
- **NFL:** `get_2pt_probs` / `get_2pt_wp` (and `espn_nfl_pbp`'s try columns) value an overtime try with nflfastR's
  overtime model, not the regulation WP: it reproduces nflverse's try rows on the 7 overtime tries of 2025, and 6 of
  the 7 recommendations change. A game-ending touchdown has no try decision. (#1676)
- **NFL:** `get_2pt_wp`, `get_2pt_probs`, `get_go_wp`, `get_fg_wp` and `get_punt_wp` prepare nflverse play-by-play
  that carries `posteam_spread`, where they raised KeyError. (#1676)
- **NFL:** `havoc` and the defensive box's `fumbles` count only the ones the defense forced, so havoc plays rise 4.0% in
  2002-2026. College football doesn't change. (#1970)
- **NFL:** `nfl_player_props`, `nfl_player_projection` and `nfl_usage_projection` load the seasons they are asked
  for. They loaded the current season only and returned no rows for any past season. (#1676)
- **NFL:** `nfl_predict_games` takes the package schedules as they come: `load_nfl_schedule` (`home_team` /
  `away_team` / `location`) and `espn_nfl_schedule` (its abbreviations), where it raised. Relocated teams map to
  the ratings' names, so `nfl_player_props` keeps the `OAK`, `SD` and `STL` players and their opponents. (#1676)
- **NFL:** `nfl_season_standings()` and `calculate_nfl_standings()` use the six divisions of 1999 to
  2001; seeds now match the real playoff fields of those seasons. (#2138)
- **NFL:** `NFLPlayProcess(snap_clocks=)` takes float ids and skips entries it cannot use. A score that is the newest
  live play still ends at ESPN's clock. A score filed under the end-of-period row starts at its snap, and the play above
  that row ends there and not at 0:00, which corrects its EPA. (#2176)
- **NFL:** `pos_fumble_lost`, `def_fumble_lost`, `turnover_team` and the turnover box read who lost the ball from the
  play text. Turnover margins miss ESPN's box score in 156 games of 6,789 since 2002, down from 531. (#2158)
- **NFL:** `power_rush_attempt` is False, not null, on every other run, so the box's `rushing_power_rate` is the share
  of scrimmage runs on third or fourth down with under two yards to go. It was 1.0 for every team that had one. (#1770)
- **NFL:** a CBS kickoff listed with only the fumble that ended it is a kickoff again, a return that starts with the
  returner's own muff keeps its yards, and an overturned extra point keeps only its last ruling. (#1969)
- **NFL:** a failed two-point try scores nothing in `EP_end` and `EPA`. ESPN's "ATTEMPT FAILS" rows counted two points,
  and a failed try after a defensive or return touchdown took off eight points instead of six. (#1677)
- **NFL:** a fumble on a play a penalty wiped out, or on a ruling replay took back, is no longer a lost fumble, and a
  kick returner's lost fumble is charged to the returning team. (#2158)
- **NFL:** a game's first row with a penalty in its text gets an EPA; with no opening-kickoff row
  (ESPN 2006-2008) it was null. `espn_nfl_pbp`: 3 rows in 2006, 4 in 2007, 3 in 2008. (#1675)
- **NFL:** a play a penalty wiped out ("No Play") is no longer a carry, attempt, sack or play in the boxes. ESPN types
  12% of the ones that were run "Penalty" in 2021-2024 (99% in 2005-2013). The penalty and its EPA still count; a try or
  kickoff is run again, so its EPA is 0. nflfastR keeps these runs and passes in `pass` and `rush`. (#1677)
- **NFL:** a run or catch whose touchdown alone was "NULLIFIED by Penalty" counts again, up to the foul. (#1677)
- **NFL:** a two-point try replay reversed from "SUCCEEDS" to "FAILS" reads the last ruling (six plays, 2019-2023), and
  a good kick whose text mentions a "conversion attempt" scores one point (400554196713). (#1684)
- **NFL:** Both teams finish at 50% win probability when the completed ESPN header confirms a tie.
  This corrects the final play of 18 games from 2002 through 2026. (#1688)
- **NFL:** compute WPA from the next live play's win probability, including after scores and across timeouts.
  Keep the model end when a kickoff follows an omitted score or inconsistent board. Resolve completed
  games from the final score on the last live play, even when a summary or timeout follows. (#1684)
- **NFL:** ESPN's short text for a return touchdown no longer names the returner as the kicker or punter, and its punt
  gets a length (64 of 68 match nflverse). (#1676)
- **NFL:** Four 2012 drive openers start at the offense's 20. The overturned 2013 Schaub completion to
  Andre Johnson counts for 21 yards even though ESPN cuts the replay ruling short. (#2165)
- **NFL:** hold early points until their scoring play when the scores reconcile with the final.
  Restore misfiled scores to their drives and value four untyped two-point conversions as tries.
  Three incomplete passes at missing snap spots no longer count as touchdowns. (#1684)
- **NFL:** in early ESPN boxes, credit passing touchdowns across split lateral rows
  and exclude return touchdowns from the rushing touchdown count. (#1684)
- **NFL:** On a return touchdown with an unchanged kickoff margin, express the modeled end probability for the
  team that lost the ball. This corrects two fumble returns in 2005 and 2019. (#1686)
- **NFL:** overtime `wp` / `vegas_wp` (`enrich_nfl_pbp`, `calculate_win_probability`) and `air_wpa` / `yac_wpa`
  use a port of nflfastR's rule-aware overtime model (#644); `enrich_nfl_pbp` matches live nflverse to 1e-6 (2025
  overtime `wp` MAE was 0.1065). Published values change at the next NFL model pbp rebuild. (#1671)
- **NFL:** overtime fourth downs value each branch with nflfastR's overtime model, not the regulation boosters, and
  match nflverse's next-snap WP (2019-2025); regulation rows are unchanged. An overtime row needs its possession
  number (`ot_possession`, else `game_id` + `drive`): without one it is NaN and warns. (#1675)
- **NFL:** passing-box `xComp` / `xCompPct` / `CPOE` are null when a feed scores only completions, as ESPN's does.
  Before, only passers with no incompletion had a value (33 rows in 2025), and sack-only passers had 0.
  Published `espn_nfl_adv_passing` rows change when that release is next rebuilt. (#1677)
- **NFL:** punt and kick returns get a returner when the text has no gain (452 punts, 2002-2004), ends at midfield (239
  returns, 2005-2026) or is written out in full (143 returns, 2009-2013). (#1969)
- **NFL:** Scoring plays from 2014 on use the snap clock from ESPN's play text or the optional
  `NFLPlayProcess(snap_clocks={play_id: (qtr, "MM:SS")})` feed. The raw display clock stays available. (#2165)
- **NFL:** the 2005-2008 play texts' code for Jacksonville, "JAC", is read as JAX, so its penalties and fumble
  recoveries go to the right team. Over its 58 games, the team box's penalties and yards match ESPN's for 107 of 116
  teams; 30 did. Series numbers and results, first downs by penalty, turnovers and rushing yards move too. (#1677)
- **NFL:** the native play-by-play names nflverse's team on `END QUARTER` rows: the next quarter's in the first and
  third, and none at halftime or the end of regulation, where half the rows kept the last team to have the ball. There
  `home_wp_post` and `away_wp_post` are null, and the end of regulation no longer adds EPA before overtime. (#2151)
- **NFL:** the team box's `penalties` / `penalty_yards`, and situational penalties, count every foul a play enforced for
  its own team, not only its first. Of 1,467 team-games affected in 2005-2026, 82% now match ESPN's count and yards; 1%
  did. A foul a replay reversal wiped out is left out of them and gives no first down. (#1677)
- **NFL:** the usage loaders' coverage notes match the releases (2005-07 are published; blocks start in
  2005), and `load_nfl_usage_players` / `load_nfl_usage_position_groups` document `rush_epa`,
  `target_epa`, `epa_per_rush` and `epa_per_target`. (#1675)
- **NFL:** three games ESPN filed twice (300103016, 301024024, 400554385) count each play once. Their totals were up to
  double ESPN's. The dropped plays are listed in `sportsdataverse/nfl/data/refiled_plays.json`; a listed play that is
  missing from the game raises a `ValueError`. (#1677)
- **NFL:** Type both pandas and Polars returns for 33 advanced and reference loaders. (#1850)
- **NFL:** use the touchdown scorer for the kick or two-point decision when a fumble
  recovery or kickoff label disagrees with the scoreboard. (#1699)
- **NFL:** win probability skips a try or kickoff a penalty wiped out, just as it skips a timeout.
  WPA on the next successful try falls from about 0.13 in magnitude to about 0.01. (#1684)
- **NHL (ESPN):** `espn_nhl_pbp` reads 2009-10 to 2015-16, where nearly every game failed on an integer overflow, and
  the goals and penalties of 2002-03 and 2003-04; `sequenceNumber` is Int64. (#1889)
- **NHL and PWHL:** team ratings settle from a season's first game on. For the first 5 to 9 game days (16 in 2020-21)
  `adjust_rate_opponent()` swapped between two answers and kept one of them. Later days are unchanged. (#2137)
- **NHL depth charts:** The loader documentation now covers the published daily snapshots starting December 16, 2026.
  The offline test checks all 32 teams across three dates. (#1682)
- **NHL tutorial:** the skater leaders call filters to one regular season, which the NHL stats API now requires. (#1745)
- **NHL, PWHL:** `nhl_predict_games()` and `pwhl_predict_games()` give a null `home_win_prob`, not NaN, when
  a team has no rating yet. (#1929)
- **NHL, PWHL:** `nhl_unit_ratings`, `nhl_line_games` and `nhl_shot_shift_context` place a skater the rosters leave out
  by who they played with, and warn. Read as a forward, a defender lost their team-mates' line time too. (#2077)
- **NHL, PWHL:** PWHL team ratings leave out games nobody has played yet (they counted as 0 to 0), `nhl_player_props`
  reads each game against its own season's ratings, `nhl_player_projection` names the club of the last game played, and
  the other team's shot ends a flurry in `nhl_shot_value` also when it has no xG. (#2153)
- **NHL, PWHL:** the ridge penalty of `nhl_skater_rapm`, `nhl_skater_war` and `nhl_unit_ratings` is now chosen from
  a grid up to 80000, not 5000. At 5-on-5 cross-validation picks 40000 in both leagues, and the ratings then predict the
  next season far better: they are closer to zero. Pass `lam=` to `nhl_skater_rapm` for the old fit. (#1929)
- **NHL:** `after_shift_*` in `nhl_skater_games` no longer counts the next period's first shots for a shift that ended
  with its period when no faceoff was logged at that second. (#2153)
- **NHL:** `build_stints()` warns with the teams it cannot match to an abbreviation; their shifts were dropped without
  a word. The `nhl_xg` and `nhl_player_props` docs now say how penalty shots and seasons work. (#1951)
- **NHL:** `build_stints` no longer reads goalies and strength off the NHL play-by-play's line-change rows, which carry
  a `game_id` since the December 2026 rebuild and put extra-attacker time under `5v5`. RAPM, unit ratings,
  special-teams value and WAR computed on the rebuilt files change; PWHL output does not. (#1900)
- **NHL:** `fit_shot_xg` runs its solver to the optimum, so `nhl_expected_assists` gives the same numbers on every
  processor. It used to stop early, and a single shot's value could differ from one machine to the next. (#2163)
- **NHL:** `nhl_chain_steps()` gives a shot blocked by a teammate to the shooting team, as the NHL and the
  release files published from 2026-12-24 on do. Pass `teammate_blocks="legacy"` for an older copy, which
  credits it to the other team. (#1888, #1904)
- **NHL:** `nhl_edge_season` and `nhl_edge_season_rows` no longer return a playoff row for a team that missed the
  playoffs. NHL EDGE answers Utah's 2024-25 playoffs with its regular season instead of a 404. (#2023)
- **NHL:** `nhl_goalie_games` leaves a goal without an `xg` out of `goals_saved_above_expected`. Such a goal counted as
  a full goal below expected. `goals` still counts it, and `nhl_goalie_gsax` already left it out. (#2113)
- **NHL:** `nhl_goalie_gsax` charges a shot to the goalie the league names on it when the shift chart has nobody in
  that net, or somebody else. Those shots were dropped, or charged to the wrong goalie. (#1911)
- **NHL:** `nhl_player_projection` no longer gives NaN when a position group had none of a stat in a season it reads.
  (#2153)
- **NHL:** `nhl_records_skater_career_stats` reads `/skater-career-scoring-regular-season` (the old route 404s). Docs
  fix: the EDGE shot-location and save-percentage top-10 boards document the path values nhl.com/nhl-edge sends
  (`all`/`forwards`/`defense`, `sog`/`goals`/`shooting-pctg`, `all`/`high`/`mid`/`long`; `games`/`pctg`). (#1676)
- **NHL:** `nhl_shot_quality` leaves a shot without a location unscored. In 2009-10 most of those were goals, so the
  missing location gave the result away: they scored up to 0.98. It affects 109 shots, 2010 to 2019. (#2113)
- **NHL:** `nhl_skater_rapm` picks its ridge lambda by CV over whole games (stints when there is only one game) with
  fixed folds, not row-level random folds that split a game; ratings change (2024: lambda 100 -> 1000). (#1653)
- **NHL:** `nhl_skater_rapm`, `nhl_skater_war`, `nhl_special_teams_value` and `nhl_unit_ratings` count Montreal's
  shifts in 2009-10. 82 of its games name the team "Canadiens Montreal", and those shifts were left out. (#2073)
- **NHL:** `nhl_skater_war` subtracts a replacement level refitted at that penalty: 0.038 expected goals per 60 on
  offence and 0.018 on defence, not 0.058 and 0.072. League totals of WAR fall by about half. The special-teams
  league rate goes from 4.99 to 4.98. (#1929)
- **NHL:** `nhl_zone_transitions()` no longer reads a period's first events against the zone a team ended the last one
  in, which made exits of opening faceoffs. The entry and exit values are fitted again. (#2137)
- **NHL:** `weighted_ridge` solves a sparse design exactly (`spsolve`) instead of stopping cg at `rtol=1e-5`, so
  skater RAPM values move slightly; a singular sparse system now raises `LinAlgError`, as the dense path does. (#1654)
- **NHL:** the api-web parsers return `home_team_score` / `away_team_score` as Int64 (nullable in pandas) when some
  games are unplayed; one unplayed game turned the whole column into floats. (#1769)
- **NRL:** `nrl_match_timeline` returns a made field goal that NRL.com lists twice as one row. Before 2013, when
  the site has no event times, `game_seconds` is null, not 0, between kick-off and full time. (#1923)
- **On-court lineups drop the player who went off.** When a substitution spells a name differently from the box score,
  `players_on_court_from_pbp()` and `players_on_court_from_quarter_boxscores()` now match initials, suffixes and older
  names, or read the player from the next plays, instead of keeping the outgoing player on the floor. (#1847)
- **P. League+:** `pleague_pbp()` reads the fouls that began in 2026-27 (flagrant, disruptive, category 1 and 2
  technical). It refused every game with one of them. (#2098)
- **P. LEAGUE+:** `pleague_standings`, `pleague_stat_player`, `pleague_player` and `pleague_player_seasons` read the
  site's late-2026 bilingual layouts (they raised "layout drift"), with the same columns and dtypes as before. For the
  two players captured in both layouts, every completed season matches the old player page's values. (#1676)
- **P. League+:** three shot types and a coach's disqualifying foul (one play in 2025-26) no longer end up in
  `player_zh`; they are in `action` and `action_zh`. (#2098)
- **Paper Index:** `paper_index_games` takes a college game's winner from its final score (`FINAL_SCORE_COLUMNS`),
  not the last play's, which can stop short of it. (#1957)
- **Parsers:** Preserve pandas and Polars return types and distinguish bad provider data from reader failures. (#1855)
- **PLL:** `pll_play_by_play` no longer returns rows the league's log repeats: every 2021 goal and one 2024 game's
  faceoffs. 2021 two-point goals are labeled `2_PT`, not `1_PT`. (#1891)
- **ProA**: `proa_roster` and `proa_team_players` read the club pages that have an empty roster line, or season totals
  that do not link the player, whose `player_id` is then null. (#2177)
- **ProA:** an old game without a final whistle counts as finished when its last period has ended and the score is not
  tied. A game is refused when more than 1 in 20 of its shots and free throws, without that copy, come twice. (#2162)
- **ProA:** many games that were refused are read now. In 2015-16 the site sends the last plays a second time after the
  final whistle; the copy is left out. Plays of no team, such as some turnovers, have a null `side` and `team_id`.
  Updates of another live game no longer break a game's history when they carry its id as a number. (#2162)
- **Providers** Preserve missing On3 values and reject malformed records in sports and odds feeds.
  Live Fox plays now advance the down and distance when the offense keeps the ball. (#1898)
- **PWHL, AHL, OHL, WHL, QMJHL and the other HockeyTech leagues:** `clock` was a minute low on a whole minute (3:00
  played read 16:00, now 17:00) and -1:00 at a period's end, and `sec_from_start` restarted at the third overtime and
  on overtime goals. Overtime goals now have the players on the ice too. (#1929)
- **PWHL:** `fit_pwhl_coord_xg` is clearly better with skaters counted from the penalties: on 2025-26, unseen, AUC goes
  from 0.717 to 0.746. (#1929)
- **PWHL:** `pwhl_player_props()` takes the caller's own `load_skater_boxscores` and `team_ratings`; passing either
  raised a `TypeError`. (#1951)
- **PWHL:** `pwhl_predict_games()` and `pwhl_game_total()` expect the league's three-season average of 4.84 goals a
  game, not 5.20. `home_win_prob` stays. The ratings of `pwhl_team_ratings()` shift level, not order. (#2183)
- **PWHL:** `pwhl_team_game_xg_rates` picks its even-strength shots by the skaters on the ice, so the team rates,
  ratings and game predictions built on them move: 80% of shots are kept, not 73%, and those with an extra attacker on
  no longer are. (#1929)
- **PWHL:** team ratings, predictions and props call Montréal by one name. The league's 2023-24 schedule leaves out the
  accent, so that season's team looked like another one beside later seasons. (#2183)
- **PWHL:** the impact functions credit a blocked shot to the team that took it and label autumn games with the
  season they open. Attempts, zone starts and season groups had both wrong. (#1911)
- **PWHL:** the impact functions no longer give ice time to shifts the league never closed, unless the play-by-play
  proves the player was out there: the group that opens a period, a shift the player acted in, and the group on the
  ice for an overtime winner. (#1911)
- **PWHL:** the league expected-goals rates and the replacement level are fitted on 2024-25 and 2025-26, no longer
  rough guesses, so special-teams value and WAR change. (#1929)
- **PWHL:** the shot, game, line, special-teams, RAPM and WAR tables and `pwhl_shot_xg` now count skaters from the
  penalties, not from the league's shift chart, which misses some and has the next line on when a goal goes in. 223 of
  the league's 225 power-play goals of two seasons are now on a power play; 55 were. (#1929)
- **Quality checks:** Run WBB export and NHL scoring regressions before merge. (#1937)
- **Quality** Exercise the captured CFB muff and NCAA lineup exclusions. Report missed test selectors,
  skip-only mutation runs and scheduled validation findings. (#1898)
- **RealGM:** `realgm_individual_games` and `realgm_draft_prospects` are verified against live pages captured 2026-12-15
  (100 and 97 rows) and now document their columns; `realgm_individual_games` covers the current season's best games,
  not the all-time list its docstring claimed. (#1676)
- **Release tools:** `gh_cli_release_tags()` lists every release; it returned only the newest 30. (#1677)
- **Release uploads:** a used-up GitHub request limit or a server error no longer reads as "release not found", which
  made uploads give up at once and the Lahman, Retrosheet, World Cup and Transfermarkt builders try to create a release
  that exists. Only GitHub's own 404 now means the release is missing. (#2032)
- **Savant leaderboard seasons:** `year` and `type` on `mlb_statcast_leaderboard_*` now reach every board; 15 boards
  answered the current season for any `year`, and `swing_take`, `home_runs` and `year_to_year` ignored `type`. (#1677)
- **SHL and Basketligaen:** `parse_shl_schedule` and `parse_sportality_schedule`, called on their own, give a null score
  for a game not played yet; they gave the text `N/A`. The wrapper functions already returned null. (#1879)
- **Sleeper:** a value served as text in one record and a number in another, or two keys with the same
  snake_case name, no longer makes `sleeper_*` functions raise. (#1948)
- **Sleeper:** text in `sleeper_players` is trimmed, so `gsis_id` joins (866 ids had a leading space), and blanks are
  null. Two thirds of players have no `gsis_id` there: join through `load_nfl_ff_playerids()`. (#1822)
- **Slovenia (KZS):** `kzs_team_box_score()` gives `plus_minus` as a float in every game. It was an integer unless the
  game had a fraction, so two games could not be stacked. (#2098)
- **Soccer `commentary` docs:** the summary tables no longer say that `athlete_id` is always null. (#1923)
- **Soccer `commentary`:** `team_name` and `athlete_name` follow the row's text. They named the fouler on a free kick
  won, often the wrong side on a corner, and were empty or mostly empty before 2012. On an own goal the team is the
  side that gains it. (#1891)
- **Soccer `commentary`:** new columns `event_slug`, `team_id`, `athlete2_id` and `athlete2_name`. `athlete_id`, always
  null before, is filled when ESPN's play or lineups settle who the player is. (#1891)
- **Soccer `key_events` and `lineups`:** `key_events` gains `athlete2_id` and `athlete2_name` (the assist, or the player
  going off). `lineups` gains 15 player box score columns. (#1891)
- **Soccer and cricket:** `espn_cricket_scoreboard` and `espn_soccer_scoreboard` return no rows, not one empty row, when
  ESPN sends a blank event out of season. (#1822)
- **Soccer:** `football_data_league_season()` and the other Football-Data.co.uk readers no longer leave a byte-order
  mark on the first column name, so it is `div` (or `country`) in every season. (#1801)
- **Spain (FEB):** `feb_overview()` leaves a missing quarter score empty (`"16-"`) instead of writing "None". (#2051)
- **Spain (FEB):** `feb_results` and `feb_standings` read the seasons whose table prints league points, such as
  Primera FEB 2019-20; `feb_standings` gains `league_points`. (#1890)
- **Statcast:** the percentile rankings, `avg_hr_distance` and `bolts` stay whole numbers when a cell is
  blank; they came out as decimals. (#1948)
- **stats.ncaa.org team stats:** overtime rows keep their stat, with `period` `1stOT`, `2ndOT` and so on; the parsers
  for men's and women's basketball and football had named the stat itself `1stOT`. Published files change when next
  rebuilt. (#2093)
- **TBF:** `tbf_leaders_minutes()` returns `value` in minutes (111.97 for `01:51:58`); it was null on every row.
  (#1985)
- **The Odds API docs:** `scores`, `event_markets` and `participants` were listed as free. Each call costs 1 credit, and
  scores cost 2 with `days_from` (#1788)
- **Tooling:** Verify root exports in a fresh interpreter so imported provider submodules
  cannot change the result. Check the generated mypy inventory before merge. (#1826)
- **Typing:** Check ESPN baseball predictor rows and catch files missing from both type inventories. (#2063)
- **Typing:** ESPN daily snapshots now expose pandas and Polars return types. Type checkers recognize
  the parser functions exported by seven more basketball leagues and the Windows raw checkout path. (#2115)
- **UEFA:** `uefa_matches`, `uefa_teams` and `uefa_players` work without `limit` and `offset`, which UEFA answers with a
  404: they default to the first 500 rows, and warn when there may be more. (#1822)
- **Unrivaled:** the parsed `unrivaled_standings()` raises `NoDataError` for a season that the site does not show. The
  site sends its one table for any `season`, so a request for 2025 gave the table of 2026. (#2096)
- **Validation** Historical NFL diagnostics now separate initial spacing and review placeholders, and distinguish
  extra-point distances from nullified kickoffs. The original validation rules still apply. (#1898)
- **Validation:** `numeric_parity` reports a column whose oracle correlation is undefined (constant or
  all-null) as a WARN finding; `nan < floor` is False, so such a column passed unchecked. (#1675)
- **Validation:** `validate_game(source="ncaa")` checks six EP / WP rules on an `add_ep_wp` frame (EP and WP
  ranges, the touchdown end, home WP continuity); the other seven stay not applicable, each with its reason. (#1659)
- **Validation:** Check NCAA win probability and WPA and explain unavailable ESPN checks. (#1733)
- **Validation:** Flag missing, duplicate, malformed and stale weekly box receipts before review.
  Older aggregate reports remain readable. (#2213)
- **Validation:** Flag uncertain basketball scores and roster matches, verify football audit samples by season
  and check weekly box rates against their counts and all 19 detail tables. (#2223)
- **Validation:** Keep shot-game checks separate by capture and require weekly job provenance. (#2071)
- **Validation:** Report disputed NCAA game links and missing feeds, flag ambiguous NBA and WNBA tracking data,
  and reject incomplete hockey, baseball and softball evidence before reconciling boxes. (#2226)
- **Validation:** the MLB box score check counts a caught stealing when the runner is safe only because of an
  error, as the official box does. (#1887)
- **Validation:** Trace disputed football plays and NBA scoring credits, flag changes in NFL release inputs,
  and identify missing college basketball team schedules without clearing unmatched games. (#2228)
- **Validation:** Verify weekly box reports against their detail files and reconcile unique NCAA baseball suffixes.
  Offline checks flag missing CFB drives and distinguish empty tracking responses from partial ones. (#2204)
- **Validation:** Verify weekly files against published sizes and digests, flag conflicting basketball finals,
  and report NFL package drift and collapsed passer effects. (#2206)
- **VTB box score:** `vtb_infobasket_box_score()` gives one row for a player the feed lists under two shirt numbers,
  with number and position null. A game whose two entries differ in anything else, or sit under both clubs, is
  refused as a whole, play-by-play included. (#2041)
- **VTB League:** `season_name` and `season_abbrev` are the English text; the site now sends them in two languages.
  (#2084)
- **VTB League:** a player listed twice with the id once as text is one player; an id of `"0"` is nobody; a game log
  finds the player's team when its number is sent as text, and never by a number that can't be read. (#2084)
- **VTB play-by-play:** `vtb_infobasket_pbp()` leaves `play_second` null for a play the feed puts after the end of its
  period. Clock stops and corrections there keep the feed's time. (#2041)
- **VTB United League:** `vtb_infobasket_pbp()` and `vtb_infobasket_game_staff()` keep the player and the team when a
  list sits where an id belongs elsewhere in the game; ids may come as numbers or as text (`"12"`, `"12.0"`). (#2051)
- **VTB United League:** `vtb_infobasket_pbp` leaves out plays the scorer canceled, so points added up from plays match
  the final score, and gives coach and bench fouls their team. The docs now link the league's terms of use. (#2014)
- **VTB United League:** `vtb_infobasket_team_stats()`, `_team_stats_players()` and `_team_stats_coaches()` read seasons
  with more than 16 clubs (2012 to 2014), which the site splits over two pages. They refused such a season before.
  (#2096)
- **VTB, NBL, LBA, KZS, FIBA, HockeyAllsvenskan and Liiga readers:** one odd value in a feed no longer empties the
  whole table without a word. A list or object where a plain value belongs is null and every row stays; a body that
  still can't be read gives an empty table. Both come with a warning that names the game. (#2051)
- **WNBA / NBA:** `exp_total` uses the season's own average pace as of the ratings, not a fixed 95 (WNBA) or 99.5 (NBA).
  On later games WNBA totals were 20-25 points low and are now within 2 (2021-2026); NBA 2026 goes from 8.8 high to 2.4.
  `avg_pace` sets it by hand in `predict_total` and `expected_possessions`. (#1677)
- **WNBA / NBA:** player lines use that average, and `pace_proj` moves with it. Mean points in 2026, players projected
  for 10+ minutes who played: WNBA 7.7 to 10.3 (actual 10.7), NBA 13.3 to 12.6 (actual 12.6). (#1677)
- **WNBA and NBA draft picks carry team, position and college names again.** ESPN moved them to lists beside the picks.
  A payload for another draft year now raises `ValueError` instead of being stored under the season asked for. (#1847)
- **WNBA lineups:** `quarter_box` lineups read the corrected period box scores from 2006 on, where every listed player
  is on court, and take nobody from an answer to the old windows. `window_is_corrected()` tells the two apart. Published
  lineups were not affected. (#1944)
- **WNBA lineups:** from 2006 on, a game with no usable rotation starts each period with the five in the raw store's
  period-start box score (`boxscoretraditionalv3_period`), when it has one, instead of inferring them. (#2074)
- **WNBA lineups:** period box scores ask stats.wnba.com on its 12-minute quarter clock, from 2006 on. The old windows
  returned an earlier lineup from the second quarter on and nothing for the first. Published lineups were not affected.
  `period_start_range()` and live `quarter_box` lineups use the new windows. (#1857)
- **WNBA player ids:** Chelsea Hopkins (three 2013 games) and Val Berezhynska (one 2008 play) no longer hold two lineup
  spots; their plays carried another id than the box score. (#2074)
- **WNBA:** `enhanced_pbp_from_payload()` gives Penny Moore's 1997 and 1998 plays her box score id (100374). The feed
  calls her 100069 there, so the on-court lineups counted her twice. (#1868)
- **WNBA:** `nba_shot_zones` and `nba_play_context` with `league_id="10"`, and `wnba_play_context`, count corner
  threes inside the NBA's 22 ft line, about one a game; they were above the break. An unknown `league_id` passed to
  `nba_shot_zones` raises. (#1769)
- **WNBA:** `shot_events` and `metric_curves.shot_attempts` read the WNBA shot files, which have no `season_type_id`;
  the season type comes from the `game_id`. (#1877)
- **WNBA:** `wnba_official_seasons` gives an official ESPN lists under two or three ids one row a season, under
  the lowest of them, instead of splitting the games between them. (#2046)
- **WNBA:** clear-path free throws (`Free_Throw_Clear_Path_1_of_2`) count in the rebuilt running score, so 57 more
  games from 2013 to 2018 add up to the final once their files are rebuilt. (#1925)
- **WNBA:** five games whose quarters open on a 12:00 row count as 10-minute quarters. The stints and game impact read
  four of them as two halves, and the game flow started them before 0:00. (#2072)
- **XFL:** `xfl_pbp()` puts overtime attempts after regulation with the right team, spot and score; two 2023 games
  opened with their final score. Adds `overtime_attempt`, and drops ESPN's "End of Half" note rows. (#2120)
- **XFL:** touchdowns, field goals and the last play before halftime earn their own points in `epa`; touchdown
  passes averaged -5.5. Adds `td_team`, `field_goal_result` and `sp`. (#2120)
- **Yahoo tennis:** the five functions document their arguments, what each answers and which seasons have draws.
  `league_id` must be lower case (`atp`, `wta`), and `yahoo_tennis_tournaments` without one leaves out events that the
  two leagues' own lists hold. (#1881)
- **Yahoo:** corrected column descriptions that did not match the responses, among them the season phase values, team
  timeouts, the drive list and the partner links. (#2104)
- **Yahoo:** the returns tables of 77 Yahoo functions list the columns the live API sends, each with a
  description. (#1879)
- **Yahoo:** the returns tables of ten functions (box score, scoreboard game, league odds, team roster, injuries,
  transactions, game ids, college passing, team punting) are read from real responses of 2026-12-26, and their
  documented example calls now carry the arguments Yahoo needs. (#2104)

### Security

- **Docs** Update semver and css-what for the documentation build. (#1707)

### Data

- **College basketball:** `ncaa_mbb_rapm` and `ncaa_wbb_rapm` are refitted for 2011 to 2027 with `link_floor_names`:
  2011 to 2018 count 13% to 21% more possessions, and more players get a rating. The `metric_curves` of 2019 to 2025
  now use the corrected shot files. (#2170)
- **College football:** `load_cfb_adv_player_usage` and `load_cfb_adv_position_group_usage` add air yards, `adot` and
  red-zone shares, and `load_cfb_adv_team_usage` adds `touches`, `rz_touches` and `so_touches`, every season. (#2230)
- **College football:** the play-by-play files and the tables built from them were rebuilt for 2004 to 2026 on
  December 28, 2026, and the cfbfastR plays of `load_cfb_pbp_r()` for 2014 to 2025 on December 29. Download saved
  files again: `yds_penalty` is signed, `id_play` is exact, and EPA in the cfbfastR plays is scored again. (#2231)
- **mbb, wbb:** the college play-by-play files (men's 2006 to 2027, women's 2010 to 2027, 2009 without last season)
  carry the prior-blended pregame number, and `home_win_prob` scored from it. Download again any file from before
  December 29, 2026; only the win probability columns changed. (#2215)
- **MLB:** `load_mlb_pitches` has a new last column, `is_placeholder`, in all 39 seasons from December 24, 2026. It
  marks pitches that look made up in MLB's own feed: 142,311 pitches in 1,353 games, all 1988-1999. Leave them out of
  pitch counts. No other value changed. (#1887, #1933)
- **MLB:** `load_mlb_pitches` has three new columns for ball-strike (ABS) challenges: `abs_challenge_team_id`,
  `abs_challenge_player_id` and `abs_challenge_overturned`. 2026 has 10,749 challenges, 5,804 of them overturned;
  earlier seasons have none. They sit before `is_placeholder`, and no other value changed. (#1945)
- **MLB:** `load_mlb_wpa()` now returns the postseason too, 480 games from 2015 to 2026, so `mlb_game_story()` picks
  their turning point by win probability. Regular-season values are unchanged. Join `load_mlb_pbp()`'s `game_type` to
  tell them apart. (#2142)
- **MLB:** the new `mlb_retrosheet` release holds Retrosheet's plays, box scores, game logs and reference tables as
  parquet, 1871 to 2026; `load_mlb_retrosheet_plays()` and the box score loaders read a season from it when it is
  there, and from retrosheet.org otherwise. (#1908)
- **NFL:** `load_nfl_espn_pbp` returns `air_yards_source`, and four of its columns that were decimals are whole numbers;
  `load_nfl_adv_player_usage` and `load_nfl_adv_position_group_usage` have air yards and `adot` since 2006. (#2172)
- **Venues:** `load_espn_venues()`'s `indoor` was wrong for 63 venues and is corrected in the `venues` release: 56 are
  now indoors (SoFi Stadium, the Fargodome) and 7 outdoors (Giants Stadium). A retractable roof counts, open or closed.
  (#1884)
- **WNBA:** `load_wnba_rosters` accepts 2002-2023. Those rosters come from ESPN's box scores (`roster_source`
  says so): a traded player has a row per team, and age, experience and status are null. (#1832)
