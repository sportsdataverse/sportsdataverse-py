---
title: Men's college basketball — additional Python functions
sidebar_label: Additional functions
description: "Men's college basketball — additional Python functions — additional functions in sdv-py, the SportsDataverse Python package."
sidebar_position: 50
---
# Men's college basketball — additional Python functions

Hand-written wrappers, loaders, and helpers in `sportsdataverse.mbb` that are not
generated API-endpoint wrappers (those have their own reference pages).

## Highlights

| Function | Summary |
|---|---|
| [espn_mbb_game_rosters](additional/highlights.md#espn_mbb_game_rosters) | espn_mbb_game_rosters() - Pull the game by id. |
| [espn_mbb_pbp](additional/highlights.md#espn_mbb_pbp) | espn_mbb_pbp() - Pull one game's play-by-play from ESPN's `mens-college-basketball/summary` endpoint. |
| [espn_mbb_player_stats](additional/highlights.md#espn_mbb_player_stats) | Pull a men's-college-basketball athlete's ESPN **season** stat line. |
| [espn_mbb_schedule](additional/highlights.md#espn_mbb_schedule) | espn_mbb_schedule - look up the men's college basketball scheduler for a given season |
| [espn_mbb_teams](additional/highlights.md#espn_mbb_teams) | espn_mbb_teams - look up the men's college basketball teams |
| [most_recent_mbb_season](additional/highlights.md#most_recent_mbb_season) | Return the most recent men's college basketball season year. |
| [ncaa_mbb_play_by_play](additional/highlights-2.md#ncaa_mbb_play_by_play) | Scrape many MBB games' play-by-play (bigballR `get_play_by_play`). |
| [ncaa_mbb_team_roster](additional/highlights-2.md#ncaa_mbb_team_roster) | Scrape a men's team roster from stats.ncaa.org. |
| [ncaa_mbb_team_schedule](additional/highlights-2.md#ncaa_mbb_team_schedule) | Scrape a men's team's season schedule from stats.ncaa.org. |

## ESPN

| Function | Summary |
|---|---|
| [espn_mbb_calendar](additional/espn.md#espn_mbb_calendar) | espn_mbb_calendar - look up the men's college basketball calendar for a given season |
| [espn_mbb_game_all](additional/espn.md#espn_mbb_game_all) | espn_mbb_game_all() - Pull one game's plays, team box and player box from one ESPN request. |
| [espn_mbb_player_box](additional/espn.md#espn_mbb_player_box) | espn_mbb_player_box() - Pull one game's player box score from ESPN's `mens-college-basketball/summary` endpoint. |
| [espn_mbb_team_box](additional/espn.md#espn_mbb_team_box) | espn_mbb_team_box() - Pull one game's team box score from ESPN's `mens-college-basketball/summary` endpoint. |
| [scoreboard_event_parsing](additional/espn.md#scoreboard_event_parsing) | Flatten one ESPN scoreboard event for the schedule frame, in place. |

## stats.ncaa.org

| Function | Summary |
|---|---|
| [BadLineupClump](additional/stats-ncaa-org.md#BadLineupClump) | A run of consecutive bad :class:`~sportsdataverse.mbb.mbb_ncaa_models |
| [FieldAverage](additional/stats-ncaa-org.md#FieldAverage) | League average + estimated HCA for one stat field (`ts:620-625`). |
| [GameBreakEvent](additional/stats-ncaa-org.md#GameBreakEvent) | A break in play (timeout, end of period, etc.) short of the end of |
| [GameEndEvent](additional/stats-ncaa-org.md#GameEndEvent) | The end of the game (`Model.GameEndEvent`). |
| [IterationResult](additional/stats-ncaa-org.md#IterationResult) | Return of `run_iterative_adjustment_with_hca` (`ts:314-317`). |
| [LineupBuildingState](additional/stats-ncaa-org.md#LineupBuildingState) | State for building raw lineup data across a fold over play-by-play |
| [NcaaFetchConfig](additional/stats-ncaa-org.md#NcaaFetchConfig) | Runtime configuration for the stats.ncaa.org fetch layer. |
| [NcaaFetcher](additional/stats-ncaa-org.md#NcaaFetcher) | Cache-first stats.ncaa.org fetcher, proxy-bound per the binding directive. |
| [OtherOpponentEvent](additional/stats-ncaa-org.md#OtherOpponentEvent) | A non-sub event belonging to the opponent (`Model.OtherOpponentEvent`). |
| [OtherTeamEvent](additional/stats-ncaa-org.md#OtherTeamEvent) | A non-sub event belonging to the team under analysis |
| [ParseError](additional/stats-ncaa-org.md#ParseError) | A parse-time error (`ParseError`). |
| [PbpBuilders](additional/stats-ncaa-org.md#PbpBuilders) | One version-era's HTML finder functions (``PlayByPlayParser |
| [PeekableIterator](additional/stats-ncaa-org.md#PeekableIterator) | A stateful iterator with one element of look-ahead, the Python |
| [PossessionSplits](additional/stats-ncaa-org.md#PossessionSplits) | Home/away/neutral possession totals for one team (`ts:143-152`). |
| [ScheduleBuilders](additional/stats-ncaa-org.md#ScheduleBuilders) | One version-era's HTML finder functions (``TeamScheduleParser |
| [ShotEventBuilders](additional/stats-ncaa-org.md#ShotEventBuilders) | The HTML finder-function table (`ShotEventParser.base_builders`). v1-only -- SVG shot maps did not exist in the v0 page |
| [ShotMapDimensions](additional/stats-ncaa-org.md#ShotMapDimensions) | SVG shot-map pixel<->feet conversion constants, taken from the |
| [StrengthAdjustedResult](additional/stats-ncaa-org.md#StrengthAdjustedResult) | The compute output of `build_strength_adjusted_stats`. |
| [SubInEvent](additional/stats-ncaa-org.md#SubInEvent) | A player subs into the game (`Model.SubInEvent`). |
| [SubOutEvent](additional/stats-ncaa-org.md#SubOutEvent) | A player subs out of the game (`Model.SubOutEvent`). |
| [TeamStrengthAdjusted](additional/stats-ncaa-org.md#TeamStrengthAdjusted) | One team's raw / adjusted / HCA-adjusted rates (`ts:642-648`). |
| [ValidationError](additional/stats-ncaa-org.md#ValidationError) | The 3 ways a lineup can be declared invalid, in Scala declaration |
| [add_missing_players](additional/stats-ncaa-org.md#add_missing_players) | Back-fills a clump whose lineups carry TOO FEW players |
| [add_stats_to_lineups](additional/stats-ncaa-org.md#add_stats_to_lineups) | Enrich a lineup with play-by-play stats for both team and opponent |
| [aggregate_stints](additional/stats-ncaa-org.md#aggregate_stints) | Collapse id-resolved possessions into matchup stints. |
| [alias_combos](additional/stats-ncaa-org.md#alias_combos) | Pair each of `combos`' three name variants with a shared alias |
| [analyze_and_fix_clumps](additional/stats-ncaa-org.md#analyze_and_fix_clumps) | Runs the full self-healing fixer pipeline over one bad-lineup clump |
| [attr_regex_filter](additional/stats-ncaa-org.md#attr_regex_filter) | JSoup `[attr~=regex]`: candidates whose `attr` value matches |
| [build_available_team_list](additional/stats-ncaa-org.md#build_available_team_list) | Builds a per-conference team-index JSON fragment for |
| [build_base_event](additional/stats-ncaa-org.md#build_base_event) | Fills in the fields a shot event can borrow straight from the |
| [build_lineup_cli_array](additional/stats-ncaa-org.md#build_lineup_cli_array) | Builds the per-conference team array for `lineups-cli.sh` files |
| [build_lineup_id](additional/stats-ncaa-org.md#build_lineup_id) | Builds a lineup id from a list of players: |
| [build_new_player_list](additional/stats-ncaa-org.md#build_new_player_list) | Builds a player list from the previous (or current, if pre-initialized) |
| [build_partial_lineup_list](additional/stats-ncaa-org.md#build_partial_lineup_list) | Converts a stream of partially parsed events into a list of lineup |
| [build_person_keys](additional/stats-ncaa-org.md#build_person_keys) | Synthesize a cross-season `person_id` for roster rows. |
| [build_player_code](additional/stats-ncaa-org.md#build_player_code) | Build a short player code from a name, in any of the NCAA formats. |
| [build_player_xwalk](additional/stats-ncaa-org.md#build_player_xwalk) | Build the `(team, player_key) -> player_id` bridge from `team_rosters`. |
| [build_strength_adjusted_stats](additional/stats-ncaa-org.md#build_strength_adjusted_stats) | Run the full strength-adjustment compute over a team list. |
| [build_sub_error](additional/stats-ncaa-org.md#build_sub_error) | Build a location-less `ParseError` from id fragments |
| [cached_path](additional/stats-ncaa-org.md#cached_path) | Return the on-disk cache file path for *path*, without touching it. |
| [categorize_bad_lineups](additional/stats-ncaa-org.md#categorize_bad_lineups) | Aggregates bad lineup events for display, by clump-leader player count |
| [clump_bad_lineups](additional/stats-ncaa-org.md#clump_bad_lineups) | Groups consecutive bad lineup events into `BadLineupClump`\ s |
| [combos](additional/stats-ncaa-org.md#combos) | Generate the three name-string variants NCAA sources use for one |
| [compute_league_averages_from_per_game](additional/stats-ncaa-org.md#compute_league_averages_from_per_game) | Possession-weighted league means per field (`computeLeagueAveragesFromPerGame`, `ts:189-221`). |
| [compute_opponent_strengths](additional/stats-ncaa-org.md#compute_opponent_strengths) | Schedule-weighted opponent strength per field (`computeOpponentStrengths`, `ts:253-299`). |
| [compute_possession_splits](additional/stats-ncaa-org.md#compute_possession_splits) | Home/away/neutral possession totals for a team (`computePossessionSplits`, `ts:154-186`). |
| [create_lineup_data](additional/stats-ncaa-org.md#create_lineup_data) | Combines the different methods to build a set of lineup events |
| [create_player_events](additional/stats-ncaa-org.md#create_player_events) | Split a lineup event into one :class:`~sportsdataverse.mbb |
| [create_shot_event_data](additional/stats-ncaa-org.md#create_shot_event_data) | Parses a game page's SVG shot map into a list of :class:`~sportsdataverse |
| [current_ncaa_team_alts](additional/stats-ncaa-org.md#current_ncaa_team_alts) | The two team names from a *current* (2026) stats.ncaa.org game page. |
| [duration_from_period](additional/stats-ncaa-org-2.md#duration_from_period) | The game duration (minutes elapsed) once `period` has completed |
| [enrich_and_reverse_game_events](additional/stats-ncaa-org-2.md#enrich_and_reverse_game_events) | Inserts game-break events and turns descending per-row times into |
| [enrich_lineup](additional/stats-ncaa-org-2.md#enrich_lineup) | Populate `pts`/`plus_minus` from the score delta, then run the |
| [enrich_shot_events_with_pbp](additional/stats-ncaa-org-2.md#enrich_shot_events_with_pbp) | Enrich each shot with its play-by-play event + on-floor lineup |
| [enrich_stats](additional/stats-ncaa-org-2.md#enrich_stats) | Fold a lineup's raw events into a counting-stat tree (``protected def |
| [enrich_sub_error](additional/stats-ncaa-org-2.md#enrich_sub_error) | Adds top-level location information to a single sub-error, returning a |
| [enrich_sub_errors](additional/stats-ncaa-org-2.md#enrich_sub_errors) | Adds top-level location information to a list of sub-errors generated |
| [ensure_ev_uniqueness](additional/stats-ncaa-org-2.md#ensure_ev_uniqueness) | Nudge each event's `min` by a tiny per-index delta so truly |
| [expand_xwalk_aliases](additional/stats-ncaa-org-2.md#expand_xwalk_aliases) | Add alias rows for on-floor names the exact key misses. |
| [extract_player_from_ev](additional/stats-ncaa-org-2.md#extract_player_from_ev) | Resolve the player named in `pbp_event` to a |
| [field_keys](additional/stats-ncaa-org-2.md#field_keys) | Off/def stat-key names for a field (`fieldKeys`, `ts:77-79`). |
| [filter_matching_own](additional/stats-ncaa-org-2.md#filter_matching_own) | JSoup `:matchesOwn(regex)` applied to an already-computed candidate |
| [find_lineup](additional/stats-ncaa-org-2.md#find_lineup) | Find the lineup (stint) event on the floor for `shot` |
| [find_missing_subs](additional/stats-ncaa-org-2.md#find_missing_subs) | Trims a clump whose lineups carry TOO MANY players by identifying the |
| [find_pbp_clump](additional/stats-ncaa-org-2.md#find_pbp_clump) | Gather every play-by-play shot/assist event sharing `shot_time` |
| [fix_combos](additional/stats-ncaa-org-2.md#fix_combos) | Pair each of `combos`' three name variants with a shared |
| [fix_possible_score_swap_bug](additional/stats-ncaa-org-2.md#fix_possible_score_swap_bug) | Undo a rare NCAA data bug where the scores get transposed |
| [get_ascending_time](additional/stats-ncaa-org-2.md#get_ascending_time) | Converts the descending in-period clock time to an ascending |
| [get_box_lineup](additional/stats-ncaa-org-2.md#get_box_lineup) | Gets the boxscore lineup from the HTML page (``BoxscoreParser |
| [get_config](additional/stats-ncaa-org-2.md#get_config) | Return the live `NcaaFetchConfig` singleton. |
| [get_game_weight](additional/stats-ncaa-org-2.md#get_game_weight) | Weight for one game/field/side (`getGameWeight`, `ts:119-140`). |
| [get_neutral_games](additional/stats-ncaa-org-2.md#get_neutral_games) | Extracts the set of neutral/away-marked game dates from a saved NCAA |
| [get_per_game_raw](additional/stats-ncaa-org-2.md#get_per_game_raw) | Per-game raw shooting rate from one opponent row (`getPerGameRaw`, `ts:82-116`). |
| [get_sorted_pbp_events](additional/stats-ncaa-org-2.md#get_sorted_pbp_events) | Handy util to return the play-by-play events in chronological order, |
| [get_team_raw_from_per_game](additional/stats-ncaa-org-2.md#get_team_raw_from_per_game) | A team's field rate as the weighted mean of its per-game raws (`getTeamRawFromPerGame`, `ts:224-250`). |
| [get_team_triples](additional/stats-ncaa-org-2.md#get_team_triples) | Extracts `(team, NCAA id, conference)` triples from a saved NCAA |
| [get_unified_ncaa_id](additional/stats-ncaa-org-2.md#get_unified_ncaa_id) | Gets a player's lowest cross-season NCAA id from a saved player page |
| [handle_common_sub_bug](additional/stats-ncaa-org-2.md#handle_common_sub_bug) | Fixes the "2-in-1-out then a compensating 1-out" substitution bug |
| [inject_starting_lineup_into_box](additional/stats-ncaa-org-2.md#inject_starting_lineup_into_box) | Infer the starting five and reorder the box-score roster so they lead |
| [inject_validated_players](additional/stats-ncaa-org-2.md#inject_validated_players) | Validates box players against the roster (if available) and any |
| [is_cached](additional/stats-ncaa-org-2.md#is_cached) | Return whether *path* already has a cache file on disk. |
| [is_end_of_game_fouling_vs_fastbreak](additional/stats-ncaa-org-2.md#is_end_of_game_fouling_vs_fastbreak) | Check for intentional fouling to prolong the game, specifically so it |
| [is_gen2](additional/stats-ncaa-org-2.md#is_gen2) | Detect the new/"gen2" NCAA event format (`EventUtils.is_gen2`). |
| [is_scramble](additional/stats-ncaa-org-2.md#is_scramble) | Figure out if (each event of) the current clump is part of a |
| [is_team_shooting_left_to_start](additional/stats-ncaa-org-2.md#is_team_shooting_left_to_start) | Infers which side of the SVG court the team under analysis shoots |
| [is_transition](additional/stats-ncaa-org-2.md#is_transition) | Figure out if the current clump is part of a transition offense |
| [is_women_game](additional/stats-ncaa-org-2.md#is_women_game) | Infers men's vs. women's game from timing evidence |
| [jsoup_text](additional/stats-ncaa-org-2.md#jsoup_text) | JSoup `Element.text()`: all descendant text, whitespace-collapsed. |
| [lineup_stats_bucket](additional/stats-ncaa-org-2.md#lineup_stats_bucket) | Assemble one lineup's full 254-field `{value}` bucket. |
| [lineup_stats_buckets](additional/stats-ncaa-org-2.md#lineup_stats_buckets) | Group events by lineup, fold each group's stats, and mint one bucket per lineup. |
| [link_floor_names](additional/stats-ncaa-org-2.md#link_floor_names) | The `(team, player_key) -> player_id` crosswalk of one season, with names spelled two ways linked. |
| [link_player_careers](additional/stats-ncaa-org-2.md#link_player_careers) | Give every college roster row a `person_id` that lasts across seasons and schools. |
| [load_proxybonanza_pool](additional/stats-ncaa-org-2.md#load_proxybonanza_pool) | Resolve a ProxyBonanza package into a list of `http://login:pass@ip:port` URLs. |
| [matching_player](additional/stats-ncaa-org-2.md#matching_player) | Whether the player in `pbp_event` matches `shot`'s shooter |
| [misspellings](additional/stats-ncaa-org-2.md#misspellings) | Team-scoped misspelling map, falling back to the generic map |
| [name_in_v0_box_format](additional/stats-ncaa-org-2.md#name_in_v0_box_format) | Switch a v1-box-format name (`"first_name names"`) to v0-box format |
| [ncaa_mbb_box_scores](additional/stats-ncaa-org-2.md#ncaa_mbb_box_scores) | Box scores for one or more NCAA games (bigballR `get_box_scores` port). |
| [ncaa_mbb_date_games](additional/stats-ncaa-org-3.md#ncaa_mbb_date_games) | Discover every NCAA MBB game played on a date (bigballR `get_date_games`). |
| [ncaa_mbb_join_pbp_shots](additional/stats-ncaa-org-3.md#ncaa_mbb_join_pbp_shots) | Attach shot-chart coordinates to play-by-play rows (bigballR |
| [ncaa_mbb_player_stats](additional/stats-ncaa-org-3.md#ncaa_mbb_player_stats) | Aggregate bigballR-contract play-by-play into per-player box stats. |
| [ncaa_mbb_possessions](additional/stats-ncaa-org-3.md#ncaa_mbb_possessions) | Aggregate bigballR-contract play-by-play into one row per possession. |
| [ncaa_mbb_shot_locations](additional/stats-ncaa-org-3.md#ncaa_mbb_shot_locations) | Scrape MBB shot locations for one or more games (bigballR |
| [ncaa_mbb_team_stats](additional/stats-ncaa-org-3.md#ncaa_mbb_team_stats) | Aggregate bigballR-contract play-by-play into per-team game stats. |
| [ncaa_pbp_canonical](additional/stats-ncaa-org-4.md#ncaa_pbp_canonical) | Add the canonical cross-league columns to `ncaa_{mbb,wbb}_pbp` rows. |
| [ncaa_pbp_shot_locations](additional/stats-ncaa-org-4.md#ncaa_pbp_shot_locations) | Add the shot chart's location to each field goal of the stats.ncaa.org play-by-play release. |
| [ncaa_possessions_canonical](additional/stats-ncaa-org-4.md#ncaa_possessions_canonical) | Add the NBA possessions release's columns to `ncaa_{mbb,wbb}_possessions` rows. |
| [normalize_player_key](additional/stats-ncaa-org-4.md#normalize_player_key) | Normalize a player name-code so possessions and rosters agree. |
| [observed_pairs](additional/stats-ncaa-org-4.md#observed_pairs) | Distinct `(team, player)` pairs across the ten on-floor slots. |
| [phase1_shot_event_enrichment](additional/stats-ncaa-org-4.md#phase1_shot_event_enrichment) | The court-geometry enrichment pass: ascending time, coordinate |
| [playwright_transport](additional/stats-ncaa-org-4.md#playwright_transport) | Build the **suggested** stats.ncaa.org game-detail scraping transport. |
| [possession_deciles](additional/stats-ncaa-org-5.md#possession_deciles) | Equal-count possession bins: median of every SE column, mean of every coverage flag. |
| [possible_career_links](additional/stats-ncaa-org-5.md#possible_career_links) | The career pairs that could be one person but aren't joined: same name, and nothing that rules it out. |
| [remove_diacritics](additional/stats-ncaa-org-5.md#remove_diacritics) | Strip diacritical marks, e.g. `"Juhász"` -> `"Juhasz"` |
| [remove_html_encoding](additional/stats-ncaa-org-5.md#remove_html_encoding) | Undo a handful of literal HTML entity escapes (``ExtractorUtils |
| [reorder_and_reverse](additional/stats-ncaa-org-5.md#reorder_and_reverse) | Orders same-minute play-by-play events so subs never enclose the plays |
| [reset_config](additional/stats-ncaa-org-5.md#reset_config) | Reset the active config to its env-var-derived defaults. |
| [resolve_possessions](additional/stats-ncaa-org-5.md#resolve_possessions) | Attach a `player_id` to each of the ten on-floor slots. |
| [right_kind_of_shot](additional/stats-ncaa-org-5.md#right_kind_of_shot) | Whether `pbp_event`'s shot type is compatible with `shot`'s |
| [run_iterative_adjustment_with_hca](additional/stats-ncaa-org-5.md#run_iterative_adjustment_with_hca) | Iterative SoS + HCA fixed-point solver (`runIterativeAdjustmentWithHCA`, `ts:306-527`). |
| [same_school](additional/stats-ncaa-org-5.md#same_school) | Whether two team-name spellings denote the same school. |
| [season_slice](additional/stats-ncaa-org-5.md#season_slice) | Cut a POOLED fit's players back to ONE season's participants and exposure. |
| [select_contains](additional/stats-ncaa-org-5.md#select_contains) | JSoup `root.select(sel + ":contains(text)")`: candidates whose full |
| [select_matching](additional/stats-ncaa-org-5.md#select_matching) | JSoup `root.select(sel + ":matches(regex)")`: candidates whose full |
| [select_matching_own](additional/stats-ncaa-org-5.md#select_matching_own) | JSoup `root.select(sel + ":matchesOwn(regex)")`: candidates whose |
| [shot_js_to_html](additional/stats-ncaa-org-5.md#shot_js_to_html) | Converts client-side `addShot(...)` JS calls into parseable |
| [shot_value](additional/stats-ncaa-org-5.md#shot_value) | Classify a play-by-play event string as a 3, a 2, or an assist |
| [sides_from_box](additional/stats-ncaa-org-5.md#sides_from_box) | Lets the play-by-play and shot parsers reuse the pairing `get_box_lineup` |
| [solve_rapm_league](additional/stats-ncaa-org-5.md#solve_rapm_league) | Weighted sparse joint O/D ridge over matchup stints. |
| [split_half_se_check](additional/stats-ncaa-org-5.md#split_half_se_check) | Odd-vs-even-game refit: are the standard errors on the right scale? |
| [stack_seasons](additional/stats-ncaa-org-5.md#stack_seasons) | Pool several seasons' stints into ONE decayed-weight design for `target`. |
| [start_time_from_period](additional/stats-ncaa-org-5.md#start_time_from_period) | The game-clock time (minutes elapsed) a period starts at. |
| [stint_exposure](additional/stats-ncaa-org-5.md#stint_exposure) | PLAYED, never a count of possessions the fit chose to believe. Callers that |
| [sum_event_stats](additional/stats-ncaa-org-5.md#sum_event_stats) | Field-wise add two :class:`~sportsdataverse.mbb.mbb_ncaa_models |
| [sum_shot_infos](additional/stats-ncaa-org-5.md#sum_shot_infos) | Field-wise sum a list of :class:`~sportsdataverse.mbb.mbb_ncaa_models |
| [td_at](additional/stats-ncaa-org-5.md#td_at) | JSoup `row >?> element("td:eq(n)")`: the `n`-th `<td>` child. |
| [team_aggregate](additional/stats-ncaa-org-5.md#team_aggregate) | Model-implied team ratings from player coefficients. |
| [transform_shot_location](additional/stats-ncaa-org-5.md#transform_shot_location) | Transforms a raw SVG pixel location into feet from the basket, always |
| [update_config](additional/stats-ncaa-org-5.md#update_config) | Update the active config in place. |
| [validate_box_score](additional/stats-ncaa-org-5.md#validate_box_score) | Checks there are no duplicates in the lineup (``BoxscoreParser |
| [validate_lineup](additional/stats-ncaa-org-5.md#validate_lineup) | Flags a lineup stint as internally inconsistent, via 3 independent |

## KenPom

| Function | Summary |
|---|---|
| [has_kenpom_login](additional/kenpom.md#has_kenpom_login) | Whether KenPom credentials are set in the environment. |
| [kenpom_login](additional/kenpom.md#kenpom_login) | Log into kenpom.com and return the authenticated session. |

## Bart Torvik T-Rank

| Function | Summary |
|---|---|
| [torvik_ratings_daily](additional/bart-torvik-t-rank.md#torvik_ratings_daily) | Bart Torvik's men's T-Rank ratings for each day the host archived, or as they stood on one date. |

## Yahoo Sports Shangrila

| Function | Summary |
|---|---|
| [yahoo_mbb_pbp](additional/yahoo-sports-shangrila.md#yahoo_mbb_pbp) | Yahoo men's college basketball play-by-play, one row per play, oldest first. |

## Fox Sports API

| Function | Summary |
|---|---|
| [fox_mbb_boxscore](additional/fox-sports-api.md#fox_mbb_boxscore) | MBB boxscore (long: one row per player-stat). |
| [fox_mbb_event_matchup](additional/fox-sports-api.md#fox_mbb_event_matchup) | Fox Sports cbk pregame team-stat comparison (one row per stat). |
| [fox_mbb_event_recap](additional/fox-sports-api.md#fox_mbb_event_recap) | Fox Sports cbk postgame top performers (one row per player). |
| [fox_mbb_event_standings](additional/fox-sports-api.md#fox_mbb_event_standings) | Fox Sports cbk the two teams' standings context. |
| [fox_mbb_league_conferences](additional/fox-sports-api.md#fox_mbb_league_conferences) | Fox Sports cbk conference / group directory. |
| [fox_mbb_league_header](additional/fox-sports-api.md#fox_mbb_league_header) | Fox Sports cbk league header (one row). |
| [fox_mbb_league_leaders](additional/fox-sports-api.md#fox_mbb_league_leaders) | MBB statistical leaders (`stats-con`); who=player\|team. |
| [fox_mbb_league_odds](additional/fox-sports-api.md#fox_mbb_league_odds) | Fox Sports cbk league odds board (one row per team per game). |
| [fox_mbb_league_player_news](additional/fox-sports-api.md#fox_mbb_league_player_news) | Fox Sports cbk league-wide player news feed. |
| [fox_mbb_league_polls](additional/fox-sports-api.md#fox_mbb_league_polls) | Fox Sports cbk rankings / polls rendered as standings tables. |
| [fox_mbb_league_schedule](additional/fox-sports-api.md#fox_mbb_league_schedule) | Fox Sports cbk league schedule nav selections. |
| [fox_mbb_league_scores](additional/fox-sports-api.md#fox_mbb_league_scores) | Fox Sports cbk league scores nav selections. |
| [fox_mbb_league_standings](additional/fox-sports-api.md#fox_mbb_league_standings) | Fox Sports cbk league-wide standings tables. |
| [fox_mbb_league_stat_leaders](additional/fox-sports-api.md#fox_mbb_league_stat_leaders) | Fox Sports cbk league stats landing leaders. |
| [fox_mbb_odds](additional/fox-sports-api.md#fox_mbb_odds) | MBB game odds six-pack (spread / to-win / total per team). |
| [fox_mbb_pbp](additional/fox-sports-api.md#fox_mbb_pbp) | MBB play-by-play (one row per play; period-based). |
| [fox_mbb_scoreboard](additional/fox-sports-api.md#fox_mbb_scoreboard) | Fox Sports cbk scoreboard nav selections (weeks / dates / groups). |
| [fox_mbb_scorechip](additional/fox-sports-api.md#fox_mbb_scorechip) | Fox Sports cbk compact live score chip (raw dict -- live-only, uncaptured shape). |
| [fox_mbb_scores_segment](additional/fox-sports-api.md#fox_mbb_scores_segment) | Fox Sports cbk one row per game in a scoreboard segment. |
| [fox_mbb_standings](additional/fox-sports-api.md#fox_mbb_standings) | MBB standings for a team's conference/division. |
| [fox_mbb_team_gamelog](additional/fox-sports-api.md#fox_mbb_team_gamelog) | MBB team game log (long: one row per game-stat). |
| [fox_mbb_team_header](additional/fox-sports-api.md#fox_mbb_team_header) | Fox Sports cbk team header (one row). |
| [fox_mbb_team_roster](additional/fox-sports-api.md#fox_mbb_team_roster) | MBB team roster (one row per player). |
| [fox_mbb_team_stats](additional/fox-sports-api.md#fox_mbb_team_stats) | MBB team stat leaders by category. |
| [fox_mbb_teamnav](additional/fox-sports-api.md#fox_mbb_teamnav) | Fox Sports cbk team directory (one row per team). |
| [fox_mbb_teams](additional/fox-sports-api.md#fox_mbb_teams) | MBB team directory for one seed team's conference. |
| [fox_mbb_teams_all](additional/fox-sports-api.md#fox_mbb_teams_all) | Full MBB team directory by walking seed ids across conferences. |

## Play-by-play processing

| Function | Summary |
|---|---|
| [build_athlete_identity_lookup](additional/play-by-play-processing.md#build_athlete_identity_lookup) | R `build_athlete_identity_lookup`: athlete_id -> identity from team rosters. |
| [build_mbb_player_identity_lookup](additional/play-by-play-processing.md#build_mbb_player_identity_lookup) | R `build_identity_lookup(season)`: athlete_id -> identity from the |
| [classify_point_value](additional/play-by-play-processing.md#classify_point_value) | 2 or 3 from basket-relative geometry (arc radius + corner band). |
| [classify_zone_geometry](additional/play-by-play-processing.md#classify_zone_geometry) | Shot zone from geometry: `rim \| paint \| mid \| corner3 \| abovebreak3`. |
| [classify_zone_type](additional/play-by-play-processing.md#classify_zone_type) | Collapse a source shot-type label to `rim \| arc3 \| jump`. |
| [espn_shots_to_canonical](additional/play-by-play-processing.md#espn_shots_to_canonical) | ESPN `load_mbb_shots` frame -> the canonical shot frame. |
| [fit_espn_court_scale](additional/play-by-play-processing.md#fit_espn_court_scale) | Fit the ESPN raw-coordinate court scale: `(origin_x, origin_y, feet_per_unit)`. |
| [mbb_pbp_disk](additional/play-by-play-processing.md#mbb_pbp_disk) | Read a saved ESPN MBB play-by-play payload from disk. |
| [mbb_shot_data](additional/play-by-play-processing.md#mbb_shot_data) | Season(s) of shots in the canonical frame (the spine's data entry point). |
| [ncaa_mbb_game_pbp](additional/play-by-play-processing.md#ncaa_mbb_game_pbp) | Scrape one MBB game's play-by-play (bigballR `scrape_game`). |
| [repair_espn_pbp_order](additional/play-by-play-processing.md#repair_espn_pbp_order) | Apply the named in-tick order repairs R1 and R2 to ESPN basketball play-by-play. |
| [shot_events_to_frame](additional/play-by-play-processing.md#shot_events_to_frame) | Flatten NCAA HTML `ShotEvent` objects to the canonical frame. |

## Models and calculators

| Function | Summary |
|---|---|
| [AssistEvent](additional/models-and-calculators.md#AssistEvent) | One assist relationship's counts (`LineupEventStats.AssistEvent`). |
| [AssistInfo](additional/models-and-calculators.md#AssistInfo) | Detailed assist info, split into given/received |
| [ConferenceId](additional/models-and-calculators.md#ConferenceId) | CBB conference identifier (`ConferenceId`, ``models/ConferenceId |
| [CutdownShotEvent](additional/models-and-calculators.md#CutdownShotEvent) | A narrowed `ShotEvent`, keeping only the fields needed once a |
| [Direction](additional/models-and-calculators.md#Direction) | Which team is in possession (`RawGameEvent.Direction`). |
| [FieldGoalStats](additional/models-and-calculators.md#FieldGoalStats) | Field-goal counting stats (`LineupEventStats.FieldGoalStats`). |
| [LeagueConstants](additional/models-and-calculators.md#LeagueConstants) | Per-league fitted constants for the prediction & tournament stack. |
| [LineupEvent](additional/models-and-calculators.md#LineupEvent) | A portion of a game during which a given lineup was on the floor |
| [LineupEventStats](additional/models-and-calculators.md#LineupEventStats) | A lineup event's full counting-stat tree (`LineupEventStats`). |
| [LineupId](additional/models-and-calculators.md#LineupId) | The set of players on the floor, as an opaque id string |
| [LocationType](additional/models-and-calculators.md#LocationType) | Game location (`Game.LocationType`). |
| [PlayerCodeId](additional/models-and-calculators.md#PlayerCodeId) | A player's within-team-season code paired with their full identity |
| [PlayerEvent](additional/models-and-calculators.md#PlayerEvent) | A lineup event's stats, narrowed to one player (`PlayerEvent`). **Scope addition** |
| [PlayerShotInfo](additional/models-and-calculators.md#PlayerShotInfo) | Per-player shot-quality info, keyed by lineup slot |
| [PlayerValueConstants](additional/models-and-calculators.md#PlayerValueConstants) | Per-league constants for the player-value spine. |
| [PossCalcFragment](additional/models-and-calculators.md#PossCalcFragment) | Running stats needed to calculate possessions for one lineup event, |
| [PossessionEvent](additional/models-and-calculators.md#PossessionEvent) | Decomposes `RawGameEvent`\ s into attacking/defending sides |
| [PreseasonPrior](additional/models-and-calculators.md#PreseasonPrior) | The college preseason prior and the season sim's rating noise, per league. |
| [RapmConfig](additional/models-and-calculators.md#RapmConfig) | Port of `RapmConfig` (`RapmUtils.ts:175-179`). |
| [RapmPlayerContext](additional/models-and-calculators.md#RapmPlayerContext) | Port of `RapmPlayerContext` (`RapmUtils.ts:147-173`). |
| [RapmPreProcDiagnostics](additional/models-and-calculators.md#RapmPreProcDiagnostics) | Port of `RapmPreProcDiagnostics` (`RapmUtils.ts:187-194`) -- the |
| [RapmPriorInfo](additional/models-and-calculators.md#RapmPriorInfo) | Port of `RapmPriorInfo` (`RapmUtils.ts:124-133`). |
| [RapmProcessingInputs](additional/models-and-calculators.md#RapmProcessingInputs) | Port of `RapmProcessingInputs` (`RapmUtils.ts:196-203`). |
| [RawGameEvent](additional/models-and-calculators.md#RawGameEvent) | A single NCAA play-by-play event line (`LineupEvent.RawGameEvent`). |
| [RosterEntry](additional/models-and-calculators.md#RosterEntry) | An entry in an NCAA team roster (`RosterEntry`, ``models/ncaa |
| [Score](additional/models-and-calculators.md#Score) | Points scored / allowed (`Game.Score`). |
| [ScoreInfo](additional/models-and-calculators.md#ScoreInfo) | Score context at the start/end of a lineup event |
| [ShotClockStats](additional/models-and-calculators.md#ShotClockStats) | Counting stats broken down by shot-clock segment |
| [ShotEvent](additional/models-and-calculators.md#ShotEvent) | Info about one shot taken during a game, all distances in feet |
| [ShotGeo](additional/models-and-calculators.md#ShotGeo) | A shot's synthetic lat/lon, for geo-aware visualization tooling |
| [ShotLocation](additional/models-and-calculators.md#ShotLocation) | A shot's court-relative coordinates, in feet (`ShotEvent.ShotLocation`). **Scope addition** -- |
| [TeamId](additional/models-and-calculators.md#TeamId) | CBB team identifier (`TeamId`, `TeamId.scala`, `AnyVal`). |
| [TeamSeasonId](additional/models-and-calculators.md#TeamSeasonId) | A team's season identifier (`TeamSeasonId`, `TeamSeasonId.scala`). |
| [Year](additional/models-and-calculators.md#Year) | CBB season, named by the year it ends (`Year`, `Year.scala`). |
| [adjust_efficiency](additional/models-and-calculators.md#adjust_efficiency) | Iterative opponent-adjusted efficiency -> AdjO / AdjD / AdjEM per team-season. |
| [adjust_off_rating_stats](additional/models-and-calculators.md#adjust_off_rating_stats) | Apply a missing-possession correction factor to an `ORtgDiagnostics` dict in place. |
| [adjust_tempo](additional/models-and-calculators.md#adjust_tempo) | Opponent-adjusted tempo (possessions per 40 minutes, overtime scaled out) per team-season. |
| [adjusted_breakdowns](additional/models-and-calculators.md#adjusted_breakdowns) | Season opponent-adjusted team rates from a schedule and a team box, shrunk toward the league mean. |
| [adjustment_ledger](additional/models-and-calculators.md#adjustment_ledger) | Per (game, team): the game's term in the team's season AdjO / AdjD / AdjEM. |
| [aggregate_player_seasons](additional/models-and-calculators.md#aggregate_player_seasons) | Canonical per-player-season counting frame from the boxscore release. |
| [apply_weak_priors](additional/models-and-calculators.md#apply_weak_priors) | Build a closure that nudges ridge-regressed RAPM back towards its weak prior. |
| [as_of_ratings_split](additional/models-and-calculators.md#as_of_ratings_split) | Filter a results frame to games strictly before a cutoff date (leakage boundary). |
| [as_of_season_split](additional/models-and-calculators.md#as_of_season_split) | Rows strictly before `target_season` -- the leakage boundary. |
| [bootstrap_ari](additional/models-and-calculators.md#bootstrap_ari) | Cluster stability: mean ARI between the full fit and bootstrap refits. |
| [brier_score](additional/models-and-calculators.md#brier_score) | Mean squared error between predicted probabilities and binary outcomes. |
| [build_d_rtg](additional/models-and-calculators.md#build_d_rtg) | Individual defensive rating (Dean-Oliver DRtg) + diagnostics. |
| [build_mbb_season_wp](additional/models-and-calculators-2.md#build_mbb_season_wp) | A season's play-by-play with win-probability columns joined in. |
| [build_net_points](additional/models-and-calculators-2.md#build_net_points) | Decompose ORtg/DRtg + RAPM into a Net-Points-like breakdown. |
| [build_o_rtg](additional/models-and-calculators-2.md#build_o_rtg) | Individual offensive rating (Dean-Oliver ORtg) + diagnostics. |
| [build_player_context](additional/models-and-calculators-2.md#build_player_context) | Build the context object the RAPM matrix-solve layer consumes. |
| [build_priors](additional/models-and-calculators-2.md#build_priors) | Build strong/weak per-player RAPM priors for every column. |
| [build_productivity](additional/models-and-calculators-2.md#build_productivity) | Public port of `RatingUtils.buildProductivity` (`RatingUtils.ts:963-990`). |
| [build_weak_prior_from_rapm](additional/models-and-calculators-2.md#build_weak_prior_from_rapm) | Wrap a flat RAPM-estimate vector into `playersWeak`-shaped dicts. |
| [calc_collinearity_diag](additional/models-and-calculators-2.md#calc_collinearity_diag) | Multi-collinearity diagnostic between the players in an off/def design matrix. |
| [calc_lineup_outputs](additional/models-and-calculators-2.md#calc_lineup_outputs) | Build the off/def target vectors the RAPM design matrices are fit against. |
| [calc_player_weights](additional/models-and-calculators-2.md#calc_player_weights) | Build the off/def player-weight (design) matrices for the RAPM solve. |
| [calc_slow_pseudo_inverse](additional/models-and-calculators-2.md#calc_slow_pseudo_inverse) | Per-parameter variance terms for the ridge-regression standard errors. |
| [calculate_predicted_out](additional/models-and-calculators-2.md#calculate_predicted_out) | Predict per-lineup outputs from fitted per-player RAPM values. |
| [calculate_rapm](additional/models-and-calculators-2.md#calculate_rapm) | Apply a regression solver matrix to a target-outputs vector. |
| [calculate_residual_error](additional/models-and-calculators-2.md#calculate_residual_error) | Sum of squared residuals between actual and predicted lineup outputs. |
| [calculate_sd_rapm](additional/models-and-calculators-2.md#calculate_sd_rapm) | Per-player RAPM standard errors. |
| [calibration_table](additional/models-and-calculators-2.md#calibration_table) | Bucket predicted probabilities into bins and compare to actual outcome rates. |
| [fit_shrinkage_k](additional/models-and-calculators-2.md#fit_shrinkage_k) | Fit the talent shrinkage `k` split-half (see module docstring). |
| [get_constants](additional/models-and-calculators-2.md#get_constants) | Return the `LeagueConstants` for a league. |
| [get_player_value_constants](additional/models-and-calculators-2.md#get_player_value_constants) | Return the `PlayerValueConstants` for a league. |
| [in_game_features](additional/models-and-calculators-2.md#in_game_features) | Per-play in-game win-probability features from a `load_mbb_pbp` frame. |
| [inject_rapm_into_players](additional/models-and-calculators-2.md#inject_rapm_into_players) | Write `pick_ridge_regression`'s RAPM predictions back onto each player. |
| [kmeans_fit](additional/models-and-calculators-2.md#kmeans_fit) | Seeded Lloyd's KMeans, best-of-`n_init` by inertia. |
| [laplacian_adj_em](additional/models-and-calculators-2.md#laplacian_adj_em) | AdjEM of every team from the graph-Laplacian form of the fixed point. |
| [load_artifact](additional/models-and-calculators-2.md#load_artifact) | Read a bundled player-value artifact (`mbb/models/<name>.json`). |
| [load_preseason_prior](additional/models-and-calculators-2.md#load_preseason_prior) | The preseason prior for `season` from the previous season's released schedule and team box. |
| [log_loss_score](additional/models-and-calculators-2.md#log_loss_score) | Binary cross-entropy loss between predicted probabilities and outcomes. |
| [logistic_fit](additional/models-and-calculators-2.md#logistic_fit) | L2-penalized logistic regression via L-BFGS (intercept unpenalized). |
| [mae](additional/models-and-calculators-2.md#mae) | Mean absolute error between two arrays. |
| [main_schedule_group](additional/models-and-calculators-2.md#main_schedule_group) | Each season's games among its largest group of teams linked by the schedule. |
| [mbb_adjusted_breakdowns](additional/models-and-calculators-2.md#mbb_adjusted_breakdowns) | Load a season's schedule and team box and build its `adjusted_breakdowns`. |
| [mbb_adjustment_ledger](additional/models-and-calculators-2.md#mbb_adjustment_ledger) | Load a season's schedule and team box and build its `adjustment_ledger`. |
| [mbb_box_bpm](additional/models-and-calculators-2.md#mbb_box_bpm) | Per-player-season box Plus/Minus (offense, defense, total). |
| [mbb_bracket_sim](additional/models-and-calculators-2.md#mbb_bracket_sim) | Single-elimination Monte Carlo over a bracket-ordered field. |
| [mbb_draft_projection](additional/models-and-calculators-3.md#mbb_draft_projection) | Draft probability, projected pick, and pro tier per player-season. |
| [mbb_in_game_win_prob](additional/models-and-calculators-3.md#mbb_in_game_win_prob) | Per-play home win probability from the bundled in-game model. |
| [mbb_predict_games](additional/models-and-calculators-3.md#mbb_predict_games) | Vectorized pregame predictions for a schedule of games. |
| [mbb_pregame_projections](additional/models-and-calculators-3.md#mbb_pregame_projections) | Rated pregame projection for every ESPN game of a college season, as of each game's date. |
| [mbb_preseason_outlook](additional/models-and-calculators-3.md#mbb_preseason_outlook) | Every Division I team before its season: rating, projected wins, and an 80% range for both. |
| [mbb_recruiting_projection](additional/models-and-calculators-3.md#mbb_recruiting_projection) | Expected freshman box-BPM per recruit + over/under-performance residual. |
| [mbb_season_projections](additional/models-and-calculators-3.md#mbb_season_projections) | The daily `season_sim` table: projected W-L, conference standings, title and bid odds. |
| [mbb_season_sim](additional/models-and-calculators-3.md#mbb_season_sim) | Monte Carlo the remaining schedule: expected wins + title odds. |
| [mbb_shooter_talent](additional/models-and-calculators-3.md#mbb_shooter_talent) | Per-shooter EB-regressed make% over expected + points over expected. |
| [mbb_shot_quality](additional/models-and-calculators-3.md#mbb_shot_quality) | Score each shot with `xmake` / `xpoints` from the cell table. |
| [mbb_shot_quality_model](additional/models-and-calculators-3.md#mbb_shot_quality_model) | Empirical-Bayes `zone x type` make-rate / xPoints table. |
| [mbb_team_ratings](additional/models-and-calculators-3.md#mbb_team_ratings) | Opponent-adjusted team ratings (AdjO/AdjD/AdjEM/AdjTempo) per team-season. |
| [mbb_transfer_projection](additional/models-and-calculators-3.md#mbb_transfer_projection) | Projected post-transfer box-BPM for each transfer arriving in `seasons`. |
| [pick_ridge_regression](additional/models-and-calculators-3.md#pick_ridge_regression) | Adaptively pick a ridge-regression lambda and blend in the RAPM priors. |
| [player_per100_features](additional/models-and-calculators-3.md#player_per100_features) | Per-100 / rate features for every (player_id, season). |
| [poss_calc_fragment_sum](additional/models-and-calculators-3.md#poss_calc_fragment_sum) | Field-wise add two `PossCalcFragment`\ s |
| [predict_margin](additional/models-and-calculators-3.md#predict_margin) | Expected home-minus-away margin from two adjusted efficiency margins. |
| [predict_total](additional/models-and-calculators-3.md#predict_total) | Expected total points from adjusted efficiencies and tempos. |
| [preseason_prior](additional/models-and-calculators-3.md#preseason_prior) | The preseason prior for one season: last season's final ratings, regressed to the mean. |
| [rank_corr](additional/models-and-calculators-3.md#rank_corr) | Spearman rank correlation between two arrays. |
| [raw_game_efficiency](additional/models-and-calculators-3.md#raw_game_efficiency) | Per-team, per-game possessions + raw offensive/defensive efficiency. |
| [ridge_cv_lambda](additional/models-and-calculators-3.md#ridge_cv_lambda) | Pick lambda by leave-one-group-out CV (groups = seasons/classes). |
| [ridge_fit](additional/models-and-calculators-3.md#ridge_fit) | Closed-form ridge with an unpenalized intercept (coefficient 0). |
| [roc_auc](additional/models-and-calculators-3.md#roc_auc) | Area under the ROC curve via the rank-sum (Mann-Whitney) identity. |
| [save_artifact](additional/models-and-calculators-3.md#save_artifact) | Write a bundled artifact (dev/fitter use -- writes into the source tree). |
| [score_to_tuple](additional/models-and-calculators-3.md#score_to_tuple) | Parse a `"scored-allowed"` score string (`ExtractorUtils.score_to_tuple`). |
| [simulate_game](additional/models-and-calculators-3.md#simulate_game) | Sample one game outcome: margin `~ Normal(exp_margin, margin_sd)`. |
| [slow_regression](additional/models-and-calculators-3.md#slow_regression) | Build the Tikhonov (ridge) regression solver matrix. |
| [spearman_corr](additional/models-and-calculators-3.md#spearman_corr) | Spearman rank correlation between two arrays. |
| [talent_split_mse](additional/models-and-calculators-3.md#talent_split_mse) | Weighted MSE of the k-regressed first half predicting the raw second half. |
| [transfer_cohort](additional/models-and-calculators-4.md#transfer_cohort) | One row per transfer: same `player_id`, different `team_id` in |
| [win_prob_from_margin](additional/models-and-calculators-4.md#win_prob_from_margin) | Home win probability from an expected margin (normal-CDF closed form). |

## Analytics

| Function | Summary |
|---|---|
| [ConcurrentClump](additional/analytics.md#ConcurrentClump) | A clump of concurrent raw events, together with the lineups that end |
| [NcaaTwoForOneRule](additional/analytics.md#NcaaTwoForOneRule) | One rule era: its first season (the ending year), shot clock, go floor and regulation's last period. |
| [PossState](additional/analytics.md#PossState) | Running state threaded through `calculate_possessions_by_event` |
| [apply_relative_positional_overrides](additional/analytics.md#apply_relative_positional_overrides) | Recursively re-shuffle an ordered lineup per `RELATIVE_POSITION_FIXES`. |
| [assign_to_right_lineup](additional/analytics.md#assign_to_right_lineup) | Assign a clump's possessions to the lineup(s) ending in it |
| [build_3p_shot_info](additional/analytics.md#build_3p_shot_info) | 3P-only shot-decomposition wrapper. |
| [build_adjusted_3p](additional/analytics.md#build_adjusted_3p) | 3P-only approx-unassisted/assisted-FG% wrapper. |
| [build_efficiency_margins](additional/analytics.md#build_efficiency_margins) | Derive `off_net` / `off_raw_net` on a stat set, in place. |
| [build_exp_3p](additional/analytics.md#build_exp_3p) | Expected made-3P count given a player's shot-type mix + shooting %s. |
| [build_position](additional/analytics.md#build_position) | Classify a player into a position label + diagnostic trace string. |
| [build_position_confidences](additional/analytics.md#build_position_confidences) | Build the 5-way positional confidence vector for a player. |
| [build_positional_aware_filter](additional/analytics.md#build_positional_aware_filter) | Decompose a search-filter string into positionally-aware +ve/-ve fragments. |
| [calc_def_player_luck_adj](additional/analytics.md#calc_def_player_luck_adj) | Defensive 3P-luck adjustment for a single player. |
| [calc_def_team_luck_adj](additional/analytics.md#calc_def_team_luck_adj) | Defensive 3P-luck adjustment for a team (or lineup). |
| [calc_off_player_luck_adj](additional/analytics.md#calc_off_player_luck_adj) | Offensive 3P-luck adjustment for a single player. |
| [calc_off_team_luck_adj](additional/analytics.md#calc_off_team_luck_adj) | Offensive 3P-luck adjustment for a team (or lineup). |
| [calculate_aggregated_lineup_stats](additional/analytics.md#calculate_aggregated_lineup_stats) | Combine all lineups into a single team stat set. |
| [calculate_mbb_player_stats](additional/analytics.md#calculate_mbb_player_stats) | Add up box-score stats for each men's college basketball player from play-by-play. |
| [calculate_mbb_team_stats](additional/analytics.md#calculate_mbb_team_stats) | Add up box-score stats, possessions, ratings and the four factors for each men's college basketball team from play-by-play. |
| [calculate_possessions](additional/analytics.md#calculate_possessions) | Top-level entry point: calculate team/opponent possessions for a |
| [calculate_possessions_by_event](additional/analytics.md#calculate_possessions_by_event) | Drive the batch loop + per-clump scoring over an already-flattened |
| [calculate_stats](additional/analytics.md#calculate_stats) | Calculate one direction's possession-fragment for one merged clump |
| [college_play_style_features](additional/analytics.md#college_play_style_features) | The college play-style features, one row per qualifying player-season. |
| [complete_weighted_avg](additional/analytics.md#complete_weighted_avg) | Finish a `weighted_avg` accumulator into true weighted averages. |
| [concurrent_event_handler](additional/analytics.md#concurrent_event_handler) | Batch a stream of singleton/boundary clumps into merged |
| [count_matching](additional/analytics.md#count_matching) | Count events on one side matching any of the given parsers. |
| [get_stats_diff](additional/analytics.md#get_stats_diff) | Straight (unweighted) field-by-field diff of two team stat sets. |
| [incorporate_height](additional/analytics.md#incorporate_height) | Reweight positional confidences by height (Bayesian-ish height prior). |
| [inject_luck](additional/analytics.md#inject_luck) | Reversibly mutate a stat set in place with luck-adjustment deltas. |
| [lineup_as_raw_clumps](additional/analytics.md#lineup_as_raw_clumps) | Turn one lineup's raw events into unprocessed singleton clumps, plus a |
| [lineup_balancer](additional/analytics.md#lineup_balancer) | Attribute this clump's possessions to the candidate lineup(s) |
| [lineup_fixer](additional/analytics.md#lineup_fixer) | Clamp obviously-broken possession counts (``PossessionUtils |
| [lineup_to_team_report](additional/analytics.md#lineup_to_team_report) | Build per-player on/off splits out of a team's lineups. |
| [mbb_archetypes](additional/analytics.md#mbb_archetypes) | Per-player-season role archetype from the bundled KMeans centers. |
| [mbb_bracketology](additional/analytics.md#mbb_bracketology) | The daily `bracketology` table: the projected field, seeds and bubble as of a date. |
| [mbb_coach_careers](additional/analytics-2.md#mbb_coach_careers) | College head-coach careers over `seasons`: `mbb_coach_seasons` summed per coach. |
| [mbb_coach_seasons](additional/analytics-2.md#mbb_coach_seasons) | College head-coach seasons: W-L, ratings and four factors of the team-seasons each coached. |
| [mbb_epv_lineup_games](additional/analytics-2.md#mbb_epv_lineup_games) | Per college five-man unit and game: the EPV added with the unit on the floor. |
| [mbb_epv_player_games](additional/analytics-2.md#mbb_epv_player_games) | Per college player and game: EPV added on the player's own actions and on-court EPV +/-. |
| [mbb_epv_plays](additional/analytics-2.md#mbb_epv_plays) | EPV and EPV added on every college play-by-play event inside a possession. |
| [mbb_epv_team_games](additional/analytics-2.md#mbb_epv_team_games) | Per college team and game: EPV added on offense and allowed on defense. |
| [mbb_game_flow](additional/analytics-2.md#mbb_game_flow) | College game flow per team and game: runs, droughts, kills, lead changes, time leading, game control. |
| [mbb_game_lineups_used](additional/analytics-2.md#mbb_game_lineups_used) | The college lineups used: per five-man unit and game, minutes, possessions, +/- and ratings. |
| [mbb_game_on_off](additional/analytics-2.md#mbb_game_on_off) | College in-game on/off: per player and game, the team with him on the floor and the rest of its game. |
| [mbb_game_player_box_splits](additional/analytics-2.md#mbb_game_player_box_splits) | College player box by game, period and garbage time: minutes and counts from the play-by-play. |
| [mbb_game_player_impact](additional/analytics-2.md#mbb_game_player_impact) | The college game impact box: per player and game, minutes, on-court possessions, +/- and ratings. |
| [mbb_game_stints](additional/analytics-2.md#mbb_game_stints) | College game stints: per player and game, every stretch on the floor with its clock, points and possessions. |
| [mbb_game_units](additional/analytics-3.md#mbb_game_units) | College in-game units: per 1- to 5-man set of teammates and game, ratings, four factors and shot zones. |
| [mbb_lineup_seasons](additional/analytics-3.md#mbb_lineup_seasons) | College lineup seasons: 2-, 3-, 4- and 5-man units with ratings, four factors and shot zones. |
| [mbb_live_stints](additional/analytics-3.md#mbb_live_stints) | Every player's stretches on the floor so far in a men's college game, from ESPN's plays. |
| [mbb_matchup_stints](additional/analytics-3.md#mbb_matchup_stints) | College matchup stints: per game, each stretch with the same ten players on the floor. |
| [mbb_official_seasons](additional/analytics-3.md#mbb_official_seasons) | Men's college official season profiles: games, fouls and FTA per game, pace and home splits. |
| [mbb_play_styles](additional/analytics-3.md#mbb_play_styles) | College player play-style archetypes: box, shot and lineup-role features (BB-D20). |
| [mbb_player_game_expected_box](additional/analytics-3.md#mbb_player_game_expected_box) | Men's college points, rebounds and assists per player-game against his season, per minute and usage-adjusted. |
| [mbb_player_on_off](additional/analytics-3.md#mbb_player_on_off) | College player on/off: each player's team with him on the floor and without him, per team-season. |
| [mbb_player_season_box_rates](additional/analytics-4.md#mbb_player_season_box_rates) | Men's college per-36 points, rebounds and assists per player-season, ranked, with the season usage. |
| [mbb_player_season_ranks](additional/analytics-4.md#mbb_player_season_ranks) | Men's college basketball player leaderboards: per-game, per-36 and shooting rates ranked over a minutes minimum. |
| [mbb_player_shot_zones](additional/analytics-4.md#mbb_player_shot_zones) | College season shot profile by zone per player: rim / mid / corner 3 / above-the-break 3. |
| [mbb_player_war](additional/analytics-4.md#mbb_player_war) | WAR and VORP per player-season, from our box BPM. |
| [mbb_player_wowy](additional/analytics-4.md#mbb_player_wowy) | College WOWY pairs: a team's season with two teammates together, apart and both off, per pair. |
| [mbb_shot_selection](additional/analytics-4.md#mbb_shot_selection) | Per shooter/team expected points per attempt vs the league-average mix. |
| [mbb_situational_lineup](additional/analytics-4.md#mbb_situational_lineup) | College five-man unit splits by situation: the team splits over the possessions each unit started. |
| [mbb_situational_player](additional/analytics-4.md#mbb_situational_player) | College player on-floor splits by situation: the team splits over the possessions each player started. |
| [mbb_situational_team](additional/analytics-4.md#mbb_situational_team) | College team splits by situation: clutch, period, half, garbage, score, venue, opponent, play type, chance. |
| [mbb_situational_team_games](additional/analytics-4.md#mbb_situational_team_games) | College team splits by situation, one game at a time: `mbb_situational_team` per game. |
| [mbb_strength_of_schedule](additional/analytics-4.md#mbb_strength_of_schedule) | The daily `strength_of_schedule` table: records, SoS, quad résumé, WAB, RPI and a NET estimate. |
| [mbb_team_game_four_factors](additional/analytics-5.md#mbb_team_game_four_factors) | College per team and game: the four factors in points against the season's league-average offense. |
| [mbb_team_game_possessions](additional/analytics-5.md#mbb_team_game_possessions) | Per team and game: the college possession counts behind `mbb_team_season_rates`. |
| [mbb_team_luck](additional/analytics-5.md#mbb_team_luck) | College luck and close-game record: Pythagorean expected wins vs actual wins, and close-game W-L. |
| [mbb_team_season_flow](additional/analytics-5.md#mbb_team_season_flow) | College game flow per team and season, with ranks, percentiles and `_n`. |
| [mbb_team_season_rates](additional/analytics-5.md#mbb_team_season_rates) | College season team rates from possessions: ORtg/DRtg/net, tempo and the four factors, with splits. |
| [mbb_team_shot_zones](additional/analytics-6.md#mbb_team_shot_zones) | College season shot profile by zone per team, for and allowed: rim / mid / corner 3 / above-the-break 3. |
| [mbb_team_strength](additional/analytics-6.md#mbb_team_strength) | College team strength: adjusted ratings, SOS, SOV, tempo and the four factors. |
| [mbb_tournament_ineligible](additional/analytics-6.md#mbb_tournament_ineligible) | Division I basketball programs that could not play in the NCAA tournament, per season. |
| [mbb_tournament_run_players](additional/analytics-6.md#mbb_tournament_run_players) | Each player's totals and per-game line over a run, against the player's regular season. |
| [mbb_tournament_run_teams](additional/analytics-6.md#mbb_tournament_run_teams) | Each run's record and box totals: the sum of the team's game boxes in the tournament. |
| [mbb_tournament_runs](additional/analytics-6.md#mbb_tournament_runs) | Every tournament game, once per side, keyed to that team's run, with the run's record after it. |
| [mbb_transfer_impact](additional/analytics-6.md#mbb_transfer_impact) | Net transfer talent and the projected change in team strength per team-season. |
| [mbb_transfer_moves](additional/analytics-7.md#mbb_transfer_moves) | Division I transfer moves, read from who played for whom in the box score. |
| [ncaa_box_events](additional/analytics-7.md#ncaa_box_events) | Each player's box counts per stats.ncaa.org event, the input of the stint and split box. |
| [ncaa_coach_stints](additional/analytics-7.md#ncaa_coach_stints) | The card coach of each team-season as a whole-season stint, unless the card says the season changed hands. |
| [ncaa_impact_rows](additional/analytics-7.md#ncaa_impact_rows) | Map the stats.ncaa.org pbp and possessions onto the game-impact row frame. |
| [ncaa_lineup_count_rows](additional/analytics-7.md#ncaa_lineup_count_rows) | Map the stats.ncaa.org pbp onto the lineup-seasons count frame. |
| [ncaa_mbb_lineups](additional/analytics-7.md#ncaa_mbb_lineups) | Aggregate bigballR-contract play-by-play into per-lineup stats. |
| [ncaa_mbb_on_off](additional/analytics-7.md#ncaa_mbb_on_off) | Team stats for every on/off combination of the given players. |
| [ncaa_mbb_player_combos](additional/analytics-7.md#ncaa_mbb_player_combos) | Team stats for every n-player combination on the court together. |
| [ncaa_mbb_player_lineups](additional/analytics-7.md#ncaa_mbb_player_lineups) | Filter a lineups frame by on-court player membership. |
| [ncaa_possession_rate_rows](additional/analytics-7.md#ncaa_possession_rate_rows) | Map `ncaa_{mbb,wbb}_possessions` rows onto the team-season-rates possession frame. |
| [ncaa_score_rows](additional/analytics-7.md#ncaa_score_rows) | Map the stats.ncaa.org play-by-play onto the game-flow score rows. |
| [ncaa_situation_rows](additional/analytics-8.md#ncaa_situation_rows) | Map `ncaa_{mbb,wbb}_possessions` rows onto the situational-splits possession frame. |
| [ncaa_stint_rows](additional/analytics-8.md#ncaa_stint_rows) | Map the stats.ncaa.org pbp and possessions onto the stint-row frame. |
| [ncaa_team_box_count_rows](additional/analytics-8.md#ncaa_team_box_count_rows) | Map `ncaa_{mbb,wbb}_team_box` rows onto the four-factor count frame. |
| [ncaa_team_coaches](additional/analytics-8.md#ncaa_team_coaches) | Every team-season's head coach from a raw-repo tree of stats.ncaa.org roster pages. |
| [ncaa_team_game_counts](additional/analytics-8.md#ncaa_team_game_counts) | Each team's shots, free throws, rebounds and turnovers per game, whole and with garbage time split out. |
| [ncaa_two_for_one_flags](additional/analytics-8.md#ncaa_two_for_one_flags) | Append the 2-for-1 choice and its end-of-period outcome to college possessions. |
| [ncaa_two_for_one_summary](additional/analytics-8.md#ncaa_two_for_one_summary) | How often college teams shoot early near a period's end, and what the rest of the period brings. |
| [order_lineup](additional/analytics-8.md#order_lineup) | Order a 5-man lineup `X1_X2_X3_X4_X5` into PG/SG/SF/PF/C slot order. |
| [pos_class_to_score](additional/analytics-8.md#pos_class_to_score) | Ordinal "positional weight" for a position class, PG=1000..C=8000. |
| [project_bracket](additional/analytics-8.md#project_bracket) | Select and seed a tournament field from a per-team résumé frame. |
| [regress_shot_quality](additional/analytics-8.md#regress_shot_quality) | Shrink a small-sample shot-quality stat toward its positional average. |
| [strength_of_schedule](additional/analytics-8.md#strength_of_schedule) | Per-team SoS + Quad 1-4 record + WAB from completed games and ratings. |
| [test_positional_aware_filter](additional/analytics-8.md#test_positional_aware_filter) | Check a positional-aware filter (from `build_positional_aware_filter`) |
| [using_roster_pos](additional/analytics-8.md#using_roster_pos) | Reconcile a stats-derived position class against roster metadata. |
| [weighted_avg](additional/analytics-8.md#weighted_avg) | Merge `obj` into `mutable_acc` with possession weighting. |

## IDs and crosswalks

| Function | Summary |
|---|---|
| [FuzzyMatchError](additional/ids-and-crosswalks.md#FuzzyMatchError) | A failed `fuzzy_box_match` resolution (Scala's `Left[String]` |
| [NoSurnameMatch](additional/ids-and-crosswalks.md#NoSurnameMatch) | No candidate surname fragment scored well enough |
| [StrongSurnameMatch](additional/ids-and-crosswalks.md#StrongSurnameMatch) | A surname fragment matched and the whole-name score cleared |
| [TidyPlayerContext](additional/ids-and-crosswalks.md#TidyPlayerContext) | Precomputed box-score lookup tables + resolution cache for |
| [WeakSurnameMatch](additional/ids-and-crosswalks.md#WeakSurnameMatch) | A surname fragment matched, but the whole-name score fell short of |
| [box_aware_compare](additional/ids-and-crosswalks.md#box_aware_compare) | Score how well a single play-by-play candidate name fits a single |
| [build_tidy_player_context](additional/ids-and-crosswalks.md#build_tidy_player_context) | Build the alternative player-code lookup maps for a box-score lineup |
| [code_from_box](additional/ids-and-crosswalks.md#code_from_box) | Resolve a tidied player NAME to the box roster's own `PlayerCodeId`. |
| [convert_from_digits](additional/ids-and-crosswalks.md#convert_from_digits) | Resolve a jersey-number-only name to its box-score player |
| [convert_from_initials](additional/ids-and-crosswalks.md#convert_from_initials) | Resolve a 2-initial name (`"A B"` / `"B, A"`) to the single |
| [display_name_to_roster_key](additional/ids-and-crosswalks.md#display_name_to_roster_key) | Box-score and shot-chart pages render a player as `"Surname, First"`, |
| [fuzzy_box_match](additional/ids-and-crosswalks.md#fuzzy_box_match) | Pick the single unassigned box-score name a mis-spelled play-by-play |
| [mbb_player_crosswalk](additional/ids-and-crosswalks.md#mbb_player_crosswalk) | Build the MBB cross-source player crosswalk (ESPN / Fox). |
| [mbb_schedule_crosswalk](additional/ids-and-crosswalks.md#mbb_schedule_crosswalk) | Build the MBB cross-source schedule crosswalk (ESPN / Torvik / Fox / Yahoo). |
| [mbb_team_crosswalk](additional/ids-and-crosswalks.md#mbb_team_crosswalk) | Build the MBB cross-source team crosswalk (ESPN / Fox / Torvik / KenPom / Yahoo). |
| [name_is_initials](additional/ids-and-crosswalks.md#name_is_initials) | Detect a 2-initial name shorthand, e.g. `"A B"` or `"B, A"` |
| [ncaa_espn_player_crosswalk](additional/ids-and-crosswalks.md#ncaa_espn_player_crosswalk) | Season crosswalk from the stats.ncaa.org player id to the ESPN athlete id. |
| [ncaa_espn_school_seasons](additional/ids-and-crosswalks.md#ncaa_espn_school_seasons) | Per-season stats.ncaa.org team id of each NCAA school, with its ESPN team. |
| [ncaa_espn_schools](additional/ids-and-crosswalks.md#ncaa_espn_schools) | stats.ncaa.org schools (org ids) and the ESPN team each one maps to. |
| [ncaa_espn_team_crosswalk](additional/ids-and-crosswalks.md#ncaa_espn_team_crosswalk) | Season-keyed stats.ncaa.org -> ESPN team-id crosswalk. |
| [ncaa_mbb_team_ids](additional/ids-and-crosswalks.md#ncaa_mbb_team_ids) | Men's-basketball `(team, season) -> stats.ncaa.org id` crosswalk. |
| [odds_espn_team_crosswalk](additional/ids-and-crosswalks.md#odds_espn_team_crosswalk) | The Odds API college-basketball team names -> ESPN team ids. |
| [refresh_ncaa_team_ids](additional/ids-and-crosswalks.md#refresh_ncaa_team_ids) | Extend the bundled crosswalk with a new season (update_team_ids recipe). |
| [resolve_ncaa_team_id](additional/ids-and-crosswalks.md#resolve_ncaa_team_id) | Resolve a school name + season to its stats.ncaa.org team id. |
| [tidy_player](additional/ids-and-crosswalks.md#tidy_player) | Resolve a raw play-by-play name to its box-score full name, via an |
