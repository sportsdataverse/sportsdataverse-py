---
title: "NFL — Sleeper fantasy API v1 (api.sleeper.app) — Other"
sidebar_label: "Other"
sidebar_position: 2
description: "NFL — Sleeper fantasy API v1 (api.sleeper.app) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL — Sleeper fantasy API v1 (api.sleeper.app) — Other

**See also** (this API family):

- [Sleeper API docs](https://docs.sleeper.com/) — official route reference (keyless, read-only, ~1000 req/min; fetch /players/nfl at most once a day)

## sleeper_league

A league.

**Endpoint URL:** `GET https://api.sleeper.app/v1/league/{league_id}`

**Valid URL:** [https://api.sleeper.app/v1/league/289646328504385536](https://api.sleeper.app/v1/league/289646328504385536)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | league_id path parameter. |

### Returns {#sleeper_league-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `name` | String | Name of the fantasy league. |
| `status` | String | League status (e.g. 'pre_draft', 'drafting', 'in_season', 'complete'). |
| `avatar` | String | Avatar image hash for the league's picture (e.g., "efaefa889ae24046a53265a3c71b8b64"); null when no custom image is set. |
| `company_id` | String |  |
| `shard` | Int64 | Integer number of the backend shard that hosts the league (e.g., 503). |
| `season` | String | Season year, such as `2018`. |
| `season_type` | String | Part of the season, such as `regular`. |
| `sport` | String | Sport code of the league (e.g., "nfl"). |
| `last_message_id` | String | Id of the most recent message in the league chat, as a string. |
| `last_author_avatar` | String | Avatar image hash of the user who posted the most recent league chat message. |
| `last_author_display_name` | String | Display name of the user who posted the most recent league chat message. |
| `last_author_id` | String | User id of the author of the most recent league chat message, as a string. |
| `last_author_is_bot` | String | Flag marking whether the most recent league chat message came from a bot; often null. |
| `last_message_attachment` | String |  |
| `last_message_text_map` | String |  |
| `last_message_time` | Int64 | Time of the most recent league chat message, in epoch milliseconds (e.g., 1562011712227). |
| `last_pinned_message_id` | String | Id of the most recently pinned message in the league chat, as a string. |
| `last_read_id` | String | Id of the last message marked as read in the league chat, as a string. |
| `draft_id` | String | Sleeper draft id of the league's draft, as a string. |
| `league_id` | String | Sleeper league id, as a string. |
| `previous_league_id` | String | League id of the same league in the prior season, as a string; links seasons of a renewed league. |
| `bracket_id` | String | Id of the league's winners playoff bracket. |
| `roster_positions` | String | JSON-encoded list of the league's roster slot codes, one entry per slot (e.g., "QB"). |
| `bracket_overrides_id` | String | Id of any manual overrides applied to the winners playoff bracket; null when none. |
| `group_id` | String | Sleeper league-group id when the league belongs to a group; null otherwise. |
| `loser_bracket_id` | String | Id of the league's losers (consolation) playoff bracket. |
| `loser_bracket_overrides_id` | String | Id of any manual overrides applied to the losers bracket; null when none. |
| `total_rosters` | Int64 | Number of rosters (teams) in the league (e.g., 12). |
| `metadata_trophy_loser` | String | Identifier of the trophy art awarded to the league's last-place finisher (e.g., "loser4"). |
| `metadata_trophy_loser_background` | String | Background art key for the last-place trophy (e.g., "flag"). |
| `metadata_trophy_loser_banner_text` | String | Custom banner text shown on the last-place trophy. |
| `metadata_trophy_winner` | String | Identifier of the trophy art awarded to the league champion (e.g., "winner5"). |
| `metadata_trophy_winner_background` | String | Background art key for the champion's trophy (e.g., "fireworks"). |
| `metadata_trophy_winner_banner_text` | String | Custom banner text shown on the champion's trophy. |
| `settings_bench_lock` | Int64 | Flag (1/0) for whether bench players lock once their games start. |
| `settings_daily_waivers` | Int64 | Flag (1/0) for whether waivers process daily instead of weekly. |
| `settings_daily_waivers_hour` | Int64 | Hour of the day at which daily waivers process. |
| `settings_draft_rounds` | Int64 | Number of rounds in the league's draft. |
| `settings_last_report` | Int64 | Week number of the most recent league report. |
| `settings_last_scored_leg` | Int64 | Most recent week (leg) of the season that has been scored. |
| `settings_league_average_match` | Int64 | Flag (1/0) for whether each team also plays a matchup against the league-average score every week. |
| `settings_leg` | Int64 | Current week (leg) of the league's season. |
| `settings_max_keepers` | Int64 | Maximum number of players each team may keep into the next season. |
| `settings_num_teams` | Int64 | Number of teams the league is configured for. |
| `settings_offseason_adds` | Int64 | Flag (1/0) for whether free-agent adds are allowed in the offseason. |
| `settings_pick_trading` | Int64 | Flag (1/0) for whether draft picks can be traded. |
| `settings_playoff_teams` | Int64 | Number of teams that qualify for the playoffs. |
| `settings_playoff_type` | Int64 | Integer code for the playoff bracket format. |
| `settings_playoff_week_start` | Int64 | Week of the season in which the playoffs begin. |
| `settings_reserve_allow_doubtful` | Int64 | Flag (1/0) for whether players listed as doubtful may be placed in reserve slots. |
| `settings_reserve_allow_out` | Int64 | Flag (1/0) for whether players listed as out may be placed in reserve slots. |
| `settings_reserve_allow_sus` | Int64 | Flag (1/0) for whether suspended players may be placed in reserve slots. |
| `settings_reserve_slots` | Int64 | Number of reserve (injured-reserve) roster slots per team. |
| `settings_start_week` | Int64 | Week of the season in which league scoring begins. |
| `settings_taxi_allow_vets` | Int64 | Flag (1/0) for whether non-rookie players may be stashed on the taxi squad. |
| `settings_taxi_deadline` | Int64 |  |
| `settings_taxi_slots` | Int64 | Number of taxi-squad roster slots per team. |
| `settings_taxi_years` | Int64 | Number of years of experience a player may have and still be eligible for the taxi squad. |
| `settings_trade_deadline` | Int64 | Last week of the season in which trades are allowed. |
| `settings_trade_review_days` | Int64 | Number of days a proposed trade stays under review before processing. |
| `settings_type` | Int64 | Integer code for the league type (e.g., 0 redraft, 1 keeper, 2 dynasty). |
| `settings_waiver_budget` | Int64 | Free-agent acquisition budget given to each team for waiver bids (e.g., 100). |
| `settings_waiver_clear_days` | Int64 | Number of days a dropped player stays on waivers before clearing. |
| `settings_waiver_day_of_week` | Int64 | Integer day of the week on which waivers process. |
| `settings_waiver_type` | Int64 | Integer code for the waiver system the league uses. |
| `settings_was_auto_archived` | Int64 | Flag (1/0) for whether the league was archived automatically. |
| `scoring_settings_sack` | Float64 | Fantasy points awarded to a team defense per sack. |
| `scoring_settings_qb_hit` | Float64 | Fantasy points awarded per quarterback hit. |
| `scoring_settings_fgm_40_49` | Float64 | Fantasy points per field goal made from 40-49 yards. |
| `scoring_settings_bonus_rec_yd_100` | Float64 | Bonus fantasy points for a 100-yard receiving game, the lower receiving-yardage bonus tier (scoring_settings_bonus_rec_yd_200 is the upper tier). |
| `scoring_settings_bonus_rush_yd_100` | Float64 | Bonus fantasy points for a game with 100 or more rushing yards. |
| `scoring_settings_pass_int` | Float64 | Fantasy points per interception thrown; typically negative. |
| `scoring_settings_pts_allow_0` | Float64 | Fantasy points awarded to a team defense that allows 0 points. |
| `scoring_settings_bonus_pass_yd_400` | Float64 | Bonus fantasy points for a game with 400 or more passing yards. |
| `scoring_settings_pass_2pt` | Float64 | Fantasy points per two-point conversion thrown. |
| `scoring_settings_blk_kick_ret_yd` | Float64 | Fantasy points per yard gained returning a blocked kick. |
| `scoring_settings_st_td` | Float64 | Fantasy points per special-teams touchdown. |
| `scoring_settings_sack_yd` | Float64 | Fantasy points per yard lost on sacks recorded by the defense. |
| `scoring_settings_pr_td` | Float64 | Fantasy points per punt-return touchdown. |
| `scoring_settings_rec_td` | Float64 | Fantasy points per receiving touchdown. |
| `scoring_settings_tkl_ast` | Float64 | Fantasy points per assisted tackle. |
| `scoring_settings_fgm_30_39` | Float64 | Fantasy points per field goal made from 30-39 yards. |
| `scoring_settings_kr_td` | Float64 | Fantasy points per kick-return touchdown. |
| `scoring_settings_xpmiss` | Float64 | Fantasy points per missed extra point; typically negative. |
| `scoring_settings_rush_td` | Float64 | Fantasy points per rushing touchdown. |
| `scoring_settings_fg_ret_yd` | Float64 | Fantasy points per yard gained returning a missed field goal. |
| `scoring_settings_idp_tkl` | Float64 | Fantasy points per tackle by an individual defensive player. |
| `scoring_settings_fgm` | Float64 | Fantasy points per field goal made, regardless of distance. |
| `scoring_settings_idp_blk` | Float64 | Fantasy points per blocked kick by an individual defensive player. |
| `scoring_settings_rec_2pt` | Float64 | Fantasy points per two-point conversion caught. |
| `scoring_settings_int_ret_yd` | Float64 | Fantasy points per interception-return yard. |
| `scoring_settings_idp_tkl_solo` | Float64 | Fantasy points per solo tackle by an individual defensive player. |
| `scoring_settings_pass_att` | Float64 | Fantasy points per pass attempt. |
| `scoring_settings_st_fum_rec` | Float64 | Fantasy points per special-teams fumble recovery. |
| `scoring_settings_ff` | Float64 | Fantasy points per forced fumble by a team defense. |
| `scoring_settings_idp_int` | Float64 | Fantasy points per interception by an individual defensive player. |
| `scoring_settings_fgmiss_30_39` | Float64 | Fantasy points per missed field goal from 30-39 yards; typically negative. |
| `scoring_settings_rec` | Float64 | Fantasy points per reception (the PPR value). |
| `scoring_settings_idp_safe` | Float64 | Fantasy points per safety by an individual defensive player. |
| `scoring_settings_pts_allow_14_20` | Float64 | Fantasy points awarded to a team defense that allows 14-20 points. |
| `scoring_settings_def_2pt` | Float64 | Fantasy points per defensive two-point return. |
| `scoring_settings_fgm_0_19` | Float64 | Fantasy points per field goal made from 0-19 yards. |
| `scoring_settings_int` | Float64 | Fantasy points per interception by a team defense. |
| `scoring_settings_def_st_fum_rec` | Float64 | Fantasy points per fumble recovery by the defense on special teams. |
| `scoring_settings_fum_lost` | Float64 | Fantasy points per fumble lost; typically negative. |
| `scoring_settings_pts_allow_1_6` | Float64 | Fantasy points awarded to a team defense that allows 1-6 points. |
| `scoring_settings_kr_yd` | Float64 | Fantasy points per kick-return yard. |
| `scoring_settings_fgmiss_20_29` | Float64 | Fantasy points per missed field goal from 20-29 yards; typically negative. |
| `scoring_settings_rush_att` | Float64 | Fantasy points per rushing attempt. |
| `scoring_settings_st_tkl_solo` | Float64 | Fantasy points per solo special-teams tackle. |
| `scoring_settings_idp_sack` | Float64 | Fantasy points per sack by an individual defensive player. |
| `scoring_settings_fgm_20_29` | Float64 | Fantasy points per field goal made from 20-29 yards. |
| `scoring_settings_pts_allow_21_27` | Float64 | Fantasy points awarded to a team defense that allows 21-27 points. |
| `scoring_settings_bonus_pass_yd_300` | Float64 | Bonus fantasy points for a game with 300 or more passing yards. |
| `scoring_settings_xpm` | Float64 | Fantasy points per extra point made. |
| `scoring_settings_pass_sack` | Float64 | Fantasy points per time the passer is sacked. |
| `scoring_settings_fgmiss_0_19` | Float64 | Fantasy points per missed field goal from 0-19 yards; typically negative. |
| `scoring_settings_pass_cmp` | Float64 | Fantasy points per completed pass. |
| `scoring_settings_tkl_loss` | Float64 | Fantasy points per tackle for loss. |
| `scoring_settings_rush_2pt` | Float64 | Fantasy points per two-point conversion rushed. |
| `scoring_settings_def_pass_def` | Float64 | Fantasy points per pass defended by a team defense. |
| `scoring_settings_fum_rec` | Float64 | Fantasy points per fumble recovery by a team defense. |
| `scoring_settings_idp_pass_def` | Float64 | Fantasy points per pass defended by an individual defensive player. |
| `scoring_settings_bonus_rec_yd_200` | Float64 | Bonus fantasy points for a game with 200 or more receiving yards. |
| `scoring_settings_def_st_td` | Float64 | Fantasy points per touchdown scored by the defense on special teams. |
| `scoring_settings_tkl` | Float64 | Fantasy points per tackle. |
| `scoring_settings_fgm_50p` | Float64 | Fantasy points per field goal made from 50 or more yards. |
| `scoring_settings_def_td` | Float64 | Fantasy points per defensive touchdown. |
| `scoring_settings_idp_fum_rec` | Float64 | Fantasy points per fumble recovery by an individual defensive player. |
| `scoring_settings_bonus_rush_yd_200` | Float64 | Bonus fantasy points for a game with 200 or more rushing yards. |
| `scoring_settings_safe` | Float64 | Fantasy points per safety by a team defense. |
| `scoring_settings_pass_yd` | Float64 | Fantasy points per passing yard (e.g., 0.04 equals one point per 25 yards). |
| `scoring_settings_blk_kick` | Float64 | Fantasy points per blocked kick by a team defense. |
| `scoring_settings_pass_td` | Float64 | Fantasy points per passing touchdown. |
| `scoring_settings_tkl_solo` | Float64 | Fantasy points per solo tackle. |
| `scoring_settings_rush_yd` | Float64 | Fantasy points per rushing yard (e.g., 0.1 equals one point per 10 yards). |
| `scoring_settings_pr_yd` | Float64 | Fantasy points per punt-return yard. |
| `scoring_settings_fum` | Float64 | Fantasy points per fumble, whether or not it is lost. |
| `scoring_settings_pts_allow_28_34` | Float64 | Fantasy points awarded to a team defense that allows 28-34 points. |
| `scoring_settings_pts_allow_35p` | Float64 | Fantasy points awarded to a team defense that allows 35 or more points. |
| `scoring_settings_rec_yd` | Float64 | Fantasy points per receiving yard (e.g., 0.1 equals one point per 10 yards). |
| `scoring_settings_fum_ret_yd` | Float64 | Fantasy points per fumble-return yard. |
| `scoring_settings_def_st_ff` | Float64 | Fantasy points per fumble forced by the defense on special teams. |
| `scoring_settings_pts_allow_7_13` | Float64 | Fantasy points awarded to a team defense that allows 7-13 points. |
| `scoring_settings_idp_ff` | Float64 | Fantasy points per forced fumble by an individual defensive player. |
| `scoring_settings_st_ff` | Float64 | Fantasy points per special-teams forced fumble. |
| `scoring_settings_idp_tkl_ast` | Float64 | Fantasy points per assisted tackle by an individual defensive player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_league-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_league-example}

```python
sleeper_league(league_id='289646328504385536')
```

## sleeper_matchups

Matchups for a week.

**Endpoint URL:** `GET https://api.sleeper.app/v1/league/{league_id}/matchups/{week}`

**Valid URL:** [https://api.sleeper.app/v1/league/289646328504385536/matchups/1](https://api.sleeper.app/v1/league/289646328504385536/matchups/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | league_id path parameter. |
| `week` | `week` |  | `Y` |  | week path parameter. |

### Returns {#sleeper_matchups-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `points` | Float64 | Fantasy points the roster scored in the week under the league's scoring settings. |
| `players` | String | Stringified list of Sleeper player ids on the roster for the week (starters and bench). |
| `roster_id` | String | Sleeper roster id of the fantasy team within the league (e.g., "1"), stored as text; it links the row to the league's rosters. |
| `custom_points` | String |  |
| `matchup_id` | String | Identifier of the head-to-head pairing for the week, stored as text (e.g., "2"); rosters sharing a matchup_id play each other that week. |
| `starters` | String | Stringified list of Sleeper player ids in the roster's starting lineup for the week (e.g., "421"). |
| `starters_points` | String | Stringified list of fantasy points scored by each starter in the week, in the same order as the starters list (e.g., "[10.04, 43.1, 9.6]"). |
| `players_points` | String | JSON-encoded object mapping each rostered Sleeper player id to the fantasy points that player scored in the week; team defenses are keyed by team abbreviation (e.g., "PHI"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_matchups-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_matchups-example}

```python
sleeper_matchups(league_id='289646328504385536', week='1')
```

## sleeper_players

All NFL players (large; fetch at most once per day). Most players have no gsis_id here; to join nflverse data use the sleeper_id of load_nfl_ff_playerids().

**Endpoint URL:** `GET https://api.sleeper.app/v1/players/nfl`

**Valid URL:** [https://api.sleeper.app/v1/players/nfl](https://api.sleeper.app/v1/players/nfl)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#sleeper_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Player id in the source's own namespace, as a string. |
| `weight` | String | Player's weight as the source lists it (pounds for US sources). |
| `birth_state` | String | State or region of birth, where the source lists it. |
| `birth_country` | String | Country of birth, where the source lists it. |
| `team_abbr` | String | Abbreviation of the player's current team; null for a free agent or retired player. |
| `rotoworld_id` | String | Rotoworld player id, as a string. |
| `news_updated` | String | When the latest news on the player was updated, as Unix epoch milliseconds in text; null when there is none. |
| `sportradar_id` | String | Sportradar player id (a UUID). |
| `team_changed_at` | String |  |
| `team` | String | Current team of the player as the source ships it (a nested team object, stringified, or a team code). |
| `depth_chart_position` | String | Position slot on the team depth chart, where the source lists it. |
| `swish_id` | String | Swish Analytics player id, as a string. |
| `active` | Boolean | Whether the player record is active with the source (e.g. on a current roster). |
| `last_name` | String | Player's last name as the source lists it. |
| `injury_body_part` | String |  |
| `practice_participation` | String |  |
| `injury_status` | String | Current injury designation (e.g. 'Questionable', 'Out'); null when healthy or unknown. |
| `college` | String | College the player attended, as the source lists it. |
| `search_first_name` | String | Player's first name in lowercase, as a normalized form for searching. |
| `rotowire_id` | String | RotoWire player id, as a string. |
| `injury_notes` | String |  |
| `search_full_name` | String | Player's full name in lowercase with the spaces removed, as a normalized form for searching, such as gjkinne. |
| `gsis_id` | String | NFL GSIS player id (e.g. '00-0035057'). Null for about two thirds of players, active ones included, so join nflverse data through the sleeper_id of load_nfl_ff_playerids() instead. |
| `years_exp` | Int64 | Years of professional experience. |
| `status` | String | Player status as the source lists it (e.g. 'Active', 'Inactive'). |
| `pandascore_id` | String |  |
| `number` | Int64 | Jersey number as the source lists it. |
| `injury_start_date` | String |  |
| `metadata` | String |  |
| `height` | String | Player's height as the source encodes it (PFF uses feet and inches without a separator, 602 = 6'02"; others use inches or centimeters). |
| `search_rank` | Int64 | Player's rank in Sleeper's search order; 9999999 on the captured players, all inactive. |
| `fantasy_data_id` | String | FantasyData player id, as a string. |
| `espn_id` | String | ESPN athlete id, as a string. |
| `sport` | String | Sport code for the player record, in lowercase, such as nfl. |
| `search_last_name` | String | Player's last name in lowercase, as a normalized form for searching. |
| `competitions` | String |  |
| `hashtag` | String | Hashtag for the player built from the lowercase full name, league, team code and jersey number, such as #gjkinne-NFL-FA-2. |
| `stats_id` | String | STATS (Stats Perform) player id, as a string. |
| `practice_description` | String |  |
| `oddsjam_id` | String | Player's id at OddsJam; null for most players. |
| `full_name` | String | Player's full name as the source lists it. |
| `fantasy_positions` | String | Fantasy football positions listed for the player, as a JSON-stringified array of position abbreviations. |
| `age` | Int64 | Player's age in years at capture (string), where the source lists it. |
| `first_name` | String | Player's first name as the source lists it. |
| `player_shard` | String |  |
| `position` | String | Position abbreviation as the source lists it (e.g. QB, WR). |
| `high_school` | String | High school the player attended, with its state in parentheses where the source lists it (e.g. 'Killian (FL)'). |
| `birth_city` | String | City of birth, where the source lists it. |
| `yahoo_id` | String | Yahoo player id, as a string. |
| `depth_chart_order` | String |  |
| `birth_date` | String | Player's date of birth (YYYY-MM-DD), where the source lists it. |
| `kalshi_id` | String |  |
| `opta_id` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_players-example}

```python
sleeper_players()
```

## sleeper_rosters

Rosters in a league.

**Endpoint URL:** `GET https://api.sleeper.app/v1/league/{league_id}/rosters`

**Valid URL:** [https://api.sleeper.app/v1/league/289646328504385536/rosters](https://api.sleeper.app/v1/league/289646328504385536/rosters)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | league_id path parameter. |

### Returns {#sleeper_rosters-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `co_owners` | String | Stringified list of Sleeper user ids who co-manage the roster alongside the owner; null when the roster has no co-owners. |
| `keepers` | String | Stringified list of Sleeper player ids designated as keepers on the roster; null when none are set. |
| `league_id` | String | Sleeper league id the roster belongs to, as a string. |
| `metadata` | String | JSON-encoded roster metadata object: manager-set player nicknames under p_nick_<player id> keys (a team abbreviation for a defense, e.g. p_nick_LAR), notification toggles such as allow_pn_news, and on some rosters league fields such as league_name and league_description. |
| `owner_id` | String | Sleeper user id of the manager who owns the roster, as a string (e.g., "189140835533586432"). |
| `player_map` | String |  |
| `players` | String | Stringified list of Sleeper player ids on the roster (starters, bench and reserve). |
| `reserve` | String | Stringified list of Sleeper player ids placed in the roster's reserve (IR) slots; null when the slots are empty. |
| `roster_id` | String | Roster number within the league, an integer slot that starts at 1 and is stored as text. |
| `starters` | String | Stringified list of Sleeper player ids in the roster's starting lineup. |
| `taxi` | String | Stringified list of Sleeper player ids on the roster's taxi squad; null when the league has no taxi squad or it is empty. |
| `settings_fpts` | Int64 | Whole-number part of the fantasy points the roster has scored this season; combine with settings_fpts_decimal for the full total. |
| `settings_fpts_against` | Int64 | Whole-number part of the fantasy points scored against the roster this season; combine with settings_fpts_against_decimal for the full total. |
| `settings_fpts_against_decimal` | Int64 | Fractional part of the points scored against the roster, in hundredths (e.g., 36 means .36). |
| `settings_fpts_decimal` | Int64 | Fractional part of the roster's fantasy points scored, in hundredths (e.g., 6 means .06). |
| `settings_losses` | Int64 | Number of matchups the roster has lost this season. |
| `settings_ppts` | Int64 | Whole-number part of the roster's potential (max possible) fantasy points, i.e. the score from an optimal lineup; combine with settings_ppts_decimal for the full total. |
| `settings_ppts_decimal` | Int64 | Fractional part of the roster's potential fantasy points, in hundredths (e.g., 42 means .42). |
| `settings_ties` | Int64 | Number of matchups the roster has tied this season. |
| `settings_total_moves` | Int64 | Count of roster moves the manager has made, such as adds, drops and trades. |
| `settings_waiver_budget_used` | Int64 | Amount of the free-agent acquisition budget (FAAB) the roster has spent, in budget dollars. |
| `settings_waiver_position` | Int64 | Roster's current position in the waiver priority order, where 1 claims first. |
| `settings_wins` | Int64 | Number of matchups the roster has won this season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_rosters-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_rosters-example}

```python
sleeper_rosters(league_id='289646328504385536')
```

## sleeper_state

Current NFL week and season state.

**Endpoint URL:** `GET https://api.sleeper.app/v1/state/nfl`

**Valid URL:** [https://api.sleeper.app/v1/state/nfl](https://api.sleeper.app/v1/state/nfl)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#sleeper_state-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `week` | Int64 | Current week of the season. |
| `leg` | Int64 | Week number of the season type; the same as `week` in the capture (5). |
| `season` | String | Season year, such as `2018`. |
| `season_type` | String | Part of the season, such as `regular`. |
| `league_season` | String | Season the Sleeper league year currently points at, as a string (e.g. '2026'). |
| `previous_season` | String | Season before the current Sleeper season, as a string (e.g., '2025'). |
| `season_start_date` | String | First day of the current Sleeper season (YYYY-MM-DD). |
| `display_week` | Int64 | Week number Sleeper displays for the current state, which may differ from the week column (e.g., 4 while week is 5). |
| `league_create_season` | String | Season that newly created Sleeper leagues are assigned to, as a string (e.g., '2026'). |
| `season_has_scores` | Boolean | Whether the current season has scores recorded, as a boolean. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_state-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_state-example}

```python
sleeper_state()
```

## sleeper_traded_picks

Traded draft picks.

**Endpoint URL:** `GET https://api.sleeper.app/v1/league/{league_id}/traded_picks`

**Valid URL:** [https://api.sleeper.app/v1/league/289646328504385536/traded_picks](https://api.sleeper.app/v1/league/289646328504385536/traded_picks)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | league_id path parameter. |

### Returns {#sleeper_traded_picks-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `round` | Int64 | Draft round of the traded pick. |
| `season` | String | Season of the draft the pick belongs to. |
| `roster_id` | String | Roster id of the team the draft pick originally belongs to within the league (e.g., "2"). |
| `owner_id` | String | Roster id of the team that currently holds the traded draft pick (e.g., "3"). This is a roster id, not a user id. |
| `previous_owner_id` | String | Roster id of the team that held the draft pick immediately before the latest trade (e.g., "2"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_traded_picks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_traded_picks-example}

```python
sleeper_traded_picks(league_id='289646328504385536')
```

## sleeper_transactions

Transactions for a week.

**Endpoint URL:** `GET https://api.sleeper.app/v1/league/{league_id}/transactions/{week}`

**Valid URL:** [https://api.sleeper.app/v1/league/289646328504385536/transactions/1](https://api.sleeper.app/v1/league/289646328504385536/transactions/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | league_id path parameter. |
| `week` | `week` |  | `Y` |  | week path parameter. |

### Returns {#sleeper_transactions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `status` | String | Transaction status (e.g. 'complete', 'failed'). |
| `type` | String | Transaction type (e.g. 'waiver', 'free_agent', 'trade'). |
| `created` | Int64 | Time the transaction was created, as epoch milliseconds (e.g., 1536735185478). |
| `leg` | Int64 | Leg of the season the transaction belongs to, as an integer; in Sleeper this is typically the week number (e.g., 1). |
| `draft_picks` | String | JSON-encoded list of the draft picks involved in the transaction. |
| `creator` | String | Sleeper user id of the user who created the transaction, as a string (e.g., "457511950237696"). |
| `transaction_id` | String | Sleeper transaction id, as a string. |
| `adds` | String | JSON-encoded object mapping each added player id to the roster id that receives that player (e.g., {"3204": 2}). |
| `consenter_ids` | String | JSON-encoded list of the roster ids that consented to the transaction. |
| `drops` | String | JSON object of the players dropped, each player_id with the roster_id that dropped the player. |
| `roster_ids` | String | JSON-encoded list of the roster ids involved in the transaction. |
| `status_updated` | Int64 | Time the transaction's status was last updated, as epoch milliseconds (e.g., 1536735860334). |
| `waiver_budget` | String |  |
| `metadata_notes` | String | Explanatory note attached to the transaction, such as the reason a waiver claim failed (e.g., "Unfortunately, your roster will have too many players after this transaction."). |
| `settings_waiver_bid` | Int64 | Waiver budget (FAAB) amount bid on the claim (e.g., 0). |
| `settings_priority` | Int64 | Waiver priority attached to the claim (e.g., 1). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_transactions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_transactions-example}

```python
sleeper_transactions(league_id='289646328504385536', week='1')
```

## sleeper_trending_adds

Trending adds (lookback_hours, limit).

**Endpoint URL:** `GET https://api.sleeper.app/v1/players/nfl/trending/add`

**Valid URL:** [https://api.sleeper.app/v1/players/nfl/trending/add](https://api.sleeper.app/v1/players/nfl/trending/add)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `lookback_hours` | `lookback_hours` |  |  | `Y` | Hours to look back (default 24). |
| `limit` | `limit` |  |  | `Y` | Number of players (default 25). |

### Returns {#sleeper_trending_adds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `count` | Int64 | Number of Sleeper leagues that added the player over the lookback window. |
| `player_id` | String | Sleeper player id; joins to `sleeper_players`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_trending_adds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_trending_adds-example}

```python
sleeper_trending_adds()
```

## sleeper_user

Look up a user by username or id.

**Endpoint URL:** `GET https://api.sleeper.app/v1/user/{username}`

**Valid URL:** [https://api.sleeper.app/v1/user/457511950237696](https://api.sleeper.app/v1/user/457511950237696)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `username` | `username` |  | `Y` |  | username path parameter. |

### Returns {#sleeper_user-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `avatar` | String | Avatar image identifier for the user, a 32-character hex hash (e.g., "39efe65a68f654b055349b745dd6f524"). |
| `cookies` | String |  |
| `created` | String |  |
| `currencies` | String |  |
| `data_updated` | String |  |
| `deleted` | String |  |
| `display_name` | String | The user's display name. |
| `email` | String |  |
| `is_bot` | String | Flag marking whether the account is a bot account; null when the public user lookup omits it. |
| `metadata` | String |  |
| `notifications` | String |  |
| `pending` | String |  |
| `phone` | String |  |
| `real_name` | String |  |
| `solicitable` | String |  |
| `summoner_name` | String |  |
| `summoner_region` | String |  |
| `token` | String |  |
| `user_id` | String | Numeric user identifier carried as a string (e.g., "457511950237696"). |
| `username` | String | Account handle of the user, which can be used to look the user up (e.g., "2ksports"). It is distinct from the display name. |
| `verification` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_user-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_user-example}

```python
sleeper_user(username='457511950237696')
```

## sleeper_user_leagues

Leagues a user is in for a season.

**Endpoint URL:** `GET https://api.sleeper.app/v1/user/{user_id}/leagues/nfl/{season}`

**Valid URL:** [https://api.sleeper.app/v1/user/457511950237696/leagues/nfl/2018](https://api.sleeper.app/v1/user/457511950237696/leagues/nfl/2018)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `user_id` | `user_id` |  | `Y` |  | user_id path parameter. |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#sleeper_user_leagues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `last_pinned_message_id` | String | Sleeper id of the message most recently pinned in the league chat, as a string. |
| `season` | String | Season year, such as `2018`. |
| `group_id` | String | Sleeper league-group id when the league belongs to a group; null otherwise. |
| `loser_bracket_id` | String | Sleeper id of the league's losers (consolation) playoff bracket. |
| `last_author_display_name` | String | Display name of the user who posted the most recent league chat message. |
| `total_rosters` | Int64 | Number of rosters (teams) in the league (e.g., 12). |
| `last_message_id` | String | Sleeper id of the most recent message in the league chat, as a string. |
| `draft_id` | String | Sleeper draft id of the league's draft, as a string. |
| `previous_league_id` | String | Sleeper league id of the prior season's league this one continues from; null when there is none. |
| `sport` | String | Sport the league plays (e.g., "nfl"). |
| `bracket_id` | String | Sleeper id of the league's winners playoff bracket. |
| `bracket_overrides_id` | String | Id of any manual overrides applied to the winners playoff bracket; null when none. |
| `last_message_text_map` | String |  |
| `status` | String | League status (e.g. 'pre_draft', 'drafting', 'in_season', 'complete'). |
| `last_message_attachment` | String |  |
| `display_order` | Int64 | Position of the bracket slot within its round, controlling top-to-bottom rendering. |
| `league_id` | String | Sleeper league id, as a string. |
| `last_author_is_bot` | String | Flag marking whether the most recent league chat message came from a bot; often null. |
| `name` | String | Name of the fantasy league. |
| `company_id` | String |  |
| `last_author_id` | String | Sleeper user id of the author of the most recent league chat message, as a string. |
| `roster_positions` | String | Roster slots in the league's lineup setup, as a JSON array string of position codes with one entry per slot. |
| `last_message_time` | Int64 | Time of the most recent league chat message, as Unix epoch milliseconds. |
| `last_read_id` | String | Sleeper id of the last league chat message marked as read, as a string. |
| `loser_bracket_overrides_id` | String | Id of any manual overrides applied to the losers bracket; null when none. |
| `last_author_avatar` | String | Avatar image hash of the author of the most recent league chat message. |
| `last_transaction_id` | String | Sleeper id of the league's most recent transaction (trade, waiver or free-agent move). |
| `shard` | Int64 | Sleeper backend shard number assigned to the league. |
| `avatar` | String | Avatar image hash of the league. |
| `season_type` | String | Part of the season, such as `regular`. |
| `metadata_trophy_winner` | String | Trophy artwork key awarded to the league champion (e.g., "winner5"). |
| `metadata_trophy_winner_background` | String | Background artwork key for the champion's trophy display (e.g., "fireworks"). |
| `metadata_trophy_winner_banner_text` | String | Banner text shown on the champion's trophy (e.g., "CHAMPION"). |
| `settings_bench_lock` | Int64 | Flag (1/0) for whether bench players lock once their games start. |
| `settings_daily_waivers` | Int64 | Flag (1/0) for whether waivers process daily rather than weekly. |
| `settings_daily_waivers_hour` | Int64 | Hour of the day at which daily waivers process. |
| `settings_draft_rounds` | Int64 | Number of rounds in the league draft. |
| `settings_last_report` | Int64 | Week number of the most recent league report. |
| `settings_last_scored_leg` | Int64 | Most recent week (leg) for which matchups have been scored. |
| `settings_league_average_match` | Int64 | Flag (1/0) for whether each team also plays a matchup against the league-average score. |
| `settings_leg` | Int64 | Current week (leg) of the league season. |
| `settings_max_keepers` | Int64 | Maximum number of players each team may keep between seasons. |
| `settings_num_teams` | Int64 | Number of teams configured for the league. |
| `settings_offseason_adds` | Int64 | Flag (1/0) for whether players can be added during the offseason. |
| `settings_pick_trading` | Int64 | Flag (1/0) for whether draft picks can be traded. |
| `settings_playoff_teams` | Int64 | Number of teams that qualify for the playoffs. |
| `settings_playoff_week_start` | Int64 | Week in which the league playoffs begin. |
| `settings_reserve_allow_doubtful` | Int64 | Flag (1/0) for whether players listed as doubtful may occupy reserve slots. |
| `settings_reserve_allow_out` | Int64 | Flag (1/0) for whether players listed as out may occupy reserve slots. |
| `settings_reserve_allow_sus` | Int64 | Flag (1/0) for whether suspended players may occupy reserve slots. |
| `settings_reserve_slots` | Int64 | Number of reserve (injured) roster slots per team. |
| `settings_start_week` | Int64 | Week in which the league's season begins. |
| `settings_taxi_allow_vets` | Int64 | Flag (1/0) for whether veteran players may be placed on the taxi squad. |
| `settings_taxi_deadline` | Int64 |  |
| `settings_taxi_slots` | Int64 | Number of taxi squad roster slots per team. |
| `settings_taxi_years` | Int64 | Number of years of experience a player may have and still be eligible for the taxi squad. |
| `settings_trade_deadline` | Int64 | Last week in which trades are allowed. |
| `settings_trade_review_days` | Int64 | Number of days a pending trade is held for review before processing. |
| `settings_type` | Int64 | Integer code for the league type (e.g., 0 redraft, 1 keeper, 2 dynasty). |
| `settings_waiver_budget` | Int64 | Free-agent acquisition budget each team starts with (e.g., 100). |
| `settings_waiver_clear_days` | Int64 | Number of days a player stays on waivers before clearing. |
| `settings_waiver_day_of_week` | Int64 | Integer day of the week on which waivers process. |
| `settings_waiver_type` | Int64 | Integer code for the waiver system the league uses. |
| `settings_was_auto_archived` | Int64 | Flag (1/0) for whether the league was automatically archived. |
| `scoring_settings_sack` | Float64 | Fantasy points awarded per sack by a team defense. |
| `scoring_settings_fgm_40_49` | Float64 | Fantasy points awarded per made field goal of 40-49 yards. |
| `scoring_settings_bonus_rec_te` | Float64 | Bonus fantasy points awarded per reception by a tight end. |
| `scoring_settings_fgm_yds` | Float64 | Fantasy points awarded per yard of made field goals. |
| `scoring_settings_pass_int` | Float64 | Fantasy points awarded per interception thrown, typically negative (e.g., -1.0). |
| `scoring_settings_pts_allow_0` | Float64 | Fantasy points awarded to a team defense that allows 0 points. |
| `scoring_settings_pass_2pt` | Float64 | Fantasy points awarded per successful two-point conversion pass. |
| `scoring_settings_st_td` | Float64 | Fantasy points awarded per special teams touchdown. |
| `scoring_settings_fgm_yds_over_30` | Float64 | Fantasy points awarded per yard of a made field goal beyond 30 yards. |
| `scoring_settings_rec_td` | Float64 | Fantasy points awarded per receiving touchdown. |
| `scoring_settings_fgm_30_39` | Float64 | Fantasy points awarded per made field goal of 30-39 yards. |
| `scoring_settings_xpmiss` | Float64 | Fantasy points awarded per missed extra point, typically negative. |
| `scoring_settings_rush_td` | Float64 | Fantasy points awarded per rushing touchdown. |
| `scoring_settings_fgm` | Float64 | Fantasy points awarded per made field goal regardless of distance. |
| `scoring_settings_rec_2pt` | Float64 | Fantasy points awarded per successful two-point conversion reception. |
| `scoring_settings_rush_fd` | Float64 | Fantasy points awarded per rushing first down. |
| `scoring_settings_st_fum_rec` | Float64 | Fantasy points awarded per special teams fumble recovery. |
| `scoring_settings_fgmiss` | Float64 | Fantasy points awarded per missed field goal regardless of distance. |
| `scoring_settings_ff` | Float64 | Fantasy points awarded per forced fumble by a team defense. |
| `scoring_settings_fgmiss_30_39` | Float64 | Fantasy points awarded per missed field goal of 30-39 yards, typically negative. |
| `scoring_settings_rec` | Float64 | Fantasy points awarded per reception (0 for non-PPR scoring). |
| `scoring_settings_pts_allow_14_20` | Float64 | Fantasy points awarded to a team defense that allows 14-20 points. |
| `scoring_settings_fgm_0_19` | Float64 | Fantasy points awarded per made field goal of 0-19 yards. |
| `scoring_settings_int` | Float64 | Fantasy points awarded per interception made by a team defense. |
| `scoring_settings_def_st_fum_rec` | Float64 | Fantasy points awarded per fumble recovery by a team defense on special teams. |
| `scoring_settings_fum_lost` | Float64 | Fantasy points awarded per fumble lost, typically negative (e.g., -2.0). |
| `scoring_settings_pts_allow_1_6` | Float64 | Fantasy points awarded to a team defense that allows 1-6 points. |
| `scoring_settings_rec_fd` | Float64 | Fantasy points awarded per receiving first down. |
| `scoring_settings_fgmiss_20_29` | Float64 | Fantasy points awarded per missed field goal of 20-29 yards, typically negative. |
| `scoring_settings_fgm_20_29` | Float64 | Fantasy points awarded per made field goal of 20-29 yards. |
| `scoring_settings_pts_allow_21_27` | Float64 | Fantasy points awarded to a team defense that allows 21-27 points. |
| `scoring_settings_bonus_rec_wr` | Float64 | Bonus fantasy points awarded per reception by a wide receiver. |
| `scoring_settings_xpm` | Float64 | Fantasy points awarded per made extra point. |
| `scoring_settings_fgmiss_0_19` | Float64 | Fantasy points awarded per missed field goal of 0-19 yards, typically negative. |
| `scoring_settings_rush_2pt` | Float64 | Fantasy points awarded per successful two-point conversion rush. |
| `scoring_settings_fum_rec` | Float64 | Fantasy points awarded per fumble recovery by a team defense. |
| `scoring_settings_def_st_td` | Float64 | Fantasy points awarded per special teams touchdown scored by a team defense. |
| `scoring_settings_fgm_50p` | Float64 | Fantasy points awarded per made field goal of 50 or more yards. |
| `scoring_settings_def_td` | Float64 | Fantasy points awarded per defensive touchdown. |
| `scoring_settings_safe` | Float64 | Fantasy points awarded per safety recorded by a team defense. |
| `scoring_settings_pass_yd` | Float64 | Fantasy points awarded per passing yard (e.g., 0.04, one point per 25 yards). |
| `scoring_settings_fgmiss_40_49` | Float64 | Fantasy points awarded per missed field goal of 40-49 yards, typically negative. |
| `scoring_settings_blk_kick` | Float64 | Fantasy points awarded per blocked kick by a team defense. |
| `scoring_settings_pass_td` | Float64 | Fantasy points awarded per passing touchdown. |
| `scoring_settings_rush_yd` | Float64 | Fantasy points awarded per rushing yard (e.g., 0.1, one point per 10 yards). |
| `scoring_settings_fum` | Float64 | Fantasy points awarded per fumble, whether or not it is lost. |
| `scoring_settings_pts_allow_28_34` | Float64 | Fantasy points awarded to a team defense that allows 28-34 points. |
| `scoring_settings_pts_allow_35p` | Float64 | Fantasy points awarded to a team defense that allows 35 or more points. |
| `scoring_settings_rec_yd` | Float64 | Fantasy points awarded per receiving yard (e.g., 0.1, one point per 10 yards). |
| `scoring_settings_def_st_ff` | Float64 | Fantasy points awarded per forced fumble by a team defense on special teams. |
| `scoring_settings_pts_allow_7_13` | Float64 | Fantasy points awarded to a team defense that allows 7-13 points. |
| `scoring_settings_st_ff` | Float64 | Fantasy points awarded per special teams forced fumble. |
| `metadata_trophy_loser` | String | Trophy artwork key given to the league's last-place finisher (e.g., "loser4"). |
| `metadata_trophy_loser_background` | String | Background artwork key for the last-place trophy display (e.g., "flag"). |
| `metadata_trophy_loser_banner_text` | String | Banner text shown on the last-place trophy, set by the league. |
| `settings_playoff_type` | Int64 | Integer code for the playoff bracket format. |
| `scoring_settings_qb_hit` | Float64 | Fantasy points awarded per quarterback hit. |
| `scoring_settings_bonus_rec_yd_100` | Float64 | Bonus fantasy points for a game with 100+ receiving yards. |
| `scoring_settings_bonus_rush_yd_100` | Float64 | Bonus fantasy points for a game with 100+ rushing yards. |
| `scoring_settings_bonus_pass_yd_400` | Float64 | Bonus fantasy points for a game with 400+ passing yards. |
| `scoring_settings_blk_kick_ret_yd` | Float64 | Fantasy points awarded per yard gained on a blocked kick return. |
| `scoring_settings_sack_yd` | Float64 | Fantasy points awarded per yard lost by the opposing offense on sacks. |
| `scoring_settings_pr_td` | Float64 | Fantasy points awarded per punt return touchdown. |
| `scoring_settings_tkl_ast` | Float64 | Fantasy points awarded per assisted tackle. |
| `scoring_settings_kr_td` | Float64 | Fantasy points awarded per kickoff return touchdown. |
| `scoring_settings_fg_ret_yd` | Float64 | Fantasy points awarded per yard of missed field goal returns. |
| `scoring_settings_idp_tkl` | Float64 | Fantasy points awarded per tackle by an individual defensive player. |
| `scoring_settings_idp_blk` | Float64 | Fantasy points awarded per blocked kick by an individual defensive player. |
| `scoring_settings_int_ret_yd` | Float64 | Fantasy points awarded per interception return yard. |
| `scoring_settings_idp_tkl_solo` | Float64 | Fantasy points awarded per solo tackle by an individual defensive player. |
| `scoring_settings_pass_att` | Float64 | Fantasy points awarded per pass attempt. |
| `scoring_settings_idp_int` | Float64 | Fantasy points awarded per interception by an individual defensive player. |
| `scoring_settings_idp_safe` | Float64 | Fantasy points awarded per safety by an individual defensive player. |
| `scoring_settings_def_2pt` | Float64 | Fantasy points awarded per defensive two-point conversion return. |
| `scoring_settings_kr_yd` | Float64 | Fantasy points awarded per kickoff return yard. |
| `scoring_settings_rush_att` | Float64 | Fantasy points awarded per rushing attempt. |
| `scoring_settings_st_tkl_solo` | Float64 | Fantasy points awarded per solo special teams tackle. |
| `scoring_settings_idp_sack` | Float64 | Fantasy points awarded per sack by an individual defensive player. |
| `scoring_settings_bonus_pass_yd_300` | Float64 | Bonus fantasy points for a game with 300+ passing yards. |
| `scoring_settings_pass_sack` | Float64 | Fantasy points awarded per time the passer is sacked. |
| `scoring_settings_pass_cmp` | Float64 | Fantasy points awarded per pass completion. |
| `scoring_settings_tkl_loss` | Float64 | Fantasy points awarded per tackle for loss. |
| `scoring_settings_def_pass_def` | Float64 | Fantasy points awarded per pass defended by a team defense. |
| `scoring_settings_idp_pass_def` | Float64 | Fantasy points awarded per pass defended by an individual defensive player. |
| `scoring_settings_bonus_rec_yd_200` | Float64 | Bonus fantasy points for a game with 200+ receiving yards. |
| `scoring_settings_tkl` | Float64 | Fantasy points awarded per tackle. |
| `scoring_settings_idp_fum_rec` | Float64 | Fantasy points awarded per fumble recovery by an individual defensive player. |
| `scoring_settings_bonus_rush_yd_200` | Float64 | Bonus fantasy points for a game with 200+ rushing yards. |
| `scoring_settings_tkl_solo` | Float64 | Fantasy points awarded per solo tackle. |
| `scoring_settings_pr_yd` | Float64 | Fantasy points awarded per punt return yard. |
| `scoring_settings_fum_ret_yd` | Float64 | Fantasy points awarded per fumble return yard. |
| `scoring_settings_idp_ff` | Float64 | Fantasy points awarded per forced fumble by an individual defensive player. |
| `scoring_settings_idp_tkl_ast` | Float64 | Fantasy points awarded per assisted tackle by an individual defensive player. |
| `metadata` | Float64 |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_user_leagues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_user_leagues-example}

```python
sleeper_user_leagues(season='2018', user_id='457511950237696')
```

## sleeper_users

Users in a league.

**Endpoint URL:** `GET https://api.sleeper.app/v1/league/{league_id}/users`

**Valid URL:** [https://api.sleeper.app/v1/league/289646328504385536/users](https://api.sleeper.app/v1/league/289646328504385536/users)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | league_id path parameter. |

### Returns {#sleeper_users-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `avatar` | String | Sleeper avatar id for the user's profile image, as a hex hash string (e.g., "cc12ec49965eb7856f84d71cf85306af"). |
| `display_name` | String | The user's display name. |
| `is_bot` | String | Whether the user is a bot account rather than a person; null when not flagged as a bot. |
| `is_owner` | Boolean | Whether the user is flagged as an owner of the league. |
| `league_id` | String | Sleeper league id the user belongs to, as a string. |
| `settings` | String |  |
| `user_id` | String | Sleeper user id of the league member, as a numeric string. |
| `metadata_allow_pn` | String | User's push-notification toggle for the league, as "on" or "off". |
| `metadata_mascot_item_type_id_leg_16` | String | Item-type id of the mascot the user selected for leg (week) 16 (e.g., "dawg-pound"). |
| `metadata_mascot_item_type_id_leg_17` | String | Item-type id of the mascot the user selected for leg (week) 17 (e.g., "dawg-pound"). |
| `metadata_mention_pn` | String | Setting for push notifications when the user is mentioned in this league, e.g. "on". |
| `metadata_player_nickname_update` | String | User's notification toggle for player nickname updates in the league, as "on" or "off". |
| `metadata_team_name` | String | Custom team name the user set for their team in this league (e.g., "Giant Dolphins"). |
| `metadata_team_name_update` | String | User's notification toggle for team-name changes in the league, as "on" or "off". |
| `metadata_transaction_commissioner` | String | User's notification toggle for commissioner transactions in the league, as "on" or "off". |
| `metadata_transaction_free_agent` | String | User's notification toggle for free-agent transactions in the league, as "on" or "off". |
| `metadata_transaction_trade` | String | User's notification toggle for trade transactions in the league, as "on" or "off". |
| `metadata_transaction_waiver` | String | User's notification toggle for waiver transactions in the league, as "on" or "off". |
| `metadata_user_message_pn` | String | User's push-notification toggle for user messages, as "on" or "off". |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_users-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_users-example}

```python
sleeper_users(league_id='289646328504385536')
```

## sleeper_winners_bracket

Playoff bracket.

**Endpoint URL:** `GET https://api.sleeper.app/v1/league/{league_id}/winners_bracket`

**Valid URL:** [https://api.sleeper.app/v1/league/289646328504385536/winners_bracket](https://api.sleeper.app/v1/league/289646328504385536/winners_bracket)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | league_id path parameter. |

### Returns {#sleeper_winners_bracket-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `m` | Int64 | Matchup id within the bracket round. |
| `r` | Int64 | Playoff round number of the bracket matchup (1 = first round). |
| `l` | Int64 | Roster id of the matchup loser; null until played. |
| `w` | Int64 | Roster id of the matchup winner; null until played. |
| `t1` | Int64 | Roster id of the first team in the bracket matchup. |
| `t2` | Int64 | Roster id of the second team in the bracket matchup. |
| `t2_from_w` | Int64 | Matchup id (`m`) of the earlier bracket matchup whose winner fills the `t2` slot; null when the slot is not fed by a matchup winner. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sleeper_winners_bracket-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The Sleeper API returned 404 (unknown user, league or draft id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sleeper_winners_bracket-example}

```python
sleeper_winners_bracket(league_id='289646328504385536')
```
