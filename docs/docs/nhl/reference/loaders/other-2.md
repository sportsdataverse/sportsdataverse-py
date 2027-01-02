---
title: "NHL dataset loaders — Other: nhl_event–minor_hockey"
sidebar_label: "Other: nhl_event–minor_hockey"
sidebar_position: 6
description: "NHL dataset loaders — Other: nhl_event–minor_hockey — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NHL dataset loaders — Other: nhl_event–minor_hockey

## load_nhl_event_odds

Release: [espn_nhl_event_odds](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nhl_event_odds) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nhl_event_odds/event_odds_{season}.parquet`

:::caution[Coverage]
ESPN's NHL pregame betting lines as captured daily: one row per (snapshot day, game, sportsbook) with the moneyline, puck line and total, each as opened and as it stood at the snapshot. Every line so far is DraftKings'. A game still to be played repeats on every as_of_date. Snapshots start on December 16, 2026 and are only added to: ESPN serves no history. seasons is the END year, so 2027 is the 2026-27 season and the first one published; the file has no season column.
:::

### Returns {#load_nhl_event_odds-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). A game still to be played repeats on every snapshot, so filter to one as_of_date, or keep the last one per event_id, before counting games. |
| `league` | String | League code ("nhl" on every row). |
| `event_id` | Int64 | ESPN event (game) id (Int64). |
| `event_date` | Datetime(time_unit='us', time_zone='UTC') | Scheduled start of the game (UTC). |
| `status_state` | String | State of the game at the snapshot; "pre" (not started) on every row so far. |
| `provider_id` | Int64 | ESPN id of the sportsbook (Int64; 100 = DraftKings). |
| `provider_name` | String | Name of the sportsbook; ESPN writes the same book as both "DraftKings" and "Draft Kings", so group on provider_id. |
| `details` | String | ESPN's short text of the line, naming the favorite (e.g. "FLA -125"). |
| `spread` | Float64 | Current puck line from the home team's side, in goals: negative when the home team is favored. |
| `over_under` | Float64 | Current over/under line for the total goals. |
| `home_team_id` | Int64 | ESPN team id of the home team (Int64). |
| `away_team_id` | Int64 | ESPN team id of the away team (Int64). |
| `home_favorite` | Boolean | ESPN's flag that the home team is the favorite. |
| `away_favorite` | Boolean | ESPN's flag that the away team is the favorite. |
| `home_moneyline_open` | Int64 | American moneyline price on the home team when the book opened the game (Int64). |
| `home_moneyline_close` | Int64 | American moneyline price on the home team at the snapshot (Int64). ESPN calls the latest price the close, also before the game starts. |
| `away_moneyline_open` | Int64 | American moneyline price on the away team when the book opened the game (Int64). |
| `away_moneyline_close` | Int64 | American moneyline price on the away team at the snapshot (Int64). ESPN calls the latest price the close, also before the game starts. |
| `home_spread_open` | Float64 | Opening puck line from the home team's side, in goals; negative when the home team was favored. |
| `home_spread_close` | Float64 | Puck line at the snapshot from the home team's side, in goals; negative when the home team is favored. |
| `home_spread_odds_open` | Int64 | American price on the home team's side of the opening puck line (Int64). |
| `home_spread_odds_close` | Int64 | American price on the home team's side of the puck line at the snapshot (Int64). |
| `away_spread_odds_open` | Int64 | American price on the away team's side of the opening puck line (Int64). |
| `away_spread_odds_close` | Int64 | American price on the away team's side of the puck line at the snapshot (Int64). |
| `total_open` | Float64 | Opening over/under line for the total goals. |
| `total_close` | Float64 | Over/under line for the total goals at the snapshot. |
| `over_odds_open` | Int64 | American price on the over of the opening total (Int64). |
| `over_odds_close` | Int64 | American price on the over of the total at the snapshot (Int64). |
| `under_odds_open` | Int64 | American price on the under of the opening total (Int64). |
| `under_odds_close` | Int64 | American price on the under of the total at the snapshot (Int64). |

```python
load_nhl_event_odds(seasons=2027)
```

## load_nhl_injuries

Release: [espn_nhl_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nhl_injuries) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nhl_injuries/injuries_{season}.parquet`

:::caution[Coverage]
ESPN's NHL injury list as captured daily: one row per (snapshot day, athlete). A player still listed repeats on every as_of_date, so filter to one snapshot for the current list. Snapshots start on September 8, 2026 and are only added to: ESPN lists the present, not the past. season is the END year like the other NHL loaders; the 2026 file holds only the September 8 to 14, 2026 snapshots, taken before ESPN moved to the new season, and 2027 starts on September 15.
:::

### Returns {#load_nhl_injuries-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | UTC date the snapshot was taken. ESPN reports current state only, so the file stacks one snapshot per day (a rerun replaces that day's rows). |
| `league` | String | League code ("nhl" on every row). |
| `season` | Int64 | Season ESPN's injuries payload reports (Int64), keyed by its END year (2027 for the 2026-27 season). |
| `team_id` | Int64 | ESPN team id (Int64; joins to the ESPN roster and schedule assets). |
| `team_display_name` | String | Team's full display name on ESPN (e.g. Edmonton Oilers). |
| `injury_id` | Int64 | ESPN identifier of the injury record. Several players can share one, so key rows on as_of_date and athlete_id. |
| `athlete_id` | Int64 | ESPN athlete id (Int64), recovered from the player-card link (or the headshot URL) because ESPN omits athlete.id on this endpoint. |
| `athlete_display_name` | String | Athlete's full name on ESPN. |
| `athlete_short_name` | String | Athlete's short name on ESPN (e.g. A. Thompson). |
| `athlete_position` | String | Position abbreviation (e.g. D, LW). |
| `athlete_position_name` | String | Position name (e.g. Left Wing). |
| `status` | String | Injury status as displayed (e.g. Injured Reserve, Day-To-Day). |
| `injury_date` | String | Date and time ESPN gives the injury record, ISO 8601 in UTC (e.g. 2026-09-08T20:42Z); can be long before as_of_date. |
| `type_id` | Int64 | ESPN identifier of the injury status type. |
| `type_name` | String | ESPN constant naming the injury status (e.g. INJURY_STATUS_OUT). |
| `type_abbreviation` | String | Injury status abbreviation (e.g. IR, DD). |
| `type_description` | String | Injury status in words, mostly lower case (e.g. out, day-to-day). |
| `detail_type` | String | Body part or kind of injury from ESPN's details object (e.g. Lower Body, Undisclosed). |
| `detail_location` | String | Body region of the injury; null in every NHL row published so far. |
| `detail_detail` | String | Finer detail of the injury (e.g. Surgery, Fracture); null on most rows. |
| `detail_side` | String | Side of the body injured (Left, Right or Not Specified); null when not given. |
| `detail_return_date` | String | Expected return date as ESPN lists it, a YYYY-MM-DD string. |
| `detail_fantasy_status` | String | Fantasy-game status label (e.g. IR, OUT, IR-LT). |
| `short_comment` | String | Short news note on the injury; often only the status word. |
| `long_comment` | String | Longer news note on the injury; often only the status word. |
| `source_id` | Int64 | ESPN identifier of the injury record's source. |
| `source_description` | String | Where ESPN's injury record came from (e.g. basic/manual). |

```python
load_nhl_injuries(seasons=2026)
```

## load_nhl_transactions

Release: [espn_nhl_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nhl_transactions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nhl_transactions/transactions_{season}.parquet`

:::caution[Coverage]
ESPN's NHL transactions feed as captured daily since December 16, 2026: one row per team and day of moves, each kept once (unique transaction_key). ESPN's feed reached back to the start of January 2026 at the first capture, so moves of the season before are in the file too: go by transaction_date. The file is named by the season's END year (2027 is 2026-27).
:::

### Returns {#load_nhl_transactions-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day the transaction was first captured (Date, UTC), not the day it happened; see transaction_date. |
| `league` | String | League code ("nhl" on every row). |
| `season` | Int64 | Season ESPN's transactions feed reported at capture (Int64), keyed by its END year (2027 for the 2026-27 season). It is the same on every row of the file, so moves made before that season began carry it too. |
| `transaction_date` | Datetime(time_unit='us', time_zone='UTC') | Day ESPN dates the transaction, stored as midnight Pacific time in UTC (07:00 or 08:00 UTC). |
| `team_id` | Int64 | ESPN team id of the team that made the move (Int64); joins to the ESPN NHL teams and schedule datasets. |
| `team_abbreviation` | String | ESPN abbreviation of the team that made the move. |
| `team_display_name` | String | Team's full display name on ESPN (e.g. Edmonton Oilers). |
| `description` | String | ESPN's text of the team's moves that day; one row can describe several moves and several players. |
| `transaction_key` | String | SHA-1 key of the row, unique in the file: it is how a move already captured is not added twice. |

```python
load_nhl_transactions(seasons=2027)
```

## load_nhl_unit_ratings

Release: [nhl_unit_ratings](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_unit_ratings) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_unit_ratings/nhl_unit_ratings_{season}.parquet`

:::caution[Coverage]
One row per forward line or defense pair, team and season with at least 20 minutes together at 5v5: ice time, expected goals for and against, and a rating shrunk toward the average of the team's units of the same type (its forward lines or its defense pairs). Built by fastRhockey-nhl-data from the NHL's play-by-play and shift charts. season is the END year, 2010 on.
:::

### Returns {#load_nhl_unit_ratings-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `unit_type` | String | "forward_line" (three forwards) or "defense_pair" (two defensemen). |
| `team` | String | Abbreviation of the team the unit played for. |
| `unit_ids` | String | Player ids of the skaters in the unit, sorted ascending and joined with hyphens in "id-id-id" form; three ids for forward lines, two for defense pairs. |
| `unit_players` | String | Last names of the unit's players in the order of unit_ids, joined with hyphens. |
| `toi_minutes` | Float64 | Minutes the unit was on the ice together at 5v5. |
| `on_ice_xgf` | Float64 | Expected goals for while the unit was on the ice together at 5v5. |
| `on_ice_xga` | Float64 | Expected goals against while the unit was on the ice together at 5v5. |
| `on_ice_xgf_pct` | Float64 | Share of on-ice expected goals in the unit's favor, as a 0-1 fraction: on_ice_xgf / (on_ice_xgf + on_ice_xga). It is 0.5 when both are zero. |
| `summed_rapm` | Float64 | Sum of the unit members' individual 5v5 RAPM ratings in expected goals per 60 minutes (the season's load_nhl_skater_rapm). Players without a rating count as 0. |
| `unit_value` | Float64 | Shrinkage-blended unit rating that weights summed_rapm by toi_minutes / (toi_minutes + K) and the team's mean summed_rapm by the remainder, so units with little ice time are pulled toward the team average. |

```python
load_nhl_unit_ratings(seasons=2026)
```

## load_nhl_total_goals_distribution

Release: [nhl_total_goals_distribution](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_total_goals_distribution) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_total_goals_distribution/nhl_total_goals_distribution_{season}.parquet`

:::caution[Coverage]
One row per game and total of goals: the probability that the final score adds up to it, from the pregame expected goals. A game's rows sum to 1. Built by fastRhockey-nhl-data from the NHL's play-by-play and shift charts. season is the END year, 2010 on.
:::

### Returns {#load_nhl_total_goals_distribution-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `game_id` | Int64 | NHL game id (Int64, e.g. 2025020004): the year the season starts, the game type (02 regular season, 03 playoffs) and the game number. |
| `total_goals` | Int64 | Total goals in the final score, both teams (0 to 32; an overtime or shootout win adds one). |
| `prob` | Float64 | Probability the final score totals exactly total_goals; a game's rows sum to 1, and their prob-weighted mean of total_goals is exp_total in load_nhl_game_predictions. |
| `prob_over` | Float64 | Probability the total is above total_goals, the over price for a line of total_goals + 0.5. |

```python
load_nhl_total_goals_distribution(seasons=2026)
```

## load_nhl_special_teams_value

Release: [nhl_special_teams_value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_special_teams_value) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_special_teams_value/nhl_special_teams_value_{season}.parquet`

:::caution[Coverage]
One row per skater and season with ice time on the power play or penalty kill: minutes and goals above average in each. Built by fastRhockey-nhl-data from the NHL's play-by-play and shift charts. season is the END year, 2010 on.
:::

### Returns {#load_nhl_special_teams_value-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `player_id` | Int64 | NHL player id (Int64), as in the NHL play-by-play and roster datasets. |
| `pp_toi_minutes` | Float64 | Minutes the skater spent on the ice on the power-play side of special-teams stints (any unequal skater count, including a pulled-goalie 6v5 for the trailing team). |
| `pk_toi_minutes` | Float64 | Minutes the skater spent on the ice on the shorthanded (penalty-kill) side of special-teams stints with unequal skater counts. |
| `pp_value` | Float64 | Power-play value in goals: the skater's equal share of the unit's expected goals for minus the league power-play xG rate applied to that share of ice time, so a unit's skaters sum to its value. |
| `pk_value` | Float64 | Penalty-kill value in goals: the league penalty-kill xG-against rate applied to the skater's equal share of shorthanded ice time minus their share of the unit's expected goals against; positive means fewer chances allowed than the league rate. |

```python
load_nhl_special_teams_value(seasons=2026)
```

## load_nhl_skater_war

Release: [nhl_skater_war](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_skater_war) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_skater_war/nhl_skater_war_{season}.parquet`

:::caution[Coverage]
One row per skater and season: goals and wins above replacement, split into even-strength offense and defense, power play, penalty kill, penalties and faceoffs. Built by fastRhockey-nhl-data from the NHL's play-by-play and shift charts. season is the END year, 2010 on.
:::

### Returns {#load_nhl_skater_war-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `player_id` | Int64 | NHL player id (Int64), as in the NHL play-by-play and roster datasets. |
| `ev_off` | Float64 | Goals above replacement from even-strength offense: the 5v5 offensive rating less the replacement rate, times even-strength ice time. Read it together with ev_def, as the split between the two is less certain than their sum. |
| `ev_def` | Float64 | Goals above replacement from even-strength defense: the 5v5 defensive rating less the replacement rate, times even-strength ice time. Read it together with ev_off. |
| `pp` | Float64 | Goals above replacement on the power play. |
| `pk` | Float64 | Goals above replacement on the penalty kill. |
| `pens` | Float64 | Goals above replacement from penalties drawn less penalties taken. |
| `faceoffs` | Float64 | Goals above replacement from faceoffs. |
| `gar` | Float64 | Goals above replacement: ev_off + ev_def + pp + pk + pens + faceoffs. |
| `war` | Float64 | Wins above replacement: gar divided by goals per win, one value for every season (6.596 in the tables published before December 27, 2026). |

```python
load_nhl_skater_war(seasons=2026)
```

## load_nhl_skater_rapm

Release: [nhl_skater_rapm](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_skater_rapm) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_skater_rapm/nhl_skater_rapm_{season}.parquet`

:::caution[Coverage]
One row per skater and season: the regularized adjusted plus-minus in expected goals per 60 minutes at 5v5, offense and defense. Built by fastRhockey-nhl-data from the NHL's play-by-play and shift charts. season is the END year, 2010 on.
:::

### Returns {#load_nhl_skater_rapm-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `player_id` | Int64 | NHL player id (Int64), as in the NHL play-by-play and roster datasets. |
| `xg_rapm_off` | Float64 | The skater's ridge-regression coefficient on their team's 5v5 expected goals per 60 minutes, with teammates and opponents held fixed; higher is better. |
| `xg_rapm_def` | Float64 | The skater's coefficient on the opponent's 5v5 expected goals per 60 minutes, with the sign turned round: positive means fewer expected goals allowed. |
| `xg_rapm` | Float64 | xg_rapm_off + xg_rapm_def, in expected goals per 60 minutes of 5v5. |
| `toi_minutes` | Float64 | The skater's 5v5 minutes in the season. |

```python
load_nhl_skater_rapm(seasons=2026)
```

## load_nhl_score_distribution

Release: [nhl_score_distribution](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_score_distribution) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_score_distribution/nhl_score_distribution_{season}.parquet`

:::caution[Coverage]
One row per game and final score: the probability of each of the game's ten most likely scores, from the pregame expected goals. Built by fastRhockey-nhl-data from the NHL's play-by-play and shift charts. season is the END year, 2010 on.
:::

### Returns {#load_nhl_score_distribution-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `game_id` | Int64 | NHL game id (Int64, e.g. 2025020004): the year the season starts, the game type (02 regular season, 03 playoffs) and the game number. |
| `rank` | Int64 | Scoreline's rank within the game, 1 for the most likely final score. |
| `home_goals` | Int64 | Home team's goals in this final score (an overtime or shootout win counts as one goal). |
| `away_goals` | Int64 | Away team's goals in this final score (an overtime or shootout win counts as one goal). |
| `prob` | Float64 | Probability the game ends with exactly this score. Only the ten most likely scores of a game are published, so a game's rows sum to less than 1. |
| `prob_beyond_regulation` | Float64 | Part of prob from games tied after 60 minutes and settled in overtime or a shootout; zero unless the score is a one-goal margin. |

```python
load_nhl_score_distribution(seasons=2026)
```

## load_nhl_player_props

Release: [nhl_player_props](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_player_props) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_player_props/nhl_player_props_{season}.parquet`

:::caution[Coverage]
One row per player, game and statistic: the pregame projection of shots on goal and of points, with its standard deviation. No market line is attached, so line and p_over are null. Built by fastRhockey-nhl-data from the NHL's play-by-play and shift charts. season is the END year, 2010 on.
:::

### Returns {#load_nhl_player_props-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `game_id` | Int64 | NHL game id (Int64, e.g. 2025020004): the year the season starts, the game type (02 regular season, 03 playoffs) and the game number. |
| `player_id` | Int64 | NHL player id (Int64), as in the NHL play-by-play and roster datasets. |
| `team` | String | Abbreviation of the player's team in the game. |
| `opp_team` | String | Abbreviation of the opposing team in the game, taken as the other team abbreviation in the same game's skater box scores. Null when no opponent rows are present. |
| `stat` | String | Stat family being projected: "shots" (shots on goal) or "points". |
| `proj_mean` | Float64 | Projected count of the stat for this player-game. It starts from the player's per-game average over strictly prior games, shrunk toward a forward or defense position prior. That rate is multiplied by an opponent matchup factor (the opponent's adj_xga divided by the league average) and a team game-script volume factor. |
| `proj_sd` | Float64 | Standard deviation of the projection, assuming a Poisson distribution, so it equals the square root of proj_mean. |
| `p_over` | Float64 | Probability that the stat goes over the prop line. Always null in this output because no market line is attached. |
| `line` | Float64 | Prop betting line for the stat. Always null in this output because the projections never use a market line. |
| `game_date` | Date | Date of the game (Date). |

```python
load_nhl_player_props(seasons=2026)
```

## load_nhl_goalie_gsax

Release: [nhl_goalie_gsax](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_goalie_gsax) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_goalie_gsax/nhl_goalie_gsax_{season}.parquet`

:::caution[Coverage]
One row per goalie and season: unblocked shots faced, expected goals against, goals allowed and goals saved above expected. Built by fastRhockey-nhl-data from the NHL's play-by-play and shift charts. season is the END year, 2010 on.
:::

### Returns {#load_nhl_goalie_gsax-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `player_id` | Int64 | Goalie's NHL player id (Int64). |
| `goalie` | String | Full name of the goalie the shots were credited to (the defending side's goalie on each shot). |
| `shots` | Int64 | Unblocked shots faced, excluding empty-net shots. |
| `xga` | Float64 | Expected goals against, the sum of xg over the shots faced. |
| `ga` | Int64 | Goals allowed on those shots. |
| `gsax` | Float64 | Goals saved above expected, xga minus ga. |
| `gsax_per_60` | Float64 | gsax per 60 minutes of the event-span time-on-ice proxy. |

```python
load_nhl_goalie_gsax(seasons=2026)
```

## load_nhl_game_predictions

Release: [nhl_game_predictions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_game_predictions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_game_predictions/nhl_game_predictions_{season}.parquet`

:::caution[Coverage]
One row per game: pregame expected goals, win and regulation-tie probabilities from the two teams' ratings on that day. The first games of a season, before a team has a rating, are null. Built by fastRhockey-nhl-data from the NHL's play-by-play and shift charts. season is the END year, 2010 on.
:::

### Returns {#load_nhl_game_predictions-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `game_id` | Int64 | NHL game id (Int64, e.g. 2025020004): the year the season starts, the game type (02 regular season, 03 playoffs) and the game number. |
| `game_date` | Date | Date of the game (Date). |
| `as_of_date` | Date | Date the prediction is made for (Date): it uses only games played before that day. |
| `home_team` | String | Home team abbreviation. |
| `away_team` | String | Away team abbreviation. |
| `neutral_site` | Boolean | Whether the game counts as neutral-site, where no home-ice edge is applied. False on every row so far, the games played abroad included. |
| `exp_margin` | Float64 | Expected home margin in goals from the two teams' ratings on that day. Null, like every projection column, on the season's first games, when a team has no rating yet. |
| `home_win_prob` | Float64 | Probability the home team wins, overtime and shootout included. |
| `exp_total` | Float64 | Expected total goals in the final score. |
| `market_edge` | Float64 | exp_margin less the closing puck line; null when no closing line is attached. |
| `home_reg_win_prob` | Float64 | Probability the home team leads after 60 minutes. |
| `reg_tie_prob` | Float64 | Probability the game is tied after 60 minutes. |
| `away_reg_win_prob` | Float64 | Probability the away team leads after 60 minutes. |
| `exp_home_reg_goals` | Float64 | Expected home goals in the first 60 minutes. |
| `exp_away_reg_goals` | Float64 | Expected away goals in the first 60 minutes. |

```python
load_nhl_game_predictions(seasons=2026)
```

## load_minor_hockey_transactions

Release: [minor_hockey_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/minor_hockey_transactions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/minor_hockey_transactions/minor_hockey_transactions_{season}.parquet`

:::caution[Coverage]
AHL, ECHL and SPHL moves: recalls, loans, reassignments, signings, releases and injured reserve, one row per player, club and move, so a move between two clubs of a league is two rows. The leagues serve only their latest 50 rows, so the table starts on December 26, 2026 (SPHL), December 28 (ECHL) and December 29 (AHL) and grows from there. A row first seen outside the latest 20 has no transaction_type, transaction_time, timezone or other_team. A few dates are mistyped at the source, one of them a year ahead. Updated four times a day by fastRhockey-nhl-data.
:::

### Returns {#load_minor_hockey_transactions-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season (Int32), keyed by its END year (2027 for 2026-27); it starts on July 1. |
| `league` | String | League code: ahl, echl or sphl. |
| `transaction_date` | Date | Day of the move (Date). |
| `transaction_time` | String | Time of the move in timezone; null on rows seen only in the short form. |
| `timezone` | String | Time zone of transaction_time; null on rows seen only in the short form. |
| `action` | String | ADD when the player joins the roster, DEL when he leaves it. |
| `transaction_type` | String | Kind of move as the league words it ("Recalled from Loan", "Placed on 14-day IR"); null on rows seen only in the short form. |
| `description` | String | The league's text of the move ("Loaned from Calgary (NHL)"). |
| `player_id` | Int32 | The league's player id (Int32); ids of two leagues are not comparable. |
| `player_name` | String | Player's name as the league lists it. |
| `position` | String | Position code, where the league gives one. |
| `team_id` | Int32 | The league's team id (Int32); ids of two leagues are not comparable. |
| `team_name` | String | Team's name; null on some rows. |
| `team_code` | String | Team's code; null on some rows. |
| `other_team` | String | The other club or the contract ("Calgary (NHL)", "PTO"), where the league gives one. On a Reassigned row it is the NHL club that ordered the move; description names the club he came from or went to. |

```python
load_minor_hockey_transactions(seasons=2027)
```
