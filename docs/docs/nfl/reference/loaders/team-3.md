---
title: "NFL dataset loaders — Team: group–week"
sidebar_label: "Team: group–week"
sidebar_position: 12
description: "NFL dataset loaders — Team: group–week — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL dataset loaders — Team: group–week

## load_nfl_team_group_seasons

Release: [nfl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_groups/nfl_team_group_seasons_{season}.parquet`

:::caution[Coverage]
One row per team per season: the SDV subdivision, conference and division group ids the team belonged to that season (null where a level does not apply), the team name as of that season, where the membership came from, and whether a second source agreed (null when only one source covers the season). team_id is a string: the ESPN team id; team_id_source names the id space. season is the STARTING year (2025 = the 2025-26 season); seasons 1970-2026.
:::

### Returns {#load_nfl_team_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nfl"); the prefix of every group_id in it. |
| `season` | Int32 | Season of the membership (STARTING year: 2025 = the 2025-26 season). |
| `team_id` | String | Team id as a string: the ESPN team id where ESPN covers the team, otherwise the league's own id; team_id_source says which. |
| `team_id_source` | String | Id space of team_id (in this table: espn). |
| `team_name` | String | Team name as of that season, not today's. |
| `subdivision_id` | String | SDV group_id of the team's subdivision that season (e.g. FBS / FCS, Division I); null where the league has no subdivision level. |
| `conference_id` | String | SDV group_id of the team's conference that season; null where the team had no conference (an independent, or a season played without conferences). |
| `division_id` | String | SDV group_id of the team's division that season; null where the level does not apply. |
| `source` | String | Source the membership was taken from -- the most reliable per-season source for that era. |
| `sources_agree` | Boolean | Whether a second source agreed on the membership; null when only one source covers the season. |
| `notes` | String | Builder notes on the team-season, such as a source disagreement or which of several listed memberships was kept. |

```python
load_nfl_team_group_seasons(seasons=2024)
```

## load_nfl_team_aliases

Release: [nfl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_groups/nfl_team_aliases.parquet`

:::caution[Coverage]
One season-less file: every id and name another source (cbs, fox, yahoo) uses for a team, keyed on the ESPN team id (team_id, a string; team_id_source = espn), with the seasons the source shows it on that team (valid_from / valid_to, inclusive; both null for an undated curated map). id_kind says whether source_id is the source's id for this sport's team or one id for every sport of a school; a name-only row has a null source_id. A source id means something only within its source (Fox 25 is not ESPN 25), so filter on source before joining on source_id. Seasons are the STARTING year (2025 = the 2025-26 season).
:::

### Returns {#load_nfl_team_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nfl"). |
| `team_id` | String | ESPN team id the alias points to, as a string (e.g. "150"); the same id as team_id in load_nfl_team_group_seasons. Join on it to reach ESPN team data. |
| `team_id_source` | String | Id space of team_id; always "espn" in this table. |
| `source` | String | Provider that uses this id or name (in this table: cbs, fox, yahoo). |
| `source_id` | String | The source's own id for the team (e.g. Fox 25, Yahoo nba.t.1); null for a name-only row. It means something only within its source (Fox 25 is Ohio State, ESPN 25 is California), so filter on source first. |
| `id_kind` | String | "team" when source_id is the source's id for this sport's team, or "school" when it is one id for every sport of a school (the stats.ncaa.org org id, 247Sports institutionKey, On3 orgKey). |
| `name_kind` | String | Kind of label in value: "name" or "abbreviation"; null when the row carries only an id. An id with both a name and an abbreviation is two rows. |
| `value` | String | The source's own spelling of the team name or abbreviation; null when the row carries only an id. |
| `valid_from` | Int32 | First season the source shows this id or name on the team, inclusive (STARTING year: 2025 = the 2025-26 season); null, with valid_to, for an undated curated map. |
| `valid_to` | Int32 | Last season the source shows this id or name on the team, inclusive (STARTING year: 2025 = the 2025-26 season); null, with valid_from, for an undated curated map. A gap in the source splits the window into two rows. |
| `match_method` | String | How the row was tied to the ESPN team: "deterministic" (a formula or shared key, e.g. Yahoo {league}.t.{espn id}; CFBD ids are ESPN ids), "crosswalk" (carried from a published crosswalk leg), "curated" (a cited map), or for a hand-captured team directory row "alias", "exact_name" (normalized name) or "dict" (curated name dictionary). |
| `evidence` | String | The release asset or sportsdataverse/sdv-reference-data file the row came from. |

```python
load_nfl_team_aliases()
```

## load_nfl_team_adjustment_ledger

Release: [nfl_team_adjustment_ledger](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_team_adjustment_ledger) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_team_adjustment_ledger/team_adjustment_ledger_{season}.parquet`

:::caution[Coverage]
One row per team per regular-season game: nfl-data team_summaries' opponent-adjusted net EPA per play (net_adj_epa) laid out game by game, sdv-py's cfb_adjusted_epa_ledger on stage 06's own play frame (nfl-data stage 10). Each team's contribution sums to its net_adj_epa (gated within 1e-9 before publishing) and raw_contribution + schedule_contribution = contribution on every row; the fit uses the whole season, so the table is in-sample and descriptive. Published 1999-2026; a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_team_adjustment_ledger-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (START year, Int64) of the game. |
| `season_type` | Int64 | ESPN season-type code; always 2 (regular season), the summaries' span. |
| `week` | Int64 | Week of the regular season. |
| `game_id` | Int64 | ESPN event id (Int64) from nfl-raw's crosswalk; null where the crosswalk has none (some 1999 games). From 2002 every game must have one or the season fails. |
| `nflverse_game_id` | String | nflverse game id, e.g. '2026_01_ATL_PIT'. |
| `team_id` | Int64 | ESPN team id (Int64) of the team the row describes (stage 06's key). |
| `pos_team` | String | The team's nflverse abbreviation (current franchise). |
| `opponent_id` | Int64 | ESPN team id (Int64) of the opponent. |
| `site` | String | 'home', 'away' or 'neutral' for the team in this game (the fit has no home term, so the row records it). |
| `off_plays` | Int64 | The team's offensive plays in the fit in this game (garbage time excluded). |
| `def_plays` | Int64 | The team's defensive plays in the fit in this game, i.e. the opponent's off_plays. |
| `raw_off_epa` | Float64 | Offensive EPA per play on those plays, unadjusted; null when the team has no offensive fit play in the game. |
| `raw_def_epa` | Float64 | EPA per play allowed on those plays, unadjusted; null when the team has no defensive fit play in the game. |
| `raw_net_epa` | Float64 | raw_off_epa - raw_def_epa. |
| `off_strength_faced` | Float64 | The opponent's fitted offensive strength, EPA per play (what the defense is credited for facing). |
| `def_strength_faced` | Float64 | The opponent's fitted defensive strength, EPA per play allowed. |
| `schedule_adj` | Float64 | off_strength_faced - def_strength_faced: what the schedule term adds to this game's raw net; positive = a strong opponent. |
| `adj_off_epa` | Float64 | Adjusted offensive EPA per play for the game: raw_off_epa - def_strength_faced. |
| `adj_def_epa` | Float64 | Adjusted EPA per play allowed for the game: raw_def_epa - off_strength_faced. |
| `adj_net_epa` | Float64 | adj_off_epa - adj_def_epa (= raw_net_epa + schedule_adj). |
| `off_weight` | Float64 | The game's weight in the team's season offensive mean: 1 / games with offensive fit plays. |
| `def_weight` | Float64 | The game's weight in the season defensive mean; differs from off_weight when a game has fit plays on one side only. |
| `raw_contribution` | Float64 | The game's raw part of the season value: off_weight * raw_off_epa - def_weight * raw_def_epa. |
| `schedule_contribution` | Float64 | The game's schedule part of the season value: def_weight * off_strength_faced - off_weight * def_strength_faced. |
| `contribution` | Float64 | raw_contribution + schedule_contribution; sums to net_adj_epa over the team's games. |
| `net_adj_epa` | Float64 | The team's season value repeated on each of its rows: nfl_team_summaries' net_adj_epa (Adj EPA/Play). |
| `loo_net_adj_epa` | Float64 | The team's season value refit without this game (every team moves; this is the row's team); null when the team would keep fewer than two games. Not reconciled by the gate. |
| `game_influence` | Float64 | net_adj_epa - loo_net_adj_epa: how far this game moved the team's season value. |

```python
load_nfl_team_adjustment_ledger(seasons=2026)
```

## load_nfl_team_opponent_splits

Release: [nfl_team_opponent_splits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_team_opponent_splits) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_team_opponent_splits/team_opponent_splits_{season}.parquet`

:::caution[Coverage]
One row per team per regular-season game (two per game): the team's offensive EPA per play, success rate, pass / rush splits and the final score, from the same scrimmage frame as nfl-data team_summaries' EPAplay_off (nfl-data stage 06), so weighting a team's rows by plays gives back its season value. A side with no scrimmage snap has no row (the 2022 BUF-CIN no-contest is absent); 1999's week-1 games have no ESPN event id. Published 1999-2026; a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_team_opponent_splits-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (START year, Int64) of the game. |
| `team_id` | Int64 | ESPN team id (Int64) of the team the row describes, via nfl-data's vendored crosswalk. |
| `opponent_id` | Int64 | ESPN team id (Int64) of its opponent. |
| `game_id` | Int64 | ESPN event id (Int64) from nfl-raw's crosswalk/games.json; null where the crosswalk has no event (the 14 week-1 games of 1999). |
| `epa_per_play` | Float64 | Mean EPA over the team's scrimmage plays in the game (pass / run plays that stood, with an EPA). |
| `success_rate` | Float64 | Share (0-1) of those plays with EPA > 0. |
| `points_for` | Int64 | The team's final score. |
| `points_against` | Int64 | The opponent's final score. |
| `plays` | Int64 | Scrimmage plays behind epa_per_play. |
| `is_home` | Boolean | True when the team is the designated home team (true at a neutral site too). |
| `week` | Int64 | Week of the regular season. |
| `season_type` | Int64 | ESPN season-type code; 2 (regular season) on every row. |
| `nflverse_game_id` | String | nflverse game id, e.g. '2026_01_KC_LAC'. |
| `pass_plays` | Int64 | Dropbacks (throws, sacks, scrambles) behind epa_per_pass: the season grid's pass flag. |
| `rush_plays` | Int64 | Designed rushes behind epa_per_rush: the season grid's rush flag. |
| `epa_per_pass` | Float64 | Mean EPA per dropback in the game; null when the team had none. |
| `epa_per_rush` | Float64 | Mean EPA per designed rush in the game; null when the team had none. |
| `success_rate_pass` | Float64 | Share (0-1) of the team's dropbacks with EPA > 0; null when it had none. |
| `success_rate_rush` | Float64 | Share (0-1) of the team's designed rushes with EPA > 0; null when it had none. |
| `is_conference_game` | Boolean | True when both teams are in the same conference (AFC or NFC) per the vendored crosswalk, with Seattle in the AFC through 2001; ESPN's conferenceCompetition is false on every NFL game, so it is not used. |
| `neutral_site` | Boolean | ESPN's neutral-site flag (e.g. international games) from nfl-raw's crosswalk; null where the crosswalk has no event. |
| `game_date` | Date | Kickoff's calendar day in US/Eastern, from the same crosswalk row; null where it has none. |
| `win` | Boolean | points_for > points_against; null for a tie. |

```python
load_nfl_team_opponent_splits(seasons=2026)
```

## load_nfl_team_box

Release: [espn_nfl_team_box](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_team_box) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_team_box/team_box_{season}.parquet`

:::caution[Coverage]
One row per (game, team): ESPN's team box score, with ESPN's own statistic names and text values as published. Cast the counts before arithmetic, and split the paired ones ("4-12", "16/26"). Published 2002-2026.
:::

### Returns {#load_nfl_team_box-returns}

| col_name | type | description |
|---|---|---|
| `firstDowns` | String | First downs, all kinds (String). |
| `firstDownsPassing` | String | First downs by pass (String). |
| `firstDownsRushing` | String | First downs by rush (String). |
| `firstDownsPenalty` | String | First downs by penalty (String). |
| `thirdDownEff` | String | Third downs converted and attempted, "4-12" (String). |
| `fourthDownEff` | String | Fourth downs converted and attempted, "1-2" (String). |
| `totalOffensivePlays` | String | Offensive plays: pass attempts, sacks taken and rushes (String). |
| `totalYards` | String | Total yards: netPassingYards plus rushingYards (String). |
| `yardsPerPlay` | String | Total yards per offensive play (String). |
| `totalDrives` | String | Offensive drives (String). |
| `netPassingYards` | String | Passing yards less the yards lost to sacks (String). |
| `completionAttempts` | String | Completions and attempts, "16/26" (String). |
| `yardsPerPass` | String | Net passing yards per pass play: netPassingYards over attempts plus sacks (String). |
| `interceptions` | String | Interceptions the team threw (String). |
| `sacksYardsLost` | String | Sacks taken and the yards lost, "3-10" (String). |
| `rushingYards` | String | Rushing yards (String). |
| `rushingAttempts` | String | Rushes (String). |
| `yardsPerRushAttempt` | String | Rushing yards per rush (String). |
| `redZoneAttempts` | String | Red-zone trips that scored a touchdown and all red-zone trips, "1-5" (String). |
| `totalPenaltiesYards` | String | Penalties and penalty yards, "5-29" (String). |
| `turnovers` | String | Turnovers: interceptions plus fumblesLost (String). |
| `fumblesLost` | String | Fumbles lost (String). |
| `defensiveTouchdowns` | String | Touchdowns by the defense and special teams, as ESPN counts them (String). |
| `possessionTime` | String | Time of possession, "27:32" (String). |
| `team_id` | Int64 | ESPN team id (Int64); joins to the ESPN NFL teams and schedule datasets. |
| `team_abbreviation` | String | Team abbreviation as ESPN writes it. |
| `team_name` | String | Team name as ESPN writes it. |
| `home_away` | String | "home" or "away". |
| `game_id` | Int64 | ESPN event id of the game (Int64); with team_id it keys the row, and it joins to the ESPN NFL schedule and play-by-play. |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season), from ESPN's game header. |
| `week` | Int64 | ESPN week number of the game within its season type (Int64): 1-17 in the regular season (1-18 from 2021). ESPN restarts the count at 1 for the preseason and the postseason, so order by season_type before week. |
| `season_type` | Int64 | ESPN season-type code of the game (Int64): 1 preseason (only the 2026 asset carries preseason games), 2 regular season, 3 postseason, which in 2007-2019 and 2021 includes the Pro Bowl. |
| `nflverse_game_id` | String | nflverse game id of the game (String), season_week_away_home such as "2026_06_NO_NYG" (preseason games read like "2026_PRE2_NO_LA"), from the producer's ESPN-to-nflverse crosswalk; null on Pro Bowl rows. |

```python
load_nfl_team_box(seasons=2026)
```

## load_nfl_team_week_profile

Release: [nfl_team_week_profile](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_team_week_profile) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_team_week_profile/team_week_profile_{season}.parquet`

:::caution[Coverage]
One row per team, game and side of the ball (off, def): the game's EPA, success rate and explosiveness, with the team's running form before and after it. Built by nfl-data from ESPN's play-by-play; 1999 to 2002 come largely from nflverse-data plays (CC BY 4.0). season is the starting calendar year.
:::

### Returns {#load_nfl_team_week_profile-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the game. |
| `week` | Int64 | Week of the game (nflverse numbering; the postseason continues the count). |
| `season_type` | Int64 | nflverse season type, 'REG' or 'POST'. |
| `game_id` | Int64 | The nflverse game id, e.g. '2024_01_BAL_KC' (season, week, away team, home team). |
| `nflverse_game_id` | String | nflverse game id (e.g. '2025_01_ARI_NO'). |
| `team_id` | Int64 | ESPN team id of the team (Int64). |
| `team` | String | Team the row describes (nflverse abbreviation). |
| `opponent_id` | Int64 | ESPN team id of the opponent (Int64). |
| `opponent` | String | The team it played in this game. |
| `side` | String | 'off': the team's offense; 'def': what its defense allowed (the opponent's offense in the same game). |
| `plays` | UInt32 | Scrimmage plays on this side in the game (pass and run with an EPA and a down). |
| `drives` | UInt32 | Drives on this side in the game (nflverse fixed_drive) with at least one scrimmage play. |
| `games_std` | UInt32 | Games the team played this season before this one. |
| `plays_per_game_std` | Float64 | Scrimmage plays per game on this side over the games before this one; null in the first game. |
| `epa_per_play` | Float64 | This game: EPA per play. |
| `epa_per_play_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): EPA per play; null in the first game. |
| `epa_per_play_std_rank` | UInt32 | Rank of epa_per_play_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `success_rate` | Float64 | This game: success rate (share of plays with success = 1, positive EPA). |
| `success_rate_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): success rate (share of plays with success = 1, positive EPA); null in the first game. |
| `success_rate_std_rank` | UInt32 | Rank of success_rate_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `early_down_epa` | Float64 | This game: EPA per first- and second-down play. |
| `early_down_epa_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): EPA per first- and second-down play; null in the first game. |
| `early_down_epa_std_rank` | UInt32 | Rank of early_down_epa_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `early_down_success_rate` | Float64 | This game: success rate on first and second downs. |
| `early_down_success_rate_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): success rate on first and second downs; null in the first game. |
| `early_down_success_rate_std_rank` | UInt32 | Rank of early_down_success_rate_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `pass_epa` | Float64 | This game: EPA per dropback (pass plays, sacks and scrambles included). |
| `pass_epa_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): EPA per dropback (pass plays, sacks and scrambles included); null in the first game. |
| `pass_epa_std_rank` | UInt32 | Rank of pass_epa_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `pass_success_rate` | Float64 | This game: success rate on dropbacks. |
| `pass_success_rate_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): success rate on dropbacks; null in the first game. |
| `pass_success_rate_std_rank` | UInt32 | Rank of pass_success_rate_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `explosive_pass_rate` | Float64 | This game: share of dropbacks gaining 20 or more yards. |
| `explosive_pass_rate_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): share of dropbacks gaining 20 or more yards; null in the first game. |
| `explosive_pass_rate_std_rank` | UInt32 | Rank of explosive_pass_rate_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `rush_epa` | Float64 | This game: EPA per designed run. |
| `rush_epa_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): EPA per designed run; null in the first game. |
| `rush_epa_std_rank` | UInt32 | Rank of rush_epa_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `rush_success_rate` | Float64 | This game: success rate on designed runs. |
| `rush_success_rate_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): success rate on designed runs; null in the first game. |
| `rush_success_rate_std_rank` | UInt32 | Rank of rush_success_rate_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `explosive_rush_rate` | Float64 | This game: share of designed runs gaining 10 or more yards. |
| `explosive_rush_rate_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): share of designed runs gaining 10 or more yards; null in the first game. |
| `explosive_rush_rate_std_rank` | UInt32 | Rank of explosive_rush_rate_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `cpoe` | Float64 | This game: mean completion percentage over expected (nflverse cpoe) over dropbacks that carry one. |
| `cpoe_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): mean completion percentage over expected (nflverse cpoe) over dropbacks that carry one; null in the first game. |
| `cpoe_std_rank` | UInt32 | Rank of cpoe_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `neutral_epa_per_play` | Float64 | This game: EPA per neutral-script play. |
| `neutral_epa_per_play_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): EPA per neutral-script play; null in the first game. |
| `neutral_epa_per_play_std_rank` | UInt32 | Rank of neutral_epa_per_play_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `neutral_success_rate` | Float64 | This game: success rate on neutral-script plays. |
| `neutral_success_rate_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): success rate on neutral-script plays; null in the first game. |
| `neutral_success_rate_std_rank` | UInt32 | Rank of neutral_success_rate_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `neutral_pass_rate` | Float64 | This game: share of neutral-script plays that are dropbacks. |
| `neutral_pass_rate_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): share of neutral-script plays that are dropbacks; null in the first game. |
| `neutral_pass_rate_std_rank` | UInt32 | Rank of neutral_pass_rate_std among that week's rows of the same side (1 = highest; ties share the lower rank). |
| `neutral_proe` | Float64 | This game: neutral-script pass rate over expected: mean of (dropback - xpass). nflfastR's xpass runs slightly above the dropback rate, so the league mean sits a little below zero (2024: about -0.016). |
| `neutral_proe_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): neutral-script pass rate over expected: mean of (dropback - xpass); null in the first game. |
| `neutral_proe_std_rank` | UInt32 | Rank of neutral_proe_std among that week's rows of the same side (1 = highest; ties share the lower rank). |
| `neutral_shotgun_rate` | Float64 | This game: share of neutral-script snaps from shotgun. |
| `neutral_shotgun_rate_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): share of neutral-script snaps from shotgun; null in the first game. |
| `neutral_shotgun_rate_std_rank` | UInt32 | Rank of neutral_shotgun_rate_std among that week's rows of the same side (1 = highest; ties share the lower rank). |
| `neutral_no_huddle_rate` | Float64 | This game: share of neutral-script snaps with no huddle. |
| `neutral_no_huddle_rate_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): share of neutral-script snaps with no huddle; null in the first game. |
| `neutral_no_huddle_rate_std_rank` | UInt32 | Rank of neutral_no_huddle_rate_std among that week's rows of the same side (1 = highest; ties share the lower rank). |
| `neutral_seconds_per_play` | Float64 | This game: mean game-clock seconds since the previous scrimmage snap of the same drive, over neutral-script plays (pace). |
| `neutral_seconds_per_play_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): mean game-clock seconds since the previous scrimmage snap of the same drive, over neutral-script plays (pace); null in the first game. |
| `neutral_seconds_per_play_std_rank` | UInt32 | Rank of neutral_seconds_per_play_std among that week's rows of the same side (1 = highest; ties share the lower rank). |
| `epa_per_drive` | Float64 | This game: EPA per drive (sum of the drive's scrimmage-play EPA). |
| `epa_per_drive_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): EPA per drive (sum of the drive's scrimmage-play EPA); null in the first game. |
| `epa_per_drive_std_rank` | UInt32 | Rank of epa_per_drive_std among that week's rows of the same side (1 = best: offense highest, defense lowest; ties share the lower rank). |
| `drive_start_yardline_100` | Float64 | This game: mean yards to the end zone the offense attacks at the drive's first scrimmage snap (its first pass or run with an EPA and a down), over drives whose first such snap has a spot; on a def row, the opposing offense's distance. |
| `drive_start_yardline_100_std` | Float64 | Season to date entering the game (strictly earlier weeks, numerators and denominators summed): mean yards to the end zone the offense attacks at the drive's first scrimmage snap (its first pass or run with an EPA and a down; on a def row, the opposing offense's distance); null in the first game. |
| `drive_start_yardline_100_std_rank` | UInt32 | Rank of drive_start_yardline_100_std among that week's rows of the same side (1 = best: offense lowest, defense highest; ties share the lower rank). |

```python
load_nfl_team_week_profile(seasons=2026)
```
