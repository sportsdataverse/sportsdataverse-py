---
title: "NFL dataset loaders — Team: group–box"
sidebar_label: "Team: group–box"
sidebar_position: 11
description: "NFL dataset loaders — Team: group–box — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL dataset loaders — Team: group–box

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
