---
title: "NFL — additional Python functions — Models and calculators: nfl_player–touchback_yardline"
sidebar_label: "Models and calculators: nfl_player–touchback_yardline"
sidebar_position: 28
description: "NFL — additional Python functions — Models and calculators: nfl_player–touchback_yardline — function reference in sdv-py, the SportsDataverse Python package."
---
# NFL — additional Python functions — Models and calculators: nfl_player–touchback_yardline

### nfl_player_projection {#nfl_player_projection}

`nfl_player_projection(seasons: 'List[int]', target_season: 'int', *, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Marcel-style next-season player projection with delta-method aging.

Loads weekly player stats + rosters, aggregates to season rates, and for
every player visible in seasons **strictly before** `target_season`
(the as-of-date leakage boundary) produces a recency-weighted rate blend
regressed toward the volume-weighted position mean by
`k / (k + reliability)`, scaled by the position aging-curve ratio
`aging_mult(proj_age) / aging_mult(current_age)`. The aging curve is fit
only on the same pre-target history.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `List[int]` |  | History seasons to load (seasons `>= target_season` are discarded by the leakage split). |
| `target_season` | `int` |  | The season being projected. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. |

**Returns**

One row per projected player: `player_id:Utf8, target_season:Int64, position_group:Utf8, proj_age:Float64, proj_ppg:Float64, proj_volume:Float64, proj_games:Float64, aging_mult:Float64, reliability:Float64` plus `proj_<stat>_rate` component-rate columns. Empty history returns a zero-row frame.

| col_name | type | description |
|---|---|---|
| `player_id` | String | nflverse gsis player id (character join key). |
| `target_season` | Int64 | The season being projected (features use strictly earlier seasons only - the as-of-date leakage boundary). |
| `position_group` | String | nflverse offensive position group (QB/RB/WR/TE plus fringe groups). |
| `proj_age` | Float64 | Projected age at the target season (age at last visible season + season gap). |
| `proj_ppg` | Float64 | Projected PPR fantasy points per game - recency-weighted rate blend regressed toward the volume-weighted position mean by k/(k + reliability), scaled by the damped aging-curve ratio. |
| `proj_volume` | Float64 | Projected position-specific opportunity volume (QB = pass attempts, RB = carries + targets, WR/TE = targets). |
| `proj_games` | Float64 | Recency-weighted mean of historical games played. |
| `aging_mult` | Float64 | Applied aging multiplier - the damped, clamped ratio aging_curve(proj_age) / aging_curve(current_age). |
| `reliability` | Float64 | Recency-weighted volume sum - the shrinkage evidence weight. |
| `proj_completions_rate` | Float64 | Projected per-game pass completions (Marcel blend x aging ratio). |
| `proj_attempts_rate` | Float64 | Projected per-game pass attempts (Marcel blend x aging ratio). |
| `proj_passing_yards_rate` | Float64 | Projected per-game passing yards (Marcel blend x aging ratio). |
| `proj_passing_tds_rate` | Float64 | Projected per-game passing touchdowns (Marcel blend x aging ratio). |
| `proj_interceptions_rate` | Float64 | Projected per-game interceptions thrown (Marcel blend x aging ratio). |
| `proj_carries_rate` | Float64 | Projected per-game rush attempts (Marcel blend x aging ratio). |
| `proj_rushing_yards_rate` | Float64 | Projected per-game rushing yards (Marcel blend x aging ratio). |
| `proj_rushing_tds_rate` | Float64 | Projected per-game rushing touchdowns (Marcel blend x aging ratio). |
| `proj_receptions_rate` | Float64 | Projected per-game receptions (Marcel blend x aging ratio). |
| `proj_targets_rate` | Float64 | Projected per-game targets (Marcel blend x aging ratio). |
| `proj_receiving_yards_rate` | Float64 | Projected per-game receiving yards (Marcel blend x aging ratio). |
| `proj_receiving_tds_rate` | Float64 | Projected per-game receiving touchdowns (Marcel blend x aging ratio). |
| `proj_receiving_air_yards_rate` | Float64 | Projected per-game receiving air yards (Marcel blend x aging ratio). |
| `proj_fumbles_lost_rate` | Float64 | Projected per-game fumbles lost (Marcel blend x aging ratio). |

**Example**

```python
from sportsdataverse.nfl.nfl_projection import nfl_player_projection
proj = nfl_player_projection([2021, 2022, 2023], 2024)
proj.sort("proj_ppg", descending=True).head()

# Pandas round-trip

proj_pd = nfl_player_projection([2021, 2022, 2023], 2024, return_as_pandas=True)
```

### nfl_player_war {#nfl_player_war}

`nfl_player_war(pbp: 'pl.DataFrame', rosters: 'pl.DataFrame | None' = None, *, n_boot: 'int' = 0, seed: 'int' = 2018, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Offensive player wins above replacement per season, by the nflWAR method (WPA-based).

Ports nflWAR (Yurko, Ventura and Horowitz 2019, JQAS 15(3); R package `ryurko/nflWAR`) onto SDV's
NFL model play-by-play: four varying-intercept models of win probability added (air, yards after
catch, QB rushing, other rushing) fit by REML per season, each player's intercept taken as his WPA per
play, and the difference from his position's pooled replacement-level intercept summed over his plays.
QBs, RBs (and FBs), WRs and TEs are rated; regular season only. The module docstring of
`sportsdataverse.nfl.nfl_player_war` lists the method and every deliberate difference from the R
package.

Each season is fit on its own. `n_boot` adds nflWAR's drive-level resampling interval: every team's
drives are redrawn with replacement, the four models refit, and the replacement assignment held at
the full-season fit's.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `pl.DataFrame` |  | SDV NFL model play-by-play, as `sportsdataverse.nfl.load_nfl_model_pbp` returns it (the columns in `PBP_COLUMNS`). Any number of seasons; postseason rows are ignored. Air and yards-after-catch WPA start in 2006 in that release; a season without them on at least half its completions is skipped with a warning. |
| `rosters` | `pl.DataFrame \| None` | `None` | Season rosters with `season`, `gsis_id` and `position`. Each player-season takes the position listed most often. `None` loads `sportsdataverse.nfl.load_nfl_rosters` for the seasons in `pbp`. |
| `n_boot` | `int` | `0` | Drive-level resamples for the interval columns; 0 (the default) leaves them null. Use 200 or more for a published interval (fewer warns). Each resample refits the four models, about 7 seconds per full season on a laptop. The interval is nflWAR's percentile interval: each resample re-estimates the shrinkage, so it is wide and need not be centered on `war` or contain it. Its coverage has not been measured. A player missing from a resample scores 0 there, which pulls a low-volume player's interval toward 0. |
| `seed` | `int` | `2018` | Seed for the resampling; each season draws from `(seed, season)`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

pl.DataFrame | pd.DataFrame: One row per season and rated player, sorted by season and descending `war`, nulls last (pandas when `return_as_pandas`). A WAR column is null only when a position has no replacement level: too few players (`n <= depth x 32`, part seasons), or, for QBs, every QB at or above 10% of some team's QB plays. The interval columns are null when fewer than two resamples score the player, and always for a null `war`. A resample too thin to fit (small slices) is dropped with a warning, and `n_boot` counts the resamples used. Columns: `NFL_PLAYER_WAR_SCHEMA` (the reference page's returns table).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | NFL season the WAR was fit on (regular season only; each season is fit on its own). |
| `player_id` | String | GSIS player id (`00-00xxxxx`). |
| `player_name` | String | The name the play-by-play gives him most often that season. |
| `position` | String | `QB`, `RB` (RB and FB), `WR` or `TE`, from the roster. |
| `team` | String | Team he made the most model plays for that season. |
| `pass_attempts` | Int64 | Targeted passes in the pass models (QBs; 0 for others). |
| `sacks` | Int64 | Sacks taken, rated as rushes (QBs; 0 for others). |
| `rush_attempts` | Int64 | Rushes in the rush models, scrambles included, sacks excluded. |
| `targets` | Int64 | Targets in the pass models (RB, WR, TE; 0 for QBs). |
| `replacement_passer` | Boolean | QB pooled into the replacement level (under 10% of every team's QB plays); null for others. |
| `replacement_receiver` | Boolean | Receiver past his position's league depth by targets; null for QBs. |
| `replacement_rusher` | Boolean | Non-QB rusher past his position's league depth by rushes; null for QBs. |
| `air_ipa` | Float64 | Air-yards WPA added per pass (QB) or target (others): the model intercept. |
| `yac_ipa` | Float64 | Yards-after-catch WPA added per pass or target. |
| `rush_ipa` | Float64 | WPA added per rush (QBs: rushes and sacks). |
| `air_war` | Float64 | Air wins above replacement: plays x (`air_ipa` - replacement level's). |
| `yac_war` | Float64 | Yards-after-catch wins above replacement. |
| `rush_war` | Float64 | Rushing wins above replacement. |
| `war` | Float64 | Total wins above replacement (the three parts summed). |
| `war_sd` | Float64 | Standard deviation of `war` over the drive resamples; null when `n_boot` is 0. |
| `war_lower` | Float64 | 2.5th percentile of `war` over the drive resamples; null when `n_boot` is 0. |
| `war_upper` | Float64 | 97.5th percentile of `war` over the drive resamples; null when `n_boot` is 0. |
| `n_boot` | Int64 | Drive resamples behind the interval (0 when none; a resample too thin to fit is not counted). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `pbp` or `rosters` lacks a required column, or `n_boot` is negative, or a season leaves no pass or no rush plays once joined to the rosters (ids that do not match), or a season's slice is too small to fit one of the four models (no more plays than fixed-effect columns; a single game can be). |

**Example**

```python
from sportsdataverse.nfl import load_nfl_model_pbp, nfl_player_war
war = nfl_player_war(load_nfl_model_pbp([2024]))
war.filter(war["position"] == "QB").head(10)

# With a drive-resampled interval

war = nfl_player_war(load_nfl_model_pbp([2024]), n_boot=200)
war.select(["player_name", "position", "war", "war_lower", "war_upper"]).head()
```

### nfl_ratings {#nfl_ratings}

`nfl_ratings(seasons: 'int | list[int]', *, as_of_date: 'datetime.date | None' = None, config: 'RatingsConfig | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

One row per team: the native NFL ratings spine (off/def/ST EPA + EPA per drive).

Public orchestrator over `efficiency_ratings`,
`special_teams_ratings` and `fei_ratings`. Loads play-by-play + schedule via
`load_nfl_pbp` / `load_nfl_schedule`, joins each game's `gameday`
onto the plays, optionally applies the as-of-date leakage boundary
(only plays from games with `gameday < as_of_date` are used), then
fits the three components and reshapes into one wide per-team table with
dense ranks and a net z-score.

The per-play and drive fits shrink their home term toward the season's prior
(`~sportsdataverse.nfl.nfl_prediction_constants.season_hfa_prior`) with a weight that
tapers to 0 at the last regular-season game
(`~sportsdataverse.nfl.nfl_prediction_constants.hfa_prior_weight`): in-season vintages
move, most early, and final ratings are the free fit. A pooled call uses its earliest
season's prior, and the weight its latest season leaves; 1999 fits freely.

The loaded pbp is down-selected to the ridge columns *before* any fit so
no market column (`spread_line` / `vegas_wp`) can leak into the
ratings (the binding non-market boundary).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A single season (e.g. `2023`) or a list of seasons pooled into one combined fit. |
| `as_of_date` | `date \| None` | `None` | When given, only plays from games strictly before this date are used (mirrors what was knowable heading into that date). `None` (default) uses the full season(s). |
| `config` | `RatingsConfig \| None` | `None` | Tuning knobs forwarded to every component fit; defaults to `RatingsConfig`. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas DataFrame. |

**Returns**

A DataFrame with one row per `team_id`: `season` (Int64 -- the single passed season, `null` for a pooled multi-season call), `team_id` (Utf8), `adj_off_epa` / `adj_def_epa` / `adj_st_epa` / `adj_net` (Float64; `adj_net` is offense minus defense -- special teams stays a separate column), `games` (Int64), `off_rank` / `def_rank` / `net_rank` (Int64; `def_rank` ascends -- fewer EPA allowed ranks better), `net_z` (Float64), `fei_off` / `fei_def` / `fei_net` (Float64, opponent-adjusted EPA per drive from `fei_ratings`) and `fei_off_rank` / `fei_def_rank` / `fei_net_rank` (Int64; `fei_def_rank` ascends). Zero-row, correctly-typed when the seasons have no data or `as_of_date` filters out every play.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the ratings cover (null for a pooled multi-season fit). |
| `team_id` | String | nflverse team abbreviation (character join key, e.g. "KC"). |
| `adj_off_epa` | Float64 | Opponent-adjusted offensive EPA per play (higher is better); competitive-play ridge fit. |
| `adj_def_epa` | Float64 | Opponent-adjusted defensive EPA allowed per play (lower is better); competitive-play ridge fit. |
| `adj_st_epa` | Float64 | Opponent-adjusted special-teams EPA per play (ridge on special==1 plays; 0.0 for teams with no special-teams plays in the window). |
| `adj_net` | Float64 | Opponent-adjusted net efficiency (adj_off_epa minus adj_def_epa; special teams not folded in). |
| `games` | Int64 | Number of games the team played in the fitted window. |
| `off_rank` | Int64 | Dense rank on adj_off_epa descending (best offense = 1). |
| `def_rank` | Int64 | Dense rank on adj_def_epa ascending (fewer EPA allowed ranks better). |
| `net_rank` | Int64 | Dense rank on adj_net descending (best net rating = 1). |
| `net_z` | Float64 | Z-score of adj_net across the 32 teams. |
| `fei_off` | Float64 | Opponent-adjusted EPA per drive vs an average defense, neutral field (higher is better); absolute level, so compare to the league mean (about -0.05 in 2023), not 0. Kickoffs, punts and kneels excluded; see fei_ratings. |
| `fei_def` | Float64 | Opponent-adjusted EPA allowed per drive vs an average offense, neutral field (lower is better); absolute level, so compare to the league mean (about -0.05 in 2023), not 0. Kickoffs, punts and kneels excluded; see fei_ratings. |
| `fei_net` | Float64 | Opponent-adjusted net EPA per drive (fei_off minus fei_def). |
| `fei_off_rank` | Int64 | Dense rank on fei_off descending (best drive offense = 1). |
| `fei_def_rank` | Int64 | Dense rank on fei_def ascending (fewer EPA allowed per drive ranks better). |
| `fei_net_rank` | Int64 | Dense rank on fei_net descending (best drive net rating = 1). |

**Example**

```python
from sportsdataverse.nfl import nfl_ratings
ratings = nfl_ratings(2023)
ratings.sort("net_rank").head()

# As-of-date leakage boundary

import datetime as dt
week6 = nfl_ratings(2023, as_of_date=dt.date(2023, 10, 12))
```

### nfl_simulations {#nfl_simulations}

`nfl_simulations(games: 'pl.DataFrame', compute_results: 'Optional[ComputeResultsFn]' = None, *, simulations: 'int' = 10000, playoff_seeds: 'int' = 7, byes_per_conf: 'int' = 1, tiebreaker_depth: 'str' = 'SOS', sim_include: 'str' = 'DRAFT', seed: 'Optional[int]' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> "Dict[str, Union[pl.DataFrame, 'pd.DataFrame']]"`

Simulate an NFL season from a schedule with (partially) missing results.

Faithful port of `nflseedR::nfl_simulations()` +
`simulate_chunk()` (simulations.R L140-409,
simulations_simulate_chunks.R L1-284). Missing regular season results
are filled week by week via `compute_results`; standings, division
ranks and playoff seeds are then computed with the full NFL tiebreakers,
the postseason is simulated round by round (with reseeding and
`byes_per_conf` byes), and the draft order is derived. nflseedR's
furrr chunking is replaced by one vectorized pass over all simulated
seasons, so there is no `chunks` argument; reproducibility comes from
`seed`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | Schedule frame for ONE season with columns `sim` or `season`, `game_type`, `week`, `away_team`, `home_team`, `away_rest`, `home_rest`, `location`, and `result` (home margin; missing = not yet played). |
| `compute_results` | `Optional[ComputeResultsFn]` | `None` | Function filling results for one week, called as `compute_results(teams, games, week_num, rng=rng, **kwargs)` and returning `{"teams": ..., "games": ...}`. Defaults to `nfl_compute_results` (dynamic ELO + Normal(estimate, 13) margins). Must only fill results where `week == week_num` and `result` is missing, and must not produce postseason ties. |
| `simulations` | `int` | `10000` | Number of seasons to simulate. |
| `playoff_seeds` | `int` | `7` | Number of playoff seeds per conference. |
| `byes_per_conf` | `int` | `1` | First-round byes per conference (drives the number of wildcard games). |
| `tiebreaker_depth` | `str` | `'SOS'` | `'SOS'` (default), `'PRE-SOV'`, or `'RANDOM'` (`'POINTS'` is unavailable because simulated games carry margins, not scores). |
| `sim_include` | `str` | `'DRAFT'` | `'REG'` (standings/seeds only), `'POST'` (+ postseason), or `'DRAFT'` (default; + draft order). |
| `seed` | `Optional[int]` | `None` | Seed for the numpy RNG driving results and coin tosses. |
| `return_as_pandas` | `bool` | `False` | If `True`, return pandas DataFrames. |

**Returns**

Dict of frames mirroring the nflseedR simulation list: `standings` (one row per sim x team), `games` (all simulated games), `overall` (per-team probabilities: wins, playoff, div1, seed1, won_conf, won_sb, draft1, draft5), `team_wins` (over/under probabilities vs. half-win lines), and `game_summary` (per-matchup home/away win rates).

| col_name | type | description |
|---|---|---|
| `standings.sim` | Int64 | Simulated season identifier (1 through `simulations`). |
| `standings.conf` | String | Conference of the team (AFC or NFC). |
| `standings.division` | String | Division of the team (e.g. "AFC East"). |
| `standings.team` | String | Team abbreviation. |
| `standings.games` | Int64 | Number of regular season games played in the simulated season. |
| `standings.wins` | Float64 | Regular season wins in the simulated season with ties counted as half a win. |
| `standings.true_wins` | Int64 | Regular season wins in the simulated season excluding ties. |
| `standings.losses` | Int64 | Regular season losses in the simulated season. |
| `standings.ties` | Int64 | Regular season ties in the simulated season. |
| `standings.win_pct` | Float64 | Regular season win percentage in the simulated season with ties counted as half a win. |
| `standings.div_pct` | Float64 | Win percentage against division opponents in the simulated season (0 when no division games). |
| `standings.conf_pct` | Float64 | Win percentage against conference opponents in the simulated season (0 when no conference games). |
| `standings.sov` | Float64 | Strength of victory in the simulated season - combined win percentage of all defeated opponents. |
| `standings.sos` | Float64 | Strength of schedule in the simulated season - combined win percentage of all opponents faced. |
| `standings.div_rank` | Int64 | Division rank (1-4) in the simulated season after the NFL division tiebreakers. |
| `standings.div_tie_broken_by` | String | Tiebreaker step that resolved the division rank in this simulated season; null when no tiebreaker was needed. |
| `standings.conf_rank` | Int64 | Conference rank (playoff seed) in the simulated season after the NFL conference tiebreakers; null beyond `playoff_seeds`. |
| `standings.conf_tie_broken_by` | String | Tiebreaker step that resolved the conference rank in this simulated season; null when no tiebreaker was needed. |
| `standings.exit` | String | Round of the team's final game in the simulated season - REG, WC, DIV, CON, SB, or SB_WIN for the Super Bowl winner. |
| `standings.draft_rank` | Int64 | Draft pick position (1 = first overall) in the simulated season (present when sim_include="DRAFT"). |
| `standings.draft_tie_broken_by` | String | Tiebreaker step that resolved the draft rank in this simulated season; null when no tiebreaker was needed. |
| `games.sim` | Int64 | Simulated season identifier the game row belongs to. |
| `games.game_type` | String | Game type - REG for regular season or the playoff round (WC, DIV, CON, SB). |
| `games.week` | Int64 | Week number of the game; simulated playoff rounds are numbered from the last regular season week (+1 for WC through +4 for SB). |
| `games.away_team` | String | Team abbreviation of the away team (simulated playoff matchups are filled by seed). |
| `games.home_team` | String | Team abbreviation of the home team (simulated playoff matchups are filled by seed). |
| `games.away_rest` | Int64 | Days of rest for the away team before the game. |
| `games.home_rest` | Int64 | Days of rest for the home team before the game (14 for the top seed's divisional round game). |
| `games.location` | String | Game site indicator - "Home" or "Neutral" (Super Bowl). |
| `games.result` | Int64 | Home margin (home score minus away score); real where the input schedule had one, simulated otherwise. |
| `overall.conf` | String | Conference of the team (AFC or NFC). |
| `overall.division` | String | Division of the team (e.g. "AFC East"). |
| `overall.team` | String | Team abbreviation. |
| `overall.wins` | Float64 | Mean regular season wins across all simulated seasons (ties counted as half a win). |
| `overall.playoff` | Float64 | Share of simulated seasons in which the team made the playoffs (conference rank within `playoff_seeds`). |
| `overall.div1` | Float64 | Share of simulated seasons in which the team won its division. |
| `overall.seed1` | Float64 | Share of simulated seasons in which the team earned the conference number one seed. |
| `overall.won_conf` | Float64 | Share of simulated seasons in which the team won the conference championship; null when sim_include="REG". |
| `overall.won_sb` | Float64 | Share of simulated seasons in which the team won the Super Bowl; null when sim_include="REG". |
| `overall.draft1` | Float64 | Share of simulated seasons in which the team held the first overall draft pick; null unless sim_include="DRAFT". |
| `overall.draft5` | Float64 | Share of simulated seasons in which the team held a top-five draft pick; null unless sim_include="DRAFT". |
| `team_wins.team` | String | Team abbreviation. |
| `team_wins.wins` | Float64 | Half-win line the over/under probabilities are evaluated against (0, 0.5, ... up to the number of regular season games). |
| `team_wins.over_prob` | Float64 | Probability across simulated seasons that the team's outright win total exceeds the line. |
| `team_wins.under_prob` | Float64 | Probability across simulated seasons that the team's outright win total falls below the line (exact pushes are the remainder). |
| `game_summary.game_type` | String | Game type of the matchup - REG for regular season or the playoff round (WC, DIV, CON, SB). |
| `game_summary.week` | Int64 | Week number of the matchup. |
| `game_summary.away_team` | String | Team abbreviation of the away team in the matchup. |
| `game_summary.home_team` | String | Team abbreviation of the home team in the matchup. |
| `game_summary.away_wins` | Int64 | Number of simulated seasons in which the away team won the matchup. |
| `game_summary.home_wins` | Int64 | Number of simulated seasons in which the home team won the matchup. |
| `game_summary.ties` | Int64 | Number of simulated seasons in which the matchup ended in a tie. |
| `game_summary.result` | Float64 | Mean home margin of the matchup across the simulated seasons in which it was played. |
| `game_summary.games_played` | Int64 | Number of simulated seasons in which this exact matchup occurred (playoff pairings only arise in the simulations that produce them). |
| `game_summary.away_percentage` | Float64 | Share of played simulations won by the away team, with ties counted as half a win. |
| `game_summary.home_percentage` | Float64 | Share of played simulations won by the home team, with ties counted as half a win. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | On missing columns, more than one season, no games to simulate, or invalid argument values. |

**Example**

```python
import sportsdataverse.nfl as nfl
games = nfl.load_schedules([2024])
sim = nfl.nfl_simulations(games, simulations=1000, seed=42)
print(sim["overall"].head())

# Custom initial ELO ratings

sim = nfl.nfl_simulations(games, simulations=500, seed=1,
                          elo={"KC": 1700, "BUF": 1650})

# Pipeline next step (one line)

sim["overall"].sort("won_sb", descending=True).head()
```

### nfl_usage_projection {#nfl_usage_projection}

`nfl_usage_projection(seasons: 'List[int]', target_season: 'int', *, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Project next-season target share, air-yards share, and WOPR.

Projects each player's shares via the shared Marcel blend
(`sportsdataverse.nfl.nfl_projection._marcel_blend` — the same
recency/shrinkage engine as the rate projection), assigns each player to
their most recent team, **renormalizes shares within each projected team to
sum to 1.0** (the share invariant), and converts shares to volumes with a
team-level carry-forward of pass attempts (team targets) and air yards.
As-of-date clean: only seasons strictly before `target_season` are used.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `List[int]` |  | History seasons to load. |
| `target_season` | `int` |  | The season being projected. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. |

**Returns**

`player_id:Utf8, target_season:Int64, position_group:Utf8, proj_team:Utf8, proj_target_share:Float64, proj_air_yards_share:Float64, proj_wopr:Float64, proj_targets:Float64, proj_air_yards:Float64`. Empty history returns a zero-row frame.

| col_name | type | description |
|---|---|---|
| `player_id` | String | nflverse gsis player id (character join key). |
| `target_season` | Int64 | The season being projected (features use strictly earlier seasons only). |
| `position_group` | String | nflverse offensive position group. |
| `proj_team` | String | Most recent team (max season, tiebreak most targets) - the renormalization group. |
| `proj_target_share` | Float64 | Projected share of team targets - Marcel share blend renormalized to sum to 1.0 within proj_team. |
| `proj_air_yards_share` | Float64 | Projected share of team air yards, renormalized within proj_team. |
| `proj_wopr` | Float64 | Projected weighted opportunity rating - 1.5 x proj_target_share + 0.7 x proj_air_yards_share. |
| `proj_targets` | Float64 | Projected targets - proj_target_share x team pass-target carry-forward. |
| `proj_air_yards` | Float64 | Projected receiving air yards - proj_air_yards_share x team air-yards carry-forward. |

**Example**

```python
from sportsdataverse.nfl.nfl_usage_projection import nfl_usage_projection
usage = nfl_usage_projection([2021, 2022, 2023], 2024)
usage.sort("proj_wopr", descending=True).head()
```

### opponent_adjusted_ridge {#opponent_adjusted_ridge}

`opponent_adjusted_ridge(plays: 'pl.DataFrame', *, off_col: 'str', def_col: 'str', home_col: 'str', resp_col: 'str', lam: 'float', penalize_home: 'bool | float' = False, hfa_col: 'str | None' = None, weight_col: 'str | None' = None, home_prior: 'float' = 0.0) -> 'tuple[pl.DataFrame, float, float]'`

Ridge-regress `resp_col` on offense + defense team indicators + HFA.

League-agnostic (column names are arguments): builds the full offense/defense-indicator +
intercept + home design and solves the ridge normal equations `beta = (X'WX + lam*R)^-1
X'Wy`. Only team coefficients are penalized; the intercept (and, unless `penalize_home`,
the home term) is free. Moved (T7.2) from `sportsdataverse.nfl.nfl_ratings`. Callers: NFL
ratings, CFB adjusted EPA (via `hfa_col`) and basketball team strength (via `weight_col`);
`cfb_ratings` uses the different `dropped_level_ridge`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame` |  | One row per play. Rows with a null `off_col` / `def_col` / `resp_col` must be filtered by the caller. |
| `off_col` | `str` |  | Column naming the offense (possession) team. |
| `def_col` | `str` |  | Column naming the defense team. |
| `home_col` | `str` |  | Column naming the home team (HFA indicator is `off_col == home_col`). |
| `resp_col` | `str` |  | Numeric response column (e.g. `epa`). |
| `lam` | `float` |  | Ridge penalty applied to the team coefficients. |
| `penalize_home` | `bool \| float` | `False` | Also penalize the home-field coefficient (default False): True by `lam`, a number by that penalty, pulling it toward `home_prior`. |
| `hfa_col` | `str \| None` | `None` | Numeric column used as the home regressor as-is (e.g. CFB's `+1` home offense / `0` neutral site / `-1` away), in place of the `off_col == home_col` indicator, which then goes unused. Must not contain nulls (raises `ValueError`). |
| `weight_col` | `str \| None` | `None` | Optional per-row weight `W` (each finite and > 0, else `ValueError`): a row standing for that many identical rows, with `resp_col` their mean, gives the uncollapsed fit's coefficients. |
| `home_prior` | `float` | `0.0` | The value a penalized home coefficient shrinks toward (default 0; with no home contrast it is the returned home coefficient). |

**Returns**

A `(frame, intercept, home_coef)` tuple: `frame` has one row per team (`team_id` Utf8, `off_coef` / `def_coef` Float64); `intercept` is the league baseline; `home_coef` the fitted HFA in response units. Zero-row frame + `(0.0, 0.0)` on empty input.

**Example**

```python
from sportsdataverse.nfl.nfl_ratings import opponent_adjusted_ridge
frame, intercept, hfa = opponent_adjusted_ridge(
    plays, off_col="posteam", def_col="defteam",
    home_col="home_team", resp_col="epa", lam=200.0,
)
frame.sort("off_coef", descending=True).head()
```

### pressure_pairs {#pressure_pairs}

`pressure_pairs(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Per (season, off_team, def_team) dropbacks + pressures (matchup grid).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | nflverse play-by-play with `season`, `posteam`, `defteam` and the dropback / pressure flags. |

**Returns**

One row per (`season`, `off_team`, `def_team`) matchup, with `dropbacks` and `pressures` (Int64), sorted by season and teams. A zero-row frame with that schema when the input has no dropbacks.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the matchup aggregate. |
| `off_team` | String | Offense team abbreviation. |
| `def_team` | String | Defense team abbreviation. |
| `dropbacks` | Int64 | Offense dropbacks in the matchup. |
| `pressures` | Int64 | Sacks plus QB hits in the matchup. |

### special_teams_ratings {#special_teams_ratings}

`special_teams_ratings(plays: 'pl.DataFrame', *, config: 'RatingsConfig | None' = None) -> 'pl.DataFrame'`

One row per team: opponent-adjusted special-teams EPA per play.

Reuses `opponent_adjusted_ridge` (no forked solver) restricted to
`special == 1` plays with `resp_col="epa"`; `adj_st_epa` is the
`off_coef` (the special-teams unit acting as "offense" on the play).
Teams appearing anywhere in `plays` but on no special-teams play get
the documented neutral fill `adj_st_epa = 0.0`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame` |  | An `load_nfl_pbp`-schema frame carrying `posteam`, `defteam`, `home_team`, `epa`, `special`. Not pre-filtered -- this function selects the ST plays itself. |
| `config` | `RatingsConfig \| None` | `None` | Tuning knobs (only `ridge_lambda` is consulted); defaults to `RatingsConfig`. |

**Returns**

One row per `team_id` (Utf8) with `adj_st_epa` (Float64). Zero-row, correctly-typed when `plays` is empty.

| col_name | type | description |
|---|---|---|
| `team_id` | String |  |
| `adj_st_epa` | Float64 |  |

**Example**

```python
from sportsdataverse.nfl.nfl_ratings import special_teams_ratings
st = special_teams_ratings(pbp)
st.sort("adj_st_epa", descending=True).head()
```

### team_pressure_rates {#team_pressure_rates}

`team_pressure_rates(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Per (season, team) raw pressure rates, both sides of the ball.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | nflverse-format pbp with `season` / `posteam` / `defteam` / `qb_dropback` / `sack` / `qb_hit`. |

**Returns**

Per `(season, team)`: `dropbacks_off`, `pressures_allowed`, `pressure_rate_allowed`, `dropbacks_def`, `pressures_generated`, `pressure_rate_generated`. Empty input yields a zero-row frame.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the aggregate. |
| `team` | String | Team abbreviation. |
| `dropbacks_off` | Int64 | Offensive dropbacks (qb_dropback plays). |
| `pressures_allowed` | Int64 | Sacks plus QB hits allowed on the team's own dropbacks. |
| `pressure_rate_allowed` | Float64 | pressures_allowed / dropbacks_off. |
| `dropbacks_def` | Int64 | Opponent dropbacks faced on defense. |
| `pressures_generated` | Int64 | Sacks plus QB hits generated against opponent dropbacks. |
| `pressure_rate_generated` | Float64 | pressures_generated / dropbacks_def. |

**Example**

```python
from sportsdataverse.nfl import load_nfl_pbp
from sportsdataverse.nfl.nfl_line_grades import team_pressure_rates
rates = team_pressure_rates(load_nfl_pbp([2023]))
print(rates.sort("pressure_rate_generated", descending=True).head())
```

### touchback_yardline_expr {#touchback_yardline_expr}

`touchback_yardline_expr(season: 'pl.Expr') -> 'pl.Expr'`

Polars form of `touchback_yardline` for a `season` column expression.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Expr` |  | Integer season expression (`pl.col("season")`). |

**Returns**

An `Int64` expression of the touchback yards-to-endzone per row.

**Example**

```python
import polars as pl
from sportsdataverse.nfl.model_vars import touchback_yardline_expr

df = pl.DataFrame({"season": [2015, 2016, 2024, 2025]})
print(df.select(touchback_yardline_expr(pl.col("season"))).to_series().to_list())
```
