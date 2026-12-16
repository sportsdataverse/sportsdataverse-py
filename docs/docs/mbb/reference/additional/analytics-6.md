---
title: "Men's college basketball — additional Python functions — Analytics: mbb_team–ncaa_mbb"
sidebar_label: "Analytics: mbb_team–ncaa_mbb"
sidebar_position: 20
description: "Men's college basketball — additional Python functions — Analytics: mbb_team–ncaa_mbb — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — Analytics: mbb_team–ncaa_mbb

### mbb_team_strength {#mbb_team_strength}

`mbb_team_strength(seasons: 'int | list[int]', *, league: 'str' = 'mens', prior: 'str | None' = 'last_season', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

College team strength: adjusted ratings, SOS, SOV, tempo and the four factors.

One row per team and season, with two adjusted-rating methods. `adj_*_rtg` are the
published college ratings (`load_mbb_ratings` / `load_wbb_ratings`, a fixed point on ESPN
box scores). `adj_*_rtg_ridge` are the NBA / WNBA possession ridge on the stats.ncaa.org
possessions (points per 100 against an average Division I opponent on a neutral court; home
court fitted, neutral sites from ESPN, non-Division I opponents left out). SOS is the mean
opponent `adj_net_rtg` over the team's completed ESPN games (unrated opponents left out),
SOV the same over its wins. Bracketology and the season sims keep the fixed point.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2025` is 2024-25). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (`sportsdataverse.wbb.wbb_team_strength.wbb_team_strength`). |
| `prior` | `str \| None` | `'last_season'` | The ridge's prior. `"last_season"` (default) shrinks each team toward its previous season-end ridge rating regressed by `~sportsdataverse._common.team_strength.COLLEGE_RIDGE_PRIOR_REGRESSION` toward its conference's mean last season (the team mean when the conference has fewer than 7 rated teams), instead of toward average, never faded, at `~sportsdataverse._common.team_strength.COLLEGE_RIDGE_PRIOR_LAMBDA` (`~sportsdataverse._common.team_strength.last_season_prior`; the previous season, and its schedule for the conferences, are loaded when `seasons` does not hold it). `None` shrinks toward average. The published college ratings (`adj_*_rtg`) take no prior either way. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, team_id)`; `team_id` is the ESPN team id (Int64). `games`, `poss` / `opp_poss`, `pts` / `opp_pts` are the season totals from the NCAA possessions; `wins` / `losses` come from ESPN's completed games. The rated metrics are `adj_off_rtg`, `adj_def_rtg`, `adj_net_rtg`, `sos`, `sov`, `adj_off_rtg_ridge`, `adj_def_rtg_ridge`, `adj_net_rtg_ridge` and the BB-D3 rates (`off_rtg`, `def_rtg`, `net_rtg`, `pace`, the four factors and the four against). Each has `<m>_rank` (1 = best; `adj_def_rtg`, `adj_def_rtg_ridge`, `def_rtg`, `tov_pct` and the opponent shooting, rebounding and free-throw rates rank low first; `sos` ranks the hardest schedule first), `<m>_pct` (the Weibull percentile) and `<m>_n` (possessions for the ratings, rated games for SOS, the clock in regulation games for pace, wins over rated opponents for SOV). Ranks are within the season, among teams with at least half the most games (which leaves out the non-D1 opponents), the BB-D3 rates' also behind their `~sportsdataverse._common.rate_gates.TEAM_MIN_N` gate, and null under five teams. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `team_id` | Int64 | ESPN team id. Non-D1 opponents have none and get no row. |
| `games` | Int64 | Games with at least one possession in the season (from the possession release). |
| `wins` | Int64 | Wins in the season's completed ESPN games. |
| `losses` | Int64 | Losses in the season's completed ESPN games. |
| `poss` | Int64 | Offensive possessions in the season, counted from possession rows. |
| `opp_poss` | Int64 | Defensive possessions in the season (the opponents' offensive possessions). |
| `pts` | Int64 | Points scored on the team's offensive possessions in the season. |
| `opp_pts` | Int64 | Points allowed on the team's defensive possessions in the season. |
| `adj_off_rtg` | Float64 | Adjusted offensive rating: points per 100 possessions against an average defense, from the published college ratings (adj_o, the mbb_team_ratings fixed point). |
| `adj_def_rtg` | Float64 | Adjusted defensive rating: points allowed per 100 possessions against an average offense, from the published college ratings (adj_d); lower is better. |
| `adj_net_rtg` | Float64 | Adjusted net rating: adj_off_rtg minus adj_def_rtg. |
| `sos` | Float64 | Strength of schedule: the mean adj_net_rtg of the opponents of the team's completed games, one weight per game (an opponent met four times counts four times). Opponents with no rating are left out. |
| `sov` | Float64 | Strength of victory: the mean adj_net_rtg of the opponents the team beat, one weight per win; null with no win. |
| `off_rtg` | Float64 | Offensive rating: points scored per 100 offensive possessions. |
| `def_rtg` | Float64 | Defensive rating: points allowed per 100 defensive possessions. |
| `net_rtg` | Float64 | Net rating: off_rtg minus def_rtg. |
| `pace` | Float64 | Pace: possessions per 40 minutes, the mean of poss and opp_poss over the game clock those possessions used. |
| `efg_pct` | Float64 | Effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. Game-level, from the NCAA team box. |
| `tov_pct` | Float64 | Turnovers per offensive possession, as a fraction. Game-level, from the NCAA team box. |
| `orb_pct` | Float64 | Offensive rebound rate: offensive rebounds over offensive-rebound chances (own OREB plus the defense's DREB), as a fraction. Game-level, from the NCAA team box. |
| `ft_rate` | Float64 | Free-throw rate, FTA / FGA. Game-level, from the NCAA team box. |
| `opp_efg_pct` | Float64 | Opponents' effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. Game-level, from the NCAA team box. |
| `opp_tov_pct` | Float64 | Opponents' turnovers per possession (turnovers forced), as a fraction. Game-level, from the NCAA team box. |
| `opp_orb_pct` | Float64 | Opponents' offensive rebound rate, as a fraction (one minus the team's defensive rebound rate). Game-level, from the NCAA team box. |
| `opp_ft_rate` | Float64 | Opponents' free-throw rate, FTA / FGA. Game-level, from the NCAA team box. |
| `adj_off_rtg_rank` | Float64 | Rank of adj_off_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `adj_def_rtg_rank` | Float64 | Rank of adj_def_rtg within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `adj_net_rtg_rank` | Float64 | Rank of adj_net_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `sos_rank` | Float64 | Rank of sos within the season (the highest value ranks 1; the hardest schedule ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `sov_rank` | Float64 | Rank of sov within the season (the highest value ranks 1; the strongest wins rank 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `off_rtg_rank` | Float64 | Rank of off_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose off_rtg_n is at least 270 offensive possessions (the sample at which the rate is half signal, rate_gates); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `def_rtg_rank` | Float64 | Rank of def_rtg within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose def_rtg_n is at least 460 defensive possessions (the sample at which the rate is half signal, rate_gates); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `net_rtg_rank` | Float64 | Rank of net_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose net_rtg_n is at least 430 possessions (offense plus defense) (the sample at which the rate was, on the fit seasons, half signal, rate_gates); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `pace_rank` | Float64 | Rank of pace within the season (the highest value ranks 1; pace has no better direction; ties average), among teams that played at least half the most games any team played in the season, whose pace_n is at least 4 games (the sample at which the rate is half signal, rate_gates); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `efg_pct_rank` | Float64 | Rank of efg_pct within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose efg_pct_n is at least 500 field-goal attempts (the sample at which the rate is half signal, rate_gates); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `tov_pct_rank` | Float64 | Rank of tov_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose tov_pct_n is at least 450 offensive possessions (the sample at which the rate is half signal, rate_gates); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `orb_pct_rank` | Float64 | Rank of orb_pct within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose orb_pct_n is at least 160 offensive-rebound chances (the sample at which the rate is half signal, rate_gates); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `ft_rate_rank` | Float64 | Rank of ft_rate within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose ft_rate_n is at least 530 field-goal attempts (the sample at which the rate is half signal, rate_gates); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_efg_pct_rank` | Float64 | Rank of opp_efg_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_efg_pct_n is at least 630 opponent field-goal attempts (the sample at which the rate was, on the fit seasons, half signal, rate_gates); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_tov_pct_rank` | Float64 | Rank of opp_tov_pct within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_tov_pct_n is at least 340 defensive possessions (the sample at which the rate was, on the fit seasons, half signal, rate_gates); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_orb_pct_rank` | Float64 | Rank of opp_orb_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_orb_pct_n is at least 330 opponent offensive-rebound chances (the sample at which the rate was, on the fit seasons, half signal, rate_gates); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_ft_rate_rank` | Float64 | Rank of opp_ft_rate within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_ft_rate_n is at least 450 opponent field-goal attempts (the sample at which the rate was, on the fit seasons, half signal, rate_gates); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `adj_off_rtg_pct` | Float64 | Percentile of adj_off_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_def_rtg_pct` | Float64 | Percentile of adj_def_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_net_rtg_pct` | Float64 | Percentile of adj_net_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `sos_pct` | Float64 | Percentile of sos within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `sov_pct` | Float64 | Percentile of sov within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `off_rtg_pct` | Float64 | Percentile of off_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `def_rtg_pct` | Float64 | Percentile of def_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `net_rtg_pct` | Float64 | Percentile of net_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `pace_pct` | Float64 | Percentile of pace within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `efg_pct_pct` | Float64 | Percentile of efg_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `tov_pct_pct` | Float64 | Percentile of tov_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `orb_pct_pct` | Float64 | Percentile of orb_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `ft_rate_pct` | Float64 | Percentile of ft_rate within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_efg_pct_pct` | Float64 | Percentile of opp_efg_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_tov_pct_pct` | Float64 | Percentile of opp_tov_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_orb_pct_pct` | Float64 | Percentile of opp_orb_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_ft_rate_pct` | Float64 | Percentile of opp_ft_rate within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_off_rtg_n` | Int64 | Sample size of adj_off_rtg: the team's offensive possessions in the season. |
| `adj_def_rtg_n` | Int64 | Sample size of adj_def_rtg: the team's defensive possessions in the season. |
| `adj_net_rtg_n` | Int64 | Sample size of adj_net_rtg: the team's offensive plus defensive possessions in the season. |
| `sos_n` | Int64 | Sample size of sos: the completed games against a rated opponent. |
| `sov_n` | Int64 | Sample size of sov: the wins against a rated opponent. |
| `off_rtg_n` | Int64 | Sample size of off_rtg: the team's offensive possessions in the season. |
| `def_rtg_n` | Int64 | Sample size of def_rtg: the team's defensive possessions in the season. |
| `net_rtg_n` | Int64 | Sample size of net_rtg: the team's offensive plus defensive possessions in the season. |
| `pace_n` | Int64 | Sample size of pace: the game clock the season's possessions used, in regulation games (48 minutes, 40 in the WNBA and college), rounded: about the games played, overtime adding a little. |
| `efg_pct_n` | Int64 | Sample size of efg_pct: the team's field-goal attempts in the season, 0 when the rate is null. |
| `tov_pct_n` | Int64 | Sample size of tov_pct: the NCAA team box's possessions (o_poss) in the season, 0 when the rate is null. |
| `orb_pct_n` | Int64 | Sample size of orb_pct: the team's offensive-rebound chances in the season, 0 when the rate is null. |
| `ft_rate_n` | Int64 | Sample size of ft_rate: the team's field-goal attempts in the season, 0 when the rate is null. |
| `opp_efg_pct_n` | Int64 | Sample size of opp_efg_pct: the opponents' field-goal attempts in the season, 0 when the rate is null. |
| `opp_tov_pct_n` | Int64 | Sample size of opp_tov_pct: the opponents' NCAA team-box possessions in the season, 0 when the rate is null. |
| `opp_orb_pct_n` | Int64 | Sample size of opp_orb_pct: the opponents' offensive-rebound chances in the season, 0 when the rate is null. |
| `opp_ft_rate_n` | Int64 | Sample size of opp_ft_rate: the opponents' field-goal attempts in the season, 0 when the rate is null. |
| `adj_off_rtg_ridge` | Float64 | Adjusted offensive rating, possession-ridge method: points per 100 possessions against an average Division I defense on a neutral court. The NBA / WNBA ridge (possession_ridge_ratings) on the ncaa_mbb_possessions release, penalty COLLEGE_RIDGE_LAMBDA, home court fitted and ESPN neutral sites; possessions against a non-Division I opponent left out. Published beside the fixed-point adj_off_rtg, which it does not replace. |
| `adj_def_rtg_ridge` | Float64 | Adjusted defensive rating, possession-ridge method: points allowed per 100 possessions against an average Division I offense on a neutral court; lower is better. |
| `adj_net_rtg_ridge` | Float64 | Adjusted net rating, possession-ridge method: adj_off_rtg_ridge minus adj_def_rtg_ridge. |
| `adj_off_rtg_ridge_rank` | Float64 | Rank of adj_off_rtg_ridge within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `adj_def_rtg_ridge_rank` | Float64 | Rank of adj_def_rtg_ridge within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `adj_net_rtg_ridge_rank` | Float64 | Rank of adj_net_rtg_ridge within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `adj_off_rtg_ridge_pct` | Float64 | Percentile of adj_off_rtg_ridge within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_def_rtg_ridge_pct` | Float64 | Percentile of adj_def_rtg_ridge within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_net_rtg_ridge_pct` | Float64 | Percentile of adj_net_rtg_ridge within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_off_rtg_ridge_n` | Int64 | Sample size of adj_off_rtg_ridge: the team's offensive possessions in the season, counting any against a non-Division I opponent that the fit leaves out. |
| `adj_def_rtg_ridge_n` | Int64 | Sample size of adj_def_rtg_ridge: the team's defensive possessions in the season, counting any against a non-Division I opponent that the fit leaves out. |
| `adj_net_rtg_ridge_n` | Int64 | Sample size of adj_net_rtg_ridge: the team's offensive plus defensive possessions in the season, counting any against a non-Division I opponent that the fit leaves out. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`, or `prior` is not `"last_season"` or None. |

**Example**

```python
from sportsdataverse.mbb.mbb_team_strength import mbb_team_strength
strength = mbb_team_strength(2025)
strength.sort("adj_net_rtg_rank").select("team_id", "adj_net_rtg", "sos", "sov").head()

# The two methods side by side

strength.select("team_id", "adj_net_rtg_rank", "adj_net_rtg_ridge_rank").head()
```

### mbb_tournament_ineligible {#mbb_tournament_ineligible}

`mbb_tournament_ineligible(seasons: 'list[int] | None' = None, *, league: 'str | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Division I basketball programs that could not play in the NCAA tournament, per season.

A bundled, hand-curated list (2010-2027): programs reclassifying to Division I (four seasons
from Division II until 2025, three since the NCAA's January 2025 rule; St. Thomas came from
Division III), and APR, NCAA-infractions and self-imposed postseason bans. Every row cites
its source. The college season products (bracketology, season sim, strength of schedule) use
it by default to set `eligible`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `list[int] \| None` | `None` | Seasons to keep, as the end year (`2024` is 2023-24). `None` keeps all. |
| `league` | `str \| None` | `None` | `"mens"`, `"womens"`, or `None` for both. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per ineligible `(season, league, team_id)`: `season, league, team_id` (ESPN team id, Utf8), `team`, `reason` (`reclassifying`, `apr_ban`, `infractions_ban`, `self_imposed_ban` or `other`), `detail`, `source_url` and `confidence` (`high` / `medium`).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, as the end year (2024 is 2023-24). |
| `league` | String | mens or womens. |
| `team_id` | String | ESPN team id (Utf8). |
| `team` | String | School name of the barred program, as ESPN spells it. |
| `reason` | String | Why the program was barred: reclassifying, apr_ban, infractions_ban, self_imposed_ban or other. |
| `detail` | String | Short note on the row, such as the reclassification year or the case behind the ban. |
| `source_url` | String | The source that documents the row. |
| `confidence` | String | How well the source documents the row: high (the NCAA, the school or the conference says so) or medium (a secondary source). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"`, `"womens"` or `None`. |

**Example**

```python
from sportsdataverse.mbb import mbb_tournament_ineligible
barred = mbb_tournament_ineligible([2023], league="mens")

# Pipeline next step (one line)

barred.filter(pl.col("reason") == "reclassifying").get_column("team").to_list()
```

### mbb_tournament_run_players {#mbb_tournament_run_players}

`mbb_tournament_run_players(seasons: 'int | list[int]', *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Each player's totals and per-game line over a run, against the player's regular season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2025` is 2024-25). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per player who played in a final game of the run, keyed `(season, run_id, team_id, athlete_id)`: the columns of `sportsdataverse.nba.nba_playoff_series.nba_playoff_series_players` (totals, `<stat>_pg`, `ts_pct`, `reg_games` / `reg_<stat>_pg` / `reg_ts_pct` and the shift `<stat>_pg_diff` / `ts_pct_diff`). The regular season leaves out the conference tournament games.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `run_id` | String | Run key: '{season}-{tournament_key}-{ESPN team id}', one team's games in one tournament. |
| `team_id` | Int64 | ESPN team id of the player's team in the run. |
| `athlete_id` | Int64 | ESPN athlete id (joins the ESPN rosters and player box scores). |
| `athlete_display_name` | String | The player's name. |
| `games` | Int64 | Run games played (not marked did-not-play, with minutes or any box count). |
| `min` | Float64 | Total minutes in the run. |
| `pts` | Int64 | Total points in the run: the sum of the player's ESPN game boxes. |
| `fgm` | Int64 | Total field goals made in the run: the sum of the player's ESPN game boxes. |
| `fga` | Int64 | Total field goals attempted in the run: the sum of the player's ESPN game boxes. |
| `fg3m` | Int64 | Total three-pointers made in the run: the sum of the player's ESPN game boxes. |
| `fg3a` | Int64 | Total three-pointers attempted in the run: the sum of the player's ESPN game boxes. |
| `ftm` | Int64 | Total free throws made in the run: the sum of the player's ESPN game boxes. |
| `fta` | Int64 | Total free throws attempted in the run: the sum of the player's ESPN game boxes. |
| `oreb` | Int64 | Total offensive rebounds in the run: the sum of the player's ESPN game boxes. |
| `dreb` | Int64 | Total defensive rebounds in the run: the sum of the player's ESPN game boxes. |
| `reb` | Int64 | Total total rebounds in the run: the sum of the player's ESPN game boxes. |
| `ast` | Int64 | Total assists in the run: the sum of the player's ESPN game boxes. |
| `stl` | Int64 | Total steals in the run: the sum of the player's ESPN game boxes. |
| `blk` | Int64 | Total blocks in the run: the sum of the player's ESPN game boxes. |
| `tov` | Int64 | Total turnovers in the run: the sum of the player's ESPN game boxes. |
| `pf` | Int64 | Total personal fouls in the run: the sum of the player's ESPN game boxes. |
| `min_pg` | Float64 | Minutes per run game played. |
| `pts_pg` | Float64 | Points per run game played. |
| `reb_pg` | Float64 | Total rebounds per run game played. |
| `ast_pg` | Float64 | Assists per run game played. |
| `stl_pg` | Float64 | Steals per run game played. |
| `blk_pg` | Float64 | Blocks per run game played. |
| `tov_pg` | Float64 | Turnovers per run game played. |
| `fg3m_pg` | Float64 | Three-pointers made per run game played. |
| `ts_pct` | Float64 | True shooting in the run: PTS / (2 * (FGA + 0.44 * FTA)); null with no attempts. |
| `reg_games` | Int64 | Regular-season games played, without the conference-tournament games (every team the player played for); null with none. |
| `reg_min_pg` | Float64 | Minutes per regular-season game played. |
| `reg_pts_pg` | Float64 | Points per regular-season game played. |
| `reg_reb_pg` | Float64 | Total rebounds per regular-season game played. |
| `reg_ast_pg` | Float64 | Assists per regular-season game played. |
| `reg_stl_pg` | Float64 | Steals per regular-season game played. |
| `reg_blk_pg` | Float64 | Blocks per regular-season game played. |
| `reg_tov_pg` | Float64 | Turnovers per regular-season game played. |
| `reg_fg3m_pg` | Float64 | Three-pointers made per regular-season game played. |
| `reg_ts_pct` | Float64 | True shooting over the player's regular season. |
| `min_pg_diff` | Float64 | min_pg - reg_min_pg: the run against the player's regular season (positive is up). |
| `pts_pg_diff` | Float64 | pts_pg - reg_pts_pg: the run against the player's regular season (positive is up). |
| `reb_pg_diff` | Float64 | reb_pg - reg_reb_pg: the run against the player's regular season (positive is up). |
| `ast_pg_diff` | Float64 | ast_pg - reg_ast_pg: the run against the player's regular season (positive is up). |
| `stl_pg_diff` | Float64 | stl_pg - reg_stl_pg: the run against the player's regular season (positive is up). |
| `blk_pg_diff` | Float64 | blk_pg - reg_blk_pg: the run against the player's regular season (positive is up). |
| `tov_pg_diff` | Float64 | tov_pg - reg_tov_pg: the run against the player's regular season (positive is up). |
| `fg3m_pg_diff` | Float64 | fg3m_pg - reg_fg3m_pg: the run against the player's regular season (positive is up). |
| `ts_pct_diff` | Float64 | ts_pct - reg_ts_pct. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb.mbb_tournament_runs import mbb_tournament_run_players
mbb_tournament_run_players(2025).sort("pts_pg_diff", descending=True).head()
```

### mbb_tournament_run_teams {#mbb_tournament_run_teams}

`mbb_tournament_run_teams(seasons: 'int | list[int]', *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Each run's record and box totals: the sum of the team's game boxes in the tournament.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2025` is 2024-25). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per run with a final game, keyed `(season, run_id, team_id)` with the run's `tournament_name` and `tournament_kind` (`ncaa`, `conference` or `postseason`, as on `mbb_tournament_runs`) and `team_abbreviation`: `games`, `wins`, `losses`, `pts`, `opp_pts` and the summed counts `fgm`, `fga`, `fg3m`, `fg3a`, `ftm`, `fta`, `oreb`, `dreb`, `reb`, `ast`, `stl`, `blk`, `tov`, `pf`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `run_id` | String | Run key: '{season}-{tournament_key}-{ESPN team id}', one team's games in one tournament. |
| `tournament_name` | String | The run's tournament name, as on its tournament_runs rows. |
| `tournament_kind` | String | The run's tournament kind, as on its tournament_runs rows: ncaa (the NCAA tournament), conference (a conference tournament) or postseason (the NIT, WNIT, CBI, Crown, WBIT and other postseason events). |
| `team_id` | Int64 | ESPN team id of the row's team (joins the ESPN schedule and team box scores). |
| `team_abbreviation` | String | Team abbreviation. |
| `games` | Int64 | Final games in the run. |
| `wins` | Int64 | Games the team won in the tournament run, counting its final games only. |
| `losses` | Int64 | Games the team lost in the tournament run, counting its final games only. |
| `opp_pts` | Int64 | Opponent points over the run's final games. |
| `pts` | Int64 | Total points over the run's final games: the sum of the team's ESPN game boxes. |
| `fgm` | Int64 | Total field goals made over the run's final games: the sum of the team's ESPN game boxes. |
| `fga` | Int64 | Total field goals attempted over the run's final games: the sum of the team's ESPN game boxes. |
| `fg3m` | Int64 | Total three-pointers made over the run's final games: the sum of the team's ESPN game boxes. |
| `fg3a` | Int64 | Total three-pointers attempted over the run's final games: the sum of the team's ESPN game boxes. |
| `ftm` | Int64 | Total free throws made over the run's final games: the sum of the team's ESPN game boxes. |
| `fta` | Int64 | Total free throws attempted over the run's final games: the sum of the team's ESPN game boxes. |
| `oreb` | Int64 | Total offensive rebounds over the run's final games: the sum of the team's ESPN game boxes. |
| `dreb` | Int64 | Total defensive rebounds over the run's final games: the sum of the team's ESPN game boxes. |
| `reb` | Int64 | Total total rebounds over the run's final games: the sum of the team's ESPN game boxes. |
| `ast` | Int64 | Total assists over the run's final games: the sum of the team's ESPN game boxes. |
| `stl` | Int64 | Total steals over the run's final games: the sum of the team's ESPN game boxes. |
| `blk` | Int64 | Total blocks over the run's final games: the sum of the team's ESPN game boxes. |
| `tov` | Int64 | Total turnovers over the run's final games: the sum of the team's ESPN game boxes. |
| `pf` | Int64 | Total personal fouls over the run's final games: the sum of the team's ESPN game boxes. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb.mbb_tournament_runs import mbb_tournament_run_teams
mbb_tournament_run_teams(2025).sort("wins", descending=True).head()
```

### mbb_tournament_runs {#mbb_tournament_runs}

`mbb_tournament_runs(seasons: 'int | list[int]', *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Every tournament game, once per side, keyed to that team's run, with the run's record after it.

A run is one team's games in one tournament. The games are the postseason (ESPN
`season_type` 3: the NCAA tournament from the First Four, the NIT / WNIT, the CBI, the
Crown, the WBIT ...) and the conference tournaments (a `tournament_id` with a conference
group, from mid-February). `run_id` is `"{season}-{tournament_key}-{team_id}"`;
`tournament_key` is ESPN's `tournament_id`, or the headline's event name where the id is
missing (older seasons). A conference tournament ESPN did not tag is not a run.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2025` is 2024-25). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (`sportsdataverse.wbb.wbb_tournament_runs.wbb_tournament_runs`). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

Two rows per tournament game (one per side): `season`, `run_id`, `tournament_key`, `tournament_id`, `tournament_name` (the event name most of its headlines carry), `tournament_kind` (`ncaa`, `conference` or `postseason`), `conference_id`, `round_name`, `game_number` (by tip-off), `game_id`, `game_date`, `completed`, `home_away` (`neutral` at a neutral site), the team's and the opponent's id, abbreviation, display name and score, `winner_team_id`, `wins` / `losses` (after the game), `run_games` and `run_result` (`champion`: won the tournament's last listed game, once final; `eliminated`: lost its last listed game; else `alive`).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `run_id` | String | Run key: '{season}-{tournament_key}-{ESPN team id}', one team's games in one tournament. |
| `tournament_key` | String | The tournament: ESPN's tournament_id as text, or the headline's event name as a slug where the id is missing (older seasons). |
| `tournament_id` | Int64 | ESPN tournament id (22 is the NCAA tournament); an untagged game takes the id of the tagged tournament of its season with the same event name, else null. |
| `tournament_name` | String | The event name most of the tournament's game headlines carry (the text before ' - '). |
| `tournament_kind` | String | ncaa (ESPN tournament 22, First Four onward), conference (a conference tournament: a tagged regular-season tournament with a conference group, from February 15) or postseason (the NIT, WNIT, CBI, Crown, WBIT and other postseason events). |
| `conference_id` | Int64 | ESPN group id of the conference, for a conference tournament; null otherwise. |
| `round_name` | String | The rest of the game headline after the event name (for example 'East Region - 1st Round', 'Final'), without a trailing site. |
| `game_number` | Int64 | Game number within the run, by tip-off. |
| `game_id` | Int64 | ESPN game id of the tournament game (joins the ESPN schedule, summary and box score). |
| `game_date` | String | Game date (US). |
| `completed` | Boolean | True when the game is final. |
| `home_away` | String | home or away, or neutral at a neutral site. |
| `team_id` | Int64 | The run's team: ESPN team id. |
| `team_abbreviation` | String | The team's abbreviation. |
| `team_display_name` | String | The team's display name. |
| `team_score` | Int64 | The team's points (null before tip-off). |
| `opponent_team_id` | Int64 | The opponent's ESPN team id. |
| `opponent_abbreviation` | String | The opponent's abbreviation. |
| `opponent_display_name` | String | The opponent's display name. |
| `opponent_score` | Int64 | The opponent's points (null before tip-off). |
| `winner_team_id` | Int64 | The game winner's ESPN team id; null until the game is final. |
| `wins` | Int64 | The run's wins after this game. |
| `losses` | Int64 | The run's losses after this game. |
| `run_games` | Int64 | Games listed in the run (played and scheduled), as of the release, repeated on every row of the run: an earlier game's row already shows how far the run went, so never use it as a feature for that game. |
| `run_result` | String | champion (won the tournament's last listed game, by tip-off, once final, when it is the only game on the tournament's last date), eliminated (lost its last listed game) or alive. The outcome as of the release, repeated on every row of the run, not as of that game: never use it as a feature for an earlier game. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"` (checked before any load). |

**Example**

```python
from sportsdataverse.mbb.mbb_tournament_runs import mbb_tournament_runs
runs = mbb_tournament_runs(2025)
runs.filter((runs["tournament_kind"] == "ncaa") & (runs["run_result"] == "champion"))
```

### mbb_transfer_impact {#mbb_transfer_impact}

`mbb_transfer_impact(target_season: 'int | list[int]', *, league: 'str' = 'mens', alpha: 'float' = 1.0, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Net transfer talent and the projected change in team strength per team-season.

`pred_em_delta` comes from a ridge of the realized change in adjusted margin on last season's
margin and `net_transfer_talent`, fitted per target season on the five seasons before it (fewer
near the start of the data). Nothing a target season's games produce enters its own forecast except
who has played for whom: an in-season call counts only the transfers who have appeared so far.

Out of sample the transfer term helps, modestly. Mean absolute error in points per 100 possessions
(`tools/models/cbb_transfer_impact/evaluate.py`, 95% intervals resample whole seasons):

================== ========= ============== ===== ==============================
Targets            No change Mean reversion Model Model minus mean reversion
================== ========= ============== ===== ==============================
Men 2012-2026      6.23      6.02           5.86  -0.16 [-0.26, -0.08]
Men 2022-2026      6.48      6.31           5.98  -0.33 [-0.53, -0.18]
Women 2021-2026    7.59      7.54           7.29  -0.26 [-0.38, -0.11]
================== ========= ============== ===== ==============================

The correlation with the realized change is about 0.35, so most of a team's change comes from
elsewhere (freshmen, development, injuries, graduation). Read it as an association, not as what a
transfer class caused. The box BPM weights were fitted on 2025-2026, later than most of these
targets; with every player given his team's average value instead, which needs no weights, the
gain over mean reversion is smaller (men -0.11 [-0.19, -0.04], women -0.18 [-0.27, -0.08]).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `target_season` | `int \| list[int]` |  | Season (or list) to score, named by the year it ends. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |
| `alpha` | `float` | `1.0` | Ridge L2 penalty on the two slopes. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas DataFrame; otherwise polars. |

**Returns**

One row per Division I (season, team_id) with a box score, moves or not: `transfers_in` and `transfers_out` (Int64), `talent_in`, `talent_out` and `net_transfer_talent` (Float64, points per 100 possessions), `prior_adj_em` (last season's adjusted margin minus the Division I mean; null for a team not rated last season) and `pred_em_delta` (the projected change in that margin; null without `prior_adj_em` or an earlier season to fit on). Departures count when the player is on another team the very next season.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season scored, named by the year it ends (2026 is 2025-26). |
| `team_id` | String | ESPN team id of a Division I team, as text; a team with no transfers has a row too. |
| `transfers_in` | Int64 | Players in their first season for the team whose previous Division I season (mbb_transfer_moves) was elsewhere. |
| `transfers_out` | Int64 | Players on the team last season who play for another Division I team this season. A player sitting the season out is not counted. |
| `talent_in` | Float64 | Sum of the arriving players' talent_points (mbb_transfer_moves): prior-season value in points per 100 possessions of team margin. |
| `talent_out` | Float64 | Sum of the departed players' talent_points (mbb_transfer_moves), for the players transfers_out counts. |
| `net_transfer_talent` | Float64 | talent_in minus talent_out, in points per 100 possessions of team margin. |
| `prior_adj_em` | Float64 | Last season's adjusted efficiency margin (mbb_ratings adj_em) minus the mean of the teams with 10 or more games that season; null for a team not rated then. |
| `pred_em_delta` | Float64 | Projected change in that margin from last season to this one: a ridge on prior_adj_em and net_transfer_talent over the five seasons before this one. Null without a prior_adj_em. |

**Raises**

| Exception | Description |
|---|---|
| `SeasonNotFoundError` | If a season has no covered season before it (men 2006, women 2017 and earlier). |
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb import mbb_transfer_impact
imp = mbb_transfer_impact(2026)
imp.sort("net_transfer_talent", descending=True).head(10)
```

### mbb_transfer_moves {#mbb_transfer_moves}

`mbb_transfer_moves(seasons: 'int | list[int]', *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Division I transfer moves, read from who played for whom in the box score.

A move into season S is a player with minutes for a Division I team in S whose previous Division I
season was on another team. That season is the latest one with minutes among the four before S, so
a transfer who missed a year (or three), wherever he spent it, counts once, in the season he plays
Division I again. A player with no Division I season in that window is not a move: he may be a
freshman, a junior-college, Division II or overseas signing, or a gap in the data, and the box
score cannot tell which.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | Destination season(s), named by the year they end (`2026` is 2025-26). Men's sit-outs are complete from 2010 and women's from 2021, when the whole window is covered. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas DataFrame; otherwise polars. |

**Returns**

One row per move side: `season` (Int64, the season he first plays for the new team), `team_id` (Utf8 ESPN team id), `player_id` (Utf8 ESPN athlete id), `player`, `direction` (`"in"` for the new team, `"out"` for the old one), `prior_team_id`, `prior_season` (Int64, his last Division I season), `prior_min`, `prior_box_bpm` and `talent_points` (Float64: that season's box BPM above replacement times his share of the team's minutes, in points per 100 possessions of team margin; negative below replacement). An `"out"` row carries the season he plays elsewhere, which is later than the season his old team lost him when `prior_season` is not `season - 1`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the player first plays for the new team, named by the year it ends (2026 is 2025-26). |
| `team_id` | String | ESPN team id (as text) of the side this row describes, the new team for "in" and the old one for "out". |
| `player_id` | String | The player's ESPN athlete id, as text. |
| `player` | String | Player name in the previous season's box scores. |
| `direction` | String | Move side, "in" (arriving at team_id) or "out" (having left team_id). |
| `prior_team_id` | String | ESPN team id (as text) of the Division I team the player last played for, the one with the most minutes if two. |
| `prior_season` | Int64 | The player's last Division I season before this one; earlier than season - 1 after missing up to three seasons. |
| `prior_min` | Float64 | Minutes the player had for prior_team_id in prior_season. |
| `prior_box_bpm` | Float64 | The player's box plus-minus for prior_team_id in prior_season (mbb_player_value box_bpm), points per 100 possessions. |
| `talent_points` | Float64 | The player's worth to prior_team_id in prior_season: prior_box_bpm above the replacement level times a share of the team's minutes (five shares a team), in points per 100 possessions of team margin. Negative below replacement. |

**Raises**

| Exception | Description |
|---|---|
| `SeasonNotFoundError` | If a season has no covered season before it (men 2006, women 2017 and earlier). |
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb import mbb_transfer_moves
moves = mbb_transfer_moves(2026)
moves.filter(pl.col("direction") == "in").sort("talent_points", descending=True).head(10)
```

### ncaa_box_events {#ncaa_box_events}

`ncaa_box_events(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Each player's box counts per stats.ncaa.org event, the input of the stint and split box.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows, in release order (`season`, `contest_id`, `event_team_espn_team_id`, `player_1_id`, `player_2_id`, `event_type`, `event_result`, `shot_value`). |

**Returns**

Rows in `sportsdataverse._common.game_stints.box_event_schema` (String player ids), `order` the event's row in the release (the stint rows' `order`): one per event with a count for its `player_1_id`, and one per assisted field goal for its `player_2_id`. An event with no player id or no ESPN team id (a non-D1 side) has no row.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `game_id` | String | stats.ncaa.org contest id. |
| `team_id` | Int64 | ESPN team id; a non-D1 team has none and gets no rows. |
| `player_id` | String | stats.ncaa.org player id. |
| `order` | Int64 | The action's place in the game: the stint rows' order (stats.nba.com order_index; for college the event's row in the pbp release). |
| `points` | Int64 | Points the player scored: 2 or 3 per made field goal and 1 per made free throw. |
| `fgm` | Int64 | Field goals made. |
| `fga` | Int64 | Field goals attempted. |
| `fg3m` | Int64 | Three-pointers made. |
| `fg3a` | Int64 | Three-pointers attempted. |
| `ftm` | Int64 | Free throws made. |
| `fta` | Int64 | Free throws attempted. |
| `oreb` | Int64 | Offensive rebounds (a team rebound is no player's). |
| `dreb` | Int64 | Defensive rebounds (a team rebound is no player's). |
| `ast` | Int64 | Assists: made field goals the play-by-play credits them as the passer on. |
| `stl` | Int64 | Steals they are credited with. |
| `blk` | Int64 | Shots they blocked. |
| `tov` | Int64 | Turnovers (a team turnover is no player's). |
| `pf` | Int64 | Personal fouls (technicals are not counted). |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp
from sportsdataverse.mbb.mbb_game_stints import ncaa_box_events
ncaa_box_events(load_ncaa_mbb_pbp(2025)).head()
```

### ncaa_coach_stints {#ncaa_coach_stints}

`ncaa_coach_stints(coaches: 'pl.DataFrame', records: 'pl.DataFrame') -> 'pl.DataFrame'`

The card coach of each team-season as a whole-season stint, unless the card says the season changed hands.

A card whose season record (`coach_season_records`) is short of the team's by more than
a game and more than a loss marks a mid-season change, and its figures are not the card
coach's own games: on Sports-Reference they are the other coach's (Ole Miss 2017-18's card
names Andy Kennedy with 1-4, Tony Madlock's five games; Kennedy went 11-16). Such a team-season
gets no stint, so it stays uncredited (and is counted in a log line). Otherwise -- the record
matches, is a loss off, drops vacated wins (never losses), or cannot be computed -- the card
coach has the whole season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `coaches` | `DataFrame` |  | `ncaa_team_coaches` rows, with the season before each wanted one for the record difference. |
| `records` | `DataFrame` |  | The teams' season records: `season`, `team_id`, `games`, `losses` (as `sportsdataverse._common.team_luck.season_records` gives them). |

**Returns**

Stints in `~sportsdataverse._common.coach_seasons.STINTS_SCHEMA` with no counts and `position="any"`, one per team-season with a card, an ESPN team id (cards with none are counted in a log line) and no mid-season change.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `team_id` | Int64 | ESPN team id of the school (from the card's NCAA team-season crosswalk). |
| `coach_id` | Int64 | NCAA person id of the card's head coach (stats.ncaa.org /people/{id}). |
| `coach` | String | Head coach's name on the card. |
| `games` | Int64 | Always null here; the card coach has the whole season (a season the card shows changing hands has no stint). |
| `wins` | Int64 | Always null here, as games. |
| `position` | String | Always any; one whole-season stint per team-season. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If two cards name a coach for the same (season, team_id). |

### ncaa_impact_rows {#ncaa_impact_rows}

`ncaa_impact_rows(pbp: 'pl.DataFrame', possessions: 'pl.DataFrame', *, league: 'str' = 'mens') -> 'pl.DataFrame'`

Map the stats.ncaa.org pbp and possessions onto the game-impact row frame.

One row per event (the clock since the previous event in the period and the points scored on
it, on that event's lineup; a free throw on the lineup at its own foul (the latest, or the one logged after it at the same clock reading; not an earlier period's once clock has run)) and one per
possession (its lineup and which side had it, `poss_team == home`). The clock left in a
period after its last event goes to that event's lineup, so each period's clock is whole. The
possessions of a contest with no pbp events, and those whose `poss_team` is neither side,
are dropped.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows, in release (game) order, with the cumulative `game_seconds` and the `period`. |
| `possessions` | `DataFrame` |  | `load_ncaa_mbb_possessions` / `load_ncaa_wbb_possessions` rows. |
| `league` | `str` | `'mens'` | `"mens"` (20-minute halves) or `"womens"` (10-minute quarters from 2016, halves before); overtimes are 5 minutes. |

**Returns**

Rows in `sportsdataverse._common.game_impact.impact_row_schema` with String player ids.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the action or possession. |
| `game_id` | String | stats.ncaa.org contest id. |
| `home_team_id` | Int64 | Home ESPN team id (null for a non-D1 team). |
| `away_team_id` | Int64 | Away ESPN team id (null for a non-D1 team). |
| `home_1` | String | Home player 1 on the floor (on a free throw, the player on the floor at the last foul). |
| `home_2` | String | Home player 2 on the floor (on a free throw, the player on the floor at the last foul). |
| `home_3` | String | Home player 3 on the floor (on a free throw, the player on the floor at the last foul). |
| `home_4` | String | Home player 4 on the floor (on a free throw, the player on the floor at the last foul). |
| `home_5` | String | Home player 5 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_1` | String | Away player 1 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_2` | String | Away player 2 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_3` | String | Away player 3 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_4` | String | Away player 4 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_5` | String | Away player 5 on the floor (on a free throw, the player on the floor at the last foul). |
| `seconds` | Float64 | Game clock that ran into this action (0 on a possession row). |
| `home_pts` | Int64 | Points the home team scored on this action (0 on a possession row). |
| `away_pts` | Int64 | Points the away team scored on this action (0 on a possession row). |
| `home_poss` | Int64 | 1 on a possession row where the home team has the ball, else 0. |
| `away_poss` | Int64 | 1 on a possession row where the away team has the ball, else 0. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp, load_ncaa_mbb_possessions
from sportsdataverse.mbb.mbb_game_impact import ncaa_impact_rows
rows = ncaa_impact_rows(load_ncaa_mbb_pbp(2025), load_ncaa_mbb_possessions(2025))
```

### ncaa_lineup_count_rows {#ncaa_lineup_count_rows}

`ncaa_lineup_count_rows(pbp: 'pl.DataFrame', *, league: 'str' = 'mens', shots: 'pl.DataFrame | None' = None) -> 'pl.DataFrame'`

Map the stats.ncaa.org pbp onto the lineup-seasons count frame.

Each shot, free throw, rebound and turnover counts for the side whose `event_team` it is,
on the lineup at the event; a free throw on the lineup at the most recent foul
(`sportsdataverse._common.game_impact.credit_free_throws_to_foul_lineup`), unless that
foul is from an earlier period and clock has run in the free throw's. Events with no count are
dropped.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows, in release (game) order. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`: halves, or the women's quarters from 2016, set where each period's clock starts. |
| `shots` | `DataFrame \| None` | `None` | `load_ncaa_mbb_shots` / `load_ncaa_wbb_shots` rows of the same contests (from 2019): a two the chart places under 4 ft is a rim attempt whatever its type. Without them (or for a shot they do not pair) the rim is a dunk, layup or tip-in, or a hook in the paint. Without `shots` (or with none), a `shot_distance` column already on `pbp` (`~sportsdataverse.mbb.mbb_ncaa_pbp_canonical.ncaa_pbp_shot_locations`) is read as is; with them, the pairing replaces it. |

**Returns**

One row per counted event in `sportsdataverse._common.lineup_seasons.lineup_count_schema` (with the shot zones) and String player ids.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends. |
| `game_id` | String | stats.ncaa.org contest id. |
| `home_team_id` | Int64 | ESPN team id of the home side. |
| `away_team_id` | Int64 | ESPN team id of the away side. |
| `home_1` | String | stats.ncaa.org id of home player 1 on the floor at the event (a free throw: at the last foul). |
| `home_2` | String | stats.ncaa.org id of home player 2 on the floor at the event (a free throw: at the last foul). |
| `home_3` | String | stats.ncaa.org id of home player 3 on the floor at the event (a free throw: at the last foul). |
| `home_4` | String | stats.ncaa.org id of home player 4 on the floor at the event (a free throw: at the last foul). |
| `home_5` | String | stats.ncaa.org id of home player 5 on the floor at the event (a free throw: at the last foul). |
| `away_1` | String | stats.ncaa.org id of away player 1 on the floor at the event (a free throw: at the last foul). |
| `away_2` | String | stats.ncaa.org id of away player 2 on the floor at the event (a free throw: at the last foul). |
| `away_3` | String | stats.ncaa.org id of away player 3 on the floor at the event (a free throw: at the last foul). |
| `away_4` | String | stats.ncaa.org id of away player 4 on the floor at the event (a free throw: at the last foul). |
| `away_5` | String | stats.ncaa.org id of away player 5 on the floor at the event (a free throw: at the last foul). |
| `home_fga` | Int64 | The home side's field-goal attempts on the event (0 or 1). |
| `home_fgm` | Int64 | The home side's field goals made on the event (0 or 1). |
| `home_fg3a` | Int64 | The home side's three-point attempts on the event (0 or 1). |
| `home_fg3m` | Int64 | The home side's threes made on the event (0 or 1). |
| `home_fta` | Int64 | The home side's free-throw attempts on the event (0 or 1). |
| `home_oreb` | Int64 | The home side's offensive rebounds on the event (0 or 1). |
| `home_dreb` | Int64 | The home side's defensive rebounds on the event (0 or 1). |
| `home_tov` | Int64 | The home side's turnovers on the event (0 or 1). |
| `home_rima` | Int64 | The home side's rim attempts on the event (0 or 1). |
| `home_rimm` | Int64 | The home side's rim makes on the event (0 or 1). |
| `home_mida` | Int64 | The home side's mid-range attempts on the event (0 or 1). |
| `home_midm` | Int64 | The home side's mid-range makes on the event (0 or 1). |
| `away_fga` | Int64 | The away side's field-goal attempts on the event (0 or 1). |
| `away_fgm` | Int64 | The away side's field goals made on the event (0 or 1). |
| `away_fg3a` | Int64 | The away side's three-point attempts on the event (0 or 1). |
| `away_fg3m` | Int64 | The away side's threes made on the event (0 or 1). |
| `away_fta` | Int64 | The away side's free-throw attempts on the event (0 or 1). |
| `away_oreb` | Int64 | The away side's offensive rebounds on the event (0 or 1). |
| `away_dreb` | Int64 | The away side's defensive rebounds on the event (0 or 1). |
| `away_tov` | Int64 | The away side's turnovers on the event (0 or 1). |
| `away_rima` | Int64 | The away side's rim attempts on the event (0 or 1). |
| `away_rimm` | Int64 | The away side's rim makes on the event (0 or 1). |
| `away_mida` | Int64 | The away side's mid-range attempts on the event (0 or 1). |
| `away_midm` | Int64 | The away side's mid-range makes on the event (0 or 1). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`, or `shots` lacks a column the chart pairing reads (`~sportsdataverse.mbb.mbb_ncaa_pbp_canonical.ncaa_pbp_shot_locations`). |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp
from sportsdataverse.mbb.mbb_lineup_seasons import ncaa_lineup_count_rows
rows = ncaa_lineup_count_rows(load_ncaa_mbb_pbp(2025))
```

### ncaa_mbb_lineups {#ncaa_mbb_lineups}

`ncaa_mbb_lineups(pbp: 'pl.DataFrame', *, include_transition: 'bool' = False, fix_tip_in: 'bool' = True, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Aggregate bigballR-contract play-by-play into per-lineup stats.

Port of bigballR `get_lineups` (`all_functions.R:1945-2521`). Rows
with any missing on-court player and substitution rows are dropped, each
row's home/away five are byte-sorted so a lineup always occupies the same
columns, and the home + away passes are combined per `(p1..p5, team)`.
Ratios are derived from the summed counters, rounded to 3 decimals, and
NA/Inf are zeroed exactly where R does it.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame in the sdv-py 35-column snake_case bigballR contract (`parse_ncaa_bb_game_pbp` output). May span multiple games. |
| `include_transition` | `bool` | `False` | When True, append the `_trans`/`_half` split surface plus `o_trans_pct`/`d_trans_pct` (213 columns total). |
| `fix_tip_in` | `bool` | `True` | When True (default), rim stats count the scrape engine's real `"Tip In"` vocabulary. When False, reproduce R's literal `"Tip-In"` test (`all_functions.R:2012`) — tip-ins silently excluded — for oracle parity. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`) with one row per lineup+team — 75 columns (`LINEUPS_COLUMNS`) or 213 with `include_transition=True` (`LINEUPS_TRANSITION_COLUMNS`), rows sorted by `p1..p5, team`. Empty input yields an empty frame with the documented schema.

| col_name | type | description |
|---|---|---|
| `p1` | String |  |
| `p2` | String |  |
| `p3` | String |  |
| `p4` | String |  |
| `p5` | String |  |
| `team` | String | Team-side label or team identifier. |
| `mins` | Float64 |  |
| `o_mins` | Float64 |  |
| `d_mins` | Float64 |  |
| `o_poss` | Float64 |  |
| `d_poss` | Float64 |  |
| `ortg` | Float64 |  |
| `drtg` | Float64 |  |
| `netrtg` | Float64 |  |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 |  |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 |  |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 |  |
| `tpa` | Float64 |  |
| `d_tpa` | Float64 |  |
| `tpm` | Float64 |  |
| `d_tpm` | Float64 |  |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 |  |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 |  |
| `rima` | Float64 |  |
| `d_rima` | Float64 |  |
| `rimm` | Float64 |  |
| `d_rimm` | Float64 |  |
| `orb` | Float64 |  |
| `d_orb` | Float64 |  |
| `drb` | Float64 |  |
| `d_drb` | Float64 |  |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 |  |
| `to` | Float64 | To. |
| `d_to` | Float64 |  |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 |  |
| `e_poss` | Float64 |  |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 |  |
| `tpp` | Float64 |  |
| `d_tpp` | Float64 |  |
| `ftp` | Float64 |  |
| `d_ftp` | Float64 |  |
| `efg_pct` | Float64 |  |
| `d_efg_pct` | Float64 |  |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 |  |
| `rim_pct` | Float64 |  |
| `d_rim_pct` | Float64 |  |
| `mid_pct` | Float64 |  |
| `d_mid_pct` | Float64 |  |
| `tp_rate` | Float64 |  |
| `d_tp_rate` | Float64 |  |
| `rim_rate` | Float64 |  |
| `d_rim_rate` | Float64 |  |
| `mid_rate` | Float64 |  |
| `d_mid_rate` | Float64 |  |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 |  |
| `ast_rate` | Float64 |  |
| `d_ast_rate` | Float64 |  |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 |  |
| `blk_rate` | Float64 |  |
| `o_blk_rate` | Float64 |  |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 |  |
| `d_time_per_poss` | Float64 |  |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_lineups import ncaa_mbb_lineups
lineups = ncaa_mbb_lineups(pbp)
print(lineups.shape)

# Transition/half-court splits, pandas out

df_pd = ncaa_mbb_lineups(pbp, include_transition=True, return_as_pandas=True)

# Pipeline next step (one line)

lineups.filter(pl.col("mins") > 10).sort("netrtg", descending=True).head()
```

### ncaa_mbb_on_off {#ncaa_mbb_on_off}

`ncaa_mbb_on_off(players: 'Union[str, Sequence[str]]', lineups: 'pl.DataFrame', *, included: 'Union[str, Sequence[str], None]' = None, excluded: 'Union[str, Sequence[str], None]' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Team stats for every on/off combination of the given players.

Port of bigballR `on_off_generator` (`all_functions.R:2555-2749`,
`include_transition=F` path). For k players, all `2^k` on/off
assignments are enumerated in R's `expand.grid` order (first player
varies fastest; first row all-On, last all-Off); each combination sums
the lineups whose membership matches exactly, re-derives the full ratio
block (including `e_poss`), rounds to 3 decimals, and zeroes NA/Inf.
Combinations matching zero lineups produce an all-zero row.

Faithful R quirk (kept, flagged): when `included`/`excluded` is
passed, the base lineup set comes from the membership filter ONLY — the
inferred-team filter is skipped (`all_functions.R:2584-2589`), so an
included player on another team would leak that team's lineups in.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `players` | `Union[str, Sequence[str]]` |  | Player name(s) to split on (the `Status` axis). |
| `lineups` | `DataFrame` |  | Lineups frame from `ncaa_mbb_lineups`. |
| `included` | `Union[str, Sequence[str], None]` | `None` | Optional membership filter forwarded to `ncaa_mbb_player_lineups` (replaces the team filter). |
| `excluded` | `Union[str, Sequence[str], None]` | `None` | Optional membership filter forwarded to `ncaa_mbb_player_lineups` (replaces the team filter). |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`) with `2^k` rows — `status` (e.g. `"A.PLAYER On | B.PLAYER Off"`) + the 69 stat columns (`ON_OFF_COLUMNS`).

| col_name | type | description |
|---|---|---|
| `status` | String | Status label. |
| `mins` | Float64 |  |
| `o_mins` | Float64 |  |
| `d_mins` | Float64 |  |
| `o_poss` | Float64 |  |
| `d_poss` | Float64 |  |
| `ortg` | Float64 |  |
| `drtg` | Float64 |  |
| `netrtg` | Float64 |  |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 |  |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 |  |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 |  |
| `tpa` | Float64 |  |
| `d_tpa` | Float64 |  |
| `tpm` | Float64 |  |
| `d_tpm` | Float64 |  |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 |  |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 |  |
| `rima` | Float64 |  |
| `d_rima` | Float64 |  |
| `rimm` | Float64 |  |
| `d_rimm` | Float64 |  |
| `orb` | Float64 |  |
| `d_orb` | Float64 |  |
| `drb` | Float64 |  |
| `d_drb` | Float64 |  |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 |  |
| `to` | Float64 | To. |
| `d_to` | Float64 |  |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 |  |
| `e_poss` | Float64 |  |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 |  |
| `tpp` | Float64 |  |
| `d_tpp` | Float64 |  |
| `ftp` | Float64 |  |
| `d_ftp` | Float64 |  |
| `efg_pct` | Float64 |  |
| `d_efg_pct` | Float64 |  |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 |  |
| `rim_pct` | Float64 |  |
| `d_rim_pct` | Float64 |  |
| `mid_pct` | Float64 |  |
| `d_mid_pct` | Float64 |  |
| `tp_rate` | Float64 |  |
| `d_tp_rate` | Float64 |  |
| `rim_rate` | Float64 |  |
| `d_rim_rate` | Float64 |  |
| `mid_rate` | Float64 |  |
| `d_mid_rate` | Float64 |  |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 |  |
| `ast_rate` | Float64 |  |
| `d_ast_rate` | Float64 |  |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 |  |
| `blk_rate` | Float64 |  |
| `o_blk_rate` | Float64 |  |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 |  |
| `d_time_per_poss` | Float64 |  |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the players' team cannot be uniquely inferred from the lineups (R's `"ERROR- Player team not found"`). |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_lineups import ncaa_mbb_on_off
split = ncaa_mbb_on_off("KEATON.WAGLER", lineups)
print(split.shape)

# Two-player interaction

duo = ncaa_mbb_on_off(["A.PLAYER", "B.PLAYER"], lineups)

# Pipeline next step (one line)

split.select("status", "netrtg")
```
