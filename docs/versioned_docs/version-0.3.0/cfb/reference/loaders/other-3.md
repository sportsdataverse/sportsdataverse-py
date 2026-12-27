---
title: "CFB dataset loaders — Other: adjusted_breakdowns–coaches"
sidebar_label: "Other: adjusted_breakdowns–coaches"
sidebar_position: 21
description: "CFB dataset loaders — Other: adjusted_breakdowns–coaches — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# CFB dataset loaders — Other: adjusted_breakdowns–coaches

## load_cfb_adjusted_breakdowns

Release: [cfb_adjusted_breakdowns](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_adjusted_breakdowns) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_adjusted_breakdowns/cfb_adjusted_breakdowns_{season}.parquet`

:::caution[Coverage]
Seasons 2004+. 2004-2013 sit outside the tier fit (2014-2023): the frozen tiers and k apply to them unchanged. Play-by-play covers 67% of FBS-vs-FBS games in 2004 (50 teams have fewer than 6 games with play-by-play; 16 in 2005, 15 in 2006), 85% in 2005, 87% in 2006 and 90% in 2007 (97-100% from 2008), so before 2008 the opponent adjustment rests on partial schedules. On split-half reliability 2004 (only 20 of the 26 published breakdown-sides meet their tier's floor; standard-down defense 0.480) and 2007 (18 of 26; mean 0.492) fall below every 2014-2025 season, and success_rush offense's adjusted value is below 0.50 in 2009 (0.465) and 2010 (0.461). Early play-by-play yardage agrees poorly with the ESPN box score. Measured in December 2026 on the rebuilt files, a team's rushing yards match exactly in 12% of team-games in 2004, 5% in 2005, 11% in 2006, 32% in 2007 and 63% in 2014 (within 5 yards: 56%, 50%, 59%, 72% and 87%). These breakdowns use EPA, down and period, not yardage.
:::

### Returns {#load_cfb_adjusted_breakdowns-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the breakdowns cover (the year the season starts); every value uses the whole season. |
| `team_id` | Int64 | ESPN team id of the rated team (Int64). |
| `pos_team` | String | The team's name as the play-by-play carries it. |
| `epa_all_off_raw` | Float64 | Raw EPA per play gained by the team's offense on all its kept plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_all_off_adj` | Float64 | Opponent-adjusted EPA per play gained by the team's offense on all its kept plays, on the same scale (league mean plus the team's residual after removing each opponent's fitted level); null when the team is not rated in this breakdown. |
| `epa_all_off_shrunk` | Float64 | Display value of EPA per play gained by the team's offense on all its kept plays: m + n / (n + 222.5) * (v - m), with v the adjusted value, m the league mean of the slice and n = epa_all_off_n; null when the team is not rated in this breakdown. |
| `epa_all_off_n` | Int64 | Plays behind the epa_all_off values: the kept plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `epa_all_off_rank` | Float64 | Rank of epa_all_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `epa_all_def_raw` | Float64 | Raw EPA per play allowed by the team's defense on all its kept plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_all_def_adj` | Float64 | Opponent-adjusted EPA per play allowed by the team's defense on all its kept plays, on the same scale (league mean plus the team's residual after removing each opponent's fitted level); null when the team is not rated in this breakdown. |
| `epa_all_def_shrunk` | Float64 | Display value of EPA per play allowed by the team's defense on all its kept plays: m + n / (n + 244.2) * (v - m), with v the adjusted value, m the league mean of the slice and n = epa_all_def_n; null when the team is not rated in this breakdown. |
| `epa_all_def_n` | Int64 | Plays behind the epa_all_def values: the kept plays of the team's defense in the fit; null when the team is not rated in this breakdown. |
| `epa_all_def_rank` | Float64 | Rank of epa_all_def_shrunk among the season's rated teams, 1 = best (lowest); average ties; null when the team is not rated in this breakdown. |
| `success_all_off_raw` | Float64 | Raw success rate (share of plays the EPA success flag marks successful) gained by the team's offense on all its kept plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `success_all_off_adj` | Float64 | Opponent-adjusted success rate (share of plays the EPA success flag marks successful) gained by the team's offense on all its kept plays, on the same scale (league mean plus the team's residual after removing each opponent's fitted level); null when the team is not rated in this breakdown. |
| `success_all_off_shrunk` | Float64 | Display value of success rate (share of plays the EPA success flag marks successful) gained by the team's offense on all its kept plays: m + n / (n + 199.4) * (v - m), with v the adjusted value, m the league mean of the slice and n = success_all_off_n; null when the team is not rated in this breakdown. |
| `success_all_off_n` | Int64 | Plays behind the success_all_off values: the kept plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `success_all_off_rank` | Float64 | Rank of success_all_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `success_all_def_raw` | Float64 | Raw success rate (share of plays the EPA success flag marks successful) allowed by the team's defense on all its kept plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `success_all_def_adj` | Float64 | Opponent-adjusted success rate (share of plays the EPA success flag marks successful) allowed by the team's defense on all its kept plays, on the same scale (league mean plus the team's residual after removing each opponent's fitted level); null when the team is not rated in this breakdown. |
| `success_all_def_shrunk` | Float64 | Display value of success rate (share of plays the EPA success flag marks successful) allowed by the team's defense on all its kept plays: m + n / (n + 229.4) * (v - m), with v the adjusted value, m the league mean of the slice and n = success_all_def_n; null when the team is not rated in this breakdown. |
| `success_all_def_n` | Int64 | Plays behind the success_all_def values: the kept plays of the team's defense in the fit; null when the team is not rated in this breakdown. |
| `success_all_def_rank` | Float64 | Rank of success_all_def_shrunk among the season's rated teams, 1 = best (lowest); average ties; null when the team is not rated in this breakdown. |
| `epa_early_down_off_raw` | Float64 | Raw EPA per play gained by the team's offense on first- and second-down plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_early_down_off_adj` | Float64 | Opponent-adjusted EPA per play gained by the team's offense on first- and second-down plays, on the same scale (league mean plus the team's residual after removing each opponent's fitted level); null when the team is not rated in this breakdown. |
| `epa_early_down_off_shrunk` | Float64 | Display value of EPA per play gained by the team's offense on first- and second-down plays: m + n / (n + 205.8) * (v - m), with v the adjusted value, m the league mean of the slice and n = epa_early_down_off_n; null when the team is not rated in this breakdown. |
| `epa_early_down_off_n` | Int64 | Plays behind the epa_early_down_off values: the first- and second-down plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `epa_early_down_off_rank` | Float64 | Rank of epa_early_down_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `epa_early_down_def_raw` | Float64 | Raw EPA per play allowed by the team's defense on first- and second-down plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_early_down_def_adj` | Float64 | Opponent-adjusted EPA per play allowed by the team's defense on first- and second-down plays, on the same scale (league mean plus the team's residual after removing each opponent's fitted level); null when the team is not rated in this breakdown. |
| `epa_early_down_def_shrunk` | Float64 | Display value of EPA per play allowed by the team's defense on first- and second-down plays: m + n / (n + 233.3) * (v - m), with v the adjusted value, m the league mean of the slice and n = epa_early_down_def_n; null when the team is not rated in this breakdown. |
| `epa_early_down_def_n` | Int64 | Plays behind the epa_early_down_def values: the first- and second-down plays of the team's defense in the fit; null when the team is not rated in this breakdown. |
| `epa_early_down_def_rank` | Float64 | Rank of epa_early_down_def_shrunk among the season's rated teams, 1 = best (lowest); average ties; null when the team is not rated in this breakdown. |
| `epa_standard_down_off_raw` | Float64 | Raw EPA per play gained by the team's offense on standard-down plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_standard_down_off_adj` | Float64 | Opponent-adjusted EPA per play gained by the team's offense on standard-down plays, on the same scale (league mean plus the team's residual after removing each opponent's fitted level); null when the team is not rated in this breakdown. |
| `epa_standard_down_off_shrunk` | Float64 | Display value of EPA per play gained by the team's offense on standard-down plays: m + n / (n + 252.8) * (v - m), with v the adjusted value, m the league mean of the slice and n = epa_standard_down_off_n; null when the team is not rated in this breakdown. |
| `epa_standard_down_off_n` | Int64 | Plays behind the epa_standard_down_off values: the standard-down plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `epa_standard_down_off_rank` | Float64 | Rank of epa_standard_down_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `epa_standard_down_def_raw` | Float64 | Raw EPA per play allowed by the team's defense on standard-down plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_standard_down_def_adj` | Float64 | Opponent-adjusted EPA per play allowed by the team's defense on standard-down plays, on the same scale (league mean plus the team's residual after removing each opponent's fitted level); null when the team is not rated in this breakdown. |
| `epa_standard_down_def_shrunk` | Float64 | Display value of EPA per play allowed by the team's defense on standard-down plays: m + n / (n + 233.7) * (v - m), with v the adjusted value, m the league mean of the slice and n = epa_standard_down_def_n; null when the team is not rated in this breakdown. |
| `epa_standard_down_def_n` | Int64 | Plays behind the epa_standard_down_def values: the standard-down plays of the team's defense in the fit; null when the team is not rated in this breakdown. |
| `epa_standard_down_def_rank` | Float64 | Rank of epa_standard_down_def_shrunk among the season's rated teams, 1 = best (lowest); average ties; null when the team is not rated in this breakdown. |
| `epa_first_half_off_raw` | Float64 | Raw EPA per play gained by the team's offense on first-half plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_first_half_off_adj` | Float64 | Always null: epa_first_half for the team's offense is published raw (adjusting did not make it more reliable). |
| `epa_first_half_off_shrunk` | Float64 | Display value of EPA per play gained by the team's offense on first-half plays: m + n / (n + 216.5) * (v - m), with v the raw value, m the league mean of the slice and n = epa_first_half_off_n; null when the team is not rated in this breakdown. |
| `epa_first_half_off_n` | Int64 | Plays behind the epa_first_half_off values: the first-half plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `epa_first_half_off_rank` | Float64 | Rank of epa_first_half_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `epa_first_half_def_raw` | Float64 | Raw EPA per play allowed by the team's defense on first-half plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_first_half_def_adj` | Float64 | Always null: epa_first_half for the team's defense is published raw (adjusting did not make it more reliable). |
| `epa_first_half_def_shrunk` | Float64 | Display value of EPA per play allowed by the team's defense on first-half plays: m + n / (n + 280.3) * (v - m), with v the raw value, m the league mean of the slice and n = epa_first_half_def_n; null when the team is not rated in this breakdown. |
| `epa_first_half_def_n` | Int64 | Plays behind the epa_first_half_def values: the first-half plays of the team's defense in the fit; null when the team is not rated in this breakdown. |
| `epa_first_half_def_rank` | Float64 | Rank of epa_first_half_def_shrunk among the season's rated teams, 1 = best (lowest); average ties; null when the team is not rated in this breakdown. |
| `epa_pass_off_raw` | Float64 | Raw EPA per play gained by the team's offense on pass plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_pass_off_adj` | Float64 | Always null: epa_pass for the team's offense is published raw (adjusting did not make it more reliable). |
| `epa_pass_off_shrunk` | Float64 | Display value of EPA per play gained by the team's offense on pass plays: m + n / (n + 183.4) * (v - m), with v the raw value, m the league mean of the slice and n = epa_pass_off_n; null when the team is not rated in this breakdown. |
| `epa_pass_off_n` | Int64 | Plays behind the epa_pass_off values: the pass plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `epa_pass_off_rank` | Float64 | Rank of epa_pass_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `success_pass_off_raw` | Float64 | Raw success rate gained by the team's offense on pass plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `success_pass_off_adj` | Float64 | Opponent-adjusted success rate gained by the team's offense on pass plays, on the same scale (league mean plus the team's residual after removing each opponent's fitted level); null when the team is not rated in this breakdown. |
| `success_pass_off_shrunk` | Float64 | Display value of success rate gained by the team's offense on pass plays: m + n / (n + 133) * (v - m), with v the adjusted value, m the league mean of the slice and n = success_pass_off_n; null when the team is not rated in this breakdown. |
| `success_pass_off_n` | Int64 | Plays behind the success_pass_off values: the pass plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `success_pass_off_rank` | Float64 | Rank of success_pass_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `epa_rush_off_raw` | Float64 | Raw EPA per play gained by the team's offense on rush plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_rush_off_adj` | Float64 | Always null: epa_rush for the team's offense is published raw (adjusting did not make it more reliable). |
| `epa_rush_off_shrunk` | Float64 | Display value of EPA per play gained by the team's offense on rush plays: m + n / (n + 293.1) * (v - m), with v the raw value, m the league mean of the slice and n = epa_rush_off_n; null when the team is not rated in this breakdown. |
| `epa_rush_off_n` | Int64 | Plays behind the epa_rush_off values: the rush plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `epa_rush_off_rank` | Float64 | Rank of epa_rush_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `epa_rush_def_raw` | Float64 | Raw EPA per play allowed by the team's defense on rush plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_rush_def_adj` | Float64 | Always null: epa_rush for the team's defense is published raw (adjusting did not make it more reliable). |
| `epa_rush_def_shrunk` | Float64 | Display value of EPA per play allowed by the team's defense on rush plays: m + n / (n + 275.9) * (v - m), with v the raw value, m the league mean of the slice and n = epa_rush_def_n; null when the team is not rated in this breakdown. |
| `epa_rush_def_n` | Int64 | Plays behind the epa_rush_def values: the rush plays of the team's defense in the fit; null when the team is not rated in this breakdown. |
| `epa_rush_def_rank` | Float64 | Rank of epa_rush_def_shrunk among the season's rated teams, 1 = best (lowest); average ties; null when the team is not rated in this breakdown. |
| `success_rush_off_raw` | Float64 | Raw success rate gained by the team's offense on rush plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `success_rush_off_adj` | Float64 | Opponent-adjusted success rate gained by the team's offense on rush plays, on the same scale (league mean plus the team's residual after removing each opponent's fitted level); null when the team is not rated in this breakdown. |
| `success_rush_off_shrunk` | Float64 | Display value of success rate gained by the team's offense on rush plays: m + n / (n + 210) * (v - m), with v the adjusted value, m the league mean of the slice and n = success_rush_off_n; null when the team is not rated in this breakdown. |
| `success_rush_off_n` | Int64 | Plays behind the success_rush_off values: the rush plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `success_rush_off_rank` | Float64 | Rank of success_rush_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `success_rush_def_raw` | Float64 | Raw success rate allowed by the team's defense on rush plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `success_rush_def_adj` | Float64 | Opponent-adjusted success rate allowed by the team's defense on rush plays, on the same scale (league mean plus the team's residual after removing each opponent's fitted level); null when the team is not rated in this breakdown. |
| `success_rush_def_shrunk` | Float64 | Display value of success rate allowed by the team's defense on rush plays: m + n / (n + 169) * (v - m), with v the adjusted value, m the league mean of the slice and n = success_rush_def_n; null when the team is not rated in this breakdown. |
| `success_rush_def_n` | Int64 | Plays behind the success_rush_def values: the rush plays of the team's defense in the fit; null when the team is not rated in this breakdown. |
| `success_rush_def_rank` | Float64 | Rank of success_rush_def_shrunk among the season's rated teams, 1 = best (lowest); average ties; null when the team is not rated in this breakdown. |
| `epa_pass_def_raw` | Float64 | Raw EPA per play allowed by the team's defense on pass plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_pass_def_adj` | Float64 | Always null: epa_pass for the team's defense is published raw (adjusting did not make it more reliable). |
| `epa_pass_def_shrunk` | Float64 | Display value of EPA per play allowed by the team's defense on pass plays: m + n / (n + 387.6) * (v - m), with v the raw value, m the league mean of the slice and n = epa_pass_def_n; null when the team is not rated in this breakdown. |
| `epa_pass_def_n` | Int64 | Plays behind the epa_pass_def values: the pass plays of the team's defense in the fit; null when the team is not rated in this breakdown. |
| `epa_pass_def_rank` | Float64 | Rank of epa_pass_def_shrunk among the season's rated teams, 1 = best (lowest); average ties; null when the team is not rated in this breakdown. |
| `success_pass_def_raw` | Float64 | Raw success rate allowed by the team's defense on pass plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `success_pass_def_adj` | Float64 | Always null: success_pass for the team's defense is published raw (adjusting did not make it more reliable). |
| `success_pass_def_shrunk` | Float64 | Display value of success rate allowed by the team's defense on pass plays: m + n / (n + 335.2) * (v - m), with v the raw value, m the league mean of the slice and n = success_pass_def_n; null when the team is not rated in this breakdown. |
| `success_pass_def_n` | Int64 | Plays behind the success_pass_def values: the pass plays of the team's defense in the fit; null when the team is not rated in this breakdown. |
| `success_pass_def_rank` | Float64 | Rank of success_pass_def_shrunk among the season's rated teams, 1 = best (lowest); average ties; null when the team is not rated in this breakdown. |
| `epa_passing_down_off_raw` | Float64 | Raw EPA per play gained by the team's offense on passing-down plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_passing_down_off_adj` | Float64 | Always null: epa_passing_down for the team's offense is published raw (adjusting did not make it more reliable). |
| `epa_passing_down_off_shrunk` | Float64 | Display value of EPA per play gained by the team's offense on passing-down plays: m + n / (n + 245.3) * (v - m), with v the raw value, m the league mean of the slice and n = epa_passing_down_off_n; null when the team is not rated in this breakdown. |
| `epa_passing_down_off_n` | Int64 | Plays behind the epa_passing_down_off values: the passing-down plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `epa_passing_down_off_rank` | Float64 | Rank of epa_passing_down_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `epa_q1_off_raw` | Float64 | Raw EPA per play gained by the team's offense on first-quarter plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_q1_off_adj` | Float64 | Always null: epa_q1 for the team's offense is published raw (adjusting did not make it more reliable). |
| `epa_q1_off_shrunk` | Float64 | Display value of EPA per play gained by the team's offense on first-quarter plays: m + n / (n + 165.2) * (v - m), with v the raw value, m the league mean of the slice and n = epa_q1_off_n; null when the team is not rated in this breakdown. |
| `epa_q1_off_n` | Int64 | Plays behind the epa_q1_off values: the first-quarter plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `epa_q1_off_rank` | Float64 | Rank of epa_q1_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `explosive_rate_off_raw` | Float64 | Raw explosive-play rate (share of plays the EPA explosive flag marks) gained by the team's offense on all its kept plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `explosive_rate_off_adj` | Float64 | Always null: explosive_rate for the team's offense is published raw (adjusting did not make it more reliable). |
| `explosive_rate_off_shrunk` | Float64 | Display value of explosive-play rate (share of plays the EPA explosive flag marks) gained by the team's offense on all its kept plays: m + n / (n + 799.6) * (v - m), with v the raw value, m the league mean of the slice and n = explosive_rate_off_n; null when the team is not rated in this breakdown. |
| `explosive_rate_off_n` | Int64 | Plays behind the explosive_rate_off values: the kept plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `explosive_rate_off_rank` | Float64 | Rank of explosive_rate_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `success_late_down_off_raw` | Float64 | Raw success rate gained by the team's offense on third- and fourth-down plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `success_late_down_off_adj` | Float64 | Always null: success_late_down for the team's offense is published raw (adjusting did not make it more reliable). |
| `success_late_down_off_shrunk` | Float64 | Display value of success rate gained by the team's offense on third- and fourth-down plays: m + n / (n + 164.1) * (v - m), with v the raw value, m the league mean of the slice and n = success_late_down_off_n; null when the team is not rated in this breakdown. |
| `success_late_down_off_n` | Int64 | Plays behind the success_late_down_off values: the third- and fourth-down plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `success_late_down_off_rank` | Float64 | Rank of success_late_down_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `success_late_down_def_raw` | Float64 | Raw success rate allowed by the team's defense on third- and fourth-down plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `success_late_down_def_adj` | Float64 | Always null: success_late_down for the team's defense is published raw (adjusting did not make it more reliable). |
| `success_late_down_def_shrunk` | Float64 | Display value of success rate allowed by the team's defense on third- and fourth-down plays: m + n / (n + 184.9) * (v - m), with v the raw value, m the league mean of the slice and n = success_late_down_def_n; null when the team is not rated in this breakdown. |
| `success_late_down_def_n` | Int64 | Plays behind the success_late_down_def values: the third- and fourth-down plays of the team's defense in the fit; null when the team is not rated in this breakdown. |
| `success_late_down_def_rank` | Float64 | Rank of success_late_down_def_shrunk among the season's rated teams, 1 = best (lowest); average ties; null when the team is not rated in this breakdown. |
| `epa_q2_off_raw` | Float64 | Raw EPA per play gained by the team's offense on second-quarter plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_q2_off_adj` | Float64 | Always null: epa_q2 for the team's offense is published raw (adjusting did not make it more reliable). |
| `epa_q2_off_shrunk` | Float64 | Display value of EPA per play gained by the team's offense on second-quarter plays: m + n / (n + 237.9) * (v - m), with v the raw value, m the league mean of the slice and n = epa_q2_off_n; null when the team is not rated in this breakdown. |
| `epa_q2_off_n` | Int64 | Plays behind the epa_q2_off values: the second-quarter plays of the team's offense in the fit; null when the team is not rated in this breakdown. |
| `epa_q2_off_rank` | Float64 | Rank of epa_q2_off_shrunk among the season's rated teams, 1 = best (highest); average ties; null when the team is not rated in this breakdown. |
| `epa_q2_def_raw` | Float64 | Raw EPA per play allowed by the team's defense on second-quarter plays: the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `epa_q2_def_adj` | Float64 | Always null: epa_q2 for the team's defense is published raw (adjusting did not make it more reliable). |
| `epa_q2_def_shrunk` | Float64 | Display value of EPA per play allowed by the team's defense on second-quarter plays: m + n / (n + 287.8) * (v - m), with v the raw value, m the league mean of the slice and n = epa_q2_def_n; null when the team is not rated in this breakdown. |
| `epa_q2_def_n` | Int64 | Plays behind the epa_q2_def values: the second-quarter plays of the team's defense in the fit; null when the team is not rated in this breakdown. |
| `epa_q2_def_rank` | Float64 | Rank of epa_q2_def_shrunk among the season's rated teams, 1 = best (lowest); average ties; null when the team is not rated in this breakdown. |
| `iso_ppp_def_raw` | Float64 | Raw EPA per play allowed by the team's defense on its opponents' successful plays (isolated points per play): the plain mean over those plays, every game; null when the team is not rated in this breakdown. |
| `iso_ppp_def_adj` | Float64 | Always null: iso_ppp for the team's defense is published raw (adjusting did not make it more reliable). |
| `iso_ppp_def_shrunk` | Float64 | Display value of EPA per play allowed by the team's defense on its opponents' successful plays (isolated points per play): m + n / (n + 299.2) * (v - m), with v the raw value, m the league mean of the slice and n = iso_ppp_def_n; null when the team is not rated in this breakdown. |
| `iso_ppp_def_n` | Int64 | Plays behind the iso_ppp_def values: the opponents' successful plays (isolated points per play) of the team's defense in the fit; null when the team is not rated in this breakdown. |
| `iso_ppp_def_rank` | Float64 | Rank of iso_ppp_def_shrunk among the season's rated teams, 1 = best (lowest); average ties; null when the team is not rated in this breakdown. |

```python
load_cfb_adjusted_breakdowns(seasons=2024)
```

## load_cfb_special_teams_phase

Release: [cfb_special_teams_phase](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_special_teams_phase) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_special_teams_phase/cfb_special_teams_phase_{season}.parquet`

:::caution[Coverage]
Every phase is low-reliability on one season (shrunk split-half .19-.41 on 2014-2023). Kick returns are labeled noisier: the one phase whose shrunk value is less reliable split-half than its raw value on 2014-2023 (.259 vs .267), so read a kick return value or rank as a weak signal. A team with no opportunity in a phase (or no rated FG attempt) gets a trailing rank with no meaning: filter on the phase's _n (or fg_att) not null.
:::

### Returns {#load_cfb_special_teams_phase-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the values cover (the year the season starts): its FBS-vs-FBS games in the released play-by-play when the release was built. |
| `team_id` | Int64 | ESPN team id of the rated team (Int64). |
| `pos_team` | String | The team's name as the play-by-play carries it. |
| `games` | Int64 | The team's FBS-vs-FBS games in the season's play-by-play (FCS opponents and one corrupt 2024 game are not counted): the per-game denominator. |
| `punt_n` | Int64 | Opportunities in the phase: punts with EPA outside garbage time (the n in the shrinkage); null when none. |
| `punt_epa_raw` | Float64 | Raw value: the punting team's EPA per punt, mean over its opportunities outside garbage time; null when none. |
| `punt_epa_shrunk` | Float64 | Display value: punt EPA per opportunity shrunk toward the season's league mean of the phase by n / (n + k), k the phase's fixed penalty in `cfb_special_teams_phase`; null when none. |
| `punt_epa_per_game` | Float64 | The shrunk punt EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game; null when none. |
| `punt_rank` | Float64 | Rank of punt_epa_shrunk among the season's rated teams (highest = 1, ties averaged); a team with no opportunity gets a trailing rank with no meaning, so filter on punt_n not null. |
| `kickoff_n` | Int64 | Opportunities in the phase: kickoffs with EPA outside garbage time (the n in the shrinkage); null when none. |
| `kickoff_epa_raw` | Float64 | Raw value: the kicking team's EPA per kickoff (the negative of the receiving team's EPA on the play), mean over its opportunities outside garbage time; null when none. |
| `kickoff_epa_shrunk` | Float64 | Display value: kickoff EPA per opportunity shrunk toward the season's league mean of the phase by n / (n + k), k the phase's fixed penalty in `cfb_special_teams_phase`; null when none. |
| `kickoff_epa_per_game` | Float64 | The shrunk kickoff EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game; null when none. |
| `kickoff_rank` | Float64 | Rank of kickoff_epa_shrunk among the season's rated teams (highest = 1, ties averaged); a team with no opportunity gets a trailing rank with no meaning, so filter on kickoff_n not null. |
| `punt_return_n` | Int64 | Opportunities in the phase: opponent punts received with EPA outside garbage time (the n in the shrinkage); null when none. |
| `punt_return_epa_raw` | Float64 | Raw value: the receiving team's EPA per punt received (the negative of the punting team's EPA), mean over its opportunities outside garbage time; null when none. |
| `punt_return_epa_shrunk` | Float64 | Display value: punt return EPA per opportunity shrunk toward the season's league mean of the phase by n / (n + k), k the phase's fixed penalty in `cfb_special_teams_phase`; null when none. |
| `punt_return_epa_per_game` | Float64 | The shrunk punt return EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game; null when none. |
| `punt_return_rank` | Float64 | Rank of punt_return_epa_shrunk among the season's rated teams (highest = 1, ties averaged); a team with no opportunity gets a trailing rank with no meaning, so filter on punt_return_n not null. |
| `kick_return_n` | Int64 | Opportunities in the phase: opponent kickoffs received with EPA outside garbage time (the n in the shrinkage); null when none. |
| `kick_return_epa_raw` | Float64 | Raw value: the receiving team's EPA per kickoff received, mean over its opportunities outside garbage time; null when none. |
| `kick_return_epa_shrunk` | Float64 | Display value: kick return EPA per opportunity shrunk toward the season's league mean of the phase by n / (n + k), k the phase's fixed penalty in `cfb_special_teams_phase`; null when none. Labeled noisier: kick returns are the one phase whose shrunk value was less reliable split-half than the raw value on 2014-2023 (.251 vs .260), so read it as a weak signal. |
| `kick_return_epa_per_game` | Float64 | The shrunk kick return EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game; null when none. Noisier phase: see kick_return_epa_shrunk. |
| `kick_return_rank` | Float64 | Rank of kick_return_epa_shrunk among the season's rated teams (highest = 1, ties averaged); a team with no opportunity gets a trailing rank with no meaning, so filter on kick_return_n not null. Noisier phase: see kick_return_epa_shrunk. |
| `st_epa_per_game` | Float64 | Special-teams EPA per game: the sum of the four phases' per-game values (a phase with no opportunities adds 0), kick returns included. Field goals are not included. |
| `st_rank` | Float64 | Rank of st_epa_per_game (highest = 1, ties averaged). |
| `fg_att` | Int64 | Field-goal attempts rated: attempts outside garbage time with EPA, a make probability and a kicker id; null when none. |
| `fg_moe_raw` | Float64 | Raw field-goal makes over expected per attempt: mean of fg_made minus fg_make_prob over the team's rated attempts; null when none. |
| `fg_moe_shrunk` | Float64 | Display value: each kicker's makes over expected per attempt shrunk toward the season's league mean with the beta-binomial prior in `cfb_special_teams_phase`, averaged over the team's kickers by attempts; null when none. |
| `fg_rank` | Float64 | Rank of fg_moe_shrunk (highest = 1, ties averaged); a team with no rated attempt gets a trailing rank with no meaning, so filter on fg_att not null. |

```python
load_cfb_special_teams_phase(seasons=2024)
```

## load_cfb_groups

Release: [cfb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_groups/cfb_groups.parquet`

:::caution[Coverage]
One season-less file: one row per group lineage (the league, subdivisions, conferences, divisions) with the first and last season it had members. group_id is SDV's own id (e.g. cfb:big-ten) and names a lineage: a rename that keeps continuity keeps the id, a new body gets a new one, and notes records each call. Seasons are the STARTING year (2025 = the fall 2025 season).
:::

### Returns {#load_cfb_groups-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("cfb"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `first_season` | Int32 | First season in which the group had at least one member (STARTING year: 2025 = the fall 2025 season). |
| `last_season` | Int32 | Last season in which the group had at least one member (STARTING year: 2025 = the fall 2025 season). |
| `notes` | String | Builder notes on the group: the lineage decisions behind its group_id and any source caveats. |

```python
load_cfb_groups()
```

## load_cfb_group_seasons

Release: [cfb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_groups/cfb_group_seasons.parquet`

:::caution[Coverage]
One season-less file: one row per group per season it existed, with its name, short name, abbreviation and parent group AS OF that season (never today's label applied to the past) and its member count. season is the STARTING year (2025 = the fall 2025 season).
:::

### Returns {#load_cfb_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("cfb"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `season` | Int32 | Season the row describes (STARTING year: 2025 = the fall 2025 season). |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `name` | String | Full name of the group as of that season -- the label in use then, not today's name. |
| `short_name` | String | Short display name of the group as of that season. |
| `abbreviation` | String | Abbreviation of the group as of that season. |
| `parent_group_id` | String | group_id one level up as of that season (division -> conference -> subdivision -> league); null at the top level or where no higher group applied that season. |
| `n_teams` | Int32 | Number of member teams in the group that season. |

```python
load_cfb_group_seasons()
```

## load_cfb_group_aliases

Release: [cfb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_groups/cfb_group_aliases.parquet`

:::caution[Coverage]
One season-less file: every name, abbreviation, slug and source id that a source (cfbd, espn, sdv) uses for a group, each with the seasons it is valid for (valid_from / valid_to, inclusive; null = unbounded). Match a source's conference or division label here to reach group_id.
:::

### Returns {#load_cfb_group_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("cfb"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `source` | String | Source that uses this label or id (in this table: cfbd, espn, sdv); "sdv" marks SDV's own labels. |
| `source_id` | String | The source's own id for the group (ESPN group id, NCAA conf_id, CFBD id, MLB division id) when it has one; null otherwise. |
| `name_kind` | String | Kind of label in value: "name", "short_name", "abbreviation", "slug" or "code". |
| `value` | String | The label exactly as the source writes it; match a source's conference or division label against it to reach group_id. |
| `valid_from` | Int32 | First season the alias is valid for, inclusive (STARTING year: 2025 = the fall 2025 season); null = unbounded. |
| `valid_to` | Int32 | Last season the alias is valid for, inclusive (STARTING year: 2025 = the fall 2025 season); null = unbounded (still in use). |

```python
load_cfb_group_aliases()
```

## load_cfb_defense_vs_position

Release: [cfb_defense_vs_position](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_defense_vs_position) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_defense_vs_position/cfb_defense_vs_position_{season}.parquet`

:::caution[Coverage]
One row per (season, defense team_id, position_group QB / RB / WR / TE): what each defense allowed to that offensive group, sdv-py's defense_vs_position over the season's ESPN pbp and ESPN rosters (cfbfastR-cfb-data stage 66), regular season + postseason, FBS and FCS defenses alike (division says which). Published 2014-2026 (earlier ESPN rosters carry no positions, so no asset); a season with no asset is skipped. WR / TE rates are over targets naming a receiver, which ESPN often omits on incompletions (unattributed_target_share), so they read high; every _pct is among FBS qualifiers only and reads higher = better defense.
:::

### Returns {#load_cfb_defense_vs_position-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (START year, Int64) of the plays the row summarizes, regular season plus postseason. |
| `team_id` | Int64 | ESPN team id (Int64) of the DEFENSE the row describes. |
| `pos_team` | String | The defense's school name from the unified schedule (e.g. 'Auburn'); named pos_team like the summaries tables, though it is the defense here. |
| `division` | String | The defense's division from the unified schedule, e.g. 'fbs' or 'fcs' (the only two values in 2026); only fbs rows get a _pct. |
| `conference` | String | The defense's conference that season (e.g. 'Big Ten'). |
| `position_group` | String | Offensive group the row's plays belong to: 'QB' (every dropback), 'RB' (RB and FB), 'WR' or 'TE'; carriers and receivers are grouped by their ESPN roster position that season. |
| `plays` | Int64 | Plays counted for the group: for QB every dropback (pass attempt or sack) plus carries by rostered QBs; for RB, WR and TE the carries and named targets of the group's players. A completion to a TE counts for QB and for TE. |
| `games` | Int64 | Games in which the defense faced at least one of the group's plays. |
| `epa_per_play_allowed` | Float64 | Mean EPA of the group's plays against this defense; lower is the better defense. WR / TE rows are on targets naming a receiver. |
| `success_rate_allowed` | Float64 | Share (0-1) of the group's plays with EPA > 0; lower is the better defense. |
| `explosive_rate_allowed` | Float64 | Share (0-1) of the group's plays that are explosive: a dropback with EPA >= 2.4 or a carry with EPA >= 1.8; lower is the better defense. |
| `dropbacks` | Int64 | QB rows only (null otherwise): dropbacks faced, pass attempts plus sacks. ESPN's CFB pbp has no scramble flag, so a scramble is a carry. |
| `sack_rate_allowed` | Float64 | QB rows only: sacks per dropback, the rate at which the defense got sacks (0-1). Here HIGHER is the better defense. |
| `carries` | Int64 | RB rows only (null otherwise): carries by the season's rostered RBs and FBs against this defense. |
| `rush_yards_per_carry_allowed` | Float64 | RB rows only: rushing yards per RB / FB carry (the pbp's yds_rushed, statYardage where that is null); lower is the better defense. |
| `targets` | Int64 | WR / TE rows only (null otherwise): targets naming a receiver of the group. |
| `yards_per_target_allowed` | Float64 | WR / TE rows only: receiving yards per target naming a receiver, an incompletion or interception counting 0; lower is the better defense. |
| `qualified` | Boolean | True when games >= 3; only qualified FBS defenses get a _pct. |
| `unattributed_target_share` | Float64 | WR / TE rows only, the same value on both: of the throws the defense faced (dropbacks that are not sacks), the share naming no receiver, i.e. pass volume missing from the WR and TE rows (producer docs: FBS median 0.12 in 2014, 0.33 in 2024). |
| `epa_per_play_allowed_pct` | Float64 | Percentile (0-100) of epa_per_play_allowed among FBS defenses with qualified true in the season's position group, Weibull 100 * (n + 1 - rank) / (n + 1); higher = allowed less EPA per play. Null for FCS defenses, non-qualifiers and a cohort under 5 teams. |
| `success_rate_allowed_pct` | Float64 | Percentile (0-100) of success_rate_allowed among FBS defenses with qualified true in the season's position group, Weibull 100 * (n + 1 - rank) / (n + 1); higher = allowed a lower success rate. Null for FCS defenses, non-qualifiers and a cohort under 5 teams. |
| `explosive_rate_allowed_pct` | Float64 | Percentile (0-100) of explosive_rate_allowed among FBS defenses with qualified true in the season's position group, Weibull 100 * (n + 1 - rank) / (n + 1); higher = allowed a lower explosive rate. Null for FCS defenses, non-qualifiers and a cohort under 5 teams. |
| `sack_rate_allowed_pct` | Float64 | QB rows only. Percentile (0-100) of sack_rate_allowed among FBS defenses with qualified true in the season's position group, Weibull 100 * (n + 1 - rank) / (n + 1); higher = a HIGHER sack rate (the one reversed column). Null for FCS defenses, non-qualifiers and a cohort under 5 teams. |
| `rush_yards_per_carry_allowed_pct` | Float64 | RB rows only. Percentile (0-100) of rush_yards_per_carry_allowed among FBS defenses with qualified true in the season's position group, Weibull 100 * (n + 1 - rank) / (n + 1); higher = allowed fewer yards per carry. Null for FCS defenses, non-qualifiers and a cohort under 5 teams. |
| `yards_per_target_allowed_pct` | Float64 | WR / TE rows only. Percentile (0-100) of yards_per_target_allowed among FBS defenses with qualified true in the season's position group, Weibull 100 * (n + 1 - rank) / (n + 1); higher = allowed fewer yards per named target. Null for FCS defenses, non-qualifiers and a cohort under 5 teams. |

```python
load_cfb_defense_vs_position(seasons=2026)
```

## load_cfb_league_averages

Release: [cfb_league_averages](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_league_averages) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_league_averages/cfb_league_averages_{season}.parquet`

:::caution[Coverage]
One row per (season, level, entity, category, metric): the mean / median / sd / n baseline of every published metric column of the cfb team_summaries, passing, rushing and receiving tables plus the team-game frame behind cfb percentiles (cfbfastR-cfb-data league_averages.py). The statistics describe the distribution of team, qualified-player or team-game rows over the same population the _rank / _pct columns use, not a pooled per-play rate, and only FBS-vs-FBS games feed the family. Published 2004-2026; a season with no asset is skipped.
:::

### Returns {#load_cfb_league_averages-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (START year, Int64) the baseline describes. |
| `level` | String | Tier the row is scoped to: 'fbs' (all FBS), 'p4' (Power 5 including the Pac-12 through 2023, Power 4 from 2024) or 'g5' (Group of 5 / 6, same cutover). No 'fcs' level. |
| `entity` | String | Population the statistics are taken over: 'team' (team_summaries, team_game) or 'player' (passing, rushing, receiving). |
| `category` | String | Source table of the metric: 'team_summaries', 'passing', 'rushing', 'receiving', or 'team_game' (the per-game frame behind cfb percentiles). |
| `metric` | String | Name of the summarized column in that table (e.g. 'EPAplay', 'TEPA'). Ids, ranks, percentiles (incl. _pos_pct / _conf_pct) and sample-size columns are never metrics. |
| `mean` | Float64 | Unweighted mean of the metric across the qualifying rows with a finite value, not a pooled per-play rate. |
| `median` | Float64 | Median of the metric across the same qualifying, finite rows. |
| `sd` | Float64 | Sample standard deviation (ddof = 1) of the metric across the same rows; null when n == 1. |
| `n` | Int64 | Count of qualifying rows with a finite value the statistics are computed over, the same denominator as the matching _pct column. |
| `qualifier_min` | Float64 | Per-team-game leaderboard gate applied before summarizing a player category: 14.0 dropbacks (passing), 6.25 carries (rushing), 1.875 targets (receiving); null on the team categories. |

```python
load_cfb_league_averages(seasons=2026)
```

## load_cfb_metric_curves

Release: [cfb_metric_curves](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_metric_curves) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_metric_curves/metric_curves_{season}.parquet`

:::caution[Coverage]
One row per (season, entity, metric, down, x bucket): the league, team and player rate curves sdv-py's metric_curves builds from one season of the ESPN CFB pbp, regular season + postseason (cfbfastR-cfb-data stage 65): fg_pct_by_distance, fourth_conv_by_ytg and success_by_down_distance every season, cmp_pct_by_air_yards and epa_by_air_yards from 2025 only (earlier pbp has almost no air yards, so the producer drops them). Published 2004-2026; a season with no asset is skipped; a bucket with no attempt has no row. entity_id stays String, as metric_curves emits it (team and athlete ids share the column, id_source names the id space); team_id is Int64.
:::

### Returns {#load_cfb_metric_curves-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the curve covers (START year, Int64), regular season plus postseason. |
| `entity_type` | String | 'league' (every attempt), 'team' (the offense, or the kicking team) or 'player' (the passer on the air-yards curves, the kicker on fg_pct_by_distance; the other two curves have no player rows). |
| `entity_id` | String | ESPN team id on team rows, ESPN athlete id on player rows, null on league rows; String, as published and as metric_curves emits it. |
| `entity_name` | String | Team display name on team rows (e.g. 'Boston College Eagles'), the kicker's or passer's name as the pbp carries it on player rows; null on league rows. |
| `team_id` | Int64 | On player rows, the ESPN team id (Int64) of the team of most of the player's attempts in that bucket; null on league and team rows. |
| `id_source` | String | Id system of entity_id and team_id; always 'espn' here. |
| `metric` | String | Curve name: 'fg_pct_by_distance', 'fourth_conv_by_ytg', 'success_by_down_distance', 'cmp_pct_by_air_yards' or 'epa_by_air_yards' (the last two from 2025 on). |
| `down` | Int64 | Down (1-4) on success_by_down_distance rows, that curve's second axis; null on every other metric. |
| `x_lo` | Float64 | Inclusive lower edge of the bucket, in yards: kick distance (yds_fg) for fg_pct_by_distance, air yards for the air-yards curves, yards to go for the fourth-down and down-distance curves. Edges are fixed in metric_curves.BUCKET_EDGES. |
| `x_hi` | Float64 | Exclusive upper edge of the bucket, in the same yards (100 is an open top); an attempt at exactly x_hi falls in the next bucket, and one outside every bucket (e.g. a field goal under 15 yards) is dropped. |
| `attempts` | Int64 | Attempts in the bucket, always at least 1: field-goal attempts, pass attempts with air yards, fourth-down rushes and passes that stood, or standing scrimmage plays on downs 1-4. |
| `successes` | Int64 | Attempts in the bucket that succeeded: a made field goal, a completion (cmp_pct_by_air_yards), an EPA success (epa_by_air_yards, success_by_down_distance), or a fourth-down first down or offensive touchdown. |
| `rate` | Float64 | successes / attempts (0-1), computed exactly with no smoothing. |
| `epa_per_att` | Float64 | Mean pbp EPA of the bucket's attempts that have one (the kick or the play); null when none does. |

```python
load_cfb_metric_curves(seasons=2026)
```

## load_cfb_poll_analytics

Release: [cfb_poll_analytics](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_poll_analytics) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_poll_analytics/cfb_poll_analytics_{season}.parquet`

:::caution[Coverage]
One row per (season, season_type, week, poll, team_id): each published AP ('ap'), AFCA Coaches ('coaches') and CFP committee ('cfp') top 25 from ESPN's core-v2 rankings, plus an exit row for a team ranked in the poll's previous week and not this one (cfbfastR-cfb-data polls.py). ESPN's week W poll is the one released entering week W, and only the 25 ranked teams are captured, never others receiving votes. Published 2004-2026; a season with no asset is skipped. The 2026 asset's first week is 2 for AP and Coaches and 10 for the CFP.
:::

### Returns {#load_cfb_poll_analytics-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (START year, Int64) of the poll. |
| `season_type` | Int64 | ESPN season type of the poll: 2 regular season, 3 postseason (whose week 1 is the final poll). |
| `week` | Int64 | ESPN week slot the poll was published in, i.e. the poll released entering that week. |
| `poll` | String | Which poll: 'ap' (AP), 'coaches' (AFCA Coaches) or 'cfp' (CFP committee). |
| `team_id` | Int64 | ESPN team id (Int64) of the ranked team, parsed from the ranking entry's team $ref. |
| `rank` | Int64 | The team's rank this week, 1-25; null on an exit row. |
| `prev_rank` | Int64 | The team's rank in this poll's previous published week; null when it was unranked then, or in the poll's first week. |
| `move` | Int64 | prev_rank - rank, so a rise is positive; null unless both are set. |
| `entered` | Boolean | True when the team is ranked this week and was not in the poll's previous week; never true in the poll's first week. |
| `exited` | Boolean | True on an exit row: the team was ranked last week and is not this week (rank, points and first_place_votes null). |
| `weeks_ranked` | Int64 | Cumulative weeks the team has been ranked in this poll and season through this week; carried on exit rows. |
| `points` | Float64 | Poll points the team received this week (Float64); null on exit rows. |
| `first_place_votes` | Int64 | First-place votes the team received this week; null on exit rows and where ESPN omits the count. |

```python
load_cfb_poll_analytics(seasons=2026)
```

## load_cfb_poll_week_summary

Release: [cfb_poll_week_summary](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_poll_week_summary) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_poll_week_summary/cfb_poll_week_summary_{season}.parquet`

:::caution[Coverage]
One row per (season, season_type, week, poll): how much that week's AP, Coaches or CFP poll moved, computed from the week's cfb_poll_analytics rows (same producer). An unranked team counts as rank 26, over the union of teams ranked in this or the previous week. Published 2004-2026; a season with no asset is skipped.
:::

### Returns {#load_cfb_poll_week_summary-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (START year, Int64) of the poll. |
| `season_type` | Int64 | ESPN season type of the poll: 2 regular season, 3 postseason. |
| `week` | Int64 | ESPN week slot the poll was published in (entering that week), as in cfb_poll_analytics. |
| `poll` | String | Which poll: 'ap', 'coaches' or 'cfp'. |
| `volatility` | Float64 | Population standard deviation of prev26 - rank26 (each rank with unranked = 26) over the teams ranked in this or the previous week; null in the poll's first week. |
| `chaos` | Int64 | Sum of abs(prev26 - rank26) over the same teams (unranked = 26): total places moved; null in the poll's first week. |
| `entries` | Int64 | Teams that entered the poll this week (count of the week's entered rows in cfb_poll_analytics). |
| `exits` | Int64 | Teams that dropped out of the poll this week (count of the week's exited rows in cfb_poll_analytics). |

```python
load_cfb_poll_week_summary(seasons=2026)
```

## load_cfb_rolling_windows

Release: [cfb_rolling_windows](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_rolling_windows) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_rolling_windows/rolling_windows_{season}.parquet`

:::caution[Coverage]
One row per (entity, window_unit, metric, window_n): a player's last-N dropbacks / targets / carries or a team's last-N offensive plays, EPA per play and success rate against the previous N, the season start and the career baseline, from sdv-py's rolling_windows over every ESPN CFB pbp season 2004..season (cfbfastR-cfb-data stage 64). Events are scrimmage plays on downs 1-4 with an EPA, regular season + postseason; windows count events, not games, and cross season boundaries. Published 2004-2026, each computed through the season's last game (as_of_date); a season with no asset is skipped. entity_id stays String, as rolling_windows emits it; team_id is Int64.
:::

### Returns {#load_cfb_rolling_windows-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (START year, Int64) the rows run through; only entities with an event in this season appear. |
| `entity_type` | String | 'player' (dropback, target and carry windows) or 'team' (play windows). |
| `entity_id` | String | ESPN athlete id on player rows, ESPN team id on team rows; String, as published and as rolling_windows emits it. |
| `entity_name` | String | Name on the entity's latest event: the passer, receiver or rusher as the pbp names him, or the offense's display name on team rows (e.g. 'Boston College Eagles'). |
| `team_id` | Int64 | ESPN team id (Int64) of the offense on the entity's latest event, so a transfer carries his current team; equals entity_id on team rows. |
| `metric` | String | Value the window averages: 'epa' (EPA per event) or 'success_rate' (share of events that are an EPA success, the pbp's EPA_success flag). |
| `window_unit` | String | Event the window counts: 'dropback' (pass plays, sacks included), 'target', 'carry' (a CFB scramble is a carry) or 'play' (every counted offensive play of a team). |
| `window_n` | Int64 | Window size in window_unit events: dropback 50 / 100 / 300, target 30 / 60, carry 50 / 100, play 150 / 300 (sdv-py rolling_windows.WINDOWS). |
| `cur` | Float64 | Mean of the entity's last window_n events through the season (over fewer when the history is shorter; see n). |
| `prev` | Float64 | Mean of the window_n events immediately before cur's window; null unless a full window of earlier history (back to 2004) exists. |
| `season_start` | Float64 | Mean of the window_n events immediately before the season began, the entity's form entering it (no event of this season); null unless that full window exists. |
| `career_baseline` | Float64 | Mean of every event before cur's window back to 2004, this season's earlier events included; null unless at least window_n such events exist. |
| `delta_prev` | Float64 | cur minus prev, rounded to 12 decimals; null when prev is. |
| `delta_season` | Float64 | cur minus season_start, rounded to 12 decimals; null when season_start is. |
| `delta_career` | Float64 | cur minus career_baseline, rounded to 12 decimals; null when career_baseline is. |
| `delta_prev_rank` | Int64 | Rank of delta_prev among qualified rows with a prev that share entity_type, window_unit, window_n and metric (1 = biggest riser, ties share the lowest rank); null otherwise. |
| `n` | Int64 | Events in cur's window: window_n, or fewer when the entity's history is shorter. |
| `qualified` | Boolean | True when n equals window_n (the window is full); filter on it before building a hottest list. |
| `last_event_date` | Date | Date of the entity's latest event: its game's kickoff day in US/Eastern. |
| `as_of_date` | Date | Date of the season's latest event (US/Eastern kickoff day), the cutoff every row is computed through; one value per asset. |

```python
load_cfb_rolling_windows(seasons=2026)
```

## load_cfb_paper_index_games

Release: [cfb_paper_index_games](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_paper_index_games) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_paper_index_games/cfb_paper_index_games_{season}.parquet`

:::caution[Coverage]
One row per (game, team), two per game: the Paper Index (the win share each team's play deserved) and the eight margins it is fitted on, built from load_espn_cfb_pbp plays. Games need at least 20 scrimmage snaps on both sides. Shares are fitted on who won, so read them as a description of a finished game, not as a forecast; paper_index_span says which seasons the fit saw. Published 2004-2026.
:::

### Returns {#load_cfb_paper_index_games-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game id, typed as the released pbp's game_id (Int64 in espn_cfb_pbp and espn_nfl_pbp). |
| `team_id` | Int64 | ESPN id of the team the row describes, typed as the released pbp's pos_team_id (Int64 in espn_cfb_pbp and espn_nfl_pbp). |
| `season` | Int64 | Season of the game, as the pbp keys it (CFB and NFL starting year). |
| `season_type` | Int64 | ESPN season type of the game (seasonType): 2 regular season, 3 postseason. |
| `week` | Int64 | ESPN week number of the game within its season type. |
| `won` | Boolean | Whether the team outscored its opponent (final score from the game's last play). |
| `paper_share` | Float64 | The team's Paper Index share in [0, 1]: its deserved-win probability from the eight margins through the league's fitted intercept-free logistic. |
| `opp_share` | Float64 | The opponent's Paper Index share; paper_share + opp_share = 1. |
| `success_margin` | Float64 | Team EPA success rate minus the opponent's, over scrimmage snaps. |
| `explosive_margin` | Float64 | Team explosive-play rate (EPA_explosive) minus the opponent's, over scrimmage snaps. |
| `explosive_epa_margin` | Float64 | Team explosiveness (mean EPA per successful snap) minus the opponent's. |
| `opp_conversion_margin` | Float64 | Team scoring-opportunity conversion (share of opportunity drives that scored; 0.5 with no opportunities) minus the opponent's. |
| `pts_per_opp_margin` | Float64 | Team points per scoring opportunity minus the opponent's (NFL counts made field goals; no opportunities takes the league's train-season average). |
| `field_position_margin` | Float64 | Expected points of the team's average drive start on the league's bundled EP-by-yardline curve minus the opponent's. |
| `havoc_margin` | Float64 | Havoc rate the team's defense created (havoc allowed on opponent snaps) minus the havoc rate its offense allowed. |
| `turnovers_margin` | Float64 | Turnovers the opponent's offense committed minus the team's. |
| `paper_index_span` | String | How the season relates to the fit: "train" (2016-2023), "holdout" (2024-2025) or "out_of_span". |

```python
load_cfb_paper_index_games(seasons=2025)
```

## load_cfb_coaches

Release: [espn_cfb_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_coaches) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_coaches/coaches_{season}.parquet`

:::caution[Coverage]
ESPN's college football head coaches as captured daily: one row per (snapshot day, coach), about 270 a day. A school can have more than one row on a day, so count teams on team_id. Published from the December 21, 2026 snapshot on. Snapshots are only added to; ESPN serves no history. season is the starting calendar year.
:::

### Returns {#load_cfb_coaches-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). Every coach repeats on every snapshot, so filter to one as_of_date for the current list. |
| `league` | String | League code ("cfb" on every row). |
| `season` | Int64 | Season of the snapshot (Int64), keyed by its starting calendar year (2026 for the season that ends in January 2027). |
| `coach_id` | Int64 | ESPN coach id (Int64). |
| `first_name` | String | Coach's first name. |
| `last_name` | String | Coach's last name. |
| `team_id` | Int64 | ESPN team id of the team they coach (Int64); joins to the ESPN college football teams and schedule datasets. |
| `experience` | Int64 | Years of head-coaching experience as ESPN lists it (Int64); null on most rows. |

```python
load_cfb_coaches(seasons=2026)
```
