---
title: "CFB dataset loaders — Other: adjusted_breakdowns–player_aliases"
sidebar_label: "Other: adjusted_breakdowns–player_aliases"
sidebar_position: 18
description: "CFB dataset loaders — Other: adjusted_breakdowns–player_aliases — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# CFB dataset loaders — Other: adjusted_breakdowns–player_aliases

## load_cfb_adjusted_breakdowns

Release: [cfb_adjusted_breakdowns](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_adjusted_breakdowns) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_adjusted_breakdowns/cfb_adjusted_breakdowns_{season}.parquet`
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
Every phase is low-reliability on one season (shrunk split-half .19-.41 on 2014-2023). Kick returns are labelled noisier: the one phase whose shrunk value is less reliable split-half than its raw value on 2014-2023 (.259 vs .267), so read a kick return value or rank as a weak signal. A team with no opportunity in a phase (or no rated FG attempt) gets a trailing rank with no meaning: filter on the phase's _n (or fg_att) not null.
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
| `punt_epa_shrunk` | Float64 | Display value: punt EPA per opportunity shrunk toward the season's league mean of the phase by n / (n + 63.1); null when none. |
| `punt_epa_per_game` | Float64 | The shrunk punt EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game; null when none. |
| `punt_rank` | Float64 | Rank of punt_epa_shrunk among the season's rated teams (highest = 1, ties averaged); a team with no opportunity gets a trailing rank with no meaning, so filter on punt_n not null. |
| `kickoff_n` | Int64 | Opportunities in the phase: kickoffs with EPA outside garbage time (the n in the shrinkage); null when none. |
| `kickoff_epa_raw` | Float64 | Raw value: the kicking team's EPA per kickoff (the negative of the receiving team's EPA on the play), mean over its opportunities outside garbage time; null when none. |
| `kickoff_epa_shrunk` | Float64 | Display value: kickoff EPA per opportunity shrunk toward the season's league mean of the phase by n / (n + 160.2); null when none. |
| `kickoff_epa_per_game` | Float64 | The shrunk kickoff EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game; null when none. |
| `kickoff_rank` | Float64 | Rank of kickoff_epa_shrunk among the season's rated teams (highest = 1, ties averaged); a team with no opportunity gets a trailing rank with no meaning, so filter on kickoff_n not null. |
| `punt_return_n` | Int64 | Opportunities in the phase: opponent punts received with EPA outside garbage time (the n in the shrinkage); null when none. |
| `punt_return_epa_raw` | Float64 | Raw value: the receiving team's EPA per punt received (the negative of the punting team's EPA), mean over its opportunities outside garbage time; null when none. |
| `punt_return_epa_shrunk` | Float64 | Display value: punt return EPA per opportunity shrunk toward the season's league mean of the phase by n / (n + 215.6); null when none. |
| `punt_return_epa_per_game` | Float64 | The shrunk punt return EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game; null when none. |
| `punt_return_rank` | Float64 | Rank of punt_return_epa_shrunk among the season's rated teams (highest = 1, ties averaged); a team with no opportunity gets a trailing rank with no meaning, so filter on punt_return_n not null. |
| `kick_return_n` | Int64 | Opportunities in the phase: opponent kickoffs received with EPA outside garbage time (the n in the shrinkage); null when none. |
| `kick_return_epa_raw` | Float64 | Raw value: the receiving team's EPA per kickoff received, mean over its opportunities outside garbage time; null when none. |
| `kick_return_epa_shrunk` | Float64 | Display value: kick return EPA per opportunity shrunk toward the season's league mean of the phase by n / (n + 119.5); null when none. Labelled noisier: kick returns are the one phase whose shrunk value was less reliable split-half than the raw value on 2014-2023 (.259 vs .267), so read it as a weak signal. |
| `kick_return_epa_per_game` | Float64 | The shrunk kick return EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game; null when none. Noisier phase: see kick_return_epa_shrunk. |
| `kick_return_rank` | Float64 | Rank of kick_return_epa_shrunk among the season's rated teams (highest = 1, ties averaged); a team with no opportunity gets a trailing rank with no meaning, so filter on kick_return_n not null. Noisier phase: see kick_return_epa_shrunk. |
| `st_epa_per_game` | Float64 | Special-teams EPA per game: the sum of the four phases' per-game values (a phase with no opportunities adds 0), kick returns included. Field goals are not included. |
| `st_rank` | Float64 | Rank of st_epa_per_game (highest = 1, ties averaged). |
| `fg_att` | Int64 | Field-goal attempts rated: attempts outside garbage time with EPA, a make probability and a kicker id; null when none. |
| `fg_moe_raw` | Float64 | Raw field-goal makes over expected per attempt: mean of fg_made minus fg_make_prob over the team's rated attempts; null when none. |
| `fg_moe_shrunk` | Float64 | Display value: each kicker's makes over expected per attempt shrunk toward the season's league mean with a beta-binomial prior of 118.6 attempts (n / (n + 118.6)), averaged over the team's kickers by attempts; null when none. |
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

## load_cfb_player_aliases

Release: [cfb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_groups/cfb_player_aliases.parquet`

:::caution[Coverage]
One season-less file: every player id another source (cbs, fox, ncaa, yahoo) uses for an ESPN athlete (athlete_id, a string; athlete_id_source = espn), with the ESPN team the match was made on (team_id) and the seasons it held (valid_from / valid_to, inclusive). match_method and match_confidence carry the matching leg's own method and score. Filter on source before joining on source_player_id. stats.ncaa.org roster ids (source ncaa) are new every season. Seasons are the STARTING year (2025 = the fall 2025 season).
:::

### Returns {#load_cfb_player_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("cfb"). |
| `athlete_id` | String | ESPN athlete id the provider id points to, as a string (e.g. "4433134"). Join on it to reach ESPN player data; the ESPN player loaders (load_cfb_player_box and its siblings) carry it as Int64, so cast first with pl.col("athlete_id").cast(pl.Int64). |
| `athlete_id_source` | String | Id space of athlete_id; always "espn" in this table. |
| `source` | String | Provider whose player id this is (in this table: cbs, fox, ncaa, yahoo). |
| `source_player_id` | String | The source's own player id (e.g. Yahoo ncaaf.p.316907, Fox 76284). It means something only within its source, so filter on source first. stats.ncaa.org roster ids (source ncaa) are new every season. |
| `team_id` | String | ESPN team id (a string) the athlete was on in these seasons: the team block the match was made in, an ESPN team-season of load_cfb_team_group_seasons. |
| `source_team_id` | String | The source's own team id when the matching leg gives one (the season's stats.ncaa.org team id; the Fox / Yahoo / CBS team for the NFL); null otherwise. |
| `valid_from` | Int32 | First season the id is on that team, inclusive (STARTING year: 2025 = the fall 2025 season). |
| `valid_to` | Int32 | Last season the id is on that team, inclusive (STARTING year: 2025 = the fall 2025 season). A gap or a change of match method splits the window into two rows. |
| `match_method` | String | The matching leg's own method (exact_name, fuzzy_jw, the NCAA tiers name_jersey / name / last_jersey / jaro_winkler, CFB rosters name); crosswalk for a leg that names none; propagated when a pair matched in another season was carried to this provider id; override for a hand-verified override. |
| `match_confidence` | Float64 | The leg's own match confidence where it gives one (the lowest in the window); the NCAA tiers score 1.0 / 0.95 / 0.9 / 0.85; null otherwise. |
| `evidence` | String | The release asset or sportsdataverse/sdv-reference-data file the row came from. |

```python
load_cfb_player_aliases()
```
