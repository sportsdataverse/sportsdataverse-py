# College player rating recipes: results

Development scores, January 1, 2027, on the corrected possessions. Nothing published reads this folder.

Squared error of each floor's margin per 100 possessions, below zero is better, with a 95% range over whole games.
"Later" rates on games through February 1 and scores the rest of the season; "next" rates a season and scores the
next one. Seasons 2015 to 2020 and 2022, every setting chosen on earlier seasons only. These seasons are used up for
these recipes. 2023 to 2026 were never scored here.

| Recipe | Men, later | Men, next | Women, later | Women, next |
|---|---|---|---|---|
| SKILL against three-season RAPM | -4.22 | -3.67 | -9.08 | -3.21 |
| ROLE against three-season RAPM | -4.80 | -2.74 | -8.08 | -1.24 |
| The fixed mix against three-season RAPM | -6.82 | -5.39 | -12.47 | -3.99 |
| The fixed mix against the blended rating, refitted walk-forward | -0.11 (-0.59 to +0.33) | -0.73 (-1.05 to -0.42) | -1.40 (-1.93 to -0.87) | -0.58 (-0.97 to -0.17) |

Beside the remodeled blend (`cbb_rating_remodel`), 2016 to 2020 and 2022, blend minus mix (`beside.py`):

| Score | Men | Women |
|---|---|---|
| Later, no home edge on neutral courts for the blend (decides) | -1.27 (-1.85 to -0.74) | -0.31 (-0.97 to +0.35) |
| Next, each with its own carry-over and newcomer level (decides) | +0.77 (+0.48 to +1.06) | +0.84 (+0.51 to +1.18) |
| Next, the blend's own scorer | -0.01 (-0.36 to +0.34) | +0.06 (-0.36 to +0.51) |

The rule, written before the scores, asked for a clear lead later in the season in both leagues and no loss the next
season. Neither rating meets it against the other, so the remodeled blend stays the first candidate. With the blend as
a fifth member the mix fails for men later in the season (+0.49, +0.11 to +0.91), but it beats the blend on every
next-season score in both leagues. That is an idea for games neither has seen, not a result to adopt.

`frozen.json` holds the mix's weights and settings as they stood after 2022.
