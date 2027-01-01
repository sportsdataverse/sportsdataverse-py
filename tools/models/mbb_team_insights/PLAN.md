# Most needed player, keys to victory and neutral-court results, men's college basketball: the plan

Register row ACC-2026-0724. Written December 31, 2026, committed 11:15 PM ET, before any score was seen. Nothing here ships by itself.

**Seasons.** Choices are made on 2015 to 2022 without 2021 (no crowds, few games). The check is 2023 to 2026, scored once per part. Those four
seasons chose between whole player ratings (ACC-2026-0497) and tested travel and a host's own home court (ACC-2026-0237). Nobody has scored
absences, crowds or win-loss targets on them. Ranges are 95%, from a bootstrap over games (over teams in part 2).

## Part 1. Most needed player

*How many points a game does the team lose without him?* The answer has to match what happened when players really missed games.

**Ratings as of a date.** The blended rating's own code and frozen constants (`cbb_blended_rating/constants_mens.json`, fitted on 2012 to 2022), on games
through a cutoff: December 15, January 1, January 15, February 1, February 15, March 1. A game is scored with the latest cutoff before its day, so
nothing from the game or after it is used.

**Regulars.** At the cutoff: played in at least 80% of the team's games and in its last one, at least 15 minutes a game played, at least five team
games. A regular without minutes in the box score of a later game, before the next cutoff, is absent. Players already out at the cutoff are not
counted: the team's rating has begun to show their absence.

**Games.** Two Division I teams, both with a rating and a box score of at least seven players. Margin expected = scale x rating gap x possessions / 100 + home
court (none at a neutral site). Scale and home court are fitted on the choosing seasons, together with the loss below.

**Forecasts of the loss,** each with one multiplier fitted on the choosing seasons. `share` is minutes a game / 40.

| Name | Loss, points per 100 possessions |
| --- | --- |
| nobody | 0 |
| minutes | share (every player counts alike) |
| points | his points a game |
| on-off | share x (team's net rating with him less without him, raw) |
| team | share x (his rating less the minutes-weighted rating of his teammates) |
| room | share x (his rating less his teammates' by room left under 36 minutes, those with 5 or more minutes a game) |
| fixed | share x (his rating less one replacement level, from -6 to 2 by 0.5) |

The one of `team`, `room`, `fixed` with the smallest squared error on the choosing seasons goes to the check.

**Pass mark,** all four: (1) squared error below `nobody`, range below zero; (2) below `minutes`, range below zero: the rating has to matter, not
only the minutes; (3) better than `nobody` in at least three of four seasons; (4) the multiplier refitted on the check seasons, divided by the one in
use, has a range that holds 1 and stays above 0.5. `points` and `on-off` are reported, not required.

If only (2) fails, no player ranking ships.

## Part 2. Keys to victory

The team page has a win profile (ACC-2026-0516): the five of eight four-factor numbers that differ most between a team's wins and losses, with a target for
each. Two questions: are they the *team's* keys, or those of every team? And does it matter that wins come against weaker teams?

Games through January 31 set the keys; later games are judged from their own box scores. At least five wins and five losses on each side of the date.
Box scores as in `game_team_rates`.

- **Own keys:** number of its five targets met. **Everyone's keys:** the same five numbers for all teams (the five with the largest average standardized gap on the choosing seasons),
  with targets halfway between this team's averages in wins and in losses.
- Each count is turned into a chance of winning by one logistic line fitted on the choosing seasons; the score is log loss on later games.
- **Repeat:** the correlation across teams between the standardized gap before and after January 31, for each number, after taking out the league average.

*Rule.* If own keys beat everyone's keys on the check, range below zero, the page may call them the team's own. If not, it must show the usual gap of a Division I team beside
each number and say that the list is mostly the same for everyone. Either way the number of wins and losses behind it is shown.

## Part 3. Results as if on a neutral court

Take the home edge out of each result. Margins per 100 possessions, from `mbb_team_adjustment_ledger`; possessions and sites as published there.

1. **Is the edge in use (2.93 per 100 possessions) right?** One least-squares solve per season for every team's strength and the home edge together. The edge pooled over the choosing
   seasons replaces 2.93 on this page if its range leaves out 2.93. Check: the same solve on 2023 to 2026 gives an edge within 0.5 of the chosen one, and nearer to it than to 2.93.
2. **Does the crowd matter?** Three versions of the edge: constant; constant + log(attendance / 1,000); constant + attendance as a share of the host's largest that season. The crowd terms are fitted in the
   same solve, so a host's strength cannot pass for its crowd. Check: take each version's edge out of every game, solve for the teams without the game, and compare the squared error on home games with attendance above zero.
   A crowd version is used only if it beats the constant, range below zero, in at least three of four seasons. Otherwise every home game gets the same edge. 2021, mostly without crowds, is
   described, never chosen on.
3. **Is the neutral margin the better record of a game?** Teams that met twice in a season at each other's gym: the neutral margin of the first game must be closer to that of the second than the raw margins
   are to each other (squared error, range below zero).

If 1 and 3 hold, the page shows the record and margin as if on a neutral court, and the games the edge decided.

## Changed before the check

December 31, 2026, committed 11:24 PM ET, after seeing the choosing seasons only. Part 3 first took the home edge from a regression on the gap between two published
ratings. That gave 4.89 per 100 possessions, and it is too high: ratings carry noise, so the gap counts for 0.89 of itself, hosts are on average 5.2 better than their guests, and the lost tenth of that ends
up in the home edge. Two ways without the fault give 3.8 to 4.9 by season (solving for teams and home court together) and 4.40 +- 0.12 (half the difference between the two games of a home-and-home). So points
1 and 2 now solve for the teams and the edge together. The same fault would have let a crowd stand in for a strong host. The pass marks are as strict as before.
