# Who gets the minutes when a player is out? The rule, written before any result

Written December 26, 2026, before any forecast was made. Only column names and row counts had been read. ACC-2026-0201, idea E.
Nothing here ships: a pass is a proposal for a later, separate decision.

## The question

Guan and Zhou (2026, arXiv 2611.34688) find that when a core NBA player is ruled out, teammates whose statistics look like his
play a little more: 0.63 minutes for one standard deviation of likeness. It did not improve their forecasts of minutes. We
ask the forecast question again with our own files, against a plain way of sharing out the missing minutes.

## Data

`nba_stats_injury_report`, `nba_stats_player_game_logs`, `nba_stats_schedules`, regular season, seasons named by the year they
end. The official report starts on December 17, 2018. Tuning: 2019 to 2022. Scored once: 2023 to 2025. 2026 is not read. The paper used
2024 to 2026, so its finding is known for two of these seasons, though not against this baseline.

## One case

A regular season game in which at least one core player misses his **first** game of an absence, listed as out with an injury
or illness on the last report before tip-off, after playing in the team's previous game. Core is 24 minutes or more on average over the
games he played among the team's last ten. The team has played at least ten games, and the game did not go to overtime.

- **Teammates forecast:** everyone who averaged 5 minutes or more over the team's last ten games (a game not played is 0),
  is not out on the report, and is still with the team. A teammate who then does not play counts as 0 minutes. A core player missing
  without being listed stays in as a miss for everyone.
- **Missing minutes:** 240 less the teammates' own averages.

## Two forecasts

Each teammate gets his average plus a part of the missing minutes, up to 42 in all; what is cut off is shared out again.

- **Plain:** parts in proportion to average minutes to the power *a*, times room left (42 less the average) to the power *b*.
- **Role:** the plain weight times exp(*c* x likeness).

Likeness is minus the distance between a teammate's and the absent players' (weighted by minutes) threes tried, assists and
rebounds per minute, season to date, each divided by its spread over the league's players, then standardized within the case.
*a* and *b* come from 0, 0.5, 1, 1.5, 2 and *c* from -0.5 to 1 in steps of 0.05, each forecast tuned for itself by the lowest mean
absolute error on 2019 to 2022.

## Measure and pass

Mean absolute error of a teammate's minutes, each case weighted by its teammates. Ranges are 95%, 2,000 resamples of whole team-seasons,
seed 20261226. The role forecast **passes** if all three hold:

1. the range of its gain over the plain forecast is above zero;
2. it is better in each of the three scored seasons;
3. the gain is at least 5% of what the plain forecast gains over giving everyone his average.

Also reported: the minutes tied to one standard deviation of likeness (the paper's number), and the plain forecast's gain over the averages.
A fail closes the question for these seasons.
