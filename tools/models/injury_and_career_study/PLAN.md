# Injuries and career length: the rules, written before any result

Written December 26, 2026, before any outcome was joined to any input. Until then only column names, row counts and
the lists of injury words had been read. Item "survival / hazard models for injury and career length" of the modeling
agenda. Nothing here ships: a model that passes is a proposal for a later, separate decision.

## Data (public files only)

- NBA: `nba_stats_injury_report` (the league's official report, first one December 17, 2018),
  `nba_stats_player_game_logs`, `nba_stats_schedules`, `nba_stats_rosters` (birth dates). Seasons are named by the year
  they end.
- NFL: nflverse `injuries` and `weekly_rosters`. The rosters mark game-day inactives (`INA`) from 2019 on, so the
  question starts there. Snap counts are not used, because they come from Pro Football Reference.

Regular season only. None of these seasons has been used to score an injury or career question before.

## A. NBA: when does an injured player come back?

- An absence starts with the first regular season game of his team that a player misses while the last report before
  tip-off lists him as out with an injury or illness, after a game he played for that team in the same season. It lasts
  until he plays for that team again. A game he misses for another listed reason, or without being listed, stays part
  of the absence.
  It is cut off, not counted as a return, at the team's last regular season game or when he turns up for another team.
- One row for each missed game: does he play in the team's next game?
- Baseline: the return rate by number of games missed so far (1, 2, 3, 4-5, 6-8, 9-12, 13-20, 21-35, 36+).
- Model: penalized logistic regression on that same grouping, plus the kind of injury and body part as listed at that
  time, days since his last game, days until the next game, his age, his average minutes over the ten games before the
  absence, and whether 15 or fewer team games are left.
- Fit on 2019 to 2023, penalty chosen by leaving out one of those seasons at a time. Tested once on 2024 to 2026.
- **Passes if** the log loss is lower than the baseline's with the mean difference plus two standard errors at or below
  zero, players resampled whole; **and** in every tenth of the predicted chances the seen rate is within 0.05; **and**
  at the first missed game the chance of being back within five team games (the row model run forward) has a lower
  Brier score than the baseline's by the same margin.

## B. NBA: does a heavy workload come before an injury?

- One row for each game a player played in which the team has a next regular season game: does an absence (as in A)
  of three games or more start in the next game? Players averaging under 15 minutes over their last ten games are left
  out, because their absences are harder to see.
- History baseline: logistic regression on age, average minutes over the last ten games, injury absences and games
  missed in the 365 days before, and whether he came back from an absence within his last ten games.
- Load model: the same, plus minutes in the last 7 days, those minutes against his own average week over the 28 days
  before, games in the last 7 days, and whether the next game is on the following day.
- Rows start with the 2020 season, so that a year of history exists. Fit on 2020 to 2023, tested once on 2024 to 2026.
- **Load adds something if** its log loss beats the history baseline with the mean difference plus two standard errors
  at or below zero, players resampled whole. History is judged against the flat rate the same way. A null result is a
  result, and the write-up says how small an effect these data could have shown.

## C. NBA: how long do careers last?

- One row for each player and regular season, 1997 on: does he play in either of the next two seasons? If not, that was
  his last season. The final two seasons in the files can't be judged, so rows stop at 2024.
- Baseline: the rate by age (under 22, each age from 22 to 37, 38 and over).
- Model: logistic regression on age (linear, squared, and years past 32), seasons played so far (0, 1, 2, 3-4, 5-8, 9+,
  counted in these files, so a career begun before 1997 is flagged), games played as a share of the schedule, minutes a
  game, and points and minutes changes from the season before. No rating is used.
- Fit on 1997 to 2012 with the penalty chosen by leaving out blocks of four seasons. Tested once on 2013 to 2024.
- **Passes if** the log loss beats the baseline by the same margin with players resampled whole, and in every tenth of the
  predicted chances the seen rate is within 0.05.

## D. NFL: he is listed on Friday. Does he play?

- One row for each player, regular season week and team on the injury report whose weekly roster status that week is
  active or inactive. Players on injured reserve or the practice squad are left out.
- Baseline: the rate by game status (out, doubtful, questionable, no status).
- Model: logistic regression on game status, the last practice listing, their combination, position group, body part, and
  whether he was inactive the week before.
- Fit on 2019 to 2022, tested once on 2023 to 2025. 2026 is left alone for a later check.
- **Passes if** the log loss beats the baseline by the same margin with players resampled whole, and in every tenth of the
  predicted chances the seen rate is within 0.05.

## For all four

Tenths are of the test rows, ordered by predicted chance; a tenth made up of tied chances is merged with the next. Two
hundred resamples, seed 20261226. Test seasons are scored once. If a fault in the code is found afterwards, the rerun is
reported as a rerun, with both numbers.

## Changes made after looking at the fitting seasons only, before any test season was scored

Same day. The first runs read the fitting seasons alone and turned up two faults in the plan.

1. **B, load.** As planned, the minutes include the game just played. A player hurt in that game leaves early, so his
   short night predicts the absence it caused, and the fitted sign was negative: fewer minutes, more injuries. That
   is the injury itself, not workload. The question is now answered by a second pair of models, measured **before the
   game in which he may get hurt**: average minutes over up to ten games before it (15 or more), minutes and games in
   the 7 days before it, those minutes against his usual week over the 28 days before those, and whether his team
   played the day before. History is taken before that game too. The outcome is unchanged: an absence of three games
   or more that starts right after the game. The pair as first planned is scored and reported beside it, but does not
   answer the question.
2. **D, roster status.** 106 team weeks of 2019 (weeks 1 to 4 and 6) and 15 others up to 2025 list nobody as inactive,
   which can't be right, so players ruled out count as active there. Team weeks without a single inactive player are
   left out.

Also settled then: rows with no known next game are dropped; the five-game forecast needs five more team games
that season with the player still on the team; a missing birth date gets its own flag.

## Found while scoring the test seasons

The first scored run stopped before it printed or wrote anything: six rows of the 2024 NFL report say "Note" where the
game status belongs, and the code knew only the four real statuses. Their own text says there is no game status, so they
count as none. The run was repeated with that one change. No test number had been seen, and nothing else changed.
