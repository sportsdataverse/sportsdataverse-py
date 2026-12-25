<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [fantasy_luck fixtures](#fantasy_luck-fixtures)
  - [ESPN](#espn)
  - [Sleeper](#sleeper)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# fantasy_luck fixtures

Real public leagues for `sportsdataverse/analytics/fantasy_luck.py`, captured on 2026-12-24 with no cookies.
Each file is complete (every team, every regular-season week) but holds only the keys the parsers read, plus
the platform's own standings, which the tests use as the answer key. Team names are replaced by `Team <id>`
and no member or owner id is kept.

## ESPN

`https://lm-api-reads.fantasy.espn.com/apis/v3/games/<game>/seasons/<season>/segments/0/leagues/<id>` with
`view=mMatchupScore&view=mSettings&view=mTeam`. Both leagues started after week 1, so their earlier matchups
are undecided 0-0 rows. The answer key is `teams[].record` and `teams[].playoffSeed`.

- `espn_fba_1535462463.json`: 2026-27 men's basketball, 10 teams. Weeks 5 to 9 are decided, week 10 is being
  played (it already has partial points), 11 to 19 are ahead. Ties go to head-to-head record.
- `espn_ffl_557722070.json`: 2026 football, 10 teams. Weeks 13 and 14 are the whole regular season; the
  playoffs have started. Ties go to total points.

## Sleeper

`https://api.sleeper.app/v1/league/<id>` and its `/rosters`, `/matchups/<week>` and `/winners_bracket`. The
answer key is each roster's `settings` (record and points) and the teams that enter the bracket.

- `sleeper_289646328504385536.json`: the league in Sleeper's own API docs, 2018, 12 teams, 13 weeks. Its
  `start_week` is 2, but week 1 counted in the official records. Teams 2 and 6 met in week 8 and the scores
  the API gives now, 128.74 to 127.16, are the reverse of the result in the standings: a later correction.
- `sleeper_median_game.json`: 2026, 14 teams, 14 weeks. Every team also plays the league's median score each
  week. One week the two middle scores were level, so two teams tied the median.
- `sleeper_late_start.json`: 2026, 8 teams. `start_week` is 4: week 3 has scores that never counted.
