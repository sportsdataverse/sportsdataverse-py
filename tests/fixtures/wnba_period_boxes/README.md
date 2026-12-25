# WNBA period boxes and rotations

`games.json` holds four real WNBA games, one entry per game id:

- `periods`: the stored `boxscoretraditionalv3` answers for the one-second window asked for at each period
  (`RangeType=2`), trimmed to team id, player id and minutes.
- `stints`: the same game's `gamerotation` rows as `[team_id, person_id, in, out]`, in tenths of a second
  of real game time.

Source: `wnba_stats/json/{boxscoretraditionalv3_period,gamerotation}/{season}/{game_id}.json` in
[wehoop-wnba-stats-raw](https://github.com/sportsdataverse/wehoop-wnba-stats-raw), read 2026-12-22. The answers were
captured with windows of `(period - 1) * 6000` tenths (overtime from 24000), the 10-minute-quarter tick.

| game | season | team boxes with players, by period |
|---|---|---|
| 1020900212 | 2009 | overtime only |
| 1021400079 | 2014 | overtime only |
| 1021500159 | 2015 | periods 2, 3 and 4 |
| 1021800031 | 2018 | overtime only |

The five players listed are the five the rotation has on court with the same number of minutes left on a
12-minute quarter's clock, not the five at the tick that was asked for. Over every stored game from 2016 on that has a
rotation, that holds for 393 of 412 team boxes, against 43 of 412 for the tick.

## The corrected windows

`corrected_windows.json` holds four more real games in the shape of the payload itself, trimmed to its time, team id,
player id and minutes:

- 1020600147 (2006), 1020800182 (2008, overtime) and 1022600089 (2026, overtime): answers to windows at 1200, 8400, 15600,
  22800 and 28800, captured 2026-12-24. `on_court` is the five the stored `gamerotation` has at that tick. Every quarter
  lists exactly those five. In overtime one team of each game also lists a player from the end of the fourth quarter.
- 1042600307 (2026 Finals, Game 7): the stored answers to the old windows, captured 2026-12-23. Periods 3 and 4 list five
  players of another moment, so only `meta.time` tells them from a corrected answer.
