# WNBA games read with period box scores

Raw stats.wnba.com payloads of six games, copied on 2026-12-26 from
[wehoop-wnba-stats-raw](https://github.com/sportsdataverse/wehoop-wnba-stats-raw) at `bb786c4`
(`wnba_stats/json/{endpoint}/{season}/{game_id}.json`) and compressed with `gzip -9 -n`. Nothing is
synthetic or edited.

- `playbyplayv3`, `boxscoretraditionalv3`: the plays and the box score.
- `boxscoretraditionalv3_period`: one box score per period, `{"1": ..., "2": ...}`, asked for with the
  window around that period's start, so it lists the players on the floor then.
- `gamerotation`: only where the store has a file. Three of the games have none.

Without a usable rotation the engine follows substitutions from the five on the floor at each period's
start. It takes those five from the period box score, unless the period's own plays contradict it, and
from the plays when there is no box score to use. "Off the floor" counts plays made by a listed player
whom the lineup leaves out.

| Game | Rows | Rotation | What it shows (measured) |
|---|---|---|---|
| 1021100102 | 384 | none | Third period, away: 83 rows change with the period box score; plays off the floor go from 3 to 0 |
| 1020700066 | 408 | none | A period box score the plays contradict: not used. Used anyway, 48 plays are off the floor |
| 1020700067 | 410 | none | The plays alone start 100722 for the home team; the listed starter is 201095 |
| 1021300187 | 379 | unusable | The plays call Chelsea Hopkins 1962936717, the box score 203563 |
| 1020800187 | 392 | unusable | One play calls Val Berezhynska 1962936173, the box score 201491 |
| 1042400122 | 382 | usable | The oracle: of 764 team rows, 683 match the rotation from the plays alone, 761 with the period box scores |
