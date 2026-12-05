<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Lineup totals: five games the published lineup tables got wrong](#lineup-totals-five-games-the-published-lineup-tables-got-wrong)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Lineup totals: five games the published lineup tables got wrong

Real stats.nba.com payloads for `tests/nba/test_nba_lineup_totals.py`, copied from the
hoopR-nba-stats-raw store (`nba_stats/json/<endpoint>/<season>/<game_id>.json`) on 2026-12-05 and
gzipped (`gzip -9 -n`). Nothing is synthetic or edited. The season folder is the store's end year
(2026 = 2025-26, 2027 = 2026-27).

| Game | Teams (home / away, final) | Endpoints (store commit) | Why it is here |
|---|---|---|---|
| `0022500232` | MIN 112 / DEN 123 | `playbyplayv3` aca13659c7, `gamerotation` 42d735688a, `boxscoretraditionalv3` aca13659c7 | Period-end rows carry a stale running score (actions 511 and 721 read 60-55); points taken as the score's change left DEN 68 short. |
| `0022600101` | GSW 108 / MEM 111 | `playbyplayv3` 606d066323, `gamerotation` 4867dca226, `boxscoretraditionalv3` 606d066323 | A made layup's row reads the final score (action 191, 108-111), so the change in score put GSW 2 short. |
| `0022500595` | DET 121 / IND 78 | `playbyplayv3` aca13659c7, `gamerotation` 42d735688a, `boxscoretraditionalv3` aca13659c7, `boxscoretraditionalv3_period` 5764628a88 | The rotation is short (10 stints) and rejected, so the lineups come from the quarter box scores. Stewart's technical from the bench at the 3rd quarter's first tick (action 427) made him a starter, and his `SUB:` then put him in two slots. |
| `0022500314` | ORL 125 / CHI 120 | as `0022500595` | Rotation rejected (17 home stints). `SUB: Vucevic` is ASCII where the box writes Vučević, so the slot stayed with the player going out, who later came back in a second slot. |
| `0022600138` | MIL 100 / HOU 132 | `playbyplayv3` efb07b19a6, `gamerotation` 4867dca226, `boxscoretraditionalv3` efb07b19a6, `boxscoretraditionalv3_period` efb07b19a6 | Rotation rejected (28 stints). The same ASCII / accented-name miss (Marković). |

`boxscoretraditionalv3_period` is the store's per-period map (`{"1": payload, ...}`); only the
three games whose rotation is rejected need it. The box scores are the oracle: each team's final
points, and 48 minutes a side (none of the five went to overtime).
