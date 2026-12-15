<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Box-score parity oracles](#box-score-parity-oracles)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Box-score parity oracles

Committed reference tables the parity checks grade against. Re-extracting an
oracle can move the measured rates by itself, so record every extraction here
and refresh the floors in the same commit.

| file | check | source | extracted | rows | seasons |
|---|---|---|---|---|---|
| `cfb_pbp_espn_team_box.parquet` | `boxscore_parity` | ESPN team box (`espn_cfb_team_box`, local cfb-data `cfb/team_box`) | 2026-12-14 | 38,599 team-games | 2004-2026 |
| `nfl_espn_adv_team_nflverse_team_stats.parquet` | `boxscore_parity_nfl` | nflverse `stats_team` release, `stats_team_week_{season}.parquet` | 2026-12-14 | 12,998 team-games | 2002-2025 |

Extract with:

```bash
python -m tools.validation.checks.boxscore_parity --extract-oracle cfb_pbp
python -m tools.validation.checks.boxscore_parity_nfl --extract-oracle 2002 2025
```

nflverse rebuilds `stats_team` from time to time. A season extracted after the
last one listed here is not graded against nflverse until the oracle is
refreshed (ESPN still grades it).
