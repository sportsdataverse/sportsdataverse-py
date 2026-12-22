<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [MBB adjustment-ledger fixture (season 2025)](#mbb-adjustment-ledger-fixture-season-2025)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# MBB adjustment-ledger fixture (season 2025)

`game_eff_mbb_2025.parquet`: the real 2024-25 men's season as
`sportsdataverse.mbb.mbb_team_ratings.raw_game_efficiency(schedule, team_box)` returns it,
12,570 (game, team) rows, 6,285 games, 700 teams (Division I and their non-Division I
opponents). Built 2026-12-15 at sportsdataverse-py `6ae0045e` from the published
`load_mbb_schedule(2025)` and `load_mbb_team_boxscore(2025)` release assets:

```python
from sportsdataverse.mbb.mbb_team_ratings import _league_loaders, _normalize_schedule, raw_game_efficiency
load_schedule, load_team_box = _league_loaders("mens")
eff = raw_game_efficiency(_normalize_schedule(load_schedule([2025])), load_team_box([2025]))
eff.write_parquet("game_eff_mbb_2025.parquet", compression="zstd", compression_level=19)
```

Since 2026-12-22 `_league_loaders` also rates the 6 finished games whose team box ESPN lacks (12,582 rows);
to rebuild these exact rows, pass `load_mbb_team_boxscore([2025])` instead of `load_team_box([2025])`.

Ids are `Utf8`. Used by `tests/mbb/test_mbb_adjustment_ledger.py` for the spec's
pre-registered B1 gates (exact sum, leave-one-game-out against independent reruns).
