<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [cfb_package_schedule fixtures](#cfb_package_schedule-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# cfb_package_schedule fixtures

Real release rows for `tests/cfb/test_cfb_predict_package_schedule.py`, which serves them through the package
loaders (`load_cfb_schedule`, `load_cfb_ratings`) with only the HTTP read replaced.

- `schedule_2024_slice.parquet`: 55 games cut from the `cfb_schedules` release asset `cfb_schedules_2024.parquet`
  (asset updated 2026-10-28, downloaded 2026-12-15 with `gh release download`). The cut is the 49 week-10
  regular-season games with an FBS participant plus the first 6 neutral-site postseason games by `game_id`. All 43
  columns are kept, so `home_id` / `away_id` are Int64 as released. Two games lack a rated team: one FBS-vs-FCS
  game (401628410) and one FCS-vs-FCS neutral-site postseason game (401677076).
- `ratings_2024.parquet`: the whole `cfb_ratings` release asset `cfb_ratings_2024.parquet` (134 teams; asset updated
  2026-12-14, downloaded 2026-12-15), unchanged: `team_id` is text as released. The whole season is kept because
  `cfb_predict_games` takes the league pace and the rating-scale check from the full frame.
