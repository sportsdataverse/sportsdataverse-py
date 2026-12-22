<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NASCAR fixtures](#nascar-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NASCAR fixtures

Captured 2026-12-22 from `https://cf.nascar.com`, the files nascar.com and its leaderboard read. NASCAR's terms bar
bulk collection, so these stay small excerpts. Each file is the answer one `nascar_*` wrapper gets for the arguments
below, with the request stamped under `_request`. Long lists are cut to a few members and nothing else is changed,
so totals over a cut list can fall short of the feed's own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `race_list.json` | `/cacher/{season}/race_list_basic.json` | `season=2026` |
| `schedule.json` | `/cacher/{season}/{series_id}/schedule-combined-feed.json` | `season=2026, series_id=1` |
| `race_results.json` | `/cacher/{season}/{series_id}/{race_id}/weekend-feed.json` | `race_id=5596, season=2026, series_id=1` |
| `stage_results.json` | `/cacher/{season}/{series_id}/{race_id}/weekend-feed.json` | `race_id=5596, season=2026, series_id=1` |
| `cautions.json` | `/cacher/{season}/{series_id}/{race_id}/weekend-feed.json` | `race_id=5596, season=2026, series_id=1` |
| `weekend_runs.json` | `/cacher/{season}/{series_id}/{race_id}/weekend-feed.json` | `race_id=5596, season=2026, series_id=1` |
| `lap_times.json` | `/cacher/{season}/{series_id}/{race_id}/lap-times.json` | `race_id=5596, season=2026, series_id=1` |
| `lap_notes.json` | `/cacher/{season}/{series_id}/{race_id}/lap-notes.json` | `race_id=5596, season=2026, series_id=1` |
| `pit_stops.json` | `/cacher/live/series_{series_id}/{race_id}/live-pit-data.json` | `race_id=5596, series_id=1` |
| `live_feed.json` | `/cacher/live/series_{series_id}/{race_id}/live-feed.json` | `race_id=5596, series_id=1` |
| `lap_averages.json` | `/cacher/live/series_{series_id}/{race_id}/lap-averages.json` | `race_id=5596, series_id=1` |
| `loop_stats.json` | `/loopstats/prod/{season}/{series_id}/{race_id}.json` | `race_id=5596, season=2026, series_id=1` |
| `driver_points.json` | `/cacher/{season}/{series_id}/final/{series_id}-drivers-points.json` | `season=2026, series_id=1` |
| `owner_points.json` | `/cacher/{season}/{series_id}/final/{series_id}-owners-points.json` | `season=2026, series_id=1` |
| `manufacturer_points.json` | `/cacher/{season}/{series_id}/final/{series_id}-manufacturer-points.json` | `season=2026, series_id=1` |
| `drivers.json` | `/cacher/drivers.json` | none |
| `tracks.json` | `/cacher/tracks.json` | none |
