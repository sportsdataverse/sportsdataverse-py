<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NRL fixtures](#nrl-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NRL fixtures

Captured 2026-12-22 from `https://www.nrl.com`, the JSON nrl.com's own pages read. Each file is the answer one
`nrl_*` wrapper gets for the arguments below, with the request stamped under `_request`. Long lists are cut to a few
members and nothing else is changed, so totals over a cut list can fall short of the feed's own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `schedule.json` | `/draw/data` | `round=1, season=2026` |
| `ladder.json` | `/ladder/data` | `season=2026` |
| `match_lineups.json` | `/draw/{match_path}/data` | `match_path="nrl-premiership/2026/round-1/knights-v-cowboys"` |
| `match_timeline.json` | `/draw/{match_path}/data` | `match_path="nrl-premiership/2026/round-1/knights-v-cowboys"` |
| `match_team_stats.json` | `/draw/{match_path}/data` | `match_path="nrl-premiership/2026/round-1/knights-v-cowboys"` |
| `match_player_stats.json` | `/draw/{match_path}/data` | `match_path="nrl-premiership/2026/round-1/knights-v-cowboys"` |
| `season_leaders.json` | `/stats/data` | `season=2026` |
| `players.json` | `/players/data` | `team_id=500003` |
