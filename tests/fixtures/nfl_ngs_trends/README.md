<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NFL.com team trends fixtures](#nflcom-team-trends-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NFL.com team trends fixtures

Captured 2026-12-25 from `https://api.nfl.com/ngs-trends`, the JSON behind the team trends pages of NFL.com.
Each file is the answer one `nfl_ngs_trends_*` wrapper gets for the arguments below, with the request stamped under
`_request`. Lists are cut to a few members, and a file keeps only the parts of the answer its parser reads, so totals
over a cut list can fall short of the source's own. The coaches' biographies and the names of the staff who wrote the
insights are left out. No other value is changed.

| File | Route | Arguments |
|---|---|---|
| `league_tendencies.json` | `/ngs-trends/trends/league/averages/history` | `season=2025` |
| `league_changes.json` | `/ngs-trends/trends/league/averages/history` | `season=2025` |
| `metric_teams.json` | `/ngs-trends/trends/team/scatter/season` | `metric="motion", season=2025` |
| `team_metric_history.json` | `/ngs-trends/trends/team/scatter/history` | `metric="motion", team_id="0610"` |
| `weekly_epa.json` | `/ngs-trends/trends/teams/performance/week` | `season=2025` |
| `playoff_odds.json` | `/ngs-trends/trends/playoff/season` | `season=2025` |
| `team_season.json` | `/ngs-trends/trends/team/summary/season` | `team_id="0610", season=2025` |
| `team_tendencies.json` | `/ngs-trends/trends/team/summary/season` | `team_id="0610", season=2025` |
| `similar_teams.json` | `/ngs-trends/trends/team/summary/season` | `team_id="0610", season=2025` |
| `team_games.json` | `/ngs-trends/trends/team/summary/week` | `team_id="0610", season=2025` |
| `team_timeline.json` | `/ngs-trends/trends/team/timeline/history` | `team_id="0610"` |
| `coaches.json` | `/ngs-trends/trends/coaches` | `team_id="1400"` |
| `insights.json` | `/ngs-trends/trends/insights` | `season=2023` |
