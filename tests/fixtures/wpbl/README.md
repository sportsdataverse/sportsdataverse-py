<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Women's Pro Baseball League fixtures](#womens-pro-baseball-league-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Women's Pro Baseball League fixtures

Captured 2026-12-24 from `https://stats.womensprobaseballleague.com/v1`: the JSON behind the league's own stats pages.
Each file is the answer one `wpbl_*` wrapper gets for the arguments below, with the request stamped under `_request`.
The six box score files are one game, Los Angeles 10 at New York 8 on 2026-08-01, and each keeps only the part its parser
reads, with every row. The schedule keeps four games (seven, eight and six innings, and one that was not played), the
leaderboard and the roster their first few rows. Nothing else is changed. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `seasons.json` | `/seasons` | `(none)` |
| `schedule.json` | `/games` | `season_id="c9sgab9f9yx00z75", limit="200"` |
| `standings.json` | `/seasons/{season_id}/standings` | `season_id="c9sgab9f9yx00z75"` |
| `leaders.json` | `/seasons/{season_id}/leaders` | `season_id="c9sgab9f9yx00z75", stat="era", limit="25"` |
| `teams.json` | `/teams` | `season_id="c9sgab9f9yx00z75"` |
| `roster.json` | `/teams/{team_id}/players` | `team_id="9f08or2mffx81409"` |
| `player.json` | `/players/{player_id}` | `player_id="ow19tkcctx9fd643"` |
| `player_stats.json` | `/players/{player_id}/stats` | `player_id="ow19tkcctx9fd643", season_id="c9sgab9f9yx00z75"` |
| `team_stats.json` | `/teams/{team_id}/stats` | `team_id="9f08or2mffx81409", season_id="c9sgab9f9yx00z75"` |
| `line_score.json` | `/games/{game_id}/boxscore` | `game_id="8alsgvzc90ypwphl"` |
| `batting.json` | `/games/{game_id}/boxscore` | `game_id="8alsgvzc90ypwphl"` |
| `pitching.json` | `/games/{game_id}/boxscore` | `game_id="8alsgvzc90ypwphl"` |
| `fielding.json` | `/games/{game_id}/boxscore` | `game_id="8alsgvzc90ypwphl"` |
| `play_by_play.json` | `/games/{game_id}/boxscore` | `game_id="8alsgvzc90ypwphl"` |
| `pitches.json` | `/games/{game_id}/boxscore` | `game_id="8alsgvzc90ypwphl"` |
