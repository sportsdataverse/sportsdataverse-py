<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [ESPN Fantasy fixtures](#espn-fantasy-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# ESPN Fantasy fixtures

Byte copies of the maintainers' captures of ESPN's fantasy read API, taken **2026-11-26** (**2026-11-30** for the ffl league files and `ffl/league_directory.json`) with no
cookies (public data only). `manifest.json` records each file's full URL, its `X-Fantasy-Filter`
header, the status and the size of the full body.

- `games.json`: `https://lm-api-reads.fantasy.espn.com/apis/v3/games`
- `<game>/` for `ffl`, `fba`, `flb`, `fhl`, `wfba`:
  - `seasons.json`: `/games/<game>/seasons`
  - `pro_team_schedules.json`: `/games/<game>/seasons/<season>?view=proTeamSchedules_wl`
  - `players.json`: `/games/<game>/seasons/<season>/players?view=players_wl` with filter `{"filterActive":{"value":true}}`
  - `league_directory.json`: `/games/<game>/seasons/<season>/leaguedirectory/DRAFT_LOBBY`
  - `default_settings.json`: `/games/<game>/seasons/<season>/segments/0/leaguedefaults/<id>?view=mSettings`
  - `player_news.json`: `https://site.api.espn.com/apis/fantasy/v3/games/<game>/news/players?playerId=<id>`
- `fba/league_<view>.json`: public league `1535462463` (2027 season), from ESPN's own public-league directory:
  `/games/fba/seasons/2027/segments/0/leagues/1535462463?view=<view>` for `mTeam`, `mRoster`,
  `mMatchupScore`, `mBoxscore` (+ `scoringPeriodId=37`), `mSettings`, `mDraftDetail`, `mTransactions2`
  (+ `scoringPeriodId=37`) and `kona_player_info` (filter: the 25 most-owned players).
- `ffl/league_<view>.json` and `ffl/league_directory.json`: captured **2026-11-30**. Public lobby league
  `557722070` (2026 season) was taken from ESPN's own `DRAFT_LOBBY` directory while its draft was running
  (the committed directory is cut to 3 rows and need not list it), and it was read once `view=mStatus` showed `draftDetail.drafted`. The views are the same as fba's, with
  `scoringPeriodId=11`. That period is before the league's first scoring period (13), so `mBoxscore`'s
  matchups carry no rosters and it parses to a typed zero-row frame.
- No fhl, flb or wfba league in the directory had a finished draft when it was read on 2026-11-26, so those
  games have the league-agnostic routes only.

The captures are redacted before they are written:

- member records are dropped;
- member account GUIDs become `{MEMBER-nn}`;
- team names become `Team <id>`, and logos are blanked;
- licensed prose (`story`, `seasonOutlook`, weekly `outlooksByWeek` text, and the text of a player-news item
  at any depth: headlines, captions, alt text, author bios, video titles and tracking ids) becomes a
  placeholder; a news item's link URLs are kept, and its authors' email addresses and social handles get a
  contact placeholder;
- sportsbook promotion blocks are dropped.

Every array is then cut to its first 3 elements, with played matchups first.
