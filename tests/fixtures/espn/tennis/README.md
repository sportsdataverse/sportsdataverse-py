# ESPN Tennis Fixtures

Captured 2026-12-22 for the offline `parse_tennis_*` tests, one subdirectory per ESPN league slug (`atp`, `wta`),
stored as compact JSON. `{t}` below is the slug. Core v2 paths start with
`https://sports.core.api.espn.com/v2/sports/tennis/leagues/{t}`, Site v2 paths with
`https://site.api.espn.com/apis/site/v2/sports/tennis/{t}`.

The ATP bodies are tournament 189-2026 (US Open), match 182677 (men's singles final: Zverev 2375 v Shelton 9250) and
182906 (men's doubles final). The WTA bodies are tournament 998-2026 (Montreux), match 183606 (singles final:
Ferro 2387 v Noha Akugue 7849) and 183613 (doubles final).

| File | Path | Trimmed |
|---|---|---|
| `site-v2/scoreboard.json` | `/scoreboard` (atp: `?dates=20260913`) | atp: 13 US Open matches, by draw and final status, the men's singles and doubles finals included. wta: 4 matches of 504-2026 (Limoges) |
| `atp/site-v2/scoreboard_upcoming.json` | `/scoreboard?dates=20261220-20270115` | two undecided matches (`TBD`, negative ids) and one finished |
| `site-v2/rankings.json` | `/rankings` | top 5 of 150 |
| `site-v2/tourschedule.json` | `/tourschedule?season=2026` | 3 tournaments |
| `atp/site-v2/news.json` | `/news` | 2 articles |
| `core-v2/event.json` | `/events/{event}` | 2 matches |
| `core-v2/event_competitions.json` | `/events/{event}/competitions?limit=1000` | atp: 3 men's singles, 1 men's doubles, 1 mixed. wta: 3 women's singles, 1 women's doubles. `count` is ESPN's |
| `atp/core-v2/event_competition_bye.json` | `/events/970-2027/competitions/187769` | `links` |
| `core-v2/event_competition.json`, `event_competitors`, `event_competitor`, `event_competitor_linescores`, `event_status`, `event_broadcasts` (atp only) | `/events/{event}/competitions/{match}[/...]` | no |
| `core-v2/event_doubles_roster.json` | `/events/{event}/competitions/{doubles match}/competitors/{pair}/roster` | no |
| `core-v2/athlete_core.json`, `athlete_career_stats` | `/athletes/{player}`, `/athletes/{player}/statistics` | no |
| `core-v2/athlete_eventlog.json` | `/athletes/{player}/eventlog` | 4 matches; `count` and `pageCount` are ESPN's |
| `core-v2/season_athlete.json`, `season_athlete_statistics` | `/seasons/2026/athletes/{player}`, `/seasons/2026/types/2/athletes/{player}/statistics` | no |
| `core-v2/season_week_rankings.json`, `season_week_ranking` | `/seasons/2026/types/2/weeks/51/rankings[/{1 or 2}]` | top 5 |
| `core-v2/tournament.json`, `tournament_seasons`, `tournament_season` | `/tournaments/{id}`, `/seasons`, `/seasons/2026` | `tournament_season`: 2 matchups per group |

Things the captures pin down:

- An event is a whole tournament with a text id (`<tournament>-<season>`); a competition is one match.
- A doubles pair is one competitor with the joined ids of its players (`1627-2695`), names in the same order. Checked
  on all 668 pairs of the untrimmed scoreboards, by the ids in the players' links.
- A tournament both tours play answers all five draws under either slug on the scoreboard and `tournament_season`; the
  Core v2 competitions answer the asked tour's draws and mixed doubles.
- A bye is `Bye` with id 0, and `defendingChampions` names its draw as text only (no `slug`).
- A walkover has no `linescores`; a retirement keeps the unfinished set, won by neither side.
- An undecided side is `TBD` with a negative id.
