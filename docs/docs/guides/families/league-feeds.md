---
title: Tennis, motorsport, fighting and more
sidebar_label: League and tour feeds
sidebar_position: 5
description: "The leagues' and tours' own feeds in sportsdataverse-py: tennis, NASCAR, UFC, rugby, AFL, cricket, golf, lacrosse, volleyball, softball, swimming, sumo, ultimate, fantasy leagues and more, with their limits, credits and seasons."
---

# Tennis, motorsport, fighting and more

ESPN covers tennis, racing, MMA, rugby, Australian football, cricket, golf and lacrosse, and
those wrappers work as they do in any other league. For most of these sports the package also
reads the league's or tour's **own feed**, which goes deeper: lap times and pit stops, strikes
by round, every ball of a cricket match.

This page is the map. It lists each feed, the rules it comes with and the traps that cost
the most time.

## Pick a source

| Sport | Import from | ESPN wrappers | The league's own feed | Tutorial |
|---|---|---|---|---|
| Tennis | `sportsdataverse.tennis` | `espn_tennis_*` (ATP, WTA) | `wta_*`: rankings, draws, match statistics | [Tennis](../../tutorials/33_tennis_intro.md) |
| Motorsport | `sportsdataverse.racing` | `espn_racing_*` (F1, IndyCar, NASCAR) | `nascar_*`, `indycar_*`, `motogp_*`: laps, pit stops, sessions | [Motorsport](../../tutorials/34_motorsport_intro.md) |
| MMA | `sportsdataverse.mma` | `espn_mma_*` (UFC, PFL and more) | `ufc_*`: statistics by round, scorecards | [MMA and boxing](../../tutorials/35_mma_boxing_intro.md) |
| Boxing | `sportsdataverse.boxing` | none | `boxerbook_*`, `open_boxing_*`: schedules, results, title reigns | [MMA and boxing](../../tutorials/35_mma_boxing_intro.md) |
| Rugby union | `sportsdataverse.rugby` | `espn_rugby_*` | `world_rugby_*`: rankings, matches, lineups, timelines | [Rugby and the AFL](../../tutorials/36_rugby_afl_intro.md) |
| Rugby league | `sportsdataverse.rugby_league` | `espn_rugby_league_*` | `nrl_*`: draw, ladder, player and team statistics | [Rugby and the AFL](../../tutorials/36_rugby_afl_intro.md) |
| Australian football | `sportsdataverse.australian_football` | `espn_australian_football_*` | `afl_*` (the league), `squiggle_*` (tips and ladders) | [Rugby and the AFL](../../tutorials/36_rugby_afl_intro.md) |
| Cricket | `sportsdataverse.cricket` | `espn_cricket_*` | `cricsheet_*`: open ball-by-ball files | [Cricket ball by ball](../../tutorials/37_cricket_intro.md) |
| Golf | `sportsdataverse.golf` | `espn_golf_*` | `pgatour_*`, `lpga_*` (and Epson), `let_*`, `dpworld_*`, `wagr_*` | [Golf](../../tutorials/23_golf_intro.md), [more tours](../../tutorials/38_golf_tours_intro.md) |
| Lacrosse | `sportsdataverse.lacrosse` | `espn_lacrosse_*` | `pll_*`, `nll_*`: standings, box scores, goals | [Lacrosse](../../tutorials/24_lacrosse_intro.md) |
| Volleyball | `sportsdataverse.volleyball` | `espn_volleyball_*` | `fivb_*`: national teams and beach volleyball; `lovb_*` and `mlv_*`: the two US professional leagues, League One Volleyball and Major League Volleyball | [Volleyball, netball and NCAA](../../tutorials/39_volleyball_netball_ncaa_intro.md) |
| Netball | `sportsdataverse.providers.champion_data` | none | `champion_data_*`: fixtures, player statistics, score flow | [Volleyball, netball and NCAA](../../tutorials/39_volleyball_netball_ncaa_intro.md) |
| NCAA sports | `sportsdataverse.providers.ncaa_gql` | see each sport | `ncaa_gql_*`: the scoreboards on ncaa.com | [Volleyball, netball and NCAA](../../tutorials/39_volleyball_netball_ncaa_intro.md) |
| Women's baseball | `sportsdataverse.baseball.wpbl` | none | `wpbl_*`: schedule, box scores, every play and pitch | none yet |
| Professional softball | `sportsdataverse.baseball.ausl` | none | `ausl_*`: the Athletes Unlimited Softball League's schedule, standings and statistics | none yet |
| Swimming, diving, water polo and more | `sportsdataverse.aquatics` | `espn_water_polo_*` (college) | `world_aquatics_*`: results, splits, dives, records, rankings, athletes | none yet |
| 3-on-3 basketball | `sportsdataverse.basketball.unrivaled` | none | `unrivaled_*`: schedule, box scores, plays | [Unrivaled](../../tutorials/40_unrivaled_intro.md) |
| Formula 1 | `sportsdataverse.f1` | see motorsport | `openf1_*`: laps, stints, pit stops, positions, telemetry, weather | none yet |
| Sumo | `sportsdataverse.sumo` | none | `sumo_*`: tournaments, banzuke, bouts, wrestlers | none yet |
| Ultimate | `sportsdataverse.ultimate` | none | `ufa_*`: games, every throw, player statistics | none yet |
| Fantasy leagues | `sportsdataverse.providers.myfantasyleague`, `.fleaflicker` | see [ESPN Fantasy](../../espn_fantasy/index.md) | `mfl_*`, `fleaflicker_*`: public leagues' rosters, scores, trades, drafts | none yet |

None of them needs a key. The [Data sources table](../../intro.md#supported-leagues-and-data-sources)
counts the functions in each.

## One example

ESPN has the result of the 2026 Cup Series finale. NASCAR's own feed has every pit stop in it.

```python
import polars as pl
from sportsdataverse.racing import nascar_pit_stops, nascar_schedule

cup = nascar_schedule(season=2026).filter(pl.col("series_id") == 1)
race = cup.filter(pl.col("race_name").str.contains("Championship")).row(0, named=True)
stops = nascar_pit_stops(race_id=race["race_id"])
print(race["race_name"], race["winner_name"], stops.height)
```

## Ask for what you need, when you need it

These feeds serve the leagues' own websites. Most are undocumented, and some leagues' terms
bar bulk collection or robots (NASCAR, World Rugby, Unrivaled, League One Volleyball, Major League Volleyball, the
Athletes Unlimited Softball League and World Aquatics, for example). So the package calls a feed only
when you run a function, and publishes no release files from them, which means there is no
`load_*` function for these sources.

- Ask for one event or one season table, and keep the answer. A handful of small season tables, as
  the tutorial recipes use, is fine. Downloading every event isn't.
- Boxerbook allows 60 requests a minute and 50 a day from one address, then answers 429.
- Squiggle is run by one person, who asks callers to identify themselves and not to fetch the same
  thing twice. Pass `headers={"User-Agent": "your app, your contact"}`.
- MyFantasyLeague asks for a second between requests and for no retry after a 429, and bars collecting leagues in
  bulk. The functions keep to both. Read your own league, or one you were given the id of.
- Read the league's terms before you republish its data.
- An undocumented route can change without notice. `AssetFetchError` means the request failed.
  A `SchemaDriftWarning` means the answer came back in a new shape.

**Cricsheet is the exception.** It publishes its files as open data under the
[Open Data Commons Attribution License](https://opendatacommons.org/licenses/by/1-0/), so you may
download whole sets and share what you build. Name Cricsheet as the source.

## Credit lines

| Source | What to show wherever the data appears |
|---|---|
| Boxerbook | "Data from Boxerbook", with a link to [boxerbook.com](https://boxerbook.com) |
| World Amateur Golf Ranking | A credit to WAGR. Its terms also bar changing the ranking or building another ranking from it |
| Cricsheet | Cricsheet's name, under its open license |
| Sumo-API | "Sumo data provided by Sumo-API", with a link to [sumo-api.com](https://www.sumo-api.com) |
| OpenF1 | OpenF1's name with a link to [openf1.org](https://openf1.org), under CC BY-NC-SA 4.0: no commercial use, and what you build from it keeps the license |

Open Boxing's data is under the MIT license.

## Seasons

A season is a calendar year in most of these sports. The exceptions:

| Functions | What `season` means |
|---|---|
| `nll_*` | The year the season **ends** in: `2027` is 2026-27 |
| `ncaa_gql_scoreboard`, `ncaa_gql_schedule_dates` | The year the school year **starts** in: spring 2027 sports are `2026`. `ncaa_gql_championship` takes `year` instead, the year the title is played for |
| `lovb_*` | The year the season **ends** in: `2027` is 2026-27. Data starts in 2025 |
| `mlv_*` | Two ids from `mlv_seasons()`: `mlv_standings()` takes `schedule_id`, everything else `season_id` |
| `dpworld_*` | No argument: you get the current season, which is named for the year it **ends** in |
| `unrivaled_*` | The year it is played in: `2026` is January to March 2026 |
| `wpbl_*` | An id, one for the regular season and one for the playoffs: `wpbl_seasons()`. `wpbl_schedule()` and `wpbl_teams()` cover every season without one |
| `mfl_*`, `fleaflicker_*` | The year the season **starts** in: `2026` is 2026-27 for the NFL, NBA and NHL |
| `sumo_*` | No season: a tournament is its year and month, `"202611"` |
| `openf1_*` | The calendar year, then `session_key` from `openf1_sessions()`. Data starts in 2023 |
| `motogp_*`, `afl_*`, `champion_data_*` | An id, not a year. Look it up with `motogp_seasons()`, `afl_seasons()` or `champion_data_competitions()` |

## Traps

- **Date ranges.** ESPN refuses a range of days for rugby, rugby league, Australian football, volleyball,
  water polo and field hockey (`ValueError`, HTTP 400). Ask for a day (`"20260214"`), a month (`"202602"`) or
  a year (`"2026"`). A year of women's college volleyball is more than ESPN returns at once, so ask by day.
  Golf and cricket take a day or a year. A tennis range returns only the tournaments that start or end inside it.
- **Text ids.** A tennis `event_id` such as `"970-2026"` is text; `tournament_id` is the number.
  MotoGP and World Rugby ids are long text ids. A MotoGP class gets a new id every season.
- **One event, many rows.** On ESPN, a tennis event is a whole tournament and each row is a match. An
  MMA event is a card and each row is a bout. A Formula 1 event is a weekend with one session for
  each practice, qualifying and race.
- **World Aquatics rankings.** They fail often, for a few minutes at a time, and that is an `AssetFetchError`. Try
  again later. The other World Aquatics functions don't have this problem. Birth dates are left out of every answer,
  because many of the athletes are minors.
- **Points in Major League Volleyball.** The site's own `points` are only those won on serve. `mlv_*` returns them as
  `break_points`, and `points` is every point.
- **AUSL players have no ids.** The site prints a last name and an initial, so check the club before you match names.
- **NLL history.** Goals, penalties and player statistics start with the season ending in 2023.
- **DP World Tour.** The site closes its data routes to programs, so there are schedules, rankings
  and players here but no leaderboards. Use `espn_golf_leaderboard(league="eur", ...)` for those.
