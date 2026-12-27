---
title: ESPN cross-league architecture
sidebar_label: ESPN cross-league architecture
sidebar_position: 1
description: "How sportsdataverse-py generates one ESPN wrapper per endpoint for 52 leagues, how the names are chosen and what each wrapper returns."
---

# ESPN cross-league architecture

`sportsdataverse-py` wraps **148 short names across 52 leagues** of ESPN endpoints
(NBA, MBB, WNBA, WBB, CFB, NFL, MLB, NHL, plus college hockey, baseball and softball,
spring football, soccer, cricket and international basketball — *NHL also has its own modern
api-web.nhle.com path; see the [NHL section](../nhl/index.md)*) from a
single set of endpoint specs parameterized by the `{sport}`/`{league}`
slugs. This page explains why that's possible and how the wrappers are
generated. For the bigger picture — naming conventions, the R sister
packages, and how this fits the wider ecosystem — see
[Ecosystem & philosophy](../ecosystem.md).

## The observation that powers everything

Every ESPN API path follows the same template across sports — only the
`{sport}` and `{league}` slugs change:

```
https://site.api.espn.com/apis/site/v2/sports/{sport}/{league}/scoreboard
https://sports.core.api.espn.com/v2/sports/{sport}/leagues/{league}/seasons/{year}
https://site.web.api.espn.com/apis/common/v3/sports/{sport}/{league}/athletes/{athleteId}/overview
```

| API surface | Base | Wrappers per league |
|---|---|---|
| Site v2 | `site.api.espn.com/apis/site/v2/...` | 22 |
| Site v2 alt | `site.api.espn.com/apis/v2/...` | 1 (standings) |
| Web v3 | `site.web.api.espn.com/apis/common/v3/...` | 6 (athlete deep dives + leaders) |
| Core v2 | `sports.core.api.espn.com/v2/...` | 84 |
| FITT v3 | `site.web.api.espn.com/apis/fitt/v3/...` | 1 (`fpi`) |
| **Total universal** | | **114** wrappers per league |
| NCAA-only extras | (6 wrappers — rankings + recruiting) | enabled for `mbb`, `wbb`, `cfb`, `mch`, `wch`, `college_baseball`, `college_softball` |
| Football-only extras | (2 wrappers — QBR) | enabled for `nfl`, `cfb` |
| MLB-only extras | (1 wrapper — `athlete_hotzones`) | enabled for `mlb` |
| Golf-only extras | (1 wrapper — `leaderboard`) | enabled for `golf` |
| Individual-sport extras | (3 wrappers — `event_competitions`, `season_athlete`, `season_athlete_eventlog`) | enabled for `tennis`, `racing`, `mma` |
| Tennis-only extras | (6 wrappers — `tourschedule`, tournaments, a week's ranking, a player's season statistics) | enabled for `tennis` |
| Racing-only extras | (8 wrappers — circuits, manufacturers, season standings, race statistics, a driver's status) | enabled for `racing` |
| MMA-only extras | (2 wrappers — `athlete_fights`, `athlete_record`) | enabled for `mma` |
| CDN extras | (up to 5 — `cdn_*`) | per-endpoint `include_prefixes` allowlist in `espn_cdn.yaml` |

A few leagues drop an endpoint ESPN does not serve for them (`exclude_leagues`), so a
league's count can sit one below the sum. A league can also carry its own `endpoints:`
allowlist in `leagues.yaml`, which keeps only the listed shorts: lacrosse, whose ESPN
surface has no athletes, rosters or play-by-play, emits the 35 a live probe saw return data; golf,
whose stroke-play events are a field of players with no teams, emits 46 (15 of them team shorts that
only the TGL and WTGL team match-play leagues answer); tennis, whose events are whole tournaments with one
competition per match and no teams, standings or summary, emits 34. The newest eight work the same way: racing 35, MMA 30,
rugby union 38, rugby league 43, Australian football 36, volleyball 46, water polo 22 and field hockey 29.

## The implementation: declarative codegen

Earlier versions registered the wrappers at import time with a runtime
factory (`make_league_module()` + `functools.partial`). That has been
**retired** in favor of declarative code generation: the wrappers are now
plain, concrete functions written to disk, so they are trivially
greppable, IDE-introspectable, and diff-reviewable.

The endpoint catalog lives as YAML under `tools/codegen/endpoints/`. One
spec per ESPN API surface describes each endpoint once — its path, params,
parser, and example — using the `{sport}`/`{league}` template:

```yaml
# tools/codegen/endpoints/espn_site_v2.yaml  (excerpt)
- short: scoreboard
  path: /{sport}/{league}/scoreboard
  parser: parse_scoreboard
  returns_schema: scoreboard
```

`python tools/codegen/generate.py` renders those specs into one concrete
module per league — `sportsdataverse/<league>/<league>_espn_ext.py` —
substituting the slugs and applying the naming conventions (below):

Wrappers default to `return_parsed=True` and hand back a tidy polars DataFrame;
pass `return_parsed=False` for the raw `Dict`, or `return_as_pandas=True` for pandas.

```python
# sportsdataverse/nba/nba_espn_ext.py   — GENERATED, do not edit
def espn_nba_scoreboard(dates=None, ..., *, return_parsed=True,
                        return_as_pandas=False, **kwargs):
    raw = _get("https://site.api.espn.com/.../basketball/nba/scoreboard",
               params={...}, **kwargs)
    if return_parsed:
        return parse_scoreboard(raw, return_as_pandas=return_as_pandas)
    return raw
```

Result: `from sportsdataverse.nba import espn_nba_scoreboard` works, IDE
auto-complete lists every wrapper, and `help()` / `inspect.signature()`
show real signatures. A `--check` drift gate (run in CI and as a
pre-commit hook) fails if the committed modules fall out of sync with the
YAML — and the same generator emits these very reference docs via
`generate.py --docs`. See the
[codegen toolchain notes in `CLAUDE.md`](https://github.com/sportsdataverse/sportsdataverse-py/blob/main/CLAUDE.md)
for the full workflow.

Wrappers whose endpoint has a registered parser additionally take two
optional kwargs (`return_parsed` / `return_as_pandas`), described next.

## The `return_parsed` shim

Every wrapper with a registered parser defaults to returning a polars
DataFrame. Pass `return_parsed=False` to recover the raw
`Dict`, or `return_as_pandas=True` to get a pandas DataFrame:

```python
from sportsdataverse.nba import espn_nba_teams_site, espn_nba_scoreboard

# Default: polars DataFrame
df   = espn_nba_teams_site()                # → polars DataFrame
print(df.select(["team_id", "team_abbreviation", "team_display_name"]).head())

# Opt-out: raw Dict
raw  = espn_nba_teams_site(return_parsed=False)   # → Dict
print(raw["sports"][0]["leagues"][0]["teams"][0]["team"]["displayName"])

# pandas DataFrame
pdf  = espn_nba_teams_site(return_as_pandas=True)
```

The two parsing kwargs (`return_parsed` / `return_as_pandas`) are additive.
Callers from 0.0.50 and earlier that relied on the raw-Dict default should
add `return_parsed=False` to preserve their existing behavior.

### Parsing a raw payload yourself

Every ESPN short name is registered in `ENDPOINT_PARSERS`, so every generated
wrapper takes `return_parsed`. Pass `return_parsed=False` to get the raw `Dict`,
then hand it to any parser yourself:

```python
from sportsdataverse._common_espn_parsers import parse_items
from sportsdataverse.nba import espn_nba_venues

raw = espn_nba_venues(limit=10, return_parsed=False)
df  = parse_items(raw)                       # works on any {items: [...]} payload
```

### Lists that hold only links

Core v2 answers many lists (venues, coaches, players, seasons, positions, teams, awards and more) with one link per
item and nothing else, so the frame has a `$ref` column and no names. Those wrappers take `follow_links=True`, which
fetches what each link points to and returns its fields as columns beside the link:

```python
from sportsdataverse.nba import espn_nba_season_coaches, espn_nba_venues

venues  = espn_nba_venues(follow_links=True)                      # id, full_name, address_city, indoor, ...
coaches = espn_nba_season_coaches(season=2025, follow_links=True)  # id, first_name, last_name, team_id, ...
```

- It makes one more request per row, ten at a time: the NBA's 648 venues take about 3 seconds. It is off by default.
- A link inside a detail gets the id it names: a coach's `team` link gives `team_id`.
- A link that cannot be read leaves its row with the link alone and warns. When none can be read, it raises
  `AssetFetchError`.
- A paged list is followed one page at a time: pass `limit=` and `page=` as before.
- A player's `team_id` is ESPN's latest team for that player, which may not be the team of the season asked for.

## Function-name discoverability

Each wrapper is a concrete, generated function, so IDE auto-complete,
`help()`, and `inspect.signature()` behave like any hand-written function:

```python
>>> from sportsdataverse.nba import espn_nba_player_overview
>>> espn_nba_player_overview.__name__
'espn_nba_player_overview'
>>> help(espn_nba_player_overview)
# The generated docstring: endpoint URL, args, return type, example.
```

Note the name: ESPN's raw `athletes/{id}/overview` endpoint surfaces as
`espn_nba_player_overview`, not `..._athlete_overview` — see the naming
conventions below.

## Naming conventions

The generator aligns ESPN's raw taxonomy to the cfbfastR/hoopR/wehoop
vocabulary, applied to **every** league:

- **Token renames:** `athlete → player`, `event → game` (with plurals), so
  `athletes/{id}` → `espn_<league>_player_info`, `events` → `..._games`.
- **Combined renames:** an `event_competitor` is a game's team
  (`event_competitor* → game_team*`); `event_competition → game_competition`.
- **Collision resolution:** when a rename would clash, one endpoint keeps
  the bare name and the other is version-qualified — so every league has a
  bare `espn_<league>_player_stats()` (season stats) plus a comprehensive
  `espn_<league>_player_stats_v3()`.

## Per-league function counts

148 ESPN short names, expanded across the 52 leagues. The eight major leagues,
as `generate._espn_league_views` resolves them today:

| League | `espn_*` wrappers |
|---|---:|
| CFB  | 127 |
| MBB  | 124 |
| WBB  | 123 |
| NFL  | 120 |
| MLB  | 119 |
| NBA  | 118 |
| WNBA | 117 |
| NHL  | 115 |

Counts move whenever an endpoint YAML gains or loses a league, so treat the table
as a snapshot and the per-league **Data sources** table on each league page as the
live figure.

## See also

- [Ecosystem & philosophy](../ecosystem.md) — the design philosophy, the
  full naming paradigm, and the R/Python/Node sister packages.
- [The parser layer](../parsers/index.md) — how `ENDPOINT_PARSERS` is
  built, what each parser does, and how to extend the registry.
- [NHL section](../nhl/index.md) — NHL gets its own modern
  `api-web.nhle.com/v1/` surface plus EDGE Statcast, Stats REST, and
  Records modules.
- [MLB section](../mlb/index.md) — MLB pairs the ESPN cross-league
  wrappers with the official MLB Stats API and Baseball Savant
  (Statcast) wrappers.
