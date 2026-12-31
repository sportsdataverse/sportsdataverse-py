---
title: International basketball
sidebar_label: International basketball
sidebar_position: 3
description: "The international basketball homes under sportsdataverse.basketball, from EuroLeague and FIBA to the B.LEAGUE and CBA, and the conventions they share."
---

# International basketball

More than thirty international basketball families live under
`sportsdataverse.basketball.<home>`. A home is named for a **provider family**, not
always a league: some providers serve many competitions, and some leagues are served
by a provider that also serves others.

ESPN's own modules sit beside them: `fiba`, `olympics_mbk`, `olympics_wbk` and `nbl`.
Don't mix up `fiba` (ESPN) with `fiba_hub`, or `nbl` (ESPN) with `nbl_au`. ESPN has no
plays for the 2025-26 NBL season; `nbl_au` does.

## The homes

| Home | Provider | Covers | Function prefix |
|---|---|---|---|
| `euroleague` | EuroLeague Competition Engine | EuroLeague and EuroCup | `euroleague_*` |
| `fiba_hub` | FIBA's digital API and game pages | FIBA competitions and national teams | `fiba_gdap_*`, `fiba_gamepage_*`, and per competition (`fiba_eurobasket_*`, `fiba_wc_*`, `fiba_bcl_*`, ...) |
| `genius` | Genius Sports LiveStats | many competitions that publish through LiveStats, 13 of them with functions of their own (below) | `genius_*`, `slb_*`, `wbbl_*`, `esake_*`, ... |
| `atrium` | Sportradar Atrium | many competitions, five of them with functions of their own (below) | `atrium_*`, `lnb_*`, `lnbp_*`, ... |
| `nbl_au` | NBL Australia (Rosetta) | NBL, WNBL (women) and NBL1; pick with `org=` | `nbl_rosetta_*` |
| `feb` | Spanish federation (FEB) | the FEB competitions | `feb_*` |
| `scb` | the German leagues' stats provider | BBL and DBBL (Germany). **Has refused requests since December 2026** | `scb_*` |
| `lba` | Lega Basket | Serie A (Italy) | `lba_*` |
| `acb` | Liga ACB | Liga Endesa (Spain) | `acb_*` |
| `ibba` | Israel Basketball Association | the Israeli leagues | `ibba_*` |
| `wjbl` | W League | the Japanese women's league | `wjbl_*` |
| `vtb` | Infobasket and the league site | VTB United League | `vtb_infobasket_*`, `vtb_league_*` |
| `kbl` | KBL | the Korean Basketball League and its D-League (`division="d_league"`) | `kbl_*` |
| `bleague` | B.LEAGUE | B1, B2 and B3, the Japanese men's leagues | `bleague_*` |
| `kzs` | KZS | the Slovenian leagues | `kzs_*` |
| `lkl` | LKL | the Lithuanian league | `lkl_*` |
| `tbf` | Turkish federation (TBF) | the Turkish leagues. **Does not work now:** the site refuses every request. The functions are deprecated and go away in 0.4.0 | `tbf_*` |
| `cebl` | CEBL Stats Hub | the Canadian Elite Basketball League | `cebl_*` |
| `proa` | 2. Basketball Bundesliga | ProA, the German second division | `proa_*` |
| `aba` | ABA League | ABA League and ABA League 2 (`league="aba2"`) | `aba_*` |
| `easl` | EASL, through an unofficial proxy | the East Asia Super League | `easl_*` |
| `bnxt` | Sportpress | the BNXT League | `sportpress_*` |
| `tpbl` | TPBL | the Taiwan Professional Basketball League | `tpbl_*` |
| `plg` | P. LEAGUE+ site and its Preciser feed | P. LEAGUE+ (Taiwan) | `pleague_*`, `pleague_preciser_*` |
| `cba` | CBA | the Chinese Basketball Association | `cba_*` |
| `dbl` | Sportality | Basketligaen (Denmark) | `sportality_*` |
| `plk` | plk.pl | PLK (Poland) | `plk_*` |
| `kls` | kss-live.com | Košarkaška liga Srbije (Serbia) | `kls_*` |
| `hunbasket` | Hungarian federation (MKOSZ) | NB I/A men and women (`league="whun"`) | `hunbasket_*` |
| `lnp` | Lega Nazionale Pallacanestro | Serie A2 men (Italy) | `lnp_*` |
| `laliganacional` | laliganacional.com.ar | Liga Nacional and Liga Femenina (Argentina), current season only | `laliganacional_*` |
| `cibacopa` | cibacopa.mx | CIBACOPA (Mexico), games from the 2026 season on | `cibacopa_*` |

Leagues with functions of their own in `genius`: `slb_*` and `wbbl_*` (Britain), `esake_*`
(Greece), `bal_*` (Africa), `nznbl_*` (New Zealand), `lnbm_*` (Romania), `lub_*` (Uruguay),
`mpbl_*` (Philippines), `ibl_*` (Indonesia), `sbl_herr_*` and `sbl_dam_*` (Sweden),
`urvalsdeild_*` (Iceland; 2025 and 2027 only) and `lfb_*` (France, women; 2018 and 2019 only). In `atrium`:
`lnb_*` (France, men), `lnbp_*` (Mexico), `nbl1_*` (Australia), `lmb_*` (El Salvador) and
`lpb_*` (Panama).

Two consequences of naming homes for providers: the function prefix is the
provider's (`sportpress_schedule` in `bnxt`, `sportality_pbp` in `dbl`,
`nbl_rosetta_match_pbp` in `nbl_au`), and one home can reach several competitions
through a league or competition argument (`aba_standings(season=2026, league="aba2")`,
`genius_competition_games(comp_id)`, `atrium_fixtures(website_id)`). Some Genius leagues
have no list of games, so you need a match id you already know; the
[Genius reference](../../genius/reference/genius.md) names them.

## What each home covers

Most homes have a schedule or results, standings, box scores and play-by-play;
many add shot charts, leaders and player pages. The exceptions: `cebl` and `cibacopa`
have no box scores or plays of their own (their games carry a Genius match id that opens
them in `genius`), `bnxt` has no play-by-play (`sportpress_game_slider` has the `genius_id`
that opens a game in `genius`), and `genius`, `ibba` and `cba` have no standings. Each home also exports its parsers,
named for the function prefix (`parse_cebl_*`, `parse_sportpress_*`).

The league pages list every function with its parameters and Returns table:
[EuroLeague](../../euroleague/index.md), [FIBA](../../fiba_hub/index.md), [Genius](../../genius/index.md),
[Atrium](../../atrium/index.md), [CEBL](../../cebl/index.md) and the rest under
Basketball in the sidebar.

## Shared conventions

- **Seasons are END years** at the public API (`season=2026` is 2025-26 for a
  winter league; a summer league's season is its calendar year), with two exceptions.
  EuroLeague and EuroCup take a code with the START year: `E2025` or `U2025` is 2025-26.
  FIBA events, the Intercontinental Cup for clubs too, use the year of the event.
- **Check the id before you join seasons.** The column's description in the Returns table
  says what an id is.
  - *Players.* Ids do not last in `ibba_*` or `kls`, and Genius games have none (`pno` is a
    number inside one game): match on name, team and shirt number. The `ibba_segev_*` ids last
    longer, but the site numbered players and teams anew in 2025-26 and gave old numbers to
    others, so never join across that break on them. In `plg`, use `player_id`, not `random_id`.
  - *Teams.* Team ids are new each season in `acb`, `bnxt`, `feb`, `ibba_*`, `kls`, `kzs`,
    `laliganacional` and `lba`. Join seasons on `club_id` in `acb`, `kzs`, `laliganacional` and
    `lba` (`lba_teams` has it), on `team_uid` in `ibba_*` (`ibba_teams` has it), and on
    `uu_team_id` in `bnxt`, where `club_id` is the country. `feb` and `kls` have no club id
    that is known to last: use the club's name.
- **Times are not all in one zone.** EuroLeague, ACB and NBL give UTC. Genius gives local
  time and does not say which zone. Read the column's description before you sort games
  across leagues.
- **Joining a league's games to Genius.** Use
  [`genius_game_crosswalk`](../../genius/reference/additional/ids-and-crosswalks.md#genius_game_crosswalk)
  on a table you already have; it makes no request.
- **Polite pacing.** Requests to one site are at least one second apart. Some sites need
  more: 2 seconds for `aba`, `lba`, `hunbasket` and `proa`, 4 for EuroLeague, 10 for `lnp`.
  Plan a full season around that.
- **Home connection or proxy.** Genius and the CBA refuse data center addresses: their
  functions work from a home connection but fail on most servers and cloud notebooks unless
  you set a proxy. `SDV_PY_PROXY` sends every family through a proxy; `GENIUS_PROXY` and
  `CBA_PROXY` win for their own family. If you set `SDV_PY_PROXY` for another source, these
  leagues use it too; see [HTTP, auth and proxy config](../../architecture/http-auth-config.md).
  The value is never logged.
- **Some sites need `curl_cffi`.** Live FIBA game pages and P. LEAGUE+ sit behind
  bot protection, so their runtimes use `curl_cffi` (`pip install curl_cffi`, or the
  `all` extra).
- **Tidy by default.** Wrappers return a polars DataFrame; `return_parsed=False`
  gives the raw payload and `return_as_pandas=True` gives pandas.

```python
from sportsdataverse.basketball.cebl import cebl_games, cebl_standings
from sportsdataverse.basketball.easl import easl_standings

standings = cebl_standings(season=2025)       # CEBL plays in summer: the 2025 season
games = cebl_games(season=2025)
east_asia = easl_standings(season=2026)       # 2025-26
print(standings.height, games.height, east_asia.height)
```

Most of these sources are unofficial uses of public sites, and several sites restrict
reuse. Read the Notes in the function's docstring before republishing anything.
