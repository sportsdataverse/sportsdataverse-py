<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [CLAUDE.md — sportsdataverse-py Development Guide](#claudemd--sportsdataverse-py-development-guide)
  - [Package Overview](#package-overview)
  - [Commit Convention](#commit-convention)
  - [Branches](#branches)
  - [Packaging](#packaging)
  - [Build & Development Commands](#build--development-commands)
  - [Project Structure](#project-structure)
  - [ESPN Cross-League Architecture (0.0.51+)](#espn-cross-league-architecture-0051)
  - [Parser Layer (0.0.51+)](#parser-layer-0051)
    - [`return_parsed` parameter](#return_parsed-parameter)
    - [Summary dispatcher (21 sub-frames)](#summary-dispatcher-21-sub-frames)
    - [Test fixtures](#test-fixtures)
    - [Test infrastructure summary](#test-infrastructure-summary)
  - [Key Coding Conventions](#key-coding-conventions)
    - [Module pattern (NEW modules)](#module-pattern-new-modules)
    - [NFL — nflreadpy parity](#nfl--nflreadpy-parity)
    - [NFL — `ep_wp` model application + EPA/WPA (nflfastR alignment, 0.0.67+)](#nfl--ep_wp-model-application--epawpa-nflfastr-alignment-0067)
    - [CFB — `cfb_play_participants` and the 0.36-live reconciliation](#cfb--cfb_play_participants-and-the-036-live-reconciliation)
    - [CFB — offline reprocess (`odds_override`, raw allowlist, `odds_source`) (0.0.52+)](#cfb--offline-reprocess-odds_override-raw-allowlist-odds_source-0052)
    - [CFB — rule-era models + decision surfaces (0.0.68)](#cfb--rule-era-models--decision-surfaces-0068)
    - [MLB — Statcast (Baseball Savant) comprehensive surface (0.0.64+)](#mlb--statcast-baseball-savant-comprehensive-surface-0064)
    - [NBA / WNBA — stats.nba.com / stats.wnba.com stats API (0.0.72+)](#nba--wnba--statsnbacom--statswnbacom-stats-api-0072)
    - [Hockey — HockeyTech multi-league (PWHL + 19 minor/junior) (0.0.72+)](#hockey--hockeytech-multi-league-pwhl--19-minorjunior-0072)
    - [MBB / WBB / CFB / college baseball — stats.ncaa.org families (0.0.72+)](#mbb--wbb--cfb--college-baseball--statsncaaorg-families-0072)
    - [NBA / WNBA — read-through raw JSON store (0.0.72+)](#nba--wnba--read-through-raw-json-store-0072)
    - [Release utilities — `sportsdataverse.release` (0.0.72+)](#release-utilities--sportsdataverserelease-0072)
    - [sdv-docs MCP server (`sdv_docs/`)](#sdv-docs-mcp-server-sdv_docs)
    - [PFF — Developer API (`api.pff.com`, current) vs Premium (`premium.pff.com`, LEGACY)](#pff--developer-api-apipffcom-current-vs-premium-premiumpffcom-legacy)
    - [HTTP / retry layer](#http--retry-layer)
    - [Error vocabulary (0.2.0)](#error-vocabulary-020)
    - [Polars version](#polars-version)
    - [Type hints](#type-hints)
    - [Test gating](#test-gating)
    - [ID column types (join keys / player & team IDs)](#id-column-types-join-keys--player--team-ids)
    - [Lint and format](#lint-and-format)
    - [Module naming](#module-naming)
    - [Test conventions](#test-conventions)
  - [Common Pitfalls](#common-pitfalls)
  - [Documentation Maintenance](#documentation-maintenance)
  - [Docstring conventions for new functions](#docstring-conventions-for-new-functions)
  - [Example notebooks](#example-notebooks)
  - [Data sources](#data-sources)
  - [Codegen](#codegen)
  - [Cheat sheet](#cheat-sheet)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# CLAUDE.md — sportsdataverse-py Development Guide

## Package Overview

`sportsdataverse-py` is the Python sister to the SportsDataverse R packages
(`wehoop`, `hoopR`, `cfbfastR`, `cfbfastR-py`, etc.) and provides tidy access
to play-by-play, box score, schedule, roster, and other sports data across
multiple leagues (NBA + G-League, WNBA, NFL, MLB, NHL, MBB, WBB, CFB, PWHL +
19 HockeyTech minor/junior leagues, college hockey M/W, college baseball +
softball, soccer, cricket, lacrosse, golf, tennis, racing, MMA, rugby union and league, Australian
football, volleyball, water polo, field hockey, UFL/XFL/CFL, plus odds), plus international
basketball (EuroLeague and 24 provider families), European hockey (SIHF and 12
leagues), Formula 1, the Kalshi and Polymarket prediction markets, and the
cross-sport providers (CBS, Fox, Yahoo, ESPN content, ESPN Fantasy, TheSportsDB).

When this guide differs from current repository docs, treat
`CONTRIBUTING.md` and the current test suite under `tests/` as authoritative.

- **License:** MIT
- **Branch:** `main` is the default branch and release branch.
- **Python target:** 3.10, 3.11, 3.12, 3.13, 3.14
- **Packaging:** uv (PEP 621 `[project]` + PEP 735 `[dependency-groups]`)
- **DataFrame engine:** polars 2.x (`polars>=2.0,<3`; the `0.36-live` branch is a parallel
  pandas-based line of development; see "Branches" below)

## Commit Convention

Use [Conventional Commits](https://www.conventionalcommits.org/):

```
feat(wbb): add espn_wbb_team_roster() season-level scraper
fix(cfb): correct kneel-down classification in cfb_pbp parser
docs(contributing): document uv workflow and skip_if_no_live gate
test(wnba): add live smoke tests for player_stats canonical categories
refactor(dl_utils): rewrite download() retry as iterative + raise on exhaustion
chore(deps): bump polars to >=2.0,<3 + re-lock
ci(actions): add a floor-import job on the 3.10 floor
```

Prefer scoped commit subjects when useful (e.g., `feat(wbb): ...`,
`fix(cfb): ...`). Use `type!:` or a `BREAKING CHANGE:` footer for breaking
changes. Split unrelated work into separate commits for reviewability.

**Important: Never include AI agents or assistants (e.g., Claude, Copilot,
Cursor, GPT, Gemini) as co-authors on commits.** Omit all `Co-Authored-By`
trailers referencing AI tools. This applies whether the change was
generated, refactored, or reviewed with AI assistance — the human author
is the sole attributable contributor.

## Branches

- **`main`** — default; uses **polars** 2.x end-to-end. Migrated from polars
  0.18 → 1.x and converted to uv-based packaging (May 2026), made 2.0-safe in
  #719, and the floor raised to `polars>=2` (October 2026).
- **`0.36-live`** — parallel pandas-based line of development. Carries CFB
  PBP bug fixes (kneel-down handling, half-edge cases, turnover detection,
  WP cases, punt/yardage parsing, etc.) that have not yet been ported into
  the polars `main` branch. When porting fixes from `0.36-live`, translate
  pandas idioms (`np.select`, `df.loc[...]`, `df.assign(...)`) into polars
  (`pl.when().then().otherwise()`, `with_columns(...)`). The
  function-by-function reconciliation notes live in `dev/` (untracked).

## Packaging

All packaging metadata lives in `pyproject.toml` (PEP 621 `[project]` table)
— there is no `setup.py`. The build path is PEP 517:

```sh
python -m build          # produces sdist + wheel into dist/
```

setuptools is the build backend (`build-system.build-backend =
"setuptools.build_meta"`). Runtime deps live under `[project.dependencies]`,
extras under `[project.optional-dependencies]` (`tests`, `nflpro`, `models`, `pff`,
`soccer`, `sdvplot`, `sportypy`, `mcp`, `all`) -- `soccer` is kloppy for `soccer_open_events`, `sdvplot` the team
logo/color/theme companion (>=0.1.1, its first polars-2 release), `sportypy` the GPL-3.0 surface-drawing companion; note `[all]`
includes every extra EXCEPT `mcp`, which is the sdv-docs server's extra. `[tool.setuptools.packages.find]`
is an include allowlist (`sportsdataverse*`, `sdv_docs*`, `sdv_cli*`), so a new top-level directory never leaks into the
wheel. Package data ships the bundled model and data directories listed in `[tool.setuptools.package-data]`
(the per-sport `models/*` and `data/*` dirs, `registry/*.yaml`, `schemas/raw/*.yaml`, `validation/*.yaml`) plus
`py.typed`.

`recipe/meta.yaml` provides a `noarch: python` conda-build recipe that
mirrors `[project.dependencies]`. Local `conda build recipe/` works today;
conda-forge feedstock submission uses the PyPI-pinned `url:` + `sha256:`
mode documented in `recipe/README.md`. CI verifies the recipe on every PR
that touches `recipe/` or `pyproject.toml` via
`.github/workflows/conda-build.yml`.

## Build & Development Commands

This project uses [uv](https://docs.astral.sh/uv/) — see `CONTRIBUTING.md`
for installation. Common commands from the repo root:

```sh
# Sync deps (creates .venv on first run)
uv sync --all-extras --dev

# Run the test suite (gated tests skip without SDV_PY_LIVE_TESTS=1)
uv run pytest

# Run live tests (hits real APIs)
SDV_PY_LIVE_TESTS=1 uv run pytest

# Type-check the ratchet (the [tool.mypy] files list scopes it; passing a path bypasses that list)
uv run mypy

# Lint
uv run ruff check sportsdataverse/

# Build wheel + sdist
uv build

# Bump a dependency
uv add some-package          # runtime
uv add --dev some-package    # dev-only
```

`uv.lock` is committed for reproducible installs across contributors.

## Project Structure

```
sportsdataverse/
  cfb/        # College football (heaviest PBP module)
    cfb_pbp.py                # CFBPlayProcess; __add_player_cols delegates to cfb_play_participants
    cfb_play_participants.py  # ESPN per-play participants -> {type}_player_name/_id pivot
    cfb_loaders.py, cfb_schedule.py, cfb_teams.py, cfb_game_rosters.py, models/
  mbb/        # Men's college basketball
  mlb/        # MLB (Statcast / Baseball Savant + stats API)
  nba/        # NBA
  nfl/        # NFL — nflreadpy-parity surface
    nfl_loaders.py    # canonical load_nfl_* (the 11 per-type aliases are removed in 0.2.0)
    nfl_pbp.py, nfl_schedule.py, nfl_teams.py, nfl_games.py, nfl_game_rosters.py
    cache.py          # @cached_loader, memory/filesystem/off, clear_cache()
    config.py         # NflConfig dataclass + get_config / update_config / reset_config
    datasets.py       # team_abbr_mapping, team_abbr_mapping_norelocate, player_name_mapping
    utils_date.py     # get_current_nfl_season(), get_current_nfl_week()
  nhl/        # NHL
  wbb/        # Women's college basketball
    wbb_pbp.py, wbb_game_rosters.py, wbb_schedule.py, wbb_loaders.py, wbb_teams.py
    wbb_team_roster.py        # single-table espn_wbb_team_roster()
    wbb_player_stats.py       # multi-table dict[str, pl.DataFrame]
  wnba/       # WNBA
    wnba_team_roster.py       # thin shim over wbb helper, league="wnba"
    wnba_player_stats.py      # same shape as wbb_player_stats
  odds/       # Odds & betting lines
  pwhl/       # PWHL (HockeyTech flagship — richer surface, top-level)
  hockeytech/ # HockeyTech core (_client/_leagues/_family/_parsers/_analytics)
  hockey/     # 19 HockeyTech league families (PWHL is top-level) + college hockey (mch/wch, ESPN) + SIHF (sihf, Swiss)
              #   + European leagues (del_, icehl, eihl, metal, elh, liiga, shl, ha, nl, magnus, khl, vhl)
  basketball/ # international basketball families (fiba_hub, genius, atrium, nbl_au, feb, scb, lba, acb, ibba, wjbl, vtb, kbl,
              #   bleague, kls, kzs, lkl, tbf, cebl, cibacopa, proa, plk, hunbasket, lnp, laliganacional, aba, easl, bnxt, tpbl,
              #   plg, cba, dbl) + the shared basketball_runtime
              #   + euroleague/ + the ESPN side leagues nbl/, fiba/, olympics_mbk/, olympics_wbk/, nbasl_<city>/ (6)
              #   + unrivaled/ (3-on-3, runtime only: unrivaled_runtime reads the league's pages through _site_pages.py)
  baseball/   # College baseball + softball (ESPN + stats.ncaa.org pbp parsers)
              #   + wpbl/ (Women's Pro Baseball League, runtime only: six readings of one box score; the games list is cut at
              #   50 rows unless `limit` is sent) + ausl/ (Athletes Unlimited Softball League, runtime only: HTML tables, no ids)
  soccer/     # ESPN soccer (league-parameterized wrappers)
  cricket/    # ESPN cricket + bundled win-probability models
              #   + cricsheet_* (open ball-by-ball files, ODC-BY: cricsheet_runtime reads one zip per set of matches, keeps the last)
  lacrosse/   # ESPN lacrosse (league-parameterized: PLL, NLL, men's and women's college; probed endpoint allowlist)
              #   + the PLL stats API family pll_* (runtime only; pll_runtime sends the stats site's Referer, no key)
              #   + nll_* (the NLL's own feed, runtime only: one route, data_type names the query; season is the END year)
  golf/       # ESPN golf (league-parameterized: pga, lpga, liv, eur, champions-tour, ntw, tgl, wtgl, men's / women's olympics)
              #   + golf_espn_parsers (field-of-players leaderboard)
              #   + the PGA TOUR GraphQL family pgatour_* (runtime only; pgatour_runtime posts pgatour_queries/*.graphql)
              #   + lpga_* (LPGA and Epson Tour, tour="epson") and dpworld_* (page data: no leaderboards), runtime only
              #   + wagr_* (World Amateur Golf Ranking, the college golf source; runtime only, credit line required)
              #   + let_* (Ladies European Tour data files, runtime only: contacts and site keys are dropped before anything is returned)
  tennis/     # ESPN tennis (league-parameterized: atp, wta; one event is a whole tournament, one competition a match)
              #   + tennis_espn_parsers (text event ids such as 189-2026 stay String; tournament_id is the Int64)
              #   + the WTA API family wta_* (runtime only; wta_runtime reads every page, 100 rows each)
  racing/     # ESPN racing (league-parameterized: f1, irl, nascar-premier, nascar-secondary, nascar-truck) + racing_espn_parsers;
              #   an F1 weekend has one competition per session, the other series one per race. f1/ is Jolpica, not this
              #   + the series' own feeds nascar_*, indycar_*, motogp_* (runtime only)
  mma/        # ESPN MMA (league-parameterized: ufc, pfl, ...; an event is a card, a competition a bout) + mma_espn_parsers
              #   + UFC's own live statistics ufc_* (runtime only)
  boxing/     # no ESPN: boxerbook_* (needs a visible credit line) and open_boxing_* (MIT data)
  rugby/, rugby_league/, australian_football/, volleyball/, water_polo/, field_hockey/
              # ESPN team sports on the cross-league parsers (league-parameterized; rugby league ids are numbers)
              #   + the own feeds world_rugby_*, nrl_*, afl_* + squiggle_*, fivb_* + lovb_* + mlv_* (runtime only)
  football/   # UFL / XFL / CFL ESPN families
  nbagl/      # NBA G League: ESPN wrappers, nbagl_stats (stats.nba.com, LeagueID=20) and engine helpers
  providers/  # cross-sport sources: cbs/ (CBS NAPI), fox/ (Fox Sports API), yahoo/ (Yahoo Shangrila),
              #   espn_content/ (ESPN news), espn_fantasy/ (ESPN Fantasy, public leagues only), thesportsdb/ (TheSportsDB),
              #   champion_data/ (netball + rugby league match centre), ncaa_gql/ (NCAA.com scoreboards),
              #   myfantasyleague/ (mfl_*) + fleaflicker/ (public fantasy leagues; runtime only)
  analytics/  # rolling_windows, metric_curves, defense_vs_position, chain_maps, fantasy_luck (ESPN/Sleeper), paper_index (Paper Index + deserved wins)
  registry/   # metric registry: resolver + TypeScript render
  validation/ # pbp/box invariant sweeps + per-game gate (validate_game, GameReport)
  wexp/       # win-expectancy engines, baselines, backtests
  scrape/     # capture/persist layers: espn/, ncaa/, stats/
  parsed/     # DEPRECATED per-league alias modules (generated)
  f1/         # Formula 1 (Jolpica) + openf1_* (OpenF1, CC BY-NC-SA: credit, no commercial use)
  sumo/       # sumo_* (Sumo-API; needs a visible credit line; long lists are cut silently, so sumo_runtime pages them)
  ultimate/   # ufa_* (Ultimate Frisbee Association, runtime only)
  aquatics/   # world_aquatics_* (World Aquatics, runtime only: birth dates are dropped from every answer; a ranking's empty 404 is a
              #   failed fetch, not "no data")
  _common/    # shared metric + rating helpers
  schemas/    # bundled raw-payload schemas (schemas/raw/*.yaml)
  cli.py                  # the classic argparse `sdv` CLI, the fallback on Python 3.10 (frozen)
  release.py  # sportsdataversedata R-package port (release assets + RDS writer)
  dl_utils.py # download() retry + janitor + (under|kebab|camel)ize helpers
  errors.py   # NoDataError (alias NoESPNDataError), AssetFetchError, SeasonNotFoundError
  config.py   # Per-sport URL constants pointing at sportsdataverse-data releases
  __init__.py
sdv_docs/     # the sdv-docs MCP server, a top-level package (never imports sportsdataverse)
sdv_cli/      # the `sdv` console script (cyclopts + Rich, Python 3.11+); imports sportsdataverse only inside commands
tests/
  conftest.py # skip_if_no_live decorator
  cfb/, mbb/, mlb/, nba/, nfl/, nhl/, wbb/, wnba/  # one subdir per source pkg
docs/                       # Docusaurus site (don't pollute with internal docs)
dev/                        # Local-only working notes (gitignored)
recipe/                     # Conda-build recipe (meta.yaml + README)
pyproject.toml              # PEP 621 metadata + tooling (ruff lint+format, mypy)
pytest.ini                  # filterwarnings for env-level pkg_resources / nspkg.pth noise
uv.lock                     # Committed
CONTRIBUTING.md             # uv workflow + new-module standards
```

## ESPN Cross-League Architecture (0.0.51+)

The cross-league ESPN wrapper surface is **codegen output**, not a runtime factory:

- Nothing is minted at import time: the generated modules import `_get` from
  `sportsdataverse/_codegen_runtime.py` and their parsers from `_common_espn_parsers.py`.
- Each `sportsdataverse/<league>/<prefix>_espn_ext.py` is a **generated module of
  ~5,700 lines**, written by `build_live()` from the five ESPN endpoint YAMLs in
  `generate.ESPN_APIS`. Every wrapper is spelled out, so `help()`, IDE
  completion and `inspect.signature` all work without indirection.
- **Never hand-edit an `*_espn_ext.py`.** Edit the endpoint YAML and run
  `uv run python tools/codegen/generate.py`; the drift gate fails otherwise. See
  [`docs/docs/architecture/codegen.md`](docs/docs/architecture/codegen.md).

The old runtime wrapper factory — one core module of partials bound into tiny
per-league ext modules at import time — was retired when codegen took over, and its
last remnants (`_common_espn.py`, the `extract*.py` bootstraps and the committed
`tools/codegen/_generated/` staging copies) are deleted on main and ship in 0.2.0. If you find a
description of that pattern anywhere, it predates 0.1.x.

Total cross-league surface: **148 short names** (from the five ESPN
endpoint YAMLs in `generate.ESPN_APIS`) emitted across 52 league modules
= **5,034 wrappers** (an endpoint's `scope` and `exclude_leagues`, ESPN slugs in the endpoint
YAML, and a league's `endpoints:` allowlist in `leagues.yaml`, among others, narrow a league's set: cfl emits
113, cfb 127, lacrosse 35, golf 46, tennis 34, racing 35, mma 30, water_polo 22, pwhl 4). The `espn_cdn` family (`cdn.espn.com/core`, shorts
`cdn_playbyplay` / `cdn_boxscore` / `cdn_schedule` / `cdn_scoreboard` /
`cdn_rankings`) is the one family whose per-league reach was live-probed:
each endpoint carries an `include_prefixes` allowlist (league prefixes, so
the soccer param-mode catch-all is never swept in), and the family-level
`fixed_params: {xhr: 1}` is sent on every request without becoming an
argument. The probe matrix lives at the top of `espn_cdn.yaml`.

## Parser Layer (0.0.51+)

Wrappers default to `return_parsed=True` and return tidy polars / pandas
DataFrames. The parser layer turns raw payloads into those frames, with one
parser module per data surface (`find sportsdataverse -name '*_parsers.py'`
lists them all). The six oldest and largest:

| Module | Surface | Parsers |
|---|---|---|
| `_common_espn_parsers.py` | ESPN cross-league (Site v2 + Core v2 + Web v3) | 30+ dedicated + 3 generic + 21-section summary dispatcher |
| `nhl/nhl_api_web_parsers.py` | `api-web.nhle.com/v1/` modern game-feed | 16 dedicated + 2 dispatchers (right_rail, club_stats) |
| `nhl/nhl_edge_parsers.py` | `api-web.nhle.com/v1/edge/*` player tracking | 4 family + 3 sub-frame + 1 fallback |
| `nhl/nhl_stats_rest_parsers.py` + `nhl_records_parsers.py` | `api.nhle.com/stats/rest` + `records.nhl.com` | 1 generic each (shared `{data: [...]}` shape) |
| `mlb/mlb_api_parsers.py` | `statsapi.mlb.com` Stats API | 5 dedicated + 1 generic |
| `nfl/nfl_api_parsers.py` | `api.nfl.com` "Shield" data API | 11 dedicated (one per `nfl_api` endpoint) |
| `nfl/nfl_ngs_trends_parsers.py` | `api.nfl.com/ngs-trends` team trends (tendencies, weekly EPA, playoff odds, coaches) | 13 dedicated; the runtime drops the staff names in the insights and never caches |

The rest follow the same contract, one per provider family, among them `providers/fox/fox_api_parsers.py`,
`providers/cbs/cbs_napi_parsers.py`, `providers/yahoo/yahoo_shangrila_parsers.py`,
`nba/nba_stats_parsers.py` + `wnba/wnba_stats_parsers.py`, `cfb/on3_parsers.py` +
`sports247_parsers.py` + `sports247_site_pages_parsers.py`, `nfl/pff_parsers.py` +
`nflpro_parsers.py` + `sleeper_parsers.py`, `mbb/torvik_parsers.py`,
`hockeytech/_parsers.py`, `odds/the_odds_api_parsers.py`,
`mlb/mlb_statcast_parsers.py`, `soccer/` (`soccer_espn`, `asa`, `fotmob`, `uefa`,
`fifa`, `mls/mls_api`, `nwsl/nwsl_api`), `basketball/euroleague/euroleague_parsers.py`,
`cricket/cricket_espn_parsers.py`, `golf/golf_espn_parsers.py` + `golf/pgatour_parsers.py`, `lacrosse/pll_parsers.py`, `tennis/tennis_espn_parsers.py`, `racing/racing_espn_parsers.py`, `mma/mma_espn_parsers.py` (the last three share `_espn_nodes.py`), the thirty-one league-feed parsers built on `_league_feeds.py` (`golf/{lpga,dpworld,wagr,let}_parsers.py`, `lacrosse/nll_parsers.py`, `cricket/cricsheet_parsers.py`, `tennis/wta_parsers.py`, `basketball/unrivaled/unrivaled_parsers.py`, `baseball/wpbl/wpbl_parsers.py`, `baseball/ausl/ausl_parsers.py`, `racing/{nascar,indycar,motogp}_parsers.py`, `mma/ufc_parsers.py`, `boxing/{boxerbook,open_boxing}_parsers.py`, `rugby/world_rugby_parsers.py`, `rugby_league/nrl_parsers.py`, `australian_football/{afl,squiggle}_parsers.py`, `volleyball/{fivb,lovb,mlv}_parsers.py`, `providers/{champion_data,ncaa_gql,myfantasyleague,fleaflicker}/*_parsers.py`, `f1/openf1_parsers.py`, `sumo/sumo_parsers.py`, `ultimate/ufa_parsers.py`, `aquatics/world_aquatics_parsers.py`), and the NCAA HTML parsers
`mbb/mbb_ncaa_team_parsers.py` + `wbb/wbb_ncaa_team_parsers.py`, plus the international
basketball and European hockey families under `basketball/` and `hockey/`.

**Parser contract (universal across every parser module):**

- Return `polars.DataFrame` by default; pandas via
  `return_as_pandas=True`.
- Empty / malformed payloads return a zero-row frame instead of
  raising — callers can chain without null-checks.
- Output columns are snake-cased via
  `sportsdataverse.dl_utils.underscore`.
- Flatten nested JSON with `_parser_common._json_normalize` (rows that are already
  flat: `_rows_frame`), never `pd.json_normalize` / `pd.DataFrame(rows)`, then convert
  to polars at the end. List-valued cells are stringified so polars
  accepts the frame.
- **A missing value never changes a column's dtype.** pandas stores an integer column
  with a gap as float64; those helpers keep it Int64 when every value present is a JSON
  integer. Hand a polars frame to pandas with `_codegen_runtime._as_pandas(df)` (nullable
  `Int64` where there is a gap), never a bare `df.to_pandas()`.
  `tests/test_whole_number_columns.py` checks the parser modules and its `SOURCE_READERS`
  list; add a new hand-written reader there.

### `return_parsed` parameter

ESPN cross-league wrappers whose `short` name is registered in
`ENDPOINT_PARSERS` accept a `return_parsed` parameter (defaults to `True`)
that controls whether the raw payload is parsed into tidy frames:

```python
from sportsdataverse.nba import espn_nba_team_roster

df  = espn_nba_team_roster(team_id=13)                          # → polars (default)
pdf = espn_nba_team_roster(team_id=13, return_as_pandas=True)   # → pandas (default parsed)
raw = espn_nba_team_roster(team_id=13, return_parsed=False)     # → Dict (raw)
```

By default, callers get tidy polars DataFrames. Pass `return_parsed=False` for
the raw payload. NHL / MLB sibling-API wrappers compose with their parser explicitly:

```python
from sportsdataverse.nhl import nhl_web_pbp, parse_nhl_web_pbp
df = parse_nhl_web_pbp(nhl_web_pbp(2023030417))                 # 331 plays
```

**`ENDPOINT_PARSERS` invariant**: every wrapper short name in the five
ESPN endpoint YAMLs (`generate.ESPN_APIS`) is in the registry. Three generic fall-throughs
cover the long tail:

- `parse_single_entity` — Core v2 single-resource payloads
  (`team`, `venue`, `franchise`, `coach`, etc.).
- `parse_items` — Core v2 paginated `{items: [...]}` and the
  Core v2 `{entries: [...]}` variant (athlete_statisticslog).
  A list ESPN answers with `{"$ref"}` links only (its documented table is `$ref` with or without the page counts)
  gets `follow_links=` from codegen (`generate._links_only`, `_codegen_runtime._follow_links`).
- `parse_summary` — Site v2 `summary` dispatcher (21 sub-frames
  per game).

Three regression tests in `tests/test_espn_universal_parsers.py`
lock in that full-coverage invariant + the shim invariant. Any
new wrapper short name added without a matching `ENDPOINT_PARSERS`
entry fails CI.

### Summary dispatcher (21 sub-frames)

`parse_summary(payload, section=None)` is the dispatcher for the
rich Site v2 summary payload (~700KB–1.8MB per game). With
`section=None` returns a dict of all 21 sub-frames keyed by section
name; with `section="<name>"` returns just that one frame.

Section list (current 21): `boxscore_player`, `boxscore_team`,
`plays`, `winprobability`, `leaders`, `game_info`, `officials`,
`header`, `season_series`, `against_the_spread`, `standings`,
`broadcasts`, `format`, `pickcenter`, `odds`, `article`, `injuries`,
`news`, `drives`, `drive_plays`, `scoring_plays`.

Cross-league shape divergences captured by tests:

- NFL + CFB ship `drives.previous[]` + `scoringPlays` instead of
  top-level `plays[]`. `parse_summary_drive_plays` unrolls drive
  plays into a long-form frame with `drive_id` + `drive_sequence`
  join keys for football PBP parity.
- NHL doesn't publish per-play `winprobability`.
- `pickcenter` / `odds` / `against_the_spread` are sparse in
  past-game captures (live games typically populate them).
- NCAA W basketball `officials` sometimes ships < 3 rows; CFB
  national championship shipped 0 officials.

### Test fixtures

Captured fixtures live under `tests/fixtures/{espn,mlb_api,nhl_api_web,
nhl_edge,nhl_stats_rest,nhl_records,kloppy,socceraction}/` and many more
directories. Each fixture directory has its own `README.md` documenting
provenance (URL + capture date).

Adding a new parser → drop a fixture in the right directory + add
a test in the matching `test_*_parsers.py` file. The parser tests
are payload-agnostic so re-captured fixtures continue to work as
long as the schema doesn't drift; when it does, the nightly cron
drift detector (`.github/workflows/live-tests-cron.yml`) catches it
and opens a tracking issue labeled `live-tests:drift`.

### Test infrastructure summary

| Test file | Surface |
|---|---|
| `tests/test_espn_universal_parsers.py` | ESPN cross-league + summary dispatcher (offline) |
| `tests/test_nhl_api_web_parsers.py` | NHL api-web modern game-feed (offline) |
| `tests/test_nhl_edge_parsers.py` | NHL EDGE player-tracking (offline) |
| `tests/test_nhl_aux_parsers.py` | NHL Stats REST + Records (offline) |
| `tests/test_mlb_api_parsers.py` | MLB Stats API (offline) |
| `tests/test_espn_live.py` | Live API integration (gated by `SDV_PY_LIVE_TESTS=1`) |

For current counts, run `uv run pytest --collect-only -q` (whole suite) or pass one file.

## Key Coding Conventions

### Module pattern (NEW modules)

Each new ESPN scrape module follows the worked-example shape established by
`sportsdataverse/wbb/wbb_team_roster.py` (single-table return) and
`wbb_player_stats.py` (multi-table `dict[str, pl.DataFrame]` return). The
`wnba_team_roster.py` / `wnba_player_stats.py` pair are thin shims over the
shared basketball helper.

1. Public function `espn_<league>_<dataset>(primary_id, ..., *, raw=False, return_as_pandas=False, **kwargs)`.
2. `@overload` chain to type-narrow return based on `raw` / `return_as_pandas` flags.
3. Shared private helper `_espn_basketball_<dataset>(league, ...)` keeps the
   wbb/wnba pair DRY — wnba module is a thin wrapper that imports the helper
   and fixes the league slug.
4. Returns `pl.DataFrame` for single-table endpoints, `dict[str, pl.DataFrame]`
   for multi-table endpoints, or `dict` if `raw=True`.
5. Multi-table returns key on canonical category names (`Averages`, `Totals`,
   `Misc` for player stats), with an `Other` fallback bucket added only when
   ESPN ships a non-canonical category name. Empty frames carry the
   documented schema so callers always see a stable column set.
6. Snake-case columns via `sportsdataverse.dl_utils.underscore`.
7. Append the new module's path to the `[tool.mypy] files = [...]` ratchet in
   `pyproject.toml` once it types cleanly. That list scopes *which* modules the
   gate checks (with `follow_imports = "skip"`); do NOT switch to a whole-package
   `[[tool.mypy.overrides]]` model — the legacy surface isn't typed yet and would
   make the gate permanently red.

### NFL — nflreadpy parity

The NFL submodule is a near drop-in replacement for [nflreadpy](https://github.com/nflverse/nflreadpy).
The canonical sdv-py names use the `load_nfl_*` prefix (cross-sport
disambiguation under the umbrella `sportsdataverse` package); inside
`sportsdataverse.nfl` itself we additionally export 24 nflreadpy-style
aliases without the prefix. `load_nfl_espn_qbr` (0.0.68) loads ESPN Total
QBR (nflreadpy `load_espn_qbr` parity). `sportsdataverse.nfl` also holds the canonical `load_nfl_*` functions,
plus 2 date aliases (`get_current_season` / `get_current_week`):

```python
import sportsdataverse.nfl as nfl
pbp        = nfl.load_pbp([2024])           # alias -> load_nfl_pbp
schedules  = nfl.load_schedules([2024])     # alias -> load_nfl_schedule
ngs        = nfl.load_nextgen_stats(stat_type="passing")
adv        = nfl.load_pfr_advstats(stat_type="pass", summary_level="season")
nfl.clear_cache()
```

The aliases are NOT re-exported at the top-level `sportsdataverse` package
on purpose — only inside `sportsdataverse.nfl`. New nflreadpy-parity
loaders should follow that same scoping rule.

**Unified loaders**: `load_nfl_nextgen_stats(stat_type=)` replaces three
per-type variants (`load_nfl_ngs_passing` / `_rushing` / `_receiving`) and
`load_nfl_pfr_advstats(stat_type=, summary_level=)` replaces eight
per-type/per-summary variants. Those 11 per-type shims warned from 0.0.68 and
are removed in 0.2.0. Don't add new per-type wrappers; extend the unified function.

**`load_nfl_ngs(seasons, dataset=)`** (0.2.0) is a DIFFERENT source from
`load_nfl_nextgen_stats`: it reads the SDV-native `nfl_ngs_*` releases built by
`nfl-ngs-data` from the public NGS API (12 datasets: `schedules`, `teams`,
the three statboards `passing`/`rushing`/`receiving`, `statboard_leaders`, the
single `leaders` table (a union of the 7 leaderboard families), and five
`gamecenter_*` tables; floors are per dataset, 2009-2016). The dataset -> tag -> floor table
lives in `nfl_loaders._NFL_NGS_DATASETS`. It is unified on purpose: the
per-dataset names `load_nfl_ngs_passing/_rushing/_receiving` belonged to the
removed nflverse aliases, and reusing them would silently change what an
old caller gets.

**`load_nfl_ff_rankings`**: accepts both `kind=` (preferred) and `type=`
(nflreadpy's name; kept for parity). `type` shadows the builtin so the
codebase prefers `kind` internally.

**Caching layer** — `sportsdataverse/nfl/cache.py` +
`config.py`. Three modes selected via `NflConfig.cache_mode`:

| Mode | Storage | TTL |
|---|---|---|
| `memory` (default) | per-process dict | `cache_duration` seconds |
| `filesystem` | parquet under `cache_dir` | `cache_duration` seconds |
| `off` | no caching | n/a |

The loaders in `nfl_loaders.py` (all but `load_nfl_model_pbp`) are wrapped with
`@cached_loader`. The cache key hashes `(qualified_name, args, sorted_kwargs)`
and **excludes** `return_as_pandas` so a single stored polars frame serves
both polars and pandas callers (the conversion happens on read).

Env-var initialization (precedence: explicit `update_config()` > env > default):

| Env var | Effect |
|---|---|
| `SDV_PY_NFL_CACHE` | `memory` \| `filesystem` \| `off` |
| `SDV_PY_NFL_CACHE_DIR` | filesystem cache directory |
| `SDV_PY_NFL_CACHE_DURATION` | TTL in seconds |
| `SDV_PY_NFL_VERBOSE` | progress chatter on/off |
| `SDV_PY_NFL_TIMEOUT` | HTTP timeout in seconds |
| `SDV_PY_NFL_USER_AGENT` | custom UA string |

Programmatic access:

```python
from sportsdataverse.nfl import get_config, update_config, reset_config, clear_cache
update_config(cache_mode="filesystem", cache_duration=3600)
clear_cache()  # also wipes both memory + filesystem
```

**Static datasets** — `sportsdataverse/nfl/datasets.py` exports
three module-level dicts: `team_abbr_mapping` (relocations folded;
`OAK -> LV`, `SD -> LAC`, `STL -> LA`), `team_abbr_mapping_norelocate`
(historical identity preserved), and `player_name_mapping`. They're
inline-bundled (not separate JSON files) for historical reasons. Refresh procedure is documented in the
`datasets.py` module docstring.

**Date helpers** — `utils_date.get_current_nfl_season()` and
`get_current_nfl_week()` (also aliased as `get_current_season` /
`get_current_week` inside `sportsdataverse.nfl`).

When in doubt about the upstream API surface, check
`gh repo view nflverse/nflreadpy` — sdv-py mirrors nflreadpy's signatures
where practical.

### NFL — `ep_wp` model application + EPA/WPA (nflfastR alignment, 0.0.67+)

`sportsdataverse/nfl/ep_wp.py` is the **single owner of NFL model application
and EPA/WPA derivation**. The canonical rule: **construction modules
(`nfl_pbp.py` / native_pbp / `load_nfl_pbp`) must never re-add EPA/WPA inline —
they emit a frame and `ep_wp` applies the models.** EPA/WPA logic lives in
exactly one place.

- **Scorers** mirror nflfastR's `calculate_*()`: `calculate_expected_points`
  (single start-of-play `ep` + 7 class probs), `calculate_win_probability`
  (`wp` naive + `vegas_wp` spread), `calculate_completion_probability`
  (`cp` + `cpoe`, percentage-point scale `100*(complete_pass-cp)`),
  `calculate_xyac`. Outputs are `Float64` (cast explicitly — the models emit
  float32; do NOT let a `pl.Series(numpy_f32)` silently downcast the public
  columns).
- **Derivations** `calculate_epa(df)` / `calculate_wpa(df)` were lifted verbatim
  from `NFLPlayProcess.__process_epa/__process_wpa` (scoring overlays, half-end
  `-ep`, penalty `EP_between`, kickoff touchback, turnover/onside, OT two-path,
  posteam→home flip). **Every `shift`/lead is `.over("game_id")`** — no
  cross-game leak when frames are concatenated.
- **`enrich_nfl_pbp(df, *, method=...)`** orchestrates EP→EPA→WP→WPA→CP→CPOE→xYAC
  in nflfastR order. `method="lead_diff"` (default, **shipped + parity-validated**)
  is a nflverse-native faithful port of nflfastR `helper_add_ep_wp.R`: scores one
  `ep`, derives the rest natively on nflverse columns, applies the **kickoff/PAT
  feature substitution** (touchback yardline `TOUCHBACK_YARDLINE_PRE/POST_2016` =
  80 pre-2016 / 75 from 2016, `down`→1, `ydstogo`→10 — the parity lever), and
  exposes `ep` as **start-of-play** EP. `method="snapshot"` remains
  `NotImplementedError` — it was the intended vehicle for a
  lead_diff-vs-snapshot cross-era comparison, which was instead validated
  directly; the comparison confirmed correctness without needing a second
  live path, so `"snapshot"` is intentionally left unimplemented.
- **`NFLPlayProcess.__process_epa` / `__process_wpa` now delegate** their
  derivation to the shared `calculate_epa` / `calculate_wpa` — the ESPN
  construction path and the nflverse lead_diff path share one derivation
  engine (byte-identical output verified). There is no inline duplicate.
- **`fixed_drive` / `series` columns** — nflfastR
  `helper_add_fixed_drives.R` + `helper_add_series_data.R` are ported into
  the ESPN `NFLPlayProcess` construction path (including lag-2/3
  timeout-interleave and onside-recovery handling); they are additive
  columns appended during `run_processing_pipeline()`.
- **`build_nfl_season(game_ids, *, source=...)`** — season-compile helper:
  iterates game IDs, calls construct→enrich→appends, joins via
  `diagonal_relaxed`, and caches each game's enriched parquet keyed by
  `(game_id, PIPELINE_VERSION)` reusing `nfl/cache.py`.
- **Constants** are centralized in `model_vars.py`: `NFLVERSE_FRAME_CONTRACT`,
  `_EP_POINT_VALUES`, `ERA_SEASON_CUTS` (cuts 2001/2005/2013/2017),
  `TOUCHBACK_YARDLINE_PRE/POST_2016`, `SPREAD_TIME_DECAY_EXPONENT` (`-4.0`).
  `receive_2h_ko` is derived in `_add_wp_aux` when absent (per game: 1st-half
  posteam == opening defense).
- **Models** `nfl/models/*.ubj` are the **faithful** `nfl_model_artifacts`
  (EP 18-feat / wp_spread 12 / wp_naive 11 / cp 18) from `sportsdataverse-data`,
  not the old CFB-shape placeholders. Refresh by downloading that release and
  verifying `Booster.feature_names == *_FEATURES`. As of 0.0.68 the bundle also
  ships `fg_model`, `qbr_model`, `two_pt_model`, the self-derived `xpass_model`
  (offline — **no first-use download**), and `punt_data.parquet`; the
  fourth-down decision surface lives in `nfl/nfl_fourth_down.py`.
- **Parity** (`lead_diff` vs nflverse, model domain): `ep` 0.996, `epa` 0.994,
  `wp` 0.997, `vegas_wp` 0.998, `cpoe` scale-correct; `wpa` ≈0.89 is an SNR
  ceiling (the derivation is exact — corr 1.0 when fed nflverse's own `wp`; the
  residual is WP-model per-play noise amplified by first-differencing, not a
  bug). The play_level EP/WP/CP recipe + this surface are validated against the
  nflfastR source in the workspace (`nflverse-dev/nflfastR/R/helper_add_ep_wp.R`).

### CFB — `cfb_play_participants` and the 0.36-live reconciliation

`sportsdataverse/cfb/cfb_play_participants.py` replaced 471 lines of regex
inside `cfb_pbp.CFBPlayProcess.__add_player_cols` with a 130-line
endpoint-delegated extractor. `__add_player_cols` now delegates to the
participants module and only runs a narrow regex fallback for ESPN
sidecar gaps (`sack_player_name2`, `fg_block_player_name`,
`punt_block_player_name`, `interception_player_name`).

**Three-tier resolution chain**, in order:

1. ESPN's per-play `participants[]` array (the authoritative source).
2. `cdn.espn.com/.../playbyplay` sidecar `playerHash` for display names
   (one round trip per game).
3. **`$ref` resolution** for athletes the sidecar omits (~6 per game on
   average — split sacks where the second sacker isn't on the leaders
   list, returners on lateral plays, etc.). Default `resolve_missing=True`,
   capped at 50 fetches/game (`resolve_missing_max=50`) so a pathological
   game can't run away. Set `resolve_missing=False` to disable.

**Hybrid scalar + list output**: per-play columns are emitted as both
`{type}_player_name` (scalar — the first / primary participant of that
type) and `{type}_player_names` (list — all participants of that type
on the play). Multi-entry types like split sacks are no longer silently
collapsed to a single name.

**The "0.36-live → main reconciliation"** landed in May 2026 and ported
~17 commits' worth of pandas-side CFB pbp bug fixes into the polars
`main` branch. Coverage includes yardage parsing, kneel-down handling,
half-edge cases, end-of-game WP, penalty-assessed-on-kickoff, plus the
full participants-module extraction described above.

### CFB — offline reprocess (`odds_override`, raw allowlist, `odds_source`) (0.0.52+)

`CFBPlayProcess` supports rebuilding a game's enriched output from on-disk raw JSON
without re-hitting ESPN — the contract the `cfbfastR-cfb-raw` scraper's reprocess
pipeline relies on. Three additive pieces:

- **Raw allowlist keeps `injuries` + `gameNotes`.** `espn_cfb_pbp(raw=True)` filters the
  summary to an allowlist (`_SUMMARY_KEYS` in `cfb_pbp.py`); `injuries` and
  `gameNotes` are retained (default `[]` when absent). When adding a summary key the
  pipeline should preserve, add it to that list.
- **`odds_source` provenance.** `__helper_cfb_pickcenter` tags `self.odds_source` as
  `"summary_pickcenter"` | `"core_odds_api"` | `"default"` | `"injected"`, and the value
  is written into the returned payload (`pbp_txt["odds_source"]`) — not just the instance
  attribute — so dict consumers retain provenance.
- **`odds_override` constructor arg.** The spread/OU/homeFavorite are EPA/WPA *inputs*, not
  passthroughs. For 2024+ games the summary `pickcenter` is empty and the helper otherwise
  cascades to the live `sports.core.api.espn.com` odds endpoint (defaulting to
  `(2.5, 55.5, True, False)` on failure). Passing `CFBPlayProcess(odds_override={...})`
  with keys `gameSpread`/`overUnder`/`homeFavorite`/`gameSpreadAvailable` short-circuits
  resolution to those values (sets `odds_source="injected"`), so offline rebuilds never
  touch the network or inherit defaults. The override is **validated + type-coerced in
  `__init__`** (missing key / non-dict → `ValueError`). Default `None` = unchanged behavior.
  An optional fifth key `overUnderAvailable` says whether the total is a market one; the payload
  and the play frame carry it too. A missing key means UNKNOWN (null flag, EPA unchanged), never a
  guess: external producers that fill 55.5 themselves must send it, so persist all five keys.

Offline-rebuild pattern: `CFBPlayProcess(gameId, path_to_json=raw_dir, join_participants=False, odds_override=<persisted>).cfb_pbp_disk()`
then `.run_processing_pipeline()`. `cfb_pbp_disk()` alone does not make the run offline: without
`join_participants=False` the pipeline requests participants for every play, and without `odds_override` a summary
with fewer than two pickcenter providers requests the odds endpoint. `espn_cfb_pbp(summary=...)` sets both.

### CFB — rule-era models + decision surfaces (0.0.68)

`cfb/models/` bundles rule-era XGBoost artifacts trained per the CFB Modeling
Suite: `ep_model`, `wp_naive`, `wp_spread`, `cfb_cp_model`, plus the 0.0.68
additions `qbr_model`, `fg_model`, `fd_model` (fourth-down), `two_pt_model`,
`xpass_model`, and `punt_distribution.parquet`. The fourth-down / FG / 2pt
**decision surfaces are integrated default-on**. The `spread_time` sign fix
landed alongside these (commit `fbe11c4`, #129).

### MLB — Statcast (Baseball Savant) comprehensive surface (0.0.64+)

`sportsdataverse/mlb/mlb_statcast*.py` wraps the **full ~43-endpoint Baseball
Savant surface** (`baseballsavant.mlb.com`) under the canonical naming
**`mlb_statcast_<family>_<name>`** (families = `search` / `leaderboard` /
`gamefeed` / `player`). Every endpoint returns a **tidy frame by default**
(`return_parsed=False` / `raw=True` for the raw payload). The old released
`statcast_*` names were **renamed (no aliases)** — don't reintroduce them.

- **Codegen owns the leaderboards + gamefeed + schedule** (`mlb_statcast.py`,
  generated from `tools/codegen/endpoints/mlb_statcast.yaml`). Savant is
  heterogeneous (CSV / JSON / HTML), so the YAML sets
  `getter_module: sportsdataverse.mlb.mlb_statcast_runtime` — a **smart `_get`
  that returns `dict` for JSON bodies and `str` for CSV/HTML**. The shared
  `_codegen_runtime._get` is JSON-only and would silently return `{}` for every
  CSV leaderboard; use the statcast runtime for any new Savant flat endpoint.
- **Two leaderboards (`fielding-run-value`, `statcast-park-factors`) return
  HTML even with `csv=true`** — their rows live in an embedded `const data=[...]`
  script blob, parsed by `parse_mlb_statcast_html_leaderboard`. All other
  leaderboards are CSV (`parse_mlb_statcast_leaderboard`).
- **Hand-written** (`mlb_statcast_extra.py`): the 25,000-row date-chunked search
  (`mlb_statcast_search` + `_minors` + `_wbc`, distinct `/csv` routes) with a
  **friendly→Savant filter translation** (`_translate_filters`: `season`,
  `pitch_type`, `at_bat_result`, `batters_lookup`, … → `hfSea`, `hfPT`, `hfAB`,
  `batters_lookup[]`; unknown keys pass through). `mlb_statcast_player` parses
  the page's `serverVals[section]` (default `"statcast"`) to a frame.
- **Returns-schemas** for every frame function live in
  `tools/codegen/schemas/native/mlb_statcast/*.yaml` (generated) +
  `schemas/autodoc/mlb/mlb_statcast_*.yaml` (hand-written); column names match
  the parser's snake-cased output exactly.

### NBA / WNBA — stats.nba.com / stats.wnba.com stats API (0.0.72+)

Three codegen-generated flat-API stems wrap the official stats API surface:

- **`nba_stats`** — 136 wrappers at `stats.nba.com`. League is chosen per call via `league_id`: `"00"` → NBA, `"20"` → G-League, `"15"` → Summer League. One stem, one host. Named `nba_stats_<slug>` (e.g. `nba_stats_leaguedashplayerstats`, `nba_stats_playercareerstats`).
- **`wnba_stats`** — 113 wrappers at `stats.wnba.com` (WNBA `LeagueID=10`). Thin shim re-exporting the NBA-stats runtime with the WNBA host. Named `wnba_stats_<slug>`.
- **`nbagl_stats`** — 94 wrappers at `stats.nba.com` with `LeagueID=20` by default (`sportsdataverse.nbagl.nbagl_stats`), the endpoints the sweep confirmed live for the G League; six G League-only box-score / pbp v2 routes have no NBA twin. No R package covers the G League, so defaults are hoopR's with the NBA entity ids swapped for G League ones from the capture sweep.
- **Codegen surface = capture-confirmed `live`, non-deprecated only.** `gen_nba_stats._stats_eps()` keeps an endpoint for a league iff `league_applicability[league_id] == "live"` AND no source marks it deprecated. `untested`/`barren`/`dead` and the 26 deprecated endpoints are dropped. The wrapper counts therefore track the capture sweep (the maintainers' private reference notes); a fresh sweep that resolves more `untested` endpoints raises the counts on the next `gen_nba_stats.py` + re-vendor of `tools/codegen/inputs/nba_canonical_catalog.json`.

**Browser-TLS gotcha (critical):** `stats.nba.com` TLS/JA3-fingerprint-blocks plain `requests` — it produces a silent timeout, NOT an IP block, so `dl_utils.download()` cannot be used for this family. The runtime `_get` uses **`curl_cffi` with `impersonate="chrome"`**. `curl_cffi` is a **lazy optional import** in the `tests` and `all` extras (not a hard runtime dep); missing it surfaces as a clear `ImportError` directing users to `pip install curl_cffi` or `pip install sportsdataverse[all]`. The transport is injectable so wrappers and tests run fully offline. There is **no user-facing `headers=` param** — the "auth" is the TLS impersonation inside the runtime; custom headers still passable via `**kwargs`.

**One generic parser** `parse_nba_stats_result_sets(raw, result_set=None, *, return_as_pandas=False)` handles the uniform `{resultSets: [{name, headers, rowSet}]}` envelope — one `polars.DataFrame` for single-set / named-set payloads, `dict[str, DataFrame]` for multi-set (e.g. `playercareerstats`). It also reads the family's non-`resultSets` bodies (scoreboardv3, scheduleleaguev2, playbyplayv3, the v3 boxscores, the video envelope, and the "Inside the Game" endpoints' `{params, <key>: [{row}, ...]}`, one set named after the key: `Shots`, `Leaders`, `TeamZoneDefense`, `HandleScores`, `Dunks`). Empty / malformed → zero-row frame (never raises); columns snake-cased via `dl_utils.underscore`. `parse_wnba_stats_result_sets` is a re-export alias.

Wrappers default `return_parsed=True` (tidy polars). `return_parsed=False` → raw `Dict`; `return_as_pandas=True` → pandas.

`tools/codegen/gen_nba_stats.py` generates the endpoint YAML (endpoints + params) from the enriched canonical catalog, registered in `FLAT_APIS` in `tools/codegen/generate.py`. The **returns-schemas are NOT taken from the catalog.** They are built from what `parse_nba_stats_result_sets` emits on one vendored real capture per endpoint: `tests/fixtures/{nba_stats,wnba_stats}/endpoints/<slug>.json`, trimmed copies of the private capture-sweep samples made by `tools/codegen/vendor_captures.py`, or a pilot capture listed in `gen_nba_stats.CAPTURE_OVERRIDES`. A multi-result-set payload becomes `kind: frames`. An endpoint the parser emits nothing for gets `unverified:` and no columns. `tests/codegen/test_stats_on3_schemas_match_parser.py` asserts that names, order and types match the parser on every committed capture. Live tests use the dedicated `@skip_if_no_nba_stats_live` gate (env `SDV_PY_NBA_STATS_LIVE=1`), NOT `SDV_PY_LIVE_TESTS` — stats.nba.com/stats.wnba.com hang on datacenter/cloud IPs, so they're excluded from CI and run only from a residential IP. Returns-table descriptions live in `manual_column_descriptions.yaml` and are back-filled by column name from the same sport's SDV R-package docs (`_r_col_desc`; there is no cross-sport fallback). The remaining un-authored columns of the `native/nba_stats` + `native/wnba_stats` buckets are a tracked follow-up, deferred from the coverage ratchet via `_DEFERRED_BUCKETS` in `tools/codegen/extract_residual_columns.py`. Each bucket is capped at its measured count, so a new blank column still fails. Param `default`/`example` values are mined from hoopR/wehoop roxygen **per league** (the catalog's `league_defaults`: hoopR for `nba_stats`, wehoop for `wnba_stats`; never the other league's entity id). A season argument gets the runtime transform `season_latest_with_data` iff hoopR (`nba_stats`) / wehoop (`wnba_stats`) gives that endpoint's season a default season (a call such as `year_to_season(most_recent_nba_season() - 1)`; an R `""`/`NULL` keeps the API default; there is no exemption list, since without a season the API sums every season): the latest season that has rows, at call time, re-dated by `_get` for the league, endpoint and season type (`nba_stats_runtime._FIRST_ROWS`: NBA from November, G League from January, Summer League from August with its own label, combine from June in any league, `drafthistory` a year from July; playoffs, i.e. `commonplayoffseries` or `SeasonType` `Playoffs`/`PlayIn`, from May for the NBA and G League; NBA `SeasonType` `All Star` from March, the G League having no All-Star rows; WNBA from June, its draft from May, its playoffs from October, its All-Star from August). A lockout or pandemic calendar needs an explicit `season`. stats.nba.com answers a missing required `Season` with an empty HTTP 500, which `_get` raises as `AssetFetchError`: it follows the error vocabulary (404 -> `NoDataError`, 400/422 -> `ValueError`, any other non-2xx, a blank or non-JSON body, or a dead connection -> `AssetFetchError`, retried first under `SDV_PY_NBA_STATS_RETRIES`). Only a 2xx empty object (or a 204/205) returns `{}`, and it warns `errors.EmptyResponseWarning` naming the URL and status.

```python
from sportsdataverse.nba import nba_stats

df      = nba_stats.nba_stats_leaguedashplayerstats(league_id="00")   # NBA
gleague = nba_stats.nba_stats_leaguedashplayerstats(league_id="20")   # G-League
summer  = nba_stats.nba_stats_leaguedashplayerstats(league_id="15")   # Summer League
career  = nba_stats.nba_stats_playercareerstats(player_id="2544")     # dict[str, DataFrame]

from sportsdataverse.wnba import wnba_stats
wdf = wnba_stats.wnba_stats_leaguedashplayerstats()                    # WNBA
```

See Also: [`nba_api`](https://github.com/swar/nba_api), [`hoopR`](https://hoopR.sportsdataverse.org), [`wehoop`](https://wehoop.sportsdataverse.org).

### Hockey — HockeyTech multi-league (PWHL + 19 minor/junior) (0.0.72+)

The HockeyTech/LeagueStat feed (one query-dispatched endpoint behind the PWHL
and ~20 minor/junior league sites) is wired as **one shared core + N
registry-driven league families**:

- `sportsdataverse/hockeytech/` — the core: `_client.py` (JSONP-stripping HTTP
  chokepoint `hockeytech_api`), `_leagues.py` (the `LEAGUES` registry +
  `resolve_season_id`), `_family.py` (`build_family(league)` mints the 13 public
  callables), `_parsers.py`, `_analytics.py`.
- **The registry is the whole surface.** `build_family("echl")` returns
  `echl_schedule`, `echl_pbp`, `echl_standings`, `echl_teams`,
  `echl_team_roster`, `echl_player_stats`, `echl_leaders`, `echl_game_summary`,
  `echl_game_shifts`, `echl_player_toi`, `echl_game_corsi`, `echl_season_id`,
  `most_recent_echl_season`. Adding a league is a `LEAGUES` entry + a short
  `sportsdataverse/hockey/<lg>/__init__.py` (copy `hockey/echl/__init__.py`: it calls `build_family`) + 3 wiring
  lines (the league in `tools/codegen/generate.py`'s `_HOCKEYTECH_MODULE_LEAGUES`,
  which renders the generated `hockey/__init__.py`; the top-level `__init__.py`
  wildcard; and the `_MOVED` back-compat entry). **No new parser code** — see below.
- **20 leagues wired (all live-verified 2026-07-12):** `pwhl` (flagship, top-level
  `sportsdataverse.pwhl` with a richer surface), `ahl`, `ohl`, `whl`, `qmjhl`, and
  the 15 promoted 2026-07-12 — `echl`, `sphl`, `chl`, `ushl`, `bchl`, `ajhl`,
  `sjhl`, `ojhl`, `cchl`, `gojhl`, `mhl`, `nojhl`, `vijhl`, `kijhl`, `mjhl`.

```python
import sportsdataverse as sdv
sdv.echl_schedule(season=2026)             # flat namespace, one row per game
sdv.ushl_standings(season=2025)            # one row per team
from sportsdataverse.hockey.bchl import bchl_pbp   # per-league module
```

- **One parser fits every league.** `seasons` and `scorebar` row schemas are
  byte-identical across all 20 (verified sweep); that uniformity is why one
  `_parsers.py` drives every family and why the offline league-family tests reuse
  the committed `pwhl_*` fixtures for all leagues.
- **`league_id` = the standings query param**, not the scorebar row field (they
  disagree — a scorebar row's `league_id` is a different namespace). Every
  single-league client uses `league_id=1`; the CHL-cluster majors keep curated
  ids (ahl=4, whl=7, qmjhl=6).
- **`pbp_style`** (`hockeytech_a` / `hockeytech_b`) is a payload-dialect label
  that no code reads for canvas purposes: `parse_pbp` sends both to the same
  parser, so it changes neither parsing nor coordinates. Every league ships
  `x_coord`/`y_coord` on one **600×300 canvas, top-left origin, center ice at
  (300,150)**; the 2026-10-08 `gameCenterPlayByPlay` probe of PWHL, AHL, OHL and
  ECHL found no x > 600 or y > 300, and PWHL and OHL share one faceoff-dot grid.
  There is no 850×400 canvas. New leagues default to `_b`.
- **Per-league PBP caveats:** `ushl` gamecenter ships goals/penalties/goalie
  changes only (no coordinates); `mjhl` (probed 2026-10-05) is the same: its
  `gameCenterPlayByPlay` returns goals/penalties/goalie changes only (no
  coordinates), shifts return a valid envelope, and only `gc/gamesummary` is
  denied — the plain-text HTTP-200 `Feed type access denied.`, which
  `hockeytech_api` returns as `{}`, so `mjhl_game_summary` gives empty event
  frames (plus the `game_id` stub row) and `mjhl_pbp` returns plays without
  game metadata. Every other unusable reply (non-2xx, an empty/unparseable body
  such as a bad key's `Invalid key.`, an `Undefined Tab`/`InvalidView`
  sentinel) raises `AssetFetchError`; a 404 raises `NoDataError`.
- **Keys are per-league and public** (shipped in each site's JS); no shared master
  key. They rotate by *addition* — old generations keep working. Override any
  league's key with env `SDV_<LEAGUE>_API_KEY` (wins for every view). PWHL's
  `gameCenterPlayByPlay` historically needed a distinct key (`_PBP_KEY_OVERRIDES`).
- **Envelope gotchas** live in `_client._strip_jsonp`: `modulekit` →
  `{"SiteKit":…}`, `gc` → `{"GC":…}` and selects the view with **`tab=` not
  `view=`**, `statviewfeed` → bare-paren JSONP. Errors are HTTP 200 with an
  error-in-body sentinel — check bodies, not status.
- Full API reference + the live/dead + schema accounting: the maintainers' private reference
  notes (`hockeytech.openapi.yaml` mirrored to `sdv-swagger/`).
- **SIHF lives beside them, not among them.** `sportsdataverse.hockey.sihf` (Swiss leagues,
  `data.sihf.ch`) is a codegen flat-API family (`sihf_api_web`), not a `LEAGUES` entry.
  Codegen nests it through `generate._NESTED_HOMES`, because `leagues.yaml` (ESPN) has no
  `sihf` and it never had a top-level `_MOVED` alias. `sihf_standings` always sends
  `ContentType` (`venue="All"`): without it SIHF answers the away-games table.
- **The European leagues nest the same way** (`generate._EURO_HOCKEY_HOMES` -> `_NESTED_HOMES`):
  `sportsdataverse.hockey.<lg>` for `icehl`, `eihl`, `metal`, `elh`, `liiga`, `shl`, `ha`, `nl`,
  `magnus`, `khl`, `vhl`. DEL's docs prefix is `del` but its package is `hockey.del_`: `del` is a
  Python keyword, so `import sportsdataverse.hockey.del` would not parse. Every runtime leaves
  at least 1 s from one answer to the next request to a host through `hockey/euro_hockey_runtime.py`, and takes the season as the
  END year, mapping it to the provider's key at the boundary.
- **The international basketball families nest the same way** (`generate._BASKETBALL_HOMES` ->
  `_NESTED_HOMES`): `sportsdataverse.basketball.<home>`. `basketball/` is a generated container (like
  `hockey/`), so its `__init__.py` is never hand-edited. A home is a short provider-family name, not
  always a league: `genius` and `atrium` serve many competitions, `scb` serves BBL and DBBL, `bnxt` is the
  Sportpress family, `dbl` the Sportality one, `plg` the P. LEAGUE+ pair. Requests are spaced at least 1 s
  through `basketball/basketball_runtime.py` (a throttled `SESSION`; `SpacedSession` for a provider that needs
  longer: ABA and hunbasket 2 s, EuroLeague 4 s). A `PoliteSession` uses the proxy in `SDV_PY_PROXY` when it is set, and
  `GENIUS_PROXY` / `CBA_PROXY` win for their readers; a proxy URL is never logged; the season is the END year at the
  public API and each runtime maps it to the provider's key.

### MBB / WBB / CFB / college baseball — stats.ncaa.org families (0.0.72+)

- **`ncaa_mbb_*` / `ncaa_wbb_*`** (16 public functions per league) are the
  bigballR/wbigballR port — R-oracle golden-master parity against real
  stats.ncaa.org fixtures (schedules, rosters, box scores, pbp, lineups,
  on/off). The `mbb_ncaa_*` / `wbb_ncaa_*` module family underneath is the
  ported NCAA computational engine (fetch → pbp parse → lineups → stints →
  possessions → strength), including stint validation + self-healing.
- **CFB**: `cfb_ncaa_pbp` (graduated parser) + `cfb_ncaa_box` cover
  stats.ncaa.org football pbp, box, drives, and officials.
- **College baseball / softball**: `sportsdataverse.baseball`
  (`college_baseball/`, `college_softball/`) parses stats.ncaa.org pbp and
  ships run-expectancy helpers.
- stats.ncaa.org transport gotchas (rate rotation, bm-verify solve proof,
  Playwright fallback) live in the shared NCAA fetch layer — reuse it; don't
  hand-roll requests against stats.ncaa.org.

### NBA / WNBA — read-through raw JSON store (0.0.72+)

Per-game stats.nba.com fetches in the possessions / season-compile path route
through `_through_raw_store` (`nba/nba_possessions.py`): with the store unset
(and read-only off) it is exactly `fetch()`; with a store root set, payloads persist as JSON and
re-reads hit disk before the network. WNBA engine fetchers route through the
same store.

- **Env/args**: generic root `SDV_PY_NBA_RAW_JSON_DIR`; per-endpoint
  `SDV_PY_NBA_RAW_JSON_DIR_{ENDPOINT}` (upper-cased slug, beats the generic);
  `SDV_PY_NBA_RAW_JSON_READONLY` for read-only (on for `1`/`true`/`yes` only; `0`/`false`
  stay off). Explicit
  `raw_store_dir` / `raw_store_readonly` args beat env; `""` force-disables.
- **`readonly` means OFFLINE — no writes AND no fetches** (0.1.1 BREAKING).
  A hit is served from the store; a miss raises `errors.RawStoreMissError`
  naming the endpoint + game id, and with NO store root (unset or `""`) every fetch raises
  (it used to fall through to `fetch()`). It used to suppress only the persist, so a
  partially-captured store completed itself over the network and an "offline"
  build was neither offline nor reproducible. Per-game compile loops catch and
  skip, so an uncaptured game is now a visible log line. URL store roots keep
  their own contract (offline by construction; a miss returns `{}` so a
  partial tree still compiles).
- **Season dirs use the league-aware END-year convention** (0.0.72 BREAKING:
  `compile_nba_season(2024)` = 2023-24; external callers passing a start year
  must add 1).
- The store **never persists an empty `{}` payload**, and
  `nba_player_positions` dedups to one row per `player_id`.

### Release utilities — `sportsdataverse.release` (0.0.72+)

Port of the `sportsdataversedata` R package: GitHub-release asset
publish/download helpers plus a pure-Python **byte-parity RDS writer**
(`_rds.py`). csv.gz outputs are opt-in only. Use these instead of ad-hoc
`gh release upload` scripting in Python producers.

### sdv-docs MCP server (`sdv_docs/`)

- **Never import `sportsdataverse` from `sdv_docs/`.** That import loads every league (4-12 s,
  ~320 MB); a bare server is ~1.5 s / ~70 MB. A test guards it. Console script: `sdv-docs`
  (`sdv_docs/server.py`); install extra: `sportsdataverse[mcp]` (Python ≥ 3.10).
- **Builder:** `tools/codegen/build_docs_index.py`. `uv run python tools/codegen/build_docs_index.py
  [--out DIR]` is the online build (codegen model + sdv-swagger specs + R pkgdown `llms.txt`);
  `--offline` skips the network inputs. Output: `sdv_docs_v1.sqlite` (local use, retrieval gate),
  `sdv_docs_v1.sqlite.gz` (the release asset) and `manifest_v1.json` (sha256 + size of the gz,
  `db_sha256` + `db_size` of the plain file). The build fails when more than 2% of an R package's
  pkgdown index aliases go unparsed: a pkgdown layout change, not a reason to raise the threshold.
  It also writes `field_descriptions.parquet` (a row per function and returned column), the file
  `load_field_descriptions()` reads. Its schema and URL live in `sportsdataverse/discover.py`.
- **Schema version:** bump `SCHEMA_VERSION` in `sdv_docs/schema.py` on any breaking table or column
  change. It is part of the asset names (`sdv_docs_v{N}.sqlite`, released as `sdv_docs_v{N}.sqlite.gz`).
  Also update the hard-coded names in `docs-index.yml`: `sdv_docs_v1.sqlite.gz` / `manifest_v1.json`
  (artifact path and publish step) and `sdv_docs_v1.sqlite` (the `SDV_DOCS_RETRIEVAL_DB` path).
  `--clobber` never deletes old assets, so the v{N-1} pair stays on the release, frozen: old clients
  keep working on a stale index.
- **Retrieval gate:** `tests/sdv_docs/retrieval.yaml` (30 cases; `top: K` checks a case against the
  first K results only, for ranking) runs only when
  `SDV_DOCS_RETRIEVAL_DB` points at a full build: `SDV_DOCS_RETRIEVAL_DB=build/docs-index/sdv_docs_v1.sqlite
  uv run pytest tests/sdv_docs/test_retrieval.py`. Unset = skipped. CI sets it in `docs-index.yml`,
  which also runs on pull requests (build and gate only; publishing is main-only).
- **Not drift-gated.** The index is a build artifact published to the rolling `docs-index` release
  by `docs-index.yml` (read-only build job, separate write-permission publish job); it is never
  committed. Its inputs (codegen model, schemas, docstrings) already are drift-gated.
- `SDV_DOCS_DB=<file>` overrides the cache and never downloads. Adding or changing the `mcp` extra
  re-locks `uv.lock`; commit the bump deliberately.

### PFF — Developer API (`api.pff.com`, current) vs Premium (`premium.pff.com`, LEGACY)

- **Current: `pff_api_*`** (`sportsdataverse/nfl/pff_api.py`, GENERATED by
  `tools/codegen/gen_pff_api.py` from PFF's OWN OpenAPI spec (`pff-developer.openapi.json`, read from
  `$SDV_REFS_REPO`) + its live captures). One wrapper per PFF
  `operationId` (`pff_api_team_stats` == `restish pff team-stats`). Runtime
  `nfl/pff_api_runtime.py`: bearer key from an `Authorization` in `headers=` > `api_key=` >
  `SDV_PY_PFF_API_KEY` > `PFF_API_KEY`; 400/422 -> `ValueError`, 404 -> `NoDataError`,
  401/403/429/5xx or a non-object 200 -> `AssetFetchError` (403 = entitlement, never retried);
  `cache_ttl=0` always (the response cache keys ignore Authorization). A `restricted` list (columns
  withheld by entitlement) -> `UserWarning` + partial body; `strict=True` / `SDV_PY_PFF_STRICT=1`
  raises instead — pipelines must use strict.
- **`/v1` query keys are the spec's exact names — snake_case.** api.pff.com SILENTLY IGNORES
  camelCase `franchiseId`/`gameId` (returns the whole leaderboard); `test_gen_pff_api.py` locks
  it. `/v2/{league}` uses camelCase query keys (`weekGroup`, `weekIds`, `weekTo`) and `league` is a
  PATH param (a flat-API `{league}` token needed the `_sub_slugs` empty-slug fix in generate.py).
- `/v2` bodies parse with `parse_pff_v2_table` (types from the body's own `columns`; second table
  `teamTotals` on rushing-direction). The `restricted` block beside a `/v1` envelope is metadata —
  `parse_pff_report`/`parse_pff_player_detail` skip it.
- **LEGACY: `pff_*` / `pff_<league>_*`** (`pff_core.py` from `gen_pff.py`, cookie-auth
  `pff_runtime.py`). Every summary starts `LEGACY (...)`; keep them working, don't extend them.
- Public fixtures for `pff_api` are PFF's OWN published spec examples
  (`tests/fixtures/pff_api/`), never our captures. Live tests: `SDV_PY_PFF_LIVE=1` + a key.
- Regenerate: `SDV_REFS_REPO=<path> uv run python tools/codegen/gen_pff_api.py` then
  `generate.py`. Budget: 100 reads/min per ACCOUNT, shared with the pff-*-raw scrapers.

### HTTP / retry layer

All **payload HTTP** goes through `sportsdataverse.dl_utils.download()` — the
JSON-fetching wrapper layer (ESPN, MLB, NHL, NFL.com, HockeyTech, stats.ncaa.org)
and every hand-rolled `requests` call. It is iterative and re-raises the most recent
exception when the retry budget is exhausted. It raises `NoDataError` on a 404 (and ESPN's 200-with-`code:404`)
and re-raises a connection error, but after the status-retry budget for
403/408/429/5xx it **returns the last response** — so never call `.json()` on its
result directly. Read JSON through `_codegen_runtime._download_json(download, url)`
(or `_get`), which applies the error vocabulary below through `_check_status`,
`_json_body` and `_transport_errors`; HTML/text sites use `_text_body` / `_check_response`.

**Exception — remote columnar reads.** `_fetch_release_parquet()` in
`_codegen_runtime.py` never routes the asset's bytes through `download()`:
`_release_bytes` reads the whole body with `urllib` (timeout `SDV_PY_HTTP_TIMEOUT`,
default 30 s) into a `BytesIO`, and pyarrow parses that buffer. Two variants share that one implementation:
`_fetch_release_parquet` **raises** `NoDataError` when an asset is absent (used by
the hand-written `nfl_loaders.py`, `cfb_loaders_extra.py` and `_crosswalk_basketball_sources.py`,
where a missing season is an error), and `_read_release_parquet` returns **`None`** instead (used
by about 300 generated call sites, where a season gap is routine). Only "absent"
differs — a failed fetch raises `AssetFetchError` from both, so the wrapper can
never soften a rate limit into an empty frame. This is
deliberate and measured, not an oversight: it is the read polars' own URL path makes
(`urlopen` + `BytesIO`), while a trip through `download()` holds an extra `requests`
copy of the compressed asset. On the 59 MB
`play_by_play_2025.parquet` the `download()` variant cost **+7% peak RSS and +75% wall**
(1010 MB / 6.0s → 1081 MB / 10.5s; the extra copy explains the RSS, while the wall cost
was measured, not traced to a cause); temp-file and zero-copy `pa.py_buffer` variants
were no better. `download()` is still used there to **classify** a failed read — a
404 becomes `NoDataError` (skip the season), any other non-200 becomes
`AssetFetchError` (surface it), so a fetch that FAILED is never recorded as a
season that is EMPTY. Don't "fix" this to route the bytes through `download()`;
`tests/codegen/test_runtime_release.py::test_success_path_never_calls_the_transport`
guards it. See issue #397.

### Error vocabulary (0.2.0)

`NoDataError` means the fetch **succeeded** and the answer is "nothing here" — a
404 from any host, or ESPN's 200-with-`code:404` body. `AssetFetchError` means the
fetch **failed** and the answer is **unknown** — a 403, a rate limit, an exhausted
retry budget. Never collapse the two: a failed fetch recorded as an empty season
is silent data loss, and a test asserts neither is a subclass of the other.

Repo-wide, a **400 / 422** is `ValueError` (the request itself is wrong; retrying cannot
help), naming host, path and status. The runtime getters share this classification via
`_codegen_runtime._check_status` / `_json_body` / `_json_text` / `_transport_errors`.

`NoESPNDataError` remains a true alias of `NoDataError` (the error was named when
it was ESPN-only, but `download()` raises it for any 404, release assets
included). A test asserts they are the same object, so existing
`except NoESPNDataError` keeps catching. Prefer `NoDataError` in new code.

When a loader reads an optional upstream asset, decide deliberately which of the
two a missing file is — and never let a 403 take the "absent" branch.

Helpers follow the same split. A helper that consumes a fetch catches
`NoDataError` only: `find_athlete` skips a 404 roster but raises on a 403, and
`nfl_players_crosswalk` returns zero rows for an absent players asset but raises
`AssetFetchError` on a failed fetch, because zero rows would null every id in a join.
A fallback to stale or degraded data on a failed fetch (the bundled crosswalk
when the release read fails, null provider ids when an enrichment source is down)
is allowed only with a warning that names the failure. A missing model
warns once per artifact and nulls its columns; `SDV_PY_MODELS_STRICT=1` (or
`enrich_nfl_pbp(strict=True)`) raises instead, for producers that must not publish nulls.

### Polars version

Constrained to `polars>=2.0,<3`; the lock resolves **2.2** on Python 3.11+ and **2.0** on 3.10. polars 1.x
is no longer supported, so code may use 2.0 API, but nothing added in 2.1 or 2.2 (it would break on 3.10). All seven `*_pbp.py` modules were migrated
from the 0.18 surface to 1.x in May 2026 (about 165 call sites) and made 2.0-safe in #719. A
0.18-style API in this codebase is a bug, not a style preference.

polars 2.0 behavior rules:

- `list.to_struct(fields=[...])`, with `fields` as a keyword. `upper_bound` and `n_field_strategy` are gone in 2.0.
- Pass `empty_as_null=` explicitly to every `explode()`. In 2.0 an empty list explodes to zero rows, not a null row.
- Never `.cast(pl.Date/pl.Datetime)` a String column (2.0 raises). Use `str.to_date()` / `str.to_datetime()`,
  or `sportsdataverse._temporal.as_date()` when the column's dtype depends on the loader.
- `is_in` needs compatible dtypes: an Int column against a float list (or the reverse) raises in 2.0. Fix the
  dtype at the boundary. pandas `json_normalize` -> `from_pandas` turns an int column with a gap into Float64 (use `_json_normalize`).
- `pl.concat(how="horizontal")` requires equal heights (`how="horizontal_extend"` pads).
- `pl.DataFrame()` has height 0 in 2.0, so `pl.DataFrame().with_columns(x=pl.lit(1))` is empty. Build the frame
  from its data instead.
- Lazy `collect()` runs the streaming engine by default in 2.0.
- `cut()`/`qcut()` are deprecated in 2.0; their `bin_*` replacements are available now that the floor is 2.0.
  Use them in new code. Existing `cut`/`qcut` call sites are a separate migration.
- `hash()` / `hash_rows()` values change between polars versions. Never persist them.
- `unpivot(variable_name=, value_name=)` raises in 2.0 when a melted column already has that name (the
  upgrade guide does not mention it). Use names no input column can take, such as `value_name="__value"`.
- Never hand a GitHub release URL to polars' own reader (`pl.read_parquet(url)`, `scan_parquet`,
  `read_parquet_schema`). In 2.0 it requests the footer with a suffix range, and the release CDN answers
  HTTP 501. Read with `use_pyarrow=True`, as `_fetch_release_parquet` does. For a footer-only schema, pass
  an fsspec file: `pl.read_parquet_schema(fsspec.open(url, "rb").open())`.
- polars 2.0 loads an Arrow extension type it does not know as an `Extension` column, which `.str`, `==`
  and `cast` all reject. R writes `glue` and other classed vectors as `arrow.r.vctrs`; `sportsdataverse/__init__.py`
  registers that one as storage. Register any other foreign extension the same way, never per call site.

Use the modern API surface:

| Use this | Don't use this (0.18 era) |
|---|---|
| `df.group_by("col")` | `df.groupby("col")` |
| `df.with_row_index("name")` | `df.with_row_count("name")` |
| `expr.map_elements(f, return_dtype=...)` | `expr.apply(f)` |
| `pl.struct(*cols)` | `pl.struct([cols])` |
| `pl.read_csv(schema_overrides=)` | `pl.read_csv(dtypes=)` |
| `Series.scatter()` | `Series.set_at_idx()` |
| `pl.len()` | `pl.count()` |
| `df.join(..., how="full", coalesce=True)` | `df.join(..., how="outer")` |
| `s.cum_sum()` | `s.cumsum()` |
| `s.shift(n=k, fill_value=v)` | `s.shift_and_fill(periods=k, fill_value=v)` |
| `s.str.strip_chars()` | `s.str.strip()` |
| `s.str.len_chars()` | `s.str.n_chars()` |

- **Boolean masks on polars expressions** use `pl.col("col") == True` /
  `pl.col("col") == False` explicitly (NOT `pl.col("col")` / `~pl.col("col")`).
  Ruff's `E712` is suppressed in `pyproject.toml` for this reason. The
  explicit form is more readable when the column itself is also a polars
  expression and avoids surprises around null handling.

- **Polars/Rust regex has no lookaround support.** `(?=...)`, `(?!...)`,
  `(?<=...)`, `(?<!...)` raise `ComputeError`. To stop a capture at a
  stopword without lookahead, use the **inline case-flag toggle**:
  `(?i)prefix(?-i: NAMES)`. The `(?-i:...)` group disables case-insensitivity
  for the captured names so lowercase narrative tails (`for`, `at`,
  `return`, `and`, etc.) cannot be folded into a captured proper noun.
  Example (extract a player name after "sacked by"):

  ```python
  pl.col("cleaned_text").str.extract(
      r"(?i)sacked by(?-i: ([A-Z][\w'\.\-]+(?:\s+[A-Z][\w'\.\-]+)?))", 1
  )
  ```

### Type hints

New modules MUST be fully typed (params + returns). Append the module path to
the `[tool.mypy] files` ratchet in `pyproject.toml`. Legacy modules remain
un-typed and stay out of the gate's `files` scope until cleaned.

### Test gating

Live-API tests use `@skip_if_no_live` from `tests/conftest.py` and run only
when `SDV_PY_LIVE_TESTS=1` is set. `live-tests.yml` sets it on manual runs (a
`workflow_dispatch` with `live_tests=false` opts out), never on PRs, and the nightly
`live-tests-cron.yml` always sets it. A live test that hits a
timeout, dropped connection or 429/5xx skips instead of failing (`tests/conftest.py`
hook), so keep gated tests resilient to everything else.

**`stats.nba.com` / `stats.wnba.com` exception (`skip_if_no_nba_stats_live`):**
those hosts hang on datacenter / cloud IPs (the TLS/JA3 fingerprint block
compounds with IP reputation — the request silently stalls rather than failing
fast), so their live tests would hang CI even with `SDV_PY_LIVE_TESTS=1`. The
`nba_stats` / `wnba_stats` live tests therefore use a SEPARATE gate
`@skip_if_no_nba_stats_live` (env `SDV_PY_NBA_STATS_LIVE=1`) that NO workflow
sets — they run only when a contributor explicitly enables them from a
residential IP. Do NOT put new `nba_stats`/`wnba_stats` live tests on the
generic `skip_if_no_live`.

### ID column types (join keys / player & team IDs)

Player / athlete / team IDs are **join keys**, and a join is only as correct as
the dtype agreement on both sides. Pin the type early and keep it consistent
across the whole pipeline:

- **Pick one canonical dtype per id and never silently flip it.** ESPN ships
  athlete / team IDs as both ints and numeric strings depending on the endpoint
  (`participants[]` vs the `playerHash` sidecar vs a `$ref` payload). Decide the
  id's dtype at the boundary and cast there — don't let two code paths feed the
  same column as `Int64` in one frame and `Utf8` in another.
- **Beware the `id -> Utf8` "paper-over" cast.** Casting an Int/Float id to
  string to make a join line up is a latent-bug factory: a float-origin id
  stringifies as `"123.0"` (not `"123"`), and zero-padded source ids lose/gain
  leading zeros. If you must stringify, cast the *raw* integer
  (`pl.col("id").cast(pl.Int64).cast(pl.Utf8)`), never a float, and assert the
  result on both sides before joining.
- **Assert dtype agreement on join keys.** Before a `.join(...)` on an id,
  confirm `left.schema[key] == right.schema[key]`. The roster-backed
  `{type}_player_id` join (cfb) and any crosswalk join are the high-risk spots —
  a dtype mismatch surfaces only as wrong/empty matches at test time.
- **Match names case-insensitively unless case is load-bearing.** Player-name
  reconciliation (roster joins, alias tables, narrative extraction) should fold
  case rather than require an exact match. For polars/Rust regex use the inline
  case toggle `(?i)...` (lookaround is unsupported — see "Polars version" above).

**The rule that shipped.** The ESPN, NHL and HockeyTech parsers emit every `id` / `*_id`
column as `Int64` at the parser boundary; `*_ids` list columns are not ids. All three go through
`_codegen_runtime._cast_ids_int64`, by family:

- ESPN: `_common_espn_parsers._ids_int64`, which skips the text-by-design ids in `_TEXT_IDS` (`now_id`).
  The soccer and cricket parsers (`soccer_espn_parsers`, `cricket_espn_parsers`) apply it in their `_out`.
- NHL, HockeyTech and the ESPN golf leaderboard: `_codegen_runtime._cast_id_columns`, whose `text_ids` argument
  names the text ids (NHL stats-rest `formatted_season_id` and the country `id`).

`_codegen_runtime._pandas_ids` keeps the ids nullable `Int64` (or `int64[pyarrow]` for the Arrow-backed
frames) when `return_as_pandas=True`. A column holding a value that is not an integer is refused, not
forced: the column keeps its dtype and every row, and the parser warns `SchemaDriftWarning` naming it.
Not yet covered: the hand-written helpers that still pin Utf8 ids, so cast before joining across those.
The release loaders (`load_pwhl_*`, `load_<lg>_rosters`, `load_<lg>_game_rosters`, ...) keep the dtypes their
files were published with. A String id (`athlete_id` in the ESPN rosters, `game_id` in most game rosters, the
PWHL schedule / pbp ids) must be cast with `.cast(pl.Int64)` before joining live parser output, or the join
raises `SchemaError`; an Int32 id joins an Int64 one as it is.
Producers that store or republish parser frames deploy before their consumers. They cast ids to Int64 (not String)
and rewrite the stored history in one pass. For the `pyreadr` RDS write, only the id columns are cast: to nullable
Int32 when every id fits in 32 bits (R integer, NA kept), otherwise to float64 (R double) (`_rds.write_rds` handles
flat frames only, not the nested ESPN schedule columns).

### Lint and format

ruff is both linter and formatter. `line-length = 120` and `line-ending = "lf"` in
`pyproject.toml`; invoke it as `uv run ruff check sportsdataverse/` and
`uv run ruff format`. Only ruff's default rules plus `BLE001` are enabled (`[tool.ruff.lint]`):
import order is NOT enforced. The standalone isort hook was removed in 0.0.51 because a re-sort
breaks the load-bearing import order in `sportsdataverse/__init__.py` (its `# isort: off` block),
and the `I` rules stay off for the same reason.

### Module naming

| Surface | Module | Public name |
|---|---|---|
| ESPN cross-league wrapper (generated) | `<league>/<prefix>_espn_ext.py` | `espn_<prefix>_<short>` |
| Flat/native API family (generated) | `<league>/<stem>.py` | `<stem>_<slug>` |
| Dataset loader | `<league>/<lg>_loaders.py` | `load_<lg>_<dataset>` |
| Parser | `<surface>_parsers.py` | `parse_<surface>_<slug>` |
| Runtime getter | `<stem>_runtime.py` | `_get` (private) |
| Hand-written scrape | `<league>/<lg>_<dataset>.py` | `espn_<lg>_<dataset>` |

### Test conventions

One `tests/<pkg>/` subdir per source package; parser tests are payload-agnostic and
assert against committed fixtures; live tests carry `@skip_if_no_live`
(`SDV_PY_LIVE_TESTS=1`), and `nba_stats` / `wnba_stats` carry
`@skip_if_no_nba_stats_live` (`SDV_PY_NBA_STATS_LIVE=1`) instead. Warnings are errors
(`pytest.ini`): a test that exercises a warning path asserts it with
`pytest.warns(..., match=...)`, and one that trips a warning incidentally filters exactly
that message with a comment naming the test that asserts it. Fix a warning from our own
code at the source; never blanket-ignore a category.

## Common Pitfalls

- **Statcast parsers must be validated against REAL captures, not synthetic
  fixtures.** Three Savant parsers shipped wrong because their hand-written
  fixtures didn't match live payloads: the gamefeed `/gf` has no top-level
  `events` key (pitches live under `team_home`/`team_away`); the player page's
  `serverVals` has no `rows` key (it's a multi-table object — use a named
  `section`); and CSV leaderboards need the content-type-aware
  `mlb_statcast_runtime._get` (the JSON-only getter returns `{}`). When adding a
  Savant endpoint, capture a real response and assert against it.

- **Regenerate generated docs before pushing, or CI fails on drift.** If a
  change touched endpoint YAML, schemas, docstrings, loaders, or wrappers, the
  generated reference subtree under `docs/docs/` is stale until you run
  `uv run python tools/codegen/generate.py`. The `--check` drift gate runs in CI
  and the `sdv-codegen` pre-commit hook, so an un-regenerated tree turns a
  green-locally change red in CI. Fold regeneration into the pre-push checklist.
  Related: do NOT clean up / delete a
  branch until the PR `state` is `MERGED` — a premature cleanup stranded work in
  a past session.

- **Don't dump large outputs into a reply — redirect, then hand back a read
  command.** A single response that pastes a multi-MB log, a full data dump, or
  a whole file can blow the output-token limit and truncate the entire turn
  (this has killed long sessions outright). Instead: redirect the big output to a
  file, summarize the salient lines in the reply, and **give a copy-pasteable
  command to read the full output live at that path** — e.g.
  `cat c:/path/to/output.output` (or `tail -f c:/path/to/output.output` to
  stream a still-running job). The context-mode tooling already nudges this
  (write artifacts to files, return the path + a one-line description); this
  makes it the durable default for ordinary work too.

- **`cfb_play_participants` sidecar gaps are now (mostly) backfilled.**
  ESPN's `cdn.espn.com/.../playbyplay` sidecar omits ~6 athletes per game
  on average (split-sack secondary participants, lateral returners, etc.).
  The module's default `resolve_missing=True` fetches each missing
  athlete's `$ref` URL one-by-one (capped at 50/game via
  `resolve_missing_max`) before the per-play pivot. A narrow regex
  fallback against `cleaned_text` is still retained inside
  `cfb_pbp.__add_player_cols` for `sack_player_name2`,
  `fg_block_player_name`, `punt_block_player_name`, and
  `interception_player_name` — those four are documented sidecar
  blind spots. Don't add new regex extraction; extend the participants
  module instead.

- **Model lineage: cite a tracked fitting script.** Every bundled booster and fitted constant is
  registered in `docs/docs/architecture/model-lineage.md` (one row per `.ubj`, plus the known-gap table of
  cited scripts that are lost or only on the maintainer's disk). Put a new fitter under `tools/fit_<what>.py`,
  never the gitignored `dev/`, and label a seeded value as seeded. `tests/test_model_lineage.py` fails on a
  cited script that is neither tracked nor in the gap table, and on a booster without a row.
- **Model lifecycle: ledger fields and the retire rule.** Every `tools/models/model_ledger.json` row carries
  `baseline`, `primary_metric`, `adoption_margin`, `status` and `lifecycle_note`. Fill them from committed evidence
  only. A field with no evidence stays null and the note gives the reason; never type a number the evidence does not
  state. `retire.py --check-ledger` (run by `tests/tools/test_model_lifecycle.py`) enforces this. After each completed
  season past a model's holdout, score it once against its baseline with `tools/models/lifecycle/retire.py`. Only the
  owner sets `status: retired`. A `baseline_tied` row (ties its baseline by construction) gets the margin trigger only;
  a row's `reserved_seasons` are never scored. Season sims also get `coverage.py`, refit-per-season models get
  `signs.py`. Rules:
  `docs/docs/architecture/model-lineage.md#lifecycle-baseline-retire-rule-coverage-sign-stability`.
- **Cache invalidation when modifying loaders.** The `@cached_loader`
  decorator hashes `(qualified_name, args, sorted_kwargs)` — it does NOT
  hash the URL or function body. If you change a loader's URL or
  resource path without renaming the function, callers will see stale
  data until they call `clear_cache()`. During development against a
  cached loader, prefer `update_config(cache_mode="off")` or
  `clear_cache()` between runs to avoid debugging phantom data.
- **Don't add new per-type NFL loaders.** The 11 per-type wrappers
  (`load_nfl_ngs_passing` / `_rushing` / `_receiving` and the eight
  per-type/per-summary `load_nfl_pfr_*`) are removed in 0.2.0. Extend the
  unified `load_nfl_nextgen_stats(stat_type=)` /
  `load_nfl_pfr_advstats(stat_type=, summary_level=)` functions instead.
- **`load_nfl_ff_rankings`: `kind=` vs `type=`.** Both work and resolve
  to the same parameter — `kind` is preferred internally because `type`
  shadows the builtin. nflreadpy uses `type=`, so we accept both for
  parity. Pass exactly one.
- **Polars/Rust regex has no lookaround support** (`(?=...)`, `(?!...)`,
  `(?<=...)`, `(?<!...)` raise `ComputeError`). Use the inline
  case-flag toggle `(?i)prefix(?-i: NAMES)` to stop a capture at a
  stopword without lookahead. See the example in the "Polars version"
  table above.
- **`docs/` is the Docusaurus site.** Internal working notes (specs,
  reconciliation maps, scratchpads, etc.) live in the gitignored `dev/`
  directory — NOT under `docs/` and NOT at the repo root. `dev/` is in
  `.gitignore` precisely because those files are working notes; if a doc
  graduates to contributor-visible, move it to the repo root and add it
  to git.
- **`requirements.txt`, `requirements-dev.txt`, and `setup.py` are all
  deleted as of May 2026.** All packaging metadata lives in
  `pyproject.toml` under PEP 621 `[project]`. The build path is
  `python -m build` (PEP 517); don't reintroduce `setup.py`, and don't
  add a `requirements*.txt`.
- **The 0.36-live branch is intentionally divergent.** Don't merge it
  wholesale into main — it's pandas-flavored and would undo the polars
  migration. Cherry-pick semantic fixes via translation; the
  reconciliation notes live in `dev/` (untracked).
  The May 2026 reconciliation already ported the bulk of the CFB pbp
  fixes (yardage, kneel-downs, half edges, WP, penalty-on-kickoff, etc.).
- **`pkg_resources` is removed in setuptools 81+.** `cfb_pbp.py` and
  `nfl_pbp.py` already migrated to `importlib.resources.files()`. Don't
  reintroduce `from pkg_resources import resource_filename`. If the
  `pkg_resources` API-deprecation `UserWarning` surfaces from a
  transitive dep, the noise is filtered in `pytest.ini`'s
  `filterwarnings`; investigate before suppressing further.
- **`psutil` is optional in `decorators.py`.** It's imported lazily so
  the package still imports cleanly when `psutil` isn't installed.
  Don't promote it to a hard runtime dep without a deliberate decision.
- **Polars literal-from-numpy does not auto-broadcast (since 1.x).** Use
  `pl.lit(np_array).first()` to extract a scalar, or pass a Python value
  directly.
- **ESPN injuries come from the LEAGUE endpoint, never the game summary.**
  The per-game `summary` payload has an `injuries` key that is present and
  always `[]` — a producer stage built on it runs green forever and emits zero
  rows (this is why the `espn_cfb_injuries` release tag sat at zero assets
  while a correctly-wired daily stage ran). The real records come from
  `espn_{league}_injuries()`, which takes no arguments and returns every team
  in one request. It reports CURRENT STATE ONLY, so history exists only if it
  is snapshotted: `sportsdataverse.espn_snapshots.espn_injuries_snapshot()`
  stamps every row with `as_of_date` for append-only collection. Also note
  ESPN omits `athlete.id` from that payload entirely — the athlete id is
  recovered from the player-card link, so do not "simplify" it to a direct
  key read.

- **conda lockstep.** `recipe/meta.yaml` mirrors `[project.dependencies]` by hand.
  A dependency bump in `pyproject.toml` that is not mirrored there turns
  `.github/workflows/conda-build.yml` red on the next PR touching either file.
  Bump both in the same commit.

## Documentation Maintenance

- The Docusaurus site lives under `docs/`. The per-league reference subtree
  (`docs/docs/<sport>/index.md`, `<sport>/reference/*.md`, `_category_.json`,
  and `reference/parameters.md`) is **generated** from endpoint metadata by
  `python tools/codegen/generate.py --docs` — never hand-edit those. Conceptual
  pages OUTSIDE the generated league/`reference/` dirs (`intro.md`,
  `quality-of-life.md`, `architecture/`, `parsers/`) ARE hand-authored and are
  preserved across regeneration.
- Internal working notes (specs, reconciliation maps, scratchpads) live
  in `dev/`, which is gitignored. Promote a doc to the repo root only if
  it becomes contributor-visible reference material.
- `CONTRIBUTING.md` is the canonical contributor onboarding file (covers
  uv, conda, lint/typecheck, dep-bumping flow).
- `README.md` has Standard pip / Modern uv / Development install paths plus the
  runtime notes (Python 3.10-3.14, polars 2.x, NFL cache). There is no Conda
  section in the README; the recipe lives in `recipe/`.
- `recipe/meta.yaml` + `recipe/README.md` ship the conda-build recipe and
  document the conda-forge feedstock submission flow. The local-source
  build (`conda build recipe/`) reads metadata from `pyproject.toml`
  through the PEP 517 path; the conda-forge variant pins to a PyPI sdist
  via `url:` + `sha256:`.

## Docstring conventions for new functions

Every public callable (function / class / method that doesn't start with
underscore) ships a Google-style docstring with `Args:` / `Returns:` /
`Raises:` blocks AND an `Example:` block in the napoleon literal-block
format. The canonical shape:

```
Example:
    Quick start::

        from sportsdataverse.<sport> import <fn>
        df = <fn>(<minimal args>)
        print(df.shape)

    Useful parameter combination::

        df_pd = <fn>(..., return_as_pandas=True)

    Pipeline next step (one line)::

        df.filter(pl.col("...") == ...).head()

    See Also:
        * `<companion package>`_ -- short rationale
        * `<alternative source>`_ -- short rationale

    .. _<companion package>: https://...
    .. _<alternative source>: https://...
```

Rules:

- Use the napoleon `Example:` heading (singular), blank line, then a
  literal block introduced by `::`. Indent the code block 4 spaces.
- Do NOT use raw `>>> ...` doctest prompts. `sphinx.ext.doctest` is
  enabled and would try to verify them — for live-API loaders the
  values drift, so doctest noise is guaranteed.
- Each example should be runnable as-is (copy-paste into a REPL).
- Keep examples short — 2-4 sub-blocks max per function. The pipeline
  next-step is ONE line, not a notebook.
- Cross-link to companion packages in the `See Also:` block. Canonical
  URLs are listed below; pick the relevant ones for the sport / domain.

Companion-package cross-link URLs:

| Package | URL | Domain |
|---|---|---|
| wehoop | <https://wehoop.sportsdataverse.org> | Women's basketball (R) |
| hoopR | <https://hoopR.sportsdataverse.org> | Men's basketball (R) |
| cfbfastR | <https://cfbfastR.sportsdataverse.org> | College football (R) |
| baseballr | <https://baseballr.sportsdataverse.org> | Baseball (R) |
| fastRhockey | <https://fastRhockey.sportsdataverse.org> | Hockey (R) |
| nflfastR | <https://www.nflfastr.com> | NFL (R) |
| nflverse | <https://nflverse.nflverse.com> | NFL ecosystem |
| nflreadpy | <https://github.com/nflverse/nflreadpy> | NFL (Python) |
| nba_api | <https://github.com/swar/nba_api> | NBA/WNBA (Python) |
| nhl-api-py | <https://github.com/coreyjs/nhl-api-py> | NHL (Python) |
| recruitR | <https://github.com/sportsdataverse/recruitR> | CFB recruiting (R) |
| sdvplot | <https://sdvplot.sportsdataverse.org> | Team logos, colors, themes and surfaces (Python) |
| sportypy | <https://sportypy.sportsdataverse.org> | Playing surfaces: fields, rinks, courts (Python, GPL-3.0) |

## Example notebooks

Intro/intermediate Jupyter notebooks live under `examples/notebooks/`,
one per sport plus a top-level cross-sport quickstart. Each demonstrates
the canonical surface for that sport — schedule, PBP, teams, season
stats, plus the package-wide cache + config layer where relevant. New
sport submodules should add a corresponding `0X_<sport>_intro.ipynb` so
the introductory walkthrough stays parallel across sports.

## Data sources

`tools/codegen/sources.yaml` is the registry of record: every public function
resolves to exactly one provider or helper category, and `--check` fails naming any
that does not. The rendered view is each league's **Data sources** table plus the
generated table in `docs/docs/intro.md`.

Providers beyond ESPN and the release loaders: NFL.com Shield (`nfl_api`), NFL.com team trends (`nfl_ngs_trends`), NFL Pro
(`nflpro`), Sleeper (`sleeper`), PFF Developer (`pff_api`) and PFF Premium
(LEGACY), MLB Stats API (`mlb_api`), Baseball Savant (`mlb_statcast`) and the Chadwick
Baseball Bureau register (`chadwick_register`, the baseball person-id crosswalk, plus its names, countries and links),
Retrosheet (`retrosheet`, `load_mlb_retrosheet_*`: every data file set but its daily player, manager and umpire
logs, season tables read from the `mlb_retrosheet` release that
`tools/build_retrosheet.py` builds, else from retrosheet.org; 1876-1894 have no box scores or plays, only game logs;
its notice goes on anything built from it; never fetch its `/boxesetc/` or `/gamelogs/` pages, which robots.txt closes),
the Lahman Baseball Database (`load_mlb_lahman_*`,
27 tables on the `mlb_lahman` release, CC BY-SA 3.0: credit SABR, and data adapted from it keeps that license;
`tools/build_lahman.py` builds it once a year from CSVs a person downloads, never by script), the four
NHL APIs (`nhl_api_web`, `nhl_edge`, `nhl_stats_rest`, `nhl_records`), `nba_stats` /
`wnba_stats` / `nbagl_stats`, `kenpom`, `torvik`, `bart_wbb`, Her Hoop Stats, Basketball-Reference, the official NBA and WNBA injury reports (`nba_official`, `wnba_official`), NBA.com Inside the Game blueprint reports (`nba_inside_the_game`),
RealGM, public model datasets (DARKO / EPM / LEBRON), On3 and 247Sports (`on3`,
`sports247`), `asa`, `mls_api`, `nwsl_api`, `fotmob`, `uefa`, `fifa`, kloppy open
event data, the open Wyscout event data (`wyscout_open`, CC BY 4.0: the one open event set a shipped model may be
fitted on, since StatsBomb's terms forbid commercial use of anything derived), the reep football id register (`reep`, the bundled ESPN soccer team-id crosswalk), the CC0 Transfermarkt dataset
(`transfermarkt_datasets`: clubs, players, market values, transfers; snapshot to 2026-07-06, read from the
`soccer_transfermarkt` release mirror with the original files as fallback, plus bundled ESPN team and athlete
bridges to Transfermarkt ids), men's international results since 1872 (`international_results`, martj42's CC0 repository, read live), Football
Charts' open results and goal times (`football_charts`, CC BY 4.0: show the credit line; read from Zenodo at its newest version), Football-Data.co.uk (`football_data`), OpenLigaDB (`openligadb`),
openfootball's World Cup files (CC0, read from the `soccer_world_cup` release that `tools/build_soccer_world_cup.py`
builds), TheSportsDB (`thesportsdb`), `euroleague`, SIHF (`sihf`), Jolpica (`f1`), the venue weather sources (Iowa Environmental
Mesonet `iem`, NOAA's `ncei_ghcnh` station list, ERA5 reanalysis `arco_era5`), the PGA TOUR
GraphQL API (`pgatour`), the Premier Lacrosse League stats API (`pll`), the leagues' own feeds (NASCAR `nascar`,
IndyCar `indycar`, MotoGP `motogp`, UFC `ufc`, World Rugby `world_rugby`, NRL `nrl`, AFL `afl`, FIVB `fivb`, NCAA.com `ncaa_gql`,
Champion Data `champion_data`, LPGA and Epson Tour `lpga`, DP World Tour `dpworld`, WTA `wta`, Unrivaled `unrivaled`, Women's Pro Baseball League `wpbl`, National Lacrosse League `nll`, World Amateur Golf Ranking `wagr`, Ladies European Tour `let`) with Cricsheet (`cricsheet`, open data), Squiggle (`squiggle`), Boxerbook (`boxerbook`) and Open Boxing (`open_boxing`), OpenF1 (`openf1`), Sumo-API (`sumo`), Ultimate Frisbee Association (`ufa`), League One Volleyball (`lovb`), Major League Volleyball (`mlv`), Athletes Unlimited Softball League (`ausl`) and World Aquatics (`world_aquatics`) (the terms of these four bar robots), MyFantasyLeague (`mfl`: one second between requests, never retry a 429) and Fleaflicker (`fleaflicker`): live calls
only, never bulk-pulled or published; `cbs_napi`, `yahoo_shangrila`, `fox_api`,
HockeyTech, the European hockey leagues (the eSports
hokejovyzapis S3 feeds `del_esports` / `icehl_esports` / `eihl_esports` / `metal_esports`,
hokej.cz (`elh`), Liiga (`liiga`), SHL (`shl`), HockeyAllsvenskan (`ha`), National League
(`nationalleague`), Ligue Magnus (`magnus`), KHL (`khl_rest`, `khl_webcaster`) and VHL (`vhl`)), the international
basketball leagues (FIBA `fiba_gdap` / `fiba_gamepage`, Genius Sports LiveStats (`genius`), Sportradar Atrium (`atrium`),
NBL Australia (`nbl_rosetta`), FEB (`feb`), BBL and DBBL (`scb`), Lega Basket (`legabasket`), ACB (`acb`), IBBA (`ibba`,
`ibba_segev`), W League (`wjbl`), VTB (`vtb_infobasket`, `vtb_league`), KBL (`kbl`), B.LEAGUE (`bleague`), KLS (`kls`),
KZS (`kzs`), LKL (`lkl`), TBF (`tbf`), CEBL (`cebl`), CIBACOPA (`cibacopa`), ProA (`proa`), PLK (`plk`), Hungary's NB I/A
(`hunbasket`), Serie A2 (`lnp`), Argentina's two leagues (`laliganacional`), ABA League (`aba`), EASL (`easl`), BNXT
(`sportpress`), TPBL (`tpbl`), P. LEAGUE+ (`pleague`, `pleague_preciser`), CBA (`cba`) and Basketligaen (`sportality`)),
stats.ncaa.org, The Odds API, and the
prediction markets Polymarket (`polymarket`) and Kalshi (`kalshi`). ESPN's content API
(`espn_content`) and ESPN Fantasy (`espn_fantasy`, public leagues only: no cookies,
so a private league is a 401) file under ESPN.

Helper categories (non-data functions, grouped on every page's **Tools and
helpers**): play-by-play processing (including the `football/sources` adapters for
ESPN / Shield / CBS / Yahoo / Fox / NCAA), models and calculators (`paper_index`,
the EP/WP and fourth-down surfaces), analytics (`rolling_windows`,
`metric_curves`, `defense_vs_position`, `tendencies`, `usage_box`,
`nba_officiating`, `nbagl`), cache and configuration, dates and seasons, IDs and
crosswalks, `validation`, `wexp`, and the release utilities.

## Codegen

Both the API wrappers and the docs site come out of `tools/codegen/generate.py`.
The full pipeline — inputs, the five build stages, the docs-site renderers, the
family split and anchor map, the league registry, the changelog render, the
coverage and sources gates, and the sdv-docs index downstream — is documented
once in [`docs/docs/architecture/codegen.md`](docs/docs/architecture/codegen.md).
Read that page before touching anything under `tools/codegen/`.

The parts worth repeating here:

- **Regenerate after touching any input, always**: endpoint YAML, `schemas/**`,
  `templates/**`, `tools/codegen/*.py`, a public docstring, an `__all__`, or
  `CHANGELOG.md`. `uv run python tools/codegen/generate.py` then `--check`. Both
  the `sdv-codegen` pre-commit hook and `codegen-drift-prepush` now watch
  `tools/codegen/*.py` and `CHANGELOG.md` as well, which they did not before 0.2.0.
- **A changelog entry is a fragment, `changelog.d/<slug>.<group>.md`** (one bullet per
  change; groups `breaking`/`added`/`changed`/`deprecated`/`removed`/`fixed`/`security`/`data`).
  Never add an `## Unreleased` section to `CHANGELOG.md`: it holds released sections only, and
  the renderer (so codegen) rejects one. `tools/release_changelog.py <x.y.z>` folds the
  fragments into the release section. Details in `CONTRIBUTING.md` and `changelog.d/README.md`.
- **Schema sources are four shapes**: `schemas/<name>.yaml`,
  `schemas/<name>/<league>.yaml`, `schemas/native/<stem>/` and
  `schemas/autodoc/<league>/`.
- **`FLAT_APIS` has 121 families**, not three.
- **The documented leagues come from `docs/src/data/leagues.json`**, written by
  `render_leagues_json()`; `docs/sidebars.ts` reads that file and hard-codes nothing.
- **Returns-table descriptions go in `manual_column_descriptions.yaml`**, never in
  `schemas/**.yaml` — a re-capture clobbers those.
- **`sources.yaml` is the provider/category registry.** A new public function in a
  new module needs a rule there, or `--check` fails naming it.
- **Versioning**: the live default is the unversioned `docs/docs/` tree, labeled
  **main (latest)**. `cd docs && yarn version:docs <x.y.z>` snapshots it at a
  release. `VERSIONS_TO_KEEP=3` means only the three newest snapshots build — the
  legacy `/docs/0.0.50/` archive is NOT served any more.

## Cheat sheet

There is a printable six-page reference for this package, in four layouts (24 pages in all), at
<https://sportsdataverse.org/cheatsheets/sportsdataverse-py.pdf>, one of [a set covering every SportsDataverse package](https://sportsdataverse.org/cheatsheets).
Keep it in mind when adding or renaming an exported function: the sheet is a
hand-built canvas, so a surface change means the sheet needs a revision too.
