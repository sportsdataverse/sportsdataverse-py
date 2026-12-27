---
title: Codegen
sidebar_label: Codegen
description: "How sdv-py's codegen produces both the API wrappers and this docs site, and how the two pipelines differ."
---
# Codegen

`tools/codegen/generate.py` is one CLI with two jobs: it emits the package's API
wrappers, and it emits this docs site. They share the same inputs and the same
drift gate, but they are not the same pipeline — see
[How the two differ](#how-the-two-differ).

## Inputs

| Input | What it carries |
|---|---|
| `endpoints/leagues.yaml`, `endpoints/parameters.yaml` | the league registry (52 leagues) and the shared parameter catalog |
| the five ESPN YAMLs in `generate.ESPN_APIS` | `espn_site_v2`, `espn_web_v3`, `espn_core_v2`, `espn_fitt_v3`, `espn_cdn` |
| the 121 flat-API YAMLs in `generate.FLAT_APIS` | one live API family each (NHL ×4, MLB ×2, NFL ×6 including the team trends, both PFF APIs and Sleeper, F1, the PGA TOUR GraphQL API, the Premier Lacrosse League stats API, NASCAR, IndyCar, MotoGP, UFC, boxing ×2, World Rugby, NRL, AFL, Squiggle, FIVB, NCAA.com, Champion Data, LPGA and Epson Tour, DP World Tour, WTA, Unrivaled, Women's Pro Baseball League, AUSL softball, League One Volleyball, Major League Volleyball, World Aquatics, National Lacrosse League, World Amateur Golf Ranking, Ladies European Tour, Cricsheet, OpenF1, Sumo-API, Ultimate Frisbee Association, MyFantasyLeague, Fleaflicker, basketball, soccer, recruiting, prediction markets, TheSportsDB, ESPN content, ESPN Fantasy, Swiss hockey (SIHF), the European hockey leagues (DEL, ICEHL, EIHL, Metal Ligaen, Czech Extraliga, Liiga, SHL, HockeyAllsvenskan, National League, Ligue Magnus, KHL ×2, VHL), the international basketball leagues (FIBA, Genius, Atrium, NBL, FEB, BBL/DBBL, Lega Basket, ACB, IBBA, W League, VTB, KBL, B.LEAGUE, KZS, LKL, TBF, CEBL, CIBACOPA, ProA, PLK, Hungary's NB I/A, Serie A2, KLS, Argentina's two leagues, ABA League, EASL, BNXT, TPBL, P. LEAGUE+, CBA, Basketligaen), the vendor networks) |
| `endpoints/releases.yaml` | every dataset loader, its release `base`, tag and asset URL |
| `espn_rename_map.yaml` | the ESPN short-name renames. A generated name a hand-written function already holds is version-qualified by `generate._ESPN_COLLISION_VERSIONED` (`player_stats_v3`, `calendar_site`, ...) |
| `sources.yaml` | provider / category registry: which source each public function belongs to |
| `schemas/<name>.yaml`, `schemas/<name>/<league>.yaml`, `schemas/native/<stem>/`, `schemas/autodoc/<league>/` | the returns tables, in four shapes |
| `manual_column_descriptions.yaml`, `r_column_descriptions.yaml` | column descriptions (captured → manual → R, in that precedence) |
| `r_exports.yaml`, `r_parity_aliases.yaml`, `highlights.yaml`, `autodoc_example_args.yaml`, `coverage_allowlist.yaml` | parity tables, curated "start here" sets, capture args, gate exclusions |

Upstream one-shot generators write some of those inputs rather than being run per
build: `gen_asa` / `gen_cbs` / `gen_mls` / `gen_nwsl` / `gen_on3` / `gen_pff` /
`gen_pff_api` / `gen_sports247*` / `gen_yahoo` turn vendor OpenAPI specs into
endpoint YAML; `gen_nba_stats` reads
`inputs/nba_canonical_catalog.json`; `vendor_captures.py` copies captures from the
maintainers' private capture checkout into `tests/fixtures/`; `gen_*_descriptions.py` mine column descriptions.

## API generation

A no-arg `uv run python tools/codegen/generate.py` runs five stages in order, and
each one `ruff format`s exactly what it wrote. The last two read the package's live
signatures and docstrings, so they run in a fresh interpreter after the first three have
written it: one run converges, with no second run needed to pick up its own output.

| Stage | Writes |
|---|---|
| `build_live()` | `sportsdataverse/<league>/<prefix>_espn_ext.py` + the container `__init__` files |
| `build_flat_live()` | `sportsdataverse/<league>/<stem>.py` from `api_module.py.jinja`; a league with a `group` in `leagues.yaml` nests under it (`soccer/mls/`), and a home in `generate._NESTED_HOMES` (hockey) or `generate._BASKETBALL_HOMES` (international basketball) under its container (`hockey/sihf/`, `hockey/liiga/`, `basketball/fiba_hub/`; DEL's package is `hockey/del_/` because `del` is a Python keyword) |
| `build_loaders_live()` | `sportsdataverse/<lg>/<lg>_loaders.py` for the 8 `_GENERATED_LOADER_LEAGUES` |
| `build_parsed_live()` | `sportsdataverse/parsed/*.py` (the deprecated aliases) |
| `build_docs()` | the docs tree (below) |

Refresh flags are separate, deliberate, mostly-networked passes:
`--schemas` (introspect the parsers against captured fixtures, offline),
`--loader-schemas` (re-read release parquet footers), `--autodoc-schemas`
(call the hand-written DataFrame functions live), `--audit-releases`
(diff `releases.yaml` against the live release list), `--coverage` (the
docs-coverage report).

## Docs-site generation

`build_docs()` → `_render_docs_all()` owns `docs/docs/<league>/`,
`docs/docs/reference/`, the generated span of `docs/docs/intro.md`,
`docs/static/anchor-map.json`, `docs/src/data/leagues.json` and the two committed
changelog pages under `docs/src/pages/`. Conceptual pages outside those roots
(this page, `intro.md`'s prose, `quality-of-life.md`, `architecture/`, `parsers/`)
are hand-authored and preserved.

- **Per-league pages.** One `reference/<slug>.md` per API (via
  `render_reference_page`), `reference/loaders.md`, `reference/additional.md`
  (`render_autodoc_page`, which introspects the importable package), then
  `index.md` (`render_league_index`): the Data sources table, one section per
  provider, Tools and helpers, Examples, Python ↔ R parity.
- **Sources.** Every row and section comes from `sources.yaml` through
  `sources.resolve()`; the Additional page's family headings are registry labels in
  registry order.
- **Family split and anchor map.** A page over `_PAGE_MD_BUDGET` (70 KB of
  markdown ≈ 300 KB of built HTML) keeps its URL as an overview and moves its
  function blocks to one page per family under `reference/<page>/`.
  `docs/static/anchor-map.json` maps every old page URL's anchors to their new
  family slug, and `docs/src/clientModules/anchorForward.ts` forwards a stale deep
  link at runtime.
- **League registry.** `render_leagues_json()` writes `docs/src/data/leagues.json`
  — 135 leagues across six sports — which `docs/sidebars.ts` imports directly, as do
  the home page's league grid and the per-league search contexts in
  `docusaurus.config.ts`. A league may carry a `group` (from `generate._LEAGUE_GROUPS`,
  built from the home lists): `sportItems()` in `sidebars.ts` lists a sport's ungrouped
  headline leagues first, then one collapsed sub-category per group (a group of one is
  listed directly). Group labels are unique across sports, because Docusaurus derives a
  category's translation key from its label.
- **Autodoc pages.** The *coverage gap*: in-scope public names not documented by
  any other generated page, rendered from live signatures and docstrings, with the
  returns table read offline from `schemas/autodoc/<scope>/<fn>.yaml`.
- **Changelog render.** `tools/hooks/sync_docs_changelog.py` splits the root
  `CHANGELOG.md` (released sections only) into `/CHANGELOG` and `/changelog-archive`;
  `--check` covers their drift too. The third page, `/changelog-unreleased`, is built
  from the `changelog.d/` fragments by `docs-deploy.yml` just before the site build and
  is gitignored, so a PR that adds a fragment changes no generated file.
- **Returns tables.** The schemas store column types in the R packages' vocabulary
  (`character`, `integer`, `numeric`, `logical`); `generate._doc_dtype` shows the
  polars dtype (`String`, `Int64`, `Float64`, `Boolean`) at render time, so a
  re-capture never has to rewrite `schemas/**`.
- **Gates.** `_coverage_gaps()` fails on a public function that reaches no docs
  page; `_source_gaps()` fails on one that resolves to zero or two `sources.yaml`
  entries. Both enumerate the scopes in `generate._COVERAGE_LEAGUES`, and
  `_unscoped_subpackages()` fails on a public `sportsdataverse` subpackage that is in
  neither that list nor `generate._COVERAGE_EXEMPT_SUBPACKAGES` (which states why each
  exempt one is left out).

## How the two differ

| | API generation | Docs-site generation |
|---|---|---|
| Unit of work | one file per spec object | whole trees, full-clobbered, stale files deleted |
| Source of truth | the YAML only | the YAML **plus** the importable package (live signatures + docstrings) |
| Failure mode | a stale wrapper | a stale page, an orphan file, or an undocumented/unsourced function |
| Enforcement | byte-diff | byte-diff **plus** the coverage and sources gates |

## The drift gate

`uv run python tools/codegen/generate.py --check` re-renders everything to a temp
dir and byte-diffs it, orphan-checks the generated roots, flags a top-level
`docs/docs` directory that is neither a generated root nor one of
`generate._HAND_AUTHORED_DOCS_DIRS` (a league dropped from `leagues.yaml` leaves one
behind), and runs both gates. It also fails on maintainer-only text in any `docs/docs`
page outside `tutorials/`, in the changelog pages under `docs/src/pages/` and in the
`changelog.d/` fragments (`generate._INTERNAL_LEAK_PATTERNS`: agent-persona comments,
private-repo and working-note paths, plan task and phase ids, review rule ids, Scala
file:line refs, local paths), which reaches the site through docstrings, endpoint-YAML
notes and changelog entries. It runs in three places:

- `.github/workflows/codegen.yml`, alongside `uv run pytest tests/codegen`;
- the `sdv-codegen` pre-commit hook;
- the `codegen-drift-prepush` pre-push hook, which also watches `docs/docs` and
  `sportsdataverse/**.py` (the reference pages render the package's docstrings and
  `__all__`).

Both hooks' `files:` filters match `tools/codegen/(endpoints|schemas|templates)/**`,
`tools/codegen/*.py`, the top-level `tools/codegen/*.yaml` inputs (`sources.yaml`,
`manual_column_descriptions.yaml`, `coverage_allowlist.yaml`, ...),
`tools/hooks/sync_docs_changelog.py` and `CHANGELOG.md` — so editing any of them
triggers the gate.

Regenerate before pushing. A stale tree is green locally and red in CI.

## Downstream

`tools/codegen/build_docs_index.py` imports `generate` and `spec` to build the
sdv-docs MCP retrieval index (`sdv_docs_v1.sqlite`), published to the rolling
`docs-index` release by `.github/workflows/docs-index.yml`. The same build writes
the returned columns as `field_descriptions.parquet`, which
`load_field_descriptions()` reads. Both are build artifacts and are never
committed; their inputs are already drift-gated here.
