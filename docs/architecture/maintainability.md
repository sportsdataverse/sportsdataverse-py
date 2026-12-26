<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Maintaining sportsdataverse-py](#maintaining-sportsdataverse-py)
  - [Current module inventory](#current-module-inventory)
    - [Where to make a change](#where-to-make-a-change)
  - [Where changes concentrate](#where-changes-concentrate)
  - [What the first refactor changed](#what-the-first-refactor-changed)
    - [Make discovery and documentation agree](#make-discovery-and-documentation-agree)
    - [Share only the common conversion step](#share-only-the-common-conversion-step)
    - [Keep test setup local](#keep-test-setup-local)
    - [Football processing and type safety](#football-processing-and-type-safety)
    - [Shared documentation and explicit exports](#shared-documentation-and-explicit-exports)
  - [Module map and ownership](#module-map-and-ownership)
    - [Adding a parser capture](#adding-a-parser-capture)
    - [Reviewing stacked changes](#reviewing-stacked-changes)
    - [Offline test timing](#offline-test-timing)
  - [Recommended work in order](#recommended-work-in-order)
  - [Working across the repository](#working-across-the-repository)
  - [Validation entry points](#validation-entry-points)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Maintaining sportsdataverse-py

**Keep the league APIs stable. Prioritize the football processors and the path from Python functions to reference documentation.** These are the places where a change has the most ways to go wrong. The league structure is familiar to users of the R packages. Moving packages would cost them working imports and would leave most of the complexity intact.

This review uses `95b52d352ec` as its baseline. It combines a repository-wide static inventory with inspection of selected modules, Git history, offline index builds and captured provider responses. It does not assess upstream availability, model accuracy or every public function.

## Current module inventory

The dated review below is historical. Refresh this section with
`python -m tools.maintainer_inventory` after changing the module list or mypy gate.
Run `python -m tools.maintainer_inventory --check` to detect drift. Counts exclude
generated library modules using the same file selection as the quality scoreboard.

<!-- BEGIN generated module inventory -->

**1,253 of 1,254 handwritten modules** are checked by mypy.
The full gate includes 1,310 paths across the library and tooling.

| Package area | Checked | Handwritten |
| --- | ---: | ---: |
| `_common` | 41 | 41 |
| `analytics` | 8 | 8 |
| `australian_football` | 5 | 5 |
| `baseball` | 18 | 19 |
| `basketball` | 126 | 126 |
| `boxing` | 5 | 5 |
| `cfb` | 101 | 101 |
| `cricket` | 7 | 7 |
| `f1` | 3 | 3 |
| `field_hockey` | 1 | 1 |
| `football` | 42 | 42 |
| `golf` | 12 | 12 |
| `hockey` | 69 | 69 |
| `hockeytech` | 10 | 10 |
| `lacrosse` | 5 | 5 |
| `mbb` | 112 | 112 |
| `mlb` | 54 | 54 |
| `mma` | 4 | 4 |
| `nba` | 117 | 117 |
| `nbagl` | 4 | 4 |
| `nfl` | 102 | 102 |
| `nhl` | 42 | 42 |
| `odds` | 8 | 8 |
| `package root` | 46 | 46 |
| `providers` | 24 | 24 |
| `pwhl` | 12 | 12 |
| `racing` | 8 | 8 |
| `registry` | 2 | 2 |
| `rugby` | 3 | 3 |
| `rugby_league` | 3 | 3 |
| `schemas` | 1 | 1 |
| `scrape` | 39 | 39 |
| `soccer` | 34 | 34 |
| `tennis` | 4 | 4 |
| `validation` | 6 | 6 |
| `venues` | 6 | 6 |
| `volleyball` | 3 | 3 |
| `water_polo` | 1 | 1 |
| `wbb` | 91 | 91 |
| `wexp` | 12 | 12 |
| `wnba` | 62 | 62 |

**Outside the handwritten gate**

- [`sportsdataverse/baseball/_espn_baseball_game_tables.py`](../../sportsdataverse/baseball/_espn_baseball_game_tables.py)

<!-- END generated module inventory -->

### Where to make a change

This internal guide records implementation ownership, checks and exceptions.
[Published architecture pages](../docs/architecture/) describe the contracts a
library user can rely on. Link to those pages from tutorials. Keep engineering
checklists and historical comparisons here.

| Change | Owning code | Local verification |
| --- | --- | --- |
| Runtime and flat exports | [Root imports](../../sportsdataverse/__init__.py), [transport](../../sportsdataverse/dl_utils.py) | [Compare exports, defaults, aliases and schemas](api-compatibility.md) |
| CLI lookups | [Commands](../../sdv_cli/commands.py), [resolvers](../../sportsdataverse/find.py) | `python -m pytest tests/test_cli.py tests/test_find.py` |
| Source metadata and rendering | [Specification](../../tools/codegen/spec.py), [generator](../../tools/codegen/generate.py) | `python -m tools.codegen.generate --check` |
| Published reference and offline search | [Docs sources](../docs/), [index builder](../../tools/codegen/build_docs_index.py) | `python -m pytest tests/codegen/test_docs_index.py` |
| Models | [Model lineage](../docs/architecture/model-lineage.md), [training tools](../../tools/models/), [CFB cards](../../sportsdataverse/cfb/models/) | Compare pinned artifacts and run `python -m pytest -m whole_game` |
| Captures and replay | [Fixtures](../../tests/fixtures/), [capture selection](../../tools/codegen/espn_captures.py), [frame diff](../../tools/pr_data_diff.py) | Profile both trusted trees on the same inputs, then check uncovered paths in the report |

Before raising the type floor, run `python -m mypy` over the complete candidate
list. If it passes, run `python tools/quality_scoreboard.py --protect-mypy-additions`.
Inspect the paths and counts, then run `python -m pytest tests/contracts/test_mypy_inventory.py`.
A matching total can still hide a replaced file. The public wildcard surface
is especially sensitive to collisions between league functions.

## Where changes concentrate

| Evidence at the baseline | Consequence for maintainers |
| --- | --- |
| The scoreboard classified 1,072 library modules as hand-written. Of these, 25 exceeded 1,500 lines. It found 56 functions over 200 lines and 224 above cyclomatic complexity 10. | Prioritize long functions in frequently edited modules. Generated wrapper length is a poor way to choose a refactor. |
| In the last 100 commits touching the library, 18 touched [cfb_pbp.py](../../sportsdataverse/cfb/cfb_pbp.py) and 12 touched [nfl_pbp.py](../../sportsdataverse/nfl/nfl_pbp.py). The files span 13,706 and 9,040 lines by the scoreboard convention. | Independent fixes often edit the same files. Both leagues already delegate some operations to shared football modules. |
| Of 762 explicit mypy entries, 740 matched hand-written library modules. The other 22 covered tools, CLI and docs. | The original file count overstated library reach. With skipped imports, a checked caller can still receive `Any` from an unchecked dependency. |
| [The package initializer](../../sportsdataverse/__init__.py) contains 105 wildcard imports. A fresh Python 3.13.2 process loaded 1,113 `sportsdataverse.*` modules on import in the local environment. | Import order affects name resolution and startup. The module count depends on installed extras. Measure in a fresh interpreter before changing eager imports. |

To reproduce the change frequency, run
`git log -100 --name-only --pretty=format: 95b52d352ec -- sportsdataverse` and count occurrences of each Python path.
The [quality scoreboard](../../tools/quality_scoreboard.py) measures file and function spans and lists the largest ones.
Its extra Ruff families are diagnostic counts. For example, a syntax modernization finding carries a different
maintenance cost from an unused variable or a branch that can silently change scoring.

Use the [function complexity review](../../tools/complexity-review.md) to compare two commits,
see which functions crossed each threshold and prioritize them by recent module edits.

## What the first refactor changed

### Make discovery and documentation agree

[Discovery](../../sportsdataverse/discover.py) previously included 42 dependency bindings across eight leagues. Filtering solely on `__module__` would also have dropped real helpers such as `pwhl_xg`, a partial. The shared resolver checks whether the defining external module owns that exact name and object. It also resolves stats wrappers in their nested modules. Both CLIs use the public discovery functions, and the [offline docs builder](../../tools/codegen/build_docs_index.py) consumes the resolved objects directly.

- Across 108 prefixes the new index has 10,428 league/name pairs and 9,977 distinct names. Shared helpers can appear
in multiple leagues. Neither count describes the entire package.
- The offline SQLite index retained all 10,123 function names. Exactly 340 NBA, WNBA and G League wrappers gained module paths and signatures. They also gained 680 parameter rows for `return_parsed` and `return_as_pandas`. The offline index includes root helpers and has a different scope from league discovery.
- Overloads let callers distinguish a single league's list or count from a grouped dictionary. The discovery change brought the original review tree to 741 of 1,072 hand-written modules. Inspect `details.handwritten_files_outside_mypy` for the current list. The existing total-entry gate remains in force.

### Share only the common conversion step

Kalshi, Polymarket, TheSportsDB and OpenLigaDB repeated the same flattening, mixed-column handling and ID conversion. Their record selection, ID patterns and post-processing differ. The [shared function](../../sportsdataverse/_parser_common.py) accepts the provider's pattern as an argument. Polymarket keeps its float checks and warning location. Sleeper freezes ID-keyed maps before normalization, and ESPN content casts some IDs to integers. Both retain separate implementations.

All JSON captures under the four corresponding [fixture directories](../../tests/fixtures) were parsed with the original and revised parsers. Exact comparisons covered column order, dtypes, values and warnings in both pandas and Polars modes.

| Provider | Captures | Rows per output mode |
| --- | ---: | ---: |
| Kalshi | 13 | 214 |
| Polymarket | 18 | 39 |
| OpenLigaDB | 11 | 25 |
| TheSportsDB | 14 | 30 |

These checks establish compatibility with the previous implementation on captured data. They cannot establish that
every upstream field was interpreted correctly.

### Keep test setup local

Restoring all of `os.environ` in the [autouse ESPN fixture](../../tests/conftest.py) removed empty environment values on Windows. Subsequent Git subprocesses failed during docs builds. The fixture now isolates only its proxy variables using its own monkeypatch context, preserving teardown order and the offline safeguards.

### Football processing and type safety

[Drive flattening](../../sportsdataverse/football/espn_drives.py) now returns one frame without mutating the input.
CFB places the current drive last so its copy wins during deduplication. NFL retains feed order.
League adapters own the casts and the handling of refiled plays.

[Box-score helpers](../../sportsdataverse/football/box.py) now share the situational sections and the player-event joins.
Keep the full joins between filtered groups so an absent group produces nulls.
CFB supplies a filtered mean for late-down pass and rush success. NFL divides the credited successes by the play count.

[CFB table builders](../../sportsdataverse/cfb/_box.py) count sacks as rushing losses and credit kneels to TEAM.
Drive summaries select one row per drive, preferring the owning offense. A quarter or half box values each drive
at the start of the full drive. The processor keeps the QBR model and publishes tables in consumer order.

[NFL processing](../../sportsdataverse/nfl/nfl_pbp.py) corrects historical two-minute warning labels before sorting
and deduplicating plays. It derives kickoff possession from the feed and carries the clock across quarters 1 and 3.
Each overtime period ends its clock, while all overtime periods share one timeout pool. The rushing box credits
kneels to the runner, excludes sacks and computes efficiency on designed rushes. Keep those rules league-specific.
Neither formula has to be inferred from a league flag.

On the original review branch, comparisons against `b6bddda7e3c` covered 133 CFB and 47 NFL captures.
The flattened frames matched in order, values and dtypes. The situational frames matched after sorting by team,
and the defensive player and specialist records matched in their published order.
Use the [CFB](../../tests/cfb/test_cfb_whole_game_oracle.py) and [NFL](../../tests/nfl/test_nfl_whole_game_oracle.py)
whole-game oracles for independent checks against ESPN and the R implementations.

The mypy file list now covers attribution, box scores, drive ingestion, fixed drives and callable documentation.
Typed callbacks in [attribution.py](../../sportsdataverse/football/attribution.py) specify which penalty and recovery
results each league must provide. Column contracts still require tests on real data.

### Shared documentation and explicit exports

[Callable metadata](../../tools/codegen/autodoc.py) supplies one typed representation of signatures, parameters,
exceptions and methods to the docs renderer and SQLite builder. Markdown escaping stays in the renderer.
Both consumers now read the same signature used to extract the parameter list.
The offline comparison retained every function, parameter, column, dataset and equivalent row.
Endpoint and search URLs changed only in their source commit references.

[PWHL](../../sportsdataverse/pwhl/__init__.py) declares its exports, including legacy submodule bindings.
API and release wrappers follow the defining modules' export lists. The zero-argument constants getter remains
scoped to the PWHL constants module. The [namespace tests](../../tests/test_namespace_backcompat.py) check
object identity across nested imports.

## Module map and ownership

The measurements above describe the original review. At `d9395a22`, the scoreboard counted 1,095 handwritten
modules, with 762 in the mypy list. Regenerate the inventory at your checkout before planning a change.

| Area | Start here | Boundary to preserve |
| --- | --- | --- |
| Public API | `sportsdataverse/__init__.py`, league initializers, `discover.py` | Keep aliases, object identity and import order. Test in a fresh process. |
| Provider inputs | `sportsdataverse/_common/source_budget.py`, sport `sources/` | Keep provider defaults and timeout overrides at the adapter boundary. |
| Football | `sportsdataverse/cfb/_play_prep.py`, `football/espn_drives.py`, `football/usage_box.py` | Repair feeds before ordering. Share box rules only where league definitions match. |
| Data frames | `sportsdataverse/_parser_common.py`, league parser modules | Test native dtypes and nulls before converting between pandas and Polars. |
| Generation | `tools/codegen/endpoint_views.py`, `generate.py`, `autodoc.py` | Edit the source spec or renderer. Check generated wrappers and documentation together. |
| ESPN captures | `tools/codegen/espn_captures.py` | Schema generation and PR replay share parser selection, league order and fixture paths. Keep the curated league order stable when adding leagues. |
| Consumers | `tools/codegen/build_docs_index.py`, `sdv_docs/`, `sdv_cli/` | Compare offline index rows and public signatures before shipping. |

### Adding a parser capture

1. Put a real provider response in `tests/fixtures/<provider>/`. Record its provenance and request parameters
   in the fixture README, excluding credentials. Use full responses for dtype checks.
2. Check the fixture path conventions in `tools/codegen/native_captures.py`. For irregular names, add a line to
   `native_capture_index.yaml`, or use the provider's shared loader when the parser needs request context.
   `native_fixture_map.yaml` also makes `generate.py --schemas` rewrite the endpoint's schema.
3. In a test, inspect `tools.pr_data_diff.build_plan(root)` and assert that the intended parser and fixture
   appear together. A file on disk alone does not establish coverage.
4. Run the parser against the captured response. Compare values, order, dtypes, nulls and warnings with
   the oracle. Run the schema sweep and compare the same inputs at both commits.

Use the same checkout of `tools/pr_data_diff.py` to profile both revisions, changing `--src`.
For `profile --plan`, save the JSON returned by `build_plan` and keep its version and `replay_cases`
together. Version 5 applies provider-specific body transformations before request metadata. Older launchers
cannot replay those cases correctly. Regenerate any saved plans and profiles created with mismatched
launchers before comparing results. Versions 2–4 and unversioned raw-body subsets remain readable.

### Reviewing stacked changes

The quality workflow runs on pull requests targeting `main`, `devel-*`, `codex/sdv-*` or `refactor/sdv-*`.
Push triggers stay limited to main and development branches. The PR base supplies the quality baseline.
Check the Actions tab after retargeting, since other workflows have independent filters.

After fetching the latest main, run `python tools/preview_worktrees.py 1687 1691` with the relevant PR numbers.
The command uses Git and the authenticated GitHub CLI. It reports one JSON object per PR and never removes a
worktree or branch. It compares tips, verifies the merge is on `origin/main`, and reproduces the merge tree
against the original first parent. Squash merges retain different commit IDs. Missing local objects or a
conflicted merge can block verification. Review ignored files, linked environments, locks and detached checkouts
manually. Save the output outside the checkout before removing any worktrees. For example, redirect it to
`../preview.jsonl`. After approved cleanup, run
`python tools/preview_worktrees.py --verify-removal ../preview.jsonl`. This read-only check exits nonzero for
remaining local, tracking or remote branches, Git registrations and leftover directories, including directories
that Windows could not remove after Git deregistered them. It requires the merge commit to remain on
`origin/main`. An incomplete preview cannot establish successful removal.

### Offline test timing

Both main test jobs report the 25 slowest phases and the sum of setup, call and teardown time by worker.
These totals exclude collection and idle time. Compare worker totals before changing test groups or adding
shards. Reproduce locally with
`uv run --frozen python -m pytest -n auto --dist loadgroup -p tools.pytest_worker_timing --durations=25`.
Keep the collected test IDs and game-level grouping intact when adjusting scheduling.

## Recommended work in order

1. **Continue factoring the football processors.** Isolate one feature stage at a time, starting after CFB feed
   cleanup. Exercise the whole-game oracles and retain feed-specific order, null and dtype rules.
2. **Check the callers.** The type gate skips imported modules outside its list. Promote the remaining league
   adapters incrementally so the callback annotations are checked at the call sites as well.
3. **Keep shared capture selection independent of rendering.** Update `espn_captures.py` when both
   the schema generator and replay need the same change. Check the replay plan, compare all offline
   SQLite index tables and run `generate.py --check` before accepting a move.
4. **Expand explicit exports one league at a time.** Record the names, defining modules and aliases before
   editing. Preserve the [early thread setup](../../sportsdataverse/_xgb.py) and check import order in fresh
   processes. Measure the benefit before introducing lazy imports.
5. **Keep tooling and local artifacts separate.** The project already separates runtime, docs service, CLI, generators and capture tooling. Put local logs, experimental data and worktrees outside the source checkout or under an existing ignored build directory. Keep real captures and their provenance in the test tree. For new shared code, prefer a sport folder when only sibling leagues share a rule, `_common/` for cross-sport math and `_parser_common.py` for identical frame operations. Prefer a small function with explicit arguments over a provider base class with optional hooks.

## Working across the repository

| Task | Start here | What to protect |
| --- | --- | --- |
| Add an endpoint | [Endpoint definitions](../../tools/codegen/endpoints) and [runtime helpers](../../sportsdataverse/_codegen_runtime.py) | Keep transport and coercion in the runtime. Update the spec, capture a response, regenerate and check drift. |
| Change an ID or empty-frame schema | [Schema sources](../../tools/codegen/schemas) and [ID checks](../../tests/test_id_conventions.py) | Test populated and empty results, including the pandas path. Keep generated return tables reproducible. |
| Change a CLI action | [Current CLI](../../sdv_cli/commands.py) and [classic CLI](../../sportsdataverse/cli.py) | Put shared behavior in the library and test both JSON paths. The Python 3.10 fallback still uses argparse. |
| Add a league | [Contribution guide](../../CONTRIBUTING.md#adding-a-league) and [discovery tests](../../tests/test_discover_backcompat.py) | Preserve flat league names when modules live under sport folders. Check the runtime index and reference pages together. |

## Validation entry points

Run these from a separate worktree with its own environment.

```sh
uv sync --locked --all-extras --all-groups
uv run --frozen mypy
uv run --frozen ruff check --no-fix sportsdataverse tests tools sdv_cli sdv_docs
uv run --frozen ruff format --check sportsdataverse tests tools sdv_cli sdv_docs
uv run --frozen python tools/quality_scoreboard.py --check --baseline baseline/scoreboard-devel.json
uv run --frozen python tools/codegen/generate.py --check
uv run --frozen python tools/codegen/build_docs_index.py --offline --out build/docs-index
uv run --frozen pytest -q tests/test_discover_backcompat.py tests/codegen/test_docs_index.py tests/tools/test_quality_scoreboard.py
uv run --frozen pytest -q tests/odds tests/thesportsdb tests/soccer/test_openligadb.py
uv run --frozen pytest -q tests/football/test_espn_drives.py tests/test_namespace_backcompat.py
uv run --frozen pytest -q tests/cfb/test_cfb_whole_game_oracle.py tests/nfl/test_nfl_whole_game_oracle.py
```

The quality workflow enables the isolated root binding audit when a pull request or merge group
changes the package, the root contract, the type environment or the workflow. To reproduce it, set
`SDV_CHECK_ROOT_TYPES=1` and run `python -m pytest tests/contracts/test_root_exports.py`.
Compare both import orders with `python tools/compare_exports.py cfb --base ../release --check-order`
before changing a collision or its winning signature.
