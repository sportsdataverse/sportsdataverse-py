<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Maintaining sportsdataverse-py](#maintaining-sportsdataverse-py)
  - [Where changes concentrate](#where-changes-concentrate)
  - [What this branch changes](#what-this-branch-changes)
    - [Make discovery and documentation agree](#make-discovery-and-documentation-agree)
    - [Share only the common conversion step](#share-only-the-common-conversion-step)
    - [Keep test setup local](#keep-test-setup-local)
  - [Recommended work in order](#recommended-work-in-order)
  - [Working across the repository](#working-across-the-repository)
  - [Validation entry points](#validation-entry-points)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Maintaining sportsdataverse-py

**Keep the league APIs stable. Prioritize the football processors and the path from Python functions to reference documentation.** These are the places where a change has the most ways to go wrong. The league structure is familiar to users of the R packages. Moving packages would cost them working imports and would leave most of the complexity intact.

This review uses `95b52d352ec` as its baseline. It combines a repository-wide static inventory with inspection of selected modules, Git history, offline index builds and captured provider responses. It does not assess upstream availability, model accuracy or every public function.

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

## What this branch changes

### Make discovery and documentation agree

[Discovery](../../sportsdataverse/discover.py) previously included 42 dependency bindings across eight leagues. Filtering solely on `__module__` would also have dropped real helpers such as `pwhl_xg`, a partial. The shared resolver checks whether the defining external module owns that exact name and object. It also resolves stats wrappers in their nested modules. Both CLIs use the public discovery functions, and the [offline docs builder](../../tools/codegen/build_docs_index.py) consumes the resolved objects directly.

- Across 108 prefixes the new index has 10,428 league/name pairs and 9,977 distinct names. Shared helpers can appear
in multiple leagues. Neither count describes the entire package.
- The offline SQLite index retained all 10,123 function names. Exactly 340 NBA, WNBA and G League wrappers gained module paths and signatures. They also gained 680 parameter rows for `return_parsed` and `return_as_pandas`. The offline index includes root helpers and has a different scope from league discovery.
- Overloads let callers distinguish a single league's list or count from a grouped dictionary. The mypy gate now covers 741 of 1,072 hand-written modules. Inspect `details.handwritten_files_outside_mypy` for the remaining 331 paths. The existing total-entry gate remains in force.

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

## Recommended work in order

1. **Separate drive ingestion from football feature calculation.** The 1,422-line CFB `__helper_cfb_pbp_features` starts by mutating the input, flattening ESPN drives in pandas and converting to Polars. Extract that first step as a function returning a frame. Keep the ordering of previous and current drives, duplicate resolution and nullable ID handling explicit. Compare row order, keys, dtypes and nulls on every committed CFB summary before moving feature calculations. Run [CFB whole-game oracles](../../tests/cfb/test_cfb_whole_game_oracle.py) and [NFL whole-game oracles](../../tests/nfl/test_nfl_whole_game_oracle.py) for shared changes. Extend [football/box.py](../../sportsdataverse/football/box.py) one proven common section at a time. The two `create_box_score` methods exceed 1,000 lines each and have league-specific rules.
2. **Type the boundaries used by both leagues.** Begin with the callback arguments to [add_attribution_cols](../../sportsdataverse/football/attribution.py) and the untyped `player_event_box` in `football/box.py`. Use callable signatures or a protocol where keyword names matter. Keep column contracts in executable schema tests. A `pl.DataFrame` annotation alone cannot catch swapped team IDs. Promote whole modules only after they pass mypy. Track both callers and implementations because `follow_imports = "skip"` limits inference.
3. **Separate metadata from rendering.** [generate.py](../../tools/codegen/generate.py) spans 7,022 lines. The SQLite builder documents 14 private generator dependencies. Start by moving the signature and parameter representation behind a small typed view shared by Markdown and SQLite. Compare function keys, defaults, descriptions, anchors and column tables against an offline build. Keep endpoint YAML as the source of truth and run `generate.py --check` after each extraction. Avoid a second handwritten registry.
4. **Make exports explicit incrementally.** Begin with one league and record names, object identity, import paths and deprecation behavior. Generate or declare its exports and test in fresh processes with different import orders. Preserve `cache`, `find`, `discover`, moved-module aliases and the early [thread setup](../../sportsdataverse/_xgb.py). Consider lazy loading only after measuring import cost and checking the [import sweep](../../tests/test_import_sweep.py) on the Python floor. Keep lightweight CLI help independent of league imports.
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
```
