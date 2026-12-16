- **CLI:** `sdv search`, `sdv docs` and `sdv columns` read the sdv-docs index (functions, parameters, returns
  tables, endpoints, datasets, R equivalents) without importing the package. (#1676)
- **CLI:** `sdv call <league> <function>` runs any public function, with flags and help built from its own
  signature and docstring; `sdv load <loader> --seasons ...` loads release data season by season with progress.
  (#1676)
- **CLI:** `call` and `load` write a table preview, CSV, JSON, NDJSON or Parquet; `sdv doctor`, `sdv config` and
  `sdv --install-completion` check the install, keep defaults and set up shell completion. (#1676)
- **CLI:** `sdv call` on a function that returns several frames previews each one, and `--format json` writes
  every frame's rows; `csv`, `ndjson` and `parquet` exit 2. (#1676)
