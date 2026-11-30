- **Codegen:** the drift hooks fire on every codegen input (the `tools/codegen/*.yaml` files, the changelog renderer
  and, at pre-push, the package's docstrings), and `--check` fails on a subpackage outside the coverage gates, a stale
  top-level docs directory, and maintainer-only text in the changelog pages. (#1404)
- **Codegen:** the docs render parses each schema file once and uses libyaml's loader when PyYAML has it, cutting the
  YAML loads per render by half and `generate.py --check` by about a third. (#1404)
- **sdv-docs:** the index refresh verifies a download cached under a path containing `#` or `?`; it opened the wrong
  file and every refresh failed. (#1404)
