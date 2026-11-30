- **CI:** the mutation registry, coverage and live suite run nightly, not on every merge; PRs and the
  pre-commit/pre-push hooks run the guard tests and the mutation dry-run (`run_mutants.py --paths`,
  `--changed-since`). (#1394)
