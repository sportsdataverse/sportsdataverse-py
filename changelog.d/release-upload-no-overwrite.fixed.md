- **Release utilities:** `sportsdataverse_upload(..., overwrite=False)` raises when a data file already exists instead
  of retrying with `--clobber` and replacing it; the timestamp and package-function sidecars are still refreshed. A
  retry after any other failure clobbers only the files an earlier attempt already sent. (#1399)
