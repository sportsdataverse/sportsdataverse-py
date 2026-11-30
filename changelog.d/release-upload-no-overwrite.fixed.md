- **Release utilities:** `sportsdataverse_upload(..., overwrite=False)` raises when an asset already exists on the
  first attempt (HTTP 422 `already_exists`) instead of retrying with `--clobber` and replacing the published file.
  Retries after any other failure still clobber, since a failed attempt may have landed some files. (#1399)
