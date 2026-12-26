- **International basketball:** P. LEAGUE+, Unrivaled and the FIBA game pages use `SDV_PY_PROXY` and stop at bot checks.
  `proxy={}` now covers the lookups DBL, FIBA and SCB make first, and TBF takes it. SCB asks again after a 403 only when
  its key was refused. (#2077)
