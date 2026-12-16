- **SIHF / TBF:** every `sihf_*` (33) and `tbf_*` (32) wrapper warns `DeprecationWarning` before it requests:
  data.sihf.ch answers 403 "Public access to this API is not allowed" and miniappapi.tbf.org.tr a 403 Cloudflare bot
  challenge on every route (2026-12-15); neither host publishes an open replacement. (#1676)
