- **HTTP:** a 403 from `site.api.espn.com` is tried once, with no wait, on `site.web.api.espn.com` (and the
  reverse), which serves the same JSON; the refusing host is skipped for 30 minutes, and `SDV_PY_ESPN_TWIN=0` turns
  it off. Since 2026-12-02 `site.api` refuses DigitalOcean IPs. (#1475)
