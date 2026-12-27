- **International basketball:** if you already set `SDV_PY_PROXY`, readers on the shared session now go through that
  proxy too. To avoid it, set the per-source variable instead (`SDV_PY_KENPOM_PROXY`, for example), pass `proxy={}` on
  a call that takes it, or set `CBA_DIRECT=1` for the CBA. The proxy's login is never logged or shown. (#2014)
- **International basketball:** readers on the shared session raise after one HTTP 403 or bot-check page, but SCB sends
  a 403 once more with a new secret. Readers not on it still retry a bot-check 503: pleagueofficial.com, Unrivaled and
  FIBA game pages. (#2014)
- **EuroLeague and EuroCup:** requests are 4 seconds apart, counted over both API hosts. (#2014)
