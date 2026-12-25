- **International basketball:** if you already set `SDV_PY_PROXY`, these leagues now go through that proxy too. To avoid
  it, set the per-source variable instead (`SDV_PY_KENPOM_PROXY`, for example), pass `proxy={}` on a call that
  takes it, or set `CBA_DIRECT=1` for the CBA. The proxy's login is never logged or put in an error. (#2014)
- **International basketball:** an HTTP 403 or a bot-check page (whatever its status) is a refusal and raises after one
  request. EuroLeague and EuroCup requests are 4 seconds apart, counted over both API hosts. (#2014)
