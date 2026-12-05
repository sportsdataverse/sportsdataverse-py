- **HTTP:** with `SDV_PY_ESPN_PROXY=1`, a request both ESPN Site API hosts refuse (403) is tried once via ProxyBonanza,
  then Decodo, with credentials read from the environment; the proxy that answers is used first for 30 minutes.
  A caller's own `proxy=` and Core v2 are never proxied. (#1517)
