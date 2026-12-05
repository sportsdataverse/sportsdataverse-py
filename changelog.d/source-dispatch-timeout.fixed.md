- **Football sources:** dispatch gives each non-ESPN adapter a wall-clock budget (`SDV_PY_SOURCE_TIMEOUT`,
  default 10 s, `0` turns it off) and hands over to the next source when it runs out, so a stalled CBS,
  Fox, Yahoo, Shield or NCAA host no longer holds a request through every retry. (#1504)
