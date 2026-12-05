- **Sources:** football and basketball dispatch give the non-ESPN sources one wall-clock budget
  (`SDV_PY_SOURCE_TIMEOUT`, default 15 s, `0` = off) and football's id-map read 5 s with no retry, so a stalled
  alternate host or Data API hands over to ESPN instead of holding the request through every retry. (#1505)
