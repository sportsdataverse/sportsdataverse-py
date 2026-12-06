- **NBA/WNBA:** a v3 `SUB` row now sorts after the outgoing player's own shot, free throw, rebound or
  turnover at that clock (new `order_repair` `own_sub_after_own_events`), unless he comes back on or is
  ejected there or the incoming player already has a row before it. (#1561)
- **NBA/WNBA:** a shooter's own sub no longer moves ahead of his last free throw; the lineup walk took him
  off the floor for his own play. (#1561)
