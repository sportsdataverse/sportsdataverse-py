- **NBA/WNBA:** a v3 `SUB` row now sorts after the outgoing player's own shot, free throw, rebound or
  turnover at that clock (new `order_repair` `own_sub_after_own_events`), and a shooter's own sub no longer
  moves ahead of his last free throw; the lineup walk took him off the floor for his own play. (#1561)
