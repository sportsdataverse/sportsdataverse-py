- **NBA game impact and EPV:** lineups join the pbp on its row key `(game_id, order_index)` when both releases
  come from one build, else on `action_number` with a logged warning; output is unchanged (a pair shares its ten).
  `PIPELINE_VERSION` is 8: #1550 and the event-order fixes changed compiled possessions without a bump. (#1623)
