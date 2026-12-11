- **NBA game impact and EPV:** lineups join the pbp on its row key `(game_id, order_index)` when both releases come
  from one build; a null or misaligned one logs a warning and joins on `action_number`, as does a release without it.
  Output is unchanged (a pair shares its ten). `PIPELINE_VERSION` is 8 (#1550 and the event-order fixes). (#1623)
