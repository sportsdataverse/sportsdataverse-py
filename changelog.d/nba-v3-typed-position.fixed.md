- **NBA/WNBA/G League:** `enhanced_pbp_from_payload` sorts an Instant Replay row that v3 `actionId` lists on the
  wrong side of a shot back to where it was typed, when its posted score confirms that slot, flagged
  `replay_at_typed_position` in `order_repair` (NBA 97 games, WNBA 15, until republished). (#1494)
- **NBA/WNBA/G League:** the same score-confirmed placement applies to a period's start or end row, flagged
  `period_row_at_typed_position` (NBA 10 games). (#1494)
- **NBA/WNBA/G League:** a clock tick's free throws that `actionId` lists out of typed order (a reversed trip, or one
  shooter's technicals after another's) sort as typed, with the rows typed between them, when the free throws' posted
  scores confirm it, flagged `ft_in_typed_order` (NBA 17 games, WNBA 3). (#1494)
