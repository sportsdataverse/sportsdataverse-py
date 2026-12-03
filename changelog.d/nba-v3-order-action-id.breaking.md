- **NBA/WNBA/G League:** `enhanced_pbp_from_payload` orders rows within a clock tick by v3 `actionId`, not
  `actionNumber`; a sub typed between a trip's free throws moves just before the last one, flagged in the new
  `order_repair` column. Row order and `order_index` change in every season until republished. (#1473)
