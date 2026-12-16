- **ESPN:** `espn_transactions_snapshot`, `espn_coaches_snapshot`, `espn_futures_snapshot` and
  `espn_event_odds_snapshot` (with `parse_*_snapshot` flatteners) stamp ESPN's current-state transactions, coaches,
  futures and scoreboard odds with an `as_of_date`; transactions carry a dedupe `transaction_key`. (#1676)
- **Yahoo:** `yahoo_injuries_snapshot`, `yahoo_odds_snapshot` and `yahoo_transactions_snapshot` (with
  `parse_yahoo_*` flatteners) add Yahoo as a second host; Yahoo ids stay in `yahoo_*` columns and reach
  `espn_*team_id` only for NFL and NBA, where the team numbers match. (#1676)
