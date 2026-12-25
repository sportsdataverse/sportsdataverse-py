- **NBA, WNBA, MBB and WBB:** `espn_<lg>_pbp()` running scores no longer fall in games whose feed is missing
  scoring plays but ends on the final (new `score_source` value `"patched"`); they kept ESPN's falling scores.
  Published files change when they are next rebuilt. (#1955)
