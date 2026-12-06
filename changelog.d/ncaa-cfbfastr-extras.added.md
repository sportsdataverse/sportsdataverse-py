- **CFB:** `to_cfbfastr` carries the NCAA parser's scramble, run / pass direction, pass depth, air yards and
  play-text flags (breakups, hurries, kick events, review, timeout team, spike, targeting, laterals). (#1582)
- **CFB:** `kickoff_tb` / `punt_tb` follow the ESPN processor (2018 fair-catch rule; 53.2% of 2024 kickoffs vs
  ESPN's 53.7%); a wiped-out play is no touchback or scramble; breakup / spike / review stay null on the older
  grammar, while declined / offsetting fouls fall back to the text. (#1582)
