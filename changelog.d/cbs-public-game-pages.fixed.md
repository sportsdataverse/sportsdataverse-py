- **CBS (NFL + CFB):** the `cbs` football source works again -- the NAPI runtime now sends the public web
  `access_token` (clear/override with `SDV_PY_CBS_ACCESS_TOKEN`), reopening the scoring plays/drives/scoreboard
  routes that answered HTTP 401, and the NFL week-scoreboard id lookup reads the new Next.js card markup (#2415)
