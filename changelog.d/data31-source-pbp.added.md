- **All leagues:** `load_source_pbp(source, seasons)` loads the 16 `source_*_pbp` releases: play-by-play exactly as each
  source supplies it, before any parsing, repair or model. It covers ESPN, NFL.com, the NHL and PWHL feeds, the NBA and
  WNBA stats sites, the MLB Stats API and stats.ncaa.org; `SOURCE_PBP_FIRST_SEASONS` in `sportsdataverse.source_pbp` lists
  each source's first season. (#2359)
