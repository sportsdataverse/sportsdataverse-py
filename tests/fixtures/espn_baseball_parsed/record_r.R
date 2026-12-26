#!/usr/bin/env Rscript
# Record baseballr's parsed ESPN baseball tables on committed ESPN responses.
#
#   Rscript tests/fixtures/espn_baseball_parsed/record_r.R <baseballr checkout> [--capture]
#
# baseballr is loaded from the checkout with pkgload::load_all(), and its one HTTP entry point,
# baseballr:::.retry_request(), is replaced by a reader over urls.json: each request is answered
# from the gzipped body under espn/, so R parses exactly the bytes the Python parity tests parse.
# A URL missing from urls.json stops the run. --capture is the only network path: it fetches a
# missing URL from ESPN (one request a second), saves the body under espn/ and adds it to urls.json.
#
# Every call in CALLS writes r/<function>__<argument values>.parquet (a named list writes one file
# per element, suffixed __<element name>; a NULL result writes an empty <...>.null marker).

suppressPackageStartupMessages({
  library(jsonlite)
  library(arrow)
})

args <- commandArgs(trailingOnly = TRUE)
if (length(args) < 1L) stop("usage: record_r.R <baseballr checkout> [--capture]")
bbr_dir <- normalizePath(args[[1]])
capture <- "--capture" %in% args

here <- local({
  f <- sub("^--file=", "", grep("^--file=", commandArgs(FALSE), value = TRUE))
  dirname(normalizePath(f))
})
urls_path <- file.path(here, "urls.json")
espn_dir <- file.path(here, "espn")
out_dir <- file.path(here, "r")
dir.create(espn_dir, showWarnings = FALSE)
dir.create(out_dir, showWarnings = FALSE)

# URL -> fixture key: drop the scheme, the lang/region query parameters baseballr's core helpers
# add, and sort the rest, so http/https and parameter order do not matter. The Python tests build
# the same key (tests/espn_baseball_parsed/_fixtures.py).
url_key <- function(url) {
  url <- sub("^https?://", "", url)
  parts <- strsplit(url, "?", fixed = TRUE)[[1]]
  path <- sub("/+$", "", parts[[1]])
  if (length(parts) < 2L || !nzchar(parts[[2]])) return(path)
  q <- strsplit(parts[[2]], "&", fixed = TRUE)[[1]]
  q <- q[nzchar(q) & !grepl("^(lang|region)=", q)]
  if (length(q) == 0L) return(path)
  paste0(path, "?", paste(sort(q), collapse = "&"))
}
key_file <- function(key) {
  stem <- gsub("[^A-Za-z0-9]+", "_", sub("^[^/]+/", "", key))
  if (nchar(stem) > 120L) stem <- substr(stem, nchar(stem) - 119L, nchar(stem))
  paste0(stem, ".json.gz")
}

urls <- if (file.exists(urls_path)) jsonlite::read_json(urls_path) else list()

fake_retry_request <- function(url, params = list(), headers = NULL, timeout = 60, proxy = NULL) {
  full <- url
  if (length(params) > 0L) {
    q <- paste0(names(params), "=", vapply(params, as.character, character(1)), collapse = "&")
    full <- paste0(url, if (grepl("?", url, fixed = TRUE)) "&" else "?", q)
  }
  key <- url_key(full)
  hit <- urls[[key]]
  if (is.null(hit)) {
    if (!capture) stop("no fixture for ", key, " (run with --capture)")
    Sys.sleep(1)
    resp <- httr2::request(full) |>
      httr2::req_user_agent("sdv-py parity fixtures") |>
      httr2::req_timeout(60) |>
      httr2::req_error(is_error = function(resp) FALSE) |>
      httr2::req_perform()
    status <- httr2::resp_status(resp)
    body <- httr2::resp_body_raw(resp)
    file <- key_file(key)
    con <- gzfile(file.path(espn_dir, file), "wb")
    writeBin(body, con)
    close(con)
    hit <- list(file = file, status = status)
    urls[[key]] <<- hit
    jsonlite::write_json(urls[order(names(urls))], urls_path, auto_unbox = TRUE, pretty = TRUE)
    message("captured ", status, " ", key)
  }
  con <- gzfile(file.path(espn_dir, hit$file), "rb")
  body <- readBin(con, "raw", n = 64L * 1024L * 1024L)
  close(con)
  httr2::response(
    status_code = as.integer(hit$status), url = full,
    headers = list(`Content-Type` = "application/json"), body = body
  )
}

pkgload::load_all(bbr_dir, quiet = TRUE, export_all = FALSE)
ns <- asNamespace("baseballr")
unlockBinding(".retry_request", ns)
assign(".retry_request", fake_retry_request, envir = ns)
lockBinding(".retry_request", ns)

MLB <- c(regular = 401569534, postseason = 401701044, extra = 401569560)
COLLEGE <- c(regular = 401632269, postseason = 401675653, extra = 401628775, sparse = 401627878)
# More games for the win probability, betting and game-extras tables: one with a 2023 pickcenter
# (consensus, teamrankings, ...), one with a 2026 DraftKings one, and a 2012 game ESPN keeps no win
# probability for.
MLB_EXTRAS <- c(MLB, odds_2023 = 401472391, odds_2026 = 401816535, no_wp = 320710131)
# One batter and one pitcher per game for the per-player core endpoints.
MLB_PLAYERS <- list(
  list(event_id = 401701044, team_id = 10, athlete_id = 33192),
  list(event_id = 401701044, team_id = 10, athlete_id = 32081)
)
COLLEGE_PLAYERS <- list(
  list(event_id = 401675653, team_id = 199, athlete_id = 54809),
  list(event_id = 401675653, team_id = 199, athlete_id = 52628)
)

# The season, week, team and player tables. ESPN fills most of them for some seasons only, so each
# call names a season that has rows: contracts to 2017, free agents 2008-2018, MLB rankings to 2013.
r_call <- function(fn, ...) list(fn = fn, args = list(...))
SEASON_CALLS <- list(
  r_call("espn_mlb_draft_status", season = 2025),
  r_call("espn_mlb_player_eventlog_v2", athlete_id = 33192, season = 2025),
  r_call("espn_mlb_player_contract", athlete_id = 33192, season = 2017),
  r_call("espn_mlb_futures", season = 2026),
  r_call("espn_mlb_team_depthchart", team_id = 10, season = 2025),
  r_call("espn_mlb_team_season_roster", team_id = 10, season = 2025),
  r_call("espn_mlb_team_current_roster", team_id = 10),
  r_call("espn_mlb_team_stats", team_id = 10, year = 2025),
  r_call("espn_mlb_team_stats", team_id = 10, year = 2025, season_type = "postseason", total = TRUE),
  r_call("espn_mlb_freeagents", season = 2008),
  r_call("espn_mlb_season_leaders", season = 2025, season_type = 2),
  r_call("espn_mlb_season_leaders", season = 2025, season_type = 3),
  r_call("espn_mlb_season_rankings", season = 2013),
  r_call("espn_mlb_season_ranking", ranking_id = 1, season = 2013),
  r_call("espn_mlb_week_rankings", week = 5, season = 2013),
  r_call("espn_mlb_week_ranking", ranking_id = 1, week = 5, season = 2013),
  r_call("espn_mlb_team_record_detail", team_id = 10, season = 2025, record_id = 0),
  r_call("espn_mlb_team_season_profile", team_id = 10, season = 2025),
  r_call("espn_mlb_team_season_statistics", team_id = 10, season = 2025),
  r_call("espn_mlb_athletes_index", season = 2025, limit = 150),
  r_call("espn_mlb_coaches", season = 2025),
  r_call("espn_college_baseball_season_rankings", season = 2025),
  r_call("espn_college_baseball_season_ranking", ranking_id = 10543, season = 2025),
  r_call("espn_college_baseball_week_rankings", week = 5, season = 2025),
  r_call("espn_college_baseball_week_ranking", ranking_id = 10543, week = 5, season = 2025),
  r_call("espn_college_baseball_team_record_detail", team_id = 199, season = 2025, record_id = 0),
  r_call("espn_college_baseball_team_season_profile", team_id = 199, season = 2025),
  r_call("espn_college_baseball_team_season_roster", team_id = 199, season = 2025),
  r_call("espn_college_baseball_team_season_statistics", team_id = 199, season = 2016),
  r_call("espn_college_baseball_teams")
)

CALLS <- c(
  lapply(MLB, function(g) list(fn = "espn_mlb_team_box", args = list(game_id = g))),
  lapply(MLB, function(g) list(fn = "espn_mlb_player_box", args = list(game_id = g))),
  lapply(COLLEGE, function(g) list(fn = "espn_college_baseball_team_box", args = list(game_id = g))),
  lapply(COLLEGE, function(g) list(fn = "espn_college_baseball_player_box", args = list(game_id = g))),
  lapply(MLB, function(g) list(fn = "espn_mlb_pbp", args = list(game_id = g))),
  lapply(COLLEGE, function(g) list(fn = "espn_college_baseball_pbp", args = list(game_id = g))),
  lapply(MLB, function(g) list(fn = "espn_mlb_game_all", args = list(game_id = g))),
  lapply(COLLEGE, function(g) list(fn = "espn_college_baseball_game_all", args = list(game_id = g))),
  lapply(MLB_EXTRAS, function(g) list(fn = "espn_mlb_wp", args = list(game_id = g))),
  lapply(MLB_EXTRAS, function(g) list(fn = "espn_mlb_betting", args = list(game_id = g))),
  lapply(MLB_EXTRAS, function(g) list(fn = "espn_mlb_game_info", args = list(game_id = g))),
  lapply(MLB_EXTRAS, function(g) list(fn = "espn_mlb_game_probables", args = list(game_id = g))),
  # ESPN keeps odds records for a few team seasons only: the second call is a 404
  list(list(fn = "espn_mlb_team_odds_records", args = list(team_id = 13, season = 2026))),
  list(list(fn = "espn_mlb_team_odds_records", args = list(team_id = 24, season = 2024))),
  lapply(c(10, 19), function(t) list(fn = "espn_mlb_game_team_score", args = list(event_id = 401701044, team_id = t))),
  lapply(c(10, 19), function(t) list(fn = "espn_mlb_game_team_records", args = list(event_id = 401701044, team_id = t))),
  lapply(c(199, 123), function(t) {
    list(fn = "espn_college_baseball_game_team_score", args = list(event_id = 401675653, team_id = t))
  }),
  lapply(c(199, 123), function(t) {
    list(fn = "espn_college_baseball_game_team_records", args = list(event_id = 401675653, team_id = t))
  }),
  lapply(MLB_PLAYERS, function(a) list(fn = "espn_mlb_game_player_box", args = a)),
  lapply(MLB_PLAYERS, function(a) list(fn = "espn_mlb_game_team_roster_entry", args = a)),
  lapply(COLLEGE_PLAYERS, function(a) list(fn = "espn_college_baseball_game_player_box", args = a)),
  lapply(COLLEGE_PLAYERS, function(a) list(fn = "espn_college_baseball_game_team_roster_entry", args = a)),
  SEASON_CALLS
)

# Derived payloads (derived/*.json.gz, written by tests/espn_baseball_parsed/make_derived.py from a
# committed response): baseballr's exported helper over each, for a code path no real response
# reaches. away_first: 401569534 with the header's two competitors in the other order.
DERIVED <- list(
  list(fn = "helper_espn_mlb_pbp", file = "mlb_summary_401569534_away_first.json.gz")
)

write_one <- function(x, stem) {
  # a re-recorded call can change between NULL and a frame: never leave the other artifact behind
  unlink(file.path(out_dir, paste0(stem, c(".null", ".parquet"))))
  # a wrapper that found nothing returns NULL or a frame with no columns
  if (is.null(x) || ncol(x) == 0L) {
    file.create(file.path(out_dir, paste0(stem, ".null")))
    return(invisible())
  }
  x <- as.data.frame(x)
  attr(x, "baseballr_type") <- NULL
  attr(x, "baseballr_timestamp") <- NULL
  # a list column of objects (ESPN's logos, records, links) is stored as JSON text
  for (col in names(x)) {
    if (is.list(x[[col]]) && !is.data.frame(x[[col]]) && !all(vapply(x[[col]], function(v) is.null(v) || is.atomic(v), logical(1)))) {
      x[[col]] <- vapply(x[[col]], function(v) as.character(jsonlite::toJSON(v, auto_unbox = TRUE)), character(1))
    }
  }
  arrow::write_parquet(x, file.path(out_dir, paste0(stem, ".parquet")))
}

for (call in CALLS) {
  stem <- paste(c(call$fn, vapply(call$args, as.character, character(1))), collapse = "__")
  res <- do.call(getExportedValue("baseballr", call$fn), call$args)
  if (is.data.frame(res) || is.null(res)) {
    write_one(res, stem)
  } else {
    for (nm in names(res)) write_one(res[[nm]], paste0(stem, "__", nm))
  }
  message("recorded ", stem)
}

for (call in DERIVED) {
  con <- gzfile(file.path(here, "derived", call$file), "rb")
  text <- rawToChar(readBin(con, "raw", n = 64L * 1024L * 1024L))
  close(con)
  Encoding(text) <- "UTF-8"
  stem <- paste0(call$fn, "__", sub("[.]json[.]gz$", "", call$file))
  write_one(getExportedValue("baseballr", call$fn)(text), stem)
  message("recorded ", stem)
}
