# Record the nflWAR golden output for tests/nfl/test_nfl_player_war.py.
#
# Runs the nflWAR R package's own pipeline (ryurko/nflWAR @ 3bbaad6, sourced from a local checkout) on a
# real slice of SDV's nfl_model_pbp, mapped onto the nflscrapR column names nflWAR expects. The Python
# port must reproduce these player tables.
#
# Usage:
#   Rscript record_golden.R <nflWAR checkout> <fixture dir> [<pbp tag> [<max week>]]
#
# Reads  <fixture dir>/model_pbp_<pbp tag>.parquet (default 2017_w01_06) and rosters_<season>.parquet,
# keeping weeks up to <max week> when given. Writes golden_nflwar_<out tag>.csv and
# golden_nflwar_<out tag>_models.csv, where <out tag> is the pbp tag, or <season>_w01_<max week> with a
# week cut. The recorded goldens:
#   Rscript record_golden.R <nflWAR> <dir>                     # 2017_w01_06
#   Rscript record_golden.R <nflWAR> <dir> 2017_w01_06 2       # 2017_w01_02, a part season
#   Rscript record_golden.R <nflWAR> <dir> 2015                # 2015, a full season
#
# Two deliberate mappings, mirrored in sportsdataverse/nfl/nfl_player_war.py:
# - Shotgun_Ind / No_Huddle_Ind come from the pbp's `shotgun` / `no_huddle` flags rather than a grep of
#   `desc` (nflWAR's add_model_variables greps the nflscrapR description text).
# - PlayType is rebuilt from nflfastR fields: a sack is "Sack" (nflfastR files it under play_type
#   "pass"), a scramble is "Run" (nflfastR play_type "run"), two-point tries are dropped.
# Player ids stand in for nflWAR's "Name-ID" keys, so replacement-level ties break by id.
#
# nflWAR uses dplyr's underscore verbs (filter_, arrange_), which dplyr 1.2 removed; the shims at the
# bottom restate those three functions with the same logic on current dplyr.

suppressPackageStartupMessages({
  library(dplyr)
  library(arrow)
})

args <- commandArgs(trailingOnly = TRUE)
nflwar_dir <- args[1]
fixture_dir <- args[2]
pbp_tag <- if (length(args) >= 3) args[3] else "2017_w01_06"
max_week <- if (length(args) >= 4) as.integer(args[4]) else NA_integer_

for (f in c("model_functions.R", "replacement_level_functions.R", "war_functions.R")) {
  source(file.path(nflwar_dir, "R", f))
}

# --- shims for the removed dplyr underscore verbs (same logic as nflWAR) ---------------------------
find_percentage_replacement_QB <- function(qb_team_table, attempt_type, attempt_percent) {
  nfl_level_qbs <- qb_team_table %>%
    dplyr::filter(.data[[attempt_type]] >= attempt_percent) %>%
    dplyr::distinct(Player_ID_Name) %>%
    dplyr::pull(Player_ID_Name)
  qb_team_table %>%
    dplyr::filter(!(Player_ID_Name %in% nfl_level_qbs)) %>%
    dplyr::distinct(Player_ID_Name) %>%
    dplyr::pull(Player_ID_Name)
}
create_percentage_replacement_fn <- function(attempt_type, attempt_percent) {
  function(model_data_list) {
    find_percentage_replacement_QB(create_QB_team_table(model_data_list), attempt_type, attempt_percent)
  }
}
create_league_replacement_fn <- function(replacement_depth, positions, attempt_type, combine_wrte = 0) {
  league_depth <- (replacement_depth * 32) + 1
  grab <- function(tbl) {
    tbl <- tbl %>% dplyr::arrange(dplyr::desc(.data[[attempt_type]]))
    tbl %>% dplyr::slice(league_depth:dplyr::n()) %>% dplyr::pull(Player_ID_Name)
  }
  if ("QB" %in% positions) return(function(m) grab(m$QB_table))
  if (all(positions %in% c("RB", "FB"))) return(function(m) grab(m$RB_table))
  if ("WR" %in% positions && combine_wrte == 0) return(function(m) grab(m$WR_table))
  if ("TE" %in% positions && combine_wrte == 0) return(function(m) grab(m$TE_table))
  function(m) grab(dplyr::bind_rows(m$TE_table, m$WR_table))
}

# --- map SDV model pbp onto the nflscrapR names ---------------------------------------------------
pbp <- as.data.frame(read_parquet(file.path(fixture_dir, sprintf("model_pbp_%s.parquet", pbp_tag))))
season <- unique(pbp$season)
stopifnot(length(season) == 1)
if (!is.na(max_week)) pbp <- pbp[pbp$week <= max_week, ]
out_tag <- if (is.na(max_week)) pbp_tag else sprintf("%d_w01_%02d", season, max_week)
rosters <- as.data.frame(read_parquet(file.path(fixture_dir, sprintf("rosters_%d.parquet", season))))

pbp <- pbp %>%
  dplyr::filter(season_type == "REG", two_point_attempt == 0) %>%
  dplyr::mutate(
    PlayType = dplyr::case_when(
      sack == 1 ~ "Sack",
      play_type == "pass" ~ "Pass",
      play_type == "run" ~ "Run",
      TRUE ~ NA_character_
    ),
    Sack = as.numeric(sack == 1),
    Reception = as.numeric(complete_pass == 1),
    QBHit = qb_hit,
    AirYards = air_yards,
    PassLocation = pass_location,
    RunLocation = run_location,
    RunGap = run_gap,
    EPA = epa, WPA = wpa, airEPA = air_epa, yacEPA = yac_epa, airWPA = air_wpa, yacWPA = yac_wpa,
    DefensiveTeam = defteam,
    HomeTeam = home_team,
    GameID = game_id,
    Passer_ID = passer_player_id,
    Receiver_ID = receiver_player_id,
    Rusher_ID = dplyr::if_else(sack == 1, passer_player_id, rusher_player_id)
  ) %>%
  dplyr::filter(!is.na(PlayType))

# nflWAR's rosters held only the offensive skill positions
pos <- rosters %>% dplyr::filter(position %in% c("QB", "RB", "FB", "WR", "TE")) %>% dplyr::select(gsis_id, position)
pbp <- pbp %>%
  dplyr::left_join(dplyr::rename(pos, Passer_Position = position), by = c("Passer_ID" = "gsis_id")) %>%
  dplyr::left_join(dplyr::rename(pos, Receiver_Position = position), by = c("Receiver_ID" = "gsis_id")) %>%
  dplyr::left_join(dplyr::rename(pos, Rusher_Position = position), by = c("Rusher_ID" = "gsis_id")) %>%
  dplyr::mutate(
    Passer_ID_Name = Passer_ID,
    Receiver_ID_Name = Receiver_ID,
    Rusher_ID_Name = Rusher_ID
  )

# nflWAR add_model_variables, with the structured shotgun / no-huddle flags
pbp <- pbp %>% dplyr::mutate(
  Shotgun_Ind = as.numeric(shotgun),
  No_Huddle_Ind = as.numeric(no_huddle),
  Home_Ind = ifelse(posteam == HomeTeam, 1, 0),
  airEPA_Result = ifelse(Reception == 1, airEPA, EPA),
  airWPA_Result = ifelse(Reception == 1, airWPA, WPA),
  yacEPA_Result = ifelse(Reception == 1, yacEPA, EPA),
  yacWPA_Result = ifelse(Reception == 1, yacWPA, WPA),
  RunGap = ifelse(RunLocation == "middle", "center", RunGap),
  Team_Side_Gap = paste(posteam, RunLocation, RunGap, sep = "-")
)

# nflWAR prepare_model_data: its rush filter needs non-missing ids, which a missing id fails as NA
source_env <- new.env()
sys.source(file.path(nflwar_dir, "R", "init_data.R"), envir = source_env)
model_data <- source_env$prepare_model_data(pbp)
model_data <- add_position_tables(model_data)

repl_fns <- list(
  "find_replacement_QB" = create_percentage_replacement_fn("Perc_Total_Plays", .1),
  "find_replacement_RB_rec" = create_league_replacement_fn(3, "RB", "Targets"),
  "find_replacement_WR_rec" = create_league_replacement_fn(4, "WR", "Targets"),
  "find_replacement_TE_rec" = create_league_replacement_fn(2, "TE", "Targets"),
  "find_replacement_RB_rush" = create_league_replacement_fn(3, "RB", "Rush_Attempts"),
  "find_replacement_WR_TE_rush" = create_league_replacement_fn(1, "WR", "Rush_Attempts", combine_wrte = 1)
)
wpa_formula_list <- list(
  "air_formula" = as.formula(airWPA_Result ~ Home_Ind + Shotgun_Ind + No_Huddle_Ind + QBHit +
    Receiver_Position + PassLocation + Rush_EPA_Att + (1 | Passer_ID_Name) + (1 | Receiver_ID_Name) +
    (1 | DefensiveTeam)),
  "yac_formula" = as.formula(yacWPA_Result ~ Home_Ind + Shotgun_Ind + No_Huddle_Ind + QBHit +
    AirYards * Receiver_Position + PassLocation + Rush_EPA_Att + (1 | Passer_ID_Name) +
    (1 | Receiver_ID_Name) + (1 | DefensiveTeam)),
  "qb_rush_formula" = as.formula(WPA ~ Home_Ind + Shotgun_Ind + No_Huddle_Ind + Pass_EPA_Att +
    (1 | Rusher_ID_Name) + (1 | DefensiveTeam)),
  "main_rush_formula" = as.formula(WPA ~ Home_Ind + Shotgun_Ind + No_Huddle_Ind + Rusher_Position +
    Pass_EPA_Att + (1 | Team_Side_Gap) + (1 | Rusher_ID_Name) + (1 | DefensiveTeam))
)

res <- model_data %>%
  find_positional_replacement_level(repl_fns) %>%
  estimate_player_value_added(wpa_formula_list) %>%
  calculate_above_replacement() %>%
  convert_prob_to_wins()

cols <- c("Player_ID_Name", "position", "Pass_Attempts", "Rush_Attempts", "Sacks", "Targets",
          "Replacement_Level", "Replacement_Level_Receiver", "Replacement_Level_Rusher",
          "air_iPA", "yac_iPA", "rush_iPA", "air_WAR", "yac_WAR", "rush_WAR", "total_WAR")
out <- list()
for (p in c("QB", "RB", "WR", "TE")) {
  t <- as.data.frame(res[[paste0(p, "_table")]])
  t$position <- p
  for (k in cols) if (!k %in% names(t)) t[[k]] <- NA
  out[[p]] <- t[, cols]
}
golden <- do.call(rbind, out)
golden <- golden[order(golden$position, golden$Player_ID_Name), ]
write.csv(golden, file.path(fixture_dir, sprintf("golden_nflwar_%s.csv", out_tag)), row.names = FALSE)

model_rows <- list()
for (m in c("air_model", "yac_model", "qb_rush_model", "main_rush_model")) {
  vc <- as.data.frame(lme4::VarCorr(res[[m]]))
  model_rows[[m]] <- data.frame(model = m, term = vc$grp, sd = vc$sdcor, nobs = nrow(res[[m]]@frame),
                                reml = lme4::REMLcrit(res[[m]]))
}
write.csv(do.call(rbind, model_rows), file.path(fixture_dir, sprintf("golden_nflwar_%s_models.csv", out_tag)),
          row.names = FALSE)
cat("players", nrow(golden), "\n")
