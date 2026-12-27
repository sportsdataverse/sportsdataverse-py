"""Builds the four tables of the injury and career-length study from published files (rules: PLAN.md).

Every builder takes the folder the files were downloaded to and returns one row for each forecast, with the outcome
in ``y`` and the player in ``who``. Seasons are named by the year they end (NBA) or start (NFL).
"""

from __future__ import annotations

from pathlib import Path

import polars as pl

REGULAR = "regular-season"

# First match wins, so a torn ligament that was repaired counts as surgery.
KINDS = {
    "surgery": r"surg|repair|procedure|reconstruct|arthroscop|post-op",
    "tear": r"tear|torn|rupture",
    "fracture": r"fractur|broken|stress reaction",
    "sprain": r"sprain|subluxation|dislocat|separat",
    "strain": r"strain|pull",
    "illness": r"illness|flu|infection|migraine|virus|covid|gastro",
    "concussion": r"concussion",
    "recovery": r"recovery|management|maintenance|reconditioning|return to",
    "soreness": r"sore|pain|tight|spasm|stiff|inflam|tendin|fasciitis|irritation|bursitis|impinge|effusion|swelling",
    "bruise": r"contusion|bruise|laceration",
}
PARTS = {
    "achilles": r"achilles",
    "knee": r"knee|acl|mcl|menisc|patell",
    "ankle_foot": r"ankle|foot|toe|heel|navicular|plantar|metatars",
    "upper_leg": r"hamstring|quad|thigh|groin|adductor|hip|glute",
    "lower_leg": r"calf|shin|tibia|fibula|lower leg|soleus",
    "back": r"back|lumbar|spine|\bdis[ck]\b|neck|cervical",
    "arm_hand": r"shoulder|elbow|wrist|hand|finger|thumb|forearm|bicep|tricep|rotator|clavicle|labr|ucl|arm",
}


def first_match(text: pl.Expr, groups: dict[str, str]) -> pl.Expr:
    """The name of the first pattern the text matches, else ``other``."""
    out = pl.lit("other")
    for name, pattern in reversed(groups.items()):
        out = pl.when(text.str.contains(f"(?i){pattern}")).then(pl.lit(name)).otherwise(out)
    return out


def _read(folder: Path, stem: str, seasons: range) -> pl.DataFrame:
    frames = [pl.read_parquet(folder / f"{stem}_{s}.parquet", use_pyarrow=True) for s in seasons]
    return pl.concat(frames, how="diagonal_relaxed")


def last_report(folder: Path, seasons: range) -> pl.DataFrame:
    """What the last official report before tip-off said about each listed player, one row a player and game date."""
    d = _read(folder, "ir", seasons).filter(pl.col("person_id").is_not_null())
    hour = pl.col("game_time").str.slice(0, 2).cast(pl.Int64, strict=False)
    # Times carry no AM or PM. Nothing starts between 1 and 10 in the morning; 11 and 12 are the early London games.
    tip = pl.col("game_date").cast(pl.Datetime("us")) + pl.duration(
        hours=pl.when(hour <= 10).then(hour + 12).otherwise(hour),
        minutes=pl.col("game_time").str.slice(3, 2).cast(pl.Int64, strict=False),
    )
    listed = pl.col("reason").fill_null("")
    # The league writes "Injury/Illness - " in front of every injury since 2020.
    reason = listed.str.replace(r"(?i)^injury/illness\s*-?\s*", "")
    injury = (
        (pl.col("category") == "Injury/Illness").fill_null(False)
        | listed.str.contains(r"(?i)^injury/illness")
        | listed.str.contains(r"(?i)concussion protocol")
    )
    return (
        d.with_columns(tip=tip, injury=injury, reason=reason)
        .filter(pl.col("tip").is_null() | (pl.col("report_datetime") <= pl.col("tip")))
        .sort("report_datetime")
        .group_by("person_id", "game_date", maintain_order=True)
        .agg(pl.col("current_status", "injury", "reason").last())
        .select(
            player_id="person_id",
            date="game_date",
            listed_out=(pl.col("current_status") == "Out") & pl.col("injury"),
            out_any_reason=pl.col("current_status") == "Out",
            words="reason",
            named_injury="injury",
        )
    )


def birth_dates(folder: Path) -> pl.DataFrame:
    """One birth date a player, from the team rosters."""
    return (
        _read(folder, "ro", range(1997, 2027))
        .select("player_id", born=pl.col("birth_date").str.to_titlecase().str.to_date("%b %d, %Y", strict=False))
        .drop_nulls()
        .unique("player_id", keep="last", maintain_order=True)
    )


def player_games(folder: Path, seasons: range) -> pl.DataFrame:
    """Every regular season game of a team, crossed with the players who played for it that season."""
    sched = _read(folder, "sc", seasons).filter(pl.col("season_type") == REGULAR)
    sides = pl.concat(
        sched.select("season", "game_id", date=pl.col("game_date").str.to_date(), team_id=f"{side}_team_id")
        for side in ("home", "away")
    ).sort("team_id", "date", "game_id")
    sides = sides.with_columns(
        n=pl.int_range(pl.len()).over("season", "team_id"),
        team_games=pl.len().over("season", "team_id"),
        next_date=pl.col("date").shift(-1).over("season", "team_id"),
    )
    logs = (
        _read(folder, "gl", seasons)
        .filter(pl.col("season_type") == REGULAR)
        .select("player_id", "team_id", "game_id", minutes=pl.col("min").cast(pl.Float64))
    )
    played = logs.join(sides.select("game_id", "team_id", "season", "date"), on=["game_id", "team_id"])
    pairs = played.group_by("season", "team_id", "player_id").agg(first=pl.col("date").min())
    # The first game he later plays for someone else ends his time with this team.
    moves = pairs.join(pairs, on=["season", "player_id"], suffix="_other").filter(
        pl.col("team_id") != pl.col("team_id_other"), pl.col("first_other") > pl.col("first")
    )
    left = moves.group_by("season", "team_id", "player_id").agg(left=pl.col("first_other").min())
    # He may come back to a team after playing elsewhere; those rows are dropped with the rest after the move.
    grid = (
        pairs.join(left, on=["season", "team_id", "player_id"], how="left")
        .join(sides, on=["season", "team_id"])
        .filter(pl.col("date") >= pl.col("first"), pl.col("left").is_null() | (pl.col("date") < pl.col("left")))
        .join(logs, on=["player_id", "team_id", "game_id"], how="left")
        .join(last_report(folder, seasons), on=["player_id", "date"], how="left")
        .sort("player_id", "season", "team_id", "n")
    )
    return grid.with_columns(
        played=pl.col("minutes").is_not_null(),
        listed_out=pl.col("listed_out").fill_null(False),
        out_any_reason=pl.col("out_any_reason").fill_null(False),
        named_injury=pl.col("named_injury").fill_null(False),
    )


STINT = ["season", "team_id", "player_id"]


def absences(grid: pl.DataFrame) -> pl.DataFrame:
    """The grid with each injury absence numbered: ``absence`` (its first game's ``n``), ``missed`` so far and ``lasts``."""
    g = grid.with_columns(before=pl.col("played").shift(1).over(STINT))
    starts = ~pl.col("played") & pl.col("before").fill_null(False)
    g = g.with_columns(gap=pl.when(starts).then(pl.col("n")).forward_fill().over(STINT)).with_columns(
        gap=pl.when(~pl.col("played")).then(pl.col("gap"))
    )
    # Only gaps whose first missed game was listed as an injury count.
    hurt = pl.col("listed_out").first().over([*STINT, "gap"])
    g = g.with_columns(absence=pl.when(pl.col("gap").is_not_null() & hurt).then(pl.col("gap")))
    return g.with_columns(
        missed=pl.when(pl.col("absence").is_not_null()).then(pl.col("n") - pl.col("absence") + 1),
        lasts=pl.when(pl.col("absence").is_not_null()).then(pl.len().over([*STINT, "absence"])),
        next_played=pl.col("played").shift(-1).over(STINT),
        next_absence=pl.col("absence").shift(-1).over(STINT),
        next_lasts=pl.when(pl.col("absence").is_not_null())
        .then(pl.len().over([*STINT, "absence"]))
        .shift(-1)
        .over(STINT),
    )


def _with_age(d: pl.DataFrame, folder: Path) -> pl.DataFrame:
    return d.join(birth_dates(folder), on="player_id", how="left").with_columns(
        age=(pl.col("date") - pl.col("born")).dt.total_days() / 365.25
    )


def _recent_minutes(g: pl.DataFrame) -> pl.DataFrame:
    """Average minutes over a player's last ten games (this season, any team) as of each game he played."""
    return (
        g.filter(pl.col("played"))
        .sort("player_id", "date")
        .with_columns(recent=pl.col("minutes").rolling_mean(10, min_samples=1).over("player_id", "season"))
        .select("player_id", "season", last_played="date", recent="recent")
        .unique(["player_id", "season", "last_played"], keep="last", maintain_order=True)
    )


def return_rows(folder: Path, seasons: range) -> pl.DataFrame:
    """Study A: one row for each missed game of an injury absence, and whether he plays in the team's next one."""
    g = absences(player_games(folder, seasons))
    recent = _recent_minutes(g)
    g = g.with_columns(
        last_played=pl.when(pl.col("played")).then(pl.col("date")).forward_fill().over(STINT),
        # For the forecast over five games: their dates, and whether he played in any of them.
        next_dates=pl.concat_list(pl.col("date").shift(-k).over(STINT) for k in range(1, 6)),
        back_in_five=pl.any_horizontal(pl.col("played").shift(-k).over(STINT) for k in range(1, 6)),
    )
    rows = (
        g.filter(pl.col("absence").is_not_null())
        .with_columns(
            words=pl.when(pl.col("named_injury")).then(pl.col("words")).forward_fill().over([*STINT, "absence"])
        )
        .join(recent, on=["player_id", "season", "last_played"], how="left", maintain_order="left")
    )
    return _with_age(rows, folder).select(
        "season",
        "team_id",
        "date",
        "n",
        "absence",
        "missed",
        "recent",
        "age",
        "last_played",
        "next_dates",
        "back_in_five",
        who="player_id",
        kind=first_match(pl.col("words"), KINDS),
        part=first_match(pl.col("words"), PARTS),
        idle=(pl.col("date") - pl.col("last_played")).dt.total_days(),
        wait=(pl.col("next_date") - pl.col("date")).dt.total_days(),
        games_left=pl.col("team_games") - pl.col("n") - 1,
        y=pl.col("next_played"),
    )


def workload_rows(folder: Path, seasons: range) -> pl.DataFrame:
    """Study B: one row for each game played, and whether an injury absence of three games or more starts at the next."""
    g = absences(player_games(folder, seasons))
    by_player = ["player_id", "season"]
    played = (
        g.with_columns(team_last=pl.col("date").shift(1).over(STINT))
        .with_columns(back=pl.col("played") & pl.col("absence").shift(1).over(STINT).is_not_null())
        .filter(pl.col("played"))
        .sort("player_id", "date")
        .with_columns(one=pl.lit(1.0))
    )
    played = played.with_columns(
        recent=pl.col("minutes").rolling_mean(10, min_samples=1).over(by_player),
        back10=pl.col("back").cast(pl.Float64).rolling_max(10, min_samples=1).over(by_player),
        minutes7=pl.col("minutes").rolling_sum_by("date", window_size="7d").over(by_player),
        games7=pl.col("one").rolling_sum_by("date", window_size="7d").over(by_player),
        minutes35=pl.col("minutes").rolling_sum_by("date", window_size="35d").over(by_player),
    )
    # The same measures before the game itself. A player hurt in a game leaves it early, so his minutes in that game
    # say he was hurt, not that he was tired.
    yesterday = pl.col("date").dt.offset_by("-1d")
    played = played.with_columns(
        recent_before=pl.col("minutes").rolling_mean(10, min_samples=1).shift(1).over(by_player),
        minutes7_before=pl.col("minutes").rolling_sum_by("date", window_size="8d").over(by_player) - pl.col("minutes"),
        games7_before=pl.col("one").rolling_sum_by("date", window_size="8d").over(by_player) - 1,
        minutes35_before=pl.col("minutes").rolling_sum_by("date", window_size="36d").over(by_player)
        - pl.col("minutes"),
        second_night=(pl.col("team_last") == yesterday).fill_null(False),
    )
    # Running totals of absences and missed games, read today and a year ago.
    missed = (
        g.filter(pl.col("absence").is_not_null())
        .sort("player_id", "date")
        .select(
            "player_id",
            "date",
            absences=(pl.col("missed") == 1).cast(pl.Int64).cum_sum().over("player_id"),
            games_missed=pl.int_range(1, pl.len() + 1).over("player_id"),
        )
    )
    year = missed.rename({"date": "past", "absences": "absences_past", "games_missed": "missed_past"})
    out = (
        played.with_columns(past=pl.col("date").dt.offset_by("-365d"))
        .sort("date")
        .join_asof(missed.sort("date"), on="date", by="player_id", check_sortedness=False)
        .sort("past")
        .join_asof(year.sort("past"), on="past", by="player_id", check_sortedness=False)
    )
    count = lambda name: pl.col(name).fill_null(0)  # noqa: E731
    later = pl.col("team_games") - pl.col("n") - 1
    return (
        _with_age(out, folder)
        .filter(pl.col("next_played").is_not_null(), later >= 3)
        .select(
            "season",
            "date",
            "age",
            "recent",
            "back10",
            "minutes7",
            "games7",
            "recent_before",
            "minutes7_before",
            "games7_before",
            "second_night",
            who="player_id",
            week_before_before=(pl.col("minutes35_before") - pl.col("minutes7_before")) / 4,
            week_before=(pl.col("minutes35") - pl.col("minutes7")) / 4,
            absences=count("absences") - count("absences_past"),
            games_missed=count("games_missed") - count("missed_past"),
            next_day=(pl.col("next_date") - pl.col("date")).dt.total_days() == 1,
            y=(pl.col("next_lasts").fill_null(0) >= 3),
        )
        .sort("who", "date")
    )


def career_rows(folder: Path, last: int = 2024) -> pl.DataFrame:
    """Study C: one row for each player and regular season, and whether it was his last (none of the next two)."""
    logs = _read(folder, "gl", range(1997, 2027)).filter(pl.col("season_type") == REGULAR)
    length = logs.group_by("season", "team_id").agg(g=pl.col("game_id").n_unique())
    length = length.group_by("season").agg(schedule=pl.col("g").max())
    d = (
        logs.filter(pl.col("min") > 0)
        .group_by("player_id", pl.col("season").cast(pl.Int64))
        .agg(games=pl.len(), minutes=pl.col("min").mean(), points=pl.col("pts").mean(), last=pl.col("game_date").max())
        .join(length.with_columns(pl.col("season").cast(pl.Int64)), on="season")
        .sort("player_id", "season")
        .with_columns(
            seasons_before=pl.int_range(pl.len()).over("player_id"),
            next_season=pl.col("season").shift(-1).over("player_id"),
            last_season=pl.col("season").shift(1).over("player_id"),
            minutes_change=pl.col("minutes").diff().over("player_id"),
            points_change=pl.col("points").diff().over("player_id"),
            early=pl.col("season").min().over("player_id") == 1997,
        )
        .join(birth_dates(folder), on="player_id", how="left")
    )
    consecutive = (pl.col("season") - pl.col("last_season") == 1).fill_null(False)
    return d.filter(pl.col("season") <= last).select(
        "season",
        "seasons_before",
        "early",
        "minutes",
        "points",
        who="player_id",
        # Age on February 1, the way the league counts it.
        age=(pl.date(pl.col("season"), 2, 1) - pl.col("born")).dt.total_days() / 365.25,
        share=pl.col("games") / pl.col("schedule"),
        returning=consecutive,
        minutes_change=pl.when(consecutive).then(pl.col("minutes_change")).otherwise(0.0),
        points_change=pl.when(consecutive).then(pl.col("points_change")).otherwise(0.0),
        y=pl.col("next_season").is_null() | (pl.col("next_season") > pl.col("season") + 2),
    )


NFL_GROUPS = {
    "QB": ["QB"],
    "RB": ["RB", "FB", "HB"],
    "WR": ["WR"],
    "TE": ["TE"],
    "OL": ["T", "G", "C", "OL", "OT", "OG"],
    "DL": ["DE", "DT", "NT", "DL"],
    "LB": ["LB", "OLB", "ILB", "MLB"],
    "DB": ["CB", "S", "SS", "FS", "DB", "SAF"],
    "ST": ["K", "P", "LS"],
}


def nfl_rows(folder: Path, seasons: range) -> pl.DataFrame:
    """Study D: one row for each listed player and week, and whether he was active for the game."""
    key = ["season", "week", "team", "gsis_id"]
    rosters = (
        _read(folder, "wr", seasons)
        .filter(pl.col("game_type") == "REG", pl.col("status").is_in(["ACT", "INA"]), pl.col("gsis_id").is_not_null())
        .with_columns(pl.col("season", "week").cast(pl.Int64))
        .select(*key, active=pl.col("status") == "ACT")
        .unique(key, keep="last", maintain_order=True)
    )
    # A few team weeks, most of them early in 2019, list no inactive player at all: the list is missing, not empty.
    rosters = rosters.filter((~pl.col("active")).any().over("season", "week", "team"))
    before = rosters.select("season", "team", "gsis_id", week=pl.col("week") + 1, inactive_before=~pl.col("active"))
    practice = pl.col("practice_status").fill_null("")
    injury = pl.coalesce("report_primary_injury", "practice_primary_injury").fill_null("")
    position = pl.lit("other")
    for name, members in NFL_GROUPS.items():
        position = pl.when(pl.col("position").is_in(members)).then(pl.lit(name)).otherwise(position)
    return (
        _read(folder, "ni", seasons)
        .filter(pl.col("game_type") == "REG")
        .with_columns(pl.col("season", "week").cast(pl.Int64))
        .sort("date_modified")
        .unique(key, keep="last", maintain_order=True)
        .join(rosters, on=key)
        .join(before, on=key, how="left")
        .select(
            "season",
            "week",
            who="gsis_id",
            # "Note" stands in for a missing game status on six rows of 2024.
            status=pl.col("report_status").replace("Note", None).fill_null("none").str.to_lowercase(),
            practice=pl.when(practice.str.contains("Did Not"))
            .then(pl.lit("none"))
            .when(practice.str.contains("Limited"))
            .then(pl.lit("limited"))
            .when(practice.str.contains("Full"))
            .then(pl.lit("full"))
            .otherwise(pl.lit("unknown")),
            position=position,
            rest=injury.str.contains(r"(?i)not injury|rest|personal"),
            part=first_match(injury, PARTS),
            concussion=injury.str.contains("(?i)concussion"),
            illness=injury.str.contains("(?i)illness"),
            inactive_before=pl.col("inactive_before").fill_null(False),
            y=pl.col("active"),
        )
        .sort("season", "week", "who")
    )
