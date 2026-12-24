"""Build the ``mlb_lahman`` release: the Lahman Baseball Database as parquet, one file per table.

SABR publishes the database as CSV files in a shared folder that is for people, not programs (its robots.txt closes
the download route), so this tool downloads nothing. Once a year, by hand: open
https://sabr.org/lahman-database/, download the comma-delimited version, unzip it, then run::

    uv run python tools/build_lahman.py --csv-dir lahman_2025 --edition 2025 --out build/mlb_lahman   # build only
    uv run python tools/build_lahman.py --out build/mlb_lahman --upload-only                          # publish it

Values are SABR's own. What changes is the form: snake_case column names (:func:`column_name`), whole numbers, dates
and Y/N flags typed, blanks null, and spaces around text trimmed. ``NA`` is the National Association, never a null.
The build stops, and publishes nothing, when a header changes or a table breaks a check in :func:`check`.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, NamedTuple

import polars as pl

TAG = "mlb_lahman"
REPO = "sportsdataverse/sportsdataverse-data"
#: The credit the license asks for. It goes on anything built from these tables, under the same license.
LAHMAN_NOTICE = (
    "The Lahman Baseball Database is copyright 1996-{edition} by SABR, via generous donation from Sean Lahman, and "
    "licensed under a Creative Commons Attribution-ShareAlike 3.0 Unported License "
    "(https://creativecommons.org/licenses/by-sa/3.0/). Source: https://sabr.org/lahman-database/"
)

_BATTING = "G AB R H 2B 3B HR RBI SB CS BB SO IBB HBP SH SF GIDP"
_PITCHING = "W L G GS CG SHO SV IPouts H ER HR BB SO BAOpp ERA IBB WP HBP BK BFP GF R SH SF GIDP"
_FIELDING = "playerID yearID stint teamID lgID POS G GS InnOuts PO A E DP PB WP SB CS ZR"


class Table(NamedTuple):
    file: str
    #: The CSV's header, exactly.
    header: str
    #: The source columns no two rows share.
    key: str
    #: Rows in the 2025 edition. A later edition may fix a few away, not lose many.
    rows: int


TABLES = {
    "people": Table(
        "People",
        "ID playerID birthYear birthMonth birthDay birthCity birthCountry birthState deathYear deathMonth deathDay "
        "deathCountry deathState deathCity nameFirst nameLast nameGiven weight height bats throws debut bbrefID "
        "finalGame retroID",
        "playerID",
        24270,
    ),
    "teams": Table(
        "Teams",
        "yearID lgID teamID franchID divID Rank G Ghome W L DivWin WCWin LgWin WSWin R AB H 2B 3B HR BB SO SB CS HBP SF "
        "RA ER ERA CG SHO SV IPouts HA HRA BBA SOA E DP FP name park attendance BPF PPF teamIDBR teamIDlahman45 "
        "teamIDretro",
        "yearID teamID",
        3614,
    ),
    "teams_franchises": Table("TeamsFranchises", "franchID franchName active NAassoc", "franchID", 203),
    "teams_half": Table("TeamsHalf", "yearID lgID teamID Half divID DivWin Rank G W L", "yearID teamID Half", 142),
    "parks": Table("Parks", "ID parkalias parkkey parkname city state country", "parkkey", 345),
    "home_games": Table(
        "HomeGames",
        "yearkey leaguekey teamkey parkkey spanfirst spanlast games openings attendance",
        "yearkey teamkey parkkey",
        3303,
    ),
    "batting": Table("Batting", f"playerID yearID stint teamID lgID {_BATTING}", "playerID yearID stint", 128598),
    "pitching": Table("Pitching", f"playerID yearID stint teamID lgID {_PITCHING}", "playerID yearID stint", 57630),
    "fielding": Table("Fielding", _FIELDING, "playerID yearID stint POS", 174332),
    "fielding_of": Table("FieldingOF", "playerID yearID stint Glf Gcf Grf", "playerID yearID stint", 12028),
    "fielding_of_split": Table("FieldingOFsplit", _FIELDING, "playerID yearID stint POS", 45147),
    "appearances": Table(
        "Appearances",
        "yearID teamID lgID playerID G_all GS G_batting G_defense G_p G_c G_1b G_2b G_3b G_ss G_lf G_cf G_rf G_of G_dh "
        "G_ph G_pr",
        "yearID teamID playerID",
        128512,
    ),
    "managers": Table(
        "Managers", "playerID yearID teamID lgID inseason G W L rank plyrMgr", "playerID yearID teamID inseason", 4410
    ),
    "managers_half": Table(
        "ManagersHalf",
        "playerID yearID teamID lgID inseason half G W L rank",
        "playerID yearID teamID inseason half",
        93,
    ),
    "batting_post": Table(
        "BattingPost", f"yearID round playerID teamID lgID {_BATTING}", "yearID round playerID teamID", 18687
    ),
    "pitching_post": Table(
        "PitchingPost", f"playerID yearID round teamID lgID {_PITCHING}", "playerID yearID round teamID", 7474
    ),
    "fielding_post": Table(
        "FieldingPost",
        "playerID yearID teamID lgID round POS G GS InnOuts PO A E DP TP PB SB CS",
        "playerID yearID round teamID POS",
        17934,
    ),
    "series_post": Table(
        "SeriesPost",
        "yearID round teamIDwinner lgIDwinner teamIDloser lgIDloser wins losses ties",
        "yearID round teamIDwinner teamIDloser",
        440,
    ),
    "all_star": Table(
        "AllstarFull",
        "playerID yearID gameNum gameID teamID lgID GP startingPos",
        "playerID yearID gameNum gameID lgID",
        6425,
    ),
    "awards_players": Table(
        "AwardsPlayers", "playerID awardID yearID lgID tie notes", "playerID awardID yearID lgID notes", 12667
    ),
    "awards_managers": Table(
        "AwardsManagers", "playerID awardID yearID lgID tie notes", "playerID awardID yearID lgID", 232
    ),
    "awards_share_players": Table(
        "AwardsSharePlayers",
        "awardID yearID lgID playerID pointsWon pointsMax votesFirst",
        "awardID yearID lgID playerID",
        7613,
    ),
    "awards_share_managers": Table(
        "AwardsShareManagers",
        "awardID yearID lgID playerID pointsWon pointsMax votesFirst",
        "awardID yearID lgID playerID",
        539,
    ),
    "hall_of_fame": Table(
        "HallOfFame",
        "playerID yearid votedBy ballots needed votes inducted category needed_note",
        "playerID yearid votedBy category",
        6426,
    ),
    "college_playing": Table("CollegePlaying", "playerID schoolID yearID", "playerID schoolID yearID", 17687),
    "schools": Table("Schools", "schoolID name_full city state country", "schoolID", 1287),
    "salaries": Table("Salaries", "yearID teamID lgID playerID salary", "yearID teamID playerID", 26428),
}

#: Source names that snake_case does not settle, and one name where the source spells a column more than one way.
_RENAMED = {
    "2B": "doubles",
    "3B": "triples",
    "yearid": "year_id",
    "yearkey": "year_id",
    "leaguekey": "lg_id",
    "teamkey": "team_id",
    "parkkey": "park_key",
    "parkname": "park_name",
    "parkalias": "park_alias",
    "spanfirst": "span_first",
    "spanlast": "span_last",
    "IPouts": "ip_outs",
    "BAOpp": "ba_opp",
    "Ghome": "g_home",
    "Glf": "g_lf",
    "Gcf": "g_cf",
    "Grf": "g_rf",
    "NAassoc": "na_assoc",
    "WCWin": "wc_win",
    "WSWin": "ws_win",
    "teamIDBR": "team_id_br",
    "teamIDlahman45": "team_id_lahman45",
    "teamIDretro": "team_id_retro",
}
#: Every other column is a whole number.
_TEXT = set(
    "player_id team_id lg_id franch_id div_id park_key school_id award_id game_id retro_id bbref_id team_id_br "
    "team_id_lahman45 team_id_retro team_id_winner team_id_loser lg_id_winner lg_id_loser na_assoc franch_name active "
    "name park park_name park_alias name_full name_first name_last name_given city state country birth_city birth_state "
    "birth_country death_city death_state death_country bats throws pos starting_pos round notes voted_by category "
    "needed_note".split()
)
_FLOAT = {"era", "ba_opp", "fp"}
_DATE = {"debut", "final_game", "span_first", "span_last"}
_FLAG = {"div_win", "wc_win", "lg_win", "ws_win", "inducted", "tie", "plyr_mgr"}


def column_name(source: str) -> str:
    """The snake_case name of a source column: ``playerID`` is ``player_id``, ``2B`` is ``doubles``."""
    if source in _RENAMED:
        return _RENAMED[source]
    return re.sub(r"(?<=[a-z])(?=[A-Z])|(?<=ID)(?=[a-z])", "_", source).lower()


def _dtype(column: str) -> pl.DataType:
    if column in _TEXT:
        return pl.String()
    if column in _FLOAT:
        return pl.Float64()
    if column in _DATE:
        return pl.Date()
    return pl.Boolean() if column in _FLAG else pl.Int64()


#: Tables that stop before the edition's season: split seasons, positions before 1956, and two SABR no longer updates.
ENDED = {"teams_half", "managers_half", "fielding_of", "college_playing", "salaries"}

SCHEMAS: dict[str, dict[str, pl.DataType]] = {
    name: {column_name(c): _dtype(column_name(c)) for c in table.header.split()} for name, table in TABLES.items()
}

#: The key columns that may be blank. A blank in any other key column stops the build.
BLANK_KEYS = {
    ("all_star", "game_num"),
    ("all_star", "game_id"),
    ("awards_players", "notes"),
    ("college_playing", "year_id"),
}
#: The three team seasons whose home runs are not the sum of their batters' in the 2025 edition, by one each.
HOME_RUNS_OFF = {(1912, "CHN"), (1913, "NY1"), (1914, "BUF")}
#: Player seasons that two tables may disagree on. The most in the 2025 edition is 8, of 128,512.
STRAY = 20


class CheckError(SystemExit):
    """A table is not what it should be: nothing is published."""


def _stop(message: str) -> None:
    raise CheckError(f"{message}; nothing published")


def _whole(path: Path) -> None:
    """Stop on a file cut short, or a row without the header's number of values: polars would fill in nulls."""
    data = path.read_bytes()
    if not data.endswith(b"\n"):
        _stop(f"{path.name} does not end with a line break, so it may be cut short")
    try:
        rows = csv.reader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
        width = len(next(rows))
        for row in rows:
            if len(row) != width:
                _stop(f"{path.name} line {rows.line_num} has {len(row)} values, not {width}")
    except (UnicodeDecodeError, csv.Error) as error:
        raise CheckError(f"{path.name} is not a UTF-8 CSV file ({error}); nothing published") from error


def read_table(name: str, csv_dir: Path) -> pl.DataFrame:
    """One source CSV, typed. A header or a value that does not fit stops the build."""
    table = TABLES[name]
    path = csv_dir / f"{table.file}.csv"
    if not path.exists():
        _stop(f"{path} is missing")
    _whole(path)
    try:
        raw = pl.read_csv(path, infer_schema=False)
    except pl.exceptions.PolarsError as error:
        raise CheckError(f"{path.name} is not a CSV file ({error}); nothing published") from error
    if raw.columns != table.header.split():
        _stop(f"{path.name} has the columns {raw.columns}, not {table.header.split()}")
    text = raw.rename(column_name).with_columns(pl.all().str.strip_chars().replace("", None))
    typed = []
    for column, dtype in SCHEMAS[name].items():
        value = pl.col(column)
        if dtype == pl.Boolean():
            value = value.replace_strict({"Y": True, "N": False}, return_dtype=pl.Boolean)
        elif dtype == pl.Date():
            value = value.str.to_date("%Y-%m-%d")
        else:
            value = value.cast(dtype)
        typed.append(value)
    try:
        return text.select(typed)
    except pl.exceptions.PolarsError as error:
        raise CheckError(f"{path.name} holds a value of another type ({error}); nothing published") from error


def check(tables: dict[str, pl.DataFrame]) -> None:
    """Stop unless keys are whole and unique, ids resolve, and the tables agree on who played and on home runs."""
    for name, frame in tables.items():
        key = [column_name(c) for c in TABLES[name].key.split()]
        for column in key:
            if frame[column].null_count() and (name, column) not in BLANK_KEYS:
                _stop(f"{name}: {frame[column].null_count()} rows have no {column}")
        repeated = frame.filter(frame.select(key).is_duplicated())
        if repeated.height:
            _stop(f"{name}: {repeated.height} rows share a key {key}, first {repeated.select(key).row(0)}")

    def resolve(name: str, column: str, target: str, target_column: str) -> None:
        unknown = set(tables[name][column].drop_nulls()) - set(tables[target][target_column])
        if unknown:
            _stop(f"{name}: {len(unknown)} {column} values are not in {target}, first {min(unknown)}")

    for name, frame in tables.items():
        if "player_id" in frame.columns:
            resolve(name, "player_id", "people", "player_id")
        # Five All-Star rows, the 1937 and 1939 North-South games, name a side or a club that has no season row.
        if {"year_id", "team_id"} <= set(frame.columns) and name != "all_star":
            unknown = frame.join(tables["teams"], on=["year_id", "team_id"], how="anti")
            if unknown.height:
                first = unknown.select("year_id", "team_id").row(0)
                _stop(f"{name}: {unknown.height} rows name a team season not in teams, first {first}")
    resolve("teams", "franch_id", "teams_franchises", "franch_id")
    resolve("home_games", "park_key", "parks", "park_key")
    resolve("college_playing", "school_id", "schools", "school_id")

    _check_teams(tables)


def _check_teams(tables: dict[str, pl.DataFrame]) -> None:
    """Stop when a team season has no players, when its players differ by table, or its home runs do not add up."""
    team, player = ["year_id", "team_id"], ["year_id", "team_id", "player_id"]
    # The Columbus Turf Club of the 1932 Negro Southern League has a team row and no players.
    played = tables["teams"].filter(~((pl.col("year_id") == 1932) & (pl.col("team_id") == "COT")))
    # A few Negro League teams have no known manager, and home games stop short of the Negro Leagues.
    major = played.filter(pl.col("lg_id").is_in(["AL", "NL"]))
    wanted = dict.fromkeys(("batting", "pitching", "fielding", "appearances"), played)
    for name, teams in (wanted | {"managers": major, "home_games": major}).items():
        missing = teams.join(tables[name], on=team, how="anti")
        if missing.height:
            _stop(f"{name}: {missing.height} team seasons have no rows, first {missing.select(team).row(0)}")

    seen = tables["appearances"]
    for name, games in (("batting", "g_all"), ("pitching", "g_p"), ("fielding", "g_defense")):
        without = seen.filter(pl.col(games) > 0).join(tables[name], on=player, how="anti").height
        unseen = tables[name].select(player).unique().join(seen, on=player, how="anti").height
        if max(without, unseen) > STRAY:
            _stop(f"{name} lacks {without} player seasons that appearances has, and has {unseen} that it lacks")

    batters = tables["batting"].group_by(team).agg(batters=pl.col("hr").sum())
    off = tables["teams"].join(batters, on=team, how="left").filter(pl.col("hr").ne_missing(pl.col("batters")))
    wrong = [row for row in off.select(*team, "hr", "batters").rows() if row[:2] not in HOME_RUNS_OFF]
    if wrong:
        _stop(f"{len(wrong)} teams' home runs are not the sum of their batters', first {wrong[0]}")


def check_edition(tables: dict[str, pl.DataFrame], edition: int) -> None:
    """Stop unless every table has its rows and, where SABR still adds to it, reaches the ``edition`` season."""
    for name, frame in tables.items():
        if frame.height < 0.98 * TABLES[name].rows:
            _stop(f"{name} has {frame.height:,} rows; the 2025 edition had {TABLES[name].rows:,}")
    for name, frame in tables.items():
        if "year_id" not in frame.columns or name in ENDED:
            continue
        # The Hall of Fame votes in January, so a winter edition can hold the next year's ballot.
        expected = (edition, edition + 1) if name == "hall_of_fame" else (edition,)
        if (last := frame["year_id"].max()) not in expected:
            _stop(f"{name} ends in {last}, not {edition}")


README = """# mlb_lahman

The Lahman Baseball Database, {edition} edition (major league seasons 1871 to {edition}, Negro Leagues included), as
{count} parquet files read by sportsdataverse-py's `load_mlb_lahman_*`.

**{notice}**

These files are an adaptation, offered under the same license. Changes from SABR's CSV files: snake_case column names
(`2B` and `3B` are `doubles` and `triples`; the year, league and team columns have one name in every table), typed whole
numbers, dates and Y/N flags, blanks as null, spaces around text trimmed. No value was corrected or added.

- `lg_id` NA is the National Association (1871 to 1875), not a missing value.
- Not kept up by the source: salaries end in 2016, schools and college playing in 2014.
- A null in a statistic means unknown or not kept that season. In flags, dates and notes it can also mean "no" or
  "does not apply" (`tie`, `death_year`, `div_win`).
- Some zeros and one filler also mean unknown: `attendance` 0 before 1912, fielding `inn_outs` 0 in the 1925 NNL and
  ECL, and in the 1914 and 1915 Federal League `bfp` 0 and `ba_opp` 9.99.
- A Negro League team's wins and losses count only games within its league, its players' statistics all major league
  opponents, so its pitchers' wins and losses need not add up to the team's.
- `retro_id` and `bbref_id` in `people` join to Retrosheet, and through the Chadwick register to MLB's player ids.
- Built: {built} (UTC) with `tools/build_lahman.py` in sportsdataverse-py.

| file | rows |
|---|---|
{rows}
"""


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write(tables: dict[str, pl.DataFrame], out: Path, edition: int) -> None:
    """Write the parquet files, ``README.md`` and, last, ``SHA256SUMS``."""
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        _stop(f"{out} is not empty")
    for name, frame in tables.items():
        path = out / f"{name}.parquet"
        frame.write_parquet(path, compression="zstd", compression_level=15)
        if not pl.read_parquet(path).equals(frame):
            _stop(f"{path.name} does not read back as it was written")
    text = README.format(
        edition=edition,
        count=len(tables),
        notice=LAHMAN_NOTICE.format(edition=edition),
        built=datetime.now(timezone.utc).date().isoformat(),
        rows="\n".join(f"| {name}.parquet | {frame.height:,} |" for name, frame in tables.items()),
    )
    (out / "README.md").write_text(text, encoding="utf-8", newline="\n")
    sums = [f"{_sha256(p)}  {p.name}" for p in sorted(out.iterdir())]
    (out / "SHA256SUMS").write_text("\n".join(sums) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(sums))


def upload(out: Path) -> None:
    """Publish a finished build, then compare the sha256 GitHub gives for each file with the build's."""
    import subprocess

    from sportsdataverse.release import _gh_env, _invoke_gh, sportsdataverse_upload

    sums = out / "SHA256SUMS"
    if not sums.exists():
        _stop(f"{out} holds no finished build")
    listed = {name: digest for digest, name in (line.split("  ") for line in sums.read_text("utf-8").splitlines())}
    present = {p.name: _sha256(p) for p in out.iterdir() if p != sums}
    if present != listed:
        _stop(f"{out} is not the build SHA256SUMS describes")
    listed[sums.name] = _sha256(sums)
    # The repository's own license is CC BY 4.0, so the release page itself has to name this one.
    credit = next(
        line for line in (out / "README.md").read_text("utf-8").splitlines() if line.startswith("**The Lahman")
    )
    notes = f"{credit}\n\nThese parquet files are an adaptation, under the same license. README.md lists the changes."
    view = subprocess.run(["gh", "release", "view", TAG, "-R", REPO], capture_output=True, text=True, env=_gh_env())
    if view.returncode and "not found" not in view.stderr.lower():
        raise SystemExit(f"gh release view {TAG} failed: {view.stderr.strip()}")  # auth or network, not absence
    if view.returncode:
        _invoke_gh(["release", "create", TAG, "-R", REPO, "--title", TAG, "--notes", notes])
    else:
        _invoke_gh(["release", "edit", TAG, "-R", REPO, "--notes", notes])
    sportsdataverse_upload([out / n for n in listed], TAG, pkg_function="sportsdataverse.mlb.load_mlb_lahman_*()")
    release: dict[str, Any] = json.loads(_invoke_gh(["api", f"repos/{REPO}/releases/tags/{TAG}"]))
    there = {a["name"]: (a.get("digest") or "").removeprefix("sha256:") for a in release["assets"]}
    left = sorted(n for n, digest in listed.items() if there.get(n) != digest)
    if left:
        raise SystemExit(f"{len(left)} files are not on the release as built ({left[:3]}): run --upload-only again")
    print(f"all {len(listed)} files are on {TAG}, each with the sha256 of the build")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--csv-dir", type=Path, help="the unzipped comma-delimited version, downloaded by hand from SABR")
    ap.add_argument("--edition", type=int, help="the last season in it, such as 2025")
    ap.add_argument("--upload-only", action="store_true", help=f"publish the finished build in --out to {TAG}")
    args = ap.parse_args(argv)
    if args.upload_only:
        upload(args.out)
        return 0
    if not args.csv_dir or not args.edition:
        ap.error("--csv-dir and --edition are required to build")
    tables = {name: read_table(name, args.csv_dir) for name in TABLES}
    check(tables)
    check_edition(tables, args.edition)
    write(tables, args.out, args.edition)
    return 0


if __name__ == "__main__":
    sys.exit(main())
