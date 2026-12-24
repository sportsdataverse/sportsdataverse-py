"""Build the ``mlb_retrosheet`` release: Retrosheet's tables as parquet, in the ``load_mlb_retrosheet_*`` dtypes.

Files, all named ``retrosheet_<table>``:

- one per season (``retrosheet_plays_2023.parquet``): ``plays``, ``batting``, ``pitching``, ``fielding`` and
  ``team_stats``, each the loader's rows with a ``season`` column added;
- one for every season: ``games``, ``players``, ``rosters``, ``schedules``, ``game_logs`` (a ``kind`` column tells the
  regular season from the postseason and All-Star logs) and the reference tables (``people``, ``ballparks`` ...);
- ``subsets``: the game ids of each of Retrosheet's special sets (no-hitters, cycles ...), whose rows are already in
  the season files;
- ``wpbl_<table>``: the Women's Pro Baseball League;
- ``README.md`` with Retrosheet's notice, and ``SHA256SUMS``.

The raw event files are left out: ``plays`` and the box score tables are what they say, parsed. A season's five tables
come from one archive, so a full build is about 200 requests to retrosheet.org, a second apart, and 1 GB; ``--cache``
keeps the archives for the next run. The build stops, and writes no README, when a table breaks a check in
:func:`check_season` or :func:`check_whole`.

Run::

    uv run python tools/build_retrosheet.py --out build/mlb_retrosheet --cache build/retrosheet_cache   # build only
    uv run python tools/build_retrosheet.py --out build/mlb_retrosheet --upload-only                    # publish it
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import warnings
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

import polars as pl

from sportsdataverse.errors import NoDataError, SchemaDriftWarning
from sportsdataverse.mlb import mlb_retrosheet as mr
from sportsdataverse.mlb import mlb_retrosheet_files as mf
from sportsdataverse.mlb import mlb_retrosheet_runtime as rs

TAG = "mlb_retrosheet"
REPO = "sportsdataverse/sportsdataverse-data"
PREFIX = "retrosheet_"
#: GitHub's limit on the files of one release.
MAX_ASSETS = 1000
UPLOAD_BATCH = 25

SEASON_TABLES = ("plays", "batting", "pitching", "fielding", "team_stats")
#: Tables that are one file, by the loader that reads them whole.
WHOLE_TABLES: dict[str, Callable[[], pl.DataFrame]] = {
    "players": mr.load_mlb_retrosheet_players,
    "rosters": mf.load_mlb_retrosheet_rosters,
    "schedules": mf.load_mlb_retrosheet_schedules,
    "people": mf.load_mlb_retrosheet_people,
    "coaches": mf.load_mlb_retrosheet_coaches,
    "managers": mf.load_mlb_retrosheet_managers,
    "umpires": mf.load_mlb_retrosheet_umpires,
    "relatives": mf.load_mlb_retrosheet_relatives,
    "ballparks": mf.load_mlb_retrosheet_ballparks,
    "teams": mf.load_mlb_retrosheet_teams,
    "ejections": mf.load_mlb_retrosheet_ejections,
    "transactions": mf.load_mlb_retrosheet_transactions,
    "discrepancies": mf.load_mlb_retrosheet_discrepancies,
}
#: The columns no two rows share, for the tables that have such a key.
KEYS = {
    "games": ("gid",),
    "plays": ("gid", "pn"),
    "subsets": ("subset", "gid"),
    "people": ("id",),
    "umpires": ("id",),
    "ballparks": ("parkid",),
}

README = """# mlb_retrosheet

{notice}

Retrosheet's play-by-play, box scores, game logs and reference tables as parquet, in the columns and types of
sportsdataverse-py's `load_mlb_retrosheet_*` functions, whose documentation describes every column. The notice above
must be shown prominently with anything published from these files.

- Source: https://www.retrosheet.org/downloads/csvdownloads.html (tables), https://www.retrosheet.org/rosters.zip,
  https://www.retrosheet.org/schedule/schedule.zip and the other files the loaders name. The game logs are read from the
  Chadwick Baseball Bureau's copy, https://github.com/chadwickbureau/retrosheet.
- Built: {built} (UTC) by `tools/build_retrosheet.py` in sportsdataverse-py.
- Coverage: box scores 1871 to 1875 and 1895 on; plays 1900, 1903 and 1905 on; game logs 1871 on (the only results
  here for 1876 to 1894); transactions to February 2022.
- Changed from Retrosheet's files: values are typed, a value Retrosheet marks as unknown is null, two games that the
  plays files hold twice are kept once, and the season files have a `season` column. No row is otherwise added,
  dropped or corrected.
- In the box score tables, `stattype == "value"` is the main account of a game; other rows are a second account.
- `{prefix}subsets.parquet` lists the games of each special set (no-hitters, cycles, postseason ...); their rows are in
  the season files.

| table | files | rows | MB |
|---|---|---|---|
{rows}
"""


class CheckError(SystemExit):
    """A table is not what it should be: nothing is published."""


def _stop(message: str) -> None:
    raise CheckError(f"{message}; nothing published")


class Fetch(Protocol):
    def __call__(self, url: str) -> bytes: ...


def cached_fetch(fetch: Fetch, cache: Path) -> Fetch:
    """``fetch`` that keeps each file under ``cache`` and reads it back from there."""

    def read(url: str) -> bytes:
        path = cache / url.split("://", 1)[1].replace("/", "__")
        if path.exists():
            return path.read_bytes()
        body = fetch(url)
        cache.mkdir(parents=True, exist_ok=True)
        part = path.with_suffix(path.suffix + ".part")
        part.write_bytes(body)
        part.replace(path)
        return body

    return read


def season_tables(season: int) -> dict[str, pl.DataFrame]:
    """The five season tables, from the one archive that holds them all. A season without plays has no ``plays``."""
    path = f"downloads/{season}/{season}csvs.zip"
    archive = rs._archive(path)
    out = {}
    for table in SEASON_TABLES:
        data = rs._member(archive, f"{season}{rs.MEMBERS[table]}")
        if data is None and table != "plays":
            _stop(f"{path} holds no {rs.MEMBERS[table]}")
        if data is None:
            continue
        frame = rs._typed(data, rs.TABLES[table], f"{table} {season}")
        frame = mr._once(frame) if table == "plays" else frame
        if not frame.is_empty():
            out[table] = frame.with_columns(pl.lit(season, pl.Int64).alias("season"))
    return out


def _unique(table: str, frame: pl.DataFrame) -> None:
    key = KEYS.get(table)
    if key and frame.select(key).is_duplicated().any():
        _stop(f"{table}: rows share a {key}")


def check_season(season: int, tables: dict[str, pl.DataFrame], games: pl.DataFrame) -> None:
    """Hold a season's tables to its games: every row is of one of them, none is missing, and the runs are the score."""
    listed = games.filter(pl.col("season") == season)
    for table, frame in tables.items():
        where = f"{table} {season}"
        _unique(table, frame)
        strangers = frame.select(pl.col("gid").unique()).join(listed, on="gid", how="anti")
        if strangers.height:
            _stop(f"{where}: {strangers.height} games are not in the game table ({strangers['gid'][0]})")
    # The game table names the games whose plays and box scores Retrosheet has.
    for table, held in (("plays", "pbp"), ("batting", "box"), ("pitching", "box"), ("fielding", "box")):
        due = listed.filter(pl.col(held).is_not_null())
        got = tables[table].select(pl.col("gid").unique()) if table in tables else due.select("gid").clear()
        absent = due.join(got, on="gid", how="anti")
        if absent.height:
            _stop(f"{table} {season}: {absent.height} games it should have are missing ({absent['gid'][0]})")
    if "plays" in tables:
        runs = tables["plays"].group_by("gid").agg(
            pl.col("runs").filter(pl.col("vis_home") == 0).sum().alias("v"),
            pl.col("runs").filter(pl.col("vis_home") == 1).sum().alias("h"),
        )  # fmt: skip
        off = runs.join(listed, on="gid").filter((pl.col("v") != pl.col("vruns")) | (pl.col("h") != pl.col("hruns")))
        if off.height:
            _stop(f"plays {season}: the runs are not the score in {off.height} games ({off['gid'][0]})")


def check_whole(table: str, frame: pl.DataFrame) -> None:
    if frame.is_empty():
        _stop(f"{table}: no rows")
    _unique(table, frame)


def subsets(games: pl.DataFrame) -> pl.DataFrame:
    """The games of each special set. All of them are in the game table, or the set has rows no season file holds."""
    frames = []
    for name in mr._SUBSETS:
        path = f"downloads/{name}.zip"
        frame = rs._typed(rs._required(rs._archive(path), "gameinfo.csv", path), rs.TABLES["games"], name)
        frames.append(frame.select(pl.lit(name.lower()).alias("subset"), "gid", "season"))
    out = pl.concat(frames)
    strangers = out.join(games, on="gid", how="anti")
    if strangers.height:
        _stop(f"subsets: {strangers.height} games are not in the game table ({strangers.row(0)})")
    return out


def game_logs(seasons: Iterable[int]) -> pl.DataFrame:
    kinds = {"regular": mf.load_mlb_retrosheet_game_logs(seasons)}
    kinds |= {k: mf.load_mlb_retrosheet_game_logs(kind=k) for k in mf._SPECIAL_LOGS}
    return pl.concat(
        [f.select(pl.lit(k).alias("kind"), pl.col("date").dt.year().cast(pl.Int64).alias("season"), pl.all())
         for k, f in kinds.items()],
        how="vertical_relaxed",
    )  # fmt: skip


def _write(frame: pl.DataFrame, path: Path) -> None:
    frame.write_parquet(path, compression="zstd", compression_level=15)
    if not pl.read_parquet(path).equals(frame):
        _stop(f"{path.name} does not read back as it was written")


def build(out: Path, seasons: Iterable[int] | None = None, log_seasons: Iterable[int] | None = None) -> dict[str, Any]:
    """Write every file and return what each table holds. ``seasons`` limits the season files (tests)."""
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        _stop(f"{out} is not empty: a file left from another build would be published with this one")
    report: dict[str, dict[str, Any]] = {}

    def keep(table: str, frame: pl.DataFrame, suffix: str = "") -> None:
        seen = report.setdefault(table, {"files": 0, "rows": 0, "bytes": 0, "schema": dict(frame.schema)})
        if dict(frame.schema) != seen["schema"]:
            _stop(f"{table}{suffix}: the columns are not those of the table's other files")
        path = out / f"{PREFIX}{table}{suffix}.parquet"
        _write(frame, path)
        seen["files"] += 1
        seen["rows"] += frame.height
        seen["bytes"] += path.stat().st_size

    with warnings.catch_warnings():
        warnings.simplefilter("error", SchemaDriftWarning)  # a column that kept its text is a value to look at first
        warnings.filterwarnings("error", message=".*no data for season")  # a season asked for and not found
        games = mr.load_mlb_retrosheet_games()
        check_whole("games", games)
        keep("games", games)
        wanted = sorted(games["season"].unique()) if seasons is None else list(seasons)
        for season in wanted:
            tables = season_tables(season)
            check_season(season, tables, games)
            for table, frame in tables.items():
                keep(table, frame, f"_{season}")
            print(season, {t: f.height for t, f in tables.items()}, flush=True)
        for table, load in WHOLE_TABLES.items():
            frame = load()
            check_whole(table, frame)
            keep(table, frame)
        keep("subsets", subsets(games))
        logs = game_logs(range(wanted[0], wanted[-1] + 1) if log_seasons is None else log_seasons)
        check_whole("game_logs", logs)
        keep("game_logs", logs)
        for table, frame in mf.load_mlb_retrosheet_wpbl().items():
            if table != "events":
                check_whole(f"wpbl_{table}", frame)
                keep(f"wpbl_{table}", frame)
    _finish(out, report)
    return report


def _finish(out: Path, report: dict[str, Any]) -> None:
    rows = [
        f"| {PREFIX}{t}{'_<season>' if t in SEASON_TABLES else ''} | {r['files']} | {r['rows']:,} | {r['bytes'] / 1e6:,.1f} |"
        for t, r in report.items()
    ]
    text = README.format(
        notice=mr.RETROSHEET_NOTICE,
        prefix=PREFIX,
        built=datetime.now(timezone.utc).date().isoformat(),
        rows="\n".join(rows),
    )
    (out / "README.md").write_text(text, encoding="utf-8", newline="\n")
    sums = [f"{_sha256(p)}  {p.name}" for p in sorted(out.iterdir())]
    (out / "SHA256SUMS").write_text("\n".join(sums) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(rows))
    if len(list(out.iterdir())) > MAX_ASSETS - 10:  # the upload adds its timestamp files
        _stop(f"{len(list(out.iterdir()))} files do not fit in one GitHub release")


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _published() -> dict[str, str]:
    """The sha256 GitHub gives for each file of the release."""
    from sportsdataverse.release import _invoke_gh

    release = json.loads(_invoke_gh(["api", f"repos/{REPO}/releases/tags/{TAG}"]))
    found: dict[str, str] = {}
    page = 1
    while assets := json.loads(
        _invoke_gh(["api", f"repos/{REPO}/releases/{release['id']}/assets?per_page=100&page={page}"])
    ):
        found |= {a["name"]: (a.get("digest") or "").removeprefix("sha256:") for a in assets}
        page += 1
    return found


def upload(out: Path) -> None:
    """Publish a finished build. Files already there and identical are not sent again, so a broken run resumes."""
    import subprocess

    from sportsdataverse.release import _gh_env, _invoke_gh, sportsdataverse_upload

    sums = out / "SHA256SUMS"
    if not sums.exists():
        _stop(f"{out} holds no finished build")
    listed = {name: digest for digest, name in (line.split("  ") for line in sums.read_text("utf-8").splitlines())}
    wrong = sorted(n for n, digest in listed.items() if not (out / n).exists() or _sha256(out / n) != digest)
    extra = sorted({p.name for p in out.iterdir()} - set(listed) - {sums.name})
    if wrong or extra:
        _stop(f"{out} is not the build SHA256SUMS describes ({(wrong + extra)[:3]})")
    listed[sums.name] = _sha256(sums)
    view = subprocess.run(["gh", "release", "view", TAG, "-R", REPO], capture_output=True, text=True, env=_gh_env())
    if view.returncode and "not found" not in view.stderr.lower():
        raise SystemExit(f"gh release view {TAG} failed: {view.stderr.strip()}")  # auth or network, not absence
    if view.returncode:
        notes = f"{mr.RETROSHEET_NOTICE}\n\nRetrosheet's baseball tables as parquet. See README.md."
        _invoke_gh(["release", "create", TAG, "-R", REPO, "--title", TAG, "--notes", notes])
    there = _published()
    due = [out / n for n in listed if there.get(n) != listed[n]]
    print(f"{len(due)} of {len(listed)} files to send", flush=True)
    # A failed call is retried from its first file, so each call sends a few.
    for i in range(0, len(due), UPLOAD_BATCH):
        sportsdataverse_upload(
            due[i : i + UPLOAD_BATCH], TAG, pkg_function="sportsdataverse.mlb.load_mlb_retrosheet_*()"
        )
        print(f"sent {min(i + UPLOAD_BATCH, len(due))}", flush=True)
    if due:
        there = _published()
    left = sorted(n for n, digest in listed.items() if there.get(n) != digest)
    if left:
        raise SystemExit(f"{len(left)} files are not on the release as built ({left[:3]}): run --upload-only again")
    print(f"all {len(listed)} files are on {TAG}, each with the sha256 of the build")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--cache", type=Path, help="keep the archives here and read them back on the next run")
    ap.add_argument("--upload", action="store_true", help=f"publish the build to the {TAG} release (created if absent)")
    ap.add_argument("--upload-only", action="store_true", help="publish the finished build in --out, without building")
    args = ap.parse_args(argv)
    if not args.upload_only:
        if args.cache:
            rs._fetch = cached_fetch(rs._fetch, args.cache)
        try:
            build(args.out)
        except NoDataError as error:
            _stop(f"a file is missing at the source: {error}")
    if args.upload or args.upload_only:
        upload(args.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
