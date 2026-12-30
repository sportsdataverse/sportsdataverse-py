"""Offline tests for the ``load_mlb_retrosheet_*`` loaders against real Retrosheet files cut to a few games."""

from __future__ import annotations

import datetime as dt
import io
import zipfile
from pathlib import Path

import polars as pl
import pytest
import yaml

import sportsdataverse.mlb as mlb
from sportsdataverse.errors import AssetFetchError, NoDataError, SchemaDriftWarning
from sportsdataverse.mlb import mlb_retrosheet_runtime as rs
from tests.codegen.test_runtime_errors import _CASES, _answer_every_transport

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_retrosheet"
#: Retrosheet's 2019 plays file has this game twice.
TWICE, ONCE = "ANA201904040", "CHN201904080"
BOX_TABLES = ("batting", "pitching", "fielding", "team_stats")


_DOCS = Path(__file__).resolve().parents[2] / "tools/codegen/schemas/autodoc/mlb"
_TYPES = {
    "character": pl.String,
    "integer": pl.Int64,
    "double": pl.Float64,
    "logical": pl.Boolean,
    "date": pl.Date,
    "List(String)": pl.List(pl.String),
}


def _documented(name: str) -> dict:
    """The columns and dtypes of the loader's published returns table."""
    table = yaml.safe_load((_DOCS / f"load_mlb_retrosheet_{name}.yaml").read_text(encoding="utf-8"))
    return {c["name"]: _TYPES[c["type"]] for c in table["columns"]}


class _Resp:
    def __init__(self, body: bytes = b"", status_code: int = 200):
        self.content = body
        self.text = body.decode("latin-1")
        self.status_code = status_code
        self.headers: dict[str, str] = {}


@pytest.fixture
def served(monkeypatch):
    """Serve the fixture archives at their own addresses; anything else is a 404."""
    calls: list[str] = []
    logs = zipfile.ZipFile(FIX / "chadwick.zip")

    def fake_download(url, *a, **k):
        calls.append(url)
        if url.startswith(rs.CHADWICK_RETROSHEET):
            name = url.removeprefix(f"{rs.CHADWICK_RETROSHEET}/")
            if name in logs.namelist():
                return _Resp(logs.read(name))
        else:
            path = FIX / url.removeprefix(f"{rs.RETROSHEET}/")
            if path.is_file():
                return _Resp(path.read_bytes())
        raise NoDataError(url)

    def no_release(url):
        raise NoDataError(url)

    monkeypatch.setattr(rs, "download", fake_download)
    monkeypatch.setattr(rs._rt, "_fetch_release_parquet", no_release)
    monkeypatch.setattr(rs._cache, "entry", None)
    monkeypatch.setattr(rs, "FEED", rs.LeagueFeed(min_interval=0.0))
    return calls


def _archive(monkeypatch, name: str, **members: bytes) -> None:
    """Serve one archive with the given members."""
    body = io.BytesIO()
    with zipfile.ZipFile(body, "w") as z:
        for member, data in members.items():
            z.writestr(member, data)
    monkeypatch.setattr(rs, "download", lambda url, *a, **k: _Resp(body.getvalue()))
    monkeypatch.setattr(rs._cache, "entry", None)


# -- the tables, and that they agree with each other ------------------------------------------------------------------


@pytest.mark.parametrize("table", ["games", "players", *BOX_TABLES, "plays"])
def test_a_season_has_the_documented_columns(served, table):
    if table in ("games", "players"):
        out = getattr(mlb, f"load_mlb_retrosheet_{table}")()
    else:
        out = getattr(mlb, f"load_mlb_retrosheet_{table}")(2019)
    assert out.height > 0
    assert dict(out.schema) == _documented(table)


@pytest.mark.parametrize("table", [*BOX_TABLES, "plays"])
def test_a_season_in_the_release_is_read_from_it_and_one_that_is_not_from_retrosheet(served, monkeypatch, table):
    load = getattr(mlb, f"load_mlb_retrosheet_{table}")
    source = load(2019)
    asked = []

    def release(url):
        asked.append(url.rsplit("/", 2)[1:])
        if "2018" in url:
            return source.with_columns(pl.lit(2018, pl.Int64).alias("season"))  # as tools/build_retrosheet.py writes it
        raise NoDataError(url)

    monkeypatch.setattr(rs._rt, "_fetch_release_parquet", release)
    served.clear()
    monkeypatch.setattr(rs._cache, "entry", None)
    out = load([2018, 2019])
    assert out.equals(pl.concat([source, source]) if table != "plays" else source)  # plays are kept once by game
    assert asked == [["mlb_retrosheet", f"retrosheet_{table}_{s}.parquet"] for s in (2018, 2019)]
    assert len(served) == 1 and "2019" in served[0]


def test_a_release_that_cannot_be_read_is_a_warning_and_retrosheet_answers(served, monkeypatch):
    source = mlb.load_mlb_retrosheet_batting(2019)

    def refused(url):
        raise AssetFetchError(f"HTTP 403: {url}")

    monkeypatch.setattr(rs._rt, "_fetch_release_parquet", refused)
    with pytest.warns(UserWarning, match="HTTP 403.*reading 2019 from retrosheet.org instead"):
        assert mlb.load_mlb_retrosheet_batting(2019).equals(source)


def test_a_game_listed_twice_in_the_plays_file_comes_back_once(served):
    raw = zipfile.ZipFile(FIX / "downloads/plays/2019plays.zip").read("2019plays.csv")
    header, *rows = raw.decode().splitlines()
    plays = mlb.load_mlb_retrosheet_plays(2019)
    assert not plays.select("gid", "pn").is_duplicated().any()
    counts = dict(plays.group_by("gid").len().iter_rows())
    assert counts == {TWICE: 90, ONCE: 78}
    assert [sum(r.startswith(g) for r in rows) for g in (TWICE, ONCE)] == [180, 78]


def test_a_game_listed_twice_in_a_subset_comes_back_once(served, monkeypatch):
    raw = zipfile.ZipFile(FIX / "downloads/plays/2019plays.zip").read("2019plays.csv")
    _archive(monkeypatch, "cycles.zip", **{"plays.csv": raw})
    plays = mlb.load_mlb_retrosheet_subset("cycles")["plays"]
    assert plays.equals(_plays_once(raw))


def _plays_once(raw: bytes) -> pl.DataFrame:
    """The later copy of each play of a plays file."""
    frame = rs._typed(raw, rs.TABLES["plays"], "test")
    later = {(g, n): i for i, (g, n) in enumerate(frame.select("gid", "pn").iter_rows())}
    return frame[sorted(later.values())]


def test_plays_add_up_to_the_score_and_the_box_score(served):
    games = mlb.load_mlb_retrosheet_games(2019)
    plays = mlb.load_mlb_retrosheet_plays(2019)
    batting = mlb.load_mlb_retrosheet_batting(2019).filter(pl.col("stattype") == "value")
    pitching = mlb.load_mlb_retrosheet_pitching(2019).filter(pl.col("stattype") == "value")
    teams = mlb.load_mlb_retrosheet_team_stats(2019).filter(pl.col("stattype") == "value")
    assert sorted(games["gid"]) == sorted(teams["gid"].unique()) == sorted(plays["gid"].unique()) == [TWICE, ONCE]

    for game in games.iter_rows(named=True):
        of_game = plays.filter(pl.col("gid") == game["gid"])
        runs = dict(of_game.group_by("vis_home").agg(pl.col("runs").sum()).iter_rows())
        assert runs == {0: game["vruns"], 1: game["hruns"]}
        lines = {t["team"]: t for t in teams.filter(pl.col("gid") == game["gid"]).iter_rows(named=True)}
        for side, score in (("visteam", "vruns"), ("hometeam", "hruns")):
            line = lines[game[side]]
            innings = sum(line[f"inn{i}"] or 0 for i in range(1, 29))
            assert line["b_r"] == innings == game[score]

    both = {"b_pa": "pa", "b_ab": "ab", "b_d": "double", "b_t": "triple", "b_hr": "hr", "b_k": "k", "b_hbp": "hbp"}
    by_batter = plays.group_by("gid", "batter").agg(pl.col(p).sum().alias(b) for b, p in both.items())
    by_batter = by_batter.filter(pl.col("b_pa") > 0)
    box = batting.group_by("gid", "id").agg(pl.col(list(both)).sum()).filter(pl.col("b_pa") > 0)
    joined = box.join(by_batter, left_on=["gid", "id"], right_on=["gid", "batter"], how="full", suffix="_plays")
    assert joined.height == box.height == by_batter.height > 40
    for column in both:
        assert joined[column].to_list() == joined[f"{column}_plays"].to_list(), column

    outs = dict(plays.group_by("gid").agg((pl.col("outs_post") - pl.col("outs_pre")).sum()).iter_rows())
    assert outs == dict(pitching.group_by("gid").agg(pl.col("p_ipouts").sum()).iter_rows())


def test_a_season_with_a_second_account_keeps_every_row(served):
    batting = mlb.load_mlb_retrosheet_batting(1949)
    assert set(batting["stattype"]) == {"value", "lower", "upper"}
    keys = ["gid", "id", "team", "b_lp", "b_seq"]
    assert not batting.filter(pl.col("stattype") == "value").select(keys).is_duplicated().any()


def test_1871_is_read_from_its_folder_and_from_the_all_season_file(served):
    season = mlb.load_mlb_retrosheet_batting(1871)
    games = mlb.load_mlb_retrosheet_games(1871)
    assert season.height == 18 and games["gid"].to_list() == ["FW1187105040"]
    # The first National Association game: Fort Wayne 2, Cleveland 0.
    assert games.select("date", "vruns", "hruns", "wteam").row(0) == (dt.date(1871, 5, 4), 0, 2, "FW1")
    assert served[-1] == f"{rs.RETROSHEET}/downloads/natlassn.zip"


def test_values_retrosheet_types_by_hand(served):
    games = {g["gid"]: g for g in mlb.load_mlb_retrosheet_games().iter_rows(named=True)}
    assert games["IN9194805022"]["attendance"] is None  # source value "6500?"
    assert games["SLA195009160"]["temp"] is None  # source value "unknown"
    assert games["ALS193707070"]["pbp"] == "y"  # source value "Y"
    assert games["DET202205101"]["htbf"] is True and games["SLA195009160"]["htbf"] is False
    assert games["IN9194805022"]["htbf"] is False  # left blank
    assert games["ATL202606160"]["suspend"] == dt.date(2026, 6, 17)
    raw = zipfile.ZipFile(FIX / "downloads/gameinfo.zip").read("gameinfo.csv").decode().splitlines()
    header = raw[0].split(",")
    unknown = [r.split(",")[0] for r in raw[1:] if r.split(",")[header.index("windspeed")] == "-1"]
    assert unknown and all(games[g]["windspeed"] is None for g in unknown)


def test_an_unknown_value_leaves_the_column_as_text_with_a_warning(served, monkeypatch):
    raw = zipfile.ZipFile(FIX / "downloads/gameinfo.zip").read("gameinfo.csv").replace(b",6500?,", b",about 65,")
    assert b",about 65," in raw
    _archive(monkeypatch, "gameinfo.zip", **{"gameinfo.csv": raw})
    with pytest.warns(SchemaDriftWarning, match=r"load_mlb_retrosheet_games: columns \['attendance'\]"):
        games = mlb.load_mlb_retrosheet_games(1948)
    assert games["attendance"].to_list() == ["about 65"]


def test_subset_returns_every_table_the_set_has(served):
    tables = mlb.load_mlb_retrosheet_subset("NatlAssn")
    assert list(tables) == ["games", "players", "team_stats", "batting", "pitching", "fielding"]
    for name, frame in tables.items():
        assert frame.height > 0 and dict(frame.schema) == _documented(name), name
    with pytest.raises(ValueError, match="subset must be one of"):
        mlb.load_mlb_retrosheet_subset("perfect")


# -- the reference files ----------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "table",
    ["people", "coaches", "managers", "umpires", "relatives", "ballparks", "teams", "ejections", "transactions"]
    + ["discrepancies", "franchises", "rosters", "schedules"],
)
def test_reference_files_have_the_documented_columns(served, table):
    out = getattr(mlb, f"load_mlb_retrosheet_{table}")()
    assert out.height > 0
    assert dict(out.schema) == _documented(table)


def test_the_codes_a_club_has_had(served):
    names = mlb.load_mlb_retrosheet_franchises()
    assert set(names.filter(pl.col("franchise") == "ATL")["team"]) == {"BS1", "BSN", "MLN", "ATL"}
    now = names.filter(pl.col("franchise") == "ANA").sort("start").tail(1)
    assert now["start"].to_list() == [dt.date(2005, 4, 5)] and now["end"].to_list() == [None]


def test_people_and_transactions_values(served):
    people = {p["id"]: p for p in mlb.load_mlb_retrosheet_people().iter_rows(named=True)}
    assert people["aaroh101"]["debut_p"] == dt.date(1954, 4, 13) and people["aaroh101"]["hof"] == "HOF"
    trades = mlb.load_mlb_retrosheet_transactions()
    assert trades["player"][0] == "aardd001" and trades["type"][:3].to_list() == ["Da", "Fg", "F"]


def test_an_unknown_inning_is_null(served):
    ejections = mlb.load_mlb_retrosheet_ejections()
    assert ejections["gameid"][0] == "CL6188905250" and ejections["inning"][0] is None  # -1 in the file
    assert (ejections["inning"].drop_nulls() > 0).all()


def test_rosters_by_season(served):
    rosters = mlb.load_mlb_retrosheet_rosters(2019)
    assert set(rosters["roster"]) == {"ANA", "ALS"} and set(rosters["season"]) == {2019}
    assert "troum001" in rosters.filter(pl.col("roster") == "ALS")["id"].to_list()
    # This file is UTF-8 with accents.
    cuban = mlb.load_mlb_retrosheet_rosters(1920)
    assert any(not n.isascii() for n in cuban["last"].to_list() + cuban["first"].to_list())


def test_schedules_with_no_header_and_with_a_location(served):
    schedules = mlb.load_mlb_retrosheet_schedules()
    assert sorted(schedules["season"].unique()) == [1877, 1904, 2020, 2024]
    # 1904's file has no header row, so its first line is a game.
    assert schedules.filter(pl.col("season") == 1904).height == 5
    assert schedules.filter(pl.col("season") == 2024)["location"].null_count() < 4
    assert schedules["date"].dt.year().equals(schedules["season"].cast(pl.Int32))
    assert schedules["day"].is_in(["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]).all()  # 2024 has "Wednesday"
    played = mlb.load_mlb_retrosheet_schedules(2020)
    planned = mlb.load_mlb_retrosheet_schedules(2020, original_2020=True)
    assert planned["date"].min() == dt.date(2020, 3, 26) and played["date"].min() == dt.date(2020, 7, 23)


def test_a_schedule_without_a_time_of_day_or_the_original_2020_file(served, monkeypatch):
    # A verbatim row of the 2024 file, one of five whose time of day is 0.
    row = b"20240901,0,Sunday,PIT,NL,136,CLE,AL,137,0,CLE08,,\r\n"
    head = b"Date,Num,Day,Visitor,League,Game,Home,League,Game,Day/Night,Location,Postponed,Makeup\r\n"
    _archive(monkeypatch, "schedule", **{"2024schedule.csv": head + row})
    assert mlb.load_mlb_retrosheet_schedules(2024)["day_night"].to_list() == [None]
    with pytest.raises(NoDataError, match="no longer holds"):
        mlb.load_mlb_retrosheet_schedules(2020, original_2020=True)


def test_game_logs(served):
    logs = mlb.load_mlb_retrosheet_game_logs(1871)
    assert logs.shape == (3, 161)
    assert dict(logs.schema) == _documented("game_logs")
    assert logs.select("visitor", "home", "visitor_score", "home_score").row(0) == ("CL1", "FW1", 0, 2)
    # The file has -1 for a statistic nobody counted in 1871.
    first = logs.row(0, named=True)
    assert [first[f"{side}_{c}"] for side in ("visitor", "home") for c in ("ibb", "cs", "gidp", "ci")] == [None] * 8
    assert not logs.select((pl.col(pl.Int64) < 0).any()).row(0).count(True)
    series = mlb.load_mlb_retrosheet_game_logs(2019, kind="world_series")
    assert series.height == 7 and set(series["home"]) == {"HOU", "WAS"}
    with pytest.warns(UserWarning, match="1994"):
        assert mlb.load_mlb_retrosheet_game_logs(1994, kind="world_series").is_empty()
    with pytest.raises(ValueError, match="seasons is required"):
        mlb.load_mlb_retrosheet_game_logs()
    with pytest.raises(ValueError, match="kind must be one of"):
        mlb.load_mlb_retrosheet_game_logs(1871, kind="spring")


def test_events_keep_every_record_of_the_file(served):
    records = mlb.load_mlb_retrosheet_events(1925)
    assert dict(records.schema) == _documented("events")
    archive = zipfile.ZipFile(FIX / "events/1925eve.zip")
    lines = sum(len(archive.read(n).splitlines()) for n in ("1925.EDA", "1925BOS.EVA"))
    assert records.height == lines and set(records["file"]) == {"1925.EDA", "1925BOS.EVA"}
    assert records.group_by("gid").agg(pl.col("sequence").max() == pl.len())["sequence"].all()
    # Other seasons share the archive.
    box = mlb.load_mlb_retrosheet_events(1910, "postseason_box")
    assert set(box["file"]) == {"1910.EBE"}
    with pytest.raises(ValueError, match="kind must be one of"):
        mlb.load_mlb_retrosheet_events(1925, "minors")


def test_wpbl(served):
    tables = mlb.load_mlb_retrosheet_wpbl()
    games = tables["games"]
    assert sorted(games["gid"]) == ["BSH202608020", "BSH202609110"] and set(games["season"]) == {"WPBL"}
    runs = tables["plays"].group_by("gid", "vis_home").agg(pl.col("runs").sum())
    scores = {(g, side): r for g, side, r in runs.iter_rows()}
    for g in games.iter_rows(named=True):
        assert (scores[g["gid"], 0], scores[g["gid"], 1]) == (g["vruns"], g["hruns"])
    assert set(tables) >= {"schedule", "people", "teams", "ballparks", "coaches", "ejections", "events"}
    assert set(tables["events"]["file"]) == {"2026BSH.EVW", "2026WPBL.EBE"}


# -- what is missing, and what failed ---------------------------------------------------------------------------------


@pytest.mark.parametrize("table", [*BOX_TABLES, "plays", "events", "game_logs"])
def test_a_season_retrosheet_has_no_file_for(served, table):
    load = getattr(mlb, f"load_mlb_retrosheet_{table}")
    with pytest.warns(UserWarning, match="1700"):
        out = load(1700)
    assert out.is_empty() and dict(out.schema) == _documented(table)


def test_a_missing_season_does_not_drop_the_others(served):
    with pytest.warns(UserWarning, match="1700"):
        both = mlb.load_mlb_retrosheet_batting([1700, 2019, 1949])
    assert both["date"].dt.year().unique().sort().to_list() == [1949, 2019]


@pytest.mark.parametrize("table", ["games", "batting", "plays", "rosters", "schedules", "game_logs", "events"])
def test_a_season_asked_for_twice_is_loaded_once(served, table):
    season = {"game_logs": 1871, "events": 1925}.get(table, 2019 if table != "schedules" else 2020)
    load = getattr(mlb, f"load_mlb_retrosheet_{table}")
    assert load([season, season]).equals(load(season))


@pytest.mark.parametrize("table", ["games", "rosters", "schedules"])
def test_a_missing_season_of_a_whole_file(served, table):
    with pytest.warns(UserWarning, match="1700"):
        assert getattr(mlb, f"load_mlb_retrosheet_{table}")(1700).is_empty()


@pytest.mark.parametrize(
    ("answer", "error"),
    [(_Resp(b"<html>busy</html>"), AssetFetchError), (_Resp(b""), AssetFetchError)]
    + [(_Resp(status_code=503), AssetFetchError)]
    + [(_Resp(status_code=422), ValueError)],
)
def test_a_failed_fetch_is_never_an_empty_season(served, monkeypatch, answer, error):
    monkeypatch.setattr(rs, "download", lambda url, *a, **k: answer)
    with pytest.raises(error):
        mlb.load_mlb_retrosheet_batting(2019)
    with pytest.raises(error):
        mlb.load_mlb_retrosheet_teams()
    with pytest.raises(error):
        mlb.load_mlb_retrosheet_game_logs(1871)


@pytest.mark.parametrize("case", list(_CASES))
def test_the_file_reader_speaks_the_error_vocabulary(monkeypatch, case):
    status, body, ctype, want = _CASES[case]
    calls, blocked = _answer_every_transport(monkeypatch, status, body, ctype)
    monkeypatch.setattr(rs._cache, "entry", None)
    # Its answer is a file, so a 204 is a failed fetch here, not the empty answer it is from a query API.
    with pytest.raises(AssetFetchError if want == "nothing" else want):
        rs._archive("downloads/2019/2019csvs.zip")
    assert calls and blocked == []


def test_a_damaged_archive_is_a_failed_fetch(served, monkeypatch):
    fixtures = rs.download
    body = bytearray((FIX / "downloads/2019/2019csvs.zip").read_bytes())
    with zipfile.ZipFile(io.BytesIO(body)) as z:
        info = next(i for i in z.infolist() if i.filename.endswith("batting.csv"))
    middle = info.header_offset + 30 + len(info.filename) + info.compress_size // 2
    body[middle : middle + 40] = bytes(40)
    monkeypatch.setattr(rs, "download", lambda url, *a, **k: _Resp(bytes(body)))
    with pytest.raises(AssetFetchError, match="batting.csv in a Retrosheet archive is damaged"):
        mlb.load_mlb_retrosheet_batting(2019)
    # The damaged copy is not kept: the next call downloads the file again.
    monkeypatch.setattr(rs, "download", fixtures)
    assert mlb.load_mlb_retrosheet_batting(2019).height
    # A wrong checksum is damage too, and so is a broken list of files.
    good = (FIX / "downloads/2019/2019csvs.zip").read_bytes()
    for bad in (_flip(good, info.CRC.to_bytes(4, "little")), _flip(good, b"PK\x01\x02")):
        monkeypatch.setattr(rs._cache, "entry", None)
        monkeypatch.setattr(rs, "download", lambda url, *a, bad=bad, **k: _Resp(bad))
        with pytest.raises(AssetFetchError):
            mlb.load_mlb_retrosheet_batting(2019)


def _flip(body: bytes, found: bytes) -> bytes:
    """``body`` with every copy of ``found`` changed."""
    assert found in body
    return body.replace(found, bytes(b ^ 0xFF for b in found))


@pytest.mark.parametrize(
    ("table", "args"),
    [("rosters", ()), ("schedules", (2019,)), ("events", (1925,)), ("events", (1910, "postseason_box"))],
)
def test_an_archive_with_other_files_in_it_is_not_an_empty_season(served, monkeypatch, table, args):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as z:
        z.writestr("readme.txt", "The files have moved.")
    monkeypatch.setattr(rs, "download", lambda url, *a, **k: _Resp(buffer.getvalue()))
    with pytest.raises(NoDataError, match="no longer holds the files expected in it"):
        getattr(mlb, f"load_mlb_retrosheet_{table}")(*args)


def test_a_message_in_place_of_a_game_log_is_a_failed_fetch(served, monkeypatch):
    monkeypatch.setattr(rs, "download", lambda url, *a, **k: _Resp(b"Too many requests"))
    with pytest.raises(AssetFetchError, match="other than a game log"):
        mlb.load_mlb_retrosheet_game_logs(1871)


def test_a_shared_archive_that_is_gone_is_not_a_missing_season(served, monkeypatch):
    def gone(url, *a, **k):
        raise NoDataError(url)

    monkeypatch.setattr(rs, "download", gone)
    with pytest.raises(NoDataError):
        mlb.load_mlb_retrosheet_events(1910, "postseason_box")


def test_older_encoding_and_a_stray_quote(served, monkeypatch):
    # Real rows, with the bytes and the quote that a hand-edited file could have.
    teams = zipfile.ZipFile(FIX / "teams.zip").read("teams.csv")
    first = teams.splitlines()[1].split(b",")
    _archive(monkeypatch, "teams.zip", **{"teams.csv": teams.replace(first[2], b"Montr\xe9al", 1)})
    assert "Montréal" in mlb.load_mlb_retrosheet_teams().row(0)
    archive = zipfile.ZipFile(FIX / "events/1925eve.zip")
    whole = mlb.mlb_retrosheet_files._records(archive.read("1925.EDA"))
    torn = archive.read("1925.EDA").replace(b"\r\n", b'\r\ncom,"left open\r\n', 1)
    records = list(mlb.mlb_retrosheet_files._records(torn))
    assert len(records) == len(list(whole)) + 1 and records[1][2:] == ("com", ["left open"])


def test_an_archive_without_its_table(served, monkeypatch):
    _archive(monkeypatch, "teams.zip", **{"readme.txt": b"moved"})
    with pytest.raises(NoDataError, match="holds no teams.csv"):
        mlb.load_mlb_retrosheet_teams()
    _archive(monkeypatch, "2019csvs.zip", **{"readme.txt": b"moved"})
    with pytest.raises(NoDataError, match="holds no 2019batting.csv"):
        mlb.load_mlb_retrosheet_batting(2019)


def test_one_season_is_downloaded_once(served):
    for table in BOX_TABLES:
        getattr(mlb, f"load_mlb_retrosheet_{table}")(2019)
    assert served == [f"{rs.RETROSHEET}/downloads/2019/2019csvs.zip"]


def test_return_as_pandas(served):
    pdf = mlb.load_mlb_retrosheet_games(1948, return_as_pandas=True)
    assert len(pdf) == 1 and str(pdf["attendance"].dtype) == "Int64"
    tables = mlb.load_mlb_retrosheet_subset("natlassn", return_as_pandas=True)
    assert str(tables["batting"]["b_ab"].dtype).lower().startswith("int64")


@pytest.mark.parametrize(
    "name", [n for n in mlb.mlb_retrosheet.__all__ + mlb.mlb_retrosheet_files.__all__ if "load" in n]
)
def test_every_loader_carries_the_notice(name):
    assert "obtained free of charge from and is copyrighted by Retrosheet" in " ".join(
        getattr(mlb, name).__doc__.split()
    )


def test_regular_logs_keep_nonconsecutive_years_and_report_gaps(served, monkeypatch):
    fetch = rs._fetch

    def read(url):
        if url.endswith("/gl2024.txt"):
            return (FIX / "gl2024.txt").read_bytes()
        return fetch(url)

    monkeypatch.setattr(rs, "_fetch", read)
    with pytest.warns(UserWarning, match=r"season\(s\) \[1872, 1874\]") as notes:
        logs = mlb.load_mlb_retrosheet_game_logs([1871, 1872, 1874, 1872, 2024])
    assert len(notes) == 1
    assert logs["date"].dt.year().to_list() == [1871, 1871, 1871, 2024]
    assert sum(u.endswith("GL1872.TXT") for u in served) == 1
    assert sum(u.endswith("gl1872.txt") for u in served) == 1
    with pytest.warns(UserWarning, match=r"season\(s\) \[1872, 1874\]"):
        empty = mlb.load_mlb_retrosheet_game_logs([1872, 1874])
    assert empty.is_empty() and empty.schema == logs.schema


def test_regular_logs_fail_on_transfer_or_wrong_year(served, monkeypatch):
    fetch = rs._fetch

    def broken(url):
        if "1872" in url:
            raise AssetFetchError("dropped connection")
        return fetch(url)

    monkeypatch.setattr(rs, "_fetch", broken)
    with pytest.raises(AssetFetchError, match="dropped connection"):
        mlb.load_mlb_retrosheet_game_logs([1871, 1872])
    monkeypatch.setattr(rs, "_fetch", lambda url: (FIX / "gl2024.txt").read_bytes())
    with pytest.raises(AssetFetchError, match="invalid game log dates for season 1871"):
        mlb.load_mlb_retrosheet_game_logs(1871)


def test_wrong_season_release_uses_archive(served, monkeypatch):
    load = mlb.load_mlb_retrosheet_batting
    source = load(2019)
    monkeypatch.setattr(rs._rt, "_fetch_release_parquet", lambda url: source.with_columns(pl.lit(2018).alias("season")))
    with pytest.warns(UserWarning, match="unexpected season metadata"):
        assert load(2019).equals(source)


def test_regular_log_uppercase_missing_then_lowercase_transport_failure(served, monkeypatch):
    def interrupted(url):
        if url.endswith("GL2024.TXT"):
            raise NoDataError(url)
        raise AssetFetchError("interrupted transfer")

    monkeypatch.setattr(rs, "_fetch", interrupted)
    with pytest.raises(AssetFetchError, match="interrupted transfer"):
        mlb.load_mlb_retrosheet_game_logs(2024)


def test_damaged_event_boundary_cannot_inherit_a_previous_game():
    from sportsdataverse.mlb.mlb_retrosheet_files import _records

    with zipfile.ZipFile(FIX / "events/1925eve.zip") as archive:
        rows = archive.read("1925BOS.EVA").splitlines()
        second = len(rows)
        rows.extend(archive.read("1925.EDA").splitlines())
    records = list(_records(b"\n".join(rows[: second + 1])))
    assert records[0][:2] == ("BOS192504220", 1)
    assert records[-1][:2] == ("BOS192504230", 1)
    with pytest.raises(AssetFetchError, match="without an identifier"):
        list(_records(b"\n".join([*rows[:second], rows[second][:3]])))


def test_empty_retrosheet_member_is_a_failed_fetch():
    with zipfile.ZipFile(FIX / "downloads/gameinfo.zip") as archive:
        table = archive.read("gameinfo.csv")
    with pytest.raises(AssetFetchError, match="no CSV"):
        rs._typed(table[:0], rs.Table(), "gameinfo.csv")
