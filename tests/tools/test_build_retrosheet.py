"""The ``mlb_retrosheet`` build on Retrosheet's own files cut to a few games (``tests/fixtures/mlb_retrosheet/``)."""

from __future__ import annotations

import hashlib
import io
import zipfile
from pathlib import Path

import polars as pl
import pytest

import sportsdataverse.mlb as mlb
from sportsdataverse.errors import NoDataError
from sportsdataverse.mlb import mlb_retrosheet as mr
from sportsdataverse.mlb import mlb_retrosheet_files as mf
from sportsdataverse.mlb import mlb_retrosheet_runtime as rs
from tools import build_retrosheet as build

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_retrosheet"


def _season_archive() -> bytes:
    """2019's archive as Retrosheet serves it, plays included: the fixtures keep the plays in their other archive."""
    body = io.BytesIO()
    with zipfile.ZipFile(body, "w") as out:
        for name in ("downloads/2019/2019csvs.zip", "downloads/plays/2019plays.zip"):
            with zipfile.ZipFile(FIX / name) as z:
                for member in z.namelist():
                    out.writestr(member, z.read(member))
    return body.getvalue()


@pytest.fixture
def served(monkeypatch):
    logs = zipfile.ZipFile(FIX / "chadwick.zip")
    calls: list[str] = []

    def fetch(url):
        calls.append(url)
        path = url.removeprefix(f"{rs.RETROSHEET}/")
        if path == "downloads/2019/2019csvs.zip":
            return _season_archive()
        if (FIX / path).is_file():
            return (FIX / path).read_bytes()
        name = url.removeprefix(f"{rs.CHADWICK_RETROSHEET}/")
        if name in logs.namelist():
            return logs.read(name)
        raise NoDataError(url)

    monkeypatch.setattr(rs, "_fetch", fetch)
    monkeypatch.setattr(mf._rs, "_fetch", fetch)
    monkeypatch.setattr(rs, "_kept", None)
    monkeypatch.setattr(mr, "_SUBSETS", ("natlassn",))  # the sets and logs the fixtures hold
    monkeypatch.setattr(mf, "_SPECIAL_LOGS", {"world_series": mf._SPECIAL_LOGS["world_series"]})
    return calls


@pytest.fixture
def built(served, tmp_path):
    out = tmp_path / "out"
    return out, build.build(out, seasons=[1871, 2019], log_seasons=[1871])


def _published(out: Path, name: str) -> pl.DataFrame:
    return pl.read_parquet(out / f"retrosheet_{name}.parquet")


def test_the_files_and_what_the_readme_and_sums_say_of_them(built):
    out, report = built
    names = {p.name for p in out.iterdir()}
    seasons = {f"retrosheet_{t}_{s}.parquet" for t in build.SEASON_TABLES for s in (1871, 2019)}
    assert seasons - names == {"retrosheet_plays_1871.parquet"}  # Retrosheet has none
    whole = {f"retrosheet_{t}.parquet" for t in ("games", "subsets", "game_logs", *build.WHOLE_TABLES)}
    assert whole <= names and any(n.startswith("retrosheet_wpbl_") for n in names)
    assert not [n for n in names if n.startswith("retrosheet_wpbl_events")]
    sums = dict(line.split("  ")[::-1] for line in (out / "SHA256SUMS").read_text().splitlines())
    assert set(sums) == names - {"SHA256SUMS"}
    assert all(hashlib.sha256((out / n).read_bytes()).hexdigest() == digest for n, digest in sums.items())
    readme = (out / "README.md").read_text()
    assert mr.RETROSHEET_NOTICE in readme and "| retrosheet_batting_<season> | 2 |" in readme
    assert report["plays"]["rows"] == 168


def test_a_season_file_is_what_the_loader_gives_with_a_season(built, monkeypatch):
    out, _ = built

    def absent(url):
        raise NoDataError(url)

    monkeypatch.setattr(mr._rt, "_fetch_release_parquet", absent)
    for table in build.SEASON_TABLES:
        published = _published(out, f"{table}_2019")
        assert published["season"].unique().to_list() == [2019]
        assert published.drop("season").equals(getattr(mlb, f"load_mlb_retrosheet_{table}")(2019))


def test_game_logs_say_which_kind_and_the_subsets_which_games(built):
    out, _ = built
    assert _published(out, "game_logs").group_by("kind", "season").len().sort("season").rows() == [
        ("regular", 1871, 3),
        ("world_series", 1903, 8),
        ("world_series", 2019, 7),
    ]
    assert _published(out, "subsets").rows() == [("natlassn", "FW1187105040", 1871)]


def _tables(served) -> tuple[dict[str, pl.DataFrame], pl.DataFrame]:
    return build.season_tables(2019), mlb.load_mlb_retrosheet_games()


def test_a_sound_season_passes_and_each_fault_stops_the_build(served):
    tables, games = _tables(served)
    build.check_season(2019, tables, games)
    plays, batting = tables["plays"], tables["batting"]
    first = plays["gid"][0]
    faults = {
        "rows share a": {**tables, "plays": pl.concat([plays, plays.head(1)])},
        "not in the game table": {**tables, "batting": batting.with_columns(gid=pl.lit("XXX201904040"))},
        "it should have are missing": {**tables, "plays": plays.filter(pl.col("gid") != first)},
        "the runs are not the score": {**tables, "plays": plays.with_columns(runs=pl.col("runs") + 1)},
    }
    for message, broken in faults.items():
        with pytest.raises(build.CheckError, match=message):
            build.check_season(2019, broken, games)
    with pytest.raises(build.CheckError, match="plays 2019: 2 games it should have are missing"):
        build.check_season(2019, {t: f for t, f in tables.items() if t != "plays"}, games)


def test_a_build_never_adds_to_another_ones_files(served, tmp_path):
    (tmp_path / "retrosheet_plays_1900.parquet").write_bytes(b"old")
    with pytest.raises(build.CheckError, match="is not empty"):
        build.build(tmp_path, seasons=[2019])


def test_the_cache_reads_a_file_once(tmp_path):
    asked = []

    def fetch(url):
        asked.append(url)
        return b"body"

    read = build.cached_fetch(fetch, tmp_path / "cache")
    assert [read("https://www.retrosheet.org/a/b.zip") for _ in range(2)] == [b"body", b"body"]
    assert len(asked) == 1


def _release(monkeypatch, out, there: dict[str, str], lose: str = "") -> list[str]:
    sent: list[str] = []

    def send(files, tag, **_):
        for f in files:
            sent.append(f.name)
            if f.name != lose:
                there[f.name] = build._sha256(f)

    monkeypatch.setattr("sportsdataverse.release.sportsdataverse_upload", send)
    monkeypatch.setattr("sportsdataverse.release._gh_env", dict)
    monkeypatch.setattr("subprocess.run", lambda *a, **k: type("R", (), {"returncode": 0, "stderr": ""})())
    monkeypatch.setattr(build, "_published", lambda: dict(there))
    return sent


def test_upload_sends_what_is_not_there_and_checks_what_arrived(built, monkeypatch):
    out, _ = built
    files = {p.name for p in out.iterdir()}
    there = {"retrosheet_games.parquet": build._sha256(out / "retrosheet_games.parquet"), "README.md": "0" * 64}
    sent = _release(monkeypatch, out, there)
    build.upload(out)
    assert set(sent) == files - {"retrosheet_games.parquet"}
    sent.clear()
    build.upload(out)
    assert sent == []
    _release(monkeypatch, out, {}, lose="retrosheet_teams.parquet")
    with pytest.raises(SystemExit, match=r"1 files are not on the release as built \(\['retrosheet_teams.parquet'\]\)"):
        build.upload(out)


def test_upload_refuses_a_folder_that_is_not_the_build(built, monkeypatch):
    out, _ = built
    sent = _release(monkeypatch, out, {})
    (out / "retrosheet_teams.parquet").write_bytes(b"changed")
    with pytest.raises(build.CheckError, match="is not the build SHA256SUMS describes"):
        build.upload(out)
    assert sent == []
