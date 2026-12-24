"""The ``mlb_lahman`` build on real rows of the 2025 edition (``tests/fixtures/lahman/``)."""

from __future__ import annotations

import datetime as dt
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from tools import build_lahman as build

FIXTURES = Path(__file__).parents[1] / "fixtures" / "lahman"


@pytest.fixture()
def csv_dir(tmp_path) -> Path:
    folder = tmp_path / "csv"
    folder.mkdir()
    for table in build.TABLES.values():
        (folder / f"{table.file}.csv").write_bytes(gzip.decompress((FIXTURES / f"{table.file}.csv.gz").read_bytes()))
    return folder


@pytest.fixture()
def excerpt_sized(monkeypatch):
    """The row counts the build expects, cut to the excerpts'."""
    rows = {n: len(gzip.decompress((FIXTURES / f"{t.file}.csv.gz").read_bytes()).splitlines()) - 1 for n, t in TABLES}
    monkeypatch.setattr(build, "TABLES", {n: t._replace(rows=rows[n]) for n, t in TABLES})


TABLES = list(build.TABLES.items())


def _build(csv_dir: Path, out: Path, edition: int = 2025) -> int:
    return build.main(["--csv-dir", str(csv_dir), "--out", str(out), "--edition", str(edition)])


def _edit(csv_dir: Path, file: str, old: str, new: str) -> None:
    path = csv_dir / f"{file}.csv"
    text = path.read_bytes().decode("utf-8")
    assert text.count(old) >= 1
    path.write_bytes(text.replace(old, new, 1).encode("utf-8"))


def _row(name: str, csv_dir: Path, **where: object) -> dict:
    return build.read_table(name, csv_dir).row(
        by_predicate=pl.all_horizontal(pl.col(c) == v for c, v in where.items()), named=True
    )


def test_column_names():
    source = "playerID nameFirst G_1b teamIDwinner lgIDloser 2B InnOuts plyrMgr name_full retroID SOA birthYear LgWin"
    assert [build.column_name(c) for c in source.split()] == (
        "player_id name_first g_1b team_id_winner lg_id_loser doubles inn_outs plyr_mgr name_full retro_id soa "
        "birth_year lg_win"
    ).split()


def test_every_table_is_read_with_its_types_and_passes_the_checks(csv_dir):
    tables = {name: build.read_table(name, csv_dir) for name in build.TABLES}
    assert all(dict(frame.schema) == build.SCHEMAS[name] and frame.height for name, frame in tables.items())
    build.check(tables)


def test_known_seasons(csv_dir):
    ruth = _row("batting", csv_dir, player_id="ruthba01", year_id=1927)
    assert [ruth[c] for c in ("team_id", "g", "ab", "h", "doubles", "triples", "hr", "bb")] == [
        "NYA",
        151,
        540,
        192,
        29,
        8,
        60,
        137,
    ]
    assert (ruth["sf"], ruth["ibb"], ruth["gidp"]) == (None, None, None)  # not kept in 1927: unknown, not zero
    fernando = _row("pitching", csv_dir, player_id="valenfe01", year_id=1981)
    assert [fernando[c] for c in ("w", "l", "sho", "ip_outs", "era", "ba_opp")] == [13, 7, 8, 577, 2.48, 0.205]
    ohtani = _row("people", csv_dir, player_id="ohtansh01")
    assert (ohtani["debut"], ohtani["final_game"], ohtani["retro_id"]) == (dt.date(2018, 3, 29), None, "ohtas001")
    dodgers = _row("home_games", csv_dir, year_id=2025, team_id="LAN")
    assert (dodgers["park_key"], dodgers["span_first"], dodgers["games"]) == ("LOS03", dt.date(2025, 3, 27), 81)


def test_na_is_a_league_and_flags_tell_no_from_unknown(csv_dir):
    boston = _row("teams", csv_dir, year_id=1871)
    assert (boston["lg_id"], boston["ws_win"]) == ("NA", None)
    pirates = _row("teams", csv_dir, year_id=1927, team_id="PIT")
    assert (pirates["ws_win"], pirates["wc_win"]) == (False, None)
    assert _row("teams", csv_dir, year_id=1981, team_id="LAN")["ws_win"] is True


def test_text_is_kept_as_text_and_trimmed(csv_dir):
    assert "Waverly Park ," in (csv_dir / "Parks.csv").read_text("utf-8")
    assert _row("parks", csv_dir, park_key="WAV01")["park_alias"] == "Waverly Park"
    # 65 All-Star rows name more than one starting position; Sam Bankhead's 1942 is one of them.
    several = build.read_table("all_star", csv_dir).filter(pl.col("starting_pos").str.contains(";"))
    assert several.height == 65
    assert several.filter(player_id="bankhsa01", year_id=1942)["starting_pos"].to_list() == ["4;4"]


@pytest.mark.parametrize(
    ("file", "old", "new", "message"),
    [
        ("Batting", "stint,", "stintID,", "Batting.csv has the columns"),
        ("Batting", "ruthba01,1927,1,NYA,AL,151,", "ruthba01,1927,1,NYA,AL,15x,", "holds a value of another type"),
        ("Teams", ",Y,", ",X,", "holds a value of another type"),
        ("Batting", "ruthba01,1927,", "gehrilo01,1927,", "batting: 2 rows share a key"),
        ("People", "ruthba01", "ruthba99", "player_id values are not in people, first ruthba01"),
        ("Batting", "ruthba01,1927,1,NYA,", "ruthba01,1927,1,BOS,", "batting: 1 rows name a team season not in teams"),
        ("Parks", "LOS03", "LOS99", "park_key values are not in parks, first LOS03"),
        ("TeamsFranchises", "SEA,", "SEX,", "franch_id values are not in teams_franchises, first SEA"),
        ("CollegePlaying", "columbia", "columbus", "school_id values are not in schools, first columbus"),
        ("Batting", ",192,29,8,60,", ",192,29,8,59,", "home runs are not the sum of their batters', first"),
        ("Teams", ",TOR,TOR,TOR", ",TOR,TOR,TOR,", "has 49 values, not 48"),
        ("Batting", "ruthba01,1927,1,NYA,AL,151,", "ruthba01,1927,1,NYA,AL,151,0,", "has 23 values, not 22"),
        ("Batting", "ruthba01,1927,1,NYA,AL,151,", "ruthba01,1927,1,NYA,AL,", "has 21 values, not 22"),
        ("Batting", "ruthba01,1927,", '"ruthba01"x,1927,', "Batting.csv is not a UTF-8 CSV file"),
    ],
)
def test_the_build_stops_on_a_table_that_is_wrong(csv_dir, tmp_path, excerpt_sized, file, old, new, message):
    _edit(csv_dir, file, old, new)
    with pytest.raises(build.CheckError, match="nothing published") as stopped:
        _build(csv_dir, tmp_path / "out")
    assert message in str(stopped.value)
    assert not (tmp_path / "out").exists()


def test_the_build_stops_on_a_missing_or_short_table_and_on_another_edition(csv_dir, tmp_path, monkeypatch, request):
    with pytest.raises(build.CheckError, match="people has 380 rows; the 2025 edition had 24,270"):
        _build(csv_dir, tmp_path / "out")
    request.getfixturevalue("excerpt_sized")
    with pytest.raises(build.CheckError, match="teams ends in 2025, not 2026"):
        _build(csv_dir, tmp_path / "out", edition=2026)
    (csv_dir / "Schools.csv").unlink()
    with pytest.raises(build.CheckError, match="Schools.csv is missing"):
        _build(csv_dir, tmp_path / "out")


def test_the_build_stops_on_a_file_cut_short_or_in_another_encoding(csv_dir, tmp_path, excerpt_sized):
    path = csv_dir / "Salaries.csv"
    whole = path.read_bytes()
    path.write_bytes(whole[:-3])  # the last salary loses a digit and its line break, and still parses
    with pytest.raises(build.CheckError, match="Salaries.csv does not end with a line break"):
        _build(csv_dir, tmp_path / "out")
    path.write_bytes(whole.replace(b"AL", b"\xc9L", 1))
    with pytest.raises(build.CheckError, match="Salaries.csv is not a UTF-8 CSV file"):
        _build(csv_dir, tmp_path / "out")


@pytest.mark.parametrize("name", [n for n in build.TABLES if "year_id" in build.SCHEMAS[n]])
def test_a_yearly_table_has_to_reach_the_edition(csv_dir, name):
    tables = {n: build.read_table(n, csv_dir) for n in build.TABLES}
    tables[name] = tables[name].filter(pl.col("year_id") < 2025)
    sized = {n: t._replace(rows=tables[n].height) for n, t in TABLES}
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(build, "TABLES", sized)
        if name in build.ENDED:
            build.check_edition(tables, 2025)
        else:
            with pytest.raises(build.CheckError, match=f"^{name} ends in "):
                build.check_edition(tables, 2025)


def test_a_table_may_lose_two_rows_in_a_hundred_and_no_more(csv_dir, monkeypatch):
    tables = {n: build.read_table(n, csv_dir) for n in build.TABLES}
    sized = {n: t._replace(rows=tables[n].height) for n, t in TABLES}
    people = tables["people"].height
    monkeypatch.setattr(build, "TABLES", sized | {"people": sized["people"]._replace(rows=int(people / 0.98))})
    build.check_edition(tables, 2025)
    monkeypatch.setattr(build, "TABLES", sized | {"people": sized["people"]._replace(rows=int(people / 0.98) + 1)})
    with pytest.raises(build.CheckError, match=f"people has {people} rows"):
        build.check_edition(tables, 2025)


def test_every_modern_teams_home_runs_are_checked_and_no_older_ones(csv_dir):
    tables = {n: build.read_table(n, csv_dir) for n in build.TABLES}
    teams = tables["teams"]
    for year, team in teams.select("year_id", "team_id").rows():
        one = (pl.col("year_id") == year) & (pl.col("team_id") == team)
        tables["teams"] = teams.with_columns(hr=pl.when(one).then(pl.col("hr") + 1).otherwise(pl.col("hr")))
        if team in ("BS1", "HG"):  # the National Association and the Negro Leagues
            build.check(tables)
        else:
            with pytest.raises(build.CheckError, match=rf"first \({year}, '{team}'"):
                build.check(tables)


def test_write_stops_when_a_file_does_not_read_back(csv_dir, tmp_path, excerpt_sized, monkeypatch):
    monkeypatch.setattr(build.pl, "read_parquet", lambda path: pl.DataFrame())
    with pytest.raises(build.CheckError, match="people.parquet does not read back"):
        _build(csv_dir, tmp_path / "out")
    assert not (tmp_path / "out" / "SHA256SUMS").exists()


def test_write_gives_every_file_its_credit_and_its_hash(csv_dir, tmp_path, excerpt_sized):
    out = tmp_path / "out"
    assert _build(csv_dir, out) == 0
    sums = dict(reversed(line.split("  ")) for line in (out / "SHA256SUMS").read_text("utf-8").splitlines())
    assert set(sums) == {f"{name}.parquet" for name in build.TABLES} | {"README.md"}
    assert all(build._sha256(out / name) == digest for name, digest in sums.items())
    readme = (out / "README.md").read_text("utf-8")
    assert build.LAHMAN_NOTICE.format(edition=2025) in readme and "| schools.parquet | 1 |" in readme
    assert "{" not in readme
    with pytest.raises(build.CheckError, match="is not empty"):
        _build(csv_dir, out)


def _github(
    monkeypatch, *, view: tuple[int, str] = (0, ""), lose: str = "", damage: str = "", digest: bool = True
) -> list[list[str]]:
    """Stand in for the ``gh`` calls ``upload`` makes; ``lose`` never arrives, ``damage`` arrives as other bytes."""
    calls: list[list[str]] = []
    there: dict[str, str] = {}

    def send(files, tag, **_):
        calls.append(["upload", tag])
        there.update({p.name: "0" * 64 if p.name == damage else build._sha256(p) for p in files if p.name != lose})

    def gh(args):
        calls.append(args)
        return json.dumps(
            {"assets": [{"name": n, "digest": f"sha256:{d}" if digest else None} for n, d in there.items()]}
        )

    def run(args, **_):
        calls.append(args[1:])
        return type("Ran", (), {"returncode": view[0], "stderr": view[1]})

    monkeypatch.setattr("subprocess.run", run)
    monkeypatch.setattr("sportsdataverse.release._gh_env", dict)
    monkeypatch.setattr("sportsdataverse.release._invoke_gh", gh)
    monkeypatch.setattr("sportsdataverse.release.sportsdataverse_upload", send)
    return calls


def test_upload(csv_dir, tmp_path, excerpt_sized, monkeypatch, capsys):
    out = tmp_path / "out"
    _build(csv_dir, out)
    only = ["--out", str(out), "--upload-only"]
    repo = "sportsdataverse/sportsdataverse-data"
    view = ["release", "view", "mlb_lahman", "-R", repo]
    after = [["upload", "mlb_lahman"], ["api", f"repos/{repo}/releases/tags/mlb_lahman"]]

    calls = _github(monkeypatch, view=(1, "release not found"))
    assert build.main(only) == 0
    create = calls[1]
    assert calls == [view, create, *after]
    assert create[:-1] == ["release", "create", "mlb_lahman", "-R", repo, "--title", "mlb_lahman", "--notes"]
    # The data repository's own license is another one, so the release page states this one, and the credit.
    assert build.LAHMAN_NOTICE.format(edition=2025) in create[-1] and "under the same license" in create[-1]
    assert "all 29 files are on mlb_lahman" in capsys.readouterr().out

    calls = _github(monkeypatch)
    assert build.main(only) == 0
    assert calls == [view, ["release", "edit", "mlb_lahman", "-R", repo, "--notes", create[-1]], *after]


@pytest.mark.parametrize(
    ("github", "message"),
    [
        ({"lose": "people.parquet"}, r"1 files are not on the release as built \(\['people.parquet'\]\)"),
        ({"damage": "teams.parquet"}, r"1 files are not on the release as built \(\['teams.parquet'\]\)"),
        ({"digest": False}, "29 files are not on the release as built"),
    ],
)
def test_upload_says_when_the_release_does_not_hold_the_build(
    csv_dir, tmp_path, excerpt_sized, monkeypatch, github, message
):
    _build(csv_dir, tmp_path / "out")
    _github(monkeypatch, **github)
    with pytest.raises(SystemExit, match=message):
        build.main(["--out", str(tmp_path / "out"), "--upload-only"])


def test_upload_sends_nothing_without_github_or_a_finished_build(csv_dir, tmp_path, excerpt_sized, monkeypatch):
    out = tmp_path / "out"
    only = ["--out", str(out), "--upload-only"]
    _build(csv_dir, out)
    calls = _github(monkeypatch, view=(1, "HTTP 401: Bad credentials"))
    with pytest.raises(SystemExit, match="Bad credentials"):
        build.main(only)
    assert [c[1] for c in calls] == ["view"]

    (out / "schools.parquet").write_bytes(b"changed")
    calls = _github(monkeypatch)
    with pytest.raises(build.CheckError, match="is not the build SHA256SUMS describes"):
        build.main(only)
    (out / "SHA256SUMS").unlink()
    with pytest.raises(build.CheckError, match="holds no finished build"):
        build.main(only)
    assert not calls
