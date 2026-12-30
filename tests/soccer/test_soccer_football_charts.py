"""The Football Charts loader on real rows of the published file and a real Zenodo record."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.soccer import soccer_football_charts as fc
from tests.conftest import skip_if_no_live

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "football_charts"
FILE_URL = "https://zenodo.org/api/records/23348754/files/football_charts_matches.csv/content"


class _Resp:
    def __init__(self, body: bytes, status_code: int = 200) -> None:
        self.content, self.status_code, self.text = body, status_code, body.decode("utf-8", "replace")

    def json(self):
        return json.loads(self.content)


def _record(md5: str | None = None) -> bytes:
    """The real record; its checksum is the whole file's, so an excerpt needs its own."""
    record = json.loads((FIX / "record.json").read_text(encoding="utf-8"))
    if md5:
        next(f for f in record["files"] if f["key"] == fc.FOOTBALL_CHARTS_FILE)["checksum"] = f"md5:{md5}"
    return json.dumps(record).encode()


def _serve(
    monkeypatch, record: bytes, body: bytes, status: int = 200, record_status: int = 200
) -> list[tuple[str, dict]]:
    calls: list[tuple[str, dict]] = []

    def fake(url: str, **kwargs):
        calls.append((url, kwargs.get("headers") or {}))
        return _Resp(record, record_status) if url == fc.FOOTBALL_CHARTS_RECORD_URL else _Resp(body, status)

    monkeypatch.setattr(fc, "download", fake)
    return calls


@pytest.fixture
def served(monkeypatch) -> list[tuple[str, dict]]:
    body = (FIX / "football_charts_matches.csv").read_bytes()
    return _serve(monkeypatch, _record(hashlib.md5(body, usedforsecurity=False).hexdigest()), body)


def test_the_newest_version_is_read_under_the_package_name(served) -> None:
    df = fc.load_soccer_football_charts_matches()
    assert [url for url, _ in served] == [fc.FOOTBALL_CHARTS_RECORD_URL, FILE_URL]
    # Zenodo answers 429 to a client that does not name itself.
    assert all("sportsdataverse-py" in headers["User-Agent"] for _, headers in served)
    assert df.schema == pl.Schema(fc._SCHEMA)


def test_every_value_is_as_published(served) -> None:
    df = fc.load_soccer_football_charts_matches()
    source = pl.read_csv(FIX / "football_charts_matches.csv", infer_schema=False, null_values=[""])
    text = [c for c in df.columns if c not in ("kickoff_utc", "first_goal_time")]
    assert df.select(pl.col(text).cast(pl.String)).equals(source.select(text))
    assert df["first_goal_time"].equals(source["first_goal_time"].cast(pl.Float64))
    assert df["kickoff_utc"].dt.to_string("%Y-%m-%dT%H:%M:%SZ").equals(source["kickoff_utc"])
    assert df["kickoff_utc"][0] == dt.datetime(2023, 9, 15, 15, tzinfo=dt.timezone.utc)


def test_the_documented_quirks_are_left_as_published(served) -> None:
    df = fc.load_soccer_football_charts_matches()
    assert df.filter(pl.struct(df.columns).is_duplicated())["home_team"].to_list() == ["Bourg en Bresse"] * 2
    odd = df.filter(pl.col("first_goal_time") % 1 != 0)
    assert odd.height == 9 and set(odd["league"]) == {"italy19"}
    assert odd["all_goal_times"].to_list().count("Not found") == 7


def test_pandas_keeps_whole_numbers(served) -> None:
    df = fc.load_soccer_football_charts_matches(return_as_pandas=True)
    assert str(df["home_goals"].dtype) == "int64[pyarrow]" and len(df) == 16


def test_a_file_that_misses_its_checksum_is_refused(monkeypatch) -> None:
    _serve(monkeypatch, _record(), (FIX / "football_charts_matches.csv").read_bytes())
    with pytest.raises(AssetFetchError, match="md5"):
        fc.load_soccer_football_charts_matches()


def test_gone_refused_and_renamed(monkeypatch) -> None:
    _serve(monkeypatch, _record(), b"", 404)
    with pytest.raises(NoDataError):
        fc.load_soccer_football_charts_matches()
    _serve(monkeypatch, _record(), b"", 429)
    with pytest.raises(AssetFetchError):
        fc.load_soccer_football_charts_matches()
    _serve(monkeypatch, _record().replace(b"football_charts_matches.csv", b"matches.csv"), b"")
    with pytest.raises(AssetFetchError, match="has no football_charts_matches.csv"):
        fc.load_soccer_football_charts_matches()


def test_a_record_that_cannot_be_used_is_a_failed_fetch(monkeypatch) -> None:
    _serve(monkeypatch, _record(), b"", record_status=404)
    with pytest.raises(NoDataError):
        fc.load_soccer_football_charts_matches()
    _serve(monkeypatch, _record(), b"", record_status=429)
    with pytest.raises(AssetFetchError, match="429"):
        fc.load_soccer_football_charts_matches()
    record = json.loads(_record())
    for entry in record["files"]:
        del entry["links"]
    for changed in (record, [record]):
        _serve(monkeypatch, json.dumps(changed).encode(), b"")
        with pytest.raises(AssetFetchError, match="not in the form"):
            fc.load_soccer_football_charts_matches()


@skip_if_no_live
def test_live() -> None:
    df = fc.load_soccer_football_charts_matches()
    assert df.schema == pl.Schema(fc._SCHEMA) and df.height >= 70000
    assert df.select((pl.col("home_goals") + pl.col("away_goals") == pl.col("total_goals")).all()).item()
