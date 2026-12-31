"""The international results loaders on real rows of the source's files."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError, SchemaDriftWarning
from sportsdataverse.soccer import soccer_international_results as ir
from tests.conftest import skip_if_no_live

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "international_results"
TABLES = list(ir._TABLES)


class _Resp:
    def __init__(self, body: bytes, status_code: int = 200) -> None:
        self.content, self.status_code, self.text = body, status_code, body.decode("utf-8", "replace")


def _load(table: str, **kwargs):
    return getattr(ir, f"load_soccer_international_{table}")(**kwargs)


def _serve(monkeypatch, body: bytes, status_code: int = 200) -> None:
    monkeypatch.setattr(ir, "download", lambda url, **kw: _Resp(body, status_code))


@pytest.fixture
def served(monkeypatch) -> list[str]:
    calls: list[str] = []

    def fake(url: str, **kwargs):
        calls.append(url)
        return _Resp((FIX / url.rsplit("/", 1)[1]).read_bytes())

    monkeypatch.setattr(ir, "download", fake)
    return calls


@pytest.mark.parametrize("table", TABLES)
def test_columns_types_and_every_value(served, table) -> None:
    df = _load(table)
    assert served == [f"https://raw.githubusercontent.com/martj42/international_results/master/{table}.csv"]
    assert df.schema == pl.Schema(ir._TABLES[table])
    source = pl.read_csv(FIX / f"{table}.csv", infer_schema=False, null_values=["NA", ""])
    assert df.columns == source.columns
    back = df.with_columns(pl.col(pl.Boolean).cast(pl.String).str.to_uppercase()).cast(pl.String)
    assert back.equals(source)


def test_results_keep_both_matches_of_the_same_day(served) -> None:
    df = _load("results").filter(date=dt.date(1974, 2, 17))
    assert df.select("home_score", "away_score").rows() == [(2, 1), (1, 2)]


def test_na_is_missing_not_text(served) -> None:
    goals = _load("goalscorers")
    unknown = goals.filter(pl.col("minute").is_null())
    assert unknown["scorer"].to_list() == ["Yiu Cheuk Yin", "Edward Acquah", "Edward Acquah"]
    final = goals.filter(date=dt.date(2022, 12, 18))
    assert final.filter(penalty=True)["minute"].to_list() == [23, 80, 118]
    assert final["assist"].null_count() == 4
    assert _load("shootouts")["first_shooter"].to_list() == [None, None, "France"]


def test_pandas_keeps_whole_numbers(served) -> None:
    goals = _load("goalscorers", return_as_pandas=True)
    assert str(goals["minute"].dtype) == "int64[pyarrow]" and goals["minute"].isna().sum() == 3


def test_a_value_of_another_type_keeps_its_column_as_text(monkeypatch) -> None:
    body = (FIX / "results.csv").read_bytes().replace(b"Lusail,Qatar,TRUE", b"Lusail,Qatar,yes")
    _serve(monkeypatch, body)
    with pytest.warns(SchemaDriftWarning, match=r"load_soccer_international_results: columns \['neutral'\]") as caught:
        df = ir.load_soccer_international_results()
    assert caught[0].filename == __file__  # the warning names the caller's line
    assert df["neutral"].to_list()[-1] == "yes" and df.schema["home_score"] == pl.Int64


def test_a_broken_body_is_a_failed_fetch(monkeypatch) -> None:
    body = (FIX / "results.csv").read_bytes()
    header = body.split(b"\n")[0] + b"\n"
    for bad, says in (
        (b"", "not a readable CSV"),
        (b"<!DOCTYPE html>\n<html></html>\n", "no column"),
        (header, "no rows"),
        (body.replace(b"tournament", b"competition"), r"no column \['tournament'\]"),
    ):
        _serve(monkeypatch, bad)
        with pytest.raises(AssetFetchError, match=says):
            ir.load_soccer_international_results()


def test_gone_and_refused_are_told_apart(monkeypatch) -> None:
    _serve(monkeypatch, b"404: Not Found", 404)
    with pytest.raises(NoDataError):
        ir.load_soccer_international_results()
    _serve(monkeypatch, b"slow down", 429)
    with pytest.raises(AssetFetchError):
        ir.load_soccer_international_results()


@skip_if_no_live
@pytest.mark.parametrize("table", TABLES)
def test_live(table) -> None:
    df = _load(table)
    assert df.schema == pl.Schema(ir._TABLES[table])
    assert df.height >= {"results": 50000, "shootouts": 700, "goalscorers": 47000, "former_names": 30}[table]
