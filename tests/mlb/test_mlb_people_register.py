"""Offline tests for ``load_mlb_chadwick_register`` against verbatim register shard slices."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import polars as pl
import pytest
import yaml

import sportsdataverse.mlb as mlb
from sportsdataverse.errors import AssetFetchError, SchemaDriftWarning
from sportsdataverse.mlb import load_mlb_chadwick_register
from sportsdataverse.mlb.mlb_people_register import CHADWICK_REGISTER_PEOPLE_URL

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_chadwick_register"
ROOT = Path(__file__).resolve().parents[2]


class _Resp:
    def __init__(self, body: bytes, status_code: int = 200):
        self.content = body
        self.text = body.decode("utf-8")
        self.status_code = status_code


def _header() -> bytes:
    return (FIX / "people-f.csv").read_bytes().split(b"\n", 1)[0] + b"\n"


@pytest.fixture
def served(monkeypatch):
    """Serve the two fixture shards verbatim; every other shard is the real header with no rows."""
    calls: list[str] = []

    def fake_download(url, *a, **k):
        calls.append(url)
        shard = url.rsplit("people-", 1)[1].removesuffix(".csv")
        path = FIX / f"people-{shard}.csv"
        return _Resp(path.read_bytes() if path.exists() else _header())

    monkeypatch.setattr("sportsdataverse._codegen_runtime.download", fake_download)
    return calls


def test_reads_all_16_shards_in_order(served):
    load_mlb_chadwick_register()
    assert served == [CHADWICK_REGISTER_PEOPLE_URL.format(shard=s) for s in "0123456789abcdef"]


def test_rows_and_id_dtypes(served):
    df = load_mlb_chadwick_register()
    assert df.height == 5 and df.width == 40
    assert df["key_person"].n_unique() == 5
    for c in ("key_mlbam", "key_fangraphs", "birth_year", "mlb_played_first", "mlb_umpired_last"):
        assert df.schema[c] == pl.Int64, c
    for c in ("key_person", "key_uuid", "key_retro", "key_bbref", "key_bbref_minors", "key_npb", "key_wikidata"):
        assert df.schema[c] == pl.Utf8, c
    trout = df.filter(pl.col("key_bbref") == "troutmi01").row(0, named=True)
    assert (trout["key_mlbam"], trout["key_fangraphs"], trout["key_retro"]) == (545361, 10155, "troum001")
    assert (trout["mlb_played_first"], trout["birth_year"]) == (2011, 1991)
    ichiro = df.filter(pl.col("key_bbref") == "suzukic01").row(0, named=True)
    assert (ichiro["key_mlbam"], ichiro["key_fangraphs"], ichiro["pro_played_first"]) == (400085, 1101, 1992)
    # a register person with no MLBAM id stays a row with a null key, never dropped or zero-filled
    assert df["key_mlbam"].null_count() == 2
    # NPB ids are zero-padded upstream; an integer cast would turn "01905114" into 1905114
    shima = df.filter(pl.col("key_person") == "f0b36cbd").row(0, named=True)
    assert (shima["key_npb"], shima["key_mlbam"]) == ("01905114", 660278)


def test_key_mlbam_dtype_matches_the_pbp_loader(served):
    """The documented join: key_mlbam onto load_mlb_pbp batter_id / pitcher_id."""
    schemas = yaml.safe_load((ROOT / "tools/codegen/schemas/loader_schemas.yaml").read_text(encoding="utf-8"))
    pbp = {c["name"]: c["type"] for c in schemas["load_mlb_pbp"]}
    assert pbp["batter_id"] == pbp["pitcher_id"] == "Int64"
    df = load_mlb_chadwick_register()
    pitches = pl.DataFrame({"batter_id": [545361, 400085]}, schema={"batter_id": pl.Int64})
    assert pitches.schema["batter_id"] == df.schema["key_mlbam"]
    joined = pitches.join(df, left_on="batter_id", right_on="key_mlbam", how="left")
    assert joined["key_bbref"].to_list() == ["troutmi01", "suzukic01"]


def test_a_page_instead_of_csv_fails_the_whole_load(monkeypatch):
    def fake_download(url, *a, **k):
        if url.endswith("people-7.csv"):
            return _Resp(b"<!DOCTYPE html><html>rate limited</html>")
        return _Resp(_header())

    monkeypatch.setattr("sportsdataverse._codegen_runtime.download", fake_download)
    with pytest.raises(AssetFetchError, match="page, not data"):
        load_mlb_chadwick_register()


def test_a_non_integer_value_keeps_the_column_as_text_and_warns(monkeypatch):
    """Upstream drift (a FanGraphs minor-league ``sa`` id in key_fangraphs) must not fail the load."""
    real = (FIX / "people-f.csv").read_bytes()
    trout = next(line for line in real.split(b"\n") if b",troutmi01," in line)
    drifted = real.replace(trout, trout.replace(b",10155,", b",sa3011918,"))  # one real line, one value changed
    assert drifted != real

    def fake_download(url, *a, **k):
        return _Resp(drifted if url.endswith("people-f.csv") else _header())

    monkeypatch.setattr("sportsdataverse._codegen_runtime.download", fake_download)
    with pytest.warns(SchemaDriftWarning, match=r"\['key_fangraphs'\]"):
        df = load_mlb_chadwick_register()
    assert df.schema["key_fangraphs"] == pl.Utf8 and df.schema["key_mlbam"] == pl.Int64
    assert "sa3011918" in df["key_fangraphs"].to_list() and "10155" not in df["key_fangraphs"].to_list()


def test_return_as_pandas(served):
    pdf = load_mlb_chadwick_register(return_as_pandas=True)
    assert len(pdf) == 5 and "key_mlbam" in pdf.columns


@pytest.mark.parametrize(
    ("table", "text_ids"),
    [("names", {"key_person"}), ("countries", {"key_iso_alpha2"}), ("links", {"key_person", "value"})],
)
def test_the_other_register_files(monkeypatch, table, text_ids):
    calls = []

    def fake_download(url, *a, **k):
        calls.append(url)
        return _Resp((FIX / f"{table}.csv").read_bytes())

    monkeypatch.setattr("sportsdataverse._codegen_runtime.download", fake_download)
    df = getattr(mlb, f"load_mlb_chadwick_{table}")()
    assert calls == [f"https://raw.githubusercontent.com/chadwickbureau/register/master/data/{table}.csv"]
    documented = yaml.safe_load(
        (ROOT / f"tools/codegen/schemas/autodoc/mlb/load_mlb_chadwick_{table}.yaml").read_text(encoding="utf-8")
    )
    types = {"character": pl.String, "integer": pl.Int64}
    assert dict(df.schema) == {c["name"]: types[c["type"]] for c in documented["columns"]}
    assert df.height == 5 and all(df.schema[c] == pl.String for c in text_ids)


def test_a_miscased_link_source_is_lowered(monkeypatch):
    # The header and a verbatim row of links.csv, one of eight spelled this way.
    body = (FIX / "links.csv").read_bytes().split(b"\n", 1)[0] + b"\n04f6a63a,tsncardS,15561\n"
    monkeypatch.setattr("sportsdataverse._codegen_runtime.download", lambda *a, **k: _Resp(body))
    assert mlb.load_mlb_chadwick_links().row(0) == ("04f6a63a", "tsncards", "15561")


def test_a_failed_register_file_raises(monkeypatch):
    monkeypatch.setattr("sportsdataverse._codegen_runtime.download", lambda *a, **k: _Resp(b"", 503))
    with pytest.raises(AssetFetchError):
        mlb.load_mlb_chadwick_names()


# --- mlb_playerid_lookup / mlb_playerid_reverse_lookup, on real register rows ---

LOOKUPS = json.loads((FIX / "lookup-expected.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def register() -> pl.DataFrame:
    """86 real register rows: everyone called Trout, Acuña, Griffey, Ohtani, Yastrzemski or Judge."""
    text = pl.read_csv(FIX / "lookup-sample.csv", infer_schema_length=0)
    return text.with_columns(
        pl.col("^(key_mlbam|key_fangraphs|birth_year|mlb_played_first|mlb_played_last)$").cast(pl.Int64)
    )


@pytest.mark.parametrize("case", LOOKUPS["search"], ids=lambda c: "-".join([*c["args"], *c["kwargs"]]))
def test_lookup_finds_the_expected_players(register, case):
    found = mlb.mlb_playerid_lookup(*case["args"], register=register, **case["kwargs"])
    # Similar names tie, so the set of players is what counts, not their order.
    assert sorted(found["key_mlbam"]) == sorted(set(case["key_mlbam"]))


@pytest.mark.parametrize("case", LOOKUPS["reverse_lookup"], ids=lambda c: c["key_type"])
def test_reverse_lookup_finds_the_expected_players(register, case):
    found = mlb.mlb_playerid_reverse_lookup(case["player_ids"], case["key_type"], register=register)
    assert found["key_mlbam"].to_list() == case["key_mlbam"]


def test_lookup_several_players_keeps_their_order(register):
    found = mlb.mlb_playerid_lookup(
        players=[("Trout", "Mike"), ("Judge", "Aaron"), ("Trout", "Dizzy")], register=register
    )
    assert found["key_mlbam"].to_list() == [545361, 592450, 123479]


def test_lookup_outside_the_major_leagues(register):
    assert mlb.mlb_playerid_lookup("Trout", register=register).height == 3
    everyone = mlb.mlb_playerid_lookup("Trout", mlb_only=False, register=register)
    assert everyone.height == register.filter(pl.col("name_last") == "Trout").height > 3


def test_reverse_lookup_any_takes_every_kind_of_id(register):
    for player_id in (545361, "545361", "troum001", "troutmi01", 10155):
        found = mlb.mlb_playerid_reverse_lookup(player_id, "any", register=register)
        assert found["name_first"].to_list() == ["Mike"], player_id


def test_reverse_lookup_takes_a_pandas_column_with_a_gap(register):
    ids = pd.Series([545361, None, 592450])
    assert ids.dtype == "float64"
    found = mlb.mlb_playerid_reverse_lookup(ids, register=register)
    assert sorted(found["name_last"]) == ["Judge", "Trout"]
    # One cell of a pandas column is a numpy scalar, not an int.
    one = pd.Series([545361])[0]
    assert mlb.mlb_playerid_reverse_lookup(one, register=register)["name_last"].to_list() == ["Trout"]


def test_lookups_download_the_register_when_none_is_given(served):
    assert mlb.mlb_playerid_lookup("Trout", "Mike")["key_retro"].to_list() == ["troum001"]
    assert mlb.mlb_playerid_reverse_lookup([400085])["name_last"].to_list() == ["Suzuki"]
    assert len(served) == 32


def test_lookup_arguments(register):
    with pytest.raises(ValueError, match="either last"):
        mlb.mlb_playerid_lookup(register=register)
    with pytest.raises(ValueError, match="either last"):
        mlb.mlb_playerid_lookup("Trout", players=[("Trout", "Mike")], register=register)
    with pytest.raises(ValueError, match="key_type"):
        mlb.mlb_playerid_reverse_lookup([1], "espn", register=register)
    pandas = mlb.mlb_playerid_lookup("Nobody", register=register, return_as_pandas=True)
    assert len(pandas) == 0 and list(pandas.columns)[:2] == ["name_first", "name_last"]
