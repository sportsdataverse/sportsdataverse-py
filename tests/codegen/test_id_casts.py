"""Loader-boundary id canonicalization (``_cast_ids_int64`` + the ``id_int64`` manifest).

The same ESPN id shipped as String on one release family and Int64 on another, so a
cross-dataset join matched **nothing** -- silently, with no error and a structurally
valid frame. These tests pin both halves of the fix: the cast is lossless-or-refused,
and every loader that declares ``id_int64`` actually emits the call.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._codegen_runtime import _cast_ids_int64

ROOT = Path(__file__).resolve().parents[2]


# --------------------------------------------------------------------------
# _cast_ids_int64: converts what is safe, refuses what is not
# --------------------------------------------------------------------------
@pytest.mark.parametrize(
    ("label", "values", "dtype", "expected_dtype", "expected"),
    [
        ("string integral", ["103", "2649", None], pl.Utf8, pl.Int64, [103, 2649, None]),
        ("int32 widens", [1, 2], pl.Int32, pl.Int64, [1, 2]),
        ("float-origin id", [123.0, 456.0], pl.Float64, pl.Int64, [123, 456]),
        ("already int64", [7, 8], pl.Int64, pl.Int64, [7, 8]),
        ("all-null text", [None, None], pl.Utf8, pl.Int64, [None, None]),
    ],
)
def test_cast_converts_integral_ids(label, values, dtype, expected_dtype, expected):
    df = pl.DataFrame({"team_id": pl.Series(values, dtype=dtype)})
    out = _cast_ids_int64(df, ["team_id"])
    assert out.schema["team_id"] == expected_dtype, label
    assert out["team_id"].to_list() == expected, label


@pytest.mark.parametrize(
    ("label", "values"),
    [
        # Not an integer id at all -- casting would null it out.
        ("non-numeric", ["ABC", "103"]),
        # Casts cleanly to 7 but SILENTLY changes the id. "no new nulls" is
        # necessary but not sufficient; the round-trip check is what catches this.
        ("zero-padded", ["007", "103"]),
        ("float with a real fraction", None),
    ],
)
def test_cast_refuses_when_it_would_change_the_id(label, values):
    if values is None:  # float that does not round-trip to an integer
        df = pl.DataFrame({"team_id": [1.5, 2.0]})
        before = df.schema["team_id"]
    else:
        df = pl.DataFrame({"team_id": values})
        before = pl.Utf8
    out = _cast_ids_int64(df, ["team_id"])
    assert out.schema["team_id"] == before, f"{label}: should have been left untouched"
    assert out["team_id"].to_list() == df["team_id"].to_list(), label


def test_cast_is_a_noop_for_missing_columns_and_empty_frames():
    assert _cast_ids_int64(pl.DataFrame({"x": [1]}), ["team_id"]).columns == ["x"]
    empty = pl.DataFrame({"team_id": []}, schema={"team_id": pl.Utf8})
    assert _cast_ids_int64(empty, ["team_id"]).height == 0


def test_empty_frame_cast_keeps_the_int64_contract():
    """A-L55: an all-empty result carries the same id dtype as a populated one, or a join on it fails."""
    empty = pl.DataFrame(schema={"team_id": pl.Utf8, "athlete_id": pl.Float64, "game_id": pl.Null})
    out = _cast_ids_int64(empty, ["team_id", "athlete_id", "game_id"])
    assert dict(out.schema) == {"team_id": pl.Int64, "athlete_id": pl.Int64, "game_id": pl.Int64}


def test_ids_are_never_float_stringified():
    """B-H5 / A-M14: a float-origin id is cast from its integer value, so it never reads ``"123.0"``; and no id
    column of a committed ESPN capture is a float (the parser dtype snapshot)."""
    import json

    out = _cast_ids_int64(pl.DataFrame({"player_id": [8445802.0, None]}), ["player_id"])
    assert out["player_id"].cast(pl.Utf8).to_list() == ["8445802", None]
    snap = json.loads((ROOT / "tests" / "espn_parser_dtype_snapshot.json").read_text(encoding="utf-8"))
    floats = {
        f"{stem}/{sec}/{col}": dt
        for stem, secs in snap.items()
        for sec, cols in secs.items()
        for col, dt in cols.items()
        if (col == "id" or col.endswith("_id")) and dt.startswith("Float")
    }
    assert floats == {}


def test_string_ids_are_stripped_before_the_cast():
    out = _cast_ids_int64(pl.DataFrame({"team_id": [" 103", "2649 ", None, "", " "]}), ["team_id"])
    assert out["team_id"].to_list() == [103, 2649, None, None, None]  # "" is no id (HockeyTech FloCoreEventId)


def test_cast_leaves_other_columns_alone():
    df = pl.DataFrame({"team_id": ["1"], "other_id": ["2"], "name": ["x"]})
    out = _cast_ids_int64(df, ["team_id"])
    assert out.schema["team_id"] == pl.Int64
    assert out.schema["other_id"] == pl.Utf8  # not declared -> untouched
    assert out.schema["name"] == pl.Utf8


# --------------------------------------------------------------------------
# manifest -> generated code
# --------------------------------------------------------------------------
def _declared_id_int64() -> dict[str, list[str]]:
    import yaml

    raw = yaml.safe_load((ROOT / "tools" / "codegen" / "endpoints" / "releases.yaml").read_text(encoding="utf-8"))
    return {ld["fn"]: ld["id_int64"] for ld in raw["loaders"] if ld.get("id_int64")}


def _declared_league() -> dict[str, str]:
    import yaml

    raw = yaml.safe_load((ROOT / "tools" / "codegen" / "endpoints" / "releases.yaml").read_text(encoding="utf-8"))
    return {ld["fn"]: ld["league"] for ld in raw["loaders"]}


def test_every_declared_loader_emits_the_cast():
    """A loader declaring ``id_int64`` must actually call it, or the manifest lies."""
    declared = _declared_id_int64()
    assert declared, "expected at least one loader to declare id_int64"
    leagues = _declared_league()
    for fn, cols in declared.items():
        league = leagues[fn]
        if league == "nfl":
            # Hand-written NFL loaders read through one shared reader that casts the registry's id columns.
            from sportsdataverse.nfl.nfl_tag_loaders import _NFL_TAG_RELEASES

            assert list(_NFL_TAG_RELEASES[fn.removeprefix("load_nfl_")][2]) == cols, fn
            continue
        src = (ROOT / "sportsdataverse" / league / f"{league}_loaders.py").read_text(encoding="utf-8")
        body = src.split(f"def {fn}(")[1].split("\ndef ")[0]
        assert "_cast_ids_int64(" in body, f"{fn} declares id_int64={cols} but emits no cast"


def test_declared_schema_agrees_with_the_cast():
    """A column canonicalized to Int64 must be DECLARED Int64.

    The declared schema drives the published returns table; if it still said String
    the docs would contradict what the loader hands back.
    """
    import yaml

    schemas = yaml.safe_load(
        (ROOT / "tools" / "codegen" / "schemas" / "loader_schemas.yaml").read_text(encoding="utf-8")
    )
    for fn, cols in _declared_id_int64().items():
        declared = {e["name"]: e["type"] for e in schemas.get(fn, [])}
        for col in cols:
            if col in declared:
                assert declared[col] == "Int64", f"{fn}.{col} cast to Int64 but declared {declared[col]}"


def test_empty_from_schema_pandas_ids_are_nullable_int64():
    """R981-11: the non-arrow pandas branch of ``_empty_from_schema`` gives the documented Int64 ids as pandas'
    nullable ``Int64``, the dtype a non-empty pandas result has (a plain ``to_pandas()`` gives numpy ``int64``)."""
    from sportsdataverse._codegen_runtime import _empty_from_schema

    pdf = _empty_from_schema("scoreboard", return_as_pandas=True)
    ids = [c for c in pdf.columns if c == "id" or c.endswith("_id")]
    assert len(pdf) == 0 and ids and {c: str(pdf[c].dtype) for c in ids} == dict.fromkeys(ids, "Int64")
    arrow = _empty_from_schema("scoreboard", return_as_pandas=True, arrow=True)
    assert {c: str(arrow[c].dtype) for c in ids} == dict.fromkeys(ids, "int64[pyarrow]")


# --------------------------------------------------------------------------
# id_int32: String ids whose release family ships them as Int32 (ESPN basketball)
# --------------------------------------------------------------------------
def test_cast_ids_int32_converts_and_refuses_overflow():
    from sportsdataverse._codegen_runtime import _cast_ids_int32

    df = pl.DataFrame(
        {"game_id": ["401804830", None], "big": [1, 2**40], "athlete_id": pl.Series([5, 6], dtype=pl.Int64)}
    )
    out = _cast_ids_int32(df, ["game_id", "big", "athlete_id"])
    assert out.schema["game_id"] == pl.Int32 and out["game_id"].to_list() == [401804830, None]
    assert out.schema["athlete_id"] == pl.Int32
    assert out.schema["big"] == pl.Int64 and out["big"].to_list() == [1, 2**40]  # does not fit: refused, not nulled


def _manifest() -> dict[str, dict]:
    import yaml

    raw = yaml.safe_load((ROOT / "tools" / "codegen" / "endpoints" / "releases.yaml").read_text(encoding="utf-8"))
    return {ld["fn"]: ld for ld in raw["loaders"]}


def _declared(key: str) -> dict[str, list[str]]:
    return {fn: ld[key] for fn, ld in _manifest().items() if ld.get(key)}


def test_every_id_int32_loader_emits_the_cast_and_declares_int32():
    import yaml

    declared = _declared("id_int32")
    assert {"load_mbb_game_rosters", "load_mbb_rosters", "load_nba_game_rosters", "load_nba_rosters"} <= set(declared)
    assert not set(declared) & {
        fn for fn, cols in _declared("id_int64").items() if set(cols) & set(declared.get(fn, []))
    }
    schemas = yaml.safe_load(
        (ROOT / "tools" / "codegen" / "schemas" / "loader_schemas.yaml").read_text(encoding="utf-8")
    )
    for fn, cols in declared.items():
        league = _manifest()[fn]["league"]
        src = (ROOT / "sportsdataverse" / league / f"{league}_loaders.py").read_text(encoding="utf-8")
        body = src.split(f"def {fn}(")[1].split("\ndef ")[0]
        call = body.split("_cast_ids_int32(")[1:]  # the formatter may wrap the call over lines
        assert call and all(f'"{c}"' in call[0] for c in cols), fn
        types = {e["name"]: e["type"] for e in schemas.get(fn, [])}
        assert all(types.get(c) == "Int32" for c in cols), (fn, {c: types.get(c) for c in cols})
