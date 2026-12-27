"""Scalar coercions in the basketball parsers: whole floats are ids, never ``"123.0"``; NaN / inf never raise."""

from __future__ import annotations

import subprocess
import sys
import warnings

import pytest

from sportsdataverse._codegen_runtime import _from_rows
from sportsdataverse.basketball.acb import acb_parsers as acb
from sportsdataverse.basketball.atrium import atrium_parsers as atrium
from sportsdataverse.basketball.fiba_hub import fiba_frames as fiba
from sportsdataverse.basketball.kbl import kbl_parsers as kbl
from sportsdataverse.basketball.kzs import kzs_parsers as kzs
from sportsdataverse.basketball.lba import lba_parsers as lba
from sportsdataverse.basketball.nbl_au import nbl_rosetta_parsers as nbl
from sportsdataverse.basketball.tbf import tbf_parsers as tbf
from sportsdataverse.basketball.vtb import vtb_frames as vtb
from sportsdataverse.hockey.ha import ha_parsers as ha
from sportsdataverse.hockey.liiga import liiga_parsers as liiga

STRINGIFIERS = [acb._s, atrium._text, tbf._s]


@pytest.mark.parametrize("fn", STRINGIFIERS, ids=["acb._s", "atrium._text", "tbf._s"])
def test_a_whole_float_id_is_its_digits(fn):
    assert fn(123.0) == "123"
    assert fn(-7.0) == "-7"
    assert fn(123) == "123"
    assert fn(1.5) == "1.5"


@pytest.mark.parametrize("fn", STRINGIFIERS, ids=["acb._s", "atrium._text", "tbf._s"])
@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_a_non_finite_float_is_null_not_an_error(fn, bad):
    assert fn(bad) is None


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf"), 1.5])
def test_kbl_int_refuses_non_integral_and_non_finite_floats_quietly(bad):
    assert kbl._i(bad) is None


def test_kbl_int_keeps_whole_floats():
    assert kbl._i(12.0) == 12 and kbl._i(" 12 ") == 12 and kbl._i(True) is None


@pytest.mark.parametrize("bad", [float("nan"), float("inf")])
def test_acb_int_is_quiet_on_non_finite_floats(bad):
    assert acb._i(bad) is None


def test_tbf_table_check_survives_python_O():
    """The ROWS / TABLES consistency check is an explicit raise, so ``python -O`` still runs it (and passes)."""
    out = subprocess.run(
        [
            sys.executable,
            "-O",
            "-c",
            "import sportsdataverse.basketball.tbf.tbf_parsers as p; print(set(p.ROWS) == set(p.TABLES))",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert out.stdout.strip() == "True"


_FRAMES = [
    pytest.param(fn, id=name)
    for name, fn in {
        "fiba": fiba._frame,
        "kzs": kzs._frame,
        "lba": lba._frame,
        "nbl": nbl._frame,
        "vtb": vtb.frame,
        "ha": ha._frame,
        "liiga": liiga._frame,
    }.items()
]


@pytest.mark.parametrize("odd", [[1], {"a": 1}], ids=["list", "object"])
@pytest.mark.parametrize("plain", [[1, 2], ["p", "q"], [1.5, 2.5], [True, False]], ids=["int", "text", "float", "bool"])
@pytest.mark.parametrize("fn", _FRAMES)
def test_a_list_or_object_among_plain_values_is_null_and_every_row_stays(fn, plain, odd):
    with pytest.warns(UserWarning, match=r"\['v'\], where a plain value belongs, is null"):
        df = fn([{"k": 1, "v": plain[0]}, {"k": 2, "v": odd}, {"k": 3, "v": plain[1]}])
    # the HockeyAllsvenskan reader makes an undocumented column text
    text = [None if v is None else str(v).lower() for v in df["v"].to_list()]
    assert [int(k) for k in df["k"]] == [1, 2, 3] and text == [str(plain[0]).lower(), None, str(plain[1]).lower()]


@pytest.mark.parametrize("values", [[[1], {"a": 1}], [[1], None], [None, {"a": 1}]], ids=["both", "list", "object"])
@pytest.mark.parametrize("fn", _FRAMES)
def test_a_column_without_a_plain_value_is_null_and_every_row_stays(fn, values):
    with pytest.warns(UserWarning, match=r"\['v'\], where a plain value belongs, is null"):
        df = fn([{"k": n, "v": v} for n, v in enumerate(values)])
    assert [int(k) for k in df["k"]] == [0, 1] and df["v"].to_list() == [None, None]


def test_the_warning_names_a_game_only_when_every_row_is_of_that_game():
    """A schedule's rows are of many games: the first one's id would send the reader to the wrong game."""
    for games, name in (((5, 5), "game_id 5: "), ((5, 6), ""), ((5, None), "")):
        with pytest.warns(UserWarning) as caught:
            _from_rows([{"game_id": g, "v": v} for g, v in zip(games, (1, [2]))])
        assert [str(w.message) for w in caught] == [
            f"{name}a list or object in ['v'], where a plain value belongs, is null"
        ]


@pytest.mark.parametrize("fn", _FRAMES)
def test_the_warning_is_raised_when_warnings_are_errors_and_unreadable_rows_warn(fn):
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with pytest.raises(UserWarning, match="is null"):
            fn([{"k": 1, "v": [1]}])
    with pytest.warns(UserWarning, match="the table is empty"):
        assert fn([{"k": 1}, {"k": object()}]).height == 0


@pytest.mark.parametrize("key", ["match_id", "game_id", "game_cms_id"])
def test_a_loop_over_games_warns_for_each_game(key):
    with warnings.catch_warnings(record=True) as said:
        warnings.simplefilter("default")  # the same text at the same place is shown once
        for game in (1, 2, 2):
            _from_rows([{key: game, "v": [1]}])
    assert [str(w.message).split(":")[0] for w in said] == [f"{key} 1", f"{key} 2"]
