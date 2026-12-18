"""Offline tests for the phase 2 ``sdv`` commands: search/docs/columns, call, load, doctor, config.

The docs commands run on the schema-true tiny index from tests/sdv_docs; ``call`` replays the committed
ESPN capture ``scoreboard_cfb.json``; ``load`` replays two committed release slices.
"""

from __future__ import annotations

import inspect
import json
import os
import subprocess
import sys
from pathlib import Path
import datetime
from typing import List, Literal, Optional, Union

import pytest

pytest.importorskip("cyclopts")

import polars as pl  # noqa: E402

from sdv_cli import library  # noqa: E402
from sdv_cli.commands import CALL_HELP, _route_call_help, run  # noqa: E402
from tests.conftest import FIXTURES_ROOT, patch_espn_fetch  # noqa: E402
from tests.sdv_docs.conftest import make_tiny_db  # noqa: E402


@pytest.fixture
def docs_db(tmp_path, monkeypatch):
    db = make_tiny_db(tmp_path / "tiny.sqlite")
    monkeypatch.setenv("SDV_DOCS_DB", str(db))
    monkeypatch.setenv("SDV_CONFIG", str(tmp_path / "cfg" / "sdv.toml"))
    return db


def _json(argv, capsys):
    rc = run(["--json", *argv])
    return rc, json.loads(capsys.readouterr().out)


# ---------------------------------------------------------------------------
# docs commands
# ---------------------------------------------------------------------------


def test_docs_commands_never_import_the_library(docs_db):
    """search/docs/columns answer from the index alone; importing sportsdataverse would cost seconds."""
    code = (
        "import sys, contextlib, io\n"
        "from sdv_cli.app import main\n"
        "with contextlib.redirect_stdout(io.StringIO()):\n"
        "    rcs = [main(['search', 'play', 'by', 'play']), main(['docs', 'load_nhl_pbp']),"
        " main(['columns', 'game_id'])]\n"
        "print(rcs, 'sportsdataverse' in sys.modules)"
    )
    env = {**os.environ, "SDV_DOCS_DB": str(docs_db)}
    out = subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True, env=env).stdout
    assert out.strip() == "[0, 0, 0] False"


def test_search_takes_several_words_and_filters(docs_db, capsys):
    rc, hits = _json(["search", "play", "by", "play", "--league", "nhl"], capsys)
    assert rc == 0
    assert hits and {h["league"] for h in hits} == {"nhl"}
    assert "load_nhl_pbp" in {h["name"] for h in hits}


def test_search_miss_exits_1(docs_db, capsys):
    assert run(["search", "zzzqqq"]) == 1
    assert "no index entry matched" in capsys.readouterr().err


def test_docs_returns_signature_params_columns_and_r_twin(docs_db, capsys):
    rc, docs = _json(["docs", "load_nhl_pbp", "--lang", "python"], capsys)
    assert rc == 0 and len(docs) == 1
    d = docs[0]
    assert d["function"]["signature"].startswith("load_nhl_pbp(")
    assert [p["name"] for p in d["params"]] == ["seasons", "return_as_pandas"]
    assert "game_id" in {c["name"] for c in d["columns"]}


def test_docs_miss_suggests_and_exits_1(docs_db, capsys):
    assert run(["docs", "load_nhl_pb"]) == 1
    assert "no function matched 'load_nhl_pb'" in capsys.readouterr().err


def test_columns_finds_the_functions_returning_a_column(docs_db, capsys):
    rc, rows = _json(["columns", "GAME_ID"], capsys)
    assert rc == 0
    assert "load_nhl_pbp" in {r["function"] for r in rows}
    assert all(r["name"].lower() == "game_id" for r in rows)


def test_missing_index_is_an_error_not_a_traceback(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("SDV_DOCS_DB", str(tmp_path / "nope.sqlite"))
    monkeypatch.setenv("SDV_CONFIG", str(tmp_path / "sdv.toml"))
    assert run(["search", "pbp"]) == 2
    assert capsys.readouterr().err.startswith("sdv: the sdv-docs index is unavailable")


# ---------------------------------------------------------------------------
# call
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("name", "annotation", "indexed", "expected"),
    [
        ("seasons", inspect.Parameter.empty, None, List[int]),  # untyped in ~300 loaders
        ("seasons", inspect.Parameter.empty, "int | list[int]", List[int]),
        ("seasons", "List[int]", None, List[int]),
        ("dates", "Optional[int]", None, int),
        ("team_id", "Union[int, str]", None, str),
        ("x", "float | None", None, float),
        ("flag", "bool", None, bool),
        ("cols", "Optional[Sequence[str]]", None, List[str]),
        ("df", "pl.DataFrame", None, None),  # not shell-typed
        ("free", inspect.Parameter.empty, None, str),
    ],
)
def test_cli_type_maps_library_annotations(name, annotation, indexed, expected):
    assert library.cli_type(name, annotation, indexed) == expected


def test_cli_wrapper_drops_return_as_pandas_and_keeps_the_docstring():
    from sportsdataverse.cfb import espn_cfb_scoreboard

    w = library.cli_wrapper(espn_cfb_scoreboard)
    params = inspect.signature(w).parameters
    assert "return_as_pandas" not in params and "kwargs" not in params
    assert params["dates"].annotation is str  # Optional[Union[int, str]]: ids and dates pass as text
    assert params["week"].annotation is int and params["limit"].annotation is int
    assert w.__doc__ == espn_cfb_scoreboard.__doc__


def test_cli_wrapper_types_untyped_params_from_the_index_then_the_default():
    def untyped(seasons, week=None, limit=500, label=None):
        """Doc."""

    params = inspect.signature(library.cli_wrapper(untyped, {"week": "Optional[int]"})).parameters
    assert params["seasons"].annotation == List[int]
    assert params["week"].annotation is int  # the index
    assert params["limit"].annotation is int  # the default
    assert params["label"].annotation is str  # nothing to go on


def test_cli_wrapper_refuses_a_required_frame_argument():
    def needs_frame(df: "pl.DataFrame", n: int = 1) -> None:  # noqa: F821 -- annotation text only
        """Doc."""

    with pytest.raises(ValueError, match="can't be given from the shell"):
        library.cli_wrapper(needs_frame)


def _scoreboard(monkeypatch):
    body = json.loads((FIXTURES_ROOT / "espn" / "scoreboard_cfb.json").read_text(encoding="utf-8"))
    patch_espn_fetch(monkeypatch, body)
    monkeypatch.setattr(library, "_indexed_types", lambda name: {})


def test_call_runs_a_wrapper_on_a_captured_reply(monkeypatch, capsys, tmp_path):
    _scoreboard(monkeypatch)
    monkeypatch.setenv("SDV_CONFIG", str(tmp_path / "sdv.toml"))
    rc, rows = _json(["call", "cfb", "espn_cfb_scoreboard", "--dates", "20241012", "--week", "7"], capsys)
    assert rc == 0
    assert len(rows) == 17  # the capture's 17 events (tests/fixtures/espn/README.md)


def test_call_writes_csv_and_parquet(monkeypatch, capsys, tmp_path):
    _scoreboard(monkeypatch)
    monkeypatch.setenv("SDV_CONFIG", str(tmp_path / "sdv.toml"))
    assert run(["call", "cfb", "espn_cfb_scoreboard", "--dates", "20241012", "--format", "csv"]) == 0
    lines = capsys.readouterr().out.strip().splitlines()
    assert len(lines) == 18 and lines[0].startswith("game_id,")
    out = tmp_path / "sb.parquet"
    assert run(["call", "cfb", "espn_cfb_scoreboard", "--dates", "20241012", "-f", "parquet", "-o", str(out)]) == 0
    assert pl.read_parquet(out).height == 17


def test_call_help_after_the_function_is_the_functions_help(monkeypatch, capsys):
    monkeypatch.setattr(library, "_indexed_types", lambda name: {})
    assert run(["call", "cfb", "espn_cfb_scoreboard", "--help"]) == 0
    out = capsys.readouterr().out
    assert "--dates" in out and "--season-type" in out and "--return-as-pandas" not in out


def test_call_lists_only_functions(capsys):
    rc, names = _json(["call", "cfb"], capsys)
    assert rc == 0 and "espn_cfb_scoreboard" in names
    assert "Any" not in names and "Optional" not in names


def test_call_unknown_function_suggests_and_exits_1(capsys):
    assert run(["call", "cfb", "espn_cfb_scorebord"]) == 1
    assert "espn_cfb_scoreboard" in capsys.readouterr().err


def test_call_unknown_league_exits_2(capsys):
    assert run(["call", "nosuchleague", "f"]) == 2
    assert "no league module" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("argv", "expected"),
    [
        (["call", "cfb", "fn", "--help"], ["call", "cfb", "fn", CALL_HELP]),
        (["--json", "call", "cfb", "fn", "-h"], ["--json", "call", "cfb", "fn", CALL_HELP]),
        (["call", "cfb", "--help"], ["call", "cfb", "--help"]),  # no function: call's own help
        (["search", "x", "--help"], ["search", "x", "--help"]),
    ],
)
def test_route_call_help(argv, expected):
    assert _route_call_help(argv) == expected


# ---------------------------------------------------------------------------
# load
# ---------------------------------------------------------------------------

_SLICES = {s: FIXTURES_ROOT / "bb_player_war" / f"mbb_ratings_slice_{s}.parquet" for s in (2014, 2025)}


def _fake_loader(seasons, return_as_pandas=False):
    """Serves the committed release slices, one file per season (their columns differ)."""
    assert len(seasons) == 1, "sdv load asks for one season at a time"
    return pl.read_parquet(_SLICES[seasons[0]])


def test_load_concatenates_seasons_with_different_columns(monkeypatch, capsys, tmp_path):
    import sportsdataverse

    monkeypatch.setattr(sportsdataverse, "load_mbb_ratings", _fake_loader, raising=True)
    monkeypatch.setenv("SDV_CONFIG", str(tmp_path / "sdv.toml"))
    out = tmp_path / "r.parquet"
    rc = run(["load", "load_mbb_ratings", "--seasons", "2014", "2025", "-f", "parquet", "-o", str(out)])
    assert rc == 0
    df = pl.read_parquet(out)
    expected = pl.concat([pl.read_parquet(p) for p in _SLICES.values()], how="diagonal_relaxed")
    assert df.height == expected.height and set(df.columns) == set(expected.columns)
    assert sorted(df["season"].to_list()) == [2014, 2025]


def test_load_rejects_non_loaders_and_bad_options(capsys):
    assert run(["load", "espn_cfb_scoreboard"]) == 2
    assert run(["load", "load_mbb_ratings", "--seasons", "2025", "--option", "nokey"]) == 2
    err = capsys.readouterr().err
    assert "is not a loader name" in err and "takes key=value" in err


def test_load_miss_suggests(capsys):
    assert run(["load", "load_mbb_ratingz", "--seasons", "2025"]) == 1
    assert "load_mbb_ratings" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# emit, config, doctor
# ---------------------------------------------------------------------------


def test_csv_writes_nested_columns_as_json(capsys):
    from rich.console import Console

    from sdv_cli.emit import emit

    df = pl.DataFrame({"id": [1], "tags": [["a", "b"]], "meta": [{"k": 1}]})
    emit(df, "csv", None, Console())
    assert capsys.readouterr().out.splitlines()[1] == '1,"[""a"", ""b""]","{""k"": 1}"'


def _two_frames(monkeypatch, tmp_path, **extra):
    """Make ``sdv call cfb espn_cfb_scoreboard`` return a dict of a polars and a pandas frame."""
    import sportsdataverse.cfb as cfb

    result = {
        "players": pl.DataFrame({"id": [1, 2], "pct": [0.5, float("nan")]}),
        "teams": pl.DataFrame({"team": ["LSU"]}).to_pandas(),
        **extra,
    }

    def espn_cfb_scoreboard():
        """Two frames."""
        return result

    espn_cfb_scoreboard.__module__ = cfb.espn_cfb_scoreboard.__module__  # `call` lists only the package's own
    monkeypatch.setattr(cfb, "espn_cfb_scoreboard", espn_cfb_scoreboard)
    monkeypatch.setattr(library, "_indexed_types", lambda name: {})
    monkeypatch.setenv("SDV_CONFIG", str(tmp_path / "sdv.toml"))
    return ["call", "cfb", "espn_cfb_scoreboard"]


def test_call_json_writes_the_rows_of_every_frame_in_a_dict(monkeypatch, capsys, tmp_path):
    argv = _two_frames(monkeypatch, tmp_path, season=2024, deep={"shots": [pl.DataFrame({"x": [3]}).lazy()]})
    assert run([*argv, "--format", "json"]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "players": [{"id": 1, "pct": 0.5}, {"id": 2, "pct": None}],
        "teams": [{"team": "LSU"}],
        "season": 2024,
        "deep": {"shots": [[{"x": 3}]]},
    }


def test_call_table_previews_every_frame_in_a_dict(monkeypatch, capsys, tmp_path):
    argv = _two_frames(monkeypatch, tmp_path, season=2024, long=pl.DataFrame({"n": range(30)}))
    assert run(argv) == 0
    out = capsys.readouterr().out
    for text in ("players", "2 rows x 2 columns", "teams", "LSU", "season", "2024"):
        assert text in out
    assert "shape:" not in out  # polars' own repr
    assert "json" in out and "csv" not in out  # the caption names only a format that takes this result


@pytest.mark.parametrize("fmt", ["csv", "ndjson", "parquet"])
def test_call_one_table_formats_refuse_a_dict_of_frames(monkeypatch, capsys, tmp_path, fmt):
    out = tmp_path / f"o.{fmt}"
    assert run([*_two_frames(monkeypatch, tmp_path), "--format", fmt, "--output", str(out)]) == 2
    assert "use --format json" in capsys.readouterr().err and not out.exists()


def test_parquet_needs_an_output_path():
    from rich.console import Console

    from sdv_cli.emit import emit

    with pytest.raises(ValueError, match="needs --output"):
        emit(pl.DataFrame({"a": [1]}), "parquet", None, Console())


def test_config_round_trip_and_default_format(tmp_path, monkeypatch, capsys):
    cfg: Path = tmp_path / "x" / "sdv.toml"
    monkeypatch.setenv("SDV_CONFIG", str(cfg))
    assert run(["config", "set", "format", "csv"]) == 0
    assert library.load_config() == {"format": "csv"}
    assert library._output_format(None, None) == "csv"
    assert run(["config", "set", "format", "xml"]) == 2
    assert run(["config", "unset", "format"]) == 0
    assert library.load_config() == {}
    capsys.readouterr()
    assert run(["config", "path"]) == 0
    assert capsys.readouterr().out.strip() == str(cfg)


def test_doctor_reports_checks(docs_db, capsys):
    rc, checks = _json(["doctor"], capsys)
    names = {c["check"] for c in checks}
    assert {"python", "sportsdataverse", "docs index", "http cache", "config"} <= names
    assert rc == (0 if all(c["ok"] for c in checks) else 1)
    index = next(c for c in checks if c["check"] == "docs index")
    assert index["ok"] and str(docs_db) in index["detail"]


def test_help_lists_phase_2_commands(capsys):
    assert run(["--help"]) == 0
    out = capsys.readouterr().out
    for cmd in ("search", "docs", "columns", "call", "load", "doctor", "config", "--install-completion"):
        assert cmd in out


# ---------------------------------------------------------------------------
# round-1 review fixes
# ---------------------------------------------------------------------------


def test_explicit_format_beats_global_json(monkeypatch, capsys, tmp_path):
    _scoreboard(monkeypatch)
    monkeypatch.setenv("SDV_CONFIG", str(tmp_path / "sdv.toml"))
    assert run(["--json", "call", "cfb", "espn_cfb_scoreboard", "--dates", "20241012", "--format", "csv"]) == 0
    assert capsys.readouterr().out.startswith("game_id,")


@pytest.mark.parametrize(
    "extra",
    [["--format", "parquet"], ["--output", "x.csv"], ["--format", "xml"], ["--format"]],
)
def test_bad_output_flags_fail_before_the_request(monkeypatch, capsys, tmp_path, extra):
    import sportsdataverse._codegen_runtime as rt

    def no_network(*a, **k):
        raise AssertionError("the request ran before the output flags were checked")

    monkeypatch.setattr(rt, "download", no_network)
    monkeypatch.setattr(library, "_indexed_types", lambda name: {})
    monkeypatch.setenv("SDV_CONFIG", str(tmp_path / "sdv.toml"))
    assert run(["call", "cfb", "espn_cfb_scoreboard", "--dates", "20241012", *extra]) == 2
    assert capsys.readouterr().err.startswith("sdv: ")


def test_load_checks_output_flags_before_loading(monkeypatch, capsys, tmp_path):
    import sportsdataverse

    def boom(seasons, return_as_pandas=False):
        raise AssertionError("loaded before checking --format")

    monkeypatch.setattr(sportsdataverse, "load_mbb_ratings", boom)
    monkeypatch.setenv("SDV_CONFIG", str(tmp_path / "sdv.toml"))
    assert run(["load", "load_mbb_ratings", "--seasons", "2025", "-f", "parquet"]) == 2
    assert run(["load", "load_mbb_ratings", "--seasons", "2025", "-O", "seasons=[2024]"]) == 2


def test_dtype_drift_is_named():
    a = pl.read_parquet(_SLICES[2025])
    b = a.with_columns(pl.col("games").cast(pl.String))
    assert library._dtype_drift([a, b], [2024, 2025]) == [f"games: {a.schema['games']} (2024) vs String (2025)"]
    assert library._dtype_drift([a, a], [2024, 2025]) == []


def test_doctor_fails_on_a_missing_pinned_index_and_a_bad_config(tmp_path, monkeypatch, capsys):
    cfg = tmp_path / "sdv.toml"
    cfg.write_text("format = [unclosed", encoding="utf-8")
    monkeypatch.setenv("SDV_CONFIG", str(cfg))
    monkeypatch.setenv("SDV_DOCS_DB", str(tmp_path / "missing.sqlite"))
    rc, checks = _json(["doctor"], capsys)
    by = {c["check"]: c for c in checks}
    assert rc == 1
    assert not by["docs index"]["ok"] and "is not a file" in by["docs index"]["detail"]
    assert not by["config"]["ok"] and "not valid TOML" in by["config"]["detail"]


def test_a_file_that_is_not_an_index_exits_2(tmp_path, monkeypatch, capsys):
    bad = tmp_path / "bad.sqlite"
    bad.write_bytes(b"not sqlite at all" * 100)
    monkeypatch.setenv("SDV_DOCS_DB", str(bad))
    monkeypatch.setenv("SDV_CONFIG", str(tmp_path / "sdv.toml"))
    assert run(["docs", "load_nhl_pbp"]) == 2
    assert "can't be read" in capsys.readouterr().err


def test_bracketed_index_text_is_not_rich_markup():
    from rich.console import Console

    from sdv_cli import render

    fn = {
        "name": "f",
        "signature": "f(x)",
        "summary": "Rows [tag] and [/x] stay",
        "package": "p",
        "module": None,
        "league": None,
        "doc_url": None,
    }
    params = [{"name": "seasons", "type": "list[int]", "required": 1, "default_value": None, "description": "[b]"}]
    console = Console(record=True, width=120)
    console.print(render.function_doc(fn, params, [], []))
    text = console.export_text()
    assert "list[int]" in text and "[tag] and [/x]" in text and "[b]" in text


@pytest.mark.parametrize(
    ("annotation", "expected"),
    [
        (Optional[int], int),
        (list[int], List[int]),
        (Union[int, str], str),
        (int, int),
        (Optional[List[str]], List[str]),
    ],
)
def test_cli_type_reads_real_typing_annotations(annotation, expected):
    assert library.cli_type("x", annotation, None) == expected


def test_config_set_keeps_other_keys(tmp_path, monkeypatch):
    cfg = tmp_path / "sdv.toml"
    cfg.write_text('mine = "kept"\n', encoding="utf-8")
    monkeypatch.setenv("SDV_CONFIG", str(cfg))
    assert run(["config", "set", "docs_db", "C:\\x\\[y]\\é.sqlite"]) == 0
    import tomllib

    data = tomllib.loads(cfg.read_text(encoding="utf-8"))
    assert data == {"mine": "kept", "docs_db": "C:\\x\\[y]\\é.sqlite"}


@pytest.mark.parametrize("argv", [["call", "--help"], ["call"]])
def test_call_own_help(argv, capsys):
    assert run(argv) == 0
    assert "LEAGUE" in capsys.readouterr().out


def test_json_writes_nan_as_null(capsys):
    from rich.console import Console

    from sdv_cli.emit import emit

    emit(pl.DataFrame({"x": [1.0, float("nan")]}), "json", None, Console())
    assert json.loads(capsys.readouterr().out) == [{"x": 1.0}, {"x": None}]


# ---------------------------------------------------------------------------
# round-2 (adversarial) review fixes
# ---------------------------------------------------------------------------


def test_untyped_required_parameter_is_refused_not_a_string():
    def calculate_thing(df, n: int = 1):
        """Doc."""

    with pytest.raises(ValueError, match="can't be given from the shell"):
        library.cli_wrapper(calculate_thing)
    # an index type makes it callable
    assert inspect.signature(library.cli_wrapper(calculate_thing, {"df": "str"})).parameters["df"].annotation is str


@pytest.mark.parametrize(
    ("annotation", "expected"),
    [
        ("'int | str | list'", None),  # not seasons: no shell type
        ("'str | int | None'", str),
        ("datetime.date", datetime.date),
        ("Literal['regular', 'post']", Literal["regular", "post"]),
        ("Optional[Literal['A', 'b']]", Literal["A", "b"]),
        ("_Choice", str),
    ],
)
def test_cli_type_quotes_dates_and_literals(annotation, expected):
    assert library.cli_type("x", annotation, None) == expected


def test_seasons_with_a_loose_annotation_is_a_list_of_ints():
    assert library.cli_type("seasons", "'int | str | list'", None) == List[int]


def test_type_and_os_errors_are_sdv_errors(monkeypatch, capsys, tmp_path):
    import sportsdataverse

    monkeypatch.setattr(sportsdataverse, "load_mbb_ratings", _fake_loader)
    monkeypatch.setenv("SDV_CONFIG", str(tmp_path / "sdv.toml"))
    assert run(["load", "load_mbb_ratings", "--seasons", "2025", "-O", "bogus=1"]) == 2
    assert "bogus" in capsys.readouterr().err
    folder = tmp_path / "out"
    folder.mkdir()
    for target in (folder, tmp_path / "missing" / "x.csv"):
        assert run(["load", "load_mbb_ratings", "--seasons", "2025", "-f", "csv", "-o", str(target)]) == 2
        assert capsys.readouterr().err.startswith("sdv: --output")


def test_load_widens_and_names_drifted_columns_end_to_end(monkeypatch, capsys, tmp_path):
    import sportsdataverse

    def drifting(seasons, return_as_pandas=False):
        frame = pl.read_parquet(_SLICES[2025]).with_columns(pl.lit(seasons[0]).alias("season"))
        return frame if seasons[0] == 2024 else frame.with_columns(pl.col("games").cast(pl.String))

    monkeypatch.setattr(sportsdataverse, "load_mbb_ratings", drifting)
    monkeypatch.setenv("SDV_CONFIG", str(tmp_path / "sdv.toml"))
    out = tmp_path / "d.parquet"
    assert run(["load", "load_mbb_ratings", "-s", "2024", "2025", "2025", "-f", "parquet", "-o", str(out)]) == 0
    err = capsys.readouterr().err
    assert "games: Int64 (2024) vs String (2025)" in err
    df = pl.read_parquet(out)
    assert df.schema["games"] == pl.String and df.height == 2  # widened, and 2025 loaded once


def test_dtype_drift_ignores_all_null_columns():
    a = pl.DataFrame({"x": pl.Series([None], dtype=pl.Null)})
    b = pl.DataFrame({"x": [1]})
    assert library._dtype_drift([a, b], [2024, 2025]) == []


def test_redirected_stdout_writes_utf8(monkeypatch):
    import io

    from rich.console import Console

    from sdv_cli.commands import _utf8_streams
    from sdv_cli.emit import emit

    raw = io.BytesIO()
    fake = io.TextIOWrapper(raw, encoding="cp1252")
    monkeypatch.setattr(sys, "stdout", fake)
    _utf8_streams()
    emit(pl.DataFrame({"name": ["Luka Dončić"]}), "csv", None, Console(file=fake))
    fake.flush()
    assert "Luka Dončić" in raw.getvalue().decode("utf-8")


@pytest.mark.parametrize(
    "argv",
    [
        ["call", "cfb", "espn_cfb_scoreboard", "--dates", "20241012", "--json"],
        ["call", "--json", "cfb", "espn_cfb_scoreboard", "--dates", "20241012"],
    ],
)
def test_json_anywhere(monkeypatch, capsys, tmp_path, argv):
    _scoreboard(monkeypatch)
    monkeypatch.setenv("SDV_CONFIG", str(tmp_path / "sdv.toml"))
    assert run(argv) == 0
    assert len(json.loads(capsys.readouterr().out)) == 17


def test_search_limit_must_be_positive(docs_db, capsys):
    assert run(["search", "pbp", "--limit", "0"]) == 2


def test_config_refuses_parquet_and_keeps_typed_keys(tmp_path, monkeypatch):
    cfg = tmp_path / "sdv.toml"
    cfg.write_text("retries = 3\nverbose = true\n", encoding="utf-8")
    monkeypatch.setenv("SDV_CONFIG", str(cfg))
    assert run(["config", "set", "format", "parquet"]) == 2
    assert run(["config", "set", "format", "csv"]) == 0
    import tomllib

    assert tomllib.loads(cfg.read_text(encoding="utf-8")) == {"retries": 3, "verbose": True, "format": "csv"}
