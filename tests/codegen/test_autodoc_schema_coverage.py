"""Every DataFrame-returning autodoc function has a captured returns table, or keeps its prose."""

from __future__ import annotations

import signal
import sys
import threading
import time

import polars as pl
import pytest
import yaml

from tools.codegen import call_timeout, generate

SCHEMAS = generate._AUTODOC_SCHEMA_DIR


def test_every_dataframe_autodoc_function_has_a_schema():
    missing = [
        f"{scope}.{fn}"
        for scope, fn in generate._autodoc_dataframe_names()
        if not generate._autodoc_return_columns(scope, fn)
        and not generate._autodoc_return_frames(scope, fn)
        and not generate._autodoc_unverified(scope, fn)
    ]
    assert not missing, f"{len(missing)} autodoc DataFrame functions with no returns table: {missing[:25]}"


# Captured before autodoc_example_args.yaml covered them (2026-10-07): their tables exist but a
# refresh cannot re-call them. A cap, not an allowlist -- lower it as entries are added.
_CAPTURED_WITHOUT_ARGS_CAP = 65


def test_every_dataframe_autodoc_function_has_example_args_or_takes_none():
    """A function the capture must call with arguments needs an entry, so a refresh can update its table.

    Exempt: an ``unverified:`` schema (no working input exists, its reason says why) and a
    ``hand_authored`` one (the capture never rewrites it)."""
    import inspect

    args = generate._autodoc_example_args()
    bad, captured_without_args = [], []
    for scope, fn in generate._autodoc_dataframe_names():
        obj = generate._scope_callable("global" if scope == "global" else scope, fn)
        if obj is None or hasattr(obj, "__sdv_schema__"):  # a minted wrapper reads its base's schema
            continue
        required = [
            p.name
            for p in inspect.signature(obj).parameters.values()
            if p.default is inspect.Parameter.empty and p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)
        ]
        if not required or fn in (args.get(scope) or {}):
            continue
        path = SCHEMAS / scope / f"{fn}.yaml"
        doc = (yaml.safe_load(path.read_text(encoding="utf-8")) or {}) if path.exists() else {}
        if "unverified" in doc or doc.get("hand_authored"):
            continue
        (captured_without_args if doc.get("columns") else bad).append(f"{scope}.{fn} needs {required}")
    assert not bad, "autodoc_example_args.yaml is missing entries:\n" + "\n".join(bad)
    assert len(captured_without_args) <= _CAPTURED_WITHOUT_ARGS_CAP, (
        "a newly captured function has no example args:\n" + "\n".join(captured_without_args)
    )


@pytest.mark.parametrize("path", sorted(SCHEMAS.rglob("*.yaml")), ids=lambda p: f"{p.parent.name}/{p.stem}")
def test_a_captured_schema_has_columns_and_no_blank_names(path):
    doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if "unverified" in doc:
        pytest.skip("unverified schemas are checked by test_unverified_schemas.py")
    if doc.get("kind") == "frames":  # a dict of frames: one table per key (B-M32)
        assert doc.get("frames") and "columns" not in doc
        assert all(str(f.get("section", "")).strip() and f.get("columns") for f in doc["frames"])
        columns = [c for f in doc["frames"] for c in f["columns"]]
    else:
        assert doc.get("kind") == "dataframe"
        columns = doc.get("columns")
    assert columns, f"{path.name} publishes no columns -- it should not exist"
    assert all(str(c.get("name", "")).strip() for c in columns)


def test_failed_capture_leaves_prose_and_writes_no_table(tmp_path, monkeypatch):
    """A live call that raises, returns a non-frame, or returns a 0-column frame writes NOTHING."""
    monkeypatch.setattr(generate, "_AUTODOC_SCHEMA_DIR", tmp_path)
    generate._autodoc_return_columns.cache_clear()
    monkeypatch.setattr(generate, "_autodoc_names_by_scope", lambda: {"nfl": ["boom", "notaframe"]})

    class _Mod:
        @staticmethod
        def boom(**kw) -> pl.DataFrame:
            raise RuntimeError("403 Forbidden")

        @staticmethod
        def notaframe(**kw) -> pl.DataFrame:
            return {"a": 1}

    monkeypatch.setitem(__import__("sys").modules, "sportsdataverse.nfl", _Mod)
    generate.refresh_autodoc_schemas()
    assert not list(tmp_path.rglob("*.yaml")), "a failed capture must not write a schema file"
    assert generate._autodoc_return_columns("nfl", "boom") == ()
    assert generate._autodoc_return_columns("nfl", "notaframe") == ()


def test_a_recapture_keeps_an_authored_description():
    """Some committed autodoc schemas carry authored descriptions (the MLB hitting spine, #209);
    merging a fresh capture must keep them, and a new column arrives blank."""
    committed = [{"name": "batter", "type": "integer", "description": "MLBAM batter id."}]
    cols, new, *_ = generate._merge_autodoc_columns(committed, pl.DataFrame({"batter": [1], "xba": [0.3]}))
    assert cols[0]["description"] == "MLBAM batter id." and new == 1
    assert not str(cols[1].get("description", "")).strip()


def test_a_recapture_keeps_a_pinned_integer_width():
    """A committed ``Int32`` (``ncaa_espn_team_crosswalk.espn_team_id``) must not fold back to ``integer``,
    which renders as ``Int64``; a real family change (integer -> character) still wins."""
    committed = [{"name": "espn_team_id", "type": "Int32"}, {"name": "x", "type": "Int32"}]
    fresh = pl.DataFrame({"espn_team_id": [2000], "x": ["a"]}, schema={"espn_team_id": pl.Int32, "x": pl.Utf8})
    cols, *_ = generate._merge_autodoc_columns(committed, fresh)
    assert [c["type"] for c in cols] == ["Int32", "character"]
    assert generate._doc_dtype(cols[0]["type"]) == "Int32"


@pytest.mark.parametrize("committed", ["double", "logical", "Float64", "Boolean", "integer"])
def test_a_recapture_as_text_replaces_a_committed_non_text_type(committed):
    """A non-null String capture is a real change: it must replace a committed double / logical / integer
    (R or polars spelling), not keep it because a mapper folds both sides to ``character``."""
    cols, *_ = generate._merge_autodoc_columns(
        [{"name": "x", "type": committed}], pl.DataFrame({"x": ["a"]}, schema={"x": pl.Utf8})
    )
    assert cols[0]["type"] == "character"


def test_a_call_reference_is_resolved_once_and_can_pick_a_key(monkeypatch):
    calls = []

    def load(season):
        calls.append(season)
        return {"plays": f"plays-{season}", "drives": "d"}

    monkeypatch.setattr(generate, "_scope_callable", lambda scope, fn: load)
    ref = {"$call": "cfb.load_x", "args": {"season": 2024}, "key": "plays"}
    memo: dict = {}
    assert generate._resolve_autodoc_arg(ref, memo) == "plays-2024"
    assert generate._resolve_autodoc_arg(dict(ref), memo) == "plays-2024"
    assert calls == [2024]  # memoized: one load feeds every transformer that names it
    assert generate._resolve_autodoc_arg(7, memo) == 7
    assert generate._resolve_autodoc_arg([[1, ref]], memo) == [[1, "plays-2024"]]  # (key, payload) pairs
    assert calls == [2024]


def test_a_stalled_call_times_out():
    # SIGALRM on POSIX, the thread fallback on Windows: either way the capture moves on
    release = threading.Event()
    with pytest.raises(call_timeout.CallTimeout, match="SDV_AUTODOC_CALL_TIMEOUT"):
        call_timeout.call_with_timeout(lambda: release.wait(5), 0.2)
    release.set()  # the thread fallback abandons the call; let it end now
    assert call_timeout.call_with_timeout(lambda: 3, 0.2) == 3


@pytest.mark.skipif(
    not hasattr(signal, "SIGALRM"), reason="the alarm path: on the thread fallback one attempt holds either way"
)
def test_the_timeout_escapes_a_retry_loop_that_catches_exception():
    """dl_utils.download retries on any Exception: a plain TimeoutError would be swallowed and
    the stalled call retried with no alarm left."""
    attempts = []

    def retrying():
        for _ in range(50):
            try:
                attempts.append(1)
                time.sleep(5)
            except Exception:  # noqa: BLE001 -- the shape of the HTTP layer's retry loop
                continue

    with pytest.raises(call_timeout.CallTimeout):
        call_timeout.call_with_timeout(retrying, 0.2)
    assert len(attempts) == 1


def test_the_thread_fallback_times_out_and_hands_back_value_or_error():
    """Where SIGALRM cannot interrupt (Windows, a worker thread), the wait ends instead: one
    hung call (nhl_special_teams_value did) no longer stalls the whole capture."""
    release = threading.Event()
    with pytest.raises(call_timeout.CallTimeout, match="SDV_AUTODOC_CALL_TIMEOUT"):
        call_timeout.call_in_thread(lambda: release.wait(5), 0.2)
    release.set()
    assert call_timeout.call_in_thread(lambda: 3, 0.2) == 3
    with pytest.raises(ZeroDivisionError):
        call_timeout.call_in_thread(lambda: 1 / 0, 0.2)


def test_an_unannotated_function_without_args_or_schema_is_never_called(tmp_path, monkeypatch):
    """The capture calls blind only what returns a DataFrame; anything else could write or clear state."""
    monkeypatch.setattr(generate, "_AUTODOC_SCHEMA_DIR", tmp_path)
    monkeypatch.setattr(generate, "_autodoc_names_by_scope", lambda: {"nfl": ["side_effect"]})
    called = []

    class _Mod:
        @staticmethod
        def side_effect(**kw):
            called.append(1)

    monkeypatch.setitem(__import__("sys").modules, "sportsdataverse.nfl", _Mod)
    generate.refresh_autodoc_schemas()
    assert not called


def test_an_unverified_autodoc_schema_states_its_reason_instead_of_a_table(tmp_path, monkeypatch):
    monkeypatch.setattr(generate, "_AUTODOC_SCHEMA_DIR", tmp_path)
    (tmp_path / "wnba").mkdir()
    reason = "no capture: stats.wnba.com answers HTTP 403 to this datacenter IP"
    (tmp_path / "wnba" / "f.yaml").write_text(yaml.safe_dump({"schema": "f", "columns": [], "unverified": reason}))
    assert generate._autodoc_unverified("wnba", "f") == reason
    assert generate._autodoc_unverified("wnba", "absent") == ""


@pytest.mark.parametrize(
    ("annotation", "frame"),
    [
        ("pl.DataFrame", True),
        ("Union[pl.DataFrame, pd.DataFrame]", True),
        ("pl.DataFrame | dict[str, Any]", True),
        ("'pl.DataFrame | pd.DataFrame'", True),
        ("dict[str, pl.DataFrame]", False),
        ("dict[str, pl.DataFrame] | dict[str, pd.DataFrame] | dict[str, Any]", False),
        ("'dict[str, Union[pl.DataFrame, pd.DataFrame]]'", False),
        ("list[pl.DataFrame]", False),
        ("int", False),
        (None, False),
    ],
)
def test_only_a_top_level_frame_counts_as_a_dataframe_return(annotation, frame):
    assert generate._returns_a_frame(annotation) is frame


def test_a_committed_schema_survives_a_failed_recapture_and_a_gone_function_is_pruned(tmp_path, monkeypatch):
    """A rate limit or an off-season endpoint fails the call while the function stays documented:
    its committed table must survive. Only a schema whose function left the autodoc set is pruned."""
    monkeypatch.setattr(generate, "_AUTODOC_SCHEMA_DIR", tmp_path)
    (tmp_path / "nfl").mkdir()
    committed = {
        "schema": "flaky",
        "kind": "dataframe",
        "columns": [{"name": "a", "type": "integer", "description": ""}],
    }
    (tmp_path / "nfl" / "flaky.yaml").write_text(yaml.safe_dump(committed))
    (tmp_path / "nfl" / "gone.yaml").write_text(yaml.safe_dump({**committed, "schema": "gone"}))
    monkeypatch.setattr(generate, "_autodoc_names_by_scope", lambda: {"nfl": ["flaky"]})

    class _Mod:
        @staticmethod
        def flaky(**kw) -> pl.DataFrame:
            raise RuntimeError("HTTP 429")

    monkeypatch.setitem(sys.modules, "sportsdataverse.nfl", _Mod)
    generate.refresh_autodoc_schemas()
    assert yaml.safe_load((tmp_path / "nfl" / "flaky.yaml").read_text()) == committed
    assert not (tmp_path / "nfl" / "gone.yaml").exists()


def test_a_call_reference_can_name_a_module_path():
    """The YAML reaches non-exported inputs as ``<league>.<module>.<fn>`` (nba.nba_team_ratings._normalize_schedule)."""
    import importlib

    mod = importlib.import_module("sportsdataverse.nba.nba_team_ratings")
    assert generate._scope_callable("nba.nba_team_ratings", "_normalize_schedule") is mod._normalize_schedule


def test_a_passthrough_transformer_inherits_its_inputs_descriptions_per_league(monkeypatch):
    monkeypatch.setattr(
        generate,
        "_manual_col_descs",
        lambda: {"load_cfb_pbp": {"a": "A.", "prob_2pt": "CFB model."}, "build_nfl_season": {"b": "B."}},
    )
    monkeypatch.setattr(
        generate,
        "_DESC_INHERITS",
        {
            "cfb/get_fg_wp": ("load_cfb_pbp", frozenset()),
            "nfl/build_nfl_season": ("load_cfb_pbp", frozenset({"prob_2pt"})),
            "nfl/calculate_epa": ("build_nfl_season", frozenset()),
        },
    )
    assert generate._manual_col_desc("get_fg_wp", "a", "cfb") == "A."
    assert generate._manual_col_desc("get_fg_wp", "a", "nfl") == ""  # nfl's get_fg_wp is a different function
    assert generate._manual_col_desc("build_nfl_season", "a", "nfl") == "A."
    assert generate._manual_col_desc("build_nfl_season", "prob_2pt", "nfl") == ""  # excluded: college-only wording
    # the chain: calculate_epa -> build_nfl_season -> load_cfb_pbp, each hop's exclusions applied
    assert generate._manual_col_desc("calculate_epa", "b", "nfl") == "B."
    assert generate._manual_col_desc("calculate_epa", "a", "nfl") == "A."
    assert generate._manual_col_desc("calculate_epa", "prob_2pt", "nfl") == ""


@pytest.mark.parametrize("schema", ["aggregate_stints", "stack_seasons"])
def test_a_list_column_is_documented_as_list_not_its_inner_type(schema: str) -> None:
    """A ``List(Utf8)`` column is documented as ``list``, not its inner ``character``."""
    from sportsdataverse.mbb.mbb_ncaa_rapm_league import STINT_SCHEMA

    cols = {c["name"]: c["type"] for c in yaml.safe_load((SCHEMAS / "mbb" / f"{schema}.yaml").read_text())["columns"]}
    list_cols = [k for k, v in STINT_SCHEMA.items() if isinstance(v, pl.List)]
    assert list_cols
    assert {k: cols[k] for k in list_cols} == dict.fromkeys(list_cols, "list")


def test_pwhl_game_log_refresh_preserves_both_observed_percentage_types():
    from sportsdataverse.hockeytech._parsers import parse_player_game_log
    from tests.conftest import load_fixture

    path = SCHEMAS / "pwhl" / "pwhl_player_game_log.yaml"
    columns = yaml.safe_load(path.read_text(encoding="utf-8"))["columns"]
    for stem in ("pwhl_player_gamebygame_27_5", "pwhl_player_gamebygame_12_dec2026"):
        frame = parse_player_game_log(load_fixture("hockeytech", stem), False)
        refreshed, *_ = generate._merge_autodoc_columns(columns, frame)
        field = next(column for column in refreshed if column["name"] == "shooting_percentage")
        assert generate._doc_dtype(field["type"]) == "Int64 / String"
