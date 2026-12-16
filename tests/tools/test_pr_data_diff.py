"""``tools/pr_data_diff.py``: the PR data diff's profile and column-level diff.

The diff logic runs on small synthetic frames (it is tooling; the parsers are not under test here).
One test profiles a real capture through the real parser end to end, and one proves ``--src``
really imports ``sportsdataverse`` from the given checkout, not from the editable install.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, Optional

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from tools import pr_data_diff as dd

ROOT = Path(__file__).resolve().parents[2]
TOOL = ROOT / "tools" / "pr_data_diff.py"


def _profile(out: Path, cases: Dict[str, Any], sha: str = "0" * 40) -> Path:
    """Write a profile of ``{case id: frame | {section: frame} | exception}`` the way ``profile`` does."""
    results = {}
    for cid, v in cases.items():
        frames = {"": v} if isinstance(v, pl.DataFrame) else ({} if isinstance(v, Exception) else v)
        results[cid] = {
            "case": {"id": cid},
            "frames": frames,
            "error": dd._error(v) if isinstance(v, Exception) else None,
        }
    dd.write_profile(out, results, {"git_sha": sha})
    return out


def _rows(report: dd.Report, key: str) -> Dict[str, str]:
    (fd,) = [f for f in report.changed if f.key == key]
    return dict(fd.rows)


def test_diff_reports_every_change_kind(tmp_path):
    base = pl.DataFrame(
        {
            "game_id": [3, 1, 2, 4],
            "same": [30, 10, 20, 40],
            "text": ["c", "a", "b", "d"],
            "rate": [3.0, 1.0, 2.0, 4.0],
            "team_id": [7, 7, 8, 8],
            "gone": [1, 1, 1, 1],
        }
    )
    head = pl.DataFrame(  # the same rows in another order: only the stable sort on game_id lines them up
        {
            "game_id": [1, 2, 3, 4],
            "same": [10, 20, 30, 40],
            "text": ["a", "B", "c", "d"],
            "rate": [1.0, None, 3.0, None],
            "team_id": ["7", "8", "7", "8"],
            "new": [True, False, True, False],
        }
    )
    rows_b, rows_h = pl.DataFrame({"x": [1, 2]}), pl.DataFrame({"x": [1, 2, 3]})
    b = _profile(tmp_path / "b", {"p @ f.json": base, "q @ g.json": rows_b})
    h = _profile(tmp_path / "h", {"p @ f.json": head, "q @ g.json": rows_h})
    rep = dd.diff_profiles(b, h)
    assert [f.key for f in rep.changed] == ["p @ f.json", "q @ g.json"]
    assert _rows(rep, "p @ f.json") == {
        "(+1 columns)": "`new` Boolean",
        "(-1 columns)": "`gone` Int64",
        "`text`": "25.0% of rows changed",
        "`rate`": "nulls 0.0% → 50.0%; 50.0% of rows changed",
        "`team_id`": "dtype Int64 → String",
        "(ids at head)": "`game_id` Int64 · `team_id` String",
    }
    assert _rows(rep, "q @ g.json") == {"(rows)": "2 → 3"}  # no value compare across row counts


def test_a_null_rate_move_within_one_point_is_not_shown(tmp_path):
    vals = list(range(200))
    b = _profile(tmp_path / "b", {"p @ f.json": pl.DataFrame({"v": vals})})
    h = _profile(tmp_path / "h", {"p @ f.json": pl.DataFrame({"v": [None] + vals[1:]})})
    assert _rows(dd.diff_profiles(b, h), "p @ f.json") == {"`v`": "0.5% of rows changed"}


def test_frames_and_sections_on_one_side_are_findings(tmp_path):
    one = pl.DataFrame({"a": [1]})
    b = _profile(tmp_path / "b", {"p @ f.json": {"box": one, "old": one}, "gone @ x.json": one})
    h = _profile(tmp_path / "h", {"p @ f.json": {"box": one, "new": one}, "added @ y.json": one})
    got = {f.key: f.rows for f in dd.diff_profiles(b, h).changed}
    assert got == {
        "added @ y.json": [("(case)", "profiled on head only")],
        "gone @ x.json": [("(case)", "profiled on base only")],
        "p @ f.json [new]": [("(frame)", "added at head")],
        "p @ f.json [old]": [("(frame)", "removed at head")],
    }


def test_a_parser_that_raises_is_a_finding_not_a_crash(tmp_path):
    ok = pl.DataFrame({"a": [1]})
    b = _profile(
        tmp_path / "b",
        {
            "fixed @ a.json": ValueError("bad\npayload"),
            "broke @ b.json": ok,
            "same @ c.json": KeyError("x"),
            "moved @ d.json": KeyError("x"),
        },
    )
    h = _profile(
        tmp_path / "h",
        {
            "fixed @ a.json": ok,
            "broke @ b.json": TypeError("nope"),
            "same @ c.json": KeyError("x"),
            "moved @ d.json": KeyError("y"),
        },
    )
    rep = dd.diff_profiles(b, h)
    assert {f.key: f.rows for f in rep.changed} == {
        "broke @ b.json": [("(error)", "head raises TypeError: nope")],
        "fixed @ a.json": [("(error)", "parses on head; base raised ValueError: bad")],
        "moved @ d.json": [("(error)", "base raised KeyError: 'x'; head raises KeyError: 'y'")],
    }
    assert rep.both_raise == [("same @ c.json", "KeyError: 'x'")]


def test_run_cases_records_a_raising_parser(tmp_path):
    (tmp_path / "f.json").write_text("{}", encoding="utf-8")
    case = {"id": "x @ f.json", "module": "json", "attr": "loads", "fixture": "f.json"}  # loads({}) raises TypeError
    res = dd.run_cases([case], tmp_path)
    assert res["x @ f.json"]["error"].startswith("TypeError: ")
    assert res["x @ f.json"]["frames"] == {}


def test_no_change_says_only_that(tmp_path):
    frames = {"p @ f.json": pl.DataFrame({"game_id": [1], "v": [float("nan")]}), "q @ g.json": pl.DataFrame()}
    b, h = _profile(tmp_path / "b", frames), _profile(tmp_path / "h", frames)
    md = dd.render(dd.diff_profiles(b, h))
    assert md == "<!-- sdv-data-diff -->\n### Parser data diff\n\nNo parser output changed on 2 frames.\n"


def test_id_dtype_conflicts_flag_the_new_ones(tmp_path):
    def prof(name: str, team_dtype: pl.DataType) -> Path:
        return _profile(
            tmp_path / name,
            {
                "a @ 1.json": pl.DataFrame({"team_id": [1], "player_id": ["9"], "season_id": [2025]}),
                "b @ 2.json": pl.DataFrame({"team_id": pl.Series([1]).cast(team_dtype), "player_id": [9]}),
                "c @ 3.json": pl.DataFrame({"season_id": [None]}),  # an all-null Null column carries no dtype
            },
        )

    rep = dd.diff_profiles(prof("b", pl.Int64), prof("h", pl.String))
    assert rep.id_conflicts == {"player_id": {"String": 1, "Int64": 1}, "team_id": {"Int64": 1, "String": 1}}
    assert rep.new_id_conflicts == ["team_id"]  # player_id was already split at base
    md = dd.render(rep)
    assert "2 id or key column names carry more than one dtype across frames (1 new in this PR)" in md
    assert "- `team_id` (Int64 ×1, String ×1) **new**" in md


@pytest.mark.parametrize(
    ("name", "is_id"),
    [
        ("id", True),
        ("game_id", True),
        ("sort_key", True),
        ("gameId", True),
        ("idea", False),
        ("paid", False),
        ("Id", False),
    ],
)
def test_id_column_names(name, is_id):
    assert bool(dd.ID_RE.search(name)) is is_id


def test_render_caps_the_table_and_points_at_the_artifact(tmp_path):
    b = _profile(tmp_path / "b", {f"p{i:03d} @ f.json": pl.DataFrame({"v": [1]}) for i in range(100)})
    h = _profile(tmp_path / "h", {f"p{i:03d} @ f.json": pl.DataFrame({"v": [2]}) for i in range(100)})
    rep = dd.diff_profiles(b, h)
    capped, full = dd.render(rep, cap=60), dd.render(rep, cap=None)
    assert capped.count("| `p") == 60 and full.count("| `p") == 100
    assert "…and 40 more rows (40 more frames): the full table is in the `data-diff` artifact." in capped
    assert "more rows" not in full


def test_render_lists_the_changed_fixtures_under_a_diff_only(tmp_path):
    b = _profile(tmp_path / "b", {"p @ f.json": pl.DataFrame({"v": [1]})})
    h = _profile(tmp_path / "h", {"p @ f.json": pl.DataFrame({"v": [2]})})
    md = dd.render(dd.diff_profiles(b, h), changed_fixtures=["tests/fixtures/x/a.json"])
    assert md.endswith(
        "Fixtures changed in this PR (1; head's copies are profiled on both sides): `tests/fixtures/x/a.json`\n"
    )
    same = dd.render(dd.diff_profiles(b, b), changed_fixtures=["tests/fixtures/x/a.json"])
    assert same.endswith("\n\nNo parser output changed on 1 frames.\n")  # one line, nothing else


def test_profile_runs_a_real_capture_through_the_real_parser(tmp_path):
    """End to end: the real enumeration names the capture, ``profile`` runs the real parser on it."""
    from sportsdataverse._common_espn_parsers import parse_teams

    from tools.codegen import native_captures

    want_id = "espn.parse_teams @ tests/fixtures/espn/teams_nba.json"
    full = dd.build_plan(ROOT)
    natives = {c.cap.relative_to(ROOT).as_posix() for c in native_captures.cases()}
    assert {c["fixture"] for c in full} >= natives and len(natives) > 500
    assert len([c for c in full if c.get("registry") == "ENDPOINT_PARSERS"]) > 100
    assert any("/site-v2/" in c["fixture"] for c in full)
    plan = [c for c in full if c["id"] == want_id]
    assert len(plan) == 1, "the ESPN teams capture is not in the enumeration"
    (tmp_path / "plan.json").write_text(json.dumps(plan), encoding="utf-8")
    r = _run("profile", "--src", str(ROOT), "--plan", str(tmp_path / "plan.json"), "--out", str(tmp_path / "p"))
    assert r.returncode == 0, r.stderr
    m = json.loads((tmp_path / "p" / "manifest.json").read_text(encoding="utf-8"))
    assert m["cases"][want_id] == {"error": None, "frames": [want_id]}
    got = pl.read_parquet(tmp_path / "p" / m["frames"][want_id]["file"])
    payload = json.loads((ROOT / "tests/fixtures/espn/teams_nba.json").read_text(encoding="utf-8"))
    expected = parse_teams(payload)
    assert expected.height == 30
    assert_frame_equal(got, expected)
    rep = dd.diff_profiles(tmp_path / "p", tmp_path / "p")
    assert dd.render(rep).endswith("No parser output changed on 1 frames.\n")


def _run(*args: str, cwd: Optional[Path] = None) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, str(TOOL), *args], capture_output=True, text=True, cwd=cwd or ROOT)


def test_src_imports_sportsdataverse_from_the_given_checkout(tmp_path):
    """A fake checkout's ``sportsdataverse`` wins over the editable install this interpreter has."""
    pkg = tmp_path / "checkout" / "sportsdataverse"
    pkg.mkdir(parents=True)
    (pkg / "__init__.py").write_text("", encoding="utf-8")
    (pkg / "fake_parsers.py").write_text(
        "import polars as pl\n\ndef parse(payload):\n    return pl.DataFrame({'marker': [payload['x']]})\n",
        encoding="utf-8",
    )
    (tmp_path / "fx").mkdir()
    (tmp_path / "fx" / "p.json").write_text('{"x": 7}', encoding="utf-8")
    case = {"id": "fake @ p.json", "module": "sportsdataverse.fake_parsers", "attr": "parse", "fixture": "p.json"}
    (tmp_path / "plan.json").write_text(json.dumps([case]), encoding="utf-8")
    out = tmp_path / "out"
    r = _run(
        "profile",
        "--src",
        str(pkg.parent),
        "--fixtures",
        str(tmp_path / "fx"),
        "--plan",
        str(tmp_path / "plan.json"),
        "--out",
        str(out),
    )
    assert r.returncode == 0, r.stderr
    m = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    assert Path(m["sportsdataverse_file"]).is_relative_to(pkg.resolve())
    assert m["cases"]["fake @ p.json"]["error"] is None
    assert pl.read_parquet(out / m["frames"]["fake @ p.json"]["file"])["marker"].to_list() == [7]


def test_src_without_sportsdataverse_exits_nonzero(tmp_path):
    (tmp_path / "plan.json").write_text("[]", encoding="utf-8")
    r = _run("profile", "--src", str(tmp_path), "--plan", str(tmp_path / "plan.json"), "--out", str(tmp_path / "out"))
    assert r.returncode != 0
    assert "was not imported; sportsdataverse resolved to" in r.stderr
    assert not (tmp_path / "out").exists()


def test_diff_cli_exits_zero_on_a_diff_and_names_the_given_shas(tmp_path):
    b = _profile(tmp_path / "b", {"p @ f.json": pl.DataFrame({"v": [1]})})
    h = _profile(tmp_path / "h", {"p @ f.json": pl.DataFrame({"v": [2]})})
    md, full = tmp_path / "out" / "c.md", tmp_path / "out" / "full.md"
    argv = ["diff", "--base", str(b), "--head", str(h), "--md", str(md), "--full", str(full)]
    assert dd.main([*argv, "--base-sha", "a" * 40, "--head-sha", "b" * 40]) == 0
    assert "base `aaaaaaa` → head `bbbbbbb`: **1 of 1 frames changed**" in md.read_text(encoding="utf-8")
    assert "| `p @ f.json` | `v` | 100.0% of rows changed |" in full.read_text(encoding="utf-8")


def test_nested_values_compare_by_value_with_nan_equal(tmp_path):
    base = pl.DataFrame({"s": [{"a": 1}, {"a": 2}], "l": [[1.0, float("nan")], [2.0]]})
    head = pl.DataFrame({"s": [{"b": 1}, {"b": 2}], "l": [[1.0, float("nan")], [3.0]]})  # a field rename, one list
    b, h = _profile(tmp_path / "b", {"p @ f.json": base}), _profile(tmp_path / "h", {"p @ f.json": head})
    rows = _rows(dd.diff_profiles(b, h), "p @ f.json")
    assert rows["`s`"] == "dtype Struct({'a': Int64}) → Struct({'b': Int64}); 100.0% of rows changed"
    assert rows["`l`"] == "50.0% of rows changed"


def test_rows_reordered_within_a_repeated_id_are_unchanged(tmp_path):
    base = pl.DataFrame({"team_id": [1, 1, 2, 2], "player": ["a", "b", "c", "d"], "pts": [1, 2, 3, 4]})
    head = pl.DataFrame({"team_id": [2, 1, 2, 1], "player": ["d", "b", "c", "a"], "pts": [4, 2, 3, 1]})
    b, h = _profile(tmp_path / "b", {"p @ f.json": base}), _profile(tmp_path / "h", {"p @ f.json": head})
    assert dd.diff_profiles(b, h).changed == []


def test_an_unwritable_column_is_stored_as_text_and_not_compared(tmp_path):
    def frame(v: list) -> pl.DataFrame:  # fresh objects per side: their reprs differ by address
        return pl.DataFrame({"v": v}).with_columns(pl.Series("o", [object(), object()], dtype=pl.Object))

    b, h = (
        _profile(tmp_path / "b", {"p @ f.json": frame([1, 2])}),
        _profile(tmp_path / "h", {"p @ f.json": frame([1, 3])}),
    )
    entry = json.loads((h / "manifest.json").read_text(encoding="utf-8"))["frames"]["p @ f.json"]
    assert entry["file"] and entry["text_columns"] == ["o"]
    assert _rows(dd.diff_profiles(b, h), "p @ f.json") == {"`v`": "50.0% of rows changed"}


def test_a_one_sided_text_fallback_leaves_the_other_nested_columns_compared(tmp_path):
    base = pl.DataFrame({"meta": [{}], "links": [[1]]})  # a struct with no fields: parquet refuses it
    head = pl.DataFrame({"meta": [{"a": 1}], "links": [[1]]})
    b, h = _profile(tmp_path / "b", {"p @ f.json": base}), _profile(tmp_path / "h", {"p @ f.json": head})
    assert json.loads((b / "manifest.json").read_text(encoding="utf-8"))["frames"]["p @ f.json"]["text_columns"] == [
        "meta"
    ]
    assert _rows(dd.diff_profiles(b, h), "p @ f.json") == {"`meta`": "dtype Struct({}) → Struct({'a': Int64})"}


def test_a_changed_column_is_no_sort_key(tmp_path):
    base = pl.DataFrame({"team_id": [1, 1], "player": ["b", "c"], "pts": [1, 2]})
    head = pl.DataFrame({"team_id": [1, 1], "player": ["d", "a"], "pts": [1, 2]})
    b, h = _profile(tmp_path / "b", {"p @ f.json": base}), _profile(tmp_path / "h", {"p @ f.json": head})
    assert _rows(dd.diff_profiles(b, h), "p @ f.json") == {
        "`player`": "100.0% of rows changed",
        "(ids at head)": "`team_id` Int64",
    }


def test_a_dtype_change_that_keeps_the_values_is_only_a_dtype_change(tmp_path):
    ts = pl.Series("ts", [1_700_000_000_000_000], dtype=pl.Datetime("us"))
    base = pl.DataFrame({"x": pl.Series([1.5], dtype=pl.Float32)}).with_columns(ts)
    head = pl.DataFrame({"x": [1.5]}).with_columns(ts.cast(pl.Datetime("ns")))
    b, h = _profile(tmp_path / "b", {"p @ f.json": base}), _profile(tmp_path / "h", {"p @ f.json": head})
    assert _rows(dd.diff_profiles(b, h), "p @ f.json") == {
        "`x`": "dtype Float32 → Float64",
        "`ts`": "dtype Datetime(time_unit='us', time_zone=None) → Datetime(time_unit='ns', time_zone=None)",
    }


def _panics(payload):
    raise pl.exceptions.PanicException("boom")


def _returns_a_list(payload):
    return [1, 2]


def _returns_pandas(payload):
    import pandas as pd

    return {"box": pd.DataFrame({"a": [payload["x"]]})}


def test_run_cases_records_a_panic_and_a_non_frame_and_converts_pandas(tmp_path):
    (tmp_path / "f.json").write_text('{"x": 4}', encoding="utf-8")
    mod = __name__
    cases = [
        {"id": f"{attr} @ f.json", "module": mod, "attr": attr, "fixture": "f.json"}
        for attr in ("_panics", "_returns_a_list", "_returns_pandas")
    ]
    res = dd.run_cases(cases, tmp_path)
    assert res["_panics @ f.json"]["error"] == "PanicException: boom"
    assert (
        res["_returns_a_list @ f.json"]["error"]
        == "TypeError: the parser returned list, not a frame or a dict of frames"
    )
    assert res["_returns_pandas @ f.json"]["error"] is None
    assert_frame_equal(res["_returns_pandas @ f.json"]["frames"]["box"], pl.DataFrame({"a": [4]}))


def test_a_long_change_cell_is_clipped_between_items():
    cell = ", ".join(f"`col_{i:03d}` Int64" for i in range(40))
    clipped = dd._clip(cell, cap=60)
    assert len(clipped) <= dd.CELL_CHARS + 3 and clipped.endswith("Int64, …")
    assert clipped.count("`") % 2 == 0
    assert dd._clip(cell, cap=None) == cell


def test_a_checkout_that_fails_to_import_is_an_error_on_every_case(tmp_path):
    pkg = tmp_path / "checkout" / "sportsdataverse"
    pkg.mkdir(parents=True)
    (pkg / "__init__.py").write_text("raise RuntimeError('broken checkout')\n", encoding="utf-8")
    cases = [
        {"id": f"c{i} @ p.json", "module": "sportsdataverse.x", "attr": "f", "fixture": "p.json"} for i in range(2)
    ]
    (tmp_path / "plan.json").write_text(json.dumps(cases), encoding="utf-8")
    r = _run("profile", "--src", str(pkg.parent), "--plan", str(tmp_path / "plan.json"), "--out", str(tmp_path / "out"))
    assert r.returncode == 0, r.stderr
    m = json.loads((tmp_path / "out" / "manifest.json").read_text(encoding="utf-8"))
    assert {c["error"] for c in m["cases"].values()} == {"RuntimeError: broken checkout"}
