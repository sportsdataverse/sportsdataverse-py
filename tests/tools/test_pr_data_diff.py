"""``tools/pr_data_diff.py``: the PR data diff's profile and column-level diff.

The diff logic runs on small synthetic frames (it is tooling; the parsers are not under test here).
One test profiles a real capture through the real parser end to end, one breaks a real parser and sees
the diff report it, and two prove ``--src`` really imports ``sportsdataverse`` from the given checkout,
not from the editable install. The render tests hold the report to one rule: what was skipped, failed or
not compared is counted and named, never folded into "no change".
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from tools import pr_data_diff as dd

ROOT = Path(__file__).resolve().parents[2]
TOOL = ROOT / "tools" / "pr_data_diff.py"


def _profile(out: Path, cases: Dict[str, Any], **meta: Any) -> Path:
    """Write a profile of ``{case id: frame | {section: frame} | exception}`` the way ``profile`` does."""
    results = {}
    for cid, v in cases.items():
        frames = {"": v} if isinstance(v, pl.DataFrame) else ({} if isinstance(v, Exception) else v)
        results[cid] = {
            "case": {"id": cid},
            "frames": frames,
            "error": dd._error(v) if isinstance(v, Exception) else None,
        }
    dd.write_profile(out, results, {"git_sha": "0" * 40, "mapped": {"p": "m:p"}, "uncovered": [], **meta})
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
        "(row order)": "the same rows in another order",
        "`text`": "25.0% of rows changed",
        "`rate`": "nulls 0.0% → 50.0%; 50.0% of rows changed",
        "`team_id`": "dtype Int64 → String",
        "(ids at head)": "`game_id` Int64 · `team_id` String",
    }
    assert _rows(rep, "q @ g.json") == {"(rows)": "2 → 3; values not compared"}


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
        "added @ y.json": [("(case)", "no such case on base")],
        "gone @ x.json": [("(case)", "removed at head: no such case there")],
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
        "broke @ b.json": [("(error)", "head raises `TypeError: nope`")],
        "fixed @ a.json": [("(error)", "parses on head; base raised `ValueError: bad`")],
        "moved @ d.json": [("(error)", "base raised `KeyError: 'x'`; head raises `KeyError: 'y'`")],
    }
    assert rep.both_raise == [("moved @ d.json", "`KeyError: 'y'`"), ("same @ c.json", "`KeyError: 'x'`")]


def test_run_cases_records_a_raising_parser(tmp_path):
    (tmp_path / "f.json").write_text("{}", encoding="utf-8")
    case = {"id": "x @ f.json", "module": "json", "attr": "loads", "fixture": "f.json"}  # loads({}) raises TypeError
    res = dd.run_cases([case], tmp_path, Path(json.__file__).parent)
    assert res["x @ f.json"]["error"].startswith("TypeError: ")
    assert res["x @ f.json"]["frames"] == {}


def test_no_change_names_the_commits_and_always_lists_what_was_not_compared(tmp_path):
    frames = {"p @ f.json": pl.DataFrame({"game_id": [1], "v": [float("nan")]}), "q @ g.json": pl.DataFrame()}
    b, h = _profile(tmp_path / "b", frames), _profile(tmp_path / "h", frames, git_sha="b" * 40)
    assert dd.render(dd.diff_profiles(b, h), changed_files=[]) == (
        "<!-- sdv-data-diff -->\n### Parser data diff\n\n"
        "No change on the 2 frames compared (base `0000000` → head `bbbbbbb`, 2 parser × fixture cases).\n\n"
        "**Not compared**\n\n"
        "- 0 cases raise on both sides.\n"
        "- 0 frames or cases hold values that could not be compared.\n"
        "- 0 mapped parsers without a case were removed or repointed.\n"
        "- 1 of 1 distinct parser targets are in the fixture plan.\n"
        "- 0 of 1 endpoint labels have no case in the fixture plan.\n\n"
        "Fixtures changed in this PR (0; both sides read head's copies).\n"
    )


def test_a_case_that_raises_on_both_sides_is_in_the_no_change_comment(tmp_path):
    ok, bad = pl.DataFrame({"a": [1]}), ValueError("not @someone's payload")
    b, h = (_profile(tmp_path / n, {"p @ f.json": ok, "bad @ g.json": bad}) for n in "bh")
    md = dd.render(dd.diff_profiles(b, h))
    assert "No change on the 1 frames compared" in md
    assert "cases). **Not everything was compared:** 1 cases raise on both sides.\n" in md
    # in a code span, with a zero-width space after the @: an error text must never mention a user
    assert "- 1 cases raise on both sides: `bad @ g.json` (`ValueError: not @\u200bsomeone's payload`).\n" in md


@pytest.mark.parametrize(
    ("cases", "meta", "why"),
    [
        ({"p @ f.json": ValueError("x")}, {}, "nothing was compared"),
        ({}, {}, "nothing was compared"),
        ({"p @ f.json": RuntimeError("x")}, {"import_error": "RuntimeError: x"}, "does not import on either side"),
    ],
)
def test_nothing_compared_is_a_failed_run(tmp_path, capsys, cases, meta, why):
    b, h = _profile(tmp_path / "b", cases, **meta), _profile(tmp_path / "h", cases, **meta)
    md = tmp_path / "c.md"
    assert dd.main(["diff", "--base", str(b), "--head", str(h), "--md", str(md)]) == 1
    text = md.read_text(encoding="utf-8")
    assert "**The data diff failed:**" in text and why in text and "No change" not in text
    assert why in capsys.readouterr().err


def test_another_parser_for_the_same_case_is_a_finding(tmp_path):
    case = {"id": "nhl.x @ f.json", "module": "json"}
    for side, name in (("b", "json:loads"), ("h", "json:load")):
        res = {"case": case, "frames": {"": pl.DataFrame({"a": [1]})}, "error": None, "parser": name}
        dd.write_profile(tmp_path / side, {case["id"]: res}, {"mapped": {}, "uncovered": []})
    rep = dd.diff_profiles(tmp_path / "b", tmp_path / "h")
    assert [(f.key, f.rows, f.is_case) for f in rep.changed] == [
        ("nhl.x @ f.json", [("(parser)", "`json:loads` → `json:load`")], True)
    ]
    assert "**0 of 1 frames changed; 1 of 1 cases raise differently, run another parser or are" in dd.render(rep)


_STUB_TOOL = """
import pathlib, sys
src = pathlib.Path(__file__).parents[1]
pathlib.Path(sys.argv[sys.argv.index("--out") + 1]).write_text((src / "plan.json").read_text())
"""


def _checkout(root: Path, ids: Dict[str, str], **plan: Any) -> Path:
    """A fake checkout whose own tool lists ``ids`` (``{id: parser attribute}``); ``plan`` overrides its keys."""
    (root / "tools").mkdir(parents=True)
    (root / "tools" / "pr_data_diff.py").write_text(_STUB_TOOL, encoding="utf-8")
    version = plan.get("version", dd.PLAN_VERSION)
    field = "replay_cases" if version >= 5 else "cases"
    own = {"version": version, field: [{"id": k, "attr": v} for k, v in ids.items()]}
    own |= {"mapped": {}, "uncovered": [], **plan}
    (root / "plan.json").write_text(json.dumps(own), encoding="utf-8")
    return root


def test_a_base_with_the_tool_keeps_its_own_cases_and_parsers(tmp_path, monkeypatch):
    head = _checkout(tmp_path / "head", {"a @ 1.json": "parse_new", "added @ 2.json": "p"})
    mapped = {"dry": "m:parse_dry"}  # a parser without a capture: only the mapping can show its removal
    base = _checkout(
        tmp_path / "base", {"a @ 1.json": "parse_old", "gone @ 3.json": "p"}, mapped=mapped, uncovered=["dry"]
    )
    monkeypatch.setattr(dd, "ROOT", head)
    plan = dd._plan_for(base, head)
    assert {c["id"]: c["attr"] for c in plan["replay_cases"]} == {
        "a @ 1.json": "parse_old",  # the base runs its own mapping, not the one head repointed
        "added @ 2.json": "p",
        "gone @ 3.json": "p",
    }
    assert (plan["mapped"], plan["uncovered"]) == (mapped, ["dry"])  # the base's own, not head's
    assert "note" not in plan and "note" not in dd._plan_for(head, head)


def test_an_uncaptured_parser_removed_or_repointed_is_reported(tmp_path):
    ok = {"p @ f.json": pl.DataFrame({"a": [1]})}
    was = {"x.gone": "m:a", "x.moved": "m:b", "x.same": "m:c", "x.ran": "m:d"}
    b = _profile(tmp_path / "b", ok, mapped=was, uncovered=["x.gone", "x.moved", "x.same"])
    now = {"x.moved": "m:z", "x.same": "m:c", "x.ran": "m:d"}
    h = _profile(tmp_path / "h", ok, mapped=now, uncovered=["x.moved", "x.same"])
    md = dd.render(dd.diff_profiles(b, h))
    what = "2 mapped parsers without a case were removed or repointed"
    assert f"**Not everything was compared:** {what}.\n" in md
    assert f"- {what}: `x.gone` (`m:a`, removed at head); `x.moved` (`m:b` → `m:z`).\n" in md


@pytest.mark.parametrize(
    "bad",
    [
        {"version": dd.PLAN_VERSION + 1},
        {"mapped": 7},
        {"uncovered": ["not mapped"]},
        {"replay_cases": [1]},
        {"replay_cases": None},
    ],
)
def test_a_base_plan_of_another_shape_falls_back_to_heads_list(tmp_path, monkeypatch, bad):
    head = _checkout(tmp_path / "head", {"a @ 1.json": "p"})
    monkeypatch.setattr(dd, "ROOT", head)
    plan = dd._plan_for(_checkout(tmp_path / "base", {"b @ 2.json": "p"}, **bad), head)
    assert [c["id"] for c in plan["replay_cases"]] == ["a @ 1.json"]
    assert plan["note"].startswith("its own case list could not be used (`")
    (tmp_path / "base" / "plan.json").write_text("[]", encoding="utf-8")  # the first version's plan was a list
    assert "could not be used" in dd._plan_for(tmp_path / "base", head)["note"]


def test_a_base_without_a_case_list_of_its_own_says_it_used_heads(tmp_path, monkeypatch):
    head = _checkout(tmp_path / "head", {"a @ 1.json": "p"})
    monkeypatch.setattr(dd, "ROOT", head)
    (tmp_path / "old").mkdir()
    none = dd._plan_for(tmp_path / "old", head)["note"]
    assert none.startswith("it has no `tools/pr_data_diff.py`, so it ran head's case list: an endpoint, parser mapping")
    broken = _checkout(tmp_path / "broken", {})
    (broken / "tools" / "pr_data_diff.py").write_text("raise ValueError('no plan')\n", encoding="utf-8")
    out = tmp_path / "strict-profile"
    with pytest.raises(SystemExit, match="source inventory required"):
        dd.main(["profile", "--src", str(broken), "--fixtures", str(head), "--out", str(out), "--require-source-plan"])
    assert not out.exists()
    why = dd._plan_for(broken, head)["note"]
    assert why.startswith("its own case list could not be used (`RuntimeError: ValueError: no plan`), so it ran head's")
    ok = {"p @ f.json": pl.DataFrame({"a": [1]})}
    b, h = _profile(tmp_path / "b", ok, case_list_note=none), _profile(tmp_path / "h", ok)
    assert f"- Base: {none}.\n" in dd.render(dd.diff_profiles(b, h))


_KALSHI = "sportsdataverse.odds.kalshi_parsers"


def _ran(out: Path, parser: str, mapped: Dict[str, str], uncovered: List[str], **meta: Any) -> Path:
    """A profile of one case that ran ``parser`` (``module:function``)."""
    res = {"case": {"id": "c @ f.json", "module": parser.partition(":")[0]}, "frames": {"": pl.DataFrame({"a": [1]})}}
    meta = {"mapped": mapped, "uncovered": uncovered, **meta}
    dd.write_profile(out, {"c @ f.json": {**res, "error": None, "parser": parser}}, meta)
    return out


def test_changed_files_that_no_case_checks_are_named(tmp_path):
    """Real paths of this checkout, with a made-up coverage: what matters is which files are parser files."""
    mapped = {
        "kalshi.events": f"{_KALSHI}:parse_kalshi",
        "kalshi.trades": f"{_KALSHI}:parse_kalshi",
        "kbl.teams": "sportsdataverse.basketball.kbl.kbl_parsers:parse_kbl",
    }
    p = _ran(tmp_path / "p", f"{_KALSHI}:parse_kalshi", mapped, ["kalshi.trades", "kbl.teams"])
    files = [
        "sportsdataverse/basketball/kbl/kbl_parsers.py",
        "tools/codegen/endpoints/kbl.yaml",
        "sportsdataverse/cfb/cfb_pbp.py",  # no mapping reaches it, but it defines parse functions
        "sportsdataverse/odds/kalshi_parsers.py",
        "tools/codegen/endpoints/kalshi.yaml",
        "sportsdataverse/errors.py",
        "sportsdataverse/cfb/models/ep_model.ubj",  # not Python: still the library's output
        "README.md",
        "tests/fixtures/kbl/README.md",
    ]
    md = dd.render(dd.diff_profiles(p, p), changed_files=files)
    assert (
        "- **3 parser files this PR changes have no case, so a change in their output does not show here:** "
        "`sportsdataverse/basketball/kbl/kbl_parsers.py`; `sportsdataverse/cfb/cfb_pbp.py`; "
        "`tools/codegen/endpoints/kbl.yaml`\n"
        "- 2 parser files this PR changes are only partly covered: "
        "`sportsdataverse/odds/kalshi_parsers.py` (1 endpoints without a case); "
        "`tools/codegen/endpoints/kalshi.yaml` (1 endpoints without a case)\n"
        "- 2 other library files this PR changes are run by no case directly, so their output was not checked: "
        "`sportsdataverse/cfb/models/ep_model.ubj`; `sportsdataverse/errors.py`\n"
    ) in md
    assert "- 2 of 3 endpoint labels have no case in the fixture plan.\n" in md
    assert md.endswith(
        "Fixtures changed in this PR (1; both sides read head's copies): `tests/fixtures/kbl/README.md`\n"
    )
    assert "in the fixture plan: `kalshi.trades`; `kbl.teams`.\n" in dd.render(dd.diff_profiles(p, p), None, files)
    assert "were not given" in dd.render(dd.diff_profiles(p, p))
    assert "head's environment" not in md
    env = dd.render(dd.diff_profiles(p, p), changed_files=["uv.lock", "pyproject.toml"])
    assert "- This PR changes `pyproject.toml` and `uv.lock`, but both sides ran in head's environment" in env


def test_a_parse_function_no_case_calls_is_named_though_its_module_ran(tmp_path):
    mod = "sportsdataverse.nba.nba_stats_parsers"
    p = _ran(tmp_path / "p", f"{mod}:parse_nba_stats_result_sets", {}, [])
    (line,) = [
        ln
        for ln in dd.render(dd.diff_profiles(p, p), None, ["sportsdataverse/nba/nba_stats_parsers.py"]).splitlines()
        if "partly covered" in ln
    ]
    assert "no case calls `" in line and "`parse_nba_stats_leaguedashplayerstats`" in line
    assert "`parse_nba_stats_result_sets`" not in line and "`_parse" not in line


def test_an_espn_yaml_is_checked_through_the_registrys_labels(tmp_path):
    path = "tools/codegen/endpoints/espn_fitt_v3.yaml"  # one endpoint: short fpi
    fn = re.search(r"^ +parser: (\w+)$", (ROOT / path).read_text(encoding="utf-8"), re.M)[1]

    def md(name: str, mapped_fn: str, uncovered: List[str]) -> str:
        p = _ran(tmp_path / name, f"m:{mapped_fn}", {"espn.fpi": f"m:{mapped_fn}"}, uncovered)
        return dd.render(dd.diff_profiles(p, p), changed_files=[path])

    named = (
        f"- **1 parser files this PR changes have no case, so a change in their output does not show here:** `{path}`"
    )
    assert path not in md("ran", fn, [])
    assert named in md("gap", fn, ["espn.fpi"])
    assert named in md("other", "parse_other", [])  # the YAML names a parser the case does not run


def test_a_deleted_file_is_read_from_the_base(tmp_path):
    src = tmp_path / "base"
    (src / "sportsdataverse").mkdir(parents=True)
    (src / "sportsdataverse" / "gone_pbp.py").write_text("def parse_gone(x):\n    return x\n", encoding="utf-8")
    p = _ran(tmp_path / "p", "m:f", {}, [], src=str(src))
    md = dd.render(dd.diff_profiles(p, p), changed_files=["sportsdataverse/gone_pbp.py"])
    assert "- **1 parser files this PR changes have no case" in md and "`sportsdataverse/gone_pbp.py` (deleted)" in md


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
    assert "…and 40 more rows (40 more frames or cases): the full table is in the `data-diff` artifact." in capped
    assert "more rows" not in full


def test_profile_runs_a_real_capture_through_the_real_parser(tmp_path):
    """End to end: the real enumeration names the capture, ``profile`` runs the real parser on it."""
    from sportsdataverse._common_espn_parsers import parse_teams

    from tools.codegen import native_captures

    want_id = "espn.parse_teams @ tests/fixtures/espn/teams_nba.json"
    everything = dd.build_plan(ROOT)
    full = everything["replay_cases"]
    ran, gaps = {c["parser"] for c in full}, set(everything["uncovered"])
    assert not ran & gaps and ran | gaps <= set(everything["mapped"]) and len(everything["mapped"]) > 2000
    _check_replay_coverage(tmp_path, everything, ran, gaps)
    assert "kbl.teams" in ran
    assert not any(label.startswith("kbl.") for label in gaps)
    # Missing capture directories must stay visible as coverage gaps.
    absent = dd.build_plan(tmp_path)
    _check_shared_schema_captures(everything, absent)
    missing = set(absent["uncovered"])
    assert "kbl.teams" in missing
    for prefix in ("wjbl.", "easl.", "scb."):
        covered = {label for label in ran if label.startswith(prefix)}
        assert covered and covered <= missing
        assert not any(label.startswith(prefix) for label in gaps)
    natives = {c.cap.relative_to(ROOT).as_posix() for c in native_captures.cases()}
    assert {c["fixture"] for c in full} >= natives and len(natives) > 500
    assert len([c for c in full if c.get("registry") == "ENDPOINT_PARSERS"]) > 100
    assert any("/site-v2/" in c["fixture"] for c in full)
    plan = [c for c in full if c["id"] == want_id]
    assert len(plan) == 1, "the ESPN teams capture is not in the enumeration"
    _write_plan(tmp_path / "plan.json", plan)
    r = _run("profile", "--src", str(ROOT), "--plan", str(tmp_path / "plan.json"), "--out", str(tmp_path / "p"))
    assert r.returncode == 0, r.stderr
    m = json.loads((tmp_path / "p" / "manifest.json").read_text(encoding="utf-8"))
    assert m["cases"][want_id]["error"] is None and m["cases"][want_id]["frames"] == [want_id]
    assert m["cases"][want_id]["parser"] == "sportsdataverse._common_espn_parsers:parse_teams"
    got = pl.read_parquet(tmp_path / "p" / m["frames"][want_id]["file"])
    payload = json.loads((ROOT / "tests/fixtures/espn/teams_nba.json").read_text(encoding="utf-8"))
    expected = parse_teams(payload)
    assert expected.height == 30
    assert_frame_equal(got, expected)
    rep = dd.diff_profiles(tmp_path / "p", tmp_path / "p")
    assert "No change on the 1 frames compared" in dd.render(rep)


def _write_plan(path: Path, cases: List[Dict[str, str]]) -> None:
    path.write_text(json.dumps({"cases": cases, "mapped": {}, "uncovered": []}), encoding="utf-8")


def test_a_broken_real_parser_shows_in_the_comment(tmp_path):
    """The whole loop on two checkouts that differ by one bug in one real parser: the comment must name it."""
    cases = [
        {
            "id": f"kalshi.{n} @ tests/fixtures/kalshi/{n}.json",
            "module": "sportsdataverse.odds.kalshi_parsers",
            "attr": "parse_kalshi",
            "fixture": f"tests/fixtures/kalshi/{n}.json",
        }
        for n in ("markets", "events")
    ]
    _write_plan(tmp_path / "plan.json", cases)
    for side in ("base", "head"):
        pkg = tmp_path / side / "sportsdataverse"
        (pkg / "odds").mkdir(parents=True)
        for f in (ROOT / "sportsdataverse").glob("*.py"):
            shutil.copy(f, pkg / f.name)
        (pkg / "__init__.py").write_text("", encoding="utf-8")
        (pkg / "odds" / "__init__.py").write_text("", encoding="utf-8")
        code = (ROOT / "sportsdataverse/odds/kalshi_parsers.py").read_text(encoding="utf-8")
        if side == "head":
            good = '("events", "event", "markets",'
            assert good in code
            code = code.replace(good, '("events", "event", "marketz",')  # the markets payload loses its rows
        (pkg / "odds" / "kalshi_parsers.py").write_text(code, encoding="utf-8")
        argv = ["--src", str(pkg.parent), "--plan", str(tmp_path / "plan.json"), "--out", str(tmp_path / f"p_{side}")]
        r = _run("profile", *argv)
        assert r.returncode == 0, r.stderr
    md = tmp_path / "c.md"
    r = _run("diff", "--base", str(tmp_path / "p_base"), "--head", str(tmp_path / "p_head"), "--md", str(md))
    assert r.returncode == 0, r.stderr
    text = md.read_text(encoding="utf-8")
    assert "**1 of 2 frames changed; 0 of 2 cases" in text
    assert "| `kalshi.markets @ tests/fixtures/kalshi/markets.json` | (rows) |" in text
    assert "kalshi.events" not in text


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
    # a module this checkout lacks and the editable install has: it must be missing, not borrowed
    lacks = {**case, "id": "lacks @ p.json", "module": "sportsdataverse._parser_common", "attr": "_empty_frame"}
    _write_plan(tmp_path / "plan.json", [case, lacks])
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
    assert m["cases"]["lacks @ p.json"]["error"].startswith("ModuleNotFoundError: No module named 'sportsdataverse._")


def test_a_parser_module_from_outside_src_stops_the_run(tmp_path):
    (tmp_path / "f.json").write_text("{}", encoding="utf-8")
    case = {"id": "x @ f.json", "module": "json", "attr": "loads", "fixture": "f.json"}
    with pytest.raises(SystemExit, match="was not imported; json resolved to"):
        dd.run_cases([case], tmp_path, tmp_path)


def test_src_without_sportsdataverse_exits_nonzero(tmp_path):
    _write_plan(tmp_path / "plan.json", [])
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
    assert "base `aaaaaaa` → head `bbbbbbb`: **1 of 1 frames changed; 0 of 1 cases" in md.read_text(encoding="utf-8")
    assert "| `p @ f.json` | `v` | 100.0% of rows changed |" in full.read_text(encoding="utf-8")


def test_nested_values_compare_by_value_with_nan_equal(tmp_path):
    base = pl.DataFrame({"s": [{"a": 1}, {"a": 2}], "l": [[1.0, float("nan")], [2.0]]})
    head = pl.DataFrame({"s": [{"b": 1}, {"b": 2}], "l": [[1.0, float("nan")], [3.0]]})  # a field rename, one list
    b, h = _profile(tmp_path / "b", {"p @ f.json": base}), _profile(tmp_path / "h", {"p @ f.json": head})
    rows = _rows(dd.diff_profiles(b, h), "p @ f.json")
    assert rows["`s`"] == "dtype Struct({'a': Int64}) → Struct({'b': Int64}); 100.0% of rows changed"
    assert rows["`l`"] == "50.0% of rows changed"


def test_rows_reordered_within_a_repeated_id_are_one_row_order_finding(tmp_path):
    base = pl.DataFrame({"team_id": [1, 1, 2, 2], "player": ["a", "b", "c", "d"], "pts": [1, 2, 3, 4]})
    head = pl.DataFrame({"team_id": [2, 1, 2, 1], "player": ["d", "b", "c", "a"], "pts": [4, 2, 3, 1]})
    b, h = _profile(tmp_path / "b", {"p @ f.json": base}), _profile(tmp_path / "h", {"p @ f.json": head})
    assert _rows(dd.diff_profiles(b, h), "p @ f.json") == {
        "(row order)": "the same rows in another order",
        "(ids at head)": "`team_id` Int64",
    }


def test_reordered_columns_are_a_finding(tmp_path):
    b = _profile(tmp_path / "b", {"p @ f.json": pl.DataFrame({"a": [1], "gone": [0], "c": [2]})})
    h = _profile(tmp_path / "h", {"p @ f.json": pl.DataFrame({"c": [2], "a": [1]})})
    rows = _rows(dd.diff_profiles(b, h), "p @ f.json")
    assert rows == {"(-1 columns)": "`gone` Int64", "(column order)": "the shared columns are in another order"}
    h2 = _profile(tmp_path / "h2", {"p @ f.json": pl.DataFrame({"a": [1], "c": [2]})})
    assert "(column order)" not in _rows(dd.diff_profiles(b, h2), "p @ f.json")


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
    same = _profile(tmp_path / "same", {"p @ f.json": frame([1, 2])})
    rep = dd.diff_profiles(b, same)  # nothing else changed: the uncompared column is still named
    assert rep.changed == []
    line = (
        "- 1 frames or cases hold values that could not be compared: `p @ f.json` (columns parquet cannot hold: `o`)."
    )
    assert line in dd.render(rep)


def test_an_unreadable_frame_is_not_counted_as_compared(tmp_path):
    frames = {"p @ f.json": pl.DataFrame({"a": [1]}), "q @ g.json": pl.DataFrame({"a": [1]})}
    b, h = (
        _profile(tmp_path / "b", frames),
        _profile(tmp_path / "h", {**frames, "p @ f.json": pl.DataFrame({"a": [2]})}),
    )
    entries = json.loads((h / "manifest.json").read_text(encoding="utf-8"))["frames"]
    (h / entries["p @ f.json"]["file"]).write_bytes(b"not parquet")  # p changed, and nobody can see it
    rep = dd.diff_profiles(b, h)
    assert (rep.changed, rep.n_compared, rep.failure) == ([], 1, None)
    md = dd.render(rep)
    assert (
        "No change on the 1 frames compared (base `0000000` → head `0000000`, 2 parser × fixture cases). "
        "**Not everything was compared:** 1 frames or cases hold values that could not be compared.\n"
    ) in md
    assert "- 1 frames or cases hold values that could not be compared: `p @ f.json` (all values: `" in md
    (h / entries["q @ g.json"]["file"]).write_bytes(b"not parquet")
    out = tmp_path / "c.md"
    assert dd.main(["diff", "--base", str(b), "--head", str(h), "--md", str(out)]) == 1
    text = out.read_text(encoding="utf-8")
    assert "**The data diff failed:** no frame's values could be read" in text and "No change" not in text


def test_a_tiny_change_is_never_printed_as_zero(tmp_path):
    b = _profile(tmp_path / "b", {"p @ f.json": pl.DataFrame({"v": range(5000)})})
    h = _profile(tmp_path / "h", {"p @ f.json": pl.DataFrame({"v": [-1, *range(1, 5000)]})})
    assert _rows(dd.diff_profiles(b, h), "p @ f.json") == {"`v`": "<0.1% of rows changed"}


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

    return {"box": pd.DataFrame({"a": [payload["x"]]}), "season": 2026}


def test_run_cases_records_a_panic_and_a_non_frame_and_converts_pandas(tmp_path):
    (tmp_path / "f.json").write_text('{"x": 4}', encoding="utf-8")
    mod = __name__
    cases = [
        {"id": f"{attr} @ f.json", "module": mod, "attr": attr, "fixture": "f.json"}
        for attr in ("_panics", "_returns_a_list", "_returns_pandas")
    ]
    res = dd.run_cases(cases, tmp_path, ROOT)
    assert res["_panics @ f.json"]["error"] == "PanicException: boom"
    assert (
        res["_returns_a_list @ f.json"]["error"]
        == "TypeError: the parser returned list, not a frame or a dict of frames"
    )
    assert res["_returns_pandas @ f.json"]["error"] is None
    assert_frame_equal(res["_returns_pandas @ f.json"]["frames"]["box"], pl.DataFrame({"a": [4]}))
    dd.write_profile(tmp_path / "p", res, {"mapped": {}, "uncovered": []})
    rep = dd.diff_profiles(tmp_path / "p", tmp_path / "p")
    assert rep.not_compared == [("_returns_pandas @ f.json", "sections that are not frames: `season`")]


def test_a_long_change_cell_is_clipped_between_items():
    cell = ", ".join(f"`col_{i:03d}` Int64" for i in range(40))
    clipped = dd._clip(cell, cap=60)
    assert len(clipped) <= dd.CELL_CHARS + 3 and clipped.endswith("Int64, …")
    assert clipped.count("`") % 2 == 0
    assert dd._clip(cell, cap=None) == cell
    cut = dd._clip("head raises `" + "x, " * 200 + "`", cap=60)  # cut inside a code span: closed again
    assert cut.endswith("x`, …") and cut.count("`") == 2


def test_a_checkout_that_fails_to_import_is_an_error_on_every_case(tmp_path):
    pkg = tmp_path / "checkout" / "sportsdataverse"
    pkg.mkdir(parents=True)
    (pkg / "__init__.py").write_text("raise RuntimeError('broken checkout')\n", encoding="utf-8")
    cases = [
        {"id": f"c{i} @ p.json", "module": "sportsdataverse.x", "attr": "f", "fixture": "p.json"} for i in range(2)
    ]
    _write_plan(tmp_path / "plan.json", cases)
    r = _run("profile", "--src", str(pkg.parent), "--plan", str(tmp_path / "plan.json"), "--out", str(tmp_path / "out"))
    assert r.returncode == 0, r.stderr
    m = json.loads((tmp_path / "out" / "manifest.json").read_text(encoding="utf-8"))
    assert {c["error"] for c in m["cases"].values()} == {"RuntimeError: broken checkout"}


def test_provider_captures_cover_both_return_modes(tmp_path):
    cases = list(dd._provider_cases(ROOT))
    paths = {case["fixture"] for case in cases}
    assert len(paths) >= 56
    assert {Path(path).parts[2] for path in paths} == set(dd._PROVIDER_MODULES)
    assert len(cases) == len(paths) * 2
    for case in cases:
        case["id"] = f"{case['fixture']} ({case['mode']})"
    results = dd.run_cases(cases, ROOT, ROOT)
    assert len(results) == len(cases)
    for key, result in results.items():
        assert result["error"] is None, (key, result["error"])
        assert result["native"][0].split(".")[0] == result["case"]["mode"]
        assert set(result["frames"]) == {""}
    profile = dd.write_profile(tmp_path, results, {})
    for key, result in results.items():
        stored = profile["cases"][key]
        assert stored["native"] == result["native"]
        assert stored["warnings"] == result["warnings"]
        assert not dd._case_rows(stored, stored)
    sample = next(iter(profile["cases"].values()))
    assert dd._case_rows(sample, {**sample, "warnings": ["warning changed"]})
    assert dd._case_rows(sample, {**sample, "native": sample["native"][:-1]})


def _check_shared_schema_captures(plan, absent):
    # Independent route pins catch swapped captures even when both routes use the same parser.
    groups = json.loads((ROOT / "tests/fixtures/replay_sources.json").read_bytes())["groups"]
    inputs = {row["file"]: row["endpoint"] for g in groups for row in g["captures"] if "endpoint" in row}
    assert inputs == {path: label for label, path in dd.feeds.native_inputs()}
    labels = set(inputs.values())
    assert len(inputs) == 134 and len(labels) == 102
    assert labels.isdisjoint(plan["uncovered"])
    assert labels <= set(absent["uncovered"])
    for label in labels:
        assert absent["coverage"]["gaps"][label]["missing"] == "replay input in fixture checkout"

    cases = [c for c in plan["replay_cases"] if c["fixture"] in inputs]
    assert len(cases) == 2 * len(inputs)
    frames = {}
    for result in dd.run_cases(cases, ROOT, ROOT).values():
        case = result["case"]
        assert not result["error"], (case["id"], result["error"])
        assert case["parser"] == inputs[case["fixture"]]
        assert result["native"][0].split(".")[0] == case["mode"]
        frames[case["fixture"], case["mode"]] = result["frames"][""]
    for path in inputs:
        expected = frames[path, "polars"]
        if inputs[path] in {"cbs_napi.game", "cbs_napi.game_scoring_scoreboard"}:
            # Both one-row captures have untyped nulls. They round-trip
            # through pandas object as String. Pin these columns independently
            # in test_reader_replay, and compare every value including nulls.
            expected = expected.with_columns(pl.col(pl.Null).cast(pl.String))
        assert_frame_equal(expected, frames[path, "pandas"], check_exact=True)

    def frame(name):
        return frames[f"tests/fixtures/{name}.json", "polars"]

    teams = frame("sports247/sports247_teams_football")
    assert teams.height == 139 and teams["name"][0] == "Boston College Eagles"
    school = frame("sports247_site_pages/institution")
    assert school.select("name", "latitude", "longitude").row(0) == ("Florida", None, None)
    tennis = "yahoo_shangrila/tennis/"
    current = frame(tennis + "tournament_wimbledon_2026")
    empty = frame(tennis + "tournament_wimbledon_2012")
    assert current.height == 12 and empty.height == 0 and empty.schema == current.schema
    assert frame(tennis + "tournaments_by_date_20261014").height == 21


def test_acb_plan_matches_every_schema_fixture():
    from tools.codegen import gen_acb

    plan = dd.build_plan(ROOT)
    cases = [c for c in plan["replay_cases"] if c["parser"].startswith("acb.")]
    assert {c["parser"] for c in cases} == {f"acb.{short}" for short in gen_acb.ENDPOINTS}
    assert any(c["fixture"].endswith(".json.gz") for c in cases)
    results = dd.run_cases(cases, ROOT, ROOT)
    for case in cases:
        result = results[case["id"]]
        assert result["error"] is None, (case["id"], result["error"])
        assert_frame_equal(result["frames"][""], gen_acb._frame(case["parser"].split(".")[1]))


@pytest.mark.parametrize("version", [2, 3, 4, 5, 6, dd.PLAN_VERSION])
@pytest.mark.parametrize("request_metadata", [None, '{"_request": {"match_id": 105401}}'])
def test_shared_fixture_uses_head_request_and_each_checkouts_parser(tmp_path, monkeypatch, version, request_metadata):
    head = _checkout(tmp_path / "head", {"game": "new"})
    base = _checkout(tmp_path / "base", {"game": "old"}, version=version)
    previous = '{"_request": {}}' if version >= 5 else None
    for root, req in [(head, request_metadata), (base, previous)]:
        if req is None:
            continue
        path = root / "plan.json"
        plan = json.loads(path.read_text(encoding="utf-8"))
        plan["replay_cases"][0]["metadata"] = req
        plan["replay_cases"][0]["transform"] = "data" if root == head else "items"
        path.write_text(json.dumps(plan), encoding="utf-8")
    monkeypatch.setattr(dd, "ROOT", head)
    expected = {"id": "game", "attr": "old"}
    if request_metadata is not None:
        expected["metadata"] = request_metadata
        expected["transform"] = "data"
    assert dd._plan_for(base, head)["replay_cases"] == [expected]


def test_basketball_plan_matches_schema_captures(tmp_path):
    """Exercise both return modes on the exact provider bodies used to derive schemas."""
    from sportsdataverse._codegen_runtime import _as_pandas
    from tools.codegen import (
        gen_aba,
        gen_cba,
        gen_easl,
        gen_fiba,
        gen_kbl,
        gen_kzs,
        gen_scb,
        gen_sportpress,
        gen_tbf,
        gen_vtb,
        gen_wjbl,
    )

    plan = dd.build_plan(ROOT)
    # v4 launchers index "cases" without consulting the version. A transformed
    # CBA plan must never look like an ordinary raw-body plan to them.
    assert "cases" not in plan
    pbp = [c for c in plan["replay_cases"] if c["parser"] == "cba.pbp" and c["mode"] == "polars"]
    assert len(pbp) == 1 and pbp[0]["transform"] == "cba_pages"
    path = tmp_path / "cba.json"
    path.write_text(json.dumps({**plan, "replay_cases": pbp}), encoding="utf-8")
    result = _run("profile", "--src", str(ROOT), "--plan", str(path), "--out", str(tmp_path / "profile"))
    assert result.returncode == 0, result.stderr
    manifest = json.loads((tmp_path / "profile" / "manifest.json").read_text(encoding="utf-8"))
    cba_pbp = pl.read_parquet(tmp_path / "profile" / manifest["frames"][pbp[0]["id"]]["file"])
    assert cba_pbp.height > 0

    cases = list(dd._basketball_cases(ROOT, plan["mapped"]))
    labels = {case["parser"] for case in cases}
    selected = [case for case in plan["replay_cases"] if case["parser"] in labels]
    assert len(selected) == len(cases)
    results = dd.run_cases(selected, ROOT, ROOT)
    expected = {}
    for key, aba in gen_aba.ENDPOINTS.items():
        frame = gen_aba._frame(aba)
        assert frame.height > 0, key
        expected[f"aba.{key}"] = [frame]
    for key, vtb in gen_vtb.INFOBASKET.items():
        expected[f"vtb_infobasket.{key}"] = gen_vtb._frames("vtb_infobasket", vtb)
    for key, scb in gen_scb.ENDPOINTS.items():
        expected[f"scb.{key}"] = [gen_scb._frame(scb)]
    for key, wjbl in gen_wjbl.ENDPOINTS.items():
        expected[f"wjbl.{key}"] = [wjbl[1](gen_wjbl._fixture_body(rel)) for rel in wjbl[2]]
    for key, easl in gen_easl.ENDPOINTS.items():
        expected[f"easl.{key}"] = [easl[1](gen_easl.load_fixture(rel, ctx)) for rel, ctx in easl[2]]
    for key, kbl in gen_kbl.ENDPOINTS.items():
        expected[f"kbl.{key}"] = [kbl[1](gen_kbl.load_fixture(rel, ctx)) for rel, ctx in kbl[2]]
    for key, entry in gen_kzs.ENDPOINTS.items():
        expected[f"kzs.{key}"] = gen_kzs._frames(entry)
    for key, src in gen_sportpress.ENDPOINTS.items():
        expected[f"sportpress.{key}"] = [gen_sportpress._frame(src)]
    for key, tbf in gen_tbf.ENDPOINTS.items():
        expected[f"tbf.{key}"] = [gen_tbf._frame(tbf)]
    for key in gen_cba.ENDPOINTS:
        label = f"cba.{key}"
        parser = dd._resolve(next(c for c in selected if c["parser"] == label), ROOT)
        expected[label] = [parser(gen_cba.fixture(key))]
    for key, spec in gen_fiba.GDAP.items():
        label = f"fiba_gdap.{key}"
        parser = dd._resolve(next(c for c in selected if c["parser"] == label), ROOT)
        expected[label] = [parser(gen_fiba._load("fiba_gdap", path)) for path in spec["fixtures"]]
    assert labels == set(expected)
    assert_frame_equal(cba_pbp, expected["cba.pbp"][0], check_exact=True)
    for name, frames in expected.items():
        for mode in ("polars", "pandas"):
            batch = [results[c["id"]] for c in selected if c["parser"] == name and c["mode"] == mode]
            assert len(batch) == len(frames), name
            for result, frame in zip(batch, frames, strict=True):
                assert result["error"] is None, (name, result["error"])
                assert result["native"][0].split(".")[0] == mode
                assert not result["warnings"]
                want = frame if mode == "polars" else pl.from_pandas(_as_pandas(frame))
                assert_frame_equal(result["frames"][""], want, check_exact=True)


@pytest.mark.parametrize(
    "plan",
    [
        {"version": dd.PLAN_VERSION + 1, "replay_cases": []},
        {"version": dd.PLAN_VERSION, "replay_cases": [{"id": "cfb.clean_plays"}]},
        {"version": 6, "replay_cases": [{"invoke": "cfb.clean_plays"}]},
        {"version": dd.PLAN_VERSION, "replay_cases": [{"invoke": "unknown"}]},
        {"version": dd.PLAN_VERSION, "replay_cases": [{"invoke": "ncaa.parse_bundle", "mode": "polars"}]},
        {"version": dd.PLAN_VERSION, "replay_cases": [{"transform": "unknown"}]},
        {"version": 5, "replay_cases": [{"transform": "scb_request", "metadata": '{"_request": {}}'}]},
        {"version": dd.PLAN_VERSION, "replay_cases": [{"transform": "scb_request"}]},
        {"version": dd.PLAN_VERSION, "replay_cases": [{"transform": "scb_request", "metadata": None}]},
        {"version": dd.PLAN_VERSION, "replay_cases": [{"transform": "scb_request", "metadata": "{}"}]},
        {"version": dd.PLAN_VERSION, "replay_cases": [{"mode": "unknown"}]},
        {"version": dd.PLAN_VERSION, "cases": [], "replay_cases": []},
        {"version": 4, "cases": [{"transform": "cba_pages"}]},
        {"cases": [{"transform": "cba_pages"}]},
    ],
)
def test_explicit_plan_rejects_unsupported_replay_before_writing(tmp_path, plan):
    path = tmp_path / "plan.json"
    path.write_text(json.dumps({**plan, "mapped": {}, "uncovered": []}), encoding="utf-8")
    with pytest.raises(SystemExit, match="invalid plan"):
        dd.profile(ROOT, ROOT, tmp_path / "profile", path)
    assert not (tmp_path / "profile").exists()


def test_captured_producer_frames_reach_the_diff_and_name_unchecked_paths(tmp_path):
    """Profile real summaries and the raw NCAA tree, then perturb one value per producer frame type."""
    from sportsdataverse.scrape.ncaa import espn_game_xwalk

    original = espn_game_xwalk.espn_schedule_side
    plan = dd.build_plan(ROOT)
    cases = [c for c in plan["replay_cases"] if c.get("invoke") in dd._PRODUCERS]
    assert len(cases) == 16
    results = dd.run_cases(cases, ROOT, ROOT)
    assert espn_game_xwalk.espn_schedule_side is original
    by_game = {}
    for result in results.values():
        assert result["error"] is None
        by_game.setdefault(Path(result["case"]["fixture"]).name, {}).update(result["frames"])
    for prefix, total in (("baseball.ncaa_pbp", 532), ("cfb.ncaa_pbp", 1085)):
        panel = [r["frames"]["events"] for r in results.values() if r["case"].get("invoke") == prefix]
        assert len(panel) == 5
        assert all(frame.height > 0 for frame in panel)
        assert sum(frame.height for frame in panel) == total
    plays = by_game["summary_401856682.json"]["plays"]
    assert plays.height == 185 and plays["game_id"].unique().to_list() == [401856682]
    assert by_game["summary_401112081.json"]["plays"].height == 205
    wbb = by_game["385627.json.gz"]
    assert wbb["pbp"].height == 520 and wbb["possessions"].height == 150
    assert wbb["linescore"].select("team", "points").head(2).rows() == [("Alabama A&M", 22), ("Alabama A&M", 16)]
    assert "parse_errors" not in wbb and wbb["officials"].is_empty()
    assert by_game["mbb_2027_parsed.json"]["crosswalk"].sort("contest_id").rows() == [
        ("6615603", "401920865", "exact"),
        ("6626395", "401920355", "single_team"),
        ("6640165", None, None),
    ]

    assert by_game["summary_401112081.json"]["scored"]["period"].max() > 4
    assert by_game["summary_401856682.json"]["scored"]["period"].max() == 4
    assert wbb["stored_pbp"].equals(wbb["pbp"])
    stamped = by_game["mbb_2027_parsed.json"]["stamped"]
    assert stamped["family"].unique().sort().to_list() == ["linescore", "teams"]
    assert stamped.select("contest_id", "espn_game_id").unique().sort("contest_id").rows() == [
        ("6615603", "401920865"),
        ("6626395", "401920355"),
        ("6640165", None),
    ]
    meta = {"mapped": plan["mapped"], "uncovered": plan["uncovered"]}
    base, head = tmp_path / "base", tmp_path / "head"
    dd.write_profile(base, results, meta)
    dd.write_profile(head, results, meta)
    clean = dd.diff_profiles(base, head)
    assert clean.n_compared == 36 and not clean.not_compared and not clean.changed
    expected = {}
    reordered = None
    for cid, result in results.items():
        frames = result["frames"]
        if "stored_pbp" in frames:
            frames["stored_pbp"] = frames["stored_pbp"].reverse()
            reordered = dd._frame_key(cid, "stored_pbp")
        for section, column in (
            ("plays", "text"),
            ("events", "play_type"),
            ("linescore", "points"),
            ("crosswalk", "match_method"),
            ("stamped", "espn_game_id"),
            ("scored", "home_wp_after"),
        ):
            if section not in result["frames"]:
                continue
            frame = result["frames"][section]
            changed = pl.col(column) + 1 if column == "points" else pl.lit("changed")
            if section == "scored":
                changed = pl.lit(0.123456789)
            result["frames"][section] = frame.with_columns(
                pl.when(pl.int_range(pl.len()) == 0).then(changed).otherwise(pl.col(column)).alias(column)
            )
            expected[dd._frame_key(cid, section)] = column
    dd.write_profile(head, results, meta)
    report = dd.diff_profiles(base, head)
    assert report.n_compared == clean.n_compared and not report.not_compared
    assert {f.key for f in report.changed} == set(expected) | {reordered}
    assert reordered and "(row order)" in _rows(report, reordered)
    for key, col in expected.items():
        assert "of rows changed" in _rows(report, key)[f"`{col}`"]
    paths = [p.module.replace(".", "/") + ".py" for p in dd._PRODUCERS.values()]
    md = dd.render(report, changed_files=paths)
    assert "only partly covered" in md
    assert "espn_schedule_side" in md
    for covered in ("CFBPlayProcess.run_processing_pipeline", "write_parsed", "stamp_parsed"):
        assert covered not in md


def test_a_crosswalk_needs_both_captures(tmp_path):
    relative = Path("tests/fixtures/ncaa_espn_game_xwalk/mbb_2027_parsed.json")
    (tmp_path / relative).parent.mkdir(parents=True)
    shutil.copyfile(ROOT / relative, tmp_path / relative)
    assert not list(dd._producer_cases(tmp_path))
    assert "ncaa.build_season_xwalk" in dd.build_plan(tmp_path)["uncovered"]
    shutil.copyfile(ROOT / dd._XWALK_SCHEDULE, tmp_path / dd._XWALK_SCHEDULE)
    (case,) = dd._producer_cases(tmp_path)
    assert case["fixture"] == relative.as_posix()


def test_replay_provenance_includes_both_crosswalk_inputs_and_provider_modes():
    sources = json.loads((ROOT / "tests/fixtures/replay_sources.json").read_text(encoding="utf-8"))
    dd.verify_replay_sources(ROOT, sources)
    cases = [*dd._provider_cases(ROOT), *dd._producer_cases(ROOT), *dd.feeds.extra_cases(ROOT)]
    plan = dd._complete_plan(cases, {}, set())
    index = dd._fixture_index(ROOT, plan["replay_cases"])
    assert index[dd._XWALK_SCHEDULE]["uses"][0]["transform"] == "ncaa.build_season_xwalk"
    assert len(index["tests/fixtures/kalshi/events.json"]["uses"]) == 2
    expected = {row["file"]: row["sha256"] for group in sources["groups"] for row in group["captures"]}
    measured = {path: entry["sha256"] for path, entry in index.items()}
    measured.update({path: dd._capture_digest(ROOT / path) for _, path in dd.feeds.native_inputs()})
    measured.update({path: dd._capture_digest(ROOT / path) for path in dd.http.captures()})
    assert measured == expected


@pytest.mark.parametrize(
    "issue", ["missing source reference", "duplicate replay path", "replay digest mismatch", "unrecorded duplicate"]
)
def test_replay_provenance_rejects_broken_references_and_drift(issue):
    sources = json.loads((ROOT / "tests/fixtures/replay_sources.json").read_text(encoding="utf-8"))
    group = sources["groups"][0]
    row = group["captures"][0]
    if issue == "missing source reference":
        group["source"] = "missing.md"
    elif issue == "duplicate replay path":
        group["captures"].append(row)
    elif issue == "replay digest mismatch":
        row["sha256"] = "0" * 64
    else:
        alias = next(c for g in sources["groups"] for c in g["captures"] if "same_payload_as" in c)
        del alias["same_payload_as"]
    with pytest.raises(ValueError, match=issue):
        dd.verify_replay_sources(ROOT, sources)


def test_explicit_plan_cannot_silently_replace_a_repeated_case(tmp_path):
    case = dd._complete_plan([next(iter(dd._producer_cases(ROOT)))], {}, set())["replay_cases"][0]
    path = tmp_path / "plan.json"
    path.write_text(
        json.dumps({"version": dd.PLAN_VERSION, "replay_cases": [case, case], "mapped": {}, "uncovered": []})
    )
    with pytest.raises(SystemExit, match="duplicate case id"):
        dd.profile(ROOT, ROOT, tmp_path / "profile", path)
    assert not (tmp_path / "profile").exists()


def test_a_replaced_or_missing_schedule_cannot_certify_an_unchanged_crosswalk(tmp_path):
    cases = [c for c in dd._producer_cases(ROOT) if c["invoke"] == "ncaa.build_season_xwalk"]
    cases = dd._complete_plan(cases, {}, set())["replay_cases"]
    results = dd.run_cases(cases, ROOT, ROOT)
    assert len(results) == 1 and not next(iter(results.values()))["error"]
    index = dd._fixture_index(ROOT, cases)
    meta = {"mapped": {}, "uncovered": [], "fixture_index": index}
    base, head = tmp_path / "base", tmp_path / "head"
    dd.write_profile(base, results, meta)
    dd.write_profile(head, results, meta)
    paired = dd.diff_profiles(base, head)
    assert paired.n_compared > 0 and not paired.not_compared
    schedule = index[dd._XWALK_SCHEDULE]
    for digest in (dd._capture_digest(ROOT / cases[0]["fixture"]), None):
        schedule["sha256"] = digest
        dd.write_profile(head, results, meta)
        mismatch = dd.diff_profiles(base, head)
        assert mismatch.n_compared == 0 and mismatch.failure
        assert dd._XWALK_SCHEDULE in mismatch.not_compared[0][1]
        assert "No change" not in dd.render(mismatch)


def _check_replay_coverage(tmp_path, plan, ran, gaps):
    coverage = plan["coverage"]
    reasons = coverage["gaps"]
    assert set(reasons) == gaps
    assert coverage["direct"] == len(ran)
    assert len(ran) + len(gaps) + len(coverage["aliases"]) == len(plan["mapped"])
    assert coverage["aliases"]["espn.parse_summary"] == "espn.summary"
    aliases = coverage["aliases"].copy()
    with pytest.raises(ValueError, match="ambiguous replay alias"):
        dd._record_alias(aliases, "espn.parse_summary", "espn.scoreboard")
    assert aliases == coverage["aliases"]
    assert reasons["espn.calendar"]["status"] == "deprecated"
    assert reasons["espn.calendar_offseason"]["status"] == "retired"
    assert reasons["espn.team_news"]["shared_target"]
    assert all(r["owner"] and r["registry"] and r["missing"] for r in reasons.values())
    # A dropped real KBL capture must surface as newly uncovered even with a shared target.
    selected = "kbl.teams"
    cases = [c for c in plan["replay_cases"] if c["parser"] == selected]
    res = dd.run_cases(cases, ROOT, ROOT)
    assert all(not r["error"] for r in res.values())
    before, after = tmp_path / "before", tmp_path / "after"
    dd.write_profile(before, res, {"mapped": plan["mapped"], "uncovered": list(gaps), "coverage": coverage})
    missing = {
        **plan,
        "replay_cases": [c for c in plan["replay_cases"] if c not in cases],
        "uncovered": sorted(gaps | {selected}),
    }
    changed = dd._coverage(missing, coverage["aliases"])
    assert changed["gaps"][selected]["reader"]
    dd.write_profile(after, {}, {"mapped": plan["mapped"], "uncovered": missing["uncovered"], "coverage": changed})
    report = dd.diff_profiles(before, after)
    assert report.new_active == [selected]
    text = dd.render(report, cap=None)
    assert text.index("Newly uncovered active readers") < text.index("Deprecated (")
    assert all(f"| `{k}` |" in text for k in gaps)
    with pytest.raises(ValueError, match="case labels"):
        dd._coverage({**missing, "replay_cases": plan["replay_cases"]}, coverage["aliases"])


def test_equal_gap_count_does_not_hide_reader_or_capture_changes(tmp_path, monkeypatch):
    """Compare two subsets of the same real replay inventory, with one path renamed."""
    plan = dd.build_plan(ROOT)
    labels = ("afl.competitions", "espn.summary", "kbl.teams")
    samples = [next(c for c in plan["replay_cases"] if c["parser"] == k) for k in labels]
    actual = dd.run_cases(samples, ROOT, ROOT)
    assert all(not r["error"] for r in actual.values())
    left, right = tmp_path / "base", tmp_path / "head"
    for out, removed in [(left, labels[0]), (right, labels[2])]:
        subset = [c for c in samples if c["parser"] != removed]
        aliases = {"espn.parse_summary": "espn.summary"} if out == left else {}
        missing = {removed, "espn.calendar_offseason"}
        if not aliases:
            missing.add("espn.parse_summary")
            missing.remove("espn.calendar_offseason")
        mapped = {k: plan["mapped"][k] for k in {*labels, *missing, *aliases}}
        coverage = dd._coverage(dict(mapped=mapped, replay_cases=subset, uncovered=missing), aliases)
        index = dd._fixture_index(ROOT, subset)
        meta = dict(mapped=mapped, uncovered=sorted(missing), coverage=coverage)
        if out == right:
            path = samples[1]["fixture"]
            index["renamed/" + path] = index.pop(path)
        else:
            # The base replays head-only cases too. They must not count as
            # captures that were already present in the base checkout.
            src = _checkout(tmp_path / "original", {}, replay_cases=subset, **meta)
            for fixture in index:
                (src / fixture).parent.mkdir(parents=True, exist_ok=True)
                (src / fixture).write_bytes((ROOT / fixture).read_bytes())
            checkout = _checkout(tmp_path / "candidate", {}, replay_cases=samples)
            monkeypatch.setattr(dd, "ROOT", checkout)
            joined = dd._plan_for(src, checkout)
            subset = joined["replay_cases"]
            assert len(subset) == 3
            meta["coverage_index"] = joined["coverage_index"]
            index = dd._fixture_index(ROOT, subset)
        dd.write_profile(out, {c["id"]: actual[c["id"]] for c in subset}, dict(meta, fixture_index=index))
    report = dd.diff_profiles(left, right)
    changes = report.reader_changes
    assert any("kbl.teams" in v for v in changes["Added gaps"])
    assert any("afl.competitions" in v for v in changes["Removed gaps"])
    assert any("retired → removed from registry" in v for v in changes["Removed gaps"])
    assert "espn.parse_summary" in changes["Alias changes"][0]
    assert any(samples[1]["fixture"] in v for v in changes["Removed captures"])
    assert any("renamed/" in v for v in changes["Added captures"])
    assert any("afl.competitions" in v for v in changes["Added captures"])
    assert all(t in dd.render(report, cap=None) for t in changes)


def test_changed_module_does_not_borrow_another_endpoints_replay(tmp_path):
    """One real capture compares, one is one-sided, and another has no capture."""
    plan = dd.build_plan(ROOT)
    labels = ("afl.competitions", "espn.summary")
    cases = [next(c for c in plan["replay_cases"] if c["parser"] == label) for label in labels]
    actual = dd.run_cases(cases, ROOT, ROOT)
    assert all(not item["error"] for item in actual.values())
    missing = "espn.calendar_offseason"
    mapped = {label: plan["mapped"][label] for label in (*labels, missing)}
    meta = {"mapped": mapped, "uncovered": [missing]}
    left, right = tmp_path / "base", tmp_path / "head"
    dd.write_profile(left, {cases[0]["id"]: actual[cases[0]["id"]]}, meta)
    dd.write_profile(right, actual, meta)
    paths = [target.partition(":")[0].replace(".", "/") + ".py" for target in mapped.values()]
    report = dd.diff_profiles(left, right)
    assert report.n_compared > 0
    assert report.compared_readers == {labels[0]}
    message = dd.render(report, cap=None, changed_files=paths)
    assert f"without a capture (1): `{missing}`" in message
    assert f"planned but without comparable frames (1): `{labels[1]}`" in message
    assert "planned but without comparable frames" not in dd.render(dd.diff_profiles(right, right), changed_files=paths)
