"""The metric registry (``sportsdataverse.registry``): the packaged yaml, the resolver and the TS render."""

from __future__ import annotations

import hashlib
import importlib.resources
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from sportsdataverse import registry
from sportsdataverse.registry import FORMATS, KEYS, POLARITIES, load_metric_registry, render_ts, resolve

# Game on Paper's SDV_BASE_METRIC_TITLES (astro/src/utils/constants.ts), vendored
# verbatim: every key needs an entry whose label is this title.
GOP_BASE_METRIC_TITLES = {
    "pass_rate": "Pass Rate",
    "xpass_rate": "Expected Pass Rate",
    "pass_oe": "Pass Rate Over Expected",
    "neutral_pass_rate": "Neutral Pass Rate",
    "neutral_xpass_rate": "Neutral Expected Pass Rate",
    "neutral_pass_oe": "Neutral Pass Rate Over Expected",
    "series_conv": "Series Conversion Rate",
    "fourth_decisions": "Fourth Down Decisions",
    "fourth_go_rate": "Fourth Down Go Rate",
    "fourth_go_expected": "Model Fourth Down Go Rate",
    "fourth_go_over_expected": "Fourth Down Go Rate Over Expected",
    "fourth_go_boost": "Average Fourth Down Boost",
    "fourth_go_when_recommended": "Went For It When Recommended",
    "luck_fumble_rec_pct": "Fumble Recovery Rate",
    "luck_opp_fg_pct": "Opponent Field Goal Percentage",
    "plays": "Total Plays",
    "playsgame": "Plays/Game",
    "passrate": "Pass %",
    "rushrate": "Rush %",
    "havoc": "Havoc %",
    "explosive": "Explosive %",
    "TEPA": "Total EPA",
    "EPAplay": "EPA/Play",
    "EPAdrive": "EPA/Drive",
    "EPAgame": "EPA/Game",
    "yards": "Total Yards",
    "yardsplay": "Yards/Play",
    "yardsgame": "Yards/Game",
    "play_stuffed": "Stuffed %",
    "drives": "Total Drives",
    "drivesgame": "Drives/Game",
    "yardsdrive": "Yards/Drive",
    "playsdrive": "Plays/Drive",
    "success": "Success %",
    "red_zone_success": "Red Zone SR%",
    "third_down_success": "3rd Down SR%",
    "third_down_distance": "Avg Distance (3rd)",
    "late_down_success": "Late Down SR%",
    "early_down_EPA": "Early Down EPA/Play",
    "start_position": "Starting Field Position",
    "nonExplosiveEpaPerPlay": "Non-Expl EPA/Play",
    "line_yards": "Line Yards/Rush",
    "opportunity_rate": "Rush Opp %",
    "total_available_yards": "Total Available Yards",
    "total_gained_yards": "Total Gained Yards",
    "available_yards_pct": "Available Yards %",
    "adj_epa": "Adj EPA/Play",
    "strength_faced": "Strength Faced",
    "EPAdropback": "EPA/Dropback",
    "EPArush": "EPA/Rush",
}


@pytest.fixture(scope="module")
def entries() -> list[dict]:
    return load_metric_registry()


def test_every_entry_has_the_ten_keys_and_valid_enums(entries):
    assert len(GOP_BASE_METRIC_TITLES) == 50
    assert entries
    for e in entries:
        assert tuple(e) == KEYS, e["key"]
        assert e["polarity"] in POLARITIES
        assert e["format"] in FORMATS
    keys = [e["key"] for e in entries]
    assert len(keys) == len(set(keys))


def test_the_reader_agrees_with_pyyaml_on_the_packaged_file(entries):
    """PyYAML is dev-only; the strict reader is the shipped path and PyYAML its oracle."""
    assert entries == yaml.safe_load(registry.PATH.read_text(encoding="utf-8"))


def test_a_construct_the_reader_was_not_written_for_raises():
    with pytest.raises(ValueError):
        registry.parse("key: EPAplay\n")  # no entry opener
    with pytest.raises(ValueError):
        registry.parse("- key: EPAplay\n      deep: x\n")  # six-space row outside a block


def test_a_duplicated_field_within_an_entry_raises():
    with pytest.raises(ValueError, match="duplicate field 'label'"):
        registry.parse("- key: EPAplay\n  label: a\n  label: b\n")
    with pytest.raises(ValueError, match="duplicate field 'total'"):
        registry.parse("- key: EPAplay\n  variants:\n    total: TEPA\n    total: TEPA\n")


def test_a_value_pyyaml_would_read_as_a_comment_raises():
    """``label: #x`` is null to PyYAML; the reader must not silently keep the string."""
    with pytest.raises(ValueError, match="not a plain scalar"):
        registry.parse("- key: EPAplay\n  label: #x\n")
    assert yaml.safe_load("- key: EPAplay\n  label: #x\n") == [{"key": "EPAplay", "label": None}]


def test_every_packaged_identifier_round_trips_in_order(entries):
    assert list(registry._index()) == [e["key"] for e in entries]
    for entry in entries:
        key = entry["key"]
        # a table's own entry answers with the column's name, ``passing.comp`` with ``comp``
        assert resolve(key)["key"] == key.rpartition(".")[2]
        for suffix in registry._SUFFIXES:
            assert registry._split(key + suffix) == (key, None, None, suffix)


def test_validation_preserves_duplicate_and_reference_diagnostics(entries):
    first = entries[0]
    with pytest.raises(ValueError) as duplicate:
        registry._validate([*entries, first])
    assert str(duplicate.value) == f"metrics.yaml: duplicate key {first['key']!r}"
    # Remove a real variant target and retain the first referring entry.
    source = next(e for e in entries if set(e["variants"].values()) - {e["key"]})
    missing = next(k for k in source["variants"].values() if k != source["key"])
    with pytest.raises(ValueError) as unknown:
        registry._validate([source, *(e for e in entries if e["key"] not in (source["key"], missing))])
    assert str(unknown.value) == f"metrics.yaml entry {source['key']!r}: variants name unknown metrics {[missing]}"


def test_resolve_splits_side_phase_and_suffix():
    r = resolve("EPAplay_off_pass_rank")
    assert (r["key"], r["side"], r["phase"], r["suffix"], r["polarity"]) == (
        "EPAplay",
        "off",
        "pass",
        "_rank",
        "higher",
    )
    assert resolve("EPAplay_n")["suffix"] == "_n"
    assert resolve("EPAplay_pos_pct")["suffix"] == "_pos_pct"
    assert resolve("not_a_metric") is None
    assert resolve("EPAplay")["side"] is None


def test_the_passing_table_columns_resolve():
    """cfb.passing and nfl.passing carry comppct (0-1), passing_td and pass_int; only nfl.passing has cpoe (pct pts)."""
    got = {
        c: (resolve(c)["key"], resolve(c)["format"], resolve(c)["polarity"])
        for c in ("comppct", "cpoe", "passing_td", "pass_int_rank")
    }
    assert got == {
        "comppct": ("comppct", "pct1", "higher"),
        "cpoe": ("cpoe", "num1", "higher"),
        "passing_td": ("passing_td", "int", "higher"),
        "pass_int_rank": ("pass_int", "int", "lower"),
    }


@pytest.fixture(scope="module")
def published():
    """Column names of the published 2025 passing and receiving files, and three passers of each (see its README)."""
    path = Path(__file__).parent / "fixtures" / "registry" / "espn_passing_receiving_2025.json"
    return json.loads(path.read_text(encoding="utf-8"))


def test_a_column_two_tables_share_resolves_to_the_table_s_own_meaning(published):
    def shown(table, column):
        assert column in published[table]["columns"]
        r = resolve(column, table)
        return r["key"], r["label"], r["qualifier"]

    for league in ("cfb", "nfl"):
        assert shown(f"{league}.passing", "comp") == ("comp", "Completions", "dropbacks")
        assert shown(f"{league}.receiving", "comp") == ("comp", "Catches", "targets")
        assert shown(f"{league}.passing", "passing_td") == ("passing_td", "Passing TDs", "dropbacks")
        assert shown(f"{league}.receiving", "passing_td") == ("passing_td", "Receiving TDs", "targets")
        assert shown(f"{league}.receiving", "passing_td_rank")[1] == "Receiving TDs"
    # the table alone, no table, and a table with no entry of its own
    assert resolve("comp", "passing")["label"] == "Completions"
    assert resolve("comp")["label"] == resolve("comp", "")["label"] == resolve("comp", "cfb.team")["label"] == "Catches"
    assert resolve("passing_td")["label"] == "Passing TDs"
    # naming a table never changes a column that means the same everywhere
    for table, file in published.items():
        for column in file["columns"]:
            if registry._split(column) == registry._split(column, table):
                assert resolve(column) == resolve(column, table)


def test_att_leaves_interceptions_out_in_college_only(published):
    """The published rows settle what ``att`` counts: ``comppct`` divides by every pass thrown."""
    for row in published["cfb.passing"]["rows"]:
        assert row["comppct"] == pytest.approx(row["comp"] / (row["att"] + row["pass_int"]), abs=1e-12)
    for row in published["nfl.passing"]["rows"]:
        assert row["comppct"] == pytest.approx(row["comp"] / row["att"], abs=1e-12)
    assert resolve("att", "cfb.passing")["axis"] == "Attempts without interceptions"
    assert resolve("att", "nfl.passing")["axis"] == resolve("att")["axis"] == "Pass attempts"
    college = resolve("att", "cfb.passing")
    assert (college["label"], college["short"]) == ("Attempts (no INT)", "Att (no INT)")
    assert resolve("att", "nfl.passing")["label"] == resolve("att")["label"] == "Attempts"
    # a bare table name says nothing of the league, so it cannot give the college meaning
    assert resolve("att", "passing") == resolve("att")
    # volume: the leader threw the most
    assert {resolve("att", t)["polarity"] for t in (None, "cfb.passing", "nfl.passing")} == {"higher"}


@pytest.mark.parametrize("league", ["cfb", "nfl"])
def test_a_release_s_name_is_read_as_its_table(published, league):
    for kind in ("passing", "receiving"):
        table = f"{league}.{kind}"
        for name in (f"espn_{league}_{kind}", f"{league}_{kind}"):
            for column in published[table]["columns"]:
                assert resolve(column, name) == resolve(column, table), (column, name)
    assert resolve("comp", f"{league}_passing")["label"] == "Completions"
    # a release with no entries of its own still falls back to the general one
    assert resolve("comp", f"espn_{league}_team_summaries") == resolve("comp")


def test_detmer_and_sacked_resolve_the_way_the_producer_ranks_them(published):
    for table in ("cfb.passing", "nfl.passing"):
        rows = published[table]["rows"]
        for row in rows:
            yards, games, td, ints = row["yards"], row["games"], row["passing_td"], row["pass_int"]
            detmer = yards / (400 * games) * (td + ints) / (1 + abs(td - ints))
            per_game = yards / (400 * games) * ((td + ints) / games) / (1 + abs(td - ints) / games)
            assert (row["detmer"], row["detmergame"]) == pytest.approx((detmer, per_game), abs=1e-12)
        by_detmer = sorted(rows, key=lambda r: r["detmer_rank"])
        assert [r["detmer"] for r in by_detmer] == sorted((r["detmer"] for r in rows), reverse=True)
        by_sacks = sorted(rows, key=lambda r: r["sacked_rank"])
        assert [r["sacked"] for r in by_sacks] == sorted(r["sacked"] for r in rows)
        got = {c: resolve(c, table) for c in ("detmer_rank", "detmergame_rank", "sacked_rank")}
        assert {c: (r["key"], r["format"], r["polarity"]) for c, r in got.items()} == {
            "detmer_rank": ("detmer", "num2", "higher"),
            "detmergame_rank": ("detmergame", "num2", "higher"),
            "sacked_rank": ("sacked", "int", "lower"),
        }


def test_a_table_s_entry_needs_a_general_one(entries):
    for key in ("passing.not_a_metric", ".comp"):
        with pytest.raises(ValueError, match="needs a general one"):
            registry._validate([*entries, _entry(key)])


def test_def_flips_polarity_and_a_margin_is_always_higher():
    assert resolve("third_down_distance_def")["polarity"] == "higher"
    assert resolve("havoc_off")["polarity"] == "lower"
    assert resolve("havoc_def")["polarity"] == "higher"
    # every producer margin is good-minus-bad (havoc_margin = def - off)
    assert resolve("havoc_margin")["polarity"] == "higher"
    assert resolve("EPAplay_margin_rush_rank")["polarity"] == "higher"


def test_the_adjusted_columns_prefix_and_infix_spellings_resolve():
    assert resolve("adj_def_epa")["polarity"] == "lower"
    assert resolve("adj_off_epa_rank")["side"] == "off"
    assert resolve("net_adj_epa")["side"] == "margin"
    assert resolve("def_strength_faced_rank")["side"] == "def"
    # the prefix spelling is the adjusted family's alone: no other base takes it
    assert resolve("def_pass_rate") is None
    assert resolve("off_success") is None
    assert resolve("net_success") is None
    # a base key that itself ends in a suffix token still resolves
    assert resolve("available_yards_pct")["key"] == "available_yards_pct"
    assert resolve("available_yards_pct_off_pct")["suffix"] == "_pct"


def _entry(key: str, **over) -> dict:
    base = dict(zip(KEYS, (key, key, key, key, "num2", "higher", "efficiency", None, None, {})))
    return {**base, **over}


def test_an_exact_key_wins_over_a_peeled_suffix(monkeypatch):
    """A registered ``X_pct`` is its own entry, never ``X`` + ``_pct``."""
    monkeypatch.setattr(registry, "_index", lambda: {"X": _entry("X"), "X_pct": _entry("X_pct", polarity="lower")})
    assert (resolve("X_pct")["key"], resolve("X_pct")["suffix"]) == ("X_pct", None)
    assert (resolve("X_pct_def")["key"], resolve("X_pct_def")["polarity"]) == ("X_pct", "higher")
    assert (resolve("X_pct_pct")["key"], resolve("X_pct_pct")["suffix"]) == ("X_pct", "_pct")
    assert (resolve("X_rank")["key"], resolve("X_rank")["suffix"]) == ("X", "_rank")


def test_a_phase_rewrites_the_label_and_short():
    assert resolve("EPAplay_off_pass")["short"] == "EPA/DB"
    assert resolve("EPAplay_def_rush")["label"] == "EPA/Rush"
    assert resolve("success_off_pass")["short"] == "Pass SR%"
    assert resolve("passrate_off_pass")["label"] == "Pass %"  # already names the phase
    assert resolve("plays_off_rush")["label"] == "Total Rushes"


def test_resolve_returns_copies(entries):
    resolve("EPAplay")["variants"]["total"] = "x"
    assert resolve("EPAplay")["variants"]["total"] == "TEPA"


def test_every_gop_base_metric_title_is_the_entry_s_label(entries):
    labels = {e["key"]: e["label"] for e in entries}
    assert {k: labels.get(k) for k in GOP_BASE_METRIC_TITLES} == GOP_BASE_METRIC_TITLES


def test_render_ts_is_deterministic_and_headed(entries):
    first, second = render_ts(entries, target="gop"), render_ts(entries, target="gop")
    assert first == second
    assert first.startswith("// generated by sportsdataverse.registry\n")
    assert "export const METRICS" in first
    assert "export function resolveMetric" in first
    head, body = first.split("\n", 3)[:3], first.split("\n", 3)[3]
    assert head[2] == f"// sha256: {hashlib.sha256(body.encode('utf-8')).hexdigest()}"
    assert render_ts(entries, target="web") != first  # indent differs, shape does not
    assert "    key: string;" in first and "  key: string;" in render_ts(entries, target="web")
    assert "covers the body" in head[1]  # the consumer verifies the body, not the file
    with pytest.raises(ValueError, match="target"):
        render_ts(entries, target="astro")  # type: ignore[arg-type]


def test_the_ts_keeps_a_table_s_entry_out_of_metrics(entries):
    """Consumers build pickers from METRICS and use each key as a column, so only column names go in it."""
    ts = render_ts(entries, target="web")
    general, own = ts.split("export const TABLE_METRICS", 1)
    assert '  "comp": {' in general and '"passing.comp"' not in general.split("export const METRICS", 1)[1]
    assert '  "passing.comp": {' in own and '  "cfb.passing.att": {' in own


def test_the_ts_resolver_answers_as_resolve_does(entries, published, tmp_path):
    """Run the rendered module and compare it with ``resolve`` on every published column, with and without its table."""
    node = shutil.which("node")
    probe = [node, "-p", "process.features.typescript"]
    if not node or subprocess.run(probe, capture_output=True, text=True).stdout.strip() not in ("strip", "transform"):
        pytest.skip("needs a node that runs TypeScript (22.18 or newer)")
    cases = [[c, t] for table, file in published.items() for c in file["columns"] for t in (None, table)]
    cases += [
        [c, name]
        for c in ("comp", "att", "att_rank", "passing_td", "EPAplay")
        for league in ("cfb", "nfl")
        for name in (f"espn_{league}_passing", f"{league}_passing", f"{league}_receiving", "passing", "")
    ]
    cases += [[c, None] for c in ("EPAplay_def_rush_rank", "havoc_margin", "net_adj_epa", "adj_def_epa", "nope")]
    (tmp_path / "registry.ts").write_text(render_ts(entries, target="gop"), encoding="utf-8")
    (tmp_path / "cases.json").write_text(json.dumps(cases), encoding="utf-8")
    (tmp_path / "run.mts").write_text(
        'import { readFileSync } from "node:fs";\nimport { resolveMetric } from "./registry.ts";\n'
        'const cases = JSON.parse(readFileSync(new URL("cases.json", import.meta.url), "utf8"));\n'
        "console.log(JSON.stringify(cases.map(([c, t]) => resolveMetric(c, t ?? undefined))));\n",
        encoding="utf-8",
    )
    run = subprocess.run([node, str(tmp_path / "run.mts")], capture_output=True, text=True, encoding="utf-8")
    assert run.returncode == 0, run.stderr
    expected = [resolve(c, t) for c, t in cases]
    # the TypeScript leaves an absent side, phase or suffix out
    parts = ("side", "phase", "suffix")
    bare = [r and {k: v for k, v in r.items() if k not in parts or v is not None} for r in expected]
    assert json.loads(run.stdout) == bare


def test_the_cli_writes_the_same_module(entries):
    out = subprocess.run(
        [sys.executable, "-m", "sportsdataverse.registry", "--ts", "--target", "web"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    assert out == render_ts(entries, target="web")


def test_main_takes_target_with_or_without_ts(entries, capsys):
    from sportsdataverse.registry.__main__ import main

    assert main(["--target", "gop"]) == 0
    without = capsys.readouterr().out
    assert main(["--ts", "--target", "gop"]) == 0
    assert capsys.readouterr().out == without == render_ts(entries, target="gop")
    with pytest.raises(SystemExit):
        main(["--ts"])  # --target is required


def test_the_wheel_includes_the_yaml():
    assert importlib.resources.files("sportsdataverse.registry").joinpath("metrics.yaml").is_file()
