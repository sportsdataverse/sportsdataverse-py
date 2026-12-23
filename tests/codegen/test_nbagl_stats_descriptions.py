"""The G League stats descriptions say what the committed captures show."""

import functools

import pytest
import yaml

from tools.codegen import gen_nbagl_stats_descriptions as gen
from tools.codegen import generate

_frames = functools.lru_cache(maxsize=None)(gen._frames)


@functools.lru_cache(maxsize=1)
def _written() -> dict:
    """Every blank G League cell with its own text, ``{(schema, section, column): text}``."""
    out = {}
    for path in sorted((gen._ROOT / "tools/codegen/schemas" / gen.BUCKET).glob("*.yaml")):
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        own = generate._manual_col_descs().get(f"{path.stem}/nbagl") or {}
        for block in doc.get("frames") or [doc]:
            sec = block.get("section") or ""
            for c in block.get("columns") or []:
                text = own.get(f"{sec}.{c['name']}") or own.get(c["name"])
                if text and not (c.get("description") or "").strip():
                    out[(path.stem, sec, c["name"])] = text
    return out


def test_committed_text_is_what_the_generator_writes():
    rows = [{"schema": s, "section": sec, "col": col} for s, sec, col in _written()]
    out, skipped = gen.compose(rows)
    # The rest have no rule here: they were written one by one from the captures and sit in the same blocks.
    assert (len(rows) - sum(skipped.values()), sum(skipped.values())) == (3798, 452)
    committed = generate._manual_col_descs()
    assert {k: {c: committed[k].get(c) for c in out[k]} for k in out} == out


def test_team_game_log_record_is_a_running_total():
    # MAR 30 is one row above MAR 29: the record moved by that one game, so it is not a per-game flag.
    later, earlier = _frames("teamgamelog")[""].head(2).to_dicts()
    assert (later["wl"], later["w"] - earlier["w"], later["l"] - earlier["l"]) == ("W", 1, 0)
    assert "in the season so far" in _written()[("teamgamelog", "", "w")]


@pytest.mark.parametrize(
    ("schema", "section", "city"), [("boxscoreadvancedv2", "TeamStats", False), ("leaguedashteamstats", "", True)]
)
def test_team_name_text_matches_the_captured_names(schema, section, city):
    names = _frames(schema)[section]["team_name"].to_list()
    assert any(" " in n for n in names) is city
    assert ("city included" in _written()[(schema, section, "team_name")]) is city


def test_share_columns_run_from_zero_to_one():
    checked = 0
    for (s, sec, col), text in _written().items():
        fr = _frames(s).get(sec)
        if col in gen.SHARES and fr is not None and fr[col].dtype.is_numeric() and fr[col].is_not_null().any():
            assert "0 to 1" in text and 0 <= fr[col].min() and fr[col].max() <= 1, (s, sec, col)
            checked += 1
    assert checked > 200


def test_minutes_text_names_the_captured_format():
    # franchiseleaderswrank reports decimal averages and the hustle capture is one placeholder row of zeros.
    clock = set()
    for (s, sec, col), text in _written().items():
        fr = _frames(s).get(sec)
        if col not in ("min", "minutes") or fr is None or fr[col].drop_nulls().is_empty():
            continue
        assert ("MM:SS" in text) is all(":" in str(v) for v in fr[col].drop_nulls()), (s, sec, col)
        clock.add("MM:SS" in text)
    assert clock == {True, False}


def test_people_who_are_not_players_are_not_called_players():
    texts = {k: t for k, t in _written().items() if k[1] in ("Officials", "Coaches") and k[2] != "team_id"}
    assert {k[1] for k in texts} == {"Officials", "Coaches"}
    assert not [k for k, t in texts.items() if "layer" in t]
