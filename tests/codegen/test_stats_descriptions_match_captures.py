"""The scale, format and dtype a stats description states are the ones in the committed capture.

A returns table is read before the data is, so "0 to 1" on a 0-100 column sends a reader wrong. Every hand-written
description of the nba_stats / wnba_stats / nbagl_stats tables is held to the endpoint's committed real capture.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import polars as pl
import pytest
import yaml

from sportsdataverse.nba.nba_stats_parsers import parse_nba_stats_result_sets
from tools.codegen import generate

ROOT = Path(__file__).resolve().parents[2]
SHARE = re.compile(r"\b0(?: to |-)1\b(?!\d)")
PERCENT = re.compile(r"\b0(?: to |-)100\b|percentage points")


def _conflicts(text: str, col) -> list[str]:
    """What ``text`` states about ``col`` (a polars Series with values) that its values contradict."""
    out = []
    if col.dtype.is_numeric():
        lo, hi = col.min(), col.max()
        share, percent = SHARE.search(text), PERCENT.search(text)
        if share and not percent and (lo < 0 or hi > 1):
            out.append(f"0 to 1, but {lo} to {hi}")
        if percent and not share and 0 < hi <= 1 and lo >= 0:
            out.append(f"0 to 100, but {lo} to {hi}")
        if re.search(r"\bas text\b", text):
            out.append(f"text, but {col.dtype}")
    if "MM:SS" in text and not any(":" in str(v) for v in col):
        out.append("MM:SS, but no value has a colon")
    return out


@pytest.mark.parametrize(
    ("stem", "league", "least"), [("nba_stats", "nba", 3), ("wnba_stats", "wnba", 4), ("nbagl_stats", "nbagl", 536)]
)
def test_stated_scales_hold_in_the_captures(stem, league, least):
    checked, wrong = 0, []
    for path in sorted((ROOT / f"tests/fixtures/{stem}/endpoints").glob("*.json")):
        doc = yaml.safe_load((ROOT / f"tools/codegen/schemas/native/{stem}/{path.stem}.yaml").read_text("utf-8"))
        stored = {
            (b.get("section") or "", c["name"])
            for b in doc.get("frames") or [doc]
            for c in b.get("columns") or []
            if (c.get("description") or "").strip()
        }
        parsed = parse_nba_stats_result_sets(json.loads(path.read_text(encoding="utf-8")))
        for sec, frame in (parsed if isinstance(parsed, dict) else {"": parsed}).items():
            for name in frame.columns:
                keys = ([f"{sec}.{name}"] if sec else []) + [name]
                text = next((t for k in keys if (t := generate._manual_col_desc(path.stem, k, league))), "")
                col = frame[name].drop_nulls()
                if not text or (sec, name) in stored or col.is_empty():
                    continue
                checked += bool(SHARE.search(text) or PERCENT.search(text) or "MM:SS" in text)
                wrong += [(path.stem, sec, name, w) for w in _conflicts(text, col)]
    assert not wrong
    assert checked >= least


def test_a_wrong_scale_is_caught():
    assert _conflicts("Share of shots made, 0 to 1.", pl.Series([12.5, 48.0]))
    assert _conflicts("Share of shots made, on a 0 to 100 scale.", pl.Series([0.125, 0.48]))
    assert _conflicts("Minutes played, as MM:SS.", pl.Series([12.5]))
    assert _conflicts("Rank, as text.", pl.Series([1, 2]))
    assert not _conflicts("Share of shots made, 0 to 1.", pl.Series([0.125, 0.48]))
