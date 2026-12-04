"""The cricket wrappers' example league is a cricket league ESPN serves, and the docs use it.

``leagues.yaml`` gave the cricket family the soccer slug ``eng.1``. Every cricket docstring example and
Valid URL then named ``/cricket/eng.1/``, which Site v2 answers with no data (scoreboard, news, player news)
or an empty table (standings) (checked live 2026-12-03). ESPN names cricket leagues by number; ``8048`` is the
IPL, the league of the recorded captures in ``tests/fixtures/espn/cricket/8048/`` (``README.md`` there).
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

import sportsdataverse.cricket.cricket_espn_ext as cricket
from tools.codegen import generate, spec

_FX = Path(__file__).resolve().parents[1] / "fixtures" / "espn" / "cricket" / "8048" / "site-v2"
_LEAGUE = next(lg for lg in spec.load_leagues(generate.ENDPOINTS / "leagues.yaml").leagues if lg.prefix == "cricket")


def _capture(name: str) -> dict:
    return json.loads((_FX / f"{name}.json").read_text(encoding="utf-8"))


def test_the_example_league_is_the_league_the_captures_were_recorded_for():
    assert _LEAGUE.league_param
    # ESPN's own payloads name the league: the scoreboard's league id and the summary header's.
    assert _capture("scoreboard")["leagues"][0]["id"] == _LEAGUE.league
    assert _capture("summary")["header"]["league"]["id"] == _LEAGUE.league


def test_every_cricket_example_names_the_example_league():
    src = Path(cricket.__file__).read_text(encoding="utf-8")
    n = len(re.findall(r"^def espn_cricket_\w+\(", src, flags=re.M))
    examples = re.findall(r"espn_cricket_\w+\(league='([^']*)'", src)
    urls = re.findall(r"Example URL: https://\S+/sports/cricket/(?:leagues/)?([^/?\s]+)", src)
    named = re.findall(r"``league`` is a required argument \(e\.g\. '([^']*)'\)", src)
    assert n > 100  # every wrapper, not a vacuous match
    assert len(examples) == len(urls) == len(named) == n
    assert set(examples) == set(urls) == set(named) == {_LEAGUE.league}


@pytest.mark.parametrize(
    ("fn_name", "kwargs", "capture", "path"),
    [
        ("espn_cricket_scoreboard", {}, "scoreboard", "apis/site/v2/sports/cricket/{league}/scoreboard"),
        ("espn_cricket_standings", {}, "standings", "apis/v2/sports/cricket/{league}/standings"),
        ("espn_cricket_summary", {"event_id": 1535465}, "summary", "apis/site/v2/sports/cricket/{league}/summary"),
    ],
)
def test_the_example_league_requests_and_parses(monkeypatch, fn_name, kwargs, capture, path):
    seen: dict = {}

    def fake_get(url, params=None, **_kw):
        seen["url"] = url
        return _capture(capture)

    monkeypatch.setattr(cricket, "_get", fake_get)
    out = getattr(cricket, fn_name)(league=_LEAGUE.league, **kwargs)
    assert seen["url"].endswith(path.format(league=_LEAGUE.league))
    frames = out.values() if isinstance(out, dict) else [out]
    assert sum(f.height for f in frames) > 0
