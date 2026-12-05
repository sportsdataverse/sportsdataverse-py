"""The cricket wrappers' example league is the league of the recorded captures, and the docs use it.

``leagues.yaml`` gave the cricket family the soccer slug ``eng.1``. Every cricket docstring example and
Valid URL then named ``/cricket/eng.1/``, which Site v2 answers with no data (scoreboard, news, player news)
or an empty table (standings) (checked live 2026-12-03). ESPN names cricket leagues by number; ``8048`` is the
IPL, the league of the recorded captures in ``tests/fixtures/espn/cricket/8048/`` (``README.md`` there).
Both tests compare against the league id ESPN's own payloads carry, so reverting the config fails them.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import sportsdataverse.cricket.cricket_espn_ext as cricket
from tools.codegen import generate, spec

_FX = Path(__file__).resolve().parents[1] / "fixtures" / "espn" / "cricket" / "8048" / "site-v2"


def _capture(name: str) -> dict:
    return json.loads((_FX / f"{name}.json").read_text(encoding="utf-8"))


# ESPN's own payloads name the league: the scoreboard's league id and the summary header's.
_RECORDED = _capture("scoreboard")["leagues"][0]["id"]


def test_the_example_league_is_the_league_the_captures_were_recorded_for():
    (lg,) = [lg for lg in spec.load_leagues(generate.ENDPOINTS / "leagues.yaml").leagues if lg.prefix == "cricket"]
    assert lg.league_param
    assert _capture("summary")["header"]["league"]["id"] == _RECORDED
    assert lg.league == _RECORDED


def test_every_cricket_example_names_the_recorded_league():
    src = Path(cricket.__file__).read_text(encoding="utf-8")
    n = len(re.findall(r"^def espn_cricket_\w+\(", src, flags=re.M))
    examples = re.findall(r"espn_cricket_\w+\(league='([^']*)'", src)
    urls = re.findall(r"Example URL: https://\S+/sports/cricket/(?:leagues/)?([^/?\s]+)", src)
    named = re.findall(r"^\s+league: ESPN league slug, e\.g\. '([^']*)' \(required", src, flags=re.M)
    assert n > 100  # every wrapper, not a vacuous match
    assert len(examples) == len(urls) == len(named) == n
    assert set(examples) == set(urls) == set(named) == {_RECORDED}
