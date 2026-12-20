"""Contract for the narrow ESPN surface alongside the original PWHL loaders."""

from types import SimpleNamespace
from unittest.mock import patch

import pytest
import sportsdataverse
from sportsdataverse import pwhl
from sportsdataverse.pwhl import pwhl_analytics, pwhl_api, pwhl_espn_ext
from tools.codegen import sources


@pytest.mark.parametrize(
    ("short", "kwargs", "host_path", "endpoint", "params", "payload"),
    [
        (
            "scoreboard",
            {"dates": "20261217"},
            "site/v2",
            "scoreboard",
            {"dates": "20261217", "limit": 500},
            {"leagues": [{"name": "PWHL"}], "events": [{"id": "123"}]},
        ),
        (
            "summary",
            {"event_id": "123"},
            "site/v2",
            "summary",
            {"event": "123"},
            {"header": {"id": "123", "competitions": [{"id": "123"}]}, "plays": []},
        ),
        ("teams_site", {}, "site/v2", "teams", {"limit": 1000}, {"sports": [{"leagues": [{"teams": []}]}]}),
        ("standings", {"season": 2027}, "v2", "standings", {"season": 2027}, {"children": [{"standings": {}}]}),
    ],
)
def test_pwhl_espn_public_endpoint(short, kwargs, host_path, endpoint, params, payload):
    name = f"espn_pwhl_{short}"
    function = getattr(pwhl, name)
    assert name in pwhl.__all__
    assert getattr(sportsdataverse, name) is function is getattr(pwhl_espn_ext, name)
    response = SimpleNamespace(json=lambda: payload)
    with patch("sportsdataverse._codegen_runtime.download", return_value=response) as download:
        assert function(return_parsed=False, **kwargs) == payload
    assert (
        download.call_args.kwargs["url"] == f"https://site.api.espn.com/apis/{host_path}/sports/hockey/pwhl/{endpoint}"
    )
    assert download.call_args.kwargs["params"] == params


def test_pwhl_espn_adds_only_the_verified_endpoints():
    assert set(pwhl_espn_ext.__all__) == {
        "espn_pwhl_scoreboard",
        "espn_pwhl_summary",
        "espn_pwhl_teams_site",
        "espn_pwhl_standings",
    }


def test_pwhl_espn_keeps_hockeytech_names_and_source():
    assert pwhl.pwhl_pbp is pwhl_api.pwhl_pbp
    assert pwhl.pwhl_game_shifts is pwhl_analytics.pwhl_game_shifts
    assert sources.resolve("pwhl_pbp", pwhl_api.__name__).key == "hockeytech"
    assert sources.resolve("espn_pwhl_summary", pwhl_espn_ext.__name__, api="espn_site_v2").key == "espn"
