"""Replay captured Cricsheet events at delivery, innings, and archive boundaries."""

import io
import json
import zipfile
from pathlib import Path
from types import SimpleNamespace

import polars as pl

from sportsdataverse.cricket import cricsheet_runtime
from sportsdataverse.cricket.cricket_win_prob import cricket_win_probability
from sportsdataverse.cricket.cricsheet_parsers import parse_cricsheet_deliveries, parse_cricsheet_wickets

FIXTURES = Path(__file__).parents[1] / "fixtures/cricsheet"


def test_wickets_retain_nested_players_including_substitutes_and_shared_deliveries():
    raw = json.loads((FIXTURES / "wickets.json").read_text(encoding="utf-8"))
    expected = []
    for match in raw["items"]:
        ids = match["info"]["registry"]["people"]
        for innings, period in enumerate(match["innings"], 1):
            for over in period["overs"]:
                for delivery, ball in enumerate(over["deliveries"], 1):
                    for wicket in ball.get("wickets", []):
                        fielders = wicket.get("fielders", [])
                        names = [f["name"] for f in fielders if f.get("name")]
                        out = wicket["player_out"]
                        expected.append(
                            (
                                int(match["match_id"]),
                                innings,
                                over["over"],
                                delivery,
                                out,
                                ids.get(out),
                                names,
                                [ids.get(name) for name in names],
                                any(f.get("substitute") for f in fielders),
                            )
                        )
    assert len(expected) == 9
    assert (
        parse_cricsheet_wickets(raw)
        .select(
            "match_id",
            "innings",
            "over",
            "delivery",
            "player_out",
            "player_out_id",
            "fielders",
            "fielder_ids",
            "substitute_fielder",
        )
        .rows()
        == expected
    )


def test_archive_keeps_only_the_current_url_until_expiry(monkeypatch):
    archives = {}
    for name in ("innings", "wickets"):
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.write(FIXTURES / f"{name}.json", f"{name}.json")
        archives[(FIXTURES / f"{name}.json").as_uri()] = buffer.getvalue()
    first, second = archives
    calls = []
    now = 0.0

    def fetch(url):
        calls.append(url)
        return SimpleNamespace(content=archives[url])

    monkeypatch.setattr(cricsheet_runtime, "_fetch", fetch)
    monkeypatch.setattr(cricsheet_runtime, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(cricsheet_runtime, "_kept", None)
    for url in (first, first, second, first):
        assert cricsheet_runtime._archive(url) == archives[url]
    now = cricsheet_runtime.KEEP_SECONDS - 1
    assert cricsheet_runtime._archive(first) == archives[first]
    assert calls == [first, second, first]
    now = cricsheet_runtime.KEEP_SECONDS
    assert cricsheet_runtime._archive(first) == archives[first]
    assert calls == [first, second, first, first]


def test_regulation_chase_uses_legal_balls_even_in_a_super_over_match():
    raw = json.loads((FIXTURES / "innings.json").read_text(encoding="utf-8"))
    match = next(m for m in raw["items"] if int(m["match_id"]) == 1543984)
    chase = match["innings"][1]
    target = chase["target"]["runs"]
    total = chase["target"]["overs"] * match["info"]["balls_per_over"]
    expected = []
    runs = balls = 0
    for over in chase["overs"]:
        for delivery in over["deliveries"]:
            balls += not ({"wides", "noballs"} & delivery.get("extras", {}).keys())
            runs += delivery["runs"]["total"]
            expected.append((total - balls, target - runs, (total - balls) // 6))
    assert len(expected) > total and expected[-1] == (0, 1, 0)
    state = (
        parse_cricsheet_deliveries(raw)
        .filter((pl.col("match_id") == 1543984) & (pl.col("innings") == 2))
        .select(
            event_id=pl.col("match_id").cast(pl.String),
            innings_number="innings",
            batting_team_id="batting_team",
            runs="innings_runs",
            wickets="innings_wickets",
            balls_bowled="innings_balls",
            balls_total=pl.lit(total),
            target=pl.lit(target),
            fmt=pl.lit(match["info"]["match_type"].lower()),
        )
    )
    result = cricket_win_probability(state)
    assert (
        result.select(
            pl.col("balls_total") - pl.col("balls_bowled"), pl.col("target") - pl.col("runs"), "overs_left"
        ).rows()
        == expected
    )
    assert result["win_prob"][-1] == 0.0  # The regulation chase did not reach 134.
