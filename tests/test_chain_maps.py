"""Chain maps over real released games, one from an early season and one from a late season per league.

Provenance and the finals behind the literals here: tests/fixtures/chain_maps/README.md.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.analytics import chain_maps as cm
from sportsdataverse.mlb.mlb_run_expectancy import mlb_base_out_transitions, mlb_markov_run_expectancy

FIX = Path(__file__).parent / "fixtures" / "chain_maps"
LABELS = {"season": "s", "provider": "p", "producer": "q"}


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"{name}.parquet")


LEAGUES = {
    "nba": lambda: cm.nba_chain_steps(_read("nba_pbp"), _read("nba_poss")),
    "wnba": lambda: cm.nba_chain_steps(_read("wnba_pbp"), _read("wnba_poss")),
    "mbb": lambda: cm.ncaa_basketball_chain_steps(_read("mbb_pbp"), "mbb"),
    "wbb": lambda: cm.ncaa_basketball_chain_steps(_read("wbb_pbp"), "wbb"),
    "nfl": lambda: cm.football_chain_steps(_read("nfl_pbp"), "nfl"),
    "cfb": lambda: cm.football_chain_steps(_read("cfb_pbp"), "cfb"),
    "nhl": lambda: cm.nhl_chain_steps(_read("nhl_pbp")),
    "mlb": lambda: cm.mlb_inning_chain_steps(_read("mlb_pbp")),
}
#: game -> (units on the chain, both teams' final scores added together)
FINALS = {
    "nba": {"0029600001": (191, 205), "0022500001": (222, 249)},
    "wnba": {"1029700001": (162, 124), "1022600001": (174, 181)},
    "mbb": {"1733866": (119, 113), "6388769": (133, 164)},
    "wbb": {"805021": (191, 142), "6387146": (138, 133)},
    "nfl": {"230904028": (19, 29), "401772510": (16, 44)},
    "cfb": {"282410024": (26, 64), "401752665": (20, 48)},
    "nhl": {"2011020001": (48, 3), "2025020001": (70, 5)},
    "mlb": {"208913": (17, 15), "822678": (17, 8)},
}


@pytest.fixture(scope="module")
def steps() -> dict[str, pl.DataFrame]:
    return {k: f() for k, f in LEAGUES.items()}


@pytest.mark.parametrize("league", LEAGUES)
def test_every_game_rebuilds_its_final_score(steps, league):
    finals = pl.DataFrame({"game_id": list(FINALS[league]), "final_points": [p for _, p in FINALS[league].values()]})
    out = cm.chain_game_check(steps[league], finals)
    assert {r["game_id"]: r["units"] for r in out.to_dicts()} == {g: u for g, (u, _) in FINALS[league].items()}
    assert out["gap"].to_list() == [0.0, 0.0]


@pytest.mark.parametrize("league", LEAGUES)
def test_table_is_a_closed_chain(steps, league):
    s = steps[league]
    out = cm.chain_transitions(s, league=league, **LABELS)
    assert out.schema == pl.Schema(cm.TRANSITION_SCHEMA)
    assert out.group_by("node").agg(pl.col("share").sum())["share"].to_list() == pytest.approx(
        [1.0] * out["node"].n_unique()
    )
    starts = cm.chain_starts(s)
    units = s["unit"].drop_nulls().n_unique()
    assert starts["n"].sum() == starts["units"][0] == units
    assert out.filter(pl.col("next_node").str.starts_with(cm.END))["n"].sum() == units
    # flow in (starts plus arrivals) equals visits at every node
    came = pl.concat([starts.select("node", "n"), out.select(pl.col("next_node").alias("node"), "n")])
    flow = came.group_by("node").agg(pl.col("n").sum()).join(out.select("node", "node_visits").unique(), on="node")
    assert flow["n"].to_list() == flow["node_visits"].to_list()
    # the solved values, weighted by where units start, give back the observed points per unit
    worth = starts.join(out.select("node", "value_chain").unique(), on="node")
    assert (worth["share"] * worth["value_chain"]).sum() == pytest.approx(starts["points_per_unit"][0])


@pytest.mark.parametrize("league", LEAGUES)
def test_splits_partition_the_units(steps, league):
    s = steps[league]
    for by in [c for c in s.columns if c not in cm.STEP_SCHEMA]:
        starts = cm.chain_starts(s, by)
        assert starts["n"].sum() == s["unit"].drop_nulls().n_unique(), by
        out = cm.chain_transitions(s, by=by, league=league, **LABELS)
        assert out["n"].sum() == s["unit"].is_not_null().sum(), by
        assert out["value_chain"].null_count() == (out.height if by == "distance_at_snap" else 0), by


def test_basketball_steps_match_the_raw_rows(steps):
    p, q = _read("nba_pbp"), _read("nba_poss")
    s = steps["nba"]
    shots = p.filter(pl.col("event_type").is_in(["made_shot", "missed_shot"]))
    assert s.filter(pl.col("node") == "Three").height == shots.filter(pl.col("shot_value") == 3).height
    assert s.filter(pl.col("node").is_in(["Three", "Rim shot", "Midrange"])).height == shots.height
    assert s["unit"].drop_nulls().n_unique() == q["count_as_possession"].sum()
    # four of these are shot-clock turnovers, which carry team_id 0
    turnovers = p.filter(pl.col("event_type") == "turnover")
    assert turnovers.filter(pl.col("team_id") == 0).height == 4
    assert (
        s.filter(pl.col("edge").str.starts_with("turnover") & pl.col("unit").is_not_null()).height == turnovers.height
    )


def test_football_nodes_and_endings(steps):
    raw, s = _read("nfl_pbp"), steps["nfl"]
    ends = dict(s.filter(pl.col("next_node").str.starts_with(cm.END)).group_by("next_node").len().rows())
    assert ends["END:Punt"] == raw.filter(pl.col("type.text").str.contains("Punt")).height
    assert ends["END:Field goal"] == raw.filter(pl.col("type.text") == "Field Goal Good").height
    fine = cm.football_chain_steps(raw, "nfl", nodes="distance_zone")
    coarse = cm.football_chain_steps(raw, "nfl", nodes="distance")
    assert fine.height == coarse.height == s.height
    assert "1st and long, own end" in fine["node"].to_list() and "1st and long" in coarse["node"].to_list()


def test_mlb_inning_values_are_the_run_expectancy(steps):
    names = {"inning": "about_inning", "half_inning": "about_half_inning", "at_bat_index": "about_at_bat_index"}
    names |= {"outs": "count_outs", "home_score": "result_home_score", "away_score": "result_away_score"}
    names |= {"batter_id": "matchup_batter_id"} | {
        f"post_on_{b}_id": f"matchup_post_on_{b}_id" for b in ("first", "second", "third")
    }
    raw = _read("mlb_pbp").with_columns(pl.col("game_pk").cast(pl.String).alias("game_id")).rename(names)
    want = mlb_markov_run_expectancy(mlb_base_out_transitions(raw))
    got = cm.chain_transitions(steps["mlb"], league="MLB", **LABELS).select("node", "value_chain").unique()
    empty = want.filter((pl.col("base_state") == "___") & (pl.col("outs") == 0))
    assert got.filter(pl.col("node") == "Bases empty, 0 out")["value_chain"][0] == pytest.approx(empty["re"][0])


def test_mlb_counts_carry_run_values():
    s = cm.mlb_count_chain_steps(_read("mlb_pbp"), _read("mlb_pitches"))
    assert s.filter(pl.col("step") == 0)["node"].unique().to_list() == ["0-0"]
    assert s.filter(pl.col("points") != 0)["next_node"].str.starts_with(cm.END).all()
    walks = s.filter(pl.col("next_node") == "END:Walk")
    assert walks["node"].str.starts_with("3-").all() and (walks["edge"] == "ball").all()


@pytest.mark.parametrize(
    ("events", "nodes", "end"),
    [
        # a make, the foul on it, and the free throw
        (
            [("shot", "Three", 1, 3, True), ("ft", 1, 1, 1, "and1")],
            ["New possession", "Three", "Last free throw"],
            "Free throw",
        ),
        # a miss kept alive, then a put-back
        (
            [("shot", "Three", 0, 3, False), ("oreb",), ("shot", "Rim shot", 1, 2, False)],
            ["New possession", "Three", "Miss, ball loose", "Second chance", "Rim shot"],
            "Basket",
        ),
        # a technical changes nothing about who has the ball
        ([("ft", 1, 1, 1, "tech"), ("to", False)], ["New possession", "New possession"], "Dead-ball turnover"),
        # the front end of a one-and-one, missed and rebounded by the defense
        (
            [("ft", 1, 1, 0, "1and1"), ("dreb",)],
            ["New possession", "One-and-one", "Miss, ball loose"],
            "Defensive rebound",
        ),
        ([], ["New possession"], "Clock runs out"),
    ],
)
def test_basketball_unit(events, nodes, end):
    steps, got = cm._basketball_unit(events)
    assert ([s[0] for s in steps], got) == (nodes, end)


def _toy(rows):
    return pl.DataFrame(rows, schema=cm.STEP_SCHEMA | {"side": pl.String}, orient="row")


TOY = [
    ("g", 0, 0, "A", "go", "B", 0.0, 0.0, "x"),
    ("g", 0, 1, "B", "score", "END:Win", 2.0, 0.0, "x"),
    ("g", 1, 0, "A", "stop", "END:Lose", 0.0, 1.0, "y"),
    ("g", None, None, None, "elsewhere", None, 3.0, 0.0, None),
]


def test_values_by_hand():
    out = {r["edge"]: r for r in cm.chain_transitions(_toy(TOY), league="toy", **LABELS).to_dicts()}
    assert (out["go"]["share"], out["go"]["value_chain"], out["score"]["value_chain"]) == (0.5, 1.0, 2.0)
    assert out["go"]["against_from_node"] == 0.5
    check = cm.chain_game_check(_toy(TOY), pl.DataFrame({"game_id": ["g", "h"], "final_points": [7, 1]}))
    assert check.rows() == [("g", 2, 3.0, 3.0, 7.0, 1.0), ("h", None, None, None, 1.0, None)]


def test_broken_units_and_bad_arguments_raise():
    broken = [("g", 0, 0, "A", "go", "B", 0.0, 0.0, "x")]  # never ends
    skipped = [TOY[0], ("g", 0, 1, "C", "score", "END:Win", 2.0, 0.0, "x")]  # lands on B, resumes on C
    for rows in (broken, skipped):
        with pytest.raises(ValueError, match="must end once"):
            cm.chain_starts(_toy(rows))
    with pytest.raises(ValueError, match="split column"):
        cm.chain_starts(_toy(TOY), by="node")
    with pytest.raises(ValueError, match="league must be"):
        cm.ncaa_basketball_chain_steps(_read("mbb_pbp"), "nba")
    with pytest.raises(ValueError, match="league must be"):
        cm.football_chain_steps(_read("nfl_pbp"), "ufl")
    with pytest.raises(ValueError, match="nodes must be"):
        cm.football_chain_steps(_read("nfl_pbp"), "nfl", nodes="yards")
