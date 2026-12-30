"""Tests for NBA possession construction — boxscore-reconciled oracle gate.

The primary gate is INDEPENDENT: total possession points per offense team
must equal the boxscore team points.  No fixture is regenerated from the
engine's own output — the boxscore is an external oracle.
"""

from __future__ import annotations

import json
import pathlib

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_lineups import (
    boxscore_home_away,
    parse_rotation_resultsets,
    players_on_court_from_rotation,
)
from sportsdataverse.nba.nba_possession_rules import SHOT_KEYS
from sportsdataverse.nba.nba_possessions import (
    POSSESSION_SHOOTING_SCHEMA,
    POSSESSIONS_SCHEMA,
    _is_last_ft,
    _possession_start_type,
    _resolve_teams,
    attach_possession_lineups,
    build_possession_shooting,
    build_possessions,
)
from tests.conftest import skip_if_no_nba_stats_live

FXROOT = pathlib.Path("tests/fixtures/nba_engine")
GAMES = ["0022200001", "0022300001", "0022100001"]


# ---------------------------------------------------------------------------
# Fixture helpers
# ---------------------------------------------------------------------------


def _enh(game_id: str) -> pl.DataFrame:
    payload = json.loads((FXROOT / game_id / "playbyplayv3.json").read_text())
    return enhanced_pbp_from_payload(payload)


def _box(game_id: str) -> dict:
    return json.loads((FXROOT / game_id / "boxscoretraditionalv3.json").read_text())


def _box_team_points(box: dict) -> dict[int, int]:
    """Return {team_id: points} from boxscore — sum of player points."""
    b = box["boxScoreTraditional"]
    out: dict[int, int] = {}
    for side in ("homeTeam", "awayTeam"):
        t = b[side]
        pts = sum(int(p.get("statistics", {}).get("points", 0) or 0) for p in t["players"])
        out[int(t["teamId"])] = pts
    return out


def _box_team_rosters(box: dict) -> dict[int, set[int]]:
    """Return {team_id: {personId, ...}} from boxscore — every player on each team.

    This is the INDEPENDENT roster oracle used to detect a home/away off↔def
    swap: a possession's offense players must belong to the offense team's
    roster, and defense players to the defense team's roster.
    """
    b = box["boxScoreTraditional"]
    out: dict[int, set[int]] = {}
    for side in ("homeTeam", "awayTeam"):
        t = b[side]
        out[int(t["teamId"])] = {int(p["personId"]) for p in t["players"]}
    return out


def _oncourt(g: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Return (oncourt_frame, enhanced_pbp) for fixture game *g*."""
    enh = _enh(g)
    rot = parse_rotation_resultsets(json.loads((FXROOT / g / "gamerotation.json").read_text()))
    home, away = boxscore_home_away(_box(g))
    return players_on_court_from_rotation(enh, rot, home_team_id=home, away_team_id=away), enh


# ---------------------------------------------------------------------------
# _is_last_ft unit tests
# ---------------------------------------------------------------------------


def test_is_last_ft_nba_behavior() -> None:
    """NBA/WNBA 'N of N' behavior preserved; G-League '{N}PT' closes its trip."""
    # NBA/WNBA: last FT of sequence → True
    assert _is_last_ft("Free Throw 2 of 2") is True
    assert _is_last_ft("Free Throw 1 of 1") is True
    assert _is_last_ft("Free Throw Flagrant 3 of 3") is True

    # NBA/WNBA: not last FT of sequence → False
    assert _is_last_ft("Free Throw 1 of 2") is False
    assert _is_last_ft("Free Throw 2 of 3") is False

    # Technical FT: never closes a possession trip (unchanged)
    assert _is_last_ft("Free Throw Technical") is False

    # G-League single-FT format: standalone trip → always last → True
    assert _is_last_ft("Free Throw 1PT") is True
    assert _is_last_ft("Free Throw 2PT") is True
    assert _is_last_ft("Free Throw 3PT") is True

    # G-League single-FT format is case-SENSITIVE (matches the existing
    # _FT_NofN_RE convention):
    assert _is_last_ft("Free Throw 2pt") is False  # lowercase 'pt' must NOT match
    assert _is_last_ft("Free Throw 2 PT") is True  # the regex's \s* tolerates a space variant


# ---------------------------------------------------------------------------
# Schema / empty-frame contract
# ---------------------------------------------------------------------------


def test_possessions_schema_matches_constant() -> None:
    """POSSESSIONS_SCHEMA constant must define all required columns."""
    required = {
        "game_id",
        "period",
        "possession_number",
        "offense_team_id",
        "defense_team_id",
        "start_order_index",
        "end_order_index",
        "start_seconds_remaining",
        "end_seconds_remaining",
        "points",
        "is_second_chance",
        "number_in_period",
        "possession_start_type",
        "count_as_possession",
        "fg2a",
        "fg2m",
        "fg3a",
        "fg3m",
        "fta",
        "ftm",
        "oreb",
        "dreb",
        "tov",
    }
    assert set(POSSESSIONS_SCHEMA.keys()) == required
    assert POSSESSIONS_SCHEMA["game_id"] == pl.Utf8
    assert POSSESSIONS_SCHEMA["offense_team_id"] == pl.Int64
    assert POSSESSIONS_SCHEMA["defense_team_id"] == pl.Int64
    assert POSSESSIONS_SCHEMA["points"] == pl.Int64
    assert POSSESSIONS_SCHEMA["is_second_chance"] == pl.Boolean
    assert POSSESSIONS_SCHEMA["number_in_period"] == pl.Int64
    assert POSSESSIONS_SCHEMA["possession_start_type"] == pl.Utf8
    assert POSSESSIONS_SCHEMA["count_as_possession"] == pl.Boolean


def test_build_possessions_empty_input_never_raises() -> None:
    """Empty enhanced PBP returns a zero-row frame with the correct schema."""
    empty = pl.DataFrame(schema=POSSESSIONS_SCHEMA)
    result = build_possessions(empty)
    assert isinstance(result, pl.DataFrame)
    assert result.height == 0
    assert result.schema == pl.Schema(POSSESSIONS_SCHEMA)


def test_unattributed_group_points_attributed_to_scoring_team() -> None:
    """A scoring group with no offense-attributable event must NOT leak points.

    Crafted minimal frame: a standalone made free throw whose possession group
    contains no scoring/shooting/rebound/turnover event with a usable
    ``location`` to set offense (the FT here carries an empty ``location``),
    yet ``score_home`` increments.  The point-leak fix must attribute that
    point to the scoring team (home) via score-delta direction, and total
    points must be preserved.

    This path is NOT exercised by the three real fixture games — it is a
    deliberate unit test of the structural correctness guard.
    """
    from sportsdataverse.nba import nba_pbp_constants as C

    home_id = 1610612738
    away_id = 1610612755

    # Build a tiny enhanced-pbp frame.  Rows (in order_index order):
    #   0: period start (no team, no score)
    #   1: an away-team made shot -> anchors away as a real team via location 'v'
    #      and gives a home/away identity anchor for both sides
    #   2: a home-team made shot  -> anchors home via location 'h'
    #   3: a standalone made free throw with EMPTY location but score_home++
    #      -> its group has no location-bearing scoring event, so offense
    #         resolves to 0; the fix must attribute the +1 to home by delta.
    rows = [
        {
            "game_id": "0099900001",
            "action_number": 1,
            "period": 1,
            "order_index": 0,
            "event_type": "period",
            "sub_type": "start",
            "location": "",
            "team_id": 0,
            "person_id": 0,
            "seconds_remaining": 720.0,
            "score_home": "",
            "score_away": "",
        },
        {
            "game_id": "0099900001",
            "action_number": 2,
            "period": 1,
            "order_index": 1,
            "event_type": "made_shot",
            "sub_type": "Jump Shot",
            "location": "v",
            "team_id": away_id,
            "person_id": 201,
            "seconds_remaining": 700.0,
            "score_home": "0",
            "score_away": "2",
        },
        {
            "game_id": "0099900001",
            "action_number": 3,
            "period": 1,
            "order_index": 2,
            "event_type": "made_shot",
            "sub_type": "Jump Shot",
            "location": "h",
            "team_id": home_id,
            "person_id": 101,
            "seconds_remaining": 680.0,
            "score_home": "2",
            "score_away": "2",
        },
        {
            # Standalone made FT: empty location -> offense unresolvable from
            # location, but score_home increments by 1.
            "game_id": "0099900001",
            "action_number": 4,
            "period": 1,
            "order_index": 3,
            "event_type": "free_throw",
            "sub_type": "Free Throw Technical",
            "location": "",
            "team_id": 0,
            "person_id": 0,
            "seconds_remaining": 660.0,
            "score_home": "3",
            "score_away": "2",
        },
    ]

    # Coerce to the enhanced-pbp dtypes the builder relies on.
    df = pl.DataFrame(
        rows,
        schema_overrides={
            "game_id": pl.Utf8,
            "action_number": pl.Int64,
            "period": pl.Int64,
            "order_index": pl.Int64,
            "event_type": pl.Utf8,
            "sub_type": pl.Utf8,
            "location": pl.Utf8,
            "team_id": pl.Int64,
            "person_id": pl.Int64,
            "seconds_remaining": pl.Float64,
            "score_home": pl.Utf8,
            "score_away": pl.Utf8,
        },
    )
    # Add the event-flag columns the enhanced frame normally carries (unused by
    # the builder, but keeps the input shape faithful).
    df = df.with_columns([(pl.col("event_type") == et.removeprefix("is_")).alias(et) for et in C.EVENT_FLAG_COLUMNS])

    poss = build_possessions(df)

    pts_by_team: dict[int, int] = {
        int(r["offense_team_id"]): int(r["points"])
        for r in poss.group_by("offense_team_id").agg(pl.col("points").sum().alias("points")).to_dicts()
    }

    # The standalone technical FT point (+1 home) MUST land on home, not be
    # absorbed into another team's possession.
    assert pts_by_team.get(home_id, 0) == 3, f"home points leaked: expected 3, got {pts_by_team.get(home_id, 0)}"
    assert pts_by_team.get(away_id, 0) == 2, f"away points wrong: expected 2, got {pts_by_team.get(away_id, 0)}"

    # Total points preserved: 3 (home) + 2 (away) == 5
    assert int(poss["points"].sum()) == 5


# ---------------------------------------------------------------------------
# Independent oracle: boxscore points reconciliation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("game_id", GAMES)
def test_possession_windows_match_source_clocks(game_id: str) -> None:
    """Both ends of each emitted window must refer to the actual events in the feed."""
    events = _enh(game_id)
    poss = build_possessions(events)
    assert poss["possession_number"].to_list() == list(range(1, len(poss) + 1))
    clocks = {r["order_index"]: r["seconds_remaining"] for r in events.iter_rows(named=True)}
    periods = dict(events.select("order_index", "period").iter_rows())
    for side in ("start", "end"):
        assert [periods[i] for i in poss[f"{side}_order_index"]] == poss["period"].to_list()
        expected = [float(clocks[i] or 0) for i in poss[f"{side}_order_index"]]
        assert poss[f"{side}_seconds_remaining"].to_list() == expected


@pytest.mark.parametrize("game_id", GAMES)
def test_possessions_reconcile_boxscore_points(game_id: str) -> None:
    """Total possession points per offense team MUST equal boxscore points.

    This is the primary gate.  The boxscore is an independent external oracle —
    not derived from the engine's own output.
    """
    poss = build_possessions(_enh(game_id))
    assert poss.height > 0, f"Game {game_id}: build_possessions returned empty frame"

    # Verify schema compliance
    assert poss.schema["game_id"] == pl.Utf8
    assert poss.schema["offense_team_id"] == pl.Int64
    assert poss.schema["defense_team_id"] == pl.Int64
    assert poss.schema["points"] == pl.Int64
    assert poss.schema["is_second_chance"] == pl.Boolean

    # Sane possession count per team (NBA typically 90–115 per game)
    by_team = poss.group_by("offense_team_id").len()
    for n in by_team["len"].to_list():
        assert 80 <= n <= 125, f"Game {game_id}: implausible possession count {n} for a team (expected 80–125)"

    # INDEPENDENT ORACLE: possession points == boxscore points, per team
    eng: dict[int, int] = {
        int(r["offense_team_id"]): int(r["points"])
        for r in poss.group_by("offense_team_id").agg(pl.col("points").sum().alias("points")).to_dicts()
    }
    oracle = _box_team_points(_box(game_id))

    for team_id, expected_pts in oracle.items():
        got_pts = eng.get(team_id, 0)
        # Exact. 0022200001 used to be 1 short: a defense technical FT inside the other team's
        # possession, which no row credited. credit_defense_scoring now credits it to the
        # shooter's team's next possession (pbpstats credits it per event).
        assert got_pts == expected_pts, (
            f"Game {game_id}, team {team_id}: possession points={got_pts} != boxscore={expected_pts}"
        )


# ---------------------------------------------------------------------------
# Structural sanity
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("game_id", GAMES)
def test_possessions_structural_sanity(game_id: str) -> None:
    """Structural invariants: ordering, IDs, non-negative points, second-chance."""
    poss = build_possessions(_enh(game_id))

    # possession_number must be monotonically increasing
    pn = poss["possession_number"].to_list()
    assert pn == sorted(pn), f"Game {game_id}: possession_number not monotone"
    assert pn[0] == 1, f"Game {game_id}: first possession_number should be 1"

    # offense != defense on every row
    assert poss.filter(pl.col("offense_team_id") == pl.col("defense_team_id")).height == 0, (
        f"Game {game_id}: offense_team_id == defense_team_id on some rows"
    )

    # points should be non-negative (a possession can score 0 but not negative)
    neg = poss.filter(pl.col("points") < 0)
    assert neg.height == 0, f"Game {game_id}: {neg.height} possessions with negative points"

    # is_second_chance: there should be some True and some False in an NBA game
    sc_count = poss.filter(pl.col("is_second_chance") == True).height  # noqa: E712
    assert sc_count > 0, f"Game {game_id}: no second-chance possessions found"

    # game_id column must match the fixture game_id
    assert poss["game_id"].unique().to_list() == [game_id], f"Game {game_id}: game_id column mismatch"

    # start_order_index <= end_order_index for every possession
    bad_order = poss.filter(pl.col("start_order_index") > pl.col("end_order_index"))
    assert bad_order.height == 0, f"Game {game_id}: {bad_order.height} possessions with start > end order_index"


# ---------------------------------------------------------------------------
# Task 3: on-court lineup attachment (RAPM stint matrix)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("game_id", GAMES)
def test_attach_possession_lineups(game_id: str) -> None:
    """Every possession must carry exactly 5 offense + 5 defense player IDs, no nulls.

    The 10 on-court players at each possession's start action are assigned to
    ``off_player_1..5`` / ``def_player_1..5`` by comparing ``offense_team_id``
    to the home team.  Both quintuples must be sets of 5 distinct Int64 IDs.

    The roster-membership assertion is the no-swap guard: 5-distinct alone
    cannot detect a home/away off↔def swap, so we also assert each
    possession's offense players belong to the offense team's boxscore roster
    and defense players to the defense team's roster.
    """
    home, _away = boxscore_home_away(_box(game_id))
    oncourt, enh = _oncourt(game_id)
    poss = attach_possession_lineups(build_possessions(enh), oncourt, enh, home_team_id=home)

    off_cols = [f"off_player_{i}" for i in range(1, 6)]
    def_cols = [f"def_player_{i}" for i in range(1, 6)]

    # Every cell must be non-null.
    assert poss.select(off_cols + def_cols).null_count().sum_horizontal().sum() == 0, (
        f"Game {game_id}: null player IDs in lineup columns"
    )

    # Each possession's 5 offense players and 5 defense players must be distinct.
    for r in poss.head(20).to_dicts():
        off_set = {r[c] for c in off_cols}
        def_set = {r[c] for c in def_cols}
        assert len(off_set) == 5, f"Game {game_id}: duplicate offense player IDs in possession {r}"
        assert len(def_set) == 5, f"Game {game_id}: duplicate defense player IDs in possession {r}"

    # NO-SWAP INVARIANT (independent oracle): offense players ⊆ offense team's
    # roster, defense players ⊆ defense team's roster — on EVERY possession.
    rosters = _box_team_rosters(_box(game_id))
    for r in poss.to_dicts():
        off_team = int(r["offense_team_id"])
        def_team = int(r["defense_team_id"])
        off_players = {int(r[c]) for c in off_cols}
        def_players = {int(r[c]) for c in def_cols}
        assert off_players <= rosters[off_team], (
            f"Game {game_id}: offense players {off_players - rosters[off_team]} "
            f"not on offense team {off_team}'s roster (possible off/def swap)"
        )
        assert def_players <= rosters[def_team], (
            f"Game {game_id}: defense players {def_players - rosters[def_team]} "
            f"not on defense team {def_team}'s roster (possible off/def swap)"
        )


#: Observed: shots, turnovers and rebounds by a player outside his possession's ten, of all of them. Taking the
#: ten from each possession's first row gave 1, 6 and 4: the row was a substitution or timeout before the swap.
OUTSIDE_THE_TEN = {"0022200001": (0, 253), "0022300001": (2, 276), "0022100001": (0, 306)}


@pytest.mark.parametrize("game_id", GAMES)
def test_possession_lineup_is_the_ten_on_the_floor_once_play_is_live(game_id: str) -> None:
    home, _away = boxscore_home_away(_box(game_id))
    oncourt, enh = _oncourt(game_id)
    poss = attach_possession_lineups(build_possessions(enh), oncourt, enh, home_team_id=home)
    ten = pl.concat_list(f"{s}_player_{i}" for s in ("off", "def") for i in range(1, 6)).alias("ten")
    acts = enh.filter(
        pl.col("event_type").is_in(["made_shot", "missed_shot", "turnover", "rebound"])
        & pl.col("person_id").is_between(1, 1_609_999_999)  # team rows carry 0 or a team id
    ).sort("order_index")
    seen = acts.join_asof(
        poss.select("start_order_index", "end_order_index", ten).sort("start_order_index"),
        left_on="order_index",
        right_on="start_order_index",
    ).filter(pl.col("order_index") <= pl.col("end_order_index"))
    outside = seen.filter(~pl.col("ten").list.contains(pl.col("person_id")))
    assert (outside.height, seen.height) == OUTSIDE_THE_TEN[game_id]


def test_missing_stint_and_partial_lineup_are_distinct() -> None:
    home, _ = boxscore_home_away(_box(GAMES[0]))
    oncourt, enh = _oncourt(GAMES[0])
    poss = build_possessions(enh)
    columns = [f"{side}_player_{i}" for side in ("off", "def") for i in range(1, 6)]
    full = attach_possession_lineups(poss, oncourt, enh, home_team_id=home)
    # Mask one slot in the capture. The other nine still identify the correct players.
    partial = oncourt.with_columns(pl.lit(None, dtype=pl.Int64).alias("home_player_1"))
    got = attach_possession_lineups(poss, partial, enh, home_team_id=home)
    for row, expected in zip(got.to_dicts(), full.to_dicts(), strict=True):
        missing = "off_player_1" if row["offense_team_id"] == home else "def_player_1"
        assert row[missing] is None
        assert all(row[c] == expected[c] for c in columns if c != missing)

    # A missing period has no stint at all. Every slot must stay null.
    no_first = oncourt.join(enh.filter(pl.col("period") == 1).select("action_number"), on="action_number", how="anti")
    lost = attach_possession_lineups(poss, no_first, enh, home_team_id=home)
    first = lost.filter(pl.col("period") == 1).select(columns)
    assert first.height and first.null_count().row(0) == (first.height,) * 10
    assert lost.filter(pl.col("period") > 1).equals(full.filter(pl.col("period") > 1))


def test_possession_of_dead_rows_only_takes_its_first_row() -> None:
    home, _away = boxscore_home_away(_box(GAMES[0]))
    oncourt, enh = _oncourt(GAMES[0])
    poss = build_possessions(enh)
    dead = enh.with_columns(pl.lit("substitution").alias("event_type"))
    got = attach_possession_lineups(poss, oncourt, dead, home_team_id=home)
    want = poss.select(pl.col("start_order_index").alias("order_index")).join(
        oncourt, on="order_index", how="left", maintain_order="left"
    )
    for r, w in zip(got.iter_rows(named=True), want.iter_rows(named=True)):
        side = "home" if r["offense_team_id"] == home else "away"
        assert [r[f"off_player_{i}"] for i in range(1, 6)] == [w[f"{side}_player_{i}"] for i in range(1, 6)]


# ---------------------------------------------------------------------------
# Task 4: offline monkeypatch tests for the public nba_possessions() fetcher
# ---------------------------------------------------------------------------


def test_nba_possessions_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    """nba_possessions() offline: monkeypatch _fetch_* to committed fixtures.

    Asserts:
    - Returns non-empty polars frame with required stint columns.
    - Frame matches the in-process pipeline (same height and schema).
    - return_as_pandas=True returns a pandas DataFrame.
    """
    import sportsdataverse.nba.nba_possessions as P

    g = "0022200001"
    monkeypatch.setattr(
        P, "_fetch_pbp", lambda gid, lg, **kw: json.loads((FXROOT / g / "playbyplayv3.json").read_text())
    )
    monkeypatch.setattr(
        P, "_fetch_rotation", lambda gid, lg, **kw: json.loads((FXROOT / g / "gamerotation.json").read_text())
    )
    monkeypatch.setattr(
        P, "_fetch_box", lambda gid, lg, **kw: json.loads((FXROOT / g / "boxscoretraditionalv3.json").read_text())
    )

    df = P.nba_possessions(g)

    # Non-empty frame with required columns
    assert isinstance(df, pl.DataFrame)
    assert df.height > 0
    required_cols = {"off_player_1", "def_player_1", "points"}
    assert required_cols.issubset(set(df.columns)), f"Missing columns: {required_cols - set(df.columns)}"

    # Must match in-process pipeline exactly (excluding the lineup_source column
    # added by the public function — the reference is built from lower-level helpers).
    enh = enhanced_pbp_from_payload(json.loads((FXROOT / g / "playbyplayv3.json").read_text()))
    box = json.loads((FXROOT / g / "boxscoretraditionalv3.json").read_text())
    rot = parse_rotation_resultsets(json.loads((FXROOT / g / "gamerotation.json").read_text()))
    home, away = boxscore_home_away(box)
    oc = players_on_court_from_rotation(enh, rot, home_team_id=home, away_team_id=away)
    poss_ref = attach_possession_lineups(build_possessions(enh), oc, enh, home_team_id=home)
    assert df.height == poss_ref.height, f"Row count mismatch: fetcher={df.height}, in-process={poss_ref.height}"
    # Schema check: nba_possessions() adds lineup_source; drop it before comparing.
    assert "lineup_source" in df.columns, "nba_possessions() must include lineup_source column"
    assert df.drop("lineup_source").schema == poss_ref.schema, (
        f"Schema mismatch: fetcher={df.schema}, in-process={poss_ref.schema}"
    )

    # return_as_pandas=True
    # Re-patch since monkeypatch lambdas are stateless
    df_pd = P.nba_possessions(g, return_as_pandas=True)
    assert isinstance(df_pd, pd.DataFrame), f"Expected pd.DataFrame, got {type(df_pd)}"
    assert len(df_pd) > 0


# ---------------------------------------------------------------------------
# Task 4: gated live smoke test for nba_possessions()
# ---------------------------------------------------------------------------


@skip_if_no_nba_stats_live
def test_nba_possessions_live() -> None:
    """Live smoke: nba_possessions() returns non-empty frame and reconciles with boxscore.

    Gated behind SDV_PY_NBA_STATS_LIVE=1 — stats.nba.com hangs on datacenter
    IPs; run only from a residential IP.
    """
    from sportsdataverse.nba.nba_possessions import nba_possessions

    g = "0022200001"
    df = nba_possessions(g)

    assert isinstance(df, pl.DataFrame)
    assert df.height > 0, "Live nba_possessions() returned empty frame"
    assert {"off_player_1", "def_player_1", "points"}.issubset(set(df.columns))

    # Boxscore reconciliation (independent oracle): sum of possession points
    # per offense team must equal the boxscore team points.
    from sportsdataverse.nba.nba_possessions import _fetch_box

    box = _fetch_box(g)
    oracle = _box_team_points(box)

    eng: dict[int, int] = {
        int(r["offense_team_id"]): int(r["points"])
        for r in df.group_by("offense_team_id").agg(pl.col("points").sum().alias("points")).to_dicts()
    }
    for team_id, expected_pts in oracle.items():
        got_pts = eng.get(team_id, 0)
        assert got_pts == expected_pts, (
            f"Live game {g}, team {team_id}: possession points={got_pts} != boxscore={expected_pts}"
        )


# ---------------------------------------------------------------------------
# Task 5: lineup_source selector tests
# ---------------------------------------------------------------------------

import sportsdataverse.nba.nba_possessions as npm


def _install_fixture_fetchers(
    monkeypatch: pytest.MonkeyPatch,
    game_id: str,
    *,
    rotation_raises: bool = False,
    rotation_empty: bool = False,
    rotation_partial: bool = False,
    rotation_overlapping: bool = False,
    quarter_box_raises: bool = False,
) -> dict[str, int]:
    root = FXROOT / game_id
    monkeypatch.setattr(npm, "_fetch_pbp", lambda g, lg, **kw: json.loads((root / "playbyplayv3.json").read_text()))
    monkeypatch.setattr(
        npm, "_fetch_box", lambda g, lg, **kw: json.loads((root / "boxscoretraditionalv3.json").read_text())
    )

    def _box_periods(g: str, n: int, **kwargs: object) -> dict[int, dict]:
        # Stubbed so "auto"'s quarter_box step (interposed between rotation and
        # pbp, Sub-project 1 Task 3) never makes a real network call in these
        # pre-existing rotation-fallback tests.
        if quarter_box_raises:
            raise RuntimeError("boxscoretraditionalv3 range fetch throttled")
        return {int(k): v for k, v in json.loads((root / "boxv3_periods.json").read_text()).items()}

    monkeypatch.setattr(npm, "_fetch_box_periods", _box_periods)
    calls: dict[str, int] = {"rotation": 0}

    def _rot(g: str, lg: str, **kw: object) -> dict:
        calls["rotation"] += 1
        if rotation_raises:
            raise RuntimeError("gamerotation throttled")
        if rotation_empty:
            return {"resultSets": []}
        raw = json.loads((root / "gamerotation.json").read_text())
        if rotation_partial:
            # Simulate a one-sided-degraded payload: AwayTeam stints are empty.
            # This produces a non-empty on-court frame (HomeTeam rows present)
            # with all away_player_* slots null — the silent-null failure mode.
            # We mutate the in-memory copy of the loaded dict, NOT the fixture.
            for rs in raw.get("resultSets", []):
                if rs.get("name") == "AwayTeam":
                    rs["rowSet"] = []
        if rotation_overlapping:
            # A malformed payload: the home team's stints duplicated, so ten
            # "on court" at once. Every slot still fills, so only the stint-sum
            # guard can see it. In-memory copy only, never the fixture.
            for rs in raw.get("resultSets", []):
                if rs.get("name") == "HomeTeam":
                    rs["rowSet"] = rs["rowSet"] + rs["rowSet"]
        return raw

    monkeypatch.setattr(npm, "_fetch_rotation", _rot)
    return calls


def test_lineup_source_pbp_skips_rotation(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _install_fixture_fetchers(monkeypatch, "0022200001")
    df = npm.nba_possessions("0022200001", lineup_source="pbp")
    assert calls["rotation"] == 0  # gamerotation never called
    assert df["lineup_source"].unique().to_list() == ["pbp"]
    assert df.height > 0


def test_lineup_source_auto_falls_back_on_rotation_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Auto mode falls to quarter_box on a rotation failure (Sub-project 1 Task 3:

    the auto chain is rotation -> quarter_box -> pbp, so a healthy quarter_box
    fetch is preferred over the final pbp fallback).
    """
    calls = _install_fixture_fetchers(monkeypatch, "0022200001", rotation_raises=True)
    df = npm.nba_possessions("0022200001", lineup_source="auto")
    assert calls["rotation"] == 1  # tried rotation, then fell to quarter_box
    assert df["lineup_source"].unique().to_list() == ["quarter_box"]


def test_lineup_source_rotation_default_marks_rotation(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_fixture_fetchers(monkeypatch, "0022200001")
    df = npm.nba_possessions("0022200001", lineup_source="rotation")
    assert df["lineup_source"].unique().to_list() == ["rotation"]


@pytest.mark.parametrize("game_id", ["0022100001", "0022200001", "0022300001"])
def test_pbp_source_reconciles_boxscore_points(monkeypatch: pytest.MonkeyPatch, game_id: str) -> None:
    _install_fixture_fetchers(monkeypatch, game_id)
    df = npm.nba_possessions(game_id, lineup_source="pbp")
    got = {
        int(r["offense_team_id"]): int(r["points"])
        for r in df.group_by("offense_team_id").agg(pl.col("points").sum().alias("points")).to_dicts()
    }
    oracle = _box_team_points(_box(game_id))
    for team_id, expected in oracle.items():
        # Exact, as test_possessions_reconcile_boxscore_points (the defense technical FT is credited).
        assert got.get(team_id, 0) == expected, f"{game_id} team {team_id}: {got.get(team_id, 0)} != {expected}"


def test_lineup_source_auto_falls_back_on_empty_stints(monkeypatch: pytest.MonkeyPatch) -> None:
    """Auto mode falls to quarter_box (not straight to pbp) when rotation is empty."""
    calls = _install_fixture_fetchers(monkeypatch, "0022200001", rotation_empty=True)
    df = npm.nba_possessions("0022200001", lineup_source="auto")
    assert calls["rotation"] == 1  # tried rotation, got empty stints, fell to quarter_box
    assert df["lineup_source"].unique().to_list() == ["quarter_box"]
    assert df.height > 0


def test_lineup_source_auto_falls_back_on_partial_rotation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Auto mode falls to quarter_box when rotation has one-sided-null coverage.

    A gamerotation payload where one team's stints are missing (AwayTeam
    rowSet=[]) produces a non-empty on-court frame with all away_player_*
    slots null — the coverage guard detects >2% null rows and raises, so
    "auto" tries the next link in the rotation -> quarter_box -> pbp chain
    (Sub-project 1 Task 3), which here succeeds.
    """
    calls = _install_fixture_fetchers(monkeypatch, "0022200001", rotation_partial=True)
    df = npm.nba_possessions("0022200001", lineup_source="auto")
    assert calls["rotation"] == 1  # tried rotation, detected partial coverage, fell to quarter_box
    assert df["lineup_source"].unique().to_list() == ["quarter_box"]
    assert df.height > 0
    # quarter_box fallback must produce fully-populated off/def slots (no null player slots)
    off_def_cols = [f"off_player_{i}" for i in range(1, 6)] + [f"def_player_{i}" for i in range(1, 6)]
    for col in off_def_cols:
        assert df[col].null_count() == 0, f"quarter_box fallback left nulls in {col}"


def test_lineup_source_auto_falls_back_on_overlapping_rotation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Auto mode falls to quarter_box when the stints do not sum to five players' game.

    Real WNBA payloads (58 of 2016-2026's) overlap stints this way; mapped
    faithfully they credit players with whole halves they never played.
    """
    calls = _install_fixture_fetchers(monkeypatch, "0022200001", rotation_overlapping=True)
    df = npm.nba_possessions("0022200001", lineup_source="auto")
    assert calls["rotation"] == 1
    assert df["lineup_source"].unique().to_list() == ["quarter_box"]


def test_lineup_source_auto_falls_back_to_pbp_when_quarter_box_also_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """Auto mode falls all the way to pbp when BOTH rotation and quarter_box fail."""
    calls = _install_fixture_fetchers(monkeypatch, "0022200001", rotation_raises=True, quarter_box_raises=True)
    df = npm.nba_possessions("0022200001", lineup_source="auto")
    assert calls["rotation"] == 1
    assert df["lineup_source"].unique().to_list() == ["pbp"]
    assert df.height > 0


# ---------------------------------------------------------------------------
# Sub-project 1 Task 3: quarter_box lineup source on nba_possessions
# ---------------------------------------------------------------------------


def _boxv3_periods(game_id: str) -> dict[int, dict]:
    p = FXROOT / game_id / "boxv3_periods.json"
    return {int(k): v for k, v in json.loads(p.read_text()).items()}


def test_nba_possessions_quarter_box(monkeypatch: pytest.MonkeyPatch) -> None:
    game_id = "0022300001"
    calls = _install_fixture_fetchers(monkeypatch, game_id)
    monkeypatch.setattr(npm, "_fetch_box_periods", lambda g, n, **k: _boxv3_periods(game_id))

    df = npm.nba_possessions(game_id, lineup_source="quarter_box")

    assert calls["rotation"] == 0  # gamerotation never called for an explicit quarter_box request
    assert df["lineup_source"].unique().to_list() == ["quarter_box"]
    assert df.height > 0

    # points reconciliation still holds (offense points sum to the boxscore total)
    got = {
        int(r["offense_team_id"]): int(r["points"])
        for r in df.group_by("offense_team_id").agg(pl.col("points").sum().alias("points")).to_dicts()
    }
    oracle = _box_team_points(_box(game_id))
    for team_id, expected in oracle.items():
        assert got.get(team_id, 0) == expected, f"{game_id} team {team_id}: {got.get(team_id, 0)} != expected"


def test_nba_possessions_auto_prefers_quarter_over_pbp(monkeypatch: pytest.MonkeyPatch) -> None:
    """auto must fall to quarter_box on a rotation failure, NOT straight to pbp."""
    game_id = "0022300001"
    calls = _install_fixture_fetchers(monkeypatch, game_id, rotation_raises=True)
    monkeypatch.setattr(npm, "_fetch_box_periods", lambda g, n, **k: _boxv3_periods(game_id))

    df = npm.nba_possessions(game_id, lineup_source="auto")

    assert calls["rotation"] == 1  # tried rotation, then fell to quarter_box
    assert df["lineup_source"].unique().to_list() == ["quarter_box"]
    assert df.height > 0


def test_nba_possessions_quarter_box_missing_period_falls_back(monkeypatch: pytest.MonkeyPatch) -> None:
    """A game with an empty period-box map degrades to pbp seeding internally, per-period.

    The TOP-LEVEL ``lineup_source`` column still records ``"quarter_box"`` — the
    per-period fallback happens INSIDE
    ``players_on_court_from_quarter_boxscores`` (never raises), it is not a
    failure of the ``quarter_box`` producer as a whole, so ``nba_possessions``
    does not escalate to a different top-level producer.
    """
    game_id = "0022300001"
    _install_fixture_fetchers(monkeypatch, game_id)
    monkeypatch.setattr(npm, "_fetch_box_periods", lambda g, n, **k: {})  # no period boxes

    df = npm.nba_possessions(game_id, lineup_source="quarter_box")

    assert df.height > 0
    assert set(df["lineup_source"].unique().to_list()) <= {"quarter_box"}
    off_def_cols = [f"off_player_{i}" for i in range(1, 6)] + [f"def_player_{i}" for i in range(1, 6)]
    for col in off_def_cols:
        assert df[col].null_count() == 0, f"quarter_box fallback left nulls in {col}"


# ---------------------------------------------------------------------------
# WP1 Task 1: event-detail columns
# ---------------------------------------------------------------------------

DETAIL_COLS = ["fg2a", "fg2m", "fg3a", "fg3m", "fta", "ftm", "oreb", "tov"]


def _box_team_shooting(box: dict) -> dict[int, dict[str, int]]:
    """Per-team counting stats from the boxscore (sum of player rows) — external oracle."""
    b = box["boxScoreTraditional"]
    out: dict[int, dict[str, int]] = {}
    keys = {
        "fga": "fieldGoalsAttempted",
        "fgm": "fieldGoalsMade",
        "fg3a": "threePointersAttempted",
        "fg3m": "threePointersMade",
        "fta": "freeThrowsAttempted",
        "ftm": "freeThrowsMade",
        "oreb": "reboundsOffensive",
        "dreb": "reboundsDefensive",
        "tov": "turnovers",
    }
    for side in ("homeTeam", "awayTeam"):
        t = b[side]
        agg = {k: 0 for k in keys}
        for p in t["players"]:
            s = p.get("statistics", {}) or {}
            for k, bk in keys.items():
                agg[k] += int(s.get(bk, 0) or 0)
        out[int(t["teamId"])] = agg
    return out


@pytest.mark.parametrize("game_id", GAMES)
def test_event_detail_columns_present_and_typed(game_id):
    poss = build_possessions(_enh(game_id))
    for c in DETAIL_COLS:
        assert c in poss.columns, c
        assert poss.schema[c] == pl.Int64, c


@pytest.mark.parametrize("game_id", GAMES)
def test_points_identity(game_id):
    """points == 2*fg2m + 3*fg3m + ftm on EVERY possession (exact)."""
    poss = build_possessions(_enh(game_id))
    bad = poss.filter(pl.col("points") != 2 * pl.col("fg2m") + 3 * pl.col("fg3m") + pl.col("ftm"))
    assert bad.height == 0, bad.select("possession_number", "points", "fg2m", "fg3m", "ftm").to_dicts()[:5]


@pytest.mark.parametrize("game_id", GAMES)
def test_event_detail_boxscore_reconciliation(game_id):
    """Team sums of the new columns reconcile against the boxscore oracle."""
    poss = build_possessions(_enh(game_id))
    box = _box_team_shooting(_box(game_id))
    got = poss.group_by("offense_team_id").agg([pl.col(c).sum() for c in DETAIL_COLS]).to_dicts()
    assert len(got) == 2
    for row in got:
        exp = box[row["offense_team_id"]]
        # Shooting: exact (shots are always player-attributed and always in kept groups)
        assert row["fg2a"] + row["fg3a"] == exp["fga"]
        assert row["fg2a"] == exp["fga"] - exp["fg3a"]
        assert row["fg2m"] == exp["fgm"] - exp["fg3m"]
        assert row["fg3a"] == exp["fg3a"]
        assert row["fg3m"] == exp["fg3m"]
        # FTM / FTA: exact, now that a defense FT is credited to its own team (credit_defense_scoring).
        assert row["ftm"] == exp["ftm"], (row["ftm"], exp["ftm"])
        assert row["fta"] == exp["fta"], (row["fta"], exp["fta"])
        # OREB/TOV: pbp counts include TEAM rebounds/turnovers, player sums don't.
        assert row["oreb"] >= exp["oreb"]
        assert row["tov"] >= exp["tov"]


# ---------------------------------------------------------------------------
# WP1 Task 2: possession_shooting companion frame
# ---------------------------------------------------------------------------

_SHOOT_COLS = ["fg2a", "fg2m", "fg3a", "fg3m", "fta", "ftm"]


def _box_player_shooting(box: dict) -> dict[int, dict[str, int]]:
    b = box["boxScoreTraditional"]
    out: dict[int, dict[str, int]] = {}
    for side in ("homeTeam", "awayTeam"):
        for p in b[side]["players"]:
            s = p.get("statistics", {}) or {}
            out[int(p["personId"])] = {
                "fg3m": int(s.get("threePointersMade", 0) or 0),
                "ftm": int(s.get("freeThrowsMade", 0) or 0),
            }
    return out


def test_shooting_frame_empty_input():
    sh = build_possession_shooting(pl.DataFrame())
    assert sh.height == 0
    assert dict(sh.schema) == POSSESSION_SHOOTING_SCHEMA


def test_dreb_column_present_and_reconciles():
    for game_id in GAMES:
        poss = build_possessions(_enh(game_id))
        assert poss.schema["dreb"] == pl.Int64
        box = _box_team_shooting(_box(game_id))
        got = poss.group_by("defense_team_id").agg(pl.col("dreb").sum()).to_dicts()
        for row in got:
            exp_dreb = box[row["defense_team_id"]]["dreb"]
            # pbp dreb >= boxscore player-sum dreb (team rebounds), same shape as oreb
            assert row["dreb"] >= exp_dreb


@pytest.mark.parametrize("game_id", GAMES)
def test_technical_fts_are_inline_not_isolated(game_id):
    """Points identity must hold exactly with tech FTs back inline (team-filtered)."""
    poss = build_possessions(_enh(game_id))
    bad = poss.filter(pl.col("points") != 2 * pl.col("fg2m") + 3 * pl.col("fg3m") + pl.col("ftm"))
    assert bad.height == 0, bad.to_dicts()[:3]


@pytest.mark.parametrize("game_id", GAMES)
def test_shooting_frame_matches_team_columns_offense_only(game_id):
    """Per team, the shooter sums == the team columns of its possessions.

    A defense shooter (a technical FT) stays in its own possession of the shooting frame, while the
    team columns credit it to that team's next counted possession in the same period
    (``credit_defense_scoring``), so the two agree per team and game, and per possession on every
    row but a carry's source and receiver.
    """
    enh = _enh(game_id)
    poss = build_possessions(enh)
    sh = build_possession_shooting(enh)
    assert sh.schema["team_id"] == pl.Int64
    by_shooter = sh.group_by(pl.col("team_id")).agg([pl.col(c).sum() for c in _SHOOT_COLS]).sort("team_id")
    by_team = poss.group_by(pl.col("offense_team_id").alias("team_id")).agg([pl.col(c).sum() for c in _SHOOT_COLS])
    assert by_shooter.to_dicts() == by_team.sort("team_id").to_dicts()
    # per possession: equal on every row except a carry's source (a defense shooter) and its receiver,
    # the scorer's next counted possession in the same period
    rows = poss.sort("possession_number").to_dicts()
    defense_shots = sh.join(poss.select("possession_number", "offense_team_id"), on="possession_number").filter(
        pl.col("team_id") != pl.col("offense_team_id")
    )
    exempt = set()
    for p, t in defense_shots.select("possession_number", "team_id").unique().iter_rows():
        k = next(i for i, r in enumerate(rows) if r["possession_number"] == p)
        later = [r for r in rows[k + 1 :] if r["offense_team_id"] == t]
        earlier = [r for r in reversed(rows[:k]) if r["offense_team_id"] == t]
        same = [r for r in later + earlier if r["period"] == rows[k]["period"] and r["count_as_possession"]]
        exempt |= {p, (same or [r for r in later + earlier if r["count_as_possession"]])[0]["possession_number"]}
    offense_sums = (
        sh.join(poss.select("possession_number", "offense_team_id"), on="possession_number")
        .filter(pl.col("team_id") == pl.col("offense_team_id"))
        .group_by("possession_number")
        .agg([pl.col(c).sum() for c in _SHOOT_COLS])
    )
    jj = poss.join(offense_sums, on="possession_number", how="left", suffix="_sh").with_columns(
        [pl.col(f"{c}_sh").fill_null(0) for c in _SHOOT_COLS]
    )
    bad = jj.filter(
        ~pl.col("possession_number").is_in(list(exempt)),
        pl.any_horizontal([pl.col(c) != pl.col(f"{c}_sh") for c in _SHOOT_COLS]),
    )
    assert bad.height == 0, bad.select("possession_number", *_SHOOT_COLS).to_dicts()[:5]


@pytest.mark.parametrize("game_id", GAMES)
def test_shooting_frame_player_boxscore_reconciliation(game_id):
    """Per-player fg3m/ftm sums == boxscore player rows (independent oracle)."""
    sh = build_possession_shooting(_enh(game_id))
    box = _box_player_shooting(_box(game_id))
    got = sh.group_by("player_id").agg(pl.col("fg3m").sum(), pl.col("ftm").sum()).to_dicts()
    for row in got:
        exp = box.get(row["player_id"])
        assert exp is not None, f"shooter {row['player_id']} missing from boxscore"
        assert row["fg3m"] == exp["fg3m"], row
        assert row["ftm"] == exp["ftm"], row


# ---------------------------------------------------------------------------
# Task 5: number_in_period, possession_start_type, count_as_possession
# ---------------------------------------------------------------------------

START_TYPES = {"OffDeadball", "OffTimeout", "OffMadeShot", "OffMissedShot", "OffLiveBallTurnover"}


@pytest.mark.parametrize("game_id", GAMES)
def test_new_possession_columns(game_id):
    poss = build_possessions(_enh(game_id))
    assert poss.schema["number_in_period"] == pl.Int64
    assert poss.schema["possession_start_type"] == pl.Utf8
    assert poss.schema["count_as_possession"] == pl.Boolean
    firsts = poss.sort("possession_number").group_by("period", maintain_order=True).first()
    assert firsts["number_in_period"].to_list() == [1] * firsts.height
    assert set(poss["possession_start_type"].unique().to_list()) <= START_TYPES
    assert set(firsts["possession_start_type"].to_list()) == {"OffDeadball"}
    not_counted = poss.filter(pl.col("count_as_possession") == False)  # noqa: E712
    for r in not_counted.to_dicts():
        assert r["start_seconds_remaining"] <= 2.0, r


def test_start_type_ft_sandwich_technical_asymmetry():
    """pbpstats applies the FT-sandwich technical carve-out asymmetrically.

    A boundary timeout followed by a same-clock *technical* FT:

    * as the PREVIOUS possession's boundary → suppressed (any same-clock FT is a
      sandwich; pbpstats ``previous_possession_has_timeout``, possession.py:185-189
      has no technical clause) → the start type falls through, NOT ``OffTimeout``.
    * inside the CURRENT possession → still counts (pbpstats
      ``possession_has_timeout``, possession.py:154-159, keeps
      ``and not is_technical_ft``) → ``OffTimeout``.

    Regression guard for the parity fix that split ``_is_ft_sandwich`` by
    ``exclude_technical``; not exercised by the committed fixtures.
    """
    made = {"event_type": "made_shot", "seconds_remaining": 100.0}
    timeout = {"event_type": "timeout", "seconds_remaining": 90.0}
    tech_ft = {"event_type": "free_throw", "sub_type": "Free Throw Technical", "seconds_remaining": 90.0}

    # PREVIOUS-possession boundary timeout, then this possession opens on a same-clock
    # technical FT → sandwich → timeout suppressed. Production invariant:
    # prev_end_row IS the previous group's last row (build_possessions:758), so here it
    # is the timeout itself. pbpstats' previous_possession_ending_event skips only
    # Substitutions (not Timeouts), so a suppressed boundary timeout falls through to
    # OffDeadball — NOT the made shot before it. Under the pre-fix code the technical FT
    # was wrongly treated as "not a sandwich", so the timeout counted → OffTimeout; this
    # assertion discriminates the fix.
    prev_rows = [made, timeout]
    cur_rows = [tech_ft, {"event_type": "made_shot", "seconds_remaining": 80.0}]
    assert _possession_start_type(timeout, prev_rows, cur_rows) == "OffDeadball"

    # CURRENT-possession timeout before a same-clock technical FT → carve-out
    # retained (possession_has_timeout keeps `and not is_technical_ft`) → OffTimeout.
    cur_rows_to = [timeout, tech_ft, {"event_type": "made_shot", "seconds_remaining": 80.0}]
    assert _possession_start_type(made, [made], cur_rows_to) == "OffTimeout"


def test_running_score_ignores_legacy_zero_score_rows():
    """Pre-2018 payloads report ``score_home``/``score_away`` as the literal
    string ``"0"`` on NON-scoring rows (rebounds, misses, substitutions); modern
    ones leave them blank.

    Reading ``"0"`` as a score reset the running score to zero on those rows.
    Possession points are a score DIFFERENCE, so the collapse produced
    possessions worth up to +/-140 points -- about 40% of pre-2018 possessions
    -- and wrecked the RAPM fit built on them.
    """
    from sportsdataverse.nba.nba_possession_flags import _with_running_score

    rows = _with_running_score(
        pl.DataFrame({"score_home": ["2", "0", "0", "4", "0"], "score_away": ["0"] * 5}).with_columns(
            game_id=pl.lit("g")
        )
    )
    assert rows.select("_home", "_away").rows() == [(2, 0), (2, 0), (2, 0), (4, 0), (4, 0)]


def test_running_score_tracks_modern_scores():
    """Each genuine increase is picked up, blank rows carry the last score."""
    from sportsdataverse.nba.nba_possession_flags import _with_running_score

    rows = _with_running_score(
        pl.DataFrame({"score_home": ["0", "3", "", "3", "5"], "score_away": ["0", "0", "", "2", "2"]}).with_columns(
            game_id=pl.lit("g")
        )
    )
    assert rows.select("_home", "_away").rows() == [(0, 0), (3, 0), (3, 0), (3, 2), (5, 2)]


LEGACY = FXROOT / "legacy_dialect"


@pytest.mark.parametrize("game_id", ["0020900009", "0020900017", "1021000022"])
def test_legacy_dialect_missed_free_throws_are_misses(game_id: str) -> None:
    """Pre-2017-18 pbp writes ``"0"`` on missed free throws; they must not count as makes.

    Real release rows (``legacy_dialect/README.md``): two 2009-10 NBA games and a 2010 WNBA one.
    The old score-string test read every free throw as made (the published release has
    ``ftm == fta`` in all three), so made-shot points ran over the final score. Each team's
    made-shot points now equal the schedule's final score.
    """
    from sportsdataverse.nba.nba_possession_rules import is_made_ft_row

    pbp = pl.read_parquet(LEGACY / "pbp_2010.parquet").filter(pl.col("game_id") == game_id)
    game = pl.read_parquet(LEGACY / "schedule_2010.parquet").filter(pl.col("game_id") == game_id).row(0, named=True)
    misses = pbp.filter((pl.col("event_type") == "free_throw") & pl.col("description").str.starts_with("MISS"))
    assert misses.height > 0
    assert (misses["score_home"] == "0").all() and (misses["score_away"] == "0").all()  # the legacy dialect
    assert not any(is_made_ft_row(r) for r in misses.to_dicts())
    poss = build_possessions(pbp)
    assert 0 < poss["ftm"].sum() < poss["fta"].sum()
    # a missed last free throw no longer ends the possession (the release ends 2, 11 and 3 on one)
    ends = poss.select(pl.col("end_order_index").cast(pl.Int64))
    assert (
        ends.join(
            misses.select(pl.col("order_index").cast(pl.Int64).alias("end_order_index")), on="end_order_index"
        ).height
        == 0
    )
    points = poss.with_columns((2 * pl.col("fg2m") + 3 * pl.col("fg3m") + pl.col("ftm")).alias("ms"))
    home = pl.col("offense_team_id") == game["home_team_id"]
    assert points.filter(home)["ms"].sum() == game["home_pts"]
    assert points.filter(~home)["ms"].sum() == game["away_pts"]


DEFENSE_SCORES = FXROOT / "defense_scores"


@pytest.mark.parametrize("game_id", ["0022500003", "0022500102", "0022500706"])
def test_defense_scores_are_credited_to_the_scoring_team(monkeypatch: pytest.MonkeyPatch, game_id: str) -> None:
    """A defense score inside the other team's possession is credited to the scorer's next possession.

    Real 2025-26 release rows (``defense_scores/README.md``): a technical FT, two FTs after a
    same-clock foul, and a basket after a shot the pbp logs past its team's shot-clock turnover.
    Each team's made-shot points now equal the schedule's final; the possession rows themselves
    (count, order, boundaries, ``count_as_possession``) are what they were without the credit.
    """
    pbp = pl.read_parquet(DEFENSE_SCORES / "pbp_2026.parquet").filter(pl.col("game_id") == game_id)
    game = (
        pl.read_parquet(DEFENSE_SCORES / "schedule_2026.parquet")
        .filter(pl.col("game_id") == game_id)
        .row(0, named=True)
    )
    ms = (2 * pl.col("fg2m") + 3 * pl.col("fg3m") + pl.col("ftm")).alias("ms")
    home = pl.col("offense_team_id") == game["home_team_id"]

    def totals(poss: pl.DataFrame) -> tuple[int, int]:
        x = poss.with_columns(ms)
        return x.filter(home)["ms"].sum(), x.filter(~home)["ms"].sum()

    poss = build_possessions(pbp)
    assert totals(poss) == (game["home_pts"], game["away_pts"])
    assert poss.filter(pl.col("points") != 2 * pl.col("fg2m") + 3 * pl.col("fg3m") + pl.col("ftm")).height == 0
    monkeypatch.setattr(npm, "credit_defense_scoring", lambda records, carries: None)
    before = build_possessions(pbp)
    assert totals(before) != (game["home_pts"], game["away_pts"])  # the published release's shortfall
    keys = ["possession_number", "offense_team_id", "start_order_index", "end_order_index", "count_as_possession"]
    assert before.select(keys).equals(poss.select(keys))
    # the credit lands on the scorer's next counted possession after the one it scored in, and nowhere else
    team = {"h": game["home_team_id"], "v": game["away_team_id"]}
    shots = pbp.filter(pl.col("event_type").is_in(["made_shot", "free_throw"])).select(
        pl.col("order_index").cast(pl.Int64), pl.col("location").replace_strict(team, default=0).alias("team")
    )
    rows = before.sort("possession_number").to_dicts()
    want = set()
    for k, r in enumerate(rows):
        inside = shots.filter(pl.col("order_index").is_between(r["start_order_index"], r["end_order_index"]))
        for t in set(inside.filter(pl.col("team") != r["offense_team_id"])["team"]):
            want.add(
                next(
                    x["possession_number"]
                    for x in rows[k + 1 :]
                    if x["offense_team_id"] == t and x["count_as_possession"]
                )
            )
    cols = [*SHOT_KEYS, "points"]
    moved = poss.join(before, on="possession_number", suffix="_b").filter(
        pl.any_horizontal([pl.col(c) != pl.col(f"{c}_b") for c in cols])
    )
    assert want and set(moved["possession_number"]) == want


@pytest.mark.parametrize(
    ("teams", "counted", "periods", "want"),
    [
        ([1, 2, 1, 1], [True, True, False, True], [1, 1, 1, 1], 3),  # the next counted row of the team
        ([1, 2, 1, 1], [True, True, False, False], [1, 1, 1, 1], 0),  # none later: the last earlier counted
        ([1, 2, 1, 1], [False, True, False, False], [1, 1, 1, 1], 2),  # none counted: the next row
        ([1, 2, 2, 2], [False, True, True, True], [1, 1, 1, 1], 0),  # the only row is earlier and uncounted
        ([1, 2, 1, 1], [True, True, True, True], [1, 1, 2, 2], 0),  # the same period beats a later period
    ],
)
def test_credit_defense_scoring_picks_the_receiving_row(
    teams: list[int], counted: list[bool], periods: list[int], want: int
) -> None:
    """Which row a carry lands on: the same period first, counted rows first, later rows first."""
    from sportsdataverse.nba.nba_possession_rules import credit_defense_scoring

    rows = [
        {"offense_team_id": t, "count_as_possession": c, "period": p, "points": 0, **dict.fromkeys(SHOT_KEYS, 0)}
        for t, c, p in zip(teams, counted, periods)
    ]
    credit_defense_scoring(rows, [(1, 1, 1, {**dict.fromkeys(SHOT_KEYS, 0), "fta": 1, "ftm": 1})])
    assert [k for k, r in enumerate(rows) if r["points"]] == [want]
    assert rows[want]["ftm"] == 1


REBOUND_WITHOUT_A_MISS = FXROOT / "rebound_without_a_miss"


@pytest.mark.parametrize(("game_id", "rebound"), [("0022500157", 467), ("0022500290", 235), ("0022501144", 54)])
def test_rebounds_that_follow_no_miss_do_not_open_a_possession(
    monkeypatch: pytest.MonkeyPatch, game_id: str, rebound: int
) -> None:
    """A rebound row after a make, a turnover or a steal no longer decides who has the ball.

    Real 2025-26 release rows (``rebound_without_a_miss/README.md``). Such a rebound opened a
    possession for its own team, so the other team's next basket was lost. Now a putback's rebound
    logged after it stays in the putback's possession, and any other one does not set the offense:
    each team's made-shot points equal the final, with the same number of possessions. (Crediting
    a defense score to the scorer would fix the totals too; this checks who has the ball.)
    """
    pbp = pl.read_parquet(REBOUND_WITHOUT_A_MISS / "pbp_2026.parquet").filter(pl.col("game_id") == game_id)
    game = (
        pl.read_parquet(REBOUND_WITHOUT_A_MISS / "schedule_2026.parquet")
        .filter(pl.col("game_id") == game_id)
        .row(0, named=True)
    )
    ms = (2 * pl.col("fg2m") + 3 * pl.col("fg3m") + pl.col("ftm")).alias("ms")
    home = pl.col("offense_team_id") == game["home_team_id"]

    def totals(poss: pl.DataFrame) -> tuple[int, int]:
        x = poss.with_columns(ms)
        return x.filter(home)["ms"].sum(), x.filter(~home)["ms"].sum()

    poss = build_possessions(pbp)
    assert totals(poss) == (game["home_pts"], game["away_pts"])
    loc = pbp.filter(pl.col("order_index") == rebound)["location"].item()
    reb_team = game["home_team_id"] if loc == "h" else game["away_team_id"]
    holder = poss.filter(pl.col("start_order_index") <= rebound, pl.col("end_order_index") >= rebound)
    assert holder.height == 1
    if game_id == "0022500157":  # the putback's own possession, which now ends on the rebound
        assert holder["offense_team_id"].item() == reb_team and holder["end_order_index"].item() == rebound
        # and the next possession starts off the putback, a made shot
        after = poss.filter(pl.col("possession_number") == holder["possession_number"].item() + 1)
        assert after["possession_start_type"].item() == "OffMadeShot"
    else:
        assert holder["offense_team_id"].item() != reb_team
    monkeypatch.setattr(npm, "rebound_can_set_offense", lambda ctx, i: True)
    monkeypatch.setattr(npm, "is_rebound_logged_after_its_putback", lambda rows, i: False)
    before = build_possessions(pbp)
    assert before.height == poss.height
    # without the fix, the possession holding the rebound is the rebounding team's (the release's error)
    was = before.filter(pl.col("start_order_index") <= rebound, pl.col("end_order_index") >= rebound)
    if game_id == "0022500157":
        assert was["start_order_index"].item() == rebound  # a phantom possession opened on the rebound
    else:
        assert was["offense_team_id"].item() == reb_team


def test_a_rebound_that_follows_no_miss_sets_the_offense_when_nothing_else_can(monkeypatch: pytest.MonkeyPatch) -> None:
    """The last group of a game: a team field-goal attempt at 0.3 s, a team rebound, the period end.

    Real 2025-26 rows (``rebound_without_a_miss/README.md``, game ``0022500119``). The rebound follows
    no miss, but no other row of the group has a side, so it still names the offense (DAL, home) and
    the possession is kept, as it was before.
    """
    pbp = pl.read_parquet(REBOUND_WITHOUT_A_MISS / "pbp_2026.parquet").filter(pl.col("game_id") == "0022500119")
    game = (
        pl.read_parquet(REBOUND_WITHOUT_A_MISS / "schedule_2026.parquet")
        .filter(pl.col("game_id") == "0022500119")
        .row(0, named=True)
    )
    poss = build_possessions(pbp)
    last = poss.filter(pl.col("start_order_index") == 486)
    assert last.height == 1 and last["offense_team_id"].item() == game["home_team_id"]
    monkeypatch.setattr(npm, "rebound_can_set_offense", lambda ctx, i: True)
    assert build_possessions(pbp).height == poss.height


def test_a_defense_violation_does_not_name_the_offense() -> None:
    """The end of the 1st half of ``0022500108`` NYK @ MIA: a Knicks delay of game, a Heat heave, a team rebound.

    Real 2025-26 rows (``rebound_without_a_miss/README.md``). The feed files an offensive violation
    as a turnover, so the ``violation`` row is the defense's; the heave names the offense (MIA,
    home), as in the four such NBA 2025-26 groups. Points and the possession count are unchanged.
    """
    pbp = pl.read_parquet(REBOUND_WITHOUT_A_MISS / "pbp_2026.parquet").filter(pl.col("game_id") == "0022500108")
    game = (
        pl.read_parquet(REBOUND_WITHOUT_A_MISS / "schedule_2026.parquet")
        .filter(pl.col("game_id") == "0022500108")
        .row(0, named=True)
    )
    poss = build_possessions(pbp)
    holder = poss.filter(pl.col("start_order_index") <= 255, pl.col("end_order_index") >= 255)
    assert holder.height == 1 and holder["offense_team_id"].item() == game["home_team_id"]
    ms = 2 * pl.col("fg2m") + 3 * pl.col("fg3m") + pl.col("ftm")
    home = pl.col("offense_team_id") == game["home_team_id"]
    assert (poss.filter(home).select(ms.sum()).item(), poss.filter(~home).select(ms.sum()).item()) == (
        game["home_pts"],
        game["away_pts"],
    )


MISLABELED_SIDE = FXROOT / "mislabeled_side"


@pytest.mark.parametrize("game_id", ["0029600879", "0029600880"])
def test_a_row_filed_under_the_wrong_side_does_not_pick_the_teams(game_id: str) -> None:
    """One row filed under the other team's side no longer decides home and away.

    Real 1996-97 release rows (``mislabeled_side/README.md``). In ``0029600879`` (MIA @ CHH) one
    Heat steal carries ``location='h'``, so the home side held two team ids and the first one,
    the Heat, became home as well as away: every possession went to the Heat. The teams now come
    from the row counts, in any row order, and each team's made-shot points equal the final.
    ``0029600880`` (VAN @ TOR, clean sides) is the control.
    """
    pbp = pl.read_parquet(MISLABELED_SIDE / "pbp_1997.parquet").filter(pl.col("game_id") == game_id)
    game = (
        pl.read_parquet(MISLABELED_SIDE / "schedule_1997.parquet")
        .filter(pl.col("game_id") == game_id)
        .row(0, named=True)
    )
    want = (game["home_team_id"], game["away_team_id"])
    assert _resolve_teams(pbp) == want
    assert _resolve_teams(pbp.reverse()) == want
    assert _resolve_teams(pbp.sample(fraction=1.0, shuffle=True, seed=7)) == want

    poss = build_possessions(pbp)
    assert set(poss["offense_team_id"]) == set(want)
    ms = (2 * pl.col("fg2m") + 3 * pl.col("fg3m") + pl.col("ftm")).sum()
    home = pl.col("offense_team_id") == game["home_team_id"]
    assert (poss.filter(home).select(ms).item(), poss.filter(~home).select(ms).item()) == (
        game["home_pts"],
        game["away_pts"],
    )
    counted = poss.filter(pl.col("count_as_possession")).group_by("offense_team_id").len()
    assert abs(counted["len"].max() - counted["len"].min()) <= 1  # possessions alternate


@pytest.mark.parametrize(
    ("rows", "want"),
    [
        ([("h", 1, 5), ("v", 2, 5)], (1, 2)),  # clean sides
        ([("h", 1, 5), ("h", 2, 1), ("v", 2, 5)], (1, 2)),  # one away row filed home (the 0029600879 shape)
        ([("h", 1, 5), ("v", 2, 5), ("v", 1, 1)], (1, 2)),  # one home row filed away
        ([("h", 2, 1), ("h", 1, 1), ("v", 2, 3)], (1, 2)),  # a home tie: the pair must differ
        ([("h", 3, 3), ("h", 1, 3), ("v", 2, 5)], (1, 2)),  # a home tie between valid pairs: the smaller home id
        ([("h", 1, 5), ("v", 3, 3), ("v", 2, 3)], (1, 2)),  # an away tie between valid pairs: the smaller away id
        # the same team leads both sides: the distinct pair with the most rows wins, (2, 1) at 4 + 6
        ([("h", 1, 5), ("h", 2, 4), ("v", 1, 6), ("v", 2, 1)], (2, 1)),
        ([("h", 1, 3)], (1, 0)),  # no away rows: 0, which build_possessions treats as no game
        ([("h", 1, 3), ("v", 1, 3)], (1, 0)),  # both sides carry the same single team
        ([], (0, 0)),
    ],
)
def test_resolve_teams_picks_the_best_supported_distinct_pair(rows: list[tuple[str, int, int]], want: tuple) -> None:
    """Each side is its most frequent team, the two must differ, and ties go to the smaller id."""
    df = pl.DataFrame(
        [{"location": loc, "team_id": team} for loc, team, n in rows for _ in range(n)],
        schema={"location": pl.String, "team_id": pl.Int64},
    )
    assert _resolve_teams(df) == want


def test_epv_and_the_possession_engine_agree_on_the_home_team() -> None:
    """EPV's event states take the home team from the same resolver as the possessions.

    Sourcery on #1462: EPV picked home as the ``mode()`` of the ``'h'`` rows and the engine by
    row counts with a smaller-id tie-break, so a tie or a misfiled row could make them disagree.
    """
    from sportsdataverse.nba.nba_epv import _scored_events

    pbp = pl.read_parquet(MISLABELED_SIDE / "pbp_1997.parquet")
    homes = dict(_scored_events(pbp).select("game_id", "home_team_id").unique().iter_rows())
    for game_id in ("0029600879", "0029600880"):
        assert homes[game_id] == _resolve_teams(pbp.filter(pl.col("game_id") == game_id))[0]


def test_luck_adjustment_keeps_possessions_aligned_after_dropping_an_incomplete_lineup():
    from sportsdataverse.nba.nba_rapm_variants import luck_adjusted_response, nba_la_rapm

    game_id = "0022200001"
    oncourt, events = _oncourt(game_id)
    home, _ = boxscore_home_away(_box(game_id))
    possessions = attach_possession_lineups(build_possessions(events), oncourt, events, home_team_id=home)
    shooting = build_possession_shooting(events)
    adjusted = luck_adjusted_response(possessions, shooting)
    assert adjusted.select(possessions.columns).equals(possessions)
    assert (adjusted["la_points"] != adjusted["points"]).any()

    # Withhold the first lineup slot. The fit should discard precisely this possession.
    incomplete = possessions.with_columns(
        pl.when(pl.col("possession_number") != possessions["possession_number"][0])
        .then(pl.col("off_player_1"))
        .alias("off_player_1")
    )
    assert nba_la_rapm(incomplete, shooting).equals(nba_la_rapm(possessions.slice(1), shooting))
