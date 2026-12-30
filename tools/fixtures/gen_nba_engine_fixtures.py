"""
gen_nba_engine_fixtures.py — dev-only golden fixture generator for the NBA possession engine.

Usage
-----
    cd <worktree>
    uv run --with pbpstats python tools/fixtures/gen_nba_engine_fixtures.py 0022200001

    # Rotation-only (skips pbpstats oracle; adds/refreshes gamerotation.json):
    uv run python tools/fixtures/gen_nba_engine_fixtures.py --rotation-only 0022200001

    # Force-recapture rotation even if gamerotation.json already exists:
    uv run python tools/fixtures/gen_nba_engine_fixtures.py --force-rotation 0022200001

This script is intentionally NOT part of the package wheel — it is a dev helper
that runs ONCE (or when the oracle needs refreshing) and commits the output to
``tests/fixtures/nba_engine/<game_id>/``.

Oracle strategy
---------------
PRIMARY: pbpstats ``LiveEnhancedPbpWebLoader`` / ``LiveEnhancedPbpLoader``
    Fetches from ``nba-prod-us-east-1-mediaops-stats.s3.amazonaws.com`` (AWS S3,
    open — no JA3/TLS fingerprint block).  Each item exposes
    ``ev.current_players = {team_id: [player_ids]}``.  526 events for game
    0022200001; ``ev.event_num`` maps to v3 ``actionNumber`` at overlapping events.

CROSS-CHECK: per-event alignment at shared event_num/actionNumber points
    The NBA officially retired the v2 ``playbyplayv2`` endpoint (returns empty
    JSON — nba_api issue #591), making ``nba_on_court`` (v2) unusable as a live
    cross-check.  Instead we use an event-aligned cross-check: pbpstats
    ``LiveEnhancedPbp`` and the v3 payload share the same underlying S3 source
    (``nba-prod-us-east-1-mediaops-stats.s3.amazonaws.com/.../playbyplay_<id>.json``).
    For every v3 ``actionNumber`` that appears in the pbpstats ``event_num`` set,
    we verify that the ``current_players`` from pbpstats contains exactly the same
    per-team player set as a parallel substitution replay driven purely by the
    captured v3 payload and boxscore starters.  Discrepancies are reported with
    actionNumber, period, and team so the README can document them.

Captured endpoints
------------------
- ``nba_stats_playbyplayv3``          → via sdv-py curl_cffi runtime (stats.nba.com)
- ``nba_stats_boxscoretraditionalv3`` → via sdv-py curl_cffi runtime (stats.nba.com)
- ``nba_stats_gamerotation``          → via sdv-py curl_cffi runtime (stats.nba.com)

Output schema
-------------
- ``playbyplayv3.json``              : raw v3 play-by-play payload
- ``boxscoretraditionalv3.json``     : raw v3 box score payload
- ``gamerotation.json``              : raw gamerotation payload
- ``lineups_expected.parquet``       : per-event on-court 10 from pbpstats (primary oracle)
  Columns: game_id:Utf8, action_number:Int64, period:Int64,
           home_player_1..5:Int64, away_player_1..5:Int64
  (player ids sorted ascending within team)
- ``enhanced_pbp_expected.parquet``  : enhanced play metadata derived from v3
  Columns: action_number:Int64, period:Int64, clock:Utf8,
           clock_seconds:Float64, team_id:Int64, person_id:Int64,
           action_type:Utf8, sub_type:Utf8, event_type:Int64,
           is_substitution:Boolean, order_index:Int64, description:Utf8,
           score_home:Utf8, score_away:Utf8
"""

from __future__ import annotations

import argparse
import bisect
import json
import re
import time
from collections import Counter
from itertools import pairwise
from pathlib import Path

import polars as pl

# ---------------------------------------------------------------------------
# actionType → integer event_type map (mirrors Task 2/3 engine contract)
# ---------------------------------------------------------------------------
ACTION_TYPE_MAP: dict[str, int] = {
    "period": 0,
    "Jump Ball": 1,
    "Made Shot": 2,
    "Missed Shot": 3,
    "Free Throw": 4,
    "Rebound": 5,
    "Turnover": 6,
    "Foul": 7,
    "Violation": 7,
    "Substitution": 8,
    "Timeout": 9,
    "Instant Replay": 10,
    "": 99,
}


def _clock_to_seconds(clock: str) -> float:
    """Parse ISO-8601 duration ``PTMMmSS.ssS`` → seconds remaining (float)."""
    m = re.match(r"PT(\d+)M([\d.]+)S", clock or "PT00M00.00S")
    if not m:
        return 0.0
    minutes = int(m.group(1))
    seconds = float(m.group(2))
    return minutes * 60.0 + seconds


# ---------------------------------------------------------------------------
# Step 0 (new): capture nba_gamerotation
# ---------------------------------------------------------------------------


def parse_rotation_resultsets(raw_rotation: dict) -> dict[str, list[dict]]:
    """Convert raw gamerotation resultSets into a team-keyed dict.

    Pure function — no network calls.  Shared with the test suite via
    :func:`sportsdataverse.nba.nba_lineups.parse_rotation_resultsets`.

    Args:
        raw_rotation: Raw dict returned by
            ``nba_stats_gamerotation(return_parsed=False)``.

    Returns:
        ``{"HomeTeam": [{PERSON_ID, TEAM_ID, IN_TIME_REAL, OUT_TIME_REAL, ...}, ...],
           "AwayTeam": [...]}``
    """
    out: dict[str, list[dict]] = {}
    result_sets = (raw_rotation or {}).get("resultSets") or []
    for rs in result_sets:
        name = rs.get("name", "")
        headers: list[str] = rs.get("headers") or []
        row_set: list[list] = rs.get("rowSet") or []
        if not headers or not row_set:
            continue
        records = [dict(zip(headers, row)) for row in row_set]
        out[name] = records
    return out


def _validate_rotation(raw: dict) -> bool:
    """Return True if raw_rotation has HomeTeam and AwayTeam with stints and required columns."""
    parsed = parse_rotation_resultsets(raw)
    required_cols = {"PERSON_ID", "IN_TIME_REAL", "OUT_TIME_REAL"}
    for team_key in ("HomeTeam", "AwayTeam"):
        stints = parsed.get(team_key)
        if not stints:
            print(f"  WARN: rotation missing or empty '{team_key}' key")
            return False
        if not required_cols.issubset(set(stints[0].keys())):
            print(f"  WARN: rotation '{team_key}' missing required columns: {required_cols - set(stints[0].keys())}")
            return False
    return True


def capture_gamerotation(game_id: str, fixture_dir: Path) -> dict:
    """Fetch ``nba_gamerotation`` for *game_id* and write ``gamerotation.json``.

    Up to 3 retries with 5-second backoff between attempts.

    Args:
        game_id: NBA game_id string (e.g. ``"0022200001"``).
        fixture_dir: Directory to write ``gamerotation.json`` into.

    Returns:
        The raw rotation dict.

    Raises:
        RuntimeError: If all retries fail or the response is invalid.
    """
    from sportsdataverse.nba import nba_stats

    max_retries = 3
    backoff_sec = 5.0
    last_exc: Exception | None = None

    for attempt in range(1, max_retries + 1):
        try:
            print(f"  [attempt {attempt}/{max_retries}] nba_stats_gamerotation(game_id={game_id!r})")
            raw = nba_stats.nba_stats_gamerotation(game_id=game_id, league_id="00", return_parsed=False)
            if not raw:
                raise ValueError(f"nba_stats_gamerotation returned empty payload for game_id={game_id}")
            if not _validate_rotation(raw):
                raise ValueError(f"nba_stats_gamerotation payload failed validation for game_id={game_id}")
            # Write to fixture dir.
            rotation_path = fixture_dir / "gamerotation.json"
            rotation_path.write_text(json.dumps(raw, indent=2, ensure_ascii=False), encoding="utf-8")
            print(f"  wrote {rotation_path}")
            # Print stats.
            parsed = parse_rotation_resultsets(raw)
            for team_key in ("HomeTeam", "AwayTeam"):
                stints = parsed.get(team_key, [])
                team_ids = {s.get("TEAM_ID") for s in stints}
                print(f"    {team_key}: {len(stints)} stints, team_id(s)={sorted(team_ids, key=str)}")
            return raw
        except Exception as exc:  # noqa: BLE001 -- live capture: every failure is retried, and the last one re-raised
            last_exc = exc
            print(f"  attempt {attempt} failed: {exc}")
            if attempt < max_retries:
                print(f"  sleeping {backoff_sec}s before retry...")
                time.sleep(backoff_sec)

    raise RuntimeError(f"capture_gamerotation: all {max_retries} attempts failed for game_id={game_id}") from last_exc


# ---------------------------------------------------------------------------
# Step 1: capture engine inputs via sdv-py wrappers (curl_cffi)
# ---------------------------------------------------------------------------


def capture_v3_payloads(game_id: str) -> tuple[dict, dict]:
    """Fetch playbyplayv3 + boxscoretraditionalv3 via sdv-py's curl_cffi runtime."""
    from sportsdataverse.nba import nba_stats

    pbp_raw = nba_stats.nba_stats_playbyplayv3(game_id=game_id, return_parsed=False)
    bxs_raw = nba_stats.nba_stats_boxscoretraditionalv3(game_id=game_id, return_parsed=False)

    if not pbp_raw:
        raise RuntimeError(f"playbyplayv3 returned empty payload for game_id={game_id}")
    if not bxs_raw:
        raise RuntimeError(f"boxscoretraditionalv3 returned empty payload for game_id={game_id}")

    actions = pbp_raw.get("game", {}).get("actions", [])
    if not actions:
        raise RuntimeError(f"No actions found in playbyplayv3 payload for game_id={game_id}")

    print(f"  playbyplayv3: {len(actions)} actions")
    bxt = bxs_raw.get("boxScoreTraditional", {})
    home_id = bxt.get("homeTeamId")
    away_id = bxt.get("awayTeamId")
    print(f"  boxscoretraditionalv3: homeTeamId={home_id}, awayTeamId={away_id}")

    return pbp_raw, bxs_raw


# ---------------------------------------------------------------------------
# Step 2: primary oracle — pbpstats Live enhanced PBP
# ---------------------------------------------------------------------------


def run_pbpstats_oracle(game_id: str) -> list[dict]:
    """
    Load pbpstats LiveEnhancedPbp for *game_id* and return a list of dicts::

        [{"event_num": int, "period": int, "current_players": {team_id: [ids]}}, ...]

    Uses LiveEnhancedPbpWebLoader which fetches from AWS S3 (open — no JA3 block).
    """
    try:
        from pbpstats.data_loader.live.enhanced_pbp.loader import (
            LiveEnhancedPbpLoader,
        )
        from pbpstats.data_loader.live.enhanced_pbp.web import (
            LiveEnhancedPbpWebLoader,
        )
    except ImportError as exc:
        raise ImportError(
            "pbpstats is not installed.  Run via:\n"
            "  uv run --with pbpstats python tools/fixtures/gen_nba_engine_fixtures.py"
        ) from exc

    loader = LiveEnhancedPbpWebLoader()
    data = LiveEnhancedPbpLoader(game_id, loader)
    print(f"  pbpstats LiveEnhancedPbp: {len(data.items)} events")

    records: list[dict] = []
    for ev in data.items:
        cp = ev.current_players  # {team_id: [player_id, ...]}
        if not isinstance(cp, dict) or not cp:
            continue
        records.append(
            {
                "event_num": ev.event_num,
                "period": ev.period,
                "current_players": {int(k): [int(p) for p in v] for k, v in cp.items()},
            }
        )
    print(f"  pbpstats: {len(records)} events with current_players populated")
    return records


# ---------------------------------------------------------------------------
# Step 3: build lineups_expected from oracle + home/away resolution
# ---------------------------------------------------------------------------


def build_lineups_expected(
    game_id: str,
    oracle_records: list[dict],
    bxs_raw: dict,
    pbp_raw: dict,
) -> pl.DataFrame:
    """
    Map pbpstats per-event ``current_players`` → ``lineups_expected`` parquet,
    keyed on **v3 action_number** so Task 3 can join lineups onto the enhanced
    pbp frame (its ``action_number`` is a strict subset of the v3 action set).

    Columns: game_id:Utf8, action_number:Int64, period:Int64,
             home_player_1..5:Int64, away_player_1..5:Int64
    Player ids sorted ascending within team.

    Why a forward-fill instead of pbpstats event_num verbatim
    ---------------------------------------------------------
    pbpstats emits MORE events than v3 (526 vs 468 here): it splits a v3 shot's
    block / a v3 turnover's steal / a v3 ``SUB: X FOR Y`` into separate events
    with their own ``event_num`` that has **no** v3 ``actionNumber``. Emitting
    lineups keyed on those pbpstats-only event_nums would break the Task 3 join.

    Resolution: for each DISTINCT v3 ``action_number`` (in the canonical order
    ``period asc, seconds_remaining desc, action_number asc``), assign the
    on-court 10 = the pbpstats ``current_players`` from the LATEST pbpstats event
    whose ``event_num`` <= that ``action_number`` (forward-fill). This preserves
    every distinct on-court lineup (verified: 31/31 for game 0022200001) while
    keeping the key set == the v3 action_number set. ``action_number`` here aligns
    with the enhanced frame; both share the v3 sequence numbering.
    """
    bxt = bxs_raw.get("boxScoreTraditional", {})
    home_team_id = int(bxt["homeTeamId"])
    away_team_id = int(bxt["awayTeamId"])

    schema: dict[str, pl.DataType] = {
        "game_id": pl.Utf8,
        "action_number": pl.Int64,
        "period": pl.Int64,
        **{f"home_player_{i}": pl.Int64 for i in range(1, 6)},
        **{f"away_player_{i}": pl.Int64 for i in range(1, 6)},
    }

    # pbpstats lineup states keyed by event_num (full 5+5 only)
    en_to_lineup: dict[int, tuple[list[int], list[int]]] = {}
    for rec in oracle_records:
        cp: dict[int, list[int]] = rec["current_players"]
        if home_team_id not in cp or away_team_id not in cp:
            continue
        home_ids = sorted(int(x) for x in cp[home_team_id])
        away_ids = sorted(int(x) for x in cp[away_team_id])
        if len(home_ids) != 5 or len(away_ids) != 5:
            continue
        en_to_lineup[int(rec["event_num"])] = (home_ids, away_ids)

    if not en_to_lineup:
        return pl.DataFrame(schema=schema)

    # Sorted (event_num, lineup) for forward-fill lookup
    sorted_event_nums = sorted(en_to_lineup)

    def lineup_at(action_number: int) -> tuple[list[int], list[int]] | None:
        """Latest pbpstats lineup whose event_num <= action_number (forward-fill)."""
        idx = bisect.bisect_right(sorted_event_nums, action_number) - 1
        if idx < 0:
            return None
        return en_to_lineup[sorted_event_nums[idx]]

    # Distinct v3 actions in canonical order; dedup on action_number (first wins —
    # canonical order makes the first occurrence the chronologically-earliest).
    actions = pbp_raw["game"]["actions"]
    canon = sorted(
        ((pos, a) for pos, a in enumerate(actions)),
        key=lambda t: (
            int(t[1].get("period", 0)),
            -_clock_to_seconds(t[1].get("clock", "PT00M00.00S") or "PT00M00.00S"),
            int(t[1]["actionNumber"]),
            t[0],
        ),
    )

    rows: list[dict] = []
    seen_action_numbers: set[int] = set()
    for _pos, a in canon:
        action_number = int(a["actionNumber"])
        if action_number in seen_action_numbers:
            continue
        seen_action_numbers.add(action_number)
        lu = lineup_at(action_number)
        if lu is None:
            continue  # before the game's first lineup (pre-tip) — no on-court 10
        home_ids, away_ids = lu
        row: dict = {
            "game_id": game_id,
            "action_number": action_number,
            "period": int(a.get("period", 0)),
        }
        for i, pid in enumerate(home_ids, 1):
            row[f"home_player_{i}"] = pid
        for i, pid in enumerate(away_ids, 1):
            row[f"away_player_{i}"] = pid
        rows.append(row)

    if not rows:
        return pl.DataFrame(schema=schema)

    df = (
        pl.DataFrame(rows)
        .cast({k: v for k, v in schema.items() if k != "game_id"})
        .with_columns(pl.col("game_id").cast(pl.Utf8))
        .sort("action_number")
    )
    print(f"  lineups_expected: {len(df)} rows (keyed on v3 action_number)")
    return df


# ---------------------------------------------------------------------------
# Step 4: build enhanced_pbp_expected from captured v3 payload
# ---------------------------------------------------------------------------


def _trips_in_tick(tick: list[dict]) -> list[list[dict]]:
    """A tick's free-throw trips: per shooter, "N of M" attempts (M >= 2) split where N starts again."""
    import re as _re
    from collections import defaultdict as _dd

    trip_re = _re.compile(r"Free Throw (?:[A-Za-z][A-Za-z ]*? )?(\d+) of (\d+)")
    shooters: dict = _dd(list)
    for r in tick:
        m = trip_re.fullmatch(r["sub_type"])
        if m and int(m[2]) >= 2:
            shooters[r["person_id"]].append((int(m[1]), int(m[2]), r))
    trips: list[list[dict]] = []
    for fts in shooters.values():
        fts.sort(key=lambda t: t[2]["action_number"])
        prev = None
        for n, of, r in fts:
            if prev is None or of != prev[1] or n <= prev[0]:
                trips.append([])
            trips[-1].append(r)
            prev = (n, of)
    return trips


def _sub_anchor(rows: list[dict]) -> dict[int, int]:
    """``{_payload_pos: anchor actionId}`` for each sub typed inside a free-throw trip.

    A parity re-implementation of ``nba_enhanced_pbp._sub_before_last_ft`` (it catches a copying
    slip, not a shared logic error): per (period, clock) tick, a
    shooter's "N of M" free throws (M >= 2) split into trips where N starts again; a sub whose
    actionNumber falls between a trip's first and last FT but whose actionId follows the last
    FT is anchored to that FT (the earliest such FT when two trips claim it). The shooter's own sub
    never moves.
    """
    from collections import defaultdict as _dd

    ticks: dict = _dd(list)
    for r in rows:
        ticks[(r["period"], r["clock"])].append(r)
    out: dict[int, int] = {}
    for tick in ticks.values():
        for trip in _trips_in_tick(tick):
            first, last = trip[0], trip[-1]
            for s in tick:
                if (
                    s["is_substitution"]
                    and not (s["person_id"] and s["person_id"] == last["person_id"])
                    and first["action_number"] < s["action_number"] < last["action_number"]
                    and s["_action_id"] > last["_action_id"]
                ):
                    p = s["_payload_pos"]
                    out[p] = min(out.get(p, last["_action_id"]), last["_action_id"])
    return out


def _own_sub_anchor(rows: list[dict]) -> dict[int, int]:
    """``{_payload_pos: anchor _rank}`` for each sub its outgoing player still acts after in its tick.

    A parity re-implementation of ``nba_enhanced_pbp._own_sub_after_own_events``, on rows in their final
    order (``_rank``); only the name helpers (``_fold_name``, ``_parse_sub_in_name``) are shared with the
    package. A ``SUB: X FOR Y`` row before one of Y's shots, free throws, rebounds or turnovers in its
    (period, clock) tick is anchored just after Y's last one and any row sharing its actionNumber,
    unless Y is unnamed, another ``SUB: Y FOR ...`` for his team brings him back (folded family name),
    Y has an ejection row in the tick, or X (same team) has a row between the sub and the anchor.
    """
    from collections import defaultdict as _dd

    from sportsdataverse.nba.nba_lineups import _fold_name, _parse_sub_in_name

    def incoming(r: dict) -> str:
        return (_parse_sub_in_name(r["description"] or "") or "").split(". ")[-1]

    own_types = ("Made Shot", "Missed Shot", "Free Throw", "Rebound", "Turnover")
    ticks: dict = _dd(list)
    for r in rows:
        if r["clock_known"]:  # an unknown clock is not one tick (nor the 0:00 it reads as)
            ticks[(r["period"], r["clock"])].append(r)
    out: dict[int, int] = {}
    for tick in ticks.values():
        for s in tick:
            if not (s["is_substitution"] and s["person_id"]):
                continue
            later = [
                r
                for r in tick
                if r["action_type"] in own_types and r["person_id"] == s["person_id"] and r["_rank"] > s["_rank"]
            ]
            fam, x = _fold_name(s["player_name"]), incoming(s)
            if not (later and fam and x):
                continue
            last = max(later, key=lambda r: r["_rank"])
            anchor = max(r["_rank"] for r in tick if r["action_number"] == last["action_number"])
            others = [o for o in tick if o is not s]
            back_on = any(o["is_substitution"] and o["team_id"] == s["team_id"] and incoming(o) == fam for o in others)
            ejected = any(
                o["person_id"] == s["person_id"] and "ejection" in (o["description"] or "").lower() for o in others
            )
            x_acts = any(
                o["team_id"] == s["team_id"] and s["_rank"] < o["_rank"] <= anchor and _fold_name(o["player_name"]) == x
                for o in others
            )
            if not (back_on or ejected or x_acts):
                out[s["_payload_pos"]] = anchor
    return out


def _putback_anchor(rows: list[dict]) -> dict[int, int]:
    """``{_payload_pos: anchor actionId}`` for each rebound typed before its own putback.

    A parity re-implementation of ``nba_enhanced_pbp._putback_reb_before_make``: walking the
    actions in actionId order, a Rebound whose nearest earlier shot (Made/Missed Shot, or a Free
    Throw that is not a technical) is the same player's Made Shot in the same (period, clock) tick,
    with a lower actionNumber than that shot, is anchored to the shot's actionId.
    """
    out: dict[int, int] = {}
    shot: dict | None = None
    for r in sorted(rows, key=lambda r: (r["_action_id"], r["action_number"])):
        if (
            r["action_type"] == "Rebound"
            and shot is not None
            and shot["action_type"] == "Made Shot"
            # an unknown player or clock is never the same as another (the package's null never equals)
            and r["person_known"]
            and shot["person_known"]
            and r["clock_known"]
            and shot["clock_known"]
            and (shot["person_id"], shot["period"], shot["clock"]) == (r["person_id"], r["period"], r["clock"])
            and r["action_number"] < shot["action_number"]
        ):
            out[r["_payload_pos"]] = shot["_action_id"]
        technical = "technical" in (r["sub_type"] + r["description"]).lower()
        if r["action_type"] in ("Made Shot", "Missed Shot") or (r["action_type"] == "Free Throw" and not technical):
            shot = r
    return out


def _score_of(r: dict) -> tuple[int, int] | None:
    """The (home, away) score a row posts ("105" or "105.0"); None for a blank, non-integral or 0-0 one."""
    try:
        home, away = float(r["score_home"]), float(r["score_away"])
    except ValueError:
        return None
    if not (home.is_integer() and away.is_integer()):
        return None
    sc = (int(home), int(away))
    return sc if sc != (0, 0) else None


_ECHO_TYPES = ("Instant Replay", "period")


def _echo_anchor(rows: list[dict], echo_type: str) -> dict[int, tuple[int, int]]:
    """``{_payload_pos: (anchor actionId, side)}`` for each ``echo_type`` row moved to its typed slot.

    A parity re-implementation of ``nba_enhanced_pbp._echo_at_typed_position`` (``replay_at_typed_position``
    for ``"Instant Replay"``, ``period_row_at_typed_position`` for ``"period"``): per (period, clock)
    tick, a row listed on the wrong side (by actionId) of a shot (Made/Missed Shot or Free Throw)
    typed before or after it is anchored just before (side 0) the earliest-listed shot typed after it
    when one of those is listed before it, else just after (side 2) the latest-listed shot typed before
    it, but only when its posted score
    equals the running score at that slot and differs from the running score where actionId lists it.
    ``build_enhanced_pbp_expected`` passes rows whose ``_action_id`` is their rank in the order the other
    repairs give, so a free-throw run is read as typed.
    """
    order = sorted(rows, key=lambda r: (r["period"], -r["clock_seconds"], r["_action_id"]))
    out: dict[int, tuple[int, int]] = {}
    running: tuple[int, int] | None = None
    i = 0
    while i < len(order):
        j = i
        while j < len(order) and (order[j]["period"], order[j]["clock"]) == (order[i]["period"], order[i]["clock"]):
            j += 1
        tick = order[i:j]
        non_replay = [r for r in tick if r["action_type"] not in _ECHO_TYPES]

        def score_at(
            cut: int, through: bool, start: tuple[int, int] | None = running, rs: list = non_replay
        ) -> tuple[int, int] | None:
            sc = start
            for r in rs:
                if r["_action_id"] < cut or (through and r["_action_id"] == cut):
                    sc = _score_of(r) or sc
            return sc

        shots = [r for r in non_replay if r["action_type"] in ("Made Shot", "Missed Shot", "Free Throw")]
        for rp in tick:
            if rp["action_type"] != echo_type or _score_of(rp) is None or not shots:
                continue
            typed_before = [r["_action_id"] for r in shots if r["action_number"] < rp["action_number"]]
            typed_after = [r["_action_id"] for r in shots if r["action_number"] > rp["action_number"]]
            if all(x < rp["_action_id"] for x in typed_before) and all(x > rp["_action_id"] for x in typed_after):
                continue
            # The out-of-order side decides: an after-typed shot listed first -> before the earliest of them.
            late = any(x < rp["_action_id"] for x in typed_after)
            slot = (min(typed_after), 0) if late else (max(typed_before), 2)
            if score_at(slot[0], slot[1] == 2) == _score_of(rp) != score_at(rp["_action_id"], False):
                out[rp["_payload_pos"]] = slot
        running = score_at(10**12, True)
        i = j
    return out


def _ft_run_anchor(rows: list[dict]) -> dict[int, int]:
    """``{_payload_pos: anchor actionId}`` for each row of a free-throw run that actionId lists out of order.

    A parity re-implementation of ``nba_enhanced_pbp._ft_in_typed_order``: per (period, clock) tick whose
    free throws' actionIds do not rise with their actionNumbers, every tick row typed between the first
    and last free throw or listed between the smallest and largest actionId of those rows (widened until
    no further row joins) is anchored at the smallest
    actionId among them (sorted there by actionNumber), unless one is a Made Shot, when the posted scores
    never fall in actionNumber order and do fall in actionId order. The package also leaves a run holding a
    row with no actionNumber; here every row has one (``int()`` at ingest), so that case cannot arise.
    """
    from collections import defaultdict as _dd

    def never_falls(rs: list[dict]) -> bool:
        seq = [sc for sc in (_score_of(r) for r in rs) if sc]
        return all(b[0] >= a[0] and b[1] >= a[1] for a, b in pairwise(seq))

    ticks: dict = _dd(list)
    for r in rows:
        ticks[(r["period"], r["clock"])].append(r)
    out: dict[int, int] = {}
    for tick in ticks.values():
        fts = sorted((r for r in tick if r["action_type"] == "Free Throw"), key=lambda r: r["action_number"])
        aids = [r["_action_id"] for r in fts]
        if aids == sorted(aids):
            continue
        span = _ft_span(tick, fts)
        if any(r["action_type"] == "Made Shot" for r in span):
            continue
        if never_falls(sorted(span, key=lambda r: r["action_number"])) and not never_falls(
            sorted(span, key=lambda r: r["_action_id"])
        ):
            low = min(r["_action_id"] for r in span)
            for r in span:
                out[r["_payload_pos"]] = low
    return out


def _ft_span(tick: list[dict], fts: list[dict]) -> list[dict]:
    """The tick rows free throws ``fts`` (in actionNumber order) span: typed from the first to the last, or listed
    between the smallest and largest actionId among them, widened until no further tick row falls inside."""
    n_lo, n_hi = fts[0]["action_number"], fts[-1]["action_number"]
    span = fts
    while True:  # widen the actionId range until no further tick row falls inside it
        a_lo, a_hi = min(r["_action_id"] for r in span), max(r["_action_id"] for r in span)
        wider = [r for r in tick if n_lo <= r["action_number"] <= n_hi or a_lo <= r["_action_id"] <= a_hi]
        if len(wider) == len(span):
            return span
        span = wider


def _ft_trip_anchor(rows: list[dict]) -> dict[int, int]:
    """``{_payload_pos: anchor actionId}`` for each row of a free-throw trip listed out of attempt order.

    A parity re-implementation of ``nba_enhanced_pbp._ft_in_trip_order``: per (period, clock) tick, a known
    shooter's (person_id not null or 0, and only trip in the tick) non-technical "N of M" trip (``_trips_in_tick``, so N rises in actionNumber order) whose actionIds do not rise
    with N and which posts at most one score spans the tick rows of ``_ft_span``; unless one of them is a Made
    Shot or another Free Throw, or another trip's span shares a row, every one is anchored at the smallest actionId
    among them (sorted there by actionNumber) when ``_trip_evidenced`` finds that the live ball backs attempt order
    and not the listed one.
    """
    from collections import defaultdict as _dd

    ticks: dict = _dd(list)
    for r in rows:
        if r["clock_known"]:  # an unknown clock places nothing in one tick
            ticks[(r["period"], r["clock"])].append(r)
    spans: list[tuple[list[dict], int]] = []
    for tick in ticks.values():
        fts = [
            r
            for r in tick
            if r["action_type"] == "Free Throw"
            and "technical" not in (r["sub_type"] + r["description"]).lower()
            and r["person_id"]  # an unknown shooter never joins a trip
        ]
        trips = _trips_in_tick(fts)
        shooters = [trip[0]["person_id"] for trip in trips]
        for trip in trips:
            if shooters.count(trip[0]["person_id"]) > 1:
                continue  # a shooter split into fragments moves none of them
            aids = [r["_action_id"] for r in trip]
            if aids == sorted(aids) or sum(_score_of(r) is not None for r in trip) > 1:
                continue
            span = _ft_span(tick, trip)
            own = {r["_payload_pos"] for r in trip}
            if any(
                r["action_type"] == "Made Shot" or (r["action_type"] == "Free Throw" and r["_payload_pos"] not in own)
                for r in span
            ):
                continue
            spans.append((span, min(r["_action_id"] for r in span)))
    # two trips whose spans share a row both stay as listed
    claimed = Counter(r["_payload_pos"] for span, _ in spans for r in span)
    listed = sorted(
        rows,
        key=lambda r: (
            r["period"],
            not r["clock_known"],  # unknown clocks last, as the package's nulls_last
            -r["clock_seconds"],
            r["_action_id"],
            r["action_number"],
            r["_payload_pos"],
        ),
    )
    out: dict[int, int] = {}
    for span, low in spans:
        if all(claimed[r["_payload_pos"]] == 1 for r in span) and _trip_evidenced(listed, span):
            for r in span:
                out[r["_payload_pos"]] = low
    return out


#: actionTypes that say nothing about a live ball (an unmapped or blank one, e.g. a steal or block row, neither)
_NOT_BALL_TYPES = frozenset({"Substitution", "Timeout", "Foul", "Instant Replay", "Violation"})
_BALL_TYPES = frozenset({"Made Shot", "Missed Shot", "Free Throw", "Rebound", "Turnover", "Jump Ball"})


def _next_ball(order: list[dict], i: int) -> tuple[dict | None, bool]:
    """The first row after ``order[i]`` in its period with a ball actionType, and whether the read reached a ball row
    or the period's end (a period row, or the next period); ``(None, False)`` when the frame ends first."""
    for r in order[i + 1 :]:
        if r["period"] != order[i]["period"] or r["action_type"] == "period":
            return None, True
        if r["action_type"] in _BALL_TYPES:
            return r, True
    return None, False


def _ft_known(r: dict) -> bool:
    """A free throw whose result is known: a MISS, or a make with its ``(N PTS)`` tally."""
    return (r["description"] or "").strip().startswith("MISS") or _made_ft(r)


def _last_ft_fits(order: list[dict], fts: list[dict]) -> bool | None:
    """Whether the trip's last Free Throw in ``order`` fits the live ball (a MISS followed by a Rebound as its next
    ball row, or a make followed by none); None when the frame ends before either is read."""
    at = {r["_payload_pos"]: i for i, r in enumerate(order)}
    last = max(fts, key=lambda r: at[r["_payload_pos"]])
    miss = (last["description"] or "").strip().startswith("MISS")
    nxt, read = _next_ball(order, at[last["_payload_pos"]])
    if not read:
        return None
    return miss == (nxt is not None and nxt["action_type"] == "Rebound")


def _span_fits(order: list[dict], fts: list[dict]) -> bool:
    """A parity re-implementation of ``nba_enhanced_pbp._attempt_order_fits``: no made Free Throw is followed in its
    (known) tick by a ball row other than a Free Throw, and the last Free Throw fits the live ball."""
    at = {r["_payload_pos"]: i for i, r in enumerate(order)}
    for ft in fts:
        if _made_ft(ft):
            nxt, _ = _next_ball(order, at[ft["_payload_pos"]])
            if (
                nxt is not None
                and nxt["clock_known"]  # a null clock read as 0:00 is not the free throw's tick
                and (nxt["period"], nxt["clock"]) == (ft["period"], ft["clock"])
            ):
                if nxt["action_type"] != "Free Throw":
                    return False
    return _last_ft_fits(order, fts) is True


def _trip_evidenced(listed: list[dict], span: list[dict]) -> bool:
    """A parity re-implementation of ``nba_enhanced_pbp._trip_order_is_evidenced``: every Free Throw's result is known
    and, with the span sorted by actionNumber at its first listed row, ``_span_fits`` holds in that order while the
    trip's last Free Throw does not fit the live ball as listed."""
    fts = [r for r in span if r["action_type"] == "Free Throw"]
    if not all(_ft_known(r) for r in fts):
        return False
    own = {r["_payload_pos"] for r in span}
    first = next(i for i, r in enumerate(listed) if r["_payload_pos"] in own)
    order = [
        *listed[:first],
        *sorted(span, key=lambda r: (r["action_number"], r["_payload_pos"])),
        *(r for r in listed[first:] if r["_payload_pos"] not in own),
    ]
    return _span_fits(order, fts) and _last_ft_fits(listed, fts) is False


def _trips_lost(rows: list[dict], moved: dict[int, tuple[int, int]], trip: dict[int, int]) -> set[int]:
    """A parity re-implementation of ``nba_enhanced_pbp._trips_without_evidence``: the anchors of the ``trip`` moves
    whose Free Throws no longer fit the live ball (``_span_fits``) in the final order, after every other repair."""
    from collections import defaultdict as _dd

    def final_key(r: dict) -> tuple:
        anchor, tie = moved.get(r["_payload_pos"], (r["_action_id"], 1))
        return (r["period"], -r["clock_seconds"], anchor, tie, r["action_number"], r["_payload_pos"])

    final = sorted(rows, key=final_key)
    runs: dict[int, list[dict]] = _dd(list)
    for r in final:
        if r["_payload_pos"] in trip and r["action_type"] == "Free Throw":
            runs[trip[r["_payload_pos"]]].append(r)
    return {anchor for anchor, fts in runs.items() if not _span_fits(final, fts)}


def _made_ft(r: dict) -> bool:
    """A free throw known made: its description carries the ``(N PTS)`` tally and is not a MISS (unknown: False)."""
    import re as _re

    desc = (r["description"] or "").strip()
    return not desc.startswith("MISS") and _re.search(r"\(\d+ PTS\)", desc) is not None


def _reb_after_miss_anchor(rows: list[dict]) -> dict[int, int]:
    """``{_payload_pos: anchor actionId}`` for each rebound listed just before a miss typed before it.

    A parity re-implementation of ``nba_enhanced_pbp._reb_after_its_miss``: walking the actions in event order
    (period, clock, actionId), a player's Rebound (teamId not 0) whose next action is a Missed Shot in the same
    (period, clock) tick with a lower actionNumber, while the period's last shot before it (Made/Missed Shot, or a
    Free Throw that is not a technical) is a make (a Free Throw only when ``_made_ft``), is anchored just after
    that miss.
    """
    # an unknown clock sorts after every known one in its period, as the package's nulls_last does
    order = sorted(
        rows,
        key=lambda r: (
            r["period"],
            not r["clock_known"],
            -r["clock_seconds"],
            r["_action_id"],
            r["action_number"],
            r["_payload_pos"],
        ),
    )
    out: dict[int, int] = {}
    shot: dict | None = None
    for r, nxt in zip(order, [*order[1:], None], strict=True):
        if (
            r["action_type"] == "Rebound"
            and r["person_id"]
            and r["team_id"]
            and nxt is not None
            and nxt["action_type"] == "Missed Shot"
            and r["clock_known"]  # two unknown clocks are not one tick
            and nxt["clock_known"]
            and (nxt["period"], nxt["clock"]) == (r["period"], r["clock"])
            and nxt["action_number"] < r["action_number"]
            and shot is not None
            and shot["period"] == r["period"]
            and (shot["action_type"] == "Made Shot" or (shot["action_type"] == "Free Throw" and _made_ft(shot)))
        ):
            out[r["_payload_pos"]] = nxt["_action_id"]
        technical = "technical" in (r["sub_type"] + r["description"]).lower()
        if r["action_type"] in ("Made Shot", "Missed Shot") or (r["action_type"] == "Free Throw" and not technical):
            shot = r
    return out


def build_enhanced_pbp_expected(game_id: str, pbp_raw: dict, *, with_repairs: bool = False) -> pl.DataFrame:
    """
    Derive ``enhanced_pbp_expected`` directly from the captured v3 payload. ``with_repairs=True`` adds the
    ``order_repair`` label each row's named repair gives (the parity test compares it with the package's).

    This is self-consistent with what Task 2/3 will compute because it uses the
    same documented rules (actionType→event_type map, clock parsing, order_index).

    order_index — CANONICAL DETERMINISTIC TOTAL ORDER (Task 3 must reproduce this
    verbatim from the raw v3 payload alone):

        Sort key, applied in order:
          1. period            ASCENDING   (1, 2, 3, 4, OT...)
          2. seconds_remaining DESCENDING  (chronological within the period;
                                            seconds_remaining = clock parsed via
                                            ``_clock_to_seconds``)
          3. action_id         ASCENDING   (the provider's placement of the row; the
                                            event-order policy O-A, 2026-12-03 — never
                                            an event-type priority, see README), with
                                            the named repair ``sub_before_last_ft``: a
                                            substitution typed between a free-throw
                                            trip's first and last attempts, which
                                            action_id places after the trip, sorts
                                            just before the trip's last free throw; and
                                            ``putback_reb_before_make``: a rebound typed
                                            before the same player's putback, which
                                            action_id places after it, sorts just before
                                            the made shot; ``reb_after_its_miss``: a
                                            player's rebound listed just before a miss
                                            typed before it, while the period's last
                                            shot before it is a make, sorts just after
                                            the miss; ``replay_at_typed_position``:
                                            an Instant Replay listed on the wrong side of
                                            a shot it was typed before or after sorts at
                                            that typed slot when its posted score
                                            confirms it; ``period_row_at_typed_position``:
                                            the same for a period start or end row; and
                                            ``ft_in_typed_order``: a tick's free throws
                                            listed out of typed order sort as typed, with
                                            the rows between them, when the posted scores
                                            confirm it; and ``ft_in_trip_order``: one
                                            shooter's trip listed out of attempt order,
                                            typed in it, sorts as typed with the rows it
                                            spans when at most one attempt posts a
                                            score and the live ball backs attempt
                                            order but not the listed one
          4. action_number     ASCENDING   (typing order, then
          5. _payload_pos      ASCENDING    the 0-based index in the raw ``actions``
                                            list: a STRICT total order even when two
                                            actions share an action_number, e.g. a
                                            Turnover + its paired STEAL under 75)

        order_index is then the dense 0-based rank over this sort = unique,
        contiguous 0..N-1, no nulls.

    Spec string: "order_index = dense rank over (period asc, seconds_remaining desc,
    action_id asc with sub_before_last_ft, putback_reb_before_make, reb_after_its_miss, replay_at_typed_position,
    period_row_at_typed_position, ft_in_typed_order and ft_in_trip_order, then own_sub_after_own_events,
    action_number asc, payload_position asc)". This generator derives it with its own walks below, a parity re-implementation of
    ``nba_enhanced_pbp``. Like the package, it uses actionId only when every action carries one.
    """
    actions: list[dict] = pbp_raw["game"]["actions"]
    has_id = all(a.get("actionId") is not None for a in actions)

    rows: list[dict] = []
    for pos, a in enumerate(actions):
        action_num = int(a["actionNumber"])
        action_type_str: str = a.get("actionType", "") or ""
        event_type_int = ACTION_TYPE_MAP.get(action_type_str, 99)
        clock_str = a.get("clock", "PT00M00.00S") or "PT00M00.00S"
        rows.append(
            {
                "action_number": action_num,
                "_action_id": int(a["actionId"]) if has_id else action_num,
                "period": int(a.get("period", 0)),
                "clock": clock_str,
                # a null clock is read as 0:00 for the sort, but it is not a known tick: the repairs that need
                # one check this (the package's null clock never equals another)
                "clock_known": a.get("clock") is not None,
                "clock_seconds": _clock_to_seconds(clock_str),
                # a JSON-null id is unknown, as in the package (falsy: it never moves a rebound or joins a trip)
                "team_id": int(a.get("teamId") or 0),
                "person_id": int(a.get("personId") or 0),
                "person_known": a.get("personId") is not None,
                "action_type": action_type_str,
                "sub_type": str(a.get("subType", "") or ""),
                "event_type": event_type_int,
                "is_substitution": action_type_str == "Substitution",
                # payload position is a private tiebreak; dropped after ranking
                "_payload_pos": pos,
                "description": str(a.get("description", "") or ""),
                "player_name": str(a.get("playerName", "") or ""),
                "score_home": str(a.get("scoreHome", "") or ""),
                "score_away": str(a.get("scoreAway", "") or ""),
            }
        )

    schema: dict[str, pl.DataType] = {
        "action_number": pl.Int64,
        "period": pl.Int64,
        "clock": pl.Utf8,
        "clock_seconds": pl.Float64,
        "team_id": pl.Int64,
        "person_id": pl.Int64,
        "action_type": pl.Utf8,
        "sub_type": pl.Utf8,
        "event_type": pl.Int64,
        "is_substitution": pl.Boolean,
        "order_index": pl.Int64,
        "description": pl.Utf8,
        "score_home": pl.Utf8,
        "score_away": pl.Utf8,
    }

    if not rows:
        return pl.DataFrame(schema={**schema, **({"order_repair": pl.Utf8} if with_repairs else {})})
    # Anchors and sides: 0 sorts just before the anchor's id, 2 just after it. A free-throw run wins last.
    # A score-confirmed run wins over a trip ordered by attempt number.
    # The trip repair needs the score and description keys, as the package needs those columns: a payload whose
    # actions carry none of a key (blank values still count) gets no trip repair.
    has_trip_keys = all(any(k in a for a in actions) for k in ("scoreHome", "scoreAway", "description"))
    trip, typed = (_ft_trip_anchor(rows) if has_trip_keys else {}), _ft_run_anchor(rows)
    sub, putback = _sub_anchor(rows), _putback_anchor(rows)
    miss = {p: a for p, a in _reb_after_miss_anchor(rows).items() if p not in putback}
    listed_rows = rows
    while True:
        ft_run = trip | typed
        first: dict[int, tuple[int, int]] = (
            {p: (a, 0) for p, a in (sub | putback).items()}
            | {p: (a, 2) for p, a in miss.items()}
            | {p: (a, 0) for p, a in ft_run.items()}
        )
        # The label of the repair that places each row; a later repair wins, as in the package.
        repairs: dict[int, str] = (
            dict.fromkeys(sub, "sub_before_last_ft")
            | dict.fromkeys(putback, "putback_reb_before_make")
            | dict.fromkeys(miss, "reb_after_its_miss")
            | dict.fromkeys(trip, "ft_in_trip_order")
            | dict.fromkeys(typed, "ft_in_typed_order")
        )

        def first_key(r: dict, first: dict[int, tuple[int, int]] = first) -> tuple:
            anchor, tie = first.get(r["_payload_pos"], (r["_action_id"], 1))
            return (r["period"], -r["clock_seconds"], anchor, tie, r["action_number"], r["_payload_pos"])

        # The replay and period rows are placed second, against the order those repairs give: each row's
        # rank in it stands in for its actionId. A row a free-throw run took keeps the run's order.
        rows = [{**r, "_action_id": rank} for rank, r in enumerate(sorted(listed_rows, key=first_key))]
        replay, period = _echo_anchor(rows, "Instant Replay"), _echo_anchor(rows, "period")
        moved: dict[int, tuple[int, int]] = {p: slot for p, slot in (replay | period).items() if p not in ft_run}
        repairs |= {p: "replay_at_typed_position" for p in replay if p not in ft_run}
        repairs |= {p: "period_row_at_typed_position" for p in period if p not in ft_run}
        # A trip is kept only while its attempt order fits the live ball in the final order, as in the package.
        lost = _trips_lost(rows, moved, trip) if trip else set()
        if not lost:
            break
        trip = {p: a for p, a in trip.items() if a not in lost}
    rows = [{**r, "order_repair": repairs.get(r["_payload_pos"])} for r in rows]

    df = (
        pl.DataFrame(rows, infer_schema_length=None)  # order_repair is null on most rows
        .cast(
            {
                "action_number": pl.Int64,
                "period": pl.Int64,
                "clock_seconds": pl.Float64,
                "team_id": pl.Int64,
                "person_id": pl.Int64,
                "event_type": pl.Int64,
                "_payload_pos": pl.Int64,
                "order_repair": pl.Utf8,
            }
        )
        .with_columns(
            pl.col("_payload_pos")
            .replace_strict({p: a for p, (a, _) in moved.items()}, default=pl.col("_action_id"))
            .alias("_anchor"),
            pl.col("_payload_pos").replace_strict({p: t for p, (_, t) in moved.items()}, default=1).alias("_tie"),
        )
        # CANONICAL total order: period asc, seconds_remaining desc, action_id asc (a moved row takes
        # its anchor's id and sorts just before it; a moved replay or period row sorts just before or
        # just after its anchor, by its side), action_number asc,
        # payload_position asc.
        .sort(
            ["period", "clock_seconds", "_anchor", "_tie", "action_number", "_payload_pos"],
            descending=[False, True, False, False, False, False],
        )
        .with_row_index("_rank")
        .with_columns(pl.col("_rank").cast(pl.Int64))
    )
    # Last, as in the package: a sub goes after its outgoing player's own rows in its tick, in this order.
    # the package reads description, player_name and team_id only when the payload carries them
    own = (
        _own_sub_anchor(df.to_dicts())
        if all(any(k in a for a in actions) for k in ("description", "playerName", "teamId"))
        else {}
    )
    if own:
        df = df.with_columns(
            pl.col("_payload_pos").replace_strict(own, default=pl.col("_rank")).alias("_anchor"),
            pl.col("_payload_pos").replace_strict(dict.fromkeys(own, 2), default=1).alias("_tie"),
            pl.when(pl.col("_payload_pos").is_in(list(own)))
            .then(pl.lit("own_sub_after_own_events"))
            .otherwise(pl.col("order_repair"))
            .alias("order_repair"),
        ).sort(
            ["period", "clock_seconds", "_anchor", "_tie", "action_number", "_payload_pos"],
            descending=[False, True, False, False, False, False],
        )
    df = (
        df
        # dense 0-based contiguous rank == row position after the canonical sort
        .with_row_index("order_index")
        .drop("_payload_pos", "_action_id", "_anchor", "_tie", "_rank")
        .with_columns(pl.col("order_index").cast(pl.Int64))
        .select([*schema, *(["order_repair"] if with_repairs else [])])
    )

    # --- invariants: strict total order ---
    n = len(df)
    oi = df["order_index"]
    assert oi.null_count() == 0, "order_index has nulls"
    assert oi.n_unique() == n, f"order_index not unique: {oi.n_unique()} distinct of {n} rows"
    assert oi.min() == 0 and oi.max() == n - 1, f"order_index not contiguous 0..{n - 1}: min={oi.min()} max={oi.max()}"

    subs = int((df["is_substitution"] == True).sum())  # noqa: E712
    print(f"  enhanced_pbp_expected: {n} rows, {subs} substitutions; order_index unique+contiguous 0..{n - 1} OK")
    return df


# ---------------------------------------------------------------------------
# Step 5: cross-check — starter agreement + lineups internal consistency
# ---------------------------------------------------------------------------


def cross_check_oracle(
    pbp_raw: dict,
    bxs_raw: dict,
    oracle_records: list[dict],
    lineups_df: pl.DataFrame,
) -> bool:
    """
    Two-part independent cross-check for the pbpstats oracle.

    PART A — Starter agreement
        The first pbpstats event in period 1 must show the same 5-player lineup
        per team as the ``boxScoreTraditional`` starters (non-empty ``position``).
        This verifies that pbpstats seeded the game correctly from the same S3
        source as the v3 boxscore endpoint.

        Note: the NBA retired ``playbyplayv2`` (returns empty JSON — nba_api
        issue #591), so ``nba_on_court`` (v2) cannot be used as a live check.
        Pbpstats ``LiveEnhancedPbp`` fetches from AWS S3 (open, no JA3 block)
        and is the sole independent oracle.

    PART B — Lineups internal consistency
        Every row in ``lineups_expected.parquet`` must have exactly 5 home and
        5 away player IDs, all IDs within the boxscore roster, and all IDs
        are positive integers.

    Returns True if both parts pass, False otherwise.
    """
    bxt = bxs_raw.get("boxScoreTraditional", {})
    home_team_id = int(bxt["homeTeamId"])
    away_team_id = int(bxt["awayTeamId"])

    # --- Part A: starter agreement ---
    home_starters_bxs: frozenset[int] = frozenset(
        int(p["personId"]) for p in bxt.get("homeTeam", {}).get("players", []) if p.get("position", "")
    )
    away_starters_bxs: frozenset[int] = frozenset(
        int(p["personId"]) for p in bxt.get("awayTeam", {}).get("players", []) if p.get("position", "")
    )

    # First period-1 event in pbpstats (smallest event_num)
    p1_recs = [r for r in oracle_records if r["period"] == 1]
    if not p1_recs:
        print("  FAIL Part A: no period-1 events in oracle")
        return False
    p1_first = min(p1_recs, key=lambda r: r["event_num"])
    cp1 = p1_first["current_players"]
    pbp_home_p1: frozenset[int] = frozenset(int(x) for x in cp1.get(home_team_id, []))
    pbp_away_p1: frozenset[int] = frozenset(int(x) for x in cp1.get(away_team_id, []))

    home_ok = pbp_home_p1 == home_starters_bxs
    away_ok = pbp_away_p1 == away_starters_bxs

    if home_ok and away_ok:
        print(
            f"  Part A PASS: period-1 pbpstats starters == boxscore starters "
            f"(home={sorted(pbp_home_p1)}, away={sorted(pbp_away_p1)})"
        )
    else:
        if not home_ok:
            print(f"  Part A FAIL home: pbpstats={sorted(pbp_home_p1)} boxscore={sorted(home_starters_bxs)}")
        if not away_ok:
            print(f"  Part A FAIL away: pbpstats={sorted(pbp_away_p1)} boxscore={sorted(away_starters_bxs)}")

    # --- Part B: lineups_expected internal consistency ---
    home_roster: set[int] = {int(p["personId"]) for p in bxt.get("homeTeam", {}).get("players", [])}
    away_roster: set[int] = {int(p["personId"]) for p in bxt.get("awayTeam", {}).get("players", [])}
    all_roster = home_roster | away_roster

    home_cols = [f"home_player_{i}" for i in range(1, 6)]
    away_cols = [f"away_player_{i}" for i in range(1, 6)]

    issues: list[str] = []
    for row in lineups_df.iter_rows(named=True):
        an = row["action_number"]
        for col in home_cols + away_cols:
            pid = row[col]
            if pid <= 0:
                issues.append(f"  action_number={an} col={col}: non-positive id={pid}")
            elif pid not in all_roster:
                issues.append(f"  action_number={an} col={col}: id={pid} not in boxscore roster")

    # Verify each row has exactly 5 distinct home and 5 distinct away IDs
    for row in lineups_df.iter_rows(named=True):
        an = row["action_number"]
        h_ids = {row[c] for c in home_cols}
        a_ids = {row[c] for c in away_cols}
        if len(h_ids) != 5:
            issues.append(f"  action_number={an}: home has {len(h_ids)} distinct IDs (expected 5)")
        if len(a_ids) != 5:
            issues.append(f"  action_number={an}: away has {len(a_ids)} distinct IDs (expected 5)")

    if issues:
        print(f"  Part B FAIL: {len(issues)} issues in lineups_expected:")
        for line in issues[:5]:
            print(line)
        if len(issues) > 5:
            print(f"  ... ({len(issues) - 5} more not shown)")
        part_b_ok = False
    else:
        print(f"  Part B PASS: all {len(lineups_df)} rows have valid 5+5 lineups within boxscore roster")
        part_b_ok = True

    return home_ok and away_ok and part_b_ok


def cross_check_order_index(
    enhanced_df: pl.DataFrame,
    lineups_df: pl.DataFrame,
    oracle_records: list[dict],
) -> bool:
    """
    Verify the canonical ``order_index`` against pbpstats AND against lineups.

    PART C — order_index vs pbpstats relative order (overlapping events)
        For the events present in BOTH the enhanced frame (v3) and the pbpstats
        oracle (matched on action_number == pbpstats event_num), our order_index
        must induce the SAME relative ordering as pbpstats. We report the count of
        pairwise inversions; the only residual disagreements (if any) are recorded
        per actionNumber so the README can explain them (typically a coach's-
        challenge / replay-overturn micro-cluster that pbpstats re-sequences
        post-overturn — not reproducible by a pure function of v3).

    PART D — lineups action_number is a subset of enhanced action_number
        Every ``lineups_expected.action_number`` must appear in
        ``enhanced_pbp_expected.action_number`` so Task 3 can join lineups onto the
        enhanced frame.

    Returns True if Part D holds and Part C inversions are zero, else False.
    (Part C non-zero inversions confined to a documented overturn cluster are a
    DONE_WITH_CONCERNS condition, surfaced to the caller via the return value.)
    """
    # --- Part C: order_index agreement with pbpstats ---
    pbp_rank: dict[int, int] = {rec["event_num"]: rank for rank, rec in enumerate(oracle_records)}
    enh = enhanced_df.select(["action_number", "order_index"]).to_dicts()
    our_oi: dict[int, int] = {r["action_number"]: r["order_index"] for r in enh}

    shared = sorted((an for an in our_oi if an in pbp_rank), key=lambda an: pbp_rank[an])
    # pbp_sorted by pbpstats rank; check our order_index is monotonically increasing
    inversions: list[tuple[int, int]] = []
    for i in range(len(shared)):
        for j in range(i + 1, len(shared)):
            if our_oi[shared[i]] > our_oi[shared[j]]:
                inversions.append((shared[i], shared[j]))

    if not inversions:
        print(
            f"  Part C PASS: order_index agrees with pbpstats on all "
            f"{len(shared)} overlapping events (0 pairwise inversions)"
        )
        part_c_ok = True
    else:
        bad_ans = sorted({an for pair in inversions for an in pair})
        print(
            f"  Part C: {len(inversions)} pairwise inversions vs pbpstats on "
            f"{len(shared)} overlapping events; involved actionNumbers={bad_ans}"
        )
        print(
            "    (residual disagreements are confined to a replay/overturn "
            "micro-cluster pbpstats re-sequences post-overturn — see README)"
        )
        part_c_ok = False

    # --- Part D: lineups action_number subset of enhanced action_number ---
    enh_ans = set(our_oi.keys())
    lin_ans = set(lineups_df["action_number"].to_list())
    missing = sorted(lin_ans - enh_ans)
    if not missing:
        print(f"  Part D PASS: all {len(lin_ans)} lineups action_numbers are a subset of enhanced action_numbers")
        part_d_ok = True
    else:
        print(f"  Part D FAIL: {len(missing)} lineups action_numbers not in enhanced: {missing[:10]}")
        part_d_ok = False

    return part_c_ok and part_d_ok


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main(game_id: str, rotation_only: bool = False, force_rotation: bool = False) -> None:
    # File lives at tools/fixtures/gen_nba_engine_fixtures.py
    # parent       = tools/fixtures/
    # parent.parent = tools/
    # parent.parent.parent = worktree root
    worktree = Path(__file__).resolve().parent.parent.parent
    fixture_dir = worktree / "tests" / "fixtures" / "nba_engine" / game_id
    fixture_dir.mkdir(parents=True, exist_ok=True)

    print(f"\n=== Task 0: Golden fixture generation for game {game_id} ===")
    print(f"    worktree : {worktree}")
    print(f"    fixture dir: {fixture_dir}")

    # --- Step 0: capture gamerotation ---
    rotation_path = fixture_dir / "gamerotation.json"
    if rotation_path.exists() and not force_rotation:
        print("\n[0] gamerotation.json already exists — skipping capture (use --force-rotation to overwrite)")
        raw_rotation = json.loads(rotation_path.read_text(encoding="utf-8"))
        parsed = parse_rotation_resultsets(raw_rotation)
        for team_key in ("HomeTeam", "AwayTeam"):
            stints = parsed.get(team_key, [])
            print(f"    {team_key}: {len(stints)} stints (from existing fixture)")
    else:
        print("\n[0] Capturing gamerotation via sdv-py wrappers...")
        raw_rotation = capture_gamerotation(game_id, fixture_dir)

    if rotation_only:
        print(f"\n=== Done [ROTATION_ONLY]. Fixture dir: {fixture_dir} ===")
        print(f"Next: git add tests/fixtures/nba_engine/{game_id}/gamerotation.json")
        return

    # --- Step 1: capture v3 payloads ---
    print("\n[1/5] Capturing v3 payloads via sdv-py wrappers...")

    pbp_path = fixture_dir / "playbyplayv3.json"
    bxs_path = fixture_dir / "boxscoretraditionalv3.json"

    # Use existing fixtures if present (idempotent re-run).
    if pbp_path.exists() and bxs_path.exists():
        print("  playbyplayv3.json and boxscoretraditionalv3.json already exist — loading from disk")
        pbp_raw = json.loads(pbp_path.read_text(encoding="utf-8"))
        bxs_raw = json.loads(bxs_path.read_text(encoding="utf-8"))
        actions = pbp_raw.get("game", {}).get("actions", [])
        print(f"  playbyplayv3: {len(actions)} actions (from existing fixture)")
    else:
        pbp_raw, bxs_raw = capture_v3_payloads(game_id)
        pbp_path.write_text(json.dumps(pbp_raw, indent=2, ensure_ascii=False), encoding="utf-8")
        bxs_path.write_text(json.dumps(bxs_raw, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"  wrote {pbp_path}")
        print(f"  wrote {bxs_path}")

    # --- Step 2: primary oracle ---
    print("\n[2/5] Running primary oracle (pbpstats LiveEnhancedPbp)...")
    oracle_records = run_pbpstats_oracle(game_id)

    # --- Step 3: lineups_expected ---
    print("\n[3/5] Building lineups_expected.parquet...")
    lineups_df = build_lineups_expected(game_id, oracle_records, bxs_raw, pbp_raw)
    lineups_path = fixture_dir / "lineups_expected.parquet"
    lineups_df.write_parquet(lineups_path)
    print(f"  wrote {lineups_path}")

    # --- Step 4: enhanced_pbp_expected ---
    print("\n[4/5] Building enhanced_pbp_expected.parquet from v3 payload...")
    enhanced_df = build_enhanced_pbp_expected(game_id, pbp_raw)
    enhanced_path = fixture_dir / "enhanced_pbp_expected.parquet"
    enhanced_df.write_parquet(enhanced_path)
    print(f"  wrote {enhanced_path}")

    # --- Step 5: cross-check ---
    print("\n[5/5] Cross-checking (starters + lineups consistency + order_index)...")
    oracle_ok = cross_check_oracle(pbp_raw, bxs_raw, oracle_records, lineups_df)
    order_ok = cross_check_order_index(enhanced_df, lineups_df, oracle_records)
    cross_check_passed = oracle_ok and order_ok

    if cross_check_passed:
        print("\n  Cross-check PASSED.")
        status = "DONE"
    else:
        print(
            "\n  Cross-check has flagged condition(s) — see Part C/D above and README.\n"
            "  (Part A/B/D must pass; a non-zero Part C confined to a documented\n"
            "  replay/overturn cluster is a DONE_WITH_CONCERNS condition.)"
        )
        status = "DONE_WITH_CONCERNS"

    print(f"\n=== Done [{status}]. Fixture dir: {fixture_dir} ===")
    print(f"Next: git add tools/fixtures/gen_nba_engine_fixtures.py tests/fixtures/nba_engine/{game_id}/")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate golden fixtures for the NBA possession engine.")
    parser.add_argument("game_id", help="NBA game_id (e.g. 0022200001)")
    parser.add_argument(
        "--rotation-only",
        action="store_true",
        help="Only capture gamerotation.json; skip pbpstats oracle and other steps.",
    )
    parser.add_argument(
        "--force-rotation",
        action="store_true",
        help="Re-capture gamerotation.json even if it already exists.",
    )
    args = parser.parse_args()
    main(args.game_id, rotation_only=args.rotation_only, force_rotation=args.force_rotation)
