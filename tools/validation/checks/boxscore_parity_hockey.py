"""NHL.com's plays against another company's box (ESPN), and a stricter look at goals than the shared NHL check.

``boxscore_parity_sources.nhl_box`` grades the plays against the NHL's own box. Here the box is ESPN's, so an error the
league makes in both its plays and its box still shows. Players are matched on side and sweater number, because the two
companies share no player id. Grade with ``boxscore_parity_sources.compare``.

Not a registered check: it has no floors. Measured 2026-12-23 on 178 games, 2009-10 to 2026-27.
"""

from __future__ import annotations

from typing import Any

import polars as pl

from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_pbp

c = pl.col

KEY = ["side", "sweater"]
STATS = [
    "goals", "assists", "shots", "hits", "blocked_shots", "giveaways", "takeaways", "pim", "faceoffs_won",
    "faceoffs_lost",
]  # fmt: skip
_ESPN = dict(
    zip(
        ["goals", "assists", "shotsTotal", "hits", "blockedShots", "giveaways", "takeaways", "penaltyMinutes",
         "faceoffsWon", "faceoffsLost"],
        STATS,
        strict=True,
    )
)  # fmt: skip
# play type -> [(player detail, stat)]
_CREDITS = {
    "goal": [
        ("scoring_player_id", "goals"),
        ("scoring_player_id", "shots"),
        ("assist1_player_id", "assists"),
        ("assist2_player_id", "assists"),
    ],
    "shot-on-goal": [("shooting_player_id", "shots")],
    "hit": [("hitting_player_id", "hits")],
    "blocked-shot": [("blocking_player_id", "blocked_shots")],
    "giveaway": [("player_id", "giveaways")],
    "takeaway": [("player_id", "takeaways")],
    "faceoff": [("winning_player_id", "faceoffs_won"), ("losing_player_id", "faceoffs_lost")],
    "penalty": [("committed_by_player_id", "pim")],
}
# a payload whose plays never carry a field has no such column
_NEEDED = pl.DataFrame(
    schema={
        **dict.fromkeys(
            ("period_descriptor_period_type", "type_desc_key", "details_reason", "details_type_code"), pl.String
        ),
        **{f"details_{who}": pl.Int64 for pairs in _CREDITS.values() for who, _ in pairs},
        "details_duration": pl.Int64,
    }
)


def _skaters(rows: list[dict[str, Any]], schema: dict) -> pl.DataFrame:
    frame = pl.DataFrame(rows, schema=schema)
    if set(frame["side"]) != {"home", "away"}:
        raise ValueError("expected skaters on both sides")
    if frame.select(KEY).is_duplicated().any():
        raise ValueError("ambiguous side and sweater")
    return frame


def _number(value: object, field: str) -> int:
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        value = int(value)
    if type(value) is not int or value < 0 or (field == "sweater" and not value):
        raise ValueError(f"invalid {field}: {value!r}")
    return value


def _roster(payload: dict[str, Any]) -> pl.DataFrame:
    home = payload["homeTeam"]["id"]
    spots = payload["rosterSpots"]
    teams = {p["teamId"] for p in spots}
    visitors = teams - {home}
    # Some archives only retain the home ID. Exactly one opponent must remain.
    if type(home) is not int or any(type(p["teamId"]) is not int or p["teamId"] <= 0 for p in spots):
        raise ValueError("invalid roster teams")
    if home not in teams or len(visitors) != 1:
        raise ValueError("invalid roster teams")
    if "awayTeam" in payload:
        away = (payload["awayTeam"] or {}).get("id")
        if type(away) is not int or away not in visitors:
            raise ValueError("invalid roster teams")
    players = [p["playerId"] for p in spots]
    if any(type(player) is not int or player <= 0 for player in players) or len(set(players)) != len(players):
        raise ValueError("invalid or duplicate roster player")
    return _skaters(
        [
            {
                "player": p["playerId"],
                "side": "home" if p["teamId"] == home else "away",
                "sweater": _number(p["sweaterNumber"], "sweater"),
            }
            for p in spots
            if p["positionCode"] != "G"
        ],
        schema={"player": pl.Int64, "side": pl.String, "sweater": pl.Int64},
    )


def _check_plays(plays: list[dict[str, Any]]) -> None:
    seen = set()
    for play in plays:
        event = play.get("eventId")
        if type(event) is not int or event in seen:
            raise ValueError(f"invalid or duplicate NHL event ID {event!r}")
        seen.add(event)
        kind = play.get("typeDescKey")
        period = (play.get("periodDescriptor") or {}).get("periodType")
        if not isinstance(kind, str) or not kind.strip() or not isinstance(period, str) or not period.strip():
            raise ValueError(f"missing event or period type for NHL event {event}")
        if period == "SO":
            continue
        details = play.get("details") or {}
        if kind == "goal":
            scorer = details.get("scoringPlayerId")
            assists = [details.get(f"assist{i}PlayerId") for i in (1, 2)]
            recipients = [player for player in (scorer, *assists) if player is not None]
            if scorer is None or any(type(player) is not int for player in recipients):
                raise ValueError(f"invalid goal credit for NHL event {event}")
            if details.get("goalieInNetId") in recipients:
                raise ValueError("a goal credits the beaten goalie")
            if len(recipients) != len(set(recipients)):
                raise ValueError(f"repeated goal credit for NHL event {event}")
        if kind == "penalty" and details.get("committedByPlayerId") is not None:
            if type(details["committedByPlayerId"]) is not int:
                raise ValueError(f"invalid penalty player for NHL event {event}")
            if details.get("typeCode") == "MAT":
                continue
            duration = details.get("duration")
            if type(duration) is not int or duration < 0:
                raise ValueError(f"invalid penalty duration for NHL event {event}")


def nhl_plays_box(payload: dict[str, Any]) -> pl.DataFrame:
    """Skater box rebuilt from one NHL.com ``play-by-play`` payload.

    A block by a teammate (``reason`` "teammate-blocked") is nobody's block, and a match penalty is 15 minutes.

    Args:
        payload: The raw payload: ``homeTeam``, ``rosterSpots`` and ``plays``.

    Returns:
        One row per dressed skater, ``side`` (``home`` / ``away``) and ``sweater`` with the :data:`STATS`.

    Raises:
        ValueError: Ambiguous roster or event identity, invalid goal or penalty credit, or an undressed player.
    """
    roster = _roster(payload)
    _check_plays(payload["plays"])
    parsed = parse_nhl_web_pbp(payload)
    plays = pl.concat([_NEEDED, parsed] if parsed.height else [_NEEDED], how="diagonal_relaxed").filter(
        (c("period_descriptor_period_type") != "SO")
        & ((c("type_desc_key") != "blocked-shot") | (c("details_reason").fill_null("blocked") == "blocked"))
    )
    minutes = pl.when(c("details_type_code") == "MAT").then(15).otherwise(c("details_duration")).cast(pl.Int64)
    credits = pl.concat(
        plays.filter(c("type_desc_key") == kind).select(
            player=c(f"details_{who}").cast(pl.Int64),
            stat=pl.lit(stat),
            value=minutes if stat == "pim" else pl.lit(1, dtype=pl.Int64),
        )
        for kind, pairs in _CREDITS.items()
        for who, stat in pairs
    ).drop_nulls("player")
    strangers = set(credits["player"]) - {p["playerId"] for p in payload["rosterSpots"]}
    if strangers:
        raise ValueError(f"plays credit players who did not dress: {sorted(strangers)}")
    return (
        roster.join(
            credits.pivot(on="stat", on_columns=STATS, index="player", values="value", aggregate_function="sum"),
            on="player",
            how="left",
        )
        .drop("player")
        .with_columns(c(STATS).fill_null(0))
    )


def espn_skater_box(summary: dict[str, Any]) -> pl.DataFrame:
    """ESPN's own skater box from one Site v2 ``summary`` payload, shaped like :func:`nhl_plays_box`.

    Args:
        summary: The raw summary: ``header`` and ``boxscore``.

    Returns:
        One row per skater, ``side`` and ``sweater`` with the :data:`STATS`; a stat ESPN does not list is null.

    Raises:
        KeyError: A skater with statistics has no jersey number to match on.
        ValueError: Ambiguous teams, skaters, stat labels or counting values.
    """
    competitors = summary["header"]["competitions"][0]["competitors"]
    sides = {t["team"]["id"]: t["homeAway"] for t in competitors}
    if len(competitors) != 2 or set(sides.values()) != {"home", "away"}:
        raise ValueError("invalid ESPN teams")
    groups = [
        (sides[team["team"]["id"]], group)
        for team in summary["boxscore"]["players"]
        for group in team["statistics"]
        if group["name"] in ("forwards", "defenses")
    ]
    for _, group in groups:
        if len(set(group["keys"])) != len(group["keys"]):
            raise ValueError("duplicate ESPN statistic")
    rows = [
        {"side": side, "sweater": _number(a["athlete"]["jersey"], "sweater")}
        | {_ESPN[k]: _number(v, k) for k, v in zip(group["keys"], a["stats"], strict=True) if k in _ESPN}
        for side, group in groups
        for a in group["athletes"]
        if a["stats"]
    ]
    return _skaters(rows, schema={"side": pl.String, "sweater": pl.Int64, **dict.fromkeys(STATS, pl.Int64)})


def goalie_assists(pbp: pl.DataFrame) -> pl.DataFrame:
    """Goals of an ``nhl_pbp_full`` release frame that credit the beaten goalie with the first assist.

    ``nhl_box`` keeps these out of its assists by name, so its rate does not show them.

    Args:
        pbp: Release plays.

    Returns:
        The faulty rows; none when every unassisted goal leaves player 2 empty.
    """
    return pbp.filter(
        (c("event_type") == "GOAL")
        & (c("event_player_2_id").cast(pl.Int64) == c("event_goalie_id").cast(pl.Int64))
        & (c("event_player_2_type") == "Assist")
    )
