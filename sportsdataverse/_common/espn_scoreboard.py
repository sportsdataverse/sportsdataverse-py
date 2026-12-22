"""Flat ESPN site scoreboards. Tennis draws and CDN payloads have different shapes.

One output row per event, including placeholder events. Preserve feed order,
the first competition, raw identifiers and missing values until the shared
output converter applies the documented schema and nullable ID policy.
"""

from __future__ import annotations


def _broadcast_names(comp: dict) -> str:
    """Every network name of a competition, feed order, deduped, ", "-joined ("ESPNU, ESPN+").

    A broadcast entry without ``names`` contributes its ``market``; ``names`` sent as one string counts as
    one name; anything that is not a string (a ``market`` object) is skipped. No broadcasts gives ``""``.
    """
    out: list[str] = []
    for b in comp.get("broadcasts") or []:
        if not isinstance(b, dict):
            continue
        names = b.get("names")
        for n in [names] if isinstance(names, str) else (names or [b.get("market")]):
            if isinstance(n, str) and n and n not in out:
                out.append(n)
    return ", ".join(out)


def _scoreboard_event_parsing(event: dict) -> dict:
    """Flatten one ESPN scoreboard event into a single row keyed by game_id.

    Mirrors the prototype in :mod:`sportsdataverse.mlb.mlb_schedule` with
    additional ``home_color``/``away_color`` and ``notes`` fields.
    """
    comp = (event.get("competitions") or [{}])[0]
    competitors = comp.get("competitors") or []
    home: dict = next((c for c in competitors if c.get("homeAway") == "home"), {})
    away: dict = next((c for c in competitors if c.get("homeAway") == "away"), {})
    status = (event.get("status") or {}).get("type") or {}
    venue = comp.get("venue") or {}
    notes = comp.get("notes") or []
    note_text = notes[0].get("headline", "") if notes else ""

    def _team(side: dict) -> dict:
        team = side.get("team") or {}
        return {
            "id": team.get("id"),
            "name": team.get("name"),
            "abbreviation": team.get("abbreviation"),
            "display_name": team.get("displayName"),
            "location": team.get("location"),
            "color": team.get("color"),
            "alternate_color": team.get("alternateColor"),
            "logo": (team.get("logos") or [{}])[0].get("href") if team.get("logos") else team.get("logo"),
            "score": side.get("score"),
            "winner": side.get("winner"),
            "home_away": side.get("homeAway"),
            "rank": side.get("curatedRank", {}).get("current"),
        }

    h, a = _team(home), _team(away)
    return {
        "game_id": event.get("id"),
        "uid": event.get("uid"),
        "date": event.get("date"),
        "name": event.get("name"),
        "short_name": event.get("shortName"),
        "season_year": (event.get("season") or {}).get("year"),
        "season_type": (event.get("season") or {}).get("type"),
        "season_slug": (event.get("season") or {}).get("slug"),
        "status_type_id": status.get("id"),
        "status_type_name": status.get("name"),
        "status_type_state": status.get("state"),
        "status_type_completed": status.get("completed"),
        "status_type_description": status.get("description"),
        "status_type_detail": status.get("detail"),
        "status_type_short_detail": status.get("shortDetail"),
        "status_clock": (event.get("status") or {}).get("clock"),
        "status_display_clock": (event.get("status") or {}).get("displayClock"),
        "status_period": (event.get("status") or {}).get("period"),
        "neutral_site": comp.get("neutralSite"),
        "conference_competition": comp.get("conferenceCompetition"),
        "attendance": comp.get("attendance"),
        "venue_id": venue.get("id"),
        "venue_full_name": venue.get("fullName"),
        "venue_city": (venue.get("address") or {}).get("city"),
        "venue_state": (venue.get("address") or {}).get("state"),
        "venue_indoor": venue.get("indoor"),
        "broadcast": _broadcast_names(comp),
        "note": note_text,
        "home_id": h["id"],
        "home_name": h["name"],
        "home_abbreviation": h["abbreviation"],
        "home_display_name": h["display_name"],
        "home_location": h["location"],
        "home_color": h["color"],
        "home_alternate_color": h["alternate_color"],
        "home_logo": h["logo"],
        "home_score": h["score"],
        "home_winner": h["winner"],
        "home_rank": h["rank"],
        "away_id": a["id"],
        "away_name": a["name"],
        "away_abbreviation": a["abbreviation"],
        "away_display_name": a["display_name"],
        "away_location": a["location"],
        "away_color": a["color"],
        "away_alternate_color": a["alternate_color"],
        "away_logo": a["logo"],
        "away_score": a["score"],
        "away_winner": a["winner"],
        "away_rank": a["rank"],
    }


def scoreboard_rows(payload: dict) -> list[dict]:
    """Project the event sequence without deduplicating games or sorting by date."""
    return [_scoreboard_event_parsing(event) for event in payload.get("events") or []]
