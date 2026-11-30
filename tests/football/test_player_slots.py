"""The shared player-slot layer: a league's ``rules`` replace a default slot and still get the no-play rule."""

from __future__ import annotations

import polars as pl

from sportsdataverse.football.player_slots import _player_slots, _role_id


def test_rules_override_a_slot_and_keep_the_no_play_rule() -> None:
    lists = pl.List(pl.Utf8)
    view = pl.DataFrame(
        {
            "play_type": ["run", "no_play"],
            "_r_tackler": [["1"], ["1"]],
            "_r_assisted_by": [["2", "3"], ["2", "3"]],
            "_r_penalized": [[], ["9"]],
        },
        schema_overrides={"_r_tackler": lists, "_r_assisted_by": lists, "_r_penalized": lists},
    )
    rules = {"solo_tackle_1": _role_id("assisted_by", 1)}
    default = _player_slots(view)
    slots = _player_slots(view, rules)
    assert set(slots) == set(default)
    out = view.select(**{s: slots[s] for s in ("solo_tackle_1", "tackle_with_assist_1", "penalty")})
    # the rule wins on a play, a no-play still nulls it, and the other slots keep their defaults
    assert out["solo_tackle_1"].to_list() == ["3", None]
    assert out["tackle_with_assist_1"].to_list() == ["1", None]
    assert out["penalty"].to_list() == [None, "9"]
