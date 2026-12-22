from pathlib import Path

from tools.codegen import spec

ENDPOINTS = Path("tools/codegen/endpoints")


def test_load_parameters_registry():
    params = spec.load_parameters(ENDPOINTS / "parameters.yaml")
    p = params["limit"]
    assert p.python_name == "limit"
    assert p.api == "limit"
    assert p.default == 500


def test_load_leagues_resolves_hosts_and_scopes():
    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
    assert cfg.hosts["site_v2"].startswith("https://site.api.espn.com")
    nba = next(lg for lg in cfg.leagues if lg.prefix == "nba")
    assert nba.sport == "basketball" and nba.league == "nba"
    assert "universal" in nba.scopes


def test_load_espn_api_resolves_param_keys_and_validates_path_tokens():
    params = spec.load_parameters(ENDPOINTS / "parameters.yaml")
    api = spec.load_espn_api(ENDPOINTS / "espn_site_v2.yaml", params)
    sb = next(e for e in api.endpoints if e.short == "scoreboard")
    assert sb.scope == "universal"
    assert sb.parser == "parse_scoreboard"
    names = {qp.python_name for qp in sb.query_params}
    assert {"dates", "limit", "season_type"} <= names
    st = next(qp for qp in sb.query_params if qp.python_name == "season_type")
    assert st.api == "seasontype"


def test_validate_rejects_unknown_param_key(tmp_path):
    bad = tmp_path / "bad.yaml"
    bad.write_text(
        "api: x\nhost: site_v2\nname_pattern: 'espn_{prefix}_{short}'\n"
        "endpoints:\n  - short: foo\n    path: '/{sport}/{league}/foo'\n"
        "    params: [does_not_exist]\n",
        encoding="utf-8",
    )
    params = spec.load_parameters(ENDPOINTS / "parameters.yaml")
    try:
        spec.load_espn_api(bad, params)
        raise AssertionError("expected SpecError")
    except spec.SpecError as e:
        assert "does_not_exist" in str(e)


def test_endpoint_parses_path_params_optional_segment_default_from_now_variant(tmp_path):
    y = tmp_path / "api.yaml"
    y.write_text(
        "api: espn_core_v2\nhost: core_v2\nname_pattern: 'espn_{prefix}_{short}'\n"
        "endpoints:\n"
        "  - short: athlete_career_stats\n"
        "    path: '/{sport}/leagues/{league}/athletes/{athlete_id}/statistics[/{stat_type}]'\n"
        "    path_params:\n"
        "      - { name: athlete_id, type: 'int|str', required: true }\n"
        "      - { name: stat_type, type: int, required: false, optional_segment: true }\n"
        "  - short: event_competition\n"
        "    path: '/{sport}/leagues/{league}/events/{event_id}/competitions/{cid}'\n"
        "    path_params:\n"
        "      - { name: event_id, type: 'int|str', required: true }\n"
        "      - { name: cid, type: 'int|str', required: false, default_from: event_id }\n"
        "  - short: club_schedule\n"
        "    path: '/x/{team}/{season}'\n"
        "    now_variant: '/x/{team}/now'\n"
        "    path_params:\n"
        "      - { name: team, type: str, required: true }\n"
        "      - { name: season, type: 'int|str', required: false }\n",
        encoding="utf-8",
    )
    api = spec.load_espn_api(y, {})
    a = api.endpoints[0]
    assert [p.python_name for p in a.path_params] == ["athlete_id", "stat_type"]
    assert a.path_params[1].optional_segment is True
    b = api.endpoints[1]
    assert b.path_params[1].default_from == "event_id"
    c = api.endpoints[2]
    assert c.now_variant == "/x/{team}/now"


def _api_with(**fields):
    ep = spec.Endpoint(short="x", path="/x", **fields)
    return spec.EspnApi(api="a", host="h", name_pattern="{short}", endpoints=[ep])


def test_validate_league_keys_rejects_typos_in_each_field():
    import pytest

    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
    spec.validate_league_keys([_api_with(include_prefixes=["nba"], league_example_args={"wnba": {}})], cfg)
    with pytest.raises(spec.SpecError, match="nbaa"):
        spec.validate_league_keys([_api_with(include_prefixes=["nbaa"])], cfg)
    with pytest.raises(spec.SpecError, match="wnbaa"):
        spec.validate_league_keys([_api_with(league_example_args={"wnbaa": {}})], cfg)
    with pytest.raises(spec.SpecError, match="pwhll"):
        spec.validate_league_keys([_api_with(league_param_docs={"pwhll": {}})], cfg)
    # exclude_leagues takes ESPN slugs: a prefix (mls) or a typo (usa1) is refused, a slug passes.
    spec.validate_league_keys([_api_with(exclude_leagues=["usa.1", "cfl"])], cfg)
    for bad in ("mls", "usa1"):
        with pytest.raises(spec.SpecError, match="unknown league slug"):
            spec.validate_league_keys([_api_with(exclude_leagues=[bad])], cfg)


def test_validate_league_keys_checks_path_param_defaults():
    """A path default never puts ``None`` in a URL: a required param takes none, an optional one needs a value, a
    default_from or an optional segment, and a league default may null only an optional segment (season_qbr's
    nfl / cfb ``group_id``)."""
    import pytest

    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")

    def p(**kw):
        return spec.Param(python_name="g", api="g", is_query=False, **kw)

    def check(pp, league_defaults=None):
        spec.validate_league_keys([_api_with(path_params=[pp], league_defaults=league_defaults or {})], cfg)

    check(p(required=False, optional_segment=True), {"nfl": {"g": 9}, "cfb": {"g": None}})
    check(p(required=False, default=2), {"nfl": {"g": 3}})
    with pytest.raises(spec.SpecError, match="required path param g takes no default"):
        check(p(required=True, default=2))
    with pytest.raises(spec.SpecError, match="needs a default"):
        check(p(required=False))
    with pytest.raises(spec.SpecError, match="sets required path param g"):
        check(p(required=True), {"nfl": {"g": 9}})
    with pytest.raises(spec.SpecError, match="only an optional segment"):
        check(p(required=False, default=2), {"nfl": {"g": None}})


def test_validate_league_keys_checks_conditional_defaults():
    """A ``league_defaults_when`` rule that is malformed, or could never fire, fails at load."""
    import pytest

    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
    query = [spec.Param(python_name=n, api=n, type="int") for n in ("week", "season_type")]
    good = {"value": 2, "when": ["week"]}

    def check(raw):
        ep = _api_with(query_params=query, include_prefixes=["cfb"], league_defaults_when=raw)
        spec.validate_league_keys([ep], cfg)

    check({"cfb": {"season_type": good}})
    for raw, match in (
        (["cfb"], "must map league prefixes"),
        ({"nfl": {"season_type": good}}, "not emitted"),
        *(({"cfb": rules}, "must map query params") for rules in (None, {}, 2, "season_type", ["season_type"])),
        ({"cfb": {"season_typ": good}}, "not a query param"),
        *(({"cfb": {"season_type": rule}}, "must be {value") for rule in (2, {"value": 2})),
        *(({"cfb": {"season_type": {**good, "value": v}}}, "of type int") for v in (None, [2], True, "", "two")),
        *(
            ({"cfb": {"season_type": {**good, "when": w}}}, "when must list")
            for w in ([], "week", ["weeks"], [["week"]], [{"week": 1}], ["season_type"])
        ),
    ):
        with pytest.raises(spec.SpecError, match=match):
            check(raw)
    # not emitted for the league: an unknown prefix, or one the endpoint excludes
    for prefix, fields in (("cfbb", {}), ("nfl", {"exclude_leagues": ["nfl"]})):
        ep = _api_with(query_params=query, league_defaults_when={prefix: {"season_type": good}}, **fields)
        with pytest.raises(spec.SpecError, match=rf"\[{prefix}\]: the endpoint is not emitted"):
            spec.validate_league_keys([ep], cfg)


def test_load_espn_api_keeps_a_falsy_conditional_default_for_validation(tmp_path):
    """``league_defaults_when: []`` in a YAML reaches the check instead of loading as "no rules"."""
    import pytest

    cfg = spec.load_leagues(ENDPOINTS / "leagues.yaml")
    params = spec.load_parameters(ENDPOINTS / "parameters.yaml")
    y = tmp_path / "api.yaml"
    for raw in ("[]", "false", "0", '""', "null"):
        y.write_text(
            "api: x\nhost: cdn\nname_pattern: 'espn_{prefix}_{short}'\n"
            f"endpoints:\n  - short: foo\n    path: '/{{league}}/foo'\n    league_defaults_when: {raw}\n",
            encoding="utf-8",
        )
        with pytest.raises(spec.SpecError, match="must map league prefixes"):
            spec.validate_league_keys([spec.load_espn_api(y, params)], cfg)
