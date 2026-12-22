"""Temporary probe (one run): prints what each source answers. Removed before the PR."""
import base64, gzip, json, traceback

def sec(name, fn):
    print(f"\n######## {name}", flush=True)
    try: fn()
    except Exception as e: print("EXC", type(e).__name__, str(e)[:600]); traceback.print_exc(limit=3)

def dump(name, obj):
    b = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":")).encode(), mtime=0)).decode()
    for i in range(0, len(b), 4000): print(f"@@{name}|{i//4000:04d}|{b[i:i+4000]}")

def aba():
    from sportsdataverse.basketball.aba.aba_runtime import HOSTS, _body
    for lg, path in (("aba", "calendar/19/1"), ("aba", "standings/19/1"), ("aba", "calendar/20/1"), ("aba2", "standings/17/2"), ("aba2", "calendar/19/2")):
        try:
            html = _body(f"{HOSTS[lg]}/{path}/")[1]
            print(lg, path, len(html)); dump(lg + "_" + path.replace("/", "_"), [html])
        except Exception as e: print(lg, path, type(e).__name__, str(e)[:300])

def uefa():
    from sportsdataverse.soccer.uefa_runtime import _get
    B = {"competitionId": "1", "seasonYear": "2026"}
    for u, off in (("https://comp.uefa.com/v2/players", (0, 500, 1000, 1500, 2000)), ("https://comp.uefa.com/v2/teams", (50, 100)), ("https://match.uefa.com/v5/matches", (250, 300))):
        for o in off:
            try: d = _get(u, {**B, "limit": "500", "offset": str(o)}); print(u, o, "OK", len(d), [x.get("id") for x in d[:2]], [x.get("id") for x in d[-1:]])
            except Exception as e: print(u, o, type(e).__name__, str(e)[:200]); break
    from sportsdataverse.soccer import uefa as U
    print("wrappers", [f(competition_id="1", season_year="2026").shape for f in (U.uefa_matches, U.uefa_teams)])

def fox():
    import sportsdataverse.cfb.cfb_fox_ext as F, sportsdataverse.mbb.mbb_fox_ext as M
    import polars as pl
    s = F.fox_cfb_schedule(season=2025)
    print(s.shape); print(s.group_by("segment_id", "week_label", maintain_order=True).len().to_dicts()[-8:])
    print("null labels", s["week_label"].null_count())
    for f, k in ((F.fox_cfb_league_leaders, {"category": "passing"}), (M.fox_mbb_league_leaders, {"category": "scoring"})):
        d = f(**k); print(f.__name__, d.shape, d.columns); print(d.group_by("leaderboard", maintain_order=True).first().to_dicts())

def yahoo():
    from sportsdataverse.cfb.cfb_yahoo_ext import yahoo_cfb_team_season_stats as f
    import polars as pl, warnings
    warnings.simplefilter("ignore")
    dump("yahoo_teams", [r for y in range(2013, 2025) for r in f(season=y).filter(pl.col("team_abbreviation").is_in(["OSU", "ALA", "UGA", "CLEM", "ORE"])).to_dicts()])

for n, f in (("aba", aba), ("uefa", uefa), ("fox", fox), ("yahoo", yahoo)): sec(n, f)
