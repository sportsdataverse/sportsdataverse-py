"""Temporary probe: prints what each source answers. Removed before the PR."""
import base64, gzip, json, traceback
import requests
from collections import Counter

def sec(name, fn):
    print(f"\n######## {name}", flush=True)
    try: fn()
    except Exception as e: print("EXC", type(e).__name__, str(e)[:600]); traceback.print_exc(limit=3)

def dump(name, obj):
    b = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":")).encode(), mtime=0)).decode()
    for i in range(0, len(b), 4000): print(f"@@{name}|{i//4000:04d}|{b[i:i+4000]}")

def fox():
    from sportsdataverse._fox_layout import fox_get
    for sport, cat, who in (("cbk","scoring","player"),("nba","scoring","player"),("cfb","passing","player"),("cfb","rushing","player"),("cfb","passing","team")):
        for page in range(4):
            try: d = fox_get(f"{sport}/league/stats-con/{who}/{cat}/{page}", params={"groupId":"2"} if sport=="cfb" else None)
            except Exception as e: print(sport,cat,who,page,"EXC",type(e).__name__,str(e)[:150]); continue
            print(sport,cat,who,page,d.get("title"),d.get("segmentId"),[s.get("name") for s in d.get("selectionList") or []])
            for s in d.get("sectionList") or []:
                t=s.get("table") or {}; print("   ",s.get("id"),[c.get("text") for h in (t.get("headers") or [])[:1] for c in h["columns"]],len(t.get("rows") or []),[c.get("text") for r in (t.get("rows") or [])[:1] for c in r["columns"]])
            if (sport,cat,who,page) in (("cbk","scoring","player",0),("cfb","passing","player",0),("cfb","passing","player",1)):
                for s in d.get("sectionList") or []: 
                    if s.get("table"): s["table"]["rows"]=s["table"]["rows"][:3]
                dump(f"fox_{sport}_{cat}_{page}", d)
    for seg in ("2025-bowls-2","2025-10-1","2025-cfp-2","2025-1-1"):
        d=fox_get(f"cfb/league/scores-segment/{seg}", params={"groupId":"2"})
        print(seg,{k:v for k,v in d.items() if k not in("sectionList","quickNav")})
        for s in d.get("sectionList") or []: print("  ",{k:v for k,v in s.items() if k!="events"},len(s.get("events") or []))
    m=fox_get("cfb/scoreboard/main", params={"groupId":"2"})
    print([(g.get("title"),[(s.get("id"),s.get("title"),s.get("subtitle")) for s in g.get("selectionList") or []]) for g in m.get("selectionGroupList") or []])

def cbs():
    urls=["https://api.cbssports.com/napi/resource/league/59","https://api.cbssports.com/napi/resource/game/scoring/plays/1"]
    import re, pathlib
    from sportsdataverse._codegen_runtime import _CHROME_UA
    for u in urls:
        for h in ({}, {"User-Agent":_CHROME_UA}, {"User-Agent":_CHROME_UA,"Origin":"https://www.cbssports.com","Referer":"https://www.cbssports.com/"}):
            r=requests.get(u,headers=h,timeout=20); print(u,sorted(h),r.status_code,dict(r.headers),r.text[:300])
    r=requests.get("https://www.cbssports.com/nfl/scoreboard/",headers={"User-Agent":_CHROME_UA},timeout=30); print(r.status_code,len(r.text))
    print(sorted(set(re.findall(r"https?://[\w.-]*cbssports[\w.-]*/[\w./-]*(?:napi|api)[\w./-]*",r.text)))[:40])
    r=requests.get("https://api.cbssports.com/napi/",headers={"User-Agent":_CHROME_UA},timeout=20); print(r.status_code,r.text[:300])

def uefa():
    from sportsdataverse.soccer.uefa_runtime import _get
    B={"competitionId":"1","seasonYear":"2026"}
    for u in ("https://match.uefa.com/v5/matches","https://comp.uefa.com/v2/players","https://comp.uefa.com/v2/teams"):
        for extra in ({}, {"limit":"3"}, {"offset":"0"}, {"limit":"3","offset":"0"}, {"limit":"500","offset":"0"}):
            try: d=_get(u,{**B,**extra}); print(u,extra,"OK",len(d))
            except Exception as e: print(u,extra,type(e).__name__,str(e)[:200])

def aba():
    from sportsdataverse.basketball.aba import aba_calendar, aba_standings
    from sportsdataverse.basketball.aba import aba_parsers as P
    for lg in ("aba","aba2"):
        for y in range(2016,2027):
            for f in (aba_calendar,aba_standings):
                try: print(lg,y,f.__name__,f(season=y,league=lg).shape)
                except Exception as e: print(lg,y,f.__name__,type(e).__name__,str(e)[:400])

def s247():
    from sportsdataverse.cfb.sports247 import sports247_recruits
    seen={}
    for ps in (5,25,50,99,100,101,200):
        d=sports247_recruits(sport_key=1,year=2026,page_size=ps,return_parsed=False); p=d.get("players") or []
        seen[ps]=p
        print(ps,d.get("pagination"),len(p),"null composite",sum(x.get("compositeRating") is None for x in p),[(x["key"],x["lastName"],x.get("compositeRating"),x.get("compositeNationalRank")) for x in p[:6]], sorted(p[0])[:60] if p else None)
    p=seen[100]; nul=[i for i,x in enumerate(p) if x.get("compositeRating") is None]; print("null idx",nul); 
    if nul: print(json.dumps(p[nul[0]]))
    a={x["key"]:x.get("compositeRating") for x in seen[50]}; b={x["key"]:x.get("compositeRating") for x in seen[100]}
    print("overlap",len(a.keys()&b.keys()),"differ",[(k,a[k],b[k]) for k in a.keys()&b.keys() if a[k]!=b[k]][:10])
    for y in (2024,2025,2027):
        for pg in (1,2):
            d=sports247_recruits(sport_key=1,year=y,page_size=100,page=pg,return_parsed=False); p=d.get("players") or []; print(y,pg,len(p),sum(x.get("compositeRating") is None for x in p),[(x["lastName"],x.get("compositeNationalRank")) for x in p[:4]])

def yahoo():
    from sportsdataverse.cfb.cfb_yahoo_ext import yahoo_cfb_team_season_stats as f, yahoo_cfb_player_season_stats as g, yahoo_cfb_team_season_stats_legacy as h
    for y in range(2009,2027):
        d=f(season=y); cols=[c for c in d.columns if "sack" in c or "intercept" in c]
        a=d.filter(d["team_abbreviation"].is_in(["ALA","OSU"])).select(["team_abbreviation",*cols]).to_dicts() if d.height else None
        print(y,d.shape,a, {c:(d[c].cast(float,strict=False).min(),d[c].cast(float,strict=False).max()) for c in cols})
    for y in (2012,2013,2019,2021,2022): print("players",y,g(season=y).shape)
    r=f(season=2012,return_parsed=False); print(json.dumps(r)[:600])
    for y in (2012,2019,2021,2022):
        for cat,ss in (("Defense","SACKS"),("Passing","PASSING_YARDS")):
            try:
                d=h(season=y,category=cat,sort_stat=ss); print("legacy",y,cat,d.shape,d.filter(d["team_abbreviation"].is_in(["ALA","OSU"])).to_dicts() if d.height else None)
            except Exception as e: print("legacy",y,cat,type(e).__name__,str(e)[:200])

def sleeper():
    d=requests.get("https://api.sleeper.app/v1/players/nfl",timeout=60).json()
    g=[v.get("gsis_id") for v in d.values()]; print(len(d),"null",sum(x is None for x in g),"blank",sum(isinstance(x,str) and not x.strip() for x in g),"padded",sum(isinstance(x,str) and x!=x.strip() for x in g),"active null",sum(v.get("gsis_id") is None for v in d.values() if v.get("status")=="Active"),sum(v.get("status")=="Active" for v in d.values()))
    c=Counter(k for v in d.values() for k,x in v.items() if isinstance(x,str) and x!=x.strip()); print("padded cols",c); c=Counter(k for v in d.values() for k,x in v.items() if x==""); print("empty-string cols",c)
    pad=[(k,v) for k,v in d.items() if isinstance(v.get("gsis_id"),str) and v["gsis_id"]!=v["gsis_id"].strip()][:2]; ok=[(k,v) for k,v in d.items() if isinstance(v.get("gsis_id"),str) and v["gsis_id"]==v["gsis_id"].strip()][:1]; nn=[(k,v) for k,v in d.items() if v.get("status")=="Active" and v.get("gsis_id") is None][:1]
    dump("sleeper_players_gsis", dict(pad+ok+nn)); print([repr(v["gsis_id"]) for _,v in pad+ok])

def pll():
    from sportsdataverse.lacrosse import pll_schedule, pll_play_by_play
    import polars as pl
    for y in (2019,2021,2022,2023,2024,2025,2026):
        s=pll_schedule(year=y)
        slugs=[x for x in s["event_slug"].to_list() if x][3:5]
        for g in slugs:
            try: p=pll_play_by_play(event_slug=g); print(y,g,p.shape,p.group_by("event_type").agg(n=pl.len(),null_wp=pl.col("home_win_probability").null_count()).sort("n",descending=True).to_dicts())
            except Exception as e: print(y,g,type(e).__name__,str(e)[:200])

def euro():
    from sportsdataverse.basketball.euroleague import euroleague_game_points as euroleague_points
    import polars as pl, inspect; print(inspect.signature(euroleague_points))
    for s,g in (("E2024","1"),("E2025","10")):
        d=euroleague_points(season_code=s,game_code=g); print(d.shape,d.group_by("action","fastbreak").len().sort("action").to_dicts(), d.group_by("action","second_chance").len().sort("action").to_dicts() if "second_chance" in d.columns else d.columns)

for n,f in list(globals().items()):
    if n in ("fox","cbs","uefa","aba","s247","yahoo","sleeper","pll","euro"): sec(n,f)
