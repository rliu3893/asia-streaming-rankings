#!/usr/bin/env python3
"""亞洲熱播總榜資料管線（方案 A 混合權威來源）。

來源：
1. Netflix 官方每週 Top10 TSV（各國）：TW / JP+KR / SEA 六國，最新週 + 前一週算 trend。
2. TMDB trending（週）補充熱度。
3. TMDB discover 補底：動漫（genre 16、JP/KR/CN 原產地、popularity）、綜藝（10764/10767）、
   日韓台影集/電影熱門，確保每類別 >=20 部且長青作不消失。
4. TMDB search/details/watch-providers 補中文片名、海報、評分、平台。
FlixPatrol 與巴哈姆特動畫瘋於 2026-12-26 實測回 403（Cloudflare），依規則不繞過，記錄於 README。
[改版] TMDB 憑證改由環境變數 TMDB_API_KEY 注入並以 urllib 直連 TMDB v3 API，本檔不含任何 Key。
"""
# [改版 1] 移除 subprocess，改匯入 urllib.error 與 urllib.parse 以直連 TMDB API
import csv, json, math, os, re, sys, time, urllib.error, urllib.parse, urllib.request
from collections import defaultdict
from datetime import datetime, timezone, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
# [改版 1] 腳本置於 repo 內 scripts/rankings_pipeline.py，故 repo 根目錄為上層目錄
REPO_ROOT = os.path.dirname(HERE)
CACHE = os.path.join(HERE, ".cache"); os.makedirs(CACHE, exist_ok=True)
# [改版 1] 移除本機 helper 路徑，改定義 TMDB v3 API 基底網址
TMDB_BASE = "https://api.themoviedb.org/3"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/120 Safari/537.36"}
NETFLIX_TSV = "https://www.netflix.com/tudum/top10/data/all-weeks-countries.tsv"
REGION_COUNTRIES = {"tw": ["Taiwan"], "jp_kr": ["Japan", "South Korea"],
                    "sea": ["Singapore", "Malaysia", "Thailand", "Indonesia", "Philippines", "Vietnam"]}
# 國家權重：台灣榜對 tw 區全重；日韓各 0.6；東南亞六國各 0.35（避免六國灌水壓過台灣）
COUNTRY_WEIGHT = {"Taiwan": 1.0, "Japan": 0.6, "South Korea": 0.6,
                  **{c: 0.35 for c in REGION_COUNTRIES["sea"]}}
PLATFORM_WEIGHT = {"Netflix": 1.0, "Disney+": 0.6, "HBO Max": 0.5, "friDay影音": 0.45,
                   "Apple TV+": 0.4, "Prime Video": 0.4, "LINE TV": 0.3, "WeTV": 0.3, "CatchPlay+": 0.3}
PROVIDER_MAP = {  # TMDB provider_id -> (顯示名, 首頁)
    8: ("Netflix", "https://www.netflix.com"), 337: ("Disney+", "https://www.disneyplus.com"),
    384: ("HBO Max", "https://www.hbomax.com"), 1899: ("HBO Max", "https://www.hbomax.com"),
    350: ("Apple TV+", "https://tv.apple.com"), 9: ("Prime Video", "https://www.primevideo.com"),
    119: ("Prime Video", "https://www.primevideo.com"), 283: ("Crunchyroll", "https://www.crunchyroll.com"),
    188: ("YouTube Premium", "https://www.youtube.com"), 192: ("YouTube", "https://www.youtube.com"),
}
ANIME_ORIGINS = {"JP", "KR", "CN", "TW"}
log = []
def note(msg): print(msg); log.append(msg)

# ---------- [改版 2] TMDB via urllib direct API (cached) ----------
def tmdb(path, params=None):
    key = re.sub(r"[^A-Za-z0-9]+", "_", path + json.dumps(params or {}, sort_keys=True))[:180]
    fp = os.path.join(CACHE, key + ".json")
    if os.path.exists(fp) and time.time() - os.path.getmtime(fp) < 86400:
        with open(fp, encoding="utf-8") as f:
            return json.load(f)
    api_key = os.environ["TMDB_API_KEY"].strip()
    if not api_key:
        raise RuntimeError("TMDB_API_KEY is empty")
    query_params = {"api_key": api_key, **(params or {})}
    url = f"{TMDB_BASE}{path}?{urllib.parse.urlencode(query_params)}"
    req = urllib.request.Request(url, headers={**UA, "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
        err_msg = str(e).replace(api_key, "***")[:200]
        note(f"TMDB FAIL {path} {params}: {err_msg}"); return {}
    with open(fp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)
    time.sleep(0.05)
    return data

GENRES = {}
for mt in ("tv", "movie"):
    for g in tmdb(f"/genre/{mt}/list", {"language": "zh-TW"}).get("genres", []):
        GENRES[g["id"]] = g["name"]

def classify(media_type, genre_ids, origins):
    if 16 in genre_ids and (set(origins) & ANIME_ORIGINS):
        return "anime"
    if media_type == "tv" and ({10764, 10767} & set(genre_ids)):
        return "variety"
    return media_type

# ---------- item pool ----------
items = {}  # (media_type, tmdb_id) -> dict
def add_item(media_type, r, source_score, region_scores):
    tid = r["id"]; key = (media_type, tid)
    origins = r.get("origin_country") or ([r["original_language"].upper()] if r.get("original_language") else [])
    it = items.get(key)
    if not it:
        date = r.get("first_air_date") or r.get("release_date") or ""
        it = items[key] = {
            "id": f"tmdb-{media_type}-{tid}", "tmdb_id": tid, "media_type": media_type,
            "type": classify(media_type, r.get("genre_ids", []), origins),
            "origin": (origins[0].lower() if origins else ""),
            "title_zh": r.get("name") or r.get("title") or "",
            "title_orig": r.get("original_name") or r.get("original_title") or "",
            "year": int(date[:4]) if date[:4].isdigit() else None,
            "genres": [GENRES[g] for g in r.get("genre_ids", []) if g in GENRES],
            "tmdb_rating": round(r.get("vote_average") or 0, 1),
            "poster_url": ("https://image.tmdb.org/t/p/w500" + r["poster_path"]) if r.get("poster_path") else None,
            "summary": r.get("overview") or "",
            "popularity": r.get("popularity") or 0,
            "region_scores": defaultdict(float), "netflix_rank_tw": None, "netflix_new": False,
            "sources": set(),
        }
    for region, s in region_scores.items():
        it["region_scores"][region] += s
    it["sources"].add(source_score)
    return it

def pop_score(pop, cap=12.0):
    """TMDB popularity -> 0..cap 對數分數，避免單一爆款壓垮平台榜分。"""
    return min(cap, math.log10(max(pop, 0) + 1) * 6)

# ---------- 1. Netflix official TSV ----------
def fetch_netflix():
    fp = os.path.join(CACHE, "all-weeks-countries.tsv")
    if not (os.path.exists(fp) and time.time() - os.path.getmtime(fp) < 86400):
        req = urllib.request.Request(NETFLIX_TSV, headers=UA)
        with urllib.request.urlopen(req, timeout=120) as resp, open(fp, "wb") as f:
            f.write(resp.read())
    rows = list(csv.DictReader(open(fp, encoding="utf-8"), delimiter="\t"))
    weeks = sorted({r["week"] for r in rows})
    latest, prev = weeks[-1], weeks[-2]
    note(f"Netflix TSV: {len(rows)} rows, latest week {latest}, prev {prev}")
    wanted = {c for cs in REGION_COUNTRIES.values() for c in cs}
    region_of = {c: reg for reg, cs in REGION_COUNTRIES.items() for c in cs}
    prev_titles = {(r["country_name"], r["show_title"]) for r in rows
                   if r["week"] == prev and r["country_name"] in wanted}
    agg = defaultdict(lambda: {"scores": defaultdict(float), "rank_tw": None, "new": False})
    for r in rows:
        if r["week"] != latest or r["country_name"] not in wanted:
            continue
        media = "movie" if r["category"] == "Films" else "tv"
        rank = int(r["weekly_rank"])
        score = (11 - rank) * PLATFORM_WEIGHT["Netflix"] * COUNTRY_WEIGHT[r["country_name"]]
        a = agg[(media, r["show_title"])]
        a["scores"][region_of[r["country_name"]]] += score
        if r["country_name"] == "Taiwan":
            a["rank_tw"] = rank
            a["new"] = (r["country_name"], r["show_title"]) not in prev_titles
    matched = unmatched = 0
    for (media, title), a in agg.items():
        res = tmdb(f"/search/{media}", {"query": title, "language": "zh-TW"}).get("results", [])
        res = [x for x in res if x.get("vote_count", 0) >= 5] or res
        if not res:
            unmatched += 1; note(f"Netflix unmatched on TMDB: {media} {title}"); continue
        best = max(res[:5], key=lambda x: (x.get("popularity", 0)))
        it = add_item(media, best, "netflix", dict(a["scores"]))
        it["netflix_rank_tw"] = a["rank_tw"]; it["netflix_new"] = a["new"]
        matched += 1
    note(f"Netflix titles aggregated {len(agg)}, TMDB matched {matched}, unmatched {unmatched}")

# ---------- 2/3. TMDB trending + discover 補底 ----------
def discover(media, params, label, region_split, pages=2, cap=12.0, score_by="popularity"):
    n = 0
    for page in range(1, pages + 1):
        res = tmdb(f"/discover/{media}", {**params, "language": "zh-TW", "page": page}).get("results", [])
        for r in res:
            if score_by == "vote_count":  # 長青口碑分：log 投票數，7617 票約 11.6 分
                s = min(cap, math.log10(max(r.get("vote_count", 0), 0) + 1) * 3)
            else:
                s = pop_score(r.get("popularity", 0), cap)
            add_item(media, r, label, {reg: s * w for reg, w in region_split.items()}); n += 1
    note(f"discover {label}: {n} results")

def fetch_tmdb_pools():
    for media in ("tv", "movie"):
        res = tmdb(f"/trending/{media}/week", {"language": "zh-TW"}).get("results", [])
        for i, r in enumerate(res):
            s = (20 - i) * 0.15
            add_item(media, r, "tmdb_trending", {"tw": s * 0.5, "jp_kr": s * 0.4, "sea": s * 0.3})
        note(f"TMDB trending {media}/week: {len(res)}")
    split = {"tw": 0.55, "jp_kr": 0.45, "sea": 0.3}  # 補底分數地區分配（模型假設，見 README）
    # 動漫長青補底：JP/KR/CN 動畫依 popularity，vote_count 門檻擋冷門灌水
    for origin in ("JP", "KR", "CN"):
        discover("tv", {"with_genres": "16", "with_origin_country": origin,
                        "sort_by": "popularity.desc", "vote_count.gte": "300"},
                 f"anime_tv_{origin}", split, pages=2 if origin == "JP" else 1, cap=8.0)
    # 長青口碑池：依投票數排序，確保鬼滅/我獨自升級/咒術迴戰等現象級作品不因當週熱度低而消失
    discover("tv", {"with_genres": "16", "with_origin_country": "JP",
                    "sort_by": "vote_count.desc", "vote_count.gte": "1000"},
             "anime_evergreen_JP", split, pages=2, cap=12.0, score_by="vote_count")
    discover("movie", {"with_genres": "16", "with_origin_country": "JP",
                       "sort_by": "popularity.desc", "vote_count.gte": "300"},
             "anime_movie_JP", split, pages=1)
    # 綜藝補底
    discover("tv", {"with_genres": "10764|10767", "with_original_language": "ko|ja|zh",
                    "sort_by": "popularity.desc", "vote_count.gte": "20"},
             "variety_asia", split, pages=2)
    # 影集/電影地區熱門補底（日韓台泰）
    for origin in ("KR", "JP", "TW", "TH"):
        discover("tv", {"with_origin_country": origin, "sort_by": "popularity.desc",
                        "vote_count.gte": "100", "without_genres": "16,10764,10767"},
                 f"tv_{origin}", split, pages=1)
    for origin in ("JP", "KR", "TW", "TH"):
        discover("movie", {"with_origin_country": origin, "sort_by": "popularity.desc",
                           "vote_count.gte": "100", "without_genres": "16"},
                 f"movie_{origin}", split, pages=1)

# ---------- platforms ----------
def fill_platforms(it):
    data = tmdb(f"/{it['media_type']}/{it['tmdb_id']}/watch/providers", {})
    tw = (data.get("results") or {}).get("TW") or {}
    plats, seen = [], set()
    for p in (tw.get("flatrate") or []) + (tw.get("ads") or []):
        pid = p["provider_id"]
        name, url = PROVIDER_MAP.get(pid, (p["provider_name"], tw.get("link") or "https://www.themoviedb.org"))
        if name in seen: continue
        seen.add(name)
        plats.append({"name": name, "rank_tw": it["netflix_rank_tw"] if name == "Netflix" else None, "url": url})
    if "netflix" in it["sources"] and "Netflix" not in seen:
        plats.insert(0, {"name": "Netflix", "rank_tw": it["netflix_rank_tw"],
                         "url": "https://www.netflix.com/tudum/top10/taiwan/"
                                + ("films" if it["media_type"] == "movie" else "tv")})
    if not plats:  # 無 TW 上架資訊：連 TMDB 頁，明標於 validation 計數
        plats = [{"name": "TMDB", "rank_tw": None,
                  "url": f"https://www.themoviedb.org/{it['media_type']}/{it['tmdb_id']}"}]
        it["no_tw_provider"] = True
    plats.sort(key=lambda p: -PLATFORM_WEIGHT.get(p["name"], 0.2))
    it["platforms"] = plats[:5]

# ---------- [改版 3] 寫死驗收規則（寫檔前檢查，失敗不覆蓋舊檔並回傳非零） ----------
REQUIRED_ANIME = ("鬼滅之刃", "我獨自升級", "咒術迴戰")

def validate_rankings(data):
    errors = []
    out_items = data.get("items") or []
    categories = ("tv", "movie", "anime", "variety")
    regions = ("asia_total", "tw", "jp_kr", "sea")
    by_type = {t: [it for it in out_items if it.get("type") == t] for t in categories}
    # 1. 每類別 >= 20 部
    for t in categories:
        if len(by_type[t]) < 20:
            errors.append(f"類別 {t} 數量不足：{len(by_type[t])} < 20")
    # 2. 各區各類別名次 1..N 連續無缺漏
    for reg in regions:
        for t in categories:
            cat_items = by_type[t]
            ranks = [it.get("ranks", {}).get(reg, {}).get("rank") for it in cat_items]
            if any(r is None for r in ranks) or sorted(ranks) != list(range(1, len(cat_items) + 1)):
                errors.append(f"類別 {t} 於地區 {reg} 名次不連續")
    # 3. 動漫必含鬼滅之刃 / 我獨自升級 / 咒術迴戰
    anime_titles = [it.get("title_zh") or "" for it in by_type["anime"]]
    for kw in REQUIRED_ANIME:
        if not any(kw in title for title in anime_titles):
            errors.append(f"動漫類別缺少必含作品：{kw}")
    return errors

def main():
    fetch_netflix()
    fetch_tmdb_pools()
    # 去重：同 tmdb_id 跨 media_type 不應發生；同名同年保留分數高者
    pool = list(items.values())
    note(f"pool size {len(pool)}")
    for it in pool:
        rs = it["region_scores"]
        it["asia_score"] = rs.get("tw", 0) * 1.0 + rs.get("jp_kr", 0) * 0.9 + rs.get("sea", 0) * 0.8
    # 每類別取 asia 前 40（動漫 45 保長青入榜），其餘捨棄
    keep = []
    for t in ("tv", "movie", "anime", "variety"):
        lst = sorted([i for i in pool if i["type"] == t], key=lambda i: -i["asia_score"])
        keep += lst[:45 if t == "anime" else 40]
        note(f"type {t}: pool {len(lst)}, kept {min(len(lst), 45 if t=='anime' else 40)}")
    for it in keep:
        fill_platforms(it)
        # 中文片名缺失時用原名；summary 缺失補抓 details zh-TW
        if not it["summary"]:
            d = tmdb(f"/{it['media_type']}/{it['tmdb_id']}", {"language": "zh-TW"})
            it["summary"] = d.get("overview") or ""
            if not it["title_zh"]:
                it["title_zh"] = d.get("name") or d.get("title") or it["title_orig"]
    # 各區各類別連續排名
    regions = ["asia_total", "tw", "jp_kr", "sea"]
    def score_of(it, reg):
        return it["asia_score"] if reg == "asia_total" else it["region_scores"].get(reg, 0)
    for reg in regions:
        for t in ("tv", "movie", "anime", "variety"):
            lst = sorted([i for i in keep if i["type"] == t], key=lambda i: -score_of(i, reg))
            for idx, it in enumerate(lst, 1):
                it.setdefault("ranks", {})[reg] = {
                    "rank": idx,
                    "trend": "new" if (reg == "tw" and it["netflix_new"]) else 0,
                    "score": round(score_of(it, reg), 1)}
    out_items = []
    for it in sorted(keep, key=lambda i: (i["type"], i["ranks"]["asia_total"]["rank"])):
        out_items.append({k: it[k] for k in
                          ("id", "tmdb_id", "type", "origin", "title_zh", "title_orig", "year",
                           "genres", "tmdb_rating", "poster_url", "summary", "ranks", "platforms")})
    now = datetime.now(timezone(timedelta(hours=8)))
    data = {"updated_at": now.isoformat(timespec="seconds"),
            "regions": {"asia_total": "亞洲總榜", "tw": "台灣", "jp_kr": "日韓", "sea": "東南亞"},
            "items": out_items}
    # [改版 4] 寫檔前先驗收；驗收失敗寫 log 後 exit(1)，不覆蓋既有 data/rankings.json
    errors = validate_rankings(data)
    if errors:
        for err in errors:
            note(f"VALIDATION FAILED: {err}")
        with open(os.path.join(HERE, "pipeline.log"), "w", encoding="utf-8") as f:
            f.write("\n".join(log) + "\n")
        sys.exit(1)
    note("VALIDATION PASSED")
    # [改版 4] 輸出路徑改為 repo 內 data/rankings.json，採暫存檔原子替換避免破壞舊檔
    out_dir = os.path.join(REPO_ROOT, "data")
    os.makedirs(out_dir, exist_ok=True)
    out_path = os.path.join(out_dir, "rankings.json")
    tmp_path = out_path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    os.replace(tmp_path, out_path)
    with open(os.path.join(HERE, "pipeline.log"), "w", encoding="utf-8") as f:
        f.write("\n".join(log) + "\n")
    note(f"wrote {len(out_items)} items, no_tw_provider={sum(1 for i in keep if i.get('no_tw_provider'))}")

if __name__ == "__main__":
    main()
