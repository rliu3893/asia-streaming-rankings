"""Configuration for the Asia Cross-Platform Streaming Rankings pipeline."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Dict, List

from dotenv import load_dotenv

# 專案根目錄與環境變數載入
BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

# TMDB API 設定
TMDB_API_KEY: str = os.getenv("TMDB_API_KEY", "").strip()
TMDB_API_BASE_URL: str = "https://api.themoviedb.org/3"
TMDB_IMAGE_BASE_URL: str = "https://image.tmdb.org/t/p/w500"
TMDB_LANGUAGE: str = "zh-TW"

# 輸出與日誌設定
OUTPUT_PATH: Path = Path(os.getenv("OUTPUT_PATH", str(BASE_DIR / "data" / "rankings.json")))
LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO").upper()

# 地區名稱對照（嚴格對應輸出 JSON 的 regions 欄位）
REGIONS: Dict[str, str] = {
    "asia_total": "亞洲總榜",
    "tw": "台灣",
    "jp_kr": "日韓",
    "sea": "東南亞",
}

# 國家代碼 -> 所屬區域對照
COUNTRY_TO_REGION: Dict[str, str] = {
    "TW": "tw",
    "JP": "jp_kr",
    "KR": "jp_kr",
    "SG": "sea",
    "TH": "sea",
    "ID": "sea",
}

# FlixPatrol 支援國家 slug 對照
FLIXPATROL_COUNTRIES: Dict[str, str] = {
    "TW": "taiwan",
    "JP": "japan",
    "KR": "south-korea",
    "SG": "singapore",
    "TH": "thailand",
    "ID": "indonesia",
}

# Netflix Tudum TSV 檔案中的國家名稱對照
TUDUM_COUNTRIES: Dict[str, str] = {
    "TW": "Taiwan",
    "JP": "Japan",
    "KR": "South Korea",
    "SG": "Singapore",
    "TH": "Thailand",
    "ID": "Indonesia",
}

# FlixPatrol 平台 slug 與標準顯示名稱
FLIXPATROL_PLATFORMS: Dict[str, str] = {
    "netflix": "Netflix",
    "disney": "Disney+",
}

# 各平台加權權重（單一平台名次基礎分 = 11 - rank，再乘上此權重）
PLATFORM_WEIGHTS: Dict[str, float] = {
    "Netflix": 1.0,
    "巴哈姆特動畫瘋": 0.8,
    "Disney+": 0.7,
    "Prime Video": 0.6,
    "Apple TV+": 0.6,
    # 台灣本土與亞洲區域 OTT 平台權重
    "friDay影音": 0.6,
    "LINE TV": 0.5,
    "Hami Video": 0.5,
    "愛奇藝": 0.5,
    "MyVideo": 0.5,
    "KKTV": 0.5,
    "CatchPlay+": 0.5,
    "Viu": 0.5,
    "WeTV": 0.5,
}
DEFAULT_LOCAL_OTT_WEIGHT: float = 0.5

# TMDB Watch Provider Discover 為「平台片庫熱度估計」（非官方實際觀看榜），乘上校正係數避免壓過 Netflix / 動畫瘋 / friDay 真實收視榜
TMDB_DISCOVER_WEIGHT_FACTOR: float = 0.55

# TMDB 官方 Watch Provider Discover 設定（跨平台且不受機房 IP 403 阻擋）
# 每個平台可指定已知 provider_id、動態名稱關鍵字（用於查詢 /watch/providers 補抓）與目標國家
TMDB_WATCH_PROVIDER_SPECS: List[Dict[str, object]] = [
    {
        "platform": "Disney+",
        "provider_ids": [337],
        "name_aliases": ["disney plus", "disney+"],
        "countries": ["TW", "JP", "KR", "SG", "TH", "ID"],
    },
    {
        "platform": "Prime Video",
        "provider_ids": [119],
        "name_aliases": ["amazon prime video"],
        "countries": ["TW", "JP", "KR", "SG", "TH", "ID"],
    },
    {
        "platform": "Apple TV+",
        "provider_ids": [350],
        "name_aliases": ["apple tv+", "apple tv plus"],
        "countries": ["TW", "JP", "KR", "SG", "TH", "ID"],
    },
    {
        "platform": "愛奇藝",
        "provider_ids": [581],
        "name_aliases": ["iqiyi"],
        "countries": ["TW", "SG", "TH", "ID"],
    },
    {
        "platform": "CatchPlay+",
        "provider_ids": [159],
        "name_aliases": ["catchplay"],
        "countries": ["TW", "SG", "ID"],
    },
    {
        "platform": "Viu",
        "provider_ids": [158],
        "name_aliases": ["viu"],
        "countries": ["SG", "TH", "ID"],
    },
    {
        "platform": "friDay影音",
        "provider_ids": [],
        "name_aliases": ["friday video", "friday"],
        "countries": ["TW"],
    },
    {
        "platform": "LINE TV",
        "provider_ids": [],
        "name_aliases": ["line tv"],
        "countries": ["TW"],
    },
    {
        "platform": "MyVideo",
        "provider_ids": [],
        "name_aliases": ["myvideo"],
        "countries": ["TW"],
    },
    {
        "platform": "KKTV",
        "provider_ids": [],
        "name_aliases": ["kktv"],
        "countries": ["TW"],
    },
    {
        "platform": "Hami Video",
        "provider_ids": [],
        "name_aliases": ["hami video", "hami"],
        "countries": ["TW"],
    },
    {
        "platform": "WeTV",
        "provider_ids": [],
        "name_aliases": ["wetv", "tencent video"],
        "countries": ["TW", "TH", "ID"],
    },
]

# 各平台基礎網址與搜尋連結樣板（用於補齊點擊前往觀看的連結）
PLATFORM_BASE_URLS: Dict[str, str] = {
    "Netflix": "https://www.netflix.com",
    "Disney+": "https://www.disneyplus.com",
    "Prime Video": "https://www.primevideo.com",
    "Apple TV+": "https://tv.apple.com",
    "friDay影音": "https://video.friday.tw",
    "LINE TV": "https://www.linetv.tw",
    "Hami Video": "https://hamivideo.hinet.net",
    "愛奇藝": "https://www.iq.com",
    "MyVideo": "https://www.myvideo.net.tw",
    "KKTV": "https://www.kktv.me",
    "CatchPlay+": "https://www.catchplay.com/tw",
    "Viu": "https://www.viu.com",
    "WeTV": "https://wetv.vip",
    "巴哈姆特動畫瘋": "https://ani.gamer.com.tw",
}

PLATFORM_SEARCH_URL_TEMPLATES: Dict[str, str] = {
    "Netflix": "https://www.netflix.com/search?q={q}",
    "Disney+": "https://www.disneyplus.com/search?q={q}",
    "Prime Video": "https://www.primevideo.com/search/ref=atv_nb_sr?phrase={q}",
    "Apple TV+": "https://tv.apple.com/tw/search?term={q}",
    "friDay影音": "https://video.friday.tw/search?keyword={q}",
    "LINE TV": "https://www.linetv.tw/search?q={q}",
    "Hami Video": "https://hamivideo.hinet.net/search.do?keyword={q}",
    "愛奇藝": "https://www.iq.com/search?query={q}",
    "MyVideo": "https://www.myvideo.net.tw/search?keyword={q}",
    "KKTV": "https://www.kktv.me/search?q={q}",
    "CatchPlay+": "https://www.catchplay.com/tw/search?q={q}",
    "Viu": "https://www.viu.com/",
    "WeTV": "https://wetv.vip/zh-tw/search?q={q}",
    "巴哈姆特動畫瘋": "https://ani.gamer.com.tw/search.php?keyword={q}",
}

# 爬蟲來源網址
FLIXPATROL_BASE_URL: str = "https://flixpatrol.com"
NETFLIX_TUDUM_COUNTRIES_TSV_URL: str = (
    "https://www.netflix.com/tudum/top10/data/all-weeks-countries.tsv"
)

# 台灣本土 OTT 公開真實排行榜網址
BAHAMUT_ANI_RANKING_URL: str = "https://ani.gamer.com.tw/animeList.php?sort=2"
FRIDAY_VIDEO_RANKING_URLS: List[Dict[str, str]] = [
    {"url": "https://video.friday.tw/ranking/1", "media_type": "tv"},       # 最多人觀看
    {"url": "https://video.friday.tw/ranking/489", "media_type": "tv"},     # 大勢韓劇排行
    {"url": "https://video.friday.tw/ranking/474", "media_type": "tv"},     # 跟播日劇排行
    {"url": "https://video.friday.tw/ranking/490", "media_type": "anime"},  # 暢看新番排行
    {"url": "https://video.friday.tw/ranking/497", "media_type": "movie"},  # 電影熱播排行
]
HAMI_VIDEO_RANKING_URLS: List[Dict[str, str]] = [
    {
        "url": "https://hamivideo.hinet.net/more.do?type=card_vod_horizontal&key=1671&menuId=166&filterType=new&getStr=0&isNew=1&isPopular=1&isScore=1&filter=1",
        "media_type": "tv",
    },
    {
        "url": "https://hamivideo.hinet.net/more.do?type=card_vod_horizontal&key=17&menuId=171&filterType=new&getStr=0&isNew=0&isPopular=0&isScore=0&filter=1",
        "media_type": "movie",
    },
]
IQIYI_RANKING_URL: str = "https://www.iq.com/ranking?lang=zh_tw"
LINE_TV_RANKING_URL: str = "https://www.linetv.tw/"

# HTTP 請求與重試設定
HTTP_TIMEOUT_SECONDS: int = 20
HTTP_MAX_RETRIES: int = 3
HTTP_BACKOFF_FACTOR: float = 1.5
REQUEST_DELAY_SECONDS: float = 0.25
USER_AGENT: str = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

# 作品產地（地區分類）對照
ORIGIN_LABELS: Dict[str, str] = {
    "tw": "台灣",
    "kr": "韓國",
    "jp": "日本",
    "cn_hk": "陸港",
    "sea": "東南亞",
    "west": "歐美",
    "other": "其他",
}

# 榜單上限設定（各類別獨立排名，不混排；保留各類別亞洲總榜 + 台灣分區 + 本土 OTT 代表作）
MAX_RANK_PER_SOURCE: int = 10
MAX_OUTPUT_ITEMS: int = 80
MAX_ITEMS_PER_TYPE: Dict[str, int] = {
    "tv": 25,
    "movie": 25,
    "anime": 15,
    "variety": 15,
}
MAX_TW_ITEMS_PER_TYPE: Dict[str, int] = {
    "tv": 15,
    "movie": 15,
    "anime": 10,
    "variety": 10,
}
MAX_TW_OUTPUT_ITEMS: int = 20
MAX_LOCAL_OTT_GUARANTEED: int = 3
TAIWAN_LOCAL_OTT_PLATFORMS: List[str] = [
    "巴哈姆特動畫瘋",
    "friDay影音",
    "愛奇藝",
    "Hami Video",
    "LINE TV",
]

# 各產地最低保留名額（確保韓片/日片/台片不會被好萊塢大片洗出最終名單）
MAX_PER_ORIGIN_GUARANTEED: Dict[str, int] = {
    "movie": 5,
    "tv": 4,
}
GUARANTEED_ORIGINS: List[str] = ["kr", "jp", "tw"]

# 針對亞洲本土電影補抓近期高熱度串流作品（避免 TMDB 依全球熱度排序時幾乎全是好萊塢大片）
REGIONAL_ORIGIN_DISCOVER_SPECS: List[Dict[str, object]] = [
    {
        "label": "韓國電影 (KR)",
        "media_type": "movie",
        "original_language": "ko",
        "origin_country": "KR",
        "countries": ["KR", "TW"],
        "limit": 6,
    },
    {
        "label": "日本電影 (JP)",
        "media_type": "movie",
        "original_language": "ja",
        "origin_country": "JP",
        "countries": ["JP", "TW"],
        "limit": 6,
    },
    {
        "label": "台灣電影 (TW)",
        "media_type": "movie",
        "original_language": "zh",
        "origin_country": "TW",
        "countries": ["TW"],
        "limit": 6,
    },
]
TARGET_COUNTRIES: List[str] = ["TW", "JP", "KR", "SG", "TH", "ID"]
