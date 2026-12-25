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
    "Disney+": 0.7,
    # 台灣本土 OTT 平台預設權重 0.5（預留擴充）
    "friDay影音": 0.5,
    "LINE TV": 0.5,
    "Hami Video": 0.5,
    "愛奇藝": 0.5,
}
DEFAULT_LOCAL_OTT_WEIGHT: float = 0.5

# 各平台基礎網址（用於補齊或預設連結）
PLATFORM_BASE_URLS: Dict[str, str] = {
    "Netflix": "https://www.netflix.com",
    "Disney+": "https://www.disneyplus.com",
    "friDay影音": "https://video.friday.tw",
    "LINE TV": "https://www.linetv.tw",
    "Hami Video": "https://hamivideo.hinet.net",
    "愛奇藝": "https://www.iq.com",
}

# 爬蟲來源網址
FLIXPATROL_BASE_URL: str = "https://flixpatrol.com"
NETFLIX_TUDUM_COUNTRIES_TSV_URL: str = (
    "https://www.netflix.com/tudum/top10/data/all-weeks-countries.tsv"
)

# HTTP 請求與重試設定
HTTP_TIMEOUT_SECONDS: int = 20
HTTP_MAX_RETRIES: int = 3
HTTP_BACKOFF_FACTOR: float = 1.5
REQUEST_DELAY_SECONDS: float = 0.6
USER_AGENT: str = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

# 榜單上限設定
MAX_RANK_PER_SOURCE: int = 10
MAX_OUTPUT_ITEMS: int = 50
TARGET_COUNTRIES: List[str] = ["TW", "JP", "KR", "SG", "TH", "ID"]
