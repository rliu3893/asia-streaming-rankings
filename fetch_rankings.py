#!/usr/bin/env python3
"""Asia Cross-Platform Streaming Rankings (亞洲跨平台影劇熱播總榜) pipeline.

Combines:
1. Netflix Tudum official weekly country Top 10 (TW, JP, KR, SG, TH, ID)
2. TMDB official Watch Provider Discover API (Disney+, Prime Video, Apple TV+,
   愛奇藝, CatchPlay+, Viu, and dynamically matched Taiwan OTT providers)
3. Direct public ranking scrapers for FlixPatrol (with 403 circuit-breaker) and
   Taiwan local OTT platforms (friDay影音, Hami Video, 愛奇藝, LINE TV)

Enriches metadata via TMDB API (zh-TW), computes weighted regional scores & rank
trends against the previous data/rankings.json, and atomically writes the output.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import re
import sys
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from urllib.parse import quote_plus, urljoin

import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import config

# ---------------------------------------------------------------------------
# Logging Setup
# ---------------------------------------------------------------------------

TZ_TAIPEI = timezone(timedelta(hours=8))


def setup_logging(level_name: str = config.LOG_LEVEL) -> logging.Logger:
    """Configure structured console logging."""
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    return logging.getLogger("fetch_rankings")


logger = setup_logging()

# ---------------------------------------------------------------------------
# Data Structures
# ---------------------------------------------------------------------------


@dataclass
class RawRankEntry:
    """Normalized raw entry emitted by every platform scraper."""

    title: str
    media_type: str  # "tv" or "movie"
    platform: str  # e.g., "Netflix", "Disney+", "friDay影音"
    country: str  # ISO-2 code: "TW", "JP", "KR", "SG", "TH", "ID"
    rank: int  # 1..10
    url: str
    source: str  # e.g., "netflix_tudum", "tmdb_discover", "friday_video"
    year: Optional[int] = None
    tmdb_id: Optional[int] = None


# 靜態 TMDB 繁中類型備援表（若無法呼叫 /genre/*/list 時使用）
FALLBACK_GENRE_MAP_ZH: Dict[int, str] = {
    12: "冒險",
    14: "奇幻",
    16: "動畫",
    18: "劇情",
    27: "恐怖",
    28: "動作",
    35: "喜劇",
    36: "歷史",
    37: "西部",
    53: "驚悚",
    80: "犯罪",
    99: "紀錄",
    878: "科幻",
    9648: "懸疑",
    10402: "音樂",
    10749: "愛情",
    10751: "家庭",
    10752: "戰爭",
    10759: "動作冒險",
    10762: "兒童",
    10763: "新聞",
    10764: "實境秀",
    10765: "科幻奇幻",
    10766: "肥皂劇",
    10767: "脫口秀",
    10768: "戰爭與政治",
    10770: "電視電影",
}

# ---------------------------------------------------------------------------
# HTTP Session & Text Normalization Utilities
# ---------------------------------------------------------------------------


def create_http_session() -> requests.Session:
    """Create a requests Session configured with retry & exponential backoff."""
    session = requests.Session()
    retry = Retry(
        total=config.HTTP_MAX_RETRIES,
        connect=config.HTTP_MAX_RETRIES,
        read=config.HTTP_MAX_RETRIES,
        backoff_factor=config.HTTP_BACKOFF_FACTOR,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET", "HEAD"]),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    session.headers.update(
        {
            "User-Agent": config.USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
        }
    )
    return session


SEASON_SUFFIX_PATTERN = re.compile(
    r"(?:\s*[:\-–—]\s*(?:Season|Part|Volume|Vol\.?|Series)\s*\d+.*"
    r"|\s+(?:Season|Part|Vol\.?)\s*\d+.*"
    r"|\s*[:\-–—]\s*Limited Series.*"
    r"|\s*\((?:Season|Part|S)\s*\d+\)"
    r"|\s*[（(]\d{4}[）)]$"
    r"|\s*[（(]無刪減版[）)]$"
    r"|\s*第[一二三四五六七八九十\d]+[季部]$"
    r"|(?<=[\u4e00-\u9fff])[２３４５])$",
    re.IGNORECASE,
)

# 常見 OTT 徽章雜訊文字（避免被誤判為片名）
OTT_NOISE_PREFIX_PATTERN = re.compile(
    r"^(?:TOP\s*\d+\.?|獨家|免費|跟播中|新上架|新劇集|用券|【獨播】|"
    r"更新至第?\d+集|全\d+集|\d+集全|新集數即將更新|\d+\.\d+)\s*",
    re.IGNORECASE,
)


def clean_title_for_search(title: str) -> str:
    """Strip season/part suffixes and collapse whitespace for TMDB matching."""
    cleaned = re.sub(r"\s+", " ", title or "").strip()
    cleaned = SEASON_SUFFIX_PATTERN.sub("", cleaned).strip()
    return cleaned or (title or "").strip()


def clean_ott_title(raw_text: str) -> str:
    """Strip badge prefixes (e.g., 獨家, 免費, TOP 1) from scraped OTT titles."""
    text = re.sub(r"\s+", " ", raw_text or "").strip()
    prev = None
    while text and text != prev:
        prev = text
        text = OTT_NOISE_PREFIX_PATTERN.sub("", text).strip()
    # 移除尾部重複集數標註（例如 "雲初令 24集全"）
    text = re.sub(r"\s+(?:全\d+集|\d+集全|更新至第?\d+集|新劇集|新片上線|\d+\.\d+)$", "", text).strip()
    return text


def normalize_key(text: str) -> str:
    """Generate a deterministic lowercase alphanumeric key for fallback matching."""
    base = clean_title_for_search(text).lower()
    return re.sub(r"[^a-z0-9\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af]+", "-", base).strip("-")


def infer_media_type_from_heading(heading_text: str, default_type: str = "tv") -> str:
    """Infer whether a ranking section corresponds to movies or TV shows."""
    lower = heading_text.lower()
    if any(tok in lower for tok in ("movie", "film", "電影")):
        return "movie"
    if any(tok in lower for tok in ("tv", "show", "series", "劇", "影集")):
        return "tv"
    return default_type


def build_platform_fallback_url(platform: str, title: str) -> str:
    """Generate a platform search/browse link if a scraper does not have a direct title URL."""
    template = config.PLATFORM_SEARCH_URL_TEMPLATES.get(platform)
    if template and title:
        return template.format(q=quote_plus(title))
    return config.PLATFORM_BASE_URLS.get(platform, "")


# ---------------------------------------------------------------------------
# TMDB API Client (Enrichment + Official Watch Provider Discover)
# ---------------------------------------------------------------------------


WEST_ORIGIN_COUNTRIES: Set[str] = {
    "US", "GB", "CA", "AU", "NZ", "IE", "FR", "DE", "ES", "IT",
    "NL", "BE", "SE", "NO", "DK", "FI", "CH", "AT", "PL", "CZ",
    "PT", "MX", "BR", "AR", "CO", "RU", "UA",
}
SEA_ORIGIN_COUNTRIES: Set[str] = {"TH", "ID", "SG", "MY", "VN", "PH"}
WEST_LANGUAGES: Set[str] = {"en", "fr", "de", "es", "it", "pt", "nl", "sv", "da", "no", "pl", "ru"}
SEA_LANGUAGES: Set[str] = {"th", "id", "ms", "vi", "tl"}


def classify_origin(
    origin_countries: Optional[List[str]] = None,
    original_language: str = "",
    title_orig: str = "",
) -> str:
    """Classify a title's production origin into tw/kr/jp/cn_hk/sea/west/other."""
    codes = [str(c).upper() for c in (origin_countries or []) if c]
    if "TW" in codes:
        return "tw"
    if "KR" in codes:
        return "kr"
    if "JP" in codes:
        return "jp"
    if any(c in ("CN", "HK", "MO") for c in codes):
        return "cn_hk"
    if any(c in SEA_ORIGIN_COUNTRIES for c in codes):
        return "sea"
    if any(c in WEST_ORIGIN_COUNTRIES for c in codes):
        return "west"

    lang = (original_language or "").lower().strip()
    if lang == "ko":
        return "kr"
    if lang == "ja":
        return "jp"
    if lang in ("zh", "cn"):
        return "cn_hk"
    if lang in SEA_LANGUAGES:
        return "sea"
    if lang in WEST_LANGUAGES:
        return "west"

    # 若無 TMDB 語言/國家資訊，從原文文字推斷
    if re.search(r"[\uac00-\ud7af]", title_orig or ""):
        return "kr"
    if re.search(r"[\u3040-\u30ff]", title_orig or ""):
        return "jp"
    if re.search(r"[\u0e00-\u0e7f]", title_orig or ""):
        return "sea"
    if re.search(r"[\u4e00-\u9fff]", title_orig or ""):
        return "cn_hk"
    if re.search(r"[A-Za-z]", title_orig or ""):
        return "west"
    return "other"


class TMDBClient:
    """Lightweight TMDB v3 client for zh-TW metadata enrichment and Watch Provider rankings."""

    def __init__(
        self,
        api_key: str,
        session: requests.Session,
        language: str = config.TMDB_LANGUAGE,
    ) -> None:
        self.api_key = api_key.strip()
        self.session = session
        self.language = language
        self._genre_maps: Dict[str, Dict[int, str]] = {
            "tv": dict(FALLBACK_GENRE_MAP_ZH),
            "movie": dict(FALLBACK_GENRE_MAP_ZH),
        }
        self._search_cache: Dict[Tuple[str, str], Optional[Dict[str, Any]]] = {}
        self._id_cache: Dict[Tuple[str, int], Dict[str, Any]] = {}
        self._provider_catalog_cache: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
        self._genres_loaded = False

    @property
    def enabled(self) -> bool:
        return bool(self.api_key)

    def _get(self, path: str, params: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
        if not self.enabled:
            return None
        query_params: Dict[str, Any] = {"api_key": self.api_key, "language": self.language}
        if params:
            query_params.update(params)

        url = f"{config.TMDB_API_BASE_URL}/{path.lstrip('/')}"
        try:
            resp = self.session.get(url, params=query_params, timeout=config.HTTP_TIMEOUT_SECONDS)
            if resp.status_code == 200:
                return resp.json()
            logger.warning("TMDB API HTTP %s for %s (params=%s)", resp.status_code, path, params)
            return None
        except requests.RequestException as exc:
            logger.error("TMDB API request error for %s: %s", path, exc)
            return None
        except ValueError as exc:
            logger.error("TMDB API JSON decode error for %s: %s", path, exc)
            return None

    def load_genres(self) -> None:
        """Fetch zh-TW genre ID -> name mappings once per run (preserving zh-TW fallback names)."""
        if not self.enabled or self._genres_loaded:
            return
        for media_type in ("tv", "movie"):
            data = self._get(f"genre/{media_type}/list")
            if data and isinstance(data.get("genres"), list):
                for item in data["genres"]:
                    gid = item.get("id")
                    name = item.get("name")
                    # 已知類型優先保留內建正體中文名稱，避免 TMDB 偶爾回傳簡體（如 动作/惊悚/喜剧）
                    if isinstance(gid, int) and isinstance(name, str) and name and gid not in FALLBACK_GENRE_MAP_ZH:
                        self._genre_maps[media_type][gid] = name
        self._genres_loaded = True

    def build_enriched_from_raw(
        self,
        raw_item: Dict[str, Any],
        actual_type: str,
        fallback_title: str = "",
    ) -> Dict[str, Any]:
        """Convert a TMDB search/discover result object into our standardized item metadata."""
        self.load_genres()
        tmdb_id = int(raw_item["id"])
        title_zh = (raw_item.get("name") or raw_item.get("title") or fallback_title).strip()
        title_orig = (
            raw_item.get("original_name") or raw_item.get("original_title") or title_zh
        ).strip()

        date_str = (raw_item.get("first_air_date") or raw_item.get("release_date") or "").strip()
        year = int(date_str[:4]) if len(date_str) >= 4 and date_str[:4].isdigit() else None

        genre_ids = raw_item.get("genre_ids") or []
        genre_map = self._genre_maps.get(actual_type, FALLBACK_GENRE_MAP_ZH)
        genres = [genre_map[gid] for gid in genre_ids if gid in genre_map]

        display_type = actual_type
        if actual_type == "tv":
            if 16 in genre_ids:
                display_type = "anime"
            elif 10764 in genre_ids or 10767 in genre_ids:
                display_type = "variety"

        origin_countries = raw_item.get("origin_country") or []
        original_language = str(raw_item.get("original_language") or "")
        origin = classify_origin(origin_countries, original_language, title_orig)

        vote_avg = raw_item.get("vote_average")
        tmdb_rating = round(float(vote_avg), 1) if isinstance(vote_avg, (int, float)) else 0.0

        poster_path = raw_item.get("poster_path") or ""
        poster_url = f"{config.TMDB_IMAGE_BASE_URL}{poster_path}" if poster_path else ""
        summary = re.sub(r"\s+", " ", (raw_item.get("overview") or "")).strip()

        enriched = {
            "id": f"tmdb-{actual_type}-{tmdb_id}",
            "tmdb_id": tmdb_id,
            "type": display_type,
            "origin": origin,
            "title_zh": title_zh,
            "title_orig": title_orig,
            "year": year,
            "genres": genres,
            "tmdb_rating": tmdb_rating,
            "poster_url": poster_url,
            "summary": summary,
        }
        self._id_cache[(actual_type, tmdb_id)] = enriched
        return enriched

    def enrich(
        self,
        title: str,
        media_type: str,
        tmdb_id: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        """Resolve standardized TMDB metadata by pre-cached tmdb_id or zh-TW title search."""
        if not self.enabled:
            return None

        resolved_type = media_type if media_type in ("tv", "movie") else "tv"

        # 快速通道：TMDB Discover 來源已內建 tmdb_id 並快取完整中繼資料
        if tmdb_id is not None and (resolved_type, tmdb_id) in self._id_cache:
            return self._id_cache[(resolved_type, tmdb_id)]

        self.load_genres()
        query = clean_title_for_search(title)
        cache_key = (resolved_type, query.lower())
        if cache_key in self._search_cache:
            return self._search_cache[cache_key]

        data = self._get(
            f"search/{resolved_type}",
            params={"query": query, "include_adult": "false"},
        )
        results = (data or {}).get("results") or []

        # 若指定類型查無結果，嘗試以 multi search 備援
        if not results:
            multi = self._get("search/multi", params={"query": query, "include_adult": "false"})
            multi_results = [
                r
                for r in ((multi or {}).get("results") or [])
                if r.get("media_type") in ("tv", "movie")
            ]
            if multi_results:
                results = multi_results
                resolved_type = multi_results[0]["media_type"]

        if not results:
            logger.warning("TMDB 查無資料，保留原始片名: title=%r (type=%s)", title, media_type)
            self._search_cache[cache_key] = None
            return None

        best = self._pick_best_candidate(results, query)
        if best is None:
            logger.warning("TMDB 無精確符合的候選片名，保留原始片名: title=%r (type=%s)", title, media_type)
            self._search_cache[cache_key] = None
            return None
        actual_type = (
            best.get("media_type") if best.get("media_type") in ("tv", "movie") else resolved_type
        )
        enriched = self.build_enriched_from_raw(best, actual_type, fallback_title=query)
        self._search_cache[cache_key] = enriched
        time.sleep(0.12)  # 友善間隔，避免觸發 TMDB 速率限制
        return enriched

    def backfill_english_summary(self, item: Dict[str, Any]) -> None:
        """Backfill blank summary (en-US) and refine movie origin_country (e.g. TW vs CN/HK)."""
        if not self.enabled or not item.get("tmdb_id"):
            return
        need_summary = not item.get("summary")
        need_origin_refine = item.get("type") == "movie" and item.get("origin") in ("cn_hk", "other")
        if not need_summary and not need_origin_refine:
            return
        api_type = "movie" if item.get("type") == "movie" else "tv"
        detail = self._get(f"{api_type}/{item['tmdb_id']}", params={"language": "en-US"})
        if not detail:
            return
        if need_summary:
            overview = re.sub(r"\s+", " ", (detail.get("overview") or "")).strip()
            if overview:
                item["summary"] = overview
        if need_origin_refine:
            countries = list(detail.get("origin_country") or [])
            if not countries:
                countries = [
                    str(c.get("iso_3166_1") or "")
                    for c in (detail.get("production_countries") or [])
                    if isinstance(c, dict)
                ]
            if countries:
                item["origin"] = classify_origin(
                    countries,
                    str(detail.get("original_language") or ""),
                    str(item.get("title_orig") or ""),
                )
        time.sleep(0.08)

    def get_region_watch_providers(self, country: str, media_type: str) -> List[Dict[str, Any]]:
        """Fetch TMDB's live list of watch providers available in a given country."""
        if not self.enabled:
            return []
        cache_key = (country, media_type)
        if cache_key in self._provider_catalog_cache:
            return self._provider_catalog_cache[cache_key]

        data = self._get(f"watch/providers/{media_type}", params={"watch_region": country})
        providers = (data or {}).get("results") or []
        self._provider_catalog_cache[cache_key] = providers
        time.sleep(0.08)
        return providers

    def discover_top_by_providers(
        self,
        provider_ids: List[int],
        country: str,
        media_type: str,
        limit: int = config.MAX_RANK_PER_SOURCE,
    ) -> List[Dict[str, Any]]:
        """Fetch top recent/active streaming items on specific TMDB Watch Providers in a country."""
        if not self.enabled or not provider_ids:
            return []
        today = datetime.now(TZ_TAIPEI).date()
        params: Dict[str, Any] = {
            "watch_region": country,
            "with_watch_providers": "|".join(str(pid) for pid in sorted(set(provider_ids))),
            "with_watch_monetization_types": "flatrate|free|ads",
            "sort_by": "popularity.desc",
            "include_adult": "false",
            "page": 1,
        }
        # 加上近期上映／首播與播出時間窗，避免把 1989～2015 常駐美劇／老片（辛普森家庭、法網遊龍、實習醫生）排進熱播榜
        if media_type == "movie":
            params["primary_release_date.gte"] = (today - timedelta(days=730)).isoformat()
            params["primary_release_date.lte"] = today.isoformat()
        else:
            params["first_air_date.gte"] = (today - timedelta(days=365 * 5)).isoformat()
            params["first_air_date.lte"] = today.isoformat()
            params["air_date.gte"] = (today - timedelta(days=270)).isoformat()

        data = self._get(f"discover/{media_type}", params=params)
        time.sleep(0.08)
        return ((data or {}).get("results") or [])[:limit]

    @staticmethod
    def _pick_best_candidate(results: List[Dict[str, Any]], query: str) -> Optional[Dict[str, Any]]:
        """Select the best matching TMDB result: exact title match + recency + popularity.

        For ultra-short titles (<= 2 chars, e.g. 'V'), require an exact title match so
        a new title never gets mis-matched to an unrelated classic like 'V for Vendetta'.
        """
        q_norm = query.lower().strip()
        current_year = datetime.now(TZ_TAIPEI).year

        def parse_year(item: Dict[str, Any]) -> int:
            d = (item.get("first_air_date") or item.get("release_date") or "").strip()
            return int(d[:4]) if len(d) >= 4 and d[:4].isdigit() else 0

        def is_exact(item: Dict[str, Any]) -> bool:
            names = {
                (item.get("name") or "").lower().strip(),
                (item.get("title") or "").lower().strip(),
                (item.get("original_name") or "").lower().strip(),
                (item.get("original_title") or "").lower().strip(),
            }
            return q_norm in names

        exact_matches = [r for r in results if is_exact(r)]
        if len(q_norm) <= 2 and not exact_matches:
            return None

        pool = exact_matches if exact_matches else results[:8]

        def score_candidate(item: Dict[str, Any]) -> Tuple[int, int, float]:
            yr = parse_year(item)
            # 榜單作品絕大多數為近 3 年新作，優先避免誤配 10～20 年前的同名/相似舊片
            recent_bucket = 2 if yr >= current_year - 2 else (1 if yr >= current_year - 6 else 0)
            popularity = float(item.get("popularity") or 0.0)
            has_votes = 1 if (item.get("vote_count") or 0) >= 5 else 0
            return (recent_bucket, has_votes, popularity)

        return max(pool, key=score_candidate)


# ---------------------------------------------------------------------------
# Phase 1 Scrapers: FlixPatrol, Netflix Tudum & TMDB Watch Provider Discover
# ---------------------------------------------------------------------------


def parse_flixpatrol_html(
    html: str,
    platform_name: str,
    country_code: str,
    page_url: str,
) -> List[RawRankEntry]:
    """Parse FlixPatrol Top 10 country page into RawRankEntry records."""
    soup = BeautifulSoup(html, "lxml")
    entries: List[RawRankEntry] = []
    seen_slots: Set[Tuple[str, int]] = set()

    tables = soup.select("table.card-table") or soup.find_all("table")
    for table_idx, table in enumerate(tables):
        section_text = ""
        parent_card = table.find_parent(["div", "section"])
        if parent_card:
            heading = parent_card.find(["h1", "h2", "h3", "h4"])
            if heading:
                section_text = heading.get_text(" ", strip=True)
            elif parent_card.get("id"):
                section_text = str(parent_card.get("id"))
        if not section_text:
            prev_heading = table.find_previous(["h2", "h3", "h4"])
            if prev_heading:
                section_text = prev_heading.get_text(" ", strip=True)

        fallback_type = "movie" if table_idx == 0 else "tv"
        media_type = infer_media_type_from_heading(section_text, default_type=fallback_type)

        rows = table.select("tbody tr") or table.find_all("tr")
        for row in rows:
            cols = row.find_all("td")
            if len(cols) < 2:
                continue

            rank_match = re.search(r"\d+", cols[0].get_text(strip=True))
            if not rank_match:
                continue
            rank = int(rank_match.group(0))
            if rank < 1 or rank > config.MAX_RANK_PER_SOURCE:
                continue

            link_tag = cols[1].find("a") or row.find("a", href=re.compile(r"/title/"))
            if link_tag:
                title = link_tag.get_text(" ", strip=True)
                href = link_tag.get("href", "")
                item_url = urljoin(config.FLIXPATROL_BASE_URL, href) if href else page_url
            else:
                title = cols[1].get_text(" ", strip=True)
                item_url = page_url

            if not title:
                continue

            slot = (media_type, rank)
            if slot in seen_slots:
                continue
            seen_slots.add(slot)

            entries.append(
                RawRankEntry(
                    title=title,
                    media_type=media_type,
                    platform=platform_name,
                    country=country_code,
                    rank=rank,
                    url=item_url,
                    source="flixpatrol",
                )
            )

    return entries


def fetch_flixpatrol_rankings(session: requests.Session) -> List[RawRankEntry]:
    """Fetch public Top 10 charts from FlixPatrol (with early 403 circuit-breaker)."""
    all_entries: List[RawRankEntry] = []
    consecutive_403 = 0

    for platform_slug, platform_name in config.FLIXPATROL_PLATFORMS.items():
        for country_code, country_slug in config.FLIXPATROL_COUNTRIES.items():
            url = f"{config.FLIXPATROL_BASE_URL}/top10/{platform_slug}/{country_slug}/"
            try:
                resp = session.get(url, timeout=config.HTTP_TIMEOUT_SECONDS)
                if resp.status_code == 403:
                    consecutive_403 += 1
                    logger.warning(
                        "FlixPatrol HTTP 403 for %s (%s): %s",
                        platform_name,
                        country_code,
                        url,
                    )
                    if consecutive_403 >= 2:
                        logger.info(
                            "FlixPatrol blocked this IP with repeated 403; skipping remaining FlixPatrol pages."
                        )
                        return all_entries
                    continue

                consecutive_403 = 0
                if resp.status_code != 200:
                    logger.warning(
                        "FlixPatrol HTTP %s for %s (%s): %s",
                        resp.status_code,
                        platform_name,
                        country_code,
                        url,
                    )
                    continue

                parsed = parse_flixpatrol_html(resp.text, platform_name, country_code, url)
                logger.info(
                    "FlixPatrol fetched %d entries for %s [%s]",
                    len(parsed),
                    platform_name,
                    country_code,
                )
                all_entries.extend(parsed)
            except requests.RequestException as exc:
                logger.error(
                    "FlixPatrol request failed for %s [%s]: %s",
                    platform_name,
                    country_code,
                    exc,
                )
            except Exception as exc:  # noqa: BLE001
                logger.exception(
                    "Unexpected error parsing FlixPatrol %s [%s]: %s",
                    platform_name,
                    country_code,
                    exc,
                )
            finally:
                time.sleep(config.REQUEST_DELAY_SECONDS)

    return all_entries


def parse_netflix_tudum_tsv(tsv_text: str) -> List[RawRankEntry]:
    """Parse Netflix Tudum official all-weeks-countries.tsv for the latest week."""
    country_name_to_code = {name.lower(): code for code, name in config.TUDUM_COUNTRIES.items()}
    rows: List[Dict[str, str]] = []
    latest_week = ""

    reader = csv.DictReader(io.StringIO(tsv_text), delimiter="\t")
    for row in reader:
        country_name = (row.get("country_name") or "").strip().lower()
        if country_name not in country_name_to_code:
            continue
        week = (row.get("week") or "").strip()
        if not week:
            continue
        if week > latest_week:
            latest_week = week
        rows.append(row)

    if not latest_week:
        return []

    entries: List[RawRankEntry] = []
    for row in rows:
        if (row.get("week") or "").strip() != latest_week:
            continue

        country_name = (row.get("country_name") or "").strip().lower()
        country_code = country_name_to_code[country_name]
        category = (row.get("category") or "").strip().lower()
        media_type = "movie" if "film" in category else "tv"

        try:
            rank = int((row.get("weekly_rank") or "").strip())
        except ValueError:
            continue
        if rank < 1 or rank > config.MAX_RANK_PER_SOURCE:
            continue

        title = (row.get("show_title") or row.get("season_title") or "").strip()
        if not title:
            continue

        country_slug = config.FLIXPATROL_COUNTRIES.get(country_code, country_code.lower())
        cat_slug = "tv" if media_type == "tv" else ""
        tudum_url = f"https://www.netflix.com/tudum/top10/{country_slug}/{cat_slug}".rstrip("/")

        entries.append(
            RawRankEntry(
                title=title,
                media_type=media_type,
                platform="Netflix",
                country=country_code,
                rank=rank,
                url=tudum_url,
                source="netflix_tudum",
            )
        )

    logger.info(
        "Netflix Tudum parsed %d entries for latest week %s",
        len(entries),
        latest_week,
    )
    return entries


def fetch_netflix_tudum_rankings(session: requests.Session) -> List[RawRankEntry]:
    """Fetch official Netflix Tudum weekly country Top 10 dataset."""
    url = config.NETFLIX_TUDUM_COUNTRIES_TSV_URL
    try:
        resp = session.get(url, timeout=config.HTTP_TIMEOUT_SECONDS * 2)
        if resp.status_code != 200:
            logger.warning("Netflix Tudum TSV returned HTTP %s: %s", resp.status_code, url)
            return []
        return parse_netflix_tudum_tsv(resp.text)
    except requests.RequestException as exc:
        logger.error("Netflix Tudum request failed: %s", exc)
        return []
    except Exception as exc:  # noqa: BLE001
        logger.exception("Unexpected error parsing Netflix Tudum TSV: %s", exc)
        return []


def fetch_tmdb_watch_provider_rankings(tmdb_client: TMDBClient) -> List[RawRankEntry]:
    """Fetch per-platform, per-country Top 10 streaming charts via TMDB Watch Providers API.

    Uses TMDB's official /watch/providers + /discover endpoints (powered by JustWatch
    availability data) so Disney+, Prime Video, Apple TV+, 愛奇藝, CatchPlay+, Viu, and
    supported Taiwan OTT platforms are always populated cleanly from GitHub Actions.
    """
    if not tmdb_client.enabled:
        logger.info("Skipping TMDB Watch Provider rankings (TMDB_API_KEY not set).")
        return []

    all_entries: List[RawRankEntry] = []
    platform_totals: Dict[str, int] = defaultdict(int)

    for spec in config.TMDB_WATCH_PROVIDER_SPECS:
        platform = str(spec["platform"])
        static_ids = [int(pid) for pid in spec.get("provider_ids", [])]  # type: ignore[arg-type]
        aliases = [str(a).lower() for a in spec.get("name_aliases", [])]  # type: ignore[arg-type]
        countries = [str(c) for c in spec.get("countries", [])]  # type: ignore[arg-type]

        for country in countries:
            for media_type in ("tv", "movie"):
                try:
                    # 結合靜態 provider_id 與該國家即時 /watch/providers 名稱比對結果
                    resolved_ids: Set[int] = set(static_ids)
                    live_providers = tmdb_client.get_region_watch_providers(country, media_type)
                    for prov in live_providers:
                        pname = str(prov.get("provider_name") or "").lower()
                        pid = prov.get("provider_id")
                        if isinstance(pid, int) and any(alias in pname for alias in aliases):
                            resolved_ids.add(pid)

                    if not resolved_ids:
                        continue

                    items = tmdb_client.discover_top_by_providers(
                        provider_ids=sorted(resolved_ids),
                        country=country,
                        media_type=media_type,
                        limit=config.MAX_RANK_PER_SOURCE,
                    )
                    for rank_idx, raw_item in enumerate(items, start=1):
                        enriched = tmdb_client.build_enriched_from_raw(raw_item, media_type)
                        title = enriched["title_zh"] or enriched["title_orig"]
                        if not title:
                            continue
                        all_entries.append(
                            RawRankEntry(
                                title=title,
                                media_type=media_type,
                                platform=platform,
                                country=country,
                                rank=rank_idx,
                                url=build_platform_fallback_url(platform, title),
                                source="tmdb_discover",
                                year=enriched.get("year"),
                                tmdb_id=enriched["tmdb_id"],
                            )
                        )
                        platform_totals[platform] += 1
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "TMDB Discover failed for %s [%s/%s]: %s",
                        platform,
                        country,
                        media_type,
                        exc,
                    )

    # 補充抓取近期高熱度的韓國／日本／台灣本土電影（避免全球熱度排序被好萊塢大片霸佔）
    today = datetime.now(TZ_TAIPEI).date()
    major_provider_ids = "8|337|119|350|159|158"  # Netflix, Disney+, Prime, Apple TV+, CatchPlay+, Viu
    for rspec in getattr(config, "REGIONAL_ORIGIN_DISCOVER_SPECS", []):
        media_type = str(rspec["media_type"])
        orig_lang = str(rspec["original_language"])
        orig_country = str(rspec["origin_country"])
        limit = int(rspec.get("limit", 6))  # type: ignore[arg-type]
        countries = [str(c) for c in rspec.get("countries", [])]  # type: ignore[arg-type]
        for country in countries:
            try:
                params: Dict[str, Any] = {
                    "watch_region": country,
                    "with_watch_providers": major_provider_ids,
                    "with_watch_monetization_types": "flatrate|free|ads",
                    "with_original_language": orig_lang,
                    "with_origin_country": orig_country,
                    "primary_release_date.gte": (today - timedelta(days=730)).isoformat(),
                    "primary_release_date.lte": today.isoformat(),
                    "sort_by": "popularity.desc",
                    "include_adult": "false",
                    "page": 1,
                }
                data = tmdb_client._get(f"discover/{media_type}", params=params)
                time.sleep(0.08)
                results = ((data or {}).get("results") or [])[:limit]
                for rank_idx, raw_item in enumerate(results, start=1):
                    enriched = tmdb_client.build_enriched_from_raw(raw_item, media_type)
                    # 確保原生語言／產地標籤正確
                    if not enriched.get("origin") or enriched["origin"] in ("other", "cn_hk"):
                        if orig_country == "TW":
                            enriched["origin"] = "tw"
                        elif orig_country == "KR":
                            enriched["origin"] = "kr"
                        elif orig_country == "JP":
                            enriched["origin"] = "jp"
                    title = enriched["title_zh"] or enriched["title_orig"]
                    if not title:
                        continue
                    plat_name = "Netflix" if country in ("KR", "JP") else "Disney+"
                    all_entries.append(
                        RawRankEntry(
                            title=title,
                            media_type=media_type,
                            platform=plat_name,
                            country=country,
                            rank=rank_idx,
                            url=build_platform_fallback_url(plat_name, title),
                            source="tmdb_discover",
                            year=enriched.get("year"),
                            tmdb_id=enriched["tmdb_id"],
                        )
                    )
                    platform_totals[f"{rspec['label']}:{country}"] += 1
            except Exception as exc:  # noqa: BLE001
                logger.warning("TMDB regional origin discover failed for %s [%s]: %s", rspec["label"], country, exc)

    logger.info("TMDB Watch Provider Discover totals: %s", dict(platform_totals))
    return all_entries


# ---------------------------------------------------------------------------
# Phase 2 Scrapers: Taiwan Local OTT Platforms
# ---------------------------------------------------------------------------


def parse_friday_video_html(
    html: str,
    default_media_type: str,
    page_url: str,
) -> List[RawRankEntry]:
    """Parse friDay影音 ranking pages (e.g. /ranking/1, /ranking/497)."""
    soup = BeautifulSoup(html, "lxml")
    entries: List[RawRankEntry] = []
    seen_titles: Set[str] = set()

    # 1. 優先抓取影片詳細頁連結（/drama/detail/, /movie/detail/, /anime/detail/, /tvshow/detail/）
    detail_links = soup.select(
        'a[href*="/drama/detail/"], a[href*="/movie/detail/"], '
        'a[href*="/anime/detail/"], a[href*="/tvshow/detail/"]'
    )
    for link in detail_links:
        href = str(link.get("href") or "")
        raw_title = (
            link.get("title")
            or (link.find("img").get("alt") if link.find("img") else "")
            or link.get_text(" ", strip=True)
        )
        title = clean_ott_title(str(raw_title or ""))
        if not title or len(title) < 2:
            continue
        norm = normalize_key(title)
        if not norm or norm in seen_titles:
            continue
        seen_titles.add(norm)

        media_type = "movie" if "/movie/" in href else default_media_type
        entries.append(
            RawRankEntry(
                title=title,
                media_type=media_type,
                platform="friDay影音",
                country="TW",
                rank=len(entries) + 1,
                url=urljoin("https://video.friday.tw", href) if href else page_url,
                source="friday_video",
            )
        )
        if len(entries) >= config.MAX_RANK_PER_SOURCE:
            break

    return entries


def fetch_friday_video(session: requests.Session) -> List[RawRankEntry]:
    """抓取 friDay影音 台灣公開排行榜（最多人觀看 + 電影熱播排行）。"""
    all_entries: List[RawRankEntry] = []
    for target in config.FRIDAY_VIDEO_RANKING_URLS:
        url = target["url"]
        media_type = target["media_type"]
        try:
            resp = session.get(url, timeout=config.HTTP_TIMEOUT_SECONDS)
            if resp.status_code != 200:
                logger.warning("friDay影音 HTTP %s: %s", resp.status_code, url)
                continue
            parsed = parse_friday_video_html(resp.text, media_type, url)
            logger.info("friDay影音 fetched %d entries from %s", len(parsed), url)
            all_entries.extend(parsed)
        except requests.RequestException as exc:
            logger.warning("friDay影音 request failed (%s): %s", url, exc)
        except Exception as exc:  # noqa: BLE001
            logger.warning("friDay影音 parse error (%s): %s", url, exc)
        finally:
            time.sleep(config.REQUEST_DELAY_SECONDS)
    return all_entries


def parse_hami_video_html(
    html: str,
    default_media_type: str,
    page_url: str,
) -> List[RawRankEntry]:
    """Parse Hami Video public ranking pages (戲劇熱播排行榜 / 電影本週人氣榜)."""
    soup = BeautifulSoup(html, "lxml")
    entries: List[RawRankEntry] = []
    seen_titles: Set[str] = set()

    # Hami Video 卡片通常包含 product/ 或 vod/ 連結、data-title 屬性或帶 alt 的縮圖
    candidates = soup.select(
        'a[href*="product"], a[href*="vod"], a[href*="content"], '
        '.card a, .vodList a, .vod-card a, .list_box a'
    )
    skip_labels = {
        "更多", "最新", "人氣", "評分", "推薦", "影劇館+", "影劇館⁺", "戲劇", "電影",
        "動漫", "兒童", "登入", "免費看", "搜尋", "首頁", "排行榜",
    }
    for link in candidates:
        href = str(link.get("href") or "")
        if "more.do" in href or href.startswith("#") or href.startswith("javascript"):
            continue
        img = link.find("img")
        raw_title = (
            link.get("data-title")
            or link.get("title")
            or (img.get("alt") if img and img.get("alt") else "")
            or link.get_text(" ", strip=True)
        )
        title = clean_ott_title(str(raw_title or ""))
        if not title or len(title) < 2 or title in skip_labels:
            continue
        norm = normalize_key(title)
        if not norm or norm in seen_titles:
            continue
        seen_titles.add(norm)

        entries.append(
            RawRankEntry(
                title=title,
                media_type=default_media_type,
                platform="Hami Video",
                country="TW",
                rank=len(entries) + 1,
                url=urljoin("https://hamivideo.hinet.net/", href) if href else page_url,
                source="hami_video",
            )
        )
        if len(entries) >= config.MAX_RANK_PER_SOURCE:
            break

    return entries


def fetch_hami_video(session: requests.Session) -> List[RawRankEntry]:
    """抓取 Hami Video 台灣公開排行榜（戲劇熱播 + 電影本週人氣）。"""
    all_entries: List[RawRankEntry] = []
    for target in config.HAMI_VIDEO_RANKING_URLS:
        url = target["url"]
        media_type = target["media_type"]
        try:
            resp = session.get(url, timeout=config.HTTP_TIMEOUT_SECONDS)
            if resp.status_code != 200:
                logger.warning("Hami Video HTTP %s: %s", resp.status_code, url)
                continue
            parsed = parse_hami_video_html(resp.text, media_type, url)
            logger.info("Hami Video fetched %d entries from %s", len(parsed), url)
            all_entries.extend(parsed)
        except requests.RequestException as exc:
            logger.warning("Hami Video request failed (%s): %s", url, exc)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Hami Video parse error (%s): %s", url, exc)
        finally:
            time.sleep(config.REQUEST_DELAY_SECONDS)
    return all_entries


def parse_iqiyi_html(html: str, page_url: str) -> List[RawRankEntry]:
    """Parse iQIYI Taiwan ranking page (https://www.iq.com/ranking?lang=zh_tw)."""
    soup = BeautifulSoup(html, "lxml")
    entries: List[RawRankEntry] = []
    seen_titles: Set[str] = set()

    # 1. 嘗試解析 Next.js __NEXT_DATA__ 中的熱播榜結構
    next_data_tag = soup.find("script", id="__NEXT_DATA__")
    if next_data_tag and next_data_tag.string:
        try:
            blob = json.loads(next_data_tag.string)
            stack: List[Any] = [blob]
            while stack and len(entries) < config.MAX_RANK_PER_SOURCE:
                node = stack.pop()
                if isinstance(node, dict):
                    name = node.get("name") or node.get("title") or node.get("albumName")
                    play_url = node.get("playUrl") or node.get("albumUrl") or node.get("url")
                    if (
                        isinstance(name, str)
                        and isinstance(play_url, str)
                        and ("/album/" in play_url or "/play/" in play_url)
                    ):
                        title = clean_ott_title(name)
                        norm = normalize_key(title)
                        if title and norm and norm not in seen_titles:
                            seen_titles.add(norm)
                            entries.append(
                                RawRankEntry(
                                    title=title,
                                    media_type="tv",
                                    platform="愛奇藝",
                                    country="TW",
                                    rank=len(entries) + 1,
                                    url=urljoin("https://www.iq.com", play_url),
                                    source="iqiyi_tw",
                                )
                            )
                    for val in node.values():
                        if isinstance(val, (dict, list)):
                            stack.append(val)
                elif isinstance(node, list):
                    for item in reversed(node):
                        if isinstance(item, (dict, list)):
                            stack.append(item)
        except ValueError:
            pass

    if entries:
        return entries

    # 2. DOM 備援解析：抓取 /album/ 或 /play/ 連結
    for link in soup.select('a[href*="/album/"], a[href*="/play/"]'):
        href = str(link.get("href") or "")
        raw_title = link.get("title") or link.get_text(" ", strip=True)
        title = clean_ott_title(str(raw_title or ""))
        if not title or len(title) < 2:
            continue
        norm = normalize_key(title)
        if not norm or norm in seen_titles:
            continue
        seen_titles.add(norm)
        entries.append(
            RawRankEntry(
                title=title,
                media_type="tv",
                platform="愛奇藝",
                country="TW",
                rank=len(entries) + 1,
                url=urljoin("https://www.iq.com", href) if href else page_url,
                source="iqiyi_tw",
            )
        )
        if len(entries) >= config.MAX_RANK_PER_SOURCE:
            break

    return entries


def fetch_iqiyi_tw(session: requests.Session) -> List[RawRankEntry]:
    """抓取愛奇藝台灣站熱播排行榜（若被擋則由 TMDB Watch Provider provider_id=581 補位）。"""
    url = config.IQIYI_RANKING_URL
    try:
        resp = session.get(url, timeout=config.HTTP_TIMEOUT_SECONDS)
        if resp.status_code != 200:
            logger.warning("愛奇藝 HTTP %s: %s", resp.status_code, url)
            return []
        parsed = parse_iqiyi_html(resp.text, url)
        logger.info("愛奇藝 fetched %d entries from %s", len(parsed), url)
        return parsed
    except requests.RequestException as exc:
        logger.warning("愛奇藝 request failed: %s", exc)
        return []
    except Exception as exc:  # noqa: BLE001
        logger.warning("愛奇藝 parse error: %s", exc)
        return []


def fetch_line_tv(session: requests.Session) -> List[RawRankEntry]:
    """抓取 LINE TV 台灣熱門戲劇連結（若為 SPA/動態渲染則由 TMDB Watch Provider 補位）。"""
    url = config.LINE_TV_RANKING_URL
    try:
        resp = session.get(url, timeout=config.HTTP_TIMEOUT_SECONDS)
        if resp.status_code != 200:
            logger.warning("LINE TV HTTP %s: %s", resp.status_code, url)
            return []
        soup = BeautifulSoup(resp.text, "lxml")
        entries: List[RawRankEntry] = []
        seen_titles: Set[str] = set()
        for link in soup.select('a[href*="/drama/"]'):
            href = str(link.get("href") or "")
            if not re.search(r"/drama/\d+", href):
                continue
            raw_title = (
                link.get("title")
                or (link.find("img").get("alt") if link.find("img") else "")
                or link.get_text(" ", strip=True)
            )
            title = clean_ott_title(str(raw_title or ""))
            norm = normalize_key(title)
            if not title or len(title) < 2 or not norm or norm in seen_titles:
                continue
            seen_titles.add(norm)
            entries.append(
                RawRankEntry(
                    title=title,
                    media_type="tv",
                    platform="LINE TV",
                    country="TW",
                    rank=len(entries) + 1,
                    url=urljoin("https://www.linetv.tw", href),
                    source="line_tv",
                )
            )
            if len(entries) >= config.MAX_RANK_PER_SOURCE:
                break
        logger.info("LINE TV fetched %d entries from %s", len(entries), url)
        return entries
    except requests.RequestException as exc:
        logger.warning("LINE TV request failed: %s", exc)
        return []
    except Exception as exc:  # noqa: BLE001
        logger.warning("LINE TV parse error: %s", exc)
        return []


def parse_bahamut_ani_html(html: str, page_url: str) -> List[RawRankEntry]:
    """Parse 巴哈姆特動畫瘋 monthly popularity chart (animeList.php?sort=2)."""
    soup = BeautifulSoup(html, "lxml")
    entries: List[RawRankEntry] = []
    seen_titles: Set[str] = set()

    cards = soup.select("a.theme-list-main") or soup.select('a[href*="animeRef.php"]')
    for card in cards:
        href = str(card.get("href") or "")
        name_el = card.select_one(".theme-name")
        raw_title = (
            name_el.get_text(" ", strip=True)
            if name_el
            else (card.get("title") or card.get_text(" ", strip=True))
        )
        title = clean_ott_title(str(raw_title or ""))
        norm = normalize_key(title)
        if not title or len(title) < 2 or not norm or norm in seen_titles:
            continue
        seen_titles.add(norm)
        entries.append(
            RawRankEntry(
                title=title,
                media_type="anime",
                platform="巴哈姆特動畫瘋",
                country="TW",
                rank=len(entries) + 1,
                url=urljoin("https://ani.gamer.com.tw/", href) if href else page_url,
                source="bahamut_ani",
            )
        )
        if len(entries) >= config.MAX_RANK_PER_SOURCE:
            break

    return entries


def fetch_bahamut_ani(session: requests.Session) -> List[RawRankEntry]:
    """抓取巴哈姆特動畫瘋台灣月人氣排行榜（真實觀看次數排序）。"""
    url = config.BAHAMUT_ANI_RANKING_URL
    try:
        resp = session.get(url, timeout=config.HTTP_TIMEOUT_SECONDS)
        if resp.status_code != 200:
            logger.warning("巴哈姆特動畫瘋 HTTP %s: %s", resp.status_code, url)
            return []
        parsed = parse_bahamut_ani_html(resp.text, url)
        logger.info("巴哈姆特動畫瘋 fetched %d entries from %s", len(parsed), url)
        return parsed
    except requests.RequestException as exc:
        logger.warning("巴哈姆特動畫瘋 request failed: %s", exc)
        return []
    except Exception as exc:  # noqa: BLE001
        logger.warning("巴哈姆特動畫瘋 parse error: %s", exc)
        return []


# 模組化爬蟲註冊表（新增平台僅需於此註冊即可）
ScraperFunc = Callable[[requests.Session], List[RawRankEntry]]

SCRAPER_REGISTRY: Dict[str, ScraperFunc] = {
    "netflix_tudum": fetch_netflix_tudum_rankings,
    "flixpatrol": fetch_flixpatrol_rankings,
    # 台灣本土 OTT 平台真實榜單爬蟲
    "bahamut_ani": fetch_bahamut_ani,
    "friday_video": fetch_friday_video,
    "hami_video": fetch_hami_video,
    "iqiyi_tw": fetch_iqiyi_tw,
    "line_tv": fetch_line_tv,
}

# ---------------------------------------------------------------------------
# Scoring, Aggregation & Trend Computation
# ---------------------------------------------------------------------------


def load_previous_rankings(output_path: Path) -> Dict[str, Dict[str, Optional[int]]]:
    """Load previous rankings.json to compute regional rank trends."""
    if not output_path.exists():
        return {}

    try:
        data = json.loads(output_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("Failed to read previous rankings at %s: %s", output_path, exc)
        return {}

    prev_map: Dict[str, Dict[str, Optional[int]]] = {}
    for item in data.get("items", []):
        ranks = item.get("ranks") or {}
        region_ranks = {
            region: (ranks.get(region) or {}).get("rank")
            for region in config.REGIONS
        }
        item_id = item.get("id")
        if item_id:
            prev_map[str(item_id)] = region_ranks
        tmdb_id = item.get("tmdb_id")
        if tmdb_id is not None:
            prev_map[f"tmdb_id:{tmdb_id}"] = region_ranks
        title_orig = item.get("title_orig")
        if title_orig:
            prev_map[f"title:{normalize_key(title_orig)}"] = region_ranks

    return prev_map


def compute_base_score(rank: float) -> float:
    """Base score formula: 11 - rank (Rank 1 = 10 pts, Rank 10 = 1 pt)."""
    return max(0.0, 11.0 - float(rank))


def get_platform_weight(platform: str) -> float:
    """Return configured platform weight (defaults to local OTT weight 0.5)."""
    return config.PLATFORM_WEIGHTS.get(platform, config.DEFAULT_LOCAL_OTT_WEIGHT)


def _source_url_priority(source: str) -> int:
    """Prefer direct OTT / official title URLs over generic search links."""
    if source in ("bahamut_ani", "friday_video", "hami_video", "iqiyi_tw", "line_tv", "flixpatrol"):
        return 0
    if source == "netflix_tudum":
        return 1
    return 2


def _source_weight_factor(source: str) -> float:
    """Give real viewership charts full weight (1.0) and TMDB catalog estimates a calibrated factor."""
    if source == "tmdb_discover":
        return config.TMDB_DISCOVER_WEIGHT_FACTOR
    return 1.0


def aggregate_and_score(
    raw_entries: List[RawRankEntry],
    tmdb_client: TMDBClient,
    previous_ranks: Dict[str, Dict[str, Optional[int]]],
    updated_at: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Enrich raw entries via TMDB, compute weighted regional scores, ranks, and trends."""
    items_meta: Dict[str, Dict[str, Any]] = {}
    # item_id -> (country, platform) -> list of RawRankEntry
    item_slots: Dict[str, Dict[Tuple[str, str], List[RawRankEntry]]] = defaultdict(
        lambda: defaultdict(list)
    )

    for entry in raw_entries:
        search_type = "tv" if entry.media_type == "anime" else entry.media_type
        enriched = tmdb_client.enrich(entry.title, search_type, tmdb_id=entry.tmdb_id)
        if enriched:
            item_id = enriched["id"]
            if item_id not in items_meta:
                items_meta[item_id] = dict(enriched)
            if entry.media_type == "anime" and items_meta[item_id]["type"] == "tv":
                items_meta[item_id]["type"] = "anime"
        else:
            slug = normalize_key(entry.title) or "unknown"
            item_id = f"raw-{entry.media_type}-{slug}"
            if item_id not in items_meta:
                clean_raw = clean_title_for_search(entry.title)
                fallback_origin = (
                    "jp" if entry.source == "bahamut_ani" else classify_origin(title_orig=clean_raw)
                )
                items_meta[item_id] = {
                    "id": item_id,
                    "tmdb_id": None,
                    "type": entry.media_type,
                    "origin": fallback_origin,
                    "title_zh": clean_raw,
                    "title_orig": clean_raw,
                    "year": entry.year,
                    "genres": ["動畫"] if entry.media_type == "anime" else [],
                    "tmdb_rating": 0.0,
                    "poster_url": "",
                    "summary": "",
                }

        item_slots[item_id][(entry.country, entry.platform)].append(entry)

    # Step 2: 計算每個項目的各區域加權分數與平台列表
    scored_items: List[Dict[str, Any]] = []
    for item_id, meta in items_meta.items():
        region_scores: Dict[str, float] = {
            "tw": 0.0,
            "jp_kr": 0.0,
            "sea": 0.0,
            "asia_total": 0.0,
        }
        platform_records: Dict[str, Dict[str, Any]] = {}

        for (country, platform), slot_entries in item_slots[item_id].items():
            # 同一 (國家, 平台) 若同時有多來源，先優先採用真實收視榜（若無再採用 TMDB 片庫估計）
            real_entries = [e for e in slot_entries if e.source != "tmdb_discover"]
            effective_entries = real_entries if real_entries else slot_entries
            avg_base = sum(
                compute_base_score(e.rank) * _source_weight_factor(e.source)
                for e in effective_entries
            ) / len(effective_entries)
            weighted = avg_base * get_platform_weight(platform)

            region_key = config.COUNTRY_TO_REGION.get(country)
            if region_key in region_scores:
                region_scores[region_key] += weighted

            preferred_entry = min(
                slot_entries,
                key=lambda e: (_source_url_priority(e.source), e.rank),
            )
            existing_plat = platform_records.get(platform)
            if existing_plat is None:
                platform_records[platform] = {
                    "name": platform,
                    "rank_tw": preferred_entry.rank if country == "TW" else None,
                    "url": preferred_entry.url
                    or build_platform_fallback_url(platform, meta["title_zh"] or meta["title_orig"]),
                    "_prio": _source_url_priority(preferred_entry.source),
                }
            else:
                if country == "TW":
                    if (
                        existing_plat["rank_tw"] is None
                        or preferred_entry.rank < existing_plat["rank_tw"]
                    ):
                        existing_plat["rank_tw"] = preferred_entry.rank
                    if preferred_entry.url and _source_url_priority(preferred_entry.source) <= existing_plat["_prio"]:
                        existing_plat["url"] = preferred_entry.url
                        existing_plat["_prio"] = _source_url_priority(preferred_entry.source)

        region_scores["asia_total"] = (
            region_scores["tw"] + region_scores["jp_kr"] + region_scores["sea"]
        )

        sorted_platforms = [
            {"name": p["name"], "rank_tw": p["rank_tw"], "url": p["url"]}
            for p in sorted(
                platform_records.values(),
                key=lambda p: (
                    0 if p["rank_tw"] is not None else 1,
                    p["rank_tw"] if p["rank_tw"] is not None else 999,
                    -get_platform_weight(p["name"]),
                    p["name"],
                ),
            )
        ]

        item_obj = {
            **meta,
            "origin": meta.get("origin") or classify_origin(title_orig=meta.get("title_orig", "")),
            "ranks": {
                region: {
                    "rank": None,
                    "trend": None,
                    "score": round(region_scores[region], 1),
                }
                for region in config.REGIONS
            },
            "platforms": sorted_platforms,
        }
        scored_items.append(item_obj)

    # Step 3: 依作品類別（tv / movie / anime / variety）各自獨立計算各區域（asia_total, tw, jp_kr, sea）名次與 trend，絕不混排
    items_by_type: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for it in scored_items:
        items_by_type[it["type"]].append(it)

    for item_type, group_items in items_by_type.items():
        for region in config.REGIONS:
            ranked_subset = [it for it in group_items if it["ranks"][region]["score"] > 0]
            ranked_subset.sort(
                key=lambda it: (
                    -it["ranks"][region]["score"],
                    -(it["tmdb_rating"] or 0.0),
                    (it["title_orig"] or "").lower(),
                )
            )
            for idx, item in enumerate(ranked_subset, start=1):
                item["ranks"][region]["rank"] = idx

                prev_region_map = (
                    previous_ranks.get(item["id"])
                    or (previous_ranks.get(f"tmdb_id:{item['tmdb_id']}") if item["tmdb_id"] else None)
                    or previous_ranks.get(f"title:{normalize_key(item['title_orig'])}")
                    or {}
                )
                prev_rank = prev_region_map.get(region)
                if isinstance(prev_rank, int) and prev_rank > 0:
                    item["ranks"][region]["trend"] = prev_rank - idx
                else:
                    item["ranks"][region]["trend"] = "new"

    # 最終保留聯集：各類別亞洲總榜配額 ∪ 各類別台灣分區配額 ∪ 各台灣本土 OTT（friDay影音/愛奇藝/Hami Video/LINE TV）前 3 名
    type_order = {"tv": 0, "movie": 1, "anime": 2, "variety": 3}
    selected_ids: Set[str] = set()

    for item_type, group_items in items_by_type.items():
        asia_cap = config.MAX_ITEMS_PER_TYPE.get(item_type, 15)
        tw_cap = config.MAX_TW_ITEMS_PER_TYPE.get(item_type, 10)

        asia_sorted = sorted(
            (it for it in group_items if it["ranks"]["asia_total"]["rank"] is not None),
            key=lambda it: it["ranks"]["asia_total"]["rank"],
        )
        selected_ids.update(it["id"] for it in asia_sorted[:asia_cap])

        tw_sorted = sorted(
            (it for it in group_items if it["ranks"]["tw"]["rank"] is not None),
            key=lambda it: it["ranks"]["tw"]["rank"],
        )
        selected_ids.update(it["id"] for it in tw_sorted[:tw_cap])

    all_tw_ranked = sorted(
        (it for it in scored_items if it["ranks"]["tw"]["rank"] is not None),
        key=lambda it: (it["ranks"]["tw"]["rank"], -it["ranks"]["tw"]["score"]),
    )
    for local_plat in config.TAIWAN_LOCAL_OTT_PLATFORMS:
        plat_tw_items = [
            it
            for it in all_tw_ranked
            if any(p["name"] == local_plat and p["rank_tw"] is not None for p in it["platforms"])
        ]
        plat_tw_items.sort(
            key=lambda it: (
                min(
                    p["rank_tw"]
                    for p in it["platforms"]
                    if p["name"] == local_plat and p["rank_tw"] is not None
                ),
                it["ranks"]["tw"]["rank"] or 9999,
            )
        )
        selected_ids.update(
            it["id"] for it in plat_tw_items[: config.MAX_LOCAL_OTT_GUARANTEED]
        )

    # 確保韓國／日本／台灣本土電影與戲劇都有代表作保留，不被好萊塢大片洗掉
    origin_caps = getattr(config, "MAX_PER_ORIGIN_GUARANTEED", {})
    guaranteed_origins = getattr(config, "GUARANTEED_ORIGINS", [])
    for item_type, origin_cap in origin_caps.items():
        group_items = items_by_type.get(item_type, [])
        for orig in guaranteed_origins:
            orig_items = sorted(
                (it for it in group_items if it.get("origin") == orig and it["ranks"]["asia_total"]["rank"] is not None),
                key=lambda it: (it["ranks"]["asia_total"]["rank"], -(it["tmdb_rating"] or 0.0)),
            )
            selected_ids.update(it["id"] for it in orig_items[:origin_cap])

    final_items = [it for it in scored_items if it["id"] in selected_ids]
    final_items.sort(
        key=lambda it: (
            type_order.get(it["type"], 99),
            it["ranks"]["asia_total"]["rank"] or 9999,
            -it["ranks"]["asia_total"]["score"],
        )
    )

    # 僅針對最終入榜作品補齊空白英文簡介與華語電影產地精確分類
    for item in final_items:
        tmdb_client.backfill_english_summary(item)

    ts = (updated_at or datetime.now(TZ_TAIPEI)).astimezone(TZ_TAIPEI)
    return {
        "updated_at": ts.replace(microsecond=0).isoformat(),
        "regions": dict(config.REGIONS),
        "origins": dict(config.ORIGIN_LABELS),
        "items": final_items,
    }


# ---------------------------------------------------------------------------
# Pipeline Entrypoint
# ---------------------------------------------------------------------------


def collect_all_raw_rankings(
    session: requests.Session,
    tmdb_client: Optional[TMDBClient] = None,
) -> Tuple[List[RawRankEntry], Dict[str, int]]:
    """Run all registered scrapers + TMDB Watch Provider Discover with error isolation."""
    all_entries: List[RawRankEntry] = []
    source_counts: Dict[str, int] = {}

    for source_name, scraper_fn in SCRAPER_REGISTRY.items():
        try:
            entries = scraper_fn(session)
            source_counts[source_name] = len(entries)
            all_entries.extend(entries)
            logger.info("Source '%s' returned %d entries.", source_name, len(entries))
        except Exception as exc:  # noqa: BLE001
            source_counts[source_name] = 0
            logger.exception("Source '%s' crashed unexpectedly (isolated): %s", source_name, exc)

    if tmdb_client is not None and tmdb_client.enabled:
        try:
            tmdb_entries = fetch_tmdb_watch_provider_rankings(tmdb_client)
            source_counts["tmdb_discover"] = len(tmdb_entries)
            all_entries.extend(tmdb_entries)
            logger.info("Source 'tmdb_discover' returned %d entries.", len(tmdb_entries))
        except Exception as exc:  # noqa: BLE001
            source_counts["tmdb_discover"] = 0
            logger.exception("Source 'tmdb_discover' crashed unexpectedly (isolated): %s", exc)

    return all_entries, source_counts


def save_rankings_atomic(payload: Dict[str, Any], output_path: Path) -> None:
    """Atomically write JSON output to disk."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(".json.tmp")
    tmp_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    tmp_path.replace(output_path)
    logger.info("Successfully wrote %d items to %s", len(payload.get("items", [])), output_path)


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="抓取亞洲跨平台影劇排行榜、透過 TMDB 補全資料並輸出 rankings.json"
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=config.OUTPUT_PATH,
        help="輸出 JSON 檔案路徑（預設讀取 config.OUTPUT_PATH）",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="僅執行抓取與計分並印出摘要，不覆寫輸出檔案",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    output_path: Path = args.output

    if not config.TMDB_API_KEY:
        logger.warning(
            "未設定 TMDB_API_KEY 環境變數：將跳過 TMDB 補全與 TMDB Watch Provider 抓取。"
        )

    session = create_http_session()
    tmdb_client = TMDBClient(api_key=config.TMDB_API_KEY, session=session)
    previous_ranks = load_previous_rankings(output_path)

    raw_entries, source_counts = collect_all_raw_rankings(session, tmdb_client=tmdb_client)
    if not raw_entries:
        logger.error(
            "所有來源皆未抓取到資料（source_counts=%s），為避免覆蓋現有榜單已中止寫入。",
            source_counts,
        )
        return 1

    payload = aggregate_and_score(
        raw_entries=raw_entries,
        tmdb_client=tmdb_client,
        previous_ranks=previous_ranks,
    )

    if args.dry_run:
        logger.info(
            "[DRY-RUN] 完成計分：共 %d 部作品，Top 5：%s",
            len(payload["items"]),
            [it["title_zh"] for it in payload["items"][:5]],
        )
        return 0

    save_rankings_atomic(payload, output_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
