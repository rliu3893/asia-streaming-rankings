#!/usr/bin/env python3
"""Asia Cross-Platform Streaming Rankings (亞洲跨平台影劇熱播總榜) pipeline.

Fetches top rankings from FlixPatrol (Netflix / Disney+ across TW, JP, KR, SG, TH, ID)
and Netflix Tudum official weekly charts, reserves modular hooks for Taiwan local OTT
platforms (friDay影音, LINE TV, Hami Video, 愛奇藝), enriches metadata via TMDB API
(zh-TW), computes weighted regional scores & rank trends, and outputs data/rankings.json.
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
from typing import Any, Callable, Dict, List, Optional, Tuple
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
    source: str  # e.g., "flixpatrol", "netflix_tudum", "friday_video"
    year: Optional[int] = None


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
    r"|\s*[:\-–—]\s*Limited Series.*"
    r"|\s*\((?:Season|Part|S)\s*\d+\)"
    r"|\s+第[一二三四五六七八九十\d]+[季部])$",
    re.IGNORECASE,
)


def clean_title_for_search(title: str) -> str:
    """Strip season/part suffixes and collapse whitespace for TMDB matching."""
    cleaned = re.sub(r"\s+", " ", title or "").strip()
    cleaned = SEASON_SUFFIX_PATTERN.sub("", cleaned).strip()
    return cleaned or (title or "").strip()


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


# ---------------------------------------------------------------------------
# Phase 1 Scrapers: FlixPatrol & Netflix Tudum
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
    seen_slots: set[Tuple[str, int]] = set()

    tables = soup.select("table.card-table") or soup.find_all("table")
    for table_idx, table in enumerate(tables):
        # 嘗試從最近的標題或外層區塊判斷該表格為電影還是影集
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

        # FlixPatrol 預設順序多為第一張表 Movies、第二張表 TV Shows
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
    """Fetch public Top 10 charts from FlixPatrol for configured platforms & countries."""
    all_entries: List[RawRankEntry] = []

    for platform_slug, platform_name in config.FLIXPATROL_PLATFORMS.items():
        for country_code, country_slug in config.FLIXPATROL_COUNTRIES.items():
            url = f"{config.FLIXPATROL_BASE_URL}/top10/{platform_slug}/{country_slug}/"
            try:
                resp = session.get(url, timeout=config.HTTP_TIMEOUT_SECONDS)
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
        tudum_url = (
            f"https://www.netflix.com/tudum/top10/{country_slug}/{cat_slug}".rstrip("/")
        )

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


# ---------------------------------------------------------------------------
# Phase 2 Modular Hooks: Taiwan Local OTT Platforms
# ---------------------------------------------------------------------------


def fetch_friday_video(session: requests.Session) -> List[RawRankEntry]:
    """[預留接口] 抓取 friDay影音 台灣熱門排行（回傳 country='TW', platform='friDay影音'）。

    擴充指南：
    1. 呼叫 friDay影音公開排行榜頁面或 JSON API。
    2. 轉為 RawRankEntry(title=..., media_type='tv'|'movie', platform='friDay影音',
       country='TW', rank=1..10, url=..., source='friday_video')。
    """
    _ = session
    logger.debug("friDay影音 scraper is a placeholder (not yet enabled).")
    return []


def fetch_line_tv(session: requests.Session) -> List[RawRankEntry]:
    """[預留接口] 抓取 LINE TV 台灣熱播排行（回傳 country='TW', platform='LINE TV'）。"""
    _ = session
    logger.debug("LINE TV scraper is a placeholder (not yet enabled).")
    return []


def fetch_hami_video(session: requests.Session) -> List[RawRankEntry]:
    """[預留接口] 抓取 Hami Video 台灣熱門排行（回傳 country='TW', platform='Hami Video'）。"""
    _ = session
    logger.debug("Hami Video scraper is a placeholder (not yet enabled).")
    return []


def fetch_iqiyi_tw(session: requests.Session) -> List[RawRankEntry]:
    """[預留接口] 抓取 愛奇藝台灣站 熱播排行（回傳 country='TW', platform='愛奇藝'）。"""
    _ = session
    logger.debug("愛奇藝 scraper is a placeholder (not yet enabled).")
    return []


# 模組化爬蟲註冊表（新增本土平台或國際平台時僅需於此註冊即可）
ScraperFunc = Callable[[requests.Session], List[RawRankEntry]]

SCRAPER_REGISTRY: Dict[str, ScraperFunc] = {
    "flixpatrol": fetch_flixpatrol_rankings,
    "netflix_tudum": fetch_netflix_tudum_rankings,
    # 台灣本土 OTT 平台預留接口
    "friday_video": fetch_friday_video,
    "line_tv": fetch_line_tv,
    "hami_video": fetch_hami_video,
    "iqiyi_tw": fetch_iqiyi_tw,
}

# ---------------------------------------------------------------------------
# TMDB API Enrichment Client
# ---------------------------------------------------------------------------


class TMDBClient:
    """Lightweight TMDB v3 client for zh-TW title normalization and metadata enrichment."""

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
        self._genres_loaded = False

    @property
    def enabled(self) -> bool:
        return bool(self.api_key)

    def _get(self, path: str, params: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
        if not self.enabled:
            return None
        query_params = {"api_key": self.api_key, "language": self.language}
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
        """Fetch zh-TW genre ID -> name mappings once per run."""
        if not self.enabled or self._genres_loaded:
            return
        for media_type in ("tv", "movie"):
            data = self._get(f"genre/{media_type}/list")
            if data and isinstance(data.get("genres"), list):
                for item in data["genres"]:
                    gid = item.get("id")
                    name = item.get("name")
                    if isinstance(gid, int) and isinstance(name, str) and name:
                        self._genre_maps[media_type][gid] = name
        self._genres_loaded = True

    def enrich(self, title: str, media_type: str) -> Optional[Dict[str, Any]]:
        """Search TMDB (zh-TW) and return standardized metadata or None if not found."""
        if not self.enabled:
            return None

        self.load_genres()
        query = clean_title_for_search(title)
        cache_key = (media_type, query.lower())
        if cache_key in self._search_cache:
            return self._search_cache[cache_key]

        resolved_type = media_type if media_type in ("tv", "movie") else "tv"
        data = self._get(
            f"search/{resolved_type}",
            params={"query": query, "include_adult": "false"},
        )
        results = (data or {}).get("results") or []

        # 若指定類型查無結果，嘗試以 multi search 備援
        if not results:
            multi = self._get("search/multi", params={"query": query, "include_adult": "false"})
            multi_results = [
                r for r in ((multi or {}).get("results") or []) if r.get("media_type") in ("tv", "movie")
            ]
            if multi_results:
                results = multi_results
                resolved_type = multi_results[0]["media_type"]

        if not results:
            logger.warning("TMDB 查無資料，保留原始片名: title=%r (type=%s)", title, media_type)
            self._search_cache[cache_key] = None
            return None

        best = self._pick_best_candidate(results, query)
        actual_type = best.get("media_type") if best.get("media_type") in ("tv", "movie") else resolved_type
        tmdb_id = int(best["id"])

        title_zh = (best.get("name") or best.get("title") or query).strip()
        title_orig = (best.get("original_name") or best.get("original_title") or title_zh).strip()

        date_str = (best.get("first_air_date") or best.get("release_date") or "").strip()
        year = int(date_str[:4]) if len(date_str) >= 4 and date_str[:4].isdigit() else None

        genre_ids = best.get("genre_ids") or []
        genre_map = self._genre_maps.get(actual_type, FALLBACK_GENRE_MAP_ZH)
        genres = [genre_map[gid] for gid in genre_ids if gid in genre_map]

        display_type = actual_type
        if actual_type == "tv":
            if 16 in genre_ids:
                display_type = "anime"
            elif 10764 in genre_ids or 10767 in genre_ids:
                display_type = "variety"

        vote_avg = best.get("vote_average")
        tmdb_rating = round(float(vote_avg), 1) if isinstance(vote_avg, (int, float)) else 0.0

        poster_path = best.get("poster_path") or ""
        poster_url = f"{config.TMDB_IMAGE_BASE_URL}{poster_path}" if poster_path else ""

        summary = re.sub(r"\s+", " ", (best.get("overview") or "")).strip()
        if not summary:
            en_detail = self._get(f"{actual_type}/{tmdb_id}", params={"language": "en-US"})
            summary = re.sub(r"\s+", " ", ((en_detail or {}).get("overview") or "")).strip()

        enriched = {
            "id": f"tmdb-{actual_type}-{tmdb_id}",
            "tmdb_id": tmdb_id,
            "type": display_type,
            "title_zh": title_zh,
            "title_orig": title_orig,
            "year": year,
            "genres": genres,
            "tmdb_rating": tmdb_rating,
            "poster_url": poster_url,
            "summary": summary,
        }
        self._search_cache[cache_key] = enriched
        time.sleep(0.15)  # 友善間隔，避免觸發 TMDB 速率限制
        return enriched

    @staticmethod
    def _pick_best_candidate(results: List[Dict[str, Any]], query: str) -> Dict[str, Any]:
        """Select the best matching TMDB result by exact title match then popularity."""
        q_norm = query.lower().strip()

        def score_candidate(item: Dict[str, Any]) -> Tuple[int, float]:
            names = [
                (item.get("name") or "").lower().strip(),
                (item.get("title") or "").lower().strip(),
                (item.get("original_name") or "").lower().strip(),
                (item.get("original_title") or "").lower().strip(),
            ]
            exact = 1 if q_norm in names else 0
            popularity = float(item.get("popularity") or 0.0)
            return (exact, popularity)

        return max(results[:5], key=score_candidate)


# ---------------------------------------------------------------------------
# Scoring, Aggregation & Trend Computation
# ---------------------------------------------------------------------------


def load_previous_rankings(output_path: Path) -> Dict[str, Dict[str, Optional[int]]]:
    """Load previous rankings.json to compute regional rank trends.

    Returns mapping: item_key -> {region_key: previous_rank_or_None}.
    """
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


def build_platform_fallback_url(platform: str, title: str) -> str:
    """Generate a fallback platform link if a scraper does not provide one."""
    base = config.PLATFORM_BASE_URLS.get(platform, "")
    if not base:
        return ""
    if platform == "Netflix":
        return f"{base}/search?q={quote_plus(title)}"
    return base


def aggregate_and_score(
    raw_entries: List[RawRankEntry],
    tmdb_client: TMDBClient,
    previous_ranks: Dict[str, Dict[str, Optional[int]]],
    updated_at: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Enrich raw entries via TMDB, compute weighted regional scores, ranks, and trends."""
    # Step 1: 透過 TMDB 統一片名與歸戶（查無資料時以原始片名建置 fallback ID）
    items_meta: Dict[str, Dict[str, Any]] = {}
    # item_id -> (country, platform) -> list of RawRankEntry (合併同一國家同平台的多來源，如 FlixPatrol + Tudum)
    item_slots: Dict[str, Dict[Tuple[str, str], List[RawRankEntry]]] = defaultdict(
        lambda: defaultdict(list)
    )

    for entry in raw_entries:
        enriched = tmdb_client.enrich(entry.title, entry.media_type)
        if enriched:
            item_id = enriched["id"]
            if item_id not in items_meta:
                items_meta[item_id] = enriched
        else:
            slug = normalize_key(entry.title) or "unknown"
            item_id = f"raw-{entry.media_type}-{slug}"
            if item_id not in items_meta:
                items_meta[item_id] = {
                    "id": item_id,
                    "tmdb_id": None,
                    "type": entry.media_type,
                    "title_zh": clean_title_for_search(entry.title),
                    "title_orig": clean_title_for_search(entry.title),
                    "year": entry.year,
                    "genres": [],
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
            # 同一 (國家, 平台) 若同時有 FlixPatrol 與 Tudum，取平均基礎分避免重複加倍計分
            avg_base = sum(compute_base_score(e.rank) for e in slot_entries) / len(slot_entries)
            weighted = avg_base * get_platform_weight(platform)

            region_key = config.COUNTRY_TO_REGION.get(country)
            if region_key in region_scores:
                region_scores[region_key] += weighted

            # 紀錄各平台資訊（特別保留台灣名次 rank_tw 與連結）
            preferred_entry = min(
                slot_entries,
                key=lambda e: (0 if e.source != "netflix_tudum" else 1, e.rank),
            )
            existing_plat = platform_records.get(platform)
            if existing_plat is None:
                platform_records[platform] = {
                    "name": platform,
                    "rank_tw": preferred_entry.rank if country == "TW" else None,
                    "url": preferred_entry.url
                    or build_platform_fallback_url(platform, meta["title_orig"]),
                }
            else:
                if country == "TW":
                    if existing_plat["rank_tw"] is None or preferred_entry.rank < existing_plat["rank_tw"]:
                        existing_plat["rank_tw"] = preferred_entry.rank
                    if preferred_entry.url:
                        existing_plat["url"] = preferred_entry.url

        region_scores["asia_total"] = (
            region_scores["tw"] + region_scores["jp_kr"] + region_scores["sea"]
        )

        # 平台陣列排序：台灣有進榜者優先（名次高者在前），其後依平台權重由高至低
        sorted_platforms = sorted(
            platform_records.values(),
            key=lambda p: (
                0 if p["rank_tw"] is not None else 1,
                p["rank_tw"] if p["rank_tw"] is not None else 999,
                -get_platform_weight(p["name"]),
                p["name"],
            ),
        )

        item_obj = {
            **meta,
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

    # Step 3: 計算各區域（asia_total, tw, jp_kr, sea）名次與 trend（對比上一版）
    for region in config.REGIONS:
        ranked_subset = [it for it in scored_items if it["ranks"][region]["score"] > 0]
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

    # 最終依亞洲總榜排序並截斷至 MAX_OUTPUT_ITEMS
    scored_items.sort(
        key=lambda it: (
            it["ranks"]["asia_total"]["rank"] or 9999,
            -it["ranks"]["asia_total"]["score"],
        )
    )
    final_items = scored_items[: config.MAX_OUTPUT_ITEMS]

    ts = (updated_at or datetime.now(TZ_TAIPEI)).astimezone(TZ_TAIPEI)
    return {
        "updated_at": ts.replace(microsecond=0).isoformat(),
        "regions": dict(config.REGIONS),
        "items": final_items,
    }


# ---------------------------------------------------------------------------
# Pipeline Entrypoint
# ---------------------------------------------------------------------------


def collect_all_raw_rankings(session: requests.Session) -> Tuple[List[RawRankEntry], Dict[str, int]]:
    """Run all registered scrapers with per-source error isolation."""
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
            "未設定 TMDB_API_KEY 環境變數：將跳過 TMDB 補全並保留原始片名與基本欄位。"
        )

    session = create_http_session()
    tmdb_client = TMDBClient(api_key=config.TMDB_API_KEY, session=session)
    previous_ranks = load_previous_rankings(output_path)

    raw_entries, source_counts = collect_all_raw_rankings(session)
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
            "[DRY-RUN] 完成計分：共 %d 部作品，Top 3：%s",
            len(payload["items"]),
            [it["title_zh"] for it in payload["items"][:3]],
        )
        return 0

    save_rankings_atomic(payload, output_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
