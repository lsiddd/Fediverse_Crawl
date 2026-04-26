import hashlib
import logging
import random
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urlparse

import httpx
import redis

from fedicrawler.config import settings

logger = logging.getLogger(__name__)

ACCEPT = (
    'application/activity+json, '
    'application/ld+json; profile="https://www.w3.org/ns/activitystreams", '
    'application/json;q=0.9'
)

_redis: redis.Redis | None = None


class RateLimited(Exception):
    def __init__(self, retry_after_seconds: int) -> None:
        super().__init__(f"rate limited, retry after {retry_after_seconds}s")
        self.retry_after_seconds = retry_after_seconds


def _get_redis() -> redis.Redis:
    global _redis
    if _redis is None:
        _redis = redis.from_url(settings.redis_url, decode_responses=True)
    return _redis


def _rate_limit_key(host: str) -> str:
    return f"ratelimit:{host}"


def _is_rate_limited(host: str) -> bool:
    r = _get_redis()
    return r.exists(_rate_limit_key(host)) == 1


def _rate_limit_ttl_seconds(host: str) -> int:
    ttl_ms = _get_redis().pttl(_rate_limit_key(host))
    if ttl_ms <= 0:
        return retry_delay_seconds()
    return max(1, (ttl_ms // 1000) + 1)


def _mark_requested(host: str) -> None:
    interval_ms = int(60_000 / settings.crawler_max_per_host_per_minute)
    r = _get_redis()
    r.set(_rate_limit_key(host), "1", px=interval_ms)


def retry_delay_seconds() -> int:
    interval_ms = int(60_000 / settings.crawler_max_per_host_per_minute)
    return max(1, (interval_ms // 1000) + 1)


def _parse_retry_after_seconds(value: str | None, now: datetime | None = None) -> int:
    if not value:
        return 60

    value = value.strip()
    try:
        return max(1, int(value))
    except ValueError:
        pass

    try:
        retry_at = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return 60

    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=timezone.utc)
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    return max(1, int((retry_at - current).total_seconds()))


def _dedup_key(url: str) -> str:
    return f"seen:{hashlib.sha1(url.encode()).hexdigest()}"


def mark_seen(url: str) -> None:
    _get_redis().set(_dedup_key(url), "1", ex=86400 * 7)


def already_seen(url: str) -> bool:
    return _get_redis().exists(_dedup_key(url)) == 1


def fetch_json(
    url: str,
    etag: str | None = None,
    last_modified: str | None = None,
) -> dict[str, Any] | None:
    host = urlparse(url).netloc.lower()

    if _is_rate_limited(host):
        logger.debug("rate limited: %s", host)
        raise RateLimited(_rate_limit_ttl_seconds(host) + random.randint(0, 3))

    headers: dict[str, str] = {
        "Accept": ACCEPT,
        "User-Agent": settings.crawler_user_agent,
    }
    if etag:
        headers["If-None-Match"] = etag
    if last_modified:
        headers["If-Modified-Since"] = last_modified

    try:
        with httpx.Client(
            timeout=settings.crawler_fetch_timeout_seconds,
            follow_redirects=True,
        ) as client:
            response = client.get(url, headers=headers)

        _mark_requested(host)

        if response.status_code == 304:
            return {
                "_not_modified": True,
                "_fetched_etag": response.headers.get("etag") or etag,
                "_fetched_last_modified": response.headers.get("last-modified") or last_modified,
                "_fetched_status": response.status_code,
                "_fetched_ct": response.headers.get("content-type", ""),
            }
        if response.status_code in {401, 403, 404, 410}:
            return {
                "_discard": True,
                "_fetched_status": response.status_code,
                "_fetched_etag": response.headers.get("etag"),
                "_fetched_last_modified": response.headers.get("last-modified"),
                "_fetched_ct": response.headers.get("content-type", ""),
            }
        if response.status_code == 429:
            logger.warning("429 from %s", host)
            retry_after = response.headers.get("retry-after")
            delay = _parse_retry_after_seconds(retry_after)
            raise RateLimited(delay)

        response.raise_for_status()

        ct = response.headers.get("content-type", "")
        if "json" not in ct and "activity" not in ct:
            return {
                "_discard": True,
                "_fetched_status": response.status_code,
                "_fetched_etag": response.headers.get("etag"),
                "_fetched_last_modified": response.headers.get("last-modified"),
                "_fetched_ct": ct,
            }

        data = response.json()
        if not isinstance(data, dict):
            return None

        data["_fetched_etag"] = response.headers.get("etag")
        data["_fetched_last_modified"] = response.headers.get("last-modified")
        data["_fetched_status"] = response.status_code
        data["_fetched_ct"] = ct
        return data

    except RateLimited:
        raise
    except Exception as exc:
        logger.debug("fetch error %s: %s", url, exc)
        return None
