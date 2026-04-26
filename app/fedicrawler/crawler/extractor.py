from typing import Any
from urllib.parse import urlparse


def _urls(value: Any) -> list[str]:
    if isinstance(value, str):
        if value.startswith(("http://", "https://")):
            return [value]
    elif isinstance(value, list):
        out: list[str] = []
        for item in value:
            out.extend(_urls(item))
        return out
    elif isinstance(value, dict):
        for key in ("id", "href", "url"):
            v = value.get(key)
            if isinstance(v, str) and v.startswith(("http://", "https://")):
                return [v]
    return []


def _as_list(v: Any) -> list[Any]:
    if v is None:
        return []
    return v if isinstance(v, list) else [v]


def _is_ap_url(url: str) -> bool:
    """Heuristic: skip media files, only follow AP-likely URLs."""
    low = urlparse(url).path.lower()
    skip_exts = (".jpg", ".jpeg", ".png", ".gif", ".webp", ".mp4", ".webm", ".mp3", ".ogg", ".pdf")
    return not any(low.endswith(ext) for ext in skip_exts)


# (url, kind, priority)
Links = list[tuple[str, str, int]]


def from_actor(data: dict[str, Any]) -> Links:
    links: Links = []
    for key, kind, prio in [
        ("outbox", "collection", 30),
        ("following", "collection", 5),
        ("followers", "collection", 3),
    ]:
        url = data.get(key)
        if isinstance(url, str) and url.startswith("http"):
            links.append((url, kind, prio))
    return links


def from_object(data: dict[str, Any]) -> Links:
    links: Links = []

    for key in ("actor", "attributedTo"):
        for url in _urls(data.get(key)):
            if _is_ap_url(url):
                links.append((url, "actor", 20))

    for key in ("object", "inReplyTo"):
        for url in _urls(data.get(key)):
            if _is_ap_url(url):
                links.append((url, "object", 10))

    for tag in _as_list(data.get("tag")):
        if isinstance(tag, dict) and tag.get("type") == "Mention":
            for url in _urls(tag):
                if _is_ap_url(url):
                    links.append((url, "actor", 15))

    replies = data.get("replies")
    if isinstance(replies, dict):
        for url in _urls(replies.get("id") or replies.get("first")):
            links.append((url, "collection", 3))

    return links


def from_collection(data: dict[str, Any]) -> Links:
    links: Links = []

    for key in ("first", "next", "last", "current"):
        v = data.get(key)
        for url in _urls(v):
            links.append((url, "collection", 10))

    for key in ("items", "orderedItems"):
        for item in _as_list(data.get(key)):
            if isinstance(item, str) and _is_ap_url(item):
                links.append((item, "object", 20))
            elif isinstance(item, dict):
                item_id = item.get("id")
                if isinstance(item_id, str) and _is_ap_url(item_id):
                    links.append((item_id, "object", 20))

    return links


def host_from_url(url: str) -> str | None:
    try:
        return urlparse(url).netloc.lower() or None
    except Exception:
        return None
