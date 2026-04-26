from collections.abc import Iterable
from pathlib import Path
from urllib.parse import urlparse

from fedicrawler.worker.tasks import discover_instance, schedule_url


def normalize_seed_host(value: str) -> str | None:
    raw = value.strip()
    if not raw or raw.startswith("#"):
        return None
    parsed = urlparse(raw if "://" in raw else f"//{raw}")
    host = parsed.netloc.lower().strip()
    return host or None


def hosts_from_lines(lines: Iterable[str]) -> list[str]:
    hosts: list[str] = []
    for line in lines:
        host = normalize_seed_host(line)
        if host:
            hosts.append(host)
    return hosts


def hosts_from_file(path: str | Path) -> list[str]:
    with Path(path).open(encoding="utf-8") as file:
        return hosts_from_lines(file)


def queue_seed_hosts(hosts: Iterable[str]) -> list[str]:
    queued: list[str] = []
    for raw_host in hosts:
        host = normalize_seed_host(raw_host)
        if not host:
            continue

        nodeinfo_url = f"https://{host}/.well-known/nodeinfo"
        schedule_url(nodeinfo_url, "nodeinfo", depth=0, priority=100)
        discover_instance.apply_async(args=[host], queue="crawl.default")
        queued.append(host)
    return queued
