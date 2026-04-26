from datetime import datetime, timezone

from fedicrawler.crawler import fetcher


def test_retry_after_numeric_seconds():
    assert fetcher._parse_retry_after_seconds("42") == 42


def test_retry_after_http_date():
    now = datetime(2026, 4, 26, 12, 0, 0, tzinfo=timezone.utc)

    assert fetcher._parse_retry_after_seconds("Sun, 26 Apr 2026 12:01:30 GMT", now=now) == 90
