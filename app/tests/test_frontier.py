from datetime import timedelta

from fedicrawler.worker import tasks


def test_frontier_backoff_is_bounded():
    assert tasks._frontier_backoff(0) == 5
    assert tasks._frontier_backoff(4) == 16
    assert tasks._frontier_backoff(20) == 1024


def test_schedule_url_uses_frontier(monkeypatch):
    calls = []

    class FakeDb:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def commit(self):
            calls.append(("commit",))

    monkeypatch.setattr(tasks, "SessionLocal", lambda: FakeDb())
    monkeypatch.setattr(tasks, "_enqueue", lambda db, **kwargs: calls.append(kwargs))
    monkeypatch.setattr(tasks.fetcher, "already_seen", lambda url: False)

    tasks.schedule_url("https://frontier.test/actor", "actor", depth=1, priority=20, delay_seconds=5)

    assert calls[0]["url"] == "https://frontier.test/actor"
    assert calls[0]["kind"] == "actor"
    assert calls[0]["priority"] == 20
    assert calls[0]["next_fetch_at"] > tasks._now() - timedelta(seconds=1)
    assert calls[-1] == ("commit",)
