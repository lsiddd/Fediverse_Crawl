from types import SimpleNamespace

from fedicrawler.worker import tasks


PUBLIC = "https://www.w3.org/ns/activitystreams#Public"


class FakeDb:
    def __init__(self, raw):
        self.raw = raw

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def get(self, model, raw_object_id):
        return self.raw


def test_parse_raw_discards_unlisted_when_disabled(monkeypatch):
    calls = []
    raw = SimpleNamespace(
        raw_json={
            "id": "https://example.test/posts/1",
            "type": "Note",
            "to": ["https://example.test/users/alice/followers"],
            "cc": [PUBLIC],
        },
        canonical_url="https://example.test/posts/1",
    )

    monkeypatch.setattr(tasks.settings, "crawler_allow_unlisted", False)
    monkeypatch.setattr(tasks, "SessionLocal", lambda: FakeDb(raw))
    monkeypatch.setattr(tasks, "_handle_post", lambda *args: calls.append(("post", args)))
    monkeypatch.setattr(tasks, "_discard_raw", lambda raw_object_id: calls.append(("discard", raw_object_id)))

    tasks.parse_raw.run(1, depth=0)

    assert calls == [("discard", 1)]


def test_parse_raw_preserves_unlisted_when_enabled(monkeypatch):
    calls = []
    raw = SimpleNamespace(
        raw_json={
            "id": "https://example.test/posts/1",
            "type": "Note",
            "to": ["https://example.test/users/alice/followers"],
            "cc": [PUBLIC],
        },
        canonical_url="https://example.test/posts/1",
    )

    monkeypatch.setattr(tasks.settings, "crawler_allow_unlisted", True)
    monkeypatch.setattr(tasks, "SessionLocal", lambda: FakeDb(raw))
    monkeypatch.setattr(tasks, "_handle_post", lambda *args: calls.append(("post", args)))
    monkeypatch.setattr(tasks, "_discard_raw", lambda raw_object_id: calls.append(("discard", raw_object_id)))

    tasks.parse_raw.run(1, depth=0)

    assert calls[0][0] == "post"
    assert calls[0][1][2] == "unlisted"


def test_unlisted_activity_with_object_url_is_discarded_when_disabled(monkeypatch):
    calls = []

    monkeypatch.setattr(tasks.settings, "crawler_allow_unlisted", False)
    monkeypatch.setattr(tasks, "_discard_raw", lambda raw_object_id: calls.append(("discard", raw_object_id)))
    monkeypatch.setattr(tasks, "_schedule_fetch", lambda *args, **kwargs: calls.append(("schedule", args, kwargs)))

    tasks._handle_activity(
        {
            "id": "https://example.test/activities/1",
            "type": "Create",
            "object": "https://example.test/posts/1",
            "to": ["https://example.test/users/alice/followers"],
            "cc": [PUBLIC],
        },
        raw_object_id=1,
        depth=0,
    )

    assert calls == [("discard", 1)]
