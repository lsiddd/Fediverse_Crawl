from fedicrawler.worker import tasks


class FakeInsert:
    def __init__(self, captured):
        self.captured = captured

    def values(self, **kwargs):
        self.captured["values"] = kwargs
        return self

    def on_conflict_do_update(self, *, index_elements, set_):
        self.captured["index_elements"] = index_elements
        self.captured["set"] = set_
        return self


class FakeDb:
    def __init__(self):
        self.executed = []
        self.committed = False

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, stmt):
        self.executed.append(stmt)

    def commit(self):
        self.committed = True


def test_nodeinfo_upsert_updates_all_instance_metadata(monkeypatch):
    captured = {}
    fake_db = FakeDb()
    data = {
        "software": {"name": "mastodon", "version": "4.3.0"},
        "openRegistrations": True,
        "usage": {"users": {"total": 123}, "localPosts": 456},
    }
    discovered = []

    monkeypatch.setattr(tasks, "pg_insert", lambda model: FakeInsert(captured))
    monkeypatch.setattr(tasks, "SessionLocal", lambda: fake_db)
    monkeypatch.setattr(
        tasks.discover_instance,
        "apply_async",
        lambda args, queue: discovered.append((args, queue)),
    )

    tasks._maybe_handle_nodeinfo(data, "https://example.test/nodeinfo/2.1")

    assert captured["values"]["software_name"] == "mastodon"
    assert captured["values"]["software_version"] == "4.3.0"
    assert captured["values"]["open_registrations"] is True
    assert captured["values"]["total_users"] == 123
    assert captured["values"]["local_posts"] == 456
    assert captured["values"]["raw_json"] == data
    assert captured["set"]["software_name"] == "mastodon"
    assert captured["set"]["software_version"] == "4.3.0"
    assert captured["set"]["open_registrations"] is True
    assert captured["set"]["total_users"] == 123
    assert captured["set"]["local_posts"] == 456
    assert captured["set"]["raw_json"] == data
    assert fake_db.committed is True
    assert discovered == [(["example.test", "mastodon"], "crawl.default")]
