from fedicrawler.worker import tasks


def test_lemmy_discovery_schedules_actor_ids(monkeypatch):
    scheduled = []

    def fake_json_get(url, headers, **kwargs):
        if url.endswith("/api/v3/community/list"):
            return {"communities": [{"community": {"actor_id": "https://lemmy.test/c/test"}}]}
        if url.endswith("/api/v3/site"):
            return {"admins": [{"person": {"actor_id": "https://lemmy.test/u/admin"}}]}
        return None

    monkeypatch.setattr(tasks, "_json_get", fake_json_get)
    monkeypatch.setattr(tasks.fetcher, "already_seen", lambda url: False)
    monkeypatch.setattr(tasks, "_schedule_fetch", lambda url, kind, depth, **kwargs: scheduled.append((url, kind)))

    assert tasks._discover_lemmy("https://lemmy.test", "lemmy.test", {}) is True
    assert ("https://lemmy.test/c/test", "actor") in scheduled
    assert ("https://lemmy.test/u/admin", "actor") in scheduled


def test_peertube_discovery_schedules_accounts_and_channels(monkeypatch):
    scheduled = []

    def fake_json_get(url, headers, **kwargs):
        return {"data": [{"url": f"{url}/actor"}]}

    monkeypatch.setattr(tasks, "_json_get", fake_json_get)
    monkeypatch.setattr(tasks.fetcher, "already_seen", lambda url: False)
    monkeypatch.setattr(tasks, "_schedule_fetch", lambda url, kind, depth, **kwargs: scheduled.append((url, kind)))

    assert tasks._discover_peertube("https://video.test", "video.test", {}) is True
    assert len(scheduled) == 2
    assert all(kind == "actor" for _, kind in scheduled)


def test_generic_discovery_schedules_common_activitypub_candidates(monkeypatch):
    scheduled = []
    monkeypatch.setattr(tasks, "_schedule_fetch", lambda url, kind, depth, **kwargs: scheduled.append((url, kind)))

    assert tasks._discover_generic("https://generic.test", "generic.test") is True
    assert ("https://generic.test/.well-known/nodeinfo", "nodeinfo") in scheduled
    assert ("https://generic.test/actor", "actor") in scheduled
