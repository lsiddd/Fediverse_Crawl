from fedicrawler.api import main


def test_normalize_seed_host_accepts_host_and_urls():
    assert main._normalize_seed_host("example.test") == "example.test"
    assert main._normalize_seed_host("https://example.test") == "example.test"
    assert main._normalize_seed_host("https://example.test/users/alice") == "example.test"


def test_seed_endpoint_queues_normalized_hosts(monkeypatch):
    scheduled = []
    discovered = []

    monkeypatch.setattr(
        main,
        "schedule_url",
        lambda url, kind, depth=0, priority=0: scheduled.append((url, kind, depth, priority)),
    )
    monkeypatch.setattr(
        main.discover_instance,
        "apply_async",
        lambda args, queue: discovered.append((args, queue)),
    )

    result = main.seed(
        main.SeedRequest(
            hosts=["example.test", "https://example.test", "https://example.test/users/alice"]
        )
    )

    assert result == {"queued": ["example.test", "example.test", "example.test"]}
    assert scheduled == [
        ("https://example.test/.well-known/nodeinfo", "nodeinfo", 0, 100),
        ("https://example.test/.well-known/nodeinfo", "nodeinfo", 0, 100),
        ("https://example.test/.well-known/nodeinfo", "nodeinfo", 0, 100),
    ]
    assert discovered == [
        (["example.test"], "crawl.default"),
        (["example.test"], "crawl.default"),
        (["example.test"], "crawl.default"),
    ]
