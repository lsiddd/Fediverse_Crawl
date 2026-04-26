from fedicrawler.api import main


class FakeIndices:
    def __init__(self):
        self.created = []

    def exists(self, index):
        return False

    def create(self, index, body):
        self.created.append((index, body))


class FakeOpenSearch:
    def __init__(self):
        self.indices = FakeIndices()


def test_ensure_indices_creates_aggregate_and_visibility_indices(monkeypatch):
    fake = FakeOpenSearch()
    monkeypatch.setattr(main, "_os_client", lambda: fake)

    main._ensure_indices()

    assert [index for index, _ in fake.indices.created] == ["posts", "posts_public", "posts_unlisted"]
