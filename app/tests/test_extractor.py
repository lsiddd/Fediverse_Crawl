from fedicrawler.crawler import extractor


def test_collection_extractor_skips_media_urls_with_query_string():
    links = extractor.from_collection({"items": ["https://media.test/files/photo.jpg?width=640"]})

    assert links == []


def test_url_extractor_uses_href_when_id_is_not_url():
    assert extractor._urls({"id": "not-a-url", "href": "https://example.test/users/alice"}) == [
        "https://example.test/users/alice"
    ]
