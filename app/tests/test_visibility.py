from fedicrawler.crawler.visibility import classify


PUBLIC = "https://www.w3.org/ns/activitystreams#Public"


def test_classifies_public_string_recipient():
    assert classify({"to": [PUBLIC]}) == "public"


def test_classifies_public_dict_recipient():
    assert classify({"to": [{"id": PUBLIC}]}) == "public"


def test_classifies_unlisted_from_cc():
    assert classify({"to": ["https://example.test/followers"], "cc": [PUBLIC]}) == "unlisted"


def test_classifies_non_public_followers_only():
    assert classify({"to": ["https://example.test/users/alice/followers"]}) == "non_public"
