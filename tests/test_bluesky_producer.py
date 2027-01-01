"""The Bluesky producer keeps hashtags and drops everything personal. No network needed."""
from streaming.bluesky_producer import hashtags


def post(names=(), langs=("en",), operation="create", **extra):
    facets = [{"features": [{"$type": "app.bsky.richtext.facet#tag", "tag": t}]} for t in names]
    record = {"text": "a private thought", "langs": list(langs), "facets": facets, **extra}
    return {"did": "did:plc:someone", "time_us": 1798798545123456,
            "commit": {"operation": operation, "rkey": "abc", "record": record}}


def test_only_four_harmless_fields_are_kept():
    assert hashtags(post(["MusicChallenge"])) == [
        {"source": "bluesky", "hashtag": "musicchallenge", "language": "en", "time": "2027-01-01T10:15:00Z"}]


def test_a_repeated_tag_counts_once_per_post():
    assert [r["hashtag"] for r in hashtags(post(["Art", "art"], tags=["#ART", "music"]))] == ["art", "music"]


def test_other_languages_deletions_and_sensitive_posts_are_skipped():
    assert hashtags(post(["art"], langs=["ko"])) == []
    assert hashtags(post(["art"], operation="delete")) == []
    assert hashtags(post(["art"], labels={"values": [{"val": "porn"}]})) == []
    assert hashtags({"kind": "identity", "time_us": 1}) == []


def test_one_adult_tag_removes_the_whole_post():
    assert hashtags(post(["photography", "nsfwart"])) == []
    assert hashtags(post(["photography", "sex"])) == []


def test_innocent_words_stay_and_unreadable_tags_go():
    assert [r["hashtag"] for r in hashtags(post(["essex", "2027", "섹트"]))] == ["essex"]
