from __future__ import annotations

import math
from datetime import UTC, datetime

from faramir.domain.enums import ConnectorType
from faramir.domain.models import RawMention, SourceConfig
from faramir.domain.schemas import ExtractionPreset
from faramir.pipeline.normalizer import (
    MentionNormalizer,
    canonicalize_url,
    compute_content_hash,
    compute_simhash,
    hamming_distance,
    normalize_text,
)
from faramir.ports.processing import Normalizer


def _make_source() -> SourceConfig:
    return SourceConfig(
        source_id="discourse-main",
        connector_type=ConnectorType.DISCOURSE,
        base_url="https://meta.discourse.org",
    )


def _make_raw(**overrides: object) -> RawMention:
    now = datetime(2026, 3, 1, 12, 0, tzinfo=UTC)
    payload: dict[str, object] = {
        "source_id": "discourse-main",
        "selector_version": "1.0.0",
        "fetched_at": now,
        "external_id": "post-101",
        "canonical_url": "https://meta.discourse.org/t/topic/101/",
        "thread_id": "  thread-1  ",
        "author_handle": "  @alice  ",
        "published_at": now,
        "title": "  Hello   Faramir \n World ",
        "body": "  First   line\t\tsecond line  ",
        "rating": 85.5,
        "raw_meta": {"likes": 3},
    }
    payload.update(overrides)
    return RawMention.model_validate(payload)


def test_canonicalize_url_normalizes_valid_urls() -> None:
    assert (
        canonicalize_url(
            "  HTTP://Example.COM:80/t/post/1/?z=2&UTM_SOURCE=x&fbclid=1&a=1&si=abc#frag  "
        )
        == "http://example.com/t/post/1?a=1&z=2"
    )
    assert (
        canonicalize_url("HTTPS://Example.com:443/path/?gclid=9&utm_medium=cpc&empty=")
        == "https://example.com/path?empty="
    )
    assert canonicalize_url("https://example.com:8443/api/") == "https://example.com:8443/api"
    assert canonicalize_url("https://example.com/") == "https://example.com/"
    assert canonicalize_url("http://[2001:DB8::1]:80/a/") == "http://[2001:db8::1]/a"
    assert canonicalize_url("https://[::1]:8443/") == "https://[::1]:8443/"


def test_canonicalize_url_strips_all_tracking_params_case_insensitively() -> None:
    url = (
        "https://example.com/p?"
        "UTM_CAMPAIGN=a&utm_term=b&FBCLID=1&GCLID=2&MC_CID=3&MC_EID=4&"
        "REF=5&REF_SRC=6&IGSHID=7&YCLID=8&MKT_TOK=9&SI=10&keep=ok"
    )
    assert canonicalize_url(url) == "https://example.com/p?keep=ok"


def test_r33_canonicalize_url_strips_amazon_ephemeral_tracking_params() -> None:
    url_a = (
        "https://www.amazon.com/dp/B0CF3VGQFL"
        "?dib=eyJ2IjoiMSJ9.abc&dib_tag=se&qid=1735000001&crid=CRID111&sprefix=mech%2Caps%2C120"
        "&pf_rd_p=aaa&pd_rd_w=bbb&ref_=sr_1_1"
    )
    url_b = (
        "https://www.amazon.com/dp/B0CF3VGQFL"
        "?dib=eyJ2IjoiMSJ9.xyz&dib_tag=se&qid=1735999999&crid=CRID999&sprefix=keyb%2Caps%2C250"
        "&pf_rd_r=zzz&pd_rd_wg=yyy&pd_rd_r=xxx"
    )
    expected = "https://www.amazon.com/dp/B0CF3VGQFL"
    assert canonicalize_url(url_a) == expected
    assert canonicalize_url(url_b) == expected
    assert canonicalize_url(url_a) == canonicalize_url(url_b)

    search_url = (
        "https://www.amazon.com/s?k=mechanical+keyboard&qid=12345&crid=ABCD&sprefix=mech"
    )
    assert canonicalize_url(search_url) == "https://www.amazon.com/s?k=mechanical+keyboard"

    rank_a = (
        "https://www.amazon.com/Keyboard-Name/dp/B0CF3VGQFL/ref=sr_1_3"
        "?keywords=mechanical+keyboard&sr=8-3"
    )
    rank_b = (
        "https://www.amazon.com/Keyboard-Name/dp/B0CF3VGQFL/ref=sr_1_4"
        "?keywords=mechanical+keyboard&sr=8-4"
    )
    assert canonicalize_url(rank_a) == (
        "https://www.amazon.com/Keyboard-Name/dp/B0CF3VGQFL?keywords=mechanical+keyboard"
    )
    assert canonicalize_url(rank_a) == canonicalize_url(rank_b)
    # Non-positional `sr` query parameters are preserved
    assert (
        canonicalize_url("https://example.com/search?sr=python&q=test")
        == "https://example.com/search?q=test&sr=python"
    )


def test_canonicalize_url_rejects_invalid_and_control_char_urls() -> None:
    bad_urls = (
        "",
        "   ",
        "/relative/path",
        "ftp://example.com/file",
        "javascript:alert(1)",
        "https:///no-host",
        "https://example.com/bad path",
        "https://example.com/bad\npath",
        "https://example.com/bad\tpath",
        "https://example.com/bad\x00path",
        "http://[::1",
        "http://example.com:badport/a",
    )
    for bad in bad_urls:
        assert canonicalize_url(bad) is None


def test_text_content_hash_simhash_and_hamming_distance() -> None:
    assert normalize_text("  one \n two\t\tthree  ") == "one two three"

    h1 = compute_content_hash(" Title ", " Body ")
    h2 = compute_content_hash("Title", "Body")
    assert h1 == h2
    assert len(h1) == 64
    assert h1 == h1.lower()
    assert compute_content_hash(None, "Body") == compute_content_hash("", "Body")

    assert compute_simhash("") == 0
    assert compute_simhash("... --- !!!") == 0

    s1 = compute_simhash("Faramir ingests public signals cleanly")
    s2 = compute_simhash("Faramir ingests public signals cleanly!")
    s3 = compute_simhash("Completely unrelated database migration topic")
    assert 0 <= s1 <= (1 << 64) - 1
    assert s1 == s2
    assert hamming_distance(s1, s2) == 0
    assert hamming_distance(s1, s3) > 0


def test_mention_normalizer_happy_path_and_protocol() -> None:
    normalizer = MentionNormalizer()
    assert isinstance(normalizer, Normalizer)

    source = _make_source()
    raw = _make_raw(source_id="discourse-main")
    result = normalizer.normalize([raw], source)

    assert result.dropped_count == 0
    assert result.dropped_reasons == {}
    assert len(result.mentions) == 1

    mention = result.mentions[0]
    assert mention.source_id == source.source_id
    assert mention.external_id == "post-101"
    assert mention.canonical_url == "https://meta.discourse.org/t/topic/101"
    assert mention.thread_id == "thread-1"
    assert mention.author_handle == "@alice"
    assert mention.title == "Hello Faramir World"
    assert mention.body == "First line second line"
    assert mention.rating == 85.5
    assert mention.content_hash == compute_content_hash(mention.title, mention.body)
    assert mention.simhash == compute_simhash(f"{mention.title} {mention.body}")


def test_mention_normalizer_drops_invalid_rows_without_raising() -> None:
    normalizer = MentionNormalizer()
    source = _make_source()

    rows = [
        _make_raw(external_id=None),
        _make_raw(external_id="   "),
        _make_raw(canonical_url=None),
        _make_raw(canonical_url="   "),
        _make_raw(canonical_url="/relative/only"),
        _make_raw(body=None),
        _make_raw(body="  \t\n "),
        _make_raw(rating=-0.1),
        _make_raw(rating=100.1),
        _make_raw(rating=math.nan),
        _make_raw(rating=math.inf),
        _make_raw(
            external_id="valid-1",
            title="   ",
            author_handle="  ",
            thread_id="",
            rating=None,
        ),
    ]
    # Pydantic coerces bool->float in RawMention.model_validate, so test bool via model_construct.
    bool_rating_raw = _make_raw(external_id="bool-rate").model_copy(update={"rating": True})
    rows.append(bool_rating_raw)

    result = normalizer.normalize(rows, source)

    assert len(result.mentions) == 1
    assert result.mentions[0].external_id == "valid-1"
    assert result.mentions[0].title is None
    assert result.mentions[0].author_handle is None
    assert result.mentions[0].thread_id is None
    assert result.dropped_count == 12
    assert result.dropped_reasons == {
        "missing_external_id": 2,
        "missing_canonical_url": 2,
        "invalid_canonical_url": 1,
        "missing_body": 2,
        "invalid_rating": 5,
    }


def test_mention_normalizer_strips_nul_bytes_before_hashing_and_drops_invalid() -> None:
    normalizer = MentionNormalizer()
    source = _make_source()

    clean = _make_raw(
        external_id="post-77",
        title="helloworld",
        body="helloworld",
        author_handle="@alice",
        thread_id="thread-77",
        raw_meta={"url": "https://example.com/ab", "nested": {"foo": "good", "items": ["xy"]}},
    )
    tainted = _make_raw(
        external_id="post\x00-77",
        title="hello\x00world",
        body="hello\x00world",
        author_handle="@al\x00ice",
        thread_id="thread\x00-77",
        raw_meta={
            "url": "https://example.com/a\x00b",
            "nested": {
                "foo\x00": "evil",
                "foo": "good",
                "items": ["x\x00y"],
            },
        },
    )

    clean_res = normalizer.normalize([clean], source)
    tainted_res = normalizer.normalize([tainted], source)

    assert len(clean_res.mentions) == 1
    assert len(tainted_res.mentions) == 1
    m_clean = clean_res.mentions[0]
    m_tainted = tainted_res.mentions[0]

    assert m_tainted.external_id == "post-77"
    assert m_tainted.title == "helloworld"
    assert m_tainted.body == "helloworld"
    assert m_tainted.author_handle == "@alice"
    assert m_tainted.thread_id == "thread-77"
    assert m_tainted.raw_meta == m_clean.raw_meta
    assert m_tainted.content_hash == m_clean.content_hash
    assert m_tainted.simhash == m_clean.simhash
    assert normalize_text("hello\x00world") == "helloworld"

    assert canonicalize_url("https://example.com/a\x00b") is None

    drop_res = normalizer.normalize(
        [
            _make_raw(external_id="\x00 \x00"),
            _make_raw(body="\x00\x00"),
            _make_raw(canonical_url="https://example.com/nul\x00path"),
        ],
        source,
    )
    assert drop_res.mentions == ()
    assert drop_res.dropped_count == 3
    assert drop_res.dropped_reasons == {
        "missing_external_id": 1,
        "missing_body": 1,
        "invalid_canonical_url": 1,
    }


def test_mention_normalizer_non_mention_presets_synthesis_pruning_and_content_hash() -> None:
    import hashlib

    normalizer = MentionNormalizer()
    product_source = SourceConfig(
        source_id="books-shop",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://books.toscrape.com",
        preset=ExtractionPreset.PRODUCT,
    )
    article_source = SourceConfig(
        source_id="vercel-changelog",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://vercel.com/changelog",
        preset=ExtractionPreset.ARTICLE,
    )

    # 1. Product preset without external_id/body synthesizes both, prunes None, strips NUL
    raw_product = _make_raw(
        source_id="books-shop",
        external_id=None,
        canonical_url="https://books.toscrape.com/catalogue/book-1/?utm_source=test",
        title="A Light in the Attic",
        body=None,
        schema_preset="product",
        extra_fields={
            "price": 51.77,
            "availability": "In\x00 stock",
            "sku": None,
            "image_url": None,
        },
    )
    res_prod = normalizer.normalize([raw_product], product_source)
    assert res_prod.dropped_count == 0
    assert len(res_prod.mentions) == 1
    prod = res_prod.mentions[0]
    expected_url = "https://books.toscrape.com/catalogue/book-1"
    assert prod.canonical_url == expected_url
    assert prod.external_id == hashlib.sha256(expected_url.encode("utf-8")).hexdigest()[:16]
    assert prod.body == "A Light in the Attic"
    assert prod.schema_preset == "product"
    assert prod.extra_fields == {"price": 51.77, "availability": "In stock"}
    assert "sku" not in prod.extra_fields
    assert "image_url" not in prod.extra_fields

    # 2. Content hash changes when extra_fields changes, and matches v0.1.0 when extra_fields == {}
    raw_price_drop = raw_product.model_copy(
        update={"extra_fields": {"price": 39.99, "availability": "In stock"}}
    )
    prod_drop = normalizer.normalize([raw_price_drop], product_source).mentions[0]
    assert prod_drop.content_hash != prod.content_hash

    v010_hash = hashlib.sha256(b"Hello\nWorld").hexdigest()
    assert compute_content_hash("Hello", "World") == v010_hash
    assert compute_content_hash("Hello", "World", {}) == v010_hash

    # 3. Article preset prefers summary for body synthesis, and falls back to extra_fields/url
    raw_article = _make_raw(
        source_id="vercel-changelog",
        external_id=None,
        canonical_url="https://vercel.com/changelog/new-feature",
        title="New Feature",
        body=None,
        schema_preset="article",
        extra_fields={"summary": "Fast edge deploys.", "category": None},
    )
    art = normalizer.normalize([raw_article], article_source).mentions[0]
    assert art.body == "Fast edge deploys."
    assert art.extra_fields == {"summary": "Fast edge deploys."}

    raw_no_title = _make_raw(
        source_id="books-shop",
        external_id=None,
        canonical_url="https://books.toscrape.com/catalogue/book-2",
        title=None,
        body=None,
        schema_preset="product",
        extra_fields={"price": 12.5, "sku": "B2"},
    )
    fallback_m = normalizer.normalize([raw_no_title], product_source).mentions[0]
    assert fallback_m.body == "price: 12.5 | sku: B2"

