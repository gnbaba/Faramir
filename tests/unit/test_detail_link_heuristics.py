from __future__ import annotations

from datetime import UTC, datetime

from faramir.connectors.static_html.detail_link_heuristics import find_candidate_detail_urls
from faramir.domain.models import RawDocument

_NOW = datetime(2026, 12, 20, 4, 0, tzinfo=UTC)


def _doc(url: str, body: str, *, not_modified: bool = False) -> RawDocument:
    return RawDocument(
        url=url,
        status_code=304 if not_modified else 200,
        content_type="text/html; charset=utf-8",
        body=body,
        fetched_at=_NOW,
        not_modified=not_modified,
    )


def test_heuristics_extracts_main_repeating_detail_links_and_excludes_chrome_and_hygiene() -> None:
    listing_url = "https://shop.example.com/books"
    html = """<!doctype html>
<html>
  <body>
    <header>
      <a href="/books/promo-1">Header Promo One</a>
      <a href="/books/promo-2">Header Promo Two</a>
      <a href="/books/promo-3">Header Promo Three</a>
    </header>
    <nav>
      <a href="/books/nav-1">Nav Link One</a>
      <a href="/books/nav-2">Nav Link Two</a>
      <a href="/books/nav-3">Nav Link Three</a>
    </nav>
    <aside>
      <a href="/books/aside-1">Aside Link One</a>
      <a href="/books/aside-2">Aside Link Two</a>
      <a href="/books/aside-3">Aside Link Three</a>
    </aside>
    <div role="navigation">
      <a href="/books/role-nav-1">Role Nav One</a>
      <a href="/books/role-nav-2">Role Nav Two</a>
      <a href="/books/role-nav-3">Role Nav Three</a>
    </div>
    <main>
      <a href="/books">Self Link</a>
      <a href="/books?page=2">Page Two Link</a>
      <a href="/books?sort=price">Sort Price Link</a>
      <a href="/login">Sign In Account</a>
      <a href="/tag/fiction">Fiction Tag Page</a>
      <a href="/about.html">About Our Bookstore</a>
      <a href="https://other.example.com/books/ext-1">Cross Origin One</a>
      <a href="https://user:pass@shop.example.com/books/secret-1">Userinfo Link</a>
      <a href="/books/catalog.pdf">Download Catalog PDF</a>
      <a href="/books/banner.png">View Banner Image</a>
      <a href="mailto:sales@example.com">Email Sales Support</a>
      <a href="javascript:void(0)">Open Quick View</a>
      <a href="#top">Jump To Top</a>
      <a href="/books/next-page" rel="next">Next Page Link</a>
      <a href="/books/item-one">The Pragmatic Programmer</a>
      <a href="/books/item-two">Designing Data-Intensive Applications</a>
      <a href="/books/item-three">Clean Architecture Guide</a>
      <div class="pagination-wrapper">
        <a href="/books/page-1">Page 1</a>
        <a href="/books/page-2">Page 2</a>
        <a href="/books/page-3">Page 3</a>
      </div>
    </main>
    <footer>
      <a href="/books/footer-1">Footer One</a>
      <a href="/books/footer-2">Footer Two</a>
      <a href="/books/footer-3">Footer Three</a>
    </footer>
  </body>
</html>
"""
    candidates = find_candidate_detail_urls(_doc(listing_url, html), max_candidates=2)
    assert candidates == (
        "https://shop.example.com/books/item-one",
        "https://shop.example.com/books/item-two",
    )


def test_heuristics_supports_image_cards_and_directory_index_normalization() -> None:
    listing_url = "https://books.toscrape.com/index.html"
    html = """<!doctype html>
<html>
  <body>
    <main>
      <article class="product_pod">
        <a href="catalogue/book-1/index.html"><img src="img1.jpg" alt="A Light in the Attic"></a>
      </article>
      <article class="product_pod">
        <a href="catalogue/book-2/index.html"><img src="img2.jpg" alt="Tipping the Velvet"></a>
      </article>
      <article class="product_pod">
        <a href="catalogue/book-3/index.html"><img src="img3.jpg" title="Soumission"></a>
      </article>
    </main>
  </body>
</html>
"""
    candidates = find_candidate_detail_urls(_doc(listing_url, html), max_candidates=2)
    assert candidates == (
        "https://books.toscrape.com/catalogue/book-1/index.html",
        "https://books.toscrape.com/catalogue/book-2/index.html",
    )


def test_heuristics_fail_closed_and_cluster_guards() -> None:
    single_article_html = """<!doctype html>
<html><body><main>
  <h1>Solo Article</h1>
  <p>Read more in <a href="/contact">Contact Us</a>.</p>
  <a href="/posts/only-one?ref=a">Single Post Ref A</a>
  <a href="/posts/only-one?ref=b">Single Post Ref B</a>
  <a href="/posts/only-one?ref=c">Single Post Ref C</a>
</main></body></html>
"""
    assert find_candidate_detail_urls(_doc("https://example.com/news", single_article_html)) == ()
    assert find_candidate_detail_urls(_doc("https://example.com/", "")) == ()
    assert find_candidate_detail_urls(_doc("https://example.com/", "   \n\t  ")) == ()
    assert (
        find_candidate_detail_urls(
            _doc("https://example.com/", "<main><a href='/a/1'>A</a></main>", not_modified=True)
        )
        == ()
    )
    assert (
        find_candidate_detail_urls(
            _doc("https://example.com/", "<main>\x00<a href='/a/1'>A</a></main>")
        )
        == ()
    )
    assert (
        find_candidate_detail_urls(
            _doc("https://example.com/", "<main><a href='/a/1'>Item 1</a></main>"),
            max_candidates=0,
        )
        == ()
    )

    two_item_html = """<!doctype html>
<html><body><main>
  <a href="/items/alpha">Alpha Product Card</a>
  <a href="/items/beta">Beta Product Card</a>
</main></body></html>
"""
    assert find_candidate_detail_urls(_doc("https://example.com/items", two_item_html)) == (
        "https://example.com/items/alpha",
        "https://example.com/items/beta",
    )
