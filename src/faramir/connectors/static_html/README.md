# Static HTML Connector (Tier 2)

Declarative HTML connector powered by `parsel` (`css:` and `xpath:` selectors). Zero site-specific parsing rules live in Python code.

## Customizing Selectors
Point `SourceConfig.selector_path` at a custom `selectors.yaml` defining `item_selector`, `fields`, and `pagination`. Every expression must carry an explicit `css:` or `xpath:` prefix, and multi-expression `expr` lists execute in fallback order after transform evaluation.

## Pagination Modes
- `next_link`: Follows `pagination.next_selector` up to `pagination.max_pages`. Enforces normalized same-origin checks (`scheme`, `hostname`, effective port), rejects embedded userinfo and blank `href`s, and tracks fragment-stripped visited URLs (both requested and post-redirect).
- `page_param`: Increments `pagination.param_name` (`1..max_pages`), replacing any pre-existing parameter of the same name while preserving unrelated query parameters.
- `none` (or unsupported `cursor`): Fetches and yields page 1 once.

Page 1 is always fetched unfiltered so `DataContractValidator` observes the live page structure before checkpoint cutoffs stop subsequent pages.

## Compliance & Failure Modes
- Relies on the injected `Fetcher` for `robots.txt`, rate limits, conditional `ETag`/`Last-Modified` requests, and explicit policy blocking.
- Malformed HTML, null bytes (`\x00`), invalid CSS/XPath expressions, or unparseable dates/ratings coerce safely to `None` or `()` so contract validation can report drift without crashing.

## Sample Output
```json
{
  "external_id": "rev-101",
  "canonical_url": "https://reviews.example.com/reviews/primary-slug-without-id",
  "thread_id": "faramir-engine",
  "author_handle": "maya_eng",
  "published_at": "2026-12-10T14:30:00Z",
  "title": "Rock-solid PostgreSQL ingestion",
  "body": "Deployed Faramir in staging. Zero-LLM default path kept costs flat.",
  "rating": 4.5
}
```
