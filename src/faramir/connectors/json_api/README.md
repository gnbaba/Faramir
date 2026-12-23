# Generic JSON API Connector (`json_api`)

Tier 1 declarative connector for arbitrary public JSON APIs (both root arrays `json:$` and nested object arrays such as `json:$.items` or `json:$.data.products`).

## Features
- Reuses `faramir.connectors.transforms` (`extract_json_path`, `extract_field_from_mapping`) with full `extra_fields`, `schema_preset`, and native scalar (`int`, `float`, `bool`) preservation.
- Supports `none`, `page_param`, and `cursor` pagination while preserving existing query parameters and reporting `"max_pages_reached"` explicitly via `CrawlContext.record_partial_crawl`.
- Includes pure offline XHR candidate ranking and declarative selector drafting (`xhr_discovery.py`) for direct JSON discovery and cookie-free HTTP promotion from Playwright XHR captures.
